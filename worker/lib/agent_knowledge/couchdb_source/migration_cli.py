"""Live migration driver: Mac provider transcripts -> CouchDB source store.

Runs on the Mac (where the provider transcripts live; the Ubuntu server does not
read provider paths). For each provider it enumerates the on-disk session store,
extracts the session's own working directory (the authoritative ``project``
signal -- NOT RetiredIndexBridge's polluted metadata), and imports each session through the
``couchdb_source`` historical-import pipeline into a CouchDB store.

Provider roots (overridable):
  codex        ~/.codex/sessions/**/*.jsonl              (cwd from payload.cwd)
  claude       ~/.claude/projects/**/*.jsonl             (cwd from record.cwd)
  hermes       $(HERMES_STATE_DB|~/.hermes/profiles/atlas/state.db) -> admitted
               sessions only; sqlite is opened mode=ro, fixtures go to runtime dir
               (raw transcript never written to a report)
  gemini       ~/.gemini/tmp/*/chats/*.{jsonl,json}      (.json -> fixture; project from <proj> dir)
  antigravity  ~/.gemini/antigravity/**/.system_generated/**/*.jsonl  (agy is captured here too)
  grok         $(GROK_HOME|~/.grok)/sessions/**/updates.jsonl  (project via capture metadata; ACP has no top-level cwd)

The store target comes from env (COUCHDB_URL / COUCHDB_USER / COUCHDB_PASSWORD /
COUCHDB_DB); ``--dry-run`` uses an in-memory store so coverage and project
resolution can be inspected without any write.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import itertools
import json
import math
import os
import sys
import tempfile
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager, nullcontext
from dataclasses import replace
from pathlib import Path
from urllib.parse import unquote

from .backfill_control import (
    _is_same_safe_ledger_path,
    _resolve_safe_canonical_ledger_path,
    _retained_artifacts_for_ledger,
    build_manifest_entries_from_paths,
    build_target_manifest_payload,
    compute_file_sha256,
    inspect_rollback_ledger_counts,
    load_session_id_hashes,
    load_target_manifest,
    open_exclusive_ledger_handle,
    read_verified_ledger_snapshot,
    run_classify_targets,
    run_manifest_migration,
    run_resolve_uncertain,
    run_rollback_ledger,
    run_validate_only,
    select_manifest_entries,
    validate_ledger_has_no_unresolved_sessions,
)
from .couchdb_http_store import CouchDBError, CouchDBHttpSourceStore
from .current_source_supersession import (
    CURRENT_SOURCE_IMPORTED,
    activate_admitted_codex_current_source,
)
from .hermes_admission import (
    HermesAdmissionManifest,
    load_hermes_admission_manifest,
    materialize_hermes_fixtures,
    plan_hermes_import,
)
from .historical_import import ImportStatus, SourceLocator, import_historical_source
from .session_memory_materializer import update_coverage_with_tool_evidence
from .source_store import InMemoryCouchDBSourceStore
from .source_revision import resolve_active_source_revision
from .tool_evidence_bundler import store_tool_evidence_bundles
from .document_model import (
    build_coverage_hash,
    build_source_locator_hash,
    coverage_manifest_doc_id,
    session_doc_id,
    sha256_hash,
)
from ..session_memory.native_memory_sync_approval import (
    ApprovalError,
    validate_memory_enqueue_approval,
    validate_transcript_migration_approval,
)
from ..session_memory.transcript_model import canonicalize_project
from ..session_memory.transcript_parsers.common import LocatorAdmission
from ..session_memory.transcript_parsers.providers.codex import admit_codex_locator_snapshot
from ..session_memory.transcript_parsers import (
    extract_tool_evidence,
    parse_transcript_source,
)

MIGRATION_CLI_SCHEMA_VERSION = "transcript_migration_cli.v1"
MIGRATION_CLI_OPERATION = "transcript_migration"
MIGRATION_ROLLBACK_OPERATION = "transcript_migration_rollback"

MIGRATION_PROVIDERS = ("codex", "claude", "gemini", "antigravity", "grok", "hermes")
_CWD_SCAN_MAX_LINES = 50
_CORRECTIVE_LOCATOR_ADMISSION_MANIFEST_FIELDS = frozenset({"locator", "admission", "project"})
_LOCATOR_ADMISSION_FIELDS = frozenset(
    {
        "expected_raw_sha256",
        "expected_byte_count",
        "max_bytes",
        "max_line_bytes",
        "max_record_count",
        "max_pending_tool_calls",
    }
)
_TOOL_EVIDENCE_LIMIT_ERROR = "tool_evidence_limit_unsupported"


def default_source_roots() -> dict[str, Path]:
    home = Path.home()
    codex_home = Path(os.environ.get("CODEX_HOME") or (home / ".codex"))
    grok_home = Path(os.environ.get("GROK_HOME") or (home / ".grok"))
    hermes_db = Path(os.environ.get("HERMES_STATE_DB") or (home / ".hermes" / "profiles" / "atlas" / "state.db"))
    return {
        "codex": codex_home / "sessions",
        "claude": home / ".claude" / "projects",
        "gemini": home / ".gemini" / "tmp",
        "antigravity": home / ".gemini" / "antigravity",
        "grok": grok_home / "sessions",
        "hermes": hermes_db,
    }


def _has_symlink_component_below(root: Path, path: Path) -> bool:
    """True if any component of ``path`` at or below ``root`` is a symlink.

    Components above ``root`` are caller-chosen anchors (e.g. a tmp dir under
    a symlinked ``/var``) and are not inspected; a path outside ``root``
    fails closed.
    """
    try:
        relative = path.relative_to(root)
    except ValueError:
        return True
    current = root
    for part in relative.parts:
        current = current / part
        if current.is_symlink():
            return True
    return False


def enumerate_provider_files(
    provider: str,
    root: Path,
    *,
    runtime_dir: Path | None = None,
    hermes_manifest: HermesAdmissionManifest | None = None,
) -> list[Path]:
    root = Path(root)
    if provider == "hermes":
        # No manifest means no Hermes source is admitted (fail closed).
        if hermes_manifest is None:
            return []
        runtime = runtime_dir or (Path.home() / ".config" / "neurons" / "hermes-normalized")
        plan = plan_hermes_import(root, hermes_manifest)
        return materialize_hermes_fixtures(root, plan, runtime)
    if not root.is_dir():
        return []

    def admitted(p: Path) -> bool:
        return p.is_file() and not _has_symlink_component_below(root, p)

    if provider == "gemini":
        files = [p for p in root.glob("*/chats/*.jsonl") if admitted(p)]
        files += [p for p in root.glob("*/chats/*.json") if admitted(p)]
        return sorted(files)
    if provider == "antigravity":
        return sorted(p for p in root.glob("**/.system_generated/**/*.jsonl") if admitted(p))
    if provider == "grok":
        # Session SoT is updates.jsonl per session directory (see Grok 17-sessions.md).
        return sorted(p for p in root.glob("**/updates.jsonl") if admitted(p))
    if provider == "codex":
        files = [p for p in root.glob("**/*.jsonl") if admitted(p)]
        files += [p for p in root.glob("**/*.jsonl.zst") if admitted(p)]
        return sorted(files)
    return sorted(p for p in root.glob("**/*.jsonl") if admitted(p))


def _source_file_fingerprint(path: Path) -> tuple[int, int, int, int, int] | None:
    """Return the bounded identity needed to reject a changed scan member."""

    try:
        stat = path.stat()
    except OSError:
        return None
    return (stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns)


def _peek_codex_session_id_hash(path: Path) -> str:
    """Read the first Codex session_meta line without parsing the full source."""

    if path.suffix != ".jsonl" or path.name.endswith(".jsonl.zst"):
        return ""
    try:
        with path.open("r", encoding="utf-8", errors="ignore") as handle:
            first = handle.readline(1_048_576)
        record = json.loads(first)
    except (OSError, ValueError, TypeError):
        return ""
    if not isinstance(record, dict) or record.get("type") != "session_meta":
        return ""
    payload = record.get("payload")
    session_id = str((payload or {}).get("id") or "") if isinstance(payload, dict) else ""
    return sha256_hash(f"codex:{session_id}") if session_id else ""


def _tool_evidence_source_session_id(
    *,
    provider: str,
    path: Path,
    runtime_dir: Path,
) -> str:
    """Read only a source identity when a post-scan sibling appears."""

    ctx = (
        temporary_gemini_fixture(path, runtime_dir)
        if provider == "gemini" and path.suffix == ".json"
        else nullcontext(path)
    )
    with ctx as source_path:
        parsed = parse_transcript_source(
            provider,
            str(source_path),
            project="",
            source_locator_hash=build_source_locator_hash(str(path)),
        )
    session_id_hash = str(parsed.session.session_id_hash or "")
    if not session_id_hash:
        raise ValueError("tool evidence source session contract is invalid")
    return session_id_hash


def _extract_cwd_from_records(records) -> str:
    for record in records:
        if not isinstance(record, dict):
            continue
        cwd = record.get("cwd")
        if isinstance(cwd, str) and cwd:
            return cwd
        payload = record.get("payload")
        if isinstance(payload, dict):
            pcwd = payload.get("cwd")
            if isinstance(pcwd, str) and pcwd:
                return pcwd
        for key in ("workspacePath", "workspace_path", "currentWorkingDirectory"):
            v = record.get(key)
            if isinstance(v, str) and v:
                return v
    return ""


def _iter_jsonl_bytes(raw_bytes: bytes, max_lines: int):
    try:
        text = raw_bytes.decode("utf-8", errors="replace")
    except Exception:  # noqa: BLE001
        return
    for i, line in enumerate(text.splitlines()):
        if i >= max_lines:
            return
        line = line.strip()
        if not line:
            continue
        try:
            yield json.loads(line)
        except json.JSONDecodeError:
            continue


def _iter_jsonl(path: Path, max_lines: int):
    if path.name.lower().endswith(".jsonl.zst"):
        from ..session_memory.transcript_parsers.providers.codex import iter_codex_records

        try:
            yield from itertools.islice(iter_codex_records(path), max_lines)
        except (OSError, ValueError):
            return
        return
    try:
        with path.open(encoding="utf-8") as handle:
            for i, line in enumerate(handle):
                if i >= max_lines:
                    return
                line = line.strip()
                if not line:
                    continue
                try:
                    yield json.loads(line)
                except json.JSONDecodeError:
                    continue
    except OSError:
        return


def extract_cwd_from_bytes(provider: str, raw_bytes: bytes, *, suffix: str = ".jsonl") -> str:
    """Extract session ``cwd`` purely from pre-verified in-memory source bytes."""

    if provider == "hermes" and suffix.lower() == ".json":
        try:
            payload = json.loads(raw_bytes.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            return ""
        return str(payload.get("cwd") or "") if isinstance(payload, dict) else ""
    if (provider == "gemini" and suffix.lower() == ".json") or provider == "grok":
        return ""
    if provider == "codex" and suffix.lower() == ".jsonl.zst":
        try:
            import zstandard

            max_output = 64 * 1024 * 1024
            decompressor = zstandard.ZstdDecompressor()
            frame_obj = decompressor.decompressobj()
            parts: list[bytes] = []
            total = 0
            feed = raw_bytes
            while feed:
                if frame_obj.eof:
                    frame_obj = decompressor.decompressobj()
                piece_input, feed = feed[:8192], feed[8192:]
                piece = frame_obj.decompress(piece_input)
                if frame_obj.eof:
                    feed = frame_obj.unused_data + feed
                total += len(piece)
                if total > max_output:
                    return ""
                if piece:
                    parts.append(piece)
            if not frame_obj.eof:
                return ""
            raw = b"".join(parts)
        except Exception:
            return ""
        return _extract_cwd_from_records(_iter_jsonl_bytes(raw, _CWD_SCAN_MAX_LINES))
    return _extract_cwd_from_records(_iter_jsonl_bytes(raw_bytes, _CWD_SCAN_MAX_LINES))


def extract_cwd(provider: str, path: Path) -> str:
    """Best-effort: the session's own working directory (authoritative project)."""
    if provider == "hermes" and path.suffix.lower() == ".json":
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return ""
        return str(payload.get("cwd") or "") if isinstance(payload, dict) else ""
    if provider == "gemini" and path.suffix == ".json":
        # gemini .json: project derived from the <proj>/chats/ path segment instead
        return ""
    if provider == "grok":
        # Grok updates.jsonl is ACP session/update stream without top-level cwd;
        # project authority comes from sessions/<encoded-cwd>/ via
        # ``_grok_project_from_path`` (capture metadata) or dendrite metadata.
        return ""
    return _extract_cwd_from_records(_iter_jsonl(path, _CWD_SCAN_MAX_LINES))


def _grok_project_from_path(path: Path) -> str:
    """Derive project from Grok layout ``sessions/<encoded-cwd>/<session-id>/updates.jsonl``.

    Never returns the SoT basename ``updates.jsonl``. When the group name is a
    URL-encoded absolute path, decode and canonicalize it. Opaque slug groups
    yield empty string so project authority stays unresolved/ambiguous rather
    than inventing a fake label.
    """
    path = Path(path)
    if path.name != "updates.jsonl":
        return ""
    parts = [part for part in path.parts if part]
    # Prefer trailing layout sessions/<encoded-cwd>/<session-id>/updates.jsonl
    # so an earlier path segment named "sessions" cannot steal the index.
    if len(parts) < 4 or parts[-4].lower() != "sessions":
        return ""
    encoded_cwd = parts[-3]
    decoded = unquote(encoded_cwd)
    if not decoded or decoded == encoded_cwd:
        return ""
    if "/" not in decoded and "\\" not in decoded:
        return ""
    return canonicalize_project(decoded)


def _gemini_project_from_path(path: Path) -> str:
    # ~/.gemini/tmp/<proj-hash-or-name>/chats/<file>
    parts = path.parts
    if "chats" in parts:
        idx = parts.index("chats")
        if idx > 0:
            return parts[idx - 1]
    return ""


def build_gemini_json_fixture_payload_from_bytes(
    raw_bytes: bytes,
    *,
    stem: str,
    allow_stem_fallback: bool = True,
) -> dict:
    """Build an in-memory ``provider_transcript_fixture.v1`` dict from verified bytes."""

    try:
        data = json.loads(raw_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError("source_parse_failed: gemini json invalid") from exc
    if not isinstance(data, dict):
        raise ValueError("source_parse_failed: gemini json root must be an object")
    raw_session_id = data.get("sessionId") or data.get("session_id")
    if not raw_session_id:
        if not allow_stem_fallback:
            raise ValueError("source_parse_failed: gemini json missing session_id")
        session_id = stem
    else:
        session_id = str(raw_session_id)
    messages = data.get("messages")
    if not isinstance(messages, list) or not messages:
        raise ValueError("source_parse_failed: gemini json missing messages")
    turns = []
    for msg in messages:
        if not isinstance(msg, dict):
            continue
        role = (
            "assistant"
            if str(msg.get("type") or msg.get("role") or "").lower()
            in {"gemini", "model", "assistant"}
            else "user"
        )
        content = msg.get("content")
        if isinstance(content, list):
            text = " ".join(str(c.get("text", "")) for c in content if isinstance(c, dict))
        else:
            text = str(content or "")
        if not text:
            continue
        turns.append(
            {"role": role, "text": text, "timestamp": str(msg.get("timestamp") or "")}
        )
    if not turns:
        raise ValueError("source_parse_failed: gemini json produced no turns")
    return {
        "provider": "gemini",
        "schema_version": "provider_transcript_fixture.v1",
        "session_id": session_id,
        "started_at": turns[0].get("timestamp", ""),
        "ended_at": turns[-1].get("timestamp", ""),
        "turns": turns,
    }


def build_gemini_json_fixture_payload(
    path: Path,
    *,
    allow_stem_fallback: bool = True,
) -> dict:
    """Build an in-memory ``provider_transcript_fixture.v1`` dict from Gemini JSON.

    ``allow_stem_fallback`` preserves the open Q3 decision seam on whether chats
    missing ``sessionId``/``session_id`` fall back to ``path.stem`` or fail.
    """
    return build_gemini_json_fixture_payload_from_bytes(
        path.read_bytes(),
        stem=path.stem,
        allow_stem_fallback=allow_stem_fallback,
    )


def convert_gemini_json_to_fixture(
    path: Path,
    runtime_dir: Path,
    *,
    allow_stem_fallback: bool = True,
) -> Path:
    """Convert a gemini ``.json`` chat ({sessionId, messages:[...]}) into a
    deterministic 0600 ``provider_transcript_fixture.v1`` file when a path is needed."""
    fixture = build_gemini_json_fixture_payload(
        path, allow_stem_fallback=allow_stem_fallback
    )
    runtime_dir.mkdir(parents=True, exist_ok=True)
    os.chmod(runtime_dir, 0o700)
    path_digest = hashlib.sha256(str(path).encode("utf-8")).hexdigest()[:16]
    fd, raw_out = tempfile.mkstemp(
        prefix=f"gemini-{path_digest}-", suffix=".json", dir=runtime_dir
    )
    out = Path(raw_out)
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(json.dumps(fixture))
    except Exception:
        try:
            os.close(fd)
        except OSError:
            pass
        raise
    return out


@contextmanager
def temporary_gemini_fixture(
    path: Path,
    runtime_dir: Path,
    *,
    allow_stem_fallback: bool = True,
) -> Iterator[Path]:
    """Yield a transient 0600 fixture path and unlink it immediately on exit."""

    out = convert_gemini_json_to_fixture(
        path,
        runtime_dir,
        allow_stem_fallback=allow_stem_fallback,
    )
    try:
        yield out
    finally:
        try:
            out.unlink(missing_ok=True)
        except OSError:
            pass


def build_source_locator(
    provider: str,
    path: Path,
    *,
    allow_gemini_stem_fallback: bool = True,
    verified_bytes: bytes | None = None,
    canonical_path: Path | None = None,
) -> SourceLocator:
    """Build a ``SourceLocator`` separating internal read path from public hash."""
    canon = canonical_path or path
    effective_suffix = (
        ".jsonl.zst" if canon.name.lower().endswith(".jsonl.zst") else canon.suffix
    )
    if provider == "gemini" and canon.suffix == ".json":
        gemini_project = _gemini_project_from_path(canon)
        fixture_payload = (
            build_gemini_json_fixture_payload_from_bytes(
                verified_bytes,
                stem=canon.stem,
                allow_stem_fallback=allow_gemini_stem_fallback,
            )
            if verified_bytes is not None
            else build_gemini_json_fixture_payload(
                canon, allow_stem_fallback=allow_gemini_stem_fallback
            )
        )
        return SourceLocator(
            provider=provider,
            source_path="",
            canonical_source_path="",
            source_locator_hash=build_source_locator_hash(str(canon)),
            in_memory_fixture=fixture_payload,
            capture_metadata_project=gemini_project,
            cwd="",
        )
    # gemini transcripts carry no cwd; the readable project is the
    # ~/.gemini/tmp/<project>/chats/ path segment (for both .jsonl and .json).
    gemini_project = _gemini_project_from_path(canon) if provider == "gemini" else ""
    cwd = (
        extract_cwd_from_bytes(provider, verified_bytes, suffix=effective_suffix)
        if verified_bytes is not None
        else extract_cwd(provider, path)
    )
    # The session's own cwd is the authoritative project signal (the
    # capture-metadata tier). Codex session paths are date-based (no project),
    # so cwd must win as capture metadata.
    capture_project = cwd
    if not capture_project:
        if provider == "antigravity":
            capture_project = "antigravity"
        elif provider == "gemini":
            capture_project = gemini_project
        elif provider == "grok":
            # Prefer URL-decoded sessions/<encoded-cwd>/ group; never
            # fall back to the updates.jsonl basename as project.
            capture_project = _grok_project_from_path(canon)
    return SourceLocator(
        provider=provider,
        source_path=str(path),
        canonical_source_path=str(canon),
        source_locator_hash=build_source_locator_hash(str(canon)),
        capture_metadata_project=capture_project,
        cwd=cwd,
    )


def build_store_from_env(
    *,
    ensure_db: bool = True,
    request_timeout_seconds: float = 30.0,
    deadline_monotonic: float | None = None,
):
    from .couchdb_http_store import DEFAULT_COUCHDB_DB, basic_auth_header

    url = os.environ.get("COUCHDB_URL")
    db = os.environ.get("COUCHDB_DB", DEFAULT_COUCHDB_DB)
    user = os.environ.get("COUCHDB_USER", "")
    password = os.environ.get("COUCHDB_PASSWORD", "")
    if not url:
        raise ValueError("COUCHDB_URL is required for a live migration (or use --dry-run)")
    auth_header = basic_auth_header(user=user, password=password) if user and password else ""
    store = CouchDBHttpSourceStore(
        base_url=url,
        db=db,
        auth_header=auth_header,
        request_timeout_seconds=request_timeout_seconds,
        deadline_monotonic=deadline_monotonic,
    )
    if ensure_db:
        store.ensure_database()
    return store


def run_migration(
    *,
    store,
    roots: dict[str, Path] | None = None,
    providers: list[str] | None = None,
    limit: int | None = None,
    runtime_dir: Path | None = None,
    dry_run: bool = False,
    hermes_manifest: HermesAdmissionManifest | None = None,
    strict_put_if_absent: bool = False,
    session_id_hashes: Sequence[str] | None = None,
) -> dict:
    roots = roots if roots is not None else default_source_roots()
    providers = providers or list(MIGRATION_PROVIDERS)
    runtime_dir = runtime_dir or (Path.home() / ".config" / "neurons" / "gemini-normalized")
    wanted = {
        str(item).strip()
        for item in (session_id_hashes or ())
        if str(item).strip()
    }
    report: dict = {"dry_run": dry_run, "by_provider": {}, "imported": 0, "ambiguous": 0, "mismatch": 0, "errors": 0}

    for provider in providers:
        root = roots.get(provider)
        prov = {"root_hash": build_source_locator_hash(str(root or "")), "found": 0, "imported": 0, "ambiguous": 0, "mismatch": 0, "errors": 0}
        if provider == "hermes":
            # Hermes is manifest-gated: no out-of-list session is enumerated,
            # and the sqlite database is only opened read-only.
            if hermes_manifest is None or root is None:
                prov["skipped"] = 1
                prov["error_class"] = "hermes_admission_manifest_required"
                report["by_provider"][provider] = prov
                continue
            plan = None
            try:
                plan = plan_hermes_import(Path(root), hermes_manifest)
                files = materialize_hermes_fixtures(Path(root), plan, runtime_dir)
            except ValueError:
                prov["errors"] += 1
                prov["error_class"] = "hermes_source_unavailable"
                files = []
            prov["manifest_entries"] = len(hermes_manifest.entries)
            prov["manifest_misses"] = plan.manifest_misses if plan is not None else 0
            prov["count_mismatches"] = len(plan.rejected) if plan is not None else 0
            prov["errors"] += prov["manifest_misses"] + prov["count_mismatches"]
        else:
            files = enumerate_provider_files(provider, Path(root)) if root else []
        if wanted and provider == "codex":
            files = [path for path in files if _peek_codex_session_id_hash(path) in wanted]
        if limit is not None:
            files = files[: max(limit, 0)]
        prov["found"] = len(files)
        for path in files:
            try:
                if wanted:
                    peeked = (
                        _peek_codex_session_id_hash(path)
                        if provider == "codex"
                        else ""
                    )
                    if peeked:
                        if peeked not in wanted:
                            continue
                    else:
                        locator_hash = build_source_locator_hash(str(path))
                        parsed = parse_transcript_source(
                            provider,
                            str(path),
                            project="",
                            source_locator_hash=locator_hash,
                        )
                        if parsed.session.session_id_hash not in wanted:
                            continue
                locator = build_source_locator(provider, path)
                result = import_historical_source(
                    locator=locator,
                    store=store,
                    strict_put_if_absent=strict_put_if_absent,
                )
                if result.status == ImportStatus.IMPORTED:
                    prov["imported"] += 1
                    if result.project_ambiguous:
                        prov["ambiguous"] += 1
                    if result.index_project_mismatch:
                        prov["mismatch"] += 1
                else:
                    prov["errors"] += 1
            except Exception:  # noqa: BLE001 - per-file fail-soft
                prov["errors"] += 1
        report["by_provider"][provider] = prov
        for k in ("imported", "ambiguous", "mismatch", "errors"):
            report[k] += prov[k]
    return report


def run_tool_evidence(
    *,
    store,
    roots: dict[str, Path] | None = None,
    providers: list[str] | None = None,
    limit: int | None = None,
    runtime_dir: Path | None = None,
    session_id_hashes: Sequence[str] | None = None,
) -> dict:
    """Second pass: extract tool_evidence_summary per session file and store it as
    bounded tool_evidence_bundle docs in CouchDB. Idempotent (deterministic ids).

    A bounded source-file scan cannot safely publish a full-session replacement,
    so ``limit`` is rejected before source enumeration or store mutation.
    """
    if limit is not None:
        return {
            "by_provider": {},
            "bundles": 0,
            "sessions_with_evidence": 0,
            "errors": 1,
            "error_class": _TOOL_EVIDENCE_LIMIT_ERROR,
        }
    roots = roots if roots is not None else default_source_roots()
    providers = providers or list(MIGRATION_PROVIDERS)
    runtime_dir = runtime_dir or (Path.home() / ".config" / "neurons" / "gemini-normalized")
    wanted = {
        str(item).strip()
        for item in (session_id_hashes or ())
        if str(item).strip()
    }
    matched: set[str] = set()
    report: dict = {
        "by_provider": {},
        "bundles": 0,
        "sessions_with_evidence": 0,
        "errors": 0,
        "requested_sessions": len(wanted),
        "missing_sessions": [],
    }
    for provider in providers:
        root = roots.get(provider)
        files = enumerate_provider_files(provider, Path(root)) if root else []
        if wanted and provider == "codex":
            files = [path for path in files if _peek_codex_session_id_hash(path) in wanted]
        prov = {
            "found": len(files),
            "scanned_sources": len(files),
            "selected_sessions": 0,
            "bundles": 0,
            "sessions": 0,
            "errors": 0,
        }
        source_fingerprints = {
            path: _source_file_fingerprint(path) for path in files
        }
        records_by_session: dict[str, list] = {}
        source_paths_by_session: dict[str, set[Path]] = {}
        session_id_by_source_path: dict[Path, str] = {}
        predecessor_by_session: dict[str, object] = {}
        incomplete_session_ids: set[str] = set()
        has_unattributed_source_failure = False
        for path in files:
            source_locator_hash = ""
            source_session_id_hash = ""
            try:
                source_locator_hash = build_source_locator_hash(str(path))
                fixture_ctx = (
                    temporary_gemini_fixture(path, runtime_dir)
                    if provider == "gemini" and path.suffix == ".json"
                    else nullcontext(path)
                )
                with fixture_ctx as source_path:
                    parsed = parse_transcript_source(
                        provider,
                        str(source_path),
                        project="",
                        source_locator_hash=source_locator_hash,
                    )
                    source_session_id_hash = str(parsed.session.session_id_hash or "")
                    if not source_session_id_hash:
                        raise ValueError("tool evidence source session contract is invalid")
                    if wanted and source_session_id_hash not in wanted:
                        continue
                    if source_session_id_hash not in predecessor_by_session:
                        # Capture the active predecessor before extracting the first
                        # source for this session. A later full replacement must not
                        # silently use a generation published during extraction.
                        predecessor_by_session[source_session_id_hash] = (
                            resolve_active_source_revision(
                                session_id_hash=source_session_id_hash,
                                store=store,
                            )
                        )
                    records = extract_tool_evidence(
                        provider,
                        str(source_path),
                        project="",
                        source_locator_hash=source_locator_hash,
                    )
                if not records:
                    session_id_hash = source_session_id_hash
                else:
                    session_id_hashes = {
                        str(record.session_id_hash or "") for record in records
                    }
                    if len(session_id_hashes) != 1:
                        raise ValueError("tool evidence source session contract is invalid")
                    session_id_hash = next(iter(session_id_hashes))
                    if session_id_hash != source_session_id_hash:
                        raise ValueError(
                            "tool evidence source session identity changed during extraction"
                        )
                if not session_id_hash:
                    raise ValueError("tool evidence source session contract is invalid")
                records_by_session.setdefault(session_id_hash, []).extend(records)
                source_paths_by_session.setdefault(session_id_hash, set()).add(path)
                session_id_by_source_path[path] = session_id_hash
                if wanted:
                    matched.add(session_id_hash)
            except Exception:  # noqa: BLE001 - per-file fail-soft
                prov["errors"] += 1
                try:
                    session_id_hash = source_session_id_hash
                    if not session_id_hash:
                        if not source_locator_hash:
                            raise ValueError("tool evidence failed before source admission")
                        fallback_ctx = (
                            temporary_gemini_fixture(path, runtime_dir)
                            if provider == "gemini" and path.suffix == ".json"
                            else nullcontext(path)
                        )
                        with fallback_ctx as fallback_path:
                            parsed = parse_transcript_source(
                                provider,
                                str(fallback_path),
                                project="",
                                source_locator_hash=source_locator_hash,
                            )
                        session_id_hash = str(parsed.session.session_id_hash or "")
                    if not session_id_hash:
                        raise ValueError("tool evidence source session contract is invalid")
                    incomplete_session_ids.add(session_id_hash)
                    source_paths_by_session.setdefault(session_id_hash, set()).add(path)
                    session_id_by_source_path[path] = session_id_hash
                except Exception:  # noqa: BLE001 - source identity is unknown
                    has_unattributed_source_failure = True

        # A full generation may only replace evidence from a stable provider
        # snapshot. If an existing source changes, disappears, or a same-session
        # sibling arrives during extraction, defer that session to the next run.
        unstable_session_ids: set[str] = set()
        unattributed_stability_failure = False
        for path, fingerprint in source_fingerprints.items():
            if fingerprint is None or _source_file_fingerprint(path) != fingerprint:
                session_id_hash = session_id_by_source_path.get(path, "")
                if session_id_hash:
                    unstable_session_ids.add(session_id_hash)
                else:
                    unattributed_stability_failure = True

        current_files = enumerate_provider_files(provider, Path(root)) if root else []
        if wanted and provider == "codex":
            current_files = [
                path for path in current_files if _peek_codex_session_id_hash(path) in wanted
            ]
        initial_paths = set(files)
        current_paths = set(current_files)
        for path in initial_paths - current_paths:
            session_id_hash = session_id_by_source_path.get(path, "")
            if session_id_hash:
                unstable_session_ids.add(session_id_hash)
            else:
                unattributed_stability_failure = True
        for path in current_paths - initial_paths:
            try:
                unstable_session_ids.add(
                    _tool_evidence_source_session_id(
                        provider=provider,
                        path=path,
                        runtime_dir=runtime_dir,
                    )
                )
            except Exception:  # noqa: BLE001 - source identity is unknown
                unattributed_stability_failure = True

        if unstable_session_ids:
            incomplete_session_ids.update(unstable_session_ids)
            prov["errors"] += len(unstable_session_ids)
        if unattributed_stability_failure:
            has_unattributed_source_failure = True
            prov["errors"] += 1

        # Select only complete, stable generations. Applying ``limit`` before
        # this fence can spend the whole bounded run on a session that must be
        # skipped, despite another stable session being available.
        session_id_hashes = (
            []
            if has_unattributed_source_failure
            else sorted(
                session_id_hash
                for session_id_hash in records_by_session
                if session_id_hash not in incomplete_session_ids
            )
        )
        if limit is not None:
            # Full-generation replacement has to see every sibling source for
            # the selected session. Limit writes by complete sessions, rather
            # than truncating the source-file list before grouping.
            session_id_hashes = session_id_hashes[: max(limit, 0)]
        prov["selected_sessions"] = len(session_id_hashes)
        for session_id_hash in session_id_hashes:
            if (
                has_unattributed_source_failure
                or session_id_hash in incomplete_session_ids
            ):
                continue
            if any(
                _source_file_fingerprint(path) != source_fingerprints.get(path)
                for path in source_paths_by_session.get(session_id_hash, set())
            ):
                # Close the post-enumeration window without a global lock. The
                # caller can retry this bounded provider scan after sources settle.
                incomplete_session_ids.add(session_id_hash)
                prov["errors"] += 1
                continue
            session_records = records_by_session[session_id_hash]
            try:
                # A provider extractor reads the whole source it was given.
                # Group every matching source first, then publish exactly one
                # full-session replacement so a later source cannot discard
                # evidence discovered in an earlier one.
                unique_records = {
                    record.evidence_id_hash: record for record in session_records
                }
                records = sorted(
                    unique_records.values(),
                    key=lambda record: (
                        record.evidence_index,
                        record.observed_at,
                        record.evidence_id_hash,
                    ),
                )
                expected_predecessor = predecessor_by_session.get(session_id_hash)
                active_sessions = (
                    expected_predecessor.sessions
                    if expected_predecessor is not None
                    else ()
                )
                # The pre-extraction resolved source revision is the authority
                # for a full-generation replacement. Its active session can be
                # a corrective copy whose project differs from the canonical
                # legacy session document. An incomplete active revision must
                # fail closed instead of falling back to stale legacy state.
                if (
                    expected_predecessor is not None
                    and not expected_predecessor.is_legacy_unpinned
                ):
                    if len(active_sessions) != 1:
                        prov["errors"] += 1
                        continue
                    source_session = active_sessions[0]
                else:
                    source_session = store.get(session_doc_id(session_id_hash))
                source_project = (
                    str(source_session.get("project") or "")
                    if source_session is not None
                    else ""
                )
                if (
                    expected_predecessor is not None
                    and not expected_predecessor.is_legacy_unpinned
                    and not source_project
                ):
                    prov["errors"] += 1
                    continue
                if source_project:
                    # Extractors do not own project resolution. When the source
                    # context is present, bind only missing record projects to
                    # its stored authority; a non-empty mismatch remains visible
                    # to the full-generation source-revision validation below.
                    records = [
                        replace(record, project=source_project)
                        if not record.project
                        else record
                        for record in records
                    ]
                # Re-enumerate immediately before replacement. The earlier
                # provider fence cannot see a same-session sibling that arrives
                # after it completes, and a selected source can disappear in
                # the final window. Either case can make this full generation
                # incomplete.
                final_paths = set(
                    enumerate_provider_files(provider, Path(root)) if root else []
                )
                if wanted and provider == "codex":
                    final_paths = {
                        path for path in final_paths if _peek_codex_session_id_hash(path) in wanted
                    }
                changed_session_ids: set[str] = set()
                if final_paths != initial_paths:
                    try:
                        changed_session_ids = {
                            session_id_by_source_path[path]
                            for path in initial_paths - final_paths
                        }
                        changed_session_ids.update(
                            _tool_evidence_source_session_id(
                                provider=provider,
                                path=path,
                                runtime_dir=runtime_dir,
                            )
                            for path in final_paths - initial_paths
                        )
                    except Exception:  # noqa: BLE001 - unknown identity fails closed
                        has_unattributed_source_failure = True
                        prov["errors"] += 1
                        continue
                if session_id_hash in changed_session_ids or any(
                    _source_file_fingerprint(path)
                    != source_fingerprints.get(path)
                    for path in source_paths_by_session.get(session_id_hash, set())
                ):
                    incomplete_session_ids.add(session_id_hash)
                    prov["errors"] += 1
                    continue
                bundle_kwargs = {
                    "store": store,
                    "full_session_generation": True,
                    "session_id_hash": session_id_hash,
                }
                if expected_predecessor is not None:
                    bundle_kwargs["expected_predecessor"] = expected_predecessor
                revs = store_tool_evidence_bundles(records, **bundle_kwargs)
                prov["bundles"] += len(revs)
                if records:
                    prov["sessions"] += 1
            except Exception:  # noqa: BLE001 - per-session fail-soft
                prov["errors"] += 1
        report["by_provider"][provider] = prov
        report["bundles"] += prov["bundles"]
        report["sessions_with_evidence"] += prov["sessions"]
        report["errors"] += prov["errors"]
    report["missing_sessions"] = sorted(wanted - matched)
    return report


def reconcile_coverage(
    store,
    *,
    session_id_hashes: Sequence[str] | None = None,
    allow_full_reconcile: bool = False,
    dry_run: bool = False,
) -> dict:
    """Recompute coverage manifests for an explicit session allowlist.

    Full-database reconciliation is refused unless ``allow_full_reconcile=True``
    is explicitly opted into.
    """
    sids = sorted({str(item).strip() for item in (session_id_hashes or ()) if str(item).strip()})
    if not sids:
        if not allow_full_reconcile:
            return {
                "status": "error",
                "error_class": "reconcile_allowlist_required",
                "reconciled": 0,
                "mutation_performed": False,
            }
        sessions = store.find_by_type("transcript_session", fields=["session_id_hash"])
        sids = sorted({s["session_id_hash"] for s in sessions if s.get("session_id_hash")})

    if dry_run:
        would_reconcile = 0
        unchanged = 0
        missing = 0
        for sid in sids:
            session_doc = store.get(session_doc_id(sid))
            cov_doc = store.get(coverage_manifest_doc_id(sid))
            chunks = store.find_by_session(
                session_id_hash=sid,
                doc_type="conversation_chunk",
                fields=["_id", "content_hash"],
            )
            if session_doc is None and cov_doc is None and not chunks:
                missing += 1
                continue
            expected_cov_hash = build_coverage_hash(
                [str(chunk.get("content_hash") or "") for chunk in chunks]
            )
            if (
                cov_doc is None
                or int(cov_doc.get("conversation_chunk_count") or 0) != len(chunks)
                or str(cov_doc.get("conversation_coverage_hash") or "") != expected_cov_hash
            ):
                would_reconcile += 1
            else:
                unchanged += 1
        return {
            "status": "ok",
            "dry_run": True,
            "scoped": not allow_full_reconcile,
            "selected": len(sids),
            "reconciled": 0,
            "would_reconcile": would_reconcile,
            "unchanged": unchanged,
            "missing": missing,
            "mutation_performed": False,
        }

    reconciled = 0
    for sid in sids:
        update_coverage_with_tool_evidence(session_id_hash=sid, store=store)
        reconciled += 1
    return {
        "status": "ok",
        "dry_run": False,
        "scoped": not allow_full_reconcile,
        "selected": len(sids),
        "reconciled": reconciled,
        "mutation_performed": bool(reconciled),
    }


def load_corrective_locator_admission_manifest(
    path: str,
) -> tuple[dict[str, object], LocatorAdmission, str]:
    """Load a private, exact-shape admission manifest without exposing it."""
    try:
        payload = json.loads(Path(path).read_text(encoding="utf-8"))
        if not isinstance(payload, dict) or set(payload) != _CORRECTIVE_LOCATOR_ADMISSION_MANIFEST_FIELDS:
            raise ValueError
        locator = payload["locator"]
        admission_payload = payload["admission"]
        project = payload["project"]
        if (
            not isinstance(locator, dict)
            or not isinstance(admission_payload, dict)
            or set(admission_payload) != _LOCATOR_ADMISSION_FIELDS
            or not isinstance(project, str)
            or not project
        ):
            raise ValueError
        return dict(locator), LocatorAdmission(**admission_payload), project
    except (OSError, TypeError, ValueError, json.JSONDecodeError) as exc:
        raise ValueError("corrective_import_manifest_invalid") from exc


def run_corrective_current_import(
    *,
    store,
    locator_manifest: dict[str, object],
    admission: LocatorAdmission,
    project: str,
) -> dict:
    """Admit and activate one immutable snapshot without a generic parser path."""
    try:
        snapshot = admit_codex_locator_snapshot(
            locator_manifest,
            admission,
            project=project,
        )
    except Exception:  # noqa: BLE001 - never expose private locator/admission detail
        snapshot = None

    result = None
    try:
        if snapshot is not None:
            result = activate_admitted_codex_current_source(snapshot=snapshot, store=store)
    except Exception:  # noqa: BLE001 - never expose private locator/admission detail
        result = None
    return {
        "dry_run": True,
        "found": 1,
        "admitted_candidates": int(snapshot is not None),
        "imported_current_revisions": int(result is not None and result.status == CURRENT_SOURCE_IMPORTED),
        "errors": int(result is None or result.status != CURRENT_SOURCE_IMPORTED),
        "mutation_performed": False,
        "network_used": False,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="neuron-knowledge transcript-migration")
    parser.add_argument("--provider", action="append", choices=list(MIGRATION_PROVIDERS))
    parser.add_argument(
        "--limit",
        type=int,
        help=(
            "legacy max source files per provider (deprecated for repeated backfill; "
            "rejected with --target-manifest and --tool-evidence)"
        ),
    )
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--approval", default="", help="Path to live-approval JSON (required for non-dry-run).")
    parser.add_argument("--source-root", action="append", help="provider=/path override; repeatable")
    parser.add_argument(
        "--hermes-admission-manifest",
        default="",
        help="frozen hermes session hash/message-count manifest (required for --provider hermes)",
    )
    parser.add_argument(
        "--strict-put-if-absent",
        action="store_true",
        help="new-session no-overwrite guard (not batch atomicity or crash resume)",
    )
    parser.add_argument("--runtime-dir")
    parser.add_argument(
        "--locator-admission-manifest",
        default="",
        help="private bounded Codex locator/admission manifest; corrective dry-run only",
    )
    parser.add_argument("--reconcile-coverage", action="store_true", help="recompute coverage manifests from stored chunks for allowlisted sessions and exit")
    parser.add_argument("--allow-full-reconcile", action="store_true", help="explicitly allow full-DB coverage reconciliation without --session-id-hash/--session-list")
    parser.add_argument("--tool-evidence", action="store_true", help="second pass: store tool_evidence_bundle docs and exit")
    parser.add_argument(
        "--corrective-current-source",
        action="store_true",
        help="one Codex corrective current-source import; requires --dry-run and a private admission manifest",
    )
    parser.add_argument("--target-manifest", default="", help="Path to transcript_backfill_target_manifest.v1 JSON")
    parser.add_argument("--build-target-manifest", default="", help="Write a pinned target manifest for exactly one --provider and exit")
    parser.add_argument("--manifest-root-alias", default="", help="Root alias recorded in --build-target-manifest entries")
    parser.add_argument("--manifest-source-suffix", action="append", default=None, help="Only include source files whose name ends with this suffix (repeatable)")
    parser.add_argument("--wave", default="wave_custom", help="Wave label recorded in --build-target-manifest")
    parser.add_argument("--batch-id", default="", help="Explicit batch identifier bound to live v2 approval")
    parser.add_argument("--offset", type=int, default=None, help="Zero-based offset into ordered manifest entries")
    parser.add_argument("--batch-size", type=int, default=None, help="Maximum manifest entries to select from offset")
    parser.add_argument("--session-list", default="", help="Path to JSON array or newline-delimited sha256:<hex> allowlist")
    parser.add_argument("--session-id-hash", action="append", default=None, help="Explicit sha256:<hex> session allowlist; repeatable")
    parser.add_argument(
        "--resume-from-ledger",
        default="",
        help=(
            "Resume an incomplete retained ledger path directly (fail-closed on any historical "
            "unresolved write_intent, write_outcome_uncertain, or partial_write_aborted). "
            "When specified without --ledger-out in live mode, reuses this path as the active "
            "ledger; specifying a different --ledger-out fails closed with "
            "resume_ledger_out_mismatch. Rejected with ledger_already_completed once run_completed "
            "is durable. PR1 has no automatic resolution or artifact cleanup."
        ),
    )
    parser.add_argument("--validate-only", action="store_true", help="Write-free parse/chunk/redaction/locator validation")
    parser.add_argument("--stop-on-error", action="store_true", help="Stop immediately on the first session error")
    parser.add_argument("--max-errors", type=int, default=None, help="Maximum errors before stopping")
    parser.add_argument("--max-conflicts", type=int, default=None, help="Maximum conflicts before stopping")
    parser.add_argument(
        "--ledger-out",
        default="",
        help=(
            "New ledger path for live runs (may be omitted when --resume-from-ledger is given "
            "in live mode). Existing paths are rejected with ledger_already_exists unless "
            "--resume-from-ledger points at the exact same path (mismatch fails with "
            "resume_ledger_out_mismatch). Ledger, fence, anchor, and journal are always "
            "retained for manual archival."
        ),
    )
    parser.add_argument("--classify-targets", action="store_true", help="Read-only CouchDB pre-classification for --target-manifest")
    parser.add_argument(
        "--rollback-ledger",
        default="",
        help=(
            "Offline dry-run verification/planning for ledger rollback (requires --dry-run in PR1; "
            "uses an empty in-memory store so missing counts do not reflect live DB state; "
            "live deletion is disabled and deferred to a separate maintenance PR/runbook)"
        ),
    )
    parser.add_argument(
        "--resolve-uncertain",
        action="store_true",
        help=(
            "Diagnostic-only read-only DB inspection for write_intent/uncertain ledger entries "
            "(never mutates the ledger, never writes to DB, and never unblocks --resume-from-ledger)"
        ),
    )
    parser.add_argument("--max-writes-per-sec", type=float, default=None, help="Write-rate cap (> 0) across sequential writes")
    parser.add_argument("--inter-session-delay-ms", type=int, default=None, help="Fixed sleep delay (ms) between sessions")
    parser.add_argument("--max-chunks-per-batch", type=int, default=None, help="Stop cleanly before exceeding chunk count budget")
    parser.add_argument("--request-timeout-sec", type=float, default=30.0, help="HTTP timeout per CouchDB request in seconds")

    args = parser.parse_args(argv if argv is not None else None)
    effective_argv = list(sys.argv[1:] if argv is None else argv)

    if args.ledger_out and (args.validate_only or args.classify_targets):
        print(json.dumps({
            "schema_version": MIGRATION_CLI_SCHEMA_VERSION,
            "status": "error",
            "error_class": "ledger_out_unsupported_for_read_only_mode",
            "dry_run": bool(args.dry_run),
            "mutation_performed": False,
            "network_used": False,
        }, sort_keys=True))
        return 2
    requested_providers = args.provider or []
    if "hermes" in requested_providers and not args.hermes_admission_manifest:
        print(json.dumps({"status": "error", "error_class": "hermes_admission_manifest_required", "dry_run": bool(args.dry_run), "mutation_performed": False, "network_used": False}, sort_keys=True))
        return 2
    effective_providers = args.provider or list(MIGRATION_PROVIDERS)
    if "hermes" in effective_providers and args.hermes_admission_manifest and not args.dry_run and not args.strict_put_if_absent:
        print(json.dumps({"status": "error", "error_class": "hermes_requires_strict_put_if_absent", "dry_run": False, "mutation_performed": False, "network_used": False}, sort_keys=True))
        return 2

    if args.tool_evidence and args.limit is not None:
        print(json.dumps({
            "schema_version": MIGRATION_CLI_SCHEMA_VERSION,
            "status": "error",
            "error_class": _TOOL_EVIDENCE_LIMIT_ERROR,
            "dry_run": bool(args.dry_run),
            "mutation_performed": False,
            "network_used": False,
        }, sort_keys=True))
        return 2

    if args.target_manifest and args.limit is not None:
        print(json.dumps({
            "schema_version": MIGRATION_CLI_SCHEMA_VERSION,
            "status": "error",
            "error_class": "target_manifest_rejects_limit",
            "dry_run": bool(args.dry_run),
            "mutation_performed": False,
            "network_used": False,
        }, sort_keys=True))
        return 2

    roots_override: dict[str, Path] = {}
    for raw in args.source_root or []:
        if "=" not in raw:
            print(json.dumps({"status": "error", "error_class": "bad_source_root", "mutation_performed": False, "network_used": False}, sort_keys=True))
            return 2
        prov, _, p = raw.partition("=")
        roots_override[prov.strip()] = Path(p.strip()).expanduser()
    hermes_manifest = None
    if args.hermes_admission_manifest:
        try:
            hermes_manifest = load_hermes_admission_manifest(args.hermes_admission_manifest)
        except ValueError:
            print(json.dumps({"status": "error", "error_class": "hermes_admission_manifest_invalid", "dry_run": bool(args.dry_run), "mutation_performed": False, "network_used": False}, sort_keys=True))
            return 2

    if args.corrective_current_source:
        if not args.dry_run:
            print(json.dumps({
                "status": "error",
                "error_class": "corrective_import_requires_dry_run",
                "dry_run": False,
                "mutation_performed": False,
                "network_used": False,
            }, sort_keys=True))
            return 2
        if args.source_root:
            print(json.dumps({
                "status": "error",
                "error_class": "corrective_import_rejects_source_root",
                "dry_run": True,
                "mutation_performed": False,
                "network_used": False,
            }, sort_keys=True))
            return 2
        if (
            args.provider
            or args.limit is not None
            or args.tool_evidence
            or args.reconcile_coverage
            or args.approval
            or args.runtime_dir
            or args.hermes_admission_manifest
            or args.strict_put_if_absent
            or args.target_manifest
            or args.validate_only
            or args.classify_targets
            or args.rollback_ledger
            or args.resolve_uncertain
            or args.session_list
            or args.session_id_hash
            or args.resume_from_ledger
            or args.ledger_out
        ):
            print(json.dumps({
                "status": "error",
                "error_class": "corrective_import_rejects_legacy_target_flags",
                "dry_run": True,
                "mutation_performed": False,
                "network_used": False,
            }, sort_keys=True))
            return 2
        if not args.locator_admission_manifest:
            print(json.dumps({
                "status": "error",
                "error_class": "corrective_import_requires_locator_admission_manifest",
                "dry_run": True,
                "mutation_performed": False,
                "network_used": False,
            }, sort_keys=True))
            return 2
        try:
            locator_manifest, admission, project = load_corrective_locator_admission_manifest(
                args.locator_admission_manifest
            )
        except ValueError:
            print(json.dumps({
                "status": "error",
                "error_class": "corrective_import_manifest_invalid",
                "dry_run": True,
                "mutation_performed": False,
                "network_used": False,
            }, sort_keys=True))
            return 2
        report = run_corrective_current_import(
            store=InMemoryCouchDBSourceStore(),
            locator_manifest=locator_manifest,
            admission=admission,
            project=project,
        )
        report["status"] = "ok" if report["errors"] == 0 else "error"
        print(json.dumps(report, sort_keys=True))
        return 0 if report["errors"] == 0 else 1

    try:
        session_allowlist = load_session_id_hashes(
            args.session_list or None, args.session_id_hash
        )
    except ValueError as exc:
        print(json.dumps({
            "schema_version": MIGRATION_CLI_SCHEMA_VERSION,
            "status": "error",
            "error_class": str(exc),
            "dry_run": bool(args.dry_run),
            "mutation_performed": False,
            "network_used": False,
        }, sort_keys=True))
        return 2

    target_manifest = None
    if args.target_manifest:
        try:
            target_manifest = load_target_manifest(args.target_manifest)
        except ValueError as exc:
            print(json.dumps({
                "schema_version": MIGRATION_CLI_SCHEMA_VERSION,
                "status": "error",
                "error_class": str(exc).split(":", 1)[0].strip() or "target_manifest_invalid",
                "dry_run": bool(args.dry_run),
                "mutation_performed": False,
                "network_used": False,
            }, sort_keys=True))
            return 2

    roots = default_source_roots()
    roots.update(roots_override)

    if args.build_target_manifest:
        if len(requested_providers) != 1:
            print(json.dumps({
                "schema_version": MIGRATION_CLI_SCHEMA_VERSION,
                "status": "error",
                "error_class": "build_manifest_requires_single_provider",
                "dry_run": True,
                "mutation_performed": False,
                "network_used": False,
            }, sort_keys=True))
            return 2
        provider = requested_providers[0]
        root = roots.get(provider)
        if root is None or not Path(root).is_dir():
            print(json.dumps({
                "schema_version": MIGRATION_CLI_SCHEMA_VERSION,
                "status": "error",
                "error_class": "manifest_source_root_missing",
                "dry_run": True,
                "mutation_performed": False,
                "network_used": False,
            }, sort_keys=True))
            return 2
        root_path = Path(root)
        root_alias = args.manifest_root_alias or provider
        source_paths = enumerate_provider_files(provider, root_path)
        if args.manifest_source_suffix:
            suffixes = tuple(
                suffix.lower() for suffix in args.manifest_source_suffix if suffix
            )
            source_paths = [
                path
                for path in source_paths
                if any(path.name.lower().endswith(suffix) for suffix in suffixes)
            ]
        entries, excluded_count, excluded_reasons = build_manifest_entries_from_paths(
            provider=provider,
            root=root_path,
            paths=source_paths,
            root_alias=root_alias,
            locator_builder=build_source_locator,
        )
        if not entries:
            print(json.dumps({
                "schema_version": MIGRATION_CLI_SCHEMA_VERSION,
                "status": "error",
                "error_class": "manifest_has_no_valid_entries",
                "dry_run": True,
                "mutation_performed": False,
                "network_used": False,
                "excluded_file_count": excluded_count,
                "excluded_reason_counts": excluded_reasons,
            }, sort_keys=True))
            return 1
        payload = build_target_manifest_payload(
            provider=provider,
            wave=args.wave,
            root_aliases=[root_alias],
            entries=entries,
            excluded_file_count=excluded_count,
            excluded_reason_counts=excluded_reasons,
        )
        output_path = Path(args.build_target_manifest)
        output_path.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(
            output_path,
            os.O_WRONLY | os.O_CREAT | os.O_TRUNC,
            0o600,
        )
        try:
            os.fchmod(fd, 0o600)
        except Exception:
            os.close(fd)
            raise
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, sort_keys=True, indent=2)
            handle.write("\n")
        print(json.dumps({
            "schema_version": MIGRATION_CLI_SCHEMA_VERSION,
            "status": "ok",
            "provider": provider,
            "files_found": len(source_paths),
            "entries": len(entries),
            "excluded_file_count": excluded_count,
            "excluded_reason_counts": excluded_reasons,
            "manifest_sha256": payload["manifest_sha256"],
            "local_manifest_written": True,
            "mutation_performed": False,
            "network_used": False,
        }, sort_keys=True))
        return 0

    if (
        (args.max_errors is not None and args.max_errors < 0)
        or (args.max_conflicts is not None and args.max_conflicts < 0)
    ):
        print(json.dumps({
            "schema_version": MIGRATION_CLI_SCHEMA_VERSION,
            "status": "error",
            "error_class": "invalid_threshold",
            "dry_run": bool(args.dry_run),
            "mutation_performed": False,
            "network_used": False,
        }, sort_keys=True))
        return 2
    if args.stop_on_error and args.max_errors is not None and args.max_errors > 1:
        print(json.dumps({
            "schema_version": MIGRATION_CLI_SCHEMA_VERSION,
            "status": "error",
            "error_class": "conflicting_error_stop_flags",
            "dry_run": bool(args.dry_run),
            "mutation_performed": False,
            "network_used": False,
        }, sort_keys=True))
        return 2
    if args.max_writes_per_sec is not None and (
        not math.isfinite(args.max_writes_per_sec) or args.max_writes_per_sec <= 0
    ):
        print(json.dumps({
            "schema_version": MIGRATION_CLI_SCHEMA_VERSION,
            "status": "error",
            "error_class": "invalid_max_writes_per_sec",
            "dry_run": bool(args.dry_run),
            "mutation_performed": False,
            "network_used": False,
        }, sort_keys=True))
        return 2
    if args.inter_session_delay_ms is not None and args.inter_session_delay_ms < 0:
        print(json.dumps({
            "schema_version": MIGRATION_CLI_SCHEMA_VERSION,
            "status": "error",
            "error_class": "invalid_inter_session_delay_ms",
            "dry_run": bool(args.dry_run),
            "mutation_performed": False,
            "network_used": False,
        }, sort_keys=True))
        return 2

    if args.resolve_uncertain:
        if (
            args.target_manifest
            or args.rollback_ledger
            or args.tool_evidence
            or args.reconcile_coverage
            or args.classify_targets
            or args.validate_only
        ):
            print(json.dumps({
                "schema_version": MIGRATION_CLI_SCHEMA_VERSION,
                "status": "error",
                "error_class": "conflicting_mode_flags",
                "dry_run": bool(args.dry_run),
                "mutation_performed": False,
                "network_used": False,
            }, sort_keys=True))
            return 2
        if not args.ledger_out and not args.resume_from_ledger:
            print(json.dumps({
                "schema_version": MIGRATION_CLI_SCHEMA_VERSION,
                "status": "error",
                "error_class": "ledger_out_required",
                "dry_run": bool(args.dry_run),
                "mutation_performed": False,
                "network_used": False,
            }, sort_keys=True))
            return 2
        try:
            store = build_store_from_env(
                ensure_db=False,
                request_timeout_seconds=args.request_timeout_sec,
            )
        except ValueError as exc:
            print(json.dumps({
                "schema_version": MIGRATION_CLI_SCHEMA_VERSION,
                "status": "error",
                "error_class": "store_configuration_invalid",
                "reason": str(exc),
                "dry_run": bool(args.dry_run),
                "mutation_performed": False,
                "network_used": False,
            }, sort_keys=True))
            return 2
        source_ledger = args.resume_from_ledger or args.ledger_out
        try:
            report = run_resolve_uncertain(
                store=store,
                ledger_path=source_ledger,
                batch_id=args.batch_id,
                dry_run=args.dry_run,
            )
        except ValueError as exc:
            print(json.dumps({
                "schema_version": MIGRATION_CLI_SCHEMA_VERSION,
                "status": "error",
                "error_class": str(exc).split(":", 1)[0].strip() or "resolve_uncertain_failed",
                "dry_run": bool(args.dry_run),
                "mutation_performed": False,
                "network_used": False,
            }, sort_keys=True))
            return 2
        print(json.dumps(report, sort_keys=True))
        return 0 if report["status"] == "ok" else 1

    if args.validate_only:
        try:
            report = run_validate_only(
                roots=roots,
                providers=args.provider or ([target_manifest.provider] if target_manifest else [p for p in MIGRATION_PROVIDERS if p != "hermes"]),
                manifest=target_manifest,
                session_allowlist=session_allowlist or None,
                offset=args.offset,
                batch_size=args.batch_size,
                resume_from_ledger=args.resume_from_ledger or None,
                locator_builder=build_source_locator,
                enumerate_fn=enumerate_provider_files,
            )
        except ValueError as exc:
            print(json.dumps({
                "schema_version": MIGRATION_CLI_SCHEMA_VERSION,
                "status": "error",
                "error_class": str(exc).split(":", 1)[0].strip() or "validate_only_failed",
                "dry_run": True,
                "mutation_performed": False,
                "network_used": False,
            }, sort_keys=True))
            return 2
        print(json.dumps(report, sort_keys=True))
        return 0 if report["status"] == "ok" else 1

    if args.classify_targets:
        if target_manifest is None:
            print(json.dumps({
                "schema_version": MIGRATION_CLI_SCHEMA_VERSION,
                "status": "error",
                "error_class": "target_manifest_required",
                "dry_run": bool(args.dry_run),
                "mutation_performed": False,
                "network_used": False,
            }, sort_keys=True))
            return 2
        try:
            store = (
                InMemoryCouchDBSourceStore()
                if args.dry_run
                else build_store_from_env(
                    ensure_db=False,
                    request_timeout_seconds=args.request_timeout_sec,
                )
            )
        except ValueError as exc:
            print(json.dumps({
                "schema_version": MIGRATION_CLI_SCHEMA_VERSION,
                "status": "error",
                "error_class": "store_configuration_invalid",
                "reason": str(exc),
                "dry_run": bool(args.dry_run),
                "mutation_performed": False,
                "network_used": False,
            }, sort_keys=True))
            return 2
        try:
            report = run_classify_targets(
                store=store,
                manifest=target_manifest,
                roots=roots,
                session_allowlist=session_allowlist or None,
                offset=args.offset,
                batch_size=args.batch_size,
                locator_builder=build_source_locator,
            )
        except CouchDBError as exc:
            print(json.dumps({
                "schema_version": MIGRATION_CLI_SCHEMA_VERSION,
                "status": "error",
                "error_class": f"couchdb_http_{exc.status_code}" if exc.status_code else "couchdb_error",
                "dry_run": bool(args.dry_run),
                "mutation_performed": False,
                "network_used": not args.dry_run,
            }, sort_keys=True))
            return 1
        print(json.dumps(report, sort_keys=True))
        return 0 if report["status"] == "ok" else 1

    if args.rollback_ledger:
        rollback_path = Path(args.rollback_ledger)
        if not args.dry_run:
            print(json.dumps({
                "schema_version": MIGRATION_CLI_SCHEMA_VERSION,
                "status": "error",
                "error_class": "rollback_live_disabled_in_pr1",
                "dry_run": False,
                "mutation_performed": False,
                "network_used": False,
            }, sort_keys=True))
            return 2

        try:
            ledger_snapshot = read_verified_ledger_snapshot(rollback_path)
            rb_counts = inspect_rollback_ledger_counts(ledger_snapshot)
        except (OSError, ValueError) as exc:
            print(json.dumps({
                "schema_version": MIGRATION_CLI_SCHEMA_VERSION,
                "status": "error",
                "error_class": (
                    "rollback_ledger_unreadable"
                    if isinstance(exc, OSError)
                    else str(exc) or "rollback_ledger_invalid"
                ),
                "dry_run": True,
                "mutation_performed": False,
                "network_used": False,
            }, sort_keys=True))
            return 2

        rb_approval_payload: dict | None = None
        if args.approval:
            rollback_batch_id = args.batch_id or "rollback"
            approval_err, rb_approval_payload = _live_v2_approval_error(
                args.approval,
                operation=MIGRATION_ROLLBACK_OPERATION,
                effective_argv=effective_argv,
                target_manifest_sha256=ledger_snapshot.sha256,
                batch_id=rollback_batch_id,
                requested_sessions=rb_counts["sessions"],
                requested_max_docs=rb_counts["docs"],
                requested_writes_per_sec=args.max_writes_per_sec,
            )
            if approval_err is not None:
                print(json.dumps(approval_err, sort_keys=True))
                return 1

        rb_limits = (rb_approval_payload or {}).get("limits") or {}
        try:
            report = run_rollback_ledger(
                store=InMemoryCouchDBSourceStore(),
                ledger_snapshot=ledger_snapshot,
                expected_ledger_sha256=ledger_snapshot.sha256,
                dry_run=True,
                store_mode="offline_empty_in_memory",
                max_sessions=rb_limits.get("max_sessions"),
                max_docs=rb_limits.get("max_docs"),
            )
        except ValueError as exc:
            print(json.dumps({
                "schema_version": MIGRATION_CLI_SCHEMA_VERSION,
                "status": "error",
                "error_class": str(exc),
                "dry_run": True,
                "mutation_performed": False,
                "network_used": False,
            }, sort_keys=True))
            return 2
        print(json.dumps(report, sort_keys=True))
        return 0 if report["status"] == "ok" else 1

    if args.tool_evidence:
        approval_error = _live_approval_error(args.approval, dry_run=args.dry_run, effective_argv=effective_argv)
        if approval_error is not None:
            print(json.dumps(approval_error, sort_keys=True))
            return 1
        store = InMemoryCouchDBSourceStore() if args.dry_run else build_store_from_env()
        runtime_dir = Path(args.runtime_dir) if args.runtime_dir else None
        source_context_seed_errors = 0
        if args.dry_run:
            # Full-generation evidence storage resolves the current source set,
            # including its transcript session and chunks. Seed that context only
            # in the disposable store, without limiting by source file: the tool
            # evidence limit applies later to complete selected sessions.
            seed_report = run_migration(
                store=store,
                roots=roots,
                providers=args.provider,
                runtime_dir=runtime_dir,
                hermes_manifest=hermes_manifest,
                dry_run=True,
                session_id_hashes=args.session_id_hash,
            )
            source_context_seed_errors = seed_report["errors"]
        report = run_tool_evidence(
            store=store, roots=roots, providers=args.provider, limit=args.limit,
            runtime_dir=runtime_dir,
            session_id_hashes=args.session_id_hash,
        )
        if args.dry_run:
            report["source_context_seed_errors"] = source_context_seed_errors
            report["errors"] += source_context_seed_errors
        report["status"] = "ok" if report["errors"] == 0 else "error"
        print(json.dumps(report, sort_keys=True))
        return 0 if report["errors"] == 0 else 1

    if args.reconcile_coverage:
        if not session_allowlist and not args.allow_full_reconcile:
            print(json.dumps({
                "schema_version": MIGRATION_CLI_SCHEMA_VERSION,
                "status": "error",
                "error_class": "reconcile_allowlist_required",
                "dry_run": bool(args.dry_run),
                "mutation_performed": False,
                "network_used": False,
            }, sort_keys=True))
            return 2
        approval_error = _live_approval_error(args.approval, dry_run=args.dry_run, effective_argv=effective_argv)
        if approval_error is not None:
            print(json.dumps(approval_error, sort_keys=True))
            return 1
        try:
            store = build_store_from_env(
                ensure_db=False,
                request_timeout_seconds=args.request_timeout_sec,
            )
        except ValueError as exc:
            print(json.dumps({
                "schema_version": MIGRATION_CLI_SCHEMA_VERSION,
                "status": "error",
                "error_class": "store_configuration_invalid",
                "reason": str(exc),
                "dry_run": bool(args.dry_run),
                "mutation_performed": False,
                "network_used": False,
            }, sort_keys=True))
            return 2
        report = reconcile_coverage(
            store,
            session_id_hashes=session_allowlist,
            allow_full_reconcile=args.allow_full_reconcile,
            dry_run=args.dry_run,
        )
        print(json.dumps(report, sort_keys=True))
        return 0 if report.get("status") == "ok" else 1

    if target_manifest is not None:
        effective_ledger_out = args.ledger_out or (
            args.resume_from_ledger if not args.dry_run else ""
        )
        if not args.dry_run:
            if not args.strict_put_if_absent:
                print(json.dumps({
                    "schema_version": MIGRATION_CLI_SCHEMA_VERSION,
                    "status": "error",
                    "error_class": "manifest_live_requires_strict_put_if_absent",
                    "dry_run": False,
                    "mutation_performed": False,
                    "network_used": False,
                }, sort_keys=True))
                return 2
            if not effective_ledger_out:
                print(json.dumps({
                    "schema_version": MIGRATION_CLI_SCHEMA_VERSION,
                    "status": "error",
                    "error_class": "ledger_out_required_for_live",
                    "dry_run": False,
                    "mutation_performed": False,
                    "network_used": False,
                }, sort_keys=True))
                return 2
            if not args.batch_id:
                print(json.dumps({
                    "schema_version": MIGRATION_CLI_SCHEMA_VERSION,
                    "status": "error",
                    "error_class": "batch_id_required",
                    "dry_run": False,
                    "mutation_performed": False,
                    "network_used": False,
                }, sort_keys=True))
                return 2

        def _with_live_retention(payload: Mapping[str, object]) -> dict[str, object]:
            out = dict(payload)
            if not args.dry_run and effective_ledger_out:
                retained = _retained_artifacts_for_ledger(effective_ledger_out)
                out["cleanup_required"] = False
                out["retention_required"] = bool(retained)
                out["retained_artifacts"] = retained
            return out

        ledger_handle = None
        ledger_ctx_entered = False
        same_resume_path = False
        if not args.dry_run and effective_ledger_out:
            try:
                if args.resume_from_ledger:
                    if args.ledger_out:
                        same_resume_path = _is_same_safe_ledger_path(
                            args.resume_from_ledger, args.ledger_out
                        )
                        if not same_resume_path:
                            print(json.dumps(_with_live_retention({
                                "schema_version": MIGRATION_CLI_SCHEMA_VERSION,
                                "status": "error",
                                "error_class": "resume_ledger_out_mismatch",
                                "dry_run": False,
                                "mutation_performed": False,
                                "network_used": False,
                            }), sort_keys=True))
                            return 2
                    else:
                        _resolve_safe_canonical_ledger_path(args.resume_from_ledger)
                        same_resume_path = True
                ledger_handle = open_exclusive_ledger_handle(
                    effective_ledger_out, allow_existing=same_resume_path
                )
                ledger_handle.__enter__()
                ledger_ctx_entered = True
            except (OSError, ValueError) as exc:
                if ledger_handle is not None and not ledger_ctx_entered:
                    ledger_handle.close()
                print(json.dumps(_with_live_retention({
                    "schema_version": MIGRATION_CLI_SCHEMA_VERSION,
                    "status": "error",
                    "error_class": str(exc).split(":", 1)[0].strip() or "ledger_unreadable",
                    "dry_run": False,
                    "mutation_performed": False,
                    "network_used": False,
                }), sort_keys=True))
                return 2

        try:
            resume_snapshot = None
            if args.resume_from_ledger:
                if ledger_handle is not None and same_resume_path:
                    resume_snapshot = ledger_handle.snapshot
                else:
                    try:
                        resume_snapshot = read_verified_ledger_snapshot(args.resume_from_ledger)
                    except (OSError, ValueError) as exc:
                        print(json.dumps(_with_live_retention({
                            "schema_version": MIGRATION_CLI_SCHEMA_VERSION,
                            "status": "error",
                            "error_class": str(exc).split(":", 1)[0].strip() or "resume_ledger_invalid",
                            "dry_run": bool(args.dry_run),
                            "mutation_performed": False,
                            "network_used": False,
                        }), sort_keys=True))
                        return 2

            try:
                selected_entries, _selection_meta = select_manifest_entries(
                    target_manifest,
                    session_allowlist=session_allowlist or None,
                    offset=args.offset,
                    batch_size=args.batch_size,
                    resume_ledger_snapshot=resume_snapshot,
                    expected_batch_id=(args.batch_id or None),
                )
            except ValueError as exc:
                print(json.dumps(_with_live_retention({
                    "schema_version": MIGRATION_CLI_SCHEMA_VERSION,
                    "status": "error",
                    "error_class": str(exc).split(":", 1)[0].strip() or "manifest_selection_invalid",
                    "dry_run": bool(args.dry_run),
                    "mutation_performed": False,
                    "network_used": False,
                }), sort_keys=True))
                return 2

            ledger_out_snapshot = None
            if not args.dry_run and effective_ledger_out:
                if ledger_handle is None:
                    raise ValueError("ledger_unreadable")
                try:
                    ledger_out_snapshot = ledger_handle.snapshot
                    validate_ledger_has_no_unresolved_sessions(ledger_out_snapshot)
                except (OSError, ValueError) as exc:
                    print(json.dumps(_with_live_retention({
                        "schema_version": MIGRATION_CLI_SCHEMA_VERSION,
                        "status": "error",
                        "error_class": str(exc).split(":", 1)[0].strip() or "ledger_out_has_unresolved_sessions",
                        "dry_run": False,
                        "mutation_performed": False,
                        "network_used": False,
                    }), sort_keys=True))
                    return 2

            approval_payload: dict = {}
            if not args.dry_run:
                approval_err, approval_payload = _live_v2_approval_error(
                    args.approval,
                    operation=MIGRATION_CLI_OPERATION,
                    effective_argv=effective_argv,
                    target_manifest_sha256=target_manifest.manifest_sha256,
                    batch_id=args.batch_id,
                    requested_sessions=len(selected_entries),
                    requested_writes_per_sec=args.max_writes_per_sec,
                )
                if approval_err is not None:
                    print(json.dumps(_with_live_retention(approval_err), sort_keys=True))
                    return 1
                store = build_store_from_env(
                    ensure_db=False,
                    request_timeout_seconds=args.request_timeout_sec,
                )
                db_identity = store.get_db_identity()
                approval_err, approval_payload = _live_v2_approval_error(
                    args.approval,
                    operation=MIGRATION_CLI_OPERATION,
                    effective_argv=effective_argv,
                    target_manifest_sha256=target_manifest.manifest_sha256,
                    batch_id=args.batch_id,
                    couchdb_instance_start_time=str(db_identity.get("instance_start_time") or ""),
                    requested_sessions=len(selected_entries),
                    requested_writes_per_sec=args.max_writes_per_sec,
                )
                if approval_err is not None:
                    print(json.dumps(_with_live_retention(approval_err), sort_keys=True))
                    return 1
                approved_batch_id = str(
                    ((approval_payload or {}).get("target") or {}).get("batch_id") or args.batch_id
                )
                approved_limits = (approval_payload or {}).get("limits") or {}
                if resume_snapshot is not None:
                    try:
                        selected_entries, _ = select_manifest_entries(
                            target_manifest,
                            session_allowlist=session_allowlist or None,
                            offset=args.offset,
                            batch_size=args.batch_size,
                            resume_ledger_snapshot=resume_snapshot,
                            expected_db_fingerprint={
                                "db_name": str(db_identity.get("db_name") or ""),
                                "url_fingerprint": str(db_identity.get("url_fingerprint") or ""),
                                "instance_start_time": str(db_identity.get("instance_start_time") or ""),
                            },
                            expected_batch_id=approved_batch_id,
                        )
                    except ValueError as exc:
                        print(json.dumps(_with_live_retention({
                            "schema_version": MIGRATION_CLI_SCHEMA_VERSION,
                            "status": "error",
                            "error_class": str(exc).split(":", 1)[0].strip() or "resume_ledger_invalid",
                            "dry_run": False,
                            "mutation_performed": False,
                            "network_used": False,
                        }), sort_keys=True))
                        return 2
                if (
                    approved_limits.get("max_sessions") is not None
                    and len(selected_entries) > int(approved_limits["max_sessions"])
                ):
                    print(json.dumps(_with_live_retention({
                        "schema_version": MIGRATION_CLI_SCHEMA_VERSION,
                        "error": "approval_rejected",
                        "reason": "requested sessions exceed approved limits.max_sessions",
                        "dry_run": False,
                        "mutation_performed": False,
                        "network_used": False,
                    }), sort_keys=True))
                    return 1
            else:
                store = InMemoryCouchDBSourceStore()
                approved_batch_id = args.batch_id

            if ledger_handle is not None:
                try:
                    ledger_handle.verify_path_identity()
                except ValueError as exc:
                    print(json.dumps(_with_live_retention({
                        "schema_version": MIGRATION_CLI_SCHEMA_VERSION,
                        "status": "error",
                        "error_class": str(exc).split(":", 1)[0].strip() or "ledger_out_replaced",
                        "dry_run": False,
                        "mutation_performed": False,
                        "network_used": False,
                    }), sort_keys=True))
                    return 2

            limits = (approval_payload or {}).get("limits") or {}
            thresholds = (approval_payload or {}).get("abort_thresholds") or {}
            effective_rate = _effective_write_rate(args.max_writes_per_sec, limits)
            has_max_errors_limit = args.max_errors is not None or (
                not args.dry_run and "max_errors" in thresholds
            )
            effective_stop_on_error = (
                True
                if args.stop_on_error
                else (False if has_max_errors_limit else (not args.dry_run))
            )
            report = run_manifest_migration(
                store=store,
                manifest=target_manifest,
                roots=roots,
                batch_id=approved_batch_id if not args.dry_run else args.batch_id,
                dry_run=args.dry_run,
                strict_put_if_absent=args.strict_put_if_absent,
                stop_on_error=effective_stop_on_error,
                max_errors=args.max_errors,
                max_conflicts=args.max_conflicts,
                max_writes_per_sec=effective_rate,
                inter_session_delay_ms=args.inter_session_delay_ms,
                max_chunks_per_batch=args.max_chunks_per_batch,
                max_docs=limits.get("max_docs"),
                max_sessions=limits.get("max_sessions"),
                abort_thresholds=thresholds or None,
                timeout_seconds=(approval_payload or {}).get("timeout_seconds"),
                session_allowlist=session_allowlist or None,
                offset=args.offset,
                batch_size=args.batch_size,
                resume_from_ledger=None,
                resume_ledger_snapshot=resume_snapshot,
                expected_batch_id=(approved_batch_id if not args.dry_run else (args.batch_id or None)),
                ledger_out=effective_ledger_out or None,
                ledger_out_snapshot=ledger_out_snapshot,
                ledger_out_handle=ledger_handle,
                locator_builder=build_source_locator,
            )
            print(json.dumps(report, sort_keys=True))
            if report["status"] == "ok":
                return 0
            fatal_ledger_errors = {
                "ledger_out_locked",
                "ledger_out_replaced",
                "ledger_dir_insecure",
                "ledger_fence_dir_replaced",
                "ledger_fence_file_replaced",
                "ledger_resume_identity_mismatch",
                "resume_ledger_out_mismatch",
                "resume_snapshot_mismatch",
                "resume_snapshot_requires_existing_ledger",
            }
            if (
                report.get("error_class") in fatal_ledger_errors
                or report.get("stopped_reason") in fatal_ledger_errors
            ):
                return 2
            return 1
        finally:
            if ledger_ctx_entered and ledger_handle is not None:
                ledger_handle.__exit__(None, None, None)

    if session_allowlist:
        print(json.dumps({
            "schema_version": MIGRATION_CLI_SCHEMA_VERSION,
            "status": "error",
            "error_class": "session_id_hash_requires_target_manifest",
            "dry_run": bool(args.dry_run),
            "mutation_performed": False,
            "network_used": False,
        }, sort_keys=True))
        return 2

    approval_error = _live_approval_error(args.approval, dry_run=args.dry_run, effective_argv=effective_argv)
    if approval_error is not None:
        print(json.dumps(approval_error, sort_keys=True))
        return 1

    store = InMemoryCouchDBSourceStore() if args.dry_run else build_store_from_env()
    report = run_migration(
        store=store,
        roots=roots,
        providers=args.provider,
        limit=args.limit,
        runtime_dir=Path(args.runtime_dir) if args.runtime_dir else None,
        dry_run=args.dry_run,
        hermes_manifest=hermes_manifest,
        strict_put_if_absent=args.strict_put_if_absent,
    )
    report["status"] = "ok" if report["errors"] == 0 else "error"
    print(json.dumps(report, sort_keys=True))
    return 0 if report["errors"] == 0 else 1


def _live_approval_error(approval: str, *, dry_run: bool, effective_argv: list[str]) -> dict | None:
    if dry_run:
        return None
    try:
        validate_memory_enqueue_approval(
            approval or None,
            operation=MIGRATION_CLI_OPERATION,
            command_argv=effective_argv,
        )
    except ApprovalError as exc:
        return {
            "schema_version": MIGRATION_CLI_SCHEMA_VERSION,
            "error": "approval_rejected",
            "reason": str(exc),
            "dry_run": False,
            "mutation_performed": False,
            "network_used": False,
        }
    return None


def _effective_write_rate(
    cli_rate: float | None,
    limits: dict | None,
) -> float | None:
    approved_rate = (limits or {}).get("max_writes_per_sec")
    approved_val = (
        float(approved_rate)
        if approved_rate is not None
        and not isinstance(approved_rate, bool)
        and isinstance(approved_rate, (int, float))
        and math.isfinite(float(approved_rate))
        and float(approved_rate) > 0
        else None
    )
    if cli_rate is not None:
        if not math.isfinite(cli_rate) or cli_rate <= 0:
            raise ValueError("invalid_max_writes_per_sec")
        if approved_val is not None:
            return min(float(cli_rate), approved_val)
        return float(cli_rate)
    return approved_val


def _live_v2_approval_error(
    approval: str,
    *,
    operation: str,
    effective_argv: list[str],
    target_manifest_sha256: str,
    batch_id: str,
    couchdb_instance_start_time: str | None = None,
    requested_sessions: int | None = None,
    requested_max_docs: int | None = None,
    requested_writes_per_sec: float | None = None,
) -> tuple[dict | None, dict | None]:
    from .couchdb_http_store import DEFAULT_COUCHDB_DB

    url = str(os.environ.get("COUCHDB_URL") or "").strip().rstrip("/")
    db = str(os.environ.get("COUCHDB_DB") or DEFAULT_COUCHDB_DB).strip()
    if not url:
        return (
            {
                "schema_version": MIGRATION_CLI_SCHEMA_VERSION,
                "error": "approval_rejected",
                "reason": "COUCHDB_URL is required to bind live approval target",
                "dry_run": False,
                "mutation_performed": False,
                "network_used": False,
            },
            None,
        )
    try:
        payload = validate_transcript_migration_approval(
            approval or None,
            operation=operation,
            command_argv=effective_argv,
            couchdb_url_fingerprint=sha256_hash(url),
            couchdb_db=db,
            target_manifest_sha256=target_manifest_sha256,
            batch_id=batch_id,
            couchdb_instance_start_time=couchdb_instance_start_time,
            requested_sessions=requested_sessions,
            requested_max_docs=requested_max_docs,
            requested_writes_per_sec=requested_writes_per_sec,
        )
    except ApprovalError as exc:
        return (
            {
                "schema_version": MIGRATION_CLI_SCHEMA_VERSION,
                "error": "approval_rejected",
                "reason": str(exc),
                "dry_run": False,
                "mutation_performed": False,
                "network_used": False,
            },
            None,
        )
    return None, payload


__all__ = [
    "MIGRATION_PROVIDERS",
    "default_source_roots",
    "enumerate_provider_files",
    "extract_cwd",
    "extract_cwd_from_bytes",
    "load_hermes_admission_manifest",
    "build_gemini_json_fixture_payload",
    "build_gemini_json_fixture_payload_from_bytes",
    "build_source_locator",
    "convert_gemini_json_to_fixture",
    "temporary_gemini_fixture",
    "build_store_from_env",
    "run_migration",
    "reconcile_coverage",
    "load_corrective_locator_admission_manifest",
    "run_corrective_current_import",
    "main",
]


if __name__ == "__main__":
    raise SystemExit(main())
