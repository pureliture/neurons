"""Controlled backfill planning, pre-classification, execution, and CAS rollback.

Supports target-freeze manifests (``transcript_backfill_target_manifest.v1``),
write-free validation, read-only CouchDB pre-classification, ledger-tracked
resumption, numeric abort gates, and conditional revision-checked rollback.

Raw transcript bodies, raw session IDs, secrets, and host absolute paths must
never appear in ledger entries or public reports emitted by this module.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable, Iterable, Mapping, Sequence

from ..session_memory.transcript_model import canonicalize_provider
from .couchdb_http_store import CouchDBError
from .source_store import SourceStoreConflict, StoredRevision
from .document_model import (
    SourceDocType,
    active_source_revision_pointer_doc_id,
    coverage_manifest_doc_id,
    projection_state_doc_id,
    retention_manifest_doc_id,
    session_doc_id,
    sha256_hash,
)
from .historical_import import (
    ImportResult,
    ImportStatus,
    PlannedHistoricalSource,
    SourceLocator,
    import_historical_source,
    plan_historical_source,
)

TARGET_MANIFEST_SCHEMA_VERSION = "transcript_backfill_target_manifest.v1"
LEDGER_SCHEMA_VERSION = "transcript_migration_ledger.v1"
_SHA256_RE = re.compile(r"^sha256:[0-9a-f]{64}$")
_PR1_SUPPORTED_FORMATS = frozenset({"jsonl", "json", "jsonl_zst"})
_PR1_SUPPORTED_COMPRESSIONS = frozenset({"none", "zstd"})
_RESUME_BLOCKING_STATUSES = frozenset(
    {
        ImportStatus.PARTIAL_WRITE_ABORTED,
        ImportStatus.SOURCE_STORE_CONFLICT,
        ImportStatus.ACTIVE_SOURCE_REVISION_BLOCKED,
        ImportStatus.ACTIVE_SOURCE_REVISION_UNCERTAIN,
        ImportStatus.LEAK_BLOCKED,
        ImportStatus.SOURCE_UNAVAILABLE,
        "readback_verification_failed",
        "error",
    }
)
_PRE_STATES = frozenset(
    {
        "NEW",
        "COMPLETE_EXISTING",
        "PARTIAL",
        "CONFLICT",
        "TOMBSTONE_PRESENT",
        "ACTIVE_POINTER_PRESENT",
    }
)


@dataclass(frozen=True)
class ManifestSourceFile:
    root_alias: str
    relative_path: str
    format: str
    compression: str
    byte_size: int
    mtime_ns: int
    raw_sha256: str
    shard_order: int | None = None


@dataclass(frozen=True)
class TargetManifestEntry:
    entry_seq: int
    provider: str
    session_id_hash: str
    source_files: tuple[ManifestSourceFile, ...]
    canonical_locator_hash: str = ""
    project: str = ""
    project_authority_source: str = ""
    project_ambiguous: bool = False
    expected_doc_families: Mapping[str, object] | None = None
    pre_classification: str = "UNCLASSIFIED"


@dataclass(frozen=True)
class TargetManifest:
    schema_version: str
    created_at_utc: str
    provider: str
    wave: str
    root_aliases: tuple[str, ...]
    manifest_sha256: str
    entries: tuple[TargetManifestEntry, ...]
    total_sessions: int
    total_source_files: int
    excluded_file_count: int = 0


def compute_file_sha256(path: Path) -> str:
    """Compute ``sha256:<hex>`` of a regular file via bounded streaming reads."""

    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while chunk := handle.read(65_536):
            digest.update(chunk)
    return "sha256:" + digest.hexdigest()


def compute_target_manifest_sha256(entries: Sequence[Mapping[str, object]]) -> str:
    """Deterministic digest over the canonical ordered entries array."""

    encoded = json.dumps(
        list(entries),
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
    )
    return sha256_hash(encoded)


def build_target_manifest_payload(
    *,
    provider: str,
    wave: str,
    root_aliases: Sequence[str],
    entries: Sequence[Mapping[str, object]],
    created_at_utc: str = "",
    excluded_file_count: int = 0,
    excluded_reason_counts: Mapping[str, int] | None = None,
) -> dict[str, object]:
    """Build a schema-valid target manifest dict with computed ``manifest_sha256``."""

    ordered_entries = list(entries)
    total_source_files = sum(
        len(entry.get("source_files") or ())
        for entry in ordered_entries
        if isinstance(entry, Mapping)
    )
    return {
        "schema_version": TARGET_MANIFEST_SCHEMA_VERSION,
        "created_at_utc": created_at_utc
        or datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "provider": canonicalize_provider(provider),
        "wave": str(wave),
        "root_aliases": list(root_aliases),
        "total_sessions": len(ordered_entries),
        "total_source_files": total_source_files,
        "excluded_file_count": int(excluded_file_count),
        "excluded_reason_counts": dict(excluded_reason_counts or {}),
        "manifest_sha256": compute_target_manifest_sha256(ordered_entries),
        "entries": ordered_entries,
    }


def build_manifest_entries_from_paths(
    *,
    provider: str,
    root: Path,
    paths: Sequence[Path],
    root_alias: str,
    locator_builder: Callable[..., SourceLocator] | None = None,
) -> tuple[list[dict[str, object]], int, dict[str, int]]:
    """Build pinned manifest entries by planning each source without writes.

    Returns ``(entries, excluded_count, excluded_reason_counts)``.  A source
    that cannot be parsed is excluded instead of guessed; the caller must report
    the exclusion counts and keep the original files untouched.
    """

    build_locator = locator_builder or _default_locator_builder
    root_path = Path(root).resolve()
    entries: list[dict[str, object]] = []
    excluded_reasons: dict[str, int] = {}
    seen_session_hashes: set[str] = set()
    entry_seq = 0

    for path in paths:
        source_path = Path(path)
        try:
            resolved = source_path.resolve()
            if not resolved.is_relative_to(root_path):
                raise ValueError("source_outside_root")
            locator = build_locator(provider, source_path)
            planned = plan_historical_source(locator=locator)
        except Exception as exc:  # noqa: BLE001 - classify, never leak source detail
            reason = (
                str(exc).split(":", 1)[0].strip()
                if isinstance(exc, ValueError)
                else type(exc).__name__
            )
            reason = reason or "source_plan_failed"
            excluded_reasons[reason] = excluded_reasons.get(reason, 0) + 1
            continue

        if isinstance(planned, ImportResult):
            reason = planned.notes[0] if planned.notes else planned.status
            excluded_reasons[reason] = excluded_reasons.get(reason, 0) + 1
            continue
        if planned.session_id_hash in seen_session_hashes:
            excluded_reasons["duplicate_session_id_hash"] = (
                excluded_reasons.get("duplicate_session_id_hash", 0) + 1
            )
            continue
        seen_session_hashes.add(planned.session_id_hash)

        try:
            stat = source_path.stat()
            relative_path = str(source_path.relative_to(Path(root)))
            raw_sha256 = compute_file_sha256(source_path)
        except (OSError, ValueError) as exc:
            reason = type(exc).__name__ if not isinstance(exc, ValueError) else str(exc)
            excluded_reasons[reason] = excluded_reasons.get(reason, 0) + 1
            continue

        name = source_path.name.lower()
        if name.endswith(".jsonl.zst"):
            fmt, compression = "jsonl_zst", "zstd"
        elif source_path.suffix.lower() == ".json":
            fmt, compression = "json", "none"
        else:
            fmt, compression = "jsonl", "none"

        entry_seq += 1
        resolution = planned.resolution
        project = str(getattr(resolution, "project", ""))
        project_authority_source = str(getattr(resolution, "source", ""))
        project_ambiguous = bool(getattr(resolution, "ambiguous", False))
        entries.append(
            {
                "entry_seq": entry_seq,
                "provider": provider,
                "session_id_hash": planned.session_id_hash,
                "source_files": [
                    {
                        "root_alias": root_alias,
                        "relative_path": relative_path,
                        "format": fmt,
                        "compression": compression,
                        "byte_size": stat.st_size,
                        "mtime_ns": stat.st_mtime_ns,
                        "raw_sha256": raw_sha256,
                        "shard_order": None,
                    }
                ],
                "canonical_locator_hash": planned.source_locator_hash,
                "project": project,
                "project_authority_source": project_authority_source,
                "project_ambiguous": project_ambiguous,
                "expected_doc_families": {
                    "session_doc_id": session_doc_id(planned.session_id_hash),
                    "coverage_manifest_doc_id": coverage_manifest_doc_id(
                        planned.session_id_hash
                    ),
                    "expected_chunk_count": len(planned.chunk_docs),
                    "expected_chunk_doc_ids_digest": sha256_hash(
                        "\n".join(sorted(planned.expected_chunk_doc_ids))
                    ),
                    "expected_source_hash": planned.source_hash,
                    "expected_tool_evidence_bundle_count": 0,
                },
                "pre_classification": "UNCLASSIFIED",
            }
        )

    return entries, sum(excluded_reasons.values()), excluded_reasons


def _require_sha256(value: object, context: str) -> str:
    if not isinstance(value, str) or _SHA256_RE.fullmatch(value) is None:
        raise ValueError(f"target_manifest_invalid: {context}")
    return value


def _validate_relative_path(raw_path: object) -> str:
    if not isinstance(raw_path, str) or not raw_path or "\x00" in raw_path:
        raise ValueError("target_manifest_invalid: source relative_path")
    rel = Path(raw_path)
    if rel.is_absolute() or ".." in rel.parts:
        raise ValueError("target_manifest_invalid: unsafe relative_path")
    return raw_path


def load_target_manifest(path: Path | str) -> TargetManifest:
    """Load and validate a ``transcript_backfill_target_manifest.v1`` file."""

    try:
        payload = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError("target_manifest_invalid: unreadable_json") from exc
    if not isinstance(payload, dict):
        raise ValueError("target_manifest_invalid: root_not_object")
    if payload.get("schema_version") != TARGET_MANIFEST_SCHEMA_VERSION:
        raise ValueError("target_manifest_invalid: unsupported_schema")

    raw_entries = payload.get("entries")
    if not isinstance(raw_entries, list) or not raw_entries:
        raise ValueError("target_manifest_invalid: empty_entries")
    if not all(isinstance(item, dict) for item in raw_entries):
        raise ValueError("target_manifest_invalid: entry_not_object")

    manifest_sha256 = _require_sha256(payload.get("manifest_sha256"), "manifest_sha256")
    if manifest_sha256 != compute_target_manifest_sha256(raw_entries):
        raise ValueError("target_manifest_invalid: manifest_sha256_mismatch")

    total_sessions = payload.get("total_sessions")
    if (
        isinstance(total_sessions, bool)
        or not isinstance(total_sessions, int)
        or total_sessions != len(raw_entries)
    ):
        raise ValueError("target_manifest_invalid: total_sessions_mismatch")

    manifest_provider = canonicalize_provider(str(payload.get("provider") or ""))
    if not manifest_provider:
        raise ValueError("target_manifest_invalid: missing_provider")

    seen_seqs: set[int] = set()
    seen_hashes: set[str] = set()
    parsed_entries: list[TargetManifestEntry] = []
    source_file_count = 0
    for raw_entry in raw_entries:
        seq = raw_entry.get("entry_seq")
        if isinstance(seq, bool) or not isinstance(seq, int) or seq < 1 or seq in seen_seqs:
            raise ValueError("target_manifest_invalid: invalid_entry_seq")
        seen_seqs.add(seq)

        entry_provider = canonicalize_provider(str(raw_entry.get("provider") or ""))
        if not entry_provider or entry_provider != manifest_provider:
            raise ValueError("target_manifest_invalid: entry_provider_mismatch")

        sid_hash = _require_sha256(raw_entry.get("session_id_hash"), "session_id_hash")
        if sid_hash in seen_hashes:
            raise ValueError("target_manifest_invalid: duplicate_session_id_hash")
        seen_hashes.add(sid_hash)

        raw_files = raw_entry.get("source_files")
        if not isinstance(raw_files, list) or len(raw_files) != 1:
            raise ValueError("target_manifest_invalid: pr1_requires_single_source_file")
        parsed_files: list[ManifestSourceFile] = []
        for raw_file in raw_files:
            if not isinstance(raw_file, dict):
                raise ValueError("target_manifest_invalid: source_file_not_object")
            root_alias = str(raw_file.get("root_alias") or "").strip()
            if not root_alias:
                raise ValueError("target_manifest_invalid: missing_root_alias")
            rel_path = _validate_relative_path(raw_file.get("relative_path"))
            fmt = str(raw_file.get("format") or "").strip().lower()
            comp = str(raw_file.get("compression") or "none").strip().lower()
            if fmt not in _PR1_SUPPORTED_FORMATS or comp not in _PR1_SUPPORTED_COMPRESSIONS:
                raise ValueError("target_manifest_invalid: unsupported_pr1_format")
            if (fmt == "jsonl_zst") != (comp == "zstd"):
                raise ValueError("target_manifest_invalid: format_compression_mismatch")
            byte_size = raw_file.get("byte_size")
            if isinstance(byte_size, bool) or not isinstance(byte_size, int) or byte_size < 0:
                raise ValueError("target_manifest_invalid: invalid_byte_size")
            mtime_ns = raw_file.get("mtime_ns", 0)
            if isinstance(mtime_ns, bool) or not isinstance(mtime_ns, int) or mtime_ns < 0:
                raise ValueError("target_manifest_invalid: invalid_mtime_ns")
            raw_sha256 = _require_sha256(raw_file.get("raw_sha256"), "raw_sha256")
            parsed_files.append(
                ManifestSourceFile(
                    root_alias=root_alias,
                    relative_path=rel_path,
                    format=fmt,
                    compression=comp,
                    byte_size=byte_size,
                    mtime_ns=mtime_ns,
                    raw_sha256=raw_sha256,
                    shard_order=raw_file.get("shard_order"),
                )
            )
            source_file_count += 1

        locator_hash = str(raw_entry.get("canonical_locator_hash") or "")
        if locator_hash:
            _require_sha256(locator_hash, "canonical_locator_hash")
        expected_docs = raw_entry.get("expected_doc_families")
        if expected_docs is not None and not isinstance(expected_docs, Mapping):
            raise ValueError("target_manifest_invalid: expected_doc_families")

        parsed_entries.append(
            TargetManifestEntry(
                entry_seq=seq,
                provider=entry_provider,
                session_id_hash=sid_hash,
                source_files=tuple(parsed_files),
                canonical_locator_hash=locator_hash,
                project=str(raw_entry.get("project") or ""),
                project_authority_source=str(raw_entry.get("project_authority_source") or ""),
                project_ambiguous=bool(raw_entry.get("project_ambiguous", False)),
                expected_doc_families=dict(expected_docs) if expected_docs is not None else None,
                pre_classification=str(raw_entry.get("pre_classification") or "UNCLASSIFIED"),
            )
        )

    parsed_entries.sort(key=lambda item: item.entry_seq)
    root_aliases = tuple(str(item) for item in (payload.get("root_aliases") or []))
    return TargetManifest(
        schema_version=TARGET_MANIFEST_SCHEMA_VERSION,
        created_at_utc=str(payload.get("created_at_utc") or ""),
        provider=manifest_provider,
        wave=str(payload.get("wave") or ""),
        root_aliases=root_aliases,
        manifest_sha256=manifest_sha256,
        entries=tuple(parsed_entries),
        total_sessions=len(parsed_entries),
        total_source_files=source_file_count,
        excluded_file_count=int(payload.get("excluded_file_count") or 0),
    )


def resolve_manifest_source_file(
    entry: TargetManifestEntry,
    roots: Mapping[str, Path],
) -> Path:
    """Resolve and verify size + raw SHA-256 of an entry's pinned source file."""

    source_spec = entry.source_files[0]
    root = roots.get(source_spec.root_alias) or roots.get(entry.provider)
    if root is None:
        raise ValueError("manifest_source_root_missing")
    root_path = Path(root)
    if not root_path.is_dir():
        raise ValueError("manifest_source_root_missing")
    resolved_root = root_path.resolve()
    candidate = root_path / source_spec.relative_path
    if candidate.is_symlink():
        raise ValueError("manifest_source_symlink_rejected")
    try:
        resolved_candidate = candidate.resolve()
    except OSError as exc:
        raise ValueError("manifest_source_unavailable") from exc
    if not resolved_candidate.is_relative_to(resolved_root) or not candidate.is_file():
        raise ValueError("manifest_source_unavailable")
    try:
        stat = candidate.stat()
    except OSError as exc:
        raise ValueError("manifest_source_unavailable") from exc
    if stat.st_size != source_spec.byte_size:
        raise ValueError("manifest_source_fingerprint_mismatch")
    if compute_file_sha256(candidate) != source_spec.raw_sha256:
        raise ValueError("manifest_source_fingerprint_mismatch")
    return candidate


def load_session_id_hashes(
    path: Path | str | None = None,
    inline_hashes: Sequence[str] | None = None,
) -> tuple[str, ...]:
    """Load deduplicated ``sha256:<hex>`` session hashes from file and/or CLI args."""

    collected: list[str] = []
    if path:
        list_path = Path(path)
        try:
            raw = list_path.read_text(encoding="utf-8")
        except (OSError, UnicodeDecodeError) as exc:
            raise ValueError("session_list_unreadable") from exc
        stripped = raw.strip()
        if stripped.startswith("["):
            try:
                parsed = json.loads(stripped)
            except json.JSONDecodeError as exc:
                raise ValueError("session_list_invalid") from exc
            if not isinstance(parsed, list) or not all(isinstance(v, str) for v in parsed):
                raise ValueError("session_list_invalid")
            collected.extend(v.strip() for v in parsed if v.strip())
        else:
            for line in raw.splitlines():
                item = line.strip()
                if item and not item.startswith("#"):
                    collected.append(item)
    if inline_hashes:
        collected.extend(str(item).strip() for item in inline_hashes if str(item).strip())

    deduped: list[str] = []
    seen: set[str] = set()
    for item in collected:
        if _SHA256_RE.fullmatch(item) is None:
            raise ValueError("session_list_invalid")
        if item not in seen:
            seen.add(item)
            deduped.append(item)
    return tuple(deduped)


def load_ledger_entries(path: Path | str) -> list[dict]:
    """Read JSONL execution ledger entries."""

    ledger_path = Path(path)
    try:
        lines = ledger_path.read_text(encoding="utf-8").splitlines()
    except (OSError, UnicodeDecodeError) as exc:
        raise ValueError("ledger_unreadable") from exc
    entries: list[dict] = []
    for line in lines:
        text = line.strip()
        if not text:
            continue
        try:
            item = json.loads(text)
        except json.JSONDecodeError as exc:
            raise ValueError("ledger_invalid_json") from exc
        if not isinstance(item, dict):
            raise ValueError("ledger_invalid_entry")
        entries.append(item)
    return entries


def append_ledger_entry(path: Path | str, record: Mapping[str, object]) -> None:
    """Append one public-safe ledger record with 0600 permissions enforced."""

    ledger_path = Path(path)
    ledger_path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(ledger_path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
    try:
        os.chmod(ledger_path, 0o600)
        line = json.dumps(dict(record), sort_keys=True, separators=(",", ":"), ensure_ascii=True)
        with os.fdopen(fd, "a", encoding="utf-8") as handle:
            handle.write(line + "\n")
            handle.flush()
    except Exception:
        try:
            os.close(fd)
        except OSError:
            pass
        raise


def select_manifest_entries(
    manifest: TargetManifest,
    *,
    session_allowlist: Sequence[str] | None = None,
    offset: int | None = None,
    batch_size: int | None = None,
    resume_ledger_path: Path | str | None = None,
) -> tuple[list[TargetManifestEntry], dict[str, int]]:
    """Filter, slice, and apply fail-closed ledger resume to manifest entries."""

    if offset is not None and offset < 0:
        raise ValueError("invalid_offset")
    if batch_size is not None and batch_size < 0:
        raise ValueError("invalid_batch_size")

    entries = list(manifest.entries)
    if session_allowlist:
        allowed = set(session_allowlist)
        entries = [entry for entry in entries if entry.session_id_hash in allowed]

    if offset is not None or batch_size is not None:
        start = int(offset or 0)
        if batch_size is None:
            entries = entries[start:]
        else:
            entries = entries[start : start + int(batch_size)]

    skipped_already_imported = 0
    if resume_ledger_path:
        latest_by_session: dict[str, dict] = {}
        for row in load_ledger_entries(resume_ledger_path):
            sid = str(row.get("session_id_hash") or "")
            if sid:
                latest_by_session[sid] = row
        unresolved = [
            sid
            for sid, row in latest_by_session.items()
            if str(row.get("status") or "") in _RESUME_BLOCKING_STATUSES
        ]
        if unresolved:
            raise ValueError("resume_blocked_unresolved_partial_or_conflict")
        verified_ids = {
            sid
            for sid, row in latest_by_session.items()
            if str(row.get("status") or "") == "imported_verified"
        }
        remaining: list[TargetManifestEntry] = []
        for entry in entries:
            if entry.session_id_hash in verified_ids:
                skipped_already_imported += 1
            else:
                remaining.append(entry)
        entries = remaining

    return entries, {
        "selected": len(entries),
        "skipped_already_imported": skipped_already_imported,
    }


def _default_locator_builder(
    provider: str,
    path: Path,
    *,
    allow_gemini_stem_fallback: bool = True,
) -> SourceLocator:
    from .migration_cli import build_source_locator

    return build_source_locator(
        provider,
        path,
        allow_gemini_stem_fallback=allow_gemini_stem_fallback,
    )


def _default_enumerate_files(provider: str, root: Path) -> list[Path]:
    from .migration_cli import enumerate_provider_files

    return enumerate_provider_files(provider, root)


def _ledger_entry(
    *,
    mode: str,
    batch_id: str,
    entry_seq: int,
    provider: str,
    session_id_hash: str,
    source_locator_hash: str = "",
    pre_state: str = "",
    status: str,
    failed_stage: str = "",
    error_class: str = "",
    expected_chunk_count: int = 0,
    written_chunk_count: int = 0,
    created_docs: Sequence[Mapping[str, str]] = (),
    source_hash: str = "",
    duration_ms: float = 0.0,
) -> dict[str, object]:
    return {
        "schema_version": LEDGER_SCHEMA_VERSION,
        "recorded_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "mode": mode,
        "batch_id": batch_id,
        "entry_seq": int(entry_seq),
        "provider": provider,
        "session_id_hash": session_id_hash,
        "source_locator_hash": source_locator_hash,
        "pre_state": pre_state,
        "status": status,
        "failed_stage": failed_stage,
        "error_class": error_class,
        "expected_chunk_count": int(expected_chunk_count),
        "written_chunk_count": int(written_chunk_count),
        "created_docs": list(created_docs),
        "source_hash": source_hash,
        "duration_ms": round(float(duration_ms), 3),
    }


def _verify_expected_manifest_match(
    entry: TargetManifestEntry,
    planned: PlannedHistoricalSource,
) -> str | None:
    if planned.session_id_hash != entry.session_id_hash:
        return "manifest_session_id_mismatch"
    if entry.canonical_locator_hash and planned.source_locator_hash != entry.canonical_locator_hash:
        return "manifest_locator_hash_mismatch"
    if entry.project and planned.resolution.project != entry.project:
        return "manifest_project_mismatch"
    expected_docs = entry.expected_doc_families
    if expected_docs is not None:
        exp_chunks = expected_docs.get("expected_chunk_count")
        if exp_chunks is not None and int(exp_chunks) != len(planned.chunk_docs):
            return "manifest_expected_chunk_count_mismatch"
        exp_source_hash = str(expected_docs.get("expected_source_hash") or "")
        if exp_source_hash and exp_source_hash != planned.source_hash:
            return "manifest_expected_source_hash_mismatch"
    return None


def _plan_item_for_manifest_entry(
    entry: TargetManifestEntry,
    roots: Mapping[str, Path],
    *,
    locator_builder: Callable[..., SourceLocator],
) -> tuple[SourceLocator | None, PlannedHistoricalSource | ImportResult | None, str | None]:
    try:
        path = resolve_manifest_source_file(entry, roots)
    except ValueError as exc:
        return None, None, str(exc)
    try:
        locator = locator_builder(entry.provider, path)
    except ValueError as exc:
        error_code = str(exc).split(":", 1)[0].strip() or "source_parse_failed"
        return None, None, error_code
    planned = plan_historical_source(locator=locator)
    if isinstance(planned, ImportResult):
        return locator, planned, planned.notes[0] if planned.notes else planned.status
    mismatch = _verify_expected_manifest_match(entry, planned)
    if mismatch is not None:
        return locator, planned, mismatch
    return locator, planned, None


def run_validate_only(
    *,
    roots: Mapping[str, Path],
    providers: Sequence[str] | None = None,
    manifest: TargetManifest | None = None,
    session_allowlist: Sequence[str] | None = None,
    offset: int | None = None,
    batch_size: int | None = None,
    resume_from_ledger: Path | str | None = None,
    ledger_out: Path | str | None = None,
    locator_builder: Callable[..., SourceLocator] | None = None,
    enumerate_fn: Callable[[str, Path], list[Path]] | None = None,
) -> dict[str, object]:
    """Parse, chunk, redact, and compute deterministic hashes with zero writes."""

    build_locator = locator_builder or _default_locator_builder
    enumerate_files = enumerate_fn or _default_enumerate_files
    digests: list[dict[str, object]] = []
    by_provider: dict[str, dict[str, int]] = {}
    validated = 0
    errors = 0
    ambiguous = 0
    leak_blocked = 0

    def _record_prov(provider: str) -> dict[str, int]:
        return by_provider.setdefault(
            provider,
            {"found": 0, "validated": 0, "errors": 0, "ambiguous": 0, "leak_blocked": 0},
        )

    if manifest is not None:
        selected, selection_meta = select_manifest_entries(
            manifest,
            session_allowlist=session_allowlist,
            offset=offset,
            batch_size=batch_size,
            resume_ledger_path=resume_from_ledger,
        )
        items: list[tuple[int, str, str, Path | None, TargetManifestEntry | None]] = [
            (entry.entry_seq, entry.provider, entry.session_id_hash, None, entry)
            for entry in selected
        ]
    else:
        selection_meta = {"selected": 0, "skipped_already_imported": 0}
        requested = [canonicalize_provider(p) for p in (providers or ())]
        if "hermes" in requested:
            return {
                "schema_version": "transcript_migration_validate_only.v1",
                "status": "error",
                "error_class": "hermes_validate_only_unsupported",
                "validate_only": True,
                "dry_run": True,
                "mutation_performed": False,
                "network_used": False,
                "validated": 0,
                "errors": 1,
            }
        raw_items: list[tuple[int, str, str, Path | None, TargetManifestEntry | None]] = []
        seq = 0
        for provider in requested:
            root = roots.get(provider)
            files = enumerate_files(provider, Path(root)) if root else []
            for path in files:
                seq += 1
                raw_items.append((seq, provider, "", path, None))
        if offset is not None or batch_size is not None:
            start = int(offset or 0)
            raw_items = (
                raw_items[start:]
                if batch_size is None
                else raw_items[start : start + int(batch_size)]
            )
        items = raw_items
        selection_meta["selected"] = len(items)

    for entry_seq, provider, hinted_sid, raw_path, manifest_entry in items:
        started = time.monotonic()
        prov_stats = _record_prov(provider)
        prov_stats["found"] += 1
        error_class = ""
        planned: PlannedHistoricalSource | ImportResult | None = None
        if manifest_entry is not None:
            _loc, planned, error_class_opt = _plan_item_for_manifest_entry(
                manifest_entry, roots, locator_builder=build_locator
            )
            error_class = error_class_opt or ""
        else:
            assert raw_path is not None
            try:
                locator = build_locator(provider, raw_path)
                planned = plan_historical_source(locator=locator)
                if isinstance(planned, ImportResult):
                    error_class = planned.notes[0] if planned.notes else planned.status
            except ValueError as exc:
                error_class = str(exc).split(":", 1)[0].strip() or "source_parse_failed"

        if isinstance(planned, ImportResult) and planned.status == ImportStatus.LEAK_BLOCKED:
            leak_blocked += 1
            prov_stats["leak_blocked"] += 1

        duration_ms = (time.monotonic() - started) * 1000.0
        if error_class or not isinstance(planned, PlannedHistoricalSource):
            errors += 1
            prov_stats["errors"] += 1
            if ledger_out:
                append_ledger_entry(
                    ledger_out,
                    _ledger_entry(
                        mode="validate_only",
                        batch_id="",
                        entry_seq=entry_seq,
                        provider=provider,
                        session_id_hash=hinted_sid
                        or (planned.session_id_hash if isinstance(planned, ImportResult) else ""),
                        status="error",
                        error_class=error_class or "validation_failed",
                        duration_ms=duration_ms,
                    ),
                )
            continue

        if session_allowlist and manifest_entry is None and planned.session_id_hash not in set(session_allowlist):
            continue

        validated += 1
        prov_stats["validated"] += 1
        if planned.resolution.ambiguous:
            ambiguous += 1
            prov_stats["ambiguous"] += 1
        digests.append(
            {
                "entry_seq": entry_seq,
                "provider": planned.provider,
                "session_id_hash": planned.session_id_hash,
                "source_locator_hash": planned.source_locator_hash,
                "project": planned.resolution.project,
                "expected_chunk_count": len(planned.chunk_docs),
                "expected_source_hash": planned.source_hash,
            }
        )
        if ledger_out:
            append_ledger_entry(
                ledger_out,
                _ledger_entry(
                    mode="validate_only",
                    batch_id="",
                    entry_seq=entry_seq,
                    provider=planned.provider,
                    session_id_hash=planned.session_id_hash,
                    source_locator_hash=planned.source_locator_hash,
                    status="validated",
                    expected_chunk_count=len(planned.chunk_docs),
                    source_hash=planned.source_hash,
                    duration_ms=duration_ms,
                ),
            )

    digests.sort(key=lambda item: (int(item["entry_seq"]), str(item["session_id_hash"])))
    results_digest = sha256_hash(
        json.dumps(digests, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    )
    return {
        "schema_version": "transcript_migration_validate_only.v1",
        "status": "ok" if errors == 0 else "error",
        "validate_only": True,
        "dry_run": True,
        "mutation_performed": False,
        "network_used": False,
        "selected": selection_meta["selected"],
        "skipped_already_imported": selection_meta["skipped_already_imported"],
        "validated": validated,
        "errors": errors,
        "ambiguous": ambiguous,
        "leak_blocked": leak_blocked,
        "results_digest": results_digest,
        "by_provider": by_provider,
    }


def _classify_one_session(
    *,
    store,
    planned: PlannedHistoricalSource,
) -> tuple[str, str]:
    """Return ``(pre_state, reason_code)`` across 6 mutually exclusive states."""

    sid = planned.session_id_hash
    s_doc_id = session_doc_id(sid)
    m_doc_id = coverage_manifest_doc_id(sid)
    ptr_doc_id = active_source_revision_pointer_doc_id(sid)
    proj_doc_id = projection_state_doc_id(sid)
    expected_chunk_ids = list(planned.expected_chunk_doc_ids)

    status_map = store.get_many_status([s_doc_id, m_doc_id, ptr_doc_id, proj_doc_id, *expected_chunk_ids])
    if any(info.get("status") == "deleted" for info in status_map.values()):
        return "TOMBSTONE_PRESENT", "tombstone_detected"

    if status_map.get(ptr_doc_id, {}).get("status") == "present":
        return "ACTIVE_POINTER_PRESENT", "active_source_revision_exists"

    existing_chunks = store.find_by_session(
        session_id_hash=sid,
        doc_type=SourceDocType.CONVERSATION_CHUNK,
        fields=["_id", "_rev", "doc_type", "provider", "project", "session_id_hash", "content_hash"],
    )
    session_doc = store.get(s_doc_id) if status_map.get(s_doc_id, {}).get("status") == "present" else None
    manifest_doc = store.get(m_doc_id) if status_map.get(m_doc_id, {}).get("status") == "present" else None
    projection_present = status_map.get(proj_doc_id, {}).get("status") == "present"

    if session_doc is None and manifest_doc is None and not existing_chunks and not projection_present:
        return "NEW", ""

    expected_provider = planned.provider
    expected_project = str(planned.session_doc.get("project") or "")

    if session_doc is not None:
        if (
            str(session_doc.get("_id") or "") != s_doc_id
            or str(session_doc.get("doc_type") or "") != SourceDocType.TRANSCRIPT_SESSION
            or str(session_doc.get("provider") or "") != expected_provider
            or str(session_doc.get("session_id_hash") or "") != sid
        ):
            return "CONFLICT", "session_identity_mismatch"
        if expected_project and str(session_doc.get("project") or "") != expected_project:
            return "CONFLICT", "session_project_mismatch"

    if manifest_doc is not None:
        if (
            str(manifest_doc.get("_id") or "") != m_doc_id
            or str(manifest_doc.get("doc_type") or "") != SourceDocType.COVERAGE_MANIFEST
            or str(manifest_doc.get("provider") or "") != expected_provider
            or str(manifest_doc.get("session_id_hash") or "") != sid
        ):
            return "CONFLICT", "manifest_identity_mismatch"
        if expected_project and str(manifest_doc.get("project") or "") != expected_project:
            return "CONFLICT", "manifest_project_mismatch"

    for chunk in existing_chunks:
        if (
            str(chunk.get("doc_type") or "") != SourceDocType.CONVERSATION_CHUNK
            or str(chunk.get("provider") or "") != expected_provider
            or str(chunk.get("session_id_hash") or "") != sid
        ):
            return "CONFLICT", "chunk_identity_mismatch"
        if expected_project and str(chunk.get("project") or "") != expected_project:
            return "CONFLICT", "chunk_project_mismatch"

    if session_doc is not None and manifest_doc is not None:
        manifest_chunk_count = int(manifest_doc.get("conversation_chunk_count") or 0)
        stored_chunk_map = {str(chunk.get("_id") or ""): chunk for chunk in existing_chunks}
        expected_chunk_map = {str(doc["_id"]): doc for doc in planned.chunk_docs}
        if len(existing_chunks) == manifest_chunk_count:
            if set(stored_chunk_map) != set(expected_chunk_map):
                return "CONFLICT", "chunk_id_set_mismatch"
            if any(
                str(stored_chunk_map[doc_id].get("content_hash") or "")
                != str(expected_doc.get("content_hash") or "")
                for doc_id, expected_doc in expected_chunk_map.items()
            ):
                return "CONFLICT", "chunk_content_hash_mismatch"
            if str(manifest_doc.get("source_hash") or "") != planned.source_hash:
                return "CONFLICT", "manifest_source_hash_mismatch"
            return "COMPLETE_EXISTING", ""

    return "PARTIAL", "incomplete_source_document_set"


def run_classify_targets(
    *,
    store,
    manifest: TargetManifest,
    roots: Mapping[str, Path],
    session_allowlist: Sequence[str] | None = None,
    offset: int | None = None,
    batch_size: int | None = None,
    ledger_out: Path | str | None = None,
    locator_builder: Callable[..., SourceLocator] | None = None,
) -> dict[str, object]:
    """Read-only CouchDB pre-classification of every selected manifest session."""

    build_locator = locator_builder or _default_locator_builder
    selected, selection_meta = select_manifest_entries(
        manifest,
        session_allowlist=session_allowlist,
        offset=offset,
        batch_size=batch_size,
    )
    db_identity = store.get_db_identity()
    counts = {state: 0 for state in sorted(_PRE_STATES)}
    errors = 0
    classifications: list[dict[str, object]] = []

    for entry in selected:
        started = time.monotonic()
        _loc, planned, err = _plan_item_for_manifest_entry(
            entry, roots, locator_builder=build_locator
        )
        duration_ms = (time.monotonic() - started) * 1000.0
        if err or not isinstance(planned, PlannedHistoricalSource):
            errors += 1
            classifications.append(
                {
                    "entry_seq": entry.entry_seq,
                    "session_id_hash": entry.session_id_hash,
                    "pre_classification": "ERROR",
                    "reason": err or "plan_failed",
                }
            )
            if ledger_out:
                append_ledger_entry(
                    ledger_out,
                    _ledger_entry(
                        mode="classify",
                        batch_id="",
                        entry_seq=entry.entry_seq,
                        provider=entry.provider,
                        session_id_hash=entry.session_id_hash,
                        status="error",
                        error_class=err or "plan_failed",
                        duration_ms=duration_ms,
                    ),
                )
            continue

        state, reason = _classify_one_session(store=store, planned=planned)
        counts[state] += 1
        classifications.append(
            {
                "entry_seq": entry.entry_seq,
                "session_id_hash": entry.session_id_hash,
                "pre_classification": state,
                "reason": reason,
            }
        )
        if ledger_out:
            append_ledger_entry(
                ledger_out,
                _ledger_entry(
                    mode="classify",
                    batch_id="",
                    entry_seq=entry.entry_seq,
                    provider=planned.provider,
                    session_id_hash=planned.session_id_hash,
                    source_locator_hash=planned.source_locator_hash,
                    pre_state=state,
                    status="classified",
                    error_class=reason,
                    expected_chunk_count=len(planned.chunk_docs),
                    source_hash=planned.source_hash,
                    duration_ms=duration_ms,
                ),
            )

    return {
        "schema_version": "transcript_migration_classify.v1",
        "status": "ok" if errors == 0 else "error",
        "mutation_performed": False,
        "db_identity": db_identity,
        "selected": selection_meta["selected"],
        "counts": counts,
        "errors": errors,
        "classifications": classifications,
    }


def _percentile(values: Sequence[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    index = min(len(ordered) - 1, max(0, int((len(ordered) - 1) * pct)))
    return float(ordered[index])


def _stricter_int_bound(cli_val: int | None, approved_val: object | None) -> int | None:
    approved_int = (
        int(approved_val)
        if approved_val is not None and not isinstance(approved_val, bool)
        else None
    )
    if cli_val is not None and approved_int is not None:
        return min(int(cli_val), approved_int)
    if cli_val is not None:
        return int(cli_val)
    return approved_int


class _DryRunStoreOverlay:
    """In-memory write overlay preventing dry-run calls from mutating ``base``."""

    def __init__(self, base) -> None:
        self._base = base
        self._staged: dict[str, dict] = {}
        self._seq = 0

    def _next_rev(self) -> str:
        self._seq += 1
        return f"1-dryrun{self._seq:04d}"

    def get_db_identity(self) -> dict[str, object]:
        reader = getattr(self._base, "get_db_identity", None)
        return dict(reader()) if callable(reader) else {}

    def get(self, doc_id: str) -> dict | None:
        if doc_id in self._staged:
            return dict(self._staged[doc_id])
        return self._base.get(doc_id)

    def get_many(self, doc_ids: Sequence[str]) -> dict[str, dict | None]:
        result: dict[str, dict | None] = {}
        remaining: list[str] = []
        for doc_id in doc_ids:
            if doc_id in self._staged:
                result[doc_id] = dict(self._staged[doc_id])
            else:
                remaining.append(doc_id)
        if remaining:
            result.update(self._base.get_many(remaining))
        return result

    def get_many_status(
        self,
        doc_ids: Sequence[str],
        *,
        page_size: int = 100,
        max_response_bytes: int | None = 2 * 1024 * 1024,
    ) -> dict[str, dict[str, object]]:
        result: dict[str, dict[str, object]] = {}
        remaining: list[str] = []
        for doc_id in doc_ids:
            if doc_id in self._staged:
                result[doc_id] = {
                    "status": "present",
                    "rev": str(self._staged[doc_id].get("_rev") or ""),
                }
            else:
                remaining.append(doc_id)
        if remaining:
            reader = getattr(self._base, "get_many_status", None)
            if callable(reader):
                result.update(
                    reader(
                        remaining,
                        page_size=page_size,
                        max_response_bytes=max_response_bytes,
                    )
                )
            else:
                for doc_id in remaining:
                    existing = self._base.get(doc_id)
                    result[doc_id] = (
                        {"status": "present", "rev": str(existing.get("_rev") or "")}
                        if existing is not None
                        else {"status": "missing", "rev": ""}
                    )
        return result

    def find_by_session(
        self,
        *,
        session_id_hash: str,
        doc_type: str | None = None,
        fields: Sequence[str] | None = None,
    ) -> list[dict]:
        by_id: dict[str, dict] = {}
        for doc in self._base.find_by_session(
            session_id_hash=session_id_hash,
            doc_type=doc_type,
            fields=None if fields is None else list(fields),
        ):
            doc_id = str(doc.get("_id") or "")
            if doc_id:
                by_id[doc_id] = dict(doc)
        for doc_id, staged_doc in self._staged.items():
            if staged_doc.get("session_id_hash") != session_id_hash:
                continue
            if doc_type is not None and staged_doc.get("doc_type") != doc_type:
                continue
            by_id[doc_id] = (
                {field: staged_doc.get(field) for field in fields if field in staged_doc}
                if fields is not None
                else dict(staged_doc)
            )
        return [by_id[key] for key in sorted(by_id)]

    def put(self, document: dict) -> StoredRevision:
        doc_id = str(document["_id"])
        rev = self._next_rev()
        stored = dict(document)
        stored["_rev"] = rev
        self._staged[doc_id] = stored
        return StoredRevision(doc_id=doc_id, rev=rev, outcome="accepted")

    def put_if_absent(self, document: dict) -> StoredRevision:
        doc_id = str(document["_id"])
        if doc_id in self._staged or self._base.get(doc_id) is not None:
            raise SourceStoreConflict("dry-run overlay conflict: document already exists")
        return self.put(document)

    def put_if_revision(self, document: dict, *, expected_rev: str) -> StoredRevision:
        doc_id = str(document["_id"])
        existing = self.get(doc_id)
        if existing is None or str(existing.get("_rev") or "") != expected_rev:
            raise SourceStoreConflict("dry-run overlay conflict: revision mismatch")
        return self.put(document)


def run_manifest_migration(
    *,
    store,
    manifest: TargetManifest,
    roots: Mapping[str, Path],
    batch_id: str = "",
    dry_run: bool = False,
    strict_put_if_absent: bool = False,
    stop_on_error: bool = True,
    max_errors: int | None = None,
    max_conflicts: int | None = None,
    max_writes_per_sec: float | None = None,
    inter_session_delay_ms: int | None = None,
    max_chunks_per_batch: int | None = None,
    max_docs: int | None = None,
    abort_thresholds: Mapping[str, object] | None = None,
    timeout_seconds: float | None = None,
    session_allowlist: Sequence[str] | None = None,
    offset: int | None = None,
    batch_size: int | None = None,
    resume_from_ledger: Path | str | None = None,
    ledger_out: Path | str | None = None,
    locator_builder: Callable[..., SourceLocator] | None = None,
    sleep_fn: Callable[[float], None] = time.sleep,
    monotonic_fn: Callable[[], float] = time.monotonic,
) -> dict[str, object]:
    """Execute bounded manifest-driven migration with fail-fast and ledger tracking."""

    build_locator = locator_builder or _default_locator_builder
    selected, selection_meta = select_manifest_entries(
        manifest,
        session_allowlist=session_allowlist,
        offset=offset,
        batch_size=batch_size,
        resume_ledger_path=resume_from_ledger,
    )

    active_store = _DryRunStoreOverlay(store) if dry_run else store
    thresholds = dict(abort_thresholds or {})
    effective_max_errors = _stricter_int_bound(max_errors, thresholds.get("max_errors"))
    effective_max_conflicts = _stricter_int_bound(max_conflicts, thresholds.get("max_conflicts"))
    effective_max_http_5xx = int(thresholds.get("max_http_5xx", 5))
    effective_max_p95_ms = (
        float(thresholds["max_p95_latency_ms"])
        if "max_p95_latency_ms" in thresholds
        else None
    )

    started_wall = monotonic_fn()
    imported = 0
    conflicts = 0
    partial_aborted = 0
    leak_blocked = 0
    errors = 0
    http_5xx = 0
    consecutive_5xx = 0
    ambiguous = 0
    mismatch = 0
    chunks_written_total = 0
    docs_written_total = 0
    durations_ms: list[float] = []
    stopped_reason = ""
    session_results: list[dict[str, object]] = []

    for index, entry in enumerate(selected):
        if timeout_seconds is not None and (monotonic_fn() - started_wall) >= float(timeout_seconds):
            stopped_reason = "timeout_seconds_exceeded"
            break

        if index > 0:
            delay_seconds = 0.0
            if inter_session_delay_ms and inter_session_delay_ms > 0:
                delay_seconds = max(delay_seconds, float(inter_session_delay_ms) / 1000.0)
            if max_writes_per_sec and max_writes_per_sec > 0 and docs_written_total > 0:
                min_elapsed = float(docs_written_total) / float(max_writes_per_sec)
                elapsed = monotonic_fn() - started_wall
                if min_elapsed > elapsed:
                    delay_seconds = max(delay_seconds, min_elapsed - elapsed)
            if delay_seconds > 0:
                sleep_fn(delay_seconds)

        session_start = monotonic_fn()
        locator, planned, plan_error = _plan_item_for_manifest_entry(
            entry, roots, locator_builder=build_locator
        )
        if plan_error or not isinstance(planned, PlannedHistoricalSource) or locator is None:
            duration_ms = (monotonic_fn() - session_start) * 1000.0
            durations_ms.append(duration_ms)
            errors += 1
            if isinstance(planned, ImportResult) and planned.status == ImportStatus.LEAK_BLOCKED:
                leak_blocked += 1
            status_val = (
                planned.status
                if isinstance(planned, ImportResult)
                else (plan_error or "plan_failed")
            )
            row = _ledger_entry(
                mode="migration",
                batch_id=batch_id,
                entry_seq=entry.entry_seq,
                provider=entry.provider,
                session_id_hash=entry.session_id_hash,
                source_locator_hash=(
                    sha256_hash(locator.canonical_source_path or locator.source_path)
                    if locator is not None and (locator.canonical_source_path or locator.source_path)
                    else ""
                ),
                status=status_val,
                failed_stage="precheck",
                error_class=plan_error or status_val,
                duration_ms=duration_ms,
            )
            if ledger_out:
                append_ledger_entry(ledger_out, row)
            session_results.append(row)
            if leak_blocked >= 1:
                stopped_reason = "leak_blocked_threshold_reached"
                break
            if stop_on_error or (
                effective_max_errors is not None and errors >= max(1, effective_max_errors)
            ):
                stopped_reason = "error_threshold_reached"
                break
            continue

        planned_chunks = len(planned.chunk_docs)
        planned_docs = len(planned.source_documents) + 1  # session + chunks + coverage
        if max_chunks_per_batch is not None and (chunks_written_total + planned_chunks) > int(
            max_chunks_per_batch
        ):
            stopped_reason = "max_chunks_per_batch_reached"
            break
        if max_docs is not None and (docs_written_total + planned_docs) > int(max_docs):
            stopped_reason = "max_docs_reached"
            break

        try:
            result = import_historical_source(
                locator=locator,
                store=active_store,
                strict_put_if_absent=strict_put_if_absent,
            )
            consecutive_5xx = 0
        except CouchDBError as exc:
            duration_ms = (monotonic_fn() - session_start) * 1000.0
            durations_ms.append(duration_ms)
            errors += 1
            if exc.status_code is not None and exc.status_code >= 500:
                http_5xx += 1
                consecutive_5xx += 1
            row = _ledger_entry(
                mode="migration",
                batch_id=batch_id,
                entry_seq=entry.entry_seq,
                provider=entry.provider,
                session_id_hash=entry.session_id_hash,
                source_locator_hash=planned.source_locator_hash,
                status="error",
                failed_stage="store",
                error_class=f"couchdb_http_{exc.status_code}" if exc.status_code else "couchdb_error",
                expected_chunk_count=planned_chunks,
                duration_ms=duration_ms,
            )
            if ledger_out:
                append_ledger_entry(ledger_out, row)
            session_results.append(row)
            if consecutive_5xx >= 3 or http_5xx >= max(1, effective_max_http_5xx):
                stopped_reason = "http_5xx_threshold_reached"
                break
            if stop_on_error or (
                effective_max_errors is not None and errors >= max(1, effective_max_errors)
            ):
                stopped_reason = "error_threshold_reached"
                break
            continue

        duration_ms = (monotonic_fn() - session_start) * 1000.0
        durations_ms.append(duration_ms)
        created_docs = [
            {"doc_id": doc_id, "doc_type": doc_type, "created_rev": created_rev}
            for doc_id, doc_type, created_rev in result.written_revisions
        ]
        written_chunk_count = sum(
            1 for _, doc_type, _ in result.written_revisions if doc_type == SourceDocType.CONVERSATION_CHUNK
        )
        docs_written_total += len(created_docs)

        readback_error = ""
        if result.status == ImportStatus.IMPORTED and result.written_revisions:
            status_reader = getattr(active_store, "get_many_status", None)
            if callable(status_reader):
                try:
                    readback = status_reader(
                        [doc_id for doc_id, _, _ in result.written_revisions]
                    )
                    for doc_id, _doc_type, created_rev in result.written_revisions:
                        info = readback.get(doc_id) or {}
                        if info.get("status") != "present" or (
                            created_rev and str(info.get("rev") or "") != created_rev
                        ):
                            readback_error = "readback_verification_failed"
                            break
                except CouchDBError as exc:
                    readback_error = (
                        f"couchdb_http_{exc.status_code}"
                        if exc.status_code
                        else "readback_couchdb_error"
                    )

        if result.status == ImportStatus.IMPORTED and not readback_error:
            chunks_written_total += planned_chunks
            imported += 1
            if result.project_ambiguous:
                ambiguous += 1
            if result.index_project_mismatch:
                mismatch += 1
            ledger_status = "dry_run_validated" if dry_run else "imported_verified"
        else:
            errors += 1
            ledger_status = readback_error or result.status
            if result.status == ImportStatus.PARTIAL_WRITE_ABORTED:
                partial_aborted += 1
            elif result.status in (
                ImportStatus.SOURCE_STORE_CONFLICT,
                ImportStatus.ACTIVE_SOURCE_REVISION_BLOCKED,
                ImportStatus.ACTIVE_SOURCE_REVISION_UNCERTAIN,
            ):
                conflicts += 1
            elif result.status == ImportStatus.LEAK_BLOCKED:
                leak_blocked += 1

        row = _ledger_entry(
            mode="migration",
            batch_id=batch_id,
            entry_seq=entry.entry_seq,
            provider=result.provider or entry.provider,
            session_id_hash=result.session_id_hash or entry.session_id_hash,
            source_locator_hash=result.source_locator_hash or planned.source_locator_hash,
            status=ledger_status,
            failed_stage="readback" if readback_error else result.failed_stage,
            error_class=(
                readback_error
                or (
                    result.notes[0]
                    if result.notes and result.status != ImportStatus.IMPORTED
                    else ""
                )
            ),
            expected_chunk_count=planned_chunks,
            written_chunk_count=written_chunk_count,
            created_docs=created_docs,
            source_hash=result.source_hash or planned.source_hash,
            duration_ms=duration_ms,
        )
        if ledger_out:
            append_ledger_entry(ledger_out, row)
        session_results.append(row)

        if leak_blocked >= 1:
            stopped_reason = "leak_blocked_threshold_reached"
            break
        if partial_aborted >= 1:
            stopped_reason = "partial_write_aborted"
            break
        if readback_error:
            stopped_reason = "readback_verification_failed"
            break
        if effective_max_conflicts is not None and conflicts >= max(1, effective_max_conflicts):
            stopped_reason = "conflict_threshold_reached"
            break
        if (result.status != ImportStatus.IMPORTED or readback_error) and (
            stop_on_error
            or (effective_max_errors is not None and errors >= max(1, effective_max_errors))
        ):
            stopped_reason = "error_threshold_reached"
            break
        if effective_max_p95_ms is not None and len(durations_ms) >= 3:
            if _percentile(durations_ms, 0.95) > effective_max_p95_ms:
                stopped_reason = "p95_latency_threshold_exceeded"
                break

    return {
        "schema_version": "transcript_migration_manifest_run.v1",
        "status": "ok" if errors == 0 and not stopped_reason else "error",
        "dry_run": dry_run,
        "mutation_performed": bool(docs_written_total) and not dry_run,
        "batch_id": batch_id,
        "manifest_sha256": manifest.manifest_sha256,
        "selected": selection_meta["selected"],
        "skipped_already_imported": selection_meta["skipped_already_imported"],
        "processed": len(session_results),
        "imported": imported,
        "ambiguous": ambiguous,
        "mismatch": mismatch,
        "conflicts": conflicts,
        "partial_write_aborted": partial_aborted,
        "leak_blocked": leak_blocked,
        "http_5xx": http_5xx,
        "errors": errors,
        "chunks_written": chunks_written_total,
        "docs_written": docs_written_total,
        "p95_latency_ms": round(_percentile(durations_ms, 0.95), 3),
        "stopped_reason": stopped_reason,
    }


def _downstream_references_exist(store, session_id_hash: str) -> bool:
    control_ids = (
        active_source_revision_pointer_doc_id(session_id_hash),
        projection_state_doc_id(session_id_hash),
        retention_manifest_doc_id(session_id_hash),
    )
    status_map = store.get_many_status(control_ids)
    if any(info.get("status") == "present" for info in status_map.values()):
        return True
    bundles = store.find_by_session(
        session_id_hash=session_id_hash,
        doc_type=SourceDocType.TOOL_EVIDENCE_BUNDLE,
        fields=["_id"],
    )
    return bool(bundles)


def _rollback_sort_key(doc_entry: Mapping[str, object]) -> tuple[int, str]:
    doc_type = str(doc_entry.get("doc_type") or "")
    order = {
        SourceDocType.COVERAGE_MANIFEST: 0,
        SourceDocType.CONVERSATION_CHUNK: 1,
        SourceDocType.TRANSCRIPT_SESSION: 2,
    }.get(doc_type, 1)
    return (order, str(doc_entry.get("doc_id") or ""))


def run_rollback_ledger(
    *,
    store,
    ledger_path: Path | str,
    dry_run: bool = False,
) -> dict[str, object]:
    """Conditionally roll back documents recorded in a ledger using CAS revs."""

    rows = load_ledger_entries(ledger_path)
    docs_by_session: dict[str, dict[str, dict[str, str]]] = {}
    for row in rows:
        sid = str(row.get("session_id_hash") or "")
        if not sid:
            continue
        for item in row.get("created_docs") or ():
            if not isinstance(item, Mapping):
                continue
            doc_id = str(item.get("doc_id") or "")
            doc_type = str(item.get("doc_type") or "")
            created_rev = str(item.get("created_rev") or "")
            if doc_id and created_rev:
                docs_by_session.setdefault(sid, {})[doc_id] = {
                    "doc_id": doc_id,
                    "doc_type": doc_type,
                    "created_rev": created_rev,
                }

    sessions_inspected = 0
    sessions_rolled_back = 0
    sessions_blocked = 0
    docs_deleted = 0
    would_delete_docs = 0
    blocked_reasons: dict[str, int] = {}

    for sid, doc_map in sorted(docs_by_session.items()):
        sessions_inspected += 1
        if _downstream_references_exist(store, sid):
            sessions_blocked += 1
            blocked_reasons["rollback_blocked_downstream_ref"] = (
                blocked_reasons.get("rollback_blocked_downstream_ref", 0) + 1
            )
            continue

        ordered_docs = sorted(doc_map.values(), key=_rollback_sort_key)
        status_map = store.get_many_status([d["doc_id"] for d in ordered_docs])
        rev_mismatch = False
        existing_to_delete: list[dict[str, str]] = []
        for doc_spec in ordered_docs:
            info = status_map.get(doc_spec["doc_id"], {})
            status = info.get("status")
            if status == "missing":
                continue
            if status != "present" or str(info.get("rev") or "") != doc_spec["created_rev"]:
                rev_mismatch = True
                break
            existing_to_delete.append(doc_spec)

        if rev_mismatch:
            sessions_blocked += 1
            blocked_reasons["rollback_blocked_rev_moved"] = (
                blocked_reasons.get("rollback_blocked_rev_moved", 0) + 1
            )
            continue

        if dry_run:
            would_delete_docs += len(existing_to_delete)
            continue

        deleted_for_session = 0
        try:
            for doc_spec in existing_to_delete:
                if store.delete_if_revision(
                    doc_spec["doc_id"], expected_rev=doc_spec["created_rev"]
                ):
                    deleted_for_session += 1
        except Exception as exc:  # noqa: BLE001 - fail-closed on revision race
            sessions_blocked += 1
            reason = f"rollback_blocked_{type(exc).__name__}"
            blocked_reasons[reason] = blocked_reasons.get(reason, 0) + 1
            docs_deleted += deleted_for_session
            continue

        docs_deleted += deleted_for_session
        sessions_rolled_back += 1

    return {
        "schema_version": "transcript_migration_rollback.v1",
        "status": "ok" if sessions_blocked == 0 else "error",
        "dry_run": dry_run,
        "mutation_performed": bool(docs_deleted) and not dry_run,
        "sessions_inspected": sessions_inspected,
        "sessions_rolled_back": sessions_rolled_back,
        "sessions_blocked": sessions_blocked,
        "docs_deleted": docs_deleted,
        "would_delete_docs": would_delete_docs,
        "blocked_reasons": blocked_reasons,
    }


__all__ = [
    "LEDGER_SCHEMA_VERSION",
    "ManifestSourceFile",
    "TARGET_MANIFEST_SCHEMA_VERSION",
    "TargetManifest",
    "TargetManifestEntry",
    "append_ledger_entry",
    "build_manifest_entries_from_paths",
    "build_target_manifest_payload",
    "compute_file_sha256",
    "compute_target_manifest_sha256",
    "load_ledger_entries",
    "load_session_id_hashes",
    "load_target_manifest",
    "resolve_manifest_source_file",
    "run_classify_targets",
    "run_manifest_migration",
    "run_rollback_ledger",
    "run_validate_only",
    "select_manifest_entries",
]
