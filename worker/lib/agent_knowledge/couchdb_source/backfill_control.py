"""Controlled backfill planning, pre-classification, execution, and CAS rollback.

Supports target-freeze manifests (``transcript_backfill_target_manifest.v1``),
write-free validation, read-only CouchDB pre-classification, ledger-tracked
resumption, numeric abort gates, and conditional revision-checked rollback.

Raw transcript bodies, raw session IDs, secrets, and host absolute paths must
never appear in ledger entries or public reports emitted by this module.
"""

from __future__ import annotations

import errno
import hashlib
import inspect
import json
import os
import re
import stat
import tempfile
import time
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable, Iterable, Mapping, Sequence

from ..session_memory.transcript_model import canonicalize_provider
from .couchdb_http_store import CouchDBError
from .source_store import SourceStoreConflict, StoredRevision, _downstream_references_exist
from .document_model import (
    SourceDocType,
    active_source_revision_pointer_doc_id,
    build_source_locator_hash,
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
_PR1_SUPPORTED_FORMATS = frozenset({"jsonl", "json"})
_PR1_SUPPORTED_COMPRESSIONS = frozenset({"none"})
_RESUME_BLOCKING_STATUSES = frozenset(
    {
        "write_intent",
        "write_confirmed",
        ImportStatus.PARTIAL_WRITE_ABORTED,
        ImportStatus.WRITE_OUTCOME_UNCERTAIN,
        ImportStatus.SOURCE_STORE_CONFLICT,
        ImportStatus.ACTIVE_SOURCE_REVISION_BLOCKED,
        ImportStatus.ACTIVE_SOURCE_REVISION_UNCERTAIN,
        ImportStatus.LEAK_BLOCKED,
        ImportStatus.SOURCE_UNAVAILABLE,
        "readback_verification_failed",
        "partial_rollback",
        "rollback_intent",
        "rollback_blocked",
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


class LedgerWriteError(OSError):
    """Raised when durable fsynced ledger append fails; propagates immediately."""

    _abort_propagate = True


class _DeadlineExceededError(RuntimeError):
    """Raised before/during write hooks when execution deadline has expired."""

    _deadline_exceeded = True


@dataclass(frozen=True)
class VerifiedManifestSource:
    """In-memory bytes verified from one symlink-free descriptor open."""

    canonical_path: Path
    raw_bytes: bytes
    stat_dev: int
    stat_ino: int
    byte_size: int
    raw_sha256: str
    suffix: str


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


def compute_target_manifest_sha256(payload: Mapping[str, object]) -> str:
    """Deterministic digest over all canonical manifest header fields and entries."""

    body = {str(key): value for key, value in payload.items() if key != "manifest_sha256"}
    encoded = json.dumps(
        body,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
    )
    return sha256_hash(encoded)


def build_target_manifest_payload(
    *,
    provider: str,
    wave: str,
    root_aliases: Sequence[str] | Mapping[str, object],
    entries: Sequence[Mapping[str, object]],
    created_at_utc: str = "",
    excluded_file_count: int = 0,
    excluded_reason_counts: Mapping[str, int] | None = None,
) -> dict[str, object]:
    """Build a schema-valid target manifest dict with full-header ``manifest_sha256``."""

    ordered_entries = list(entries)
    normalized_aliases = (
        [str(alias).strip() for alias in root_aliases.keys()]
        if isinstance(root_aliases, Mapping)
        else [str(alias).strip() for alias in root_aliases]
    )
    total_source_files = sum(
        len(entry.get("source_files") or ())
        for entry in ordered_entries
        if isinstance(entry, Mapping)
    )
    body: dict[str, object] = {
        "schema_version": TARGET_MANIFEST_SCHEMA_VERSION,
        "created_at_utc": created_at_utc
        or datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "provider": canonicalize_provider(provider),
        "wave": str(wave),
        "root_aliases": normalized_aliases,
        "total_sessions": len(ordered_entries),
        "total_source_files": total_source_files,
        "excluded_file_count": int(excluded_file_count),
        "excluded_reason_counts": dict(excluded_reason_counts or {}),
        "entries": ordered_entries,
    }
    return {
        **body,
        "manifest_sha256": compute_target_manifest_sha256(body),
    }


def _require_sha256(value: object, context: str) -> str:
    if not isinstance(value, str) or _SHA256_RE.fullmatch(value) is None:
        raise ValueError(f"target_manifest_invalid: {context}")
    return value


def _require_non_bool_int(value: object, context: str, *, minimum: int = 0) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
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
    if manifest_sha256 != compute_target_manifest_sha256(payload):
        raise ValueError("target_manifest_invalid: manifest_sha256_mismatch")

    total_sessions = payload.get("total_sessions")
    if (
        isinstance(total_sessions, bool)
        or not isinstance(total_sessions, int)
        or total_sessions != len(raw_entries)
    ):
        raise ValueError("target_manifest_invalid: total_sessions_mismatch")

    raw_root_aliases = payload.get("root_aliases")
    if (
        not isinstance(raw_root_aliases, list)
        or not raw_root_aliases
        or not all(isinstance(alias, str) and bool(alias.strip()) for alias in raw_root_aliases)
    ):
        raise ValueError("target_manifest_invalid: invalid_root_aliases")
    root_aliases = tuple(alias.strip() for alias in raw_root_aliases)
    declared_aliases = set(root_aliases)

    excluded_file_count = _require_non_bool_int(
        payload.get("excluded_file_count", 0), "invalid_excluded_file_count", minimum=0
    )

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
            if root_alias not in declared_aliases:
                raise ValueError("target_manifest_invalid: unknown_root_alias")
            rel_path = _validate_relative_path(raw_file.get("relative_path"))
            fmt = str(raw_file.get("format") or "").strip().lower()
            comp = str(raw_file.get("compression") or "none").strip().lower()
            if fmt not in _PR1_SUPPORTED_FORMATS or comp not in _PR1_SUPPORTED_COMPRESSIONS:
                raise ValueError("target_manifest_invalid: unsupported_pr1_format")
            byte_size = _require_non_bool_int(raw_file.get("byte_size"), "invalid_byte_size", minimum=0)
            mtime_ns = _require_non_bool_int(raw_file.get("mtime_ns", 0), "invalid_mtime_ns", minimum=0)
            raw_sha256 = _require_sha256(raw_file.get("raw_sha256"), "raw_sha256")
            raw_shard_order = raw_file.get("shard_order")
            if raw_shard_order is not None:
                raw_shard_order = _require_non_bool_int(
                    raw_shard_order, "invalid_shard_order", minimum=0
                )
            parsed_files.append(
                ManifestSourceFile(
                    root_alias=root_alias,
                    relative_path=rel_path,
                    format=fmt,
                    compression=comp,
                    byte_size=byte_size,
                    mtime_ns=mtime_ns,
                    raw_sha256=raw_sha256,
                    shard_order=raw_shard_order,
                )
            )
            source_file_count += 1

        locator_hash = str(raw_entry.get("canonical_locator_hash") or "")
        if locator_hash:
            _require_sha256(locator_hash, "canonical_locator_hash")
        expected_docs = raw_entry.get("expected_doc_families")
        if expected_docs is not None:
            if not isinstance(expected_docs, Mapping):
                raise ValueError("target_manifest_invalid: expected_doc_families")
            if expected_docs.get("expected_chunk_count") is not None:
                _require_non_bool_int(
                    expected_docs.get("expected_chunk_count"),
                    "expected_doc_families",
                    minimum=0,
                )
            if expected_docs.get("expected_doc_count") is not None:
                _require_non_bool_int(
                    expected_docs.get("expected_doc_count"),
                    "expected_doc_families",
                    minimum=0,
                )
            exp_src_hash = expected_docs.get("expected_source_hash")
            if exp_src_hash is not None and exp_src_hash != "":
                _require_sha256(exp_src_hash, "expected_doc_families")
            exp_chunk_ids = expected_docs.get("expected_chunk_doc_ids")
            if exp_chunk_ids is not None:
                if not isinstance(exp_chunk_ids, list) or not all(
                    isinstance(cid, str) and bool(cid) for cid in exp_chunk_ids
                ):
                    raise ValueError("target_manifest_invalid: expected_doc_families")

        pre_classification = str(raw_entry.get("pre_classification") or "UNCLASSIFIED")
        if pre_classification != "UNCLASSIFIED" and pre_classification not in _PRE_STATES:
            raise ValueError("target_manifest_invalid: invalid_pre_classification")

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
                pre_classification=pre_classification,
            )
        )

    total_source_files_decl = payload.get("total_source_files", source_file_count)
    if (
        isinstance(total_source_files_decl, bool)
        or not isinstance(total_source_files_decl, int)
        or total_source_files_decl != source_file_count
    ):
        raise ValueError("target_manifest_invalid: total_source_files_mismatch")

    parsed_entries.sort(key=lambda item: item.entry_seq)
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
        excluded_file_count=excluded_file_count,
    )


def _open_verified_source_fd(root_path: Path, relative_path: str) -> int:
    """Walk components under ``root_path`` with O_NOFOLLOW to defeat symlink escapes."""

    o_dir = getattr(os, "O_DIRECTORY", 0)
    o_nofollow = getattr(os, "O_NOFOLLOW", 0)
    parts = Path(relative_path).parts
    if not parts or any(part in ("", ".", "..") for part in parts):
        raise ValueError("manifest_source_unavailable")
    if root_path.is_symlink():
        raise ValueError("manifest_source_symlink_rejected")
    dir_fds: list[int] = []
    try:
        try:
            cur_fd = os.open(root_path, os.O_RDONLY | o_dir)
        except OSError as exc:
            if exc.errno == errno.ELOOP:
                raise ValueError("manifest_source_symlink_rejected") from exc
            raise ValueError("manifest_source_root_missing") from exc
        dir_fds.append(cur_fd)
        for part in parts[:-1]:
            try:
                next_fd = os.open(part, os.O_RDONLY | o_nofollow | o_dir, dir_fd=cur_fd)
            except OSError as exc:
                if exc.errno in (errno.ELOOP, getattr(errno, "EMLINK", -1)):
                    raise ValueError("manifest_source_symlink_rejected") from exc
                if exc.errno == errno.ENOTDIR:
                    try:
                        if stat.S_ISLNK(os.lstat(part, dir_fd=cur_fd).st_mode):
                            raise ValueError("manifest_source_symlink_rejected") from exc
                    except OSError:
                        pass
                raise ValueError("manifest_source_unavailable") from exc
            dir_fds.append(next_fd)
            cur_fd = next_fd
        try:
            return os.open(parts[-1], os.O_RDONLY | o_nofollow, dir_fd=cur_fd)
        except OSError as exc:
            if exc.errno in (errno.ELOOP, getattr(errno, "EMLINK", -1)):
                raise ValueError("manifest_source_symlink_rejected") from exc
            raise ValueError("manifest_source_unavailable") from exc
    finally:
        for fd in reversed(dir_fds):
            try:
                os.close(fd)
            except OSError:
                pass


def read_verified_manifest_source(
    entry: TargetManifestEntry,
    roots: Mapping[str, Path],
) -> VerifiedManifestSource:
    """Single-open + fstat/inode/sha256 verified read for a pinned manifest source."""

    source_spec = entry.source_files[0]
    if source_spec.root_alias not in roots:
        raise ValueError("manifest_source_root_missing")
    root_path = Path(roots[source_spec.root_alias])
    if root_path.is_symlink():
        raise ValueError("manifest_source_symlink_rejected")
    if not root_path.is_dir():
        raise ValueError("manifest_source_root_missing")
    resolved_root = root_path.resolve()
    candidate = root_path / source_spec.relative_path

    fd = _open_verified_source_fd(root_path, source_spec.relative_path)
    try:
        st1 = os.fstat(fd)
        if not stat.S_ISREG(st1.st_mode):
            raise ValueError("manifest_source_unavailable")
        if st1.st_size != source_spec.byte_size:
            raise ValueError("manifest_source_fingerprint_mismatch")
        chunks: list[bytes] = []
        total_read = 0
        limit = source_spec.byte_size + 1
        while total_read < limit:
            chunk = os.read(fd, min(65_536, limit - total_read))
            if not chunk:
                break
            chunks.append(chunk)
            total_read += len(chunk)
        raw_bytes = b"".join(chunks)
        if len(raw_bytes) != source_spec.byte_size:
            raise ValueError("manifest_source_fingerprint_mismatch")
        st2 = os.fstat(fd)
        if (st2.st_dev, st2.st_ino, st2.st_size) != (st1.st_dev, st1.st_ino, st1.st_size):
            raise ValueError("manifest_source_toctou_changed")
    finally:
        try:
            os.close(fd)
        except OSError:
            pass

    if "sha256:" + hashlib.sha256(raw_bytes).hexdigest() != source_spec.raw_sha256:
        raise ValueError("manifest_source_fingerprint_mismatch")
    resolved_candidate = candidate.resolve()
    if not resolved_candidate.is_relative_to(resolved_root):
        raise ValueError("manifest_source_symlink_rejected")
    return VerifiedManifestSource(
        canonical_path=candidate,
        raw_bytes=raw_bytes,
        stat_dev=st1.st_dev,
        stat_ino=st1.st_ino,
        byte_size=st1.st_size,
        raw_sha256=source_spec.raw_sha256,
        suffix=candidate.suffix.lower() or f".{source_spec.format}",
    )


def resolve_manifest_source_file(
    entry: TargetManifestEntry,
    roots: Mapping[str, Path],
) -> Path:
    """Resolve and verify size + raw SHA-256 of an entry's pinned source file."""

    return read_verified_manifest_source(entry, roots).canonical_path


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
    """Append one fsynced public-safe ledger record with 0600 permissions enforced."""

    ledger_path = Path(path)
    nofollow = getattr(os, "O_NOFOLLOW", 0)
    try:
        ledger_path.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(
            ledger_path,
            os.O_WRONLY | os.O_CREAT | os.O_APPEND | nofollow,
            0o600,
        )
    except OSError as exc:
        raise LedgerWriteError("ledger_append_failed") from exc
    try:
        os.fchmod(fd, 0o600)
        line = json.dumps(
            dict(record),
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
        )
        with os.fdopen(fd, "a", encoding="utf-8") as handle:
            fd = -1
            handle.write(line + "\n")
            handle.flush()
            os.fsync(handle.fileno())
    except OSError as exc:
        if fd >= 0:
            try:
                os.close(fd)
            except OSError:
                pass
        raise LedgerWriteError("ledger_append_failed") from exc
    except Exception:
        if fd >= 0:
            try:
                os.close(fd)
            except OSError:
                pass
        raise


def _db_fingerprint_from_store(store) -> dict[str, str]:
    reader = getattr(store, "get_db_identity", None)
    if not callable(reader):
        return {}
    ident = reader()
    if not isinstance(ident, Mapping):
        return {}
    return {
        "db_name": str(ident.get("db_name") or ""),
        "url_fingerprint": str(ident.get("url_fingerprint") or ""),
        "instance_start_time": str(ident.get("instance_start_time") or ""),
    }


def _normalized_db_fingerprint(raw: object) -> dict[str, str]:
    if not isinstance(raw, Mapping):
        return {}
    return {
        "db_name": str(raw.get("db_name") or ""),
        "url_fingerprint": str(raw.get("url_fingerprint") or ""),
        "instance_start_time": str(raw.get("instance_start_time") or ""),
    }


def select_manifest_entries(
    manifest: TargetManifest,
    *,
    session_allowlist: Sequence[str] | None = None,
    offset: int | None = None,
    batch_size: int | None = None,
    resume_ledger_path: Path | str | None = None,
    expected_db_fingerprint: Mapping[str, str] | None = None,
    expected_batch_id: str | None = None,
) -> tuple[list[TargetManifestEntry], dict[str, int]]:
    """Filter, slice, and apply mode-scoped identity-bound resume to manifest entries."""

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
        norm_expected_db = _normalized_db_fingerprint(expected_db_fingerprint)
        for row in load_ledger_entries(resume_ledger_path):
            if str(row.get("schema_version") or "") != LEDGER_SCHEMA_VERSION:
                raise ValueError("resume_ledger_schema_mismatch")
            mode = str(row.get("mode") or "")
            status = str(row.get("status") or "")
            if mode in {"validate_only", "classify"}:
                continue
            if row.get("dry_run") is True or status == "dry_run_validated":
                continue
            if mode == "migration":
                if str(row.get("manifest_sha256") or "") != manifest.manifest_sha256:
                    raise ValueError("resume_ledger_manifest_mismatch")
                row_batch_id = str(row.get("batch_id") or "")
                if not row_batch_id:
                    raise ValueError("resume_ledger_batch_id_missing")
                if expected_batch_id is not None and row_batch_id != expected_batch_id:
                    raise ValueError("resume_ledger_batch_id_mismatch")
                if norm_expected_db:
                    row_db = _normalized_db_fingerprint(row.get("db_fingerprint"))
                    if row_db != norm_expected_db:
                        raise ValueError("resume_ledger_db_mismatch")
                sid = str(row.get("session_id_hash") or "")
                if sid:
                    latest_by_session[sid] = row
                continue
            if mode == "rollback":
                row_db = _normalized_db_fingerprint(row.get("db_fingerprint"))
                if norm_expected_db and row_db and row_db != norm_expected_db:
                    raise ValueError("resume_ledger_db_mismatch")
                sid = str(row.get("session_id_hash") or "")
                if sid:
                    latest_by_session[sid] = row
                continue
            raise ValueError("resume_ledger_unknown_mode")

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
            if str(row.get("mode") or "") == "migration"
            and str(row.get("status") or "") == "imported_verified"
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
    verified_bytes: bytes | None = None,
    canonical_path: Path | None = None,
) -> SourceLocator:
    from .migration_cli import build_source_locator

    return build_source_locator(
        provider,
        path,
        allow_gemini_stem_fallback=allow_gemini_stem_fallback,
        verified_bytes=verified_bytes,
        canonical_path=canonical_path,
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
    updated_docs: Sequence[Mapping[str, str]] = (),
    attempted_doc_ids: Sequence[str] = (),
    deleted_doc_ids: Sequence[str] = (),
    remaining_doc_ids: Sequence[str] = (),
    source_hash: str = "",
    duration_ms: float = 0.0,
    manifest_sha256: str = "",
    db_fingerprint: Mapping[str, str] | None = None,
    dry_run: bool = False,
    strict_put_if_absent: bool | None = None,
    event: str = "",
    doc_id: str = "",
    doc_type: str = "",
    rev: str = "",
    mutation_kind: str = "",
) -> dict[str, object]:
    payload: dict[str, object] = {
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
        "updated_docs": list(updated_docs),
        "attempted_doc_ids": list(attempted_doc_ids),
        "deleted_doc_ids": list(deleted_doc_ids),
        "remaining_doc_ids": list(remaining_doc_ids),
        "source_hash": source_hash,
        "duration_ms": round(float(duration_ms), 3),
        "manifest_sha256": manifest_sha256,
        "db_fingerprint": dict(db_fingerprint or {}),
        "dry_run": bool(dry_run),
    }
    if strict_put_if_absent is not None:
        payload["strict_put_if_absent"] = bool(strict_put_if_absent)
    if event:
        payload["event"] = event
    if doc_id:
        payload["doc_id"] = doc_id
    if doc_type:
        payload["doc_type"] = doc_type
    if rev:
        payload["rev"] = rev
    if mutation_kind:
        payload["mutation_kind"] = mutation_kind
    return payload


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
        exp_doc_count = expected_docs.get("expected_doc_count")
        if exp_doc_count is not None and int(exp_doc_count) != (len(planned.source_documents) + 1):
            return "manifest_expected_doc_count_mismatch"
        exp_source_hash = str(expected_docs.get("expected_source_hash") or "")
        if exp_source_hash and exp_source_hash != planned.source_hash:
            return "manifest_expected_source_hash_mismatch"
        exp_chunk_ids = expected_docs.get("expected_chunk_doc_ids")
        if exp_chunk_ids is not None and list(exp_chunk_ids) != list(planned.expected_chunk_doc_ids):
            return "manifest_expected_chunk_doc_ids_mismatch"
    return None


def _invoke_locator_builder(
    locator_builder: Callable[..., SourceLocator],
    provider: str,
    read_path: Path,
    *,
    verified_bytes: bytes,
    canonical_path: Path,
) -> SourceLocator:
    try:
        params = inspect.signature(locator_builder).parameters
    except (TypeError, ValueError):
        params = {}
    if "verified_bytes" in params and "canonical_path" in params:
        return locator_builder(
            provider,
            read_path,
            verified_bytes=verified_bytes,
            canonical_path=canonical_path,
        )
    locator = locator_builder(provider, read_path)
    locator_hash = build_source_locator_hash(str(canonical_path))
    if provider == "gemini" and canonical_path.suffix.lower() == ".json":
        return replace(
            locator,
            source_path="",
            canonical_source_path="",
            source_locator_hash=locator.source_locator_hash or locator_hash,
        )
    return replace(
        locator,
        canonical_source_path=str(canonical_path),
        source_locator_hash=locator.source_locator_hash or locator_hash,
    )


def _plan_item_for_manifest_entry(
    entry: TargetManifestEntry,
    roots: Mapping[str, Path],
    *,
    locator_builder: Callable[..., SourceLocator],
) -> tuple[SourceLocator | None, PlannedHistoricalSource | ImportResult | None, str | None]:
    """Read once (O_NOFOLLOW + fstat + sha256) and plan purely from verified bytes."""

    try:
        verified = read_verified_manifest_source(entry, roots)
    except ValueError as exc:
        return None, None, str(exc)

    locator: SourceLocator | None = None
    canonical_hash = build_source_locator_hash(str(verified.canonical_path))
    try:
        if entry.provider == "gemini" and verified.suffix == ".json":
            locator = _invoke_locator_builder(
                locator_builder,
                entry.provider,
                verified.canonical_path,
                verified_bytes=verified.raw_bytes,
                canonical_path=verified.canonical_path,
            )
            planned = plan_historical_source(locator=locator)
        else:
            with tempfile.TemporaryDirectory() as tmp_dir:
                os.chmod(tmp_dir, 0o700)
                tmp_path = Path(tmp_dir) / f"verified{verified.suffix}"
                fd = os.open(tmp_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
                try:
                    os.fchmod(fd, 0o600)
                    view = memoryview(verified.raw_bytes)
                    written = 0
                    while written < len(view):
                        written += os.write(fd, view[written:])
                finally:
                    os.close(fd)
                locator = _invoke_locator_builder(
                    locator_builder,
                    entry.provider,
                    tmp_path,
                    verified_bytes=verified.raw_bytes,
                    canonical_path=verified.canonical_path,
                )
                planned = plan_historical_source(locator=locator)
    except ValueError as exc:
        error_code = str(exc).split(":", 1)[0].strip() or "source_parse_failed"
        fallback_locator = SourceLocator(
            provider=entry.provider,
            source_path="",
            canonical_source_path="",
            source_locator_hash=canonical_hash,
        )
        return locator or fallback_locator, None, error_code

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
                        manifest_sha256=manifest.manifest_sha256 if manifest is not None else "",
                        dry_run=True,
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
                    manifest_sha256=manifest.manifest_sha256 if manifest is not None else "",
                    dry_run=True,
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
                        manifest_sha256=manifest.manifest_sha256,
                        dry_run=True,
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
                    manifest_sha256=manifest.manifest_sha256,
                    dry_run=True,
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


class _WriteRateLimiter:
    """Enforce per-PUT rate limit using caller-supplied clock/sleep seams."""

    def __init__(
        self,
        max_writes_per_sec: float | None,
        *,
        sleep_fn: Callable[[float], None] = time.sleep,
        monotonic_fn: Callable[[], float] = time.monotonic,
    ) -> None:
        self._interval = (
            1.0 / float(max_writes_per_sec)
            if max_writes_per_sec is not None and float(max_writes_per_sec) > 0
            else 0.0
        )
        self._sleep_fn = sleep_fn
        self._monotonic_fn = monotonic_fn
        self._next_allowed: float | None = None

    def acquire(self) -> None:
        if self._interval <= 0:
            return
        now = self._monotonic_fn()
        if self._next_allowed is None:
            self._next_allowed = now + self._interval
            return
        if self._next_allowed > now:
            self._sleep_fn(self._next_allowed - now)
            now = max(self._monotonic_fn(), self._next_allowed)
        self._next_allowed = now + self._interval


def _notes_have_http_5xx(notes: Sequence[str]) -> bool:
    return any(str(note).startswith("couchdb_http_5") for note in notes)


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
    """Execute bounded manifest-driven migration with fail-fast and durable ledger."""

    def _early_error(error_class: str) -> dict[str, object]:
        return {
            "schema_version": "transcript_migration_manifest_run.v1",
            "status": "error",
            "error_class": error_class,
            "dry_run": dry_run,
            "mutation_performed": False,
            "batch_id": batch_id,
            "manifest_sha256": manifest.manifest_sha256,
            "selected": 0,
            "skipped_already_imported": 0,
            "processed": 0,
            "imported": 0,
            "ambiguous": 0,
            "mismatch": 0,
            "conflicts": 0,
            "partial_write_aborted": 0,
            "uncertain_writes": 0,
            "leak_blocked": 0,
            "http_5xx": 0,
            "errors": 1,
            "chunks_written": 0,
            "docs_written": 0,
            "p95_latency_ms": 0.0,
            "stopped_reason": error_class,
        }

    if not dry_run:
        if not strict_put_if_absent:
            return _early_error("manifest_live_requires_strict_put_if_absent")
        if not ledger_out:
            return _early_error("ledger_out_required_for_live")
        if not str(batch_id or "").strip():
            return _early_error("batch_id_required")

    build_locator = locator_builder or _default_locator_builder
    db_fingerprint = _db_fingerprint_from_store(store)
    selected, selection_meta = select_manifest_entries(
        manifest,
        session_allowlist=session_allowlist,
        offset=offset,
        batch_size=batch_size,
        resume_ledger_path=resume_from_ledger,
        expected_db_fingerprint=(db_fingerprint if (not dry_run and db_fingerprint) else None),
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
    effective_deadline = (
        started_wall + float(timeout_seconds)
        if timeout_seconds is not None
        else None
    )
    if effective_deadline is not None and not dry_run and hasattr(active_store, "deadline_monotonic"):
        active_store.deadline_monotonic = effective_deadline
    rate_limiter = _WriteRateLimiter(
        max_writes_per_sec,
        sleep_fn=sleep_fn,
        monotonic_fn=monotonic_fn,
    )

    imported = 0
    conflicts = 0
    partial_aborted = 0
    uncertain_writes = 0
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
        if effective_deadline is not None and monotonic_fn() >= effective_deadline:
            stopped_reason = "timeout_seconds_exceeded"
            break

        if index > 0 and inter_session_delay_ms and inter_session_delay_ms > 0:
            sleep_fn(float(inter_session_delay_ms) / 1000.0)
            if effective_deadline is not None and monotonic_fn() >= effective_deadline:
                stopped_reason = "timeout_seconds_exceeded"
                break

        session_start = monotonic_fn()
        if entry.pre_classification not in {"NEW", "UNCLASSIFIED"}:
            duration_ms = (monotonic_fn() - session_start) * 1000.0
            durations_ms.append(duration_ms)
            errors += 1
            if entry.pre_classification in {"CONFLICT", "TOMBSTONE_PRESENT", "ACTIVE_POINTER_PRESENT"}:
                conflicts += 1
            err_code = f"manifest_pre_classification_blocked:{entry.pre_classification}"
            row = _ledger_entry(
                mode="migration",
                batch_id=batch_id,
                entry_seq=entry.entry_seq,
                provider=entry.provider,
                session_id_hash=entry.session_id_hash,
                source_locator_hash=entry.canonical_locator_hash,
                pre_state=entry.pre_classification,
                status="error",
                failed_stage="precheck",
                error_class=err_code,
                duration_ms=duration_ms,
                manifest_sha256=manifest.manifest_sha256,
                db_fingerprint=db_fingerprint,
                dry_run=dry_run,
                strict_put_if_absent=strict_put_if_absent,
                event="session_summary",
            )
            if ledger_out:
                try:
                    append_ledger_entry(ledger_out, row)
                except LedgerWriteError:
                    stopped_reason = "ledger_append_failed"
                    break
            session_results.append(row)
            if stop_on_error or (
                effective_max_errors is not None and errors >= max(1, effective_max_errors)
            ):
                stopped_reason = "pre_classification_blocked"
                break
            continue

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
                    locator.source_locator_hash
                    if locator is not None and locator.source_locator_hash
                    else entry.canonical_locator_hash
                ),
                status=status_val,
                failed_stage="precheck",
                error_class=plan_error or status_val,
                duration_ms=duration_ms,
                manifest_sha256=manifest.manifest_sha256,
                db_fingerprint=db_fingerprint,
                dry_run=dry_run,
                strict_put_if_absent=strict_put_if_absent,
                event="session_summary",
            )
            if ledger_out:
                try:
                    append_ledger_entry(ledger_out, row)
                except LedgerWriteError:
                    stopped_reason = "ledger_append_failed"
                    break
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

        expected_doc_ids = [
            *(str(doc["_id"]) for doc in planned.source_documents),
            str(planned.coverage_doc["_id"]),
        ]
        if ledger_out:
            try:
                append_ledger_entry(
                    ledger_out,
                    _ledger_entry(
                        mode="migration",
                        batch_id=batch_id,
                        entry_seq=entry.entry_seq,
                        provider=planned.provider,
                        session_id_hash=planned.session_id_hash,
                        source_locator_hash=planned.source_locator_hash,
                        pre_state=entry.pre_classification,
                        status="write_intent",
                        expected_chunk_count=planned_chunks,
                        attempted_doc_ids=expected_doc_ids,
                        source_hash=planned.source_hash,
                        manifest_sha256=manifest.manifest_sha256,
                        db_fingerprint=db_fingerprint,
                        dry_run=dry_run,
                        strict_put_if_absent=strict_put_if_absent,
                        event="session_write_intent",
                    ),
                )
            except LedgerWriteError:
                errors += 1
                stopped_reason = "ledger_append_failed"
                break

        session_confirmed: list[tuple[str, str, str, str]] = []

        def _before_put(doc_id: str, doc_type: str, _write_op: str) -> None:
            if effective_deadline is not None and monotonic_fn() >= effective_deadline:
                raise _DeadlineExceededError("timeout_seconds_exceeded")
            rate_limiter.acquire()
            if effective_deadline is not None and monotonic_fn() >= effective_deadline:
                raise _DeadlineExceededError("timeout_seconds_exceeded")
            if ledger_out:
                append_ledger_entry(
                    ledger_out,
                    _ledger_entry(
                        mode="migration",
                        batch_id=batch_id,
                        entry_seq=entry.entry_seq,
                        provider=planned.provider,
                        session_id_hash=planned.session_id_hash,
                        source_locator_hash=planned.source_locator_hash,
                        pre_state=entry.pre_classification,
                        status="write_intent",
                        expected_chunk_count=planned_chunks,
                        attempted_doc_ids=[doc_id] if doc_id else (),
                        source_hash=planned.source_hash,
                        manifest_sha256=manifest.manifest_sha256,
                        db_fingerprint=db_fingerprint,
                        dry_run=dry_run,
                        strict_put_if_absent=strict_put_if_absent,
                        event="write_intent",
                        doc_id=doc_id,
                        doc_type=doc_type,
                    ),
                )

        def _on_put_confirmed(doc_id: str, doc_type: str, rev: str, kind: str) -> None:
            session_confirmed.append((doc_id, doc_type, rev, kind))
            if ledger_out:
                doc_entry = {"doc_id": doc_id, "doc_type": doc_type, "created_rev": rev, "mutation_kind": kind}
                append_ledger_entry(
                    ledger_out,
                    _ledger_entry(
                        mode="migration",
                        batch_id=batch_id,
                        entry_seq=entry.entry_seq,
                        provider=planned.provider,
                        session_id_hash=planned.session_id_hash,
                        source_locator_hash=planned.source_locator_hash,
                        pre_state=entry.pre_classification,
                        status="write_confirmed",
                        expected_chunk_count=planned_chunks,
                        written_chunk_count=1 if doc_type == SourceDocType.CONVERSATION_CHUNK else 0,
                        created_docs=[doc_entry] if kind == "created" else (),
                        updated_docs=[doc_entry] if kind != "created" else (),
                        source_hash=planned.source_hash,
                        manifest_sha256=manifest.manifest_sha256,
                        db_fingerprint=db_fingerprint,
                        dry_run=dry_run,
                        strict_put_if_absent=strict_put_if_absent,
                        event="write_confirmed",
                        doc_id=doc_id,
                        doc_type=doc_type,
                        rev=rev,
                        mutation_kind=kind,
                    ),
                )

        try:
            result = import_historical_source(
                locator=locator,
                store=active_store,
                planned=planned,
                strict_put_if_absent=strict_put_if_absent,
                before_write=_before_put,
                on_write_confirmed=_on_put_confirmed,
                track_write_outcomes=True,
            )
            consecutive_5xx = 0
        except LedgerWriteError:
            errors += 1
            docs_written_total += len(session_confirmed)
            stopped_reason = "ledger_append_failed"
            break
        except _DeadlineExceededError:
            duration_ms = (monotonic_fn() - session_start) * 1000.0
            durations_ms.append(duration_ms)
            stopped_reason = "timeout_seconds_exceeded"
            if ledger_out:
                try:
                    append_ledger_entry(
                        ledger_out,
                        _ledger_entry(
                            mode="migration",
                            batch_id=batch_id,
                            entry_seq=entry.entry_seq,
                            provider=planned.provider,
                            session_id_hash=planned.session_id_hash,
                            source_locator_hash=planned.source_locator_hash,
                            pre_state=entry.pre_classification,
                            status="skipped_timeout_before_write",
                            error_class="timeout_seconds_exceeded",
                            expected_chunk_count=planned_chunks,
                            source_hash=planned.source_hash,
                            duration_ms=duration_ms,
                            manifest_sha256=manifest.manifest_sha256,
                            db_fingerprint=db_fingerprint,
                            dry_run=dry_run,
                            strict_put_if_absent=strict_put_if_absent,
                            event="session_summary",
                        ),
                    )
                except LedgerWriteError:
                    errors += 1
                    stopped_reason = "ledger_append_failed"
            break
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
                manifest_sha256=manifest.manifest_sha256,
                db_fingerprint=db_fingerprint,
                dry_run=dry_run,
                strict_put_if_absent=strict_put_if_absent,
                event="session_summary",
            )
            if ledger_out:
                try:
                    append_ledger_entry(ledger_out, row)
                except LedgerWriteError:
                    stopped_reason = "ledger_append_failed"
                    break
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
        written_records = result.written_records or tuple(
            (doc_id, doc_type, created_rev, "created")
            for doc_id, doc_type, created_rev in result.written_revisions
        )
        created_docs = [
            {
                "doc_id": doc_id,
                "doc_type": doc_type,
                "created_rev": created_rev,
                "mutation_kind": "created",
            }
            for doc_id, doc_type, created_rev, kind in written_records
            if kind == "created"
        ]
        updated_docs = [
            {
                "doc_id": doc_id,
                "doc_type": doc_type,
                "created_rev": created_rev,
                "mutation_kind": kind,
            }
            for doc_id, doc_type, created_rev, kind in written_records
            if kind != "created"
        ]
        written_chunk_count = sum(
            1
            for _, doc_type, _rev, _kind in written_records
            if doc_type == SourceDocType.CONVERSATION_CHUNK
        )
        docs_written_total += len(created_docs) + len(updated_docs)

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
                    if exc.status_code is not None and exc.status_code >= 500:
                        http_5xx += 1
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
            if result.status == ImportStatus.WRITE_OUTCOME_UNCERTAIN:
                uncertain_writes += 1
                if _notes_have_http_5xx(result.notes):
                    http_5xx += 1
            elif result.status == ImportStatus.PARTIAL_WRITE_ABORTED:
                partial_aborted += 1
                if _notes_have_http_5xx(result.notes):
                    http_5xx += 1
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
            pre_state=entry.pre_classification,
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
            updated_docs=updated_docs,
            attempted_doc_ids=result.attempted_doc_ids,
            source_hash=result.source_hash or planned.source_hash,
            duration_ms=duration_ms,
            manifest_sha256=manifest.manifest_sha256,
            db_fingerprint=db_fingerprint,
            dry_run=dry_run,
            strict_put_if_absent=strict_put_if_absent,
            event="session_summary",
        )
        if ledger_out:
            try:
                append_ledger_entry(ledger_out, row)
            except LedgerWriteError:
                stopped_reason = "ledger_append_failed"
                break
        session_results.append(row)

        if leak_blocked >= 1:
            stopped_reason = "leak_blocked_threshold_reached"
            break
        if uncertain_writes >= 1:
            stopped_reason = "write_outcome_uncertain"
            break
        if partial_aborted >= 1:
            stopped_reason = "partial_write_aborted"
            break
        if readback_error:
            stopped_reason = "readback_verification_failed"
            break
        if http_5xx >= max(1, effective_max_http_5xx):
            stopped_reason = "http_5xx_threshold_reached"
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
        "uncertain_writes": uncertain_writes,
        "leak_blocked": leak_blocked,
        "http_5xx": http_5xx,
        "errors": errors,
        "chunks_written": chunks_written_total,
        "docs_written": docs_written_total,
        "p95_latency_ms": round(_percentile(durations_ms, 0.95), 3),
        "stopped_reason": stopped_reason,
    }


def _rev_generation(rev: str) -> int | None:
    prefix = str(rev or "").split("-", 1)[0]
    return int(prefix) if prefix.isdigit() else None


def _rollback_sort_key(doc_entry: Mapping[str, object]) -> tuple[int, str]:
    doc_type = str(doc_entry.get("doc_type") or "")
    order = {
        SourceDocType.PROJECTION_STATE: 0,
        SourceDocType.ACTIVE_SOURCE_REVISION: 0,
        SourceDocType.SOURCE_REVISION_MANIFEST: 0,
        SourceDocType.SOURCE_REVISION_MEMBER: 0,
        SourceDocType.COVERAGE_MANIFEST: 0,
        SourceDocType.CONVERSATION_CHUNK: 1,
        SourceDocType.TRANSCRIPT_SESSION: 2,
    }.get(doc_type, 1)
    return (order, str(doc_entry.get("doc_id") or ""))


def _collect_rollback_ledger_state(ledger_path: Path | str) -> dict[str, object]:
    rows = load_ledger_entries(ledger_path)
    docs_by_session: dict[str, dict[str, dict[str, str]]] = {}
    session_meta: dict[str, dict[str, object]] = {}
    non_created_sessions: set[str] = set()
    prior_deleted_ids: set[str] = set()
    resolved_sessions: set[str] = set()
    db_fingerprints: list[dict[str, str]] = []
    manifest_shas: set[str] = set()

    for row in rows:
        if str(row.get("schema_version") or "") != LEDGER_SCHEMA_VERSION:
            raise ValueError("ledger_schema_mismatch")
        mode = str(row.get("mode") or "")
        status = str(row.get("status") or "")
        if mode in {"validate_only", "classify"}:
            continue
        if row.get("dry_run") is True or status == "dry_run_validated":
            continue
        sid = str(row.get("session_id_hash") or "")
        if not sid:
            continue
        row_fp = _normalized_db_fingerprint(row.get("db_fingerprint"))
        if any(row_fp.values()):
            db_fingerprints.append(row_fp)

        if mode == "rollback":
            did = str(row.get("doc_id") or "")
            if status == "rollback_doc_deleted" and did:
                prior_deleted_ids.add(did)
            for item_id in row.get("deleted_doc_ids") or ():
                if item_id:
                    prior_deleted_ids.add(str(item_id))
            if status == "resolved_by_rollback":
                resolved_sessions.add(sid)
            elif status in {"partial_rollback", "rollback_intent", "rollback_blocked"}:
                resolved_sessions.discard(sid)
            continue

        if mode != "migration":
            continue

        resolved_sessions.discard(sid)
        if str(row.get("manifest_sha256") or ""):
            manifest_shas.add(str(row.get("manifest_sha256")))
        meta = session_meta.setdefault(
            sid,
            {
                "entry_seq": int(row.get("entry_seq") or 0),
                "provider": str(row.get("provider") or ""),
            },
        )
        if row.get("provider"):
            meta["provider"] = str(row.get("provider"))
        if row.get("entry_seq"):
            meta["entry_seq"] = int(row.get("entry_seq") or 0)

        if row.get("strict_put_if_absent") is False:
            non_created_sessions.add(sid)
        if row.get("updated_docs"):
            non_created_sessions.add(sid)
        if row.get("mutation_kind") and str(row.get("mutation_kind")) != "created":
            non_created_sessions.add(sid)

        for item in row.get("created_docs") or ():
            if not isinstance(item, Mapping):
                continue
            doc_id = str(item.get("doc_id") or "")
            doc_type = str(item.get("doc_type") or "")
            created_rev = str(item.get("created_rev") or "")
            kind = str(item.get("mutation_kind") or "created")
            if kind != "created":
                non_created_sessions.add(sid)
                continue
            if doc_id and created_rev:
                docs_by_session.setdefault(sid, {})[doc_id] = {
                    "doc_id": doc_id,
                    "doc_type": doc_type,
                    "created_rev": created_rev,
                }
        if str(row.get("event") or "") == "write_confirmed":
            doc_id = str(row.get("doc_id") or "")
            doc_type = str(row.get("doc_type") or "")
            rev = str(row.get("rev") or "")
            kind = str(row.get("mutation_kind") or "created")
            if kind != "created":
                non_created_sessions.add(sid)
            elif doc_id and rev:
                docs_by_session.setdefault(sid, {})[doc_id] = {
                    "doc_id": doc_id,
                    "doc_type": doc_type,
                    "created_rev": rev,
                }

    active_sessions = {
        sid: doc_map
        for sid, doc_map in docs_by_session.items()
        if sid not in resolved_sessions
    }
    return {
        "docs_by_session": active_sessions,
        "session_meta": session_meta,
        "non_created_sessions": non_created_sessions,
        "prior_deleted_ids": prior_deleted_ids,
        "resolved_sessions": resolved_sessions,
        "db_fingerprints": db_fingerprints,
        "manifest_sha256": next(iter(manifest_shas), ""),
    }


def inspect_rollback_ledger_counts(ledger_path: Path | str) -> dict[str, int]:
    """Return active session and document counts targeted by a rollback ledger."""

    state = _collect_rollback_ledger_state(ledger_path)
    docs_by_session: dict[str, dict[str, dict[str, str]]] = state["docs_by_session"]  # type: ignore[assignment]
    non_created_sessions: set[str] = state["non_created_sessions"]  # type: ignore[assignment]
    all_sids = set(docs_by_session) | non_created_sessions
    total_docs = sum(len(docs_by_session.get(sid) or {}) for sid in all_sids)
    return {
        "sessions": len(all_sids),
        "docs": total_docs,
    }


def run_rollback_ledger(
    *,
    store,
    ledger_path: Path | str,
    dry_run: bool = False,
    ledger_out: Path | str | None = None,
    batch_id: str = "",
    concurrent_writer_control: Mapping[str, object] | None = None,
    max_sessions: int | None = None,
    max_docs: int | None = None,
    max_writes_per_sec: float | None = None,
    timeout_seconds: float | None = None,
    abort_thresholds: Mapping[str, object] | None = None,
    stability_window_ms: int = 200,
    sleep_fn: Callable[[float], None] = time.sleep,
    monotonic_fn: Callable[[], float] = time.monotonic,
) -> dict[str, object]:
    """Conditionally roll back newly created ledger documents behind a writer fence."""

    def _rollback_early_error(error_class: str, *, blocked_reasons: dict[str, int] | None = None) -> dict[str, object]:
        return {
            "schema_version": "transcript_migration_rollback.v1",
            "status": "error",
            "error_class": error_class,
            "stopped_reason": error_class,
            "dry_run": dry_run,
            "mutation_performed": False,
            "sessions_inspected": 0,
            "sessions_rolled_back": 0,
            "sessions_already_rolled_back": 0,
            "sessions_blocked": 0,
            "sessions_partial_rollback": 0,
            "docs_deleted": 0,
            "docs_already_deleted": 0,
            "docs_already_missing": 0,
            "would_delete_docs": 0,
            "blocked_reasons": dict(blocked_reasons or {}),
        }

    state = _collect_rollback_ledger_state(ledger_path)
    docs_by_session: dict[str, dict[str, dict[str, str]]] = state["docs_by_session"]  # type: ignore[assignment]
    session_meta: dict[str, dict[str, object]] = state["session_meta"]  # type: ignore[assignment]
    non_created_sessions: set[str] = state["non_created_sessions"]  # type: ignore[assignment]
    prior_deleted_ids: set[str] = state["prior_deleted_ids"]  # type: ignore[assignment]
    db_fingerprints: list[dict[str, str]] = state["db_fingerprints"]  # type: ignore[assignment]
    manifest_sha256: str = str(state["manifest_sha256"] or "")

    target_sids = sorted(set(docs_by_session) | non_created_sessions)
    total_target_docs = sum(len(docs_by_session.get(sid) or {}) for sid in target_sids)
    if max_sessions is not None and len(target_sids) > int(max_sessions):
        return _rollback_early_error("rollback_max_sessions_exceeded")
    if max_docs is not None and total_target_docs > int(max_docs):
        return _rollback_early_error("rollback_max_docs_exceeded")

    store_fp = _db_fingerprint_from_store(store)
    expected_seq = ""
    if not dry_run:
        if not ledger_out:
            return _rollback_early_error("rollback_ledger_out_required_for_live")
        if not isinstance(concurrent_writer_control, Mapping):
            return _rollback_early_error("rollback_fence_required")
        if (
            concurrent_writer_control.get("acknowledged") is not True
            or concurrent_writer_control.get("ingress_overlap_checked") is not True
        ):
            return _rollback_early_error("rollback_fence_required")
        if concurrent_writer_control.get("watch_policy") != "paused":
            return _rollback_early_error("rollback_fence_concurrent_writers_not_paused")

        if any(fp != store_fp for fp in db_fingerprints if any(store_fp.values())):
            return _rollback_early_error("rollback_ledger_db_mismatch")

        ident_before = store.get_db_identity() if callable(getattr(store, "get_db_identity", None)) else {}
        seq1 = str(ident_before.get("update_seq") or "")
        if stability_window_ms > 0:
            sleep_fn(float(stability_window_ms) / 1000.0)
        ident_after = store.get_db_identity() if callable(getattr(store, "get_db_identity", None)) else {}
        seq2 = str(ident_after.get("update_seq") or "")
        if seq1 != seq2:
            return _rollback_early_error("rollback_fence_update_seq_unstable")
        expected_seq = seq2

    thresholds = dict(abort_thresholds or {})
    effective_max_errors = _stricter_int_bound(None, thresholds.get("max_errors"))
    effective_max_conflicts = _stricter_int_bound(None, thresholds.get("max_conflicts"))
    effective_max_http_5xx = int(thresholds.get("max_http_5xx", 5))
    effective_max_p95_ms = (
        float(thresholds["max_p95_latency_ms"])
        if "max_p95_latency_ms" in thresholds
        else None
    )

    started_wall = monotonic_fn()
    effective_deadline = (
        started_wall + float(timeout_seconds)
        if timeout_seconds is not None
        else None
    )
    if effective_deadline is not None and not dry_run and hasattr(store, "deadline_monotonic"):
        store.deadline_monotonic = effective_deadline
    rate_limiter = _WriteRateLimiter(
        max_writes_per_sec,
        sleep_fn=sleep_fn,
        monotonic_fn=monotonic_fn,
    )

    sessions_inspected = 0
    sessions_rolled_back = 0
    sessions_already_rolled_back = 0
    sessions_blocked = 0
    sessions_partial_rollback = 0
    docs_deleted = 0
    docs_already_deleted = 0
    docs_already_missing = 0
    would_delete_docs = 0
    conflicts_seen = 0
    errors_seen = 0
    http_5xx = 0
    durations_ms: list[float] = []
    blocked_reasons: dict[str, int] = {}
    stopped_reason = ""

    def _record_block(sid: str, reason: str, deleted_ids: list[str], remaining_ids: list[str], meta: Mapping[str, object]) -> None:
        nonlocal sessions_blocked, sessions_partial_rollback, conflicts_seen, errors_seen
        sessions_blocked += 1
        errors_seen += 1
        conflicts_seen += 1
        if deleted_ids:
            sessions_partial_rollback += 1
        blocked_reasons[reason] = blocked_reasons.get(reason, 0) + 1
        if ledger_out and not dry_run:
            rb_status = "partial_rollback" if deleted_ids else "rollback_blocked"
            append_ledger_entry(
                ledger_out,
                _ledger_entry(
                    mode="rollback",
                    batch_id=batch_id,
                    entry_seq=int(meta.get("entry_seq") or 0),
                    provider=str(meta.get("provider") or ""),
                    session_id_hash=sid,
                    status=rb_status,
                    error_class=reason,
                    deleted_doc_ids=deleted_ids,
                    remaining_doc_ids=remaining_ids,
                    manifest_sha256=manifest_sha256,
                    db_fingerprint=store_fp,
                    dry_run=False,
                    event="rollback_session_summary",
                ),
            )

    def _should_abort_rollback() -> str:
        if http_5xx >= max(1, effective_max_http_5xx):
            return "http_5xx_threshold_reached"
        if effective_max_conflicts is not None and conflicts_seen >= max(1, effective_max_conflicts):
            return "conflict_threshold_reached"
        if effective_max_errors is not None and errors_seen >= max(1, effective_max_errors):
            return "error_threshold_reached"
        if effective_max_p95_ms is not None and len(durations_ms) >= 3:
            if _percentile(durations_ms, 0.95) > effective_max_p95_ms:
                return "p95_latency_threshold_exceeded"
        return ""

    for sid in target_sids:
        if effective_deadline is not None and monotonic_fn() >= effective_deadline:
            stopped_reason = "timeout_seconds_exceeded"
            break

        session_start = monotonic_fn()
        meta = session_meta.get(sid) or {}
        doc_map = docs_by_session.get(sid) or {}
        sessions_inspected += 1

        if sid in non_created_sessions:
            try:
                _record_block(
                    sid,
                    "rollback_blocked_non_created_mutation",
                    [],
                    sorted(doc_map),
                    meta,
                )
            except LedgerWriteError:
                stopped_reason = "ledger_append_failed"
                break
            durations_ms.append((monotonic_fn() - session_start) * 1000.0)
            abort = _should_abort_rollback()
            if abort:
                stopped_reason = abort
                break
            continue

        if _downstream_references_exist(store=store, session_id_hash=sid):
            try:
                _record_block(
                    sid,
                    "rollback_blocked_downstream_ref",
                    [],
                    sorted(doc_map),
                    meta,
                )
            except LedgerWriteError:
                stopped_reason = "ledger_append_failed"
                break
            durations_ms.append((monotonic_fn() - session_start) * 1000.0)
            abort = _should_abort_rollback()
            if abort:
                stopped_reason = abort
                break
            continue

        ordered_docs = sorted(doc_map.values(), key=_rollback_sort_key)
        status_map = store.get_many_status([d["doc_id"] for d in ordered_docs])
        rev_mismatch = False
        existing_to_delete: list[dict[str, str]] = []
        for doc_spec in ordered_docs:
            doc_id = doc_spec["doc_id"]
            info = status_map.get(doc_id, {})
            status = info.get("status")
            if status == "missing":
                docs_already_missing += 1
                continue
            if status == "deleted":
                c_gen = _rev_generation(doc_spec["created_rev"])
                d_gen = _rev_generation(str(info.get("rev") or ""))
                if doc_id in prior_deleted_ids or (c_gen is not None and d_gen == c_gen + 1):
                    docs_already_deleted += 1
                    continue
                rev_mismatch = True
                break
            if status != "present" or str(info.get("rev") or "") != doc_spec["created_rev"]:
                rev_mismatch = True
                break
            existing_to_delete.append(doc_spec)

        if rev_mismatch:
            try:
                _record_block(
                    sid,
                    "rollback_blocked_rev_moved",
                    [],
                    [d["doc_id"] for d in ordered_docs],
                    meta,
                )
            except LedgerWriteError:
                stopped_reason = "ledger_append_failed"
                break
            durations_ms.append((monotonic_fn() - session_start) * 1000.0)
            abort = _should_abort_rollback()
            if abort:
                stopped_reason = abort
                break
            continue

        if dry_run:
            would_delete_docs += len(existing_to_delete)
            durations_ms.append((monotonic_fn() - session_start) * 1000.0)
            continue

        if not existing_to_delete:
            if ledger_out:
                try:
                    append_ledger_entry(
                        ledger_out,
                        _ledger_entry(
                            mode="rollback",
                            batch_id=batch_id,
                            entry_seq=int(meta.get("entry_seq") or 0),
                            provider=str(meta.get("provider") or ""),
                            session_id_hash=sid,
                            status="resolved_by_rollback",
                            manifest_sha256=manifest_sha256,
                            db_fingerprint=store_fp,
                            dry_run=False,
                            event="rollback_session_summary",
                        ),
                    )
                except LedgerWriteError:
                    stopped_reason = "ledger_append_failed"
                    break
            sessions_already_rolled_back += 1
            sessions_rolled_back += 1
            durations_ms.append((monotonic_fn() - session_start) * 1000.0)
            continue

        if ledger_out:
            try:
                append_ledger_entry(
                    ledger_out,
                    _ledger_entry(
                        mode="rollback",
                        batch_id=batch_id,
                        entry_seq=int(meta.get("entry_seq") or 0),
                        provider=str(meta.get("provider") or ""),
                        session_id_hash=sid,
                        status="rollback_intent",
                        remaining_doc_ids=[d["doc_id"] for d in existing_to_delete],
                        manifest_sha256=manifest_sha256,
                        db_fingerprint=store_fp,
                        dry_run=False,
                        event="rollback_intent",
                    ),
                )
            except LedgerWriteError:
                stopped_reason = "ledger_append_failed"
                break

        deleted_ids: list[str] = []
        failed_reason = ""
        ledger_write_failed = False
        for idx, doc_spec in enumerate(existing_to_delete):
            doc_id = doc_spec["doc_id"]
            if effective_deadline is not None and monotonic_fn() >= effective_deadline:
                failed_reason = "rollback_blocked_timeout_exceeded"
                stopped_reason = "timeout_seconds_exceeded"
                break
            cur_ident = (
                store.get_db_identity()
                if callable(getattr(store, "get_db_identity", None))
                else {}
            )
            cur_seq = str(cur_ident.get("update_seq") or "")
            if expected_seq and cur_seq != expected_seq:
                failed_reason = "rollback_blocked_concurrent_db_mutation"
                break
            if _downstream_references_exist(store=store, session_id_hash=sid):
                failed_reason = "rollback_blocked_downstream_ref"
                break
            rate_limiter.acquire()
            if effective_deadline is not None and monotonic_fn() >= effective_deadline:
                failed_reason = "rollback_blocked_timeout_exceeded"
                stopped_reason = "timeout_seconds_exceeded"
                break
            try:
                deleted = store.delete_if_revision(
                    doc_id,
                    expected_rev=doc_spec["created_rev"],
                    require_no_downstream_refs=True,
                )
            except CouchDBError as exc:
                if exc.status_code is not None and exc.status_code >= 500:
                    http_5xx += 1
                failed_reason = (
                    f"rollback_blocked_couchdb_http_{exc.status_code}"
                    if exc.status_code
                    else "rollback_blocked_CouchDBError"
                )
                break
            except SourceStoreConflict as exc:
                msg = str(exc).lower()
                if "downstream reference" in msg or "active source revision" in msg:
                    failed_reason = "rollback_blocked_downstream_ref"
                elif "conditional delete revision" in msg or "immutable" in msg or "revision" in msg:
                    failed_reason = "rollback_blocked_rev_moved"
                else:
                    failed_reason = "rollback_blocked_SourceStoreConflict"
                break
            except Exception as exc:  # noqa: BLE001 - fail-closed on delete race
                failed_reason = f"rollback_blocked_{type(exc).__name__}"
                break

            post_ident = (
                store.get_db_identity()
                if callable(getattr(store, "get_db_identity", None))
                else {}
            )
            expected_seq = str(post_ident.get("update_seq") or "")
            if deleted:
                deleted_ids.append(doc_id)
                docs_deleted += 1
                if ledger_out:
                    try:
                        append_ledger_entry(
                            ledger_out,
                            _ledger_entry(
                                mode="rollback",
                                batch_id=batch_id,
                                entry_seq=int(meta.get("entry_seq") or 0),
                                provider=str(meta.get("provider") or ""),
                                session_id_hash=sid,
                                status="rollback_doc_deleted",
                                doc_id=doc_id,
                                doc_type=doc_spec["doc_type"],
                                rev=doc_spec["created_rev"],
                                manifest_sha256=manifest_sha256,
                                db_fingerprint=store_fp,
                                dry_run=False,
                                event="rollback_doc_deleted",
                            ),
                        )
                    except LedgerWriteError:
                        ledger_write_failed = True
                        stopped_reason = "ledger_append_failed"
                        break

        durations_ms.append((monotonic_fn() - session_start) * 1000.0)
        if ledger_write_failed:
            break
        if failed_reason:
            remaining_ids = [
                d["doc_id"] for d in existing_to_delete if d["doc_id"] not in set(deleted_ids)
            ]
            try:
                _record_block(sid, failed_reason, deleted_ids, remaining_ids, meta)
            except LedgerWriteError:
                stopped_reason = "ledger_append_failed"
                break
            if stopped_reason == "timeout_seconds_exceeded":
                break
            abort = _should_abort_rollback()
            if abort:
                stopped_reason = abort
                break
            continue

        if ledger_out:
            try:
                append_ledger_entry(
                    ledger_out,
                    _ledger_entry(
                        mode="rollback",
                        batch_id=batch_id,
                        entry_seq=int(meta.get("entry_seq") or 0),
                        provider=str(meta.get("provider") or ""),
                        session_id_hash=sid,
                        status="resolved_by_rollback",
                        deleted_doc_ids=deleted_ids,
                        manifest_sha256=manifest_sha256,
                        db_fingerprint=store_fp,
                        dry_run=False,
                        event="rollback_session_summary",
                    ),
                )
            except LedgerWriteError:
                stopped_reason = "ledger_append_failed"
                break
        sessions_rolled_back += 1

    return {
        "schema_version": "transcript_migration_rollback.v1",
        "status": "ok" if sessions_blocked == 0 and not stopped_reason else "error",
        "stopped_reason": stopped_reason,
        "dry_run": dry_run,
        "mutation_performed": bool(docs_deleted) and not dry_run,
        "sessions_inspected": sessions_inspected,
        "sessions_rolled_back": sessions_rolled_back,
        "sessions_already_rolled_back": sessions_already_rolled_back,
        "sessions_blocked": sessions_blocked,
        "sessions_partial_rollback": sessions_partial_rollback,
        "docs_deleted": docs_deleted,
        "docs_already_deleted": docs_already_deleted,
        "docs_already_missing": docs_already_missing,
        "would_delete_docs": would_delete_docs,
        "blocked_reasons": blocked_reasons,
    }


__all__ = [
    "LEDGER_SCHEMA_VERSION",
    "LedgerWriteError",
    "ManifestSourceFile",
    "TARGET_MANIFEST_SCHEMA_VERSION",
    "TargetManifest",
    "TargetManifestEntry",
    "VerifiedManifestSource",
    "append_ledger_entry",
    "build_target_manifest_payload",
    "compute_file_sha256",
    "compute_target_manifest_sha256",
    "inspect_rollback_ledger_counts",
    "load_ledger_entries",
    "load_session_id_hashes",
    "load_target_manifest",
    "read_verified_manifest_source",
    "resolve_manifest_source_file",
    "run_classify_targets",
    "run_manifest_migration",
    "run_rollback_ledger",
    "run_validate_only",
    "select_manifest_entries",
]
