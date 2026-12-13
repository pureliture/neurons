"""Controlled backfill planning, pre-classification, and dry-run rollback verification.

Supports target-freeze manifests (``transcript_backfill_target_manifest.v1``),
write-free validation, read-only CouchDB pre-classification, ledger-tracked
resumption, numeric abort gates, read-only uncertain-intent diagnostics, and
single-snapshot dry-run rollback planning/verification. Live deletion is
intentionally disabled in PR1 (deferred to a dedicated maintenance PR/runbook).

PR1 provides no automatic resolution or unblocking for unresolved ledger states:
any session that ever records an unclosed/abandoned ``write_intent``,
``write_outcome_uncertain``, or ``partial_write_aborted`` remains permanently
blocked in that ledger across subsequent rows and requires explicit manual
recovery plus a fresh ledger.

Raw transcript bodies, raw session IDs, secrets, and host absolute paths must
never appear in ledger entries or public reports emitted by this module.

The per-ledger run journal under the fence root is append-only and fsynced. It
records run_started and run_completed; the ledger, fence, anchor, and journal
are retained after every run (success or failure). Reusing a ledger requires
``--resume-from-ledger`` and is rejected once run_completed is durable. There is
no automatic rotation: archive or remove retained artifacts manually for a new
batch. Exceeding 4 MiB or any malformed record fails closed.
"""

from __future__ import annotations

import contextvars
import errno
import fcntl
import hashlib
import inspect
import json
import math
import os
import pwd
import re
import stat
import sys
import tempfile
import time
from contextlib import nullcontext
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable, Iterable, Mapping, Sequence

from ..session_memory.transcript_model import canonicalize_provider
from .couchdb_http_store import COUCHDB_REV_RE, CouchDBError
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
_JOURNAL_MAX_BYTES = 4 * 1024 * 1024
_JOURNAL_STATES = frozenset({"run_started", "run_completed"})
_FENCE_SCHEMA_VERSION = "transcript_migration_fence.v2"
_FENCE_MAX_BYTES = 65_536
_FENCE_REQUIRED_KEYS = frozenset(
    {
        "schema_version",
        "run_id",
        "ledger_path_sha256",
        "canonical_ledger_path_hash",
        "ledger_dev",
        "ledger_ino",
        "parent_dev",
        "parent_ino",
        "anchor_dev",
        "anchor_ino",
        "created_at_utc",
        "pid",
    }
)
_PR1_SUPPORTED_FORMATS = frozenset({"jsonl", "json", "jsonl_zst"})
_PR1_SUPPORTED_COMPRESSIONS = frozenset({"none", "zstd"})
# Explicit allowlists for --resume-from-ledger: unknown statuses, readback/HTTP
# error variants, and historical unresolved write_intent / uncertain / partial
# states fail closed across the entire ledger (PR1 has no automatic resolution).
_RESUME_SKIP_STATUSES = frozenset({"imported_verified"})
_STICKY_UNRESOLVED_MIGRATION_STATUSES = frozenset(
    {
        ImportStatus.WRITE_OUTCOME_UNCERTAIN,
        ImportStatus.PARTIAL_WRITE_ABORTED,
    }
)
_EXPLICIT_CONFLICT_MIGRATION_STATUSES = frozenset(
    {
        "conflict",
        ImportStatus.SOURCE_STORE_CONFLICT,
    }
)
_RESUME_RETRYABLE_STATUSES_BY_MODE: dict[str, frozenset[str]] = {
    "migration": frozenset(
        {
            "precheck_blocked",
            "skipped_timeout_before_write",
            "skipped_max_docs_before_write",
        }
    ),
    "rollback": frozenset({"resolved_by_rollback"}),
}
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


class LedgerReplacedError(LedgerWriteError):
    """Raised when the active ledger path or parent directory was replaced on disk."""

    _abort_propagate = True


class _LedgerReplacedAfterWrite(LedgerReplacedError):
    """Raised after a successful PUT when the ledger was replaced; outcome is uncertain."""


class _DeadlineExceededError(RuntimeError):
    """Raised before/during write hooks when execution deadline has expired."""

    _deadline_exceeded = True


class _MaxDocsExceededError(RuntimeError):
    """Raised before a PUT when shared ``max_docs`` budget would be exceeded."""

    _budget_exceeded = True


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
class VerifiedLedgerSnapshot:
    """Immutable snapshot of a ledger file verified from one descriptor open."""

    raw_bytes: bytes
    sha256: str
    byte_size: int
    stat_dev: int
    stat_ino: int
    rows: tuple[dict[str, object], ...]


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
    if isinstance(root_aliases, Mapping):
        raw_aliases = list(root_aliases.keys())
    else:
        raw_aliases = list(root_aliases)
    if not raw_aliases or not all(isinstance(alias, str) and bool(alias.strip()) for alias in raw_aliases):
        raise ValueError("target_manifest_invalid: invalid_root_aliases")
    normalized_aliases = [alias.strip() for alias in raw_aliases]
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
            if (fmt == "jsonl_zst") != (comp == "zstd"):
                raise ValueError("target_manifest_invalid: format_compression_mismatch")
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


def _open_no_symlink_fd(
    target_path: Path,
    *,
    is_dir: bool,
    missing_error: str,
    symlink_error: str,
    start_fd: int | None = None,
) -> int:
    """Walk path components using kernel O_NOFOLLOW without is_symlink()/resolve()."""

    o_dir = getattr(os, "O_DIRECTORY", 0)
    o_nofollow = getattr(os, "O_NOFOLLOW", 0)
    o_emlink = getattr(errno, "EMLINK", -1)

    if start_fd is None:
        raw_parts = target_path.parts
        if target_path.is_absolute():
            anchor = "/"
            parts = raw_parts[1:]
            anchored_at_root = True
        else:
            anchor = "."
            parts = raw_parts
            anchored_at_root = False
        try:
            cur_fd = os.open(anchor, os.O_RDONLY | o_dir)
        except OSError as exc:
            raise ValueError(missing_error) from exc
        opened_fds = [cur_fd]
    else:
        if target_path.is_absolute():
            raise ValueError(missing_error)
        parts = target_path.parts
        cur_fd = start_fd
        anchored_at_root = False
        opened_fds = []

    def _close_opened() -> None:
        for fd in reversed(opened_fds):
            try:
                os.close(fd)
            except OSError:
                pass

    clean_parts: list[str] = []
    for part in parts:
        if part in ("", "."):
            continue
        if part == "..":
            _close_opened()
            raise ValueError(symlink_error)
        clean_parts.append(part)

    if not clean_parts:
        if is_dir:
            if start_fd is None:
                return cur_fd
            return os.dup(cur_fd)
        _close_opened()
        raise ValueError(missing_error)

    dir_parts = clean_parts if is_dir else clean_parts[:-1]
    try:
        for idx, part in enumerate(dir_parts):
            try:
                next_fd = os.open(part, os.O_RDONLY | o_nofollow | o_dir, dir_fd=cur_fd)
            except OSError as exc:
                is_sym = exc.errno in (errno.ELOOP, o_emlink)
                if not is_sym and exc.errno == errno.ENOTDIR:
                    try:
                        is_sym = stat.S_ISLNK(os.lstat(part, dir_fd=cur_fd).st_mode)
                    except OSError:
                        is_sym = False
                if (
                    is_sym
                    and idx == 0
                    and anchored_at_root
                    and sys.platform == "darwin"
                    and part in {"var", "tmp", "etc"}
                ):
                    try:
                        link_target = os.readlink(part, dir_fd=cur_fd)
                    except OSError as link_exc:
                        raise ValueError(symlink_error) from link_exc
                    if link_target != f"private/{part}":
                        raise ValueError(symlink_error) from exc
                    try:
                        priv_fd = os.open(
                            "private", os.O_RDONLY | o_nofollow | o_dir, dir_fd=cur_fd
                        )
                        opened_fds.append(priv_fd)
                        next_fd = os.open(
                            part, os.O_RDONLY | o_nofollow | o_dir, dir_fd=priv_fd
                        )
                    except OSError as inner_exc:
                        raise ValueError(symlink_error) from inner_exc
                elif is_sym:
                    raise ValueError(symlink_error) from exc
                else:
                    raise ValueError(missing_error) from exc
            opened_fds.append(next_fd)
            cur_fd = next_fd

        if is_dir:
            opened_fds.pop()  # Transfer ownership of leaf directory fd to caller.
            return cur_fd

        leaf = clean_parts[-1]
        try:
            return os.open(leaf, os.O_RDONLY | o_nofollow, dir_fd=cur_fd)
        except OSError as exc:
            if exc.errno in (errno.ELOOP, o_emlink):
                raise ValueError(symlink_error) from exc
            raise ValueError(missing_error) from exc
    finally:
        _close_opened()


def _open_verified_source_fd(root_path: Path, relative_path: str) -> int:
    """Open ``root_path`` and ``relative_path`` step-by-step with kernel O_NOFOLLOW."""

    rel = Path(relative_path)
    parts = rel.parts
    if rel.is_absolute() or not parts or any(part in ("", ".", "..") for part in parts):
        raise ValueError("manifest_source_unavailable")
    root_fd = _open_no_symlink_fd(
        root_path,
        is_dir=True,
        missing_error="manifest_source_root_missing",
        symlink_error="manifest_source_symlink_rejected",
    )
    try:
        return _open_no_symlink_fd(
            rel,
            is_dir=False,
            missing_error="manifest_source_unavailable",
            symlink_error="manifest_source_symlink_rejected",
            start_fd=root_fd,
        )
    finally:
        try:
            os.close(root_fd)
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
    return VerifiedManifestSource(
        canonical_path=candidate,
        raw_bytes=raw_bytes,
        stat_dev=st1.st_dev,
        stat_ino=st1.st_ino,
        byte_size=st1.st_size,
        raw_sha256=source_spec.raw_sha256,
        suffix=(
            ".jsonl.zst"
            if source_spec.format == "jsonl_zst"
            else (candidate.suffix.lower() or f".{source_spec.format}")
        ),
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
    if (path or inline_hashes) and not deduped:
        raise ValueError("session_list_empty")
    return tuple(deduped)


def _parse_ledger_bytes(raw_bytes: bytes) -> list[dict[str, object]]:
    try:
        lines = raw_bytes.decode("utf-8").splitlines()
    except UnicodeDecodeError as exc:
        raise ValueError("ledger_unreadable") from exc
    entries: list[dict[str, object]] = []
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


_ACTIVE_LEDGER_HANDLES: contextvars.ContextVar[tuple["ExclusiveLedgerHandle", ...]] = (
    contextvars.ContextVar("_active_ledger_handles", default=())
)


def _normalize_safe_ledger_path(path: Path | str) -> tuple[Path, Path, str]:
    raw_text = str(path or "")
    if not raw_text.strip():
        raise ValueError("ledger_unreadable")
    raw = Path(raw_text)
    if any(part == ".." for part in raw.parts):
        raise ValueError("ledger_symlink_rejected")
    abs_raw = raw if raw.is_absolute() else (Path.cwd() / raw)
    clean_parts = [part for part in abs_raw.parts if part not in ("", "/", ".")]
    if not clean_parts:
        raise ValueError("ledger_unreadable")
    abs_path = Path("/", *clean_parts)
    leaf_name = abs_path.name
    if not leaf_name or leaf_name in (".", ".."):
        raise ValueError("ledger_unreadable")
    return abs_path, abs_path.parent, leaf_name


def _resolve_safe_canonical_ledger_path(path: Path | str) -> Path:
    abs_path, parent_path, leaf_name = _normalize_safe_ledger_path(path)
    parent_fd = _open_no_symlink_fd(
        parent_path,
        is_dir=True,
        missing_error="ledger_unreadable",
        symlink_error="ledger_symlink_rejected",
    )
    try:
        try:
            st_leaf = os.lstat(leaf_name, dir_fd=parent_fd)
        except FileNotFoundError:
            pass
        except OSError as exc:
            raise ValueError("ledger_unreadable") from exc
        else:
            if stat.S_ISLNK(st_leaf.st_mode):
                raise ValueError("ledger_symlink_rejected")
    finally:
        try:
            os.close(parent_fd)
        except OSError:
            pass
    return _canonical_ledger_path(abs_path)


def _is_same_safe_ledger_path(
    resume_path: Path | str | None,
    ledger_out: Path | str | None,
) -> bool:
    if not resume_path or not ledger_out:
        return False
    canonical_resume = _resolve_safe_canonical_ledger_path(resume_path)
    try:
        canonical_out = _resolve_safe_canonical_ledger_path(ledger_out)
    except ValueError as exc:
        if str(exc).split(":", 1)[0].strip() == "ledger_unreadable":
            return False
        raise
    return canonical_resume == canonical_out


def _verify_existing_safe_ledger_file(path: Path | str) -> None:
    _, parent_path, leaf_name = _normalize_safe_ledger_path(path)
    parent_fd = _open_no_symlink_fd(
        parent_path,
        is_dir=True,
        missing_error="resume_snapshot_requires_existing_ledger",
        symlink_error="ledger_symlink_rejected",
    )
    try:
        try:
            st_leaf = os.lstat(leaf_name, dir_fd=parent_fd)
        except FileNotFoundError as exc:
            raise ValueError("resume_snapshot_requires_existing_ledger") from exc
        except OSError as exc:
            raise ValueError("ledger_unreadable") from exc
        if stat.S_ISLNK(st_leaf.st_mode):
            raise ValueError("ledger_symlink_rejected")
        if not stat.S_ISREG(st_leaf.st_mode):
            raise ValueError("ledger_unreadable")
    finally:
        try:
            os.close(parent_fd)
        except OSError:
            pass


def _ensure_and_open_parent_dir_fd(
    parent_path: Path,
) -> int:
    """Open or create parent directories step-by-step with kernel O_NOFOLLOW."""

    o_dir = getattr(os, "O_DIRECTORY", 0)
    o_nofollow = getattr(os, "O_NOFOLLOW", 0)
    o_emlink = getattr(errno, "EMLINK", errno.ELOOP)
    parts = [part for part in parent_path.parts if part not in ("", "/", ".")]
    try:
        cur_fd = os.open("/", os.O_RDONLY | o_dir)
    except OSError as exc:
        raise ValueError("ledger_unreadable") from exc
    opened_fds = [cur_fd]
    try:
        for idx, part in enumerate(parts):
            try:
                next_fd = os.open(part, os.O_RDONLY | o_nofollow | o_dir, dir_fd=cur_fd)
            except OSError as exc:
                is_sym = exc.errno in (errno.ELOOP, o_emlink)
                if not is_sym and exc.errno == errno.ENOTDIR:
                    try:
                        is_sym = stat.S_ISLNK(os.lstat(part, dir_fd=cur_fd).st_mode)
                    except OSError:
                        is_sym = False
                if (
                    is_sym
                    and idx == 0
                    and sys.platform == "darwin"
                    and part in {"var", "tmp", "etc"}
                ):
                    try:
                        link_target = os.readlink(part, dir_fd=cur_fd)
                    except OSError as link_exc:
                        raise ValueError("ledger_symlink_rejected") from link_exc
                    if link_target != f"private/{part}":
                        raise ValueError("ledger_symlink_rejected") from exc
                    try:
                        priv_fd = os.open(
                            "private", os.O_RDONLY | o_nofollow | o_dir, dir_fd=cur_fd
                        )
                        opened_fds.append(priv_fd)
                        next_fd = os.open(
                            part, os.O_RDONLY | o_nofollow | o_dir, dir_fd=priv_fd
                        )
                    except OSError as inner_exc:
                        raise ValueError("ledger_symlink_rejected") from inner_exc
                elif is_sym:
                    raise ValueError("ledger_symlink_rejected") from exc
                elif exc.errno == errno.ENOENT:
                    try:
                        os.mkdir(part, 0o700, dir_fd=cur_fd)
                    except FileExistsError:
                        pass
                    except OSError as mk_exc:
                        raise ValueError("ledger_unreadable") from mk_exc
                    try:
                        next_fd = os.open(
                            part, os.O_RDONLY | o_nofollow | o_dir, dir_fd=cur_fd
                        )
                    except OSError as reopen_exc:
                        if reopen_exc.errno in (errno.ELOOP, o_emlink):
                            raise ValueError("ledger_symlink_rejected") from reopen_exc
                        raise ValueError("ledger_unreadable") from reopen_exc
                else:
                    raise ValueError("ledger_unreadable") from exc
            opened_fds.append(next_fd)
            cur_fd = next_fd
        opened_fds.pop()
        return cur_fd
    finally:
        for fd in reversed(opened_fds):
            try:
                os.close(fd)
            except OSError:
                pass


class ExclusiveLedgerHandle:
    """Exclusive ``flock``-held ledger descriptor reused for pre-scan and all appends."""

    def __init__(
        self,
        *,
        path: Path,
        parent_path: Path,
        leaf_name: str,
        parent_fd: int,
        fd: int,
        parent_dev: int,
        parent_ino: int,
        stat_dev: int,
        stat_ino: int,
        created_new: bool,
        snapshot: VerifiedLedgerSnapshot,
        anchor_name: str,
        fence_fds: tuple[int, ...],
        fence_paths: tuple[Path, ...],
        fence_name: str,
        fence_fd: int,
        journal_name: str,
        run_id: str,
    ) -> None:
        self.path = path
        self.parent_path = parent_path
        self.leaf_name = leaf_name
        self.anchor_name = anchor_name
        self._anchor_present = True
        self._fence_fds = fence_fds
        self._fence_paths = fence_paths
        self.fence_name = fence_name
        self._fence_fd = fence_fd
        self.journal_name = journal_name
        self.run_id = run_id
        self._fence_present = True
        self._parent_fd = parent_fd
        self._fd = fd
        self.parent_dev = parent_dev
        self.parent_ino = parent_ino
        self.stat_dev = stat_dev
        self.stat_ino = stat_ino
        self.created_new = created_new
        self.snapshot = snapshot
        self.bytes_written = 0
        self._closed = False
        self._ctx_tokens: list[contextvars.Token[tuple[ExclusiveLedgerHandle, ...]]] = []

    def verify_path_identity(self) -> None:
        if self._closed or self._fd < 0 or self._parent_fd < 0:
            raise ValueError("ledger_out_replaced")
        try:
            st_fd = os.fstat(self._fd)
        except OSError as exc:
            raise ValueError("ledger_out_replaced") from exc
        if (st_fd.st_dev, st_fd.st_ino) != (self.stat_dev, self.stat_ino):
            raise ValueError("ledger_out_replaced")
        try:
            st_parent_leaf = os.lstat(self.leaf_name, dir_fd=self._parent_fd)
        except OSError as exc:
            raise ValueError("ledger_out_replaced") from exc
        if stat.S_ISLNK(st_parent_leaf.st_mode) or (
            st_parent_leaf.st_dev,
            st_parent_leaf.st_ino,
        ) != (self.stat_dev, self.stat_ino):
            raise ValueError("ledger_out_replaced")
        try:
            st_anchor = os.lstat(self.anchor_name, dir_fd=self._parent_fd)
        except OSError as exc:
            raise ValueError("ledger_out_replaced") from exc
        if stat.S_ISLNK(st_anchor.st_mode) or (
            st_anchor.st_dev,
            st_anchor.st_ino,
        ) != (self.stat_dev, self.stat_ino):
            raise ValueError("ledger_out_replaced")

        _validate_fence_chain(self._fence_paths, self._fence_fds)
        if self._fence_fd >= 0 and self._fence_fds:
            try:
                st_fence_fd = os.fstat(self._fence_fd)
                st_fence_path = os.lstat(self.fence_name, dir_fd=self._fence_fds[-1])
            except OSError as exc:
                raise ValueError("ledger_fence_file_replaced") from exc
            if stat.S_ISLNK(st_fence_path.st_mode) or (
                st_fence_path.st_dev,
                st_fence_path.st_ino,
            ) != (st_fence_fd.st_dev, st_fence_fd.st_ino):
                raise ValueError("ledger_fence_file_replaced")

        cur_parent_fd = _open_no_symlink_fd(
            self.parent_path,
            is_dir=True,
            missing_error="ledger_out_replaced",
            symlink_error="ledger_out_replaced",
        )
        try:
            st_cur_parent = os.fstat(cur_parent_fd)
            if (st_cur_parent.st_dev, st_cur_parent.st_ino) != (
                self.parent_dev,
                self.parent_ino,
            ):
                raise ValueError("ledger_out_replaced")
            if st_cur_parent.st_uid != os.geteuid() or (stat.S_IMODE(st_cur_parent.st_mode) & 0o077) != 0:
                raise ValueError("ledger_dir_insecure")
            st_cur_leaf = os.lstat(self.leaf_name, dir_fd=cur_parent_fd)
            if stat.S_ISLNK(st_cur_leaf.st_mode) or (
                st_cur_leaf.st_dev,
                st_cur_leaf.st_ino,
            ) != (self.stat_dev, self.stat_ino):
                raise ValueError("ledger_out_replaced")
        except OSError as exc:
            raise ValueError("ledger_out_replaced") from exc
        finally:
            try:
                os.close(cur_parent_fd)
            except OSError:
                pass

    def _write_record_bytes(self, record: Mapping[str, object]) -> None:
        line = json.dumps(
            dict(record),
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
        )
        data = (line + "\n").encode("utf-8")
        try:
            view = memoryview(data)
            written = 0
            while written < len(data):
                step = os.write(self._fd, view[written:])
                if step <= 0:
                    raise OSError("short write to ledger")
                written += step
            os.fsync(self._fd)
        except OSError as exc:
            raise LedgerWriteError("ledger_append_failed") from exc
        self.bytes_written += len(data)

    def append_entry(self, record: Mapping[str, object]) -> None:
        try:
            self.verify_path_identity()
        except ValueError as exc:
            code = str(exc).split(":", 1)[0].strip() or "ledger_out_replaced"
            raise LedgerReplacedError(code) from exc
        self._write_record_bytes(record)

    def append_entry_unverified(self, record: Mapping[str, object]) -> None:
        """Append to the originally opened file descriptor after path replacement."""

        if self._closed or self._fd < 0:
            raise LedgerWriteError("ledger_append_failed")
        self._write_record_bytes(record)

    def __enter__(self) -> "ExclusiveLedgerHandle":
        current = _ACTIVE_LEDGER_HANDLES.get()
        self._ctx_tokens.append(_ACTIVE_LEDGER_HANDLES.set((*current, self)))
        return self

    def __exit__(self, _exc_type, _exc, _tb) -> None:
        if self._ctx_tokens:
            _ACTIVE_LEDGER_HANDLES.reset(self._ctx_tokens.pop())
        self.close()

    def append_journal_state(self, state: str) -> None:
        """Append one durable run journal state; artifacts are never removed."""

        if not self._fence_fds:
            raise ValueError("ledger_journal_unavailable")
        if state != "run_completed":
            raise ValueError("ledger_journal_corrupt")
        journal_entries = _read_journal_state(self._fence_fds[-1], self.journal_name)
        journal_states = tuple(st for st, _ in journal_entries)
        if journal_states == ("run_started", "run_completed"):
            raise ValueError("ledger_already_completed")
        if journal_states != ("run_started",) or any(
            rid != self.run_id for _, rid in journal_entries
        ):
            raise ValueError("ledger_journal_corrupt")
        _append_journal_record(
            self._fence_fds[-1], self.journal_name, "run_completed", self.run_id
        )

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        fd = self._fd
        parent_fd = self._parent_fd
        fence_fds = self._fence_fds
        fence_fd = self._fence_fd
        self._fd = -1
        self._parent_fd = -1
        self._fence_fds = ()
        self._fence_fd = -1
        try:
            if fd >= 0:
                try:
                    fcntl.flock(fd, fcntl.LOCK_UN)
                except OSError:
                    pass
                try:
                    os.close(fd)
                except OSError:
                    pass
        finally:
            if parent_fd >= 0:
                try:
                    os.close(parent_fd)
                except OSError:
                    pass
            if fence_fds:
                _close_fence_fds(fence_fds)
            if fence_fd >= 0:
                try:
                    os.close(fence_fd)
                except OSError:
                    pass


def _backfill_fence_root() -> Path:
    try:
        home = pwd.getpwuid(os.geteuid()).pw_dir
    except (KeyError, OSError) as exc:
        raise ValueError("ledger_fence_dir_unavailable") from exc
    if not home:
        raise ValueError("ledger_fence_dir_unavailable")
    return Path(home) / ".local" / "state" / "neuron-backfill"


def _canonical_ledger_path(abs_path: Path) -> Path:
    return Path(os.path.realpath(str(abs_path.parent))) / abs_path.name


def _fence_path_overlaps_ledger(abs_path: Path, fence_root: Path) -> bool:
    ledger_parent = Path(os.path.realpath(str(abs_path.parent)))
    root = Path(os.path.realpath(str(fence_root)))
    return (
        ledger_parent == root
        or ledger_parent.is_relative_to(root)
        or root.is_relative_to(ledger_parent)
    )


def _validate_fence_dir_fd(fd: int) -> None:
    st = os.fstat(fd)
    if st.st_uid != os.geteuid() or (stat.S_IMODE(st.st_mode) & 0o077) != 0:
        raise ValueError("ledger_fence_dir_insecure")


def _open_fence_root_chain(fence_root: Path) -> tuple[tuple[int, ...], tuple[Path, ...]]:
    """Open ``<home>/.local/state/neuron-backfill`` with no symlinks, retaining fds."""

    home = fence_root.parents[2]
    try:
        relative = fence_root.relative_to(home)
    except ValueError as exc:
        raise ValueError("ledger_fence_dir_insecure") from exc
    if not relative.parts:
        raise ValueError("ledger_fence_dir_insecure")
    o_dir = getattr(os, "O_DIRECTORY", 0)
    o_nofollow = getattr(os, "O_NOFOLLOW", 0)
    fds: list[int] = []
    paths: list[Path] = []

    def _close_all() -> None:
        for opened in reversed(fds):
            try:
                os.close(opened)
            except OSError:
                pass
        fds.clear()

    try:
        try:
            home_fd = os.open(home, os.O_RDONLY | o_dir | o_nofollow)
        except OSError as exc:
            raise ValueError("ledger_fence_dir_insecure") from exc
        fds.append(home_fd)
        paths.append(home)
        _validate_fence_dir_fd(home_fd)
        current = home
        for part in relative.parts:
            current = current / part
            try:
                fd = os.open(part, os.O_RDONLY | o_dir | o_nofollow, dir_fd=fds[-1])
            except FileNotFoundError:
                try:
                    os.mkdir(part, mode=0o700, dir_fd=fds[-1])
                except FileExistsError:
                    pass
                except OSError as exc:
                    raise ValueError("ledger_fence_dir_unavailable") from exc
                try:
                    fd = os.open(part, os.O_RDONLY | o_dir | o_nofollow, dir_fd=fds[-1])
                except OSError as exc:
                    raise ValueError("ledger_fence_dir_insecure") from exc
            except OSError as exc:
                raise ValueError("ledger_fence_dir_insecure") from exc
            parent_fd_for_component = fds[-1]
            fds.append(fd)
            paths.append(current)
            _validate_fence_dir_fd(fd)
            try:
                os.fsync(parent_fd_for_component)
            except OSError as exc:
                raise ValueError("ledger_fence_dir_durability_failed") from exc
        _validate_fence_chain(tuple(paths), tuple(fds))
        return tuple(fds), tuple(paths)
    except Exception:
        _close_all()
        raise


def _validate_fence_chain(paths: Sequence[Path], fds: Sequence[int]) -> None:
    for path, fd in zip(paths, fds):
        try:
            st_path = os.lstat(path)
        except OSError as exc:
            raise ValueError("ledger_fence_dir_replaced") from exc
        st_fd = os.fstat(fd)
        if stat.S_ISLNK(st_path.st_mode) or (st_path.st_dev, st_path.st_ino) != (
            st_fd.st_dev,
            st_fd.st_ino,
        ):
            raise ValueError("ledger_fence_dir_replaced")


def _close_fence_fds(fds: Sequence[int]) -> None:
    for fd in reversed(fds):
        try:
            os.close(fd)
        except OSError:
            pass


def _fence_name_for_ledger(abs_path: Path) -> str:
    canonical = str(_canonical_ledger_path(abs_path))
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    return f"{digest}.fence"


def _journal_name_for_fence(fence_name: str) -> str:
    return f"{fence_name}.journal"


def _journal_record(state: str, run_id: str) -> dict[str, object]:
    return {
        "state": state,
        "run_id": run_id,
        "recorded_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "pid": os.getpid(),
    }


def _read_journal_state(root_fd: int, journal_name: str) -> tuple[tuple[str, str], ...]:
    """Parse the append-only run journal strictly and return the full sequence.

    The journal must stay under 4 MiB. There is no automatic rotation or
    repair; retained artifacts are archived manually by the operator. Any
    partial, blank, non-object, unknown-state, invalid transition,
    inconsistent run_id, or malformed record fails closed as
    ``ledger_journal_corrupt``.
    """
    try:
        fd = os.open(
            journal_name,
            os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0),
            dir_fd=root_fd,
        )
    except FileNotFoundError:
        return ()
    except OSError as exc:
        raise ValueError("ledger_journal_corrupt") from exc
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise ValueError("ledger_journal_corrupt")
        chunks: list[bytes] = []
        total = 0
        while True:
            chunk = os.read(fd, 65_536)
            if not chunk:
                break
            total += len(chunk)
            if total > _JOURNAL_MAX_BYTES:
                raise ValueError("ledger_journal_too_large")
            chunks.append(chunk)
    except OSError as exc:
        raise ValueError("ledger_journal_corrupt") from exc
    finally:
        try:
            os.close(fd)
        except OSError:
            pass
    try:
        text = b"".join(chunks).decode("utf-8")
    except UnicodeDecodeError as exc:
        raise ValueError("ledger_journal_corrupt") from exc
    if not text or not text.endswith("\n"):
        raise ValueError("ledger_journal_corrupt")
    entries: list[tuple[str, str]] = []
    for line in text.splitlines():
        if not line.strip():
            raise ValueError("ledger_journal_corrupt")
        try:
            record = json.loads(line)
        except json.JSONDecodeError as exc:
            raise ValueError("ledger_journal_corrupt") from exc
        if not isinstance(record, dict) or set(record.keys()) != {
            "state",
            "run_id",
            "recorded_at_utc",
            "pid",
        }:
            raise ValueError("ledger_journal_corrupt")
        state = record.get("state")
        if not isinstance(state, str) or state not in _JOURNAL_STATES:
            raise ValueError("ledger_journal_corrupt")
        run_id = record.get("run_id")
        if not isinstance(run_id, str) or not run_id:
            raise ValueError("ledger_journal_corrupt")
        if not isinstance(record.get("recorded_at_utc"), str) or not record.get(
            "recorded_at_utc"
        ):
            raise ValueError("ledger_journal_corrupt")
        pid = record.get("pid")
        if isinstance(pid, bool) or not isinstance(pid, int):
            raise ValueError("ledger_journal_corrupt")
        entries.append((str(state), run_id))
    if not entries:
        raise ValueError("ledger_journal_corrupt")
    states = tuple(st for st, _ in entries)
    run_ids = {rid for _, rid in entries}
    if len(run_ids) != 1:
        raise ValueError("ledger_journal_corrupt")
    if states not in (("run_started",), ("run_started", "run_completed")):
        raise ValueError("ledger_journal_corrupt")
    return tuple(entries)


def _append_journal_record(
    root_fd: int, journal_name: str, state: str, run_id: str
) -> None:
    flags = os.O_WRONLY | os.O_APPEND | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0)
    created = False
    try:
        try:
            fd = os.open(journal_name, flags | os.O_EXCL, 0o600, dir_fd=root_fd)
            created = True
        except FileExistsError:
            fd = os.open(journal_name, flags, 0o600, dir_fd=root_fd)
    except OSError as exc:
        raise ValueError("ledger_journal_open_failed") from exc
    try:
        data = (
            json.dumps(
                _journal_record(state, run_id),
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=True,
            )
            + "\n"
        ).encode("utf-8")
        view = memoryview(data)
        written = 0
        while written < len(data):
            step = os.write(fd, view[written:])
            if step <= 0:
                raise OSError("short write to journal")
            written += step
        os.fsync(fd)
    except OSError as exc:
        raise ValueError("ledger_journal_append_failed") from exc
    finally:
        try:
            os.close(fd)
        except OSError:
            pass
    if created:
        try:
            os.fsync(root_fd)
        except OSError as exc:
            raise ValueError("ledger_journal_dir_durability_failed") from exc


def _read_fence_metadata(fd: int) -> dict[str, object]:
    try:
        st = os.fstat(fd)
    except OSError as exc:
        raise ValueError("ledger_resume_identity_mismatch") from exc
    if not stat.S_ISREG(st.st_mode) or st.st_size <= 0 or st.st_size > _FENCE_MAX_BYTES:
        raise ValueError("ledger_resume_identity_mismatch")
    try:
        raw = os.pread(fd, _FENCE_MAX_BYTES + 1, 0)
    except OSError as exc:
        raise ValueError("ledger_resume_identity_mismatch") from exc
    if len(raw) != st.st_size or not raw or len(raw) > _FENCE_MAX_BYTES:
        raise ValueError("ledger_resume_identity_mismatch")
    try:
        metadata = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError("ledger_resume_identity_mismatch") from exc
    if not isinstance(metadata, dict):
        raise ValueError("ledger_resume_identity_mismatch")
    if frozenset(metadata.keys()) != _FENCE_REQUIRED_KEYS:
        raise ValueError("ledger_resume_identity_mismatch")
    if metadata["schema_version"] != _FENCE_SCHEMA_VERSION:
        raise ValueError("ledger_resume_identity_mismatch")
    run_id = metadata["run_id"]
    if (
        not isinstance(run_id, str)
        or not run_id
        or len(run_id) > 128
        or any(ch.isspace() for ch in run_id)
    ):
        raise ValueError("ledger_resume_identity_mismatch")
    path_sha = metadata["ledger_path_sha256"]
    if (
        not isinstance(path_sha, str)
        or len(path_sha) != 64
        or any(ch not in "0123456789abcdef" for ch in path_sha)
    ):
        raise ValueError("ledger_resume_identity_mismatch")
    canon_hash = metadata["canonical_ledger_path_hash"]
    if not isinstance(canon_hash, str) or canon_hash != f"sha256:{path_sha}":
        raise ValueError("ledger_resume_identity_mismatch")
    created_at = metadata["created_at_utc"]
    if not isinstance(created_at, str):
        raise ValueError("ledger_resume_identity_mismatch")
    try:
        datetime.strptime(created_at, "%Y-%m-%dT%H:%M:%SZ")
    except ValueError as exc:
        raise ValueError("ledger_resume_identity_mismatch") from exc
    pid = metadata["pid"]
    if isinstance(pid, bool) or not isinstance(pid, int) or pid <= 0:
        raise ValueError("ledger_resume_identity_mismatch")
    for field_name in (
        "ledger_dev",
        "ledger_ino",
        "parent_dev",
        "parent_ino",
        "anchor_dev",
        "anchor_ino",
    ):
        val = metadata[field_name]
        if isinstance(val, bool) or not isinstance(val, int) or val < 0:
            raise ValueError("ledger_resume_identity_mismatch")
    return metadata


def _retained_artifacts_for_ledger(ledger_out: Path | str) -> list[str]:
    artifacts: list[str] = []
    try:
        abs_path, parent_path, leaf_name = _normalize_safe_ledger_path(ledger_out)
    except (ValueError, OSError):
        return artifacts
    if os.path.lexists(abs_path):
        artifacts.append("ledger")
    fence_name = ""
    root: Path | None = None
    try:
        fence_name = _fence_name_for_ledger(abs_path)
        root = _backfill_fence_root()
        if os.path.lexists(root / fence_name):
            artifacts.append("fence")
    except (ValueError, OSError):
        pass
    if os.path.lexists(parent_path / f".{leaf_name}.anchor"):
        artifacts.append("anchor")
    if fence_name and root is not None:
        try:
            if os.path.lexists(root / f"{fence_name}.journal"):
                artifacts.append("journal")
        except (ValueError, OSError):
            pass
    return artifacts


def open_exclusive_ledger_handle(
    path: Path | str,
    *,
    expected_snapshot: VerifiedLedgerSnapshot | None = None,
    allow_existing: bool = False,
) -> ExclusiveLedgerHandle:
    """Open a new ledger, or resume an existing one when explicitly allowed.

    Live runs never reuse a ledger path unless ``allow_existing`` is set for
    ``--resume-from-ledger`` pointing at the same path.
    """

    abs_path, parent_path, leaf_name = _normalize_safe_ledger_path(path)
    fence_root = _backfill_fence_root()
    if _fence_path_overlaps_ledger(abs_path, fence_root):
        raise ValueError("ledger_fence_path_overlap")
    parent_fd = _ensure_and_open_parent_dir_fd(parent_path)
    o_nofollow = getattr(os, "O_NOFOLLOW", 0)
    o_emlink = getattr(errno, "EMLINK", errno.ELOOP)
    fd = -1
    created_new = False
    anchor_name = ""
    fence_fds: tuple[int, ...] = ()
    fence_paths: tuple[Path, ...] = ()
    fence_name = ""
    fence_fd = -1
    handle: ExclusiveLedgerHandle | None = None
    try:
        parent_st = os.fstat(parent_fd)
        if parent_st.st_uid != os.geteuid() or (stat.S_IMODE(parent_st.st_mode) & 0o077) != 0:
            raise ValueError("ledger_dir_insecure")
        try:
            st_leaf_path = os.lstat(leaf_name, dir_fd=parent_fd)
            ledger_exists = True
        except FileNotFoundError:
            ledger_exists = False
        except OSError as exc:
            raise ValueError("ledger_unreadable") from exc
        if ledger_exists and stat.S_ISLNK(st_leaf_path.st_mode):
            raise ValueError("ledger_symlink_rejected")
        if ledger_exists and not allow_existing:
            raise ValueError("ledger_already_exists")
        if allow_existing and not ledger_exists:
            raise ValueError("ledger_missing_for_resume")

        open_flags = os.O_RDWR | os.O_APPEND | o_nofollow
        if not allow_existing:
            open_flags |= os.O_CREAT | os.O_EXCL
        try:
            fd = os.open(leaf_name, open_flags, 0o600, dir_fd=parent_fd)
            created_new = not allow_existing
        except OSError as exc:
            if exc.errno in (errno.ELOOP, o_emlink):
                raise ValueError("ledger_symlink_rejected") from exc
            raise ValueError("ledger_unreadable") from exc

        st1 = os.fstat(fd)
        if not stat.S_ISREG(st1.st_mode):
            raise ValueError("ledger_unreadable")
        os.fchmod(fd, 0o600)

        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as lock_exc:
            if isinstance(lock_exc, BlockingIOError) or lock_exc.errno in (
                errno.EAGAIN,
                errno.EWOULDBLOCK,
                errno.EACCES,
            ):
                raise ValueError("ledger_out_locked") from lock_exc
            raise ValueError("ledger_unreadable") from lock_exc

        chunks: list[bytes] = []
        read_offset = 0
        while True:
            chunk = os.pread(fd, 65_536, read_offset)
            if not chunk:
                break
            chunks.append(chunk)
            read_offset += len(chunk)
        raw_bytes = b"".join(chunks)
        st2 = os.fstat(fd)
        if (st2.st_dev, st2.st_ino, st2.st_size) != (
            st1.st_dev,
            st1.st_ino,
            st1.st_size,
        ) or len(raw_bytes) != st1.st_size:
            raise ValueError("ledger_out_replaced")

        fence_name = _fence_name_for_ledger(abs_path)
        journal_name = _journal_name_for_fence(fence_name)
        anchor_name = f".{leaf_name}.anchor"
        fence_fds, fence_paths = _open_fence_root_chain(fence_root)
        fence_root_fd = fence_fds[-1]

        try:
            journal_entries = _read_journal_state(fence_root_fd, journal_name)
        except ValueError:
            _close_fence_fds(fence_fds)
            fence_fds = ()
            fence_paths = ()
            raise
        journal_states = tuple(st for st, _ in journal_entries)

        if allow_existing:
            if not journal_entries:
                _close_fence_fds(fence_fds)
                fence_fds = ()
                fence_paths = ()
                raise ValueError("ledger_retention_missing")
            if journal_states == ("run_started", "run_completed"):
                _close_fence_fds(fence_fds)
                fence_fds = ()
                fence_paths = ()
                raise ValueError("ledger_already_completed")
            if journal_states != ("run_started",):
                _close_fence_fds(fence_fds)
                fence_fds = ()
                fence_paths = ()
                raise ValueError("ledger_journal_corrupt")
            try:
                fence_fd = os.open(
                    fence_name,
                    os.O_RDWR | os.O_APPEND | getattr(os, "O_NOFOLLOW", 0),
                    dir_fd=fence_root_fd,
                )
            except FileNotFoundError as exc:
                _close_fence_fds(fence_fds)
                fence_fds = ()
                fence_paths = ()
                raise ValueError("ledger_fence_missing") from exc
            except OSError as exc:
                _close_fence_fds(fence_fds)
                fence_fds = ()
                fence_paths = ()
                raise ValueError("ledger_fence_replaced") from exc
            try:
                st_fence_fd = os.fstat(fence_fd)
                st_fence_path = os.lstat(fence_name, dir_fd=fence_root_fd)
            except OSError as exc:
                raise ValueError("ledger_fence_replaced") from exc
            if (
                not stat.S_ISREG(st_fence_fd.st_mode)
                or stat.S_ISLNK(st_fence_path.st_mode)
                or (st_fence_path.st_dev, st_fence_path.st_ino)
                != (st_fence_fd.st_dev, st_fence_fd.st_ino)
            ):
                raise ValueError("ledger_fence_replaced")
            try:
                st_anchor = os.lstat(anchor_name, dir_fd=parent_fd)
            except FileNotFoundError as exc:
                raise ValueError("ledger_anchor_missing") from exc
            except OSError as exc:
                raise ValueError("ledger_anchor_replaced") from exc
            if stat.S_ISLNK(st_anchor.st_mode) or not stat.S_ISREG(st_anchor.st_mode):
                raise ValueError("ledger_anchor_replaced")
            try:
                fence_meta = _read_fence_metadata(fence_fd)
            except ValueError as exc:
                raise ValueError("ledger_resume_identity_mismatch") from exc
            parent_now = os.fstat(parent_fd)
            canonical_hex = hashlib.sha256(
                str(_canonical_ledger_path(abs_path)).encode("utf-8")
            ).hexdigest()
            run_id = str(fence_meta["run_id"])
            if (
                fence_meta["ledger_path_sha256"] != canonical_hex
                or fence_meta["canonical_ledger_path_hash"] != f"sha256:{canonical_hex}"
                or fence_meta["ledger_dev"] != st1.st_dev
                or fence_meta["ledger_ino"] != st1.st_ino
                or fence_meta["parent_dev"] != parent_now.st_dev
                or fence_meta["parent_ino"] != parent_now.st_ino
                or fence_meta["anchor_dev"] != st_anchor.st_dev
                or fence_meta["anchor_ino"] != st_anchor.st_ino
                or (st_anchor.st_dev, st_anchor.st_ino) != (st1.st_dev, st1.st_ino)
                or any(rid != run_id for _, rid in journal_entries)
            ):
                raise ValueError("ledger_resume_identity_mismatch")
        else:
            if journal_entries:
                _close_fence_fds(fence_fds)
                fence_fds = ()
                fence_paths = ()
                raise ValueError("ledger_retention_exists")
            try:
                os.lstat(fence_name, dir_fd=fence_root_fd)
            except FileNotFoundError:
                pass
            except OSError as exc:
                _close_fence_fds(fence_fds)
                fence_fds = ()
                fence_paths = ()
                raise ValueError("ledger_fence_create_failed") from exc
            else:
                _close_fence_fds(fence_fds)
                fence_fds = ()
                fence_paths = ()
                raise ValueError("ledger_fence_exists")
            run_id = os.urandom(16).hex()
            try:
                os.link(
                    leaf_name,
                    anchor_name,
                    src_dir_fd=parent_fd,
                    dst_dir_fd=parent_fd,
                    follow_symlinks=False,
                )
            except OSError as exc:
                if exc.errno == errno.EEXIST:
                    raise ValueError("ledger_anchor_exists") from exc
                raise ValueError("ledger_unreadable") from exc
            try:
                st_anchor = os.lstat(anchor_name, dir_fd=parent_fd)
            except OSError as exc:
                raise ValueError("ledger_unreadable") from exc
            if stat.S_ISLNK(st_anchor.st_mode) or (
                st_anchor.st_dev,
                st_anchor.st_ino,
            ) != (st1.st_dev, st1.st_ino):
                raise ValueError("ledger_out_replaced")
            try:
                os.fsync(parent_fd)
            except OSError as exc:
                raise ValueError("ledger_anchor_durability_failed") from exc

            try:
                fence_fd = os.open(
                    fence_name,
                    os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0),
                    0o600,
                    dir_fd=fence_root_fd,
                )
            except OSError as exc:
                _close_fence_fds(fence_fds)
                fence_fds = ()
                fence_paths = ()
                if exc.errno == errno.EEXIST:
                    raise ValueError("ledger_fence_exists") from exc
                raise ValueError("ledger_fence_create_failed") from exc
            try:
                canonical_hex = hashlib.sha256(
                    str(_canonical_ledger_path(abs_path)).encode("utf-8")
                ).hexdigest()
                metadata = json.dumps(
                    {
                        "schema_version": _FENCE_SCHEMA_VERSION,
                        "run_id": run_id,
                        "ledger_path_sha256": canonical_hex,
                        "canonical_ledger_path_hash": f"sha256:{canonical_hex}",
                        "ledger_dev": st1.st_dev,
                        "ledger_ino": st1.st_ino,
                        "parent_dev": parent_st.st_dev,
                        "parent_ino": parent_st.st_ino,
                        "anchor_dev": st_anchor.st_dev,
                        "anchor_ino": st_anchor.st_ino,
                        "created_at_utc": datetime.now(timezone.utc).strftime(
                            "%Y-%m-%dT%H:%M:%SZ"
                        ),
                        "pid": os.getpid(),
                    },
                    sort_keys=True,
                    separators=(",", ":"),
                    ensure_ascii=True,
                ).encode("utf-8")
                view = memoryview(metadata)
                written = 0
                while written < len(metadata):
                    step = os.write(fence_fd, view[written:])
                    if step <= 0:
                        raise OSError("short write to fence")
                    written += step
                os.fsync(fence_fd)
            except OSError as exc:
                try:
                    os.close(fence_fd)
                except OSError:
                    pass
                fence_fd = -1
                raise ValueError("ledger_fence_create_failed") from exc
            _validate_fence_chain(fence_paths, fence_fds)
            try:
                os.fsync(fence_root_fd)
            except OSError as exc:
                raise ValueError("ledger_fence_durability_failed") from exc
            _append_journal_record(fence_root_fd, journal_name, "run_started", run_id)

        rows = _parse_ledger_bytes(raw_bytes)
        digest = "sha256:" + hashlib.sha256(raw_bytes).hexdigest()
        snapshot = VerifiedLedgerSnapshot(
            raw_bytes=raw_bytes,
            sha256=digest,
            byte_size=len(raw_bytes),
            stat_dev=st1.st_dev,
            stat_ino=st1.st_ino,
            rows=tuple(rows),
        )
        handle = ExclusiveLedgerHandle(
            path=abs_path,
            parent_path=parent_path,
            leaf_name=leaf_name,
            parent_fd=parent_fd,
            fd=fd,
            parent_dev=parent_st.st_dev,
            parent_ino=parent_st.st_ino,
            stat_dev=st1.st_dev,
            stat_ino=st1.st_ino,
            created_new=created_new,
            snapshot=snapshot,
            anchor_name=anchor_name,
            fence_fds=fence_fds,
            fence_paths=fence_paths,
            fence_name=fence_name,
            fence_fd=fence_fd,
            journal_name=journal_name,
            run_id=run_id,
        )
        handle.verify_path_identity()
        if expected_snapshot is not None:
            if (st1.st_dev, st1.st_ino) != (
                expected_snapshot.stat_dev,
                expected_snapshot.stat_ino,
            ) or snapshot.sha256 != expected_snapshot.sha256:
                raise ValueError("ledger_out_replaced")
        return handle
    except OSError as exc:
        if handle is not None:
            handle.close()
        else:
            if fence_fd >= 0:
                try:
                    os.close(fence_fd)
                except OSError:
                    pass
            if fence_fds:
                _close_fence_fds(fence_fds)
                fence_fds = ()
            if fd >= 0:
                try:
                    fcntl.flock(fd, fcntl.LOCK_UN)
                except OSError:
                    pass
                try:
                    os.close(fd)
                except OSError:
                    pass
            try:
                os.close(parent_fd)
            except OSError:
                pass
        raise ValueError("ledger_unreadable") from exc
    except Exception:
        if handle is not None:
            handle.close()
        else:
            if fence_fd >= 0:
                try:
                    os.close(fence_fd)
                except OSError:
                    pass
            if fence_fds:
                _close_fence_fds(fence_fds)
                fence_fds = ()
            if fd >= 0:
                try:
                    fcntl.flock(fd, fcntl.LOCK_UN)
                except OSError:
                    pass
                try:
                    os.close(fd)
                except OSError:
                    pass
            try:
                os.close(parent_fd)
            except OSError:
                pass
        raise


def read_verified_ledger_snapshot(path: Path | str) -> VerifiedLedgerSnapshot:
    """Open, verify, hash, and parse a ledger file once without reopening it."""

    active_handles = _ACTIVE_LEDGER_HANDLES.get()
    if active_handles:
        abs_target, _, _ = _normalize_safe_ledger_path(path)
        for handle in reversed(active_handles):
            if not handle._closed and handle.path == abs_target:
                handle.verify_path_identity()
                return handle.snapshot

    ledger_path = Path(path)
    fd = _open_no_symlink_fd(
        ledger_path,
        is_dir=False,
        missing_error="ledger_unreadable",
        symlink_error="ledger_symlink_rejected",
    )
    try:
        st1 = os.fstat(fd)
        if not stat.S_ISREG(st1.st_mode):
            raise ValueError("ledger_unreadable")
        chunks: list[bytes] = []
        while True:
            chunk = os.read(fd, 65_536)
            if not chunk:
                break
            chunks.append(chunk)
        raw_bytes = b"".join(chunks)
        st2 = os.fstat(fd)
        if (st2.st_dev, st2.st_ino, st2.st_size) != (st1.st_dev, st1.st_ino, st1.st_size) or len(
            raw_bytes
        ) != st1.st_size:
            raise ValueError("ledger_toctou_changed")
    except OSError as exc:
        raise ValueError("ledger_unreadable") from exc
    finally:
        try:
            os.close(fd)
        except OSError:
            pass

    rows = _parse_ledger_bytes(raw_bytes)
    digest = "sha256:" + hashlib.sha256(raw_bytes).hexdigest()
    return VerifiedLedgerSnapshot(
        raw_bytes=raw_bytes,
        sha256=digest,
        byte_size=len(raw_bytes),
        stat_dev=st1.st_dev,
        stat_ino=st1.st_ino,
        rows=tuple(rows),
    )


def read_optional_verified_ledger_snapshot(path: Path | str) -> VerifiedLedgerSnapshot | None:
    """Open and parse an existing ledger safely, returning ``None`` only on ENOENT.

    Symlinks, non-regular files, permission errors, and corrupt JSONL fail closed.
    """

    try:
        return read_verified_ledger_snapshot(path)
    except ValueError as exc:
        if (
            str(exc) == "ledger_unreadable"
            and isinstance(exc.__cause__, OSError)
            and exc.__cause__.errno == errno.ENOENT
        ):
            return None
        raise


def load_ledger_entries(source: Path | str | VerifiedLedgerSnapshot) -> list[dict]:
    """Read JSONL execution ledger entries from a path or pre-verified snapshot."""

    if isinstance(source, VerifiedLedgerSnapshot):
        return [dict(row) for row in source.rows]
    return [dict(row) for row in read_verified_ledger_snapshot(source).rows]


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
    locked = False
    try:
        os.fchmod(fd, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            locked = True
        except OSError as exc:
            if isinstance(exc, BlockingIOError) or exc.errno in (
                errno.EAGAIN,
                errno.EWOULDBLOCK,
                errno.EACCES,
            ):
                raise LedgerWriteError("ledger_out_locked") from exc
            raise
        line = json.dumps(
            dict(record),
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
        )
        with os.fdopen(fd, "a", encoding="utf-8") as handle:
            fd = -1
            try:
                handle.write(line + "\n")
                handle.flush()
                os.fsync(handle.fileno())
            finally:
                if locked:
                    try:
                        fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
                    except OSError:
                        pass
                    locked = False
    except LedgerWriteError:
        if fd >= 0:
            if locked:
                try:
                    fcntl.flock(fd, fcntl.LOCK_UN)
                except OSError:
                    pass
            try:
                os.close(fd)
            except OSError:
                pass
        raise
    except OSError as exc:
        if fd >= 0:
            if locked:
                try:
                    fcntl.flock(fd, fcntl.LOCK_UN)
                except OSError:
                    pass
            try:
                os.close(fd)
            except OSError:
                pass
        raise LedgerWriteError("ledger_append_failed") from exc
    except Exception:
        if fd >= 0:
            if locked:
                try:
                    fcntl.flock(fd, fcntl.LOCK_UN)
                except OSError:
                    pass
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


def _strict_get_many_status(store, doc_ids: Sequence[str]) -> dict[str, dict[str, object]]:
    """Call ``store.get_many_status`` and fail closed on omitted, extra, or malformed entries."""

    unique = list(dict.fromkeys(str(doc_id) for doc_id in doc_ids if str(doc_id)))
    if not unique:
        return {}
    status_reader = getattr(store, "get_many_status", None)
    if not callable(status_reader):
        raise CouchDBError("store does not provide strict get_many_status")
    status_map = status_reader(unique)
    if not isinstance(status_map, Mapping):
        raise CouchDBError("get_many_status returned non-mapping response")
    expected_keys = set(unique)
    if set(status_map.keys()) != expected_keys:
        raise CouchDBError("get_many_status returned incomplete or unexpected key set")
    validated: dict[str, dict[str, object]] = {}
    for doc_id in unique:
        info = status_map.get(doc_id)
        if not isinstance(info, Mapping):
            raise CouchDBError("get_many_status entry is not a mapping")
        doc_status = info.get("status")
        if doc_status not in {"present", "missing", "deleted"}:
            raise CouchDBError("get_many_status entry has invalid status")
        rev = info.get("rev", "")
        if doc_status in {"present", "deleted"} and (
            not isinstance(rev, str) or COUCHDB_REV_RE.fullmatch(rev) is None
        ):
            raise CouchDBError("get_many_status present/deleted entry has invalid CouchDB rev")
        if doc_status == "missing" and rev not in ("", None):
            raise CouchDBError("get_many_status missing entry has unexpected rev")
        validated[doc_id] = {"status": doc_status, "rev": rev if isinstance(rev, str) else ""}
    return validated


@dataclass
class _LedgerSessionState:
    """Cumulative per-session ledger state across all observed rows."""

    latest_row: dict[str, object] | None = None
    open_write_attempt: bool = False
    open_attempt_batch_id: str = ""
    open_attempt_seen_doc_ids: set[str] = field(default_factory=set)
    open_attempt_pending_doc_ids: set[str] = field(default_factory=set)
    open_attempt_saw_confirmed: bool = False
    open_attempt_saw_duplicate: bool = False
    tainted_unresolved: bool = False
    conflict_blocked: bool = False
    seen_rollback_unresolved: bool = False
    saw_uncertain_signal: bool = False


def _clear_open_write_attempt(state: _LedgerSessionState) -> None:
    state.open_write_attempt = False
    state.open_attempt_batch_id = ""
    state.open_attempt_seen_doc_ids.clear()
    state.open_attempt_pending_doc_ids.clear()
    state.open_attempt_saw_confirmed = False
    state.open_attempt_saw_duplicate = False


def _analyze_ledger_sessions(
    snapshot: VerifiedLedgerSnapshot,
    *,
    expected_manifest_sha256: str | None = None,
    expected_db_fingerprint: Mapping[str, str] | None = None,
    expected_batch_id: str | None = None,
    enforce_identity: bool = False,
) -> tuple[dict[str, _LedgerSessionState], list[str], list[str], set[str]]:
    """Scan an entire ledger snapshot cumulatively with sticky taint & explicit conflicts.

    Any session that ever records an unclosed/abandoned ``write_intent``,
    ``write_outcome_uncertain``, ``partial_write_aborted``, diagnostic
    ``resolve_uncertain`` row, or non-allowlisted migration status remains
    permanently tainted across all subsequent rows (including retryable
    statuses or even a later ``imported_verified``).

    Conversely, a ``write_confirmed_duplicate`` outcome followed by an explicit
    ``conflict`` summary (with zero documents written) closes the attempt
    deterministically as an explicit conflict without tainting the session as
    uncertain.
    """

    states: dict[str, _LedgerSessionState] = {}
    norm_expected_db = _normalized_db_fingerprint(expected_db_fingerprint)

    for row in snapshot.rows:
        if str(row.get("schema_version") or "") != LEDGER_SCHEMA_VERSION:
            raise ValueError(
                "resume_ledger_schema_mismatch" if enforce_identity else "ledger_schema_mismatch"
            )
        mode = str(row.get("mode") or "")
        status = str(row.get("status") or "")
        event = str(row.get("event") or "")
        doc_id = str(row.get("doc_id") or "")

        if mode in {"validate_only", "classify"}:
            continue
        if row.get("dry_run") is True:
            continue
        if mode not in {"migration", "rollback", "resolve_uncertain"}:
            raise ValueError(
                "resume_ledger_unknown_mode" if enforce_identity else "ledger_unknown_mode"
            )

        if enforce_identity:
            if mode == "migration":
                if (
                    expected_manifest_sha256 is not None
                    and str(row.get("manifest_sha256") or "") != expected_manifest_sha256
                ):
                    raise ValueError("resume_ledger_manifest_mismatch")
                row_batch_check = str(row.get("batch_id") or "")
                if not row_batch_check:
                    raise ValueError("resume_ledger_batch_id_missing")
                if expected_batch_id is not None and row_batch_check != expected_batch_id:
                    raise ValueError("resume_ledger_batch_id_mismatch")
                if norm_expected_db:
                    row_db = _normalized_db_fingerprint(row.get("db_fingerprint"))
                    if row_db != norm_expected_db:
                        raise ValueError("resume_ledger_db_mismatch")
            elif mode == "rollback":
                row_batch_check = str(row.get("batch_id") or "")
                if expected_batch_id is not None and row_batch_check != expected_batch_id:
                    raise ValueError("resume_ledger_batch_id_mismatch")
                row_db = _normalized_db_fingerprint(row.get("db_fingerprint"))
                if norm_expected_db and row_db and row_db != norm_expected_db:
                    raise ValueError("resume_ledger_db_mismatch")
            elif mode == "resolve_uncertain":
                row_manifest = str(row.get("manifest_sha256") or "")
                if (
                    expected_manifest_sha256 is not None
                    and row_manifest
                    and row_manifest != expected_manifest_sha256
                ):
                    raise ValueError("resume_ledger_manifest_mismatch")
                row_batch_check = str(row.get("batch_id") or "")
                if expected_batch_id is not None and row_batch_check != expected_batch_id:
                    raise ValueError("resume_ledger_batch_id_mismatch")
                row_db = _normalized_db_fingerprint(row.get("db_fingerprint"))
                if norm_expected_db and row_db != norm_expected_db:
                    raise ValueError("resume_ledger_db_mismatch")

        sid = str(row.get("session_id_hash") or "")
        missing_sid = False
        if not sid:
            sid = "<missing_session_id_hash>"
            missing_sid = True

        st = states.setdefault(sid, _LedgerSessionState())
        st.latest_row = row
        if missing_sid:
            st.tainted_unresolved = True
            _clear_open_write_attempt(st)
            continue

        row_batch_id = str(row.get("batch_id") or "")

        if mode == "migration":
            if status in _STICKY_UNRESOLVED_MIGRATION_STATUSES:
                st.tainted_unresolved = True
                if status == ImportStatus.WRITE_OUTCOME_UNCERTAIN:
                    st.saw_uncertain_signal = True
                _clear_open_write_attempt(st)
            elif status == "write_intent":
                st.saw_uncertain_signal = True
                if st.open_write_attempt:
                    valid_continuation = (
                        event == "write_intent"
                        and row_batch_id == st.open_attempt_batch_id
                        and bool(doc_id)
                        and doc_id not in st.open_attempt_seen_doc_ids
                    )
                    if not valid_continuation:
                        st.tainted_unresolved = True
                st.open_write_attempt = True
                if not st.open_attempt_batch_id:
                    st.open_attempt_batch_id = row_batch_id
                if doc_id:
                    st.open_attempt_seen_doc_ids.add(doc_id)
                    st.open_attempt_pending_doc_ids.add(doc_id)
            elif status == "write_confirmed":
                if st.open_write_attempt and row_batch_id != st.open_attempt_batch_id:
                    st.tainted_unresolved = True
                st.open_write_attempt = True
                st.open_attempt_saw_confirmed = True
                if not st.open_attempt_batch_id:
                    st.open_attempt_batch_id = row_batch_id
                if doc_id:
                    st.open_attempt_pending_doc_ids.discard(doc_id)
            elif status == "write_confirmed_duplicate":
                if st.open_write_attempt and row_batch_id != st.open_attempt_batch_id:
                    st.tainted_unresolved = True
                st.open_write_attempt = True
                st.open_attempt_saw_duplicate = True
                if not st.open_attempt_batch_id:
                    st.open_attempt_batch_id = row_batch_id
                if doc_id:
                    st.open_attempt_pending_doc_ids.discard(doc_id)
            elif status in _EXPLICIT_CONFLICT_MIGRATION_STATUSES:
                if st.seen_rollback_unresolved:
                    st.tainted_unresolved = True
                if st.open_write_attempt:
                    no_writes = not row.get("created_docs") and not row.get("updated_docs")
                    clean_pending = (not st.open_attempt_pending_doc_ids) or (
                        len(st.open_attempt_pending_doc_ids) == 1
                        and str(row.get("error_class") or "") == "existing_source_document_preserved"
                        and no_writes
                    )
                    clean_conflict_close = (
                        event == "session_summary"
                        and row_batch_id == st.open_attempt_batch_id
                        and not st.open_attempt_saw_confirmed
                        and clean_pending
                    )
                    if not clean_conflict_close:
                        st.tainted_unresolved = True
                    _clear_open_write_attempt(st)
                if not st.tainted_unresolved:
                    st.conflict_blocked = True
                    st.saw_uncertain_signal = False
            elif status in _RESUME_SKIP_STATUSES:
                if st.seen_rollback_unresolved or st.conflict_blocked:
                    st.tainted_unresolved = True
                if st.open_write_attempt:
                    clean_close = (
                        event == "session_summary"
                        and row_batch_id == st.open_attempt_batch_id
                        and st.open_attempt_saw_confirmed
                        and not st.open_attempt_pending_doc_ids
                    )
                    if not clean_close:
                        st.tainted_unresolved = True
                    _clear_open_write_attempt(st)
                if not st.tainted_unresolved:
                    st.saw_uncertain_signal = False
            elif status in _RESUME_RETRYABLE_STATUSES_BY_MODE["migration"]:
                if st.open_write_attempt:
                    st.tainted_unresolved = True
                    _clear_open_write_attempt(st)
            else:
                st.tainted_unresolved = True
                _clear_open_write_attempt(st)
        elif mode == "resolve_uncertain":
            st.tainted_unresolved = True
            st.saw_uncertain_signal = True
            _clear_open_write_attempt(st)
        elif mode == "rollback":
            if status == "resolved_by_rollback":
                if st.open_write_attempt:
                    st.tainted_unresolved = True
                    _clear_open_write_attempt(st)
                elif not st.tainted_unresolved:
                    st.seen_rollback_unresolved = False
                    st.conflict_blocked = False
                    st.saw_uncertain_signal = False
            else:
                st.seen_rollback_unresolved = True

    unresolved: list[str] = []
    conflict_ids: list[str] = []
    verified_ids: set[str] = set()
    for sid, st in states.items():
        latest = st.latest_row or {}
        lmode = str(latest.get("mode") or "")
        lstatus = str(latest.get("status") or "")
        latest_ok = (lmode == "migration" and lstatus in _RESUME_SKIP_STATUSES) or (
            lstatus in _RESUME_RETRYABLE_STATUSES_BY_MODE.get(lmode, ())
        )
        if st.tainted_unresolved or st.open_write_attempt or st.seen_rollback_unresolved:
            unresolved.append(sid)
        elif st.conflict_blocked:
            conflict_ids.append(sid)
        elif not latest_ok:
            unresolved.append(sid)
        elif (
            lmode == "migration"
            and lstatus in _RESUME_SKIP_STATUSES
            and (expected_batch_id is None or str(latest.get("batch_id") or "") == expected_batch_id)
        ):
            verified_ids.add(sid)

    return states, sorted(unresolved), sorted(conflict_ids), verified_ids


def validate_ledger_has_no_unresolved_sessions(snapshot: VerifiedLedgerSnapshot) -> None:
    """Fail closed if an existing ledger contains any unresolved, tainted, or conflict session.

    PR1 has no automatic resolution: live runs appending to an existing
    ``--ledger-out`` reject any historical ``write_intent`` (unclosed or
    superseded), ``write_outcome_uncertain``, ``partial_write_aborted``,
    explicit ``conflict``, or other non-allowlisted state before issuing writes.
    """

    _, unresolved, conflict_ids, _ = _analyze_ledger_sessions(snapshot, enforce_identity=False)
    if unresolved:
        raise ValueError("ledger_out_has_unresolved_sessions")
    if conflict_ids:
        raise ValueError("ledger_out_has_conflict_sessions")


def select_manifest_entries(
    manifest: TargetManifest,
    *,
    session_allowlist: Sequence[str] | None = None,
    offset: int | None = None,
    batch_size: int | None = None,
    resume_ledger_path: Path | str | None = None,
    resume_ledger_snapshot: VerifiedLedgerSnapshot | None = None,
    expected_db_fingerprint: Mapping[str, str] | None = None,
    expected_batch_id: str | None = None,
) -> tuple[list[TargetManifestEntry], dict[str, int]]:
    """Filter, slice, and apply cumulative mode-scoped resume to manifest entries.

    PR1 provides no automatic resolution: any session that ever recorded an
    unclosed/abandoned ``write_intent``, ``write_outcome_uncertain``, or
    ``partial_write_aborted`` remains permanently blocked in that ledger even
    if later retryable rows (or ``imported_verified``) were appended. Manual
    recovery plus a fresh ledger is required.
    """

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
    resume_source: VerifiedLedgerSnapshot | Path | str | None = (
        resume_ledger_snapshot
        if resume_ledger_snapshot is not None
        else (resume_ledger_path if resume_ledger_path else None)
    )
    if resume_source is not None:
        snapshot = (
            resume_source
            if isinstance(resume_source, VerifiedLedgerSnapshot)
            else read_verified_ledger_snapshot(resume_source)
        )
        _, unresolved, conflict_ids, verified_ids = _analyze_ledger_sessions(
            snapshot,
            expected_manifest_sha256=manifest.manifest_sha256,
            expected_db_fingerprint=expected_db_fingerprint,
            expected_batch_id=expected_batch_id,
            enforce_identity=True,
        )
        if unresolved:
            raise ValueError("resume_blocked_unresolved_partial_or_conflict")
        if conflict_ids:
            raise ValueError("resume_blocked_conflict")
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


def _verified_temp_path(
    tmp_root: Path,
    *,
    provider: str,
    canonical_path: Path,
    suffix: str,
) -> Path:
    """Return the temp file path inside ``tmp_root`` for verified-bytes planning.

    Antigravity derives its session identity from the path segment immediately
    preceding ``.system_generated``. Recreate that minimal shape inside
    ``tmp_root`` so parsing operates strictly on verified bytes without
    re-reading the original source path.
    """

    flat_path = tmp_root / f"verified{suffix}"
    if canonicalize_provider(provider) != "antigravity":
        return flat_path
    parts = list(canonical_path.parts)
    if ".system_generated" not in parts:
        return flat_path
    marker = parts.index(".system_generated")
    if marker <= 0:
        return flat_path
    session_segment = parts[marker - 1]
    if (
        not session_segment
        or session_segment in {".", "..", "/", "\\"}
        or "/" in session_segment
        or "\\" in session_segment
        or "\x00" in session_segment
        or Path(session_segment).is_absolute()
        or Path(session_segment).parts != (session_segment,)
    ):
        return flat_path
    candidate = (
        tmp_root
        / session_segment
        / ".system_generated"
        / "logs"
        / f"verified{suffix}"
    )
    if not candidate.resolve(strict=False).is_relative_to(tmp_root.resolve()):
        return flat_path
    return candidate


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
    except OSError as exc:
        return None, None, f"plan_os_error:{type(exc).__name__}"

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
                tmp_root = Path(tmp_dir)
                tmp_path = _verified_temp_path(
                    tmp_root,
                    provider=entry.provider,
                    canonical_path=verified.canonical_path,
                    suffix=verified.suffix,
                )
                if tmp_path.parent != tmp_root:
                    current_dir = tmp_root
                    for segment in tmp_path.parent.relative_to(tmp_root).parts:
                        current_dir = current_dir / segment
                        current_dir.mkdir(mode=0o700, exist_ok=True)
                        os.chmod(current_dir, 0o700)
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
    except (ValueError, OSError, UnicodeDecodeError) as exc:
        if isinstance(exc, UnicodeDecodeError):
            error_code = "source_decode_failed"
        elif isinstance(exc, OSError):
            error_code = f"plan_os_error:{type(exc).__name__}"
        else:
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
            except OSError as exc:
                error_class = f"plan_os_error:{type(exc).__name__}"

        if isinstance(planned, ImportResult) and planned.status == ImportStatus.LEAK_BLOCKED:
            leak_blocked += 1
            prov_stats["leak_blocked"] += 1

        if error_class or not isinstance(planned, PlannedHistoricalSource):
            errors += 1
            prov_stats["errors"] += 1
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

    status_map = _strict_get_many_status(
        store, [s_doc_id, m_doc_id, ptr_doc_id, proj_doc_id, *expected_chunk_ids]
    )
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
        _loc, planned, err = _plan_item_for_manifest_entry(
            entry, roots, locator_builder=build_locator
        )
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
        if max_writes_per_sec is None:
            self._interval = 0.0
        else:
            if isinstance(max_writes_per_sec, bool) or not isinstance(
                max_writes_per_sec, (int, float)
            ):
                raise ValueError("invalid_max_writes_per_sec")
            rate = float(max_writes_per_sec)
            if not math.isfinite(rate) or rate <= 0:
                raise ValueError("invalid_max_writes_per_sec")
            self._interval = 1.0 / rate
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
    max_sessions: int | None = None,
    abort_thresholds: Mapping[str, object] | None = None,
    timeout_seconds: float | None = None,
    session_allowlist: Sequence[str] | None = None,
    offset: int | None = None,
    batch_size: int | None = None,
    resume_from_ledger: Path | str | None = None,
    resume_ledger_snapshot: VerifiedLedgerSnapshot | None = None,
    expected_batch_id: str | None = None,
    ledger_out: Path | str | None = None,
    ledger_out_snapshot: VerifiedLedgerSnapshot | None = None,
    ledger_out_handle: ExclusiveLedgerHandle | None = None,
    locator_builder: Callable[..., SourceLocator] | None = None,
    sleep_fn: Callable[[float], None] = time.sleep,
    monotonic_fn: Callable[[], float] = time.monotonic,
) -> dict[str, object]:
    """Execute bounded manifest-driven migration with fail-fast and durable ledger.

    Live runs require a new ledger path (or an explicit --resume-from-ledger to the
    same path), acquire an exclusive flock, and retain ledger/fence/anchor/journal
    after every outcome. Success appends a durable run_completed record and reports
    retention_required=True; nothing is deleted automatically.
    """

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
            "cleanup_required": False,
            "retention_required": False,
            "retained_artifacts": [],
        }

    has_ledger_out = bool(ledger_out and str(ledger_out).strip())
    has_resume = bool(resume_from_ledger and str(resume_from_ledger).strip())
    effective_ledger_out: Path | str | None = (
        ledger_out if has_ledger_out else (resume_from_ledger if (not dry_run and has_resume) else None)
    )

    if not dry_run:
        if not strict_put_if_absent:
            return _early_error("manifest_live_requires_strict_put_if_absent")
        if not effective_ledger_out:
            return _early_error("ledger_out_required_for_live")
        if not str(batch_id or "").strip():
            return _early_error("batch_id_required")

    if max_docs is not None and (
        isinstance(max_docs, bool) or not isinstance(max_docs, int) or max_docs < 1
    ):
        return _early_error("invalid_max_docs")
    if max_sessions is not None and (
        isinstance(max_sessions, bool) or not isinstance(max_sessions, int) or max_sessions < 1
    ):
        return _early_error("invalid_max_sessions")
    if max_chunks_per_batch is not None and (
        isinstance(max_chunks_per_batch, bool)
        or not isinstance(max_chunks_per_batch, int)
        or max_chunks_per_batch < 0
    ):
        return _early_error("invalid_max_chunks_per_batch")

    try:
        rate_limiter = _WriteRateLimiter(
            max_writes_per_sec,
            sleep_fn=sleep_fn,
            monotonic_fn=monotonic_fn,
        )
    except ValueError:
        return _early_error("invalid_max_writes_per_sec")

    common_kwargs = dict(
        store=store,
        manifest=manifest,
        roots=roots,
        batch_id=batch_id,
        dry_run=dry_run,
        strict_put_if_absent=strict_put_if_absent,
        stop_on_error=stop_on_error,
        max_errors=max_errors,
        max_conflicts=max_conflicts,
        rate_limiter=rate_limiter,
        inter_session_delay_ms=inter_session_delay_ms,
        max_chunks_per_batch=max_chunks_per_batch,
        max_docs=max_docs,
        max_sessions=max_sessions,
        abort_thresholds=abort_thresholds,
        timeout_seconds=timeout_seconds,
        session_allowlist=session_allowlist,
        offset=offset,
        batch_size=batch_size,
        resume_from_ledger=resume_from_ledger,
        resume_ledger_snapshot=resume_ledger_snapshot,
        expected_batch_id=expected_batch_id,
        ledger_out=effective_ledger_out,
        ledger_out_snapshot=ledger_out_snapshot,
        locator_builder=locator_builder,
        sleep_fn=sleep_fn,
        monotonic_fn=monotonic_fn,
        early_error_fn=_early_error,
    )

    if not dry_run and effective_ledger_out:
        def _ledger_run_clean(result: Mapping[str, object]) -> bool:
            return (
                result.get("status") == "ok"
                and not result.get("stopped_reason")
                and not result.get("uncertain_writes")
            )

        def _retention_result(
            result: Mapping[str, object], *, started: bool
        ) -> dict[str, object]:
            final = dict(result)
            final["cleanup_required"] = False
            final["retention_required"] = started
            final["retained_artifacts"] = (
                ["ledger", "fence", "anchor", "journal"] if started else []
            )
            return final

        def _error_result(
            result: Mapping[str, object], error_class: str
        ) -> dict[str, object]:
            failed = dict(result)
            failed["status"] = "error"
            failed["error_class"] = error_class
            failed["stopped_reason"] = error_class
            return failed

        def _finalize(
            active_handle: ExclusiveLedgerHandle, result: Mapping[str, object]
        ) -> dict[str, object]:
            final = _retention_result(result, started=True)
            if _ledger_run_clean(result):
                try:
                    active_handle.append_journal_state("run_completed")
                except ValueError as exc:
                    return _error_result(
                        final,
                        str(exc).split(":", 1)[0].strip()
                        or "ledger_journal_append_failed",
                    )
            return final

        resume_same_path = False
        if has_resume:
            assert resume_from_ledger is not None
            if has_ledger_out:
                try:
                    resume_same_path = _is_same_safe_ledger_path(
                        resume_from_ledger, ledger_out
                    )
                except ValueError as exc:
                    err_code = str(exc).split(":", 1)[0].strip() or "ledger_unreadable"
                    early = _early_error(err_code)
                    retained = _retained_artifacts_for_ledger(effective_ledger_out)
                    if retained:
                        early["retention_required"] = True
                        early["retained_artifacts"] = retained
                    return early
                if not resume_same_path:
                    early = _early_error("resume_ledger_out_mismatch")
                    retained = _retained_artifacts_for_ledger(effective_ledger_out)
                    if retained:
                        early["retention_required"] = True
                        early["retained_artifacts"] = retained
                    return early
            else:
                try:
                    _resolve_safe_canonical_ledger_path(resume_from_ledger)
                except ValueError as exc:
                    err_code = str(exc).split(":", 1)[0].strip() or "ledger_unreadable"
                    early = _early_error(err_code)
                    retained = _retained_artifacts_for_ledger(effective_ledger_out)
                    if retained:
                        early["retention_required"] = True
                        early["retained_artifacts"] = retained
                    return early
                resume_same_path = True

        def _snapshots_match(
            provided: VerifiedLedgerSnapshot, expected: VerifiedLedgerSnapshot
        ) -> bool:
            return (
                isinstance(provided, VerifiedLedgerSnapshot)
                and provided.stat_dev == expected.stat_dev
                and provided.stat_ino == expected.stat_ino
                and provided.sha256 == expected.sha256
                and provided.byte_size == expected.byte_size
            )

        def _prepare_handle_kwargs(
            active_handle: ExclusiveLedgerHandle,
        ) -> tuple[dict[str, object] | None, dict[str, object] | None]:
            effective_kwargs = dict(common_kwargs)
            if resume_ledger_snapshot is not None:
                if not _snapshots_match(resume_ledger_snapshot, active_handle.snapshot):
                    early = _early_error("resume_snapshot_mismatch")
                    retained = _retained_artifacts_for_ledger(effective_ledger_out)
                    if retained:
                        early["retention_required"] = True
                        early["retained_artifacts"] = retained
                    return None, early
                effective_kwargs["resume_from_ledger"] = None
                effective_kwargs["resume_ledger_snapshot"] = active_handle.snapshot
            elif resume_same_path:
                effective_kwargs["resume_from_ledger"] = None
                effective_kwargs["resume_ledger_snapshot"] = active_handle.snapshot
            return effective_kwargs, None

        if ledger_out_handle is not None:
            try:
                ledger_out_handle.verify_path_identity()
            except ValueError as exc:
                err_code = str(exc).split(":", 1)[0].strip() or "ledger_out_replaced"
                early = _early_error(err_code)
                retained = _retained_artifacts_for_ledger(effective_ledger_out)
                if retained:
                    early["retention_required"] = True
                    early["retained_artifacts"] = retained
                return early
            effective_kwargs, early = _prepare_handle_kwargs(ledger_out_handle)
            if early is not None:
                return early
            assert effective_kwargs is not None
            result = _run_manifest_migration_body(
                **effective_kwargs,
                active_ledger_handle=ledger_out_handle,
            )
            return _finalize(ledger_out_handle, result)
        if resume_ledger_snapshot is not None:
            try:
                _verify_existing_safe_ledger_file(effective_ledger_out)
            except ValueError as exc:
                err_code = str(exc).split(":", 1)[0].strip() or "ledger_unreadable"
                early = _early_error(err_code)
                retained = _retained_artifacts_for_ledger(effective_ledger_out)
                if retained:
                    early["retention_required"] = True
                    early["retained_artifacts"] = retained
                return early
        try:
            owned_handle = open_exclusive_ledger_handle(
                effective_ledger_out,
                expected_snapshot=ledger_out_snapshot,
                allow_existing=(resume_same_path or resume_ledger_snapshot is not None),
            )
        except ValueError as exc:
            err_code = str(exc).split(":", 1)[0].strip() or "ledger_unreadable"
            early = _early_error(err_code)
            retained = _retained_artifacts_for_ledger(effective_ledger_out)
            if retained:
                early["retention_required"] = True
                early["retained_artifacts"] = retained
            return early
        with owned_handle:
            effective_kwargs, early = _prepare_handle_kwargs(owned_handle)
            if early is not None:
                return early
            assert effective_kwargs is not None
            result = _run_manifest_migration_body(
                **effective_kwargs,
                active_ledger_handle=owned_handle,
            )
            return _finalize(owned_handle, result)

    dry_result = _run_manifest_migration_body(
        **common_kwargs,
        active_ledger_handle=None,
    )
    dry_result["cleanup_required"] = False
    dry_result["retention_required"] = False
    dry_result["retained_artifacts"] = []
    return dry_result


def _run_manifest_migration_body(
    *,
    store,
    manifest: TargetManifest,
    roots: Mapping[str, Path],
    batch_id: str,
    dry_run: bool,
    strict_put_if_absent: bool,
    stop_on_error: bool,
    max_errors: int | None,
    max_conflicts: int | None,
    rate_limiter: _WriteRateLimiter,
    inter_session_delay_ms: int | None,
    max_chunks_per_batch: int | None,
    max_docs: int | None,
    max_sessions: int | None,
    abort_thresholds: Mapping[str, object] | None,
    timeout_seconds: float | None,
    session_allowlist: Sequence[str] | None,
    offset: int | None,
    batch_size: int | None,
    resume_from_ledger: Path | str | None,
    resume_ledger_snapshot: VerifiedLedgerSnapshot | None,
    expected_batch_id: str | None,
    ledger_out: Path | str | None,
    ledger_out_snapshot: VerifiedLedgerSnapshot | None,
    active_ledger_handle: ExclusiveLedgerHandle | None,
    locator_builder: Callable[..., SourceLocator] | None,
    sleep_fn: Callable[[float], None],
    monotonic_fn: Callable[[], float],
    early_error_fn: Callable[[str], dict[str, object]],
) -> dict[str, object]:
    _early_error = early_error_fn

    build_locator = locator_builder or _default_locator_builder
    db_fingerprint = _db_fingerprint_from_store(store)
    effective_expected_batch_id = (
        expected_batch_id
        if expected_batch_id is not None
        else (batch_id if (not dry_run and str(batch_id or "").strip()) else None)
    )
    effective_resume_snapshot = (
        resume_ledger_snapshot
        if resume_ledger_snapshot is not None
        else (read_verified_ledger_snapshot(resume_from_ledger) if resume_from_ledger else None)
    )
    selected, selection_meta = select_manifest_entries(
        manifest,
        session_allowlist=session_allowlist,
        offset=offset,
        batch_size=batch_size,
        resume_ledger_path=None,
        resume_ledger_snapshot=effective_resume_snapshot,
        expected_db_fingerprint=(db_fingerprint if (not dry_run and db_fingerprint) else None),
        expected_batch_id=effective_expected_batch_id,
    )
    if max_sessions is not None and len(selected) > int(max_sessions):
        return _early_error("max_sessions_exceeded")

    if not dry_run and ledger_out:
        try:
            if active_ledger_handle is not None:
                active_ledger_handle.verify_path_identity()
                existing_out_snapshot = active_ledger_handle.snapshot
            elif ledger_out_snapshot is not None:
                existing_out_snapshot = ledger_out_snapshot
            elif (
                effective_resume_snapshot is not None
                and resume_from_ledger
                and _normalize_safe_ledger_path(ledger_out)[0]
                == _normalize_safe_ledger_path(resume_from_ledger)[0]
            ):
                existing_out_snapshot = effective_resume_snapshot
            else:
                existing_out_snapshot = read_optional_verified_ledger_snapshot(ledger_out)
            if existing_out_snapshot is not None:
                validate_ledger_has_no_unresolved_sessions(existing_out_snapshot)
        except ValueError as exc:
            err_code = str(exc).split(":", 1)[0].strip() or "ledger_out_has_unresolved_sessions"
            return _early_error(err_code)

    def _append_row(record: Mapping[str, object]) -> None:
        if active_ledger_handle is not None:
            active_ledger_handle.append_entry(record)
        elif ledger_out:
            append_ledger_entry(ledger_out, record)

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
        if max_sessions is not None and index >= int(max_sessions):
            stopped_reason = "max_sessions_reached"
            break
        if effective_deadline is not None and monotonic_fn() >= effective_deadline:
            stopped_reason = "timeout_seconds_exceeded"
            break

        if index > 0 and inter_session_delay_ms and inter_session_delay_ms > 0:
            sleep_fn(float(inter_session_delay_ms) / 1000.0)
            if effective_deadline is not None and monotonic_fn() >= effective_deadline:
                stopped_reason = "timeout_seconds_exceeded"
                break

        session_start = monotonic_fn()
        allowed_pre = {"NEW"} if not dry_run else {"NEW", "UNCLASSIFIED"}
        if entry.pre_classification not in allowed_pre:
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
                status="precheck_blocked",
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
                    _append_row(row)
                except LedgerReplacedError:
                    if docs_written_total == 0:
                        return _early_error("ledger_out_replaced")
                    stopped_reason = "ledger_out_replaced"
                    break
                except LedgerWriteError as exc:
                    stopped_reason = "ledger_out_locked" if "ledger_out_locked" in str(exc) else "ledger_append_failed"
                    break
            session_results.append(row)
            if (
                effective_max_conflicts is not None
                and conflicts >= max(1, effective_max_conflicts)
            ):
                stopped_reason = "conflict_threshold_reached"
                break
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
                ImportStatus.LEAK_BLOCKED
                if isinstance(planned, ImportResult) and planned.status == ImportStatus.LEAK_BLOCKED
                else "error"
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
                failed_stage="plan",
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
                    _append_row(row)
                except LedgerReplacedError:
                    if docs_written_total == 0:
                        return _early_error("ledger_out_replaced")
                    stopped_reason = "ledger_out_replaced"
                    break
                except LedgerWriteError as exc:
                    stopped_reason = "ledger_out_locked" if "ledger_out_locked" in str(exc) else "ledger_append_failed"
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
        session_confirmed: list[tuple[str, str, str, str]] = []
        session_intent_emitted = False

        def _record_uncertain_after_replace(
            *,
            failed_stage: str,
            error_class: str,
            event: str,
            extra: Mapping[str, object] | None = None,
        ) -> None:
            if not (ledger_out and active_ledger_handle is not None):
                return
            row_kwargs: dict[str, object] = {
                "mode": "migration",
                "batch_id": batch_id,
                "entry_seq": entry.entry_seq,
                "provider": planned.provider,
                "session_id_hash": planned.session_id_hash,
                "source_locator_hash": planned.source_locator_hash,
                "pre_state": entry.pre_classification,
                "status": ImportStatus.WRITE_OUTCOME_UNCERTAIN,
                "failed_stage": failed_stage,
                "error_class": error_class,
                "expected_chunk_count": planned_chunks,
                "written_chunk_count": len(session_confirmed),
                "created_docs": tuple(
                    d_id for d_id, _, _, k in session_confirmed if k == "created"
                ),
                "updated_docs": tuple(
                    d_id for d_id, _, _, k in session_confirmed if k == "updated"
                ),
                "source_hash": planned.source_hash,
                "manifest_sha256": manifest.manifest_sha256,
                "db_fingerprint": db_fingerprint,
                "dry_run": dry_run,
                "strict_put_if_absent": strict_put_if_absent,
                "event": event,
            }
            if extra:
                row_kwargs.update(extra)
            active_ledger_handle.append_entry_unverified(_ledger_entry(**row_kwargs))

        def _before_put(doc_id: str, doc_type: str, _write_op: str) -> None:
            nonlocal session_intent_emitted
            if max_docs is not None and (docs_written_total + len(session_confirmed) + 1) > int(
                max_docs
            ):
                raise _MaxDocsExceededError("max_docs_reached")
            if effective_deadline is not None and monotonic_fn() >= effective_deadline:
                raise _DeadlineExceededError("timeout_seconds_exceeded")
            rate_limiter.acquire()
            if effective_deadline is not None and monotonic_fn() >= effective_deadline:
                raise _DeadlineExceededError("timeout_seconds_exceeded")
            if ledger_out:
                if not session_intent_emitted:
                    _append_row(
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
                    session_intent_emitted = True
                _append_row(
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
            if active_ledger_handle is not None:
                try:
                    active_ledger_handle.verify_path_identity()
                except ValueError as exc:
                    code = str(exc).split(":", 1)[0].strip() or "ledger_out_replaced"
                    raise LedgerReplacedError(code) from exc

        def _on_put_confirmed(doc_id: str, doc_type: str, rev: str, kind: str) -> None:
            if kind == "duplicate":
                if ledger_out:
                    dup_row = _ledger_entry(
                        mode="migration",
                        batch_id=batch_id,
                        entry_seq=entry.entry_seq,
                        provider=planned.provider,
                        session_id_hash=planned.session_id_hash,
                        source_locator_hash=planned.source_locator_hash,
                        pre_state=entry.pre_classification,
                        status="write_confirmed_duplicate",
                        expected_chunk_count=planned_chunks,
                        written_chunk_count=0,
                        created_docs=(),
                        updated_docs=(),
                        source_hash=planned.source_hash,
                        manifest_sha256=manifest.manifest_sha256,
                        db_fingerprint=db_fingerprint,
                        dry_run=dry_run,
                        strict_put_if_absent=strict_put_if_absent,
                        event="write_confirmed_duplicate",
                        doc_id=doc_id,
                        doc_type=doc_type,
                        rev=rev,
                        mutation_kind="duplicate",
                    )
                    try:
                        _append_row(dup_row)
                        if active_ledger_handle is not None:
                            active_ledger_handle.verify_path_identity()
                    except (LedgerReplacedError, ValueError) as exc:
                        replace_code = (
                            str(exc).split(":", 1)[0].strip() or "ledger_out_replaced"
                        )
                        if session_confirmed:
                            _record_uncertain_after_replace(
                                failed_stage="store",
                                error_class=replace_code,
                                event="write_replaced_after_write",
                                extra={
                                    "doc_id": doc_id,
                                    "doc_type": doc_type,
                                    "rev": rev,
                                    "mutation_kind": kind,
                                },
                            )
                            raise _LedgerReplacedAfterWrite(replace_code) from exc
                        raise LedgerReplacedError(replace_code) from exc
                return
            session_confirmed.append((doc_id, doc_type, rev, kind))
            if ledger_out:
                doc_entry = {"doc_id": doc_id, "doc_type": doc_type, "created_rev": rev, "mutation_kind": kind}
                confirmed_row = _ledger_entry(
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
                )
                try:
                    _append_row(confirmed_row)
                    if active_ledger_handle is not None:
                        active_ledger_handle.verify_path_identity()
                except (LedgerReplacedError, ValueError) as exc:
                    replace_code = str(exc).split(":", 1)[0].strip() or "ledger_out_replaced"
                    if active_ledger_handle is not None:
                        active_ledger_handle.append_entry_unverified(
                            _ledger_entry(
                                mode="migration",
                                batch_id=batch_id,
                                entry_seq=entry.entry_seq,
                                provider=planned.provider,
                                session_id_hash=planned.session_id_hash,
                                source_locator_hash=planned.source_locator_hash,
                                pre_state=entry.pre_classification,
                                status=ImportStatus.WRITE_OUTCOME_UNCERTAIN,
                                error_class=(
                                    "ledger_out_replaced_after_write"
                                    if replace_code == "ledger_out_replaced"
                                    else f"{replace_code}_after_write"
                                ),
                                expected_chunk_count=planned_chunks,
                                written_chunk_count=1
                                if doc_type == SourceDocType.CONVERSATION_CHUNK
                                else 0,
                                created_docs=[doc_entry] if kind == "created" else (),
                                updated_docs=[doc_entry] if kind != "created" else (),
                                attempted_doc_ids=[doc_id] if doc_id else (),
                                source_hash=planned.source_hash,
                                manifest_sha256=manifest.manifest_sha256,
                                db_fingerprint=db_fingerprint,
                                dry_run=dry_run,
                                strict_put_if_absent=strict_put_if_absent,
                                event="write_confirmed_after_ledger_replace",
                                doc_id=doc_id,
                                doc_type=doc_type,
                                rev=rev,
                                mutation_kind=kind,
                            )
                        )
                    raise _LedgerReplacedAfterWrite(
                        "ledger_out_replaced_after_write"
                    ) from exc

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
        except _LedgerReplacedAfterWrite:
            errors += 1
            uncertain_writes += 1
            docs_written_total += len(session_confirmed)
            stopped_reason = "write_outcome_uncertain"
            break
        except LedgerReplacedError as exc:
            replace_code = str(exc).split(":", 1)[0].strip() or "ledger_out_replaced"
            if session_confirmed:
                _record_uncertain_after_replace(
                    failed_stage="store",
                    error_class=replace_code,
                    event="write_replaced_after_partial_write",
                )
                errors += 1
                uncertain_writes += 1
                docs_written_total += len(session_confirmed)
                stopped_reason = "write_outcome_uncertain"
                break
            if docs_written_total == 0:
                return _early_error(replace_code)
            errors += 1
            stopped_reason = replace_code
            break
        except LedgerWriteError as exc:
            errors += 1
            docs_written_total += len(session_confirmed)
            stopped_reason = "ledger_out_locked" if "ledger_out_locked" in str(exc) else "ledger_append_failed"
            break
        except _MaxDocsExceededError:
            duration_ms = (monotonic_fn() - session_start) * 1000.0
            durations_ms.append(duration_ms)
            stopped_reason = "max_docs_reached"
            if session_intent_emitted:
                errors += 1
                partial_aborted += 1
            if ledger_out:
                try:
                    _append_row(
                        _ledger_entry(
                            mode="migration",
                            batch_id=batch_id,
                            entry_seq=entry.entry_seq,
                            provider=planned.provider,
                            session_id_hash=planned.session_id_hash,
                            source_locator_hash=planned.source_locator_hash,
                            pre_state=entry.pre_classification,
                            status=(
                                ImportStatus.PARTIAL_WRITE_ABORTED
                                if session_intent_emitted
                                else "skipped_max_docs_before_write"
                            ),
                            error_class="max_docs_reached",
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
                except LedgerReplacedError:
                    if docs_written_total == 0 and not session_confirmed:
                        return _early_error("ledger_out_replaced")
                    errors += 1
                    stopped_reason = "ledger_out_replaced"
                except LedgerWriteError as exc:
                    errors += 1
                    stopped_reason = (
                        "ledger_out_locked"
                        if "ledger_out_locked" in str(exc)
                        else "ledger_append_failed"
                    )
            break
        except _DeadlineExceededError:
            duration_ms = (monotonic_fn() - session_start) * 1000.0
            durations_ms.append(duration_ms)
            stopped_reason = "timeout_seconds_exceeded"
            if session_intent_emitted:
                errors += 1
                partial_aborted += 1
            if ledger_out:
                try:
                    _append_row(
                        _ledger_entry(
                            mode="migration",
                            batch_id=batch_id,
                            entry_seq=entry.entry_seq,
                            provider=planned.provider,
                            session_id_hash=planned.session_id_hash,
                            source_locator_hash=planned.source_locator_hash,
                            pre_state=entry.pre_classification,
                            status=(
                                ImportStatus.PARTIAL_WRITE_ABORTED
                                if session_intent_emitted
                                else "skipped_timeout_before_write"
                            ),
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
                except LedgerReplacedError:
                    if docs_written_total == 0 and not session_confirmed:
                        return _early_error("ledger_out_replaced")
                    errors += 1
                    stopped_reason = "ledger_out_replaced"
                except LedgerWriteError as exc:
                    errors += 1
                    stopped_reason = (
                        "ledger_out_locked"
                        if "ledger_out_locked" in str(exc)
                        else "ledger_append_failed"
                    )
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
                    _append_row(row)
                except LedgerReplacedError:
                    if docs_written_total == 0:
                        return _early_error("ledger_out_replaced")
                    stopped_reason = "ledger_out_replaced"
                    break
                except LedgerWriteError as exc:
                    stopped_reason = (
                        "ledger_out_locked"
                        if "ledger_out_locked" in str(exc)
                        else "ledger_append_failed"
                    )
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
            if callable(getattr(active_store, "get_many_status", None)):
                try:
                    readback = _strict_get_many_status(
                        active_store,
                        [doc_id for doc_id, _, _ in result.written_revisions],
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

        imported_session_ok = result.status == ImportStatus.IMPORTED and not readback_error
        if imported_session_ok:
            ledger_status = "dry_run_validated" if dry_run else "imported_verified"
            summary_error_class = ""
        else:
            errors += 1
            if not readback_error and result.status == ImportStatus.SOURCE_STORE_CONFLICT:
                ledger_status = "conflict"
                summary_error_class = (
                    "duplicate_race_detected"
                    if "duplicate_race_detected" in result.notes
                    else (result.notes[0] if result.notes else "source_store_conflict")
                )
            else:
                ledger_status = readback_error or result.status
                summary_error_class = readback_error or (
                    result.notes[0] if result.notes else ""
                )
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
            error_class=summary_error_class,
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
                _append_row(row)
            except LedgerReplacedError as exc:
                replace_code = str(exc).split(":", 1)[0].strip() or "ledger_out_replaced"
                if session_confirmed:
                    _record_uncertain_after_replace(
                        failed_stage="ledger_summary",
                        error_class=replace_code,
                        event="session_summary_after_ledger_replace",
                    )
                    if imported_session_ok:
                        errors += 1
                    uncertain_writes += 1
                    stopped_reason = "write_outcome_uncertain"
                    break
                if docs_written_total == 0:
                    return _early_error(replace_code)
                if imported_session_ok:
                    errors += 1
                stopped_reason = replace_code
                break
            except LedgerWriteError as exc:
                if imported_session_ok:
                    errors += 1
                stopped_reason = (
                    "ledger_out_locked"
                    if "ledger_out_locked" in str(exc)
                    else "ledger_append_failed"
                )
                break
        if imported_session_ok:
            chunks_written_total += planned_chunks
            imported += 1
            if result.project_ambiguous:
                ambiguous += 1
            if result.index_project_mismatch:
                mismatch += 1
        session_results.append(row)

        if leak_blocked >= 1:
            stopped_reason = "leak_blocked_threshold_reached"
            break
        if uncertain_writes >= 1:
            stopped_reason = "write_outcome_uncertain"
            break
        if partial_aborted >= 1:
            stopped_reason = (
                "max_docs_reached"
                if "max_docs_budget_exceeded_after_write" in result.notes
                else "partial_write_aborted"
            )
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
        "mutation_performed": (bool(docs_written_total) or uncertain_writes > 0) and not dry_run,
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


def _collect_rollback_ledger_state(
    ledger_source: Path | str | VerifiedLedgerSnapshot,
) -> dict[str, object]:
    rows = load_ledger_entries(ledger_source)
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
        if mode in {"validate_only", "classify", "resolve_uncertain"}:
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
        if status == "write_confirmed_duplicate":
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


def inspect_rollback_ledger_counts(
    ledger_source: Path | str | VerifiedLedgerSnapshot,
) -> dict[str, int]:
    """Return active session and document counts targeted by a rollback ledger."""

    state = _collect_rollback_ledger_state(ledger_source)
    docs_by_session: dict[str, dict[str, dict[str, str]]] = state["docs_by_session"]  # type: ignore[assignment]
    non_created_sessions: set[str] = state["non_created_sessions"]  # type: ignore[assignment]
    all_sids = set(docs_by_session) | non_created_sessions
    total_docs = sum(len(docs_by_session.get(sid) or {}) for sid in all_sids)
    return {
        "sessions": len(all_sids),
        "docs": total_docs,
    }


def run_resolve_uncertain(
    *,
    store,
    ledger_path: Path | str | None = None,
    ledger_snapshot: VerifiedLedgerSnapshot | None = None,
    batch_id: str = "",
    dry_run: bool = False,
) -> dict[str, object]:
    """Diagnostic-only, output-only DB inspection for ``write_intent``/uncertain rows.

    Never writes to CouchDB and never mutates the ledger. Even when
    ``get_many_status`` strictly observes all attempted document IDs as
    ``missing``, a delayed server PUT may still be in flight, so the report
    stays diagnostic-only and requires explicit manual recovery.
    """

    snapshot = (
        ledger_snapshot
        if ledger_snapshot is not None
        else read_verified_ledger_snapshot(ledger_path or "")
    )

    def _resolve_early_error(error_class: str) -> dict[str, object]:
        return {
            "schema_version": "transcript_migration_resolve_uncertain.v1",
            "status": "error",
            "error_class": error_class,
            "dry_run": dry_run,
            "diagnostic_only": True,
            "unblocks_resume": False,
            "mutation_performed": False,
            "ledger_mutated": False,
            "ledger_sha256": snapshot.sha256,
            "sessions_inspected": 0,
            "sessions_absent_observed": 0,
            "sessions_present_blocked": 0,
            "errors": 1,
        }

    latest_by_session: dict[str, dict[str, object]] = {}
    has_confirmed: dict[str, bool] = {}
    attempted_ids: dict[str, set[str]] = {}
    session_meta: dict[str, dict[str, object]] = {}
    for row in snapshot.rows:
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

        meta = session_meta.setdefault(
            sid,
            {
                "entry_seq": int(row.get("entry_seq") or 0),
                "provider": str(row.get("provider") or ""),
                "manifest_sha256": str(row.get("manifest_sha256") or ""),
                "batch_id": str(row.get("batch_id") or ""),
                "db_fingerprint": _normalized_db_fingerprint(row.get("db_fingerprint")),
            },
        )
        if row.get("provider"):
            meta["provider"] = str(row.get("provider"))
        if row.get("entry_seq"):
            meta["entry_seq"] = int(row.get("entry_seq") or 0)
        if row.get("manifest_sha256"):
            meta["manifest_sha256"] = str(row.get("manifest_sha256"))
        if row.get("batch_id"):
            meta["batch_id"] = str(row.get("batch_id"))
        row_fp = _normalized_db_fingerprint(row.get("db_fingerprint"))
        if any(row_fp.values()):
            meta["db_fingerprint"] = row_fp

        latest_by_session[sid] = row
        if mode == "rollback" and status == "resolved_by_rollback":
            has_confirmed.pop(sid, None)
            attempted_ids.pop(sid, None)
            continue
        if mode != "migration":
            continue

        ids = attempted_ids.setdefault(sid, set())
        if row.get("doc_id"):
            ids.add(str(row.get("doc_id")))
        for doc_id in row.get("attempted_doc_ids") or ():
            if doc_id:
                ids.add(str(doc_id))
        for doc_list_key in ("created_docs", "updated_docs"):
            for item in row.get(doc_list_key) or ():
                if isinstance(item, Mapping) and item.get("doc_id"):
                    ids.add(str(item.get("doc_id")))
        event = str(row.get("event") or "")
        if event == "write_confirmed" or row.get("created_docs") or row.get("updated_docs"):
            has_confirmed[sid] = True

    analysis_states, _, _, _ = _analyze_ledger_sessions(snapshot, enforce_identity=False)
    targets: list[str] = []
    for sid, row in latest_by_session.items():
        mode = str(row.get("mode") or "")
        status = str(row.get("status") or "")
        st = analysis_states.get(sid)
        cumulative_uncertain = bool(
            st is not None
            and st.saw_uncertain_signal
            and (st.tainted_unresolved or st.open_write_attempt)
        )
        if (
            cumulative_uncertain
            or (
                mode == "migration"
                and status in {"write_intent", ImportStatus.WRITE_OUTCOME_UNCERTAIN}
            )
            or (
                mode == "resolve_uncertain"
                and status
                in {
                    "uncertain_absent_observed",
                    "uncertain_present_blocked",
                    "blocked_uncertain_present",
                }
            )
        ):
            targets.append(sid)
    targets.sort()

    store_fp = _db_fingerprint_from_store(store)
    if not dry_run and any(store_fp.values()):
        for sid in targets:
            row_fp = session_meta.get(sid, {}).get("db_fingerprint")
            if isinstance(row_fp, Mapping) and any(row_fp.values()) and dict(row_fp) != store_fp:
                return _resolve_early_error("resolve_uncertain_db_mismatch")

    sessions_inspected = 0
    sessions_absent_observed = 0
    sessions_present_blocked = 0
    errors = 0
    stopped_reason = ""

    for sid in targets:
        sessions_inspected += 1
        doc_ids = sorted(attempted_ids.get(sid) or ())
        confirmed = bool(has_confirmed.get(sid))
        non_missing_ids: list[str] = []
        if not confirmed and doc_ids:
            try:
                status_map = _strict_get_many_status(store, doc_ids)
            except CouchDBError as exc:
                errors += 1
                sessions_present_blocked += 1
                stopped_reason = (
                    f"couchdb_http_{exc.status_code}" if exc.status_code else "couchdb_error"
                )
                break
            non_missing_ids = [
                did for did in doc_ids if status_map[did]["status"] != "missing"
            ]

        all_absent = (not confirmed) and bool(doc_ids) and not non_missing_ids
        if all_absent:
            sessions_absent_observed += 1
        else:
            sessions_present_blocked += 1

    return {
        "schema_version": "transcript_migration_resolve_uncertain.v1",
        "status": "ok" if sessions_present_blocked == 0 and errors == 0 and not stopped_reason else "error",
        "stopped_reason": stopped_reason,
        "dry_run": dry_run,
        "diagnostic_only": True,
        "unblocks_resume": False,
        "mutation_performed": False,
        "ledger_mutated": False,
        "ledger_sha256": snapshot.sha256,
        "sessions_inspected": sessions_inspected,
        "sessions_absent_observed": sessions_absent_observed,
        "sessions_present_blocked": sessions_present_blocked,
        "errors": errors,
    }


def run_rollback_ledger(
    *,
    store,
    ledger_path: Path | str | None = None,
    ledger_snapshot: VerifiedLedgerSnapshot | None = None,
    expected_ledger_sha256: str | None = None,
    dry_run: bool = False,
    store_mode: str = "caller_store",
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
    """Verify and plan a ledger rollback in dry-run mode (live deletion disabled in PR1)."""

    del (
        ledger_out,
        batch_id,
        concurrent_writer_control,
        timeout_seconds,
        abort_thresholds,
        stability_window_ms,
        sleep_fn,
        monotonic_fn,
    )
    missing_note = (
        "dry_run_uses_empty_in_memory_store_missing_does_not_reflect_live_db"
        if store_mode == "offline_empty_in_memory"
        else ""
    )

    def _rollback_early_error(
        error_class: str,
        *,
        blocked_reasons: dict[str, int] | None = None,
        ledger_sha256: str = "",
        ledger_byte_size: int = 0,
    ) -> dict[str, object]:
        return {
            "schema_version": "transcript_migration_rollback.v1",
            "status": "error",
            "error_class": error_class,
            "stopped_reason": error_class,
            "dry_run": dry_run,
            "store_mode": store_mode,
            "live_db_inspected": False,
            "missing_status_note": missing_note,
            "mutation_performed": False,
            "ledger_sha256": ledger_sha256,
            "ledger_byte_size": ledger_byte_size,
            "ledger_target_sessions": 0,
            "ledger_target_docs": 0,
            "sessions_inspected": 0,
            "sessions_rolled_back": 0,
            "sessions_already_rolled_back": 0,
            "sessions_blocked": 0,
            "sessions_partial_rollback": 0,
            "docs_deleted": 0,
            "docs_already_deleted": 0,
            "docs_already_missing": 0,
            "would_delete_docs": 0,
            "planned_doc_ids": [],
            "blocked_reasons": dict(blocked_reasons or {}),
        }

    # Fail closed immediately on non-dry-run calls: live rollback is deferred
    # to a separate maintenance PR/runbook once concurrent writers can be paused.
    if not dry_run:
        return _rollback_early_error("rollback_live_disabled_in_pr1")

    if max_writes_per_sec is not None:
        try:
            _WriteRateLimiter(max_writes_per_sec)
        except ValueError:
            return _rollback_early_error("invalid_max_writes_per_sec")

    snapshot = (
        ledger_snapshot
        if ledger_snapshot is not None
        else read_verified_ledger_snapshot(ledger_path or "")
    )
    if expected_ledger_sha256 is not None and snapshot.sha256 != expected_ledger_sha256:
        return _rollback_early_error(
            "rollback_ledger_sha256_mismatch",
            ledger_sha256=snapshot.sha256,
            ledger_byte_size=snapshot.byte_size,
        )

    state = _collect_rollback_ledger_state(snapshot)
    docs_by_session: dict[str, dict[str, dict[str, str]]] = state["docs_by_session"]  # type: ignore[assignment]
    non_created_sessions: set[str] = state["non_created_sessions"]  # type: ignore[assignment]
    prior_deleted_ids: set[str] = state["prior_deleted_ids"]  # type: ignore[assignment]

    target_sids = sorted(set(docs_by_session) | non_created_sessions)
    total_target_docs = sum(len(docs_by_session.get(sid) or {}) for sid in target_sids)
    if max_sessions is not None and len(target_sids) > int(max_sessions):
        return _rollback_early_error(
            "rollback_max_sessions_exceeded",
            ledger_sha256=snapshot.sha256,
            ledger_byte_size=snapshot.byte_size,
        )
    if max_docs is not None and total_target_docs > int(max_docs):
        return _rollback_early_error(
            "rollback_max_docs_exceeded",
            ledger_sha256=snapshot.sha256,
            ledger_byte_size=snapshot.byte_size,
        )

    sessions_inspected = 0
    sessions_blocked = 0
    docs_already_deleted = 0
    docs_already_missing = 0
    would_delete_docs = 0
    planned_doc_ids: list[str] = []
    blocked_reasons: dict[str, int] = {}

    for sid in target_sids:
        sessions_inspected += 1
        doc_map = docs_by_session.get(sid) or {}

        if sid in non_created_sessions:
            sessions_blocked += 1
            blocked_reasons["rollback_blocked_non_created_mutation"] = (
                blocked_reasons.get("rollback_blocked_non_created_mutation", 0) + 1
            )
            continue

        if _downstream_references_exist(store=store, session_id_hash=sid):
            sessions_blocked += 1
            blocked_reasons["rollback_blocked_downstream_ref"] = (
                blocked_reasons.get("rollback_blocked_downstream_ref", 0) + 1
            )
            continue

        ordered_docs = sorted(doc_map.values(), key=_rollback_sort_key)
        status_map = _strict_get_many_status(store, [d["doc_id"] for d in ordered_docs])
        rev_mismatch = False
        existing_to_delete: list[dict[str, str]] = []
        for doc_spec in ordered_docs:
            doc_id = doc_spec["doc_id"]
            info = status_map[doc_id]
            status = info["status"]
            if status == "missing":
                docs_already_missing += 1
                continue
            if status == "deleted":
                c_gen = _rev_generation(doc_spec["created_rev"])
                d_gen = _rev_generation(str(info["rev"]))
                if doc_id in prior_deleted_ids or (c_gen is not None and d_gen == c_gen + 1):
                    docs_already_deleted += 1
                    continue
                rev_mismatch = True
                break
            if status != "present" or str(info["rev"]) != doc_spec["created_rev"]:
                rev_mismatch = True
                break
            existing_to_delete.append(doc_spec)

        if rev_mismatch:
            sessions_blocked += 1
            blocked_reasons["rollback_blocked_rev_moved"] = (
                blocked_reasons.get("rollback_blocked_rev_moved", 0) + 1
            )
            continue

        would_delete_docs += len(existing_to_delete)
        planned_doc_ids.extend(doc_spec["doc_id"] for doc_spec in existing_to_delete)

    return {
        "schema_version": "transcript_migration_rollback.v1",
        "status": "ok" if sessions_blocked == 0 else "error",
        "stopped_reason": "",
        "dry_run": True,
        "store_mode": store_mode,
        "live_db_inspected": False,
        "missing_status_note": missing_note,
        "mutation_performed": False,
        "ledger_sha256": snapshot.sha256,
        "ledger_byte_size": snapshot.byte_size,
        "ledger_target_sessions": len(target_sids),
        "ledger_target_docs": total_target_docs,
        "sessions_inspected": sessions_inspected,
        "sessions_rolled_back": 0,
        "sessions_already_rolled_back": 0,
        "sessions_blocked": sessions_blocked,
        "sessions_partial_rollback": 0,
        "docs_deleted": 0,
        "docs_already_deleted": docs_already_deleted,
        "docs_already_missing": docs_already_missing,
        "would_delete_docs": would_delete_docs,
        "planned_doc_ids": planned_doc_ids,
        "blocked_reasons": blocked_reasons,
    }


__all__ = [
    "LEDGER_SCHEMA_VERSION",
    "LedgerWriteError",
    "ManifestSourceFile",
    "TARGET_MANIFEST_SCHEMA_VERSION",
    "TargetManifest",
    "TargetManifestEntry",
    "VerifiedLedgerSnapshot",
    "VerifiedManifestSource",
    "append_ledger_entry",
    "build_manifest_entries_from_paths",
    "build_target_manifest_payload",
    "compute_file_sha256",
    "compute_target_manifest_sha256",
    "inspect_rollback_ledger_counts",
    "load_ledger_entries",
    "load_session_id_hashes",
    "load_target_manifest",
    "read_verified_ledger_snapshot",
    "read_verified_manifest_source",
    "resolve_manifest_source_file",
    "run_classify_targets",
    "run_manifest_migration",
    "run_resolve_uncertain",
    "run_rollback_ledger",
    "run_validate_only",
    "select_manifest_entries",
]
