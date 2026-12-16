"""Private-spool-only CouchDB body -> PostgreSQL canonicalization path.

Some sessions in CouchDB ``transcript_source`` carry ``source_status="source_unproven"``
and ``source_locator_hash=""`` by design because the Mac private file path is
never sent server-side. The verified-source ``TranscriptIngestWorker`` path
requires a local ``runtime_handle`` and rejects those sessions as ``source_unproven``.

This module adds an independent canonicalization path that reads already-delivered
``conversation_chunk`` documents from CouchDB via the exact ``(session_id_hash,
doc_type)`` index (with ``allow_fallback=False`` and minimal field projection),
verifies ``content_hash == sha256(body)``, enforces redaction and leak checks,
routes >512 KiB bodies through the existing PG oversized split path while
enforcing a hard 5 MiB per-document ceiling, and writes idempotent rows into
PostgreSQL ``session_memory_chunks`` with explicit provenance
(``source_status="source_locator_private_spool_only"``, ``source_locator_hash=""``).
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
from collections import Counter
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from ..couchdb_source.couchdb_http_store import (
    CouchDBHttpSourceStore,
    CouchDBResponseTooLarge,
    basic_auth_header,
)
from ..couchdb_source.document_model import (
    SourceDocType,
    SourceRedactionLeak,
    active_source_revision_pointer_doc_id,
    assert_hash_like,
    assert_source_text_clean,
    session_doc_id,
    sha256_hash,
)
from ..couchdb_source.hermes_project_scope import (
    INCONSISTENT_HERMES_PROJECT_SCOPE,
    decide_hermes_project_scope,
)
from ..couchdb_source.source_store import CouchDBSourceStore, SourceStoreResponseTooLarge
from ..model_connectors import (
    DEFAULT_EMBEDDING_MODEL,
    LOCAL_EMBEDDING_MODEL,
    LOCAL_EMBEDDING_PROFILE_ID,
)
from ..rag_ingress.pg_embedding_chunks import InvalidProjectionText, assert_pg_text_safe
from ..rag_ingress.pg_embedding_privacy import assert_pg_embedding_egress_safe
from ..redaction import redact_public_ingress_text, redact_text_v2
from ..session_chunk_storage import (
    DEFAULT_MAX_BYTES as SESSION_CHUNK_STORAGE_MAX_BYTES,
    derived_chunk_id,
    split_oversized_utf8,
)
from .transcript_model import canonicalize_project, canonicalize_provider

PRIVATE_SPOOL_INGEST_SCHEMA_VERSION = "private_spool_couchdb_ingest.v1"
PRIVATE_SPOOL_SOURCE_STATUS = "source_locator_private_spool_only"
PRIVATE_SPOOL_SESSION_INDEX = "by_session_doc_type"

DEFAULT_MAX_BODY_BYTES = 5 * 1024 * 1024
DEFAULT_STORAGE_MAX_BYTES = SESSION_CHUNK_STORAGE_MAX_BYTES
# Hard cumulative ceiling on decoded chunk bodies retained for one session
# ingest (DcCDB). Loading aborts with REASON_SESSION_BODY_BUDGET_EXCEEDED
# before any PG write when a session exceeds it.
DEFAULT_MAX_SESSION_BODY_BYTES = 256 * 1024 * 1024
DEFAULT_SESSION_CHUNK_PAGE_SIZE = 16
_SESSION_META_MAX_PAGE_BYTES = 65_536
_CHUNK_META_MAX_PAGE_BYTES = 524_288
_PAGE_OVERHEAD_BYTES = 262_144
_DOC_OVERHEAD_BYTES = 65_536
# Worst-case JSON string escaping expansion (control chars serialize as
# \u00XX, 6 bytes per decoded byte); used for the bounded single-doc cap.
_JSON_ESCAPE_EXPANSION_FACTOR = 6
_SPLIT_LAYOUT_PROBE_BATCH = 64

ROLELESS_BODY_POLICY_EXCLUDE = "exclude"
ROLELESS_BODY_POLICY_INDEX = "index"
VALID_ROLELESS_BODY_POLICIES = frozenset(
    {ROLELESS_BODY_POLICY_EXCLUDE, ROLELESS_BODY_POLICY_INDEX}
)
VALID_OUTBOX_MODES = frozenset({"local", "default"})

_ROLE_LINE_RE = re.compile(r"(?m)^(?:user|assistant): ")
_ELIGIBLE_SESSION_STATUSES = frozenset({"source_unproven", PRIVATE_SPOOL_SOURCE_STATUS})
_EXCLUDED_SOURCE_STATUSES = frozenset(
    {"abandoned", "failed", "quarantined", "rejected", "retired", "revoked"}
)

SESSION_QUERY_FIELDS: tuple[str, ...] = (
    "_id",
    "doc_type",
    "session_id_hash",
    "provider",
    "project",
    "source_status",
    "source_locator_hash",
    "started_at",
    "ended_at",
    "observed_at_start",
    "observed_at_end",
    "source_snapshot_schema_version",
)
CHUNK_META_FIELDS: tuple[str, ...] = (
    "_id",
    "doc_type",
    "session_id_hash",
    "chunk_id",
    "provider",
    "project",
    "content_hash",
    "source_status",
    "source_locator_hash",
    "turn_start_index",
    "turn_end_index",
    "part_index",
    "part_count",
    "observed_at_start",
    "observed_at_end",
    "source_snapshot_schema_version",
)
CHUNK_QUERY_FIELDS: tuple[str, ...] = (*CHUNK_META_FIELDS, "body")

REASON_INVALID_SESSION_ID_HASH = "invalid_session_id_hash"
REASON_SESSION_NOT_FOUND = "session_not_found"
REASON_VERIFIED_LOCATOR_PRESENT = "verified_locator_present"
REASON_SESSION_SOURCE_STATUS_EXCLUDED = "session_source_status_excluded"
REASON_SESSION_NOT_PRIVATE_SPOOL_ONLY = "session_not_private_spool_only"
REASON_SESSION_SCOPE_INVALID = "session_scope_invalid"
REASON_INCONSISTENT_HERMES_PROJECT_SCOPE = INCONSISTENT_HERMES_PROJECT_SCOPE
REASON_NO_CONVERSATION_CHUNKS = "no_conversation_chunks"
REASON_CHUNK_DOCUMENT_INVALID = "chunk_document_invalid"
REASON_CHUNK_VERIFIED_LOCATOR_PRESENT = "chunk_verified_locator_present"
REASON_CHUNK_SOURCE_STATUS_EXCLUDED = "chunk_source_status_excluded"
REASON_BODY_EMPTY = "body_empty"
REASON_BODY_OVERSIZED_EXCEEDS_LIMIT = "body_oversized_exceeds_limit"
REASON_CONTENT_HASH_MISSING = "content_hash_missing"
REASON_CONTENT_HASH_MISMATCH = "content_hash_mismatch"
REASON_INVALID_TEXT_NUL = "invalid_text_nul"
REASON_REDACTION_LEAK_BLOCKED = "redaction_leak_blocked"
REASON_ROLE_LINES_MISSING = "role_lines_missing"
REASON_ROLE_LINES_MISSING_INDEXED = "role_lines_missing_indexed"
REASON_DUPLICATE_CONTENT_HASH = "duplicate_content_hash"
REASON_DUPLICATE_PROVENANCE_MISMATCH = "duplicate_provenance_mismatch"
REASON_PG_CHUNK_IDENTITY_CONFLICT = "pg_chunk_identity_conflict"
REASON_OVERSIZED_SPLIT_APPLIED = "oversized_split_applied"
REASON_OVERSIZED_HANDLER_ROUTED = "oversized_handler_routed"
REASON_OVERSIZED_HANDLER_FAILED = "oversized_handler_failed"
REASON_BOUNDED_READER_UNAVAILABLE = "bounded_reader_unavailable"
REASON_MULTIPLE_CHUNK_REJECTIONS = "multiple_chunk_rejections"
REASON_MULTIPLE_CHUNK_SKIPS = "multiple_chunk_skips"
REASON_SCHEMA_PROVENANCE_COLUMNS_MISSING = (
    "session_memory_chunks_provenance_columns_missing"
)
REASON_ACTIVE_SOURCE_REVISION_PRESENT = "active_source_revision_present"
REASON_SESSION_BODY_BUDGET_EXCEEDED = "session_body_budget_exceeded"


class _BoundedReaderUnavailableError(RuntimeError):
    """Raised when source_store lacks a bounded single-document reader."""


class _SessionBodyBudgetExceededError(RuntimeError):
    """Raised while loading when retained session bodies exceed the budget."""

    def __init__(self, body_bytes: int) -> None:
        super().__init__("session body budget exceeded")
        self.body_bytes = body_bytes


@dataclass(frozen=True)
class PrivateSpoolChunkOutcome:
    """Public-safe per-chunk outcome without any raw body text."""

    source_chunk_id: str
    status: str
    reason_code: str = ""
    stored_chunk_ids: tuple[str, ...] = ()
    content_hash: str = ""
    split_part_count: int = 0
    body_bytes: int = 0
    notes: tuple[str, ...] = ()
    existing_source_status: str = ""
    existing_source_locator_hash: str = ""


@dataclass(frozen=True)
class PrivateSpoolSessionIngestResult:
    """Outcome for one private-spool-only session canonicalization pass."""

    session_id_hash: str
    status: str
    reason_code: str = ""
    provider: str = ""
    project: str = ""
    source_status: str = PRIVATE_SPOOL_SOURCE_STATUS
    source_locator_hash: str = ""
    roleless_body_policy: str = ROLELESS_BODY_POLICY_EXCLUDE
    max_body_bytes: int = DEFAULT_MAX_BODY_BYTES
    storage_max_bytes: int = DEFAULT_STORAGE_MAX_BYTES
    max_session_body_bytes: int = DEFAULT_MAX_SESSION_BODY_BYTES
    dry_run: bool = False
    mutation_performed: bool = False
    chunks_examined: int = 0
    chunks_ingested: int = 0
    chunks_oversized_split: int = 0
    chunks_oversized_routed: int = 0
    chunks_duplicate: int = 0
    chunks_skipped: int = 0
    chunks_rejected: int = 0
    stored_chunk_ids: tuple[str, ...] = ()
    reason_counts: dict[str, int] = field(default_factory=dict)
    chunk_outcomes: tuple[PrivateSpoolChunkOutcome, ...] = ()

    def to_public_summary(self) -> dict[str, Any]:
        """Return a redacted aggregate summary free of raw hashes, paths, or bodies."""
        return {
            "schema_version": PRIVATE_SPOOL_INGEST_SCHEMA_VERSION,
            "status": self.status,
            "reason_code": self.reason_code,
            "provider": self.provider,
            "project_present": bool(self.project),
            "source_status": self.source_status,
            "source_locator_hash": self.source_locator_hash,
            "roleless_body_policy": self.roleless_body_policy,
            "max_body_bytes": self.max_body_bytes,
            "storage_max_bytes": self.storage_max_bytes,
            "max_session_body_bytes": self.max_session_body_bytes,
            "dry_run": self.dry_run,
            "mutation_performed": self.mutation_performed,
            "chunks_examined": self.chunks_examined,
            "chunks_ingested": self.chunks_ingested,
            "chunks_oversized_split": self.chunks_oversized_split,
            "chunks_oversized_routed": self.chunks_oversized_routed,
            "chunks_duplicate": self.chunks_duplicate,
            "chunks_skipped": self.chunks_skipped,
            "chunks_rejected": self.chunks_rejected,
            "reason_counts": dict(sorted(self.reason_counts.items())),
            "raw_paths_printed": False,
            "raw_bodies_printed": False,
            "raw_session_hashes_printed": False,
        }


@dataclass(frozen=True)
class _PreclassifiedChunk:
    doc_id: str
    source_chunk_id: str
    status: str
    reason_code: str
    project: str = ""
    content_hash: str = ""
    turn_start_index: int = 0
    part_index: int = 1
    body_bytes: int = 0
    oversized: bool = False


def has_dialogue_role_lines(body: str) -> bool:
    """Return True when ``body`` contains at least one ``^(user|assistant): `` line."""
    if not isinstance(body, str) or not body:
        return False
    return _ROLE_LINE_RE.search(body) is not None


def derive_private_spool_pg_chunk_id(
    *,
    project: str,
    provider: str,
    session_id_hash: str,
    content_hash: str,
) -> str:
    """Derive a deterministic 64-char PG chunk_id scoped to private-spool content."""
    identity = json.dumps(
        [
            "private_spool_couchdb.v1",
            str(project or ""),
            str(provider or ""),
            str(session_id_hash or ""),
            str(content_hash or ""),
        ],
        ensure_ascii=False,
        separators=(",", ":"),
    )
    return hashlib.sha256(identity.encode("utf-8")).hexdigest()


def _validate_positive_int(name: str, value: Any) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise ValueError(f"{name} must be a positive integer")
    return value


def _validate_use_index(use_index: str | Sequence[str]) -> str | list[str]:
    if isinstance(use_index, str):
        stripped = use_index.strip()
        if not stripped:
            raise ValueError("use_index must be a non-empty CouchDB index specification")
        return stripped
    if isinstance(use_index, Sequence) and not isinstance(use_index, (bytes, bytearray)):
        parts = [str(part).strip() for part in use_index if str(part).strip()]
        if len(parts) == len(use_index) and parts:
            return parts
    raise ValueError("use_index must be a non-empty CouchDB index specification")


def _project_fields(document: Mapping[str, Any], allowed: tuple[str, ...]) -> dict[str, Any]:
    return {key: document[key] for key in allowed if key in document}


def _safe_int(value: Any, default: int = 0) -> int:
    if isinstance(value, bool) or value is None:
        return default
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _chunk_sort_key(item: Mapping[str, Any] | _PreclassifiedChunk) -> tuple[int, int, str]:
    if isinstance(item, _PreclassifiedChunk):
        return (item.turn_start_index, item.part_index, item.doc_id)
    return (
        _safe_int(item.get("turn_start_index"), 0),
        _safe_int(item.get("part_index"), 1),
        str(item.get("_id") or ""),
    )


def _validate_body_redaction_and_clean(body: str) -> str | None:
    """Enforce fail-closed clean/egress/v2-redaction invariants and canonicalize.

    Returns the canonicalized public-safe body or ``None`` if any leak/safety
    gate fails.
    """
    try:
        assert_source_text_clean(body)
        assert_pg_embedding_egress_safe(body)
    except (SourceRedactionLeak, ValueError):
        return None
    if redact_text_v2(body) != body:
        return None
    canonical = redact_public_ingress_text(body)
    try:
        assert_source_text_clean(canonical)
        assert_pg_embedding_egress_safe(canonical)
    except (SourceRedactionLeak, ValueError):
        return None
    return canonical


def _row_matches_identity(
    row: Any,
    *,
    session_id_hash: str,
    project: str,
    provider: str,
    content_hash: str,
    content_markdown: str,
) -> bool:
    return (
        str(getattr(row, "session_id_hash", "") or ""),
        str(getattr(row, "project", "") or ""),
        str(getattr(row, "provider", "") or ""),
        str(getattr(row, "content_hash", "") or ""),
        str(getattr(row, "content_markdown", "") or ""),
    ) == (session_id_hash, project, provider, content_hash, content_markdown)


def _summarize_existing_provenance(rows: Sequence[Any]) -> tuple[str, str, bool]:
    if not rows:
        return "", "", False
    statuses = [str(getattr(row, "source_status", "") or "") for row in rows]
    locators = [str(getattr(row, "source_locator_hash", "") or "") for row in rows]
    mismatch = any(
        status != PRIVATE_SPOOL_SOURCE_STATUS or locator != ""
        for status, locator in zip(statuses, locators)
    )
    unique_statuses = sorted(set(statuses))
    existing_status = (
        unique_statuses[0] if len(unique_statuses) == 1 else ",".join(unique_statuses)
    )
    non_empty_locators = [locator for locator in locators if locator]
    existing_locator = non_empty_locators[0] if non_empty_locators else ""
    return existing_status, existing_locator, mismatch


def _with_duplicate_provenance_note(
    notes: tuple[str, ...], mismatch: bool
) -> tuple[str, ...]:
    if not mismatch or REASON_DUPLICATE_PROVENANCE_MISMATCH in notes:
        return notes
    return (*notes, REASON_DUPLICATE_PROVENANCE_MISMATCH)


def _load_existing_chunks(pg_store: Any, chunk_ids: Sequence[str]) -> dict[str, Any]:
    ids = [str(chunk_id) for chunk_id in chunk_ids if chunk_id]
    if not ids:
        return {}
    bulk = getattr(pg_store, "get_chunks_by_ids", None)
    if callable(bulk):
        return dict(bulk(ids))
    result: dict[str, Any] = {}
    for chunk_id in ids:
        row = pg_store.get_chunk(chunk_id)
        if row is not None:
            result[chunk_id] = row
    return result


def _bounded_doc_response_cap(max_body_bytes: int) -> int:
    """Worst-case bounded single-document response size in bytes.

    JSON string escaping expands control characters up to 6x (``\\u00XX``), so
    a decoded body at the ``max_body_bytes`` ceiling can serialize far beyond
    ``max_body_bytes + _DOC_OVERHEAD_BYTES``. The cap stays bounded while
    leaving room for that expansion plus fixed document overhead; the decoded
    UTF-8 body is still judged against ``max_body_bytes`` after loading.
    """
    return max_body_bytes * _JSON_ESCAPE_EXPANSION_FACTOR + _DOC_OVERHEAD_BYTES


def _combined_split_seen_provenance(
    existing_rows: Mapping[str, Any],
) -> tuple[str, str]:
    """Seen-cache provenance for a split write that reused existing parts.

    Reused parts contribute their real provenance; parts written by this
    path are private-spool. With no reused parts this is the plain
    private-spool pair, preserving the all-new mismatch-free behavior.
    """
    if not existing_rows:
        return PRIVATE_SPOOL_SOURCE_STATUS, ""
    existing_status, existing_locator, _mismatch = _summarize_existing_provenance(
        list(existing_rows.values())
    )
    return existing_status, existing_locator


@dataclass(frozen=True)
class _ExistingSplitLayout:
    chunk_ids: tuple[str, ...]
    rows: tuple[Any, ...]


@dataclass(frozen=True)
class _IncompleteSplitLayout:
    found_by_index: dict[int, Any]
    contiguous_prefix_len: int


def _probe_complete_split_layout(
    pg_store: Any,
    *,
    base_chunk_id: str,
    canonical_body: str,
    canonical_bytes: int,
    session_id_hash: str,
    project: str,
    provider: str,
) -> _ExistingSplitLayout | _IncompleteSplitLayout | str | None:
    """Detect a previously-written split layout for this body.

    Part ids are ``derived_chunk_id(base_chunk_id, i)`` regardless of the
    ``storage_max_bytes`` used when they were written, so layouts written
    at any split size can be probed without knowing that size.
    Returns the layout when contiguous parts reconstruct ``canonical_body``
    exactly, ``_IncompleteSplitLayout`` when some but not all parts exist
    (a contiguous proper prefix, or a non-contiguous gap),
    ``"conflict"`` when parts exist but carry mismatched identity or
    diverge from the canonical body, and ``None`` only when no derived
    part exists at all.
    """
    if canonical_bytes <= 4:
        return None
    found: dict[int, Any] = {}
    start = 0
    while start <= canonical_bytes:
        probe_ids = [
            derived_chunk_id(base_chunk_id, index)
            for index in range(start, start + _SPLIT_LAYOUT_PROBE_BATCH)
        ]
        rows = _load_existing_chunks(pg_store, probe_ids)
        if not rows:
            break
        index_by_id = {
            chunk_id: start + offset for offset, chunk_id in enumerate(probe_ids)
        }
        for chunk_id, row in rows.items():
            if chunk_id in index_by_id:
                found[index_by_id[chunk_id]] = row
        start += _SPLIT_LAYOUT_PROBE_BATCH
    if not found:
        return None
    indexes = sorted(found)
    ordered_rows = tuple(found[index] for index in indexes)
    for row in ordered_rows:
        piece = str(getattr(row, "content_markdown", "") or "")
        if (
            str(getattr(row, "session_id_hash", "") or ""),
            str(getattr(row, "project", "") or ""),
            str(getattr(row, "provider", "") or ""),
            str(getattr(row, "content_hash", "") or ""),
        ) != (session_id_hash, project, provider, sha256_hash(piece)):
            return "conflict"
    if indexes != list(range(len(indexes))):
        contiguous_prefix_len = 0
        while contiguous_prefix_len in found:
            contiguous_prefix_len += 1
        return _IncompleteSplitLayout(
            found_by_index=dict(found),
            contiguous_prefix_len=contiguous_prefix_len,
        )
    concatenated = "".join(
        str(getattr(row, "content_markdown", "") or "") for row in ordered_rows
    )
    if concatenated == canonical_body:
        return _ExistingSplitLayout(
            chunk_ids=tuple(
                derived_chunk_id(base_chunk_id, index) for index in indexes
            ),
            rows=ordered_rows,
        )
    if canonical_body.startswith(concatenated):
        return _IncompleteSplitLayout(
            found_by_index=dict(found),
            contiguous_prefix_len=len(indexes),
        )
    return "conflict"


def _parse_observed_at(raw_value: Any) -> Any:
    if not raw_value:
        return None
    from ..postgres_store.pgvector_store import _as_optional_datetime

    try:
        return _as_optional_datetime(str(raw_value))
    except ValueError:
        return None


def _build_session_chunk(
    *,
    chunk_id: str,
    session_id_hash: str,
    project: str,
    provider: str,
    chunk_index: int,
    content_markdown: str,
    content_hash: str,
    embedding_model: str,
    observed_at: Any,
) -> Any:
    from ..postgres_store.pgvector_store import SessionChunk

    return SessionChunk(
        chunk_id=chunk_id,
        session_id_hash=session_id_hash,
        project=project,
        provider=provider,
        chunk_index=chunk_index,
        content_markdown=content_markdown,
        content_hash=content_hash,
        embedding_model=embedding_model,
        embedding_state="pending",
        embedding_revision=1,
        observed_at=observed_at,
        source_status=PRIVATE_SPOOL_SOURCE_STATUS,
        source_locator_hash="",
    )


def _write_pg_chunk(
    pg_store: Any,
    chunk: Any,
    *,
    outbox_mode: str,
    insert_only: bool = True,
) -> str:
    if chunk.source_status != PRIVATE_SPOOL_SOURCE_STATUS or chunk.source_locator_hash != "":
        raise ValueError("private-spool chunk provenance invariant violated")
    if outbox_mode == "local":
        return pg_store.insert_chunk_with_local_outbox(
            chunk,
            profile_id=LOCAL_EMBEDDING_PROFILE_ID,
            insert_only=insert_only,
        )[0]
    return pg_store.insert_chunk(chunk, insert_only=insert_only)


def _select_canonical_session_doc(
    docs: Sequence[Mapping[str, Any]],
    session_id_hash: str,
) -> Mapping[str, Any] | None:
    expected_id = session_doc_id(session_id_hash)
    candidates = [
        doc
        for doc in docs
        if isinstance(doc, Mapping) and not doc.get("source_snapshot_schema_version")
    ]
    for doc in candidates:
        if str(doc.get("_id") or "") == expected_id:
            return doc
    return candidates[0] if candidates else None


def _fetch_bounded_chunk(
    source_store: CouchDBSourceStore,
    doc_id: str,
    *,
    max_response_bytes: int,
) -> dict[str, Any] | None:
    bounded_reader = getattr(source_store, "get_bounded", None)
    if not callable(bounded_reader):
        raise _BoundedReaderUnavailableError(
            "source_store does not implement bounded document reads (get_bounded)"
        )
    raw = bounded_reader(doc_id, max_response_bytes=max_response_bytes)
    return _project_fields(raw, CHUNK_QUERY_FIELDS) if isinstance(raw, Mapping) else None


def _head_document_size(source_store: Any, doc_id: str) -> int | None:
    """Best-effort HEAD size probe for the bounded-metadata fallback.

    Fail-open: stores without ``head_document_size``, raising probes, and
    non-int/negative results all yield ``None`` so the existing bounded GET
    decides. The returned ``Content-Length`` is the whole serialized
    document size, not the body size alone.
    """

    head = getattr(source_store, "head_document_size", None)
    if not callable(head):
        return None
    try:
        size = head(doc_id)
    except Exception:
        return None
    if isinstance(size, bool) or not isinstance(size, int) or size < 0:
        return None
    return size


class CouchDBPrivateSpoolIngestor:
    """Canonicalize private-spool-only sessions from CouchDB chunk bodies into PG."""

    def __init__(
        self,
        *,
        source_store: CouchDBSourceStore,
        pg_store: Any,
        use_index: str | list[str] = PRIVATE_SPOOL_SESSION_INDEX,
        max_body_bytes: int = DEFAULT_MAX_BODY_BYTES,
        storage_max_bytes: int = DEFAULT_STORAGE_MAX_BYTES,
        max_session_body_bytes: int = DEFAULT_MAX_SESSION_BODY_BYTES,
        roleless_body_policy: str = ROLELESS_BODY_POLICY_EXCLUDE,
        outbox_mode: str = "local",
        page_size: int = DEFAULT_SESSION_CHUNK_PAGE_SIZE,
        oversized_handler: Callable[[dict[str, Any]], bool] | None = None,
    ) -> None:
        if source_store is None:
            raise ValueError("source_store is required")
        if pg_store is None:
            raise ValueError("pg_store is required")
        self.source_store = source_store
        self.pg_store = pg_store
        self.use_index = _validate_use_index(use_index)
        self.max_body_bytes = min(
            _validate_positive_int("max_body_bytes", max_body_bytes),
            DEFAULT_MAX_BODY_BYTES,
        )
        self.storage_max_bytes = _validate_positive_int("storage_max_bytes", storage_max_bytes)
        if self.storage_max_bytes < 4:
            # split_oversized_utf8 raises ValueError below 4 bytes; fail at
            # construction (before any CouchDB query) instead of mid-ingest.
            raise ValueError("storage_max_bytes must be >= 4")
        if self.storage_max_bytes > SESSION_CHUNK_STORAGE_MAX_BYTES:
            raise ValueError(
                f"storage_max_bytes must be <= {SESSION_CHUNK_STORAGE_MAX_BYTES}"
            )
        self.max_session_body_bytes = _validate_positive_int(
            "max_session_body_bytes", max_session_body_bytes
        )
        if roleless_body_policy not in VALID_ROLELESS_BODY_POLICIES:
            raise ValueError(
                f"roleless_body_policy must be one of {sorted(VALID_ROLELESS_BODY_POLICIES)}"
            )
        if outbox_mode not in VALID_OUTBOX_MODES:
            raise ValueError(f"outbox_mode must be one of {sorted(VALID_OUTBOX_MODES)}")
        self.roleless_body_policy = roleless_body_policy
        self.outbox_mode = outbox_mode
        self.page_size = _validate_positive_int("page_size", page_size)
        self.oversized_handler = oversized_handler

    def ingest_session(
        self,
        session_id_hash: str,
        *,
        dry_run: bool = False,
    ) -> PrivateSpoolSessionIngestResult:
        """Read one private-spool-only session from CouchDB and write PG chunks idempotently."""
        try:
            assert_hash_like("session_id_hash", str(session_id_hash or ""))
        except ValueError:
            return self._early_result(
                session_id_hash=str(session_id_hash or ""),
                status="rejected",
                reason_code=REASON_INVALID_SESSION_ID_HASH,
                dry_run=dry_run,
            )

        session_docs = list(
            self.source_store.iter_by_session(
                session_id_hash=session_id_hash,
                doc_type=SourceDocType.TRANSCRIPT_SESSION,
                fields=list(SESSION_QUERY_FIELDS),
                page_size=4,
                max_page_bytes=_SESSION_META_MAX_PAGE_BYTES,
                use_index=self.use_index,
                allow_fallback=False,
            )
        )
        session_doc = _select_canonical_session_doc(session_docs, session_id_hash)
        if session_doc is None:
            return self._early_result(
                session_id_hash=session_id_hash,
                status="skipped",
                reason_code=REASON_SESSION_NOT_FOUND,
                dry_run=dry_run,
            )

        if str(session_doc.get("source_locator_hash") or "").strip():
            return self._early_result(
                session_id_hash=session_id_hash,
                status="skipped",
                reason_code=REASON_VERIFIED_LOCATOR_PRESENT,
                dry_run=dry_run,
            )

        raw_session_status = str(session_doc.get("source_status") or "").strip()
        if raw_session_status in _EXCLUDED_SOURCE_STATUSES:
            return self._early_result(
                session_id_hash=session_id_hash,
                status="skipped",
                reason_code=REASON_SESSION_SOURCE_STATUS_EXCLUDED,
                dry_run=dry_run,
            )
        if raw_session_status not in _ELIGIBLE_SESSION_STATUSES:
            return self._early_result(
                session_id_hash=session_id_hash,
                status="skipped",
                reason_code=REASON_SESSION_NOT_PRIVATE_SPOOL_ONLY,
                dry_run=dry_run,
            )

        provider = canonicalize_provider(str(session_doc.get("provider") or ""))
        project = canonicalize_project(str(session_doc.get("project") or ""))
        if not provider or not project:
            return self._early_result(
                session_id_hash=session_id_hash,
                status="rejected",
                reason_code=REASON_SESSION_SCOPE_INVALID,
                provider=provider,
                project=project,
                dry_run=dry_run,
            )

        pointer_getter = getattr(self.source_store, "get", None)
        if callable(pointer_getter):
            pointer = pointer_getter(
                active_source_revision_pointer_doc_id(session_id_hash)
            )
            if pointer is not None:
                return self._early_result(
                    session_id_hash=session_id_hash,
                    status="skipped",
                    reason_code=REASON_ACTIVE_SOURCE_REVISION_PRESENT,
                    provider=provider,
                    project=project,
                    dry_run=dry_run,
                )

        try:
            items = self._load_session_chunk_items(session_id_hash)
        except _SessionBodyBudgetExceededError:
            return self._early_result(
                session_id_hash=session_id_hash,
                status="skipped",
                reason_code=REASON_SESSION_BODY_BUDGET_EXCEEDED,
                provider=provider,
                project=project,
                dry_run=dry_run,
            )
        if not items:
            return self._early_result(
                session_id_hash=session_id_hash,
                status="skipped",
                reason_code=REASON_NO_CONVERSATION_CHUNKS,
                provider=provider,
                project=project,
                dry_run=dry_run,
            )

        effective_project, scope_error = self._resolve_session_project_scope(
            session_doc=session_doc,
            items=items,
            provider=provider,
            project=project,
        )
        if scope_error:
            return self._early_result(
                session_id_hash=session_id_hash,
                status="rejected",
                reason_code=scope_error,
                provider=provider,
                project=project,
                dry_run=dry_run,
            )

        sorted_items = sorted(items, key=_chunk_sort_key)
        session_observed_raw = (
            session_doc.get("observed_at_start")
            or session_doc.get("started_at")
            or session_doc.get("observed_at_end")
            or session_doc.get("ended_at")
        )
        seen_content_hashes: dict[str, tuple[str, str]] = {}
        outcomes: list[PrivateSpoolChunkOutcome] = []
        stored_chunk_ids: list[str] = []
        reason_counts: Counter[str] = Counter()
        mutation_performed = False

        for chunk_index, item in enumerate(sorted_items):
            outcome, mutated = self._process_chunk_item(
                item=item,
                session_id_hash=session_id_hash,
                provider=provider,
                project=effective_project,
                session_observed_raw=session_observed_raw,
                chunk_index=chunk_index,
                seen_content_hashes=seen_content_hashes,
                dry_run=dry_run,
            )
            outcomes.append(outcome)
            if mutated:
                mutation_performed = True
            stored_chunk_ids.extend(outcome.stored_chunk_ids)
            if outcome.reason_code:
                reason_counts[outcome.reason_code] += 1
            for note in outcome.notes:
                reason_counts[note] += 1

        return self._aggregate_result(
            session_id_hash=session_id_hash,
            provider=provider,
            project=effective_project,
            dry_run=dry_run,
            mutation_performed=mutation_performed,
            outcomes=tuple(outcomes),
            stored_chunk_ids=tuple(stored_chunk_ids),
            reason_counts=dict(reason_counts),
        )

    def _early_result(
        self,
        *,
        session_id_hash: str,
        status: str,
        reason_code: str,
        provider: str = "",
        project: str = "",
        dry_run: bool = False,
    ) -> PrivateSpoolSessionIngestResult:
        return PrivateSpoolSessionIngestResult(
            session_id_hash=session_id_hash,
            status=status,
            reason_code=reason_code,
            provider=provider,
            project=project,
            roleless_body_policy=self.roleless_body_policy,
            max_body_bytes=self.max_body_bytes,
            storage_max_bytes=self.storage_max_bytes,
            max_session_body_bytes=self.max_session_body_bytes,
            dry_run=dry_run,
            mutation_performed=False,
            reason_counts={reason_code: 1} if reason_code else {},
        )

    def _load_session_chunk_items(
        self,
        session_id_hash: str,
    ) -> list[dict[str, Any] | _PreclassifiedChunk]:
        try:
            rows = self.source_store.iter_by_session(
                session_id_hash=session_id_hash,
                doc_type=SourceDocType.CONVERSATION_CHUNK,
                fields=list(CHUNK_QUERY_FIELDS),
                page_size=self.page_size,
                max_page_bytes=self.max_body_bytes + _PAGE_OVERHEAD_BYTES,
                use_index=self.use_index,
                allow_fallback=False,
            )
            items: list[dict[str, Any] | _PreclassifiedChunk] = []
            total_body_bytes = 0
            for row in rows:
                if not isinstance(row, Mapping) or row.get(
                    "source_snapshot_schema_version"
                ):
                    continue
                body = row.get("body")
                if isinstance(body, str):
                    total_body_bytes += len(body.encode("utf-8"))
                    if total_body_bytes > self.max_session_body_bytes:
                        raise _SessionBodyBudgetExceededError(total_body_bytes)
                items.append(dict(row))
            return items
        except (CouchDBResponseTooLarge, SourceStoreResponseTooLarge):
            return self._load_chunks_via_bounded_metadata_fallback(session_id_hash)

    def _load_chunks_via_bounded_metadata_fallback(
        self,
        session_id_hash: str,
    ) -> list[dict[str, Any] | _PreclassifiedChunk]:
        bounded_cap = _bounded_doc_response_cap(self.max_body_bytes)
        meta_rows = self.source_store.iter_by_session(
            session_id_hash=session_id_hash,
            doc_type=SourceDocType.CONVERSATION_CHUNK,
            fields=list(CHUNK_META_FIELDS),
            page_size=128,
            max_page_bytes=_CHUNK_META_MAX_PAGE_BYTES,
            use_index=self.use_index,
            allow_fallback=False,
        )
        items: list[dict[str, Any] | _PreclassifiedChunk] = []
        total_body_bytes = 0
        for meta in meta_rows:
            if not isinstance(meta, Mapping) or meta.get("source_snapshot_schema_version"):
                continue
            doc_id = str(meta.get("_id") or "")
            source_chunk_id = str(meta.get("chunk_id") or doc_id)
            turn_start = _safe_int(meta.get("turn_start_index"), 0)
            part_index = _safe_int(meta.get("part_index"), 1)
            meta_project = str(meta.get("project") or "")
            meta_content_hash = str(meta.get("content_hash") or "")
            if not doc_id:
                items.append(
                    _PreclassifiedChunk(
                        doc_id="",
                        source_chunk_id=source_chunk_id,
                        status="rejected",
                        reason_code=REASON_CHUNK_DOCUMENT_INVALID,
                        project=meta_project,
                        content_hash=meta_content_hash,
                        turn_start_index=turn_start,
                        part_index=part_index,
                    )
                )
                continue
            if str(meta.get("source_locator_hash") or "").strip():
                items.append(
                    _PreclassifiedChunk(
                        doc_id=doc_id,
                        source_chunk_id=source_chunk_id,
                        status="rejected",
                        reason_code=REASON_CHUNK_VERIFIED_LOCATOR_PRESENT,
                        project=meta_project,
                        content_hash=meta_content_hash,
                        turn_start_index=turn_start,
                        part_index=part_index,
                    )
                )
                continue
            if str(meta.get("source_status") or "").strip() in _EXCLUDED_SOURCE_STATUSES:
                items.append(
                    _PreclassifiedChunk(
                        doc_id=doc_id,
                        source_chunk_id=source_chunk_id,
                        status="skipped",
                        reason_code=REASON_CHUNK_SOURCE_STATUS_EXCLUDED,
                        project=meta_project,
                        content_hash=meta_content_hash,
                        turn_start_index=turn_start,
                        part_index=part_index,
                    )
                )
                continue
            try:
                # HEAD pre-check (fallback only, never the primary page path):
                # Content-Length covers the whole serialized document, so only
                # block when it exceeds the bounded-GET cap (see
                # _bounded_doc_response_cap) -- i.e. when the GET would
                # certainly raise TooLarge. Raising here reuses the oversized
                # routing below unchanged (reason codes preserved);
                # None / at-or-below-cap sizes fall through to the bounded GET.
                head_size = _head_document_size(self.source_store, doc_id)
                if head_size is not None and head_size > bounded_cap:
                    raise CouchDBResponseTooLarge(
                        "HEAD document size exceeds bounded GET cap"
                    )
                loaded = _fetch_bounded_chunk(
                    self.source_store,
                    doc_id,
                    max_response_bytes=bounded_cap,
                )
            except _BoundedReaderUnavailableError:
                items.append(
                    _PreclassifiedChunk(
                        doc_id=doc_id,
                        source_chunk_id=source_chunk_id,
                        status="rejected",
                        reason_code=REASON_BOUNDED_READER_UNAVAILABLE,
                        project=meta_project,
                        content_hash=meta_content_hash,
                        turn_start_index=turn_start,
                        part_index=part_index,
                        body_bytes=0,
                        oversized=False,
                    )
                )
                continue
            except (CouchDBResponseTooLarge, SourceStoreResponseTooLarge):
                try:
                    assert_hash_like("content_hash", meta_content_hash)
                except ValueError:
                    items.append(
                        _PreclassifiedChunk(
                            doc_id=doc_id,
                            source_chunk_id=source_chunk_id,
                            status="rejected",
                            reason_code=REASON_CONTENT_HASH_MISSING,
                            project=meta_project,
                            content_hash="",
                            turn_start_index=turn_start,
                            part_index=part_index,
                            body_bytes=0,
                            oversized=False,
                        )
                    )
                    continue
                items.append(
                    _PreclassifiedChunk(
                        doc_id=doc_id,
                        source_chunk_id=source_chunk_id,
                        status="skipped_oversized",
                        reason_code=REASON_BODY_OVERSIZED_EXCEEDS_LIMIT,
                        project=meta_project,
                        content_hash=meta_content_hash,
                        turn_start_index=turn_start,
                        part_index=part_index,
                        body_bytes=0,
                        oversized=True,
                    )
                )
                continue
            if loaded is None:
                items.append(
                    _PreclassifiedChunk(
                        doc_id=doc_id,
                        source_chunk_id=source_chunk_id,
                        status="rejected",
                        reason_code=REASON_CHUNK_DOCUMENT_INVALID,
                        project=meta_project,
                        content_hash=meta_content_hash,
                        turn_start_index=turn_start,
                        part_index=part_index,
                    )
                )
                continue
            loaded_body = loaded.get("body")
            if isinstance(loaded_body, str):
                total_body_bytes += len(loaded_body.encode("utf-8"))
                if total_body_bytes > self.max_session_body_bytes:
                    raise _SessionBodyBudgetExceededError(total_body_bytes)
            items.append(loaded)
        return items

    def _resolve_session_project_scope(
        self,
        *,
        session_doc: Mapping[str, Any],
        items: Sequence[Mapping[str, Any] | _PreclassifiedChunk],
        provider: str,
        project: str,
    ) -> tuple[str, str]:
        scope_docs: list[Mapping[str, Any]] = [session_doc]
        for item in items:
            if isinstance(item, _PreclassifiedChunk):
                if item.project:
                    scope_docs.append({"_id": item.doc_id, "project": item.project})
            else:
                scope_docs.append(item)

        if provider == "hermes":
            decision = decide_hermes_project_scope(
                scope_docs,
                provider=provider,
                session_project=project,
                session_doc_ids={str(session_doc.get("_id") or "")},
            )
            if decision.inconsistent:
                return "", REASON_INCONSISTENT_HERMES_PROJECT_SCOPE
            return decision.canonical_project, ""

        for doc in scope_docs[1:]:
            chunk_project_raw = str(doc.get("project") or "")
            if chunk_project_raw and canonicalize_project(chunk_project_raw) != project:
                return "", REASON_SESSION_SCOPE_INVALID
        return project, ""

    def _route_oversized_chunk(
        self,
        *,
        doc_id: str,
        source_chunk_id: str,
        session_id_hash: str,
        provider: str,
        project: str,
        content_hash: str,
        body_bytes: int,
        body_hash_verified: bool = True,
        dry_run: bool,
    ) -> PrivateSpoolChunkOutcome:
        if not dry_run and callable(self.oversized_handler):
            try:
                routed = bool(
                    self.oversized_handler(
                        {
                            "doc_id": doc_id,
                            "source_chunk_id": source_chunk_id,
                            "session_id_hash": session_id_hash,
                            "provider": provider,
                            "project": project,
                            "content_hash": content_hash,
                            "max_body_bytes": self.max_body_bytes,
                            "body_bytes": body_bytes,
                            "body_hash_verified": bool(body_hash_verified),
                        }
                    )
                )
            except Exception:
                return PrivateSpoolChunkOutcome(
                    source_chunk_id=source_chunk_id,
                    status="skipped_oversized",
                    reason_code=REASON_BODY_OVERSIZED_EXCEEDS_LIMIT,
                    content_hash=content_hash,
                    body_bytes=body_bytes,
                    notes=(REASON_OVERSIZED_HANDLER_FAILED,),
                )
            if routed:
                return PrivateSpoolChunkOutcome(
                    source_chunk_id=source_chunk_id,
                    status="oversized_routed",
                    reason_code=REASON_OVERSIZED_HANDLER_ROUTED,
                    content_hash=content_hash,
                    body_bytes=body_bytes,
                )
        return PrivateSpoolChunkOutcome(
            source_chunk_id=source_chunk_id,
            status="skipped_oversized",
            reason_code=REASON_BODY_OVERSIZED_EXCEEDS_LIMIT,
            content_hash=content_hash,
            body_bytes=body_bytes,
        )

    def _process_chunk_item(
        self,
        *,
        item: Mapping[str, Any] | _PreclassifiedChunk,
        session_id_hash: str,
        provider: str,
        project: str,
        session_observed_raw: Any,
        chunk_index: int,
        seen_content_hashes: dict[str, tuple[str, str]],
        dry_run: bool,
    ) -> tuple[PrivateSpoolChunkOutcome, bool]:
        if isinstance(item, _PreclassifiedChunk):
            if item.oversized:
                return (
                    self._route_oversized_chunk(
                        doc_id=item.doc_id,
                        source_chunk_id=item.source_chunk_id,
                        session_id_hash=session_id_hash,
                        provider=provider,
                        project=project,
                        content_hash=item.content_hash,
                        body_bytes=item.body_bytes,
                        body_hash_verified=False,
                        dry_run=dry_run,
                    ),
                    False,
                )
            return (
                PrivateSpoolChunkOutcome(
                    source_chunk_id=item.source_chunk_id,
                    status=item.status,
                    reason_code=item.reason_code,
                    content_hash=item.content_hash,
                    body_bytes=item.body_bytes,
                ),
                False,
            )

        doc_id = str(item.get("_id") or "")
        source_chunk_id = str(item.get("chunk_id") or doc_id)
        if (
            str(item.get("doc_type") or "") != SourceDocType.CONVERSATION_CHUNK
            or str(item.get("session_id_hash") or "") != session_id_hash
            or not isinstance(item.get("body"), str)
        ):
            return (
                PrivateSpoolChunkOutcome(
                    source_chunk_id=source_chunk_id,
                    status="rejected",
                    reason_code=REASON_CHUNK_DOCUMENT_INVALID,
                ),
                False,
            )

        if str(item.get("source_locator_hash") or "").strip():
            return (
                PrivateSpoolChunkOutcome(
                    source_chunk_id=source_chunk_id,
                    status="rejected",
                    reason_code=REASON_CHUNK_VERIFIED_LOCATOR_PRESENT,
                ),
                False,
            )

        if str(item.get("source_status") or "").strip() in _EXCLUDED_SOURCE_STATUSES:
            return (
                PrivateSpoolChunkOutcome(
                    source_chunk_id=source_chunk_id,
                    status="skipped",
                    reason_code=REASON_CHUNK_SOURCE_STATUS_EXCLUDED,
                ),
                False,
            )

        body = item["body"]
        if not body.strip():
            return (
                PrivateSpoolChunkOutcome(
                    source_chunk_id=source_chunk_id,
                    status="rejected",
                    reason_code=REASON_BODY_EMPTY,
                ),
                False,
            )

        stored_content_hash = str(item.get("content_hash") or "")
        body_bytes = len(body.encode("utf-8"))
        try:
            assert_hash_like("content_hash", stored_content_hash)
        except ValueError:
            return (
                PrivateSpoolChunkOutcome(
                    source_chunk_id=source_chunk_id,
                    status="rejected",
                    reason_code=REASON_CONTENT_HASH_MISSING,
                    body_bytes=body_bytes,
                ),
                False,
            )

        if sha256_hash(body) != stored_content_hash:
            return (
                PrivateSpoolChunkOutcome(
                    source_chunk_id=source_chunk_id,
                    status="rejected",
                    reason_code=REASON_CONTENT_HASH_MISMATCH,
                    content_hash=stored_content_hash,
                    body_bytes=body_bytes,
                ),
                False,
            )

        try:
            assert_pg_text_safe(
                body, session_id_hash, project, provider, stored_content_hash
            )
        except InvalidProjectionText:
            return (
                PrivateSpoolChunkOutcome(
                    source_chunk_id=source_chunk_id,
                    status="rejected",
                    reason_code=REASON_INVALID_TEXT_NUL,
                    content_hash=stored_content_hash,
                    body_bytes=body_bytes,
                ),
                False,
            )

        if body_bytes > self.max_body_bytes:
            return (
                self._route_oversized_chunk(
                    doc_id=doc_id,
                    source_chunk_id=source_chunk_id,
                    session_id_hash=session_id_hash,
                    provider=provider,
                    project=project,
                    content_hash=stored_content_hash,
                    body_bytes=body_bytes,
                    body_hash_verified=True,
                    dry_run=dry_run,
                ),
                False,
            )

        canonical_body = _validate_body_redaction_and_clean(body)
        if canonical_body is None:
            return (
                PrivateSpoolChunkOutcome(
                    source_chunk_id=source_chunk_id,
                    status="rejected",
                    reason_code=REASON_REDACTION_LEAK_BLOCKED,
                    content_hash=stored_content_hash,
                    body_bytes=body_bytes,
                ),
                False,
            )

        try:
            assert_pg_text_safe(canonical_body)
        except InvalidProjectionText:
            return (
                PrivateSpoolChunkOutcome(
                    source_chunk_id=source_chunk_id,
                    status="rejected",
                    reason_code=REASON_INVALID_TEXT_NUL,
                    content_hash=stored_content_hash,
                    body_bytes=body_bytes,
                ),
                False,
            )

        if not canonical_body.strip():
            return (
                PrivateSpoolChunkOutcome(
                    source_chunk_id=source_chunk_id,
                    status="rejected",
                    reason_code=REASON_BODY_EMPTY,
                    content_hash=stored_content_hash,
                    body_bytes=body_bytes,
                ),
                False,
            )

        notes: tuple[str, ...] = ()
        if not has_dialogue_role_lines(canonical_body):
            if self.roleless_body_policy == ROLELESS_BODY_POLICY_EXCLUDE:
                return (
                    PrivateSpoolChunkOutcome(
                        source_chunk_id=source_chunk_id,
                        status="skipped",
                        reason_code=REASON_ROLE_LINES_MISSING,
                        content_hash=stored_content_hash,
                        body_bytes=body_bytes,
                    ),
                    False,
                )
            notes = (REASON_ROLE_LINES_MISSING_INDEXED,)

        canonical_hash = sha256_hash(canonical_body)
        canonical_bytes = len(canonical_body.encode("utf-8"))
        if canonical_hash in seen_content_hashes:
            existing_status, existing_locator = seen_content_hashes[canonical_hash]
            mismatch = (
                existing_status != PRIVATE_SPOOL_SOURCE_STATUS or existing_locator != ""
            )
            return (
                PrivateSpoolChunkOutcome(
                    source_chunk_id=source_chunk_id,
                    status="skipped_duplicate",
                    reason_code=REASON_DUPLICATE_CONTENT_HASH,
                    content_hash=canonical_hash,
                    body_bytes=canonical_bytes,
                    notes=_with_duplicate_provenance_note(notes, mismatch),
                    existing_source_status=existing_status,
                    existing_source_locator_hash=existing_locator,
                ),
                False,
            )

        base_chunk_id = derive_private_spool_pg_chunk_id(
            project=project,
            provider=provider,
            session_id_hash=session_id_hash,
            content_hash=canonical_hash,
        )
        observed_at = _parse_observed_at(
            item.get("observed_at_start")
            or item.get("observed_at_end")
            or session_observed_raw
        )
        embedding_model = (
            LOCAL_EMBEDDING_MODEL if self.outbox_mode == "local" else DEFAULT_EMBEDDING_MODEL
        )

        if canonical_bytes > self.storage_max_bytes:
            return self._ingest_oversized_split_chunk(
                source_chunk_id=source_chunk_id,
                session_id_hash=session_id_hash,
                provider=provider,
                project=project,
                chunk_index=chunk_index,
                canonical_body=canonical_body,
                canonical_hash=canonical_hash,
                canonical_bytes=canonical_bytes,
                base_chunk_id=base_chunk_id,
                embedding_model=embedding_model,
                observed_at=observed_at,
                notes=notes,
                seen_content_hashes=seen_content_hashes,
                dry_run=dry_run,
            )

        return self._ingest_single_chunk(
            source_chunk_id=source_chunk_id,
            session_id_hash=session_id_hash,
            provider=provider,
            project=project,
            chunk_index=chunk_index,
            canonical_body=canonical_body,
            canonical_hash=canonical_hash,
            canonical_bytes=canonical_bytes,
            base_chunk_id=base_chunk_id,
            embedding_model=embedding_model,
            observed_at=observed_at,
            notes=notes,
            seen_content_hashes=seen_content_hashes,
            dry_run=dry_run,
        )

    def _find_natural_scope_match(
        self,
        *,
        session_id_hash: str,
        provider: str,
        project: str,
        canonical_hash: str,
        canonical_body: str,
    ) -> Any | None:
        scope_lookup = getattr(
            self.pg_store, "find_session_chunks_by_natural_scope", None
        )
        if not callable(scope_lookup):
            return None
        for match in scope_lookup(
            project=project,
            provider=provider,
            session_id_hash=session_id_hash,
            content_hash=canonical_hash,
        ):
            if str(getattr(match, "content_markdown", "") or "") == canonical_body:
                return match
        return None

    def _whole_body_duplicate_outcome(
        self,
        *,
        source_chunk_id: str,
        session_id_hash: str,
        provider: str,
        project: str,
        canonical_body: str,
        canonical_hash: str,
        canonical_bytes: int,
        base_chunk_id: str,
        notes: tuple[str, ...],
        seen_content_hashes: dict[str, tuple[str, str]],
    ) -> PrivateSpoolChunkOutcome | None:
        base_row = _load_existing_chunks(self.pg_store, (base_chunk_id,)).get(
            base_chunk_id
        )
        if base_row is not None:
            if not _row_matches_identity(
                base_row,
                session_id_hash=session_id_hash,
                project=project,
                provider=provider,
                content_hash=canonical_hash,
                content_markdown=canonical_body,
            ):
                return PrivateSpoolChunkOutcome(
                    source_chunk_id=source_chunk_id,
                    status="rejected",
                    reason_code=REASON_PG_CHUNK_IDENTITY_CONFLICT,
                    content_hash=canonical_hash,
                    body_bytes=canonical_bytes,
                    notes=notes,
                )
            existing_status, existing_locator, mismatch = (
                _summarize_existing_provenance([base_row])
            )
            seen_content_hashes[canonical_hash] = (existing_status, existing_locator)
            return PrivateSpoolChunkOutcome(
                source_chunk_id=source_chunk_id,
                status="skipped_duplicate",
                reason_code=REASON_DUPLICATE_CONTENT_HASH,
                stored_chunk_ids=(base_chunk_id,),
                content_hash=canonical_hash,
                body_bytes=canonical_bytes,
                notes=_with_duplicate_provenance_note(notes, mismatch),
                existing_source_status=existing_status,
                existing_source_locator_hash=existing_locator,
            )
        natural_match = self._find_natural_scope_match(
            session_id_hash=session_id_hash,
            provider=provider,
            project=project,
            canonical_hash=canonical_hash,
            canonical_body=canonical_body,
        )
        if natural_match is not None:
            existing_status, existing_locator, mismatch = (
                _summarize_existing_provenance([natural_match])
            )
            seen_content_hashes[canonical_hash] = (existing_status, existing_locator)
            return PrivateSpoolChunkOutcome(
                source_chunk_id=source_chunk_id,
                status="skipped_duplicate",
                reason_code=REASON_DUPLICATE_CONTENT_HASH,
                stored_chunk_ids=(str(natural_match.chunk_id),),
                content_hash=canonical_hash,
                body_bytes=canonical_bytes,
                notes=_with_duplicate_provenance_note(notes, mismatch),
                existing_source_status=existing_status,
                existing_source_locator_hash=existing_locator,
            )
        return None

    def _ingest_oversized_split_chunk(
        self,
        *,
        source_chunk_id: str,
        session_id_hash: str,
        provider: str,
        project: str,
        chunk_index: int,
        canonical_body: str,
        canonical_hash: str,
        canonical_bytes: int,
        base_chunk_id: str,
        embedding_model: str,
        observed_at: Any,
        notes: tuple[str, ...],
        seen_content_hashes: dict[str, tuple[str, str]],
        dry_run: bool,
    ) -> tuple[PrivateSpoolChunkOutcome, bool]:
        pieces = split_oversized_utf8(canonical_body, max_bytes=self.storage_max_bytes)
        part_ids = tuple(
            derived_chunk_id(base_chunk_id, index) for index in range(len(pieces))
        )
        part_hashes = tuple(sha256_hash(piece) for piece in pieces)
        layout_probe = _probe_complete_split_layout(
            self.pg_store,
            base_chunk_id=base_chunk_id,
            canonical_body=canonical_body,
            canonical_bytes=canonical_bytes,
            session_id_hash=session_id_hash,
            project=project,
            provider=provider,
        )
        if layout_probe == "conflict":
            return (
                PrivateSpoolChunkOutcome(
                    source_chunk_id=source_chunk_id,
                    status="rejected",
                    reason_code=REASON_PG_CHUNK_IDENTITY_CONFLICT,
                    content_hash=canonical_hash,
                    split_part_count=len(pieces),
                    body_bytes=canonical_bytes,
                    notes=notes,
                ),
                False,
            )
        if isinstance(layout_probe, _ExistingSplitLayout):
            existing_status, existing_locator, mismatch = (
                _summarize_existing_provenance(list(layout_probe.rows))
            )
            seen_content_hashes[canonical_hash] = (existing_status, existing_locator)
            return (
                PrivateSpoolChunkOutcome(
                    source_chunk_id=source_chunk_id,
                    status="skipped_duplicate",
                    reason_code=REASON_DUPLICATE_CONTENT_HASH,
                    stored_chunk_ids=layout_probe.chunk_ids,
                    content_hash=canonical_hash,
                    split_part_count=len(layout_probe.chunk_ids),
                    body_bytes=canonical_bytes,
                    notes=_with_duplicate_provenance_note(notes, mismatch),
                    existing_source_status=existing_status,
                    existing_source_locator_hash=existing_locator,
                ),
                False,
            )
        if isinstance(layout_probe, _IncompleteSplitLayout):
            duplicate = self._whole_body_duplicate_outcome(
                source_chunk_id=source_chunk_id,
                session_id_hash=session_id_hash,
                provider=provider,
                project=project,
                canonical_body=canonical_body,
                canonical_hash=canonical_hash,
                canonical_bytes=canonical_bytes,
                base_chunk_id=base_chunk_id,
                notes=notes,
                seen_content_hashes=seen_content_hashes,
            )
            if duplicate is not None:
                return duplicate, False
            found = layout_probe.found_by_index
            if any(index >= len(part_ids) for index in found):
                return (
                    PrivateSpoolChunkOutcome(
                        source_chunk_id=source_chunk_id,
                        status="rejected",
                        reason_code=REASON_PG_CHUNK_IDENTITY_CONFLICT,
                        content_hash=canonical_hash,
                        split_part_count=len(pieces),
                        body_bytes=canonical_bytes,
                        notes=notes,
                    ),
                    False,
                )
            matches_current = all(
                _row_matches_identity(
                    row,
                    session_id_hash=session_id_hash,
                    project=project,
                    provider=provider,
                    content_hash=part_hashes[index],
                    content_markdown=pieces[index],
                )
                for index, row in found.items()
            )
            if not matches_current:
                is_contiguous_prefix = (
                    layout_probe.contiguous_prefix_len == len(found)
                    and layout_probe.contiguous_prefix_len > 0
                )
                if not is_contiguous_prefix:
                    return (
                        PrivateSpoolChunkOutcome(
                            source_chunk_id=source_chunk_id,
                            status="rejected",
                            reason_code=REASON_PG_CHUNK_IDENTITY_CONFLICT,
                            content_hash=canonical_hash,
                            split_part_count=len(pieces),
                            body_bytes=canonical_bytes,
                            notes=notes,
                        ),
                        False,
                    )
                # Different split size: keep the existing prefix parts and
                # complete the layout from the remaining suffix, part by
                # part, instead of writing a fresh base/single layout.
                ordered_found = sorted(found.items())
                concatenated = "".join(
                    str(getattr(row, "content_markdown", "") or "")
                    for _index, row in ordered_found
                )
                remainder_pieces = split_oversized_utf8(
                    canonical_body[len(concatenated) :],
                    max_bytes=self.storage_max_bytes,
                )
                existing_ids = tuple(
                    derived_chunk_id(base_chunk_id, index)
                    for index, _row in ordered_found
                )
                new_ids = tuple(
                    derived_chunk_id(
                        base_chunk_id, layout_probe.contiguous_prefix_len + offset
                    )
                    for offset in range(len(remainder_pieces))
                )
                stored_ids = existing_ids + new_ids
                existing_rows_by_id = {
                    chunk_id: row
                    for chunk_id, (_index, row) in zip(existing_ids, ordered_found)
                }
                if dry_run:
                    seen_content_hashes[canonical_hash] = (
                        _combined_split_seen_provenance(existing_rows_by_id)
                    )
                    return (
                        PrivateSpoolChunkOutcome(
                            source_chunk_id=source_chunk_id,
                            status="planned_oversized_split",
                            reason_code=REASON_OVERSIZED_SPLIT_APPLIED,
                            stored_chunk_ids=stored_ids,
                            content_hash=canonical_hash,
                            split_part_count=len(stored_ids),
                            body_bytes=canonical_bytes,
                            notes=notes,
                        ),
                        False,
                    )
                for new_id, piece in zip(new_ids, remainder_pieces):
                    part_chunk = _build_session_chunk(
                        chunk_id=new_id,
                        session_id_hash=session_id_hash,
                        project=project,
                        provider=provider,
                        chunk_index=chunk_index,
                        content_markdown=piece,
                        content_hash=sha256_hash(piece),
                        embedding_model=embedding_model,
                        observed_at=observed_at,
                    )
                    _write_pg_chunk(
                        self.pg_store,
                        part_chunk,
                        outbox_mode=self.outbox_mode,
                        insert_only=True,
                    )
                seen_content_hashes[canonical_hash] = _combined_split_seen_provenance(
                    existing_rows_by_id
                )
                return (
                    PrivateSpoolChunkOutcome(
                        source_chunk_id=source_chunk_id,
                        status="ingested_oversized_split",
                        reason_code=REASON_OVERSIZED_SPLIT_APPLIED,
                        stored_chunk_ids=stored_ids,
                        content_hash=canonical_hash,
                        split_part_count=len(stored_ids),
                        body_bytes=canonical_bytes,
                        notes=notes,
                    ),
                    True,
                )
            # Every found part matches the current pieces at its index:
            # fall through to the existing same-size part-fill path below.
        existing_rows = _load_existing_chunks(self.pg_store, part_ids)
        for part_id, piece, part_hash in zip(part_ids, pieces, part_hashes):
            existing = existing_rows.get(part_id)
            if existing is not None and not _row_matches_identity(
                existing,
                session_id_hash=session_id_hash,
                project=project,
                provider=provider,
                content_hash=part_hash,
                content_markdown=piece,
            ):
                return (
                    PrivateSpoolChunkOutcome(
                        source_chunk_id=source_chunk_id,
                        status="rejected",
                        reason_code=REASON_PG_CHUNK_IDENTITY_CONFLICT,
                        content_hash=canonical_hash,
                        split_part_count=len(pieces),
                        body_bytes=canonical_bytes,
                        notes=notes,
                    ),
                    False,
                )

        if len(existing_rows) == len(part_ids):
            existing_status, existing_locator, mismatch = _summarize_existing_provenance(
                [existing_rows[part_id] for part_id in part_ids]
            )
            seen_content_hashes[canonical_hash] = (existing_status, existing_locator)
            return (
                PrivateSpoolChunkOutcome(
                    source_chunk_id=source_chunk_id,
                    status="skipped_duplicate",
                    reason_code=REASON_DUPLICATE_CONTENT_HASH,
                    stored_chunk_ids=part_ids,
                    content_hash=canonical_hash,
                    split_part_count=len(pieces),
                    body_bytes=canonical_bytes,
                    notes=_with_duplicate_provenance_note(notes, mismatch),
                    existing_source_status=existing_status,
                    existing_source_locator_hash=existing_locator,
                ),
                False,
            )

        duplicate = self._whole_body_duplicate_outcome(
            source_chunk_id=source_chunk_id,
            session_id_hash=session_id_hash,
            provider=provider,
            project=project,
            canonical_body=canonical_body,
            canonical_hash=canonical_hash,
            canonical_bytes=canonical_bytes,
            base_chunk_id=base_chunk_id,
            notes=notes,
            seen_content_hashes=seen_content_hashes,
        )
        if duplicate is not None:
            return duplicate, False

        if dry_run:
            seen_content_hashes[canonical_hash] = _combined_split_seen_provenance(
                existing_rows
            )
            return (
                PrivateSpoolChunkOutcome(
                    source_chunk_id=source_chunk_id,
                    status="planned_oversized_split",
                    reason_code=REASON_OVERSIZED_SPLIT_APPLIED,
                    stored_chunk_ids=part_ids,
                    content_hash=canonical_hash,
                    split_part_count=len(pieces),
                    body_bytes=canonical_bytes,
                    notes=notes,
                ),
                False,
            )

        if self.storage_max_bytes == SESSION_CHUNK_STORAGE_MAX_BYTES and not existing_rows:
            chunk = _build_session_chunk(
                chunk_id=base_chunk_id,
                session_id_hash=session_id_hash,
                project=project,
                provider=provider,
                chunk_index=chunk_index,
                content_markdown=canonical_body,
                content_hash=canonical_hash,
                embedding_model=embedding_model,
                observed_at=observed_at,
            )
            _write_pg_chunk(
                self.pg_store,
                chunk,
                outbox_mode=self.outbox_mode,
                insert_only=True,
            )
        else:
            for part_id, piece, part_hash in zip(part_ids, pieces, part_hashes):
                if part_id in existing_rows:
                    continue
                part_chunk = _build_session_chunk(
                    chunk_id=part_id,
                    session_id_hash=session_id_hash,
                    project=project,
                    provider=provider,
                    chunk_index=chunk_index,
                    content_markdown=piece,
                    content_hash=part_hash,
                    embedding_model=embedding_model,
                    observed_at=observed_at,
                )
                _write_pg_chunk(
                    self.pg_store,
                    part_chunk,
                    outbox_mode=self.outbox_mode,
                    insert_only=True,
                )

        seen_content_hashes[canonical_hash] = _combined_split_seen_provenance(
            existing_rows
        )
        return (
            PrivateSpoolChunkOutcome(
                source_chunk_id=source_chunk_id,
                status="ingested_oversized_split",
                reason_code=REASON_OVERSIZED_SPLIT_APPLIED,
                stored_chunk_ids=part_ids,
                content_hash=canonical_hash,
                split_part_count=len(pieces),
                body_bytes=canonical_bytes,
                notes=notes,
            ),
            True,
        )

    def _ingest_single_chunk(
        self,
        *,
        source_chunk_id: str,
        session_id_hash: str,
        provider: str,
        project: str,
        chunk_index: int,
        canonical_body: str,
        canonical_hash: str,
        canonical_bytes: int,
        base_chunk_id: str,
        embedding_model: str,
        observed_at: Any,
        notes: tuple[str, ...],
        seen_content_hashes: dict[str, tuple[str, str]],
        dry_run: bool,
    ) -> tuple[PrivateSpoolChunkOutcome, bool]:
        existing = self.pg_store.get_chunk(base_chunk_id)
        if existing is not None:
            if not _row_matches_identity(
                existing,
                session_id_hash=session_id_hash,
                project=project,
                provider=provider,
                content_hash=canonical_hash,
                content_markdown=canonical_body,
            ):
                return (
                    PrivateSpoolChunkOutcome(
                        source_chunk_id=source_chunk_id,
                        status="rejected",
                        reason_code=REASON_PG_CHUNK_IDENTITY_CONFLICT,
                        content_hash=canonical_hash,
                        body_bytes=canonical_bytes,
                        notes=notes,
                    ),
                    False,
                )
            existing_status, existing_locator, mismatch = _summarize_existing_provenance(
                [existing]
            )
            seen_content_hashes[canonical_hash] = (existing_status, existing_locator)
            return (
                PrivateSpoolChunkOutcome(
                    source_chunk_id=source_chunk_id,
                    status="skipped_duplicate",
                    reason_code=REASON_DUPLICATE_CONTENT_HASH,
                    stored_chunk_ids=(base_chunk_id,),
                    content_hash=canonical_hash,
                    body_bytes=canonical_bytes,
                    notes=_with_duplicate_provenance_note(notes, mismatch),
                    existing_source_status=existing_status,
                    existing_source_locator_hash=existing_locator,
                ),
                False,
            )

        natural_match = self._find_natural_scope_match(
            session_id_hash=session_id_hash,
            provider=provider,
            project=project,
            canonical_hash=canonical_hash,
            canonical_body=canonical_body,
        )
        if natural_match is not None:
            existing_status, existing_locator, mismatch = (
                _summarize_existing_provenance([natural_match])
            )
            seen_content_hashes[canonical_hash] = (existing_status, existing_locator)
            return (
                PrivateSpoolChunkOutcome(
                    source_chunk_id=source_chunk_id,
                    status="skipped_duplicate",
                    reason_code=REASON_DUPLICATE_CONTENT_HASH,
                    stored_chunk_ids=(str(natural_match.chunk_id),),
                    content_hash=canonical_hash,
                    body_bytes=canonical_bytes,
                    notes=_with_duplicate_provenance_note(notes, mismatch),
                    existing_source_status=existing_status,
                    existing_source_locator_hash=existing_locator,
                ),
                False,
            )

        layout_probe = _probe_complete_split_layout(
            self.pg_store,
            base_chunk_id=base_chunk_id,
            canonical_body=canonical_body,
            canonical_bytes=canonical_bytes,
            session_id_hash=session_id_hash,
            project=project,
            provider=provider,
        )
        if layout_probe == "conflict":
            return (
                PrivateSpoolChunkOutcome(
                    source_chunk_id=source_chunk_id,
                    status="rejected",
                    reason_code=REASON_PG_CHUNK_IDENTITY_CONFLICT,
                    content_hash=canonical_hash,
                    body_bytes=canonical_bytes,
                    notes=notes,
                ),
                False,
            )
        if isinstance(layout_probe, _ExistingSplitLayout):
            existing_status, existing_locator, mismatch = (
                _summarize_existing_provenance(list(layout_probe.rows))
            )
            seen_content_hashes[canonical_hash] = (existing_status, existing_locator)
            return (
                PrivateSpoolChunkOutcome(
                    source_chunk_id=source_chunk_id,
                    status="skipped_duplicate",
                    reason_code=REASON_DUPLICATE_CONTENT_HASH,
                    stored_chunk_ids=layout_probe.chunk_ids,
                    content_hash=canonical_hash,
                    split_part_count=len(layout_probe.chunk_ids),
                    body_bytes=canonical_bytes,
                    notes=_with_duplicate_provenance_note(notes, mismatch),
                    existing_source_status=existing_status,
                    existing_source_locator_hash=existing_locator,
                ),
                False,
            )

        if isinstance(layout_probe, _IncompleteSplitLayout):
            found = layout_probe.found_by_index
            is_contiguous_prefix = (
                layout_probe.contiguous_prefix_len == len(found)
                and layout_probe.contiguous_prefix_len > 0
            )
            if not is_contiguous_prefix:
                # A gap layout cannot be completed without restoring the
                # original split boundaries; fail closed instead of
                # writing a single base row next to the surviving parts.
                return (
                    PrivateSpoolChunkOutcome(
                        source_chunk_id=source_chunk_id,
                        status="rejected",
                        reason_code=REASON_PG_CHUNK_IDENTITY_CONFLICT,
                        content_hash=canonical_hash,
                        body_bytes=canonical_bytes,
                        notes=notes,
                    ),
                    False,
                )
            ordered_found = sorted(found.items())
            concatenated = "".join(
                str(getattr(row, "content_markdown", "") or "")
                for _index, row in ordered_found
            )
            remainder_pieces = split_oversized_utf8(
                canonical_body[len(concatenated) :],
                max_bytes=self.storage_max_bytes,
            )
            existing_ids = tuple(
                derived_chunk_id(base_chunk_id, index)
                for index, _row in ordered_found
            )
            new_ids = tuple(
                derived_chunk_id(
                    base_chunk_id, layout_probe.contiguous_prefix_len + offset
                )
                for offset in range(len(remainder_pieces))
            )
            stored_ids = existing_ids + new_ids
            existing_rows_by_id = {
                chunk_id: row
                for chunk_id, (_index, row) in zip(existing_ids, ordered_found)
            }
            if dry_run:
                seen_content_hashes[canonical_hash] = _combined_split_seen_provenance(
                    existing_rows_by_id
                )
                return (
                    PrivateSpoolChunkOutcome(
                        source_chunk_id=source_chunk_id,
                        status="planned_oversized_split",
                        reason_code=REASON_OVERSIZED_SPLIT_APPLIED,
                        stored_chunk_ids=stored_ids,
                        content_hash=canonical_hash,
                        split_part_count=len(stored_ids),
                        body_bytes=canonical_bytes,
                        notes=notes,
                    ),
                    False,
                )
            for new_id, piece in zip(new_ids, remainder_pieces):
                part_chunk = _build_session_chunk(
                    chunk_id=new_id,
                    session_id_hash=session_id_hash,
                    project=project,
                    provider=provider,
                    chunk_index=chunk_index,
                    content_markdown=piece,
                    content_hash=sha256_hash(piece),
                    embedding_model=embedding_model,
                    observed_at=observed_at,
                )
                _write_pg_chunk(
                    self.pg_store,
                    part_chunk,
                    outbox_mode=self.outbox_mode,
                    insert_only=True,
                )
            seen_content_hashes[canonical_hash] = _combined_split_seen_provenance(
                existing_rows_by_id
            )
            return (
                PrivateSpoolChunkOutcome(
                    source_chunk_id=source_chunk_id,
                    status="ingested_oversized_split",
                    reason_code=REASON_OVERSIZED_SPLIT_APPLIED,
                    stored_chunk_ids=stored_ids,
                    content_hash=canonical_hash,
                    split_part_count=len(stored_ids),
                    body_bytes=canonical_bytes,
                    notes=notes,
                ),
                True,
            )

        if dry_run:
            seen_content_hashes[canonical_hash] = (PRIVATE_SPOOL_SOURCE_STATUS, "")
            return (
                PrivateSpoolChunkOutcome(
                    source_chunk_id=source_chunk_id,
                    status="planned",
                    stored_chunk_ids=(base_chunk_id,),
                    content_hash=canonical_hash,
                    body_bytes=canonical_bytes,
                    notes=notes,
                ),
                False,
            )

        chunk = _build_session_chunk(
            chunk_id=base_chunk_id,
            session_id_hash=session_id_hash,
            project=project,
            provider=provider,
            chunk_index=chunk_index,
            content_markdown=canonical_body,
            content_hash=canonical_hash,
            embedding_model=embedding_model,
            observed_at=observed_at,
        )
        _write_pg_chunk(
            self.pg_store,
            chunk,
            outbox_mode=self.outbox_mode,
            insert_only=True,
        )
        seen_content_hashes[canonical_hash] = (PRIVATE_SPOOL_SOURCE_STATUS, "")
        return (
            PrivateSpoolChunkOutcome(
                source_chunk_id=source_chunk_id,
                status="ingested",
                stored_chunk_ids=(base_chunk_id,),
                content_hash=canonical_hash,
                body_bytes=canonical_bytes,
                notes=notes,
            ),
            True,
        )

    def _aggregate_result(
        self,
        *,
        session_id_hash: str,
        provider: str,
        project: str,
        dry_run: bool,
        mutation_performed: bool,
        outcomes: tuple[PrivateSpoolChunkOutcome, ...],
        stored_chunk_ids: tuple[str, ...],
        reason_counts: dict[str, int],
    ) -> PrivateSpoolSessionIngestResult:
        chunks_ingested = sum(1 for item in outcomes if item.status == "ingested")
        chunks_oversized_split = sum(
            1 for item in outcomes if item.status == "ingested_oversized_split"
        )
        chunks_planned = sum(
            1 for item in outcomes if item.status in {"planned", "planned_oversized_split"}
        )
        chunks_oversized_routed = sum(
            1 for item in outcomes if item.status == "oversized_routed"
        )
        chunks_duplicate = sum(
            1 for item in outcomes if item.status == "skipped_duplicate"
        )
        chunks_skipped = sum(
            1 for item in outcomes if item.status in {"skipped", "skipped_oversized"}
        )
        chunks_rejected = sum(1 for item in outcomes if item.status == "rejected")
        non_ingested_issues = chunks_rejected + chunks_skipped + chunks_oversized_routed

        if dry_run:
            if chunks_planned > 0:
                status = "planned" if non_ingested_issues == 0 else "partial"
                session_reason = ""
            elif chunks_duplicate > 0 and non_ingested_issues == 0:
                status = "skipped_duplicate"
                session_reason = REASON_DUPLICATE_CONTENT_HASH
            elif chunks_duplicate > 0:
                status = "partial"
                session_reason = ""
            elif chunks_rejected > 0 and chunks_skipped == 0 and chunks_oversized_routed == 0:
                status = "rejected"
                unique_reasons = {
                    item.reason_code for item in outcomes if item.status == "rejected"
                }
                session_reason = (
                    next(iter(unique_reasons))
                    if len(unique_reasons) == 1
                    else REASON_MULTIPLE_CHUNK_REJECTIONS
                )
            else:
                status = "skipped"
                unique_reasons = {
                    item.reason_code for item in outcomes if item.reason_code
                }
                session_reason = (
                    next(iter(unique_reasons))
                    if len(unique_reasons) == 1
                    else REASON_MULTIPLE_CHUNK_SKIPS
                )
        else:
            ingested_total = chunks_ingested + chunks_oversized_split
            if ingested_total > 0:
                status = "ingested" if non_ingested_issues == 0 else "partial"
                session_reason = ""
            elif chunks_duplicate > 0 and non_ingested_issues == 0:
                status = "skipped_duplicate"
                session_reason = REASON_DUPLICATE_CONTENT_HASH
            elif chunks_duplicate > 0:
                status = "partial"
                session_reason = ""
            elif chunks_rejected > 0 and chunks_skipped == 0 and chunks_oversized_routed == 0:
                status = "rejected"
                unique_reasons = {
                    item.reason_code for item in outcomes if item.status == "rejected"
                }
                session_reason = (
                    next(iter(unique_reasons))
                    if len(unique_reasons) == 1
                    else REASON_MULTIPLE_CHUNK_REJECTIONS
                )
            else:
                status = "skipped"
                unique_reasons = {
                    item.reason_code for item in outcomes if item.reason_code
                }
                session_reason = (
                    next(iter(unique_reasons))
                    if len(unique_reasons) == 1
                    else REASON_MULTIPLE_CHUNK_SKIPS
                )

        return PrivateSpoolSessionIngestResult(
            session_id_hash=session_id_hash,
            status=status,
            reason_code=session_reason,
            provider=provider,
            project=project,
            roleless_body_policy=self.roleless_body_policy,
            max_body_bytes=self.max_body_bytes,
            storage_max_bytes=self.storage_max_bytes,
            max_session_body_bytes=self.max_session_body_bytes,
            dry_run=dry_run,
            mutation_performed=mutation_performed,
            chunks_examined=len(outcomes),
            chunks_ingested=chunks_ingested,
            chunks_oversized_split=chunks_oversized_split,
            chunks_oversized_routed=chunks_oversized_routed,
            chunks_duplicate=chunks_duplicate,
            chunks_skipped=chunks_skipped,
            chunks_rejected=chunks_rejected,
            stored_chunk_ids=stored_chunk_ids,
            reason_counts=reason_counts,
            chunk_outcomes=outcomes,
        )


def ingest_private_spool_session_from_couchdb(
    *,
    session_id_hash: str,
    source_store: CouchDBSourceStore,
    pg_store: Any,
    use_index: str | list[str] = PRIVATE_SPOOL_SESSION_INDEX,
    max_body_bytes: int = DEFAULT_MAX_BODY_BYTES,
    storage_max_bytes: int = DEFAULT_STORAGE_MAX_BYTES,
    max_session_body_bytes: int = DEFAULT_MAX_SESSION_BODY_BYTES,
    roleless_body_policy: str = ROLELESS_BODY_POLICY_EXCLUDE,
    outbox_mode: str = "local",
    dry_run: bool = False,
    oversized_handler: Callable[[dict[str, Any]], bool] | None = None,
) -> PrivateSpoolSessionIngestResult:
    """Convenience entry point to canonicalize one private-spool-only session."""
    ingestor = CouchDBPrivateSpoolIngestor(
        source_store=source_store,
        pg_store=pg_store,
        use_index=use_index,
        max_body_bytes=max_body_bytes,
        storage_max_bytes=storage_max_bytes,
        max_session_body_bytes=max_session_body_bytes,
        roleless_body_policy=roleless_body_policy,
        outbox_mode=outbox_mode,
        oversized_handler=oversized_handler,
    )
    return ingestor.ingest_session(session_id_hash, dry_run=dry_run)


def _resolve_pg_dsn(explicit_dsn: str, environ: Mapping[str, str]) -> str:
    if explicit_dsn.strip():
        return explicit_dsn.strip()
    for key in (
        "NEURON_LBRAIN_PGVECTOR_DSN",
        "LLM_BRAIN_PGVECTOR_DSN",
        "NEURON_LEDGER_PG_DSN",
    ):
        value = str(environ.get(key) or "").strip()
        if value:
            return value
    return ""


def _emit_cli_json(payload: Mapping[str, Any]) -> None:
    print(json.dumps(dict(payload), ensure_ascii=False, sort_keys=True))


def _check_pg_provenance_schema(pg_store: Any) -> list[str]:
    checker = getattr(pg_store, "missing_session_chunk_provenance_columns", None)
    if callable(checker):
        return list(checker())
    return []


def main(
    argv: list[str] | None = None,
    *,
    source_store: CouchDBSourceStore | None = None,
    pg_store: Any | None = None,
    environ: Mapping[str, str] | None = None,
) -> int:
    """CLI entry point for explicit allowlisted private-spool-only sessions."""
    env = os.environ if environ is None else environ
    parser = argparse.ArgumentParser(prog="neuron-knowledge couchdb-private-spool-ingest")
    parser.add_argument(
        "--session-id-hash",
        action="append",
        default=[],
        help="Explicit sha256:<64hex> session hash allowlist (repeatable; broad scan disabled).",
    )
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument(
        "--roleless-body-policy",
        choices=sorted(VALID_ROLELESS_BODY_POLICIES),
        default=ROLELESS_BODY_POLICY_EXCLUDE,
    )
    parser.add_argument(
        "--max-body-bytes",
        type=int,
        default=DEFAULT_MAX_BODY_BYTES,
        help="Per-document UTF-8 byte ceiling (clamped to DEFAULT_MAX_BODY_BYTES = 5 MiB).",
    )
    parser.add_argument("--storage-max-bytes", type=int, default=DEFAULT_STORAGE_MAX_BYTES)
    parser.add_argument(
        "--max-session-body-bytes",
        type=int,
        default=DEFAULT_MAX_SESSION_BODY_BYTES,
        help="Cumulative decoded session body budget in bytes (loading aborts past it).",
    )
    parser.add_argument("--couchdb-index", default=PRIVATE_SPOOL_SESSION_INDEX)
    parser.add_argument(
        "--outbox-mode",
        choices=sorted(VALID_OUTBOX_MODES),
        default="local",
    )
    parser.add_argument("--couchdb-url", default=str(env.get("COUCHDB_URL") or ""))
    parser.add_argument("--couchdb-db", default=str(env.get("COUCHDB_DB") or "transcript_source"))
    parser.add_argument("--couchdb-user", default=str(env.get("COUCHDB_USER") or ""))
    parser.add_argument("--couchdb-password-env", default="COUCHDB_PASSWORD")
    parser.add_argument("--pg-dsn", default="")
    args = parser.parse_args(argv)

    session_hashes = [str(value or "").strip() for value in args.session_id_hash if str(value or "").strip()]
    if not session_hashes:
        _emit_cli_json(
            {
                "schema_version": PRIVATE_SPOOL_INGEST_SCHEMA_VERSION,
                "status": "error",
                "reason_code": "explicit_session_id_hash_required",
                "mutation_performed": False,
                "raw_paths_printed": False,
                "raw_bodies_printed": False,
                "raw_session_hashes_printed": False,
            }
        )
        return 2

    resolved_source = source_store
    if resolved_source is None:
        if not str(args.couchdb_url or "").strip():
            _emit_cli_json(
                {
                    "schema_version": PRIVATE_SPOOL_INGEST_SCHEMA_VERSION,
                    "status": "configuration_required",
                    "reason_code": "couchdb_url_not_configured",
                    "mutation_performed": False,
                    "raw_paths_printed": False,
                    "raw_bodies_printed": False,
                    "raw_session_hashes_printed": False,
                }
            )
            return 2
        password = str(env.get(str(args.couchdb_password_env or "COUCHDB_PASSWORD")) or "")
        auth_header = (
            basic_auth_header(user=str(args.couchdb_user), password=password)
            if args.couchdb_user
            else ""
        )
        resolved_source = CouchDBHttpSourceStore(
            base_url=str(args.couchdb_url),
            db=str(args.couchdb_db),
            auth_header=auth_header,
        )

    resolved_pg = pg_store
    owned_pg_conn = None
    dsn = ""
    if resolved_pg is None:
        dsn = _resolve_pg_dsn(str(args.pg_dsn or ""), env)
        if not dsn:
            _emit_cli_json(
                {
                    "schema_version": PRIVATE_SPOOL_INGEST_SCHEMA_VERSION,
                    "status": "configuration_required",
                    "reason_code": "postgres_dsn_not_configured",
                    "mutation_performed": False,
                    "raw_paths_printed": False,
                    "raw_bodies_printed": False,
                    "raw_session_hashes_printed": False,
                }
            )
            return 2
    try:
        try:
            if resolved_pg is None:
                import psycopg
                from psycopg.rows import dict_row
                from ..postgres_store.pgvector_store import PgVectorStore

                owned_pg_conn = psycopg.connect(dsn, row_factory=dict_row)
                resolved_pg = PgVectorStore(connection=owned_pg_conn)

            ingestor = CouchDBPrivateSpoolIngestor(
                source_store=resolved_source,
                pg_store=resolved_pg,
                use_index=str(args.couchdb_index),
                max_body_bytes=int(args.max_body_bytes),
                storage_max_bytes=int(args.storage_max_bytes),
                max_session_body_bytes=int(args.max_session_body_bytes),
                roleless_body_policy=str(args.roleless_body_policy),
                outbox_mode=str(args.outbox_mode),
            )
            missing_columns = _check_pg_provenance_schema(resolved_pg)
        except Exception as exc:
            _emit_cli_json(
                {
                    "schema_version": PRIVATE_SPOOL_INGEST_SCHEMA_VERSION,
                    "status": "failed",
                    "reason_code": type(exc).__name__,
                    "mutation_performed": False,
                    "raw_paths_printed": False,
                    "raw_bodies_printed": False,
                    "raw_session_hashes_printed": False,
                }
            )
            return 1

        if missing_columns:
            _emit_cli_json(
                {
                    "schema_version": PRIVATE_SPOOL_INGEST_SCHEMA_VERSION,
                    "status": "schema_migration_required",
                    "reason_code": REASON_SCHEMA_PROVENANCE_COLUMNS_MISSING,
                    "missing_columns": missing_columns,
                    "required_action": "Run neuron-knowledge pg-schema-apply --execute before running couchdb-private-spool-ingest.",
                    "mutation_performed": False,
                    "raw_paths_printed": False,
                    "raw_bodies_printed": False,
                    "raw_session_hashes_printed": False,
                }
            )
            return 2

        results: list[PrivateSpoolSessionIngestResult] = []

        def _failed_result(
            sid_value: str, code: str
        ) -> PrivateSpoolSessionIngestResult:
            return PrivateSpoolSessionIngestResult(
                session_id_hash=sid_value,
                status="failed",
                reason_code=code,
                roleless_body_policy=ingestor.roleless_body_policy,
                max_body_bytes=ingestor.max_body_bytes,
                storage_max_bytes=ingestor.storage_max_bytes,
                max_session_body_bytes=ingestor.max_session_body_bytes,
                dry_run=bool(args.dry_run),
                mutation_performed=False,
                reason_counts={code: 1},
            )

        pg_reconnect_reason: str | None = None
        for sid in session_hashes:
            if pg_reconnect_reason is not None:
                results.append(_failed_result(sid, pg_reconnect_reason))
                continue
            try:
                result = ingestor.ingest_session(sid, dry_run=bool(args.dry_run))
                if owned_pg_conn is not None:
                    owned_pg_conn.commit()
                results.append(result)
            except Exception as exc:
                err_code = type(exc).__name__
                reconnect = False
                if owned_pg_conn is not None:
                    try:
                        owned_pg_conn.rollback()
                    except Exception:
                        reconnect = True
                    if getattr(owned_pg_conn, "closed", False) or getattr(
                        owned_pg_conn, "broken", False
                    ):
                        reconnect = True
                if reconnect:
                    # The failed session's commit outcome is unknown: report
                    # it as failed without retrying, keep prior commits, and
                    # continue on a fresh connection for later sessions.
                    new_conn = None
                    try:
                        try:
                            owned_pg_conn.close()
                        except Exception:
                            pass
                        import psycopg
                        from psycopg.rows import dict_row
                        from ..postgres_store.pgvector_store import (
                            PgVectorStore as _PgVectorStore,
                        )

                        new_conn = psycopg.connect(dsn, row_factory=dict_row)
                        new_pg_store = _PgVectorStore(connection=new_conn)
                        new_ingestor = CouchDBPrivateSpoolIngestor(
                            source_store=resolved_source,
                            pg_store=new_pg_store,
                            use_index=str(args.couchdb_index),
                            max_body_bytes=int(args.max_body_bytes),
                            storage_max_bytes=int(args.storage_max_bytes),
                            max_session_body_bytes=int(args.max_session_body_bytes),
                            roleless_body_policy=str(args.roleless_body_policy),
                            outbox_mode=str(args.outbox_mode),
                        )
                        owned_pg_conn = new_conn
                        resolved_pg = new_pg_store
                        ingestor = new_ingestor
                    except Exception as reconnect_exc:
                        pg_reconnect_reason = type(reconnect_exc).__name__
                        if new_conn is not None:
                            try:
                                new_conn.close()
                            except Exception:
                                pass
                        owned_pg_conn = None
                results.append(_failed_result(sid, err_code))

        status_counts = Counter(result.status for result in results)
        reason_counts: Counter[str] = Counter()
        for result in results:
            if result.reason_counts:
                reason_counts.update(result.reason_counts)
            elif result.reason_code:
                reason_counts[result.reason_code] += 1

        failed_count = status_counts.get("failed", 0)
        if failed_count:
            report_status = "failed" if failed_count == len(results) else "partial_or_failed"
            exit_code = 1
        elif status_counts.get("rejected"):
            report_status = "partial_or_rejected"
            exit_code = 0
        else:
            report_status = "ok"
            exit_code = 0

        report = {
            "schema_version": PRIVATE_SPOOL_INGEST_SCHEMA_VERSION,
            "status": report_status,
            "dry_run": bool(args.dry_run),
            "mutation_performed": any(result.mutation_performed for result in results),
            "max_body_bytes": ingestor.max_body_bytes,
            "sessions_requested": len(results),
            "session_status_counts": dict(sorted(status_counts.items())),
            "chunks_examined": sum(result.chunks_examined for result in results),
            "chunks_ingested": sum(result.chunks_ingested for result in results),
            "chunks_oversized_split": sum(result.chunks_oversized_split for result in results),
            "chunks_oversized_routed": sum(result.chunks_oversized_routed for result in results),
            "chunks_duplicate": sum(result.chunks_duplicate for result in results),
            "chunks_skipped": sum(result.chunks_skipped for result in results),
            "chunks_rejected": sum(result.chunks_rejected for result in results),
            "reason_counts": dict(sorted(reason_counts.items())),
            "raw_paths_printed": False,
            "raw_bodies_printed": False,
            "raw_session_hashes_printed": False,
        }
        _emit_cli_json(report)
        return exit_code
    finally:
        if owned_pg_conn is not None:
            try:
                owned_pg_conn.close()
            except Exception:
                pass


__all__ = [
    "CHUNK_META_FIELDS",
    "CHUNK_QUERY_FIELDS",
    "CouchDBPrivateSpoolIngestor",
    "DEFAULT_MAX_BODY_BYTES",
    "DEFAULT_MAX_SESSION_BODY_BYTES",
    "DEFAULT_SESSION_CHUNK_PAGE_SIZE",
    "DEFAULT_STORAGE_MAX_BYTES",
    "PRIVATE_SPOOL_INGEST_SCHEMA_VERSION",
    "PRIVATE_SPOOL_SESSION_INDEX",
    "PRIVATE_SPOOL_SOURCE_STATUS",
    "PrivateSpoolChunkOutcome",
    "PrivateSpoolSessionIngestResult",
    "REASON_ACTIVE_SOURCE_REVISION_PRESENT",
    "REASON_BODY_EMPTY",
    "REASON_BODY_OVERSIZED_EXCEEDS_LIMIT",
    "REASON_BOUNDED_READER_UNAVAILABLE",
    "REASON_CHUNK_DOCUMENT_INVALID",
    "REASON_CHUNK_SOURCE_STATUS_EXCLUDED",
    "REASON_CHUNK_VERIFIED_LOCATOR_PRESENT",
    "REASON_CONTENT_HASH_MISMATCH",
    "REASON_CONTENT_HASH_MISSING",
    "REASON_DUPLICATE_CONTENT_HASH",
    "REASON_DUPLICATE_PROVENANCE_MISMATCH",
    "REASON_INCONSISTENT_HERMES_PROJECT_SCOPE",
    "REASON_INVALID_SESSION_ID_HASH",
    "REASON_INVALID_TEXT_NUL",
    "REASON_MULTIPLE_CHUNK_REJECTIONS",
    "REASON_MULTIPLE_CHUNK_SKIPS",
    "REASON_NO_CONVERSATION_CHUNKS",
    "REASON_OVERSIZED_HANDLER_FAILED",
    "REASON_OVERSIZED_HANDLER_ROUTED",
    "REASON_OVERSIZED_SPLIT_APPLIED",
    "REASON_PG_CHUNK_IDENTITY_CONFLICT",
    "REASON_REDACTION_LEAK_BLOCKED",
    "REASON_ROLE_LINES_MISSING",
    "REASON_ROLE_LINES_MISSING_INDEXED",
    "REASON_SCHEMA_PROVENANCE_COLUMNS_MISSING",
    "REASON_SESSION_BODY_BUDGET_EXCEEDED",
    "REASON_SESSION_NOT_FOUND",
    "REASON_SESSION_NOT_PRIVATE_SPOOL_ONLY",
    "REASON_SESSION_SCOPE_INVALID",
    "REASON_SESSION_SOURCE_STATUS_EXCLUDED",
    "REASON_VERIFIED_LOCATOR_PRESENT",
    "ROLELESS_BODY_POLICY_EXCLUDE",
    "ROLELESS_BODY_POLICY_INDEX",
    "SESSION_QUERY_FIELDS",
    "VALID_OUTBOX_MODES",
    "VALID_ROLELESS_BODY_POLICIES",
    "derive_private_spool_pg_chunk_id",
    "has_dialogue_role_lines",
    "ingest_private_spool_session_from_couchdb",
    "main",
]
