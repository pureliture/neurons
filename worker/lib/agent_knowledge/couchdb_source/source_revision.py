"""Immutable, session-scoped source-revision activation and resolution.

Legacy CouchDB source documents retain their deterministic ids.  A revision adds
immutable member records and one immutable manifest, then moves a separate
active-pointer with a single compare-and-swap.  Once that pointer exists,
resolution never broadens back to a session-wide query: a missing or changed
control/source document is an explicit fail-closed error.
"""

from __future__ import annotations

import os
import copy
import json
import re
import time
import threading
from dataclasses import dataclass, field
from typing import Callable, Iterable, Iterator, Mapping

from . import document_model as dm
from .couchdb_currentness_stream import (
    CurrentnessStreamBudgetExceeded,
    CurrentnessStreamInvalid,
)
from .source_store import (
    SESSION_QUERY_MAX_PAGE_SIZE,
    CouchDBSourceStore,
    SourceStoreConflict,
    SourceStoreError,
)


# Process-wide cap on concurrent legacy session scans. A cold pod startup used to
# fan out one scan per in-flight message (up to WORKER_CONCURRENCY), saturating
# CouchDB for minutes and producing a 3-4 minute zero-progress window. Serialising
# the scans through this semaphore keeps CouchDB responsive while only adding a
# bounded queueing delay to genuinely cold sessions.
_LEGACY_SCAN_CONCURRENCY = max(
    1, int(os.environ.get("SOURCE_REVISION_LEGACY_SCAN_CONCURRENCY", "4"))
)
_LEGACY_SCAN_SEMAPHORE = threading.Semaphore(_LEGACY_SCAN_CONCURRENCY)

_SOURCE_MEMBER_TYPES = frozenset(
    {
        dm.SourceDocType.TRANSCRIPT_SESSION,
        dm.SourceDocType.CONVERSATION_CHUNK,
        dm.SourceDocType.TOOL_EVIDENCE_BUNDLE,
    }
)
_BODY_MATERIAL_DOC_TYPES = (
    dm.SourceDocType.CONVERSATION_CHUNK,
    dm.SourceDocType.TOOL_EVIDENCE_BUNDLE,
)
# A terminal, redaction-safe classification: a hashless bundle with no body is
# excluded as one document; it never fails its whole session.
METADATA_ONLY_BUNDLE_EXCLUSION = "excluded_metadata_only_bundle"
# Bounded metadata scans never project ``body``; these body-derived fields are
# the observable proxy that a bundle actually carries material.
_BUNDLE_MATERIAL_FIELDS = (
    "part_index",
    "part_count",
    "evidence_index_start",
    "evidence_index_end",
)
_PROVENANCE_HASH_KEYS = frozenset(
    {"source_snapshot_hash", "predecessor_manifest_hash"}
)
_PROVENANCE_VERSION_KEYS = frozenset({"parser_version", "chunker_version"})
_PROVENANCE_KEYS = _PROVENANCE_HASH_KEYS | _PROVENANCE_VERSION_KEYS
_SAFE_PROVENANCE_VERSION = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:+-]{0,127}")
_SOURCE_SNAPSHOT_SCHEMA_VERSION = "couchdb_source_revision_snapshot.v1"
_SOURCE_SNAPSHOT_ORIGIN_ID = "source_snapshot_origin_id"
_SOURCE_SNAPSHOT_SCOPE = "source_snapshot_scope"

# Currentness scans retain at most one CouchDB page within a 512 KiB cap, plus
# 8,192 compact rows (4 MiB encoded). Metadata-only scans (member/pointer rows)
# use 100 rows/page: an 8-row page needed ~560 _find requests / 263s for a
# 4,474-member session and stalled the bulk lane. Full-document scans
# (`fields=None`, active/legacy source bodies) must stay at 8 rows: a 100-row
# page of 32 KiB bodies is ~3.3 MiB and fails closed with page-bytes-exceeded.
SOURCE_CURRENTNESS_METADATA_PAGE_SIZE = 100
# A 2,048-row legacy _find page timed out in the deployed pod after source
# documents grew; 256 is the previously proven bound for these scans.
LEGACY_SOURCE_SCAN_PAGE_SIZE = 256
LEGACY_SCAN_SELECTOR_MAX_SESSIONS = 512
SOURCE_CURRENTNESS_FULL_DOCUMENT_PAGE_SIZE = 8
SOURCE_CURRENTNESS_MAX_PAGE_BYTES = 512 * 1024
SOURCE_CURRENTNESS_MAX_COMPACT_BYTES = 8 * 1024 * 1024


def currentness_page_bytes() -> int:
    override = os.environ.get("NEURON_SOURCE_CURRENTNESS_MAX_PAGE_BYTES")
    return max(1, int(override or SOURCE_CURRENTNESS_MAX_PAGE_BYTES))


def currentness_compact_bytes() -> int:
    override = os.environ.get("NEURON_SOURCE_CURRENTNESS_MAX_COMPACT_BYTES")
    return max(1, int(override or SOURCE_CURRENTNESS_MAX_COMPACT_BYTES))


# Global cap for one bulk legacy scan: per-session budgets bound a single
# session, but components_by_session would otherwise retain every session's
# components until all three phases finish. Sessions past the cap are omitted
# so callers fall back to the per-session resolver.
LEGACY_SCAN_MAX_TOTAL_COMPACT_BYTES = 64 * 1024 * 1024


def legacy_scan_max_total_compact_bytes() -> int:
    override = os.environ.get("NEURON_LEGACY_SCAN_MAX_TOTAL_COMPACT_BYTES")
    return max(1, int(override or LEGACY_SCAN_MAX_TOTAL_COMPACT_BYTES))

SOURCE_CURRENTNESS_MAX_ROWS = 8_192

SOURCE_CURRENTNESS_MAX_MANIFEST_BYTES = 10 * 1024 * 1024
SOURCE_CURRENTNESS_MAX_MANIFEST_MEMBERS = 8_192
SOURCE_CURRENTNESS_MAX_POINTER_BYTES = 64 * 1024
SOURCE_CURRENTNESS_MAX_RETRIES = 1


class SourceRevisionResolutionError(SourceStoreError):
    """An active source revision cannot be proven complete and unchanged.

    ``reason_code`` names the failed contract check with a closed identifier.
    It stays empty where no specific check is named, so callers that fall back
    to the exception class name keep their existing reason.
    """

    def __init__(self, message: str, *, reason_code: str = "") -> None:
        super().__init__(message)
        self.reason_code = str(reason_code)


class SourceRevisionMetadataOnlyBundleExclusion(SourceRevisionResolutionError):
    """A hashless, bodyless bundle is terminally excluded as one document."""

    code = METADATA_ONLY_BUNDLE_EXCLUSION


class SourceRevisionCurrentnessLimitError(SourceRevisionResolutionError):
    """A currentness scan exceeded a hard memory bound and must remain pending."""

    code = "source_revision_currentness_limit_exceeded"

    def __init__(self, message: str, *, reason_code: str | None = None):
        super().__init__(message)
        self.reason_code = reason_code or self.code


class SourceRevisionSnapshotChangedError(SourceRevisionResolutionError):
    """A paged currentness scan observed a changing CouchDB database snapshot."""

    code = "source_revision_snapshot_changed_retry"


class SourceRevisionDeferredBudget(Exception):
    """A session exceeds the per-cycle read budget or wall-clock deadline.

    This is a scheduling signal, not a data error: the source revision is left
    untouched, nothing partial is returned, and the caller must retry the same
    session in a later cycle with an escalated budget instead of dropping it.
    ``members_read`` reports verified members, so retries stay resumable.
    """

    def __init__(
        self,
        message: str,
        *,
        reason_code: str,
        session_id_hash: str = "",
        members_total: int = 0,
        members_read: int = 0,
    ):
        super().__init__(message)
        self.reason_code = str(reason_code)
        self.session_id_hash = str(session_id_hash)
        self.members_total = int(members_total)
        self.members_read = int(members_read)


@dataclass(frozen=True)
class ResolvedSourceRevision:
    """The only source set an integration caller may materialize or project."""

    session_id_hash: str
    sessions: tuple[dict, ...]
    conversation_chunks: tuple[dict, ...]
    tool_evidence_bundles: tuple[dict, ...]
    source_hash: str
    manifest_id: str | None
    is_legacy_unpinned: bool
    excluded_document_counts: Mapping[str, int] = field(default_factory=dict)


class SourceResolutionMemo:
    """Request-scoped reuse of one session's resolved source.

    Entries live only for the caller's request. A cached revision is a snapshot:
    pinned entries carry the live pointer ``_rev``; unpinned entries carry the
    database update-sequence fence. :meth:`observe_pointer` and
    :meth:`observe_fence` drop entries whose token moved, and
    :meth:`observe_write` reads both after a local source write. There is no
    negative caching.
    """

    __slots__ = ("_entries", "_source_hashes", "_metadata_entries")

    def __init__(self) -> None:
        self._entries: dict[str, tuple[tuple[str, str], ResolvedSourceRevision]] = {}
        self._source_hashes: dict[str, tuple[tuple[str, str], str]] = {}
        self._metadata_entries: dict[str, tuple[tuple[str, str], ResolvedSourceRevision]] = {}

    @staticmethod
    def _source_change_fence(store: CouchDBSourceStore) -> str:
        reader = getattr(store, "read_change_sequence", None)
        if not callable(reader):
            return ""
        try:
            return str(reader())
        except Exception:
            return ""

    @staticmethod
    def _pointer_token(pointer: Mapping[str, object] | None) -> tuple[str, str]:
        if pointer is None:
            return ("pointer", "")
        return ("pointer", str(pointer.get("_rev") or ""))

    @staticmethod
    def _fence_token(fence: str) -> tuple[str, str]:
        return ("fence", str(fence)) if fence else ("none", "")

    @classmethod
    def _entry_token(
        cls,
        pointer: Mapping[str, object] | None,
        fence: str = "",
    ) -> tuple[str, str]:
        if pointer is not None:
            return cls._pointer_token(pointer)
        return cls._fence_token(fence)

    def get(self, session_id_hash: str) -> ResolvedSourceRevision | None:
        entry = self._entries.get(str(session_id_hash))
        return entry[1] if entry is not None else None

    def get_metadata(self, session_id_hash: str) -> ResolvedSourceRevision | None:
        entry = self._metadata_entries.get(str(session_id_hash))
        return entry[1] if entry is not None else None

    def get_source_hash(self, session_id_hash: str) -> str | None:
        entry = self._source_hashes.get(str(session_id_hash))
        return entry[1] if entry is not None else None

    def remember_source_hash(
        self,
        session_id_hash: str,
        source_hash: str,
        *,
        pointer: Mapping[str, object] | None = None,
        fence: str = "",
    ) -> None:
        # Hash-only callers never retain source bodies in the request memo.
        self._source_hashes[str(session_id_hash)] = (
            self._entry_token(pointer, fence),
            str(source_hash),
        )

    def remember(
        self,
        resolved: ResolvedSourceRevision,
        *,
        pointer: Mapping[str, object] | None = None,
        fence: str = "",
    ) -> None:
        self._entries[str(resolved.session_id_hash)] = (
            self._entry_token(pointer, fence),
            resolved,
        )

    def remember_metadata(
        self,
        resolved: ResolvedSourceRevision,
        *,
        pointer: Mapping[str, object] | None = None,
        fence: str = "",
    ) -> None:
        self._metadata_entries[str(resolved.session_id_hash)] = (
            self._entry_token(pointer, fence),
            resolved,
        )

    def invalidate(self, session_id_hash: str) -> None:
        key = str(session_id_hash)
        self._entries.pop(key, None)
        self._source_hashes.pop(key, None)
        self._metadata_entries.pop(key, None)

    def observe_pointer(
        self,
        session_id_hash: str,
        pointer: Mapping[str, object] | None,
    ) -> bool:
        """Drop stale pointer entries and all legacy entries on activation."""

        key = str(session_id_hash)
        token = self._pointer_token(pointer)
        dropped = False
        for entries in (self._entries, self._source_hashes, self._metadata_entries):
            entry = entries.get(key)
            if entry is None:
                continue
            kind, value = entry[0]
            stale = value != token[1] if kind == "pointer" else pointer is not None
            if stale:
                entries.pop(key, None)
                dropped = True
        return dropped

    def observe_fence(self, session_id_hash: str, fence: str) -> bool:
        """Drop legacy entries not proven current by the update-seq fence.

        An unreadable fence (empty) drops every legacy entry (``fence`` and
        ``none`` kinds): without a readable watermark a legacy snapshot can
        never be proven current, matching the fail-closed path in
        :meth:`observe_write`. A readable fence drops ``none`` entries and
        entries whose fence moved. Pointer entries and matching-fence
        entries are preserved.
        """

        key = str(session_id_hash)
        expected = str(fence)
        dropped = False
        for entries in (self._entries, self._source_hashes, self._metadata_entries):
            entry = entries.get(key)
            if entry is None:
                continue
            kind, value = entry[0]
            if kind == "pointer":
                continue
            if not expected or kind == "none" or value != expected:
                entries.pop(key, None)
                dropped = True
        return dropped

    def observe_write(self, session_id_hash: str, store: CouchDBSourceStore) -> bool:
        """Observe both tokens after a local write; fail closed without a fence."""

        key = str(session_id_hash)
        try:
            pointer = store.get(dm.active_source_revision_pointer_doc_id(session_id_hash))
        except Exception:
            self.invalidate(key)
            return True
        dropped = self.observe_pointer(key, pointer)
        fence = self._source_change_fence(store)
        if not fence and pointer is None:
            self.invalidate(key)
            return True
        return self.observe_fence(key, fence) or dropped


def _canonical_hash(value: Mapping[str, object] | list[object]) -> str:
    return dm.sha256_hash(
        json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":"))
    )


def _source_document_hash(document: Mapping[str, object]) -> str:
    """Hash all public-safe source fields while excluding CouchDB bookkeeping."""

    payload = {
        str(key): value
        for key, value in document.items()
        if key not in {"_rev", "idempotency_key", "payload_hash", "envelope_fingerprint"}
    }
    return _canonical_hash(payload)


def _material_identity(document: Mapping[str, object]) -> tuple[str, str]:
    for field in ("content_hash", "coverage_hash", "source_hash"):
        value = str(document.get(field) or "")
        if value:
            dm.assert_hash_like(field, value)
            return field, value
    return "document_hash", _source_document_hash(document)


def _revision_fingerprint(document: Mapping[str, object], *, material_hash_field: str) -> str:
    candidate = dict(document)
    if material_hash_field == "document_hash":
        candidate[material_hash_field] = _source_document_hash(document)
    return dm.build_source_revision_token(
        candidate,
        material_hash_field=material_hash_field,
    )


def _source_member_descriptor(document: Mapping[str, object], *, session_id_hash: str) -> dict:
    doc_id = str(document.get("_id") or "")
    doc_type = str(document.get("doc_type") or "")
    if not doc_id or doc_type not in _SOURCE_MEMBER_TYPES:
        raise SourceRevisionResolutionError(
            "source revision member contract is invalid",
            reason_code="source_member_contract_invalid",
        )
    if str(document.get("session_id_hash") or "") != session_id_hash:
        raise SourceRevisionResolutionError(
            "source revision member session does not match",
            reason_code="source_member_session_mismatch",
        )

    try:
        material_hash_field, material_hash = _material_identity(document)
        member_revision_hash = _revision_fingerprint(
            document, material_hash_field=material_hash_field
        )
        source_document_hash = _source_document_hash(document)
    except (TypeError, ValueError) as exc:
        raise SourceRevisionResolutionError(
            "source revision member material is invalid",
            reason_code="source_member_material_invalid",
        ) from exc

    return {
        "source_document_id": doc_id,
        "source_doc_type": doc_type,
        "material_hash_field": material_hash_field,
        "material_hash": material_hash,
        "member_revision_hash": member_revision_hash,
        "source_document_hash": source_document_hash,
    }


def _source_member_descriptor_from_streamed_document(
    document: Mapping[str, object],
    *,
    session_id_hash: str,
) -> dict:
    """Build the identical descriptor from bounded canonical-stream fields.

    The stream carries only scalar descriptor inputs plus the canonical hash of
    the complete public document. It never trusts a metadata-only substitute
    for that hash: every body/provenance byte is covered by the streamed
    canonical serialization.
    """

    doc_id = str(document.get("_id") or "")
    doc_type = str(document.get("doc_type") or "")
    if not doc_id or doc_type not in _SOURCE_MEMBER_TYPES:
        raise SourceRevisionResolutionError(
            "source revision member contract is invalid",
            reason_code="source_member_contract_invalid",
        )
    if str(document.get("session_id_hash") or "") != session_id_hash:
        raise SourceRevisionResolutionError(
            "source revision member session does not match",
            reason_code="source_member_session_mismatch",
        )

    source_document_hash = str(document.get("__source_document_hash") or "")
    if not source_document_hash:
        raise SourceRevisionResolutionError(
            "source revision canonical stream hash is missing",
            reason_code="source_stream_hash_missing",
        )

    try:
        dm.assert_hash_like("source_document_hash", source_document_hash)
        material_hash_field = "document_hash"
        material_hash = ""
        for field in ("content_hash", "coverage_hash", "source_hash"):
            value = str(document.get(field) or "")
            if value:
                dm.assert_hash_like(field, value)
                material_hash_field = field
                material_hash = value
                break
        if material_hash_field == "document_hash":
            material_hash = source_document_hash
        token_candidate = dict(document)
        token_candidate[material_hash_field] = material_hash
        member_revision_hash = dm.build_source_revision_token(
            token_candidate,
            material_hash_field=material_hash_field,
        )
    except (TypeError, ValueError) as exc:
        raise SourceRevisionResolutionError(
            "source revision member material is invalid",
            reason_code="source_member_material_invalid",
        ) from exc

    return {
        "source_document_id": doc_id,
        "source_doc_type": doc_type,
        "material_hash_field": material_hash_field,
        "material_hash": material_hash,
        "member_revision_hash": member_revision_hash,
        "source_document_hash": source_document_hash,
    }


def _source_revision(descriptors: Iterable[Mapping[str, object]]) -> str:
    return _canonical_hash(
        {
            "schema_version": "couchdb_session_source_revision.v1",
            "members": sorted(
                (dict(item) for item in descriptors),
                key=lambda item: str(item["source_document_id"]),
            ),
        }
    )


def _source_document_set_revision(
    documents: Iterable[Mapping[str, object]],
    *,
    session_id_hash: str,
) -> str:
    """Fingerprint exact member identities and content for an activation input."""

    try:
        return _source_revision(
            _source_member_descriptor(document, session_id_hash=session_id_hash)
            for document in documents
        )
    except (SourceRevisionResolutionError, TypeError, ValueError) as exc:
        raise SourceStoreConflict("source revision source contract is invalid") from exc


def source_document_set_revision(
    *,
    documents: Iterable[Mapping[str, object]],
    session_id_hash: str,
) -> str:
    """Return the deterministic origin-set revision used by generic snapshots."""

    return _source_document_set_revision(
        documents,
        session_id_hash=session_id_hash,
    )


def _source_snapshot_scope(
    *,
    documents: Iterable[Mapping[str, object]],
    source_snapshot_hash: str,
) -> str:
    """Bind immutable snapshot ids to one verified origin document set."""

    dm.assert_hash_like("source_snapshot_hash", source_snapshot_hash)
    return _canonical_hash(
        {
            "source_snapshot_hash": source_snapshot_hash,
            "documents": [
                {
                    str(key): value
                    for key, value in document.items()
                    if key not in {"_id", "_rev", "idempotency_key", "payload_hash", "envelope_fingerprint"}
                }
                for document in documents
            ],
        }
    )


def _revision_scoped_source_document_id(
    *,
    document: Mapping[str, object],
    source_scope: str,
    scope_kind: str,
) -> str:
    doc_type = str(document.get("doc_type") or "")
    session_id_hash = str(document.get("session_id_hash") or "")
    origin_id = str(document.get("_id") or "")
    dm.assert_hash_like("session_id_hash", session_id_hash)
    dm.assert_hash_like("source_scope", source_scope)
    if doc_type not in _SOURCE_MEMBER_TYPES or not origin_id:
        raise ValueError("source revision snapshot document contract is invalid")
    return ":".join(
        (
            doc_type,
            scope_kind,
            session_id_hash.removeprefix("sha256:"),
            source_scope.removeprefix("sha256:"),
            dm.sha256_hash(origin_id).removeprefix("sha256:"),
        )
    )


def build_revision_scoped_source_documents(
    *,
    documents: Iterable[Mapping[str, object]],
    source_snapshot_hash: str,
    scope_kind: str = "snapshot",
) -> list[dict]:
    """Build immutable, revision-scoped copies of one source-document set.

    ``scope_kind='current'`` preserves the established corrective Codex import
    shape. The default marks ordinary activation copies with their mutable
    origin id so future successors can resnapshot origins rather than nesting
    active copy ids.
    """

    if scope_kind not in {"snapshot", "current"}:
        raise ValueError("source revision snapshot scope kind is invalid")
    origins = [copy.deepcopy(dict(document)) for document in documents]
    if scope_kind == "snapshot":
        # The generic helper is reused by ingress and repair paths that may
        # supply equivalent allowlists in different orders. Keep one source
        # set on one deterministic copy-id scope so an exact duplicate never
        # rotates the pointer merely because its caller ordered ids differently.
        origins.sort(key=lambda document: str(document.get("_id") or ""))
    source_scope = _source_snapshot_scope(
        documents=origins,
        source_snapshot_hash=source_snapshot_hash,
    )
    staged: list[dict] = []
    for origin in origins:
        origin_id = str(origin.get("_id") or "")
        staged_document = dict(origin)
        staged_document.pop("_rev", None)
        staged_document.pop("idempotency_key", None)
        staged_document.pop("payload_hash", None)
        staged_document["_id"] = _revision_scoped_source_document_id(
            document=origin,
            source_scope=source_scope,
            scope_kind=scope_kind,
        )
        if scope_kind == "current":
            staged_document["current_source_scope"] = source_scope
            staged_document["supersedes_source_document_hash"] = dm.sha256_hash(origin_id)
        else:
            staged_document.update(
                {
                    "source_snapshot_schema_version": _SOURCE_SNAPSHOT_SCHEMA_VERSION,
                    _SOURCE_SNAPSHOT_SCOPE: source_scope,
                    _SOURCE_SNAPSHOT_ORIGIN_ID: origin_id,
                }
            )
        staged.append(staged_document)
    return staged


def _is_revision_snapshot_copy(document: Mapping[str, object]) -> bool:
    return (
        str(document.get("source_snapshot_schema_version") or "")
        == _SOURCE_SNAPSHOT_SCHEMA_VERSION
    )


def _is_current_source_copy(document: Mapping[str, object]) -> bool:
    source_scope = str(document.get("current_source_scope") or "")
    superseded_id_hash = str(document.get("supersedes_source_document_hash") or "")
    try:
        dm.assert_hash_like("current_source_scope", source_scope)
        dm.assert_hash_like("supersedes_source_document_hash", superseded_id_hash)
    except ValueError:
        return False
    return True


def _is_immutable_source_copy(document: Mapping[str, object]) -> bool:
    return _is_revision_snapshot_copy(document) or _is_current_source_copy(document)


def _source_document_logical_identity(document: Mapping[str, object]) -> str:
    """Return the stable origin identity shared by raw and corrective copies.

    A corrective ``current`` copy has no raw origin id.  Its
    ``supersedes_source_document_hash`` is the hash of that id and must take
    precedence even when a later generic snapshot wraps the corrective copy.
    """

    current_scope = document.get("current_source_scope")
    superseded_id_hash = document.get("supersedes_source_document_hash")
    if current_scope is not None or superseded_id_hash is not None:
        try:
            dm.assert_hash_like("current_source_scope", str(current_scope or ""))
            dm.assert_hash_like(
                "supersedes_source_document_hash", str(superseded_id_hash or "")
            )
        except ValueError as exc:
            raise SourceRevisionResolutionError(
                "source revision current copy logical identity is invalid"
            ) from exc
        return str(superseded_id_hash)

    origin_id = str(document.get(_SOURCE_SNAPSHOT_ORIGIN_ID) or document.get("_id") or "")
    if not origin_id:
        raise SourceRevisionResolutionError("source revision logical identity is invalid")
    return dm.sha256_hash(origin_id)


def _snapshot_source_documents(
    *,
    documents: Iterable[Mapping[str, object]],
    session_id_hash: str,
) -> list[dict]:
    """Return one immutable source set without nested snapshot copies."""

    source_documents = [copy.deepcopy(dict(document)) for document in documents]
    generic_snapshots = [
        document for document in source_documents if _is_revision_snapshot_copy(document)
    ]
    if generic_snapshots:
        if len(generic_snapshots) != len(source_documents):
            raise SourceStoreConflict("source revision snapshot input mixes active copies and origins")
        for document in generic_snapshots:
            origin_id = str(document.get(_SOURCE_SNAPSHOT_ORIGIN_ID) or "")
            source_scope = str(document.get(_SOURCE_SNAPSHOT_SCOPE) or "")
            if not origin_id:
                raise SourceStoreConflict("source revision snapshot origin is invalid")
            try:
                dm.assert_hash_like("source_snapshot_scope", source_scope)
            except ValueError as exc:
                raise SourceStoreConflict("source revision snapshot origin is invalid") from exc
        return source_documents
    if source_documents and all(_is_current_source_copy(document) for document in source_documents):
        # Corrective Codex imports already write a revision-scoped immutable
        # source set. Retain those established ids exactly on replay.
        return source_documents
    return build_revision_scoped_source_documents(
        documents=source_documents,
        source_snapshot_hash=_source_document_set_revision(
            source_documents,
            session_id_hash=session_id_hash,
        ),
    )


def active_source_origin_document_ids(
    active_revision: ResolvedSourceRevision,
) -> tuple[str, ...]:
    """Recover current mutable origin ids for one active source revision.

    Generic activation snapshots keep this mapping explicitly. Established
    corrective ``current`` documents predate that field and intentionally use
    their own immutable ids as the next successor's origins.
    """

    if not isinstance(active_revision, ResolvedSourceRevision):
        raise SourceRevisionResolutionError("active source revision is invalid")
    origin_ids: list[str] = []
    for document in (
        *active_revision.sessions,
        *active_revision.conversation_chunks,
        *active_revision.tool_evidence_bundles,
    ):
        origin_id = (
            str(document.get(_SOURCE_SNAPSHOT_ORIGIN_ID) or "")
            if _is_revision_snapshot_copy(document)
            else str(document.get("_id") or "")
        )
        if not origin_id or origin_id in origin_ids:
            raise SourceRevisionResolutionError("active source revision origins are invalid")
        origin_ids.append(origin_id)
    return tuple(origin_ids)



def _active_revision_origins_unchanged(
    *,
    active_revision: ResolvedSourceRevision,
    store: CouchDBSourceStore,
) -> bool:
    """Return true when mutable origins still match a verified active revision.

    Generic snapshots copy mutable origin documents. A redelivery may skip
    restaging only after proving that none of those origins drifted; otherwise
    the ordinary activation path must resnapshot the drifted origin set. The
    comparison uses the same member descriptor identity as activation, while
    avoiding immutable copy/member writes for the unchanged case.

    The scan is a composite of independent GETs, not an atomic CouchDB
    snapshot. It relies on the store write-guard invariant: a supported write
    whose guard check runs while this revision is active cannot mutate its
    immutable member copies or their mutable origins, and additive writes
    outside the allowlist cannot enter this comparison. The guard is not a
    distributed transaction, so direct CouchDB mutation and writes already
    past the preflight when activation publishes remain outside that
    invariant. The scan alone still does not fence concurrent supersession,
    so callers must recheck the live pointer after secondary reconciliation
    before reporting success.
    """

    if not isinstance(active_revision, ResolvedSourceRevision):
        raise SourceRevisionResolutionError("active source revision is invalid")
    active_documents = [
        dict(document)
        for document in (
            *active_revision.sessions,
            *active_revision.conversation_chunks,
            *active_revision.tool_evidence_bundles,
        )
    ]
    if not active_documents:
        raise SourceRevisionResolutionError("active source revision origins are invalid")
    if all(_is_current_source_copy(document) for document in active_documents):
        return True
    if not all(_is_revision_snapshot_copy(document) for document in active_documents):
        return False

    origin_ids = active_source_origin_document_ids(active_revision)
    current_documents = _load_allowlisted_documents(
        store=store,
        session_id_hash=active_revision.session_id_hash,
        source_document_ids=origin_ids,
    )
    expected_documents: list[dict] = []
    for document in active_documents:
        restored = copy.deepcopy(document)
        origin_id = str(document.get(_SOURCE_SNAPSHOT_ORIGIN_ID) or "")
        if not origin_id:
            raise SourceRevisionResolutionError("active source revision origins are invalid")
        restored["_id"] = origin_id
        restored.pop("source_snapshot_schema_version", None)
        restored.pop(_SOURCE_SNAPSHOT_SCOPE, None)
        restored.pop(_SOURCE_SNAPSHOT_ORIGIN_ID, None)
        expected_documents.append(restored)

    def descriptors(documents: Iterable[Mapping[str, object]]) -> list[dict]:
        return sorted(
            (
                _source_member_descriptor(
                    document,
                    session_id_hash=active_revision.session_id_hash,
                )
                for document in documents
            ),
            key=lambda descriptor: str(descriptor["source_document_id"]),
        )

    return descriptors(current_documents) == descriptors(expected_documents)


def _validated_immediate_snapshot_origin_id(
    *,
    document: Mapping[str, object],
    store: CouchDBSourceStore,
    session_id_hash: str,
) -> str:
    """Validate and return a generic snapshot member's immediate origin.

    Temporal repair supports the product path where a generic successor wraps
    a raw source document or one established corrective ``current`` copy.
    A generic-over-generic chain is not an active-source contract and must not
    be recursively recovered into a new pointer.
    """

    expected_doc_type = str(document.get("doc_type") or "")
    origin_id = str(document.get(_SOURCE_SNAPSHOT_ORIGIN_ID) or "")
    try:
        dm.assert_hash_like(
            "source_snapshot_scope",
            str(document.get(_SOURCE_SNAPSHOT_SCOPE) or ""),
        )
    except ValueError as exc:
        raise SourceRevisionResolutionError(
            "source revision snapshot origin is invalid"
        ) from exc
    if not origin_id:
        raise SourceRevisionResolutionError("source revision snapshot origin is invalid")
    stored = store.get(origin_id)
    if (
        stored is None
        or str(stored.get("_id") or "") != origin_id
        or str(stored.get("doc_type") or "") != expected_doc_type
        or str(stored.get("session_id_hash") or "") != session_id_hash
    ):
        raise SourceRevisionResolutionError("source revision snapshot origin is unresolvable")
    if _is_revision_snapshot_copy(stored):
        raise SourceRevisionResolutionError("source revision snapshot origin is unsupported")
    return origin_id


def build_temporal_metadata_successor_documents(
    *,
    active_revision: ResolvedSourceRevision,
    store: CouchDBSourceStore,
    source_document_id: str,
    observed_at_start: str,
    observed_at_end: str,
) -> list[dict]:
    """Clone an active revision with one logical source member's time repaired.

    Corrective ``current`` copies intentionally retain their own immutable ids
    and can contain corrected content for a raw source id.  A temporal repair
    must therefore select the active member by that shared logical identity,
    not add the raw document to the successor allowlist.
    """

    if not isinstance(active_revision, ResolvedSourceRevision):
        raise SourceRevisionResolutionError("active source revision is invalid")
    candidate_id = str(source_document_id or "")
    if not candidate_id:
        raise SourceRevisionResolutionError("source revision logical identity is invalid")
    documents = [
        copy.deepcopy(document)
        for document in (
            *active_revision.sessions,
            *active_revision.conversation_chunks,
            *active_revision.tool_evidence_bundles,
        )
    ]
    for document in documents:
        if _is_revision_snapshot_copy(document):
            origin_id = _validated_immediate_snapshot_origin_id(
                document=document,
                store=store,
                session_id_hash=active_revision.session_id_hash,
            )
            document["_id"] = origin_id
            document[_SOURCE_SNAPSHOT_ORIGIN_ID] = origin_id
    matching_documents = [
        document
        for document in documents
        if _source_document_logical_identity(document) == dm.sha256_hash(candidate_id)
    ]
    if (
        len(matching_documents) != 1
        or str(matching_documents[0].get("doc_type") or "")
        != dm.SourceDocType.CONVERSATION_CHUNK
    ):
        raise SourceRevisionResolutionError(
            "active source revision temporal member is not uniquely resolvable"
        )
    matching_documents[0]["observed_at_start"] = str(observed_at_start or "")
    matching_documents[0]["observed_at_end"] = str(observed_at_end or "")
    return build_revision_scoped_source_documents(
        documents=documents,
        source_snapshot_hash=_source_document_set_revision(
            documents,
            session_id_hash=active_revision.session_id_hash,
        ),
    )


def _member_hash(
    *,
    session_id_hash: str,
    source_revision: str,
    descriptor: Mapping[str, object],
    member_id: str,
) -> str:
    return _canonical_hash(
        {
            "session_id_hash": session_id_hash,
            "source_revision": source_revision,
            "member_id": member_id,
            **dict(descriptor),
        }
    )


def _manifest_hash(
    *,
    session_id_hash: str,
    source_revision: str,
    source_hash: str,
    members: Iterable[Mapping[str, object]],
    provenance: Mapping[str, str],
) -> str:
    return _canonical_hash(
        {
            "schema_version": "couchdb_session_source_revision_manifest.v1",
            "session_id_hash": session_id_hash,
            "source_revision": source_revision,
            "source_hash": source_hash,
            "provenance": dict(provenance),
            "members": sorted(
                (dict(item) for item in members), key=lambda item: str(item["member_id"])
            ),
        }
    )


def _assert_material_body_integrity(document: Mapping[str, object]) -> None:
    """Fail closed when a resolved body-bearing member no longer hashes to its content_hash.

    Conversation chunks and tool evidence bundles both store ``content_hash =
    sha256(body)``; a bundle's ``coverage_hash`` covers its member records, not
    the body, so it never substitutes for the body check. Only full documents
    reach here: bounded currentness and the redacted inventory never load
    bodies and compare stored hash metadata by design, so content validation
    is this check at materialize time.
    """

    doc_type = str(document.get("doc_type") or "")
    if doc_type not in _BODY_MATERIAL_DOC_TYPES:
        return
    content_hash = str(document.get("content_hash") or "")
    body = document.get("body")
    if (
        doc_type == dm.SourceDocType.TOOL_EVIDENCE_BUNDLE
        and not content_hash
        and document.get("body") in (None, "")
    ):
        # Only a bodyless legacy/compacted bundle is exempt: a coverage hash may
        # still pin it, but a body with no content hash stays fail-closed.
        return
    if not content_hash:
        raise SourceRevisionResolutionError(
            "active source revision source is missing its material hash",
            reason_code="source_material_hash_missing",
        )
    if not isinstance(body, str) or not body or dm.sha256_hash(body) != content_hash:
        raise SourceRevisionResolutionError(
            "active source revision source body does not match its material hash",
            reason_code="source_body_hash_mismatch",
        )


def _source_hash(documents: Iterable[Mapping[str, object]]) -> str:
    items = list(documents)
    sessions = [item for item in items if item.get("doc_type") == dm.SourceDocType.TRANSCRIPT_SESSION]
    chunks = [item for item in items if item.get("doc_type") == dm.SourceDocType.CONVERSATION_CHUNK]
    bundles = [item for item in items if item.get("doc_type") == dm.SourceDocType.TOOL_EVIDENCE_BUNDLE]
    observed_at_start, observed_at_end = dm.observed_time_bounds(sessions=sessions, chunks=chunks)
    return dm.build_source_hash(
        (str(item.get("content_hash") or "") for item in chunks),
        (str(item.get("coverage_hash") or "") for item in bundles),
        observed_at_start=observed_at_start,
        observed_at_end=observed_at_end,
        conversation_revision_tokens=(
            _revision_fingerprint(item, material_hash_field=_material_identity(item)[0])
            for item in chunks
        ),
        tool_evidence_revision_tokens=(
            _revision_fingerprint(item, material_hash_field=_material_identity(item)[0])
            for item in bundles
        ),
    )


def _resolved_source_hash(documents: Iterable[Mapping[str, object]]) -> str:
    # Keep one reference set of members: an extra list of full bodies would
    # double the request heap before the hash is even computed.
    items = documents if isinstance(documents, (list, tuple)) else list(documents)
    for item in items:
        _assert_material_body_integrity(item)
    try:
        return _source_hash(items)
    except (TypeError, ValueError) as exc:
        raise SourceRevisionResolutionError(
            "active source revision source is invalid",
            reason_code="source_revision_hash_invalid",
        ) from exc


def _control_document_base(
    *,
    doc_id: str,
    doc_type: str,
    session_document: Mapping[str, object],
    session_id_hash: str,
) -> dict:
    return {
        "_id": doc_id,
        "doc_type": doc_type,
        "schema_version": dm.COUCHDB_SOURCE_SCHEMA_VERSION,
        "owner": dm.COUCHDB_SOURCE_OWNER,
        "provider": str(session_document.get("provider") or ""),
        "project": str(session_document.get("project") or ""),
        "session_id_hash": session_id_hash,
        "source_locator_hash": str(session_document.get("source_locator_hash") or ""),
        "redaction_version": str(session_document.get("redaction_version") or ""),
    }


def _validate_provenance(
    provenance: Mapping[str, str] | None,
    *,
    resolution: bool = False,
) -> dict[str, str]:
    """Return only bounded public-safe snapshot and artifact provenance."""

    try:
        if provenance is None:
            return {}
        if not isinstance(provenance, Mapping):
            raise ValueError("provenance must be a mapping")
        if any(not isinstance(key, str) or key not in _PROVENANCE_KEYS for key in provenance):
            raise ValueError("provenance contains an unsupported key")

        normalized: dict[str, str] = {}
        for key in sorted(provenance):
            value = provenance[key]
            if not isinstance(value, str):
                raise ValueError("provenance value must be a string")
            if key in _PROVENANCE_HASH_KEYS:
                dm.assert_hash_like(key, value)
            elif not _SAFE_PROVENANCE_VERSION.fullmatch(value):
                raise ValueError("provenance version is invalid")
            normalized[key] = value
        return normalized
    except (TypeError, ValueError) as exc:
        if resolution:
            raise SourceRevisionResolutionError(
                "active source revision provenance is invalid",
                reason_code="active_source_provenance_invalid",
            ) from exc

        raise SourceStoreConflict("source revision provenance is invalid") from exc


def _emit_progress(progress_callback, done: int, total: int) -> None:
    """Telemetry must never break source resolution."""

    if progress_callback is None:
        return
    try:
        progress_callback(int(done), int(total))
    except Exception:
        return


def _load_legacy_documents(
    *,
    store: CouchDBSourceStore,
    session_id_hash: str,
    progress_callback=None,
    exclusion_counts: dict[str, int] | None = None,
) -> list[dict]:
    with _LEGACY_SCAN_SEMAPHORE:
        return _load_legacy_documents_impl(
            store=store,
            session_id_hash=session_id_hash,
            progress_callback=progress_callback,
            exclusion_counts=exclusion_counts,
        )


def _load_legacy_documents_impl(
    *,
    store: CouchDBSourceStore,
    session_id_hash: str,
    progress_callback=None,
    exclusion_counts: dict[str, int] | None = None,
) -> list[dict]:
    documents: list[dict] = []
    for doc_type in (
        dm.SourceDocType.TRANSCRIPT_SESSION,
        dm.SourceDocType.CONVERSATION_CHUNK,
        dm.SourceDocType.TOOL_EVIDENCE_BUNDLE,
    ):
        base = len(documents)

        def emit_page(done: int, _total: int, *, _base: int = base) -> None:
            _emit_progress(progress_callback, _base + int(done), 0)

        for document in store.find_by_session(
            session_id_hash=session_id_hash,
            doc_type=doc_type,
            progress_callback=emit_page,
        ):
            if _is_immutable_source_copy(document):
                continue
            # Keep the document in the hash preimage: exclusion removes it from
            # projection members, not from the session's source identity.
            reason = _bundle_exclusion_reason(document, full_document=True)
            if reason is not None:
                _record_exclusion(exclusion_counts, reason)
            documents.append(document)
        _emit_progress(progress_callback, len(documents), 0)
    documents.sort(key=lambda document: str(document.get("_id") or ""))
    return documents


# Metadata-only legacy resolution: the delivery path needs the exact source
# hash plus a few scalar fields, never 7k full transcript bodies. Projecting
# these fields with iter_by_session keeps one bounded page resident instead of
# accumulating a whole session in find_by_session/_scan_session.
_LEGACY_METADATA_FIELDS: dict[str, list[str]] = {
    dm.SourceDocType.CONVERSATION_CHUNK: [
        "_id",
        "doc_type",
        "session_id_hash",
        "provider",
        "project",
        "source_locator_hash",
        "content_hash",
        "coverage_hash",
        "source_hash",
        "observed_at_start",
        "observed_at_end",
        "turn_start_index",
        "turn_end_index",
        "part_index",
        "part_count",
        "char_start",
        "char_end",
        "source_snapshot_schema_version",
        _SOURCE_SNAPSHOT_SCOPE,
        _SOURCE_SNAPSHOT_ORIGIN_ID,
        "current_source_scope",
        "supersedes_source_document_hash",
    ],
    dm.SourceDocType.TOOL_EVIDENCE_BUNDLE: [
        "_id",
        "doc_type",
        "session_id_hash",
        "provider",
        "project",
        "source_locator_hash",
        "content_hash",
        "coverage_hash",
        "source_hash",
        "observed_at_start",
        "observed_at_end",
        "part_index",
        "part_count",
        "evidence_index_start",
        "evidence_index_end",
        "source_snapshot_schema_version",
        _SOURCE_SNAPSHOT_SCOPE,
        _SOURCE_SNAPSHOT_ORIGIN_ID,
        "current_source_scope",
        "supersedes_source_document_hash",
    ],
}
_LEGACY_METADATA_SESSION_PAGE_SIZE = 8


def _record_exclusion(counts: dict[str, int] | None, reason: str) -> None:
    if counts is not None:
        counts[reason] = counts.get(reason, 0) + 1


def _is_metadata_only_bundle_stub(
    document: Mapping[str, object], *, full_document: bool = False
) -> bool:
    """True only when a bundle has neither material hash nor any body.

    The bounded metadata projection never returns ``body``, so its
    part/evidence index fields are the observable proxy for a stored body.
    Full documents use the strict empty/null-body proof instead.
    """
    if str(document.get("doc_type") or "") != dm.SourceDocType.TOOL_EVIDENCE_BUNDLE:
        return False
    if _has_material_hash_field(document):
        return False
    if full_document:
        return _is_bodyless_tool_evidence_bundle(document, full_document=True)
    if any(str(document.get(field) or "") for field in _BUNDLE_MATERIAL_FIELDS):
        return False
    return str(document.get("body") or "") == ""


def _bundle_exclusion_reason(
    document: Mapping[str, object], *, full_document: bool = False
) -> str | None:
    """Terminal document-level exclusion code, or None when the document is material."""
    if (
        str(document.get("doc_type") or "") == dm.SourceDocType.TOOL_EVIDENCE_BUNDLE
        and not _has_material_hash_field(document)
        and _is_metadata_only_bundle_stub(document, full_document=full_document)
    ):
        return METADATA_ONLY_BUNDLE_EXCLUSION
    return None


def _require_metadata_material_hash(document: Mapping[str, object]) -> None:
    """Fail closed on unhashed material; typed-exclude a proven metadata stub."""
    if _has_material_hash_field(document):
        return
    if _bundle_exclusion_reason(document) is not None:
        raise SourceRevisionMetadataOnlyBundleExclusion(
            "metadata-only tool evidence bundle is excluded from source members"
        )
    raise SourceRevisionResolutionError(
        "legacy metadata scan requires a material hash for body-bearing source types"
    )


def _iter_legacy_metadata_members(
    *,
    store: CouchDBSourceStore,
    session_id_hash: str,
    doc_type: str,
    progress_callback=None,
    exclusion_counts: dict[str, int] | None = None,
    excluded_documents: list[dict] | None = None,
) -> Iterator[dict]:
    """Stream scalar legacy member metadata; never retain a source body."""
    fields = _LEGACY_METADATA_FIELDS.get(doc_type)
    if fields is None:
        raise SourceRevisionResolutionError("legacy metadata document type is invalid")
    iterator = getattr(store, "iter_by_session", None)
    if not callable(iterator):
        raise SourceRevisionResolutionError("bounded legacy session reader is required")
    done = 0
    try:
        rows = iterator(
            session_id_hash=session_id_hash,
            doc_type=doc_type,
            fields=list(fields),
            selector=None,
            page_size=SESSION_QUERY_MAX_PAGE_SIZE,
            max_page_bytes=currentness_page_bytes(),
        )
        for row in rows:
            if not isinstance(row, Mapping):
                raise SourceRevisionResolutionError("legacy metadata page is invalid")
            document = dict(row)
            if (
                str(document.get("session_id_hash") or "") != session_id_hash
                or str(document.get("doc_type") or "") != doc_type
            ):
                raise SourceRevisionResolutionError("legacy metadata page escaped its session scope")
            if _is_immutable_source_copy(document):
                continue
            excluded = False
            if doc_type in _BODY_MATERIAL_DOC_TYPES and not _has_material_hash_field(document):
                try:
                    _require_metadata_material_hash(document)
                except SourceRevisionMetadataOnlyBundleExclusion as exc:
                    _record_exclusion(exclusion_counts, exc.code)
                    excluded = True
            done += 1
            _emit_progress(progress_callback, done, 0)
            if excluded:
                if excluded_documents is not None:
                    excluded_documents.append(document)
                continue
            yield document
    except SourceRevisionResolutionError:
        raise
    except Exception as exc:
        if getattr(exc, "code", "") == "couchdb_response_too_large":
            raise SourceRevisionCurrentnessLimitError(
                "legacy metadata page-byte limit exceeded; session remains pending",
                reason_code="source_revision_page_bytes_exceeded",
            ) from exc
        raise


def _iter_legacy_sessions(
    *,
    store: CouchDBSourceStore,
    session_id_hash: str,
) -> Iterator[dict]:
    """Session aggregates are small scalar documents; keep them whole."""
    iterator = getattr(store, "iter_by_session", None)
    if not callable(iterator):
        raise SourceRevisionResolutionError("bounded legacy session reader is required")
    rows = iterator(
        session_id_hash=session_id_hash,
        doc_type=dm.SourceDocType.TRANSCRIPT_SESSION,
        fields=None,
        selector=None,
        page_size=_LEGACY_METADATA_SESSION_PAGE_SIZE,
        max_page_bytes=currentness_page_bytes(),
    )
    for row in rows:
        if not isinstance(row, Mapping):
            raise SourceRevisionResolutionError("legacy session page is invalid")
        document = dict(row)
        if (
            str(document.get("session_id_hash") or "") != session_id_hash
            or str(document.get("doc_type") or "") != dm.SourceDocType.TRANSCRIPT_SESSION
        ):
            raise SourceRevisionResolutionError("legacy session page escaped its session scope")
        if not _is_immutable_source_copy(document):
            yield document


def _stream_legacy_metadata_resolution(
    *,
    store: CouchDBSourceStore,
    session_id_hash: str,
    progress_callback=None,
) -> ResolvedSourceRevision:
    """Resolve an unpinned legacy set from bounded, body-free reads.

    The source hash uses the same member fields as the full-body resolver;
    body-hash validation stays in the materialize path, which is unchanged.
    """
    sessions = list(_iter_legacy_sessions(store=store, session_id_hash=session_id_hash))
    exclusion_counts: dict[str, int] = {}
    excluded_documents: list[dict] = []
    chunks = list(
        _iter_legacy_metadata_members(
            store=store,
            session_id_hash=session_id_hash,
            doc_type=dm.SourceDocType.CONVERSATION_CHUNK,
            progress_callback=progress_callback,
            exclusion_counts=exclusion_counts,
        )
    )
    bundles = list(
        _iter_legacy_metadata_members(
            store=store,
            session_id_hash=session_id_hash,
            doc_type=dm.SourceDocType.TOOL_EVIDENCE_BUNDLE,
            progress_callback=progress_callback,
            exclusion_counts=exclusion_counts,
            excluded_documents=excluded_documents,
        )
    )
    # Excluded stubs stay in the hash preimage so source identity is stable;
    # only the returned projection members leave them out.
    try:
        source_hash = _source_hash([*sessions, *chunks, *bundles, *excluded_documents])
    except (TypeError, ValueError) as exc:
        raise SourceRevisionResolutionError("active source revision source is invalid") from exc
    documents = [*sessions, *chunks, *bundles]
    documents.sort(key=lambda document: str(document.get("_id") or ""))
    return _resolved(
        session_id_hash=session_id_hash,
        documents=documents,
        source_hash=source_hash,
        manifest_id=None,
        is_legacy_unpinned=True,
        copy_documents=False,
        excluded_document_counts=exclusion_counts,
    )


def resolve_legacy_source_metadata(
    *,
    session_id_hash: str,
    store: CouchDBSourceStore,
    memo: SourceResolutionMemo | None = None,
    refresh: bool = False,
    progress_callback=None,
) -> ResolvedSourceRevision | None:
    """Return a body-free legacy resolution, or None when a pointer exists.

    Callers use ``None`` to fall back to the authoritative full resolver.
    The returned members carry only scalar fields; they are not usable for
    materialization. Stores without a bounded session reader keep the original
    full-read path.
    """
    dm.assert_hash_like("session_id_hash", session_id_hash)
    pointer = store.get(dm.active_source_revision_pointer_doc_id(session_id_hash))
    if memo is not None:
        memo.observe_pointer(session_id_hash, pointer)
    if pointer is not None:
        return None
    if not callable(getattr(store, "iter_by_session", None)):
        return None
    fence = SourceResolutionMemo._source_change_fence(store)
    if memo is not None and not refresh:
        memo.observe_fence(session_id_hash, fence)
        full = memo.get(session_id_hash)
        if full is not None:
            return full
        cached = memo.get_metadata(session_id_hash)
        if cached is not None:
            return cached
    with _LEGACY_SCAN_SEMAPHORE:
        resolved = _stream_legacy_metadata_resolution(
            store=store,
            session_id_hash=session_id_hash,
            progress_callback=progress_callback,
        )
    if memo is not None and (
        not fence or SourceResolutionMemo._source_change_fence(store) == fence
    ):
        memo.remember_metadata(resolved, pointer=None, fence=fence)
    return resolved



def _normalize_source_document_ids(source_document_ids: Iterable[str]) -> tuple[str, ...]:
    if isinstance(source_document_ids, (str, bytes)):
        raise SourceStoreConflict("source revision allowlist is invalid")
    try:
        document_ids = tuple(source_document_ids)
    except TypeError as exc:
        raise SourceStoreConflict("source revision allowlist is invalid") from exc
    if (
        not document_ids
        or any(not isinstance(document_id, str) or not document_id for document_id in document_ids)
        or len(document_ids) != len(set(document_ids))
    ):
        raise SourceStoreConflict("source revision allowlist is invalid")
    return document_ids


def _load_allowlisted_documents(
    *,
    store: CouchDBSourceStore,
    session_id_hash: str,
    source_document_ids: Iterable[str],
) -> list[dict]:
    documents: list[dict] = []
    for document_id in _normalize_source_document_ids(source_document_ids):
        document = store.get(document_id)
        if document is None:
            raise SourceStoreConflict("source revision allowlist member is missing")
        if (
            str(document.get("doc_type") or "") not in _SOURCE_MEMBER_TYPES
            or str(document.get("session_id_hash") or "") != session_id_hash
        ):
            raise SourceStoreConflict("source revision allowlist member is invalid")
        documents.append(document)
    documents.sort(key=lambda document: str(document.get("_id") or ""))
    return documents


def _resolved(
    *,
    session_id_hash: str,
    documents: Iterable[Mapping[str, object]],
    source_hash: str,
    manifest_id: str | None,
    is_legacy_unpinned: bool,
    copy_documents: bool = True,
    excluded_document_counts: Mapping[str, int] | None = None,
) -> ResolvedSourceRevision:
    grouped = {
        doc_type: tuple(
            (copy.deepcopy(dict(document)) if copy_documents else dict(document))
            for document in documents
            if document.get("doc_type") == doc_type
        )
        for doc_type in _SOURCE_MEMBER_TYPES
    }
    return ResolvedSourceRevision(
        session_id_hash=session_id_hash,
        sessions=grouped[dm.SourceDocType.TRANSCRIPT_SESSION],
        conversation_chunks=grouped[dm.SourceDocType.CONVERSATION_CHUNK],
        tool_evidence_bundles=grouped[dm.SourceDocType.TOOL_EVIDENCE_BUNDLE],
        source_hash=source_hash,
        manifest_id=manifest_id,
        is_legacy_unpinned=is_legacy_unpinned,
        excluded_document_counts=dict(excluded_document_counts or {}),
    )


def _require_hash(value: object) -> str:
    candidate = str(value or "")
    try:
        dm.assert_hash_like("source_revision_hash", candidate)
    except ValueError as exc:
        raise SourceRevisionResolutionError(
            "active source revision hash is invalid",
            reason_code="source_revision_hash_invalid",
        ) from exc

    return candidate


def _parse_pointer(pointer: Mapping[str, object], *, session_id_hash: str) -> dict:
    if (
        str(pointer.get("doc_type") or "") != dm.SourceDocType.ACTIVE_SOURCE_REVISION
        or str(pointer.get("_id") or "") != dm.active_source_revision_pointer_doc_id(session_id_hash)
        or str(pointer.get("session_id_hash") or "") != session_id_hash
    ):
        raise SourceRevisionResolutionError(
            "active source revision pointer is invalid",
            reason_code="active_source_pointer_invalid",
        )
    active_revision = _require_hash(pointer.get("active_revision"))
    manifest_id = str(pointer.get("manifest_id") or "")
    if manifest_id != dm.source_revision_manifest_doc_id(session_id_hash, active_revision):
        raise SourceRevisionResolutionError(
            "active source revision pointer manifest is invalid",
            reason_code="active_source_pointer_manifest_invalid",
        )

    return {
        "active_revision": active_revision,
        "manifest_id": manifest_id,
        "manifest_hash": _require_hash(pointer.get("manifest_hash")),
        "source_hash": _require_hash(pointer.get("source_hash")),
    }


def _assert_expected_predecessor(
    expected_predecessor: ResolvedSourceRevision | None,
    *,
    current_pointer: Mapping[str, object] | None,
    session_id_hash: str,
) -> None:
    """Fence a caller's resolved predecessor before staging immutable records."""

    if expected_predecessor is None:
        return
    if not isinstance(expected_predecessor, ResolvedSourceRevision):
        raise SourceStoreConflict("expected predecessor is invalid")
    if expected_predecessor.session_id_hash != session_id_hash:
        raise SourceStoreConflict("expected predecessor session does not match")
    if expected_predecessor.is_legacy_unpinned:
        if expected_predecessor.manifest_id is not None or current_pointer is not None:
            raise SourceStoreConflict("expected predecessor does not match current pointer")
        return
    if expected_predecessor.manifest_id is None:
        raise SourceStoreConflict("expected predecessor is invalid")
    try:
        dm.assert_hash_like("expected_predecessor_source_hash", expected_predecessor.source_hash)
    except ValueError as exc:
        raise SourceStoreConflict("expected predecessor is invalid") from exc
    if current_pointer is None:
        raise SourceStoreConflict("expected predecessor does not match current pointer")
    if (
        str(current_pointer.get("manifest_id") or "") != expected_predecessor.manifest_id
        or str(current_pointer.get("source_hash") or "") != expected_predecessor.source_hash
    ):
        raise SourceStoreConflict("expected predecessor does not match current pointer")


def _assert_legacy_predecessor_unchanged(
    *,
    expected_predecessor: ResolvedSourceRevision,
    store: CouchDBSourceStore,
    session_id_hash: str,
) -> None:
    """Fence the exact legacy input again immediately before an initial CAS."""

    current_pointer = store.get(dm.active_source_revision_pointer_doc_id(session_id_hash))
    try:
        parsed_current_pointer = (
            _parse_pointer(current_pointer, session_id_hash=session_id_hash)
            if current_pointer is not None
            else None
        )
    except SourceRevisionResolutionError as exc:
        raise SourceStoreConflict("expected predecessor does not match current pointer") from exc
    _assert_expected_predecessor(
        expected_predecessor,
        current_pointer=parsed_current_pointer,
        session_id_hash=session_id_hash,
    )

    expected_documents = (
        *expected_predecessor.sessions,
        *expected_predecessor.conversation_chunks,
        *expected_predecessor.tool_evidence_bundles,
    )
    current_documents = _load_legacy_documents(
        store=store,
        session_id_hash=session_id_hash,
    )
    try:
        dm.assert_hash_like("expected_predecessor_source_hash", expected_predecessor.source_hash)
        expected_descriptor_revision = _source_document_set_revision(
            expected_documents,
            session_id_hash=session_id_hash,
        )
        current_descriptor_revision = _source_document_set_revision(
            current_documents,
            session_id_hash=session_id_hash,
        )
        current_source_hash = _resolved_source_hash(current_documents)
    except (SourceRevisionResolutionError, SourceStoreConflict, TypeError, ValueError) as exc:
        raise SourceStoreConflict("expected predecessor legacy source changed") from exc
    if (
        expected_predecessor.source_hash != current_source_hash
        or expected_descriptor_revision != current_descriptor_revision
    ):
        raise SourceStoreConflict("expected predecessor legacy source changed")


def _successor_provenance(
    *,
    store: CouchDBSourceStore,
    predecessor: ResolvedSourceRevision,
    provenance: Mapping[str, str],
) -> dict[str, str]:
    """Preserve caller provenance while explicitly binding a repaired successor."""

    if predecessor.manifest_id is None:
        raise SourceStoreConflict("active source revision manifest is missing")
    manifest = store.get(predecessor.manifest_id)
    if manifest is None:
        raise SourceStoreConflict("active source revision manifest is missing")
    manifest_hash = str(manifest.get("manifest_hash") or "")
    try:
        dm.assert_hash_like("predecessor_manifest_hash", manifest_hash)
    except ValueError as exc:
        raise SourceStoreConflict("active source revision manifest is invalid") from exc
    return {**dict(provenance), "predecessor_manifest_hash": manifest_hash}


def _parse_manifest(
    manifest: Mapping[str, object],
    *,
    session_id_hash: str,
    active_revision: str,
    expected_manifest_hash: str,
    expected_source_hash: str,
) -> list[dict]:
    if (
        str(manifest.get("doc_type") or "") != dm.SourceDocType.SOURCE_REVISION_MANIFEST
        or str(manifest.get("_id") or "")
        != dm.source_revision_manifest_doc_id(session_id_hash, active_revision)
        or str(manifest.get("session_id_hash") or "") != session_id_hash
        or str(manifest.get("source_revision") or "") != active_revision
        or str(manifest.get("source_hash") or "") != expected_source_hash
    ):
        raise SourceRevisionResolutionError(
            "active source revision manifest is invalid",
            reason_code="active_source_manifest_invalid",
        )
    raw_members = manifest.get("members")
    if not isinstance(raw_members, list) or not raw_members:
        raise SourceRevisionResolutionError(
            "active source revision membership is invalid",
            reason_code="active_source_membership_invalid",
        )

    members = [dict(member) for member in raw_members if isinstance(member, Mapping)]
    if len(members) != len(raw_members):
        raise SourceRevisionResolutionError(
            "active source revision membership is invalid",
            reason_code="active_source_membership_invalid",
        )

    provenance = _validate_provenance(manifest.get("provenance", {}), resolution=True)
    if _manifest_hash(
        session_id_hash=session_id_hash,
        source_revision=active_revision,
        source_hash=expected_source_hash,
        members=members,
        provenance=provenance,
    ) != expected_manifest_hash or str(manifest.get("manifest_hash") or "") != expected_manifest_hash:
        raise SourceRevisionResolutionError(
            "active source revision manifest changed",
            reason_code="active_source_manifest_changed",
        )

    member_ids = [str(member.get("member_id") or "") for member in members]
    if not all(member_ids) or len(member_ids) != len(set(member_ids)):
        raise SourceRevisionResolutionError(
            "active source revision membership is invalid",
            reason_code="active_source_membership_invalid",
        )

    return sorted(members, key=lambda member: str(member["member_id"]))


def _source_set_provenance(provenance: Mapping[str, str]) -> dict[str, str]:
    """Return manifest provenance that describes the immutable source set.

    ``predecessor_manifest_hash`` attests a pointer transition, not the source
    set. A deterministic manifest can be reactivated after a different
    predecessor, so that transition-only value must not make an already stored
    immutable source-set manifest ineligible for reuse.
    """

    return {
        str(key): str(value)
        for key, value in provenance.items()
        if key != "predecessor_manifest_hash"
    }


def _reusable_manifest_hash(
    *,
    manifest: Mapping[str, object],
    session_id_hash: str,
    source_revision: str,
    source_hash: str,
    members: Iterable[Mapping[str, object]],
    requested_provenance: Mapping[str, str],
) -> str:
    """Return an existing manifest hash only when its source-set content matches.

    The stored immutable document remains authoritative and is never rewritten.
    Only transition provenance may differ, which lets A -> B -> A reuse A's
    deterministic manifest safely while preserving all source content fences.
    """

    existing_manifest_hash = _require_hash(manifest.get("manifest_hash"))
    try:
        existing_members = _parse_manifest(
            manifest,
            session_id_hash=session_id_hash,
            active_revision=source_revision,
            expected_manifest_hash=existing_manifest_hash,
            expected_source_hash=source_hash,
        )
        existing_provenance = _validate_provenance(
            manifest.get("provenance", {}),
            resolution=True,
        )
    except SourceRevisionResolutionError as exc:
        raise SourceStoreConflict("existing source revision manifest is invalid") from exc
    expected_members = sorted(
        (dict(member) for member in members), key=lambda member: str(member["member_id"])
    )
    if (
        existing_members != expected_members
        or _source_set_provenance(existing_provenance)
        != _source_set_provenance(requested_provenance)
    ):
        raise SourceStoreConflict("existing source revision manifest does not match source set")
    return existing_manifest_hash


def _validate_member_record(
    *,
    member: Mapping[str, object] | None,
    session_id_hash: str,
    source_revision: str,
    membership: Mapping[str, object],
) -> dict[str, str]:
    source_document_id = str(membership.get("source_document_id") or "")
    member_id = str(membership.get("member_id") or "")
    source_doc_type = str(membership.get("source_doc_type") or "")
    material_hash_field = str(membership.get("material_hash_field") or "")
    if source_doc_type not in _SOURCE_MEMBER_TYPES or not source_document_id or not member_id:
        raise SourceRevisionResolutionError(
            "active source revision member is invalid",
            reason_code="active_source_member_invalid",
        )

    expected_member_id = dm.source_revision_member_doc_id(
        session_id_hash,
        source_revision,
        source_document_id,
    )
    if member_id != expected_member_id:
        raise SourceRevisionResolutionError(
            "active source revision member is invalid",
            reason_code="active_source_member_invalid",
        )

    member_hash = _require_hash(membership.get("member_hash"))
    if member is None:
        raise SourceRevisionResolutionError(
            "active source revision member is missing",
            reason_code="active_source_member_missing",
        )
    member_fields = {
        "member_id": member_id,
        "source_document_id": source_document_id,
        "source_doc_type": source_doc_type,
        "material_hash_field": material_hash_field,
        "material_hash": _require_hash(membership.get("material_hash")),
        "member_revision_hash": _require_hash(membership.get("member_revision_hash")),
        "source_document_hash": _require_hash(membership.get("source_document_hash")),
    }
    if (
        str(member.get("doc_type") or "") != dm.SourceDocType.SOURCE_REVISION_MEMBER
        or str(member.get("session_id_hash") or "") != session_id_hash
        or str(member.get("source_revision") or "") != source_revision
        or any(member.get(key) != value for key, value in member_fields.items())
        or str(member.get("member_hash") or "")
        != _member_hash(
            session_id_hash=session_id_hash,
            source_revision=source_revision,
            descriptor={key: value for key, value in member_fields.items() if key != "member_id"},
            member_id=member_id,
        )
        or str(member.get("member_hash") or "") != member_hash
    ):
        raise SourceRevisionResolutionError(
            "active source revision member changed",
            reason_code="active_source_member_changed",
        )

    return member_fields


def _validate_source_document_against_member(
    *,
    source: Mapping[str, object],
    session_id_hash: str,
    member_fields: Mapping[str, str],
) -> dict:
    descriptor = _source_member_descriptor(source, session_id_hash=session_id_hash)
    if any(descriptor.get(key) != member_fields.get(key) for key in descriptor):
        raise SourceRevisionResolutionError(
            "active source revision source changed",
            reason_code="active_source_source_changed",
        )

    return descriptor




def _validate_member_and_source(
    *,
    get_document: Callable[[str], dict | None],
    session_id_hash: str,
    source_revision: str,
    membership: Mapping[str, object],
) -> dict:
    source_document_id = str(membership.get("source_document_id") or "")
    member_id = str(membership.get("member_id") or "")
    member_fields = _validate_member_record(
        member=get_document(member_id),
        session_id_hash=session_id_hash,
        source_revision=source_revision,
        membership=membership,
    )
    source = get_document(source_document_id)
    if source is None:
        raise SourceRevisionResolutionError(
            "active source revision source is missing",
            reason_code="active_source_source_missing",
        )
    _validate_source_document_against_member(
        source=source,
        session_id_hash=session_id_hash,
        member_fields=member_fields,
    )
    return dict(source)


def _snapshot_document_map(documents: Iterable[Mapping[str, object]]) -> dict[str, dict]:
    snapshot: dict[str, dict] = {}
    for document in documents:
        if not isinstance(document, Mapping):
            raise SourceRevisionResolutionError("active source revision snapshot is invalid")
        copied = copy.deepcopy(dict(document))
        document_id = str(copied.get("_id") or "")
        if not document_id:
            continue
        if document_id in snapshot:
            raise SourceRevisionResolutionError("active source revision snapshot is invalid")
        snapshot[document_id] = copied
    return snapshot


def _snapshot_legacy_documents(
    *,
    session_id_hash: str,
    documents: Iterable[Mapping[str, object]],
) -> list[dict]:
    legacy_documents = [
        copy.deepcopy(dict(document))
        for document in documents
        if str(document.get("session_id_hash") or "") == session_id_hash
        and str(document.get("doc_type") or "") in _SOURCE_MEMBER_TYPES
        and not _is_immutable_source_copy(document)
    ]
    legacy_documents.sort(key=lambda document: str(document.get("_id") or ""))
    return legacy_documents


MEMBER_PREFETCH_DOC_IDS = 400
MEMBER_DEADLINE_CHECK_EVERY = 50


def resolve_active_source_revision(
    *,
    session_id_hash: str,
    store: CouchDBSourceStore,
    progress_callback=None,
    max_member_docs: int | None = None,
    deadline_monotonic: float | None = None,
    memo: SourceResolutionMemo | None = None,
    refresh: bool = False,
) -> ResolvedSourceRevision:
    """Resolve an active immutable revision, or the legacy set only if unpinned.

    ``max_member_docs``/``deadline_monotonic`` bound one cycle's read cost. A
    session that exceeds either raises :class:`SourceRevisionDeferredBudget`
    before returning anything, leaving the source untouched so a later cycle
    can retry it with a larger budget.

    ``memo`` reuses one request's earlier resolution of the same session.
    ``refresh=True`` bypasses that entry and replaces it with a fresh read; the
    coverage convergence check uses it so a concurrent legacy write is still
    observed exactly as before.
    """

    def _check_budget(members_total: int, members_read: int) -> None:
        if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
            raise SourceRevisionDeferredBudget(
                "source revision read deadline exceeded",
                reason_code="session_deadline_exceeded",
                session_id_hash=session_id_hash,
                members_total=members_total,
                members_read=members_read,
            )

    dm.assert_hash_like("session_id_hash", session_id_hash)
    pointer = store.get(dm.active_source_revision_pointer_doc_id(session_id_hash))
    if memo is not None and not refresh:
        memo.observe_pointer(session_id_hash, pointer)
        if pointer is None:
            memo.observe_fence(
                session_id_hash,
                SourceResolutionMemo._source_change_fence(store),
            )
        cached = memo.get(session_id_hash)
        if cached is not None:
            return cached
    if pointer is None:
        fence = (
            SourceResolutionMemo._source_change_fence(store)
            if memo is not None
            else ""
        )
        exclusion_counts: dict[str, int] = {}
        documents = _load_legacy_documents(
            store=store,
            session_id_hash=session_id_hash,
            progress_callback=progress_callback,
            exclusion_counts=exclusion_counts,
        )
        source_hash = _resolved_source_hash(documents)
        members = [
            document
            for document in documents
            if _bundle_exclusion_reason(document, full_document=True) is None
        ]
        resolved = _resolved(
            session_id_hash=session_id_hash,
            documents=members,
            source_hash=source_hash,
            manifest_id=None,
            is_legacy_unpinned=True,
            excluded_document_counts=exclusion_counts,
            # find_by_session already returns fresh documents; a second deep
            # copy of every body would only double the request's peak heap.
            copy_documents=False,
        )
        if memo is not None and (
            SourceResolutionMemo._source_change_fence(store) == fence
        ):
            memo.remember(resolved, pointer=None, fence=fence)
        return resolved

    parsed_pointer = _parse_pointer(pointer, session_id_hash=session_id_hash)
    manifest = store.get(parsed_pointer["manifest_id"])
    if manifest is None:
        raise SourceRevisionResolutionError(
            "active source revision manifest is missing",
            reason_code="active_source_manifest_missing",
        )

    members = _parse_manifest(
        manifest,
        session_id_hash=session_id_hash,
        active_revision=parsed_pointer["active_revision"],
        expected_manifest_hash=parsed_pointer["manifest_hash"],
        expected_source_hash=parsed_pointer["source_hash"],
    )
    if max_member_docs is not None and len(members) > int(max_member_docs):
        raise SourceRevisionDeferredBudget(
            "source revision member count exceeds the cycle budget",
            reason_code="session_member_budget_exceeded",
            session_id_hash=session_id_hash,
            members_total=len(members),
            members_read=0,
        )
    _check_budget(len(members), 0)

    fetch_many = getattr(store, "get_many", None)
    prefetched: dict[str, dict | None] | None = None
    if callable(fetch_many):
        prefetched = {}
        member_ids: list[str] = []
        for membership in members:
            for key in ("member_id", "source_document_id"):
                doc_id = str(membership.get(key) or "")
                if doc_id:
                    member_ids.append(doc_id)
        for start in range(0, len(member_ids), MEMBER_PREFETCH_DOC_IDS):
            _check_budget(len(members), len(prefetched))
            prefetched.update(
                fetch_many(member_ids[start : start + MEMBER_PREFETCH_DOC_IDS])
            )
            _check_budget(len(members), len(prefetched))
        get_document: Callable[[str], dict | None] = prefetched.get
    else:
        get_document = store.get

    documents = []
    for index, member in enumerate(members, start=1):
        if index % MEMBER_DEADLINE_CHECK_EVERY == 0:
            _check_budget(len(members), index - 1)
        documents.append(
            _validate_member_and_source(
                get_document=get_document,
                session_id_hash=session_id_hash,
                source_revision=parsed_pointer["active_revision"],
                membership=member,
            )
        )
        # Verified member fetch/hash-check completed: real work, no ids/content.
        _emit_progress(progress_callback, index, len(members))
    _check_budget(len(members), len(members))
    if _resolved_source_hash(documents) != parsed_pointer["source_hash"]:
        raise SourceRevisionResolutionError(
            "active source revision hash changed",
            reason_code="active_source_hash_changed",
        )
    resolved = _resolved(
        session_id_hash=session_id_hash,
        documents=documents,
        source_hash=parsed_pointer["source_hash"],
        manifest_id=parsed_pointer["manifest_id"],
        is_legacy_unpinned=False,
    )
    if memo is not None:
        memo.remember(resolved, pointer=pointer)
    return resolved


def resolve_active_source_hash(
    *,
    session_id_hash: str,
    store: CouchDBSourceStore,
    memo: SourceResolutionMemo | None = None,
    refresh: bool = False,
) -> str:
    """Resolve the active source hash without retaining member bodies.

    Pinned entries are fenced by the live pointer revision; legacy entries by
    the database update sequence. A convergence check still passes
    ``refresh=True`` so it never reuses a snapshot from the request memo.
    """

    dm.assert_hash_like("session_id_hash", session_id_hash)
    pointer = store.get(dm.active_source_revision_pointer_doc_id(session_id_hash))
    fence = SourceResolutionMemo._source_change_fence(store)
    if memo is not None and not refresh:
        memo.observe_pointer(session_id_hash, pointer)
        memo.observe_fence(session_id_hash, fence)
        # A full resolution already in the request memo is a strictly cheaper
        # source of the same hash: no second scan and no body retention.
        cached_resolved = memo.get(session_id_hash)
        if cached_resolved is not None:
            return cached_resolved.source_hash
        cached = memo.get_source_hash(session_id_hash)
        if cached is not None:
            return cached
    if pointer is None and not callable(getattr(store, "iter_by_session", None)):
        documents = _load_legacy_documents(
            store=store,
            session_id_hash=session_id_hash,
            progress_callback=None,
        )
        source_hash = _resolved_source_hash(documents) if documents else ""
        if memo is not None and (
            not fence or SourceResolutionMemo._source_change_fence(store) == fence
        ):
            memo.remember_source_hash(session_id_hash, source_hash, fence=fence)
        return source_hash
    if pointer is None:
        legacy = resolve_legacy_source_metadata(
            session_id_hash=session_id_hash,
            store=store,
            memo=memo,
            refresh=refresh,
        )
        if legacy is not None:
            members = (
                legacy.sessions
                or legacy.conversation_chunks
                or legacy.tool_evidence_bundles
            )
            source_hash = legacy.source_hash if members else ""
            if memo is not None and (
                not fence or SourceResolutionMemo._source_change_fence(store) == fence
            ):
                memo.remember_source_hash(session_id_hash, source_hash, fence=fence)
            return source_hash
        # A pointer appeared during the streaming scan: resolve it below.
        pointer = store.get(dm.active_source_revision_pointer_doc_id(session_id_hash))
        if pointer is None:
            raise SourceRevisionResolutionError("active source pointer changed during scan")

    # Pinned revisions still verify every member against the manifest before
    # reporting a hash; they are not the source of the legacy memory ramp.
    resolved = resolve_active_source_revision(
        session_id_hash=session_id_hash,
        store=store,
        memo=None,
        refresh=refresh,
    )
    if memo is not None:
        memo.remember_source_hash(session_id_hash, resolved.source_hash, pointer=pointer)
    return resolved.source_hash


def resolve_active_source_revision_from_snapshot(
    *,
    session_id_hash: str,
    documents: Iterable[Mapping[str, object]],
) -> ResolvedSourceRevision:
    """Strictly resolve one session from a single preloaded store snapshot.

    This is read-only and performs no store access.  It is intended for selection
    paths that already hold every document returned by ``find_by_session``; a
    present active control document is validated as strictly as the store-backed
    resolver and never broadens to legacy discovery on corruption.
    """

    dm.assert_hash_like("session_id_hash", session_id_hash)
    # Keep the caller-provided result set as the complete read snapshot.  Do
    # not fall back to a store lookup: a selection pass must not mix documents
    # from two reads, and must make malformed active control records visible.
    snapshot_documents: list[dict] = []
    for document in documents:
        if not isinstance(document, Mapping):
            raise SourceRevisionResolutionError("active source revision snapshot is invalid")
        snapshot_documents.append(copy.deepcopy(dict(document)))
    documents_by_id = _snapshot_document_map(snapshot_documents)
    pointer_id = dm.active_source_revision_pointer_doc_id(session_id_hash)
    pointer_candidates = [
        document
        for document in snapshot_documents
        if str(document.get("_id") or "") == pointer_id
        or str(document.get("doc_type") or "") == dm.SourceDocType.ACTIVE_SOURCE_REVISION
    ]
    if not pointer_candidates:
        legacy_documents = _snapshot_legacy_documents(
            session_id_hash=session_id_hash,
            documents=snapshot_documents,
        )
        return _resolved(
            session_id_hash=session_id_hash,
            documents=legacy_documents,
            source_hash=_resolved_source_hash(legacy_documents),
            manifest_id=None,
            is_legacy_unpinned=True,
        )
    if len(pointer_candidates) != 1:
        raise SourceRevisionResolutionError("active source revision pointer is invalid")

    pointer = pointer_candidates[0]
    parsed_pointer = _parse_pointer(pointer, session_id_hash=session_id_hash)
    manifest = documents_by_id.get(parsed_pointer["manifest_id"])
    if manifest is None:
        raise SourceRevisionResolutionError(
            "active source revision manifest is missing",
            reason_code="active_source_manifest_missing",
        )

    members = _parse_manifest(
        manifest,
        session_id_hash=session_id_hash,
        active_revision=parsed_pointer["active_revision"],
        expected_manifest_hash=parsed_pointer["manifest_hash"],
        expected_source_hash=parsed_pointer["source_hash"],
    )
    resolved_documents = [
        _validate_member_and_source(
            get_document=documents_by_id.get,
            session_id_hash=session_id_hash,
            source_revision=parsed_pointer["active_revision"],
            membership=member,
        )
        for member in members
    ]
    if _resolved_source_hash(resolved_documents) != parsed_pointer["source_hash"]:
        raise SourceRevisionResolutionError(
            "active source revision hash changed",
            reason_code="active_source_hash_changed",
        )
    return _resolved(
        session_id_hash=session_id_hash,
        documents=resolved_documents,
        source_hash=parsed_pointer["source_hash"],
        manifest_id=parsed_pointer["manifest_id"],
        is_legacy_unpinned=False,
    )


_CURRENTNESS_POINTER_FIELDS = [
    "_id",
    "_rev",
    "doc_type",
    "session_id_hash",
    "active_revision",
    "manifest_id",
    "manifest_hash",
    "source_hash",
]
_CURRENTNESS_MEMBER_FIELDS = [
    "_id",
    "doc_type",
    "session_id_hash",
    "source_revision",
    "member_id",
    "source_document_id",
    "source_doc_type",
    "material_hash_field",
    "material_hash",
    "member_revision_hash",
    "source_document_hash",
    "member_hash",
]
_CURRENTNESS_LEGACY_FIELDS = {
    dm.SourceDocType.CONVERSATION_CHUNK: [
        "_id",
        "doc_type",
        "session_id_hash",
        "content_hash",
        "coverage_hash",
        "source_hash",
        "observed_at_start",
        "observed_at_end",
        "turn_start_index",
        "turn_end_index",
        "part_index",
        "part_count",
        "char_start",
        "char_end",
        "source_snapshot_schema_version",
        _SOURCE_SNAPSHOT_SCOPE,
        _SOURCE_SNAPSHOT_ORIGIN_ID,
        "current_source_scope",
        "supersedes_source_document_hash",
    ],
    dm.SourceDocType.TOOL_EVIDENCE_BUNDLE: [
        "_id",
        "doc_type",
        "session_id_hash",
        "content_hash",
        "coverage_hash",
        "source_hash",
        "observed_at_start",
        "observed_at_end",
        "part_index",
        "part_count",
        "evidence_index_start",
        "evidence_index_end",
        "source_snapshot_schema_version",
        _SOURCE_SNAPSHOT_SCOPE,
        _SOURCE_SNAPSHOT_ORIGIN_ID,
        "current_source_scope",
        "supersedes_source_document_hash",
    ],
}


def _encoded_json_size(value: object, *, limit: int) -> int:
    encoder = json.JSONEncoder(
        ensure_ascii=True,
        sort_keys=True,
        separators=(",", ":"),
    )
    total = 0
    try:
        for part in encoder.iterencode(value):
            total += len(part.encode("utf-8"))
            if total > limit:
                return total
    except (TypeError, ValueError) as exc:
        raise SourceRevisionResolutionError(
            "source revision currentness metadata is invalid"
        ) from exc
    return total


def _consume_currentness_compact_bytes(budget: dict[str, int], compact: object) -> None:
    budget["compact_bytes"] += _encoded_json_size(
        compact,
        limit=currentness_compact_bytes(),
    )
    if budget["compact_bytes"] > currentness_compact_bytes():
        raise SourceRevisionCurrentnessLimitError(
            "source revision currentness compact-byte limit exceeded; session remains pending",
            reason_code="source_revision_compact_bytes_exceeded",
        )


def _consume_currentness_row(budget: dict[str, int], *, compact: object | None = None) -> None:
    budget["rows"] += 1
    # Callers that only need a cheap identity probe (exhausted-session release
    # checks) set a per-budget cap; exceeding it is a limit error the caller
    # handles, not a contract failure. An explicit cap is the effective limit
    # (a dedicated large retry may intentionally exceed the default guard).
    max_rows = budget.get("max_rows")
    if max_rows is not None:
        if budget["rows"] > max_rows:
            raise SourceRevisionCurrentnessLimitError(
                "source revision currentness read budget exceeded; session remains pending",
                reason_code="source_revision_row_limit_exceeded",
            )
    elif budget["rows"] > SOURCE_CURRENTNESS_MAX_ROWS:
        raise SourceRevisionCurrentnessLimitError(
            "source revision currentness row limit exceeded; session remains pending",
            reason_code="source_revision_row_limit_exceeded",
        )
    deadline = budget.get("deadline")
    if deadline is not None and time.monotonic() >= float(deadline):
        raise SourceRevisionCurrentnessLimitError(
            "source revision currentness deadline exceeded; session remains pending",
            reason_code="source_revision_deadline_exceeded",
        )
    if compact is not None:
        _consume_currentness_compact_bytes(budget, compact)


def _iter_bounded_currentness_documents(
    *,
    store: CouchDBSourceStore,
    session_id_hash: str,
    doc_type: str,
    budget: dict[str, int],
    fields: list[str] | None = None,
    selector: dict | None = None,
) -> Iterator[dict]:
    iterator = getattr(store, "iter_by_session", None)
    if not callable(iterator):
        raise SourceRevisionResolutionError(
            "bounded session reader is required for source currentness"
        )
    streamed_iterator = getattr(store, "iter_by_session_descriptors", None)
    use_stream = (
        doc_type in _SOURCE_MEMBER_TYPES
        and callable(streamed_iterator)
        and (fields is None or doc_type in _BODY_MATERIAL_DOC_TYPES)
    )
    page_size = (
        SOURCE_CURRENTNESS_METADATA_PAGE_SIZE
        if fields is not None and not use_stream
        else SOURCE_CURRENTNESS_FULL_DOCUMENT_PAGE_SIZE
    )
    try:
        if use_stream:
            rows = streamed_iterator(
                session_id_hash=session_id_hash,
                doc_type=doc_type,
                fields=None,
                selector=selector,
                page_size=page_size,
                max_page_bytes=currentness_page_bytes(),
            )
        else:
            rows = iterator(
                session_id_hash=session_id_hash,
                doc_type=doc_type,
                fields=fields,
                selector=selector,
                page_size=page_size,
                max_page_bytes=currentness_page_bytes(),
            )
        for row in rows:
            if not isinstance(row, Mapping):
                raise SourceRevisionResolutionError(
                    "source revision currentness page is invalid"
                )
            document = dict(row)
            if (
                str(document.get("session_id_hash") or "") != session_id_hash
                or str(document.get("doc_type") or "") != doc_type
            ):
                raise SourceRevisionResolutionError(
                    "source revision currentness page escaped its session scope"
                )
            _consume_currentness_row(budget)
            yield document
    except SourceRevisionCurrentnessLimitError:
        raise
    except CurrentnessStreamBudgetExceeded as exc:
        raise SourceRevisionCurrentnessLimitError(
            "source revision canonical stream budget exceeded; session remains pending",
            reason_code="source_revision_stream_budget_exceeded",
        ) from exc
    except CurrentnessStreamInvalid as exc:
        raise SourceRevisionResolutionError(
            "source revision canonical stream is invalid"
        ) from exc
    except Exception as exc:
        if getattr(exc, "code", "") == "couchdb_response_too_large":
            raise SourceRevisionCurrentnessLimitError(
                "source revision currentness page-byte limit exceeded; session remains pending",
                reason_code="source_revision_page_bytes_exceeded",
            ) from exc
        raise


def _get_bounded_currentness_document(
    *,
    store: CouchDBSourceStore,
    document_id: str,
    max_response_bytes: int,
    reason_code: str,
) -> dict | None:
    bounded_get = getattr(store, "get_bounded", None)
    if not callable(bounded_get):
        raise SourceRevisionCurrentnessLimitError(
            "bounded document reader is required for active source currentness",
            reason_code="source_revision_bounded_get_unavailable",
        )
    try:
        return bounded_get(document_id, max_response_bytes=max_response_bytes)
    except Exception as exc:
        if getattr(exc, "code", "") == "couchdb_response_too_large":
            raise SourceRevisionCurrentnessLimitError(
                f"{reason_code}; session remains pending",
                reason_code=reason_code,
            ) from exc
        raise


def _is_bodyless_tool_evidence_bundle(
    document: Mapping[str, object], *, full_document: bool = False
) -> bool:
    """True only when a tool_evidence_bundle is proven to carry no body.

    Streamed descriptors set ``__source_document_hash`` for every full document
    and set ``__body_hash`` for a present non-empty/non-null ``body``, so
    absence of ``__body_hash`` proves no body exists. Non-streamed callers must pass
    ``full_document=True`` from a full-document read; projected metadata rows
    remain fail-closed.
    """
    if str(document.get("doc_type") or "") != dm.SourceDocType.TOOL_EVIDENCE_BUNDLE:
        return False
    if str(document.get("content_hash") or ""):
        return False
    if "__source_document_hash" in document:
        return "__body_hash" not in document
    if not full_document:
        return False
    return document.get("body") in (None, "")


def _currentness_component(
    document: Mapping[str, object],
    *,
    budget: dict[str, int],
    validated_descriptor: Mapping[str, object] | None = None,
    full_document: bool = False,
) -> dict[str, str]:
    doc_type = str(document.get("doc_type") or "")
    if (
        doc_type in _BODY_MATERIAL_DOC_TYPES
        and "__body_hash" in document
        and document.get("__body_hash") != document.get("content_hash")
    ):
        raise SourceRevisionResolutionError(
            "source revision body hash does not match its content hash"
        )
    if (
        full_document
        and doc_type in _BODY_MATERIAL_DOC_TYPES
        and not str(document.get("content_hash") or "")
        and document.get("body") not in (None, "")
    ):
        raise SourceRevisionResolutionError(
            "source revision currentness requires a material hash for body-bearing source types"
        )
    if validated_descriptor is None:
        try:
            material_hash_field, _ = _material_identity(document)
            if (
                material_hash_field == "document_hash"
                and doc_type != dm.SourceDocType.TRANSCRIPT_SESSION
                and not _is_bodyless_tool_evidence_bundle(
                    document, full_document=full_document
                )
            ):
                raise SourceRevisionResolutionError(
                    "source revision currentness requires a material hash for body-free source types"
                )
            if (
                material_hash_field == "document_hash"
                and "__source_document_hash" in document
            ):
                candidate = dict(document)
                candidate["document_hash"] = document["__source_document_hash"]
                revision_token = dm.build_source_revision_token(
                    candidate, material_hash_field=material_hash_field
                )
            else:
                revision_token = _revision_fingerprint(
                    document,
                    material_hash_field=material_hash_field,
                )
        except SourceRevisionResolutionError:
            raise
        except (TypeError, ValueError) as exc:
            raise SourceRevisionResolutionError(
                "source revision currentness material is invalid"
            ) from exc
    else:
        revision_token = str(validated_descriptor.get("member_revision_hash") or "")
    component = {
        "doc_type": doc_type,
        "content_hash": str(document.get("content_hash") or ""),
        "coverage_hash": str(document.get("coverage_hash") or ""),
        "source_hash": str(document.get("source_hash") or ""),
        "observed_at_start": str(document.get("observed_at_start") or ""),
        "observed_at_end": str(document.get("observed_at_end") or ""),
        "started_at": str(document.get("started_at") or ""),
        "ended_at": str(document.get("ended_at") or ""),
        "revision_token": revision_token,
    }
    # Row count for this document was already charged by _iter_bounded_currentness_documents.
    _consume_currentness_compact_bytes(budget, component)
    return component


def _source_hash_from_currentness_components(
    components: Iterable[Mapping[str, object]],
) -> str:
    rows = list(components)
    sessions = [
        row for row in rows if row.get("doc_type") == dm.SourceDocType.TRANSCRIPT_SESSION
    ]
    chunks = [
        row for row in rows if row.get("doc_type") == dm.SourceDocType.CONVERSATION_CHUNK
    ]
    bundles = [
        row for row in rows if row.get("doc_type") == dm.SourceDocType.TOOL_EVIDENCE_BUNDLE
    ]
    observed_at_start, observed_at_end = dm.observed_time_bounds(
        sessions=sessions,
        chunks=chunks,
    )
    return dm.build_source_hash(
        (str(row.get("content_hash") or "") for row in chunks),
        (str(row.get("coverage_hash") or "") for row in bundles),
        observed_at_start=observed_at_start,
        observed_at_end=observed_at_end,
        conversation_revision_tokens=(str(row.get("revision_token") or "") for row in chunks),
        tool_evidence_revision_tokens=(str(row.get("revision_token") or "") for row in bundles),
    )


def _read_currentness_pointer(
    *,
    store: CouchDBSourceStore,
    session_id_hash: str,
    budget: dict[str, int],
    controls_may_be_in_flight: bool = False,
) -> tuple[dict | None, dict | None]:
    """Read the active pointer and verify it against the session control documents.

    Controls (pointer candidates, members, manifest) without a pointer are a
    permanent orphan and fail closed, unless the caller already observed the
    session without any controls earlier in the same bounded read; then they
    belong to an activation still in flight and the read must be retried.
    """
    in_flight_error = (
        SourceRevisionSnapshotChangedError
        if controls_may_be_in_flight
        else SourceRevisionResolutionError
    )
    pointer_id = dm.active_source_revision_pointer_doc_id(session_id_hash)
    pointer = _get_bounded_currentness_document(
        store=store,
        document_id=pointer_id,
        max_response_bytes=SOURCE_CURRENTNESS_MAX_POINTER_BYTES,
        reason_code="source_revision_pointer_bytes_exceeded",
    )
    candidates = list(
        _iter_bounded_currentness_documents(
            store=store,
            session_id_hash=session_id_hash,
            doc_type=dm.SourceDocType.ACTIVE_SOURCE_REVISION,
            fields=_CURRENTNESS_POINTER_FIELDS,
            budget=budget,
        )
    )
    if pointer is None:
        if candidates:
            raise in_flight_error("active source revision pointer is invalid")
        orphan_member = next(
            _iter_bounded_currentness_documents(
                store=store,
                session_id_hash=session_id_hash,
                doc_type=dm.SourceDocType.SOURCE_REVISION_MEMBER,
                fields=_CURRENTNESS_MEMBER_FIELDS,
                budget=budget,
            ),
            None,
        )
        orphan_manifest = next(
            _iter_bounded_currentness_documents(
                store=store,
                session_id_hash=session_id_hash,
                doc_type=dm.SourceDocType.SOURCE_REVISION_MANIFEST,
                fields=["_id", "doc_type", "session_id_hash", "source_revision"],
                budget=budget,
            ),
            None,
        )
        if orphan_member is not None or orphan_manifest is not None:
            raise in_flight_error(
                "active source revision controls exist without an active pointer"
            )
        return None, None
    if not isinstance(pointer, Mapping):
        raise SourceRevisionResolutionError("active source revision pointer is invalid")
    parsed_pointer = _parse_pointer(pointer, session_id_hash=session_id_hash)
    if (
        len(candidates) != 1
        or str(candidates[0].get("_id") or "") != pointer_id
        or _parse_pointer(candidates[0], session_id_hash=session_id_hash) != parsed_pointer
    ):
        raise SourceRevisionResolutionError("active source revision pointer is invalid")
    return dict(pointer), parsed_pointer


def _active_currentness_components(
    *,
    store: CouchDBSourceStore,
    session_id_hash: str,
    parsed_pointer: Mapping[str, str],
    budget: dict[str, int],
) -> list[dict[str, str]]:
    manifest = _get_bounded_currentness_document(
        store=store,
        document_id=str(parsed_pointer["manifest_id"]),
        max_response_bytes=SOURCE_CURRENTNESS_MAX_MANIFEST_BYTES,
        reason_code="source_revision_manifest_bytes_exceeded",
    )
    if manifest is None:
        raise SourceRevisionResolutionError(
            "active source revision manifest is missing",
            reason_code="active_source_manifest_missing",
        )

    if not isinstance(manifest, Mapping):
        raise SourceRevisionResolutionError(
            "active source revision manifest is invalid",
            reason_code="active_source_manifest_invalid",
        )
    raw_members = manifest.get("members")
    if (
        isinstance(raw_members, list)
        and len(raw_members) > SOURCE_CURRENTNESS_MAX_MANIFEST_MEMBERS
    ):
        raise SourceRevisionCurrentnessLimitError(
            "source revision currentness manifest member limit exceeded; session remains pending",
            reason_code="source_revision_manifest_members_exceeded",
        )
    manifest_size = _encoded_json_size(
        manifest,
        limit=SOURCE_CURRENTNESS_MAX_MANIFEST_BYTES,
    )
    if manifest_size > SOURCE_CURRENTNESS_MAX_MANIFEST_BYTES:
        raise SourceRevisionCurrentnessLimitError(
            "source revision currentness manifest-byte limit exceeded; session remains pending",
            reason_code="source_revision_manifest_bytes_exceeded",
        )
    # Manifest transport size is already enforced by SOURCE_CURRENTNESS_MAX_MANIFEST_BYTES.
    _consume_currentness_row(budget)
    members = _parse_manifest(
        manifest,
        session_id_hash=session_id_hash,
        active_revision=parsed_pointer["active_revision"],
        expected_manifest_hash=parsed_pointer["manifest_hash"],
        expected_source_hash=parsed_pointer["source_hash"],
    )
    members_by_id = {str(member["member_id"]): member for member in members}
    members_by_source = {str(member["source_document_id"]): member for member in members}
    if len(members_by_id) != len(members) or len(members_by_source) != len(members):
        raise SourceRevisionResolutionError(
            "active source revision membership is invalid",
            reason_code="active_source_membership_invalid",
        )

    member_fields_by_source: dict[str, dict[str, str]] = {}
    seen_member_ids: set[str] = set()
    member_budget = _child_currentness_budget(budget)
    for member_document in _iter_bounded_currentness_documents(
        store=store,
        session_id_hash=session_id_hash,
        doc_type=dm.SourceDocType.SOURCE_REVISION_MEMBER,
        fields=_CURRENTNESS_MEMBER_FIELDS,
        selector={"source_revision": parsed_pointer["active_revision"]},
        budget=member_budget,
    ):
        member_id = str(member_document.get("member_id") or "")
        membership = members_by_id.get(member_id)
        if membership is None or member_id in seen_member_ids:
            raise SourceRevisionResolutionError(
                "active source revision member is invalid",
                reason_code="active_source_member_invalid",
            )

        seen_member_ids.add(member_id)
        source_document_id = str(membership["source_document_id"])
        member_fields_by_source[source_document_id] = _validate_member_record(
            member=member_document,
            session_id_hash=session_id_hash,
            source_revision=parsed_pointer["active_revision"],
            membership=membership,
        )
    if set(member_fields_by_source) != set(members_by_source):
        raise SourceRevisionResolutionError(
            "active source revision member is missing",
            reason_code="active_source_member_missing",
        )

    components: list[dict[str, str]] = []
    seen_source_ids: set[str] = set()
    source_budget = _child_currentness_budget(member_budget)
    for doc_type in _SOURCE_MEMBER_TYPES:
        for source_document in _iter_bounded_currentness_documents(
            store=store,
            session_id_hash=session_id_hash,
            doc_type=doc_type,
            fields=None,
            budget=source_budget,
        ):
            source_id = str(source_document.get("_id") or "")
            membership = members_by_source.get(source_id)
            if membership is None:
                continue
            if source_id in seen_source_ids:
                raise SourceRevisionResolutionError("active source revision source is duplicated")
            seen_source_ids.add(source_id)
            if "__source_document_hash" in source_document:
                descriptor = _source_member_descriptor_from_streamed_document(
                    source_document,
                    session_id_hash=session_id_hash,
                )
                if any(
                    descriptor.get(key) != member_fields_by_source[source_id].get(key)
                    for key in descriptor
                ):
                    raise SourceRevisionResolutionError(
                        "active source revision source changed"
                    )
            else:
                descriptor = _validate_source_document_against_member(
                    source=source_document,
                    session_id_hash=session_id_hash,
                    member_fields=member_fields_by_source[source_id],
                )
            components.append(
                _currentness_component(
                    source_document,
                    budget=source_budget,
                    validated_descriptor=descriptor,
                )
            )
    budget["compact_bytes"] = source_budget["compact_bytes"]
    budget["rows"] = max(budget["rows"], member_budget["rows"], source_budget["rows"])
    if seen_source_ids != set(members_by_source):
        raise SourceRevisionResolutionError(
            "active source revision source is missing",
            reason_code="active_source_source_missing",
        )
    return components


def _has_material_hash_field(document: Mapping[str, object]) -> bool:
    return any(
        str(document.get(field) or "")
        for field in ("content_hash", "coverage_hash", "source_hash")
    )


def _legacy_currentness_components(
    *,
    store: CouchDBSourceStore,
    session_id_hash: str,
    budget: dict[str, int],
) -> list[dict[str, str]]:
    components: list[dict[str, str]] = []
    for doc_type in (
        dm.SourceDocType.TRANSCRIPT_SESSION,
        dm.SourceDocType.CONVERSATION_CHUNK,
        dm.SourceDocType.TOOL_EVIDENCE_BUNDLE,
    ):
        fields = _CURRENTNESS_LEGACY_FIELDS.get(doc_type)
        for document in _iter_bounded_currentness_documents(
            store=store,
            session_id_hash=session_id_hash,
            doc_type=doc_type,
            fields=fields,
            budget=budget,
        ):
            if _is_immutable_source_copy(document):
                continue
            if doc_type == dm.SourceDocType.TRANSCRIPT_SESSION and "body" in document:
                raise SourceRevisionResolutionError(
                    "transcript session currentness record unexpectedly contains a body"
                )
            full_document = False
            if (
                doc_type == dm.SourceDocType.TOOL_EVIDENCE_BUNDLE
                and "__source_document_hash" not in document
                and not _has_material_hash_field(document)
            ):
                doc_id = str(document.get("_id") or "")
                if not doc_id:
                    raise SourceRevisionResolutionError(
                        "source revision currentness requires a material hash for body-free source types"
                    )
                loaded = _get_bounded_currentness_document(
                    store=store,
                    document_id=doc_id,
                    max_response_bytes=currentness_page_bytes(),
                    reason_code="source_revision_page_bytes_exceeded",
                )
                if (
                    loaded is None
                    or _is_immutable_source_copy(loaded)
                    or str(loaded.get("session_id_hash") or "") != session_id_hash
                    or str(loaded.get("doc_type") or "") != doc_type
                ):
                    raise SourceRevisionResolutionError(
                        "source revision currentness member changed during scan"
                    )
                document = loaded
                full_document = True
            components.append(
                _currentness_component(
                    document, budget=budget, full_document=full_document
                )
            )
    return components


def _doc_type_index(store: CouchDBSourceStore) -> list[str] | str:
    """Resolve the by-doc_type Mango index descriptor on HTTP stores."""
    if not getattr(store, "base_url", ""):
        return ""
    try:
        status, payload = store._request("GET", f"/{store.db}/_index")  # type: ignore[attr-defined]
    except Exception:
        return ""
    if status != 200:
        return ""
    for index in payload.get("indexes") or []:
        if not isinstance(index, dict) or index.get("partial_filter_selector"):
            continue
        definition = index.get("def")
        if not isinstance(definition, dict) or definition.get("partial_filter_selector"):
            continue
        if index.get("name") == "by_type" and definition.get("fields") == [{"doc_type": "asc"}]:
            ddoc = str(index.get("ddoc") or "").removeprefix("design/")
            if ddoc:
                return [ddoc, "by_type"]
    return ""


_ID_SORT = [{"_id": "asc"}]


def _id_prefix_selector(doc_type: str, prefix: str) -> dict:
    """Mango selector for the documents of session ids sharing ``prefix``.

    Every per-session document id starts with ``<doc_type>:<session hex>``, so a
    hex prefix is a contiguous ``_id`` range. Combined with ``_ID_SORT`` this
    makes Mango use the ``_all_docs`` index instead of post-filtering a whole
    doc-type index scan, which is what bounds a sliced full walk.
    """
    if not prefix:
        return {}
    return {"_id": {"$gte": f"{doc_type}:{prefix}", "$lt": f"{doc_type}:{prefix}\uffff"}}


def _session_first_index(store: CouchDBSourceStore) -> list[str] | str:
    """Resolve a session_id_hash-leading Mango index descriptor on HTTP stores."""
    if not getattr(store, "base_url", ""):
        return ""
    try:
        status, payload = store._request("GET", f"/{store.db}/_index")  # type: ignore[attr-defined]
    except Exception:
        return ""
    if status != 200:
        return ""
    sid_field = {"session_id_hash": "asc"}
    type_field = {"doc_type": "asc"}
    exact: list[list[str]] = []
    session_only: list[list[str]] = []
    for index in payload.get("indexes") or []:
        if not isinstance(index, dict) or index.get("partial_filter_selector"):
            continue
        definition = index.get("def")
        if not isinstance(definition, dict) or definition.get("partial_filter_selector"):
            continue
        fields = definition.get("fields")
        if not isinstance(fields, list) or not fields or fields[0] != sid_field:
            continue
        ddoc = str(index.get("ddoc") or "").removeprefix("design/")
        name = str(index.get("name") or "")
        if not ddoc or not name:
            continue
        descriptor = [ddoc, name]
        if len(fields) >= 2 and fields[1] == type_field:
            exact.append(descriptor)
        elif len(fields) == 1:
            session_only.append(descriptor)
    # sorted() keeps the forced hint deterministic when several indexes qualify.
    return sorted(exact)[0] if exact else (sorted(session_only)[0] if session_only else "")


def iter_legacy_source_hashes(
    store: CouchDBSourceStore,
    *,
    page_size: int = LEGACY_SOURCE_SCAN_PAGE_SIZE,
    selector: dict | None = None,
    session_id_hashes: set[str] | None = None,
    session_id_prefix: str = "",
    max_sessions: int = 0,
    progress_callback=None,
) -> dict[str, str]:
    """Fence-guarded legacy hash scan.

    The scan reads fence (update sequence) before and after collection. A
    move means a concurrent write may have produced a torn mix of chunk and
    bundle versions, so the collection is retried; if it keeps moving, an
    empty result is returned and callers fall back to the per-session
    resolver instead of trusting a mixed snapshot. An unreadable fence
    keeps the previous unfenced behavior.
    """
    for _attempt in range(SOURCE_CURRENTNESS_MAX_RETRIES + 1):
        fence = SourceResolutionMemo._source_change_fence(store)
        hashes = _iter_legacy_source_hashes_once(
            store,
            page_size=page_size,
            selector=selector,
            session_id_hashes=session_id_hashes,
            session_id_prefix=session_id_prefix,
            max_sessions=max_sessions,
            progress_callback=progress_callback,
        )
        if not fence or SourceResolutionMemo._source_change_fence(store) == fence:
            return hashes
    return {}


def _iter_legacy_source_hashes_once(
    store: CouchDBSourceStore,
    *,
    page_size: int = LEGACY_SOURCE_SCAN_PAGE_SIZE,
    selector: dict | None = None,
    session_id_hashes: set[str] | None = None,
    session_id_prefix: str = "",
    max_sessions: int = 0,
    progress_callback=None,
) -> dict[str, str]:
    """Compute legacy currentness hashes with bounded, indexed reads.

    One indexed transcript_session pass discovers the session universe; the
    chunk and evidence passes are scoped to those sessions with a selector.
    Cost scales with the sessions under consideration instead of a full walk
    of all three document types. Sessions omitted by the cap, or with invalid
    control data, are left to the caller's fail-closed per-session resolver.
    """
    progress_seen = 0
    components_by_session: dict[str, list[dict[str, str]]] = {}
    budgets: dict[str, dict[str, int]] = {}
    invalid: set[str] = set()
    total_compact_bytes = 0
    max_total_compact_bytes = legacy_scan_max_total_compact_bytes()
    bodyless_bundle_candidates: dict[str, str] = {}
    base_selector = dict(selector or {})
    if session_id_hashes is not None:
        base_selector["session_id_hash"] = {
            "$in": sorted(str(sid) for sid in session_id_hashes)
        }
    scan_kwargs: dict[str, object] = {"page_size": max(1, int(page_size))}
    use_index = _doc_type_index(store)
    if use_index:
        # The by_type index bounds each bookmark page to one doc type; without
        # it Mango walks the whole database for every page.
        scan_kwargs.update(use_index=use_index, allow_fallback=False)

    def _collect(document: dict, doc_type: str) -> None:
        nonlocal total_compact_bytes, progress_seen
        # Real documents examined, including ones that are skipped or fail
        # closed below: the caller only needs to know the scan is advancing.
        if progress_callback is not None:
            progress_seen += 1
            progress_callback(progress_seen, 0)
        session_id_hash = str(document.get("session_id_hash") or "")
        if not session_id_hash or session_id_hash in invalid:
            return
        if total_compact_bytes >= max_total_compact_bytes:
            invalid.add(session_id_hash)
            components_by_session.pop(session_id_hash, None)
            return
        if _is_immutable_source_copy(document):
            return
        if doc_type == dm.SourceDocType.TRANSCRIPT_SESSION and "body" in document:
            invalid.add(session_id_hash)
            components_by_session.pop(session_id_hash, None)
            return
        if (
            doc_type == dm.SourceDocType.TOOL_EVIDENCE_BUNDLE
            and "__source_document_hash" not in document
            and not _has_material_hash_field(document)
        ):
            doc_id = str(document.get("_id") or "")
            if not doc_id or doc_id in bodyless_bundle_candidates:
                invalid.add(session_id_hash)
                components_by_session.pop(session_id_hash, None)
                return
            bodyless_bundle_candidates[doc_id] = session_id_hash
            return
        budget = budgets.setdefault(session_id_hash, {"rows": 0, "compact_bytes": 0})
        compact_before = budget["compact_bytes"]
        try:
            _consume_currentness_row(budget)
            component = _currentness_component(document, budget=budget)
        except SourceRevisionResolutionError:
            invalid.add(session_id_hash)
            components_by_session.pop(session_id_hash, None)
            return
        total_compact_bytes += budget["compact_bytes"] - compact_before
        if total_compact_bytes > max_total_compact_bytes:
            invalid.add(session_id_hash)
            components_by_session.pop(session_id_hash, None)
            return
        components_by_session.setdefault(session_id_hash, []).append(component)

    # Phase 1: one bounded, indexed pass discovers the session universe.
    # A session-id prefix (full-walk slice) bounds this pass to one id range:
    # the range forces the _all_docs index, so the by_type hint must give way.
    session_selector = dict(base_selector)
    session_scan_kwargs = dict(scan_kwargs)
    if session_id_prefix:
        session_selector.update(
            _id_prefix_selector(dm.SourceDocType.TRANSCRIPT_SESSION, session_id_prefix)
        )
        session_scan_kwargs.pop("use_index", None)
        session_scan_kwargs.pop("allow_fallback", None)
        session_scan_kwargs["sort"] = _ID_SORT
    for document in store.iter_by_type(
        dm.SourceDocType.TRANSCRIPT_SESSION,
        fields=_CURRENTNESS_LEGACY_FIELDS.get(dm.SourceDocType.TRANSCRIPT_SESSION),
        selector=session_selector,
        limit=max(0, int(max_sessions)),
        **session_scan_kwargs,
    ):
        _collect(document, dm.SourceDocType.TRANSCRIPT_SESSION)

    candidates = {
        sid for sid in components_by_session if sid not in invalid
    } | set(bodyless_bundle_candidates.values())
    if not candidates:
        return {}

    # Multi-session $in selectors are unusable here: CouchDB expands $in into
    # an OR that times out once doc_type is combined with it, and a session-first
    # index hint does not help. Pin every child query to exactly one session.
    child_selector = {
        key: value for key, value in base_selector.items() if key != "session_id_hash"
    }
    bounded_children = len(candidates) <= LEGACY_SCAN_SELECTOR_MAX_SESSIONS
    child_scan_kwargs = scan_kwargs
    if bounded_children:
        # by_type post-filters session_id_hash after walking every chunk/bundle;
        # the session-leading index keeps each $eq query to one session's rows.
        session_index = _session_first_index(store)
        if (
            getattr(store, "base_url", "")
            and callable(getattr(store, "_request", None))
            and not session_index
        ):
            # Fail closed instead of silently reverting to the full walk: the
            # per-session resolver still marks every unverified session.
            raise SourceRevisionResolutionError(
                "legacy scan session-leading Mango index unavailable"
            )
        if session_index:
            child_scan_kwargs = {
                **scan_kwargs,
                "use_index": session_index,
                "allow_fallback": False,
            }
    # Above the cap, the acknowledged by_type full-scan fallback keeps the
    # explicit hint and omits the session filter entirely. The candidate check
    # below still bounds which documents contribute to the hash.

    def _iter_child_documents(
        doc_type: str,
        fields: list[str] | None,
        sessions: list[str | None],
        selector_extra: dict | None = None,
    ):
        for session_id_hash in sessions:
            query_selector = dict(child_selector)
            if session_id_hash is not None:
                query_selector["session_id_hash"] = {"$eq": session_id_hash}
            if selector_extra:
                query_selector.update(selector_extra)
            scan = child_scan_kwargs
            if session_id_hash is None and session_id_prefix:
                # Above the per-session cap the child pass has no session
                # filter; bound it to this walk slice instead of the whole
                # corpus. The id range needs the _all_docs index, so the
                # by_type hint cannot stay.
                query_selector.update(_id_prefix_selector(doc_type, session_id_prefix))
                scan = {
                    key: value
                    for key, value in child_scan_kwargs.items()
                    if key not in {"use_index", "allow_fallback"}
                }
                scan["sort"] = _ID_SORT
            yield from store.iter_by_type(
                doc_type,
                fields=fields,
                selector=query_selector,
                **scan,
            )

    child_sessions: list[str | None] = sorted(candidates) if bounded_children else [None]
    # Phase 2: child documents are only read for the discovered sessions.
    for doc_type in (
        dm.SourceDocType.CONVERSATION_CHUNK,
        dm.SourceDocType.TOOL_EVIDENCE_BUNDLE,
    ):
        for document in _iter_child_documents(
            doc_type, _CURRENTNESS_LEGACY_FIELDS.get(doc_type), child_sessions
        ):
            if str(document.get("session_id_hash") or "") not in candidates:
                continue
            _collect(document, doc_type)

    if bodyless_bundle_candidates:
        # Second bounded pass verifies full documents for hashless metadata-only
        # tool_evidence_bundles so body-bearing tampering still fails closed.
        bodyless_sessions: list[str | None] = (
            sorted(set(bodyless_bundle_candidates.values()))
            if bounded_children
            else [None]
        )
        seen_bodyless_ids: set[str] = set()
        try:
            for document in _iter_child_documents(
                dm.SourceDocType.TOOL_EVIDENCE_BUNDLE,
                None,
                bodyless_sessions,
                {
                    "$or": [
                        {"content_hash": {"$exists": False}},
                        {"content_hash": ""},
                        {"content_hash": None},
                    ]
                },
            ):
                doc_id = str(document.get("_id") or "")
                expected_sid = bodyless_bundle_candidates.get(doc_id)
                if not expected_sid:
                    continue
                if doc_id in seen_bodyless_ids:
                    invalid.add(expected_sid)
                    components_by_session.pop(expected_sid, None)
                    continue
                seen_bodyless_ids.add(doc_id)
                if expected_sid in invalid:
                    continue
                if (
                    _is_immutable_source_copy(document)
                    or str(document.get("doc_type") or "") != dm.SourceDocType.TOOL_EVIDENCE_BUNDLE
                    or str(document.get("session_id_hash") or "") != expected_sid
                    or _has_material_hash_field(document)
                ):
                    invalid.add(expected_sid)
                    components_by_session.pop(expected_sid, None)
                    continue
                budget = budgets.setdefault(expected_sid, {"rows": 0, "compact_bytes": 0})
                compact_before = budget["compact_bytes"]
                try:
                    _consume_currentness_row(budget)
                    component = _currentness_component(
                        document, budget=budget, full_document=True
                    )
                except SourceRevisionResolutionError:
                    invalid.add(expected_sid)
                    components_by_session.pop(expected_sid, None)
                    continue
                total_compact_bytes += budget["compact_bytes"] - compact_before
                if total_compact_bytes > max_total_compact_bytes:
                    invalid.add(expected_sid)
                    components_by_session.pop(expected_sid, None)
                    continue
                components_by_session.setdefault(expected_sid, []).append(component)
        except Exception as exc:
            if getattr(exc, "code", "") != "couchdb_response_too_large":
                raise
        for doc_id, expected_sid in bodyless_bundle_candidates.items():
            if doc_id not in seen_bodyless_ids:
                invalid.add(expected_sid)
                components_by_session.pop(expected_sid, None)

    hashes: dict[str, str] = {}
    for session_id_hash, components in components_by_session.items():
        if session_id_hash in invalid:
            continue
        try:
            hashes[session_id_hash] = _source_hash_from_currentness_components(components)
        except (SourceRevisionResolutionError, ValueError, KeyError):
            continue
    return hashes

def iter_active_source_hashes(
    store: CouchDBSourceStore, *, page_size: int = 256, progress_callback=None,
    id_prefix: str = "",
) -> tuple[dict[str, str], set[str]]:
    """Collect verified current source hashes with two paged control scans.

    Selection previously resolved a drift-fenced currentness hash per session,
    which is thousands of member reads. Pointer and manifest control documents
    are validated here (including manifest hash), so a missing or tampered
    control record cannot mark a session current. Sessions without a verified
    active revision are absent and fall back to the full resolver.

    ``invalid`` collects every session the bulk scan could not verify:
    unparseable pointers, pointers whose designated manifest is missing or
    fails validation, and orphan manifests with no pointer. Callers must
    route those sessions to the full resolver instead of the legacy fast
    path. A ``couchdb_response_too_large`` transport error aborts the scan
    the same way instead of failing the whole selection.
    """

    def _is_response_too_large(exc: Exception) -> bool:
        return getattr(exc, "code", "") == "couchdb_response_too_large"

    invalid: set[str] = set()
    pointers: dict[str, dict] = {}
    scanned = 0
    try:
        for pointer in store.iter_by_type(
            dm.SourceDocType.ACTIVE_SOURCE_REVISION,
            fields=[
                "_id",
                "doc_type",
                "session_id_hash",
                "active_revision",
                "manifest_id",
                "manifest_hash",
                "source_hash",
            ],
            selector=_id_prefix_selector(
                dm.SourceDocType.ACTIVE_SOURCE_REVISION, id_prefix
            ),
            sort=_ID_SORT if id_prefix else None,
            page_size=page_size,
        ):
            scanned += 1
            if progress_callback is not None:
                progress_callback(scanned, 0)
            session_id_hash = str(pointer.get("session_id_hash") or "")
            if not session_id_hash:
                continue
            try:
                pointers[session_id_hash] = _parse_pointer(
                    pointer, session_id_hash=session_id_hash
                )
            except SourceRevisionResolutionError:
                invalid.add(session_id_hash)
                continue
    except Exception as exc:
        if not _is_response_too_large(exc):
            raise
        invalid.update(pointers)
        return {}, invalid

    hashes: dict[str, str] = {}
    orphan_sessions: set[str] = set()
    try:
        for manifest in store.iter_by_type(
            dm.SourceDocType.SOURCE_REVISION_MANIFEST,
            fields=[
                "_id",
                "doc_type",
                "session_id_hash",
                "source_revision",
                "source_hash",
                "manifest_hash",
                "members",
                "provenance",
            ],
            selector=_id_prefix_selector(
                dm.SourceDocType.SOURCE_REVISION_MANIFEST, id_prefix
            ),
            sort=_ID_SORT if id_prefix else None,
            page_size=page_size,
        ):
            scanned += 1
            if progress_callback is not None:
                progress_callback(scanned, 0)
            session_id_hash = str(manifest.get("session_id_hash") or "")
            if not session_id_hash:
                continue
            parsed = pointers.get(session_id_hash)
            if parsed is None:
                orphan_sessions.add(session_id_hash)
                continue
            if str(manifest.get("_id") or "") != parsed["manifest_id"]:
                # Past immutable revision manifest: the pointer designates
                # the current one, so this alone does not invalidate.
                continue
            try:
                _parse_manifest(
                    manifest,
                    session_id_hash=session_id_hash,
                    active_revision=parsed["active_revision"],
                    expected_manifest_hash=parsed["manifest_hash"],
                    expected_source_hash=parsed["source_hash"],
                )
            except SourceRevisionResolutionError:
                invalid.add(session_id_hash)
                continue
            hashes[session_id_hash] = str(parsed["source_hash"])
    except Exception as exc:
        if not _is_response_too_large(exc):
            raise
    invalid.update(sid for sid in pointers if sid not in hashes)
    invalid.update(orphan_sessions - set(hashes))
    return hashes, invalid


def source_hash_from_active_pointer(
    *,
    session_id_hash: str,
    store: CouchDBSourceStore,
) -> str | None:
    """Read a verified active source hash from its control documents only.

    Selection needs the *current* source hash to compare against projection
    state, but it does not need to re-validate every member body: activation
    already did that. Two bounded control reads plus the manifest-hash check
    preserve the same hash identity without hundreds of member requests.
    Returns ``None`` when no active revision is available (legacy/unpinned) or
    the control documents fail validation, so callers can fall back to the
    full drift-fenced currentness resolver.
    """
    try:
        pointer = _get_bounded_currentness_document(
            store=store,
            document_id=dm.active_source_revision_pointer_doc_id(session_id_hash),
            max_response_bytes=SOURCE_CURRENTNESS_MAX_POINTER_BYTES,
            reason_code="source_revision_pointer_bytes_exceeded",
        )
        if pointer is None:
            return None
        parsed = _parse_pointer(pointer, session_id_hash=session_id_hash)
        manifest = _get_bounded_currentness_document(
            store=store,
            document_id=parsed["manifest_id"],
            max_response_bytes=SOURCE_CURRENTNESS_MAX_MANIFEST_BYTES,
            reason_code="source_revision_manifest_bytes_exceeded",
        )
        if manifest is None:
            return None
        _parse_manifest(
            manifest,
            session_id_hash=session_id_hash,
            active_revision=parsed["active_revision"],
            expected_manifest_hash=parsed["manifest_hash"],
            expected_source_hash=parsed["source_hash"],
        )
        return str(parsed["source_hash"])
    except SourceRevisionResolutionError:
        return None


def _currentness_budget(
    max_rows: int | None = None, deadline: float | None = None
) -> dict[str, int]:
    budget = {"rows": 0, "compact_bytes": 0}
    if max_rows is not None:
        budget["max_rows"] = int(max_rows)
    if deadline is not None:
        budget["deadline"] = float(deadline)
    return budget


def _child_currentness_budget(parent: dict[str, int]) -> dict[str, int]:
    """A per-collection budget that keeps the parent's caps and deadline."""
    child = {"rows": 0, "compact_bytes": int(parent.get("compact_bytes", 0))}
    for key in ("max_rows", "deadline"):
        value = parent.get(key)
        if value is not None:
            child[key] = value
    return child


def resolve_source_hash_for_currentness(
    *,
    session_id_hash: str,
    store: CouchDBSourceStore,
    max_rows: int | None = None,
    deadline: float | None = None,
) -> str:
    """Resolve one source hash using bounded pages and a drift-fenced snapshot.

    Active revisions are validated against their immutable manifest/member
    descriptors while each full source document is resident in one bounded
    page. Legacy scans run twice and must agree, then re-check that no active
    pointer appeared mid-read; a same-session change causes one safe retry, and
    continued churn returns an explicit pending/blocked error rather than mixed
    or superseded hashes.

    This is a hash-metadata comparison only: bodies are never loaded, so a
    stored body that no longer matches its ``content_hash`` still reads as
    "unchanged" here. Content validation belongs to the materialize path, where
    ``resolve_active_source_revision`` re-hashes each resident body.
    """

    dm.assert_hash_like("session_id_hash", session_id_hash)
    activation_in_flight = False
    for attempt in range(SOURCE_CURRENTNESS_MAX_RETRIES + 1):
        budget = _currentness_budget(max_rows, deadline)
        try:
            pointer, parsed_pointer = _read_currentness_pointer(
                store=store,
                session_id_hash=session_id_hash,
                budget=budget,
                controls_may_be_in_flight=activation_in_flight,
            )
        except SourceRevisionSnapshotChangedError:
            if attempt >= SOURCE_CURRENTNESS_MAX_RETRIES:
                break
            continue
        if parsed_pointer is None:
            first_hash = _source_hash_from_currentness_components(
                _legacy_currentness_components(
                    store=store,
                    session_id_hash=session_id_hash,
                    budget=_currentness_budget(max_rows, deadline),
                )
            )
            second_hash = _source_hash_from_currentness_components(
                _legacy_currentness_components(
                    store=store,
                    session_id_hash=session_id_hash,
                    budget=_currentness_budget(max_rows, deadline),
                )
            )
            if first_hash == second_hash:
                # Activation keeps the legacy origin documents and only adds
                # immutable copies plus a pointer, so two matching legacy scans
                # cannot see a revision that was published mid-read. Re-read the
                # pointer before trusting the legacy hash; a pointer that appeared
                # means the active path must decide.
                try:
                    _, parsed_pointer_after = _read_currentness_pointer(
                        store=store,
                        session_id_hash=session_id_hash,
                        budget=budget,
                        controls_may_be_in_flight=True,
                    )
                except SourceRevisionSnapshotChangedError:
                    activation_in_flight = True
                else:
                    if parsed_pointer_after is None:
                        return first_hash
            if attempt >= SOURCE_CURRENTNESS_MAX_RETRIES:
                break
            continue
        components = _active_currentness_components(
            store=store,
            session_id_hash=session_id_hash,
            parsed_pointer=parsed_pointer,
            budget=budget,
        )
        source_hash = _source_hash_from_currentness_components(components)
        if source_hash != parsed_pointer["source_hash"]:
            raise SourceRevisionResolutionError(
                "active source revision hash changed",
                reason_code="active_source_hash_changed",
            )
        pointer_after = _get_bounded_currentness_document(
            store=store,
            document_id=dm.active_source_revision_pointer_doc_id(session_id_hash),
            max_response_bytes=SOURCE_CURRENTNESS_MAX_POINTER_BYTES,
            reason_code="source_revision_pointer_bytes_exceeded",
        )
        if pointer_after == pointer:
            return source_hash
        if attempt >= SOURCE_CURRENTNESS_MAX_RETRIES:
            break
    raise SourceRevisionSnapshotChangedError(
        "source revision changed during bounded currentness read; retry session later"
    )


def activate_source_revision(
    *,
    session_id_hash: str,
    store: CouchDBSourceStore,
    source_document_ids: Iterable[str] | None = None,
    provenance: Mapping[str, str] | None = None,
    expected_predecessor: ResolvedSourceRevision | None = None,
) -> ResolvedSourceRevision:
    """Create immutable revision records and CAS the active pointer once.

    The current member set is read twice.  Any changed, missing, or newly-added
    source member between immutable manifest construction and pointer movement
    aborts activation instead of publishing a partial revision. When a caller
    supplies a resolved predecessor, its active identity (or explicit legacy
    pointer absence) must still match before any immutable records are staged.
    """

    dm.assert_hash_like("session_id_hash", session_id_hash)
    normalized_provenance = _validate_provenance(provenance)
    pointer_id = dm.active_source_revision_pointer_doc_id(session_id_hash)
    previous_pointer = store.get(pointer_id)
    parsed_previous_pointer: dict | None = None
    expected_pointer_rev = ""
    if previous_pointer is not None:
        parsed_previous_pointer = _parse_pointer(
            previous_pointer,
            session_id_hash=session_id_hash,
        )
        expected_pointer_rev = str(previous_pointer.get("_rev") or "")
        if not expected_pointer_rev:
            raise SourceStoreConflict("active source revision pointer revision is missing")
    _assert_expected_predecessor(
        expected_predecessor,
        current_pointer=parsed_previous_pointer,
        session_id_hash=session_id_hash,
    )

    selected_source_document_ids = (
        _normalize_source_document_ids(source_document_ids)
        if source_document_ids is not None
        else None
    )
    source_documents = (
        _load_allowlisted_documents(
            store=store,
            session_id_hash=session_id_hash,
            source_document_ids=selected_source_document_ids,
        )
        if selected_source_document_ids is not None
        else _load_legacy_documents(store=store, session_id_hash=session_id_hash)
    )
    if not source_documents:
        raise SourceStoreConflict("source revision has no source documents")
    session_documents = [
        document
        for document in source_documents
        if document.get("doc_type") == dm.SourceDocType.TRANSCRIPT_SESSION
    ]
    if len(session_documents) != 1:
        raise SourceStoreConflict("source revision session contract is invalid")
    session_document = session_documents[0]
    provider = str(session_document.get("provider") or "")
    project = str(session_document.get("project") or "")
    if not provider or not project or any(
        str(document.get("provider") or "") != provider
        or str(document.get("project") or "") != project
        for document in source_documents
    ):
        raise SourceStoreConflict("source revision source contract is invalid")

    try:
        origin_source_revision = _source_document_set_revision(
            source_documents,
            session_id_hash=session_id_hash,
        )
        snapshot_documents = _snapshot_source_documents(
            documents=source_documents,
            session_id_hash=session_id_hash,
        )
        snapshot_source_document_ids = tuple(
            str(document.get("_id") or "") for document in snapshot_documents
        )
        if not all(snapshot_source_document_ids):
            raise SourceStoreConflict("source revision snapshot document is invalid")
        for document in snapshot_documents:
            store.put_if_absent(document)
        staged_source_documents = _load_allowlisted_documents(
            store=store,
            session_id_hash=session_id_hash,
            source_document_ids=snapshot_source_document_ids,
        )
        descriptors = [
            _source_member_descriptor(document, session_id_hash=session_id_hash)
            for document in staged_source_documents
        ]
        source_hash = _source_hash(staged_source_documents)
    except (SourceRevisionResolutionError, SourceStoreConflict, TypeError, ValueError) as exc:
        raise SourceStoreConflict("source revision source contract is invalid") from exc
    source_revision = _source_revision(descriptors)
    members: list[dict] = []
    for descriptor in descriptors:
        member_id = dm.source_revision_member_doc_id(
            session_id_hash,
            source_revision,
            str(descriptor["source_document_id"]),
        )
        member_hash = _member_hash(
            session_id_hash=session_id_hash,
            source_revision=source_revision,
            descriptor=descriptor,
            member_id=member_id,
        )
        membership = {"member_id": member_id, **descriptor, "member_hash": member_hash}
        member_document = _control_document_base(
            doc_id=member_id,
            doc_type=dm.SourceDocType.SOURCE_REVISION_MEMBER,
            session_document=session_document,
            session_id_hash=session_id_hash,
        )
        member_document.update({"source_revision": source_revision, **membership})
        store.put_if_absent(member_document)
        members.append(membership)

    manifest_id = dm.source_revision_manifest_doc_id(session_id_hash, source_revision)
    manifest_hash = _manifest_hash(
        session_id_hash=session_id_hash,
        source_revision=source_revision,
        source_hash=source_hash,
        members=members,
        provenance=normalized_provenance,
    )
    manifest = _control_document_base(
        doc_id=manifest_id,
        doc_type=dm.SourceDocType.SOURCE_REVISION_MANIFEST,
        session_document=session_document,
        session_id_hash=session_id_hash,
    )
    manifest.update(
        {
            "source_revision": source_revision,
            "source_hash": source_hash,
            "members": sorted(members, key=lambda member: str(member["member_id"])),
            "provenance": normalized_provenance,
            "manifest_hash": manifest_hash,
        }
    )
    existing_manifest = store.get(manifest_id)
    if existing_manifest is None:
        try:
            store.put_if_absent(manifest)
        except SourceStoreConflict:
            existing_manifest = store.get(manifest_id)
            if existing_manifest is None:
                raise
    if existing_manifest is not None:
        manifest_hash = _reusable_manifest_hash(
            manifest=existing_manifest,
            session_id_hash=session_id_hash,
            source_revision=source_revision,
            source_hash=source_hash,
            members=members,
            requested_provenance=normalized_provenance,
        )

    current_documents = _load_allowlisted_documents(
        store=store,
        session_id_hash=session_id_hash,
        source_document_ids=snapshot_source_document_ids,
    )
    try:
        current_descriptors = [
            _source_member_descriptor(document, session_id_hash=session_id_hash)
            for document in current_documents
        ]
    except (SourceRevisionResolutionError, TypeError, ValueError) as exc:
        raise SourceStoreConflict("source revision source changed during activation") from exc
    if sorted(current_descriptors, key=lambda item: str(item["source_document_id"])) != sorted(
        descriptors, key=lambda item: str(item["source_document_id"])
    ):
        raise SourceStoreConflict("source revision source changed during activation")

    pointer = _control_document_base(
        doc_id=pointer_id,
        doc_type=dm.SourceDocType.ACTIVE_SOURCE_REVISION,
        session_document=session_document,
        session_id_hash=session_id_hash,
    )
    pointer.update(
        {
            "active_revision": source_revision,
            "manifest_id": manifest_id,
            "manifest_hash": manifest_hash,
            "source_hash": source_hash,
        }
    )
    if expected_predecessor is not None and expected_predecessor.is_legacy_unpinned:
        _assert_legacy_predecessor_unchanged(
            expected_predecessor=expected_predecessor,
            store=store,
            session_id_hash=session_id_hash,
        )
    if previous_pointer is not None:
        # The pointer revision alone cannot attest the immutable member/source
        # records it references. Re-resolve the previous active revision at the
        # last possible point before its CAS. After this check, supported store
        # writes cannot change any membered source document; the store-level
        # immutable-member contract closes the remaining API-write race.
        try:
            resolve_active_source_revision(
                store=store,
                session_id_hash=session_id_hash,
            )
        except SourceRevisionResolutionError as exc:
            raise SourceStoreConflict(
                "active source revision integrity changed before pointer transition"
            ) from exc
    store.put_if_revision(pointer, expected_rev=expected_pointer_rev)
    activated = resolve_active_source_revision(store=store, session_id_hash=session_id_hash)

    # The pointer only references immutable copies, so a mutable origin write
    # cannot corrupt the active resolver. It can still make a just-published
    # revision stale. Initial legacy activation below has enough authority to
    # converge the entire discovered origin set; every other caller must see a
    # retryable fail-closed result rather than a false success.
    latest_input_documents = _load_allowlisted_documents(
        store=store,
        session_id_hash=session_id_hash,
        source_document_ids=tuple(
            str(document.get("_id") or "") for document in source_documents
        ),
    )
    origin_drifted = _source_document_set_revision(
        latest_input_documents,
        session_id_hash=session_id_hash,
    ) != origin_source_revision
    if origin_drifted and (previous_pointer is not None or selected_source_document_ids is not None):
        raise SourceStoreConflict("source revision origin changed during activation")

    # An initial unpinned activation necessarily discovers the legacy input
    # set. A writer can append a source document after the final pre-CAS reload
    # but before the pointer move. Recheck that same initial input once and,
    # when it grew, create one explicit allowlisted successor. This never
    # broadens an already-active resolver and stops with a conflict if a second
    # change prevents a stable result.
    if previous_pointer is not None or selected_source_document_ids is not None:
        return activated
    latest_legacy_documents = _load_legacy_documents(
        store=store,
        session_id_hash=session_id_hash,
    )
    if not origin_drifted and _source_document_set_revision(
        latest_legacy_documents,
        session_id_hash=session_id_hash,
    ) == origin_source_revision:
        return activated

    successor_source_document_ids = tuple(
        sorted(str(document.get("_id") or "") for document in latest_legacy_documents)
    )
    successor = activate_source_revision(
        store=store,
        session_id_hash=session_id_hash,
        source_document_ids=successor_source_document_ids,
        provenance=_successor_provenance(
            store=store,
            predecessor=activated,
            provenance=normalized_provenance,
        ),
        expected_predecessor=activated,
    )
    final_legacy_documents = _load_legacy_documents(
        store=store,
        session_id_hash=session_id_hash,
    )
    if _source_document_set_revision(
        final_legacy_documents,
        session_id_hash=session_id_hash,
    ) != _source_document_set_revision(
        latest_legacy_documents,
        session_id_hash=session_id_hash,
    ):
        raise SourceStoreConflict("initial legacy source set did not converge")
    return successor


__all__ = [
    "ResolvedSourceRevision",
    "SourceRevisionResolutionError",
    "active_source_origin_document_ids",
    "activate_source_revision",
    "build_temporal_metadata_successor_documents",
    "build_revision_scoped_source_documents",
    "resolve_active_source_revision",
    "resolve_active_source_revision_from_snapshot",
    "source_document_set_revision",
]
