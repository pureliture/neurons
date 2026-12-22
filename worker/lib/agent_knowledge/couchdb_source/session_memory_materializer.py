"""Materialize RetiredIndexBridge session-memory from the CouchDB source plane.

The derived ``session-memory`` document must let normal recall work from RetiredIndexBridge
*alone* (requirement: normal recall does not fetch CouchDB evidence refs). So the
materializer embeds the conversation chunk bodies and the *full* tool evidence
summaries from the bounded bundles into one public-safe session-memory body.

Materialization-loss safety (design): if the store holds fewer conversation
chunks or tool evidence bundles than the coverage manifest expects, the result is
marked not-fully-materialized and projection is refused (fail-closed), keeping
the CouchDB source intact.
"""

from __future__ import annotations

import copy
import datetime
import logging
import threading
import time
from collections import OrderedDict
from dataclasses import dataclass, field
from typing import Iterable, Mapping, Protocol, runtime_checkable

from ..rag_ingress.pg_embedding_chunks import (
    PG_INPUT_POLICY_VERSION,
    TERMINAL_INPUT_REASONS,
)
from ..session_memory.chunk_overlap import ChunkView, canonicalize_chunk_views

from .document_model import (
    OwnershipViolation,
    ProjectionStatus,
    SourceDocType,
    INDEX_RECALL_PROFILE,
    active_source_revision_pointer_doc_id,
    assert_index_target_allowed,
    build_coverage_manifest_document,
    build_projection_state_document,
    build_source_revision_token,
    coverage_manifest_doc_id,
    observed_time_bounds,
    projection_state_doc_id,
    retention_manifest_doc_id,
    session_doc_id as session_source_doc_id,
    sha256_hash,
)
from .hermes_project_scope import (
    INCONSISTENT_HERMES_PROJECT_SCOPE,
    decide_hermes_project_scope,
)
from .source_revision import (
    METADATA_ONLY_BUNDLE_EXCLUSION,
    ResolvedSourceRevision,
    SourceResolutionMemo,
    resolve_active_source_hash,
    resolve_active_source_revision,
    resolve_legacy_source_metadata,
)
from .source_store import CouchDBSourceStore, SourceStoreConflict, SourceStoreError


@dataclass(frozen=True)
class MaterializedSessionMemory:
    session_id_hash: str
    provider: str
    project: str
    target_profile: str
    body: str
    content_hash: str
    conversation_chunk_count: int
    tool_evidence_bundle_count: int
    fully_materialized: bool
    source_hash: str = ""
    observed_at_start: str = ""
    observed_at_end: str = ""
    materialized_at: str = ""
    notes: tuple[str, ...] = field(default_factory=tuple)
    excluded_document_counts: Mapping[str, int] = field(default_factory=dict)
    conversation_views: tuple[ChunkView, ...] = field(default_factory=tuple)
    tool_evidence_bodies: tuple[str, ...] = field(default_factory=tuple)

    def to_projection_document(self) -> dict:
        return {
            "target_profile": self.target_profile,
            "session_id_hash": self.session_id_hash,
            "provider": self.provider,
            "project": self.project,
            "body": self.body,
            "content_hash": self.content_hash,
            "conversation_chunk_count": self.conversation_chunk_count,
            "tool_evidence_bundle_count": self.tool_evidence_bundle_count,
            "source_hash": self.source_hash,
            "observed_at_start": self.observed_at_start,
            "observed_at_end": self.observed_at_end,
            "materialized_at": self.materialized_at,
            "conversation_views": self.conversation_views,
            "tool_evidence_bodies": self.tool_evidence_bodies,
            "excluded_document_counts": dict(self.excluded_document_counts),
        }


def upsert_transcript_session_aggregate(
    *,
    store: CouchDBSourceStore,
    incoming: dict,
):
    """Merge one live chunk's session envelope without erasing derived state."""

    return store.merge_transcript_session_aggregate(incoming=incoming)


@runtime_checkable
class SessionMemoryProjector(Protocol):
    def project(self, *, target_profile: str, document: dict) -> str: ...


class RecordingSessionMemoryProjector:
    """Test/dry-run projector. Records calls and rejects non-session-memory targets."""

    def __init__(self) -> None:
        self.calls: list[dict] = []

    def project(self, *, target_profile: str, document: dict) -> str:
        assert_index_target_allowed(target_profile)  # transcript-memory rejected
        ref = "session-memory-ref-" + str(document.get("content_hash", "")).split(":")[-1][:12]
        self.calls.append({"target_profile": target_profile, "content_hash": document.get("content_hash")})
        return ref


def _coverage_manifest_matches(
    persisted: Mapping[str, object] | None,
    *,
    expected_hash: str,
    chunk_count: int,
    bundle_count: int,
    manifest_id: str | None,
) -> bool:
    """True when a persisted manifest already records one resolved source set."""

    if not isinstance(persisted, Mapping) or not persisted or not expected_hash:
        return False
    if str(persisted.get("source_hash") or "") != expected_hash:
        return False
    if int(persisted.get("conversation_chunk_count") or 0) != int(chunk_count):
        return False
    if int(persisted.get("tool_evidence_bundle_count") or 0) != int(bundle_count):
        return False
    if manifest_id is not None and str(
        persisted.get("active_source_manifest_id") or ""
    ) != manifest_id:
        return False
    return True


def coverage_manifest_is_current(
    *,
    session_id_hash: str,
    store: CouchDBSourceStore,
    resolved: ResolvedSourceRevision,
) -> dict | None:
    """Return the persisted coverage manifest when it already records ``resolved``.

    This is the same predicate :func:`update_coverage_with_tool_evidence` uses for
    convergence, evaluated *before* rebuilding the manifest so a verified
    duplicate delivery can skip an expensive legacy load. A ``None`` result means
    the manifest is missing or stale.
    """

    if resolved.is_legacy_unpinned:
        if not resolved.sessions:
            return None
        if str(resolved.sessions[0].get("source_hash") or "") != resolved.source_hash:
            return None
        manifest_id = None
    else:
        if not resolved.manifest_id:
            return None
        manifest_id = resolved.manifest_id
    persisted = store.get(coverage_manifest_doc_id(session_id_hash))
    if not _coverage_manifest_matches(
        persisted,
        expected_hash=str(resolved.source_hash or ""),
        chunk_count=len(resolved.conversation_chunks),
        bundle_count=len(resolved.tool_evidence_bundles),
        manifest_id=manifest_id,
    ):
        return None
    return persisted


_COVERAGE_TOKEN_FIELDS = (
    "_id",
    "doc_type",
    "session_id_hash",
    "content_hash",
    "coverage_hash",
    "observed_at_start",
    "observed_at_end",
    "turn_start_index",
    "turn_end_index",
    "part_index",
    "part_count",
    "char_start",
    "char_end",
    "evidence_index_start",
    "evidence_index_end",
)
# The live worker delivers one chunk per message for a session that may hold
# thousands of chunks. Rebuilding the whole-session coverage aggregate per
# message is O(n) CouchDB document reads per delivery. One verified aggregate per
# session lets each subsequent delivery apply its own appended chunk instead.
_COVERAGE_AGGREGATE_MAX_ENTRIES = 128
_COVERAGE_AGGREGATE_TTL_SECONDS = 1800.0


@dataclass
class _CoverageAggregate:
    """In-process mirror of the persisted coverage aggregate for one session."""

    manifest_rev: str
    chunks: dict[str, dict]
    bundles: dict[str, dict]
    expires_at: float
    retention_manifest_rev: str = ""


_COVERAGE_AGGREGATES: "OrderedDict[str, _CoverageAggregate]" = OrderedDict()
_COVERAGE_AGGREGATES_LOCK = threading.Lock()
_COVERAGE_REBUILD_LOCKS: "OrderedDict[str, threading.Lock]" = OrderedDict()
_COVERAGE_REBUILD_LOCKS_GUARD = threading.Lock()
_COVERAGE_REBUILD_LOCKS_MAX_ENTRIES = 256


def _coverage_rebuild_lock(session_id_hash: str) -> threading.Lock:
    """One first-rebuild per session, so a concurrent batch does not stampede."""

    with _COVERAGE_REBUILD_LOCKS_GUARD:
        lock = _COVERAGE_REBUILD_LOCKS.get(session_id_hash)
        if lock is None:
            lock = threading.Lock()
            _COVERAGE_REBUILD_LOCKS[session_id_hash] = lock
        _COVERAGE_REBUILD_LOCKS.move_to_end(session_id_hash)
        while len(_COVERAGE_REBUILD_LOCKS) > _COVERAGE_REBUILD_LOCKS_MAX_ENTRIES:
            _COVERAGE_REBUILD_LOCKS.popitem(last=False)
        return lock


def _coverage_token_record(document: Mapping[str, object]) -> dict:
    """Keep only the scalar fields the source-hash token reads."""

    return {
        name: copy.deepcopy(document[name])
        for name in _COVERAGE_TOKEN_FIELDS
        if name in document
    }


def _forget_coverage_aggregate(session_id_hash: str) -> None:
    with _COVERAGE_AGGREGATES_LOCK:
        _COVERAGE_AGGREGATES.pop(session_id_hash, None)


def _retention_manifest_rev(store: CouchDBSourceStore, session_id_hash: str) -> str:
    """Revision fence for retention writes against this session's cached aggregate.

    A non-dry ``apply_retention`` always rewrites the retention manifest, so
    its revision changes when retention may have deleted chunk/bundle tokens
    the cached aggregate still mirrors (without touching coverage revision).
    """
    document = store.get(retention_manifest_doc_id(session_id_hash))
    return str(document.get("_rev") or "") if document else ""


def _remember_coverage_aggregate(
    *,
    session_id_hash: str,
    manifest_rev: str,
    chunks: Iterable[Mapping[str, object]],
    bundles: Iterable[Mapping[str, object]],
    retention_manifest_rev: str = "",
) -> None:
    if not manifest_rev:
        return
    entry = _CoverageAggregate(
        manifest_rev=str(manifest_rev),
        chunks={str(doc.get("_id") or ""): _coverage_token_record(doc) for doc in chunks},
        bundles={str(doc.get("_id") or ""): _coverage_token_record(doc) for doc in bundles},
        expires_at=time.monotonic() + _COVERAGE_AGGREGATE_TTL_SECONDS,
        retention_manifest_rev=str(retention_manifest_rev or ""),
    )
    with _COVERAGE_AGGREGATES_LOCK:
        _COVERAGE_AGGREGATES.pop(session_id_hash, None)
        _COVERAGE_AGGREGATES[session_id_hash] = entry
        while len(_COVERAGE_AGGREGATES) > _COVERAGE_AGGREGATE_MAX_ENTRIES:
            _COVERAGE_AGGREGATES.popitem(last=False)


def _forget_coverage_aggregate_if_rev(session_id_hash: str, manifest_rev: str) -> None:
    """Drop the cached aggregate only while it still carries ``manifest_rev``."""

    with _COVERAGE_AGGREGATES_LOCK:
        entry = _COVERAGE_AGGREGATES.get(session_id_hash)
        if entry is not None and entry.manifest_rev == manifest_rev:
            _COVERAGE_AGGREGATES.pop(session_id_hash, None)


def _apply_coverage_delta(
    *,
    session_id_hash: str,
    store: CouchDBSourceStore,
    appended_documents: Iterable[Mapping[str, object]],
) -> dict | None:
    """Apply one appended chunk to the verified aggregate, or return ``None``.

    ``None`` means the caller must fall back to the authoritative whole-session
    rebuild: no verified aggregate, a stale manifest revision (another writer
    updated coverage), or an unexpected appended document type.

    The cache lock is held only to snapshot and publish the aggregate; all
    CouchDB I/O runs outside it so one session's slow store cannot stall
    unrelated deliveries. The manifest write is conditional on the verified
    revision (``put_if_revision``): a concurrent writer in another process
    that rebuilt coverage after our check turns the write into a conflict,
    which falls back to the authoritative rebuild instead of overwriting
    the newer manifest with this delta's stale aggregate.
    """

    appended = [dict(document) for document in appended_documents]
    if not appended:
        return None
    manifest_id = coverage_manifest_doc_id(session_id_hash)
    session_id = session_source_doc_id(session_id_hash)
    with _COVERAGE_AGGREGATES_LOCK:
        entry = _COVERAGE_AGGREGATES.get(session_id_hash)
        if entry is None:
            return None
        if entry.expires_at <= time.monotonic():
            _COVERAGE_AGGREGATES.pop(session_id_hash, None)
            return None
        expected_rev = entry.manifest_rev
        expected_retention_rev = entry.retention_manifest_rev
        chunks = dict(entry.chunks)
        bundles = dict(entry.bundles)
    persisted = store.get(manifest_id)
    if persisted is None or str(persisted.get("_rev") or "") != expected_rev:
        # Another writer rebuilt coverage since our snapshot.
        _forget_coverage_aggregate_if_rev(session_id_hash, expected_rev)
        return None
    if store.get(active_source_revision_pointer_doc_id(session_id_hash)) is not None:
        # An activation pins the source set; its coverage identity is
        # different from the legacy aggregate this entry mirrors.
        _forget_coverage_aggregate_if_rev(session_id_hash, expected_rev)
        return None
    if _retention_manifest_rev(store, session_id_hash) != expected_retention_rev:
        # Retention rewrote its manifest since this aggregate was verified; it
        # may have deleted cached chunk/bundle documents without touching the
        # coverage revision. Fall back to the authoritative rebuild.
        _forget_coverage_aggregate_if_rev(session_id_hash, expected_rev)
        return None
    # The authoritative resolver can fingerprint a bodyless bundle by
    # ``document_hash``; this aggregate only reproduces tokens built from
    # ``content_hash``. Any such member forces the full rebuild.
    if any(not str(row.get("content_hash") or "") for row in bundles.values()):
        _forget_coverage_aggregate_if_rev(session_id_hash, expected_rev)
        return None
    for document in appended:
        record = _coverage_token_record(document)
        doc_id = str(record.get("_id") or "")
        if not doc_id or not str(record.get("content_hash") or ""):
            return None
        if str(record.get("session_id_hash") or session_id_hash) != session_id_hash:
            return None
        kind = str(record.get("doc_type") or "")
        target = (
            chunks
            if kind == SourceDocType.CONVERSATION_CHUNK
            else bundles
            if kind == SourceDocType.TOOL_EVIDENCE_BUNDLE
            else None
        )
        if target is None:
            return None
        if doc_id in target and target[doc_id] != record:
            return None
        target[doc_id] = record
    session_document = store.get(session_id)
    sessions = [session_document] if session_document is not None else []
    chunk_rows = list(chunks.values())
    bundle_rows = list(bundles.values())
    observed_at_start, observed_at_end = _observed_bounds(
        sessions=sessions,
        chunks=chunk_rows,
        bundles=bundle_rows,
    )
    doc = build_coverage_manifest_document(
        session_id_hash=session_id_hash,
        provider=str(persisted.get("provider") or ""),
        project=str(persisted.get("project") or ""),
        conversation_chunk_count=len(chunk_rows),
        tool_evidence_bundle_count=len(bundle_rows),
        conversation_content_hashes=[row.get("content_hash", "") for row in chunk_rows],
        tool_evidence_coverage_hashes=[row.get("coverage_hash", "") for row in bundle_rows],
        source_locator_hash=str(persisted.get("source_locator_hash") or ""),
        ledger_comparison=persisted.get("ledger_comparison"),
        project_authority=persisted.get("project_authority"),
        observed_at_start=observed_at_start,
        observed_at_end=observed_at_end,
        conversation_revision_tokens=[
            build_source_revision_token(row, material_hash_field="content_hash")
            for row in chunk_rows
        ],
        tool_evidence_revision_tokens=[
            build_source_revision_token(row, material_hash_field="content_hash")
            for row in bundle_rows
        ],
    )
    try:
        stored = store.put_if_revision(doc, expected_rev=expected_rev)
    except SourceStoreConflict:
        # A concurrent writer moved the manifest after our revision check;
        # writing this stale aggregate would erase its newer chunks.
        _forget_coverage_aggregate_if_rev(session_id_hash, expected_rev)
        return None
    if sessions:
        session_doc = dict(sessions[0])
        session_doc.update(
            {
                "started_at": observed_at_start
                or str(session_doc.get("started_at") or ""),
                "ended_at": observed_at_end or str(session_doc.get("ended_at") or ""),
                "observed_at_start": observed_at_start,
                "observed_at_end": observed_at_end,
                "source_hash": str(doc.get("source_hash") or ""),
            }
        )
        store.merge_transcript_session_aggregate(
            incoming=session_doc,
            source_hash_authoritative=True,
        )
    with _COVERAGE_AGGREGATES_LOCK:
        current = _COVERAGE_AGGREGATES.get(session_id_hash)
        if current is not None and current.manifest_rev != expected_rev:
            # A concurrent rebuild published a newer verified aggregate;
            # drop the cache rather than resurrect this delta's snapshot.
            _COVERAGE_AGGREGATES.pop(session_id_hash, None)
        else:
            _COVERAGE_AGGREGATES.pop(session_id_hash, None)
            _COVERAGE_AGGREGATES[session_id_hash] = _CoverageAggregate(
                manifest_rev=str(stored.rev or ""),
                chunks=chunks,
                bundles=bundles,
                expires_at=time.monotonic() + _COVERAGE_AGGREGATE_TTL_SECONDS,
                retention_manifest_rev=_retention_manifest_rev(store, session_id_hash),
            )
    return doc


def update_coverage_with_tool_evidence(
    *,
    session_id_hash: str,
    store: CouchDBSourceStore,
    memo: SourceResolutionMemo | None = None,
    appended_documents: Iterable[Mapping[str, object]] | None = None,
    progress_callback=None,
) -> dict | None:
    """Rebuild the per-session coverage manifest with current tool evidence counts.

    Preserves the project_authority / ledger_comparison blocks from the existing
    manifest written during historical import.

    ``appended_documents`` are source members this delivery just wrote. When a
    verified whole-session aggregate from a previous delivery is still current
    (its manifest revision is unchanged) they are applied to it instead of
    re-reading the session, which keeps per-chunk delivery O(1) in CouchDB reads.
    Any doubt falls back to the authoritative rebuild.
    """

    coverage_progress = _coverage_progress_emitter(progress_callback)
    if appended_documents is None:
        return _rebuild_coverage(
            session_id_hash=session_id_hash,
            store=store,
            memo=memo,
            progress_callback=coverage_progress,
        )
    delta = _safe_coverage_delta(
        session_id_hash=session_id_hash,
        store=store,
        appended_documents=appended_documents,
    )
    if delta is not None:
        return delta
    # A cold process sees one message per session at a time. Serialize the first
    # rebuild so a concurrent batch does not run N whole-session reads against
    # the same session; the waiters then apply their own chunk to the new
    # aggregate instead of rebuilding.
    with _coverage_rebuild_lock(session_id_hash):
        delta = _safe_coverage_delta(
            session_id_hash=session_id_hash,
            store=store,
            appended_documents=appended_documents,
        )
        if delta is not None:
            return delta
        return _rebuild_coverage(
            session_id_hash=session_id_hash,
            store=store,
            memo=memo,
            progress_callback=coverage_progress,
        )


def _safe_coverage_delta(
    *,
    session_id_hash: str,
    store: CouchDBSourceStore,
    appended_documents: Iterable[Mapping[str, object]],
) -> dict | None:
    try:
        return _apply_coverage_delta(
            session_id_hash=session_id_hash,
            store=store,
            appended_documents=appended_documents,
        )
    except (SourceStoreConflict, SourceStoreError):
        _forget_coverage_aggregate(session_id_hash)
        return None


def _rebuild_coverage(
    *,
    session_id_hash: str,
    store: CouchDBSourceStore,
    memo: SourceResolutionMemo | None,
    progress_callback=None,
) -> dict | None:
    for attempt in range(3):
        if attempt and memo is not None:
            # A retry exists because the previous snapshot lost a concurrent
            # source update; observe fresh tokens rather than reusing it.
            memo.observe_write(session_id_hash, store)
        snapshot = _coverage_snapshot_parts(
            session_id_hash=session_id_hash,
            store=store,
            memo=memo,
            progress_callback=progress_callback,
        )
        if snapshot is None:
            return None
        doc = snapshot.doc
        sessions = snapshot.sessions
        observed_at_start = snapshot.observed_at_start
        observed_at_end = snapshot.observed_at_end
        is_legacy_unpinned = snapshot.is_legacy_unpinned
        store.put(doc)
        # An active source revision pins the exact source document bytes.  Writing
        # materialization bookkeeping back into that transcript-session document
        # would itself change pinned membership.  Legacy sessions keep the
        # compatibility aggregate update; pinned sessions keep currentness on the
        # coverage/projection documents instead.
        if sessions and is_legacy_unpinned:
            session_doc = dict(sessions[0])
            session_doc.update(
                {
                    "started_at": observed_at_start
                    or str(session_doc.get("started_at") or ""),
                    "ended_at": observed_at_end or str(session_doc.get("ended_at") or ""),
                    "observed_at_start": observed_at_start,
                    "observed_at_end": observed_at_end,
                    "source_hash": str(doc.get("source_hash") or ""),
                }
            )
            store.merge_transcript_session_aggregate(
                incoming=session_doc,
                source_hash_authoritative=True,
            )
            if memo is not None:
                # The aggregate document is a source member; its observed bounds
                # and source hash feed the next resolution.
                memo.observe_write(session_id_hash, store)

        # CouchDB's generic 409 retry can legally write a stale aggregate whose
        # revision was computed before a concurrent distinct chunk arrived.
        # Re-read the live source hash after the writes and converge only when
        # the persisted manifest and session row cover it. A legacy session's
        # hash covers counts/revision tokens, so the first snapshot's metadata
        # stays valid when the hash still matches; no second full-body resolve
        # (or memo entry holding bodies) is needed. Pinned sessions keep the
        # full refresh because their manifest identity must be revalidated too.
        if is_legacy_unpinned:
            current_hash = resolve_active_source_hash(
                session_id_hash=session_id_hash,
                store=store,
                memo=memo,
                refresh=True,
            )
            if not current_hash:
                continue
            current_doc = dict(doc)
            current_doc["source_hash"] = current_hash
            session_doc_id = str(sessions[0].get("_id") or "") if sessions else ""
            session_current = store.get(session_doc_id) if session_doc_id else None
            current_sessions = [session_current] if session_current is not None else []
            current_is_legacy_unpinned = True
        else:
            current = _coverage_snapshot(
                session_id_hash=session_id_hash,
                store=store,
                memo=memo,
                refresh=True,
                progress_callback=progress_callback,
            )
            if current is None:
                continue
            (
                current_doc,
                current_sessions,
                _current_start,
                _current_end,
                current_is_legacy_unpinned,
            ) = current
        persisted = store.get(coverage_manifest_doc_id(session_id_hash)) or {}
        session_current = current_sessions[0] if current_sessions else {}
        expected_hash = str(current_doc.get("source_hash") or "")
        if _coverage_manifest_matches(
            persisted,
            expected_hash=expected_hash,
            chunk_count=int(current_doc.get("conversation_chunk_count") or 0),
            bundle_count=int(current_doc.get("tool_evidence_bundle_count") or 0),
            manifest_id=(
                None
                if current_is_legacy_unpinned
                else str(current_doc.get("active_source_manifest_id") or "")
            ),
        ) and (
            not current_sessions
            or not current_is_legacy_unpinned
            or str(session_current.get("source_hash") or "") == expected_hash
        ):
            if current_is_legacy_unpinned:
                _remember_coverage_aggregate(
                    session_id_hash=session_id_hash,
                    manifest_rev=str(persisted.get("_rev") or ""),
                    chunks=snapshot.chunks,
                    bundles=snapshot.bundles,
                    retention_manifest_rev=_retention_manifest_rev(
                        store, session_id_hash
                    ),
                )
            return current_doc
    raise SourceStoreError("coverage manifest did not converge after concurrent source updates")


@dataclass(frozen=True)
class _CoverageSnapshot:
    doc: dict
    sessions: list[dict]
    observed_at_start: str
    observed_at_end: str
    is_legacy_unpinned: bool
    chunks: list[dict]
    bundles: list[dict]


def _coverage_snapshot(
    *,
    session_id_hash: str,
    store: CouchDBSourceStore,
    memo: SourceResolutionMemo | None = None,
    refresh: bool = False,
    progress_callback=None,
) -> tuple[dict, list[dict], str, str, bool] | None:
    snapshot = _coverage_snapshot_parts(
        session_id_hash=session_id_hash,
        store=store,
        memo=memo,
        refresh=refresh,
        progress_callback=progress_callback,
    )
    if snapshot is None:
        return None
    return (
        snapshot.doc,
        snapshot.sessions,
        snapshot.observed_at_start,
        snapshot.observed_at_end,
        snapshot.is_legacy_unpinned,
    )


def _coverage_snapshot_parts(
    *,
    session_id_hash: str,
    store: CouchDBSourceStore,
    memo: SourceResolutionMemo | None = None,
    refresh: bool = False,
    progress_callback=None,
) -> _CoverageSnapshot | None:
    legacy = resolve_legacy_source_metadata(
        session_id_hash=session_id_hash,
        store=store,
        memo=memo,
        refresh=refresh,
        progress_callback=progress_callback,
    )
    resolved = (
        legacy
        if legacy is not None
        else resolve_active_source_revision(
            session_id_hash=session_id_hash,
            store=store,
            memo=memo,
            refresh=refresh,
            progress_callback=progress_callback,
        )
    )
    sessions = list(resolved.sessions)
    chunks = list(resolved.conversation_chunks)
    bundles = list(resolved.tool_evidence_bundles)
    existing = store.get(coverage_manifest_doc_id(session_id_hash))
    if existing is None and not chunks and not bundles:
        return None

    anchor = existing or (chunks[0] if chunks else (bundles[0] if bundles else {}))
    observed_at_start, observed_at_end = _observed_bounds(
        sessions=sessions,
        chunks=chunks,
        bundles=bundles,
    )
    doc = build_coverage_manifest_document(
        session_id_hash=session_id_hash,
        provider=str(anchor.get("provider") or ""),
        project=str(anchor.get("project") or ""),
        conversation_chunk_count=len(chunks),
        tool_evidence_bundle_count=len(bundles),
        conversation_content_hashes=[c.get("content_hash", "") for c in chunks],
        tool_evidence_coverage_hashes=[b.get("coverage_hash", "") for b in bundles],
        source_locator_hash=str(anchor.get("source_locator_hash") or ""),
        ledger_comparison=(existing or {}).get("ledger_comparison"),
        project_authority=(existing or {}).get("project_authority"),
        observed_at_start=observed_at_start,
        observed_at_end=observed_at_end,
        conversation_revision_tokens=[
            build_source_revision_token(chunk, material_hash_field="content_hash")
            for chunk in chunks
        ],
        tool_evidence_revision_tokens=[
            build_source_revision_token(bundle, material_hash_field="content_hash")
            for bundle in bundles
        ],
    )
    # The source-revision resolver is the authority for the active member set and
    # hash.  The coverage document must retain that exact identity rather than
    # derive one from an independently broadened store scan.
    doc["source_hash"] = resolved.source_hash
    if not resolved.is_legacy_unpinned:
        if not resolved.manifest_id:
            raise SourceStoreError("active source revision manifest is required")
        doc["active_source_manifest_id"] = resolved.manifest_id
    return _CoverageSnapshot(
        doc=doc,
        sessions=sessions,
        observed_at_start=observed_at_start,
        observed_at_end=observed_at_end,
        is_legacy_unpinned=resolved.is_legacy_unpinned,
        chunks=chunks,
        bundles=bundles,
    )


def _observed_bounds(
    *,
    sessions: list[dict],
    chunks: list[dict],
    bundles: list[dict] | None = None,
) -> tuple[str, str]:
    return observed_time_bounds(
        sessions=sessions,
        chunks=[*chunks, *(bundles or [])],
    )


def mark_projection_pending_if_source_changed(
    *,
    session_id_hash: str,
    provider: str,
    project: str,
    source_hash: str,
    store: CouchDBSourceStore,
    source_changed: bool,
    memo: SourceResolutionMemo | None = None,
    source_hash_is_current: bool = False,
) -> dict:
    """Flag the session's projection when ``source_hash`` moved.

    ``source_hash_is_current`` lets a caller that just resolved the authoritative
    set (and has not written a source member since) skip a second full session
    read. The call is only trusted while the persisted coverage still records
    that exact hash: a concurrent writer can advance coverage between the
    caller's resolution and this write, and downgrading its newer projection
    state to a stale ``PENDING`` would trigger a spurious rebuild. Any conflict
    retry also re-resolves, because the supplied hash may be stale by then.
    """
    del source_changed
    state_id = projection_state_doc_id(session_id_hash)
    trust_hash = bool(source_hash_is_current and source_hash)
    for _attempt in range(3):
        existing = store.get(state_id)
        if trust_hash:
            # Check coverage against the revision just read: a projection write
            # after this read fails the CAS below and the retry re-resolves the
            # authoritative hash instead of trusting the stale one.
            persisted_coverage = store.get(coverage_manifest_doc_id(session_id_hash)) or {}
            if str(persisted_coverage.get("source_hash") or "") != str(source_hash):
                # A concurrent delivery already advanced coverage; leave its newer
                # projection state untouched instead of overwriting it with ours.
                return existing or {}
        current_source_hash = (
            source_hash
            if trust_hash
            else _current_session_source_hash(
                session_id_hash=session_id_hash,
                store=store,
                memo=memo,
            )
        )
        if current_source_hash and source_hash != current_source_hash:
            return existing or {}
        if (
            existing is not None
            and str(existing.get("projection_status") or "") == ProjectionStatus.PROJECTED
            and source_hash
            and str(existing.get("projected_source_hash") or "") == source_hash
        ):
            return existing
        if (
            existing is not None
            and str(existing.get("projection_status") or "") == ProjectionStatus.PENDING
            and source_hash
            and str(existing.get("source_hash") or "") == source_hash
        ):
            return existing
        projected_source_hash = str((existing or {}).get("projected_source_hash") or "")
        if (
            not projected_source_hash
            and str((existing or {}).get("projection_status") or "")
            == ProjectionStatus.PROJECTED
        ):
            projected_source_hash = str((existing or {}).get("source_hash") or "")
        state = build_projection_state_document(
            session_id_hash=session_id_hash,
            provider=provider,
            project=project,
            projection_status=ProjectionStatus.PENDING,
            session_memory_knowledge_id=str(
                (existing or {}).get("session_memory_knowledge_id") or ""
            ),
            active_content_hash=str((existing or {}).get("active_content_hash") or ""),
            source_hash=source_hash,
            projected_source_hash=projected_source_hash,
            materialized_at=str((existing or {}).get("materialized_at") or ""),
        )
        if (existing or {}).get("backend_receipts"):
            state["backend_receipts"] = (existing or {})["backend_receipts"]
        try:
            store.put_if_revision(
                state,
                expected_rev=str((existing or {}).get("_rev") or ""),
            )
        except SourceStoreConflict:
            # A writer moved the state or the source between our read and CAS.
            # The supplied hash can no longer be trusted, so re-resolve.
            trust_hash = False
            continue
        return store.get(state_id) or state
    raise SourceStoreConflict("projection pending conflict retry exhausted")


def _chunk_to_view(chunk: dict) -> ChunkView:
    # `... or <default>` (not get's default) so a present-but-None field coerces to the
    # default rather than the string "None"/an int error.
    return ChunkView(
        content_hash=str(chunk.get("content_hash") or ""),
        turn_start_index=int(chunk.get("turn_start_index") or 0),
        turn_end_index=int(chunk.get("turn_end_index") or 0),
        part_index=int(chunk.get("part_index") or 1),
        part_count=int(chunk.get("part_count") or 1),
        char_start=int(chunk.get("char_start") or 0),
        char_end=int(chunk.get("char_end") or 0),
        redaction_version=str(chunk.get("redaction_version") or ""),
        text=str(chunk.get("body") or ""),
    )


def _emit_progress(progress_callback, stage: str, done: int, total: int) -> None:
    """Telemetry must never break materialization."""

    if progress_callback is None:
        return
    try:
        progress_callback(stage, int(done), int(total))
    except Exception:
        return


_COVERAGE_PROGRESS_STEP = 64


def _coverage_progress_emitter(progress_callback):
    """Adapt two-arg source resolution counters to the three-arg progress API.

    Emits the first counter, then every ``_COVERAGE_PROGRESS_STEP`` documents
    (and the final counter when total is known) so long coverage rebuilds show
    real forward movement in container logs without flooding them.
    """

    if progress_callback is None:
        return None
    last = 0

    def emit(done: int, total: int) -> None:
        nonlocal last
        done, total = int(done), int(total)
        if done <= 0:
            return
        if done < last:
            last = 0
        if last == 0 or done - last >= _COVERAGE_PROGRESS_STEP or (total and done >= total):
            last = done
            _emit_progress(progress_callback, "materialization", done, total)

    return emit


def materialize_session_memory(
    *,
    session_id_hash: str,
    store: CouchDBSourceStore,
    progress_callback=None,
) -> MaterializedSessionMemory:
    """Materialize the resolved source revision into one session-memory body.

    Resolution validates every source document's full descriptor, including its
    body and redaction/parser/chunker provenance, against the active member
    record. Materialization then re-resolves that revision and re-hashes the
    resident conversation and evidence bodies against their content hashes;
    both layers fail closed on mismatch.
    """

    def _fetched(done: int, total: int) -> None:
        _emit_progress(progress_callback, "materialization", done, total)

    resolved = resolve_active_source_revision(
        session_id_hash=session_id_hash,
        store=store,
        progress_callback=_fetched if progress_callback is not None else None,
    )
    sessions = list(resolved.sessions)
    chunks = list(resolved.conversation_chunks)
    bundles = list(resolved.tool_evidence_bundles)
    coverage = store.get(coverage_manifest_doc_id(session_id_hash))

    provider = sessions[0].get("provider", "") if sessions else (chunks[0].get("provider", "") if chunks else "")
    project = sessions[0].get("project", "") if sessions else (chunks[0].get("project", "") if chunks else "")
    # Same policy as the graph lane (llm_brain_core.runtime): one session must
    # not be admitted here and refused there. Inconsistent scope is recorded as
    # a note and fails materialization closed below.
    scope = decide_hermes_project_scope(
        sessions + chunks + bundles,
        provider=str(provider or ""),
        session_project=str(project or ""),
        session_doc_ids=frozenset(str(doc.get("_id") or "") for doc in sessions if doc.get("_id")),
    )
    if not scope.inconsistent:
        project = scope.canonical_project

    chunks = sorted(chunks, key=lambda d: (d.get("turn_start_index", 0), d.get("_id", "")))
    bundles = sorted(bundles, key=lambda d: d.get("part_index", 0))

    # De-overlap same-session chunks for the body only: a re-shipped grown session can
    # store a longer chunk that subsumes an earlier shorter one. Counts/coverage below
    # stay on the STORED `chunks`, so the coverage gate is unaffected.
    body_views, overlap_report = canonicalize_chunk_views([_chunk_to_view(chunk) for chunk in chunks])
    tool_evidence_bodies = tuple(
        str(bundle.get("body", "")).rstrip() for bundle in bundles
    )
    total_segments = len(body_views) + len(tool_evidence_bodies)

    lines = [
        f"# session-memory {provider} {project}",
        f"session_id_hash: {session_id_hash}",
        "",
        "## conversation",
    ]
    for index, view in enumerate(body_views, start=1):
        lines.append("")
        lines.append(view.text.rstrip())
        _emit_progress(progress_callback, "materialization_body", index, total_segments)
    lines.append("")
    lines.append("## tool_evidence_summary")
    for extra_index, evidence_body in enumerate(tool_evidence_bodies, start=1):
        # Full materialization: embed the bundle body so recall needs no CouchDB ref.
        lines.append("")
        lines.append(evidence_body)
        _emit_progress(
            progress_callback,
            "materialization_body",
            len(body_views) + extra_index,
            total_segments,
        )
    body = "\n".join(lines).rstrip() + "\n"

    notes: list[str] = []
    if scope.inconsistent:
        notes.append(INCONSISTENT_HERMES_PROJECT_SCOPE)
        notes.extend(scope.notes)
    elif scope.normalized_projects:
        notes.extend(scope.notes)
    if overlap_report["dropped_count"]:
        # Audit counter: how many stored chunks were de-overlapped out of the body
        # (subsumed/exact-dup). Counts/coverage below stay on the stored chunk list.
        notes.append(f"deoverlapped_{overlap_report['dropped_count']}")
    fully_materialized = True
    if coverage is not None:
        expected_chunks = int(coverage.get("conversation_chunk_count", 0))
        expected_bundles = int(coverage.get("tool_evidence_bundle_count", 0))
        excluded_bundles = int(
            (resolved.excluded_document_counts or {}).get(METADATA_ONLY_BUNDLE_EXCLUSION, 0)
        )
        if (
            len(chunks) < expected_chunks
            or len(bundles) + excluded_bundles < expected_bundles
        ):
            fully_materialized = False
            notes.append("materialization_loss")
    else:
        notes.append("no_coverage_manifest")
    if not chunks:
        fully_materialized = False
        notes.append("no_conversation_source")
    if scope.inconsistent:
        fully_materialized = False

    observed_at_start, observed_at_end = _observed_bounds(
        sessions=sessions,
        chunks=chunks,
        bundles=bundles,
    )
    source_hash = resolved.source_hash
    coverage_source_hash = str((coverage or {}).get("source_hash") or "")
    if coverage_source_hash and coverage_source_hash != source_hash:
        notes.append("coverage_source_hash_mismatch")
        # Legacy coverage manifests predate immutable source-revision identity
        # and can carry an older derivation of the same complete source set.
        # Preserve their compatibility signal as a note. Once an active
        # pointer exists, however, coverage must bind exactly to its manifest
        # source hash and mismatches are fail-closed.
        if not resolved.is_legacy_unpinned:
            fully_materialized = False
    if not resolved.is_legacy_unpinned:
        coverage_manifest_id = str((coverage or {}).get("active_source_manifest_id") or "")
        if coverage_manifest_id != str(resolved.manifest_id or ""):
            fully_materialized = False
            notes.append("coverage_active_source_manifest_mismatch")

    return MaterializedSessionMemory(
        session_id_hash=session_id_hash,
        provider=provider,
        project=project,
        target_profile=INDEX_RECALL_PROFILE,
        body=body,
        content_hash=sha256_hash(body),
        conversation_chunk_count=len(chunks),
        tool_evidence_bundle_count=len(bundles),
        excluded_document_counts=dict(resolved.excluded_document_counts),
        fully_materialized=fully_materialized,
        source_hash=source_hash,
        observed_at_start=observed_at_start,
        observed_at_end=observed_at_end,
        materialized_at=datetime.datetime.now(tz=datetime.timezone.utc).isoformat(),
        notes=tuple(notes),
        conversation_views=tuple(body_views),
        tool_evidence_bodies=tool_evidence_bodies,
    )


def _current_session_source_hash(
    *,
    session_id_hash: str,
    store: CouchDBSourceStore,
    memo: SourceResolutionMemo | None = None,
) -> str:
    # Hash-only resolution keeps the full bodies out of the request memo; an
    # empty legacy source still uses the historical projection-CAS sentinel.
    return resolve_active_source_hash(
        session_id_hash=session_id_hash,
        store=store,
        memo=memo,
    )


def _projection_state_for_materialization(
    *,
    materialized: MaterializedSessionMemory,
    existing: dict,
    projection_status: str,
    failure_reason: str = "",
    failure_source_hash: str = "",
    ref: str = "",
    backend: str = "postgres_pgvector",
    embedding_profile: str = "",
) -> dict:
    if backend == "postgres_pgvector_local":
        from ..model_connectors import LOCAL_EMBEDDING_PROFILE_ID

        profile_key = embedding_profile or LOCAL_EMBEDDING_PROFILE_ID
        doc = dict(existing) if existing else build_projection_state_document(
            session_id_hash=materialized.session_id_hash,
            provider=materialized.provider,
            project=materialized.project,
            projection_status=ProjectionStatus.PENDING,
        )
        receipts = dict(doc.get("backend_receipts") or {})
        local_map = dict(receipts.get("postgres_pgvector_local") or {})
        local_map[profile_key] = {
            "projection_status": projection_status,
            "projected_source_hash": materialized.source_hash if projection_status == ProjectionStatus.PROJECTED else "",
            "active_content_hash": materialized.content_hash if projection_status == ProjectionStatus.PROJECTED else "",
            "session_memory_knowledge_id": ref,
            "provider": materialized.provider,
            "project": materialized.project,
            "materialized_at": materialized.materialized_at,
            "failure_reason": failure_reason,
        }
        receipts["postgres_pgvector_local"] = local_map
        doc["backend_receipts"] = receipts
        if projection_status == ProjectionStatus.PROJECTED:
            # A successful local projection must not leave a stale terminal
            # failure summary behind; the attempt map above is the authority.
            doc.pop("failure_source_hash", None)
            if str(doc.get("projection_status") or "") != ProjectionStatus.PROJECTED:
                doc["failure_reason"] = ""
        else:
            if failure_source_hash:
                doc["failure_source_hash"] = failure_source_hash
            if failure_reason and str(doc.get("projection_status") or "") != ProjectionStatus.PROJECTED:
                doc["failure_reason"] = failure_reason
        return doc
    if backend == "postgres_pgvector":
        doc = dict(existing) if existing else build_projection_state_document(
            session_id_hash=materialized.session_id_hash,
            provider=materialized.provider,
            project=materialized.project,
            projection_status=ProjectionStatus.PENDING,
        )
        receipts = dict(doc.get("backend_receipts") or {})
        receipts[backend] = {
            "projection_status": projection_status,
            "projected_source_hash": materialized.source_hash if projection_status == ProjectionStatus.PROJECTED else "",
            "active_content_hash": materialized.content_hash if projection_status == ProjectionStatus.PROJECTED else "",
            "session_memory_knowledge_id": ref,
            "provider": materialized.provider,
            "project": materialized.project,
            "materialized_at": materialized.materialized_at,
            "failure_reason": failure_reason,
        }
        doc["backend_receipts"] = receipts
        if projection_status == ProjectionStatus.PROJECTED:
            doc.pop("failure_source_hash", None)
            if str(doc.get("projection_status") or "") != ProjectionStatus.PROJECTED:
                doc["failure_reason"] = ""
        else:
            if failure_source_hash:
                doc["failure_source_hash"] = failure_source_hash
            if failure_reason and str(doc.get("projection_status") or "") != ProjectionStatus.PROJECTED:
                doc["failure_reason"] = failure_reason
        return doc
    hash_field = "projected_source_hash"

    projected_source_hash = str(existing.get(hash_field) or "")
    if (
        not projected_source_hash
        and str(existing.get("projection_status") or "") == ProjectionStatus.PROJECTED
    ):
        projected_source_hash = str(existing.get("source_hash") or "")

    if projection_status == ProjectionStatus.PROJECTED:
        doc = build_projection_state_document(
            session_id_hash=materialized.session_id_hash,
            provider=materialized.provider,
            project=materialized.project,
            projection_status=projection_status,
            session_memory_knowledge_id=ref,
            active_content_hash=materialized.content_hash,
            source_hash=materialized.source_hash,
            projected_source_hash=materialized.source_hash,
            materialized_at=materialized.materialized_at,
        )
        if existing.get("backend_receipts"):
            doc["backend_receipts"] = existing["backend_receipts"]
        return doc

    doc = build_projection_state_document(
        session_id_hash=materialized.session_id_hash,
        provider=materialized.provider,
        project=materialized.project,
        projection_status=projection_status,
        failure_reason=failure_reason,
        source_hash=materialized.source_hash,
        projected_source_hash=projected_source_hash,
    )
    if existing.get("backend_receipts"):
        doc["backend_receipts"] = existing["backend_receipts"]
    return doc


PROJECTION_ATTEMPT_FIELD = "projection_attempt"
_TERMINAL_FAILURE_FIELDS = (
    "terminal_failure_policy_version",
    "terminal_failure_source_hash",
    "terminal_failure_reason",
    "terminal_failure_backend",
)


def _with_projection_attempt(
    document: dict,
    *,
    backend: str,
    status: str,
    reason: str,
    source_hash: str,
) -> dict:
    """Attach an additive attempt audit without changing the last good receipt.

    The PG selector reads this field from the top-level projection_state before
    merging ``backend_receipts``. Keeping it separate from the receipt is what
    makes a failed refresh on an already-projected session observable.
    """
    if backend not in ("postgres_pgvector", "postgres_pgvector_local"):
        return document
    updated = dict(document)
    attempts = dict(updated.get(PROJECTION_ATTEMPT_FIELD) or {})
    attempts[backend] = {
        "status": status,
        "reason": reason,
        "source_hash": source_hash,
        "recorded_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "policy_version": PG_INPUT_POLICY_VERSION,
    }
    updated[PROJECTION_ATTEMPT_FIELD] = attempts
    if status == ProjectionStatus.FAILED and reason in TERMINAL_INPUT_REASONS:
        # Top-level summary for the one-time policy-version recovery query. The
        # full attempt remains the per-backend source of truth.
        updated["terminal_failure_policy_version"] = PG_INPUT_POLICY_VERSION
        updated["terminal_failure_source_hash"] = source_hash
        updated["terminal_failure_reason"] = reason
        updated["terminal_failure_backend"] = backend
        if str(updated.get("projection_status") or "") != ProjectionStatus.PROJECTED:
            updated["failure_reason"] = reason
            updated["failure_source_hash"] = source_hash
    elif status == ProjectionStatus.PROJECTED:
        # States written before the backend discriminator existed used the
        # postgres_pgvector lane. A success in one lane must not erase the
        # other lane's still-terminal summary.
        summary_backend = str(updated.get("terminal_failure_backend") or "postgres_pgvector")
        if summary_backend == backend:
            remaining_terminal: list[tuple[str, str, dict]] = []
            for attempt_backend, attempt in attempts.items():
                if attempt_backend == backend or not isinstance(attempt, dict):
                    continue
                if (
                    attempt.get("status") == ProjectionStatus.FAILED
                    and attempt.get("reason") in TERMINAL_INPUT_REASONS
                ):
                    remaining_terminal.append((
                        str(attempt.get("recorded_at") or ""),
                        str(attempt_backend),
                        attempt,
                    ))
            if str(updated.get("projection_status") or "") != ProjectionStatus.PROJECTED:
                updated["failure_reason"] = ""
                updated.pop("failure_source_hash", None)
            if remaining_terminal:
                _recorded_at, terminal_backend, terminal_attempt = max(
                    remaining_terminal,
                    key=lambda item: (item[0], item[1]),
                )
                updated["terminal_failure_policy_version"] = (
                    terminal_attempt.get("policy_version") or PG_INPUT_POLICY_VERSION
                )
                updated["terminal_failure_source_hash"] = str(terminal_attempt.get("source_hash") or "")
                updated["terminal_failure_reason"] = str(terminal_attempt.get("reason") or "")
                updated["terminal_failure_backend"] = terminal_backend
                if str(updated.get("projection_status") or "") != ProjectionStatus.PROJECTED:
                    updated["failure_reason"] = str(terminal_attempt.get("reason") or "")
                    updated["failure_source_hash"] = str(terminal_attempt.get("source_hash") or "")
            else:
                for key in _TERMINAL_FAILURE_FIELDS:
                    updated.pop(key, None)
    return updated


def _persist_projection_attempt(
    store: CouchDBSourceStore,
    state: dict | None,
    *,
    backend: str,
    status: str,
    reason: str,
    source_hash: str,
) -> dict:
    """Best-effort audit write for early-return paths.

    A failed refresh must preserve the last successful receipt, but it must not
    disappear from observability. This writes only the additive attempt field
    and retries the projection_state CAS a small bounded number of times.
    """
    if backend not in ("postgres_pgvector", "postgres_pgvector_local") or not isinstance(state, dict) or not state.get("_id"):
        return state or {}
    doc_id = str(state["_id"])
    for _attempt in range(3):
        current = store.get(doc_id) or state
        updated = _with_projection_attempt(
            current,
            backend=backend,
            status=status,
            reason=reason,
            source_hash=source_hash,
        )
        try:
            store.put_if_revision(
                updated,
                expected_rev=str(current.get("_rev") or ""),
            )
        except SourceStoreConflict:
            continue
        return store.get(doc_id) or updated
    logging.getLogger(__name__).warning(
        "projection attempt audit skipped: backend=%s status=%s reason=%s",
        backend,
        status,
        reason,
    )
    return state


def _commit_projection_state_if_source_current(
    *,
    materialized: MaterializedSessionMemory,
    store: CouchDBSourceStore,
    projection_status: str,
    failure_reason: str = "",
    failure_source_hash: str = "",
    ref: str = "",
    backend: str = "postgres_pgvector",
    representation_receipt: dict | None = None,
    embedding_profile: str = "",
) -> tuple[str, dict]:
    from ..model_connectors import LOCAL_EMBEDDING_PROFILE_ID

    profile_key = embedding_profile or (
        str(representation_receipt.get("embedding_profile") or "")
        if isinstance(representation_receipt, dict)
        else ""
    ) or LOCAL_EMBEDDING_PROFILE_ID
    if representation_receipt is not None:
        if backend == "postgres_pgvector_local":
            from ..rag_ingress.pg_representation import valid_local_pg_receipt_metadata

            if (
                projection_status != ProjectionStatus.PROJECTED
                or not valid_local_pg_receipt_metadata(representation_receipt)
                or representation_receipt.get("receipt_version")
                != (4 if representation_receipt.get("representation") == "segment_v1" else 3)
                or representation_receipt.get("embedding_profile") != profile_key
                or any(
                    representation_receipt.get(key) != value
                    for key, value in {
                        "session_id_hash": materialized.session_id_hash,
                        "provider": materialized.provider,
                        "project": materialized.project,
                        "active_content_hash": materialized.content_hash,
                        "projected_source_hash": materialized.source_hash,
                        "session_memory_knowledge_id": ref,
                    }.items()
                )
            ):
                raise ValueError("PG local representation receipt mismatch")
        else:
            from ..rag_ingress.pg_representation import valid_pg_receipt_metadata

            if (
                backend != "postgres_pgvector"
                or projection_status != ProjectionStatus.PROJECTED
                or not valid_pg_receipt_metadata(representation_receipt)
                or representation_receipt.get("receipt_version") != 2
                or any(
                    representation_receipt.get(key) != value
                    for key, value in {
                        "session_id_hash": materialized.session_id_hash,
                        "provider": materialized.provider,
                        "project": materialized.project,
                        "active_content_hash": materialized.content_hash,
                        "projected_source_hash": materialized.source_hash,
                        "session_memory_knowledge_id": ref,
                    }.items()
                )
            ):
                raise ValueError("PG representation receipt mismatch")
    state_id = projection_state_doc_id(materialized.session_id_hash)
    for _attempt in range(3):
        if (
            _current_session_source_hash(
                session_id_hash=materialized.session_id_hash,
                store=store,
            )
            != materialized.source_hash
        ):
            existing = _persist_projection_attempt(
                store,
                store.get(state_id) or {},
                backend=backend,
                status=projection_status,
                reason=failure_reason,
                source_hash=failure_source_hash or materialized.source_hash,
            )
            return "source_revision_changed", existing
        existing = store.get(state_id) or {}
        if backend == "postgres_pgvector":
            receipt = (existing.get("backend_receipts") or {}).get(backend, {})
        elif backend == "postgres_pgvector_local":
            receipt = ((existing.get("backend_receipts") or {}).get("postgres_pgvector_local") or {}).get(profile_key, {})
        else:
            receipt = existing
        if (
            backend in ("postgres_pgvector", "postgres_pgvector_local")
            and projection_status != ProjectionStatus.PROJECTED
            and receipt.get("projection_status") == ProjectionStatus.PROJECTED
        ):
            # Failed refresh must not destroy the last successful mapping.
            existing = _persist_projection_attempt(
                store,
                existing,
                backend=backend,
                status=projection_status,
                reason=failure_reason,
                source_hash=failure_source_hash or materialized.source_hash,
            )
            return "previous_receipt_preserved", existing
        pg_metadata_valid = True
        if backend == "postgres_pgvector":
            from ..rag_ingress.pg_representation import valid_pg_receipt_metadata

            pg_metadata_valid = valid_pg_receipt_metadata(receipt)
        elif backend == "postgres_pgvector_local":
            from ..rag_ingress.pg_representation import valid_local_pg_receipt_metadata

            pg_metadata_valid = valid_local_pg_receipt_metadata(receipt)
        if (
            str(receipt.get("projection_status") or "") == ProjectionStatus.PROJECTED
            and str(receipt.get("projected_source_hash") or "")
            == materialized.source_hash
            and pg_metadata_valid
            and (
                backend not in ("postgres_pgvector", "postgres_pgvector_local")
                or (
                    projection_status == ProjectionStatus.PROJECTED
                    and all(
                        receipt.get(key) == value
                        for key, value in (
                            representation_receipt
                            or {
                                "active_content_hash": materialized.content_hash,
                                "projected_source_hash": materialized.source_hash,
                                "session_memory_knowledge_id": ref,
                                "provider": materialized.provider,
                                "project": materialized.project,
                            }
                        ).items()
                    )
                    and (
                        representation_receipt is not None
                        or "representation_content_hash" not in receipt
                    )
                )
            )
        ):
            attempt = (existing.get(PROJECTION_ATTEMPT_FIELD) or {}).get(backend) or {}
            if attempt and attempt.get("status") != ProjectionStatus.PROJECTED:
                existing = _persist_projection_attempt(
                    store,
                    existing,
                    backend=backend,
                    status=ProjectionStatus.PROJECTED,
                    reason="",
                    source_hash=materialized.source_hash,
                )
            return "already_projected", existing
        state = _projection_state_for_materialization(
            materialized=materialized,
            existing=existing,
            projection_status=projection_status,
            failure_reason=failure_reason,
            failure_source_hash=failure_source_hash,
            ref=ref,
            backend=backend,
            embedding_profile=profile_key,
        )
        state = _with_projection_attempt(
            state,
            backend=backend,
            status=projection_status,
            reason=failure_reason,
            source_hash=failure_source_hash or materialized.source_hash,
        )
        if representation_receipt is not None:
            if backend == "postgres_pgvector_local":
                state["backend_receipts"]["postgres_pgvector_local"][profile_key].update(
                    representation_receipt
                )
            else:
                state["backend_receipts"][backend].update(representation_receipt)
        try:
            store.put_if_revision(
                state,
                expected_rev=str(existing.get("_rev") or ""),
            )
        except SourceStoreConflict:
            continue
        persisted = store.get(state_id)
        if backend in ("postgres_pgvector", "postgres_pgvector_local"):
            if _current_session_source_hash(session_id_hash=materialized.session_id_hash, store=store) != materialized.source_hash:
                return "source_revision_changed", persisted or {}
            if persisted is None or persisted.get("backend_receipts") != state.get("backend_receipts"):
                raise SourceStoreConflict("PG projection receipt readback mismatch")
        return "written", persisted or state
    raise SourceStoreConflict("projection state conflict retry exhausted")


def _latest_materialized_at(existing: object, incoming: object) -> str:
    values = [str(value or "") for value in (existing, incoming) if str(value or "")]
    if len(values) < 2:
        return values[0] if values else ""
    parsed: list[tuple[datetime.datetime, str]] = []
    for value in values:
        try:
            timestamp = datetime.datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            continue
        if timestamp.tzinfo is None:
            timestamp = timestamp.replace(tzinfo=datetime.timezone.utc)
        parsed.append((timestamp.astimezone(datetime.timezone.utc), value))
    if parsed:
        return max(parsed)[1]
    return max(values)


def _update_session_materialization_if_source_current(
    *, materialized: MaterializedSessionMemory, store: CouchDBSourceStore
) -> bool:
    for _attempt in range(3):
        legacy = resolve_legacy_source_metadata(
            session_id_hash=materialized.session_id_hash,
            store=store,
        )
        resolved = (
            legacy
            if legacy is not None
            else resolve_active_source_revision(
                session_id_hash=materialized.session_id_hash,
                store=store,
            )
        )
        if resolved.source_hash != materialized.source_hash:
            return False
        if not resolved.is_legacy_unpinned:
            return True
        sessions = list(resolved.sessions)
        if not sessions:
            return False
        current = sessions[0]
        updated = dict(current)
        updated.update(
            {
                "source_hash": materialized.source_hash,
                "observed_at_start": materialized.observed_at_start,
                "observed_at_end": materialized.observed_at_end,
                "materialized_at": _latest_materialized_at(
                    current.get("materialized_at"), materialized.materialized_at
                ),
            }
        )
        try:
            store.put_if_revision(
                updated,
                expected_rev=str(current.get("_rev") or ""),
            )
        except SourceStoreConflict:
            continue
        return True
    raise SourceStoreConflict("session materialization conflict retry exhausted")


def project_session_memory(
    *,
    materialized: MaterializedSessionMemory,
    store: CouchDBSourceStore,
    projector: SessionMemoryProjector,
    backend: str = "postgres_pgvector",
) -> dict:
    """Project a materialized session-memory to RetiredIndexBridge, recording projection_state.

    Fail-closed: a not-fully-materialized session is never projected. A projector
    error leaves the CouchDB source intact and records a failed projection_state.

    """

    from ..model_connectors import LOCAL_EMBEDDING_PROFILE_ID

    projector_profile = str(getattr(projector, "embedding_profile", "") or "")
    effective_backend = (
        "postgres_pgvector_local"
        if backend == "postgres_pgvector" and projector_profile == LOCAL_EMBEDDING_PROFILE_ID
        else backend
    )

    if INCONSISTENT_HERMES_PROJECT_SCOPE in materialized.notes:
        # Deterministic source-scope conflict: a terminal input outcome, recorded
        # with the blocked source revision so the selector leaves the session
        # out of the queue until its source changes.
        commit_status, _state = _commit_projection_state_if_source_current(
            materialized=materialized,
            store=store,
            projection_status=ProjectionStatus.FAILED,
            failure_reason=INCONSISTENT_HERMES_PROJECT_SCOPE,
            failure_source_hash=materialized.source_hash,
            backend=effective_backend,
            embedding_profile=projector_profile,
        )
        result = {
            "status": ProjectionStatus.FAILED,
            "reason": INCONSISTENT_HERMES_PROJECT_SCOPE,
            "ref": "",
            "source_hash": materialized.source_hash,
            "provider": materialized.provider,
            "project": materialized.project,
        }
        if commit_status == "source_revision_changed":
            result["state_write_skipped"] = commit_status
        return result

    if not materialized.fully_materialized:
        commit_status, _state = _commit_projection_state_if_source_current(
            materialized=materialized,
            store=store,
            projection_status=ProjectionStatus.FAILED,
            failure_reason="materialization_loss",
            backend=effective_backend,
            embedding_profile=projector_profile,
        )
        result = {
            "status": ProjectionStatus.FAILED,
            "reason": "materialization_loss",
            "ref": "",
        }
        if commit_status == "source_revision_changed":
            result["state_write_skipped"] = commit_status
        return result

    # Resolve before calling an external projector so a malformed/missing active
    # pointer cannot create a projection side effect.  Deliberately leave a
    # valid newer source hash to the existing commit-time currentness check: the
    # projector error/reporting contract already distinguishes that race.
    _current_session_source_hash(
        session_id_hash=materialized.session_id_hash,
        store=store,
    )

    try:
        ref = projector.project(
            target_profile=materialized.target_profile,
            document=materialized.to_projection_document(),
        )
    except OwnershipViolation:
        raise
    except Exception as exc:  # backend/projection failure -> keep source, mark failed
        from ..rag_ingress.pg_embedding_chunks import (
            EmbeddingChunksPending, InvalidProjectionText, INVALID_TEXT_NUL,
            LocalEmbeddingTerminalFailure,
        )
        if isinstance(exc, EmbeddingChunksPending):
            # Only a durable deferred enqueue (chunks already in the outbox)
            # is verified progress. Lock contention / budget deferrals
            # enqueued nothing: same committed PENDING state for retry
            # compatibility, but a distinct unverified reason so downstream
            # progress accounting (build_cli -> stream_report) stays
            # fail-closed.
            verified_enqueue = bool(getattr(exc, "durable_deferred_enqueue", False))
            commit_status, _state = _commit_projection_state_if_source_current(
                materialized=materialized, store=store,
                projection_status=ProjectionStatus.PENDING,
                failure_reason="embedding_chunks_pending", backend=effective_backend,
                embedding_profile=projector_profile,
            )
            result = {"status": ProjectionStatus.PENDING,
                      "reason": (
                          "embedding_chunks_pending" if verified_enqueue
                          else "embedding_chunks_pending_unverified"
                      ), "ref": ""}
            if commit_status == "source_revision_changed":
                result["state_write_skipped"] = commit_status
            return result
        failure_reason = type(exc).__name__
        if isinstance(exc, LocalEmbeddingTerminalFailure):
            failure_reason = exc.code
        if isinstance(exc, InvalidProjectionText):
            failure_reason = INVALID_TEXT_NUL
        if isinstance(exc, ValueError):
            from ..rag_ingress.pg_embedding_privacy import (
                EGRESS_POLICY_ERROR,
                SECRET_EGRESS_FAILURE_REASON,
            )

            if str(exc) == EGRESS_POLICY_ERROR:
                # Egress rejection is a policy outcome, not a transient fault: record a
                # specific reason and the blocked source revision so the selector leaves
                # the session out of the queue until its source changes.
                failure_reason = SECRET_EGRESS_FAILURE_REASON
        commit_status, _state = _commit_projection_state_if_source_current(
            materialized=materialized,
            store=store,
            projection_status=ProjectionStatus.FAILED,
            failure_reason=failure_reason,
            failure_source_hash=materialized.source_hash,
            backend=effective_backend,
            embedding_profile=projector_profile,
        )
        result = {
            "status": ProjectionStatus.FAILED,
            "reason": failure_reason,
            "ref": "",
        }
        if commit_status == "source_revision_changed":
            result["state_write_skipped"] = commit_status
        return result

    local_receipt = (
        getattr(projector, "last_local_representation_receipt", None)
        if effective_backend == "postgres_pgvector_local"
        else None
    )
    commit_status, _state = _commit_projection_state_if_source_current(
        materialized=materialized,
        store=store,
        projection_status=ProjectionStatus.PROJECTED,
        ref=ref,
        backend=effective_backend,
        representation_receipt=local_receipt,
        embedding_profile=projector_profile,
    )
    if commit_status == "source_revision_changed":
        return {
            "status": ProjectionStatus.FAILED,
            "reason": "source_revision_changed",
            "ref": "",
            "state_write_skipped": commit_status,
        }
    _update_session_materialization_if_source_current(
        materialized=materialized,
        store=store,
    )

    return {
        "status": ProjectionStatus.PROJECTED,
        "reason": "",
        "ref": ref,
    }


def materialize_and_project(
    *,
    session_id_hash: str,
    store: CouchDBSourceStore,
    projector: SessionMemoryProjector | None = None,
    backend: str = "postgres_pgvector",
    progress_callback=None,
) -> dict:
    """End-to-end M3 step for one session: refresh coverage, materialize, project."""

    update_coverage_with_tool_evidence(
        session_id_hash=session_id_hash,
        store=store,
        progress_callback=progress_callback,
    )
    materialized = materialize_session_memory(
        session_id_hash=session_id_hash,
        store=store,
        progress_callback=progress_callback,
    )
    projection = None
    if projector is not None:
        projection = project_session_memory(
            materialized=materialized,
            store=store,
            projector=projector,
            backend=backend,
        )
    return {
        "session_id_hash": session_id_hash,
        "fully_materialized": materialized.fully_materialized,
        "conversation_chunk_count": materialized.conversation_chunk_count,
        "tool_evidence_bundle_count": materialized.tool_evidence_bundle_count,
        "excluded_document_counts": dict(materialized.excluded_document_counts),
        "content_hash": materialized.content_hash,
        "source_hash": materialized.source_hash,
        "observed_at_start": materialized.observed_at_start,
        "observed_at_end": materialized.observed_at_end,
        "materialized_at": materialized.materialized_at,
        "notes": list(materialized.notes),
        "projection": projection,
    }


__all__ = [
    "MaterializedSessionMemory",
    "SessionMemoryProjector",
    "RecordingSessionMemoryProjector",
    "update_coverage_with_tool_evidence",
    "mark_projection_pending_if_source_changed",
    "materialize_session_memory",
    "project_session_memory",
    "materialize_and_project",
]
