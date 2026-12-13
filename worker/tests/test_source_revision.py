from __future__ import annotations

import pytest

from agent_knowledge.couchdb_source import document_model as dm
from agent_knowledge.couchdb_source.source_revision import (
    ResolvedSourceRevision,
    SourceResolutionMemo,
    SourceRevisionResolutionError,
    active_source_origin_document_ids,
    activate_source_revision,
    build_revision_scoped_source_documents,
    build_temporal_metadata_successor_documents,
    resolve_active_source_revision,
    resolve_active_source_revision_from_snapshot,
    resolve_legacy_source_metadata,
)
from agent_knowledge.couchdb_source.source_store import (
    InMemoryCouchDBSourceStore,
    SourceStoreConflict,
    SourceStoreError,
)
from agent_knowledge.session_memory.transcript_model import TranscriptChunk, TranscriptSession


def _session_id_hash() -> str:
    return dm.build_session_id_hash("codex", "revision-contract-session")


def _session_document() -> dict:
    return dm.build_transcript_session_document(
        session=TranscriptSession(
            session_id_hash=_session_id_hash(),
            provider="codex",
            project="neurons",
            started_at="2026-08-04T00:00:00Z",
            ended_at="2026-08-04T00:01:00Z",
        )
    )


def _conversation_chunk_document() -> dict:
    return dm.build_conversation_chunk_document(
        chunk=TranscriptChunk.from_text(
            chunk_id="revision-contract-chunk",
            session_id_hash=_session_id_hash(),
            provider="codex",
            project="neurons",
            turn_start_index=0,
            turn_end_index=1,
            text="public-safe source summary",
        )
    )


def _tool_evidence_bundle_document() -> dict:
    return dm.build_tool_evidence_bundle_document(
        session_id_hash=_session_id_hash(),
        provider="codex",
        project="neurons",
        part_index=1,
        part_count=1,
        evidence_index_start=0,
        evidence_index_end=0,
        record_content_hashes=[dm.sha256_hash("evidence-record")],
        body="public-safe evidence summary",
    )


def _seed_session_source(store: InMemoryCouchDBSourceStore) -> tuple[dict, dict, dict]:
    documents = (
        _session_document(),
        _conversation_chunk_document(),
        _tool_evidence_bundle_document(),
    )
    for document in documents:
        store.put(document)
    return documents


class _StreamTrackingStore(InMemoryCouchDBSourceStore):
    """Counts full session scans; streaming reads must replace them."""

    def __init__(self) -> None:
        super().__init__()
        self.full_scans = 0
        self.stream_scans = 0

    def find_by_session(self, *args, **kwargs) -> list[dict]:
        self.full_scans += 1
        return super().find_by_session(*args, **kwargs)

    def iter_by_session(self, *args, **kwargs):
        self.stream_scans += 1
        return super().iter_by_session(*args, **kwargs)


class _FencedStreamStore(_StreamTrackingStore):
    """Stream tracker with a mutable CouchDB-style update-sequence fence."""

    def __init__(self) -> None:
        super().__init__()
        self.fence = "1-0001"

    def read_change_sequence(self) -> str:
        return self.fence


def _current_source_copies(*documents: dict) -> list[dict]:
    return build_revision_scoped_source_documents(
        documents=documents,
        source_snapshot_hash=dm.sha256_hash("established current source copies"),
        scope_kind="current",
    )


def test_active_revision_resolves_only_pinned_members_and_never_falls_back() -> None:
    store = InMemoryCouchDBSourceStore()
    session, chunk, bundle = _seed_session_source(store)

    activated = activate_source_revision(store=store, session_id_hash=_session_id_hash())
    resolved = resolve_active_source_revision(store=store, session_id_hash=_session_id_hash())

    assert activated.manifest_id is not None
    assert resolved.is_legacy_unpinned is False
    assert active_source_origin_document_ids(resolved) == (
        session["_id"],
        chunk["_id"],
        bundle["_id"],
    )
    assert all(
        document["_id"] != origin_id
        for document, origin_id in zip(
            (
                *resolved.sessions,
                *resolved.conversation_chunks,
                *resolved.tool_evidence_bundles,
            ),
            active_source_origin_document_ids(resolved),
            strict=True,
        )
    )
    manifest = store.get(activated.manifest_id)
    assert manifest is not None
    for membership in manifest["members"]:
        assert set(membership) == {
            "member_id",
            "source_document_id",
            "source_doc_type",
            "material_hash_field",
            "material_hash",
            "member_revision_hash",
            "source_document_hash",
            "member_hash",
        }
        assert store.get(membership["member_id"]) is not None

    # Simulate a storage-layer bypass rather than the supported store write
    # contract. Revision members make ordinary source writes fail closed; the
    # resolver must still detect a corrupted backing record.
    changed_chunk = store._docs[resolved.conversation_chunks[0]["_id"]]
    changed_chunk["body"] = "changed public-safe summary"
    changed_chunk["content_hash"] = dm.sha256_hash(changed_chunk["body"])

    with pytest.raises(SourceRevisionResolutionError):
        resolve_active_source_revision(store=store, session_id_hash=_session_id_hash())


def test_activation_allows_current_source_copy_with_new_raw_origins() -> None:
    store = InMemoryCouchDBSourceStore()
    session, chunk, bundle = _seed_session_source(store)
    current_session, _, _ = _current_source_copies(session, chunk, bundle)
    store.put(current_session)

    activated = activate_source_revision(
        store=store,
        session_id_hash=_session_id_hash(),
        source_document_ids=(current_session["_id"], chunk["_id"], bundle["_id"]),
    )

    assert active_source_origin_document_ids(activated) == (
        current_session["_id"],
        chunk["_id"],
        bundle["_id"],
    )


def test_activation_preserves_homogeneous_current_source_copy_ids() -> None:
    store = InMemoryCouchDBSourceStore()
    current_documents = _current_source_copies(
        _session_document(),
        _conversation_chunk_document(),
        _tool_evidence_bundle_document(),
    )
    for document in current_documents:
        store.put(document)

    activated = activate_source_revision(
        store=store,
        session_id_hash=_session_id_hash(),
        source_document_ids=tuple(document["_id"] for document in current_documents),
    )

    activated_ids = {
        document["_id"]
        for document in (
            *activated.sessions,
            *activated.conversation_chunks,
            *activated.tool_evidence_bundles,
        )
    }
    assert activated_ids == {document["_id"] for document in current_documents}


def test_temporal_successor_flattens_nested_current_generic_origins_for_next_append() -> None:
    store = InMemoryCouchDBSourceStore()
    session, raw_chunk, bundle = _seed_session_source(store)
    corrective_chunk = dict(raw_chunk)
    corrective_chunk["body"] = "corrective current source summary"
    corrective_chunk["content_hash"] = dm.sha256_hash(corrective_chunk["body"])
    current_documents = _current_source_copies(session, corrective_chunk, bundle)
    for document in current_documents:
        store.put_if_absent(document)
    current = activate_source_revision(
        store=store,
        session_id_hash=_session_id_hash(),
        source_document_ids=tuple(document["_id"] for document in current_documents),
    )

    def new_chunk(*, chunk_id: str, text: str) -> dict:
        return dm.build_conversation_chunk_document(
            chunk=TranscriptChunk.from_text(
                chunk_id=chunk_id,
                session_id_hash=_session_id_hash(),
                provider="codex",
                project="neurons",
                turn_start_index=2,
                turn_end_index=2,
                text=text,
            )
        )

    first_raw_append = new_chunk(
        chunk_id="first-raw-append",
        text="first public-safe raw append",
    )
    store.put_if_absent(first_raw_append)
    nested = activate_source_revision(
        store=store,
        session_id_hash=_session_id_hash(),
        source_document_ids=(
            *active_source_origin_document_ids(current),
            first_raw_append["_id"],
        ),
        expected_predecessor=current,
    )
    repaired_documents = build_temporal_metadata_successor_documents(
        active_revision=nested,
        store=store,
        source_document_id=raw_chunk["_id"],
        observed_at_start="2026-08-04T00:00:00Z",
        observed_at_end="2026-08-04T00:01:00Z",
    )
    for document in repaired_documents:
        store.put_if_absent(document)
    repaired = activate_source_revision(
        store=store,
        session_id_hash=_session_id_hash(),
        source_document_ids=tuple(document["_id"] for document in repaired_documents),
        expected_predecessor=nested,
    )

    second_raw_append = new_chunk(
        chunk_id="second-raw-append",
        text="second public-safe raw append",
    )
    store.put_if_absent(second_raw_append)
    successor = activate_source_revision(
        store=store,
        session_id_hash=_session_id_hash(),
        source_document_ids=(
            *active_source_origin_document_ids(repaired),
            second_raw_append["_id"],
        ),
        expected_predecessor=repaired,
    )

    repaired_chunk = next(
        document
        for document in repaired.conversation_chunks
        if document["chunk_id"] == raw_chunk["chunk_id"]
    )
    assert repaired_chunk["body"] == corrective_chunk["body"]
    assert repaired_chunk["observed_at_start"] == "2026-08-04T00:00:00Z"
    assert repaired_chunk["observed_at_end"] == "2026-08-04T00:01:00Z"
    assert set(active_source_origin_document_ids(repaired)) == {
        *active_source_origin_document_ids(current),
        first_raw_append["_id"],
    }
    assert second_raw_append["_id"] in active_source_origin_document_ids(successor)


def test_temporal_successor_rejects_multi_hop_generic_origin_without_pointer_change() -> None:
    store = InMemoryCouchDBSourceStore()
    _session, raw_chunk, _bundle = _seed_session_source(store)
    first = activate_source_revision(store=store, session_id_hash=_session_id_hash())
    second_documents = build_revision_scoped_source_documents(
        documents=(
            *first.sessions,
            *first.conversation_chunks,
            *first.tool_evidence_bundles,
        ),
        source_snapshot_hash=dm.sha256_hash("second generic source snapshot"),
    )
    for document in second_documents:
        store.put_if_absent(document)
    second = activate_source_revision(
        store=store,
        session_id_hash=_session_id_hash(),
        source_document_ids=tuple(document["_id"] for document in second_documents),
        expected_predecessor=first,
    )
    pointer_id = dm.active_source_revision_pointer_doc_id(_session_id_hash())
    pointer_before = store.get(pointer_id)

    with pytest.raises(SourceRevisionResolutionError, match="unsupported"):
        build_temporal_metadata_successor_documents(
            active_revision=second,
            store=store,
            source_document_id=raw_chunk["_id"],
            observed_at_start="2026-08-04T00:00:00Z",
            observed_at_end="2026-08-04T00:01:00Z",
        )

    assert store.get(pointer_id) == pointer_before


@pytest.mark.parametrize("origin_kind", ("missing", "wrong_type", "wrong_session"))
def test_temporal_successor_rejects_unresolvable_generic_immediate_origin(
    origin_kind: str,
) -> None:
    store = InMemoryCouchDBSourceStore()
    _session, raw_chunk, bundle = _seed_session_source(store)
    active = activate_source_revision(store=store, session_id_hash=_session_id_hash())
    if origin_kind == "missing":
        origin_id = "missing-source-origin"
    elif origin_kind == "wrong_type":
        origin_id = bundle["_id"]
    else:
        foreign_session_id = dm.build_session_id_hash("codex", "foreign-session")
        foreign_chunk = dm.build_conversation_chunk_document(
            chunk=TranscriptChunk.from_text(
                chunk_id="foreign-source-origin",
                session_id_hash=foreign_session_id,
                provider="codex",
                project="neurons",
                turn_start_index=0,
                turn_end_index=0,
                text="foreign public-safe source summary",
            )
        )
        store.put_if_absent(foreign_chunk)
        origin_id = foreign_chunk["_id"]
    forged_chunk = dict(active.conversation_chunks[0])
    forged_chunk["source_snapshot_origin_id"] = origin_id
    forged = ResolvedSourceRevision(
        session_id_hash=active.session_id_hash,
        sessions=active.sessions,
        conversation_chunks=(forged_chunk,),
        tool_evidence_bundles=active.tool_evidence_bundles,
        source_hash=active.source_hash,
        manifest_id=active.manifest_id,
        is_legacy_unpinned=active.is_legacy_unpinned,
    )

    with pytest.raises(SourceRevisionResolutionError):
        build_temporal_metadata_successor_documents(
            active_revision=forged,
            source_document_id=raw_chunk["_id"],
            observed_at_start="2026-08-04T00:00:00Z",
            observed_at_end="2026-08-04T00:01:00Z",
            store=store,
        )


def test_rejected_rogue_pointer_keeps_direct_and_snapshot_legacy_resolution_equal() -> None:
    store = InMemoryCouchDBSourceStore()
    _seed_session_source(store)
    rogue_pointer = {
        "_id": f"{dm.SourceDocType.ACTIVE_SOURCE_REVISION}:rogue",
        "doc_type": dm.SourceDocType.ACTIVE_SOURCE_REVISION,
        "session_id_hash": _session_id_hash(),
    }

    with pytest.raises(SourceStoreError, match="active source revision pointer id is invalid"):
        store.put(rogue_pointer)

    direct = resolve_active_source_revision(store=store, session_id_hash=_session_id_hash())
    snapshot = resolve_active_source_revision_from_snapshot(
        session_id_hash=_session_id_hash(),
        documents=store.find_by_session(session_id_hash=_session_id_hash()),
    )

    assert direct == snapshot
    assert direct.is_legacy_unpinned is True


class _OriginMutationAtInitialPointerCasStore(InMemoryCouchDBSourceStore):
    """Mutate one legacy origin after snapshot staging but before pointer CAS."""

    def __init__(self, source_document_id: str) -> None:
        super().__init__()
        self._source_document_id = source_document_id
        self._mutated = False
        self.first_pointer_resolution = None

    def put_if_revision(self, document: dict, *, expected_rev: str):
        if (
            not self._mutated
            and str(document.get("doc_type") or "") == dm.SourceDocType.ACTIVE_SOURCE_REVISION
        ):
            self._mutated = True
            origin = self.get(self._source_document_id)
            assert origin is not None
            changed = dict(origin)
            changed["body"] = "origin changed during initial pointer transition"
            changed["content_hash"] = dm.sha256_hash(changed["body"])
            super().put(changed)
            stored = super().put_if_revision(document, expected_rev=expected_rev)
            self.first_pointer_resolution = resolve_active_source_revision(
                store=self,
                session_id_hash=_session_id_hash(),
            )
            return stored
        return super().put_if_revision(document, expected_rev=expected_rev)


def test_initial_activation_snapshots_origins_before_pointer_cas_and_converges_drift() -> None:
    chunk = _conversation_chunk_document()
    store = _OriginMutationAtInitialPointerCasStore(chunk["_id"])
    for document in (_session_document(), chunk, _tool_evidence_bundle_document()):
        store.put(document)

    activated = activate_source_revision(store=store, session_id_hash=_session_id_hash())

    first_pointer_resolution = store.first_pointer_resolution
    assert first_pointer_resolution is not None
    assert first_pointer_resolution.conversation_chunks[0]["body"] == "public-safe source summary"
    assert first_pointer_resolution.conversation_chunks[0]["_id"] != chunk["_id"]
    assert (
        first_pointer_resolution.conversation_chunks[0]["source_snapshot_origin_id"]
        == chunk["_id"]
    )

    resolved = resolve_active_source_revision(store=store, session_id_hash=_session_id_hash())
    assert activated.source_hash == resolved.source_hash
    assert resolved.conversation_chunks[0]["body"] == "origin changed during initial pointer transition"
    assert resolved.conversation_chunks[0]["_id"] != chunk["_id"]
    assert resolved.conversation_chunks[0]["source_snapshot_origin_id"] == chunk["_id"]


def test_legacy_discovery_excludes_revision_snapshot_copies() -> None:
    store = InMemoryCouchDBSourceStore()
    session, chunk, bundle = _seed_session_source(store)
    activated = activate_source_revision(store=store, session_id_hash=_session_id_hash())
    assert activated.manifest_id is not None
    store._docs.pop(dm.active_source_revision_pointer_doc_id(_session_id_hash()))

    legacy = resolve_active_source_revision(store=store, session_id_hash=_session_id_hash())

    assert legacy.is_legacy_unpinned is True
    assert {document["_id"] for document in legacy.sessions} == {session["_id"]}
    assert {document["_id"] for document in legacy.conversation_chunks} == {chunk["_id"]}
    assert {document["_id"] for document in legacy.tool_evidence_bundles} == {bundle["_id"]}


def test_pointer_absence_is_the_only_legacy_all_document_fallback() -> None:
    store = InMemoryCouchDBSourceStore()
    session, chunk, bundle = _seed_session_source(store)

    resolved = resolve_active_source_revision(store=store, session_id_hash=_session_id_hash())

    assert resolved.is_legacy_unpinned is True
    assert resolved.manifest_id is None
    assert [document["_id"] for document in resolved.sessions] == [session["_id"]]
    assert [document["_id"] for document in resolved.conversation_chunks] == [chunk["_id"]]
    assert [document["_id"] for document in resolved.tool_evidence_bundles] == [bundle["_id"]]


def test_matching_legacy_expected_predecessor_keeps_initial_activation_compatible() -> None:
    store = InMemoryCouchDBSourceStore()
    _seed_session_source(store)
    legacy = resolve_active_source_revision(store=store, session_id_hash=_session_id_hash())

    activated = activate_source_revision(
        store=store,
        session_id_hash=_session_id_hash(),
        expected_predecessor=legacy,
    )

    assert activated.is_legacy_unpinned is False
    assert activated.manifest_id is not None


def test_legacy_expected_predecessor_rejects_a_pointer_created_after_its_read() -> None:
    store = InMemoryCouchDBSourceStore()
    _seed_session_source(store)
    stale_legacy = resolve_active_source_revision(store=store, session_id_hash=_session_id_hash())
    activate_source_revision(store=store, session_id_hash=_session_id_hash())
    documents_before = store.all_docs()

    with pytest.raises(SourceStoreConflict, match="expected predecessor"):
        activate_source_revision(
            store=store,
            session_id_hash=_session_id_hash(),
            expected_predecessor=stale_legacy,
        )

    assert store.all_docs() == documents_before


class _LegacyPredecessorDriftBeforePointerCasStore(InMemoryCouchDBSourceStore):
    """Add a legacy chunk after staging but before an expected-legacy CAS."""

    def __init__(self, concurrent_document: dict) -> None:
        super().__init__()
        self._concurrent_document = concurrent_document
        self._injected = False

    def put_if_absent(self, document: dict):
        stored = super().put_if_absent(document)
        if (
            not self._injected
            and str(document.get("doc_type") or "") == dm.SourceDocType.SOURCE_REVISION_MANIFEST
        ):
            self._injected = True
            super().put_if_absent(self._concurrent_document)
        return stored


def test_legacy_expected_predecessor_fails_closed_on_identity_drift_before_pointer_cas() -> None:
    concurrent_chunk = dm.build_conversation_chunk_document(
        chunk=TranscriptChunk.from_text(
            chunk_id="concurrent-legacy",
            session_id_hash=_session_id_hash(),
            provider="codex",
            project="neurons",
            turn_start_index=1,
            turn_end_index=1,
            text="concurrent legacy public-safe source",
        )
    )
    store = _LegacyPredecessorDriftBeforePointerCasStore(concurrent_chunk)
    session, chunk, bundle = _seed_session_source(store)
    legacy = resolve_active_source_revision(store=store, session_id_hash=_session_id_hash())

    with pytest.raises(SourceStoreConflict, match="expected predecessor legacy source changed"):
        activate_source_revision(
            store=store,
            session_id_hash=_session_id_hash(),
            source_document_ids=(session["_id"], chunk["_id"], bundle["_id"]),
            expected_predecessor=legacy,
        )

    assert store.get(dm.active_source_revision_pointer_doc_id(_session_id_hash())) is None
    resolved = resolve_active_source_revision(store=store, session_id_hash=_session_id_hash())
    assert resolved.is_legacy_unpinned is True
    assert set(active_source_origin_document_ids(resolved)) == {
        session["_id"],
        chunk["_id"],
        bundle["_id"],
        concurrent_chunk["_id"],
    }


def test_stale_expected_predecessor_cannot_drop_concurrent_active_members() -> None:
    store = InMemoryCouchDBSourceStore()
    session, chunk, bundle = _seed_session_source(store)
    activate_source_revision(store=store, session_id_hash=_session_id_hash())
    stale = resolve_active_source_revision(store=store, session_id_hash=_session_id_hash())

    concurrent_bundle = dm.build_tool_evidence_bundle_document(
        session_id_hash=_session_id_hash(),
        provider="codex",
        project="neurons",
        part_index=2,
        part_count=3,
        evidence_index_start=1,
        evidence_index_end=1,
        record_content_hashes=[dm.sha256_hash("concurrent successor evidence")],
        body="concurrent successor public-safe evidence",
    )
    store.put_if_absent(concurrent_bundle)
    current = activate_source_revision(
        store=store,
        session_id_hash=_session_id_hash(),
        source_document_ids=(
            session["_id"],
            chunk["_id"],
            bundle["_id"],
            concurrent_bundle["_id"],
        ),
        expected_predecessor=stale,
    )

    stale_writer_bundle = dm.build_tool_evidence_bundle_document(
        session_id_hash=_session_id_hash(),
        provider="codex",
        project="neurons",
        part_index=3,
        part_count=3,
        evidence_index_start=2,
        evidence_index_end=2,
        record_content_hashes=[dm.sha256_hash("stale writer evidence")],
        body="stale writer public-safe evidence",
    )
    store.put_if_absent(stale_writer_bundle)
    pointer_before = store.get(dm.active_source_revision_pointer_doc_id(_session_id_hash()))
    documents_before = store.all_docs()

    with pytest.raises(SourceStoreConflict, match="expected predecessor"):
        activate_source_revision(
            store=store,
            session_id_hash=_session_id_hash(),
            source_document_ids=(
                session["_id"],
                chunk["_id"],
                bundle["_id"],
                stale_writer_bundle["_id"],
            ),
            expected_predecessor=stale,
        )

    assert store.get(dm.active_source_revision_pointer_doc_id(_session_id_hash())) == pointer_before
    assert store.all_docs() == documents_before
    resolved = resolve_active_source_revision(store=store, session_id_hash=_session_id_hash())
    assert resolved.source_hash == current.source_hash
    assert set(active_source_origin_document_ids(resolved)) == {
        session["_id"],
        chunk["_id"],
        bundle["_id"],
        concurrent_bundle["_id"],
    }


def test_snapshot_resolution_matches_store_resolution_for_active_revision() -> None:
    store = InMemoryCouchDBSourceStore()
    _seed_session_source(store)
    activated = activate_source_revision(store=store, session_id_hash=_session_id_hash())

    resolved = resolve_active_source_revision_from_snapshot(
        session_id_hash=_session_id_hash(),
        documents=store.find_by_session(session_id_hash=_session_id_hash()),
    )

    assert resolved == activated


@pytest.mark.parametrize("corruption", ("pointer", "manifest", "member", "source"))
def test_snapshot_resolution_fails_closed_on_active_control_or_source_mutation(
    corruption: str,
) -> None:
    store = InMemoryCouchDBSourceStore()
    _seed_session_source(store)
    activated = activate_source_revision(store=store, session_id_hash=_session_id_hash())
    snapshot = store.find_by_session(session_id_hash=_session_id_hash())
    assert activated.manifest_id is not None

    if corruption == "pointer":
        pointer = next(
            document
            for document in snapshot
            if document["_id"] == dm.active_source_revision_pointer_doc_id(_session_id_hash())
        )
        pointer["active_revision"] = dm.sha256_hash("changed-pointer")
    elif corruption == "manifest":
        manifest = next(document for document in snapshot if document["_id"] == activated.manifest_id)
        manifest["manifest_hash"] = dm.sha256_hash("changed-manifest")
    elif corruption == "member":
        member = next(
            document
            for document in snapshot
            if document["doc_type"] == dm.SourceDocType.SOURCE_REVISION_MEMBER
        )
        member["member_hash"] = dm.sha256_hash("changed-member")
    else:
        source = next(
            document
            for document in snapshot
            if (
                document["doc_type"] == dm.SourceDocType.CONVERSATION_CHUNK
                and document.get("source_snapshot_schema_version")
            )
        )
        source["body"] = "changed public-safe source"
        source["content_hash"] = dm.sha256_hash(source["body"])

    with pytest.raises(SourceRevisionResolutionError):
        resolve_active_source_revision_from_snapshot(
            session_id_hash=_session_id_hash(),
            documents=snapshot,
        )


def test_malformed_active_pointer_raises_resolution_error() -> None:
    store = InMemoryCouchDBSourceStore()
    _seed_session_source(store)
    store.put(
        {
            "_id": dm.active_source_revision_pointer_doc_id(_session_id_hash()),
            "doc_type": dm.SourceDocType.ACTIVE_SOURCE_REVISION,
            "session_id_hash": _session_id_hash(),
            "active_revision": "not-a-source-revision-hash",
            "manifest_id": "not-a-manifest-id",
            "manifest_hash": dm.sha256_hash("manifest"),
            "source_hash": dm.sha256_hash("source"),
        }
    )

    with pytest.raises(SourceRevisionResolutionError):
        resolve_active_source_revision(store=store, session_id_hash=_session_id_hash())


class _ExactAllowlistStore(InMemoryCouchDBSourceStore):
    def find_by_session(
        self, *, session_id_hash: str, doc_type: str = "", progress_callback=None
    ) -> list[dict]:
        raise AssertionError("explicit allowlist activation must not discover legacy documents")


def test_activation_allowlist_reads_exact_source_documents_without_legacy_discovery() -> None:
    store = _ExactAllowlistStore()
    session, chunk, _bundle = _seed_session_source(store)

    activated = activate_source_revision(
        store=store,
        session_id_hash=_session_id_hash(),
        source_document_ids=(session["_id"], chunk["_id"]),
    )

    assert active_source_origin_document_ids(activated) == (session["_id"], chunk["_id"])
    assert activated.tool_evidence_bundles == ()


@pytest.mark.parametrize(
    ("source_document_ids", "prepare"),
    (
        ((), None),
        (("missing-source-document",), None),
        (("duplicate-source-document", "duplicate-source-document"), None),
        (("wrong-source-document",), "wrong_type"),
    ),
)
def test_activation_allowlist_rejects_empty_missing_duplicate_or_wrong_type(
    source_document_ids: tuple[str, ...],
    prepare: str | None,
) -> None:
    store = InMemoryCouchDBSourceStore()
    session, _chunk, _bundle = _seed_session_source(store)
    if prepare == "wrong_type":
        store.put(
            {
                "_id": "wrong-source-document",
                "doc_type": dm.SourceDocType.COVERAGE_MANIFEST,
                "session_id_hash": _session_id_hash(),
            }
        )
    elif source_document_ids == ("duplicate-source-document", "duplicate-source-document"):
        source_document_ids = (session["_id"], session["_id"])

    with pytest.raises(SourceStoreConflict):
        activate_source_revision(
            store=store,
            session_id_hash=_session_id_hash(),
            source_document_ids=source_document_ids,
        )


def test_activation_allowlist_rejects_source_document_from_another_session() -> None:
    store = InMemoryCouchDBSourceStore()
    session, chunk, _bundle = _seed_session_source(store)
    wrong_session_chunk = dict(chunk)
    wrong_session_chunk["session_id_hash"] = dm.build_session_id_hash(
        "codex", "another-session"
    )
    store._docs[chunk["_id"]] = wrong_session_chunk

    with pytest.raises(SourceStoreConflict):
        activate_source_revision(
            store=store,
            session_id_hash=_session_id_hash(),
            source_document_ids=(session["_id"], chunk["_id"]),
        )


def test_activation_binds_safe_provenance_into_immutable_manifest() -> None:
    store = InMemoryCouchDBSourceStore()
    _seed_session_source(store)
    provenance = {
        "source_snapshot_hash": dm.sha256_hash("public-safe-source-snapshot"),
        "parser_version": "codex-parser.v1",
        "chunker_version": "chunker.v2",
        "predecessor_manifest_hash": dm.sha256_hash("previous-manifest"),
    }

    activated = activate_source_revision(
        store=store,
        session_id_hash=_session_id_hash(),
        provenance=provenance,
    )

    assert activated.manifest_id is not None
    manifest = store.get(activated.manifest_id)
    assert manifest is not None
    assert manifest["provenance"] == provenance
    changed = dict(manifest)
    changed["provenance"] = {"parser_version": "codex-parser.v2"}
    store._docs[activated.manifest_id] = changed

    with pytest.raises(SourceRevisionResolutionError):
        resolve_active_source_revision(store=store, session_id_hash=_session_id_hash())


def test_activation_reactivates_existing_source_set_without_rewriting_manifest() -> None:
    store = InMemoryCouchDBSourceStore()
    session, chunk, bundle = _seed_session_source(store)
    first = activate_source_revision(store=store, session_id_hash=_session_id_hash())
    assert first.manifest_id is not None
    first_manifest = store.get(first.manifest_id)
    assert first_manifest is not None

    added_bundle = dm.build_tool_evidence_bundle_document(
        session_id_hash=_session_id_hash(),
        provider="codex",
        project="neurons",
        part_index=2,
        part_count=2,
        evidence_index_start=1,
        evidence_index_end=1,
        record_content_hashes=[dm.sha256_hash("reactivation evidence")],
        body="reactivation public-safe evidence",
    )
    store.put_if_absent(added_bundle)
    second = activate_source_revision(
        store=store,
        session_id_hash=_session_id_hash(),
        source_document_ids=(
            session["_id"],
            chunk["_id"],
            bundle["_id"],
            added_bundle["_id"],
        ),
        provenance={
            "predecessor_manifest_hash": str(first_manifest["manifest_hash"]),
        },
        expected_predecessor=first,
    )
    assert second.manifest_id is not None
    second_manifest = store.get(second.manifest_id)
    assert second_manifest is not None

    reactivated = activate_source_revision(
        store=store,
        session_id_hash=_session_id_hash(),
        source_document_ids=(session["_id"], chunk["_id"], bundle["_id"]),
        provenance={
            "predecessor_manifest_hash": str(second_manifest["manifest_hash"]),
        },
        expected_predecessor=second,
    )

    assert reactivated.manifest_id == first.manifest_id
    assert reactivated.source_hash == first.source_hash
    assert store.get(first.manifest_id) == first_manifest
    assert resolve_active_source_revision(
        store=store,
        session_id_hash=_session_id_hash(),
    ) == reactivated


def test_reactivation_rejects_changed_source_set_provenance_without_pointer_transition() -> None:
    store = InMemoryCouchDBSourceStore()
    session, chunk, bundle = _seed_session_source(store)
    first = activate_source_revision(
        store=store,
        session_id_hash=_session_id_hash(),
        provenance={"parser_version": "parser.v1"},
    )
    assert first.manifest_id is not None
    first_manifest = store.get(first.manifest_id)
    assert first_manifest is not None

    added_bundle = dm.build_tool_evidence_bundle_document(
        session_id_hash=_session_id_hash(),
        provider="codex",
        project="neurons",
        part_index=2,
        part_count=2,
        evidence_index_start=1,
        evidence_index_end=1,
        record_content_hashes=[dm.sha256_hash("provenance conflict evidence")],
        body="provenance conflict public-safe evidence",
    )
    store.put_if_absent(added_bundle)
    second = activate_source_revision(
        store=store,
        session_id_hash=_session_id_hash(),
        source_document_ids=(
            session["_id"],
            chunk["_id"],
            bundle["_id"],
            added_bundle["_id"],
        ),
        expected_predecessor=first,
    )
    pointer_before = store.get(
        dm.active_source_revision_pointer_doc_id(_session_id_hash())
    )

    with pytest.raises(SourceStoreConflict, match="does not match source set"):
        activate_source_revision(
            store=store,
            session_id_hash=_session_id_hash(),
            source_document_ids=(session["_id"], chunk["_id"], bundle["_id"]),
            provenance={"parser_version": "parser.v2"},
            expected_predecessor=second,
        )

    assert (
        store.get(dm.active_source_revision_pointer_doc_id(_session_id_hash()))
        == pointer_before
    )


@pytest.mark.parametrize(
    "provenance",
    (
        {"unexpected_key": "value"},
        {"parser_version": ""},
        {"source_snapshot_hash": "not-a-hash"},
    ),
)
def test_activation_rejects_unsafe_or_unverifiable_provenance(
    provenance: dict[str, str],
) -> None:
    store = InMemoryCouchDBSourceStore()
    _seed_session_source(store)

    with pytest.raises(SourceStoreConflict):
        activate_source_revision(
            store=store,
            session_id_hash=_session_id_hash(),
            provenance=provenance,
        )


@pytest.mark.parametrize("corruption", ("missing_manifest", "missing_member", "changed_manifest_hash"))
def test_existing_pointer_rejects_incomplete_or_changed_revision_without_fallback(
    corruption: str,
) -> None:
    store = InMemoryCouchDBSourceStore()
    _seed_session_source(store)
    activated = activate_source_revision(store=store, session_id_hash=_session_id_hash())
    assert activated.manifest_id is not None
    manifest = store.get(activated.manifest_id)
    assert manifest is not None

    if corruption == "missing_manifest":
        store._docs.pop(activated.manifest_id)
    elif corruption == "missing_member":
        store._docs.pop(manifest["members"][0]["member_id"])
    else:
        changed = dict(manifest)
        changed["manifest_hash"] = dm.sha256_hash("changed-manifest")
        store._docs[activated.manifest_id] = changed

    with pytest.raises(SourceRevisionResolutionError):
        resolve_active_source_revision(store=store, session_id_hash=_session_id_hash())


def test_immutable_revision_records_reject_regular_replacement() -> None:
    store = InMemoryCouchDBSourceStore()
    _seed_session_source(store)
    activated = activate_source_revision(store=store, session_id_hash=_session_id_hash())
    assert activated.manifest_id is not None
    manifest = store.get(activated.manifest_id)
    assert manifest is not None

    changed = dict(manifest)
    changed["manifest_hash"] = dm.sha256_hash("changed-manifest")
    with pytest.raises(SourceStoreConflict):
        store.put(changed)


class _PointerRaceStore(InMemoryCouchDBSourceStore):
    def put_if_revision(self, document: dict, *, expected_rev: str):
        if document["doc_type"] == dm.SourceDocType.ACTIVE_SOURCE_REVISION:
            current = self.get(document["_id"])
            if current is not None:
                raced = dict(current)
                raced["active_revision"] = dm.sha256_hash("different-revision")
                super().put(raced)
        return super().put_if_revision(document, expected_rev=expected_rev)


class _SourceOverlapStore(InMemoryCouchDBSourceStore):
    def __init__(self, source_document_id: str) -> None:
        super().__init__()
        self._source_document_id = source_document_id
        self._changed = False

    def put_if_absent(self, document: dict):
        stored = super().put_if_absent(document)
        if (
            not self._changed
            and document["doc_type"] == dm.SourceDocType.SOURCE_REVISION_MANIFEST
        ):
            current = self.get(self._source_document_id)
            assert current is not None
            changed = dict(current)
            changed["body"] = "overlap changed public-safe source"
            changed["content_hash"] = dm.sha256_hash(changed["body"])
            super().put(changed)
            self._changed = True
        return stored


class _PinnedMemberMutationAtPointerCasStore(InMemoryCouchDBSourceStore):
    def __init__(self, source_document_id: str) -> None:
        super().__init__()
        self._source_document_id = source_document_id
        self.inject_at_pointer_cas = False

    def put_if_revision(self, document: dict, *, expected_rev: str):
        if (
            self.inject_at_pointer_cas
            and document["doc_type"] == dm.SourceDocType.ACTIVE_SOURCE_REVISION
        ):
            self.inject_at_pointer_cas = False
            current = self.get(self._source_document_id)
            assert current is not None
            changed = dict(current)
            changed["body"] = "raced changed public-safe source"
            changed["content_hash"] = dm.sha256_hash(changed["body"])
            # Model a remote persistent-store overwrite after this process's
            # write guard. The activation's final origin-drift fence must
            # still reject the pointer transition.
            changed["_rev"] = "999-external-origin-overwrite"
            self._docs[self._source_document_id] = changed
        return super().put_if_revision(document, expected_rev=expected_rev)


class _PersistedMemberCorruptionBeforePointerCasStore(InMemoryCouchDBSourceStore):
    def __init__(self, source_document_id: str) -> None:
        super().__init__()
        self._source_document_id = source_document_id
        self._pointer_reads = 0
        self.inject_at_pre_cas_resolution = False

    def get(self, doc_id: str) -> dict | None:
        if (
            self.inject_at_pre_cas_resolution
            and doc_id == dm.active_source_revision_pointer_doc_id(_session_id_hash())
        ):
            self._pointer_reads += 1
            if self._pointer_reads == 2:
                # Model a direct persistent-store bypass which the normal
                # store contract cannot prevent. The activation pre-CAS
                # re-resolution must surface it and preserve the pointer.
                changed = self._docs[self._source_document_id]
                changed["body"] = "persisted changed public-safe source"
                changed["content_hash"] = dm.sha256_hash(changed["body"])
                self.inject_at_pre_cas_resolution = False
        return super().get(doc_id)


def test_activation_aborts_when_active_pointer_cas_is_stale() -> None:
    store = _PointerRaceStore()
    _seed_session_source(store)
    activate_source_revision(store=store, session_id_hash=_session_id_hash())

    with pytest.raises(SourceStoreConflict):
        activate_source_revision(store=store, session_id_hash=_session_id_hash())


def test_initial_activation_converges_origin_change_before_pointer_transition() -> None:
    chunk = _conversation_chunk_document()
    store = _SourceOverlapStore(chunk["_id"])
    for document in (_session_document(), chunk, _tool_evidence_bundle_document()):
        store.put(document)

    activated = activate_source_revision(store=store, session_id_hash=_session_id_hash())

    resolved = resolve_active_source_revision(store=store, session_id_hash=_session_id_hash())
    assert resolved.source_hash == activated.source_hash
    assert resolved.conversation_chunks[0]["body"] == "overlap changed public-safe source"
    assert resolved.conversation_chunks[0]["_id"] != chunk["_id"]


def test_active_origin_mutation_at_pointer_cas_is_fail_closed() -> None:
    session = _session_document()
    chunk = _conversation_chunk_document()
    bundle = _tool_evidence_bundle_document()
    store = _PinnedMemberMutationAtPointerCasStore(chunk["_id"])
    for document in (session, chunk, bundle):
        store.put(document)
    previous = activate_source_revision(store=store, session_id_hash=_session_id_hash())
    previous_pointer = store.get(dm.active_source_revision_pointer_doc_id(_session_id_hash()))
    previous_chunk = store.get(chunk["_id"])
    assert previous_pointer is not None
    assert previous_chunk is not None

    additional_bundle = dm.build_tool_evidence_bundle_document(
        session_id_hash=_session_id_hash(),
        provider="codex",
        project="neurons",
        part_index=2,
        part_count=2,
        evidence_index_start=1,
        evidence_index_end=1,
        record_content_hashes=[dm.sha256_hash("raced-evidence")],
        body="additional public-safe evidence",
    )
    store.put_if_absent(additional_bundle)
    store.inject_at_pointer_cas = True

    with pytest.raises(SourceStoreConflict, match="origin changed during activation"):
        activate_source_revision(
            store=store,
            session_id_hash=_session_id_hash(),
            source_document_ids=(
                session["_id"],
                chunk["_id"],
                bundle["_id"],
                additional_bundle["_id"],
            ),
        )

    assert store.get(dm.active_source_revision_pointer_doc_id(_session_id_hash())) != previous_pointer
    assert store.get(chunk["_id"]) != previous_chunk
    resolved = resolve_active_source_revision(store=store, session_id_hash=_session_id_hash())
    assert resolved.source_hash != previous.source_hash
    assert resolved.conversation_chunks[0]["body"] == chunk["body"]
    assert set(active_source_origin_document_ids(resolved)) == {
        session["_id"],
        chunk["_id"],
        bundle["_id"],
        additional_bundle["_id"],
    }


def test_pre_cas_origin_mutation_leaves_active_snapshot_resolvable_but_fail_closed() -> None:
    session = _session_document()
    chunk = _conversation_chunk_document()
    bundle = _tool_evidence_bundle_document()
    store = _PersistedMemberCorruptionBeforePointerCasStore(chunk["_id"])
    for document in (session, chunk, bundle):
        store.put(document)
    activate_source_revision(store=store, session_id_hash=_session_id_hash())
    previous_pointer = store.get(dm.active_source_revision_pointer_doc_id(_session_id_hash()))
    assert previous_pointer is not None

    additional_bundle = dm.build_tool_evidence_bundle_document(
        session_id_hash=_session_id_hash(),
        provider="codex",
        project="neurons",
        part_index=2,
        part_count=2,
        evidence_index_start=1,
        evidence_index_end=1,
        record_content_hashes=[dm.sha256_hash("pre-cas-corruption-evidence")],
        body="additional public-safe evidence",
    )
    store.put_if_absent(additional_bundle)
    store._pointer_reads = 0
    store.inject_at_pre_cas_resolution = True

    with pytest.raises(SourceStoreConflict, match="origin changed during activation"):
        activate_source_revision(
            store=store,
            session_id_hash=_session_id_hash(),
            source_document_ids=(
                session["_id"],
                chunk["_id"],
                bundle["_id"],
                additional_bundle["_id"],
            ),
        )

    assert store.get(dm.active_source_revision_pointer_doc_id(_session_id_hash())) != previous_pointer
    resolved = resolve_active_source_revision(store=store, session_id_hash=_session_id_hash())
    assert resolved.conversation_chunks[0]["body"] == chunk["body"]


def test_metadata_only_tool_evidence_bundle_passes_material_integrity():
    from agent_knowledge.couchdb_source.source_revision import _assert_material_body_integrity

    _assert_material_body_integrity(
        {
            "doc_type": dm.SourceDocType.TOOL_EVIDENCE_BUNDLE,
            "session_id_hash": _session_id_hash(),
            "project": "neurons",
            "provider": "codex",
        }
    )


def test_tool_evidence_bundle_with_body_but_no_hash_still_fails():
    from agent_knowledge.couchdb_source.source_revision import _assert_material_body_integrity

    with pytest.raises(SourceRevisionResolutionError, match="missing its material hash"):
        _assert_material_body_integrity(
            {
                "doc_type": dm.SourceDocType.TOOL_EVIDENCE_BUNDLE,
                "session_id_hash": _session_id_hash(),
                "project": "neurons",
                "provider": "codex",
                "body": "public-safe evidence summary",
            }
        )


def test_tool_evidence_bundle_body_hash_mismatch_still_fails():
    from agent_knowledge.couchdb_source.source_revision import _assert_material_body_integrity

    with pytest.raises(SourceRevisionResolutionError, match="does not match"):
        _assert_material_body_integrity(
            {
                "doc_type": dm.SourceDocType.TOOL_EVIDENCE_BUNDLE,
                "session_id_hash": _session_id_hash(),
                "project": "neurons",
                "provider": "codex",
                "content_hash": dm.sha256_hash("different body"),
                "body": "public-safe evidence summary",
            }
        )


class _CountingSourceStore(InMemoryCouchDBSourceStore):
    """Counts the two reads a request memo is allowed to collapse."""

    def __init__(self) -> None:
        super().__init__()
        self.pointer_reads = 0
        self.session_scans = 0

    def get(self, doc_id: str) -> dict | None:
        if doc_id == dm.active_source_revision_pointer_doc_id(_session_id_hash()):
            self.pointer_reads += 1
        return super().get(doc_id)

    def find_by_session(
        self,
        *,
        session_id_hash: str,
        doc_type: str = "",
        fields: list[str] | None = None,
        progress_callback=None,
    ) -> list[dict]:
        self.session_scans += 1
        return super().find_by_session(
            session_id_hash=session_id_hash,
            doc_type=doc_type,
            fields=fields,
            progress_callback=progress_callback,
        )


def test_request_memo_collapses_one_legacy_resolve_and_has_no_negative_cache() -> None:
    store = _CountingSourceStore()
    _seed_session_source(store)
    sid = _session_id_hash()
    memo = SourceResolutionMemo()
    store.pointer_reads = 0
    store.session_scans = 0

    first = resolve_active_source_revision(store=store, session_id_hash=sid, memo=memo)
    reads_after_first = store.pointer_reads
    scans = store.session_scans

    assert first.is_legacy_unpinned is True
    assert reads_after_first == 1
    assert scans == 3  # one legacy load: session + chunk + bundle

    # A memo hit still observes the live pointer revision before reuse.
    assert resolve_active_source_revision(store=store, session_id_hash=sid, memo=memo) is first
    assert store.pointer_reads == reads_after_first + 1
    assert store.session_scans == scans

    # A live read that still sees no pointer must keep the entry.
    assert memo.observe_pointer(sid, None) is False
    assert resolve_active_source_revision(store=store, session_id_hash=sid, memo=memo) is first
    assert store.pointer_reads == reads_after_first + 2
    assert store.session_scans == scans

    # A refreshed read (coverage convergence) is never served from the memo.
    refreshed = resolve_active_source_revision(
        store=store, session_id_hash=sid, memo=memo, refresh=True
    )
    assert store.session_scans == scans + 3
    assert refreshed.source_hash == first.source_hash

    # Activation is observed by the live pointer read: the legacy entry is
    # dropped and the pinned revision is resolved from its control plane.
    activate_source_revision(store=store, session_id_hash=sid)
    pointer = store.get(dm.active_source_revision_pointer_doc_id(sid))
    assert memo.observe_pointer(sid, pointer) is True
    pinned = resolve_active_source_revision(store=store, session_id_hash=sid, memo=memo)
    assert pinned is not first
    assert pinned.is_legacy_unpinned is False
    assert pinned.manifest_id is not None
    assert len(pinned.conversation_chunks) == len(first.conversation_chunks)

    # Local writes invalidate explicitly; the next resolve must not reuse the
    # pinned entry (it is a fresh object, not the memoized revision).
    memo.invalidate(sid)
    assert resolve_active_source_revision(store=store, session_id_hash=sid, memo=memo) is not pinned


def test_hash_only_resolution_keeps_bodies_out_of_request_memo() -> None:
    from agent_knowledge.couchdb_source.source_revision import (
        resolve_active_source_hash,
    )

    store = InMemoryCouchDBSourceStore()
    sid = _session_id_hash()
    _seed_session_source(store)
    expected = resolve_active_source_revision(
        store=store, session_id_hash=sid
    ).source_hash

    memo = SourceResolutionMemo()
    assert resolve_active_source_hash(
        store=store, session_id_hash=sid, memo=memo
    ) == expected
    assert memo.get(sid) is None
    assert memo.get_source_hash(sid) == expected
    assert resolve_active_source_hash(
        store=store, session_id_hash=sid, memo=memo
    ) == expected
    memo.invalidate(sid)
    assert memo.get_source_hash(sid) is None


def test_legacy_stream_resolution_matches_full_hash_without_source_bodies() -> None:
    store = _StreamTrackingStore()
    sid = _session_id_hash()
    _seed_session_source(store)
    expected = resolve_active_source_revision(store=store, session_id_hash=sid)

    store.full_scans = 0
    store.stream_scans = 0
    streamed = resolve_legacy_source_metadata(store=store, session_id_hash=sid)

    assert streamed is not None
    assert streamed.source_hash == expected.source_hash
    assert streamed.is_legacy_unpinned is True
    assert store.full_scans == 0
    assert store.stream_scans >= 3
    assert all("body" not in chunk for chunk in streamed.conversation_chunks)
    assert all("body" not in bundle for bundle in streamed.tool_evidence_bundles)


def test_legacy_metadata_projection_retains_coverage_identity_fields() -> None:
    store = _StreamTrackingStore()
    sid = _session_id_hash()
    locator_hash = dm.sha256_hash("revision-contract-locator")
    chunk_doc = _conversation_chunk_document()
    chunk_doc.update(
        provider="codex",
        project="neurons",
        source_locator_hash=locator_hash,
    )
    bundle_doc = _tool_evidence_bundle_document()
    bundle_doc.update(
        provider="codex",
        project="neurons",
        source_locator_hash=locator_hash,
    )
    store.put(_session_document())
    store.put(chunk_doc)
    store.put(bundle_doc)

    streamed = resolve_legacy_source_metadata(store=store, session_id_hash=sid)

    assert streamed is not None
    for projected in (
        streamed.conversation_chunks[0],
        streamed.tool_evidence_bundles[0],
    ):
        assert projected.get("provider") == "codex"
        assert projected.get("project") == "neurons"
        assert projected.get("source_locator_hash") == locator_hash


def test_legacy_stream_resolution_handles_many_chunks_without_full_scan() -> None:
    store = _StreamTrackingStore()
    sid = _session_id_hash()
    store.put(_session_document())
    for index in range(256):
        store.put(
            dm.build_conversation_chunk_document(
                chunk=TranscriptChunk.from_text(
                    chunk_id=f"revision-contract-chunk-{index:04d}",
                    session_id_hash=sid,
                    provider="codex",
                    project="neurons",
                    turn_start_index=index,
                    turn_end_index=index + 1,
                    text=f"public-safe source summary {index}",
                )
            )
        )
    expected = resolve_active_source_revision(store=store, session_id_hash=sid)

    store.full_scans = 0
    store.stream_scans = 0
    streamed = resolve_legacy_source_metadata(store=store, session_id_hash=sid)

    assert streamed is not None
    assert len(streamed.conversation_chunks) == 256
    assert streamed.source_hash == expected.source_hash
    assert store.full_scans == 0
    assert store.stream_scans >= 2


def test_hash_only_resolution_uses_streaming_for_legacy_sessions() -> None:
    from agent_knowledge.couchdb_source.source_revision import (
        resolve_active_source_hash,
    )

    store = _StreamTrackingStore()
    sid = _session_id_hash()
    _seed_session_source(store)
    expected = resolve_active_source_revision(store=store, session_id_hash=sid).source_hash

    store.full_scans = 0
    store.stream_scans = 0
    memo = SourceResolutionMemo()
    assert resolve_active_source_hash(store=store, session_id_hash=sid, memo=memo) == expected
    assert store.full_scans == 0
    assert store.stream_scans >= 3
    assert memo.get(sid) is None
    assert memo.get_source_hash(sid) == expected


def test_legacy_metadata_memo_reuses_only_while_fence_is_unchanged() -> None:
    store = _FencedStreamStore()
    sid = _session_id_hash()
    _seed_session_source(store)
    expected = resolve_active_source_revision(store=store, session_id_hash=sid)
    memo = SourceResolutionMemo()

    store.stream_scans = 0
    first = resolve_legacy_source_metadata(store=store, session_id_hash=sid, memo=memo)
    assert first is not None
    assert first.source_hash == expected.source_hash
    assert store.stream_scans == 3

    assert resolve_legacy_source_metadata(store=store, session_id_hash=sid, memo=memo) is first
    assert store.stream_scans == 3

    store.fence = "2-0002"
    second = resolve_legacy_source_metadata(store=store, session_id_hash=sid, memo=memo)
    assert second is not None
    assert second is not first
    assert second.source_hash == first.source_hash
    assert store.stream_scans == 6


def test_observe_fence_drops_none_and_unreadable_legacy_but_keeps_pointer_and_matching() -> None:
    store = _FencedStreamStore()
    sid = _session_id_hash()
    _seed_session_source(store)
    resolved = resolve_active_source_revision(store=store, session_id_hash=sid)
    memo = SourceResolutionMemo()

    memo.remember(resolved, fence="")
    assert memo.observe_fence(sid, "1-0001") is True
    assert memo.get(sid) is None

    memo.remember(resolved, fence="1-0001")
    assert memo.observe_fence(sid, "1-0001") is False
    assert memo.get(sid) is resolved
    assert memo.observe_fence(sid, "") is True
    assert memo.get(sid) is None

    memo.remember(resolved, pointer={"_rev": "3-abc"})
    assert memo.observe_fence(sid, "") is False
    assert memo.observe_fence(sid, "2-0002") is False
    assert memo.get(sid) is resolved


def test_active_revision_legacy_memo_reuse_requires_current_fence() -> None:
    store = _FencedStreamStore()
    sid = _session_id_hash()
    _seed_session_source(store)
    memo = SourceResolutionMemo()

    first = resolve_active_source_revision(store=store, session_id_hash=sid, memo=memo)
    scans = store.full_scans
    assert resolve_active_source_revision(store=store, session_id_hash=sid, memo=memo) is first
    assert store.full_scans == scans

    store.fence = "2-0002"
    second = resolve_active_source_revision(store=store, session_id_hash=sid, memo=memo)
    assert second is not first
    assert store.full_scans > scans

    scans = store.full_scans
    store.fence = ""
    third = resolve_active_source_revision(store=store, session_id_hash=sid, memo=memo)
    assert third is not second
    assert store.full_scans > scans


def test_active_revision_legacy_memo_not_stored_when_fence_moves_during_load() -> None:
    class MovingFenceStore(_FencedStreamStore):
        def __init__(self) -> None:
            super().__init__()
            self.armed = False

        def find_by_session(self, *args, **kwargs):
            if self.armed:
                self.armed = False
                self.fence = "9-9999"
            return super().find_by_session(*args, **kwargs)

    store = MovingFenceStore()
    sid = _session_id_hash()
    _seed_session_source(store)
    store.armed = True
    memo = SourceResolutionMemo()

    first = resolve_active_source_revision(store=store, session_id_hash=sid, memo=memo)
    scans = store.full_scans
    second = resolve_active_source_revision(store=store, session_id_hash=sid, memo=memo)
    assert second is not first
    assert store.full_scans > scans
    scans = store.full_scans
    assert resolve_active_source_revision(store=store, session_id_hash=sid, memo=memo) is second
    assert store.full_scans == scans


def test_legacy_metadata_reconstruction_is_bounded(monkeypatch) -> None:
    import threading
    from concurrent.futures import ThreadPoolExecutor

    import agent_knowledge.couchdb_source.source_revision as source_revision

    class EmptyStore:
        def get(self, _document_id):
            return None

        def iter_by_session(self, **_kwargs):
            return ()

    monkeypatch.setattr(
        source_revision, "_LEGACY_SCAN_SEMAPHORE", threading.Semaphore(2)
    )
    store = EmptyStore()
    sid = _session_id_hash()
    first_wave = threading.Event()
    third_started = threading.Event()
    release = threading.Event()
    lock = threading.Lock()
    active = 0
    peak = 0
    original = source_revision._stream_legacy_metadata_resolution

    def blocked_stream(**kwargs):
        nonlocal active, peak
        with lock:
            active += 1
            peak = max(peak, active)
            if active >= 2:
                first_wave.set()
            if active >= 3:
                third_started.set()
        try:
            assert release.wait(timeout=5)
            return original(**kwargs)
        finally:
            with lock:
                active -= 1

    monkeypatch.setattr(
        source_revision, "_stream_legacy_metadata_resolution", blocked_stream
    )
    with ThreadPoolExecutor(max_workers=6) as pool:
        futures = [
            pool.submit(
                resolve_legacy_source_metadata,
                store=store,
                session_id_hash=sid,
            )
            for _ in range(6)
        ]
        assert first_wave.wait(timeout=2)
        assert not third_started.wait(timeout=0.1)
        release.set()
        assert all(future.result(timeout=5) is not None for future in futures)
    assert peak == 2


def test_hash_only_memo_fences_legacy_and_observes_activation() -> None:
    from agent_knowledge.couchdb_source.source_revision import (
        resolve_active_source_hash,
    )

    store = _FencedStreamStore()
    sid = _session_id_hash()
    _seed_session_source(store)
    expected = resolve_active_source_revision(store=store, session_id_hash=sid).source_hash
    memo = SourceResolutionMemo()

    store.stream_scans = 0
    assert resolve_active_source_hash(store=store, session_id_hash=sid, memo=memo) == expected
    assert store.stream_scans == 3
    assert resolve_active_source_hash(store=store, session_id_hash=sid, memo=memo) == expected
    assert store.stream_scans == 3

    store.fence = "2-0002"
    assert resolve_active_source_hash(store=store, session_id_hash=sid, memo=memo) == expected
    assert store.stream_scans == 6

    activate_source_revision(store=store, session_id_hash=sid)
    pinned_expected = resolve_active_source_revision(store=store, session_id_hash=sid).source_hash
    assert resolve_active_source_hash(store=store, session_id_hash=sid, memo=memo) == pinned_expected
    assert memo.get_source_hash(sid) == pinned_expected
