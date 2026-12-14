from __future__ import annotations

import pytest

from agent_knowledge.couchdb_source import document_model as dm
from agent_knowledge.couchdb_source.source_store import (
    CouchDBSourceStore,
    InMemoryCouchDBSourceStore,
    SourceContractViolation,
    SourceStoreConflict,
    SourceStoreError,
    merge_transcript_session_documents,
)
from agent_knowledge.couchdb_source.source_revision import (
    activate_source_revision,
    build_revision_scoped_source_documents,
    resolve_active_source_revision,
)
from agent_knowledge.couchdb_source.session_memory_materializer import (
    upsert_transcript_session_aggregate,
)
from agent_knowledge.session_memory.transcript_model import TranscriptChunk, TranscriptSession


def _sid() -> str:
    return dm.build_session_id_hash("codex", "sess-001")


def _session_doc() -> dict:
    session = TranscriptSession(
        session_id_hash=_sid(),
        provider="codex",
        project="neurons",
        started_at="2026-06-17T01:00:00Z",
    )
    return dm.build_transcript_session_document(session=session)


def _chunk(text: str) -> TranscriptChunk:
    # chunk_id is content-addressed off the text so distinct text -> distinct id.
    seed = "chunk_" + dm.sha256_hash(text).split(":", 1)[1][:16]
    return TranscriptChunk.from_text(
        chunk_id=seed,
        session_id_hash=_sid(),
        provider="codex",
        project="neurons",
        turn_start_index=0,
        turn_end_index=2,
        text=text,
    )


def _chunk_doc(text: str) -> dict:
    return dm.build_conversation_chunk_document(chunk=_chunk(text))


def _pin_chunk(store: InMemoryCouchDBSourceStore) -> tuple[dict, dict, str]:
    session = _session_doc()
    chunk = _chunk_doc("pinned source")
    store.put(session)
    chunk_revision = store.put(chunk)
    activate_source_revision(store=store, session_id_hash=_sid())
    return session, chunk, chunk_revision.rev


def _active_snapshot_chunk(store: InMemoryCouchDBSourceStore) -> dict:
    resolved = resolve_active_source_revision(store=store, session_id_hash=_sid())
    assert len(resolved.conversation_chunks) == 1
    return resolved.conversation_chunks[0]


def test_inmemory_store_satisfies_protocol() -> None:
    assert isinstance(InMemoryCouchDBSourceStore(), CouchDBSourceStore)


def test_put_then_get_roundtrip() -> None:
    store = InMemoryCouchDBSourceStore()
    doc = _session_doc()
    rev = store.put(doc)
    assert rev.outcome == "accepted"
    assert rev.rev.startswith("1-")
    got = store.get(doc["_id"])
    assert got is not None
    assert got["_rev"] == rev.rev
    assert got["doc_type"] == dm.SourceDocType.TRANSCRIPT_SESSION


def test_put_is_idempotent_for_identical_content() -> None:
    store = InMemoryCouchDBSourceStore()
    doc = _chunk_doc("same body")
    first = store.put(doc)
    second = store.put(_chunk_doc("same body"))
    assert second.outcome == "duplicate"
    assert second.rev == first.rev  # no revision churn on identical re-put


def test_identity_upgrade_keeps_exact_legacy_duplicate_idempotent() -> None:
    store = InMemoryCouchDBSourceStore()
    document = _chunk_doc("legacy identity body")
    first = store.put(document)
    store._docs[document["_id"]]["payload_hash"] = document["content_hash"]

    duplicate = store.put(document)

    assert duplicate.outcome == "duplicate"
    assert duplicate.rev == first.rev


def test_put_preserves_later_temporal_metadata_for_identical_chunk_body() -> None:
    store = InMemoryCouchDBSourceStore()
    original = _chunk_doc("same body")
    first = store.put(original)
    enriched = dict(original)
    enriched["observed_at_start"] = "2026-07-09T10:00:00Z"
    enriched["observed_at_end"] = "2026-07-09T10:30:00Z"

    second = store.put(enriched)

    stored = store.get(original["_id"])
    assert stored is not None
    assert second.outcome == "conflict_resolved"
    assert second.rev != first.rev
    assert stored["observed_at_start"] == "2026-07-09T10:00:00Z"
    assert stored["observed_at_end"] == "2026-07-09T10:30:00Z"


@pytest.mark.parametrize("scope_kind", ("snapshot", "current"))
def test_unpublished_revision_scoped_source_copy_rejects_changed_put_and_conditional_mutation(
    scope_kind: str,
) -> None:
    store = InMemoryCouchDBSourceStore()
    source = _chunk_doc("unpublished revision-scoped source")
    snapshot = build_revision_scoped_source_documents(
        documents=(source,),
        source_snapshot_hash=dm.sha256_hash("unpublished revision source set"),
        scope_kind=scope_kind,
    )[0]

    first = store.put(snapshot)
    before = store.get(snapshot["_id"])
    assert before is not None
    assert store.get(dm.active_source_revision_pointer_doc_id(_sid())) is None

    duplicate = store.put(snapshot)
    conditional_duplicate = store.put_if_revision(snapshot, expected_rev=first.rev)
    changed = dict(snapshot)
    changed["body"] = "changed unpublished revision-scoped source"
    changed["content_hash"] = dm.sha256_hash(changed["body"])

    assert duplicate.outcome == "duplicate"
    assert duplicate.rev == first.rev
    assert conditional_duplicate.outcome == "duplicate"
    assert conditional_duplicate.rev == first.rev
    with pytest.raises(SourceStoreConflict, match="immutable source document"):
        store.put(changed)
    with pytest.raises(SourceStoreConflict, match="immutable source document"):
        store.put_if_revision(changed, expected_rev=first.rev)
    assert store.get(snapshot["_id"]) == before


@pytest.mark.parametrize("scope_kind", ("snapshot", "current"))
def test_unpublished_revision_scoped_source_copy_cannot_be_deleted(scope_kind: str) -> None:
    store = InMemoryCouchDBSourceStore()
    source = _chunk_doc("unpublished immutable source copy")
    snapshot = build_revision_scoped_source_documents(
        documents=(source,),
        source_snapshot_hash=dm.sha256_hash("unpublished immutable source set"),
        scope_kind=scope_kind,
    )[0]
    store.put(snapshot)

    with pytest.raises(SourceStoreConflict, match="immutable"):
        store.delete(snapshot["_id"])
    assert store.get(snapshot["_id"]) is not None


def test_store_rejects_noncanonical_active_source_revision_pointer_id() -> None:
    store = InMemoryCouchDBSourceStore()

    with pytest.raises(SourceStoreError, match="active source revision pointer id is invalid"):
        store.put(
            {
                "_id": f"{dm.SourceDocType.ACTIVE_SOURCE_REVISION}:rogue",
                "doc_type": dm.SourceDocType.ACTIVE_SOURCE_REVISION,
                "session_id_hash": _sid(),
            }
        )


def test_active_snapshot_rejects_changed_put_and_conditional_put_for_its_origin() -> None:
    store = InMemoryCouchDBSourceStore()
    _session, origin_chunk, _origin_chunk_rev = _pin_chunk(store)
    chunk = _active_snapshot_chunk(store)
    chunk_rev = str(chunk["_rev"])
    before = store.get(chunk["_id"])
    assert before is not None

    duplicate = store.put(chunk)
    conditional_duplicate = store.put_if_revision(chunk, expected_rev=chunk_rev)
    changed = dict(chunk)
    changed["body"] = "changed public-safe pinned source"
    changed["content_hash"] = dm.sha256_hash(changed["body"])

    assert duplicate.outcome == "duplicate"
    assert duplicate.rev == chunk_rev
    assert conditional_duplicate.outcome == "duplicate"
    assert conditional_duplicate.rev == chunk_rev
    with pytest.raises(SourceStoreConflict, match="revision member"):
        store.put(changed)
    with pytest.raises(SourceStoreConflict, match="revision member"):
        store.put_if_revision(changed, expected_rev=chunk_rev)
    assert store.get(chunk["_id"]) == before

    changed_origin = dict(origin_chunk)
    changed_origin["body"] = "changed public-safe mutable origin"
    changed_origin["content_hash"] = dm.sha256_hash(changed_origin["body"])
    with pytest.raises(SourceStoreConflict, match="explicit successor"):
        store.put(changed_origin)


def test_delete_rejects_active_revision_control_member_and_source_documents() -> None:
    for protected_kind in ("pointer", "manifest", "member", "source"):
        store = InMemoryCouchDBSourceStore()
        _session, _origin_chunk, _origin_chunk_rev = _pin_chunk(store)
        resolved = resolve_active_source_revision(store=store, session_id_hash=_sid())
        assert resolved.manifest_id is not None
        manifest = store.get(resolved.manifest_id)
        assert manifest is not None
        active_chunk = _active_snapshot_chunk(store)
        protected_document_ids = {
            "pointer": dm.active_source_revision_pointer_doc_id(_sid()),
            "manifest": resolved.manifest_id,
            "member": manifest["members"][0]["member_id"],
            "source": active_chunk["_id"],
        }
        document_id = protected_document_ids[protected_kind]
        before = store.get(document_id)
        with pytest.raises(SourceStoreConflict, match="active source revision"):
            store.delete(document_id)
        assert store.get(document_id) == before

    store = InMemoryCouchDBSourceStore()
    _pin_chunk(store)
    resolved = resolve_active_source_revision(store=store, session_id_hash=_sid())
    inactive = _chunk_doc("unreferenced source remains deletable")
    store.put(inactive)
    assert store.delete(inactive["_id"]) is True
    assert store.get(inactive["_id"]) is None
    assert resolve_active_source_revision(store=store, session_id_hash=_sid()) == resolved


def test_delete_fails_closed_when_active_pointer_is_corrupt() -> None:
    store = InMemoryCouchDBSourceStore()
    _pin_chunk(store)
    inactive = _chunk_doc("unreferenced source with corrupt active pointer")
    store.put(inactive)
    pointer_id = dm.active_source_revision_pointer_doc_id(_sid())
    store._docs[pointer_id]["manifest_id"] = "source_revision_manifest:missing"

    with pytest.raises(SourceStoreConflict, match="active source revision is invalid"):
        store.delete(inactive["_id"])
    assert store.get(inactive["_id"]) is not None


class _PointerPublishesBetweenDeleteChecksStore(InMemoryCouchDBSourceStore):
    def __init__(self) -> None:
        super().__init__()
        self._pointer_to_publish: dict | None = None
        self._pointer_reads = 0

    def publish_on_second_pointer_read(self, pointer: dict) -> None:
        self._pointer_to_publish = dict(pointer)
        self._pointer_reads = 0

    def get(self, doc_id: str) -> dict | None:
        if doc_id == dm.active_source_revision_pointer_doc_id(_sid()) and self._pointer_to_publish:
            self._pointer_reads += 1
            if self._pointer_reads == 2:
                self._docs[doc_id] = dict(self._pointer_to_publish)
        return super().get(doc_id)


def test_delete_rechecks_pointer_before_removing_staged_source_copy() -> None:
    store = _PointerPublishesBetweenDeleteChecksStore()
    _pin_chunk(store)
    active_chunk = _active_snapshot_chunk(store)
    pointer_id = dm.active_source_revision_pointer_doc_id(_sid())
    pointer = store.get(pointer_id)
    assert pointer is not None
    store._docs.pop(pointer_id)
    store.publish_on_second_pointer_read(pointer)

    with pytest.raises(SourceStoreConflict, match="active source revision"):
        store.delete(active_chunk["_id"])
    assert store.get(active_chunk["_id"]) is not None


class _DeleteStagedSnapshotAtPointerCasStore(InMemoryCouchDBSourceStore):
    def __init__(self) -> None:
        super().__init__()
        self.staged_snapshot_id = ""
        self.delete_error: SourceStoreConflict | None = None

    def put_if_absent(self, document: dict):
        stored = super().put_if_absent(document)
        if "source_snapshot_schema_version" in document:
            self.staged_snapshot_id = str(document["_id"])
        return stored

    def put_if_revision(self, document: dict, *, expected_rev: str):
        if (
            document.get("doc_type") == dm.SourceDocType.ACTIVE_SOURCE_REVISION
            and self.staged_snapshot_id
        ):
            try:
                self.delete(self.staged_snapshot_id)
            except SourceStoreConflict as exc:
                self.delete_error = exc
        return super().put_if_revision(document, expected_rev=expected_rev)


def test_pointer_cas_cannot_delete_staged_snapshot_copy() -> None:
    store = _DeleteStagedSnapshotAtPointerCasStore()
    _seed = (_session_doc(), _chunk_doc("pointer-cas staged snapshot"))
    for document in _seed:
        store.put(document)

    resolved = activate_source_revision(store=store, session_id_hash=_sid())

    assert store.delete_error is not None
    assert store.get(store.staged_snapshot_id) is not None
    assert resolve_active_source_revision(store=store, session_id_hash=_sid()) == resolved


@pytest.mark.parametrize(
    "corrupt_active_control",
    (
        lambda pointer, _manifest: pointer.pop("manifest_id"),
        lambda pointer, _manifest: pointer.update(
            {"manifest_id": "source_revision_manifest:missing"}
        ),
        lambda _pointer, manifest: manifest.update({"members": "corrupt"}),
    ),
)
def test_incomplete_active_control_rejects_new_source_append_but_not_exact_duplicate(
    corrupt_active_control,
) -> None:
    store = InMemoryCouchDBSourceStore()
    _session, _chunk, _chunk_rev = _pin_chunk(store)
    existing_append = _chunk_doc("unreferenced append before control corruption")
    first = store.put_if_absent(existing_append)
    pointer_id = dm.active_source_revision_pointer_doc_id(_sid())
    pointer = store._docs[pointer_id]
    manifest = store._docs[pointer["manifest_id"]]
    corrupt_active_control(pointer, manifest)
    new_append = _chunk_doc("must not append through incomplete active control")

    duplicate = store.put_if_absent(existing_append)
    with pytest.raises(SourceStoreConflict, match="active source revision"):
        store.put_if_absent(new_append)

    assert first.outcome == "accepted"
    assert duplicate.outcome == "duplicate"
    assert duplicate.rev == first.rev
    assert store.get(new_append["_id"]) is None


def test_active_snapshot_rejects_temporal_patch_but_allows_unreferenced_additive_write() -> None:
    store = InMemoryCouchDBSourceStore()
    _session, _origin_chunk, _origin_chunk_rev = _pin_chunk(store)
    chunk = _active_snapshot_chunk(store)
    chunk_rev = str(chunk["_rev"])

    temporal_duplicate = store.patch_observed_time_if_content_hash(
        doc_id=chunk["_id"],
        expected_content_hash=chunk["content_hash"],
        expected_rev=chunk_rev,
        observed_at_start=str(chunk.get("observed_at_start") or ""),
        observed_at_end=str(chunk.get("observed_at_end") or ""),
    )

    assert temporal_duplicate.outcome == "duplicate"
    assert temporal_duplicate.rev == chunk_rev
    with pytest.raises(SourceStoreConflict, match="revision member"):
        store.patch_observed_time_if_content_hash(
            doc_id=chunk["_id"],
            expected_content_hash=chunk["content_hash"],
            expected_rev=chunk_rev,
            observed_at_start="2026-07-09T10:00:00Z",
            observed_at_end="2026-07-09T10:30:00Z",
        )

    additive = _chunk_doc("additive source after pin")
    accepted = store.put_if_absent(additive)
    duplicate = store.put_if_absent(additive)
    assert accepted.outcome == "accepted"
    assert duplicate.outcome == "duplicate"


def test_conditional_temporal_patch_recovers_legacy_locator_when_times_already_match() -> None:
    store = InMemoryCouchDBSourceStore()
    document = _chunk_doc("legacy locator recovery")
    document["observed_at_start"] = "2026-07-09T10:00:00Z"
    document["observed_at_end"] = "2026-07-09T10:30:00Z"
    first = store.put(document)
    replacement_locator_hash = dm.build_source_locator_hash("legacy-locator")

    patched = store.patch_observed_time_if_content_hash(
        doc_id=document["_id"],
        expected_content_hash=document["content_hash"],
        expected_rev=first.rev,
        observed_at_start=document["observed_at_start"],
        observed_at_end=document["observed_at_end"],
        expected_source_locator_hash="",
        replacement_source_locator_hash=replacement_locator_hash,
    )

    current = store.get(document["_id"])
    assert current is not None
    assert patched.rev != first.rev
    assert current["observed_at_start"] == document["observed_at_start"]
    assert current["observed_at_end"] == document["observed_at_end"]
    assert current["source_locator_hash"] == replacement_locator_hash

    duplicate = store.patch_observed_time_if_content_hash(
        doc_id=document["_id"],
        expected_content_hash=document["content_hash"],
        expected_rev=patched.rev,
        observed_at_start=document["observed_at_start"],
        observed_at_end=document["observed_at_end"],
        expected_source_locator_hash=replacement_locator_hash,
        replacement_source_locator_hash=replacement_locator_hash,
    )

    assert duplicate.outcome == "duplicate"
    assert duplicate.rev == patched.rev


def test_conditional_temporal_patch_rejects_legacy_locator_cas_drift() -> None:
    store = InMemoryCouchDBSourceStore()
    document = _chunk_doc("legacy locator cas drift")
    document["source_locator_hash"] = dm.build_source_locator_hash("current-locator")
    first = store.put(document)

    with pytest.raises(SourceStoreConflict, match="locator changed"):
        store.patch_observed_time_if_content_hash(
            doc_id=document["_id"],
            expected_content_hash=document["content_hash"],
            expected_rev=first.rev,
            observed_at_start="2026-07-09T10:00:00Z",
            observed_at_end="2026-07-09T10:30:00Z",
            expected_source_locator_hash="",
            replacement_source_locator_hash=dm.build_source_locator_hash("replacement-locator"),
        )


def test_conditional_temporal_patch_rejects_invalid_legacy_locator_replacement() -> None:
    store = InMemoryCouchDBSourceStore()
    document = _chunk_doc("invalid legacy locator replacement")
    first = store.put(document)

    with pytest.raises(ValueError, match="replacement_source_locator_hash"):
        store.patch_observed_time_if_content_hash(
            doc_id=document["_id"],
            expected_content_hash=document["content_hash"],
            expected_rev=first.rev,
            observed_at_start="2026-07-09T10:00:00Z",
            observed_at_end="2026-07-09T10:30:00Z",
            expected_source_locator_hash="",
            replacement_source_locator_hash="",
        )


def test_session_aggregate_merge_preserves_projector_currentness_and_extends_bounds() -> None:
    store = InMemoryCouchDBSourceStore()
    existing = _session_doc()
    existing.update(
        {
            "started_at": "2026-07-09T10:00:00Z",
            "ended_at": "2026-07-09T11:00:00Z",
            "observed_at_start": "2026-07-09T10:00:00Z",
            "observed_at_end": "2026-07-09T11:00:00Z",
            "materialized_at": "2026-07-16T01:00:00Z",
            "source_hash": dm.sha256_hash("projector-current"),
            "source_status": "materialized",
        }
    )
    store.put(existing)

    incoming = _session_doc()
    incoming.update(
        {
            "started_at": "2026-07-09T09:00:00Z",
            "ended_at": "2026-07-09T13:00:00Z",
            "observed_at_start": "2026-07-09T09:00:00Z",
            "observed_at_end": "2026-07-09T13:00:00Z",
            "materialized_at": "2026-07-15T01:00:00Z",
            "source_hash": dm.sha256_hash("stale-incoming"),
            "source_status": "source_unproven",
        }
    )

    revision = upsert_transcript_session_aggregate(store=store, incoming=incoming)

    current = store.get(existing["_id"])
    assert current is not None
    assert revision.outcome == "conflict_resolved"
    assert current["started_at"] == "2026-07-09T09:00:00Z"
    assert current["ended_at"] == "2026-07-09T13:00:00Z"
    assert current["observed_at_start"] == "2026-07-09T09:00:00Z"
    assert current["observed_at_end"] == "2026-07-09T13:00:00Z"
    assert current["materialized_at"] == "2026-07-16T01:00:00Z"
    assert current["source_hash"] == dm.sha256_hash("projector-current")
    assert current["source_status"] == "materialized"


def test_tool_evidence_same_body_with_distinct_coverage_is_a_new_revision() -> None:
    store = InMemoryCouchDBSourceStore()
    original = dm.build_tool_evidence_bundle_document(
        session_id_hash=_sid(),
        provider="codex",
        project="neurons",
        part_index=1,
        part_count=1,
        evidence_index_start=0,
        evidence_index_end=0,
        record_content_hashes=[dm.sha256_hash("record-a")],
        body="same public evidence summary",
    )
    changed = dm.build_tool_evidence_bundle_document(
        session_id_hash=_sid(),
        provider="codex",
        project="neurons",
        part_index=1,
        part_count=1,
        evidence_index_start=0,
        evidence_index_end=0,
        record_content_hashes=[dm.sha256_hash("record-b")],
        body="same public evidence summary",
    )

    first = store.put(original)
    second = store.put(changed)
    duplicate = store.put(changed)

    assert second.outcome == "conflict_resolved"
    assert second.rev != first.rev
    assert duplicate.outcome == "duplicate"
    assert duplicate.rev == second.rev
    assert store.get(changed["_id"])["coverage_hash"] == changed["coverage_hash"]


def test_conversation_chunk_same_body_with_distinct_position_is_a_new_revision() -> None:
    store = InMemoryCouchDBSourceStore()
    original = _chunk_doc("same positioned body")
    moved = dict(original)
    moved.update(
        {
            "turn_start_index": 2,
            "turn_end_index": 3,
            "part_index": 2,
            "part_count": 3,
            "char_start": 20,
            "char_end": 40,
        }
    )

    first = store.put(original)
    second = store.put(moved)
    duplicate = store.put(moved)

    assert second.outcome == "conflict_resolved"
    assert second.rev != first.rev
    assert duplicate.outcome == "duplicate"
    assert duplicate.rev == second.rev
    assert store.get(moved["_id"])["char_start"] == 20
    assert dm.build_source_revision_token(
        original, material_hash_field="content_hash"
    ) != dm.build_source_revision_token(moved, material_hash_field="content_hash")


def test_put_conflict_resolved_bumps_rev_for_changed_content() -> None:
    store = InMemoryCouchDBSourceStore()
    first = store.put(_chunk_doc("original body"))
    # same deterministic _id (same session + part_index) but different content
    changed = _chunk_doc("original body")
    changed["body"] = "edited body"
    changed["content_hash"] = dm.sha256_hash("edited body")
    second = store.put(changed)
    assert second.outcome == "conflict_resolved"
    assert second.rev.startswith("2-")
    assert second.rev != first.rev


def test_store_rejects_non_couchdb_owned_doc_type() -> None:
    store = InMemoryCouchDBSourceStore()
    with pytest.raises(dm.OwnershipViolation):
        store.put({"_id": "x:1", "doc_type": "transcript-memory", "session_id_hash": _sid()})


def test_store_rejects_document_without_id() -> None:
    store = InMemoryCouchDBSourceStore()
    with pytest.raises(SourceStoreError):
        store.put({"doc_type": dm.SourceDocType.TRANSCRIPT_SESSION})


def test_store_rejects_body_with_leak_defense_in_depth() -> None:
    store = InMemoryCouchDBSourceStore()
    leaking = {
        "_id": dm.conversation_chunk_doc_id(_sid(), "chunk_x"),
        "doc_type": dm.SourceDocType.CONVERSATION_CHUNK,
        "session_id_hash": _sid(),
        "content_hash": dm.sha256_hash("x"),
        "body": "leaked " + "/Users/" + "exampleuser/secret.md",
    }
    with pytest.raises(dm.SourceRedactionLeak):
        store.put(leaking)


def test_find_by_session_filters_by_doc_type() -> None:
    store = InMemoryCouchDBSourceStore()
    store.put(_session_doc())
    chunk_a, chunk_b = _chunk("body a"), _chunk("body b")
    store.put(dm.build_conversation_chunk_document(chunk=chunk_a))
    store.put(dm.build_conversation_chunk_document(chunk=chunk_b))

    chunks = store.find_by_session(
        session_id_hash=_sid(), doc_type=dm.SourceDocType.CONVERSATION_CHUNK
    )
    assert len(chunks) == 2
    assert {c["_id"] for c in chunks} == {
        dm.conversation_chunk_doc_id(_sid(), chunk_a.chunk_id),
        dm.conversation_chunk_doc_id(_sid(), chunk_b.chunk_id),
    }

    everything = store.find_by_session(session_id_hash=_sid())
    assert len(everything) == 3


def test_get_returns_independent_copy() -> None:
    store = InMemoryCouchDBSourceStore()
    doc = _session_doc()
    store.put(doc)
    got = store.get(doc["_id"])
    got["provider"] = "tampered"
    assert store.get(doc["_id"])["provider"] == "codex"


def test_aggregate_merge_identity_change_is_deterministic_contract_violation() -> None:
    existing = _session_doc()
    for field in ("provider", "project"):
        incoming = dict(_session_doc())
        incoming[field] = existing[field] + "-other"
        with pytest.raises(SourceContractViolation) as raised:
            merge_transcript_session_documents(existing=existing, incoming=incoming)
        assert raised.value.reason_code == f"transcript_session_{field}_changed"
        assert isinstance(raised.value, SourceStoreError)
        assert not isinstance(raised.value, SourceStoreConflict)
        assert "-other" not in raised.value.reason_code

    store = InMemoryCouchDBSourceStore()
    store.put(_session_doc())
    drifted = dict(_session_doc())
    drifted["project"] = "another-project"
    with pytest.raises(SourceContractViolation) as raised:
        store.merge_transcript_session_aggregate(incoming=drifted)
    assert raised.value.reason_code == "transcript_session_project_changed"


def test_aggregate_merge_requires_transcript_session_is_contract_violation() -> None:
    incoming = _chunk_doc("not a session envelope")
    with pytest.raises(SourceContractViolation) as raised:
        merge_transcript_session_documents(existing=None, incoming=incoming)
    assert raised.value.reason_code == "aggregate_merge_requires_transcript_session"


def test_aggregate_merge_over_foreign_doc_type_stays_non_terminal_store_error() -> None:
    """Store-state corruption is not payload-determined, so it must not be terminal."""
    incoming = _session_doc()
    corrupted_existing = dict(_chunk_doc("wrong family under the session id"))
    corrupted_existing["_id"] = incoming["_id"]
    with pytest.raises(SourceStoreError) as raised:
        merge_transcript_session_documents(existing=corrupted_existing, incoming=incoming)
    assert not isinstance(raised.value, SourceContractViolation)


def test_list_all_docs_range_filters_bounds_order_and_never_returns_bodies() -> None:
    store = InMemoryCouchDBSourceStore()
    for doc_id in ("b-doc", "a-doc", "c-doc", "d-doc"):
        store._docs[doc_id] = {
            "_id": doc_id,
            "_rev": f"1-{doc_id}",
            "doc_type": "transcript_session",
            "body": "SECRET_BODY_NEVER_RETURNED",
        }

    rows = store.list_all_docs_range(startkey="b-doc", endkey="d-doc", limit=3)

    assert rows == [
        {"id": "b-doc", "key": "b-doc", "rev": "1-b-doc", "deleted": False},
        {"id": "c-doc", "key": "c-doc", "rev": "1-c-doc", "deleted": False},
        {"id": "d-doc", "key": "d-doc", "rev": "1-d-doc", "deleted": False},
    ]
    assert all("body" not in row and "doc" not in row for row in rows)
    assert [row["id"] for row in store.list_all_docs_range()] == [
        "a-doc",
        "b-doc",
        "c-doc",
        "d-doc",
    ]


def test_list_all_docs_range_exclusive_end_and_limit() -> None:
    store = InMemoryCouchDBSourceStore()
    for doc_id in ("a", "b", "c"):
        store._docs[doc_id] = {"_id": doc_id, "_rev": "1-x"}

    assert [row["id"] for row in store.list_all_docs_range(endkey="c", inclusive_end=False)] == ["a", "b"]
    assert [row["id"] for row in store.list_all_docs_range(startkey="a", limit=2)] == ["a", "b"]
    assert store._docs["a"]["_id"] == "a"


@pytest.mark.parametrize("bad_limit", (True, 0, -1, 1.5, "2"))
def test_list_all_docs_range_rejects_invalid_limit(bad_limit) -> None:
    store = InMemoryCouchDBSourceStore()
    with pytest.raises(ValueError, match="positive integer"):
        store.list_all_docs_range(limit=bad_limit)


@pytest.mark.parametrize("startkey,endkey", ((1, ""), ("", None), (False, "x")))
def test_list_all_docs_range_rejects_non_string_keys(startkey, endkey) -> None:
    store = InMemoryCouchDBSourceStore()
    with pytest.raises(ValueError, match="must be strings"):
        store.list_all_docs_range(startkey=startkey, endkey=endkey)
