"""Audited correction for transcript chunks whose project label drifted.

The consumer path under test is the real backfill -> delivery executor path:
backfill preserves the original wire payload, the first mismatched delivery is
quarantined, and the correction lane must align only the transport project
labels without creating another queue message or rewriting the original.
"""

from __future__ import annotations

import hashlib
import json
import os
from datetime import datetime, timedelta, timezone

import pytest

from agent_knowledge.couchdb_source.document_model import (
    SourceDocType,
    build_conversation_chunk_document,
    conversation_chunk_doc_id,
    session_doc_id,
    sha256_hash,
)
from agent_knowledge.couchdb_source.source_store import (
    InMemoryCouchDBSourceStore,
    SourceStoreConflict,
)
from agent_knowledge.rag_ingress.backfill_apply import apply_backfill_to_state_db
from agent_knowledge.rag_ingress.couchdb_delivery_backend import CouchDBDeliveryBackend
from agent_knowledge.rag_ingress.delivery_executor import (
    DeliveryExecutor,
    DeliveryOutcomeUncertain,
)
from agent_knowledge.rag_ingress.server_runtime import job_id_for_payload
from agent_knowledge.rag_ingress.source_correction import (
    correct_transcript_project_payload,
)
from agent_knowledge.rag_ingress.state_db import RAGIngressStateDB, StaleOwnerRejected, StateDBError
from agent_knowledge.session_memory.transcript_model import TranscriptChunk

NOW = datetime(2026, 1, 1, tzinfo=timezone.utc)
PROVIDER = "hermes"
CANONICAL_PROJECT = "devin-cli"
DRIFTED_PROJECT = "workspace-label"
SESSION_ID_HASH = sha256_hash("hermes:project-correction-session")


def _payload(
    *,
    idempotency_key: str,
    chunk_id: str,
    project: str,
    body: str,
) -> dict:
    content_hash = "sha256:" + hashlib.sha256(body.encode("utf-8")).hexdigest()
    return {
        "schemaVersion": "rag_ingress_enqueue.v1",
        "source": {
            "host": "test-host",
            "producer": "test",
            "provider": PROVIDER,
            "project": project,
        },
        "payload": {
            "kind": "redacted_rag_ready_document",
            "redactionVersion": "redaction.v2",
            "document": {
                "filename": "session.md",
                "contentType": "text/markdown",
                "body": body,
                "metadata": {
                    "type": "conversation_chunk",
                    "session_id_hash": SESSION_ID_HASH,
                    "chunk_id": chunk_id,
                    "provider": PROVIDER,
                    "project": project,
                    "turn_start_index": 0,
                    "turn_end_index": 1,
                    "part_index": 1,
                    "part_count": 1,
                    "char_start": 0,
                    "char_end": len(body),
                    "observed_at_start": "2026-01-01T00:00:00Z",
                    "observed_at_end": "2026-01-01T00:01:00Z",
                },
            },
        },
        "contentHash": content_hash,
        "targetProfile": "couchdb-transcript-source",
        "kind": "conversation_chunk",
        "idempotencyKey": idempotency_key,
    }


def _payload_identity(payload: dict) -> str:
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return "sha256:" + hashlib.sha256(encoded).hexdigest()


def _seeded_db(tmp_path, *payloads: dict) -> RAGIngressStateDB:
    private = tmp_path / "private"
    private.mkdir(parents=True, exist_ok=True)
    os.chmod(private, 0o700)
    state_db = RAGIngressStateDB(private / "state.sqlite")
    result = apply_backfill_to_state_db(
        state_db=state_db,
        payloads=list(payloads),
        dry_run=False,
    )
    assert result["conflict_count"] == 0
    return state_db


def _fixture(tmp_path):
    first = _payload(
        idempotency_key="canonical-key",
        chunk_id="chunk_canonical",
        project=CANONICAL_PROJECT,
        body="first canonical project chunk",
    )
    drifted = _payload(
        idempotency_key="drifted-key",
        chunk_id="chunk_drifted",
        project=DRIFTED_PROJECT,
        body="second chunk carrying a drifted project label",
    )
    state_db = _seeded_db(tmp_path, first, drifted)
    store = InMemoryCouchDBSourceStore()
    backend = CouchDBDeliveryBackend(state_db=state_db, store=store)
    executor = DeliveryExecutor(
        state_db=state_db,
        backend=backend,
        lease_owner="correction-test-owner",
    )
    return state_db, store, backend, executor, first, drifted


def _quarantine_drifted_job(state_db, store, backend, executor, first, drifted) -> dict:
    assert executor.execute_once(job_id_for_payload(first), now=NOW) == "succeeded"
    drifted_job_id = job_id_for_payload(drifted)
    assert executor.execute_once(drifted_job_id, now=NOW + timedelta(minutes=1)) == "quarantined"
    job = state_db.get_delivery_job(drifted_job_id)
    assert job["index_run_id"] == "source_contract_violation:transcript_session_project_changed"
    assert store.get(conversation_chunk_doc_id(SESSION_ID_HASH, "chunk_drifted")) is None
    return job


def test_project_correction_transform_rewrites_transport_labels_only() -> None:
    payload = _payload(
        idempotency_key="unit-key",
        chunk_id="chunk_unit",
        project=DRIFTED_PROJECT,
        body="unit body keeps its original project text",
    )

    corrected = correct_transcript_project_payload(payload, CANONICAL_PROJECT)

    assert corrected is not payload
    assert corrected["payload"]["document"]["metadata"]["project"] == CANONICAL_PROJECT
    assert corrected["source"]["project"] == CANONICAL_PROJECT
    assert corrected["payload"]["document"]["body"] == payload["payload"]["document"]["body"]
    assert corrected["contentHash"] == payload["contentHash"]
    assert payload["payload"]["document"]["metadata"]["project"] == DRIFTED_PROJECT
    assert payload["source"]["project"] == DRIFTED_PROJECT


def test_project_correction_transform_rejects_ambiguous_labels() -> None:
    payload = _payload(
        idempotency_key="unit-ambiguous-key",
        chunk_id="chunk_unit_ambiguous",
        project=DRIFTED_PROJECT,
        body="ambiguous labels",
    )
    payload["source"]["project"] = "different-source-label"

    with pytest.raises(ValueError, match="ambiguous"):
        correct_transcript_project_payload(payload, CANONICAL_PROJECT)


def test_backfilled_project_mismatch_is_corrected_once_and_delivered(tmp_path):
    state_db, store, backend, executor, first, drifted = _fixture(tmp_path)
    quarantined = _quarantine_drifted_job(state_db, store, backend, executor, first, drifted)
    drifted_job_id = str(quarantined["job_id"])

    # A terminal quarantine is not a hidden retransmission: calling the normal
    # executor again does not submit or mutate the source store.
    docs_before = {doc["_id"]: doc["_rev"] for doc in store.all_docs()}
    assert executor.execute_once(drifted_job_id, now=NOW + timedelta(minutes=2)) == "quarantined"
    assert {doc["_id"]: doc["_rev"] for doc in store.all_docs()} == docs_before

    receipt = executor.correct_and_execute_transcript_project_once(
        drifted_job_id,
        expected_updated_at=quarantined["updated_at"],
        expected_payload_identity=_payload_identity(drifted),
        now=NOW + timedelta(minutes=3),
    )

    assert receipt.status == "succeeded"
    assert receipt.submit_attempted is True
    chunk = store.get(conversation_chunk_doc_id(SESSION_ID_HASH, "chunk_drifted"))
    assert chunk is not None
    assert chunk["doc_type"] == SourceDocType.CONVERSATION_CHUNK
    assert chunk["project"] == CANONICAL_PROJECT
    assert chunk["body"] == drifted["payload"]["document"]["body"]
    assert store.get(session_doc_id(SESSION_ID_HASH))["project"] == CANONICAL_PROJECT

    # The original wire payload remains byte-faithful; the correction exists only
    # as an audited overlay used by delivery and reconciliation.
    retained = state_db.get_delivery_payload(drifted["idempotencyKey"])
    assert retained == drifted
    effective = state_db.get_effective_delivery_payload(drifted["idempotencyKey"])
    assert effective["payload"]["document"]["metadata"]["project"] == CANONICAL_PROJECT
    assert effective["source"]["project"] == CANONICAL_PROJECT
    assert effective["contentHash"] == drifted["contentHash"]

    audit_row = state_db.get_domain_record("source-correction:" + drifted_job_id)
    assert audit_row is not None
    assert audit_row["domain_kind"] == "transcript_project_correction"
    audit = json.loads(audit_row["projection_json"])
    assert audit["schema_version"] == "transcript_project_correction.v1"
    assert audit["old_payload"] == drifted
    assert audit["corrected_payload"] == effective
    assert audit["old_payload_identity"] == _payload_identity(drifted)
    assert audit["new_payload_identity"] == _payload_identity(effective)
    assert audit["canonical_project"] == CANONICAL_PROJECT
    assert audit["contract_violation"] == "transcript_session_project_changed"

    job = state_db.get_delivery_job(drifted_job_id)
    assert job["status"] == "succeeded"
    assert job["attempt_count"] == 1
    assert any(
        row["decision"] == "transcript_project_attempt_succeeded"
        for row in state_db.list_rows("command_results")
    )
    natural = backend.find_by_natural_key(drifted["idempotencyKey"], drifted["contentHash"])
    assert natural is not None
    assert natural.status == "succeeded"

    with pytest.raises(StateDBError, match="source_correction_already_recorded_get_only"):
        executor.correct_and_execute_transcript_project_once(
            drifted_job_id,
            expected_updated_at=quarantined["updated_at"],
            expected_payload_identity=_payload_identity(drifted),
            now=NOW + timedelta(minutes=4),
        )


def test_uncertain_corrected_delivery_is_get_only_and_not_blindly_resent(tmp_path):
    state_db, store, backend, executor, first, drifted = _fixture(tmp_path)
    quarantined = _quarantine_drifted_job(state_db, store, backend, executor, first, drifted)
    drifted_job_id = str(quarantined["job_id"])
    submits = []

    def uncertain_submit(job):
        submits.append(job.job_id)
        raise DeliveryOutcomeUncertain("synthetic uncertain correction outcome")

    backend.submit = uncertain_submit
    receipt = executor.correct_and_execute_transcript_project_once(
        drifted_job_id,
        expected_updated_at=quarantined["updated_at"],
        expected_payload_identity=_payload_identity(drifted),
        now=NOW + timedelta(minutes=3),
    )

    assert receipt.status == "replayable"
    assert receipt.submit_attempted is True
    assert submits == [drifted_job_id]
    assert store.get(conversation_chunk_doc_id(SESSION_ID_HASH, "chunk_drifted")) is None
    assert (
        executor.execute_once(drifted_job_id, now=NOW + timedelta(minutes=5))
        == "correction_reconcile_required"
    )
    assert submits == [drifted_job_id]
    assert state_db.get_delivery_payload(drifted["idempotencyKey"]) == drifted


def test_correction_rejects_ambiguous_source_and_metadata_labels_before_audit(tmp_path):
    first = _payload(
        idempotency_key="canonical-key",
        chunk_id="chunk_canonical",
        project=CANONICAL_PROJECT,
        body="first canonical project chunk",
    )
    drifted = _payload(
        idempotency_key="drifted-key",
        chunk_id="chunk_drifted",
        project=DRIFTED_PROJECT,
        body="second chunk carrying a drifted project label",
    )
    drifted["source"]["project"] = "different-source-label"
    state_db = _seeded_db(tmp_path, first, drifted)
    store = InMemoryCouchDBSourceStore()
    backend = CouchDBDeliveryBackend(state_db=state_db, store=store)
    executor = DeliveryExecutor(
        state_db=state_db,
        backend=backend,
        lease_owner="correction-test-owner",
    )
    quarantined = _quarantine_drifted_job(state_db, store, backend, executor, first, drifted)
    drifted_job_id = str(quarantined["job_id"])

    with pytest.raises(ValueError, match="ambiguous"):
        executor.correct_and_execute_transcript_project_once(
            drifted_job_id,
            expected_updated_at=quarantined["updated_at"],
            expected_payload_identity=_payload_identity(drifted),
            now=NOW + timedelta(minutes=3),
        )

    assert state_db.get_domain_record("source-correction:" + drifted_job_id) is None
    assert state_db.get_delivery_job(drifted_job_id)["status"] == "quarantined"
    assert store.get(conversation_chunk_doc_id(SESSION_ID_HASH, "chunk_drifted")) is None


def test_correction_preflight_rejects_conflicting_existing_chunk_before_audit(tmp_path):
    state_db, store, backend, executor, first, drifted = _fixture(tmp_path)
    quarantined = _quarantine_drifted_job(state_db, store, backend, executor, first, drifted)
    drifted_job_id = str(quarantined["job_id"])

    conflict_body = "different body already occupying the deterministic chunk id"
    conflicting_chunk = TranscriptChunk(
        chunk_id="chunk_drifted",
        session_id_hash=SESSION_ID_HASH,
        provider=PROVIDER,
        project=CANONICAL_PROJECT,
        turn_start_index=0,
        turn_end_index=1,
        redacted_text=conflict_body,
        content_hash=sha256_hash(conflict_body),
        part_index=1,
        part_count=1,
        char_start=0,
        char_end=len(conflict_body),
        observed_at_start="2026-01-01T00:00:00Z",
        observed_at_end="2026-01-01T00:01:00Z",
    )
    store.put(build_conversation_chunk_document(chunk=conflicting_chunk, source_locator_hash=""))

    with pytest.raises(SourceStoreConflict, match="natural key conflict"):
        executor.correct_and_execute_transcript_project_once(
            drifted_job_id,
            expected_updated_at=quarantined["updated_at"],
            expected_payload_identity=_payload_identity(drifted),
            now=NOW + timedelta(minutes=3),
        )

    assert state_db.get_domain_record("source-correction:" + drifted_job_id) is None
    assert state_db.get_delivery_job(drifted_job_id)["status"] == "quarantined"


@pytest.mark.parametrize("fault", ["version", "payload_identity"])
def test_correction_preimage_mismatch_rejects_before_audit(tmp_path, fault):
    state_db, store, backend, executor, first, drifted = _fixture(tmp_path)
    quarantined = _quarantine_drifted_job(state_db, store, backend, executor, first, drifted)
    drifted_job_id = str(quarantined["job_id"])
    expected_error = StaleOwnerRejected if fault == "version" else StateDBError

    with pytest.raises(expected_error):
        executor.correct_and_execute_transcript_project_once(
            drifted_job_id,
            expected_updated_at=(
                "2000-01-01T00:00:00+00:00" if fault == "version" else quarantined["updated_at"]
            ),
            expected_payload_identity=(
                _payload_identity(drifted) if fault == "version" else "sha256:not_the_retained_payload"
            ),
            now=NOW + timedelta(minutes=3),
        )

    assert state_db.get_domain_record("source-correction:" + drifted_job_id) is None
    assert state_db.get_delivery_job(drifted_job_id)["status"] == "quarantined"
    assert store.get(conversation_chunk_doc_id(SESSION_ID_HASH, "chunk_drifted")) is None


def test_correction_rejects_live_foreign_lease_before_audit(tmp_path):
    state_db, store, backend, executor, first, drifted = _fixture(tmp_path)
    quarantined = _quarantine_drifted_job(state_db, store, backend, executor, first, drifted)
    drifted_job_id = str(quarantined["job_id"])
    with state_db.connect() as connection:
        connection.execute(
            "UPDATE delivery_jobs SET lease_owner = ?, lease_until = ? WHERE job_id = ?",
            ("foreign-owner", "2027-01-01T00:00:00+00:00", drifted_job_id),
        )

    with pytest.raises(StaleOwnerRejected):
        executor.correct_and_execute_transcript_project_once(
            drifted_job_id,
            expected_updated_at=quarantined["updated_at"],
            expected_payload_identity=_payload_identity(drifted),
            now=NOW + timedelta(minutes=3),
        )

    assert state_db.get_domain_record("source-correction:" + drifted_job_id) is None
    assert state_db.get_delivery_job(drifted_job_id)["status"] == "quarantined"
    assert store.get(conversation_chunk_doc_id(SESSION_ID_HASH, "chunk_drifted")) is None
