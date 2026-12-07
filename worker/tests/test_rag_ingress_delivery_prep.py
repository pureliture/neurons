"""M8.1 delivery prep: payload availability gate + real backend + drain seam.

Covers:
- Slice A: delivery_payloads persistence (record/get/conflict/fill-gap) and the
  fail-closed triple-hash recovery gate.
- Slice B: delivery backend submit/uncertain/retryable/payload-unavailable mapping
  over a fake IndexAdapter (no network anywhere).
- Slice C: drain_pending_deliveries dry-run-first contract + live counters via a
  fake DeliveryBackend.
"""

import hashlib
import json
import os
from datetime import datetime, timedelta, timezone

import pytest

from agent_knowledge.rag_ingress.backfill_apply import apply_backfill_to_state_db
from agent_knowledge.rag_ingress.delivery_payload_gate import (
    PAYLOAD_HASH_MISMATCH,
    PAYLOAD_MISSING,
    PAYLOAD_OK,
    resolve_delivery_payload,
)
from agent_knowledge.rag_ingress.delivery_drain import drain_pending_deliveries
from agent_knowledge.rag_ingress.delivery_executor import (
    DeliveryBackendEvidence,
    DeliveryExecutor,
    DeliveryOutcomeUncertain,
)
from agent_knowledge.rag_ingress.index_adapter import (
    BackendDocumentHandle,
    BackendStatusDetail,
    BackendSubmitResult,
    IndexStatus,
)
from agent_knowledge.rag_ingress.server_runtime import job_id_for_payload
from agent_knowledge.rag_ingress.state_db import RAGIngressStateDB


DRAIN_NOW = datetime(2026, 7, 26, 9, 0, tzinfo=timezone.utc)


def _payload(*, key="k1", body="hello delivery body"):
    return {
        "schemaVersion": "rag_ingress_enqueue.v1",
        "source": {"host": "mac_mini", "producer": "test", "provider": "codex", "project": "p"},
        "payload": {
            "kind": "redacted_rag_ready_document",
            "redactionVersion": "redaction.v2",
            "document": {
                "filename": "doc.md",
                "contentType": "text/markdown",
                "body": body,
                "metadata": {"type": "conversation_chunk", "knowledge_id": f"kn_{key}"},
            },
        },
        "contentHash": "sha256:" + hashlib.sha256(body.encode("utf-8")).hexdigest(),
        "targetProfile": "index-transcript-memory",
        "kind": "conversation_chunk",
        "idempotencyKey": key,
    }


def _state_db(tmp_path):
    priv = tmp_path / "private"
    priv.mkdir(parents=True, exist_ok=True)
    os.chmod(priv, 0o700)
    return RAGIngressStateDB(priv / "state.sqlite")


def _seed(state_db, *payloads):
    result = apply_backfill_to_state_db(state_db=state_db, payloads=list(payloads), dry_run=False)
    assert result["conflict_count"] == 0
    return result


def _candidate_kwargs(state_db, *payloads, now=None):
    job_ids = tuple(job_id_for_payload(payload) for payload in payloads)
    dry = drain_pending_deliveries(
        state_db=state_db,
        dry_run=True,
        job_ids=job_ids,
        now=now,
    )
    return {
        "job_ids": job_ids,
        "expected_candidate_set_digest": dry["candidate_set_digest"],
    }


# ---- Slice A: delivery_payloads persistence ----

def test_record_delivery_payload_outcomes(tmp_path):
    state_db = _state_db(tmp_path)
    payload = _payload(key="ka", body="body a")

    assert state_db.record_delivery_payload(payload) == "recorded"
    assert state_db.record_delivery_payload(payload) == "already_present"
    mutated = _payload(key="ka", body="body a CHANGED")
    assert state_db.record_delivery_payload(mutated) == "conflict"
    # fail-closed: the stored payload was not overwritten by the conflict
    assert state_db.get_delivery_payload("ka") == payload


def test_record_delivery_payload_metadata_only_change_conflicts(tmp_path):
    state_db = _state_db(tmp_path)
    payload = _payload(key="meta-delivery", body="body meta")
    assert state_db.record_delivery_payload(payload) == "recorded"

    changed = json.loads(json.dumps(payload))
    changed["payload"]["document"]["metadata"]["type"] = "changed"
    assert changed["contentHash"] == payload["contentHash"]
    assert state_db.record_delivery_payload(changed) == "conflict"
    assert state_db.get_delivery_payload("meta-delivery") == payload


def test_record_delivery_payload_legacy_row_without_fingerprint_conflicts(tmp_path):
    state_db = _state_db(tmp_path)
    payload = _payload(key="legacy-delivery", body="legacy body")
    with state_db.connect() as connection:
        connection.execute(
            """
            INSERT INTO delivery_payloads (
                idempotency_key, payload_hash, envelope_fingerprint,
                payload_json, recorded_at
            ) VALUES (?, ?, '', ?, ?)
            """,
            (
                "legacy-delivery",
                payload["contentHash"],
                json.dumps(payload, sort_keys=True),
                "2026-06-10T09:00:00+00:00",
            ),
        )
    assert state_db.record_delivery_payload(payload) == "conflict"


def test_backfill_apply_persists_delivery_payload(tmp_path):
    state_db = _state_db(tmp_path)
    payload = _payload(key="kb", body="body b")
    _seed(state_db, payload)

    assert state_db.get_delivery_payload("kb") == payload


def test_backfill_rerun_fills_payload_gap_for_old_candidates(tmp_path):
    state_db = _state_db(tmp_path)
    payload = _payload(key="kc", body="body c")
    _seed(state_db, payload)
    # simulate a candidate seeded before delivery_payloads existed
    with state_db.connect() as connection:
        connection.execute("DELETE FROM delivery_payloads WHERE idempotency_key = ?", ("kc",))
    assert state_db.get_delivery_payload("kc") is None

    rerun = apply_backfill_to_state_db(state_db=state_db, payloads=[payload], dry_run=False)

    assert rerun["already_present_count"] == 1
    assert state_db.get_delivery_payload("kc") == payload


def test_resolve_delivery_payload_gate(tmp_path):
    state_db = _state_db(tmp_path)
    payload = _payload(key="kd", body="body d")
    _seed(state_db, payload)

    resolved, gate = resolve_delivery_payload(
        state_db, idempotency_key="kd", expected_payload_hash=payload["contentHash"]
    )
    assert gate == PAYLOAD_OK
    assert resolved == payload

    _missing, gate = resolve_delivery_payload(
        state_db, idempotency_key="unknown", expected_payload_hash=payload["contentHash"]
    )
    assert gate == PAYLOAD_MISSING

    # delivery job expecting a different hash must not receive this payload
    _mismatch, gate = resolve_delivery_payload(
        state_db, idempotency_key="kd", expected_payload_hash="sha256:" + "0" * 64
    )
    assert gate == PAYLOAD_HASH_MISMATCH


def test_resolve_delivery_payload_detects_tampered_body(tmp_path):
    state_db = _state_db(tmp_path)
    payload = _payload(key="ke", body="body e")
    _seed(state_db, payload)
    # tamper the stored body while keeping the stored contentHash column intact
    tampered = json.loads(json.dumps(payload))
    tampered["payload"]["document"]["body"] = "tampered body"
    with state_db.connect() as connection:
        connection.execute(
            "UPDATE delivery_payloads SET payload_json = ? WHERE idempotency_key = ?",
            (json.dumps(tampered, sort_keys=True), "ke"),
        )

    _resolved, gate = resolve_delivery_payload(
        state_db, idempotency_key="ke", expected_payload_hash=payload["contentHash"]
    )
    assert gate == PAYLOAD_HASH_MISMATCH


# ---- Slice B: CouchDB delivery backend contract ----
# The live DeliveryBackend implementation is ``CouchDBDeliveryBackend``; its
# submit / natural-key / payload-gate contract is covered in
# ``test_couchdb_delivery_backend.py``. The retired external index bridge
# backend and its adapter were removed, so no bridge-specific backend slice
# remains here.


# ---- Slice C: drain seam ----

class _FakeDeliveryBackend:
    def __init__(self, *, status="succeeded", raise_uncertain=False):
        self._status = status
        self._raise_uncertain = raise_uncertain
        self.calls = []

    def submit(self, job):
        self.calls.append(job.idempotency_key)
        if self._raise_uncertain:
            raise DeliveryOutcomeUncertain("boom")
        return DeliveryBackendEvidence(
            idempotency_key=job.idempotency_key,
            payload_hash=job.payload_hash,
            dataset_ref="ds",
            document_ref="doc",
            run="UNSTART",
            status=self._status,
        )

    def find_by_natural_key(self, idempotency_key, payload_hash):
        return None

    def status(self, dataset_ref, document_ref):
        raise AssertionError("not used")


def test_drain_dry_run_mutates_nothing_and_gates_payloads(tmp_path):
    state_db = _state_db(tmp_path)
    _seed(state_db, _payload(key="d1", body="drain 1"), _payload(key="d2", body="drain 2"))
    with state_db.connect() as connection:
        connection.execute("DELETE FROM delivery_payloads WHERE idempotency_key = ?", ("d2",))

    report = drain_pending_deliveries(state_db=state_db, dry_run=True)

    assert report["execution_status"] == "dry_run"
    assert report["selected_count"] == 2
    assert report["payload_available_count"] == 1
    assert report["payload_missing_count"] == 1
    assert report["blockers"] == ["delivery_payload_missing"]
    assert report["mutation_performed"] is False
    assert report["network_used"] is False
    # no claim happened: both rows still pending with no lease
    for key in ("d1", "d2"):
        row = state_db.get_row("delivery_jobs", "idempotency_key", key)
        assert row["status"] == "pending"
        assert row["lease_owner"] == ""


def test_drain_live_succeeds_with_fake_backend(tmp_path):
    state_db = _state_db(tmp_path)
    payload = _payload(key="d3", body="drain 3")
    _seed(state_db, payload)
    backend = _FakeDeliveryBackend(status="succeeded")

    report = drain_pending_deliveries(
        state_db=state_db,
        backend=backend,
        dry_run=False,
        **_candidate_kwargs(state_db, payload),
    )

    assert report["execution_status"] == "executed"
    assert report["selected_count"] == 1
    assert report["claimed_count"] == 1
    assert report["executed_count"] == 1
    assert report["succeeded_count"] == 1
    assert report["mutation_performed"] is True
    assert state_db.get_row("delivery_jobs", "idempotency_key", "d3")["status"] == "succeeded"


def test_drain_live_requires_explicit_candidate_binding(tmp_path):
    state_db = _state_db(tmp_path)
    payload = _payload(key="unbound-drain", body="unbound drain")
    _seed(state_db, payload)
    backend = _FakeDeliveryBackend(status="succeeded")

    report = drain_pending_deliveries(state_db=state_db, backend=backend, dry_run=False)

    assert report["execution_status"] == "blocked"
    assert report["executed_count"] == 0
    assert "job_ids_required" in report["blockers"]
    assert "candidate_set_digest_required" in report["blockers"]
    assert state_db.get_row("delivery_jobs", "idempotency_key", "unbound-drain")["status"] == "pending"


def test_drain_live_executes_only_selected_job_ids(tmp_path):
    state_db = _state_db(tmp_path)
    selected_payload = _payload(key="selected-drain", body="selected drain")
    other_payload = _payload(key="other-due-drain", body="other due drain")
    _seed(state_db, selected_payload, other_payload)
    backend = _FakeDeliveryBackend(status="succeeded")

    report = drain_pending_deliveries(
        state_db=state_db,
        backend=backend,
        dry_run=False,
        **_candidate_kwargs(state_db, selected_payload),
    )

    assert report["execution_status"] == "executed"
    assert report["selected_count"] == 1
    assert report["succeeded_count"] == 1
    assert state_db.get_row("delivery_jobs", "idempotency_key", "selected-drain")["status"] == "succeeded"
    assert state_db.get_row("delivery_jobs", "idempotency_key", "other-due-drain")["status"] == "pending"


def test_drain_live_rejects_candidate_digest_mismatch_before_mutation(tmp_path):
    state_db = _state_db(tmp_path)
    payload = _payload(key="digest-race-drain", body="digest race drain")
    _seed(state_db, payload)
    backend = _FakeDeliveryBackend(status="succeeded")
    binding = _candidate_kwargs(state_db, payload)
    binding["expected_candidate_set_digest"] = "sha256:not_current"

    report = drain_pending_deliveries(
        state_db=state_db,
        backend=backend,
        dry_run=False,
        **binding,
    )

    assert report["execution_status"] == "blocked"
    assert report["executed_count"] == 0
    assert "candidate_set_digest_mismatch" in report["blockers"]
    assert state_db.get_row("delivery_jobs", "idempotency_key", "digest-race-drain")["status"] == "pending"


def test_drain_live_rejects_row_version_race_before_backend_submit(tmp_path, monkeypatch):
    state_db = _state_db(tmp_path)
    payload = _payload(key="row-race-drain", body="row race drain")
    _seed(state_db, payload)
    backend = _FakeDeliveryBackend(status="succeeded")
    binding = _candidate_kwargs(state_db, payload)
    original_execute_once = DeliveryExecutor.execute_once_with_receipt

    def racing_execute_once(self, job_id, **kwargs):
        with state_db.connect() as connection:
            connection.execute(
                "UPDATE delivery_jobs SET updated_at = ? WHERE job_id = ?",
                ("2027-01-01T00:00:00+00:00", job_id),
            )
        return original_execute_once(self, job_id, **kwargs)

    monkeypatch.setattr(DeliveryExecutor, "execute_once_with_receipt", racing_execute_once)
    report = drain_pending_deliveries(
        state_db=state_db,
        backend=backend,
        dry_run=False,
        **binding,
    )

    assert report["execution_status"] == "blocked"
    assert report["executed_count"] == 1
    assert report["succeeded_count"] == 0
    assert report["blocked_count"] == 1
    assert "candidate_row_version_mismatch" in report["blockers"]
    assert report["mutation_performed"] is False
    assert report["network_used"] is False
    assert state_db.get_row("delivery_jobs", "idempotency_key", "row-race-drain")["status"] == "pending"


def test_drain_live_counts_retryable_and_quarantined(tmp_path):
    state_db = _state_db(tmp_path)
    first_payload = _payload(key="d4", body="drain 4")
    second_payload = _payload(key="d5", body="drain 5")
    _seed(state_db, first_payload, second_payload)
    backend = _FakeDeliveryBackend(raise_uncertain=True)

    # M8.2 policy: claim only leases; only an actual uncertain/failed outcome
    # consumes an attempt.
    first = drain_pending_deliveries(
        state_db=state_db,
        backend=backend,
        dry_run=False,
        max_attempts=2,
        now=DRAIN_NOW,
        **_candidate_kwargs(state_db, first_payload, second_payload, now=DRAIN_NOW),
    )
    assert first["retryable_count"] == 2
    assert first["quarantined_count"] == 0
    assert state_db.get_row("delivery_jobs", "idempotency_key", "d4")["attempt_count"] == 1

    # The retry must honour the durable backoff rather than retrying in a tight
    # loop. Pending jobs remain immediately selectable because they have no
    # next_retry_at value.
    not_due = drain_pending_deliveries(
        state_db=state_db,
        backend=backend,
        dry_run=False,
        max_attempts=2,
        now=DRAIN_NOW + timedelta(seconds=59),
        **_candidate_kwargs(
            state_db,
            first_payload,
            second_payload,
            now=DRAIN_NOW + timedelta(seconds=59),
        ),
    )
    assert not_due["selected_count"] == 0
    assert not_due["executed_count"] == 0

    second = drain_pending_deliveries(
        state_db=state_db,
        backend=backend,
        dry_run=False,
        max_attempts=2,
        now=DRAIN_NOW + timedelta(seconds=60),
        **_candidate_kwargs(
            state_db,
            first_payload,
            second_payload,
            now=DRAIN_NOW + timedelta(seconds=60),
        ),
    )
    assert second["quarantined_count"] == 2
    assert second["execution_status"] == "executed"
    assert state_db.get_row("delivery_jobs", "idempotency_key", "d4")["attempt_count"] == 2


def test_drain_live_requires_backend(tmp_path):
    state_db = _state_db(tmp_path)
    with pytest.raises(ValueError):
        drain_pending_deliveries(state_db=state_db, backend=None, dry_run=False)


def test_drain_respects_limit(tmp_path):
    state_db = _state_db(tmp_path)
    _seed(state_db, _payload(key="d6", body="drain 6"), _payload(key="d7", body="drain 7"))
    report = drain_pending_deliveries(state_db=state_db, dry_run=True, limit=1)
    assert report["selected_count"] == 1


def test_drain_due_retries_are_not_starved_by_pending_backlog(tmp_path):
    state_db = _state_db(tmp_path)
    replayable = _payload(key="due-replayable", body="due replayable")
    failed_retryable = _payload(key="due-failed-retryable", body="due failed retryable")
    pending_one = _payload(key="pending-one", body="pending one")
    pending_two = _payload(key="pending-two", body="pending two")
    _seed(state_db, pending_one, pending_two, replayable, failed_retryable)
    due_seed_time = DRAIN_NOW - timedelta(seconds=60)
    assert state_db.record_replayable_attempt(
        job_id_for_payload(replayable),
        now=due_seed_time,
        max_attempts=3,
        next_retry_seconds=60,
    ) == "replayable"
    assert state_db.record_failed_retryable_attempt(
        job_id_for_payload(failed_retryable),
        now=due_seed_time,
        max_attempts=3,
        next_retry_seconds=60,
    ) == "failed_retryable"
    with state_db.connect() as connection:
        connection.execute(
            "DELETE FROM delivery_payloads WHERE idempotency_key IN (?, ?)",
            ("due-replayable", "due-failed-retryable"),
        )

    report = drain_pending_deliveries(
        state_db=state_db,
        dry_run=True,
        limit=2,
        now=DRAIN_NOW,
    )

    assert report["selected_count"] == 2
    assert report["payload_missing_count"] == 2
    assert report["payload_available_count"] == 0
    assert report["blockers"] == ["delivery_payload_missing"]


def test_drain_report_is_redacted(tmp_path):
    state_db = _state_db(tmp_path)
    _seed(state_db, _payload(key="secret-key-d8", body="secret drain body"))
    report = drain_pending_deliveries(state_db=state_db, dry_run=True)
    blob = json.dumps(report)
    assert "secret-key-d8" not in blob
    assert "secret drain body" not in blob
    assert str(tmp_path) not in blob
