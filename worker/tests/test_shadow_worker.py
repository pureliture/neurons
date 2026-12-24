import asyncio
import copy
import hashlib
import os
import sqlite3
import sys
import threading
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

from agent_knowledge.couchdb_source.document_model import conversation_chunk_doc_id
from agent_knowledge.couchdb_source.source_store import InMemoryCouchDBSourceStore
from agent_knowledge.redaction import redact_text_v2
from agent_knowledge.rag_ingress.couchdb_delivery_backend import CouchDBDeliveryBackend
from agent_knowledge.rag_ingress.delivery_executor import DeliveryExecutor
from agent_knowledge.rag_ingress.shadow_worker import (
    IngestStateStore,
    build_synthetic_event,
    process_payload,
)
from agent_knowledge.rag_ingress.state_sink import StateDBIngressSink

REPO_ROOT = Path(__file__).resolve().parents[2]
SHADOW_SESSION_ID_HASH = "sha256:" + hashlib.sha256(b"shadow-worker-session").hexdigest()


def test_target_profile_contract_keeps_logical_backend_kind_without_bridge_env():
    """The logical target-profile contract survives; the retired bridge env does not.

    The profile ids / dataset roles are a public routing contract, so they stay.
    The retired external index bridge had no runtime left, so its per-profile
    dataset env keys must not reappear in compose or .env.example.
    """
    profiles = _target_profile_contract()
    application_profiles = _application_target_profiles()

    assert list(profiles) == [
        "index-transcript-memory",
        "index-session-memory",
        "index-session-summary",
        "index-project-memory",
        "index-task-summary",
        "index-approved-memory-card",
        "index-procedural-memory",
    ]
    for profile, entry in profiles.items():
        assert application_profiles[profile]["dataset-role"] == entry["datasetRole"]
        assert application_profiles[profile]["adapter"] == "retired_index_bridge"

    compose = (REPO_ROOT / "compose.yaml").read_text(encoding="utf-8")
    env_example = (REPO_ROOT / ".env.example").read_text(encoding="utf-8")
    for entry in profiles.values():
        assert entry["retiredIndexBridgeDatasetEnv"] not in compose
        assert entry["retiredIndexBridgeDatasetEnv"] not in env_example


def _target_profile_contract() -> dict[str, object]:
    contract = yaml.safe_load(
        (REPO_ROOT / "docs/contracts/target-profiles.yaml").read_text(encoding="utf-8")
    )
    assert contract["schemaVersion"] == "neurons.target_profiles.v1"
    return contract["profiles"]


def _application_target_profiles() -> dict[str, object]:
    application = yaml.safe_load(
        (REPO_ROOT / "src/main/resources/application.yml").read_text(encoding="utf-8")
    )
    return application["rag-ingress"]["target-profiles"]


def _payload_with_observed_bounds(*, tag: str) -> dict:
    payload = build_synthetic_event(tag=tag)
    payload["payload"]["document"]["metadata"].update(
        {
            "observed_at_start": "2026-07-01T00:00:00Z",
            "observed_at_end": "2026-07-01T00:05:00Z",
        }
    )
    return payload


def _couchdb_payload(*, tag: str, body: str = "safe shadow worker body") -> dict:
    payload = _payload_with_observed_bounds(tag=tag)
    payload["payload"]["document"]["body"] = body
    payload["payload"]["document"]["metadata"].update(
        {
            "session_id_hash": SHADOW_SESSION_ID_HASH,
            "chunk_id": f"chunk-{tag}",
            "turn_start_index": 0,
            "turn_end_index": 1,
            "part_index": 1,
            "part_count": 1,
            "char_start": 0,
            "char_end": len(body),
        }
    )
    payload["contentHash"] = "sha256:" + hashlib.sha256(body.encode("utf-8")).hexdigest()
    return payload


def _couchdb_backend(store: IngestStateStore) -> tuple[CouchDBDeliveryBackend, InMemoryCouchDBSourceStore]:
    couchdb_store = InMemoryCouchDBSourceStore()
    return CouchDBDeliveryBackend(state_db=store.state_db, store=couchdb_store), couchdb_store


def test_retired_default_state_store_keeps_legacy_sqlite_without_canonical_tables(tmp_path):
    db_path = tmp_path / "ingress.sqlite"
    store = IngestStateStore(db_path)
    store.record(
        idempotency_key="legacy-observer-row",
        content_hash="sha256:legacy",
        document_kind="conversation_chunk",
        target_profile="index-transcript-memory",
        status="observed_no_deliver",
        now_iso="2026-07-01T00:00:00Z",
    )

    result = process_payload(
        _payload_with_observed_bounds(tag="retired-legacy-table-contract"),
        store=store,
        backend=None,
        deliver=False,
    )

    assert result.status == "observed_no_deliver"
    with sqlite3.connect(db_path) as connection:
        table_names = {
            row[0]
            for row in connection.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table'"
            )
        }
        legacy_row = connection.execute(
            "SELECT status, content_hash FROM shadow_ingest_log WHERE idempotency_key = ?",
            ("legacy-observer-row",),
        ).fetchone()

    assert "shadow_ingest_log" in table_names
    assert "delivery_payloads" not in table_names
    assert "delivery_jobs" not in table_names
    assert legacy_row == ("observed_no_deliver", "sha256:legacy")


def test_process_payload_records_temporal_payload_and_success_proof_before_legacy_delivered_observer(tmp_path):
    store = IngestStateStore(tmp_path / "ingress.sqlite", canonical_state=True)
    payload = _couchdb_payload(tag="canonical-delivery-success")
    backend, couchdb_store = _couchdb_backend(store)
    original_record = store.record

    def record_after_canonical_success(**kwargs):
        if kwargs["status"] == "delivered":
            job = store.state_db.get_row(
                "delivery_jobs", "idempotency_key", kwargs["idempotency_key"]
            )
            assert job["status"] == "succeeded"
            assert job["index_document_id"]
        return original_record(**kwargs)

    store.record = record_after_canonical_success

    result = process_payload(payload, store=store, backend=backend, deliver=True)

    assert result.status == "delivered"
    stored_payload = store.state_db.get_delivery_payload(payload["idempotencyKey"])
    job = store.state_db.get_row("delivery_jobs", "idempotency_key", payload["idempotencyKey"])
    assert stored_payload["contentHash"] == payload["contentHash"]
    assert stored_payload["payload"]["document"]["metadata"]["observed_at_start"] == "2026-07-01T00:00:00Z"
    assert stored_payload["payload"]["document"]["metadata"]["observed_at_end"] == "2026-07-01T00:05:00Z"
    assert job["status"] == "succeeded"
    assert job["index_document_id"]
    assert job["last_reconciled_at"]
    chunk = couchdb_store.get(conversation_chunk_doc_id(SHADOW_SESSION_ID_HASH, "chunk-canonical-delivery-success"))
    assert chunk["observed_at_start"] == "2026-07-01T00:00:00Z"
    assert chunk["observed_at_end"] == "2026-07-01T00:05:00Z"


def test_couchdb_delivery_persists_wire_identity_before_deliver_time_redaction(tmp_path):
    store = IngestStateStore(tmp_path / "ingress.sqlite", canonical_state=True)
    body = "safe body dataset_id reference"
    payload = _couchdb_payload(tag="canonical-redaction-order", body=body)
    backend, couchdb_store = _couchdb_backend(store)

    result = process_payload(payload, store=store, backend=backend, deliver=True)

    assert result.status == "delivered"
    assert redact_text_v2(body) == body
    stored_payload = store.state_db.get_delivery_payload(payload["idempotencyKey"])
    assert stored_payload["contentHash"] == payload["contentHash"]
    assert stored_payload["payload"]["document"]["body"] == body
    chunk = couchdb_store.get(conversation_chunk_doc_id(SHADOW_SESSION_ID_HASH, "chunk-canonical-redaction-order"))
    assert chunk is not None
    assert chunk["body"] != body
    assert "dataset_ref" in chunk["body"]


def test_couchdb_rejects_wire_payload_that_conservative_redaction_would_change(tmp_path):
    store = IngestStateStore(tmp_path / "ingress.sqlite", canonical_state=True)
    body = "public fixture Bearer exampletoken-123456789"
    payload = _couchdb_payload(tag="canonical-wire-redaction-reject", body=body)
    backend, couchdb_store = _couchdb_backend(store)

    result = process_payload(payload, store=store, backend=backend, deliver=True)

    assert redact_text_v2(body) != body
    assert result.status == "quarantined_wire_redaction"
    assert not result.delivered
    assert store.state_db.get_delivery_payload(payload["idempotencyKey"]) is None
    assert store.state_db.get_row("delivery_jobs", "idempotency_key", payload["idempotencyKey"]) is None
    assert couchdb_store.get(conversation_chunk_doc_id(SHADOW_SESSION_ID_HASH, "chunk-canonical-wire-redaction-reject")) is None


def test_process_payload_exact_duplicate_submits_once_and_reuses_canonical_success_proof(tmp_path):
    store = IngestStateStore(tmp_path / "ingress.sqlite", canonical_state=True)
    payload = _couchdb_payload(tag="canonical-exact-duplicate")
    backend = CouchDBDeliveryBackend(
        state_db=store.state_db,
        store=InMemoryCouchDBSourceStore(),
    )
    original_submit = backend.submit
    submit_calls = 0

    def counted_submit(job):
        nonlocal submit_calls
        submit_calls += 1
        return original_submit(job)

    backend.submit = counted_submit

    first = process_payload(payload, store=store, backend=backend, deliver=True)
    second = process_payload(copy.deepcopy(payload), store=store, backend=backend, deliver=True)

    assert (first.status, second.status) == ("delivered", "deduplicated")
    assert submit_calls == 1
    assert store.state_db.scalar("SELECT COUNT(*) FROM delivery_jobs") == 1
    assert store.state_db.get_delivery_payload(payload["idempotencyKey"]) == payload
    assert store.get_delivered(payload["idempotencyKey"]) is not None


def test_process_payload_delivers_when_prior_duplicate_accept_is_still_pending(tmp_path):
    store = IngestStateStore(tmp_path / "ingress.sqlite", canonical_state=True)
    payload = _couchdb_payload(tag="canonical-pending-duplicate-accept")
    backend, _ = _couchdb_backend(store)
    original_submit = backend.submit
    submit_calls = 0

    def counted_submit(job):
        nonlocal submit_calls
        submit_calls += 1
        return original_submit(job)

    backend.submit = counted_submit
    prior_accept = StateDBIngressSink(state_db=store.state_db).accept_payload(payload)
    assert prior_accept["already_present"] is False

    result = process_payload(payload, store=store, backend=backend, deliver=True)

    assert result.status == "delivered"
    assert result.delivered is True
    assert submit_calls == 1
    assert store.counts() == {"delivered": 1}


def test_process_payload_uses_accept_duplicate_signal_when_first_handler_completes_after_second_accept(
    tmp_path, monkeypatch
):
    import agent_knowledge.rag_ingress.shadow_worker as shadow_worker

    store = IngestStateStore(tmp_path / "ingress.sqlite", canonical_state=True)
    payload = _couchdb_payload(tag="canonical-duplicate-completes-after-accept")
    backend, _ = _couchdb_backend(store)
    original_submit = backend.submit
    submit_calls = 0

    def counted_submit(job):
        nonlocal submit_calls
        submit_calls += 1
        return original_submit(job)

    backend.submit = counted_submit
    first_accept = StateDBIngressSink(state_db=store.state_db).accept_payload(payload)
    assert first_accept["already_present"] is False

    accepted_duplicates = []
    actual_sink = StateDBIngressSink

    class RecordingSink:
        def __init__(self, *, state_db):
            self._sink = actual_sink(state_db=state_db)

        def accept_payload(self, request_body):
            accepted = self._sink.accept_payload(request_body)
            accepted_duplicates.append(accepted["already_present"])
            return accepted

    monkeypatch.setattr(shadow_worker, "StateDBIngressSink", RecordingSink)
    completion_outcomes = []
    actual_executor = DeliveryExecutor

    class CompleteFirstHandlerBeforeSecondExecute:
        def __init__(self, *, state_db, backend, lease_owner):
            self._state_db = state_db
            self._backend = backend
            self._lease_owner = lease_owner

        def execute_once_with_receipt(self, job_id, *, max_attempts):
            completion_outcomes.append(
                actual_executor(
                    state_db=self._state_db,
                    backend=self._backend,
                    lease_owner="shadow-worker:first-handler",
                ).execute_once_with_receipt(job_id, max_attempts=max_attempts)
            )
            return actual_executor(
                state_db=self._state_db,
                backend=self._backend,
                lease_owner=self._lease_owner,
            ).execute_once_with_receipt(job_id, max_attempts=max_attempts)

    monkeypatch.setattr(
        shadow_worker, "DeliveryExecutor", CompleteFirstHandlerBeforeSecondExecute
    )
    recorded_statuses = []
    original_record = store.record

    def record_status(**kwargs):
        recorded_statuses.append(kwargs["status"])
        return original_record(**kwargs)

    store.record = record_status

    result = process_payload(payload, store=store, backend=backend, deliver=True)

    assert [receipt.status for receipt in completion_outcomes] == ["succeeded"]
    assert completion_outcomes[0].submit_attempted is True
    assert accepted_duplicates == [True]
    assert result.status == "deduplicated"
    assert result.delivered is True
    assert submit_calls == 1
    assert recorded_statuses == ["deduplicated"]


def test_process_payload_conflict_preserves_canonical_and_legacy_delivery_observers(tmp_path):
    store = IngestStateStore(tmp_path / "ingress.sqlite", canonical_state=True)
    original = _couchdb_payload(tag="canonical-content-conflict")
    conflict = _couchdb_payload(
        tag="canonical-content-conflict-replacement",
        body="replacement body for the same idempotency key",
    )
    conflict["idempotencyKey"] = original["idempotencyKey"]
    backend, _ = _couchdb_backend(store)
    original_submit = backend.submit
    submit_calls = 0

    def counted_submit(job):
        nonlocal submit_calls
        submit_calls += 1
        return original_submit(job)

    backend.submit = counted_submit

    process_payload(original, store=store, backend=backend, deliver=True)
    legacy_before = store.get_delivered(original["idempotencyKey"])

    with pytest.raises(RuntimeError, match="state db accept rejected: conflict"):
        process_payload(conflict, store=store, backend=backend, deliver=True)

    assert submit_calls == 1
    assert store.state_db.get_delivery_payload(original["idempotencyKey"]) == original
    assert store.state_db.get_row(
        "delivery_jobs", "idempotency_key", original["idempotencyKey"]
    )["status"] == "succeeded"
    assert store.get_delivered(original["idempotencyKey"]) == legacy_before


@pytest.mark.parametrize("record_failure", [False, True])
def test_max_delivery_records_before_ack_and_does_not_ack_failed_record(tmp_path, monkeypatch, record_failure):
    from agent_knowledge.rag_ingress.shadow_worker import run_consume
    events = []
    store = IngestStateStore(tmp_path / "ingress.sqlite")
    class Message:
        data = b"invalid JSON"
        metadata = SimpleNamespace(num_delivered=5, sequence=SimpleNamespace(stream=7))
        async def ack(self): events.append("ack")
        async def nak(self, delay=None): events.append("nak")
    class Subscription:
        used = False
        async def fetch(self, count, timeout):
            if self.used: raise TimeoutError()
            self.used = True
            return [Message()]
    class JetStream:
        async def stream_info(self, stream): return object()
        async def pull_subscribe(self, subject, **kwargs): return Subscription()
    class Connection:
        def jetstream(self): return JetStream()
        async def drain(self): pass
    async def connect(url): return Connection()
    def record(**kwargs):
        events.append("record")
        if record_failure: raise OSError("fixture durable failure")
    store.record = record
    store.counts = lambda: {}
    monkeypatch.setitem(sys.modules, "nats", SimpleNamespace(connect=connect))
    result = asyncio.run(run_consume(nats_url="nats://fixture", stream="RAG_INGRESS_SHADOW",
        subject="rag.shadow.>", durable="fixture", store=store, backend=None, deliver=False,
        max_messages=1, log=lambda line: None))
    assert events == (["record", "nak"] if record_failure else ["record", "ack"])
    assert result["statuses"] == (["nak"] if record_failure else ["quarantined_max_deliver"])


def test_record_poison_links_original_canonical_job_and_retains_payload(tmp_path):
    from agent_knowledge.rag_ingress.shadow_worker import _record_poison
    store = IngestStateStore(tmp_path / "ingress.sqlite", canonical_state=True)
    payload = _couchdb_payload(tag="poison-original")
    accepted = StateDBIngressSink(state_db=store.state_db).accept_payload(payload)
    msg = SimpleNamespace(data=__import__("json").dumps(payload).encode(),
        metadata=SimpleNamespace(sequence=SimpleNamespace(stream=7)))
    _record_poison(store, msg, 5)
    job = store.state_db.get_delivery_job(accepted["job_id"])
    assert job["status"] == "quarantined"
    assert store.state_db.get_delivery_payload(payload["idempotencyKey"]) == payload
    with sqlite3.connect(store.path) as conn:
        assert conn.execute("SELECT status FROM shadow_ingest_log WHERE idempotency_key=?",
            (payload["idempotencyKey"],)).fetchone() == ("quarantined_max_deliver",)


def test_record_poison_normalizes_live_flat_wire_before_identity_check(tmp_path):
    from agent_knowledge.rag_ingress.shadow_worker import _record_poison
    store = IngestStateStore(tmp_path / "ingress.sqlite", canonical_state=True)
    payload = _couchdb_payload(tag="poison-flat-wire")
    accepted = StateDBIngressSink(state_db=store.state_db).accept_payload(payload)
    document = payload["payload"]["document"]
    flat_wire_payload = {
        "source": payload["source"],
        "payload": {
            "kind": payload["payload"]["kind"],
            "redactionVersion": payload["payload"]["redactionVersion"],
            "filename": document["filename"],
            "contentType": document["contentType"],
            "body": document["body"],
            "metadata": document["metadata"],
        },
        "contentHash": payload["contentHash"],
        "targetProfile": payload["targetProfile"],
        "kind": payload["kind"],
        "idempotencyKey": payload["idempotencyKey"],
    }
    msg = SimpleNamespace(data=__import__("json").dumps(flat_wire_payload).encode(),
        metadata=SimpleNamespace(sequence=SimpleNamespace(stream=8)))

    _record_poison(store, msg, 5)

    job = store.state_db.get_delivery_job(accepted["job_id"])
    assert job["status"] == "quarantined"
    assert store.state_db.get_delivery_payload(payload["idempotencyKey"]) == payload


@pytest.mark.parametrize("live_lease", [False, True])
def test_transport_quarantine_preserves_uncertainty_and_rejects_live_owner(tmp_path, live_lease):
    from agent_knowledge.rag_ingress.shadow_worker import _record_poison
    from agent_knowledge.rag_ingress.state_db import StaleOwnerRejected
    store = IngestStateStore(tmp_path / "ingress.sqlite", canonical_state=True)
    payload = _couchdb_payload(tag="transport-preserved-uncertainty")
    accepted = StateDBIngressSink(state_db=store.state_db).accept_payload(payload)
    job_id = accepted["job_id"]
    assert store.state_db.record_replayable_attempt(job_id, next_retry_seconds=0) == "replayable"
    if live_lease:
        assert store.state_db.claim_delivery_job(job_id, lease_owner="active-owner")
    before = store.state_db.get_delivery_job(job_id)
    msg = SimpleNamespace(data=__import__("json").dumps(payload).encode(),
        metadata=SimpleNamespace(sequence=SimpleNamespace(stream=8)))
    if live_lease:
        with pytest.raises(StaleOwnerRejected):
            _record_poison(store, msg, 5)
        assert store.state_db.get_delivery_job(job_id) == before
    else:
        _record_poison(store, msg, 5)
        after = store.state_db.get_delivery_job(job_id)
        assert after["status"] == "quarantined"
        assert after["attempt_count"] == before["attempt_count"] == 1
        assert after["last_error_class"] == "remote_outcome_uncertain"
    assert store.state_db.get_delivery_payload(payload["idempotencyKey"]) == payload


def test_record_poison_failure_is_not_swallowed():
    from agent_knowledge.rag_ingress.shadow_worker import _record_poison

    class BrokenStore:
        def record(self, **kwargs):
            raise OSError("fixture durable state unavailable")

    msg = SimpleNamespace(metadata=SimpleNamespace(sequence=SimpleNamespace(stream=7)))
    with pytest.raises(OSError, match="fixture durable state unavailable"):
        _record_poison(BrokenStore(), msg, 5)


@pytest.mark.parametrize("broker_deliveries", [1, 5])
def test_run_consume_naks_uncertain_delivery_and_keeps_canonical_job_replayable(tmp_path, monkeypatch, broker_deliveries):
    from agent_knowledge.rag_ingress.shadow_worker import run_consume

    store = IngestStateStore(tmp_path / "ingress.sqlite", canonical_state=True)
    payload = _couchdb_payload(tag="canonical-uncertain-delivery")

    class FailingCouchDBStore(InMemoryCouchDBSourceStore):
        def put(self, document):
            raise RuntimeError("simulated CouchDB mid-flight failure")

    backend = CouchDBDeliveryBackend(state_db=store.state_db, store=FailingCouchDBStore())

    class FakeMessage:
        def __init__(self):
            self.data = __import__("json").dumps(payload).encode("utf-8")
            self.metadata = SimpleNamespace(
                num_delivered=broker_deliveries,
                sequence=SimpleNamespace(stream=1),
            )
            self.ack_calls = 0
            self.nak_calls = 0

        async def ack(self):
            self.ack_calls += 1

        async def nak(self, delay=None):
            self.nak_calls += 1
            self.nak_delay = delay

    message = FakeMessage()

    class FakeSubscription:
        def __init__(self):
            self.fetches = 0

        async def fetch(self, _count, timeout):
            self.fetches += 1
            if self.fetches == 1:
                return [message]
            raise TimeoutError("idle")

    class FakeJetStream:
        async def stream_info(self, _stream):
            return object()

        async def pull_subscribe(self, _subject, *, durable, stream):
            return FakeSubscription()

    class FakeNatsConnection:
        def jetstream(self):
            return FakeJetStream()

        async def drain(self):
            return None

    async def connect(_url):
        return FakeNatsConnection()

    monkeypatch.setitem(sys.modules, "nats", SimpleNamespace(connect=connect))

    result = asyncio.run(
        run_consume(
            nats_url="nats://fake",
            stream="RAG_INGRESS_SHADOW",
            subject="rag.shadow.>",
            durable="shadow-test",
            store=store,
            backend=backend,
            deliver=True,
            max_messages=1,
            idle_timeout=0.01,
            log=lambda _line: None,
        )
    )

    job = store.state_db.get_row("delivery_jobs", "idempotency_key", payload["idempotencyKey"])
    assert result["statuses"] == ["nak"]
    assert message.ack_calls == 0
    assert message.nak_calls == 1
    assert message.nak_delay is not None
    assert 0 < message.nak_delay <= 60
    assert job["status"] == "replayable"
    assert store.get_delivered(payload["idempotencyKey"]) is None


def test_live_consume_does_not_accumulate_results():
    """Live (unbounded) consume must not retain every per-message status in memory."""
    import inspect

    from agent_knowledge.rag_ingress import shadow_worker

    source = inspect.getsource(shadow_worker.run_consume)
    bounded_guard = "if max_messages is not None:\n                    results.append(status)"
    assert bounded_guard in source, "results must be retained only in bounded test mode"


def test_distinct_lease_owners_submit_exact_duplicate_once(tmp_path, monkeypatch):
    store = IngestStateStore(tmp_path / "ingress.sqlite", canonical_state=True)
    payload = _couchdb_payload(tag="canonical-concurrent-duplicate")
    backend, _ = _couchdb_backend(store)
    original_submit = backend.submit
    first_submit_entered = threading.Event()
    release_first_submit = threading.Event()
    submit_calls = 0
    results = []
    errors = []

    def blocked_submit(job):
        nonlocal submit_calls
        submit_calls += 1
        first_submit_entered.set()
        assert release_first_submit.wait(timeout=5)
        return original_submit(job)

    backend.submit = blocked_submit

    def deliver(owner: str) -> None:
        try:
            results.append(
                process_payload(
                    copy.deepcopy(payload), store=store, backend=backend,
                    deliver=True, lease_owner=owner,
                )
            )
        except Exception as exc:  # noqa: BLE001 - competing lease must fail closed
            errors.append(exc)

    first = threading.Thread(target=deliver, args=("shadow-worker:one",))
    second = threading.Thread(target=deliver, args=("shadow-worker:two",))
    first.start()
    assert first_submit_entered.wait(timeout=5)
    second.start()
    second.join(timeout=5)
    release_first_submit.set()
    first.join(timeout=5)

    assert not first.is_alive()
    assert not second.is_alive()
    assert submit_calls == 1
    assert [result.status for result in results] == ["delivered"]
    assert len(errors) == 1
    assert store.state_db.get_row("delivery_jobs", "idempotency_key", payload["idempotencyKey"])["status"] == "succeeded"


def test_run_consume_assigns_unique_handler_leases_for_concurrent_exact_duplicates(tmp_path, monkeypatch):
    from agent_knowledge.rag_ingress.shadow_worker import run_consume

    store = IngestStateStore(tmp_path / "ingress.sqlite", canonical_state=True)
    payload = _couchdb_payload(tag="run-consume-concurrent-duplicate")
    backend, _ = _couchdb_backend(store)
    original_submit = backend.submit
    first_submit_entered = threading.Event()
    release_first_submit = threading.Event()
    submit_calls = 0
    assigned_owners: list[str] = []

    def blocked_submit(job):
        nonlocal submit_calls
        submit_calls += 1
        first_submit_entered.set()
        assert release_first_submit.wait(timeout=5)
        return original_submit(job)

    backend.submit = blocked_submit

    class FakeMessage:
        def __init__(self, *, delivered: int):
            self.data = __import__("json").dumps(payload).encode("utf-8")
            self.metadata = SimpleNamespace(
                num_delivered=delivered,
                sequence=SimpleNamespace(stream=delivered),
            )
            self.ack_calls = 0
            self.nak_calls = 0

        async def ack(self):
            self.ack_calls += 1

        async def nak(self, delay=None):
            self.nak_calls += 1
            self.nak_delay = delay

    first, competing, redelivery = FakeMessage(delivered=1), FakeMessage(delivered=1), FakeMessage(delivered=2)

    class FakeSubscription:
        def __init__(self):
            self.batches = [[first, competing], [redelivery]]

        async def fetch(self, _count, timeout):
            del timeout
            if self.batches:
                return self.batches.pop(0)
            raise TimeoutError("idle")

    class FakeJetStream:
        async def stream_info(self, _stream):
            return object()

        async def pull_subscribe(self, _subject, *, durable, stream):
            del durable, stream
            return FakeSubscription()

    class FakeNatsConnection:
        def jetstream(self):
            return FakeJetStream()

        async def drain(self):
            return None

    async def connect(_url):
        return FakeNatsConnection()

    monkeypatch.setitem(sys.modules, "nats", SimpleNamespace(connect=connect))

    def owner_factory(base: str, ordinal: int) -> str:
        owner = f"{base}:test-{ordinal}"
        assigned_owners.append(owner)
        return owner

    async def consume() -> dict:
        task = asyncio.create_task(
            run_consume(
                nats_url="nats://fake",
                stream="RAG_INGRESS_SHADOW",
                subject="rag.shadow.>",
                durable="shadow-test",
                store=store,
                backend=backend,
                deliver=True,
                max_messages=2,
                idle_timeout=0.01,
                fetch_batch=2,
                concurrency=2,
                lease_owner="shadow-worker:test-run",
                lease_owner_factory=owner_factory,
                log=lambda _line: None,
            )
        )
        assert await asyncio.to_thread(first_submit_entered.wait, 5)
        release_first_submit.set()
        return await task

    result = asyncio.run(consume())

    assert submit_calls == 1
    assert len(assigned_owners) == len(set(assigned_owners))
    # The window no longer drains a whole batch before refilling, so a duplicate
    # that starts while the winner still holds its lease NAKs instead of
    # racing to a deduplicated result. Exactly one handler performs the submit.
    assert "delivered" in result["statuses"] or "deduplicated" in result["statuses"]
    assert first.ack_calls <= 1 and competing.ack_calls <= 1 and redelivery.ack_calls <= 1
    assert store.state_db.get_row(
        "delivery_jobs", "idempotency_key", payload["idempotencyKey"]
    )["status"] == "succeeded"


def test_ingest_state_store_creates_new_parent_private(tmp_path):
    db_path = tmp_path / "new-private-parent" / "ingress.sqlite"

    store = IngestStateStore(db_path, canonical_state=True)

    assert not db_path.parent.exists()
    assert store.state_db is not None

    assert os.stat(db_path.parent).st_mode & 0o777 == 0o700


def test_ingest_state_store_rejects_existing_non_private_parent_without_chmod(tmp_path):
    parent = tmp_path / "existing-non-private-parent"
    parent.mkdir()
    os.chmod(parent, 0o755)

    store = IngestStateStore(parent / "ingress.sqlite", canonical_state=True)
    with pytest.raises(ValueError, match="state db parent must be private"):
        _ = store.state_db

    assert os.stat(parent).st_mode & 0o777 == 0o755


def test_worker_image_precreates_private_canonical_state_parent_without_runtime_chmod():
    dockerfile = (REPO_ROOT / "worker" / "Dockerfile").read_text(encoding="utf-8")
    state_db = (REPO_ROOT / "worker" / "lib" / "agent_knowledge" / "rag_ingress" / "state_db.py").read_text(
        encoding="utf-8"
    )

    assert "install -d -m 0700 -o appuser -g appuser /var/lib/agent-knowledge/ingest-state" in dockerfile
    assert "os.chmod(" not in state_db


def test_main_injects_couchdb_backend_directly_with_one_process_lease(tmp_path, monkeypatch):
    import agent_knowledge.rag_ingress.couchdb_delivery_backend as couchdb_delivery_backend
    import agent_knowledge.rag_ingress.shadow_worker as shadow_worker

    private_parent = tmp_path / "private"
    private_parent.mkdir()
    os.chmod(private_parent, 0o700)
    captured = {}

    def build_backend(**kwargs):
        backend = CouchDBDeliveryBackend(
            state_db=kwargs["state_db"],
            store=InMemoryCouchDBSourceStore(),
        )
        captured["built"] = backend
        captured["environ"] = kwargs["environ"]
        return backend

    async def run_consume(**kwargs):
        captured["backend"] = kwargs["backend"]
        captured["lease_owner"] = kwargs["lease_owner"]
        return {"processed": 0, "statuses": [], "store_counts": {}}

    monkeypatch.setattr(couchdb_delivery_backend, "build_couchdb_delivery_backend", build_backend)
    monkeypatch.setattr(shadow_worker, "run_consume", run_consume)
    monkeypatch.setattr(shadow_worker, "_new_lease_owner", lambda: "shadow-worker:pod-process-unique")
    monkeypatch.setattr(
        sys,
        "argv",
        ["rag-ingress-shadow-worker", "--mode", "consume", "--max-messages", "0"],
    )
    monkeypatch.setenv("INGEST_STATE_DB_PATH", str(private_parent / "ingress.sqlite"))
    monkeypatch.setenv("SHADOW_DELIVER", "1")
    monkeypatch.setenv("INGRESS_DELIVERY_BACKEND", "couchdb")
    monkeypatch.setenv("COUCHDB_URL", "http://couchdb.test")
    monkeypatch.setenv("COUCHDB_USER", "test-user")
    monkeypatch.setenv("COUCHDB_PASSWORD", "test-password")
    monkeypatch.setenv("COUCHDB_DB", "test-db")

    assert shadow_worker.main() == 0
    assert captured["backend"] is captured["built"]
    assert isinstance(captured["backend"], CouchDBDeliveryBackend)
    assert captured["lease_owner"] == "shadow-worker:pod-process-unique"
    assert captured["environ"] is os.environ


@pytest.mark.parametrize("backend_name", ("retired_index_brdige", ""))
def test_main_rejects_unknown_delivery_backend_before_state_or_backend_startup(
    tmp_path,
    monkeypatch,
    backend_name,
):
    import agent_knowledge.rag_ingress.couchdb_delivery_backend as couchdb_delivery_backend
    import agent_knowledge.rag_ingress.shadow_worker as shadow_worker

    state_path = tmp_path / "private" / "ingress.sqlite"

    def fail_backend_build(**_kwargs):
        raise AssertionError("unknown backend must not construct a delivery adapter")

    monkeypatch.setattr(
        couchdb_delivery_backend, "build_couchdb_delivery_backend", fail_backend_build
    )
    monkeypatch.setattr(
        sys,
        "argv",
        ["rag-ingress-shadow-worker", "--mode", "consume", "--max-messages", "0"],
    )
    monkeypatch.setenv("INGEST_STATE_DB_PATH", str(state_path))
    monkeypatch.setenv("SHADOW_DELIVER", "1")
    monkeypatch.setenv("INGRESS_DELIVERY_BACKEND", backend_name)

    with pytest.raises(SystemExit, match="must be one of"):
        shadow_worker.main()

    assert state_path.exists() is False


@pytest.mark.parametrize(
    "missing_name",
    ("COUCHDB_URL", "COUCHDB_USER", "COUCHDB_PASSWORD", "COUCHDB_DB"),
)
def test_main_rejects_blank_couchdb_config_before_state_or_backend_startup(
    tmp_path,
    monkeypatch,
    missing_name,
):
    import agent_knowledge.rag_ingress.couchdb_delivery_backend as couchdb_delivery_backend
    import agent_knowledge.rag_ingress.shadow_worker as shadow_worker

    private_parent = tmp_path / "private"
    private_parent.mkdir()
    os.chmod(private_parent, 0o700)
    state_path = private_parent / "ingress.sqlite"

    def fail_backend_build(**_kwargs):
        raise AssertionError("backend construction must not start with blank CouchDB config")

    monkeypatch.setattr(
        couchdb_delivery_backend,
        "build_couchdb_delivery_backend",
        fail_backend_build,
    )
    monkeypatch.setattr(
        sys,
        "argv",
        ["rag-ingress-shadow-worker", "--mode", "consume", "--max-messages", "0"],
    )
    monkeypatch.setenv("INGEST_STATE_DB_PATH", str(state_path))
    monkeypatch.setenv("SHADOW_DELIVER", "1")
    monkeypatch.setenv("INGRESS_DELIVERY_BACKEND", "couchdb")
    configured = {
        "COUCHDB_URL": "http://couchdb.test",
        "COUCHDB_USER": "test-user",
        "COUCHDB_PASSWORD": "test-password",
        "COUCHDB_DB": "test-db",
    }
    for name, value in configured.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setenv(missing_name, "   ")

    with pytest.raises(SystemExit, match=missing_name):
        shadow_worker.main()

    assert state_path.exists() is False


def test_run_consume_publishes_session_changed_after_delivery(tmp_path, monkeypatch):
    from agent_knowledge.rag_ingress.couchdb_delivery_backend import CouchDBDeliveryBackend
    from agent_knowledge.rag_ingress.shadow_worker import run_consume
    from agent_knowledge.session_memory.change_events import SessionChangeCollector

    store = IngestStateStore(tmp_path / "ingress.sqlite", canonical_state=True)
    payload = _couchdb_payload(tag="session-changed-publish")
    collector = SessionChangeCollector()
    backend = CouchDBDeliveryBackend(
        state_db=store.state_db, store=InMemoryCouchDBSourceStore(), on_session_changed=collector
    )

    class FakeMessage:
        def __init__(self):
            self.data = __import__("json").dumps(payload).encode("utf-8")
            self.metadata = SimpleNamespace(num_delivered=1, sequence=SimpleNamespace(stream=1))
            self.ack_calls = 0

        async def ack(self):
            self.ack_calls += 1

        async def nak(self, delay=None):
            raise AssertionError("delivered message must be acked")

    message = FakeMessage()

    class FakeSubscription:
        def __init__(self):
            self.fetches = 0

        async def fetch(self, _count, timeout):
            self.fetches += 1
            if self.fetches == 1:
                return [message]
            raise TimeoutError("idle")

    published = []

    class FakeJetStream:
        async def stream_info(self, _stream):
            return object()

        async def pull_subscribe(self, _subject, *, durable, stream):
            return FakeSubscription()

        async def publish(self, subject, data, *, stream=None, headers=None):
            published.append((subject, __import__("json").loads(data), stream, headers))

    class FakeNatsConnection:
        def jetstream(self):
            return FakeJetStream()

        async def drain(self):
            return None

    async def connect(_url):
        return FakeNatsConnection()

    monkeypatch.setitem(sys.modules, "nats", SimpleNamespace(connect=connect))
    logs = []

    def consume():
        return asyncio.run(
            run_consume(
                nats_url="nats://fake", stream="RAG_INGRESS_SHADOW", subject="rag.shadow.>",
                durable="shadow-test", store=store, backend=backend, deliver=True,
                max_messages=1, idle_timeout=0.01, session_change_collector=collector,
                log=logs.append,
            )
        )

    result = consume()

    assert result["statuses"] == ["delivered"]
    assert message.ack_calls == 1
    (subject, event, stream, headers), = published
    assert subject == "session_memory.changed" and stream == "SESSION_MEMORY_EVENTS"
    assert headers["Nats-Msg-Id"].startswith("sm:")
    assert event["session_id_hash"] == payload["payload"]["document"]["metadata"]["session_id_hash"]
    assert "body" not in event


def test_public_redaction_output_passes_wire_and_leak_gates():
    """Regression: the redactor's own output must not look like a leak.

    Public term substitutions used to synthesize credential-shaped prose
    ("Basic token" -> "Basic credential") and credential-URL placeholders kept
    the ``user:pass@`` shape, so an already-redacted body failed
    ``_wire_payload_is_conservatively_redacted`` and the delivery leak gate,
    surfacing as an ingress rejection / delivery quarantine.
    """
    from agent_knowledge.rag_ingress.server_runtime import public_ingress_leak_violations
    from agent_knowledge.redaction import redact_public_ingress_text

    raw = (
        "---\nschema_version: agent_knowledge_document.v2\nresult_type: conversation_chunk\n---\n"
        "Basic token handling and access token rotation were discussed.\n"
        "postgresql://alice:hunter2xyz@db.internal:5432/app kept working.\n"
        "Bearer token refresh and raw_transcript piping came up.\n"
    )
    public = redact_public_ingress_text(raw)

    assert redact_text_v2(public) == public
    assert redact_public_ingress_text(public) == public
    assert public_ingress_leak_violations(public) == []
    assert "hunter2xyz" not in public
    assert "alice" not in public

    # Narrowing the placeholder shape must not blind the gate to real leaks.
    assert public_ingress_leak_violations("Bearer ghp_ABCdef0123456789xyzQQ012345")
    assert public_ingress_leak_violations("postgresql://alice:hunter2xyz@db.internal/app")
    assert public_ingress_leak_violations("token: ghp_ABCdef0123456789xyzQQ012345")


def _pi_wire(texts=("user fact about alpha", "", "assistant answer"), revision="rev-001") -> dict:
    from agent_knowledge.couchdb_source import document_model as dm

    digest = dm.PI_SOURCE_PREFIX_SEED
    byte_offset = 0
    records: list[dict] = []
    spans: list[dict] = []
    turns = compactions = 0
    for index, text in enumerate(texts):
        ordinal = index + 2
        is_compaction = index == 1
        kind = "compaction_complete" if is_compaction else "turn"
        role = None if is_compaction else ("user" if index % 2 == 0 else "assistant")
        turns += int(not is_compaction)
        compactions += int(is_compaction)
        raw_hash = dm.sha256_hash(f"raw-{revision}-{ordinal}")
        digest = dm.sha256_hash(f"{digest}\n{ordinal}\n{kind}\n{raw_hash}")
        byte_end = byte_offset + len(text.encode("utf-8"))
        records.append(
            {
                "source_ordinal": ordinal,
                "position": {
                    "position_kind": "jsonl_bytes",
                    "raw_byte_start": ordinal * 100,
                    "raw_byte_end": ordinal * 100 + len(text.encode("utf-8")),
                    "sqlite_row_key": None,
                },
                "kind": kind,
                "role": role,
                "observed_at": None if is_compaction else f"2026-11-28T00:00:{ordinal:02d}Z",
                "timestamp_quality": "missing" if is_compaction else "exact_turn_ts",
                "redacted_text": text,
                "summary_context": "compaction notes" if is_compaction else None,
                "raw_record_sha256": raw_hash,
                "redacted_record_sha256": dm.sha256_hash(text),
                "prefix_digest_after": digest,
                "event_id_hash": None,
                "parent_id_hash": None,
            }
        )
        spans.append(
            {
                "source_ordinal": ordinal,
                "redacted_utf8_start": byte_offset,
                "redacted_utf8_end": byte_end,
            }
        )
        byte_offset = byte_end + 1
    return {
        "schema_version": dm.PI_SOURCE_WIRE_SCHEMA_VERSION,
        "provider": "pi-test",
        "session_id_hash": dm.sha256_hash("pi-live-session"),
        "source_locator_hash": dm.sha256_hash("/private/pi/live.jsonl"),
        "source_revision": revision,
        "records": records,
        "spans": spans,
        "attestation": {
            "provider": "pi-test",
            "session_id_hash": dm.sha256_hash("pi-live-session"),
            "source_locator_hash": dm.sha256_hash("/private/pi/live.jsonl"),
            "source_revision": revision,
            "scanned_ordinal_start": 2,
            "scanned_ordinal_end": len(texts) + 2,
            "total_raw_records": len(texts) + 2,
            "emitted_turn_records": turns,
            "emitted_compaction_records": compactions,
            "intentionally_filtered_records": 2,
            "corrupt_or_unknown_records": 0,
            "stream_complete": True,
            "compaction_events_preserved": True,
            "redaction_untruncated": True,
            "prefix_digest": digest,
            "redaction_version": dm.PI_SOURCE_REDACTION_VERSION,
        },
        "extraction_eligible": True,
    }


def _pi_payload(*, tag: str, wire: dict) -> dict:
    payload = _couchdb_payload(tag=tag, body="pi wire summary")
    payload["piSourceStream"] = wire
    return payload


def test_pi_wire_live_ingress_imports_source_and_dedupes_replay(tmp_path):
    import json

    from agent_knowledge.couchdb_source import document_model as dm

    store = IngestStateStore(tmp_path / "ingress.sqlite", canonical_state=True)
    backend, couchdb_store = _couchdb_backend(store)
    wire = _pi_wire()
    payload = _pi_payload(tag="pi-wire-live", wire=wire)

    result = process_payload(payload, store=store, backend=backend, deliver=True)
    assert result.status == "delivered"
    chunks = couchdb_store.find_by_session(
        session_id_hash=wire["session_id_hash"], doc_type=dm.SourceDocType.CONVERSATION_CHUNK
    )
    assert len(chunks) == 1
    assert chunks[0]["body"] == "user fact about alpha\n\nassistant answer"
    assert not any(
        key in json.dumps(chunks[0])
        for key in ("attestation", "records", "spans", "event_id_hash", "raw_record_sha256")
    )
    doc_count = len(couchdb_store._docs)

    replay = process_payload(payload, store=store, backend=backend, deliver=True)
    assert replay.status == "deduplicated"
    assert len(couchdb_store._docs) == doc_count


def test_pi_wire_invalid_contract_is_quarantined_without_source_mutation(tmp_path):
    store = IngestStateStore(tmp_path / "ingress.sqlite", canonical_state=True)
    backend, couchdb_store = _couchdb_backend(store)
    wire = _pi_wire()
    wire["schema_version"] = "pi_source_stream.v2"
    payload = _pi_payload(tag="pi-wire-invalid", wire=wire)

    result = process_payload(payload, store=store, backend=backend, deliver=True)

    assert result.status == "quarantined_wire_contract"
    assert result.delivered is False
    assert couchdb_store._docs == {}
    assert store.state_db.get_row(
        "delivery_jobs", "idempotency_key", payload["idempotencyKey"]
    ) is None


def test_pi_wire_unredacted_is_quarantined_before_source_mutation(tmp_path):
    store = IngestStateStore(tmp_path / "ingress.sqlite", canonical_state=True)
    backend, couchdb_store = _couchdb_backend(store)
    wire = _pi_wire()
    wire["records"][0]["redacted_text"] = "/Users/example/private/token value"
    payload = _pi_payload(tag="pi-wire-unredacted", wire=wire)

    result = process_payload(payload, store=store, backend=backend, deliver=True)

    assert result.status == "quarantined_wire_redaction"
    assert result.delivered is False
    assert couchdb_store._docs == {}


def test_pi_wire_new_content_activates_successor_after_ingress(tmp_path):
    from agent_knowledge.couchdb_source.source_revision import (
        activate_source_revision,
        resolve_active_source_revision,
    )

    store = IngestStateStore(tmp_path / "ingress.sqlite", canonical_state=True)
    backend, couchdb_store = _couchdb_backend(store)
    first_wire = _pi_wire()
    first = process_payload(
        _pi_payload(tag="pi-wire-first", wire=first_wire),
        store=store, backend=backend, deliver=True,
    )
    assert first.status == "delivered"
    session_id_hash = first_wire["session_id_hash"]
    activate_source_revision(store=couchdb_store, session_id_hash=session_id_hash)
    predecessor = resolve_active_source_revision(
        store=couchdb_store, session_id_hash=session_id_hash
    )

    second_wire = _pi_wire(
        texts=("new pi turn", "", "new pi answer"), revision="rev-002"
    )
    second = process_payload(
        _pi_payload(tag="pi-wire-successor", wire=second_wire),
        store=store, backend=backend, deliver=True,
    )
    assert second.status == "delivered"
    successor = resolve_active_source_revision(
        store=couchdb_store, session_id_hash=session_id_hash
    )
    assert successor.source_hash != predecessor.source_hash
    assert len(successor.conversation_chunks) == 2


def test_run_consume_surfaces_fetch_failures_without_logging_messages(tmp_path, monkeypatch):
    from agent_knowledge.rag_ingress import shadow_worker

    store = IngestStateStore(tmp_path / "ingress.sqlite")
    logs: list[str] = []

    class FakeSubscription:
        async def fetch(self, _count, timeout):
            del timeout
            raise RuntimeError("sensitive transport detail")

    class FakeJetStream:
        async def stream_info(self, _stream):
            return object()

        async def pull_subscribe(self, _subject, *, durable, stream):
            del durable, stream
            return FakeSubscription()

    class FakeNatsConnection:
        def jetstream(self):
            return FakeJetStream()

        async def drain(self):
            return None

    async def connect(_url):
        return FakeNatsConnection()

    monkeypatch.setitem(sys.modules, "nats", SimpleNamespace(connect=connect))
    with pytest.raises(RuntimeError, match="worker fetch failed error=RuntimeError") as raised:
        asyncio.run(
            shadow_worker.run_consume(
                nats_url="nats://fake",
                stream="RAG_INGRESS_SHADOW",
                subject="rag.shadow.>",
                durable="shadow-fetch-error-test",
                store=store,
                backend=None,
                deliver=False,
                max_messages=1,
                idle_timeout=0.01,
                fetch_batch=1,
                concurrency=1,
                log=logs.append,
            )
        )
    assert "sensitive transport detail" not in str(raised.value)
    assert logs == [
        "worker consume loop started stream=RAG_INGRESS_SHADOW "
        "durable=shadow-fetch-error-test concurrency=1 fetch_batch=1",
        "worker fetch failed error=RuntimeError",
    ]


def test_run_consume_never_fetches_more_than_it_can_start(tmp_path, monkeypatch):
    """A batch wider than the worker pool waits past ack_wait and is redelivered.

    ``asyncio.to_thread`` used to run on the loop default executor, capped at
    ``min(32, cpu+4)``, so ``WORKER_CONCURRENCY=24`` on a 4-core node admitted
    24 messages but started only 8. The later messages waited in the batch
    gather, exceeded the 30s ack deadline, and were delivered again.
    """
    from agent_knowledge.rag_ingress import shadow_worker

    store = IngestStateStore(tmp_path / "ingress.sqlite")
    requested: list[int] = []
    worker_limits: list[int] = []

    class FakeMessage:
        data = b"{}"
        metadata = SimpleNamespace(num_delivered=1, sequence=SimpleNamespace(stream=1))

        async def ack(self):
            return None

        async def nak(self, delay=None):
            return None

    class FakeSubscription:
        served = 0

        async def fetch(self, count, timeout):
            del timeout
            requested.append(count)
            # Record the pool the loop will hand the blocking handler to.
            loop = asyncio.get_running_loop()
            executor = getattr(loop, "_default_executor", None)
            if executor is not None:
                worker_limits.append(executor._max_workers)
            if self.served >= 3:
                raise TimeoutError("idle")
            self.served += 1
            return [FakeMessage() for _ in range(min(count, 1))]

    class FakeJetStream:
        async def stream_info(self, _stream):
            return object()

        async def pull_subscribe(self, _subject, *, durable, stream):
            del durable, stream
            return FakeSubscription()

    class FakeNatsConnection:
        def jetstream(self):
            return FakeJetStream()

        async def drain(self):
            return None

    async def connect(_url):
        return FakeNatsConnection()

    monkeypatch.setitem(sys.modules, "nats", SimpleNamespace(connect=connect))
    monkeypatch.setattr(
        shadow_worker,
        "process_payload",
        lambda *args, **kwargs: SimpleNamespace(status="delivered", delivered=True),
    )

    result = asyncio.run(
        shadow_worker.run_consume(
            nats_url="nats://fake",
            stream="RAG_INGRESS_SHADOW",
            subject="rag.shadow.>",
            durable="shadow-test",
            store=store,
            backend=None,
            deliver=False,
            max_messages=3,
            idle_timeout=0.01,
            fetch_batch=10,
            concurrency=2,
            log=lambda _line: None,
        )
    )

    assert requested[0] == 2, "the first fetch must not exceed the configured concurrency"
    assert set(worker_limits) == {2}, "the blocking pool must be sized to the concurrency"
    assert result["processed"] == 3


def _fake_run_consume_harness(monkeypatch, subscription, connection):
    from agent_knowledge.rag_ingress import shadow_worker

    class FakeJetStream:
        async def stream_info(self, _stream):
            return object()

        async def pull_subscribe(self, _subject, *, durable, stream):
            del durable, stream
            return subscription

    connection.jetstream = lambda: FakeJetStream()

    async def connect(_url):
        return connection

    monkeypatch.setitem(sys.modules, "nats", SimpleNamespace(connect=connect))
    return shadow_worker


class _FakeConsumeMessage:
    def __init__(self, tag: str, sequence: int):
        self.data = __import__("json").dumps({"tag": tag}).encode("utf-8")
        self.metadata = SimpleNamespace(
            num_delivered=1, sequence=SimpleNamespace(stream=sequence)
        )
        self.ack_calls = 0
        self.nak_calls = 0

    async def ack(self):
        self.ack_calls += 1

    async def nak(self, delay=None):
        del delay
        self.nak_calls += 1


def test_run_consume_bounded_waits_for_inflight_handler_before_returning(
    tmp_path, monkeypatch
):
    """max_messages=2 must not return at processed=1 with one handler pending."""
    slow_entered = threading.Event()
    release_slow = threading.Event()
    fast = _FakeConsumeMessage("fast", 1)
    slow = _FakeConsumeMessage("slow", 2)

    class FakeSubscription:
        def __init__(self):
            self.used = False

        async def fetch(self, _count, timeout):
            del timeout
            if self.used:
                raise TimeoutError("idle")
            self.used = True
            return [fast, slow]

    class FakeConnection:
        drained = False

        async def drain(self):
            self.drained = True

    shadow_worker = _fake_run_consume_harness(
        monkeypatch, FakeSubscription(), FakeConnection()
    )

    def fake_process(payload, store=None, backend=None, deliver=False, lease_owner=None):
        del store, backend, deliver, lease_owner
        if payload["tag"] == "slow":
            slow_entered.set()
            release_slow.wait(timeout=30)
        return SimpleNamespace(status="delivered", delivered=True)

    monkeypatch.setattr(shadow_worker, "process_payload", fake_process)
    store = IngestStateStore(tmp_path / "ingress.sqlite")

    async def consume():
        task = asyncio.create_task(
            shadow_worker.run_consume(
                nats_url="nats://fake",
                stream="RAG_INGRESS_SHADOW",
                subject="rag.shadow.>",
                durable="shadow-bounded-wait-test",
                store=store,
                backend=None,
                deliver=False,
                max_messages=2,
                idle_timeout=0.01,
                fetch_batch=2,
                concurrency=2,
                log=lambda _line: None,
            )
        )
        try:
            for _ in range(500):
                if fast.ack_calls or task.done():
                    break
                await asyncio.sleep(0.01)
            release_slow.set()
            return await task
        finally:
            release_slow.set()

    result = asyncio.run(consume())

    assert result["processed"] == 2
    assert result["statuses"] == ["delivered", "delivered"]
    assert fast.ack_calls == 1
    assert slow.ack_calls == 1


def test_run_consume_cancellation_cancels_handlers_and_drains(
    tmp_path, monkeypatch
):
    """Cancelling run_consume during asyncio.wait must not orphan handlers."""
    slow_entered = threading.Event()
    release_slow = threading.Event()
    slow = _FakeConsumeMessage("slow", 1)

    class FakeSubscription:
        def __init__(self):
            self.used = False

        async def fetch(self, _count, timeout):
            del timeout
            if self.used:
                raise TimeoutError("idle")
            self.used = True
            return [slow]

    class FakeConnection:
        drained = False

        async def drain(self):
            self.drained = True

    connection = FakeConnection()
    shadow_worker = _fake_run_consume_harness(
        monkeypatch, FakeSubscription(), connection
    )

    def fake_process(payload, store=None, backend=None, deliver=False, lease_owner=None):
        del payload, store, backend, deliver, lease_owner
        slow_entered.set()
        release_slow.wait(timeout=30)
        return SimpleNamespace(status="delivered", delivered=True)

    monkeypatch.setattr(shadow_worker, "process_payload", fake_process)
    store = IngestStateStore(tmp_path / "ingress.sqlite")

    async def consume():
        task = asyncio.create_task(
            shadow_worker.run_consume(
                nats_url="nats://fake",
                stream="RAG_INGRESS_SHADOW",
                subject="rag.shadow.>",
                durable="shadow-cancel-test",
                store=store,
                backend=None,
                deliver=False,
                max_messages=None,
                idle_timeout=0.01,
                fetch_batch=1,
                concurrency=1,
                log=lambda _line: None,
            )
        )
        try:
            assert await asyncio.to_thread(slow_entered.wait, 5)
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
            drained_at_cancel = connection.drained
            release_slow.set()
            await asyncio.sleep(0.3)
            return drained_at_cancel, slow.ack_calls
        finally:
            release_slow.set()

    drained_at_cancel, ack_calls_after = asyncio.run(consume())

    assert drained_at_cancel
    assert ack_calls_after == 0
