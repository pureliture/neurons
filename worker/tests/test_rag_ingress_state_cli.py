from __future__ import annotations

import hashlib
import json
import os
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from agent_knowledge.ledger import Ledger
from agent_knowledge.rag_ingress.backfill_apply import apply_backfill_to_state_db
from agent_knowledge.rag_ingress.delivery_executor import DeliveryBackendEvidence
from agent_knowledge.rag_ingress.server_runtime import job_id_for_payload
from agent_knowledge.rag_ingress.state_cli import main
from agent_knowledge.rag_ingress.state_db import RAGIngressStateDB
from agent_knowledge.session_memory.transcript_model import TranscriptChunk

DEFAULT_TRANSCRIPT_TARGET_PROFILE = "index-transcript-memory"


def _payload(*, key: str = "k1", body: str = "hello body") -> dict:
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
        "targetProfile": DEFAULT_TRANSCRIPT_TARGET_PROFILE,
        "kind": "conversation_chunk",
        "idempotencyKey": key,
    }


def _write_queue(tmp_path, *payloads: dict):
    root = tmp_path / "queue"
    pending = root / "pending"
    pending.mkdir(parents=True, exist_ok=True)
    for index, payload in enumerate(payloads):
        (pending / f"job_{index}.json").write_text(json.dumps(payload), encoding="utf-8")
    return root


def _state_db_path(tmp_path):
    private = tmp_path / "private"
    private.mkdir(parents=True, exist_ok=True)
    os.chmod(private, 0o700)
    return private / "state.sqlite"


def _seed_state_db(tmp_path, *payloads: dict):
    state_db = RAGIngressStateDB(_state_db_path(tmp_path))
    result = apply_backfill_to_state_db(state_db=state_db, payloads=list(payloads), dry_run=False)
    assert result["conflict_count"] == 0
    return state_db


def _delivery_row(state_db, payload):
    return state_db.get_row("delivery_jobs", "idempotency_key", payload["idempotencyKey"])


def _seed_drain_job_filter_state_db(tmp_path):
    pending_ahead = _payload(key="cli-drain-pending-ahead", body="cli drain pending ahead")
    target = _payload(key="cli-drain-target", body="cli drain target")
    replayable = _payload(key="cli-drain-replayable", body="cli drain replayable")
    state_db = _seed_state_db(tmp_path, pending_ahead, target, replayable)
    assert state_db.record_replayable_attempt(
        job_id_for_payload(replayable),
        now=datetime.now(timezone.utc) - timedelta(seconds=120),
        max_attempts=3,
        next_retry_seconds=60,
    ) == "replayable"
    return state_db, pending_ahead, target, replayable


class _CliFakeDeliveryBackend:
    def __init__(self):
        self.calls = []

    def submit(self, job):
        self.calls.append(job.idempotency_key)
        return DeliveryBackendEvidence(
            idempotency_key=job.idempotency_key,
            payload_hash=job.payload_hash,
            dataset_ref="ds",
            document_ref="doc",
            run="UNSTART",
            status="succeeded",
        )

    def find_by_natural_key(self, idempotency_key, payload_hash):
        return None

    def status(self, dataset_ref, document_ref):
        raise AssertionError("not used")


def _install_fake_live_backend(monkeypatch, backend):
    import agent_knowledge.rag_ingress.couchdb_delivery_backend as couchdb_delivery_backend

    monkeypatch.setattr(
        couchdb_delivery_backend,
        "build_couchdb_delivery_backend",
        lambda **kwargs: backend,
    )
    monkeypatch.setenv("INGRESS_DELIVERY_BACKEND", "couchdb")
    monkeypatch.setenv("COUCHDB_URL", "http://couchdb.invalid")
    monkeypatch.setenv("COUCHDB_USER", "test-user")
    monkeypatch.setenv("COUCHDB_PASSWORD", "test-password")
    monkeypatch.setenv("COUCHDB_DB", "test-db")
    monkeypatch.delenv("SESSION_MEMORY_EVENTS_PUBLISH", raising=False)


def _replay_requested_ledger(tmp_path):
    ledger = Ledger(tmp_path / "private" / "ledger.sqlite3")
    chunk = TranscriptChunk(
        chunk_id="chunk_cli_replay",
        session_id_hash="sha256:cli_replay",
        provider="codex",
        project="workspace-index-advisor",
        turn_start_index=1,
        turn_end_index=2,
        redacted_text="replay chunk redacted text",
        content_hash="sha256:ignored",
    )
    item = ledger.upsert_transcript_chunk(knowledge_id="kn_cli_replay", chunk=chunk)
    ledger.mark_enqueued(
        item["knowledge_id"],
        target_profile=DEFAULT_TRANSCRIPT_TARGET_PROFILE,
        job_id="job_original",
    )
    row = next(
        row
        for row in ledger.list_queued_documents(
            document_type="conversation_chunk",
            target_profile=DEFAULT_TRANSCRIPT_TARGET_PROFILE,
            limit=50,
        )
        if row["knowledge_id"] == item["knowledge_id"]
    )
    ledger.mark_replay_requested_if_queued(
        item["knowledge_id"],
        reason="cli_replay_test",
        expected_target_profile=row["target_profile"],
        expected_ingress_job_id=row["ingress_job_id"],
        expected_updated_at=row["updated_at"],
    )
    return ledger.path


def test_state_cli_backfill_apply_dry_run_does_not_create_state_db(tmp_path, capsys):
    queue_root = _write_queue(tmp_path, _payload(key="k1", body="b1"), _payload(key="k2", body="b2"))
    state_db_path = tmp_path / "private" / "state.sqlite"

    rc = main([
        "backfill-apply",
        "--state-db",
        str(state_db_path),
        "--queue-root",
        str(queue_root),
        "--redact-paths",
        "--dry-run",
    ])

    report = json.loads(capsys.readouterr().out)
    assert rc == 0
    assert report["dry_run"] is True
    assert report["planned_count"] == 2
    assert report["mutation_performed"] is False
    assert state_db_path.exists() is False


def test_state_cli_backfill_apply_live_is_fail_closed(tmp_path, capsys):
    queue_root = _write_queue(tmp_path, _payload(key="k1", body="b1"))
    state_db_path = tmp_path / "private" / "state.sqlite"

    rc = main([
        "backfill-apply",
        "--state-db",
        str(state_db_path),
        "--queue-root",
        str(queue_root),
        "--redact-paths",
    ])

    report = json.loads(capsys.readouterr().out)
    assert rc == 1
    assert report["status"] == "blocked_live_execution"
    assert report["mutation_performed"] is False
    assert report["network_used"] is False
    assert state_db_path.exists() is False


def test_state_cli_replay_deliver_dry_run_uses_read_only_ledger(tmp_path, capsys):
    ledger_path = _replay_requested_ledger(tmp_path)

    rc = main([
        "rag-ingress-state",
        "replay-deliver",
        "--ledger",
        str(ledger_path),
        "--ingress-url",
        "http://127.0.0.1:18080",
        "--reason",
        "cli_replay_test",
        "--redact-paths",
        "--dry-run",
    ])

    report = json.loads(capsys.readouterr().out)
    assert rc == 0
    assert report["dry_run"] is True
    assert report["selected_count"] == 1
    assert report["network_used"] is False
    assert report["mutation_performed"] is False


def test_state_cli_drain_deliveries_dry_run(tmp_path, capsys):
    _seed_state_db(tmp_path, _payload(key="drain1", body="drain body"))

    rc = main([
        "drain-deliveries",
        "--state-db",
        str(_state_db_path(tmp_path)),
        "--redact-paths",
        "--dry-run",
    ])

    report = json.loads(capsys.readouterr().out)
    assert rc == 0
    assert report["execution_status"] == "dry_run"
    assert report["selected_count"] == 1
    assert report["payload_available_count"] == 1
    assert report["network_used"] is False
    assert report["mutation_performed"] is False


def test_state_cli_drain_deliveries_job_id_dry_run_filters_target_and_redacts(tmp_path, capsys):
    state_db, pending_ahead, target, replayable = _seed_drain_job_filter_state_db(tmp_path)
    target_job_id = job_id_for_payload(target)
    before_pending = dict(_delivery_row(state_db, pending_ahead))
    before_target = dict(_delivery_row(state_db, target))
    before_replayable = dict(_delivery_row(state_db, replayable))
    with state_db.connect() as connection:
        connection.execute(
            "DELETE FROM delivery_payloads WHERE idempotency_key = ?",
            (target["idempotencyKey"],),
        )

    rc = main([
        "drain-deliveries",
        "--state-db",
        str(_state_db_path(tmp_path)),
        "--job-id",
        target_job_id,
        "--redact-paths",
        "--dry-run",
    ])

    captured = capsys.readouterr()
    report = json.loads(captured.out)
    assert rc == 0
    assert report["execution_status"] == "dry_run"
    assert report["selected_count"] == 1
    assert report["payload_available_count"] == 0
    assert report["payload_missing_count"] == 1
    assert report["blockers"] == ["delivery_payload_missing"]
    assert report["raw_ids_printed"] is False
    assert target_job_id not in captured.out + captured.err
    assert target["idempotencyKey"] not in captured.out + captured.err
    assert _delivery_row(state_db, pending_ahead) == before_pending
    assert _delivery_row(state_db, target) == before_target
    assert _delivery_row(state_db, replayable) == before_replayable


def test_state_cli_drain_deliveries_job_id_live_filters_target_and_redacts(tmp_path, monkeypatch, capsys):
    state_db, pending_ahead, target, replayable = _seed_drain_job_filter_state_db(tmp_path)
    target_job_id = job_id_for_payload(target)
    before_pending = dict(_delivery_row(state_db, pending_ahead))
    before_replayable = dict(_delivery_row(state_db, replayable))
    backend = _CliFakeDeliveryBackend()
    _install_fake_live_backend(monkeypatch, backend)

    rc = main([
        "drain-deliveries",
        "--state-db",
        str(_state_db_path(tmp_path)),
        "--job-id",
        target_job_id,
        "--redact-paths",
    ])

    captured = capsys.readouterr()
    report = json.loads(captured.out)
    assert rc == 0
    assert report["execution_status"] == "executed"
    assert report["selected_count"] == 1
    assert report["executed_count"] == 1
    assert report["succeeded_count"] == 1
    assert report["raw_ids_printed"] is False
    assert backend.calls == [target["idempotencyKey"]]
    assert _delivery_row(state_db, target)["status"] == "succeeded"
    assert _delivery_row(state_db, pending_ahead) == before_pending
    assert _delivery_row(state_db, replayable) == before_replayable
    assert target_job_id not in captured.out + captured.err
    assert target["idempotencyKey"] not in captured.out + captured.err


def test_state_cli_drain_deliveries_blank_job_id_dry_run_is_fail_closed(tmp_path, capsys):
    _seed_state_db(tmp_path, _payload(key="blank-dry", body="blank dry"))

    rc = main([
        "drain-deliveries",
        "--state-db",
        str(_state_db_path(tmp_path)),
        "--job-id",
        "",
        "--redact-paths",
        "--dry-run",
    ])

    captured = capsys.readouterr()
    assert rc == 2
    assert captured.out == ""
    assert "drain job_ids entries must be non-empty" in captured.err


def test_state_cli_drain_deliveries_blank_job_id_live_is_fail_closed(tmp_path, monkeypatch, capsys):
    payload = _payload(key="blank-live", body="blank live")
    state_db = _seed_state_db(tmp_path, payload)
    before = dict(_delivery_row(state_db, payload))
    backend = _CliFakeDeliveryBackend()
    _install_fake_live_backend(monkeypatch, backend)

    rc = main([
        "drain-deliveries",
        "--state-db",
        str(_state_db_path(tmp_path)),
        "--job-id",
        "   ",
        "--redact-paths",
    ])

    captured = capsys.readouterr()
    assert rc == 2
    assert captured.out == ""
    assert "drain job_ids entries must be non-empty" in captured.err
    assert backend.calls == []
    assert _delivery_row(state_db, payload) == before


def test_state_cli_drain_deliveries_without_job_id_preserves_unfiltered_selection(tmp_path, capsys):
    _seed_state_db(
        tmp_path,
        _payload(key="unfiltered-drain-1", body="unfiltered drain 1"),
        _payload(key="unfiltered-drain-2", body="unfiltered drain 2"),
    )

    rc = main([
        "drain-deliveries",
        "--state-db",
        str(_state_db_path(tmp_path)),
        "--redact-paths",
        "--dry-run",
    ])

    report = json.loads(capsys.readouterr().out)
    assert rc == 0
    assert report["execution_status"] == "dry_run"
    assert report["selected_count"] == 2
    assert report["payload_available_count"] == 2
    assert report["mutation_performed"] is False
    assert report["network_used"] is False


def test_state_cli_reconcile_deliveries_dry_run(tmp_path, capsys):
    payload = _payload(key="rec1", body="reconcile body")
    state_db = _seed_state_db(tmp_path, payload)
    job_id = job_id_for_payload(payload)
    assert state_db.claim_delivery_job(job_id, lease_owner="worker")
    assert state_db.mark_delivery_executing(job_id, lease_owner="worker")

    rc = main([
        "reconcile-deliveries",
        "--state-db",
        str(_state_db_path(tmp_path)),
        "--redact-paths",
        "--dry-run",
    ])

    report = json.loads(capsys.readouterr().out)
    assert rc == 0
    assert report["execution_status"] == "dry_run"
    assert report["selected_count"] == 1
    assert report["selected_status_counts"] == {
        "executing": 1,
        "failed_retryable": 0,
        "replayable": 0,
    }
    assert report["network_used"] is False
    assert report["mutation_performed"] is False


def test_state_cli_retry_quarantine_dry_run_does_not_create_state_db(tmp_path, capsys):
    state_db_path = _state_db_path(tmp_path)

    rc = main([
        "retry-quarantine",
        "--state-db",
        str(state_db_path),
        "--reason",
        "cause remediated",
        "--operator",
        "test-op",
        "--redact-paths",
        "--dry-run",
    ])

    captured = capsys.readouterr()
    report = json.loads(captured.out) if captured.out else {}
    assert rc == 2
    assert report == {}
    assert state_db_path.exists() is False


def test_state_cli_retry_quarantine_dry_run_missing_parent_returns_controlled_error(tmp_path, capsys):
    state_db_path = tmp_path / "missing-parent" / "state.db"

    rc = main([
        "retry-quarantine",
        "--state-db",
        str(state_db_path),
        "--reason",
        "cause remediated",
        "--operator",
        "test-op",
        "--redact-paths",
        "--dry-run",
    ])

    captured = capsys.readouterr()
    assert rc == 2
    assert captured.out == ""
    assert str(state_db_path) not in captured.err
    assert state_db_path.parent.exists() is False


def test_state_cli_retry_quarantine_live_blocked_returns_failure(tmp_path, capsys):
    import sqlite3

    _seed_state_db(tmp_path, _payload(key="retry1", body="retry body"))
    state_db_path = _state_db_path(tmp_path)
    conn = sqlite3.connect(str(state_db_path))
    conn.execute("UPDATE delivery_jobs SET status = 'quarantined'")
    conn.commit()
    conn.close()

    rc = main([
        "retry-quarantine",
        "--state-db",
        str(state_db_path),
        "--reason",
        "cause remediated",
        "--operator",
        "test-op",
        "--approval",
        "test-approval",
        "--redact-paths",
    ])

    report = json.loads(capsys.readouterr().out)
    assert rc == 1
    assert report["execution_status"] == "blocked"
    assert report["mutation_performed"] is False


def test_state_cli_couchdb_factory_receives_process_environment(tmp_path, monkeypatch):
    import agent_knowledge.rag_ingress.couchdb_delivery_backend as couchdb_delivery_backend
    import agent_knowledge.rag_ingress.state_cli as state_cli

    state_db = RAGIngressStateDB(_state_db_path(tmp_path))
    captured = {}
    sentinel_backend = object()

    def build_backend(**kwargs):
        captured.update(kwargs)
        return sentinel_backend

    monkeypatch.setattr(couchdb_delivery_backend, "build_couchdb_delivery_backend", build_backend)
    monkeypatch.setenv("INGRESS_DELIVERY_BACKEND", "couchdb")
    monkeypatch.setenv("COUCHDB_URL", "http://couchdb.invalid")
    monkeypatch.setenv("COUCHDB_USER", "test-user")
    monkeypatch.setenv("COUCHDB_PASSWORD", "test-password")
    monkeypatch.setenv("COUCHDB_DB", "test-db")

    backend = state_cli._build_live_backend(
        SimpleNamespace(couchdb_url="", couchdb_user="", couchdb_password="", couchdb_db=""),
        state_db,
    )

    assert backend is sentinel_backend
    assert captured["state_db"] is state_db
    assert captured["environ"] is os.environ


@pytest.mark.parametrize(
    "missing_name",
    ("COUCHDB_URL", "COUCHDB_USER", "COUCHDB_PASSWORD", "COUCHDB_DB"),
)
def test_state_cli_couchdb_factory_rejects_blank_required_config(
    tmp_path,
    monkeypatch,
    capsys,
    missing_name,
):
    import agent_knowledge.rag_ingress.state_cli as state_cli

    state_db = RAGIngressStateDB(_state_db_path(tmp_path))
    configured = {
        "COUCHDB_URL": "http://couchdb.invalid",
        "COUCHDB_USER": "test-user",
        "COUCHDB_PASSWORD": "test-password",
        "COUCHDB_DB": "test-db",
    }
    monkeypatch.setenv("INGRESS_DELIVERY_BACKEND", "couchdb")
    for name, value in configured.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setenv(missing_name, "   ")

    backend = state_cli._build_live_backend(
        SimpleNamespace(couchdb_url="", couchdb_user="", couchdb_password="", couchdb_db=""),
        state_db,
    )

    error = capsys.readouterr().err
    assert backend is None
    assert missing_name in error
    assert "test-password" not in error
