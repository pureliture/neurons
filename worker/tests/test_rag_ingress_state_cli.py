from __future__ import annotations

import hashlib
import json
import os
from types import SimpleNamespace

import pytest

from agent_knowledge.ledger import Ledger
from agent_knowledge.rag_ingress.backfill_apply import apply_backfill_to_state_db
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


def _drain_live_binding(tmp_path, payload):
    from agent_knowledge.rag_ingress.delivery_drain import drain_pending_deliveries

    state_db = RAGIngressStateDB(_state_db_path(tmp_path))
    job_id = job_id_for_payload(payload)
    dry = drain_pending_deliveries(
        state_db=state_db,
        dry_run=True,
        job_ids=(job_id,),
    )
    return job_id, dry["candidate_set_digest"]


def _write_drain_approval(path, *, argv, digest, job_count=1):
    path.write_text(
        json.dumps(
            {
                "schema_version": "agent_knowledge_live_approval.v1",
                "operation": "rag_ingress_drain_deliveries",
                "target": {"candidate_set_digest": digest, "job_count": job_count},
                "command": {"argv": ["rag-ingress-state", *argv]},
                "timeout_seconds": 300,
                "redaction_required": True,
                "rollback_or_abort_criteria": ["digest mismatch", "row version mismatch"],
                "operator_approval": {"approved": True, "approved_by": "test-operator"},
            }
        ),
        encoding="utf-8",
    )
    return path


def _drain_live_argv(tmp_path, approval_path, *, digest, job_id):
    return [
        "drain-deliveries",
        "--state-db",
        str(_state_db_path(tmp_path)),
        "--job-id",
        job_id,
        "--candidate-set-digest",
        digest,
        "--approval",
        str(approval_path),
        "--redact-paths",
    ]


def test_state_cli_drain_live_requires_approval_file_before_backend(tmp_path, capsys):
    payload = _payload(key="cli-live-no-approval", body="cli live no approval")
    _seed_state_db(tmp_path, payload)
    job_id, digest = _drain_live_binding(tmp_path, payload)
    approval_path = tmp_path / "approval.json"
    argv = _drain_live_argv(tmp_path, approval_path, digest=digest, job_id=job_id)

    rc = main(argv)

    captured = capsys.readouterr()
    assert rc == 2
    assert captured.out == ""
    assert "approval file not found" in captured.err


def test_state_cli_drain_live_rejects_approval_digest_mismatch(tmp_path, capsys):
    payload = _payload(key="cli-live-digest-mismatch", body="cli live digest mismatch")
    _seed_state_db(tmp_path, payload)
    job_id, digest = _drain_live_binding(tmp_path, payload)
    approval_path = tmp_path / "approval.json"
    argv = _drain_live_argv(tmp_path, approval_path, digest=digest, job_id=job_id)
    _write_drain_approval(
        approval_path,
        argv=argv,
        digest="sha256:" + "0" * 64,
    )

    rc = main(argv)

    captured = capsys.readouterr()
    assert rc == 2
    assert captured.out == ""
    assert "approval candidate_set_digest mismatch" in captured.err


def test_state_cli_drain_live_rejects_approval_argv_mismatch(tmp_path, capsys):
    payload = _payload(key="cli-live-argv-mismatch", body="cli live argv mismatch")
    _seed_state_db(tmp_path, payload)
    job_id, digest = _drain_live_binding(tmp_path, payload)
    approval_path = tmp_path / "approval.json"
    argv = _drain_live_argv(tmp_path, approval_path, digest=digest, job_id=job_id)
    approved_argv = list(argv)
    approved_argv.append("--max-runtime-seconds")
    approved_argv.append("30")
    _write_drain_approval(approval_path, argv=approved_argv, digest=digest)

    rc = main(argv)

    captured = capsys.readouterr()
    assert rc == 2
    assert captured.out == ""
    assert "approval argv mismatch" in captured.err


def test_state_cli_drain_live_passes_candidate_binding_to_drain(tmp_path, capsys, monkeypatch):
    import agent_knowledge.rag_ingress.state_cli as state_cli

    payload = _payload(key="cli-live-bound", body="cli live bound")
    _seed_state_db(tmp_path, payload)
    job_id, digest = _drain_live_binding(tmp_path, payload)
    approval_path = tmp_path / "approval.json"
    argv = _drain_live_argv(tmp_path, approval_path, digest=digest, job_id=job_id)
    _write_drain_approval(approval_path, argv=argv, digest=digest)
    captured_kwargs = {}

    monkeypatch.setattr(state_cli, "_build_live_backend", lambda *args, **kwargs: object())

    def fake_drain(**kwargs):
        captured_kwargs.update(kwargs)
        return {
            "execution_status": "executed",
            "selected_count": 1,
            "mutation_performed": True,
            "network_used": True,
        }

    monkeypatch.setattr(state_cli, "drain_pending_deliveries", fake_drain)
    rc = main(argv)

    report = json.loads(capsys.readouterr().out)
    assert rc == 0
    assert report["execution_status"] == "executed"
    assert captured_kwargs["job_ids"] == (job_id,)
    assert captured_kwargs["expected_candidate_set_digest"] == digest
    assert captured_kwargs["dry_run"] is False
