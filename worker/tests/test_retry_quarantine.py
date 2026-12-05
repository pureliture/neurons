"""Retry-quarantine lane: audited re-arm of terminally quarantined delivery jobs."""

from __future__ import annotations

import json
import sqlite3

import pytest

from agent_knowledge.rag_ingress.retry_quarantine import (
    retry_candidate_digest,
    retry_quarantined_deliveries,
    select_retry_candidates,
)
from agent_knowledge.rag_ingress.state_db import RAGIngressStateDB, StateDBError


def _seed_job(db_path, *, job_id: str, status: str = "quarantined", kind: str = "conversation_chunk",
              profile: str = "index-transcript-memory", attempt_count: int = 3,
              with_payload: bool = True) -> None:
    conn = sqlite3.connect(str(db_path))
    try:
        conn.execute(
            "INSERT INTO commands (command_id, command_type, idempotency_key, payload_hash, status, created_at, updated_at)"
            " VALUES (?, 'enqueue', ?, 'sha256:ph', 'completed', '2026-01-01T00:00:00+00:00', '2026-01-01T00:00:00+00:00')",
            (f"cmd-{job_id}", f"ik-{job_id}"),
        )
        conn.execute(
            "INSERT INTO delivery_jobs (job_id, command_id, idempotency_key, payload_hash,"
            " target_profile, document_kind, status, attempt_count, last_error_class, created_at, updated_at)"
            " VALUES (?, ?, ?, 'sha256:ph', ?, ?, ?, ?, 'source_contract_violation',"
            " '2026-01-01T00:00:00+00:00', '2026-01-01T00:00:01+00:00')",
            (job_id, f"cmd-{job_id}", f"ik-{job_id}", profile, kind, status, attempt_count),
        )
        if with_payload:
            conn.execute(
                "INSERT INTO delivery_payloads (idempotency_key, payload_hash, payload_json, recorded_at)"
                " VALUES (?, 'sha256:ph', '{}', '2026-01-01T00:00:00+00:00')",
                (f"ik-{job_id}",),
            )
        conn.commit()
    finally:
        conn.close()


def _job(state_db, job_id):
    rows = state_db.list_delivery_jobs(status="pending", limit=100)
    for row in rows:
        if row["job_id"] == job_id:
            return row
    rows = state_db.list_delivery_jobs(status="quarantined", limit=100)
    for row in rows:
        if row["job_id"] == job_id:
            return row
    return None


def test_retry_transitions_quarantined_job_to_pending_with_audit(tmp_path):
    db = RAGIngressStateDB(str(tmp_path / "state.db"))
    _seed_job(tmp_path / "state.db", job_id="job_a")
    audit = db.retry_quarantined_delivery_job(
        "job_a", expected_updated_at="2026-01-01T00:00:01+00:00", reason="cause remediated", operator="test-op",
    )
    assert audit.startswith("retry-quarantine:job_a:")
    job = _job(db, "job_a")
    assert job["status"] == "pending"
    assert int(job["attempt_count"]) == 0
    assert job["lease_owner"] == ""
    assert job["next_retry_at"] == ""


def test_retry_rejects_wrong_precondition_states(tmp_path):
    db = RAGIngressStateDB(str(tmp_path / "state.db"))
    _seed_job(tmp_path / "state.db", job_id="job_p", status="pending")
    with pytest.raises(StateDBError, match="requires_quarantined"):
        db.retry_quarantined_delivery_job(
            "job_p", expected_updated_at="2026-01-01T00:00:01+00:00", reason="r", operator="o",
        )


def test_retry_rejects_stale_cas_preimage(tmp_path):
    db = RAGIngressStateDB(str(tmp_path / "state.db"))
    _seed_job(tmp_path / "state.db", job_id="job_b")
    with pytest.raises(Exception, match="preimage"):
        db.retry_quarantined_delivery_job(
            "job_b", expected_updated_at="2099-01-01T00:00:00+00:00", reason="r", operator="o",
        )
    assert _job(db, "job_b")["status"] == "quarantined"


def test_retry_rejects_missing_payload(tmp_path):
    db = RAGIngressStateDB(str(tmp_path / "state.db"))
    _seed_job(tmp_path / "state.db", job_id="job_c", with_payload=False)
    with pytest.raises(StateDBError, match="payload_missing"):
        db.retry_quarantined_delivery_job(
            "job_c", expected_updated_at="2026-01-01T00:00:01+00:00", reason="r", operator="o",
        )


def test_retry_requires_reason_and_operator(tmp_path):
    db = RAGIngressStateDB(str(tmp_path / "state.db"))
    _seed_job(tmp_path / "state.db", job_id="job_d")
    with pytest.raises(ValueError):
        db.retry_quarantined_delivery_job(
            "job_d", expected_updated_at="2026-01-01T00:00:01+00:00", reason="", operator="o",
        )


def test_second_retry_episode_gets_distinct_audit(tmp_path):
    db = RAGIngressStateDB(str(tmp_path / "state.db"))
    _seed_job(tmp_path / "state.db", job_id="job_e")
    first = db.retry_quarantined_delivery_job(
        "job_e", expected_updated_at="2026-01-01T00:00:01+00:00", reason="r1", operator="o",
    )
    # re-quarantine manually to simulate a second episode
    conn = sqlite3.connect(str(tmp_path / "state.db"))
    conn.execute("UPDATE delivery_jobs SET status = 'quarantined', updated_at = '2026-01-02T00:00:00+00:00' WHERE job_id = 'job_e'")
    conn.commit()
    conn.close()
    second = db.retry_quarantined_delivery_job(
        "job_e", expected_updated_at="2026-01-02T00:00:00+00:00", reason="r2", operator="o",
    )
    assert first != second


def test_seam_dry_run_reports_digest_without_mutation(tmp_path):
    db = RAGIngressStateDB(str(tmp_path / "state.db"))
    _seed_job(tmp_path / "state.db", job_id="job_f")
    report = retry_quarantined_deliveries(db, reason="r", operator="o", dry_run=True)
    assert report["candidate_count"] == 1
    assert report["candidate_set_digest"].startswith("sha256:")
    assert report["mutation_performed"] is False
    assert _job(db, "job_f")["status"] == "quarantined"


def test_seam_live_requires_matching_digest(tmp_path):
    db = RAGIngressStateDB(str(tmp_path / "state.db"))
    _seed_job(tmp_path / "state.db", job_id="job_g")
    blocked = retry_quarantined_deliveries(db, reason="r", operator="o", dry_run=False)
    assert "candidate_set_digest_required" in blocked["blockers"]
    assert _job(db, "job_g")["status"] == "quarantined"
    dry = retry_quarantined_deliveries(db, reason="r", operator="o", dry_run=True)
    live = retry_quarantined_deliveries(
        db, reason="r", operator="o", dry_run=False,
        expected_candidate_set_digest=dry["candidate_set_digest"],
    )
    assert live["retried_count"] == 1
    assert live["mutation_performed"] is True
    assert _job(db, "job_g")["status"] == "pending"


def test_seam_selection_filters_by_kind_and_profile(tmp_path):
    db = RAGIngressStateDB(str(tmp_path / "state.db"))
    _seed_job(tmp_path / "state.db", job_id="job_h", kind="conversation_chunk")
    _seed_job(tmp_path / "state.db", job_id="job_i", kind="repo_usage_pattern", profile="index-procedural-memory")
    rows = select_retry_candidates(db, document_kind="conversation_chunk", target_profile="index-transcript-memory")
    assert [r["job_id"] for r in rows] == ["job_h"]
