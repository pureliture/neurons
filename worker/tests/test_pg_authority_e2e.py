"""Disposable PostgreSQL authority / projection-lease contract; no graph backend.

Requires LBRAIN_TEST_PG_DSN (fixture-local PG). Graph-backed retrieval assertions
belong to the graph writer implementation and are not simulated here.
"""
from __future__ import annotations

import hashlib
import os
import uuid

import pytest

from agent_knowledge.llm_brain_core.graph import FakeGraphMemoryAdapter
from agent_knowledge.llm_brain_core.graph_first_resolver import GraphFirstResolver
from agent_knowledge.postgres_store.outbox_worker import GraphProjectionWorker
from agent_knowledge.session_memory.brain_steward import BrainStewardService


PG_DSN = os.environ.get("LBRAIN_TEST_PG_DSN", "")
pytestmark = pytest.mark.skipif(
    not PG_DSN,
    reason="disposable PostgreSQL test endpoint required",
)


class _NoCardLedger:
    read_only = False

    def __getattr__(self, name):
        if name.startswith(("get_llm_brain", "list_llm_brain", "upsert_llm_brain", "_transaction")):
            raise AssertionError("SQLite card lane must not be accessed")
        raise AttributeError(name)


def test_approved_card_pg_authority_and_projection_lease_lifecycle(isolated_pg_store):
    store = isolated_pg_store
    project = "pg-neo4j-" + uuid.uuid4().hex[:12]
    content_hash = "sha256:" + hashlib.sha256(project.encode()).hexdigest()
    span = {
        "card_type": "preference", "project": project, "provider": "hermes", "scope": "project",
        "title": "PostgreSQL approved card", "redacted_summary": "Use PostgreSQL for card storage",
        "typed_payload": {"preference": "Use PostgreSQL for card storage", "explicitness": "explicit",
                          "repeated_count": 1, "confirmation_status": "confirmed", "applies_to": "card_storage"},
        "source_ref": {"source_id": "synthetic-source"}, "span_ref": {"span_id": "synthetic-span"},
        "content_hash": content_hash, "confidence": 0.9, "confidence_basis": "synthetic test",
    }
    steward = BrainStewardService(_NoCardLedger(), pgvector_store=store, allow_restricted=True)
    candidate_id = steward.candidate_create(source_span=span)["memory_id"]
    assert steward.review_queue_list(project=project)["count"] == 1
    assert GraphFirstResolver(store=store).resolve(project=project, mode="list")["items"] == []
    assert not [job for job in store.list_graph_projection_jobs() if job.source_id == candidate_id]
    steward.candidate_approve(candidate_memory_id=candidate_id, approved_by="test", decision_id="synthetic-approval")
    assert store.get_card(candidate_id).authorization_status == "active"
    assert store.get_steward_decision("synthetic-approval")["memory_id"] == candidate_id

    # The repo's generic graph fake satisfies the worker dependency; the
    # assertions below cover PG lease/authority, not graph retrieval.
    adapter = FakeGraphMemoryAdapter()
    worker = GraphProjectionWorker(store, graph_adapter=adapter, worker_id=project)

    class SkippedGraph:
        def upsert_episode(self, episode):
            return "skipped_disabled"

    skipped = GraphProjectionWorker(store, graph_adapter=SkippedGraph(), worker_id=project + "-skip")
    assert skipped.run_once() == 1
    pending = [job for job in store.list_graph_projection_jobs() if job.source_id == candidate_id]
    assert len(pending) == 1 and pending[0].status == "failed"
    assert skipped.last_batch_failed == 1
    # Force only this disposable job's backoff deadline to expire; the
    # projection worker must commit before PG can ack the job.
    with store.transaction() as db:
        db.execute("UPDATE graph_projection_outbox SET lease_until = NOW() - INTERVAL '1 second' WHERE source_id = %s", (candidate_id,))
    assert worker.run_once() == 1
    jobs = [job for job in store.list_graph_projection_jobs() if job.source_id == candidate_id]
    assert len(jobs) == 1 and jobs[0].status == "completed"

    # PG project scoping: an unrelated project must not see this card.
    unrelated = GraphFirstResolver(store=store).resolve(
        project="unrelated-project", mode="query", query="card storage"
    )
    assert unrelated["items"] == []
    stale_id = steward.stale_mark(memory_id=candidate_id, reason="synthetic expiry")["memory_id"]
    steward.stale_commit(proposal_memory_id=stale_id, approved_by="test", decision_id="synthetic-stale")
    # PG currentness must exclude the stale card immediately.
    after_stale = GraphFirstResolver(store=store).resolve(
        project=project, mode="query", query="card storage"
    )
    assert after_stale["items"] == []
    assert GraphFirstResolver(store=store).resolve(
        project=project, mode="list"
    )["items"] == []
