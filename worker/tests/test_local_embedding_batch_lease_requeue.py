"""Regression contracts for bounded local-outbox claims and lease requeue remediation."""

from __future__ import annotations

import inspect
import json

import pytest

from agent_knowledge.postgres_store import local_embedding_requeue_cli
from agent_knowledge.postgres_store.outbox_worker import (
    LOCAL_OUTBOX_MAX_CLAIM_BATCH_SIZE,
    LocalEmbeddingOutboxWorker,
)
from agent_knowledge.postgres_store.pgvector_store import PgVectorStore


def test_local_embedding_worker_rejects_oversized_single_claim() -> None:
    with pytest.raises(ValueError, match="batch_size"):
        LocalEmbeddingOutboxWorker(
            store=object(),
            embedding_fn=lambda _text: [0.1] * 256,
            batch_size=LOCAL_OUTBOX_MAX_CLAIM_BATCH_SIZE + 1,
        )


def test_pg_backfill_cycle_budget_uses_bounded_repeated_claims() -> None:
    from agent_knowledge.rag_ingress import pg_backfill

    source = inspect.getsource(pg_backfill)
    assert "worker.batch_size = budget" not in source
    assert "_local_claim_batch_size()" in source
    assert "while remaining > 0" in source
    assert "batch_size=min(claim_batch_size, remaining)" in source


def test_requeue_store_contract_is_exact_and_fail_closed() -> None:
    source = inspect.getsource(PgVectorStore.requeue_lease_exhausted_local_dead_letters)
    assert "LEASE_EXPIRED_RETRY_EXHAUSTED_ERROR" in source
    assert "o.status = 'dead_letter'" in source
    assert "skipped_ready_embedding_present" in source
    assert "expected_count_mismatch" in source
    assert "last_error = NULL" in source
    assert "state <> 'ready'" in source


def test_requeue_cli_defaults_to_dry_run(monkeypatch, capsys) -> None:
    calls = []

    def fake_requeue(self, **kwargs):
        calls.append(kwargs)
        return {
            "candidates": 2,
            "eligible": 2,
            "selected": 2,
            "requeued": 0,
            "skipped_parent_missing_or_mismatch": 0,
            "skipped_ready_embedding_present": 0,
            "expected_count_mismatch": False,
            "mutation_performed": False,
        }

    monkeypatch.setattr(PgVectorStore, "requeue_lease_exhausted_local_dead_letters", fake_requeue)
    rc = local_embedding_requeue_cli.main(
        ["--expected-count", "2"],
        environ={"NEURON_LBRAIN_PGVECTOR_DSN": "postgresql://example.invalid/db"},
    )
    assert rc == 0
    assert calls[0]["dry_run"] is True
    out = json.loads(capsys.readouterr().out)
    assert out["status"] == "planned"
    assert out["mutation_performed"] is False
    assert "target_id" not in out


def test_requeue_cli_expected_count_mismatch_fails_closed(monkeypatch, capsys) -> None:
    def fake_requeue(self, **kwargs):
        return {
            "candidates": 2,
            "eligible": 1,
            "selected": 1,
            "requeued": 0,
            "skipped_parent_missing_or_mismatch": 1,
            "skipped_ready_embedding_present": 0,
            "expected_count_mismatch": True,
            "mutation_performed": False,
        }

    monkeypatch.setattr(PgVectorStore, "requeue_lease_exhausted_local_dead_letters", fake_requeue)
    rc = local_embedding_requeue_cli.main(
        ["--apply", "--expected-count", "2"],
        environ={"NEURON_LBRAIN_PGVECTOR_DSN": "postgresql://example.invalid/db"},
    )
    assert rc == 2
    out = json.loads(capsys.readouterr().out)
    assert out["status"] == "expected_count_mismatch"
    assert out["mutation_performed"] is False


def test_requeue_transient_store_contract_is_bounded_and_fail_closed() -> None:
    source = inspect.getsource(PgVectorStore.requeue_transient_local_dead_letters)
    assert "_TRANSIENT_LOCAL_OUTBOX_ERRORS" in source
    assert "o.status = 'dead_letter'" in source
    assert "skipped_ready_embedding_present" in source
    assert "skipped_tombstone_or_active_duplicate" in source
    assert "expected_count_mismatch" in source
    assert "last_error = NULL" in source
    assert "state <> 'ready'" in source


def test_requeue_cli_transient_defaults_to_dry_run(monkeypatch, capsys) -> None:
    calls = []

    def fake_requeue(self, **kwargs):
        calls.append(kwargs)
        return {
            "candidates": 3,
            "eligible": 3,
            "selected": 3,
            "requeued": 0,
            "skipped_parent_missing_or_mismatch": 0,
            "skipped_ready_embedding_present": 0,
            "skipped_tombstone_or_active_duplicate": 0,
            "expected_count_mismatch": False,
            "mutation_performed": False,
        }

    monkeypatch.setattr(PgVectorStore, "requeue_transient_local_dead_letters", fake_requeue)
    rc = local_embedding_requeue_cli.main(
        ["--transient", "--expected-count", "3"],
        environ={"NEURON_LBRAIN_PGVECTOR_DSN": "postgresql://example.invalid/db"},
    )
    assert rc == 0
    assert calls[0]["dry_run"] is True
    out = json.loads(capsys.readouterr().out)
    assert out["status"] == "planned"
    assert out["kind"] == "transient"
    assert out["mutation_performed"] is False


def test_requeue_cli_transient_expected_count_mismatch_fails_closed(monkeypatch, capsys) -> None:
    def fake_requeue(self, **kwargs):
        return {
            "candidates": 3,
            "eligible": 1,
            "selected": 1,
            "requeued": 0,
            "skipped_parent_missing_or_mismatch": 2,
            "skipped_ready_embedding_present": 0,
            "skipped_tombstone_or_active_duplicate": 0,
            "expected_count_mismatch": True,
            "mutation_performed": False,
        }

    monkeypatch.setattr(PgVectorStore, "requeue_transient_local_dead_letters", fake_requeue)
    rc = local_embedding_requeue_cli.main(
        ["--transient", "--apply", "--expected-count", "3"],
        environ={"NEURON_LBRAIN_PGVECTOR_DSN": "postgresql://example.invalid/db"},
    )
    assert rc == 2
    out = json.loads(capsys.readouterr().out)
    assert out["status"] == "expected_count_mismatch"
    assert out["kind"] == "transient"
    assert out["mutation_performed"] is False
