"""Unit and contract tests for quarantined group fence safety and dead-letter protection."""

from __future__ import annotations

import inspect
from unittest.mock import MagicMock

from agent_knowledge.postgres_store.pgvector_store import OUTBOX_RETRY_LIMIT, PgVectorStore
from agent_knowledge.postgres_store.outbox_worker import LocalEmbeddingOutboxWorker




def test_claim_local_outbox_leases_signature_and_worker_propagation() -> None:
    """Verify claim_local_outbox_leases accepts max_retries and worker propagates it."""
    sig = inspect.signature(PgVectorStore.claim_local_outbox_leases)
    assert "max_retries" in sig.parameters
    assert sig.parameters["max_retries"].default == OUTBOX_RETRY_LIMIT

    mock_store = MagicMock()
    mock_store.claim_local_outbox_leases.return_value = []
    worker = LocalEmbeddingOutboxWorker(
        store=mock_store,
        worker_id="test_worker",
        batch_size=5,
        lease_seconds=15,
        max_retries=10,
        embedding_fn=lambda text: [0.1] * 256,
    )
    worker.run_once()

    mock_store.claim_local_outbox_leases.assert_called_once_with(
        worker_id="test_worker",
        batch_size=5,
        lease_seconds=15,
        profile_id="lbrain-memory-model2vec-256-v1",
        max_retries=10,
    )


def test_enqueue_local_outbox_preserves_failed_state_and_checks_dead_letter_outbox() -> None:
    """Verify _enqueue_local_outbox_on preserves failed state and checks dead_letter outbox."""
    code = inspect.getsource(PgVectorStore._enqueue_local_outbox_on)
    assert "THEN 'failed'" in code
    assert "status IN ('queued', 'processing', 'failed', 'dead_letter')" in code


def test_claim_expired_processing_reclaims_with_failed_derived_state() -> None:
    """Verify expired processing jobs that exhaust retries transition derived state to failed, not dead_letter."""
    code = inspect.getsource(PgVectorStore.claim_local_outbox_leases)
    assert "status = 'dead_letter'" in code
    assert "state = 'failed'" in code
    assert "state = 'dead_letter'" not in code


def test_pg_recall_local_embedding_contract_does_not_require_embedding_model() -> None:
    """Verify pg_recall validates local_emb without requiring embedding_model match."""
    from agent_knowledge.rag_ingress import pg_recall
    recall_source = inspect.getsource(pg_recall)
    assert "local_emb.get(\"embedding_model\")" not in recall_source


def test_transition_supports_historical_superseded_cards() -> None:
    """Verify backfill and cutover inspect queries include superseded cards."""
    from agent_knowledge.local_embedding import transition
    trans_source = inspect.getsource(transition)
    assert "currentness IN ('current', 'superseded')" in trans_source




def test_steward_decision_acquires_local_locks_before_parent_row_lock() -> None:
    """Verify steward_decision acquires local advisory locks before memory_cards FOR UPDATE."""
    source = inspect.getsource(PgVectorStore.steward_decision)
    # Check that _acquire_local_locks_on occurs before FOR UPDATE
    lock_pos = source.find("self._acquire_local_locks_on")
    update_pos = source.find("ORDER BY memory_id FOR UPDATE")
    assert lock_pos != -1, "self._acquire_local_locks_on not found in steward_decision"
    assert update_pos != -1, "ORDER BY memory_id FOR UPDATE not found in steward_decision"
    assert lock_pos < update_pos, "Local advisory lock must be acquired BEFORE memory_cards FOR UPDATE"
    assert "acquire_locks=False" in source, "steward_decision should pass acquire_locks=False to _enqueue_local_outbox_on"


def test_claim_local_outbox_leases_applies_retry_budget_on_reclaim() -> None:
    """Verify expired processing job reclaim increments retry_count and transitions to dead_letter if budget exhausted."""
    source = inspect.getsource(PgVectorStore.claim_local_outbox_leases)
    assert 'job_status == "processing" and (job_retry_count + 1) >= int(max_retries)' in source
    assert "status = 'dead_letter'" in source
    assert "retry_count = CASE" in source
    assert "WHEN status = 'processing' THEN retry_count + 1" in source



def test_pg_session_projector_store_call_contracts() -> None:
    """Verify PgSessionMemoryProjector matches PgVectorStore contracts for local projection."""
    from agent_knowledge.rag_ingress.pg_backfill import PgSessionMemoryProjector

    proj_src = inspect.getsource(PgSessionMemoryProjector._project_local_profile)
    # New chunk path: insert_chunk_with_local_outbox
    assert "insert_chunk_with_local_outbox(" in proj_src
    assert "profile_id=LOCAL_EMBEDDING_PROFILE_ID" in proj_src
    assert "already_locked_identity=True" in proj_src

    # Existing chunk reuse path: _enqueue_local_outbox_on
    assert "_enqueue_local_outbox_on(" in proj_src
    assert "source_content_hash=content_hash" in proj_src
    assert "acquire_locks=False" in proj_src
    assert "lock_already_held=" not in proj_src







def test_pg_session_projector_requires_ready_local_vector_before_receipt() -> None:
    """Verify PgSessionMemoryProjector raises EmbeddingChunksPending when local vector is not ready."""
    from agent_knowledge.rag_ingress.pg_backfill import PgSessionMemoryProjector

    proj_src = inspect.getsource(PgSessionMemoryProjector._project_local_profile)
    assert "local_row.get(\"state\") != \"ready\"" in proj_src
    assert "_raise_local_pending_or_terminal(" in proj_src
    helper_src = inspect.getsource(
        PgSessionMemoryProjector._raise_local_pending_or_terminal
    )
    assert "raise EmbeddingChunksPending(durable_deferred_enqueue=True)" in helper_src
    assert "raise LocalEmbeddingTerminalFailure()" in helper_src


def test_transition_calculates_session_receipts_by_unique_session_and_validates_metadata() -> None:
    """Verify inspect_pg_local_embedding_state uses COUNT(DISTINCT session_id_hash) and valid_local_pg_receipt_metadata."""
    from agent_knowledge.local_embedding import transition

    inspect_src = inspect.getsource(transition.inspect_pg_local_embedding_state)
    assert "COUNT(DISTINCT session_id_hash)" in inspect_src
    assert "valid_local_pg_receipt_metadata(" in inspect_src
    assert "eligible_session_receipts - ready_session_receipts" in inspect_src


def test_backfill_session_receipts_uses_materialized_source_hash_and_legacy_schemes() -> None:
    """Verify backfill_pg_local_embeddings uses materialized source hash and legacy identity schemes."""
    from agent_knowledge.local_embedding import transition

    backfill_src = inspect.getsource(transition.backfill_pg_local_embeddings)
    assert "materialize_session_memory(" in backfill_src
    assert "s_content_hash != s_active_content_hash" in backfill_src
    assert "valid_local_pg_receipt_metadata(" in backfill_src
    assert "projected_source_hash=s_source_hash" in backfill_src
    assert "scheme = \"legacy_exact\"" in backfill_src
    assert "scheme = \"legacy_reuse\"" in backfill_src
    assert "valid_local_representation_receipt_v3(" in backfill_src




def test_pg_backfill_get_local_embedding_row_keyword_args_contract() -> None:
    """Verify PostgresSessionChunkBackfillWriter calls get_local_embedding_row with keyword-only arguments."""
    import inspect
    from agent_knowledge.postgres_store.pgvector_store import PgVectorStore

    # Verify PgVectorStore signature requires keyword-only arguments
    sig = inspect.signature(PgVectorStore.get_local_embedding_row)
    assert "target_type" in sig.parameters
    assert sig.parameters["target_type"].kind == inspect.Parameter.KEYWORD_ONLY
    assert sig.parameters["target_id"].kind == inspect.Parameter.KEYWORD_ONLY

    # Verify the call in pg_backfill.py source code uses target_type and target_id keywords
    with open("lib/agent_knowledge/rag_ingress/pg_backfill.py", "r", encoding="utf-8") as f:
        src = f.read()
    assert 'target_type="session_chunk"' in src
    assert 'target_id=chosen_id' in src



def test_no_private_hermes_paths_in_local_embedding_tests() -> None:
    """Ensure no private user cache paths appear in local embedding test suites."""
    from pathlib import Path
    tests_dir = Path(__file__).resolve().parent
    for py_file in tests_dir.glob("test_local_embedding_*.py"):
        if py_file.name == Path(__file__).name:
            continue
        text = py_file.read_text(encoding="utf-8")
        assert ".hermes" not in text, f"Found private path in {py_file.name}"




