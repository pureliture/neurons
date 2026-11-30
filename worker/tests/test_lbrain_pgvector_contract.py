"""Contract and opt-in live integration tests for the rationalized PG store.

The live tests intentionally require ``LBRAIN_TEST_PG_DSN``. A reachable
PostgreSQL port is not enough evidence that it is a disposable test database,
so the default worker suite never mutates an ambient database.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from concurrent.futures import ThreadPoolExecutor
import hashlib
import os
from pathlib import Path
import uuid

import pytest

from agent_knowledge.ledger import Ledger
from agent_knowledge.postgres_store.outbox_worker import OutboxWorker
from agent_knowledge.model_connectors import DEFAULT_EMBEDDING_PROFILE_ID
from agent_knowledge.postgres_store.pgvector_store import (
    MemoryCard,
    OutboxJob,
    PgVectorStore,
    SessionChunk,
    make_dummy_vector,
)
from agent_knowledge.session_memory.brain_steward import BrainStewardService


PG_DSN = os.environ.get("LBRAIN_TEST_PG_DSN", "")
live_pg = pytest.mark.skipif(
    not PG_DSN,
    reason="LBRAIN_TEST_PG_DSN 미설정 (전용 live PostgreSQL integration gate)",
)


def _hash(tag: str) -> str:
    return "sha256:" + hashlib.sha256(tag.encode("utf-8")).hexdigest()


def _card(memory_id: str, *, summary: str = "candidate summary") -> MemoryCard:
    now = datetime.now(timezone.utc)
    return MemoryCard(
        memory_id=memory_id,
        project="lbrain-pg-contract",
        card_type="decision",
        title="PG candidate",
        summary=summary,
        typed_payload={"decision": summary},
        content_hash=_hash(memory_id),
        valid_from=now,
        created_at=now,
        updated_at=now,
    )


def test_store_has_no_in_memory_compatibility_path():
    with pytest.raises(ValueError, match="in-memory"):
        PgVectorStore(use_in_memory=True)
    with pytest.raises(ValueError, match="DSN or psycopg connection"):
        PgVectorStore()


def test_store_connection_failure_is_fail_closed(monkeypatch):
    import psycopg

    def fail_connect(*_args, **_kwargs):
        raise psycopg.OperationalError("synthetic connection failure")

    monkeypatch.setattr(psycopg, "connect", fail_connect)
    store = PgVectorStore(dsn="postgresql://invalid.example.invalid/never")
    with pytest.raises(ConnectionError, match="PostgreSQL connection failed"):
        store.get_card("missing")
    assert not hasattr(store, "cards")
    assert not hasattr(store, "outbox")


def test_store_connection_open_retries_transient_operational_error(monkeypatch):
    import psycopg

    from agent_knowledge.postgres_store import pgvector_store

    sentinel = object()
    calls: list[int] = []

    def flaky_connect(*_args, **_kwargs):
        calls.append(1)
        if len(calls) < 3:
            raise psycopg.OperationalError("synthetic transient failure")
        return sentinel

    monkeypatch.setattr(psycopg, "connect", flaky_connect)
    monkeypatch.setattr(pgvector_store.time, "sleep", lambda _seconds: None)
    store = PgVectorStore(dsn="postgresql://invalid.example.invalid/never")
    assert store._open_connection() is sentinel
    assert len(calls) == 3


def test_schema_is_readable_without_claiming_execution():
    schema = PgVectorStore.schema_sql()
    assert "CREATE TABLE IF NOT EXISTS memory_cards" in schema
    assert "CREATE TABLE IF NOT EXISTS embedding_outbox" in schema
    assert "content_hash VARCHAR(71) NOT NULL" in schema
    assert "gemini-embedding-2" in schema
    assert "halfvec(3072)" in schema
    assert "halfvec_cosine_ops" in schema
    assert "token_count INT NOT NULL DEFAULT 0" in schema
    assert "CREATE TABLE IF NOT EXISTS graph_projection_outbox" in schema
    assert "cas_skipped" in schema
    assert "FOR UPDATE SKIP LOCKED" not in schema
    assert "freshness_state VARCHAR(32) NOT NULL DEFAULT 'unchecked'" in schema
    assert "freshness_checked_at TIMESTAMPTZ" in schema
    assert "freshness_next_check_after TIMESTAMPTZ" in schema
    assert "source_hash VARCHAR(71)" in schema
    assert "observed_at TIMESTAMPTZ" in schema
    assert "idx_memory_cards_freshness" in schema
    assert "'retired'" in schema


def test_memory_card_freshness_field_defaults():
    """Verify default values for freshness & temporal fields on MemoryCard."""
    card = _card("card-defaults")
    assert card.freshness_state == "unchecked"
    assert card.freshness_checked_at is None
    assert card.freshness_next_check_after is None
    assert card.source_hash is None
    assert card.observed_at is None
    assert card.currentness == "current"


def test_memory_card_freshness_explicit_fields():
    """Verify explicit values for freshness & temporal fields on MemoryCard."""
    now = datetime.now(timezone.utc)
    card = MemoryCard(
        memory_id="card-explicit",
        project="test-project",
        card_type="decision",
        title="Title",
        summary="Summary",
        freshness_state="verified_current",
        freshness_checked_at=now,
        freshness_next_check_after=now + timedelta(days=7),
        source_hash="sha256:" + "b" * 64,
        observed_at=now - timedelta(days=1),
        currentness="retired",
    )
    assert card.freshness_state == "verified_current"
    assert card.freshness_checked_at == now
    assert card.freshness_next_check_after == now + timedelta(days=7)
    assert card.source_hash == "sha256:" + "b" * 64
    assert card.observed_at == now - timedelta(days=1)
    assert card.currentness == "retired"


def test_memory_card_serialization_roundtrip_mapping_and_tuple():
    """Verify _card_values and _card_from_row preserve all 25 columns without loss."""
    from agent_knowledge.postgres_store.pgvector_store import (
        _CARD_COLUMNS,
        _card_values,
        _card_from_row,
    )

    now = datetime.now(timezone.utc)
    card = MemoryCard(
        memory_id="card-roundtrip",
        project="test-project",
        card_type="decision",
        title="Title",
        summary="Summary",
        typed_payload={"key": "val"},
        lifecycle_state="candidate",
        authorization_status="disabled",
        currentness="retired",
        confidence=0.95,
        valid_from=now,
        valid_to=now + timedelta(days=30),
        embedding_model=DEFAULT_EMBEDDING_PROFILE_ID,
        embedding_revision=1,
        embedding_state="pending",
        embedding=None,
        content_hash=_hash("card-roundtrip"),
        source_ref=[{"source_id": "src_1"}],
        created_at=now,
        updated_at=now,
        freshness_state="check_due",
        freshness_checked_at=now - timedelta(days=2),
        freshness_next_check_after=now - timedelta(hours=1),
        source_hash="sha256:" + "c" * 64,
        observed_at=now - timedelta(days=5),
    )

    # 1. 튜플 직렬화 검증 (25개 컬럼 확인)
    values = _card_values(card)
    columns_list = [c.strip() for c in _CARD_COLUMNS.split(",")]
    assert len(values) == 25
    assert len(columns_list) == 25
    assert values[20] == "check_due"
    assert values[21] == card.freshness_checked_at
    assert values[22] == card.freshness_next_check_after
    assert values[23] == "sha256:" + "c" * 64
    assert values[24] == card.observed_at

    # 2. 튜플로부터 역직렬화 왕복 검증
    restored_from_tuple = _card_from_row(values)
    assert restored_from_tuple.memory_id == card.memory_id
    assert restored_from_tuple.currentness == "retired"
    assert restored_from_tuple.freshness_state == "check_due"
    assert restored_from_tuple.freshness_checked_at == card.freshness_checked_at
    assert restored_from_tuple.freshness_next_check_after == card.freshness_next_check_after
    assert restored_from_tuple.source_hash == card.source_hash
    assert restored_from_tuple.observed_at == card.observed_at

    # 3. 딕셔너리/Mapping으로부터 역직렬화 검증
    row_dict = dict(zip(columns_list, values))
    restored_from_dict = _card_from_row(row_dict)
    assert restored_from_dict.memory_id == card.memory_id
    assert restored_from_dict.freshness_state == "check_due"
    assert restored_from_dict.source_hash == card.source_hash
    assert restored_from_dict.observed_at == card.observed_at


def test_memory_card_backward_compatibility_with_legacy_20_column_row():
    """Legacy rows without freshness columns must cleanly fallback without IndexError."""
    from agent_knowledge.postgres_store.pgvector_store import _card_values, _card_from_row

    card = _card("legacy-card")
    values_20 = _card_values(card)[:20]  # 이전 20개 컬럼 튜플 시뮬레이션

    restored = _card_from_row(values_20)
    assert restored.memory_id == "legacy-card"
    assert restored.freshness_state == "unchecked"
    assert restored.freshness_checked_at is None
    assert restored.freshness_next_check_after is None
    assert restored.source_hash is None
    assert restored.observed_at is None


def test_memory_card_validation_guards():
    """Verify _validate_card checks freshness_state and allows currentness='retired'."""
    card = _card("valid-retired")
    card.currentness = "retired"
    card.freshness_state = "verified_current"
    PgVectorStore._validate_card(card)  # Should not raise

    # Invalid freshness_state rejected
    card.freshness_state = "invalid_state"
    with pytest.raises(ValueError, match="Invalid freshness_state"):
        PgVectorStore._validate_card(card)

    # Invalid currentness rejected
    card.freshness_state = "unchecked"
    card.currentness = "obsolete"
    with pytest.raises(ValueError, match="Invalid currentness"):
        PgVectorStore._validate_card(card)


def test_candidate_upsert_sql_has_authority_collision_guard():
    from agent_knowledge.postgres_store.pgvector_store import _CARD_UPSERT_SQL

    assert "ON CONFLICT (memory_id) DO UPDATE" in _CARD_UPSERT_SQL
    assert "lifecycle_state NOT IN ('accepted', 'human_accepted', 'auto_accepted')" in _CARD_UPSERT_SQL




class _BenchmarkPg:
    def __init__(self, ids: list[str] | None = None, error: Exception | None = None):
        self.ids = ids or []
        self.error = error

    def hybrid_search(self, **_kwargs):
        if self.error is not None:
            raise self.error
        return [{"memory_id": item} for item in self.ids]








class _OutboxProbe:
    def __init__(self):
        self.job = OutboxJob(
            outbox_id=7,
            target_type="memory_card",
            target_id="memory-7",
            content_hash="sha256:probe",
            payload_text="probe",
        )
        self.cas_kwargs = None
        self.renew_kwargs = None

    def claim_outbox_leases(self, **_kwargs):
        return [self.job]

    def cas_update_embedding(self, **kwargs):
        self.cas_kwargs = kwargs
        return True

    def renew_outbox_lease(self, **kwargs):
        self.renew_kwargs = kwargs
        return True

    def mark_outbox_failed(self, **_kwargs):
        raise AssertionError("failure path should not be used")


def test_outbox_worker_fences_cas_and_renews_through_store_contract():
    store = _OutboxProbe()
    worker = OutboxWorker(
        store=store,
        worker_id="worker-probe",
        embedding_fn=lambda _text: [0.1] * 3072,
    )

    assert worker.run_once() == 1
    assert store.cas_kwargs["worker_id"] == "worker-probe"
    assert worker.renew_lease(7) is True
    assert store.renew_kwargs == {
        "outbox_id": 7,
        "worker_id": "worker-probe",
        "lease_seconds": 30,
    }


def test_outbox_worker_requires_explicit_embedding_provider():
    with pytest.raises(ValueError, match="embedding_fn is required"):
        OutboxWorker(store=_OutboxProbe())


def test_embedding_profile_id_is_shared_by_model_connector_contract():
    assert DEFAULT_EMBEDDING_PROFILE_ID == "lbrain-memory-gemini-embedding-2-v1"


def test_outbox_ownerless_mutations_fail_before_database_access():
    store = PgVectorStore(dsn="postgresql://invalid.example.invalid/never")
    with pytest.raises(ValueError, match="requires worker_id"):
        store.mark_outbox_completed(1)
    with pytest.raises(ValueError, match="requires worker_id"):
        store.mark_outbox_failed(1, "synthetic")
    with pytest.raises(ValueError, match="requires worker_id"):
        store.cas_update_embedding(1, "card", "hash", make_dummy_vector(1))


@live_pg
def test_live_candidate_and_outbox_are_read_back_from_same_postgres(tmp_path: Path):
    """M1 acceptance: card and outbox commit together and are SQL-readable."""

    store = PgVectorStore(dsn=PG_DSN)
    store.execute_ddl()
    suffix = uuid.uuid4().hex[:12]
    memory_id = f"m1_{suffix}"
    try:
        card = _card(memory_id)
        store.upsert_card(card)

        stored = store.get_card(memory_id)
        assert stored is not None
        assert stored.content_hash == card.content_hash
        jobs = store.list_outbox_jobs(status="queued")
        job = next(job for job in jobs if job.target_id == memory_id)
        assert job.target_type == "memory_card"
        assert job.content_hash == card.content_hash
        assert job.payload_text == card.summary
        assert job.status == "queued"
    finally:
        with store.transaction() as conn:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM embedding_outbox WHERE target_id = %s", (memory_id,))
                cur.execute("DELETE FROM graph_projection_outbox WHERE source_id = %s", (memory_id,))
                cur.execute("DELETE FROM memory_cards WHERE memory_id = %s", (memory_id,))


@live_pg
def test_live_session_chunk_prefix_lookup_is_project_scoped_and_rejects_ambiguity():
    store = PgVectorStore(dsn=PG_DSN)
    store.execute_ddl()
    prefix = f"seg_{uuid.uuid4().hex}"
    project = "lbrain-prefix-project"
    rows = [
        SessionChunk(
            chunk_id=chunk_id,
            session_id_hash=_hash(f"{prefix}:{suffix}"),
            project=row_project,
            content_markdown=f"prefix lookup body {suffix}",
            content_hash=_hash(f"prefix lookup body {suffix}"),
        )
        for chunk_id, suffix, row_project in (
            (f"{prefix}-a", "a", project),
            (f"{prefix}-b", "b", project),
            (f"{prefix}-foreign", "foreign", "lbrain-prefix-foreign"),
            (f"segx{prefix[4:]}-a", "lookalike", project),
        )
    ]
    try:
        for row in rows:
            store.insert_chunk(row)

        assert store.get_session_chunk_by_id_prefix(
            project=project,
            chunk_id_prefix=f"{prefix}-a",
        ) == rows[0]
        assert store.get_session_chunk_by_id_prefix(
            project=project,
            chunk_id_prefix=prefix,
        ) is None
        assert store.get_session_chunk_by_id_prefix(
            project="lbrain-prefix-foreign",
            chunk_id_prefix=prefix,
        ) == rows[2]
    finally:
        with store.transaction() as conn:
            with conn.cursor() as cur:
                for row in rows:
                    cur.execute(
                        "DELETE FROM embedding_outbox WHERE target_type = %s AND target_id = %s",
                        ("session_chunk", row.chunk_id),
                    )
                    cur.execute(
                        "DELETE FROM session_memory_chunks WHERE chunk_id = %s",
                        (row.chunk_id,),
                    )


@live_pg
def test_live_candidate_and_outbox_roll_back_as_one_transaction(tmp_path: Path):
    store = PgVectorStore(dsn=PG_DSN)
    store.execute_ddl()
    suffix = uuid.uuid4().hex[:12]
    memory_id = f"m1_rollback_{suffix}"
    card = _card(memory_id)
    with pytest.raises(RuntimeError, match="force rollback"):
        with store.transaction() as conn:
            store.upsert_card(card, conn=conn)
            assert store.get_card(memory_id, conn=conn) is not None
            assert any(job.target_id == memory_id for job in store.list_outbox_jobs(conn=conn))
            raise RuntimeError("force rollback")
    assert store.get_card(memory_id) is None
    assert all(job.target_id != memory_id for job in store.list_outbox_jobs())


@live_pg
def test_live_candidate_cannot_overwrite_accepted_card(tmp_path: Path):
    store = PgVectorStore(dsn=PG_DSN)
    store.execute_ddl()
    suffix = uuid.uuid4().hex[:12]
    memory_id = f"m1_accepted_{suffix}"
    accepted = _card(memory_id, summary="accepted authority")
    accepted.lifecycle_state = "human_accepted"
    accepted.authorization_status = "active"
    try:
        store.insert_card(accepted)
        proposal = _card(memory_id, summary="racing proposal")
        with pytest.raises(ValueError, match="accepted"):
            store.upsert_card(proposal)
        stored = store.get_card(memory_id)
        assert stored is not None
        assert stored.lifecycle_state == "human_accepted"
        assert stored.summary == "accepted authority"
        assert all(job.target_id != memory_id for job in store.list_outbox_jobs(status="queued"))
    finally:
        with store.transaction() as conn:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM embedding_outbox WHERE target_id = %s", (memory_id,))
                cur.execute("DELETE FROM graph_projection_outbox WHERE source_id = %s", (memory_id,))
                cur.execute("DELETE FROM memory_cards WHERE memory_id = %s", (memory_id,))


@live_pg
def test_live_brain_steward_candidate_uses_pg_store(tmp_path: Path):
    private = tmp_path / "private"
    private.mkdir(mode=0o700)
    ledger = Ledger(private / "legacy.sqlite")
    store = PgVectorStore(dsn=PG_DSN)
    store.execute_ddl()
    suffix = uuid.uuid4().hex[:12]
    source_hash = _hash("source-" + suffix)
    source_span = {
        "source_ref": {"source_id": "src_m1"},
        "span_ref": {"span_id": "span_m1"},
        "content_hash": source_hash,
        "card_type": "decision",
        "scope": "project",
        "project": "lbrain-pg-contract",
        "provider": "codex",
        "title": "PG candidate",
        "redacted_summary": "candidate persisted in PostgreSQL",
        "typed_payload": {
            "decision": "PostgreSQL",
            "rationale": "transactional candidate path",
            "alternatives": [],
            "consequence": "durable outbox",
            "authority_ref": "m1-test",
        },
        "confidence": 0.9,
        "confidence_basis": "integration test",
    }
    steward = BrainStewardService(ledger, pgvector_store=store, allow_restricted=True)
    result = steward.candidate_create(source_span=source_span, proposer="hermes")
    memory_id = str(result["proposal"]["memory_id"])
    try:
        stored = store.get_steward_card(memory_id)
        assert stored is not None
        assert stored["lifecycle_state"] == "candidate"
        assert stored["authorization_status"] == "disabled"
        assert stored["steward_proposed_by"] == "hermes"
        assert any(item["memory_id"] == memory_id for item in steward.review_queue_list(project="lbrain-pg-contract")["items"])
        assert all(item["memory_id"] != memory_id for item in steward.authority_pack_read(project="lbrain-pg-contract")["items"])
        # Pending proposals have no projection work until a restricted decision commits.
        assert all(job.target_id != memory_id for job in store.list_outbox_jobs())
        approved = steward.candidate_approve(
            candidate_memory_id=memory_id, approved_by="ddalkak", decision_id=f"approve_{suffix}"
        )
        assert approved["accepted_card"]["memory_id"] == memory_id
        assert store.get_steward_card(memory_id)["lifecycle_state"] == "human_accepted"
        decision = store.get_steward_decision(f"approve_{suffix}")
        assert decision is not None
        assert decision["memory_id"] == memory_id
        assert decision["action"] == "approve"
        assert decision["actor"] == "ddalkak"
        assert any(job.target_id == memory_id for job in store.list_outbox_jobs())
        assert any(item["memory_id"] == memory_id for item in steward.authority_pack_read(project="lbrain-pg-contract")["items"])
        assert all(item["memory_id"] != memory_id for item in steward.review_queue_list(project="lbrain-pg-contract")["items"])
        # The old SQLite ledger never receives this card or the review decision.
        assert ledger.get_llm_brain_memory_card(memory_id) is None
        assert ledger.list_llm_brain_feedback_records(limit=10) == []
    finally:
        with store.transaction() as conn:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM steward_card_decisions WHERE decision_id = %s", (f"approve_{suffix}",))
                cur.execute("DELETE FROM embedding_outbox WHERE target_id = %s", (memory_id,))
                cur.execute("DELETE FROM graph_projection_outbox WHERE source_id = %s", (memory_id,))
                cur.execute("DELETE FROM memory_cards WHERE memory_id = %s", (memory_id,))


@live_pg
def test_live_outbox_worker_dual_cas_updates_card_and_session_chunk():
    """M2 acceptance: one real worker embeds both supported target tables."""

    store = PgVectorStore(dsn=PG_DSN)
    store.execute_ddl()
    suffix = uuid.uuid4().hex[:12]
    card_id = f"m2_card_{suffix}"
    chunk_id = f"m2_chunk_{suffix}"
    card = _card(card_id, summary="accepted card receives embedding-only write-back")
    card.lifecycle_state = "human_accepted"
    card.authorization_status = "active"
    chunk = SessionChunk(
        chunk_id=chunk_id,
        session_id_hash=_hash("session-" + suffix),
        project="lbrain-pg-contract",
        provider="codex",
        content_markdown="session chunk receives the same CAS-protected embedding",
        content_hash=_hash("chunk-" + suffix),
        embedding_state="pending",
    )
    try:
        store.upsert_card(card)
        store.insert_chunk(chunk)

        worker = OutboxWorker(
            store=store,
            worker_id="m2-dual-cas-worker",
            embedding_fn=lambda _text: make_dummy_vector(20260905),
        )
        assert worker.run_once() == 2

        stored_card = store.get_card(card_id)
        stored_chunk = store.get_chunk(chunk_id)
        assert stored_card is not None
        assert stored_card.embedding_state == "ready"
        assert stored_card.embedding is not None
        assert stored_card.lifecycle_state == "human_accepted"
        assert stored_card.authorization_status == "active"
        assert stored_card.summary == card.summary
        assert stored_chunk is not None
        assert stored_chunk.embedding_state == "ready"
        assert stored_chunk.embedding is not None
        jobs = store.list_outbox_jobs()
        assert {job.target_id for job in jobs if job.target_id in {card_id, chunk_id}} == {
            card_id,
            chunk_id,
        }
        assert all(
            job.status == "completed"
            for job in jobs
            if job.target_id in {card_id, chunk_id}
        )
    finally:
        with store.transaction() as conn:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM embedding_outbox WHERE target_id IN (%s, %s)", (card_id, chunk_id))
                cur.execute("DELETE FROM graph_projection_outbox WHERE source_id = %s", (card_id,))
                cur.execute("DELETE FROM session_memory_chunks WHERE chunk_id = %s", (chunk_id,))
                cur.execute("DELETE FROM memory_cards WHERE memory_id = %s", (card_id,))


@pytest.mark.parametrize("target_type", ["memory_card", "session_chunk"])
@live_pg
def test_live_dual_cas_stale_hash_is_terminal_noop(target_type: str):
    """M2 acceptance: stale card and chunk jobs never write a vector."""

    store = PgVectorStore(dsn=PG_DSN)
    store.execute_ddl()
    suffix = uuid.uuid4().hex[:12]
    target_id = f"m2_stale_{target_type}_{suffix}"
    old_hash = _hash("old-" + suffix)
    new_hash = _hash("new-" + suffix)
    try:
        if target_type == "memory_card":
            store.insert_card(
                _card(target_id, summary="card content changed before embedding",)
            )
            with store.transaction() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        "UPDATE memory_cards SET content_hash = %s WHERE memory_id = %s",
                        (old_hash, target_id),
                    )
            store.enqueue_outbox(target_type, target_id, old_hash, "old card content")
            with store.transaction() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        "UPDATE memory_cards SET content_hash = %s WHERE memory_id = %s",
                        (new_hash, target_id),
                    )
        else:
            store.insert_chunk(
                SessionChunk(
                    chunk_id=target_id,
                    session_id_hash=_hash("session-" + suffix),
                    project="lbrain-pg-contract",
                    content_markdown="new chunk content",
                    content_hash=old_hash,
                    embedding_state="pending",
                )
            )
            with store.transaction() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        "UPDATE session_memory_chunks SET content_hash = %s WHERE chunk_id = %s",
                        (new_hash, target_id),
                    )

        worker = OutboxWorker(
            store=store,
            worker_id="m2-stale-worker",
            embedding_fn=lambda _text: make_dummy_vector(17),
        )
        assert worker.run_once() == 1
        job = next(job for job in store.list_outbox_jobs() if job.target_id == target_id)
        assert job.status == "cas_skipped"
        assert job.last_error == "CAS skip: content_hash mismatch"
        if target_type == "memory_card":
            stored = store.get_card(target_id)
        else:
            stored = store.get_chunk(target_id)
        assert stored is not None
        assert stored.embedding is None
        assert stored.embedding_state == "pending"
    finally:
        with store.transaction() as conn:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM embedding_outbox WHERE target_id = %s", (target_id,))
                cur.execute("DELETE FROM graph_projection_outbox WHERE source_id = %s", (target_id,))
                cur.execute("DELETE FROM session_memory_chunks WHERE chunk_id = %s", (target_id,))
                cur.execute("DELETE FROM memory_cards WHERE memory_id = %s", (target_id,))


@live_pg
def test_live_outbox_claims_are_non_overlapping_and_expired_owner_is_fenced():
    """M2 acceptance: SKIP LOCKED partitions work and stale owners cannot finish it."""

    store = PgVectorStore(dsn=PG_DSN)
    store.execute_ddl()
    suffix = uuid.uuid4().hex[:12]
    card_ids = [f"m2_lease_{suffix}_{index}" for index in range(2)]
    try:
        for card_id in card_ids:
            store.upsert_card(_card(card_id, summary=f"lease test {card_id}"))

        stores = [PgVectorStore(dsn=PG_DSN), PgVectorStore(dsn=PG_DSN)]
        claim_args = [
            (stores[0], "m2-lease-worker-a"),
            (stores[1], "m2-lease-worker-b"),
        ]
        with ThreadPoolExecutor(max_workers=2) as executor:
            results = list(
                executor.map(
                    lambda args: args[0].claim_outbox_leases(
                        worker_id=args[1], batch_size=1, lease_seconds=30
                    ),
                    claim_args,
                )
            )
        claimed = [jobs[0] for jobs in results]
        assert {job.target_id for job in claimed} == set(card_ids)
        assert {job.worker_id for job in claimed} == {
            "m2-lease-worker-a",
            "m2-lease-worker-b",
        }

        reclaimed_job = claimed[0]
        with store.transaction() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE embedding_outbox SET lease_until = NOW() - INTERVAL '1 second' WHERE outbox_id = %s",
                    (reclaimed_job.outbox_id,),
                )
        assert (
            stores[0].renew_outbox_lease(
                reclaimed_job.outbox_id,
                "m2-lease-worker-a",
                lease_seconds=30,
            )
            is False
        )
        with pytest.raises(ValueError, match="lease owner mismatch"):
            stores[0].mark_outbox_completed(
                reclaimed_job.outbox_id,
                worker_id="m2-lease-worker-a",
            )

        recovery_store = PgVectorStore(dsn=PG_DSN)
        recovered = recovery_store.claim_outbox_leases(
            worker_id="m2-lease-recovery",
            batch_size=1,
            lease_seconds=30,
        )
        assert len(recovered) == 1
        assert recovered[0].outbox_id == reclaimed_job.outbox_id
        with pytest.raises(ValueError, match="lease owner mismatch"):
            stores[0].cas_update_embedding(
                reclaimed_job.target_type,
                reclaimed_job.target_id,
                reclaimed_job.content_hash,
                make_dummy_vector(101),
                outbox_id=reclaimed_job.outbox_id,
                worker_id="m2-lease-worker-a",
            )

        recovery_worker = OutboxWorker(
            store=recovery_store,
            worker_id="m2-lease-recovery",
            embedding_fn=lambda _text: make_dummy_vector(2026),
        )
        assert recovery_worker.process_job(recovered[0]) is True
        assert recovery_store.get_outbox_job(reclaimed_job.outbox_id).status == "completed"
    finally:
        with store.transaction() as conn:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM embedding_outbox WHERE target_id LIKE %s", (f"m2_lease_{suffix}_%",))
                cur.execute("DELETE FROM graph_projection_outbox WHERE source_id LIKE %s", (f"m2_lease_{suffix}_%",))
                cur.execute("DELETE FROM memory_cards WHERE memory_id LIKE %s", (f"m2_lease_{suffix}_%",))


@live_pg
def test_live_duplicate_cas_commits_once_and_old_dead_letter_preserves_new_content():
    store = PgVectorStore(dsn=PG_DSN)
    store.execute_ddl()
    target_id = f"m2_duplicate_{uuid.uuid4().hex[:12]}"
    card = _card(target_id)
    try:
        store.upsert_card(card)
        job = store.claim_outbox_leases("same-owner", batch_size=1)[0]

        def finish(_index):
            try:
                return store.cas_update_embedding(
                    job.outbox_id, target_id, job.content_hash,
                    make_dummy_vector(1), worker_id="same-owner",
                )
            except ValueError:
                return False

        with ThreadPoolExecutor(max_workers=2) as pool:
            assert sorted(pool.map(finish, range(2))) == [False, True]
        assert store.get_card(target_id).embedding_revision == 2
        stale_id = store.enqueue_outbox("memory_card", target_id, _hash("old"), "old")
        store.claim_outbox_leases("failure-owner", batch_size=1)
        store.mark_outbox_failed(stale_id, "synthetic", max_retries=1, worker_id="failure-owner")
        assert store.get_outbox_job(stale_id).status == "dead_letter"
        assert store.get_card(target_id).embedding_state == "ready"
    finally:
        with store.transaction() as conn:
            conn.execute("DELETE FROM embedding_outbox WHERE target_id = %s", (target_id,))
            conn.execute("DELETE FROM graph_projection_outbox WHERE source_id = %s", (target_id,))
            conn.execute("DELETE FROM memory_cards WHERE memory_id = %s", (target_id,))


@live_pg
def test_live_graph_join_and_vector_search_enforce_authority_filters(isolated_pg_store):
    from dataclasses import replace
    from datetime import timedelta

    store = isolated_pg_store
    prefix = f"m3_{uuid.uuid4().hex[:12]}"
    now = datetime.now(timezone.utc)
    base = _card(prefix + "_visible", summary="transaction vector search")
    base.lifecycle_state = "human_accepted"
    base.authorization_status = "active"
    base.embedding = make_dummy_vector(7)
    base.embedding_state = "ready"
    cards = [base,
             replace(base, memory_id=prefix + "_other", project="other-project"),
             replace(base, memory_id=prefix + "_candidate", lifecycle_state="candidate"),
             replace(base, memory_id=prefix + "_disabled", authorization_status="disabled"),
             replace(base, memory_id=prefix + "_stale", currentness="stale"),
             replace(base, memory_id=prefix + "_future", valid_from=now + timedelta(days=1)),
             replace(base, memory_id=prefix + "_past", valid_from=now - timedelta(days=2),
                     valid_to=now - timedelta(days=1))]
    try:
        for card in cards:
            store.insert_card(card)
        ids = [card.memory_id for card in cards]
        joined = store.list_authorized_cards(project=base.project, memory_ids=ids)
        assert [card["memory_id"] for card in joined] == [base.memory_id]
        for text_query in (None, "transaction"):
            results = store.hybrid_search(project=base.project, query_vector=base.embedding,
                                          text_query=text_query)
            assert [row["memory_id"] for row in results] == [base.memory_id]
        assert store.graph_projection_health(base.project)["unprojected"] is True
        with pytest.raises(ValueError, match="as_of"):
            store.hybrid_search(project=base.project, query_vector=base.embedding, as_of="bad-time")
    finally:
        with store.transaction() as conn:
            conn.execute("DELETE FROM graph_projection_outbox WHERE source_id = ANY(%s)", ([c.memory_id for c in cards],))
            conn.execute("DELETE FROM memory_cards WHERE memory_id = ANY(%s)", ([c.memory_id for c in cards],))


@live_pg
def test_live_card_freshness_roundtrip_persistence():
    """M1 live acceptance: card with freshness metadata commits and is retrieved with full fidelity."""
    store = PgVectorStore(dsn=PG_DSN)
    store.execute_ddl()
    suffix = uuid.uuid4().hex[:12]
    memory_id = f"m1_freshness_{suffix}"
    now = datetime.now(timezone.utc)
    card = _card(memory_id)
    card.currentness = "retired"
    card.freshness_state = "verified_current"
    card.freshness_checked_at = now
    card.freshness_next_check_after = now + timedelta(days=7)
    card.source_hash = _hash("src-" + suffix)
    card.observed_at = now - timedelta(days=2)

    try:
        store.upsert_card(card)
        stored = store.get_card(memory_id)
        assert stored is not None
        assert stored.memory_id == memory_id
        assert stored.currentness == "retired"
        assert stored.freshness_state == "verified_current"
        assert stored.freshness_checked_at is not None
        assert stored.freshness_next_check_after is not None
        assert stored.source_hash == card.source_hash
        assert stored.observed_at is not None
    finally:
        with store.transaction() as conn:
            conn.execute("DELETE FROM embedding_outbox WHERE target_id = %s", (memory_id,))
            conn.execute("DELETE FROM graph_projection_outbox WHERE source_id = %s", (memory_id,))
            conn.execute("DELETE FROM memory_cards WHERE memory_id = %s", (memory_id,))
