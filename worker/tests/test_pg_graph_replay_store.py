"""Disposable PostgreSQL contracts for selective graph replay scan/apply primitives."""

from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json
import os
import uuid

import pytest

from agent_knowledge.postgres_store.pgvector_store import MemoryCard, PgVectorStore

PG_DSN = os.environ.get("LBRAIN_TEST_PG_DSN", "")
pytestmark = pytest.mark.skipif(not PG_DSN, reason="전용 PostgreSQL integration DSN 필요")


def _hash(tag: str) -> str:
    return "sha256:" + hashlib.sha256(tag.encode("utf-8")).hexdigest()


def _card(memory_id: str, project: str, *, authorization_status: str = "active") -> MemoryCard:
    now = datetime.now(timezone.utc)
    return MemoryCard(
        memory_id=memory_id,
        project=project,
        card_type="decision",
        title="graph replay integration",
        summary="graph replay integration summary",
        typed_payload={"decision": "replay"},
        lifecycle_state="human_accepted",
        authorization_status=authorization_status,
        content_hash=_hash(memory_id),
        valid_from=now,
        created_at=now,
        updated_at=now,
    )


def _cleanup(store: PgVectorStore, memory_ids: list[str]) -> None:
    with store.transaction() as conn:
        conn.execute("DELETE FROM embedding_outbox WHERE target_id = ANY(%s)", (memory_ids,))
        conn.execute("DELETE FROM graph_projection_outbox WHERE source_id = ANY(%s)", (memory_ids,))
        conn.execute("DELETE FROM memory_cards WHERE memory_id = ANY(%s)", (memory_ids,))


def test_scan_and_apply_requeue_completed_and_enqueue_missing_rows():
    store = PgVectorStore(dsn=PG_DSN)
    store.execute_ddl()
    suffix = uuid.uuid4().hex[:10]
    project = f"graph-replay-{suffix}"
    no_outbox = f"missing-{suffix}"
    completed = f"completed-{suffix}"
    queued = f"queued-{suffix}"
    disabled = f"disabled-{suffix}"
    memory_ids = [no_outbox, completed, queued, disabled]
    try:
        for memory_id, status in [
            (no_outbox, "active"),
            (completed, "active"),
            (queued, "active"),
            (disabled, "disabled"),
        ]:
            store.upsert_card(_card(memory_id, project, authorization_status=status))
        with store.transaction() as conn:
            conn.execute(
                "DELETE FROM graph_projection_outbox WHERE source_id = %s",
                (no_outbox,),
            )
            conn.execute(
                """
                UPDATE graph_projection_outbox
                   SET status = 'completed', retry_count = 2,
                       lease_until = clock_timestamp(), worker_id = 'legacy-worker',
                       claimed_at = clock_timestamp(), last_error = 'legacy error'
                 WHERE source_id = %s
                """,
                (completed,),
            )

        rows = store.list_active_memory_card_graph_projection_states(memory_ids=memory_ids)
        by_id = {row["memory_id"]: row for row in rows}
        assert disabled not in by_id
        assert by_id[no_outbox]["outbox_projection_id"] is None
        assert by_id[completed]["outbox_status"] == "completed"
        assert by_id[completed]["has_active_outbox"] is False
        assert by_id[queued]["has_active_outbox"] is True

        targets = []
        for row in (by_id[no_outbox], by_id[completed]):
            target = dict(row)
            target["replay_classification"] = (
                "no_outbox" if row["memory_id"] == no_outbox else "completed_missing_node"
            )
            targets.append(target)
        counts = store.apply_graph_replay_missing_targets(targets)
        assert counts == {"enqueued_count": 1, "requeued_count": 1}

        with store.transaction() as conn:
            rows_after = conn.execute(
                """
                SELECT source_id, source_revision, content_hash, status, retry_count,
                       lease_until, worker_id, claimed_at, last_error, episode_payload
                  FROM graph_projection_outbox
                 WHERE source_id = ANY(%s)
                 ORDER BY source_id
                """,
                ([no_outbox, completed],),
            ).fetchall()
        assert len(rows_after) == 2
        by_source = {row["source_id"]: row for row in rows_after}
        for memory_id in (no_outbox, completed):
            row = by_source[memory_id]
            assert row["source_revision"] == _hash(memory_id)
            assert row["content_hash"] == _hash(memory_id)
            assert row["status"] == "queued"
            assert row["retry_count"] == 0
            assert row["lease_until"] is None
            assert row["worker_id"] is None
            assert row["claimed_at"] is None
            assert row["last_error"] is None
            payload = row["episode_payload"]
            if isinstance(payload, str):
                payload = json.loads(payload)
            assert payload["memory_id"] == memory_id
            assert payload["content_hash"] == _hash(memory_id)

        rows_second_scan = store.list_active_memory_card_graph_projection_states(memory_ids=memory_ids)
        by_second = {row["memory_id"]: row for row in rows_second_scan}
        assert by_second[no_outbox]["has_active_outbox"] is True
        assert by_second[completed]["has_active_outbox"] is True
    finally:
        _cleanup(store, memory_ids)


def test_apply_rolls_back_all_targets_when_parent_hash_changed():
    store = PgVectorStore(dsn=PG_DSN)
    store.execute_ddl()
    suffix = uuid.uuid4().hex[:10]
    project = f"graph-replay-rollback-{suffix}"
    memory_id = f"rollback-{suffix}"
    try:
        store.upsert_card(_card(memory_id, project))
        with store.transaction() as conn:
            conn.execute("DELETE FROM graph_projection_outbox WHERE source_id = %s", (memory_id,))
        row = store.list_active_memory_card_graph_projection_states(memory_ids=[memory_id])[0]
        target = dict(row)
        target["replay_classification"] = "no_outbox"
        target["content_hash"] = _hash("wrong")

        with pytest.raises(RuntimeError, match="content hash changed"):
            store.apply_graph_replay_missing_targets([target])
        with store.transaction() as conn:
            remaining = conn.execute(
                "SELECT COUNT(*) AS count FROM graph_projection_outbox WHERE source_id = %s",
                (memory_id,),
            ).fetchone()
        assert remaining["count"] == 0
    finally:
        _cleanup(store, [memory_id])
