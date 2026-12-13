"""Real PostgreSQL concurrency checks for non-blocking local outbox lease renewal."""

from __future__ import annotations

import os
import time
from datetime import datetime, timedelta, timezone

import psycopg
import pytest

from agent_knowledge.model_connectors import LOCAL_EMBEDDING_PROFILE_ID
from agent_knowledge.postgres_store.pgvector_store import PgVectorStore


@pytest.fixture
def outbox_store():
    """Dedicated disposable DB with only the outbox table; no extension DDL."""
    managed_dsn = str(os.environ.get("LBRAIN_TEST_PG_DSN") or "")
    if not managed_dsn:
        pytest.skip("LBRAIN_TEST_PG_DSN 미설정")
    from psycopg.conninfo import conninfo_to_dict, make_conninfo
    import uuid

    config = conninfo_to_dict(managed_dsn)
    if str(config.get("host") or "") not in {"127.0.0.1", "localhost", "::1"}:
        pytest.fail("real PG tests require explicit local instance")
    db_name = "outboxtest_" + uuid.uuid4().hex
    scoped_dsn = make_conninfo(managed_dsn, dbname=db_name)
    with psycopg.connect(managed_dsn, autocommit=True) as admin:
        admin.execute(f'CREATE DATABASE "{db_name}"')
    try:
        with psycopg.connect(scoped_dsn, autocommit=True) as conn:
            conn.execute("""
                CREATE TABLE local_embedding_outbox (
                    outbox_id BIGSERIAL PRIMARY KEY,
                    target_type VARCHAR(32) NOT NULL,
                    target_id VARCHAR(64) NOT NULL,
                    profile_id VARCHAR(64) NOT NULL,
                    source_content_hash VARCHAR(71) NOT NULL,
                    input_hash VARCHAR(71) NOT NULL,
                    payload_text TEXT NOT NULL,
                    incarnation BIGINT NOT NULL DEFAULT 1,
                    status VARCHAR(32) NOT NULL DEFAULT 'queued',
                    fencing_token BIGINT NOT NULL DEFAULT 0,
                    worker_id VARCHAR(64),
                    claimed_at TIMESTAMPTZ,
                    lease_until TIMESTAMPTZ,
                    retry_count INT NOT NULL DEFAULT 0,
                    next_attempt_at TIMESTAMPTZ,
                    last_error TEXT,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                )
            """)
        yield PgVectorStore(dsn=scoped_dsn)
    finally:
        with psycopg.connect(managed_dsn, autocommit=True) as admin:
            admin.execute(f'DROP DATABASE IF EXISTS "{db_name}" WITH (FORCE)')


ROW = {
    "target_type": "session_chunk",
    "target_id": "nonblocking_lease_row",
    "profile_id": LOCAL_EMBEDDING_PROFILE_ID,
    "source_content_hash": "sha256:" + "a" * 64,
    "input_hash": "sha256:" + "b" * 64,
    "payload_text": "payload",
    "incarnation": 1,
}


def _insert_processing_row(store, worker_id: str, fencing_token: int, lease_until: datetime) -> int:
    with store._scope(write=True) as db:
        with db.cursor() as cur:
            cur.execute(
                """
                INSERT INTO local_embedding_outbox (
                    target_type, target_id, profile_id, source_content_hash,
                    input_hash, payload_text, incarnation, status,
                    worker_id, fencing_token, lease_until
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, 'processing', %s, %s, %s)
                RETURNING outbox_id
                """,
                (
                    ROW["target_type"], ROW["target_id"], ROW["profile_id"],
                    ROW["source_content_hash"], ROW["input_hash"], ROW["payload_text"],
                    ROW["incarnation"], worker_id, fencing_token, lease_until,
                ),
            )
            return int(cur.fetchone()["outbox_id"])


def test_renew_returns_contention_without_waiting(outbox_store):
    lease_until = datetime.now(timezone.utc) + timedelta(hours=1)
    outbox_id = _insert_processing_row(outbox_store, "worker_a", 7, lease_until)

    with psycopg.connect(outbox_store.dsn) as holder:
        holder.execute(
            "SELECT outbox_id FROM local_embedding_outbox WHERE outbox_id = %s FOR UPDATE",
            (outbox_id,),
        )
        started = time.monotonic()
        result = outbox_store.renew_local_outbox_lease(
            outbox_id=outbox_id,
            worker_id="worker_a",
            fencing_token=7,
            lease_seconds=30,
        )
        elapsed = time.monotonic() - started

    assert result is None
    assert elapsed < 2.0

    renewed = outbox_store.renew_local_outbox_lease(
        outbox_id=outbox_id,
        worker_id="worker_a",
        fencing_token=7,
        lease_seconds=30,
    )
    assert renewed is True


def test_stale_fencing_token_is_ownership_loss(outbox_store):
    lease_until = datetime.now(timezone.utc) + timedelta(hours=1)
    outbox_id = _insert_processing_row(outbox_store, "worker_b", 9, lease_until)

    result = outbox_store.renew_local_outbox_lease(
        outbox_id=outbox_id,
        worker_id="worker_a",
        fencing_token=8,
        lease_seconds=30,
    )
    assert result is False


# --- PK-503 B-19 regression tests (offline fake cursor) ---


class _B19FakeCursor:
    def __init__(self, rows):
        self._rows = list(rows)
        self.executed: list[str] = []

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql, _params=None):
        self.executed.append(sql)

    def fetchone(self):
        return self._rows.pop(0)


class _B19FakeDB:
    def __init__(self, cursor):
        self._cursor = cursor

    def cursor(self):
        return self._cursor


def _b19_renew_with_fallback_row(row):
    from contextlib import contextmanager

    store = PgVectorStore.__new__(PgVectorStore)
    cursor = _B19FakeCursor([None, row])

    @contextmanager
    def _fake_scope(*, write=False):
        yield _B19FakeDB(cursor)

    store._scope = _fake_scope
    result = store.renew_local_outbox_lease(
        outbox_id=11,
        worker_id="worker_a",
        fencing_token=7,
        lease_seconds=30,
    )
    return result, cursor.executed


def test_b19_contended_valid_lease_uses_db_clock_not_app_clock():
    # DB boolean True means lease_until > clock_timestamp() on the PG clock,
    # even though the app clock may be ahead (no lease datetime is returned).
    result, executed = _b19_renew_with_fallback_row(("worker_a", 7, True))
    assert "lease_until > clock_timestamp()" in executed[-1]
    assert result is None


def test_b19_contended_expired_lease_is_ownership_loss():
    result, executed = _b19_renew_with_fallback_row(("worker_a", 7, False))
    assert "lease_until > clock_timestamp()" in executed[-1]
    assert result is False
