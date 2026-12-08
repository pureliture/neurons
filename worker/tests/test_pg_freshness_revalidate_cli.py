"""Contract and integration tests for pg-freshness-revalidate CLI."""

from __future__ import annotations

import hashlib
import json
import os
import uuid

import psycopg
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict, make_conninfo
import pytest

from agent_knowledge.cli import COMMAND_HANDLERS, COMMAND_METADATA
from agent_knowledge.postgres_store import freshness_revalidate_cli as freshness_cli
from agent_knowledge.postgres_store.freshness_revalidate_cli import (
    _RESOLVABLE_SQL,
    _UNRESOLVED_SQL,
    _UPDATE_SQL,
    classify,
    main,
    revalidate,
)


def _payload(capsys) -> dict:
    return json.loads(capsys.readouterr().out)


def test_command_is_registered():
    assert "pg-freshness-revalidate" in COMMAND_HANDLERS


def test_command_metadata_present():
    assert COMMAND_METADATA.get("pg-freshness-revalidate", {}).get("live_mutation_requires_approval") is True


def test_plan_mode_no_dsn(capsys):
    assert main([], environ={}) == 0
    report = _payload(capsys)
    assert report["status"] == "planned"
    assert report["mutation_performed"] is False
    assert report["network_used"] is False


def test_check_requires_dsn(capsys):
    assert main(["--check"], environ={}) == 2
    report = _payload(capsys)
    assert report["status"] == "configuration_required"


def test_batch_size_flag_is_accepted(capsys):
    assert main(["--batch-size", "2"], environ={}) == 0
    report = _payload(capsys)
    assert report["status"] == "planned"


def test_classify_rules():
    current = "sha256:" + "a" * 64
    assert classify(None, current) == ("verified_current", current)
    assert classify("", current) == ("verified_current", current)
    assert classify(current, current) == ("verified_current", current)
    assert classify("sha256:" + "b" * 64, current) == ("verified_changed", "sha256:" + "b" * 64)


def _hash(char: str) -> str:
    return "sha256:" + char * 64


class _FakeCursor:
    def __init__(self, conn):
        self.conn = conn
        self.rows = []

    def execute(self, query, params=None):
        self.conn.execute_on(self, query, params)
        return self

    def fetchall(self):
        return list(self.rows)

    def fetchone(self):
        return self.rows[0] if self.rows else None


class _FakeConnection:
    def __init__(self, store):
        self.store = store

    def cursor(self):
        return _FakeCursor(self)

    def execute(self, query, params=None):
        cursor = self.cursor()
        cursor.execute(query, params)
        return cursor

    def execute_on(self, cursor, query, params):
        if query == _RESOLVABLE_SQL:
            self.store.select_calls += 1
            if self.store.select_calls == self.store.fail_on_select_batch:
                raise RuntimeError("injected select failure")
            last_memory_id, batch_limit = params
            self.store.select_params.append((last_memory_id, batch_limit))
            selected = []
            for row in self.store.rows:
                if row["memory_id"] <= last_memory_id:
                    continue
                selected.append(dict(row))
                if len(selected) >= batch_limit:
                    break
            cursor.rows = selected
            return
        if query == _UNRESOLVED_SQL:
            cursor.rows = [{"count": self.store.unresolved}]
            return
        if query == _UPDATE_SQL:
            state, _checked_at, _next_check, source_hash, memory_id = params
            self.store.update_calls.append(params)
            self.store.open_update_count += 1
            for row in self.store.rows:
                if row["memory_id"] == memory_id:
                    row["freshness_state"] = state
                    row["source_hash"] = source_hash
                    break
            cursor.rows = []
            return
        raise AssertionError(f"unexpected SQL: {query}")


class _FakeTransaction:
    def __init__(self, store):
        self.store = store

    def __enter__(self):
        self.store.open_update_count = 0
        return self.store.conn

    def __exit__(self, exc_type, exc, tb):
        self.store.update_transaction_sizes.append(self.store.open_update_count)
        self.store.transactions += 1
        return False


class _FakeFreshnessStore:
    def __init__(self, rows, *, unresolved=0, fail_on_select_batch=None):
        self.rows = sorted((dict(row) for row in rows), key=lambda row: row["memory_id"])
        self.unresolved = unresolved
        self.fail_on_select_batch = fail_on_select_batch
        self.conn = _FakeConnection(self)
        self.select_params = []
        self.select_calls = 0
        self.update_calls = []
        self.update_transaction_sizes = []
        self.transactions = 0
        self.open_update_count = 0

    def transaction(self):
        return _FakeTransaction(self)


def _fake_row(memory_id, content_hash, *, baseline=None):
    return {
        "memory_id": memory_id,
        "source_hash": baseline,
        "chunk_id": "chunk-" + memory_id,
        "content_hash": content_hash,
    }


def test_resolvable_sql_is_hash_only_keyset():
    sql_text = " ".join(_RESOLVABLE_SQL.lower().split())
    select_list = sql_text.split(" from ", 1)[0]
    assert "content_markdown" not in sql_text
    assert "freshness_state" not in select_list
    assert "offset" not in sql_text
    assert "c.memory_id > %s" in sql_text
    assert "order by c.memory_id" in sql_text


def test_keyset_batches_cover_every_row_once():
    rows = [
        _fake_row("card-001", _hash("a")),
        _fake_row("card-002", _hash("b")),
        _fake_row("card-003", _hash("c")),
        _fake_row("card-004", _hash("d")),
        _fake_row("card-005", _hash("e")),
    ]
    store = _FakeFreshnessStore(rows)

    result = revalidate(store, interval_days=30, limit=10, batch_size=2)

    assert store.select_params == [("", 2), ("card-002", 2), ("card-004", 2)]
    assert result["batches"] == 3
    assert result["resolvable_cards"] == 5
    assert len(result["entries"]) == 5
    assert [entry[0] for entry in result["entries"]] == [row["memory_id"] for row in rows]
    assert result["written"] == 0


def test_keyset_batches_respect_limit():
    rows = [
        _fake_row("card-001", _hash("a")),
        _fake_row("card-002", _hash("b")),
        _fake_row("card-003", _hash("c")),
        _fake_row("card-004", _hash("d")),
        _fake_row("card-005", _hash("e")),
    ]
    store = _FakeFreshnessStore(rows)

    result = revalidate(store, interval_days=30, limit=3, batch_size=2)

    assert store.select_params == [("", 2), ("card-002", 1)]
    assert result["batches"] == 2
    assert result["resolvable_cards"] == 3
    assert [entry[0] for entry in result["entries"]] == ["card-001", "card-002", "card-003"]


def test_execute_batches_commit_and_skip_invalid_hashes_idempotently():
    valid_hash = _hash("a")
    changed_baseline = _hash("f")
    rows = [
        _fake_row("card-001", valid_hash),
        _fake_row("card-002", valid_hash, baseline=valid_hash),
        _fake_row("card-003", valid_hash, baseline=changed_baseline),
        _fake_row("card-004", "not-a-hash"),
        _fake_row("card-005", None),
    ]
    store = _FakeFreshnessStore(rows)

    result = revalidate(store, interval_days=30, limit=10, batch_size=2, execute=True)

    assert result["resolvable_cards"] == 5
    assert len(result["entries"]) == 3
    assert result["written"] == 3
    assert result["counts"] == {
        "verified_current": 2,
        "verified_changed": 1,
        "invalid_source_hash": 2,
    }
    assert result["invalid_source_hash"] == 2
    committed_update_batches = [count for count in store.update_transaction_sizes if count]
    assert committed_update_batches == [2, 1]

    logical_state = {
        row["memory_id"]: (row.get("freshness_state"), row.get("source_hash"))
        for row in store.rows
    }
    assert logical_state["card-001"] == ("verified_current", valid_hash)
    assert logical_state["card-002"] == ("verified_current", valid_hash)
    assert logical_state["card-003"] == ("verified_changed", changed_baseline)
    assert logical_state["card-004"] == (None, None)
    assert logical_state["card-005"] == (None, None)

    second = revalidate(store, interval_days=30, limit=10, batch_size=2, execute=True)
    second_logical_state = {
        row["memory_id"]: (row.get("freshness_state"), row.get("source_hash"))
        for row in store.rows
    }
    assert second["counts"] == result["counts"]
    assert second["written"] == 3
    assert second_logical_state == logical_state


def test_entries_count_matches_collected_entries_in_default_mode():
    rows = [_fake_row("card-%03d" % index, _hash("a")) for index in range(7)]
    store = _FakeFreshnessStore(rows)

    result = revalidate(store, interval_days=30, limit=10, batch_size=3)

    assert result["entries_count"] == len(result["entries"]) == 7


def test_non_collecting_mode_preserves_classification_and_writes():
    valid_hash = _hash("a")
    changed_baseline = _hash("f")
    rows = [
        _fake_row("card-001", valid_hash),
        _fake_row("card-002", valid_hash, baseline=valid_hash),
        _fake_row("card-003", valid_hash, baseline=changed_baseline),
        _fake_row("card-004", "not-a-hash"),
    ]
    collecting_store = _FakeFreshnessStore([dict(row) for row in rows])
    streaming_store = _FakeFreshnessStore([dict(row) for row in rows])

    collected = revalidate(collecting_store, interval_days=30, limit=10, batch_size=2, execute=True)
    streamed = revalidate(
        streaming_store, interval_days=30, limit=10, batch_size=2, execute=True, collect_entries=False
    )

    assert streamed["entries"] == []
    assert streamed["entries_count"] == len(collected["entries"]) == 3
    for key in ("resolvable_cards", "counts", "written", "batches", "invalid_source_hash", "verified_changed_sample"):
        assert streamed[key] == collected[key], key
    streamed_state = {row["memory_id"]: (row.get("freshness_state"), row.get("source_hash")) for row in streaming_store.rows}
    collected_state = {row["memory_id"]: (row.get("freshness_state"), row.get("source_hash")) for row in collecting_store.rows}
    assert streamed_state == collected_state


def test_cli_report_schema_is_unchanged_with_streaming_entries(monkeypatch, capsys):
    rows = [_fake_row("card-001", _hash("a")), _fake_row("card-002", _hash("b"))]
    store = _FakeFreshnessStore(rows)
    env = {"NEURON_LBRAIN_PGVECTOR_DSN": "postgresql://tester@example.invalid/neurons_test"}
    monkeypatch.setattr(freshness_cli, "PgVectorStore", lambda dsn: store)

    assert main(["--check", "--batch-size", "1"], environ=env) == 0
    report = _payload(capsys)

    assert report["status"] == "checked"
    assert report["entries"] == 2
    assert "entries_count" not in report
    assert report["resolvable_cards"] == 2


def test_streaming_memory_stays_batch_bounded_across_large_corpus():
    import tracemalloc

    row_count = 20000
    rows = [_fake_row("card-%05d" % index, _hash("a")) for index in range(row_count)]

    collecting_store = _FakeFreshnessStore([dict(row) for row in rows])
    tracemalloc.start()
    revalidate(collecting_store, interval_days=30, limit=row_count, batch_size=250)
    _, collecting_peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()

    streaming_store = _FakeFreshnessStore([dict(row) for row in rows])
    tracemalloc.start()
    revalidate(streaming_store, interval_days=30, limit=row_count, batch_size=250, collect_entries=False)
    _, streaming_peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()

    assert collecting_peak > 1_000_000
    assert streaming_peak < collecting_peak // 4


def _cli_failure_rows():
    return [
        _fake_row("card-001", _hash("a")),
        _fake_row("card-002", _hash("b")),
        _fake_row("card-003", _hash("c")),
        _fake_row("card-004", _hash("d")),
    ]


def _cli_failure_env(monkeypatch, store):
    monkeypatch.setattr(freshness_cli, "PgVectorStore", lambda dsn: store)
    return {"NEURON_LBRAIN_PGVECTOR_DSN": "postgresql://tester@example.invalid/neurons_test"}


def test_cli_execute_reports_partially_committed_batches(monkeypatch, capsys):
    store = _FakeFreshnessStore(_cli_failure_rows(), fail_on_select_batch=2)
    env = _cli_failure_env(monkeypatch, store)

    assert main(["--execute", "--batch-size", "2"], environ=env) == 1
    report = _payload(capsys)

    assert report["status"] == "failed"
    assert report["error_type"] == "RuntimeError"
    assert report["mutation_performed"] is True
    assert report["partial_failure"] is True
    assert report["written"] == 2
    assert report["batches"] == 1
    assert report["resolvable_cards"] == 2
    assert report["counts"] == {"verified_current": 2}


def test_cli_execute_first_batch_failure_reports_no_mutation(monkeypatch, capsys):
    store = _FakeFreshnessStore(_cli_failure_rows(), fail_on_select_batch=1)
    env = _cli_failure_env(monkeypatch, store)

    assert main(["--execute", "--batch-size", "2"], environ=env) == 1
    report = _payload(capsys)

    assert report["status"] == "failed"
    assert report["error_type"] == "RuntimeError"
    assert report["mutation_performed"] is False
    assert report["partial_failure"] is False
    assert report["written"] == 0
    assert report["batches"] == 0
    assert report["resolvable_cards"] == 0
    assert report["counts"] == {}


PG_DSN = os.environ.get("LBRAIN_TEST_PG_DSN", "")


@pytest.fixture
def freshness_pg():
    if not PG_DSN:
        pytest.skip("LBRAIN_TEST_PG_DSN 미설정 (전용 live PostgreSQL integration gate)")
    from agent_knowledge.postgres_store.pgvector_store import PgVectorStore

    store = PgVectorStore(dsn=PG_DSN)
    store.execute_ddl()
    yield PG_DSN
    # cleanup handled by tests using unique ids? Best-effort cleanup of test rows.
    with store.transaction() as conn:
        conn.execute("DELETE FROM memory_cards WHERE memory_id LIKE 'card-%'")
        conn.execute("DELETE FROM session_memory_chunks WHERE chunk_id LIKE 'chunk-%'")


def _insert_chunk(conn, chunk_id, content):
    h = "sha256:" + hashlib.sha256(content.encode("utf-8")).hexdigest()
    conn.execute(
        "INSERT INTO session_memory_chunks (chunk_id, session_id_hash, project, content_markdown, content_hash) VALUES (%s,%s,%s,%s,%s)",
        (chunk_id, "sess", "neurons", content, h),
    )
    return h


def _insert_card(conn, memory_id, source_id, source_hash=None):
    conn.execute(
        """INSERT INTO memory_cards
           (memory_id, project, card_type, title, summary, content_hash, source_ref,
            authorization_status, currentness, lifecycle_state)
           VALUES (%s,%s,%s,%s,%s,%s,%s::jsonb,%s,%s,%s)""",
        (
            memory_id,
            "neurons",
            "decision",
            "t",
            "s",
            "sha256:" + "0" * 64,
            __import__("json").dumps([{"source_id": source_id}]),
            "active",
            "current",
            "accepted",
        ),
    )
    if source_hash is not None:
        conn.execute(
            "UPDATE memory_cards SET source_hash=%s WHERE memory_id=%s",
            (source_hash, memory_id),
        )


@pytest.mark.skipif(not PG_DSN, reason="LBRAIN_TEST_PG_DSN 미설정")
def test_integration_plan_check_execute(freshness_pg, capsys):
    dsn = freshness_pg
    env = {"NEURON_LBRAIN_PGVECTOR_DSN": dsn}
    content = "chunk body"
    chunk_hash = None
    with psycopg.connect(dsn) as conn:
        chunk_hash = _insert_chunk(conn, "chunk-1", content)
        _insert_chunk(conn, "chunk-invalid", content)
        conn.execute("UPDATE session_memory_chunks SET content_hash='not-a-hash' WHERE chunk_id='chunk-invalid'")
        _insert_card(conn, "card-resolvable", "chunk-1", None)
        _insert_card(conn, "card-changed", "chunk-1", "sha256:" + "f" * 64)
        _insert_card(conn, "card-invalid", "chunk-invalid", None)
        _insert_card(conn, "card-unresolved", "no-chunk", None)
        conn.commit()

    # plan mode (no DB)
    assert main([], environ=env) == 0
    capsys.readouterr()  # plan output is not the report under test
    # check mode
    assert main(["--check"], environ=env) == 0
    report = _payload(capsys)
    assert report["resolvable_cards"] == 3
    assert report["entries"] == 2
    assert report["invalid_source_hash"] == 1
    assert report["unresolved_active_cards"] == 1
    assert report["counts"].get("verified_current", 0) >= 1
    assert report["counts"].get("verified_changed", 0) >= 1
    assert report["counts"].get("invalid_source_hash", 0) == 1

    # execute
    assert main(["--execute"], environ=env) == 0
    report2 = _payload(capsys)
    assert report2["mutation_performed"] is True
    assert report2["written"] == 2

    with psycopg.connect(dsn) as conn:
        row = conn.execute(
            "SELECT freshness_state, source_hash FROM memory_cards WHERE memory_id='card-resolvable'"
        ).fetchone()
        assert row[0] == "verified_current"
        assert row[1] == chunk_hash
        row2 = conn.execute(
            "SELECT freshness_state, source_hash FROM memory_cards WHERE memory_id='card-changed'"
        ).fetchone()
        assert row2[0] == "verified_changed"
        assert row2[1] == "sha256:" + "f" * 64
        row3 = conn.execute(
            "SELECT freshness_state, freshness_checked_at FROM memory_cards WHERE memory_id='card-unresolved'"
        ).fetchone()
        assert row3[0] == "unchecked"
        assert row3[1] is None
        row4 = conn.execute(
            "SELECT freshness_state, freshness_checked_at FROM memory_cards WHERE memory_id='card-invalid'"
        ).fetchone()
        assert row4[0] == "unchecked"
        assert row4[1] is None


@pytest.mark.skipif(not PG_DSN, reason="LBRAIN_TEST_PG_DSN 미설정")
def test_integration_verified_changed_sample(freshness_pg, capsys):
    dsn = freshness_pg
    env = {"NEURON_LBRAIN_PGVECTOR_DSN": dsn}
    with psycopg.connect(dsn) as conn:
        _insert_chunk(conn, "chunk-2", "body2")
        _insert_card(conn, "card-vc", "chunk-2", "sha256:" + "9" * 64)
        conn.commit()
    assert main(["--check", "--interval-days", "7"], environ=env) == 0
    report = _payload(capsys)
    assert "card-vc" in [x.get("memory_id") for x in report["verified_changed_sample"]]
