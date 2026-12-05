"""Read-only Pi checkpoint snapshot bulk loading tests.

The SQL-trace connection is offline: it records the single batched statement and
returns scripted rows without contacting PostgreSQL.
"""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

import pytest

from agent_knowledge.postgres_store.pgvector_store import (
    PiExtractionVersionPair,
    PiSessionCheckpointSnapshot,
    PgVectorStore,
)


PROJECT = "pi-checkpoint-test"
SESSION_A = "sha256:" + "a" * 64
SESSION_B = "sha256:" + "b" * 64
SESSION_C = "sha256:" + "c" * 64
PREFIX = "sha256:" + "d" * 64
LEASE_UNTIL_TEXT = "2026-11-28T12:00:00Z"


class _TraceCursor:
    def __init__(self, connection: "_TraceConnection") -> None:
        self.connection = connection
        self.rows: list[Any] = []
        self.rowcount = 0

    def __enter__(self) -> "_TraceCursor":
        return self

    def __exit__(self, *_args: Any) -> bool:
        return False

    def execute(self, query: str, params: Any = ()) -> None:
        normalized = " ".join(query.split())
        self.connection.calls.append((normalized, tuple(params)))
        if self.connection.fail_on and self.connection.fail_on in normalized:
            raise RuntimeError("injected PostgreSQL failure")
        rows, rowcount = (
            self.connection.responses.pop(0) if self.connection.responses else ([], 0)
        )
        self.rows = list(rows)
        self.rowcount = len(self.rows) if rowcount is None else rowcount

    def fetchone(self) -> Any:
        return self.rows.pop(0) if self.rows else None

    def fetchall(self) -> list[Any]:
        rows, self.rows = self.rows, []
        return rows


class _TraceConnection:
    def __init__(
        self,
        responses: list[tuple[list[Any], int | None]] | None = None,
        *,
        fail_on: str = "",
    ) -> None:
        self.responses = list(responses or [])
        self.fail_on = fail_on
        self.calls: list[tuple[str, tuple[Any, ...]]] = []
        self.events: list[str] = []

    def cursor(self) -> _TraceCursor:
        return _TraceCursor(self)

    def commit(self) -> None:
        self.events.append("commit")

    def rollback(self) -> None:
        self.events.append("rollback")

    def close(self) -> None:
        self.events.append("close")


def _store(connection: _TraceConnection) -> PgVectorStore:
    store = PgVectorStore(dsn="offline-test-only")
    store._open_connection = lambda: connection  # type: ignore[method-assign]
    return store


def _cursor(offset: int = 80) -> dict[str, Any]:
    return {
        "source_ordinal": 4,
        "redacted_utf8_offset": offset,
        "prefix_digest": PREFIX,
    }


def _snapshot_row(
    session: str,
    *,
    lease_present: bool = False,
    lease_live: bool = False,
    owner: str = "worker-1",
    lease_epoch: int = 3,
    lease_until: Any = LEASE_UNTIL_TEXT,
    committed_operations: int = 0,
    committed_unpromoted_operations: int = 0,
    superseded_operations: int = 0,
    version_pairs: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    return {
        "session_id_hash": session,
        "lease_present": lease_present,
        "owner": owner if lease_present else None,
        "lease_epoch": lease_epoch if lease_present else None,
        "lease_until": lease_until if lease_present else None,
        "lease_live": lease_live,
        "committed_cursor": _cursor() if lease_present else None,
        "prefix_digest": PREFIX if lease_present else None,
        "committed_operation_count": committed_operations,
        "committed_unpromoted_operation_count": committed_unpromoted_operations,
        "superseded_operation_count": superseded_operations,
        "committed_version_pairs": list(version_pairs or []),
    }


def test_never_started_session_is_empty_and_read_is_one_rollback_scoped_query():
    connection = _TraceConnection([([_snapshot_row(SESSION_A)], 1)])
    result = _store(connection).load_pi_session_checkpoint_snapshot(PROJECT, [SESSION_A])

    snapshot = result[(PROJECT, SESSION_A)]
    assert isinstance(snapshot, PiSessionCheckpointSnapshot)
    assert snapshot.lease_present is False
    assert snapshot.lease is None
    assert snapshot.lease_live is False
    assert snapshot.committed_operation_count == 0
    assert snapshot.committed_unpromoted_operation_count == 0
    assert snapshot.superseded_operation_count == 0
    assert snapshot.committed_version_pairs == ()

    assert len(connection.calls) == 1
    sql, params = connection.calls[0]
    assert sql.startswith("WITH requested AS")
    assert "LEFT JOIN pi_session_leases" in sql
    assert "INSERT INTO" not in sql
    assert "UPDATE pi_session_leases" not in sql
    assert params == ([SESSION_A], PROJECT, PROJECT)
    assert connection.events == ["rollback", "close"]


def test_live_and_expired_lease_flags_are_database_clock_inputs_with_lease_fields():
    rows = [
        _snapshot_row(
            SESSION_A,
            lease_present=True,
            lease_live=True,
            owner="worker-live",
            lease_epoch=7,
            lease_until=datetime(2026, 11, 28, 12, 0, tzinfo=timezone.utc),
        ),
        _snapshot_row(
            SESSION_B,
            lease_present=True,
            lease_live=False,
            owner="worker-expired",
            lease_epoch=2,
        ),
    ]
    connection = _TraceConnection([(rows, 2)])
    result = _store(connection).load_pi_session_checkpoint_snapshot(
        PROJECT, [SESSION_A, SESSION_B]
    )

    live = result[(PROJECT, SESSION_A)]
    expired = result[(PROJECT, SESSION_B)]
    assert live.lease_present is True and live.lease_live is True
    assert live.lease is not None
    assert live.lease.owner == "worker-live"
    assert live.lease.lease_epoch == 7
    assert live.lease.lease_until == LEASE_UNTIL_TEXT
    assert live.lease.committed_cursor.source_ordinal == 4
    assert live.lease.committed_cursor.redacted_utf8_offset == 80
    assert live.lease.committed_cursor.prefix_digest == PREFIX
    assert expired.lease_present is True and expired.lease_live is False
    assert expired.lease is not None
    assert expired.lease.owner == "worker-expired"
    assert expired.lease.lease_epoch == 2
    assert len(connection.calls) == 1
    assert "l.lease_until > clock_timestamp()" in connection.calls[0][0]


def test_mixed_operation_rollup_and_version_pairs_come_from_durable_output_json():
    pairs = [
        {"extractor_version": "extractor-v1", "prompt_version": "prompt-v1"},
        {"extractor_version": "extractor-v2", "prompt_version": "prompt-v1"},
        {"extractor_version": None, "prompt_version": "prompt-legacy"},
    ]
    row = _snapshot_row(
        SESSION_A,
        lease_present=True,
        lease_live=False,
        committed_operations=4,
        committed_unpromoted_operations=2,
        superseded_operations=3,
        version_pairs=pairs,
    )
    connection = _TraceConnection([([row], 1)])
    result = _store(connection).load_pi_session_checkpoint_snapshot(PROJECT, [SESSION_A])

    snapshot = result[(PROJECT, SESSION_A)]
    assert snapshot.committed_operation_count == 4
    assert snapshot.committed_unpromoted_operation_count == 2
    assert snapshot.superseded_operation_count == 3
    assert snapshot.committed_version_pairs == (
        PiExtractionVersionPair("extractor-v1", "prompt-v1"),
        PiExtractionVersionPair("extractor-v2", "prompt-v1"),
        PiExtractionVersionPair(None, "prompt-legacy"),
    )

    sql = connection.calls[0][0]
    assert "JOIN pi_extraction_outputs x" in sql
    assert "x.output_json->>'extractor_version'" in sql
    assert "x.output_json->>'prompt_version'" in sql
    assert "receipt_json" not in sql
    assert "COUNT(*) FILTER (WHERE state = 'committed')" in sql
    assert "promoted_at IS NULL" in sql
    assert "COUNT(*) FILTER (WHERE state = 'superseded')" in sql


def test_bulk_input_is_deduplicated_and_loaded_in_one_call():
    rows = [_snapshot_row(SESSION_B), _snapshot_row(SESSION_A), _snapshot_row(SESSION_C)]
    connection = _TraceConnection([(rows, 3)])
    result = _store(connection).load_pi_session_checkpoint_snapshot(
        PROJECT, [SESSION_B, SESSION_A, SESSION_B, SESSION_C]
    )

    assert list(result) == [
        (PROJECT, SESSION_B),
        (PROJECT, SESSION_A),
        (PROJECT, SESSION_C),
    ]
    assert len(connection.calls) == 1
    assert connection.calls[0][1][0] == [SESSION_B, SESSION_A, SESSION_C]


def test_empty_input_does_not_touch_postgres():
    connection = _TraceConnection()
    assert _store(connection).load_pi_session_checkpoint_snapshot(PROJECT, []) == {}
    assert connection.calls == []
    assert connection.events == []


def test_public_safe_guard_rejects_private_owner_text():
    row = _snapshot_row(
        SESSION_A,
        lease_present=True,
        owner="worker /private/ops",
    )
    connection = _TraceConnection([([row], 1)])
    with pytest.raises(ValueError, match="private or raw content"):
        _store(connection).load_pi_session_checkpoint_snapshot(PROJECT, [SESSION_A])
    assert connection.events == ["rollback", "close"]


def test_malformed_version_rollup_fails_closed():
    row = _snapshot_row(SESSION_A, version_pairs=[])
    row["committed_version_pairs"] = {"extractor_version": "extractor-v1"}
    connection = _TraceConnection([([row], 1)])
    with pytest.raises(RuntimeError, match="version pairs are malformed"):
        _store(connection).load_pi_session_checkpoint_snapshot(PROJECT, [SESSION_A])


def test_snapshot_query_failure_is_not_reported_as_empty_state():
    connection = _TraceConnection([], fail_on="WITH requested AS")
    with pytest.raises(RuntimeError, match="injected PostgreSQL failure"):
        _store(connection).load_pi_session_checkpoint_snapshot(PROJECT, [SESSION_A])
    assert connection.events == ["rollback", "close"]
