"""server-side raw health snapshot producer의 synthetic 계약 테스트."""

from __future__ import annotations

import importlib.util
import json
import os
import stat
import time
from collections import deque
from datetime import datetime, timezone
from pathlib import Path

import pytest

import agent_knowledge.raw_health_snapshot as raw_health_snapshot
from agent_knowledge.raw_archive import (
    ArchiveStore,
    IntentKey,
    RawArchiveError,
    StoredObject,
    ingest_raw_archive_file,
    object_key,
    sha256_hex,
)
from agent_knowledge.raw_health_snapshot import (
    SERVER_METRIC_NAMES,
    WINDOW_SECONDS,
    PendingObjectCandidate,
    PgInputs,
    WindowAggregate,
    aggregate_metric,
    build_server_metrics,
    collect_server_observation,
    failed_observation,
    main,
    query_pending_object_candidates,
    query_window_aggregate,
    sparse_observation,
    write_observation_atomic,
)

NOW = 1_900_000_000
WORKER = Path(__file__).resolve().parents[1]
RAW_HEALTH_IMPL = WORKER / "deploy" / "pipeline-freshness" / "raw_health.py"


def _load_raw_health():
    spec = importlib.util.spec_from_file_location("pipeline_raw_health_for_snapshot_test", RAW_HEALTH_IMPL)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class ScriptedCursor:
    def __init__(self, results: list[object]) -> None:
        self.results = deque(results)
        self.executed: list[tuple[str, tuple | None]] = []
        self._current = None

    def execute(self, sql_text: str, params: tuple | None = None) -> None:
        self.executed.append((sql_text, params))
        self._current = self.results.popleft()

    def fetchone(self):
        return self._current

    def fetchall(self):
        return self._current


class FakeObjects:
    def __init__(self, stats: dict[str, StoredObject | None] | None = None, error: Exception | None = None) -> None:
        self.stats = stats or {}
        self.error = error
        self.calls: list[str] = []

    def stat_object(self, key: str, *, timeout_seconds: float | None = None):
        self.calls.append(key)
        if self.error is not None:
            raise self.error
        return self.stats.get(key)


class ScriptedPgCursor:
    def __init__(self, results: list[object]) -> None:
        self.results = deque(results)
        self.queries: list[str] = []
        self._current = None

    def __enter__(self):
        return self

    def __exit__(self, *_exc):
        return False

    def execute(self, sql_text, params=None) -> None:
        self.queries.append(str(sql_text))
        if "SELECT" not in str(sql_text):
            self._current = None
            return
        self._current = self.results.popleft()

    def fetchone(self):
        return self._current

    def fetchall(self):
        return self._current


class ScriptedPgTransaction:
    def __enter__(self):
        return self

    def __exit__(self, *_exc):
        return False


class ScriptedPgConnection:
    def __init__(self, results: list[object]) -> None:
        self.cursor_instance = ScriptedPgCursor(results)

    def __enter__(self):
        return self

    def __exit__(self, *_exc):
        return False

    def transaction(self):
        return ScriptedPgTransaction()

    def cursor(self):
        return self.cursor_instance


def _inputs(
    *,
    ingress: WindowAggregate | None = None,
    object_store: WindowAggregate | None = None,
    raw_ledger: WindowAggregate | None = None,
    raw_ack: WindowAggregate | None = None,
    pending: tuple[PendingObjectCandidate, ...] = (),
    pending_failed: bool = False,
) -> PgInputs:
    return PgInputs(
        ingress=ingress or WindowAggregate(0),
        object_store=object_store or WindowAggregate(0),
        raw_ledger=raw_ledger or WindowAggregate(0),
        raw_ack=raw_ack or WindowAggregate(0),
        pending_object_candidates=pending,
        pending_object_candidates_failed=pending_failed,
    )


def test_query_window_aggregate_uses_strict_integer_window_bounds() -> None:
    cur = ScriptedCursor([(2, NOW - 100, NOW - 10)])
    aggregate = query_window_aggregate(
        cur,
        table="raw_archive_intent",
        column="created_at",
        envelope_at=NOW,
    )
    assert aggregate == WindowAggregate(count=2, oldest_at=NOW - 100, last_at=NOW - 10)
    sql_text, params = cur.executed[0]
    assert "FROM raw_archive_intent" in sql_text
    assert "created_at >= to_timestamp(%s)" in sql_text
    assert params == (NOW - WINDOW_SECONDS + 1, NOW + 1)


def test_query_window_aggregate_zero_reads_previous_window_floor() -> None:
    previous = NOW - WINDOW_SECONDS - 30
    cur = ScriptedCursor([(0, None, None), (previous,)])
    aggregate = query_window_aggregate(
        cur,
        table="source_snapshot",
        column="recorded_at",
        envelope_at=NOW,
    )
    assert aggregate == WindowAggregate(count=0, previous_last_at=previous)
    assert len(cur.executed) == 2
    assert cur.executed[1][1] == (NOW - WINDOW_SECONDS + 1,)


def test_query_window_aggregate_rejects_unapproved_source() -> None:
    cur = ScriptedCursor([])
    with pytest.raises(ValueError, match="unapproved"):
        query_window_aggregate(
            cur,
            table="session_memory_chunks",
            column="created_at",
            envelope_at=NOW,
        )


def test_query_pending_object_candidates_is_bounded_and_deduplicated() -> None:
    digest_a = "1" * 64
    digest_b = "2" * 64
    cur = ScriptedCursor(
        [
            (3,),
            [(digest_a, False), (digest_a, True), (digest_b, False)],
        ]
    )
    candidates = query_pending_object_candidates(cur, envelope_at=NOW, max_candidates=3)
    assert candidates == (
        PendingObjectCandidate(digest_a, True),
        PendingObjectCandidate(digest_b, False),
    )
    assert len(cur.executed) == 2
    assert cur.executed[0][1] == (NOW - WINDOW_SECONDS + 1, NOW + 1)
    assert cur.executed[1][1] == (NOW - WINDOW_SECONDS + 1, NOW + 1, 4)


def test_query_pending_object_candidates_over_bound_fails_closed() -> None:
    cur = ScriptedCursor([(501,)])
    with pytest.raises(Exception, match="bound_exceeded"):
        query_pending_object_candidates(cur, envelope_at=NOW)
    assert len(cur.executed) == 1


def test_query_pending_object_candidates_statement_snapshot_race_fails_closed() -> None:
    cur = ScriptedCursor(
        [
            (2,),
            [("a" * 64, False), ("b" * 64, False), ("c" * 64, False)],
        ]
    )
    with pytest.raises(Exception, match="bound_exceeded"):
        query_pending_object_candidates(cur, envelope_at=NOW, max_candidates=2)


def test_aggregate_metric_zero_and_nonzero_shapes() -> None:
    empty = aggregate_metric(
        WindowAggregate(0, previous_last_at=NOW - WINDOW_SECONDS - 1),
        observed_at=NOW,
    )
    assert empty == {
        "status": "ok",
        "observed_at": NOW,
        "count": 0,
        "oldest_at": None,
        "last_at": NOW - WINDOW_SECONDS - 1,
    }
    nonzero = aggregate_metric(
        WindowAggregate(2, oldest_at=NOW - 30, last_at=NOW - 10),
        observed_at=NOW,
    )
    assert nonzero["count"] == 2
    assert nonzero["oldest_at"] == NOW - 30
    assert nonzero["last_at"] == NOW - 10

    with pytest.raises(ValueError, match="zero aggregate"):
        aggregate_metric(WindowAggregate(0, oldest_at=NOW - 5), observed_at=NOW)
    with pytest.raises(ValueError, match="requires"):
        aggregate_metric(WindowAggregate(1), observed_at=NOW)


def test_build_server_metrics_uses_independent_ledger_and_ack_aggregates() -> None:
    inputs = _inputs(
        ingress=WindowAggregate(2, oldest_at=NOW - 100, last_at=NOW - 80),
        object_store=WindowAggregate(1, oldest_at=NOW - 90, last_at=NOW - 90),
        raw_ledger=WindowAggregate(2, oldest_at=NOW - 75, last_at=NOW - 70),
        raw_ack=WindowAggregate(1, oldest_at=NOW - 70, last_at=NOW - 70),
    )
    objects = FakeObjects()
    metrics = build_server_metrics(inputs, objects=objects, envelope_at=NOW)

    assert metrics["ingress"]["count"] == 2
    assert metrics["object_store"]["count"] == 1
    assert metrics["raw_ledger"]["count"] == 2
    assert metrics["raw_ack"]["count"] == 1
    assert metrics["raw_ack"] != metrics["raw_ledger"]
    assert objects.calls == []


def test_build_server_metrics_adds_bounded_pending_object_evidence() -> None:
    digest = "a" * 64
    object_time = datetime.fromtimestamp(NOW - 40, tz=timezone.utc)
    inputs = _inputs(
        object_store=WindowAggregate(1, oldest_at=NOW - 90, last_at=NOW - 80),
        pending=(PendingObjectCandidate(digest, False),),
    )
    objects = FakeObjects({object_key(digest): StoredObject(object_key(digest), 12, object_time)})
    metrics = build_server_metrics(inputs, objects=objects, envelope_at=NOW)

    assert metrics["object_store"]["count"] == 2
    assert metrics["object_store"]["oldest_at"] == NOW - 90
    assert metrics["object_store"]["last_at"] == NOW - 40
    assert objects.calls == [object_key(digest)]


def test_build_server_metrics_skips_object_already_recorded_in_pg() -> None:
    digest = "b" * 64
    inputs = _inputs(pending=(PendingObjectCandidate(digest, True),))
    objects = FakeObjects()
    metrics = build_server_metrics(inputs, objects=objects, envelope_at=NOW)

    assert metrics["object_store"]["count"] == 0
    assert objects.calls == []


def test_build_server_metrics_object_permission_failure_is_localized() -> None:
    digest = "c" * 64
    inputs = _inputs(
        raw_ack=WindowAggregate(1, oldest_at=NOW - 30, last_at=NOW - 20),
        pending=(PendingObjectCandidate(digest, False),),
    )
    objects = FakeObjects(error=RawArchiveError("HEAD raw/sha256/x failed: status=403"))
    metrics = build_server_metrics(inputs, objects=objects, envelope_at=NOW)

    assert metrics["ingress"]["status"] == "ok"
    assert metrics["raw_ledger"]["status"] == "ok"
    assert metrics["object_store"] == {"status": "permission_denied", "observed_at": NOW}
    assert objects.calls == [object_key(digest)]


def test_build_server_metrics_without_pending_candidates_does_not_require_s3_head() -> None:
    inputs = _inputs(object_store=WindowAggregate(1, oldest_at=NOW - 90, last_at=NOW - 90))
    metrics = build_server_metrics(inputs, objects=None, envelope_at=NOW)
    assert metrics["object_store"]["status"] == "ok"
    assert metrics["object_store"]["count"] == 1


def test_build_server_metrics_without_object_measurement_is_unavailable() -> None:
    inputs = _inputs(pending=(PendingObjectCandidate("f" * 64, False),))
    metrics = build_server_metrics(inputs, objects=None, envelope_at=NOW)
    assert metrics["object_store"] == {"status": "unavailable", "observed_at": NOW}


def test_build_server_metrics_object_measurement_budget_fails_closed(monkeypatch) -> None:
    monkeypatch.setattr(raw_health_snapshot, "OBJECT_MEASUREMENT_BUDGET_SECONDS", 0.0)
    inputs = _inputs(pending=(PendingObjectCandidate("e" * 64, False),))
    objects = FakeObjects()

    metrics = build_server_metrics(inputs, objects=objects, envelope_at=NOW)

    assert metrics["object_store"] == {"status": "unavailable", "observed_at": NOW}
    assert objects.calls == []


def test_build_server_metrics_pending_candidate_failure_is_localized() -> None:
    inputs = _inputs(
        raw_ack=WindowAggregate(1, oldest_at=NOW - 30, last_at=NOW - 20),
        pending_failed=True,
    )

    metrics = build_server_metrics(inputs, objects=None, envelope_at=NOW)

    assert metrics["ingress"]["status"] == "ok"
    assert metrics["raw_ledger"]["status"] == "ok"
    assert metrics["raw_ack"]["status"] == "ok"
    assert metrics["object_store"] == {"status": "unavailable", "observed_at": NOW}


def test_build_server_metrics_wall_clock_budget_does_not_wait_for_slow_head(monkeypatch) -> None:
    class SlowObjects:
        timeout_seconds = 10.0

        def __init__(self) -> None:
            self.calls: list[str] = []

        def stat_object(self, key: str, *, timeout_seconds: float | None = None):
            self.calls.append(key)
            time.sleep(1.0)
            return None

    monkeypatch.setattr(raw_health_snapshot, "OBJECT_MEASUREMENT_BUDGET_SECONDS", 0.05)
    inputs = _inputs(pending=(PendingObjectCandidate("e" * 64, False),))
    objects = SlowObjects()
    started = time.monotonic()
    metrics = build_server_metrics(inputs, objects=objects, envelope_at=NOW)
    elapsed = time.monotonic() - started

    assert metrics["object_store"] == {"status": "unavailable", "observed_at": NOW}
    assert elapsed < 0.8


def test_sparse_observation_is_valid_but_unknown_without_mac_coverage() -> None:
    raw_health = _load_raw_health()
    inputs = _inputs(
        ingress=WindowAggregate(1, oldest_at=NOW - 100, last_at=NOW - 100),
        object_store=WindowAggregate(1, oldest_at=NOW - 90, last_at=NOW - 90),
        raw_ledger=WindowAggregate(1, oldest_at=NOW - 80, last_at=NOW - 80),
        raw_ack=WindowAggregate(1, oldest_at=NOW - 80, last_at=NOW - 80),
    )
    metrics = build_server_metrics(inputs, objects=FakeObjects(), envelope_at=NOW)
    payload = sparse_observation(metrics, envelope_at=NOW)

    assert payload["schema_version"] == "neurons_raw_health_observation.v1"
    assert set(payload) == {"schema_version", "observed_at", *SERVER_METRIC_NAMES}
    report = raw_health.assess(payload, NOW)
    assert report["status"] == "unknown"
    assert report["reason"] == "not_observed"


def test_failed_observation_is_fresh_unknown_and_does_not_echo_exception_text() -> None:
    raw_health = _load_raw_health()
    payload = failed_observation("unavailable", envelope_at=NOW)
    report = raw_health.assess(payload, NOW)
    assert report["status"] == "unknown"
    assert report["reason"] == "unavailable"
    assert "secret" not in json.dumps(payload)


def test_collect_server_observation_pg_failure_returns_failed_sparse_snapshot() -> None:
    class FailingConnection:
        def transaction(self):
            raise RuntimeError("postgresql://user:secret@example.invalid/db")

    payload = collect_server_observation(
        FailingConnection(),
        objects=FakeObjects(),
        envelope_at=NOW,
    )
    assert payload["schema_version"] == "neurons_raw_health_observation.v1"
    assert set(payload) == {"schema_version", "observed_at", *SERVER_METRIC_NAMES}
    assert all(payload[name]["status"] == "unavailable" for name in SERVER_METRIC_NAMES)
    assert "secret" not in json.dumps(payload)


def test_collect_server_observation_invalid_metric_shape_fails_closed() -> None:
    conn = ScriptedPgConnection(
        [
            (1, NOW + 100, NOW + 100),
            (0, None, None),
            (None,),
            (0, None, None),
            (None,),
            (0, None, None),
            (None,),
            (0,),
            [],
        ]
    )

    payload = collect_server_observation(conn, objects=FakeObjects(), envelope_at=NOW)

    assert all(payload[name]["status"] == "unavailable" for name in SERVER_METRIC_NAMES)


def test_collect_server_observation_candidate_overflow_preserves_other_pg_metrics() -> None:
    conn = ScriptedPgConnection(
        [
            (1, NOW - 100, NOW - 100),
            (1, NOW - 90, NOW - 90),
            (1, NOW - 80, NOW - 80),
            (1, NOW - 80, NOW - 80),
            (101,),
        ]
    )

    payload = collect_server_observation(conn, objects=FakeObjects(), envelope_at=NOW)

    assert payload["ingress"]["status"] == "ok"
    assert payload["ingress"]["count"] == 1
    assert payload["raw_ledger"]["status"] == "ok"
    assert payload["raw_ack"]["status"] == "ok"
    assert payload["object_store"] == {"status": "unavailable", "observed_at": NOW}


def test_collect_server_observation_readonly_flow_builds_sparse_payload() -> None:
    conn = ScriptedPgConnection(
        [
            (1, NOW - 100, NOW - 100),  # ingress
            (1, NOW - 90, NOW - 90),  # committed object evidence
            (1, NOW - 80, NOW - 80),  # raw ledger evidence
            (1, NOW - 80, NOW - 80),  # raw ack evidence
            (1,),  # pending candidate count
            [("d" * 64, False)],
        ]
    )
    digest = "d" * 64
    object_time = datetime.fromtimestamp(NOW - 70, tz=timezone.utc)
    objects = FakeObjects({object_key(digest): StoredObject(object_key(digest), 8, object_time)})

    payload = collect_server_observation(
        conn,
        objects=objects,
        envelope_at=NOW,
    )
    assert payload["ingress"]["count"] == 1
    assert payload["object_store"]["count"] == 2
    assert payload["object_store"]["oldest_at"] == NOW - 90
    assert payload["object_store"]["last_at"] == NOW - 70
    assert payload["raw_ledger"]["count"] == 1
    assert payload["raw_ack"]["count"] == 1
    assert conn.cursor_instance.queries[0] == (
        "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"
    )
    assert "statement_timeout" in conn.cursor_instance.queries[1]
    assert "search_path" in conn.cursor_instance.queries[2]
    assert objects.calls == [object_key(digest)]


PG_DSN = os.environ.get("ATLAS_TEST_PG_RAW_ARCHIVE_DSN", "") or os.environ.get(
    "ATLAS_TEST_PG_DSN", ""
)
requires_pg = pytest.mark.skipif(not PG_DSN, reason="ATLAS_TEST_PG_DSN not set")


def _can_create_schema() -> bool:
    if not PG_DSN:
        return False
    import psycopg

    with psycopg.connect(PG_DSN, connect_timeout=10) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT has_database_privilege(current_database(), 'CREATE')")
            return bool(cur.fetchone()[0])


@pytest.fixture()
def pg_archive_store():
    if not _can_create_schema():
        pytest.skip("test database does not grant CREATE; PG integration tests skipped")
    schema = f"raw_archive_health_test_{os.getpid()}"
    store = ArchiveStore(PG_DSN, schema=schema)
    store.ensure_schema()
    try:
        yield store
    finally:
        import psycopg

        with psycopg.connect(PG_DSN) as conn:
            with conn.cursor() as cur:
                cur.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
            conn.commit()


@requires_pg
def test_pg_collect_server_observation_reads_real_schema(
    pg_archive_store: ArchiveStore, tmp_path: Path
) -> None:
    """실제 PostgreSQL schema에서 producer SQL과 completion wiring을 검증한다."""
    import psycopg

    class IngestObjects:
        def put_if_absent_stream(self, key, open_stream, *, size_bytes, payload_sha256, media_type):
            with open_stream() as stream:
                data = stream.read()
            assert len(data) == size_bytes
            assert sha256_hex(data) == payload_sha256
            return True

    data = b'{"health":"aggregate"}\n'
    path = tmp_path / "input.bin"
    path.write_bytes(data)
    key = IntentKey(
        machine_id="machine-health-test",
        provider="claude",
        source_id="source-health-test",
        content_sha256=sha256_hex(data),
    )
    result = ingest_raw_archive_file(
        key=key,
        path=path,
        size_bytes=len(data),
        objects=IngestObjects(),
        store=pg_archive_store,
        now=datetime.now(timezone.utc),
    )
    assert result.snapshot_created is True

    envelope = int(time.time()) + 1
    with psycopg.connect(PG_DSN, connect_timeout=10) as conn:
        payload = collect_server_observation(
            conn,
            objects=FakeObjects(),
            schema=pg_archive_store.schema,
            envelope_at=envelope,
        )

    assert payload["ingress"]["count"] == 1
    assert payload["object_store"]["count"] == 1
    assert payload["raw_ledger"]["count"] == 1
    assert payload["raw_ack"]["count"] == 1
    encoded = json.dumps(payload)
    assert key.content_sha256 not in encoded
    assert key.machine_id not in encoded
    assert key.source_id not in encoded


def test_write_observation_atomic_writes_sorted_0600_snapshot(tmp_path: Path) -> None:
    target = tmp_path / "snapshot.json"
    payload = {"b": 2, "a": 1}
    write_observation_atomic(target, payload)
    assert json.loads(target.read_text(encoding="utf-8")) == payload
    assert target.read_text(encoding="utf-8").startswith('{"a":1')
    assert stat.S_IMODE(target.stat().st_mode) == 0o600

    replacement = {"b": 3, "a": 1}
    write_observation_atomic(target, replacement)
    assert json.loads(target.read_text(encoding="utf-8")) == replacement


def test_write_observation_atomic_rejects_symlink_target(tmp_path: Path) -> None:
    real = tmp_path / "real.json"
    real.write_text("{}\n", encoding="utf-8")
    link = tmp_path / "snapshot.json"
    link.symlink_to(real)
    with pytest.raises(ValueError, match="symlink"):
        write_observation_atomic(link, {"a": 1})
    assert real.read_text(encoding="utf-8") == "{}\n"


def test_cli_success_writes_atomic_sparse_snapshot(tmp_path: Path, monkeypatch) -> None:
    import psycopg

    output = tmp_path / "snapshot.json"
    monkeypatch.setenv("RAW_HEALTH_SNAPSHOT_OUTPUT", str(output))
    monkeypatch.setenv("RAW_ARCHIVE_PG_DSN", "postgresql://example.invalid/db")
    monkeypatch.setenv("RAW_ARCHIVE_S3_ENDPOINT", "http://example.invalid")
    monkeypatch.setenv("RAW_ARCHIVE_S3_BUCKET", "bucket")
    monkeypatch.setenv("RAW_ARCHIVE_S3_ACCESS_KEY", "access")
    monkeypatch.setenv("RAW_ARCHIVE_S3_SECRET_KEY", "unit-test-secret")
    monkeypatch.delenv("RAW_ARCHIVE_S3_TIMEOUT", raising=False)

    envelope = int(raw_health_snapshot.time.time())
    conn = ScriptedPgConnection(
        [
            (1, envelope - 100, envelope - 100),
            (1, envelope - 90, envelope - 90),
            (1, envelope - 80, envelope - 80),
            (1, envelope - 70, envelope - 70),
            (0,),
            [],
        ]
    )
    objects = FakeObjects()
    monkeypatch.setattr(psycopg, "connect", lambda *args, **kwargs: conn)
    monkeypatch.setattr(raw_health_snapshot, "S3ObjectStore", lambda *args, **kwargs: objects)

    assert main([]) == 0
    payload = json.loads(output.read_text(encoding="utf-8"))
    assert payload["schema_version"] == "neurons_raw_health_observation.v1"
    assert type(payload["observed_at"]) is int
    assert payload["ingress"]["count"] == 1
    assert payload["object_store"]["count"] == 1
    assert payload["raw_ledger"]["count"] == 1
    assert payload["raw_ack"]["count"] == 1
    assert "source_input" not in payload
    assert stat.S_IMODE(output.stat().st_mode) == 0o600
    assert conn.cursor_instance.queries[0] == (
        "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"
    )


def test_cli_malformed_s3_timeout_is_generic_config_error(tmp_path: Path, monkeypatch, capsys) -> None:
    monkeypatch.setenv("RAW_HEALTH_SNAPSHOT_OUTPUT", str(tmp_path / "snapshot.json"))
    monkeypatch.setenv("RAW_ARCHIVE_PG_DSN", "postgresql://example.invalid/db")
    monkeypatch.setenv("RAW_ARCHIVE_S3_ENDPOINT", "http://example.invalid")
    monkeypatch.setenv("RAW_ARCHIVE_S3_BUCKET", "bucket")
    monkeypatch.setenv("RAW_ARCHIVE_S3_ACCESS_KEY", "access")
    monkeypatch.setenv("RAW_ARCHIVE_S3_SECRET_KEY", "unit-test-secret")
    monkeypatch.setenv("RAW_ARCHIVE_S3_TIMEOUT", "not-a-number")

    assert main([]) == 2
    captured = capsys.readouterr()
    assert captured.err == "invalid configuration: s3_timeout\n"
    assert "not-a-number" not in captured.err
    assert "unit-test-secret" not in captured.err


def test_cli_missing_configuration_prints_names_not_secret_values(tmp_path: Path, monkeypatch, capsys) -> None:
    for name in (
        "RAW_HEALTH_SNAPSHOT_OUTPUT",
        "RAW_ARCHIVE_PG_DSN",
        "RAW_ARCHIVE_S3_ENDPOINT",
        "RAW_ARCHIVE_S3_BUCKET",
        "RAW_ARCHIVE_S3_ACCESS_KEY",
    ):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("RAW_ARCHIVE_S3_SECRET_KEY", "unit-test-secret")
    output = tmp_path / "snapshot.json"

    rc = main(["--output", str(output)])
    captured = capsys.readouterr()
    assert rc == 2
    assert "missing configuration" in captured.err
    assert "RAW_ARCHIVE_PG_DSN" in captured.err
    assert "unit-test-secret" not in captured.err
    assert not output.exists()
