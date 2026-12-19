"""Read-only query-quality probe contract (fake cursor/store, no live services).

Covers: READ ONLY + statement_timeout wiring per read path, (project,
version_key) scope filters on graph_nodes/graph_edges SQL, duplicate counting
by node_id/edge_id/memory_id, empty graph results, per-path transaction
isolation (one query's failure must not contaminate others), SAVEPOINT-isolated
table counts, sample-drift comparison for PG recall, PG-graph metrics marked
new_metrics against the retired-Neo4j baseline, and aggregate-only output.
"""

from __future__ import annotations

import json
import os
import re
import stat
import types
from contextlib import contextmanager

import pytest

from agent_knowledge.llm_brain_core.pi_compact.query_quality_probe import (
    API_CARDS,
    FIXED_QUERY,
    GRAPH_APIS,
    GRAPH_QUERIES,
    LIMIT,
    CallerTransactionActiveError,
    _select_projects,
    _write_result,
    main,
    readonly_transaction,
    run_probe,
)

_WRITE_RE = re.compile(r"^\s*(INSERT|UPDATE|DELETE|CREATE|ALTER|DROP|TRUNCATE|GRANT|REVOKE)\b", re.I)

_SESSIONS_A = ["sesshash-ALPHA-1", "sesshash-ALPHA-2"]
_SESSIONS_B = ["sesshash-BETA-1"]
_VER_A = "sha256:" + "a" * 64
_VER_B = "sha256:" + "b" * 64
_VER_EXPLICIT = "sha256:" + "e" * 64

_MARKERS = tuple(f"/* {api.upper()} */" for api in GRAPH_APIS)
_DEFAULT_GRAPH_ROWS = {
    "/* GRAPH_PROJECT_NODES */": [("nodeid-ALPHA-1",), ("nodeid-ALPHA-2",)],
    "/* GRAPH_PROJECT_EDGES */": [(9101,), (9102,)],
    "/* GRAPH_EDGES_BY_REL_TYPE */": [(9201,)],
    "/* GRAPH_NEIGHBORS_1HOP */": [(9301,), (9302,)],
    "/* GRAPH_NEIGHBORS_NHOP */": [("nodeid-BETA-1",), ("nodeid-BETA-2",)],
    "/* GRAPH_SESSION_TIMELINE */": [("nodeid-TURN-1",), ("nodeid-TURN-2",)],
}
# Synthetic fixture values only (never operational measurements).
_COUNTS = {
    "memory_cards": 900,
    "session_memory_chunks": 5000,
    "graph_nodes": 120,
    "graph_edges": 340,
    "registry": 17,
}


class _FakeCursor:
    def __init__(self, conn: "_FakeConnection") -> None:
        self._conn = conn
        self._rows: list = []

    def __enter__(self) -> "_FakeCursor":
        return self

    def __exit__(self, *exc: object) -> bool:
        return False

    def execute(self, sql: str, params: object = None) -> None:
        self._conn.record(sql, params)
        self._rows = self._conn.route(" ".join(str(sql).split()).upper(), params)

    def fetchall(self) -> list:
        return list(self._rows)

    def fetchone(self) -> object:
        return self._rows[0] if self._rows else None


class _FakeConnection:
    """Records executed SQL grouped by BEGIN-led transactions."""

    def __init__(self, *, versions, with_cards, counts,
                 graph_rows=None, fail_markers=(), fail_count_table=None,
                 dict_rows=False, marker_versions=None, scoped=None,
                 fail_scope_for=()) -> None:
        self.versions = versions
        self.with_cards = with_cards
        self.counts = counts
        self.dict_rows = dict_rows
        self.marker_versions = dict(marker_versions or {})
        self.scoped = dict(scoped or {})
        self.fail_scope_for = set(fail_scope_for)
        self.graph_rows = {**_DEFAULT_GRAPH_ROWS, **(graph_rows or {})}
        self.fail_markers = set(fail_markers)
        self.fail_count_table = fail_count_table
        self.transactions: list[list[str]] = []
        self.all_sql: list[str] = []
        self.executed: list[tuple[str, object]] = []
        self.rollback_calls = 0
        self.info = types.SimpleNamespace(transaction_status="IDLE")
        self._current: list[str] | None = None

    def cursor(self) -> _FakeCursor:
        return _FakeCursor(self)

    def record(self, sql: str, params: object = None) -> None:
        text = str(sql)
        self.all_sql.append(text)
        self.executed.append((text, params))
        if " ".join(text.split()).upper() == "BEGIN READ ONLY":
            self._current = []
            self.transactions.append(self._current)
            self.info.transaction_status = "INTRANS"
        if self._current is not None:
            self._current.append(text)

    @property
    def in_transaction(self) -> bool:
        return self._current is not None

    def rollback(self) -> None:
        self.rollback_calls += 1
        self.executed.append(("ROLLBACK", None))
        self._current = None
        self.info.transaction_status = "IDLE"

    def route(self, sql_up: str, params: object = None) -> list:
        if (
            params
            and params[0] in self.fail_scope_for
            and ("LABEL = 'RGPROJECT'" in sql_up or "EXISTS(SELECT 1 FROM GRAPH_NODES" in sql_up)
        ):
            raise RuntimeError("scope boom")
        if "LABEL = 'RGPROJECT'" in sql_up:
            project = params[0] if params else None
            version = self.marker_versions.get(project)
            return [(version,)] if version else []
        if "EXISTS(SELECT 1 FROM GRAPH_NODES" in sql_up:
            project = params[0] if params else None
            return [(bool(self.scoped.get(project, False)),)]
        if self.fail_count_table and sql_up.endswith(f"COUNT(*) FROM {self.fail_count_table}"):
            raise RuntimeError("count boom")
        for marker in self.fail_markers:
            if marker in sql_up:
                raise RuntimeError("graph boom")
        for marker, rows in self.graph_rows.items():
            if marker in sql_up:
                return list(rows)
        if "TRANSITION_STATE='STABLE'" in sql_up:
            if self.dict_rows:
                return [{"project": p} for p in sorted(self.versions)]
            return [(p,) for p in sorted(self.versions)]
        if "SELECT DISTINCT PROJECT FROM MEMORY_CARDS" in sql_up:
            return [(project,) for project in sorted(self.with_cards)]
        if "COUNT(*) FROM SESSION_MEMORY_CHUNKS" in sql_up:
            return [(self.counts["session_memory_chunks"],)]
        if "COUNT(*) FROM GRAPH_NODES" in sql_up:
            return [(self.counts["graph_nodes"],)]
        if "COUNT(*) FROM GRAPH_EDGES" in sql_up:
            return [(self.counts["graph_edges"],)]
        if "COUNT(*) FROM PI_PROJECT_VERSION_REGISTRY" in sql_up:
            return [(self.counts["registry"],)]
        if "COUNT(*) FROM MEMORY_CARDS" in sql_up:
            return [(self.counts["memory_cards"],)]
        return []


class _FakeStore:
    def __init__(self, conn: _FakeConnection) -> None:
        self._conn = conn

    @contextmanager
    def _scope(self):
        try:
            yield self._conn
        finally:
            # Scope exit ends the transaction (rollback+close on the real
            # store), so in_transaction is only true inside a path's txn.
            self._conn._current = None
            self._conn.info.transaction_status = "IDLE"


class _InjectedStore(_FakeStore):
    """Caller-owned connection scope: yields conn with NO cleanup, mirroring
    PgVectorStore(connection=...) whose _scope never commits/rolls back."""

    @contextmanager
    def _scope(self):
        yield self._conn


class _FakeClock:
    """Deterministic clock: each call pair yields the next latency delta."""

    def __init__(self, deltas_ms) -> None:
        self._values: list[float] = []
        t = 0.0
        for delta in deltas_ms:
            self._values.append(t)
            t += delta / 1000.0
            self._values.append(t)
        self._idx = 0

    def __call__(self) -> float:
        value = self._values[self._idx]
        self._idx += 1
        return value


class _BoundStore:
    """Stands in for PgVectorStore(connection=...) in tests."""

    def __init__(self, conn: _FakeConnection, cards, error: Exception | None = None) -> None:
        self._conn = conn
        self._cards = cards
        self._error = error
        self.calls: list[tuple] = []

    def list_context_cards(self, *, project: str, query: str, limit: int):
        # Recorded so tests can prove the call happened inside the open
        # READ ONLY transaction (store_binder wiring), not a fresh session.
        self.calls.append((project, query, limit, self._conn.in_transaction))
        if self._error is not None:
            raise self._error
        return list(self._cards)


def _setup(*, cards=(), bound_error=None,
           versions=None, with_cards=("proj-a", "proj-b"),
           graph_rows=None, fail_markers=(), fail_count_table=None,
           dict_rows=False, marker_versions=None, scoped=None,
           injected=False, fail_scope_for=()):
    if versions is None:
        versions = {"proj-a": _VER_A, "proj-b": _VER_B}
    conn = _FakeConnection(
        versions=dict(versions),
        with_cards=set(with_cards),
        counts=dict(_COUNTS),
        graph_rows=graph_rows,
        fail_markers=fail_markers,
        fail_count_table=fail_count_table,
        dict_rows=dict_rows,
        marker_versions=(
            marker_versions
            if marker_versions is not None
            else {"proj-a": _VER_A, "proj-b": _VER_B}
        ),
        scoped=scoped if scoped is not None else {"proj-a": True, "proj-b": True},
        fail_scope_for=fail_scope_for,
    )
    store = _InjectedStore(conn) if injected else _FakeStore(conn)
    bound = _BoundStore(conn, cards, error=bound_error)
    return conn, store, bound


def _inventory() -> dict:
    return {"proj-a": list(_SESSIONS_A), "proj-b": list(_SESSIONS_B), "proj-c": ["sesshash-GAMMA-1"]}


def _run(store, bound, inventory, baseline=None, version_keys=None, clock=None):
    kwargs = {"clock": clock} if clock is not None else {}
    return run_probe(
        store=store,
        inventory=inventory,
        baseline=baseline,
        version_keys=version_keys,
        store_binder=lambda conn: bound,
        **kwargs,
    )


def _assert_all_txns_readonly(conn: _FakeConnection) -> None:
    for txn in conn.transactions:
        assert txn[0] == "BEGIN READ ONLY"
        assert txn[1] == "SET LOCAL statement_timeout = '5s'"


def test_readonly_transaction_sets_read_only_and_timeout_first():
    _conn, store, _bound = _setup()
    conn = _conn
    with readonly_transaction(store) as db:
        with db.cursor() as cur:
            cur.execute("SELECT 1")
            cur.fetchone()
    assert conn.transactions == [["BEGIN READ ONLY", "SET LOCAL statement_timeout = '5s'", "SELECT 1"]]


def test_every_pg_query_runs_in_readonly_txn_with_timeout_and_no_writes():
    conn, store, bound = _setup(cards=[{"memory_id": "memid-ALPHA-1"}])
    result = _run(store, bound, _inventory())

    assert result["read_only"] is True
    assert result["statement_timeout"] == "5s"
    # Selection txn + per-project PG-graph txns (2 projects x 6 queries)
    # + per-session card txns (3 sessions).
    assert len(conn.transactions) == 1 + 2 * len(GRAPH_APIS) + 3
    _assert_all_txns_readonly(conn)
    assert not [sql for sql in conn.all_sql if _WRITE_RE.match(sql)]
    joined = " ".join(conn.all_sql).upper()
    assert "SESSION_MEMORY_CHUNKS" in joined
    assert "GRAPH_NODES" in joined and "GRAPH_EDGES" in joined
    assert not re.search(r"(?<![A-Z_])SESSION_CHUNKS(?![A-Z_])", joined)
    # list_context_cards ran through the bound store inside the open txn.
    assert bound.calls
    assert all(call[3] for call in bound.calls)
    assert all(call[1] == FIXED_QUERY and call[2] == LIMIT for call in bound.calls)
    assert result["pg_rows"] == _COUNTS


def test_graph_queries_scoped_by_project_and_version():
    # Per-project authoritative marker versions (distinct per project);
    # exercised with both tuple rows and dict rows from the cursor (P2:
    # named-column reads must not fall back to position 0 on tuple rows).
    expected_versions = {"proj-a": _VER_A, "proj-b": _VER_B}
    pairs_by_api = {api: pairs for api, _key, pairs, _sql in GRAPH_QUERIES}
    for dict_rows in (False, True):
        conn, store, bound = _setup(cards=[], dict_rows=dict_rows)
        _run(store, bound, _inventory())
        graph_executes = [
            (sql, params) for sql, params in conn.executed
            if any(marker in sql.upper() for marker in _MARKERS)
        ]
        assert len(graph_executes) == 2 * len(GRAPH_APIS)
        for sql, params in graph_executes:
            api = next(a for a in GRAPH_APIS if f"/* {a.upper()} */" in sql.upper())
            project = params[0]
            assert project in {"proj-a", "proj-b"}
            assert params == tuple([project, expected_versions[project]] * pairs_by_api[api])
            sql_up = " ".join(sql.split()).upper()
            assert "PROJECT = %S" in sql_up and "VERSION_KEY = %S" in sql_up
            assert "LIMIT 5" in sql_up


def test_explicit_per_project_version_used_and_fingerprinted():
    conn, store, bound = _setup(cards=[])
    default_run = _run(store, bound, _inventory())

    conn2, store2, bound2 = _setup(cards=[])
    explicit_run = _run(
        store2, bound2, _inventory(), version_keys={"proj-a": _VER_EXPLICIT},
    )
    seen = {}
    for sql, params in conn2.executed:
        if any(marker in sql.upper() for marker in _MARKERS):
            seen.setdefault(params[0], set()).add(params[1])
    # Explicit entry wins for proj-a only; proj-b keeps its marker version.
    assert seen == {"proj-a": {_VER_EXPLICIT}, "proj-b": {_VER_B}}
    # Same sample, different per-project measured version -> different
    # fingerprint, so cross-version metrics are incomparable.
    assert explicit_run["sample"]["sample_fingerprint"] != default_run["sample"]["sample_fingerprint"]
    assert _VER_EXPLICIT not in json.dumps(explicit_run)


def test_scope_mismatch_distinguished_from_empty_results():
    conn, store, bound = _setup(
        cards=[{"memory_id": "memid-1"}],
        scoped={"proj-a": True, "proj-b": False},
    )
    result = _run(store, bound, _inventory())

    nodes = result["by_api"]["graph_project_nodes"]
    assert nodes["calls"] == 1
    assert nodes["not_executed"] == 1
    assert nodes["status_counts"] == {"ok": 1, "scope_mismatch": 1}
    assert nodes["success_rate"] == 1.0
    assert "scope_mismatch_detected" in result["flags"]
    # Mismatched project's graph queries are not executed at all.
    graph_executes = [
        params for sql, params in conn.executed
        if any(marker in sql.upper() for marker in _MARKERS)
    ]
    assert len(graph_executes) == len(GRAPH_APIS)
    assert all(params[0] == "proj-a" for params in graph_executes)
    assert result["by_api"][API_CARDS]["success_rate"] == 1.0


def test_injected_connection_rollback_after_failure_next_paths_ok():
    conn, store, bound = _setup(
        cards=[{"memory_id": "memid-1"}],
        injected=True,
        fail_markers={"/* GRAPH_NEIGHBORS_NHOP */"},
    )
    result = _run(store, bound, _inventory())

    # Every path's transaction was terminated by rollback even though the
    # injected-connection scope performs no cleanup itself, so the aborted
    # N-hop transaction cannot poison later measurements.
    assert conn.rollback_calls == len(conn.transactions)
    assert not conn.in_transaction
    assert result["by_api"][API_CARDS]["success_rate"] == 1.0
    assert result["by_api"]["graph_neighbors_nhop"]["status_counts"] == {"exception": 2}
    for api in GRAPH_APIS:
        if api != "graph_neighbors_nhop":
            assert result["by_api"][api]["success_rate"] == 1.0, api


def test_scope_lookup_failure_is_error_not_mismatch():
    conn, store, bound = _setup(
        cards=[{"memory_id": "memid-1"}],
        fail_scope_for={"proj-b"},
    )
    result = _run(store, bound, _inventory())

    nodes = result["by_api"]["graph_project_nodes"]
    assert nodes["status_counts"] == {"ok": 1, "error": 1}
    assert nodes["error_classes"] == {"RuntimeError": 1}
    assert nodes["calls"] == 1
    assert nodes["not_executed"] == 1
    assert "graph_errors_detected" in result["flags"]
    assert "scope_mismatch_detected" not in result["flags"]
    assert result["by_api"][API_CARDS]["success_rate"] == 1.0


def test_not_executed_queries_excluded_from_calls_and_percentiles():
    conn, store, bound = _setup(
        cards=[{"memory_id": "memid-1"}],
        scoped={"proj-a": True, "proj-b": False},
    )
    # Executed order: proj-a graph queries (6), then 3 card sessions.
    # proj-b graph queries are not executed and consume no clock samples.
    clock = _FakeClock([10, 20, 30, 40, 50, 60, 70, 80, 90])
    result = _run(store, bound, _inventory(), clock=clock)

    nodes = result["by_api"]["graph_project_nodes"]
    assert nodes["calls"] == 1
    assert nodes["not_executed"] == 1
    assert nodes["p50_ms"] == 10.0
    assert nodes["p95_ms"] == 10.0
    assert result["by_api"][API_CARDS]["p50_ms"] == 80.0


def test_graph_metrics_and_duplicate_counting_by_node_and_edge_id():
    conn, store, bound = _setup(
        cards=[],
        graph_rows={
            "/* GRAPH_PROJECT_NODES */": [
                ("nodeid-ALPHA-1",), ("nodeid-ALPHA-1",), ("nodeid-ALPHA-2",),
            ],
            "/* GRAPH_PROJECT_EDGES */": [(9101,), (9101,)],
        },
    )
    result = _run(store, bound, _inventory())

    nodes = result["by_api"]["graph_project_nodes"]
    assert nodes["calls"] == 2
    assert nodes["returned_total"] == 6
    assert nodes["duplicate_entries"] == 2
    edges = result["by_api"]["graph_project_edges"]
    assert edges["returned_total"] == 4
    assert edges["duplicate_entries"] == 2
    assert "duplicate_entries_detected" in result["flags"]
    for api in GRAPH_APIS:
        entry = result["by_api"][api]
        assert entry["success_rate"] == 1.0
        assert entry["p50_ms"] is not None and entry["p95_ms"] is not None


def test_empty_graph_results_are_ok_zero():
    empty = {marker: [] for marker in _MARKERS}
    conn, store, bound = _setup(cards=[{"memory_id": "memid-1"}], graph_rows=empty)
    result = _run(store, bound, _inventory())

    for api in GRAPH_APIS:
        entry = result["by_api"][api]
        assert entry["calls"] == 2
        assert entry["returned_total"] == 0
        assert entry["success_rate"] == 1.0
    assert result["verdict"] == "baseline/trend_only_not_final"


def test_one_graph_query_failure_does_not_contaminate_others():
    conn, store, bound = _setup(
        cards=[{"memory_id": "memid-1"}],
        fail_markers={"/* GRAPH_NEIGHBORS_NHOP */"},
    )
    result = _run(store, bound, _inventory())

    nhop = result["by_api"]["graph_neighbors_nhop"]
    assert nhop["success_rate"] == 0.0
    assert nhop["error_classes"] == {"RuntimeError": 2}
    for api in GRAPH_APIS:
        if api != "graph_neighbors_nhop":
            assert result["by_api"][api]["success_rate"] == 1.0, api
    assert result["by_api"][API_CARDS]["success_rate"] == 1.0
    assert "graph_errors_detected" in result["flags"]
    assert len(conn.transactions) == 1 + 2 * len(GRAPH_APIS) + 3
    _assert_all_txns_readonly(conn)


def test_cards_failure_does_not_contaminate_graph_paths():
    conn, store, bound = _setup(bound_error=RuntimeError("cards boom"))
    result = _run(store, bound, _inventory())

    for api in GRAPH_APIS:
        assert result["by_api"][api]["success_rate"] == 1.0, api
    assert "graph_errors_detected" not in result["flags"]
    cards_entry = result["by_api"][API_CARDS]
    assert cards_entry["success_rate"] == 0.0
    assert cards_entry["error_classes"] == {"RuntimeError": 3}
    assert result["verdict"] == "baseline/trend_only_not_final"
    _assert_all_txns_readonly(conn)


def test_failed_table_count_is_isolated_by_savepoint():
    conn, store, bound = _setup(
        cards=[{"memory_id": "memid-1"}], fail_count_table="SESSION_MEMORY_CHUNKS",
    )
    result = _run(store, bound, _inventory())

    # registry/graph counts run after the failing count in the same
    # selection txn and must still succeed via savepoint rollback.
    assert result["pg_rows"]["session_memory_chunks"] is None
    assert result["pg_rows"]["registry"] == _COUNTS["registry"]
    assert result["pg_rows"]["graph_nodes"] == _COUNTS["graph_nodes"]
    joined = " ".join(conn.all_sql).upper()
    assert "SAVEPOINT PROBE_COUNT" in joined
    assert "ROLLBACK TO SAVEPOINT PROBE_COUNT" in joined
    assert result["by_api"][API_CARDS]["success_rate"] == 1.0
    assert result["verdict"] == "baseline/trend_only_not_final"


def test_write_result_restricts_permissions_before_writing(tmp_path):
    existing = tmp_path / "existing.json"
    existing.write_text("old")
    existing.chmod(0o644)
    _write_result(str(existing), {"verdict": "x"})
    assert stat.S_IMODE(existing.stat().st_mode) == 0o600

    fresh = tmp_path / "fresh.json"
    _write_result(str(fresh), {"verdict": "y"})
    assert stat.S_IMODE(fresh.stat().st_mode) == 0o600
    assert json.loads(fresh.read_text()) == {"verdict": "y"}


def test_empty_sample_is_explicit_not_success():
    conn, store, bound = _setup(versions={}, with_cards=())
    result = _run(store, bound, _inventory())

    assert result["verdict"] == "empty_sample"
    assert result["by_api"] == {}
    assert result["sample"]["projects_sampled"] == 0
    assert result["sample"]["sessions_total"] == 0
    assert len(conn.transactions) == 1  # selection only


def test_duplicate_cards_counted_by_memory_id_not_card_id():
    cards = [
        {"memory_id": "memid-ALPHA-1", "card_id": "card-1"},
        {"memory_id": "memid-ALPHA-1", "card_id": "card-2"},
        {"memory_id": "memid-ALPHA-2", "card_id": "card-1"},
    ]
    conn, store, bound = _setup(cards=cards)
    result = _run(store, bound, _inventory())

    entry = result["by_api"][API_CARDS]
    # 3 sampled sessions x 1 duplicate (by memory_id); shared card_id ignored.
    assert entry["returned_total"] == 9
    assert entry["duplicate_entries"] == 3
    assert "duplicate_entries_detected" in result["flags"]


def test_sample_change_marks_metrics_incomparable_and_preserves_baseline_rows():
    conn, store, bound = _setup(cards=[{"memory_id": "memid-1"}])
    first = _run(store, bound, _inventory())
    assert first["comparison"]["new_metrics"] == list(GRAPH_APIS)

    same = _run(store, bound, _inventory(), baseline=first)
    assert same["comparison"]["sample_changed"] is False
    assert same["comparison"]["comparable"] is True
    assert same["comparison"]["incomparable_metrics"] == []
    assert same["comparison"]["new_metrics"] == []
    assert same["verdict"] == "baseline/trend_only_not_final"

    changed_inventory = _inventory()
    changed_inventory["proj-a"] = [*_SESSIONS_A, "sesshash-ALPHA-3"]
    changed = _run(store, bound, changed_inventory, baseline=first)
    assert changed["verdict"] == "incomparable_sample_changed"
    assert changed["comparison"]["sample_changed"] is True
    assert changed["comparison"]["comparable"] is False
    assert "list_context_cards.success_rate" in changed["comparison"]["incomparable_metrics"]
    assert "graph_project_nodes.success_rate" in changed["comparison"]["incomparable_metrics"]
    # Existing baseline measurement record is preserved verbatim.
    assert changed["comparison"]["preserved_baseline_pg_rows"] == first["pg_rows"]


def test_legacy_neo4j_baseline_graph_metrics_are_new_but_pg_rows_preserved():
    conn, store, bound = _setup(cards=[{"memory_id": "memid-1"}])
    legacy = {
        "kind": "query-quality-baseline-readonly",
        "verdict": "baseline/trend_only_not_final",
        "projects_sampled": 5,
        "pg_rows": {"memory_cards": 800, "session_chunks": 4000, "registry": 15},
        "by_api": {
            "search_context": {"calls": 54},
            "get_episodes_by_ids": {"calls": 30},
            "list_context_cards": {"calls": 54},
        },
    }
    result = _run(store, bound, _inventory(), baseline=legacy)

    # PG-graph APIs have no Neo4j-era baseline: explicitly new/incomparable.
    assert result["comparison"]["new_metrics"] == list(GRAPH_APIS)
    assert result["comparison"]["new_metrics_reason"] == "no_pg_graph_baseline"
    # Card metrics follow the legacy-baseline rule (no fingerprint).
    assert result["comparison"]["comparable"] is False
    assert result["comparison"]["incomparable_reason"] == "baseline_missing_sample_fingerprint"
    assert result["comparison"]["preserved_baseline_pg_rows"] == legacy["pg_rows"]
    assert result["pg_rows"]["graph_nodes"] == _COUNTS["graph_nodes"]
    assert result["pg_rows"]["session_memory_chunks"] == _COUNTS["session_memory_chunks"]
    assert result["verdict"] == "incomparable_baseline"
    assert "search_context" not in result["by_api"]


def test_result_contains_no_raw_ids_version_keys_or_bodies():
    cards = [{"memory_id": "memid-ALPHA-1", "summary": "card-body-must-not-leak"}]
    conn, store, bound = _setup(cards=cards)
    result = _run(store, bound, _inventory())

    dumped = json.dumps(result)
    for secret in (
        *_SESSIONS_A, *_SESSIONS_B, _VER_A, _VER_B, _VER_EXPLICIT,
        "memid-ALPHA-1", "nodeid-ALPHA-1", "nodeid-BETA-1", "nodeid-TURN-1",
        "card-body-must-not-leak",
    ):
        assert secret not in dumped
    assert "search_context" not in dumped
    assert "get_episodes_by_ids" not in dumped


def test_nhop_sql_parenthesized_single_seed_accumulates_depths():
    """Regression for the N-hop P1: UNION branch ORDER BY/LIMIT needs parens,
    and five depth-0 seeds must not monopolise the final LIMIT 5."""
    sql = next(s for api, _k, _p, s in GRAPH_QUERIES if api == "graph_neighbors_nhop")
    up = " ".join(sql.split()).upper()
    assert "(SELECT NODE_ID, 0 FROM GRAPH_NODES" in up
    assert "ORDER BY NODE_ID LIMIT 1" in up
    assert "MIN(DEPTH)" in up and "GROUP BY NODE_ID" in up
    assert "ORDER BY DEPTH, NODE_ID LIMIT 5" in up
    assert "CYCLE NODE_ID" in up and "DEPTH < 3" in up


def test_timeline_sql_anchors_single_session_chain():
    """Regression: anchoring every session's head turn fills LIMIT 5 with
    step-0 rows when sessions are many; and within one session the builder
    can split chains (missing turn index / branch change), so anchoring
    every head turn of the single session would again fill LIMIT 5 with
    step-0 rows. Both anchors must be limited to one: one session, one
    head turn, then consecutive RG_NEXT_TURN traversal."""
    sql = next(s for api, _k, _p, s in GRAPH_QUERIES if api == "graph_session_timeline")
    up = " ".join(sql.split()).upper()
    assert "LABEL = 'RGSESSION'" in up
    assert "ORDER BY NODE_ID LIMIT 1" in up
    assert "ORDER BY T.NODE_ID LIMIT 1" in up
    assert up.count("LIMIT 1") == 2
    assert "RG_NEXT_TURN" in up and "STEP + 1" in up
    assert "ORDER BY STEP, NODE_ID LIMIT 5" in up


def test_graph_queries_execute_on_live_pg_readonly():
    """Live syntax/semantics guard: runs only when QUALITY_PROBE_LIVE_PAYLOAD
    points at a private payload file with a PG dsn; skipped in CI otherwise."""
    payload_path = os.environ.get("QUALITY_PROBE_LIVE_PAYLOAD", "")
    if not payload_path:
        pytest.skip("QUALITY_PROBE_LIVE_PAYLOAD unset (live PG gate)")
    psycopg = pytest.importorskip("psycopg")
    with open(payload_path) as handle:
        dsn = json.load(handle)["dsn"]

    def run_readonly(cur, sql, params=()):
        cur.execute("BEGIN READ ONLY")
        cur.execute("SET LOCAL statement_timeout = '5s'")
        try:
            cur.execute(sql, params)
            return cur.fetchall()
        finally:
            cur.execute("ROLLBACK")

    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            stable = run_readonly(
                cur,
                "SELECT project, active_version_key FROM pi_project_version_registry "
                "WHERE transition_state = 'stable' ORDER BY project LIMIT 200",
            )

        class _Store:
            @contextmanager
            def _scope(self):
                try:
                    yield conn
                finally:
                    conn.rollback()

        inventory = {project: ["live-check"] for project, _v in stable}
        explicit_versions = {}
        raw_versions = os.environ.get("QUALITY_PROBE_LIVE_VERSION_KEYS_JSON", "")
        if raw_versions:
            parsed = json.loads(raw_versions)
            if isinstance(parsed, dict):
                explicit_versions = {
                    str(k): str(v) for k, v in parsed.items() if isinstance(v, str)
                }
        selected, _pg_rows, versions, scoped, _scope_errors = _select_projects(
            _Store(), inventory, explicit_versions
        )
        chosen = None
        edges_sql = next(
            sql for api, _k, _p, sql in GRAPH_QUERIES if api == "graph_project_edges"
        )
        with conn.cursor() as cur:
            for project in selected:
                if scoped.get(project) is not True:
                    continue
                if run_readonly(cur, edges_sql, (project, versions[project])):
                    chosen = (project, versions[project])
                    break
        if chosen is None:
            pytest.skip("no selected project with graph edges in live DB")
        project, version_key = chosen
        with conn.cursor() as cur:
            for _api, _key, pairs, sql in GRAPH_QUERIES:
                rows = run_readonly(cur, sql, tuple([project, version_key] * pairs))
                assert len(rows) <= LIMIT


def test_readonly_transaction_refuses_active_caller_transaction():
    conn, store, bound = _setup(injected=True)
    conn.info.transaction_status = "INTRANS"
    conn._current = []
    conn.record("SELECT caller_work")
    executed_before = list(conn.all_sql)
    with pytest.raises(CallerTransactionActiveError):
        with readonly_transaction(store):
            pass
    # Refusal happens before any statement executes: caller transaction
    # preserved exactly (no rollback/commit, no BEGIN/SAVEPOINT issued).
    assert conn.all_sql == executed_before
    assert conn.info.transaction_status == "INTRANS"
    assert conn._current is not None and "SELECT caller_work" in conn._current
    assert conn.rollback_calls == 0


def test_run_probe_refuses_active_caller_transaction_preserving_it():
    conn, store, bound = _setup(cards=[{"memory_id": "memid-1"}], injected=True)
    conn.info.transaction_status = "INTRANS"
    conn._current = []
    conn.record("SELECT caller_work")
    with pytest.raises(CallerTransactionActiveError):
        _run(store, bound, _inventory())
    assert conn.info.transaction_status == "INTRANS"
    assert conn.rollback_calls == 0
    assert conn.all_sql == ["SELECT caller_work"]


def test_fingerprintless_baseline_existing_graph_metrics_incomparable():
    conn, store, bound = _setup(cards=[{"memory_id": "memid-1"}])
    legacy = {
        "kind": "query-quality-baseline-readonly",
        "pg_rows": {"memory_cards": 800, "session_chunks": 4000, "registry": 15},
        "by_api": {
            **{api: {"calls": 1} for api in GRAPH_APIS},
            API_CARDS: {"calls": 1},
        },
    }
    result = _run(store, bound, _inventory(), baseline=legacy)

    # Graph metrics already present in the baseline were measured before:
    # incomparable (no fingerprint proof), NOT new_metrics.
    assert result["comparison"]["new_metrics"] == []
    assert result["comparison"]["new_metrics_reason"] is None
    assert "graph_project_nodes.success_rate" in result["comparison"]["incomparable_metrics"]
    assert "list_context_cards.success_rate" in result["comparison"]["incomparable_metrics"]
    assert result["comparison"]["incomparable_reason"] == "baseline_missing_sample_fingerprint"
    assert result["comparison"]["preserved_baseline_pg_rows"] == legacy["pg_rows"]


def test_cli_refuses_hardlinked_result_overwriting_baseline(tmp_path):
    baseline = tmp_path / "baseline.json"
    baseline.write_text("baseline-record")
    linked = tmp_path / "result.json"
    os.link(baseline, linked)
    with pytest.raises(SystemExit) as excinfo:
        main([
            "--payload", str(tmp_path / "payload.json"),
            "--inventory", str(tmp_path / "inventory.json"),
            "--result", str(linked),
            "--baseline", str(baseline),
        ])
    assert excinfo.value.code == 2
    assert baseline.read_text() == "baseline-record"


def test_cli_refuses_symlinked_result_overwriting_baseline(tmp_path):
    baseline = tmp_path / "baseline.json"
    baseline.write_text("baseline-record")
    linked = tmp_path / "result.json"
    linked.symlink_to(baseline)
    with pytest.raises(SystemExit) as excinfo:
        main([
            "--payload", str(tmp_path / "payload.json"),
            "--inventory", str(tmp_path / "inventory.json"),
            "--result", str(linked),
            "--baseline", str(baseline),
        ])
    assert excinfo.value.code == 2
    assert baseline.read_text() == "baseline-record"


def test_cli_refuses_to_overwrite_baseline(tmp_path):
    target = tmp_path / "result.json"
    with pytest.raises(SystemExit) as excinfo:
        main([
            "--payload", str(tmp_path / "payload.json"),
            "--inventory", str(tmp_path / "inventory.json"),
            "--result", str(target),
            "--baseline", str(target),
        ])
    assert excinfo.value.code == 2
    assert not target.exists()
