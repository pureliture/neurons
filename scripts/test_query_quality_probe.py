"""Contract tests for scripts/query_quality_probe.py (fake store, no live DB).

These use an in-memory fake PG surface only: no operational database,
network, port-forward, or secret is required or touched. Passing fakes
must never be reported as operational-DB verification.
"""
from __future__ import annotations

import inspect
import json
import os
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import query_quality_probe as probe  # noqa: E402

REPO_ROOT = Path(__file__).resolve().parent.parent
DOC_PATH = REPO_ROOT / "docs" / "query-quality-probe.md"

_PROJECTS = ["proj-a", "proj-b", "proj-c"]


class _FakeCursor:
    def __init__(self, conn: "_FakeConnection") -> None:
        self._conn = conn
        self._rows: list = []

    def __enter__(self) -> "_FakeCursor":
        return self

    def __exit__(self, *exc: object) -> None:
        return None

    def execute(self, sql: str, params: object = None) -> None:
        self._conn.all_sql.append(sql)
        if getattr(self._conn, "fail_set_timeout", False) and sql == probe.SET_TIMEOUT_SQL:
            raise RuntimeError("statement_timeout set failed")
        self._conn.record(sql)
        up = sql.upper()
        if "PI_PROJECT_VERSION_REGISTRY" in up and "TRANSITION_STATE" in up:
            self._rows = [{"project": p} for p in self._conn.registered]
        elif "DISTINCT PROJECT FROM MEMORY_CARDS" in up:
            self._rows = [{"project": p} for p in self._conn.with_cards]
        elif up.startswith("SELECT COUNT(*)"):
            table = up.rsplit("FROM", 1)[-1].strip()
            self._rows = [(self._conn.counts.get(table, 0),)]
        else:
            self._rows = []

    def fetchall(self) -> list:
        return list(self._rows)

    def fetchone(self) -> object:
        return self._rows[0] if self._rows else None


class _FakeConnection:
    def __init__(self, *, registered=(), with_cards=(), counts=None) -> None:
        self.registered = list(registered)
        self.with_cards = list(with_cards)
        self.counts = {k.upper(): v for k, v in (counts or {}).items()}
        self.transactions: list[list[str]] = []
        self.all_sql: list[str] = []
        self.rollback_calls = 0
        self.info = _Info()
        self._read_only = False
        self.read_only_sets: list[bool] = []
        self.fail_read_only_set = False
        self.fail_set_timeout = False

    @property
    def read_only(self) -> bool:
        return self._read_only

    @read_only.setter
    def read_only(self, value: bool) -> None:
        if getattr(self, "fail_read_only_set", False):
            raise RuntimeError("read_only set failed")
        self._read_only = bool(value)
        self.read_only_sets.append(bool(value))

    def record(self, sql: str) -> None:
        if sql == probe.BEGIN_READONLY_SQL:
            self.transactions.append([sql])
        elif self.transactions:
            self.transactions[-1].append(sql)

    def cursor(self) -> _FakeCursor:
        return _FakeCursor(self)

    def rollback(self) -> None:
        self.rollback_calls += 1


class _Info:
    transaction_status = "IDLE"


class _FakeStore:
    """Store surface: _scope() yields the fake connection."""

    def __init__(self, conn: _FakeConnection) -> None:
        self._conn = conn
        self.scope_calls = 0

    def __enter__(self):  # not used; _scope is the context manager
        return self

    def _scope(self):
        store = self

        class _Scope:
            def __enter__(self_inner):
                store.scope_calls += 1
                store._conn.info.transaction_status = "IDLE"
                return store._conn

            def __exit__(self_inner, *exc: object) -> None:
                return None

        return _Scope()


class _BoundStore:
    """Stands in for PgVectorStore(connection=...) in tests."""

    def __init__(self, cards_by_project=None, error=None) -> None:
        self.cards_by_project = dict(cards_by_project or {})
        self.error = error
        self.calls: list[tuple] = []

    def list_context_cards(self, *, project, query="", limit=5):
        self.calls.append((project, query, limit))
        if self.error is not None:
            raise self.error
        return [dict(c) for c in self.cards_by_project.get(project, [])]


def _setup(cards_by_project=None, *, registered=_PROJECTS, with_cards=_PROJECTS,
           counts=None, error=None, inventory_projects=_PROJECTS):
    if counts is None:
        counts = {
            "memory_cards": 4178,
            "session_memory_chunks": 159182,
            "session_chunks": 159182,
            "pi_project_version_registry": 464,
        }
    conn = _FakeConnection(registered=registered, with_cards=with_cards, counts=counts)
    store = _FakeStore(conn)
    bound = _BoundStore(cards_by_project, error=error)
    inventory = {
        project: [f"sesshash-{project}-{n}" for n in range(1, 4)]
        for project in inventory_projects
    }
    return conn, store, bound, inventory


def _run(store, bound, inventory, **kwargs):
    kwargs.setdefault("store_binder", lambda _db: bound)
    return probe.run_probe(store=store, inventory=inventory, **kwargs)


def _assert_all_txns_readonly(testcase: unittest.TestCase, conn: _FakeConnection) -> None:
    testcase.assertTrue(conn.transactions, "expected at least one PG transaction")
    for txn in conn.transactions:
        testcase.assertEqual(txn[0], "BEGIN READ ONLY")
        testcase.assertEqual(txn[1], "SET LOCAL statement_timeout = '5s'")


def _cards(*memory_ids: str, project: str = "proj-a") -> list[dict]:
    return [{"memory_id": mid, "project": project} for mid in memory_ids]


class TestReadonlyTransactions(unittest.TestCase):
    def test_every_pg_transaction_is_readonly_with_timeout(self):
        conn, store, bound, inventory = _setup({"proj-a": _cards("mem-1")})
        _run(store, bound, inventory)
        _assert_all_txns_readonly(self, conn)
        # 1 selection txn + 1 card txn per selected project.
        self.assertEqual(len(conn.transactions), 1 + 3)
        # Connection-level read_only is set (psycopg implicit BEGIN would
        # otherwise swallow BEGIN READ ONLY) and restored afterwards.
        self.assertEqual(conn.read_only_sets.count(True), 4)
        self.assertFalse(conn.read_only)

    def test_readonly_set_failure_aborts_before_any_query(self):
        conn, store, bound, inventory = _setup({"proj-a": _cards("mem-1")})
        conn.fail_read_only_set = True
        with self.assertRaises(RuntimeError):
            _run(store, bound, inventory)
        self.assertEqual(bound.calls, [])
        self.assertEqual(conn.transactions, [])
        self.assertGreaterEqual(conn.rollback_calls, 1)

    def test_statement_timeout_failure_aborts_and_rolls_back(self):
        conn, store, bound, inventory = _setup({"proj-a": _cards("mem-1")})
        conn.fail_set_timeout = True
        with self.assertRaises(RuntimeError):
            _run(store, bound, inventory)
        self.assertEqual(bound.calls, [])
        self.assertGreaterEqual(conn.rollback_calls, 1)

    def test_no_write_sql_is_issued(self):
        _conn, store, bound, inventory = _setup({"proj-a": _cards("mem-1")})
        _run(store, bound, inventory)
        writes = [
            sql for sql in _conn.all_sql
            if sql.upper().lstrip().startswith(
                ("INSERT", "UPDATE", "DELETE", "CREATE", "ALTER", "DROP", "TRUNCATE")
            )
        ]
        self.assertEqual(writes, [])


class TestCardsCallCount(unittest.TestCase):
    def test_one_session_vs_twenty_sessions_same_single_pg_call(self):
        _c1, store1, bound1, _inv = _setup({"proj-a": _cards("mem-1")},
                                           inventory_projects=["proj-a"])
        result1 = _run(store1, bound1, {"proj-a": ["sesshash-only-1"]})
        _c2, store2, bound2, _inv2 = _setup({"proj-a": _cards("mem-1")},
                                            inventory_projects=["proj-a"])
        sessions20 = [f"sesshash-{n}" for n in range(20)]
        result20 = _run(store2, bound2, {"proj-a": sessions20})
        self.assertEqual(len(bound1.calls), 1)
        self.assertEqual(bound1.calls, bound2.calls)
        self.assertEqual(
            bound1.calls,
            [("proj-a", probe.FIXED_QUERY, probe.LIMIT)],
        )
        self.assertEqual(result1["by_api"][probe.API_CARDS]["calls"], 1)
        self.assertEqual(result20["by_api"][probe.API_CARDS]["calls"], 1)

    def test_at_most_five_projects_each_called_once(self):
        projects = [f"proj-{n}" for n in range(7)]
        _conn, store, bound, _inv = _setup(
            {}, registered=projects, with_cards=projects, inventory_projects=projects
        )
        result = _run(store, bound, {p: ["s1"] for p in projects})
        self.assertEqual(len(bound.calls), probe.MAX_PROJECTS)
        self.assertEqual(
            [c[0] for c in bound.calls],
            projects[: probe.MAX_PROJECTS],
        )
        self.assertEqual(result["sample"]["projects_sampled"], probe.MAX_PROJECTS)


class TestCardValidation(unittest.TestCase):
    def test_duplicate_memory_ids_counted(self):
        # [A, A, B] -> exactly 1 duplicate entry, counted by memory_id.
        _conn, store, bound, inventory = _setup(
            {"proj-a": _cards("mem-A", "mem-A", "mem-B")},
            inventory_projects=["proj-a"],
        )
        result = _run(store, bound, inventory)
        entry = result["by_api"][probe.API_CARDS]
        self.assertEqual(entry["returned_total"], 3)
        self.assertEqual(entry["duplicate_entries"], 1)
        self.assertIn("duplicate_entries_detected", result["flags"])

    def test_missing_memory_id_is_measurement_error(self):
        _conn, store, bound, inventory = _setup(
            {"proj-a": [{"project": "proj-a"}]},  # no memory_id
            inventory_projects=["proj-a"],
        )
        result = _run(store, bound, inventory)
        entry = result["by_api"][probe.API_CARDS]
        self.assertEqual(entry["calls"], 1)
        self.assertEqual(entry["success_rate"], 0.0)
        self.assertEqual(entry["error_classes"], {"MissingRequiredKeyError": 1})
        # Measurement error is distinct from a store exception, and the
        # returned row count is preserved instead of being zeroed.
        self.assertEqual(entry["status_counts"], {"measurement_error": 1})
        self.assertEqual(entry["returned_total"], 1)

    def test_missing_project_key_is_measurement_error(self):
        _conn, store, bound, inventory = _setup(
            {"proj-a": [{"memory_id": "mem-1"}]},  # no project key
            inventory_projects=["proj-a"],
        )
        result = _run(store, bound, inventory)
        entry = result["by_api"][probe.API_CARDS]
        self.assertEqual(entry["error_classes"], {"MissingRequiredKeyError": 1})
        self.assertEqual(entry["success_rate"], 0.0)

    def test_card_id_field_is_never_used_for_duplicates(self):
        cards = [
            {"memory_id": "mem-A", "card_id": "mem-A", "project": "proj-a"},
            {"memory_id": "mem-B", "card_id": "mem-A", "project": "proj-a"},
        ]
        _conn, store, bound, inventory = _setup(
            {"proj-a": cards}, inventory_projects=["proj-a"]
        )
        result = _run(store, bound, inventory)
        self.assertEqual(result["by_api"][probe.API_CARDS]["duplicate_entries"], 0)


class TestPgOnly(unittest.TestCase):
    def test_pg_only_run_makes_zero_graph_connections(self):
        _conn, store, bound, inventory = _setup({"proj-a": _cards("mem-1")})
        result = _run(store, bound, inventory)
        self.assertEqual(result["graph"]["status"], "disabled")
        self.assertEqual(result["graph"]["connection_attempts"], 0)
        for api in probe.GRAPH_APIS:
            self.assertEqual(result["graph"]["metrics"][api], probe.NA)
            self.assertNotIn(api, result["by_api"])

    def test_no_graph_client_import_in_probe_source(self):
        source = inspect.getsource(probe)
        self.assertNotIn("from neo4j", source)
        self.assertNotIn("import neo4j", source)
        self.assertNotIn("PiNeo4j", source)

    def test_graph_disabled_distinguished_from_connection_failed(self):
        self.assertEqual(probe.classify_graph(attempted=False), "disabled")
        self.assertEqual(
            probe.classify_graph(attempted=True, error="OperationalError"),
            "connection_failed",
        )
        self.assertEqual(probe.classify_graph(attempted=True), "connected")


class TestResultShapeAndComparison(unittest.TestCase):
    def test_result_records_version_fingerprints_calls_and_chunk_table(self):
        conn, store, bound, inventory = _setup({"proj-a": _cards("mem-1")})
        result = _run(store, bound, inventory)
        self.assertEqual(result["measurement_version"], probe.MEASUREMENT_VERSION)
        self.assertEqual(result["chunk_source_table"], "session_memory_chunks")
        self.assertEqual(result["pg_rows"]["session_memory_chunks"], 159182)
        # sample_fingerprints[API] is now the *project* fingerprint (the
        # actual PG sample); the session fingerprint is recorded separately.
        proj_digest = probe.project_fingerprint(list(inventory))
        self.assertEqual(result["sample_fingerprints"][probe.API_CARDS], proj_digest)
        self.assertEqual(result["sample_fingerprints"]["project"], proj_digest)
        self.assertEqual(result["project_fingerprint"], proj_digest)
        self.assertEqual(result["sample"]["project_fingerprint"], proj_digest)
        self.assertEqual(
            result["by_api"][probe.API_CARDS]["project_fingerprint"], proj_digest
        )
        self.assertEqual(
            result["by_api"][probe.API_CARDS]["sample_fingerprint"], proj_digest
        )
        session_digest = probe.sample_fingerprint(
            {p: inventory[p][: probe.SAMPLE_N] for p in inventory}
        )
        self.assertEqual(result["sample"]["sample_fingerprint"], session_digest)
        self.assertEqual(result["session_sample_fingerprint"], session_digest)
        self.assertEqual(
            result["by_api"][probe.API_CARDS]["session_sample_fingerprint"],
            session_digest,
        )
        self.assertNotEqual(session_digest, proj_digest)
        self.assertEqual(result["call_unit"], probe.CALL_UNIT)
        self.assertEqual(result["api"], probe.API_CARDS)
        self.assertTrue(result["measurement_valid"])
        self.assertTrue(result["baseline_eligible"])
        self.assertEqual(result["sample_fingerprints"]["graph"], probe.NA)
        self.assertEqual(result["by_api"][probe.API_CARDS]["calls"], 3)

    def test_result_contains_no_raw_ids_secrets_or_bodies(self):
        _conn, store, bound, inventory = _setup(
            {"proj-a": _cards("memid-secret-1")}
        )
        result = _run(store, bound, inventory)
        dumped = json.dumps(result)
        self.assertNotIn("memid-secret-1", dumped)
        self.assertNotIn("sesshash-proj-a-1", dumped)
        self.assertNotIn("postgres://", dumped)

    def test_missing_baseline_fingerprint_is_not_comparable(self):
        _conn, store, bound, inventory = _setup({"proj-a": _cards("mem-1")})
        legacy = {"pg_rows": {"session_chunks": 10}, "by_api": {}}
        result = _run(store, bound, inventory, baseline=legacy)
        self.assertEqual(result["comparison"]["status"], "not_comparable")
        self.assertEqual(
            result["comparison"]["reason"], "baseline_missing_project_fingerprint"
        )
        self.assertEqual(result["verdict"], "not_comparable")
        self.assertEqual(
            result["comparison"]["preserved_baseline_pg_rows"],
            {"session_chunks": 10},
        )

    def test_session_replacement_same_projects_stays_comparable(self):
        # PG cards are fetched once per project and never use session
        # hashes, so a session-only change within the same projects must
        # not invalidate the card comparison.
        _c1, store1, bound1, inv1 = _setup({"proj-a": _cards("mem-1")},
                                           inventory_projects=["proj-a"])
        first = _run(store1, bound1, {"proj-a": ["sesshash-1"]})
        _c2, store2, bound2, _inv = _setup({"proj-a": _cards("mem-1")},
                                           inventory_projects=["proj-a"])
        second = _run(store2, bound2, {"proj-a": ["sesshash-other", "sesshash-3"]},
                      baseline=first)
        self.assertEqual(second["comparison"]["status"], "comparable")
        self.assertTrue(second["comparison"]["comparable"])
        self.assertEqual(
            second["comparison"]["current_project_fingerprint"],
            second["comparison"]["baseline_project_fingerprint"],
        )
        self.assertNotEqual(
            first["session_sample_fingerprint"],
            second["session_sample_fingerprint"],
        )

    def test_project_replacement_is_not_comparable(self):
        _c1, store1, bound1, inv1 = _setup({"proj-a": _cards("mem-1")},
                                           inventory_projects=["proj-a"])
        first = _run(store1, bound1, {"proj-a": ["sesshash-1"]})
        _c2, store2, bound2, _inv = _setup(
            {"proj-b": _cards("mem-1", project="proj-b")},
            inventory_projects=["proj-b"],
        )
        second = _run(store2, bound2, {"proj-b": ["sesshash-1"]}, baseline=first)
        self.assertEqual(second["comparison"]["status"], "not_comparable")
        self.assertEqual(second["comparison"]["reason"], "sample_changed")
        self.assertEqual(second["verdict"], "not_comparable")

    def test_same_sample_is_comparable(self):
        _conn, store, bound, inventory = _setup({"proj-a": _cards("mem-1")})
        first = _run(store, bound, inventory)
        _c2, store2, bound2, _inv = _setup({"proj-a": _cards("mem-1")})
        second = _run(store2, bound2, inventory, baseline=first)
        self.assertEqual(second["comparison"]["status"], "comparable")
        self.assertTrue(second["comparison"]["comparable"])
        self.assertEqual(second["comparison"]["incomparable_metrics"], [])

    def test_chunk_source_change_marks_only_chunk_count_incomparable(self):
        _c1, store1, bound1, inventory = _setup({"proj-a": _cards("mem-1")})
        baseline = _run(
            store1, bound1, inventory, chunk_source_table="session_chunks"
        )
        _c2, store2, bound2, _inv = _setup({"proj-a": _cards("mem-1")})
        result = _run(store2, bound2, inventory, baseline=baseline)
        self.assertTrue(result["comparison"]["chunk_source_changed"])
        self.assertEqual(
            result["comparison"]["incomparable_metrics"],
            ["pg_rows.session_memory_chunks"],
        )
        self.assertTrue(result["comparison"]["comparable"])
        self.assertNotIn(
            f"{probe.API_CARDS}.returned_total",
            result["comparison"]["incomparable_metrics"],
        )


class TestComparabilityContract(unittest.TestCase):
    def test_legacy_119_54_result_is_not_comparable_not_regression(self):
        # The 2026-12-15 result (119 returned / 54 calls) carries no
        # project fingerprint and no measurement contract, so showing
        # 22/23 later must be not_comparable, never a drift verdict.
        legacy = {
            "pg_rows": {
                "memory_cards": 4178,
                "session_chunks": 159182,
                "registry": 464,
            },
            "by_api": {
                probe.API_CARDS: {
                    "calls": 54,
                    "success_rate": 1.0,
                    "returned_total": 119,
                    "duplicate_entries": 0,
                }
            },
        }
        _conn, store, bound, inventory = _setup({"proj-a": _cards("mem-1")})
        result = _run(store, bound, inventory, baseline=legacy)
        self.assertEqual(result["comparison"]["status"], "not_comparable")
        self.assertFalse(result["comparison"]["comparable"])
        self.assertEqual(
            result["comparison"]["reason"],
            "baseline_missing_project_fingerprint",
        )
        self.assertEqual(result["verdict"], "not_comparable")
        self.assertIn(
            f"{probe.API_CARDS}.returned_total",
            result["comparison"]["incomparable_metrics"],
        )

    def test_contract_mismatch_same_fingerprint_is_not_comparable(self):
        _c1, store1, bound1, inventory = _setup({"proj-a": _cards("mem-1")})
        first = _run(store1, bound1, inventory)
        cases = [
            ("measurement_version", lambda b: b.update(
                measurement_version="2.0.0")),
            ("fixed_query", lambda b: b.update(fixed_query="other query")),
            ("limit", lambda b: b.update(limit=99)),
            ("call_unit", lambda b: b.update(call_unit="per_session")),
            ("api", lambda b: b.update(measured_api="search_context")),
        ]
        for field, mutate in cases:
            with self.subTest(field=field):
                baseline = json.loads(json.dumps(first))
                mutate(baseline)
                self.assertEqual(
                    baseline["project_fingerprint"],
                    first["project_fingerprint"],
                )
                _c2, store2, bound2, _inv = _setup({"proj-a": _cards("mem-1")})
                result = _run(store2, bound2, inventory, baseline=baseline)
                self.assertEqual(result["comparison"]["status"], "not_comparable")
                self.assertFalse(result["comparison"]["comparable"])
                self.assertEqual(
                    result["comparison"]["reason"],
                    "measurement_contract_mismatch",
                )
                self.assertIn(field, result["comparison"]["contract_mismatches"])
                self.assertEqual(result["verdict"], "not_comparable")

    def test_invalid_baseline_measurement_is_not_comparable(self):
        # A stored result whose own measurement was invalid must never
        # become a baseline, even with matching fingerprint/contract.
        _c1, store1, bound1, _inv1 = _setup(
            {"proj-a": [{"project": "proj-a"}]},  # missing memory_id
            inventory_projects=["proj-a"],
        )
        invalid_first = _run(store1, bound1, {"proj-a": ["sesshash-1"]})
        self.assertFalse(invalid_first["measurement_valid"])
        self.assertFalse(invalid_first["baseline_eligible"])
        _c2, store2, bound2, _inv = _setup(
            {"proj-a": _cards("mem-1")}, inventory_projects=["proj-a"]
        )
        result = _run(
            store2, bound2, {"proj-a": ["sesshash-1"]}, baseline=invalid_first
        )
        self.assertEqual(result["comparison"]["status"], "not_comparable")
        self.assertEqual(
            result["comparison"]["reason"], "baseline_measurement_invalid"
        )
        self.assertFalse(result["comparison"]["comparable"])
        self.assertEqual(result["verdict"], "not_comparable")

    def test_count_only_failed_baseline_keeps_cards_comparable(self):
        # measurement_valid=true but baseline_eligible=false (count
        # failure only) must not block card comparison.
        _c1, store1, bound1, inventory = _setup({"proj-a": _cards("mem-1")})
        first = _run(store1, bound1, inventory)
        baseline = json.loads(json.dumps(first))
        baseline["baseline_eligible"] = False
        baseline["pg_rows"]["session_memory_chunks"] = None
        _c2, store2, bound2, _inv = _setup({"proj-a": _cards("mem-1")})
        result = _run(store2, bound2, inventory, baseline=baseline)
        self.assertEqual(result["comparison"]["status"], "comparable")
        self.assertTrue(result["comparison"]["comparable"])
        # The baseline itself has no chunk-count value, so that count
        # stays incomparable even though the current count succeeded.
        self.assertIn(
            "pg_rows.session_memory_chunks",
            result["comparison"]["incomparable_metrics"],
        )
        self.assertIn(
            "pg_rows.session_memory_chunks",
            result["comparison"]["baseline_count_failure_metrics"],
        )
        self.assertNotIn(
            f"{probe.API_CARDS}.returned_total",
            result["comparison"]["incomparable_metrics"],
        )

    def test_baseline_count_failure_from_real_run_marks_only_that_count(self):
        counts = {
            "memory_cards": 4178,
            "session_memory_chunks": None,
            "session_chunks": 159182,
            "pi_project_version_registry": 464,
        }
        _c1, store1, bound1, inventory = _setup(
            {"proj-a": _cards("mem-1")}, counts=counts
        )
        first = _run(store1, bound1, inventory)
        self.assertTrue(first["measurement_valid"])
        self.assertFalse(first["baseline_eligible"])
        self.assertIsNone(first["pg_rows"]["session_memory_chunks"])
        _c2, store2, bound2, _inv = _setup({"proj-a": _cards("mem-1")})
        result = _run(store2, bound2, inventory, baseline=first)
        self.assertTrue(result["comparison"]["comparable"])
        self.assertEqual(
            result["comparison"]["incomparable_metrics"],
            ["pg_rows.session_memory_chunks"],
        )

    def test_empty_sample_is_not_comparable_and_not_baseline_eligible(self):
        _conn, store, bound, _inv = _setup({}, inventory_projects=[])
        result = _run(store, bound, {})
        self.assertEqual(result["sample"]["projects_sampled"], 0)
        self.assertEqual(result["verdict"], "empty_sample")
        self.assertFalse(result["measurement_valid"])
        self.assertFalse(result["baseline_eligible"])
        self.assertEqual(result["comparison"]["status"], "not_comparable")
        self.assertFalse(result["comparison"]["comparable"])
        self.assertEqual(result["comparison"]["reason"], "empty_sample")
        self.assertEqual(result["by_api"][probe.API_CARDS]["calls"], 0)
        self.assertEqual(result["by_api"][probe.API_CARDS]["success_rate"], probe.NA)

    def test_missing_required_keys_block_comparison_and_promotion(self):
        for cards in (
            [{"project": "proj-a"}],  # no memory_id
            [{"memory_id": "mem-1"}],  # no project
        ):
            with self.subTest(cards=cards):
                _c1, store1, bound1, inv1 = _setup(
                    {"proj-a": _cards("mem-1")}, inventory_projects=["proj-a"]
                )
                first = _run(store1, bound1, {"proj-a": ["sesshash-1"]})
                _c2, store2, bound2, _inv = _setup(
                    {"proj-a": cards}, inventory_projects=["proj-a"]
                )
                result = _run(
                    store2, bound2, {"proj-a": ["sesshash-1"]}, baseline=first
                )
                self.assertFalse(result["measurement_valid"])
                self.assertFalse(result["baseline_eligible"])
                self.assertEqual(result["verdict"], "not_comparable")
                self.assertEqual(result["comparison"]["reason"], "measurement_error")
                self.assertFalse(result["comparison"]["comparable"])
                self.assertIn("measurement_error_detected", result["flags"])
                self.assertIn(
                    f"{probe.API_CARDS}.returned_total",
                    result["comparison"]["incomparable_metrics"],
                )

    def test_count_failure_marks_only_that_count_and_blocks_promotion(self):
        _c1, store1, bound1, inventory = _setup({"proj-a": _cards("mem-1")})
        first = _run(store1, bound1, inventory)
        counts = {
            "memory_cards": 4178,
            "session_memory_chunks": None,
            "session_chunks": 159182,
            "pi_project_version_registry": 464,
        }
        _c2, store2, bound2, _inv = _setup(
            {"proj-a": _cards("mem-1")}, counts=counts
        )
        result = _run(store2, bound2, inventory, baseline=first)
        # Failed count stays null (never coerced to 0) and only that
        # count metric is incomparable; card metrics remain comparable.
        self.assertIsNone(result["pg_rows"]["session_memory_chunks"])
        self.assertTrue(result["comparison"]["comparable"])
        self.assertIn(
            "pg_rows.session_memory_chunks",
            result["comparison"]["incomparable_metrics"],
        )
        self.assertIn(
            "pg_rows.session_memory_chunks",
            result["comparison"]["count_failure_metrics"],
        )
        self.assertNotIn(
            f"{probe.API_CARDS}.returned_total",
            result["comparison"]["incomparable_metrics"],
        )
        self.assertTrue(result["measurement_valid"])
        self.assertFalse(result["baseline_eligible"])
        self.assertIn("pg_row_count_unavailable", result["flags"])


class TestReviewFixes(unittest.TestCase):
    def test_chunk_change_reported_even_without_baseline_fingerprint(self):
        _conn, store, bound, inventory = _setup({"proj-a": _cards("mem-1")})
        legacy = {"pg_rows": {"session_chunks": 10}, "by_api": {}}
        result = _run(store, bound, inventory, baseline=legacy)
        self.assertTrue(result["comparison"]["chunk_source_changed"])
        self.assertIn(
            "pg_rows.session_memory_chunks",
            result["comparison"]["incomparable_metrics"],
        )

    def test_timed_sessions_selected_by_recency_not_position(self):
        entries = [
            {"session_id_hash": f"sess-{n:02d}", "observed_at_start": f"2026-01-{n:02d}"}
            for n in range(1, 26)
        ]
        shuffled = list(reversed(entries))  # oldest last in recency terms is first in file
        _conn, store, bound, _inv = _setup(
            {"proj-a": _cards("mem-1")}, inventory_projects=["proj-a"]
        )
        result = _run(store, bound, {"proj-a": shuffled})
        newest20 = [f"sess-{n:02d}" for n in range(6, 26)]
        self.assertEqual(
            result["sample"]["sample_fingerprint"],
            probe.sample_fingerprint({"proj-a": newest20}),
        )

    def test_non_object_baseline_does_not_crash_compare(self):
        outcome = probe.compare_to_baseline("digest", [1, 2], "session_memory_chunks")  # type: ignore[arg-type]
        self.assertEqual(outcome["status"], "not_comparable")
        self.assertEqual(outcome["reason"], "baseline_missing_project_fingerprint")


class TestResultFilePermissions(unittest.TestCase):
    def test_result_file_is_0600_from_creation(self):
        handle_source = inspect.getsource(probe._write_result)
        self.assertIn("os.O_CREAT", handle_source)
        self.assertIn("os.O_EXCL", handle_source)
        self.assertIn("dir_fd", handle_source)
        self.assertIn("0o600", handle_source)
        with tempfile.TemporaryDirectory() as tmp:
            target = Path(tmp) / "result.json"
            old_umask = os.umask(0o022)
            try:
                probe._write_result(str(target), {"verdict": "x"})
            finally:
                os.umask(old_umask)
            self.assertEqual(target.stat().st_mode & 0o777, 0o600)
            self.assertEqual(json.loads(target.read_text()), {"verdict": "x"})

    def test_existing_result_file_is_rejected_and_bytes_preserved(self):
        with tempfile.TemporaryDirectory() as tmp:
            target = Path(tmp) / "result.json"
            target.write_bytes(b"sentinel-original-bytes")
            with self.assertRaises(FileExistsError):
                probe._write_result(str(target), {"verdict": "y"})
            self.assertEqual(target.read_bytes(), b"sentinel-original-bytes")

    def test_result_symlink_is_rejected_and_target_preserved(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            target = tmp_path / "target.json"
            target.write_bytes(b"sentinel-target-bytes")
            link = tmp_path / "result.json"
            link.symlink_to(target)
            with self.assertRaises(FileExistsError):
                probe._write_result(str(link), {"verdict": "y"})
            self.assertEqual(target.read_bytes(), b"sentinel-target-bytes")
            self.assertTrue(link.is_symlink())


class TestDocAndEnvWiring(unittest.TestCase):
    def test_doc_command_sets_every_env_var(self):
        doc = DOC_PATH.read_text(encoding="utf-8")
        for name in (
            "QUALITY_LIB",
            "QUALITY_DEPS",
            "QUALITY_PAYLOAD",
            "QUALITY_INVENTORY",
            "QUALITY_RESULT",
        ):
            self.assertIn(f"{name}=", doc)
        self.assertIn("python3 scripts/query_quality_probe.py", doc)

    def test_doc_separates_baseline_from_per_run_result(self):
        doc = DOC_PATH.read_text(encoding="utf-8")
        # The legacy baseline result path must never be reused as the
        # per-run result path; each run gets a fresh path.
        self.assertNotIn(
            "QUALITY_RESULT=<private>/quality/probe/result.json", doc
        )
        self.assertIn("QUALITY_RESULT=", doc)
        self.assertIn("--baseline", doc)
        self.assertIn("project_fingerprint", doc)
        self.assertIn("119/54", doc)
        self.assertIn("not_comparable", doc)

    def test_main_consumes_env_vars_and_never_uses_graph_credentials(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            payload = tmp_path / "payload.json"
            payload.write_text(json.dumps({
                "dsn": "postgres://fake.invalid/db",
                # Graph credentials must be ignored by a PG-only run.
                "neo_uri": "bolt://fake.invalid:7687",
                "neo_user": "ignored",
                "neo_pw": "ignored",
            }))
            inventory_path = tmp_path / "inventory.json"
            inventory_path.write_text(json.dumps(
                {"projects": {"proj-a": ["sesshash-1", "sesshash-2"]}}
            ))
            result_path = tmp_path / "result.json"
            lib_dir = tmp_path / "lib"
            deps_dir = tmp_path / "deps"
            lib_dir.mkdir()
            deps_dir.mkdir()
            env = {
                "QUALITY_LIB": str(lib_dir),
                "QUALITY_DEPS": str(deps_dir),
                "QUALITY_PAYLOAD": str(payload),
                "QUALITY_INVENTORY": str(inventory_path),
                "QUALITY_RESULT": str(result_path),
            }
            _conn, store, bound, _inv = _setup(
                {"proj-a": _cards("mem-1")}, inventory_projects=["proj-a"]
            )
            seen_dsns: list[str] = []

            def factory(dsn: str):
                seen_dsns.append(dsn)
                return store

            added_paths = [p for p in sys.path if p in (str(lib_dir), str(deps_dir))]
            try:
                code = probe.main(
                    [], env=env, store_factory=factory,
                    store_binder=lambda _db: bound,
                )
                lib_on_path = str(lib_dir) in sys.path
                deps_on_path = str(deps_dir) in sys.path
            finally:
                for p in list(sys.path):
                    if p in (str(lib_dir), str(deps_dir)) and p not in added_paths:
                        sys.path.remove(p)
            self.assertEqual(code, 0)
            self.assertEqual(seen_dsns, ["postgres://fake.invalid/db"])
            self.assertTrue(lib_on_path)
            self.assertTrue(deps_on_path)
            result = json.loads(result_path.read_text())
            self.assertEqual(result["graph"]["status"], "disabled")
            self.assertEqual(result["graph"]["connection_attempts"], 0)
            self.assertEqual(result_path.stat().st_mode & 0o777, 0o600)
            self.assertEqual(
                result["by_api"][probe.API_CARDS]["calls"], 1
            )

    def _main_env(self, tmp_path: Path, *, baseline_text=None, result_name="result.json"):
        payload = tmp_path / "payload.json"
        payload.write_text(json.dumps({"dsn": "postgres://fake.invalid/db"}))
        inventory_path = tmp_path / "inventory.json"
        inventory_path.write_text(json.dumps({"projects": {"proj-a": ["s1"]}}))
        env = {
            "QUALITY_PAYLOAD": str(payload),
            "QUALITY_INVENTORY": str(inventory_path),
        }
        if result_name is not None:
            env["QUALITY_RESULT"] = str(tmp_path / result_name)
        if baseline_text is not None:
            baseline_path = tmp_path / "baseline.json"
            baseline_path.write_text(baseline_text)
            env["QUALITY_BASELINE"] = str(baseline_path)
        return env

    def test_main_without_result_path_prints_full_json_to_stdout(self):
        with tempfile.TemporaryDirectory() as tmp:
            _c, store, bound, _i = _setup({"proj-a": _cards("mem-1")},
                                          inventory_projects=["proj-a"])
            env = self._main_env(Path(tmp), result_name=None)
            out, err = StringIO(), StringIO()
            with redirect_stdout(out), redirect_stderr(err):
                code = probe.main([], env=env, store_factory=lambda _d: store,
                                  store_binder=lambda _db: bound)
            self.assertEqual(code, 0)
            parsed = json.loads(out.getvalue())
            self.assertEqual(parsed["measurement_version"], probe.MEASUREMENT_VERSION)
            self.assertIn("list_context_cards", out.getvalue())

    def test_main_refuses_result_hardlinked_to_baseline(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            env = self._main_env(tmp_path, baseline_text='{"sentinel": true}')
            baseline_path = tmp_path / "baseline.json"
            result_path = tmp_path / "result.json"
            os.link(baseline_path, result_path)
            with redirect_stderr(StringIO()):
                with self.assertRaises(SystemExit):
                    probe.main([], env=env, store_factory=lambda _d: None,
                               store_binder=lambda _db: None)
            self.assertEqual(baseline_path.read_bytes(), b'{"sentinel": true}')

    def test_main_result_created_after_check_is_not_overwritten(self):
        # Race: the collision check passes, then the result path appears
        # before the write. O_EXCL must refuse and preserve its bytes.
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            _c, store, bound, _i = _setup({"proj-a": _cards("mem-1")},
                                          inventory_projects=["proj-a"])
            env = self._main_env(tmp_path)
            result_path = tmp_path / "result.json"

            def factory(_dsn):
                result_path.write_bytes(b"race-sentinel-bytes")
                return store

            err = StringIO()
            with redirect_stdout(StringIO()), redirect_stderr(err):
                code = probe.main([], env=env, store_factory=factory,
                                  store_binder=lambda _db: bound)
            self.assertEqual(code, 2)
            self.assertIn("result_write_failed", err.getvalue())
            self.assertEqual(result_path.read_bytes(), b"race-sentinel-bytes")

    def test_main_refuses_result_overwriting_inventory(self):
        with tempfile.TemporaryDirectory() as tmp:
            env = self._main_env(Path(tmp), result_name="inventory.json")
            with redirect_stderr(StringIO()):
                with self.assertRaises(SystemExit):
                    probe.main([], env=env, store_factory=lambda _d: None,
                               store_binder=lambda _db: None)

    def test_main_non_object_baseline_is_blocked_not_crash(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            _c, store, bound, _i = _setup({"proj-a": _cards("mem-1")},
                                          inventory_projects=["proj-a"])
            env = self._main_env(tmp_path, baseline_text="[]")
            with redirect_stdout(StringIO()), redirect_stderr(StringIO()):
                code = probe.main([], env=env, store_factory=lambda _d: store,
                                  store_binder=lambda _db: bound)
            self.assertEqual(code, 2)
            result = json.loads((tmp_path / "result.json").read_text())
            self.assertEqual(result["verdict"], "BLOCKED")

    def test_main_result_write_failure_hides_private_path(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            _c, store, bound, _i = _setup({"proj-a": _cards("mem-1")},
                                          inventory_projects=["proj-a"])
            env = self._main_env(tmp_path, result_name="nope/result.json")
            err = StringIO()
            with redirect_stdout(StringIO()), redirect_stderr(err):
                code = probe.main([], env=env, store_factory=lambda _d: store,
                                  store_binder=lambda _db: bound)
            self.assertEqual(code, 2)
            self.assertIn("result_write_failed", err.getvalue())
            self.assertNotIn("nope", err.getvalue())


if __name__ == "__main__":
    unittest.main()
