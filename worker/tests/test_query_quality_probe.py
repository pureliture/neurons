"""Read-only query-quality probe contract (fake PG/adapter, no live services).

Covers: READ ONLY + statement_timeout wiring, exact graph ID re-query via
payload.fact_id / pi_event:payload.event_id, duplicate cards by memory_id,
BLOCKED on graph unavailability, empty sample, and sample-drift comparison
that preserves the baseline record.
"""

from __future__ import annotations

import json
import re
import types
from contextlib import contextmanager

import pytest

from agent_knowledge.llm_brain_core.pi_compact.query_quality_probe import (
    API_BY_IDS,
    API_CARDS,
    API_SEARCH,
    FIXED_QUERY,
    LIMIT,
    _write_result,
    main,
    graph_logical_id,
    readonly_transaction,
    run_probe,
)

_WRITE_RE = re.compile(r"^\s*(INSERT|UPDATE|DELETE|CREATE|ALTER|DROP|TRUNCATE|GRANT|REVOKE)\b", re.I)

_SESSIONS_A = ["sesshash-ALPHA-1", "sesshash-ALPHA-2"]
_SESSIONS_B = ["sesshash-BETA-1"]
_FACT_ID = "factid-ALPHA-1"
_EVENT_ID = "eventid-ALPHA-1"


class _FakeCursor:
    def __init__(self, conn: "_FakeConnection") -> None:
        self._conn = conn
        self._rows: list = []

    def __enter__(self) -> "_FakeCursor":
        return self

    def __exit__(self, *exc: object) -> bool:
        return False

    def execute(self, sql: str, params: object = None) -> None:
        self._conn.record(sql)
        self._rows = self._conn.route(" ".join(str(sql).split()).upper())

    def fetchall(self) -> list:
        return list(self._rows)

    def fetchone(self) -> object:
        return self._rows[0] if self._rows else None


class _FakeConnection:
    """Records executed SQL grouped by BEGIN-led transactions."""

    def __init__(self, *, registered, with_cards, counts, fail_count_table=None) -> None:
        self.registered = registered
        self.with_cards = with_cards
        self.counts = counts
        self.fail_count_table = fail_count_table
        self.transactions: list[list[str]] = []
        self.all_sql: list[str] = []
        self._current: list[str] | None = None

    def cursor(self) -> _FakeCursor:
        return _FakeCursor(self)

    def record(self, sql: str) -> None:
        text = str(sql)
        self.all_sql.append(text)
        if " ".join(text.split()).upper() == "BEGIN READ ONLY":
            self._current = []
            self.transactions.append(self._current)
        if self._current is not None:
            self._current.append(text)

    @property
    def in_transaction(self) -> bool:
        return self._current is not None

    def route(self, sql_up: str) -> list:
        if self.fail_count_table and sql_up.endswith(f"COUNT(*) FROM {self.fail_count_table}"):
            raise RuntimeError("count boom")
        if "WHERE TRANSITION_STATE='STABLE'" in sql_up:
            return [(project,) for project in sorted(self.registered)]
        if "SELECT DISTINCT PROJECT FROM MEMORY_CARDS" in sql_up:
            return [(project,) for project in sorted(self.with_cards)]
        if "COUNT(*) FROM SESSION_MEMORY_CHUNKS" in sql_up:
            return [(self.counts["session_memory_chunks"],)]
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


class _Episode:
    def __init__(self, payload: dict) -> None:
        self.payload = payload
        # Deliberately misleading derived digests: the probe must not use these.
        self.episode_id = "pi_fact:WRONG-DERIVED-DIGEST"
        self.event_id = "pi_event:WRONG-DERIVED-DIGEST"


def _fact_episode() -> _Episode:
    return _Episode({"fact_id": _FACT_ID, "fact_text": "body-must-not-leak"})


def _event_episode() -> _Episode:
    return _Episode({"event_id": _EVENT_ID, "summary": "body-must-not-leak"})


class _FakeAdapter:
    def __init__(self, *, episodes=(), status="available", details=(),
                 search_error: Exception | None = None,
                 by_ids_error: Exception | None = None) -> None:
        self._episodes = list(episodes)
        self._status = status
        self._details = tuple(details)
        self._search_error = search_error
        self._by_ids_error = by_ids_error
        self.search_calls: list[tuple] = []
        self.by_ids_calls: list[tuple] = []
        self.binder_projects: tuple[str, ...] | None = None

    def search_context(self, *, brain_id, query, limit, session_id_hash):
        self.search_calls.append((brain_id, query, limit, session_id_hash))
        if self._search_error is not None:
            raise self._search_error
        return types.SimpleNamespace(
            status=self._status, episodes=tuple(self._episodes), details=self._details,
        )

    def get_episodes_by_ids(self, ids, *, brain_id=""):
        wanted = [str(item) for item in ids]
        self.by_ids_calls.append((wanted, brain_id))
        if self._by_ids_error is not None:
            raise self._by_ids_error
        by_logical = {
            logical: episode
            for episode in self._episodes
            if (logical := graph_logical_id(episode)) is not None
        }
        return tuple(by_logical[item] for item in wanted if item in by_logical)


def _setup(*, cards=(), bound_error=None, registered=("proj-a", "proj-b", "proj-c"),
           with_cards=("proj-a", "proj-b"), adapter=None, fail_count_table=None):
    conn = _FakeConnection(
        registered=set(registered),
        with_cards=set(with_cards),
        counts={"memory_cards": 4178, "session_memory_chunks": 159182, "registry": 464},
        fail_count_table=fail_count_table,
    )
    store = _FakeStore(conn)
    bound = _BoundStore(conn, cards, error=bound_error)
    if adapter is None:
        adapter = _FakeAdapter(episodes=[_fact_episode(), _event_episode()])

    def adapter_binder(graph, bound_store, projects):
        adapter.binder_projects = projects
        return adapter

    factory_calls: list[tuple[str, ...]] = []

    def graph_factory(projects):
        factory_calls.append(projects)
        return object()

    return conn, store, bound, adapter, adapter_binder, graph_factory, factory_calls


def _inventory() -> dict:
    return {"proj-a": list(_SESSIONS_A), "proj-b": list(_SESSIONS_B), "proj-c": ["sesshash-GAMMA-1"]}


def _run(store, bound, adapter_binder, inventory, baseline=None, graph_factory=None):
    return run_probe(
        store=store,
        inventory=inventory,
        baseline=baseline,
        store_binder=lambda conn: bound,
        adapter_binder=adapter_binder,
        graph_factory=graph_factory or (lambda projects: object()),
    )


def test_readonly_transaction_sets_read_only_and_timeout_first():
    conn, store, *_ = _setup()
    with readonly_transaction(store) as db:
        with db.cursor() as cur:
            cur.execute("SELECT 1")
            cur.fetchone()
    assert conn.transactions == [["BEGIN READ ONLY", "SET LOCAL statement_timeout = '5s'", "SELECT 1"]]


def test_every_pg_query_runs_in_readonly_txn_with_timeout_and_no_writes():
    cards = [{"memory_id": "memid-ALPHA-1"}]
    conn, store, bound, adapter, binder, graph_factory, factory_calls = _setup(cards=cards)
    result = _run(store, bound, binder, _inventory())

    assert result["read_only"] is True
    assert result["statement_timeout"] == "5s"
    # Selection txn + one READ ONLY txn per read path per sampled session
    # (3 sessions x search/by-ids/cards).
    assert len(conn.transactions) == 10
    for txn in conn.transactions:
        assert txn[0] == "BEGIN READ ONLY"
        assert txn[1] == "SET LOCAL statement_timeout = '5s'"
    assert not [sql for sql in conn.all_sql if _WRITE_RE.match(sql)]
    # Current table name is used; the legacy bare session_chunks name is not.
    joined = " ".join(conn.all_sql).upper()
    assert "SESSION_MEMORY_CHUNKS" in joined
    assert not re.search(r"(?<![A-Z_])SESSION_CHUNKS(?![A-Z_])", joined)
    # list_context_cards ran through the bound store inside the open txn.
    assert bound.calls
    assert all(call[3] for call in bound.calls)
    assert all(call[1] == FIXED_QUERY and call[2] == LIMIT for call in bound.calls)
    assert result["pg_rows"] == {
        "memory_cards": 4178,
        "session_memory_chunks": 159182,
        "registry": 464,
    }


def test_graph_exact_id_requery_uses_payload_contract_not_episode_id():
    conn, store, bound, adapter, binder, graph_factory, factory_calls = _setup(cards=[{"memory_id": "memid-1"}])
    result = _run(store, bound, binder, _inventory(), graph_factory=graph_factory)

    # Graph store is created with the selected projects (its own allowlist
    # gate, independent of the adapter's) exactly once per run.
    assert factory_calls == [("proj-a", "proj-b")]
    assert adapter.binder_projects == ("proj-a", "proj-b")
    expected = [_FACT_ID, "pi_event:" + _EVENT_ID]
    assert adapter.by_ids_calls
    for wanted, brain_id in adapter.by_ids_calls:
        assert wanted == expected
        assert brain_id in {"proj-a", "proj-b"}
        assert not any("WRONG" in item or item.startswith("pi_fact:") for item in wanted)
    by_ids = result["by_api"][API_BY_IDS]
    assert by_ids["requested_ids_total"] == 2 * len(adapter.by_ids_calls)
    assert by_ids["returned_total"] == by_ids["requested_ids_total"]
    assert result["verdict"] == "baseline/trend_only_not_final"
    assert result["graph_status"] == "available"


def test_graph_logical_id_mapping():
    assert graph_logical_id(_fact_episode()) == _FACT_ID
    assert graph_logical_id(_event_episode()) == "pi_event:" + _EVENT_ID
    already = _Episode({"event_id": "pi_event:" + _EVENT_ID})
    assert graph_logical_id(already) == "pi_event:" + _EVENT_ID
    assert graph_logical_id(_Episode({})) is None
    assert graph_logical_id(_Episode({"source": "session_graph"})) is None


@pytest.mark.parametrize("adapter_kwargs,cause", [
    ({"status": "error", "details": ("pi_unavailable",)}, "pi_unavailable"),
    ({"search_error": RuntimeError("graph down")}, "RuntimeError"),
])
def test_graph_unavailable_records_blocked_with_cause(adapter_kwargs, cause):
    adapter = _FakeAdapter(episodes=[], **adapter_kwargs)
    conn, store, bound, _, binder, graph_factory, factory_calls = _setup(cards=[{"memory_id": "memid-1"}], adapter=adapter)
    result = _run(store, bound, binder, _inventory())

    assert result["verdict"] == "BLOCKED"
    assert result["graph_status"] == "BLOCKED"
    assert result["blocked_paths"][API_SEARCH] == cause
    assert result["blocked_paths"][API_BY_IDS] == cause
    # PG path still measured and reported; BLOCKED is not folded into success.
    # The graph path's failure (incl. its aborted PG txn) must not contaminate
    # the independent card path transaction.
    assert result["by_api"][API_CARDS]["calls"] == 3
    assert result["by_api"][API_CARDS]["success_rate"] == 1.0
    assert result["by_api"][API_SEARCH]["success_rate"] == 0.0
    # Selection + 3 sessions x (search + cards); no by-ids path without ids.
    assert len(conn.transactions) == 7
    for txn in conn.transactions:
        assert txn[0] == "BEGIN READ ONLY"
        assert txn[1] == "SET LOCAL statement_timeout = '5s'"


def test_get_episodes_by_ids_failure_records_blocked_cause():
    adapter = _FakeAdapter(
        episodes=[_fact_episode()], by_ids_error=RuntimeError("pi graph unavailable"),
    )
    conn, store, bound, _, binder, graph_factory, factory_calls = _setup(cards=[], adapter=adapter)
    result = _run(store, bound, binder, _inventory())

    assert result["verdict"] == "BLOCKED"
    assert result["blocked_paths"][API_BY_IDS] == "RuntimeError"
    assert result["by_api"][API_SEARCH]["success_rate"] == 1.0
    assert result["by_api"][API_CARDS]["success_rate"] == 1.0


def test_cards_failure_does_not_contaminate_graph_paths():
    conn, store, bound, adapter, binder, graph_factory, factory_calls = _setup(
        bound_error=RuntimeError("cards boom"),
    )
    result = _run(store, bound, binder, _inventory(), graph_factory=graph_factory)

    # Graph paths measured normally despite every PG card query failing in
    # its own transaction.
    assert result["graph_status"] == "available"
    assert result["verdict"] == "baseline/trend_only_not_final"
    assert result["by_api"][API_SEARCH]["success_rate"] == 1.0
    by_ids = result["by_api"][API_BY_IDS]
    assert by_ids["returned_total"] == by_ids["requested_ids_total"] == 6
    cards_entry = result["by_api"][API_CARDS]
    assert cards_entry["success_rate"] == 0.0
    assert cards_entry["error_classes"] == {"RuntimeError": 3}
    # Selection + 3 sessions x 3 paths, every txn read-only with timeout,
    # and every card call executed inside its own open transaction.
    assert len(conn.transactions) == 10
    for txn in conn.transactions:
        assert txn[0] == "BEGIN READ ONLY"
        assert txn[1] == "SET LOCAL statement_timeout = '5s'"
    assert bound.calls and all(call[3] for call in bound.calls)


def test_failed_table_count_is_isolated_by_savepoint():
    conn, store, bound, adapter, binder, graph_factory, factory_calls = _setup(
        cards=[{"memory_id": "memid-1"}], fail_count_table="SESSION_MEMORY_CHUNKS",
    )
    result = _run(store, bound, binder, _inventory(), graph_factory=graph_factory)

    # registry count runs after the failing count in the same selection txn
    # and must still succeed via savepoint rollback.
    assert result["pg_rows"] == {
        "memory_cards": 4178,
        "session_memory_chunks": None,
        "registry": 464,
    }
    joined = " ".join(conn.all_sql).upper()
    assert "SAVEPOINT PROBE_COUNT" in joined
    assert "ROLLBACK TO SAVEPOINT PROBE_COUNT" in joined
    assert result["by_api"][API_CARDS]["success_rate"] == 1.0
    assert result["verdict"] == "baseline/trend_only_not_final"


def test_write_result_restricts_permissions_before_writing(tmp_path):
    import os
    import stat

    existing = tmp_path / "existing.json"
    existing.write_text("old")
    os.chmod(existing, 0o644)
    _write_result(str(existing), {"verdict": "x"})
    assert stat.S_IMODE(os.stat(existing).st_mode) == 0o600

    fresh = tmp_path / "fresh.json"
    _write_result(str(fresh), {"verdict": "y"})
    assert stat.S_IMODE(os.stat(fresh).st_mode) == 0o600
    assert json.loads(fresh.read_text()) == {"verdict": "y"}


def test_empty_sample_is_explicit_not_success():
    conn, store, bound, adapter, binder, graph_factory, factory_calls = _setup(registered=(), with_cards=())
    result = _run(store, bound, binder, _inventory())

    assert result["verdict"] == "empty_sample"
    assert result["graph_status"] == "not_attempted"
    assert result["by_api"] == {}
    assert result["sample"]["projects_sampled"] == 0
    assert result["sample"]["sessions_total"] == 0
    assert adapter.search_calls == []
    assert len(conn.transactions) == 1  # selection only


def test_duplicate_cards_counted_by_memory_id_not_card_id():
    cards = [
        {"memory_id": "memid-ALPHA-1", "card_id": "card-1"},
        {"memory_id": "memid-ALPHA-1", "card_id": "card-2"},
        {"memory_id": "memid-ALPHA-2", "card_id": "card-1"},
    ]
    conn, store, bound, adapter, binder, graph_factory, factory_calls = _setup(cards=cards)
    result = _run(store, bound, binder, _inventory())

    entry = result["by_api"][API_CARDS]
    # 3 sampled sessions x 1 duplicate (by memory_id); shared card_id ignored.
    assert entry["returned_total"] == 9
    assert entry["duplicate_entries"] == 3
    assert "duplicate_entries_detected" in result["flags"]


def test_sample_change_marks_metrics_incomparable_and_preserves_baseline_rows():
    conn, store, bound, adapter, binder, graph_factory, factory_calls = _setup(cards=[{"memory_id": "memid-1"}])
    first = _run(store, bound, binder, _inventory())

    same = _run(store, bound, binder, _inventory(), baseline=first)
    assert same["comparison"]["sample_changed"] is False
    assert same["comparison"]["comparable"] is True
    assert same["comparison"]["incomparable_metrics"] == []
    assert same["verdict"] == "baseline/trend_only_not_final"

    changed_inventory = _inventory()
    changed_inventory["proj-a"] = [*_SESSIONS_A, "sesshash-ALPHA-3"]
    changed = _run(store, bound, binder, changed_inventory, baseline=first)
    assert changed["verdict"] == "incomparable_sample_changed"
    assert changed["comparison"]["sample_changed"] is True
    assert changed["comparison"]["comparable"] is False
    assert changed["comparison"]["incomparable_reason"] == "sample_changed"
    assert "list_context_cards.success_rate" in changed["comparison"]["incomparable_metrics"]
    assert "search_context.p95_ms" in changed["comparison"]["incomparable_metrics"]
    # Existing baseline measurement record is preserved verbatim.
    assert changed["comparison"]["preserved_baseline_pg_rows"] == first["pg_rows"]


def test_legacy_baseline_without_fingerprint_is_incomparable_but_preserved():
    conn, store, bound, adapter, binder, graph_factory, factory_calls = _setup(cards=[{"memory_id": "memid-1"}])
    legacy = {
        "kind": "query-quality-baseline-readonly",
        "verdict": "baseline/trend_only_not_final",
        "projects_sampled": 5,
        "pg_rows": {"memory_cards": 4178, "session_chunks": 159182, "registry": 464},
        "by_api": {},
    }
    result = _run(store, bound, binder, _inventory(), baseline=legacy)

    assert result["comparison"]["comparable"] is False
    assert result["comparison"]["sample_changed"] is None
    assert result["comparison"]["incomparable_reason"] == "baseline_missing_sample_fingerprint"
    assert result["comparison"]["preserved_baseline_pg_rows"] == legacy["pg_rows"]
    assert result["pg_rows"]["session_memory_chunks"] == 159182
    assert result["verdict"] == "incomparable_baseline"


def test_result_contains_no_raw_session_card_or_fact_ids():
    cards = [{"memory_id": "memid-ALPHA-1", "summary": "card-body-must-not-leak"}]
    conn, store, bound, adapter, binder, graph_factory, factory_calls = _setup(cards=cards)
    result = _run(store, bound, binder, _inventory())

    dumped = json.dumps(result)
    for secret in (
        *_SESSIONS_A, *_SESSIONS_B, _FACT_ID, _EVENT_ID,
        "memid-ALPHA-1", "WRONG-DERIVED-DIGEST",
        "body-must-not-leak", "card-body-must-not-leak",
    ):
        assert secret not in dumped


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
