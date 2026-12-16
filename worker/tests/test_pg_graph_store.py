"""Pure-logic tests for PgGraphStore (W1 spike).

No live PostgreSQL: a fake connection/cursor records every call, so these
tests run unconditionally (no DSN gate, no skipif).
"""

from __future__ import annotations

import json

import pytest

from agent_knowledge.postgres_store.pg_graph_store import GraphStoreError, PgGraphStore


class FakeCursor:
    def __init__(self, conn: "FakeConnection") -> None:
        self._conn = conn

    def __enter__(self) -> "FakeCursor":
        return self

    def __exit__(self, *exc: object) -> bool:
        return False

    def execute(self, sql: str, params: object = None) -> None:
        self._conn.executed.append((sql, params))
        if self._conn.error is not None:
            raise self._conn.error

    def executemany(self, sql: str, params_seq: object = None) -> None:
        params_list = list(params_seq or [])
        self._conn.executemany_calls.append((sql, params_list))
        if self._conn.error is not None:
            raise self._conn.error

    def fetchall(self) -> list[dict]:
        return list(self._conn.rows)


class FakeConnection:
    def __init__(self, rows: list[dict] | None = None, error: Exception | None = None) -> None:
        self.rows = rows or []
        self.error = error
        self.executed: list[tuple[str, object]] = []
        self.executemany_calls: list[tuple[str, list]] = []
        self.commits = 0
        self.rollbacks = 0
        self.closes = 0

    def cursor(self) -> FakeCursor:
        return FakeCursor(self)

    def commit(self) -> None:
        self.commits += 1

    def rollback(self) -> None:
        self.rollbacks += 1

    def close(self) -> None:
        self.closes += 1


def _store(conn: FakeConnection) -> PgGraphStore:
    return PgGraphStore(connection=conn)


def test_schema_sql_returns_graph_schema_file() -> None:
    sql = PgGraphStore.schema_sql()
    assert "CREATE TABLE IF NOT EXISTS graph_nodes" in sql
    assert "CREATE TABLE IF NOT EXISTS graph_edges" in sql
    assert "CREATE INDEX IF NOT EXISTS" in sql
    assert "CREATE EXTENSION" not in sql


def test_schema_indexes_constraints_and_storage_parameters() -> None:
    sql = PgGraphStore.schema_sql()
    assert "CREATE INDEX IF NOT EXISTS idx_graph_nodes_project_version_label" in sql
    assert "ON graph_nodes(project, version_key, label);" in sql
    assert "idx_graph_nodes_label_project" not in sql
    assert "idx_graph_edges_src_rel" not in sql
    assert "CONSTRAINT graph_edges_natural_key" in sql
    assert "ON DELETE RESTRICT" in sql
    assert sql.count("WITH (fillfactor = 90)") == 2


def test_init_requires_dsn_or_connection_and_not_both() -> None:
    with pytest.raises(ValueError):
        PgGraphStore()
    with pytest.raises(ValueError):
        PgGraphStore(dsn="postgresql://hidden/never", connection=FakeConnection())


def test_upsert_node_uses_on_conflict_and_serializes_props() -> None:
    conn = FakeConnection()
    result = _store(conn).upsert_node(
        "n1", "PiFact", "proj", "sha256:" + "a" * 64, props={"k": "v"}, content_hash=None
    )
    assert result == "n1"
    assert len(conn.executed) == 1
    sql, params = conn.executed[0]
    assert "ON CONFLICT (node_id) DO UPDATE" in sql
    assert "updated_at = NOW()" in sql
    assert params[:5] == ("n1", "PiFact", "proj", "sha256:" + "a" * 64, None)
    assert json.loads(params[5]) == {"k": "v"}
    # Caller-owned injected connection: never committed or closed by the store.
    assert conn.commits == 0
    assert conn.closes == 0


def test_upsert_edge_uses_natural_key_conflict() -> None:
    conn = FakeConnection()
    _store(conn).upsert_edge("n1", "n2", "SUPPORTS", "proj", "sha256:" + "b" * 64, props=None)
    sql, params = conn.executed[0]
    assert "ON CONFLICT (src_id, rel_type, dst_id, project, version_key) DO UPDATE" in sql
    assert params[:5] == ("n1", "n2", "SUPPORTS", "proj", "sha256:" + "b" * 64)
    assert json.loads(params[5]) == {}


def test_batches_use_executemany_and_empty_is_noop() -> None:
    conn = FakeConnection()
    store = _store(conn)
    assert store.upsert_nodes_batch([]) == 0
    assert store.upsert_edges_batch([]) == 0
    assert conn.executed == []
    assert conn.executemany_calls == []

    assert (
        store.upsert_nodes_batch(
            [
                {"node_id": "n1", "label": "PiFact", "project": "p", "version_key": "", "props": {"a": 1}},
                {"node_id": "n2", "label": "PiEntity", "project": "p", "version_key": ""},
            ]
        )
        == 2
    )
    assert (
        store.upsert_edges_batch(
            [
                {
                    "src_id": "n1",
                    "dst_id": "n2",
                    "rel_type": "EVIDENCES",
                    "project": "p",
                    "version_key": "",
                    "props": {},
                }
            ]
        )
        == 1
    )
    assert len(conn.executemany_calls) == 2
    node_sql, node_params = conn.executemany_calls[0]
    assert "ON CONFLICT (node_id)" in node_sql
    assert len(node_params) == 2
    assert json.loads(node_params[0][5]) == {"a": 1}
    assert json.loads(node_params[1][5]) == {}
    edge_sql, edge_params = conn.executemany_calls[1]
    assert "ON CONFLICT (src_id, rel_type, dst_id, project, version_key)" in edge_sql
    assert len(edge_params) == 1


def _neighbor_row() -> dict:
    return {
        "neighbor_node_id": "n2",
        "neighbor_label": "PiFact",
        "neighbor_project": "proj",
        "neighbor_version_key": "sha256:" + "c" * 64,
        "neighbor_content_hash": None,
        "neighbor_props": {},
        "neighbor_updated_at": None,
        "edge_edge_id": 7,
        "edge_src_id": "n1",
        "edge_dst_id": "n2",
        "edge_rel_type": "SUPPORTS",
        "edge_project": "proj",
        "edge_version_key": "sha256:" + "c" * 64,
        "edge_props": {},
        "edge_updated_at": None,
    }


def test_neighbors_out_direction_and_filters() -> None:
    conn = FakeConnection(rows=[_neighbor_row()])
    result = _store(conn).neighbors(
        "n1", rel_types=["SUPPORTS"], direction="out", project="proj", version_key="sha256:" + "c" * 64
    )
    sql, params = conn.executed[0]
    assert "e.src_id = %s" in sql
    assert "e.dst_id = %s" not in sql
    assert "e.rel_type = ANY(%s)" in sql
    assert "e.project = %s" in sql
    assert "e.version_key = %s" in sql
    assert params[0] == "n1"
    assert ["SUPPORTS"] in params
    assert result["nodes"][0]["node_id"] == "n2"
    assert result["nodes"][0]["label"] == "PiFact"
    assert result["edges"][0]["edge_id"] == 7
    assert result["edges"][0]["rel_type"] == "SUPPORTS"


def test_neighbors_in_and_both_direction_sql() -> None:
    conn_in = FakeConnection(rows=[])
    _store(conn_in).neighbors(
        "n1", direction="in", project="proj", version_key="sha256:" + "c" * 64
    )
    sql, _ = conn_in.executed[0]
    assert "e.dst_id = %s" in sql
    assert "e.src_id = %s" not in sql

    conn_both = FakeConnection(rows=[])
    _store(conn_both).session_neighbors(
        "sess1",
        rel_types=["HAS_EVENT", "NEXT"],
        project="proj",
        version_key="sha256:" + "c" * 64,
    )
    sql, params = conn_both.executed[0]
    assert "(e.src_id = %s OR e.dst_id = %s)" in sql
    assert "CASE WHEN e.src_id = %s" in sql
    assert ["HAS_EVENT", "NEXT"] in params


def test_neighbors_invalid_direction_emits_no_sql() -> None:
    conn = FakeConnection()
    with pytest.raises(ValueError):
        _store(conn).neighbors(
            "n1", direction="sideways", project="proj", version_key="sha256:" + "c" * 64
        )
    assert conn.executed == []


def test_count_nodes_by_label() -> None:
    conn = FakeConnection(rows=[{"label": "PiEntity", "count": 2}, {"label": "PiFact", "count": 3}])
    result = _store(conn).count_nodes_by_label(project="proj", version_key="sha256:" + "d" * 64)
    sql, params = conn.executed[0]
    assert "GROUP BY label" in sql
    assert params == ("proj", "sha256:" + "d" * 64)
    assert result == {"PiEntity": 2, "PiFact": 3}


def test_execute_ddl_uses_schema_sql() -> None:
    conn = FakeConnection()
    _store(conn).execute_ddl()
    sql, _ = conn.executed[0]
    assert sql == PgGraphStore.schema_sql()


def test_errors_are_wrapped_without_leaking_raw_values() -> None:
    secret = "postgresql://user:topsecret@private-host/db raw-node-text"
    conn = FakeConnection(error=RuntimeError(secret))
    store = _store(conn)
    with pytest.raises(GraphStoreError) as excinfo:
        store.upsert_node("n1", "PiFact", "proj", "", props={"raw": "text"})
    message = str(excinfo.value)
    assert "topsecret" not in message
    assert "private-host" not in message
    assert "raw-node-text" not in message
    assert "n1" not in message
    assert secret not in message


def test_props_invalid_type_is_fail_closed() -> None:
    conn = FakeConnection()
    with pytest.raises(GraphStoreError):
        _store(conn).upsert_node("n1", "PiFact", "proj", "", props=123)
    assert conn.executed == []


_V = "sha256:" + "c" * 64


def test_upsert_conflicts_never_overwrite_scope_columns() -> None:
    conn = FakeConnection()
    store = _store(conn)
    store.upsert_node("n1", "PiFact", "proj-a", _V, props={"k": 1}, content_hash="h1")
    node_sql, _ = conn.executed[0]
    assert "content_hash = EXCLUDED.content_hash" in node_sql
    assert "props = EXCLUDED.props" in node_sql
    assert "label = EXCLUDED.label" not in node_sql
    assert "project = EXCLUDED.project" not in node_sql
    assert "version_key = EXCLUDED.version_key" not in node_sql

    store.upsert_edge("n1", "n2", "SUPPORTS", "proj-a", _V, props={})
    edge_sql, _ = conn.executed[1]
    assert "ON CONFLICT (src_id, rel_type, dst_id, project, version_key)" in edge_sql
    for col in ("src_id", "dst_id", "rel_type", "project", "version_key"):
        assert f"{col} = EXCLUDED.{col}" not in edge_sql
    assert "UNIQUE (src_id, rel_type, dst_id, project, version_key)" in PgGraphStore.schema_sql()


def test_scoped_reads_require_project_and_version_keywords() -> None:
    conn = FakeConnection()
    store = _store(conn)
    with pytest.raises(TypeError):
        store.neighbors("n1")  # type: ignore[call-arg]
    with pytest.raises(TypeError):
        store.session_neighbors("s1")  # type: ignore[call-arg]
    with pytest.raises(TypeError):
        store.count_nodes_by_label()  # type: ignore[call-arg]
    with pytest.raises(TypeError):
        store.neighbors("n1", allow_unversioned=True)  # type: ignore[call-arg]
    with pytest.raises(ValueError):
        store.neighbors("n1", project="proj", version_key=None)
    with pytest.raises(ValueError):
        store.count_nodes_by_label(project="proj", version_key="")
    assert conn.executed == []

    # Explicit unscoped/unversioned queries are the only unfiltered path.
    store.neighbors("n1", project=None, version_key=None, allow_unversioned=True)
    sql, _ = conn.executed[-1]
    assert "e.project = %s" not in sql
    store.count_nodes_by_label(project=None, version_key=None, allow_unversioned=True)
    sql, _ = conn.executed[-1]
    assert "WHERE" not in sql
    store.count_nodes_by_label(project="proj", version_key="", allow_unversioned=True)
    _, params = conn.executed[-1]
    assert params == ("proj", "")


def test_unserializable_props_are_wrapped_and_emit_no_sql() -> None:
    conn = FakeConnection()
    store = _store(conn)
    with pytest.raises(GraphStoreError):
        store.upsert_node("n1", "PiFact", "proj", _V, props={"bad": object()})
    with pytest.raises(GraphStoreError):
        store.upsert_edge("n1", "n2", "SUPPORTS", "proj", _V, props={"bad": {1, 2}})
    assert conn.executed == []


def test_non_mapping_rows_and_bad_count_are_graph_store_errors() -> None:
    conn = FakeConnection(rows=[("not-a-mapping",)])  # type: ignore[list-item]
    with pytest.raises(GraphStoreError):
        _store(conn).neighbors("n1", project="proj", version_key=_V)

    conn_count = FakeConnection(rows=[("not-a-mapping",)])  # type: ignore[list-item]
    with pytest.raises(GraphStoreError):
        _store(conn_count).count_nodes_by_label(project="proj", version_key=_V)

    conn_bad = FakeConnection(rows=[{"label": "PiFact", "count": "not-int"}])
    with pytest.raises(GraphStoreError):
        _store(conn_bad).count_nodes_by_label(project="proj", version_key=_V)
