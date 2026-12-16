"""Pure-logic tests for PgGraphStore (W1 spike).

No live PostgreSQL: a fake connection/cursor records every call and can
simulate node upsert state, so these tests run unconditionally (no DSN gate,
no skipif).
"""

from __future__ import annotations

import json

import pytest

from agent_knowledge.postgres_store.pg_graph_store import (
    GraphNodeIdentityConflictError,
    GraphStoreError,
    PgGraphStore,
)

_V = "sha256:" + "c" * 64
_IDENTITY_WHERE = (
    "WHERE graph_nodes.label = EXCLUDED.label "
    "AND graph_nodes.project = EXCLUDED.project "
    "AND graph_nodes.version_key = EXCLUDED.version_key"
)


def _normalized(sql: str) -> str:
    return " ".join(sql.split())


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

    def fetchone(self) -> object:
        queue = self._conn.fetchone_queue
        if queue:
            return queue.pop(0)
        if self._conn.nodes is not None and self._conn.executed:
            sql, params = self._conn.executed[-1]
            if "INSERT INTO graph_nodes" in sql and "ON CONFLICT (node_id)" in sql and params:
                return self._conn._simulate_node_upsert(params)  # type: ignore[arg-type]
        return None


class FakeConnection:
    def __init__(
        self,
        rows: list[dict] | None = None,
        error: Exception | None = None,
        fetchone_queue: list[object] | None = None,
        nodes: dict[str, dict] | None = None,
    ) -> None:
        self.rows = rows or []
        self.error = error
        self.fetchone_queue = fetchone_queue
        self.nodes = nodes
        self.executed: list[tuple[str, object]] = []
        self.executemany_calls: list[tuple[str, list]] = []
        self.commits = 0
        self.rollbacks = 0
        self.closes = 0

    def _simulate_node_upsert(self, params: tuple[object, ...]) -> dict[str, object]:
        """Mirror the guarded ON CONFLICT: wrong identity returns no row."""

        assert self.nodes is not None
        node_id, label, project, version_key, content_hash, props_text = params
        existing = self.nodes.get(str(node_id))
        if existing is not None:
            if (existing["label"], existing["project"], existing["version_key"]) != (
                label,
                project,
                version_key,
            ):
                return None
        self.nodes[str(node_id)] = {
            "label": label,
            "project": project,
            "version_key": version_key,
            "content_hash": content_hash,
            "props": props_text,
        }
        return {"node_id": node_id}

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


def _neighbor_row(edge_id: object = 7, node_id: str = "n2") -> dict:
    return {
        "neighbor_node_id": node_id,
        "neighbor_label": "PiFact",
        "neighbor_project": "proj",
        "neighbor_version_key": _V,
        "neighbor_content_hash": None,
        "neighbor_props": {},
        "neighbor_updated_at": None,
        "edge_edge_id": edge_id,
        "edge_src_id": "n1",
        "edge_dst_id": node_id,
        "edge_rel_type": "SUPPORTS",
        "edge_project": "proj",
        "edge_version_key": _V,
        "edge_props": {},
        "edge_updated_at": None,
    }


# -- schema ----------------------------------------------------------------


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
    assert "CONSTRAINT graph_nodes_scope_unique" in sql
    assert "UNIQUE (node_id, project, version_key)" in sql
    assert "CONSTRAINT graph_edges_src_scope_fkey" in sql
    assert "CONSTRAINT graph_edges_dst_scope_fkey" in sql
    assert "CONSTRAINT graph_edges_natural_key" in sql
    assert "UNIQUE (src_id, rel_type, dst_id, project, version_key)" in sql
    assert sql.count("WITH (fillfactor = 90)") == 2


def test_schema_enforces_strict_operational_scope_integrity() -> None:
    sql = PgGraphStore.schema_sql()
    assert "CHECK (version_key ~ '^sha256:[0-9a-f]{64}$')" in sql
    assert "version_key = ''" not in sql
    for check in ("CHECK (btrim(label) <> '')", "CHECK (btrim(rel_type) <> '')"):
        assert check in sql
    assert sql.count("CHECK (btrim(project) <> '')") == 2
    assert sql.count("CHECK (version_key ~ '^sha256:[0-9a-f]{64}$')") == 2
    assert "src_id TEXT NOT NULL REFERENCES" not in sql
    assert "dst_id TEXT NOT NULL REFERENCES" not in sql
    assert (
        "FOREIGN KEY (src_id, project, version_key) "
        "REFERENCES graph_nodes(node_id, project, version_key) ON DELETE RESTRICT" in sql
    )
    assert (
        "FOREIGN KEY (dst_id, project, version_key) "
        "REFERENCES graph_nodes(node_id, project, version_key) ON DELETE RESTRICT" in sql
    )
    assert sql.count("ON DELETE RESTRICT") == 2
    assert "strict SHA-256" in sql
    assert "migration staging" in sql


def test_init_requires_dsn_or_connection_and_not_both() -> None:
    with pytest.raises(ValueError):
        PgGraphStore()
    with pytest.raises(ValueError):
        PgGraphStore(dsn="postgresql://hidden/never", connection=FakeConnection())


# -- writes ----------------------------------------------------------------


def test_upsert_node_uses_guarded_on_conflict_and_serializes_props() -> None:
    conn = FakeConnection(fetchone_queue=[{"node_id": "n1"}])
    result = _store(conn).upsert_node(
        "n1", "PiFact", "proj", "sha256:" + "a" * 64, props={"k": "v"}, content_hash=None
    )
    assert result == "n1"
    assert conn.fetchone_queue == []
    assert len(conn.executed) == 1
    sql, params = conn.executed[0]
    assert "ON CONFLICT (node_id) DO UPDATE" in sql
    assert "updated_at = NOW()" in sql
    assert _IDENTITY_WHERE in _normalized(sql)
    assert "RETURNING node_id" in sql
    assert params[:5] == ("n1", "PiFact", "proj", "sha256:" + "a" * 64, None)
    assert json.loads(params[5]) == {"k": "v"}
    # Caller-owned injected connection: never committed or closed by the store.
    assert conn.commits == 0
    assert conn.closes == 0


def test_upsert_node_same_identity_updates_props_and_content_hash() -> None:
    conn = FakeConnection(
        nodes={
            "n1": {
                "label": "PiFact",
                "project": "proj",
                "version_key": _V,
                "content_hash": "old-hash",
                "props": '{"k": "old"}',
            }
        }
    )
    assert _store(conn).upsert_node(
        "n1", "PiFact", "proj", _V, props={"k": "new"}, content_hash="new-hash"
    ) == "n1"
    row = conn.nodes["n1"]
    assert row["content_hash"] == "new-hash"
    assert json.loads(row["props"]) == {"k": "new"}
    assert row["label"] == "PiFact"


@pytest.mark.parametrize(
    ("label", "project", "version_key"),
    [
        ("PiEntity", "proj", _V),
        ("PiFact", "other-proj", _V),
        ("PiFact", "proj", "sha256:" + "b" * 64),
    ],
)
def test_upsert_node_identity_conflict_does_not_overwrite_or_leak(
    label: str, project: str, version_key: str
) -> None:
    original = {
        "label": "PiFact",
        "project": "proj",
        "version_key": _V,
        "content_hash": "original-hash",
        "props": '{"k": "original"}',
    }
    conn = FakeConnection(nodes={"n1": dict(original)})
    with pytest.raises(GraphNodeIdentityConflictError) as excinfo:
        _store(conn).upsert_node(
            "n1", label, project, version_key, props={"secret": "value"}, content_hash="new-hash"
        )
    message = str(excinfo.value)
    assert message == "pg graph node identity conflict"
    for raw in (label, project, version_key, "n1", "secret", "value", "new-hash"):
        assert raw not in message
    assert conn.nodes["n1"] == original


def test_graph_node_identity_conflict_error_ignores_raw_arguments() -> None:
    error = GraphNodeIdentityConflictError("n1", project="private-project")
    assert str(error) == "pg graph node identity conflict"
    assert "private-project" not in str(error)


def test_upsert_node_returns_no_row_raises_identity_conflict() -> None:
    conn = FakeConnection(fetchone_queue=[None])
    with pytest.raises(GraphNodeIdentityConflictError):
        _store(conn).upsert_node("n1", "PiFact", "proj", _V)
    assert len(conn.executed) == 1


def test_upsert_edge_uses_natural_key_conflict() -> None:
    conn = FakeConnection()
    _store(conn).upsert_edge("n1", "n2", "SUPPORTS", "proj", "sha256:" + "b" * 64, props=None)
    sql, params = conn.executed[0]
    assert "ON CONFLICT (src_id, rel_type, dst_id, project, version_key) DO UPDATE" in sql
    assert params[:5] == ("n1", "n2", "SUPPORTS", "proj", "sha256:" + "b" * 64)
    assert json.loads(params[5]) == {}


def test_batches_use_scoped_node_unnest_and_executemany_for_edges() -> None:
    conn = FakeConnection(rows=[{"node_id": "n1"}, {"node_id": "n2"}])
    store = _store(conn)
    assert store.upsert_nodes_batch([]) == 0
    assert store.upsert_edges_batch([]) == 0
    assert conn.executed == []
    assert conn.executemany_calls == []

    assert (
        store.upsert_nodes_batch(
            [
                {"node_id": "n1", "label": "PiFact", "project": "p", "version_key": _V, "props": {"a": 1}},
                {"node_id": "n2", "label": "PiEntity", "project": "p", "version_key": _V},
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
                    "version_key": _V,
                    "props": {},
                }
            ]
        )
        == 1
    )
    assert len(conn.executed) == 1
    node_sql, node_params = conn.executed[0]
    assert "FROM unnest(" in node_sql
    assert "AS u(node_id, label, project, version_key, content_hash, props)" in node_sql
    assert _IDENTITY_WHERE in _normalized(node_sql)
    assert "RETURNING node_id" in node_sql
    assert len(node_params) == 6
    assert node_params[0] == ["n1", "n2"]
    assert node_params[3] == [_V, _V]
    assert json.loads(node_params[5][0]) == {"a": 1}
    assert json.loads(node_params[5][1]) == {}
    assert len(conn.executemany_calls) == 1
    edge_sql, edge_params = conn.executemany_calls[0]
    assert "ON CONFLICT (src_id, rel_type, dst_id, project, version_key)" in edge_sql
    assert len(edge_params) == 1


def test_upsert_nodes_batch_intra_batch_conflict_rejects_before_sql() -> None:
    conn = FakeConnection()
    rows = [
        {"node_id": "n1", "label": "PiFact", "project": "p", "version_key": _V},
        {"node_id": "n1", "label": "PiEntity", "project": "p", "version_key": _V},
    ]
    with pytest.raises(GraphNodeIdentityConflictError) as excinfo:
        _store(conn).upsert_nodes_batch(rows)
    assert str(excinfo.value) == "pg graph node identity conflict"
    assert conn.executed == []
    assert conn.executemany_calls == []


def test_upsert_nodes_batch_duplicate_identities_folded_to_last_row() -> None:
    conn = FakeConnection(rows=[{"node_id": "n1"}])
    result = _store(conn).upsert_nodes_batch(
        [
            {"node_id": "n1", "label": "PiFact", "project": "p", "version_key": _V, "props": {"n": 1}},
            {"node_id": "n1", "label": "PiFact", "project": "p", "version_key": _V, "props": {"n": 2}},
        ]
    )
    assert result == 2
    _, params = conn.executed[0]
    assert [len(group) for group in params] == [1, 1, 1, 1, 1, 1]
    assert json.loads(params[5][0]) == {"n": 2}


def test_upsert_nodes_batch_short_return_raises_identity_conflict() -> None:
    conn = FakeConnection(rows=[])
    with pytest.raises(GraphNodeIdentityConflictError) as excinfo:
        _store(conn).upsert_nodes_batch(
            [{"node_id": "n1", "label": "PiFact", "project": "p", "version_key": _V}]
        )
    assert str(excinfo.value) == "pg graph node identity conflict"
    assert len(conn.executed) == 1


def test_upsert_nodes_batch_conflict_rolls_back_owned_connection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = FakeConnection(rows=[])
    store = PgGraphStore(dsn="postgresql://hidden/test")
    monkeypatch.setattr(store, "_open_connection", lambda: conn)
    with pytest.raises(GraphNodeIdentityConflictError) as excinfo:
        store.upsert_nodes_batch(
            [
                {"node_id": "n1", "label": "PiFact", "project": "p", "version_key": _V},
                {"node_id": "n2", "label": "PiEntity", "project": "p", "version_key": _V},
            ]
        )
    assert str(excinfo.value) == "pg graph node identity conflict"
    assert len(conn.executed) == 1
    assert conn.rollbacks == 1
    assert conn.commits == 0
    assert conn.closes == 1


# -- scoped neighbours -----------------------------------------------------


def test_neighbors_out_direction_and_filters() -> None:
    conn = FakeConnection(rows=[_neighbor_row()])
    result = _store(conn).neighbors(
        "n1", rel_types=["SUPPORTS"], direction="out", project="proj", version_key=_V
    )
    sql, params = conn.executed[0]
    assert "e.src_id = %s" in sql
    assert "e.dst_id = %s" not in sql
    assert "e.rel_type = ANY(%s)" in sql
    assert "e.project = %s" in sql
    assert "e.version_key = %s" in sql
    assert "UNION ALL" not in sql
    assert params[0] == "n1"
    assert ["SUPPORTS"] in params
    assert result["nodes"][0]["node_id"] == "n2"
    assert result["nodes"][0]["label"] == "PiFact"
    assert result["edges"][0]["edge_id"] == 7
    assert result["edges"][0]["rel_type"] == "SUPPORTS"


def test_neighbors_anchor_and_neighbor_join_on_scope_equality() -> None:
    conn_out = FakeConnection()
    _store(conn_out).neighbors("n1", direction="out", project="proj", version_key=_V)
    sql_out, _ = conn_out.executed[0]
    assert (
        "JOIN graph_nodes anchor ON anchor.node_id = e.src_id "
        "AND anchor.project = e.project AND anchor.version_key = e.version_key" in sql_out
    )
    assert (
        "JOIN graph_nodes n ON n.node_id = e.dst_id "
        "AND n.project = e.project AND n.version_key = e.version_key" in sql_out
    )

    conn_in = FakeConnection()
    _store(conn_in).neighbors("n1", direction="in", project="proj", version_key=_V)
    sql_in, _ = conn_in.executed[0]
    assert "anchor.node_id = e.dst_id" in sql_in
    assert "n.node_id = e.src_id" in sql_in
    assert "anchor.project = e.project AND anchor.version_key = e.version_key" in sql_in
    assert "n.project = e.project AND n.version_key = e.version_key" in sql_in
    assert "e.dst_id = %s" in sql_in
    assert "e.src_id = %s" not in sql_in


def test_neighbors_both_uses_union_all_with_two_scoped_branches() -> None:
    conn = FakeConnection()
    _store(conn).neighbors(
        "n1", direction="both", rel_types=["HAS_EVENT", "NEXT"], project="proj", version_key=_V
    )
    sql, params = conn.executed[0]
    assert sql.count("SELECT") == 2
    assert " UNION ALL " in sql
    assert sql.count("JOIN graph_nodes anchor ON") == 2
    assert sql.count("JOIN graph_nodes n ON") == 2
    assert sql.count("anchor.project = e.project AND anchor.version_key = e.version_key") == 2
    assert sql.count("n.project = e.project AND n.version_key = e.version_key") == 2
    assert params.count("n1") == 2
    assert params.count(["HAS_EVENT", "NEXT"]) == 2
    assert params.count("proj") == 2
    assert params.count(_V) == 2


def test_session_neighbors_requires_pisession_anchor_in_both_directions() -> None:
    conn = FakeConnection(rows=[_neighbor_row()])
    result = _store(conn).session_neighbors(
        "sess1", rel_types=["HAS_EVENT", "NEXT"], project="proj", version_key=_V
    )
    sql, params = conn.executed[0]
    assert " UNION ALL " in sql
    assert sql.count("anchor.label = %s") == 2
    assert params.count("PiSession") == 2
    assert params.count("sess1") == 2
    assert result["nodes"][0]["node_id"] == "n2"


def test_neighbors_self_loop_edges_deduplicated() -> None:
    conn = FakeConnection(rows=[_neighbor_row(node_id="n1"), _neighbor_row(node_id="n1")])
    result = _store(conn).neighbors("n1", project="proj", version_key=_V, direction="both")
    assert len(result["nodes"]) == 1
    assert len(result["edges"]) == 1


def test_neighbors_edge_dedup_without_edge_id_uses_natural_key() -> None:
    row = _neighbor_row(edge_id=None)
    conn = FakeConnection(rows=[row, dict(row)])
    result = _store(conn).neighbors("n1", project="proj", version_key=_V, direction="both")
    assert len(result["edges"]) == 1
    assert result["edges"][0]["src_id"] == "n1"
    assert result["edges"][0]["rel_type"] == "SUPPORTS"


def test_neighbors_invalid_direction_emits_no_sql() -> None:
    conn = FakeConnection()
    with pytest.raises(ValueError):
        _store(conn).neighbors(
            "n1", direction="sideways", project="proj", version_key=_V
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
        store.upsert_node("n1", "PiFact", "proj", _V, props={"raw": "text"})
    message = str(excinfo.value)
    assert "topsecret" not in message
    assert "private-host" not in message
    assert "raw-node-text" not in message
    assert "n1" not in message
    assert secret not in message


def test_props_invalid_type_is_fail_closed() -> None:
    conn = FakeConnection()
    with pytest.raises(GraphStoreError):
        _store(conn).upsert_node("n1", "PiFact", "proj", _V, props=123)
    assert conn.executed == []


def test_upsert_conflicts_never_overwrite_scope_columns() -> None:
    conn = FakeConnection(fetchone_queue=[{"node_id": "n1"}])
    store = _store(conn)
    store.upsert_node("n1", "PiFact", "proj-a", _V, props={"k": 1}, content_hash="h1")
    node_sql, _ = conn.executed[0]
    assert "content_hash = EXCLUDED.content_hash" in node_sql
    assert "props = EXCLUDED.props" in node_sql
    set_block = node_sql.split("DO UPDATE SET", 1)[1].split("WHERE", 1)[0]
    for col in ("label", "project", "version_key"):
        assert f"{col} = EXCLUDED.{col}" not in set_block
    assert _IDENTITY_WHERE in _normalized(node_sql)

    store.upsert_edge("n1", "n2", "SUPPORTS", "proj-a", _V, props={})
    edge_sql, _ = conn.executed[1]
    assert "ON CONFLICT (src_id, rel_type, dst_id, project, version_key)" in edge_sql
    for col in ("src_id", "dst_id", "rel_type", "project", "version_key"):
        assert f"{col} = EXCLUDED.{col}" not in edge_sql
    assert "UNIQUE (src_id, rel_type, dst_id, project, version_key)" in PgGraphStore.schema_sql()


# -- P0-3 strict validation and admin separation ---------------------------


@pytest.mark.parametrize("bad_project", [None, "", "   "])
@pytest.mark.parametrize("api", ["node", "edge", "nodes_batch", "edges_batch"])
def test_writes_reject_missing_or_blank_project(bad_project: object, api: str) -> None:
    conn = FakeConnection()
    store = _store(conn)
    with pytest.raises(ValueError, match="project must be a non-empty string"):
        if api == "node":
            store.upsert_node("n1", "PiFact", bad_project, _V)  # type: ignore[arg-type]
        elif api == "edge":
            store.upsert_edge("n1", "n2", "SUPPORTS", bad_project, _V)  # type: ignore[arg-type]
        elif api == "nodes_batch":
            store.upsert_nodes_batch(
                [{"node_id": "n1", "label": "PiFact", "project": bad_project, "version_key": _V}]
            )
        else:
            store.upsert_edges_batch(
                [
                    {
                        "src_id": "n1",
                        "dst_id": "n2",
                        "rel_type": "SUPPORTS",
                        "project": bad_project,
                        "version_key": _V,
                    }
                ]
            )
    assert conn.executed == []
    assert conn.executemany_calls == []


@pytest.mark.parametrize("bad_version_key", [None, "", "sha256:" + "z" * 64, "raw-value"])
@pytest.mark.parametrize("api", ["node", "edge", "nodes_batch", "edges_batch"])
def test_writes_reject_non_sha256_version_key(bad_version_key: object, api: str) -> None:
    conn = FakeConnection()
    store = _store(conn)
    with pytest.raises(ValueError, match="version_key must match sha256:<64hex>"):
        if api == "node":
            store.upsert_node("n1", "PiFact", "proj", bad_version_key)  # type: ignore[arg-type]
        elif api == "edge":
            store.upsert_edge("n1", "n2", "SUPPORTS", "proj", bad_version_key)  # type: ignore[arg-type]
        elif api == "nodes_batch":
            store.upsert_nodes_batch(
                [{"node_id": "n1", "label": "PiFact", "project": "proj", "version_key": bad_version_key}]
            )
        else:
            store.upsert_edges_batch(
                [
                    {
                        "src_id": "n1",
                        "dst_id": "n2",
                        "rel_type": "SUPPORTS",
                        "project": "proj",
                        "version_key": bad_version_key,
                    }
                ]
            )
    assert conn.executed == []
    assert conn.executemany_calls == []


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

    # allow_unversioned widens only the version_key form, never project/None.
    store.neighbors("n1", project="proj", version_key="", allow_unversioned=True)
    sql, params = conn.executed[-1]
    assert "e.project = %s" in sql
    assert "e.version_key = %s" in sql
    assert params[-2:] == ("proj", "")
    store.count_nodes_by_label(project="proj", version_key="", allow_unversioned=True)
    _, params = conn.executed[-1]
    assert params == ("proj", "")


@pytest.mark.parametrize("api", ["neighbors", "session_neighbors", "count_nodes_by_label"])
@pytest.mark.parametrize("bad_project", [None, "", "   "])
def test_allow_unversioned_never_relaxes_project(api: str, bad_project: object) -> None:
    conn = FakeConnection()
    store = _store(conn)
    with pytest.raises(ValueError, match="project must be a non-empty string"):
        if api == "count_nodes_by_label":
            store.count_nodes_by_label(
                project=bad_project, version_key="", allow_unversioned=True  # type: ignore[arg-type]
            )
        elif api == "neighbors":
            store.neighbors(
                "n1", project=bad_project, version_key="", allow_unversioned=True  # type: ignore[arg-type]
            )
        else:
            store.session_neighbors(
                "s1", project=bad_project, version_key="", allow_unversioned=True  # type: ignore[arg-type]
            )
    assert conn.executed == []


@pytest.mark.parametrize("api", ["neighbors", "session_neighbors", "count_nodes_by_label"])
def test_allow_unversioned_never_accepts_none_version_key(api: str) -> None:
    conn = FakeConnection()
    store = _store(conn)
    with pytest.raises(ValueError, match="version_key must not be None"):
        if api == "count_nodes_by_label":
            store.count_nodes_by_label(project="proj", version_key=None, allow_unversioned=True)
        elif api == "neighbors":
            store.neighbors("n1", project="proj", version_key=None, allow_unversioned=True)
        else:
            store.session_neighbors("s1", project="proj", version_key=None, allow_unversioned=True)
    assert conn.executed == []


def test_admin_count_nodes_by_label_allows_optional_scope() -> None:
    conn = FakeConnection()
    store = _store(conn)
    assert store.admin_count_nodes_by_label() == {}
    sql, params = conn.executed[-1]
    assert "WHERE" not in sql
    assert params == ()
    assert store.admin_count_nodes_by_label(project="proj", version_key=_V) == {}
    sql, params = conn.executed[-1]
    assert "WHERE project = %s AND version_key = %s" in sql
    assert params == ("proj", _V)
    assert store.admin_count_nodes_by_label(project="proj", version_key="") == {}
    _, params = conn.executed[-1]
    assert params == ("proj", "")


def test_admin_count_nodes_by_label_rejects_invalid_supplied_scope() -> None:
    conn = FakeConnection()
    store = _store(conn)
    with pytest.raises(ValueError, match="project must be a non-empty string"):
        store.admin_count_nodes_by_label(project="")
    with pytest.raises(ValueError, match="version_key must match sha256:<64hex> or be empty"):
        store.admin_count_nodes_by_label(version_key="bad-key")
    assert conn.executed == []


def test_admin_neighbors_allows_optional_scope() -> None:
    conn = FakeConnection(rows=[_neighbor_row()])
    result = _store(conn).admin_neighbors("n1")
    sql, params = conn.executed[-1]
    assert "JOIN graph_nodes anchor ON" in sql
    assert "anchor.project = e.project AND anchor.version_key = e.version_key" in sql
    assert "n.project = e.project AND n.version_key = e.version_key" in sql
    assert "e.project = %s" not in sql
    assert "e.version_key = %s" not in sql
    assert params == ("n1",)
    assert result["edges"][0]["edge_id"] == 7


def test_admin_neighbors_rejects_invalid_supplied_scope() -> None:
    conn = FakeConnection()
    store = _store(conn)
    with pytest.raises(ValueError, match="project must be a non-empty string"):
        store.admin_neighbors("n1", project="   ")
    with pytest.raises(ValueError, match="version_key must match sha256:<64hex> or be empty"):
        store.admin_neighbors("n1", version_key="not-a-key")
    assert conn.executed == []


def test_unserializable_props_are_wrapped_and_emit_no_sql() -> None:
    conn = FakeConnection()
    store = _store(conn)
    with pytest.raises(GraphStoreError):
        store.upsert_node("n1", "PiFact", "proj", _V, props={"bad": object()})
    with pytest.raises(GraphStoreError):
        store.upsert_edge("n1", "n2", "SUPPORTS", "proj", _V, props={"bad": {1, 2}})
    with pytest.raises(GraphStoreError):
        store.upsert_nodes_batch(
            [{"node_id": "n1", "label": "PiFact", "project": "proj", "version_key": _V, "props": {"bad": {3, 4}}}]
        )
    assert conn.executed == []
    assert conn.executemany_calls == []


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

    conn_admin_bad = FakeConnection(rows=[("not-a-mapping",)])  # type: ignore[list-item]
    with pytest.raises(GraphStoreError):
        _store(conn_admin_bad).admin_count_nodes_by_label()
