"""Opt-in pg graph embedding matching tests with fake DB and embeddings."""

from __future__ import annotations

import json
from contextlib import contextmanager
from typing import Any, Callable, Iterator, Sequence

import pytest

import agent_knowledge.rag_ingress.embedding_provider as embedding_provider_module
from agent_knowledge.evaluation.core import EvaluationError
from agent_knowledge.evaluation.pg_graph_adapter import (
    HIT_FIELDS,
    PG_GRAPH_MATCH_MODE_ENV,
    PgGraphSearchAdapter,
    _embedding_text,
    build_pg_graph_search_adapter_from_env,
)
from agent_knowledge.postgres_store.pg_graph_store import (
    GraphNodeIdentityConflictError,
    GraphStoreError,
    PgGraphStore,
)

_V = "sha256:" + "e" * 64
_PROJECT = "proj"
_BRAIN_ID = "/project/proj"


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

    def fetchall(self) -> list[Any]:
        return list(self._conn.rows)


class FakeConnection:
    def __init__(self, rows: list[Any] | None = None, error: Exception | None = None) -> None:
        self.rows = rows or []
        self.error = error
        self.executed: list[tuple[str, object]] = []

    def cursor(self) -> FakeCursor:
        return FakeCursor(self)


class FakeEmbeddingStore:
    """Adapter용 in-memory scoped graph read surface."""

    def __init__(
        self,
        rows: list[dict[str, Any]],
        *,
        edges: list[dict[str, str]] | None = None,
    ) -> None:
        self.rows = list(rows)
        self.edges = list(edges or [])
        self.embedding_node_limits: list[int] = []
        self.embedding_node_labels: list[list[str]] = []
        self.rank_calls: list[tuple[tuple[float, ...], tuple[tuple[float, ...], ...], int]] = []
        self.edges_between_calls: list[list[str]] = []
        self.in_transaction = False

    @contextmanager
    def transaction(self) -> Iterator[object]:
        assert not self.in_transaction
        self.in_transaction = True
        try:
            yield object()
        finally:
            self.in_transaction = False

    def count_nodes_by_version_key(self, *, project: str, conn: object) -> dict[str, int]:
        assert project == _PROJECT
        return {_V: len(self.rows)}

    def embedding_nodes(
        self,
        *,
        project: str,
        version_key: str,
        labels: Sequence[str],
        limit: int,
        conn: object,
    ) -> list[dict[str, Any]]:
        assert (project, version_key) == (_PROJECT, _V)
        self.embedding_node_limits.append(limit)
        self.embedding_node_labels.append(list(labels))
        return self.rows[:limit]

    def rank_embeddings(
        self,
        query_vector: Sequence[float],
        vectors: Sequence[Sequence[float]],
        *,
        limit: int,
        conn: object,
    ) -> list[dict[str, Any]]:
        copied_vectors = tuple(tuple(float(value) for value in vector) for vector in vectors)
        copied_query = tuple(float(value) for value in query_vector)
        self.rank_calls.append((copied_query, copied_vectors, limit))
        ranked = []
        for ordinal, vector in enumerate(copied_vectors, start=1):
            score = sum(left * right for left, right in zip(copied_query, vector))
            if score > 0:
                ranked.append({"ordinal": ordinal, "score": score})
        ranked.sort(key=lambda row: (-row["score"], row["ordinal"]))
        return ranked[:limit]

    def neighbors(self, *args: object, **kwargs: object) -> dict[str, list[dict[str, Any]]]:
        return {"nodes": [], "edges": []}

    def edges_between_nodes(
        self,
        node_ids: Sequence[str],
        *,
        project: str,
        version_key: str,
        conn: object,
    ) -> list[dict[str, str]]:
        assert (project, version_key) == (_PROJECT, _V)
        wanted = set(node_ids)
        self.edges_between_calls.append(list(node_ids))
        return [
            edge
            for edge in self.edges
            if edge["src_id"] in wanted and edge["dst_id"] in wanted
        ]


class FakeEmbed:
    def __init__(self, fn: Callable[[str], Sequence[float]]) -> None:
        self._fn = fn
        self.calls: list[str] = []

    def __call__(self, text: str) -> Sequence[float]:
        self.calls.append(text)
        return self._fn(text)


def _entity(node_id: str, name: str, summary: str, **extra_props: Any) -> dict[str, Any]:
    props = {"name": name, "summary": summary, **extra_props}
    return {
        "node_id": node_id,
        "label": "PiEntity",
        "project": _PROJECT,
        "version_key": _V,
        "props": props,
    }


def _semantic_vector(text: str) -> Sequence[float]:
    if text in {"car", "automobile\nroad transport"}:
        return (2.0, 0.0)
    if text == "banana\nyellow fruit":
        return (0.0, 3.0)
    return (0.0, 1.0)


def _adapter(
    rows: list[dict[str, Any]],
    embed: Callable[[str], Sequence[float]],
    *,
    edges: list[dict[str, str]] | None = None,
) -> tuple[PgGraphSearchAdapter, FakeEmbeddingStore]:
    store = FakeEmbeddingStore(rows, edges=edges)
    return PgGraphSearchAdapter(store, version_key=_V, embed=embed), store  # type: ignore[arg-type]


# -- PgGraphStore SQL/parameter shape ---------------------------------------


def test_embedding_nodes_sql_binds_scope_labels_and_cap() -> None:
    conn = FakeConnection(
        rows=[("node-a", "PiEntity", _PROJECT, _V, {"name": "kept"})]
    )
    result = PgGraphStore(connection=conn).embedding_nodes(
        project=_PROJECT,
        version_key=_V,
        labels=("PiEntity", "PiFact"),
        limit=999,
    )
    sql, params = conn.executed[0]
    assert "SELECT node_id, label, project, version_key, props" in sql
    assert "WHERE project = %s AND version_key = %s AND label = ANY(%s::text[])" in _normalized(sql)
    assert "ORDER BY node_id" in sql
    assert params == (_PROJECT, _V, ["PiEntity", "PiFact"], 513)
    assert result == [
        {
            "node_id": "node-a",
            "label": "PiEntity",
            "project": _PROJECT,
            "version_key": _V,
            "props": {"name": "kept"},
        }
    ]


def test_embedding_nodes_reject_foreign_scope_without_leaking_values() -> None:
    conn = FakeConnection(
        rows=[{"node_id": "node-a", "label": "PiEntity", "project": "other", "version_key": _V, "props": {}}]
    )
    with pytest.raises(GraphNodeIdentityConflictError) as excinfo:
        PgGraphStore(connection=conn).embedding_nodes(
            project=_PROJECT,
            version_key=_V,
            labels=("PiEntity",),
            limit=10,
        )
    assert str(excinfo.value) == "pg graph node identity conflict"
    assert "other" not in str(excinfo.value)


def test_rank_embeddings_sql_uses_transient_vectors_and_ordinal_tiebreak() -> None:
    conn = FakeConnection(rows=[(2, 0.75)])
    result = PgGraphStore(connection=conn).rank_embeddings(
        (0.6, 0.8),
        ((1.0, 0.0), (0.6, 0.8)),
        limit=7,
    )
    sql, params = conn.executed[0]
    assert "value::vector <=> %s::vector" in sql
    assert "unnest(%s::text[]) WITH ORDINALITY AS candidates(value, ordinal)" in _normalized(sql)
    assert "WHERE score > 0" in sql
    assert "ORDER BY score DESC, ordinal" in sql
    assert params == (
        json.dumps((0.6, 0.8), allow_nan=False),
        [json.dumps((1.0, 0.0), allow_nan=False), json.dumps((0.6, 0.8), allow_nan=False)],
        7,
    )
    assert result == [{"ordinal": 2, "score": 0.75}]

    conn_empty = FakeConnection()
    assert PgGraphStore(connection=conn_empty).rank_embeddings((1.0,), (), limit=7) == []
    assert conn_empty.executed == []


def test_edges_between_nodes_sql_binds_same_ids_for_both_endpoints() -> None:
    conn = FakeConnection(rows=[("node-a", "node-b", "SUPPORTS")])
    result = PgGraphStore(connection=conn).edges_between_nodes(
        ("node-a", "node-b"), project=_PROJECT, version_key=_V
    )
    sql, params = conn.executed[0]
    assert "FROM graph_edges" in sql
    assert "src_id = ANY(%s::text[]) AND dst_id = ANY(%s::text[])" in _normalized(sql)
    assert "ORDER BY src_id, dst_id, rel_type" in sql
    assert params == (_PROJECT, _V, ["node-a", "node-b"], ["node-a", "node-b"])
    assert result == [{"src_id": "node-a", "dst_id": "node-b", "rel_type": "SUPPORTS"}]

    conn_empty = FakeConnection()
    assert PgGraphStore(connection=conn_empty).edges_between_nodes(
        (), project=_PROJECT, version_key=_V
    ) == []
    assert conn_empty.executed == []


def test_embedding_read_errors_are_content_free() -> None:
    secret = "raw store failure with synthetic credential material"
    conn = FakeConnection(error=RuntimeError(secret))
    with pytest.raises(GraphStoreError) as excinfo:
        PgGraphStore(connection=conn).edges_between_nodes(
            ("node-a",), project=_PROJECT, version_key=_V
        )
    assert str(excinfo.value) == "pg graph store operation failed"
    assert secret not in str(excinfo.value)


# -- Adapter semantic matching ----------------------------------------------


def test_embedding_mode_matches_semantic_synonym_and_discards_orthogonal_candidates() -> None:
    embed = FakeEmbed(_semantic_vector)
    rows = [
        _entity(
            "node-car",
            "automobile",
            "road transport",
            raw_event="not semantic input",
            unknown_field="not semantic input",
        ),
        _entity("node-fruit", "banana", "yellow fruit"),
    ]
    adapter, store = _adapter(rows, embed)

    hits = adapter.search("car", _BRAIN_ID, 5)

    assert [hit["memory_id"] for hit in hits] == ["pggraph:node-car"]
    assert hits[0]["score"] == 1.0
    assert set(hits[0]) == set(HIT_FIELDS)
    assert store.embedding_node_limits == [513]
    assert store.embedding_node_labels == [["PiEntity", "PiFact"]]
    query_vector, vectors, rank_limit = store.rank_calls[0]
    assert rank_limit == 50
    assert len(query_vector) == 2
    assert len(vectors) == 2
    assert embed.calls[0] == "car"
    assert embed.calls[1:] == ["automobile\nroad transport", "banana\nyellow fruit"]

    diagnostics = adapter.diagnostics()
    assert diagnostics["match_mode"] == "embedding"
    assert diagnostics["embedding_candidate_cap"] == 512
    assert diagnostics["embedding_candidate_truncated_queries"] == 0
    assert diagnostics["candidates"]["max"] == 2


def test_embedding_ties_are_deterministic() -> None:
    embed = FakeEmbed(lambda text: (1.0, 0.0))
    rows = [
        _entity("node-b", "same", "meaning"),
        _entity("node-a", "same", "meaning"),
    ]
    adapter, _store = _adapter(rows, embed)

    first = adapter.search("query", _BRAIN_ID, 2)
    second = adapter.search("query", _BRAIN_ID, 2)

    assert first == second
    assert [hit["memory_id"] for hit in first] == ["pggraph:node-a", "pggraph:node-b"]


def test_node_embeddings_are_cached_but_query_is_reembedded() -> None:
    embed = FakeEmbed(_semantic_vector)
    rows = [_entity("node-car", "automobile", "road transport")]
    adapter, _store = _adapter(rows, embed)

    adapter.search("car", _BRAIN_ID, 3)
    adapter.search("car", _BRAIN_ID, 3)

    assert embed.calls.count("car") == 2
    assert embed.calls.count("automobile\nroad transport") == 1


def test_embedding_transport_runs_outside_graph_transaction() -> None:
    def embed(text: str) -> Sequence[float]:
        assert not store.in_transaction
        return _semantic_vector(text)

    adapter, store = _adapter([_entity("node-car", "automobile", "road transport")], embed)
    assert adapter.search("car", _BRAIN_ID, 1)[0]["score"] == 1.0


def test_wrong_embedding_dimensions_fail_without_values() -> None:
    def wrong_dimensions(text: str) -> Sequence[float]:
        return (1.0, 0.0) if text == "car" else (1.0, 0.0, 0.0)

    embed = FakeEmbed(wrong_dimensions)
    adapter, _store = _adapter([_entity("node-car", "automobile", "road transport")], embed)

    with pytest.raises(EvaluationError) as excinfo:
        adapter.search("car", _BRAIN_ID, 3)
    assert str(excinfo.value) == "pg graph embedding dimensions do not match"
    assert "automobile" not in str(excinfo.value)


def test_secret_shaped_query_fails_before_embedding_and_is_content_free() -> None:
    secret_query = "password=synthetic-secret-value"
    embed = FakeEmbed(_semantic_vector)
    adapter, _store = _adapter([_entity("node-car", "automobile", "road transport")], embed)

    with pytest.raises(EvaluationError) as excinfo:
        adapter.search(secret_query, _BRAIN_ID, 3)

    assert str(excinfo.value) == "pg graph lane search failed"
    assert secret_query not in str(excinfo.value)
    assert embed.calls == []


def test_candidate_cap_and_truncation_are_observable_only_as_aggregates() -> None:
    embed = FakeEmbed(lambda text: (1.0, 0.0))
    rows = [
        _entity(f"node-{index:03d}", f"concept{index:03d}", "semantic")
        for index in range(513)
    ]
    adapter, store = _adapter(rows, embed)

    hits = adapter.search("query", _BRAIN_ID, 3)

    assert len(hits) == 3
    assert store.embedding_node_limits == [513]
    diagnostics = adapter.diagnostics()
    assert diagnostics["embedding_candidate_cap"] == 512
    assert diagnostics["embedding_candidate_truncated_queries"] == 1
    assert diagnostics["candidates"]["max"] == 512
    diagnostic_text = json.dumps(diagnostics, sort_keys=True)
    assert "concept" not in diagnostic_text
    assert "node-" not in diagnostic_text
    assert _V not in diagnostic_text


def test_embedding_text_uses_only_allowlisted_semantic_props_and_strips_identifiers() -> None:
    identifier = "sha256:" + "a" * 64
    row = {
        "label": "PiFact",
        "props": json.dumps(
            {
                "fact_text": f"alpha {identifier} omega",
                "predicate": "supports",
                "raw_event": "excluded",
                "episode": "excluded",
            }
        ),
    }
    text = _embedding_text(row)
    assert "alpha" in text
    assert "omega" in text
    assert "supports" in text
    assert identifier not in text
    assert "excluded" not in text
    assert _embedding_text({"label": "PiEvent", "props": {"name": "excluded"}}) == ""


def test_relation_evidence_is_opt_in_and_contains_only_labels_and_hit_edges() -> None:
    embed = FakeEmbed(lambda text: (1.0, 0.0))
    rows = [
        _entity("node-a", "same", "meaning"),
        _entity("node-b", "same", "meaning"),
    ]
    edges = [
        {"src_id": "node-a", "dst_id": "node-b", "rel_type": "SUPPORTS"},
        {"src_id": "node-a", "dst_id": "outside", "rel_type": "EXCLUDED"},
    ]
    adapter, store = _adapter(rows, embed, edges=edges)

    plain = adapter.search("query", _BRAIN_ID, 2)
    evidenced = adapter.search("query", _BRAIN_ID, 2, include_relations=True)

    assert all(set(hit) == set(HIT_FIELDS) for hit in plain)
    assert HIT_FIELDS == ("memory_id", "score", "source", "summary")
    assert all("_graph_label" in hit and "_graph_edges" in hit for hit in evidenced)
    assert evidenced[0]["_graph_label"] == "PiEntity"
    assert evidenced[0]["_graph_edges"] == (("SUPPORTS", "pggraph:node-b"),)
    assert evidenced[1]["_graph_edges"] == ()
    assert store.edges_between_calls[-1] == ["node-a", "node-b"]


# -- env factory -------------------------------------------------------------


def test_factory_defaults_to_keyword_without_embedding_provider(monkeypatch: pytest.MonkeyPatch) -> None:
    def forbidden_builder(**kwargs: object) -> object:
        raise AssertionError("embedding provider must not be built")

    monkeypatch.setattr(
        embedding_provider_module, "build_openai_embedding_provider", forbidden_builder
    )
    adapter = build_pg_graph_search_adapter_from_env(object(), version_key=_V, environ={})  # type: ignore[arg-type]
    assert isinstance(adapter, PgGraphSearchAdapter)
    assert "match_mode" not in adapter.diagnostics()


def test_factory_rejects_invalid_mode_before_provider_or_store_work(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def forbidden_builder(**kwargs: object) -> object:
        raise AssertionError("embedding provider must not be built")

    monkeypatch.setattr(
        embedding_provider_module, "build_openai_embedding_provider", forbidden_builder
    )
    with pytest.raises(EvaluationError) as excinfo:
        build_pg_graph_search_adapter_from_env(
            object(),  # type: ignore[arg-type]
            version_key=_V,
            environ={PG_GRAPH_MATCH_MODE_ENV: "unexpected"},
        )
    assert str(excinfo.value) == "pg graph match mode must be keyword or embedding"


@pytest.mark.parametrize("extra_env", [{}, {"OPENAI_BASE_URL": "https://llm.invalid"}])
def test_factory_requires_embedding_base_url_without_provider_or_http(
    monkeypatch: pytest.MonkeyPatch,
    extra_env: dict[str, str],
) -> None:
    def forbidden_builder(**kwargs: object) -> object:
        raise AssertionError("embedding provider must not be built")

    monkeypatch.setattr(
        embedding_provider_module, "build_openai_embedding_provider", forbidden_builder
    )
    with pytest.raises(EvaluationError) as excinfo:
        build_pg_graph_search_adapter_from_env(
            object(),  # type: ignore[arg-type]
            version_key=_V,
            environ={PG_GRAPH_MATCH_MODE_ENV: "embedding", **extra_env},
        )
    assert str(excinfo.value) == "pg graph embedding requires a configured embedding endpoint"


def test_factory_embedding_mode_uses_monkeypatched_provider(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class Provider:
        def embed(self, text: str) -> list[float]:
            return [1.0, 0.0]

    provider = Provider()
    builder_calls: list[dict[str, object]] = []

    def fake_builder(**kwargs: object) -> Provider:
        builder_calls.append(dict(kwargs))
        return provider

    monkeypatch.setattr(embedding_provider_module, "build_openai_embedding_provider", fake_builder)
    environ = {
        PG_GRAPH_MATCH_MODE_ENV: "embedding",
        "LLM_BRAIN_EMBEDDING_BASE_URL": "http://embedding.invalid",
    }
    adapter = build_pg_graph_search_adapter_from_env(object(), version_key=_V, environ=environ)  # type: ignore[arg-type]

    assert builder_calls == [{"environ": environ}]
    assert adapter._embed == provider.embed
    assert adapter.diagnostics()["match_mode"] == "embedding"
