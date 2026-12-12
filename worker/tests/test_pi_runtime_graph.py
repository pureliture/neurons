"""Pi graph runtime wiring policy; no live PG/Neo4j connection is opened."""

from __future__ import annotations

import pytest

from agent_knowledge.llm_brain_core.graph import (
    NullGraphMemoryAdapter,
    UnavailableGraphMemoryAdapter,
)
from agent_knowledge.llm_brain_core.runtime_graph import (
    PI_GRAPH_UNAVAILABLE_MESSAGE,
    PI_GRAPH_UNAVAILABLE_REASON,
    build_graph_adapter_from_env,
    normalize_pi_read_allowlist,
    parse_pi_graph_project_allowlist,
    pi_graph_env_enabled,
    pi_graph_project_allowlist,
)


def test_pi_graph_is_off_by_default() -> None:
    assert pi_graph_env_enabled({}) is False
    assert isinstance(build_graph_adapter_from_env({}), NullGraphMemoryAdapter)
    assert isinstance(
        build_graph_adapter_from_env({"LLM_BRAIN_PI_GRAPH_PROJECTS": "proj-a"}),
        NullGraphMemoryAdapter,
    )
    assert isinstance(
        build_graph_adapter_from_env(
            {"LLM_BRAIN_PI_GRAPH_ENABLED": "false", "LLM_BRAIN_PI_GRAPH_PROJECTS": "proj-a"}
        ),
        NullGraphMemoryAdapter,
    )


def test_pi_graph_missing_config_is_fail_closed_but_not_silent() -> None:
    adapter = build_graph_adapter_from_env({"LLM_BRAIN_PI_GRAPH_ENABLED": "true"})

    assert isinstance(adapter, UnavailableGraphMemoryAdapter)
    assert adapter._reason == PI_GRAPH_UNAVAILABLE_REASON


def test_pi_graph_required_without_config_raises_static_error() -> None:
    with pytest.raises(RuntimeError) as excinfo:
        build_graph_adapter_from_env(
            {"LLM_BRAIN_PI_GRAPH_ENABLED": "true"}, required=True
        )
    assert str(excinfo.value) == PI_GRAPH_UNAVAILABLE_MESSAGE


def test_explicit_disable_wins_even_when_pi_env_is_set() -> None:
    adapter = build_graph_adapter_from_env(
        {"LLM_BRAIN_PI_GRAPH_ENABLED": "true", "LLM_BRAIN_PI_GRAPH_PROJECTS": "proj-a"},
        enable_flag=False,
    )
    assert isinstance(adapter, NullGraphMemoryAdapter)


@pytest.mark.parametrize(
    "env_override",
    [
        {},
        {"LLM_BRAIN_PI_GRAPH_PROJECTS": ""},
        {"LLM_BRAIN_PI_GRAPH_PROJECTS": "  ,  , "},
    ],
)
def test_pi_graph_unset_or_empty_allowlist_denies_at_factory_level(
    monkeypatch: pytest.MonkeyPatch, env_override: dict[str, str],
) -> None:
    constructed: list[str] = []

    class _BoomStore:
        def __init__(self, **kwargs):
            constructed.append("store")
            raise AssertionError("store must not be constructed when allowlist is empty")

    monkeypatch.setattr(
        "agent_knowledge.llm_brain_core.pi_compact.neo4j_store.PiNeo4jStore",
        _BoomStore,
    )
    env = {
        "LLM_BRAIN_PI_GRAPH_ENABLED": "true",
        "LLM_BRAIN_NEO4J_URI": "bolt://127.0.0.1:7687",
        "NEURON_LBRAIN_PGVECTOR_DSN": "postgresql://postgres@127.0.0.1/db",
        **env_override,
    }
    assert pi_graph_project_allowlist(env) == frozenset()
    adapter = build_graph_adapter_from_env(env)
    assert isinstance(adapter, UnavailableGraphMemoryAdapter)
    assert adapter._reason == PI_GRAPH_UNAVAILABLE_REASON
    assert constructed == []

    with pytest.raises(RuntimeError) as excinfo:
        build_graph_adapter_from_env(env, required=True)
    assert str(excinfo.value) == PI_GRAPH_UNAVAILABLE_MESSAGE


@pytest.mark.parametrize(
    "raw",
    [
        "*",
        "secret-proj-1,*",
        "secret-proj-*",
        "secret-proj-?",
        "secret-proj-[a]",
        "secret proj",
        "/project/",
        "project/",
        "/project/secret-proj/sub",
    ],
)
def test_pi_graph_allowlist_rejects_wildcards_and_malformed_entries_without_leaking(raw: str) -> None:
    with pytest.raises(ValueError) as excinfo:
        parse_pi_graph_project_allowlist(raw)
    msg = str(excinfo.value)
    assert "secret-proj" not in msg
    assert raw not in msg

    env = {
        "LLM_BRAIN_PI_GRAPH_ENABLED": "true",
        "LLM_BRAIN_PI_GRAPH_PROJECTS": raw,
        "LLM_BRAIN_NEO4J_URI": "bolt://127.0.0.1:7687",
        "NEURON_LBRAIN_PGVECTOR_DSN": "postgresql://postgres@127.0.0.1/db",
    }
    with pytest.raises(ValueError) as env_excinfo:
        build_graph_adapter_from_env(env)
    assert "secret-proj" not in str(env_excinfo.value)


def test_pi_graph_allowlist_normalization_bare_vs_project_colon_and_wiring(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert parse_pi_graph_project_allowlist(" proj-a , /project/proj-b , , project/proj-c ") == frozenset(
        {"proj-a", "proj-b", "proj-c"}
    )
    colon_set = parse_pi_graph_project_allowlist("project:proj-a")
    assert colon_set == frozenset({"project:proj-a"})
    assert "proj-a" not in colon_set
    assert normalize_pi_read_allowlist(["/project/proj-a"]) == frozenset({"proj-a"})

    captured: dict[str, object] = {}

    class _FakeStore:
        def __init__(self, **kwargs):
            captured["store_kwargs"] = kwargs

    class _FakePg:
        def __init__(self, **kwargs):
            captured["pg_kwargs"] = kwargs

    class _FakeAdapter:
        def __init__(self, **kwargs):
            captured["adapter_kwargs"] = kwargs

    monkeypatch.setattr(
        "agent_knowledge.llm_brain_core.pi_compact.neo4j_store.PiNeo4jStore",
        _FakeStore,
    )
    monkeypatch.setattr(
        "agent_knowledge.postgres_store.pgvector_store.PgVectorStore",
        _FakePg,
    )
    monkeypatch.setattr(
        "agent_knowledge.llm_brain_core.pi_compact.adapter.PiNeo4jGraphMemoryAdapter",
        _FakeAdapter,
    )

    env = {
        "LLM_BRAIN_PI_GRAPH_ENABLED": "true",
        "LLM_BRAIN_PI_GRAPH_PROJECTS": "proj-a, /project/proj-b",
        "LLM_BRAIN_NEO4J_URI": "bolt://127.0.0.1:7687",
        "NEURON_LBRAIN_PGVECTOR_DSN": "postgresql://postgres@127.0.0.1/db",
    }
    adapter = build_graph_adapter_from_env(env)
    assert isinstance(adapter, _FakeAdapter)
    expected = frozenset({"proj-a", "proj-b"})
    assert captured["store_kwargs"]["read_allowlist"] == expected
    assert captured["adapter_kwargs"]["read_allowlist"] == expected
