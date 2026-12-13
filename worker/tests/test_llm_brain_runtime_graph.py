from __future__ import annotations


import pytest

from agent_knowledge.llm_brain_core.graph import NullGraphMemoryAdapter, UnavailableGraphMemoryAdapter
from agent_knowledge.llm_brain_core.models import OntologyEpisode
from agent_knowledge.llm_brain_core.runtime_graph import (
    GRAPH_BACKEND_UNAVAILABLE_MESSAGE,
    GRAPH_BACKEND_UNAVAILABLE_REASON,
    build_graph_adapter_from_env,
    graph_env_enabled,
)


def _episode() -> OntologyEpisode:
    return OntologyEpisode.from_payload(
        event_id="evt_runtime_contract",
        entity_type="Task",
        natural_id="task:runtime-contract",
        payload={
            "brain_id": "/project/neurons",
            "title": "Runtime graph contract",
            "typed_payload": {"next_action": "Keep reservation policy"},
        },
        source_event_ids=["evt_runtime_contract"],
        source_ref_ids=["src_runtime_contract"],
        observed_at="2026-06-22T00:00:00+00:00",
    )


def test_graph_env_enabled_reads_explicit_switch():
    assert graph_env_enabled({"LLM_BRAIN_GRAPH_ENABLED": "true"}) is True
    assert graph_env_enabled({"LLM_BRAIN_GRAPH_ENABLED": "1"}) is True
    assert graph_env_enabled({"LLM_BRAIN_GRAPH_ENABLED": "True"}) is True
    assert graph_env_enabled({"LLM_BRAIN_GRAPH_ENABLED": "0"}) is False
    assert graph_env_enabled({"LLM_BRAIN_GRAPH_ENABLED": "false"}) is False
    assert graph_env_enabled({"LLM_BRAIN_GRAPH_ENABLED": "False"}) is False
    assert graph_env_enabled({"LLM_BRAIN_GRAPH_ENABLED": ""}) is False
    assert graph_env_enabled({}) is False


def test_graph_env_enabled_respects_explicit_empty_environment(monkeypatch):
    monkeypatch.setenv("LLM_BRAIN_GRAPH_ENABLED", "true")

    assert graph_env_enabled({}) is False
    assert isinstance(build_graph_adapter_from_env({}, required=False), NullGraphMemoryAdapter)


def test_graph_adapter_required_but_disabled_fails_before_backend_initialization():
    with pytest.raises(ValueError, match="graph is required but not enabled"):
        build_graph_adapter_from_env({}, enabled=False, required=True)


def test_graph_adapter_disabled_returns_null_adapter_when_not_required():
    adapter = build_graph_adapter_from_env({}, enabled=False, required=False)

    assert isinstance(adapter, NullGraphMemoryAdapter)
    assert adapter.upsert_episode(_episode()) == "skipped_disabled"


def test_graph_required_fails_before_backend_initialization():
    # required=must-have: no backend exists in this runtime, so the failure is
    # deterministic and happens before any write or outbox claim.
    with pytest.raises(RuntimeError, match=GRAPH_BACKEND_UNAVAILABLE_MESSAGE) as exc_info:
        build_graph_adapter_from_env({}, enable_flag=True, required_flag=True)

    assert str(exc_info.value) == GRAPH_BACKEND_UNAVAILABLE_MESSAGE


def test_graph_best_effort_reports_unavailable_instead_of_fabricating_success():
    adapter = build_graph_adapter_from_env({}, enable_flag=True, required_flag=False)

    assert isinstance(adapter, UnavailableGraphMemoryAdapter)
    assert adapter.upsert_episode(_episode()) == "failed"
    result = adapter.search_context(brain_id="/project/neurons", query="anything")
    assert result.status == "error"
    assert result.details == (GRAPH_BACKEND_UNAVAILABLE_REASON,)


def test_deterministic_backend_is_opt_in_and_does_not_activate_by_backend_name_alone(monkeypatch):
    created = []

    class FakeDeterministicAdapter:
        def __init__(self, **kwargs):
            self.kwargs = kwargs
            created.append(kwargs)

        def probe_connectivity(self):
            return None

        def close(self):
            return None

    monkeypatch.setattr(
        "agent_knowledge.llm_brain_core.deterministic_neo4j_graph.DeterministicNeo4jGraphMemoryAdapter",
        FakeDeterministicAdapter,
    )
    env = {
        "LLM_BRAIN_GRAPH_BACKEND": "deterministic_neo4j",
        "LLM_BRAIN_NEO4J_URI": "bolt://example.invalid:7687",
    }

    assert isinstance(build_graph_adapter_from_env(env, required=False), NullGraphMemoryAdapter)
    adapter = build_graph_adapter_from_env(env, enable_flag=True, required_flag=False)
    assert isinstance(adapter, FakeDeterministicAdapter)
    assert created


def test_deterministic_backend_missing_config_is_explicit_unavailable_or_required_failure():
    env = {"LLM_BRAIN_GRAPH_BACKEND": "deterministic_neo4j"}

    adapter = build_graph_adapter_from_env(env, enable_flag=True, required_flag=False)
    assert isinstance(adapter, UnavailableGraphMemoryAdapter)
    result = adapter.search_context(brain_id="/project/neurons", query="anything")
    assert result.status == "error"
    assert result.details == ("deterministic_graph_config_missing",)

    with pytest.raises(RuntimeError) as exc_info:
        build_graph_adapter_from_env(env, enable_flag=True, required_flag=True)
    assert "deterministic Neo4j graph backend" in str(exc_info.value)


def test_unknown_graph_backend_is_explicitly_unsupported():
    env = {"LLM_BRAIN_GRAPH_BACKEND": "unsupported-backend"}

    adapter = build_graph_adapter_from_env(env, enable_flag=True, required_flag=False)
    assert isinstance(adapter, UnavailableGraphMemoryAdapter)
    result = adapter.search_context(brain_id="/project/neurons", query="anything")
    assert result.details == ("graph_backend_unsupported",)

    with pytest.raises(RuntimeError, match="graph backend is unsupported"):
        build_graph_adapter_from_env(env, enable_flag=True, required_flag=True)


def test_pi_graph_lane_still_takes_precedence_over_generic_backend(monkeypatch):
    sentinel = object()
    monkeypatch.setattr(
        "agent_knowledge.llm_brain_core.runtime_graph._build_pi_graph_adapter",
        lambda _env: sentinel,
    )
    env = {
        "LLM_BRAIN_PI_GRAPH_ENABLED": "true",
        "LLM_BRAIN_GRAPH_BACKEND": "deterministic_neo4j",
    }

    assert build_graph_adapter_from_env(env, enable_flag=True) is sentinel


def test_pi_graph_requires_allowlist_and_forwards_read_allowlist(monkeypatch):
    env_no_allowlist = {
        "LLM_BRAIN_PI_GRAPH_ENABLED": "true",
        "LLM_BRAIN_NEO4J_URI": "bolt://127.0.0.1:7687",
        "NEURON_LBRAIN_PGVECTOR_DSN": "postgresql://postgres@127.0.0.1/db",
    }
    unavailable = build_graph_adapter_from_env(env_no_allowlist)
    assert isinstance(unavailable, UnavailableGraphMemoryAdapter)

    seen = {}

    class FakeStore:
        def __init__(self, **kwargs):
            seen["store"] = kwargs

    class FakePg:
        def __init__(self, **kwargs):
            seen["pg"] = kwargs

    class FakeAdapter:
        def __init__(self, **kwargs):
            seen["adapter"] = kwargs

    monkeypatch.setattr(
        "agent_knowledge.llm_brain_core.pi_compact.neo4j_store.PiNeo4jStore",
        FakeStore,
    )
    monkeypatch.setattr(
        "agent_knowledge.postgres_store.pgvector_store.PgVectorStore",
        FakePg,
    )
    monkeypatch.setattr(
        "agent_knowledge.llm_brain_core.pi_compact.adapter.PiNeo4jGraphMemoryAdapter",
        FakeAdapter,
    )
    adapter = build_graph_adapter_from_env(
        {**env_no_allowlist, "LLM_BRAIN_PI_GRAPH_PROJECTS": "neurons"}
    )
    assert isinstance(adapter, FakeAdapter)
    assert seen["store"]["read_allowlist"] == frozenset({"neurons"})
    assert seen["adapter"]["read_allowlist"] == frozenset({"neurons"})
