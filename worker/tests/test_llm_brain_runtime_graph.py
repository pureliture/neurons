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
