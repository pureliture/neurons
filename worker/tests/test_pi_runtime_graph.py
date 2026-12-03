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
    pi_graph_env_enabled,
)


def test_pi_graph_is_off_by_default() -> None:
    assert pi_graph_env_enabled({}) is False
    assert isinstance(build_graph_adapter_from_env({}), NullGraphMemoryAdapter)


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
        {"LLM_BRAIN_PI_GRAPH_ENABLED": "true"}, enable_flag=False
    )
    assert isinstance(adapter, NullGraphMemoryAdapter)
