"""Write-adapter factory contract for LLM_BRAIN_GRAPH_STORE=pg.

No live graph/PG connection is made: the ``PgGraphStore`` initializer is
connectionless and CLI side effects are replaced with small recording fakes.
"""

from __future__ import annotations

from unittest.mock import patch

import pytest

from agent_knowledge.llm_brain_core import runtime_graph
from agent_knowledge.llm_brain_core.graph import (
    NullGraphMemoryAdapter,
    UnavailableGraphMemoryAdapter,
)
from agent_knowledge.postgres_store import graph_projection_cli as cli_module
from agent_knowledge.postgres_store.pg_graph_store import PgGraphStore

_DSN_ENVS = ("NEURON_LBRAIN_PGVECTOR_DSN", "LLM_BRAIN_PGVECTOR_DSN")
_TEST_DSN = "postgresql://test-only/unused"
_FALLBACK_DSN = "postgresql://fallback-only/unused"
_PI_ENV = {
    "LLM_BRAIN_PI_GRAPH_ENABLED": "1",
    "LLM_BRAIN_PI_GRAPH_PROJECTS": "proj",
    "LLM_BRAIN_NEO4J_URI": "bolt://test-only/unused",
}


def _pg_env(dsn_env: str = _DSN_ENVS[0], *, pi_enabled: bool = False) -> dict[str, str]:
    env = {"LLM_BRAIN_GRAPH_STORE": "pg", dsn_env: _TEST_DSN}
    if pi_enabled:
        env.update(_PI_ENV)
    return env


def _build(**kwargs: object):
    return runtime_graph.build_graph_projection_adapter_from_env(**kwargs)


def _cli_fakes() -> tuple[dict[str, object], list[str], type, type]:
    seen: dict[str, object] = {}
    touched: list[str] = []

    class Store:
        def __init__(self, *, dsn: str) -> None:
            touched.append("pg_connect")
            seen["dsn"] = dsn

        def reset_graph_projection_dead_letters(self, *, source_ids=None) -> int:
            touched.append("dead_letter_reset")
            return 1

    class Worker:
        last_batch_failed = 0
        last_batch_stale = 0

        def __init__(self, **kwargs: object) -> None:
            touched.append("worker_claim")
            seen["adapter"] = kwargs["graph_adapter"]

        def run_once(self) -> int:
            touched.append("run_once")
            return 0

    return seen, touched, Store, Worker


@pytest.mark.parametrize("dsn_env", _DSN_ENVS)
def test_pg_store_wins_over_pi_and_returns_pg_graph_store(dsn_env: str) -> None:
    env = _pg_env(dsn_env, pi_enabled=True)

    with patch(
        "agent_knowledge.llm_brain_core.pi_compact.neo4j_store.PiNeo4jStore",
        side_effect=AssertionError("PiNeo4jStore constructed on the pg write path"),
    ):
        adapter = _build(environ=env, enable_flag=True, required_flag=False)

    assert isinstance(adapter, PgGraphStore)
    assert adapter.dsn == _TEST_DSN


def test_pg_store_uses_llm_brain_graph_enabled_when_flag_is_omitted() -> None:
    env = _pg_env()
    env["LLM_BRAIN_GRAPH_ENABLED"] = "1"

    adapter = _build(environ=env)

    assert isinstance(adapter, PgGraphStore)
    assert adapter.dsn == _TEST_DSN


def test_pg_store_disabled_returns_null_adapter() -> None:
    env = _pg_env(pi_enabled=True)

    adapter = _build(environ=env, enable_flag=False)

    assert isinstance(adapter, NullGraphMemoryAdapter)


def test_required_with_explicit_disable_is_invalid() -> None:
    with pytest.raises(ValueError):
        _build(environ=_pg_env(), enable_flag=False, required_flag=True)


def test_pg_store_missing_dsn_fails_closed() -> None:
    env = {"LLM_BRAIN_GRAPH_STORE": "pg"}

    with pytest.raises(RuntimeError) as exc_info:
        _build(environ=env, enable_flag=True, required_flag=True)
    assert str(exc_info.value) == runtime_graph.GRAPH_BACKEND_UNAVAILABLE_MESSAGE

    unavailable = _build(environ=env, enable_flag=True)
    assert isinstance(unavailable, UnavailableGraphMemoryAdapter)


def test_unknown_store_fails_closed() -> None:
    env = {"LLM_BRAIN_GRAPH_STORE": "unknown", "NEURON_LBRAIN_PGVECTOR_DSN": _TEST_DSN}

    with pytest.raises(RuntimeError) as exc_info:
        _build(environ=env, enable_flag=True, required_flag=True)
    assert str(exc_info.value) == runtime_graph.GRAPH_BACKEND_UNSUPPORTED_MESSAGE

    unavailable = _build(environ=env, enable_flag=True)
    assert isinstance(unavailable, UnavailableGraphMemoryAdapter)


@pytest.mark.parametrize("store_value", [None, "neo4j"])
def test_unset_or_neo4j_store_delegates_to_existing_policy(
    monkeypatch: pytest.MonkeyPatch, store_value: str | None
) -> None:
    calls: list[tuple[tuple[object, ...], dict[str, object]]] = []
    sentinel = object()

    def _existing_factory(*args: object, **kwargs: object):
        calls.append((args, kwargs))
        return sentinel

    monkeypatch.setattr(runtime_graph, "build_graph_adapter_from_env", _existing_factory)
    env = {"NEURON_LBRAIN_PGVECTOR_DSN": _TEST_DSN}
    if store_value is not None:
        env["LLM_BRAIN_GRAPH_STORE"] = store_value

    assert _build(environ=env, enable_flag=True, required_flag=False) is sentinel
    assert calls == [((env,), {"enable_flag": True, "required_flag": False})]


def test_read_only_builder_ignores_new_store_env() -> None:
    env = _pg_env()

    adapter = runtime_graph.build_graph_adapter_from_env(
        environ=env, enable_flag=True, required_flag=False
    )
    assert isinstance(adapter, UnavailableGraphMemoryAdapter)

    with pytest.raises(RuntimeError) as exc_info:
        runtime_graph.build_graph_adapter_from_env(
            environ=env, enable_flag=True, required_flag=True
        )
    assert str(exc_info.value) == runtime_graph.GRAPH_BACKEND_UNAVAILABLE_MESSAGE


def test_pg_graph_project_cli_pg_dsn_overrides_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("LLM_BRAIN_GRAPH_STORE", "pg")
    monkeypatch.setenv("NEURON_LBRAIN_PGVECTOR_DSN", "postgresql://env-only/unused")
    seen, touched, Store, Worker = _cli_fakes()

    with patch.object(cli_module, "PgVectorStore", Store), patch.object(
        cli_module, "GraphProjectionWorker", Worker
    ):
        assert cli_module.main(["--once", "--pg-dsn", _TEST_DSN]) == 0

    assert seen["dsn"] == _TEST_DSN
    assert isinstance(seen["adapter"], PgGraphStore)
    assert seen["adapter"].dsn == _TEST_DSN
    assert touched == ["pg_connect", "worker_claim", "run_once"]


def test_pg_graph_project_cli_uses_llm_brain_dsn_without_flag(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("LLM_BRAIN_GRAPH_STORE", "pg")
    monkeypatch.delenv("NEURON_LBRAIN_PGVECTOR_DSN", raising=False)
    monkeypatch.setenv("LLM_BRAIN_PGVECTOR_DSN", _FALLBACK_DSN)
    seen, touched, Store, Worker = _cli_fakes()

    with patch.object(cli_module, "PgVectorStore", Store), patch.object(
        cli_module, "GraphProjectionWorker", Worker
    ):
        assert cli_module.main(["--once"]) == 0

    assert seen["dsn"] == _FALLBACK_DSN
    assert isinstance(seen["adapter"], PgGraphStore)
    assert seen["adapter"].dsn == _FALLBACK_DSN
    assert touched == ["pg_connect", "worker_claim", "run_once"]


def test_pg_graph_project_cli_unknown_store_does_not_lease_or_reset(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("LLM_BRAIN_GRAPH_STORE", "unknown")
    seen, touched, Store, Worker = _cli_fakes()

    with patch.object(cli_module, "PgVectorStore", Store), patch.object(
        cli_module, "GraphProjectionWorker", Worker
    ):
        assert (
            cli_module.main(
                [
                    "--once",
                    "--pg-dsn",
                    _TEST_DSN,
                    "--retry-dead-letters",
                    "--source-ids",
                    "src_a",
                ]
            )
            == 1
        )

    captured = capsys.readouterr()
    assert "failed to build graph adapter" in captured.err
    assert runtime_graph.GRAPH_BACKEND_UNSUPPORTED_MESSAGE in captured.err
    assert captured.out == ""
    assert seen == {}
    assert touched == []
