"""`brain.query` session-filter contract tests.

These are acceptance tests for the public brain.query surface. On a revision
that does not accept `session_id_hash`, they fail with TypeError; on the fixed
implementation they must filter facts/events and reject invalid hashes.

Run with an implementation branch:

    PI_SEMANTIC_IMPL=1 PYTHONPATH=/path/to/impl/worker/lib \
      pytest -o pythonpath=/path/to/impl/worker/lib \
      tests/test_pi_semantic_brain_query_filters.py -q
"""

from __future__ import annotations

import copy
import os
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory

import pytest

from pi_semantic_graph_harness import (
    DEFAULT_QUERY_SET,
    FixtureGraph,
    FixtureTimelineStore,
    _session_hash,
    build_episodes,
    build_timeline_events,
    load_query_set,
)

pytestmark = pytest.mark.skipif(
    os.environ.get("PI_SEMANTIC_IMPL") != "1",
    reason="set PI_SEMANTIC_IMPL=1 and PYTHONPATH to an implementation branch",
)


@contextmanager
def _service(graph_adapter):
    from agent_knowledge.knowledge_search_service import KnowledgeSearchService
    from agent_knowledge.ledger import Ledger

    with TemporaryDirectory(prefix="pi-brain-query-ledger-") as temp:
        ledger = Ledger(Path(temp) / "ledger.sqlite3")
        yield KnowledgeSearchService(
            ledger=ledger,
            retired_index_bridge=None,
            dataset_ids=[],
            graph_adapter=graph_adapter,
        )


def test_brain_query_session_filter_limits_fact_lane():
    dataset = load_query_set(DEFAULT_QUERY_SET)
    selected = _session_hash(dataset, "sess_neurons_omp_01")
    other = _session_hash(dataset, "sess_neurons_omp_02")
    graph = FixtureGraph(build_episodes(dataset), dataset)

    with _service(graph) as service:
        result = service.brain_query(
            brain_id="/project/neurons",
            query="lease 갱신 문제를 다룬 다른 세션은?",
            limit=20,
            session_id_hash=selected,
        )

    facts = result.get("session_graph") or []
    assert facts, "session filter returned no facts"
    assert {fact.get("session_id_hash") for fact in facts} == {selected}
    assert all(fact.get("session_id_hash") != other for fact in facts)
    assert all(fact.get("project") == "neurons" for fact in facts)


def test_brain_query_session_filter_limits_timeline_lane():
    from agent_knowledge.llm_brain_core.pi_compact.adapter import (
        PiNeo4jGraphMemoryAdapter,
    )

    dataset = load_query_set(DEFAULT_QUERY_SET)
    selected = _session_hash(dataset, "sess_neurons_omp_01")
    store = FixtureTimelineStore(build_timeline_events(dataset), dataset)
    adapter = PiNeo4jGraphMemoryAdapter(store=store, pg=object())

    with _service(adapter) as service:
        result = service.brain_query(
            brain_id="/project/neurons",
            query="backfill",
            limit=20,
            session_id_hash=selected,
        )

    events = result.get("session_graph_events") or []
    assert events, "session filter returned no timeline events"
    assert {event.get("session_id_hash") for event in events} == {selected}
    assert all(event.get("project") == "neurons" for event in events)


def test_brain_query_schema_exposes_session_filter():
    from agent_knowledge.mcp_tools import BRAIN_QUERY_TOOL_NAME, list_admin_tools

    tools = {tool["name"]: tool for tool in list_admin_tools()}
    schema = tools[BRAIN_QUERY_TOOL_NAME]["inputSchema"]["properties"]
    assert schema["session_id_hash"]["pattern"] == r"^(sha256:[0-9a-f]{64})$"


def test_brain_query_dispatch_rejects_invalid_session_hash():
    from agent_knowledge.mcp_jsonrpc import _dispatch_brain_query_tool
    from agent_knowledge.mcp_tools import BRAIN_QUERY_TOOL_NAME

    class _Service:
        def brain_query(self, **kwargs):
            raise AssertionError("invalid hash must be rejected before service dispatch")

    with pytest.raises(ValueError):
        _dispatch_brain_query_tool(
            BRAIN_QUERY_TOOL_NAME,
            {
                "brain_id": "/project/neurons",
                "query": "lease",
                "session_id_hash": "not-a-sha256-hash",
            },
            _Service(),
        )


def test_brain_query_excludes_fact_without_session_provenance():
    dataset = load_query_set(DEFAULT_QUERY_SET)
    selected = _session_hash(dataset, "sess_neurons_omp_01")
    episodes = build_episodes(dataset)
    source = next(
        episode
        for episode in episodes
        if episode.payload.get("session_id_hash") == selected
        and "lease" in str(episode.payload.get("search_text") or "")
    )
    missing = copy.copy(source)
    missing.payload = dict(source.payload)
    missing.payload["fact_id"] = "pi_fact:missing-session-provenance"
    missing.payload["subject_key"] = "neurons:missing-session-provenance"
    missing.payload.pop("session_id_hash", None)
    episodes.append(missing)
    graph = FixtureGraph(episodes, dataset)

    with _service(graph) as service:
        result = service.brain_query(
            brain_id="/project/neurons",
            query="lease 갱신 문제를 다룬 다른 세션은?",
            limit=20,
            session_id_hash=selected,
        )

    fact_ids = {fact.get("fact_id") for fact in (result.get("session_graph") or [])}
    assert "pi_fact:missing-session-provenance" not in fact_ids
    assert source.payload["fact_id"] in fact_ids


def test_brain_query_service_rejects_invalid_session_hash():
    dataset = load_query_set(DEFAULT_QUERY_SET)
    graph = FixtureGraph(build_episodes(dataset), dataset)

    with _service(graph) as service:
        with pytest.raises(ValueError):
            service.brain_query(
                brain_id="/project/neurons",
                query="lease",
                limit=20,
                session_id_hash="not-a-sha256-hash",
            )
