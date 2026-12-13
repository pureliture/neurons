"""brain.query session scope contract tests; no live graph or database."""

from __future__ import annotations

import hashlib

import pytest

from agent_knowledge.knowledge_search_service import (
    KnowledgeSearchService,
    _validate_session_id_hash,
)
from agent_knowledge.llm_brain_core.graph import GraphMemoryResult
from agent_knowledge.llm_brain_core.pi_compact.adapter import (
    PiNeo4jGraphMemoryAdapter,
)
from agent_knowledge.llm_brain_core.pi_compact.timeline import PiEventCandidate
from agent_knowledge.mcp_jsonrpc import _dispatch_brain_query_tool
from agent_knowledge.mcp_tools import BRAIN_QUERY_TOOL_NAME, list_admin_tools

_PROJECT = "neurons"
_SESSION_A = "sha256:" + "a" * 64
_SESSION_B = "sha256:" + "b" * 64


def _hash(label: str) -> str:
    return "sha256:" + hashlib.sha256(label.encode("utf-8")).hexdigest()


def _event(session_id_hash: str, ordinal: int) -> PiEventCandidate:
    content_hash = _hash(f"content:{session_id_hash}:{ordinal}")
    return PiEventCandidate(
        event_id=_hash(f"event:{session_id_hash}:{ordinal}"),
        project=_PROJECT,
        session_id_hash=session_id_hash,
        provider="codex",
        role="prompt" if ordinal == 1 else "response",
        ordinal=ordinal,
        observed_at="2026-01-01T00:00:00Z",
        timestamp_quality="exact_turn_ts",
        content_hash=content_hash,
        fact_ids=(),
        fact_texts=(),
    )


class _GraphAdapter:
    def __init__(self, episodes) -> None:
        self.episodes = tuple(episodes)
        self.calls: list[dict] = []

    def search_context(self, **kwargs):
        self.calls.append(kwargs)
        return GraphMemoryResult(
            status="available", episodes=self.episodes, details=()
        )


def test_brain_query_schema_exposes_session_filter() -> None:
    tools = {tool["name"]: tool for tool in list_admin_tools()}
    schema = tools[BRAIN_QUERY_TOOL_NAME]["inputSchema"]["properties"]
    assert schema["session_id_hash"]["pattern"] == r"^(sha256:[0-9a-f]{64})$"


def test_dispatch_passes_and_validates_session_filter() -> None:
    class _Service:
        def __init__(self) -> None:
            self.kwargs: dict = {}

        def brain_query(self, **kwargs):
            self.kwargs = kwargs
            return {"items": []}

    service = _Service()
    _dispatch_brain_query_tool(
        BRAIN_QUERY_TOOL_NAME,
        {
            "brain_id": f"/project/{_PROJECT}",
            "query": "lease",
            "session_id_hash": _SESSION_A,
        },
        service,
    )
    assert service.kwargs["session_id_hash"] == _SESSION_A

    with pytest.raises(ValueError):
        _dispatch_brain_query_tool(
            BRAIN_QUERY_TOOL_NAME,
            {
                "brain_id": f"/project/{_PROJECT}",
                "query": "lease",
                "session_id_hash": "not-a-hash",
            },
            _Service(),
        )


def test_brain_query_rejects_invalid_session_hash_but_allows_empty() -> None:
    assert _validate_session_id_hash("") == ""
    with pytest.raises(ValueError):
        _validate_session_id_hash("not-a-sha256-hash")

    service = object.__new__(KnowledgeSearchService)
    with pytest.raises(ValueError):
        KnowledgeSearchService.brain_query(
            service,
            brain_id=f"/project/{_PROJECT}",
            query="lease",
            session_id_hash="not-a-sha256-hash",
        )


def test_session_graph_facts_scope_and_drop_missing_provenance() -> None:
    adapter = PiNeo4jGraphMemoryAdapter(
        store=object(), pg=object(), default_project=_PROJECT
    )
    episodes = (
        adapter._event_episode(_event(_SESSION_A, 1)),
        adapter._event_episode(_event(_SESSION_B, 2)),
    )
    graph = _GraphAdapter(episodes)
    service = object.__new__(KnowledgeSearchService)
    service.graph_adapter = graph

    cards, status = KnowledgeSearchService._session_graph_facts(
        service,
        brain_id=f"/project/{_PROJECT}",
        query="lease",
        limit=5,
        session_id_hash=_SESSION_A,
    )

    assert status == "verified"
    assert graph.calls[0]["session_id_hash"] == _SESSION_A
    assert len(cards) == 1
    assert cards[0]["session_id_hash"] == _SESSION_A


def test_brain_query_forwards_session_filter_to_session_graph() -> None:
    captured: dict = {}

    class _Service(KnowledgeSearchService):
        def __init__(self) -> None:
            pass

        def _with_session_graph(self, result, **kwargs):
            captured.update(kwargs)
            return result

    service = _Service()
    service.brain_query = KnowledgeSearchService.brain_query.__get__(service)
    service.pgvector_store = None
    service.ledger = None
    service._pg_search = None
    service.dataset_ids = []
    service._brain_query_index_search = None
    service.retired_index_bridge = None
    service.native_memory_id = None
    service._semantic_ranker = None

    from agent_knowledge import knowledge_search_service as kss

    original = kss.run_brain_query_v2
    try:
        kss.run_brain_query_v2 = lambda **kwargs: {"items": []}
        KnowledgeSearchService.brain_query(
            service,
            brain_id=f"/project/{_PROJECT}",
            query="lease",
            session_id_hash=_SESSION_A,
        )
    finally:
        kss.run_brain_query_v2 = original
    assert captured["session_id_hash"] == _SESSION_A
def _scoped_service() -> KnowledgeSearchService:
    service = object.__new__(KnowledgeSearchService)
    service.graph_adapter = _GraphAdapter(())
    return service


def _lane_result() -> dict:
    card_a = {
        "memory_id": "mem_a",
        "summary": "session a card",
        "typed_payload": {"session_id_hash": _SESSION_A},
    }
    card_b = {
        "memory_id": "mem_b",
        "summary": "session b card",
        "typed_payload": {"session_id_hash": _SESSION_B},
    }
    card_none = {"memory_id": "mem_none", "summary": "no provenance"}
    return {
        "current": [card_a, card_b],
        "accepted": [card_a, card_none],
        "archive": [{"memory_id": "mem_mirror", "summary": "mirror"}],
        "evidence_candidates": [card_b],
        "promotion_candidates": [card_a],
        "conflicts": [{"memory_id": "mem_a"}, {"memory_id": "mem_b"}],
        "results": [
            {"memory_id": "mem_a", "source_ref": "mem_a"},
            {"memory_id": "mem_b", "source_ref": "mem_b"},
            {"memory_id": "mem_none", "source_ref": "mem_none"},
        ],
        "audit": {},
    }


def test_session_scope_filters_all_brain_query_lanes() -> None:
    result = KnowledgeSearchService._with_session_graph(
        _scoped_service(),
        _lane_result(),
        brain_id=f"/project/{_PROJECT}",
        query="lease",
        limit=5,
        session_id_hash=_SESSION_A,
    )
    assert [c["memory_id"] for c in result["current"]] == ["mem_a"]
    assert [c["memory_id"] for c in result["accepted"]] == ["mem_a"]
    assert result["archive"] == []
    assert result["evidence_candidates"] == []
    assert [c["memory_id"] for c in result["promotion_candidates"]] == ["mem_a"]
    assert [c["memory_id"] for c in result["conflicts"]] == ["mem_a"]
    assert [r["memory_id"] for r in result["results"]] == ["mem_a"]


def test_session_scope_drops_temporal_items_without_provenance() -> None:
    temporal = {
        "current": [{"memory_id": "mem_t", "summary": "temporal"}],
        "accepted": [{"memory_id": "mem_t", "summary": "temporal"}],
        "archive": [],
        "evidence_candidates": [],
        "promotion_candidates": [],
        "conflicts": [],
        "results": [
            {
                "result_type": "temporal_work_unit",
                "memory_id": "mem_t",
                "source_ref": "mem_t",
            }
        ],
        "audit": {},
    }
    result = KnowledgeSearchService._with_session_graph(
        _scoped_service(),
        temporal,
        brain_id=f"/project/{_PROJECT}",
        query="lease",
        limit=5,
        session_id_hash=_SESSION_A,
    )
    assert result["current"] == []
    assert result["accepted"] == []
    assert result["results"] == []


def test_no_session_scope_keeps_all_lanes() -> None:
    result = KnowledgeSearchService._with_session_graph(
        _scoped_service(),
        _lane_result(),
        brain_id=f"/project/{_PROJECT}",
        query="lease",
        limit=5,
        session_id_hash="",
    )
    assert len(result["current"]) == 2
    assert len(result["accepted"]) == 2
    assert len(result["archive"]) == 1
    assert len(result["results"]) == 3
