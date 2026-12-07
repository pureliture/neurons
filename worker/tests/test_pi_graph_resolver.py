"""Consumer-visible regression tests for the derived Pi session-graph read lane."""

from __future__ import annotations

import json
from types import SimpleNamespace

from agent_knowledge.knowledge_search_service import KnowledgeSearchService
from agent_knowledge.llm_brain_core.graph_first_resolver import GraphFirstResolver
from agent_knowledge.llm_brain_core.models import GraphMemoryResult, OntologyEpisode


def _support(support_id: str, **extra):
    return {
        "support_id": support_id,
        "source_ordinal": 7,
        "redacted_utf8_start": 12,
        "redacted_utf8_end": 40,
        "quote_sha256": "sha256:" + "a" * 64,
        "observed_at": "2026-08-01T10:00:00+00:00",
        "timestamp_quality": "exact_turn_ts",
        "exact_quote": "원문 인용은 공개하지 않는다",
        **extra,
    }


def _fact(
    *,
    fact_id: str = "fact_a",
    currentness: str = "current",
    asserted_at: str = "2026-08-01T10:00:00+00:00",
    quality: str = "exact_turn_ts",
    supports=None,
    temporal_conflict: bool = False,
) -> OntologyEpisode:
    payload = {
        "source": "session_graph",
        "authority_source": "derived_session_graph",
        "fact_id": fact_id,
        "window_id": "window_a",
        "operation_id": "operation_a",
        "fact_text": "배포 후 상태가 정상이다",
        "subject_key": "deploy 상태",
        "slot_key": "deploy.status",
        "predicate": "is",
        "object_value": "정상",
        "object_entity_key": "",
        "asserted_at": asserted_at,
        "timestamp_quality": quality,
        "currentness": currentness,
        "temporal_conflict": temporal_conflict,
        "supports": supports if supports is not None else [_support("support_a")],
    }
    return OntologyEpisode.from_payload(
        event_id="pi_event_a",
        entity_type="PiFact",
        natural_id="pi_subject_a",
        payload=payload,
        lifecycle_state="derived",
        currentness=currentness,
        valid_from=asserted_at,
        observed_at=asserted_at,
    )


class Store:
    def graph_projection_health(self, project, *, as_of=None, steward_only=False):
        return {"unprojected": False, "projection_lag_ms": None}

    def list_authorized_cards(self, **kwargs):
        return []


class Graph:
    def __init__(self, episodes=(), *, status="available", details=()):
        self.episodes = tuple(episodes)
        self.status = status
        self.details = tuple(details)
        self.kwargs = None

    def search_context(self, **kwargs):
        self.kwargs = kwargs
        return GraphMemoryResult(status=self.status, episodes=self.episodes, details=self.details)


class Ledger:
    def list_llm_brain_memory_cards(self, **kwargs):
        return []

    def list_approved_memory_cards(self, **kwargs):
        return []

    def get_memory_card(self, card_id):
        return None


def _resolve(graph, **kwargs):
    return GraphFirstResolver(Store(), graph).resolve(project="neurons", query="deploy 상태", **kwargs)


def test_verified_pi_fact_is_a_derived_item_not_an_authority_card():
    graph = Graph([_fact()])
    result = _resolve(graph)

    assert graph.kwargs["include_historical"] is False
    assert result["metadata"]["graph_status"] == "available"
    assert result["metadata"]["authority_join_status"] == "verified"
    assert result["metadata"]["retrieval_path"] == "session_graph"
    assert result["metadata"]["sources"]["session_graph"] == 1
    item = result["items"][0]
    assert item["source"] == "session_graph"
    assert item["authority_source"] == "derived_session_graph"
    assert item["card_type"] == "session_fact"
    assert item["id"].startswith("pi_fact:")
    typed = item["typed_payload"]
    assert typed["fact_id"] == "fact_a"
    assert typed["window_id"] == "window_a"
    assert typed["operation_id"] == "operation_a"
    assert typed["asserted_at"] == "2026-08-01T10:00:00+00:00"
    assert typed["timestamp_quality"] == "exact_turn_ts"
    assert typed["supports"][0]["support_id"] == "support_a"
    assert typed["supports"][0]["dispute_status"] == "verified_active"
    serialized = json.dumps(result, ensure_ascii=False)
    assert "exact_quote" not in serialized
    assert "원문 인용은 공개하지 않는다" not in serialized


def test_pg_verification_error_exposes_no_graph_candidate():
    result = _resolve(Graph([_fact()], status="error", details=("pg_verification_failed",)))

    assert result["items"] == []
    assert result["metadata"]["graph_status"] == "unavailable"
    assert "session_graph" not in result["metadata"].get("sources", {})


def test_current_history_as_of_and_temporal_conflict_are_distinct():
    current = _fact(fact_id="fact_b", asserted_at="2026-09-02T10:00:00+00:00")
    history = _fact(fact_id="fact_a", currentness="history")
    result = _resolve(Graph([current, history]))
    assert [item["typed_payload"]["fact_id"] for item in result["items"]] == ["fact_b"]

    with_history = _resolve(Graph([current, history]), include_historical=True)
    assert [item["typed_payload"]["fact_id"] for item in with_history["items"]] == ["fact_b", "fact_a"]
    history_item = with_history["items"][1]
    assert history_item["currentness"] == "superseded"
    assert history_item["typed_payload"]["graph_currentness"] == "history"

    at_a = _resolve(
        Graph([current, history]), as_of="2026-08-15T00:00:00+00:00", include_historical=True
    )
    assert [item["typed_payload"]["fact_id"] for item in at_a["items"]] == ["fact_a"]

    conflict = _resolve(Graph([_fact(fact_id="fact_c", currentness="conflict", temporal_conflict=True)]))
    assert conflict["items"][0]["currentness"] == "conflicted"
    assert conflict["items"][0]["temporal_conflict"] is True
    assert conflict["items"][0]["temporal"]["recommended_action"] == "review_conflict"


def test_disputed_support_is_excluded_without_discarding_independent_support():
    supports = [_support("support_live"), _support("support_bad", dispute_status="disputed")]
    item = _resolve(Graph([_fact(supports=supports)]))["items"][0]
    typed = item["typed_payload"]
    assert [support["support_id"] for support in typed["supports"]] == ["support_live"]
    assert typed["disputed_support_ids"] == ["support_bad"]

    all_disputed = _resolve(
        Graph([_fact(supports=[_support("support_bad", dispute_status="disputed")])])
    )
    assert all_disputed["items"] == []


def test_brain_query_exposes_a_separate_session_graph_lane():
    service = KnowledgeSearchService(
        ledger=Ledger(),
        retired_index_bridge=None,
        dataset_ids=[],
        graph_adapter=Graph([_fact()]),
    )
    result = service.brain_query(brain_id="/project/neurons", query="deploy 상태")

    assert result["audit"]["session_graph_status"] == "verified"
    fact = result["session_graph"][0]
    assert fact["source"] == "session_graph"
    assert fact["authority_source"] == "derived_session_graph"
    assert fact["fact_id"] == "fact_a"
    assert fact["window_id"] == "window_a"
    assert fact["supports"][0]["support_id"] == "support_a"
    assert "exact_quote" not in json.dumps(result["session_graph"], ensure_ascii=False)
    assert not any(item.get("source") == "session_graph" for item in result["results"])


def test_brain_query_reports_pg_verification_error_without_facts():
    service = KnowledgeSearchService(
        ledger=Ledger(),
        retired_index_bridge=None,
        dataset_ids=[],
        graph_adapter=Graph([_fact()], status="error"),
    )
    result = service.brain_query(brain_id="/project/neurons", query="deploy")

    assert result["session_graph"] == []
    assert result["audit"]["session_graph_status"] == "error"


class LaggyOutboxStore(Store):
    def graph_projection_health(self, project, *, as_of=None, steward_only=False):
        return {"unprojected": True, "projection_lag_ms": 3_600_000}


def test_healthy_pi_read_is_not_degraded_by_unrelated_legacy_outbox_backlog():
    class PiSignaledGraph(Graph):
        def projection_health(self, project):
            return {}

    result = GraphFirstResolver(LaggyOutboxStore(), PiSignaledGraph([_fact()])).resolve(
        project="neurons", query="deploy 상태"
    )

    assert result["metadata"]["graph_status"] == "available"
    assert result["metadata"]["retrieval_path"] == "session_graph"
    assert result["metadata"]["projection_lag_ms"] is None
    assert result["metadata"]["fallback_used"] is False
    assert result["items"] and result["items"][0]["source"] == "session_graph"


def test_shadow_wrapped_pi_read_is_not_degraded_by_unrelated_legacy_outbox_backlog():
    from agent_knowledge.llm_brain_core.shadow_search_adapter import ShadowSearchAdapter

    class PiSignaledGraph(Graph):
        def projection_health(self, project):
            return {}

    class EmptyShadow:
        def search_context(self, **kwargs):
            return GraphMemoryResult(status="unavailable", episodes=(), details=())

    wrapped = ShadowSearchAdapter(PiSignaledGraph([_fact()]), EmptyShadow())
    result = GraphFirstResolver(LaggyOutboxStore(), wrapped).resolve(
        project="neurons", query="deploy 상태"
    )

    assert result["metadata"]["graph_status"] == "available"
    assert result["metadata"]["retrieval_path"] == "session_graph"
    assert result["metadata"]["projection_lag_ms"] is None


def test_shadow_wrapper_without_probe_keeps_legacy_outbox_lag_behavior():
    from agent_knowledge.llm_brain_core.shadow_search_adapter import ShadowSearchAdapter

    class EmptyShadow:
        def search_context(self, **kwargs):
            return GraphMemoryResult(status="unavailable", episodes=(), details=())

    wrapped = ShadowSearchAdapter(Graph([_fact()]), EmptyShadow())
    result = GraphFirstResolver(LaggyOutboxStore(), wrapped).resolve(
        project="neurons", query="deploy 상태"
    )

    assert result["metadata"]["graph_status"] == "projection_lag"
    assert result["metadata"]["projection_lag_ms"] == 3_600_000
