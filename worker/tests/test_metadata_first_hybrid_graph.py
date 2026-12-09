from __future__ import annotations

import json

from agent_knowledge.llm_brain_core import (
    BrainReadService,
    FakeGraphMemoryAdapter,
    InMemoryHybridTextMirror,
    MetadataFirstHybridGraphAdapter,
    metadata_first_episode,
)
from agent_knowledge.llm_brain_core.models import OntologyEpisode


def test_metadata_first_episode_strips_free_text_from_graph_payload():
    episode = _task_episode()

    metadata_episode = metadata_first_episode(episode)
    body = json.dumps(metadata_episode.to_dict(), sort_keys=True)

    assert metadata_episode.episode_id == episode.episode_id
    assert metadata_episode.payload["metadata_first"] is True
    assert metadata_episode.payload["memory_id"] == "mem_hybrid_task"
    assert metadata_episode.payload["brain_id"] == "/project/neurons"
    assert metadata_episode.payload["scope"] == "project"
    assert metadata_episode.payload["source_payload_hash"].startswith("sha256:")
    assert metadata_episode.payload["source_text_hash"].startswith("sha256:")
    assert "Restart Neo4j graph projection" not in body
    assert "Check metadata-first hybrid recall" not in body
    assert "typed_payload" not in metadata_episode.payload


def test_hybrid_adapter_stores_metadata_in_graph_and_joins_text_mirror_on_search():
    graph = FakeGraphMemoryAdapter()
    mirror = InMemoryHybridTextMirror()
    adapter = MetadataFirstHybridGraphAdapter(graph, text_mirror=mirror)

    assert adapter.upsert_episode(_task_episode()) == "inserted"
    stored = graph.search_context(
        brain_id="/project/neurons",
        query="",
        entity_types=["Task"],
        limit=5,
    ).episodes[0]
    stored_body = json.dumps(stored.to_dict(), sort_keys=True)

    assert stored.payload["metadata_first"] is True
    assert "Restart Neo4j graph projection" not in stored_body

    result = adapter.search_context(
        brain_id="/project/neurons",
        query="Restart Neo4j graph projection",
        entity_types=["Task"],
        limit=5,
    )

    assert result.status == "available"
    assert result.episodes[0].payload["task_state"] == "Restart Neo4j graph projection"
    assert result.episodes[0].payload["typed_payload"]["next_action"] == "Check metadata-first hybrid recall"
    assert "metadata_first_hybrid" in result.details
    assert "text_mirror_hits:1" in result.details

    exact = adapter.get_episodes_by_ids([_task_episode().episode_id], brain_id="/project/neurons")
    assert exact[0].payload["metadata_first"] is True


def test_contextpack_can_restore_task_from_metadata_first_hybrid_graph():
    adapter = MetadataFirstHybridGraphAdapter(
        FakeGraphMemoryAdapter(),
        text_mirror=InMemoryHybridTextMirror(),
    )
    adapter.upsert_episode(_task_episode())
    service = BrainReadService(graph_adapter=adapter)

    pack = service.brain_context_resolve(
        repository="/Users/example/Projects/neurons",
        branch="codex/metadata-first-hybrid-graph",
        current_files=[],
        current_request="Restart Neo4j graph projection",
        project="neurons",
    ).to_dict()

    assert pack["current_task"] == "Restart Neo4j graph projection"
    assert pack["last_stopped_at"] == "Check metadata-first hybrid recall"
    assert pack["graph_status"]["status"] == "available"
    assert "metadata_first_hybrid" in pack["graph_status"]["details"]
    assert "/Users/" not in json.dumps(pack, sort_keys=True)


def test_hybrid_text_mirror_uses_project_brain_id_fallback():
    graph = FakeGraphMemoryAdapter()
    mirror = InMemoryHybridTextMirror()
    adapter = MetadataFirstHybridGraphAdapter(graph, text_mirror=mirror)
    episode = _task_episode()
    payload = dict(episode.payload)
    payload["brain_id"] = ""
    project_only = OntologyEpisode(
        episode_id=episode.episode_id,
        event_id=episode.event_id,
        idempotency_key=episode.idempotency_key,
        entity_type=episode.entity_type,
        natural_id=episode.natural_id,
        lifecycle_state=episode.lifecycle_state,
        currentness=episode.currentness,
        source_event_ids=episode.source_event_ids,
        source_ref_ids=episode.source_ref_ids,
        valid_from=episode.valid_from,
        valid_to=episode.valid_to,
        observed_at=episode.observed_at,
        reference_time=episode.reference_time,
        content_hash=episode.content_hash,
        ontology_version=episode.ontology_version,
        extractor_version=episode.extractor_version,
        payload=payload,
        relations=episode.relations,
    )

    adapter.upsert_episode(project_only)
    result = adapter.search_context(
        brain_id="/project/neurons",
        query="Restart Neo4j graph projection",
        entity_types=["Task"],
        limit=5,
    )

    assert [item.episode_id for item in result.episodes] == [episode.episode_id]


def test_hybrid_join_uses_episode_id_lookup_not_bounded_metadata_pool():
    graph = FakeGraphMemoryAdapter()
    mirror = InMemoryHybridTextMirror()
    adapter = MetadataFirstHybridGraphAdapter(graph, text_mirror=mirror)
    target = _episode_with(
        "target_old",
        title="AncientNeedle metadata-first task",
        next_action="Recover old mirror hit",
        observed_at="2026-06-22T00:00:00+00:00",
    )
    adapter.upsert_episode(target)
    for index in range(150):
        adapter.upsert_episode(
            _episode_with(
                f"newer_{index:03d}",
                title=f"Newer filler task {index}",
                next_action="Filler",
                observed_at=f"2026-06-22T01:{index % 60:02d}:00+00:00",
            )
        )

    result = adapter.search_context(
        brain_id="/project/neurons",
        query="AncientNeedle",
        entity_types=["Task"],
        limit=5,
    )

    assert result.status == "available"
    assert [item.episode_id for item in result.episodes] == [target.episode_id]
    assert "metadata_exact_join" in result.details
    assert not any(item.startswith("metadata_join_missing") for item in result.details)


def test_hybrid_adapter_is_classified_episodic_by_projection_level():
    from agent_knowledge.llm_brain_core.ledger_adapter import (
        EXTRACTION_LEVEL_EPISODIC,
    )
    from agent_knowledge.llm_brain_core.projection import (
        _adapter_extraction_level,
    )

    # episode-only 어댑터는 ``_extract_entities`` 인터페이스를 명시적으로 False로
    # 노출해야 한다. getattr 기본값이 아니라 실제 속성으로 노출되는지 확인한다.
    adapter = MetadataFirstHybridGraphAdapter(FakeGraphMemoryAdapter())
    assert adapter._extract_entities is False
    assert _adapter_extraction_level(adapter) == EXTRACTION_LEVEL_EPISODIC


def _task_episode() -> OntologyEpisode:
    return _episode_with(
        "hybrid_task",
        title="Restart Neo4j graph projection",
        next_action="Check metadata-first hybrid recall",
        observed_at="2026-06-22T00:00:00+00:00",
    )


def _episode_with(key: str, *, title: str, next_action: str, observed_at: str) -> OntologyEpisode:
    return OntologyEpisode.from_payload(
        event_id=f"evt_{key}",
        entity_type="Task",
        natural_id=f"task:mem_{key}",
        payload={
            "brain_id": "/project/neurons",
            "project": "neurons",
            "provider": "codex",
            "memory_id": f"mem_{key}",
            "card_type": "task",
            "scope": "project",
            "title": title,
            "summary": f"{title} with metadata-first storage.",
            "typed_payload": {
                "task_state": title,
                "next_action": next_action,
                "status": "open",
            },
        },
        source_event_ids=[f"evt_{key}"],
        source_ref_ids=[f"src_{key}"],
        observed_at=observed_at,
    )


def test_hybrid_wrapper_forwards_temporal_and_session_scope_to_wrapped_adapter():
    from agent_knowledge.llm_brain_core.models import GraphMemoryResult

    class RecordingGraph:
        def __init__(self):
            self.calls = []

        def search_context(self, **kwargs):
            self.calls.append(dict(kwargs))
            return GraphMemoryResult(status="available", episodes=(), details=())

    graph = RecordingGraph()
    adapter = MetadataFirstHybridGraphAdapter(graph, text_mirror=None)
    session = "sha256:" + "1" * 64

    result = adapter.search_context(
        brain_id="/project/neurons",
        query="task",
        limit=5,
        as_of="2026-12-06T00:00:00+00:00",
        include_historical=True,
        session_id_hash=session,
    )

    assert result.status == "available"
    assert graph.calls == [{
        "brain_id": "/project/neurons",
        "query": "task",
        "entity_types": None,
        "limit": 5,
        "as_of": "2026-12-06T00:00:00+00:00",
        "include_historical": True,
        "session_id_hash": session,
    }]


def test_resolver_scope_reaches_wrapped_adapter_through_hybrid_wrapper():
    from agent_knowledge.llm_brain_core.graph_first_resolver import GraphFirstResolver
    from agent_knowledge.llm_brain_core.models import GraphMemoryResult

    class RecordingGraph:
        def __init__(self):
            self.calls = []

        def search_context(self, **kwargs):
            self.calls.append(dict(kwargs))
            return GraphMemoryResult(status="available", episodes=(), details=())

    class Store:
        def graph_projection_health(self, project, *, as_of=None, steward_only=False):
            assert project == "neurons" and steward_only is True
            return {"unprojected": False, "projection_lag_ms": None}

    graph = RecordingGraph()
    session = "sha256:" + "3" * 64
    resolver = GraphFirstResolver(
        Store(),
        MetadataFirstHybridGraphAdapter(graph, text_mirror=None),
    )

    result = resolver.resolve(
        project="neurons",
        query="task",
        as_of="2026-12-06T00:00:00+00:00",
        include_historical=True,
        session_id_hash=session,
    )

    assert result["metadata"]["graph_status"] == "available"
    assert graph.calls == [{
        "brain_id": "/project/neurons",
        "query": "task",
        "entity_types": None,
        "limit": 100,
        "as_of": "2026-12-06T00:00:00+00:00",
        "include_historical": True,
        "session_id_hash": session,
    }]


def test_hybrid_wrapper_exposes_probe_only_when_wrapped_backend_has_one():
    class ProbedGraph(FakeGraphMemoryAdapter):
        def projection_health(self, project):
            return {}

    probed = MetadataFirstHybridGraphAdapter(ProbedGraph(), text_mirror=None)
    assert callable(probed.projection_health)
    assert probed.projection_health("/project/neurons") == {}

    plain = MetadataFirstHybridGraphAdapter(FakeGraphMemoryAdapter(), text_mirror=None)
    assert getattr(plain, "projection_health", None) is None


def test_metadata_first_episode_preserves_nested_session_scope():
    episode = _task_episode()
    payload = dict(episode.payload)
    typed_payload = dict(payload["typed_payload"])
    session = "sha256:" + "4" * 64
    typed_payload["session_id_hash"] = session
    payload["typed_payload"] = typed_payload
    scoped = OntologyEpisode.from_payload(
        event_id=episode.event_id,
        entity_type=episode.entity_type,
        natural_id=episode.natural_id,
        payload=payload,
        source_event_ids=episode.source_event_ids,
        source_ref_ids=episode.source_ref_ids,
        observed_at=episode.observed_at,
    )

    metadata_episode = metadata_first_episode(scoped)

    assert metadata_episode.payload["session_id_hash"] == session
    assert "typed_payload" not in metadata_episode.payload


def test_hybrid_exact_join_applies_session_and_temporal_scope_with_unscoped_backend():
    graph = FakeGraphMemoryAdapter()
    mirror = InMemoryHybridTextMirror()
    adapter = MetadataFirstHybridGraphAdapter(graph, text_mirror=mirror)
    episode = _task_episode()
    payload = dict(episode.payload)
    typed_payload = dict(payload["typed_payload"])
    session = "sha256:" + "5" * 64
    other_session = "sha256:" + "6" * 64
    typed_payload["session_id_hash"] = session
    payload["typed_payload"] = typed_payload
    scoped = OntologyEpisode.from_payload(
        event_id=episode.event_id,
        entity_type=episode.entity_type,
        natural_id=episode.natural_id,
        payload=payload,
        source_event_ids=episode.source_event_ids,
        source_ref_ids=episode.source_ref_ids,
        observed_at=episode.observed_at,
    )
    adapter.upsert_episode(scoped)

    wrong_session = adapter.search_context(
        brain_id="/project/neurons",
        query="Restart Neo4j graph projection",
        entity_types=["Task"],
        limit=5,
        session_id_hash=other_session,
    )
    correct_session = adapter.search_context(
        brain_id="/project/neurons",
        query="Restart Neo4j graph projection",
        entity_types=["Task"],
        limit=5,
        session_id_hash=session,
    )
    before_valid = adapter.search_context(
        brain_id="/project/neurons",
        query="Restart Neo4j graph projection",
        entity_types=["Task"],
        limit=5,
        session_id_hash=session,
        as_of="2026-06-21T00:00:00+00:00",
    )

    assert wrong_session.episodes == ()
    assert [item.episode_id for item in correct_session.episodes] == [scoped.episode_id]
    assert before_valid.episodes == ()
