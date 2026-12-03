"""Pi timeline recall contract: adapter episodes and derived resolve cards."""

from __future__ import annotations

import hashlib
from types import SimpleNamespace

from agent_knowledge.llm_brain_core.graph_first_resolver import (
    is_session_graph_event,
    is_session_graph_fact,
    session_graph_timeline_card,
)
from agent_knowledge.llm_brain_core.pi_compact.adapter import (
    PiNeo4jGraphMemoryAdapter,
)
from agent_knowledge.llm_brain_core.pi_compact.neo4j_store import PiFactCandidate
from agent_knowledge.llm_brain_core.pi_compact.timeline import PiEventCandidate

_PROJECT = "neurons"
_SESSION = "sha256:" + "a" * 64
_EVENT = "sha256:" + "b" * 64
_FACT = "sha256:" + "c" * 64


def _hash(label: str) -> str:
    return "sha256:" + hashlib.sha256(label.encode("utf-8")).hexdigest()


class _FakePg:
    def __init__(self, accepted: set[str] | None = None) -> None:
        self.accepted = accepted or set()
        self.calls = 0

    def verify_committed_pi_supports(self, project, triples):
        self.calls += 1
        return {
            support_id
            for _window_id, _operation_id, support_id in triples
            if support_id in self.accepted
        }


class _FakeStore:
    def __init__(self, facts=(), events=()) -> None:
        self.facts = list(facts)
        self.events = list(events)
        self.fact_queries: list[str] = []
        self.event_queries: list[str] = []
        self.fact_filters: list[str] = []
        self.event_filters: list[str] = []

    def query_fact_candidates(self, project, query, **kwargs):
        self.fact_queries.append(query)
        self.fact_filters.append(str(kwargs.get("session_id_hash") or ""))
        return list(self.facts)

    def query_event_candidates(self, project, query, **kwargs):
        self.event_queries.append(query)
        self.event_filters.append(str(kwargs.get("session_id_hash") or ""))
        return list(self.events)


def _event(**overrides) -> PiEventCandidate:
    values = dict(
        event_id=_EVENT,
        project=_PROJECT,
        session_id_hash=_SESSION,
        provider="codex",
        role="work",
        ordinal=3,
        observed_at="2026-01-01T00:05:00Z",
        timestamp_quality="exact_turn_ts",
        content_hash=_hash("work"),
        work_kind="test",
        call_ref="pi_event:call-1",
        tool_name="shell",
        outcome="failed",
        command_summary="pytest -q",
        summary="3 failed",
        fact_ids=(_FACT,),
        fact_texts=("Tests failed after the edit",),
    )
    values.update(overrides)
    return PiEventCandidate(**values)


def _fact_candidate(*, fact_id: str = _FACT) -> PiFactCandidate:
    evidence = SimpleNamespace(
        support_id=_hash("support"),
        source_ordinal=1,
        redacted_utf8_start=0,
        redacted_utf8_end=3,
        quote_sha256=_hash("quote"),
        observed_at="2026-01-01T00:00:00Z",
        timestamp_quality="exact_turn_ts",
    )
    return PiFactCandidate(
        fact_id=fact_id,
        operation_id=_hash("op"),
        window_id=_hash("window"),
        subject_key="pi_subject:abc",
        predicate="decides",
        object_value="use sqlite",
        object_entity_key=None,
        fact_text="The user decided to use sqlite.",
        asserted_at="2026-01-01T00:00:00Z",
        timestamp_quality="exact_turn_ts",
        project=_PROJECT,
        provider="codex",
        session_id_hash=_SESSION,
        source_hash=_hash("source"),
        currentness="current",
        evidence_refs=(evidence,),
    )


def test_adapter_returns_only_requested_lane() -> None:
    store = _FakeStore(facts=[_fact_candidate()], events=[_event()])
    adapter = PiNeo4jGraphMemoryAdapter(store, _FakePg({_hash("support")}))

    events = adapter.search_context(
        brain_id=f"/project/{_PROJECT}",
        query="pytest",
        entity_types=["PiTimelineEvent"],
    )
    assert [episode.entity_type for episode in events.episodes] == ["PiTimelineEvent"]
    assert store.fact_queries == []

    facts = adapter.search_context(
        brain_id=f"/project/{_PROJECT}",
        query="sqlite",
        entity_types=["PiFact"],
    )
    assert [episode.entity_type for episode in facts.episodes] == ["PiFact"]
    assert store.event_queries == ["pytest"]


def test_adapter_passes_session_filter_to_both_lanes() -> None:
    store = _FakeStore(facts=[_fact_candidate()], events=[_event()])
    adapter = PiNeo4jGraphMemoryAdapter(store, _FakePg({_hash("support")}))

    result = adapter.search_context(
        brain_id=f"/project/{_PROJECT}",
        query="sqlite",
        session_id_hash=_SESSION,
    )

    assert result.status == "available"
    assert store.fact_filters == [_SESSION]
    assert store.event_filters == [_SESSION]


def test_adapter_returns_both_lanes_when_unfiltered() -> None:
    store = _FakeStore(facts=[_fact_candidate()], events=[_event()])
    adapter = PiNeo4jGraphMemoryAdapter(store, _FakePg({_hash("support")}))

    result = adapter.search_context(brain_id=f"/project/{_PROJECT}", query="sqlite")

    assert result.status == "available"
    assert {episode.entity_type for episode in result.episodes} == {
        "PiFact",
        "PiTimelineEvent",
    }


def test_event_episode_carries_session_provenance_and_no_source_text() -> None:
    adapter = PiNeo4jGraphMemoryAdapter(
        _FakeStore(events=[_event()]), _FakePg(), default_project=_PROJECT
    )
    episode = adapter.search_context(
        brain_id=f"/project/{_PROJECT}", query="pytest"
    ).episodes[0]

    assert is_session_graph_event(episode)
    assert not is_session_graph_fact(episode)
    payload = episode.payload
    assert payload["session_id_hash"] == _SESSION
    assert payload["role"] == "work"
    assert payload["call_ref"] == "pi_event:call-1"
    assert payload["fact_ids"] == [_FACT]
    assert "pytest -q" in payload["command_summary"]
    assert repr(payload).find("hello") == -1


def test_timeline_card_maps_work_and_prompt_provenance() -> None:
    adapter = PiNeo4jGraphMemoryAdapter(
        _FakeStore(events=[_event()]), _FakePg(), default_project=_PROJECT
    )
    episode = adapter.search_context(
        brain_id=f"/project/{_PROJECT}", query="pytest"
    ).episodes[0]

    card = session_graph_timeline_card(episode)

    assert card is not None
    assert card["card_type"] == "session_event"
    assert card["memory_id"] == "pi_event:" + _EVENT
    assert card["typed_payload"]["role"] == "work"
    assert card["typed_payload"]["action_kind"] == "test"
    assert card["typed_payload"]["call_ref"] == "pi_event:call-1"
    assert card["call_ref"] == "pi_event:call-1"
    assert card["typed_payload"]["project"] == _PROJECT
    assert card["typed_payload"]["session_id_hash"] == _SESSION
    assert card["project"] == _PROJECT
    assert card["session_id_hash"] == _SESSION
    assert "3 failed" in card["summary"]
    assert card["currentness"] == "current"


def test_fact_card_carries_session_provider_and_source_provenance() -> None:
    from agent_knowledge.llm_brain_core.graph_first_resolver import (
        session_graph_fact_card,
    )

    store = _FakeStore(facts=[_fact_candidate()])
    adapter = PiNeo4jGraphMemoryAdapter(store, _FakePg({_hash("support")}))
    episode = adapter.search_context(
        brain_id=f"/project/{_PROJECT}", query="sqlite", entity_types=["PiFact"]
    ).episodes[0]

    card = session_graph_fact_card(episode)

    assert card is not None
    typed = card["typed_payload"]
    assert typed["project"] == _PROJECT
    assert typed["session_id_hash"] == _SESSION
    assert typed["provider"] == "codex"
    assert typed["source_hash"] == _hash("source")


def test_card_memory_id_normalizes_existing_pi_prefixes() -> None:
    event_adapter = PiNeo4jGraphMemoryAdapter(
        _FakeStore(events=[_event(event_id="pi_event:" + _EVENT)]),
        _FakePg(),
        default_project=_PROJECT,
    )
    event_episode = event_adapter.search_context(
        brain_id=f"/project/{_PROJECT}", query="pytest"
    ).episodes[0]
    event_card = session_graph_timeline_card(event_episode)
    assert event_card is not None
    assert event_card["memory_id"] == "pi_event:" + _EVENT

    fact_adapter = PiNeo4jGraphMemoryAdapter(
        _FakeStore(facts=[_fact_candidate(fact_id="pi_fact:" + _FACT)]),
        _FakePg({_hash("support")}),
        default_project=_PROJECT,
    )
    fact_episode = fact_adapter.search_context(
        brain_id=f"/project/{_PROJECT}", query="sqlite", entity_types=["PiFact"]
    ).episodes[0]
    from agent_knowledge.llm_brain_core.graph_first_resolver import (
        session_graph_fact_card,
    )

    fact_card = session_graph_fact_card(fact_episode)
    assert fact_card is not None
    assert fact_card["memory_id"] == "pi_fact:" + _FACT


def test_timeline_card_rejects_malformed_event() -> None:
    adapter = PiNeo4jGraphMemoryAdapter(
        _FakeStore(events=[_event(role="unknown")]), _FakePg(), default_project=_PROJECT
    )
    result = adapter.search_context(brain_id=f"/project/{_PROJECT}", query="pytest")
    assert result.episodes == ()
