"""Pi timeline recall contract: adapter episodes and derived resolve cards."""

from __future__ import annotations

import hashlib
from dataclasses import replace
from types import SimpleNamespace

from agent_knowledge.llm_brain_core.graph_first_resolver import (
    is_session_graph_event,
    is_session_graph_fact,
    session_graph_timeline_card,
)
from agent_knowledge.llm_brain_core.pi_compact.adapter import (
    PiNeo4jGraphMemoryAdapter,
)
import pytest

from agent_knowledge.llm_brain_core.pi_compact.adapter import PiVerificationError
from agent_knowledge.llm_brain_core.pi_compact.neo4j_store import (
    PiEventCandidate,
    PiFactCandidate,
)

_PROJECT = "neurons"
_SESSION = "sha256:" + "a" * 64
_EVENT = "sha256:" + "b" * 64
_FACT = "sha256:" + "c" * 64
_VERSION = "sha256:" + "d" * 64
_OTHER_VERSION = "sha256:" + "e" * 64


def _hash(label: str) -> str:
    return "sha256:" + hashlib.sha256(label.encode("utf-8")).hexdigest()


class _FakePg:
    def __init__(self, accepted: set[str] | None = None, *, version=_VERSION) -> None:
        self.accepted = accepted or set()
        self.calls = 0
        self.version = version
        self.generation = 7
        self.snapshots = 0
        self.scopes = []

    def read_pi_version_snapshot(self, project):
        self.snapshots += 1
        return SimpleNamespace(
            project=project, active_version_key=self.version,
            write_version_key=self.version, generation=self.generation,
            registry_epoch=1,
        )

    def verify_fenced_pi_supports(
        self, project, triples, *, version_key, generation, session_id_hash=None,
    ):
        self.calls += 1
        self.scopes.append((project, version_key, generation, session_id_hash))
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
        self.fact_scopes = []
        self.event_scopes = []

    def query_fact_candidates(self, project, query, **kwargs):
        self.fact_queries.append(query)
        self.fact_filters.append(str(kwargs.get("session_id_hash") or ""))
        self.fact_scopes.append(kwargs)
        return list(self.facts)

    def query_event_candidates(self, project, query, **kwargs):
        self.event_queries.append(query)
        self.event_filters.append(str(kwargs.get("session_id_hash") or ""))
        self.event_scopes.append(kwargs)
        return list(self.events)


def _event(**overrides) -> PiEventCandidate:
    values = dict(
        event_id=_EVENT,
        version_key=_VERSION,
        generation=7,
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
        fact_ids=(),
        fact_texts=(),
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
        version_key=_VERSION,
        generation=7,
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


def test_attached_timeline_fact_requires_pg_verified_support() -> None:
    triple = (_hash("window"), _hash("op"), _hash("support"))
    event = _event(role="response", fact_ids=(_FACT,), fact_texts=("synthetic fact",),
                   support_triples=(triple,))
    accepted = PiNeo4jGraphMemoryAdapter(
        _FakeStore(events=[event]), _FakePg({_hash("support")}), read_allowlist=(_PROJECT,)
    )
    result = accepted.search_context(brain_id=_PROJECT, query="fact", entity_types=["PiTimelineEvent"])
    assert result.status == "available" and result.episodes[0].payload["fact_ids"] == [_FACT]
    denied = PiNeo4jGraphMemoryAdapter(
        _FakeStore(events=[event]), _FakePg(), read_allowlist=(_PROJECT,)
    )
    result = denied.search_context(brain_id=_PROJECT, query="fact", entity_types=["PiTimelineEvent"])
    assert result.status == "error" and result.episodes == ()


def test_adapter_returns_only_requested_lane() -> None:
    store = _FakeStore(facts=[_fact_candidate()], events=[_event()])
    adapter = PiNeo4jGraphMemoryAdapter(store, _FakePg({_hash("support")}), read_allowlist=(_PROJECT,))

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
    adapter = PiNeo4jGraphMemoryAdapter(store, _FakePg({_hash("support")}), read_allowlist=(_PROJECT,))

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
    adapter = PiNeo4jGraphMemoryAdapter(store, _FakePg({_hash("support")}), read_allowlist=(_PROJECT,))

    result = adapter.search_context(brain_id=f"/project/{_PROJECT}", query="sqlite")

    assert result.status == "available"
    assert {episode.entity_type for episode in result.episodes} == {
        "PiFact",
        "PiTimelineEvent",
    }


def test_event_episode_carries_session_provenance_and_no_source_text() -> None:
    adapter = PiNeo4jGraphMemoryAdapter(
        _FakeStore(events=[_event()]), _FakePg(), default_project=_PROJECT, read_allowlist=(_PROJECT,)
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
    assert payload["fact_ids"] == []
    assert "pytest -q" in payload["command_summary"]
    assert repr(payload).find("hello") == -1


def test_timeline_card_maps_work_and_prompt_provenance() -> None:
    adapter = PiNeo4jGraphMemoryAdapter(
        _FakeStore(events=[_event()]), _FakePg(), default_project=_PROJECT, read_allowlist=(_PROJECT,)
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
    adapter = PiNeo4jGraphMemoryAdapter(store, _FakePg({_hash("support")}), read_allowlist=(_PROJECT,))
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
        read_allowlist=(_PROJECT,),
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
        read_allowlist=(_PROJECT,),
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
        _FakeStore(events=[_event(role="unknown")]),
        _FakePg(),
        default_project=_PROJECT,
        read_allowlist=(_PROJECT,),
    )
    result = adapter.search_context(brain_id=f"/project/{_PROJECT}", query="pytest")
    assert result.episodes == ()


@pytest.mark.parametrize("version", [_VERSION, _OTHER_VERSION])
def test_registry_active_version_selects_one_fact_and_timeline_projection(version) -> None:
    class VersionedStore(_FakeStore):
        def query_fact_candidates(self, project, query, **kwargs):
            return [
                item for item in super().query_fact_candidates(project, query, **kwargs)
                if item.version_key == kwargs["version_key"]
            ]

        def query_event_candidates(self, project, query, **kwargs):
            return [
                item for item in super().query_event_candidates(project, query, **kwargs)
                if item.version_key == kwargs["version_key"]
            ]

    store = VersionedStore(
        facts=[
            replace(_fact_candidate(), version_key=v, fact_text=f"Decision {i}")
            for i, v in enumerate((_VERSION, _OTHER_VERSION))
        ],
        events=[
            _event(version_key=v, summary=f"Work {i}")
            for i, v in enumerate((_VERSION, _OTHER_VERSION))
        ],
    )
    pg = _FakePg({_hash("support")}, version=version)
    adapter = PiNeo4jGraphMemoryAdapter(store, pg, read_allowlist=(_PROJECT,))
    index = (_VERSION, _OTHER_VERSION).index(version)
    result = adapter.search_context(
        brain_id=_PROJECT, query="decision", session_id_hash=_SESSION,
    )
    assert result.status == "available"
    assert [ep.payload.get("fact_text", ep.payload.get("summary")) for ep in result.episodes] == [
        f"Decision {index}", f"Work {index}",
    ]
    assert pg.snapshots == 2
    assert pg.scopes == [(_PROJECT, version, 7, _SESSION)]
    assert store.fact_scopes[0]["version_key"] == store.event_scopes[0]["version_key"] == version
    assert store.fact_scopes[0]["generation"] == store.event_scopes[0]["generation"] == 7


@pytest.mark.parametrize("lane", ["PiFact", "PiTimelineEvent", None])
@pytest.mark.parametrize("by_ids", [False, True])
@pytest.mark.parametrize("change", ["generation", "version", "unavailable"])
def test_registry_change_discards_entire_read(lane, by_ids, change) -> None:
    class SwitchingPg(_FakePg):
        def read_pi_version_snapshot(self, project):
            if self.snapshots:
                if change == "generation":
                    self.generation += 1
                elif change == "version":
                    self.version = _OTHER_VERSION
                else:
                    raise RuntimeError("private backend detail")
            return super().read_pi_version_snapshot(project)

    pg = SwitchingPg({_hash("support")})
    store = _FakeStore(facts=[_fact_candidate()], events=[_event()])
    adapter = PiNeo4jGraphMemoryAdapter(store, pg, read_allowlist=(_PROJECT,))
    kwargs = {"brain_id": _PROJECT, "entity_types": [lane] if lane else None}
    if by_ids:
        with pytest.raises(PiVerificationError, match="pi graph unavailable"):
            adapter.get_episodes_by_ids([_FACT, "pi_event:" + _EVENT], **kwargs)
    else:
        result = adapter.search_context(query="decision", **kwargs)
        assert result.status == "error"
        assert result.episodes == ()
        assert result.details == ("pi_unavailable",)
    assert all(scope["version_key"] == _VERSION for scope in store.fact_scopes + store.event_scopes)
    assert all(scope["generation"] == 7 for scope in store.fact_scopes + store.event_scopes)


@pytest.mark.parametrize("by_ids", [False, True])
@pytest.mark.parametrize("lane", ["fact", "event"])
@pytest.mark.parametrize("invalid", ["missing_version", "wrong_version", "wrong_project", "duplicate"])
def test_invalid_or_ambiguous_candidate_is_unavailable(by_ids, lane, invalid) -> None:
    candidate = _fact_candidate() if lane == "fact" else _event()
    if invalid == "missing_version":
        candidate = replace(candidate, version_key="")
    elif invalid == "wrong_version":
        candidate = replace(candidate, version_key=_OTHER_VERSION)
    elif invalid == "wrong_project":
        candidate = replace(candidate, project="other")
    rows = [candidate, candidate] if invalid == "duplicate" else [candidate]
    store = _FakeStore(**{f"{lane}s": rows})
    adapter = PiNeo4jGraphMemoryAdapter(store, _FakePg({_hash("support")}), read_allowlist=(_PROJECT,))
    if by_ids:
        with pytest.raises(PiVerificationError):
            adapter.get_episodes_by_ids(
                [_FACT if lane == "fact" else "pi_event:" + _EVENT], brain_id=_PROJECT,
            )
    else:
        result = adapter.search_context(brain_id=_PROJECT, query="decision")
        assert result.status == "error"
        assert result.episodes == ()


@pytest.mark.parametrize("by_ids", [False, True])
@pytest.mark.parametrize("invalid", ["unregistered", "bad_version", "bad_generation", "wrong_project", "pinned_inactive"])
def test_registry_unavailable_never_falls_back_to_configured_version(by_ids, invalid) -> None:
    class InvalidPg(_FakePg):
        def read_pi_version_snapshot(self, project):
            if invalid == "unregistered":
                raise RuntimeError("private backend detail")
            snapshot = super().read_pi_version_snapshot(project)
            if invalid == "bad_version":
                snapshot.active_version_key = ""
            elif invalid == "bad_generation":
                snapshot.generation = True
            elif invalid == "wrong_project":
                snapshot.project = "other"
            return snapshot

    store = _FakeStore(facts=[_fact_candidate()], events=[_event()])
    adapter = PiNeo4jGraphMemoryAdapter(
        store, InvalidPg({_hash("support")}),
        version_key=_OTHER_VERSION if invalid == "pinned_inactive" else _VERSION,
        read_allowlist=(_PROJECT,),
    )
    if by_ids:
        with pytest.raises(PiVerificationError):
            adapter.get_episodes_by_ids([_FACT, "pi_event:" + _EVENT], brain_id=_PROJECT)
    else:
        result = adapter.search_context(brain_id=_PROJECT, query="decision")
        assert result.status == "error"
        assert result.episodes == ()
    assert store.fact_queries == store.event_queries == []


def test_exact_id_read_preserves_requested_order_and_scopes_both_lanes() -> None:
    pg = _FakePg({_hash("support")})
    store = _FakeStore(facts=[_fact_candidate()], events=[_event()])
    adapter = PiNeo4jGraphMemoryAdapter(store, pg, read_allowlist=(_PROJECT,))
    episodes = adapter.get_episodes_by_ids(
        ["pi_event:" + _EVENT, _FACT, _FACT], brain_id=_PROJECT,
    )
    assert [ep.entity_type for ep in episodes] == ["PiTimelineEvent", "PiFact", "PiFact"]
    assert pg.snapshots == 2
    assert pg.scopes == [(_PROJECT, _VERSION, 7, None)]
    assert store.fact_scopes[0]["version_key"] == store.event_scopes[0]["version_key"] == _VERSION
    assert store.fact_scopes[0]["generation"] == store.event_scopes[0]["generation"] == 7


@pytest.mark.parametrize("lane", ["PiFact", "PiTimelineEvent"])
def test_session_scope_mismatch_is_unavailable(lane) -> None:
    store = _FakeStore(facts=[_fact_candidate()], events=[_event()])
    adapter = PiNeo4jGraphMemoryAdapter(store, _FakePg({_hash("support")}), read_allowlist=(_PROJECT,))
    result = adapter.search_context(
        brain_id=_PROJECT, query="decision", entity_types=[lane],
        session_id_hash=_hash("other_session"),
    )
    assert result.status == "error"
    assert result.episodes == ()
