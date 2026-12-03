"""Implementation-branch contract tests for the Pi semantic graph read lane.

Run only when validating an implementation branch::

    PI_SEMANTIC_IMPL=1 PYTHONPATH=/path/to/impl/worker/lib \
      pytest tests/test_pi_semantic_graph_impl_contract.py -q

The same harness is deliberately test-only; it does not import production
clients or touch live CouchDB/PG/Neo4j.
"""

from __future__ import annotations

import json
import os

import pytest

from pi_semantic_graph_harness import (
    DEFAULT_QUERY_SET,
    _PROVENANCE_ALIASES,
    _first,
    _merged,
    build_episodes,
    load_query_set,
    resolver_supports_session_filter,
    run_query_set,
)

pytestmark = pytest.mark.skipif(
    os.environ.get("PI_SEMANTIC_IMPL") != "1",
    reason="set PI_SEMANTIC_IMPL=1 and PYTHONPATH to an implementation branch to validate it",
)


def _failure_text(report: dict) -> str:
    rows = [
        (case["id"], case["status"], case["reasons"])
        for case in report.get("cases", [])
        if case["status"] != "PASS"
    ]
    return json.dumps(rows, ensure_ascii=False, indent=2)


def test_full_query_set_against_implementation():
    report = run_query_set(DEFAULT_QUERY_SET, backend="resolver")
    assert report["summary"]["overall"] == "PASS", _failure_text(report)
    assert report["summary"]["acceptance_fail"] == 0, _failure_text(report)


def test_pi_fact_card_exposes_source_provenance():
    from agent_knowledge.llm_brain_core.graph_first_resolver import session_graph_fact_card

    dataset = load_query_set(DEFAULT_QUERY_SET)
    episode = next(
        item for item in build_episodes(dataset) if item.entity_type == "PiFact"
    )
    card = session_graph_fact_card(episode)
    assert card is not None
    merged = _merged(card)
    missing = [
        field
        for field in ("project", "provider", "session_id_hash")
        if _first(merged, _PROVENANCE_ALIASES[field]) is None
    ]
    assert not missing, f"session_graph_fact_card dropped source provenance: {missing}"
    supports = merged.get("supports") or merged.get("evidence") or []
    assert supports, "session_graph_fact_card dropped support locators"


def test_pi_fact_card_role_provenance_is_a_recorded_gap():
    """The timeline lane carries roles; PiFact role/action is not required here."""
    from agent_knowledge.llm_brain_core.graph_first_resolver import session_graph_fact_card

    dataset = load_query_set(DEFAULT_QUERY_SET)
    episode = next(
        item for item in build_episodes(dataset) if item.entity_type == "PiFact"
    )
    card = session_graph_fact_card(episode)
    merged = _merged(card or {})
    missing = [
        field
        for field in ("role", "action_kind")
        if _first(merged, _PROVENANCE_ALIASES[field]) is None
    ]
    if missing:
        # A gap is acceptable only because the prompt/work/response timeline lane
        # carries role/action and passes its own acceptance queries.
        assert missing == ["role", "action_kind"], missing


def test_legacy_episodic_is_not_a_pi_session_graph_fact():
    from agent_knowledge.llm_brain_core.graph_first_resolver import is_session_graph_fact

    dataset = load_query_set(DEFAULT_QUERY_SET)
    legacy = [item for item in build_episodes(dataset) if item.entity_type == "EpisodicNode"]
    assert legacy, "fixture must contain one legacy Episodic episode"
    assert not any(is_session_graph_fact(item) for item in legacy)


def test_session_filter_is_explicit_not_silently_ignored():
    report = run_query_set(DEFAULT_QUERY_SET, backend="resolver")
    gap = next(case for case in report["cases"] if case["id"] == "q_session_filter_unsupported")
    if resolver_supports_session_filter():
        assert gap["status"] in {"PASS", "FAIL"}, gap
    else:
        assert gap["status"] == "UNVERIFIED", gap
        assert "session_filter_unsupported" in gap["reasons"]


def _hash(char: str) -> str:
    return "sha256:" + char * 64


class _FeedStore:
    def __init__(self, documents):
        self.documents = list(documents)

    def iter_by_type(self, doc_type):
        return list(self.documents)


def _session_doc(session_hash: str, *, status: str = "active") -> dict:
    return {
        "_id": f"transcript_session:{session_hash[-8:]}",
        "session_id_hash": session_hash,
        "project": "neurons",
        "provider": "opencode",
        "source_status": status,
        "source_locator_hash": _hash("b"),
        "content_hash": _hash("c"),
        "observed_at_start": "2026-11-28T09:00:00+00:00",
        "observed_at_end": "2026-11-28T09:05:00+00:00",
    }


def _chunk(session_hash: str) -> dict:
    body = (
        f"session_id_hash: {session_hash}\n"
        "turn_start_index: 1\n\n"
        "user: backfill이 왜 멈췄어?\n\n"
        "assistant: lease 갱신 누락을 수정했어."
    )
    return {
        "session_id_hash": session_hash,
        "content_hash": _hash("d"),
        "body": body,
        "turn_start_index": 1,
        "turn_end_index": 2,
        "observed_at_start": "2026-11-28T09:00:00+00:00",
    }


def _patch_revision(monkeypatch, feed_module, chunks, bundles=()):
    from types import SimpleNamespace

    def resolve(*, session_id_hash, store):
        return SimpleNamespace(
            source_hash=_hash("e"),
            conversation_chunks=tuple(chunks),
            sessions=(
                {
                    "observed_at_start": "2026-11-28T09:00:00+00:00",
                    "observed_at_end": "2026-11-28T09:05:00+00:00",
                },
            ),
            tool_evidence_bundles=tuple(bundles),
        )

    monkeypatch.setattr(feed_module, "resolve_active_source_revision", resolve)


def test_couchdb_feed_selects_normal_session_and_excludes_permanent_quarantine(monkeypatch):
    from agent_knowledge.llm_brain_core.pi_compact import couchdb_feed

    normal = _hash("a")
    quarantined = _hash("f")
    bundle = {
        "session_id_hash": normal,
        "observed_at_start": "2026-11-28T09:02:00+00:00",
        "body": (
            "### 3 test/success\n"
            "- tool: shell\n"
            "- command: pytest -q\n"
            "- result: 1 passed\n"
        ),
    }
    _patch_revision(monkeypatch, couchdb_feed, [_chunk(normal)], bundles=(bundle,))
    selection = couchdb_feed.iter_eligible_session_candidates(
        _FeedStore([_session_doc(normal), _session_doc(quarantined, status="quarantined")]),
        project="neurons",
        limit=10,
    )
    assert [candidate.session_id_hash for candidate in selection.candidates] == [normal]
    assert any(
        exclusion.session_id_hash == quarantined
        and exclusion.reason_code == couchdb_feed.EXCLUSION_STATUS
        for exclusion in selection.exclusions
    )


def test_couchdb_feed_explicit_exclusion_is_not_silent(monkeypatch):
    from agent_knowledge.llm_brain_core.pi_compact import couchdb_feed

    session_hash = _hash("a")
    _patch_revision(monkeypatch, couchdb_feed, [_chunk(session_hash)])
    selection = couchdb_feed.iter_eligible_session_candidates(
        _FeedStore([_session_doc(session_hash)]),
        project="neurons",
        limit=10,
        excluded_session_hashes=[session_hash],
    )
    assert selection.candidates == ()
    assert any(
        exclusion.reason_code == couchdb_feed.EXCLUSION_EXPLICIT
        for exclusion in selection.exclusions
    )


def test_couchdb_feed_rejects_unstructured_chunk_instead_of_guessing(monkeypatch):
    from agent_knowledge.llm_brain_core.pi_compact import couchdb_feed

    session_hash = _hash("a")
    bad_chunk = _chunk(session_hash)
    bad_chunk["body"] = "free-form text without a role block"
    _patch_revision(monkeypatch, couchdb_feed, [bad_chunk])
    selection = couchdb_feed.iter_eligible_session_candidates(
        _FeedStore([_session_doc(session_hash)]),
        project="neurons",
        limit=10,
    )
    assert selection.candidates == ()
    assert any(
        exclusion.reason_code == couchdb_feed.EXCLUSION_ROLE_STRUCTURE_MISSING
        for exclusion in selection.exclusions
    )


def test_timeline_distinguishes_prompt_work_and_response(monkeypatch):
    from agent_knowledge.llm_brain_core.pi_compact import couchdb_feed, timeline

    session_hash = _hash("a")
    bundle = {
        "session_id_hash": session_hash,
        "observed_at_start": "2026-11-28T09:02:00+00:00",
        "body": (
            "### 3 test/success\n"
            "- tool: shell\n"
            "- command: pytest worker/tests/test_pi_graph_resolver.py\n"
            "- result: 18 passed\n"
        ),
    }
    _patch_revision(monkeypatch, couchdb_feed, [_chunk(session_hash)], bundles=(bundle,))
    selection = couchdb_feed.iter_eligible_session_candidates(
        _FeedStore([_session_doc(session_hash)]),
        project="neurons",
        limit=10,
    )
    candidate = selection.candidates[0]
    snapshot = couchdb_feed.build_source_snapshot(candidate)
    session_timeline = timeline.build_session_timeline(candidate, snapshot)
    roles = {event.role for event in session_timeline.events}
    assert roles == {"prompt", "work", "response"}
    work = next(event for event in session_timeline.events if event.role == "work")
    assert work.work_kind == "test"
    assert work.tool_name == "shell"
    assert work.outcome == "success"
    assert work.ordinal == 3
    response = next(event for event in session_timeline.events if event.role == "response")
    assert response.ordinal == 2
    assert response.content_hash.startswith("sha256:")


def test_timeline_adapter_exposes_prompt_work_and_response():
    from agent_knowledge.llm_brain_core.pi_compact.adapter import PiNeo4jGraphMemoryAdapter
    from pi_semantic_graph_harness import FixtureTimelineStore, build_timeline_events

    dataset = load_query_set(DEFAULT_QUERY_SET)
    store = FixtureTimelineStore(build_timeline_events(dataset), dataset)
    adapter = PiNeo4jGraphMemoryAdapter(store=store, pg=object())
    result = adapter.search_context(
        brain_id="/project/neurons",
        query="*",
        limit=20,
        entity_types=["PiTimelineEvent"],
    )
    assert result.status == "available", result.details
    roles = {episode.payload.get("role") for episode in result.episodes}
    assert roles == {"prompt", "work", "response"}
    prompt = next(
        episode for episode in result.episodes if episode.payload.get("role") == "prompt"
    )
    assert prompt.entity_type == "PiTimelineEvent"
    assert prompt.payload.get("session_id_hash") == dataset["sessions"][0]["session_id_hash"]
    assert prompt.payload.get("provider") == "opencode"


def test_timeline_resolver_returns_prompt_work_response_items():
    from pi_semantic_graph_harness import FixtureTimelineStore, _resolve_timeline, build_timeline_events

    dataset = load_query_set(DEFAULT_QUERY_SET)
    store = FixtureTimelineStore(build_timeline_events(dataset), dataset)
    query = next(item for item in dataset["queries"] if item["id"] == "t_user_prompt_neurons")
    result = _resolve_timeline(query, store, dataset)
    assert result["items"], "GraphFirstResolver dropped PiTimelineEvent candidates"
    item = result["items"][0]
    payload = item.get("typed_payload") or {}
    assert payload.get("role") == "prompt"
    assert payload.get("session_id_hash") == dataset["sessions"][0]["session_id_hash"]
    assert payload.get("ordinal") == 1


def test_timeline_event_is_not_classified_as_a_pi_fact():
    from agent_knowledge.llm_brain_core.graph_first_resolver import (
        is_session_graph_event,
        is_session_graph_fact,
    )
    from agent_knowledge.llm_brain_core.pi_compact.adapter import PiNeo4jGraphMemoryAdapter
    from pi_semantic_graph_harness import FixtureTimelineStore, build_timeline_events

    dataset = load_query_set(DEFAULT_QUERY_SET)
    store = FixtureTimelineStore(build_timeline_events(dataset), dataset)
    adapter = PiNeo4jGraphMemoryAdapter(store=store, pg=object())
    result = adapter.search_context(
        brain_id="/project/neurons", query="*", limit=20, entity_types=["PiTimelineEvent"]
    )
    episode = next(item for item in result.episodes if item.payload.get("role") == "prompt")
    assert is_session_graph_event(episode)
    assert not is_session_graph_fact(episode), (
        "PiTimelineEvent is being treated as PiFact; _join_graph_candidates will drop it "
        "because session_graph_fact_card returns None"
    )


def test_timeline_card_exposes_project_provenance():
    from agent_knowledge.llm_brain_core.graph_first_resolver import (
        session_graph_timeline_card,
    )
    from agent_knowledge.llm_brain_core.pi_compact.adapter import PiNeo4jGraphMemoryAdapter
    from pi_semantic_graph_harness import FixtureTimelineStore, build_timeline_events

    dataset = load_query_set(DEFAULT_QUERY_SET)
    store = FixtureTimelineStore(build_timeline_events(dataset), dataset)
    adapter = PiNeo4jGraphMemoryAdapter(store=store, pg=object())
    result = adapter.search_context(
        brain_id="/project/neurons", query="*", limit=20, entity_types=["PiTimelineEvent"]
    )
    episode = next(item for item in result.episodes if item.payload.get("role") == "prompt")
    card = session_graph_timeline_card(episode)
    assert card is not None
    assert card["typed_payload"].get("project") == "neurons"


def test_timeline_orders_and_links_work_without_fabricated_timestamps(monkeypatch):
    from agent_knowledge.llm_brain_core.pi_compact import couchdb_feed, timeline

    session_hash = _hash("a")
    timed_bundle = {
        "session_id_hash": session_hash,
        "observed_at_start": "2026-11-28T09:02:00+00:00",
        "body": (
            "### 3 test/success\n"
            "- tool: shell\n"
            "- command: pytest worker/tests/test_pi_graph_resolver.py\n"
            "- result: 18 passed\n"
        ),
    }
    untimed_bundle = {
        "session_id_hash": session_hash,
        "body": (
            "### 7 edit/success\n"
            "- tool: editor\n"
            "- command: edit adapter.py\n"
            "- result: updated\n"
        ),
    }
    _patch_revision(
        monkeypatch,
        couchdb_feed,
        [_chunk(session_hash)],
        bundles=(timed_bundle, untimed_bundle),
    )
    selection = couchdb_feed.iter_eligible_session_candidates(
        _FeedStore([_session_doc(session_hash)]),
        project="neurons",
        limit=10,
    )
    candidate = selection.candidates[0]
    snapshot = couchdb_feed.build_source_snapshot(candidate)
    session_timeline = timeline.build_session_timeline(candidate, snapshot)

    timed = next(event for event in session_timeline.events if event.ordinal == 3)
    untimed = next(event for event in session_timeline.events if event.ordinal == 7)
    assert timed.role == "work"
    assert timed.tool_name == "shell"
    assert "pytest" in timed.command_summary
    assert timed.outcome == "success"
    assert timed.observed_at == "2026-11-28T09:02:00+00:00"
    assert untimed.role == "work"
    assert untimed.observed_at is None
    assert untimed.timestamp_quality == "missing"

    ordered = sorted(session_timeline.events, key=lambda event: event.ordering_key())
    ordinals = [event.ordinal for event in ordered]
    assert ordinals.index(1) < ordinals.index(2) < ordinals.index(3)
    assert ordinals[-1] == 7, "untimed work must not be given a fabricated timestamp"
    assert len([event for event in session_timeline.events if event.role == "work"]) == 2


def test_tool_evidence_repair_dry_run_reports_missing_target(tmp_path):
    from agent_knowledge.couchdb_source.migration_cli import run_tool_evidence
    from agent_knowledge.couchdb_source.source_store import InMemoryCouchDBSourceStore

    target = "sha256:001d3a1df61c8d05582d993034476e755ba5e17793595ca2db3c84849fc8c523"
    report = run_tool_evidence(
        store=InMemoryCouchDBSourceStore(),
        roots={"codex": tmp_path},
        providers=["codex"],
        session_id_hashes=[target],
    )
    assert report["requested_sessions"] == 1
    assert report["missing_sessions"] == [target]
    assert report["bundles"] == 0
    assert report["errors"] == 0
