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


def test_pi_fact_card_exposes_required_provenance():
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
        for field in ("project", "provider", "session_id_hash", "role", "action_kind")
        if _first(merged, _PROVENANCE_ALIASES[field]) is None
    ]
    assert not missing, f"session_graph_fact_card dropped provenance fields: {missing}"
    supports = merged.get("supports") or merged.get("evidence") or []
    assert supports, "session_graph_fact_card dropped support locators"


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
