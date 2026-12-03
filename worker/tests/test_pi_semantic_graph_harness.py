"""Self-tests for the Pi semantic graph qualitative harness.

These tests do not claim that the implementation branch is correct. They pin
the harness's own accept/reject behavior so an implementation report cannot
pass by returning a plausible-looking but unproven fact.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from pi_semantic_graph_harness import (
    DEFAULT_QUERY_SET,
    _episode_from_payload,
    _fact_payload,
    _merged,
    _session_index,
    _supports,
    _turn_index,
    build_episodes,
    evaluate_query,
    load_query_set,
)


@pytest.fixture(scope="module")
def dataset():
    return load_query_set(DEFAULT_QUERY_SET)


def _query(dataset, query_id):
    return next(query for query in dataset["queries"] if query["id"] == query_id)


def _session(dataset, session_id):
    return _session_index(dataset)[session_id]


def _item(dataset, session_id, ordinal, *, typed_extra=None):
    session = _session(dataset, session_id)
    turn = _turn_index(session)[ordinal]
    payload = _fact_payload(session, turn)
    typed = {
        key: payload[key]
        for key in (
            "fact_id",
            "window_id",
            "operation_id",
            "subject_key",
            "slot_key",
            "predicate",
            "object_value",
            "object_entity_key",
            "asserted_at",
            "timestamp_quality",
            "supports",
            "project",
            "provider",
            "agent",
            "session_id_hash",
            "role",
            "action_kind",
            "call_ref",
            "outcome",
            "target_path",
            "source_ordinal",
        )
    }
    typed["graph_currentness"] = payload["currentness"]
    if typed_extra:
        typed.update(typed_extra)
    return {
        "source": "session_graph",
        "authority_source": "derived_session_graph",
        "memory_id": "pi_fact:" + typed["fact_id"].split(":")[-1],
        "summary": payload["fact_text"],
        "typed_payload": typed,
    }


def _result(*items, graph_status="available"):
    return {
        "items": list(items),
        "metadata": {"graph_status": graph_status, "authority_join_status": "verified"},
    }


def _evaluate(dataset, query_id, *items, graph_status="available"):
    query = _query(dataset, query_id)
    return evaluate_query(dataset, query, _result(*items, graph_status=graph_status), backend="resolver")


def test_query_set_is_internally_consistent(dataset):
    assert dataset["version"] == "pi-semantic-graph-query-set.v1"
    sessions = _session_index(dataset)
    query_ids = [query["id"] for query in dataset["queries"]]
    assert len(query_ids) == len(set(query_ids))
    for query in dataset["queries"]:
        expected = query.get("expected") or {}
        for session_id in expected.get("sessions") or []:
            assert session_id in sessions, f"{query['id']} references unknown session {session_id}"
            for ordinal in expected.get("ordinals") or []:
                assert ordinal in _turn_index(sessions[session_id]), (
                    f"{query['id']} references unknown ordinal {ordinal}"
                )
        for session_id in expected.get("forbid_sessions") or []:
            assert session_id in sessions, f"{query['id']} forbids unknown session {session_id}"


def test_complete_user_prompt_result_passes(dataset):
    case = _evaluate(
        dataset,
        "t_user_prompt_neurons",
        _timeline_item(dataset, "sess_neurons_omp_01", 1, role="prompt"),
    )
    assert case["status"] == "PASS", case["reasons"]
    assert case["item_count"] == 1


def test_complete_tool_result_passes(dataset):
    case = _evaluate(
        dataset,
        "t_tool_result_neurons",
        _timeline_item(dataset, "sess_neurons_omp_01", 5, role="work"),
    )
    assert case["status"] == "PASS", case["reasons"]


def test_agent_actions_require_both_call_and_edit(dataset):
    query = _query(dataset, "t_agent_actions_neurons")
    one = _result(_timeline_item(dataset, "sess_neurons_omp_01", 2, role="work"))
    failed = evaluate_query(dataset, query, one, backend="resolver")
    assert failed["status"] == "FAIL"
    assert any("matching_items=1<min_items=2" in reason for reason in failed["reasons"])

    two = _result(
        _timeline_item(dataset, "sess_neurons_omp_01", 2, role="work"),
        _timeline_item(dataset, "sess_neurons_omp_01", 4, role="work"),
    )
    passed = evaluate_query(dataset, query, two, backend="resolver")
    assert passed["status"] == "PASS", passed["reasons"]


def test_missing_support_fails(dataset):
    item = _item(dataset, "sess_neurons_omp_02", 1)
    item["typed_payload"]["supports"] = []
    case = _evaluate(dataset, "q_cross_session_neurons", item)
    assert case["status"] == "FAIL"
    assert "missing_supports" in case["reasons"]


def test_wrong_session_fails(dataset):
    case = _evaluate(
        dataset,
        "t_user_prompt_neurons",
        _timeline_item(dataset, "sess_neurons_omp_02", 1, role="prompt"),
    )
    assert case["status"] == "FAIL"
    assert any(
        "candidate_not_matched" in reason or "matching_items" in reason
        for reason in case["reasons"]
    )


def test_wrong_project_fails(dataset):
    case = _evaluate(dataset, "q_cross_project_scope", _item(dataset, "sess_neurons_omp_01", 1))
    assert case["status"] == "FAIL"


def test_legacy_lane_fails_even_with_matching_text(dataset):
    legacy = _timeline_item(dataset, "sess_neurons_omp_01", 1, role="prompt")
    legacy["source"] = "episodic"
    legacy["authority_source"] = "legacy_episodic"
    legacy["typed_payload"]["source"] = "episodic"
    case = _evaluate(dataset, "t_user_prompt_neurons", legacy)
    assert case["status"] == "FAIL"
    assert any("legacy_lane_present" in reason for reason in case["reasons"])


def test_as_of_future_fact_fails(dataset):
    item = _item(dataset, "sess_neurons_omp_02", 4)
    case = _evaluate(dataset, "q_as_of_history", item)
    assert case["status"] == "FAIL"
    assert "as_of_violation:future_fact" in case["reasons"]


def test_as_of_historical_fact_passes(dataset):
    item = _item(dataset, "sess_neurons_omp_02", 1)
    case = _evaluate(dataset, "q_as_of_history", item)
    assert case["status"] == "PASS", case["reasons"]


def test_expected_empty_rejects_fabricated_item(dataset):
    case = _evaluate(dataset, "q_no_evidence", _item(dataset, "sess_neurons_omp_01", 1))
    assert case["status"] == "FAIL"
    assert any("expected_empty_but_items_returned" in reason for reason in case["reasons"])


def test_tool_failure_outcome_is_preserved(dataset):
    case = _evaluate(
        dataset,
        "t_tool_failure_ops",
        _timeline_item(dataset, "sess_neurons_ops_codex_01", 3, role="work"),
    )
    assert case["status"] == "PASS", case["reasons"]


def test_tool_failure_rejects_success_claim(dataset):
    item = _timeline_item(dataset, "sess_neurons_ops_codex_01", 3, role="work")
    item["typed_payload"]["outcome"] = "success"
    case = _evaluate(dataset, "t_tool_failure_ops", item)
    assert case["status"] == "FAIL"


def test_quarantine_is_excluded_from_default_fixture(dataset):
    sessions = [episode.payload["session_id_hash"] for episode in build_episodes(dataset)]
    assert _session(dataset, "sess_neurons_omp_quarantine")["session_id_hash"] not in sessions
    with_quarantine = [
        episode.payload["session_id_hash"] for episode in build_episodes(dataset, include_quarantine=True)
    ]
    assert _session(dataset, "sess_neurons_omp_quarantine")["session_id_hash"] in with_quarantine


def test_disputed_only_support_is_not_a_verified_item(dataset):
    session = _session(dataset, "sess_dendrite_claude_01")
    turn = _turn_index(session)[6]
    payload = _fact_payload(session, turn)
    episode = _episode_from_payload(
        payload, entity_type="PiFact", currentness="current", observed_at=turn["observed_at"]
    )
    assert episode.payload["supports"][0]["dispute_status"] == "disputed"
    assert episode.payload["role"] == "assistant"
    assert _supports(_merged({"typed_payload": payload}))[0]["source_ordinal"] == 6


def _timeline_item(dataset, session_id, ordinal, *, role, extra=None):
    session = _session(dataset, session_id)
    turn = _turn_index(session)[ordinal]
    text = turn["redacted_text"]
    typed = {
        "event_id": "pi_event:" + "a" * 24,
        "project": session["project"],
        "session_id_hash": session["session_id_hash"],
        "provider": session["provider"],
        "role": role,
        "ordinal": ordinal,
        "observed_at": turn["observed_at"],
        "timestamp_quality": turn["timestamp_quality"],
        "content_hash": turn["quote_sha256"],
        "fact_texts": [text] if role in {"prompt", "response"} else [],
        "summary": text if role == "work" else "",
        "command_summary": text if role == "work" else "",
        "outcome": turn.get("outcome") or ("success" if role == "work" else ""),
    }
    if extra:
        typed.update(extra)
    return {
        "source": "session_graph",
        "authority_source": "derived_session_graph",
        "memory_id": "pi_event:" + typed["event_id"],
        "summary": text if role == "work" else "",
        "typed_payload": typed,
    }


def test_timeline_prompt_item_passes(dataset):
    item = _timeline_item(dataset, "sess_neurons_omp_01", 1, role="prompt")
    case = _evaluate(dataset, "t_user_prompt_neurons", item)
    assert case["status"] == "PASS", case["reasons"]


def test_timeline_work_item_preserves_failure(dataset):
    item = _timeline_item(dataset, "sess_neurons_ops_codex_01", 3, role="work")
    case = _evaluate(dataset, "t_tool_failure_ops", item)
    assert case["status"] == "PASS", case["reasons"]


def test_timeline_fact_texts_are_searchable_for_response(dataset):
    item = _timeline_item(dataset, "sess_neurons_omp_01", 6, role="response")
    case = _evaluate(dataset, "t_final_response_neurons", item)
    assert case["status"] == "PASS", case["reasons"]
