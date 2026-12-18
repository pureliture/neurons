"""Phase 1 relationship graph fixture tests.

No live PostgreSQL, cluster, network or LLM call is used. Provider fixtures are
in-memory or ``tmp_path`` files, and the PgGraphStore write path runs against a
strict in-memory fake connection that enforces the checked-in schema's identity,
scope, foreign-key and natural-key constraints.
"""

from __future__ import annotations

import ast
from dataclasses import replace
import hashlib
import json
from pathlib import Path
import re

import pytest
import zstandard

from agent_knowledge.llm_brain_core.pi_compact.pg_pi_store import PgPiStore
from agent_knowledge.postgres_store.pg_graph_store import (
    GraphNodeIdentityConflictError,
    GraphStoreError,
    PgGraphStore,
)
from agent_knowledge.relationship_graph import (
    RG_PHASE1_EDGE_TYPES,
    RG_PHASE1_NODE_LABELS,
    EventNode,
    MentionMeta,
    RelationshipGraphValidationError,
    SessionEvents,
    build_edge_props,
    build_node_props,
    build_session_graph,
    compute_relationship_version_key,
    extract_phase1_relationship_graph,
    merge_edge_evidence,
    normalize_repo_relative_path,
    normalize_utc_timestamp,
    serialize_natural_key,
)
from agent_knowledge.relationship_graph.builder import build_session_graph as _build
from agent_knowledge.relationship_graph.pg_writer import RelationshipGraphPgWriter
from agent_knowledge.relationship_graph.schema import (
    KeyCoverageStats,
    RgEdge,
    RgNode,
    compute_rg_node_id,
    validate_phase1_graph,
)
from agent_knowledge.session_memory.transcript_model import (
    TranscriptSession,
    TranscriptToolEvent,
    TranscriptTurn,
)
from agent_knowledge.session_memory.transcript_parsers import ParsedTranscript

PROJECT = "demo-project"
OTHER_PROJECT = "other-project"
VERSION = compute_relationship_version_key()
OTHER_VERSION = compute_relationship_version_key(generation=2)
SOURCE_LOC = "sha256:" + "a" * 64
SOURCE_REV = "rev-2026-01-01"

TS0 = "2026-01-01T00:00:00Z"
TS1 = "2026-01-01T00:00:01Z"
TS2 = "2026-01-01T00:00:02Z"
TS3 = "2026-01-01T00:00:03Z"
TS4 = "2026-01-01T00:00:04Z"
TS5 = "2026-01-01T00:00:05Z"
TS6 = "2026-01-01T00:00:06Z"
TS7 = "2026-01-01T00:00:07Z"
TS8 = "2026-01-01T00:00:08Z"
TS9 = "2026-01-01T00:00:09Z"


# --- generic helpers --------------------------------------------------------


def _sha(value: str) -> str:
    return "sha256:" + hashlib.sha256(value.encode("utf-8")).hexdigest()


def _extract(provider: str, source, **kwargs):
    kwargs.setdefault("source_revision", SOURCE_REV)
    return extract_phase1_relationship_graph(
        provider,
        source,
        project=PROJECT,
        version_key=VERSION,
        source_locator_hash=SOURCE_LOC,
        **kwargs,
    )


def _edges(graph, rel_type: str):
    return [edge for edge in graph.edges if edge.rel_type == rel_type]


def _reasons(graph) -> set[str]:
    return {record.reason_code for record in graph.omissions}


def _labels(graph) -> set[str]:
    return {node.label for node in graph.nodes}


def _nodes(graph, label: str):
    return [node for node in graph.nodes if node.label == label]


def _props_blob(graph) -> str:
    payload = [dict(node.props) for node in graph.nodes] + [dict(edge.props) for edge in graph.edges]
    return json.dumps(payload, sort_keys=True, ensure_ascii=False)


def _assert_public_safe_props(graph) -> None:
    from agent_knowledge.public_safe_util import ensure_public_safe

    for node in graph.nodes:
        ensure_public_safe(dict(node.props), "node")
    for edge in graph.edges:
        ensure_public_safe(dict(edge.props), "edge")


# --- Claude fixture helpers -------------------------------------------------


def _claude_record(role: str, blocks: list, ts: str, *, session_id: str = "sess-a") -> dict:
    return {
        "type": role,
        "timestamp": ts,
        "sessionId": session_id,
        "message": {"role": role, "content": blocks},
    }


def _text(value: str) -> dict:
    return {"type": "text", "text": value}


def _use(call_id: str, name: str, payload: dict) -> dict:
    return {"type": "tool_use", "id": call_id, "name": name, "input": payload}


def _result(call_id: str, content, *, is_error: bool = False, part=None, final=None) -> dict:
    block = {"type": "tool_result", "tool_use_id": call_id, "content": content, "is_error": is_error}
    if part is not None:
        block["part"] = part
    if final is not None:
        block["final"] = final
    return block


# ===========================================================================
# 1. Claude fixture
# ===========================================================================


def test_claude_turns_chunks_covers_and_next_turn():
    long_text = "segment " * 1200  # > MAX_TRANSCRIPT_CHUNK_TEXT_CHARS -> split chunk
    records = [
        _claude_record("user", [_text("hello")], TS0),
        _claude_record("assistant", [_text(long_text)], TS1),
        _claude_record("user", [_text("follow up")], TS2),
    ]
    graph = _extract("claude", records)

    assert {"RgSession", "RgChunk", "RgTurn"} <= _labels(graph)
    covers = _edges(graph, "RG_COVERS")
    assert covers
    assert any(edge.props["partial"] is True and edge.props["span"]["part_count"] > 1 for edge in covers)
    assert any(edge.props["partial"] is False for edge in covers)
    next_turns = _edges(graph, "RG_NEXT_TURN")
    assert len(next_turns) == 2
    assert all(edge.props["order_kind"] == "consecutive" for edge in next_turns)
    _assert_public_safe_props(graph)


def test_claude_issued_explicit_parent_vs_tool_only_message():
    records = [
        _claude_record("assistant", [_text("do it"), _use("toolu_" + "a" * 20, "Bash", {"command": "pytest -q"})], TS0),
        _claude_record("assistant", [_use("toolu_" + "b" * 20, "Bash", {"command": "pytest -q"})], TS1),
        _claude_record(
            "user",
            [
                _result("toolu_" + "a" * 20, "1 passed in 0.1s"),
                _result("toolu_" + "b" * 20, "1 passed in 0.1s"),
            ],
            TS2,
        ),
    ]
    graph = _extract("claude", records)
    issued = _edges(graph, "RG_ISSUED")
    assert len(issued) == 1
    assert "unattributed_call" in _reasons(graph)
    assert len(_edges(graph, "RG_RETURNED")) == 2


def test_claude_parallel_calls_reversed_results_and_isolation():
    records = [
        _claude_record(
            "assistant",
            [
                _text("parallel"),
                _use("toolu_" + "c" * 20, "Bash", {"command": "echo one"}),
                _use("toolu_" + "d" * 20, "Bash", {"command": "echo two"}),
            ],
            TS0,
        ),
        _claude_record(
            "user",
            [
                _result("toolu_" + "d" * 20, "two"),
                _result("toolu_" + "c" * 20, "one"),
            ],
            TS1,
        ),
        _claude_record("assistant", [_use("toolu_" + "c" * 20, "Bash", {"command": "duplicate"})], TS2),
        _claude_record("user", [_result("toolu_" + "e" * 20, "orphan")], TS3),
        _claude_record("assistant", [_use("toolu_" + "f" * 20, "Bash", {"command": "unmatched"})], TS4),
    ]
    graph = _extract("claude", records)
    assert len(_edges(graph, "RG_RETURNED")) == 2
    reasons = _reasons(graph)
    assert {"duplicate_call_id", "orphan_result", "unmatched_call"} <= reasons


def test_claude_error_generic_flag_vs_traceback_and_repo_boundary(tmp_path):
    repo = tmp_path / "repo"
    inside = repo / "src" / "app.py"
    outside = tmp_path / "elsewhere" / "lib.py"
    records = [
        _claude_record("assistant", [_text("fail"), _use("toolu_" + "1" * 20, "Bash", {"command": "python app.py"})], TS0),
        _claude_record("user", [_result("toolu_" + "1" * 20, "boom", is_error=True)], TS1),
        _claude_record("assistant", [_text("trace"), _use("toolu_" + "2" * 20, "Bash", {"command": "python app.py"})], TS2),
        _claude_record(
            "user",
            [
                _result(
                    "toolu_" + "2" * 20,
                    f'Traceback (most recent call last):\n  File "{inside}", line 12\n'
                    f'  File "{outside}", line 4\nValueError: bad',
                )
            ],
            TS3,
        ),
    ]
    graph = _extract("claude", records, repo_roots=(str(repo),))
    errors = _nodes(graph, "RgError")
    assert len(errors) == 2
    assert {node.props["diagnostic_kind"] for node in errors} == {"is_error_flag", "traceback"}
    located = _edges(graph, "RG_LOCATED_IN")
    assert len(located) == 1
    assert "path_outside_repo_boundary" in _reasons(graph)
    files = _nodes(graph, "RgFile")
    assert files
    blob = _props_blob(graph)
    assert str(repo) not in blob
    assert str(outside) not in blob
    for node in files:
        assert node.props["path_policy"] == "repo_relative_posix"
        assert node.props["path_ref"].startswith("sha256:")
    _assert_public_safe_props(graph)


def test_claude_edit_applied_requires_receipt():
    records = [
        _claude_record("assistant", [_text("edit"), _use("toolu_" + "3" * 20, "Edit", {"file_path": "src/a.py"})], TS0),
        _claude_record("user", [_result("toolu_" + "3" * 20, "The file src/a.py has been updated successfully.")], TS1),
        _claude_record("assistant", [_text("edit fail"), _use("toolu_" + "4" * 20, "Edit", {"file_path": "src/b.py"})], TS2),
        _claude_record("user", [_result("toolu_" + "4" * 20, "Error: could not edit", is_error=True)], TS3),
        _claude_record("assistant", [_text("edit no output"), _use("toolu_" + "5" * 20, "Edit", {"file_path": "src/c.py"})], TS4),
        _claude_record("user", [_result("toolu_" + "5" * 20, "")], TS5),
    ]
    graph = _extract("claude", records)
    assert len(_edges(graph, "RG_APPLIED")) == 1
    assert len(_edges(graph, "RG_MODIFIED")) == 1
    assert len(_edges(graph, "RG_REPORTED")) == 1
    assert "unconfirmed_change" in _reasons(graph)


def _retest_records(command: str = "pytest -q tests/test_a.py") -> list[dict]:
    return [
        _claude_record("assistant", [_text("run failing tests"), _use("toolu_" + "6" * 20, "Bash", {"command": command})], TS0),
        _claude_record("user", [_result("toolu_" + "6" * 20, "1 failed, 2 passed in 0.2s")], TS1),
        _claude_record("assistant", [_text("fix it"), _use("toolu_" + "7" * 20, "Edit", {"file_path": "tests/test_a.py"})], TS2),
        _claude_record("user", [_result("toolu_" + "7" * 20, "The file tests/test_a.py has been updated successfully.")], TS3),
        _claude_record("assistant", [_text("rerun"), _use("toolu_" + "8" * 20, "Bash", {"command": command})], TS4),
        _claude_record("user", [_result("toolu_" + "8" * 20, "3 passed in 0.2s")], TS5),
    ]


def test_claude_retest_and_checked_after_positive():
    graph = _extract("claude", _retest_records())
    retests = _edges(graph, "RG_RETEST_OF")
    assert len(retests) == 1
    assert retests[0].props["transition"] == "fail->pass"
    checks = {node.node_id: node for node in _nodes(graph, "RgCheck")}
    assert checks[retests[0].src_id].props["outcome"] == "pass"
    assert checks[retests[0].dst_id].props["outcome"] == "fail"
    checked_after = _edges(graph, "RG_CHECKED_AFTER")
    assert len(checked_after) == 1
    assert checked_after[0].props["target_kind"] == "explicit_mapping"
    assert "ambiguous_check_after_order" not in _reasons(graph)


def test_claude_checked_after_target_mismatch_is_not_linked():
    records = _retest_records()
    # The passing rerun targets a different test file than the applied change.
    records[-2] = _claude_record(
        "assistant",
        [_text("rerun other"), _use("toolu_" + "8" * 20, "Bash", {"command": "pytest -q tests/test_b.py"})],
        TS4,
    )
    graph = _extract("claude", records)
    # check target is tests/test_b.py while the change modified tests/test_a.py
    checked_after = [
        edge
        for edge in _edges(graph, "RG_CHECKED_AFTER")
        if edge.props["target_kind"] == "explicit_mapping"
    ]
    assert all(
        edge.src_id in {node.node_id for node in _nodes(graph, "RgCheck")} for edge in checked_after
    )
    assert len(checked_after) == 0


def test_claude_checked_after_parallel_changes_are_ambiguous():
    records = [
        _claude_record("assistant", [_text("edit one"), _use("toolu_" + "9" * 20, "Edit", {"file_path": "src/a.py"})], TS0),
        _claude_record("user", [_result("toolu_" + "9" * 20, "The file src/a.py has been updated successfully.")], TS1),
        _claude_record("assistant", [_text("edit two"), _use("toolu_" + "a" * 20, "Edit", {"file_path": "src/a.py"})], TS2),
        _claude_record("user", [_result("toolu_" + "a" * 20, "The file src/a.py has been updated successfully.")], TS3),
        _claude_record("assistant", [_text("check"), _use("toolu_" + "b" * 20, "Bash", {"command": "pytest -q src/a.py"})], TS4),
        _claude_record("user", [_result("toolu_" + "b" * 20, "1 passed in 0.1s")], TS5),
    ]
    graph = _extract("claude", records)
    assert "ambiguous_check_after_order" in _reasons(graph)


def test_claude_split_streaming_result_requires_markers():
    records = [
        _claude_record("assistant", [_text("stream"), _use("toolu_" + "c" * 20, "Bash", {"command": "echo hi"})], TS0),
        _claude_record("user", [_result("toolu_" + "c" * 20, "partial", part=1, final=False)], TS1),
        _claude_record("user", [_result("toolu_" + "c" * 20, "done", part=2, final=True)], TS2),
        _claude_record("assistant", [_text("unmarked"), _use("toolu_" + "d" * 20, "Bash", {"command": "echo hi"})], TS3),
        _claude_record("user", [_result("toolu_" + "d" * 20, "first")], TS4),
        _claude_record("user", [_result("toolu_" + "d" * 20, "second")], TS5),
    ]
    graph = _extract("claude", records)
    returned = _edges(graph, "RG_RETURNED")
    marked = [edge for edge in returned if edge.props["part"] == 2 and edge.props["final"] is True]
    assert len(marked) == 1
    assert "streaming_result_missing_marker" in _reasons(graph)


# ===========================================================================
# 2. Codex fixture
# ===========================================================================


def _codex_records() -> list[dict]:
    return [
        {"type": "session_meta", "timestamp": TS0, "payload": {"id": "codex-session"}},
        {
            "type": "response_item",
            "timestamp": TS0,
            "payload": {"type": "message", "role": "user", "content": [{"type": "text", "text": "hello"}]},
        },
        {
            "type": "response_item",
            "timestamp": TS1,
            "payload": {
                "type": "function_call",
                "call_id": "call_" + "a" * 20,
                "name": "exec_command",
                "arguments": json.dumps({"cmd": "pytest -q tests/test_x.py"}),
            },
        },
        {
            "type": "response_item",
            "timestamp": TS2,
            "payload": {
                "type": "function_call_output",
                "call_id": "call_" + "a" * 20,
                "output": "1 passed in 0.1s",
            },
        },
        {
            "type": "response_item",
            "timestamp": TS3,
            "payload": {
                "type": "custom_tool_call",
                "call_id": "call_" + "b" * 20,
                "name": "apply_patch",
                "input": "*** Begin Patch",
            },
        },
        {
            "type": "response_item",
            "timestamp": TS4,
            "payload": {
                "type": "custom_tool_call_output",
                "call_id": "call_" + "b" * 20,
                "output": "Success. Updated the following files:\nM src/a.py",
            },
        },
        {
            "type": "response_item",
            "timestamp": TS5,
            "payload": {"type": "patch_apply_end", "call_id": "call_" + "b" * 20, "success": True},
        },
        {
            "type": "response_item",
            "timestamp": TS6,
            "payload": {
                "type": "custom_tool_call",
                "call_id": "call_" + "c" * 20,
                "name": "apply_patch",
                "input": "*** Begin Patch",
            },
        },
        {
            "type": "response_item",
            "timestamp": TS6,
            "payload": {
                "type": "custom_tool_call_output",
                "call_id": "call_" + "c" * 20,
                "output": "Success. Updated the following files:\nM src/b.py",
            },
        },
        {
            "type": "response_item",
            "timestamp": TS6,
            "payload": {"type": "patch_apply_end", "call_id": "call_" + "c" * 20, "success": False},
        },
        {
            "type": "response_item",
            "timestamp": TS7,
            "payload": {
                "type": "custom_tool_call",
                "call_id": "call_" + "d" * 20,
                "name": "apply_patch",
                "input": "*** Begin Patch",
            },
        },
        {
            "type": "response_item",
            "timestamp": TS7,
            "payload": {
                "type": "custom_tool_call_output",
                "call_id": "call_" + "d" * 20,
                "output": "Success. Updated the following files:\nM src/c.py",
            },
        },
        {
            "type": "response_item",
            "timestamp": TS8,
            "payload": {
                "type": "function_call",
                "call_id": "call_" + "e" * 20,
                "name": "exec_command",
                "arguments": json.dumps({"cmd": "pytest -q tests/test_y.py"}),
            },
        },
        {
            "type": "response_item",
            "timestamp": TS8,
            "payload": {"type": "function_call_output", "call_id": "call_" + "e" * 20, "output": "exit 0"},
        },
        {
            "type": "response_item",
            "timestamp": TS9,
            "payload": {
                "type": "function_call",
                "call_id": "call_" + "f" * 20,
                "name": "exec_command",
                "parent_turn_index": 1,
                "arguments": json.dumps({"cmd": "echo explicit-parent"}),
            },
        },
        {
            "type": "response_item",
            "timestamp": TS9,
            "payload": {"type": "function_call_output", "call_id": "call_" + "f" * 20, "output": "ok"},
        },
    ]


def _write_codex_jsonl(path: Path, records: list[dict]) -> None:
    path.write_text("\n".join(json.dumps(record) for record in records) + "\n", encoding="utf-8")


def test_codex_plain_and_zstd_paths(tmp_path):
    records = _codex_records()
    plain = tmp_path / "rollout.jsonl"
    compressed = tmp_path / "rollout.jsonl.zst"
    _write_codex_jsonl(plain, records)
    compressed.write_bytes(zstandard.ZstdCompressor().compress(plain.read_bytes()))

    plain_graph = _extract("codex", plain)
    zstd_graph = _extract("codex", compressed)

    assert {node.node_id for node in plain_graph.nodes} == {node.node_id for node in zstd_graph.nodes}
    assert {edge.natural_key() for edge in plain_graph.edges} == {edge.natural_key() for edge in zstd_graph.edges}
    assert {"RgSession", "RgTurn", "RgChunk", "RgCall", "RgResult"} <= _labels(plain_graph)
    assert _edges(plain_graph, "RG_RETURNED")
    _assert_public_safe_props(plain_graph)


def test_codex_apply_patch_success_failure_and_missing_receipt():
    graph = _extract("codex", _codex_records())
    applied = _edges(graph, "RG_APPLIED")
    # Only the success=True patch is applied (the partial file list is kept).
    assert len(applied) == 1
    modified = _edges(graph, "RG_MODIFIED")
    assert len(modified) == 1
    reasons = _reasons(graph)
    assert "unconfirmed_change" in reasons
    # success=False reports an error but never applies.
    reported = _edges(graph, "RG_REPORTED")
    assert reported


def test_codex_standalone_call_is_not_attached_to_previous_turn():
    graph = _extract("codex", _codex_records())
    issued = _edges(graph, "RG_ISSUED")
    # Only the call carrying an explicit parent_turn_index is attributed.
    assert len(issued) == 1
    assert "unattributed_call" in _reasons(graph)


def test_codex_exit_zero_without_report_is_not_a_pass():
    records = [
        {"type": "session_meta", "timestamp": TS0, "payload": {"id": "codex-session"}},
        {
            "type": "response_item",
            "timestamp": TS1,
            "payload": {
                "type": "function_call",
                "call_id": "call_" + "1" * 20,
                "name": "exec_command",
                "arguments": json.dumps({"cmd": "pytest -q tests/test_x.py"}),
            },
        },
        {
            "type": "response_item",
            "timestamp": TS2,
            "payload": {"type": "function_call_output", "call_id": "call_" + "1" * 20, "output": "command finished"},
        },
    ]
    graph = _extract("codex", records)
    assert not _nodes(graph, "RgCheck")
    assert "unconfirmed_check_outcome" in _reasons(graph)


def test_codex_max_pending_window_isolates_overflow():
    records = [
        {"type": "session_meta", "timestamp": TS0, "payload": {"id": "codex-session"}},
        {"type": "response_item", "timestamp": TS1, "payload": {"type": "function_call", "call_id": "call_" + "2" * 20, "name": "exec_command", "arguments": "{}"}},
        {"type": "response_item", "timestamp": TS2, "payload": {"type": "function_call", "call_id": "call_" + "3" * 20, "name": "exec_command", "arguments": "{}"}},
        {"type": "response_item", "timestamp": TS3, "payload": {"type": "function_call_output", "call_id": "call_" + "2" * 20, "output": "one"}},
        {"type": "response_item", "timestamp": TS4, "payload": {"type": "function_call_output", "call_id": "call_" + "3" * 20, "output": "two"}},
    ]
    graph = _extract("codex", records, max_pending=1)
    assert "pending_window_overflow" in _reasons(graph)


# ===========================================================================
# 3. ParsedTranscript and structured annotations
# ===========================================================================


def _parsed_transcript(turns: list[TranscriptTurn], tool_events: list[TranscriptToolEvent] | None = None) -> ParsedTranscript:
    session = TranscriptSession(
        session_id_hash=_sha("parsed-session"),
        provider="claude",
        project=PROJECT,
        started_at="2026-01-01T00:00:00+00:00",
        ended_at="2026-01-01T00:00:09+00:00",
        source_status="source_locator_private_spool_only",
        source_locator_hash=SOURCE_LOC,
    )
    return ParsedTranscript(session=session, turns=turns, tool_events=tool_events or [])


def _turn(index: int, suffix: str, *, role: str = "assistant") -> TranscriptTurn:
    return TranscriptTurn(
        turn_id_hash=_sha(f"turn-{index}-{suffix}"),
        session_id_hash=_sha("parsed-session"),
        turn_index=index,
        role=role,
        observed_at=f"2026-01-01T00:00:0{index}+00:00",
        redacted_text=f"turn {index} {suffix}",
    )


def test_parsed_duplicate_index_gap_and_tool_event():
    first = _turn(1, "a")
    duplicate = _turn(1, "b")
    third = _turn(3, "c")
    event = TranscriptToolEvent(
        tool_event_id_hash=_sha("event-1"),
        turn_id_hash=first.turn_id_hash,
        event_index=1,
        tool_name="Bash",
        event_type="tool_call",
        redacted_summary="ran a command",
    )
    parsed = _parsed_transcript([first, duplicate, third], [event])
    graph = _extract("parsed", parsed)
    reasons = _reasons(graph)
    assert "duplicate_turn_index" in reasons
    assert "turn_index_gap" in reasons
    assert not _edges(graph, "RG_NEXT_TURN")
    assert len(_edges(graph, "RG_ISSUED")) == 1


def test_parsed_branch_split_blocks_next_turn():
    parsed = _parsed_transcript([_turn(1, "a"), _turn(2, "b")])
    graph = _extract("parsed", parsed, structured_annotations={"branches": {1: "main", 2: "side"}})
    assert "turn_branch_split" in _reasons(graph)
    assert not _edges(graph, "RG_NEXT_TURN")


def test_parsed_streaming_marker_missing_is_isolated():
    turn = _turn(1, "a")
    event = TranscriptToolEvent(
        tool_event_id_hash=_sha("event-2"),
        turn_id_hash=turn.turn_id_hash,
        event_index=2,
        tool_name="Bash",
        event_type="tool_call",
        redacted_summary="streamed",
    )
    parsed = _parsed_transcript([turn], [event])
    graph = _extract("parsed", parsed, structured_annotations={"streaming": {2: {"part": 1}}})
    assert "streaming_result_missing_marker" in _reasons(graph)


def test_parsed_decisions_facts_and_citations():
    parsed = _parsed_transcript([_turn(1, "a")])
    annotations = {
        "decisions": [{"ref": "d1", "status": "accepted", "citations": ["turn:1"]}],
        "facts": [{"ref": "f1", "predicate_class": "state", "citations": ["turn:404"]}],
        "citations": [{"from": "d1", "target": "turn:1", "reference_kind": "explicit"}],
    }
    graph = _extract("parsed", parsed, structured_annotations=annotations)
    assert len(_edges(graph, "RG_HAS_DECISION")) == 1
    assert len(_edges(graph, "RG_HAS_FACT")) == 1
    # d1 -> turn:1 is resolved and merged; f1 -> turn:404 is not.
    assert len(_edges(graph, "RG_CITES")) == 1
    assert "unresolved_citation" in _reasons(graph)


def _event_node(handle: str, label: str, natural: str, extra: dict | None = None) -> EventNode:
    props = build_node_props(
        time_source="test",
        precision="unknown",
        source_kind="test",
        provider="claude",
        source_ref=SOURCE_LOC,
        source_revision=SOURCE_REV,
        extra=extra or {},
    )
    return EventNode(handle=handle, label=label, natural_key=natural, props=props)


def test_mentions_use_the_most_specific_source_once():
    nodes = (
        _event_node("session", "RgSession", serialize_natural_key("session", "s")),
        _event_node("turn:1", "RgTurn", serialize_natural_key("turn", 1)),
        _event_node("chunk:1", "RgChunk", serialize_natural_key("chunk", 1)),
        _event_node("result:1", "RgResult", serialize_natural_key("result", 1)),
        _event_node("file:x", "RgFile", serialize_natural_key("file", "x"), {"path_ref": _sha("x"), "path_policy": "repo_relative_posix", "kind": "file"}),
    )
    events = SessionEvents(
        provider="claude",
        session_ref=_sha("s"),
        source_revision=SOURCE_REV,
        project=PROJECT,
        nodes=nodes,
        mentions=(
            MentionMeta(source_handles=("turn:1", "chunk:1"), target_handle="file:x", entity_kind="file", match_kind="typed_argument", evidence=_sha("e1"), ordinal=0),
            MentionMeta(source_handles=("result:1",), target_handle="file:x", entity_kind="file", match_kind="typed_argument", evidence=_sha("e2"), ordinal=0),
        ),
    )
    graph = _build(events, project=PROJECT, version_key=VERSION)
    mentions = _edges(graph, "RG_MENTIONS")
    assert len(mentions) == 1
    result_node = next(node for node in graph.nodes if node.label == "RgResult")
    assert mentions[0].src_id == result_node.node_id


def test_merge_edge_evidence_caps_representatives_and_keeps_counts():
    src = compute_rg_node_id("RgCall", PROJECT, VERSION, serialize_natural_key("call", 1))
    dst = compute_rg_node_id("RgResult", PROJECT, VERSION, serialize_natural_key("result", 1))
    edges = []
    for index in range(9):
        props = build_edge_props(
            rule_id="rg.test.v1",
            evidence=[_sha(f"evidence-{index}")],
            time={"observed_at": None, "source": "test", "precision": "unknown"},
            source_revision=SOURCE_REV,
            extra={"match_kind": "provider_key", "part": 0, "final": True},
        )
        edges.append(RgEdge(src_id=src, rel_type="RG_RETURNED", dst_id=dst, project=PROJECT, version_key=VERSION, props=props))
    merged = merge_edge_evidence(edges)
    assert len(merged) == 1
    props = merged[0].props
    assert len(props["evidence"]) == 8
    assert props["evidence_count"] == 9
    assert props["truncated"] is True
    assert props["overflow_evidence_ref"].startswith("sha256:")
    assert merge_edge_evidence(reversed(edges)) == merged


# ===========================================================================
# 4. PgPiStore / PgGraphStore loading, idempotency, scope integrity
# ===========================================================================


class _FakeState:
    def __init__(self) -> None:
        self.nodes: dict[str, dict] = {}
        self.edges: dict[tuple, dict] = {}
        self.edge_seq = 0
        self.error: Exception | None = None
        self.commits = 0
        self.rollbacks = 0
        self.closes = 0
        self.calls: list[tuple] = []
        self.snapshot = (dict(self.nodes), dict(self.edges), self.edge_seq)

    def commit(self) -> None:
        self.commits += 1
        self.snapshot = (dict(self.nodes), dict(self.edges), self.edge_seq)

    def rollback(self) -> None:
        self.rollbacks += 1
        nodes, edges, edge_seq = self.snapshot
        self.nodes = dict(nodes)
        self.edges = dict(edges)
        self.edge_seq = edge_seq


_VERSION_RE = re.compile(r"^sha256:[0-9a-f]{64}$")


class _FakeCursor:
    def __init__(self, state: _FakeState) -> None:
        self._state = state
        self._rows: list[dict] = []
        self._one: dict | None = None

    def __enter__(self) -> "_FakeCursor":
        return self

    def __exit__(self, *_exc: object) -> bool:
        return False

    # -- SQL handlers ------------------------------------------------------

    def _upsert_nodes_batch(self, params) -> None:
        node_ids, labels, projects, versions, content_hashes, props_texts = params
        returned: list[dict] = []
        for node_id, label, project, version, content_hash, props in zip(
            node_ids, labels, projects, versions, content_hashes, props_texts
        ):
            if not str(label).strip() or not str(project).strip():
                raise ValueError("not null check")
            if not _VERSION_RE.fullmatch(str(version)):
                raise ValueError("version key check")
            existing = self._state.nodes.get(str(node_id))
            identity = (label, project, version)
            if existing is not None and (
                existing["label"], existing["project"], existing["version_key"]
            ) != identity:
                continue
            self._state.nodes[str(node_id)] = {
                "node_id": node_id,
                "label": label,
                "project": project,
                "version_key": version,
                "content_hash": content_hash,
                "props": props,
            }
            returned.append({"node_id": node_id})
        self._rows = returned

    def _upsert_edge(self, row) -> None:
        src_id, dst_id, rel_type, project, version, props = row
        if not str(rel_type).strip() or not str(project).strip():
            raise ValueError("not null check")
        if not _VERSION_RE.fullmatch(str(version)):
            raise ValueError("version key check")
        for endpoint in (src_id, dst_id):
            node = self._state.nodes.get(str(endpoint))
            if node is None or node["project"] != project or node["version_key"] != version:
                raise ValueError("foreign key violation")
        key = (src_id, rel_type, dst_id, project, version)
        existing = self._state.edges.get(key)
        if existing is None:
            self._state.edge_seq += 1
            edge_id = self._state.edge_seq
        else:
            edge_id = existing["edge_id"]
        self._state.edges[key] = {
            "edge_id": edge_id,
            "src_id": src_id,
            "dst_id": dst_id,
            "rel_type": rel_type,
            "project": project,
            "version_key": version,
            "props": props,
        }

    def _neighbors(self, sql: str, params) -> None:
        values = list(params)
        index = 0
        anchor_label = values[index]
        index += 1
        node_id = values[index]
        index += 1
        rel_types = None
        if "e.rel_type = ANY" in sql:
            rel_types = values[index]
            index += 1
        project = values[index]
        index += 1
        version_key = values[index]
        anchor = self._state.nodes.get(str(node_id))
        if (
            anchor is None
            or anchor["label"] != anchor_label
            or anchor["project"] != project
            or anchor["version_key"] != version_key
        ):
            self._rows = []
            return
        rows = []
        for (src, rel, dst, edge_project, edge_version), edge in sorted(self._state.edges.items()):
            if edge_project != project or edge_version != version_key:
                continue
            if rel_types is not None and rel not in rel_types:
                continue
            if src == node_id:
                neighbor_id = dst
            elif dst == node_id:
                neighbor_id = src
            else:
                continue
            neighbor = self._state.nodes.get(neighbor_id)
            if neighbor is None:
                continue
            rows.append(
                {
                    "neighbor_node_id": neighbor["node_id"],
                    "neighbor_label": neighbor["label"],
                    "neighbor_project": neighbor["project"],
                    "neighbor_version_key": neighbor["version_key"],
                    "neighbor_content_hash": neighbor["content_hash"],
                    "neighbor_props": neighbor["props"],
                    "neighbor_updated_at": None,
                    "edge_edge_id": edge["edge_id"],
                    "edge_src_id": edge["src_id"],
                    "edge_dst_id": edge["dst_id"],
                    "edge_rel_type": edge["rel_type"],
                    "edge_project": edge["project"],
                    "edge_version_key": edge["version_key"],
                    "edge_props": edge["props"],
                    "edge_updated_at": None,
                }
            )
        self._rows = rows

    # -- cursor protocol ---------------------------------------------------

    def execute(self, sql: str, params=None) -> None:
        self._state.calls.append(("execute", sql, params))
        if self._state.error is not None:
            raise self._state.error
        if "unnest(" in sql:
            self._upsert_nodes_batch(params)
        elif "INSERT INTO graph_edges" in sql:
            self._upsert_edge(params)
        elif "FROM graph_edges e" in sql:
            self._neighbors(sql, params)
        elif "INSERT INTO graph_nodes" in sql:
            node_id, label, project, version, content_hash, props = params
            if not str(label).strip() or not str(project).strip():
                raise ValueError("not null check")
            if not _VERSION_RE.fullmatch(str(version)):
                raise ValueError("version key check")
            existing = self._state.nodes.get(str(node_id))
            if existing is not None and (
                existing["label"], existing["project"], existing["version_key"]
            ) != (label, project, version):
                self._one = None
                return
            self._state.nodes[str(node_id)] = {
                "node_id": node_id,
                "label": label,
                "project": project,
                "version_key": version,
                "content_hash": content_hash,
                "props": props,
            }
            self._one = {"node_id": node_id}
        else:
            self._one = None

    def executemany(self, sql: str, params=None) -> None:
        self._state.calls.append(("executemany", sql, list(params or [])))
        if self._state.error is not None:
            raise self._state.error
        for row in params or []:
            self._upsert_edge(row)

    def fetchall(self) -> list[dict]:
        return self._rows

    def fetchone(self):
        selected = self._one
        self._one = None
        return selected


class _FakeConnection:
    def __init__(self, state: _FakeState) -> None:
        self._state = state

    def cursor(self) -> _FakeCursor:
        return _FakeCursor(self._state)

    def commit(self) -> None:
        self._state.commit()

    def rollback(self) -> None:
        self._state.rollback()

    def close(self) -> None:
        self._state.closes += 1


def _fake_store(state: _FakeState) -> PgGraphStore:
    store = PgGraphStore(dsn="postgresql://fake/db")
    store._open_connection = lambda: _FakeConnection(state)  # type: ignore[method-assign]
    return store


def _simple_claude_graph():
    records = [
        _claude_record("user", [_text("hello")], TS0),
        _claude_record("assistant", [_text("world"), _use("toolu_" + "1" * 20, "Bash", {"command": "pytest -q tests/test_a.py"})], TS1),
        _claude_record("user", [_result("toolu_" + "1" * 20, "1 passed in 0.1s")], TS2),
    ]
    return _extract("claude", records)


def test_pg_write_is_atomic_nodes_before_edges_and_idempotent():
    state = _FakeState()
    store = _fake_store(state)
    graph = _simple_claude_graph()
    writer = RelationshipGraphPgWriter(store)

    first = writer.write_session_graph(graph)
    assert first.nodes_written == len(graph.nodes)
    assert first.edges_written == len(graph.edges)
    assert state.commits == 1
    assert len(state.nodes) == len(graph.nodes)
    assert len(state.edges) == len(graph.edges)

    node_call = next(index for index, call in enumerate(state.calls) if "unnest(" in call[1])
    edge_call = next(index for index, call in enumerate(state.calls) if call[0] == "executemany")
    assert node_call < edge_call

    nodes_before = dict(state.nodes)
    edges_before = dict(state.edges)
    second = writer.write_session_graph(graph)
    assert second == first
    assert dict(state.nodes) == nodes_before
    assert dict(state.edges) == edges_before
    assert state.commits == 2
    assert state.rollbacks == 0


def test_pg_store_scope_and_foreign_key_integrity():
    state = _FakeState()
    store = _fake_store(state)
    node_id = _sha("scope-node")
    store.upsert_nodes_batch(
        [
            {
                "node_id": node_id,
                "label": "RgSession",
                "project": PROJECT,
                "version_key": VERSION,
                "content_hash": _sha("content"),
                "props": "{}",
            }
        ]
    )
    other_id = _sha("other-project-node")
    store.upsert_nodes_batch(
        [
            {
                "node_id": other_id,
                "label": "RgSession",
                "project": OTHER_PROJECT,
                "version_key": VERSION,
                "content_hash": _sha("content"),
                "props": "{}",
            }
        ]
    )
    other_version_id = _sha("other-version-node")
    store.upsert_nodes_batch(
        [
            {
                "node_id": other_version_id,
                "label": "RgSession",
                "project": PROJECT,
                "version_key": OTHER_VERSION,
                "content_hash": _sha("content"),
                "props": "{}",
            }
        ]
    )

    base_edge = {
        "src_id": node_id,
        "dst_id": node_id,
        "rel_type": "RG_HAS_CHUNK",
        "project": PROJECT,
        "version_key": VERSION,
        "props": "{}",
    }
    with pytest.raises(GraphStoreError):
        store.upsert_edges_batch([{**base_edge, "src_id": other_id}])
    with pytest.raises(GraphStoreError):
        store.upsert_edges_batch([{**base_edge, "dst_id": other_version_id}])
    with pytest.raises(GraphStoreError):
        store.upsert_edges_batch([{**base_edge, "dst_id": _sha("missing")}])
    with pytest.raises(GraphNodeIdentityConflictError):
        store.upsert_nodes_batch(
            [
                {
                    "node_id": node_id,
                    "label": "RgTurn",
                    "project": PROJECT,
                    "version_key": VERSION,
                    "content_hash": _sha("content"),
                    "props": "{}",
                }
            ]
        )


def test_pg_db_error_propagates_and_rolls_back():
    state = _FakeState()
    store = _fake_store(state)
    graph = _simple_claude_graph()
    writer = RelationshipGraphPgWriter(store)
    state.error = RuntimeError("connection lost")
    with pytest.raises(GraphStoreError):
        writer.write_session_graph(graph)
    state.error = None
    assert state.rollbacks >= 1
    assert not state.nodes
    assert not state.edges


def test_pg_pi_store_neighbors_use_rg_session_anchor():
    state = _FakeState()
    store = _fake_store(state)
    graph = _simple_claude_graph()
    pi_store = PgPiStore(graph=store)
    pi_store.write_relationship_graph(graph)

    def _forbidden(*_args, **_kwargs):
        raise AssertionError("PiSession session_neighbors must not be used")

    store.session_neighbors = _forbidden  # type: ignore[method-assign]
    neighbors = pi_store.rg_session_neighbors(
        graph.session_node_id,
        project=PROJECT,
        version_key=VERSION,
    )
    labels = {node["label"] for node in neighbors["nodes"]}
    assert "RgChunk" in labels
    assert "RgTurn" in labels
    assert not {"PiSession", "OntologyEpisode"} & labels
    assert neighbors["edges"]


# ===========================================================================
# 5. Privacy / public-safe and no-LLM checks
# ===========================================================================


def test_stored_props_never_contain_raw_source_values():
    raw_command = "deploy --token " + "sentinel-" + "command-value"
    raw_output = "sentinel-" + "output-value " + "line2"
    raw_call_id = "toolu_" + "q" * 24
    records = [
        _claude_record("assistant", [_text("run"), _use(raw_call_id, "Bash", {"command": raw_command})], TS0),
        _claude_record("user", [_result(raw_call_id, raw_output)], TS1),
    ]
    graph = _extract("claude", records)
    blob = _props_blob(graph)
    for sentinel in (raw_command, raw_output, raw_call_id):
        assert sentinel not in blob
    _assert_public_safe_props(graph)


_FORBIDDEN_IMPORT_ROOTS = {
    "openai",
    "anthropic",
    "google",
    "litellm",
    "extraction_llm",
    "llm_judge",
    "neo4j",
    "graphiti",
}
_FORBIDDEN_IMPORT_PREFIXES = ("pi_compact.extractor",)


def _forbidden_imports(tree: ast.AST) -> list[str]:
    """Check Import aliases and ImportFrom module *and* imported names."""

    violations: list[str] = []
    for node in ast.walk(tree):
        modules: list[str] = []
        if isinstance(node, ast.Import):
            modules = [alias.name for alias in node.names]
        elif isinstance(node, ast.ImportFrom):
            base = node.module or ""
            if base:
                modules.append(base)
            for alias in node.names:
                full = f"{base}.{alias.name}" if base else alias.name
                modules.append(full)
                if alias.name in _FORBIDDEN_IMPORT_ROOTS:
                    violations.append(full)
        for module in modules:
            root = module.split(".", 1)[0]
            if root in _FORBIDDEN_IMPORT_ROOTS or any(
                prefix in module for prefix in _FORBIDDEN_IMPORT_PREFIXES
            ):
                violations.append(module)
    return violations


def test_relationship_graph_package_imports_no_llm_or_external_graph_module():
    package = Path(__file__).resolve().parents[1] / "lib" / "agent_knowledge" / "relationship_graph"
    violations: list[str] = []
    for path in sorted(package.glob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        violations.extend(f"{path.name}:{module}" for module in _forbidden_imports(tree))
    assert violations == []
    # ImportFrom aliases must be caught too (e.g. ``from x import extraction_llm``).
    assert _forbidden_imports(ast.parse("from somewhere import extraction_llm")) == ["somewhere.extraction_llm"]
    assert _forbidden_imports(ast.parse("from agent_knowledge.llm_brain_core.pi_compact import extractor"))


def test_key_coverage_stats_and_omission_codes_are_exact():
    records = [
        _claude_record("assistant", [_text("keys"), _use("toolu_" + "k" * 20, "Bash", {"command": "echo k"})], TS0),
        _claude_record("assistant", [_text("more"), _use("toolu_" + "l" * 20, "Bash", {"command": "echo l"})], TS1),
        _claude_record("assistant", [_text("no key"), _use("", "Bash", {"command": "echo n"})], TS2),
        _claude_record(
            "user",
            [
                _result("toolu_" + "k" * 20, "k"),
                _result("toolu_" + "l" * 20, "l"),
                _result("", "orphan"),
            ],
            TS3,
        ),
    ]
    graph = _extract("claude", records)
    stats = graph.key_coverage
    assert stats.calls_total == 3
    assert stats.calls_with_key == 2
    assert stats.results_total == 3
    assert stats.results_with_key == 2
    assert stats.matched_pairs == 2
    assert stats.key_presence_rate == pytest.approx(4 / 6)
    assert _reasons(graph) == {"unmatched_call", "orphan_result"}


# ===========================================================================
# Validation contract and schema helpers
# ===========================================================================


def test_validation_rejects_phase3_inferred_self_loops_and_bad_evidence():
    graph = _simple_claude_graph()
    chunk_edge = _edges(graph, "RG_HAS_CHUNK")[0]
    turn_node = _nodes(graph, "RgTurn")[0]
    chunk_node = _nodes(graph, "RgChunk")[0]

    with pytest.raises(RelationshipGraphValidationError):
        validate_phase1_graph(replace(graph, edges=(replace(chunk_edge, rel_type="RG_POSSIBLE_ALIAS"),)))
    with pytest.raises(RelationshipGraphValidationError):
        validate_phase1_graph(
            replace(graph, edges=(replace(chunk_edge, props={**chunk_edge.props, "basis": "inferred"}),))
        )
    with pytest.raises(RelationshipGraphValidationError):
        validate_phase1_graph(replace(graph, edges=(replace(chunk_edge, dst_id=chunk_edge.src_id),)))
    with pytest.raises(RelationshipGraphValidationError):
        validate_phase1_graph(
            replace(graph, edges=(replace(chunk_edge, props={**chunk_edge.props, "evidence": []}),))
        )
    with pytest.raises(RelationshipGraphValidationError):
        validate_phase1_graph(
            replace(
                graph,
                edges=(
                    replace(
                        chunk_edge,
                        src_id=turn_node.node_id,
                        dst_id=chunk_node.node_id,
                    ),
                ),
            )
        )


def test_natural_key_serialization_is_collision_resistant():
    assert serialize_natural_key("a", "b") != serialize_natural_key("a:b")
    assert serialize_natural_key(1) != serialize_natural_key("1")
    assert serialize_natural_key(True) != serialize_natural_key(1)
    assert serialize_natural_key(None) == "n0:"
    assert serialize_natural_key("가") == "s3:가"


def test_version_key_and_timestamp_contracts():
    assert VERSION != OTHER_VERSION
    assert VERSION == compute_relationship_version_key()
    assert re.fullmatch(r"sha256:[0-9a-f]{64}", VERSION)
    assert normalize_utc_timestamp("2026-01-01T00:00:00Z") == ("2026-01-01T00:00:00+00:00", "exact")
    assert normalize_utc_timestamp("2026-01-01T00:00:00") == (None, "unknown")
    assert normalize_utc_timestamp("not-a-time") == (None, "unknown")
    assert normalize_utc_timestamp(None) == (None, "unknown")


def test_repo_relative_path_normalization_rejects_escapes(tmp_path):
    repo = tmp_path / "repo"
    accepted = normalize_repo_relative_path(str(repo / "src" / "app.py"), repo_roots=(str(repo),))
    assert accepted is not None
    relative, opaque = accepted
    assert relative == "src/app.py"
    assert opaque.startswith("sha256:")
    assert normalize_repo_relative_path("../escape.py", repo_roots=(str(repo),)) is None
    assert normalize_repo_relative_path(str(tmp_path / "outside.py"), repo_roots=(str(repo),)) is None
    assert normalize_repo_relative_path("bad\x00path.py", repo_roots=(str(repo),)) is None
    assert normalize_repo_relative_path("", repo_roots=(str(repo),)) is None
    assert normalize_repo_relative_path("src\\nested\\app.py") == normalize_repo_relative_path("src/nested/app.py")


def test_phase1_label_and_edge_sets_are_exact():
    assert len(RG_PHASE1_NODE_LABELS) == 14
    assert len(RG_PHASE1_EDGE_TYPES) == 17
    assert all(label.startswith("Rg") for label in RG_PHASE1_NODE_LABELS)
    assert all(rel.startswith("RG_") and not rel.startswith("RG_POSSIBLE_") for rel in RG_PHASE1_EDGE_TYPES)


# ===========================================================================
# Audit regressions
# ===========================================================================


def _codex_session_record() -> dict:
    return {"type": "session_meta", "timestamp": TS0, "payload": {"id": "codex-session"}}


def _codex_message_record() -> dict:
    return {
        "type": "response_item",
        "timestamp": TS0,
        "payload": {"type": "message", "role": "user", "content": [{"type": "text", "text": "hello"}]},
    }


def test_codex_patch_end_before_output_pairs_and_keeps_prefix_roles():
    call_id = "call_" + "p" * 20
    records = [
        _codex_session_record(),
        _codex_message_record(),
        {"type": "response_item", "timestamp": TS1, "payload": {"type": "custom_tool_call", "call_id": call_id, "name": "apply_patch", "input": "patch"}},
        {"type": "response_item", "timestamp": TS2, "payload": {"type": "patch_apply_end", "call_id": call_id, "success": True}},
        {
            "type": "response_item",
            "timestamp": TS3,
            "payload": {
                "type": "custom_tool_call_output",
                "call_id": call_id,
                "output": "Success. Updated the following files:\nM src/a.py\nA src/b.py\nD src/c.py",
            },
        },
    ]
    graph = _extract("codex", records)
    assert len(_edges(graph, "RG_APPLIED")) == 1
    modified = _edges(graph, "RG_MODIFIED")
    assert len(modified) == 3
    assert {edge.props["role"] for edge in modified} == {"modified", "added", "deleted"}
    expected_file_ids = {
        compute_rg_node_id(
            "RgFile",
            PROJECT,
            VERSION,
            serialize_natural_key("file", normalize_repo_relative_path(path)[1]),
        )
        for path in ("src/a.py", "src/b.py", "src/c.py")
    }
    assert expected_file_ids <= {node.node_id for node in _nodes(graph, "RgFile")}
    assert "unconfirmed_change" not in _reasons(graph)


def test_codex_patch_failure_is_not_masked_by_success_output():
    call_id = "call_" + "q" * 20
    records = [
        _codex_session_record(),
        _codex_message_record(),
        {"type": "response_item", "timestamp": TS1, "payload": {"type": "custom_tool_call", "call_id": call_id, "name": "apply_patch", "input": "patch"}},
        {"type": "response_item", "timestamp": TS2, "payload": {"type": "patch_apply_end", "call_id": call_id, "success": False}},
        {
            "type": "response_item",
            "timestamp": TS3,
            "payload": {
                "type": "custom_tool_call_output",
                "call_id": call_id,
                "output": "Success. Updated the following files:\nM src/d.py",
            },
        },
    ]
    graph = _extract("codex", records)
    assert not _edges(graph, "RG_APPLIED")
    assert not _edges(graph, "RG_MODIFIED")
    assert not _nodes(graph, "RgChange")
    assert _edges(graph, "RG_REPORTED")
    assert "unconfirmed_change" in _reasons(graph)


def test_retest_and_checked_after_reject_simultaneous_timestamps():
    records = [
        _claude_record("assistant", [_text("run"), _use("toolu_" + "r" * 20, "Bash", {"command": "pytest -q tests/test_a.py"})], TS0),
        _claude_record("user", [_result("toolu_" + "r" * 20, "1 failed, 2 passed")], TS1),
        _claude_record("assistant", [_text("fix"), _use("toolu_" + "s" * 20, "Edit", {"file_path": "tests/test_a.py"})], TS1),
        _claude_record("user", [_result("toolu_" + "s" * 20, "The file tests/test_a.py has been updated successfully.")], TS1),
        _claude_record("assistant", [_text("rerun"), _use("toolu_" + "t" * 20, "Bash", {"command": "pytest -q tests/test_a.py"})], TS1),
        _claude_record("user", [_result("toolu_" + "t" * 20, "3 passed")], TS1),
    ]
    graph = _extract("claude", records)
    assert not _edges(graph, "RG_RETEST_OF")
    assert not _edges(graph, "RG_CHECKED_AFTER")
    reasons = _reasons(graph)
    assert "ambiguous_retest_order" in reasons
    assert "ambiguous_check_after_order" in reasons


def test_session_key_is_reused_across_source_revisions():
    records = [
        _claude_record("user", [_text("hello")], TS0),
        _claude_record("assistant", [_text("world")], TS1),
    ]
    first = _extract("claude", records, source_revision="rev-1")
    second = _extract("claude", records, source_revision="rev-2")
    first_session = _nodes(first, "RgSession")[0]
    second_session = _nodes(second, "RgSession")[0]
    assert first_session.node_id == second_session.node_id
    assert {node.node_id for node in _nodes(first, "RgTurn")}.isdisjoint(
        {node.node_id for node in _nodes(second, "RgTurn")}
    )
    assert {node.node_id for node in _nodes(first, "RgChunk")}.isdisjoint(
        {node.node_id for node in _nodes(second, "RgChunk")}
    )


def test_duplicate_call_id_before_result_never_false_matches():
    duplicate_id = "toolu_" + "u" * 20
    records = [
        _claude_record("assistant", [_text("first"), _use(duplicate_id, "Bash", {"command": "echo one"})], TS0),
        _claude_record("assistant", [_use(duplicate_id, "Bash", {"command": "echo two"})], TS1),
        _claude_record("user", [_result(duplicate_id, "ambiguous output")], TS2),
    ]
    graph = _extract("claude", records)
    assert not _edges(graph, "RG_RETURNED")
    reasons = _reasons(graph)
    assert "duplicate_call_id" in reasons
    assert "unmatched_call" in reasons
    assert "orphan_result" in reasons
    assert "duplicate_id" in {node.props["link_status"] for node in _nodes(graph, "RgCall")}


def test_parsed_session_accepts_z_suffixed_timestamps():
    session = TranscriptSession(
        session_id_hash=_sha("z-session"),
        provider="claude",
        project=PROJECT,
        started_at="2026-01-01T00:00:00Z",
        ended_at="2026-01-01T00:00:09Z",
        source_locator_hash=SOURCE_LOC,
    )
    parsed = ParsedTranscript(session=session, turns=[_turn(1, "a")])
    graph = _extract("parsed", parsed)
    session_node = _nodes(graph, "RgSession")[0]
    assert session_node.props["time"]["started_at"] == "2026-01-01T00:00:00+00:00"
    assert session_node.props["time"]["ended_at"] == "2026-01-01T00:00:09+00:00"


def test_empty_result_is_distinct_from_unmatched_call():
    records = [
        _claude_record("assistant", [_text("empty"), _use("toolu_" + "v" * 20, "Bash", {"command": "true"})], TS0),
        _claude_record("user", [_result("toolu_" + "v" * 20, "")], TS1),
        _claude_record("assistant", [_use("toolu_" + "w" * 20, "Bash", {"command": "no response"})], TS2),
    ]
    graph = _extract("claude", records)
    results = _nodes(graph, "RgResult")
    assert len(results) == 1
    assert results[0].props["is_empty"] is True
    assert results[0].props["outcome"] == "empty"
    calls = _nodes(graph, "RgCall")
    statuses = {node.props["link_status"] for node in calls}
    assert "matched" in statuses
    assert "unmatched" in statuses
    unmatched = next(node for node in calls if node.props["link_status"] == "unmatched")
    assert unmatched.props["attributed_to_turn"] is False


def test_pg_pi_store_e2e_scope_and_identity_conflicts_propagate():
    state = _FakeState()
    store = _fake_store(state)
    pi_store = PgPiStore(graph=store)
    graph = _simple_claude_graph()

    with pytest.raises(RelationshipGraphValidationError):
        pi_store.write_relationship_graph(replace(graph, project=OTHER_PROJECT))
    with pytest.raises(RelationshipGraphValidationError):
        pi_store.write_relationship_graph(replace(graph, version_key=OTHER_VERSION))
    assert not state.nodes
    assert not state.edges

    session_node = next(node for node in graph.nodes if node.label == "RgSession")
    state.nodes[session_node.node_id] = {
        "node_id": session_node.node_id,
        "label": "RgTurn",
        "project": PROJECT,
        "version_key": VERSION,
        "content_hash": None,
        "props": "{}",
    }
    state.snapshot = (dict(state.nodes), dict(state.edges), state.edge_seq)
    with pytest.raises(GraphNodeIdentityConflictError):
        pi_store.write_relationship_graph(graph)
    assert state.rollbacks >= 1
