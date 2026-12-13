"""CouchDB -> Pi feeder contract tests; no live store, model, or network."""

from __future__ import annotations

import base64
import hashlib
import json

import pytest

from agent_knowledge.couchdb_source.document_model import (
    SourceDocType,
    build_conversation_chunk_document,
    build_tool_evidence_bundle_document,
    build_transcript_session_document,
    sha256_hash,
)
from agent_knowledge.couchdb_source.source_store import InMemoryCouchDBSourceStore
from agent_knowledge.llm_brain_core.pi_compact.couchdb_feed import (
    EXCLUSION_EXPLICIT,
    EXCLUSION_HASH_INVALID,
    EXCLUSION_NO_DIALOGUE_TURNS,
    EXCLUSION_NO_USER_TURN,
    EXCLUSION_NOT_ALLOWLISTED,
    EXCLUSION_PROJECT_MISSING,
    EXCLUSION_PROVIDER_MISSING,
    EXCLUSION_ROLE_STRUCTURE_MISSING,
    EXCLUSION_SOURCE_UNRESOLVED,
    EXCLUSION_TOOL_EVIDENCE_BODY_MISSING,
    EXCLUSION_TOOL_EVIDENCE_MISSING,
    EXCLUSION_STATUS,
    FeedCursor,
    build_source_snapshot,
    iter_eligible_session_candidates,
)
from agent_knowledge.llm_brain_core.pi_compact import slicer
from agent_knowledge.llm_brain_core.pi_compact.correction_cli import load_source_snapshot
from agent_knowledge.llm_brain_core.pi_compact.timeline import build_session_timeline
from agent_knowledge.session_memory.transcript_model import TranscriptChunk, TranscriptSession


def _hash(label: str) -> str:
    return "sha256:" + hashlib.sha256(label.encode("utf-8")).hexdigest()


def _chunk_body(session_hash: str, start: int, turns: list[tuple[str, str]]) -> str:
    lines = [f"session_id_hash: {session_hash}", f"turn_start_index: {start}"]
    for role, text in turns:
        lines.append("")
        lines.append(f"{role}: {text}")
    return "\n".join(lines)


def _store_with_session(
    *,
    project: str = "neurons",
    provider: str = "codex",
    label: str = "s1",
    turns: list[tuple[str, str]] | None = None,
    source_status: str = "source_locator_private_spool_only",
    include_tool_evidence: bool = True,
) -> tuple[InMemoryCouchDBSourceStore, str]:
    store = InMemoryCouchDBSourceStore()
    session_hash = _hash(f"{provider}:{label}")
    store.put(
        build_transcript_session_document(
            session=TranscriptSession(
                session_id_hash=session_hash,
                provider=provider,
                project=project,
                started_at="2026-01-01T00:00:00Z",
                ended_at="2026-01-01T00:10:00Z",
                source_status=source_status,
                source_locator_hash=_hash(f"/private/{label}.jsonl"),
                observed_at_start="2026-01-01T00:00:00Z",
                observed_at_end="2026-01-01T00:10:00Z",
            )
        )
    )
    turns = turns or [("user", "hello"), ("assistant", "hi")]
    chunk = TranscriptChunk.from_text(
        chunk_id="chunk_1",
        session_id_hash=session_hash,
        provider=provider,
        project=project,
        turn_start_index=1,
        turn_end_index=len(turns),
        text=_chunk_body(session_hash, 1, turns),
        observed_at_start="2026-01-01T00:00:00Z",
        observed_at_end="2026-01-01T00:10:00Z",
    )
    store.put(build_conversation_chunk_document(chunk=chunk))
    if include_tool_evidence:
        store.put(
            build_tool_evidence_bundle_document(
                session_id_hash=session_hash,
                provider=provider,
                project=project,
                part_index=1,
                part_count=1,
                evidence_index_start=1,
                evidence_index_end=1,
                record_content_hashes=[_hash(f"evidence:{label}")],
                body=(
                    "### 1 test/passed\n"
                    "- tool: shell\n"
                    "- command: pytest -q\n"
                    "- result: 1 passed\n"
                ),
                observed_at_start="2026-01-01T00:05:00Z",
                source_locator_hash=_hash(f"/private/{label}-evidence.jsonl"),
            )
        )
    return store, session_hash


def test_selects_structured_session_and_builds_canonical_snapshot() -> None:
    store, session_hash = _store_with_session()

    selection = iter_eligible_session_candidates(store, limit=10)

    assert selection.exclusions == ()
    assert selection.scanned_sessions == 1
    assert len(selection.candidates) == 1
    candidate = selection.candidates[0]
    assert candidate.session_id_hash == session_hash
    assert [turn.role for turn in candidate.turns] == ["user", "assistant"]
    assert repr(candidate).find("hello") == -1

    snapshot = build_source_snapshot(candidate)
    attestation, records = load_source_snapshot(snapshot)
    assert attestation.stream_complete is True
    assert attestation.emitted_turn_records == 2
    assert [record.role for record in records] == ["user", "assistant"]
    assert snapshot["source_lane"] == "couchdb"
    assert "hello" not in repr(attestation)

    sliced = slicer.slice_source_stream(
        records=records,
        attestation=attestation,
        project=candidate.project,
        provider=candidate.provider,
        session_id_hash=candidate.session_id_hash,
        source_locator_hash=candidate.source_locator_hash,
        redaction_version=attestation.redaction_version,
        committed_cursor=None,
        budget_bytes=100_000,
    )
    assert sliced.gaps == ()
    assert len(sliced.windows) == 1


def test_unstructured_pi_wire_chunk_is_excluded_not_guessed() -> None:
    store = InMemoryCouchDBSourceStore()
    session_hash = _hash("pi:raw")
    store.put(
        build_transcript_session_document(
            session=TranscriptSession(
                session_id_hash=session_hash,
                provider="pi",
                project="neurons",
                started_at="2026-01-01T00:00:00Z",
                source_locator_hash=_hash("/private/pi.jsonl"),
            )
        )
    )
    chunk = TranscriptChunk.from_text(
        chunk_id="chunk_raw",
        session_id_hash=session_hash,
        provider="pi",
        project="neurons",
        turn_start_index=1,
        turn_end_index=1,
        text="user text without canonical role structure",
        observed_at_start="2026-01-01T00:00:00Z",
    )
    store.put(build_conversation_chunk_document(chunk=chunk))

    selection = iter_eligible_session_candidates(store, limit=10)

    assert selection.candidates == ()
    assert [item.reason_code for item in selection.exclusions] == [
        EXCLUSION_ROLE_STRUCTURE_MISSING
    ]


def test_explicit_and_source_status_exclusions_are_reported() -> None:
    store, session_hash = _store_with_session(label="explicit")
    second, second_hash = _store_with_session(label="abandoned", source_status="abandoned")
    for doc_id, doc in second._docs.items():  # test-only store inspection
        store._docs[doc_id] = doc

    selection = iter_eligible_session_candidates(
        store, limit=10, excluded_session_hashes=[session_hash]
    )

    reasons = {item.session_id_hash: item.reason_code for item in selection.exclusions}
    assert reasons[session_hash] == EXCLUSION_EXPLICIT
    assert reasons[second_hash] == EXCLUSION_STATUS
    assert selection.candidates == ()


def test_explicit_exclusion_precedes_repairable_metadata_in_scan_order() -> None:
    store, skipped_hash = _store_with_session(label="explicit-missing-provider")
    skipped_doc = next(
        doc
        for doc in store._docs.values()
        if doc.get("doc_type") == SourceDocType.TRANSCRIPT_SESSION
        and doc.get("session_id_hash") == skipped_hash
    )
    skipped_doc["provider"] = ""
    valid_store, valid_hash = _store_with_session(label="explicit-provider-valid")
    _copy_store_documents(store, valid_store)

    selection = iter_eligible_session_candidates(
        store,
        limit=10,
        excluded_session_hashes=[skipped_hash],
    )

    reasons = {item.session_id_hash: item.reason_code for item in selection.exclusions}
    assert reasons[skipped_hash] == EXCLUSION_EXPLICIT
    assert EXCLUSION_PROVIDER_MISSING not in reasons.values()
    assert [item.session_id_hash for item in selection.candidates] == [valid_hash]
    assert selection.truncated is False


def test_project_missing_is_repairable_barrier_and_rescanned_after_correction() -> None:
    store, session_hash = _store_with_session(label="missing-project")
    session_doc = next(
        doc
        for doc in store._docs.values()
        if doc.get("doc_type") == SourceDocType.TRANSCRIPT_SESSION
    )
    session_doc["project"] = ""

    first = iter_eligible_session_candidates(store, limit=10)

    assert first.candidates == ()
    assert [item.reason_code for item in first.exclusions] == [
        EXCLUSION_PROJECT_MISSING
    ]
    assert first.truncated is True
    assert first.scan_barrier is True
    assert first.scan_barrier_reason_code == EXCLUSION_PROJECT_MISSING
    assert first.next_cursor.token() == ""

    session_doc["project"] = "neurons"
    repaired = iter_eligible_session_candidates(
        store,
        limit=10,
        cursor=first.next_cursor.token(),
    )

    assert repaired.exclusions == ()
    assert [item.session_id_hash for item in repaired.candidates] == [session_hash]


def test_hash_invalid_is_repairable_barrier_and_blocks_cursor_advance() -> None:
    source_store, _ = _store_with_session(project="aa-invalid", label="invalid-barrier")
    store = InMemoryCouchDBSourceStore()
    session_doc_id = _copy_store_documents(store, source_store)
    invalid_hash = "not-a-valid-session-hash"
    invalid_doc = dict(store._docs[session_doc_id])
    invalid_doc["session_id_hash"] = invalid_hash
    store._docs[session_doc_id] = invalid_doc

    selection = iter_eligible_session_candidates(store, limit=10)

    assert selection.candidates == ()
    assert [item.reason_code for item in selection.exclusions] == [
        EXCLUSION_HASH_INVALID
    ]
    assert selection.truncated is True
    assert selection.scan_barrier is True
    assert selection.scan_barrier_reason_code == EXCLUSION_HASH_INVALID
    assert selection.next_cursor.token() == ""


def test_explicit_exclusion_matches_normalized_scan_key_for_malformed_position() -> None:
    source_store, _ = _store_with_session(project="aa-invalid", label="invalid-explicit")
    store = InMemoryCouchDBSourceStore()
    session_doc_id = _copy_store_documents(store, source_store)
    invalid_hash = "not-a-valid-session-hash"
    invalid_doc = dict(store._docs[session_doc_id])
    invalid_doc["session_id_hash"] = invalid_hash
    store._docs[session_doc_id] = invalid_doc
    normalized_key = _scan_order("aa-invalid", invalid_hash)[1]

    selection = iter_eligible_session_candidates(
        store,
        limit=10,
        excluded_session_hashes=[normalized_key],
    )

    assert selection.candidates == ()
    assert [item.reason_code for item in selection.exclusions] == [
        EXCLUSION_EXPLICIT
    ]
    assert selection.truncated is False
    assert selection.scan_barrier is False
    assert selection.next_cursor.session_id_hash == normalized_key


def test_cursor_resume_returns_the_next_session() -> None:
    store, first_hash = _store_with_session(label="a")
    second, second_hash = _store_with_session(label="b")
    for doc_id, doc in second._docs.items():
        store._docs[doc_id] = doc

    expected = sorted([first_hash, second_hash])
    first_page = iter_eligible_session_candidates(store, limit=1)
    assert [item.session_id_hash for item in first_page.candidates] == [expected[0]]
    assert first_page.truncated is True

    token = first_page.next_cursor.token()
    assert FeedCursor.from_token(token) == first_page.next_cursor
    second_page = iter_eligible_session_candidates(store, limit=1, cursor=token)
    assert [item.session_id_hash for item in second_page.candidates] == [expected[1]]
    assert second_page.next_cursor.session_id_hash == expected[1]
    assert second_page.cursor_migration_reason == ""


def test_tool_evidence_becomes_work_event_without_prompt_text() -> None:
    store, session_hash = _store_with_session(include_tool_evidence=False)
    body = (
        "### 1 test/failed\n"
        "- tool: shell\n"
        "- command: pytest -q\n"
        "- result: 3 failed\n"
    )
    store.put(
        build_tool_evidence_bundle_document(
            session_id_hash=session_hash,
            provider="codex",
            project="neurons",
            part_index=1,
            part_count=1,
            evidence_index_start=1,
            evidence_index_end=1,
            record_content_hashes=[_hash("evidence-1")],
            body=body,
            observed_at_start="2026-01-01T00:05:00Z",
            source_locator_hash=_hash("/private/evidence.jsonl"),
        )
    )
    candidate = iter_eligible_session_candidates(store, limit=1).candidates[0]
    assert len(candidate.tool_evidence_bundles) == 1

    timeline = build_session_timeline(candidate, build_source_snapshot(candidate))

    roles = [event.role for event in timeline.events]
    assert roles.count("prompt") == 1
    assert roles.count("response") == 1
    work = [event for event in timeline.events if event.role == "work"]
    assert len(work) == 1
    assert work[0].work_kind == "test"
    assert work[0].outcome == "failed"
    assert work[0].tool_name == "shell"
    assert work[0].call_ref == work[0].event_id
    assert "pytest -q" in work[0].command_summary
    prompt = next(event for event in timeline.events if event.role == "prompt")
    assert prompt.summary == ""
    assert "hello" not in repr(prompt)
    assert timeline.gaps == ()


def _store_with_raw_body(
    body: str, *, label: str = "raw", turn_end_index: int = 1
) -> InMemoryCouchDBSourceStore:
    store = InMemoryCouchDBSourceStore()
    session_hash = _hash(f"codex:{label}")
    store.put(
        build_transcript_session_document(
            session=TranscriptSession(
                session_id_hash=session_hash,
                provider="codex",
                project="neurons",
                started_at="2026-01-01T00:00:00Z",
                source_locator_hash=_hash(f"/private/{label}.jsonl"),
            )
        )
    )
    store.put(
        build_conversation_chunk_document(
            chunk=TranscriptChunk.from_text(
                chunk_id="chunk_1",
                session_id_hash=session_hash,
                provider="codex",
                project="neurons",
                turn_start_index=1,
                turn_end_index=turn_end_index,
                text=body,
            )
        )
    )
    return store


def test_system_observed_block_is_skipped_before_roles() -> None:
    session_hash = _hash("codex:system")
    body = (
        f"session_id_hash: {session_hash}\n"
        "turn_start_index: 1\n\n"
        "system_observed: model=codex; cwd=/workspace\n\n"
        "user: hello\n\n"
        "assistant: hi"
    )
    selection = iter_eligible_session_candidates(
        _store_with_raw_body(body, label="system", turn_end_index=3),
        limit=1,
        require_tool_evidence=False,
    )

    assert selection.exclusions == ()
    assert [turn.role for turn in selection.candidates[0].turns] == [
        "user",
        "assistant",
    ]
    # The skipped system_observed block consumed source ordinal 1.
    assert [turn.ordinal for turn in selection.candidates[0].turns] == [2, 3]


def test_system_observed_only_is_excluded_not_promoted_to_a_role() -> None:
    session_hash = _hash("codex:system-only")
    body = (
        f"session_id_hash: {session_hash}\n"
        "turn_start_index: 1\n\n"
        "system_observed: model=codex; cwd=/workspace"
    )
    selection = iter_eligible_session_candidates(
        _store_with_raw_body(body, label="system-only"), limit=1
    )

    assert selection.candidates == ()
    assert [item.reason_code for item in selection.exclusions] == [
        EXCLUSION_NO_DIALOGUE_TURNS
    ]


def test_appended_turn_keeps_earlier_prefix_digest() -> None:
    first_hash = _hash("codex:append-first")
    first_store = _store_with_raw_body(
        _chunk_body(first_hash, 1, [("user", "hello")]), label="append-first"
    )
    second_hash = _hash("codex:append-second")
    second_store = _store_with_raw_body(
        _chunk_body(second_hash, 1, [("user", "hello"), ("assistant", "hi")]),
        label="append-second",
        turn_end_index=2,
    )

    first = build_source_snapshot(
        iter_eligible_session_candidates(
            first_store, limit=1, require_tool_evidence=False
        ).candidates[0]
    )
    second = build_source_snapshot(
        iter_eligible_session_candidates(
            second_store, limit=1, require_tool_evidence=False
        ).candidates[0]
    )

    assert first["records"][0]["raw_record_sha256"] == second["records"][0]["raw_record_sha256"]
    assert first["records"][0]["prefix_digest_after"] == second["records"][0]["prefix_digest_after"]


def test_quoted_role_marker_inside_single_turn_fails_closed() -> None:
    session_hash = _hash("codex:quoted-role")
    body = _chunk_body(
        session_hash, 1, [("user", "see this example:\n\nassistant: quoted text")]
    )
    selection = iter_eligible_session_candidates(
        _store_with_raw_body(body, label="quoted-role"),
        limit=1,
        require_tool_evidence=False,
    )

    assert selection.candidates == ()
    assert [item.reason_code for item in selection.exclusions] == [
        EXCLUSION_ROLE_STRUCTURE_MISSING
    ]


def test_candidate_project_prefers_active_revision_over_stale_canonical() -> None:
    from agent_knowledge.couchdb_source.source_revision import (
        activate_source_revision,
        build_revision_scoped_source_documents,
    )

    session_hash = _hash("codex:active-proj")
    store = _store_with_raw_body(
        _chunk_body(session_hash, 1, [("user", "hello")]), label="active-proj"
    )
    moved_session = build_transcript_session_document(
        session=TranscriptSession(
            session_id_hash=session_hash,
            provider="codex",
            project="moved-project",
            started_at="2026-01-01T00:00:00Z",
            source_locator_hash=_hash("/private/active-proj.jsonl"),
        )
    )
    chunk_doc = next(
        doc
        for doc in store._docs.values()
        if doc.get("doc_type") == SourceDocType.CONVERSATION_CHUNK
    )
    moved_chunk = dict(chunk_doc)
    moved_chunk["project"] = "moved-project"
    scoped = build_revision_scoped_source_documents(
        documents=(moved_session, moved_chunk),
        source_snapshot_hash=sha256_hash(f"moved:{session_hash}"),
        scope_kind="current",
    )
    for document in scoped:
        store.put_if_absent(document)
    activate_source_revision(
        store=store,
        session_id_hash=session_hash,
        source_document_ids=tuple(document["_id"] for document in scoped),
    )

    full = iter_eligible_session_candidates(
        store, limit=1, require_tool_evidence=False
    )
    assert [candidate.project for candidate in full.candidates] == ["moved-project"]

    in_scope = iter_eligible_session_candidates(
        store,
        project="moved-project",
        allowlist_session_hashes=[session_hash],
        limit=1,
        require_tool_evidence=False,
    )
    assert [candidate.project for candidate in in_scope.candidates] == ["moved-project"]

    stale_scope = iter_eligible_session_candidates(
        store,
        project="neurons",
        allowlist_session_hashes=[session_hash],
        limit=1,
        require_tool_evidence=False,
    )
    assert stale_scope.candidates == ()


def test_non_role_prefix_is_rejected() -> None:
    session_hash = _hash("codex:bad-role")
    body = (
        f"session_id_hash: {session_hash}\n"
        "turn_start_index: 1\n\n"
        "system: not-a-role\n\n"
        "user: hello"
    )
    selection = iter_eligible_session_candidates(
        _store_with_raw_body(body, label="bad-role"),
        limit=1,
        require_tool_evidence=False,
    )

    assert selection.candidates == ()
    assert [item.reason_code for item in selection.exclusions] == [
        EXCLUSION_ROLE_STRUCTURE_MISSING
    ]


def test_assistant_only_session_is_not_eligible() -> None:
    store, _ = _store_with_session(turns=[("assistant", "only a response")])

    selection = iter_eligible_session_candidates(store, limit=1)

    assert selection.candidates == ()
    assert [item.reason_code for item in selection.exclusions] == [
        EXCLUSION_NO_USER_TURN
    ]


def test_session_without_tool_evidence_is_selected_with_work_unavailable() -> None:
    store, _ = _store_with_session(include_tool_evidence=False)

    selection = iter_eligible_session_candidates(store, limit=1)

    assert selection.exclusions == ()
    candidate = selection.candidates[0]
    assert candidate.tool_evidence_state == "missing"
    timeline = build_session_timeline(candidate, build_source_snapshot(candidate))
    assert {event.role for event in timeline.events} == {"prompt", "response"}
    assert "work_unavailable" in timeline.gaps


def test_strict_tool_evidence_requirement_excludes_missing_bundles() -> None:
    store, _ = _store_with_session(include_tool_evidence=False)

    selection = iter_eligible_session_candidates(
        store, limit=1, require_tool_evidence=True
    )

    assert selection.candidates == ()
    assert [item.reason_code for item in selection.exclusions] == [
        EXCLUSION_TOOL_EVIDENCE_MISSING
    ]


def _split_body(session_hash: str, *, part_index: int, part_count: int, text: str) -> str:
    return (
        f"session_id_hash: {session_hash}\n"
        "turn_start_index: 1\n"
        f"turn_part_index: {part_index}\n"
        f"turn_part_count: {part_count}\n"
        "char_start: 0\n"
        "char_end: 3913\n\n"
        f"{text}"
    )


def _store_with_live_shape() -> tuple[InMemoryCouchDBSourceStore, str]:
    store = InMemoryCouchDBSourceStore()
    session_hash = _hash("codex:live-001d3a")
    store.put(
        build_transcript_session_document(
            session=TranscriptSession(
                session_id_hash=session_hash,
                provider="codex",
                project="neurons",
                started_at="2026-01-01T00:00:00Z",
                source_locator_hash=_hash("/private/live-001d3a.jsonl"),
            )
        )
    )
    bodies = [
        _split_body(session_hash, part_index=1, part_count=3, text="user: u1"),
        _split_body(session_hash, part_index=2, part_count=3, text="u1 continued"),
        _split_body(session_hash, part_index=3, part_count=3, text="u1 final"),
        (
            f"session_id_hash: {session_hash}\nturn_start_index: 2\n\n"
            "assistant: a2\n\nuser: u3\n\nassistant: a4"
        ),
        f"session_id_hash: {session_hash}\nturn_start_index: 5\n\nuser: u5\n\nuser: u6",
    ]
    chunk_ranges = [(1, 1), (1, 1), (1, 1), (2, 4), (5, 6)]
    for index, (body, (range_start, range_end)) in enumerate(
        zip(bodies, chunk_ranges), start=1
    ):
        store.put(
            build_conversation_chunk_document(
                chunk=TranscriptChunk(
                    chunk_id=f"chunk_{index}",
                    session_id_hash=session_hash,
                    provider="codex",
                    project="neurons",
                    turn_start_index=range_start,
                    turn_end_index=range_end,
                    redacted_text=body,
                    content_hash=_hash(f"chunk:{index}"),
                )
            )
        )
    for index in range(1, 10):
        store.put(
            build_tool_evidence_bundle_document(
                session_id_hash=session_hash,
                provider="codex",
                project="neurons",
                part_index=index,
                part_count=9,
                evidence_index_start=index,
                evidence_index_end=index,
                record_content_hashes=[_hash(f"evidence:{index}")],
                body=(
                    f"### {index} test/passed\n"
                    "- tool: shell\n"
                    "- command: pytest -q\n"
                    "- result: 1 passed\n"
                ),
                observed_at_start="2026-01-01T00:05:00Z",
                source_locator_hash=_hash("/private/live-evidence.jsonl"),
            )
        )
    return store, session_hash


def test_live_shape_split_parts_merge_and_keep_four_user_two_assistant() -> None:
    store, _ = _store_with_live_shape()

    selection = iter_eligible_session_candidates(store, limit=1)

    assert selection.exclusions == ()
    candidate = selection.candidates[0]
    roles = [turn.role for turn in candidate.turns]
    assert roles.count("user") == 4
    assert roles.count("assistant") == 2
    assert candidate.turns[0].redacted_text == "u1u1 continuedu1 final"
    assert len(candidate.tool_evidence_bundles) == 9
    assert candidate.tool_evidence_state == "available"


def test_placeholder_tool_evidence_without_body_is_unusable() -> None:
    from agent_knowledge.llm_brain_core.pi_compact.couchdb_feed import (
        _has_usable_tool_evidence,
    )

    assert _has_usable_tool_evidence([]) is False
    assert _has_usable_tool_evidence([{"body": ""}]) is False
    assert _has_usable_tool_evidence([{"body": "### 1 test/passed\n- tool: shell"}]) is True


def test_v2_document_transcript_is_parsed_as_roles() -> None:
    session_hash = _hash("codex:v2")
    body = (
        "---\n"
        "schema_version: agent_knowledge_document.v2\n"
        "result_type: conversation_chunk\n"
        "turn_start_index: 10\n"
        "turn_end_index: 11\n"
        "part_index: 1\n"
        "part_count: 1\n"
        "---\n"
        "# Conversation Chunk\n"
        "## Transcript\n"
        '{"type":"response_item","timestamp":"2026-01-01T00:00:10Z","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"hello"}]}}\n'
        '{"type":"response_item","timestamp":"2026-01-01T00:00:11Z","payload":{"type":"message","role":"assistant","content":[{"type":"output_text","text":"hi"}]}}\n'
        '{"type":"response_item","timestamp":"2026-01-01T00:00:12Z","payload":{"type":"custom_tool_call","name":"exec","call_id":"x1","input":"pytest -q"}}\n'
        '{"type":"response_item","timestamp":"2026-01-01T00:00:13Z","payload":{"type":"custom_tool_call_output","call_id":"x1","output":"3 passed"}}\n'
    )
    selection = iter_eligible_session_candidates(
        _store_with_raw_body(body, label="v2"), limit=1, require_tool_evidence=False
    )

    assert selection.exclusions == ()
    candidate = selection.candidates[0]
    assert [(turn.ordinal, turn.role, turn.redacted_text) for turn in candidate.turns] == [
        (1, "user", "hello"),
        (2, "assistant", "hi"),
    ]
    assert len(candidate.source_work_events) == 1
    timeline = build_session_timeline(candidate, build_source_snapshot(candidate))
    assert {event.role for event in timeline.events} == {"prompt", "response", "work"}
    assert next(event for event in timeline.events if event.role == "work").call_ref


def test_incomplete_split_group_is_skipped_with_gap() -> None:
    from agent_knowledge.llm_brain_core.pi_compact.couchdb_feed import (
        ParsedTurn,
        _merge_split_turns,
    )

    complete = ParsedTurn(1, "user", "a", None, "missing", 1, 2, "c1", _hash("c1"))
    complete_tail = ParsedTurn(1, "", "b", None, "missing", 2, 2, "c1", _hash("c1"))
    incomplete = ParsedTurn(2, "user", "c", None, "missing", 2, 3, "c2", _hash("c2"))
    merged, skipped = _merge_split_turns([complete, complete_tail, incomplete])

    assert [turn.ordinal for turn in merged] == [1]
    assert merged[0].redacted_text == "ab"
    assert skipped == (2,)


def test_work_event_accepts_empty_result_line() -> None:
    store, session_hash = _store_with_session(include_tool_evidence=False)
    store.put(
        build_tool_evidence_bundle_document(
            session_id_hash=session_hash,
            provider="codex",
            project="neurons",
            part_index=1,
            part_count=1,
            evidence_index_start=1,
            evidence_index_end=1,
            record_content_hashes=[_hash("empty-result")],
            body="### 1 live_proof/pass\n- tool: exec\n- command: true\n- result:\n",
            observed_at_start="2026-01-01T00:05:00Z",
            source_locator_hash=_hash("/private/empty-result.jsonl"),
        )
    )
    candidate = iter_eligible_session_candidates(store, limit=1).candidates[0]
    timeline = build_session_timeline(candidate, build_source_snapshot(candidate))

    work = [event for event in timeline.events if event.role == "work"]
    assert len(work) == 1
    assert work[0].work_kind == "live_proof"
    assert timeline.gaps == ()


def test_selected_smoke_session_has_prompt_work_and_response() -> None:
    store, _ = _store_with_session()

    selection = iter_eligible_session_candidates(store, limit=1)

    assert selection.exclusions == ()
    candidate = selection.candidates[0]
    timeline = build_session_timeline(candidate, build_source_snapshot(candidate))
    roles = [event.role for event in timeline.events]
    assert roles.count("prompt") >= 1
    assert roles.count("work") >= 1
    assert roles.count("response") >= 1


def test_allowlist_selects_only_requested_session_hashes() -> None:
    store, first_hash = _store_with_session(label="a")
    second, second_hash = _store_with_session(label="b")
    for doc_id, doc in second._docs.items():
        store._docs[doc_id] = doc

    selection = iter_eligible_session_candidates(
        store, limit=10, allowlist_session_hashes=[first_hash]
    )

    assert [item.session_id_hash for item in selection.candidates] == [first_hash]
    assert selection.exclusions == ()


def test_markdown_blank_lines_inside_a_turn_do_not_break_parsing() -> None:
    store, _ = _store_with_session(
        turns=[("user", "first line\n\nsecond paragraph"), ("assistant", "done")]
    )

    selection = iter_eligible_session_candidates(store, limit=1)

    assert selection.exclusions == ()
    candidate = selection.candidates[0]
    assert candidate.turns[0].redacted_text == "first line\n\nsecond paragraph"
    assert candidate.turns[1].redacted_text == "done"


def test_cursor_scan_and_wire_construction_paths_are_unambiguous() -> None:
    from agent_knowledge.llm_brain_core.pi_compact.couchdb_feed import CouchFeedError

    hash_shaped_raw_project = "sha256:" + "a" * 64
    session_hash = _hash("cursor-construction-session")

    scan_cursor = FeedCursor.from_scan_position(hash_shaped_raw_project, session_hash)
    wire_cursor = FeedCursor.from_wire_keys(hash_shaped_raw_project, session_hash)

    assert scan_cursor.project == _scan_order(hash_shaped_raw_project, session_hash)[0]
    assert scan_cursor.project != hash_shaped_raw_project
    assert wire_cursor.project == hash_shaped_raw_project
    assert wire_cursor.session_id_hash == session_hash
    with pytest.raises(CouchFeedError) as excinfo:
        FeedCursor(project="neurons", session_id_hash=session_hash)
    assert excinfo.value.reason_code == "pi_cursor_invalid"


def test_invalid_cursor_is_rejected_without_echoing_input() -> None:
    from agent_knowledge.llm_brain_core.pi_compact.couchdb_feed import CouchFeedError

    with pytest.raises(CouchFeedError) as excinfo:
        FeedCursor.from_token("not-a-cursor")
    assert excinfo.value.reason_code == "pi_cursor_invalid"
    assert "not-a-cursor" not in str(excinfo.value)


def _legacy_cursor_token(project: str, session_id_hash: str) -> str:
    raw = json.dumps(
        [project, session_id_hash],
        ensure_ascii=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return base64.urlsafe_b64encode(raw).decode("ascii")


def test_legacy_cursor_with_invalid_session_hash_is_hard_rejected() -> None:
    from agent_knowledge.llm_brain_core.pi_compact.couchdb_feed import CouchFeedError

    token = _legacy_cursor_token("legacy-project", "not-a-hash")

    with pytest.raises(CouchFeedError) as excinfo:
        FeedCursor.from_token(token)
    assert excinfo.value.reason_code == "pi_cursor_invalid"


def test_legacy_cursor_token_restarts_scan_and_marks_migration() -> None:
    store, _ = _store_with_session(label="legacy-restart-a")
    for label in ("legacy-restart-b", "legacy-restart-c"):
        other, _ = _store_with_session(label=label)
        _copy_store_documents(store, other)
    token = _legacy_cursor_token("cursor-only-project", _hash("cursor-only-session"))

    assert FeedCursor.from_token(token) == FeedCursor()

    baseline = iter_eligible_session_candidates(store, limit=2)
    migrated = iter_eligible_session_candidates(store, limit=2, cursor=token)

    assert baseline.cursor_migration_reason == ""
    assert migrated.cursor_migration_reason == "pi_cursor_legacy_scan_restart"
    assert migrated.candidates == baseline.candidates
    assert migrated.exclusions == baseline.exclusions
    assert migrated.next_cursor == baseline.next_cursor
    assert migrated.truncated == baseline.truncated
    assert migrated.scan_truncated == baseline.scan_truncated
    assert migrated.scanned_sessions == baseline.scanned_sessions

    reparsed = iter_eligible_session_candidates(
        store,
        limit=2,
        cursor=FeedCursor.from_token(token),
    )
    assert reparsed.cursor_migration_reason == "pi_cursor_legacy_scan_restart"
    assert reparsed.candidates == baseline.candidates


def test_legacy_cursor_migration_is_public_safe_in_backfill_report() -> None:
    store, _ = _store_with_session(label="legacy-report")
    legacy_project = "cursor-only-project"
    legacy_session = _hash("cursor-only-session")
    token = _legacy_cursor_token(legacy_project, legacy_session)

    from agent_knowledge.llm_brain_core.pi_compact.couchdb_backfill import (
        run_couchdb_pi_backfill,
    )

    report = run_couchdb_pi_backfill(
        source_store=store,
        pg=None,
        store=None,
        client=None,
        limit=10,
        cursor=token,
        dry_run_select=True,
    )
    baseline = run_couchdb_pi_backfill(
        source_store=store,
        pg=None,
        store=None,
        client=None,
        limit=10,
        dry_run_select=True,
    )

    assert "cursor_migration" not in baseline
    migration = report["cursor_migration"]
    assert migration["reason_code"] == "pi_cursor_legacy_scan_restart"
    assert migration["severity"] == "warning"
    assert migration["scan_restarted"] is True
    assert migration["positional_resume"] is False
    assert "cannot be honored positionally" in migration["message"]
    assert "restarts from the beginning" in migration["message"]
    assert (
        report["selection"]["selection_digest"]
        == baseline["selection"]["selection_digest"]
    )
    assert report["selection"]["next_cursor"] == baseline["selection"]["next_cursor"]
    serialized = json.dumps(report, sort_keys=True)
    assert legacy_project not in serialized
    assert legacy_session not in serialized


def test_legacy_cursor_migration_is_in_non_dry_run_report() -> None:
    token = _legacy_cursor_token("cursor-only-project", _hash("cursor-only-session"))

    from agent_knowledge.llm_brain_core.pi_compact.couchdb_backfill import (
        run_couchdb_pi_backfill,
    )

    report = run_couchdb_pi_backfill(
        source_store=InMemoryCouchDBSourceStore(),
        pg=None,
        store=None,
        client=None,
        limit=10,
        cursor=token,
    )

    assert report["status"] == "no_work"
    assert report["cursor_migration"]["reason_code"] == "pi_cursor_legacy_scan_restart"
    assert report["cursor_migration"]["scan_restarted"] is True


def _copy_store_documents(destination, source) -> str:
    session_doc_id = ""
    for doc_id, doc in source._docs.items():  # test-only store inspection
        destination._docs[doc_id] = doc
        if doc.get("doc_type") == SourceDocType.TRANSCRIPT_SESSION:
            session_doc_id = doc_id
    return session_doc_id


def _scan_order(project: str, session_hash: str) -> tuple[str, str]:
    from agent_knowledge.llm_brain_core.pi_compact.couchdb_feed import (
        _scan_position_values,
    )

    return _scan_position_values(project, session_hash)


def _hash_ordered_labels(labels: list[str]) -> list[str]:
    return sorted(labels, key=lambda label: _hash(f"codex:{label}"))


def test_scan_limit_bounds_scanning_and_marks_scan_truncated() -> None:
    store, _ = _store_with_session(label="scan-a")
    for label in ("scan-b", "scan-c"):
        other, _ = _store_with_session(label=label)
        for doc_id, doc in other._docs.items():
            store._docs[doc_id] = doc

    selection = iter_eligible_session_candidates(store, limit=10, scan_limit=2)

    assert selection.scanned_sessions == 2
    assert selection.scan_truncated is True
    assert selection.truncated is True
    # The scan bound caps the admitted selection window, not store transport;
    # processing still covers everything collected inside the bound, in sorted
    # order.
    hashes = sorted(item.session_id_hash for item in selection.candidates)
    assert [item.session_id_hash for item in selection.candidates] == hashes


def test_scan_limit_zero_leaves_scanning_unbounded() -> None:
    store, _ = _store_with_session(label="scan-zero")

    selection = iter_eligible_session_candidates(store, limit=10, scan_limit=0)

    assert selection.scanned_sessions == 1
    assert selection.scan_truncated is False


def test_small_store_below_scan_limit_keeps_existing_selection_behavior() -> None:
    store, first_hash = _store_with_session(label="small-a")
    second, second_hash = _store_with_session(label="small-b")
    _copy_store_documents(store, second)
    out_of_scope, _ = _store_with_session(project="other-project", label="small-out")
    _copy_store_documents(store, out_of_scope)

    selection = iter_eligible_session_candidates(
        store,
        project="neurons",
        limit=10,
        scan_limit=10,
    )

    expected = sorted([first_hash, second_hash])
    assert [item.session_id_hash for item in selection.candidates] == expected
    assert selection.exclusions == ()
    assert selection.scanned_sessions == 2
    assert selection.scan_truncated is False
    assert selection.truncated is False


class _ReversedScanStore:
    """Proxy that serves scan documents in reverse store order."""

    def __init__(self, inner) -> None:
        self._inner = inner

    def iter_by_type(self, doc_type, **kwargs):
        documents = list(self._inner.iter_by_type(doc_type, **kwargs))
        yield from reversed(documents)

    def __getattr__(self, name):
        return getattr(self._inner, name)


def test_selection_order_is_independent_of_store_scan_order() -> None:
    store, _ = _store_with_session(label="order-a")
    for label in ("order-b", "order-c", "order-d"):
        other, _ = _store_with_session(label=label)
        for doc_id, doc in other._docs.items():
            store._docs[doc_id] = doc

    forward = iter_eligible_session_candidates(store, limit=10)
    reversed_store = _ReversedScanStore(store)
    backward = iter_eligible_session_candidates(reversed_store, limit=10)

    forward_order = [item.session_id_hash for item in forward.candidates]
    backward_order = [item.session_id_hash for item in backward.candidates]
    assert len(forward_order) == 4
    assert forward_order == backward_order
    assert forward_order == sorted(forward_order)


def test_cursor_resume_walks_sorted_order_across_pages() -> None:
    store, _ = _store_with_session(label="page-a")
    for label in ("page-b", "page-c"):
        other, _ = _store_with_session(label=label)
        for doc_id, doc in other._docs.items():
            store._docs[doc_id] = doc

    expected = sorted(
        item.session_id_hash
        for item in iter_eligible_session_candidates(store, limit=10).candidates
    )
    seen: list[str] = []
    token = ""
    for _ in range(3):
        page = iter_eligible_session_candidates(store, limit=1, cursor=token)
        assert len(page.candidates) == 1
        seen.append(page.candidates[0].session_id_hash)
        token = page.next_cursor.token()
    final = iter_eligible_session_candidates(store, limit=1, cursor=token)
    assert list(final.candidates) == []
    assert seen == expected


class _OrderedScanStore:
    """Proxy that serves scan documents in an explicit adversarial order."""

    def __init__(self, inner, ordered_doc_ids: list[str]) -> None:
        self._inner = inner
        self._rank = {doc_id: index for index, doc_id in enumerate(ordered_doc_ids)}

    def iter_by_type(self, doc_type, **kwargs):
        documents = list(self._inner.iter_by_type(doc_type, **kwargs))
        documents.sort(
            key=lambda doc: (
                self._rank.get(str(doc.get("_id") or ""), len(self._rank)),
                str(doc.get("_id") or ""),
            )
        )
        yield from documents

    def __getattr__(self, name):
        return getattr(self._inner, name)


def test_scan_cursor_filter_resumes_to_sessions_beyond_initial_scan_window() -> None:
    store = InMemoryCouchDBSourceStore()
    hashes: list[str] = []
    session_doc_ids: dict[str, str] = {}
    for label in ("resume-a", "resume-b", "resume-c", "resume-d"):
        other, session_hash = _store_with_session(label=label)
        hashes.append(session_hash)
        session_doc_ids[session_hash] = _copy_store_documents(store, other)

    expected = sorted(hashes)
    scan_store = _OrderedScanStore(
        store, [session_doc_ids[session_hash] for session_hash in expected]
    )

    first = iter_eligible_session_candidates(scan_store, limit=10, scan_limit=2)
    assert [item.session_id_hash for item in first.candidates] == expected[:2]
    assert first.scanned_sessions == 2
    assert first.scan_truncated is True
    assert first.truncated is True

    second = iter_eligible_session_candidates(
        scan_store,
        limit=10,
        scan_limit=2,
        cursor=first.next_cursor.token(),
    )
    assert [item.session_id_hash for item in second.candidates] == expected[2:]
    assert second.scanned_sessions == 2
    assert second.scan_truncated is False
    assert second.truncated is False


def test_scan_resume_walks_all_in_scope_sessions_once_with_small_scan_cap() -> None:
    store = InMemoryCouchDBSourceStore()
    target_hashes: list[str] = []
    target_doc_ids: dict[str, str] = {}
    for index in range(5):
        other, session_hash = _store_with_session(label=f"multi-target-{index}")
        target_hashes.append(session_hash)
        target_doc_ids[session_hash] = _copy_store_documents(store, other)
    out_of_scope_doc_ids: list[str] = []
    for index in range(3):
        other, _ = _store_with_session(project="other-project", label=f"multi-out-{index}")
        out_of_scope_doc_ids.append(_copy_store_documents(store, other))

    expected = sorted(target_hashes)
    adversarial_order = out_of_scope_doc_ids + [
        target_doc_ids[session_hash] for session_hash in reversed(expected)
    ]
    scan_store = _OrderedScanStore(store, adversarial_order)

    seen: list[str] = []
    scan_transitions: list[bool] = []
    scanned_counts: list[int] = []
    token = ""
    for _ in range(3):
        page = iter_eligible_session_candidates(
            scan_store,
            project="neurons",
            limit=10,
            scan_limit=2,
            cursor=token,
        )
        assert page.scanned_sessions <= 2
        seen.extend(item.session_id_hash for item in page.candidates)
        scan_transitions.append(page.scan_truncated)
        scanned_counts.append(page.scanned_sessions)
        token = page.next_cursor.token()

    assert seen == expected
    assert scan_transitions == [True, True, False]
    assert scanned_counts == [2, 2, 1]

    final = iter_eligible_session_candidates(
        scan_store,
        project="neurons",
        limit=10,
        scan_limit=2,
        cursor=token,
    )
    assert final.candidates == ()
    assert final.scanned_sessions == 0
    assert final.scan_truncated is False


def test_transient_validation_exclusion_is_fail_closed_barrier() -> None:
    project = "same-project"
    excluded_label, valid_label = _hash_ordered_labels(
        ["validation-excluded", "validation-valid"]
    )
    store = InMemoryCouchDBSourceStore()
    excluded_store, _ = _store_with_session(
        project=project,
        label=excluded_label,
        turns=[("assistant", "assistant only")],
    )
    valid_store, _ = _store_with_session(
        project=project,
        label=valid_label,
    )
    _copy_store_documents(store, excluded_store)
    _copy_store_documents(store, valid_store)

    first = iter_eligible_session_candidates(store, limit=10, scan_limit=2)

    assert first.candidates == ()
    assert [item.reason_code for item in first.exclusions] == [EXCLUSION_NO_USER_TURN]
    assert first.scanned_sessions == 2
    assert first.truncated is True
    assert first.next_cursor.token() == ""

    second = iter_eligible_session_candidates(
        store,
        limit=10,
        scan_limit=2,
        cursor=first.next_cursor.token(),
    )
    assert second.candidates == ()
    assert [item.reason_code for item in second.exclusions] == [EXCLUSION_NO_USER_TURN]

def test_terminal_metadata_after_candidate_does_not_extend_truncated_window() -> None:
    project = "same-project"
    terminal_a_label, valid_label, terminal_c_label, beyond_label = _hash_ordered_labels(
        ["mixed-a", "mixed-valid", "mixed-c", "mixed-beyond"]
    )
    store = InMemoryCouchDBSourceStore()
    first_excluded_store, first_excluded_hash = _store_with_session(
        project=project,
        label=terminal_a_label,
        source_status="abandoned",
    )
    valid_store, valid_hash = _store_with_session(
        project=project,
        label=valid_label,
    )
    second_excluded_store, second_excluded_hash = _store_with_session(
        project=project,
        label=terminal_c_label,
        source_status="abandoned",
    )
    beyond_store, beyond_hash = _store_with_session(
        project=project,
        label=beyond_label,
    )
    for source in (first_excluded_store, valid_store, second_excluded_store, beyond_store):
        _copy_store_documents(store, source)

    first = iter_eligible_session_candidates(store, limit=10, scan_limit=1)

    assert [item.session_id_hash for item in first.candidates] == [valid_hash]
    assert first.scan_truncated is True
    assert first.next_cursor.session_id_hash == valid_hash
    reasons = {item.session_id_hash: item.reason_code for item in first.exclusions}
    assert reasons[first_excluded_hash] == EXCLUSION_STATUS
    assert second_excluded_hash not in reasons

    second = iter_eligible_session_candidates(
        store,
        limit=10,
        scan_limit=1,
        cursor=first.next_cursor.token(),
    )
    assert [item.session_id_hash for item in second.candidates] == [beyond_hash]
    assert second.scan_truncated is False

def test_full_scan_window_cursor_stops_at_window_end_when_scan_truncated() -> None:
    store = InMemoryCouchDBSourceStore()
    hashes: list[str] = []
    for label in ("full-window-a", "full-window-b", "full-window-c"):
        other, session_hash = _store_with_session(project="same-valid", label=label)
        hashes.append(session_hash)
        _copy_store_documents(store, other)

    first = iter_eligible_session_candidates(store, limit=10, scan_limit=2)

    expected = sorted(hashes)
    assert [item.session_id_hash for item in first.candidates] == expected[:2]
    assert first.scan_truncated is True
    assert first.next_cursor.session_id_hash == expected[1]

def test_candidate_limit_break_keeps_cursor_at_last_examined_candidate() -> None:
    project = "same-valid"
    first_label, second_label = _hash_ordered_labels(["limit-first", "limit-second"])
    store = InMemoryCouchDBSourceStore()
    first_store, first_hash = _store_with_session(project=project, label=first_label)
    second_store, _ = _store_with_session(project=project, label=second_label)
    _copy_store_documents(store, first_store)
    _copy_store_documents(store, second_store)

    selection = iter_eligible_session_candidates(store, limit=1, scan_limit=2)

    assert [item.session_id_hash for item in selection.candidates] == [first_hash]
    assert selection.next_cursor.session_id_hash == first_hash
    assert selection.next_cursor.project.startswith("sha256:")
    assert len(selection.next_cursor.token()) <= 512

def test_allowlist_transient_validation_exclusion_is_fail_closed_barrier() -> None:
    project = "same-project"
    excluded_label, valid_label = _hash_ordered_labels(["allow-excluded", "allow-valid"])
    store = InMemoryCouchDBSourceStore()
    excluded_store, excluded_hash = _store_with_session(
        project=project,
        label=excluded_label,
        turns=[("assistant", "assistant only")],
    )
    valid_store, valid_hash = _store_with_session(
        project=project,
        label=valid_label,
    )
    _copy_store_documents(store, excluded_store)
    _copy_store_documents(store, valid_store)
    allowlist = [excluded_hash, valid_hash]

    first = iter_eligible_session_candidates(
        store,
        limit=10,
        scan_limit=2,
        allowlist_session_hashes=allowlist,
    )
    assert first.candidates == ()
    assert [item.reason_code for item in first.exclusions] == [EXCLUSION_NO_USER_TURN]
    assert first.next_cursor.token() == ""

    second = iter_eligible_session_candidates(
        store,
        limit=10,
        scan_limit=2,
        cursor=first.next_cursor.token(),
        allowlist_session_hashes=allowlist,
    )
    assert second.candidates == ()
    assert [item.reason_code for item in second.exclusions] == [EXCLUSION_NO_USER_TURN]

def test_exclusion_report_cap_preserves_total_counts_and_cursor_progress() -> None:
    store = InMemoryCouchDBSourceStore()
    hashes: list[str] = []
    for index in range(1001):
        other, session_hash = _store_with_session(
            project=f"aa-{index:04d}",
            label=f"exclusion-cap-{index}",
            source_status="abandoned",
            include_tool_evidence=False,
        )
        hashes.append(session_hash)
        _copy_store_documents(store, other)

    selection = iter_eligible_session_candidates(store, limit=10)

    assert len(selection.exclusions) == 1000
    assert selection.excluded_sessions_total == 1001
    assert dict(selection.exclusion_reason_counts or ()) == {
        EXCLUSION_STATUS: 1001
    }
    assert selection.cursor_advance_count == 1001
    assert selection.next_cursor.session_id_hash in hashes
    assert selection.next_cursor.project.startswith("sha256:")
    assert selection.next_cursor.token()

    from agent_knowledge.llm_brain_core.pi_compact.couchdb_backfill import (
        run_couchdb_pi_backfill,
    )

    report = run_couchdb_pi_backfill(
        source_store=store,
        pg=None,
        store=None,
        client=None,
        limit=10,
        dry_run_select=True,
    )
    assert report["selection"]["excluded_sessions"] == 1001
    assert report["selection"]["exclusion_entries_reported"] == 1000
    assert report["selection"]["exclusions_truncated"] is True
    assert report["selection"]["exclusion_reasons"] == {
        EXCLUSION_STATUS: 1001
    }

    resumed = iter_eligible_session_candidates(
        store,
        limit=10,
        cursor=selection.next_cursor.token(),
    )
    assert resumed.exclusions == ()
    assert resumed.excluded_sessions_total == 0

def test_transient_source_unresolved_blocks_cursor_at_last_terminal_prefix() -> None:
    project = "same-project"
    terminal_label, unresolved_label, valid_label = _hash_ordered_labels(
        ["transient-terminal", "transient-unresolved", "transient-valid"]
    )
    store = InMemoryCouchDBSourceStore()
    terminal_store, terminal_hash = _store_with_session(
        project=project,
        label=terminal_label,
        source_status="abandoned",
    )
    unresolved_store, _ = _store_with_session(
        project=project,
        label=unresolved_label,
    )
    for document in unresolved_store._docs.values():
        if document.get("doc_type") == SourceDocType.CONVERSATION_CHUNK:
            document["content_hash"] = _hash("corrupted-chunk-content")
    valid_store, _ = _store_with_session(
        project=project,
        label=valid_label,
    )
    for source in (terminal_store, unresolved_store, valid_store):
        _copy_store_documents(store, source)

    selection = iter_eligible_session_candidates(store, limit=10, scan_limit=3)

    assert selection.candidates == ()
    assert [item.reason_code for item in selection.exclusions] == [
        EXCLUSION_STATUS,
        EXCLUSION_SOURCE_UNRESOLVED,
    ]
    assert selection.next_cursor.session_id_hash == terminal_hash
    assert selection.truncated is True

def test_invalid_hash_explicit_exclusion_advances_representable_cursor() -> None:
    source_store, _ = _store_with_session(project="aa-invalid", label="invalid-cursor")
    store = InMemoryCouchDBSourceStore()
    session_doc_id = _copy_store_documents(store, source_store)
    invalid_hash = "not-a-valid-session-hash"
    invalid_doc = dict(store._docs[session_doc_id])
    invalid_doc["_id"] = "transcript_session:invalid-cursor-position"
    invalid_doc["session_id_hash"] = invalid_hash
    store._docs = {session_doc_id: invalid_doc}
    normalized_key = _scan_order("aa-invalid", invalid_hash)[1]

    first = iter_eligible_session_candidates(
        store,
        limit=10,
        scan_limit=1,
        excluded_session_hashes=[normalized_key],
    )

    assert first.candidates == ()
    assert [item.reason_code for item in first.exclusions] == [EXCLUSION_EXPLICIT]
    assert (first.next_cursor.project, first.next_cursor.session_id_hash) == _scan_order(
        "aa-invalid", invalid_hash
    )
    token = first.next_cursor.token()
    assert FeedCursor.from_token(token) == first.next_cursor

    second = iter_eligible_session_candidates(store, limit=10, scan_limit=1, cursor=token)
    assert second.candidates == ()
    assert second.exclusions == ()

def test_malformed_cursor_token_is_fixed_length_non_reversible_and_resumes_once() -> None:
    store = InMemoryCouchDBSourceStore()
    raw_project = "project-" + ("x" * 700)
    raw_sessions = [
        "raw-session-alpha-0123456789",
        "raw-session-beta-0123456789",
    ]
    normalized_keys: list[str] = []
    for index, raw_session in enumerate(raw_sessions):
        source, _ = _store_with_session(project=raw_project, label=f"malformed-{index}")
        source_doc = next(
            doc
            for doc in source._docs.values()
            if doc.get("doc_type") == SourceDocType.TRANSCRIPT_SESSION
        )
        invalid_doc = dict(source_doc)
        invalid_doc["_id"] = f"transcript_session:malformed-{index}"
        invalid_doc["session_id_hash"] = raw_session
        store._docs[str(invalid_doc["_id"])] = invalid_doc
        normalized_keys.append(_scan_order(raw_project, raw_session)[1])

    first = iter_eligible_session_candidates(
        store,
        limit=10,
        scan_limit=1,
        excluded_session_hashes=normalized_keys,
    )

    assert first.candidates == ()
    assert [item.reason_code for item in first.exclusions] == [
        EXCLUSION_EXPLICIT,
        EXCLUSION_EXPLICIT,
    ]
    reported_keys = [item.session_id_hash for item in first.exclusions]
    assert reported_keys == sorted(reported_keys)
    token = first.next_cursor.token()
    assert token
    assert len(token) <= 512
    decoded = base64.urlsafe_b64decode(token.encode("ascii")).decode("utf-8")
    payload = json.loads(decoded)
    assert isinstance(payload, list)
    serialized = decoded + token + repr(first.exclusions)
    assert raw_project not in serialized
    for raw_session in raw_sessions:
        assert raw_session not in serialized

    second = iter_eligible_session_candidates(
        store,
        limit=10,
        scan_limit=1,
        cursor=token,
        excluded_session_hashes=normalized_keys,
    )
    assert second.candidates == ()
    assert second.exclusions == ()
    assert second.excluded_sessions_total == 0

def test_malformed_positions_resume_once_in_normalized_scan_order() -> None:
    project = "same-project"
    first_label, second_label = _hash_ordered_labels(["ordered-valid-a", "ordered-valid-b"])
    store = InMemoryCouchDBSourceStore()
    valid_hashes: list[str] = []
    for label in (first_label, second_label):
        source, session_hash = _store_with_session(project=project, label=label)
        valid_hashes.append(session_hash)
        _copy_store_documents(store, source)
    first_key = _scan_order(project, valid_hashes[0])[1]
    second_key = _scan_order(project, valid_hashes[1])[1]

    def find_malformed(prefix: str, low: str, high: str = "") -> str:
        for index in range(1000):
            raw = f"{prefix}-{index}"
            key = _scan_order(project, raw)[1]
            if key < low and (not high or key > high):
                return raw
        raise AssertionError("test fixture could not find a malformed key")

    raw_before = find_malformed("raw-before", first_key)
    raw_between = find_malformed("raw-between", second_key, first_key)

    def add_malformed(raw: str, index: int) -> None:
        source, _ = _store_with_session(project=project, label=f"malformed-base-{index}")
        source_doc = next(
            doc
            for doc in source._docs.values()
            if doc.get("doc_type") == SourceDocType.TRANSCRIPT_SESSION
        )
        invalid_doc = dict(source_doc)
        invalid_doc["_id"] = f"transcript_session:ordered-malformed-{index}"
        invalid_doc["session_id_hash"] = raw
        store._docs[str(invalid_doc["_id"])] = invalid_doc

    add_malformed(raw_before, 0)
    add_malformed(raw_between, 1)
    explicit_keys = [
        _scan_order(project, raw_before)[1],
        _scan_order(project, raw_between)[1],
    ]

    first = iter_eligible_session_candidates(
        store,
        limit=10,
        scan_limit=1,
        excluded_session_hashes=explicit_keys,
    )
    assert [item.session_id_hash for item in first.candidates] == [valid_hashes[0]]
    assert [item.reason_code for item in first.exclusions] == [EXCLUSION_EXPLICIT]
    assert first.excluded_sessions_total == 1

    second = iter_eligible_session_candidates(
        store,
        limit=10,
        scan_limit=1,
        cursor=first.next_cursor.token(),
        excluded_session_hashes=explicit_keys,
    )
    assert [item.session_id_hash for item in second.candidates] == [valid_hashes[1]]
    assert [item.reason_code for item in second.exclusions] == [EXCLUSION_EXPLICIT]
    assert second.excluded_sessions_total == 1
    assert second.exclusions[0].session_id_hash != first.exclusions[0].session_id_hash

    final = iter_eligible_session_candidates(
        store,
        limit=10,
        scan_limit=1,
        cursor=second.next_cursor.token(),
        excluded_session_hashes=explicit_keys,
    )
    assert final.candidates == ()
    assert final.exclusions == ()
    assert final.excluded_sessions_total == 0

def test_role_structure_missing_is_repairable_and_rescanned_in_place() -> None:
    store = _store_with_raw_body("user text without canonical role structure", label="repairable")
    session_hash = _hash("codex:repairable")

    first = iter_eligible_session_candidates(store, limit=10)

    assert first.candidates == ()
    assert [item.reason_code for item in first.exclusions] == [
        EXCLUSION_ROLE_STRUCTURE_MISSING
    ]
    assert first.next_cursor.token() == ""

    chunk_doc = next(
        doc
        for doc in store._docs.values()
        if doc.get("doc_type") == SourceDocType.CONVERSATION_CHUNK
    )
    repaired_body = _chunk_body(session_hash, 1, [("user", "hello"), ("assistant", "hi")])
    chunk_doc["body"] = repaired_body
    chunk_doc["content_hash"] = sha256_hash(repaired_body)
    chunk_doc["turn_end_index"] = 2

    second = iter_eligible_session_candidates(
        store,
        limit=10,
        cursor=first.next_cursor.token(),
    )

    assert second.exclusions == ()
    assert [item.session_id_hash for item in second.candidates] == [session_hash]


def test_hash_invalid_session_consumes_scan_budget_and_is_scan_barrier() -> None:
    store, valid_hash = _store_with_session(label="hash-valid")
    valid_session_doc = next(
        doc
        for doc in store._docs.values()
        if doc.get("doc_type") == SourceDocType.TRANSCRIPT_SESSION
    )
    valid_doc_id = str(valid_session_doc["_id"])
    invalid_doc = dict(valid_session_doc)
    invalid_doc["_id"] = "transcript_session:invalid-hash-test"
    invalid_doc["session_id_hash"] = "not-a-valid-session-hash"
    store._docs = {str(invalid_doc["_id"]): invalid_doc}

    selection = iter_eligible_session_candidates(store, limit=10, scan_limit=1)

    assert selection.candidates == ()
    assert selection.scanned_sessions == 1
    assert selection.scan_truncated is False
    assert selection.truncated is True
    assert selection.scan_barrier is True
    assert selection.scan_barrier_reason_code == EXCLUSION_HASH_INVALID
    assert selection.next_cursor.token() == ""
    reasons = {item.session_id_hash: item.reason_code for item in selection.exclusions}
    assert reasons[_scan_order("neurons", "not-a-valid-session-hash")[1]] == EXCLUSION_HASH_INVALID

def test_terminal_source_status_does_not_consume_scan_budget() -> None:
    store, valid_hash = _store_with_session(label="status-valid")
    terminal, terminal_hash = _store_with_session(
        label="status-terminal", source_status="abandoned"
    )
    terminal_doc_id = _copy_store_documents(store, terminal)
    valid_doc_id = next(
        doc_id
        for doc_id, doc in store._docs.items()
        if doc.get("doc_type") == SourceDocType.TRANSCRIPT_SESSION
        and doc.get("session_id_hash") == valid_hash
    )
    scan_store = _OrderedScanStore(store, [terminal_doc_id, valid_doc_id])

    selection = iter_eligible_session_candidates(scan_store, limit=10, scan_limit=1)

    assert [item.session_id_hash for item in selection.candidates] == [valid_hash]
    assert selection.scanned_sessions == 1
    assert selection.scan_truncated is False
    reasons = {item.session_id_hash: item.reason_code for item in selection.exclusions}
    assert reasons[terminal_hash] == EXCLUSION_STATUS


def test_allowlist_cursor_resume_uses_normalized_project_key_order() -> None:
    first_project, second_project = sorted(
        ("aa-project", "zz-project"),
        key=lambda project: _scan_order(project, "")[0],
    )
    cursor_store, cursor_hash = _store_with_session(
        project=first_project, label="allow-cursor"
    )
    target_store, target_hash = _store_with_session(
        project=second_project, label="allow-target-3"
    )
    store = InMemoryCouchDBSourceStore()
    _copy_store_documents(store, cursor_store)
    _copy_store_documents(store, target_store)
    allowlist = [cursor_hash, target_hash]

    first = iter_eligible_session_candidates(
        store,
        limit=1,
        allowlist_session_hashes=allowlist,
    )
    assert [item.session_id_hash for item in first.candidates] == [cursor_hash]

    second = iter_eligible_session_candidates(
        store,
        limit=1,
        cursor=first.next_cursor.token(),
        allowlist_session_hashes=allowlist,
    )
    assert [item.session_id_hash for item in second.candidates] == [target_hash]

# --- Pi scan index path (PI_SCAN_INDEX_ENABLED) -----------------------------

from agent_knowledge.couchdb_source.document_model import (
    cursor_key_digest as _dm_cursor_key_digest,
    pi_scan_position_keys,
    session_doc_id,
)
from agent_knowledge.llm_brain_core.pi_compact.couchdb_feed import (
    CouchFeedError,
    _normalized_project_key,
    _pi_scan_index_selectors,
    _scan_position_values,
)


class _IndexedScanStore:
    """InMemory-backed proxy honoring Mango selector/sort/use_index + _explain."""

    def __init__(self, inner, *, plan: str = "ok", reverse: bool = False) -> None:
        self._inner = inner
        self.plan = plan
        self.reverse = reverse
        self.iter_calls: list[dict] = []
        self.explain_calls: list[dict] = []
        self.yielded = 0
        self.legacy_calls = 0

    def iter_by_type(self, doc_type, **kwargs):
        self.iter_calls.append({"doc_type": doc_type, **kwargs})
        if not kwargs.get("use_index"):
            self.legacy_calls += 1
        documents = list(self._inner.iter_by_type(doc_type, **kwargs))
        if self.reverse:
            documents.reverse()
        for doc in documents:
            self.yielded += 1
            yield doc

    def explain_find(self, **kwargs):
        self.explain_calls.append(kwargs)
        if self.plan == "raise":
            raise RuntimeError("index unavailable")
        index = {
            "type": "json",
            "name": "pi_scan_session",
            "ddoc": "_design/pi_scan",
            "def": {
                "fields": [
                    {"doc_type": "asc"},
                    {"pi_scan_project_key": "asc"},
                    {"pi_scan_session_key": "asc"},
                ]
            },
        }
        if self.plan == "wrong":
            index = {**index, "name": "by_type"}
        elif self.plan == "partial":
            index = {
                **index,
                "def": {
                    **index["def"],
                    "partial_filter_selector": {"doc_type": "transcript_session"},
                },
            }
        return {"index": index}

    def __getattr__(self, name):
        return getattr(self._inner, name)


def _indexed_fixture(specs: list[dict]) -> tuple[InMemoryCouchDBSourceStore, dict[str, str]]:
    store = InMemoryCouchDBSourceStore()
    hashes: dict[str, str] = {}
    for spec in specs:
        other, session_hash = _store_with_session(**spec)
        _copy_store_documents(store, other)
        hashes[spec["label"]] = session_hash
    return store, hashes


def _label_with_key(
    project: str,
    predicate,
    prefix: str,
) -> tuple[str, str]:
    for index in range(10000):
        label = f"{prefix}-{index}"
        session_hash = _hash(f"codex:{label}")
        if predicate(_scan_order(project, session_hash)):
            return label, session_hash
    raise AssertionError("no label satisfies the scan-key predicate")


def _session_only_document(
    *, project: str, label: str, session_hash: str
) -> dict:
    return build_transcript_session_document(
        session=TranscriptSession(
            session_id_hash=session_hash,
            provider="codex",
            project=project,
            started_at="2026-01-01T00:00:00Z",
            ended_at="2026-01-01T00:10:00Z",
            source_locator_hash=_hash(f"/private/{label}.jsonl"),
            observed_at_start="2026-01-01T00:00:00Z",
            observed_at_end="2026-01-01T00:10:00Z",
        )
    )


def test_pi_scan_digest_has_single_implementation_and_token_format_unchanged() -> None:
    from agent_knowledge.llm_brain_core.pi_compact.couchdb_feed import _cursor_key_digest

    assert _cursor_key_digest is _dm_cursor_key_digest
    valid_hash = _hash("digest-fixture")
    for project, session_hash in [
        ("neurons", valid_hash),
        ("other-project", "not-a-hash"),
        ("", ""),
    ]:
        assert pi_scan_position_keys(project, session_hash) == _scan_position_values(
            project, session_hash
        )
    cursor = FeedCursor.from_scan_position("neurons", valid_hash)
    decoded = json.loads(base64.urlsafe_b64decode(cursor.token()).decode("utf-8"))
    assert decoded == [
        "pi-couchdb-feed-cursor.v2",
        _dm_cursor_key_digest("project", "neurons"),
        valid_hash,
    ]
    assert FeedCursor.from_token(cursor.token()) == cursor


def test_build_transcript_session_document_adds_pi_scan_keys_keeping_source_hash() -> None:
    source_hash = _hash("origin-source")
    session_hash = _hash("codex:builder-check")
    session = TranscriptSession(
        session_id_hash=session_hash,
        provider="codex",
        project="neurons",
        started_at="2026-01-01T00:00:00Z",
        source_hash=source_hash,
        source_locator_hash=_hash("/private/builder.jsonl"),
    )

    document = build_transcript_session_document(session=session)

    assert document["source_hash"] == source_hash
    assert document["_id"] == session_doc_id(session_hash)
    assert (
        document["pi_scan_project_key"],
        document["pi_scan_session_key"],
    ) == pi_scan_position_keys(document["project"], session_hash)
    assert (
        document["pi_scan_project_key"],
        document["pi_scan_session_key"],
    ) == _scan_position_values(document["project"], session_hash)


def test_pi_scan_index_selectors_split_cursor_range_and_scope() -> None:
    base = {"doc_type": {"$eq": "transcript_session"}}
    assert _pi_scan_index_selectors(
        cursor_project="", cursor_session="", scope_project=""
    ) == [{**base, "pi_scan_project_key": {"$gt": ""}}]

    cursor_project = _normalized_project_key("neurons")
    cursor_session = _hash("cursor-session")
    assert _pi_scan_index_selectors(
        cursor_project=cursor_project,
        cursor_session=cursor_session,
        scope_project="",
    ) == [
        {
            **base,
            "pi_scan_project_key": {"$eq": cursor_project},
            "pi_scan_session_key": {"$gt": cursor_session},
        },
        {**base, "pi_scan_project_key": {"$gt": cursor_project}},
    ]
    assert _pi_scan_index_selectors(
        cursor_project=cursor_project,
        cursor_session=cursor_session,
        scope_project="neurons",
    ) == [
        {
            **base,
            "pi_scan_project_key": {"$eq": cursor_project},
            "pi_scan_session_key": {"$gt": cursor_session},
        }
    ]
    small_project, large_project = sorted(
        ("neurons", "other-project"), key=_normalized_project_key
    )
    assert (
        _pi_scan_index_selectors(
            cursor_project=_normalized_project_key(large_project),
            cursor_session=cursor_session,
            scope_project=small_project,
        )
        == []
    )
    assert _pi_scan_index_selectors(
        cursor_project="", cursor_session="", scope_project="neurons"
    ) == [{**base, "pi_scan_project_key": {"$eq": cursor_project}}]


def test_pi_scan_index_selection_matches_legacy_selection() -> None:
    store, hashes = _indexed_fixture(
        [
            {"project": "neurons", "label": "idx-a"},
            {"project": "other-project", "label": "idx-b"},
            {"project": "neurons", "label": "idx-c"},
            {
                "project": "neurons",
                "label": "idx-t",
                "source_status": "abandoned",
            },
        ]
    )
    indexed_store = _IndexedScanStore(store)

    legacy = iter_eligible_session_candidates(store, limit=10)
    indexed = iter_eligible_session_candidates(
        indexed_store, limit=10, pi_scan_index=True
    )

    assert [item.session_id_hash for item in indexed.candidates] == [
        item.session_id_hash for item in legacy.candidates
    ]
    assert {item.session_id_hash for item in indexed.candidates} == {
        hashes["idx-a"],
        hashes["idx-b"],
        hashes["idx-c"],
    }
    assert indexed.next_cursor.token() == legacy.next_cursor.token()
    assert indexed.exclusions == legacy.exclusions
    assert indexed.scanned_sessions == legacy.scanned_sessions == 3
    assert indexed.truncated == legacy.truncated is False
    assert indexed.scan_truncated is False
    assert indexed_store.legacy_calls == 0
    assert len(indexed_store.explain_calls) == 1
    explain_kwargs = indexed_store.explain_calls[0]
    assert explain_kwargs["index_name"] == "pi_scan_session"
    assert explain_kwargs["index_design_document"] == "_design/pi_scan"
    assert explain_kwargs["allow_fallback"] is False
    call = indexed_store.iter_calls[0]
    assert call["use_index"] == ["_design/pi_scan", "pi_scan_session"]
    assert call["allow_fallback"] is False
    assert call["sort"] == [
        {"pi_scan_project_key": "asc"},
        {"pi_scan_session_key": "asc"},
    ]
    assert "pi_scan_project_key" in call["fields"]


def test_pi_scan_index_resumes_from_cursor_without_replaying_consumed_prefix() -> None:
    store, hashes = _indexed_fixture(
        [
            {"project": "neurons", "label": f"walk-{index}"}
            for index in range(3)
        ]
    )
    expected = sorted(hashes.values())
    seen: list[str] = []
    token = ""
    for page_index in range(3):
        indexed_store = _IndexedScanStore(store)
        page = iter_eligible_session_candidates(
            indexed_store, limit=1, cursor=token, pi_scan_index=True
        )
        assert len(page.candidates) == 1
        assert indexed_store.yielded == 1
        assert indexed_store.legacy_calls == 0
        # Each page stops inside its first query: page 0 seeks the range,
        # resumed pages seek the cursor bucket and never reach the range query.
        assert len(indexed_store.iter_calls) == 1
        seen.append(page.candidates[0].session_id_hash)
        token = page.next_cursor.token()
    assert seen == expected

    final_store = _IndexedScanStore(store)
    final = iter_eligible_session_candidates(
        final_store, cursor=token, pi_scan_index=True
    )
    assert final.candidates == ()


def test_pi_scan_index_scan_cap_truncates_and_resumes_like_legacy() -> None:
    store, hashes = _indexed_fixture(
        [
            {"project": "neurons", "label": f"cap-{index}"}
            for index in range(4)
        ]
    )
    expected = sorted(hashes.values())

    legacy_first = iter_eligible_session_candidates(store, limit=10, scan_limit=2)
    indexed_store = _IndexedScanStore(store)
    indexed_first = iter_eligible_session_candidates(
        indexed_store, limit=10, scan_limit=2, pi_scan_index=True
    )

    assert [c.session_id_hash for c in indexed_first.candidates] == expected[:2]
    assert indexed_first.next_cursor.token() == legacy_first.next_cursor.token()
    assert indexed_first.scanned_sessions == legacy_first.scanned_sessions == 2
    assert indexed_first.scan_truncated is True
    assert indexed_first.truncated is True

    indexed_second = iter_eligible_session_candidates(
        _IndexedScanStore(store),
        limit=10,
        scan_limit=2,
        cursor=indexed_first.next_cursor.token(),
        pi_scan_index=True,
    )
    assert [c.session_id_hash for c in indexed_second.candidates] == expected[2:]
    assert indexed_second.scan_truncated is False


def test_pi_scan_index_barrier_never_consumes_past_first_defect() -> None:
    store, hashes = _indexed_fixture(
        [
            {"project": "neurons", "label": "barrier-a"},
            {"project": "neurons", "label": "barrier-b"},
        ]
    )
    valid_hashes = sorted(hashes.values())
    first_key = _scan_order("neurons", valid_hashes[0])
    second_key = _scan_order("neurons", valid_hashes[1])
    barrier_label, barrier_hash = _label_with_key(
        "neurons", lambda key: first_key < key < second_key, "barrier-defect"
    )
    store.put(
        _session_only_document(
            project="neurons", label=barrier_label, session_hash=barrier_hash
        )
    )

    legacy = iter_eligible_session_candidates(store, limit=10)
    indexed_store = _IndexedScanStore(store)
    indexed = iter_eligible_session_candidates(
        indexed_store, limit=10, pi_scan_index=True
    )

    assert [c.session_id_hash for c in indexed.candidates] == [valid_hashes[0]]
    assert indexed.next_cursor.token() == legacy.next_cursor.token()
    assert indexed.exclusions == legacy.exclusions
    assert indexed.scan_barrier is True
    assert indexed.truncated is True
    # Streamed, not collected + rescanned: the valid document behind the
    # barrier is never pulled from the store.
    assert indexed.scanned_sessions == 2
    assert indexed_store.yielded == 2
    assert len(indexed_store.iter_calls) == 1
    assert indexed_store.legacy_calls == 0


@pytest.mark.parametrize("plan", ["raise", "wrong", "partial", "missing"])
def test_pi_scan_index_fail_closed_without_index_preflight(plan: str) -> None:
    store, _hashes = _indexed_fixture([{"project": "neurons", "label": "fc-a"}])
    indexed_store = _IndexedScanStore(store, plan=plan)
    if plan == "missing":
        indexed_store.explain_find = None  # type: ignore[method-assign]

    with pytest.raises(CouchFeedError) as excinfo:
        iter_eligible_session_candidates(
            indexed_store, limit=10, pi_scan_index=True
        )

    assert excinfo.value.reason_code == "pi_scan_index_unavailable"
    # Fail-closed: no indexed query issued and no silent legacy fallback.
    assert indexed_store.iter_calls == []
    assert indexed_store.legacy_calls == 0


def test_pi_scan_index_flag_sources_env_and_parameter_override(monkeypatch) -> None:
    store, _hashes = _indexed_fixture([{"project": "neurons", "label": "env-a"}])

    monkeypatch.setenv("PI_SCAN_INDEX_ENABLED", "1")
    env_store = _IndexedScanStore(store)
    iter_eligible_session_candidates(env_store, limit=10)
    assert env_store.legacy_calls == 0
    assert len(env_store.explain_calls) == 1

    forced_store = _IndexedScanStore(store)
    iter_eligible_session_candidates(forced_store, limit=10, pi_scan_index=True)
    assert forced_store.legacy_calls == 0

    legacy_store = _IndexedScanStore(store)
    iter_eligible_session_candidates(legacy_store, limit=10, pi_scan_index=False)
    assert legacy_store.explain_calls == []
    assert legacy_store.legacy_calls >= 1

    monkeypatch.setenv("PI_SCAN_INDEX_ENABLED", "0")
    off_store = _IndexedScanStore(store)
    iter_eligible_session_candidates(off_store, limit=10)
    assert off_store.explain_calls == []
    assert off_store.legacy_calls >= 1


def test_pi_scan_index_allowlist_keeps_exact_path() -> None:
    store, hashes = _indexed_fixture(
        [
            {"project": "neurons", "label": "allow-a"},
            {"project": "neurons", "label": "allow-b"},
        ]
    )
    indexed_store = _IndexedScanStore(store)

    selection = iter_eligible_session_candidates(
        indexed_store,
        limit=10,
        allowlist_session_hashes=[hashes["allow-b"]],
        pi_scan_index=True,
    )

    assert [c.session_id_hash for c in selection.candidates] == [hashes["allow-b"]]
    assert indexed_store.explain_calls == []
    assert indexed_store.iter_calls == []


def test_pi_scan_index_skips_documents_missing_backfilled_keys() -> None:
    store, hashes = _indexed_fixture([{"project": "neurons", "label": "backfill-a"}])
    normal_key = _scan_order("neurons", hashes["backfill-a"])
    late_label, late_hash = _label_with_key(
        "neurons", lambda key: key > normal_key, "backfill-late"
    )
    other, _late = _store_with_session(project="neurons", label=late_label)
    _copy_store_documents(store, other)
    session_doc_id_value = session_doc_id(late_hash)
    stripped = {
        key: value
        for key, value in store._docs[session_doc_id_value].items()
        if not key.startswith("pi_scan_")
    }
    store._docs[session_doc_id_value] = stripped

    legacy = iter_eligible_session_candidates(store, limit=10)
    indexed = iter_eligible_session_candidates(
        _IndexedScanStore(store), limit=10, pi_scan_index=True
    )

    assert {c.session_id_hash for c in legacy.candidates} == {
        hashes["backfill-a"],
        late_hash,
    }
    assert [c.session_id_hash for c in indexed.candidates] == [hashes["backfill-a"]]


def test_pi_scan_index_scoped_project_seeks_single_bucket() -> None:
    store, hashes = _indexed_fixture(
        [
            {"project": "neurons", "label": "scope-a"},
            {"project": "other-project", "label": "scope-b"},
        ]
    )
    indexed_store = _IndexedScanStore(store)

    indexed = iter_eligible_session_candidates(
        indexed_store, project="neurons", limit=10, pi_scan_index=True
    )

    assert [c.session_id_hash for c in indexed.candidates] == [hashes["scope-a"]]
    assert len(indexed_store.iter_calls) == 1
    selector = indexed_store.iter_calls[0]["selector"]
    assert selector["pi_scan_project_key"] == {
        "$eq": _normalized_project_key("neurons")
    }
    assert "pi_scan_session_key" not in selector

    small_project, large_project = sorted(
        ("neurons", "other-project"), key=_normalized_project_key
    )
    behind_cursor = FeedCursor.from_wire_keys(
        _normalized_project_key(large_project), _hash("behind-cursor")
    ).token()
    behind_store = _IndexedScanStore(store)
    behind = iter_eligible_session_candidates(
        behind_store,
        project=small_project,
        cursor=behind_cursor,
        limit=10,
        pi_scan_index=True,
    )
    assert behind.candidates == ()
    assert behind.scanned_sessions == 0
    assert behind.next_cursor.token() == behind_cursor
    assert behind_store.iter_calls == []


def test_pi_scan_index_order_violation_fails_closed() -> None:
    store, _hashes = _indexed_fixture(
        [
            {"project": "neurons", "label": f"order-{index}"}
            for index in range(3)
        ]
    )
    indexed_store = _IndexedScanStore(store, reverse=True)

    with pytest.raises(CouchFeedError) as excinfo:
        iter_eligible_session_candidates(
            indexed_store, limit=10, pi_scan_index=True
        )

    assert excinfo.value.reason_code == "pi_scan_index_order_violation"


def test_pi_scan_index_scan_cap_exact_stream_end_is_not_truncated() -> None:
    store, hashes = _indexed_fixture(
        [
            {"project": "neurons", "label": "cap-end-a"},
            {"project": "neurons", "label": "cap-end-b"},
        ]
    )
    last_key = max(_scan_order("neurons", h) for h in hashes.values())
    terminal_label, _terminal_hash = _label_with_key(
        "neurons", lambda key: key > last_key, "cap-end-t"
    )
    terminal_store, _t = _store_with_session(
        project="neurons", label=terminal_label, source_status="abandoned"
    )
    _copy_store_documents(store, terminal_store)
    indexed_store = _IndexedScanStore(store)

    selection = iter_eligible_session_candidates(
        indexed_store, limit=10, scan_limit=2, pi_scan_index=True
    )

    assert len(selection.candidates) == 2
    assert selection.scan_truncated is False
    assert selection.truncated is False
    # Peek confirmed end-of-stream after inspecting only the terminal.
    assert indexed_store.yielded == 3


def test_pi_scan_index_scan_cap_peek_bounded_past_terminal_flood() -> None:
    store, hashes = _indexed_fixture(
        [
            {"project": "neurons", "label": "flood-a"},
            {"project": "neurons", "label": "flood-b"},
        ]
    )
    valid_hashes = sorted(hashes.values())
    capped_key = _scan_order("neurons", valid_hashes[1])
    pool: list[tuple[tuple[str, str], str]] = []
    for index in range(500):
        label = f"flood-t-{index}"
        key = _scan_order("neurons", _hash(f"codex:{label}"))
        if key > capped_key:
            pool.append((key, label))
    pool.sort()
    assert len(pool) >= 11
    terminal_labels = [label for _key, label in pool[:10]]
    final_label = pool[10][1]
    final_hash = _hash(f"codex:{final_label}")
    for label in terminal_labels:
        other, _h = _store_with_session(
            project="neurons", label=label, source_status="abandoned"
        )
        _copy_store_documents(store, other)
    final_store, _fh = _store_with_session(project="neurons", label=final_label)
    _copy_store_documents(store, final_store)

    indexed_store = _IndexedScanStore(store)
    first = iter_eligible_session_candidates(
        indexed_store, limit=10, scan_limit=2, pi_scan_index=True
    )

    assert [c.session_id_hash for c in first.candidates] == valid_hashes
    # Bounded lookahead is inconclusive past the terminal flood: truncated,
    # never a false "coverage complete".
    assert first.scan_truncated is True
    assert first.truncated is True
    # 2 consumed + scan_cap+1=3 peeked raw documents; the remaining 7
    # terminals behind the bound were never pulled (no O(store) rescan).
    assert indexed_store.yielded == 5

    resumed = iter_eligible_session_candidates(
        _IndexedScanStore(store),
        limit=10,
        cursor=first.next_cursor.token(),
        pi_scan_index=True,
    )
    assert [c.session_id_hash for c in resumed.candidates] == [final_hash]
    assert dict(resumed.exclusion_reason_counts)[EXCLUSION_STATUS] == 10


def test_mixed_v1_and_v2_chunks_reproduce_snapshot_ordinal_regression_with_safe_details() -> None:
    from agent_knowledge.llm_brain_core.pi_compact.couchdb_feed import CouchSessionCandidate
    from agent_knowledge.public_safe_util import extract_safe_error_diagnostics

    def _mixed_store(v1_turns: list[tuple[str, str]]) -> tuple[InMemoryCouchDBSourceStore, str]:
        store = InMemoryCouchDBSourceStore()
        session_hash = _hash("codex:mixed-v1-v2")
        store.put(
            build_transcript_session_document(
                session=TranscriptSession(
                    session_id_hash=session_hash,
                    provider="codex",
                    project="neurons",
                    started_at="2026-01-01T00:00:00Z",
                    ended_at="2026-01-01T00:10:00Z",
                    source_locator_hash=_hash("/private/mixed-v1-v2.jsonl"),
                )
            )
        )
        store.put(
            build_conversation_chunk_document(
                chunk=TranscriptChunk.from_text(
                    chunk_id="chunk_1_v1",
                    session_id_hash=session_hash,
                    provider="codex",
                    project="neurons",
                    turn_start_index=1,
                    turn_end_index=len(v1_turns),
                    text=_chunk_body(session_hash, 1, v1_turns),
                )
            )
        )
        v2_body = (
            "---\n"
            "schema_version: agent_knowledge_document.v2\n"
            "result_type: conversation_chunk\n"
            f"turn_start_index: {len(v1_turns) + 1}\n"
            f"turn_end_index: {len(v1_turns) + 2}\n"
            "part_index: 1\n"
            "part_count: 1\n"
            "---\n"
            "# Conversation Chunk\n"
            "## Transcript\n"
            '{"type":"response_item","timestamp":"2026-01-01T00:01:00Z","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"SECRET_V2_BODY"}]}}\n'
            '{"type":"response_item","timestamp":"2026-01-01T00:01:01Z","payload":{"type":"message","role":"assistant","content":[{"type":"output_text","text":"v2 reply"}]}}\n'
        )
        store.put(
            build_conversation_chunk_document(
                chunk=TranscriptChunk.from_text(
                    chunk_id="chunk_2_v2",
                    session_id_hash=session_hash,
                    provider="codex",
                    project="neurons",
                    turn_start_index=len(v1_turns) + 1,
                    turn_end_index=len(v1_turns) + 2,
                    text=v2_body,
                )
            )
        )
        return store, session_hash

    regressed_store, regressed_hash = _mixed_store(
        [("user", "SECRET_V1_BODY"), ("assistant", "v1 reply")]
    )
    selection = iter_eligible_session_candidates(
        regressed_store, allowlist_session_hashes=[regressed_hash], limit=10
    )
    assert len(selection.candidates) == 1
    candidate = selection.candidates[0]
    assert [turn.ordinal for turn in candidate.turns] == [1, 2, 1, 2]

    with pytest.raises(CouchFeedError) as excinfo:
        build_source_snapshot(candidate)
    err = excinfo.value
    assert err.reason_code == "role_structure_missing"
    assert err.detail_kind == "feed_snapshot_ordinal_regressed"
    assert err.expected_count == 4
    assert err.actual_count == 2
    diag = extract_safe_error_diagnostics(err)
    assert diag == {
        "error_class": "CouchFeedError",
        "reason_code": "role_structure_missing",
        "detail_kind": "feed_snapshot_ordinal_regressed",
        "expected_count": 4,
        "actual_count": 2,
    }
    serialized = json.dumps(diag, sort_keys=True)
    assert "SECRET_V1_BODY" not in serialized
    assert "SECRET_V2_BODY" not in serialized
    assert regressed_hash not in serialized

    dup_store, dup_hash = _mixed_store([("user", "SECRET_V1_SINGLE")])
    dup_candidate = iter_eligible_session_candidates(
        dup_store, allowlist_session_hashes=[dup_hash], limit=10
    ).candidates[0]
    assert [turn.ordinal for turn in dup_candidate.turns] == [1, 1, 2]
    with pytest.raises(CouchFeedError) as dup_exc:
        build_source_snapshot(dup_candidate)
    assert dup_exc.value.reason_code == "role_structure_missing"
    assert dup_exc.value.detail_kind == "feed_snapshot_ordinal_duplicate"
    assert dup_exc.value.expected_count == 3
    assert dup_exc.value.actual_count == 1

    empty_candidate = CouchSessionCandidate(
        project="neurons",
        provider="codex",
        session_id_hash=regressed_hash,
        source_hash=_hash("src"),
        source_locator_hash=_hash("loc"),
        session_doc_id="doc-1",
        observed_at_start="",
        observed_at_end="",
        turns=(),
    )
    with pytest.raises(CouchFeedError) as empty_exc:
        build_source_snapshot(empty_candidate)
    assert empty_exc.value.reason_code == "conversation_chunks_missing"
    assert empty_exc.value.detail_kind == "feed_snapshot_turns_empty"
    assert empty_exc.value.expected_count == 1
    assert empty_exc.value.actual_count == 0


def test_pi_scan_index_http_and_transport_errors_classify_detail_kind_without_leaks() -> None:
    from urllib.error import URLError

    from agent_knowledge.couchdb_source.couchdb_http_store import (
        CouchDBHttpSourceStore,
        CouchDBResponseTooLarge,
    )
    from agent_knowledge.public_safe_util import extract_safe_error_diagnostics
    from agent_knowledge.transport_contract import ProxyResponse

    def _http_store(responder) -> CouchDBHttpSourceStore:
        return CouchDBHttpSourceStore(
            base_url="http://127.0.0.1:5984",
            db="transcript_source",
            transport=responder,
            readonly_request_max_retries=0,
        )

    http_cases = (
        (
            lambda *_a, **_k: ProxyResponse(
                status_code=400,
                body=b'{"error":"bad_request","reason":"SECRET_SELECTOR"}',
            ),
            "feed_http_4xx",
            400,
            "CouchFeedError:http_400:pi_scan_index_unavailable",
        ),
        (
            lambda *_a, **_k: ProxyResponse(
                status_code=503,
                body=b'{"error":"service_unavailable","reason":"SECRET_NODE"}',
            ),
            "feed_http_5xx",
            503,
            "CouchFeedError:http_503:pi_scan_index_unavailable",
        ),
        (
            lambda *_a, **_k: ProxyResponse(status_code=302, body=b"{}"),
            "feed_http_status_unexpected",
            302,
            "CouchFeedError:http_302:pi_scan_index_unavailable",
        ),
    )
    for responder, expected_detail, expected_status, expected_reason in http_cases:
        store = _http_store(responder)
        with pytest.raises(CouchFeedError) as excinfo:
            iter_eligible_session_candidates(store, limit=5, pi_scan_index=True)
        err = excinfo.value
        assert err.reason_code == "pi_scan_index_unavailable"
        assert err.detail_kind == expected_detail
        assert err.expected_count == 1
        assert err.actual_count == 0
        diag = extract_safe_error_diagnostics(err)
        assert diag["reason_code"] == expected_reason
        assert diag["http_status"] == expected_status
        assert diag["detail_kind"] == expected_detail
        assert "SECRET_" not in repr(diag)

    def _raise_timeout(*_a, **_k):
        raise TimeoutError("SECRET_HOST_TIMEOUT")

    def _raise_url_timeout(*_a, **_k):
        raise URLError(TimeoutError("SECRET_URL_TIMEOUT"))

    def _raise_url_conn(*_a, **_k):
        raise URLError("SECRET_CONN_REFUSED")

    exception_cases = (
        (_raise_timeout, "feed_timeout"),
        (_raise_url_timeout, "feed_timeout"),
        (lambda *_a, **_k: ProxyResponse(status_code=200, body=b"{not-json SECRET_RAW"), "feed_parse_error"),
        (_raise_url_conn, "feed_transport_error"),
    )
    for responder, expected_detail in exception_cases:
        store = _http_store(responder)
        with pytest.raises(CouchFeedError) as excinfo:
            iter_eligible_session_candidates(store, limit=5, pi_scan_index=True)
        err = excinfo.value
        assert err.reason_code == "pi_scan_index_unavailable"
        assert err.detail_kind == expected_detail
        assert err.expected_count == 1
        assert err.actual_count == 0
        diag = extract_safe_error_diagnostics(err)
        assert diag["reason_code"] == "pi_scan_index_unavailable"
        assert diag["detail_kind"] == expected_detail
        assert "SECRET_" not in repr(diag)

    base_store, hashes = _indexed_fixture([{"project": "neurons", "label": "err-a"}])

    class _CustomExplainStore(_IndexedScanStore):
        def __init__(self, inner, explain_fn) -> None:
            super().__init__(inner)
            self._explain_fn = explain_fn

        def explain_find(self, **kwargs):
            return self._explain_fn(kwargs)

    for fn, expected_detail, expected_cnt, actual_cnt in (
        (
            lambda _kw: (_ for _ in ()).throw(CouchDBResponseTooLarge("SECRET_TOO_LARGE")),
            "feed_response_too_large",
            1,
            0,
        ),
        (
            lambda _kw: (_ for _ in ()).throw(TypeError("SECRET_BAD_SELECTOR")),
            "feed_selector_invalid",
            1,
            0,
        ),
        (
            lambda _kw: (_ for _ in ()).throw(RuntimeError("SECRET_UNKNOWN")),
            "feed_store_error",
            1,
            0,
        ),
        (
            lambda _kw: {"index": "not-a-mapping"},
            "feed_explain_doc_shape",
            1,
            0,
        ),
        (
            lambda _kw: {
                "index": {
                    "type": "json",
                    "name": "wrong_name",
                    "ddoc": "_design/pi_scan",
                    "def": {"fields": [{"doc_type": "asc"}, {"pi_scan_project_key": "asc"}, {"pi_scan_session_key": "asc"}]},
                }
            },
            "feed_explain_index_mismatch",
            3,
            2,
        ),
        (
            lambda _kw: {
                "index": {
                    "type": "json",
                    "name": "pi_scan_session",
                    "ddoc": "_design/pi_scan",
                    "def": {"fields": [{"doc_type": "asc"}, {"pi_scan_project_key": "asc"}]},
                }
            },
            "feed_explain_fields_missing",
            3,
            2,
        ),
        (
            lambda _kw: {
                "index": {
                    "type": "json",
                    "name": "pi_scan_session",
                    "ddoc": "_design/pi_scan",
                    "def": {
                        "fields": [{"doc_type": "asc"}, {"pi_scan_project_key": "asc"}, {"pi_scan_session_key": "asc"}],
                        "partial_filter_selector": {"doc_type": "transcript_session"},
                    },
                }
            },
            "feed_explain_partial_index",
            0,
            1,
        ),
    ):
        custom = _CustomExplainStore(base_store, fn)
        with pytest.raises(CouchFeedError) as excinfo:
            iter_eligible_session_candidates(custom, limit=5, pi_scan_index=True)
        assert excinfo.value.reason_code == "pi_scan_index_unavailable"
        assert excinfo.value.detail_kind == expected_detail
        assert excinfo.value.expected_count == expected_cnt
        assert excinfo.value.actual_count == actual_cnt

    missing_explain = _IndexedScanStore(base_store)
    missing_explain.explain_find = None  # type: ignore[method-assign]
    with pytest.raises(CouchFeedError) as missing_exc:
        iter_eligible_session_candidates(missing_explain, limit=5, pi_scan_index=True)
    assert missing_exc.value.detail_kind == "feed_explain_method_missing"
    assert missing_exc.value.expected_count == 1
    assert missing_exc.value.actual_count == 0

    cursor_token = FeedCursor.from_scan_position("neurons", hashes["err-a"]).token()
    explain_calls = 0

    def _fail_second_selector(_kw):
        nonlocal explain_calls
        explain_calls += 1
        if explain_calls == 2:
            raise TimeoutError("SECRET_SECOND_SELECTOR")
        return {
            "index": {
                "type": "json",
                "name": "pi_scan_session",
                "ddoc": "_design/pi_scan",
                "def": {
                    "fields": [
                        {"doc_type": "asc"},
                        {"pi_scan_project_key": "asc"},
                        {"pi_scan_session_key": "asc"},
                    ]
                },
            }
        }

    with pytest.raises(CouchFeedError) as second_sel_exc:
        iter_eligible_session_candidates(
            _CustomExplainStore(base_store, _fail_second_selector),
            cursor=cursor_token,
            limit=5,
            pi_scan_index=True,
        )
    assert second_sel_exc.value.detail_kind == "feed_timeout"
    assert second_sel_exc.value.expected_count == 2
    assert second_sel_exc.value.actual_count == 1

    class _StreamFailureStore(_IndexedScanStore):
        def __init__(self, inner, *, fail_on_call: bool = False, fail_after_yield: int | None = None):
            super().__init__(inner)
            self._fail_on_call = fail_on_call
            self._fail_after_yield = fail_after_yield

        def iter_by_type(self, doc_type, **kwargs):
            if not kwargs.get("use_index"):
                return iter(())
            if self._fail_on_call:
                raise TypeError("SECRET_BAD_ITER_ARG")
            docs = list(self._inner.iter_by_type(doc_type, **kwargs))

            def _gen():
                for idx, doc in enumerate(docs):
                    if self._fail_after_yield is not None and idx == self._fail_after_yield:
                        raise TimeoutError("SECRET_STREAM_TIMEOUT")
                    yield doc

            return _gen()

    with pytest.raises(CouchFeedError) as call_exc:
        iter_eligible_session_candidates(
            _StreamFailureStore(base_store, fail_on_call=True),
            limit=5,
            pi_scan_index=True,
        )
    assert call_exc.value.reason_code == "pi_scan_index_unavailable"
    assert call_exc.value.detail_kind == "feed_selector_invalid"
    assert call_exc.value.expected_count == 1
    assert call_exc.value.actual_count == 0

    two_store, _ = _indexed_fixture(
        [
            {"project": "neurons", "label": "stream-a"},
            {"project": "neurons", "label": "stream-b"},
        ]
    )
    with pytest.raises(CouchFeedError) as stream_exc:
        iter_eligible_session_candidates(
            _StreamFailureStore(two_store, fail_after_yield=1),
            limit=5,
            pi_scan_index=True,
        )
    assert stream_exc.value.reason_code == "pi_scan_index_unavailable"
    assert stream_exc.value.detail_kind == "feed_timeout"
    assert stream_exc.value.expected_count == 2
    assert stream_exc.value.actual_count == 1


def test_pi_scan_key_mismatch_and_order_violation_expose_only_counts_and_kind() -> None:
    from agent_knowledge.public_safe_util import extract_safe_error_diagnostics

    base_store, hashes = _indexed_fixture([{"project": "neurons", "label": "key-a"}])
    session_hash = hashes["key-a"]
    doc_id = session_doc_id(session_hash)

    for patch_fields, expected_detail, expected_actual in (
        ({"pi_scan_project_key": _hash("wrong-project")}, "feed_scan_project_key_mismatch", 1),
        ({"pi_scan_session_key": _hash("wrong-session")}, "feed_scan_session_key_mismatch", 1),
        (
            {
                "pi_scan_project_key": _hash("wrong-project"),
                "pi_scan_session_key": _hash("wrong-session"),
            },
            "feed_scan_key_pair_mismatch",
            0,
        ),
    ):
        tampered = InMemoryCouchDBSourceStore()
        _copy_store_documents(tampered, base_store)
        tampered._docs[doc_id] = {**tampered._docs[doc_id], **patch_fields}
        with pytest.raises(CouchFeedError) as excinfo:
            iter_eligible_session_candidates(
                _IndexedScanStore(tampered), limit=5, pi_scan_index=True
            )
        err = excinfo.value
        assert err.reason_code == "pi_scan_index_key_mismatch"
        assert err.detail_kind == expected_detail
        assert err.expected_count == 2
        assert err.actual_count == expected_actual
        diag = extract_safe_error_diagnostics(err)
        assert diag == {
            "error_class": "CouchFeedError",
            "reason_code": "pi_scan_index_key_mismatch",
            "detail_kind": expected_detail,
            "expected_count": 2,
            "actual_count": expected_actual,
        }
        assert session_hash not in json.dumps(diag)
        assert "neurons" not in json.dumps(diag)

    two_store, _ = _indexed_fixture(
        [
            {"project": "neurons", "label": "ord-0"},
            {"project": "neurons", "label": "ord-1"},
        ]
    )
    with pytest.raises(CouchFeedError) as order_exc:
        iter_eligible_session_candidates(
            _IndexedScanStore(two_store, reverse=True), limit=10, pi_scan_index=True
        )
    assert order_exc.value.reason_code == "pi_scan_index_order_violation"
    assert order_exc.value.detail_kind == "feed_scan_order_violation"
    assert order_exc.value.expected_count == 2
    assert order_exc.value.actual_count == 1


def test_feed_cursor_errors_classify_detail_kind_and_counts() -> None:
    valid_hash = _hash("cursor-detail-session")

    with pytest.raises(CouchFeedError) as key_exc:
        FeedCursor(project="neurons", session_id_hash=valid_hash)
    assert key_exc.value.reason_code == "pi_cursor_invalid"
    assert key_exc.value.detail_kind == "feed_cursor_key_invalid"
    assert key_exc.value.expected_count == 2
    assert key_exc.value.actual_count == 1

    with pytest.raises(CouchFeedError) as long_exc:
        FeedCursor.from_token("A" * 513)
    assert long_exc.value.reason_code == "pi_cursor_invalid"
    assert long_exc.value.detail_kind == "feed_cursor_too_long"
    assert long_exc.value.expected_count == 512
    assert long_exc.value.actual_count == 513

    with pytest.raises(CouchFeedError) as parse_exc:
        FeedCursor.from_token("not-a-cursor")
    assert parse_exc.value.reason_code == "pi_cursor_invalid"
    assert parse_exc.value.detail_kind == "feed_cursor_parse_error"
    assert parse_exc.value.expected_count == 1
    assert parse_exc.value.actual_count == 0

    bad_shape_token = base64.urlsafe_b64encode(
        json.dumps(["pi-couchdb-feed-cursor.v2", "not-a-hash", valid_hash]).encode("utf-8")
    ).decode("ascii")
    with pytest.raises(CouchFeedError) as shape_exc:
        FeedCursor.from_token(bad_shape_token)
    assert shape_exc.value.reason_code == "pi_cursor_invalid"
    assert shape_exc.value.detail_kind == "feed_cursor_doc_shape"
    assert shape_exc.value.expected_count == 3
    assert shape_exc.value.actual_count == 3

    dict_shape_token = base64.urlsafe_b64encode(
        json.dumps({"project": "neurons"}).encode("utf-8")
    ).decode("ascii")
    with pytest.raises(CouchFeedError) as dict_exc:
        FeedCursor.from_token(dict_shape_token)
    assert dict_exc.value.detail_kind == "feed_cursor_doc_shape"
    assert dict_exc.value.expected_count == 3
    assert dict_exc.value.actual_count == 0