"""CouchDB -> Pi feeder contract tests; no live store, model, or network."""

from __future__ import annotations

import base64
import hashlib
import json
import logging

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
    EXCLUSION_CLASSIFICATIONS,
    EXCLUSION_EMPTY_PROJECT,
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


def test_blank_project_resolves_from_chunk_metadata() -> None:
    store, session_hash = _store_with_session(label="blank-project-resolved")
    session_doc = next(
        doc
        for doc in store._docs.values()
        if doc.get("doc_type") == SourceDocType.TRANSCRIPT_SESSION
    )
    session_doc["project"] = "   "

    selection = iter_eligible_session_candidates(store, limit=10)

    assert [item.session_id_hash for item in selection.candidates] == [session_hash]
    assert selection.candidates[0].project == "neurons"
    assert selection.exclusions == ()


def test_unresolvable_blank_project_is_terminal_exclusion_and_advances_cursor() -> None:
    store, session_hash = _store_with_session(
        project="   ", label="blank-project-excluded"
    )

    first = iter_eligible_session_candidates(store, limit=10)

    assert first.candidates == ()
    assert [(item.session_id_hash, item.reason_code) for item in first.exclusions] == [
        (session_hash, EXCLUSION_EMPTY_PROJECT)
    ]
    assert EXCLUSION_CLASSIFICATIONS[EXCLUSION_EMPTY_PROJECT][0] == "terminal"
    assert first.exclusion_reason_counts == ((EXCLUSION_EMPTY_PROJECT, 1),)
    assert first.excluded_sessions_total == 1
    assert first.scan_barrier is False
    assert first.truncated is False
    assert first.next_cursor.token()

    resumed = iter_eligible_session_candidates(
        store, limit=10, cursor=first.next_cursor.token()
    )
    assert resumed.candidates == ()
    assert resumed.exclusions == ()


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
        include_tool_evidence=False,
    )
    valid_store, _ = _store_with_session(
        project=project,
        label=valid_label,
    )
    _copy_store_documents(store, excluded_store)
    _copy_store_documents(store, valid_store)

    first = iter_eligible_session_candidates(
        store, limit=10, scan_limit=2, require_tool_evidence=True
    )

    assert first.candidates == ()
    assert [item.reason_code for item in first.exclusions] == [
        EXCLUSION_TOOL_EVIDENCE_MISSING
    ]
    assert first.scanned_sessions == 2
    assert first.truncated is True
    assert first.next_cursor.token() == ""

    second = iter_eligible_session_candidates(
        store,
        limit=10,
        scan_limit=2,
        cursor=first.next_cursor.token(),
        require_tool_evidence=True,
    )
    assert second.candidates == ()
    assert [item.reason_code for item in second.exclusions] == [
        EXCLUSION_TOOL_EVIDENCE_MISSING
    ]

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
        include_tool_evidence=False,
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
        require_tool_evidence=True,
    )
    assert first.candidates == ()
    assert [item.reason_code for item in first.exclusions] == [
        EXCLUSION_TOOL_EVIDENCE_MISSING
    ]
    assert first.next_cursor.token() == ""

    second = iter_eligible_session_candidates(
        store,
        limit=10,
        scan_limit=2,
        cursor=first.next_cursor.token(),
        allowlist_session_hashes=allowlist,
        require_tool_evidence=True,
    )
    assert second.candidates == ()
    assert [item.reason_code for item in second.exclusions] == [
        EXCLUSION_TOOL_EVIDENCE_MISSING
    ]


def test_no_user_turn_is_terminal_exclusion_advancing_cursor_and_not_retried() -> None:
    project = "same-project"
    excluded_label, valid_label = _hash_ordered_labels(
        ["no-user-excluded", "no-user-valid"]
    )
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

    first = iter_eligible_session_candidates(store, limit=10)

    assert EXCLUSION_CLASSIFICATIONS[EXCLUSION_NO_USER_TURN][0] == "terminal"
    assert [item.session_id_hash for item in first.candidates] == [valid_hash]
    assert [(item.session_id_hash, item.reason_code) for item in first.exclusions] == [
        (excluded_hash, EXCLUSION_NO_USER_TURN)
    ]
    assert dict(first.exclusion_reason_counts or ()) == {EXCLUSION_NO_USER_TURN: 1}
    assert first.excluded_sessions_total == 1
    assert first.retry_later == ()
    assert first.scan_barrier is False
    assert first.scan_barrier_reason_code == ""
    assert first.truncated is False
    assert first.next_cursor.session_id_hash == valid_hash

    second = iter_eligible_session_candidates(
        store, limit=10, cursor=first.next_cursor.token()
    )
    assert second.candidates == ()
    assert second.exclusions == ()
    assert dict(second.exclusion_reason_counts or ()) == {}

    allowlisted = iter_eligible_session_candidates(
        store, limit=10, allowlist_session_hashes=[excluded_hash]
    )
    assert allowlisted.candidates == ()
    assert [item.reason_code for item in allowlisted.exclusions] == [
        EXCLUSION_NO_USER_TURN
    ]
    assert allowlisted.scan_barrier is False
    assert allowlisted.retry_later == ()
    assert allowlisted.next_cursor.session_id_hash == excluded_hash


def test_backfill_dry_run_reports_no_user_turn_as_terminal_exclusion_not_retry() -> None:
    from agent_knowledge.llm_brain_core.pi_compact.couchdb_backfill import (
        run_couchdb_pi_backfill,
    )

    store, _session_hash = _store_with_session(
        label="no-user-backfill-report",
        turns=[("assistant", "assistant only")],
    )
    report = run_couchdb_pi_backfill(
        source_store=store,
        pg=None,
        store=None,
        client=None,
        limit=10,
        dry_run_select=True,
    )
    selection = report["selection"]
    assert report["status"] == "no_work"
    assert report.get("reason_code") == "no_eligible_work"
    assert selection["exclusion_reasons"] == {EXCLUSION_NO_USER_TURN: 1}
    assert selection["excluded_sessions"] == 1
    assert (
        selection["exclusion_classifications"][EXCLUSION_NO_USER_TURN][
            "classification"
        ]
        == "terminal"
    )
    assert selection["scan_barrier"] is False
    assert selection["scan_barrier_reason_code"] == ""
    assert selection["retry_later_sessions"] == 0
    assert selection["retry_later_reasons"] == {}
    assert selection["next_cursor"] != ""

    resumed = run_couchdb_pi_backfill(
        source_store=store,
        pg=None,
        store=None,
        client=None,
        limit=10,
        cursor=selection["next_cursor"],
        dry_run_select=True,
    )
    assert resumed["selection"]["exclusion_reasons"] == {}
    assert resumed["selection"]["excluded_sessions"] == 0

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


def test_mixed_v1_and_v2_contiguous_chunks_parse_and_regressed_candidate_fails_closed() -> None:
    from agent_knowledge.llm_brain_core.pi_compact.couchdb_feed import (
        CouchSessionCandidate,
        ParsedTurn,
    )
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
    # Contiguous v1(1..2) -> v2(3..4) data is valid: v2 ordinals continue
    # after the v1 turns instead of restarting at 1 and regressing.
    assert selection.retry_later == ()
    assert selection.truncated is False
    assert len(selection.candidates) == 1
    assert [turn.ordinal for turn in selection.candidates[0].turns] == [1, 2, 3, 4]
    assert selection.ordinal_retry_recoveries == 0

    regressed_candidate = CouchSessionCandidate(
        project="neurons",
        provider="codex",
        session_id_hash=regressed_hash,
        source_hash=_hash("src-reg"),
        source_locator_hash=_hash("loc-reg"),
        session_doc_id="doc-reg",
        observed_at_start="",
        observed_at_end="",
        turns=tuple(
            ParsedTurn(
                ordinal=ordinal,
                role="user" if ordinal % 2 else "assistant",
                redacted_text="safe",
                observed_at=None,
                timestamp_quality="missing",
                part_index=1,
                part_count=1,
                chunk_id="c1",
                chunk_body_hash=_hash(f"turn-{idx}"),
            )
            for idx, ordinal in enumerate((1, 2, 1, 2))
        ),
    )
    with pytest.raises(CouchFeedError) as excinfo:
        build_source_snapshot(regressed_candidate)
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
    dup_selection = iter_eligible_session_candidates(
        dup_store, allowlist_session_hashes=[dup_hash], limit=10
    )
    assert dup_selection.retry_later == ()
    assert len(dup_selection.candidates) == 1
    assert [turn.ordinal for turn in dup_selection.candidates[0].turns] == [1, 2, 3]

    dup_candidate = CouchSessionCandidate(
        project="neurons",
        provider="codex",
        session_id_hash=dup_hash,
        source_hash=_hash("src-dup"),
        source_locator_hash=_hash("loc-dup"),
        session_doc_id="doc-dup",
        observed_at_start="",
        observed_at_end="",
        turns=tuple(
            ParsedTurn(
                ordinal=ordinal,
                role="user" if idx != 2 else "assistant",
                redacted_text="safe",
                observed_at=None,
                timestamp_quality="missing",
                part_index=1,
                part_count=1,
                chunk_id="c1",
                chunk_body_hash=_hash(f"dup-turn-{idx}"),
            )
            for idx, ordinal in enumerate((1, 1, 2))
        ),
    )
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


def test_ordinal_duplicate_retries_from_last_confirmed_bookmark_and_recovers() -> None:
    from agent_knowledge.couchdb_source.couchdb_http_store import CouchDBHttpSourceStore
    from agent_knowledge.transport_contract import ProxyResponse

    session_hash = _hash("codex:paged-recover")
    session_doc = build_transcript_session_document(
        session=TranscriptSession(
            session_id_hash=session_hash,
            provider="codex",
            project="neurons",
            started_at="2026-01-01T00:00:00Z",
            ended_at="2026-01-01T00:10:00Z",
            source_locator_hash=_hash("/private/paged-recover.jsonl"),
        )
    )
    chunk_1 = build_conversation_chunk_document(
        chunk=TranscriptChunk.from_text(
            chunk_id="chunk_1",
            session_id_hash=session_hash,
            provider="codex",
            project="neurons",
            turn_start_index=1,
            turn_end_index=2,
            text=_chunk_body(session_hash, 1, [("user", "u1"), ("assistant", "a2")]),
        )
    )
    chunk_dup = build_conversation_chunk_document(
        chunk=TranscriptChunk.from_text(
            chunk_id="chunk_2_bad",
            session_id_hash=session_hash,
            provider="codex",
            project="neurons",
            turn_start_index=2,
            turn_end_index=3,
            text=_chunk_body(session_hash, 2, [("assistant", "a2-dup"), ("user", "u3")]),
        )
    )
    chunk_ok = build_conversation_chunk_document(
        chunk=TranscriptChunk.from_text(
            chunk_id="chunk_2_ok",
            session_id_hash=session_hash,
            provider="codex",
            project="neurons",
            turn_start_index=3,
            turn_end_index=4,
            text=_chunk_body(session_hash, 3, [("user", "u3"), ("assistant", "a4")]),
        )
    )

    chunk_page_bookmarks: list[str] = []
    db_info_calls = 0

    def _transport(method, url, _headers, body):
        nonlocal db_info_calls
        if url.endswith("/transcript_source"):
            db_info_calls += 1
            return ProxyResponse(
                status_code=200,
                body=json.dumps({"db_name": "transcript_source", "update_seq": "99-seq"}).encode(),
            )
        if method == "GET" and "/active_source_revision" in url:
            return ProxyResponse(status_code=404, body=b'{"error":"not_found"}')
        if method == "POST" and url.endswith("/_find"):
            req = json.loads(body.decode("utf-8"))
            sel = req.get("selector") or {}
            doc_type = sel.get("doc_type")
            bm = str(req.get("bookmark") or "")
            if doc_type == SourceDocType.TRANSCRIPT_SESSION:
                return ProxyResponse(
                    status_code=200,
                    body=json.dumps({"docs": [session_doc], "bookmark": ""}).encode(),
                )
            if doc_type == SourceDocType.TOOL_EVIDENCE_BUNDLE:
                return ProxyResponse(
                    status_code=200,
                    body=json.dumps({"docs": [], "bookmark": ""}).encode(),
                )
            if doc_type == SourceDocType.CONVERSATION_CHUNK:
                chunk_page_bookmarks.append(bm)
                if bm == "":
                    return ProxyResponse(
                        status_code=200,
                        body=json.dumps({"docs": [chunk_1], "bookmark": "bm-1"}).encode(),
                    )
                if bm == "bm-1":
                    bm1_count = sum(1 for item in chunk_page_bookmarks if item == "bm-1")
                    if bm1_count <= 2:
                        return ProxyResponse(
                            status_code=200,
                            body=json.dumps({"docs": [chunk_dup], "bookmark": ""}).encode(),
                        )
                    return ProxyResponse(
                        status_code=200,
                        body=json.dumps({"docs": [chunk_ok], "bookmark": ""}).encode(),
                    )
        raise AssertionError(f"unexpected HTTP call: {method} {url}")

    http_store = CouchDBHttpSourceStore(
        base_url="http://127.0.0.1:5984",
        db="transcript_source",
        transport=_transport,
        readonly_request_max_retries=0,
    )
    selection = iter_eligible_session_candidates(
        http_store,
        allowlist_session_hashes=[session_hash],
        limit=10,
        ordinal_retry_limit=2,
    )

    assert db_info_calls == 0
    # Unified legacy resolve re-reads fresh descriptor pages per attempt
    # (no resume-from-bookmark), so each attempt walks "" -> "bm-1" again.
    assert chunk_page_bookmarks == ["", "bm-1", "", "bm-1", "", "bm-1"]
    assert selection.ordinal_retry_recoveries == 1
    assert selection.retry_later == ()
    assert len(selection.candidates) == 1
    assert [turn.ordinal for turn in selection.candidates[0].turns] == [1, 2, 3, 4]
    snapshot = build_source_snapshot(selection.candidates[0])
    assert snapshot["attestation"]["emitted_turn_records"] == 4


def test_ordinal_duplicate_and_regressed_exhaust_bounded_retries_and_quarantine_retry_later() -> None:
    def _make_session_docs(label: str, *, mode: str):
        sid = _hash(f"codex:{label}")
        sdoc = build_transcript_session_document(
            session=TranscriptSession(
                session_id_hash=sid,
                provider="codex",
                project="neurons",
                started_at="2026-01-01T00:00:00Z",
                ended_at="2026-01-01T00:10:00Z",
                source_locator_hash=_hash(f"/private/{label}.jsonl"),
            )
        )
        if mode == "ok":
            chunks = [
                build_conversation_chunk_document(
                    chunk=TranscriptChunk.from_text(
                        chunk_id=f"c1-{label}",
                        session_id_hash=sid,
                        provider="codex",
                        project="neurons",
                        turn_start_index=1,
                        turn_end_index=2,
                        text=_chunk_body(sid, 1, [("user", "hi"), ("assistant", "yo")]),
                    )
                )
            ]
            return sid, sdoc, [chunks]
        if mode == "dup_overlap":
            # Genuinely overlapping chunks: second chunk repeats ordinal 1.
            p0 = [
                build_conversation_chunk_document(
                    chunk=TranscriptChunk.from_text(
                        chunk_id=f"c1-{label}",
                        session_id_hash=sid,
                        provider="codex",
                        project="neurons",
                        turn_start_index=1,
                        turn_end_index=1,
                        text=_chunk_body(sid, 1, [("user", "only-one")]),
                    )
                )
            ]
            p1 = [
                build_conversation_chunk_document(
                    chunk=TranscriptChunk.from_text(
                        chunk_id=f"c2-{label}",
                        session_id_hash=sid,
                        provider="codex",
                        project="neurons",
                        turn_start_index=1,
                        turn_end_index=2,
                        text=_chunk_body(
                            sid, 1, [("user", "dup-u1"), ("assistant", "dup-a2")]
                        ),
                    )
                )
            ]
            return sid, sdoc, [p0, p1]
        if mode == "reg_overlap":
            # Genuinely regressed chunks: second chunk restarts at ordinal 5
            # after the first chunk already emitted ordinals 1..11.
            v1_turns = [
                ("user" if idx % 2 == 0 else "assistant", f"t-{idx + 1}")
                for idx in range(11)
            ]
            p0 = [
                build_conversation_chunk_document(
                    chunk=TranscriptChunk.from_text(
                        chunk_id=f"c1-{label}",
                        session_id_hash=sid,
                        provider="codex",
                        project="neurons",
                        turn_start_index=1,
                        turn_end_index=11,
                        text=_chunk_body(sid, 1, v1_turns),
                    )
                )
            ]
            p1 = [
                build_conversation_chunk_document(
                    chunk=TranscriptChunk.from_text(
                        chunk_id=f"c2-{label}",
                        session_id_hash=sid,
                        provider="codex",
                        project="neurons",
                        turn_start_index=5,
                        turn_end_index=7,
                        text=_chunk_body(
                            sid,
                            5,
                            [("user", "r5"), ("assistant", "r6"), ("user", "r7")],
                        ),
                    )
                )
            ]
            return sid, sdoc, [p0, p1]
        raise AssertionError(mode)

    candidates_by_key = sorted(
        [
            (_scan_order("neurons", _hash(f"codex:ordered-{idx}")), f"ordered-{idx}")
            for idx in range(12)
        ]
    )
    ok_before_label = candidates_by_key[0][1]
    dup_label = candidates_by_key[1][1]
    reg_label = candidates_by_key[2][1]
    ok_after_label = candidates_by_key[3][1]

    specs = [
        _make_session_docs(ok_before_label, mode="ok"),
        _make_session_docs(dup_label, mode="dup_overlap"),
        _make_session_docs(reg_label, mode="reg_overlap"),
        _make_session_docs(ok_after_label, mode="ok"),
    ]
    sid_by_label = {label: sid for label, (sid, _sdoc, _pages) in zip(
        (ok_before_label, dup_label, reg_label, ok_after_label), specs
    )}

    class _FakePagedExactIndexStore:
        def __init__(self, session_specs) -> None:
            self._sessions = {sid: sdoc for sid, sdoc, _pages in session_specs}
            self._chunk_pages = {sid: pages for sid, _sdoc, pages in session_specs}
            self.chunk_bookmark_calls: dict[str, list[str]] = {}

        def get(self, _doc_id: str):
            return None

        def explain_find(self, **_kwargs):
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

        def iter_by_type(self, doc_type, **_kwargs):
            assert doc_type == SourceDocType.TRANSCRIPT_SESSION
            docs = sorted(
                self._sessions.values(),
                key=lambda d: (d["pi_scan_project_key"], d["pi_scan_session_key"]),
            )
            return iter(docs)

        def find_session_page(
            self,
            *,
            session_id_hash: str,
            doc_type: str,
            bookmark: str = "",
            page_size: int = 128,
            **_kwargs,
        ):
            del page_size
            if doc_type == SourceDocType.TRANSCRIPT_SESSION:
                doc = self._sessions.get(session_id_hash)
                return ([doc] if doc else []), ""
            if doc_type == SourceDocType.TOOL_EVIDENCE_BUNDLE:
                return [], ""
            if doc_type == SourceDocType.CONVERSATION_CHUNK:
                self.chunk_bookmark_calls.setdefault(session_id_hash, []).append(bookmark)
                pages = self._chunk_pages[session_id_hash]
                if not bookmark:
                    next_bm = "bm-1" if len(pages) > 1 else ""
                    return list(pages[0]), next_bm
                if bookmark == "bm-1":
                    return list(pages[1]), ""
            return [], ""

    paged_store = _FakePagedExactIndexStore(specs)
    selection = iter_eligible_session_candidates(
        paged_store,
        limit=10,
        pi_scan_index=True,
        ordinal_retry_limit=2,
    )

    dup_sid = sid_by_label[dup_label]
    reg_sid = sid_by_label[reg_label]
    ok_before_sid = sid_by_label[ok_before_label]
    ok_after_sid = sid_by_label[ok_after_label]

    assert [c.session_id_hash for c in selection.candidates] == [ok_before_sid, ok_after_sid]
    assert selection.truncated is True
    assert selection.next_cursor == FeedCursor.from_scan_position("neurons", ok_before_sid)
    assert paged_store.chunk_bookmark_calls[dup_sid] == ["", "bm-1", "", "bm-1", "", "bm-1"]
    assert paged_store.chunk_bookmark_calls[reg_sid] == ["", "bm-1", "", "bm-1", "", "bm-1"]

    by_sid = {item.session_id_hash: item for item in selection.retry_later}
    assert set(by_sid) == {dup_sid, reg_sid}
    assert by_sid[dup_sid].detail_kind == "feed_snapshot_ordinal_duplicate"
    assert by_sid[dup_sid].expected_count == 3
    assert by_sid[dup_sid].actual_count == 1
    assert by_sid[dup_sid].retry_attempts == 2
    assert by_sid[dup_sid].last_confirmed_bookmark_present is False
    assert by_sid[reg_sid].detail_kind == "feed_snapshot_ordinal_regressed"
    assert by_sid[reg_sid].expected_count == 14
    assert by_sid[reg_sid].actual_count == 11
    assert by_sid[reg_sid].retry_attempts == 2
    assert by_sid[reg_sid].last_confirmed_bookmark_present is False

    with pytest.raises(ValueError, match="ordinal_retry_limit"):
        iter_eligible_session_candidates(paged_store, ordinal_retry_limit=-1)
    with pytest.raises(ValueError, match="ordinal_retry_limit"):
        iter_eligible_session_candidates(paged_store, ordinal_retry_limit=11)


def test_backfill_quarantines_retry_later_separates_pg_only_vs_graph_promoted_and_never_counts_retry_later_as_ok(
    monkeypatch,
) -> None:
    from agent_knowledge.llm_brain_core.pi_compact import couchdb_backfill
    from agent_knowledge.llm_brain_core.pi_compact.couchdb_feed import (
        CouchSessionCandidate,
        FeedRetryLater,
        FeedSelection,
        ParsedTurn,
    )

    ordered = sorted(
        (_scan_order("neurons", _hash(f"codex:bf-{idx}")), _hash(f"codex:bf-{idx}"))
        for idx in range(10)
    )
    ok_sid = ordered[0][1]
    pg_only_sid = ordered[1][1]
    retry_sid = ordered[2][1]
    after_sid = ordered[3][1]

    def _cand(sid: str) -> CouchSessionCandidate:
        return CouchSessionCandidate(
            project="neurons",
            provider="codex",
            session_id_hash=sid,
            source_hash=_hash(f"src:{sid}"),
            source_locator_hash=_hash(f"loc:{sid}"),
            session_doc_id=f"doc:{sid}",
            observed_at_start="2026-01-01T00:00:00Z",
            observed_at_end="2026-01-01T00:05:00Z",
            turns=(
                ParsedTurn(1, "user", "hello", None, "missing", 1, 1, "c1", _hash("t1")),
                ParsedTurn(2, "assistant", "hi", None, "missing", 1, 1, "c1", _hash("t2")),
            ),
        )

    retry_item = FeedRetryLater(
        session_id_hash=retry_sid,
        project="neurons",
        provider="codex",
        reason_code="role_structure_missing",
        detail_kind="feed_snapshot_ordinal_duplicate",
        expected_count=424,
        actual_count=1,
        retry_attempts=2,
        last_confirmed_bookmark_present=True,
        top_frame="couchdb_feed.py:validate_turn_ordinals",
    )
    mixed_selection = FeedSelection(
        candidates=(_cand(ok_sid), _cand(pg_only_sid), _cand(after_sid)),
        exclusions=(),
        next_cursor=FeedCursor.from_scan_position("neurons", pg_only_sid),
        truncated=True,
        scanned_sessions=4,
        cursor_advance_count=2,
        retry_later=(retry_item,),
        ordinal_retry_recoveries=0,
    )

    def _pipeline(**kwargs):
        sid = kwargs["snapshot"]["attestation"]["session_id_hash"]
        if sid == pg_only_sid:
            return {
                "status": "ok",
                "pg_committed": True,
                "promotion_stage": "pg_only",
                "counts": {"windows_blocked": 1, "windows_promoted": 0},
                "gaps": (),
                "skipped_operations": [
                    {
                        "operation_ref": "ref:" + "a" * 24,
                        "window_ref": "ref:" + "b" * 24,
                        "stage": "graph_stage",
                        "reason_code": "PiFactOwnershipConflictError",
                    }
                ],
            }
        return {
            "status": "ok",
            "pg_committed": True,
            "promotion_stage": "graph_promoted",
            "counts": {"windows_promoted": 1, "windows_blocked": 0},
            "gaps": (),
            "skipped_operations": [],
        }

    class _FakePg:
        def read_pi_version_snapshot(self, project):
            from types import SimpleNamespace
            from agent_knowledge.llm_brain_core.pi_compact.models import stable_pi_version_key

            version = stable_pi_version_key(
                couchdb_backfill.DEFAULT_EXTRACTOR_VERSION,
                couchdb_backfill.DEFAULT_PROMPT_VERSION,
            )
            return SimpleNamespace(
                project=project,
                active_version_key=version,
                write_version_key=version,
                generation=1,
            )

        def acquire_fenced_pi_lease(self, project, sid, *_a, **_k):
            return {"project": project, "session_id_hash": sid}

        def find_fenced_timeline_receipt(self, lease):
            if lease["session_id_hash"] == pg_only_sid:
                from agent_knowledge.postgres_store.pi_checkpoint_store import (
                    PiTimelineReceiptError,
                )

                raise PiTimelineReceiptError(
                    "unpromoted only",
                    detail_kind="timeline_receipt_unpromoted_only",
                    expected_count=1,
                    actual_count=0,
                )
            return _hash("win"), _hash("op")

        def fenced_promoted_pi_support_ordinals(self, *_a, **_k):
            return {1, 2}

        def begin_fenced_pi_graph_action(self, *_a, phase="", action_id="", **_k):
            return {"phase": phase, "action_id": action_id}

        def finish_fenced_pi_graph_action(self, *_a, **_k):
            return None

    class _FakeTimelineStore:
        def reconcile_session_action(self, *_a, **_k):
            return True

        def session_timeline_is_current(self, *_a, **_k):
            return False

        def stage_session_timeline(self, *_a, **_k):
            pass

        def promote_session_timeline(self, *_a, **_k):
            pass

    monkeypatch.setattr(couchdb_backfill, "run_pi_window_pipeline", _pipeline)
    monkeypatch.setattr(
        couchdb_backfill,
        "iter_eligible_session_candidates",
        lambda *args, **kwargs: mixed_selection,
    )
    mixed_report = couchdb_backfill.run_couchdb_pi_backfill(
        source_store=object(),
        pg=_FakePg(),
        store=_FakeTimelineStore(),
        client=object(),
    )
    assert mixed_report["status"] == "partial"
    assert mixed_report["pi"]["session_counts"] == {
        "total": 4,
        "healthy": 3,
        "graph_promoted": 2,
        "pg_only": 1,
        "retry_later": 1,
        "lease_refused": 0,
        "failed": 0,
        "incomplete": 0,
    }
    assert mixed_report["projection"]["skipped_deferred"] == 1
    assert mixed_report["selection"]["retry_later_sessions"] == 1
    assert mixed_report["selection"]["unresolved_snapshots"] == 1
    assert mixed_report["scheduler"]["next_cursor"] == FeedCursor.from_scan_position(
        "neurons", pg_only_sid
    ).token()
    assert mixed_report["raw_paths_printed"] is False
    serialized = json.dumps(mixed_report, sort_keys=True)
    for sid in (ok_sid, pg_only_sid, retry_sid, after_sid):
        assert sid not in serialized

    only_retry_selection = FeedSelection(
        candidates=(),
        exclusions=(),
        next_cursor=FeedCursor(),
        truncated=True,
        scanned_sessions=1,
        cursor_advance_count=0,
        retry_later=(retry_item,),
    )
    monkeypatch.setattr(
        couchdb_backfill,
        "iter_eligible_session_candidates",
        lambda *args, **kwargs: only_retry_selection,
    )
    only_retry_report = couchdb_backfill.run_couchdb_pi_backfill(
        source_store=object(),
        pg=_FakePg(),
        store=_FakeTimelineStore(),
        client=object(),
    )
    assert only_retry_report["status"] == "failed"
    assert only_retry_report["reason_code"] == "feed_ordinal_retry_later"
    assert only_retry_report["pi"]["session_counts"]["healthy"] == 0
    assert only_retry_report["pi"]["session_counts"]["graph_promoted"] == 0
    assert only_retry_report["pi"]["session_counts"]["retry_later"] == 1


def test_completeness_verifier_detects_missing_pg_only_retry_later_and_count_only_trap_without_hash_leaks(
    tmp_path, capsys
) -> None:
    from agent_knowledge.llm_brain_core.pi_compact import completeness, pilot_runner
    from agent_knowledge.llm_brain_core.pi_compact.neo4j_store import PiNeo4jStore
    from agent_knowledge.llm_brain_core.pi_compact.pilot_fakes import _FakeDriver, _FakePg

    project = pilot_runner._PROJECT
    pg = _FakePg()
    driver = _FakeDriver()
    store = PiNeo4jStore(driver=driver, read_allowlist=(project,))
    client = pilot_runner._FixtureClient()

    s1 = _hash("complete-s1")
    s2 = _hash("complete-s2")
    s_missing = _hash("missing-equal-count")
    s_pg_only = _hash("pg-only-s4")
    s_retry = _hash("retry-later-s5")

    source_store = InMemoryCouchDBSourceStore()

    def _populate_complete(sid: str, label: str) -> list[str]:
        doc_ids: list[str] = []
        sdoc = build_transcript_session_document(
            session=TranscriptSession(
                session_id_hash=sid,
                provider="codex",
                project=project,
                started_at="2026-01-01T00:00:00Z",
                ended_at="2026-01-01T00:10:00Z",
                source_locator_hash=_hash(f"/private/{label}.jsonl"),
            )
        )
        cdoc = build_conversation_chunk_document(
            chunk=TranscriptChunk.from_text(
                chunk_id=f"c-{label}",
                session_id_hash=sid,
                provider="codex",
                project=project,
                turn_start_index=1,
                turn_end_index=2,
                text=_chunk_body(sid, 1, [("user", "hi"), ("assistant", "ok")]),
            )
        )
        source_store.put(sdoc)
        source_store.put(cdoc)
        doc_ids.extend([sdoc["_id"], cdoc["_id"]])
        from agent_knowledge.couchdb_source.source_revision import (
            resolve_active_source_revision,
        )

        src_hash = resolve_active_source_revision(
            session_id_hash=sid, store=source_store
        ).source_hash
        snap = pilot_runner._snapshot(
            (pilot_runner._record(0), pilot_runner._record(1)),
            revision=src_hash,
        )
        snap["attestation"]["session_id_hash"] = sid
        res = pilot_runner._run(snap, pg, store, client)
        assert res["status"] == "ok"
        driver.sessions[(project, sid)] = {
            "project": project,
            "version_key": pg.version,
            "generation": pg.generation,
            "session_id_hash": sid,
            "status": "PROMOTED",
            "source_hash": src_hash,
        }
        return doc_ids

    docs_s1 = _populate_complete(s1, "cmp-1")
    docs_s2 = _populate_complete(s2, "cmp-2")
    all_docs = [*docs_s1, *docs_s2]

    ok_report = completeness.verify_pi_completeness(
        project=project,
        target_session_hashes=[s1, s2],
        pg=pg,
        store=store,
        source_store=source_store,
        require_timeline=True,
        expected_doc_ids=all_docs,
        observed_doc_ids=all_docs,
    )
    assert ok_report["status"] == "complete"
    assert ok_report["complete"] is True
    assert ok_report["counts"]["graph_promoted_complete"] == 2
    assert ok_report["counts"]["pg_only"] == 0
    assert ok_report["counts"]["unresolved_total"] == 0
    assert ok_report["document_sets"] == {
        "expected_count": 4,
        "observed_count": 4,
        "matched_count": 4,
        "missing_count": 0,
        "extra_count": 0,
    }

    # Count-only trap: target has 2 sessions ({s1, s_missing}) while PG/Neo4j have 2 sessions ({s1, s2}),
    # plus equal doc count (4 vs 4) with 1 swapped doc ID.
    count_trap = completeness.verify_pi_completeness(
        project=project,
        target_session_hashes=[s1, s_missing],
        pg=pg,
        store=store,
        require_timeline=True,
        expected_doc_ids=all_docs,
        observed_doc_ids=[*docs_s1, docs_s2[0], "doc-unexpected-swap"],
    )
    assert count_trap["complete"] is False
    assert count_trap["status"] == "partial"
    assert count_trap["counts"]["missing_from_pg"] == 1
    assert count_trap["counts"]["extra_in_pg"] == 1
    assert count_trap["counts"]["missing_from_neo4j"] == 1
    assert count_trap["counts"]["extra_in_neo4j"] == 1
    assert count_trap["document_sets"] == {
        "expected_count": 4,
        "observed_count": 4,
        "matched_count": 3,
        "missing_count": 1,
        "extra_count": 1,
    }
    assert "doc_ids_missing" in count_trap["reason_codes"]
    assert "doc_ids_extra" in count_trap["reason_codes"]

    # PG-only session (committed in PG, unpromoted/absent in Neo4j) + retry_later.
    lease_pg_only = pg.acquire_fenced_pi_lease(
        project,
        s_pg_only,
        "worker",
        300,
        version_key=pg.version,
        generation=pg.generation,
    )
    win_id = _hash("pg-only-win")
    op_id = _hash("pg-only-op")
    from types import SimpleNamespace
    from agent_knowledge.llm_brain_core.pi_compact.models import SourceCursor

    pg.outputs[(op_id, win_id)] = (
        SimpleNamespace(operation_id=op_id, window_id=win_id, entities=(), facts=()),
        "rev-pg-only",
    )
    pg.windows[(op_id, win_id)] = SimpleNamespace(
        window_id=win_id, project=project, session_id_hash=s_pg_only
    )
    pg.commit_fenced_pi_window(
        lease_pg_only,
        win_id,
        op_id,
        SourceCursor(1, 10, _hash("cursor")),
    )

    partial_report = completeness.verify_pi_completeness(
        project=project,
        target_session_hashes=[s1, s2, s_pg_only, s_retry],
        pg=pg,
        store=store,
        require_timeline=True,
        retry_later_session_hashes=[s_retry],
    )
    assert partial_report["complete"] is False
    assert partial_report["status"] == "partial"
    assert partial_report["counts"]["graph_promoted_complete"] == 2
    assert partial_report["counts"]["pg_only"] == 1
    assert partial_report["counts"]["retry_later"] == 1
    assert partial_report["counts"]["unresolved_total"] == 2
    assert "pg_only_sessions_remain" in partial_report["reason_codes"]
    assert "retry_later_sessions_remain" in partial_report["reason_codes"]

    # Source hash mismatch detection when source_store mutated after timeline promotion.
    driver.sessions[(project, s1)]["source_hash"] = _hash("stale-source-hash")
    mismatch_report = completeness.verify_pi_completeness(
        project=project,
        target_session_hashes=[s1],
        pg=pg,
        store=store,
        source_store=source_store,
        require_timeline=True,
    )
    assert mismatch_report["complete"] is False
    assert mismatch_report["counts"]["source_hash_mismatch_sessions"] == 1
    assert "source_hash_mismatch" in mismatch_report["reason_codes"]
    driver.sessions[(project, s1)]["source_hash"] = (
        completeness.resolve_active_source_revision(
            session_id_hash=s1, store=source_store
        ).source_hash
    )

    # Strict leak check: never emit individual session hashes or doc IDs.
    for report_obj in (ok_report, count_trap, partial_report, mismatch_report):
        assert report_obj["individual_hashes_printed"] is False
        assert report_obj["raw_paths_printed"] is False
        dumped = json.dumps(report_obj, sort_keys=True)
        for forbidden in (s1, s2, s_missing, s_pg_only, s_retry, *all_docs, "doc-unexpected-swap"):
            assert forbidden not in dumped

    # CLI check with fake PG/Neo4j via monkeypatch-free file inputs using direct helper call.
    allow_file = tmp_path / "allow.txt"
    allow_file.write_text(f"{s1}\n{s2}\n", encoding="utf-8")
    exp_file = tmp_path / "exp.txt"
    exp_file.write_text("\n".join(all_docs) + "\n", encoding="utf-8")
    obs_file = tmp_path / "obs.txt"
    obs_file.write_text("\n".join(all_docs) + "\n", encoding="utf-8")

    orig_pg_cls = completeness.PgVectorStore
    orig_adapter_cls = completeness.PiPgAuthorityAdapter
    orig_neo4j_cls = completeness.PiNeo4jStore
    try:
        completeness.PgVectorStore = lambda **_kwargs: pg  # type: ignore[assignment]
        completeness.PiPgAuthorityAdapter = lambda inner: inner  # type: ignore[assignment]
        completeness.PiNeo4jStore = lambda **_kwargs: store  # type: ignore[assignment]
        rc_ok = completeness.main(
            [
                "--project",
                project,
                "--allowlist-file",
                str(allow_file),
                "--expected-doc-ids-file",
                str(exp_file),
                "--observed-doc-ids-file",
                str(obs_file),
                "--pg-dsn",
                "postgresql://offline.invalid/db",
                "--neo4j-uri",
                "bolt://offline.invalid:7687",
            ]
        )
        assert rc_ok == 0
        cli_ok = json.loads(capsys.readouterr().out)
        assert cli_ok["complete"] is True
        assert cli_ok["status"] == "complete"
        assert s1 not in json.dumps(cli_ok)

        retry_file = tmp_path / "retry.txt"
        retry_file.write_text(f"{s_retry}\n", encoding="utf-8")
        allow_file.write_text(f"{s1}\n{s2}\n{s_retry}\n", encoding="utf-8")
        rc_partial = completeness.main(
            [
                "--project",
                project,
                "--allowlist-file",
                str(allow_file),
                "--retry-later-file",
                str(retry_file),
                "--pg-dsn",
                "postgresql://offline.invalid/db",
                "--neo4j-uri",
                "bolt://offline.invalid:7687",
            ]
        )
        assert rc_partial == 1
        cli_partial = json.loads(capsys.readouterr().out)
        assert cli_partial["complete"] is False
        assert cli_partial["status"] == "partial"
        assert cli_partial["counts"]["retry_later"] == 1
    finally:
        completeness.PgVectorStore = orig_pg_cls  # type: ignore[assignment]
        completeness.PiPgAuthorityAdapter = orig_adapter_cls  # type: ignore[assignment]
        completeness.PiNeo4jStore = orig_neo4j_cls  # type: ignore[assignment]


def _dead_letter_bad_store() -> tuple[InMemoryCouchDBSourceStore, str]:
    """Session whose overlapping chunks regress ordinals (bounded-retry quarantine)."""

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
    v1_turns = [("user", "hello"), ("assistant", "v1 reply")]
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
    # Second chunk genuinely overlaps the first (ordinal 1 again), so the
    # parsed ordinals regress [1, 2, 1] on every attempt.
    store.put(
        build_conversation_chunk_document(
            chunk=TranscriptChunk.from_text(
                chunk_id="chunk_2_overlap",
                session_id_hash=session_hash,
                provider="codex",
                project="neurons",
                turn_start_index=1,
                turn_end_index=1,
                text=_chunk_body(session_hash, 1, [("user", "again")]),
            )
        )
    )
    return store, session_hash


def test_dead_letter_ledger_records_reprocesses_and_resolves_only_on_graph_promotion(
    tmp_path,
) -> None:
    from agent_knowledge.llm_brain_core.pi_compact.dead_letter import (
        DEAD_LETTER_OUTCOME_CANDIDATE_RECOVERED,
        DeadLetterLedger,
        reprocess_dead_letter,
    )

    bad_store, bad_hash = _dead_letter_bad_store()
    selection = iter_eligible_session_candidates(
        bad_store, allowlist_session_hashes=[bad_hash], limit=10
    )
    assert len(selection.retry_later) == 1

    ledger = DeadLetterLedger(
        max_attempts=5, clock=lambda: "2026-12-14T00:00:00Z"
    )
    (entry,) = ledger.record(selection.retry_later)
    assert entry.attempt_count == 1
    assert entry.state == "quarantined"
    assert entry.ordinal_retry_attempts == 2
    assert entry.first_seen_at == entry.last_attempt_at == "2026-12-14T00:00:00Z"
    assert ledger.unresolved_session_hashes() == (bad_hash,)
    assert ledger.summary() == {
        "entries": 1,
        "quarantined": 1,
        "exhausted": 0,
        "resolved": 0,
        "unresolved_total": 1,
    }
    assert bad_hash not in repr(entry)

    still_bad = reprocess_dead_letter(
        bad_store, ledger, now="2026-12-14T01:00:00Z"
    )
    assert still_bad.candidates == ()
    assert still_bad.attempted_session_hashes == (bad_hash,)
    assert still_bad.recovered_session_hashes == ()
    assert ledger.get(bad_hash).attempt_count == 2
    assert ledger.unresolved_session_hashes() == (bad_hash,)

    good_store, good_hash = _store_with_session(label="mixed-v1-v2")
    assert good_hash == bad_hash
    recovered = reprocess_dead_letter(
        good_store, ledger, now="2026-12-14T02:00:00Z"
    )
    assert len(recovered.candidates) == 1
    assert recovered.recovered_session_hashes == (bad_hash,)
    entry = ledger.get(bad_hash)
    assert entry.attempt_count == 3
    assert entry.last_outcome == DEAD_LETTER_OUTCOME_CANDIDATE_RECOVERED
    # Candidate recovery alone never resolves the entry.
    assert ledger.unresolved_session_hashes() == (bad_hash,)
    assert ledger.mark_graph_promoted(()) == ()
    assert ledger.unresolved_session_hashes() == (bad_hash,)

    (resolved,) = ledger.mark_graph_promoted(
        [bad_hash], now="2026-12-14T03:00:00Z"
    )
    assert resolved.state == "resolved"
    assert resolved.resolved_at == "2026-12-14T03:00:00Z"
    assert ledger.unresolved_session_hashes() == ()
    assert ledger.eligible_entries() == ()

    path = tmp_path / "dead-letter.json"
    ledger.save(path)
    loaded = DeadLetterLedger.load(path, max_attempts=5)
    assert loaded.get(bad_hash).state == "resolved"
    assert loaded.unresolved_session_hashes() == ()
    assert loaded.summary()["resolved"] == 1


def test_dead_letter_attempt_cap_exhausts_and_blocks_further_reprocess() -> None:
    from agent_knowledge.llm_brain_core.pi_compact.couchdb_feed import FeedRetryLater
    from agent_knowledge.llm_brain_core.pi_compact.dead_letter import (
        DeadLetterLedger,
        reprocess_dead_letter,
    )

    bad_store, bad_hash = _dead_letter_bad_store()
    item = FeedRetryLater(
        session_id_hash=bad_hash,
        project="neurons",
        provider="codex",
        reason_code="role_structure_missing",
        detail_kind="feed_snapshot_ordinal_regressed",
        retry_attempts=2,
    )
    ledger = DeadLetterLedger(max_attempts=2)
    ledger.record([item])
    assert ledger.get(bad_hash).state == "quarantined"

    capped = reprocess_dead_letter(bad_store, ledger)
    assert capped.candidates == ()
    entry = ledger.get(bad_hash)
    assert entry.attempt_count == 2
    assert entry.state == "exhausted"
    assert entry.unresolved is True

    # At the cap the entry is never attempted again, even on a fixed store.
    good_store, _ = _store_with_session(label="mixed-v1-v2")
    blocked = reprocess_dead_letter(good_store, ledger)
    assert blocked.attempted_session_hashes == ()
    assert blocked.candidates == ()
    assert blocked.exhausted_session_hashes == (bad_hash,)
    assert ledger.get(bad_hash).attempt_count == 2
    assert ledger.unresolved_session_hashes() == (bad_hash,)


def test_dead_letter_never_records_or_reprocesses_terminal_exclusion_reasons() -> None:
    from agent_knowledge.llm_brain_core.pi_compact.couchdb_feed import FeedRetryLater
    from agent_knowledge.llm_brain_core.pi_compact.dead_letter import (
        DEAD_LETTER_OUTCOME_EXCLUDED,
        DeadLetterLedger,
    )

    session_hash = _hash("codex:terminal-ledger")
    ledger = DeadLetterLedger(max_attempts=5, clock=lambda: "2026-12-14T00:00:00Z")
    terminal_item = FeedRetryLater(
        session_id_hash=session_hash,
        project="neurons",
        provider="codex",
        reason_code=EXCLUSION_NO_USER_TURN,
        detail_kind="",
        retry_attempts=0,
    )
    assert ledger.record([terminal_item]) == ()
    assert ledger.unresolved_entries() == ()

    retry_item = FeedRetryLater(
        session_id_hash=session_hash,
        project="neurons",
        provider="codex",
        reason_code="feed_snapshot_ordinal_regressed",
        detail_kind="feed_snapshot_ordinal_regressed",
        retry_attempts=2,
    )
    (entry,) = ledger.record([retry_item])
    assert ledger.eligible_entries() == (entry,)

    ledger.record_attempt(
        session_hash,
        outcome=DEAD_LETTER_OUTCOME_EXCLUDED,
        reason_code=EXCLUSION_NO_USER_TURN,
    )
    # Terminal exclusion: never selected for reprocess again, but the entry
    # stays visible (fail-closed) in the unresolved set.
    assert ledger.eligible_entries() == ()
    assert ledger.unresolved_session_hashes() == (session_hash,)


def test_completeness_reconciles_dead_letter_ledger_and_mismatch() -> None:
    from types import SimpleNamespace

    from agent_knowledge.llm_brain_core.pi_compact import completeness
    from agent_knowledge.llm_brain_core.pi_compact.dead_letter import (
        DeadLetterEntry,
        DeadLetterLedger,
    )
    from agent_knowledge.llm_brain_core.pi_compact.models import stable_pi_version_key

    s_complete = _hash("dl-complete")
    s_dl = _hash("dl-quarantined")
    version_key = stable_pi_version_key(
        completeness.DEFAULT_EXTRACTOR_VERSION,
        completeness.DEFAULT_PROMPT_VERSION,
    )

    class _Pg:
        def read_pi_version_snapshot(self, project):
            return SimpleNamespace(
                active_version_key=version_key, generation=1
            )

        def summarize_pi_session_completeness(self, project, **_k):
            return {
                sid: {
                    "committed_ops": 1,
                    "promoted_ops": 1,
                    "unpromoted_ops": 0,
                    "inflight_actions": 0,
                }
                for sid in (s_complete, s_dl)
            }

    class _Neo:
        def summarize_pi_session_completeness(self, project, **_k):
            return {
                sid: {
                    "promoted_ops": 1,
                    "staged_ops": 0,
                    "timeline_promoted": True,
                    "timeline_source_hash": "",
                }
                for sid in (s_complete, s_dl)
            }

    def _verify(**kwargs):
        return completeness.verify_pi_completeness(
            project="neurons",
            target_session_hashes=[s_complete, s_dl],
            pg=_Pg(),
            store=_Neo(),
            **kwargs,
        )

    # PG/Neo4j claim both promoted, but the ledger still holds s_dl unresolved.
    ledger = DeadLetterLedger(
        [DeadLetterEntry(session_id_hash=s_dl, state="quarantined")]
    )
    blocked = _verify(dead_letter_entries=ledger)
    assert blocked["complete"] is False
    assert blocked["counts"]["graph_promoted_complete"] == 1
    assert blocked["counts"]["dead_letter_unresolved"] == 1
    assert blocked["counts"]["retry_later"] == 1
    assert "dead_letter_sessions_remain" in blocked["reason_codes"]
    assert s_dl not in json.dumps(blocked, sort_keys=True)

    resolved = _verify(
        dead_letter_entries=[
            DeadLetterEntry(session_id_hash=s_dl, state="resolved")
        ]
    )
    assert resolved["complete"] is True
    assert resolved["counts"]["dead_letter_resolved"] == 1
    assert resolved["counts"]["dead_letter_unresolved"] == 0

    # Explicit retry_later input disagreeing with the ledger is a mismatch.
    mismatch = _verify(
        retry_later_session_hashes=[s_complete],
        dead_letter_entries=ledger.entries(),
    )
    assert mismatch["complete"] is False
    assert "dead_letter_ledger_mismatch" in mismatch["reason_codes"]


def test_backfill_dead_letter_records_and_reprocess_resolves_on_graph_promotion(
    tmp_path, monkeypatch
) -> None:
    from types import SimpleNamespace

    from agent_knowledge.llm_brain_core.pi_compact import couchdb_backfill
    from agent_knowledge.llm_brain_core.pi_compact.dead_letter import (
        DeadLetterLedger,
    )
    from agent_knowledge.llm_brain_core.pi_compact.models import stable_pi_version_key

    bad_store, bad_hash = _dead_letter_bad_store()
    good_store, good_hash = _store_with_session(label="mixed-v1-v2")
    assert good_hash == bad_hash
    version = stable_pi_version_key(
        couchdb_backfill.DEFAULT_EXTRACTOR_VERSION,
        couchdb_backfill.DEFAULT_PROMPT_VERSION,
    )

    class _FakePg:
        def read_pi_version_snapshot(self, project):
            return SimpleNamespace(
                project=project,
                active_version_key=version,
                write_version_key=version,
                generation=1,
            )

        def acquire_fenced_pi_lease(self, project, sid, *_a, **_k):
            return {"project": project, "session_id_hash": sid}

        def find_fenced_timeline_receipt(self, lease):
            return _hash("win"), _hash("op")

        def fenced_promoted_pi_support_ordinals(self, *_a, **_k):
            return {1, 2}

        def begin_fenced_pi_graph_action(self, *_a, phase="", action_id="", **_k):
            return {"phase": phase, "action_id": action_id}

        def finish_fenced_pi_graph_action(self, *_a, **_k):
            return None

    class _FakeTimelineStore:
        def reconcile_session_action(self, *_a, **_k):
            return True

        def session_timeline_is_current(self, *_a, **_k):
            return False

        def stage_session_timeline(self, *_a, **_k):
            pass

        def promote_session_timeline(self, *_a, **_k):
            pass

    monkeypatch.setattr(
        couchdb_backfill,
        "run_pi_window_pipeline",
        lambda **_k: {
            "status": "ok",
            "pg_committed": True,
            "promotion_stage": "graph_promoted",
            "counts": {"windows_promoted": 1, "windows_blocked": 0},
            "gaps": (),
            "skipped_operations": [],
        },
    )
    ledger_path = str(tmp_path / "dead-letter.json")

    first = couchdb_backfill.run_couchdb_pi_backfill(
        source_store=bad_store,
        pg=_FakePg(),
        store=_FakeTimelineStore(),
        client=object(),
        project="neurons",
        dead_letter_path=ledger_path,
    )
    assert first["dead_letter"]["unresolved_total"] == 1
    assert first["pi"]["session_counts"]["retry_later"] == 1
    assert bad_hash not in json.dumps(first, sort_keys=True)
    loaded = DeadLetterLedger.load(ledger_path)
    assert loaded.unresolved_session_hashes() == (bad_hash,)
    assert loaded.get(bad_hash).attempt_count == 1

    second = couchdb_backfill.run_couchdb_pi_backfill(
        source_store=good_store,
        pg=_FakePg(),
        store=_FakeTimelineStore(),
        client=object(),
        project="neurons",
        dead_letter_path=ledger_path,
        dead_letter_reprocess=True,
    )
    assert second["dead_letter"]["reprocess"] is True
    assert second["dead_letter"]["resolved"] == 1
    assert second["dead_letter"]["unresolved_total"] == 0
    assert second["pi"]["session_counts"]["graph_promoted"] == 1
    assert second["scheduler"]["cursor_advance"] == 0
    reloaded = DeadLetterLedger.load(ledger_path)
    assert reloaded.get(bad_hash).state == "resolved"
    assert reloaded.unresolved_session_hashes() == ()


def _dead_letter_fake_runtime(monkeypatch):
    """Fake PG/timeline store + graph-promoting pipeline (no live services)."""

    from types import SimpleNamespace

    from agent_knowledge.llm_brain_core.pi_compact import couchdb_backfill
    from agent_knowledge.llm_brain_core.pi_compact.models import stable_pi_version_key

    version = stable_pi_version_key(
        couchdb_backfill.DEFAULT_EXTRACTOR_VERSION,
        couchdb_backfill.DEFAULT_PROMPT_VERSION,
    )

    class _FakePg:
        def read_pi_version_snapshot(self, project):
            return SimpleNamespace(
                project=project,
                active_version_key=version,
                write_version_key=version,
                generation=1,
            )

        def acquire_fenced_pi_lease(self, project, sid, *_a, **_k):
            return {"project": project, "session_id_hash": sid}

        def find_fenced_timeline_receipt(self, lease):
            return _hash("win"), _hash("op")

        def fenced_promoted_pi_support_ordinals(self, *_a, **_k):
            return {1, 2}

        def begin_fenced_pi_graph_action(self, *_a, phase="", action_id="", **_k):
            return {"phase": phase, "action_id": action_id}

        def finish_fenced_pi_graph_action(self, *_a, **_k):
            return None

    class _FakeTimelineStore:
        def reconcile_session_action(self, *_a, **_k):
            return True

        def session_timeline_is_current(self, *_a, **_k):
            return False

        def stage_session_timeline(self, *_a, **_k):
            pass

        def promote_session_timeline(self, *_a, **_k):
            pass

    monkeypatch.setattr(
        couchdb_backfill,
        "run_pi_window_pipeline",
        lambda **_k: {
            "status": "ok",
            "pg_committed": True,
            "promotion_stage": "graph_promoted",
            "counts": {"windows_promoted": 1, "windows_blocked": 0},
            "gaps": (),
            "skipped_operations": [],
        },
    )
    return _FakePg(), _FakeTimelineStore()


def test_dead_letter_reprocess_max_items_bounds_attempts_per_run() -> None:
    from agent_knowledge.llm_brain_core.pi_compact.dead_letter import (
        DeadLetterEntry,
        DeadLetterLedger,
        normalize_dead_letter_auto_max_items,
        reprocess_dead_letter,
    )

    for invalid in (0, 101, True, "2"):
        with pytest.raises(ValueError):
            normalize_dead_letter_auto_max_items(invalid)  # type: ignore[arg-type]

    hashes = [_hash(f"auto-cap-{index}") for index in range(3)]
    ledger = DeadLetterLedger(
        [
            DeadLetterEntry(
                session_id_hash=session_hash,
                reason_code="role_structure_missing",
                attempt_count=1,
            )
            for session_hash in hashes
        ],
        max_attempts=3,
    )
    result = reprocess_dead_letter(InMemoryCouchDBSourceStore(), ledger, max_items=2)
    assert result.attempted_session_hashes == tuple(hashes[:2])
    assert ledger.get(hashes[0]).attempt_count == 2
    assert ledger.get(hashes[1]).attempt_count == 2
    # Outside the per-run bound: untouched, still eligible next run.
    untouched = ledger.get(hashes[2])
    assert untouched.attempt_count == 1
    assert untouched.state == "quarantined"
    assert untouched in ledger.eligible_entries()

    with pytest.raises(ValueError):
        reprocess_dead_letter(InMemoryCouchDBSourceStore(), ledger, max_items=0)


def test_backfill_dead_letter_auto_promotes_only_on_graph_promotion(
    tmp_path, monkeypatch
) -> None:
    from agent_knowledge.llm_brain_core.pi_compact import couchdb_backfill
    from agent_knowledge.llm_brain_core.pi_compact.dead_letter import (
        DeadLetterLedger,
    )

    pg, timeline_store = _dead_letter_fake_runtime(monkeypatch)
    bad_store, bad_hash = _dead_letter_bad_store()
    good_store, good_hash = _store_with_session(label="mixed-v1-v2")
    assert good_hash == bad_hash
    ledger_path = str(tmp_path / "dead-letter.json")

    # Auto without an explicit ledger path is fail-closed.
    with pytest.raises(ValueError, match="requires dead_letter_path"):
        couchdb_backfill.run_couchdb_pi_backfill(
            source_store=good_store,
            pg=pg,
            store=timeline_store,
            client=object(),
            dead_letter_auto=True,
        )

    first = couchdb_backfill.run_couchdb_pi_backfill(
        source_store=bad_store,
        pg=pg,
        store=timeline_store,
        client=object(),
        project="neurons",
        dead_letter_path=ledger_path,
    )
    assert first["dead_letter"]["auto"] is False
    assert first["dead_letter"]["auto_attempted"] == 0
    assert first["dead_letter_exhausted"] == 0
    # retry_later is recorded unresolved, never as success.
    assert first["pi"]["session_counts"]["retry_later"] == 1
    assert first["dead_letter"]["unresolved_total"] == 1

    second = couchdb_backfill.run_couchdb_pi_backfill(
        source_store=good_store,
        pg=pg,
        store=timeline_store,
        client=object(),
        project="neurons",
        dead_letter_path=ledger_path,
        dead_letter_auto=True,
        dead_letter_auto_max_items=10,
    )
    assert second["dead_letter"]["auto"] is True
    assert second["dead_letter"]["auto_attempted"] == 1
    assert second["dead_letter"]["auto_max_items"] == 10
    assert second["dead_letter"]["newly_exhausted"] == 0
    assert second["dead_letter_exhausted"] == 0
    assert second["dead_letter"]["resolved"] == 1
    assert second["pi"]["session_counts"]["graph_promoted"] == 1
    assert second["scheduler"]["cursor_advance"] == 0
    assert bad_hash not in json.dumps(second, sort_keys=True)
    reloaded = DeadLetterLedger.load(ledger_path)
    assert reloaded.get(bad_hash).state == "resolved"


def test_backfill_dead_letter_auto_exhaustion_event_and_cap(
    tmp_path, monkeypatch, caplog
) -> None:
    from agent_knowledge.llm_brain_core.pi_compact import couchdb_backfill
    from agent_knowledge.llm_brain_core.pi_compact.dead_letter import (
        DeadLetterLedger,
    )

    pg, timeline_store = _dead_letter_fake_runtime(monkeypatch)
    bad_store, bad_hash = _dead_letter_bad_store()
    ledger_path = str(tmp_path / "dead-letter.json")
    hook_lines: list[str] = []

    first = couchdb_backfill.run_couchdb_pi_backfill(
        source_store=bad_store,
        pg=pg,
        store=timeline_store,
        client=object(),
        project="neurons",
        dead_letter_path=ledger_path,
        dead_letter_max_attempts=2,
        dead_letter_exhausted_hook=hook_lines.append,
    )
    assert first["dead_letter_exhausted"] == 0
    assert first["dead_letter"]["newly_exhausted"] == 0
    assert hook_lines == []

    with caplog.at_level(logging.INFO):
        second = couchdb_backfill.run_couchdb_pi_backfill(
            source_store=bad_store,
            pg=pg,
            store=timeline_store,
            client=object(),
            project="neurons",
            dead_letter_path=ledger_path,
            dead_letter_max_attempts=2,
            dead_letter_auto=True,
            dead_letter_exhausted_hook=hook_lines.append,
        )
    assert second["dead_letter"]["auto_attempted"] == 1
    assert second["dead_letter"]["exhausted"] == 1
    assert second["dead_letter"]["newly_exhausted"] == 1
    assert second["dead_letter_exhausted"] == 1
    # The reprocess outcome is retry_later again: unresolved, not success.
    assert second["pi"]["session_counts"]["retry_later"] == 1
    assert second["dead_letter"]["unresolved_total"] == 1
    assert bad_hash not in json.dumps(second, sort_keys=True)

    # Exactly one count-only machine-readable event, via log and hook.
    assert len(hook_lines) == 1
    line = hook_lines[0]
    assert "\n" not in line.strip()
    assert bad_hash not in line
    event = json.loads(line)
    assert event["event"] == "pi_dead_letter_exhausted"
    assert event["state"] == "exhausted"
    assert event["count"] == 1
    assert sum(event["reason_codes"].values()) == 1
    assert bad_hash not in json.dumps(event["reason_codes"])
    assert any(record.getMessage() == line for record in caplog.records)

    loaded = DeadLetterLedger.load(ledger_path, max_attempts=2)
    assert loaded.get(bad_hash).state == "exhausted"
    assert loaded.get(bad_hash).attempt_count == 2

    # At the cap, auto attempts nothing again and emits no second event.
    third = couchdb_backfill.run_couchdb_pi_backfill(
        source_store=bad_store,
        pg=pg,
        store=timeline_store,
        client=object(),
        project="neurons",
        dead_letter_path=ledger_path,
        dead_letter_max_attempts=2,
        dead_letter_auto=True,
        dead_letter_exhausted_hook=hook_lines.append,
    )
    assert third["dead_letter"]["auto_attempted"] == 0
    assert third["dead_letter"]["newly_exhausted"] == 0
    assert third["dead_letter_exhausted"] == 1
    assert len(hook_lines) == 1


def test_backfill_dead_letter_corrupt_ledger_fails_closed(tmp_path, monkeypatch) -> None:
    from agent_knowledge.llm_brain_core.pi_compact import couchdb_backfill

    pg, timeline_store = _dead_letter_fake_runtime(monkeypatch)

    class _NoTouchStore:
        def __getattr__(self, _name):
            raise AssertionError("source store must not be touched")

    valid_entry = {"session_id_hash": _hash("corrupt-dup"), "attempt_count": 1}
    cases = [
        ("{not json", "unreadable"),
        (
            json.dumps(
                {
                    "schema_version": "neuron_pi_dead_letter.v1",
                    "entries": [{"session_id_hash": "bad"}],
                }
            ),
            "entry invalid",
        ),
        (
            json.dumps(
                {
                    "schema_version": "neuron_pi_dead_letter.v1",
                    "entries": [valid_entry, valid_entry],
                }
            ),
            "entry invalid",
        ),
        (
            json.dumps({"schema_version": "neuron_pi_dead_letter.v9", "entries": []}),
            "shape invalid",
        ),
        (
            json.dumps(
                {"schema_version": "neuron_pi_dead_letter.v1", "entries": "nope"}
            ),
            "shape invalid",
        ),
    ]
    for index, (content, message) in enumerate(cases):
        path = tmp_path / f"corrupt-{index}.json"
        path.write_text(content, encoding="utf-8")
        with pytest.raises(ValueError, match=message):
            couchdb_backfill.run_couchdb_pi_backfill(
                source_store=_NoTouchStore(),
                pg=pg,
                store=timeline_store,
                client=object(),
                dead_letter_path=str(path),
                dead_letter_auto=True,
            )


def test_backfill_pi_scan_index_passthrough_dry_run_matches_legacy() -> None:
    from agent_knowledge.llm_brain_core.pi_compact import couchdb_backfill

    store, _hashes = _indexed_fixture(
        [
            {"project": "neurons", "label": "bf-idx-a"},
            {"project": "neurons", "label": "bf-idx-b"},
        ]
    )
    legacy = couchdb_backfill.run_couchdb_pi_backfill(
        source_store=store,
        pg=None,
        store=None,
        client=None,
        dry_run_select=True,
        pi_scan_index=False,
        project="neurons",
    )
    indexed_store = _IndexedScanStore(store)
    indexed = couchdb_backfill.run_couchdb_pi_backfill(
        source_store=indexed_store,
        pg=None,
        store=None,
        client=None,
        dry_run_select=True,
        pi_scan_index=True,
        project="neurons",
    )
    assert indexed["selection"]["selection_digest"] == legacy["selection"][
        "selection_digest"
    ]
    assert indexed["selection"]["next_cursor"] == legacy["selection"]["next_cursor"]
    assert indexed_store.legacy_calls == 0
    assert len(indexed_store.explain_calls) == 1
    call = indexed_store.iter_calls[0]
    assert call["use_index"] == ["_design/pi_scan", "pi_scan_session"]
    assert call["allow_fallback"] is False
    assert "pi_scan_project_key" in call["fields"]

# --- Pi _all_docs _id-range enumeration path -------------------------------

import copy
from urllib.error import URLError

from agent_knowledge.couchdb_source.couchdb_http_store import CouchDBError
from agent_knowledge.couchdb_source.source_store import SourceStoreResponseTooLarge
from agent_knowledge.llm_brain_core.pi_compact.couchdb_feed import (
    PI_ALLDOCS_CONFIG_CONFLICT,
    PI_ALLDOCS_DOC_MISMATCH,
    PI_ALLDOCS_ENUM_ENABLED_ENV,
    PI_ALLDOCS_ORDER_VIOLATION,
    PI_ALLDOCS_SESSION_ID_PREFIX,
    PI_ALLDOCS_UNAVAILABLE,
    iter_alldocs_range_ids,
)


def _merge_alldocs_session(
    destination: InMemoryCouchDBSourceStore,
    *,
    label: str,
    project: str = "neurons",
    provider: str = "codex",
    source_status: str = "source_locator_private_spool_only",
    doc_suffix: str = "",
) -> tuple[str, str]:
    source, session_hash = _store_with_session(
        label=label,
        project=project,
        provider=provider,
        source_status=source_status,
    )
    docs = copy.deepcopy(source._docs)
    session_id = next(
        doc_id
        for doc_id, doc in docs.items()
        if doc.get("doc_type") == SourceDocType.TRANSCRIPT_SESSION
    )
    if doc_suffix:
        replacement_id = f"{PI_ALLDOCS_SESSION_ID_PREFIX}{doc_suffix}"
        session_doc = docs.pop(session_id)
        session_doc["_id"] = replacement_id
        docs[replacement_id] = session_doc
        session_id = replacement_id
    destination._docs.update(docs)
    return session_hash, session_id


class _AllDocsTrackingStore:
    def __init__(self, inner: InMemoryCouchDBSourceStore) -> None:
        self._inner = inner
        self.range_calls: list[dict] = []
        self.get_ids: list[str] = []
        self.bounded_get_ids: list[str] = []
        self.legacy_scan_calls = 0

    def list_all_docs_range(self, **kwargs):
        self.range_calls.append(dict(kwargs))
        return self._inner.list_all_docs_range(**kwargs)

    def get(self, doc_id: str):
        self.get_ids.append(doc_id)
        return self._inner.get(doc_id)

    def get_bounded(self, doc_id: str, *, max_response_bytes: int):
        self.bounded_get_ids.append(doc_id)
        return self._inner.get_bounded(doc_id, max_response_bytes=max_response_bytes)

    def iter_by_type(self, doc_type, **kwargs):
        self.legacy_scan_calls += 1
        return self._inner.iter_by_type(doc_type, **kwargs)

    def __getattr__(self, name):
        return getattr(self._inner, name)


def test_alldocs_cursor_resume_survives_deleted_cursor_id_and_token_repr_is_safe() -> None:
    store = InMemoryCouchDBSourceStore()
    hashes: list[str] = []
    doc_ids: list[str] = []
    for index in range(3):
        session_hash, doc_id = _merge_alldocs_session(store, label=f"ald-resume-{index}")
        hashes.append(session_hash)
        doc_ids.append(doc_id)

    first = iter_eligible_session_candidates(
        store,
        limit=1,
        pi_alldocs_enum=True,
        alldocs_page_size=1,
    )
    assert len(first.candidates) == 1
    assert first.next_cursor.is_doc_id_cursor
    first_doc_id = first.next_cursor.doc_id
    assert first_doc_id in doc_ids
    token = first.next_cursor.token()
    assert FeedCursor.from_token(token) == first.next_cursor
    assert FeedCursor.from_token(token).is_doc_id_cursor
    cursor_repr = repr(first.next_cursor)
    assert first_doc_id not in cursor_repr
    assert first.candidates[0].session_id_hash not in cursor_repr

    assert store.delete(first_doc_id) is True
    resumed = iter_eligible_session_candidates(
        store,
        limit=2,
        scan_limit=2,
        cursor=token,
        pi_alldocs_enum=True,
        alldocs_page_size=1,
    )

    resumed_hashes = [item.session_id_hash for item in resumed.candidates]
    assert len(resumed_hashes) == 2
    assert first.candidates[0].session_id_hash not in resumed_hashes
    assert len(set(resumed_hashes)) == 2
    assert resumed.next_cursor.doc_id > first_doc_id
    final = iter_eligible_session_candidates(
        store,
        limit=2,
        cursor=resumed.next_cursor.token(),
        pi_alldocs_enum=True,
        alldocs_page_size=1,
    )
    assert final.candidates == ()
    assert final.next_cursor.doc_id >= resumed.next_cursor.doc_id


def test_alldocs_concurrent_insert_delete_update_between_pages_has_no_duplicates() -> None:
    class ConcurrentStore(_AllDocsTrackingStore):
        def __init__(self, inner: InMemoryCouchDBSourceStore) -> None:
            super().__init__(inner)
            self.inserted_hash = ""
            self.inserted_doc_id = ""
            self.deleted_doc_id = ""
            self.deleted_hash = ""
            self.updated_doc_id = ""
            self._mutated = False

        def list_all_docs_range(self, **kwargs):
            rows = super().list_all_docs_range(**kwargs)
            if not self._mutated and rows:
                self._mutated = True
                ordered_ids = sorted(
                    doc_id
                    for doc_id, doc in self._inner._docs.items()
                    if doc.get("doc_type") == SourceDocType.TRANSCRIPT_SESSION
                )
                first_page_last = str(rows[-1]["id"])
                remaining = [doc_id for doc_id in ordered_ids if doc_id > first_page_last]
                if len(remaining) >= 2:
                    self.deleted_doc_id = remaining[0]
                    self.deleted_hash = str(
                        self._inner._docs[self.deleted_doc_id].get("session_id_hash") or ""
                    )
                    self.updated_doc_id = remaining[1]
                    self._inner.delete(self.deleted_doc_id)
                    self._inner._docs[self.updated_doc_id]["observed_at_end"] = (
                        "2026-01-01T00:11:00Z"
                    )
                inserted_hash, inserted_id = _merge_alldocs_session(
                    self._inner,
                    label="ald-concurrent-inserted",
                    doc_suffix=str(rows[-1]["id"]).removeprefix(
                        PI_ALLDOCS_SESSION_ID_PREFIX
                    )
                    + "zz",
                )
                self.inserted_hash = inserted_hash
                self.inserted_doc_id = inserted_id
            return rows

    base = InMemoryCouchDBSourceStore()
    original_hashes: list[str] = []
    for index in range(4):
        session_hash, _doc_id = _merge_alldocs_session(base, label=f"ald-concurrent-{index}")
        original_hashes.append(session_hash)
    store = ConcurrentStore(base)

    selection = iter_eligible_session_candidates(
        store,
        limit=10,
        pi_alldocs_enum=True,
        alldocs_page_size=1,
    )

    selected_hashes = [item.session_id_hash for item in selection.candidates]
    assert len(selected_hashes) == len(set(selected_hashes))
    assert store.inserted_hash in selected_hashes
    assert store.deleted_hash
    assert store.deleted_hash not in selected_hashes
    live_expected = {
        session_hash
        for session_hash in original_hashes
        if any(
            doc.get("doc_type") == SourceDocType.TRANSCRIPT_SESSION
            and doc.get("session_id_hash") == session_hash
            for doc in store._inner._docs.values()
        )
    }
    assert live_expected | {store.inserted_hash} == set(selected_hashes)
    assert store.updated_doc_id in {
        item.session_doc_id for item in selection.candidates
    }
    assert len(store.range_calls) >= 2


def test_alldocs_doc_type_filtering_and_bounded_fetch_never_reads_excluded_ids() -> None:
    base = InMemoryCouchDBSourceStore()
    eligible_hash, eligible_id = _merge_alldocs_session(base, label="ald-filter-eligible")
    canonical_doc = base._docs[eligible_id]
    excluded_ids = {
        "chunk": "conversation_chunk:outside-range",
        "tool": "tool_evidence_bundle:outside-range",
        "coverage": "coverage_manifest:outside-range",
        "projection": "projection_state:outside-range",
        "design": "_design/pi_scan",
        "tombstone": f"{PI_ALLDOCS_SESSION_ID_PREFIX}aaaa-tombstone",
        "snapshot": f"{PI_ALLDOCS_SESSION_ID_PREFIX}snapshot:aaaa",
        "current": f"{PI_ALLDOCS_SESSION_ID_PREFIX}current:aaaa",
        "rogue": f"{PI_ALLDOCS_SESSION_ID_PREFIX}zzzz-rogue",
    }
    base._docs[excluded_ids["chunk"]] = {
        "_id": excluded_ids["chunk"],
        "_rev": "1-x",
        "doc_type": SourceDocType.CONVERSATION_CHUNK,
    }
    for key, doc_type in (
        ("tool", SourceDocType.TOOL_EVIDENCE_BUNDLE),
        ("coverage", SourceDocType.COVERAGE_MANIFEST),
        ("projection", SourceDocType.PROJECTION_STATE),
    ):
        base._docs[excluded_ids[key]] = {
            "_id": excluded_ids[key],
            "_rev": "1-x",
            "doc_type": doc_type,
        }
    base._docs[excluded_ids["design"]] = {"_id": excluded_ids["design"], "_rev": "1-x"}
    base._docs[excluded_ids["tombstone"]] = {
        "_id": excluded_ids["tombstone"],
        "_rev": "1-x",
        "_deleted": True,
    }
    for key in ("snapshot", "current"):
        doc = copy.deepcopy(canonical_doc)
        doc["_id"] = excluded_ids[key]
        doc["source_snapshot_schema_version"] = "source_snapshot.v1"
        base._docs[excluded_ids[key]] = doc
    rogue = copy.deepcopy(canonical_doc)
    rogue["_id"] = excluded_ids["rogue"]
    rogue["doc_type"] = SourceDocType.COVERAGE_MANIFEST
    base._docs[excluded_ids["rogue"]] = rogue
    store = _AllDocsTrackingStore(base)

    selection = iter_eligible_session_candidates(
        store,
        limit=10,
        pi_alldocs_enum=True,
        alldocs_page_size=2,
    )

    assert [item.session_id_hash for item in selection.candidates] == [eligible_hash]
    fetched_ids = set(store.get_ids) | set(store.bounded_get_ids)
    assert eligible_id in fetched_ids
    metadata_skipped_ids = set(excluded_ids.values()) - {excluded_ids["rogue"]}
    assert not metadata_skipped_ids & fetched_ids
    assert all(call.get("include_docs") is not True for call in store.range_calls)

    unfiltered = list(
        iter_alldocs_range_ids(
            base,
            startkey="",
            endkey="",
            page_size=20,
        )
    )
    assert unfiltered == sorted([eligible_id, excluded_ids["rogue"]])


class _AllDocsRowsStore:
    def __init__(self, pages=(), *, error: BaseException | None = None) -> None:
        self.pages = list(pages)
        self.error = error
        self.calls: list[dict] = []

    def list_all_docs_range(self, **kwargs):
        self.calls.append(dict(kwargs))
        if self.error is not None:
            raise self.error
        if not self.pages:
            return []
        return self.pages.pop(0)


def _row(doc_id: str, *, deleted: bool = False, rev: object = "1-abc") -> dict:
    return {"id": doc_id, "key": doc_id, "rev": rev, "deleted": deleted}


@pytest.mark.parametrize(
    "pages,reason,detail",
    (
        (
            [[_row("transcript_session:b"), _row("transcript_session:a")]],
            PI_ALLDOCS_ORDER_VIOLATION,
            "feed_alldocs_order_violation",
        ),
        (
            [[_row("transcript_session:a"), _row("transcript_session:a")]],
            PI_ALLDOCS_ORDER_VIOLATION,
            "feed_alldocs_order_violation",
        ),
        (
            [[{"id": "transcript_session:a", "key": "transcript_session:b", "rev": "1-a", "deleted": False}]],
            PI_ALLDOCS_UNAVAILABLE,
            "feed_alldocs_row_invalid",
        ),
        (
            [[{"id": "transcript_session:a", "key": "transcript_session:a", "rev": "1-a", "deleted": "no"}]],
            PI_ALLDOCS_UNAVAILABLE,
            "feed_alldocs_row_invalid",
        ),
    ),
)
def test_iter_alldocs_range_ids_fails_closed_on_bad_row_order_and_shape(
    pages, reason, detail
) -> None:
    store = _AllDocsRowsStore(pages)
    with pytest.raises(CouchFeedError) as excinfo:
        list(iter_alldocs_range_ids(store, page_size=2))
    assert excinfo.value.reason_code == reason
    assert excinfo.value.detail_kind == detail
    assert "transcript_session:" not in str(excinfo.value)


def test_iter_alldocs_range_ids_detects_range_violation_and_page_overflow() -> None:
    store = _AllDocsRowsStore([[_row("transcript_session:a")]])
    with pytest.raises(CouchFeedError) as range_exc:
        list(
            iter_alldocs_range_ids(
                store,
                startkey="transcript_session:m",
                endkey="transcript_session:z",
                page_size=2,
            )
        )
    assert range_exc.value.reason_code == PI_ALLDOCS_ORDER_VIOLATION
    assert range_exc.value.detail_kind == "feed_alldocs_range_violation"

    overflowing = _AllDocsRowsStore(
        [[_row("transcript_session:a"), _row("transcript_session:b"), _row("transcript_session:c")]]
    )
    with pytest.raises(CouchFeedError) as overflow_exc:
        list(iter_alldocs_range_ids(overflowing, page_size=2))
    assert overflow_exc.value.reason_code == PI_ALLDOCS_UNAVAILABLE
    assert overflow_exc.value.detail_kind == "feed_alldocs_page_overflow"
    assert overflow_exc.value.expected_count == 2
    assert overflow_exc.value.actual_count == 3


@pytest.mark.parametrize(
    "error,detail",
    (
        (CouchDBError("synthetic", status_code=403), "feed_http_4xx"),
        (CouchDBError("synthetic", status_code=500), "feed_http_5xx"),
        (TimeoutError("synthetic private detail"), "feed_timeout"),
        (URLError(TimeoutError("synthetic private detail")), "feed_timeout"),
        (URLError("synthetic private detail"), "feed_transport_error"),
        (SourceStoreResponseTooLarge("synthetic private detail"), "feed_response_too_large"),
        (RuntimeError("synthetic private detail"), "feed_store_error"),
    ),
)
def test_alldocs_store_errors_are_classified_without_leaking_messages(error, detail) -> None:
    store = _AllDocsRowsStore(error=error)
    with pytest.raises(CouchFeedError) as excinfo:
        list(iter_alldocs_range_ids(store, page_size=2))
    assert excinfo.value.reason_code == PI_ALLDOCS_UNAVAILABLE
    assert excinfo.value.detail_kind == detail
    assert "synthetic private detail" not in str(excinfo.value)


def test_alldocs_scan_limit_marks_truncation_and_resumes_without_replaying() -> None:
    store = InMemoryCouchDBSourceStore()
    for index in range(4):
        _merge_alldocs_session(store, label=f"ald-scan-cap-{index}")

    first = iter_eligible_session_candidates(
        store,
        limit=10,
        scan_limit=2,
        pi_alldocs_enum=True,
        alldocs_page_size=1,
    )
    assert len(first.candidates) == 2
    assert first.scanned_sessions == 2
    assert first.scan_truncated is True
    assert first.truncated is True

    resumed = iter_eligible_session_candidates(
        store,
        limit=10,
        cursor=first.next_cursor.token(),
        pi_alldocs_enum=True,
        alldocs_page_size=1,
    )
    assert len(resumed.candidates) == 2
    assert not set(item.session_id_hash for item in first.candidates) & set(
        item.session_id_hash for item in resumed.candidates
    )
    assert resumed.scan_truncated is False


@pytest.mark.parametrize("bad_page_size", (True, 0, -1, 10001, 1.5, "2"))
def test_alldocs_invalid_page_size_fails_before_enumeration(bad_page_size) -> None:
    store = _AllDocsTrackingStore(InMemoryCouchDBSourceStore())
    with pytest.raises(CouchFeedError) as excinfo:
        iter_eligible_session_candidates(
            store,
            pi_alldocs_enum=True,
            alldocs_page_size=bad_page_size,
        )
    assert excinfo.value.reason_code == PI_ALLDOCS_UNAVAILABLE
    assert excinfo.value.detail_kind == "feed_selector_invalid"
    assert store.range_calls == []


def test_alldocs_missing_method_fails_closed_without_legacy_scan_fallback() -> None:
    class MissingAllDocs:
        def __init__(self) -> None:
            self.legacy_calls = 0

        def iter_by_type(self, *_args, **_kwargs):
            self.legacy_calls += 1
            return iter(())

    store = MissingAllDocs()
    with pytest.raises(CouchFeedError) as excinfo:
        iter_eligible_session_candidates(store, pi_alldocs_enum=True)
    assert excinfo.value.reason_code == PI_ALLDOCS_UNAVAILABLE
    assert excinfo.value.detail_kind == "feed_alldocs_method_missing"
    assert store.legacy_calls == 0


def test_alldocs_exact_get_id_mismatch_is_doc_mismatch() -> None:
    store, _session_hash = _store_with_session(label="ald-id-mismatch")
    doc_id = next(
        key
        for key, doc in store._docs.items()
        if doc.get("doc_type") == SourceDocType.TRANSCRIPT_SESSION
    )
    store._docs[doc_id]["_id"] = f"{PI_ALLDOCS_SESSION_ID_PREFIX}different"

    with pytest.raises(CouchFeedError) as excinfo:
        iter_eligible_session_candidates(store, pi_alldocs_enum=True)
    assert excinfo.value.reason_code == PI_ALLDOCS_DOC_MISMATCH
    assert excinfo.value.detail_kind == "feed_alldocs_doc_id_mismatch"
    assert "different" not in str(excinfo.value)


def test_alldocs_config_conflict_and_cursor_mode_mismatch_fail_closed() -> None:
    store, session_hash = _store_with_session(label="ald-mode")
    v2_cursor = FeedCursor.from_scan_position("neurons", session_hash)
    with pytest.raises(CouchFeedError) as conflict:
        iter_eligible_session_candidates(
            store,
            pi_alldocs_enum=True,
            pi_scan_index=True,
        )
    assert conflict.value.reason_code == PI_ALLDOCS_CONFIG_CONFLICT

    with pytest.raises(CouchFeedError) as wrong_v2:
        iter_eligible_session_candidates(
            store,
            cursor=v2_cursor,
            pi_alldocs_enum=True,
        )
    assert wrong_v2.value.reason_code == "pi_cursor_invalid"
    assert wrong_v2.value.detail_kind == "feed_cursor_mode_mismatch"

    doc_cursor = FeedCursor.from_doc_id(f"{PI_ALLDOCS_SESSION_ID_PREFIX}abcdef")
    with pytest.raises(CouchFeedError) as wrong_doc:
        iter_eligible_session_candidates(store, cursor=doc_cursor)
    assert wrong_doc.value.reason_code == "pi_cursor_invalid"
    assert wrong_doc.value.detail_kind == "feed_cursor_mode_mismatch"

    with pytest.raises(CouchFeedError) as wrong_prefix:
        iter_eligible_session_candidates(
            store,
            cursor=FeedCursor.from_doc_id("other_type:abcdef"),
            pi_alldocs_enum=True,
        )
    assert wrong_prefix.value.detail_kind == "feed_cursor_key_invalid"


def test_alldocs_env_flag_param_override_and_allowlist_exact_path(monkeypatch) -> None:
    base, session_hash = _store_with_session(label="ald-env")
    store = _AllDocsTrackingStore(base)
    monkeypatch.setenv(PI_ALLDOCS_ENUM_ENABLED_ENV, "1")

    enabled = iter_eligible_session_candidates(store, limit=1)
    assert len(enabled.candidates) == 1
    assert store.range_calls

    store.range_calls.clear()
    disabled = iter_eligible_session_candidates(store, limit=1, pi_alldocs_enum=False)
    assert len(disabled.candidates) == 1
    assert store.range_calls == []

    store.range_calls.clear()
    allowlisted = iter_eligible_session_candidates(
        store,
        limit=1,
        allowlist_session_hashes=[session_hash],
    )
    assert len(allowlisted.candidates) == 1
    assert allowlisted.next_cursor.is_doc_id_cursor
    assert allowlisted.next_cursor.doc_id == session_doc_id(session_hash)
    hash_hex = session_hash.split(":", 1)[1]
    assert [
        (call["startkey"], call["endkey"]) for call in store.range_calls
    ] == [
        (f"transcript_session:{hash_hex}", f"transcript_session:{hash_hex}"),
        (f"conversation_chunk:{hash_hex}:", f"conversation_chunk:{hash_hex}:\ufff0"),
        (f"tool_evidence_bundle:{hash_hex}:", f"tool_evidence_bundle:{hash_hex}:\ufff0"),
    ]

    store.range_calls.clear()
    allowlisted_disabled = iter_eligible_session_candidates(
        store,
        limit=1,
        allowlist_session_hashes=[session_hash],
        pi_alldocs_enum=False,
    )
    assert len(allowlisted_disabled.candidates) == 1
    assert not allowlisted_disabled.next_cursor.is_doc_id_cursor
    assert store.range_calls == []


def test_alldocs_terminal_exclusion_advances_and_nonterminal_barrier_holds_cursor() -> None:
    terminal_only = InMemoryCouchDBSourceStore()
    _terminal_hash, terminal_doc_id = _merge_alldocs_session(
        terminal_only,
        label="ald-terminal-only",
        source_status="abandoned",
        doc_suffix="aaaa0000",
    )
    terminal_selection = iter_eligible_session_candidates(
        terminal_only,
        pi_alldocs_enum=True,
    )
    assert terminal_selection.candidates == ()
    assert terminal_selection.next_cursor.doc_id == terminal_doc_id
    assert dict(terminal_selection.exclusion_reason_counts)[EXCLUSION_STATUS] == 1

    mixed = InMemoryCouchDBSourceStore()
    _terminal_hash, terminal_doc_id = _merge_alldocs_session(
        mixed,
        label="ald-terminal-before-barrier",
        source_status="abandoned",
        doc_suffix="aaaa0000",
    )
    _barrier_hash, barrier_doc_id = _merge_alldocs_session(
        mixed,
        label="ald-provider-barrier",
        provider="",
        doc_suffix="bbbb0000",
    )
    selection = iter_eligible_session_candidates(
        mixed,
        pi_alldocs_enum=True,
    )
    assert selection.scan_barrier is True
    assert selection.scan_barrier_reason_code == EXCLUSION_PROVIDER_MISSING
    assert selection.next_cursor.doc_id == terminal_doc_id
    assert selection.next_cursor.doc_id < barrier_doc_id


def test_alldocs_ordinal_anomaly_quarantines_retry_later_and_holds_doc_cursor(monkeypatch) -> None:
    from agent_knowledge.llm_brain_core.pi_compact import couchdb_feed

    store = InMemoryCouchDBSourceStore()
    _valid_hash, valid_doc_id = _merge_alldocs_session(
        store,
        label="ald-before-ordinal",
        doc_suffix="aaaa0000",
    )
    _bad_hash, bad_doc_id = _merge_alldocs_session(
        store,
        label="ald-ordinal-anomaly",
        doc_suffix="bbbb0000",
    )

    original_resolve = couchdb_feed._resolve_and_parse_session

    def _raise_ordinal(*args, **kwargs):
        if kwargs.get("session_hash") == _bad_hash:
            raise CouchFeedError(
                "role_structure_missing",
                detail_kind="feed_snapshot_ordinal_duplicate",
                expected_count=3,
                actual_count=1,
            )
        return original_resolve(*args, **kwargs)

    monkeypatch.setattr(couchdb_feed, "_resolve_and_parse_session", _raise_ordinal)
    selection = iter_eligible_session_candidates(
        store,
        pi_alldocs_enum=True,
    )
    assert len(selection.candidates) == 1
    assert len(selection.retry_later) == 1
    assert selection.retry_later[0].session_id_hash == _bad_hash
    assert selection.truncated is True
    assert selection.next_cursor.doc_id == valid_doc_id
    assert selection.next_cursor.doc_id < bad_doc_id

def test_mixed_v1_then_v2_contiguous_chunks_parse_in_alldocs_mode() -> None:
    store = InMemoryCouchDBSourceStore()
    session_hash = _hash("codex:ald-mixed-v1-v2")
    store.put(
        build_transcript_session_document(
            session=TranscriptSession(
                session_id_hash=session_hash,
                provider="codex",
                project="neurons",
                started_at="2026-01-01T00:00:00Z",
                ended_at="2026-01-01T00:10:00Z",
                source_locator_hash=_hash("/private/ald-mixed.jsonl"),
            )
        )
    )
    store.put(
        _build_chunk_doc(
            session_hash=session_hash,
            chunk_id="chunk_1_v1",
            turn_start=1,
            turn_end=2,
            turns=[("user", "u1"), ("assistant", "a2")],
        )
    )
    v2_records = "\n".join(
        json.dumps(
            {
                "type": "response_item",
                "timestamp": "2026-01-01T00:01:00Z",
                "payload": {
                    "type": "message",
                    "role": role,
                    "content": [{"type": "input_text", "text": text}],
                },
            }
        )
        for role, text in (("user", "u3"), ("assistant", "a4"))
    )
    v2_body = (
        "---\n"
        "schema_version: agent_knowledge_document.v2\n"
        "result_type: conversation_chunk\n"
        "turn_start_index: 3\n"
        "turn_end_index: 4\n"
        "part_index: 1\n"
        "part_count: 1\n"
        "---\n"
        "# Conversation Chunk\n"
        "## Transcript\n"
        f"{v2_records}\n"
    )
    store.put(
        build_conversation_chunk_document(
            chunk=TranscriptChunk.from_text(
                chunk_id="chunk_2_v2",
                session_id_hash=session_hash,
                provider="codex",
                project="neurons",
                turn_start_index=3,
                turn_end_index=4,
                text=v2_body,
            )
        )
    )

    selection = iter_eligible_session_candidates(
        store,
        allowlist_session_hashes=[session_hash],
        limit=10,
        pi_alldocs_enum=True,
    )

    assert selection.retry_later == ()
    assert len(selection.candidates) == 1
    assert [turn.ordinal for turn in selection.candidates[0].turns] == [1, 2, 3, 4]


def _torn_alldocs_store(*, always_stale: bool):
    """Alldocs store whose chunk_2 first fetch returns a stale overlapping revision."""

    base = InMemoryCouchDBSourceStore()
    session_hash = _hash("codex:ald-torn-read")
    session_hex = session_hash.split(":", 1)[1]
    base.put(
        build_transcript_session_document(
            session=TranscriptSession(
                session_id_hash=session_hash,
                provider="codex",
                project="neurons",
                started_at="2026-01-01T00:00:00Z",
                ended_at="2026-01-01T00:10:00Z",
                source_locator_hash=_hash("/private/ald-torn.jsonl"),
            )
        )
    )
    base.put(
        _build_chunk_doc(
            session_hash=session_hash,
            chunk_id="chunk_1",
            turn_start=1,
            turn_end=2,
            turns=[("user", "u1"), ("assistant", "a2")],
        )
    )
    base.put(
        _build_chunk_doc(
            session_hash=session_hash,
            chunk_id="chunk_2",
            turn_start=3,
            turn_end=4,
            turns=[("user", "u3"), ("assistant", "a4")],
        )
    )
    chunk2_id = f"conversation_chunk:{session_hex}:chunk_2"
    stale_body = _chunk_body(
        session_hash, 1, [("user", "stale-u1"), ("assistant", "stale-a2")]
    )

    class _TornStore(_AllDocsTrackingStore):
        def __init__(self, inner: InMemoryCouchDBSourceStore) -> None:
            super().__init__(inner)
            self.chunk2_fetches = 0

        def get(self, doc_id: str):
            doc = self._inner.get(doc_id)
            if doc_id == chunk2_id:
                self.chunk2_fetches += 1
                if always_stale or self.chunk2_fetches == 1:
                    stale = dict(doc)
                    stale["body"] = stale_body
                    stale["turn_start_index"] = 1
                    stale["turn_end_index"] = 2
                    stale["content_hash"] = sha256_hash(stale_body)
                    return stale
            return doc

        def get_many(self, doc_ids, **_kwargs):
            return {doc_id: self.get(doc_id) for doc_id in doc_ids}

    return _TornStore(base), session_hash


def test_alldocs_torn_read_ordinal_anomaly_retries_and_recovers() -> None:
    store, session_hash = _torn_alldocs_store(always_stale=False)

    selection = iter_eligible_session_candidates(
        store,
        allowlist_session_hashes=[session_hash],
        limit=10,
        pi_alldocs_enum=True,
        ordinal_retry_limit=2,
    )

    assert selection.retry_later == ()
    assert len(selection.candidates) == 1
    assert [turn.ordinal for turn in selection.candidates[0].turns] == [1, 2, 3, 4]
    assert selection.ordinal_retry_recoveries == 1
    assert store.chunk2_fetches == 2


def test_alldocs_ordinal_anomaly_exhausts_bounded_retries_and_quarantines_retry_later() -> None:
    store, session_hash = _torn_alldocs_store(always_stale=True)

    selection = iter_eligible_session_candidates(
        store,
        allowlist_session_hashes=[session_hash],
        limit=10,
        pi_alldocs_enum=True,
        ordinal_retry_limit=2,
    )

    assert selection.candidates == ()
    assert len(selection.retry_later) == 1
    item = selection.retry_later[0]
    assert item.session_id_hash == session_hash
    assert item.detail_kind == "feed_snapshot_ordinal_regressed"
    assert item.expected_count == 4
    assert item.actual_count == 2
    assert item.retry_attempts == 2
    # Bounded: one fetch per attempt (initial + 2 retries), never skipped.
    assert store.chunk2_fetches == 3


def test_alldocs_backfill_passthrough_dry_run_uses_doc_id_cursor() -> None:
    from agent_knowledge.llm_brain_core.pi_compact import couchdb_backfill

    store, _session_hash = _store_with_session(label="ald-backfill-dry")
    report = couchdb_backfill.run_couchdb_pi_backfill(
        source_store=store,
        pg=None,
        store=None,
        client=None,
        dry_run_select=True,
        pi_alldocs_enum=True,
        project="neurons",
    )
    assert report["status"] == "ok"
    token = report["selection"]["next_cursor"]
    cursor = FeedCursor.from_token(token)
    assert cursor.is_doc_id_cursor
    assert cursor.doc_id.startswith(PI_ALLDOCS_SESSION_ID_PREFIX)
    assert report["selection"]["eligible_sessions"] == 1


@pytest.mark.parametrize("fail_fast", (False, True))
def test_alldocs_backfill_non_dry_run_busy_holds_doc_id_cursor(monkeypatch, fail_fast) -> None:
    from agent_knowledge.llm_brain_core.pi_compact import couchdb_backfill
    from agent_knowledge.llm_brain_core.pi_compact.couchdb_feed import (
        CouchSessionCandidate,
        FeedSelection,
        ParsedTurn,
    )

    input_cursor = FeedCursor.from_doc_id(
        f"{PI_ALLDOCS_SESSION_ID_PREFIX}aaaa0000"
    ).token()
    first_doc_id = f"{PI_ALLDOCS_SESSION_ID_PREFIX}bbbb0000"
    second_doc_id = f"{PI_ALLDOCS_SESSION_ID_PREFIX}cccc0000"

    def _candidate(label: str, doc_id: str) -> CouchSessionCandidate:
        sid = _hash(f"codex:{label}")
        return CouchSessionCandidate(
            project="neurons",
            provider="codex",
            session_id_hash=sid,
            source_hash=_hash(f"src:{label}"),
            source_locator_hash=_hash(f"loc:{label}"),
            session_doc_id=doc_id,
            observed_at_start="2026-01-01T00:00:00Z",
            observed_at_end="2026-01-01T00:05:00Z",
            turns=(
                ParsedTurn(1, "user", "hello", None, "missing", 1, 1, "c1", _hash(f"t1:{label}")),
                ParsedTurn(2, "assistant", "hi", None, "missing", 1, 1, "c1", _hash(f"t2:{label}")),
            ),
        )

    first = _candidate("ald-hold-first", first_doc_id)
    second = _candidate("ald-hold-second", second_doc_id)
    selection = FeedSelection(
        candidates=(first, second),
        exclusions=(),
        next_cursor=FeedCursor.from_doc_id(second_doc_id),
        truncated=False,
        scanned_sessions=2,
        cursor_advance_count=2,
    )
    captured: dict[str, object] = {}

    def _iter_selection(*_args, **kwargs):
        captured.update(kwargs)
        return selection

    def _pipeline(**kwargs):
        sid = kwargs["snapshot"]["attestation"]["session_id_hash"]
        if sid == second.session_id_hash:
            return {"status": "busy", "reason_code": "busy", "counts": {}, "gaps": ()}
        return {
            "status": "ok",
            "pg_committed": True,
            "promotion_stage": "graph_promoted",
            "counts": {"windows_promoted": 1},
            "gaps": (),
            "skipped_operations": [],
        }

    monkeypatch.setattr(couchdb_backfill, "iter_eligible_session_candidates", _iter_selection)
    monkeypatch.setattr(couchdb_backfill, "run_pi_window_pipeline", _pipeline)
    monkeypatch.setattr(couchdb_backfill, "_project_timeline", lambda **_kwargs: ("skipped", None, "test_skip"))

    report = couchdb_backfill.run_couchdb_pi_backfill(
        source_store=object(),
        pg=object(),
        store=object(),
        client=object(),
        cursor=input_cursor,
        pi_alldocs_enum=True,
        fail_fast=fail_fast,
    )

    assert captured["pi_alldocs_enum"] is True
    held = FeedCursor.from_token(report["scheduler"]["next_cursor"])
    assert held.is_doc_id_cursor
    assert held.doc_id == first_doc_id
    assert report["scheduler"]["cursor_advance"] == 1
    assert FeedCursor.from_token(input_cursor).doc_id < held.doc_id < second_doc_id
    assert first.session_id_hash not in json.dumps(report, sort_keys=True)


def test_iter_alldocs_range_ids_uses_inclusive_echo_keyset_without_replaying() -> None:
    first = "transcript_session:" + "a" * 64
    second = "transcript_session:" + "b" * 64

    class KeysetRows:
        def __init__(self) -> None:
            self.calls: list[dict] = []

        def list_all_docs_range(self, **kwargs):
            self.calls.append(dict(kwargs))
            startkey = kwargs["startkey"]
            ids = [first, second]
            rows = [
                {"id": doc_id, "key": doc_id, "rev": "1-abc", "deleted": False}
                for doc_id in ids
                if doc_id >= startkey
            ]
            return rows[: kwargs["limit"]]

    store = KeysetRows()
    assert list(iter_alldocs_range_ids(store, page_size=1)) == [first, second]
    assert store.calls[0]["startkey"] == PI_ALLDOCS_SESSION_ID_PREFIX
    assert store.calls[0]["limit"] == 1
    assert store.calls[1]["startkey"] == first
    assert store.calls[1]["limit"] == 2
    assert store.calls[2]["startkey"] == second
    assert all(call["inclusive_end"] is True for call in store.calls)


class _NoFindAllDocsStore(_AllDocsTrackingStore):
    def find_session_page(self, *_args, **_kwargs):
        raise AssertionError("find_session_page must not be called in _all_docs mode")

    def find_by_session(self, *_args, **_kwargs):
        raise AssertionError("find_by_session must not be called in _all_docs mode")

    def iter_by_session(self, *_args, **_kwargs):
        raise AssertionError("iter_by_session must not be called in _all_docs mode")

    def find_by_type(self, *_args, **_kwargs):
        raise AssertionError("find_by_type must not be called in _all_docs mode")

    def iter_by_type(self, *_args, **_kwargs):
        raise AssertionError("iter_by_type must not be called in _all_docs mode")


def _build_chunk_doc(
    *,
    session_hash: str,
    chunk_id: str,
    turn_start: int,
    turn_end: int,
    turns: list[tuple[str, str]],
    part_index: int = 1,
    part_count: int = 1,
    project: str = "neurons",
    provider: str = "codex",
) -> dict:
    if part_count > 1:
        part_line = (
            f"{turns[0][0]}: {turns[0][1]}" if part_index == 1 else turns[0][1]
        )
        lines = [
            f"session_id_hash: {session_hash}",
            f"turn_start_index: {turn_start}",
            f"turn_part_index: {part_index}",
            f"turn_part_count: {part_count}",
            "",
            part_line,
        ]
        text = "\n".join(lines)
    else:
        text = _chunk_body(session_hash, turn_start, turns)
    return build_conversation_chunk_document(
        chunk=TranscriptChunk(
            chunk_id=chunk_id,
            session_id_hash=session_hash,
            provider=provider,
            project=project,
            turn_start_index=turn_start,
            turn_end_index=turn_end,
            redacted_text=text,
            content_hash=sha256_hash(text),
            part_index=part_index,
            part_count=part_count,
            observed_at_start="2026-01-01T00:00:00Z",
            observed_at_end="2026-01-01T00:10:00Z",
        )
    )


def test_alldocs_allowlist_enumerates_chunks_without_ordinal_checks_or_find(
    monkeypatch,
) -> None:
    from agent_knowledge.llm_brain_core.pi_compact import couchdb_feed

    base = InMemoryCouchDBSourceStore()
    target_hash = _hash("codex:allow-scrambled-chunks")
    target_hex = target_hash.split(":", 1)[1]
    base.put(
        build_transcript_session_document(
            session=TranscriptSession(
                session_id_hash=target_hash,
                provider="codex",
                project="neurons",
                started_at="2026-01-01T00:00:00Z",
                ended_at="2026-01-01T00:10:00Z",
                source_locator_hash=_hash("/private/allow-scrambled.jsonl"),
                observed_at_start="2026-01-01T00:00:00Z",
                observed_at_end="2026-01-01T00:10:00Z",
            )
        )
    )
    # Chunk IDs sort in reverse/scrambled order relative to turn_start_index,
    # including a split turn across non-adjacent pages.
    for chunk_doc in (
        _build_chunk_doc(
            session_hash=target_hash,
            chunk_id="z9_first",
            turn_start=1,
            turn_end=2,
            turns=[("user", "turn-1"), ("assistant", "turn-2")],
        ),
        _build_chunk_doc(
            session_hash=target_hash,
            chunk_id="y8_t3_p2",
            turn_start=3,
            turn_end=3,
            part_index=2,
            part_count=2,
            turns=[("user", " part-2")],
        ),
        _build_chunk_doc(
            session_hash=target_hash,
            chunk_id="w7_t3_p1",
            turn_start=3,
            turn_end=3,
            part_index=1,
            part_count=2,
            turns=[("user", "turn-3")],
        ),
        _build_chunk_doc(
            session_hash=target_hash,
            chunk_id="b2_t4_t5",
            turn_start=4,
            turn_end=5,
            turns=[("assistant", "turn-4"), ("user", "turn-5")],
        ),
        _build_chunk_doc(
            session_hash=target_hash,
            chunk_id="a1_last",
            turn_start=6,
            turn_end=6,
            turns=[("assistant", "turn-6")],
        ),
    ):
        base.put(chunk_doc)
    base.put(
        build_tool_evidence_bundle_document(
            session_id_hash=target_hash,
            provider="codex",
            project="neurons",
            part_index=1,
            part_count=1,
            evidence_index_start=1,
            evidence_index_end=1,
            record_content_hashes=[_hash("ev:allow-scrambled")],
            body="### 1 test/passed\n- tool: shell\n- command: pytest -q\n- result: ok\n",
            observed_at_start="2026-01-01T00:05:00Z",
            source_locator_hash=_hash("/private/allow-scrambled-ev.jsonl"),
        )
    )

    other_store, other_hash = _store_with_session(label="allow-other-ignored")
    _copy_store_documents(base, other_store)
    other_session_id = session_doc_id(other_hash)
    other_chunk_ids = [
        doc_id
        for doc_id, doc in other_store._docs.items()
        if doc.get("doc_type") == SourceDocType.CONVERSATION_CHUNK
    ]
    sample_chunk = copy.deepcopy(
        base._docs[f"conversation_chunk:{target_hex}:a1_last"]
    )
    for copy_id, schema_key in (
        (f"conversation_chunk:snapshot:{target_hex}:a1_last", "source_snapshot_schema_version"),
        (f"conversation_chunk:current:{target_hex}:a1_last", "current_source_scope"),
        (f"tool_evidence_bundle:revision:{target_hex}:p001", "source_snapshot_schema_version"),
    ):
        copy_doc = copy.deepcopy(sample_chunk)
        copy_doc["_id"] = copy_id
        copy_doc[schema_key] = _hash(copy_id)
        base._docs[copy_id] = copy_doc

    paged_calls = 0
    parse_calls_before_chunk_pages_done = 0
    validate_calls_before_chunk_pages_done = 0
    chunk_range_pages_started = 0
    original_paged = couchdb_feed._resolve_session_chunks_paged
    original_parse = couchdb_feed._parse_session_chunks
    original_validate = couchdb_feed.validate_turn_ordinals

    def _forbid_paged(*args, **kwargs):
        nonlocal paged_calls
        paged_calls += 1
        return original_paged(*args, **kwargs)

    class _SpyStore(_NoFindAllDocsStore):
        def __init__(self, inner: InMemoryCouchDBSourceStore) -> None:
            super().__init__(inner)
            self.chunk_enumeration_finished = False

        def list_all_docs_range(self, **kwargs):
            nonlocal chunk_range_pages_started
            rows = super().list_all_docs_range(**kwargs)
            if str(kwargs.get("startkey") or "").startswith(
                f"conversation_chunk:{target_hex}:"
            ):
                chunk_range_pages_started += 1
                if len(rows) < int(kwargs["limit"]):
                    self.chunk_enumeration_finished = True
            return rows

    store = _SpyStore(base)
    parse_calls = 0

    def _spy_parse(*args, **kwargs):
        nonlocal parse_calls, parse_calls_before_chunk_pages_done
        parse_calls += 1
        if not store.chunk_enumeration_finished:
            parse_calls_before_chunk_pages_done += 1
        return original_parse(*args, **kwargs)

    def _spy_validate(*args, **kwargs):
        nonlocal validate_calls_before_chunk_pages_done
        if not store.chunk_enumeration_finished:
            validate_calls_before_chunk_pages_done += 1
        return original_validate(*args, **kwargs)

    monkeypatch.setattr(couchdb_feed, "_resolve_session_chunks_paged", _forbid_paged)
    monkeypatch.setattr(couchdb_feed, "_parse_session_chunks", _spy_parse)
    monkeypatch.setattr(couchdb_feed, "validate_turn_ordinals", _spy_validate)

    selection = iter_eligible_session_candidates(
        store,
        allowlist_session_hashes=[target_hash],
        pi_alldocs_enum=True,
        alldocs_page_size=2,
        limit=10,
    )

    assert paged_calls == 0
    assert chunk_range_pages_started >= 3
    assert parse_calls == 1
    assert parse_calls_before_chunk_pages_done == 0
    assert validate_calls_before_chunk_pages_done == 0
    assert selection.exclusions == ()
    assert selection.retry_later == ()
    assert selection.ordinal_retry_recoveries == 0
    assert [c.session_id_hash for c in selection.candidates] == [target_hash]
    candidate = selection.candidates[0]
    assert [t.ordinal for t in candidate.turns] == [1, 2, 3, 4, 5, 6]
    assert candidate.turns[2].redacted_text == "turn-3 part-2"
    assert candidate.tool_evidence_state == "available"
    fetched_ids = set(store.get_ids) | set(store.bounded_get_ids)
    assert other_session_id not in fetched_ids
    assert not set(other_chunk_ids) & fetched_ids
    assert all(
        call["startkey"].startswith(
            (
                f"transcript_session:{target_hex}",
                f"conversation_chunk:{target_hex}:",
                f"tool_evidence_bundle:{target_hex}:",
            )
        )
        for call in store.range_calls
    )


def test_alldocs_allowlist_http_store_never_calls_mango_find() -> None:
    from urllib.parse import parse_qs, unquote, urlparse
    from agent_knowledge.couchdb_source.couchdb_http_store import CouchDBHttpSourceStore
    from agent_knowledge.transport_contract import ProxyResponse

    session_hash = _hash("codex:http-allowlist-alldocs")
    hash_hex = session_hash.split(":", 1)[1]
    session_doc = build_transcript_session_document(
        session=TranscriptSession(
            session_id_hash=session_hash,
            provider="codex",
            project="neurons",
            started_at="2026-01-01T00:00:00Z",
            ended_at="2026-01-01T00:10:00Z",
            source_locator_hash=_hash("/private/http-allowlist.jsonl"),
            observed_at_start="2026-01-01T00:00:00Z",
            observed_at_end="2026-01-01T00:10:00Z",
        )
    )
    chunks = [
        _build_chunk_doc(
            session_hash=session_hash,
            chunk_id="z_part1",
            turn_start=1,
            turn_end=1,
            turns=[("user", "u1")],
        ),
        _build_chunk_doc(
            session_hash=session_hash,
            chunk_id="m_part2",
            turn_start=2,
            turn_end=2,
            turns=[("assistant", "a2")],
        ),
        _build_chunk_doc(
            session_hash=session_hash,
            chunk_id="b_part3",
            turn_start=3,
            turn_end=3,
            turns=[("user", "u3")],
        ),
        _build_chunk_doc(
            session_hash=session_hash,
            chunk_id="a_part4",
            turn_start=4,
            turn_end=4,
            turns=[("assistant", "a4")],
        ),
    ]
    docs_by_id = {
        session_doc["_id"]: session_doc,
        **{chunk["_id"]: chunk for chunk in chunks},
    }
    alldocs_range_queries: list[dict] = []
    alldocs_batch_gets: list[list[str]] = []

    def _transport(method, url, _headers, body):
        parsed = urlparse(url)
        if parsed.path.endswith("/_find"):
            raise AssertionError("Mango /_find must not be called in _all_docs mode")
        if parsed.path == "/transcript_source":
            raise AssertionError("GET /{db} update_seq read must not be called")
        if method == "GET" and parsed.path == "/transcript_source/_all_docs":
            qs = parse_qs(parsed.query)
            startkey = json.loads(qs["startkey"][0]) if "startkey" in qs else ""
            endkey = json.loads(qs["endkey"][0]) if "endkey" in qs else ""
            limit_val = int(qs["limit"][0])
            alldocs_range_queries.append(
                {
                    "include_docs": qs.get("include_docs", [""])[0],
                    "startkey": startkey,
                    "endkey": endkey,
                    "limit": limit_val,
                }
            )
            rows = [
                {
                    "id": doc_id,
                    "key": doc_id,
                    "value": {"rev": "1-aaa"},
                }
                for doc_id in sorted(docs_by_id)
                if (not startkey or doc_id >= startkey)
                and (not endkey or doc_id <= endkey)
            ][:limit_val]
            return ProxyResponse(
                status_code=200,
                body=json.dumps({"rows": rows}).encode("utf-8"),
            )
        if method == "POST" and parsed.path == "/transcript_source/_all_docs":
            req = json.loads(body.decode("utf-8"))
            keys = list(req["keys"])
            alldocs_batch_gets.append(keys)
            rows = [
                {
                    "id": key,
                    "key": key,
                    "value": {"rev": "1-aaa"},
                    "doc": docs_by_id[key],
                }
                for key in keys
                if key in docs_by_id
            ]
            return ProxyResponse(
                status_code=200,
                body=json.dumps({"rows": rows}).encode("utf-8"),
            )
        if method == "GET" and parsed.path.startswith("/transcript_source/"):
            doc_id = unquote(parsed.path.removeprefix("/transcript_source/"))
            doc = docs_by_id.get(doc_id)
            if doc is None:
                return ProxyResponse(status_code=404, body=b'{"error":"not_found"}')
            return ProxyResponse(status_code=200, body=json.dumps(doc).encode("utf-8"))
        raise AssertionError(f"unexpected HTTP call: {method} {url}")

    http_store = CouchDBHttpSourceStore(
        base_url="http://127.0.0.1:5984",
        db="transcript_source",
        transport=_transport,
        readonly_request_max_retries=0,
    )
    selection = iter_eligible_session_candidates(
        http_store,
        allowlist_session_hashes=[session_hash],
        pi_alldocs_enum=True,
        alldocs_page_size=2,
        limit=10,
    )

    assert len(selection.candidates) == 1
    assert selection.ordinal_retry_recoveries == 0
    assert selection.retry_later == ()
    assert [t.ordinal for t in selection.candidates[0].turns] == [1, 2, 3, 4]
    assert all(q["include_docs"] == "false" for q in alldocs_range_queries)
    assert any(
        q["startkey"] == f"conversation_chunk:{hash_hex}:"
        and q["endkey"] == f"conversation_chunk:{hash_hex}:\ufff0"
        for q in alldocs_range_queries
    )
    assert len(alldocs_batch_gets) == 1
    assert set(alldocs_batch_gets[0]) == {chunk["_id"] for chunk in chunks}


def test_alldocs_allowlist_concurrent_chunk_insert_delete_between_pages() -> None:
    session_hash = _hash("codex:allow-concurrent-chunks")
    hash_hex = session_hash.split(":", 1)[1]
    base = InMemoryCouchDBSourceStore()
    base.put(
        build_transcript_session_document(
            session=TranscriptSession(
                session_id_hash=session_hash,
                provider="codex",
                project="neurons",
                started_at="2026-01-01T00:00:00Z",
                ended_at="2026-01-01T00:10:00Z",
                source_locator_hash=_hash("/private/allow-concurrent.jsonl"),
                observed_at_start="2026-01-01T00:00:00Z",
                observed_at_end="2026-01-01T00:10:00Z",
            )
        )
    )
    for idx, cid in enumerate(("c_01", "c_02", "c_03", "c_04"), start=1):
        base.put(
            _build_chunk_doc(
                session_hash=session_hash,
                chunk_id=cid,
                turn_start=idx,
                turn_end=idx,
                turns=[("user" if idx % 2 else "assistant", f"turn-{idx}")],
            )
        )

    class ConcurrentChunkStore(_NoFindAllDocsStore):
        def __init__(self, inner: InMemoryCouchDBSourceStore) -> None:
            super().__init__(inner)
            self._chunk_mutated = False
            self._vanish_after_list = f"conversation_chunk:{hash_hex}:c_04"

        def list_all_docs_range(self, **kwargs):
            rows = super().list_all_docs_range(**kwargs)
            startkey = str(kwargs.get("startkey") or "")
            if not self._chunk_mutated and startkey == f"conversation_chunk:{hash_hex}:":
                self._chunk_mutated = True
                # Delete boundary doc (c_02) and pending doc (c_03) between pages,
                # and concurrently append c_05.
                self._inner.delete(f"conversation_chunk:{hash_hex}:c_02")
                self._inner.delete(f"conversation_chunk:{hash_hex}:c_03")
                self._inner.put(
                    _build_chunk_doc(
                        session_hash=session_hash,
                        chunk_id="c_05",
                        turn_start=5,
                        turn_end=5,
                        turns=[("user", "turn-5-inserted")],
                    )
                )
            elif self._chunk_mutated and any(
                row["id"] == self._vanish_after_list for row in rows
            ):
                # Simulate c_04 being deleted after range scan before get().
                self._inner.delete(self._vanish_after_list)
            return rows

    store = ConcurrentChunkStore(base)
    selection = iter_eligible_session_candidates(
        store,
        allowlist_session_hashes=[session_hash],
        pi_alldocs_enum=True,
        alldocs_page_size=2,
        limit=10,
    )

    assert len(selection.candidates) == 1
    assert selection.exclusions == ()
    assert selection.retry_later == ()
    assert [turn.ordinal for turn in selection.candidates[0].turns] == [1, 5]


def test_alldocs_allowlist_cursor_resume_and_deleted_cursor_id() -> None:
    store = InMemoryCouchDBSourceStore()
    allow_hashes: list[str] = []
    allow_doc_ids: list[str] = []
    for idx in range(3):
        sid, doc_id = _merge_alldocs_session(store, label=f"ald-allow-resume-{idx}")
        allow_hashes.append(sid)
        allow_doc_ids.append(doc_id)
    ignored_hashes: list[str] = []
    for idx in range(2):
        sid, _doc_id = _merge_alldocs_session(store, label=f"ald-allow-ignored-{idx}")
        ignored_hashes.append(sid)

    ordered_pairs = sorted(zip(allow_doc_ids, allow_hashes))
    tracking = _NoFindAllDocsStore(store)

    first = iter_eligible_session_candidates(
        tracking,
        limit=1,
        allowlist_session_hashes=list(reversed(allow_hashes)),
        pi_alldocs_enum=True,
        alldocs_page_size=1,
    )
    assert [c.session_id_hash for c in first.candidates] == [ordered_pairs[0][1]]
    assert first.next_cursor.is_doc_id_cursor
    assert first.next_cursor.doc_id == ordered_pairs[0][0]
    assert first.truncated is True

    # Cursor resume must still advance even if the previously consumed doc was deleted.
    assert store.delete(ordered_pairs[0][0]) is True
    tracking.range_calls.clear()
    second = iter_eligible_session_candidates(
        tracking,
        limit=1,
        cursor=first.next_cursor.token(),
        allowlist_session_hashes=allow_hashes,
        pi_alldocs_enum=True,
        alldocs_page_size=1,
    )
    assert [c.session_id_hash for c in second.candidates] == [ordered_pairs[1][1]]
    assert second.next_cursor.doc_id == ordered_pairs[1][0]
    assert not any(
        call["startkey"] == ordered_pairs[0][0] for call in tracking.range_calls
    )

    third = iter_eligible_session_candidates(
        tracking,
        limit=5,
        cursor=second.next_cursor.token(),
        allowlist_session_hashes=allow_hashes,
        pi_alldocs_enum=True,
        alldocs_page_size=1,
    )
    assert [c.session_id_hash for c in third.candidates] == [ordered_pairs[2][1]]
    assert third.next_cursor.doc_id == ordered_pairs[2][0]

    exhausted = iter_eligible_session_candidates(
        tracking,
        limit=5,
        cursor=third.next_cursor.token(),
        allowlist_session_hashes=allow_hashes,
        pi_alldocs_enum=True,
        alldocs_page_size=1,
    )
    assert exhausted.candidates == ()
    assert exhausted.next_cursor.doc_id == ordered_pairs[2][0]
    fetched_ids = set(tracking.get_ids) | set(tracking.bounded_get_ids)
    assert not {session_doc_id(h) for h in ignored_hashes} & fetched_ids


def test_alldocs_allowlist_fail_closed_on_chunk_and_session_anomalies() -> None:
    base, session_hash = _store_with_session(label="ald-allow-failclosed")
    hash_hex = session_hash.split(":", 1)[1]

    class MissingAllDocs:
        def __init__(self) -> None:
            self.legacy_calls = 0

        def find_by_session(self, *_args, **_kwargs):
            self.legacy_calls += 1
            return []

        def find_session_page(self, *_args, **_kwargs):
            self.legacy_calls += 1
            return [], ""

    missing_store = MissingAllDocs()
    with pytest.raises(CouchFeedError) as missing_exc:
        iter_eligible_session_candidates(
            missing_store,
            allowlist_session_hashes=[session_hash],
            pi_alldocs_enum=True,
        )
    assert missing_exc.value.reason_code == PI_ALLDOCS_UNAVAILABLE
    assert missing_exc.value.detail_kind == "feed_alldocs_method_missing"
    assert missing_store.legacy_calls == 0

    with pytest.raises(CouchFeedError) as conflict_exc:
        iter_eligible_session_candidates(
            base,
            allowlist_session_hashes=[session_hash],
            pi_alldocs_enum=True,
            pi_scan_index=True,
        )
    assert conflict_exc.value.reason_code == PI_ALLDOCS_CONFIG_CONFLICT

    v2_cursor = FeedCursor.from_scan_position("neurons", session_hash)
    with pytest.raises(CouchFeedError) as mode_exc:
        iter_eligible_session_candidates(
            base,
            cursor=v2_cursor,
            allowlist_session_hashes=[session_hash],
            pi_alldocs_enum=True,
        )
    assert mode_exc.value.reason_code == "pi_cursor_invalid"
    assert mode_exc.value.detail_kind == "feed_cursor_mode_mismatch"

    class ChunkOrderViolationStore(_NoFindAllDocsStore):
        def list_all_docs_range(self, **kwargs):
            if str(kwargs.get("startkey") or "").startswith(
                f"conversation_chunk:{hash_hex}:"
            ):
                return [
                    _row(f"conversation_chunk:{hash_hex}:z"),
                    _row(f"conversation_chunk:{hash_hex}:a"),
                ]
            return super().list_all_docs_range(**kwargs)

    with pytest.raises(CouchFeedError) as order_exc:
        iter_eligible_session_candidates(
            ChunkOrderViolationStore(base),
            allowlist_session_hashes=[session_hash],
            pi_alldocs_enum=True,
        )
    assert order_exc.value.reason_code == PI_ALLDOCS_ORDER_VIOLATION
    assert order_exc.value.detail_kind == "feed_alldocs_order_violation"

    class ChunkTransportErrorStore(_NoFindAllDocsStore):
        def list_all_docs_range(self, **kwargs):
            if str(kwargs.get("startkey") or "").startswith(
                f"conversation_chunk:{hash_hex}:"
            ):
                raise RuntimeError("secret-couchdb-host-leak")
            return super().list_all_docs_range(**kwargs)

    with pytest.raises(CouchFeedError) as err_exc:
        iter_eligible_session_candidates(
            ChunkTransportErrorStore(base),
            allowlist_session_hashes=[session_hash],
            pi_alldocs_enum=True,
        )
    assert err_exc.value.reason_code == PI_ALLDOCS_UNAVAILABLE
    assert err_exc.value.detail_kind == "feed_store_error"
    assert "secret-couchdb-host-leak" not in str(err_exc.value)

    wrong_chunk_store = copy.deepcopy(base)
    chunk_id = next(
        doc_id
        for doc_id, doc in wrong_chunk_store._docs.items()
        if doc.get("doc_type") == SourceDocType.CONVERSATION_CHUNK
    )
    wrong_chunk_store._docs[chunk_id]["session_id_hash"] = _hash("codex:impostor")
    with pytest.raises(CouchFeedError) as mismatch_exc:
        iter_eligible_session_candidates(
            _NoFindAllDocsStore(wrong_chunk_store),
            allowlist_session_hashes=[session_hash],
            pi_alldocs_enum=True,
        )
    assert mismatch_exc.value.reason_code == PI_ALLDOCS_DOC_MISMATCH
    assert mismatch_exc.value.detail_kind == "feed_alldocs_doc_id_mismatch"

    wrong_session_store = copy.deepcopy(base)
    wrong_session_store._docs[session_doc_id(session_hash)]["session_id_hash"] = _hash(
        "codex:other-impostor"
    )
    with pytest.raises(CouchFeedError) as sess_mismatch_exc:
        iter_eligible_session_candidates(
            _NoFindAllDocsStore(wrong_session_store),
            allowlist_session_hashes=[session_hash],
            pi_alldocs_enum=True,
        )
    assert sess_mismatch_exc.value.reason_code == PI_ALLDOCS_DOC_MISMATCH
    assert sess_mismatch_exc.value.detail_kind == "feed_alldocs_doc_id_mismatch"


def test_alldocs_allowlist_pinned_revision_uses_exact_manifest_without_find() -> None:
    from agent_knowledge.couchdb_source.source_revision import (
        activate_source_revision,
        build_revision_scoped_source_documents,
    )

    store, session_hash = _store_with_session(label="ald-allow-pinned")
    docs = [
        copy.deepcopy(doc)
        for doc in store._docs.values()
        if doc.get("session_id_hash") == session_hash
    ]
    scoped = build_revision_scoped_source_documents(
        documents=docs,
        source_snapshot_hash=sha256_hash(f"pinned:{session_hash}"),
        scope_kind="snapshot",
    )
    for doc in scoped:
        store.put_if_absent(doc)
    activate_source_revision(
        store=store,
        session_id_hash=session_hash,
        source_document_ids=tuple(doc["_id"] for doc in scoped),
    )
    tracking = _NoFindAllDocsStore(store)
    selection = iter_eligible_session_candidates(
        tracking,
        allowlist_session_hashes=[session_hash],
        pi_alldocs_enum=True,
    )
    assert [c.session_id_hash for c in selection.candidates] == [session_hash]
    assert [t.ordinal for t in selection.candidates[0].turns] == [1, 2]
    assert tracking.range_calls


def test_alldocs_dead_letter_reprocess_passes_alldocs_flag(
    tmp_path, monkeypatch
) -> None:
    from agent_knowledge.llm_brain_core.pi_compact import couchdb_backfill
    from agent_knowledge.llm_brain_core.pi_compact.couchdb_feed import FeedRetryLater
    from agent_knowledge.llm_brain_core.pi_compact.dead_letter import (
        DeadLetterLedger,
        reprocess_dead_letter,
    )

    base, session_hash = _store_with_session(label="ald-dead-letter")
    tracking = _NoFindAllDocsStore(base)
    ledger_path = tmp_path / "dead-letter.json"
    ledger = DeadLetterLedger()
    ledger.record(
        [
            FeedRetryLater(
                session_id_hash=session_hash,
                project="neurons",
                provider="codex",
                reason_code="role_structure_missing",
                detail_kind="feed_snapshot_ordinal_duplicate",
            )
        ]
    )
    ledger.save(ledger_path)

    direct = reprocess_dead_letter(
        tracking,
        ledger,
        pi_alldocs_enum=True,
    )
    assert direct.recovered_session_hashes == (session_hash,)
    assert tracking.range_calls

    tracking.range_calls.clear()
    monkeypatch.setattr(
        couchdb_backfill,
        "run_pi_window_pipeline",
        lambda **_kwargs: {
            "status": "ok",
            "pg_committed": True,
            "promotion_stage": "graph_promoted",
            "counts": {"windows_promoted": 1},
            "gaps": (),
            "skipped_operations": [],
        },
    )
    monkeypatch.setattr(
        couchdb_backfill,
        "_project_timeline",
        lambda **_kwargs: ("skipped", None, "test_skip"),
    )
    report = couchdb_backfill.run_couchdb_pi_backfill(
        source_store=tracking,
        pg=object(),
        store=object(),
        client=object(),
        pi_alldocs_enum=True,
        dead_letter_path=str(ledger_path),
        dead_letter_reprocess=True,
    )
    assert report["status"] == "ok"
    assert tracking.range_calls


def _remapped_session_doc(
    *,
    plan_hash: str,
    actual_hash: str,
    project: str = "neurons",
    provider: str = "codex",
    source_status: str = "source_locator_private_spool_only",
) -> dict:
    doc = build_transcript_session_document(
        session=TranscriptSession(
            session_id_hash=actual_hash,
            provider=provider,
            project=project,
            started_at="2026-01-01T00:00:00Z",
            ended_at="2026-01-01T00:10:00Z",
            source_status=source_status,
            source_locator_hash=_hash(f"/private/remap/{plan_hash}.jsonl"),
            observed_at_start="2026-01-01T00:00:00Z",
            observed_at_end="2026-01-01T00:10:00Z",
        )
    )
    doc["_id"] = f"transcript_session:{plan_hash.split(':', 1)[1]}"
    return doc


def test_resolve_pi_plan_targets_remaps_doc_id_suffix_to_session_identity() -> None:
    from agent_knowledge.llm_brain_core.pi_compact.couchdb_feed import (
        PI_ALLDOCS_DOC_MISMATCH,
        CouchFeedError,
        resolve_pi_plan_targets,
    )

    plan_hash = _hash("plan:mismatch-1")
    plan_hex = plan_hash.split(":", 1)[1]
    actual_hash = _hash("couch:actual-1")
    base = InMemoryCouchDBSourceStore()
    # Doc lives under transcript_session:<plan_hex>, but its session_id_hash field is actual_hash.
    base.put(
        _remapped_session_doc(plan_hash=plan_hash, actual_hash=actual_hash)
    )
    # Chunks live under conversation_chunk:<actual_hex>:* with session_id_hash = actual_hash.
    base.put(
        _build_chunk_doc(
            session_hash=actual_hash,
            chunk_id="c1",
            turn_start=1,
            turn_end=2,
            turns=[("user", "hello remapped"), ("assistant", "hi remapped")],
        )
    )
    # Deliberately verify transcript_session:<actual_hex> does not exist and plan_hash query finds 0.
    assert base.get(f"transcript_session:{actual_hash.split(':', 1)[1]}") is None
    assert base.find_by_session(session_id_hash=plan_hash, doc_type=SourceDocType.CONVERSATION_CHUNK) == []

    tracking = _NoFindAllDocsStore(base)
    resolution = resolve_pi_plan_targets(
        tracking,
        [plan_hash],
        project="neurons",
        provider="codex",
    )
    assert len(resolution.targets) == 1
    target = resolution.targets[0]
    assert target.plan_hash == plan_hash
    assert target.session_doc_id == f"transcript_session:{plan_hex}"
    assert target.session_id_hash == actual_hash
    assert target.identity_remapped is True
    assert target.has_conversation_chunks is True
    assert target.job_args() == (
        "--pi-session-hash",
        actual_hash,
        "--pi-session-doc-id",
        f"transcript_session:{plan_hex}",
    )
    summary = resolution.public_summary()
    assert summary == {
        "input_targets": 1,
        "resolved_targets": 1,
        "skipped_targets": 0,
        "remapped_identities": 1,
        "deduped_identities": 0,
        "filtered_no_chunks": 0,
        "skip_reasons": {},
    }
    serialized_summary = json.dumps(summary, sort_keys=True)
    assert plan_hash not in serialized_summary
    assert actual_hash not in serialized_summary
    assert f"transcript_session:{plan_hex}" not in serialized_summary

    # Plan-aware selection resolves via _all_docs without _find and carries actual_hash.
    tracking.range_calls.clear()
    selection = iter_eligible_session_candidates(
        tracking,
        plan_session_hashes=[plan_hash],
        pi_alldocs_enum=True,
        limit=10,
    )
    assert len(selection.candidates) == 1
    candidate = selection.candidates[0]
    assert candidate.session_id_hash == actual_hash
    assert candidate.session_doc_id == f"transcript_session:{plan_hex}"
    assert [turn.ordinal for turn in candidate.turns] == [1, 2]
    assert selection.plan_resolution is not None
    assert selection.plan_resolution.remapped_count == 1
    assert any(
        call["startkey"] == f"transcript_session:{plan_hex}"
        and call["endkey"] == f"transcript_session:{plan_hex}"
        for call in tracking.range_calls
    )
    assert any(
        call["startkey"] == f"conversation_chunk:{actual_hash.split(':', 1)[1]}:"
        for call in tracking.range_calls
    )

    # Explicit allowlist + session_doc_id_by_hash also resolves the remapped session.
    direct_selection = iter_eligible_session_candidates(
        tracking,
        allowlist_session_hashes=[actual_hash],
        session_doc_id_by_hash={actual_hash: f"transcript_session:{plan_hex}"},
        pi_alldocs_enum=True,
        limit=10,
    )
    assert [c.session_id_hash for c in direct_selection.candidates] == [actual_hash]

    # Strict allowlist without plan/doc-id mapping keeps failing closed on mismatch.
    with pytest.raises(CouchFeedError) as strict_exc:
        iter_eligible_session_candidates(
            tracking,
            allowlist_session_hashes=[plan_hash],
            pi_alldocs_enum=True,
            limit=10,
        )
    assert strict_exc.value.reason_code == PI_ALLDOCS_DOC_MISMATCH


def test_resolve_pi_plan_targets_dedupes_and_prefilters_chunkless_and_unresolvable(
    monkeypatch,
) -> None:
    from agent_knowledge.couchdb_source.source_revision import (
        activate_source_revision,
        build_revision_scoped_source_documents,
    )
    from agent_knowledge.llm_brain_core.pi_compact import couchdb_backfill
    from agent_knowledge.llm_brain_core.pi_compact.couchdb_feed import (
        EXCLUSION_NO_CHUNKS,
        PI_ALLDOCS_UNAVAILABLE,
        PLAN_SKIP_DUPLICATE_IDENTITY,
        PLAN_SKIP_HASH_INVALID,
        PLAN_SKIP_SCOPE_MISMATCH,
        PLAN_SKIP_SESSION_DOC_INVALID,
        PLAN_SKIP_SESSION_DOC_MISSING,
        CouchFeedError,
        resolve_pi_plan_targets,
    )

    base = InMemoryCouchDBSourceStore()
    # 1. Valid remapped target + duplicate plan row pointing to same actual_hash.
    plan_a = _hash("plan:dup-a")
    plan_b = _hash("plan:dup-b")
    actual_ab = _hash("couch:shared-ab")
    base.put(_remapped_session_doc(plan_hash=plan_a, actual_hash=actual_ab))
    base.put(_remapped_session_doc(plan_hash=plan_b, actual_hash=actual_ab))
    base.put(
        _build_chunk_doc(
            session_hash=actual_ab,
            chunk_id="c_ab",
            turn_start=1,
            turn_end=2,
            turns=[("user", "u1"), ("assistant", "a2")],
        )
    )

    # 2. Canonical session without any conversation_chunks.
    no_chunks_hash = _hash("codex:plan-no-chunks")
    base.put(
        build_transcript_session_document(
            session=TranscriptSession(
                session_id_hash=no_chunks_hash,
                provider="codex",
                project="neurons",
                started_at="2026-01-01T00:00:00Z",
                ended_at="2026-01-01T00:05:00Z",
                source_locator_hash=_hash("/private/no-chunks.jsonl"),
                observed_at_start="2026-01-01T00:00:00Z",
                observed_at_end="2026-01-01T00:05:00Z",
            )
        )
    )

    # 3. Remapped session without any conversation_chunks.
    remap_no_chunks_plan = _hash("plan:remap-no-chunks")
    remap_no_chunks_actual = _hash("couch:remap-no-chunks")
    base.put(
        _remapped_session_doc(
            plan_hash=remap_no_chunks_plan,
            actual_hash=remap_no_chunks_actual,
        )
    )

    # 4. Pinned session whose manifest has 0 conversation_chunk members.
    pinned_no_chunks_hash = _hash("codex:pinned-no-chunks")
    pinned_session_doc = build_transcript_session_document(
        session=TranscriptSession(
            session_id_hash=pinned_no_chunks_hash,
            provider="codex",
            project="neurons",
            started_at="2026-01-01T00:00:00Z",
            ended_at="2026-01-01T00:05:00Z",
            source_locator_hash=_hash("/private/pinned-no-chunks.jsonl"),
            observed_at_start="2026-01-01T00:00:00Z",
            observed_at_end="2026-01-01T00:05:00Z",
        )
    )
    base.put(pinned_session_doc)
    scoped = build_revision_scoped_source_documents(
        documents=[pinned_session_doc],
        source_snapshot_hash=sha256_hash(f"pinned-empty:{pinned_no_chunks_hash}"),
        scope_kind="snapshot",
    )
    for doc in scoped:
        base.put_if_absent(doc)
    activate_source_revision(
        store=base,
        session_id_hash=pinned_no_chunks_hash,
        source_document_ids=tuple(doc["_id"] for doc in scoped),
    )

    # 5. Retired status, revision-copy doc, and other project.
    retired_hash = _hash("codex:plan-retired")
    base.put(
        build_transcript_session_document(
            session=TranscriptSession(
                session_id_hash=retired_hash,
                provider="codex",
                project="neurons",
                started_at="2026-01-01T00:00:00Z",
                source_status="retired",
                source_locator_hash=_hash("/private/retired.jsonl"),
            )
        )
    )
    rev_copy_hash = _hash("codex:plan-rev-copy")
    rev_copy_doc = build_transcript_session_document(
        session=TranscriptSession(
            session_id_hash=rev_copy_hash,
            provider="codex",
            project="neurons",
            started_at="2026-01-01T00:00:00Z",
            source_locator_hash=_hash("/private/rev-copy.jsonl"),
        )
    )
    rev_copy_doc["source_snapshot_schema_version"] = "couchdb_source_revision_snapshot.v1"
    base._docs[rev_copy_doc["_id"]] = rev_copy_doc

    other_proj_hash = _hash("codex:plan-other-project")
    base.put(
        build_transcript_session_document(
            session=TranscriptSession(
                session_id_hash=other_proj_hash,
                provider="codex",
                project="other-proj",
                started_at="2026-01-01T00:00:00Z",
                source_locator_hash=_hash("/private/other-proj.jsonl"),
            )
        )
    )
    base.put(
        _build_chunk_doc(
            session_hash=other_proj_hash,
            chunk_id="c_other",
            turn_start=1,
            turn_end=1,
            project="other-proj",
            turns=[("user", "other project turn")],
        )
    )

    # Unrelated valid session that must NEVER be touched by plan resolution or empty fallback.
    unrelated_store, unrelated_hash = _store_with_session(label="plan-unrelated")
    _copy_store_documents(base, unrelated_store)

    missing_hash = _hash("codex:plan-missing")
    plan_rows = [
        plan_a,
        plan_b,
        no_chunks_hash,
        remap_no_chunks_plan,
        pinned_no_chunks_hash,
        missing_hash,
        "not-a-sha256-hash",
        retired_hash,
        rev_copy_hash,
        other_proj_hash,
    ]
    tracking = _NoFindAllDocsStore(base)
    resolution = resolve_pi_plan_targets(
        tracking,
        plan_rows,
        project="neurons",
        provider="codex",
    )
    assert [t.session_id_hash for t in resolution.targets] == [actual_ab]
    assert resolution.input_count == 10
    assert resolution.remapped_count == 1
    assert resolution.deduped_count == 1
    assert resolution.missing_chunks_count == 3
    summary = resolution.public_summary()
    assert summary == {
        "input_targets": 10,
        "resolved_targets": 1,
        "skipped_targets": 9,
        "remapped_identities": 1,
        "deduped_identities": 1,
        "filtered_no_chunks": 3,
        "skip_reasons": {
            EXCLUSION_NO_CHUNKS: 3,
            PLAN_SKIP_DUPLICATE_IDENTITY: 1,
            PLAN_SKIP_HASH_INVALID: 1,
            PLAN_SKIP_SCOPE_MISMATCH: 1,
            PLAN_SKIP_SESSION_DOC_INVALID: 1,
            PLAN_SKIP_SESSION_DOC_MISSING: 1,
            EXCLUSION_STATUS: 1,
        },
    }
    serialized = json.dumps(summary, sort_keys=True)
    for sensitive in (plan_a, plan_b, actual_ab, no_chunks_hash, missing_hash, unrelated_hash):
        assert sensitive not in serialized

    # When all targets are pre-filtered/skipped, selection returns empty without full-scan fallback.
    tracking.range_calls.clear()
    tracking.get_ids.clear()
    tracking.bounded_get_ids.clear()
    pipeline_calls = 0

    def _forbid_pipeline(**_kwargs):
        nonlocal pipeline_calls
        pipeline_calls += 1
        return {"status": "ok"}

    monkeypatch.setattr(couchdb_backfill, "run_pi_window_pipeline", _forbid_pipeline)
    empty_report = couchdb_backfill.run_couchdb_pi_backfill(
        source_store=tracking,
        pg=object(),
        store=object(),
        client=object(),
        project="neurons",
        provider="codex",
        plan_session_hashes=[no_chunks_hash, remap_no_chunks_plan, missing_hash, "bad"],
        pi_alldocs_enum=True,
    )
    assert pipeline_calls == 0
    assert empty_report["status"] == "no_work"
    assert empty_report["reason_code"] == "no_eligible_work"
    assert empty_report["selection"]["eligible_sessions"] == 0
    assert empty_report["pi"]["session_counts"]["healthy"] == 0
    assert empty_report["pi"]["session_counts"]["graph_promoted"] == 0
    assert empty_report["plan_resolution"]["filtered_no_chunks"] == 2
    assert empty_report["plan_resolution"]["skipped_targets"] == 4
    assert f"transcript_session:{unrelated_hash.split(':', 1)[1]}" not in (
        set(tracking.get_ids) | set(tracking.bounded_get_ids)
    )

    # Transport error during chunk pre-filter fails closed rather than skipping.
    class _ChunkTransportFailureStore(_NoFindAllDocsStore):
        def list_all_docs_range(self, **kwargs):
            if str(kwargs.get("startkey") or "").startswith("conversation_chunk:"):
                raise TimeoutError("private-couchdb-host-timeout")
            return super().list_all_docs_range(**kwargs)

    with pytest.raises(CouchFeedError) as err_exc:
        resolve_pi_plan_targets(
            _ChunkTransportFailureStore(base),
            [no_chunks_hash],
            use_alldocs=True,
        )
    assert err_exc.value.reason_code == PI_ALLDOCS_UNAVAILABLE
    assert err_exc.value.detail_kind == "feed_timeout"
    assert "private-couchdb-host-timeout" not in str(err_exc.value)


def test_pg_save_runtime_error_branches_and_pipeline_diagnostics() -> None:
    from types import SimpleNamespace
    from agent_knowledge.llm_brain_core.pi_compact import correction_cli, pilot_runner
    from agent_knowledge.llm_brain_core.pi_compact.models import ExtractionResult, SourceCursor, stable_operation_id, stable_pi_version_key
    from agent_knowledge.llm_brain_core.pi_compact.neo4j_store import PiNeo4jStore
    from agent_knowledge.llm_brain_core.pi_compact.pilot_fakes import _FakeDriver, _FakePg
    from agent_knowledge.llm_brain_core.pi_compact.slicer import GENESIS_CURSOR_PREFIX_DIGEST
    from agent_knowledge.postgres_store.pgvector_store import PgVectorStore
    from agent_knowledge.postgres_store.pi_checkpoint_store import (
        PiExtractionSaveError,
        _json_text,
        _pi_version_output_hash,
        _pi_version_safe_output,
        _pi_window_metadata,
    )
    from agent_knowledge.public_safe_util import build_safe_gap_diagnostic

    class _Cur:
        def __init__(self, responses: list[list[dict]]) -> None:
            self._responses = responses
            self._rows: list[dict] = []

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def execute(self, _sql, _params=()):
            self._rows = list(self._responses.pop(0)) if self._responses else []

        def fetchone(self):
            return self._rows.pop(0) if self._rows else None

    class _Conn:
        def __init__(self, responses: list[list[dict]]) -> None:
            self._responses = list(responses)

        def cursor(self):
            return _Cur(self._responses)

        def commit(self):
            pass

        def rollback(self):
            pass

        def close(self):
            pass

    version = stable_pi_version_key(
        correction_cli.DEFAULT_EXTRACTOR_VERSION,
        correction_cli.DEFAULT_PROMPT_VERSION,
    )
    project = "pi-pilot-project"
    session_hash = _hash("pg-save:session")
    locator_hash = _hash("pg-save:locator")
    window_id = _hash("pg-save:window")
    op_id = stable_operation_id(
        window_id,
        correction_cli.DEFAULT_EXTRACTOR_VERSION,
        correction_cli.DEFAULT_PROMPT_VERSION,
        "window",
    )
    genesis_cursor = {
        "source_ordinal": 0,
        "redacted_utf8_offset": 0,
        "prefix_digest": GENESIS_CURSOR_PREFIX_DIGEST,
    }
    target_cursor = SourceCursor(1, 10, _hash("pg-save:cursor-1"))
    lease = {
        "project": project,
        "version_key": version,
        "session_id_hash": session_hash,
        "owner": "neurons-pi-worker:job-1",
        "generation": 1,
        "lease_epoch": 1,
        "committed_cursor": genesis_cursor,
    }
    window = {
        "project": project,
        "session_id_hash": session_hash,
        "window_id": window_id,
        "provider": "synthetic-provider",
        "observed_source_revision": "rev-1",
        "source_locator_hash": locator_hash,
    }
    result = ExtractionResult(
        window_id=window_id,
        operation_id=op_id,
        extractor_version=correction_cli.DEFAULT_EXTRACTOR_VERSION,
        prompt_version=correction_cli.DEFAULT_PROMPT_VERSION,
        operation_kind="window",
        entities=(),
        facts=(),
    )
    safe_out = _pi_version_safe_output(window, result)
    meta = _pi_window_metadata(window, project, session_hash, window_id)
    target_dict = {
        "source_ordinal": target_cursor.source_ordinal,
        "redacted_utf8_offset": target_cursor.redacted_utf8_offset,
        "prefix_digest": target_cursor.prefix_digest,
    }
    digest = _pi_version_output_hash(safe_out, meta, target_dict)
    stable_registry = [{"write_version_key": version, "generation": 1, "transition_state": "stable"}]
    matching_lease = [{"committed_cursor": genesis_cursor}]
    matching_saved = [
        {
            "session_id_hash": session_hash,
            "generation": 1,
            "lease_epoch": 1,
            "output_hash": digest,
            "output_json": _json_text(safe_out),
            "window_metadata": _json_text(meta),
            "target_cursor": _json_text(target_dict),
        }
    ]

    def _run_save_with(responses: list[list[dict]], *, result_override=None):
        pg = PgVectorStore(dsn="offline-test-only")
        pg._open_connection = lambda: _Conn(responses)  # type: ignore[method-assign]
        with pytest.raises(PiExtractionSaveError) as excinfo:
            pg.save_fenced_pi_extraction(
                lease, window, result_override or result, target_cursor
            )
        assert isinstance(excinfo.value, RuntimeError)
        return excinfo.value

    # 1. Version mismatch
    wrong_ver_op = stable_operation_id(window_id, "other-ext", "other-prompt", "window")
    ver_exc = _run_save_with(
        [],
        result_override=ExtractionResult(
            window_id=window_id,
            operation_id=wrong_ver_op,
            extractor_version="other-ext",
            prompt_version="other-prompt",
            operation_kind="window",
            entities=(),
            facts=(),
        ),
    )
    assert ver_exc.detail_kind == "pg_save_output_version_mismatch"

    # 2. Registry unavailable
    assert _run_save_with([[]]).detail_kind == "pg_save_registry_unavailable"

    # 3. Lease missing or expired
    assert (
        _run_save_with([stable_registry, []]).detail_kind
        == "pg_save_lease_missing_or_expired"
    )

    # 4. Concurrent same-owner race moved committed_cursor
    stale_cursor = {
        "source_ordinal": 2,
        "redacted_utf8_offset": 40,
        "prefix_digest": _hash("moved"),
    }
    assert (
        _run_save_with([stable_registry, [{"committed_cursor": stale_cursor}]]).detail_kind
        == "pg_save_lease_cursor_stale"
    )

    # 5. Output missing after insert
    assert (
        _run_save_with([stable_registry, matching_lease, [], []]).detail_kind
        == "pg_save_output_missing_after_insert"
    )

    # 6. Output scope conflict (e.g., different lease_epoch won ON CONFLICT DO NOTHING)
    scope_conflict = [{**matching_saved[0], "lease_epoch": 2}]
    assert (
        _run_save_with([stable_registry, matching_lease, [], scope_conflict]).detail_kind
        == "pg_save_output_scope_conflict"
    )

    # 7. Output content conflict (same lease_epoch/owner concurrent insert with different digest)
    content_conflict = [{**matching_saved[0], "output_hash": "0" * 64}]
    assert (
        _run_save_with([stable_registry, matching_lease, [], content_conflict]).detail_kind
        == "pg_save_output_content_conflict"
    )

    # 8. Lease expired between insert and verification
    assert (
        _run_save_with([stable_registry, matching_lease, [], matching_saved, []]).detail_kind
        == "pg_save_lease_expired_after_insert"
    )

    # End-to-end through run_pi_window_pipeline when concurrent worker committed and advanced cursor.
    snapshot = pilot_runner._snapshot((pilot_runner._record(0),), revision="pg-save-race-rev")
    race_pg = PgVectorStore(dsn="offline-test-only")
    race_pg._open_connection = lambda: _Conn([stable_registry, [{"committed_cursor": stale_cursor}]])  # type: ignore[method-assign]
    race_pg.read_pi_version_snapshot = lambda proj: SimpleNamespace(  # type: ignore[method-assign]
        project=proj,
        active_version_key=version,
        write_version_key=version,
        generation=1,
        registry_epoch=1,
    )
    race_pg.pending_pi_graph_action = lambda *_a, **_k: None  # type: ignore[method-assign]
    race_pg.acquire_fenced_pi_lease = lambda proj, sid, owner, _ttl, *, version_key, generation: {  # type: ignore[method-assign]
        "project": proj,
        "version_key": version_key,
        "session_id_hash": sid,
        "owner": owner,
        "generation": generation,
        "lease_epoch": 1,
        "committed_cursor": genesis_cursor,
    }
    race_pg.load_fenced_unpromoted_pi_operations = lambda _lease: ()  # type: ignore[method-assign]
    race_pg.load_fenced_committed_pi_receipt = lambda *_a, **_k: None  # type: ignore[method-assign]
    race_pg.load_fenced_pi_extraction = lambda *_a, **_k: None  # type: ignore[method-assign]
    race_pg.renew_fenced_pi_lease = lambda *_a, **_k: None  # type: ignore[method-assign]

    pipeline_report = correction_cli.run_pi_window_pipeline(
        pg=race_pg,
        store=PiNeo4jStore(driver=_FakeDriver(), read_allowlist=(project,)),
        client=pilot_runner._FixtureClient(),
        snapshot=snapshot,
        project=project,
        owner="neurons-pi-worker:job-race",
    )
    assert pipeline_report["status"] == "failed"
    assert pipeline_report["reason_code"] == "PiExtractionSaveError"
    diag = pipeline_report["error_diagnostics"]
    assert diag["stage"] == "pg_save"
    assert diag["error_class"] == "PiExtractionSaveError"
    assert diag["detail_kind"] == "pg_save_lease_cursor_stale"
    assert diag["top_frame"] == "pi_checkpoint_store.py:save_fenced_pi_extraction"
    assert session_hash not in json.dumps(diag)

    # End-to-end pg_save_output_content_conflict: concurrent same-scope insert committed different content.
    class _ContentConflictCur:
        def __init__(self) -> None:
            self._rows: list[dict] = []
            self._inserted: tuple = ()

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def execute(self, sql, params=()):
            self._rows = []
            if "FROM pi_project_version_registry" in sql:
                self._rows = list(stable_registry)
            elif "FROM pi_version_session_leases" in sql and "FOR UPDATE" in sql:
                self._rows = list(matching_lease)
            elif "INSERT INTO pi_version_extraction_outputs" in sql:
                self._inserted = tuple(params)
            elif "FROM pi_version_extraction_outputs" in sql:
                (
                    _proj,
                    _ver,
                    sess,
                    generation,
                    epoch,
                    _win,
                    _op,
                    metadata_json,
                    target_json,
                    output_text,
                    _digest,
                ) = self._inserted
                self._rows = [
                    {
                        "session_id_hash": sess,
                        "generation": generation,
                        "lease_epoch": epoch,
                        "output_hash": "0" * 64,
                        "output_json": output_text,
                        "window_metadata": metadata_json,
                        "target_cursor": target_json,
                    }
                ]
            elif "FROM pi_version_session_leases" in sql:
                self._rows = [{"ok": 1}]

        def fetchone(self):
            return self._rows.pop(0) if self._rows else None

    class _ContentConflictConn:
        def __init__(self) -> None:
            self._cur = _ContentConflictCur()

        def cursor(self):
            return self._cur

        def commit(self):
            pass

        def rollback(self):
            pass

        def close(self):
            pass

    conflict_pg = PgVectorStore(dsn="offline-test-only")
    conflict_pg._open_connection = lambda: _ContentConflictConn()  # type: ignore[method-assign]
    conflict_pg.read_pi_version_snapshot = lambda proj: SimpleNamespace(  # type: ignore[method-assign]
        project=proj,
        active_version_key=version,
        write_version_key=version,
        generation=1,
        registry_epoch=1,
    )
    conflict_pg.pending_pi_graph_action = lambda *_a, **_k: None  # type: ignore[method-assign]
    conflict_pg.acquire_fenced_pi_lease = lambda proj, sid, owner, _ttl, *, version_key, generation: {  # type: ignore[method-assign]
        "project": proj,
        "version_key": version_key,
        "session_id_hash": sid,
        "owner": owner,
        "generation": generation,
        "lease_epoch": 1,
        "committed_cursor": genesis_cursor,
    }
    conflict_pg.load_fenced_unpromoted_pi_operations = lambda _lease: ()  # type: ignore[method-assign]
    conflict_pg.load_fenced_committed_pi_receipt = lambda *_a, **_k: None  # type: ignore[method-assign]
    conflict_pg.load_fenced_pi_extraction = lambda *_a, **_k: None  # type: ignore[method-assign]
    conflict_pg.renew_fenced_pi_lease = lambda *_a, **_k: None  # type: ignore[method-assign]

    conflict_report = correction_cli.run_pi_window_pipeline(
        pg=conflict_pg,
        store=PiNeo4jStore(driver=_FakeDriver(), read_allowlist=(project,)),
        client=pilot_runner._FixtureClient(),
        snapshot=snapshot,
        project=project,
        owner="neurons-pi-worker:job-conflict",
    )
    assert conflict_report["status"] == "failed"
    assert conflict_report["reason_code"] == "PiExtractionSaveError"
    conflict_diag = conflict_report["error_diagnostics"]
    assert conflict_diag["stage"] == "pg_save"
    assert conflict_diag["detail_kind"] == "pg_save_output_content_conflict"
    assert session_hash not in json.dumps(conflict_diag)

    # Distinct per-run owners isolate concurrent workers via already_running instead of same-owner re-entry.
    fake_pg = _FakePg()
    lease_1 = fake_pg.acquire_fenced_pi_lease(
        project,
        session_hash,
        "neurons-pi-worker:job-1",
        900,
        version_key=fake_pg.version,
        generation=fake_pg.generation,
    )
    assert lease_1 is not None
    # Same owner re-acquires active lease (needed by timeline projector in same process).
    assert (
        fake_pg.acquire_fenced_pi_lease(
            project,
            session_hash,
            "neurons-pi-worker:job-1",
            900,
            version_key=fake_pg.version,
            generation=fake_pg.generation,
        )
        is not None
    )
    # Distinct owner from a concurrent job is cleanly rejected -> already_running.
    assert (
        fake_pg.acquire_fenced_pi_lease(
            project,
            session_hash,
            "neurons-pi-worker:job-2",
            900,
            version_key=fake_pg.version,
            generation=fake_pg.generation,
        )
        is None
    )
    assert build_safe_gap_diagnostic(ver_exc, stage="pg_save")["error_class"] == "PiExtractionSaveError"


def test_backfill_mixed_plan_rows_invoke_pipeline_once_with_actual_hash(monkeypatch) -> None:
    from types import SimpleNamespace

    from agent_knowledge.llm_brain_core.pi_compact import couchdb_backfill
    from agent_knowledge.llm_brain_core.pi_compact.models import stable_pi_version_key

    plan_hash = _hash("plan:mix-valid")
    actual_hash = _hash("couch:mix-actual")
    base = InMemoryCouchDBSourceStore()
    base.put(_remapped_session_doc(plan_hash=plan_hash, actual_hash=actual_hash))
    base.put(
        _build_chunk_doc(
            session_hash=actual_hash,
            chunk_id="c_mix",
            turn_start=1,
            turn_end=2,
            turns=[("user", "hello mixed"), ("assistant", "hi mixed")],
        )
    )
    no_chunks_hash = _hash("codex:mix-no-chunks")
    base.put(
        build_transcript_session_document(
            session=TranscriptSession(
                session_id_hash=no_chunks_hash,
                provider="codex",
                project="neurons",
                started_at="2026-01-01T00:00:00Z",
                ended_at="2026-01-01T00:05:00Z",
                source_locator_hash=_hash("/private/mix-no-chunks.jsonl"),
                observed_at_start="2026-01-01T00:00:00Z",
                observed_at_end="2026-01-01T00:05:00Z",
            )
        )
    )
    missing_hash = _hash("codex:mix-missing")
    tracking = _NoFindAllDocsStore(base)

    pipeline_calls: list[str] = []

    def _pipeline(**kwargs):
        pipeline_calls.append(kwargs["snapshot"]["attestation"]["session_id_hash"])
        return {
            "status": "ok",
            "pg_committed": True,
            "counts": {"windows_promoted": 1, "windows_blocked": 0},
            "gaps": (),
            "skipped_operations": [],
        }

    class _FakePg:
        def read_pi_version_snapshot(self, project):
            version = stable_pi_version_key(
                couchdb_backfill.DEFAULT_EXTRACTOR_VERSION,
                couchdb_backfill.DEFAULT_PROMPT_VERSION,
            )
            return SimpleNamespace(
                project=project,
                active_version_key=version,
                write_version_key=version,
                generation=1,
            )

        def acquire_fenced_pi_lease(self, project, sid, *_a, **_k):
            return {"project": project, "session_id_hash": sid}

        def find_fenced_timeline_receipt(self, _lease):
            return _hash("mix-win"), _hash("mix-op")

        def fenced_promoted_pi_support_ordinals(self, *_a, **_k):
            return {1, 2}

        def begin_fenced_pi_graph_action(self, *_a, phase="", action_id="", **_k):
            return {"phase": phase, "action_id": action_id}

        def finish_fenced_pi_graph_action(self, *_a, **_k):
            return None

    class _FakeTimelineStore:
        def reconcile_session_action(self, *_a, **_k):
            return True

        def session_timeline_is_current(self, *_a, **_k):
            return False

        def stage_session_timeline(self, *_a, **_k):
            pass

        def promote_session_timeline(self, *_a, **_k):
            pass

    monkeypatch.setattr(couchdb_backfill, "run_pi_window_pipeline", _pipeline)
    report = couchdb_backfill.run_couchdb_pi_backfill(
        source_store=tracking,
        pg=_FakePg(),
        store=_FakeTimelineStore(),
        client=object(),
        project="neurons",
        provider="codex",
        plan_session_hashes=[plan_hash, no_chunks_hash, missing_hash, "not-a-hash"],
        pi_alldocs_enum=True,
    )
    assert pipeline_calls == [actual_hash]
    assert plan_hash not in pipeline_calls
    assert report["status"] == "ok"
    assert report["pi"]["session_counts"]["healthy"] == 1
    resolution = report["plan_resolution"]
    assert resolution["input_targets"] == 4
    assert resolution["resolved_targets"] == 1
    assert resolution["skipped_targets"] == 3
    assert resolution["remapped_identities"] == 1
    assert resolution["filtered_no_chunks"] == 1
    assert resolution["skip_reasons"] == {
        "conversation_chunks_missing": 1,
        "session_doc_missing": 1,
        "plan_hash_invalid": 1,
    }


def test_plan_session_hashes_and_doc_id_overrides_conflict_fails_closed() -> None:
    from agent_knowledge.llm_brain_core.pi_compact.couchdb_feed import (
        PI_ALLDOCS_CONFIG_CONFLICT,
        CouchFeedError,
    )

    store, session_hash = _store_with_session(label="plan-docid-conflict")
    doc_id = f"transcript_session:{session_hash.split(':', 1)[1]}"
    with pytest.raises(CouchFeedError) as excinfo:
        iter_eligible_session_candidates(
            store,
            plan_session_hashes=[session_hash],
            session_doc_id_by_hash={session_hash: doc_id},
            pi_alldocs_enum=True,
        )
    assert excinfo.value.reason_code == PI_ALLDOCS_CONFIG_CONFLICT
    assert excinfo.value.detail_kind == "feed_selector_invalid"


def test_non_alldocs_doc_id_override_takes_exact_precedence_over_find() -> None:
    plan_a = _hash("plan:exact-a")
    plan_b = _hash("plan:exact-b")
    actual_hash = _hash("couch:exact-actual")
    plan_b_doc_id = f"transcript_session:{plan_b.split(':', 1)[1]}"
    base = InMemoryCouchDBSourceStore()
    base.put(_remapped_session_doc(plan_hash=plan_a, actual_hash=actual_hash))
    base.put(_remapped_session_doc(plan_hash=plan_b, actual_hash=actual_hash))
    base.put(
        _build_chunk_doc(
            session_hash=actual_hash,
            chunk_id="c_exact",
            turn_start=1,
            turn_end=2,
            turns=[("user", "hello exact"), ("assistant", "hi exact")],
        )
    )
    selection = iter_eligible_session_candidates(
        base,
        allowlist_session_hashes=[actual_hash],
        session_doc_id_by_hash={actual_hash: plan_b_doc_id},
        pi_alldocs_enum=False,
        limit=10,
    )
    assert len(selection.candidates) == 1
    candidate = selection.candidates[0]
    assert candidate.session_id_hash == actual_hash
    assert candidate.session_doc_id == plan_b_doc_id


def test_resolve_pi_plan_targets_pinned_active_revision_project_overrides_legacy_doc() -> None:
    from agent_knowledge.couchdb_source.document_model import (
        active_source_revision_pointer_doc_id,
    )
    from agent_knowledge.llm_brain_core.pi_compact.couchdb_feed import (
        PLAN_SKIP_SCOPE_MISMATCH,
        resolve_pi_plan_targets,
    )

    pinned_hash = _hash("codex:pinned-proj-override")
    pinned_hex = pinned_hash.split(":", 1)[1]
    base = InMemoryCouchDBSourceStore()
    legacy_doc = build_transcript_session_document(
        session=TranscriptSession(
            session_id_hash=pinned_hash,
            provider="codex",
            project="neurons",
            started_at="2026-01-01T00:00:00Z",
            ended_at="2026-01-01T00:05:00Z",
            source_locator_hash=_hash("/private/pinned-proj.jsonl"),
            observed_at_start="2026-01-01T00:00:00Z",
            observed_at_end="2026-01-01T00:05:00Z",
        )
    )
    base.put(legacy_doc)
    active_session_doc = dict(legacy_doc)
    active_session_doc["_id"] = f"transcript_session:snapshot:{pinned_hex}"
    active_session_doc["project"] = "other-proj"
    base.put(active_session_doc)
    active_chunk_doc = _build_chunk_doc(
        session_hash=pinned_hash,
        chunk_id="c_pinned",
        turn_start=1,
        turn_end=2,
        turns=[("user", "pinned hello"), ("assistant", "pinned hi")],
    )
    active_chunk_doc["_id"] = f"conversation_chunk:snapshot:{pinned_hex}:c_pinned"
    base.put(active_chunk_doc)
    manifest_id = f"source_revision_manifest:{pinned_hex}:rev-1"
    base.put(
        {
            "_id": manifest_id,
            "doc_type": SourceDocType.SOURCE_REVISION_MANIFEST,
            "session_id_hash": pinned_hash,
            "members": [
                {
                    "source_document_id": active_session_doc["_id"],
                    "source_doc_type": SourceDocType.TRANSCRIPT_SESSION,
                },
                {
                    "source_document_id": active_chunk_doc["_id"],
                    "source_doc_type": SourceDocType.CONVERSATION_CHUNK,
                },
            ],
        }
    )
    base.put(
        {
            "_id": active_source_revision_pointer_doc_id(pinned_hash),
            "doc_type": SourceDocType.ACTIVE_SOURCE_REVISION,
            "session_id_hash": pinned_hash,
            "manifest_id": manifest_id,
        }
    )
    resolution = resolve_pi_plan_targets(
        base,
        [pinned_hash],
        project="neurons",
        provider="codex",
    )
    assert resolution.targets == ()
    assert dict(resolution.skip_reason_counts) == {PLAN_SKIP_SCOPE_MISMATCH: 1}


def _front_matter_test_body(
    session_hash: str,
    content: str,
    *,
    start: int = 1,
    end: int = 2,
    schema: bool = True,
    result_type: str = "conversation_chunk",
    part_index: int = 1,
    part_count: int = 1,
    front_session_hash: str | None = None,
) -> str:
    lines = ["---"]
    if schema:
        lines.append("schema_version: agent_knowledge_document.v2")
    if result_type:
        lines.append(f"result_type: {result_type}")
    lines.extend(
        [
            f"session_id_hash: {front_session_hash if front_session_hash is not None else session_hash}",
            f"turn_start_index: {start}",
            f"turn_end_index: {end}",
            f"part_index: {part_index}",
            f"part_count: {part_count}",
            "provenance:",
            "  capture_request_id: synthetic-test-request",
            "  session_id_hash: sha256:0000000000000000000000000000000000000000000000000000000000000000",
            "retrieval_hints:",
            "  questions: []",
            "  tags:",
            "    - synthetic",
            "retention:",
            "  policy: test_retention",
            "---",
            content,
        ]
    )
    return "\n".join(lines)


def _body_chunk_test_doc(
    *,
    session_hash: str,
    chunk_id: str,
    body: str,
    turn_start: int = 1,
    turn_end: int = 2,
    part_index: int = 1,
    part_count: int = 1,
) -> dict:
    return build_conversation_chunk_document(
        chunk=TranscriptChunk(
            chunk_id=chunk_id,
            session_id_hash=session_hash,
            provider="codex",
            project="neurons",
            turn_start_index=turn_start,
            turn_end_index=turn_end,
            redacted_text=body,
            content_hash=sha256_hash(body),
            part_index=part_index,
            part_count=part_count,
            observed_at_start="2026-01-01T00:00:00Z",
            observed_at_end="2026-01-01T00:10:00Z",
        )
    )


def _store_with_body_chunks(
    *,
    label: str,
    chunks: list[tuple[str, int, int]],
) -> tuple[InMemoryCouchDBSourceStore, str]:
    store = InMemoryCouchDBSourceStore()
    session_hash = _hash(f"codex:{label}")
    store.put(
        build_transcript_session_document(
            session=TranscriptSession(
                session_id_hash=session_hash,
                provider="codex",
                project="neurons",
                started_at="2026-01-01T00:00:00Z",
                ended_at="2026-01-01T00:10:00Z",
                source_locator_hash=_hash(f"/private/{label}.jsonl"),
                observed_at_start="2026-01-01T00:00:00Z",
                observed_at_end="2026-01-01T00:10:00Z",
            )
        )
    )
    for index, (body, turn_start, turn_end) in enumerate(chunks, start=1):
        store.put(
            _body_chunk_test_doc(
                session_hash=session_hash,
                chunk_id=f"chunk_{index}",
                body=body,
                turn_start=turn_start,
                turn_end=turn_end,
            )
        )
    return store, session_hash


def test_empty_front_matter_preserves_legacy_chunk_parsing() -> None:
    session_hash = _hash("codex:empty-frontmatter")
    legacy = _chunk_body(session_hash, 1, [("user", "hello"), ("assistant", "hi")])
    legacy_store = _store_with_raw_body(legacy, label="empty-frontmatter", turn_end_index=2)
    empty_hash = _hash("codex:literal-empty-frontmatter")
    empty_legacy = _chunk_body(empty_hash, 1, [("user", "hello"), ("assistant", "hi")])
    empty_store = _store_with_raw_body(
        f"---\n---\n{empty_legacy}",
        label="literal-empty-frontmatter",
        turn_end_index=2,
    )

    legacy_selection = iter_eligible_session_candidates(
        legacy_store, limit=1, require_tool_evidence=False
    )
    empty_selection = iter_eligible_session_candidates(
        empty_store, limit=1, require_tool_evidence=False
    )

    assert legacy_selection.exclusions == ()
    assert empty_selection.exclusions == ()
    assert [
        (turn.ordinal, turn.role, turn.redacted_text)
        for turn in empty_selection.candidates[0].turns
    ] == [
        (turn.ordinal, turn.role, turn.redacted_text)
        for turn in legacy_selection.candidates[0].turns
    ]


def test_rich_yaml_front_matter_transcript_role_lines_are_parsed() -> None:
    label = "rich-role-lines"
    session_hash = _hash(f"codex:{label}")
    content = (
        "# Conversation Chunk\n\n"
        "## Context\n\n"
        "- provider: codex\n"
        f"- session_id_hash: {session_hash}\n\n"
        "## Transcript\n"
        "User: first question\n"
        "assistant: first answer\n"
        "system: hidden context\n"
        "tool: hidden tool output\n"
        "USER: second question\n"
        "Assistant:\n"
        "multiline answer\n"
        "continued answer line\n"
    )
    body = _front_matter_test_body(session_hash, content, start=7, end=10)
    store, _ = _store_with_body_chunks(label=label, chunks=[(body, 7, 10)])

    selection = iter_eligible_session_candidates(
        store, limit=1, require_tool_evidence=False
    )

    assert selection.exclusions == ()
    turns = selection.candidates[0].turns
    assert [turn.role for turn in turns] == ["user", "assistant", "user", "assistant"]
    assert [turn.ordinal for turn in turns] == [1, 2, 3, 4]
    assert turns[0].redacted_text == "first question"
    assert turns[-1].redacted_text == "multiline answer\ncontinued answer line"
    assert all("hidden" not in turn.redacted_text for turn in turns)


def test_rich_front_matter_direct_role_lines_and_generic_front_matter_parse() -> None:
    label = "rich-direct-roles"
    session_hash = _hash(f"codex:{label}")
    direct = _front_matter_test_body(
        session_hash,
        (
            "# Conversation Chunk\n\n"
            "## Context\n\n"
            "- provider: codex\n"
            f"- session_id_hash: {session_hash}\n\n"
            "user: direct hello\n"
            "assistant: direct answer\n"
        ),
    )
    direct_store, _ = _store_with_body_chunks(label=label, chunks=[(direct, 1, 2)])

    direct_selection = iter_eligible_session_candidates(
        direct_store, limit=1, require_tool_evidence=False
    )

    assert direct_selection.exclusions == ()
    assert [
        (turn.ordinal, turn.role, turn.redacted_text)
        for turn in direct_selection.candidates[0].turns
    ] == [(1, "user", "direct hello"), (2, "assistant", "direct answer")]

    generic_label = "generic-frontmatter"
    generic_hash = _hash(f"codex:{generic_label}")
    generic = _front_matter_test_body(
        generic_hash,
        "user: generic hello\nassistant: generic answer\n",
        start=7,
        end=8,
        schema=False,
    )
    generic_store, _ = _store_with_body_chunks(
        label=generic_label,
        chunks=[(generic, 7, 8)],
    )

    generic_selection = iter_eligible_session_candidates(
        generic_store, limit=1, require_tool_evidence=False
    )

    assert generic_selection.exclusions == ()
    assert [turn.ordinal for turn in generic_selection.candidates[0].turns] == [7, 8]


def test_packed_chunk_text_and_turn_heading_formats_exclude_tool_events() -> None:
    from agent_knowledge.session_memory.transcript_model import TranscriptToolEvent, TranscriptTurn
    from agent_knowledge.session_memory.transcript_packer import pack_conversation_chunk_document

    for label, use_chunk_text in (
        ("packed-chunk-text", True),
        ("packed-turn-headings", False),
    ):
        session_hash = _hash(f"codex:{label}")
        session = TranscriptSession(
            session_id_hash=session_hash,
            provider="codex",
            project="neurons",
            started_at="2026-01-01T00:00:00Z",
            ended_at="2026-01-01T00:10:00Z",
            source_locator_hash=_hash(f"/private/{label}.jsonl"),
        )
        turns = [
            TranscriptTurn(
                turn_id_hash=_hash(f"{label}:turn1"),
                session_id_hash=session_hash,
                turn_index=1,
                role="user",
                observed_at="2026-01-01T00:00:00Z",
                redacted_text="packed hello",
            ),
            TranscriptTurn(
                turn_id_hash=_hash(f"{label}:turn2"),
                session_id_hash=session_hash,
                turn_index=2,
                role="assistant",
                observed_at="2026-01-01T00:01:00Z",
                redacted_text="packed answer",
            ),
        ]
        tool_event = TranscriptToolEvent(
            tool_event_id_hash=_hash(f"{label}:tool"),
            turn_id_hash=turns[0].turn_id_hash,
            event_index=1,
            tool_name="exec",
            event_type="call",
            redacted_summary="TOOL_EVENT_SHOULD_NOT_APPEAR",
        )
        packed = pack_conversation_chunk_document(
            session=session,
            turns=turns,
            tool_events=[tool_event],
            chunk_id=f"chunk-{label}",
            chunk_redacted_text=(
                _chunk_body(session_hash, 1, [("user", "packed hello"), ("assistant", "packed answer")])
                if use_chunk_text
                else ""
            ),
        )
        store, _ = _store_with_body_chunks(label=label, chunks=[(packed.body, 1, 2)])

        selection = iter_eligible_session_candidates(
            store, limit=1, require_tool_evidence=False
        )

        assert selection.exclusions == ()
        parsed_turns = selection.candidates[0].turns
        assert [turn.role for turn in parsed_turns] == ["user", "assistant"]
        assert [turn.redacted_text for turn in parsed_turns] == [
            "packed hello",
            "packed answer",
        ]
        assert "TOOL_EVENT_SHOULD_NOT_APPEAR" not in "\n".join(
            turn.redacted_text for turn in parsed_turns
        )


def test_chunk_text_blank_separated_legacy_headers_parse_and_mismatch_fails_closed() -> None:
    from agent_knowledge.llm_brain_core.pi_compact.couchdb_feed import (
        EXCLUSION_CHUNKS_UNPARSEABLE,
    )

    def build_selection(*, label: str, inner_session_hash: str):
        session_hash = _hash(f"codex:{label}")
        inner = (
            f"session_id_hash: {inner_session_hash}\n\n"
            "turn_start_index: 1\n\n"
            "user: canonical chunk hello\n\n"
            "assistant: canonical chunk answer"
        )
        body = _front_matter_test_body(
            session_hash,
            f"## Turns\n\n### Chunk Text\n{inner}\n",
        )
        store, _ = _store_with_body_chunks(label=label, chunks=[(body, 1, 2)])
        return iter_eligible_session_candidates(
            store, limit=1, require_tool_evidence=False
        )

    valid_selection = build_selection(
        label="chunk-text-canonical-spacing",
        inner_session_hash=_hash("codex:chunk-text-canonical-spacing"),
    )
    assert valid_selection.exclusions == ()
    assert [
        (turn.role, turn.redacted_text)
        for turn in valid_selection.candidates[0].turns
    ] == [
        ("user", "canonical chunk hello"),
        ("assistant", "canonical chunk answer"),
    ]

    bad_selection = build_selection(
        label="chunk-text-canonical-spacing-mismatch",
        inner_session_hash=_hash("codex:chunk-text-inner-wrong-hash"),
    )
    assert bad_selection.candidates == ()
    assert [item.reason_code for item in bad_selection.exclusions] == [
        EXCLUSION_CHUNKS_UNPARSEABLE
    ]


def test_multi_chunk_rich_front_matter_builds_snapshot_and_timeline() -> None:
    label = "rich-multi-chunk"
    session_hash = _hash(f"codex:{label}")
    first = _front_matter_test_body(
        session_hash,
        "## Transcript\nuser: chunk one question\nassistant: chunk one answer\n",
        start=1,
        end=2,
    )
    second = _front_matter_test_body(
        session_hash,
        "## Transcript\nuser: chunk two question\nassistant: chunk two answer\n",
        start=3,
        end=4,
    )
    store, _ = _store_with_body_chunks(
        label=label,
        chunks=[(first, 1, 2), (second, 3, 4)],
    )

    selection = iter_eligible_session_candidates(
        store, limit=1, require_tool_evidence=False
    )

    assert selection.exclusions == ()
    candidate = selection.candidates[0]
    ordinals = [turn.ordinal for turn in candidate.turns]
    assert ordinals == sorted(ordinals)
    assert len(ordinals) == len(set(ordinals)) == 4
    snapshot = build_source_snapshot(candidate)
    attestation, records = load_source_snapshot(snapshot)
    assert attestation.stream_complete is True
    assert len(records) == 4
    timeline = build_session_timeline(candidate, snapshot)
    assert {event.role for event in timeline.events} >= {"prompt", "response"}


def test_front_matter_prose_is_unparseable_not_missing_in_scan_and_plan() -> None:
    from agent_knowledge.llm_brain_core.pi_compact.couchdb_feed import (
        EXCLUSION_CHUNKS_UNPARSEABLE,
        resolve_pi_plan_targets,
    )

    label = "frontmatter-prose"
    session_hash = _hash(f"codex:{label}")
    body = _front_matter_test_body(
        session_hash,
        "## Transcript\nthis is plain prose without roles\nmore non-dialogue prose\n",
    )
    store, _ = _store_with_body_chunks(label=label, chunks=[(body, 1, 2)])

    selection = iter_eligible_session_candidates(
        store, limit=1, require_tool_evidence=False
    )
    resolution = resolve_pi_plan_targets(store, [session_hash])

    assert selection.candidates == ()
    assert [item.reason_code for item in selection.exclusions] == [
        EXCLUSION_CHUNKS_UNPARSEABLE
    ]
    assert resolution.targets == ()
    assert dict(resolution.skip_reason_counts) == {EXCLUSION_CHUNKS_UNPARSEABLE: 1}
    assert resolution.missing_chunks_count == 0
    assert resolution.public_summary()["filtered_no_chunks"] == 0

def test_front_matter_heading_colon_and_leading_prose_parse() -> None:
    from agent_knowledge.llm_brain_core.pi_compact.couchdb_feed import (
        EXCLUSION_CHUNKS_UNPARSEABLE,
    )

    label = "turn-heading-colon"
    session_hash = _hash(f"codex:{label}")
    body = _front_matter_test_body(
        session_hash,
        "### Turn 1 user: heading hello\n### Turn 2 assistant:\nheading answer\n",
    )
    store, _ = _store_with_body_chunks(label=label, chunks=[(body, 1, 2)])
    selection = iter_eligible_session_candidates(
        store, limit=1, require_tool_evidence=False
    )
    assert selection.exclusions == ()
    assert [
        (turn.ordinal, turn.role, turn.redacted_text)
        for turn in selection.candidates[0].turns
    ] == [
        (1, "user", "heading hello"),
        (2, "assistant", "heading answer"),
    ]

    prose_label = "leading-prose"
    prose_hash = _hash(f"codex:{prose_label}")
    prose_body = _front_matter_test_body(
        prose_hash,
        "## Transcript\nConversation transcript below\n"
        "user: prose hello\nassistant: prose answer\n",
    )
    prose_store, _ = _store_with_body_chunks(
        label=prose_label, chunks=[(prose_body, 1, 2)]
    )
    prose_selection = iter_eligible_session_candidates(
        prose_store, limit=1, require_tool_evidence=False
    )
    assert prose_selection.exclusions == ()
    assert [
        (turn.ordinal, turn.role, turn.redacted_text)
        for turn in prose_selection.candidates[0].turns
    ] == [
        (1, "user", "prose hello"),
        (2, "assistant", "prose answer"),
    ]

    # A dropped preamble that the declared range cannot account for must
    # stay fail-closed instead of shifting ordinals.
    mismatch_label = "leading-prose-mismatch"
    mismatch_hash = _hash(f"codex:{mismatch_label}")
    mismatch_body = _front_matter_test_body(
        mismatch_hash,
        "## Transcript\nConversation transcript below\n"
        "user: prose hello\nassistant: prose answer\n",
        start=1,
        end=3,
    )
    mismatch_store, _ = _store_with_body_chunks(
        label=mismatch_label, chunks=[(mismatch_body, 1, 2)]
    )
    mismatch_selection = iter_eligible_session_candidates(
        mismatch_store, limit=1, require_tool_evidence=False
    )
    assert mismatch_selection.candidates == ()
    assert [item.reason_code for item in mismatch_selection.exclusions] == [
        EXCLUSION_CHUNKS_UNPARSEABLE
    ]


def test_tool_only_jsonl_chunk_is_unparseable_not_missing_in_scan_and_plan() -> None:
    from agent_knowledge.llm_brain_core.pi_compact.couchdb_feed import (
        EXCLUSION_CHUNKS_UNPARSEABLE,
        resolve_pi_plan_targets,
    )

    label = "tool-only-jsonl"
    session_hash = _hash(f"codex:{label}")
    body = _front_matter_test_body(
        session_hash,
        (
            "## Transcript\n"
            '{"type":"response_item","timestamp":"2026-01-01T00:00:10Z","payload":{"type":"custom_tool_call","name":"exec","call_id":"x1","input":"pytest -q"}}\n'
            '{"type":"response_item","timestamp":"2026-01-01T00:00:11Z","payload":{"type":"custom_tool_call_output","call_id":"x1","output":"1 passed"}}\n'
        ),
    )
    store, _ = _store_with_body_chunks(label=label, chunks=[(body, 1, 1)])

    selection = iter_eligible_session_candidates(
        store, limit=1, require_tool_evidence=False
    )
    resolution = resolve_pi_plan_targets(store, [session_hash])

    assert selection.candidates == ()
    assert [item.reason_code for item in selection.exclusions] == [
        EXCLUSION_CHUNKS_UNPARSEABLE
    ]
    assert resolution.targets == ()
    assert dict(resolution.skip_reason_counts) == {EXCLUSION_CHUNKS_UNPARSEABLE: 1}
    assert resolution.missing_chunks_count == 0


def test_tool_only_first_chunk_combines_with_dialogue_chunk_in_scan_and_plan() -> None:
    from agent_knowledge.llm_brain_core.pi_compact.couchdb_feed import resolve_pi_plan_targets

    label = "tool-plus-dialogue"
    session_hash = _hash(f"codex:{label}")
    tool_only = _front_matter_test_body(
        session_hash,
        (
            "## Transcript\n"
            '{"type":"response_item","timestamp":"2026-01-01T00:00:10Z","payload":{"type":"function_call","name":"exec","call_id":"x1","arguments":"{}"}}\n'
        ),
        start=1,
        end=1,
    )
    dialogue = _front_matter_test_body(
        session_hash,
        "## Transcript\nuser: after tool\nassistant: answer after tool\n",
        start=2,
        end=3,
    )
    store, _ = _store_with_body_chunks(
        label=label,
        chunks=[(tool_only, 1, 1), (dialogue, 2, 3)],
    )

    selection = iter_eligible_session_candidates(
        store, limit=1, require_tool_evidence=False
    )
    resolution = resolve_pi_plan_targets(store, [session_hash])

    assert selection.exclusions == ()
    assert [turn.role for turn in selection.candidates[0].turns] == ["user", "assistant"]
    assert len(resolution.targets) == 1
    assert resolution.skips == ()


def test_embedded_legacy_chunk_text_session_hash_mismatch_fails_closed() -> None:
    from agent_knowledge.llm_brain_core.pi_compact.couchdb_feed import (
        EXCLUSION_CHUNKS_UNPARSEABLE,
    )

    label = "embedded-legacy-hash-mismatch"
    session_hash = _hash(f"codex:{label}")
    wrong_hash = _hash("codex:embedded-wrong-hash")
    inner = (
        f"session_id_hash: {wrong_hash}\n"
        "turn_start_index: 1\n\n"
        "user: embedded hello\n\n"
        "assistant: embedded answer"
    )
    body = _front_matter_test_body(
        session_hash,
        f"## Turns\n\n### Chunk Text\n{inner}\n",
    )
    store, _ = _store_with_body_chunks(label=label, chunks=[(body, 1, 2)])

    selection = iter_eligible_session_candidates(
        store, limit=1, require_tool_evidence=False
    )

    assert selection.candidates == ()
    assert [item.reason_code for item in selection.exclusions] == [
        EXCLUSION_CHUNKS_UNPARSEABLE
    ]


def test_front_matter_session_hash_mismatch_fails_closed_unparseable() -> None:
    from agent_knowledge.llm_brain_core.pi_compact.couchdb_feed import (
        EXCLUSION_CHUNKS_UNPARSEABLE,
        resolve_pi_plan_targets,
    )

    label = "frontmatter-hash-mismatch"
    session_hash = _hash(f"codex:{label}")
    wrong_hash = _hash("codex:frontmatter-wrong-hash")
    body = _front_matter_test_body(
        session_hash,
        "## Transcript\nuser: hello\nassistant: hi\n",
        front_session_hash=wrong_hash,
    )
    store, _ = _store_with_body_chunks(label=label, chunks=[(body, 1, 2)])

    selection = iter_eligible_session_candidates(
        store, limit=1, require_tool_evidence=False
    )
    resolution = resolve_pi_plan_targets(store, [session_hash])

    assert selection.candidates == ()
    assert [item.reason_code for item in selection.exclusions] == [
        EXCLUSION_CHUNKS_UNPARSEABLE
    ]
    assert dict(resolution.skip_reason_counts) == {EXCLUSION_CHUNKS_UNPARSEABLE: 1}


class _PrefilterPageStore:
    list_all_docs_range = None

    def __init__(self, inner: InMemoryCouchDBSourceStore) -> None:
        self._inner = inner

    def find_session_page(self, *, session_id_hash, doc_type, bookmark="", page_size=16):
        del bookmark, page_size
        return self._inner.find_by_session(
            session_id_hash=session_id_hash,
            doc_type=doc_type,
        ), ""

    def __getattr__(self, name):
        return getattr(self._inner, name)


class _PrefilterFindBySessionStore:
    list_all_docs_range = None

    def __init__(self, inner: InMemoryCouchDBSourceStore) -> None:
        self._inner = inner

    def __getattr__(self, name):
        return getattr(self._inner, name)


def _seed_prefilter_consistency_store() -> tuple[InMemoryCouchDBSourceStore, str, str, str]:
    base = InMemoryCouchDBSourceStore()
    valid_hash = _hash("codex:prefilter-valid-rich")
    valid_body = _front_matter_test_body(
        valid_hash,
        "## Transcript\nuser: prefilter hello\nassistant: prefilter answer\n",
    )
    base.put(
        build_transcript_session_document(
            session=TranscriptSession(
                session_id_hash=valid_hash,
                provider="codex",
                project="neurons",
                started_at="2026-01-01T00:00:00Z",
                source_locator_hash=_hash("/private/prefilter-valid.jsonl"),
            )
        )
    )
    base.put(
        _body_chunk_test_doc(
            session_hash=valid_hash,
            chunk_id="prefilter_valid_chunk",
            body=valid_body,
        )
    )

    bad_hash = _hash("codex:prefilter-unparseable")
    bad_body = _front_matter_test_body(
        bad_hash,
        "## Transcript\nplain prose without any dialogue role\n",
    )
    base.put(
        build_transcript_session_document(
            session=TranscriptSession(
                session_id_hash=bad_hash,
                provider="codex",
                project="neurons",
                started_at="2026-01-01T00:00:00Z",
                source_locator_hash=_hash("/private/prefilter-bad.jsonl"),
            )
        )
    )
    base.put(
        _body_chunk_test_doc(
            session_hash=bad_hash,
            chunk_id="prefilter_bad_chunk",
            body=bad_body,
        )
    )

    missing_hash = _hash("codex:prefilter-chunkless")
    base.put(
        build_transcript_session_document(
            session=TranscriptSession(
                session_id_hash=missing_hash,
                provider="codex",
                project="neurons",
                started_at="2026-01-01T00:00:00Z",
                source_locator_hash=_hash("/private/prefilter-missing.jsonl"),
            )
        )
    )
    return base, valid_hash, bad_hash, missing_hash


def _pin_prefilter_session(
    store: InMemoryCouchDBSourceStore,
    *,
    session_hash: str,
    include_chunk: bool,
) -> None:
    from agent_knowledge.couchdb_source.document_model import active_source_revision_pointer_doc_id

    session_hex = session_hash.split(":", 1)[1]
    canonical_session_id = f"transcript_session:{session_hex}"
    active_session = dict(store._docs[canonical_session_id])
    active_session["_id"] = f"transcript_session:snapshot:{session_hex}"
    store.put(active_session)
    members = [
        {
            "source_document_id": active_session["_id"],
            "source_doc_type": SourceDocType.TRANSCRIPT_SESSION,
        }
    ]
    if include_chunk:
        canonical_chunk = next(
            doc
            for doc in store._docs.values()
            if doc.get("doc_type") == SourceDocType.CONVERSATION_CHUNK
            and doc.get("session_id_hash") == session_hash
            and not str(doc.get("_id") or "").startswith("conversation_chunk:snapshot:")
        )
        active_chunk = dict(canonical_chunk)
        active_chunk["_id"] = f"conversation_chunk:snapshot:{session_hex}:{canonical_chunk['chunk_id']}"
        store.put(active_chunk)
        members.append(
            {
                "source_document_id": active_chunk["_id"],
                "source_doc_type": SourceDocType.CONVERSATION_CHUNK,
            }
        )
    manifest_id = f"source_revision_manifest:{session_hex}:prefilter-rev"
    store.put(
        {
            "_id": manifest_id,
            "doc_type": SourceDocType.SOURCE_REVISION_MANIFEST,
            "session_id_hash": session_hash,
            "members": members,
        }
    )
    store.put(
        {
            "_id": active_source_revision_pointer_doc_id(session_hash),
            "doc_type": SourceDocType.ACTIVE_SOURCE_REVISION,
            "session_id_hash": session_hash,
            "manifest_id": manifest_id,
        }
    )


def test_plan_prefilter_parseability_is_consistent_across_all_chunk_lookup_paths() -> None:
    from agent_knowledge.llm_brain_core.pi_compact.couchdb_feed import (
        EXCLUSION_CHUNKS_UNPARSEABLE,
        EXCLUSION_NO_CHUNKS,
        resolve_pi_plan_targets,
    )

    for mode in ("pinned", "alldocs", "find_session_page", "find_by_session"):
        base, valid_hash, bad_hash, missing_hash = _seed_prefilter_consistency_store()
        if mode == "pinned":
            _pin_prefilter_session(base, session_hash=valid_hash, include_chunk=True)
            _pin_prefilter_session(base, session_hash=bad_hash, include_chunk=True)
            _pin_prefilter_session(base, session_hash=missing_hash, include_chunk=False)
            store = base
        elif mode == "alldocs":
            store = _NoFindAllDocsStore(base)
        elif mode == "find_session_page":
            store = _PrefilterPageStore(base)
        else:
            store = _PrefilterFindBySessionStore(base)

        resolution = resolve_pi_plan_targets(
            store,
            [valid_hash, bad_hash, missing_hash],
            use_alldocs=True if mode == "alldocs" else None,
        )

        assert [target.session_id_hash for target in resolution.targets] == [valid_hash], mode
        assert dict(resolution.skip_reason_counts) == {
            EXCLUSION_CHUNKS_UNPARSEABLE: 1,
            EXCLUSION_NO_CHUNKS: 1,
        }, mode
        assert resolution.missing_chunks_count == 1, mode
        assert resolution.public_summary()["filtered_no_chunks"] == 1, mode


def test_crlf_front_matter_role_lines_strip_tool_events() -> None:
    label = "crlf-frontmatter"
    session_hash = _hash(f"codex:{label}")
    body = _front_matter_test_body(
        session_hash,
        (
            "## Transcript\n"
            "user: crlf real question\n"
            "assistant: crlf real answer\n"
            "## Tool Events\n"
            "user: tool event text must not become a turn\n"
        ),
    ).replace("\n", "\r\n")
    store, _ = _store_with_body_chunks(label=label, chunks=[(body, 1, 2)])

    selection = iter_eligible_session_candidates(
        store, limit=1, require_tool_evidence=False
    )

    assert selection.exclusions == ()
    assert [
        (turn.role, turn.redacted_text)
        for turn in selection.candidates[0].turns
    ] == [
        ("user", "crlf real question"),
        ("assistant", "crlf real answer"),
    ]


def test_front_matter_split_turn_parts_merge_continuation_text() -> None:
    label = "frontmatter-split-parts"
    session_hash = _hash(f"codex:{label}")
    store = InMemoryCouchDBSourceStore()
    store.put(
        build_transcript_session_document(
            session=TranscriptSession(
                session_id_hash=session_hash,
                provider="codex",
                project="neurons",
                started_at="2026-01-01T00:00:00Z",
                ended_at="2026-01-01T00:10:00Z",
                source_locator_hash=_hash(f"/private/{label}.jsonl"),
                observed_at_start="2026-01-01T00:00:00Z",
                observed_at_end="2026-01-01T00:10:00Z",
            )
        )
    )
    first = _front_matter_test_body(
        session_hash,
        "## Transcript\nuser: split start\n",
        start=1,
        end=1,
        part_index=1,
        part_count=2,
    )
    second = _front_matter_test_body(
        session_hash,
        "## Transcript\nsplit continuation\n",
        start=1,
        end=1,
        part_index=2,
        part_count=2,
    )
    store.put(
        _body_chunk_test_doc(
            session_hash=session_hash,
            chunk_id="split_part_1",
            body=first,
            turn_start=1,
            turn_end=1,
            part_index=1,
            part_count=2,
        )
    )
    store.put(
        _body_chunk_test_doc(
            session_hash=session_hash,
            chunk_id="split_part_2",
            body=second,
            turn_start=1,
            turn_end=1,
            part_index=2,
            part_count=2,
        )
    )

    selection = iter_eligible_session_candidates(
        store, limit=1, require_tool_evidence=False
    )

    assert selection.exclusions == ()
    assert [
        (turn.ordinal, turn.role, turn.redacted_text, turn.part_index, turn.part_count)
        for turn in selection.candidates[0].turns
    ] == [(1, "user", "split startsplit continuation", 1, 1)]


def test_claude_code_jsonl_front_matter_parses_dialogue_and_skips_non_dialogue() -> None:
    label = "claude-jsonl-dialogue"
    session_hash = _hash(f"codex:{label}")
    records = [
        {"type": "system", "subtype": "init", "sessionId": "synthetic", "timestamp": "2026-01-01T00:00:00Z"},
        {"type": "progress", "subtype": "hook", "timestamp": "2026-01-01T00:00:01Z"},
        {
            "type": "user",
            "timestamp": "2026-01-01T00:00:02Z",
            "message": {"role": "user", "content": "claude question"},
        },
        {
            "type": "assistant",
            "timestamp": "2026-01-01T00:00:03Z",
            "message": {
                "role": "assistant",
                "content": [
                    {"type": "thinking", "thinking": "hidden"},
                    {"type": "text", "text": "claude answer"},
                    {"type": "tool_use", "name": "exec", "input": {}},
                    {"type": "tool_result", "content": "hidden"},
                ],
            },
        },
    ]
    body = _front_matter_test_body(
        session_hash,
        "## Transcript\n" + "\n".join(json.dumps(record, separators=(",", ":")) for record in records),
    )
    store, _ = _store_with_body_chunks(label=label, chunks=[(body, 1, 2)])

    selection = iter_eligible_session_candidates(store, limit=1, require_tool_evidence=False)

    assert selection.exclusions == ()
    assert [(turn.role, turn.redacted_text) for turn in selection.candidates[0].turns] == [
        ("user", "claude question"),
        ("assistant", "claude answer"),
    ]
    assert all("hidden" not in turn.redacted_text for turn in selection.candidates[0].turns)


def test_omp_gemini_and_direct_jsonl_front_matter_variants_parse() -> None:
    cases = {
        "omp-jsonl": (
            [
                {"type": "session", "id": "synthetic", "timestamp": "2026-01-01T00:00:00Z"},
                {"type": "message", "timestamp": "2026-01-01T00:00:01Z", "message": {"role": "user", "content": "omp question"}},
                {"type": "message", "message": {"role": "assistant", "timestamp": "2026-01-01T00:00:02Z", "content": [{"type": "thinking", "text": "hidden"}, {"type": "text", "text": "omp answer"}]}},
            ],
            [("user", "omp question"), ("assistant", "omp answer")],
        ),
        "gemini-jsonl": (
            [
                {"type": "user", "timestamp": "2026-01-01T00:00:01Z", "content": "gemini question"},
                {"type": "gemini", "lastUpdated": "2026-01-01T00:00:02Z", "content": [{"type": "text", "text": "gemini answer"}, {"type": "tool_use", "text": "hidden"}]},
                {"type": "model", "content": [{"type": "output_text", "text": "model answer"}]},
            ],
            [("user", "gemini question"), ("assistant", "gemini answer"), ("assistant", "model answer")],
        ),
        "direct-jsonl": (
            [
                {"role": "system", "content": "hidden"},
                {"role": "user", "content": "direct question", "timestamp": "2026-01-01T00:00:01Z"},
                {"role": "model", "content": [{"text": "direct answer"}], "created_at": "2026-01-01T00:00:02Z"},
            ],
            [("user", "direct question"), ("assistant", "direct answer")],
        ),
    }
    for label, (records, expected) in cases.items():
        session_hash = _hash(f"codex:{label}")
        body = _front_matter_test_body(
            session_hash,
            "## Transcript\n" + "\n".join(json.dumps(record, separators=(",", ":")) for record in records),
        )
        store, _ = _store_with_body_chunks(label=label, chunks=[(body, 1, len(expected))])

        selection = iter_eligible_session_candidates(store, limit=1, require_tool_evidence=False)

        assert selection.exclusions == ()
        assert [(turn.role, turn.redacted_text) for turn in selection.candidates[0].turns] == expected
        assert all("hidden" not in turn.redacted_text for turn in selection.candidates[0].turns)


def test_grok_updates_jsonl_coalesces_chunks_and_codex_string_content_parse() -> None:
    grok_label = "grok-updates-jsonl"
    grok_hash = _hash(f"codex:{grok_label}")
    grok_records = [
        {"timestamp": "2026-01-01T00:00:01Z", "params": {"update": {"sessionUpdate": "user_message_chunk", "content": {"text": "grok first "}}}},
        {"timestamp": "2026-01-01T00:00:02Z", "params": {"update": {"sessionUpdate": "user_message_chunk", "content": {"text": "question"}}}},
        {"timestamp": "2026-01-01T00:00:03Z", "params": {"update": {"sessionUpdate": "agent_thought_chunk", "content": {"text": "hidden"}}}},
        {"timestamp": "2026-01-01T00:00:04Z", "params": {"update": {"sessionUpdate": "agent_message_chunk", "content": {"text": "grok answer"}}}},
        {"timestamp": "2026-01-01T00:00:05Z", "params": {"update": {"sessionUpdate": "turn_completed"}}},
    ]
    grok_body = _front_matter_test_body(
        grok_hash,
        "## Transcript\n" + "\n".join(json.dumps(record, separators=(",", ":")) for record in grok_records),
    )
    grok_store, _ = _store_with_body_chunks(label=grok_label, chunks=[(grok_body, 1, 2)])

    grok_selection = iter_eligible_session_candidates(grok_store, limit=1, require_tool_evidence=False)

    assert grok_selection.exclusions == ()
    assert [(turn.role, turn.redacted_text) for turn in grok_selection.candidates[0].turns] == [
        ("user", "grok first question"),
        ("assistant", "grok answer"),
    ]

    codex_label = "codex-response-string-content"
    codex_hash = _hash(f"codex:{codex_label}")
    codex_records = [
        {"type": "session_meta", "timestamp": "2026-01-01T00:00:00Z", "payload": {"id": "synthetic"}},
        {"type": "response_item", "timestamp": "2026-01-01T00:00:01Z", "payload": {"type": "message", "role": "user", "content": "codex question"}},
        {"type": "event_msg", "timestamp": "2026-01-01T00:00:01Z", "payload": {"type": "message", "role": "user", "content": "duplicate must not emit"}},
        {"type": "response_item", "timestamp": "2026-01-01T00:00:02Z", "payload": {"type": "message", "role": "assistant", "content": [{"type": "output_text", "text": "codex answer"}]}},
    ]
    codex_body = _front_matter_test_body(
        codex_hash,
        "\n".join(json.dumps(record, separators=(",", ":")) for record in codex_records),
    )
    codex_store, _ = _store_with_body_chunks(label=codex_label, chunks=[(codex_body, 1, 2)])

    codex_selection = iter_eligible_session_candidates(codex_store, limit=1, require_tool_evidence=False)

    assert codex_selection.exclusions == ()
    assert [(turn.role, turn.redacted_text) for turn in codex_selection.candidates[0].turns] == [
        ("user", "codex question"),
        ("assistant", "codex answer"),
    ]


def test_claude_tool_only_jsonl_stays_unparseable_not_missing() -> None:
    from agent_knowledge.llm_brain_core.pi_compact.couchdb_feed import (
        EXCLUSION_CHUNKS_UNPARSEABLE,
        resolve_pi_plan_targets,
    )

    label = "claude-tool-only-jsonl"
    session_hash = _hash(f"codex:{label}")
    records = [
        {"type": "progress", "subtype": "tool", "timestamp": "2026-01-01T00:00:00Z"},
        {"type": "assistant", "timestamp": "2026-01-01T00:00:01Z", "message": {"role": "assistant", "content": [{"type": "tool_use", "name": "exec"}]}},
    ]
    body = _front_matter_test_body(
        session_hash,
        "## Transcript\n" + "\n".join(json.dumps(record, separators=(",", ":")) for record in records),
    )
    store, _ = _store_with_body_chunks(label=label, chunks=[(body, 1, 1)])

    selection = iter_eligible_session_candidates(store, limit=1, require_tool_evidence=False)
    resolution = resolve_pi_plan_targets(store, [session_hash])

    assert selection.candidates == ()
    assert [item.reason_code for item in selection.exclusions] == [EXCLUSION_CHUNKS_UNPARSEABLE]
    assert resolution.targets == ()
    assert dict(resolution.skip_reason_counts) == {EXCLUSION_CHUNKS_UNPARSEABLE: 1}
    assert resolution.missing_chunks_count == 0


def test_opencode_synthetic_tool_lines_and_markdown_role_variants_parse() -> None:
    opencode_label = "opencode-synthetic-lines"
    opencode_hash = _hash(f"codex:{opencode_label}")
    opencode_body = _front_matter_test_body(
        opencode_hash,
        (
            "## Transcript\n"
            "synthetic: hidden synthetic context\n"
            "user: opencode question\n"
            "assistant [tool:bash] pytest -q\n"
            "assistant: opencode answer\n"
        ),
    )
    opencode_store, _ = _store_with_body_chunks(label=opencode_label, chunks=[(opencode_body, 1, 2)])

    opencode_selection = iter_eligible_session_candidates(opencode_store, limit=1, require_tool_evidence=False)

    assert opencode_selection.exclusions == ()
    assert [(turn.role, turn.redacted_text) for turn in opencode_selection.candidates[0].turns] == [
        ("user", "opencode question"),
        ("assistant", "opencode answer"),
    ]

    markdown_label = "markdown-role-lines"
    markdown_hash = _hash(f"codex:{markdown_label}")
    markdown_body = _front_matter_test_body(
        markdown_hash,
        (
            "## Transcript\n"
            "**User:** bold inside question\n"
            "**Assistant**: bold outside answer\n"
            "### User\n"
            "heading question\n"
            "### Assistant\n"
            "heading answer\n"
        ),
        end=4,
    )
    markdown_store, _ = _store_with_body_chunks(label=markdown_label, chunks=[(markdown_body, 1, 4)])

    markdown_selection = iter_eligible_session_candidates(markdown_store, limit=1, require_tool_evidence=False)

    assert markdown_selection.exclusions == ()
    assert [(turn.role, turn.redacted_text) for turn in markdown_selection.candidates[0].turns] == [
        ("user", "bold inside question"),
        ("assistant", "bold outside answer"),
        ("user", "heading question"),
        ("assistant", "heading answer"),
    ]


def test_hermes_zero_dialogue_first_chunk_and_all_zero_dialogue_classification() -> None:
    from agent_knowledge.llm_brain_core.pi_compact.couchdb_feed import (
        EXCLUSION_CHUNKS_UNPARSEABLE,
        resolve_pi_plan_targets,
    )

    label = "hermes-system-first-multichunk"
    session_hash = _hash(f"codex:{label}")
    store = InMemoryCouchDBSourceStore()
    store.put(
        build_transcript_session_document(
            session=TranscriptSession(
                session_id_hash=session_hash,
                provider="hermes",
                project="neurons",
                started_at="2026-01-01T00:00:00Z",
                ended_at="2026-01-01T00:10:00Z",
                source_locator_hash=_hash(f"/private/{label}.sqlite"),
            )
        )
    )
    system_only = _front_matter_test_body(
        session_hash,
        "## Transcript\nsystem: hidden system prompt\ntool: hidden tool state\n",
        start=1,
        end=1,
        part_index=1,
        part_count=2,
    )
    dialogue = _front_matter_test_body(
        session_hash,
        "## Transcript\ncontinued hidden preamble\nuser: hermes question\nassistant: hermes answer\n",
        start=2,
        end=3,
        part_index=2,
        part_count=2,
    )
    store.put(_body_chunk_test_doc(session_hash=session_hash, chunk_id="hermes_part_1", body=system_only, turn_start=1, turn_end=1, part_index=1, part_count=2))
    store.put(_body_chunk_test_doc(session_hash=session_hash, chunk_id="hermes_part_2", body=dialogue, turn_start=2, turn_end=3, part_index=2, part_count=2))

    selection = iter_eligible_session_candidates(store, limit=1, require_tool_evidence=False)
    resolution = resolve_pi_plan_targets(store, [session_hash])

    assert selection.exclusions == ()
    assert [(turn.ordinal, turn.role, turn.redacted_text) for turn in selection.candidates[0].turns] == [
        (1, "user", "hermes question"),
        (2, "assistant", "hermes answer"),
    ]
    assert len(resolution.targets) == 1
    assert resolution.skips == ()

    zero_label = "hermes-zero-dialogue-only"
    zero_hash = _hash(f"codex:{zero_label}")
    zero_body = _front_matter_test_body(
        zero_hash,
        "## Transcript\nsystem: hidden system prompt\ntool: hidden tool state\n",
        start=1,
        end=1,
    )
    zero_store, _ = _store_with_body_chunks(label=zero_label, chunks=[(zero_body, 1, 1)])

    zero_selection = iter_eligible_session_candidates(zero_store, limit=1, require_tool_evidence=False)
    zero_resolution = resolve_pi_plan_targets(zero_store, [zero_hash])

    assert zero_selection.candidates == ()
    assert [item.reason_code for item in zero_selection.exclusions] == [EXCLUSION_CHUNKS_UNPARSEABLE]
    assert zero_resolution.targets == ()
    assert dict(zero_resolution.skip_reason_counts) == {EXCLUSION_CHUNKS_UNPARSEABLE: 1}
    assert zero_resolution.missing_chunks_count == 0


def test_multipart_v2_continuation_merges_before_following_turns_and_reorders_input() -> None:
    label = "multipart-v2-continuation"
    session_hash = _hash(f"codex:{label}")
    store = InMemoryCouchDBSourceStore()
    store.put(
        build_transcript_session_document(
            session=TranscriptSession(
                session_id_hash=session_hash,
                provider="codex",
                project="neurons",
                started_at="2026-01-01T00:00:00Z",
                ended_at="2026-01-01T00:10:00Z",
                source_locator_hash=_hash(f"/private/{label}.jsonl"),
            )
        )
    )
    first = _front_matter_test_body(
        session_hash,
        "## Transcript\nuser: first question\nassistant: answer begins\n",
        start=1,
        end=4,
        part_index=1,
        part_count=2,
    )
    second = _front_matter_test_body(
        session_hash,
        "## Transcript\nanswer continuation tail\n- continued item\nuser: next question\nassistant: next answer\n",
        start=1,
        end=4,
        part_index=2,
        part_count=2,
    )
    # Insert part 2 first and omit duplicate top-level ordering metadata:
    # reconstruction must use front-matter part ordering, not insertion order.
    second_doc = _body_chunk_test_doc(session_hash=session_hash, chunk_id="multipart_part_2", body=second, turn_start=1, turn_end=4, part_index=2, part_count=2)
    first_doc = _body_chunk_test_doc(session_hash=session_hash, chunk_id="multipart_part_1", body=first, turn_start=1, turn_end=4, part_index=1, part_count=2)
    for doc in (second_doc, first_doc):
        doc.pop("turn_start_index", None)
        doc.pop("part_index", None)
    store.put(second_doc)
    store.put(first_doc)

    selection = iter_eligible_session_candidates(store, limit=1, require_tool_evidence=False)

    assert selection.exclusions == ()
    assert [(turn.ordinal, turn.role, turn.redacted_text) for turn in selection.candidates[0].turns] == [
        (1, "user", "first question"),
        (2, "assistant", "answer begins\nanswer continuation tail\n- continued item"),
        (3, "user", "next question"),
        (4, "assistant", "next answer"),
    ]


def test_backfill_gap_diagnostic_for_version_snapshot_error_is_public_safe() -> None:
    from agent_knowledge.llm_brain_core.pi_compact.couchdb_backfill import run_couchdb_pi_backfill
    from agent_knowledge.postgres_store.pgvector_store import PgVectorStore

    class _Cursor:
        rows = []

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def execute(self, *_args):
            return None

        def fetchone(self):
            return None

    class _Connection:
        def __init__(self):
            self.closed = False

        def cursor(self):
            return _Cursor()

        def commit(self):
            return None

        def rollback(self):
            return None

        def close(self):
            self.closed = True

    class _GraphStore:
        def reconcile_session_action(self, *_args):
            return True

    source_store, _ = _store_with_session(label="snapshot-gap-backfill")
    pg = PgVectorStore(dsn="offline-test-only")
    pg._open_connection = lambda: _Connection()  # type: ignore[method-assign]

    report = run_couchdb_pi_backfill(
        source_store=source_store,
        pg=pg,
        store=_GraphStore(),
        client=None,
        limit=1,
    )

    diagnostics = report["pi"]["gap_diagnostics"]
    assert len(diagnostics) == 1
    diagnostic = diagnostics[0]
    assert diagnostic["error_class"] == "PiVersionSnapshotError"
    assert diagnostic["reason_code"] == "PiVersionSnapshotError"
    assert diagnostic["top_frame"] == "pi_checkpoint_store.py:_read_pi_version_snapshot"
    assert diagnostic["detail_kind"] == "pi_version_snapshot_row_missing"
    assert diagnostic["expected_count"] == 1
    assert diagnostic["actual_count"] == 0
    assert diagnostic["stage"] == "reconcile"
    rendered = repr(report)
    assert "pi-checkpoint-test" not in rendered
    assert "snapshot-gap-backfill" not in rendered
    assert "sha256:" not in repr(diagnostic)


def test_backfill_gap_diagnostic_for_draining_version_snapshot_is_public_safe() -> None:
    from agent_knowledge.llm_brain_core.pi_compact.couchdb_backfill import run_couchdb_pi_backfill
    from agent_knowledge.llm_brain_core.pi_compact.models import stable_pi_version_key
    from agent_knowledge.postgres_store.pgvector_store import PgVectorStore

    version = stable_pi_version_key("pi-window.v1", "pi-graph.v1")
    draining_row = {
        "active_version_key": version,
        "write_version_key": version,
        "generation": 1,
        "transition_state": "draining",
        "registry_epoch": 1,
    }

    class _Cursor:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def execute(self, *_args):
            return None

        def fetchone(self):
            return draining_row

    class _Connection:
        def cursor(self):
            return _Cursor()

        def commit(self):
            return None

        def rollback(self):
            return None

        def close(self):
            return None

    class _GraphStore:
        def reconcile_session_action(self, *_args):
            return True

    source_store, _ = _store_with_session(label="snapshot-draining-backfill")
    pg = PgVectorStore(dsn="offline-test-only")
    pg._open_connection = lambda: _Connection()  # type: ignore[method-assign]

    report = run_couchdb_pi_backfill(
        source_store=source_store,
        pg=pg,
        store=_GraphStore(),
        client=None,
        limit=1,
    )

    diagnostics = report["pi"]["gap_diagnostics"]
    assert len(diagnostics) == 1
    diagnostic = diagnostics[0]
    assert diagnostic["error_class"] == "PiVersionSnapshotError"
    assert diagnostic["reason_code"] == "PiVersionSnapshotError"
    assert diagnostic["top_frame"] == "pi_checkpoint_store.py:_read_pi_version_snapshot"
    assert diagnostic["detail_kind"] == "pi_version_snapshot_state_draining"
    assert diagnostic["expected_count"] == 1
    assert diagnostic["actual_count"] == 1
    assert diagnostic["stage"] == "reconcile"
    assert version not in repr(diagnostic)
    assert "snapshot-draining-backfill" not in repr(report)


def test_codex_event_msg_only_and_developer_role_and_extended_content_variants_parse() -> None:
    from agent_knowledge.llm_brain_core.pi_compact.couchdb_feed import (
        EXCLUSION_CHUNKS_UNPARSEABLE,
    )

    def select_records(label: str, records: list[dict], *, end: int):
        session_hash = _hash(f"codex:{label}")
        body = _front_matter_test_body(
            session_hash,
            "## Transcript\n"
            + "\n".join(json.dumps(record, separators=(",", ":")) for record in records),
            end=end,
        )
        store, _ = _store_with_body_chunks(label=label, chunks=[(body, 1, end)])
        return iter_eligible_session_candidates(
            store, limit=1, require_tool_evidence=False
        )

    event_only = select_records(
        "codex-event-msg-only",
        [
            {
                "type": "event_msg",
                "timestamp": "2026-01-01T00:00:01Z",
                "payload": {"type": "user_message", "message": "event question"},
            },
            {
                "type": "event_msg",
                "timestamp": "2026-01-01T00:00:02Z",
                "payload": {"type": "agent_message", "message": "event answer"},
            },
        ],
        end=2,
    )
    assert event_only.exclusions == ()
    assert [
        (turn.role, turn.redacted_text) for turn in event_only.candidates[0].turns
    ] == [("user", "event question"), ("assistant", "event answer")]

    developer_mixed = select_records(
        "codex-developer-mixed",
        [
            {
                "type": "response_item",
                "timestamp": "2026-01-01T00:00:00Z",
                "payload": {"type": "message", "role": "developer", "content": "hidden"},
            },
            {
                "type": "response_item",
                "timestamp": "2026-01-01T00:00:01Z",
                "payload": {"type": "message", "role": "human", "content": "human question"},
            },
            {
                "type": "response_item",
                "timestamp": "2026-01-01T00:00:02Z",
                "payload": {"type": "message", "role": "model", "content": "model answer"},
            },
        ],
        end=2,
    )
    assert developer_mixed.exclusions == ()
    assert [
        (turn.role, turn.redacted_text) for turn in developer_mixed.candidates[0].turns
    ] == [("user", "human question"), ("assistant", "model answer")]
    assert all("hidden" not in turn.redacted_text for turn in developer_mixed.candidates[0].turns)

    developer_only = select_records(
        "codex-developer-only",
        [
            {
                "type": "response_item",
                "timestamp": "2026-01-01T00:00:00Z",
                "payload": {"type": "message", "role": "developer", "content": "hidden"},
            },
            {"type": "developer", "content": "hidden top-level instructions"},
        ],
        end=1,
    )
    assert developer_only.candidates == ()
    assert [item.reason_code for item in developer_only.exclusions] == [
        EXCLUSION_CHUNKS_UNPARSEABLE
    ]

    extended = select_records(
        "extended-content-shapes",
        [
            {"role": "user", "content": {"text": {"value": "openai question"}}},
            {"role": "assistant", "content": {"text": {"value": "openai answer"}}},
            {"type": "user", "parts": [{"text": "gemini parts question"}]},
            {"type": "model", "parts": [{"text": "gemini parts answer"}]},
            {"source": "USER", "type": "USER_INPUT", "content": "antigravity question"},
            {"source": "MODEL", "type": "PLANNER_RESPONSE", "content": "antigravity answer"},
        ],
        end=6,
    )
    assert extended.exclusions == ()
    assert [
        (turn.role, turn.redacted_text) for turn in extended.candidates[0].turns
    ] == [
        ("user", "openai question"),
        ("assistant", "openai answer"),
        ("user", "gemini parts question"),
        ("assistant", "gemini parts answer"),
        ("user", "antigravity question"),
        ("assistant", "antigravity answer"),
    ]

    fenced_label = "fenced-jsonl-content"
    fenced_hash = _hash(f"codex:{fenced_label}")
    fenced_records = "\n".join(
        [
            json.dumps({"role": "user", "content": "fenced question"}, separators=(",", ":")),
            json.dumps({"role": "assistant", "content": "fenced answer"}, separators=(",", ":")),
        ]
    )
    fenced_body = _front_matter_test_body(
        fenced_hash,
        "## Transcript\n```jsonl\n" + fenced_records + "\n```\n",
        end=2,
    )
    fenced_store, _ = _store_with_body_chunks(
        label=fenced_label, chunks=[(fenced_body, 1, 2)]
    )
    fenced_selection = iter_eligible_session_candidates(
        fenced_store, limit=1, require_tool_evidence=False
    )
    assert fenced_selection.exclusions == ()
    assert [
        (turn.role, turn.redacted_text) for turn in fenced_selection.candidates[0].turns
    ] == [("user", "fenced question"), ("assistant", "fenced answer")]

    quoted_label = "markdown-quoted-json-not-jsonl"
    quoted_hash = _hash(f"codex:{quoted_label}")
    quoted_body = _front_matter_test_body(
        quoted_hash,
        (
            "## Transcript\n"
            "---\n"
            "user: markdown question\n"
            "  {\"type\":\"session_meta\",\"timestamp\":\"2026-01-01T00:00:00Z\"}\n"
            "assistant: markdown answer\n"
        ),
        end=2,
    )
    quoted_store, _ = _store_with_body_chunks(
        label=quoted_label, chunks=[(quoted_body, 1, 2)]
    )
    quoted_selection = iter_eligible_session_candidates(
        quoted_store, limit=1, require_tool_evidence=False
    )
    assert quoted_selection.exclusions == ()
    assert [
        (turn.role, turn.redacted_text)
        for turn in quoted_selection.candidates[0].turns
    ] == [
        (
            "user",
            'markdown question\n  {"type":"session_meta","timestamp":"2026-01-01T00:00:00Z"}',
        ),
        ("assistant", "markdown answer"),
    ]

    heading_label = "heading-level-variants"
    heading_hash = _hash(f"codex:{heading_label}")
    heading_body = _front_matter_test_body(
        heading_hash,
        (
            "## Transcript\n"
            "## User\n"
            "level two question\n"
            "#### Assistant\n"
            "level four answer\n"
        ),
        end=2,
    )
    heading_store, _ = _store_with_body_chunks(
        label=heading_label, chunks=[(heading_body, 1, 2)]
    )
    heading_selection = iter_eligible_session_candidates(
        heading_store, limit=1, require_tool_evidence=False
    )
    assert heading_selection.exclusions == ()
    assert [
        (turn.role, turn.redacted_text) for turn in heading_selection.candidates[0].turns
    ] == [("user", "level two question"), ("assistant", "level four answer")]

    legacy_hash = _hash("codex:legacy-developer-prefix")
    legacy_body = (
        f"session_id_hash: {legacy_hash}\n"
        "turn_start_index: 1\n\n"
        "developer: hidden instructions\n\n"
        "user: legacy question\n\n"
        "assistant: legacy answer"
    )
    legacy_selection = iter_eligible_session_candidates(
        _store_with_raw_body(
            legacy_body, label="legacy-developer-prefix", turn_end_index=3
        ),
        limit=1,
        require_tool_evidence=False,
    )
    assert legacy_selection.exclusions == ()
    assert [
        (turn.ordinal, turn.role, turn.redacted_text)
        for turn in legacy_selection.candidates[0].turns
    ] == [
        (2, "user", "legacy question"),
        (3, "assistant", "legacy answer"),
    ]


def _seed_two_legacy_sessions() -> tuple[InMemoryCouchDBSourceStore, dict[str, tuple[str, str]]]:
    inner = InMemoryCouchDBSourceStore()
    hashes: dict[str, tuple[str, str]] = {}
    for label in ("bulk-good", "bulk-huge"):
        session_hash = _hash(f"codex:{label}")
        inner.put(
            build_transcript_session_document(
                session=TranscriptSession(
                    session_id_hash=session_hash,
                    provider="codex",
                    project="neurons",
                    started_at="2026-01-01T00:00:00Z",
                    ended_at="2026-01-01T00:10:00Z",
                    source_locator_hash=_hash(f"/private/{label}.jsonl"),
                )
            )
        )
        body = _front_matter_test_body(
            session_hash,
            f"## Transcript\nuser: hello {label}\nassistant: answer {label}\n",
        )
        chunk_doc = _body_chunk_test_doc(
            session_hash=session_hash, chunk_id=f"chunk_{label}", body=body
        )
        inner.put(chunk_doc)
        hashes[label] = (session_hash, str(chunk_doc["_id"]))
    return inner, hashes


def _legacy_bulk_store(inner, *, huge_ids=(), spool_fail_ids=()):
    from agent_knowledge.couchdb_source.couchdb_http_store import (
        CouchDBResponseTooLarge,
    )

    class _Store:
        def __init__(self) -> None:
            self._inner = inner
            self.get_many_caps: list[Any] = []
            self.spooled_ids: list[str] = []

        def __getattr__(self, name):
            return getattr(self._inner, name)

        def get_many(self, doc_ids, *, max_response_bytes=None):
            self.get_many_caps.append(max_response_bytes)
            if any(doc_id in huge_ids for doc_id in doc_ids):
                raise CouchDBResponseTooLarge("simulated page byte cap")
            return {doc_id: self._inner.get(doc_id) for doc_id in doc_ids}

        def get_document_spooled(self, doc_id, *, max_response_bytes):
            self.spooled_ids.append(doc_id)
            if doc_id in spool_fail_ids:
                raise CouchDBResponseTooLarge("simulated spool byte cap")
            return self._inner.get(doc_id)

    return _Store()


def test_legacy_resolve_splits_oversized_batch_and_spools_single_member() -> None:
    inner, hashes = _seed_two_legacy_sessions()
    huge_sid, huge_chunk_id = hashes["bulk-huge"]
    store = _legacy_bulk_store(inner, huge_ids={huge_chunk_id})

    selection = iter_eligible_session_candidates(store, limit=10)

    assert {c.session_id_hash for c in selection.candidates} == {
        hashes["bulk-good"][0],
        huge_sid,
    }
    assert selection.retry_later == ()
    # Buffered fetches always carried the 8 MiB cap; the single oversized
    # member fell back to the spool seam exactly once.
    assert store.get_many_caps
    assert all(cap == 8 * 1024 * 1024 for cap in store.get_many_caps)
    assert store.spooled_ids == [huge_chunk_id]
    huge_candidate = next(
        c for c in selection.candidates if c.session_id_hash == huge_sid
    )
    assert [turn.role for turn in huge_candidate.turns] == ["user", "assistant"]


def test_legacy_resolve_member_too_large_quarantines_session_and_continues_run() -> None:
    from agent_knowledge.llm_brain_core.pi_compact.couchdb_feed import (
        EXCLUSION_MEMBER_TOO_LARGE,
    )

    inner, hashes = _seed_two_legacy_sessions()
    good_sid, _good_chunk_id = hashes["bulk-good"]
    huge_sid, huge_chunk_id = hashes["bulk-huge"]
    store = _legacy_bulk_store(
        inner, huge_ids={huge_chunk_id}, spool_fail_ids={huge_chunk_id}
    )

    selection = iter_eligible_session_candidates(store, limit=10)

    assert [c.session_id_hash for c in selection.candidates] == [good_sid]
    assert len(selection.retry_later) == 1
    item = selection.retry_later[0]
    assert item.session_id_hash == huge_sid
    assert item.reason_code == EXCLUSION_MEMBER_TOO_LARGE
    assert item.detail_kind == "feed_member_too_large"
    assert selection.truncated is True


def test_legacy_resolve_uses_projected_descriptor_scan() -> None:
    from agent_knowledge.llm_brain_core.pi_compact.couchdb_feed import (
        PI_LEGACY_DESCRIPTOR_FIELDS,
    )

    inner, hashes = _seed_two_legacy_sessions()
    recorded: list[tuple[str, Any]] = []

    class _RecordingStore:
        def __getattr__(self, name):
            return getattr(inner, name)

        def iter_by_session(self, *, session_id_hash, doc_type, fields=None, **kwargs):
            recorded.append((doc_type, list(fields) if fields else fields))
            return inner.iter_by_session(
                session_id_hash=session_id_hash,
                doc_type=doc_type,
                fields=fields,
                **kwargs,
            )

    selection = iter_eligible_session_candidates(_RecordingStore(), limit=1)

    assert len(selection.candidates) == 1
    chunk_scans = [
        fields
        for doc_type, fields in recorded
        if doc_type == SourceDocType.CONVERSATION_CHUNK
    ]
    assert chunk_scans
    assert all(fields == list(PI_LEGACY_DESCRIPTOR_FIELDS) for fields in chunk_scans)
    assert all("body" not in fields for fields in chunk_scans)


class _StatsCountingStore:
    """InMemory wrapper counting /_find calls into a stats accumulator."""

    def __init__(self, inner) -> None:
        self._inner = inner
        self._stats: dict[str, Any] = {
            "requests": 0,
            "response_bytes": 0,
            "wait_ms": 0,
            "by_op": {},
        }

    def __getattr__(self, name):
        return getattr(self._inner, name)

    def _record(self, op: str) -> None:
        bucket = self._stats["by_op"].setdefault(
            op, {"requests": 0, "response_bytes": 0, "wait_ms": 0}
        )
        for target in (self._stats, bucket):
            target["requests"] += 1
            target["response_bytes"] += 10
            target["wait_ms"] += 1

    def http_stats_snapshot(self):
        return json.loads(json.dumps(self._stats))

    def http_stats_delta(self, since):
        def _sub(now, then) -> int:
            return max(0, int(now or 0) - int(then or 0))

        by_op = {}
        for op, bucket in self._stats["by_op"].items():
            previous = (since.get("by_op") or {}).get(op) or {}
            delta_bucket = {
                key: _sub(bucket.get(key), previous.get(key))
                for key in ("requests", "response_bytes", "wait_ms")
            }
            if delta_bucket["requests"] > 0:
                by_op[op] = delta_bucket
        return {
            "requests": _sub(self._stats["requests"], since.get("requests")),
            "response_bytes": _sub(
                self._stats["response_bytes"], since.get("response_bytes")
            ),
            "wait_ms": _sub(self._stats["wait_ms"], since.get("wait_ms")),
            "by_op": by_op,
        }

    def iter_by_type(self, doc_type, **kwargs):
        self._record("POST /{db}/_find")
        return self._inner.iter_by_type(doc_type, **kwargs)

    def iter_by_session(self, **kwargs):
        self._record("POST /{db}/_find")
        return self._inner.iter_by_session(**kwargs)


def test_selection_attaches_couchdb_http_deltas_per_session_and_enumeration() -> None:
    store, session_hash = _store_with_session(label="stats-attr")
    stats_store = _StatsCountingStore(store)

    selection = iter_eligible_session_candidates(stats_store, limit=10)

    assert len(selection.candidates) == 1
    candidate = selection.candidates[0]
    assert candidate.session_id_hash == session_hash
    assert candidate.couchdb_http is not None
    # Per-session resolve: three projected descriptor scans (one per type).
    assert candidate.couchdb_http["requests"] >= 3
    assert candidate.couchdb_http["by_op"]["POST /{db}/_find"]["requests"] >= 3
    # Selection enumeration is attributed separately from resolve.
    assert selection.couchdb_http_enumeration is not None
    assert selection.couchdb_http_enumeration["requests"] >= 1


def test_couchdb_http_stats_gate_follows_truthy_env_pattern() -> None:
    from agent_knowledge.llm_brain_core.pi_compact.couchdb_feed import (
        couchdb_http_stats_enabled,
    )

    for truthy in ("1", "true", "TRUE", "yes", "on"):
        assert couchdb_http_stats_enabled(
            {"LLM_BRAIN_COUCHDB_HTTP_STATS_ENABLED": truthy}
        )
    for falsy in ("0", "false", "", "off"):
        assert not couchdb_http_stats_enabled(
            {"LLM_BRAIN_COUCHDB_HTTP_STATS_ENABLED": falsy}
        )
    assert not couchdb_http_stats_enabled({})


def test_backfill_emits_couchdb_http_metrics_only_when_gate_enabled(monkeypatch) -> None:
    from agent_knowledge.llm_brain_core.pi_compact import couchdb_backfill
    from agent_knowledge.llm_brain_core.pi_compact.couchdb_feed import (
        CouchSessionCandidate,
        FeedCursor,
        FeedRetryLater,
        FeedSelection,
        ParsedTurn,
    )

    sid = _hash("codex:http-stats")
    retry_sid = _hash("codex:http-stats-retry")
    block = {
        "requests": 3,
        "response_bytes": 300,
        "wait_ms": 7,
        "by_op": {
            "POST /{db}/_find": {"requests": 3, "response_bytes": 300, "wait_ms": 7}
        },
    }
    candidate = CouchSessionCandidate(
        project="neurons",
        provider="codex",
        session_id_hash=sid,
        source_hash=_hash(f"src:{sid}"),
        source_locator_hash=_hash(f"loc:{sid}"),
        session_doc_id=f"doc:{sid}",
        observed_at_start="2026-01-01T00:00:00Z",
        observed_at_end="2026-01-01T00:05:00Z",
        turns=(
            ParsedTurn(1, "user", "hello", None, "missing", 1, 1, "c1", _hash("t1")),
            ParsedTurn(2, "assistant", "hi", None, "missing", 1, 1, "c1", _hash("t2")),
        ),
        couchdb_http=block,
    )
    retry_item = FeedRetryLater(
        session_id_hash=retry_sid,
        project="neurons",
        provider="codex",
        reason_code="source_member_too_large",
        detail_kind="feed_member_too_large",
        couchdb_http={
            "requests": 2,
            "response_bytes": 100,
            "wait_ms": 3,
            "by_op": {},
        },
    )
    selection = FeedSelection(
        candidates=(candidate,),
        exclusions=(),
        next_cursor=FeedCursor.from_scan_position("neurons", sid),
        truncated=True,
        scanned_sessions=2,
        cursor_advance_count=1,
        retry_later=(retry_item,),
        couchdb_http_enumeration={
            "requests": 1,
            "response_bytes": 50,
            "wait_ms": 2,
            "by_op": {},
        },
    )
    monkeypatch.setattr(
        couchdb_backfill,
        "iter_eligible_session_candidates",
        lambda *args, **kwargs: selection,
    )
    monkeypatch.setattr(
        couchdb_backfill,
        "run_pi_window_pipeline",
        lambda **kwargs: {
            "status": "ok",
            "counts": {"windows_promoted": 1, "windows_blocked": 0},
            "skipped_operations": [],
        },
    )

    enabled = couchdb_backfill.run_couchdb_pi_backfill(
        source_store=object(),
        pg=object(),
        store=object(),
        client=object(),
        project="neurons",
        environ={"LLM_BRAIN_COUCHDB_HTTP_STATS_ENABLED": "1"},
    )
    assert enabled["metrics"]["couchdb_http"]["requests"] == 5
    assert enabled["metrics"]["couchdb_http"]["response_bytes"] == 400
    assert enabled["metrics"]["couchdb_http"]["by_op"]["POST /{db}/_find"][
        "requests"
    ] == 3
    assert enabled["metrics"]["couchdb_http_enumeration"]["requests"] == 1
    assert isinstance(enabled["metrics"]["elapsed_total_ms"], int)
    assert enabled["metrics"]["elapsed_total_ms"] >= 0

    disabled = couchdb_backfill.run_couchdb_pi_backfill(
        source_store=object(),
        pg=object(),
        store=object(),
        client=object(),
        project="neurons",
        environ={},
    )
    assert "couchdb_http" not in disabled["metrics"]
    assert "couchdb_http_enumeration" not in disabled["metrics"]


# --- exclusion detail_kind diagnostics (verdicts unchanged) -----------------

def _chunk_parse_error(body: str, **overrides):
    from agent_knowledge.llm_brain_core.pi_compact.couchdb_feed import (
        CouchFeedError,
        _parse_chunk,
    )

    doc: dict = {
        "session_id_hash": _hash("detail-fixture"),
        "turn_start_index": 1,
        "turn_end_index": 2,
        "body": body,
    }
    doc.update(overrides)
    with pytest.raises(CouchFeedError) as excinfo:
        _parse_chunk(doc)
    return excinfo.value


def test_detail_kind_legacy_header_missing() -> None:
    session_hash = _hash("detail-fixture")
    err = _chunk_parse_error(f"session_id_hash: {session_hash}\n\nuser: hi\n\nassistant: yo")
    assert err.reason_code == EXCLUSION_ROLE_STRUCTURE_MISSING
    assert err.detail_kind == "feed_turn_header_missing"


def test_detail_kind_legacy_session_hash_mismatch() -> None:
    err = _chunk_parse_error(
        f"session_id_hash: {_hash('other-session')}\nturn_start_index: 1\n\nuser: hi"
    )
    assert err.reason_code == EXCLUSION_ROLE_STRUCTURE_MISSING
    assert err.detail_kind == "feed_legacy_session_mismatch"


def test_detail_kind_role_marker_missing() -> None:
    session_hash = _hash("detail-fixture")
    err = _chunk_parse_error(
        f"session_id_hash: {session_hash}\nturn_start_index: 1\n\nprose without a role"
    )
    assert err.reason_code == EXCLUSION_ROLE_STRUCTURE_MISSING
    assert err.detail_kind == "feed_role_marker_missing"


def test_detail_kind_turn_range_mismatch() -> None:
    session_hash = _hash("detail-fixture")
    err = _chunk_parse_error(
        f"session_id_hash: {session_hash}\nturn_start_index: 1\n\nuser: hi\n\nassistant: yo",
        turn_end_index=5,
    )
    assert err.reason_code == EXCLUSION_ROLE_STRUCTURE_MISSING
    assert err.detail_kind == "feed_turn_range_mismatch"


def test_detail_kind_body_missing_and_split_part_invalid() -> None:
    session_hash = _hash("detail-fixture")
    err = _chunk_parse_error("")
    assert err.reason_code == EXCLUSION_ROLE_STRUCTURE_MISSING
    assert err.detail_kind == "feed_body_missing"
    err = _chunk_parse_error(
        f"session_id_hash: {session_hash}\nturn_start_index: 1\n"
        "turn_part_index: 5\nturn_part_count: 2\n\nuser: hi"
    )
    assert err.reason_code == EXCLUSION_ROLE_STRUCTURE_MISSING
    assert err.detail_kind == "feed_split_part_invalid"


def test_detail_kind_no_dialogue_branches() -> None:
    session_hash = _hash("detail-fixture")
    prefix = f"session_id_hash: {session_hash}\nturn_start_index: 1"
    err = _chunk_parse_error(f"{prefix}\nuser: hi without blank-line boundary")
    assert err.reason_code == EXCLUSION_NO_DIALOGUE_TURNS
    assert err.detail_kind == "feed_dialogue_boundary_missing"
    err = _chunk_parse_error(f"{prefix}\n\nsystem: only system content here")
    assert err.reason_code == EXCLUSION_NO_DIALOGUE_TURNS
    assert err.detail_kind == "feed_system_only"
    err = _chunk_parse_error(f"{prefix}\n\n")
    assert err.reason_code == EXCLUSION_NO_DIALOGUE_TURNS
    assert err.detail_kind == "feed_dialogue_empty"


def test_detail_kind_front_matter_hash_mismatch_and_invalid() -> None:
    session_hash = _hash("detail-fixture")
    body = (
        "---\n"
        f"session_id_hash: {_hash('other-session')}\n"
        "turn_start_index: 1\nturn_end_index: 2\n---\nuser: hi\nassistant: yo\n"
    )
    err = _chunk_parse_error(body, session_id_hash=session_hash)
    assert err.reason_code == "conversation_chunks_unparseable"
    assert err.detail_kind == "feed_chunk_session_mismatch"
    body = (
        "---\n"
        f"session_id_hash: {session_hash}\n"
        "result_type: something_else\n---\nuser: hi\n"
    )
    err = _chunk_parse_error(body)
    assert err.reason_code == "conversation_chunks_unparseable"
    assert err.detail_kind == "feed_front_matter_invalid"


def test_detail_kind_zero_dialogue_and_split_incomplete() -> None:
    from agent_knowledge.llm_brain_core.pi_compact.couchdb_feed import (
        CouchFeedError,
        _parse_session_chunks,
    )

    session_hash = _hash("detail-fixture")
    zero_doc = {
        "session_id_hash": session_hash,
        "turn_start_index": 1,
        "turn_end_index": 1,
        "body": (
            "---\n"
            f"session_id_hash: {session_hash}\n"
            "turn_start_index: 1\nturn_end_index: 1\n---\nsystem: nondialogue\n"
        ),
    }
    with pytest.raises(CouchFeedError) as excinfo:
        _parse_session_chunks([zero_doc])
    assert excinfo.value.reason_code == "conversation_chunks_unparseable"
    assert excinfo.value.detail_kind == "feed_zero_dialogue_records"

    split_doc = {
        "session_id_hash": session_hash,
        "turn_start_index": 1,
        "turn_end_index": 1,
        "body": (
            f"session_id_hash: {session_hash}\nturn_start_index: 1\n"
            "turn_part_index: 2\nturn_part_count: 3\n\ncontinuation text"
        ),
    }
    with pytest.raises(CouchFeedError) as excinfo:
        _parse_session_chunks([split_doc])
    assert excinfo.value.reason_code == "conversation_chunks_unparseable"
    assert excinfo.value.detail_kind == "feed_split_incomplete"


def test_detail_kind_selection_carries_safe_detail_and_barrier() -> None:
    session_hash = _hash("codex:detail-selection")
    body = (
        f"session_id_hash: {session_hash}\nturn_start_index: 1\n\n"
        "prose without a role marker"
    )
    store = _store_with_raw_body(body, label="detail-selection", turn_end_index=1)

    selection = iter_eligible_session_candidates(store, limit=10)

    assert selection.candidates == ()
    assert [item.reason_code for item in selection.exclusions] == [
        EXCLUSION_ROLE_STRUCTURE_MISSING
    ]
    assert [item.detail_kind for item in selection.exclusions] == [
        "feed_role_marker_missing"
    ]
    assert selection.exclusion_detail_counts == (
        (EXCLUSION_ROLE_STRUCTURE_MISSING, "feed_role_marker_missing", 1),
    )
    assert dict(selection.exclusion_reason_counts or ()) == {
        EXCLUSION_ROLE_STRUCTURE_MISSING: 1
    }
    # Non-terminal parse verdict still holds the scan (no cursor advance).
    assert selection.scan_barrier is True
    assert selection.scan_barrier_reason_code == EXCLUSION_ROLE_STRUCTURE_MISSING
    assert selection.next_cursor.token() == ""


def test_detail_kind_unknown_falls_back_to_unclassified() -> None:
    from agent_knowledge.llm_brain_core.pi_compact.couchdb_feed import (
        FeedExclusion,
        safe_exclusion_detail_kind,
    )

    assert (
        safe_exclusion_detail_kind(
            EXCLUSION_ROLE_STRUCTURE_MISSING, "raw-user-text-secret"
        )
        == "feed_exclusion_unclassified"
    )
    exclusion = FeedExclusion(
        session_id_hash=_hash("detail-fixture"),
        project="neurons",
        reason_code=EXCLUSION_ROLE_STRUCTURE_MISSING,
        detail_kind="user: raw secret text",
    )
    assert exclusion.detail_kind == "feed_exclusion_unclassified"
    assert "raw secret" not in repr(exclusion)
    # Non-target reasons carry no detail label at all.
    assert safe_exclusion_detail_kind(EXCLUSION_STATUS, "feed_role_marker_missing") == ""
