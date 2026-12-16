"""Deterministic tests for canonical Pi source-window slicing."""

from __future__ import annotations

import hashlib
from dataclasses import replace
from typing import Any

import pytest
from agent_knowledge.public_safe_util import sha256_text

from agent_knowledge.llm_brain_core.pi_compact.models import (
    SourceCursor,
    SourcePosition,
    SourceRecord,
    SourceSpan,
    SourceStreamAttestation,
    stable_window_id,
)
from agent_knowledge.llm_brain_core.pi_compact.slicer import (
    GENESIS_CURSOR_PREFIX_DIGEST,
    PI_SOURCE_PREFIX_SEED,
    GapReason,
    compute_prefix_chain,
    slice_source_stream,
)

_SESSION_HASH = "sha256:" + hashlib.sha256(b"session-hash").hexdigest()
_SOURCE_HASH = "sha256:" + hashlib.sha256(b"source-hash").hexdigest()


def _hash(label: str, ordinal: int) -> str:
    return "sha256:" + hashlib.sha256(f"{label}:{ordinal}".encode("utf-8")).hexdigest()


def _redacted_hash(text: str) -> str:
    return "sha256:" + hashlib.sha256(text.encode("utf-8")).hexdigest()


def _record(
    ordinal: int,
    text: str,
    *,
    kind: str = "turn",
    summary: str | None = None,
    parent: str | None = None,
) -> SourceRecord:
    return SourceRecord(
        source_ordinal=ordinal,
        position=SourcePosition("jsonl_bytes", ordinal * 100, ordinal * 100 + 10, None),
        kind=kind,  # type: ignore[arg-type]
        role="user" if kind == "turn" else None,  # type: ignore[arg-type]
        observed_at="2026-01-01T00:00:00Z",
        timestamp_quality="exact_turn_ts",
        redacted_text=text,
        summary_context=summary,
        raw_record_sha256=_hash("raw", ordinal),
        redacted_record_sha256=_redacted_hash(text),
        prefix_digest_after=_hash("placeholder", ordinal),
        event_id_hash=_hash("event", ordinal),
        parent_id_hash=parent,
    )


def _stream(
    specs: list[tuple[Any, ...]],
    *,
    start: int = 0,
    end: int | None = None,
    filtered: int = 0,
    revision: str = "revision-1",
    redaction_version: str = "redaction-1",
    stream_complete: bool = True,
    compaction_events_preserved: bool = True,
    redaction_untruncated: bool = True,
) -> tuple[list[SourceRecord], SourceStreamAttestation]:
    records: list[SourceRecord] = []
    parent: str | None = None
    for spec in specs:
        ordinal, text = spec[0], spec[1]
        kind = spec[2] if len(spec) > 2 else "turn"
        summary = spec[3] if len(spec) > 3 else None
        record = _record(ordinal, text, kind=kind, summary=summary, parent=parent)
        parent = record.event_id_hash
        records.append(record)
    chain = compute_prefix_chain(records)
    records = [
        replace(record, prefix_digest_after=chain[index])
        for index, record in enumerate(records)
    ]
    scanned_end = (
        end if end is not None else (records[-1].source_ordinal + 1 if records else start)
    )
    attestation = SourceStreamAttestation(
        provider="pi",
        session_id_hash=_SESSION_HASH,
        source_locator_hash=_SOURCE_HASH,
        source_revision=revision,
        scanned_ordinal_start=start,
        scanned_ordinal_end=scanned_end,
        total_raw_records=scanned_end - start,
        emitted_turn_records=sum(1 for r in records if r.kind == "turn"),
        emitted_compaction_records=sum(
            1 for r in records if r.kind == "compaction_complete"
        ),
        intentionally_filtered_records=filtered,
        corrupt_or_unknown_records=0,
        stream_complete=stream_complete,
        compaction_events_preserved=compaction_events_preserved,
        redaction_untruncated=redaction_untruncated,
        prefix_digest=chain[-1] if chain else GENESIS_CURSOR_PREFIX_DIGEST,
        redaction_version=redaction_version,
    )
    return records, attestation


def _slice(
    records: list[SourceRecord],
    attestation: SourceStreamAttestation,
    *,
    cursor: SourceCursor | None = None,
    budget: int = 4096,
    redaction_version: str = "redaction-1",
) -> Any:
    return slice_source_stream(
        records=records,
        attestation=attestation,
        project="project",
        provider="pi",
        session_id_hash=_SESSION_HASH,
        source_locator_hash=_SOURCE_HASH,
        redaction_version=redaction_version,
        committed_cursor=cursor,
        budget_bytes=budget,
        context_known_entities=("entity-a",),
    )


_OFFSETS: dict[int, int] = {}


def _index_offsets(records: list[SourceRecord]) -> None:
    _OFFSETS.clear()
    offset = 0
    for record in records:
        _OFFSETS[record.source_ordinal] = offset
        offset += len(record.redacted_text.encode("utf-8")) + 1


def _content(window: Any) -> bytes:
    by_ordinal = {record.source_ordinal: record for record in window.target_records}
    chunks = []
    for span in window.target_spans:
        record = by_ordinal[span.source_ordinal]
        encoded = record.redacted_text.encode("utf-8")
        record_base = _OFFSETS[span.source_ordinal]
        chunks.append(
            encoded[
                span.redacted_utf8_start - record_base : span.redacted_utf8_end - record_base
            ]
        )
    return b"".join(chunks)


def test_residual_window_id_stable_across_cursor_policies() -> None:
    # A window first sliced by an advance run (committed cursor mid-stream)
    # must keep the same window_id when a hold-cursor correction re-slices
    # the whole snapshot from genesis.
    records, attestation = _stream([(0, "aaaa"), (1, "bbbb"), (2, "cccc")])
    full = _slice(records, attestation, budget=5)
    assert len(full.windows) == 3
    resumed = _slice(
        records, attestation, cursor=full.windows[0].end_cursor, budget=5
    )
    assert [w.window_id for w in resumed.windows] == [
        w.window_id for w in full.windows[1:]
    ]
    assert [w.target_spans for w in resumed.windows] == [
        w.target_spans for w in full.windows[1:]
    ]


def test_residual_window_id_stable_after_compaction_cursor() -> None:
    records, attestation = _stream(
        [
            (0, "aaaa"),
            (1, "summary text", "compaction_complete", "ctx"),
            (2, "bbbb"),
            (3, "cccc"),
        ]
    )
    full = _slice(records, attestation, budget=5)
    post = [w for w in full.windows if w.target_spans[0].source_ordinal == 2]
    assert post
    resumed = _slice(
        records, attestation, cursor=post[0].end_cursor, budget=5
    )
    tail = [
        w for w in full.windows if w.target_spans[0].source_ordinal == 3
    ]
    assert [w.window_id for w in resumed.windows] == [w.window_id for w in tail]


def test_slicer_spans_carry_authoritative_record_start_offset() -> None:
    records, attestation = _stream([(0, "aaaaa"), (1, "bbbbb")])
    result = _slice(records, attestation, budget=5)
    assert result.windows
    for window in result.windows:
        for span in window.target_spans:
            expected = 0 if span.source_ordinal == 0 else 6
            assert span.record_start_offset == expected


def test_replay_is_deterministic_and_uses_canonical_window_id() -> None:
    records, attestation = _stream([(0, "A"), (1, "B")])
    _index_offsets(records)
    first = _slice(records, attestation)
    replay = _slice(records, replace(attestation, source_revision="revision-2"))

    assert not first.gaps and not replay.gaps
    assert len(first.windows) == 1
    window = first.windows[0]
    assert window.window_id == replay.windows[0].window_id
    assert window.target_spans == replay.windows[0].target_spans
    assert window.slice_content_hash == replay.windows[0].slice_content_hash
    assert window.target_spans == (
        SourceSpan(0, 0, 1, record_start_offset=0),
        SourceSpan(1, 2, 3, record_start_offset=2),
    )
    assert window.window_id == stable_window_id(
        "project",
        _SESSION_HASH,
        _SOURCE_HASH,
        window.boundary_anchor,
        window.target_spans,
        window.slice_content_hash,
    )


def test_committed_cursor_emits_only_new_source_records() -> None:
    first_specs = [(0, "A"), (1, "B"), (2, "C")]
    old_records, old_attestation = _stream(first_specs)
    old_result = _slice(old_records, old_attestation)
    _index_offsets(old_records)
    cursor = old_result.next_cursor

    next_specs = first_specs + [(3, "D"), (4, "E")]
    records, attestation = _stream(next_specs)
    _index_offsets(records)
    result = _slice(records, attestation, cursor=cursor)
    replay = _slice(records, attestation, cursor=cursor)

    assert not result.gaps
    assert len(result.windows) == 1
    window = result.windows[0]
    assert [span.source_ordinal for span in window.target_spans] == [3, 4]
    assert _content(window) == b"DE"
    assert result.next_cursor == window.end_cursor
    assert replay.windows[0].window_id == window.window_id
    assert window.context_prev_turn == "C"
    assert window.context_known_entities == ("entity-a",)

    drained = _slice(records, attestation, cursor=result.next_cursor)
    assert not drained.gaps
    assert drained.windows == ()
    assert drained.next_cursor == result.next_cursor


def test_v2_ordinal_start_treats_legacy_genesis_cursor_as_start() -> None:
    records, attestation = _stream([(1, "A"), (2, "B")], start=1)
    _index_offsets(records)

    normalized = _slice(
        records,
        attestation,
        cursor=SourceCursor(0, 0, GENESIS_CURSOR_PREFIX_DIGEST),
    )
    none_cursor = _slice(records, attestation)
    start_cursor = _slice(
        records,
        attestation,
        cursor=SourceCursor(
            attestation.scanned_ordinal_start, 0, GENESIS_CURSOR_PREFIX_DIGEST
        ),
    )

    assert attestation.scanned_ordinal_start == 1
    assert not normalized.gaps
    assert len(normalized.windows) == 1
    assert [span.source_ordinal for span in normalized.windows[0].target_spans] == [1, 2]
    assert normalized.windows[0].window_id == none_cursor.windows[0].window_id
    assert normalized.windows[0].window_id == start_cursor.windows[0].window_id
def test_v2_ordinal_start_rejects_pre_stream_cursor_with_history() -> None:
    records, attestation = _stream([(1, "A"), (2, "B")], start=1)
    _index_offsets(records)

    history_cursor = _slice(
        records,
        attestation,
        cursor=SourceCursor(0, 1, _hash("previous-prefix", 0)),
    )
    wrong_digest_cursor = _slice(
        records,
        attestation,
        cursor=SourceCursor(0, 0, _hash("previous-prefix", 0)),
    )

    for result in (history_cursor, wrong_digest_cursor):
        assert result.windows == ()
        assert result.gaps[0].reason == GapReason.CURSOR_MISMATCH


def test_compaction_ranges_are_grouped_when_under_budget() -> None:
    specs = [
        (0, "A"),
        (1, "B"),
        (2, "compact-1", "compaction_complete", "SUMMARY-1"),
        (3, "C"),
        (4, "compact-2", "compaction_complete", "SUMMARY-2"),
        (5, "D"),
    ]
    records, attestation = _stream(specs)
    _index_offsets(records)
    result = _slice(records, attestation)

    assert not result.gaps
    assert len(result.windows) == 1
    assert [
        [span.source_ordinal for span in window.target_spans]
        for window in result.windows
    ] == [[0, 1, 3, 5]]
    assert [window.context_compaction_summary for window in result.windows] == [
        "SUMMARY-1\nSUMMARY-2"
    ]
    assert len({window.window_id for window in result.windows}) == 1
    assert all(window.boundary_anchor for window in result.windows)
    all_target_text = "".join(
        record.redacted_text
        for window in result.windows
        for record in window.target_records
    )
    assert "compact-1" not in all_target_text
    assert "compact-2" not in all_target_text



def test_ungrouped_reslice_restores_window_displaced_by_later_grouping() -> None:
    first_records, first_attestation = _stream(
        [(0, "A"), (1, "compact-1", "compaction_complete", "SUMMARY-1")]
    )
    _index_offsets(first_records)
    first = _slice(first_records, first_attestation)
    assert not first.gaps and len(first.windows) == 1
    original = first.windows[0]
    assert [span.source_ordinal for span in original.target_spans] == [0]

    grown_records, grown_attestation = _stream(
        [
            (0, "A"),
            (1, "compact-1", "compaction_complete", "SUMMARY-1"),
            (2, "B"),
        ]
    )
    _index_offsets(grown_records)
    grouped = _slice(grown_records, grown_attestation)
    assert not grouped.gaps
    assert original.window_id not in {window.window_id for window in grouped.windows}

    restored = slice_source_stream(
        records=grown_records,
        attestation=grown_attestation,
        project="project",
        provider="pi",
        session_id_hash=_SESSION_HASH,
        source_locator_hash=_SOURCE_HASH,
        redaction_version="redaction-1",
        committed_cursor=None,
        budget_bytes=4096,
        context_known_entities=("entity-a",),
        group_adjacent_units=False,
    )
    assert not restored.gaps
    by_id = {window.window_id: window for window in restored.windows}
    assert original.window_id in by_id
    assert by_id[original.window_id].target_spans == original.target_spans
    assert by_id[original.window_id].boundary_anchor == original.boundary_anchor
    assert by_id[original.window_id].slice_content_hash == original.slice_content_hash
def test_zero_compaction_complete_stream_yields_residual_window() -> None:
    records, attestation = _stream([(0, "only-turn")])
    _index_offsets(records)
    result = _slice(records, attestation)
    assert not result.gaps
    assert len(result.windows) == 1
    assert result.windows[0].boundary_anchor.startswith("residual:")
    assert _content(result.windows[0]) == b"only-turn"

    drained = _slice(records, attestation, cursor=result.next_cursor)
    assert not drained.gaps
    assert drained.windows == ()
    assert drained.next_cursor == result.next_cursor


@pytest.mark.parametrize(
    ("field", "reason"),
    [
        ("stream_complete", GapReason.INCOMPLETE_STREAM),
        ("compaction_events_preserved", GapReason.COMPACTION_NOT_PRESERVED),
        ("redaction_untruncated", GapReason.REDACTION_TRUNCATED),
    ],
)
def test_unsafe_attestation_gaps_without_advancing_cursor(
    field: str, reason: str
) -> None:
    records, attestation = _stream([(0, "A"), (1, "B")])
    chain = compute_prefix_chain(records)
    cursor = SourceCursor(0, len(b"A"), chain[0])
    bad_attestation = replace(attestation, **{field: False})
    result = _slice(records, bad_attestation, cursor=cursor)

    assert result.windows == ()
    assert [(gap.reason, gap.source_ordinal) for gap in result.gaps] == [(reason, None)]
    assert result.next_cursor == cursor


def test_corrupt_source_gaps_without_advancing_cursor() -> None:
    records, attestation = _stream([(0, "A"), (1, "B")], end=4, filtered=2)
    chain = compute_prefix_chain(records)
    cursor = SourceCursor(0, len(b"A"), chain[0])
    bad_attestation = replace(
        attestation,
        corrupt_or_unknown_records=1,
        intentionally_filtered_records=1,
    )
    result = _slice(records, bad_attestation, cursor=cursor)
    assert result.windows == ()
    assert result.gaps[0].reason == GapReason.CORRUPT_SOURCE
    assert result.next_cursor == cursor


def test_utf8_oversize_message_splits_losslessly_at_codepoint_boundaries() -> None:
    text = "가" * 40 + "Z"
    records, attestation = _stream([(0, text)])
    _index_offsets(records)
    result = _slice(records, attestation, budget=10)

    assert not result.gaps
    assert len(result.windows) > 1
    chunks = [_content(window) for window in result.windows]
    assert all(0 < len(chunk) <= 10 for chunk in chunks)
    assert all(chunk.decode("utf-8") for chunk in chunks)
    assert b"".join(chunks) == text.encode("utf-8")
    assert len({window.window_id for window in result.windows}) == len(result.windows)
    previous_end = 0
    for window in result.windows:
        for span in window.target_spans:
            assert span.source_ordinal == 0
            assert span.redacted_utf8_end - span.redacted_utf8_start <= 10
            assert span.redacted_utf8_start == previous_end
            previous_end = span.redacted_utf8_end


def test_rewrite_and_truncation_are_gaps() -> None:
    records, attestation = _stream([(0, "A"), (1, "B")])
    cursor = SourceCursor(0, len(b"A"), compute_prefix_chain(records)[0])

    rewritten = [replace(records[0], raw_record_sha256=_hash("other", 0)), records[1]]
    rewrite_result = _slice(rewritten, attestation)
    assert rewrite_result.windows == ()
    assert rewrite_result.gaps[0].reason == GapReason.PREFIX_CHAIN_MISMATCH

    redacted_rewrite = [
        replace(records[0], redacted_record_sha256=_hash("other", 0)),
        records[1],
    ]
    redacted_result = _slice(redacted_rewrite, attestation)
    assert redacted_result.windows == ()
    assert redacted_result.gaps[0].reason == GapReason.REDACTED_HASH_MISMATCH

    truncated = [records[0]]
    truncated_result = _slice(truncated, attestation)
    assert truncated_result.windows == ()
    assert truncated_result.gaps[0].reason == GapReason.ACCOUNTING_MISMATCH
    assert truncated_result.next_cursor == SourceCursor(
        attestation.scanned_ordinal_start, 0, GENESIS_CURSOR_PREFIX_DIGEST
    )

    bad_cursor = SourceCursor(0, len(b"A"), _hash("foreign", 0))
    cursor_result = _slice(records, attestation, cursor=bad_cursor)
    assert cursor_result.windows == ()
    assert cursor_result.gaps[0].reason == GapReason.CURSOR_MISMATCH
    assert cursor_result.next_cursor == bad_cursor


def test_filtered_ordinal_gap_is_allowed_but_unknown_parent_is_not() -> None:
    records, attestation = _stream([(0, "A"), (2, "B")], end=3, filtered=1)
    _index_offsets(records)
    result = _slice(records, attestation)
    assert not result.gaps
    assert [span.source_ordinal for span in result.windows[0].target_spans] == [0, 2]

    orphan = [records[0], replace(records[1], parent_id_hash=_hash("ghost", 99))]
    orphan_result = _slice(orphan, attestation)
    assert orphan_result.windows == ()
    assert orphan_result.gaps[0].reason == GapReason.LINEAGE_AMBIGUOUS


def test_budget_smaller_than_one_codepoint_is_gap() -> None:
    records, attestation = _stream([(0, "가")])
    result = _slice(records, attestation, budget=2)
    assert result.windows == ()
    assert result.gaps[0].reason == GapReason.BUDGET_BELOW_CODEPOINT


def test_sqlite_position_is_valid_and_redacted_text_stays_out_of_repr() -> None:
    sentinel = "PRIVATE_SENTINEL"
    sqlite_position = SourcePosition("sqlite_row", None, None, 7)
    records, attestation = _stream(
        [
            (0, sentinel, "turn", None),
            (1, "compact", "compaction_complete", sentinel),
            (2, "after"),
        ]
    )
    records[0] = replace(records[0], position=sqlite_position)
    _index_offsets(records)
    result = _slice(records, attestation)

    assert len(result.windows) == 1
    assert result.windows[0].context_compaction_summary == sentinel
    for value in (records[0], *result.windows, result):
        assert sentinel not in repr(value)


def test_prefix_chain_uses_sha256_encoded_producer_seed() -> None:
    assert PI_SOURCE_PREFIX_SEED == sha256_text("dendrite-pi-source-prefix.v1")
    assert GENESIS_CURSOR_PREFIX_DIGEST == PI_SOURCE_PREFIX_SEED
    records, attestation = _stream([(0, "A")])
    assert compute_prefix_chain(records)[0] == sha256_text(
        f"{PI_SOURCE_PREFIX_SEED}\n0\nturn\n{records[0].raw_record_sha256}"
    )
    assert attestation.prefix_digest == compute_prefix_chain(records)[0]


def test_large_budget_groups_compaction_ranges_when_under_budget() -> None:
    long_turn = "x" * 6000
    records, attestation = _stream(
        [
            (0, long_turn, "turn", None),
            (1, "compact", "compaction_complete", "summary"),
            (2, long_turn, "turn", None),
        ]
    )
    small = _slice(records, attestation, budget=4096)
    large = _slice(records, attestation, budget=1_048_576)
    assert len(small.windows) > 2
    assert len(large.windows) == 1
