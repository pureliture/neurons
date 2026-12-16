"""Deterministic slicing of a Pi source stream into extraction windows.

Wire types and window identity come from ``pi_compact.models``; the prefix
chain follows the dendrite producer's ``PrefixChain`` shape with the seed
encoded as ``sha256_text("dendrite-pi-source-prefix.v1")``:
``sha256_text(f"{previous}\\n{ordinal}\\n{kind}\\n{raw_record_sha256}")``.

Invariants:
  * a segment ends only at an observed ``compaction_complete`` record or at a
    verified snapshot-prefix residual (the session itself may still be open);
    summaries are context, never targets;
  * source ordinals and redacted UTF-8 byte offsets are independent: ordinals
    come from the pre-filter source, and emitted redacted records are joined
    with one newline byte, as in the producer's source spans;
  * prefix digests follow the producer chain, never a snapshot revision and
    never a retry counter;
  * any incomplete, ambiguous or rewritten stream yields a gap, no windows,
    and no cursor advance.
"""

from __future__ import annotations

import hashlib
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass

from ...public_safe_util import sha256_text
from .models import (
    ExtractionWindow,
    SourceCursor,
    SourcePosition,
    SourceRecord,
    SourceSpan,
    SourceStreamAttestation,
    stable_window_id,
)

PI_SOURCE_PREFIX_SEED = sha256_text("dendrite-pi-source-prefix.v1")
# Both the chain start and the pre-first-record cursor use this sha256 digest,
# which canonical SourceStreamAttestation/SourceCursor accept.
GENESIS_CURSOR_PREFIX_DIGEST = PI_SOURCE_PREFIX_SEED


def _sha256_bytes(payload: bytes) -> str:
    return "sha256:" + hashlib.sha256(payload).hexdigest()


def next_prefix_digest(
    previous: str, ordinal: int, kind: str, raw_record_sha256: str
) -> str:
    """Exact dendrite ``next_prefix_digest`` computation."""
    return sha256_text(f"{previous}\n{ordinal}\n{kind}\n{raw_record_sha256}")


class GapReason:
    INVALID_BUDGET = "invalid_budget"
    BUDGET_BELOW_CODEPOINT = "budget_below_codepoint"
    INCOMPLETE_STREAM = "incomplete_stream"
    COMPACTION_NOT_PRESERVED = "compaction_events_not_preserved"
    REDACTION_TRUNCATED = "redaction_truncated"
    CORRUPT_SOURCE = "corrupt_or_unknown_source"
    ACCOUNTING_MISMATCH = "accounting_mismatch"
    SOURCE_IDENTITY_MISMATCH = "source_identity_mismatch"
    REDACTION_VERSION_MISMATCH = "redaction_version_mismatch"
    INVALID_RECORD = "invalid_record"
    INVALID_POSITION = "invalid_position"
    LINEAGE_AMBIGUOUS = "lineage_ambiguous"
    PREFIX_CHAIN_MISMATCH = "prefix_chain_mismatch"
    REDACTED_HASH_MISMATCH = "redacted_hash_mismatch"
    CURSOR_MISMATCH = "cursor_mismatch"


@dataclass(frozen=True)
class SliceGap:
    reason: str
    source_ordinal: int | None = None

    def __repr__(self) -> str:
        return f"SliceGap(reason={self.reason!r}, source_ordinal={self.source_ordinal!r})"


@dataclass(frozen=True)
class SliceResult:
    windows: tuple[ExtractionWindow, ...]
    gaps: tuple[SliceGap, ...]
    next_cursor: SourceCursor

    def __repr__(self) -> str:
        return (
            f"SliceResult(windows={len(self.windows)}, "
            f"gaps={[gap.reason for gap in self.gaps]!r})"
        )


def compute_prefix_chain(records: Sequence[SourceRecord]) -> tuple[str, ...]:
    """Producer-compatible chain over emitted records in source order."""
    previous = PI_SOURCE_PREFIX_SEED
    chain: list[str] = []
    for record in records:
        previous = next_prefix_digest(
            previous,
            record.source_ordinal,
            record.kind,
            record.raw_record_sha256,
        )
        chain.append(previous)
    return tuple(chain)


def prefix_before(chain: Sequence[str], index: int) -> str:
    """Cursor prefix digest for the position before record ``index``."""
    return chain[index - 1] if index > 0 else GENESIS_CURSOR_PREFIX_DIGEST


@dataclass(frozen=True)
class _Piece:
    record: SourceRecord
    start: int
    end: int

    @property
    def size(self) -> int:
        return self.end - self.start


@dataclass(frozen=True)
class _WindowUnit:
    anchor: str
    summary: str | None
    cursor: SourceCursor
    pieces: tuple[_Piece, ...]

    @property
    def size(self) -> int:
        return sum(piece.size for piece in self.pieces)


def _failed(cursor: SourceCursor, reason: str, ordinal: int | None = None) -> SliceResult:
    return SliceResult((), (SliceGap(reason, ordinal),), cursor)


def _valid_position(record: SourceRecord) -> bool:
    position = record.position
    if position.position_kind == "jsonl_bytes":
        return (
            isinstance(position.raw_byte_start, int)
            and isinstance(position.raw_byte_end, int)
            and not isinstance(position.raw_byte_start, bool)
            and not isinstance(position.raw_byte_end, bool)
            and 0 <= position.raw_byte_start <= position.raw_byte_end
            and position.sqlite_row_key is None
        )
    if position.position_kind == "sqlite_row":
        return (
            isinstance(position.sqlite_row_key, int)
            and not isinstance(position.sqlite_row_key, bool)
            and position.sqlite_row_key >= 0
            and position.raw_byte_start is None
            and position.raw_byte_end is None
        )
    return False


def _utf8_boundaries(text: str, floor: int) -> list[int] | None:
    boundaries = [0]
    total = 0
    for character in text:
        total += len(character.encode("utf-8"))
        boundaries.append(total)
    if floor not in boundaries:
        return None
    return [boundary for boundary in boundaries if boundary >= floor]


def _pieces(
    records: Sequence[SourceRecord],
    offsets: dict[int, tuple[int, int, int]],
    start_cursor: SourceCursor,
    budget_bytes: int,
) -> tuple[list[_Piece], SliceGap | None]:
    pieces: list[_Piece] = []
    for record in records:
        record_start, record_end, _ = offsets[record.source_ordinal]
        floor = (
            max(record_start, start_cursor.redacted_utf8_offset)
            if record.source_ordinal == start_cursor.source_ordinal
            else record_start
        )
        if floor >= record_end:
            continue
        boundaries = _utf8_boundaries(record.redacted_text, floor - record_start)
        if boundaries is None:
            return [], SliceGap(GapReason.CURSOR_MISMATCH, record.source_ordinal)
        index = 0
        while index < len(boundaries) - 1:
            limit = boundaries[index] + budget_bytes
            next_index = index + 1
            while next_index < len(boundaries) and boundaries[next_index] <= limit:
                next_index += 1
            if next_index == index + 1:
                return [], SliceGap(
                    GapReason.BUDGET_BELOW_CODEPOINT, record.source_ordinal
                )
            pieces.append(
                _Piece(
                    record,
                    record_start + boundaries[index],
                    record_start + boundaries[next_index - 1],
                )
            )
            index = next_index - 1
    return pieces, None


def _group_pieces(pieces: Sequence[_Piece], budget_bytes: int) -> list[list[_Piece]]:
    groups: list[list[_Piece]] = []
    current: list[_Piece] = []
    used = 0
    for piece in pieces:
        if current and used + piece.size > budget_bytes:
            groups.append(current)
            current, used = [], 0
        current.append(piece)
        used += piece.size
    if current:
        groups.append(current)
    return groups


def _piece_end_cursor(
    group: Sequence[_Piece], offsets: Mapping[int, tuple[int, int, int]], chain: Sequence[str]
) -> SourceCursor:
    last = group[-1]
    last_index = offsets[last.record.source_ordinal][2]
    return SourceCursor(
        last.record.source_ordinal,
        last.end,
        chain[last_index]
        if last.end == offsets[last.record.source_ordinal][1]
        else prefix_before(chain, last_index),
    )


def _group_units(units: Sequence[_WindowUnit], budget_bytes: int) -> list[list[_WindowUnit]]:
    groups: list[list[_WindowUnit]] = []
    current: list[_WindowUnit] = []
    used = 0
    for unit in units:
        if current and used + unit.size > budget_bytes:
            groups.append(current)
            current, used = [], 0
        current.append(unit)
        used += unit.size
    if current:
        groups.append(current)
    return groups


def _previous_turn(records: Sequence[SourceRecord], before_ordinal: int) -> str | None:
    for record in reversed(records):
        if record.source_ordinal < before_ordinal and record.kind == "turn":
            return record.redacted_text
    return None


def slice_source_stream(
    *,
    records: Sequence[SourceRecord],
    attestation: SourceStreamAttestation,
    project: str,
    provider: str,
    session_id_hash: str,
    source_locator_hash: str,
    redaction_version: str,
    committed_cursor: SourceCursor | None,
    budget_bytes: int,
    context_known_entities: Iterable[str] = (),
    group_adjacent_units: bool = True,
) -> SliceResult:
    """Slice new, verified source records into stable extraction windows."""
    genesis = SourceCursor(
        attestation.scanned_ordinal_start, 0, GENESIS_CURSOR_PREFIX_DIGEST
    )
    # A fresh PG lease is seeded with the initial cursor
    # (0, 0, GENESIS_CURSOR_PREFIX_DIGEST), but v2 CouchDB snapshots start at
    # scanned_ordinal_start=1.  Normalize only that exact initial lease value
    # to genesis so the first window is sliced from record start.  A
    # pre-stream cursor with processing history (non-zero offset or a
    # non-genesis prefix digest) must keep failing closed with
    # CURSOR_MISMATCH instead of being silently rewound to genesis.
    if (
        committed_cursor is not None
        and committed_cursor.source_ordinal == 0
        and committed_cursor.redacted_utf8_offset == 0
        and committed_cursor.prefix_digest == GENESIS_CURSOR_PREFIX_DIGEST
        and committed_cursor.source_ordinal < attestation.scanned_ordinal_start
    ):
        committed_cursor = genesis
    cursor = committed_cursor if committed_cursor is not None else genesis
    if (
        not isinstance(budget_bytes, int)
        or isinstance(budget_bytes, bool)
        or budget_bytes < 1
    ):
        return _failed(cursor, GapReason.INVALID_BUDGET)

    if (
        attestation.provider != provider
        or attestation.session_id_hash != session_id_hash
        or attestation.source_locator_hash != source_locator_hash
    ):
        return _failed(cursor, GapReason.SOURCE_IDENTITY_MISMATCH)
    if attestation.redaction_version != redaction_version:
        return _failed(cursor, GapReason.REDACTION_VERSION_MISMATCH)
    if not attestation.stream_complete:
        return _failed(cursor, GapReason.INCOMPLETE_STREAM)
    if not attestation.compaction_events_preserved:
        return _failed(cursor, GapReason.COMPACTION_NOT_PRESERVED)
    if not attestation.redaction_untruncated:
        return _failed(cursor, GapReason.REDACTION_TRUNCATED)
    if attestation.corrupt_or_unknown_records:
        return _failed(cursor, GapReason.CORRUPT_SOURCE)

    scanned = attestation.scanned_ordinal_end - attestation.scanned_ordinal_start
    emitted = attestation.emitted_turn_records + attestation.emitted_compaction_records
    accounted = (
        emitted
        + attestation.intentionally_filtered_records
        + attestation.corrupt_or_unknown_records
    )
    if (
        scanned < 0
        or attestation.total_raw_records != scanned
        or accounted != scanned
        or len(records) != emitted
    ):
        return _failed(cursor, GapReason.ACCOUNTING_MISMATCH)

    turn_count = sum(1 for record in records if record.kind == "turn")
    compaction_count = sum(
        1 for record in records if record.kind == "compaction_complete"
    )
    if (
        turn_count != attestation.emitted_turn_records
        or compaction_count != attestation.emitted_compaction_records
    ):
        return _failed(cursor, GapReason.ACCOUNTING_MISMATCH)

    seen_events: set[str] = set()
    previous_ordinal: int | None = None
    for record in records:
        if previous_ordinal is not None and record.source_ordinal <= previous_ordinal:
            return _failed(cursor, GapReason.INVALID_RECORD, record.source_ordinal)
        if not (
            attestation.scanned_ordinal_start
            <= record.source_ordinal
            < attestation.scanned_ordinal_end
        ):
            return _failed(cursor, GapReason.INVALID_RECORD, record.source_ordinal)
        previous_ordinal = record.source_ordinal
        if not _valid_position(record):
            return _failed(cursor, GapReason.INVALID_POSITION, record.source_ordinal)
        if record.kind not in ("turn", "compaction_complete"):
            return _failed(cursor, GapReason.INVALID_RECORD, record.source_ordinal)
        if record.kind == "turn" and record.role not in ("user", "assistant"):
            return _failed(cursor, GapReason.INVALID_RECORD, record.source_ordinal)
        if record.kind == "compaction_complete" and record.role is not None:
            return _failed(cursor, GapReason.INVALID_RECORD, record.source_ordinal)
        if record.timestamp_quality == "exact_turn_ts" and not record.observed_at:
            return _failed(cursor, GapReason.INVALID_RECORD, record.source_ordinal)
        if record.timestamp_quality == "missing" and record.observed_at is not None:
            return _failed(cursor, GapReason.INVALID_RECORD, record.source_ordinal)
        if record.kind == "turn" and record.summary_context is not None:
            return _failed(cursor, GapReason.INVALID_RECORD, record.source_ordinal)
        if record.redacted_record_sha256 != sha256_text(record.redacted_text):
            return _failed(
                cursor, GapReason.REDACTED_HASH_MISMATCH, record.source_ordinal
            )
        if record.event_id_hash is not None:
            if record.event_id_hash in seen_events:
                return _failed(cursor, GapReason.LINEAGE_AMBIGUOUS, record.source_ordinal)
        if record.parent_id_hash is not None and record.parent_id_hash not in seen_events:
            return _failed(cursor, GapReason.LINEAGE_AMBIGUOUS, record.source_ordinal)
        if record.event_id_hash is not None:
            seen_events.add(record.event_id_hash)

    chain = compute_prefix_chain(records)
    actual_prefix = chain[-1] if chain else PI_SOURCE_PREFIX_SEED
    if attestation.prefix_digest != actual_prefix:
        return _failed(cursor, GapReason.PREFIX_CHAIN_MISMATCH)
    for index, record in enumerate(records):
        if record.prefix_digest_after != chain[index]:
            return _failed(
                cursor, GapReason.PREFIX_CHAIN_MISMATCH, record.source_ordinal
            )

    offsets: dict[int, tuple[int, int, int]] = {}
    offset = 0
    for index, record in enumerate(records):
        record_end = offset + len(record.redacted_text.encode("utf-8"))
        offsets[record.source_ordinal] = (offset, record_end, index)
        offset = record_end + 1  # producer joins emitted redacted records with \n

    start_index = 0
    if committed_cursor is not None:
        located = offsets.get(committed_cursor.source_ordinal)
        if located is None or committed_cursor.redacted_utf8_offset < 0:
            return _failed(cursor, GapReason.CURSOR_MISMATCH)
        record_start, record_end, index = located
        committed_offset = committed_cursor.redacted_utf8_offset
        if committed_offset == record_end:
            if committed_cursor.prefix_digest != chain[index]:
                return _failed(cursor, GapReason.CURSOR_MISMATCH)
            start_index = index + 1
        elif record_start <= committed_offset < record_end:
            if committed_cursor.prefix_digest != prefix_before(chain, index):
                return _failed(cursor, GapReason.CURSOR_MISMATCH)
            start_index = index
        else:
            return _failed(cursor, GapReason.CURSOR_MISMATCH)

    # The first segment's anchor must not depend on the slice's starting
    # cursor: an advance run starts at the committed cursor while a
    # hold-cursor correction re-slices from genesis, and a cursor-derived
    # anchor would give the same segment different window_ids. Use the
    # deterministic segment boundary instead: the last compaction end
    # before the first included record, or genesis when there is none.
    # Both forms match the anchors a genesis (hold) slice already produces.
    initial_anchor = f"residual:{attestation.scanned_ordinal_start}:0"
    for prior in records[:start_index]:
        if prior.kind == "compaction_complete":
            initial_anchor = (
                f"residual:{prior.source_ordinal}:"
                f"{offsets[prior.source_ordinal][1]}"
            )

    pending_summary: str | None = None
    segments: list[tuple[str, str | None, SourceCursor, list[SourceRecord]]] = []
    segment_records: list[SourceRecord] = []
    segment_start = cursor
    is_initial_segment = True
    for index in range(start_index, len(records)):
        record = records[index]
        if record.kind == "compaction_complete":
            if segment_records:
                anchor = (
                    initial_anchor
                    if is_initial_segment
                    else f"residual:{segment_start.source_ordinal}:{segment_start.redacted_utf8_offset}"
                )
                segments.append((anchor, pending_summary, segment_start, segment_records))
                segment_records = []
            is_initial_segment = False
            segment_start = SourceCursor(
                record.source_ordinal, offsets[record.source_ordinal][1], chain[index]
            )
            pending_summary = record.summary_context
        else:
            segment_records.append(record)
    if segment_records:
        anchor = (
            initial_anchor
            if is_initial_segment
            else (
                f"residual:{segment_start.source_ordinal}:"
                f"{segment_start.redacted_utf8_offset}"
            )
        )
        segments.append((anchor, pending_summary, segment_start, segment_records))

    entities = tuple(context_known_entities)
    units: list[_WindowUnit] = []
    for anchor, summary, segment_cursor, segment in segments:
        pieces, piece_gap = _pieces(segment, offsets, segment_cursor, budget_bytes)
        if piece_gap is not None:
            return _failed(cursor, piece_gap.reason, piece_gap.source_ordinal)
        unit_cursor = segment_cursor
        for group in _group_pieces(pieces, budget_bytes):
            units.append(_WindowUnit(anchor, summary, unit_cursor, tuple(group)))
            unit_cursor = _piece_end_cursor(group, offsets, chain)

    windows: list[ExtractionWindow] = []
    # group_adjacent_units=False emits one window per unit. The correction
    # path uses it to restore a target window that a later snapshot grouped
    # together with following units (which changes its anchor/window_id).
    unit_groups = (
        _group_units(units, budget_bytes)
        if group_adjacent_units
        else [[unit] for unit in units]
    )
    for group_units in unit_groups:
        pieces = tuple(piece for unit in group_units for piece in unit.pieces)
        if len(group_units) == 1:
            anchor = group_units[0].anchor
            summary = group_units[0].summary
        else:
            anchor = f"group:{group_units[0].anchor}:{group_units[-1].anchor}"
            summaries = [unit.summary for unit in group_units if unit.summary]
            summary = "\n".join(dict.fromkeys(summaries)) if summaries else None
        spans = tuple(
            SourceSpan(
                piece.record.source_ordinal,
                piece.start,
                piece.end,
                record_start_offset=offsets[piece.record.source_ordinal][0],
            )
            for piece in pieces
        )
        content = bytearray()
        ordered_records: list[SourceRecord] = []
        seen_ordinals: set[int] = set()
        for piece in pieces:
            if piece.record.source_ordinal not in seen_ordinals:
                seen_ordinals.add(piece.record.source_ordinal)
                ordered_records.append(piece.record)
            record_start = offsets[piece.record.source_ordinal][0]
            relative = piece.record.redacted_text.encode("utf-8")
            content.extend(
                relative[piece.start - record_start : piece.end - record_start]
            )
        content_hash = _sha256_bytes(bytes(content))
        end_cursor = _piece_end_cursor(pieces, offsets, chain)
        window_id = stable_window_id(
            project,
            session_id_hash,
            source_locator_hash,
            anchor,
            spans,
            content_hash,
        )
        windows.append(
            ExtractionWindow(
                window_id=window_id,
                project=project,
                provider=provider,
                session_id_hash=session_id_hash,
                source_locator_hash=source_locator_hash,
                boundary_anchor=anchor,
                start_cursor=group_units[0].cursor,
                end_cursor=end_cursor,
                target_records=tuple(ordered_records),
                target_spans=spans,
                slice_content_hash=content_hash,
                observed_source_revision=attestation.source_revision,
                context_compaction_summary=summary,
                context_prev_turn=_previous_turn(
                    records, pieces[0].record.source_ordinal
                ),
                context_known_entities=entities,
            )
        )

    next_cursor = windows[-1].end_cursor if windows else cursor
    return SliceResult(tuple(windows), (), next_cursor)


__all__ = [
    "GENESIS_CURSOR_PREFIX_DIGEST",
    "PI_SOURCE_PREFIX_SEED",
    "ExtractionWindow",
    "GapReason",
    "SliceGap",
    "SliceResult",
    "SourceCursor",
    "SourcePosition",
    "SourceRecord",
    "SourceSpan",
    "SourceStreamAttestation",
    "compute_prefix_chain",
    "next_prefix_digest",
    "prefix_before",
    "slice_source_stream",
    "stable_window_id",
]
