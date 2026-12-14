"""Shared wire contracts for Pi source-window extraction.

These dataclasses carry provenance and redacted semantic output between the
window slicer, the Pi RPC extractor, the PG commit gate and the Neo4j writer.
Raw-text fields, summaries and quotes are marked ``repr=False`` and must never
appear in error messages, logs or Neo4j properties. Digests are private
provenance locators, not evidence text.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import Any, Literal

from .._util import hash_payload, require_non_empty, require_sha256

PositionKind = Literal["jsonl_bytes", "sqlite_row"]
SourceRecordKind = Literal["turn", "compaction_complete"]
SourceRole = Literal["user", "assistant"]
TimestampQuality = Literal["exact_turn_ts", "missing"]


def _require_int(value: Any, label: str, *, minimum: int = 0) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
        raise ValueError(f"{label} must be an integer >= {minimum}")
    return value


def _require_bool(value: Any, label: str) -> bool:
    if not isinstance(value, bool):
        raise ValueError(f"{label} must be a bool")
    return value


def _require_optional_str(value: Any, label: str) -> str | None:
    if value is not None and not isinstance(value, str):
        raise ValueError(f"{label} must be str or None")
    return value


def _require_optional_hash(value: Any, label: str) -> str | None:
    if value is None:
        return None
    return require_sha256(value, label)


def _require_choice(value: Any, allowed: tuple[str, ...], label: str) -> str:
    if value not in allowed:
        raise ValueError(f"{label} is unsupported")
    return value


def _require_timestamp(value: Any, quality: Any, label: str) -> str | None:
    _require_choice(quality, ("exact_turn_ts", "missing"), f"{label}_quality")
    if quality == "exact_turn_ts":
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"{label}_at is required for exact_turn_ts")
        return value
    if value is not None:
        raise ValueError(f"{label}_at must be None when timestamp_quality is missing")
    return None


def _as_tuple(value: Any, label: str) -> tuple[Any, ...]:
    if isinstance(value, tuple):
        return value
    if isinstance(value, list):
        return tuple(value)
    raise ValueError(f"{label} must be a tuple")


@dataclass(frozen=True)
class SourcePosition:
    """Private locator into one original record; byte bounds are JSONL bytes."""

    position_kind: PositionKind
    raw_byte_start: int | None = None
    raw_byte_end: int | None = None
    sqlite_row_key: int | None = None

    def __post_init__(self) -> None:
        kind = _require_choice(
            self.position_kind, ("jsonl_bytes", "sqlite_row"), "position_kind"
        )
        if kind == "jsonl_bytes":
            start = _require_int(self.raw_byte_start, "raw_byte_start")
            end = _require_int(self.raw_byte_end, "raw_byte_end")
            if start > end:
                raise ValueError("raw_byte bounds must be ordered")
            if self.sqlite_row_key is not None:
                raise ValueError("sqlite_row_key must be None for jsonl_bytes")
        else:
            _require_int(self.sqlite_row_key, "sqlite_row_key")
            if self.raw_byte_start is not None or self.raw_byte_end is not None:
                raise ValueError("raw_byte bounds must be None for sqlite_row")


@dataclass(frozen=True)
class SourceRecord:
    """One emitted turn or compaction record with private raw provenance."""

    source_ordinal: int
    position: SourcePosition
    kind: SourceRecordKind
    role: SourceRole | None
    observed_at: str | None
    timestamp_quality: TimestampQuality
    redacted_text: str = field(repr=False)
    summary_context: str | None = field(repr=False)
    raw_record_sha256: str
    redacted_record_sha256: str
    prefix_digest_after: str
    event_id_hash: str | None = None
    parent_id_hash: str | None = None

    def __post_init__(self) -> None:
        _require_int(self.source_ordinal, "source_ordinal")
        if not isinstance(self.position, SourcePosition):
            raise ValueError("position must be a SourcePosition")
        kind = _require_choice(
            self.kind, ("turn", "compaction_complete"), "kind"
        )
        if kind == "turn" and self.role not in ("user", "assistant"):
            raise ValueError("role must be user or assistant for turn records")
        if kind == "compaction_complete" and self.role is not None:
            raise ValueError("role must be None for compaction_complete records")
        _require_timestamp(self.observed_at, self.timestamp_quality, "source")
        if not isinstance(self.redacted_text, str):
            raise ValueError("redacted_text must be str")
        _require_optional_str(self.summary_context, "summary_context")
        if kind == "turn" and self.summary_context is not None:
            raise ValueError("summary_context is only valid for compaction_complete")
        require_sha256(self.raw_record_sha256, "raw_record_sha256")
        require_sha256(self.redacted_record_sha256, "redacted_record_sha256")
        require_sha256(self.prefix_digest_after, "prefix_digest_after")
        _require_optional_hash(self.event_id_hash, "event_id_hash")
        _require_optional_hash(self.parent_id_hash, "parent_id_hash")


@dataclass(frozen=True)
class SourceStreamAttestation:
    """Completeness accounting for an immutable snapshot's verified prefix.

    ``stream_complete`` means every original record up to the scanned end is
    present in that snapshot, not that the session has ended.
    """

    provider: str
    session_id_hash: str
    source_locator_hash: str
    source_revision: str
    scanned_ordinal_start: int
    scanned_ordinal_end: int
    total_raw_records: int
    emitted_turn_records: int
    emitted_compaction_records: int
    intentionally_filtered_records: int
    corrupt_or_unknown_records: int
    stream_complete: bool
    compaction_events_preserved: bool
    redaction_untruncated: bool
    prefix_digest: str
    redaction_version: str

    def __post_init__(self) -> None:
        require_non_empty(self.provider, "provider")
        require_sha256(self.session_id_hash, "session_id_hash")
        require_sha256(self.source_locator_hash, "source_locator_hash")
        require_non_empty(self.source_revision, "source_revision")
        require_non_empty(self.redaction_version, "redaction_version")
        require_sha256(self.prefix_digest, "prefix_digest")
        start = _require_int(self.scanned_ordinal_start, "scanned_ordinal_start")
        end = _require_int(self.scanned_ordinal_end, "scanned_ordinal_end")
        if start > end:
            raise ValueError("scanned ordinal bounds must be ordered")
        for label in (
            "total_raw_records",
            "emitted_turn_records",
            "emitted_compaction_records",
            "intentionally_filtered_records",
            "corrupt_or_unknown_records",
        ):
            _require_int(getattr(self, label), label)
        for label in (
            "stream_complete",
            "compaction_events_preserved",
            "redaction_untruncated",
        ):
            _require_bool(getattr(self, label), label)
        accounted = (
            self.emitted_turn_records
            + self.emitted_compaction_records
            + self.intentionally_filtered_records
            + self.corrupt_or_unknown_records
        )
        if accounted > self.total_raw_records:
            raise ValueError("attestation accounting exceeds total_raw_records")
        # A complete stream with zero compaction events is a valid residual;
        # only the categorized count must balance.
        if self.stream_complete and accounted != self.total_raw_records:
            raise ValueError("complete attestation accounting mismatch")


@dataclass(frozen=True)
class SourceCursor:
    """Resume point in redacted UTF-8 bytes of one source ordinal."""

    source_ordinal: int
    redacted_utf8_offset: int
    prefix_digest: str

    def __post_init__(self) -> None:
        _require_int(self.source_ordinal, "source_ordinal")
        _require_int(self.redacted_utf8_offset, "redacted_utf8_offset")
        require_sha256(self.prefix_digest, "prefix_digest")


@dataclass(frozen=True)
class SourceSpan:
    """Half-open redacted UTF-8 byte range inside one source ordinal."""

    source_ordinal: int
    redacted_utf8_start: int
    redacted_utf8_end: int
    # Authoritative stream offset of the owning record's first byte, when the
    # slicer knows it. Lets consumers convert span bounds to record-local
    # offsets without inferring the base from span containment. Not part of
    # stable_window_id (which encodes only ordinal/start/end).
    record_start_offset: int | None = None

    def __post_init__(self) -> None:
        _require_int(self.source_ordinal, "source_ordinal")
        start = _require_int(self.redacted_utf8_start, "redacted_utf8_start")
        end = _require_int(self.redacted_utf8_end, "redacted_utf8_end")
        if start > end:
            raise ValueError("redacted UTF-8 bounds must be ordered")
        if self.record_start_offset is not None:
            _require_int(self.record_start_offset, "record_start_offset")
            if self.record_start_offset < 0 or self.record_start_offset > start:
                raise ValueError("record_start_offset must not exceed the span start")


@dataclass(frozen=True)
class ExtractionWindow:
    """One bounded slice; context fields are reference-only, never evidence."""

    window_id: str
    project: str
    provider: str
    session_id_hash: str
    source_locator_hash: str
    boundary_anchor: str
    start_cursor: SourceCursor
    end_cursor: SourceCursor
    target_records: tuple[SourceRecord, ...]
    target_spans: tuple[SourceSpan, ...]
    slice_content_hash: str
    observed_source_revision: str
    context_compaction_summary: str | None = field(default=None, repr=False)
    context_prev_turn: str | None = field(default=None, repr=False)
    context_known_entities: tuple[str, ...] = field(default=(), repr=False)

    def __post_init__(self) -> None:
        require_sha256(self.window_id, "window_id")
        require_non_empty(self.project, "project")
        require_non_empty(self.provider, "provider")
        require_sha256(self.session_id_hash, "session_id_hash")
        require_sha256(self.source_locator_hash, "source_locator_hash")
        require_non_empty(self.boundary_anchor, "boundary_anchor")
        require_sha256(self.slice_content_hash, "slice_content_hash")
        # Provenance only: an append-only revision must not affect window_id.
        require_non_empty(self.observed_source_revision, "observed_source_revision")
        if not isinstance(self.start_cursor, SourceCursor):
            raise ValueError("start_cursor must be a SourceCursor")
        if not isinstance(self.end_cursor, SourceCursor):
            raise ValueError("end_cursor must be a SourceCursor")
        if self.start_cursor.source_ordinal > self.end_cursor.source_ordinal:
            raise ValueError("window cursors must be ordered")
        if (
            self.start_cursor.source_ordinal == self.end_cursor.source_ordinal
            and self.start_cursor.redacted_utf8_offset
            > self.end_cursor.redacted_utf8_offset
        ):
            raise ValueError("window cursors must be ordered")
        records = _as_tuple(self.target_records, "target_records")
        spans = _as_tuple(self.target_spans, "target_spans")
        if any(not isinstance(item, SourceRecord) for item in records):
            raise ValueError("target_records must contain SourceRecord values")
        if any(not isinstance(item, SourceSpan) for item in spans):
            raise ValueError("target_spans must contain SourceSpan values")
        object.__setattr__(self, "target_records", records)
        object.__setattr__(self, "target_spans", spans)
        _require_optional_str(self.context_compaction_summary, "context_compaction_summary")
        _require_optional_str(self.context_prev_turn, "context_prev_turn")
        entities = _as_tuple(self.context_known_entities, "context_known_entities")
        if any(not isinstance(item, str) for item in entities):
            raise ValueError("context_known_entities must contain str values")
        object.__setattr__(self, "context_known_entities", entities)


@dataclass(frozen=True)
class ModelEvidenceQuote:
    """Transient model response: ordinal plus exact redacted quote only.

    The consumer verifies the quote against the target span and computes the
    byte bounds and hash. This object is discarded before any persistence.
    """

    source_ordinal: int
    exact_quote: str = field(repr=False)

    def __post_init__(self) -> None:
        _require_int(self.source_ordinal, "source_ordinal")
        require_non_empty(self.exact_quote, "exact_quote")


@dataclass(frozen=True)
class EvidenceRef:
    """Stored evidence locator; quote text is never part of this record."""

    source_ordinal: int
    redacted_utf8_start: int
    redacted_utf8_end: int
    quote_sha256: str
    observed_at: str | None
    timestamp_quality: TimestampQuality

    def __post_init__(self) -> None:
        _require_int(self.source_ordinal, "source_ordinal")
        start = _require_int(self.redacted_utf8_start, "redacted_utf8_start")
        end = _require_int(self.redacted_utf8_end, "redacted_utf8_end")
        if start > end:
            raise ValueError("evidence byte bounds must be ordered")
        require_sha256(self.quote_sha256, "quote_sha256")
        _require_timestamp(self.observed_at, self.timestamp_quality, "evidence")


@dataclass(frozen=True)
class ExtractedEntity:
    """Public-safe entity projection with verified evidence locators."""

    canonical_key: str
    name: str = field(repr=False)
    entity_type: str
    summary: str = field(repr=False)
    evidence: tuple[EvidenceRef, ...]

    def __post_init__(self) -> None:
        require_non_empty(self.canonical_key, "canonical_key")
        require_non_empty(self.name, "name")
        require_non_empty(self.entity_type, "entity_type")
        if not isinstance(self.summary, str):
            raise ValueError("summary must be str")
        evidence = _as_tuple(self.evidence, "evidence")
        if any(not isinstance(item, EvidenceRef) for item in evidence):
            raise ValueError("evidence must contain EvidenceRef values")
        object.__setattr__(self, "evidence", evidence)


@dataclass(frozen=True)
class ExtractedFact:
    """One slot assertion; prior_value_hint is a hint and never evidence."""

    fact_id: str
    slot_key: str
    subject_key: str
    predicate: str
    object_value: str | None = field(default=None, repr=False)
    object_entity_key: str | None = field(default=None, repr=False)
    fact_text: str = field(default="", repr=False)
    slot_cardinality: str = ""
    state_change: str = ""
    prior_value_hint: str | None = field(default=None, repr=False)
    asserted_at: str | None = None
    timestamp_quality: TimestampQuality = "missing"
    evidence: tuple[EvidenceRef, ...] = ()

    def __post_init__(self) -> None:
        for label in ("fact_id", "slot_key", "subject_key", "predicate"):
            require_non_empty(getattr(self, label), label)
        require_non_empty(self.fact_text, "fact_text")
        require_non_empty(self.slot_cardinality, "slot_cardinality")
        require_non_empty(self.state_change, "state_change")
        _require_optional_str(self.object_value, "object_value")
        _require_optional_str(self.object_entity_key, "object_entity_key")
        _require_optional_str(self.prior_value_hint, "prior_value_hint")
        _require_timestamp(self.asserted_at, self.timestamp_quality, "fact")
        evidence = _as_tuple(self.evidence, "evidence")
        if any(not isinstance(item, EvidenceRef) for item in evidence):
            raise ValueError("evidence must contain EvidenceRef values")
        object.__setattr__(self, "evidence", evidence)


@dataclass(frozen=True)
class ExtractionResult:
    """Complete model output for one operation, before the public-safe gate."""

    operation_id: str
    window_id: str
    extractor_version: str
    prompt_version: str
    operation_kind: str
    entities: tuple[ExtractedEntity, ...]
    facts: tuple[ExtractedFact, ...]
    correction_id: str | None = None

    def __post_init__(self) -> None:
        require_sha256(self.operation_id, "operation_id")
        require_sha256(self.window_id, "window_id")
        require_non_empty(self.extractor_version, "extractor_version")
        require_non_empty(self.prompt_version, "prompt_version")
        require_non_empty(self.operation_kind, "operation_kind")
        _require_optional_str(self.correction_id, "correction_id")
        entities = _as_tuple(self.entities, "entities")
        facts = _as_tuple(self.facts, "facts")
        if any(not isinstance(item, ExtractedEntity) for item in entities):
            raise ValueError("entities must contain ExtractedEntity values")
        if any(not isinstance(item, ExtractedFact) for item in facts):
            raise ValueError("facts must contain ExtractedFact values")
        object.__setattr__(self, "entities", entities)
        object.__setattr__(self, "facts", facts)


@dataclass(frozen=True)
class WindowLease:
    """Lease guarding one session's commit cursor and prefix digest."""

    project: str
    session_id_hash: str
    owner: str
    lease_epoch: int
    lease_until: str
    committed_cursor: SourceCursor
    prefix_digest: str

    def __post_init__(self) -> None:
        require_non_empty(self.project, "project")
        require_sha256(self.session_id_hash, "session_id_hash")
        require_non_empty(self.owner, "owner")
        _require_int(self.lease_epoch, "lease_epoch")
        require_non_empty(self.lease_until, "lease_until")
        if not isinstance(self.committed_cursor, SourceCursor):
            raise ValueError("committed_cursor must be a SourceCursor")
        require_sha256(self.prefix_digest, "prefix_digest")


@dataclass(frozen=True)
class GraphFactCandidate:
    """Neo4j fact candidate; supports are PG-checked before any read exposes it."""

    fact_id: str
    operation_id: str
    window_id: str
    subject_key: str
    predicate: str
    object_value: str | None
    object_entity_key: str | None
    fact_text: str = field(repr=False)
    asserted_at: str | None = None
    timestamp_quality: TimestampQuality = "missing"
    supports: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        for label in ("fact_id", "subject_key", "predicate"):
            require_non_empty(getattr(self, label), label)
        require_sha256(self.operation_id, "operation_id")
        require_sha256(self.window_id, "window_id")
        require_non_empty(self.fact_text, "fact_text")
        _require_optional_str(self.object_value, "object_value")
        _require_optional_str(self.object_entity_key, "object_entity_key")
        _require_timestamp(self.asserted_at, self.timestamp_quality, "candidate")
        supports = _as_tuple(self.supports, "supports")
        for item in supports:
            require_sha256(item, "supports")
        object.__setattr__(self, "supports", supports)


def stable_window_id(
    project: str,
    session_id_hash: str,
    source_locator_hash: str,
    boundary_anchor: str,
    spans: Iterable[SourceSpan],
    slice_content_hash: str,
) -> str:
    """Stable slice identity from actual boundaries, spans and redacted content.

    The append-only source revision, context summaries and retry counters are
    deliberately absent, so re-reading the same slice keeps the same identity.
    """
    require_non_empty(project, "project")
    require_sha256(session_id_hash, "session_id_hash")
    require_sha256(source_locator_hash, "source_locator_hash")
    require_non_empty(boundary_anchor, "boundary_anchor")
    require_sha256(slice_content_hash, "slice_content_hash")
    try:
        normalized = spans if isinstance(spans, tuple) else tuple(spans)
    except TypeError as exc:
        raise ValueError("spans must be an iterable of SourceSpan") from exc
    encoded: list[list[int]] = []
    for span in normalized:
        if not isinstance(span, SourceSpan):
            raise ValueError("spans must contain SourceSpan values")
        encoded.append(
            [span.source_ordinal, span.redacted_utf8_start, span.redacted_utf8_end]
        )
    return hash_payload(
        [
            "pi_window.v1",
            project,
            session_id_hash,
            source_locator_hash,
            boundary_anchor,
            encoded,
            slice_content_hash,
        ]
    )


def stable_pi_version_key(extractor_version: str, prompt_version: str) -> str:
    """Derive a version namespace without changing existing operation identities.

    This helper does not activate a version, migrate legacy nodes, or fence
    writers. Those operations require the separate project transition gate.
    """
    require_non_empty(extractor_version, "extractor_version")
    require_non_empty(prompt_version, "prompt_version")
    return hash_payload(["pi_version.v1", extractor_version, prompt_version])


def stable_operation_id(
    window_id: str,
    extractor_version: str,
    prompt_version: str,
    operation_kind: str,
    correction_id: str | None = None,
) -> str:
    """Stable operation identity; retry attempts and source revision are excluded."""
    require_sha256(window_id, "window_id")
    require_non_empty(extractor_version, "extractor_version")
    require_non_empty(prompt_version, "prompt_version")
    require_non_empty(operation_kind, "operation_kind")
    _require_optional_str(correction_id, "correction_id")
    return hash_payload(
        [
            "pi_operation.v1",
            window_id,
            extractor_version,
            prompt_version,
            operation_kind,
            correction_id or "",
        ]
    )


def stable_fact_id(
    *,
    slot_key: str,
    subject_key: str,
    predicate: str,
    object_value: str | None = None,
    object_entity_key: str | None = None,
    fact_text: str,
) -> str:
    """Deterministic semantic fact identity independent of untrusted LLM fact_id."""
    require_non_empty(slot_key, "slot_key")
    require_non_empty(subject_key, "subject_key")
    require_non_empty(predicate, "predicate")
    require_non_empty(fact_text, "fact_text")
    _require_optional_str(object_value, "object_value")
    _require_optional_str(object_entity_key, "object_entity_key")
    digest = hash_payload(
        [
            "pi_fact.v1",
            slot_key,
            subject_key,
            predicate,
            object_value or "",
            object_entity_key or "",
            fact_text,
        ]
    ).split(":", 1)[1]
    return f"pi_fact:{digest}"


@dataclass(frozen=True)
class PiGraphAction:
    """Admitted graph action ticket binding PG admission to the Neo4j witness."""

    project: str
    version_key: str
    generation: int
    session_id_hash: str
    window_id: str
    operation_id: str
    phase: str
    action_id: str
    owner: str
    lease_epoch: int


__all__ = [
    "EvidenceRef",
    "ExtractionResult",
    "PiGraphAction",
    "ExtractionWindow",
    "ExtractedEntity",
    "ExtractedFact",
    "GraphFactCandidate",
    "ModelEvidenceQuote",
    "stable_pi_version_key",
    "PositionKind",
    "SourceCursor",
    "SourcePosition",
    "SourceRecord",
    "SourceRecordKind",
    "SourceRole",
    "SourceSpan",
    "SourceStreamAttestation",
    "TimestampQuality",
    "WindowLease",
    "stable_fact_id",
    "stable_operation_id",
    "stable_window_id",
]
