"""Deterministic consumer contracts for the shared Pi extraction wire models."""

from __future__ import annotations

import pytest

from agent_knowledge.llm_brain_core.pi_compact.models import (
    EvidenceRef,
    ExtractionResult,
    ExtractionWindow,
    ExtractedEntity,
    ExtractedFact,
    GraphFactCandidate,
    ModelEvidenceQuote,
    SourceCursor,
    SourcePosition,
    SourceRecord,
    SourceSpan,
    SourceStreamAttestation,
    WindowLease,
    stable_fact_id,
    stable_operation_id,
    stable_pi_version_key,
    stable_window_id,
)

H1 = "sha256:" + "1" * 64
H2 = "sha256:" + "2" * 64
H3 = "sha256:" + "3" * 64
H4 = "sha256:" + "4" * 64
CANARY = "TOPSECRET_CANARY_VALUE"


def _record(*, summary: str | None = None) -> SourceRecord:
    return SourceRecord(
        source_ordinal=4,
        position=SourcePosition("jsonl_bytes", 12, 24),
        kind="turn",
        role="user",
        observed_at="2026-01-01T00:00:00Z",
        timestamp_quality="exact_turn_ts",
        redacted_text=CANARY,
        summary_context=summary,
        raw_record_sha256=H1,
        redacted_record_sha256=H2,
        prefix_digest_after=H3,
    )


def _span(start: int = 0, end: int = 6) -> SourceSpan:
    return SourceSpan(source_ordinal=4, redacted_utf8_start=start, redacted_utf8_end=end)


def _cursor(offset: int = 0) -> SourceCursor:
    return SourceCursor(source_ordinal=4, redacted_utf8_offset=offset, prefix_digest=H3)


def _evidence() -> EvidenceRef:
    return EvidenceRef(
        source_ordinal=4,
        redacted_utf8_start=1,
        redacted_utf8_end=5,
        quote_sha256=H4,
        observed_at="2026-01-01T00:00:00Z",
        timestamp_quality="exact_turn_ts",
    )


def _window(*, revision: str = "r1", end_offset: int = 6) -> ExtractionWindow:
    return ExtractionWindow(
        window_id=stable_window_id("demo", H1, H2, "compaction", [_span(0, end_offset)], H3),
        project="demo",
        provider="codex",
        session_id_hash=H1,
        source_locator_hash=H2,
        boundary_anchor="compaction",
        start_cursor=_cursor(0),
        end_cursor=_cursor(end_offset),
        target_records=[_record()],
        target_spans=[_span(0, end_offset)],
        slice_content_hash=H3,
        observed_source_revision=revision,
        context_compaction_summary=CANARY,
        context_prev_turn=CANARY,
        context_known_entities=[CANARY],
    )


def test_source_position_enforces_kind_specific_bounds() -> None:
    assert SourcePosition("jsonl_bytes", 7, 7).raw_byte_end == 7
    assert SourcePosition("sqlite_row", sqlite_row_key=0).sqlite_row_key == 0
    with pytest.raises(ValueError):
        SourcePosition("jsonl_bytes", 9, 8)
    with pytest.raises(ValueError):
        SourcePosition("jsonl_bytes", 1, 2, sqlite_row_key=3)
    with pytest.raises(ValueError):
        SourcePosition("sqlite_row", raw_byte_start=1)
    with pytest.raises(ValueError):
        SourcePosition("parquet_row", sqlite_row_key=1)


def test_source_record_rejects_unproven_timestamp_and_turn_summary() -> None:
    with pytest.raises(ValueError):
        SourceRecord(
            1,
            SourcePosition("sqlite_row", sqlite_row_key=1),
            "turn",
            "user",
            None,
            "exact_turn_ts",
            "ok",
            None,
            H1,
            H2,
            H3,
        )
    with pytest.raises(ValueError):
        SourceRecord(
            1,
            SourcePosition("sqlite_row", sqlite_row_key=1),
            "turn",
            "user",
            "2026-01-01T00:00:00Z",
            "missing",
            "ok",
            None,
            H1,
            H2,
            H3,
        )
    with pytest.raises(ValueError):
        _record(summary=CANARY)
    assert SourceRecord(
        2,
        SourcePosition("sqlite_row", sqlite_row_key=1),
        "compaction_complete",
        None,
        None,
        "missing",
        "ok",
        CANARY,
        H1,
        H2,
        H3,
    ).kind == "compaction_complete"


def test_source_content_and_bad_hashes_never_leak_through_repr_or_errors() -> None:
    record = _record()
    assert CANARY not in repr(record)
    with pytest.raises(ValueError) as exc:
        SourceRecord(
            4,
            SourcePosition("jsonl_bytes", 0, 1),
            "turn",
            "user",
            "2026-01-01T00:00:00Z",
            "exact_turn_ts",
            "ok",
            None,
            CANARY,
            H2,
            H3,
        )
    assert CANARY not in str(exc.value)


def test_attestation_accepts_zero_compaction_and_balances_counts() -> None:
    def attestation(*, complete: bool, total: int, turn: int) -> SourceStreamAttestation:
        return SourceStreamAttestation(
            provider="codex",
            session_id_hash=H1,
            source_locator_hash=H2,
            source_revision="snap-1",
            scanned_ordinal_start=10,
            scanned_ordinal_end=14,
            total_raw_records=total,
            emitted_turn_records=turn,
            emitted_compaction_records=0,
            intentionally_filtered_records=2,
            corrupt_or_unknown_records=1,
            stream_complete=complete,
            compaction_events_preserved=True,
            redaction_untruncated=True,
            prefix_digest=H3,
            redaction_version="v1",
        )

    assert attestation(complete=True, total=4, turn=1).stream_complete is True
    assert attestation(complete=False, total=100, turn=1).stream_complete is False
    with pytest.raises(ValueError):
        attestation(complete=True, total=4, turn=2)
    with pytest.raises(ValueError):
        attestation(complete=False, total=2, turn=1)


def test_cursor_and_span_allow_zero_length_but_reject_negative_or_reversed() -> None:
    assert _cursor().redacted_utf8_offset == 0
    assert _span(3, 3).redacted_utf8_end == 3
    with pytest.raises(ValueError):
        SourceCursor(-1, 0, H3)
    with pytest.raises(ValueError):
        SourceCursor(1, -1, H3)
    with pytest.raises(ValueError):
        _span(6, 5)
    with pytest.raises(ValueError):
        _span(-1, 2)


def test_window_id_tracks_real_bounds_not_provenance_or_context() -> None:
    first = _window(revision="r1")
    later = _window(revision="r2")
    assert first.window_id == later.window_id
    assert first.window_id == stable_window_id(
        "demo", H1, H2, "compaction", [_span(0, 6)], H3
    )
    assert first.window_id != stable_window_id(
        "demo", H1, H2, "compaction", [_span(0, 7)], H3
    )
    assert first.window_id != stable_window_id(
        "demo", H1, H2, "periodic", [_span(0, 6)], H3
    )
    assert first.window_id != stable_window_id(
        "demo", H1, H2, "compaction", [_span(0, 6)], H4
    )


def test_window_requires_ordered_cursors_and_hides_context() -> None:
    window = _window()
    assert isinstance(window.target_records[0], SourceRecord)
    assert isinstance(window.target_spans[0], SourceSpan)
    assert CANARY not in repr(window)
    with pytest.raises(ValueError):
        ExtractionWindow(
            window_id=window.window_id,
            project="demo",
            provider="codex",
            session_id_hash=H1,
            source_locator_hash=H2,
            boundary_anchor="compaction",
            start_cursor=_cursor(9),
            end_cursor=_cursor(6),
            target_records=[],
            target_spans=[],
            slice_content_hash=H3,
            observed_source_revision="r1",
        )


def test_evidence_storage_has_no_quote_text_and_repr_hides_quotes() -> None:
    assert "exact_quote" not in EvidenceRef.__dataclass_fields__
    quote = ModelEvidenceQuote(source_ordinal=4, exact_quote=CANARY)
    assert CANARY not in repr(quote)
    with pytest.raises(ValueError):
        ModelEvidenceQuote(source_ordinal=4, exact_quote="")
    reference = _evidence()
    assert reference.redacted_utf8_start < reference.redacted_utf8_end
    with pytest.raises(ValueError):
        EvidenceRef(4, 6, 5, H4, None, "missing")


def test_extracted_output_keeps_verified_types_and_generic_errors() -> None:
    entity = ExtractedEntity("e1", CANARY, "person", CANARY, [_evidence()])
    fact = ExtractedFact(
        fact_id="f1",
        slot_key="s1",
        subject_key="e1",
        predicate="status",
        object_value=None,
        object_entity_key="e2",
        fact_text=CANARY,
        slot_cardinality="one",
        state_change="changed",
        prior_value_hint=CANARY,
        asserted_at="2026-01-01T00:00:00Z",
        timestamp_quality="exact_turn_ts",
        evidence=[],
    )
    result = ExtractionResult(
        operation_id=stable_operation_id(H1, "v1", "p1", "extract"),
        window_id=H1,
        extractor_version="v1",
        prompt_version="p1",
        operation_kind="extract",
        entities=[entity],
        facts=[fact],
    )
    assert isinstance(result.entities, tuple) and isinstance(result.facts, tuple)
    assert all(CANARY not in repr(item) for item in (entity, fact, result))
    with pytest.raises(ValueError) as exc:
        ExtractedFact(
            "f2", "s1", "e1", "status", None, "e2", CANARY, "one", "changed",
            None, None, "guessed", [],
        )
    assert CANARY not in str(exc.value)


def test_lease_and_graph_candidate_validate_supports_and_lease_epoch() -> None:
    lease = WindowLease("demo", H1, "worker-a", 3, "2026-01-01T00:05:00Z", _cursor(), H3)
    assert lease.lease_epoch == 3
    with pytest.raises(ValueError):
        WindowLease("demo", H1, "worker-a", -1, "2026-01-01T00:05:00Z", _cursor(), H3)
    candidate = GraphFactCandidate(
        fact_id="f1",
        operation_id=stable_operation_id(H1, "v1", "p1", "extract"),
        window_id=H1,
        subject_key="e1",
        predicate="status",
        object_value="done",
        object_entity_key=None,
        fact_text=CANARY,
        supports=[H4],
    )
    assert candidate.supports == (H4,)
    assert CANARY not in repr(candidate)
    with pytest.raises(ValueError):
        GraphFactCandidate("f1", H2, H1, "e1", "status", None, None, CANARY, supports=["bad"])


def test_operation_id_is_retry_stable_and_correction_scoped() -> None:
    baseline = stable_operation_id(H1, "v1", "p1", "extract")
    assert baseline == stable_operation_id(H1, "v1", "p1", "extract")
    assert baseline != stable_operation_id(H1, "v2", "p1", "extract")
    assert baseline != stable_operation_id(H1, "v1", "p2", "extract")
    assert baseline != stable_operation_id(H1, "v1", "p1", "extract", "correction-1")
    assert stable_operation_id(H1, "v1", "p1", "extract", None) == baseline


def test_synthetic_pi_prompt_versions_have_stable_distinct_operation_ids() -> None:
    window = "sha256:" + "a" * 64
    v1 = stable_operation_id(window, "pi-window.v1", "pi-graph.v1", "window")
    v2 = stable_operation_id(window, "pi-window.v1", "pi-graph.v2", "window")
    assert v1 == "sha256:8dd712294dc2021fce95d3f8882f7af24202ba5867b35b7937e62844dd00871f"
    assert v2 == "sha256:cb62f8e126353cf8dc0e20f17e5a18864f403d965272dac9d9ead293e52bf132"
    assert v1 != v2


def test_pi_version_namespace_is_stable_and_unambiguous() -> None:
    v1 = stable_pi_version_key("pi-window.v1", "pi-graph.v1")
    assert v1 == "sha256:df924a70a62c4a51c77ce0091233bc555acbb056cfbabec84a83df75ce2948d5"
    assert v1 == stable_pi_version_key("pi-window.v1", "pi-graph.v1")
    assert v1 != stable_pi_version_key("pi-window.v1", "pi-graph.v2")
    assert v1 != stable_pi_version_key("pi-window.v2", "pi-graph.v1")
    assert stable_pi_version_key("a:b", "c") != stable_pi_version_key("a", "b:c")
    assert stable_pi_version_key("extractor", "prompt") != stable_pi_version_key("prompt", "extractor")
    with pytest.raises(ValueError):
        stable_pi_version_key("", "pi-graph.v1")
    with pytest.raises(ValueError):
        stable_pi_version_key("pi-window.v1", "")
    with pytest.raises(ValueError):
        stable_pi_version_key("  ", "pi-graph.v1")


def test_stable_fact_id_is_deterministic_semantic_and_opaque() -> None:
    from agent_knowledge.public_safe_util import OPAQUE_ID_RE

    base = stable_fact_id(
        slot_key="slot-1",
        subject_key="subj-1",
        predicate="decided",
        object_value="sqlite",
        object_entity_key=None,
        fact_text="Use sqlite for local state",
    )
    assert base.startswith("pi_fact:")
    assert OPAQUE_ID_RE.fullmatch(base)
    assert base == stable_fact_id(
        slot_key="slot-1",
        subject_key="subj-1",
        predicate="decided",
        object_value="sqlite",
        object_entity_key="",
        fact_text="Use sqlite for local state",
    )
    assert base != stable_fact_id(
        slot_key="slot-2", subject_key="subj-1", predicate="decided",
        object_value="sqlite", object_entity_key=None, fact_text="Use sqlite for local state",
    )
    assert base != stable_fact_id(
        slot_key="slot-1", subject_key="subj-2", predicate="decided",
        object_value="sqlite", object_entity_key=None, fact_text="Use sqlite for local state",
    )
    assert base != stable_fact_id(
        slot_key="slot-1", subject_key="subj-1", predicate="prefers",
        object_value="sqlite", object_entity_key=None, fact_text="Use sqlite for local state",
    )
    assert base != stable_fact_id(
        slot_key="slot-1", subject_key="subj-1", predicate="decided",
        object_value="postgres", object_entity_key=None, fact_text="Use sqlite for local state",
    )
    assert base != stable_fact_id(
        slot_key="slot-1", subject_key="subj-1", predicate="decided",
        object_value="sqlite", object_entity_key="ent-1", fact_text="Use sqlite for local state",
    )
    assert base != stable_fact_id(
        slot_key="slot-1", subject_key="subj-1", predicate="decided",
        object_value="sqlite", object_entity_key=None, fact_text="Different text",
    )
    with pytest.raises(ValueError):
        stable_fact_id(
            slot_key=" ", subject_key="subj-1", predicate="decided", fact_text="text",
        )
