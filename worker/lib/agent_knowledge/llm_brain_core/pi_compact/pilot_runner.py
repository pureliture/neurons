"""Deterministic synthetic pilot harness for the Pi CLI pipeline.

Every case uses canonical ``pi_compact.models`` values, an in-memory PG
authority, an injected Neo4j driver and a scripted Pi prompt client. No live
session, database, cluster, model, raw transcript or credential is touched.
The harness reports counters and opaque references only.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from dataclasses import asdict, replace
import hashlib
import json
from typing import Any

from . import slicer
from .correction_cli import (
    DEFAULT_BUDGET_BYTES,
    DEFAULT_EXTRACTOR_VERSION,
    DEFAULT_PROMPT_VERSION,
    DEFAULT_TTL_SECONDS,
    canonical_window,
    load_source_snapshot,
    run_graph_fact_correction,
    run_pi_window_pipeline,
)
from .models import (
    SourcePosition,
    SourceRecord,
    SourceStreamAttestation,
    stable_pi_version_key,
)
from .neo4j_store import PiNeo4jStore
from .pilot_fakes import _FakeDriver, _FakePg

PILOT_SCHEMA_VERSION = "neuron_pi_pilot.v1"
_PROJECT = "pi-pilot-project"
_PROVIDER = "synthetic-provider"
_SESSION = "sha256:" + "a" * 64
_LOCATOR = "sha256:" + "b" * 64
_REDACTION_VERSION = "redaction.pilot.v1"
_T_AT_08 = "2026-11-28T08:30:00+00:00"
_T_AT_09 = "2026-11-28T09:00:00+00:00"
_T_AT_10 = "2026-11-28T10:00:00+00:00"

PILOT_CASES = (
    "compaction_twice_and_residual",
    "no_compaction",
    "long_session_incremental",
    "late_backfill_as_of",
    "correction_reverify",
)


def _digest(value: str) -> str:
    return "sha256:" + hashlib.sha256(value.encode("utf-8")).hexdigest()


def _record(
    ordinal: int,
    *,
    observed_at: str | None = None,
    kind: str = "turn",
    role: str | None = "user",
    summary_context: str | None = None,
) -> SourceRecord:
    marker = f"PI_EVIDENCE_{ordinal}"
    text = f"synthetic context for ordinal {ordinal} {marker}" if kind == "turn" else marker
    raw_digest = _digest(f"record:{ordinal}:{kind}")
    redacted_digest = _digest(text)
    return SourceRecord(
        source_ordinal=ordinal,
        position=SourcePosition("jsonl_bytes", ordinal * 100, ordinal * 100 + len(text), None),
        kind=kind,  # type: ignore[arg-type]
        role=role,  # type: ignore[arg-type]
        observed_at=observed_at,
        timestamp_quality="exact_turn_ts" if observed_at else "missing",
        redacted_text=text,
        summary_context=summary_context,
        raw_record_sha256=raw_digest,
        redacted_record_sha256=redacted_digest,
        prefix_digest_after=_digest("placeholder"),
    )


def _compaction(ordinal: int, summary: str) -> SourceRecord:
    return _record(ordinal, kind="compaction_complete", role=None, summary_context=summary)


def _snapshot(
    records: Sequence[SourceRecord],
    *,
    revision: str,
    filtered: int = 0,
) -> dict[str, Any]:
    """Build a complete attested snapshot with the slicer's prefix chain."""
    chain = slicer.compute_prefix_chain(tuple(records))
    bound = tuple(
        replace(record, prefix_digest_after=chain[index]) for index, record in enumerate(records)
    )
    turns = sum(1 for record in bound if record.kind == "turn")
    compactions = sum(1 for record in bound if record.kind == "compaction_complete")
    attestation = SourceStreamAttestation(
        provider=_PROVIDER,
        session_id_hash=_SESSION,
        source_locator_hash=_LOCATOR,
        source_revision=revision,
        scanned_ordinal_start=0,
        scanned_ordinal_end=len(bound),
        total_raw_records=len(bound) + filtered,
        emitted_turn_records=turns,
        emitted_compaction_records=compactions,
        intentionally_filtered_records=filtered,
        corrupt_or_unknown_records=0,
        stream_complete=True,
        compaction_events_preserved=True,
        redaction_untruncated=True,
        prefix_digest=chain[-1] if chain else slicer.GENESIS_CURSOR_PREFIX_DIGEST,
        redaction_version=_REDACTION_VERSION,
    )
    return {
        "kind": "pi_source_snapshot",
        "attestation": asdict(attestation),
        "records": [
            {
                "source_ordinal": record.source_ordinal,
                "position": {
                    "position_kind": record.position.position_kind,
                    "raw_byte_start": record.position.raw_byte_start,
                    "raw_byte_end": record.position.raw_byte_end,
                    "sqlite_row_key": record.position.sqlite_row_key,
                },
                "kind": record.kind,
                "role": record.role,
                "observed_at": record.observed_at,
                "timestamp_quality": record.timestamp_quality,
                "redacted_text": record.redacted_text,
                "summary_context": record.summary_context,
                "raw_record_sha256": record.raw_record_sha256,
                "redacted_record_sha256": record.redacted_record_sha256,
                "prefix_digest_after": record.prefix_digest_after,
                "event_id_hash": record.event_id_hash,
                "parent_id_hash": record.parent_id_hash,
            }
            for record in bound
        ],
    }


class _FixtureClient:
    """One deterministic JSON response per window, with verified local quotes."""

    def __init__(self) -> None:
        self.calls: list[str] = []

    def prompt(self, message: str) -> str:
        self.calls.append(message)
        _head, separator, payload_text = message.partition("\n")
        if not separator:
            raise RuntimeError("fixture prompt has no payload")
        payload = json.loads(payload_text)
        target = list(payload.get("target_records") or ())
        if not target:
            raise RuntimeError("fixture prompt has no target")
        ordinals = [int(record["source_ordinal"]) for record in target]
        window_id = str(payload.get("window_id") or "")
        digest = hashlib.sha256(window_id.encode("utf-8")).hexdigest()[:12]
        evidence = [
            {"source_ordinal": ordinal, "exact_quote": f"PI_EVIDENCE_{ordinal}"}
            for ordinal in ordinals
        ]
        return json.dumps(
            {
                "entities": [
                    {
                        "canonical_key": "pi_entity:" + digest,
                        "name": "Pi Fixture Entity",
                        "entity_type": "PiEntity",
                        "summary": "synthetic entity",
                        "evidence": evidence,
                    }
                ],
                "facts": [
                    {
                        "fact_id": "pi_fact:"
                        + hashlib.sha256(f"{window_id}:{ordinal}".encode("utf-8")).hexdigest()[:12],
                        "slot_key": f"pi_slot:{ordinal}",
                        "subject_key": "pi_subject:" + digest,
                        "predicate": "records",
                        "object_value": f"pi_value:{ordinal}",
                        "object_entity_key": None,
                        "fact_text": "synthetic pi fact",
                        "slot_cardinality": "one",
                        "state_change": "assert",
                        "prior_value_hint": None,
                        "evidence": [
                            {
                                "source_ordinal": ordinal,
                                "exact_quote": f"PI_EVIDENCE_{ordinal}",
                            }
                        ],
                    }
                    for ordinal in ordinals
                ],
            },
            separators=(",", ":"),
        )


def _runtime() -> tuple[_FakePg, PiNeo4jStore, _FixtureClient]:
    pg = _FakePg()
    store = PiNeo4jStore(driver=_FakeDriver(), read_allowlist=(_PROJECT,))
    client = _FixtureClient()
    return pg, store, client


def _run(
    snapshot: Mapping[str, Any],
    pg: Any,
    store: Any,
    client: Any,
    *,
    budget_bytes: int = DEFAULT_BUDGET_BYTES,
) -> dict[str, Any]:
    return run_pi_window_pipeline(
        pg=pg,
        store=store,
        client=client,
        snapshot=snapshot,
        project=_PROJECT,
        owner="pilot-worker",
        extractor_version=DEFAULT_EXTRACTOR_VERSION,
        prompt_version=DEFAULT_PROMPT_VERSION,
        budget_bytes=budget_bytes,
        ttl_seconds=DEFAULT_TTL_SECONDS,
    )


def _window_ids(snapshot: Mapping[str, Any]) -> tuple[str, ...]:
    attestation, records = load_source_snapshot(snapshot)
    sliced = slicer.slice_source_stream(
        records=records,
        attestation=attestation,
        project=_PROJECT,
        provider=_PROVIDER,
        session_id_hash=_SESSION,
        source_locator_hash=_LOCATOR,
        redaction_version=_REDACTION_VERSION,
        committed_cursor=None,
        budget_bytes=DEFAULT_BUDGET_BYTES,
    )
    return tuple(
        canonical_window(
            window,
            project=_PROJECT,
            session_id_hash=_SESSION,
            source_locator_hash=_LOCATOR,
        ).window_id
        for window in sliced.windows
    )


def _report(case: str, **values: Any) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "schema_version": PILOT_SCHEMA_VERSION,
        "case": case,
        "mode": "synthetic",
        "real_resources_used": False,
        "status": "failed",
        "raw_paths_printed": False,
    }
    payload.update(values)
    return payload


def case_compaction_twice_and_residual() -> dict[str, Any]:
    pg, store, client = _runtime()
    records = (
        _record(0),
        _compaction(1, "synthetic summary one"),
        _record(2),
        _compaction(3, "synthetic summary two"),
        _record(4),
    )
    snapshot = _snapshot(records, revision="pilot-rev-1")
    first = _run(snapshot, pg, store, client)
    second = _run(snapshot, pg, store, client)
    ok = (
        first.get("status") == "ok"
        and first["counts"]["windows_sliced"] == 1
        and first["counts"]["model_calls"] == 1
        and first["counts"]["windows_promoted"] == 1
        and second.get("status") == "ok"
        and second["counts"]["model_calls"] == 0
        and len(client.calls) == 1
    )
    return _report(
        "compaction_twice_and_residual",
        status="ok" if ok else "failed",
        first=first,
        second=second,
        model_calls=len(client.calls),
    )


def case_no_compaction() -> dict[str, Any]:
    pg, store, client = _runtime()
    snapshot = _snapshot((_record(0), _record(1)), revision="pilot-rev-1")
    result = _run(snapshot, pg, store, client)
    ok = (
        result.get("status") == "ok"
        and result["counts"]["windows_sliced"] == 1
        and result["counts"]["model_calls"] == 1
    )
    return _report(
        "no_compaction",
        status="ok" if ok else "failed",
        pipeline=result,
        model_calls=len(client.calls),
    )


def case_long_session_incremental() -> dict[str, Any]:
    pg, store, client = _runtime()
    first_records = (_record(0), _record(1), _record(2))
    first = _run(_snapshot(first_records, revision="pilot-rev-1"), pg, store, client)
    appended = _snapshot(first_records + (_record(3), _record(4)), revision="pilot-rev-2")
    incremental_budget = len(_record(3).redacted_text.encode("utf-8"))
    second = _run(appended, pg, store, client, budget_bytes=incremental_budget)
    ok = (
        first.get("status") == "ok"
        and second.get("status") == "ok"
        and first["counts"]["windows_sliced"] == 1
        and second["counts"]["windows_sliced"] == 2
        and second["counts"]["model_calls"] == 2
        and len(client.calls) == 3
    )
    return _report(
        "long_session_incremental",
        status="ok" if ok else "failed",
        first=first,
        second=second,
        model_calls=len(client.calls),
    )


def case_late_backfill_as_of() -> dict[str, Any]:
    pg, store, client = _runtime()
    records = (
        _record(0, observed_at=_T_AT_09),
        _compaction(1, "synthetic summary"),
        _record(2, observed_at=_T_AT_10),
        _compaction(3, "synthetic summary"),
        _record(4, observed_at=_T_AT_08),
    )
    result = _run(_snapshot(records, revision="pilot-rev-1"), pg, store, client)
    version_key = stable_pi_version_key(DEFAULT_EXTRACTOR_VERSION, DEFAULT_PROMPT_VERSION)
    at_0930 = store.query_fact_candidates(_PROJECT, "pi", as_of="2026-11-28T09:30:00+00:00", version_key=version_key, generation=1)
    unrestricted = store.query_fact_candidates(_PROJECT, "pi", version_key=version_key, generation=1)
    ok = (
        result.get("status") == "ok"
        and result["counts"]["windows_sliced"] == 1
        and len(at_0930) == 2
        and len(unrestricted) == 3
        and all(str(candidate.asserted_at) <= "2026-11-28T09:30:00+00:00" for candidate in at_0930)
    )
    return _report(
        "late_backfill_as_of",
        status="ok" if ok else "failed",
        pipeline=result,
        as_of_candidates=[candidate.fact_id for candidate in at_0930],
        candidate_count=len(unrestricted),
    )


def case_correction_reverify() -> dict[str, Any]:
    pg, store, client = _runtime()
    snapshot = _snapshot((_record(0),), revision="pilot-rev-1")
    initial = _run(snapshot, pg, store, client)
    window_id = _window_ids(snapshot)[0]
    before_calls = len(client.calls)
    old_supports = [
        support
        for (support, _saved_window, _operation), row in pg.supports.items()
        if row.get("window_id") == window_id and not row.get("disputed", False)
    ]
    if not old_supports:
        return _report("correction_reverify", status="failed", reason="pilot_support_missing")
    version_key = stable_pi_version_key(DEFAULT_EXTRACTOR_VERSION, DEFAULT_PROMPT_VERSION)
    candidates = store.query_fact_candidates(
        _PROJECT, "pi", version_key=version_key, generation=1,
    )
    if not candidates:
        return _report("correction_reverify", status="failed", reason="pilot_fact_missing")
    fact_id = candidates[0].fact_id
    corrected = run_graph_fact_correction(
        project=_PROJECT,
        fact_id=fact_id,
        support_ids=(old_supports[0],),
        source_snapshot=snapshot,
        window_id=window_id,
        pg=pg,
        store=store,
        client=client,
        owner="pilot-worker",
    )
    old_triples = [
        (window_id, row.get("operation_id", _operation), support)
        for (support, _saved_window, _operation), row in pg.supports.items()
        if support == old_supports[0]
    ]
    still_excluded = pg.verify_committed_pi_supports(_PROJECT, old_triples)
    missing_source = run_graph_fact_correction(
        project=_PROJECT,
        fact_id=fact_id,
        support_ids=old_supports,
        source_snapshot=None,
        window_id=window_id,
        pg=pg,
        store=store,
        client=client,
        owner="pilot-worker",
    )
    ok = (
        initial.get("status") == "ok"
        and corrected.get("status") == "ok"
        and corrected.get("pipeline", {}).get("verified_supports", 0) > 0
        and not still_excluded
        and missing_source.get("status") == "excluded_source_missing"
        and len(client.calls) == before_calls + 1
    )
    return _report(
        "correction_reverify",
        status="ok" if ok else "failed",
        initial=initial,
        correction=corrected,
        missing_source=missing_source,
        model_calls=len(client.calls),
    )


_PILOT_FUNCTIONS = {
    "compaction_twice_and_residual": case_compaction_twice_and_residual,
    "no_compaction": case_no_compaction,
    "long_session_incremental": case_long_session_incremental,
    "late_backfill_as_of": case_late_backfill_as_of,
    "correction_reverify": case_correction_reverify,
}


def run_pilot_case(case: str) -> dict[str, Any]:
    handler = _PILOT_FUNCTIONS.get(str(case))
    if handler is None:
        return _report(str(case), status="failed", reason="unknown_pilot_case")
    return handler()


def run_all_pilots() -> tuple[dict[str, Any], ...]:
    return tuple(run_pilot_case(case) for case in PILOT_CASES)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="neuron-knowledge pi-pilot")
    parser.add_argument("--case", default="all", choices=("all", *PILOT_CASES))
    args = parser.parse_args(argv)
    reports = run_all_pilots() if args.case == "all" else (run_pilot_case(args.case),)
    for report in reports:
        print(json.dumps(report, sort_keys=True))
    return 0 if all(report.get("status") == "ok" for report in reports) else 1


__all__ = [
    "PILOT_CASES",
    "PILOT_SCHEMA_VERSION",
    "case_compaction_twice_and_residual",
    "case_correction_reverify",
    "case_late_backfill_as_of",
    "case_long_session_incremental",
    "case_no_compaction",
    "main",
    "run_all_pilots",
    "run_pilot_case",
]
