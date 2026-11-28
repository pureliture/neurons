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
from datetime import datetime, timezone
import hashlib
import json
from types import SimpleNamespace
from typing import Any

from . import slicer
from .correction_cli import (
    DEFAULT_BUDGET_BYTES,
    DEFAULT_EXTRACTOR_VERSION,
    DEFAULT_PROMPT_VERSION,
    DEFAULT_TTL_SECONDS,
    _support_triples,
    canonical_window,
    load_source_snapshot,
    run_graph_fact_correction,
    run_pi_window_pipeline,
)
from .models import (
    SourceCursor,
    SourcePosition,
    SourceRecord,
    SourceStreamAttestation,
)
from .neo4j_store import PiNeo4jStore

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
        ordinal = int(target[0]["source_ordinal"])
        window_id = str(payload.get("window_id") or "")
        marker = f"PI_EVIDENCE_{ordinal}"
        evidence = [{"source_ordinal": ordinal, "exact_quote": marker}]
        digest = hashlib.sha256(window_id.encode("utf-8")).hexdigest()[:12]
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
                        "fact_id": "pi_fact:" + digest,
                        "slot_key": "pi_slot",
                        "subject_key": "pi_subject:" + digest,
                        "predicate": "records",
                        "object_value": "pi_value",
                        "object_entity_key": None,
                        "fact_text": "synthetic pi fact",
                        "slot_cardinality": "one",
                        "state_change": "assert",
                        "prior_value_hint": None,
                        "evidence": evidence,
                    }
                ],
            },
            separators=(",", ":"),
        )


class _FakePg:
    """In-memory authority with the same fail-closed gates as the SQL lane."""

    def __init__(self) -> None:
        self.leases: dict[tuple[str, str], Any] = {}
        self.outputs: dict[tuple[str, str], Any] = {}
        self.operations: dict[tuple[str, str, str], dict[str, Any]] = {}
        self.supports: dict[tuple[str, str, str], dict[str, Any]] = {}
        self.last_result: Any = SimpleNamespace(facts=(), entities=())
        self.commit_calls = 0
        self.verify_calls = 0

    @staticmethod
    def _key(lease: Any) -> tuple[str, str]:
        return (str(lease.project), str(lease.session_id_hash))

    def acquire_pi_session_lease(
        self, project: str, session_id_hash: str, owner: str, ttl_seconds: int
    ) -> Any | None:
        key = (project, session_id_hash)
        lease = self.leases.get(key)
        if lease is None:
            lease = SimpleNamespace(
                project=project,
                session_id_hash=session_id_hash,
                owner=owner,
                lease_epoch=1,
                lease_until=datetime.now(timezone.utc).isoformat(),
                committed_cursor=SourceCursor(0, 0, slicer.GENESIS_CURSOR_PREFIX_DIGEST),
                prefix_digest=slicer.GENESIS_CURSOR_PREFIX_DIGEST,
            )
            self.leases[key] = lease
            return lease
        return lease if lease.owner == owner else None

    def renew_pi_session_lease(self, lease: Any, ttl_seconds: int) -> Any:
        return lease

    def save_durable_pi_extraction(self, lease: Any, window: Any, result: Any) -> None:
        self.last_result = result
        key = (str(result.operation_id), str(window.window_id))
        if key in self.outputs and self.outputs[key] != result.operation_id:
            raise RuntimeError("durable output identity changed")
        self.outputs[key] = result.operation_id

    def commit_pi_window_operation(
        self,
        lease: Any,
        window_id: str,
        operation_id: str,
        new_cursor: Any,
        superseded_window_ids: Sequence[str] = (),
    ) -> None:
        if (operation_id, window_id) not in self.outputs:
            raise RuntimeError("durable output is missing")
        key = self._key(lease)
        current = self.leases[key].committed_cursor
        if (new_cursor.source_ordinal, new_cursor.redacted_utf8_offset) < (
            current.source_ordinal,
            current.redacted_utf8_offset,
        ):
            raise RuntimeError("cursor cannot move backwards")
        self.leases[key] = SimpleNamespace(
            **{**vars(self.leases[key]), "committed_cursor": new_cursor}
        )
        self.operations[(lease.project, window_id, operation_id)] = {
            "cursor": new_cursor,
            "epoch": lease.lease_epoch,
            "promoted": False,
            "superseded": tuple(superseded_window_ids),
        }
        fake_window = SimpleNamespace(window_id=window_id)
        for _, _, support in _support_triples(
            lease.project, fake_window, self.last_result
        ):
            self.supports[(support, window_id, operation_id)] = {
                "disputed": False,
                "window_id": window_id,
                "operation_id": operation_id,
            }
        self.commit_calls += 1

    def load_unpromoted_pi_operations(
        self, project: str, session_id_hash: str
    ) -> tuple[Any, ...]:
        lease = self.leases.get((project, session_id_hash))
        entries = []
        for (op_project, window_id, operation_id), row in self.operations.items():
            if op_project != project or row["promoted"]:
                continue
            entries.append(
                SimpleNamespace(
                    lease=lease,
                    window=SimpleNamespace(
                        window_id=window_id, project=project, session_id_hash=session_id_hash
                    ),
                    result=SimpleNamespace(operation_id=operation_id, entities=(), facts=()),
                    cursor=row["cursor"],
                    window_id=window_id,
                    operation_id=operation_id,
                    superseded_window_ids=row["superseded"],
                )
            )
        return tuple(entries)

    def mark_pi_operation_promoted(self, project: str, window_id: str, operation_id: str) -> None:
        key = (project, window_id, operation_id)
        if key not in self.operations:
            raise RuntimeError("operation is not committed")
        self.operations[key]["promoted"] = True

    def dispute_pi_supports(
        self, project: str, fact_id: str, support_ids: Sequence[str], reason_code: str
    ) -> str:
        keys = [key for key in self.supports if key[0] in support_ids]
        if len(keys) != len(set(support_ids)):
            raise RuntimeError("dispute did not cover every support")
        for key in keys:
            self.supports[key]["disputed"] = True
        return "pi-correction:" + hashlib.sha256(
            "|".join([project, fact_id, *support_ids]).encode("utf-8")
        ).hexdigest()

    def verify_committed_pi_supports(
        self, project: str, supports: Sequence[tuple[str, str, str]]
    ) -> set[str]:
        self.verify_calls += 1
        accepted: set[str] = set()
        for window_id, operation_id, support_id in supports:
            row = self.supports.get((support_id, window_id, operation_id))
            operation = self.operations.get((project, window_id, operation_id))
            if row is not None and operation is not None and not row["disputed"]:
                accepted.add(support_id)
        return accepted


class _Result:
    def __init__(self, records: list[Any]) -> None:
        self._records = records

    def single(self) -> Any | None:
        return self._records[0] if self._records else None

    def __iter__(self):
        return iter(self._records)


class _Tx:
    def __init__(self, driver: "_FakeDriver") -> None:
        self._driver = driver

    def run(self, cypher: str, params: dict[str, Any] | None = None) -> _Result:
        return _Result(self._driver.response(cypher, dict(params or {})))


class _Session:
    def __init__(self, driver: "_FakeDriver") -> None:
        self._driver = driver

    def __enter__(self) -> "_Session":
        return self

    def __exit__(self, *_args: Any) -> bool:
        return False

    def execute_write(self, fn: Any, *args: Any) -> Any:
        self._driver.writes += 1
        return fn(_Tx(self._driver), *args)

    def execute_read(self, fn: Any, *args: Any) -> Any:
        self._driver.reads += 1
        return fn(_Tx(self._driver), *args)


class _FakeDriver:
    """Shaped exactly like a Neo4j driver session, backed by pilot state."""

    def __init__(self) -> None:
        self.operations: dict[tuple[str, str], str] = {}
        self.epochs: dict[tuple[str, str], int] = {}
        self.facts: dict[tuple[str, str], dict[str, Any]] = {}
        self.supports: dict[str, dict[str, Any]] = {}
        self.writes = 0
        self.reads = 0

    def session(self, **_kwargs: Any) -> _Session:
        return _Session(self)

    def response(self, cypher: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        project = str(params.get("project") or "")
        if "RETURN f AS fact, o.window_id" in cypher:
            rows: list[dict[str, Any]] = []
            for (op_project, fact_id), fact in self.facts.items():
                operation_id = str(fact.get("operation_id") or "")
                if op_project != project:
                    continue
                if self.operations.get((project, operation_id)) != "PROMOTED":
                    continue
                currentness = str(fact.get("currentness") or "")
                if (
                    not currentness
                    and self.operations.get((project, operation_id)) == "PROMOTED"
                ):
                    currentness = "current"
                if not params.get("include_historical") and currentness not in {"current", "conflict"}:
                    continue
                asserted = str(fact.get("asserted_at") or "")
                as_of = params.get("as_of")
                if as_of and (not asserted or asserted > str(as_of)):
                    continue
                terms = list(params.get("terms") or ())
                if terms and not any(term in str(fact.get("search_text") or "").lower() for term in terms):
                    continue
                supports = [
                    dict(support)
                    for support in self.supports.values()
                    if str(support.get("fact_id") or "") == fact_id
                    and support.get("active") is True
                    and support.get("disputed") is False
                ]
                rows.append(
                    {
                        "fact": dict(fact),
                        "window_id": str(fact.get("window_id") or ""),
                        "lease_epoch": self.epochs.get((project, operation_id), 0),
                        "supports": supports,
                    }
                )
            return rows[: int(params.get("limit") or 50)]
        if "RETURN o.status AS status" in cypher:
            key = (project, str(params.get("operation_id") or ""))
            return [
                {
                    "status": self.operations.get(key, "MISSING"),
                    "lease_epoch": self.epochs.get(key, 0),
                }
            ]
        if "SET o.window_id=$window_id" in cypher:
            key = (project, str(params.get("operation_id") or ""))
            self.operations[key] = "STAGED"
            self.epochs[key] = int(params.get("lease_epoch") or 0)
            return []
        if "SET f.slot_key=row.slot_key" in cypher:
            for fact in params.get("facts", ()):
                stored_fact = dict(fact)
                stored_fact.setdefault("currentness", "staged")
                stored_fact["operation_id"] = str(params.get("operation_id") or "")
                stored_fact["window_id"] = str(params.get("window_id") or "")
                self.facts[(project, str(stored_fact.get("fact_id") or ""))] = stored_fact
            return []
        if "SET s.window_id=row.window_id" in cypher:
            for support in (
                *list(params.get("fact_supports", ()) or ()),
                *list(params.get("entity_supports", ()) or ()),
            ):
                stored_support = dict(support)
                stored_support["active"] = True
                stored_support["disputed"] = False
                self.supports[str(stored_support.get("support_id") or "")] = stored_support
            return []
        if "RETURN f AS fact" in cypher:
            operation_id = str(params.get("operation_id") or "")
            return [
                {"fact": dict(fact)}
                for fact in self.facts.values()
                if str(fact.get("operation_id") or "") == operation_id
            ]
        if "c.timestamp_quality AS timestamp_quality" in cypher:
            return []
        if "SET f.currentness=$currentness" in cypher:
            fact = self.facts.get((project, str(params.get("fact_id") or "")))
            if fact is not None:
                fact["currentness"] = params.get("currentness")
                fact["conflict"] = params.get("conflict")
            return []
        if "SET o.status='PROMOTED'" in cypher:
            key = (project, str(params.get("operation_id") or ""))
            self.operations[key] = "PROMOTED"
            return []
        if "SET s.active=false, s.deactivated_by" in cypher:
            for support_id in params.get("support_ids", ()):
                support = self.supports.get(str(support_id))
                if support is not None:
                    support["active"] = False
            return []
        if "UNWIND $window_ids AS wid" in cypher:
            stale = set(params.get("window_ids", ()))
            for support in self.supports.values():
                if str(support.get("window_id") or "") in stale:
                    support["active"] = False
            return []
        return []


def _runtime() -> tuple[_FakePg, PiNeo4jStore, _FixtureClient]:
    pg = _FakePg()
    store = PiNeo4jStore(driver=_FakeDriver())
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
        and first["counts"]["windows_sliced"] == 3
        and first["counts"]["model_calls"] == 3
        and first["counts"]["windows_promoted"] == 3
        and second.get("status") == "ok"
        and second["counts"]["model_calls"] == 0
        and len(client.calls) == 3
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
    at_0930 = store.query_fact_candidates(_PROJECT, "pi", as_of="2026-11-28T09:30:00+00:00")
    unrestricted = store.query_fact_candidates(_PROJECT, "pi")
    ok = (
        result.get("status") == "ok"
        and result["counts"]["windows_sliced"] == 3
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
    fact_id = "pi_fact:" + hashlib.sha256(window_id.encode("utf-8")).hexdigest()[:12]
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
