"""Shared Pi CLI lane: canonical window pipeline and ``graph-fact-correct``.

The pipeline uses only the canonical ``pi_compact.models`` wire types. It never
copies the slicer's transport dataclasses, never invents a store or a model
result, and never prints source text, quotes, DSNs or credentials. A failure
leaves disputed evidence excluded and never moves a commit cursor.
"""

from __future__ import annotations

import argparse
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import fields, replace
import json
import math
import os
from pathlib import Path
import sys
from uuid import uuid4
from types import SimpleNamespace
from typing import Any

from ...postgres_store.pgvector_store import PgVectorStore
from ...public_safe_util import SafeErrorClass, SafeReasonCode, build_safe_gap_diagnostic
from ...redaction import redact_text_v2
from .._util import extract_safe_error_diagnostics
from ..neo4j_write_policy import require_pi_store_writes_enabled
from ..runtime_graph import build_pi_write_store_from_env, pi_graph_store_from_env
from . import contract, slicer
from .extractor import MAX_SPLIT_DEPTH_CAP, PiRpcClient, PiRpcError, extract_window
from .models import (
    ExtractionWindow,
    GraphFactCandidate,
    SourceCursor,
    SourcePosition,
    SourceRecord,
    SourceSpan,
    SourceStreamAttestation,
    WindowLease,
    stable_operation_id,
    stable_pi_version_key,
    stable_window_id,
)
from .neo4j_store import PiFactOwnershipConflictError, PiNeo4jStore, support_id_for

PI_PIPELINE_SCHEMA_VERSION = "neuron_pi_pipeline.v1"
PI_CORRECTION_SCHEMA_VERSION = "neuron_pi_graph_fact_correction.v1"
DEFAULT_EXTRACTOR_VERSION = "pi-window.v1"
DEFAULT_PROMPT_VERSION = "pi-graph.v1"
DEFAULT_BUDGET_BYTES = 1_048_576
DEFAULT_TTL_SECONDS = 900
DEFAULT_OWNER = "neurons-pi-worker"
_OK_STATUSES = frozenset({"ok", "already_running"})

_PI_DELIVERY_WIRE_FIELD = "piSourceStream"
_DELIVERY_REASON_CHARS = frozenset("abcdefghijklmnopqrstuvwxyz0123456789_")


def _needs_fact_retry(window: Any, result: Any) -> bool:
    if _field(result, "facts", ()):
        return False
    return bool(contract.candidate_tokens(window))


def _pi_delivery_reason(exc: BaseException) -> str:
    reason = str(getattr(exc, "reason", "") or "").strip().lower()
    if not reason or any(char not in _DELIVERY_REASON_CHARS for char in reason):
        return "pi_delivery_wire_invalid"
    return "pi_delivery_" + reason

def _pi_wire_is_redacted(value: Any) -> bool:
    if isinstance(value, str):
        return redact_text_v2(value) == value
    if isinstance(value, Mapping):
        return all(
            _pi_wire_is_redacted(key) and _pi_wire_is_redacted(item)
            for key, item in value.items()
        )
    if isinstance(value, (list, tuple)):
        return all(_pi_wire_is_redacted(item) for item in value)
    return True

def iter_delivery_source_snapshots(
    state_db: Any,
    *,
    project: str = "",
    page_size: int = 100,
) -> tuple[tuple[Mapping[str, Any], ...], tuple[str, ...]]:
    """Read redacted Pi wires from successful private delivery payloads.

    Only delivery_jobs evidence with status ``succeeded`` and a matching
    payload hash is eligible. Invalid or unredacted wire becomes a fixed
    public-safe gap reason; it is never returned to the pipeline, so no commit
    cursor can advance from it. No source value is written to a report.
    """
    from ...couchdb_source.document_model import (
        PiSourceStreamRejected,
        validate_pi_source_stream,
    )

    snapshots: list[Mapping[str, Any]] = []
    gaps: list[str] = []
    scope = str(project or "")
    page = max(1, min(int(page_size or 100), 1000))
    with state_db.connect() as connection:
        cursor = connection.execute(
            """
            SELECT
                payload.idempotency_key AS idempotency_key,
                payload.storage_kind AS storage_kind,
                payload.payload_json AS payload_json,
                CASE WHEN payload.storage_kind = 'archive_zstd'
                     THEN payload.payload_project
                     ELSE COALESCE(
                            NULLIF(
                              json_extract(
                                payload.payload_json,
                                '$.payload.document.metadata.project'
                              ),
                              ''
                            ),
                            json_extract(payload.payload_json, '$.source.project'),
                            ''
                          ) END AS delivery_project
            FROM delivery_payloads AS payload
            JOIN delivery_jobs AS job
              ON job.idempotency_key = payload.idempotency_key
            WHERE job.status = 'succeeded'
              AND job.payload_hash = payload.payload_hash
              AND (
                (
                  json_valid(payload.payload_json)
                  AND json_type(
                        CASE WHEN json_valid(payload.payload_json)
                             THEN payload.payload_json ELSE '{}' END,
                        '$.piSourceStream'
                      ) IS NOT NULL
                  AND (? = '' OR COALESCE(
                        NULLIF(
                          json_extract(
                            payload.payload_json,
                            '$.payload.document.metadata.project'
                          ),
                          ''
                        ),
                        json_extract(payload.payload_json, '$.source.project'),
                        ''
                      ) = ?)
                ) OR (
                  payload.storage_kind = 'archive_zstd'
                  AND (? = '' OR payload.payload_project = ?)
                )
              )
            ORDER BY payload.recorded_at ASC, payload.idempotency_key ASC
            """,
            (scope, scope, scope, scope),
        )
        while True:
            rows = cursor.fetchmany(page)
            if not rows:
                break
            for row in rows:
                storage_kind = str(row["storage_kind"] or "sqlite_inline")
                if storage_kind == "archive_zstd":
                    # Archive rows intentionally store no inline payload_json;
                    # the body is resolved through the archive-aware reader.
                    resolver = getattr(state_db, "get_delivery_payload", None)
                    envelope = None
                    if callable(resolver):
                        try:
                            envelope = resolver(str(row["idempotency_key"] or ""))
                        except Exception:
                            envelope = None
                    if not isinstance(envelope, Mapping):
                        gaps.append("pi_delivery_payload_invalid")
                        continue
                elif storage_kind != "sqlite_inline":
                    gaps.append("pi_delivery_payload_invalid")
                    continue
                else:
                    try:
                        envelope = json.loads(str(row["payload_json"]))
                    except (TypeError, ValueError):
                        gaps.append("pi_delivery_payload_invalid")
                        continue
                    if not isinstance(envelope, Mapping):
                        gaps.append("pi_delivery_payload_invalid")
                        continue
                wire = envelope.get(_PI_DELIVERY_WIRE_FIELD)
                if wire is None and storage_kind == "archive_zstd":
                    # Inline rows are pre-filtered on wire presence in SQL.
                    # Archive rows cannot be, so a missing wire is out of scope
                    # rather than a gap.
                    continue
                if not isinstance(wire, Mapping):
                    gaps.append("pi_delivery_wire_missing")
                    continue
                if not _pi_wire_is_redacted(wire):
                    gaps.append("pi_delivery_wire_unredacted")
                    continue
                try:
                    validate_pi_source_stream(wire)
                except PiSourceStreamRejected as exc:
                    gaps.append(_pi_delivery_reason(exc))
                    continue
                snapshot: dict[str, Any] = {
                    "kind": "pi_source_snapshot",
                    "project": str(row["delivery_project"] or ""),
                    "attestation": dict(wire["attestation"]),
                    "records": [dict(record) for record in wire["records"]],
                }
                try:
                    load_source_snapshot(snapshot)
                except Exception:
                    gaps.append("pi_delivery_snapshot_invalid")
                    continue
                snapshots.append(snapshot)
    return tuple(snapshots), tuple(gaps)

_AUTH_ENV_NAMES = (
    "ANTHROPIC_API_KEY",
    "ANTHROPIC_AUTH_TOKEN",
    "ANTHROPIC_BASE_URL",
    "OPENAI_API_KEY",
    "OPENAI_BASE_URL",
    "GOOGLE_API_KEY",
    "GEMINI_API_KEY",
    "OPENROUTER_API_KEY",
    "LLM_BRAIN_LLM_API_KEY",
    "LLM_BRAIN_LLM_BASE_URL",
    "OPENCODE_API_KEY"
)
_TLS_ENV_NAMES = (
    "SSL_CERT_FILE",
    "SSL_CERT_DIR",
    "NODE_EXTRA_CA_CERTS",
    "HTTPS_PROXY",
    "HTTP_PROXY",
    "NO_PROXY",
)
_DSN_ENV_NAMES = (
    "NEURON_LBRAIN_PGVECTOR_DSN",
    "LLM_BRAIN_PGVECTOR_DSN",
    "NEURON_LEDGER_PG_DSN",
)
_NEO4J_URI_ENV_NAMES = ("LLM_BRAIN_NEO4J_URI", "NEO4J_URI")


class PiPipelineError(RuntimeError):
    """Fail-closed Pi CLI error; messages never contain source or secret data."""


def _safe_reason(exc: BaseException) -> str:
    if isinstance(exc, PiRpcError):
        return str(getattr(exc, "reason_code", SafeReasonCode.FAILED.value))
    try:
        return str(extract_safe_error_diagnostics(exc).get("reason_code") or "pi_pipeline_failed")
    except Exception:
        return "pi_pipeline_failed"


def _field(value: Any, name: str, default: Any = None) -> Any:
    if value is None:
        return default
    if isinstance(value, Mapping):
        return value.get(name, default)
    return getattr(value, name, default)


def _row_value(row: Any, name: str, index: int) -> Any:
    if isinstance(row, Mapping):
        return row.get(name)
    try:
        return row[index]
    except (IndexError, KeyError, TypeError):
        return None


def _json_mapping(value: Any) -> dict[str, Any]:
    if isinstance(value, Mapping):
        return dict(value)
    if isinstance(value, (str, bytes, bytearray)):
        try:
            parsed = json.loads(value)
        except (json.JSONDecodeError, TypeError, ValueError):
            return {}
        return dict(parsed) if isinstance(parsed, Mapping) else {}
    return {}


def _genesis_prefix() -> str:
    """Read the slicer's published genesis; no local digest convention is added."""
    return str(getattr(slicer, "GENESIS_PREFIX_DIGEST", "") or "sha256:" + "0" * 64)


def cursor_from_mapping(value: Any) -> SourceCursor:
    """Build the canonical cursor from a lease row or a canonical instance."""
    if isinstance(value, SourceCursor):
        return value
    raw = _json_mapping(value)
    offset = raw.get("redacted_utf8_offset")
    if offset is None:
        offset = raw.get("redacted_utf8_end", raw.get("redacted_utf8_start", 0))
    prefix = str(raw.get("prefix_digest") or _genesis_prefix())
    try:
        return SourceCursor(int(raw.get("source_ordinal", 0)), int(offset), prefix)
    except (TypeError, ValueError) as exc:
        raise PiPipelineError("pi committed cursor is malformed") from exc


class PiPgAuthorityAdapter:
    """Delegating PG authority with the unpromoted-receipt lookup in one place.

    ``PgVectorStore`` owns the table contract; this wrapper only issues a read
    of committed, unpromoted receipts and shapes them into canonical leases.
    """

    def __init__(self, store: Any) -> None:
        self._store = store

    def __getattr__(self, name: str) -> Any:
        return getattr(self._store, name)

    def promoted_pi_support_ordinals(
        self, project: str, session_id_hash: str
    ) -> set[int]:
        """Return source ordinals with committed, promoted, non-disputed support.

        Timeline promotion is allowed only when every prompt/response event has
        at least one durable PG support row.  The join follows the same
        operation/session identity used by the receipt loader.
        """
        scope = getattr(self._store, "_scope", None)
        if scope is None:
            raise PiPipelineError("pi pg store has no durable receipt scope")
        with scope(write=False) as db:
            with db.cursor() as cur:
                cur.execute(
                    """
                    SELECT DISTINCT (s.evidence_json->>'source_ordinal')::int AS ordinal
                      FROM pi_fact_supports s
                      JOIN pi_window_operations o
                        ON o.project = s.project
                       AND o.operation_id = s.operation_id
                      JOIN pi_extraction_outputs x
                        ON x.project = s.project
                       AND x.operation_id = s.operation_id
                     WHERE s.project = %s
                       AND x.session_id_hash = %s
                       AND s.disputed_at IS NULL
                       AND o.state = 'committed'
                       AND o.promoted_at IS NOT NULL
                    """,
                    (project, session_id_hash),
                )
                rows = cur.fetchall()
        ordinals: set[int] = set()
        for row in rows or ():
            value = _row_value(row, "ordinal", 0)
            if value is None:
                continue
            try:
                ordinals.add(int(value))
            except (TypeError, ValueError):
                continue
        return ordinals

    def load_unpromoted_pi_operations(
        self, project: str, session_id_hash: str
    ) -> tuple[Any, ...]:
        scope = getattr(self._store, "_scope", None)
        if scope is None:
            raise PiPipelineError("pi pg store has no durable receipt scope")
        with scope(write=False) as db:
            with db.cursor() as cur:
                cur.execute(
                    """
                    SELECT o.window_id, o.operation_id, o.lease_epoch, o.cursor_json,
                           o.receipt_json, l.owner, l.lease_until, l.prefix_digest
                      FROM pi_window_operations o
                      JOIN pi_extraction_outputs x
                        ON x.project = o.project
                       AND x.window_id = o.window_id
                       AND x.operation_id = o.operation_id
                      JOIN pi_session_leases l
                        ON l.project = o.project
                       AND l.session_id_hash = x.session_id_hash
                     WHERE o.project = %s
                       AND x.session_id_hash = %s
                       AND o.state = 'committed'
                       AND o.promoted_at IS NULL
                     ORDER BY o.committed_at, o.window_id
                    """,
                    (project, session_id_hash),
                )
                rows = cur.fetchall()
        entries: list[Any] = []
        for row in rows or ():
            window_id = str(_row_value(row, "window_id", 0) or "")
            operation_id = str(_row_value(row, "operation_id", 1) or "")
            cursor = _json_mapping(_row_value(row, "cursor_json", 3))
            receipt = _json_mapping(_row_value(row, "receipt_json", 4))
            lease = WindowLease(
                project=project,
                session_id_hash=session_id_hash,
                owner=str(_row_value(row, "owner", 5) or ""),
                lease_epoch=int(_row_value(row, "lease_epoch", 2) or 0),
                lease_until=str(_row_value(row, "lease_until", 6) or ""),
                committed_cursor=cursor_from_mapping(cursor),
                prefix_digest=str(_row_value(row, "prefix_digest", 7) or ""),
            )
            entries.append(
                SimpleNamespace(
                    lease=lease,
                    window=SimpleNamespace(
                        window_id=window_id,
                        project=project,
                        session_id_hash=session_id_hash,
                    ),
                    result=SimpleNamespace(
                        operation_id=operation_id,
                        window_id=window_id,
                        entities=(),
                        facts=(),
                    ),
                    cursor=cursor,
                    window_id=window_id,
                    operation_id=operation_id,
                    superseded_window_ids=tuple(
                        str(item) for item in receipt.get("superseded_window_ids", ())
                    ),
                )
            )
        return tuple(entries)


def _allowed_fields(model: type) -> frozenset[str]:
    return frozenset(item.name for item in fields(model))


def _check_fields(payload: Mapping[str, Any], allowed: frozenset[str], label: str) -> None:
    if set(payload) - allowed:
        raise PiPipelineError(f"pi source {label} has unsupported fields")


def _canonical_record(value: Any) -> SourceRecord:
    if isinstance(value, SourceRecord):
        return value
    values = {item.name: getattr(value, item.name) for item in fields(SourceRecord)}
    position = values.get("position")
    if not isinstance(position, SourcePosition):
        values["position"] = SourcePosition(
            **{item.name: getattr(position, item.name) for item in fields(SourcePosition)}
        )
    return SourceRecord(**values)


def _canonical_attestation(value: Any) -> SourceStreamAttestation:
    if isinstance(value, SourceStreamAttestation):
        return value
    return SourceStreamAttestation(
        **{item.name: getattr(value, item.name) for item in fields(SourceStreamAttestation)}
    )


def load_source_snapshot(
    payload: Mapping[str, Any],
) -> tuple[SourceStreamAttestation, tuple[SourceRecord, ...]]:
    """Validate a complete redacted snapshot without ever storing its text."""
    if not isinstance(payload, Mapping):
        raise PiPipelineError("pi source snapshot must be an object")
    if str(payload.get("kind") or "pi_source_snapshot") != "pi_source_snapshot":
        raise PiPipelineError("pi source snapshot kind is unsupported")
    raw_attestation = payload.get("attestation")
    raw_records = payload.get("records")
    if not isinstance(raw_attestation, Mapping):
        raise PiPipelineError("pi source attestation is missing")
    if not isinstance(raw_records, (list, tuple)):
        raise PiPipelineError("pi source records are missing")
    _check_fields(raw_attestation, _allowed_fields(SourceStreamAttestation), "attestation")
    records: list[SourceRecord] = []
    for raw in raw_records:
        if not isinstance(raw, Mapping):
            raise PiPipelineError("pi source record must be an object")
        _check_fields(raw, _allowed_fields(SourceRecord), "record")
        values = dict(raw)
        position = values.get("position")
        if isinstance(position, Mapping):
            values["position"] = SourcePosition(**dict(position))
        records.append(SourceRecord(**values))
    return SourceStreamAttestation(**dict(raw_attestation)), tuple(records)


def iter_source_snapshots(path: Path) -> tuple[Mapping[str, Any], ...]:
    """Read one JSON object per line; no line is ever written to a report."""
    try:
        text = path.read_text(encoding="utf-8")
    except OSError as exc:
        raise PiPipelineError("pi source snapshot file is unreadable") from exc
    snapshots: list[Mapping[str, Any]] = []
    for line in text.splitlines():
        if not line.strip():
            continue
        try:
            value = json.loads(line)
        except json.JSONDecodeError as exc:
            raise PiPipelineError("pi source snapshot line is invalid json") from exc
        if not isinstance(value, Mapping):
            raise PiPipelineError("pi source snapshot line must be an object")
        snapshots.append(value)
    return tuple(snapshots)


def canonical_window(
    window: Any,
    *,
    project: str,
    session_id_hash: str,
    source_locator_hash: str,
) -> ExtractionWindow:
    """Project a slicer window onto the canonical wire contract."""
    start = _field(window, "start_cursor") or _field(window, "start")
    end = _field(window, "end_cursor") or _field(window, "end")
    spans = tuple(
        SourceSpan(
            int(_field(item, "source_ordinal")),
            int(_field(item, "redacted_utf8_start")),
            int(_field(item, "redacted_utf8_end")),
            record_start_offset=(
                int(rso) if (rso := _field(item, "record_start_offset")) is not None else None
            ),
        )
        for item in (_field(window, "target_spans", ()) or ())
    )
    content_hash = str(_field(window, "slice_content_hash", "") or "")
    window_id = stable_window_id(
        project,
        session_id_hash,
        source_locator_hash,
        str(_field(window, "boundary_anchor", "") or ""),
        spans,
        content_hash,
    )
    return ExtractionWindow(
        window_id=window_id,
        project=project,
        provider=str(_field(window, "provider", "") or ""),
        session_id_hash=session_id_hash,
        source_locator_hash=source_locator_hash,
        boundary_anchor=str(_field(window, "boundary_anchor", "") or ""),
        start_cursor=cursor_from_mapping(start),
        end_cursor=cursor_from_mapping(end),
        target_records=tuple(
            _canonical_record(item) for item in (_field(window, "target_records", ()) or ())
        ),
        target_spans=spans,
        slice_content_hash=content_hash,
        observed_source_revision=str(_field(window, "observed_source_revision", "") or ""),
        context_compaction_summary=_field(window, "context_compaction_summary"),
        context_prev_turn=_field(window, "context_prev_turn"),
        context_known_entities=tuple(_field(window, "context_known_entities", ()) or ()),
    )


def _support_triples(
    project: str, window: Any, result: Any
) -> list[tuple[str, str, str]]:
    """Build sha256 support ids for canonical extracted facts only."""
    triples: list[tuple[str, str, str]] = []
    window_id = str(_field(window, "window_id", ""))
    for fact in _field(result, "facts", ()):
        supports = tuple(
            support_id_for(
                project,
                window_id,
                str(_field(result, "operation_id", "")),
                str(_field(fact, "fact_id", "")),
                item,
            )
            for item in (_field(fact, "evidence", ()) or ())
        )
        # Construct the canonical candidate: its support allowlist is sha256 only.
        GraphFactCandidate(
            fact_id=str(_field(fact, "fact_id", "")),
            operation_id=str(_field(result, "operation_id", "")),
            window_id=window_id,
            subject_key=str(_field(fact, "subject_key", "")),
            predicate=str(_field(fact, "predicate", "")),
            object_value=_field(fact, "object_value"),
            object_entity_key=_field(fact, "object_entity_key"),
            fact_text=str(_field(fact, "fact_text", "")),
            asserted_at=_field(fact, "asserted_at"),
            timestamp_quality=str(_field(fact, "timestamp_quality", "missing") or "missing"),
            supports=supports,
        )
        triples.extend(
            (window_id, str(_field(result, "operation_id", "")), support)
            for support in supports
        )
    return triples


def run_pi_window_pipeline(
    *,
    pg: Any,
    store: Any,
    client: Any,
    snapshot: Mapping[str, Any],
    project: str,
    owner: str = DEFAULT_OWNER,
    extractor_version: str = DEFAULT_EXTRACTOR_VERSION,
    prompt_version: str = DEFAULT_PROMPT_VERSION,
    operation_kind: str = "window",
    correction_id: str | None = None,
    budget_bytes: int = DEFAULT_BUDGET_BYTES,
    ttl_seconds: int = DEFAULT_TTL_SECONDS,
    cursor_policy: str = "advance",
    superseded_window_ids: Sequence[str] = (),
    window_id_filter: str = "",
    verify_supports: bool = False,
) -> dict[str, Any]:
    """Run the complete verified source -> durable -> promoted Pi sequence."""
    require_pi_store_writes_enabled(store)
    counts = {
        "windows_sliced": 0,
        "windows_extracted": 0,
        "windows_reused": 0,
        "windows_resumed": 0,
        "windows_blocked": 0,
        "windows_promoted": 0,
        "model_calls": 0,
        "cursor_advances": 0,
    }
    skipped_operations: list[dict[str, str]] = []
    seen_skips: set[tuple[str, str]] = set()

    def record_skipped_operation(win_id: str, op_id: str, skip_stage: str) -> None:
        key = (win_id, op_id)
        if key in seen_skips:
            return
        seen_skips.add(key)
        skipped_operations.append(
            {
                "operation_ref": hash_payload_text(op_id),
                "window_ref": hash_payload_text(win_id),
                "stage": skip_stage,
                "reason_code": SafeErrorClass.PI_FACT_OWNERSHIP_CONFLICT_ERROR.value,
            }
        )

    report: dict[str, Any] = {
        "schema_version": PI_PIPELINE_SCHEMA_VERSION,
        "status": "failed",
        "project_ref": hash_payload_text(project),
        "operation_kind": operation_kind,
        "counts": counts,
        "gaps": [],
        "skipped_operations": skipped_operations,
        "raw_paths_printed": False,
    }
    verified_support_count = 0
    pg_committed = False
    stage = "load_source"
    try:
        attestation, records = load_source_snapshot(snapshot)
        provider = str(attestation.provider)
        session_id_hash = str(attestation.session_id_hash)
        source_locator_hash = str(attestation.source_locator_hash)
        redaction_version = str(attestation.redaction_version)
        report["source"] = {
            "provider_ref": hash_payload_text(provider),
            "session_id_hash": session_id_hash,
            "source_locator_hash": source_locator_hash,
            "revision_ref": hash_payload_text(str(attestation.source_revision)),
            "redaction_version_ref": hash_payload_text(redaction_version),
        }

        stage = "reconcile"
        version_key = stable_pi_version_key(extractor_version, prompt_version)
        registry = pg.read_pi_version_snapshot(project)
        generation = _field(registry, "generation")
        if _field(registry, "write_version_key") != version_key:
            raise PiPipelineError("pi write version unavailable")
        if not store.reconcile_session_action(pg, project, version_key, generation, session_id_hash):
            report["status"] = "busy"
            report["reason_code"] = SafeReasonCode.PI_GRAPH_ACTION_INFLIGHT.value
            return report
        stage = "lease"
        pg_lease = pg.acquire_fenced_pi_lease(
            project, session_id_hash, owner, ttl_seconds,
            version_key=version_key, generation=generation,
        )
        if pg_lease is None:
            report["status"] = "already_running"
            return report
        lease = dict(pg_lease)
        report["lease_epoch"] = lease["lease_epoch"]

        def verify_output_supports(window: Any, result: Any) -> None:
            nonlocal verified_support_count
            triples = _support_triples(project, window, result)
            if not triples:
                raise PiPipelineError("pi correction produced no evidence")
            accepted = set(pg.verify_fenced_pi_supports(
                project, triples, version_key=version_key, generation=generation,
                session_id_hash=session_id_hash,
            ) or ())
            if any(support not in accepted for _, _, support in triples):
                raise PiPipelineError("pi support re-verification failed")
            verified_support_count += len(triples)
            report["verified_supports"] = verified_support_count

        def graph_action(phase: str, window_id: str, operation_id: str, action: Any,
                         superseded: Sequence[str] = (), *, rejectable: bool = False) -> bool:
            action_id = "sha256:" + __import__("hashlib").sha256(uuid4().bytes).hexdigest()
            ticket = pg.begin_fenced_pi_graph_action(
                lease, window_id, operation_id, phase=phase, action_id=action_id,
                superseded_window_ids=superseded,
            )
            try:
                action(ticket)
            except PiFactOwnershipConflictError:
                if not rejectable:
                    raise
                # The ownership guard runs before the Neo4j transaction commits,
                # so the witness can be sealed revoked immediately.  PG cleanup
                # removes only the action witness row; the durable receipt,
                # extraction output, evidence rows, and sibling supports remain.
                store.revoke_action_witness(ticket)
                pg.finish_revoked_pi_graph_action(ticket)
                return False
            pg.finish_fenced_pi_graph_action(
                project, version_key, generation, window_id, operation_id,
                phase=phase, action_id=action_id,
            )
            return True

        # Committed-but-unpromoted receipts are replayed for every cursor
        # policy: a hold-cursor correction can crash between graph commit and
        # PG finish exactly like an advance window can, and the durable
        # receipt must be promoted without re-extraction either way.
        stage = "resume_stage"
        filtered_window_handled = False
        prior_entries: tuple[Any, ...] = tuple(pg.load_fenced_unpromoted_pi_operations(lease) or ())
        if prior_entries:
            pg_committed = True
        rejected_replacements: set[tuple[str, str]] = set()
        for entry in prior_entries:
            stage = "resume_stage"
            window_id = str(_field(entry, "window_id", ""))
            operation_id = str(_field(entry, "operation_id", ""))
            receipt_lease = {**lease, "lease_epoch": int(_field(entry, "lease_epoch"))}
            graph_status = store.fenced_operation_status(
                project, window_id, operation_id, int(_field(entry, "lease_epoch")),
                version_key=version_key, generation=generation,
                expected_payload_hash=store.receipt_payload_hash(receipt_lease, _field(entry, "window"), _field(entry, "result")),
            )
            superseded = tuple(_field(entry, "superseded_window_ids", ()) or ())
            if graph_status is None:
                result = _field(entry, "result")
                if store.correction_replacement_is_blocked(
                    project=project, lease=receipt_lease,
                    window=_field(entry, "window"), result=result,
                    superseded_window_ids=superseded,
                ):
                    # A certainly rejected correction replacement is excluded
                    # before opening any inflight action.  It is not discarded:
                    # every later replay re-probes current graph state.
                    rejected_replacements.add((window_id, operation_id))
                    counts["windows_blocked"] += 1
                    record_skipped_operation(window_id, operation_id, "resume_stage")
                    continue
                staged = graph_action(
                    "stage", window_id, operation_id,
                    lambda ticket: store.stage_operation(
                        receipt_lease, _field(entry, "window"), result, pg=pg, ticket=ticket,
                    ),
                    rejectable=True,
                )
                if not staged:
                    counts["windows_blocked"] += 1
                    rejected_replacements.add((window_id, operation_id))
                    record_skipped_operation(window_id, operation_id, "resume_stage")
                    continue
            stage = "resume_promote"
            graph_action("promote", window_id, operation_id, lambda ticket: store.promote_operation(
                project, window_id, operation_id, int(_field(entry, "lease_epoch")),
                superseded,
                version_key=version_key, generation=generation, pg=pg, ticket=ticket,
            ), superseded)
            if verify_supports and window_id == window_id_filter:
                verify_output_supports(_field(entry, "window"), _field(entry, "result"))
            if window_id_filter and window_id == window_id_filter:
                filtered_window_handled = True
            counts["windows_resumed"] += 1

        committed = {
            str(_field(entry, "window_id", "")): entry for entry in prior_entries
            if (str(_field(entry, "window_id", "")), str(_field(entry, "operation_id", ""))) not in rejected_replacements
        }
        stage = "slice"
        slice_result = slicer.slice_source_stream(
            records=records,
            attestation=_canonical_attestation(attestation),
            project=project,
            provider=provider,
            session_id_hash=session_id_hash,
            source_locator_hash=source_locator_hash,
            redaction_version=redaction_version,
            committed_cursor=(
                cursor_from_mapping(lease["committed_cursor"]) if cursor_policy == "advance" else None
            ),
            budget_bytes=int(budget_bytes),
            context_known_entities=(),
        )
        slice_windows = tuple(_field(slice_result, "windows", ()) or ())
        counts["windows_sliced"] = len(slice_windows)
        gaps = tuple(str(_field(gap, "reason", "")) for gap in (_field(slice_result, "gaps", ()) or ()))
        if gaps:
            report["status"] = "gap"
            report["gaps"] = sorted(set(gap for gap in gaps if gap))
            return report

        if (
            window_id_filter
            and not filtered_window_handled
            and all(str(_field(w, "window_id", "")) != window_id_filter for w in slice_windows)
        ):
            # A later snapshot can group the target unit with following
            # units, displacing its window_id. Re-slice without unit
            # grouping to restore the original window range; if the target
            # is still absent the fail-closed check below still applies.
            restored_result = slicer.slice_source_stream(
                records=records,
                attestation=_canonical_attestation(attestation),
                project=project,
                provider=provider,
                session_id_hash=session_id_hash,
                source_locator_hash=source_locator_hash,
                redaction_version=redaction_version,
                committed_cursor=(
                    cursor_from_mapping(lease["committed_cursor"]) if cursor_policy == "advance" else None
                ),
                budget_bytes=int(budget_bytes),
                context_known_entities=(),
                group_adjacent_units=False,
            )
            restored_windows = tuple(_field(restored_result, "windows", ()) or ())
            restored_gaps = tuple(
                str(_field(gap, "reason", "")) for gap in (_field(restored_result, "gaps", ()) or ())
            )
            if not restored_gaps and any(
                str(_field(w, "window_id", "")) == window_id_filter for w in restored_windows
            ):
                slice_windows = restored_windows
                counts["windows_sliced"] = len(slice_windows)

        for slice_window in slice_windows:
            window = canonical_window(
                slice_window,
                project=project,
                session_id_hash=session_id_hash,
                source_locator_hash=source_locator_hash,
            )
            if window_id_filter and window.window_id != window_id_filter:
                continue
            if window_id_filter:
                filtered_window_handled = True
            operation_id = stable_operation_id(
                window.window_id,
                extractor_version,
                prompt_version,
                operation_kind,
                correction_id,
            )
            if (window.window_id, operation_id) in rejected_replacements:
                if operation_kind == "correction":
                    raise PiPipelineError("pi correction replacement rejected")
                continue
            entry = committed.get(window.window_id)
            if entry is not None and str(_field(entry, "operation_id", "")) == operation_id:
                counts["windows_reused"] += 1
                continue
            # A committed receipt for this exact operation is terminal work the
            # pipeline must never redo: the replay above already promoted every
            # unpromoted receipt, so anything still committed here is promoted
            # and the graph operation must read PROMOTED. This is what lets a
            # hold-cursor correction finish after a crash between the promote
            # graph commit and the PG finish, without re-extracting,
            # re-committing or re-staging.
            receipt_entry = pg.load_fenced_committed_pi_receipt(lease, window.window_id, operation_id)
            if receipt_entry is not None:
                pg_committed = True
                receipt_epoch = int(_field(receipt_entry, "lease_epoch"))
                receipt_lease = {**lease, "lease_epoch": receipt_epoch}
                receipt_window = _field(receipt_entry, "window")
                receipt_result = _field(receipt_entry, "result")
                graph_status = store.fenced_operation_status(
                    project, window.window_id, operation_id, receipt_epoch,
                    version_key=version_key, generation=generation,
                    expected_payload_hash=store.receipt_payload_hash(receipt_lease, receipt_window, receipt_result),
                )
                if not _field(receipt_entry, "promoted", False) or graph_status != "PROMOTED":
                    raise PiPipelineError("pi committed receipt and graph state are inconsistent")
                counts["windows_resumed"] += 1
                if verify_supports:
                    verify_output_supports(window, receipt_result)
                continue
            new_cursor = (
                window.end_cursor if cursor_policy == "advance" else cursor_from_mapping(lease["committed_cursor"])
            )
            result: Any = None
            saved = pg.load_fenced_pi_extraction(lease, window, operation_id, new_cursor)
            extracted_now = saved is None
            if not extracted_now:
                result, observed_revision = saved
                window = replace(window, observed_source_revision=observed_revision)
                if _needs_fact_retry(window, result):
                    # A stale durable empty extraction (saved before the
                    # candidate-token check existed) would otherwise fail
                    # permanently: save_fenced_pi_extraction is
                    # ON CONFLICT DO NOTHING, so the row must be invalidated
                    # under the fence before re-extraction can persist.
                    # Invalidation is refused once an operation/graph
                    # receipt exists; then the fail-closed check below
                    # still raises instead of reporting success.
                    invalidate = getattr(pg, "invalidate_fenced_pi_extraction", None)
                    if invalidate is not None and invalidate(
                        lease, window.window_id, operation_id
                    ):
                        extracted_now = True
                        result = None
            if extracted_now:
                if cursor_policy == "advance":
                    pg.renew_fenced_pi_lease(lease, ttl_seconds)
                stage = "extract"
                extract_kwargs: dict[str, Any] = {
                    "client": client,
                    "extractor_version": extractor_version,
                    "prompt_version": prompt_version,
                    "operation_kind": operation_kind,
                    "correction_id": correction_id,
                    "before_retry": lambda: pg.renew_fenced_pi_lease(lease, ttl_seconds),
                }
                env_split_depth = _non_negative_int_env(os.environ, "PI_RPC_MAX_SPLIT_DEPTH")
                if env_split_depth is not None:
                    extract_kwargs["max_split_depth"] = min(env_split_depth, MAX_SPLIT_DEPTH_CAP)
                result = extract_window(window, **extract_kwargs)
                counts["model_calls"] += 1
                pg.renew_fenced_pi_lease(lease, ttl_seconds)
            if _needs_fact_retry(window, result):
                raise PiPipelineError(
                    "pi extraction returned no facts for a window with candidate tokens"
                )
            stage = "validate"
            store.validate_output(lease, window, result)
            if extracted_now:
                stage = "pg_save"
                pg.save_fenced_pi_extraction(lease, window, result, new_cursor)
            else:
                counts["windows_reused"] += 1
            stage = "pg_commit"
            pg.commit_fenced_pi_window(
                lease, window.window_id, operation_id, new_cursor,
                tuple(superseded_window_ids),
            )
            pg_committed = True
            lease["committed_cursor"] = new_cursor
            lease["prefix_digest"] = new_cursor.prefix_digest
            stage = "graph_stage"
            staged = graph_action(
                "stage", window.window_id, operation_id,
                lambda ticket: store.stage_operation(lease, window, result, pg=pg, ticket=ticket),
                rejectable=True,
            )
            if not staged:
                counts["windows_blocked"] += 1
                if operation_kind == "correction":
                    raise PiPipelineError("pi correction replacement rejected")
                record_skipped_operation(window.window_id, operation_id, "graph_stage")
                if cursor_policy == "advance":
                    counts["cursor_advances"] += 1
                continue
            if cursor_policy == "advance":
                counts["cursor_advances"] += 1
            stage = "graph_promote"
            graph_action("promote", window.window_id, operation_id, lambda ticket: store.promote_operation(
                project, window.window_id, operation_id, lease["lease_epoch"],
                tuple(superseded_window_ids),
                version_key=version_key, generation=generation, pg=pg, ticket=ticket,
            ), tuple(superseded_window_ids))
            counts["windows_promoted"] += 1
            counts["windows_extracted"] += 1
            if verify_supports:
                verify_output_supports(window, result)
        if window_id_filter and not filtered_window_handled:
            raise PiPipelineError("pi filtered window is absent from the re-sliced source")
        report["status"] = "ok"
    except Exception as exc:
        report["status"] = "failed"
        report["reason_code"] = _safe_reason(exc)
        report["error_diagnostics"] = build_safe_gap_diagnostic(
            exc, reason_code=report["reason_code"], stage=stage
        )
    finally:
        report["pg_committed"] = pg_committed
        promoted_total = counts["windows_promoted"] + counts["windows_resumed"]
        if report["status"] == "ok":
            if counts["windows_blocked"] == 0 and not skipped_operations:
                report["promotion_stage"] = "graph_promoted"
            elif promoted_total == 0:
                report["promotion_stage"] = "pg_only"
            else:
                report["promotion_stage"] = "partial_graph"
        elif pg_committed and promoted_total == 0:
            report["promotion_stage"] = "pg_only"
        else:
            report["promotion_stage"] = "none"
    return report


def hash_payload_text(value: str) -> str:
    """Short public-safe reference to a value that must never be printed."""
    import hashlib

    return "ref:" + hashlib.sha256(str(value).encode("utf-8")).hexdigest()[:24]


def _pick_env(environ: Mapping[str, str], names: Sequence[str]) -> str:
    for name in names:
        value = str(environ.get(name, "") or "").strip()
        if value:
            return value
    return ""


def _positive_float_env(environ: Mapping[str, str], name: str) -> float | None:
    raw = str(environ.get(name, "") or "").strip()
    if not raw:
        return None
    try:
        value = float(raw)
    except ValueError:
        return None
    return value if math.isfinite(value) and value > 0 else None


def _positive_int_env(environ: Mapping[str, str], name: str) -> int | None:
    raw = str(environ.get(name, "") or "").strip()
    if not raw:
        return None
    try:
        value = int(raw)
    except ValueError:
        return None
    return value if value > 0 else None


def _non_negative_int_env(environ: Mapping[str, str], name: str) -> int | None:
    raw = str(environ.get(name, "") or "").strip()
    if not raw:
        return None
    try:
        value = int(raw)
    except ValueError:
        return None
    return value if value >= 0 else None


def build_pi_runtime(
    *,
    environ: Mapping[str, str] | None = None,
    pg: Any = None,
    store: Any = None,
    client: Any = None,
    pg_dsn: str = "",
    neo4j_uri: str = "",
    neo4j_user: str = "",
    neo4j_password_env: str = "LLM_BRAIN_NEO4J_PASSWORD",
    provider: str = "",
    model: str = "",
    read_allowlist: Iterable[str] | None = None,
) -> tuple[Any, Any, Any]:
    """Construct real runtime collaborators; configuration is never reported."""
    env = os.environ if environ is None else environ
    # Keep the preflight for injected/Neo4j stores; the PG store selected by
    # LLM_BRAIN_GRAPH_STORE=pg never opens a Neo4j session.
    if store is not None or pi_graph_store_from_env(env) != "pg":
        require_pi_store_writes_enabled(store, env)
    if pg is None:
        dsn = str(pg_dsn or "").strip() or _pick_env(env, _DSN_ENV_NAMES)
        if not dsn:
            raise PiPipelineError("pi pg dsn is not configured")
        pg = PiPgAuthorityAdapter(PgVectorStore(dsn=dsn))
    if store is None:
        if pi_graph_store_from_env(env) == "pg":
            store = build_pi_write_store_from_env(
                env, dsn=pg_dsn, read_allowlist=read_allowlist
            )
        else:
            uri = str(neo4j_uri or "").strip() or _pick_env(env, _NEO4J_URI_ENV_NAMES)
            if not uri:
                raise PiPipelineError("pi neo4j uri is not configured")
            store = PiNeo4jStore(
                uri=uri,
                user=str(neo4j_user or env.get("LLM_BRAIN_NEO4J_USER", "neo4j") or "neo4j"),
                password=str(env.get(str(neo4j_password_env or ""), "") or ""),
                read_allowlist=read_allowlist,
            )
    if client is None:
        client_kwargs: dict[str, Any] = {
            "provider": str(provider or env.get("PI_PROVIDER", "") or ""),
            "model": str(model or env.get("PI_MODEL", "") or ""),
            "passthrough_env_names": _AUTH_ENV_NAMES + _TLS_ENV_NAMES,
        }
        timeout_seconds = _positive_float_env(env, "PI_RPC_TIMEOUT_SECONDS")
        if timeout_seconds is not None:
            client_kwargs["timeout_seconds"] = timeout_seconds
        idle_timeout_seconds = _positive_float_env(env, "PI_RPC_STREAM_IDLE_TIMEOUT_SECONDS")
        if idle_timeout_seconds is not None:
            client_kwargs["stream_idle_timeout_seconds"] = idle_timeout_seconds
        max_output_bytes = _positive_int_env(env, "PI_RPC_MAX_OUTPUT_BYTES")
        if max_output_bytes is not None:
            client_kwargs["max_output_bytes"] = max_output_bytes
        max_stream_bytes = _positive_int_env(env, "PI_RPC_MAX_STREAM_BYTES")
        if max_stream_bytes is not None:
            client_kwargs["max_stream_bytes"] = max_stream_bytes
        client = PiRpcClient(**client_kwargs)
    return pg, store, client


def run_graph_fact_correction(
    *,
    project: str,
    fact_id: str,
    support_ids: Sequence[str],
    source_snapshot: Mapping[str, Any] | None = None,
    window_id: str = "",
    reason_code: str = "pi_fact_correction",
    pg: Any = None,
    store: Any = None,
    client: Any = None,
    pg_dsn: str = "",
    neo4j_uri: str = "",
    neo4j_user: str = "",
    neo4j_password_env: str = "LLM_BRAIN_NEO4J_PASSWORD",
    provider: str = "",
    model: str = "",
    owner: str = DEFAULT_OWNER,
    extractor_version: str = DEFAULT_EXTRACTOR_VERSION,
    prompt_version: str = DEFAULT_PROMPT_VERSION,
    budget_bytes: int = DEFAULT_BUDGET_BYTES,
    ttl_seconds: int = DEFAULT_TTL_SECONDS,
    dry_run: bool = False,
) -> dict[str, Any]:
    """Dispute first; re-extract only from an available, verified source."""
    ids = tuple(dict.fromkeys(str(item) for item in (support_ids or ()) if str(item)))
    report: dict[str, Any] = {
        "schema_version": PI_CORRECTION_SCHEMA_VERSION,
        "status": "failed",
        "fact_ref": hash_payload_text(str(fact_id or "")),
        "support_count": len(ids),
        "source_present": source_snapshot is not None,
        "mutation_performed": False,
        "raw_paths_printed": False,
    }
    if not str(project or "").strip() or not str(fact_id or "").strip() or not ids:
        report["reason_code"] = "pi_correction_arguments_invalid"
        return report
    if dry_run:
        report["status"] = "dry_run"
        report["plan"] = {
            "dispute_first": True,
            "reextract_from_source": True,
            "verify_sha256_supports": True,
        }
        return report
    try:
        pg, store, client = build_pi_runtime(
            pg=pg,
            store=store,
            client=client,
            pg_dsn=pg_dsn,
            neo4j_uri=neo4j_uri,
            neo4j_user=neo4j_user,
            neo4j_password_env=neo4j_password_env,
            provider=provider,
            model=model,
            read_allowlist=(project,),
        )
        version_key = stable_pi_version_key(extractor_version, prompt_version)
        registry = pg.read_pi_version_snapshot(project)
        generation = _field(registry, "generation")
        if _field(registry, "write_version_key") != version_key:
            raise PiPipelineError("pi write version unavailable")
        ensure_dispute = getattr(pg, "ensure_fenced_pi_dispute", None)
        if callable(ensure_dispute):
            dispute_info = ensure_dispute(
                project, str(fact_id), ids, str(reason_code or ""),
                version_key=version_key, generation=generation,
            )
            dispute_id = str(_field(dispute_info, "correction_id", "")).strip()
            dispute_state = str(_field(dispute_info, "state", ""))
        else:
            dispute_id = str(pg.dispute_fenced_supports(
                project, str(fact_id), ids, str(reason_code or ""),
                version_key=version_key, generation=generation,
            ) or "").strip()
            dispute_state = "pending"
        if not dispute_id:
            raise PiPipelineError("pi dispute was not recorded")
        # The dispute rows are durable at this point: the bad evidence is already
        # excluded from recall. Later graph or finish failures must keep these
        # flags accurate even though the overall status stays failed.
        report["dispute_recorded"] = True
        report["mutation_performed"] = True
        if dispute_state != "completed":
            requested_action_id = "sha256:" + __import__("hashlib").sha256(uuid4().bytes).hexdigest()
            action_id = str(pg.begin_fenced_pi_dispute_action(
                project, dispute_id, version_key=version_key, generation=generation, action_id=requested_action_id,
            ) or "").strip()
            if not action_id:
                raise PiPipelineError("pi dispute action was not admitted")
            store.deactivate_supports(
                project, ids, dispute_id, version_key=version_key, generation=generation, pg=pg,
            )
            pg.finish_fenced_pi_dispute_action(
                project, dispute_id, version_key=version_key, generation=generation, action_id=action_id,
            )
        if source_snapshot is None:
            report["status"] = "excluded_source_missing"
            return report
        if not str(window_id or "").strip():
            report["status"] = "excluded_source_missing"
            report["reason_code"] = "pi_correction_window_unresolved"
            return report
        retry = run_pi_window_pipeline(
            pg=pg,
            store=store,
            client=client,
            snapshot=source_snapshot,
            project=project,
            owner=owner,
            extractor_version=extractor_version,
            prompt_version=prompt_version,
            operation_kind="correction",
            correction_id=dispute_id,
            budget_bytes=budget_bytes,
            ttl_seconds=ttl_seconds,
            cursor_policy="hold",
            superseded_window_ids=(str(window_id),),
            window_id_filter=str(window_id),
            verify_supports=True,
        )
        report["pipeline"] = retry
        report["status"] = "ok" if retry.get("status") in _OK_STATUSES else "failed"
        if report["status"] == "failed":
            report["reason_code"] = str(retry.get("reason_code") or "pi_correction_failed")
    except Exception as exc:
        report["status"] = "failed"
        report["reason_code"] = _safe_reason(exc)
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="neuron-knowledge graph-fact-correct")
    parser.add_argument("--ledger", default="")
    parser.add_argument("--project", required=True)
    parser.add_argument("--fact-id", required=True)
    parser.add_argument("--support-id", action="append", default=[])
    parser.add_argument("--source-jsonl", default="")
    parser.add_argument("--window-id", default="")
    parser.add_argument("--reason-code", default="pi_fact_correction")
    parser.add_argument("--owner", default=DEFAULT_OWNER)
    parser.add_argument("--pg-dsn", default="")
    parser.add_argument("--neo4j-uri", default="")
    parser.add_argument("--neo4j-user", default="")
    parser.add_argument("--neo4j-password-env", default="LLM_BRAIN_NEO4J_PASSWORD")
    parser.add_argument("--provider", default="")
    parser.add_argument("--model", default="")
    parser.add_argument("--pi-extractor-version", default=DEFAULT_EXTRACTOR_VERSION)
    parser.add_argument("--pi-prompt-version", default=DEFAULT_PROMPT_VERSION)
    parser.add_argument("--pi-budget-bytes", type=int, default=DEFAULT_BUDGET_BYTES)
    parser.add_argument("--pi-ttl-seconds", type=int, default=DEFAULT_TTL_SECONDS)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)

    snapshot: Mapping[str, Any] | None = None
    if args.source_jsonl:
        snapshots = iter_source_snapshots(Path(args.source_jsonl))
        if len(snapshots) != 1:
            report = {
                "schema_version": PI_CORRECTION_SCHEMA_VERSION,
                "status": "failed",
                "reason_code": "pi_correction_source_cardinality",
                "raw_paths_printed": False,
            }
            print(json.dumps(report, sort_keys=True))
            return 1
        snapshot = snapshots[0]
    report = run_graph_fact_correction(
        project=str(args.project),
        fact_id=str(args.fact_id),
        support_ids=tuple(args.support_id),
        source_snapshot=snapshot,
        window_id=str(args.window_id),
        reason_code=str(args.reason_code),
        pg_dsn=str(args.pg_dsn),
        neo4j_uri=str(args.neo4j_uri),
        neo4j_user=str(args.neo4j_user),
        neo4j_password_env=str(args.neo4j_password_env),
        provider=str(args.provider),
        model=str(args.model),
        owner=str(args.owner),
        extractor_version=str(args.pi_extractor_version),
        prompt_version=str(args.pi_prompt_version),
        budget_bytes=int(args.pi_budget_bytes),
        ttl_seconds=int(args.pi_ttl_seconds),
        dry_run=bool(args.dry_run),
    )
    print(json.dumps(report, sort_keys=True))
    return 0 if report.get("status") in {*_OK_STATUSES, "dry_run"} else 1


__all__ = [
    "DEFAULT_BUDGET_BYTES",
    "DEFAULT_EXTRACTOR_VERSION",
    "DEFAULT_OWNER",
    "DEFAULT_PROMPT_VERSION",
    "DEFAULT_TTL_SECONDS",
    "PI_CORRECTION_SCHEMA_VERSION",
    "PI_PIPELINE_SCHEMA_VERSION",
    "PiPgAuthorityAdapter",
    "PiPipelineError",
    "build_pi_runtime",
    "canonical_window",
    "cursor_from_mapping",
    "iter_delivery_source_snapshots",
    "iter_source_snapshots",
    "load_source_snapshot",
    "main",
    "run_graph_fact_correction",
    "run_pi_window_pipeline",
]
