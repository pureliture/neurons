#!/usr/bin/env python3
"""Read-only, PG-only query-quality probe (baseline / trend, not a verdict).

Fixed sample: up to MAX_PROJECTS projects from the private resolved
inventory that are registered `stable` and have memory cards. The
session sample (up to SAMPLE_N most recent sessions per project) and
the actual project sample are fingerprinted separately. The measured
read path -- ``list_context_cards`` -- runs exactly once per project
(CALL_UNIT) with FIXED_QUERY / LIMIT, regardless of how many sessions
the project sample holds, so a session-only replacement within the
same projects does not invalidate the PG card comparison; a project
replacement does. Card comparison is allowed only when
MEASUREMENT_VERSION, API, FIXED_QUERY, LIMIT, CALL_UNIT and the
project fingerprint all match the baseline.

PG-only by default: no graph database import, credential, or connection
is needed. The graph section of the result reports ``disabled`` (never
attempted) distinctly from ``connection_failed``, and unmeasured graph
metrics are ``N/A``.

Every PostgreSQL transaction -- sample selection, row counts, and the
card query -- runs under ``BEGIN READ ONLY`` with a 5s
``statement_timeout``. No writes, no DDL, no migrations.

Configuration comes from the environment (see docs/query-quality-probe.md):
QUALITY_LIB, QUALITY_DEPS, QUALITY_PAYLOAD, QUALITY_INVENTORY,
QUALITY_RESULT (plus optional QUALITY_BASELINE).
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
import time
from collections import Counter
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

MEASUREMENT_VERSION = "2.1.0"
KIND = "query-quality-probe"
CALL_UNIT = "per_project"

MAX_PROJECTS = 5
SAMPLE_N = 20
FIXED_QUERY = "session project pipeline quality"
LIMIT = 5
STATEMENT_TIMEOUT = "5s"
BEGIN_READONLY_SQL = "BEGIN READ ONLY"
SET_TIMEOUT_SQL = f"SET LOCAL statement_timeout = '{STATEMENT_TIMEOUT}'"

API_CARDS = "list_context_cards"
GRAPH_APIS = ("search_context", "get_episodes_by_ids")
NA = "N/A"

DEFAULT_CHUNK_SOURCE_TABLE = "session_memory_chunks"
ALLOWED_CHUNK_SOURCE_TABLES = frozenset({"session_chunks", "session_memory_chunks"})
_COMPARED_METRICS = ("success_rate", "returned_total", "duplicate_entries", "p50_ms", "p95_ms")
_SUCCESS_STATUSES = frozenset({"ok", "available"})


class MeasurementError(RuntimeError):
    """A required input or row shape is missing; the measurement is invalid."""


class MissingRequiredKeyError(MeasurementError):
    """A dict row lacks a required key (measurement error, not a zero)."""


class CallerTransactionActiveError(RuntimeError):
    """Injected connection already carries a caller-owned transaction."""


def pct(values: Sequence[float], p: float) -> float | None:
    if not values:
        return None
    s = sorted(values)
    k = max(0, min(len(s) - 1, int(round((len(s) - 1) * p))))
    return round(s[k], 2)


def classify_graph(*, attempted: bool, error: str | None = None) -> str:
    """Graph status: `disabled` (never attempted) vs `connection_failed`."""
    if error:
        return "connection_failed"
    if attempted:
        return "connected"
    return "disabled"


def _connection_in_transaction(db: Any) -> bool:
    info = getattr(db, "info", None)
    status = getattr(info, "transaction_status", None) if info is not None else None
    if status is None:
        get_status = getattr(db, "get_transaction_status", None)
        status = get_status() if callable(get_status) else None
    if status is None:
        return False
    name = str(getattr(status, "name", status)).upper()
    return name in {"ACTIVE", "INTRANS", "INERROR"}


@contextmanager
def readonly_transaction(store: Any) -> Iterator[Any]:
    """Yield a connection inside BEGIN READ ONLY + statement_timeout=5s.

    Refuses to run inside a caller-owned transaction (raised before any
    statement executes); otherwise begins its own transaction and always
    rolls it back, so a failed query cannot leak aborted state onward.
    """
    with store._scope() as db:
        if _connection_in_transaction(db):
            raise CallerTransactionActiveError(
                "injected connection already has an active transaction; "
                "refusing to run probe queries inside a caller-owned transaction"
            )
        # psycopg opens a transaction implicitly before the first command,
        # which would turn an explicit BEGIN READ ONLY into a no-op warning
        # on a read-write transaction. Setting the connection-level
        # read_only characteristic first makes the implicit BEGIN genuinely
        # READ ONLY. The previous value is restored afterwards (injected
        # connections keep their caller's session characteristics).
        has_read_only = hasattr(db, "read_only")
        previous_read_only = getattr(db, "read_only", None) if has_read_only else None
        try:
            if has_read_only and previous_read_only is not True:
                # A failure here aborts before any query executes: never
                # silently continue on a possibly read-write connection.
                db.read_only = True
            with db.cursor() as cur:
                cur.execute(BEGIN_READONLY_SQL)
                cur.execute(SET_TIMEOUT_SQL)
            yield db
        finally:
            try:
                db.rollback()
            except Exception:
                pass
            if has_read_only and previous_read_only is not True:
                try:
                    db.read_only = bool(previous_read_only)
                except Exception:
                    pass


def sample_fingerprint(sample: Mapping[str, Sequence[str]]) -> str:
    """Digest of the (project, sessions) sample set. Only the digest is kept;
    raw session hashes never enter the result. This is the *session*
    fingerprint: informational only, it does not gate PG card comparison."""
    canonical = {
        "sample": [
            [str(project), sorted(str(session) for session in sessions)]
            for project, sessions in sorted(sample.items())
        ]
    }
    encoded = json.dumps(canonical, ensure_ascii=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def project_fingerprint(projects: Sequence[str]) -> str:
    """Digest of the actual selected project set (the PG card sample).

    ``list_context_cards`` is called once per project and never uses the
    session hashes, so this -- not the session fingerprint -- is the
    fingerprint that gates card-metric comparability. Only the digest
    is kept; raw project names do not enter the result via this field.
    """
    canonical = {"projects": sorted(str(project) for project in projects)}
    encoded = json.dumps(canonical, ensure_ascii=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _required(row: Any, key: str) -> str:
    """Read a required key from a dict row; missing/empty is a measurement error."""
    if not isinstance(row, Mapping) or key not in row:
        raise MissingRequiredKeyError(f"row missing required key: {key}")
    value = row[key]
    if value is None or str(value) == "":
        raise MissingRequiredKeyError(f"row has empty required key: {key}")
    return str(value)


def _first_value(row: Any) -> Any:
    if isinstance(row, Mapping):
        values = list(row.values())
        return values[0] if values else None
    return row[0]


def _fetch_project_set(cur: Any, sql: str) -> set[str]:
    cur.execute(sql)
    return {_required(row, "project") for row in cur.fetchall()}


def _fetch_count(cur: Any, sql: str) -> int | None:
    # SAVEPOINT (no write; READ ONLY + timeout stay in effect) isolates a
    # failed count (e.g. a missing chunk table) from the remaining counts.
    try:
        cur.execute("SAVEPOINT probe_count")
        try:
            cur.execute(sql)
            row = cur.fetchone()
        except Exception:
            cur.execute("ROLLBACK TO SAVEPOINT probe_count")
            cur.execute("RELEASE SAVEPOINT probe_count")
            return None
        cur.execute("RELEASE SAVEPOINT probe_count")
    except Exception:
        return None
    if row is None:
        return None
    try:
        value = _first_value(row)
        return int(value) if value is not None else None
    except Exception:
        return None


def _validate_chunk_source_table(table: str) -> str:
    if table not in ALLOWED_CHUNK_SOURCE_TABLES:
        raise MeasurementError(f"unsupported chunk source table: {table!r}")
    return table


def _select_projects(
    store: Any,
    inventory: Mapping[str, Sequence[str]],
    chunk_source_table: str,
) -> tuple[list[str], dict[str, int | None]]:
    """Sample selection + corpus counts in one READ ONLY transaction.

    Project names are read from the dict-row ``project`` key; a row
    without it is a measurement error, not an empty sample.
    """
    with readonly_transaction(store) as db:
        with db.cursor() as cur:
            registered = _fetch_project_set(
                cur,
                "SELECT project FROM pi_project_version_registry "
                "WHERE transition_state='stable'",
            )
            with_cards = _fetch_project_set(
                cur, "SELECT DISTINCT project FROM memory_cards"
            )
            pg_rows = {
                "memory_cards": _fetch_count(cur, "SELECT COUNT(*) FROM memory_cards"),
                chunk_source_table: _fetch_count(
                    cur, f"SELECT COUNT(*) FROM {chunk_source_table}"
                ),
                "registry": _fetch_count(
                    cur, "SELECT COUNT(*) FROM pi_project_version_registry"
                ),
            }
            selected = [
                project
                for project in inventory
                if project in registered and project in with_cards
            ][:MAX_PROJECTS]
    return selected, pg_rows


def validate_cards(cards: Sequence[Any]) -> tuple[int, int]:
    """Validate card rows; return (returned, duplicate_entries).

    Each row must be a dict carrying ``project`` and ``memory_id`` keys
    (missing/empty = measurement error). Duplicates are counted by
    ``memory_id`` only -- never by any other id field.
    """
    ids: list[str] = []
    for card in cards:
        _required(card, "project")
        ids.append(_required(card, "memory_id"))
    return len(ids), len(ids) - len(set(ids))


def _baseline_project_fingerprint(baseline: Mapping[str, Any] | None) -> str | None:
    """Project fingerprint of a previous result, or None if it has none.

    Pre-2.1.0 results stored the *session* fingerprint under
    ``sample_fingerprints[API_CARDS]``; those are rejected by the
    measurement-version contract check before any fingerprint
    comparison, so they can never be misread as a project fingerprint.
    """
    if baseline is None:
        return None
    if baseline.get("project_fingerprint"):
        return str(baseline["project_fingerprint"])
    sample = baseline.get("sample")
    if isinstance(sample, Mapping) and sample.get("project_fingerprint"):
        return str(sample["project_fingerprint"])
    fingerprints = baseline.get("sample_fingerprints")
    if isinstance(fingerprints, Mapping):
        for key in (API_CARDS, "project"):
            if fingerprints.get(key):
                return str(fingerprints[key])
    by_api = baseline.get("by_api")
    if isinstance(by_api, Mapping):
        entry = by_api.get(API_CARDS)
        if isinstance(entry, Mapping) and entry.get("project_fingerprint"):
            return str(entry["project_fingerprint"])
    return None


def _baseline_call_unit(baseline: Mapping[str, Any], api: str) -> str | None:
    if baseline.get("call_unit"):
        return str(baseline["call_unit"])
    by_api = baseline.get("by_api")
    if isinstance(by_api, Mapping):
        entry = by_api.get(api)
        if isinstance(entry, Mapping) and entry.get("call_unit"):
            return str(entry["call_unit"])
    return None


def _contract_mismatches(
    baseline: Mapping[str, Any],
    *,
    measurement_version: str,
    fixed_query: str,
    limit: int,
    call_unit: str,
    api: str,
) -> list[str]:
    """Measurement-contract fields that differ from (or are absent in) baseline."""
    mismatches: list[str] = []
    if str(baseline.get("measurement_version") or "") != measurement_version:
        mismatches.append("measurement_version")
    baseline_query = baseline.get("fixed_query") or baseline.get("query")
    if str(baseline_query or "") != fixed_query:
        mismatches.append("fixed_query")
    if baseline.get("limit") != limit:
        mismatches.append("limit")
    if _baseline_call_unit(baseline, api) != call_unit:
        mismatches.append("call_unit")
    api_aliases = [
        baseline[key] for key in ("api", "measured_api") if baseline.get(key)
    ]
    if api_aliases:
        if any(str(alias) != api for alias in api_aliases):
            mismatches.append("api")
    else:
        by_api = baseline.get("by_api")
        fingerprints = baseline.get("sample_fingerprints")
        if isinstance(by_api, Mapping) and by_api and api not in by_api:
            mismatches.append("api")
        elif isinstance(fingerprints, Mapping) and fingerprints and api not in fingerprints:
            mismatches.append("api")
        elif not isinstance(by_api, Mapping) or not by_api:
            mismatches.append("api")
    return mismatches


def _baseline_chunk_source_table(baseline: Mapping[str, Any] | None) -> str | None:
    if baseline is None:
        return None
    if baseline.get("chunk_source_table"):
        return str(baseline["chunk_source_table"])
    pg_rows = baseline.get("pg_rows")
    if isinstance(pg_rows, Mapping):
        for table in sorted(ALLOWED_CHUNK_SOURCE_TABLES):
            if table in pg_rows:
                return table
    return None


def compare_to_baseline(
    current_project_fingerprint: str | None,
    baseline: Mapping[str, Any] | None,
    chunk_source_table: str,
    *,
    measurement_version: str = MEASUREMENT_VERSION,
    fixed_query: str = FIXED_QUERY,
    limit: int = LIMIT,
    call_unit: str = CALL_UNIT,
    api: str = API_CARDS,
    current_pg_rows: Mapping[str, Any] | None = None,
    measurement_error: bool = False,
    empty_sample: bool = False,
) -> dict[str, Any]:
    """Comparability vs a preserved baseline result.

    Card metrics are comparable only when measurement version, API,
    fixed query, limit, call unit and the actual project fingerprint
    all match the baseline. A baseline without a project fingerprint
    (e.g. the legacy 119/54 result), any contract mismatch, a changed
    project sample, an empty sample, or an invalid current measurement
    marks the card metrics ``not_comparable``. A chunk-source-table
    change or a failed current count (``null``, never coerced to 0)
    marks only that count metric incomparable; card metrics stay
    comparable. No baseline -> new baseline, not a regression verdict.
    """
    if baseline is not None and not isinstance(baseline, Mapping):
        # A non-object baseline (e.g. a JSON list) carries no fingerprint or
        # chunk source; treat it as an empty record instead of crashing.
        baseline = {}
    baseline_chunk = _baseline_chunk_source_table(baseline)
    chunk_changed = bool(baseline_chunk and baseline_chunk != chunk_source_table)
    chunk_metric = f"pg_rows.{chunk_source_table}"
    card_metrics = [f"{api}.{m}" for m in _COMPARED_METRICS]
    count_failure_metrics = [
        f"pg_rows.{table}"
        for table, value in sorted((current_pg_rows or {}).items())
        if value is None
    ]
    # Symmetric: a count that failed in the *baseline* has no baseline
    # value to compare against, even when the current count succeeded.
    # The changed chunk table is already represented by chunk_metric.
    baseline_pg_rows = baseline.get("pg_rows") if isinstance(baseline, Mapping) else None
    baseline_count_failure_metrics = [
        f"pg_rows.{table}"
        for table, value in sorted(baseline_pg_rows.items())
        if value is None and not (chunk_changed and table == baseline_chunk)
    ] if isinstance(baseline_pg_rows, Mapping) else []

    def _dedup(metrics: Sequence[str]) -> list[str]:
        seen: list[str] = []
        for metric in metrics:
            if metric not in seen:
                seen.append(metric)
        return seen

    def _incomparable(reason: str, metrics: Sequence[str]) -> dict[str, Any]:
        return {
            **base,
            "status": "not_comparable",
            "comparable": False,
            "reason": reason,
            "incomparable_metrics": _dedup(metrics),
        }

    base: dict[str, Any] = {
        "baseline_provided": baseline is not None,
        "preserved_baseline_pg_rows": baseline.get("pg_rows") if baseline else None,
        "chunk_source_table_baseline": baseline_chunk,
        "chunk_source_changed": chunk_changed,
        "current_project_fingerprint": current_project_fingerprint,
        "baseline_project_fingerprint": (
            _baseline_project_fingerprint(baseline) if baseline else None
        ),
        "contract_mismatches": [],
        "count_failure_metrics": count_failure_metrics,
        "baseline_count_failure_metrics": baseline_count_failure_metrics,
        "incomparable_metrics": [],
    }
    tail_metrics = (
        ([chunk_metric] if chunk_changed else [])
        + count_failure_metrics
        + baseline_count_failure_metrics
    )
    if empty_sample:
        return _incomparable("empty_sample", card_metrics + tail_metrics)
    if measurement_error:
        return _incomparable("measurement_error", card_metrics + tail_metrics)
    if baseline is None:
        return {
            **base,
            "status": "new_baseline",
            "comparable": None,
            "reason": None,
            "incomparable_metrics": _dedup(count_failure_metrics),
        }
    if baseline.get("measurement_valid") is False:
        # A stored result whose own measurement was invalid (missing
        # required keys, probe failure) must never become a baseline,
        # even when its project fingerprint and contract match. Gated
        # on measurement_valid only: a count-only failure
        # (baseline_eligible=false, measurement_valid=true) keeps card
        # metrics comparable. Legacy baselines lack the key entirely.
        return _incomparable(
            "baseline_measurement_invalid", card_metrics + tail_metrics
        )
    baseline_digest = _baseline_project_fingerprint(baseline)
    if not baseline_digest:
        return _incomparable(
            "baseline_missing_project_fingerprint", card_metrics + tail_metrics
        )
    mismatches = _contract_mismatches(
        baseline,
        measurement_version=measurement_version,
        fixed_query=fixed_query,
        limit=limit,
        call_unit=call_unit,
        api=api,
    )
    base["contract_mismatches"] = mismatches
    if mismatches:
        return _incomparable("measurement_contract_mismatch", card_metrics + tail_metrics)
    if str(baseline_digest) != str(current_project_fingerprint or ""):
        return _incomparable("sample_changed", card_metrics + tail_metrics)
    base["incomparable_metrics"] = _dedup(tail_metrics)
    return {**base, "status": "comparable", "comparable": True, "reason": None}


def _aggregate_cards(
    probes: list[dict[str, Any]],
    proj_digest: str,
    session_digest: str,
) -> dict[str, Any]:
    executed = [p for p in probes if p["latency_ms"] is not None]
    lat = [p["latency_ms"] for p in executed]
    p50, p95 = pct(lat, 0.5), pct(lat, 0.95)
    return {
        "api": API_CARDS,
        "call_unit": CALL_UNIT,
        "fixed_query": FIXED_QUERY,
        "limit": LIMIT,
        "calls": len(executed),
        "success_rate": (
            round(sum(p["status"] in _SUCCESS_STATUSES for p in executed) / len(executed), 3)
            if executed
            else NA
        ),
        "returned_total": sum(p["returned"] for p in probes),
        "duplicate_entries": sum(p["duplicates"] for p in probes),
        "p50_ms": p50 if p50 is not None else NA,
        "p95_ms": p95 if p95 is not None else NA,
        "error_classes": dict(Counter(p["error"] for p in probes if p["error"])),
        "status_counts": dict(Counter(p["status"] for p in probes)),
        "sample_fingerprint": proj_digest,
        "project_fingerprint": proj_digest,
        "session_sample_fingerprint": session_digest,
    }


def _normalize_sessions(sessions: Sequence[Any]) -> list[str]:
    """Session hashes newest-first, capped by the caller at SAMPLE_N.

    Plain string entries keep the inventory (producer-resolved) order.
    Mapping entries carrying a hash plus an observed timestamp
    (``observed_at_start``/``observed_at``) are sorted by that timestamp
    descending, so sample selection never depends on file position alone
    when recency information is present.
    """
    plain: list[str] = []
    timed: list[tuple[str, str]] = []
    for entry in sessions:
        if isinstance(entry, Mapping):
            session_hash = ""
            for key in ("session_id_hash", "session_hash", "hash"):
                if entry.get(key):
                    session_hash = str(entry[key])
                    break
            if not session_hash:
                raise MissingRequiredKeyError(
                    "session entry missing required key: session_id_hash"
                )
            observed = entry.get("observed_at_start") or entry.get("observed_at") or ""
            if observed:
                timed.append((str(observed), session_hash))
            else:
                plain.append(session_hash)
        else:
            plain.append(str(entry))
    if timed and not plain:
        timed.sort(key=lambda item: item[0], reverse=True)
        return [session_hash for _observed, session_hash in timed]
    return [*plain, *(h for _o, h in sorted(timed, key=lambda i: i[0], reverse=True))]


def run_probe(
    *,
    store: Any,
    inventory: Mapping[str, Sequence[str]],
    store_binder: Any,
    baseline: Mapping[str, Any] | None = None,
    chunk_source_table: str = DEFAULT_CHUNK_SOURCE_TABLE,
    clock: Any = time.monotonic,
    graph_attempted: bool = False,
    graph_error: str | None = None,
) -> dict[str, Any]:
    """Run the fixed PG-only probe against an injected PG store surface.

    ``store`` provides ``_scope()`` (selection transaction);
    ``store_binder(connection)`` returns a PG store bound to a read-only
    transaction connection for ``list_context_cards``. The card call runs
    exactly once per selected project -- session count never multiplies it.
    """
    chunk_source_table = _validate_chunk_source_table(str(chunk_source_table))
    normalized = {
        str(project): _normalize_sessions(sessions)
        for project, sessions in inventory.items()
    }
    selected, pg_rows = _select_projects(store, normalized, chunk_source_table)
    sample = {project: normalized[project][:SAMPLE_N] for project in selected}
    session_digest = sample_fingerprint(sample)
    proj_digest = project_fingerprint(selected)
    sessions_total = sum(len(sessions) for sessions in sample.values())

    probes: list[dict[str, Any]] = []
    for project in selected:
        with readonly_transaction(store) as db:
            bound_store = store_binder(db)
            t0 = clock()
            rows: list[Any] = []
            try:
                rows = list(
                    bound_store.list_context_cards(
                        project=project, query=FIXED_QUERY, limit=LIMIT
                    )
                )
                returned, duplicates = validate_cards(rows)
                status, err = "ok", ""
            except MeasurementError as exc:
                # Malformed rows are a measurement error, not an empty
                # result: keep the rows the store actually returned and
                # mark the status distinctly from a store exception.
                status, err, returned, duplicates = (
                    "measurement_error", type(exc).__name__, len(rows), 0,
                )
            except Exception as exc:
                status, err, returned, duplicates = "exception", type(exc).__name__, 0, 0
            latency = round((clock() - t0) * 1000, 2)
        probes.append({
            "api": API_CARDS,
            "status": status,
            "returned": returned,
            "duplicates": duplicates,
            "latency_ms": latency,
            "error": err,
        })

    graph_status = classify_graph(attempted=graph_attempted, error=graph_error)
    # Any non-ok probe (missing required keys, store exception) invalidates
    # the card measurement: it must not be compared or promoted to a baseline.
    measurement_error = any(p["status"] != "ok" for p in probes)
    comparison = compare_to_baseline(
        proj_digest,
        baseline,
        chunk_source_table,
        current_pg_rows=pg_rows,
        measurement_error=measurement_error,
        empty_sample=not selected,
    )
    measurement_valid = bool(selected) and not measurement_error
    baseline_eligible = measurement_valid and all(
        value is not None for value in pg_rows.values()
    )

    flags: list[str] = []
    by_api = {API_CARDS: _aggregate_cards(probes, proj_digest, session_digest)}
    if by_api[API_CARDS]["duplicate_entries"] > 0:
        flags.append("duplicate_entries_detected")
    if measurement_error:
        flags.append("measurement_error_detected")
    if any(value is None for value in pg_rows.values()):
        flags.append("pg_row_count_unavailable")

    if not selected:
        verdict = "empty_sample"
    elif comparison["comparable"] is False:
        verdict = "not_comparable"
    else:
        verdict = "baseline/trend_only_not_final"

    return {
        "kind": KIND,
        "measurement_version": MEASUREMENT_VERSION,
        "measurement_valid": measurement_valid,
        "baseline_eligible": baseline_eligible,
        "built_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "verdict": verdict,
        "flags": flags,
        "read_only": True,
        "statement_timeout": STATEMENT_TIMEOUT,
        "measured_api": API_CARDS,
        "api": API_CARDS,
        "call_unit": CALL_UNIT,
        "fixed_query": FIXED_QUERY,
        "limit": LIMIT,
        "sample_n": SAMPLE_N,
        "max_projects": MAX_PROJECTS,
        "chunk_source_table": chunk_source_table,
        "graph": {
            "status": graph_status,
            "connection_attempts": 1 if graph_attempted else 0,
            "metrics": {api: NA for api in GRAPH_APIS},
        },
        "sample": {
            "projects_sampled": len(selected),
            "sessions_total": sessions_total,
            "sessions_per_project_counts": sorted(len(s) for s in sample.values()),
            "sample_fingerprint": session_digest,
            "session_sample_fingerprint": session_digest,
            "project_fingerprint": proj_digest,
        },
        "project_fingerprint": proj_digest,
        "session_sample_fingerprint": session_digest,
        "sample_fingerprints": {
            API_CARDS: proj_digest,
            "project": proj_digest,
            "session": session_digest,
            "graph": NA,
        },
        "pg_rows": pg_rows,
        "by_api": by_api,
        "comparison": comparison,
    }


def _write_result(path: str, result: Mapping[str, Any]) -> None:
    # Create-only at 0600: O_EXCL makes "path must not already exist"
    # atomic, so an existing file (or a symlink/hard link swapped in
    # after the caller's collision check) is never overwritten and its
    # bytes are preserved. Restrict to 0600 before any result bytes are
    # written; a plain open("w") under a 022 umask would briefly expose
    # the file at 0644. Creation and failure cleanup are anchored to a
    # pinned parent directory descriptor, so a replaced ancestor path
    # cannot redirect cleanup onto an unrelated file; cleanup also
    # verifies the entry still is the file created here (same inode).
    parent = os.path.dirname(os.path.abspath(path))
    name = os.path.basename(path)
    dir_fd = os.open(parent, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    try:
        fd = os.open(name, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600, dir_fd=dir_fd)
        created = os.fstat(fd)
        try:
            with os.fdopen(fd, "w") as handle:
                os.fchmod(handle.fileno(), 0o600)
                json.dump(result, handle, ensure_ascii=True, separators=(",", ":"))
        except BaseException:
            try:
                current = os.stat(name, dir_fd=dir_fd)
                if (current.st_dev, current.st_ino) == (created.st_dev, created.st_ino):
                    os.unlink(name, dir_fd=dir_fd)
            except OSError:
                pass
            raise
    finally:
        os.close(dir_fd)


def _print_summary(result: Mapping[str, Any], *, file: Any = None) -> None:
    out = file if file is not None else sys.stdout
    entry = (result.get("by_api") or {}).get(API_CARDS)
    if entry:
        print(
            f"{API_CARDS} calls={entry['calls']} success={entry['success_rate']} "
            f"returned={entry['returned_total']} dup={entry['duplicate_entries']} "
            f"p50={entry['p50_ms']} p95={entry['p95_ms']} errors={len(entry['error_classes'])}",
            file=out,
        )
    graph = result.get("graph") or {}
    print(f"graph status={graph.get('status', NA)} metrics={NA}", file=out)
    print("verdict", result.get("verdict"), file=out)
    print("comparison", (result.get("comparison") or {}).get("status"), file=out)
    print("chunk_source_table", result.get("chunk_source_table"), file=out)
    print("projects_sampled", (result.get("sample") or {}).get("projects_sampled"), file=out)


def _paths_collide(first: str, second: str) -> bool:
    if Path(first).resolve() == Path(second).resolve():
        return True
    return (
        os.path.exists(first)
        and os.path.exists(second)
        and os.path.samefile(first, second)
    )


def _blocked_result(baseline: Mapping[str, Any] | None, error: str) -> dict[str, Any]:
    return {
        "kind": KIND,
        "measurement_version": MEASUREMENT_VERSION,
        "measurement_valid": False,
        "baseline_eligible": False,
        "built_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "verdict": "BLOCKED",
        "flags": [],
        "read_only": True,
        "statement_timeout": STATEMENT_TIMEOUT,
        "measured_api": API_CARDS,
        "api": API_CARDS,
        "call_unit": CALL_UNIT,
        "fixed_query": FIXED_QUERY,
        "limit": LIMIT,
        "sample_n": SAMPLE_N,
        "max_projects": MAX_PROJECTS,
        "chunk_source_table": DEFAULT_CHUNK_SOURCE_TABLE,
        "graph": {
            "status": classify_graph(attempted=False),
            "connection_attempts": 0,
            "metrics": {api: NA for api in GRAPH_APIS},
        },
        "blocked_paths": {"postgres": error},
        "sample": {
            "projects_sampled": 0,
            "sessions_total": 0,
            "sessions_per_project_counts": [],
            "sample_fingerprint": None,
            "session_sample_fingerprint": None,
            "project_fingerprint": None,
        },
        "project_fingerprint": None,
        "session_sample_fingerprint": None,
        "sample_fingerprints": {API_CARDS: None, "project": None, "session": None, "graph": NA},
        "pg_rows": {
            "memory_cards": None,
            DEFAULT_CHUNK_SOURCE_TABLE: None,
            "registry": None,
        },
        "by_api": {},
        "comparison": compare_to_baseline(
            None, baseline, DEFAULT_CHUNK_SOURCE_TABLE, empty_sample=True
        ),
    }


def _extend_sys_path(env: Mapping[str, str]) -> None:
    for key in ("QUALITY_LIB", "QUALITY_DEPS"):
        value = env.get(key)
        if value and value not in sys.path:
            sys.path.insert(0, value)


def _default_store_factory(dsn: str) -> Any:
    # Lazy import: this module (and its tests) needs no live dependencies,
    # and PG-only runs never touch a graph client.
    from agent_knowledge.postgres_store.pgvector_store import PgVectorStore

    return PgVectorStore(dsn=dsn)


def _default_binder(connection: Any) -> Any:
    from agent_knowledge.postgres_store.pgvector_store import PgVectorStore

    return PgVectorStore(connection=connection)


def main(
    argv: Sequence[str] | None = None,
    *,
    env: Mapping[str, str] | None = None,
    store_factory: Any = None,
    store_binder: Any = None,
) -> int:
    env = os.environ if env is None else env
    parser = argparse.ArgumentParser(
        description="Read-only PG-only query-quality probe (aggregate output only)."
    )
    parser.add_argument("--payload", default=env.get("QUALITY_PAYLOAD"),
                        help="private JSON file with dsn (env: QUALITY_PAYLOAD)")
    parser.add_argument("--inventory", default=env.get("QUALITY_INVENTORY"),
                        help="private JSON file with projects->session hashes (env: QUALITY_INVENTORY)")
    parser.add_argument("--result", default=env.get("QUALITY_RESULT"),
                        help="new result JSON path, created 0600 create-only, never overwrites (env: QUALITY_RESULT); stdout is the default")
    parser.add_argument("--baseline", default=env.get("QUALITY_BASELINE"),
                        help="previous result JSON for drift comparison (env: QUALITY_BASELINE); never overwritten")
    parser.add_argument("--chunk-source-table", default=None,
                        help="chunk source table (payload key chunk_source_table overrides the default)")
    args = parser.parse_args(argv)

    if not args.payload or not args.inventory:
        parser.error("--payload and --inventory are required "
                     "(argument or QUALITY_PAYLOAD/QUALITY_INVENTORY env)")
    if args.result:
        for label, other in (
            ("--baseline", args.baseline),
            ("--payload", args.payload),
            ("--inventory", args.inventory),
        ):
            if other and _paths_collide(args.result, other):
                parser.error(
                    f"--result must differ from {label}: the result would "
                    "overwrite that input file (same path or hard link)"
                )

    _extend_sys_path(env)
    baseline = None
    result: dict[str, Any]
    try:
        with open(args.payload) as handle:
            payload = json.load(handle)
        if not isinstance(payload, dict) or not payload.get("dsn"):
            raise MeasurementError("payload missing required key: dsn")
        with open(args.inventory) as handle:
            inventory_raw = json.load(handle)
        inventory = inventory_raw.get("projects") if isinstance(inventory_raw, dict) else None
        if not isinstance(inventory, dict):
            raise MeasurementError("inventory missing required key: projects")
        if args.baseline:
            with open(args.baseline) as handle:
                parsed_baseline = json.load(handle)
            if not isinstance(parsed_baseline, dict):
                raise MeasurementError("baseline must be a JSON object")
            baseline = parsed_baseline
        chunk_source_table = (
            args.chunk_source_table
            or payload.get("chunk_source_table")
            or DEFAULT_CHUNK_SOURCE_TABLE
        )
        factory = store_factory or _default_store_factory
        binder = store_binder or _default_binder
        store = factory(str(payload["dsn"]))
        result = run_probe(
            store=store,
            inventory=inventory,
            store_binder=binder,
            baseline=baseline,
            chunk_source_table=str(chunk_source_table),
        )
        exit_code = 0
    except Exception as exc:
        safe_baseline = baseline if isinstance(baseline, Mapping) else None
        result = _blocked_result(safe_baseline, type(exc).__name__)
        exit_code = 2

    if args.result:
        try:
            _write_result(args.result, result)
        except Exception as exc:
            # Never surface the private result path in a traceback.
            print(f"error: result_write_failed ({type(exc).__name__})", file=sys.stderr)
            return 2
        _print_summary(result)
    else:
        # No result path: stdout carries the full result JSON (usable as the
        # next run's --baseline); the human-readable summary goes to stderr.
        print(json.dumps(result, ensure_ascii=True, separators=(",", ":")))
        _print_summary(result, file=sys.stderr)
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
