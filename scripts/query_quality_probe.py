#!/usr/bin/env python3
"""Read-only, PG-only query-quality probe (baseline / trend, not a verdict).

Fixed sample: up to MAX_PROJECTS projects from the private resolved
inventory that are registered `stable` and have memory cards. The sample
fingerprints up to SAMPLE_N most recent sessions per project, but the
measured read path -- ``list_context_cards`` -- runs exactly once per
project with FIXED_QUERY / LIMIT, regardless of how many sessions the
project sample holds.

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

MEASUREMENT_VERSION = "2.0.0"
KIND = "query-quality-probe"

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
        try:
            with db.cursor() as cur:
                cur.execute(BEGIN_READONLY_SQL)
                cur.execute(SET_TIMEOUT_SQL)
            yield db
        finally:
            try:
                db.rollback()
            except Exception:
                pass


def sample_fingerprint(sample: Mapping[str, Sequence[str]]) -> str:
    """Digest of the (project, sessions) sample set. Only the digest is kept;
    raw session hashes never enter the result."""
    canonical = {
        "sample": [
            [str(project), sorted(str(session) for session in sessions)]
            for project, sessions in sorted(sample.items())
        ]
    }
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
    value = _first_value(row)
    return int(value) if value is not None else None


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


def _baseline_fingerprint(baseline: Mapping[str, Any] | None) -> str | None:
    if baseline is None:
        return None
    fingerprints = baseline.get("sample_fingerprints")
    if isinstance(fingerprints, Mapping) and fingerprints.get(API_CARDS):
        return str(fingerprints[API_CARDS])
    sample = baseline.get("sample")
    if isinstance(sample, Mapping) and sample.get("sample_fingerprint"):
        return str(sample["sample_fingerprint"])
    if baseline.get("sample_fingerprint"):
        return str(baseline["sample_fingerprint"])
    return None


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
    sample_digest: str,
    baseline: Mapping[str, Any] | None,
    chunk_source_table: str,
) -> dict[str, Any]:
    """Comparability vs a preserved baseline result.

    No baseline -> new baseline, not a regression verdict. A baseline
    without a fingerprint, or with a different one (sample replaced),
    marks every compared metric ``not_comparable``. A chunk-source-table
    change marks only that count metric incomparable; the card metrics
    stay comparable.
    """
    base: dict[str, Any] = {
        "baseline_provided": baseline is not None,
        "preserved_baseline_pg_rows": baseline.get("pg_rows") if baseline else None,
        "chunk_source_table_baseline": _baseline_chunk_source_table(baseline),
        "chunk_source_changed": False,
        "incomparable_metrics": [],
    }
    if baseline is None:
        return {**base, "status": "new_baseline", "comparable": None, "reason": None}
    baseline_digest = _baseline_fingerprint(baseline)
    if not baseline_digest:
        return {
            **base,
            "status": "not_comparable",
            "comparable": False,
            "reason": "baseline_missing_sample_fingerprint",
            "incomparable_metrics": [f"{API_CARDS}.{m}" for m in _COMPARED_METRICS],
        }
    if str(baseline_digest) != sample_digest:
        return {
            **base,
            "status": "not_comparable",
            "comparable": False,
            "reason": "sample_changed",
            "incomparable_metrics": [f"{API_CARDS}.{m}" for m in _COMPARED_METRICS],
        }
    baseline_chunk = _baseline_chunk_source_table(baseline)
    if baseline_chunk and baseline_chunk != chunk_source_table:
        base["chunk_source_changed"] = True
        base["incomparable_metrics"] = [f"pg_rows.{chunk_source_table}"]
    return {**base, "status": "comparable", "comparable": True, "reason": None}


def _aggregate_cards(probes: list[dict[str, Any]], digest: str) -> dict[str, Any]:
    executed = [p for p in probes if p["latency_ms"] is not None]
    lat = [p["latency_ms"] for p in executed]
    p50, p95 = pct(lat, 0.5), pct(lat, 0.95)
    return {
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
        "sample_fingerprint": digest,
    }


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
        str(project): [str(session) for session in sessions]
        for project, sessions in inventory.items()
    }
    selected, pg_rows = _select_projects(store, normalized, chunk_source_table)
    sample = {project: normalized[project][:SAMPLE_N] for project in selected}
    digest = sample_fingerprint(sample)
    sessions_total = sum(len(sessions) for sessions in sample.values())

    probes: list[dict[str, Any]] = []
    for project in selected:
        with readonly_transaction(store) as db:
            bound_store = store_binder(db)
            t0 = clock()
            try:
                cards = bound_store.list_context_cards(
                    project=project, query=FIXED_QUERY, limit=LIMIT
                )
                returned, duplicates = validate_cards(list(cards))
                status, err = "ok", ""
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
    comparison = compare_to_baseline(digest, baseline, chunk_source_table)

    flags: list[str] = []
    by_api = {API_CARDS: _aggregate_cards(probes, digest)}
    if by_api[API_CARDS]["duplicate_entries"] > 0:
        flags.append("duplicate_entries_detected")

    if not selected:
        verdict = "empty_sample"
    elif comparison["comparable"] is False:
        verdict = "not_comparable"
    else:
        verdict = "baseline/trend_only_not_final"

    return {
        "kind": KIND,
        "measurement_version": MEASUREMENT_VERSION,
        "built_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "verdict": verdict,
        "flags": flags,
        "read_only": True,
        "statement_timeout": STATEMENT_TIMEOUT,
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
            "sample_fingerprint": digest,
        },
        "sample_fingerprints": {API_CARDS: digest, "graph": NA},
        "pg_rows": pg_rows,
        "by_api": by_api,
        "comparison": comparison,
    }


def _write_result(path: str, result: Mapping[str, Any]) -> None:
    # Create/restrict to 0600 before any result bytes are written; a plain
    # open("w") under a 022 umask would briefly expose the file at 0644.
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as handle:
        os.fchmod(handle.fileno(), 0o600)
        json.dump(result, handle, ensure_ascii=True, separators=(",", ":"))


def _print_summary(result: Mapping[str, Any]) -> None:
    entry = (result.get("by_api") or {}).get(API_CARDS)
    if entry:
        print(
            f"{API_CARDS} calls={entry['calls']} success={entry['success_rate']} "
            f"returned={entry['returned_total']} dup={entry['duplicate_entries']} "
            f"p50={entry['p50_ms']} p95={entry['p95_ms']} errors={len(entry['error_classes'])}"
        )
    graph = result.get("graph") or {}
    print(f"graph status={graph.get('status', NA)} metrics={NA}")
    print("verdict", result.get("verdict"))
    print("comparison", (result.get("comparison") or {}).get("status"))
    print("chunk_source_table", result.get("chunk_source_table"))
    print("projects_sampled", (result.get("sample") or {}).get("projects_sampled"))


def _blocked_result(baseline: Mapping[str, Any] | None, error: str) -> dict[str, Any]:
    return {
        "kind": KIND,
        "measurement_version": MEASUREMENT_VERSION,
        "built_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "verdict": "BLOCKED",
        "flags": [],
        "read_only": True,
        "statement_timeout": STATEMENT_TIMEOUT,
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
        },
        "sample_fingerprints": {API_CARDS: None, "graph": NA},
        "pg_rows": {"memory_cards": None, "registry": None},
        "by_api": {},
        "comparison": compare_to_baseline("", baseline, DEFAULT_CHUNK_SOURCE_TABLE),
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
                        help="result JSON path, written 0600 (env: QUALITY_RESULT); stdout is the default")
    parser.add_argument("--baseline", default=env.get("QUALITY_BASELINE"),
                        help="previous result JSON for drift comparison (env: QUALITY_BASELINE); never overwritten")
    parser.add_argument("--chunk-source-table", default=None,
                        help="chunk source table (payload key chunk_source_table overrides the default)")
    args = parser.parse_args(argv)

    if not args.payload or not args.inventory:
        parser.error("--payload and --inventory are required "
                     "(argument or QUALITY_PAYLOAD/QUALITY_INVENTORY env)")
    if args.result and args.baseline and (
        Path(args.result).resolve() == Path(args.baseline).resolve()
    ):
        parser.error("--result must differ from --baseline: the baseline record is preserved, never overwritten")
    if (
        args.result and args.baseline
        and os.path.exists(args.result) and os.path.exists(args.baseline)
        and os.path.samefile(args.result, args.baseline)
    ):
        parser.error("--result and --baseline are the same file (hard link): "
                     "the baseline record is preserved, never overwritten")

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
                baseline = json.load(handle)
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
        result = _blocked_result(baseline, type(exc).__name__)
        exit_code = 2

    if args.result:
        _write_result(args.result, result)
    _print_summary(result)
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
