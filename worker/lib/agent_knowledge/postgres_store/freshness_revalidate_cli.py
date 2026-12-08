"""Deterministic freshness revalidation for LBrain memory cards.

The resolver derives `freshness` at read time from the stored verification
history (`freshness_checked_at` / `freshness_next_check_after` / `source_hash`).
Nothing wrote that history, so every card stayed `unchecked`. This command
establishes and refreshes it from a deterministic source only: the card's
`source_ref[0].source_id` must resolve to a live ``session_memory_chunks`` row,
and the chunk's content hash is compared with the baseline recorded on the card.

No source, no claim: cards without a resolvable source are reported and left
`unchecked` (FR-AGE-041 — never present an unverified card as verified).

Default invocation plans only. ``--check`` reads the database. ``--execute``
writes the four freshness columns for resolvable cards.
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sys
from collections.abc import Mapping
from datetime import datetime, timedelta, timezone
from typing import Any

from psycopg.conninfo import conninfo_to_dict

from .pgvector_store import PgVectorStore

_REPORT_SCHEMA = "lbrain_freshness_revalidate.v1"
_DSN_ENV_NAMES = (
    "NEURON_LBRAIN_PGVECTOR_DSN",
    "LLM_BRAIN_PGVECTOR_DSN",
    "NEURON_LEDGER_PG_DSN",
)
_DEFAULT_INTERVAL_DAYS = 30
_DEFAULT_BATCH_SIZE = 250
_MAX_BATCH_SIZE = 5000
_SOURCE_HASH_RE = re.compile(r"^sha256:[0-9a-f]{64}$")

_RESOLVABLE_SQL = """
SELECT c.memory_id,
       c.source_hash,
       s.chunk_id,
       s.content_hash
  FROM memory_cards c
  JOIN session_memory_chunks s
    ON s.chunk_id = c.source_ref->0->>'source_id'
 WHERE c.authorization_status = 'active'
   AND c.memory_id > %s
 ORDER BY c.memory_id
 LIMIT %s
"""

_UNRESOLVED_SQL = """
SELECT count(*)
  FROM memory_cards c
 WHERE c.authorization_status = 'active'
   AND NOT EXISTS (
        SELECT 1 FROM session_memory_chunks s
         WHERE s.chunk_id = c.source_ref->0->>'source_id')
"""

_UPDATE_SQL = """
UPDATE memory_cards
   SET freshness_state = %s,
       freshness_checked_at = %s,
       freshness_next_check_after = %s,
       source_hash = %s
 WHERE memory_id = %s
"""


def _emit(report: dict[str, Any]) -> None:
    print(json.dumps(report, ensure_ascii=False, sort_keys=True))


def _resolve_dsn(environ: Mapping[str, str]) -> tuple[str, str]:
    for name in _DSN_ENV_NAMES:
        value = str(environ.get(name) or "").strip()
        if value:
            return name, value
    return "", ""


def _explicit_target(dsn: str) -> bool:
    try:
        config = conninfo_to_dict(dsn)
    except Exception:
        return False
    return bool(config.get("dbname") and config.get("user")) and not config.get("service")


def _valid_source_hash(value: Any) -> bool:
    return isinstance(value, str) and bool(_SOURCE_HASH_RE.fullmatch(value))


def _row_value(row: Any, name: str, index: int) -> Any:
    if isinstance(row, Mapping):
        return row.get(name)
    return row[index]


def classify(baseline: str | None, current: str) -> tuple[str, str]:
    """Return (freshness_state, source_hash_to_store).

    A missing baseline means this verification establishes the baseline, so the
    card is current as of now. A different baseline means the source changed
    since it was recorded, and the baseline is kept so the mismatch persists
    until a human supersedes or re-approves the card (FR-AGE-045).
    """

    if not baseline:
        return "verified_current", current
    if baseline == current:
        return "verified_current", baseline
    return "verified_changed", baseline


def _planned_entry(
    row: Any,
    *,
    checked_at: str,
    next_check: str,
) -> tuple[tuple[str, str, str, str, str] | None, str, str, str]:
    memory_id = str(_row_value(row, "memory_id", 0))
    baseline = _row_value(row, "source_hash", 1)
    chunk_id = str(_row_value(row, "chunk_id", 2))
    current = _row_value(row, "content_hash", 3)
    if not _valid_source_hash(current):
        return None, memory_id, chunk_id, "invalid_source_hash"
    state, stored_hash = classify(baseline, current)
    return (
        (memory_id, state, stored_hash, checked_at, next_check),
        memory_id,
        chunk_id,
        state,
    )


def _execute_entries(conn: Any, entries: list[tuple[str, str, str, str, str]]) -> int:
    for memory_id, state, source_hash, checked_at, next_check in entries:
        conn.execute(
            _UPDATE_SQL,
            (state, checked_at, next_check, source_hash, memory_id),
        )
    return len(entries)


def _update_progress(
    progress: dict[str, Any] | None,
    *,
    written: int,
    batches: int,
    resolvable_cards: int,
    counts: Mapping[str, int],
) -> None:
    if progress is None:
        return
    progress.update(
        written=written,
        batches=batches,
        resolvable_cards=resolvable_cards,
        counts=dict(counts),
        mutation_performed=written > 0,
    )


def revalidate(
    store: PgVectorStore,
    *,
    interval_days: int,
    limit: int,
    batch_size: int = _DEFAULT_BATCH_SIZE,
    execute: bool = False,
    progress: dict[str, Any] | None = None,
    collect_entries: bool = True,
) -> dict[str, Any]:
    if batch_size < 1 or batch_size > _MAX_BATCH_SIZE:
        raise ValueError(f"batch_size must be between 1 and {_MAX_BATCH_SIZE}")

    now = datetime.now(timezone.utc)
    next_check = now + timedelta(days=interval_days)
    checked_at = now.isoformat()
    next_check_text = next_check.isoformat()
    counts: dict[str, int] = {}
    changes: list[dict[str, str]] = []
    entries: list[tuple[str, str, str, str, str]] = []
    entries_count = 0
    scanned = 0
    written = 0
    batches = 0
    last_memory_id = ""
    _update_progress(
        progress,
        written=written,
        batches=batches,
        resolvable_cards=scanned,
        counts=counts,
    )

    with store.transaction() as conn:
        unresolved_row = conn.execute(_UNRESOLVED_SQL).fetchone()
        unresolved = (
            list(unresolved_row.values())[0]
            if isinstance(unresolved_row, Mapping)
            else unresolved_row[0]
        )

    while scanned < limit:
        batch_limit = min(batch_size, limit - scanned)
        batch_entries: list[tuple[str, str, str, str, str]] = []
        batch_counts: dict[str, int] = {}
        batch_changes: list[dict[str, str]] = []
        batch_written = 0
        with store.transaction() as conn:
            cursor = conn.cursor()
            cursor.execute(_RESOLVABLE_SQL, (last_memory_id, batch_limit))
            rows = cursor.fetchall()

            for row in rows:
                entry, memory_id, chunk_id, state = _planned_entry(
                    row,
                    checked_at=checked_at,
                    next_check=next_check_text,
                )
                batch_counts[state] = batch_counts.get(state, 0) + 1
                if state == "verified_changed" and len(batch_changes) < 5:
                    batch_changes.append({"memory_id": memory_id, "chunk_id": chunk_id})
                if entry is not None:
                    batch_entries.append(entry)

            if execute and batch_entries:
                batch_written = _execute_entries(conn, batch_entries)

        batches += 1
        if rows:
            scanned += len(rows)
            entries_count += len(batch_entries)
            if collect_entries:
                entries.extend(batch_entries)
            written += batch_written
            for state, count in batch_counts.items():
                counts[state] = counts.get(state, 0) + count
            for change in batch_changes:
                if len(changes) < 5:
                    changes.append(change)
            last_memory_id = str(_row_value(rows[-1], "memory_id", 0))
        _update_progress(
            progress,
            written=written,
            batches=batches,
            resolvable_cards=scanned,
            counts=counts,
        )
        if not rows:
            break
        if len(rows) < batch_limit:
            break

    return {
        "schema_version": _REPORT_SCHEMA,
        "interval_days": interval_days,
        "checked_at": checked_at,
        "resolvable_cards": scanned,
        "unresolved_active_cards": int(unresolved),
        "counts": counts,
        "invalid_source_hash": counts.get("invalid_source_hash", 0),
        "verified_changed_sample": changes,
        "entries": entries,
        "entries_count": entries_count,
        "written": written,
        "batch_size": batch_size,
        "batches": batches,
        "column_names": ["memory_id", "source_hash", "chunk_id", "content_hash"],
    }


def plan(
    store: PgVectorStore,
    *,
    interval_days: int,
    limit: int,
    batch_size: int = _DEFAULT_BATCH_SIZE,
) -> dict[str, Any]:
    return revalidate(
        store,
        interval_days=interval_days,
        limit=limit,
        batch_size=batch_size,
        execute=False,
    )


def apply(store: PgVectorStore, entries: list[tuple[str, str, str, str, str]]) -> int:
    with store.transaction() as conn:
        written = _execute_entries(conn, entries)
    return written


def main(argv: list[str] | None = None, *, environ: Mapping[str, str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="neuron-knowledge pg-freshness-revalidate", allow_abbrev=False)
    parser.add_argument("--check", action="store_true", help="read-only report")
    parser.add_argument("--execute", action="store_true", help="write freshness history")
    parser.add_argument("--interval-days", type=int, default=_DEFAULT_INTERVAL_DAYS)
    parser.add_argument("--limit", type=int, default=5000)
    parser.add_argument("--batch-size", type=int, default=_DEFAULT_BATCH_SIZE)
    args = parser.parse_args(argv)
    if args.interval_days < 1 or args.interval_days > 3650:
        parser.error("--interval-days must be between 1 and 3650")
    if args.limit < 1 or args.limit > 100000:
        parser.error("--limit must be between 1 and 100000")
    if args.batch_size < 1 or args.batch_size > _MAX_BATCH_SIZE:
        parser.error(f"--batch-size must be between 1 and {_MAX_BATCH_SIZE}")
    if args.check and args.execute:
        parser.error("choose either --check or --execute")

    env = environ if environ is not None else os.environ
    dsn_env, dsn = _resolve_dsn(env)
    report: dict[str, Any] = {
        "schema_version": _REPORT_SCHEMA,
        "status": "planned",
        "dsn_env": dsn_env or None,
        "mutation_performed": False,
        "network_used": False,
    }
    if not args.check and not args.execute:
        _emit(report)
        return 0
    if not dsn:
        report.update(status="configuration_required", reason="postgres_dsn_not_configured")
        _emit(report)
        return 2
    if not _explicit_target(dsn):
        report.update(status="configuration_rejected", reason="explicit_database_and_user_required")
        _emit(report)
        return 2

    store = PgVectorStore(dsn=dsn)
    report["network_used"] = True
    progress: dict[str, Any] = {
        "written": 0,
        "batches": 0,
        "resolvable_cards": 0,
        "counts": {},
        "mutation_performed": False,
    }
    try:
        result = revalidate(
            store,
            interval_days=args.interval_days,
            limit=args.limit,
            batch_size=args.batch_size,
            execute=args.execute,
            progress=progress,
            collect_entries=False,
        )
        report.update({k: v for k, v in result.items() if k not in {"entries", "entries_count", "written"}})
        report["entries"] = int(result["entries_count"])
        if args.execute:
            report.update(status="applied", mutation_performed=True, written=result["written"])
        else:
            report["status"] = "checked"
        _emit(report)
        return 0
    except Exception as exc:  # never echo driver text: it may carry the DSN
        written = int(progress.get("written") or 0)
        report.update(
            status="failed",
            error_type=type(exc).__name__,
            written=written,
            batches=int(progress.get("batches") or 0),
            resolvable_cards=int(progress.get("resolvable_cards") or 0),
            counts=dict(progress.get("counts") or {}),
            mutation_performed=written > 0,
            partial_failure=written > 0,
        )
        _emit(report)
        return 1


if __name__ == "__main__":
    sys.exit(main())
