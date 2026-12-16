"""Bounded retention for the canonical local embedding outbox.

Completed outbox rows are reproducible from their authoritative sources
(``memory_cards`` / ``session_memory_chunks``) by
``local_embedding.transition.enqueue_missing_pg_local_embeddings``. The
``payload_text`` column is only the enqueue-time copy, so once a job is done
and aged past the retention window its copy is disposable.

This module never connects on import and defaults to planning-only: deletion
requires an explicit operator activation, matching the embedding-outbox CLI.
"""
from __future__ import annotations

import argparse
import json
import os
from collections.abc import Mapping
from typing import Any

DEFAULT_RETENTION_DAYS = 14
MAX_RETENTION_DAYS = 365
MIN_RETENTION_DAYS = 1
MAX_DELETE_PER_RUN = 5000

# Only terminal states whose result was persisted to the authoritative
# embedding tables (or deliberately skipped by CAS) may be retired. Failed /
# dead_letter rows must stay retryable and are never touched here.
RETIREABLE_STATUSES = ("completed", "cas_skipped")


def retention_days(value: str) -> int:
    try:
        days = int(value)
    except (TypeError, ValueError) as exc:
        raise argparse.ArgumentTypeError("retention days must be an integer") from exc
    if not MIN_RETENTION_DAYS <= days <= MAX_RETENTION_DAYS:
        raise argparse.ArgumentTypeError(
            f"retention days must be between {MIN_RETENTION_DAYS} and {MAX_RETENTION_DAYS}"
        )
    return days


def _positive_int(value: str) -> int:
    try:
        result = int(value)
    except (TypeError, ValueError) as exc:
        raise argparse.ArgumentTypeError("must be an integer") from exc
    if result < 1:
        raise argparse.ArgumentTypeError("must be positive")
    return result


def plan_retention(*, retention_days_value: int = DEFAULT_RETENTION_DAYS,
                   limit: int = MAX_DELETE_PER_RUN) -> dict[str, Any]:
    """Pure planning record: no DB connection, no mutation."""
    return {
        "schema_version": "lbrain_outbox_retention.v1",
        "status": "planned",
        "retention_days": retention_days_value,
        "limit": min(limit, MAX_DELETE_PER_RUN),
        "statuses": list(RETIREABLE_STATUSES),
        "mutation_performed": False,
        "reproducible_from": ("memory_cards", "session_memory_chunks"),
    }


def execute_retention(*, dsn: str, retention_days_value: int = DEFAULT_RETENTION_DAYS,
                      limit: int = MAX_DELETE_PER_RUN) -> dict[str, Any]:
    """Delete aged terminal outbox rows in one bounded transaction.

    Caller must hold an operator-approved execution context. A DSN is passed
    explicitly and is never echoed into the returned report.
    """
    if not dsn:
        raise ValueError("configuration_required")
    if not MIN_RETENTION_DAYS <= retention_days_value <= MAX_RETENTION_DAYS:
        raise ValueError("retention_days_out_of_range")
    bounded = min(max(1, limit), MAX_DELETE_PER_RUN)
    try:
        import psycopg  # type: ignore[import-not-found]
    except ImportError as exc:  # pragma: no cover - depends on runtime extras
        raise RuntimeError("psycopg_unavailable") from exc

    deleted = 0
    released_bytes = 0
    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT count(*), COALESCE(sum(pg_column_size(payload_text)), 0)
                  FROM local_embedding_outbox
                 WHERE status = ANY(%s)
                   AND updated_at < now() - (%s * INTERVAL '1 day')
                """,
                (list(RETIREABLE_STATUSES), retention_days_value),
            )
            row = cur.fetchone()
            eligible = int(row[0]) if row else 0
            on_disk = int(row[1]) if row else 0
            if eligible == 0:
                return {
                    "schema_version": "lbrain_outbox_retention.v1",
                    "status": "idle",
                    "retention_days": retention_days_value,
                    "eligible": 0,
                    "deleted": 0,
                    "mutation_performed": False,
                }
            # Delete a bounded cohort; the rest is picked up on the next run.
            # Row deletion frees both the heap tuple and its TOAST payload.
            cur.execute(
                """
                WITH doomed AS (
                    SELECT outbox_id, pg_column_size(payload_text) AS bytes
                      FROM local_embedding_outbox
                     WHERE status = ANY(%s)
                       AND updated_at < now() - (%s * INTERVAL '1 day')
                     ORDER BY updated_at ASC
                     LIMIT %s
                     FOR UPDATE SKIP LOCKED
                )
                DELETE FROM local_embedding_outbox o
                 USING doomed d
                 WHERE o.outbox_id = d.outbox_id
                RETURNING d.bytes
                """,
                (list(RETIREABLE_STATUSES), retention_days_value, bounded),
            )
            released = cur.fetchall() or []
            deleted = len(released)
            released_bytes = sum(int(r[0]) for r in released)
    return {
        "schema_version": "lbrain_outbox_retention.v1",
        "status": "applied" if deleted else "idle",
        "retention_days": retention_days_value,
        "limit": bounded,
        "eligible": eligible,
        "eligible_bytes": on_disk,
        "deleted": deleted,
        "released_bytes": released_bytes,
        "mutation_performed": deleted > 0,
    }


def main(argv: list[str] | None = None, *, environ: Mapping[str, str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="neuron-knowledge pg-outbox-retention")
    parser.add_argument("--execute", action="store_true",
                        help="Enable the bounded DELETE; requires operator activation")
    parser.add_argument("--dry-run", action="store_true",
                        help="Configuration plan only; no DB connection")
    parser.add_argument("--retention-days", type=retention_days,
                        default=DEFAULT_RETENTION_DAYS)
    parser.add_argument("--limit", type=_positive_int, default=MAX_DELETE_PER_RUN)
    args = parser.parse_args(argv)
    env = os.environ if environ is None else environ

    if args.dry_run or not args.execute:
        print(json.dumps(plan_retention(
            retention_days_value=args.retention_days, limit=args.limit), sort_keys=True))
        return 0 if args.dry_run else 2

    dsn = env.get("NEURON_LBRAIN_PGVECTOR_DSN", "")
    if not dsn:
        print(json.dumps({"schema_version": "lbrain_outbox_retention.v1",
                          "status": "configuration_rejected", "mutation_performed": False},
                         sort_keys=True))
        return 2
    try:
        report = execute_retention(
            dsn=dsn, retention_days_value=args.retention_days, limit=args.limit)
    except Exception as exc:  # never echo the DSN or exception body
        print(json.dumps({"schema_version": "lbrain_outbox_retention.v1",
                          "status": "retention_failed", "error_code": type(exc).__name__,
                          "mutation_performed": False}, sort_keys=True))
        return 1
    print(json.dumps(report, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
