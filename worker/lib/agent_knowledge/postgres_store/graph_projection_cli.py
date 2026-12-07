"""PG Graph Projection Outbox Worker CLI (M7 steady-state consumer).

Polls graph_projection_outbox using FOR UPDATE SKIP LOCKED leases,
maps each payload to an OntologyEpisode, and projects it through
the graph adapter seam.
"""
from __future__ import annotations

import argparse
import os
import sys
import time
from ..llm_brain_core.runtime_graph import build_graph_adapter_from_env
from .outbox_worker import GraphProjectionWorker
from .pgvector_store import PgVectorStore


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="neuron-knowledge pg-graph-project",
        description="Steady-state graph projection outbox worker for PostgreSQL memory cards.",
    )
    parser.add_argument(
        "--pg-dsn",
        default=os.environ.get("NEURON_LBRAIN_PGVECTOR_DSN", ""),
        help="PostgreSQL DSN (or set NEURON_LBRAIN_PGVECTOR_DSN env)",
    )
    parser.add_argument(
        "--graph-required",
        action="store_true",
        help="Compatibility option; graph connectivity is always required for this consumer",
    )
    parser.add_argument(
        "--worker-id",
        default=None,
        help="Worker ID for lease claiming (default: auto-generated)",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=10,
        help="Max jobs per batch (default: 10)",
    )
    parser.add_argument(
        "--lease-seconds",
        type=int,
        default=60,
        help="Lease duration in seconds (default: 60)",
    )
    parser.add_argument(
        "--poll-interval",
        type=float,
        default=0.5,
        help="Poll interval in seconds when idle (default: 0.5)",
    )
    parser.add_argument(
        "--max-iterations",
        type=int,
        default=None,
        help="Max poll iterations (default: infinite loop)",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Run a single batch and exit (for cron mode)",
    )
    parser.add_argument(
        "--retry-dead-letters",
        action="store_true",
        help="Reset dead-lettered graph projection jobs to failed before running",
    )
    parser.add_argument(
        "--source-ids",
        default="",
        help="Comma-separated source IDs to retry (only with --retry-dead-letters)",
    )
    args = parser.parse_args(argv)

    if not args.pg_dsn:
        print(
            "error: --pg-dsn or NEURON_LBRAIN_PGVECTOR_DSN env is required",
            file=sys.stderr,
        )
        return 2

    source_ids: list[str] = []
    if args.retry_dead_letters:
        source_ids = [s.strip() for s in args.source_ids.split(",") if s.strip()]
        if not source_ids:
            print(
                "error: --retry-dead-letters requires --source-ids (empty would retry ALL dead letters)",
                file=sys.stderr,
            )
            return 2

    try:
        # Required graph consumption fails here, before PgVectorStore init,
        # dead-letter reset, or any outbox lease claim/mutation.
        graph_adapter = build_graph_adapter_from_env(
            enable_flag=True,
            required_flag=True,
        )
    except Exception as exc:
        print(f"error: failed to build graph adapter: {exc}", file=sys.stderr)
        return 1

    try:
        store = PgVectorStore(dsn=args.pg_dsn)
    except Exception as exc:
        print(f"error: failed to initialize PG store: {exc}", file=sys.stderr)
        return 1

    if args.retry_dead_letters:
        try:
            reset_count = store.reset_graph_projection_dead_letters(source_ids=source_ids)
            print(f"reset {reset_count} dead-letter job(s) to failed for retry")
        except Exception as exc:
            print(f"error: failed to reset dead letters: {exc}", file=sys.stderr)
            return 1

    worker = GraphProjectionWorker(
        store=store,
        graph_adapter=graph_adapter,
        worker_id=args.worker_id,
        batch_size=args.batch_size,
        lease_seconds=args.lease_seconds,
        poll_interval_seconds=args.poll_interval,
    )

    if args.once:
        processed = worker.run_once()
        failed = worker.last_batch_failed
        stale = getattr(worker, "last_batch_stale", 0)
        print(f"claimed {processed} graph projection job(s); failed {failed}; stale {stale}")
        return 1 if failed or stale else 0

    try:
        worker.run_loop(max_iterations=args.max_iterations)
    except KeyboardInterrupt:
        worker.stop()
        print("interrupted, shutting down", file=sys.stderr)
        return 130

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
