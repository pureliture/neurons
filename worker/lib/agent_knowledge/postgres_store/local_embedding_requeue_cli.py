"""Operator-gated selective requeue for local embedding dead letters."""

from __future__ import annotations

import argparse
import json
import os
from collections.abc import Mapping
from typing import Any

from ..model_connectors import LOCAL_EMBEDDING_PROFILE_ID
from .pgvector_store import PgVectorStore


def _positive_int(value: str) -> int:
    result = int(value)
    if result < 1:
        raise argparse.ArgumentTypeError("value must be positive")
    return result


def _non_negative_int(value: str) -> int:
    result = int(value)
    if result < 0:
        raise argparse.ArgumentTypeError("value must be non-negative")
    return result


def main(argv: list[str] | None = None, *, environ: Mapping[str, str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="neuron-knowledge pg-local-embedding-requeue")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--dry-run", action="store_true", help="Plan only; this is the default")
    mode.add_argument("--apply", action="store_true", help="Apply the selective requeue")
    parser.add_argument("--expected-count", type=_non_negative_int, default=None)
    parser.add_argument("--limit", type=_positive_int, default=None)
    parser.add_argument("--transient", action="store_true", help="Requeue transient-code dead letters instead of lease-exhausted ones")
    parser.add_argument("--profile", default=LOCAL_EMBEDDING_PROFILE_ID)
    args = parser.parse_args(argv)

    env = os.environ if environ is None else environ
    dry_run = not args.apply
    report: dict[str, Any] = {
        "schema_version": "local_embedding_requeue.v1",
        "status": "planned" if dry_run else "apply_requested",
        "kind": "transient" if args.transient else "lease_exhausted",
        "dry_run": dry_run,
        "limit": args.limit,
        "expected_count": args.expected_count,
    }

    def emit(status: str, **fields: Any) -> None:
        print(json.dumps({**report, "status": status, **fields}, sort_keys=True))

    if args.profile != LOCAL_EMBEDDING_PROFILE_ID:
        emit("configuration_rejected", mutation_performed=False)
        return 2
    dsn = env.get("NEURON_LBRAIN_PGVECTOR_DSN", "")
    if not dsn:
        emit("configuration_required", mutation_performed=False)
        return 2

    try:
        store = PgVectorStore(dsn=dsn)
        requeue = (
            store.requeue_transient_local_dead_letters
            if args.transient
            else store.requeue_lease_exhausted_local_dead_letters
        )
        summary = requeue(
            dry_run=dry_run,
            limit=args.limit,
            expected_count=args.expected_count,
            profile_id=args.profile,
        )
    except Exception as exc:
        emit("requeue_failed", error_code=type(exc).__name__, mutation_performed=False)
        return 1

    public_summary = {
        key: summary.get(key, 0)
        for key in (
            "candidates",
            "eligible",
            "selected",
            "requeued",
            "skipped_tombstone_or_active_duplicate",
            "skipped_ready_embedding_present",
            "expected_count_mismatch",
            "mutation_performed",
        )
    }
    if summary.get("expected_count_mismatch"):
        emit("expected_count_mismatch", **public_summary)
        return 2
    emit("planned" if dry_run else "applied", **public_summary)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
