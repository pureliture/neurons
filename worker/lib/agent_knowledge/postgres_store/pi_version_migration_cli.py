"""Operator CLI for the non-destructive legacy -> versioned Pi migration.

Dry-run is the default: without ``--execute`` or ``--rollback`` the command
only validates both stores and prints the inventory fingerprints. Writes are
guarded to loopback DSN/URI endpoints so the command can only target local or
disposable instances; production migration is run through a loopback tunnel or
a server-local invocation, never by relaxing this guard from the CLI. Output
is JSON and passes the public-safe boundary (hashes, counts, status only).
"""

from __future__ import annotations

import argparse
import json
import sys
from typing import Any
from urllib.parse import urlparse

from ..public_safe_util import ensure_public_safe


def _loopback_only(value: str, field: str) -> str:
    text = str(value or "").strip()
    if not text:
        raise ValueError(f"{field} is required")
    parsed = urlparse(text if "://" in text else f"postgresql://{text}")
    host = (parsed.hostname or "").strip().lower()
    if host not in ("127.0.0.1", "localhost", "::1"):
        raise ValueError(f"{field} must target a loopback host")
    return text


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="pi-version-migrate",
        description="Non-destructive legacy -> versioned Pi migration (dry-run by default).",
    )
    parser.add_argument("--project", required=True, help="Project brain id to migrate.")
    parser.add_argument("--pg-dsn", required=True, help="Loopback PostgreSQL DSN.")
    parser.add_argument("--neo4j-uri", required=True, help="Loopback Neo4j bolt URI.")
    parser.add_argument("--neo4j-user", default="neo4j")
    parser.add_argument("--neo4j-password", default="")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--execute", action="store_true", help="Run the full migration pipeline.")
    mode.add_argument("--rollback", action="store_true", help="Remove versioned copies under fingerprint gates.")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        dsn = _loopback_only(args.pg_dsn, "pg-dsn")
        uri = _loopback_only(args.neo4j_uri, "neo4j-uri")
    except ValueError as exc:
        print(json.dumps({"status": "refused", "reason": str(exc)}, sort_keys=True), file=sys.stderr)
        return 2

    from ..llm_brain_core.pi_compact.neo4j_store import PiNeo4jStore
    from .pgvector_store import PgVectorStore
    from .pi_version_migration import (
        PiMigrationError,
        inventory_pi_migration,
        migrate_pi_project,
        rollback_pi_migration,
    )

    pg = PgVectorStore(dsn=dsn)
    graph = PiNeo4jStore(uri=uri, user=args.neo4j_user, password=args.neo4j_password)
    try:
        try:
            if args.rollback:
                report: dict[str, Any] = rollback_pi_migration(graph=graph, pg=pg, project=args.project)
            elif args.execute:
                report = migrate_pi_project(pg, graph, args.project)
            else:
                report = inventory_pi_migration(pg, graph, args.project)
                report.pop("operation_provenance", None)
                report = {**report, "status": "dry_run", "writes": "none"}
        except PiMigrationError as exc:
            ensure_public_safe({"reason": str(exc)}, "pi_version_migration_cli_error")
            print(json.dumps({"status": "refused", "reason": str(exc)}, sort_keys=True))
            return 1
    finally:
        close = getattr(graph, "close", None)
        if callable(close):
            close()
    ensure_public_safe(report, "pi_version_migration_cli")
    print(json.dumps(report, sort_keys=True, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
