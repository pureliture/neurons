"""Operator CLI for the non-destructive legacy -> versioned Pi migration.

Dry-run is the default: without ``--execute`` or ``--rollback`` the command
only validates both stores and prints the inventory fingerprints; ``--dry-run``
runs the audit-gated dry-run and ``--audit`` prints the counts/reason-code
audit report. Writes are
guarded to loopback DSN/URI endpoints so the command can only target local or
disposable instances; production migration is run through a loopback tunnel or
a server-local invocation, never by relaxing this guard from the CLI. Output
is JSON and passes the public-safe boundary (hashes, counts, status only).
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
from typing import Any, Mapping
from urllib.parse import parse_qsl, urlparse

from psycopg.conninfo import conninfo_to_dict

from ..public_safe_util import ensure_public_safe

_LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})
_ENV_NAME_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


def _pg_loopback_only(value: str, field: str = "pg-dsn", environ: Mapping[str, str] | None = None) -> str:
    text = str(value or "").strip()
    if not text:
        raise ValueError(f"{field} is required")
    env = os.environ if environ is None else environ
    if env.get("PGHOSTADDR") or env.get("PGSERVICE"):
        raise ValueError(f"{field} cannot use PGHOSTADDR or PGSERVICE")
    try:
        config = conninfo_to_dict(text)
    except Exception:
        raise ValueError(f"{field} must be valid PostgreSQL conninfo") from None
    if "://" in text:
        query_keys = {key.lower() for key, _ in parse_qsl(urlparse(text).query, keep_blank_values=True)}
        if query_keys & {"host", "hostaddr", "service"}:
            raise ValueError(f"{field} must not override host, hostaddr, or service in URI query parameters")
    if "hostaddr" in config or "service" in config:
        raise ValueError(f"{field} must not use hostaddr or service")
    host = str(config.get("host") or "").strip().lower()
    port = str(config.get("port") or "").strip()
    if not host or "," in host or "," in port or host not in _LOOPBACK_HOSTS:
        raise ValueError(f"{field} must target exactly one loopback host")
    return text


def _neo4j_loopback_only(value: str, field: str = "neo4j-uri") -> str:
    text = str(value or "").strip()
    if not text:
        raise ValueError(f"{field} is required")
    parsed = urlparse(text)
    host = (parsed.hostname or "").strip().lower()
    try:
        parsed.port
    except ValueError:
        raise ValueError(f"{field} has an invalid port") from None
    if parsed.scheme != "bolt":
        raise ValueError(f"{field} must use a direct bolt:// URI")
    if host not in _LOOPBACK_HOSTS:
        raise ValueError(f"{field} must target a loopback host")
    return text


def _neo4j_password(args: argparse.Namespace, environ: Mapping[str, str] | None = None) -> str:
    if args.neo4j_password is not None:
        return str(args.neo4j_password)
    env = os.environ if environ is None else environ
    name = str(args.neo4j_password_env or "")
    if not _ENV_NAME_RE.fullmatch(name):
        raise ValueError("neo4j-password-env must be an environment variable name")
    return str(env.get(name, "") or "")


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="pi-version-migrate",
        description="Non-destructive legacy -> versioned Pi migration (dry-run by default).",
    )
    parser.add_argument("--project", default="", help="Project brain id to migrate (required unless --audit-ddl/--apply-ddl).")
    parser.add_argument("--pg-dsn", required=True, help="Loopback PostgreSQL DSN.")
    parser.add_argument("--neo4j-uri", required=True, help="Loopback Neo4j bolt URI.")
    parser.add_argument("--neo4j-user", default="neo4j")
    credentials = parser.add_mutually_exclusive_group()
    credentials.add_argument("--neo4j-password", default=None,
                             help="Neo4j password (legacy argv input; prefer --neo4j-password-env).")
    credentials.add_argument("--neo4j-password-env", default="LLM_BRAIN_NEO4J_PASSWORD",
                             help="Environment variable containing the Neo4j password.")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--audit", action="store_true",
                      help="Read-only per-project legacy audit (counts, verifiability, reason codes).")
    mode.add_argument("--execute", action="store_true",
                      help="Run the audit-gated migration pipeline; blocked projects are skipped with reason codes.")
    mode.add_argument("--rollback", action="store_true", help="Remove versioned copies under fingerprint gates.")
    mode.add_argument("--audit-ddl", action="store_true", help="Read-only duplicate/NULL audit for Pi identity constraints.")
    mode.add_argument("--apply-ddl", action="store_true", help="Apply fenced composite Pi identity constraints and verify ONLINE.")
    parser.add_argument("--dry-run", action="store_true",
                        help="Explicit dry-run via the audit-gated path (also the default when no mode flag is given).")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    project = str(args.project or "").strip()
    if not (args.audit_ddl or args.apply_ddl) and not project:
        print(json.dumps({"status": "refused", "reason": "project is required"}, sort_keys=True), file=sys.stderr)
        return 2
    try:
        dsn = _pg_loopback_only(args.pg_dsn, "pg-dsn")
        uri = _neo4j_loopback_only(args.neo4j_uri, "neo4j-uri")
        password = _neo4j_password(args)
    except ValueError as exc:
        print(json.dumps({"status": "refused", "reason": str(exc)}, sort_keys=True), file=sys.stderr)
        return 2

    if args.execute and args.dry_run:
        print(json.dumps({"status": "refused", "reason": "--execute and --dry-run are mutually exclusive"}, sort_keys=True), file=sys.stderr)
        return 2

    from ..llm_brain_core.pi_compact.neo4j_store import PiNeo4jStore
    from .pgvector_store import PgVectorStore
    from .pi_legacy_project_migration import (
        audit_pi_legacy_project,
        migrate_pi_legacy_project,
        rollback_pi_legacy_project,
    )
    from .pi_version_migration import (
        PiMigrationError,
        apply_pi_identity_constraints,
        inventory_pi_migration,
    )

    pg = PgVectorStore(dsn=dsn)
    graph = PiNeo4jStore(
        uri=uri,
        user=args.neo4j_user,
        password=password,
        read_allowlist=(project,) if project else (),
    )
    try:
        try:
            if args.audit_ddl:
                report: dict[str, Any] = apply_pi_identity_constraints(graph, pg=pg, execute=False)
            elif args.apply_ddl:
                report = apply_pi_identity_constraints(graph, pg=pg, execute=True)
            elif args.audit:
                report = audit_pi_legacy_project(pg, graph, project)
            elif args.rollback:
                report = rollback_pi_legacy_project(pg, graph, project)
            elif args.execute:
                report = migrate_pi_legacy_project(pg, graph, project, dry_run=False)
                if report.get("status") == "skipped":
                    ensure_public_safe(report, "pi_version_migration_cli")
                    print(json.dumps(report, sort_keys=True, default=str))
                    return 1
            elif args.dry_run:
                report = migrate_pi_legacy_project(pg, graph, project, dry_run=True)
            else:
                report = inventory_pi_migration(pg, graph, project)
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
