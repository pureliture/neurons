from __future__ import annotations

import argparse
import base64
import hashlib
import inspect
import json
import math
import os
import re
import sys
import tempfile
import time
import signal
import threading
from collections import Counter
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from agent_knowledge.couchdb_source.couchdb_http_store import (
    DEFAULT_COUCHDB_REQUEST_TIMEOUT_SECONDS,
    CouchDBHttpSourceStore,
)
from agent_knowledge.couchdb_source.document_model import SourceDocType
from agent_knowledge.couchdb_source.source_revision import (
    LEGACY_SOURCE_SCAN_PAGE_SIZE,
    SourceRevisionCurrentnessLimitError,
    SourceRevisionDeferredBudget,
    SourceRevisionResolutionError,
    SourceRevisionSnapshotChangedError,
    _is_current_source_copy,
    _is_revision_snapshot_copy,
    iter_active_source_hashes,
    iter_legacy_source_hashes,
    resolve_active_source_revision,
)
from agent_knowledge.couchdb_source.source_store import CouchDBSourceStore
from agent_knowledge.ledger import Ledger

from ._util import extract_safe_error_diagnostics, extract_safe_top_frame, public_safe_text
from .ledger_adapter import (
    EXTRACTION_LEVEL_ENTITY,
    EXTRACTION_LEVEL_EPISODIC,
    LedgerGraphProjectionStateStore,
    LedgerSessionMemoryArtifactStore,
)
from .models import PROJECTION_SCHEMA_VERSION
from .projection import GraphProjectionWorker
from .runtime import (
    INCONSISTENT_HERMES_PROJECT_SCOPE,
    InconsistentHermesProjectScope,
    session_episode_from_couchdb_source,
    session_source_revision_from_couchdb_source,
)
from .runtime_graph import build_graph_projection_adapter_from_env as build_graph_adapter_from_env
from .pi_compact.report import aggregate_pi_run_report

COUCHDB_GRAPH_PROJECTION_SCHEMA_VERSION = "llm_brain_couchdb_graph_projection.v1"
GRAPH_PROJECTION_CURSOR_SCHEMA_VERSION = "llm_brain_graph_projection_cursor.v1"
# Discovery pages carry projected metadata only (no bodies), but must never
# exceed the proven legacy scan page bound.
GRAPH_SELECTION_PAGE_SIZE = min(1024, LEGACY_SOURCE_SCAN_PAGE_SIZE)
MAX_GRAPH_SELECTION_SIZE = 1000
MAX_GRAPH_SELECTION_PROJECTS = 256
GRAPH_SELECTION_SNAPSHOT_ATTEMPTS = 2
GRAPH_SELECTION_MAX_PROBE_ATTEMPTS = 2
SELECTION_ERROR_FIELD = "selection_error"
SELECTION_DEFERRED_FIELD = "selection_deferred"
SELECTION_LEGACY_HASH_FIELD = "_selection_legacy_hash"

DEFAULT_GRAPH_PROJECTION_DEADLINE_SECONDS = 300.0
DEFAULT_GRAPH_LLM_ATTEMPT_TIMEOUT_SECONDS = 120.0
DEFAULT_GRAPH_LLM_WRITE_TIMEOUT_SECONDS = 180.0


class GraphProjectionDeadlineExceeded(RuntimeError):
    """Raised when a projection run exceeds its wall-clock deadline."""

    reason_code = "graph_projection_deadline_exceeded"


def _emit_pi_cursor_migration_warning(report: dict[str, Any]) -> None:
    migration = report.get("cursor_migration")
    if not isinstance(migration, dict):
        return
    message = migration.get("message")
    if isinstance(message, str) and message:
        print(f"WARNING: {message}", file=sys.stderr)


def _projection_deadline_seconds(environ: dict[str, str] | None = None) -> float:
    env = os.environ if environ is None else environ
    try:
        value = float(env.get("LLM_BRAIN_GRAPH_PROJECTION_DEADLINE_SECONDS", "") or 0)
    except (TypeError, ValueError):
        raise ValueError("invalid_graph_projection_deadline") from None
    if value < 0:
        raise ValueError("invalid_graph_projection_deadline")
    return value or DEFAULT_GRAPH_PROJECTION_DEADLINE_SECONDS


def _start_projection_deadline(seconds: float) -> list[Any] | None:
    """Bound wall-clock runtime; SIGKILL-safe flock release happens in finally."""
    if seconds <= 0 or threading.current_thread() is not threading.main_thread():
        return None
    previous_handler = signal.getsignal(signal.SIGALRM)
    state: list[Any] = [previous_handler, (0.0, 0.0), False]

    def _handler(_signum: int, _frame: Any) -> None:
        state[2] = True
        raise GraphProjectionDeadlineExceeded()

    signal.signal(signal.SIGALRM, _handler)
    state[1] = signal.setitimer(signal.ITIMER_REAL, seconds)
    return state


def _stop_projection_deadline(state: list[Any] | None) -> None:
    if state is None:
        return
    previous_handler, previous_timer = state[0], state[1]
    signal.setitimer(signal.ITIMER_REAL, 0)
    signal.signal(signal.SIGALRM, previous_handler)
    if previous_timer[0] > 0:
        signal.setitimer(signal.ITIMER_REAL, previous_timer[0], previous_timer[1])


@dataclass(frozen=True)
class _SessionSelection:
    sessions: list[dict[str, Any]]
    source_count: int
    eligible_count: int
    pending_count: int
    unresolved_count: int = 0
    unresolved_reasons: dict[str, int] = field(default_factory=dict)
    unresolved: list[dict[str, Any]] = field(default_factory=list)


def _positive_timeout_seconds(value: str) -> float:
    try:
        seconds = float(value)
    except (TypeError, ValueError) as exc:
        raise argparse.ArgumentTypeError(
            "couchdb request timeout must be a positive finite number"
        ) from exc
    if not math.isfinite(seconds) or seconds <= 0:
        raise argparse.ArgumentTypeError(
            "couchdb request timeout must be a positive finite number"
        )
    return seconds


def _read_pi_cursor_file(path: Path) -> str:
    from .pi_compact.couchdb_feed import FeedCursor

    if not path.exists():
        return ""
    try:
        token = path.read_text(encoding="utf-8").strip()
    except OSError:
        raise ValueError("pi cursor file read failed") from None
    if not token:
        return ""
    FeedCursor.from_token(token)
    return token


def _write_pi_cursor_file(path: Path, token: str) -> None:
    from .pi_compact.couchdb_feed import FeedCursor

    FeedCursor.from_token(token)
    tmp_name = ""
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=path.parent, delete=False
        ) as handle:
            tmp_name = handle.name
            handle.write(token + "\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_name, path)
    except OSError:
        if tmp_name:
            try:
                os.unlink(tmp_name)
            except OSError:
                pass
        raise ValueError("pi cursor file write failed") from None


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="neuron-knowledge couchdb-graph-project")
    parser.add_argument("--ledger", required=True)
    parser.add_argument("--limit", type=int, default=100)
    parser.add_argument("--project", default="")
    parser.add_argument("--provider", default="")
    parser.add_argument("--couchdb-url", default=os.environ.get("COUCHDB_URL", ""))
    parser.add_argument("--couchdb-db", default=os.environ.get("COUCHDB_DB", "transcript_source"))
    parser.add_argument("--couchdb-user", default=os.environ.get("COUCHDB_USER", ""))
    parser.add_argument("--couchdb-password-env", default="COUCHDB_PASSWORD")
    parser.add_argument(
        "--couchdb-request-timeout-sec",
        type=_positive_timeout_seconds,
        default=DEFAULT_COUCHDB_REQUEST_TIMEOUT_SECONDS,
        help="Per-request HTTP timeout in seconds for CouchDB requests (default: 30.0).",
    )
    parser.add_argument("--enable-graph", action="store_true")
    parser.add_argument("--graph-required", action="store_true")
    parser.add_argument("--extract-entities", action="store_true")
    parser.add_argument("--reextract-entities", action="store_true")
    parser.add_argument("--no-resume", action="store_true")
    parser.add_argument("--dead-letter-jsonl", default="")
    parser.add_argument("--progress-jsonl", default="")
    parser.add_argument("--report-every", type=int, default=25)
    parser.add_argument(
        "--max-projects",
        type=int,
        default=0,
        help="Stop after this many non-resumed successful graph upserts. 0 means no cap.",
    )
    parser.add_argument("--runtime-dir", default="")
    parser.add_argument(
        "--runtime-deadline-seconds",
        type=float,
        default=_projection_deadline_seconds(),
        help="Wall-clock deadline for one projection run; 0 disables the deadline.",
    )
    parser.add_argument("--pi-source-jsonl", default="")
    parser.add_argument("--pi-state-db", default="")
    parser.add_argument("--pi-couchdb", action="store_true")
    parser.add_argument("--pi-limit", type=int, default=100)
    parser.add_argument(
        "--pi-scan-limit",
        type=int,
        default=10000,
        help="Upper bound on potentially selectable in-scope post-cursor "
        "session documents admitted per selection. When more such documents "
        "exist the selection is marked scan_truncated.",
    )
    parser.add_argument("--pi-cursor", default="")
    parser.add_argument("--pi-cursor-file", default="")
    parser.add_argument("--pi-fail-fast", action="store_true")
    parser.add_argument("--pi-excluded-hashes", default="")
    parser.add_argument(
        "--pi-session-hash",
        action="append",
        default=[],
        help="Positive allowlist (repeatable). Only these Pi session hashes are selected.",
    )
    parser.add_argument(
        "--pi-plan-session-hash",
        action="append",
        default=[],
        help="Plan session hash or transcript_session:<hex> doc ID (repeatable) to resolve via exact CouchDB _id lookup and chunk pre-filter.",
    )
    parser.add_argument(
        "--pi-plan-hashes-file",
        default="",
        help="Private file of plan hashes or JSON/JSONL rows to resolve (path and hashes never printed).",
    )
    parser.add_argument(
        "--pi-session-doc-id",
        action="append",
        default=[],
        help="Optional exact transcript_session:<hex> doc ID paired with --pi-session-hash when the _id suffix differs from session_id_hash.",
    )
    parser.add_argument(
        "--pi-resolve-plan-only",
        action="store_true",
        help="Read-only pre-dispatch resolution of plan targets to CouchDB session_id_hash with chunk existence pre-filter; prints count-only JSON summary.",
    )
    parser.add_argument(
        "--pi-resolved-targets-file",
        default="",
        help="Private output JSON path (mode 0600, never printed) for resolved targets from --pi-resolve-plan-only.",
    )
    parser.add_argument("--run-id", default="")
    parser.add_argument("--dry-run-select", action="store_true")
    parser.add_argument("--require-tool-evidence", action="store_true")
    parser.add_argument("--pi-owner", default="")
    parser.add_argument("--pg-dsn", default="")
    parser.add_argument("--neo4j-uri", default="")
    parser.add_argument("--neo4j-user", default="")
    parser.add_argument("--neo4j-password-env", default="LLM_BRAIN_NEO4J_PASSWORD")
    parser.add_argument("--pi-provider", default="")
    parser.add_argument("--pi-model", default="")
    from .pi_compact.correction_cli import (
        DEFAULT_BUDGET_BYTES,
        DEFAULT_EXTRACTOR_VERSION,
        DEFAULT_PROMPT_VERSION,
        DEFAULT_TTL_SECONDS,
    )
    from .pi_compact.couchdb_feed import (
        DEFAULT_ORDINAL_RETRY_LIMIT,
        normalize_ordinal_retry_limit,
    )

    parser.add_argument("--pi-budget-bytes", type=int, default=DEFAULT_BUDGET_BYTES)
    parser.add_argument("--pi-ttl-seconds", type=int, default=DEFAULT_TTL_SECONDS)
    parser.add_argument("--pi-extractor-version", default=DEFAULT_EXTRACTOR_VERSION)
    parser.add_argument("--pi-prompt-version", default=DEFAULT_PROMPT_VERSION)
    parser.add_argument(
        "--pi-ordinal-retry-limit",
        type=int,
        default=DEFAULT_ORDINAL_RETRY_LIMIT,
        help="Bounded retries from the last confirmed bookmark when a session hits an ordinal anomaly (0-10).",
    )
    parser.add_argument(
        "--pi-scan-index",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Stream Pi enumeration through the forced pi_scan_session Mango "
        "index in (pi_scan_project_key, pi_scan_session_key) cursor order "
        "(--no-pi-scan-index keeps the legacy full-scan path; default defers "
        "to PI_SCAN_INDEX_ENABLED). A missing index fails closed.",
    )
    parser.add_argument(
        "--pi-alldocs-enum",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Stream Pi enumeration through CouchDB _all_docs _id-range "
        "pagination (--no-pi-alldocs-enum disables it; default defers to "
        "PI_ALLDOCS_ENUM_ENABLED). Enumeration errors fail closed.",
    )
    parser.add_argument(
        "--pi-dead-letter-file",
        default="",
        help="Durable dead-letter ledger file recording retry_later "
        "quarantines (private ops artifact; never printed). Default empty "
        "disables the ledger; set an explicit persistent path to enable "
        "recording/reprocessing. Production retention location is a "
        "separate ops decision.",
    )
    parser.add_argument(
        "--pi-dead-letter-reprocess",
        action="store_true",
        help="Select only eligible dead-letter ledger entries for this run "
        "instead of the cursor scan (ignored with --dry-run-select).",
    )
    from .pi_compact.dead_letter import (
        DEFAULT_DEAD_LETTER_AUTO_MAX_ITEMS,
        DEFAULT_MAX_DEAD_LETTER_ATTEMPTS,
    )

    parser.add_argument(
        "--pi-dead-letter-max-attempts",
        type=int,
        default=DEFAULT_MAX_DEAD_LETTER_ATTEMPTS,
        help="Hard cap on dead-letter recording/reprocess attempts per "
        "session (1-10); exhausted entries stay unresolved.",
    )
    parser.add_argument(
        "--pi-dead-letter-auto",
        action="store_true",
        help="At run start, automatically reprocess up to "
        "--pi-dead-letter-auto-max-items eligible dead-letter entries "
        "(requires --pi-dead-letter-file; default off). Exhausted entries "
        "are never retried; newly exhausted entries emit one count-only "
        "log event and dead_letter_exhausted in the run summary.",
    )
    parser.add_argument(
        "--pi-dead-letter-auto-max-items",
        type=int,
        default=DEFAULT_DEAD_LETTER_AUTO_MAX_ITEMS,
        help="Maximum dead-letter entries attempted in one auto run "
        "(1-100, default 10); the per-session attempt cap still applies.",
    )
    args = parser.parse_args(argv)
    if args.pi_dead_letter_auto and not str(args.pi_dead_letter_file or "").strip():
        parser.error(
            "--pi-dead-letter-auto requires --pi-dead-letter-file "
            "(explicit persistent ledger path)"
        )
    has_plan_input = bool(
        args.pi_plan_session_hash or str(args.pi_plan_hashes_file or "").strip()
    )
    if str(args.pi_resolved_targets_file or "").strip() and not args.pi_resolve_plan_only:
        parser.error("--pi-resolved-targets-file requires --pi-resolve-plan-only")
    if args.pi_resolve_plan_only:
        if not args.pi_couchdb:
            parser.error("--pi-resolve-plan-only requires --pi-couchdb")
        if not has_plan_input:
            parser.error(
                "--pi-resolve-plan-only requires --pi-plan-session-hash or --pi-plan-hashes-file"
            )
    if has_plan_input and (args.pi_session_hash or args.pi_session_doc_id):
        parser.error(
            "--pi-plan-session-hash/--pi-plan-hashes-file cannot be combined with --pi-session-hash or --pi-session-doc-id"
        )
    if args.pi_session_doc_id and not args.pi_session_hash:
        parser.error("--pi-session-doc-id requires --pi-session-hash")
    if args.pi_couchdb:
        from .pi_compact.couchdb_backfill import run_couchdb_pi_backfill
        from .pi_compact.correction_cli import DEFAULT_OWNER, build_pi_runtime

        try:
            ordinal_retry_limit = normalize_ordinal_retry_limit(
                int(args.pi_ordinal_retry_limit)
            )
            if args.pi_dead_letter_file:
                # Fail closed on a corrupt ledger before any source/runtime
                # client is built or any selection runs.  Load errors are
                # generic (no path/hash) by contract.
                from .pi_compact.dead_letter import (
                    DeadLetterLedger,
                    normalize_dead_letter_auto_max_items,
                )

                normalize_dead_letter_auto_max_items(
                    int(args.pi_dead_letter_auto_max_items)
                )
                DeadLetterLedger.load(
                    str(args.pi_dead_letter_file),
                    max_attempts=int(args.pi_dead_letter_max_attempts),
                )
            source_store = _build_source_store(
                couchdb_url=str(args.couchdb_url),
                couchdb_db=str(args.couchdb_db),
                couchdb_user=str(args.couchdb_user),
                couchdb_password_env=str(args.couchdb_password_env),
                request_timeout_seconds=float(args.couchdb_request_timeout_sec),
            )
            excluded = _load_public_hashes(
                Path(args.pi_excluded_hashes) if args.pi_excluded_hashes else None
            )
            plan_hashes = (
                *args.pi_plan_session_hash,
                *_load_plan_target_hashes(
                    Path(args.pi_plan_hashes_file) if args.pi_plan_hashes_file else None
                ),
            )
            if args.pi_resolve_plan_only:
                from .pi_compact.couchdb_feed import resolve_pi_plan_targets

                resolution = resolve_pi_plan_targets(
                    source_store,
                    plan_hashes,
                    project=str(args.project or ""),
                    provider=str(args.provider or ""),
                    excluded_session_hashes=excluded,
                    check_chunks=True,
                    use_alldocs=args.pi_alldocs_enum,
                )
                if str(args.pi_resolved_targets_file or "").strip():
                    _write_pi_resolved_targets_file(
                        Path(args.pi_resolved_targets_file), resolution
                    )
                resolve_status = "ok" if resolution.targets else "no_work"
                resolve_report: dict[str, Any] = {
                    "schema_version": COUCHDB_GRAPH_PROJECTION_SCHEMA_VERSION,
                    "status": resolve_status,
                    "dry_run": True,
                    "mutation_performed": False,
                    "run_ref": public_safe_text(str(args.run_id or ""), max_chars=128),
                    "plan_resolution": resolution.public_summary(),
                    "raw_paths_printed": False,
                }
                if resolve_status == "no_work":
                    resolve_report["reason_code"] = "no_eligible_work"
                print(json.dumps(resolve_report, sort_keys=True))
                return 0
            allowlist = _normalize_sha256_hashes(args.pi_session_hash)
            session_doc_id_by_hash: dict[str, str] | None = None
            if args.pi_session_doc_id:
                from .pi_compact.couchdb_feed import (
                    PI_ALLDOCS_DOC_MISMATCH,
                    CouchFeedError,
                    _fetch_exact_session_document,
                )

                doc_ids = _normalize_session_doc_ids(args.pi_session_doc_id)
                if doc_ids:
                    if len(allowlist) == 1 and len(doc_ids) == 1:
                        session_doc_id_by_hash = {allowlist[0]: doc_ids[0]}
                    else:
                        mapped: dict[str, str] = {}
                        allowlist_set = set(allowlist)
                        for doc_id in doc_ids:
                            doc, _skip = _fetch_exact_session_document(source_store, doc_id)
                            if doc is None:
                                raise CouchFeedError(
                                    PI_ALLDOCS_DOC_MISMATCH,
                                    detail_kind="feed_alldocs_doc_id_mismatch",
                                    expected_count=1,
                                    actual_count=0,
                                )
                            resolved_hash = str(doc.get("session_id_hash") or "")
                            if resolved_hash not in allowlist_set:
                                raise CouchFeedError(
                                    PI_ALLDOCS_DOC_MISMATCH,
                                    detail_kind="feed_alldocs_doc_id_mismatch",
                                    expected_count=1,
                                    actual_count=0,
                                )
                            if resolved_hash in mapped and mapped[resolved_hash] != doc_id:
                                raise CouchFeedError(
                                    PI_ALLDOCS_DOC_MISMATCH,
                                    detail_kind="feed_alldocs_doc_id_mismatch",
                                    expected_count=1,
                                    actual_count=2,
                                )
                            mapped[resolved_hash] = doc_id
                        session_doc_id_by_hash = mapped
            cursor_file = Path(args.pi_cursor_file) if args.pi_cursor_file else None
            effective_cursor = str(args.pi_cursor or "").strip()
            if not effective_cursor and cursor_file is not None:
                effective_cursor = _read_pi_cursor_file(cursor_file)
            if args.dry_run_select:
                pi_report = run_couchdb_pi_backfill(
                    source_store=source_store,
                    pg=None,
                    store=None,
                    client=None,
                    project=str(args.project or ""),
                    provider=str(args.provider or ""),
                    limit=int(args.pi_limit),
                    cursor=effective_cursor,
                    excluded_session_hashes=excluded,
                    allowlist_session_hashes=allowlist,
                    plan_session_hashes=plan_hashes,
                    session_doc_id_by_hash=session_doc_id_by_hash,
                    require_tool_evidence=bool(args.require_tool_evidence),
                    scan_limit=int(args.pi_scan_limit),
                    run_id=str(args.run_id or ""),
                    dry_run_select=True,
                    ordinal_retry_limit=ordinal_retry_limit,
                    pi_scan_index=args.pi_scan_index,
                    pi_alldocs_enum=args.pi_alldocs_enum,
                    dead_letter_path=str(args.pi_dead_letter_file or ""),
                    dead_letter_max_attempts=int(args.pi_dead_letter_max_attempts),
                    dead_letter_auto=bool(args.pi_dead_letter_auto),
                    dead_letter_auto_max_items=int(
                        args.pi_dead_letter_auto_max_items
                    ),
                )
                _emit_pi_cursor_migration_warning(pi_report)
                print(json.dumps(pi_report, sort_keys=True))
                return 0 if pi_report.get("status") in ("ok", "already_running", "no_work") else 1
            pg, pi_store, client = build_pi_runtime(
                pg_dsn=str(args.pg_dsn),
                neo4j_uri=str(args.neo4j_uri),
                neo4j_user=str(args.neo4j_user),
                neo4j_password_env=str(args.neo4j_password_env),
                provider=str(args.pi_provider),
                model=str(args.pi_model),
            )
            pi_report = run_couchdb_pi_backfill(
                source_store=source_store,
                pg=pg,
                store=pi_store,
                client=client,
                project=str(args.project or ""),
                provider=str(args.provider or ""),
                limit=int(args.pi_limit),
                cursor=effective_cursor,
                excluded_session_hashes=excluded,
                allowlist_session_hashes=allowlist,
                plan_session_hashes=plan_hashes,
                session_doc_id_by_hash=session_doc_id_by_hash,
                require_tool_evidence=bool(args.require_tool_evidence),
                scan_limit=int(args.pi_scan_limit),
                run_id=str(args.run_id or ""),
                owner=_resolve_pi_owner(
                    str(args.pi_owner or ""),
                    str(args.run_id or ""),
                    default_owner=DEFAULT_OWNER,
                ),
                budget_bytes=int(args.pi_budget_bytes),
                ttl_seconds=int(args.pi_ttl_seconds),
                extractor_version=str(args.pi_extractor_version),
                prompt_version=str(args.pi_prompt_version),
                fail_fast=bool(args.pi_fail_fast),
                ordinal_retry_limit=ordinal_retry_limit,
                pi_scan_index=args.pi_scan_index,
                pi_alldocs_enum=args.pi_alldocs_enum,
                dead_letter_path=str(args.pi_dead_letter_file or ""),
                dead_letter_max_attempts=int(args.pi_dead_letter_max_attempts),
                dead_letter_reprocess=bool(args.pi_dead_letter_reprocess),
                dead_letter_auto=bool(args.pi_dead_letter_auto),
                dead_letter_auto_max_items=int(args.pi_dead_letter_auto_max_items),
            )
            if cursor_file is not None:
                scheduler = pi_report.get("scheduler") if isinstance(pi_report, Mapping) else {}
                next_cursor = str((scheduler or {}).get("next_cursor") or "").strip()
                cursor_advance = int((scheduler or {}).get("cursor_advance") or 0)
                if next_cursor and cursor_advance > 0:
                    _write_pi_cursor_file(cursor_file, next_cursor)
        except Exception as exc:
            diag = extract_safe_error_diagnostics(exc)
            error_report: dict[str, Any] = {
                "schema_version": COUCHDB_GRAPH_PROJECTION_SCHEMA_VERSION,
                "status": "failed",
                "error_class": diag["error_class"],
                "reason_code": diag["reason_code"],
                "message": "couchdb pi backfill failed",
                "raw_paths_printed": False,
            }
            top_frame = extract_safe_top_frame(exc)
            if top_frame:
                error_report["top_frame"] = top_frame
            for key in (
                "http_status",
                "error_code",
                "error_type",
                "error_param",
                "error_step",
                "detail_kind",
                "expected_count",
                "actual_count",
                "json_diag",
            ):
                if key in diag:
                    error_report[key] = diag[key]
            print(json.dumps(error_report, sort_keys=True), file=sys.stderr)
            return 1
        finally:
            close = getattr(getattr(pi_store, "_driver", None), "close", None) if "pi_store" in locals() else None
            if callable(close):
                close()
        _emit_pi_cursor_migration_warning(pi_report)
        print(json.dumps(pi_report, sort_keys=True))
        return 0 if pi_report.get("status") in ("ok", "already_running", "no_work") else 1

    if args.pi_source_jsonl or args.pi_state_db:
        try:
            pi_report = run_pi_backfill(
                pi_source_jsonl=(
                    Path(args.pi_source_jsonl) if args.pi_source_jsonl else None
                ),
                state_db_path=(Path(args.pi_state_db) if args.pi_state_db else None),
                ledger_path=Path(args.ledger),
                project=str(args.project or ""),
                owner=str(args.pi_owner or ""),
                budget_bytes=int(args.pi_budget_bytes),
                ttl_seconds=int(args.pi_ttl_seconds),
                extractor_version=str(args.pi_extractor_version),
                prompt_version=str(args.pi_prompt_version),
                runtime_dir=Path(args.runtime_dir) if args.runtime_dir else None,
                graph_required=bool(args.graph_required),
                pg_dsn=str(args.pg_dsn),
                neo4j_uri=str(args.neo4j_uri),
                neo4j_user=str(args.neo4j_user),
                neo4j_password_env=str(args.neo4j_password_env),
                provider=str(args.pi_provider),
                model=str(args.pi_model),
            )
        except Exception as exc:
            diag = extract_safe_error_diagnostics(exc)
            error_report: dict[str, Any] = {
                "schema_version": COUCHDB_GRAPH_PROJECTION_SCHEMA_VERSION,
                "status": "failed",
                "error_class": diag["error_class"],
                "reason_code": diag["reason_code"],
                "message": "couchdb graph projection failed",
                "raw_paths_printed": False,
            }
            print(json.dumps(error_report, sort_keys=True), file=sys.stderr)
            return 1
        print(json.dumps(pi_report, sort_keys=True))
        return 0 if pi_report.get("status") in ("ok", "already_running") else 1

    try:
        source_store = _build_source_store(
            couchdb_url=args.couchdb_url,
            couchdb_db=args.couchdb_db,
            couchdb_user=args.couchdb_user,
            couchdb_password_env=args.couchdb_password_env,
            request_timeout_seconds=float(args.couchdb_request_timeout_sec),
        )
        report = run_couchdb_projection(
            ledger_path=Path(args.ledger),
            source_store=source_store,
            limit=int(args.limit),
            project=str(args.project or ""),
            provider=str(args.provider or ""),
            enable_graph=bool(args.enable_graph),
            graph_required=bool(args.graph_required),
            extract_entities=(True if (args.extract_entities or args.reextract_entities) else None),
            reextract_entities=bool(args.reextract_entities),
            resume=not bool(args.no_resume),
            dead_letter_jsonl=Path(args.dead_letter_jsonl) if args.dead_letter_jsonl else None,
            progress_jsonl=Path(args.progress_jsonl) if args.progress_jsonl else None,
            report_every=int(args.report_every),
            max_projects=int(args.max_projects),
            runtime_dir=Path(args.runtime_dir) if args.runtime_dir else None,
            runtime_deadline_seconds=float(args.runtime_deadline_seconds),
        )
    except Exception as exc:
        diag = extract_safe_error_diagnostics(exc)
        error_report: dict[str, Any] = {
            "schema_version": COUCHDB_GRAPH_PROJECTION_SCHEMA_VERSION,
            "status": "failed",
            "error_class": diag["error_class"],
            "reason_code": diag["reason_code"],
            "message": "couchdb graph projection failed",
            "raw_paths_printed": False,
        }
        for key in ("http_status", "error_code", "error_type", "error_param", "error_step"):
            if key in diag:
                error_report[key] = diag[key]
        print(
            json.dumps(
                error_report,
                sort_keys=True,
            ),
            file=sys.stderr,
        )
        return 1

    print(json.dumps(report, sort_keys=True))
    # 실패/부분실패는 non-zero exit로 알린다. ok/already_running은 정상 종료.
    if report.get("status") in ("failed", "partial"):
        return 1
    return 0


def run_pi_backfill(
    *,
    pi_source_jsonl: Path | None = None,
    ledger_path: Path | None = None,
    project: str = "",
    owner: str = "",
    budget_bytes: int | None = None,
    ttl_seconds: int | None = None,
    extractor_version: str = "pi-window.v1",
    prompt_version: str = "pi-graph.v1",
    runtime_dir: Path | None = None,
    graph_required: bool = False,
    pg_dsn: str = "",
    neo4j_uri: str = "",
    neo4j_user: str = "",
    neo4j_password_env: str = "LLM_BRAIN_NEO4J_PASSWORD",
    provider: str = "",
    model: str = "",
    pg: Any = None,
    store: Any = None,
    client: Any = None,
    state_db: Any = None,
    state_db_path: Path | None = None,
) -> dict[str, Any]:
    """Projection CLI entry point backed by the canonical Pi window pipeline."""
    from .pi_compact.correction_cli import (
        DEFAULT_BUDGET_BYTES,
        DEFAULT_EXTRACTOR_VERSION,
        DEFAULT_OWNER,
        DEFAULT_PROMPT_VERSION,
        DEFAULT_TTL_SECONDS,
        PI_PIPELINE_SCHEMA_VERSION,
        PiPipelineError,
        _DSN_ENV_NAMES,
        _NEO4J_URI_ENV_NAMES,
        _pick_env,
        build_pi_runtime,
        iter_source_snapshots,
        iter_delivery_source_snapshots,
        load_source_snapshot,
        run_pi_window_pipeline,
    )

    budget_bytes = int(budget_bytes or DEFAULT_BUDGET_BYTES)
    ttl_seconds = int(ttl_seconds or DEFAULT_TTL_SECONDS)
    extractor_version = str(extractor_version or DEFAULT_EXTRACTOR_VERSION)
    prompt_version = str(prompt_version or DEFAULT_PROMPT_VERSION)
    if graph_required and pg is None and store is None:
        if not (
            _pick_env(os.environ, _DSN_ENV_NAMES)
            and _pick_env(os.environ, _NEO4J_URI_ENV_NAMES)
        ):
            raise PiPipelineError("pi graph backend is not configured")

    lock_handle, locked_report = _acquire_runtime_lock(runtime_dir)
    if locked_report is not None:
        return locked_report

    started = time.monotonic()
    run_id = "run:" + hashlib.sha256(
        f"{time.time_ns()}:{os.getpid()}".encode("utf-8")
    ).hexdigest()
    progress_path = runtime_dir / "pi-backfill-progress.jsonl" if runtime_dir else None
    sessions: list[dict[str, Any]] = []
    try:
        if pi_source_jsonl is not None:
            snapshots = iter_source_snapshots(pi_source_jsonl)
            delivery_gaps: tuple[str, ...] = ()
        else:
            if state_db is None:
                if state_db_path is None:
                    raise PiPipelineError("pi delivery state db is not configured")
                from agent_knowledge.rag_ingress.state_db import RAGIngressStateDB

                state_db = RAGIngressStateDB(state_db_path, read_only=True)
            snapshots, delivery_gaps = iter_delivery_source_snapshots(
                state_db, project=project
            )
            sessions.extend(
                {"status": "gap", "reason_code": reason} for reason in delivery_gaps
            )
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
        )
        _write_jsonl(
            progress_path,
            {
                "event": "start",
                "run_ref": _project_ref(run_id),
                "selected": len(snapshots) + len(delivery_gaps),
                "project_ref": _project_ref(project),
                "started_at": _utc_now_iso(),
            },
        )
        for snapshot in snapshots:
            try:
                load_source_snapshot(snapshot)
            except Exception as exc:
                sessions.append(
                    {"status": "gap", "reason_code": str(type(exc).__name__)}
                )
                continue
            snapshot_project = str(snapshot.get("project") or "")
            effective_project = str(project or snapshot_project or "")
            if not effective_project or (
                project and snapshot_project and snapshot_project != project
            ):
                sessions.append({"status": "gap", "reason_code": "pi_source_project_mismatch"})
                continue
            sessions.append(
                run_pi_window_pipeline(
                    pg=pg,
                    store=store,
                    client=client,
                    snapshot=snapshot,
                    project=effective_project,
                    owner=owner or DEFAULT_OWNER,
                    extractor_version=extractor_version,
                    prompt_version=prompt_version,
                    budget_bytes=budget_bytes,
                    ttl_seconds=ttl_seconds,
                )
            )
        _write_jsonl(
            progress_path,
            {
                "event": "complete",
                "run_ref": _project_ref(run_id),
                "sessions": len(sessions),
                "completed_at": _utc_now_iso(),
            },
        )
    finally:
        if lock_handle is not None:
            _release_runtime_lock(lock_handle)

    return aggregate_pi_run_report(sessions).to_dict(
        schema_version=COUCHDB_GRAPH_PROJECTION_SCHEMA_VERSION,
        projection_schema_version=PROJECTION_SCHEMA_VERSION,
        pi_schema_version=PI_PIPELINE_SCHEMA_VERSION,
        run_ref=_project_ref(run_id),
        project=project,
        project_ref=_project_ref(project),
        provider=provider,
        source_lane=("delivery_state_db" if pi_source_jsonl is None else "jsonl"),
        runtime_lock_enabled=runtime_dir is not None,
        elapsed_ms=int((time.monotonic() - started) * 1000),
    )

def run_couchdb_projection(
    *,
    ledger_path: Path,
    source_store: CouchDBSourceStore,
    limit: int,
    project: str = "",
    provider: str = "",
    enable_graph: bool,
    graph_required: bool,
    extract_entities: bool | None = None,
    reextract_entities: bool = False,
    resume: bool = True,
    dead_letter_jsonl: Path | None = None,
    progress_jsonl: Path | None = None,
    report_every: int = 25,
    max_projects: int = 0,
    graph_adapter: Any | None = None,
    runtime_dir: Path | None = None,
    runtime_deadline_seconds: float | None = None,
) -> dict[str, Any]:
    # Required graph modes fail here, before runtime lock, ledger, cursor,
    # dead-letter, or any projection/claim mutation. Disabled keeps Null's
    # skipped_disabled; best-effort enable is an honest Unavailable failure.
    graph = graph_adapter or build_graph_adapter_from_env(
        environ=_graph_environ(extract_entities=extract_entities, reextract_entities=reextract_entities),
        enable_flag=True if enable_graph else None,
        required_flag=bool(graph_required),
    )
    lock_handle, locked_report = _acquire_runtime_lock(runtime_dir)
    if locked_report is not None:
        return locked_report
    deadline_seconds = (
        _projection_deadline_seconds()
        if runtime_deadline_seconds is None
        else float(runtime_deadline_seconds)
    )
    deadline_state = _start_projection_deadline(deadline_seconds)
    # lock 획득 직후부터 전체를 try/finally로 감싸 Ledger/store/adapter/selection
    # 구성 중 예외가 나도 lock file handle release를 보장한다.
    progress_started = False
    run_id = ""
    try:
        ledger = Ledger(ledger_path)
        artifact_store = LedgerSessionMemoryArtifactStore(ledger)
        projection_state_store = LedgerGraphProjectionStateStore(ledger)
        # The adapter's force flag is the second authority for "re-extract" (the
        # adapter reads it from LLM_BRAIN_GRAPH_FORCE_REEXTRACT_ENTITIES). If only
        # that channel is set, the CLI must not still classify already-projected
        # sessions as resumed.
        effective_reextract = bool(reextract_entities) or bool(
            getattr(graph, "_force_reextract_entities", False)
        )
        worker = GraphProjectionWorker(graph, projection_state_store=projection_state_store)
        target_level = (
            EXTRACTION_LEVEL_ENTITY
            if bool(getattr(graph, "_extract_entities", False))
            else EXTRACTION_LEVEL_EPISODIC
        )
        cursor_scope_ref = _scheduler_cursor_scope_ref(
            project=project,
            provider=provider,
            extraction_level=target_level,
            resume=resume,
            include_current=effective_reextract,
        )
        cursor_offset = _read_scheduler_cursor(
            runtime_dir,
            scope_ref=cursor_scope_ref,
        )
        selection = _select_sessions_bounded(
            source_store,
            project=project,
            provider=provider,
            limit=limit,
            projection_state_store=projection_state_store if resume else None,
            extraction_level=target_level if resume else None,
            include_current=effective_reextract,
            cursor_offset=cursor_offset,
        )
        effective_cursor_offset = (
            cursor_offset % selection.eligible_count if selection.eligible_count else 0
        )
        sessions = selection.sessions
        total_available = selection.source_count
        report_every = max(1, int(report_every))
        max_projects = max(0, int(max_projects))

        durations: list[int] = []
        by_provider: Counter[str] = Counter()
        by_project: Counter[str] = Counter()
        failure_reasons: Counter[str] = Counter()
        failure_params: Counter[str] = Counter()
        failure_steps: Counter[str] = Counter()
        projected = duplicates = failed = skipped_resumed = skipped_disabled = 0
        skipped_inconsistent = 0
        skipped_deferred = 0
        processed = 0
        stopped_after_max_projects = False
        started = time.monotonic()
        started_at = _utc_now_iso()
        run_id = "run:" + hashlib.sha256(
            f"{time.time_ns()}:{os.getpid()}".encode("utf-8")
        ).hexdigest()

        for unresolved_session in selection.unresolved:
            _write_dead_letter(
                dead_letter_jsonl,
                session=unresolved_session,
                run_id=run_id,
                reason_code=str(unresolved_session.get(SELECTION_ERROR_FIELD) or ""),
                stage="select",
            )

        _write_jsonl(
            progress_jsonl,
            {
                "event": "start",
                "run_id": run_id,
                "selected": len(sessions),
                "total_available": total_available,
                "unresolved_sessions": selection.unresolved_count,
                "limit": int(limit),
                "project_set": bool(project),
                "project_ref": _project_ref(project),
                "provider": provider,
                "target_extraction_level": target_level,
                "started_at": started_at,
            },
        )
        progress_started = True

        for index, session in enumerate(sessions, start=1):
            if deadline_state is not None and deadline_state[2]:
                raise GraphProjectionDeadlineExceeded()
            processed = index
            deferred_reason = str(session.get(SELECTION_DEFERRED_FIELD) or "")
            if deferred_reason:
                skipped_deferred += 1
                status = "skipped_deferred"
                reason = deferred_reason
                continue
            item_started = time.monotonic()
            session_project = str(session.get("project") or "")
            session_provider = str(session.get("provider") or "")
            session_id_hash = str(session.get("session_id_hash") or "")
            by_project[session_project] += 1
            by_provider[session_provider] += 1
            status = "unknown"
            reason = ""
            error_meta: dict[str, Any] = {}
            try:
                episode = session_episode_from_couchdb_source(
                    session_id_hash=session_id_hash,
                    source_store=source_store,
                    artifact_store=artifact_store,
                    extractor_version="couchdb-graph-project.1",
                )
                _write_jsonl(
                    progress_jsonl,
                    {
                        "event": "lock_heartbeat",
                        "run_id": run_id,
                        "index": index,
                        "phase": "before_llm",
                    },
                )
                if resume and not effective_reextract:
                    episode_source_hash = str(episode.payload.get("source_hash") or "")
                    if projection_state_store.has_projected_source_hash(
                        session_project,
                        episode.natural_id,
                        episode_source_hash,
                        extraction_level=target_level,
                        entity_type="Session",
                        include_source_invalid=target_level != EXTRACTION_LEVEL_ENTITY,
                    ):
                        skipped_resumed += 1
                        status = "skipped_resumed"
                    else:
                        status, reason, error_meta, p, d, sd, f = _project_one_with_diagnostics(
                            worker, episode
                        )
                        projected += p
                        duplicates += d
                        skipped_disabled += sd
                        failed += f

                else:
                    status, reason, error_meta, p, d, sd, f = _project_one_with_diagnostics(
                        worker, episode
                    )
                    projected += p
                    duplicates += d
                    skipped_disabled += sd
                    failed += f
                _write_jsonl(
                    progress_jsonl,
                    {
                        "event": "lock_heartbeat",
                        "run_id": run_id,
                        "index": index,
                        "phase": "after_llm",
                    },
                )
                if deadline_state is not None and deadline_state[2]:
                    raise GraphProjectionDeadlineExceeded()
                if reason:
                    failure_reasons[reason] += 1
                    if error_meta.get("error_param"):
                        failure_params[str(error_meta["error_param"])] += 1
                    if error_meta.get("error_step"):
                        failure_steps[str(error_meta["error_step"])] += 1
                    _write_dead_letter(
                        dead_letter_jsonl,
                        session=session,
                        run_id=run_id,
                        reason_code=reason,
                        stage="project",
                        diagnostics=error_meta,
                    )
            except GraphProjectionDeadlineExceeded:
                raise
            except InconsistentHermesProjectScope:
                # Deterministic source-scope conflict: retrying cannot succeed,
                # so count it separately instead of failing/dead-lettering, and
                # pin the current source revision as source_invalid so resume and
                # the status CLI stop treating it as backlog until the source
                # changes.
                skipped_inconsistent += 1
                status = "skipped_inconsistent"
                reason = INCONSISTENT_HERMES_PROJECT_SCOPE
                _mark_session_source_invalid(
                    projection_state_store,
                    session=session,
                    source_store=source_store,
                    reason=reason,
                )
            except Exception as exc:
                diag = extract_safe_error_diagnostics(exc)
                failed += 1
                status = "failed"
                reason = str(diag["reason_code"])
                error_meta = {
                    key: diag[key]
                    for key in ("error_class", "http_status", "error_code", "error_type", "error_param", "error_step")
                    if key in diag
                }
                failure_reasons[reason] += 1
                if error_meta.get("error_param"):
                    failure_params[str(error_meta["error_param"])] += 1
                if error_meta.get("error_step"):
                    failure_steps[str(error_meta["error_step"])] += 1
                _write_dead_letter(
                    dead_letter_jsonl,
                    session=session,
                    run_id=run_id,
                    reason_code=reason,
                    stage="materialize_or_project",
                    diagnostics=error_meta,
                )
            elapsed_ms = int((time.monotonic() - item_started) * 1000)
            durations.append(elapsed_ms)
            if (
                index == 1
                or index % report_every == 0
                or status in ("failed", "skipped_inconsistent")
                or index == len(sessions)
            ):
                progress_payload: dict[str, Any] = {
                    "event": "progress",
                    "run_id": run_id,
                    "index": index,
                    "selected": len(sessions),
                    "status": status,
                    "reason_code": reason,
                    "elapsed_ms": elapsed_ms,
                    "project_ref": _project_ref(session_project),
                    "provider": session_provider,
                    "projected": projected,
                    "duplicates": duplicates,
                    "failed": failed,
                    "skipped_resumed": skipped_resumed,
                    "skipped_disabled": skipped_disabled,
                    "skipped_inconsistent": skipped_inconsistent,
                    "skipped_deferred": skipped_deferred,
                }
                for key in ("error_class", "http_status", "error_code", "error_type", "error_param", "error_step"):
                    if key in error_meta:
                        progress_payload[key] = error_meta[key]
                _write_jsonl(progress_jsonl, progress_payload)
            if max_projects and (projected + duplicates) >= max_projects:
                stopped_after_max_projects = True
                break

        if deadline_state is not None and deadline_state[2]:
            raise GraphProjectionDeadlineExceeded()
        elapsed_total_ms = int((time.monotonic() - started) * 1000)
        attempted = processed
        status = (
            "ok" if failed == 0 and skipped_deferred == 0
            else ("partial" if projected or duplicates or skipped_resumed or skipped_deferred else "failed")
        )
        if status == "ok" and selection.unresolved_count:
            # Healthy sessions were processed, but excluded sessions still need attention.
            status = "partial"
        removed_from_pending = (
            0
            if effective_reextract
            else min(attempted, projected + duplicates + skipped_resumed)
        )
        cursor_advance = max(0, attempted - removed_from_pending)
        next_cursor_offset = effective_cursor_offset + cursor_advance
        _write_scheduler_cursor(
            runtime_dir,
            scope_ref=cursor_scope_ref,
            offset=next_cursor_offset,
        )
        _write_jsonl(
            progress_jsonl,
            {
                "event": "complete",
                "run_id": run_id,
                "status": status,
                "selected": len(sessions),
                "attempted": attempted,
                "projected": projected,
                "duplicates": duplicates,
                "failed": failed,
                "skipped_resumed": skipped_resumed,
                "skipped_disabled": skipped_disabled,
                "skipped_inconsistent": skipped_inconsistent,
                "skipped_deferred": skipped_deferred,
                "elapsed_total_ms": elapsed_total_ms,
                "project_set": bool(project),
                "project_ref": _project_ref(project),
                "provider": provider,
                "target_extraction_level": target_level,
                "started_at": started_at,
                "completed_at": _utc_now_iso(),
            },
        )
        return {
            "schema_version": COUCHDB_GRAPH_PROJECTION_SCHEMA_VERSION,
            "projection_schema_version": PROJECTION_SCHEMA_VERSION,
            "status": status,
            # The runtime status command exposes the same one-way reference.
            # Keep the raw progress run id private while allowing an activation
            # guard to bind its postcheck to this exact projection execution.
            "run_ref": _project_ref(run_id),
            "canonical_counts": {
                "source_sessions": total_available,
                "eligible_sessions": selection.eligible_count,
                "selected_sessions": len(sessions),
            },
            "filters": {
                "project_set": bool(project),
                "project_ref": _project_ref(project),
                "provider": provider,
            },
            "selection": {
                "unresolved_sessions": selection.unresolved_count,
                "unresolved_dead_lettered": len(selection.unresolved),
                "unresolved_reasons": dict(selection.unresolved_reasons),
            },
            "limit": int(limit),
            "truncated": bool(
                selection.eligible_count > len(sessions)
                or stopped_after_max_projects
            ),
            "graph_enabled": bool(enable_graph),
            "target_extraction_level": target_level,
            "runtime_lock": {
                "enabled": runtime_dir is not None,
                "acquired": runtime_dir is not None,
            },
            "scheduler": {
                "persistent_cursor_enabled": runtime_dir is not None,
                "scope_ref": cursor_scope_ref,
                "cursor_offset": effective_cursor_offset,
                "cursor_advance": cursor_advance,
            },
            "projection": {
                "attempted": attempted,
                "projected": projected,
                "duplicates": duplicates,
                "skipped_resumed": skipped_resumed,
                "skipped_disabled": skipped_disabled,
                "skipped_inconsistent": skipped_inconsistent,
                "failed": failed,
                "failure_rate": (failed / attempted) if attempted else 0.0,
                "failure_reasons": dict(sorted(failure_reasons.items())),
                "failure_params": dict(sorted(failure_params.items())),
                "failure_steps": dict(sorted(failure_steps.items())),
                "stopped_after_max_projects": stopped_after_max_projects,
            },
            "metrics": {
                "avg_ms": int(sum(durations) / len(durations)) if durations else 0,
                "p95_ms": _p95(durations),
                "elapsed_total_ms": elapsed_total_ms,
            },
            "by_provider": dict(sorted(by_provider.items())),
            "project_count": len(by_project),
            "raw_paths_printed": False,
        }
    except Exception as exc:
        diag = extract_safe_error_diagnostics(exc)
        failed_payload: dict[str, Any] = {
            "event": "failed",
            "status": "failed",
            "reason_code": str(diag["reason_code"]),
            "after_start": progress_started,
            "raw_paths_printed": False,
        }
        if progress_started and run_id:
            failed_payload["run_id"] = run_id
        try:
            _write_jsonl(progress_jsonl, failed_payload)
        except OSError:
            pass
        raise
    finally:
        _stop_projection_deadline(deadline_state)
        if lock_handle is not None:
            _release_runtime_lock(lock_handle)


def _acquire_runtime_lock(runtime_dir: Path | None) -> tuple[Any | None, dict[str, Any] | None]:
    if runtime_dir is None:
        return None, None
    import fcntl

    runtime_dir.mkdir(parents=True, exist_ok=True)
    lock_handle = (runtime_dir / "graph-project.lock").open("a+", encoding="utf-8")
    try:
        fcntl.flock(lock_handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        lock_handle.close()
        return None, {
            "schema_version": COUCHDB_GRAPH_PROJECTION_SCHEMA_VERSION,
            "projection_schema_version": PROJECTION_SCHEMA_VERSION,
            "status": "already_running",
            "runtime_lock": {
                "enabled": True,
                "acquired": False,
            },
            "mutation_performed": False,
            "raw_paths_printed": False,
        }
    return lock_handle, None


def _release_runtime_lock(lock_handle: Any) -> None:
    import fcntl

    try:
        fcntl.flock(lock_handle.fileno(), fcntl.LOCK_UN)
    finally:
        lock_handle.close()


def _scheduler_cursor_scope_ref(
    *,
    project: str,
    provider: str,
    extraction_level: str,
    resume: bool,
    include_current: bool,
) -> str:
    payload = json.dumps(
        {
            "extraction_level": extraction_level,
            "include_current": bool(include_current),
            "project": project,
            "provider": provider,
            "resume": bool(resume),
        },
        sort_keys=True,
        separators=(",", ":"),
    )
    return "sha256:" + hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _read_scheduler_cursor(runtime_dir: Path | None, *, scope_ref: str) -> int:
    if runtime_dir is None:
        return 0
    path = runtime_dir / "graph-projection-cursor.json"
    if not path.exists():
        return 0
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ValueError("graph scheduler cursor is invalid") from exc
    if not isinstance(payload, dict) or payload.get("schema_version") != GRAPH_PROJECTION_CURSOR_SCHEMA_VERSION:
        raise ValueError("graph scheduler cursor is invalid")
    scopes = payload.get("scopes")
    if not isinstance(scopes, dict):
        raise ValueError("graph scheduler cursor is invalid")
    entry = scopes.get(scope_ref)
    if entry is None:
        return 0
    if not isinstance(entry, dict):
        raise ValueError("graph scheduler cursor is invalid")
    offset = entry.get("offset")
    if isinstance(offset, bool) or not isinstance(offset, int) or offset < 0:
        raise ValueError("graph scheduler cursor is invalid")
    return offset


def _write_scheduler_cursor(
    runtime_dir: Path | None,
    *,
    scope_ref: str,
    offset: int,
) -> None:
    if runtime_dir is None:
        return
    path = runtime_dir / "graph-projection-cursor.json"
    if path.exists():
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise ValueError("graph scheduler cursor is invalid") from exc
        if not isinstance(payload, dict) or payload.get("schema_version") != GRAPH_PROJECTION_CURSOR_SCHEMA_VERSION:
            raise ValueError("graph scheduler cursor is invalid")
        scopes = payload.get("scopes")
        if not isinstance(scopes, dict):
            raise ValueError("graph scheduler cursor is invalid")
    else:
        payload = {
            "schema_version": GRAPH_PROJECTION_CURSOR_SCHEMA_VERSION,
            "scopes": {},
        }
        scopes = payload["scopes"]
    scopes[scope_ref] = {"offset": max(0, int(offset))}
    temporary = runtime_dir / f".graph-projection-cursor.{os.getpid()}.tmp"
    temporary.write_text(json.dumps(payload, sort_keys=True) + "\n", encoding="utf-8")
    temporary.chmod(0o600)
    temporary.replace(path)


def _resolve_pi_owner(
    pi_owner: str,
    run_id: str,
    *,
    default_owner: str = "neurons-pi-worker",
) -> str:
    explicit = str(pi_owner or "").strip()
    if explicit:
        return explicit
    safe_run = public_safe_text(str(run_id or "").strip(), max_chars=96)
    if safe_run:
        return f"{default_owner}:{safe_run}"
    return default_owner


def _normalize_sha256_hashes(values: list[str] | tuple[str, ...]) -> tuple[str, ...]:
    normalized: list[str] = []
    for value in values:
        text = str(value or "").strip()
        if not text:
            continue
        if re.fullmatch(r"sha256:[0-9a-f]{64}", text) is None:
            raise ValueError("pi session hash must be sha256:<64hex>")
        normalized.append(text)
    return tuple(dict.fromkeys(normalized))


def _normalize_session_doc_ids(values: list[str] | tuple[str, ...]) -> tuple[str, ...]:
    normalized: list[str] = []
    for value in values:
        text = str(value or "").strip()
        if not text:
            continue
        if re.fullmatch(r"transcript_session:[0-9a-f]{64}", text) is None:
            raise ValueError("pi session doc id must be transcript_session:<64hex>")
        normalized.append(text)
    return tuple(dict.fromkeys(normalized))


def _extract_plan_row_hash(item: Any) -> str:
    if isinstance(item, str):
        return item.strip() or "<invalid>"
    if isinstance(item, Mapping):
        for key in ("session_doc_id", "plan_hash", "session_id_hash", "_id"):
            raw = item.get(key)
            if isinstance(raw, str) and raw.strip():
                return raw.strip()
        return "<invalid>"
    return "<invalid>"


def _load_plan_target_hashes(path: Path | None) -> tuple[str, ...]:
    if path is None:
        return ()
    try:
        text = path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError):
        raise ValueError("pi plan hashes file read failed") from None
    stripped = text.strip()
    if not stripped:
        return ()
    if stripped.startswith(("[", "{")):
        try:
            parsed = json.loads(stripped)
        except json.JSONDecodeError:
            parsed = None
        if isinstance(parsed, list):
            return tuple(_extract_plan_row_hash(item) for item in parsed)
        if isinstance(parsed, Mapping):
            for key in ("entries", "sessions", "targets"):
                if key in parsed:
                    container = parsed[key]
                    if isinstance(container, list):
                        return tuple(_extract_plan_row_hash(item) for item in container)
                    return ("<invalid>",)
            return (_extract_plan_row_hash(parsed),)
    values: list[str] = []
    for line in text.splitlines():
        value = line.strip()
        if not value or value.startswith("#"):
            continue
        if value.startswith("{"):
            try:
                obj = json.loads(value)
            except json.JSONDecodeError:
                values.append("<invalid>")
            else:
                values.append(_extract_plan_row_hash(obj))
        else:
            values.append(value)
    return tuple(values)


def _write_pi_resolved_targets_file(path: Path, resolution: Any) -> None:
    from .pi_compact.couchdb_feed import PI_PLAN_RESOLVED_TARGETS_SCHEMA_VERSION

    payload = {
        "schema_version": PI_PLAN_RESOLVED_TARGETS_SCHEMA_VERSION,
        "summary": resolution.public_summary(),
        "targets": [
            {
                "session_id_hash": target.session_id_hash,
                "session_doc_id": target.session_doc_id,
                "project": target.project,
                "provider": target.provider,
                "identity_remapped": target.identity_remapped,
                "job_args": list(target.job_args()),
            }
            for target in resolution.targets
        ],
    }
    tmp_name = ""
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=path.parent, delete=False
        ) as handle:
            tmp_name = handle.name
            os.chmod(tmp_name, 0o600)
            handle.write(json.dumps(payload, sort_keys=True, indent=2) + "\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.chmod(tmp_name, 0o600)
        os.replace(tmp_name, path)
    except OSError:
        if tmp_name:
            try:
                os.unlink(tmp_name)
            except OSError:
                pass
        raise ValueError("pi resolved targets file write failed") from None


def _load_public_hashes(path: Path | None) -> tuple[str, ...]:
    if path is None:
        return ()
    values: list[str] = []
    for line in path.read_text(encoding="utf-8").splitlines():
        value = line.strip()
        if value and not value.startswith("#"):
            values.append(value)
    return tuple(values)


def _build_source_store(
    *,
    couchdb_url: str,
    couchdb_db: str,
    couchdb_user: str,
    couchdb_password_env: str,
    couchdb_password: str | None = None,
    request_timeout_seconds: float = DEFAULT_COUCHDB_REQUEST_TIMEOUT_SECONDS,
) -> CouchDBHttpSourceStore:
    if not couchdb_url:
        raise ValueError("COUCHDB_URL is required")
    if (
        isinstance(request_timeout_seconds, bool)
        or not isinstance(request_timeout_seconds, (int, float))
        or not math.isfinite(float(request_timeout_seconds))
        or float(request_timeout_seconds) <= 0
    ):
        raise ValueError("request_timeout_seconds must be a positive finite number")
    password = (
        os.environ.get(couchdb_password_env, "")
        if couchdb_password is None
        else str(couchdb_password)
    )
    return CouchDBHttpSourceStore(
        base_url=couchdb_url,
        db=couchdb_db,
        auth_header=_auth_header(couchdb_user, password),
        request_timeout_seconds=float(request_timeout_seconds),
    )


def _auth_header(user: str, password: str) -> str:
    if not user:
        return ""
    token = base64.b64encode(f"{user}:{password}".encode("utf-8")).decode("ascii")
    return f"Basic {token}"


def _graph_environ(*, extract_entities: bool | None, reextract_entities: bool) -> dict[str, str]:
    graph_environ = dict(os.environ)
    for key, default in (
        ("LLM_BRAIN_GRAPH_PRIMARY_ATTEMPT_TIMEOUT_SECONDS", DEFAULT_GRAPH_LLM_ATTEMPT_TIMEOUT_SECONDS),
        ("LLM_BRAIN_GRAPH_FALLBACK_ATTEMPT_TIMEOUT_SECONDS", DEFAULT_GRAPH_LLM_ATTEMPT_TIMEOUT_SECONDS),
        ("LLM_BRAIN_GRAPH_WRITE_TIMEOUT_SECONDS", DEFAULT_GRAPH_LLM_WRITE_TIMEOUT_SECONDS),
    ):
        if not str(graph_environ.get(key, "") or "").strip():
            graph_environ[key] = str(default)
    if extract_entities is not None:
        graph_environ["LLM_BRAIN_GRAPH_EXTRACT_ENTITIES"] = "true" if extract_entities else "false"
    if reextract_entities:
        graph_environ["LLM_BRAIN_GRAPH_EXTRACT_ENTITIES"] = "true"
        graph_environ["LLM_BRAIN_GRAPH_FORCE_REEXTRACT_ENTITIES"] = "true"
    return graph_environ


def _snapshot_projected_source_state(
    projection_state_store,
    *,
    project: str = "",
    extraction_level: str | None = None,
):
    """Compatibility accessor for projection-state stores.

    Alternate store implementations (including fake/test stores) may only
    implement the per-session ``has_projected_source_hash`` path. In that case
    there is no bulk snapshot to cache, so return ``None`` and let callers use
    the existing per-session currentness checks. Stores that accept a
    project/extraction-level scope are queried with that scope so selection
    does not load unrelated projection history; legacy no-arg snapshots keep
    working unchanged.
    """
    snapshot = getattr(projection_state_store, "snapshot_projected_source_state", None)
    if not callable(snapshot):
        return None
    try:
        parameters = inspect.signature(snapshot).parameters
    except (TypeError, ValueError):
        return snapshot()
    accepts_kwargs = any(
        parameter.kind is inspect.Parameter.VAR_KEYWORD
        for parameter in parameters.values()
    )
    scope_kwargs: dict[str, Any] = {}
    if accepts_kwargs or "project" in parameters:
        scope_kwargs["project"] = project or None
    if accepts_kwargs or "extraction_level" in parameters:
        scope_kwargs["extraction_level"] = extraction_level
    if scope_kwargs:
        return snapshot(**scope_kwargs)
    return snapshot()

def _select_sessions(
    source_store: CouchDBSourceStore,
    *,
    project: str,
    provider: str,
    limit: int,
    projection_state_store: LedgerGraphProjectionStateStore | None = None,
    extraction_level: str | None = None,
    include_current: bool = False,
) -> list[dict[str, Any]]:
    return _select_sessions_bounded(
        source_store,
        project=project,
        provider=provider,
        limit=limit,
        projection_state_store=projection_state_store,
        extraction_level=extraction_level,
        include_current=include_current,
    ).sessions


def _select_sessions_bounded(
    source_store: CouchDBSourceStore,
    *,
    project: str,
    provider: str,
    limit: int,
    projection_state_store: LedgerGraphProjectionStateStore | None = None,
    extraction_level: str | None = None,
    include_current: bool = False,
    cursor_offset: int = 0,
) -> _SessionSelection:
    """Select a bounded fair window without retaining source or projection history.

    Two bounded CouchDB passes are used because project fairness depends on the
    current-projection count for every selected project. Only per-project counts,
    the bounded result window, and one source page are retained in memory.
    """
    requested = int(limit)
    selection_limit = (
        min(requested, MAX_GRAPH_SELECTION_SIZE)
        if requested > 0
        else MAX_GRAPH_SELECTION_SIZE
    )

    _legacy_selector: dict[str, str] = {}
    if project:
        _legacy_selector["project"] = project
    if provider:
        _legacy_selector["provider"] = provider
    for _attempt in range(GRAPH_SELECTION_SNAPSHOT_ATTEMPTS):
        # Re-collect bulk snapshots per attempt so a retry never reuses
        # hashes collected for a superseded snapshot.
        _active_hashes, _invalid_active = iter_active_source_hashes(source_store)
        _legacy_hashes = iter_legacy_source_hashes(
            source_store, selector=_legacy_selector or None
        )
        # Pass-local projection snapshot: re-read so a concurrent projection
        # state change between pass 1 and pass 2 shows up in the digest and
        # triggers the bounded retry instead of being masked by a stale cache.
        _projected_state = (
            _snapshot_projected_source_state(
                projection_state_store,
                project=project,
                extraction_level=extraction_level,
            )
            if projection_state_store is not None and extraction_level is not None
            else None
        )
        project_counts: dict[str, dict[str, int]] = {}

        source_count = 0
        first_digest = hashlib.sha256()

        unresolved_count = 0
        for session in _iter_session_revisions(
            source_store,
            project=project,
            provider=provider,
            active_hashes=_active_hashes,
            invalid_active=_invalid_active,
            legacy_hashes=_legacy_hashes,
            projected_state=_projected_state,
        ):
            source_count += 1
            _validate_legacy_hash_for_currentness(
                session,
                source_store=source_store,
                projection_state_store=projection_state_store,
                extraction_level=extraction_level,
                projected_state=_projected_state,
            )
            if session.get(SELECTION_ERROR_FIELD):
                unresolved_count += 1
                _update_selection_digest(first_digest, session, is_current=False)
                continue
            is_current = _session_projection_is_current(
                session,
                projection_state_store=projection_state_store,
                extraction_level=extraction_level,
                projected_state=_projected_state,
            )
            session_project = str(session.get("project") or "")
            counts = project_counts.setdefault(session_project, {"pending": 0, "current": 0})
            counts["current" if is_current else "pending"] += 1
            _update_selection_digest(first_digest, session, is_current=is_current)
            if len(project_counts) > MAX_GRAPH_SELECTION_PROJECTS:
                raise _selection_value_error(
                    "graph selection exceeds the project-scope bound",
                    reason_code="graph_selection_project_scope_exceeded",
                )

        project_order = sorted(
            project_counts,
            key=lambda value: (project_counts[value]["current"], value),
        )
        pending_counts = {
            name: values["pending"] for name, values in project_counts.items()
        }
        current_counts = {
            name: values["current"] for name, values in project_counts.items()
        }
        pending_total = sum(pending_counts.values())
        current_total = sum(current_counts.values()) if include_current else 0
        eligible_count = pending_total + current_total
        normalized_offset = max(0, int(cursor_offset)) % eligible_count if eligible_count else 0

        pending_order = [name for name in project_order if pending_counts[name] > 0]
        current_order = [name for name in project_order if current_counts[name] > 0]
        pending_positions = {name: index for index, name in enumerate(pending_order)}
        current_positions = {name: index for index, name in enumerate(current_order)}
        pending_ordinals: Counter[str] = Counter()
        current_ordinals: Counter[str] = Counter()
        observed_counts: dict[str, dict[str, int]] = {}
        second_digest = hashlib.sha256()
        observed_source_count = 0
        observed_unresolved_count = 0
        unresolved_reasons: Counter[str] = Counter()
        unresolved: list[dict[str, Any]] = []
        selected_by_slot: dict[int, dict[str, Any]] = {}
        selected_session_ids: set[str] = set()
        snapshot_drifted = False
        duplicate_slot_collision = False
        # Re-snapshot projection state for pass 2 so a concurrent change is
        # not masked by the pass-1 cache.
        _projected_state = (
            _snapshot_projected_source_state(
                projection_state_store,
                project=project,
                extraction_level=extraction_level,
            )
            if projection_state_store is not None and extraction_level is not None
            else None
        )

        for session in _iter_session_revisions(
            source_store,
            project=project,
            provider=provider,
            active_hashes=_active_hashes,
            invalid_active=_invalid_active,
            legacy_hashes=_legacy_hashes,
            projected_state=_projected_state,
        ):
            observed_source_count += 1
            _validate_legacy_hash_for_currentness(
                session,
                source_store=source_store,
                projection_state_store=projection_state_store,
                extraction_level=extraction_level,
                projected_state=_projected_state,
            )
            if session.get(SELECTION_ERROR_FIELD):
                observed_unresolved_count += 1
                unresolved_reasons[str(session.get(SELECTION_ERROR_FIELD))] += 1
                if len(unresolved) < MAX_GRAPH_SELECTION_SIZE:
                    unresolved.append(session)
                _update_selection_digest(second_digest, session, is_current=False)
                continue
            is_current = _session_projection_is_current(
                session,
                projection_state_store=projection_state_store,
                extraction_level=extraction_level,
                projected_state=_projected_state,
            )
            _update_selection_digest(second_digest, session, is_current=is_current)
            session_project = str(session.get("project") or "")
            lane = "current" if is_current else "pending"
            counts = observed_counts.setdefault(session_project, {"pending": 0, "current": 0})
            counts[lane] += 1

            if lane == "current" and not include_current:
                continue
            lane_counts = current_counts if lane == "current" else pending_counts
            lane_order = current_order if lane == "current" else pending_order
            positions = current_positions if lane == "current" else pending_positions
            ordinals = current_ordinals if lane == "current" else pending_ordinals
            ordinal = ordinals[session_project]
            if session_project not in positions or ordinal >= lane_counts.get(session_project, 0):
                # A session or project arrived between pass 1 and pass 2: mark the
                # snapshot drifted so the bounded retry runs instead of raising a
                # spurious KeyError or modulo wrap-around slot collision.
                snapshot_drifted = True
                break
            ordinals[session_project] += 1
            rank = _round_robin_rank(
                ordinal,
                session_project,
                project_order=lane_order,
                project_positions=positions,
                project_counts=lane_counts,
            )
            absolute_rank = rank + (pending_total if lane == "current" else 0)
            slot = (absolute_rank - normalized_offset) % eligible_count if eligible_count else 0
            if slot < selection_limit:
                sid_value = str(session.get("session_id_hash") or "")
                if slot in selected_by_slot or (sid_value and sid_value in selected_session_ids):
                    # A drifted ordering can collide before the digest comparison proves
                    # drift. Retry first; only a collision in matching snapshots is a
                    # duplicate source identity.
                    duplicate_slot_collision = True
                    continue
                selected_by_slot[slot] = session
                if sid_value:
                    selected_session_ids.add(sid_value)

        if (
            snapshot_drifted
            or source_count != observed_source_count
            or unresolved_count != observed_unresolved_count
            or project_counts != observed_counts
            or first_digest.digest() != second_digest.digest()
        ):
            continue

        if duplicate_slot_collision:
            raise _selection_value_error(
                "graph selection source contains duplicate session identity",
                reason_code="graph_selection_duplicate_session",
            )
        selected = [selected_by_slot[index] for index in sorted(selected_by_slot)]
        return _SessionSelection(
            sessions=selected,
            source_count=source_count,
            eligible_count=eligible_count,
            pending_count=pending_total,
            unresolved_count=observed_unresolved_count,
            unresolved_reasons=dict(sorted(unresolved_reasons.items())),
            unresolved=unresolved,
        )

    raise _selection_value_error(
        "graph source changed during bounded selection; retry the projection",
        reason_code="graph_source_snapshot_changed",
    )


def _selection_value_error(message: str, *, reason_code: str) -> ValueError:
    exc = ValueError(message)
    exc.reason_code = reason_code  # type: ignore[attr-defined]
    return exc


_SOURCE_SESSION_DISCOVERY_FIELDS = [
    "_id",
    "session_id_hash",
    "project",
    "provider",
    "source_snapshot_schema_version",
    "current_source_scope",
    "supersedes_source_document_hash",
]


def _iter_authoritative_source_sessions(
    sessions: Any,
    *,
    project: str,
    provider: str,
):
    """Yield source session rows while filtering immutable snapshot copies.

    - Generic revision snapshots (``source_snapshot_schema_version`` without
      ``current_source_scope``) are staging copies and are skipped.
    - Corrective ``current_source`` copies are yielded at most once per
      ``session_id_hash`` and only when no canonical session row exists for
      that session.
    - Duplicate canonical session rows are preserved so the downstream
      ``graph_selection_duplicate_session`` guard still trips on genuine
      canonical duplication.
    """
    seen_canonical_sids: set[str] = set()
    deferred_current_by_sid: dict[str, dict[str, Any]] = {}
    for source_session in sessions:
        session_id_hash = str(source_session.get("session_id_hash") or "")
        if not session_id_hash:
            continue
        is_current_copy = _is_current_source_copy(source_session)
        if _is_revision_snapshot_copy(source_session) and not is_current_copy:
            continue
        session_project = str(source_session.get("project") or "")
        session_provider = str(source_session.get("provider") or "")
        if project and session_project != project:
            continue
        if provider and session_provider != provider:
            continue
        if is_current_copy:
            deferred_current_by_sid.setdefault(session_id_hash, dict(source_session))
            continue
        seen_canonical_sids.add(session_id_hash)
        yield source_session
    for session_id_hash, current_copy in deferred_current_by_sid.items():
        if session_id_hash not in seen_canonical_sids:
            yield current_copy


def _iter_session_revisions(
    source_store: CouchDBSourceStore,
    *,
    project: str,
    provider: str,
    active_hashes: dict[str, str] | None = None,
    invalid_active: set[str] | None = None,
    legacy_hashes: dict[str, str] | None = None,
    projected_state: tuple[set[tuple[str, str, str, str]], set[tuple[str, str, str]]] | None = None,
):
    if active_hashes is None or invalid_active is None:
        active_hashes, invalid_active = iter_active_source_hashes(source_store)
    if legacy_hashes is None:
        legacy_selector: dict[str, str] = {}
        if project:
            legacy_selector["project"] = project
        if provider:
            legacy_selector["provider"] = provider
        legacy_hashes = iter_legacy_source_hashes(
            source_store, selector=legacy_selector or None
        )

    probe_done = [False]
    probe_attempts = [0]
    # Probe the first session passing the project/provider filter for snapshot
    # churn; picking from unfiltered active_hashes could name a session the
    # filter drops and leave the pass without a probe. If the candidate
    # exceeds the currentness read cap, defer it and probe the next
    # filter-passing session instead of treating it as corrupted.
    probe_session = None

    for source_session in _iter_authoritative_source_sessions(
        source_store.iter_by_type(
            SourceDocType.TRANSCRIPT_SESSION,
            fields=_SOURCE_SESSION_DISCOVERY_FIELDS,
            page_size=GRAPH_SELECTION_PAGE_SIZE,
        ),
        project=project,
        provider=provider,
    ):
        session_id_hash = str(source_session.get("session_id_hash") or "")
        session = dict(source_session)
        # One drift-fenced resolution per pass detects global snapshot churn;
        # the remaining sessions use the bulk precomputed hashes.
        try:
            if (
                not probe_done[0]
                and probe_attempts[0] < GRAPH_SELECTION_MAX_PROBE_ATTEMPTS
                and (session_id_hash == probe_session or probe_session is None)
            ):
                probe_attempts[0] += 1
                try:
                    session["source_hash"] = session_source_revision_from_couchdb_source(
                        session_id_hash=session_id_hash,
                        source_store=source_store,
                    )
                    probe_done[0] = True
                except SourceRevisionCurrentnessLimitError as exc:
                    session["source_hash"] = ""
                    session[SELECTION_DEFERRED_FIELD] = _selection_error_code(exc)
                    probe_session = None
            elif session_id_hash in invalid_active:
                # A broken active control record must not be silently treated
                # as a legacy session; the full resolver fails closed.
                session["source_hash"] = session_source_revision_from_couchdb_source(
                    session_id_hash=session_id_hash,
                    source_store=source_store,
                )
            else:
                legacy_hash = legacy_hashes.get(session_id_hash)
                if legacy_hash:
                    # Projection-only batch hashes cannot prove body integrity.
                    # Keep them for ordering but require fail-closed validation
                    # before they may suppress a session as already current.
                    session["source_hash"] = legacy_hash
                    session[SELECTION_LEGACY_HASH_FIELD] = True
                else:
                    session["source_hash"] = session_source_revision_from_couchdb_source(
                        session_id_hash=session_id_hash,
                        source_store=source_store,
                    )
        except SourceRevisionSnapshotChangedError:
            # Global database churn is a batch-level retry, not a per-session fault.
            raise
        except SourceRevisionCurrentnessLimitError as exc:
            # A currentness read/page cap means the session remains pending; it
            # must not be dead-lettered as a corrupted source.
            session["source_hash"] = ""
            session[SELECTION_DEFERRED_FIELD] = _selection_error_code(exc)
        except SourceRevisionResolutionError as exc:
            # A genuinely invalid source is excluded and dead-lettered.
            session["source_hash"] = ""
            session[SELECTION_ERROR_FIELD] = _selection_error_code(exc)
        yield session


def _selection_error_code(exc: SourceRevisionResolutionError) -> str:
    reason_code = str(getattr(exc, "reason_code", "") or "")
    return reason_code or type(exc).__name__


def _session_projection_is_current(
    session: dict[str, Any],
    *,
    projection_state_store: LedgerGraphProjectionStateStore | None,
    extraction_level: str | None,
    projected_state: tuple[set[tuple[str, str, str, str]], set[tuple[str, str, str]]] | None = None,
) -> bool:
    source_hash = str(session.get("source_hash") or "")
    if (
        not source_hash
        or projection_state_store is None
        or extraction_level is None
    ):
        return False
    if projected_state is not None:
        project = str(session.get("project") or "")
        natural_id = _session_natural_id(str(session.get("session_id_hash") or ""))
        level = str(extraction_level)
        exact, invalid = projected_state
        if (project, natural_id, source_hash, level) in exact:
            return True
        if level != EXTRACTION_LEVEL_ENTITY and (project, natural_id, source_hash) in invalid:
            return True
        return False
    return projection_state_store.has_projected_source_hash(
        str(session.get("project") or ""),
        _session_natural_id(str(session.get("session_id_hash") or "")),
        source_hash,
        extraction_level=extraction_level,
        entity_type="Session",
        include_source_invalid=extraction_level != EXTRACTION_LEVEL_ENTITY,
    )


def _update_selection_digest(digest: Any, session: dict[str, Any], *, is_current: bool) -> None:
    payload = json.dumps(
        [
            str(session.get("_id") or ""),
            str(session.get("project") or ""),
            str(session.get("provider") or ""),
            str(session.get("session_id_hash") or ""),
            str(session.get("source_hash") or ""),
            bool(is_current),
            str(session.get(SELECTION_ERROR_FIELD) or ""),
            str(session.get(SELECTION_DEFERRED_FIELD) or ""),
            bool(session.get(SELECTION_LEGACY_HASH_FIELD) or False),
        ],
        ensure_ascii=False,
        separators=(",", ":"),
    )
    digest.update(payload.encode("utf-8"))
    digest.update(b"\n")
def _validate_legacy_hash_for_currentness(
    session: dict[str, Any],
    *,
    source_store: CouchDBSourceStore,
    projection_state_store: LedgerGraphProjectionStateStore | None,
    extraction_level: str | None,
    projected_state: tuple[set[tuple[str, str, str, str]], set[tuple[str, str, str]]] | None = None,
) -> None:
    """Re-hash a projection-only hash only when it would suppress a session."""
    if not session.get(SELECTION_LEGACY_HASH_FIELD):
        return
    if not _session_projection_is_current(
        session,
        projection_state_store=projection_state_store,
        extraction_level=extraction_level,
        projected_state=projected_state,
    ):
        return
    session_id_hash = str(session.get("session_id_hash") or "")
    try:
        verified = resolve_active_source_revision(
            session_id_hash=session_id_hash,
            store=source_store,
            max_member_docs=MAX_GRAPH_SELECTION_SIZE,
            deadline_monotonic=time.monotonic() + 30.0,
        )
    except (SourceRevisionDeferredBudget, SourceRevisionCurrentnessLimitError) as exc:
        session["source_hash"] = ""
        session[SELECTION_DEFERRED_FIELD] = _selection_error_code(exc)
        session.pop(SELECTION_LEGACY_HASH_FIELD, None)
        return
    except SourceRevisionResolutionError as exc:
        session["source_hash"] = ""
        session[SELECTION_ERROR_FIELD] = _selection_error_code(exc)
        session.pop(SELECTION_LEGACY_HASH_FIELD, None)
        return
    session["source_hash"] = verified.source_hash
    session.pop(SELECTION_LEGACY_HASH_FIELD, None)


def _round_robin_rank(
    ordinal: int,
    session_project: str,
    *,
    project_order: list[str],
    project_positions: dict[str, int],
    project_counts: dict[str, int],
) -> int:
    """Return a candidate's rank in a fair interleave using O(projects) state."""
    position = project_positions[session_project]
    completed_rounds = sum(min(ordinal, project_counts[name]) for name in project_order)
    earlier_in_round = sum(
        1
        for name in project_order
        if project_positions[name] < position and project_counts[name] > ordinal
    )
    return completed_rounds + earlier_in_round


def _session_natural_id(session_id_hash: str) -> str:
    return str(session_id_hash or "").replace(":", "_")


def _mark_session_source_invalid(
    projection_state_store: LedgerGraphProjectionStateStore,
    *,
    session: dict[str, Any],
    source_store: CouchDBSourceStore,
    reason: str,
) -> None:
    session_id_hash = str(session.get("session_id_hash") or "")
    source_hash = str(session.get("source_hash") or "")
    if not source_hash and session_id_hash:
        source_hash = session_source_revision_from_couchdb_source(
            session_id_hash=session_id_hash,
            source_store=source_store,
        )
    projection_state_store.mark_source_invalid(
        project=str(session.get("project") or ""),
        natural_id=_session_natural_id(session_id_hash),
        source_hash=source_hash,
        reason=reason,
    )


def _project_one_with_diagnostics(
    worker: GraphProjectionWorker, episode: Any
) -> tuple[str, str, dict[str, Any], int, int, int, int]:
    report = worker.project_episodes([episode], resume_projected_ids=set())
    if report.failed:
        first_failure = report.failures[0] if report.failures else {}
        diag_meta = {
            key: first_failure[key]
            for key in ("error_class", "http_status", "error_code", "error_type", "error_param", "error_step")
            if key in first_failure
        }
        return (
            "failed",
            str(first_failure.get("reason_code") or "projection_failed"),
            diag_meta,
            int(report.projected),
            int(report.duplicates),
            int(report.skipped_disabled),
            int(report.failed),
        )
    # graph disabled면 upsert가 일어나지 않으므로 projected/duplicates가 0이다.
    # 이를 "duplicate"로 오보고하지 않고 skipped_disabled로 정확히 분류한다.
    if report.skipped_disabled:
        return (
            "skipped_disabled",
            "",
            {},
            int(report.projected),
            int(report.duplicates),
            int(report.skipped_disabled),
            0,
        )
    return (
        "projected" if report.projected else "duplicate",
        "",
        {},
        int(report.projected),
        int(report.duplicates),
        0,
        0,
    )


def _write_dead_letter(
    path: Path | None,
    *,
    session: dict[str, Any],
    run_id: str = "",
    reason_code: str,
    stage: str,
    diagnostics: dict[str, Any] | None = None,
) -> None:
    payload: dict[str, Any] = {
        "session_id_hash": str(session.get("session_id_hash") or ""),
        "run_id": run_id,
        "project_ref": _project_ref(str(session.get("project") or "")),
        "provider": str(session.get("provider") or ""),
        "reason_code": reason_code,
        "stage": stage,
    }
    if diagnostics:
        for key in ("error_class", "http_status", "error_code", "error_type", "error_param", "error_step"):
            if key in diagnostics:
                payload[key] = diagnostics[key]
    _write_jsonl(path, payload)


def _write_jsonl(path: Path | None, payload: dict[str, Any]) -> None:
    if path is None:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(payload, sort_keys=True) + "\n")


def _p95(values: list[int]) -> int:
    if not values:
        return 0
    ordered = sorted(values)
    index = max(0, math.ceil(len(ordered) * 0.95) - 1)
    return int(ordered[index])


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def _project_ref(project: str) -> str:
    value = str(project or "")
    if not value:
        return ""
    return "sha256:" + hashlib.sha256(value.encode("utf-8")).hexdigest()[:12]
