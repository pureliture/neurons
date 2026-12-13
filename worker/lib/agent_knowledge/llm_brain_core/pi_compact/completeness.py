"""Independent set-based completeness verifier for CouchDB -> PG -> Neo4j Pi runs.

This module never counts ``retry_later`` or ``pg_only`` sessions as complete,
never relies on count equality alone, never prints individual session hashes or
document IDs, and never relies on ``update_seq`` as a snapshot guarantee.
"""

from __future__ import annotations

import argparse
from collections.abc import Iterable, Mapping
import json
import os
from pathlib import Path
import sys
from typing import Any

from ...couchdb_source.source_revision import (
    SourceRevisionResolutionError,
    resolve_active_source_revision,
)
from ...postgres_store.pgvector_store import PgVectorStore
from ...public_safe_util import SHA256_RE, extract_safe_error_diagnostics
from .correction_cli import (
    DEFAULT_EXTRACTOR_VERSION,
    DEFAULT_PROMPT_VERSION,
    PiPgAuthorityAdapter,
    PiPipelineError,
    _DSN_ENV_NAMES,
    _NEO4J_URI_ENV_NAMES,
    _pick_env,
    hash_payload_text,
)
from .dead_letter import (
    DEAD_LETTER_STATE_EXHAUSTED,
    DEAD_LETTER_STATE_RESOLVED,
    DeadLetterLedger,
)
from .models import stable_pi_version_key
from .neo4j_store import PiNeo4jStore

PI_COMPLETENESS_SCHEMA_VERSION = "neuron_pi_completeness.v1"


def _normalize_hash_set(values: Iterable[str] | None) -> tuple[set[str], int]:
    valid: set[str] = set()
    invalid_count = 0
    for raw in values or ():
        token = str(raw or "").strip()
        if not token:
            continue
        if SHA256_RE.fullmatch(token):
            valid.add(token)
        else:
            invalid_count += 1
    return valid, invalid_count


def _read_identifier_file(path_text: str) -> list[str]:
    text = str(path_text or "").strip()
    if not text:
        return []
    path = Path(text)
    return [line.strip() for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]


def verify_pi_completeness(
    *,
    project: str,
    target_session_hashes: Iterable[str],
    pg: Any,
    store: Any,
    extractor_version: str = DEFAULT_EXTRACTOR_VERSION,
    prompt_version: str = DEFAULT_PROMPT_VERSION,
    source_store: Any = None,
    require_timeline: bool = True,
    expected_doc_ids: Iterable[str] | None = None,
    observed_doc_ids: Iterable[str] | None = None,
    retry_later_session_hashes: Iterable[str] = (),
    failed_session_hashes: Iterable[str] = (),
    dead_letter_entries: Iterable[Any] | DeadLetterLedger | None = None,
) -> dict[str, Any]:
    """Independently cross-check PG/Neo4j/document identifier sets against target allowlist.

    ``dead_letter_entries`` (entries, mappings, plain hashes, or a whole
    ``DeadLetterLedger``) is reconciled against the target set: unresolved
    ledger sessions inside the target count as unresolved ``retry_later``
    even when PG/Neo4j claim promotion, resolved entries do not, and an
    explicit ``retry_later_session_hashes`` input that disagrees with the
    ledger inside the target is a mismatch (incomplete).
    """

    project_name = str(project or "").strip()
    if not project_name:
        raise ValueError("project is required")

    target_set, invalid_target_count = _normalize_hash_set(target_session_hashes)
    retry_later_set, invalid_retry_later_count = _normalize_hash_set(
        retry_later_session_hashes
    )
    failed_set, invalid_failed_count = _normalize_hash_set(failed_session_hashes)

    ledger_unresolved_set: set[str] = set()
    ledger_resolved_set: set[str] = set()
    ledger_exhausted_set: set[str] = set()
    invalid_dead_letter_count = 0
    dead_letter_supplied = dead_letter_entries is not None
    if dead_letter_supplied:
        ledger_items: Iterable[Any]
        if isinstance(dead_letter_entries, DeadLetterLedger):
            ledger_items = dead_letter_entries.entries()
        else:
            ledger_items = dead_letter_entries  # type: ignore[assignment]
        for entry in ledger_items or ():
            if isinstance(entry, Mapping):
                token = str(entry.get("session_id_hash") or "")
                entry_state = str(entry.get("state") or "")
            elif isinstance(entry, str):
                token = entry
                entry_state = ""
            else:
                token = str(getattr(entry, "session_id_hash", "") or "")
                entry_state = str(getattr(entry, "state", "") or "")
            if not SHA256_RE.fullmatch(token):
                invalid_dead_letter_count += 1
                continue
            if entry_state == DEAD_LETTER_STATE_RESOLVED:
                ledger_resolved_set.add(token)
            elif entry_state in ("", "quarantined", DEAD_LETTER_STATE_EXHAUSTED):
                ledger_unresolved_set.add(token)
                if entry_state == DEAD_LETTER_STATE_EXHAUSTED:
                    ledger_exhausted_set.add(token)
            else:
                # Unknown ledger state: fail closed as unresolved.
                invalid_dead_letter_count += 1
                ledger_unresolved_set.add(token)

    version_key = stable_pi_version_key(extractor_version, prompt_version)
    registry = pg.read_pi_version_snapshot(project_name)
    active_version_key = str(getattr(registry, "active_version_key", "") or "")
    generation = int(getattr(registry, "generation", 0) or 0)
    if active_version_key != version_key or generation < 1:
        raise PiPipelineError("pi active version unavailable for completeness check")

    pg_summary: Mapping[str, Mapping[str, Any]] = (
        pg.summarize_pi_session_completeness(
            project_name,
            version_key=version_key,
            generation=generation,
        )
        or {}
    )
    neo4j_summary: Mapping[str, Mapping[str, Any]] = (
        store.summarize_pi_session_completeness(
            project_name,
            version_key=version_key,
            generation=generation,
        )
        or {}
    )

    pg_present_set: set[str] = set()
    pg_promoted_set: set[str] = set()
    pg_unpromoted_set: set[str] = set()
    pg_inflight_set: set[str] = set()
    for sid, row in pg_summary.items():
        if not SHA256_RE.fullmatch(str(sid)):
            continue
        committed_ops = int(row.get("committed_ops", 0) or 0)
        promoted_ops = int(row.get("promoted_ops", 0) or 0)
        unpromoted_ops = int(row.get("unpromoted_ops", 0) or 0)
        inflight_actions = int(row.get("inflight_actions", 0) or 0)
        if committed_ops > 0 or promoted_ops > 0 or unpromoted_ops > 0 or inflight_actions > 0:
            pg_present_set.add(sid)
        if promoted_ops > 0 and unpromoted_ops == 0 and inflight_actions == 0:
            pg_promoted_set.add(sid)
        if unpromoted_ops > 0:
            pg_unpromoted_set.add(sid)
        if inflight_actions > 0:
            pg_inflight_set.add(sid)

    neo4j_op_promoted_set: set[str] = set()
    neo4j_timeline_promoted_set: set[str] = set()
    neo4j_staged_only_set: set[str] = set()
    for sid, row in neo4j_summary.items():
        if not SHA256_RE.fullmatch(str(sid)):
            continue
        promoted_ops = int(row.get("promoted_ops", 0) or 0)
        staged_ops = int(row.get("staged_ops", 0) or 0)
        timeline_promoted = bool(row.get("timeline_promoted", False))
        if promoted_ops > 0 and staged_ops == 0:
            neo4j_op_promoted_set.add(sid)
        if timeline_promoted:
            neo4j_timeline_promoted_set.add(sid)
        if staged_ops > 0 and promoted_ops == 0:
            neo4j_staged_only_set.add(sid)

    neo4j_complete_set = (
        neo4j_op_promoted_set & neo4j_timeline_promoted_set
        if require_timeline
        else neo4j_op_promoted_set
    )

    source_missing_sessions: set[str] = set()
    source_hash_mismatch_sessions: set[str] = set()
    source_checked_sessions = 0
    source_doc_ids_set: set[str] = set()
    if source_store is not None:
        for sid in sorted(target_set):
            try:
                resolved = resolve_active_source_revision(
                    session_id_hash=sid, store=source_store
                )
            except (SourceRevisionResolutionError, ValueError, KeyError, TypeError):
                source_missing_sessions.add(sid)
                continue
            if not getattr(resolved, "sessions", ()) and not getattr(
                resolved, "conversation_chunks", ()
            ):
                source_missing_sessions.add(sid)
                continue
            source_checked_sessions += 1
            for doc in (
                *getattr(resolved, "sessions", ()),
                *getattr(resolved, "conversation_chunks", ()),
                *getattr(resolved, "tool_evidence_bundles", ()),
            ):
                doc_id = str(doc.get("_id") or "")
                if doc_id:
                    source_doc_ids_set.add(doc_id)
            if require_timeline:
                tl_hash = str(
                    (neo4j_summary.get(sid) or {}).get("timeline_source_hash") or ""
                )
                resolved_hash = str(getattr(resolved, "source_hash", "") or "")
                if tl_hash and resolved_hash and tl_hash != resolved_hash:
                    source_hash_mismatch_sessions.add(sid)

    exp_docs_input = expected_doc_ids
    if exp_docs_input is None and source_store is not None and observed_doc_ids is not None:
        exp_docs_input = source_doc_ids_set
    doc_check_enabled = exp_docs_input is not None or observed_doc_ids is not None
    expected_doc_count = 0
    observed_doc_count = 0
    matched_doc_count = 0
    missing_doc_count = 0
    extra_doc_count = 0
    if doc_check_enabled:
        exp_docs = {
            str(value).strip() for value in (exp_docs_input or ()) if str(value or "").strip()
        }
        obs_docs = {
            str(value).strip() for value in (observed_doc_ids or ()) if str(value or "").strip()
        }
        expected_doc_count = len(exp_docs)
        observed_doc_count = len(obs_docs)
        matched_doc_count = len(exp_docs & obs_docs)
        missing_doc_count = len(exp_docs - obs_docs)
        extra_doc_count = len(obs_docs - exp_docs)

    graph_promoted_complete_set = (
        (target_set & pg_promoted_set & neo4j_complete_set)
        - retry_later_set
        - ledger_unresolved_set
        - failed_set
        - source_hash_mismatch_sessions
    )
    pg_only_set = (target_set & pg_present_set) - graph_promoted_complete_set
    neo4j_any_promoted_or_timeline = neo4j_op_promoted_set | neo4j_timeline_promoted_set
    neo4j_only_orphan_set = (target_set & neo4j_any_promoted_or_timeline) - pg_present_set
    missing_from_pg_set = target_set - pg_present_set
    missing_from_neo4j_set = target_set - neo4j_complete_set
    missing_from_both_set = target_set - (pg_present_set | neo4j_any_promoted_or_timeline)
    extra_in_pg_set = pg_present_set - target_set
    extra_in_neo4j_set = neo4j_any_promoted_or_timeline - target_set
    unresolved_sessions_set = target_set - graph_promoted_complete_set

    effective_retry_later_count = (
        len(retry_later_set | (ledger_unresolved_set & target_set))
        + invalid_retry_later_count
        + invalid_dead_letter_count
    )
    effective_failed_count = len(failed_set) + invalid_failed_count
    dead_letter_ledger_mismatch = bool(
        dead_letter_supplied
        and len(retry_later_set) > 0
        and (ledger_unresolved_set & target_set)
        != (retry_later_set & target_set)
    )

    reasons: list[str] = []
    if len(target_set) == 0:
        reasons.append("target_allowlist_empty")
    if invalid_target_count > 0:
        reasons.append("target_allowlist_invalid_hash")
    if len(pg_only_set) > 0:
        reasons.append("pg_only_sessions_remain")
    if len(neo4j_only_orphan_set) > 0:
        reasons.append("neo4j_only_orphan_sessions")
    if len(missing_from_pg_set) > 0:
        reasons.append("missing_from_pg")
    if len(missing_from_neo4j_set) > 0:
        reasons.append("missing_from_neo4j")
    if effective_retry_later_count > 0:
        reasons.append("retry_later_sessions_remain")
    if len(ledger_unresolved_set & target_set) > 0:
        reasons.append("dead_letter_sessions_remain")
    if invalid_dead_letter_count > 0:
        reasons.append("dead_letter_ledger_invalid")
    if dead_letter_ledger_mismatch:
        reasons.append("dead_letter_ledger_mismatch")
    if effective_failed_count > 0:
        reasons.append("failed_sessions_remain")
    if len(source_missing_sessions) > 0:
        reasons.append("source_sessions_missing")
    if len(source_hash_mismatch_sessions) > 0:
        reasons.append("source_hash_mismatch")
    if doc_check_enabled and missing_doc_count > 0:
        reasons.append("document_ids_missing")
    if doc_check_enabled and extra_doc_count > 0:
        reasons.append("document_ids_extra")

    complete = (
        len(target_set) > 0
        and invalid_target_count == 0
        and len(unresolved_sessions_set) == 0
        and len(pg_only_set) == 0
        and len(neo4j_only_orphan_set) == 0
        and effective_retry_later_count == 0
        and invalid_dead_letter_count == 0
        and not dead_letter_ledger_mismatch
        and len(ledger_unresolved_set & target_set) == 0
        and effective_failed_count == 0
        and len(source_missing_sessions) == 0
        and len(source_hash_mismatch_sessions) == 0
        and (not doc_check_enabled or (missing_doc_count == 0 and extra_doc_count == 0))
    )
    if complete:
        status = "complete"
    elif len(target_set) == 0:
        status = "failed"
    else:
        status = "partial"

    report: dict[str, Any] = {
        "schema_version": PI_COMPLETENESS_SCHEMA_VERSION,
        "status": status,
        "complete": complete,
        "project_ref": hash_payload_text(project_name),
        "version_key": version_key,
        "generation": generation,
        "require_timeline": bool(require_timeline),
        "mutation_performed": False,
        "individual_hashes_printed": False,
        "raw_paths_printed": False,
        "counts": {
            "target_sessions": len(target_set),
            "invalid_target_entries": invalid_target_count,
            "graph_promoted_complete": len(graph_promoted_complete_set),
            "pg_only": len(pg_only_set),
            "pg_present": len(target_set & pg_present_set),
            "pg_unpromoted": len(target_set & pg_unpromoted_set),
            "pg_inflight": len(target_set & pg_inflight_set),
            "neo4j_only_orphan": len(neo4j_only_orphan_set),
            "neo4j_op_promoted": len(target_set & neo4j_op_promoted_set),
            "neo4j_timeline_promoted": len(target_set & neo4j_timeline_promoted_set),
            "neo4j_staged_only": len(target_set & neo4j_staged_only_set),
            "missing_from_pg": len(missing_from_pg_set),
            "missing_from_neo4j": len(missing_from_neo4j_set),
            "missing_from_both": len(missing_from_both_set),
            "extra_in_pg": len(extra_in_pg_set),
            "extra_in_neo4j": len(extra_in_neo4j_set),
            "retry_later": effective_retry_later_count,
            "dead_letter_unresolved": len(ledger_unresolved_set & target_set),
            "dead_letter_unresolved_outside_target": len(
                ledger_unresolved_set - target_set
            ),
            "dead_letter_resolved": len(ledger_resolved_set & target_set),
            "dead_letter_exhausted": len(ledger_exhausted_set & target_set),
            "invalid_dead_letter_entries": invalid_dead_letter_count,
            "unresolved_failed": effective_failed_count,
            "unresolved_total": len(unresolved_sessions_set),
            "source_checked_sessions": source_checked_sessions,
            "source_missing_sessions": len(source_missing_sessions),
            "source_hash_mismatch_sessions": len(source_hash_mismatch_sessions),
        },
        "reason_codes": reasons,
    }
    if doc_check_enabled:
        report["document_sets"] = {
            "expected_count": expected_doc_count,
            "observed_count": observed_doc_count,
            "matched_count": matched_doc_count,
            "missing_count": missing_doc_count,
            "extra_count": extra_doc_count,
        }
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="neuron-knowledge pi-completeness-verify")
    parser.add_argument("--project", required=True)
    parser.add_argument("--allowlist-file", default="")
    parser.add_argument("--session-hash", action="append", default=[])
    parser.add_argument("--expected-doc-ids-file", default="")
    parser.add_argument("--observed-doc-ids-file", default="")
    parser.add_argument("--retry-later-file", default="")
    parser.add_argument("--dead-letter-file", default="")
    parser.add_argument("--failed-file", default="")
    parser.add_argument("--pg-dsn", default="")
    parser.add_argument("--neo4j-uri", default="")
    parser.add_argument("--neo4j-user", default="")
    parser.add_argument("--neo4j-password-env", default="LLM_BRAIN_NEO4J_PASSWORD")
    parser.add_argument("--pi-extractor-version", default=DEFAULT_EXTRACTOR_VERSION)
    parser.add_argument("--pi-prompt-version", default=DEFAULT_PROMPT_VERSION)
    parser.add_argument("--no-require-timeline", action="store_true")
    args = parser.parse_args(argv)

    store: PiNeo4jStore | None = None
    try:
        dsn = str(args.pg_dsn or "").strip() or _pick_env(os.environ, _DSN_ENV_NAMES)
        if not dsn:
            raise PiPipelineError("pi pg dsn is not configured")
        uri = str(args.neo4j_uri or "").strip() or _pick_env(os.environ, _NEO4J_URI_ENV_NAMES)
        if not uri:
            raise PiPipelineError("pi neo4j uri is not configured")
        pg = PiPgAuthorityAdapter(PgVectorStore(dsn=dsn))
        store = PiNeo4jStore(
            uri=uri,
            user=str(args.neo4j_user or os.environ.get("LLM_BRAIN_NEO4J_USER", "neo4j") or "neo4j"),
            password=str(os.environ.get(str(args.neo4j_password_env or ""), "") or ""),
            read_allowlist=(str(args.project),),
        )
        target_hashes = [
            *_read_identifier_file(args.allowlist_file),
            *(str(item) for item in (args.session_hash or ())),
        ]
        expected_docs = (
            _read_identifier_file(args.expected_doc_ids_file)
            if args.expected_doc_ids_file
            else None
        )
        observed_docs = (
            _read_identifier_file(args.observed_doc_ids_file)
            if args.observed_doc_ids_file
            else None
        )
        retry_later_hashes = _read_identifier_file(args.retry_later_file)
        dead_letter_entries = (
            DeadLetterLedger.load(
                str(args.dead_letter_file), missing_ok=False
            ).entries()
            if str(args.dead_letter_file or "").strip()
            else None
        )
        failed_hashes = _read_identifier_file(args.failed_file)
        report = verify_pi_completeness(
            project=str(args.project),
            target_session_hashes=target_hashes,
            pg=pg,
            store=store,
            extractor_version=str(args.pi_extractor_version),
            prompt_version=str(args.pi_prompt_version),
            require_timeline=not bool(args.no_require_timeline),
            expected_doc_ids=expected_docs,
            observed_doc_ids=observed_docs,
            retry_later_session_hashes=retry_later_hashes,
            failed_session_hashes=failed_hashes,
            dead_letter_entries=dead_letter_entries,
        )
    except Exception as exc:
        diag = extract_safe_error_diagnostics(exc)
        error_report = {
            "schema_version": PI_COMPLETENESS_SCHEMA_VERSION,
            "status": "failed",
            "complete": False,
            "error_class": diag["error_class"],
            "reason_code": diag["reason_code"],
            "mutation_performed": False,
            "individual_hashes_printed": False,
            "raw_paths_printed": False,
        }
        print(json.dumps(error_report, sort_keys=True), file=sys.stderr)
        return 1
    finally:
        if store is not None:
            close = getattr(store, "close", None)
            if callable(close):
                close()
    print(json.dumps(report, sort_keys=True))
    return 0 if report.get("complete") is True else 1


__all__ = [
    "PI_COMPLETENESS_SCHEMA_VERSION",
    "main",
    "verify_pi_completeness",
]
