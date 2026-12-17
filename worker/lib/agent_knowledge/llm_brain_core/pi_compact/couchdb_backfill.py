"""CouchDB-backed Pi backfill orchestration.

This lane is deliberately thin: the CouchDB feeder builds the canonical
snapshot, the existing window pipeline owns leasing/extraction/commit, and the
timeline projector adds prompt/work/response provenance only after every window
for the session committed.  A timeline failure never rolls back committed
facts; it marks the session ``partial`` so the missing provenance stays visible.
"""

from __future__ import annotations

import hashlib
import json
import time
from collections import Counter
from collections.abc import Callable, Mapping, Sequence
from typing import Any, cast
from uuid import uuid4

from .._util import build_safe_gap_diagnostic, public_safe_text
from ..neo4j_write_policy import require_pi_store_writes_enabled
from .couchdb_feed import (
    COUCHDB_FEED_SCHEMA_VERSION,
    DEFAULT_ORDINAL_RETRY_LIMIT,
    EXCLUSION_CLASSIFICATIONS,
    EXCLUSION_LIMIT,
    PI_CURSOR_LEGACY_SCAN_RESTART,
    PI_CURSOR_LEGACY_SCAN_RESTART_MESSAGE,
    REASON_ORDINAL_RETRY_LATER,
    CouchFeedError,
    CouchSessionCandidate,
    FeedCursor,
    FeedRetryLater,
    FeedSelection,
    build_source_snapshot,
    couchdb_http_stats_enabled,
    is_ordinal_anomaly_error,
    iter_eligible_session_candidates,
    safe_exclusion_detail_kind,
)
from .correction_cli import (
    DEFAULT_BUDGET_BYTES,
    DEFAULT_EXTRACTOR_VERSION,
    DEFAULT_OWNER,
    DEFAULT_PROMPT_VERSION,
    DEFAULT_TTL_SECONDS,
    PI_PIPELINE_SCHEMA_VERSION,
    run_pi_window_pipeline,
)
from .dead_letter import (
    DEFAULT_DEAD_LETTER_AUTO_MAX_ITEMS,
    DEFAULT_MAX_DEAD_LETTER_ATTEMPTS,
    DeadLetterLedger,
    emit_dead_letter_exhausted_event,
    newly_exhausted_entries,
    normalize_dead_letter_auto_max_items,
    reprocess_dead_letter,
)
from .report import aggregate_pi_run_report
from .models import stable_pi_version_key
from .timeline import SessionTimeline, build_session_timeline

PI_COUCHDB_BACKFILL_SCHEMA_VERSION = "neuron_pi_couchdb_backfill.v1"
_HEALTHY = frozenset({"ok"})
_EXCLUSION_CLASSIFICATION_REPORT = {
    reason: {
        "classification": classification,
        "justification": justification,
    }
    for reason, (classification, justification) in EXCLUSION_CLASSIFICATIONS.items()
}


def _attach_couchdb_http(
    report: dict[str, Any], candidate: CouchSessionCandidate, *, enabled: bool
) -> None:
    block = getattr(candidate, "couchdb_http", None)
    if enabled and isinstance(block, Mapping):
        report["couchdb_http"] = dict(block)


def _exclusion_detail_counts(selection: FeedSelection) -> dict[str, dict[str, int]]:
    """Closed nested ``reason -> detail_kind -> count`` report (no raw values).

    Uses the FeedSelection-wide totals (all processed sessions, not the
    capped display list) when present; hand-built selections without them
    derive from their reported exclusions. Unknown detail labels collapse
    to the explicit fallback via ``safe_exclusion_detail_kind``.
    """

    raw: Counter[tuple[str, str]] = Counter()
    stored = getattr(selection, "exclusion_detail_counts", None)
    if stored is not None:
        for reason, detail, count in stored:
            effective = safe_exclusion_detail_kind(str(reason), str(detail))
            if effective and isinstance(count, int) and count > 0:
                raw[(str(reason), effective)] += count
    else:
        for item in selection.exclusions:
            effective = safe_exclusion_detail_kind(item.reason_code, item.detail_kind)
            if effective:
                raw[(item.reason_code, effective)] += 1
    nested: dict[str, dict[str, int]] = {}
    for (reason, detail), count in sorted(raw.items()):
        nested.setdefault(reason, {})[detail] = count
    return nested


def _cursor_migration_payload(selection: FeedSelection) -> dict[str, Any]:
    if not selection.cursor_migration_reason:
        return {}
    return {
        "reason_code": PI_CURSOR_LEGACY_SCAN_RESTART,
        "severity": "warning",
        "message": PI_CURSOR_LEGACY_SCAN_RESTART_MESSAGE,
        "scan_restarted": True,
        "positional_resume": False,
    }


def _selection_scan_barrier(
    selection: FeedSelection, exclusion_reasons: Counter
) -> bool:
    """Return the explicit barrier bit, with a compatibility inference fallback.

    In this state machine every non-terminal validation exclusion is raised as
    the first scan barrier, so older in-memory FeedSelection fixtures that lack
    the explicit bit still carry equivalent information in their reason counts.
    """

    if selection.scan_barrier:
        return True
    return any(
        reason != EXCLUSION_LIMIT
        and EXCLUSION_CLASSIFICATIONS.get(reason, ("terminal", ""))[0] != "terminal"
        for reason in exclusion_reasons
    )


def _scan_barrier_reason(
    selection: FeedSelection, exclusion_reasons: Counter
) -> str:
    if selection.scan_barrier_reason_code:
        return selection.scan_barrier_reason_code
    for reason in sorted(exclusion_reasons):
        if (
            reason != EXCLUSION_LIMIT
            and EXCLUSION_CLASSIFICATIONS.get(reason, ("terminal", ""))[0] != "terminal"
        ):
            return reason
    return ""


def _safe_session_ref(session_id_hash: str) -> str:
    return session_id_hash[:15] + "…" if len(session_id_hash) > 16 else session_id_hash


def _selection_digest(candidates: Sequence[CouchSessionCandidate]) -> str:
    """Content digest pinning the exact selection for manifest approval.

    Full internal session/source identities feed the digest, but only the
    digest itself is printed, so reports stay opaque while an approver can
    bind a run to one exact selection and detect any drift.
    """
    entries = sorted(
        [
            candidate.project,
            candidate.provider,
            candidate.session_id_hash,
            candidate.source_hash,
        ]
        for candidate in candidates
    )
    canonical = json.dumps(entries, ensure_ascii=True, separators=(",", ":"))
    return "sha256:" + hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _pipeline_report(
    *,
    candidate: CouchSessionCandidate,
    snapshot: Mapping[str, Any],
    pg: Any,
    store: Any,
    client: Any,
    owner: str,
    budget_bytes: int,
    ttl_seconds: int,
    extractor_version: str,
    prompt_version: str,
) -> dict[str, Any]:
    try:
        report = run_pi_window_pipeline(
            pg=pg,
            store=store,
            client=client,
            snapshot=snapshot,
            project=candidate.project,
            owner=owner,
            budget_bytes=budget_bytes,
            ttl_seconds=ttl_seconds,
            extractor_version=extractor_version,
            prompt_version=prompt_version,
        )
    except Exception as exc:
        return {
            "status": "failed",
            "reason_code": "pi_pipeline_error",
            "counts": {},
            "gaps": [],
            "error_diagnostics": build_safe_gap_diagnostic(
                exc, reason_code="pi_pipeline_error", stage="pipeline"
            ),
        }
    rendered = dict(report)
    rendered["project"] = candidate.project
    rendered["session_ref"] = _safe_session_ref(candidate.session_id_hash)
    rendered["provider"] = candidate.provider
    return rendered


def _timeline_support_gaps(
    pg: Any, candidate: CouchSessionCandidate, timeline: SessionTimeline, *,
    version_key: str, generation: int,
) -> tuple[str, ...]:
    checker = getattr(pg, "fenced_promoted_pi_support_ordinals", None)
    if not callable(checker):
        return ("pi_timeline_support_gate_unavailable",)
    try:
        raw = cast(Any, checker(candidate.project, candidate.session_id_hash,
                                version_key=version_key, generation=generation)) or ()
        supported = {int(value) for value in raw}
    except Exception:
        return ("pi_timeline_support_gate_failed",)
    if not supported:
        return ("pi_timeline_support_missing",)
    event_ordinals = {
        event.ordinal
        for event in timeline.events
        if event.role in ("prompt", "response")
    }
    if not supported.issubset(event_ordinals):
        return ("pi_timeline_support_orphan",)
    return ()


def _project_timeline(
    *,
    candidate: CouchSessionCandidate,
    snapshot: Mapping[str, Any],
    store: Any,
    pg: Any,
    owner: str,
    ttl_seconds: int,
    extractor_version: str,
    prompt_version: str,
    has_blocked_operations: bool = False,
    diagnostic_sink: list[dict[str, Any]] | None = None,
) -> tuple[str, SessionTimeline | None, str]:
    if not hasattr(store, "stage_session_timeline"):
        return "skipped", None, "pi_timeline_store_unavailable"
    try:
        version = stable_pi_version_key(extractor_version, prompt_version)
        registry = pg.read_pi_version_snapshot(candidate.project)
        if registry.active_version_key != version or registry.write_version_key != version:
            raise RuntimeError("pi timeline version unavailable")
        generation = registry.generation
        if not store.reconcile_session_action(pg, candidate.project, version, generation,
                                              candidate.session_id_hash):
            return "busy", None, "pi_timeline_action_inflight"
        if store.session_timeline_is_current(
            candidate.project, candidate.session_id_hash, candidate.source_hash,
            version_key=version, generation=generation,
        ):
            if pg.read_pi_version_snapshot(candidate.project) != registry:
                raise RuntimeError("pi timeline registry changed")
            return "duplicate", None, ""
        lease = pg.acquire_fenced_pi_lease(candidate.project, candidate.session_id_hash, owner, ttl_seconds,
                                           version_key=version, generation=generation)
        if lease is None:
            raise RuntimeError("pi timeline lease unavailable")
        try:
            window_id, operation_id = pg.find_fenced_timeline_receipt(lease)
        except RuntimeError as exc:
            if (
                has_blocked_operations
                and getattr(exc, "detail_kind", "") == "timeline_receipt_unpromoted_only"
            ):
                if pg.read_pi_version_snapshot(candidate.project) != registry:
                    raise RuntimeError("pi timeline registry changed")
                return "skipped", None, "pi_timeline_no_promoted_receipt"
            raise
        timeline = build_session_timeline(candidate, snapshot)
        gaps = _timeline_support_gaps(pg, candidate, timeline, version_key=version, generation=generation)
        if gaps:
            return "failed", None, gaps[0]
        for phase in ("timeline_stage", "timeline_promote"):
            action_id = "sha256:" + hashlib.sha256(uuid4().bytes).hexdigest()
            ticket = pg.begin_fenced_pi_graph_action(lease, window_id, operation_id, phase=phase, action_id=action_id)
            if phase == "timeline_stage":
                store.stage_session_timeline(timeline, version_key=version, generation=generation,
                                             pg=pg, ticket=ticket)
            else:
                store.promote_session_timeline(candidate.project, candidate.session_id_hash,
                                               version_key=version, generation=generation, pg=pg, ticket=ticket)
            pg.finish_fenced_pi_graph_action(candidate.project, version, generation, window_id, operation_id,
                                             phase=phase, action_id=action_id)
        if pg.read_pi_version_snapshot(candidate.project) != registry:
            raise RuntimeError("pi timeline registry changed")
        return "ok", timeline, ""
    except Exception as exc:
        if diagnostic_sink is not None:
            diagnostic_sink.append(
                build_safe_gap_diagnostic(
                    exc, reason_code="pi_timeline_projection_failed", stage="timeline"
                )
            )
        return "failed", None, "pi_timeline_projection_failed"


_FAIL_FAST_STOP_STATUSES = frozenset({"failed", "gap", "partial", "busy", "retry_later"})


def _retry_later_reason_counts(selection: FeedSelection) -> dict[str, int]:
    counts: Counter[str] = Counter()
    for item in getattr(selection, "retry_later", ()) or ():
        key = str(getattr(item, "detail_kind", "") or getattr(item, "reason_code", "") or REASON_ORDINAL_RETRY_LATER)
        counts[key] += 1
    return dict(sorted(counts.items()))


def _retry_later_session_entry(item: Any) -> dict[str, Any]:
    reason_code = str(getattr(item, "reason_code", "") or REASON_ORDINAL_RETRY_LATER)
    detail_kind = str(getattr(item, "detail_kind", "") or "")
    retry_attempts = max(0, int(getattr(item, "retry_attempts", 0) or 0))
    last_bm = bool(getattr(item, "last_confirmed_bookmark_present", False))
    retry_exc = CouchFeedError(
        reason_code,
        detail_kind=detail_kind,
        expected_count=getattr(item, "expected_count", None),
        actual_count=getattr(item, "actual_count", None),
        retry_attempts=retry_attempts,
        last_confirmed_bookmark_present=last_bm,
    )
    diag = build_safe_gap_diagnostic(retry_exc, reason_code=reason_code, stage="load_source")
    top_frame = str(getattr(item, "top_frame", "") or "")
    if top_frame:
        diag["top_frame"] = top_frame
    gaps = [REASON_ORDINAL_RETRY_LATER]
    if reason_code and reason_code != REASON_ORDINAL_RETRY_LATER:
        gaps.append(reason_code)
    entry = {
        "status": "retry_later",
        "reason_code": reason_code,
        "project": str(getattr(item, "project", "") or ""),
        "session_ref": _safe_session_ref(str(getattr(item, "session_id_hash", "") or "")),
        "provider": str(getattr(item, "provider", "") or ""),
        "promotion_stage": "retry_later",
        "retry_attempts": retry_attempts,
        "last_confirmed_bookmark_present": last_bm,
        "counts": {},
        "gaps": gaps,
        "error_diagnostics": diag,
    }
    http_block = getattr(item, "couchdb_http", None)
    if isinstance(http_block, Mapping):
        entry["couchdb_http"] = dict(http_block)
    return entry


def run_couchdb_pi_backfill(
    *,
    source_store: Any,
    pg: Any,
    store: Any,
    client: Any,
    project: str = "",
    provider: str = "",
    limit: int = 100,
    cursor: str = "",
    excluded_session_hashes: Sequence[str] = (),
    allowlist_session_hashes: Sequence[str] = (),
    plan_session_hashes: Sequence[str] = (),
    session_doc_id_by_hash: Mapping[str, str] | None = None,
    require_tool_evidence: bool = False,
    scan_limit: int = 0,
    run_id: str = "",
    dry_run_select: bool = False,
    owner: str = DEFAULT_OWNER,
    budget_bytes: int = DEFAULT_BUDGET_BYTES,
    ttl_seconds: int = DEFAULT_TTL_SECONDS,
    extractor_version: str = DEFAULT_EXTRACTOR_VERSION,
    prompt_version: str = DEFAULT_PROMPT_VERSION,
    fail_fast: bool = False,
    ordinal_retry_limit: int = DEFAULT_ORDINAL_RETRY_LIMIT,
    pi_scan_index: bool | None = None,
    pi_alldocs_enum: bool | None = None,
    dead_letter_path: str = "",
    dead_letter_max_attempts: int = DEFAULT_MAX_DEAD_LETTER_ATTEMPTS,
    dead_letter_reprocess: bool = False,
    dead_letter_auto: bool = False,
    dead_letter_auto_max_items: int = DEFAULT_DEAD_LETTER_AUTO_MAX_ITEMS,
    dead_letter_exhausted_hook: Callable[[str], None] | None = None,
    environ: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """Run Pi extraction plus timeline projection for eligible CouchDB sessions.

    ``pi_scan_index`` selects the forced-index keyset enumeration (``None``
    defers to ``PI_SCAN_INDEX_ENABLED``); flag off keeps the legacy path.
    When ``dead_letter_path`` is set, ``retry_later`` quarantines are recorded
    into the durable dead-letter ledger at that path.  With
    ``dead_letter_reprocess`` the selection input is the ledger alone
    (eligible unresolved entries, exact allowlist lookup) instead of the
    cursor scan; recovered candidates stay unresolved until the pipeline
    actually graph-promotes them.

    ``dead_letter_auto`` (default off) is the scheduled-run form of the
    reprocess selection: at run start, when eligible entries exist, the run
    attempts at most ``dead_letter_auto_max_items`` of them (each consumes
    exactly one ledger attempt; the per-entry ``dead_letter_max_attempts``
    cap still applies and exhausted entries are never attempted) as a
    ledger-only run with the
    scan cursor held; with no eligible entries the run is a normal cursor
    scan.  Auto requires ``dead_letter_path`` (fail-closed) and is ignored
    under an explicit allowlist and in ``dry_run_select``.  Newly exhausted
    entries emit one count-only log event (see ``dead_letter`` module) after
    the ledger is saved, optionally also delivered to
    ``dead_letter_exhausted_hook``; the run summary always exposes
    ``dead_letter_exhausted``.  ``retry_later`` outcomes remain unresolved
    and are never counted as success; only actual graph promotion resolves.
    """

    if not dry_run_select:
        require_pi_store_writes_enabled(store, environ)
    run_started = time.monotonic()
    http_stats_enabled = couchdb_http_stats_enabled(environ)
    auto_max_items: int | None = None
    if dead_letter_auto:
        if not str(dead_letter_path or "").strip():
            raise ValueError("dead_letter_auto requires dead_letter_path")
        auto_max_items = normalize_dead_letter_auto_max_items(
            dead_letter_auto_max_items
        )
    dead_letter: DeadLetterLedger | None = (
        DeadLetterLedger.load(
            dead_letter_path, max_attempts=dead_letter_max_attempts
        )
        if str(dead_letter_path or "").strip()
        else None
    )
    before_exhausted_hashes: frozenset[str] = frozenset(
        dead_letter.exhausted_session_hashes() if dead_letter is not None else ()
    )
    dead_letter_reprocess_result = None
    if (
        dead_letter is not None
        and (dead_letter_reprocess or dead_letter_auto)
        and not allowlist_session_hashes
        and not plan_session_hashes
        and not dry_run_select
        and dead_letter.eligible_entries()
    ):
        dead_letter_reprocess_result = reprocess_dead_letter(
            source_store,
            dead_letter,
            ordinal_retry_limit=ordinal_retry_limit,
            project=project,
            provider=provider,
            require_tool_evidence=require_tool_evidence,
            max_items=auto_max_items,
            pi_alldocs_enum=pi_alldocs_enum,
        )
        selection = dead_letter_reprocess_result.selection
    else:
        selection = iter_eligible_session_candidates(
            source_store,
            project=project,
            provider=provider,
            limit=limit,
            cursor=cursor,
            excluded_session_hashes=excluded_session_hashes,
            allowlist_session_hashes=allowlist_session_hashes,
            plan_session_hashes=plan_session_hashes,
            session_doc_id_by_hash=session_doc_id_by_hash,
            require_tool_evidence=require_tool_evidence,
            scan_limit=scan_limit,
            ordinal_retry_limit=ordinal_retry_limit,
            pi_scan_index=pi_scan_index,
            pi_alldocs_enum=pi_alldocs_enum,
        )
    safe_run_id = public_safe_text(str(run_id or ""), max_chars=128)
    if selection.exclusion_reason_counts is None:
        exclusions = Counter(item.reason_code for item in selection.exclusions)
    else:
        exclusions = Counter(dict(selection.exclusion_reason_counts))
    excluded_sessions_total = selection.excluded_sessions_total
    if excluded_sessions_total is None:
        excluded_sessions_total = len(selection.exclusions)
    exclusion_entries_reported = len(selection.exclusions)
    exclusions_truncated = excluded_sessions_total > exclusion_entries_reported
    scan_barrier = _selection_scan_barrier(selection, exclusions)
    scan_barrier_reason = _scan_barrier_reason(selection, exclusions)
    retry_later_items = tuple(getattr(selection, "retry_later", ()) or ())
    if dead_letter is not None and dead_letter_reprocess_result is None:
        # Reprocess rounds already recorded their own attempts; recording the
        # same selection.retry_later again would double-count them.
        dead_letter.record(retry_later_items)
    retry_later_reasons = _retry_later_reason_counts(selection)
    exclusion_detail_counts = _exclusion_detail_counts(selection)
    ordinal_retry_recoveries = int(getattr(selection, "ordinal_retry_recoveries", 0) or 0)
    cursor_migration = _cursor_migration_payload(selection)
    if dry_run_select:
        # Read-only contract: report the selection without touching leases,
        # checkpoints, PG, Neo4j, or the model.  The per-candidate pipeline
        # below reconciles graph actions, writes witnesses, and commits PG rows,
        # so it must not run in this mode even if real runtime clients were
        # passed by mistake.
        if scan_barrier or retry_later_items:
            selection_status = "partial" if selection.candidates else "failed"
        elif selection.candidates:
            selection_status = "ok"
        else:
            selection_status = "no_work"
        report = {
            "schema_version": PI_COUCHDB_BACKFILL_SCHEMA_VERSION,
            "status": selection_status,
            "dry_run": True,
            "mutation_performed": False,
            "run_ref": safe_run_id,
            "selection": {
                "scanned_sessions": selection.scanned_sessions,
                "eligible_sessions": len(selection.candidates),
                "sessions": [
                    {
                        "session_ref": _safe_session_ref(candidate.session_id_hash),
                        "project": candidate.project,
                        "provider": candidate.provider,
                        "user_turns": sum(1 for turn in candidate.turns if turn.role == "user"),
                        "assistant_turns": sum(1 for turn in candidate.turns if turn.role == "assistant"),
                        "tool_evidence_bundles": len(candidate.tool_evidence_bundles),
                        "tool_evidence_state": candidate.tool_evidence_state,
                    }
                    for candidate in selection.candidates
                ],
                "excluded_sessions": excluded_sessions_total,
                "exclusion_entries_reported": exclusion_entries_reported,
                "exclusions_truncated": exclusions_truncated,
                "exclusion_reasons": dict(sorted(exclusions.items())),
                "exclusion_detail_counts": exclusion_detail_counts,
                "exclusion_classifications": dict(_EXCLUSION_CLASSIFICATION_REPORT),
                "retry_later_sessions": len(retry_later_items),
                "retry_later_reasons": retry_later_reasons,
                "ordinal_retry_recoveries": ordinal_retry_recoveries,
                "truncated": selection.truncated,
                "scan_truncated": selection.scan_truncated,
                "scan_barrier": scan_barrier,
                "scan_barrier_reason_code": scan_barrier_reason,
                "next_cursor": selection.next_cursor.token(),
                "selection_digest": _selection_digest(selection.candidates),
            },
            "source": {
                "lane": "couchdb",
                "session_document": "transcript_session",
                "chunk_document": "conversation_chunk",
                "tool_evidence_document": "tool_evidence_bundle",
            },
        }
        if http_stats_enabled:
            for entry, candidate in zip(
                report["selection"]["sessions"], selection.candidates
            ):
                _attach_couchdb_http(entry, candidate, enabled=True)
        if selection_status == "no_work":
            report["reason_code"] = "no_eligible_work"
        elif scan_barrier and scan_barrier_reason:
            report["reason_code"] = scan_barrier_reason
        elif retry_later_items:
            report["reason_code"] = REASON_ORDINAL_RETRY_LATER
        if cursor_migration:
            report["cursor_migration"] = cursor_migration
        plan_resolution = getattr(selection, "plan_resolution", None)
        if plan_resolution is not None:
            report["plan_resolution"] = plan_resolution.public_summary()
        if dead_letter is not None:
            # Dry-run is read-only: the in-memory record above feeds counts
            # only; the ledger file is never written in this mode, and no
            # exhausted event is emitted for merely projected counts.
            report["dead_letter"] = {
                "enabled": True,
                "reprocess": bool(dead_letter_reprocess_result),
                "auto": bool(dead_letter_auto),
                "auto_attempted": len(
                    dead_letter_reprocess_result.attempted_session_hashes
                )
                if dead_letter_reprocess_result is not None
                else 0,
                "auto_max_items": auto_max_items,
                "newly_exhausted": len(
                    newly_exhausted_entries(dead_letter, before_exhausted_hashes)
                ),
                **dead_letter.summary(),
            }
            report["dead_letter_exhausted"] = dead_letter.summary()["exhausted"]
        else:
            report["dead_letter_exhausted"] = 0
        return report
    sessions: list[dict[str, Any]] = []
    promoted_dead_letter_hashes: list[str] = []
    pipeline_retry_later: list[FeedRetryLater] = []
    timeline_gaps: list[str] = []
    timeline_diag: list[dict[str, Any]] = []
    timeline_events = 0
    stopped_on_first_failure = False
    for candidate in selection.candidates:
        if hasattr(store, "session_timeline_is_current"):
            try:
                version = stable_pi_version_key(extractor_version, prompt_version)
                registry = pg.read_pi_version_snapshot(candidate.project)
                if registry.active_version_key != version or registry.write_version_key != version:
                    raise RuntimeError("pi timeline version unavailable")
                if not store.reconcile_session_action(
                    pg, candidate.project, version, registry.generation, candidate.session_id_hash,
                ):
                    raise RuntimeError("pi timeline action inflight")
                if store.session_timeline_is_current(
                    candidate.project,
                    candidate.session_id_hash,
                    candidate.source_hash,
                    version_key=version, generation=registry.generation,
                ):
                    if pg.read_pi_version_snapshot(candidate.project) != registry:
                        raise RuntimeError("pi timeline registry changed")
                    sessions.append(
                        {
                            "status": "ok",
                            "project": candidate.project,
                            "session_ref": _safe_session_ref(candidate.session_id_hash),
                            "provider": candidate.provider,
                            "timeline_status": "duplicate",
                            "promotion_stage": "graph_promoted",
                            "counts": {},
                            "gaps": (),
                        }
                    )
                    _attach_couchdb_http(
                        sessions[-1], candidate, enabled=http_stats_enabled
                    )
                    promoted_dead_letter_hashes.append(candidate.session_id_hash)
                    continue
            except Exception:
                pass
        try:
            snapshot = build_source_snapshot(candidate)
        except CouchFeedError as exc:
            if is_ordinal_anomaly_error(exc):
                pipeline_retry_later.append(
                    FeedRetryLater(
                        session_id_hash=candidate.session_id_hash,
                        project=candidate.project,
                        provider=candidate.provider,
                        reason_code=exc.reason_code,
                        detail_kind=exc.detail_kind,
                        expected_count=exc.expected_count,
                        actual_count=exc.actual_count,
                        retry_attempts=exc.retry_attempts,
                        last_confirmed_bookmark_present=exc.last_confirmed_bookmark_present,
                    )
                )
                sessions.append(
                    {
                        "status": "retry_later",
                        "reason_code": exc.reason_code,
                        "project": candidate.project,
                        "session_ref": _safe_session_ref(candidate.session_id_hash),
                        "provider": candidate.provider,
                        "promotion_stage": "retry_later",
                        "retry_attempts": exc.retry_attempts,
                        "last_confirmed_bookmark_present": exc.last_confirmed_bookmark_present,
                        "counts": {},
                        "gaps": [REASON_ORDINAL_RETRY_LATER, exc.reason_code],
                        "error_diagnostics": build_safe_gap_diagnostic(
                            exc, reason_code=exc.reason_code, stage="load_source"
                        ),
                    }
                )
                _attach_couchdb_http(
                    sessions[-1], candidate, enabled=http_stats_enabled
                )
                if fail_fast:
                    stopped_on_first_failure = True
                    break
                continue
            raise
        report = _pipeline_report(
            candidate=candidate,
            snapshot=snapshot,
            pg=pg,
            store=store,
            client=client,
            owner=owner,
            budget_bytes=budget_bytes,
            ttl_seconds=ttl_seconds,
            extractor_version=extractor_version,
            prompt_version=prompt_version,
        )
        if str(report.get("status") or "") in _HEALTHY:
            timeline_diag.clear()
            pipeline_counts = report.get("counts") or {}
            has_blocked_operations = bool(
                report.get("skipped_operations")
                or int(pipeline_counts.get("windows_blocked", 0) or 0) > 0
            )
            promoted_windows = int(pipeline_counts.get("windows_promoted", 0) or 0) + int(
                pipeline_counts.get("windows_resumed", 0) or 0
            )
            status, timeline, reason = _project_timeline(
                candidate=candidate, snapshot=snapshot, store=store, pg=pg,
                owner=owner, ttl_seconds=ttl_seconds, extractor_version=extractor_version,
                prompt_version=prompt_version, has_blocked_operations=has_blocked_operations,
                diagnostic_sink=timeline_diag,
            )
            report["timeline_status"] = status
            if timeline is not None:
                timeline_events += len(timeline.events)
                timeline_gaps.extend(timeline.gaps)
            if status == "failed":
                report["status"] = "partial"
                report["reason_code"] = reason
                if timeline_diag:
                    report["error_diagnostics"] = timeline_diag[-1]
                timeline_gaps.append(reason)
                report["promotion_stage"] = "pg_only" if promoted_windows == 0 else "none"
            elif status == "busy":
                report["status"] = "busy"
                report["reason_code"] = reason
                report["promotion_stage"] = "none"
            elif status == "skipped" and has_blocked_operations and promoted_windows == 0:
                report["promotion_stage"] = "pg_only"
            elif status in ("ok", "duplicate") and not has_blocked_operations:
                report["promotion_stage"] = "graph_promoted"
        if str(report.get("promotion_stage") or "") == "graph_promoted":
            promoted_dead_letter_hashes.append(candidate.session_id_hash)
        _attach_couchdb_http(report, candidate, enabled=http_stats_enabled)
        sessions.append(report)
        if fail_fast and str(report.get("status") or "") in _FAIL_FAST_STOP_STATUSES:
            stopped_on_first_failure = True
            break

    if retry_later_items and not stopped_on_first_failure:
        for item in retry_later_items:
            sessions.append(_retry_later_session_entry(item))
            if not http_stats_enabled:
                sessions[-1].pop("couchdb_http", None)
            if fail_fast:
                stopped_on_first_failure = True
                break

    dead_letter_newly_exhausted = 0
    if dead_letter is not None:
        if pipeline_retry_later:
            dead_letter.record(pipeline_retry_later)
        if promoted_dead_letter_hashes:
            # Resolution is gated on the pipeline's actual graph promotion,
            # never on feed candidacy alone.
            dead_letter.mark_graph_promoted(promoted_dead_letter_hashes)
        dead_letter.save(dead_letter_path)
        dead_letter_newly_exhausted = len(
            newly_exhausted_entries(dead_letter, before_exhausted_hashes)
        )
        if dead_letter_newly_exhausted:
            # One count-only line after the ledger is durable; the optional
            # hook additionally receives the same line (default: log only).
            emit_dead_letter_exhausted_event(
                dead_letter,
                before_exhausted_hashes,
                hook=dead_letter_exhausted_hook,
            )

    aggregate = aggregate_pi_run_report(sessions)
    result = aggregate.to_dict(
        schema_version=PI_COUCHDB_BACKFILL_SCHEMA_VERSION,
        projection_schema_version=PI_PIPELINE_SCHEMA_VERSION,
        pi_schema_version=COUCHDB_FEED_SCHEMA_VERSION,
        run_ref=safe_run_id,
        project=str(project or ""),
        project_ref="",
        provider=str(provider or ""),
        source_lane="couchdb",
        runtime_lock_enabled=False,
        elapsed_ms=max(0, int(round((time.monotonic() - run_started) * 1000))),
    )
    enumeration_http = getattr(selection, "couchdb_http_enumeration", None)
    if http_stats_enabled and isinstance(enumeration_http, Mapping):
        result["metrics"]["couchdb_http_enumeration"] = dict(enumeration_http)
    if cursor_migration:
        result["cursor_migration"] = cursor_migration
    result["selection"] = {
        "scanned_sessions": selection.scanned_sessions,
        "eligible_sessions": len(selection.candidates),
        "excluded_sessions": excluded_sessions_total,
        "exclusion_entries_reported": exclusion_entries_reported,
        "exclusions_truncated": exclusions_truncated,
        "exclusion_reasons": dict(sorted(exclusions.items())),
        "exclusion_detail_counts": exclusion_detail_counts,
        "exclusion_classifications": dict(_EXCLUSION_CLASSIFICATION_REPORT),
        "retry_later_sessions": len(retry_later_items),
        "retry_later_reasons": retry_later_reasons,
        "ordinal_retry_recoveries": ordinal_retry_recoveries,
        "unresolved_snapshots": aggregate.failures + aggregate.retry_later,
        "truncated": selection.truncated,
        "scan_truncated": selection.scan_truncated,
        "scan_barrier": scan_barrier,
        "scan_barrier_reason_code": scan_barrier_reason,
        "selection_digest": _selection_digest(selection.candidates),
    }
    cursor_advance = selection.cursor_advance_count
    if cursor_advance is None:
        cursor_advance = 0 if retry_later_items else len(selection.candidates)
    next_cursor = selection.next_cursor
    hold_statuses = _FAIL_FAST_STOP_STATUSES if fail_fast else frozenset({"busy", "retry_later"})
    hold_index = next(
        (
            index
            for index, item in enumerate(sessions)
            if str(item.get("status") or "") in hold_statuses
        ),
        None,
    )
    if hold_index is not None and hold_index < len(selection.candidates):
        input_cursor = FeedCursor.from_token(cursor)
        doc_id_cursor_mode = (
            selection.next_cursor.is_doc_id_cursor or input_cursor.is_doc_id_cursor
        )
        if hold_index == 0:
            hold_cursor = input_cursor
        else:
            previous = selection.candidates[hold_index - 1]
            hold_cursor = (
                FeedCursor.from_doc_id(previous.session_doc_id)
                if doc_id_cursor_mode
                else FeedCursor.from_scan_position(previous.project, previous.session_id_hash)
            )
        if doc_id_cursor_mode:
            hold_is_before_selection = (
                hold_cursor.doc_id < selection.next_cursor.doc_id
            )
        else:
            selection_cursor_key = (selection.next_cursor.project, selection.next_cursor.session_id_hash)
            hold_cursor_key = (hold_cursor.project, hold_cursor.session_id_hash)
            hold_is_before_selection = hold_cursor_key < selection_cursor_key
        if not retry_later_items or hold_is_before_selection:
            next_cursor = hold_cursor
            cursor_advance = min(cursor_advance, hold_index) if retry_later_items else hold_index
    if dead_letter_reprocess_result is not None:
        # Ledger-driven reprocess is an exact allowlist selection scattered
        # across key order; its next_cursor must never advance the scan
        # cursor over unexamined sessions.
        next_cursor = FeedCursor.from_token(cursor)
        cursor_advance = 0
    result["scheduler"] = {
        "persistent_cursor_enabled": bool(next_cursor.token()),
        "scope_ref": "",
        "cursor_offset": 0,
        "cursor_advance": cursor_advance,
        "next_cursor": next_cursor.token(),
        "run_id": safe_run_id,
    }
    if fail_fast:
        result["scheduler"]["stopped_on_first_failure"] = stopped_on_first_failure
    made_scan_progress = cursor_advance > 0 or not selection.truncated
    if not sessions and not scan_barrier and not retry_later_items and made_scan_progress:
        result["status"] = "no_work"
        result["reason_code"] = "no_eligible_work"
    if scan_barrier:
        result["status"] = "partial" if aggregate.healthy else "failed"
        if "reason_code" not in result:
            result["reason_code"] = scan_barrier_reason or "pi_scan_barrier"
    elif retry_later_items and "reason_code" not in result:
        result["reason_code"] = REASON_ORDINAL_RETRY_LATER
    result["dead_letter_exhausted"] = (
        dead_letter.summary()["exhausted"] if dead_letter is not None else 0
    )
    if dead_letter is not None:
        result["dead_letter"] = {
            "enabled": True,
            "reprocess": bool(dead_letter_reprocess_result),
            "auto": bool(dead_letter_auto),
            "auto_attempted": len(
                dead_letter_reprocess_result.attempted_session_hashes
            )
            if dead_letter_reprocess_result is not None
            else 0,
            "auto_max_items": auto_max_items,
            "newly_exhausted": dead_letter_newly_exhausted,
            **dead_letter.summary(),
        }
    result["pi"]["timeline"] = {
        "events": timeline_events,
        "gaps": sorted(set(timeline_gaps)),
    }
    result["pi"]["gaps"] = sorted(
        set(result["pi"].get("gaps", ())) | set(timeline_gaps)
    )
    result["source"] = {
        "lane": "couchdb",
        "session_document": "transcript_session",
        "chunk_document": "conversation_chunk",
        "tool_evidence_document": "tool_evidence_bundle",
    }
    plan_resolution = getattr(selection, "plan_resolution", None)
    if plan_resolution is not None:
        result["plan_resolution"] = plan_resolution.public_summary()
    return result


__all__ = [
    "PI_COUCHDB_BACKFILL_SCHEMA_VERSION",
    "run_couchdb_pi_backfill",
]
