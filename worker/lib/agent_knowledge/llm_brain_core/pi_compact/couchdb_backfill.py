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
from collections import Counter
from collections.abc import Mapping, Sequence
from typing import Any, cast

from .._util import public_safe_text
from .couchdb_feed import (
    COUCHDB_FEED_SCHEMA_VERSION,
    CouchSessionCandidate,
    FeedSelection,
    build_source_snapshot,
    iter_eligible_session_candidates,
)
from .pi_pending import PI_CHECKPOINT_EXCLUSION_REASONS, PiCheckpointAdmission
from .correction_cli import (
    DEFAULT_BUDGET_BYTES,
    DEFAULT_EXTRACTOR_VERSION,
    DEFAULT_OWNER,
    DEFAULT_PROMPT_VERSION,
    DEFAULT_TTL_SECONDS,
    PI_PIPELINE_SCHEMA_VERSION,
    run_pi_window_pipeline,
)
from .report import aggregate_pi_run_report
from .timeline import SessionTimeline, build_session_timeline

PI_COUCHDB_BACKFILL_SCHEMA_VERSION = "neuron_pi_couchdb_backfill.v1"
_HEALTHY = frozenset({"ok"})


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


def _checkpoint_selection_report(selection: FeedSelection) -> dict[str, Any]:
    checkpoint_exclusions = Counter(
        item.reason_code
        for item in selection.exclusions
        if item.reason_code in PI_CHECKPOINT_EXCLUSION_REASONS
    )
    checkpoint_excluded = sum(checkpoint_exclusions.values())
    timeline_candidates = tuple(getattr(selection, "timeline_candidates", ()) or ())
    return {
        "pending_only": True,
        "materialized_candidates": len(selection.candidates) + checkpoint_excluded,
        "checkpoint_excluded_sessions": checkpoint_excluded,
        "checkpoint_exclusion_reasons": dict(sorted(checkpoint_exclusions.items())),
        "pending_selected_sessions": len(selection.candidates),
        "checkpoint_complete_timeline_sessions": len(timeline_candidates),
    }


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
    except Exception:
        return {
            "status": "failed",
            "reason_code": "pi_pipeline_error",
            "counts": {},
            "gaps": [],
        }
    rendered = dict(report)
    rendered["project"] = candidate.project
    rendered["session_ref"] = _safe_session_ref(candidate.session_id_hash)
    rendered["provider"] = candidate.provider
    return rendered


def _timeline_support_gaps(
    pg: Any, candidate: CouchSessionCandidate, timeline: SessionTimeline
) -> tuple[str, ...]:
    checker = getattr(pg, "promoted_pi_support_ordinals", None)
    if not callable(checker):
        return ("pi_timeline_support_gate_unavailable",)
    try:
        raw = cast(Any, checker(candidate.project, candidate.session_id_hash)) or ()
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
) -> tuple[str, SessionTimeline | None, str]:
    if not hasattr(store, "stage_session_timeline"):
        return "skipped", None, "pi_timeline_store_unavailable"
    try:
        if store.session_timeline_is_current(
            candidate.project, candidate.session_id_hash, candidate.source_hash
        ):
            return "duplicate", None, ""
        timeline = build_session_timeline(candidate, snapshot)
        gaps = _timeline_support_gaps(pg, candidate, timeline)
        if gaps:
            return "failed", None, gaps[0]
        store.stage_session_timeline(timeline)
        store.promote_session_timeline(
            candidate.project, candidate.session_id_hash
        )
        return "ok", timeline, ""
    except Exception:
        return "failed", None, "pi_timeline_projection_failed"


def _checkpoint_complete_timeline_lane_report(
    *,
    candidates: Sequence[CouchSessionCandidate],
    store: Any,
    pg: Any,
    execute: bool,
) -> tuple[dict[str, Any], int, list[str]]:
    session_reports: list[dict[str, Any]] = []
    timeline_events = 0
    timeline_gaps: list[str] = []
    for candidate in candidates:
        outcome = "would_check"
        reason = ""
        if execute:
            try:
                snapshot = build_source_snapshot(candidate)
            except Exception:
                status, timeline, reason = "failed", None, "pi_timeline_snapshot_failed"
            else:
                status, timeline, reason = _project_timeline(
                    candidate=candidate,
                    snapshot=snapshot,
                    store=store,
                    pg=pg,
                )
            if status == "duplicate":
                outcome = "current"
                reason = ""
            elif status == "ok":
                outcome = "repaired"
                reason = ""
            else:
                outcome = "failed"
                reason = reason or "pi_timeline_projection_failed"
            if timeline is not None:
                timeline_events += len(timeline.events)
                timeline_gaps.extend(timeline.gaps)
            if outcome == "failed":
                timeline_gaps.append(reason)
        session_reports.append(
            {
                "session_ref": _safe_session_ref(candidate.session_id_hash),
                "project": candidate.project,
                "provider": candidate.provider,
                "timeline_status": outcome,
                "reason_code": reason,
            }
        )
    report = {
        "eligible_sessions": len(session_reports),
        "checked_sessions": len(session_reports) if execute else 0,
        "current_sessions": sum(
            1 for item in session_reports if item["timeline_status"] == "current"
        ),
        "repaired_sessions": sum(
            1 for item in session_reports if item["timeline_status"] == "repaired"
        ),
        "failed_sessions": sum(
            1 for item in session_reports if item["timeline_status"] == "failed"
        ),
        "events": timeline_events,
        "gaps": sorted(set(timeline_gaps)),
        "selection_digest": _selection_digest(candidates),
        "sessions": session_reports,
    }
    return report, timeline_events, timeline_gaps


def _checkpoint_complete_timeline_status(report: Mapping[str, Any]) -> str:
    total = int(report.get("eligible_sessions") or 0)
    if not total:
        return ""
    failed = int(report.get("failed_sessions") or 0)
    if not failed:
        return "ok"
    if failed == total:
        return "failed"
    return "partial"


def _merge_lane_statuses(statuses: Sequence[str]) -> str:
    if not statuses:
        return "failed"
    if all(status == "ok" for status in statuses):
        return "ok"
    if all(status == "already_running" for status in statuses):
        return "already_running"
    if all(status == "failed" for status in statuses):
        return "failed"
    return "partial"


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
    require_tool_evidence: bool = False,
    scan_limit: int = 0,
    run_id: str = "",
    dry_run_select: bool = False,
    pending_only: bool = False,
    owner: str = DEFAULT_OWNER,
    budget_bytes: int = DEFAULT_BUDGET_BYTES,
    ttl_seconds: int = DEFAULT_TTL_SECONDS,
    extractor_version: str = DEFAULT_EXTRACTOR_VERSION,
    prompt_version: str = DEFAULT_PROMPT_VERSION,
) -> dict[str, Any]:
    """Run Pi extraction plus timeline projection for eligible CouchDB sessions."""

    checkpoint_admission = None
    if pending_only:
        snapshot_loader = getattr(pg, "load_pi_session_checkpoint_snapshot", None)
        if not callable(snapshot_loader):
            raise ValueError("PI pending-only requires a checkpoint snapshot reader")
        checkpoint_admission = PiCheckpointAdmission(
            snapshot_loader,
            extractor_version=extractor_version,
            prompt_version=prompt_version,
        )
    selection_kwargs: dict[str, Any] = {
        "project": project,
        "provider": provider,
        "limit": limit,
        "cursor": cursor,
        "excluded_session_hashes": excluded_session_hashes,
        "allowlist_session_hashes": allowlist_session_hashes,
        "require_tool_evidence": require_tool_evidence,
        "scan_limit": scan_limit,
    }
    if checkpoint_admission is not None:
        selection_kwargs["checkpoint_admission"] = checkpoint_admission
    selection: FeedSelection = iter_eligible_session_candidates(
        source_store,
        **selection_kwargs,
    )
    safe_run_id = public_safe_text(str(run_id or ""), max_chars=128)
    exclusions = Counter(item.reason_code for item in selection.exclusions)
    timeline_candidates = tuple(getattr(selection, "timeline_candidates", ()) or ())
    if dry_run_select:
        # Read-only contract: report the selection without mutating leases,
        # checkpoints, PG, Neo4j, or the model.  A pending-only checkpoint
        # snapshot is a read-only input; the per-candidate pipeline below must
        # not run in this mode, even if real runtime clients were passed by mistake.
        selection_report: dict[str, Any] = {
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
            "excluded_sessions": len(selection.exclusions),
            "exclusion_reasons": dict(sorted(exclusions.items())),
            "truncated": selection.truncated,
            "scan_truncated": selection.scan_truncated,
            "next_cursor": selection.next_cursor.token(),
            "selection_digest": _selection_digest(selection.candidates),
        }
        if pending_only:
            selection_report.update(_checkpoint_selection_report(selection))
        dry_result: dict[str, Any] = {
            "schema_version": PI_COUCHDB_BACKFILL_SCHEMA_VERSION,
            "status": "ok",
            "dry_run": True,
            "mutation_performed": False,
            "run_ref": safe_run_id,
            "selection": selection_report,
            "source": {
                "lane": "couchdb",
                "session_document": "transcript_session",
                "chunk_document": "conversation_chunk",
                "tool_evidence_document": "tool_evidence_bundle",
            },
        }
        if pending_only:
            lane_report, _, _ = _checkpoint_complete_timeline_lane_report(
                candidates=timeline_candidates,
                store=store,
                pg=pg,
                execute=False,
            )
            dry_result["checkpoint_complete_timeline"] = lane_report
        return dry_result
    sessions: list[dict[str, Any]] = []
    timeline_gaps: list[str] = []
    timeline_events = 0
    checkpoint_complete_report: dict[str, Any] | None = None
    if pending_only:
        checkpoint_complete_report, repair_events, repair_gaps = (
            _checkpoint_complete_timeline_lane_report(
                candidates=timeline_candidates,
                store=store,
                pg=pg,
                execute=True,
            )
        )
        timeline_events += repair_events
        timeline_gaps.extend(repair_gaps)
    for candidate in selection.candidates:
        if hasattr(store, "session_timeline_is_current"):
            try:
                if store.session_timeline_is_current(
                    candidate.project,
                    candidate.session_id_hash,
                    candidate.source_hash,
                ):
                    sessions.append(
                        {
                            "status": "ok",
                            "project": candidate.project,
                            "session_ref": _safe_session_ref(candidate.session_id_hash),
                            "provider": candidate.provider,
                            "timeline_status": "duplicate",
                            "counts": {},
                            "gaps": (),
                        }
                    )
                    continue
            except Exception:
                pass
        snapshot = build_source_snapshot(candidate)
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
            status, timeline, reason = _project_timeline(
                candidate=candidate, snapshot=snapshot, store=store, pg=pg
            )
            report["timeline_status"] = status
            if timeline is not None:
                timeline_events += len(timeline.events)
                timeline_gaps.extend(timeline.gaps)
            if status == "failed":
                report["status"] = "partial"
                report["reason_code"] = reason
                timeline_gaps.append(reason)
        sessions.append(report)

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
        elapsed_ms=0,
    )
    result["selection"] = {
        "scanned_sessions": selection.scanned_sessions,
        "eligible_sessions": len(selection.candidates),
        "excluded_sessions": len(selection.exclusions),
        "exclusion_reasons": dict(sorted(exclusions.items())),
        "unresolved_snapshots": aggregate.failures,
        "truncated": selection.truncated,
        "scan_truncated": selection.scan_truncated,
        "selection_digest": _selection_digest(selection.candidates),
    }
    if pending_only:
        result["selection"].update(_checkpoint_selection_report(selection))
    result["scheduler"] = {
        "persistent_cursor_enabled": bool(selection.next_cursor.session_id_hash),
        "scope_ref": "",
        "cursor_offset": 0,
        "cursor_advance": len(selection.candidates),
        "next_cursor": selection.next_cursor.token(),
        "run_id": safe_run_id,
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
    if pending_only and checkpoint_complete_report is not None:
        result["checkpoint_complete_timeline"] = checkpoint_complete_report
        repair_status = _checkpoint_complete_timeline_status(
            checkpoint_complete_report
        )
        statuses = [repair_status] if repair_status else []
        if sessions:
            statuses.insert(0, aggregate.status)
        if statuses:
            result["status"] = _merge_lane_statuses(statuses)
    return result


__all__ = [
    "PI_COUCHDB_BACKFILL_SCHEMA_VERSION",
    "run_couchdb_pi_backfill",
]
