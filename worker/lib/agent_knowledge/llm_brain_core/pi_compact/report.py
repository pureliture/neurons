"""Aggregation of Pi backfill session reports into one public run report.

This module is the single owner of status, failure, gap and count rollups.
The projection CLI delegates to it so no aggregation remains in the CLI.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
import hashlib
import json
import re
from typing import Any

PI_RUN_COUNT_KEYS: tuple[str, ...] = (
    "windows_sliced",
    "windows_extracted",
    "windows_reused",
    "windows_resumed",
    "windows_promoted",
    "model_calls",
    "cursor_advances",
)

_HEALTHY_STATUSES = frozenset({"ok"})
_LEASE_REFUSED_STATUSES = frozenset({"already_running"})
_RETRY_LATER_STATUSES = frozenset({"retry_later"})
_FAILED_STATUSES = frozenset({"gap", "failed"})


def _classify_session_promotion_stage(item: Mapping[str, Any]) -> str:
    """Classify one session into graph_promoted, pg_only, partial_graph, retry_later, or none."""

    status = str(item.get("status") or "failed")
    if status in _RETRY_LATER_STATUSES:
        return "retry_later"
    explicit = str(item.get("promotion_stage") or "")
    if explicit in {"graph_promoted", "pg_only", "partial_graph", "none", "retry_later"}:
        return explicit
    counts = item.get("counts") or {}
    promoted = int(counts.get("windows_promoted", 0) or 0) + int(
        counts.get("windows_resumed", 0) or 0
    )
    blocked = int(counts.get("windows_blocked", 0) or 0)
    timeline_status = str(item.get("timeline_status") or "")
    has_skips = bool(item.get("skipped_operations"))
    pg_committed = bool(item.get("pg_committed"))
    if (
        (pg_committed or blocked > 0 or has_skips or timeline_status == "skipped")
        and promoted == 0
        and timeline_status not in ("ok", "duplicate")
    ):
        return "pg_only"
    if (
        status in _HEALTHY_STATUSES
        and blocked == 0
        and not has_skips
        and timeline_status != "skipped"
    ):
        return "graph_promoted"
    return "none"


@dataclass(frozen=True)
class PiRunReport:
    """Derived aggregation of one Pi backfill run.

    ``already_running`` is a benign lease-refusal outcome: it is neither
    healthy work performed by this run nor a failure. A run composed only of
    lease refusals renders as ``already_running``; mixing lease refusals with
    completed sessions renders as ``partial`` so approval cannot confuse the
    run with a fully successful one.
    """

    sessions: tuple[Mapping[str, Any], ...]
    counts: dict[str, int]
    gaps: tuple[str, ...]
    failures: int
    healthy: int
    lease_refused: int
    retry_later: int = 0
    pg_only: int = 0
    graph_promoted: int = 0
    gap_diagnostics: tuple[dict[str, Any], ...] = ()
    skipped_operations: tuple[dict[str, Any], ...] = ()
    couchdb_http: dict[str, Any] = field(default_factory=dict)

    @property
    def status(self) -> str:
        total = len(self.sessions)
        if not total:
            return "failed"
        if self.healthy == total:
            return "ok"
        if self.lease_refused == total:
            return "already_running"
        if not self.healthy:
            return "failed"
        return "partial"

    def to_dict(
        self,
        *,
        schema_version: str,
        projection_schema_version: str,
        pi_schema_version: str,
        run_ref: str,
        project: str,
        project_ref: str,
        provider: str,
        source_lane: str,
        runtime_lock_enabled: bool,
        elapsed_ms: int,
    ) -> dict[str, Any]:
        """Render the same public report shape as the projection CLI."""
        total = len(self.sessions)
        metrics: dict[str, Any] = {"elapsed_total_ms": elapsed_ms}
        if self.couchdb_http:
            metrics["couchdb_http"] = dict(self.couchdb_http)
        data = {
            "schema_version": schema_version,
            "projection_schema_version": projection_schema_version,
            "status": self.status,
            "run_ref": run_ref,
            "canonical_counts": {
                "source_snapshots": total,
                "eligible_snapshots": self.healthy,
                "selected_snapshots": total,
            },
            "filters": {
                "project_set": bool(project),
                "project_ref": project_ref,
                "provider": provider,
            },
            "selection": {"unresolved_snapshots": self.failures + self.retry_later},
            "limit": 0,
            "truncated": False,
            "graph_enabled": True,
            "target_extraction_level": "pi_window",
            "runtime_lock": {
                "enabled": runtime_lock_enabled,
                "acquired": runtime_lock_enabled,
            },
            "scheduler": {
                "persistent_cursor_enabled": False,
                "scope_ref": "",
                "cursor_offset": 0,
                "cursor_advance": 0,
            },
            "projection": {
                "attempted": total,
                "projected": self.counts["windows_promoted"],
                "duplicates": (
                    self.counts["windows_reused"] + self.counts["windows_resumed"]
                ),
                "skipped_resumed": 0,
                "skipped_disabled": 0,
                "skipped_inconsistent": 0,
                "skipped_deferred": self.retry_later,
                "failed": self.failures,
                "failure_rate": (self.failures / total) if total else 0.0,
                "stopped_after_max_projects": False,
            },
            "metrics": metrics,
            "by_provider": {},
            "project_count": 1 if project else 0,
            "pi": {
                "schema_version": pi_schema_version,
                "engine": "pi_window_pipeline",
                "source_lane": source_lane,
                "counts": dict(self.counts),
                "session_counts": {
                    "total": total,
                    "healthy": self.healthy,
                    "graph_promoted": self.graph_promoted,
                    "pg_only": self.pg_only,
                    "retry_later": self.retry_later,
                    "lease_refused": self.lease_refused,
                    "failed": self.failures,
                    "incomplete": (
                        total
                        - self.healthy
                        - self.lease_refused
                        - self.failures
                        - self.retry_later
                    ),
                },
                "gaps": sorted(set(self.gaps)),
            },
            "raw_paths_printed": False,
        }
        if self.gap_diagnostics:
            data["pi"]["gap_diagnostics"] = [dict(item) for item in self.gap_diagnostics]
        if self.skipped_operations:
            data["pi"]["skipped_operations"] = [
                {
                    "session_ref": item["session_ref"],
                    "operations": [dict(op) for op in item["operations"]],
                }
                for item in self.skipped_operations
            ]
        return data


_SAFE_SKIP_STAGES = frozenset({"resume_stage", "graph_stage"})
_SAFE_REF_RE = re.compile(r"^ref:[0-9a-f]{24}$")
_SHA256_RE = re.compile(r"^sha256:[0-9a-f]{64}$")


def _safe_ref(value: str) -> str:
    if _SAFE_REF_RE.fullmatch(value):
        return value
    if not value:
        return "ref:unknown"
    return "ref:" + hashlib.sha256(value.encode("utf-8")).hexdigest()[:24]


def _safe_skip_session_ref(item: Mapping[str, Any]) -> str:
    ref = str(item.get("session_ref") or "").strip()
    if ref and not _SHA256_RE.fullmatch(ref):
        if _SAFE_REF_RE.fullmatch(ref) or (len(ref) <= 20 and ref.endswith("…")):
            return ref
        return _safe_ref(ref)
    source = item.get("source")
    raw_session = str(source.get("session_id_hash") or "") if isinstance(source, Mapping) else ""
    return _safe_ref(raw_session or ref)


def _gap_diagnostic_key(
    item: Mapping[str, Any],
) -> tuple[str, str, str, str, int, str, int, int, str]:
    http_status = item.get("http_status")

    def count_value(name: str) -> int:
        value = item.get(name)
        return value if type(value) is int and value >= 0 else -1

    json_diag = item.get("json_diag")
    json_diag_key = (
        json.dumps(json_diag, sort_keys=True, separators=(",", ":"), default=str)
        if isinstance(json_diag, Mapping) and json_diag
        else ""
    )

    return (
        str(item.get("reason_code") or ""),
        str(item.get("error_class") or ""),
        str(item.get("stage") or ""),
        str(item.get("top_frame") or ""),
        int(http_status) if isinstance(http_status, int) and not isinstance(http_status, bool) else 0,
        str(item.get("detail_kind") or ""),
        count_value("expected_count"),
        count_value("actual_count"),
        json_diag_key,
    )


def _couchdb_http_count(value: Any) -> int:
    return value if isinstance(value, int) and not isinstance(value, bool) and value >= 0 else 0


def _aggregate_couchdb_http(
    sessions: Sequence[Mapping[str, Any]],
) -> dict[str, Any]:
    """Sum per-session ``couchdb_http`` blocks; ``{}`` when none were emitted."""

    totals: dict[str, Any] = {
        "requests": 0,
        "response_bytes": 0,
        "wait_ms": 0,
        "by_op": {},
    }
    seen = False
    for item in sessions:
        block = item.get("couchdb_http") if isinstance(item, Mapping) else None
        if not isinstance(block, Mapping):
            continue
        seen = True
        for key in ("requests", "response_bytes", "wait_ms"):
            totals[key] += _couchdb_http_count(block.get(key))
        ops = block.get("by_op")
        if isinstance(ops, Mapping):
            for op, bucket in ops.items():
                if not isinstance(bucket, Mapping):
                    continue
                merged = totals["by_op"].setdefault(
                    str(op), {"requests": 0, "response_bytes": 0, "wait_ms": 0}
                )
                for key in ("requests", "response_bytes", "wait_ms"):
                    merged[key] += _couchdb_http_count(bucket.get(key))
    return totals if seen else {}


def aggregate_pi_run_report(
    sessions: Sequence[Mapping[str, Any]],
) -> PiRunReport:
    """Aggregate pipeline session reports into a single PiRunReport."""
    statuses = [str(item.get("status") or "failed") for item in sessions]
    stages = [_classify_session_promotion_stage(item) for item in sessions]
    healthy = sum(1 for item_status in statuses if item_status in _HEALTHY_STATUSES)
    lease_refused = sum(
        1 for item_status in statuses if item_status in _LEASE_REFUSED_STATUSES
    )
    retry_later = sum(1 for item_status in statuses if item_status in _RETRY_LATER_STATUSES)
    failures = sum(1 for item_status in statuses if item_status in _FAILED_STATUSES)
    pg_only = sum(1 for stage in stages if stage == "pg_only")
    graph_promoted = sum(1 for stage in stages if stage == "graph_promoted")
    counts = {key: 0 for key in PI_RUN_COUNT_KEYS}
    gaps: list[str] = []
    diagnostics: list[dict[str, Any]] = []
    seen_diagnostics: set[str] = set()
    skipped_by_session: dict[str, dict[tuple[str, str, str, str], dict[str, str]]] = {}
    for item in sessions:
        for key in PI_RUN_COUNT_KEYS:
            counts[key] += int((item.get("counts") or {}).get(key, 0) or 0)
        gaps.extend(str(value) for value in item.get("gaps", ()) if value)
        if item.get("status") in (_FAILED_STATUSES | _RETRY_LATER_STATUSES) and item.get("reason_code"):
            gaps.append(str(item["reason_code"]))
        diagnostic = item.get("error_diagnostics")
        if isinstance(diagnostic, Mapping) and diagnostic:
            rendered = dict(diagnostic)
            fingerprint = json.dumps(rendered, sort_keys=True, separators=(",", ":"), default=str)
            if fingerprint not in seen_diagnostics:
                seen_diagnostics.add(fingerprint)
                diagnostics.append(rendered)
        raw_skips = item.get("skipped_operations")
        if isinstance(raw_skips, Sequence) and not isinstance(raw_skips, (str, bytes, bytearray)):
            session_ref = _safe_skip_session_ref(item)
            bucket = skipped_by_session.setdefault(session_ref, {})
            for op in raw_skips:
                if not isinstance(op, Mapping):
                    continue
                op_ref = _safe_ref(str(op.get("operation_ref") or ""))
                win_ref = _safe_ref(str(op.get("window_ref") or ""))
                stage = str(op.get("stage") or "")
                safe_stage = stage if stage in _SAFE_SKIP_STAGES else "graph_stage"
                reason = str(op.get("reason_code") or "")
                safe_reason = (
                    reason
                    if reason == "PiFactOwnershipConflictError"
                    else "PiFactOwnershipConflictError"
                )
                op_key = (op_ref, win_ref, safe_stage, safe_reason)
                bucket[op_key] = {
                    "operation_ref": op_ref,
                    "window_ref": win_ref,
                    "stage": safe_stage,
                    "reason_code": safe_reason,
                }
    diagnostics.sort(key=_gap_diagnostic_key)
    skipped_operations = [
        {
            "session_ref": session_ref,
            "operations": [bucket[key] for key in sorted(bucket)],
        }
        for session_ref, bucket in sorted(skipped_by_session.items())
        if bucket
    ]
    return PiRunReport(
        sessions=tuple(sessions),
        counts=counts,
        gaps=tuple(gaps),
        failures=failures,
        healthy=healthy,
        lease_refused=lease_refused,
        retry_later=retry_later,
        pg_only=pg_only,
        graph_promoted=graph_promoted,
        gap_diagnostics=tuple(diagnostics),
        skipped_operations=tuple(skipped_operations),
        couchdb_http=_aggregate_couchdb_http(sessions),
    )
