"""Aggregation of Pi backfill session reports into one public run report.

This module is the single owner of status, failure, gap and count rollups.
The projection CLI delegates to it so no aggregation remains in the CLI.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
import json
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
_FAILED_STATUSES = frozenset({"gap", "failed"})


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
    gap_diagnostics: tuple[dict[str, Any], ...] = ()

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
            "selection": {"unresolved_snapshots": self.failures},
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
                "skipped_deferred": 0,
                "failed": self.failures,
                "failure_rate": (self.failures / total) if total else 0.0,
                "stopped_after_max_projects": False,
            },
            "metrics": {"elapsed_total_ms": elapsed_ms},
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
                    "lease_refused": self.lease_refused,
                    "failed": self.failures,
                    "incomplete": (
                        total - self.healthy - self.lease_refused - self.failures
                    ),
                },
                "gaps": sorted(set(self.gaps)),
            },
            "raw_paths_printed": False,
        }
        if self.gap_diagnostics:
            data["pi"]["gap_diagnostics"] = [dict(item) for item in self.gap_diagnostics]
        return data


def _gap_diagnostic_key(item: Mapping[str, Any]) -> tuple[str, str, str, str, int, str, int, int]:
    http_status = item.get("http_status")

    def count_value(name: str) -> int:
        value = item.get(name)
        return value if type(value) is int and value >= 0 else -1

    return (
        str(item.get("reason_code") or ""),
        str(item.get("error_class") or ""),
        str(item.get("stage") or ""),
        str(item.get("top_frame") or ""),
        int(http_status) if isinstance(http_status, int) and not isinstance(http_status, bool) else 0,
        str(item.get("detail_kind") or ""),
        count_value("expected_count"),
        count_value("actual_count"),
    )


def aggregate_pi_run_report(
    sessions: Sequence[Mapping[str, Any]],
) -> PiRunReport:
    """Aggregate pipeline session reports into a single PiRunReport."""
    statuses = [str(item.get("status") or "failed") for item in sessions]
    healthy = sum(1 for item_status in statuses if item_status in _HEALTHY_STATUSES)
    lease_refused = sum(
        1 for item_status in statuses if item_status in _LEASE_REFUSED_STATUSES
    )
    failures = sum(1 for item_status in statuses if item_status in _FAILED_STATUSES)
    counts = {key: 0 for key in PI_RUN_COUNT_KEYS}
    gaps: list[str] = []
    diagnostics: list[dict[str, Any]] = []
    seen_diagnostics: set[str] = set()
    for item in sessions:
        for key in PI_RUN_COUNT_KEYS:
            counts[key] += int((item.get("counts") or {}).get(key, 0) or 0)
        gaps.extend(str(value) for value in item.get("gaps", ()) if value)
        if item.get("status") in _FAILED_STATUSES and item.get("reason_code"):
            gaps.append(str(item["reason_code"]))
        diagnostic = item.get("error_diagnostics")
        if isinstance(diagnostic, Mapping) and diagnostic:
            rendered = dict(diagnostic)
            fingerprint = json.dumps(rendered, sort_keys=True, separators=(",", ":"), default=str)
            if fingerprint not in seen_diagnostics:
                seen_diagnostics.add(fingerprint)
                diagnostics.append(rendered)
    diagnostics.sort(key=_gap_diagnostic_key)
    return PiRunReport(
        sessions=tuple(sessions),
        counts=counts,
        gaps=tuple(gaps),
        failures=failures,
        healthy=healthy,
        lease_refused=lease_refused,
        gap_diagnostics=tuple(diagnostics),
    )
