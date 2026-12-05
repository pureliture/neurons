"""Aggregation of Pi backfill session reports into one public run report.

This module is the single owner of status, failure, gap and count rollups.
The projection CLI delegates to it so no aggregation remains in the CLI.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from ...public_safe_util import PI_PUBLIC_SAFE_RULES

PI_RUN_COUNT_KEYS: tuple[str, ...] = (
    "windows_sliced",
    "windows_extracted",
    "windows_reused",
    "windows_resumed",
    "windows_promoted",
    "model_calls",
    "cursor_advances",
)

_HEALTHY_STATUSES = frozenset({"ok", "already_running"})
_FAILED_STATUSES = frozenset({"gap", "failed"})


def safe_output_diagnostics(value: Any) -> dict[str, Any] | None:
    """Accept only fixed-shape, content-free model output measurements."""
    if not isinstance(value, dict):
        return None
    size, digest, elapsed = (value.get(k) for k in ("output_bytes", "output_sha256", "elapsed_ms"))
    if type(elapsed) is not int or elapsed < 0:
        return None
    result = {"elapsed_ms": elapsed}
    if size is not None or digest is not None:
        if not (type(size) is int and size >= 0 and isinstance(digest, str)
                and len(digest) == 64 and all(c in "0123456789abcdef" for c in digest)):
            return None
        result.update(output_bytes=size, output_sha256=digest)
    if value.get("finish_reason") in ("stop", "length", "toolUse", "error", "aborted"):
        result["finish_reason"] = value["finish_reason"]
    return result


@dataclass(frozen=True)
class PiRunReport:
    """Derived aggregation of one Pi backfill run."""

    sessions: tuple[Mapping[str, Any], ...]
    counts: dict[str, int]
    gaps: tuple[str, ...]
    failures: int
    healthy: int

    @property
    def status(self) -> str:
        total = len(self.sessions)
        if not total or not self.healthy:
            return "failed"
        if self.healthy == total:
            return "ok"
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
        rules = {
            rule: sum(1 for item in self.sessions if item.get("public_safe_rule") == rule)
            for rule in sorted(PI_PUBLIC_SAFE_RULES)
            if any(item.get("public_safe_rule") == rule for item in self.sessions)
        }
        diagnostics = [safe for item in self.sessions
                       if (safe := safe_output_diagnostics(item.get("output_diagnostics"))) is not None]
        return {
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
                "gaps": sorted(set(self.gaps)),
                **({"public_safe_rules": rules} if rules else {}),
                **({"output_diagnostics": diagnostics} if diagnostics else {}),
            },
            "raw_paths_printed": False,
        }


def aggregate_pi_run_report(
    sessions: Sequence[Mapping[str, Any]],
) -> PiRunReport:
    """Aggregate pipeline session reports into a single PiRunReport."""
    statuses = [str(item.get("status") or "failed") for item in sessions]
    healthy = sum(1 for item_status in statuses if item_status in _HEALTHY_STATUSES)
    failures = sum(1 for item_status in statuses if item_status in _FAILED_STATUSES)
    counts = {key: 0 for key in PI_RUN_COUNT_KEYS}
    gaps: list[str] = []
    for item in sessions:
        for key in PI_RUN_COUNT_KEYS:
            counts[key] += int((item.get("counts") or {}).get(key, 0) or 0)
        gaps.extend(str(value) for value in item.get("gaps", ()) if value)
        if item.get("status") in _FAILED_STATUSES and item.get("reason_code"):
            gaps.append(str(item["reason_code"]))
    return PiRunReport(
        sessions=tuple(sessions),
        counts=counts,
        gaps=tuple(gaps),
        failures=failures,
        healthy=healthy,
    )
