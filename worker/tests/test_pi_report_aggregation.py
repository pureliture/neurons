"""Contract tests: PiRunReport renders the legacy CLI report unchanged."""
from __future__ import annotations

from typing import Any

from agent_knowledge.llm_brain_core import couchdb_projection_cli
from agent_knowledge.llm_brain_core.pi_compact.correction_cli import (
    PI_PIPELINE_SCHEMA_VERSION,
)
from agent_knowledge.llm_brain_core.pi_compact.report import (
    PiRunReport,
    aggregate_pi_run_report,
)

PROJECT = "neurons"
META: dict[str, Any] = {
    "schema_version": couchdb_projection_cli.COUCHDB_GRAPH_PROJECTION_SCHEMA_VERSION,
    "projection_schema_version": couchdb_projection_cli.PROJECTION_SCHEMA_VERSION,
    "pi_schema_version": PI_PIPELINE_SCHEMA_VERSION,
    "run_ref": "run:test",
    "project": PROJECT,
    "project_ref": couchdb_projection_cli._project_ref(PROJECT),
    "provider": "pi",
    "source_lane": "jsonl",
    "runtime_lock_enabled": False,
    "elapsed_ms": 12,
}


def _legacy_report(sessions: list[dict[str, Any]]) -> dict[str, Any]:
    """The exact aggregation formerly inlined in run_pi_backfill."""
    statuses = [str(item.get("status") or "failed") for item in sessions]
    healthy = [status for status in statuses if status in {"ok", "already_running"}]
    if not statuses or not healthy:
        status = "failed"
    elif len(healthy) == len(statuses):
        status = "ok"
    else:
        status = "partial"
    counts = {
        "windows_sliced": 0,
        "windows_extracted": 0,
        "windows_reused": 0,
        "windows_resumed": 0,
        "windows_promoted": 0,
        "model_calls": 0,
        "cursor_advances": 0,
    }
    gaps: list[str] = []
    for item in sessions:
        for key in counts:
            counts[key] += int((item.get("counts") or {}).get(key, 0) or 0)
        gaps.extend(str(value) for value in item.get("gaps", ()) if value)
        if item.get("status") in {"gap", "failed"} and item.get("reason_code"):
            gaps.append(str(item["reason_code"]))
    failures = sum(1 for item_status in statuses if item_status in {"gap", "failed"})
    return {
        "schema_version": META["schema_version"],
        "projection_schema_version": META["projection_schema_version"],
        "status": status,
        "run_ref": META["run_ref"],
        "canonical_counts": {
            "source_snapshots": len(sessions),
            "eligible_snapshots": len(healthy),
            "selected_snapshots": len(sessions),
        },
        "filters": {
            "project_set": bool(META["project"]),
            "project_ref": META["project_ref"],
            "provider": META["provider"],
        },
        "selection": {"unresolved_snapshots": failures},
        "limit": 0,
        "truncated": False,
        "graph_enabled": True,
        "target_extraction_level": "pi_window",
        "runtime_lock": {"enabled": False, "acquired": False},
        "scheduler": {
            "persistent_cursor_enabled": False,
            "scope_ref": "",
            "cursor_offset": 0,
            "cursor_advance": 0,
        },
        "projection": {
            "attempted": len(sessions),
            "projected": counts["windows_promoted"],
            "duplicates": counts["windows_reused"] + counts["windows_resumed"],
            "skipped_resumed": 0,
            "skipped_disabled": 0,
            "skipped_inconsistent": 0,
            "skipped_deferred": 0,
            "failed": failures,
            "failure_rate": (failures / len(sessions)) if sessions else 0.0,
            "stopped_after_max_projects": False,
        },
        "metrics": {"elapsed_total_ms": META["elapsed_ms"]},
        "by_provider": {},
        "project_count": 1 if META["project"] else 0,
        "pi": {
            "schema_version": META["pi_schema_version"],
            "engine": "pi_window_pipeline",
            "source_lane": META["source_lane"],
            "counts": counts,
            "gaps": sorted(set(gaps)),
        },
        "raw_paths_printed": False,
    }


def test_public_safety_rules_are_aggregated_without_untrusted_values() -> None:
    sessions = [
        {"status": "failed", "public_safe_rule": "private_path"},
        {"status": "failed", "public_safe_rule": "private_path"},
        {"status": "failed", "public_safe_rule": "secret_assignment"},
        {"status": "failed", "public_safe_rule": "UNTRUSTED_VALUE"},
    ]
    report = aggregate_pi_run_report(sessions).to_dict(**META)
    assert report["pi"]["public_safe_rules"] == {
        "private_path": 2,
        "secret_assignment": 1,
    }
    assert "UNTRUSTED_VALUE" not in str(report)


def test_output_diagnostics_reject_untrusted_fields_and_bad_fingerprints() -> None:
    valid = {"output_bytes": 17, "output_sha256": "a" * 64, "elapsed_ms": 3,
             "finish_reason": "length", "raw_output": "private synthetic output"}
    sessions = [{"status": "failed", "output_diagnostics": valid},
                {"status": "failed", "output_diagnostics": {**valid, "output_sha256": "secret"}}]
    diagnostics = aggregate_pi_run_report(sessions).to_dict(**META)["pi"]["output_diagnostics"]
    assert diagnostics == [{key: valid[key] for key in ("output_bytes", "output_sha256", "elapsed_ms", "finish_reason")}]
    assert "private synthetic output" not in repr(diagnostics)


def test_timeout_diagnostics_allow_elapsed_without_fabricated_output() -> None:
    sessions = [{"status": "failed", "output_diagnostics": {"elapsed_ms": 10, "raw_output": "private synthetic output"}}]
    diagnostics = aggregate_pi_run_report(sessions).to_dict(**META)["pi"]["output_diagnostics"]
    assert diagnostics == [{"elapsed_ms": 10}]


def test_all_ok_matches_legacy_report() -> None:
    sessions: list[dict[str, Any]] = [
        {
            "status": "ok",
            "counts": {
                "windows_sliced": 3,
                "windows_extracted": 2,
                "windows_promoted": 2,
                "model_calls": 2,
                "cursor_advances": 2,
            },
            "gaps": [],
        },
        {
            "status": "already_running",
            "counts": {"windows_reused": 1, "windows_resumed": 1},
            "gaps": [],
        },
    ]
    aggregated = aggregate_pi_run_report(sessions)
    report = aggregated.to_dict(**META)

    assert isinstance(aggregated, PiRunReport)
    assert report == _legacy_report(sessions)
    assert report["status"] == "ok"
    assert report["canonical_counts"] == {
        "source_snapshots": 2,
        "eligible_snapshots": 2,
        "selected_snapshots": 2,
    }
    assert report["projection"]["failed"] == 0
    assert report["pi"]["counts"]["windows_promoted"] == 2
    assert report["pi"]["gaps"] == []


def test_partial_matches_legacy_report() -> None:
    sessions: list[dict[str, Any]] = [
        {
            "status": "ok",
            "counts": {"windows_promoted": 1, "cursor_advances": 1},
            "gaps": ["slice-gap"],
        },
        {
            "status": "gap",
            "reason_code": "wire_gap",
            "counts": {"windows_sliced": 2},
            "gaps": [],
        },
        {
            "status": "failed",
            "reason_code": "pipeline_error",
            "counts": {"model_calls": 1},
            "gaps": ["failed-gap"],
        },
    ]
    report = aggregate_pi_run_report(sessions).to_dict(**META)

    assert report == _legacy_report(sessions)
    assert report["status"] == "partial"
    assert report["canonical_counts"]["eligible_snapshots"] == 1
    assert report["selection"] == {"unresolved_snapshots": 2}
    assert report["projection"]["failed"] == 2
    assert report["projection"]["failure_rate"] == 2 / 3
    assert report["pi"]["gaps"] == ["failed-gap", "pipeline_error", "slice-gap", "wire_gap"]


def test_failed_and_gaps_match_legacy_report() -> None:
    sessions: list[dict[str, Any]] = [
        {
            "status": "gap",
            "reason_code": "pi_delivery_wire_unredacted",
            "counts": {},
            "gaps": ["gap-a", "gap-a"],
        },
        {
            "status": "failed",
            "reason_code": "pipeline_error",
            "counts": {"windows_reused": 2, "windows_resumed": 3},
            "gaps": ["gap-b"],
        },
        {"status": "failed", "counts": {}, "gaps": []},
    ]
    report = aggregate_pi_run_report(sessions).to_dict(**META)

    assert report == _legacy_report(sessions)
    assert report["status"] == "failed"
    assert report["canonical_counts"]["eligible_snapshots"] == 0
    assert report["projection"]["attempted"] == 3
    assert report["projection"]["duplicates"] == 5
    assert report["projection"]["failed"] == 3
    assert report["projection"]["failure_rate"] == 1.0
    assert report["pi"]["gaps"] == [
        "gap-a",
        "gap-b",
        "pi_delivery_wire_unredacted",
        "pipeline_error",
    ]


def test_empty_run_matches_legacy_report() -> None:
    sessions: list[dict[str, Any]] = []
    report = aggregate_pi_run_report(sessions).to_dict(**META)

    assert report == _legacy_report(sessions)
    assert report["status"] == "failed"
    assert report["projection"]["failure_rate"] == 0.0
    assert report["pi"]["gaps"] == []
