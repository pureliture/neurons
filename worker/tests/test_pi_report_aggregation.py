"""Contract tests for PiRunReport aggregation and public rendering."""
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


def _expected_report(sessions: list[dict[str, Any]]) -> dict[str, Any]:
    """Expected public rendering for the current aggregation contract."""
    statuses = [str(item.get("status") or "failed") for item in sessions]
    healthy_count = sum(1 for status in statuses if status == "ok")
    lease_refused_count = sum(1 for status in statuses if status == "already_running")
    retry_later_count = sum(1 for status in statuses if status == "retry_later")
    if not statuses:
        status = "failed"
    elif healthy_count == len(statuses):
        status = "ok"
    elif lease_refused_count == len(statuses):
        status = "already_running"
    elif not healthy_count:
        status = "failed"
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
        if item.get("status") in {"gap", "failed", "retry_later"} and item.get("reason_code"):
            gaps.append(str(item["reason_code"]))
    failures = sum(1 for item_status in statuses if item_status in {"gap", "failed"})
    pg_only_count = sum(
        1 for item in sessions if item.get("promotion_stage") == "pg_only"
    )
    graph_promoted_count = sum(
        1
        for item in sessions
        if item.get("status") == "ok" and item.get("promotion_stage") != "pg_only"
    )
    return {
        "schema_version": META["schema_version"],
        "projection_schema_version": META["projection_schema_version"],
        "status": status,
        "run_ref": META["run_ref"],
        "canonical_counts": {
            "source_snapshots": len(sessions),
            "eligible_snapshots": healthy_count,
            "selected_snapshots": len(sessions),
        },
        "filters": {
            "project_set": bool(META["project"]),
            "project_ref": META["project_ref"],
            "provider": META["provider"],
        },
        "selection": {"unresolved_snapshots": failures + retry_later_count},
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
            "skipped_deferred": retry_later_count,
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
            "session_counts": {
                "total": len(sessions),
                "healthy": healthy_count,
                "graph_promoted": graph_promoted_count,
                "pg_only": pg_only_count,
                "retry_later": retry_later_count,
                "lease_refused": lease_refused_count,
                "failed": failures,
                "incomplete": (
                    len(sessions)
                    - healthy_count
                    - lease_refused_count
                    - failures
                    - retry_later_count
                ),
            },
            "gaps": sorted(set(gaps)),
        },
        "raw_paths_printed": False,
    }


def test_all_ok_matches_expected_report() -> None:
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
            "status": "ok",
            "counts": {"windows_reused": 1, "windows_resumed": 1},
            "gaps": [],
        },
    ]
    aggregated = aggregate_pi_run_report(sessions)
    report = aggregated.to_dict(**META)

    assert isinstance(aggregated, PiRunReport)
    assert report == _expected_report(sessions)
    assert report["status"] == "ok"
    assert report["canonical_counts"] == {
        "source_snapshots": 2,
        "eligible_snapshots": 2,
        "selected_snapshots": 2,
    }
    assert report["projection"]["failed"] == 0
    assert report["pi"]["counts"]["windows_promoted"] == 2
    assert report["pi"]["gaps"] == []


def test_mixed_ok_and_already_running_is_partial_and_counted_separately() -> None:
    sessions: list[dict[str, Any]] = [
        {"status": "ok", "counts": {"windows_promoted": 1}, "gaps": []},
        {"status": "already_running", "counts": {}, "gaps": []},
    ]

    aggregated = aggregate_pi_run_report(sessions)
    report = aggregated.to_dict(**META)

    assert report == _expected_report(sessions)
    assert aggregated.healthy == 1
    assert aggregated.lease_refused == 1
    assert report["status"] == "partial"
    assert report["canonical_counts"]["eligible_snapshots"] == 1
    assert report["projection"]["failed"] == 0
    assert report["pi"]["session_counts"] == {
        "total": 2,
        "healthy": 1,
        "graph_promoted": 1,
        "pg_only": 0,
        "retry_later": 0,
        "lease_refused": 1,
        "failed": 0,
        "incomplete": 0,
    }


def test_all_already_running_is_not_ok_or_failed() -> None:
    sessions: list[dict[str, Any]] = [
        {"status": "already_running", "counts": {}, "gaps": []},
        {"status": "already_running", "counts": {}, "gaps": []},
    ]

    report = aggregate_pi_run_report(sessions).to_dict(**META)

    assert report == _expected_report(sessions)
    assert report["status"] == "already_running"
    assert report["canonical_counts"]["eligible_snapshots"] == 0
    assert report["selection"] == {"unresolved_snapshots": 0}
    assert report["projection"]["failed"] == 0
    assert report["projection"]["failure_rate"] == 0.0
    assert report["pi"]["session_counts"] == {
        "total": 2,
        "healthy": 0,
        "graph_promoted": 0,
        "pg_only": 0,
        "retry_later": 0,
        "lease_refused": 2,
        "failed": 0,
        "incomplete": 0,
    }


def test_lease_refusal_plus_incomplete_is_failed() -> None:
    sessions: list[dict[str, Any]] = [
        {"status": "already_running", "counts": {}, "gaps": []},
        {"status": "busy", "counts": {}, "gaps": []},
    ]

    report = aggregate_pi_run_report(sessions).to_dict(**META)

    assert report == _expected_report(sessions)
    assert report["status"] == "failed"
    assert report["canonical_counts"]["eligible_snapshots"] == 0
    assert report["pi"]["session_counts"] == {
        "total": 2,
        "healthy": 0,
        "graph_promoted": 0,
        "pg_only": 0,
        "retry_later": 0,
        "lease_refused": 1,
        "failed": 0,
        "incomplete": 1,
    }


def test_partial_matches_expected_report() -> None:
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

    assert report == _expected_report(sessions)
    assert report["status"] == "partial"
    assert report["canonical_counts"]["eligible_snapshots"] == 1
    assert report["selection"] == {"unresolved_snapshots": 2}
    assert report["projection"]["failed"] == 2
    assert report["projection"]["failure_rate"] == 2 / 3
    assert report["pi"]["gaps"] == ["failed-gap", "pipeline_error", "slice-gap", "wire_gap"]


def test_failed_and_gaps_match_expected_report() -> None:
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

    assert report == _expected_report(sessions)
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


def test_empty_run_matches_expected_report() -> None:
    sessions: list[dict[str, Any]] = []
    report = aggregate_pi_run_report(sessions).to_dict(**META)

    assert report == _expected_report(sessions)
    assert report["status"] == "failed"
    assert report["projection"]["failure_rate"] == 0.0
    assert report["pi"]["gaps"] == []


def test_gap_diagnostics_are_aggregated_sorted_and_deduplicated() -> None:
    first = {
        "reason_code": "PiStoreError",
        "error_class": "PiStoreError",
        "stage": "graph_stage",
        "top_frame": "neo4j_store.py:stage_operation",
        "http_status": 500,
    }
    second = {
        "reason_code": "pi_timeline_projection_failed",
        "error_class": "RuntimeError",
        "stage": "timeline",
        "top_frame": "couchdb_backfill.py:_project_timeline",
    }
    sessions = [
        {"status": "failed", "counts": {}, "gaps": [], "error_diagnostics": second},
        {"status": "failed", "counts": {}, "gaps": [], "error_diagnostics": first},
        {"status": "failed", "counts": {}, "gaps": [], "error_diagnostics": dict(first)},
    ]
    report = aggregate_pi_run_report(sessions).to_dict(**META)
    assert report["pi"]["gap_diagnostics"] == sorted(
        [first, second], key=lambda item: (item["reason_code"], item["error_class"], item.get("stage", ""), item.get("top_frame", ""), item.get("http_status", 0))
    )


def test_gap_diagnostics_use_detail_counts_as_deterministic_tie_breakers() -> None:
    base = {
        "reason_code": "PiStoreError",
        "error_class": "PiStoreError",
        "stage": "graph_stage",
        "top_frame": "neo4j_store.py:_validated_supports",
        "detail_kind": "support_operation_mismatch",
        "expected_count": 3,
    }
    first = {**base, "actual_count": 1}
    second = {**base, "actual_count": 2}
    sessions = [
        {"status": "failed", "counts": {}, "gaps": [], "error_diagnostics": second},
        {"status": "failed", "counts": {}, "gaps": [], "error_diagnostics": first},
        {"status": "failed", "counts": {}, "gaps": [], "error_diagnostics": dict(first)},
    ]

    report = aggregate_pi_run_report(sessions).to_dict(**META)

    assert report["pi"]["gap_diagnostics"] == [first, second]


def test_retry_later_never_counts_as_healthy_and_pg_only_is_separated_from_graph_promoted() -> None:
    only_retry_later = aggregate_pi_run_report(
        [
            {
                "status": "retry_later",
                "reason_code": "feed_ordinal_retry_later",
                "promotion_stage": "retry_later",
                "counts": {},
                "gaps": ["feed_ordinal_retry_later"],
            }
        ]
    ).to_dict(**META)
    assert only_retry_later["status"] == "failed"
    assert only_retry_later["canonical_counts"]["eligible_snapshots"] == 0
    assert only_retry_later["projection"]["skipped_deferred"] == 1
    assert only_retry_later["selection"] == {"unresolved_snapshots": 1}
    assert only_retry_later["pi"]["session_counts"] == {
        "total": 1,
        "healthy": 0,
        "graph_promoted": 0,
        "pg_only": 0,
        "retry_later": 1,
        "lease_refused": 0,
        "failed": 0,
        "incomplete": 0,
    }

    mixed = aggregate_pi_run_report(
        [
            {
                "status": "ok",
                "promotion_stage": "graph_promoted",
                "counts": {"windows_promoted": 1},
                "gaps": [],
            },
            {
                "status": "ok",
                "promotion_stage": "pg_only",
                "counts": {"windows_blocked": 1, "windows_promoted": 0},
                "gaps": [],
            },
            {
                "status": "retry_later",
                "reason_code": "role_structure_missing",
                "promotion_stage": "retry_later",
                "counts": {},
                "gaps": ["feed_ordinal_retry_later"],
            },
        ]
    ).to_dict(**META)
    assert mixed["status"] == "partial"
    assert mixed["canonical_counts"]["eligible_snapshots"] == 2
    assert mixed["projection"]["skipped_deferred"] == 1
    assert mixed["selection"] == {"unresolved_snapshots": 1}
    assert mixed["pi"]["session_counts"] == {
        "total": 3,
        "healthy": 2,
        "graph_promoted": 1,
        "pg_only": 1,
        "retry_later": 1,
        "lease_refused": 0,
        "failed": 0,
        "incomplete": 0,
    }
    assert "feed_ordinal_retry_later" in mixed["pi"]["gaps"]
    assert "role_structure_missing" in mixed["pi"]["gaps"]



def test_aggregate_sums_couchdb_http_blocks_and_ignores_invalid_values() -> None:
    report = aggregate_pi_run_report(
        [
            {
                "status": "ok",
                "counts": {},
                "couchdb_http": {
                    "requests": 3,
                    "response_bytes": 300,
                    "wait_ms": 7,
                    "by_op": {
                        "POST /{db}/_find": {
                            "requests": 3,
                            "response_bytes": 300,
                            "wait_ms": 7,
                        }
                    },
                },
            },
            {
                "status": "ok",
                "counts": {},
                "couchdb_http": {
                    "requests": -1,
                    "response_bytes": True,
                    "wait_ms": "9",
                    "by_op": {
                        "GET /{db}/{doc}": {
                            "requests": 2,
                            "response_bytes": 40,
                            "wait_ms": 1,
                        },
                        "POST /{db}/_find": "invalid-bucket",
                    },
                },
            },
            {"status": "ok", "counts": {}},
        ]
    ).to_dict(**META)
    assert report["metrics"]["couchdb_http"] == {
        "requests": 3,
        "response_bytes": 300,
        "wait_ms": 7,
        "by_op": {
            "POST /{db}/_find": {"requests": 3, "response_bytes": 300, "wait_ms": 7},
            "GET /{db}/{doc}": {"requests": 2, "response_bytes": 40, "wait_ms": 1},
        },
    }
    assert report["metrics"]["elapsed_total_ms"] == 12


def test_aggregate_omits_couchdb_http_metric_without_blocks() -> None:
    report = aggregate_pi_run_report(
        [{"status": "ok", "counts": {}}]
    ).to_dict(**META)
    assert "couchdb_http" not in report["metrics"]


def test_gap_diagnostics_key_is_omitted_when_absent() -> None:
    report = aggregate_pi_run_report([
        {"status": "ok", "counts": {}, "gaps": []},
    ]).to_dict(**META)
    assert "gap_diagnostics" not in report["pi"]
    assert "skipped_operations" not in report["pi"]


def test_skipped_operations_are_aggregated_sorted_and_sanitized() -> None:
    raw_session_a = "sha256:" + "a" * 64
    raw_session_b = "sha256:" + "b" * 64
    raw_secret_op = "secret-raw-operation-value"
    sessions = [
        {
            "status": "ok",
            "session_ref": raw_session_b,
            "counts": {"windows_promoted": 1},
            "gaps": [],
            "skipped_operations": [
                {
                    "operation_ref": raw_secret_op,
                    "window_ref": "raw-window-id",
                    "stage": "graph_stage",
                    "reason_code": "PiFactOwnershipConflictError",
                },
                {
                    "operation_ref": raw_secret_op,
                    "window_ref": "raw-window-id",
                    "stage": "graph_stage",
                    "reason_code": "PiFactOwnershipConflictError",
                },
            ],
        },
        {
            "status": "ok",
            "source": {"session_id_hash": raw_session_a},
            "counts": {},
            "gaps": [],
            "skipped_operations": [
                {
                    "operation_ref": "ref:" + "1" * 24,
                    "window_ref": "ref:" + "2" * 24,
                    "stage": "resume_stage",
                    "reason_code": "PiFactOwnershipConflictError",
                }
            ],
        },
    ]

    report = aggregate_pi_run_report(sessions).to_dict(**META)
    assert report["status"] == "ok"
    skipped = report["pi"]["skipped_operations"]
    assert len(skipped) == 2
    assert [entry["session_ref"] for entry in skipped] == sorted(entry["session_ref"] for entry in skipped)
    rendered = str(skipped)
    assert raw_session_a not in rendered
    assert raw_session_b not in rendered
    assert raw_secret_op not in rendered
    assert "raw-window-id" not in rendered
    assert all(entry["session_ref"].startswith("ref:") for entry in skipped)
    by_session = {entry["session_ref"]: entry["operations"] for entry in skipped}
    assert any(
        ops == [{
            "operation_ref": "ref:" + "1" * 24,
            "window_ref": "ref:" + "2" * 24,
            "stage": "resume_stage",
            "reason_code": "PiFactOwnershipConflictError",
        }]
        for ops in by_session.values()
    )
    assert all(len(ops) == 1 for ops in by_session.values())


def test_gap_diagnostics_preserve_dedup_and_sort_json_diag() -> None:
    base = {
        "reason_code": "pi_rpc_invalid_json",
        "error_class": "PiRpcError",
        "stage": "extract",
        "top_frame": "extractor.py:_parse_json_object",
        "detail_kind": "pi_rpc_json_malformed",
    }
    first = {
        **base,
        "json_diag": {
            "length_bucket": "1_64",
            "leading_char_class": "x",
            "trailing_char_class": "x",
            "balanced_brace_count": 0,
            "brace_balanced": True,
        },
    }
    second = {
        **base,
        "json_diag": {
            "length_bucket": "257_1024",
            "leading_char_class": "x",
            "trailing_char_class": "}",
            "balanced_brace_count": 2,
            "brace_balanced": True,
        },
    }
    report = aggregate_pi_run_report(
        [
            {"status": "failed", "counts": {}, "gaps": [], "error_diagnostics": second},
            {"status": "failed", "counts": {}, "gaps": [], "error_diagnostics": first},
            {"status": "failed", "counts": {}, "gaps": [], "error_diagnostics": dict(first)},
        ]
    ).to_dict(**META)
    assert report["pi"]["gap_diagnostics"] == [first, second]


def test_retry_later_never_counts_as_healthy_and_pg_only_is_separated_from_graph_promoted() -> None:
    only_retry_later = aggregate_pi_run_report(
        [
            {
                "status": "retry_later",
                "reason_code": "feed_ordinal_retry_later",
                "promotion_stage": "retry_later",
                "counts": {},
                "gaps": ["feed_ordinal_retry_later"],
            }
        ]
    ).to_dict(**META)
    assert only_retry_later["status"] == "failed"
    assert only_retry_later["canonical_counts"]["eligible_snapshots"] == 0
    assert only_retry_later["projection"]["skipped_deferred"] == 1
    assert only_retry_later["selection"] == {"unresolved_snapshots": 1}
    assert only_retry_later["pi"]["session_counts"] == {
        "total": 1,
        "healthy": 0,
        "graph_promoted": 0,
        "pg_only": 0,
        "retry_later": 1,
        "lease_refused": 0,
        "failed": 0,
        "incomplete": 0,
    }

    mixed = aggregate_pi_run_report(
        [
            {
                "status": "ok",
                "promotion_stage": "graph_promoted",
                "counts": {"windows_promoted": 1},
                "gaps": [],
            },
            {
                "status": "ok",
                "promotion_stage": "pg_only",
                "counts": {"windows_blocked": 1, "windows_promoted": 0},
                "gaps": [],
            },
            {
                "status": "retry_later",
                "reason_code": "role_structure_missing",
                "promotion_stage": "retry_later",
                "counts": {},
                "gaps": ["feed_ordinal_retry_later"],
            },
        ]
    ).to_dict(**META)
    assert mixed["status"] == "partial"
    assert mixed["canonical_counts"]["eligible_snapshots"] == 2
    assert mixed["projection"]["skipped_deferred"] == 1
    assert mixed["selection"] == {"unresolved_snapshots": 1}
    assert mixed["pi"]["session_counts"] == {
        "total": 3,
        "healthy": 2,
        "graph_promoted": 1,
        "pg_only": 1,
        "retry_later": 1,
        "lease_refused": 0,
        "failed": 0,
        "incomplete": 0,
    }
    assert "feed_ordinal_retry_later" in mixed["pi"]["gaps"]
    assert "role_structure_missing" in mixed["pi"]["gaps"]


def test_multiple_parse_failures_aggregate_without_changing_status_gaps_or_cursor(monkeypatch):
    from agent_knowledge.llm_brain_core.pi_compact import couchdb_backfill
    from agent_knowledge.llm_brain_core.pi_compact.couchdb_feed import (
        FeedCursor,
        FeedExclusion,
        FeedSelection,
    )

    session_hash = "sha256:" + "d" * 64
    cursor = FeedCursor.from_scan_position("neurons", session_hash)
    selection = FeedSelection(
        candidates=(),
        exclusions=(
            FeedExclusion(
                session_id_hash=session_hash,
                project="neurons",
                reason_code="role_structure_missing",
                detail_kind="feed_role_marker_missing",
            ),
        ),
        next_cursor=cursor,
        truncated=True,
        scanned_sessions=10,
        excluded_sessions_total=10,
        exclusion_reason_counts=(
            ("conversation_chunks_unparseable", 7),
            ("role_structure_missing", 3),
        ),
        exclusion_detail_counts=(
            ("conversation_chunks_unparseable", "feed_zero_dialogue_records", 7),
            ("role_structure_missing", "feed_exclusion_unclassified", 2),
            ("role_structure_missing", "feed_role_marker_missing", 1),
        ),
        scan_barrier=True,
        scan_barrier_reason_code="role_structure_missing",
    )
    monkeypatch.setattr(
        couchdb_backfill,
        "iter_eligible_session_candidates",
        lambda *args, **kwargs: selection,
    )

    report = couchdb_backfill.run_couchdb_pi_backfill(
        source_store=object(), pg=None, store=None, client=None, dry_run_select=True
    )

    # Verdict/cursor/gap semantics are exactly the pre-detail ones.
    assert report["status"] == "failed"
    assert report["reason_code"] == "role_structure_missing"
    assert report["selection"]["scan_barrier"] is True
    assert report["selection"]["next_cursor"] == cursor.token()
    assert report["selection"]["exclusion_reasons"] == {
        "conversation_chunks_unparseable": 7,
        "role_structure_missing": 3,
    }
    assert report["selection"]["exclusion_detail_counts"] == {
        "conversation_chunks_unparseable": {"feed_zero_dialogue_records": 7},
        "role_structure_missing": {
            "feed_exclusion_unclassified": 2,
            "feed_role_marker_missing": 1,
        },
    }
    # Detail totals reconcile with reason totals for target reasons.
    for reason, total in report["selection"]["exclusion_reasons"].items():
        assert (
            sum(report["selection"]["exclusion_detail_counts"][reason].values())
            == total
        )

    # Aggregation of the resulting per-session outcomes is likewise
    # unchanged: gaps carry reason codes, never detail labels.
    sessions: list[dict[str, Any]] = [
        {"status": "ok", "counts": {"windows_promoted": 1}, "gaps": []},
        {
            "status": "failed",
            "reason_code": "role_structure_missing",
            "counts": {},
            "gaps": ["feed_role_marker_missing"],
        },
        {
            "status": "retry_later",
            "reason_code": "feed_ordinal_retry_later",
            "counts": {},
            "gaps": [],
        },
    ]
    aggregated = aggregate_pi_run_report(sessions).to_dict(**META)
    assert aggregated == _expected_report(sessions)
    assert aggregated["status"] == "partial"
    assert "role_structure_missing" in aggregated["pi"]["gaps"]
    assert "feed_ordinal_retry_later" in aggregated["pi"]["gaps"]
