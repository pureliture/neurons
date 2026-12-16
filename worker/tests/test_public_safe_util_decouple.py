"""Guard the public-safe helper API and its compatibility re-exports.

The ingress and delivery modules consume these helpers without depending on the
llm_brain_core implementation.
"""

from __future__ import annotations

import ast
from pathlib import Path


def test_public_safe_util_has_helpers_and_util_reexports():
    from agent_knowledge import public_safe_util as ps
    from agent_knowledge.llm_brain_core import _util

    for name in (
        "ensure_public_safe",
        "hash_payload",
        "public_safe_text",
        "require_sha256",
        "SafeErrorClass",
        "SafeErrorCode",
        "SafeErrorParam",
        "SafeErrorStep",
        "SafeErrorType",
        "SafeReasonCode",
        "classify_safe_error_class",
        "classify_safe_error_code",
        "classify_safe_error_param",
        "classify_safe_error_step",
        "classify_safe_error_type",
        "classify_safe_reason_code",
        "extract_safe_error_diagnostics",
        "format_safe_reason_code",
        "sanitize_http_status",
        "sanitize_structured_reason_code",
    ):
        assert hasattr(ps, name), f"public_safe_util missing {name}"
        # llm_brain_core._util keeps re-exporting the SAME objects (back-compat)
        assert getattr(_util, name) is getattr(ps, name)


def test_public_safe_util_stays_leaf_without_llm_brain_or_cli_dependencies():
    from agent_knowledge import public_safe_util as ps

    source_path = Path(ps.__file__).resolve()
    tree = ast.parse(source_path.read_text(encoding="utf-8"))
    forbidden_roots = {
        "llm_brain_core",
        "couchdb_source",
        "graphiti_core",
        "neo4j",
        "openai",
    }
    violations: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                parts = set(alias.name.split("."))
                if parts & forbidden_roots:
                    violations.append(f"L{node.lineno}: import {alias.name}")
        elif isinstance(node, ast.ImportFrom):
            module_name = node.module or ""
            parts = set(module_name.split("."))
            if parts & forbidden_roots:
                violations.append(f"L{node.lineno}: from {module_name} import ...")

    assert violations == []
    assert not (source_path.parent / "llm_brain_core" / "error_codes.py").exists()


def test_safe_gap_diagnostic_and_error_class_fallbacks_are_closed():
    from agent_knowledge import public_safe_util as ps
    from agent_knowledge.llm_brain_core.pi_compact.neo4j_store import (
        PiFactOwnershipConflictError,
        PiStoreError,
    )

    assert ps.classify_safe_error_class(PiStoreError("synthetic")) == "PiStoreError"
    assert ps.classify_safe_error_class(PiFactOwnershipConflictError("synthetic")) == "PiFactOwnershipConflictError"

    class CypherSyntaxError(Exception):
        pass

    class OperationalError(Exception):
        pass

    class ClientError(Exception):
        pass

    class SyntheticClientFailure(ClientError):
        pass

    AliceKimDiabetesLeakError = type("AliceKimDiabetesLeakError", (Exception,), {})
    assert ps.classify_safe_error_class(CypherSyntaxError("synthetic")) == "CypherSyntaxError"
    assert ps.classify_safe_error_class(OperationalError("synthetic")) == "OperationalError"
    assert ps.classify_safe_error_class(SyntheticClientFailure("synthetic")) == "ClientError"
    assert ps.classify_safe_error_class(AliceKimDiabetesLeakError("synthetic")) == "UnclassifiedError"

    secret = "synthetic-secret-value"
    try:
        try:
            raise PiStoreError(secret)
        except PiStoreError as exc:
            raise PiStoreError("outer") from exc
    except PiStoreError as exc:
        exc.http_status = 429
        diagnostic = ps.build_safe_gap_diagnostic(exc, stage="graph_stage")

    assert diagnostic["error_class"] == "PiStoreError"
    assert diagnostic["reason_code"] == "PiStoreError:http_429"
    assert diagnostic["http_status"] == 429
    assert diagnostic["stage"] == "graph_stage"
    assert "top_frame" in diagnostic
    assert "/" not in diagnostic["top_frame"]
    assert "\\" not in diagnostic["top_frame"]
    assert diagnostic["top_frame"].count(":") == 1
    serialized = repr(diagnostic)
    assert secret not in serialized
    assert "agent_knowledge" not in diagnostic["top_frame"]


def test_safe_gap_diagnostic_helpers_are_reexported():
    from agent_knowledge import public_safe_util as ps
    from agent_knowledge.llm_brain_core import _util

    assert _util.build_safe_gap_diagnostic is ps.build_safe_gap_diagnostic
    assert _util.extract_safe_top_frame is ps.extract_safe_top_frame


def test_safe_gap_diagnostic_preserves_explicit_reason_codes():
    from agent_knowledge import public_safe_util as ps
    from agent_knowledge.llm_brain_core.pi_compact.extractor import PiRpcError

    rate_limited = ps.build_safe_gap_diagnostic(
        PiRpcError("x", reason_code="pi_rpc_rate_limited", http_status=429)
    )
    assert rate_limited["reason_code"] == "pi_rpc_rate_limited"
    assert rate_limited["http_status"] == 429

    pipeline = ps.build_safe_gap_diagnostic(
        RuntimeError("x"), reason_code="pi_pipeline_error", stage="pipeline"
    )
    assert pipeline["reason_code"] == "pi_pipeline_error"
    assert pipeline["stage"] == "pipeline"


def test_safe_gap_diagnostic_passes_only_allowlisted_count_kind_details():
    from agent_knowledge import public_safe_util as ps
    from agent_knowledge.llm_brain_core.pi_compact.neo4j_store import PiStoreError

    exc = PiStoreError(
        "synthetic",
        detail_kind="support_rows_count_mismatch",
        expected_count=2,
        actual_count=1,
    )
    diagnostic = ps.build_safe_gap_diagnostic(exc, stage="graph_stage")
    assert diagnostic["detail_kind"] == "support_rows_count_mismatch"
    assert diagnostic["expected_count"] == 2
    assert diagnostic["actual_count"] == 1

    secret = "sha256:" + "7" * 64
    cases = (
        (
            PiStoreError("synthetic", detail_kind=secret, expected_count=123, actual_count=456),
            None,
        ),
        (
            PiStoreError("synthetic", detail_kind="support_scope_mismatch", expected_count=True, actual_count=-2),
            "support_scope_mismatch",
        ),
        (
            PiStoreError("synthetic"),
            None,
        ),
    )
    for exc, expected_kind in cases:
        diagnostic = ps.build_safe_gap_diagnostic(exc, stage="graph_stage")
        assert diagnostic.get("detail_kind") == expected_kind
        assert secret not in repr(diagnostic)
        assert "expected_count" not in diagnostic
        assert "actual_count" not in diagnostic


def test_safe_gap_diagnostic_rejects_non_integer_counts_without_leaking_values():
    from agent_knowledge import public_safe_util as ps
    from agent_knowledge.llm_brain_core.pi_compact.neo4j_store import PiStoreError

    leaked = "sha256:" + "8" * 64
    exc = PiStoreError(
        "synthetic",
        detail_kind="support_operation_mismatch",
        expected_count=leaked,
        actual_count=1.5,
    )
    diagnostic = ps.build_safe_gap_diagnostic(exc, stage="graph_stage")
    assert diagnostic["detail_kind"] == "support_operation_mismatch"
    assert "expected_count" not in diagnostic
    assert "actual_count" not in diagnostic
    assert leaked not in repr(diagnostic)


def test_safe_gap_diagnostic_allows_timeline_receipt_error_and_detail_kinds():
    from agent_knowledge import public_safe_util as ps
    from agent_knowledge.postgres_store.pi_checkpoint_store import PiTimelineReceiptError

    allowed_kinds = (
        "timeline_receipt_missing",
        "timeline_receipt_unpromoted_only",
        "timeline_receipt_non_committed_only",
        "timeline_receipt_epoch_ahead",
        "timeline_receipt_output_join_mismatch",
        "timeline_receipt_version_scope_mismatch",
    )
    for kind in allowed_kinds:
        exc = PiTimelineReceiptError(
            "secret-raw-session-value-must-not-leak",
            detail_kind=kind,
            expected_count=2,
            actual_count=0,
        )
        diagnostic = ps.build_safe_gap_diagnostic(
            exc, reason_code="pi_timeline_projection_failed", stage="timeline"
        )
        assert diagnostic["reason_code"] == "pi_timeline_projection_failed"
        assert diagnostic["error_class"] == "PiTimelineReceiptError"
        assert diagnostic["detail_kind"] == kind
        assert diagnostic["expected_count"] == 2
        assert diagnostic["actual_count"] == 0
        assert diagnostic["stage"] == "timeline"
        assert "secret-raw-session-value-must-not-leak" not in repr(diagnostic)

    rejected = PiTimelineReceiptError(
        "secret",
        detail_kind="sha256:" + "9" * 64,
        expected_count=1,
        actual_count=0,
    )
    diagnostic = ps.build_safe_gap_diagnostic(
        rejected, reason_code="pi_timeline_projection_failed", stage="timeline"
    )
    assert diagnostic["error_class"] == "PiTimelineReceiptError"
    assert "detail_kind" not in diagnostic
    assert "expected_count" not in diagnostic
    assert "actual_count" not in diagnostic


def test_safe_diagnostics_preserve_couch_feed_reasons_and_allowlisted_details():
    from agent_knowledge import public_safe_util as ps
    from agent_knowledge.couchdb_source.couchdb_http_store import CouchDBError
    from agent_knowledge.llm_brain_core.pi_compact.couchdb_feed import CouchFeedError

    feed_cases = (
        ("pi_scan_index_unavailable", "feed_explain_method_missing"),
        ("pi_scan_index_key_mismatch", "feed_scan_project_key_mismatch"),
        ("pi_scan_index_order_violation", "feed_scan_order_violation"),
        ("pi_cursor_invalid", "feed_cursor_parse_error"),
        ("role_structure_missing", "feed_snapshot_ordinal_regressed"),
        ("no_dialogue_turns", "feed_snapshot_turns_empty"),
        ("conversation_chunks_missing", "feed_snapshot_turns_empty"),
        ("conversation_chunks_unparseable", "feed_snapshot_turns_empty"),
        ("feed_ordinal_retry_later", "feed_snapshot_ordinal_duplicate"),
    )
    assert (
        ps.classify_safe_reason_code(ps.SafeReasonCode.FEED_ORDINAL_RETRY_LATER.value)
        == ps.SafeReasonCode.FEED_ORDINAL_RETRY_LATER
    )
    for reason_code, detail_kind in feed_cases:
        exc = CouchFeedError(
            reason_code,
            detail_kind=detail_kind,
            expected_count=3,
            actual_count=1,
        )
        diag = ps.extract_safe_error_diagnostics(exc)
        assert diag == {
            "error_class": "CouchFeedError",
            "reason_code": reason_code,
            "detail_kind": detail_kind,
            "expected_count": 3,
            "actual_count": 1,
        }
        gap = ps.build_safe_gap_diagnostic(exc, stage="load_source")
        assert gap["error_class"] == "CouchFeedError"
        assert gap["reason_code"] == reason_code
        assert gap["detail_kind"] == detail_kind
        assert gap["expected_count"] == 3
        assert gap["actual_count"] == 1
        assert gap["stage"] == "load_source"

    cause = CouchDBError("secret /Users/alice token=xyz", status_code=503)
    try:
        try:
            raise cause
        except CouchDBError as inner:
            raise CouchFeedError(
                "pi_scan_index_unavailable",
                detail_kind="feed_http_5xx",
                expected_count=1,
                actual_count=0,
            ) from inner
    except CouchFeedError as wrapped:
        http_diag = ps.extract_safe_error_diagnostics(wrapped)
        http_gap = ps.build_safe_gap_diagnostic(wrapped, stage="load_source")

    assert http_diag == {
        "error_class": "CouchFeedError",
        "reason_code": "CouchFeedError:http_503:pi_scan_index_unavailable",
        "http_status": 503,
        "detail_kind": "feed_http_5xx",
        "expected_count": 1,
        "actual_count": 0,
    }
    assert ps.sanitize_structured_reason_code(http_diag["reason_code"]) == (
        "CouchFeedError:http_503:pi_scan_index_unavailable"
    )
    assert http_gap["reason_code"] == "CouchFeedError:http_503:pi_scan_index_unavailable"
    assert http_gap["http_status"] == 503
    assert http_gap["detail_kind"] == "feed_http_5xx"
    assert "/Users/alice" not in repr(http_diag)
    assert "token=xyz" not in repr(http_diag)

    secret_detail = "sha256:" + "a" * 64
    for bad_exc in (
        CouchFeedError(
            "pi_scan_index_unavailable",
            detail_kind=secret_detail,
            expected_count=2,
            actual_count=1,
        ),
        CouchFeedError(
            "pi_scan_index_unavailable",
            detail_kind="feed_store_error",
            expected_count=True,  # type: ignore[arg-type]
            actual_count=-1,
        ),
        CouchFeedError(
            "pi_scan_index_unavailable",
            detail_kind="feed_store_error",
            expected_count="secret-key-value",  # type: ignore[arg-type]
            actual_count="2",  # type: ignore[arg-type]
        ),
    ):
        bad_diag = ps.extract_safe_error_diagnostics(bad_exc)
        assert bad_diag["reason_code"] == "pi_scan_index_unavailable"
        assert "expected_count" not in bad_diag
        assert "actual_count" not in bad_diag
        assert secret_detail not in repr(bad_diag)
        assert "secret-key-value" not in repr(bad_diag)
        if bad_exc.detail_kind == secret_detail:
            assert "detail_kind" not in bad_diag


def test_safe_diagnostics_sanitize_json_diag_strictly():
    from agent_knowledge import public_safe_util as ps
    from agent_knowledge.llm_brain_core.pi_compact.extractor import PiRpcError
    from agent_knowledge.llm_brain_core.pi_compact.neo4j_store import PiStoreError

    raw_diag = {
        "length_bucket": "257_1024",
        "leading_char_class": "x",
        "trailing_char_class": "}",
        "balanced_brace_count": 2,
        "parsed_object_count": 2,
        "schema_object_count": 1,
        "unclosed_brace_depth": 0,
        "brace_balanced": True,
        "raw_body_snippet": "SECRET_RAW_TOKEN /Users/alice/private.jsonl",
        "stages": {
            "direct_parse": False,
            "looks_truncated": False,
            "secret_stage": True,
            "top_level_balanced": "not-a-bool",
        },
    }
    exc = PiRpcError(
        "secret-raw-message",
        reason_code=ps.SafeReasonCode.PI_RPC_INVALID_JSON.value,
        detail_kind="pi_rpc_json_malformed",
        json_diag=raw_diag,
    )
    diag = ps.extract_safe_error_diagnostics(exc)
    gap = ps.build_safe_gap_diagnostic(exc, stage="extract")
    for container in (diag, gap):
        assert "json_diag" in container
        sanitized = container["json_diag"]
        assert sanitized == {
            "length_bucket": "257_1024",
            "leading_char_class": "x",
            "trailing_char_class": "}",
            "balanced_brace_count": 2,
            "parsed_object_count": 2,
            "schema_object_count": 1,
            "unclosed_brace_depth": 0,
            "brace_balanced": True,
            "stages": {
                "direct_parse": False,
                "looks_truncated": False,
            },
        }
        assert "SECRET_RAW_TOKEN" not in repr(container)
        assert "/Users/alice" not in repr(container)

    non_json_exc = PiRpcError(
        "truncated",
        reason_code=ps.SafeReasonCode.PI_RPC_TRUNCATED.value,
        detail_kind="pi_rpc_stop_reason_length",
        json_diag=raw_diag,
    )
    assert "json_diag" not in ps.build_safe_gap_diagnostic(non_json_exc, stage="extract")

    bad_types_exc = PiRpcError(
        "malformed",
        reason_code=ps.SafeReasonCode.PI_RPC_INVALID_JSON.value,
        detail_kind="pi_rpc_json_malformed",
        json_diag={
            "length_bucket": "raw-secret-bucket",
            "leading_char_class": "SECRET",
            "balanced_brace_count": True,
            "parsed_object_count": -1,
            "brace_balanced": 1,
            "stages": {"direct_parse": 1},
        },
    )
    assert "json_diag" not in ps.build_safe_gap_diagnostic(bad_types_exc, stage="extract")
    assert "json_diag" not in ps.build_safe_gap_diagnostic(
        PiStoreError("x", detail_kind="support_scope_mismatch"), stage="graph_stage"
    )


def test_pi_alldocs_reason_codes_and_detail_kinds_are_closed_allowlist_members():
    from agent_knowledge import public_safe_util as ps
    from agent_knowledge.llm_brain_core.pi_compact.couchdb_feed import CouchFeedError

    for reason in (
        "pi_alldocs_unavailable",
        "pi_alldocs_order_violation",
        "pi_alldocs_doc_mismatch",
        "pi_alldocs_config_conflict",
    ):
        assert ps.classify_safe_reason_code(reason) == reason

    for detail_kind in (
        "feed_alldocs_method_missing",
        "feed_alldocs_doc_shape",
        "feed_alldocs_page_overflow",
        "feed_alldocs_row_invalid",
        "feed_alldocs_range_violation",
        "feed_alldocs_order_violation",
        "feed_alldocs_doc_id_mismatch",
        "feed_cursor_mode_mismatch",
    ):
        diagnostic = ps.extract_safe_error_diagnostics(
            CouchFeedError(
                "pi_alldocs_unavailable",
                detail_kind=detail_kind,
                expected_count=2,
                actual_count=1,
            )
        )
        assert diagnostic["detail_kind"] == detail_kind
        assert diagnostic["expected_count"] == 2
        assert diagnostic["actual_count"] == 1


def test_pg_extraction_save_error_and_plan_skip_reasons_are_public_safe():
    from agent_knowledge import public_safe_util as ps
    from agent_knowledge.postgres_store.pi_checkpoint_store import PiExtractionSaveError

    for reason in (
        "plan_hash_invalid",
        "session_doc_missing",
        "session_doc_invalid",
        "duplicate_resolved_session_identity",
        "scope_filter_excluded",
    ):
        assert ps.classify_safe_reason_code(reason) == reason

    pg_save_kinds = (
        "pg_save_output_version_mismatch",
        "pg_save_registry_unavailable",
        "pg_save_lease_missing_or_expired",
        "pg_save_lease_cursor_stale",
        "pg_save_output_missing_after_insert",
        "pg_save_output_scope_conflict",
        "pg_save_output_content_conflict",
        "pg_save_lease_expired_after_insert",
    )
    for kind in pg_save_kinds:
        exc = PiExtractionSaveError(
            "secret-raw-session-hash-sha256:" + "a" * 64,
            detail_kind=kind,
        )
        diagnostic = ps.build_safe_gap_diagnostic(exc, stage="pg_save")
        assert diagnostic["error_class"] == "PiExtractionSaveError"
        assert diagnostic["reason_code"] == "PiExtractionSaveError"
        assert diagnostic["detail_kind"] == kind
        assert diagnostic["stage"] == "pg_save"
        assert "secret-raw-session-hash" not in repr(diagnostic)

    rejected = PiExtractionSaveError("secret", detail_kind="sha256:" + "f" * 64)
    rejected_diag = ps.build_safe_gap_diagnostic(rejected, stage="pg_save")
    assert rejected_diag["error_class"] == "PiExtractionSaveError"
    assert "detail_kind" not in rejected_diag


def test_safe_gap_diagnostic_allows_version_snapshot_error_and_detail_kinds():
    from agent_knowledge import public_safe_util as ps
    from agent_knowledge.postgres_store.pi_checkpoint_store import PiVersionSnapshotError

    assert ps.SafeErrorClass.PI_VERSION_SNAPSHOT_ERROR.value == "PiVersionSnapshotError"
    detail_kinds = (
        "pi_version_snapshot_row_missing",
        "pi_version_snapshot_state_draining",
        "pi_version_snapshot_state_invalid",
        "pi_version_snapshot_row_invalid",
        "pi_version_snapshot_version_key_invalid",
        "pi_version_snapshot_generation_invalid",
        "pi_version_snapshot_epoch_invalid",
    )
    for kind in detail_kinds:
        exc = PiVersionSnapshotError(
            "raw project and sha256:" + "a" * 64,
            detail_kind=kind,
            expected_count=5,
            actual_count=1,
        )
        diagnostic = ps.build_safe_gap_diagnostic(exc, stage="reconcile")
        assert diagnostic["error_class"] == "PiVersionSnapshotError"
        assert diagnostic["reason_code"] == "PiVersionSnapshotError"
        assert diagnostic["detail_kind"] == kind
        assert diagnostic["expected_count"] == 5
        assert diagnostic["actual_count"] == 1
        assert diagnostic["stage"] == "reconcile"
        assert "raw project" not in repr(diagnostic)
        assert "sha256:" not in repr(diagnostic)

    rejected = PiVersionSnapshotError(
        "raw detail", detail_kind="sha256:" + "f" * 64, expected_count=5, actual_count=0
    )
    rejected_diag = ps.build_safe_gap_diagnostic(rejected, stage="reconcile")
    assert rejected_diag["error_class"] == "PiVersionSnapshotError"
    assert "detail_kind" not in rejected_diag
    assert "expected_count" not in rejected_diag
    assert "actual_count" not in rejected_diag


def test_pi_schema_evidence_and_public_safety_detail_kinds_are_allowlisted():
    from agent_knowledge import public_safe_util as ps
    from agent_knowledge.llm_brain_core.pi_compact.extractor import PiRpcError

    for detail_kind in (
        "pi_rpc_schema_type_mismatch",
        "pi_rpc_schema_unexpected_field",
        "pi_rpc_schema_missing_field",
        "pi_rpc_schema_length_invalid",
        "pi_rpc_public_safety_rejected",
        "pi_rpc_evidence_missing",
        "pi_rpc_evidence_ordinal_invalid",
        "pi_rpc_evidence_base_indeterminate",
        "pi_rpc_evidence_quote_ambiguous",
    ):
        exc = PiRpcError("synthetic", detail_kind=detail_kind, expected_count=1, actual_count=0)
        direct = ps.extract_safe_error_diagnostics(exc)
        gap = ps.build_safe_gap_diagnostic(exc, stage="extract")
        assert direct["detail_kind"] == detail_kind
        assert gap["detail_kind"] == detail_kind
        assert gap["expected_count"] == 1
        assert gap["actual_count"] == 0


def test_feed_exclusion_detail_kinds_are_allowlisted_and_closed():
    from agent_knowledge import public_safe_util as ps

    allowed = (
        "feed_body_missing",
        "feed_legacy_session_mismatch",
        "feed_turn_header_missing",
        "feed_role_marker_missing",
        "feed_turn_range_mismatch",
        "feed_split_part_invalid",
        "feed_front_matter_invalid",
        "feed_chunk_session_mismatch",
        "feed_chunk_format_unknown",
        "feed_zero_dialogue_records",
        "feed_split_incomplete",
        "feed_dialogue_boundary_missing",
        "feed_system_only",
        "feed_dialogue_empty",
        "feed_exclusion_unclassified",
    )
    for detail_kind in allowed:
        exc = ValueError("synthetic")
        exc.detail_kind = detail_kind  # type: ignore[attr-defined]
        direct = ps.extract_safe_error_diagnostics(exc)
        assert direct["detail_kind"] == detail_kind

    for bogus in (
        "user: raw private text",
        "sha256:" + "a" * 64,
        "feed_role_marker_missing; DROP",
        "/private/path/to/transcript.jsonl",
    ):
        exc = ValueError(bogus)
        exc.detail_kind = bogus  # type: ignore[attr-defined]
        direct = ps.extract_safe_error_diagnostics(exc)
        gap = ps.build_safe_gap_diagnostic(exc, stage="load_source")
        assert "detail_kind" not in direct
        assert "detail_kind" not in gap
        assert bogus not in str(direct)
        assert bogus not in str(gap)
