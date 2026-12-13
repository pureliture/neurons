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
        "classify_safe_detail_kind",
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


def test_safe_diagnostics_classify_couch_feed_errors_and_details():
    from agent_knowledge import public_safe_util as ps
    from agent_knowledge.llm_brain_core.pi_compact.couchdb_feed import CouchFeedError

    feed_reasons = (
        "pi_scan_index_unavailable",
        "pi_scan_index_key_mismatch",
        "pi_scan_index_order_violation",
        "pi_cursor_invalid",
        "role_structure_missing",
        "no_dialogue_turns",
        "conversation_chunks_missing",
    )
    for reason in feed_reasons:
        assert ps.classify_safe_reason_code(reason) == reason
        exc = CouchFeedError(
            reason,
            detail_kind="feed_snapshot_ordinal_regressed",
            expected_count=3,
            actual_count=1,
        )
        diag = ps.extract_safe_error_diagnostics(exc)
        assert diag["error_class"] == "CouchFeedError"
        assert diag["reason_code"] == reason
        assert diag["detail_kind"] == "feed_snapshot_ordinal_regressed"
        assert diag["expected_count"] == 3
        assert diag["actual_count"] == 1

        gap = ps.build_safe_gap_diagnostic(exc, stage="load_source")
        assert gap["error_class"] == "CouchFeedError"
        assert gap["reason_code"] == reason
        assert gap["detail_kind"] == "feed_snapshot_ordinal_regressed"
        assert gap["expected_count"] == 3
        assert gap["actual_count"] == 1
        assert gap["stage"] == "load_source"

    class _HttpCause(RuntimeError):
        def __init__(self, status_code: int) -> None:
            super().__init__("/Users/secret/path")
            self.status_code = status_code

    try:
        try:
            raise _HttpCause(503)
        except _HttpCause as cause:
            raise CouchFeedError(
                "pi_scan_index_unavailable",
                detail_kind="feed_http_5xx",
                expected_count=2,
                actual_count=0,
            ) from cause
    except CouchFeedError as wrapped:
        http_diag = ps.extract_safe_error_diagnostics(wrapped)
        http_gap = ps.build_safe_gap_diagnostic(wrapped, stage="load_source")

    assert http_diag["error_class"] == "CouchFeedError"
    assert http_diag["http_status"] == 503
    assert http_diag["reason_code"] == "CouchFeedError:http_503:pi_scan_index_unavailable"
    assert http_diag["detail_kind"] == "feed_http_5xx"
    assert http_diag["expected_count"] == 2
    assert http_diag["actual_count"] == 0
    assert (
        ps.sanitize_structured_reason_code("CouchFeedError:http_503:pi_scan_index_unavailable")
        == "CouchFeedError:http_503:pi_scan_index_unavailable"
    )
    assert http_gap["reason_code"] == "CouchFeedError:http_503:pi_scan_index_unavailable"
    assert "/Users/" not in repr(http_diag)
    assert "/Users/" not in repr(http_gap)

    assert ps.classify_safe_detail_kind("feed_timeout") == "feed_timeout"
    assert ps.classify_safe_detail_kind("raw:/Users/alice/secret") == ""
    rejected = CouchFeedError(
        "pi_cursor_invalid",
        detail_kind="raw:/Users/alice/secret",
        expected_count=1,
        actual_count=0,
    )
    rejected_diag = ps.extract_safe_error_diagnostics(rejected)
    assert "detail_kind" not in rejected_diag
    assert "expected_count" not in rejected_diag
    assert "actual_count" not in rejected_diag
    assert "alice" not in repr(rejected_diag)
