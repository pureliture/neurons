from __future__ import annotations

import json
import math
import re
from datetime import datetime, timezone
from pathlib import Path


TRANSCRIPT_MIGRATION_APPROVAL_SCHEMA_VERSION = "agent_knowledge_live_approval.v2"
_SHA256_RE = re.compile(r"^sha256:[0-9a-f]{64}$")
_ALLOWED_WATCH_POLICIES = frozenset({"observe_bounded", "paused"})


class ApprovalError(ValueError):
    pass


def validate_memory_enqueue_approval(
    path: Path | str | None,
    *,
    operation: str,
    command_argv: list[str],
) -> dict:
    if not path:
        raise ApprovalError("approval is required")
    approval_path = Path(path)
    _reject_secret_approval_path(approval_path)
    try:
        payload = json.loads(approval_path.read_text(encoding="utf-8"))
    except FileNotFoundError as exc:
        raise ApprovalError("approval file not found") from exc
    except OSError as exc:
        raise ApprovalError("approval file could not be read") from exc
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise ApprovalError("approval file must be valid JSON") from exc
    if payload.get("schema_version") != "agent_knowledge_live_approval.v1":
        raise ApprovalError("unsupported approval schema")
    if not _approval_operation_matches(payload, operation):
        raise ApprovalError("approval operation mismatch")
    operator_approval = payload.get("operator_approval") or {}
    if operator_approval.get("approved") is not True:
        raise ApprovalError("live approval is not approved")
    if payload.get("redaction_required") is not True:
        raise ApprovalError("redaction is required")
    _validated_timeout_seconds(payload)
    if not payload.get("rollback_or_abort_criteria"):
        raise ApprovalError("abort criteria are required")
    approved_argv = (payload.get("command") or {}).get("argv")
    if approved_argv != command_argv:
        raise ApprovalError("approval argv mismatch")
    return payload


def validate_native_memory_sync_approval(
    path: Path | str | None,
    *,
    operation: str,
    memory_id: str,
    command_argv: list[str],
) -> dict:
    payload = validate_memory_enqueue_approval(path, operation=operation, command_argv=command_argv)
    target = payload.get("target") or {}
    if target.get("memory_id") != memory_id:
        raise ApprovalError("approval memory_id mismatch")
    return payload


def validate_goal3_live_approval(
    path: Path | str | None,
    *,
    operation: str,
    dataset_id: str,
    index_base_url: str,
    command_argv: list[str],
    project: str | None = None,
    max_wait_seconds: float | None = None,
) -> dict:
    """Live-mutation approval gate for GC executors (dataset/url-bound + argv match).

    Vendored from the source monolith's live_smoke validator so the neuron GC
    runners (session_memory_gc / transcript_volume_gc / transcript_session_gc) can
    execute behind an operator-approved runtime contract. Reuses this module's
    schema/operation/secret-path helpers; binds the approval to the exact dataset,
    base URL, and argv so an unapproved or mismatched invocation fails closed.
    """
    if not path:
        raise ApprovalError("approval is required")
    approval_path = Path(path)
    _reject_secret_approval_path(approval_path)
    try:
        payload = json.loads(approval_path.read_text(encoding="utf-8"))
    except FileNotFoundError as exc:
        raise ApprovalError("approval file not found") from exc
    except OSError as exc:
        raise ApprovalError("approval file could not be read") from exc
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise ApprovalError("approval file must be valid JSON") from exc
    if payload.get("schema_version") != "agent_knowledge_live_approval.v1":
        raise ApprovalError("unsupported approval schema")
    if not _approval_operation_matches(payload, operation):
        raise ApprovalError("approval operation mismatch")
    operator_approval = payload.get("operator_approval") or {}
    if operator_approval.get("approved") is not True:
        raise ApprovalError("live approval is not approved")
    if payload.get("redaction_required") is not True:
        raise ApprovalError("redaction is required")
    if not payload.get("rollback_or_abort_criteria"):
        raise ApprovalError("abort criteria are required")
    timeout_seconds = _validated_timeout_seconds(payload)
    target = payload.get("target") or {}
    if target.get("dataset_id") != dataset_id:
        raise ApprovalError("approval dataset_id mismatch")
    if str(target.get("index_base_url") or "").rstrip("/") != index_base_url.rstrip("/"):
        raise ApprovalError("approval index_base_url mismatch")
    if project is not None and target.get("project") and target.get("project") != project:
        raise ApprovalError("approval project mismatch")
    if max_wait_seconds is not None and float(max_wait_seconds) > timeout_seconds:
        raise ApprovalError("timeout_seconds is below command wait bound")
    approved_argv = (payload.get("command") or {}).get("argv")
    if approved_argv != command_argv:
        raise ApprovalError("approval argv mismatch")
    return payload


def _reject_secret_approval_path(path: Path) -> None:
    parts = set(path.parts)
    if ".openclaw" in parts and "private" in parts:
        raise ApprovalError("approval path boundary rejected private OpenClaw path")
    if path.name == "secrets.json":
        raise ApprovalError("approval path boundary rejected secret approval path")


def _validated_timeout_seconds(payload: dict) -> float:
    raw_timeout = payload.get("timeout_seconds")
    if isinstance(raw_timeout, bool):
        raise ApprovalError("timeout_seconds must be a positive finite number")
    try:
        timeout_seconds = float(raw_timeout or 0)
    except (TypeError, ValueError) as exc:
        # Never include the malformed source value in an error that may reach a
        # live CLI traceback or structured failure report.
        raise ApprovalError("timeout_seconds must be a positive finite number") from exc
    if not math.isfinite(timeout_seconds) or timeout_seconds <= 0:
        raise ApprovalError("timeout_seconds must be a positive finite number")
    return timeout_seconds


def _approval_operation_matches(payload: dict, operation: str) -> bool:
    if payload.get("operation") == operation:
        return True
    operations = payload.get("operations")
    return isinstance(operations, list) and operation in operations


def _require_sha256_token(value: object, field_name: str) -> str:
    if not isinstance(value, str) or _SHA256_RE.fullmatch(value) is None:
        raise ApprovalError(f"{field_name} must be a sha256:<hex> token")
    return value


def _require_non_empty_str(value: object, field_name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ApprovalError(f"{field_name} is required")
    return value


def _require_int(value: object, field_name: str, *, minimum: int = 0) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
        raise ApprovalError(f"{field_name} must be an integer >= {minimum}")
    return value


def _require_positive_finite(value: object, field_name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ApprovalError(f"{field_name} must be a positive finite number")
    number = float(value)
    if not math.isfinite(number) or number <= 0:
        raise ApprovalError(f"{field_name} must be a positive finite number")
    return number


def _parse_aware_utc_timestamp(value: object, field_name: str) -> datetime:
    raw = _require_non_empty_str(value, field_name)
    try:
        parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ApprovalError(f"{field_name} must be an ISO-8601 timestamp") from exc
    if parsed.tzinfo is None:
        raise ApprovalError(f"{field_name} must include timezone offset")
    return parsed.astimezone(timezone.utc)


def validate_transcript_migration_approval(
    path: Path | str | None,
    *,
    operation: str,
    command_argv: list[str],
    couchdb_url_fingerprint: str,
    couchdb_db: str,
    target_manifest_sha256: str,
    batch_id: str,
    couchdb_instance_start_time: str | None = None,
    requested_sessions: int | None = None,
    requested_max_docs: int | None = None,
    requested_writes_per_sec: float | None = None,
    now_utc: datetime | None = None,
) -> dict:
    """Validate v2 live-execution approval for transcript migration/rollback.

    Separates live execution approval from code/file approval and enforces
    target DB identity, frozen manifest hash, batch bounds, numeric abort
    thresholds, concurrency=1, concurrent-writer control, and expiry.
    """
    if not path:
        raise ApprovalError("approval is required")
    approval_path = Path(path)
    _reject_secret_approval_path(approval_path)
    try:
        payload = json.loads(approval_path.read_text(encoding="utf-8"))
    except FileNotFoundError as exc:
        raise ApprovalError("approval file not found") from exc
    except OSError as exc:
        raise ApprovalError("approval file could not be read") from exc
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise ApprovalError("approval file must be valid JSON") from exc
    if not isinstance(payload, dict):
        raise ApprovalError("approval payload must be an object")

    if payload.get("schema_version") != TRANSCRIPT_MIGRATION_APPROVAL_SCHEMA_VERSION:
        raise ApprovalError("unsupported approval schema")
    if not _approval_operation_matches(payload, operation):
        raise ApprovalError("approval operation mismatch")
    operator_approval = payload.get("operator_approval")
    if not isinstance(operator_approval, dict) or operator_approval.get("approved") is not True:
        raise ApprovalError("live approval is not approved")
    if payload.get("redaction_required") is not True:
        raise ApprovalError("redaction is required")
    _validated_timeout_seconds(payload)

    expires_at = _parse_aware_utc_timestamp(payload.get("expires_at_utc"), "expires_at_utc")
    current_utc = (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
    if expires_at <= current_utc:
        raise ApprovalError("approval has expired")

    _require_non_empty_str(payload.get("code_change_approval_ref"), "code_change_approval_ref")

    approved_argv = (payload.get("command") or {}).get("argv") if isinstance(payload.get("command"), dict) else None
    if approved_argv != command_argv:
        raise ApprovalError("approval argv mismatch")

    target = payload.get("target")
    if not isinstance(target, dict):
        raise ApprovalError("approval target is required")
    expected_url_fp = _require_sha256_token(
        couchdb_url_fingerprint, "expected couchdb_url_fingerprint"
    )
    approved_url_fp = _require_sha256_token(
        target.get("couchdb_url_fingerprint"), "target.couchdb_url_fingerprint"
    )
    if approved_url_fp != expected_url_fp:
        raise ApprovalError("approval couchdb_url_fingerprint mismatch")
    approved_db = _require_non_empty_str(target.get("couchdb_db"), "target.couchdb_db")
    if approved_db != couchdb_db:
        raise ApprovalError("approval couchdb_db mismatch")
    approved_instance_start = _require_non_empty_str(
        target.get("couchdb_instance_start_time"), "target.couchdb_instance_start_time"
    )
    if (
        couchdb_instance_start_time is not None
        and approved_instance_start != couchdb_instance_start_time
    ):
        raise ApprovalError("approval couchdb_instance_start_time mismatch")
    expected_manifest_sha = _require_sha256_token(
        target_manifest_sha256, "expected target_manifest_sha256"
    )
    approved_manifest_sha = _require_sha256_token(
        target.get("target_manifest_sha256"), "target.target_manifest_sha256"
    )
    if approved_manifest_sha != expected_manifest_sha:
        raise ApprovalError("approval target_manifest_sha256 mismatch")
    approved_batch_id = _require_non_empty_str(target.get("batch_id"), "target.batch_id")
    if approved_batch_id != batch_id:
        raise ApprovalError("approval batch_id mismatch")

    limits = payload.get("limits")
    if not isinstance(limits, dict):
        raise ApprovalError("approval limits are required")
    max_sessions = _require_int(limits.get("max_sessions"), "limits.max_sessions", minimum=1)
    max_docs = _require_int(limits.get("max_docs"), "limits.max_docs", minimum=1)
    max_writes_per_sec = _require_positive_finite(
        limits.get("max_writes_per_sec"), "limits.max_writes_per_sec"
    )
    concurrency = _require_int(limits.get("concurrency"), "limits.concurrency", minimum=1)
    if concurrency != 1:
        raise ApprovalError("limits.concurrency must equal 1")
    if requested_sessions is not None:
        req_sessions = _require_int(requested_sessions, "requested sessions", minimum=0)
        if req_sessions > max_sessions:
            raise ApprovalError("requested sessions exceed approved limits.max_sessions")
    if requested_max_docs is not None:
        req_max_docs = _require_int(requested_max_docs, "requested max_docs", minimum=0)
        if req_max_docs > max_docs:
            raise ApprovalError("requested max_docs exceeds approved limits.max_docs")
    if requested_writes_per_sec is not None:
        req_rate = _require_positive_finite(
            requested_writes_per_sec, "requested max_writes_per_sec"
        )
        if req_rate > max_writes_per_sec:
            raise ApprovalError("requested max_writes_per_sec exceeds approved limits.max_writes_per_sec")

    thresholds = payload.get("abort_thresholds")
    if not isinstance(thresholds, dict):
        raise ApprovalError("approval abort_thresholds are required")
    _require_int(thresholds.get("max_errors"), "abort_thresholds.max_errors", minimum=0)
    _require_int(thresholds.get("max_conflicts"), "abort_thresholds.max_conflicts", minimum=0)
    max_leak_blocked = _require_int(
        thresholds.get("max_leak_blocked"), "abort_thresholds.max_leak_blocked", minimum=0
    )
    if max_leak_blocked != 0:
        raise ApprovalError("abort_thresholds.max_leak_blocked must be 0")
    _require_int(thresholds.get("max_http_5xx"), "abort_thresholds.max_http_5xx", minimum=0)
    _require_positive_finite(
        thresholds.get("max_p95_latency_ms"), "abort_thresholds.max_p95_latency_ms"
    )

    writer_control = payload.get("concurrent_writer_control")
    if not isinstance(writer_control, dict):
        raise ApprovalError("approval concurrent_writer_control is required")
    if writer_control.get("acknowledged") is not True:
        raise ApprovalError("concurrent_writer_control must be acknowledged")
    watch_policy = writer_control.get("watch_policy")
    if watch_policy not in _ALLOWED_WATCH_POLICIES:
        raise ApprovalError("concurrent_writer_control.watch_policy is invalid")
    if operation == "transcript_migration_rollback" and watch_policy != "paused":
        raise ApprovalError("rollback requires concurrent_writer_control.watch_policy == 'paused'")
    if writer_control.get("ingress_overlap_checked") is not True:
        raise ApprovalError("concurrent_writer_control.ingress_overlap_checked must be true")

    return payload
