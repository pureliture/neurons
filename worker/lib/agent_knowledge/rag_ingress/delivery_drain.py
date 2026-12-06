"""M8.1 worker drain seam: pull retryable delivery_jobs through DeliveryExecutor.

dry-run-first by contract:
- ``dry_run=True`` (default) performs NO claim, NO state-DB mutation, NO backend
  call. It selects pending jobs plus retryable jobs whose durable backoff is due,
  then runs only the read-only payload availability gate (Slice A), so an
  operator can see whether a drain would even have payloads to deliver.
- live (``dry_run=False``) requires an injected backend and is reached only from
  the operator-gated CLI path (explicit approval record). Live selection is
  candidate-bound: explicit job ids plus the digest of their exact state rows
  must match, and each execution claim carries the selected row version. Other
  due jobs outside that approved candidate set are never executed.
- Each job goes through ``DeliveryExecutor.execute_once`` (claim -> submit
  outside the transaction -> evidence). Bounded by ``limit`` and
  ``max_runtime_seconds``.

No LaunchAgent/cron/server path imports this module; default runtime never drains.
The report contains counts/booleans/digests only -- never job ids, payload bodies,
or paths.
"""

from __future__ import annotations

import hashlib
import json
import time
from datetime import datetime, timezone

from .delivery_payload_gate import PAYLOAD_OK, resolve_delivery_payload
from .delivery_executor import DeliveryBackend, DeliveryExecutor
from .state_db import RAGIngressStateDB

_BLOCKED_OUTCOMES = {"claim_rejected", "stale_owner_rejected"}
_EXECUTABLE_STATUSES = ("replayable", "failed_retryable", "pending")


def _json_dumps(value) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def _normalized_job_ids(job_ids) -> tuple[str, ...]:
    if isinstance(job_ids, str):
        job_ids = (job_ids,)
    return tuple(dict.fromkeys(str(job_id or "") for job_id in job_ids if str(job_id or "")))


def drain_candidate_digest(rows: list[dict]) -> str:
    """Digest the exact approved row versions, not merely their identifiers."""
    stable = [
        {
            "job_id": str(row.get("job_id") or ""),
            "idempotency_key": str(row.get("idempotency_key") or ""),
            "payload_hash": str(row.get("payload_hash") or ""),
            "status": str(row.get("status") or ""),
            "updated_at": str(row.get("updated_at") or ""),
        }
        for row in rows
    ]
    return "sha256:" + hashlib.sha256(_json_dumps(stable).encode("utf-8")).hexdigest()


def drain_pending_deliveries(
    *,
    state_db: RAGIngressStateDB,
    backend: DeliveryBackend | None = None,
    lease_owner: str = "m8_drain",
    limit: int = 10,
    dry_run: bool = True,
    max_attempts: int = 3,
    max_runtime_seconds: float = 300.0,
    job_ids: tuple[str, ...] = (),
    expected_candidate_set_digest: str = "",
    now: datetime | None = None,
) -> dict:
    selection_time = now or datetime.now(timezone.utc)
    normalized_job_ids = _normalized_job_ids(job_ids)
    selected: list[dict] = []
    for status in _EXECUTABLE_STATUSES:
        remaining = max(int(limit) - len(selected), 0)
        if remaining <= 0:
            break
        selected.extend(
            state_db.list_delivery_jobs(
                status=status,
                limit=remaining,
                due_at=selection_time,
                job_ids=normalized_job_ids,
            )
        )

    digest = drain_candidate_digest(selected)
    selection_blockers: list[str] = []
    requested_missing_count = 0
    requested_not_due_count = 0
    if normalized_job_ids:
        selected_ids = {str(row.get("job_id") or "") for row in selected}
        if len(normalized_job_ids) > int(limit):
            selection_blockers.append("candidate_limit_exceeded")
        for job_id in normalized_job_ids:
            row = state_db.get_delivery_job(job_id)
            if row is None:
                requested_missing_count += 1
            elif job_id not in selected_ids:
                requested_not_due_count += 1
        if requested_missing_count:
            selection_blockers.append("candidate_job_missing")
        if requested_not_due_count:
            selection_blockers.append("candidate_job_not_due")

    if not dry_run:
        if not normalized_job_ids:
            selection_blockers.append("job_ids_required")
        if not expected_candidate_set_digest:
            selection_blockers.append("candidate_set_digest_required")
        elif expected_candidate_set_digest != digest:
            selection_blockers.append("candidate_set_digest_mismatch")

    payload_available = 0
    payload_missing = 0
    payload_hash_mismatch = 0
    for row in selected:
        _payload, gate = resolve_delivery_payload(
            state_db,
            idempotency_key=str(row.get("idempotency_key") or ""),
            expected_payload_hash=str(row.get("payload_hash") or ""),
        )
        if gate == PAYLOAD_OK:
            payload_available += 1
        elif gate == "payload_missing":
            payload_missing += 1
        else:
            payload_hash_mismatch += 1

    blockers: list[str] = list(selection_blockers)
    if payload_missing:
        blockers.append("delivery_payload_missing")
    if payload_hash_mismatch:
        blockers.append("delivery_payload_hash_mismatch")

    claimed = 0
    executed = 0
    succeeded = 0
    retryable = 0
    quarantined = 0
    blocked = 0
    runtime_exceeded = False
    submit_attempted = False
    if not dry_run:
        if backend is None:
            raise ValueError("live drain requires a delivery backend")
        executor = DeliveryExecutor(state_db=state_db, backend=backend, lease_owner=lease_owner)
        started = time.monotonic()
        if not selection_blockers:
            for row in selected:
                if time.monotonic() - started > max_runtime_seconds:
                    runtime_exceeded = True
                    blockers.append("max_runtime_exceeded")
                    break
                receipt = executor.execute_once_with_receipt(
                    str(row["job_id"]),
                    now=selection_time,
                    max_attempts=max_attempts,
                    expected_updated_at=str(row.get("updated_at") or ""),
                )
                outcome = receipt.status
                submit_attempted = submit_attempted or receipt.submit_attempted
                executed += 1
                if outcome in _BLOCKED_OUTCOMES:
                    blocked += 1
                    blocker = (
                        "candidate_row_version_mismatch"
                        if outcome == "stale_owner_rejected"
                        else "delivery_claim_rejected"
                    )
                    if blocker not in blockers:
                        blockers.append(blocker)
                    continue
                claimed += 1
                if outcome == "succeeded":
                    succeeded += 1
                elif outcome == "quarantined":
                    quarantined += 1
                else:
                    retryable += 1

    if dry_run:
        execution_status = "dry_run"
    elif blockers and (succeeded or retryable or quarantined):
        execution_status = "partial_failure"
    elif blockers:
        execution_status = "blocked"
    else:
        execution_status = "executed"

    return {
        "schema_version": "agent_knowledge_rag_ingress_delivery_drain.v1",
        "dry_run": bool(dry_run),
        "selected_count": len(selected),
        "requested_job_count": len(normalized_job_ids),
        "candidate_missing_count": requested_missing_count,
        "candidate_not_due_count": requested_not_due_count,
        "candidate_set_digest": digest,
        "payload_available_count": payload_available,
        "payload_missing_count": payload_missing,
        "payload_hash_mismatch_count": payload_hash_mismatch,
        "claimed_count": claimed,
        "executed_count": executed,
        "succeeded_count": succeeded,
        "retryable_count": retryable,
        "quarantined_count": quarantined,
        "blocked_count": blocked,
        "runtime_exceeded": runtime_exceeded,
        "blockers": blockers,
        "execution_status": execution_status,
        "mutation_performed": bool(claimed),
        "network_used": bool(not dry_run and submit_attempted),
        "raw_ids_printed": False,
        "raw_paths_printed": False,
    }
