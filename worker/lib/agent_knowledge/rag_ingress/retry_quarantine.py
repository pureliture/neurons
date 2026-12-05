"""Operator-approved retry lane for terminally quarantined delivery jobs.

A terminal ``quarantined`` delivery job is never re-executed by the canonical
consumer path, even after the quarantine cause is remediated out of band (for
example a store contract violation whose blocking state was since corrected).
Static historical content can never produce a new idempotency key, so without
an explicit re-arm the document is permanently undeliverable. This seam is the
audited escape hatch: it selects quarantined jobs, binds live execution to the
exact candidate set digest, and CAS-guards each transition back to ``pending``
via ``state_db.retry_quarantined_delivery_job``. Execution itself is left to
the canonical ``drain-deliveries`` lane so no delivery logic is duplicated here.

dry-run performs no mutation and reports counts plus the candidate set digest
only -- never raw keys, job ids, bodies, or paths.
"""

from __future__ import annotations

import hashlib
import json
from datetime import datetime


def _json_dumps(value) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def select_retry_candidates(
    state_db,
    *,
    document_kind: str = "",
    target_profile: str = "",
    job_ids: tuple[str, ...] = (),
    limit: int = 50,
) -> list[dict]:
    """Quarantined delivery jobs matching the operator-supplied filters."""
    rows = state_db.list_delivery_jobs(status="quarantined", limit=max(int(limit), 1) * 4)
    selected: list[dict] = []
    wanted = set(job_ids)
    for row in rows:
        if wanted and str(row.get("job_id") or "") not in wanted:
            continue
        if document_kind and str(row.get("document_kind") or "") != document_kind:
            continue
        if target_profile and str(row.get("target_profile") or "") != target_profile:
            continue
        selected.append(row)
        if len(selected) >= limit:
            break
    return selected


def retry_candidate_digest(rows: list[dict]) -> str:
    stable = [
        {
            "job_id": str(row.get("job_id") or ""),
            "idempotency_key": str(row.get("idempotency_key") or ""),
            "payload_hash": str(row.get("payload_hash") or ""),
            "updated_at": str(row.get("updated_at") or ""),
        }
        for row in rows
    ]
    return "sha256:" + hashlib.sha256(_json_dumps(stable).encode("utf-8")).hexdigest()


def retry_quarantined_deliveries(
    state_db,
    *,
    reason: str,
    operator: str,
    document_kind: str = "",
    target_profile: str = "",
    job_ids: tuple[str, ...] = (),
    limit: int = 50,
    dry_run: bool = True,
    expected_candidate_set_digest: str = "",
    max_runtime_seconds: float = 300.0,
    now: datetime | None = None,
) -> dict:
    """Apply or dry-run the quarantine retry for the selected candidate set."""
    started = datetime.now().timestamp()
    selected = select_retry_candidates(
        state_db,
        document_kind=document_kind,
        target_profile=target_profile,
        job_ids=job_ids,
        limit=limit,
    )
    digest = retry_candidate_digest(selected)
    report = {
        "execution_status": "dry_run" if dry_run else "live",
        "candidate_count": len(selected),
        "candidate_set_digest": digest,
        "retried_count": 0,
        "skipped_count": 0,
        "error_count": 0,
        "blockers": [],
        "mutation_performed": False,
    }
    if not selected:
        report["blockers"].append("no_candidates")
        return report
    if dry_run:
        return report
    if not expected_candidate_set_digest:
        report["blockers"].append("candidate_set_digest_required")
        report["execution_status"] = "blocked"
        return report
    if expected_candidate_set_digest != digest:
        report["blockers"].append("candidate_set_digest_mismatch")
        report["execution_status"] = "blocked"
        return report

    for row in selected:
        if datetime.now().timestamp() - started > max_runtime_seconds:
            report["blockers"].append("max_runtime_exceeded")
            report["execution_status"] = "partial_failure"
            break
        try:
            state_db.retry_quarantined_delivery_job(
                str(row["job_id"]),
                expected_updated_at=str(row["updated_at"]),
                reason=reason,
                operator=operator,
                now=now,
            )
            report["retried_count"] += 1
            report["mutation_performed"] = True
        except Exception as exc:  # noqa: BLE001 - per-row isolation; report counts only
            report["error_count"] += 1
            report.setdefault("error_classes", {})
            name = type(exc).__name__
            report["error_classes"][name] = report["error_classes"].get(name, 0) + 1
    else:
        report["execution_status"] = "completed" if not report["error_count"] else "partial_failure"
    return report
