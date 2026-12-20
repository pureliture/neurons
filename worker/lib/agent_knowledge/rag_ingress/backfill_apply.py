"""State DB backfill/accept apply seam.

The M4 ``backfill.plan_backfill_from_payloads`` is a pure dry-run planner (no DB
write). This module applies planned rows to a ``RAGIngressStateDB`` when
``dry_run=False``. It has two distinct call paths: ``StateDBIngressSink`` uses it
as the live canonical accept path for validated ingress payloads, while the
standalone ``rag-ingress-state backfill-apply`` command currently exposes dry-run
planning only because its non-dry-run path is fail-closed. The historical M6
operator-approved migration framing does not describe every current caller.

Scope and safety:
- It writes ONLY to the selected ``RAGIngressStateDB``. It never mutates the legacy
  ledger, the source file queue, or RetiredIndexBridge.
- It is idempotent for identical canonical envelopes: an existing command with
  the same ``idempotencyKey`` and envelope fingerprint is skipped, while a
  mutated envelope re-using the key is reported as a conflict.
- ``dry_run`` performs no DB write and returns the planner counts only.
- The report contains counts and booleans only; it never echoes raw idempotency
  keys, payload hashes, job ids, document bodies, or filesystem paths.
"""

from __future__ import annotations

from pathlib import Path
from typing import Iterable, Mapping

from .backfill import plan_backfill_from_payloads, read_payload_file
from .idempotency import envelope_fingerprint, plain_json_value
from .server_runtime import job_id_for_payload, validate_ingress_payload
from .state_db import (
    CommandResultSpec,
    DeliveryJobSpec,
    DomainRecordSpec,
    RAGIngressStateDB,
)


def read_queue_payloads(queue_root: Path | str) -> list[dict]:
    """Read every ``*.json`` ingress payload under the source queue root (read-only)."""
    root = Path(queue_root)
    payloads: list[dict] = []
    if not root.exists():
        return payloads
    for path in sorted(root.rglob("*.json")):
        if not path.is_file():
            continue
        payloads.append(read_payload_file(path))
    return payloads


def _apply_one(state_db: RAGIngressStateDB, payload: Mapping[str, object]) -> str:
    """Apply a single payload to the candidate; return an outcome label.

    The authoritative command row (checked atomically by ``record_inbox_shadow``)
    gates command and delivery-job creation. Identical canonical envelopes are a
    safe re-sync (``already_present``); any envelope mutation re-using the key --
    including metadata-only changes -- is a ``conflict``, never a clean sync.
    """
    plain_payload = plain_json_value(payload)
    if not isinstance(plain_payload, dict):
        raise ValueError("payload must be a mapping")
    validate_ingress_payload(plain_payload)
    idempotency_key = str(plain_payload["idempotencyKey"])
    payload_hash = str(plain_payload["contentHash"])
    job_id = job_id_for_payload(plain_payload)
    fingerprint = envelope_fingerprint(plain_payload)
    # Single-transaction apply: inbox, command, domain record, delivery job,
    # and delivery payload commit together (or roll back together), and an
    # idempotent re-sync adds no unconsumed duplicate inbox row.
    return state_db.apply_backfill_payload(
        plain_payload,
        event_id=f"backfill_{job_id}",
        command_id=f"cmd_{job_id}",
        result=CommandResultSpec(decision="completed"),
        domain_records=[
            DomainRecordSpec(
                domain_record_id=f"domain_{job_id}",
                domain_kind="delivery_projection",
                lifecycle_status="prepared",
                payload_hash=payload_hash,
            )
        ],
        delivery_jobs=[
            DeliveryJobSpec(
                job_id=job_id,
                target_profile=str(plain_payload["targetProfile"]),
                document_kind=str(plain_payload["kind"]),
                idempotency_key=idempotency_key,
                payload_hash=payload_hash,
                envelope_fingerprint=fingerprint,
            )
        ],
    )


def apply_backfill_to_state_db(
    *,
    state_db: RAGIngressStateDB,
    payloads: Iterable[Mapping[str, object]],
    dry_run: bool = True,
) -> dict:
    """Plan (dry-run) or apply (live) a backfill onto the state DB candidate."""
    payload_list = [dict(payload) for payload in payloads]

    if dry_run:
        plan = plan_backfill_from_payloads(payload_list)
        return {
            "schema_version": "agent_knowledge_rag_ingress_backfill_apply.v1",
            "dry_run": True,
            "payload_count": len(payload_list),
            "planned_count": len(plan["planned_rows"]),
            "duplicate_count": len(plan["replay"]),
            "conflict_count": len(plan["quarantine"]),
            "blocker_count": len(plan["blockers"]),
            "applied_count": 0,
            "already_present_count": 0,
            "cutover_status": plan["cutover_status"],
            "mutation_performed": False,
            "network_used": False,
            "raw_ids_printed": False,
            "raw_paths_printed": False,
        }

    applied = 0
    already_present = 0
    conflict = 0
    for payload in payload_list:
        outcome = _apply_one(state_db, payload)
        if outcome == "applied":
            applied += 1
        elif outcome == "conflict":
            conflict += 1
        else:
            already_present += 1

    return {
        "schema_version": "agent_knowledge_rag_ingress_backfill_apply.v1",
        "dry_run": False,
        "payload_count": len(payload_list),
        "planned_count": applied,
        "duplicate_count": already_present,
        "conflict_count": conflict,
        "blocker_count": conflict,
        "applied_count": applied,
        "already_present_count": already_present,
        "cutover_status": "cutover_blocked" if conflict else "migration_ready_pending_approval",
        "mutation_performed": bool(applied),
        "network_used": False,
        "raw_ids_printed": False,
        "raw_paths_printed": False,
    }
