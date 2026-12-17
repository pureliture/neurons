"""User-dispute driven Pi fact correction.

PG dispute is the first durable step. Graph deactivation happens only after a
confirmed dispute, and only for the exact support IDs named by the user. A
failure never reports success: the persisted dispute keeps the bad support
excluded even when the graph write or replacement extraction cannot finish.
"""

from __future__ import annotations

from dataclasses import dataclass
import hashlib
from typing import Any
from uuid import uuid4

from .._util import require_non_empty
from ..neo4j_write_policy import require_pi_store_writes_enabled
from .neo4j_store import (
    PiPgAuthority,
    PiNeo4jStore,
    PiStoreError,
    operation_id_for,
)


class PiCorrectionError(PiStoreError):
    """Dispute or deactivation did not complete; success must not be reported."""


@dataclass(frozen=True)
class PiCorrectionReceipt:
    dispute_id: str
    correction_id: str
    fact_id: str
    support_ids: tuple[str, ...]


def correct_fact(
    *,
    pg: PiPgAuthority,
    store: PiNeo4jStore,
    project: str,
    fact_id: str,
    support_ids: Any,
    correction_id: str,
    reason_code: str = "pi_fact_correction",
) -> PiCorrectionReceipt:
    """Dispute first, then deactivate exactly those supports in Neo4j."""
    require_pi_store_writes_enabled(store)
    ids = tuple(dict.fromkeys(str(item) for item in (support_ids or ()) if str(item)))
    if not ids:
        raise ValueError("pi correction requires at least one support id")
    scope = require_non_empty(str(project or ""), "project")
    target = require_non_empty(str(fact_id or ""), "fact_id")
    correction = require_non_empty(str(correction_id or ""), "correction_id")
    reason = require_non_empty(str(reason_code or ""), "reason_code")

    try:
        snapshot = pg.read_pi_version_snapshot(scope)
        version, generation = snapshot.active_version_key, snapshot.generation
        if snapshot.write_version_key != version:
            raise PiCorrectionError("pi active and write versions differ")
        ensure_dispute = getattr(pg, "ensure_fenced_pi_dispute", None)
        if callable(ensure_dispute):
            dispute_info = ensure_dispute(
                scope, target, ids, reason, version_key=version, generation=generation,
            )
            dispute_id = str(dispute_info.get("correction_id") or "")
            dispute_state = str(dispute_info.get("state") or "")
        else:
            dispute_id = pg.dispute_fenced_supports(
                scope, target, ids, reason, version_key=version, generation=generation,
            )
            dispute_state = "pending"
    except Exception as exc:
        raise PiCorrectionError("pi dispute was not recorded") from exc
    if not dispute_id or not str(dispute_id).strip():
        raise PiCorrectionError("pi dispute was not recorded")

    try:
        if dispute_state != "completed":
            requested_action_id = "sha256:" + hashlib.sha256(uuid4().bytes).hexdigest()
            action_id = str(pg.begin_fenced_pi_dispute_action(
                scope, str(dispute_id), version_key=version, generation=generation, action_id=requested_action_id,
            ) or "").strip()
            if not action_id:
                raise PiCorrectionError("pi dispute action was not admitted")
            store.deactivate_supports(
                scope, ids, str(dispute_id), version_key=version, generation=generation, pg=pg,
            )
            pg.finish_fenced_pi_dispute_action(
                scope, str(dispute_id), version_key=version, generation=generation, action_id=action_id,
            )
    except Exception as exc:
        raise PiCorrectionError("pi support deactivation failed after dispute") from exc

    return PiCorrectionReceipt(
        dispute_id=str(dispute_id),
        correction_id=correction,
        fact_id=target,
        support_ids=ids,
    )


def resume_corrections(
    *,
    pg: PiPgAuthority,
    store: PiNeo4jStore,
    project: str,
    session_id_hash: str,
    lease: Any,
) -> int:
    """Replay pending/inflight disputes and, while stable, committed correction receipts."""
    require_pi_store_writes_enabled(store)
    scope = require_non_empty(str(project or ""), "project")
    recovery_reader = getattr(pg, "read_pi_version_recovery_snapshot", None)
    snapshot = recovery_reader(scope) if callable(recovery_reader) else pg.read_pi_version_snapshot(scope)
    dispute_version = snapshot.active_version_key
    write_version, generation = snapshot.write_version_key, snapshot.generation
    recovered = 0
    for correction_id, _fact_id, support_ids, action_id in pg.pending_pi_dispute_actions(
        scope, dispute_version, generation,
    ):
        if not action_id:
            requested_action_id = "sha256:" + hashlib.sha256(uuid4().bytes).hexdigest()
            try:
                action_id = str(pg.begin_fenced_pi_dispute_action(
                    scope, correction_id, version_key=dispute_version, generation=generation,
                    action_id=requested_action_id,
                ) or "").strip()
            except RuntimeError:
                remaining = pg.pending_pi_dispute_actions(scope, dispute_version, generation)
                if correction_id not in {str(row[0]) for row in remaining}:
                    continue
                raise
        store.deactivate_supports(
            scope, support_ids, correction_id, version_key=dispute_version, generation=generation, pg=pg,
        )
        pg.finish_fenced_pi_dispute_action(
            scope, correction_id, version_key=dispute_version, generation=generation, action_id=action_id,
        )
        recovered += 1
    if getattr(snapshot, "transition_state", "stable") == "draining":
        return recovered
    return recovered + store.resume_unpromoted(
        pg=pg,
        project=scope,
        session_id_hash=require_non_empty(str(session_id_hash or ""), "session_id_hash"),
        version_key=write_version, generation=generation, lease=lease,
    )


__all__ = [
    "PiCorrectionError",
    "PiCorrectionReceipt",
    "correct_fact",
    "operation_id_for",
    "resume_corrections",
]
