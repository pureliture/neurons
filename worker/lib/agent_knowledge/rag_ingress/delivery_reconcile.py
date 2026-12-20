"""Backend-aware delivery reconciliation helpers.

``DeliveryReconciler`` compares a canonical delivery row with backend evidence. It
uses source-aware natural-key evidence first without letting an ``unknown`` generic
status refute a verified natural-key success, then records succeeded, replayable,
failed_retryable, or quarantined transitions in ``RAGIngressStateDB``.

Current wiring is limited: production runtime does not call this class, and
``rag-ingress-state reconcile-deliveries`` exposes dry-run selection only; its
non-dry-run path is fail-closed. Treat this as a reconciliation implementation and
test seam, not an active live recovery service.
"""

from __future__ import annotations

from datetime import datetime

from .delivery_executor import DeliveryBackend
from .state_db import RAGIngressStateDB


class DeliveryReconciler:
    def __init__(self, *, state_db: RAGIngressStateDB, backend: DeliveryBackend):
        self._state_db = state_db
        self._backend = backend

    def reconcile_once(self, job_id: str, *, now: datetime | None = None, max_attempts: int = 3) -> str:
        row = self._state_db.get_delivery_job(job_id)
        if row is None:
            raise KeyError(job_id)
        # A source-aware natural-key lookup can return non-success evidence
        # when a raw orphan is outside an active source revision. That must
        # outrank a stale generic reference. A natural-key success, however,
        # does not replace the existing backend status refresh contract.
        natural_evidence = self._backend.find_by_natural_key(
            str(row["idempotency_key"]),
            str(row["payload_hash"]),
        )
        evidence = natural_evidence
        if natural_evidence is None or natural_evidence.status == "succeeded":
            dataset_ref = str(row.get("index_target_id") or "")
            document_ref = str(row.get("index_document_id") or "")
            if dataset_ref and document_ref:
                status_evidence = self._backend.status(dataset_ref, document_ref)
                # A generic status lookup can still provide a later explicit
                # failure, but its unknown result does not disprove a
                # membership-verified natural-key success.
                if status_evidence is not None and (
                    natural_evidence is None or status_evidence.status != "unknown"
                ):
                    evidence = status_evidence
        if evidence is None:
            return self._state_db.record_replayable_attempt(job_id, now=now, max_attempts=max_attempts)
        if evidence.status == "succeeded":
            self._state_db.record_delivery_evidence(
                job_id,
                status="succeeded",
                dataset_ref=evidence.dataset_ref,
                document_ref=evidence.document_ref,
                run=evidence.run,
                observed_at=evidence.observed_at or now,
            )
            return "succeeded"
        if evidence.status == "failed_retryable":
            return self._state_db.record_failed_retryable_attempt(
                job_id,
                run=evidence.run,
                dataset_ref=evidence.dataset_ref,
                document_ref=evidence.document_ref,
                observed_at=evidence.observed_at,
                now=now,
                max_attempts=max_attempts,
            )
        if evidence.status in {"quarantined", "payload_unavailable", "payload_integrity_mismatch"}:
            self._state_db.record_delivery_evidence(
                job_id,
                status="quarantined",
                dataset_ref=evidence.dataset_ref,
                document_ref=evidence.document_ref,
                run=evidence.run,
                last_error_class=f"delivery_{evidence.status}",
                observed_at=evidence.observed_at or now,
            )
            return "quarantined"
        return self._state_db.record_replayable_attempt(job_id, now=now, max_attempts=max_attempts)
