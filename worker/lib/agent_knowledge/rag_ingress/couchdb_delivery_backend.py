"""CouchDB DeliveryBackend: routes live ingress payloads into the CouchDB source plane.

This module is the live-pipeline counterpart to the backend-neutral payload gate
(:mod:`.delivery_payload_gate`) and the migration-built
:mod:`..couchdb_source.historical_import`.

Architecture note
-----------------
Historical import operates file-by-file (.jsonl -> parse -> chunk -> build 6
doc families).  Live ingress delivers a *single*, already-packed
``conversation_chunk`` at a time.  There is no local source file here; the
delivery worker only holds the wire payload.  Therefore:

- ``import_historical_source`` and ``parse_transcript_source`` are NOT called.
- Instead, the payload metadata is used to construct :class:`.TranscriptChunk`
  and :class:`.TranscriptSession` objects *directly*, then the same
  ``build_*`` functions from :mod:`..couchdb_source.document_model` are
  re-used verbatim -- ensuring live-ingested CouchDB docs are byte-identical
  (for the same session_id_hash/chunk_id) to migration-built ones.

Gap handling
------------
- ``raw_session_id``: NOT in the payload.  The payload carries only the
  already-hashed ``session_id_hash``; ``_id`` computation uses only the hash,
  so this is fine.
- ``source_locator_hash``: private Mac path, not sent to the server.  Passed
  as ``""`` (the builder's accepted default for live ingress).
- ``started_at``/``ended_at``: derived from the payload's redacted observed-time
  metadata. Aggregate coverage refresh widens the session bounds as chunks arrive.
- ``transcript_session`` upsert: the deterministic document id keeps exact
  duplicates idempotent while distinct chunks refresh source currentness.

Fail-closed gate (the backend-neutral payload gate in :mod:`.delivery_payload_gate`)
-------------------------------------------------
1. resolve_delivery_payload: gate = PAYLOAD_OK or early return evidence.
2. apply_server_redaction: full public-ingress redaction on the body/meta.
3. public_ingress_leak_violations on the redacted body: any hit -> quarantine
   (status="quarantined").  This mirrors the RetiredIndexBridge delivery path.
4. build_conversation_chunk_document calls assert_source_text_clean internally.
5. Any CouchDBError or unexpected exception mid-flight -> DeliveryOutcomeUncertain
   (the PUT may have succeeded before the exception).
6. A :class:`..couchdb_source.source_store.SourceContractViolation` (from the
   pre-write identity check or from the store mid-flight) -> immediate
   ``payload_integrity_mismatch`` evidence with
   ``run="source_contract_violation:<reason_code>"`` (the executor quarantines).

Failure classification (fail-closed)
------------------------------------
On the legacy/unpinned path the transcript flow is: read the existing
``transcript_session`` aggregate and run ``assert_transcript_session_identity``
(**pre-check, no write yet**), write the deterministic chunk document, then
CAS-merge the aggregate (which re-runs the same identity check). Failures are
sorted into exactly two lanes:

- **Terminal (quarantine now)**: ``SourceContractViolation`` only. It is raised
  solely where the same input fails identically on every delivery retry because
  the check depends on the incoming payload and on session identity fields that
  no ingress write path rewrites (``transcript_session``
  ``session_id_hash``/``provider``/``project``/``_id`` mismatch against the
  existing aggregate). Replaying it to ``max_attempts`` cannot change the
  outcome; it only delays the quarantine. The ``reason_code`` is a fixed
  identifier and never carries field values.
- **Uncertain (replay/reconcile)**: ``CouchDBError`` (network/HTTP),
  ``SourceStoreConflict`` (CAS/concurrency races), every other
  ``SourceStoreError`` (non-converging coverage, unresolved active control
  plane, store-state corruption) and unexpected exceptions. Whenever a failure
  could depend on store state another writer or an operator repair may change,
  it stays here.

Accepted narrow race: an unpinned legacy aggregate may still be replaced
wholesale by ``put()`` (historical import, operator correction). A correction
landing between two delivery retries would have let the retry succeed; this
path quarantines anyway and the corrected payload is re-ingested afterwards.
Deferring quarantine for that race would replay every genuine mixed-identity
payload to ``max_attempts`` with no recorded reason.

Orphan chunk documents: the pre-check rejects a mixed-identity payload before
its chunk is written, so the common case leaves nothing behind. Only when the
aggregate is replaced between the pre-check and the merge (concurrent legacy
``put()``) can a chunk already be stored when the merge raises; its ``_id`` is
deterministic, so reprocessing the same payload is an idempotent duplicate,
never a second chunk, and that single orphan is the only residue.

doc_ref convention: ``session_doc_id(session_id_hash)`` so status() can look
up the authoritative session document.  dataset_ref: ``couchdb:<db>``.
"""

from __future__ import annotations

import datetime
import json
from collections.abc import Callable, Mapping
from typing import Any

from ..couchdb_source.couchdb_http_store import CouchDBError
from ..couchdb_source.document_model import (
    SourceDocType,
    active_source_revision_pointer_doc_id,
    build_conversation_chunk_document,
    build_repo_usage_pattern_document,
    build_transcript_session_document,
    conversation_chunk_doc_id,
    session_doc_id,
    sha256_hash,
)
from ..couchdb_source.session_memory_materializer import (
    coverage_manifest_is_current,
    mark_projection_pending_if_source_changed,
    upsert_transcript_session_aggregate,
    update_coverage_with_tool_evidence,
)
from ..couchdb_source.source_revision import (
    ResolvedSourceRevision,
    SourceResolutionMemo,
    SourceRevisionResolutionError,
    _source_document_logical_identity,
    active_source_origin_document_ids,
    activate_source_revision,
    resolve_active_source_revision,
    resolve_legacy_source_metadata,
)
from ..couchdb_source.source_store import (
    CouchDBSourceStore,
    SourceContractViolation,
    SourceStoreConflict,
    assert_transcript_session_identity,
    payload_hash,
    payload_hash as source_payload_hash,
)
from ..session_memory.transcript_model import (
    REDACTION_VERSION,
    TranscriptChunk,
    TranscriptSession,
    canonicalize_project,
    canonicalize_provider,
)
from .delivery_payload_gate import (
    PAYLOAD_HASH_MISMATCH,
    PAYLOAD_MISSING,
    PAYLOAD_OK,
    resolve_delivery_payload,
)
from .delivery_diagnostics import emit_delivery_exception_diagnostic, safe_exception_site
from .delivery_executor import (
    DeliveryBackendEvidence,
    DeliveryJobView,
    DeliveryOutcomeUncertain,
)
from .server_runtime import (
    apply_server_redaction,
    public_ingress_leak_violations,
)
from .source_correction import (
    TranscriptProjectCorrectionPlan,
    correct_transcript_project_payload,
    transcript_project_labels,
)
from ..couchdb_source.historical_import import ImportStatus, import_pi_source_stream_live
from ..redaction import redact_text_v2
from .state_db import RAGIngressStateDB


SessionChangedHook = Callable[[Any], None]

_PAYLOAD_PREPARATION_ERRORS = (AttributeError, OverflowError, TypeError, ValueError)
_CHUNK_IDENTITY_FIELDS = (
    "doc_type",
    "session_id_hash",
    "chunk_id",
    "provider",
    "project",
    "redaction_version",
    "source_status",
)


def _payload_integrity_evidence(
    job: DeliveryJobView,
    *,
    run: str,
) -> DeliveryBackendEvidence:
    return DeliveryBackendEvidence(
        idempotency_key=job.idempotency_key,
        payload_hash=job.payload_hash,
        dataset_ref="",
        document_ref="",
        run=run,
        status="payload_integrity_mismatch",
    )


_REASON_CODE_ALLOWED = frozenset("abcdefghijklmnopqrstuvwxyz0123456789_")


def _redacted_reason_code(exc: SourceContractViolation) -> str:
    """Keep only the fixed reason identifier; never echo exception text."""

    code = str(getattr(exc, "reason_code", "") or "").strip().lower()
    if not code or any(char not in _REASON_CODE_ALLOWED for char in code):
        return "unclassified"
    return code


def _uncertain(
    exc: BaseException | None,
    *,
    stage: str,
    reason_code: str = "",
    message: str = "",
) -> DeliveryOutcomeUncertain:
    """Convert a failure to uncertain evidence and log its redaction-safe class."""

    error_type = type(exc).__name__ if exc is not None else DeliveryOutcomeUncertain.__name__
    error_module = type(exc).__module__ if exc is not None else DeliveryOutcomeUncertain.__module__
    code = reason_code or str(getattr(exc, "reason_code", "") or "") or error_type
    emit_delivery_exception_diagnostic(
        phase="uncertain_conversion",
        outcome="remote_outcome_uncertain",
        stage=stage,
        exception_type=error_type,
        exception_module=error_module,
        reason_code=code,
        exception_site=safe_exception_site(exc),
    )
    return DeliveryOutcomeUncertain(
        message or error_type,
        exception_type=error_type,
        exception_module=error_module,
        reason_code=code,
        stage=stage,
    )


_PI_WIRE_FIELD = "piSourceStream"


def _payload_has_pi_wire(payload: Mapping[str, object]) -> bool:
    """Wire presence is explicit; a missing field keeps the chunk path untouched."""
    return _PI_WIRE_FIELD in payload


def _wire_payload_is_conservatively_redacted(value: object) -> bool:
    """Return whether every persisted wire string is already ``redact_text_v2`` safe.

    Canonical state retains the full enqueue payload for replay, so accepting a
    string that conservative redaction would change would retain an unsafe body
    even if a later delivery-time redaction hid it from CouchDB. Validate every
    string leaf rather than only ``document.body`` because metadata and source
    fields are persisted too.
    """
    if isinstance(value, str):
        return redact_text_v2(value) == value
    if isinstance(value, Mapping):
        return all(
            _wire_payload_is_conservatively_redacted(key)
            and _wire_payload_is_conservatively_redacted(item)
            for key, item in value.items()
        )
    if isinstance(value, (list, tuple)):
        return all(_wire_payload_is_conservatively_redacted(item) for item in value)
    return True


def _pi_reason_code(value: object) -> str:
    """Keep only a fixed, public-safe wire reason identifier."""
    code = str(value or "").strip().lower()
    if not code or any(char not in _REASON_CODE_ALLOWED for char in code):
        return "pi_source_rejected"
    return code


def _active_pointer_membership_evidence(
    job: DeliveryJobView,
    *,
    run: str,
) -> DeliveryBackendEvidence:
    """Prevent a stale generic status reference from proving an unactivated chunk."""

    return DeliveryBackendEvidence(
        idempotency_key=job.idempotency_key,
        payload_hash=job.payload_hash,
        dataset_ref="",
        document_ref="",
        run=run,
        status="failed_retryable",
    )


def _chunk_documents_match(
    existing_chunk: Mapping[str, Any],
    expected_chunk: Mapping[str, Any],
) -> bool:
    return (
        all(
            str(existing_chunk.get(field) or "")
            == str(expected_chunk.get(field) or "")
            for field in _CHUNK_IDENTITY_FIELDS
        )
        and payload_hash(dict(existing_chunk)) == payload_hash(dict(expected_chunk))
    )


def _is_active_chunk_duplicate(
    *,
    active_revision: ResolvedSourceRevision,
    chunk_document: Mapping[str, Any],
) -> bool:
    """Match raw ingress against the active source's stable chunk identity."""

    expected_identity = _source_document_logical_identity(chunk_document)
    active_chunks = [
        document
        for document in active_revision.conversation_chunks
        if _source_document_logical_identity(document) == expected_identity
    ]
    if len(active_chunks) > 1:
        raise SourceStoreConflict("active source revision chunk logical identity is ambiguous")
    if not active_chunks:
        return False
    if not _chunk_documents_match(active_chunks[0], chunk_document):
        raise SourceStoreConflict("active source revision chunk logical identity conflicts")
    return True


def _chunk_document_locator_for_payload_identity(
    payload: Mapping[str, Any],
) -> tuple[str, str] | None:
    """Return the deterministic chunk lookup key without redacting/building its body.

    The ingress payload stores the stable session/chunk identifiers in metadata.
    A natural-key miss needs only these identifiers to prove that no raw chunk
    exists; the full redaction, body hash, and document construction remain in
    ``submit`` before any write. This avoids repeating large-body CPU work on the
    common new-chunk path while keeping exact-document verification on hits.
    """

    package = payload.get("payload")
    source = payload.get("source")
    document = package.get("document") if isinstance(package, Mapping) else None
    metadata = document.get("metadata") if isinstance(document, Mapping) else None
    if not (
        isinstance(package, Mapping)
        and isinstance(source, Mapping)
        and isinstance(document, Mapping)
        and isinstance(metadata, Mapping)
    ):
        return None
    session_id_hash = str(metadata.get("session_id_hash") or "")
    chunk_id = str(metadata.get("chunk_id") or "")
    if not session_id_hash or not chunk_id:
        return None
    try:
        return session_id_hash, conversation_chunk_doc_id(session_id_hash, chunk_id)
    except _PAYLOAD_PREPARATION_ERRORS:
        return None


def _chunk_document_for_payload_identity(payload: Mapping[str, Any]) -> dict | None:
    """Build the exact authoritative chunk identity for a stored delivery payload.

    This mirrors the post-redaction chunk construction in ``submit`` without
    touching the store, so a natural-key lookup cannot treat a same-id orphan
    or a differently shaped chunk as an exact delivery.
    """

    try:
        redacted_payload = apply_server_redaction(dict(payload))
        package = redacted_payload.get("payload")
        source = redacted_payload.get("source")
        document = package.get("document") if isinstance(package, Mapping) else None
        metadata = document.get("metadata") if isinstance(document, Mapping) else None
        if not all(
            isinstance(value, Mapping)
            for value in (package, source, document, metadata)
        ):
            return None
        metadata = dict(metadata)
        document_body = str(document.get("body") or "")
        session_id_hash = str(metadata.get("session_id_hash") or "")
        chunk_id = str(metadata.get("chunk_id") or "")
        if not session_id_hash or not chunk_id:
            return None
        chunk = TranscriptChunk(
            chunk_id=chunk_id,
            session_id_hash=session_id_hash,
            provider=str(
                metadata.get("provider")
                or source.get("provider")
                or source.get("namespace")
                or "ingress"
            ),
            project=str(metadata.get("project") or source.get("project") or ""),
            turn_start_index=int(metadata.get("turn_start_index") or 0),
            turn_end_index=int(metadata.get("turn_end_index") or 0),
            redacted_text=document_body,
            content_hash=sha256_hash(document_body),
            redaction_version=str(package.get("redactionVersion") or REDACTION_VERSION),
            source_status="source_locator_private_spool_only",
            part_index=int(metadata.get("part_index") or 1),
            part_count=int(metadata.get("part_count") or 1),
            char_start=int(metadata.get("char_start") or 0),
            char_end=int(metadata.get("char_end") or len(document_body)),
            observed_at_start=str(metadata.get("observed_at_start") or ""),
            observed_at_end=str(
                metadata.get("observed_at_end")
                or metadata.get("observed_at_start")
                or ""
            ),
        )
        return build_conversation_chunk_document(chunk=chunk, source_locator_hash="")
    except _PAYLOAD_PREPARATION_ERRORS:
        return None


def _active_source_revision_before_ingress(
    *,
    store: CouchDBSourceStore,
    session_id_hash: str,
    memo: SourceResolutionMemo | None = None,
) -> ResolvedSourceRevision | None:
    """Resolve a pinned source set before any ingress write can alter it.

    The pointer read is always live: this helper guards a write (or checks the
    activation race after one), so a memo may only supply the already-resolved
    body for an unchanged pointer revision. A changed pointer drops that body
    and forces a fresh resolution; there is no negative caching.
    """

    pointer = store.get(active_source_revision_pointer_doc_id(session_id_hash))
    if memo is not None:
        memo.observe_pointer(session_id_hash, pointer)
    if pointer is None:
        return None
    return resolve_active_source_revision(
        store=store,
        session_id_hash=session_id_hash,
        memo=memo,
    )


def _assert_active_revision_matches_ingress(
    *,
    active_revision: ResolvedSourceRevision,
    provider: str,
    project: str,
) -> None:
    if len(active_revision.sessions) != 1:
        raise SourceStoreConflict("active source revision session contract is invalid")
    session = active_revision.sessions[0]
    if (
        str(session.get("provider") or "") != provider
        or str(session.get("project") or "") != project
    ):
        raise SourceStoreConflict("active source revision ingress contract is invalid")


def _active_revision_source_document_ids(
    active_revision: ResolvedSourceRevision,
) -> tuple[str, ...]:
    """Use origins so a successor never mixes active copies with raw ingress."""

    return active_source_origin_document_ids(active_revision)


def _active_revision_provenance(
    *,
    store: CouchDBSourceStore,
    active_revision: ResolvedSourceRevision,
) -> dict[str, str]:
    """Reuse immutable manifest provenance for an exact active duplicate."""

    if not active_revision.manifest_id:
        raise SourceStoreConflict("active source revision manifest is missing")
    manifest = store.get(active_revision.manifest_id)
    provenance = (manifest or {}).get("provenance")
    if not isinstance(provenance, dict):
        raise SourceStoreConflict("active source revision provenance is invalid")
    return {str(key): str(value) for key, value in provenance.items()}


class CouchDBDeliveryBackend:
    """``DeliveryBackend`` protocol implementation over a :class:`CouchDBSourceStore`.

    Writes a live ingress ``conversation_chunk`` payload into the CouchDB source
    plane using the same document builders as the historical import path, so
    live-ingested docs are structurally identical to migration-built ones.

    ``state_db`` is the same :class:`.RAGIngressStateDB` used by the RetiredIndexBridge
    backend for payload resolution.  ``store`` is a :class:`CouchDBSourceStore`
    (typically :class:`CouchDBHttpSourceStore` in production, the in-memory
    fake in tests).
    """

    def __init__(
        self,
        *,
        state_db: RAGIngressStateDB,
        store: CouchDBSourceStore,
        on_session_changed: SessionChangedHook | None = None,
    ) -> None:
        self._state_db = state_db
        self._store = store
        self._on_session_changed = on_session_changed

    # ------------------------------------------------------------------
    # DeliveryBackend Protocol
    # ------------------------------------------------------------------

    def preflight_procedural_correction(self, job: DeliveryJobView, original: dict, corrected: dict) -> None:
        """GET-only exact corrected natural-key conflict check before auditing."""
        import re
        old_hash = original["payload"]["document"]["metadata"]["session_id_hash"]
        if not re.fullmatch(r"[0-9a-f]{64}", old_hash):
            raise ValueError("correction requires original pre-write hash failure")
        # The historical transcript owner rejects this exact preimage before PUT.
        from ..couchdb_source.document_model import assert_hash_like
        try:
            assert_hash_like("session_id_hash", old_hash)
        except ValueError:
            pass
        else:
            raise ValueError("correction historical failure is not pre-write")
        expected = build_repo_usage_pattern_document(payload=corrected, job_id=job.job_id)
        existing = self._store.get(expected["_id"])
        if existing is not None and payload_hash(existing) != payload_hash(expected):
            raise SourceStoreConflict("procedural correction natural key conflict")

    def plan_transcript_project_correction(
        self,
        job: DeliveryJobView,
        original: dict,
    ) -> TranscriptProjectCorrectionPlan:
        """GET-only plan for aligning one drifted chunk to its session project.

        Every store access here is a read. The planner accepts only the narrow
        shape that could have produced ``transcript_session_project_changed``:
        same session hash/provider, a non-empty stable session project, and no
        conflicting document already occupying the deterministic chunk key.
        """
        if job.document_kind != SourceDocType.CONVERSATION_CHUNK:
            raise ValueError("transcript project correction requires a conversation_chunk job")
        effective_project, _metadata_project, _source_project = transcript_project_labels(original)
        package = original["payload"]
        source = original["source"]
        document = package["document"]
        metadata = document["metadata"]
        session_id_hash = str(metadata.get("session_id_hash") or "")
        chunk_id = str(metadata.get("chunk_id") or "")
        if not session_id_hash or not chunk_id:
            raise ValueError("transcript project correction requires session and chunk ids")
        raw_provider = str(
            metadata.get("provider") or source.get("provider") or source.get("namespace") or "ingress"
        )
        provider = canonicalize_provider(raw_provider)
        if provider != raw_provider:
            raise ValueError("transcript project correction does not rewrite provider normalization")
        original_project = canonicalize_project(effective_project)

        existing_session = self._store.get(session_doc_id(session_id_hash))
        if existing_session is None:
            raise ValueError("transcript project correction requires an existing session")
        if existing_session.get("doc_type") != SourceDocType.TRANSCRIPT_SESSION:
            raise ValueError("transcript project correction session contract is invalid")
        if str(existing_session.get("session_id_hash") or "") != session_id_hash:
            raise ValueError("transcript project correction session identity mismatch")
        if str(existing_session.get("provider") or "") != provider:
            raise ValueError("transcript project correction is not a provider correction")
        canonical_project = str(existing_session.get("project") or "")
        if not canonical_project or canonicalize_project(canonical_project) != canonical_project:
            raise ValueError("transcript project correction requires a stable canonical project")
        if original_project == canonical_project:
            raise ValueError("transcript project correction is not required")

        corrected = correct_transcript_project_payload(original, canonical_project)
        corrected_project = canonicalize_project(transcript_project_labels(corrected)[0])
        if corrected_project != canonical_project:
            raise ValueError("transcript project correction did not converge")
        expected_chunk = _chunk_document_for_payload_identity(corrected)
        if expected_chunk is None:
            raise ValueError("corrected transcript payload preparation failed")
        existing_chunk = self._store.get(str(expected_chunk["_id"]))
        if existing_chunk is not None and not _chunk_documents_match(existing_chunk, expected_chunk):
            raise SourceStoreConflict("transcript project correction natural key conflict")

        active_revision = _active_source_revision_before_ingress(
            store=self._store,
            session_id_hash=session_id_hash,
        )
        if active_revision is not None:
            _assert_active_revision_matches_ingress(
                active_revision=active_revision,
                provider=provider,
                project=canonical_project,
            )
        return TranscriptProjectCorrectionPlan(
            canonical_project=canonical_project,
            corrected_payload=corrected,
        )

    def submit(self, job: DeliveryJobView) -> DeliveryBackendEvidence:
        # One request-scoped memo per delivery attempt: the same session source
        # is resolved once for the dedup gate, coverage, and projection. Local
        # writes observe the live pointer/update-seq tokens instead of wiping
        # the memo; the pre-write/post-write activation checks always read the
        # pointer live, so a concurrent activation is never hidden by the memo.
        memo = SourceResolutionMemo()
        # --- Gate 1: payload availability + integrity -------------------------
        try:
            payload, gate = resolve_delivery_payload(
                self._state_db,
                idempotency_key=job.idempotency_key,
                expected_payload_hash=job.payload_hash,
            )
        except _PAYLOAD_PREPARATION_ERRORS:
            return _payload_integrity_evidence(job, run="invalid_stored_payload_shape")
        except Exception as exc:
            raise _uncertain(exc, stage="payload_gate_resolve") from exc
        if gate != PAYLOAD_OK:
            return DeliveryBackendEvidence(
                idempotency_key=job.idempotency_key,
                payload_hash=job.payload_hash,
                dataset_ref="",
                document_ref="",
                run="",
                status="payload_unavailable" if gate == PAYLOAD_MISSING else "payload_integrity_mismatch",
            )

        if _payload_has_pi_wire(payload):
            if not _wire_payload_is_conservatively_redacted(payload):
                return DeliveryBackendEvidence(
                    idempotency_key=job.idempotency_key,
                    payload_hash=job.payload_hash,
                    dataset_ref="", document_ref="",
                    run="pi_source_wire_redaction", status="quarantined",
                )
            try:
                redacted = apply_server_redaction(payload)
                raw_source = redacted.get("source") or {}
                raw_document = ((redacted.get("payload") or {}).get("document") or {})
                raw_metadata = raw_document.get("metadata") or {}
                if not isinstance(raw_source, Mapping) or not isinstance(raw_metadata, Mapping):
                    return _payload_integrity_evidence(job, run="invalid_stored_payload_shape")
                project = str(raw_metadata.get("project") or raw_source.get("project") or "")
                result = import_pi_source_stream_live(
                    wire=payload[_PI_WIRE_FIELD], project=project, store=self._store,
                )
            except _PAYLOAD_PREPARATION_ERRORS:
                return _payload_integrity_evidence(job, run="invalid_stored_payload_shape")
            except Exception as exc:
                raise _uncertain(exc, stage="pi_source_import") from exc

            if result.status == ImportStatus.PI_SOURCE_REJECTED:
                reason = _pi_reason_code(result.notes[0] if result.notes else "")
                return DeliveryBackendEvidence(
                    idempotency_key=job.idempotency_key,
                    payload_hash=job.payload_hash,
                    dataset_ref="", document_ref="",
                    run="pi_source_rejected:" + reason, status="quarantined",
                )
            if result.status != ImportStatus.IMPORTED:
                return DeliveryBackendEvidence(
                    idempotency_key=job.idempotency_key,
                    payload_hash=job.payload_hash,
                    dataset_ref="", document_ref="",
                    run="pi_source_" + _pi_reason_code(result.status),
                    status="failed_retryable",
                )
            session_id_hash = result.session_id_hash
            self._notify_session_changed(
                session_id_hash=session_id_hash,
                provider=result.provider,
                project=project,
                payload_hash=str(job.payload_hash or ""),
            )
            return DeliveryBackendEvidence(
                idempotency_key=job.idempotency_key,
                payload_hash=job.payload_hash,
                dataset_ref=f"couchdb:{getattr(self._store, 'db', 'couchdb')}",
                document_ref=session_doc_id(session_id_hash),
                run=(
                    "pi_source_duplicate"
                    if "pi_source_active_duplicate" in result.notes
                    else "pi_source_import"
                ),
                status="succeeded",
            )

        if job.document_kind == SourceDocType.REPO_USAGE_PATTERN:
            try:
                raw_document = build_repo_usage_pattern_document(payload=payload, job_id=job.job_id)
            except (KeyError, *_PAYLOAD_PREPARATION_ERRORS) as exc:
                return _payload_integrity_evidence(job, run="prepare_procedural_source:" + type(exc).__name__)
            try:
                existing_raw = self._store.get(raw_document["_id"])
                if existing_raw is not None:
                    if payload_hash(existing_raw) != payload_hash(raw_document):
                        return _payload_integrity_evidence(job, run="procedural_natural_key_conflict")
                else:
                    self._store.put_if_absent(raw_document)
                confirmed = self._store.get(raw_document["_id"])
                if confirmed is None or payload_hash(confirmed) != payload_hash(raw_document):
                    raise _uncertain(
                        None,
                        stage="procedural_source_readback",
                        reason_code="procedural_source_readback_mismatch",
                        message="procedural_source_readback_mismatch",
                    )
            except SourceStoreConflict as exc:
                raced = self._store.get(raw_document["_id"])
                if raced is not None and payload_hash(raced) != payload_hash(raw_document):
                    return _payload_integrity_evidence(job, run="procedural_natural_key_conflict")
                raise _uncertain(
                    exc,
                    stage="procedural_source_conflict",
                    reason_code="procedural_source_conflict",
                    message="procedural_source_conflict",
                )
            except DeliveryOutcomeUncertain:
                raise
            except Exception as exc:
                raise _uncertain(exc, stage="procedural_source_write") from exc
            return DeliveryBackendEvidence(
                idempotency_key=job.idempotency_key, payload_hash=job.payload_hash,
                dataset_ref=f"couchdb:{getattr(self._store, 'db', 'couchdb')}",
                document_ref=raw_document["_id"], run="raw_source_stored", status="succeeded",
            )

        # --- Gate 2: detect an idempotent retry --------------------------------
        # A previous attempt may have persisted the deterministic session/chunk
        # documents and then failed before coverage/projection currentness was
        # refreshed.  Remember that this is an existing delivery for evidence,
        # but always run the aggregate reconciliation below.
        try:
            existing = self.find_by_natural_key(
                job.idempotency_key,
                job.payload_hash,
                memo=memo,
            )
        except CouchDBError as exc:
            # A read failure before persistence cannot prove that no prior
            # write exists, so preserve the replay/reconcile boundary.
            raise _uncertain(exc, stage="natural_key_lookup") from exc
        except Exception as exc:
            raise _uncertain(exc, stage="natural_key_lookup") from exc
        if existing is not None and existing.status == "payload_integrity_mismatch":
            return existing

        # --- Gate 3: apply full server-side public-ingress redaction ----------
        raw_package = payload.get("payload")
        raw_source = payload.get("source")
        raw_document = (
            raw_package.get("document") if isinstance(raw_package, Mapping) else None
        )
        raw_metadata = (
            raw_document.get("metadata") or {}
            if isinstance(raw_document, Mapping)
            else None
        )
        if not all(
            isinstance(value, Mapping)
            for value in (raw_package, raw_source, raw_document, raw_metadata)
        ):
            return _payload_integrity_evidence(job, run="invalid_stored_payload_shape")
        try:
            payload = apply_server_redaction(payload)
        except _PAYLOAD_PREPARATION_ERRORS:
            return _payload_integrity_evidence(job, run="invalid_stored_payload_shape")

        # --- Gate 4: fail-closed public-ingress leak check --------------------
        pkg = payload.get("payload") or {}
        document = pkg.get("document") or {}
        raw_metadata = document.get("metadata") or {}
        if not isinstance(raw_metadata, Mapping):
            return _payload_integrity_evidence(job, run="invalid_document_metadata")
        metadata = dict(raw_metadata)
        source = payload.get("source") or {}
        document_body = str(document.get("body") or "")
        leak_surface = json.dumps(
            {
                "body": document_body,
                "filename": document.get("filename") or "",
                "metadata": metadata,
                "source": {
                    "project": source.get("project") or "",
                    "host": source.get("host") or "",
                },
            },
            sort_keys=True,
            default=str,
        )
        leak_violations = public_ingress_leak_violations(leak_surface)
        if leak_violations:
            return DeliveryBackendEvidence(
                idempotency_key=job.idempotency_key,
                payload_hash=job.payload_hash,
                dataset_ref="",
                document_ref="",
                run="public_ingress_leak:" + ",".join(sorted(leak_violations)),
                status="quarantined",
            )

        # --- Extract metadata fields ------------------------------------------
        session_id_hash = str(metadata.get("session_id_hash") or "")
        provider = str(
            metadata.get("provider") or source.get("provider") or source.get("namespace") or "ingress"
        )
        project = str(metadata.get("project") or source.get("project") or "")
        chunk_id = str(metadata.get("chunk_id") or "")
        redaction_version = str(pkg.get("redactionVersion") or REDACTION_VERSION)
        observed_at_start = str(metadata.get("observed_at_start") or "")
        observed_at_end = str(metadata.get("observed_at_end") or observed_at_start)

        # Positional chunk metadata -- fall back to 0/1 if dendrite didn't emit them
        try:
            turn_start_index = int(metadata.get("turn_start_index") or 0)
            turn_end_index = int(metadata.get("turn_end_index") or 0)
            part_index = int(metadata.get("part_index") or 1)
            part_count = int(metadata.get("part_count") or 1)
            char_start = int(metadata.get("char_start") or 0)
            char_end = int(metadata.get("char_end") or len(document_body))
        except (OverflowError, TypeError, ValueError):
            return _payload_integrity_evidence(job, run="invalid_positional_metadata")

        if not session_id_hash or not chunk_id:
            return DeliveryBackendEvidence(
                idempotency_key=job.idempotency_key,
                payload_hash=job.payload_hash,
                dataset_ref="",
                document_ref="",
                run="missing_session_id_hash_or_chunk_id",
                status="payload_integrity_mismatch",
            )

        # --- Construct domain objects -----------------------------------------
        # TranscriptChunk.__post_init__ calls redact_text_v2; the body is
        # already redacted.  We bypass that secondary redaction by
        # providing the already-redacted text as ``redacted_text``; the
        # content_hash is then recomputed over it (which is correct for
        # the CouchDB doc key, as build_conversation_chunk_document will
        # apply one more redact_public_ingress_text pass on the body).
        chunk = TranscriptChunk(
            chunk_id=chunk_id,
            session_id_hash=session_id_hash,
            provider=provider,
            project=project,
            turn_start_index=turn_start_index,
            turn_end_index=turn_end_index,
            redacted_text=document_body,  # post-init applies redact_text_v2 (idempotent)
            content_hash=sha256_hash(document_body),  # overwritten by __post_init__
            redaction_version=redaction_version,
            source_status="source_locator_private_spool_only",
            part_index=part_index,
            part_count=part_count,
            char_start=char_start,
            char_end=char_end,
            observed_at_start=observed_at_start,
            observed_at_end=observed_at_end,
        )

        session = TranscriptSession(
            session_id_hash=session_id_hash,
            provider=provider,
            project=project,
            started_at=observed_at_start,
            ended_at=observed_at_end,
            source_status="source_unproven",
            source_locator_hash="",  # private Mac path; not sent server-side
            observed_at_start=observed_at_start,
            observed_at_end=observed_at_end,
        )

        db_name = getattr(self._store, "db", "couchdb")
        dataset_ref = f"couchdb:{db_name}"
        doc_ref = session_doc_id(session_id_hash)

        # Pure preparation cannot have issued a write. Do not classify its
        # deterministic contract errors as an unknown remote write outcome.
        try:
            session_doc = build_transcript_session_document(session=session)
            chunk_doc = build_conversation_chunk_document(chunk=chunk, source_locator_hash="")
        except _PAYLOAD_PREPARATION_ERRORS as exc:
            return _payload_integrity_evidence(
                job, run="prepare_source_documents:" + type(exc).__name__
            )

        active_duplicate = False
        try:
            active_revision = _active_source_revision_before_ingress(
                store=self._store,
                session_id_hash=session_id_hash,
                memo=memo,
            )
            if active_revision is None:
                # Legacy/unpinned behavior remains the aggregate reconciliation
                # path: a retry can repair a partial earlier write. An initial
                # activation can publish its pointer after this pre-read but
                # before our raw source write; recheck below so the later
                # writer creates the required explicit successor.
                #
                # Identity pre-check before the first write: a payload whose
                # session identity contradicts the stored aggregate is rejected
                # here, so it never leaves an orphan chunk document behind. The
                # merge below repeats the same check for the concurrent-replace
                # race.
                assert_transcript_session_identity(
                    existing=self._store.get(str(session_doc["_id"])),
                    incoming=session_doc,
                )
                chunk_revision = self._store.put_if_absent(chunk_doc)
                if chunk_revision.outcome != "duplicate":
                    # A new immutable chunk changed the legacy source set;
                    # observe the new fence before the next resolve.
                    memo.observe_write(session_id_hash, self._store)
                upsert_transcript_session_aggregate(
                    store=self._store,
                    incoming=session_doc,
                )
                memo.observe_write(session_id_hash, self._store)
                activated_after_legacy_write = _active_source_revision_before_ingress(
                    store=self._store,
                    session_id_hash=session_id_hash,
                    memo=memo,
                )
                if activated_after_legacy_write is not None:
                    _assert_active_revision_matches_ingress(
                        active_revision=activated_after_legacy_write,
                        provider=provider,
                        project=project,
                    )
                    chunk_document_id = str(chunk_doc["_id"])
                    try:
                        active_duplicate = _is_active_chunk_duplicate(
                            active_revision=activated_after_legacy_write,
                            chunk_document=chunk_doc,
                        )
                    except SourceStoreConflict:
                        return _payload_integrity_evidence(
                            job,
                            run="active_chunk_logical_identity_mismatch",
                        )
                    activated = activate_source_revision(
                        store=self._store,
                        session_id_hash=session_id_hash,
                        source_document_ids=tuple(
                            sorted(
                                {
                                    *_active_revision_source_document_ids(
                                        activated_after_legacy_write
                                    ),
                                    *(() if active_duplicate else (chunk_document_id,)),
                                }
                            )
                        ),
                        provenance=(
                            _active_revision_provenance(
                                store=self._store,
                                active_revision=activated_after_legacy_write,
                            )
                            if active_duplicate
                            else None
                        ),
                        expected_predecessor=activated_after_legacy_write,
                    )
                    if activated.source_hash != activated_after_legacy_write.source_hash:
                        # The activation moved the pointer; drop stale pins.
                        memo.observe_write(session_id_hash, self._store)
                    coverage_doc = update_coverage_with_tool_evidence(
                        session_id_hash=session_id_hash,
                        store=self._store,
                        memo=memo,
                    )
                    if (
                        coverage_doc is None
                        or str(coverage_doc.get("source_hash") or "")
                        != activated.source_hash
                    ):
                        raise SourceStoreConflict(
                            "active source revision coverage did not converge"
                        )
                    mark_projection_pending_if_source_changed(
                        session_id_hash=session_id_hash,
                        provider=provider,
                        project=project,
                        source_hash=activated.source_hash,
                        store=self._store,
                        source_changed=(
                            activated.source_hash
                            != activated_after_legacy_write.source_hash
                        ),
                        memo=memo,
                        source_hash_is_current=True,
                    )
                    active_duplicate = active_duplicate or chunk_revision.outcome == "duplicate"
                else:
                    coverage_doc = None
                    if existing is not None and chunk_revision.outcome == "duplicate":
                        # Verified duplicate delivery: when the persisted
                        # coverage manifest already records this exact legacy
                        # source, skip the rebuild and its second full legacy
                        # load. Any stale or missing manifest falls through to
                        # the unchanged reconciliation path.
                        resolved_legacy = resolve_legacy_source_metadata(
                            store=self._store,
                            session_id_hash=session_id_hash,
                            memo=memo,
                        )
                        if resolved_legacy is None:
                            resolved_legacy = resolve_active_source_revision(
                                store=self._store,
                                session_id_hash=session_id_hash,
                                memo=memo,
                            )
                        coverage_doc = coverage_manifest_is_current(
                            session_id_hash=session_id_hash,
                            store=self._store,
                            resolved=resolved_legacy,
                        )
                    if coverage_doc is None:
                        coverage_doc = update_coverage_with_tool_evidence(
                            session_id_hash=session_id_hash,
                            store=self._store,
                            memo=memo,
                            appended_documents=(
                                (chunk_doc,)
                                if chunk_revision.outcome != "duplicate"
                                else None
                            ),
                        )
                    source_hash = str((coverage_doc or {}).get("source_hash") or "")
                    mark_projection_pending_if_source_changed(
                        session_id_hash=session_id_hash,
                        provider=provider,
                        project=project,
                        source_hash=source_hash,
                        store=self._store,
                        source_changed=chunk_revision.outcome != "duplicate",
                        memo=memo,
                        source_hash_is_current=bool(source_hash),
                    )
            else:
                # A pointer makes the selected source set immutable. Resolve it
                # before the new write, then only append a genuinely new chunk
                # through an explicit allowlist activation.
                _assert_active_revision_matches_ingress(
                    active_revision=active_revision,
                    provider=provider,
                    project=project,
                )
                chunk_document_id = str(chunk_doc["_id"])
                try:
                    active_duplicate = _is_active_chunk_duplicate(
                        active_revision=active_revision,
                        chunk_document=chunk_doc,
                    )
                except SourceStoreConflict:
                    return _payload_integrity_evidence(
                        job,
                        run="active_chunk_logical_identity_mismatch",
                    )
                existing_chunk = self._store.get(chunk_document_id)
                if existing_chunk is not None:
                    if not _chunk_documents_match(existing_chunk, chunk_doc):
                        # This is a known immutable source-identity conflict,
                        # not an unobservable store outcome. Return terminal
                        # integrity evidence so the executor quarantines the
                        # job instead of replaying it over the existing chunk.
                        return _payload_integrity_evidence(
                            job,
                            run="chunk_id_payload_mismatch",
                        )
                else:
                    try:
                        self._store.put_if_absent(chunk_doc)
                    except SourceStoreConflict:
                        # A concurrent writer can create this deterministic id
                        # after our pre-read. Re-read only to classify an
                        # observable identity collision; all other conflicts
                        # remain uncertain and retain replay semantics.
                        raced_chunk = self._store.get(chunk_document_id)
                        if raced_chunk is not None and not _chunk_documents_match(
                            raced_chunk, chunk_doc
                        ):
                            return _payload_integrity_evidence(
                                job,
                                run="chunk_id_payload_mismatch",
                            )
                        raise

                activated = activate_source_revision(
                    store=self._store,
                    session_id_hash=session_id_hash,
                    source_document_ids=tuple(
                        sorted(
                            {
                                *_active_revision_source_document_ids(active_revision),
                                *(() if active_duplicate else (chunk_document_id,)),
                            }
                        )
                    ),
                    provenance=(
                        _active_revision_provenance(
                            store=self._store,
                            active_revision=active_revision,
                        )
                        if active_duplicate
                        else None
                    ),
                    expected_predecessor=active_revision,
                )
                if activated.source_hash != active_revision.source_hash:
                    # The activation moved the pointer; drop stale pins.
                    memo.observe_write(session_id_hash, self._store)
                # A retry may find its chunk in the active revision after the
                # pointer CAS. Re-run activation with its complete mutable
                # origin set before reconciling secondary records: unchanged
                # input is an idempotent pointer duplicate, while an origin
                # drifted during that CAS becomes a new immutable successor.
                coverage_doc = None
                if existing is not None and active_duplicate:
                    # Verified duplicate delivery whose active revision already
                    # contains this exact chunk: a coverage manifest that
                    # records this revision needs no rebuild. Anything else
                    # still goes through the full reconciliation path.
                    coverage_doc = coverage_manifest_is_current(
                        session_id_hash=session_id_hash,
                        store=self._store,
                        resolved=active_revision,
                    )
                if coverage_doc is None:
                    coverage_doc = update_coverage_with_tool_evidence(
                        session_id_hash=session_id_hash,
                        store=self._store,
                        memo=memo,
                    )
                if (
                    coverage_doc is None
                    or str(coverage_doc.get("source_hash") or "")
                    != activated.source_hash
                ):
                    raise SourceStoreConflict(
                        "active source revision coverage did not converge"
                    )
                mark_projection_pending_if_source_changed(
                    session_id_hash=session_id_hash,
                    provider=provider,
                    project=project,
                    source_hash=activated.source_hash,
                    store=self._store,
                    source_changed=True,
                    memo=memo,
                    source_hash_is_current=True,
                )

        except SourceContractViolation as exc:
            # Deterministic contract violation (e.g. the existing aggregate's
            # project differs from this payload). The same input fails the same
            # way on every delivery retry, so quarantine now instead of
            # replaying to max_attempts. Usually raised by the pre-check above
            # before any write; if the merge raises it instead (aggregate
            # replaced concurrently), the chunk already written under its
            # deterministic id is an idempotent duplicate on reprocessing, not
            # a second copy. See the module docstring for the accepted legacy
            # put() correction race.
            return _payload_integrity_evidence(
                job,
                run="source_contract_violation:" + _redacted_reason_code(exc),
            )
        except CouchDBError as exc:
            # Network/store errors mid-flight: the PUT may have reached CouchDB
            # before the exception.  Signal uncertain so the executor does NOT
            # record this as a clean retryable failure.
            raise _uncertain(exc, stage="couchdb_delivery") from exc
        except Exception as exc:
            # SourceStoreConflict, other SourceStoreError subclasses and unknown
            # failures stay uncertain: their outcome may still depend on store
            # state that a concurrent writer or an operator repair can change.
            raise _uncertain(exc, stage="couchdb_delivery") from exc

        self._notify_session_changed(
            session_id_hash=session_id_hash,
            provider=provider,
            project=project,
            payload_hash=str(job.payload_hash or ""),
        )

        return DeliveryBackendEvidence(
            idempotency_key=job.idempotency_key,
            payload_hash=job.payload_hash,
            dataset_ref=dataset_ref,
            document_ref=doc_ref,
            run="couchdb_existing" if existing is not None or active_duplicate else "couchdb_put",
            status="succeeded",
            observed_at=datetime.datetime.now(tz=datetime.timezone.utc),
        )

    def _notify_session_changed(
        self, *, session_id_hash: str, provider: str, project: str, payload_hash: str
    ) -> None:
        """Post-authoritative, best-effort: the session-memory lane is woken with
        hashed identifiers only. A hook failure never affects delivery evidence."""
        if self._on_session_changed is None:
            return
        try:
            from ..session_memory.change_events import SessionChangedEvent

            self._on_session_changed(
                SessionChangedEvent(
                    session_id_hash=session_id_hash,
                    provider=provider,
                    project=project,
                    payload_hash=payload_hash,
                )
            )
        except Exception:
            pass

    def find_by_natural_key(
        self,
        idempotency_key: str,
        payload_hash: str,
        *,
        memo: SourceResolutionMemo | None = None,
    ) -> DeliveryBackendEvidence | None:
        """Return success evidence only for an exact authoritative chunk.

        With an active source pointer, an orphan raw chunk after a failed
        activation CAS is not delivery evidence. The resolved pointer must
        include the exact payload under that chunk's origin id; resolution also
        verifies the active member and source-hash contracts.
        """
        row = self._state_db.get_row("delivery_jobs", "idempotency_key", idempotency_key)
        if row is None or str(row.get("payload_hash") or "") != payload_hash:
            return None
        job = DeliveryJobView.from_row(row)

        payload = self._state_db.get_effective_delivery_payload(idempotency_key)
        if payload is None:
            return None
        if job.document_kind == SourceDocType.REPO_USAGE_PATTERN:
            try:
                expected = build_repo_usage_pattern_document(payload=payload, job_id=job.job_id)
            except (KeyError, *_PAYLOAD_PREPARATION_ERRORS):
                return None
            existing = self._store.get(expected["_id"])
            if existing is None:
                return None
            if source_payload_hash(existing) != source_payload_hash(expected):
                return _payload_integrity_evidence(job, run="procedural_natural_key_conflict")
            return DeliveryBackendEvidence(
                idempotency_key=idempotency_key, payload_hash=payload_hash,
                dataset_ref=f"couchdb:{getattr(self._store, 'db', 'couchdb')}",
                document_ref=expected["_id"], run="raw_source_stored", status="succeeded",
            )
        locator = _chunk_document_locator_for_payload_identity(payload)
        prefetched_chunk = None
        if locator is not None:
            session_id_hash, chunk_doc_id = locator
            pointer = self._store.get(
                active_source_revision_pointer_doc_id(session_id_hash)
            )
            if pointer is None:
                # Most ingress payloads are first deliveries. For an unpinned
                # session, an absent deterministic chunk id proves the natural
                # key is not already stored; do not redact/hash/build the whole
                # body just to confirm that miss. Hits still take the original
                # exact-document validation path below.
                prefetched_chunk = self._store.get(chunk_doc_id)
                if prefetched_chunk is None:
                    return None
        expected_chunk = _chunk_document_for_payload_identity(payload)
        if expected_chunk is None:
            return None

        session_id_hash = str(expected_chunk.get("session_id_hash") or "")
        chunk_doc_id = str(expected_chunk.get("_id") or "")
        if not session_id_hash or not chunk_doc_id:
            return None

        try:
            active_revision = _active_source_revision_before_ingress(
                store=self._store,
                session_id_hash=session_id_hash,
                memo=memo,
            )
        except (SourceRevisionResolutionError, ValueError):
            # A malformed active control plane cannot prove this delivery.
            # ``submit`` will still attempt an authoritative repair, while
            # reconciliation receives no false success evidence from a stale
            # session reference.
            return _active_pointer_membership_evidence(
                job,
                run="active_pointer_control_unresolved",
            )
        if active_revision is not None:
            try:
                active_duplicate = _is_active_chunk_duplicate(
                    active_revision=active_revision,
                    chunk_document=expected_chunk,
                )
            except SourceStoreConflict:
                return _payload_integrity_evidence(
                    job,
                    run="chunk_id_payload_mismatch",
                )
            if not active_duplicate:
                # An unactivated exact orphan can still be reconciled by a
                # later submit. It is not success evidence: a stale session
                # reference must not let reconciliation bypass the active
                # source membership check. A conflicting orphan is terminal.
                existing_chunk = self._store.get(chunk_doc_id)
                if existing_chunk is not None and not _chunk_documents_match(
                    existing_chunk, expected_chunk
                ):
                    return _payload_integrity_evidence(
                        job,
                        run="chunk_id_payload_mismatch",
                    )
                return _active_pointer_membership_evidence(
                    job,
                    run="active_pointer_member_missing",
                )
        else:
            existing_chunk = prefetched_chunk
            if existing_chunk is None:
                existing_chunk = self._store.get(chunk_doc_id)
            if existing_chunk is None:
                return None
            if not _chunk_documents_match(existing_chunk, expected_chunk):
                return _payload_integrity_evidence(
                    job,
                    run="chunk_id_payload_mismatch",
                )
        db_name = getattr(self._store, "db", "couchdb")
        return DeliveryBackendEvidence(
            idempotency_key=idempotency_key,
            payload_hash=payload_hash,
            dataset_ref=f"couchdb:{db_name}",
            document_ref=session_doc_id(session_id_hash),
            run="couchdb_existing",
            status="succeeded",
        )

    def status(self, dataset_ref: str, document_ref: str) -> DeliveryBackendEvidence:
        """Existence-based status check: look up the transcript_session doc by ref."""
        existing = self._store.get(document_ref)
        if existing is None:
            return DeliveryBackendEvidence(
                idempotency_key="",
                payload_hash="",
                dataset_ref=dataset_ref,
                document_ref=document_ref,
                run="couchdb_not_found",
                status="unknown",
            )
        doc_type = str(existing.get("doc_type") or "")
        return DeliveryBackendEvidence(
            idempotency_key="",
            payload_hash="",
            dataset_ref=dataset_ref,
            document_ref=document_ref,
            run=f"couchdb_exists:{doc_type}",
            status="succeeded",
        )


def build_couchdb_delivery_backend(
    *,
    state_db: RAGIngressStateDB,
    couchdb_url: str,
    couchdb_user: str,
    couchdb_password: str,
    couchdb_db: str,
    environ: Mapping[str, str] | None = None,
    on_session_changed: SessionChangedHook | None = None,
) -> CouchDBDeliveryBackend:
    """Factory used by the env-switch wiring in state_cli to build the backend.

    Kept in this module so :mod:`.state_cli` does not import couchdb_http_store
    directly (a retired-index-bridge-free boundary).
    """
    import base64

    from ..couchdb_source.couchdb_http_store import CouchDBHttpSourceStore

    if environ is not None:
        couchdb_url = couchdb_url or environ.get("COUCHDB_URL", "")
        couchdb_user = couchdb_user or environ.get("COUCHDB_USER", "")
        couchdb_password = couchdb_password or environ.get("COUCHDB_PASSWORD", "")
        couchdb_db = couchdb_db or environ.get("COUCHDB_DB", "")
    required_config = {
        "COUCHDB_URL": str(couchdb_url or ""),
        "COUCHDB_USER": str(couchdb_user or ""),
        "COUCHDB_PASSWORD": str(couchdb_password or ""),
        "COUCHDB_DB": str(couchdb_db or ""),
    }
    missing = [name for name, value in required_config.items() if not value.strip()]
    if missing:
        raise ValueError(
            "CouchDB delivery requires non-empty " + ", ".join(missing)
        )
    credentials = base64.b64encode(f"{couchdb_user}:{couchdb_password}".encode()).decode()
    store = CouchDBHttpSourceStore(
        base_url=couchdb_url,
        db=couchdb_db,
        auth_header=f"Basic {credentials}",
    )
    return CouchDBDeliveryBackend(
        state_db=state_db,
        store=store,
        on_session_changed=on_session_changed,
    )


__all__ = [
    "CouchDBDeliveryBackend",
    "SessionChangedHook",
    "build_couchdb_delivery_backend",
]
