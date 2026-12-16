"""CouchDB source store seam + an in-memory fake for tests.

:class:`CouchDBSourceStore` is the backend-neutral boundary (mirroring the
ingress :class:`IndexAdapter` Protocol). The concrete CouchDB HTTP
adapter is introduced in a later milestone; M1 ships the contract and an
in-memory fake that the rest of the migration tests against.

Idempotent upsert (design "CouchDB revision conflict: retry idempotent upsert
using deterministic document id and content hash"): the caller never supplies a
``_rev``. The store keys on the deterministic ``_id``; a re-put of identical
content is a no-op duplicate that returns the existing revision, and a put of
changed content under the same ``_id`` is accepted and bumps the revision,
unless the document is a revision-scoped source copy or the active
source-revision manifest references that source id. Both immutable exceptions
are fail-closed so pointer publication cannot advance over a silently changed
source. Staged revision records do not block the legacy aggregate writer. This
models a conflict-free upsert without leaking CouchDB revision bookkeeping to
callers.
"""

from __future__ import annotations

import copy
import hashlib
import json
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Protocol, runtime_checkable

from ..rag_ingress.idempotency import IdempotencyOutcome, classify_idempotency, envelope_fingerprint
from ..project_scope import canonicalize_project_scope_kind
from ..session_memory.transcript_model import canonicalize_project_provenance
from .document_model import (
    SourceDocType,
    active_source_revision_pointer_doc_id,
    assert_couchdb_owned,
    assert_hash_like,
    assert_no_secret_like_metadata,
    assert_source_text_clean,
    projection_state_doc_id,
    retention_manifest_doc_id,
    sha256_hash,
)


class SourceStoreError(ValueError):
    """Raised when a document violates the store write contract.

    Delivery classification: a plain ``SourceStoreError`` is *not* proven
    deterministic. Its cause may depend on store state that an operator repair
    or a concurrent writer can still change (for example a non-converging
    coverage manifest or a malformed active control plane), so delivery keeps
    it on the uncertain/replayable lane. Only :class:`SourceContractViolation`
    is terminal for the same input.
    """


class SourceContractViolation(SourceStoreError):
    """A deterministic source write contract violation.

    Raised only where the check depends solely on the incoming document and on
    ``transcript_session`` identity fields (``session_id_hash``/``provider``/
    ``project``/``_id``) that no ingress write path rewrites.  Retrying the same
    delivery job cannot repair it, so ingress delivery quarantines the job
    immediately instead of burning replay attempts.

    Known narrow exception, accepted by design: an unpinned legacy
    ``transcript_session`` can still be replaced wholesale by ``put()`` (e.g. a
    historical import or an operator correction).  If such a correction lands
    inside the few-attempt retry window the mismatch would have vanished on the
    next retry.  Deferring quarantine for that race would also replay every
    genuine mixed-identity payload to ``max_attempts`` without a recorded
    reason, so the corrected payload is instead re-ingested after quarantine.

    ``reason_code`` is a fixed, redaction-safe identifier (no field values) that
    delivery records as ``source_contract_violation:<reason_code>``.

    Anything whose outcome may change with store state (conflicts, CAS races,
    unresolved active control plane, non-converging aggregates) must stay a
    plain :class:`SourceStoreError`/:class:`SourceStoreConflict` (fail-closed).
    """

    def __init__(self, message: str, *, reason_code: str) -> None:
        super().__init__(message)
        self.reason_code = reason_code


class SourceStoreConflict(SourceStoreError):
    """Raised when a conditional additive patch no longer matches its source."""


class SourceStoreResponseTooLarge(SourceStoreError):
    """A bounded store read exceeded the requested response byte limit."""

    code = "couchdb_response_too_large"


IMMUTABLE_SOURCE_REVISION_DOC_TYPES = frozenset(
    {
        SourceDocType.REPO_USAGE_PATTERN,
        SourceDocType.SOURCE_REVISION_MEMBER,
        SourceDocType.SOURCE_REVISION_MANIFEST,
    }
)
SOURCE_REVISION_MEMBER_SOURCE_DOC_TYPES = frozenset(
    {
        SourceDocType.TRANSCRIPT_SESSION,
        SourceDocType.CONVERSATION_CHUNK,
        SourceDocType.TOOL_EVIDENCE_BUNDLE,
    }
)


SOURCE_STORE_BOOKKEEPING_KEYS = frozenset(
    {"_id", "_rev", "idempotency_key", "payload_hash", "envelope_fingerprint"}
)


def _document_envelope_fingerprint(document: dict) -> str:
    """Fingerprint the full source document, excluding store bookkeeping only."""

    return envelope_fingerprint(
        {key: value for key, value in document.items() if key not in SOURCE_STORE_BOOKKEEPING_KEYS}
    )

def _is_revision_scoped_source_copy(document: dict | None) -> bool:
    """Whether a source document is an immutable revision-scoped copy."""

    return bool(document) and (
        "source_snapshot_schema_version" in document
        or "current_source_scope" in document
    )


def _is_immutable_source_document(document: dict | None) -> bool:
    return bool(document) and (
        document.get("doc_type") in IMMUTABLE_SOURCE_REVISION_DOC_TYPES
        or _is_revision_scoped_source_copy(document)
    )


@dataclass(frozen=True)
class StoredRevision:
    doc_id: str
    rev: str
    outcome: str  # accepted | duplicate | conflict_resolved


def _selector_value(doc: dict, key: str):
    value = doc
    for part in key.split("."):
        if not isinstance(value, dict):
            return None
        value = value.get(part)
    return value


def _has_selector_key(doc: dict, key: str) -> bool:
    value = doc
    for part in key.split("."):
        if not isinstance(value, dict) or part not in value:
            return False
        value = value[part]
    return True


def _matches_selector(doc: dict, selector: dict) -> bool:
    """Match the subset of Mango operators used by projection recovery.

    The production store delegates to CouchDB. The in-memory store needs the
    same dotted paths and comparison operators so recovery tests exercise the
    real selector contract instead of silently matching nothing.
    """
    for key, expected in selector.items():
        if key == "$or":
            if not isinstance(expected, list) or not any(
                isinstance(branch, dict) and _matches_selector(doc, branch)
                for branch in expected
            ):
                return False
            continue
        actual = _selector_value(doc, key)
        if isinstance(expected, dict):
            for operator, operand in expected.items():
                if operator == "$lt":
                    try:
                        matches = actual is not None and actual < operand
                    except TypeError:
                        matches = False
                elif operator == "$gt":
                    try:
                        matches = actual is not None and actual > operand
                    except TypeError:
                        matches = False
                elif operator == "$gte":
                    try:
                        matches = actual is not None and actual >= operand
                    except TypeError:
                        matches = False
                elif operator == "$eq":
                    matches = actual == operand
                elif operator == "$in":
                    matches = actual in operand
                elif operator == "$exists":
                    matches = _has_selector_key(doc, key) is bool(operand)
                else:
                    return False
                if not matches:
                    return False
        elif actual != expected:
            return False
    return True


def _project_fields(doc: dict, fields: list[str] | None) -> dict:
    return copy.deepcopy(doc) if not fields else {key: copy.deepcopy(doc.get(key)) for key in fields}


def _apply_sort_spec(docs: list[dict], sort: list) -> list[dict]:
    result = list(docs)
    for spec in reversed(sort):
        items = [(spec, "asc")] if isinstance(spec, str) else list(spec.items())
        for field_name, direction in reversed(items):
            result.sort(
                key=lambda doc, f=str(field_name): (
                    doc.get(f) is not None,
                    str(doc.get(f) or ""),
                ),
                reverse=str(direction) == "desc",
            )
    return result


SESSION_QUERY_MAX_PAGE_SIZE = 128


@runtime_checkable
class CouchDBSourceStore(Protocol):
    def put(self, document: dict) -> StoredRevision: ...

    def put_if_absent(self, document: dict) -> StoredRevision: ...

    def get(self, doc_id: str) -> dict | None: ...

    def get_bounded(self, doc_id: str, *, max_response_bytes: int) -> dict | None: ...

    def list_all_docs_range(
        self,
        *,
        startkey: str = "",
        endkey: str = "",
        limit: int = 256,
        inclusive_end: bool = True,
        max_response_bytes: int | None = 2 * 1024 * 1024,
    ) -> list[dict[str, object]]: ...

    def put_if_revision(
        self,
        document: dict,
        *,
        expected_rev: str,
    ) -> StoredRevision: ...

    def merge_transcript_session_aggregate(
        self,
        *,
        incoming: dict,
        max_attempts: int = 3,
        source_hash_authoritative: bool = False,
    ) -> StoredRevision: ...

    def patch_observed_time_if_content_hash(
        self,
        *,
        doc_id: str,
        expected_content_hash: str,
        expected_rev: str,
        observed_at_start: str,
        observed_at_end: str,
        expected_source_locator_hash: str | None = None,
        replacement_source_locator_hash: str | None = None,
    ) -> StoredRevision: ...

    def iter_by_type(
        self,
        doc_type: str,
        *,
        fields: list[str] | None = None,
        selector: dict | None = None,
        limit: int = 0,
        page_size: int = 10000,
        sort: list | None = None,
        use_index: str | list[str] = "",
        allow_fallback: bool = True,
    ) -> Iterator[dict]: ...

    def find_by_type(
        self,
        doc_type: str,
        *,
        fields: list[str] | None = None,
        selector: dict | None = None,
        limit: int = 0,
        page_size: int = 10000,
        sort: list | None = None,
        use_index: str | list[str] = "",
        allow_fallback: bool = True,
    ) -> list[dict]: ...

    def find_by_session(
        self,
        *,
        session_id_hash: str,
        doc_type: str = "",
        fields: list[str] | None = None,
        progress_callback=None,
    ) -> list[dict]: ...

    def iter_by_session(
        self,
        *,
        session_id_hash: str,
        doc_type: str,
        fields: list[str] | None = None,
        selector: dict | None = None,
        page_size: int = 128,
        max_page_bytes: int = 524288,
        use_index: str | list[str] = "",
        allow_fallback: bool = True,
    ) -> Iterator[dict]: ...

    def delete(self, doc_id: str) -> bool: ...

    def delete_if_revision(
        self,
        doc_id: str,
        *,
        expected_rev: str,
        require_no_downstream_refs: bool = False,
    ) -> bool: ...

    def get_db_identity(self) -> dict[str, object]: ...

    def get_many_status(
        self,
        doc_ids: Sequence[str],
        *,
        page_size: int = 100,
        max_response_bytes: int | None = 2 * 1024 * 1024,
    ) -> dict[str, dict[str, object]]: ...

    def read_change_sequence(self) -> str: ...

    def changes_since(self, *, since: str, limit: int = 2000) -> list[dict[str, object]]: ...


def _require_active_source_revision_allows_write(
    *,
    store: CouchDBSourceStore,
    doc_id: str,
    doc_type: str,
    session_id_hash: str,
    allow_active_append: bool = False,
) -> None:
    """Reject ordinary source writes while an active revision controls the session."""

    if doc_type not in SOURCE_REVISION_MEMBER_SOURCE_DOC_TYPES:
        return
    pointer = store.get(active_source_revision_pointer_doc_id(session_id_hash))
    if pointer is None:
        return
    # Once a pointer exists, source mutation depends on its complete immutable
    # control plane. A missing or corrupt member/manifest must not broaden the
    # write path back to legacy unpinned behavior.
    from .source_revision import (
        SourceRevisionResolutionError,
        active_source_origin_document_ids,
        resolve_active_source_revision,
    )

    try:
        resolved = resolve_active_source_revision(
            store=store,
            session_id_hash=session_id_hash,
        )
    except SourceRevisionResolutionError as exc:
        raise SourceStoreConflict("active source revision is invalid") from exc
    source_documents = (
        *resolved.sessions,
        *resolved.conversation_chunks,
        *resolved.tool_evidence_bundles,
    )
    if any(str(document.get("_id") or "") == doc_id for document in source_documents):
        raise SourceStoreConflict("source revision member makes source document immutable")
    if doc_id in active_source_origin_document_ids(resolved) and not allow_active_append:
        # Snapshot members have distinct immutable ids, while ordinary writers
        # address their mutable origin ids.  Reject that raw-origin overwrite:
        # it needs an explicit expected-predecessor successor. Unreferenced
        # additions remain compatible with the live-ingress append contract.
        raise SourceStoreConflict("active source revision requires an explicit successor")


def _require_active_source_revision_allows_delete(
    *,
    store: CouchDBSourceStore,
    document: dict,
) -> None:
    """Reject deletion that would corrupt the currently active revision."""

    doc_id = str(document.get("_id") or "")
    doc_type = str(document.get("doc_type") or "")
    if (
        _is_immutable_source_document(document)
        or doc_type == SourceDocType.ACTIVE_SOURCE_REVISION
    ):
        raise SourceStoreConflict(
            "active source revision document is immutable and cannot be deleted"
        )
    session_id_hash = str(document.get("session_id_hash") or "")
    if not session_id_hash:
        return
    pointer_id = active_source_revision_pointer_doc_id(session_id_hash)
    pointer = store.get(pointer_id)
    # A retention precheck is not a delete boundary: a pointer may publish
    # after its first absence check. Re-read immediately before deciding that
    # the document is unpinned, then resolve the observed control plane below.
    if pointer is None:
        pointer = store.get(pointer_id)
    if pointer is None:
        return

    from .source_revision import (
        SourceRevisionResolutionError,
        resolve_active_source_revision,
    )

    try:
        resolved = resolve_active_source_revision(
            store=store,
            session_id_hash=session_id_hash,
        )
    except SourceRevisionResolutionError as exc:
        raise SourceStoreConflict("active source revision is invalid") from exc

    if resolved.manifest_id is None:
        raise SourceStoreConflict("active source revision is invalid")
    manifest = store.get(resolved.manifest_id)
    if manifest is None:
        raise SourceStoreConflict("active source revision is invalid")
    if store.get(pointer_id) != pointer:
        raise SourceStoreConflict("active source revision changed during delete")
    protected_document_ids = {
        pointer_id,
        resolved.manifest_id,
        *(str(member.get("member_id") or "") for member in manifest["members"]),
        *(
            str(source.get("_id") or "")
            for source in (
                *resolved.sessions,
                *resolved.conversation_chunks,
                *resolved.tool_evidence_bundles,
            )
        ),
    }
    if doc_id in protected_document_ids:
        raise SourceStoreConflict("active source revision document cannot be deleted")


def _downstream_references_exist(*, store: CouchDBSourceStore, session_id_hash: str) -> bool:
    """Return True if any downstream control or evidence reference exists for session."""

    if not session_id_hash:
        return False
    control_ids = (
        active_source_revision_pointer_doc_id(session_id_hash),
        projection_state_doc_id(session_id_hash),
        retention_manifest_doc_id(session_id_hash),
    )
    status_reader = getattr(store, "get_many_status", None)
    if callable(status_reader):
        status_map = status_reader(control_ids)
        if any(info.get("status") == "present" for info in status_map.values()):
            return True
    elif any(store.get(control_id) is not None for control_id in control_ids):
        return True
    bundles = store.find_by_session(
        session_id_hash=session_id_hash,
        doc_type=SourceDocType.TOOL_EVIDENCE_BUNDLE,
        fields=["_id"],
    )
    return bool(bundles)


def payload_hash(document: dict) -> str:
    """The natural payload identity used for idempotency.

    Conversation chunks and bundles carry a ``content_hash``; coverage manifests
    carry a ``coverage_hash``; the remaining families hash their public-safe
    body. The result is never raw text. Shared by the in-memory and HTTP stores
    so their dedup behavior is identical.
    """

    doc_type = str(document.get("doc_type") or "")
    if doc_type == SourceDocType.REPO_USAGE_PATTERN:
        return _structured_payload_hash(
            {k: v for k, v in document.items() if k not in SOURCE_STORE_BOOKKEEPING_KEYS}
        )
    if doc_type == SourceDocType.TOOL_EVIDENCE_BUNDLE:
        return _structured_payload_hash(
            {
                "doc_type": doc_type,
                "content_hash": str(document.get("content_hash") or ""),
                "coverage_hash": str(document.get("coverage_hash") or ""),
                "observed_at_start": str(document.get("observed_at_start") or ""),
                "observed_at_end": str(document.get("observed_at_end") or ""),
            }
        )
    if doc_type == SourceDocType.CONVERSATION_CHUNK:
        return _structured_payload_hash(
            {
                "doc_type": doc_type,
                "content_hash": str(document.get("content_hash") or ""),
                "observed_at_start": str(document.get("observed_at_start") or ""),
                "observed_at_end": str(document.get("observed_at_end") or ""),
                "turn_start_index": int(document.get("turn_start_index") or 0),
                "turn_end_index": int(document.get("turn_end_index") or 0),
                "part_index": int(document.get("part_index") or 0),
                "part_count": int(document.get("part_count") or 0),
                "char_start": int(document.get("char_start") or 0),
                "char_end": int(document.get("char_end") or 0),
            }
        )
    for key in ("content_hash", "coverage_hash"):
        if value := document.get(key):
            return _structured_payload_hash(
                {
                    key: str(value),
                    "observed_at_start": str(document.get("observed_at_start") or ""),
                    "observed_at_end": str(document.get("observed_at_end") or ""),
                }
            )
    payload = {k: v for k, v in document.items() if k not in SOURCE_STORE_BOOKKEEPING_KEYS}
    try:
        return _structured_payload_hash(payload)
    except (TypeError, ValueError):
        blob = repr(sorted(payload.items()))
        return "sha256:" + hashlib.sha256(blob.encode("utf-8")).hexdigest()


def _structured_payload_hash(identity: dict) -> str:
    encoded = json.dumps(
        identity,
        ensure_ascii=True,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return "sha256:" + hashlib.sha256(encoded).hexdigest()


def _classify_document_idempotency(
    existing: dict | None,
    *,
    doc_id: str,
    incoming_hash: str,
    incoming_fingerprint: str,
):
    normalized = copy.deepcopy(existing) if existing is not None else None
    if normalized is not None:
        # Recompute from document fields so identity-schema upgrades do not turn
        # an exact legacy duplicate into a one-time false conflict merely because
        # its stored bookkeeping hash used the older identity contract. The same
        # rule applies to a legacy document with no stored envelope fingerprint.
        normalized["payload_hash"] = payload_hash(normalized)
        if not normalized.get("envelope_fingerprint"):
            normalized["envelope_fingerprint"] = _document_envelope_fingerprint(normalized)
    return classify_idempotency(
        normalized,
        idempotency_key=doc_id,
        payload_hash=incoming_hash,
        envelope_fingerprint=incoming_fingerprint,
    )


def validate_for_write(document: dict) -> None:
    doc_id = document.get("_id")
    if not doc_id:
        raise SourceStoreError("document is missing a deterministic _id")
    doc_type = document.get("doc_type", "")
    assert_couchdb_owned(doc_type)
    if doc_type == SourceDocType.REPO_USAGE_PATTERN:
        from .document_model import repo_usage_pattern_doc_id, _finalize, sha256_hash
        provenance = document.get("provenance") or {}
        if (str(doc_id) != repo_usage_pattern_doc_id(str(provenance.get("original_idempotency_key") or ""))
                or document.get("authority") != "non_authoritative_original"
                or document.get("recall_eligible") is not False
                or document.get("projection_enabled") is not False
                or document.get("processing_stage") != "raw_source_stored"
                or document.get("document_kind") != SourceDocType.REPO_USAGE_PATTERN
                or document.get("target_profile") != "index-procedural-memory"
                or any(key in document for key in ("accepted", "current", "card_type", "typed_payload"))
                or document.get("content_hash") != sha256_hash(str(document.get("body") or ""))
                or (document.get("original_document") or {}).get("body") != document.get("body")):
            raise SourceStoreError("procedural original authority contract is invalid")
        assert_hash_like("session_id_hash", str(document.get("session_id_hash") or ""))
        _finalize(document)
    if doc_type == SourceDocType.ACTIVE_SOURCE_REVISION:
        session_id_hash = str(document.get("session_id_hash") or "")
        try:
            assert_hash_like("session_id_hash", session_id_hash)
        except ValueError as exc:
            raise SourceStoreError("active source revision pointer id is invalid") from exc
        if str(doc_id) != active_source_revision_pointer_doc_id(session_id_hash):
            raise SourceStoreError("active source revision pointer id is invalid")
    assert_no_secret_like_metadata(document)
    body = document.get("body")
    if isinstance(body, str) and body:
        # Defense in depth: builders already enforce this, but a hand-built doc
        # written straight to the store must still pass the fail-closed gate.
        assert_source_text_clean(body)


def _chronological_bound(values: tuple[object, object], *, latest: bool) -> str:
    parsed_values: list[tuple[datetime, str]] = []
    fallback_values: list[str] = []
    for value in values:
        text = str(value or "").strip()
        if not text:
            continue
        fallback_values.append(text)
        try:
            parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
        except ValueError:
            continue
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        parsed_values.append((parsed.astimezone(timezone.utc), text))
    if parsed_values:
        return (max(parsed_values) if latest else min(parsed_values))[1]
    if not fallback_values:
        return ""
    return max(fallback_values) if latest else min(fallback_values)


def assert_transcript_session_identity(*, existing: dict | None, incoming: dict) -> None:
    """Reject an incoming ``transcript_session`` envelope whose identity differs
    from the stored aggregate.

    This is the merge's deterministic identity gate, exposed so ingress can run
    the same check *before* writing any ``conversation_chunk`` document and so
    reject a mixed-identity payload without leaving an orphan chunk behind.
    ``existing is None`` always passes (first write).
    """

    if existing is None:
        return
    if existing.get("doc_type") != SourceDocType.TRANSCRIPT_SESSION:
        # Store-state corruption under a transcript_session id: not determined
        # by the incoming payload, so it stays a non-terminal store error.
        raise SourceStoreError("existing aggregate is not a transcript_session document")
    if str(existing.get("_id") or "") != str(incoming.get("_id") or ""):
        raise SourceContractViolation(
            "transcript session document id changed",
            reason_code="transcript_session_document_id_changed",
        )
    for field in ("session_id_hash", "provider", "project"):
        old = str(existing.get(field) or "")
        new = str(incoming.get(field) or "")
        if old and new and old != new:
            # Neither this merge nor any other ingress path rewrites identity
            # fields, so the same incoming envelope fails identically on every
            # delivery retry.  Only an out-of-band legacy ``put()`` replacement
            # can change the answer; see SourceContractViolation.
            raise SourceContractViolation(
                f"transcript session {field} changed",
                reason_code=f"transcript_session_{field}_changed",
            )


_PROJECT_PROVENANCE_EVIDENCE_RANK = {
    "payload_workspace": 80,
    "payload_cwd": 70,
    "derived_worktree": 60,
    "provider_metadata": 50,
    "session_sticky": 40,
    "cli_fallback": 30,
    "migration_fallback": 20,
    "unknown_fallback": 10,
}


def _merge_project_provenance(existing_value: object, incoming_value: object) -> str:
    """Choose the stronger additive provenance token without making it identity.

    Legacy documents may omit the field and future clients may emit a new
    lowercase token. Keep the existing token when evidence strength is equal so
    aggregate merges do not flap; a strictly stronger incoming token wins.
    """
    existing = canonicalize_project_provenance(existing_value)
    incoming = canonicalize_project_provenance(incoming_value)
    if not existing:
        return incoming
    if not incoming or existing == incoming:
        return existing
    existing_rank = _PROJECT_PROVENANCE_EVIDENCE_RANK.get(existing, 0)
    incoming_rank = _PROJECT_PROVENANCE_EVIDENCE_RANK.get(incoming, 0)
    if incoming_rank > existing_rank:
        return incoming
    return existing


def _merge_project_scope_kind(existing_value: object, incoming_value: object) -> str:
    return canonicalize_project_scope_kind(existing_value) or canonicalize_project_scope_kind(incoming_value)


def merge_transcript_session_documents(
    *,
    existing: dict | None,
    incoming: dict,
    source_hash_authoritative: bool = False,
) -> dict:
    """Pure cumulative merge for the live ``transcript_session`` envelope.

    Ingress contributes only identity metadata and cumulative event-time bounds.
    Projector-owned currentness fields already present on the latest CouchDB
    revision win over the incoming envelope.  This makes it safe for the HTTP
    adapter to re-read and re-run this merge after every CAS conflict.
    """

    validate_for_write(incoming)
    if incoming.get("doc_type") != SourceDocType.TRANSCRIPT_SESSION:
        raise SourceContractViolation(
            "aggregate merge requires a transcript_session document",
            reason_code="aggregate_merge_requires_transcript_session",
        )

    if existing is None:
        merged = copy.deepcopy(incoming)
        for field in ("_rev", "idempotency_key", "payload_hash", "envelope_fingerprint"):
            merged.pop(field, None)
        return merged

    assert_transcript_session_identity(existing=existing, incoming=incoming)

    merged = copy.deepcopy(existing)
    for field in ("_rev", "idempotency_key", "payload_hash", "envelope_fingerprint"):
        merged.pop(field, None)
    for field in (
        "doc_type",
        "schema_version",
        "owner",
        "provider",
        "project",
        "session_id_hash",
        "source_locator_hash",
        "redaction_version",
    ):
        if incoming.get(field) not in (None, ""):
            merged[field] = copy.deepcopy(incoming[field])
    for field in ("started_at", "observed_at_start"):
        merged[field] = _chronological_bound(
            (existing.get(field), incoming.get(field)), latest=False
        )
    for field in ("ended_at", "observed_at_end"):
        merged[field] = _chronological_bound(
            (existing.get(field), incoming.get(field)), latest=True
        )
    if source_hash_authoritative and incoming.get("source_hash"):
        merged["source_hash"] = copy.deepcopy(incoming["source_hash"])
    else:
        merged["source_hash"] = copy.deepcopy(
            existing.get("source_hash") or incoming.get("source_hash") or ""
        )
    for field in ("materialized_at", "source_status"):
        merged[field] = copy.deepcopy(existing.get(field) or incoming.get(field) or "")
    project_provenance = _merge_project_provenance(
        existing.get("project_provenance"), incoming.get("project_provenance")
    )
    if project_provenance:
        merged["project_provenance"] = project_provenance
    else:
        merged.pop("project_provenance", None)
    scope_kind = _merge_project_scope_kind(existing.get("project_scope_kind"), incoming.get("project_scope_kind"))
    if scope_kind:
        merged["project_scope_kind"] = scope_kind
    else:
        merged.pop("project_scope_kind", None)
    validate_for_write(merged)
    return merged


class InMemoryCouchDBSourceStore:
    """In-memory :class:`CouchDBSourceStore` for tests and dry runs."""

    def __init__(
        self,
        *,
        db_name: str = "transcript_source",
        instance_start_time: str = "in-memory-0",
        base_url: str = "",
    ) -> None:
        self._docs: dict[str, dict] = {}
        self._change_seq = 0
        self._changes_log: list[tuple[int, str, bool]] = []
        self._db_name = str(db_name)
        self._instance_start_time = str(instance_start_time)
        self._base_url = str(base_url).rstrip("/")
        self._deleted_revs: dict[str, str] = {}

    def _note_change(self, doc_id: str, *, deleted: bool = False) -> None:
        self._change_seq += 1
        self._changes_log.append((self._change_seq, str(doc_id), bool(deleted)))

    def read_change_sequence(self) -> str:
        return str(self._change_seq)

    def changes_since(self, *, since: str, limit: int = 2000) -> list[dict[str, object]]:
        try:
            start = int(str(since or "0"))
        except ValueError:
            start = 0
        rows = [
            {"seq": str(seq), "id": doc_id, "deleted": deleted}
            for seq, doc_id, deleted in self._changes_log
            if seq > start
        ]
        return rows[: max(0, int(limit))]

    def _require_source_document_unpinned(
        self,
        doc_id: str,
        *,
        doc_type: str,
        session_id_hash: str,
        allow_active_append: bool = False,
    ) -> None:
        _require_active_source_revision_allows_write(
            store=self,
            doc_id=doc_id,
            doc_type=doc_type,
            session_id_hash=session_id_hash,
            allow_active_append=allow_active_append,
        )

    def put(self, document: dict) -> StoredRevision:
        validate_for_write(document)
        if _is_immutable_source_document(document):
            return self.put_if_absent(document)
        doc_id = str(document["_id"])
        incoming_hash = payload_hash(document)
        incoming_fingerprint = _document_envelope_fingerprint(document)
        existing = self._docs.get(doc_id)

        decision = _classify_document_idempotency(
            existing,
            doc_id=doc_id,
            incoming_hash=incoming_hash,
            incoming_fingerprint=incoming_fingerprint,
        )
        if existing is not None and decision.outcome == IdempotencyOutcome.DUPLICATE:
            return StoredRevision(doc_id=doc_id, rev=str(existing["_rev"]), outcome="duplicate")
        if _is_immutable_source_document(existing):
            raise SourceStoreConflict("immutable source document already exists")

        source_document = existing if existing is not None else document
        self._require_source_document_unpinned(
            doc_id,
            doc_type=str(source_document.get("doc_type") or ""),
            session_id_hash=str(source_document.get("session_id_hash") or ""),
        )

        if existing is None:
            rev_number = 1
            outcome = "accepted"
        else:
            rev_number = int(str(existing["_rev"]).split("-", 1)[0]) + 1
            outcome = "conflict_resolved"

        rev = f"{rev_number}-{incoming_hash.split(':', 1)[-1][:12]}"
        stored = copy.deepcopy(document)
        stored["_rev"] = rev
        # Bookkeeping makes a later put re-use classify_idempotency without
        # recomputing the prior payload identity or canonical envelope.
        stored["idempotency_key"] = doc_id
        stored["payload_hash"] = incoming_hash
        stored["envelope_fingerprint"] = incoming_fingerprint
        self._docs[doc_id] = stored
        self._deleted_revs.pop(doc_id, None)
        self._note_change(doc_id)
        return StoredRevision(doc_id=doc_id, rev=rev, outcome=outcome)

    def put_if_absent(self, document: dict) -> StoredRevision:
        """Add one immutable document without replacing a different payload."""

        validate_for_write(document)
        doc_id = str(document["_id"])
        incoming_hash = payload_hash(document)
        incoming_fingerprint = _document_envelope_fingerprint(document)
        existing = self._docs.get(doc_id)
        if existing is not None:
            decision = _classify_document_idempotency(
                existing,
                doc_id=doc_id,
                incoming_hash=incoming_hash,
                incoming_fingerprint=incoming_fingerprint,
            )
            if decision.outcome == IdempotencyOutcome.DUPLICATE:
                return StoredRevision(
                    doc_id=doc_id,
                    rev=str(existing.get("_rev") or ""),
                    outcome="duplicate",
                )
            self._require_source_document_unpinned(
                doc_id,
                doc_type=str(existing.get("doc_type") or ""),
                session_id_hash=str(existing.get("session_id_hash") or ""),
                allow_active_append=True,
            )
            raise SourceStoreConflict("immutable source document already exists")

        self._require_source_document_unpinned(
            doc_id,
            doc_type=str(document.get("doc_type") or ""),
            session_id_hash=str(document.get("session_id_hash") or ""),
            allow_active_append=True,
        )

        rev = f"1-{incoming_hash.split(':', 1)[-1][:12]}"
        stored = copy.deepcopy(document)
        stored["_rev"] = rev
        stored["idempotency_key"] = doc_id
        stored["payload_hash"] = incoming_hash
        stored["envelope_fingerprint"] = incoming_fingerprint
        self._docs[doc_id] = stored
        self._deleted_revs.pop(doc_id, None)
        self._note_change(doc_id)
        return StoredRevision(doc_id=doc_id, rev=rev, outcome="accepted")

    def get(self, doc_id: str) -> dict | None:
        stored = self._docs.get(doc_id)
        return copy.deepcopy(stored) if stored is not None else None

    def get_bounded(self, doc_id: str, *, max_response_bytes: int) -> dict | None:
        """Test adapter equivalent of a bounded GET; production bounds are HTTP-side."""

        stored = self._docs.get(doc_id)
        if stored is None:
            return None
        if max_response_bytes < 1:
            raise ValueError("bounded GET byte limit must be positive")
        encoder = json.JSONEncoder(
            ensure_ascii=True,
            sort_keys=True,
            separators=(",", ":"),
        )
        size = 0
        for part in encoder.iterencode(stored):
            size += len(part.encode("utf-8"))
            if size > max_response_bytes:
                raise SourceStoreResponseTooLarge("bounded GET response byte limit exceeded")
        return copy.deepcopy(stored)

    def list_all_docs_range(
        self,
        *,
        startkey: str = "",
        endkey: str = "",
        limit: int = 256,
        inclusive_end: bool = True,
        max_response_bytes: int | None = 2 * 1024 * 1024,
    ) -> list[dict[str, object]]:
        del max_response_bytes
        if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1:
            raise ValueError("all_docs range limit must be a positive integer")
        if not isinstance(startkey, str) or not isinstance(endkey, str):
            raise ValueError("all_docs range keys must be strings")
        rows: list[dict[str, object]] = []
        for doc_id in sorted(self._docs):
            if startkey and doc_id < startkey:
                continue
            if endkey and (doc_id > endkey if inclusive_end else doc_id >= endkey):
                continue
            doc = self._docs[doc_id]
            rows.append(
                {
                    "id": doc_id,
                    "key": doc_id,
                    "rev": str(doc.get("_rev") or ""),
                    "deleted": bool(doc.get("_deleted")),
                }
            )
            if len(rows) >= limit:
                break
        return rows

    def put_if_revision(
        self,
        document: dict,
        *,
        expected_rev: str,
    ) -> StoredRevision:
        validate_for_write(document)
        if document.get("doc_type") in IMMUTABLE_SOURCE_REVISION_DOC_TYPES:
            raise SourceStoreConflict("immutable source document must be additive")
        doc_id = str(document["_id"])
        current = self._docs.get(doc_id)
        current_rev = str((current or {}).get("_rev") or "")
        if current_rev != str(expected_rev or ""):
            raise SourceStoreConflict("conditional source revision changed")
        incoming_hash = payload_hash(document)
        incoming_fingerprint = _document_envelope_fingerprint(document)
        decision = _classify_document_idempotency(
            current,
            doc_id=doc_id,
            incoming_hash=incoming_hash,
            incoming_fingerprint=incoming_fingerprint,
        )
        if current is not None and decision.outcome == IdempotencyOutcome.DUPLICATE:
            return StoredRevision(doc_id=doc_id, rev=current_rev, outcome="duplicate")
        if _is_revision_scoped_source_copy(document) or _is_revision_scoped_source_copy(current):
            source_document = current if current is not None else document
            self._require_source_document_unpinned(
                doc_id,
                doc_type=str(source_document.get("doc_type") or ""),
                session_id_hash=str(source_document.get("session_id_hash") or ""),
            )
            raise SourceStoreConflict("immutable source document must be additive")
        self._require_source_document_unpinned(
            doc_id,
            doc_type=str(current.get("doc_type") or "") if current is not None else str(document.get("doc_type") or ""),
            session_id_hash=str(current.get("session_id_hash") or "") if current is not None else str(document.get("session_id_hash") or ""),
        )
        rev_number = int(current_rev.split("-", 1)[0]) + 1 if current_rev else 1
        rev = f"{rev_number}-{incoming_hash.split(':', 1)[-1][:12]}"
        stored = copy.deepcopy(document)
        stored.pop("_rev", None)
        stored["_rev"] = rev
        stored["idempotency_key"] = doc_id
        stored["payload_hash"] = incoming_hash
        stored["envelope_fingerprint"] = incoming_fingerprint
        self._docs[doc_id] = stored
        self._deleted_revs.pop(doc_id, None)
        self._note_change(doc_id)
        return StoredRevision(
            doc_id=doc_id,
            rev=rev,
            outcome="conflict_resolved" if current is not None else "accepted",
        )

    def merge_transcript_session_aggregate(
        self,
        *,
        incoming: dict,
        max_attempts: int = 3,
        source_hash_authoritative: bool = False,
    ) -> StoredRevision:
        if max_attempts < 1:
            raise SourceStoreError("aggregate merge max_attempts must be positive")
        document_id = str(incoming.get("_id") or "")
        current = self._docs.get(document_id) if document_id else None
        merged = merge_transcript_session_documents(
            existing=current,
            incoming=incoming,
            source_hash_authoritative=source_hash_authoritative,
        )
        return self.put(merged)

    def patch_observed_time_if_content_hash(
        self,
        *,
        doc_id: str,
        expected_content_hash: str,
        expected_rev: str,
        observed_at_start: str,
        observed_at_end: str,
        expected_source_locator_hash: str | None = None,
        replacement_source_locator_hash: str | None = None,
    ) -> StoredRevision:
        """CAS-patch temporal metadata and an optional legacy locator hash."""

        if replacement_source_locator_hash is not None:
            assert_hash_like("replacement_source_locator_hash", replacement_source_locator_hash)
        current = self._docs.get(doc_id)
        if current is None:
            raise SourceStoreConflict("conditional temporal patch source is missing")
        if str(current.get("content_hash") or "") != str(expected_content_hash or ""):
            raise SourceStoreConflict("conditional temporal patch content changed")
        if not expected_rev or str(current.get("_rev") or "") != str(expected_rev):
            raise SourceStoreConflict("conditional temporal patch revision changed")
        current_locator_hash = str(current.get("source_locator_hash") or "")
        if (
            expected_source_locator_hash is not None
            and current_locator_hash != expected_source_locator_hash
        ):
            raise SourceStoreConflict("conditional temporal patch locator changed")
        if (
            str(current.get("observed_at_start") or "") == str(observed_at_start or "")
            and str(current.get("observed_at_end") or "") == str(observed_at_end or "")
            and (
                replacement_source_locator_hash is None
                or current_locator_hash == replacement_source_locator_hash
            )
        ):
            return StoredRevision(
                doc_id=doc_id,
                rev=str(current.get("_rev") or ""),
                outcome="duplicate",
            )
        self._require_source_document_unpinned(
            doc_id,
            doc_type=str(current.get("doc_type") or ""),
            session_id_hash=str(current.get("session_id_hash") or ""),
        )
        updated = copy.deepcopy(current)
        for key in ("_rev", "idempotency_key", "payload_hash", "envelope_fingerprint"):
            updated.pop(key, None)
        updated["observed_at_start"] = str(observed_at_start or "")
        updated["observed_at_end"] = str(observed_at_end or "")
        if (
            replacement_source_locator_hash is None
            or current_locator_hash == replacement_source_locator_hash
        ):
            return self.put(updated)

        updated["source_locator_hash"] = replacement_source_locator_hash
        validate_for_write(updated)
        incoming_hash = payload_hash(updated)
        incoming_fingerprint = _document_envelope_fingerprint(updated)
        current_rev = str(current.get("_rev") or "")
        rev_number = int(current_rev.split("-", 1)[0]) + 1
        rev = f"{rev_number}-{incoming_hash.split(':', 1)[-1][:12]}"
        updated["_rev"] = rev
        updated["idempotency_key"] = doc_id
        updated["payload_hash"] = incoming_hash
        updated["envelope_fingerprint"] = incoming_fingerprint
        self._docs[doc_id] = updated
        self._note_change(doc_id)
        return StoredRevision(doc_id=doc_id, rev=rev, outcome="conflict_resolved")

    def find_by_session(
        self,
        *,
        session_id_hash: str,
        doc_type: str = "",
        fields: list[str] | None = None,
        progress_callback=None,
    ) -> list[dict]:
        results = [
            copy.deepcopy(doc)
            for doc in self._docs.values()
            if doc.get("session_id_hash") == session_id_hash
            and (doc.get("doc_type") == doc_type if doc_type else doc.get("doc_type") != SourceDocType.REPO_USAGE_PATTERN)
        ]
        if fields:
            results = [{key: doc[key] for key in fields if key in doc} for doc in results]
        results.sort(key=lambda d: str(d.get("_id")))
        if progress_callback is not None:
            try:
                progress_callback(len(results), 0)
            except Exception:
                pass
        return results

    def iter_by_session(
        self,
        *,
        session_id_hash: str,
        doc_type: str,
        fields: list[str] | None = None,
        selector: dict | None = None,
        page_size: int = SESSION_QUERY_MAX_PAGE_SIZE,
        max_page_bytes: int = 524288,
        use_index: str | list[str] = "",
        allow_fallback: bool = True,
    ) -> Iterator[dict]:
        if not session_id_hash or not doc_type:
            raise SourceStoreError("session query requires exact session and document type")
        if not allow_fallback and not use_index:
            raise ValueError("allow_fallback=False requires use_index")
        size = min(SESSION_QUERY_MAX_PAGE_SIZE, max(1, int(page_size)))
        extra_selector = dict(selector or {})
        if "session_id_hash" in extra_selector or "doc_type" in extra_selector:
            raise SourceStoreError("session query selector cannot override its scope")
        scoped_selector = {
            **extra_selector,
            "session_id_hash": session_id_hash,
            "doc_type": doc_type,
        }
        # This in-memory adapter is test-only. It yields insertion-ordered pages
        # without constructing a second list containing every matching body.
        page: list[dict] = []
        for document in self._docs.values():
            if not _matches_selector(document, scoped_selector):
                continue
            page.append(_project_fields(document, fields))
            if len(page) < size:
                continue
            encoded_size = len(
                json.dumps(page, ensure_ascii=True, sort_keys=True, separators=(",", ":")).encode(
                    "utf-8"
                )
            )
            if encoded_size > int(max_page_bytes):
                raise SourceStoreResponseTooLarge("session query page byte limit exceeded")
            yield from page
            page = []
        if page:
            encoded_size = len(
                json.dumps(page, ensure_ascii=True, sort_keys=True, separators=(",", ":")).encode(
                    "utf-8"
                )
            )
            if encoded_size > int(max_page_bytes):
                raise SourceStoreResponseTooLarge("session query page byte limit exceeded")
            yield from page

    def delete(self, doc_id: str) -> bool:
        existing = self._docs.get(doc_id)
        if existing is None:
            return False
        _require_active_source_revision_allows_delete(store=self, document=existing)
        prev_rev = str(existing.get("_rev") or "1-0")
        rev_num = int(prev_rev.split("-", 1)[0]) + 1 if prev_rev.split("-", 1)[0].isdigit() else 2
        self._docs.pop(doc_id)
        self._deleted_revs[doc_id] = f"{rev_num}-deleted"
        self._note_change(doc_id, deleted=True)
        return True

    def delete_if_revision(
        self,
        doc_id: str,
        *,
        expected_rev: str,
        require_no_downstream_refs: bool = False,
    ) -> bool:
        """Delete only when the stored revision still matches ``expected_rev``."""

        if not isinstance(expected_rev, str) or not expected_rev:
            raise SourceStoreConflict("conditional delete requires expected_rev")
        existing = self._docs.get(doc_id)
        if existing is None:
            return False
        if str(existing.get("_rev") or "") != expected_rev:
            raise SourceStoreConflict("conditional delete revision changed")
        if require_no_downstream_refs:
            sid = str(existing.get("session_id_hash") or "")
            if sid and _downstream_references_exist(store=self, session_id_hash=sid):
                raise SourceStoreConflict("conditional delete blocked by downstream reference")
        _require_active_source_revision_allows_delete(store=self, document=existing)
        prev_rev = str(existing.get("_rev") or "1-0")
        rev_num = int(prev_rev.split("-", 1)[0]) + 1 if prev_rev.split("-", 1)[0].isdigit() else 2
        self._docs.pop(doc_id)
        self._deleted_revs[doc_id] = f"{rev_num}-deleted"
        self._note_change(doc_id, deleted=True)
        return True

    def get_db_identity(self) -> dict[str, object]:
        """Return safe database identity metadata without secrets or raw URLs."""

        return {
            "db_name": self._db_name,
            "instance_start_time": self._instance_start_time,
            "db_instance_id": sha256_hash(
                f"in-memory-db-instance:{self._db_name}:{self._instance_start_time}:{self._base_url or 'in-memory'}"
            ),
            "update_seq": str(self._change_seq),
            "doc_count": len(self._docs),
            "url_fingerprint": sha256_hash(self._base_url or "in-memory"),
        }

    def get_many_status(
        self,
        doc_ids: Sequence[str],
        *,
        page_size: int = 100,
        max_response_bytes: int | None = 2 * 1024 * 1024,
    ) -> dict[str, dict[str, object]]:
        """Return present/missing/deleted(tombstone) status for exact document keys."""

        del page_size, max_response_bytes
        unique = list(dict.fromkeys(str(doc_id) for doc_id in doc_ids if str(doc_id)))
        result: dict[str, dict[str, object]] = {}
        for doc_id in unique:
            existing = self._docs.get(doc_id)
            if existing is not None:
                result[doc_id] = {"status": "present", "rev": str(existing.get("_rev") or "")}
            elif doc_id in self._deleted_revs:
                result[doc_id] = {"status": "deleted", "rev": self._deleted_revs[doc_id]}
            else:
                result[doc_id] = {"status": "missing", "rev": ""}
        return result

    def all_docs(self) -> list[dict]:
        return [copy.deepcopy(doc) for doc in self._docs.values()]

    def iter_by_type(
        self,
        doc_type: str,
        *,
        fields: list[str] | None = None,
        selector: dict | None = None,
        limit: int = 0,
        page_size: int = 10000,
        sort: list | None = None,
        use_index: str | list[str] = "",
        allow_fallback: bool = True,
    ) -> Iterator[dict]:
        del page_size
        if not allow_fallback and not use_index:
            raise ValueError("allow_fallback=False requires use_index")
        selector = {**(selector or {}), "doc_type": doc_type}
        docs = [
            doc
            for doc in sorted(
                self._docs.values(), key=lambda item: str(item.get("_id") or "")
            )
            if _matches_selector(doc, selector)
        ]
        if sort:
            docs = _apply_sort_spec(docs, sort)
        yielded = 0
        for doc in docs:
            if limit > 0 and yielded >= limit:
                break
            yielded += 1
            yield _project_fields(doc, fields)

    def find_by_type(
        self,
        doc_type: str,
        *,
        fields: list[str] | None = None,
        selector: dict | None = None,
        limit: int = 0,
        page_size: int = 10000,
        sort: list | None = None,
        use_index: str | list[str] = "",
        allow_fallback: bool = True,
    ) -> list[dict]:
        return list(
            self.iter_by_type(
                doc_type,
                fields=fields,
                selector=selector,
                limit=limit,
                page_size=page_size,
                sort=sort,
                use_index=use_index,
                allow_fallback=allow_fallback,
            )
        )


__all__ = [
    "CouchDBSourceStore",
    "InMemoryCouchDBSourceStore",
    "IMMUTABLE_SOURCE_REVISION_DOC_TYPES",
    "SOURCE_REVISION_MEMBER_SOURCE_DOC_TYPES",
    "SourceContractViolation",
    "SourceStoreConflict",
    "SourceStoreError",
    "StoredRevision",
    "assert_transcript_session_identity",
    "merge_transcript_session_documents",
    "payload_hash",
    "validate_for_write",
]
