"""Historical import orchestrator: provider source -> CouchDB source store.

Pipeline (design "Historical Import"):

    enumerate locator -> resolve project (hierarchy authority) -> rebuild
    (parse + redact via the existing provider parsers) -> write
    transcript_session + conversation_chunk + coverage_manifest docs.

Fail-closed throughout: an unreadable/unparseable source, a still-leaking chunk,
or an unsupported provider lane never fabricates coverage -- it returns a status
that excludes the affected coverage from irreversible retirement.

``strict_put_if_absent`` contract
--------------------------------
``strict_put_if_absent=True`` is ONLY a new-session no-overwrite guard: it
verifies before any write that none of the target ids exist and issues
``put_if_absent`` calls sequentially (``transcript_session`` ->
``conversation_chunk`` -> ``coverage_manifest``).  CouchDB has no cross-document
transaction, so ``strict_put_if_absent`` does NOT provide batch atomicity and
MUST NOT be used as a crash/partial-batch resume mechanism.  If a failure or
conflict happens after writes begin, ``import_historical_source`` returns
``ImportStatus.PARTIAL_WRITE_ABORTED`` along with ``written_revisions`` so the
caller can record created revisions and use target pre-classification or
conditional CAS rollback instead of blindly re-running strict mode.

Provider lanes
--------------
Lanes that route to ``parse_transcript_source``: codex, claude, antigravity,
gemini, hermes, grok. ``gemini`` is historical-import-only (no live lane). There
is no separate ``agy`` lane: ``agy`` is Antigravity's headless CLI, and dendrite
captures it as provider ``antigravity`` (``agy_headless_capture`` ->
``normalize_provider_capture_request("antigravity", ...)``), so agy sessions are
imported under the ``antigravity`` lane. A lane registered with ``parser=None``
would be marked ``parser_unavailable`` (and excluded from retirement) rather than
guessing a format.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Callable, Mapping

from .document_model import (
    PiSourceStreamRejected,
    SourceRedactionLeak,
    active_source_revision_pointer_doc_id,
    build_conversation_chunk_document,
    build_coverage_manifest_document,
    build_pi_source_stream_documents,
    build_pi_source_stream_session_document,
    build_source_revision_token,
    build_source_locator_hash,
    build_transcript_session_document,
    coverage_manifest_doc_id,
    SourceDocType,
    validate_pi_source_stream,
)
from .project_authority import ProjectAuthorityInput, resolve_project
from .session_memory_materializer import (
    mark_projection_pending_if_source_changed,
    update_coverage_with_tool_evidence,
)
from .source_revision import (
    ResolvedSourceRevision,
    SourceRevisionResolutionError,
    active_source_origin_document_ids,
    activate_source_revision,
    resolve_active_source_revision,
)
from .source_store import CouchDBSourceStore, SourceStoreConflict, payload_hash
from ..session_memory.transcript_chunking import build_transcript_chunks
from ..session_memory.transcript_model import canonicalize_provider
from ..session_memory.transcript_parsers import ParsedTranscript, parse_transcript_source
from ..session_memory.transcript_parsers.providers.fixture import _parse_provider_fixture


@dataclass(frozen=True)
class ProviderLane:
    provider: str
    live_allowed: bool
    parser: Callable[..., ParsedTranscript] | None


# Single source of truth for which providers are in scope and how they parse.
# Reused by the M4 shadow cutover for the live-allowed flag.
PROVIDER_LANES: dict[str, ProviderLane] = {
    "codex": ProviderLane("codex", live_allowed=True, parser=parse_transcript_source),
    "claude": ProviderLane("claude", live_allowed=True, parser=parse_transcript_source),
    # antigravity covers its headless CLI (agy), which dendrite captures as antigravity.
    "antigravity": ProviderLane("antigravity", live_allowed=True, parser=parse_transcript_source),
    "gemini": ProviderLane("gemini", live_allowed=False, parser=parse_transcript_source),
    # hermes attaches as a first-class provider; it ingests via the generic
    # provider_transcript_fixture.v1 path (no native parser yet).
    "hermes": ProviderLane("hermes", live_allowed=True, parser=parse_transcript_source),
    "grok": ProviderLane("grok", live_allowed=True, parser=parse_transcript_source),
}


class ImportStatus:
    IMPORTED = "imported"
    SOURCE_UNAVAILABLE = "source_unavailable"
    PARSER_UNAVAILABLE = "parser_unavailable"
    LEAK_BLOCKED = "leak_blocked"
    UNKNOWN_PROVIDER = "unknown_provider"
    SCOPE_VIOLATION = "scope_violation"
    ACTIVE_SOURCE_REVISION_BLOCKED = "active_source_revision_blocked"
    ACTIVE_SOURCE_REVISION_UNCERTAIN = "active_source_revision_uncertain"
    SOURCE_STORE_CONFLICT = "source_store_conflict"
    PARTIAL_WRITE_ABORTED = "partial_write_aborted"
    WRITE_OUTCOME_UNCERTAIN = "write_outcome_uncertain"
    PI_SOURCE_REJECTED = "pi_source_rejected"


@dataclass(frozen=True)
class SourceLocator:
    provider: str
    source_path: str
    capture_metadata_project: str = ""
    cwd: str = ""
    workspace_marker: str = ""
    index_project_hint: str = ""
    scope: str = "historical"  # historical | live
    canonical_source_path: str = ""
    source_locator_hash: str = ""
    in_memory_fixture: Mapping[str, object] | None = field(
        default=None, hash=False, compare=False
    )


@dataclass(frozen=True)
class ImportResult:
    provider: str
    status: str
    session_id_hash: str = ""
    project: str = ""
    project_source: str = ""
    project_ambiguous: bool = False
    index_project_mismatch: bool = False
    eligible_for_retirement: bool = False
    conversation_chunk_count: int = 0
    notes: tuple[str, ...] = field(default_factory=tuple)
    write_started: bool = False
    failed_stage: str = ""
    written_revisions: tuple[tuple[str, str, str], ...] = ()
    written_records: tuple[tuple[str, str, str, str], ...] = ()
    attempted_doc_ids: tuple[str, ...] = ()
    source_hash: str = ""
    source_locator_hash: str = ""
    expected_chunk_doc_ids: tuple[str, ...] = ()


@dataclass(frozen=True)
class PlannedHistoricalSource:
    """Pure, write-free historical import plan for one source locator."""

    provider: str
    session_id_hash: str
    resolution: object
    source_locator_hash: str
    parsed: ParsedTranscript
    session_doc: dict
    chunk_docs: tuple[dict, ...]
    coverage_doc: dict
    source_documents: tuple[dict, ...]
    expected_chunk_doc_ids: tuple[str, ...]
    source_hash: str


def plan_historical_source(
    *,
    locator: SourceLocator,
    server_inference: Callable[[], str] | None = None,
    ledger_comparison: Mapping[str, object] | None = None,
) -> PlannedHistoricalSource | ImportResult:
    """Parse, chunk, redact, and assemble CouchDB source docs without writing."""

    provider = canonicalize_provider(locator.provider)
    lane = PROVIDER_LANES.get(provider)
    if lane is None:
        return ImportResult(
            provider=provider,
            status=ImportStatus.UNKNOWN_PROVIDER,
            notes=("provider_not_in_migration_scope",),
        )
    if locator.scope == "live" and not lane.live_allowed:
        # Gemini CLI is historical-only; a live event is a scope violation.
        return ImportResult(
            provider=provider,
            status=ImportStatus.SCOPE_VIOLATION,
            notes=("live_scope_not_allowed_for_provider",),
        )
    if lane.parser is None:
        return ImportResult(
            provider=provider,
            status=ImportStatus.PARSER_UNAVAILABLE,
            notes=("parser_not_vendored", "excluded_from_retirement"),
        )

    locator_path = locator.canonical_source_path or locator.source_path
    # Grok ACP SoT files are always named updates.jsonl under ~/.grok/sessions/.
    # Feeding that path into project authority would canonicalize to the basename
    # "updates.jsonl" and falsely mark sessions eligible_for_retirement. Project
    # must come from capture metadata / cwd / workspace marker (or stay unresolved).
    provider_path_for_authority = "" if provider == "grok" else locator_path
    resolution = resolve_project(
        ProjectAuthorityInput(
            capture_metadata_project=locator.capture_metadata_project,
            provider_source_path=provider_path_for_authority,
            cwd=locator.cwd,
            workspace_marker=locator.workspace_marker,
            index_project_hint=locator.index_project_hint,
        ),
        server_inference=server_inference,
    )

    source_locator_hash = locator.source_locator_hash or build_source_locator_hash(locator_path)
    try:
        if locator.in_memory_fixture is not None:
            fixture_payload = dict(locator.in_memory_fixture)
            if canonicalize_provider(str(fixture_payload.get("provider") or "")) != provider:
                raise ValueError("source_parse_failed: provider mismatch")
            if fixture_payload.get("schema_version") != "provider_transcript_fixture.v1":
                raise ValueError("source_parse_failed: unsupported fixture schema")
            parsed = _parse_provider_fixture(
                provider,
                fixture_payload,
                project=resolution.project,
                source_locator_hash=source_locator_hash,
            )
        else:
            parsed = lane.parser(
                provider,
                locator.source_path,
                project=resolution.project,
                source_locator_hash=source_locator_hash,
            )
    except ValueError as exc:
        return ImportResult(
            provider=provider,
            status=ImportStatus.SOURCE_UNAVAILABLE,
            project=resolution.project,
            project_source=resolution.source,
            project_ambiguous=resolution.ambiguous,
            index_project_mismatch=resolution.index_mismatch,
            source_locator_hash=source_locator_hash,
            notes=(_error_class(exc), "excluded_from_retirement"),
        )

    try:
        chunks = build_transcript_chunks(parsed)
        chunk_docs = tuple(
            build_conversation_chunk_document(
                chunk=chunk, source_locator_hash=source_locator_hash
            )
            for chunk in chunks
        )
    except SourceRedactionLeak as exc:
        # Fail closed: a still-leaking chunk blocks the whole session write.
        return ImportResult(
            provider=provider,
            status=ImportStatus.LEAK_BLOCKED,
            session_id_hash=parsed.session.session_id_hash,
            project=resolution.project,
            project_source=resolution.source,
            project_ambiguous=resolution.ambiguous,
            index_project_mismatch=resolution.index_mismatch,
            source_locator_hash=source_locator_hash,
            notes=(str(exc), "no_projection"),
        )

    session_doc = build_transcript_session_document(session=parsed.session)
    source_documents = (session_doc, *chunk_docs)
    session_id_hash = parsed.session.session_id_hash
    # Coverage is over the *stored* bodies (post public-ingress redaction), so
    # take the recomputed hash from each built document, not the v2 chunk hash.
    conversation_content_hashes = [doc["content_hash"] for doc in chunk_docs]
    coverage_doc = build_coverage_manifest_document(
        session_id_hash=session_id_hash,
        provider=parsed.session.provider,
        project=resolution.project,
        conversation_chunk_count=len(chunk_docs),
        tool_evidence_bundle_count=0,  # M3 fills tool evidence coverage
        conversation_content_hashes=conversation_content_hashes,
        tool_evidence_coverage_hashes=[],
        conversation_revision_tokens=[
            build_source_revision_token(doc, material_hash_field="content_hash")
            for doc in chunk_docs
        ],
        source_locator_hash=source_locator_hash,
        ledger_comparison=ledger_comparison,
        project_authority=resolution.to_authority_block(),
    )
    return PlannedHistoricalSource(
        provider=provider,
        session_id_hash=session_id_hash,
        resolution=resolution,
        source_locator_hash=source_locator_hash,
        parsed=parsed,
        session_doc=session_doc,
        chunk_docs=chunk_docs,
        coverage_doc=coverage_doc,
        source_documents=source_documents,
        expected_chunk_doc_ids=tuple(str(doc["_id"]) for doc in chunk_docs),
        source_hash=str(coverage_doc.get("source_hash") or ""),
    )


def _mutation_kind_for(write_op: str, stored_outcome: str) -> str:
    if write_op in {"put_if_absent", "put"} and stored_outcome == "accepted":
        return "created"
    return "updated"


class _DuplicateSourceConflict(SourceStoreConflict):
    """Raised in strict new-only mode when ``put_if_absent`` observes an existing duplicate."""


class _WriteTrackingStoreProxy:
    """Wrap ``store`` to track pre-PUT attempts, confirmed revs, and callbacks."""

    def __init__(
        self,
        base: CouchDBSourceStore,
        *,
        before_write: Callable[[str, str, str], None] | None = None,
        on_write_confirmed: Callable[[str, str, str, str], None] | None = None,
    ) -> None:
        self._base = base
        self._before_write = before_write
        self._on_write_confirmed = on_write_confirmed
        self.write_attempted = False
        self.write_confirmed = False
        self.attempted_doc_ids: list[str] = []
        self.written_revisions: list[tuple[str, str, str]] = []
        self.written_records: list[tuple[str, str, str, str]] = []
        self.duplicate_records: list[tuple[str, str, str]] = []

    def __getattr__(self, name: str):
        return getattr(self._base, name)

    def _run_write(
        self,
        write_op: str,
        doc_id: str,
        doc_type: str,
        fn: Callable[[], object],
    ):
        if self._before_write is not None:
            self._before_write(doc_id, doc_type, write_op)
        self.write_attempted = True
        if doc_id:
            self.attempted_doc_ids.append(doc_id)
        stored = fn()
        outcome = str(getattr(stored, "outcome", "") or "")
        rev = str(getattr(stored, "rev", "") or "")
        if outcome == "duplicate":
            self.duplicate_records.append((doc_id, doc_type, rev))
            if self._on_write_confirmed is not None:
                self._on_write_confirmed(doc_id, doc_type, rev, "duplicate")
        else:
            mutation_kind = _mutation_kind_for(write_op, outcome)
            self.write_confirmed = True
            self.written_revisions.append((doc_id, doc_type, rev))
            self.written_records.append((doc_id, doc_type, rev, mutation_kind))
            if self._on_write_confirmed is not None:
                self._on_write_confirmed(doc_id, doc_type, rev, mutation_kind)
        return stored

    def put(self, document: dict):
        doc_id = str(document.get("_id") or "")
        doc_type = str(document.get("doc_type") or "")
        return self._run_write("put", doc_id, doc_type, lambda: self._base.put(document))

    def put_if_absent(self, document: dict):
        doc_id = str(document.get("_id") or "")
        doc_type = str(document.get("doc_type") or "")
        return self._run_write(
            "put_if_absent", doc_id, doc_type, lambda: self._base.put_if_absent(document)
        )

    def put_if_revision(self, document: dict, *, expected_rev: str):
        doc_id = str(document.get("_id") or "")
        doc_type = str(document.get("doc_type") or "")
        return self._run_write(
            "put_if_revision",
            doc_id,
            doc_type,
            lambda: self._base.put_if_revision(document, expected_rev=expected_rev),
        )

    def merge_transcript_session_aggregate(self, *, incoming: dict, **kwargs):
        doc_id = str(incoming.get("_id") or "")
        doc_type = str(incoming.get("doc_type") or SourceDocType.TRANSCRIPT_SESSION)
        return self._run_write(
            "merge_transcript_session_aggregate",
            doc_id,
            doc_type,
            lambda: self._base.merge_transcript_session_aggregate(incoming=incoming, **kwargs),
        )

    def patch_observed_time_if_content_hash(self, *, doc_id: str, **kwargs):
        doc_type = (
            SourceDocType.CONVERSATION_CHUNK
            if str(doc_id).startswith("conversation_chunk:")
            else SourceDocType.TRANSCRIPT_SESSION
        )
        return self._run_write(
            "patch_observed_time_if_content_hash",
            str(doc_id),
            doc_type,
            lambda: self._base.patch_observed_time_if_content_hash(doc_id=doc_id, **kwargs),
        )


def import_historical_source(
    *,
    locator: SourceLocator,
    store: CouchDBSourceStore,
    server_inference: Callable[[], str] | None = None,
    ledger_comparison: Mapping[str, object] | None = None,
    strict_put_if_absent: bool = False,
    planned: PlannedHistoricalSource | None = None,
    before_write: Callable[[str, str, str], None] | None = None,
    on_write_confirmed: Callable[[str, str, str, str], None] | None = None,
    track_write_outcomes: bool = False,
) -> ImportResult:
    """Import one historical session source into CouchDB.

    ``strict_put_if_absent=True`` is a new-session-only no-overwrite guard, not
    an atomic transaction or crash-resume mechanism.  Mid-session failures after
    any document write return ``ImportStatus.PARTIAL_WRITE_ABORTED`` (or
    ``ImportStatus.WRITE_OUTCOME_UNCERTAIN`` when a write outcome is dropped)
    along with ``written_revisions`` and ``written_records``.
    """

    resolved_plan = (
        planned
        if planned is not None
        else plan_historical_source(
            locator=locator,
            server_inference=server_inference,
            ledger_comparison=ledger_comparison,
        )
    )
    if isinstance(resolved_plan, ImportResult):
        return resolved_plan

    provider = resolved_plan.provider
    resolution = resolved_plan.resolution
    source_locator_hash = resolved_plan.source_locator_hash
    parsed = resolved_plan.parsed
    source_documents = list(resolved_plan.source_documents)
    chunk_docs = list(resolved_plan.chunk_docs)
    coverage_doc = resolved_plan.coverage_doc
    session_id_hash = resolved_plan.session_id_hash

    # New-session no-overwrite precheck: fail closed before any mutation when a
    # target id exists or has a tombstone; applies to callers that opt into strict mode.
    if strict_put_if_absent:
        target_ids = [str(document["_id"]) for document in source_documents]
        target_ids.append(coverage_manifest_doc_id(session_id_hash))
        status_reader = getattr(store, "get_many_status", None)
        if callable(status_reader):
            status_map = status_reader(target_ids)
            has_tombstone = any(
                info.get("status") == "deleted" for info in status_map.values()
            )
            has_present = any(
                info.get("status") == "present" for info in status_map.values()
            )
            if has_tombstone or has_present:
                precheck_notes = (
                    ("tombstone_present", "no_source_mutation")
                    if has_tombstone
                    else ("existing_source_document_preserved", "no_source_mutation")
                )
                return ImportResult(
                    provider=provider,
                    status=ImportStatus.SOURCE_STORE_CONFLICT,
                    session_id_hash=session_id_hash,
                    project=resolution.project,
                    project_source=resolution.source,
                    project_ambiguous=resolution.ambiguous,
                    index_project_mismatch=resolution.index_mismatch,
                    notes=precheck_notes,
                    write_started=False,
                    failed_stage="precheck",
                    written_revisions=(),
                    written_records=(),
                    attempted_doc_ids=(),
                    source_hash=resolved_plan.source_hash,
                    source_locator_hash=source_locator_hash,
                    expected_chunk_doc_ids=resolved_plan.expected_chunk_doc_ids,
                )
        elif any(store.get(document_id) is not None for document_id in target_ids):
            return ImportResult(
                provider=provider,
                status=ImportStatus.SOURCE_STORE_CONFLICT,
                session_id_hash=session_id_hash,
                project=resolution.project,
                project_source=resolution.source,
                project_ambiguous=resolution.ambiguous,
                index_project_mismatch=resolution.index_mismatch,
                notes=("existing_source_document_preserved", "no_source_mutation"),
                write_started=False,
                failed_stage="precheck",
                written_revisions=(),
                written_records=(),
                attempted_doc_ids=(),
                source_hash=resolved_plan.source_hash,
                source_locator_hash=source_locator_hash,
                expected_chunk_doc_ids=resolved_plan.expected_chunk_doc_ids,
            )

    # An existing pointer means this compatibility writer lacks a predecessor
    # it may safely replace.  Do this check before any mutable origin or
    # coverage write.  A pointer may still be published in the separate HTTP
    # request gap below; that path is reconciled with an expected-predecessor
    # successor before the import is acknowledged.
    try:
        active_revision = _active_revision_after_write(
            store=store,
            session_id_hash=session_id_hash,
        )
    except SourceRevisionResolutionError:
        # A present but incomplete control record must block the compatibility
        # writer before any mutable source or coverage write.  Do not let an
        # unresolvable pointer escape as an import exception or broaden back
        # to the legacy path.
        return _active_revision_blocked_result(
            provider=provider,
            session_id_hash=session_id_hash,
            resolution=resolution,
        )
    if active_revision is not None:
        return _active_revision_blocked_result(
            provider=provider,
            session_id_hash=session_id_hash,
            resolution=resolution,
        )

    tracked_store = _WriteTrackingStoreProxy(
        store,
        before_write=before_write,
        on_write_confirmed=on_write_confirmed,
    )
    active_predecessor: ResolvedSourceRevision | None = None
    current_stage = ""

    def _partial_aborted_result(notes: tuple[str, ...]) -> ImportResult:
        return ImportResult(
            provider=provider,
            status=ImportStatus.PARTIAL_WRITE_ABORTED,
            session_id_hash=session_id_hash,
            project=resolution.project,
            project_source=resolution.source,
            project_ambiguous=resolution.ambiguous,
            index_project_mismatch=resolution.index_mismatch,
            notes=notes,
            write_started=True,
            failed_stage=current_stage,
            written_revisions=tuple(tracked_store.written_revisions),
            written_records=tuple(tracked_store.written_records),
            attempted_doc_ids=tuple(tracked_store.attempted_doc_ids),
            source_hash=resolved_plan.source_hash,
            source_locator_hash=source_locator_hash,
            expected_chunk_doc_ids=resolved_plan.expected_chunk_doc_ids,
        )
    try:
        for document in source_documents:
            doc_type = str(document.get("doc_type") or "")
            current_stage = (
                "session" if doc_type == SourceDocType.TRANSCRIPT_SESSION else "chunk"
            )
            # Once the post-write recheck observes a pointer, do not overwrite
            # any additional origins.  Additive writes keep the live-ingress
            # recovery contract: the explicit successor below is mandatory
            # before success is reported.
            if strict_put_if_absent or active_predecessor is not None:
                stored_doc = tracked_store.put_if_absent(document)
                if strict_put_if_absent and getattr(stored_doc, "outcome", "") == "duplicate":
                    raise _DuplicateSourceConflict("existing_identical_source_document_duplicate")
            else:
                tracked_store.put(document)
            active_predecessor = active_predecessor or _active_revision_after_write(
                store=tracked_store,
                session_id_hash=session_id_hash,
            )

        if active_predecessor is not None:
            current_stage = "successor_reconcile"
            _reconcile_successor_after_source_write(
                store=tracked_store,
                session_id_hash=session_id_hash,
                predecessor=active_predecessor,
                source_documents=source_documents,
                provider=parsed.session.provider,
                project=resolution.project,
            )
            return _imported_result(
                provider=provider,
                session_id_hash=session_id_hash,
                resolution=resolution,
                conversation_chunk_count=len(chunk_docs),
                successor_activated=True,
                write_started=tracked_store.write_confirmed,
                written_revisions=tuple(tracked_store.written_revisions),
                written_records=tuple(tracked_store.written_records),
                attempted_doc_ids=tuple(tracked_store.attempted_doc_ids),
                source_hash=resolved_plan.source_hash,
                source_locator_hash=source_locator_hash,
                expected_chunk_doc_ids=resolved_plan.expected_chunk_doc_ids,
            )

        current_stage = "coverage"
        if strict_put_if_absent:
            stored_cov = tracked_store.put_if_absent(coverage_doc)
            if getattr(stored_cov, "outcome", "") == "duplicate":
                raise _DuplicateSourceConflict("existing_identical_source_document_duplicate")
        else:
            tracked_store.put(coverage_doc)

        # A pointer can be published after the last origin recheck and before
        # this coverage PUT.  Rebuild coverage from the active successor, not
        # from the now-stale raw origin set, before acknowledging the import.
        active_predecessor = _active_revision_after_write(
            store=tracked_store,
            session_id_hash=session_id_hash,
        )
        if active_predecessor is not None:
            current_stage = "successor_reconcile"
            _reconcile_successor_after_source_write(
                store=tracked_store,
                session_id_hash=session_id_hash,
                predecessor=active_predecessor,
                source_documents=source_documents,
                provider=parsed.session.provider,
                project=resolution.project,
            )
            return _imported_result(
                provider=provider,
                session_id_hash=session_id_hash,
                resolution=resolution,
                conversation_chunk_count=len(chunk_docs),
                successor_activated=True,
                write_started=tracked_store.write_confirmed,
                written_revisions=tuple(tracked_store.written_revisions),
                written_records=tuple(tracked_store.written_records),
                attempted_doc_ids=tuple(tracked_store.attempted_doc_ids),
                source_hash=resolved_plan.source_hash,
                source_locator_hash=source_locator_hash,
                expected_chunk_doc_ids=resolved_plan.expected_chunk_doc_ids,
            )
    except (SourceStoreConflict, SourceRevisionResolutionError) as exc:
        if strict_put_if_absent and isinstance(exc, SourceStoreConflict):
            if tracked_store.write_confirmed:
                return _partial_aborted_result(
                    (
                        "source_write_started_before_conflict",
                        "existing_source_document_preserved",
                        "partial_state_requires_classification_or_rollback",
                    )
                )
            conflict_notes = (
                ("existing_source_document_preserved", "duplicate_race_detected")
                if isinstance(exc, _DuplicateSourceConflict)
                else ("existing_source_document_preserved",)
            )
            return ImportResult(
                provider=provider,
                status=ImportStatus.SOURCE_STORE_CONFLICT,
                session_id_hash=session_id_hash,
                project=resolution.project,
                project_source=resolution.source,
                project_ambiguous=resolution.ambiguous,
                index_project_mismatch=resolution.index_mismatch,
                notes=conflict_notes,
                write_started=False,
                failed_stage=current_stage,
                written_revisions=(),
                written_records=(),
                attempted_doc_ids=tuple(tracked_store.attempted_doc_ids),
                source_hash=resolved_plan.source_hash,
                source_locator_hash=source_locator_hash,
                expected_chunk_doc_ids=resolved_plan.expected_chunk_doc_ids,
            )
        if (strict_put_if_absent or track_write_outcomes) and isinstance(
            exc, SourceRevisionResolutionError
        ) and tracked_store.write_attempted:
            return ImportResult(
                provider=provider,
                status=ImportStatus.WRITE_OUTCOME_UNCERTAIN,
                session_id_hash=session_id_hash,
                project=resolution.project,
                project_source=resolution.source,
                project_ambiguous=resolution.ambiguous,
                index_project_mismatch=resolution.index_mismatch,
                notes=(
                    "source_revision_resolution_error_after_write_attempt",
                    "no_import_acknowledgement",
                ),
                write_started=True,
                failed_stage=current_stage,
                written_revisions=tuple(tracked_store.written_revisions),
                written_records=tuple(tracked_store.written_records),
                attempted_doc_ids=tuple(tracked_store.attempted_doc_ids),
                source_hash=resolved_plan.source_hash,
                source_locator_hash=source_locator_hash,
                expected_chunk_doc_ids=resolved_plan.expected_chunk_doc_ids,
            )
        active_predecessor = _active_revision_after_write_or_none(
            store=store,
            session_id_hash=session_id_hash,
        )
        if active_predecessor is not None and not tracked_store.write_confirmed:
            return _active_revision_blocked_result(
                provider=provider,
                session_id_hash=session_id_hash,
                resolution=resolution,
            )
        if active_predecessor is not None:
            # A raw origin may have reached CouchDB before the pointer became
            # visible.  Attempt to converge it, but never call that partial or
            # conflicted import successful even when reconciliation itself
            # happens to finish.
            try:
                _reconcile_successor_after_source_write(
                    store=tracked_store,
                    session_id_hash=session_id_hash,
                    predecessor=active_predecessor,
                    source_documents=source_documents,
                    provider=parsed.session.provider,
                    project=resolution.project,
                )
            except (SourceStoreConflict, SourceRevisionResolutionError):
                pass
        return _active_revision_uncertain_result(
            provider=provider,
            session_id_hash=session_id_hash,
            resolution=resolution,
            write_started=tracked_store.write_attempted,
            failed_stage=current_stage,
            written_revisions=tuple(tracked_store.written_revisions),
            written_records=tuple(tracked_store.written_records),
            attempted_doc_ids=tuple(tracked_store.attempted_doc_ids),
        )
    except Exception as exc:
        if getattr(exc, "_abort_propagate", False):
            raise
        if (strict_put_if_absent or track_write_outcomes):
            if getattr(exc, "_budget_exceeded", False):
                if not tracked_store.write_confirmed:
                    raise
                return _partial_aborted_result(
                    (
                        "max_docs_budget_exceeded_after_write",
                        "partial_state_requires_classification_or_rollback",
                    )
                )
            if getattr(exc, "_deadline_exceeded", False):
                if not tracked_store.write_attempted:
                    raise
                if tracked_store.write_confirmed:
                    return _partial_aborted_result(
                        (
                            "deadline_exceeded_after_write",
                            "partial_state_requires_classification_or_rollback",
                        )
                    )
            if tracked_store.write_attempted:
                status_code = getattr(exc, "status_code", None)
                extra_note = (
                    (f"couchdb_http_{status_code}",)
                    if isinstance(status_code, int) and not isinstance(status_code, bool)
                    else ()
                )
                return ImportResult(
                    provider=provider,
                    status=ImportStatus.WRITE_OUTCOME_UNCERTAIN,
                    session_id_hash=session_id_hash,
                    project=resolution.project,
                    project_source=resolution.source,
                    project_ambiguous=resolution.ambiguous,
                    index_project_mismatch=resolution.index_mismatch,
                    notes=(
                        f"write_outcome_uncertain:{type(exc).__name__}",
                        *extra_note,
                        "manual_classification_or_rollback_required",
                    ),
                    write_started=True,
                    failed_stage=current_stage,
                    written_revisions=tuple(tracked_store.written_revisions),
                    written_records=tuple(tracked_store.written_records),
                    attempted_doc_ids=tuple(tracked_store.attempted_doc_ids),
                    source_hash=resolved_plan.source_hash,
                    source_locator_hash=source_locator_hash,
                    expected_chunk_doc_ids=resolved_plan.expected_chunk_doc_ids,
                )
        raise

    return _imported_result(
        provider=provider,
        session_id_hash=session_id_hash,
        resolution=resolution,
        conversation_chunk_count=len(chunk_docs),
        write_started=tracked_store.write_confirmed,
        written_revisions=tuple(tracked_store.written_revisions),
        written_records=tuple(tracked_store.written_records),
        attempted_doc_ids=tuple(tracked_store.attempted_doc_ids),
        source_hash=resolved_plan.source_hash,
        source_locator_hash=source_locator_hash,
        expected_chunk_doc_ids=resolved_plan.expected_chunk_doc_ids,
    )


@dataclass(frozen=True)
class _PiResolution:
    """Minimal duck-typed resolution for the shared import-result helpers."""

    project: str
    notes: tuple[str, ...] = ()
    source: str = "pi_source_stream"
    ambiguous: bool = False
    index_mismatch: bool = False
    eligible_for_retirement: bool = False


def import_pi_source_stream(
    *,
    wire: Mapping[str, object],
    project: str,
    store: CouchDBSourceStore,
    strict_put_if_absent: bool = False,
) -> ImportResult:
    """Receive ``payload.piSourceStream`` and keep the successor CAS contract.

    Invalid wire is rejected before any store access. Reason codes are fixed;
    no wire value, attestation, or raw transcript body is echoed.
    """
    try:
        stream = validate_pi_source_stream(wire)
    except PiSourceStreamRejected as exc:
        return ImportResult(
            provider="",
            status=ImportStatus.PI_SOURCE_REJECTED,
            notes=(exc.reason, "no_source_mutation"),
        )

    resolution = _PiResolution(project=project)
    try:
        session_doc = build_pi_source_stream_session_document(stream=stream, project=project)
        chunk_docs = build_pi_source_stream_documents(stream=stream, project=project)
    except PiSourceStreamRejected as exc:
        return ImportResult(
            provider=stream.provider,
            status=ImportStatus.PI_SOURCE_REJECTED,
            notes=(exc.reason, "no_source_mutation"),
        )

    source_documents = [session_doc, *chunk_docs]
    session_id_hash = stream.session_id_hash
    source_locator_hash = stream.source_locator_hash
    try:
        active = _active_revision_after_write(store=store, session_id_hash=session_id_hash)
    except SourceRevisionResolutionError:
        return _active_revision_blocked_result(
            provider=stream.provider,
            session_id_hash=session_id_hash,
            resolution=resolution,
        )
    if active is not None:
        return _active_revision_blocked_result(
            provider=stream.provider,
            session_id_hash=session_id_hash,
            resolution=resolution,
        )

    active_predecessor: ResolvedSourceRevision | None = None
    source_write_started = False
    try:
        for document in source_documents:
            if strict_put_if_absent or active_predecessor is not None:
                stored = store.put_if_absent(document)
            else:
                stored = store.put(document)
            source_write_started = source_write_started or stored.outcome != "duplicate"
            active_predecessor = active_predecessor or _active_revision_after_write(
                store=store, session_id_hash=session_id_hash
            )
        if active_predecessor is not None:
            _reconcile_successor_after_source_write(
                store=store,
                session_id_hash=session_id_hash,
                predecessor=active_predecessor,
                source_documents=source_documents,
                provider=stream.provider,
                project=resolution.project,
            )
            return _imported_result(
                provider=stream.provider,
                session_id_hash=session_id_hash,
                resolution=resolution,
                conversation_chunk_count=len(chunk_docs),
                successor_activated=True,
            )

        # Coverage pins the stored (post-redaction) chunk bodies, not the wire.
        coverage_doc = build_coverage_manifest_document(
            session_id_hash=session_id_hash,
            provider=stream.provider,
            project=resolution.project,
            conversation_chunk_count=len(chunk_docs),
            tool_evidence_bundle_count=0,
            conversation_content_hashes=[doc["content_hash"] for doc in chunk_docs],
            tool_evidence_coverage_hashes=[],
            conversation_revision_tokens=[
                build_source_revision_token(doc, material_hash_field="content_hash")
                for doc in chunk_docs
            ],
            source_locator_hash=source_locator_hash,
        )
        if strict_put_if_absent:
            store.put_if_absent(coverage_doc)
        else:
            store.put(coverage_doc)

        active_predecessor = _active_revision_after_write(
            store=store, session_id_hash=session_id_hash
        )
        if active_predecessor is not None:
            _reconcile_successor_after_source_write(
                store=store,
                session_id_hash=session_id_hash,
                predecessor=active_predecessor,
                source_documents=source_documents,
                provider=stream.provider,
                project=resolution.project,
            )
            return _imported_result(
                provider=stream.provider,
                session_id_hash=session_id_hash,
                resolution=resolution,
                conversation_chunk_count=len(chunk_docs),
                successor_activated=True,
            )
    except (SourceStoreConflict, SourceRevisionResolutionError) as exc:
        if strict_put_if_absent and isinstance(exc, SourceStoreConflict):
            notes = ("existing_source_document_preserved",)
            if source_write_started:
                notes = ("source_write_started_before_conflict", *notes)
            return ImportResult(
                provider=stream.provider,
                status=ImportStatus.SOURCE_STORE_CONFLICT,
                session_id_hash=session_id_hash,
                project=resolution.project,
                project_source=resolution.source,
                project_ambiguous=resolution.ambiguous,
                notes=notes,
            )
        active_predecessor = _active_revision_after_write_or_none(
            store=store, session_id_hash=session_id_hash
        )
        if active_predecessor is not None and not source_write_started:
            return _active_revision_blocked_result(
                provider=stream.provider,
                session_id_hash=session_id_hash,
                resolution=resolution,
            )
        if active_predecessor is not None:
            try:
                _reconcile_successor_after_source_write(
                    store=store,
                    session_id_hash=session_id_hash,
                    predecessor=active_predecessor,
                    source_documents=source_documents,
                    provider=stream.provider,
                    project=resolution.project,
                )
            except (SourceStoreConflict, SourceRevisionResolutionError):
                pass
            else:
                return _imported_result(
                    provider=stream.provider,
                    session_id_hash=session_id_hash,
                    resolution=resolution,
                    conversation_chunk_count=len(chunk_docs),
                    successor_activated=True,
                )
        return _active_revision_uncertain_result(
            provider=stream.provider,
            session_id_hash=session_id_hash,
            resolution=resolution,
        )
    return _imported_result(
        provider=stream.provider,
        session_id_hash=session_id_hash,
        resolution=resolution,
        conversation_chunk_count=len(chunk_docs),
    )


def import_pi_source_stream_live(
    *,
    wire: Mapping[str, object],
    project: str,
    store: CouchDBSourceStore,
    strict_put_if_absent: bool = True,
) -> ImportResult:
    """Live-ingress receive: dedupe an active revision, then import with successor CAS.

    The compatibility writer in :func:`import_pi_source_stream` refuses a
    pre-existing active pointer. Live ingress instead reports an exact active
    wire as a no-mutation duplicate and publishes an explicit successor for
    genuinely new content. Reason codes stay fixed; no wire value is echoed.
    """
    try:
        stream = validate_pi_source_stream(wire)
    except PiSourceStreamRejected as exc:
        return ImportResult(
            provider="",
            status=ImportStatus.PI_SOURCE_REJECTED,
            notes=(exc.reason, "no_source_mutation"),
        )

    resolution = _PiResolution(project=project)
    session_id_hash = stream.session_id_hash
    try:
        active = _active_revision_after_write(store=store, session_id_hash=session_id_hash)
    except SourceRevisionResolutionError:
        return _active_revision_blocked_result(
            provider=stream.provider,
            session_id_hash=session_id_hash,
            resolution=resolution,
        )
    if active is None:
        return import_pi_source_stream(
            wire=wire,
            project=project,
            store=store,
            strict_put_if_absent=strict_put_if_absent,
        )

    if len(active.sessions) != 1:
        return _active_revision_blocked_result(
            provider=stream.provider,
            session_id_hash=session_id_hash,
            resolution=resolution,
        )
    try:
        predecessor_origins = frozenset(active_source_origin_document_ids(active))
    except SourceRevisionResolutionError:
        return _active_revision_blocked_result(
            provider=stream.provider,
            session_id_hash=session_id_hash,
            resolution=resolution,
        )

    # The active session pins its identity project. A later ingress envelope
    # can carry a different per-message routing tag; letting that tag into the
    # successor source set would mix projects and fail activation's
    # single-project contract before coverage/projection could converge.
    project = str(active.sessions[0].get("project") or project)
    try:
        session_doc = build_pi_source_stream_session_document(stream=stream, project=project)
        chunk_docs = build_pi_source_stream_documents(stream=stream, project=project)
    except PiSourceStreamRejected as exc:
        return ImportResult(
            provider=stream.provider,
            status=ImportStatus.PI_SOURCE_REJECTED,
            notes=(exc.reason, "no_source_mutation"),
        )
    source_documents = [session_doc, *chunk_docs]

    expected_by_id = {str(document["_id"]): document for document in chunk_docs}
    active_by_id = {str(document["_id"]): document for document in active.conversation_chunks}
    active_session = active.sessions[0]
    coverage = store.get(coverage_manifest_doc_id(session_id_hash)) or {}
    duplicate = (
        len(expected_by_id) == len(chunk_docs)
        and bool(expected_by_id)
        and expected_by_id.keys() <= active_by_id.keys()
        and str(active_session.get("_id") or "") == str(session_doc["_id"])
        and str(active_session.get("provider") or "") == stream.provider
        and str(active_session.get("project") or "") == project
        and all(
            payload_hash(active_by_id[document_id]) == payload_hash(document)
            for document_id, document in expected_by_id.items()
        )
        and str(coverage.get("source_hash") or "") == active.source_hash
        and str(coverage.get("active_source_manifest_id") or "") == str(active.manifest_id or "")
    )
    if duplicate:
        return ImportResult(
            provider=stream.provider,
            status=ImportStatus.IMPORTED,
            session_id_hash=session_id_hash,
            project=project,
            project_source=resolution.source,
            conversation_chunk_count=len(chunk_docs),
            notes=("pi_source_active_duplicate", "no_source_mutation"),
        )

    # The active session document is the session identity anchor; newer content
    # is carried by content-addressed successor chunks. A changed session body
    # at the predecessor's origin id is not a conflict, while every other
    # changed source document stays fail-closed.
    successor_documents: list[dict] = []
    for document in source_documents:
        existing = store.get(str(document["_id"]))
        if existing is not None and payload_hash(existing) != payload_hash(document):
            if (
                str(document.get("doc_type") or "") == SourceDocType.TRANSCRIPT_SESSION
                and str(existing.get("_id") or "") in predecessor_origins
                and str(existing.get("session_id_hash") or "") == session_id_hash
            ):
                continue
            return ImportResult(
                provider=stream.provider,
                status=ImportStatus.SOURCE_STORE_CONFLICT,
                session_id_hash=session_id_hash,
                project=project,
                project_source=resolution.source,
                notes=("existing_source_document_preserved", "no_source_mutation"),
            )
        successor_documents.append(document)

    try:
        for document in successor_documents:
            store.put_if_absent(document)
        _reconcile_successor_after_source_write(
            store=store,
            session_id_hash=session_id_hash,
            predecessor=active,
            source_documents=successor_documents,
            provider=stream.provider,
            project=project,
        )
    except (SourceStoreConflict, SourceRevisionResolutionError):
        return _active_revision_uncertain_result(
            provider=stream.provider,
            session_id_hash=session_id_hash,
            resolution=resolution,
        )
    return _imported_result(
        provider=stream.provider,
        session_id_hash=session_id_hash,
        resolution=resolution,
        conversation_chunk_count=len(chunk_docs),
        successor_activated=True,
    )


def _active_revision_after_write(
    *,
    store: CouchDBSourceStore,
    session_id_hash: str,
) -> ResolvedSourceRevision | None:
    """Return the active predecessor observed immediately after a writer PUT."""

    if store.get(active_source_revision_pointer_doc_id(session_id_hash)) is None:
        return None
    return resolve_active_source_revision(store=store, session_id_hash=session_id_hash)


def _active_revision_after_write_or_none(
    *,
    store: CouchDBSourceStore,
    session_id_hash: str,
) -> ResolvedSourceRevision | None:
    try:
        return _active_revision_after_write(
            store=store,
            session_id_hash=session_id_hash,
        )
    except SourceRevisionResolutionError:
        return None


def _reconcile_successor_after_source_write(
    *,
    store: CouchDBSourceStore,
    session_id_hash: str,
    predecessor: ResolvedSourceRevision,
    source_documents: list[dict],
    provider: str,
    project: str,
) -> ResolvedSourceRevision:
    """CAS a successor and converge coverage/projection before acknowledgement."""

    source_document_ids = tuple(
        sorted(
            {
                *active_source_origin_document_ids(predecessor),
                *(str(document["_id"]) for document in source_documents),
            }
        )
    )
    activated = activate_source_revision(
        store=store,
        session_id_hash=session_id_hash,
        source_document_ids=source_document_ids,
        expected_predecessor=predecessor,
    )
    coverage = update_coverage_with_tool_evidence(
        session_id_hash=session_id_hash,
        store=store,
    )
    if (
        coverage is None
        or str(coverage.get("source_hash") or "") != activated.source_hash
        or str(coverage.get("active_source_manifest_id") or "")
        != str(activated.manifest_id or "")
    ):
        raise SourceStoreConflict("successor coverage did not converge")
    mark_projection_pending_if_source_changed(
        session_id_hash=session_id_hash,
        provider=provider,
        project=project,
        source_hash=activated.source_hash,
        store=store,
        source_changed=activated.source_hash != predecessor.source_hash,
    )
    current = resolve_active_source_revision(store=store, session_id_hash=session_id_hash)
    persisted_coverage = store.get(coverage_manifest_doc_id(session_id_hash)) or {}
    if (
        current.manifest_id != activated.manifest_id
        or current.source_hash != activated.source_hash
        or str(persisted_coverage.get("source_hash") or "") != current.source_hash
        or str(persisted_coverage.get("active_source_manifest_id") or "")
        != str(current.manifest_id or "")
    ):
        raise SourceStoreConflict("successor currentness changed during reconciliation")
    return activated


def _imported_result(
    *,
    provider: str,
    session_id_hash: str,
    resolution,
    conversation_chunk_count: int,
    successor_activated: bool = False,
    write_started: bool = False,
    written_revisions: tuple[tuple[str, str, str], ...] = (),
    written_records: tuple[tuple[str, str, str, str], ...] = (),
    attempted_doc_ids: tuple[str, ...] = (),
    source_hash: str = "",
    source_locator_hash: str = "",
    expected_chunk_doc_ids: tuple[str, ...] = (),
) -> ImportResult:
    notes = tuple(resolution.notes)
    if successor_activated:
        notes = (*notes, "successor_activated")
    return ImportResult(
        provider=provider,
        status=ImportStatus.IMPORTED,
        session_id_hash=session_id_hash,
        project=resolution.project,
        project_source=resolution.source,
        project_ambiguous=resolution.ambiguous,
        index_project_mismatch=resolution.index_mismatch,
        eligible_for_retirement=resolution.eligible_for_retirement,
        conversation_chunk_count=conversation_chunk_count,
        notes=notes,
        write_started=write_started,
        written_revisions=written_revisions,
        written_records=written_records,
        attempted_doc_ids=attempted_doc_ids,
        source_hash=source_hash,
        source_locator_hash=source_locator_hash,
        expected_chunk_doc_ids=expected_chunk_doc_ids,
    )


def _active_revision_blocked_result(*, provider: str, session_id_hash: str, resolution) -> ImportResult:
    return ImportResult(
        provider=provider,
        status=ImportStatus.ACTIVE_SOURCE_REVISION_BLOCKED,
        session_id_hash=session_id_hash,
        project=resolution.project,
        project_source=resolution.source,
        project_ambiguous=resolution.ambiguous,
        index_project_mismatch=resolution.index_mismatch,
        notes=("active_source_revision_requires_successor", "no_source_mutation"),
    )


def _active_revision_uncertain_result(
    *,
    provider: str,
    session_id_hash: str,
    resolution,
    write_started: bool = False,
    failed_stage: str = "",
    written_revisions: tuple[tuple[str, str, str], ...] = (),
    written_records: tuple[tuple[str, str, str, str], ...] = (),
    attempted_doc_ids: tuple[str, ...] = (),
) -> ImportResult:
    return ImportResult(
        provider=provider,
        status=ImportStatus.ACTIVE_SOURCE_REVISION_UNCERTAIN,
        session_id_hash=session_id_hash,
        project=resolution.project,
        project_source=resolution.source,
        project_ambiguous=resolution.ambiguous,
        index_project_mismatch=resolution.index_mismatch,
        notes=(
            "active_source_revision_transition_uncertain",
            "no_import_acknowledgement",
        ),
        write_started=write_started,
        failed_stage=failed_stage,
        written_revisions=written_revisions,
        written_records=written_records,
        attempted_doc_ids=attempted_doc_ids,
    )


def import_historical_sources(
    locators,
    *,
    store: CouchDBSourceStore,
    server_inference: Callable[[], str] | None = None,
) -> dict:
    """Import a batch of locators and return an aggregate report.

    The report includes a project-mismatch list (resolved project vs the polluted
    RetiredIndexBridge project hint) -- the M2 "project mismatch reporting" deliverable.
    """

    results = [
        import_historical_source(locator=loc, store=store, server_inference=server_inference)
        for loc in locators
    ]
    imported = [r for r in results if r.status == ImportStatus.IMPORTED]
    return {
        "total": len(results),
        "imported": len(imported),
        "by_status": _count_by_status(results),
        "project_mismatches": [
            {
                "provider": r.provider,
                "session_id_hash": r.session_id_hash,
                "resolved_project": r.project,
                "project_source": r.project_source,
            }
            for r in results
            if r.index_project_mismatch
        ],
        "ambiguous_sessions": [
            {"provider": r.provider, "session_id_hash": r.session_id_hash}
            for r in results
            if r.project_ambiguous
        ],
        "retirement_eligible": [r.session_id_hash for r in imported if r.eligible_for_retirement],
        "results": results,
    }


def _count_by_status(results) -> dict:
    counts: dict[str, int] = {}
    for r in results:
        counts[r.status] = counts.get(r.status, 0) + 1
    return counts


def _error_class(exc: ValueError) -> str:
    # Parser errors are class-like strings ("source_unreadable",
    # "source_parse_failed: ..."); keep only the leading class token, public-safe.
    return str(exc).split(":", 1)[0].strip() or "source_error"


__all__ = [
    "PROVIDER_LANES",
    "ProviderLane",
    "ImportStatus",
    "SourceLocator",
    "ImportResult",
    "PlannedHistoricalSource",
    "plan_historical_source",
    "import_historical_source",
    "import_historical_sources",
    "import_pi_source_stream",
    "import_pi_source_stream_live",
]
