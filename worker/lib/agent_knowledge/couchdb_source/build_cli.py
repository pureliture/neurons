"""CLI entry point: couchdb-session-memory-build.

Selects CouchDB transcript_session sessions whose projection_state is missing or
not PROJECTED, materializes each one and projects it to the RetiredIndexBridge session-memory
dataset.

Approval gate (fail-closed):
  Live (non-dry-run) runs require --approval <path> pointing to a JSON file with
  schema_version "agent_knowledge_live_approval.v1",
  operation "couchdb_session_memory_build", operator_approval.approved true,
  redaction_required true, timeout_seconds > 0, rollback_or_abort_criteria, and
  command.argv matching the actual argv passed to main().

Output: one JSON line (sorted keys) with keys: dry_run, failed,
identity_conflicts_auto_resolved, projected, schema_version, selected, skipped.
"""

from __future__ import annotations

import hashlib
import itertools
import argparse
import copy
import base64
import json
import os
import sys
import re
import math
import time
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from ..ledger import Ledger
from ..session_memory.terminal_skipped_quarantine import record_terminal_skipped_audit
from agent_knowledge.pipeline_progress import emit_progress
from agent_knowledge.session_chunk_storage import derived_chunk_id
from agent_knowledge.rag_ingress.pg_embedding_chunks import (
    INCONSISTENT_HERMES_PROJECT_SCOPE,
    LOCAL_EMBEDDING_DEAD_LETTER,
    PG_INPUT_POLICY_VERSION,
    TERMINAL_INPUT_REASONS,
)

BUILD_CLI_SCHEMA_VERSION = "couchdb_session_memory_build.v1"


def _safe_reason_code(value: object) -> str:
    """Closed identifier for log evidence; never carries text or session ids."""
    code = re.sub(r"[^a-z0-9_]+", "_", str(value or "").lower()).strip("_")[:48]
    return code or "unspecified"


def _record_terminal_input_skip(
    *,
    session_id_hash: str,
    provider: str,
    project: str,
    reason: str,
    source_hash_present: bool = False,
) -> bool:
    """Best-effort audit write; a configured ledger is required."""
    ledger_path = str(os.environ.get("LLM_BRAIN_LEDGER_PATH", "") or "")
    if not ledger_path:
        return False
    try:
        return record_terminal_skipped_audit(
            Ledger(Path(ledger_path)),
            session_id_hash=session_id_hash,
            provider=provider,
            project=project,
            reason=reason,
            source_hash_present=source_hash_present,
        )
    except Exception:  # noqa: BLE001 - audit is best effort and must not fail the build
        return False

class ProjectionDeadLetterLookupError(RuntimeError):
    """The local dead-letter state needed for terminal suppression is unavailable."""


BUILD_CLI_OPERATION = "couchdb_session_memory_build"
# Pending debt must not monopolise every cycle: a session that stays pending
# across this many selections is dropped from the pending set so fresh work can
# proceed (no-progress guard). Its change-feed entry re-enters if the source
# still differs from the projected revision.
MAX_PENDING_ATTEMPTS = 6

# The full walk reads every source session; paging must not shrink to the
# selection cap, or a capped cycle degenerates into one HTTP round trip per
# handful of documents. The walk loop still stops at ``limit`` selections.
_SELECTION_SCAN_PAGE_SIZE = 1000
# Selection is the longest silent phase of a build cycle. Emit at most one
# counter event per minute so the freshness checker observes real scan progress
# rather than process liveness, without unbounded log growth.
_SELECTION_PROGRESS_INTERVAL_SECONDS = 60.0
_selection_progress_last_emit = 0.0

# Selection can outrun the container's active deadline on a large corpus. The
# budget makes the CLI stop itself with a reason code instead of being killed
# mid-scan, and an interrupted cycle never advances the change-feed watermark
# or drops pending ids (the checkpoint write happens after selection).
SELECTION_BUDGET_ENV = "SESSION_MEMORY_SELECTION_BUDGET_SECONDS"
DEFAULT_SELECTION_BUDGET_SECONDS = 1200.0

# A full walk rescans the whole corpus. On a large remote corpus one pass can
# outrun the selection budget, and a capped walk that never reaches its tail
# repeats the same scan forever. The walk is therefore processed in id-prefix
# slices (one hex byte of the session id) whose cursor is checkpointed: a budget
# stop becomes a resume point instead of a failed cycle.
_FULL_WALK_SLICE_START = "00"
# A slice that cannot finish within one budget is split instead of rescanned
# from its head forever: after this many consecutive no-progress pauses the
# cursor descends one more hex byte (up to _FULL_WALK_MAX_SLICE_DEPTH).
_FULL_WALK_STALL_DESCEND_AFTER = 2
_FULL_WALK_MAX_SLICE_DEPTH = 8
_ID_SORT = [{"_id": "asc"}]

# Releasing an exhausted identity resolves its current source hash. For a
# legacy session without an active pointer that is a full per-session scan,
# which can take minutes on a pathological session and starve selection. The
# probe is best effort: on a limit it falls back to the recorded state hash.
_EXHAUSTED_RELEASE_BUDGET_SECONDS = 30.0
_EXHAUSTED_RELEASE_MAX_ROWS = 5000
# A legacy session larger than the release row cap keeps its suppression, but
# one such session per cycle may retry with a much larger cap when the
# selection budget can afford it, so it is eventually released rather than
# pinned forever on the state fallback.
_CAPPED_RELEASE_RETRY_MAX_ROWS = 100_000
_CAPPED_RELEASE_MIN_REMAINING_SECONDS = 120.0
_CAPPED_RELEASE_RESERVE_SECONDS = 5.0
# Re-verifying a postponed exhausted session can itself be a legacy hash walk.
# Bound it per cycle and carry the rest over instead of spending the whole
# selection budget before the checkpoint is written.
_DEFERRED_RELEASE_BUDGET_SECONDS = 10.0
_DEFERRED_RELEASE_MAX_ROWS = 1000


class SelectionBudgetExceeded(RuntimeError):
    """Selection ran past its internal time budget."""

    reason_code = "selection_budget_exhausted"


class _SelectionBudget:
    def __init__(self, seconds: float | None, *, monotonic=time.monotonic) -> None:
        self.seconds = seconds
        self._deadline = None if seconds is None else monotonic() + float(seconds)
        self._monotonic = monotonic
        self.exhausted = False
        self.done = 0
        self.total = 0

    def check(self) -> None:
        if self._deadline is not None and self._monotonic() >= self._deadline:
            self.exhausted = True
            raise SelectionBudgetExceeded(
                f"selection budget of {self.seconds:g}s exhausted"
            )

    def remaining(self) -> float:
        if self._deadline is None:
            return math.inf
        return max(0.0, self._deadline - self._monotonic())


_selection_budget: _SelectionBudget | None = None


def _selection_budget_seconds(environ=None) -> float | None:
    env = os.environ if environ is None else environ
    raw = str(env.get(SELECTION_BUDGET_ENV, "") or "").strip()
    if not raw:
        return DEFAULT_SELECTION_BUDGET_SECONDS
    try:
        seconds = float(raw)
    except ValueError:
        return DEFAULT_SELECTION_BUDGET_SECONDS
    if not math.isfinite(seconds):
        return DEFAULT_SELECTION_BUDGET_SECONDS
    return seconds if seconds > 0 else None


def _begin_selection_budget() -> _SelectionBudget:
    return _SelectionBudget(_selection_budget_seconds())


def _check_selection_budget() -> None:
    budget = _selection_budget
    if budget is not None:
        budget.check()


def _emit_selection_budget_pause() -> None:
    """Report the last real work counters when a budget stop pauses a walk."""
    budget = _selection_budget
    emit_progress(
        "selection",
        budget.done if budget else 0,
        budget.total if budget else 0,
        reason_code=SelectionBudgetExceeded.reason_code,
    )


def _emit_selection_progress(done: int, total: int = 0) -> None:
    """Throttled ``selection`` progress event carrying real work counters."""

    global _selection_progress_last_emit
    done = int(done)
    if done <= 0:
        return
    budget = _selection_budget
    if budget is not None:
        budget.done = done
        budget.total = int(total) if int(total) >= done else 0
        budget.check()
    now = time.monotonic()
    if (
        _selection_progress_last_emit
        and now - _selection_progress_last_emit < _SELECTION_PROGRESS_INTERVAL_SECONDS
    ):
        return
    _selection_progress_last_emit = now
    total = int(total)
    emit_progress("selection", done, total if total >= done else 0)


def _with_selection_progress(items, *, total: int = 0):
    for index, item in enumerate(items, 1):
        _emit_selection_progress(index, total)
        yield item

EXPLICIT_TARGET_DIGEST_SCHEMA = "agent_knowledge_explicit_session_targets.v1"
EXPLICIT_TARGET_ATOMICITY = "per_session_non_atomic"


def _shard_config(
    shard_index: int | str | None = None,
    shard_count: int | str | None = None,
    environ=None,
) -> tuple[int, int]:
    """Resolve shard options; default (0, 1) preserves the legacy single lane."""
    env = os.environ if environ is None else environ
    try:
        index = int(shard_index if shard_index is not None else env.get("SESSION_MEMORY_BUILD_SHARD_INDEX", "0"))
        count = int(shard_count if shard_count is not None else env.get("SESSION_MEMORY_BUILD_SHARD_COUNT", "1"))
    except (TypeError, ValueError):
        raise ValueError("invalid_session_memory_build_shard") from None
    if count < 1 or index < 0 or index >= count:
        raise ValueError("invalid_session_memory_build_shard")
    return index, count


def _session_in_shard(session_id_hash: str, shard_index: int, shard_count: int) -> bool:
    """Stable deterministic shard membership from the canonical session id."""
    if shard_count <= 1:
        return True
    digest = hashlib.sha256(str(session_id_hash).encode("utf-8")).digest()
    return int.from_bytes(digest, "big") % shard_count == shard_index


def _build_auth_header(user: str, password: str) -> str:
    if not user:
        return ""
    from .couchdb_http_store import basic_auth_header

    return basic_auth_header(user=user, password=password)


def _pg_receipt_lane(embedding_profile: str) -> str:
    from ..model_connectors import LOCAL_EMBEDDING_PROFILE_ID

    return (
        "postgres_pgvector_local"
        if embedding_profile == LOCAL_EMBEDDING_PROFILE_ID
        else "postgres_pgvector"
    )


def _pg_receipt(state: dict, *, embedding_profile: str) -> dict:
    receipts = state.get("backend_receipts") or {}
    if not isinstance(receipts, dict):
        return {}
    lane = _pg_receipt_lane(embedding_profile)
    lane_receipts = receipts.get(lane) or {}
    if lane == "postgres_pgvector_local":
        receipt = lane_receipts.get(embedding_profile) if isinstance(lane_receipts, dict) else None
    else:
        receipt = lane_receipts
    return receipt if isinstance(receipt, dict) else {}


def _pg_receipt_representation(state: dict, *, embedding_profile: str) -> str:
    receipt = _pg_receipt(state, embedding_profile=embedding_profile)
    return "segment_v1" if receipt.get("receipt_version") == 4 else "session_v1"


def _pg_receipt_representation_matches(
    state: dict,
    *,
    embedding_profile: str,
    representation: str,
) -> bool:
    actual = _pg_receipt_representation(state, embedding_profile=embedding_profile)
    if actual == representation:
        return True
    receipt = _pg_receipt(state, embedding_profile=embedding_profile)
    return bool(
        representation == "session_v1"
        and actual == "segment_v1"
        and receipt.get("requested_representation") == "session_v1"
    )


def _blocked_source_hash_from_state(
    state: dict,
    backend: str,
    *,
    embedding_profile: str = "",
    representation: str = "session_v1",
    dead_letter_lookup=None,
) -> str:
    """Return the terminal-failure source hash for a top-level state document.

    This must be called on the raw projection_state, before ``backend_receipts``
    is merged over it. For an already-projected session the receipt's
    ``projection_status`` is ``projected`` and would otherwise hide the
    top-level failed attempt.
    """
    if backend != "postgres_pgvector":
        return ""
    from .document_model import ProjectionStatus

    lane = _pg_receipt_lane(embedding_profile)
    attempt = (state.get("projection_attempt") or {}).get(lane) or {}
    if (
        lane == "postgres_pgvector_local"
        and str(attempt.get("status") or "") == ProjectionStatus.FAILED
        and str(attempt.get("reason") or "") == LOCAL_EMBEDDING_DEAD_LETTER
        and str(attempt.get("source_hash") or "")
    ):
        # A dead letter is terminal only while it still exists for a current
        # chunk. Requeue/completion must release the block for the same source.
        from ..model_connectors import LOCAL_EMBEDDING_PROFILE_ID

        session_id_hash = str(state.get("session_id_hash") or "")
        if not session_id_hash:
            raise ProjectionDeadLetterLookupError(
                "local dead-letter state is missing session_id_hash"
            )
        if dead_letter_lookup is None:
            raise ProjectionDeadLetterLookupError(
                "local dead-letter lookup unavailable"
            )
        try:
            still_blocked = bool(
                dead_letter_lookup.has_dead_letter_local_outbox_for_session(
                    session_id_hash=session_id_hash,
                    profile_id=embedding_profile or LOCAL_EMBEDDING_PROFILE_ID,
                )
            )
        except ProjectionDeadLetterLookupError:
            raise
        except Exception as exc:  # noqa: BLE001 - fail closed, but surface explicitly
            raise ProjectionDeadLetterLookupError(
                "local dead-letter lookup failed"
            ) from exc
        return str(attempt["source_hash"]) if still_blocked else ""
    if not _pg_receipt_representation_matches(
        state,
        embedding_profile=embedding_profile,
        representation=representation,
    ):
        return ""
    if (
        attempt.get("policy_version") == PG_INPUT_POLICY_VERSION
        and str(attempt.get("status") or "") == ProjectionStatus.FAILED
        and str(attempt.get("reason") or "") in TERMINAL_INPUT_REASONS
        and str(attempt.get("source_hash") or "")
    ):
        return str(attempt["source_hash"])
    if lane != "postgres_pgvector_local":
        # Backward compatibility for states written before projection_attempt existed.
        if (
            str(state.get("projection_status") or "") == ProjectionStatus.FAILED
            and str(state.get("failure_reason") or "") in TERMINAL_INPUT_REASONS
            and str(state.get("failure_source_hash") or "")
        ):
            return str(state["failure_source_hash"])
    return ""


def _select_sessions_needing_projection(
    store,
    limit: int,
    *,
    project: str = "",
    provider: str = "",
    backend: str = "postgres_pgvector",
    embedding_profile: str = "",
    representation: str = "session_v1",
    dead_letter_lookup=None,
    ready_content_lookup=None,
    shard_index: int = 0,
    shard_count: int = 1,
    excluded_session_ids: frozenset[str] = frozenset(),
    allow_repair: bool = True,
    id_prefix: str = "",
) -> list[dict]:
    """Return sessions whose projected revision is not the current source revision.

    When ``project``/``provider`` are set the selection is scoped to that subset so a
    scoped migration flow does not materialize out-of-scope sessions in the
    session-memory step.
    """
    from .document_model import (
        ProjectionStatus,
        SourceDocType,
        assert_hash_like,
        projection_state_doc_id,
        session_doc_id,
    )
    from .source_revision import (
        SourceRevisionResolutionError,
        iter_active_source_hashes,
        iter_legacy_source_hashes,
        resolve_active_source_revision_from_snapshot,
        resolve_source_hash_for_currentness,
    )

    scope_selector = _scope_selector(project=project, provider=provider)
    hash_field = "backend_receipts" if backend == "postgres_pgvector" else "projected_source_hash"
    state_range = _walk_slice_selector(SourceDocType.PROJECTION_STATE, id_prefix)
    raw_states = list(
        _with_selection_progress(
            _iter_by_type(
                store,
                SourceDocType.PROJECTION_STATE,
                fields=[
                    "_id",
                    "session_id_hash",
                    "project",
                    "provider",
                    "projection_status",
                    "source_hash",
                    "active_content_hash",
                    "failure_reason",
                    "failure_source_hash",
                    "projection_attempt",
                    hash_field,
                ],
                selector={
                    **(scope_selector if backend == "postgres_pgvector" else {"projection_status": ProjectionStatus.PROJECTED, **scope_selector}),
                    **state_range,
                },
                sort=_ID_SORT if id_prefix else None,
            )
        )
    )
    blocked_source_hashes: dict[str, str] = {}
    if backend == "postgres_pgvector":
        # Terminal input failures are policy outcomes, not transient faults. Leave the
        # session out of the queue while its source revision equals the blocked one; a
        # source change (or operator action) naturally re-queues it. Read the raw
        # state here: backend_receipts is merged below and can hide a failed attempt
        # behind the last successful projected receipt.
        for state in raw_states:
            session_id_hash = str(state.get("session_id_hash") or "")
            if (
                session_id_hash
                and str(state.get("_id") or "") == projection_state_doc_id(session_id_hash)
            ):
                blocked = _blocked_source_hash_from_state(
                    state,
                    backend,
                    embedding_profile=embedding_profile,
                    representation=representation,
                    dead_letter_lookup=dead_letter_lookup,
                )
                if blocked:
                    blocked_source_hashes[session_id_hash] = blocked
        states = [
            {**state, **_pg_receipt(state, embedding_profile=embedding_profile)}
            for state in raw_states
        ]
    else:
        states = raw_states
    state_by_id = {
        str(state.get("session_id_hash") or ""): state
        for state in states
        if str(state.get("session_id_hash") or "")
    }
    projected_source_hashes = {
        session_id_hash: str(state.get("projected_source_hash") or "")
        for state in states
        if (session_id_hash := str(state.get("session_id_hash") or ""))
        and str(state.get("_id") or "") == projection_state_doc_id(session_id_hash)
        and str(state.get("projection_status") or "") == ProjectionStatus.PROJECTED
    }
    legacy_ready = (
        _legacy_ready_projection_sessions(
            store,
            states,
            embedding_profile=embedding_profile,
            representation=representation,
            ready_content_lookup=ready_content_lookup,
            project=project,
            provider=provider,
            id_prefix=id_prefix,
        )
        if backend == "postgres_pgvector"
        else set()
    )
    use_bulk_hashes = bool(getattr(store, "base_url", ""))
    active_hashes: dict[str, str] = {}
    legacy_hashes: dict[str, str] = {}
    invalid_active: set[str] = set()
    active_scope: dict[str, dict[str, str]] = {}
    active_pointer_sessions: set[str] = set()
    probe_session = None
    if use_bulk_hashes:
        # Paged control scans replace a find_by_session query per session.
        # Both scans are silent O(corpus) work, so they report real document
        # counters through the same throttled selection progress channel.
        active_hashes, invalid_active = iter_active_source_hashes(
            store,
            progress_callback=_emit_selection_progress,
            **({"id_prefix": id_prefix} if id_prefix else {}),
        )
        legacy_hashes = iter_legacy_source_hashes(
            store,
            selector=dict(scope_selector) or None,
            progress_callback=_emit_selection_progress,
            **({"session_id_prefix": id_prefix} if id_prefix else {}),
        )
        for pointer in store.iter_by_type(
            SourceDocType.ACTIVE_SOURCE_REVISION,
            fields=["session_id_hash", "project", "provider"],
            selector=_walk_slice_selector(SourceDocType.ACTIVE_SOURCE_REVISION, id_prefix),
            sort=_ID_SORT if id_prefix else None,
            page_size=256,
        ):
            sid = str(pointer.get("session_id_hash") or "")
            if sid:
                active_pointer_sessions.add(sid)
                active_scope[sid] = {
                    "project": str(pointer.get("project") or ""),
                    "provider": str(pointer.get("provider") or ""),
                }
        probe_session = next(iter(active_hashes), None)
    probe_done = False

    selected: list[dict] = []
    canonical_session_ids: set[str] = set()
    current_only_session_ids: list[str] = []
    current_only_seen: set[str] = set()
    unresolved_skipped = 0
    last_unresolved_reason = ""
    scans = [
        _with_selection_progress(
            _iter_by_type(
                store,
                SourceDocType.TRANSCRIPT_SESSION,
                fields=["_id", "session_id_hash", "provider", "project"],
                selector={
                    **scope_selector,
                    **_walk_slice_selector(SourceDocType.TRANSCRIPT_SESSION, id_prefix),
                },
                page_size=_SELECTION_SCAN_PAGE_SIZE,
                sort=_ID_SORT if id_prefix else None,
            )
        )
    ]
    if id_prefix:
        scans.append(
            _iter_by_type(
                store,
                SourceDocType.TRANSCRIPT_SESSION,
                fields=["_id", "session_id_hash", "provider", "project"],
                selector=_active_snapshot_selector(
                    SourceDocType.TRANSCRIPT_SESSION, id_prefix
                ),
                page_size=_SELECTION_SCAN_PAGE_SIZE,
            )
        )
    sessions = iter(itertools.chain.from_iterable(scans))
    while limit <= 0 or len(selected) < limit:
        try:
            session = next(sessions)
        except StopIteration:
            break
        session_id_hash = str(session.get("session_id_hash") or "")
        if not session_id_hash:
            continue
        if session_id_hash in excluded_session_ids:
            continue
        if not _session_in_shard(session_id_hash, shard_index, shard_count):
            continue
        if str(session.get("_id") or "") != session_doc_id(session_id_hash):
            if session_id_hash not in current_only_seen:
                current_only_seen.add(session_id_hash)
                current_only_session_ids.append(session_id_hash)
            continue
        canonical_session_ids.add(session_id_hash)
        projected_source_hash = projected_source_hashes.get(session_id_hash, "")
        if use_bulk_hashes:
            has_bulk_hash = (
                session_id_hash in active_hashes
                or session_id_hash in legacy_hashes
            )
            current_source_hash = active_hashes.get(session_id_hash) or legacy_hashes.get(session_id_hash, "")
            if (
                session_id_hash in invalid_active
                or not has_bulk_hash
                or (not probe_done and (session_id_hash == probe_session or probe_session is None))
            ):
                probe_done = True
                try:
                    current_source_hash = resolve_source_hash_for_currentness(
                        session_id_hash=session_id_hash, store=store
                    )
                except SourceRevisionResolutionError as exc:
                    unresolved_skipped += 1
                    last_unresolved_reason = _safe_reason_code(type(exc).__name__)
                    continue
            if session_id_hash in active_hashes:
                scope = active_scope.get(session_id_hash, {})
                if (
                    (project and scope.get("project", "") != project)
                    or (provider and scope.get("provider", "") != provider)
                ):
                    continue
        else:
            resolved = resolve_active_source_revision_from_snapshot(
                session_id_hash=session_id_hash,
                documents=store.find_by_session(session_id_hash=session_id_hash),
            )
            if not resolved.is_legacy_unpinned:
                if len(resolved.sessions) != 1:
                    continue
                active_session = resolved.sessions[0]
                if (
                    (project and str(active_session.get("project") or "") != project)
                    or (provider and str(active_session.get("provider") or "") != provider)
                ):
                    continue
            current_source_hash = resolved.source_hash
        if (
            not projected_source_hash
            or not current_source_hash
            or projected_source_hash != current_source_hash
            or (
                backend == "postgres_pgvector"
                and not _pg_receipt_representation_matches(
                    state_by_id.get(session_id_hash, {}),
                    embedding_profile=embedding_profile,
                    representation=representation,
                )
            )
        ):
            if (
                backend == "postgres_pgvector"
                and (session_id_hash, current_source_hash) in legacy_ready
            ):
                continue
            state = state_by_id.get(session_id_hash, {})
            if (
                backend == "postgres_pgvector"
                and projected_source_hash
                and projected_source_hash != current_source_hash
                and str(state.get("projection_status") or "") == ProjectionStatus.PROJECTED
                and _ready_content_matches(
                    store,
                    ready_content_lookup,
                    state,
                    session_id_hash=session_id_hash,
                    project=project or str(session.get("project") or state.get("project") or ""),
                    provider=provider or str(session.get("provider") or state.get("provider") or ""),
                )
                and _repair_projected_source_hash(
                    store, state, session_id_hash, current_source_hash,
                    allow_repair=allow_repair,
                    embedding_profile=embedding_profile,
                )
            ):
                continue
            if blocked_source_hashes.get(session_id_hash) == current_source_hash:
                continue
            selected.append(session)
        elif (
            backend == "postgres_pgvector"
            and blocked_source_hashes.get(session_id_hash) != current_source_hash
            and _pg_ready_row_missing(
                state_by_id.get(session_id_hash, {}),
                session_id_hash=session_id_hash,
                project=project,
                provider=provider,
                ready_content_lookup=ready_content_lookup,
                store=store,
            )
        ):
            selected.append(session)

    # A corrective current-source import can legitimately have no canonical
    # legacy session row. Only then use the current session that a valid active
    # revision resolves from one complete session snapshot. A generic snapshot
    # is eligible only after that resolver proves it is the active revision;
    # generic/orphan copies are never used as legacy source discovery, and a
    # corrupt control document still propagates from the strict resolver.
    if id_prefix and (limit <= 0 or len(selected) < limit):
        # Active-pointer discovery: a session can have only current/snapshot
        # documents under an id shape the prefix scans do not know. The
        # sliced pointer scan is authoritative and cheap, so resolve its
        # sessions that never produced a canonical document through
        # find_by_session. Canonical sessions keep priority. This is best
        # effort: one oversized or unreadable session must not discard the
        # selections already made.
        for session_id_hash in sorted(active_pointer_sessions):
            if (
                session_id_hash in canonical_session_ids
                or session_id_hash in current_only_seen
                or session_id_hash in excluded_session_ids
                or not _session_in_shard(session_id_hash, shard_index, shard_count)
            ):
                continue
            scope = active_scope.get(session_id_hash, {})
            if (project and scope.get("project", "") != project) or (
                provider and scope.get("provider", "") != provider
            ):
                continue
            try:
                documents = store.find_by_session(session_id_hash=session_id_hash)
            except Exception:  # noqa: BLE001 - discovery is best effort
                continue
            if any(
                str(document.get("doc_type") or "") == SourceDocType.TRANSCRIPT_SESSION
                and str(document.get("_id") or "") != session_doc_id(session_id_hash)
                for document in documents
            ):
                current_only_seen.add(session_id_hash)
                current_only_session_ids.append(session_id_hash)

    for position, session_id_hash in enumerate(current_only_session_ids, 1):
        _emit_selection_progress(position, len(current_only_session_ids))
        if limit > 0 and len(selected) >= limit:
            break
        if session_id_hash in excluded_session_ids:
            continue
        if session_id_hash in canonical_session_ids:
            continue
        source_snapshot = store.find_by_session(session_id_hash=session_id_hash)
        try:
            resolved = resolve_active_source_revision_from_snapshot(
                session_id_hash=session_id_hash,
                documents=source_snapshot,
            )
        except SourceRevisionResolutionError as exc:
            if not (project or provider):
                # An unscoped build keeps the strict fail-closed contract.
                raise
            # A scoped build must not abort on one corrupt snapshot outside
            # its scope: skip it with a visible reason counter and let the
            # per-session path retry it later.
            unresolved_skipped += 1
            last_unresolved_reason = _safe_reason_code(
                getattr(exc, "reason_code", "") or type(exc).__name__
            )
            continue
        if resolved.is_legacy_unpinned or len(resolved.sessions) != 1:
            continue
        session = resolved.sessions[0]
        if str(session.get("_id") or "") == session_doc_id(session_id_hash):
            continue
        if not str(session.get("source_snapshot_schema_version") or ""):
            try:
                assert_hash_like(
                    "current_source_scope", str(session.get("current_source_scope") or "")
                )
                assert_hash_like(
                    "supersedes_source_document_hash",
                    str(session.get("supersedes_source_document_hash") or ""),
                )
            except ValueError:
                continue
        if (
            (project and str(session.get("project") or "") != project)
            or (provider and str(session.get("provider") or "") != provider)
        ):
            continue
        projected_source_hash = projected_source_hashes.get(session_id_hash, "")
        if (
            not projected_source_hash
            or not resolved.source_hash
            or projected_source_hash != resolved.source_hash
            or (
                backend == "postgres_pgvector"
                and not _pg_receipt_representation_matches(
                    state_by_id.get(session_id_hash, {}),
                    embedding_profile=embedding_profile,
                    representation=representation,
                )
            )
        ):
            if (
                backend == "postgres_pgvector"
                and (session_id_hash, resolved.source_hash) in legacy_ready
            ):
                continue
            state = state_by_id.get(session_id_hash, {})
            if (
                backend == "postgres_pgvector"
                and projected_source_hash
                and projected_source_hash != resolved.source_hash
                and str(state.get("projection_status") or "") == ProjectionStatus.PROJECTED
                and _ready_content_matches(
                    store,
                    ready_content_lookup,
                    state,
                    session_id_hash=session_id_hash,
                    project=project or str(session.get("project") or state.get("project") or ""),
                    provider=provider or str(session.get("provider") or state.get("provider") or ""),
                )
                and _repair_projected_source_hash(
                    store, state, session_id_hash, resolved.source_hash,
                    allow_repair=allow_repair,
                    embedding_profile=embedding_profile,
                )
            ):
                continue
            if blocked_source_hashes.get(session_id_hash) == resolved.source_hash:
                continue
            selected.append(session)
        elif (
            backend == "postgres_pgvector"
            and blocked_source_hashes.get(session_id_hash) != resolved.source_hash
            and _pg_ready_row_missing(
                state_by_id.get(session_id_hash, {}),
                session_id_hash=session_id_hash,
                project=project,
                provider=provider,
                ready_content_lookup=ready_content_lookup,
                store=store,
            )
        ):
            selected.append(session)
    if unresolved_skipped:
        print(
            f"[selection] unresolved_skipped={unresolved_skipped} last_reason={last_unresolved_reason}",
            file=sys.stderr,
        )
    return selected


# --- Incremental selection (change feed) -------------------------------------

_AFFECTED_CHANGE_PREFIXES = frozenset(
    {
        "transcript_session",
        "conversation_chunk",
        "tool_evidence_bundle",
        "coverage_manifest",
        "active_source_revision",
        "source_revision_member",
        "source_revision_manifest",
    }
)
_IGNORED_CHANGE_PREFIXES = frozenset(
    {"projection_state", "repo_usage_pattern", "retention_manifest"}
)
_SELECTION_CHECKPOINT_SCHEMA = "session_memory_selection_checkpoint.v1"
_DEFAULT_SELECTION_CHECKPOINT = "/app/state/session-memory-selection-checkpoint.json"


def _walk_slice_selector(doc_type: str, prefix: str) -> dict:
    """``_id`` range for one full-walk slice (see ``_FULL_WALK_SLICE_START``)."""
    if not prefix:
        return {}
    return {"_id": {"$gte": f"{doc_type}:{prefix}", "$lt": f"{doc_type}:{prefix}\uffff"}}


def _next_walk_slice(prefix: str) -> str:
    """Next hex-prefix slice, or "" after the last one.

    Prefixes can be deeper than one byte when a stalled slice was split, so
    the successor is normalised back to the shortest prefix (trailing zero
    bytes dropped) and the walk rejoins its parent range after the last
    sub-slice.
    """
    text = prefix or _FULL_WALK_SLICE_START
    while text:
        value = int(text, 16) + 1
        if value < 16 ** len(text):
            candidate = f"{value:0{len(text)}x}"
            while len(candidate) > 2 and candidate.endswith("00"):
                candidate = candidate[:-2]
            return candidate
        # This range's level is exhausted: carry into the parent prefix.
        text = text[:-2] if len(text) > 2 else ""
    return ""


def _active_snapshot_selector(doc_type: str, prefix: str) -> dict:
    """Snapshot/current copies of the sessions sharing ``prefix``.

    Active snapshots are stored as ``<doc_type>:current:...`` or
    ``<doc_type>:snapshot:...``, which sort outside the hex id range a sliced
    walk scans. They carry ``session_id_hash``, so the session-leading index
    still bounds this pass to the same slice; a session that only has a
    snapshot copy therefore stays discoverable.
    """
    if not prefix:
        return {}
    return {
        "session_id_hash": {
            "$gte": f"sha256:{prefix}",
            "$lt": f"sha256:{prefix}\uffff",
        },
        "$or": [
            {
                "_id": {
                    "$gte": f"{doc_type}:current:",
                    "$lt": f"{doc_type}:current:\uffff",
                }
            },
            {
                "_id": {
                    "$gte": f"{doc_type}:snapshot:",
                    "$lt": f"{doc_type}:snapshot:\uffff",
                }
            },
        ],
    }


def _selection_checkpoint_path(shard_index: int = 0, shard_count: int = 1) -> str:
    base = os.environ.get(
        "SESSION_MEMORY_SELECTION_CHECKPOINT", _DEFAULT_SELECTION_CHECKPOINT
    )
    if shard_count > 1:
        return f"{base}.shard-{shard_index}-{shard_count}"
    return base


def _read_selection_checkpoint(path: str) -> dict:
    try:
        with open(path, "r", encoding="utf-8") as handle:
            payload = json.load(handle)
    except (OSError, ValueError):
        return {}
    return payload if isinstance(payload, dict) else {}


def _write_selection_checkpoint(
    path: str,
    last_seq: str,
    *,
    embedding_profile: str = "",
    representation: str = "session_v1",
    pending_session_ids: list[str] | tuple[str, ...] = (),
    full_walk_in_progress: bool = False,
    full_walk_resume: str = "",
    full_walk_start_seq: str = "",
    full_walk_stall: int = 0,
    pending_attempts: dict[str, int] | None = None,
    exhausted_session_ids: dict[str, str] | None = None,
    exhausted_release_cursor: str = "",
    capped_release_cursor: str = "",
    deferred_release_session_ids: list[str] | tuple[str, ...] = (),
) -> None:
    import datetime

    directory = os.path.dirname(path)
    if directory:
        os.makedirs(directory, exist_ok=True)
    payload: dict = {
        "schema_version": _SELECTION_CHECKPOINT_SCHEMA,
        "pg_input_policy_version": PG_INPUT_POLICY_VERSION,
        "embedding_profile": str(embedding_profile or ""),
        "representation": str(representation or "session_v1"),
        "last_seq": str(last_seq or ""),
        "updated_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
    }
    # Chosen-but-not-yet-projected sessions are durable pending work. The change
    # feed only re-emits a document when it changes again, so a selected session
    # must stay listed here until its projection is verified; otherwise a failure
    # or restart between selection and completion silently loses that session.
    pending = [value for value in dict.fromkeys(str(v) for v in pending_session_ids) if value]
    if pending:
        payload["pending_session_ids"] = pending
    if pending_attempts:
        payload["pending_session_attempts"] = {
            str(key): int(value) for key, value in pending_attempts.items() if str(key)
        }
    if exhausted_session_ids:
        payload["exhausted_session_ids"] = {
            str(key): str(value) for key, value in exhausted_session_ids.items() if str(key)
        }
    if exhausted_release_cursor:
        payload["exhausted_release_cursor"] = str(exhausted_release_cursor)
    if capped_release_cursor and exhausted_session_ids:
        payload["capped_release_cursor"] = str(capped_release_cursor)
    deferred = [
        value
        for value in dict.fromkeys(str(v) for v in deferred_release_session_ids)
        if value
    ]
    if deferred:
        payload["deferred_release_session_ids"] = deferred
    # A full walk that stopped at its cap has not examined the remaining tail.
    # Record that instead of claiming the database-wide sequence as seen, so the
    # next cycle repeats the full walk rather than switching to an incremental
    # change feed that will never emit the untouched tail.
    if full_walk_in_progress:
        payload["full_walk_in_progress"] = True
        # The walk cursor and the sequence it started from: a later cycle
        # resumes the same id-range slice instead of restarting the whole
        # corpus, and completion acknowledges only changes before the start
        # (everything after is replayed from the change feed).
        if full_walk_resume:
            resume = str(full_walk_resume)
            # An older build computes the successor with a one-byte increment
            # and reads anything above 0xff as "walk finished": a split prefix
            # stored here would make it skip the unscanned tail. Keep the top
            # slice in this field and the exact split cursor beside it.
            payload["full_walk_resume"] = resume[:2]
            if len(resume) > 2:
                payload["full_walk_sub_resume"] = resume
        if full_walk_start_seq:
            payload["full_walk_start_seq"] = str(full_walk_start_seq)
        if full_walk_stall:
            payload["full_walk_stall"] = int(full_walk_stall)
    with open(path, "w", encoding="utf-8") as handle:
        json.dump(payload, handle, sort_keys=True)


def _legacy_content_linked(
    state: dict,
    receipt: dict,
    ready_content_lookup,
    *,
    current_source_hash: str,
    session_id_hash: str,
    project: str,
    provider: str,
) -> bool:
    """Link a legacy receipt to the current revision.

    The projection-time source hash recorded on the state/receipt must equal
    the current source hash, and a PG ready row must exist for the receipt's
    content. Coverage/chunk presence alone only proves input collection for
    the new revision, not that the new revision was projected; without this
    linkage the session stays a (re)projection candidate.
    """
    recorded = str(
        receipt.get("projected_source_hash")
        or receipt.get("source_hash")
        or state.get("source_hash")
        or ""
    )
    if not recorded or recorded != current_source_hash:
        return False
    if ready_content_lookup is None:
        return False
    content_hash = str(
        receipt.get("active_content_hash")
        or state.get("active_content_hash")
        or receipt.get("representation_content_hash")
        or ""
    )
    if not content_hash:
        return False
    chunk_id = str(
        receipt.get("session_memory_knowledge_id")
        or state.get("session_memory_knowledge_id")
        or ""
    )
    try:
        return bool(
            ready_content_lookup(
                session_id_hash=session_id_hash,
                project=project or str(receipt.get("project") or state.get("project") or ""),
                provider=provider or str(receipt.get("provider") or state.get("provider") or ""),
                content_hash=content_hash,
                chunk_id=chunk_id,
            )
        )
    except SelectionBudgetExceeded:
        raise
    except Exception:
        return False


def _has_legacy_ready_projection_evidence(
    state: dict,
    documents: list[dict],
    session_id_hash: str,
    current_source_hash: str,
    *,
    embedding_profile: str = "",
    representation: str = "session_v1",
    ready_content_lookup=None,
    project: str = "",
    provider: str = "",
) -> bool:
    """Legacy projected receipts may omit content hashes.

    Accept a completed session only when its state is projected, a PG receipt
    exists for the requested embedding lane/representation, the current source
    revision has a coverage manifest, and the receipt's content is linked to
    that revision through a PG ready row (see ``_legacy_content_linked``).
    """
    from .document_model import coverage_manifest_doc_id
    from .document_model import ProjectionStatus

    if str(state.get("projection_status") or "") != ProjectionStatus.PROJECTED:
        return False
    receipt = _pg_receipt(state, embedding_profile=embedding_profile)
    if not receipt:
        return False
    if not _pg_receipt_representation_matches(
        state, embedding_profile=embedding_profile, representation=representation
    ):
        return False
    if str(state.get("projected_source_hash") or ""):
        return False
    if not current_source_hash:
        return False
    coverage = next(
        (
            document
            for document in documents
            if str(document.get("_id") or "") == coverage_manifest_doc_id(session_id_hash)
        ),
        None,
    )
    if coverage is None or str(coverage.get("source_hash") or "") != current_source_hash:
        return False
    if int(coverage.get("conversation_chunk_count") or 0) < 1:
        return False
    if not any(
        str(document.get("doc_type") or "") == "conversation_chunk"
        and str(document.get("content_hash") or "")
        for document in documents
    ):
        return False
    return _legacy_content_linked(
        state,
        receipt,
        ready_content_lookup,
        current_source_hash=current_source_hash,
        session_id_hash=session_id_hash,
        project=project,
        provider=provider,
    )


def _legacy_ready_projection_sessions(
    store,
    states: list[dict],
    *,
    embedding_profile: str = "",
    representation: str = "session_v1",
    ready_content_lookup=None,
    project: str = "",
    provider: str = "",
    id_prefix: str = "",
) -> set[tuple[str, str]]:
    """Bulk variant of :func:`_has_legacy_ready_projection_evidence`."""
    from .document_model import SourceDocType
    from .document_model import ProjectionStatus

    state_by_id = {
        str(state.get("session_id_hash") or ""): state
        for state in states
        if str(state.get("session_id_hash") or "")
    }
    projected = {
        session_id_hash
        for session_id_hash, state in state_by_id.items()
        if str(state.get("projection_status") or "") == ProjectionStatus.PROJECTED
        and _pg_receipt(state, embedding_profile=embedding_profile)
        and _pg_receipt_representation_matches(
            state, embedding_profile=embedding_profile, representation=representation
        )
        and not str(state.get("projected_source_hash") or "")
    }
    result: set[tuple[str, str]] = set()
    if not projected:
        # Nothing to link: the manifest pass below can only skip every row.
        return result
    for document in _with_selection_progress(
        _iter_by_type(
            store,
            SourceDocType.COVERAGE_MANIFEST,
            fields=["session_id_hash", "source_hash", "conversation_chunk_count"],
            selector=_walk_slice_selector(SourceDocType.COVERAGE_MANIFEST, id_prefix),
            page_size=10000,
            sort=_ID_SORT if id_prefix else None,
        )
    ):
        session_id_hash = str(document.get("session_id_hash") or "")
        source_hash = str(document.get("source_hash") or "")
        if not (
            session_id_hash in projected
            and source_hash
            and int(document.get("conversation_chunk_count") or 0) > 0
        ):
            continue
        state = state_by_id[session_id_hash]
        receipt = _pg_receipt(state, embedding_profile=embedding_profile)
        if _legacy_content_linked(
            state,
            receipt,
            ready_content_lookup,
            current_source_hash=source_hash,
            session_id_hash=session_id_hash,
            project=project,
            provider=provider,
        ):
            result.add((session_id_hash, source_hash))
    return result



_SPLIT_FAMILY_MAX_PARTS = 10_000
_SPLIT_FAMILY_READ_BATCH = 500


def _iter_split_family_parts(store, chunk_id: str):
    """Part rows of a split chunk family in order, stopping at the first gap.

    A pathological family is thousands of parts and every ``get_chunk`` opens
    its own PG connection, so the one-round-trip-per-part loop can spend the
    whole selection budget without a single cooperative budget check. Batch
    reads when the store supports them and stop the probe when the selection
    budget expires.
    """
    bulk = getattr(store, "get_chunks_by_ids", None)
    if callable(bulk):
        for offset in range(0, _SPLIT_FAMILY_MAX_PARTS, _SPLIT_FAMILY_READ_BATCH):
            _check_selection_budget()
            ids = [
                derived_chunk_id(chunk_id, part_index)
                for part_index in range(
                    offset,
                    min(offset + _SPLIT_FAMILY_READ_BATCH, _SPLIT_FAMILY_MAX_PARTS),
                )
            ]
            rows = bulk(ids) or {}
            for part_id in ids:
                row = rows.get(part_id)
                if row is None:
                    return
                yield row
        return
    for part_index in range(_SPLIT_FAMILY_MAX_PARTS):
        _check_selection_budget()
        row = store.get_chunk(derived_chunk_id(chunk_id, part_index))
        if row is None:
            return
        yield row


def _ready_chunk_or_split_family_matches(
    store,
    *,
    chunk_id: str,
    content_hash: str,
    session_id_hash: str,
    project: str,
    provider: str,
) -> bool:
    if not chunk_id or not content_hash:
        return False
    root = store.get_chunk(chunk_id)
    if (
        root is not None
        and str(getattr(root, "content_hash", "") or "") == content_hash
        and str(getattr(root, "embedding_state", "") or "") == "ready"
    ):
        return True

    parts = list(_iter_split_family_parts(store, chunk_id))
    if not parts:
        return False
    digest = hashlib.sha256()
    for row in parts:
        if (
            str(getattr(row, "session_id_hash", "") or "") != session_id_hash
            or str(getattr(row, "project", "") or "") != project
            or str(getattr(row, "provider", "") or "") != provider
            or str(getattr(row, "embedding_state", "") or "") != "ready"
        ):
            return False
        body = str(getattr(row, "content_markdown", "") or "")
        if "sha256:" + hashlib.sha256(body.encode("utf-8")).hexdigest() != str(
            getattr(row, "content_hash", "") or ""
        ):
            return False
        digest.update(body.encode("utf-8"))
    return "sha256:" + digest.hexdigest() == content_hash


def _lane_receipts(state: dict) -> list[dict]:
    """All backend receipt dicts carried by a (possibly merged) state."""
    receipts = state.get("backend_receipts")
    found: list[dict] = []
    if isinstance(receipts, dict):
        pg = receipts.get("postgres_pgvector")
        if isinstance(pg, dict):
            found.append(pg)
        local = receipts.get("postgres_pgvector_local")
        if isinstance(local, dict):
            found.extend(value for value in local.values() if isinstance(value, dict))
    return found


def _receipt_chunk_id(state: dict) -> str:
    chunk_id = str(state.get("session_memory_knowledge_id") or "")
    if chunk_id:
        return chunk_id
    for receipt in _lane_receipts(state):
        chunk_id = str(receipt.get("session_memory_knowledge_id") or "")
        if chunk_id:
            return chunk_id
    return ""


def _state_segment_probes(state: dict) -> tuple[str, list[str], list[str]]:
    """Return the selected lane's representation hash and segment id/hash pairs."""
    representation_hash = str(state.get("representation_content_hash") or "")
    raw_ids = state.get("segment_ids")
    if not isinstance(raw_ids, list) or not raw_ids:
        return representation_hash, [], []
    raw_hashes = state.get("segment_content_hashes")
    segment_hashes = (
        [str(value) for value in raw_hashes] if isinstance(raw_hashes, list) else []
    )
    return (
        representation_hash,
        [str(value) for value in raw_ids],
        segment_hashes,
    )


def _build_ready_content_lookup(lookup_store, embedding_profile: str):
    """PG readiness probe for ``ready_content_lookup`` callers.

    Local-embedding rows keep a pending/NULL parent chunk in
    ``session_memory_chunks`` and store the ready vector in the dedicated
    local table, so readiness there is proven via ``get_local_embedding_row``
    (state ready, vector present, source hash equal to the probed hash).
    Remote rows use the identity/split-family ready check.
    """
    from ..model_connectors import DEFAULT_EMBEDDING_PROFILE_ID, LOCAL_EMBEDDING_PROFILE_ID

    lookup_profile = str(embedding_profile or DEFAULT_EMBEDDING_PROFILE_ID)

    def _probe_ready_content(
        *,
        session_id_hash: str,
        project: str,
        provider: str,
        content_hash: str,
        chunk_id: str = "",
    ) -> bool:
        if not content_hash:
            return False
        # Probes can be the innermost loop of selection (per segment, per part):
        # stop between PG round trips instead of outrunning the budget.
        _check_selection_budget()
        try:
            if lookup_profile == LOCAL_EMBEDDING_PROFILE_ID:
                if not chunk_id:
                    return False
                get_local = getattr(lookup_store, "get_local_embedding_row", None)
                if not callable(get_local):
                    return False
                local_row = get_local(
                    target_type="session_chunk",
                    target_id=chunk_id,
                    embedding_profile=LOCAL_EMBEDDING_PROFILE_ID,
                )
                if not isinstance(local_row, dict):
                    return False
                if str(local_row.get("state") or local_row.get("embedding_state") or "") != "ready":
                    return False
                if not (local_row.get("vector") or local_row.get("embedding")):
                    return False
                return (
                    str(local_row.get("source_content_hash") or local_row.get("content_hash") or "")
                    == content_hash
                )
            if chunk_id:
                return _ready_chunk_or_split_family_matches(
                    lookup_store,
                    chunk_id=chunk_id,
                    content_hash=content_hash,
                    session_id_hash=session_id_hash,
                    project=project,
                    provider=provider,
                )
            return (
                lookup_store.find_ready_chunk_by_identity(
                    session_id_hash=session_id_hash,
                    project=project,
                    provider=provider,
                    content_hash=content_hash,
                    embedding_model=lookup_profile,
                )
                is not None
            )
        except SelectionBudgetExceeded:
            raise
        except Exception:
            return False

    # One selection cycle can probe the same (session, hash, chunk) twice:
    # pending resolution verifies it for repair, then the full walk probes
    # the ready row again. Cache within this closure (one build run) so PG
    # lookups stay bounded by the selection limit; PG rows are only created
    # after selection, so a repeated probe cannot observe a newer row here.
    probe_cache: dict[tuple[str, str, str, str, str], bool] = {}

    def ready_content_lookup(
        *,
        session_id_hash: str,
        project: str,
        provider: str,
        content_hash: str,
        chunk_id: str = "",
    ) -> bool:
        key = (session_id_hash, project, provider, content_hash, chunk_id)
        if key not in probe_cache:
            probe_cache[key] = bool(
                _probe_ready_content(
                    session_id_hash=session_id_hash,
                    project=project,
                    provider=provider,
                    content_hash=content_hash,
                    chunk_id=chunk_id,
                )
            )
        return probe_cache[key]

    return ready_content_lookup


def _ready_content_matches(
    store,
    ready_content_lookup,
    state: dict,
    *,
    session_id_hash: str,
    project: str,
    provider: str,
) -> bool:
    if ready_content_lookup is None:
        print(
            "[selection] ready_check lookup=0 hash_source=skipped hash_present=0 "
            "chunk_id_present=0 match=0",
            file=sys.stderr,
        )
        return False
    # Stored hashes describe the previously projected revision: a ready row
    # for them proves nothing about the current source. Materialize the
    # current revision and probe readiness with its content hash instead;
    # any failure to materialize fails closed (re-projection is selected).
    try:
        from .session_memory_materializer import materialize_session_memory

        current = materialize_session_memory(session_id_hash=session_id_hash, store=store)
        current_hash = str(current.content_hash or "")
        fully_materialized = bool(current.fully_materialized)
    except Exception:
        current_hash = ""
        fully_materialized = False
    chunk_id = _receipt_chunk_id(state)
    representation_hash, segment_ids, segment_hashes = _state_segment_probes(state)
    match = False
    hash_source = "current"
    if fully_materialized and current_hash:
        try:
            if segment_ids and len(segment_ids) == len(segment_hashes):
                hash_source = "current_segment"
                # Segment ids/hashes come from the stored receipt, so they
                # only describe the current source when its representation
                # hash still equals the current materialized hash.
                if representation_hash and representation_hash == current_hash:
                    match = all(
                        bool(
                            ready_content_lookup(
                                session_id_hash=session_id_hash,
                                project=project,
                                provider=provider,
                                content_hash=segment_hash,
                                chunk_id=segment_id,
                            )
                        )
                        for segment_id, segment_hash in zip(segment_ids, segment_hashes)
                    )
            else:
                match = bool(
                    ready_content_lookup(
                        session_id_hash=session_id_hash,
                        project=project,
                        provider=provider,
                        content_hash=current_hash,
                        chunk_id=chunk_id,
                    )
                )
        except SelectionBudgetExceeded:
            raise
        except Exception:
            match = False
    print(
        f"[selection] ready_check lookup=1 hash_source={hash_source} "
        f"hash_present={int(bool(current_hash))} "
        f"chunk_id_present={int(bool(chunk_id))} match={int(match)}",
        file=sys.stderr,
    )
    return match


def _repair_projected_source_hash(
    store,
    state: dict,
    session_id_hash: str,
    current_source_hash: str,
    *,
    allow_repair: bool = True,
    embedding_profile: str = "",
) -> bool:
    """Repair a stale source-hash pointer after verifying identical content.

    ``state`` may be a partial full-walk document (projected fields plus a
    merged receipt) that ``validate_for_write`` rejects, so the canonical
    projection-state document is always re-read and only the repair fields
    are updated on it. With ``allow_repair=False`` (dry-run) the repair is
    validated and reported but never written.
    """
    from .document_model import projection_state_doc_id

    del state
    state_id = projection_state_doc_id(session_id_hash)
    try:
        canonical = store.get(state_id)
    except Exception:
        return False
    if not isinstance(canonical, dict) or str(canonical.get("_id") or "") != state_id:
        return False
    if not allow_repair:
        return True
    repaired = copy.deepcopy(canonical)
    repaired["projected_source_hash"] = current_source_hash
    repaired["source_hash_repaired_at"] = datetime.now(timezone.utc).isoformat()
    # The caller verified the PG ready row for the *current* materialized
    # content (see _ready_content_matches); point the stored content hash at
    # it too, or the next ready-row probe—which reads the stored hash—misses
    # forever and the repaired session is re-selected every cycle.
    current_content_hash = ""
    try:
        from .session_memory_materializer import materialize_session_memory

        current = materialize_session_memory(
            session_id_hash=session_id_hash, store=store
        )
        if bool(current.fully_materialized):
            current_content_hash = str(current.content_hash or "")
    except Exception:
        current_content_hash = ""
    if current_content_hash:
        repaired["active_content_hash"] = current_content_hash
    lane = _pg_receipt_lane(embedding_profile)
    receipts = repaired.get("backend_receipts")
    if isinstance(receipts, dict):
        if lane == "postgres_pgvector":
            receipt = receipts.get("postgres_pgvector")
        else:
            local = receipts.get("postgres_pgvector_local")
            receipt = (
                local.get(embedding_profile) if isinstance(local, dict) else None
            )
        if isinstance(receipt, dict):
            receipt["projected_source_hash"] = current_source_hash
            if current_content_hash:
                for _key in ("active_content_hash", "representation_content_hash"):
                    if _key in receipt:
                        receipt[_key] = current_content_hash
    try:
        put_if_revision = getattr(store, "put_if_revision", None)
        expected_rev = str(canonical.get("_rev") or "")
        if callable(put_if_revision) and expected_rev:
            result = put_if_revision(repaired, expected_rev=expected_rev)
        else:
            result = store.put(repaired)
        return str(getattr(result, "outcome", "")) != "conflict"
    except Exception:
        return False


def _recorded_source_hash(
    store,
    session_id_hash: str,
    *,
    max_rows: int | None = None,
    deadline: float | None = None,
    report_capped: bool = False,
):
    """Current active source hash for exhausted recording/release checks.

    ``projection_state.source_hash`` is only refreshed when a session reaches
    the materializer, which exhausted sessions never do, so it cannot detect
    a new source revision. Resolve the real current hash and fall back to
    the recorded value only when resolution fails. ``max_rows`` bounds that
    resolve for callers that must not spend minutes on one session.

    With ``report_capped`` the result is ``(hash, capped)``: ``capped`` means
    the resolve hit the row cap and the hash is the state fallback, which is
    not evidence of a source change.
    """
    from .document_model import projection_state_doc_id
    from .source_revision import (
        SourceRevisionCurrentnessLimitError,
        resolve_source_hash_for_currentness,
    )

    capped = False
    try:
        resolved = resolve_source_hash_for_currentness(
            session_id_hash=session_id_hash,
            store=store,
            **({"max_rows": max_rows} if max_rows is not None else {}),
            **({"deadline": deadline} if deadline is not None else {}),
        )
        if resolved:
            if report_capped:
                return str(resolved), False
            return str(resolved)
    except SourceRevisionCurrentnessLimitError:
        capped = True
    except Exception:
        pass
    state = store.get(projection_state_doc_id(session_id_hash)) or {}
    value = str(state.get("source_hash") or "")
    if report_capped:
        return value, capped
    return value


def _pointer_identity(store, session_id_hash: str) -> tuple[bool, str]:
    """(readable, source_hash) for the active pointer.

    ``readable`` is False only when the control document could not be read at
    all; an absent pointer is ``(True, "")``.
    """
    from .document_model import active_source_revision_pointer_doc_id

    try:
        pointer = store.get(active_source_revision_pointer_doc_id(session_id_hash))
    except Exception:  # noqa: BLE001 - identity capture must never fail the cycle
        return False, ""
    if not pointer:
        return True, ""
    return True, str(pointer.get("source_hash") or "")


def _attempt_source_hash(store, session_id_hash: str) -> tuple[bool, str]:
    """(known, identity) an attempt starts from.

    Pinned sessions answer from the pointer control document alone. Legacy
    unpinned sessions have no pointer, so they use the currentness hash.
    ``known`` is False when the identity could not be read.
    """
    readable, pointer_hash = _pointer_identity(store, session_id_hash)
    if not readable:
        return False, ""
    if pointer_hash:
        return True, pointer_hash
    try:
        return True, _recorded_source_hash(store, session_id_hash)
    except Exception:  # noqa: BLE001 - identity capture must never fail the cycle
        return False, ""


def _release_changed_exhausted(
    store,
    exhausted: dict[str, str],
    pending_attempts: dict[str, int],
    *,
    after: str = "",
    capped_after: str = "",
    remaining_seconds: float = 0.0,
) -> tuple[str, list[str], str]:
    """Release exhausted identities only when their source identity moved.

    The active pointer is the authority the exhausted record was settled
    against. A projection_state hash can lag the active revision, so using it
    here would release a still-broken session on every cycle. Legacy sessions
    without a pointer need a bounded currentness probe, and the whole check is
    capped in wall time so it can never starve the selection walk.

    The wall cap would otherwise always stop at the same sorted tail, leaving
    later identities suppressed forever: ``after`` resumes the rotation where
    the previous cycle stopped and the returned value is the next cursor.
    """
    items = sorted(exhausted.items())
    if after:
        items = [item for item in items if item[0] > after] + [
            item for item in items if item[0] <= after
        ]
    # The large retry has its own rotation: the first capped identity would
    # otherwise consume the slot every cycle and starve the rest.
    capped_order = sorted(exhausted)
    if capped_after:
        capped_order = [i for i in capped_order if i > capped_after] + [
            i for i in capped_order if i <= capped_after
        ]
    capped_head = capped_order[0] if capped_order else ""
    started = time.monotonic()
    cursor = after
    capped_cursor = capped_after
    released: list[str] = []
    large_retry_used = False
    for identity, recorded_hash in items:
        if time.monotonic() - started >= _EXHAUSTED_RELEASE_BUDGET_SECONDS:
            break
        # Advance before the probe: even a probe that spends the whole budget
        # must not pin the rotation on itself.
        cursor = identity
        readable, current_hash = _pointer_identity(store, identity)
        if not readable:
            # Cannot prove a change: keep the suppression.
            continue
        if not current_hash:
            current_hash, capped = _recorded_source_hash(
                store,
                identity,
                max_rows=_EXHAUSTED_RELEASE_MAX_ROWS,
                report_capped=True,
            )
            if capped and not large_retry_used and identity == capped_head:
                large_retry_used = True
                # Rotate the capped slot even when the budget cannot pay for
                # the larger probe: otherwise one huge session retries forever.
                capped_cursor = identity
                available = remaining_seconds - (time.monotonic() - started)
                if available >= _CAPPED_RELEASE_MIN_REMAINING_SECONDS:
                    current_hash, capped = _recorded_source_hash(
                        store,
                        identity,
                        max_rows=_CAPPED_RELEASE_RETRY_MAX_ROWS,
                        deadline=time.monotonic()
                        + max(1.0, available - _CAPPED_RELEASE_RESERVE_SECONDS),
                        report_capped=True,
                    )
            if capped:
                # The state fallback is not evidence of a change: keep the
                # suppression; the cursor already advanced so a later cycle
                # continues the probe.
                continue
        if current_hash and current_hash != recorded_hash:
            exhausted.pop(identity, None)
            pending_attempts.pop(identity, None)
            released.append(identity)
    return cursor, released, capped_cursor


def _pg_ready_row_missing(
    merged_state: dict,
    *,
    session_id_hash: str,
    project: str,
    provider: str,
    ready_content_lookup=None,
    store=None,
) -> bool:
    """True when the PG ready row for a current receipt cannot be confirmed.

    The probe key is the receipt's PG content hash (representation, else
    active), never the source-revision hash. Segment receipts are
    probed per segment id/content hash because local PG rows store each
    segment's own source hash, not the representation hash. A stale receipt
    chunk id retries by session identity with the same content hash/scope, so
    a ready row for different content still misses. Without a lookup the
    caller keeps its hash-only decision, so this returns False.

    When the stored hash is absent (partial full-walk fields or a legacy
    receipt carrying neither active nor representation hash), fall back to
    the current materialized content hash, mirroring
    ``_ready_content_matches``; if that also cannot be established, fail
    closed (missing) instead of probing with an empty hash.
    """
    if ready_content_lookup is None:
        return False
    try:
        content_hash = str(
            merged_state.get("representation_content_hash")
            or merged_state.get("active_content_hash")
            or ""
        )
        if not content_hash and store is not None:
            try:
                from .session_memory_materializer import materialize_session_memory

                current = materialize_session_memory(
                    session_id_hash=session_id_hash, store=store
                )
                if bool(current.fully_materialized):
                    content_hash = str(current.content_hash or "")
            except Exception:
                content_hash = ""
        if not content_hash:
            return True
        probe_scope = {
            "session_id_hash": session_id_hash,
            "project": project or str(merged_state.get("project") or ""),
            "provider": provider or str(merged_state.get("provider") or ""),
            "content_hash": content_hash,
        }
        representation_hash, segment_ids, segment_hashes = _state_segment_probes(
            merged_state
        )
        if segment_ids and len(segment_ids) == len(segment_hashes):
            if not representation_hash or representation_hash != content_hash:
                return True
            return not all(
                bool(
                    ready_content_lookup(
                        **{
                            **probe_scope,
                            "content_hash": segment_hash,
                            "chunk_id": segment_id,
                        }
                    )
                )
                for segment_id, segment_hash in zip(segment_ids, segment_hashes)
            )
        receipt_chunk_id = _receipt_chunk_id(merged_state)
        pg_missing = not bool(
            ready_content_lookup(**probe_scope, chunk_id=receipt_chunk_id)
        )
        if pg_missing and receipt_chunk_id:
            pg_missing = not bool(ready_content_lookup(**probe_scope, chunk_id=""))
    except SelectionBudgetExceeded:
        raise
    except Exception:
        return True
    return pg_missing


def _evaluate_session_change(
    store,
    session_id_hash: str,
    *,
    project: str,
    provider: str,
    embedding_profile: str = "",
    representation: str = "session_v1",
    dead_letter_lookup=None,
    ready_content_lookup=None,
    allow_repair: bool = True,
) -> tuple[bool, dict | None]:
    """Single-session mirror of ``_select_sessions_needing_projection`` (pg backend).

    Keep the branch conditions in sync with the full walk: canonical sessions use
    the resolver/active-session checks, current-only snapshots use the stricter
    successor checks, and blocked (secret-egress) revisions stay out of the queue.
    Returns ``(needs_projection, session_document_to_select)``.
    """
    from .document_model import (
        ProjectionStatus,
        assert_hash_like,
        projection_state_doc_id,
        session_doc_id,
    )
    from .source_revision import resolve_active_source_revision_from_snapshot

    documents = store.find_by_session(session_id_hash=session_id_hash)
    resolved = resolve_active_source_revision_from_snapshot(
        session_id_hash=session_id_hash, documents=documents
    )
    state_id = projection_state_doc_id(session_id_hash)
    state = store.get(state_id)
    merged: dict = {}
    blocked_source_hash = ""
    if isinstance(state, dict) and str(state.get("_id") or "") == state_id:
        blocked_source_hash = _blocked_source_hash_from_state(
            state,
            "postgres_pgvector",
            embedding_profile=embedding_profile,
            representation=representation,
            dead_letter_lookup=dead_letter_lookup,
        )
        merged = {
            **state,
            **_pg_receipt(state, embedding_profile=embedding_profile),
        }
    projected_source_hash = ""
    if str(merged.get("projection_status") or "") == ProjectionStatus.PROJECTED:
        projected_source_hash = str(merged.get("projected_source_hash") or "")

    canonical = next(
        (
            doc
            for doc in documents
            if str(doc.get("_id") or "") == session_doc_id(session_id_hash)
        ),
        None,
    )
    if canonical is not None:
        if not resolved.is_legacy_unpinned:
            if len(resolved.sessions) != 1:
                return False, None
            active_session = resolved.sessions[0]
            if (
                (project and str(active_session.get("project") or "") != project)
                or (provider and str(active_session.get("provider") or "") != provider)
            ):
                return False, None
        current_source_hash = resolved.source_hash
    else:
        if resolved.is_legacy_unpinned or len(resolved.sessions) != 1:
            return False, None
        active_session = resolved.sessions[0]
        if str(active_session.get("_id") or "") == session_doc_id(session_id_hash):
            return False, None
        if not str(active_session.get("source_snapshot_schema_version") or ""):
            try:
                assert_hash_like(
                    "current_source_scope",
                    str(active_session.get("current_source_scope") or ""),
                )
                assert_hash_like(
                    "supersedes_source_document_hash",
                    str(active_session.get("supersedes_source_document_hash") or ""),
                )
            except ValueError:
                return False, None
        if (
            (project and str(active_session.get("project") or "") != project)
            or (provider and str(active_session.get("provider") or "") != provider)
        ):
            return False, None
        current_source_hash = resolved.source_hash

    if blocked_source_hash and blocked_source_hash == current_source_hash:
        return False, None
    if (
        not projected_source_hash
        or not current_source_hash
        or projected_source_hash != current_source_hash
        or not _pg_receipt_representation_matches(
            merged,
            embedding_profile=embedding_profile,
            representation=representation,
        )
    ):
        if (
            projected_source_hash
            and projected_source_hash != current_source_hash
            and str(state.get("projection_status") or "") == ProjectionStatus.PROJECTED
            and _ready_content_matches(
                store,
                ready_content_lookup,
                merged,
                session_id_hash=session_id_hash,
                project=project or str(merged.get("project") or ""),
                provider=provider or str(merged.get("provider") or ""),
            )
            and _repair_projected_source_hash(
                store, state, session_id_hash, current_source_hash,
                allow_repair=allow_repair,
                embedding_profile=embedding_profile,
            )
        ):
            return False, None
        if _has_legacy_ready_projection_evidence(
            merged,
            documents,
            session_id_hash,
            current_source_hash,
            embedding_profile=embedding_profile,
            representation=representation,
            ready_content_lookup=ready_content_lookup,
            project=project,
            provider=provider,
        ):
            return False, None
        return True, canonical if canonical is not None else resolved.sessions[0]
    # A source revision can be "current" in CouchDB while its PG ready row is
    # still missing (for example after an interrupted projection). Such a session
    # must stay selectable so the PG gap is closed instead of being treated as
    # already projected.
    # Ignore a stale CouchDB receipt chunk id here: the PG row may still exist
    # under the session identity even when the stored chunk id no longer resolves.
    if _pg_ready_row_missing(
        merged,
        session_id_hash=session_id_hash,
        project=project,
        provider=provider,
        ready_content_lookup=ready_content_lookup,
        store=store,
    ):
        return True, canonical if canonical is not None else (
            resolved.sessions[0] if getattr(resolved, "sessions", None) else {"session_id_hash": session_id_hash}
        )
    return False, None


def _select_sessions_incremental(
    store,
    *,
    checkpoint: dict,
    limit: int,
    project: str = "",
    provider: str = "",
    backend: str = "postgres_pgvector",
    embedding_profile: str = "",
    representation: str = "session_v1",
    dead_letter_lookup=None,
    ready_content_lookup=None,
    shard_index: int = 0,
    shard_count: int = 1,
    allow_repair: bool = True,
) -> tuple[list[dict], dict, int]:
    """Change-feed driven selection.

    Raises ``ValueError`` for any ambiguous window (unknown/deleted documents,
    mismatched ids, non-pg backends) so the caller can fall back to the full walk.
    The checkpoint only advances past rows that were fully examined; a limit cut
    leaves the unchecked tail for the next cycle.
    """
    if backend != "postgres_pgvector":
        raise ValueError("incremental selection supports postgres_pgvector only")
    since = str(checkpoint.get("last_seq") or "")
    if not since:
        raise ValueError("selection checkpoint missing last_seq")
    rows = store.changes_since(since=since, limit=10000)
    if not rows:
        return [], {"last_seq": since}, 0

    examined: set[str] = set()
    selected: list[dict] = []
    current_watermark = since
    for row in rows:
        seq = str(row.get("seq") or current_watermark)
        doc_id = str(row.get("id") or "")
        parts = doc_id.split(":")
        prefix = parts[0]
        candidate = parts[1] if len(parts) > 1 else ""
        if prefix in _IGNORED_CHANGE_PREFIXES:
            current_watermark = seq
            continue
        if (
            prefix not in _AFFECTED_CHANGE_PREFIXES
            or len(candidate) != 64
            or any(ch not in "0123456789abcdef" for ch in candidate)
        ):
            raise ValueError("unmappable change document")
        session_id_hash = f"sha256:{candidate}"
        if not _session_in_shard(session_id_hash, shard_index, shard_count):
            current_watermark = seq
            continue
        if row.get("deleted"):
            raise ValueError("deleted source document requires full walk")
        if session_id_hash in examined:
            current_watermark = seq
            continue
        if limit > 0 and len(selected) >= limit:
            break
        document = store.get(doc_id)
        if not isinstance(document, dict):
            raise ValueError("changed document unavailable")
        if str(document.get("session_id_hash") or "") != session_id_hash:
            raise ValueError("change document session mismatch")
        examined.add(session_id_hash)
        _emit_selection_progress(len(examined), 0)
        needs, session = _evaluate_session_change(
            store,
            session_id_hash,
            project=project,
            provider=provider,
            embedding_profile=embedding_profile,
            representation=representation,
            dead_letter_lookup=dead_letter_lookup,
            ready_content_lookup=ready_content_lookup,
            allow_repair=allow_repair,
        )
        if needs and session is not None:
            selected.append(session)
        current_watermark = seq
    return selected, {"last_seq": current_watermark}, len(rows)


def _pending_session_ids(checkpoint: dict) -> list[str]:
    values = checkpoint.get("pending_session_ids")
    if not isinstance(values, list):
        return []
    return [
        value
        for value in dict.fromkeys(str(item) for item in values if isinstance(item, str))
        if value.startswith("sha256:")
    ]


def _deferred_release_session_ids(checkpoint: dict) -> list[str]:
    """Changed exhausted sessions the release rotation postponed."""
    values = checkpoint.get("deferred_release_session_ids")
    if not isinstance(values, list):
        return []
    return [
        value
        for value in dict.fromkeys(str(item) for item in values if isinstance(item, str))
        if value.startswith("sha256:")
    ]


def _session_identity(session: dict) -> str:
    return str(session.get("session_id_hash") or "")


def _dedupe_sessions(sessions: list[dict]) -> list[dict]:
    seen: set[str] = set()
    deduped: list[dict] = []
    for session in sessions:
        identity = _session_identity(session)
        if identity and identity in seen:
            continue
        if identity:
            seen.add(identity)
        deduped.append(session)
    return deduped


def _apply_pending_attempt_cap(
    sessions: list[dict], attempts: dict, *, limit: int = MAX_PENDING_ATTEMPTS
) -> tuple[list[dict], dict, int]:
    """Keep pending sessions fair: drop one that never finishes after N tries."""

    surviving: list[dict] = []
    updated: dict[str, int] = {}
    dropped = 0
    for session in sessions:
        identity = _session_identity(session)
        if not identity:
            continue
        seen = int(attempts.get(identity) or 0) + 1
        if seen > limit:
            dropped += 1
            continue
        updated[identity] = seen
        surviving.append(session)
    return surviving, updated, dropped


def _resolve_pending_sessions(
    store,
    pending_ids: list[str],
    *,
    project: str,
    provider: str,
    embedding_profile: str = "",
    representation: str = "session_v1",
    dead_letter_lookup=None,
    ready_content_lookup=None,
    allow_repair: bool = True,
) -> list[dict]:
    """Re-select previously chosen sessions whose projection is still unfinished.

    Selection and completion are separate steps, so a pending id can describe a
    session that a later run already projected, one that is now policy-blocked,
    or one that genuinely still needs work. Re-evaluating each id keeps completed
    work out of the queue while preserving failed/interrupted work for retry. A
    transient evaluation error keeps the id pending instead of dropping it.
    """
    if not pending_ids:
        return []
    still_pending: list[dict] = []
    for position, session_id_hash in enumerate(pending_ids, 1):
        _emit_selection_progress(position, len(pending_ids))
        try:
            needs_projection, session = _evaluate_session_change(
                store,
                session_id_hash,
                project=project,
                provider=provider,
                embedding_profile=embedding_profile,
                representation=representation,
                dead_letter_lookup=dead_letter_lookup,
                ready_content_lookup=ready_content_lookup,
                allow_repair=allow_repair,
            )
        except ProjectionDeadLetterLookupError:
            raise
        except Exception:  # noqa: BLE001 - a read failure must not discard pending work
            still_pending.append({"session_id_hash": session_id_hash})
            continue
        if needs_projection and session is not None:
            still_pending.append(session)
    return still_pending



def _pending_state_session_ids(
    store,
    *,
    limit: int,
    project: str,
    provider: str,
    ready_content_lookup,
    exhausted: dict,
    shard_index: int = 0,
    shard_count: int = 1,
) -> list[str]:
    """Find state-pending sessions whose CouchDB chunks lack a PG ready row.

    Incremental selection only visits the checkpoint and the change feed, so a
    projection_state document that stayed pending across a completed full walk
    is never revisited. This bounded sweep closes that gap without a DB DSN.
    """
    from .document_model import SourceDocType

    selector = {"projection_status": "pending"}
    if project:
        selector["project"] = project
    if provider:
        selector["provider"] = provider
    # Bound the sweep. The previous ``limit=0`` sharded path materialised every
    # pending projection_state once per shard (three full scans on the measured
    # deployment). A bounded pass inspects at most ``limit * shard_count``
    # states; the sweep is a gap-filler behind the checkpoint/change-feed
    # selection, so it must not dominate a cycle.
    scan_limit = 0
    if limit > 0:
        scan_limit = int(limit) * (max(1, int(shard_count)) if shard_count > 1 else 1)
    states = store.iter_by_type(
        SourceDocType.PROJECTION_STATE,
        fields=["_id", "session_id_hash", "project", "provider", "active_content_hash", "backend_receipts"],
        selector=selector,
        limit=scan_limit,
        page_size=256,
    )
    selected: list[str] = []
    scanned = 0
    chunked = 0
    # A session-scoped existence probe must never reach Mango without a
    # session-leading index: the by_type index post-filters session_id_hash
    # after walking every chunk and bundle (see the child scans in
    # source_revision), so an unindexed probe is one full-corpus walk per
    # pending state and can outrun the whole job deadline. On an HTTP store
    # without that index the sweep leaves the state to the per-session
    # resolver instead of scanning the corpus.
    from .source_revision import _session_first_index

    session_index = _session_first_index(store)
    http_store = bool(getattr(store, "base_url", ""))
    for state in states:
        sid = str(state.get("session_id_hash") or "")
        if not sid.startswith("sha256:") or sid in exhausted:
            continue
        if not _session_in_shard(sid, shard_index, shard_count):
            continue
        scanned += 1
        _emit_selection_progress(scanned, 0)
        if session_index:
            chunk_docs = store.find_by_type(
                SourceDocType.CONVERSATION_CHUNK,
                fields=["session_id_hash"],
                selector={"session_id_hash": sid},
                limit=1,
                use_index=session_index,
                allow_fallback=False,
            )
        elif http_store:
            chunk_docs = [state]
        else:
            chunk_docs = store.find_by_type(
                SourceDocType.CONVERSATION_CHUNK,
                fields=["session_id_hash"],
                selector={"session_id_hash": sid},
                limit=1,
            )
        if not chunk_docs:
            continue
        chunked += 1
        active_hash = str(state.get("active_content_hash") or "")
        chunk_id = _receipt_chunk_id(state)
        if not active_hash:
            continue
        try:
            exists = bool(
                ready_content_lookup(
                    session_id_hash=sid,
                    project=project or str(state.get("project") or ""),
                    provider=provider or str(state.get("provider") or ""),
                    content_hash=active_hash,
                    chunk_id=chunk_id,
                )
            )
        except SelectionBudgetExceeded:
            raise
        except Exception:
            continue
        if exists:
            continue
        selected.append(sid)
        if limit > 0 and len(selected) >= limit:
            break
    print(
        f"[selection] pending_state_sweep scanned={scanned} chunked={chunked} "
        f"missing_pg={len(selected)}",
        file=sys.stderr,
    )
    return selected
def _select_sessions_for_cycle(
    store,
    *,
    limit: int,
    project: str,
    provider: str,
    backend: str,
    mode: str,
    embedding_profile: str = "",
    representation: str = "session_v1",
    dead_letter_lookup=None,
    persist: bool = True,
    ready_content_lookup=None,
    shard_index: int = 0,
    shard_count: int = 1,
) -> list[dict]:
    """Checkpoint-aware selection: incremental when possible, full walk otherwise.

    Two acknowledgement rules keep unprocessed work durable:

    * ``pending_session_ids`` carries every chosen-but-not-yet-verified session
      forward, because advancing the change-feed watermark past a selection is
      otherwise an acknowledgement of work that has not happened yet.
    * a full walk stopped by ``limit`` sets ``full_walk_in_progress`` instead of
      storing the database-wide sequence, so untouched sessions are re-scanned
      on the next cycle instead of being hidden behind an incremental feed.
    """

    global _selection_budget
    _selection_budget = _begin_selection_budget()
    normalized = (mode or "auto").strip().lower()
    if normalized not in {"auto", "incremental", "full"}:
        normalized = "auto"
    path = _selection_checkpoint_path(shard_index, shard_count)
    checkpoint = _read_selection_checkpoint(path)
    if representation not in {"session_v1", "segment_v1"}:
        raise ValueError("unsupported session-memory representation")
    last_seq = str(checkpoint.get("last_seq") or "")
    full_walk_pending = bool(checkpoint.get("full_walk_in_progress"))
    # A changed projection configuration invalidates every earlier slice
    # decision, so the walk restarts from the first slice and a fresh
    # sequence instead of resuming behind the old configuration's cursor.
    walk_config_mismatch = False
    if str(checkpoint.get("embedding_profile") or "") != str(embedding_profile or ""):
        full_walk_pending = True
        walk_config_mismatch = True
    checkpoint_representation = str(checkpoint.get("representation") or "session_v1")
    if checkpoint_representation != representation:
        full_walk_pending = True
        walk_config_mismatch = True
    pending_ids = [
        sid for sid in _pending_session_ids(checkpoint)
        if _session_in_shard(sid, shard_index, shard_count)
    ]
    if backend == "postgres_pgvector" and checkpoint.get("pg_input_policy_version") != PG_INPUT_POLICY_VERSION:
        from .document_model import SourceDocType, projection_state_doc_id
        # Re-evaluate only failures whose input policy changed: terminal attempts
        # written under an older policy, plus historical PG DataError receipts.
        # A full scan would also activate unrelated, never-projected sources.
        stale_terminal = store.find_by_type(
            SourceDocType.PROJECTION_STATE,
            fields=["_id", "session_id_hash"],
            selector={
                "terminal_failure_policy_version": {"$lt": PG_INPUT_POLICY_VERSION},
                "terminal_failure_reason": {"$in": sorted(TERMINAL_INPUT_REASONS)},
            },
        )
        failures = store.find_by_type(
            SourceDocType.PROJECTION_STATE,
            fields=["_id", "session_id_hash"],
            selector={"backend_receipts.postgres_pgvector.failure_reason": "DataError"},
        )

        def _valid_projection_ids(rows: list[dict]) -> list[str]:
            return [
                str(row["session_id_hash"])
                for row in rows
                if row.get("session_id_hash")
                and row.get("_id") == projection_state_doc_id(str(row["session_id_hash"]))
            ]

        pending_ids = list(dict.fromkeys([
            *pending_ids,
            *_valid_projection_ids(stale_terminal),
            *_valid_projection_ids(failures),
        ]))

    exhausted_before_sweep = dict(checkpoint.get("exhausted_session_ids") or {})
    if (
        backend == "postgres_pgvector"
        and ready_content_lookup is not None
        and normalized != "full"
    ):
        sweep_limit = limit if limit > 0 else 0
        swept = _pending_state_session_ids(
            store,
            limit=sweep_limit,
            project=project,
            provider=provider,
            ready_content_lookup=ready_content_lookup,
            exhausted=exhausted_before_sweep,
            shard_index=shard_index,
            shard_count=shard_count,
        )
        pending_ids = list(dict.fromkeys([*pending_ids, *swept]))
    # A changed exhausted session the release rotation did not reach is
    # re-scheduled here instead of being lost when the change feed advances.
    # Only a verified source-hash change refreshes its attempt budget: a
    # coverage-manifest-only change must not reset the retry limit.
    pending_attempts = dict(checkpoint.get("pending_session_attempts") or {})
    exhausted = dict(checkpoint.get("exhausted_session_ids") or {})
    next_deferred_release: list[str] = []
    deferred_release = [
        sid
        for sid in _deferred_release_session_ids(checkpoint)
        if _session_in_shard(sid, shard_index, shard_count)
    ]
    rescheduled: list[str] = []
    carried: list[str] = []
    tail: list[str] = []
    verification_started = time.monotonic()
    for position, identity in enumerate(deferred_release):
        if time.monotonic() - verification_started >= _DEFERRED_RELEASE_BUDGET_SECONDS:
            tail = deferred_release[position:]
            break
        recorded = exhausted.get(identity)
        if recorded is None:
            # Already released by the rotation: it only needs re-selection.
            rescheduled.append(identity)
            continue
        readable, current_hash = _pointer_identity(store, identity)
        if not readable:
            carried.append(identity)
            continue
        if not current_hash:
            try:
                current_hash, capped = _recorded_source_hash(
                    store,
                    identity,
                    max_rows=_DEFERRED_RELEASE_MAX_ROWS,
                    report_capped=True,
                )
            except SelectionBudgetExceeded:
                tail = deferred_release[position:]
                break
            if capped:
                # The fallback state hash is not a source-change proof:
                # keep the suppression and retry next cycle without touching
                # the retry limit.
                carried.append(identity)
                continue
        if current_hash and current_hash != recorded:
            exhausted.pop(identity, None)
            pending_attempts.pop(identity, None)
            rescheduled.append(identity)
    # Rotate the queue: whatever the budget did not reach goes first next
    # cycle, so a slow head cannot starve the tail forever.
    next_deferred_release = tail + carried + next_deferred_release
    pending_ids = list(dict.fromkeys([*pending_ids, *rescheduled]))
    pending_sessions = _resolve_pending_sessions(
        store,
        pending_ids,
        project=project,
        provider=provider,
        embedding_profile=embedding_profile,
        representation=representation,
        dead_letter_lookup=dead_letter_lookup,
        ready_content_lookup=ready_content_lookup,
        allow_repair=persist,
    )
    if exhausted:
        release_cursor, released, capped_release_cursor = _release_changed_exhausted(
            store,
            exhausted,
            pending_attempts,
            after=str(checkpoint.get("exhausted_release_cursor") or ""),
            capped_after=str(checkpoint.get("capped_release_cursor") or ""),
            remaining_seconds=(
                _selection_budget.remaining() if _selection_budget else 0.0
            ),
        )
    else:
        release_cursor, released, capped_release_cursor = "", [], ""
    # A released identity has no pending work left, so re-schedule it next
    # cycle or a full walk that already passed its slice would never see it.
    next_deferred_release = list(
        dict.fromkeys([*next_deferred_release, *released])
    )
    attempts_before = dict(pending_attempts)
    capped_candidates = {
        _session_identity(session) for session in pending_sessions
    } - {""}
    pending_sessions, pending_attempts, dropped_pending = _apply_pending_attempt_cap(
        pending_sessions, pending_attempts
    )
    if dropped_pending:
        print(
            f"[selection] pending_attempts_exhausted dropped={dropped_pending}",
            file=sys.stderr,
        )
    # Only a session that actually hit the cap is re-recorded. Re-recording an
    # already exhausted identity the rotation did not reach would overwrite the
    # failure-time hash with the current one, so the next release check would
    # compare equal and suppress it forever.
    exhausted_identities = capped_candidates - {
        _session_identity(session) for session in pending_sessions
    }
    for identity in exhausted_identities:
        _, pointer_hash = _pointer_identity(store, identity)
        exhausted[identity] = pointer_hash or _recorded_source_hash(store, identity)
        pending_attempts[identity] = MAX_PENDING_ATTEMPTS
    for identity in exhausted:
        pending_attempts.setdefault(
            identity, int(attempts_before.get(identity) or MAX_PENDING_ATTEMPTS)
        )
    if limit <= 0:
        processed_pending = pending_sessions
        fresh_limit: int | None = None  # unlimited
    else:
        processed_pending = pending_sessions[:limit]
        fresh_limit = max(0, limit - len(processed_pending))
    remaining_pending = pending_sessions[len(processed_pending):]

    sessions: list[dict] | None = None
    next_seq = last_seq
    next_full_walk_pending = full_walk_pending
    budget_paused = False
    walk_budget_checked = False
    # A cycle that does not scan the walk must not erase its cursor: the
    # pending-preserved path reruns later with the same checkpoint fields.
    resume_prefix = str(
        checkpoint.get("full_walk_sub_resume")
        or checkpoint.get("full_walk_resume")
        or ""
    )
    resume_start_seq = str(checkpoint.get("full_walk_start_seq") or "")
    try:
        walk_stall = int(checkpoint.get("full_walk_stall") or 0)
    except (TypeError, ValueError):
        walk_stall = 0
    if walk_config_mismatch:
        # The cursor was produced under another profile/representation. If a
        # pending-filled cap skips the walk this cycle, the checkpoint would
        # otherwise store the old cursor together with the new configuration
        # and the next walk would skip the slices before it.
        resume_prefix = ""
        resume_start_seq = ""
        walk_stall = 0

    if normalized != "full" and last_seq and not full_walk_pending and fresh_limit != 0:
        try:
            fresh, new_checkpoint, changed_count = _select_sessions_incremental(
                store,
                checkpoint=checkpoint,
                limit=fresh_limit or 0,
                project=project,
                provider=provider,
                backend=backend,
                embedding_profile=embedding_profile,
                representation=representation,
                dead_letter_lookup=dead_letter_lookup,
                ready_content_lookup=ready_content_lookup,
                shard_index=shard_index,
                shard_count=shard_count,
                allow_repair=persist,
            )
        except SelectionBudgetExceeded:
            # The budget is a hard stop: never fall back to the full walk,
            # which would restart the O(corpus) scans the budget just cut.
            raise
        except ProjectionDeadLetterLookupError:
            raise
        except Exception as exc:  # noqa: BLE001 - fail-safe fallback to the full walk
            print(
                f"[selection] incremental fallback ({type(exc).__name__})",
                file=sys.stderr,
            )
        else:
            postponed = sorted(
                {
                    _session_identity(session)
                    for session in fresh
                    if _session_identity(session) in exhausted
                }
            )
            fresh = [
                session
                for session in fresh
                if _session_identity(session) not in exhausted
            ]
            next_deferred_release = list(
                dict.fromkeys([*next_deferred_release, *postponed])
            )
            sessions = _dedupe_sessions(processed_pending + fresh)
            next_seq = str(new_checkpoint.get("last_seq") or last_seq)
            next_full_walk_pending = False
            print(
                f"[selection] mode=incremental changed={changed_count} "
                f"selected={len(fresh)} pending_recovered={len(processed_pending)}",
                file=sys.stderr,
            )

    if sessions is None and fresh_limit == 0:
        # Pending work already fills this run's cap: leave the change-feed
        # watermark and any in-progress full walk exactly where they were.
        sessions = processed_pending
        print(
            f"[selection] mode=pending-preserved selected={len(sessions)} "
            f"pending_recovered={len(processed_pending)}",
            file=sys.stderr,
        )
    elif sessions is None:
        sequence_before = ""
        try:
            sequence_before = str(store.read_change_sequence())
        except Exception:  # noqa: BLE001 - checkpoint is best-effort observability
            sequence_before = ""
        walk_limit = 0 if fresh_limit is None else fresh_limit
        if not getattr(store, "base_url", ""):
            # Local stores finish a pass within any realistic budget; keep the
            # single-pass behavior and its exact counters.
            fresh = _select_sessions_needing_projection(
                store,
                limit=walk_limit,
                project=project,
                provider=provider,
                backend=backend,
                embedding_profile=embedding_profile,
                representation=representation,
                dead_letter_lookup=dead_letter_lookup,
                ready_content_lookup=ready_content_lookup,
                shard_index=shard_index,
                shard_count=shard_count,
                excluded_session_ids=frozenset(exhausted),
                allow_repair=persist,
            )
            sessions = _dedupe_sessions(processed_pending + fresh)
            capped = fresh_limit is not None and fresh_limit > 0 and len(fresh) >= fresh_limit
            next_full_walk_pending = capped
            next_seq = "" if capped else sequence_before
            if not capped:
                resume_prefix = ""
                resume_start_seq = ""
            print(
                f"[selection] mode=full selected={len(fresh)} "
                f"pending_recovered={len(processed_pending)} capped={str(capped).lower()}",
                file=sys.stderr,
            )
        else:
            # Remote corpus: walk one id-prefix slice at a time and checkpoint
            # the cursor, so a budget stop is a resume point, not a failed job.
            stored_resume = str(
                checkpoint.get("full_walk_sub_resume")
                or checkpoint.get("full_walk_resume")
                or ""
            )
            stored_start = str(checkpoint.get("full_walk_start_seq") or "")
            if walk_config_mismatch:
                stored_resume = ""
                stored_start = ""
            elif stored_resume and not stored_start:
                # No proof of where the walk began: restarting is the only way
                # to avoid missing changes to slices examined while paused.
                stored_resume = ""
            walk_start_seq = stored_start or sequence_before
            slice_prefix = stored_resume or _FULL_WALK_SLICE_START
            collected: list[dict] = []
            walk_completed = False
            while True:
                # An empty slice emits no progress, so check the deadline here:
                # slices already collected are then still checkpointed.
                try:
                    _check_selection_budget()
                except SelectionBudgetExceeded:
                    _emit_selection_budget_pause()
                    budget_paused = True
                    break
                remaining = (
                    0 if fresh_limit is None else max(0, walk_limit - len(collected))
                )
                if fresh_limit is not None and remaining == 0:
                    break
                try:
                    fresh = _select_sessions_needing_projection(
                        store,
                        limit=remaining,
                        project=project,
                        provider=provider,
                        backend=backend,
                        embedding_profile=embedding_profile,
                        representation=representation,
                        dead_letter_lookup=dead_letter_lookup,
                        ready_content_lookup=ready_content_lookup,
                        shard_index=shard_index,
                        shard_count=shard_count,
                        excluded_session_ids=frozenset(exhausted),
                        allow_repair=persist,
                        id_prefix=slice_prefix,
                    )
                except SelectionBudgetExceeded:
                    _emit_selection_budget_pause()
                    budget_paused = True
                    break
                collected.extend(fresh)
                if fresh_limit is not None and len(collected) >= fresh_limit:
                    # The cap may have cut this slice: redo it next cycle
                    # instead of claiming its tail was examined.
                    break
                next_prefix = _next_walk_slice(slice_prefix)
                if not next_prefix:
                    walk_completed = True
                    break
                slice_prefix = next_prefix
                # The stalled slice was completed: a later budget stop is a
                # different slice and must not inherit its stall count.
                walk_stall = 0
            if walk_completed:
                # The deadline may pass exactly on the final slice; keep the
                # walk pausable so its cursor is checkpointed before the
                # final budget re-check would raise.
                try:
                    _check_selection_budget()
                except SelectionBudgetExceeded:
                    walk_completed = False
                    _emit_selection_budget_pause()
                    budget_paused = True
            # The walk branch checked the budget at every slice boundary and
            # again right after the loop; the remaining final re-check would
            # only turn a deadline that expired in between into a failure
            # without a checkpoint.
            walk_budget_checked = True
            if not walk_completed:
                if budget_paused and not collected:
                    walk_stall += 1
                    if (
                        walk_stall >= _FULL_WALK_STALL_DESCEND_AFTER
                        and len(slice_prefix) + 2 <= _FULL_WALK_MAX_SLICE_DEPTH
                    ):
                        # The slice did not fit in a whole budget twice in a
                        # row: split it instead of rescanning its head forever.
                        resume_prefix = slice_prefix + "00"
                        walk_stall = 0
                    else:
                        resume_prefix = slice_prefix
                else:
                    resume_prefix = slice_prefix
                    walk_stall = 0
                resume_start_seq = walk_start_seq
            else:
                resume_prefix = ""
                resume_start_seq = ""
                walk_stall = 0
            sessions = _dedupe_sessions(processed_pending + collected)
            next_full_walk_pending = not walk_completed
            next_seq = (
                ""
                if not walk_completed
                else (walk_start_seq or sequence_before)
            )
            print(
                f"[selection] mode=full selected={len(collected)} "
                f"pending_recovered={len(processed_pending)} "
                f"resume={resume_prefix or 'done'} "
                f"completed={str(walk_completed).lower()}",
                file=sys.stderr,
            )

    # Progress events are throttled, so the last emit can lag the last session:
    # re-check before acknowledging anything. An exhausted budget must not
    # persist a partial checkpoint or start projection. A budget stop already
    # checkpointed its walk cursor, so it continues instead of failing.
    if not budget_paused and not walk_budget_checked:
        _check_selection_budget()

    sessions = [
        session for session in sessions
        if _session_in_shard(_session_identity(session), shard_index, shard_count)
    ]
    # Pending debt can be larger than this run's cap: keep every still-unfinished
    # id, including ids that were not reached because pending work filled the cap.
    durable_pending = _session_identity_many(remaining_pending) + _session_identity_many(sessions)
    if persist:
        try:
            _write_selection_checkpoint(
                path,
                next_seq,
                pending_session_ids=durable_pending,
                full_walk_in_progress=next_full_walk_pending,
                full_walk_resume=resume_prefix,
                full_walk_start_seq=resume_start_seq,
                full_walk_stall=walk_stall,
                embedding_profile=embedding_profile,
                representation=representation,
                pending_attempts={
                    key: value
                    for key, value in pending_attempts.items()
                    if key in set(durable_pending) or key in exhausted
                },
                exhausted_session_ids=exhausted,
                exhausted_release_cursor=release_cursor,
                capped_release_cursor=capped_release_cursor,
                deferred_release_session_ids=next_deferred_release,
            )
        except OSError:
            pass
    return sessions


def _session_identity_many(sessions: list[dict]) -> list[str]:
    return [identity for identity in (_session_identity(s) for s in sessions) if identity]


def _scope_selector(*, project: str, provider: str) -> dict[str, str]:
    selector = {}
    if project:
        selector["project"] = project
    if provider:
        selector["provider"] = provider
    return selector


def _iter_by_type(
    store, doc_type: str, *, fields: list[str], selector: dict,
    page_size: int = 10000, sort: list | None = None,
):
    iterator = getattr(store, "iter_by_type", None)
    if callable(iterator):
        return iterator(
            doc_type, fields=fields, selector=selector, page_size=page_size, sort=sort
        )
    try:
        return iter(
            store.find_by_type(
                doc_type, fields=fields, selector=selector, page_size=page_size, sort=sort
            )
        )
    except TypeError as exc:
        if "unexpected keyword argument" not in str(exc):
            raise
        docs = store.find_by_type(doc_type, fields=fields)
        return (
            doc
            for doc in docs
            if all(doc.get(key) == value for key, value in selector.items())
        )




def _persist_post_projection_pending(session_reports: list[dict], shard_index: int = 0, shard_count: int = 1) -> None:
    """Drop successfully projected sessions from pending immediately.

    Failures and unfinished sessions stay pending; exhausted identities remain
    suppressed. This keeps the next cycle from reselecting completed work.
    """
    path = _selection_checkpoint_path(shard_index, shard_count)
    checkpoint = _read_selection_checkpoint(path)
    settled = {
        str(row.get("session_id_hash") or "")
        for row in session_reports
        if str(row.get("status") or "") in {"projected", "terminal_skipped"}
    }
    terminal = {
        str(row.get("session_id_hash") or ""): str(row.get("source_hash") or "")
        for row in session_reports
        if str(row.get("status") or "") == "terminal_skipped"
    }
    pending = [sid for sid in _pending_session_ids(checkpoint) if sid not in settled]
    pending_set = set(pending)
    # Exhausted suppression is independent of pending membership: selection
    # already removed exhausted ids from pending, so filtering on pending_set
    # would delete the record (and its counter) in the same cycle. Only a
    # session settled by this run leaves the exhausted set; release of the
    # rest is delegated to the source-change check in selection.
    exhausted = {
        key: value
        for key, value in (checkpoint.get("exhausted_session_ids") or {}).items()
        if key not in settled
    }
    attempts = {
        key: value
        for key, value in (checkpoint.get("pending_session_attempts") or {}).items()
        if key in pending_set or key in exhausted
    }
    # Record the source identity the terminal decision was made against, not
    # a sentinel: selection releases an exhausted identity only when the
    # current identity actually differs, and a sentinel differs immediately.
    exhausted.update({sid: source_hash for sid, source_hash in terminal.items() if sid})
    try:
        _write_selection_checkpoint(
            path,
            str(checkpoint.get("last_seq") or ""),
            pending_session_ids=pending,
            full_walk_in_progress=bool(checkpoint.get("full_walk_in_progress")),
            full_walk_resume=str(
                checkpoint.get("full_walk_sub_resume")
                or checkpoint.get("full_walk_resume")
                or ""
            ),
            full_walk_start_seq=str(checkpoint.get("full_walk_start_seq") or ""),
            full_walk_stall=int(checkpoint.get("full_walk_stall") or 0),
            embedding_profile=str(checkpoint.get("embedding_profile") or ""),
            representation=str(checkpoint.get("representation") or "session_v1"),
            pending_attempts=attempts,
            exhausted_session_ids=exhausted,
            exhausted_release_cursor=(
                str(checkpoint.get("exhausted_release_cursor") or "")
                if exhausted
                else ""
            ),
            capped_release_cursor=(
                str(checkpoint.get("capped_release_cursor") or "")
                if exhausted
                else ""
            ),
            deferred_release_session_ids=[
                sid
                for sid in _deferred_release_session_ids(checkpoint)
                if sid not in settled
            ],
        )
    except OSError:
        pass


def main(argv: list[str] | None = None) -> int:
    global _selection_budget
    parser = argparse.ArgumentParser(
        prog="neuron-knowledge couchdb-session-memory-build",
        description="Build CouchDB->session-memory live pipeline.",
    )
    parser.add_argument("--dry-run", action="store_true", help="Report selection counts; no RetiredIndexBridge writes.")
    parser.add_argument("--limit", type=int, default=0, help="Maximum sessions to process (0 = unlimited).")
    parser.add_argument("--project", default="", help="Scope selection to this project (empty = all).")
    parser.add_argument("--provider", default="", help="Scope selection to this provider (empty = all).")
    parser.add_argument(
        "--shard-index",
        default=os.environ.get("SESSION_MEMORY_BUILD_SHARD_INDEX", "0"),
        help="Zero-based shard index (default 0; env SESSION_MEMORY_BUILD_SHARD_INDEX).",
    )
    parser.add_argument(
        "--shard-count",
        default=os.environ.get("SESSION_MEMORY_BUILD_SHARD_COUNT", "1"),
        help="Number of build shards (default 1 = no sharding; env SESSION_MEMORY_BUILD_SHARD_COUNT).",
    )
    parser.add_argument("--approval", default="", help="Path to live-approval JSON (required for non-dry-run).")
    parser.add_argument("--dataset-name", default="session-memory", help="Projection dataset name (default: session-memory).")
    parser.add_argument(
        "--session-id-hash",
        action="append",
        default=[],
        dest="session_id_hashes",
        help="Project only this session_id_hash (sha256:<hex>, repeatable; event-driven path). Skips checkpoint selection and never writes the checkpoint.",
    )
    parser.add_argument(
        "--expected-target-digest",
        default="",
        help="Optional sha256:<64hex> digest of the canonical sorted explicit target set; fail closed on drift.",
    )
    parser.add_argument(
        "--redact-session-ids",
        action="store_true",
        help="Redact per-session identifiers in the JSON report to hash prefixes.",
    )

    args = parser.parse_args(argv)
    try:
        shard_index, shard_count = _shard_config(args.shard_index, args.shard_count)
    except ValueError:
        print(
            json.dumps(
                {
                    "error": "invalid_shard_config",
                    "reason": "--shard-index/--shard-count must satisfy 0 <= index < count and count >= 1",
                },
                sort_keys=True,
            )
        )
        return 2

    # Reconstruct the effective argv for approval matching.
    effective_argv = list(sys.argv[1:] if argv is None else argv)

    # --- Approval gate (fail-closed) ----------------------------------------
    if not args.dry_run:
        from ..session_memory.native_memory_sync_approval import (
            ApprovalError,
            validate_memory_enqueue_approval,
        )

        try:
            validate_memory_enqueue_approval(
                args.approval or None,
                operation=BUILD_CLI_OPERATION,
                command_argv=effective_argv,
            )
        except ApprovalError as exc:
            print(
                json.dumps(
                    {
                        "schema_version": BUILD_CLI_SCHEMA_VERSION,
                        "error": "approval_rejected",
                        "reason": str(exc),
                        "dry_run": False,
                        "selected": 0,
                        "projected": 0,
                        "failed": 0,
                        "skipped": 0,
                    },
                    sort_keys=True,
                )
            )
            return 2

    # --- Store connection ----------------------------------------------------
    couchdb_url = os.environ.get("COUCHDB_URL", "")
    couchdb_user = os.environ.get("COUCHDB_USER", "")
    couchdb_password = os.environ.get("COUCHDB_PASSWORD", "")
    couchdb_db = os.environ.get("COUCHDB_DB", "transcript_source")

    if not couchdb_url:
        print(
            json.dumps(
                {
                    "schema_version": BUILD_CLI_SCHEMA_VERSION,
                    "error": "env_missing",
                    "reason": "COUCHDB_URL is required",
                    "dry_run": args.dry_run,
                    "selected": 0,
                    "projected": 0,
                    "failed": 0,
                    "skipped": 0,
                },
                sort_keys=True,
            )
        )
        return 2

    from .couchdb_http_store import CouchDBHttpSourceStore

    auth_header = _build_auth_header(couchdb_user, couchdb_password) if couchdb_user else ""
    store = CouchDBHttpSourceStore(
        base_url=couchdb_url,
        db=couchdb_db,
        auth_header=auth_header,
    )

    # --- Backend Resolution -------------------------------------------------
    backend = os.environ.get("SESSION_MEMORY_PROJECTION_BACKEND", "postgres_pgvector").strip().lower()
    representation = (
        os.environ.get("SESSION_MEMORY_REPRESENTATION", "session_v1").strip().lower()
        or "session_v1"
    )
    embedding_profile = ""
    if backend == "postgres_pgvector":
        try:
            from ..rag_ingress.pg_backfill import validated_pg_embedding_profile
            from ..rag_ingress.embedding_provider import resolve_embedding_config

            cfg = resolve_embedding_config(os.environ)
            embedding_profile = validated_pg_embedding_profile(
                SimpleNamespace(model=cfg["model"], size=cfg["dim"])
            )
        except (ValueError, KeyError, TypeError):
            embedding_profile = ""

    dead_letter_lookup = None
    if backend == "postgres_pgvector":
        try:
            dead_letter_lookup = _build_pg_dead_letter_lookup(os.environ)
        except Exception:
            print(
                json.dumps(
                    {
                        "schema_version": BUILD_CLI_SCHEMA_VERSION,
                        "error": "dead_letter_lookup_unavailable",
                        "reason": "local dead-letter lookup could not be constructed",
                        "dry_run": bool(args.dry_run),
                        "selected": 0,
                        "projected": 0,
                        "failed": 0,
                        "skipped": 0,
                    },
                    sort_keys=True,
                )
            )
            return 2

    ready_content_lookup = None
    if dead_letter_lookup is not None and hasattr(
        dead_letter_lookup, "find_ready_chunk_by_identity"
    ):
        ready_content_lookup = _build_ready_content_lookup(
            dead_letter_lookup, embedding_profile
        )

    # --- Session selection --------------------------------------------------
    # A single start marker lets the checker distinguish an instrumented image
    # from one that predates progress events; it is not a repeated heartbeat.
    emit_progress("selection", 0, 0)
    explicit_session_ids = _explicit_session_ids(args.session_id_hashes)
    embedding_cycle_cap_enabled = _embedding_cycle_cap_enabled(os.environ)
    embedding_budget = None
    effective_limit = args.limit
    if (
        embedding_cycle_cap_enabled
        and backend == "postgres_pgvector"
        and not args.dry_run
        and not explicit_session_ids
    ):
        cycle_chunks, per_session_chunks = _embedding_cycle_budget(os.environ)
        embedding_budget = dict(cycle_chunks=cycle_chunks, per_session_chunks=per_session_chunks)
        session_limit = max(1, cycle_chunks // per_session_chunks)
        effective_limit = min(args.limit, session_limit) if args.limit > 0 else session_limit
    if explicit_session_ids is None:
        print(
            json.dumps(
                {
                    "schema_version": BUILD_CLI_SCHEMA_VERSION,
                    "error": "invalid_session_id_hash",
                    "reason": "--session-id-hash must be a sha256:<64-hex> session_id_hash",
                    "dry_run": bool(args.dry_run),
                    "selected": 0,
                    "projected": 0,
                    "failed": 0,
                    "skipped": 0,
                    "sessions": [],
                },
                sort_keys=True,
            )
        )
        return 2

    target_set_digest = ""
    expected_target_digest_match = None
    if explicit_session_ids:
        target_set_digest = _explicit_target_set_digest(explicit_session_ids)
        if args.expected_target_digest:
            expected_target_digest_match = (
                _valid_sha256_digest(args.expected_target_digest)
                and args.expected_target_digest == target_set_digest
            )
            if not expected_target_digest_match:
                print(
                    json.dumps(
                        {
                            "schema_version": BUILD_CLI_SCHEMA_VERSION,
                            "error": "target_digest_mismatch",
                            "reason": "explicit target set does not match --expected-target-digest",
                            "dry_run": bool(args.dry_run),
                            "selected": 0,
                            "projected": 0,
                            "failed": 0,
                            "skipped": 0,
                            "sessions": [],
                            "target_set_digest": target_set_digest,
                            "expected_target_digest_match": False,
                        },
                        sort_keys=True,
                    )
                )
                return 2
    elif args.expected_target_digest:
        print(
            json.dumps(
                {
                    "schema_version": BUILD_CLI_SCHEMA_VERSION,
                    "error": "target_digest_requires_explicit_targets",
                    "dry_run": bool(args.dry_run),
                    "selected": 0,
                    "projected": 0,
                    "failed": 0,
                    "skipped": 0,
                    "sessions": [],
                },
                sort_keys=True,
            )
        )
        return 2

    explicit_preflight = None
    try:
        if explicit_session_ids:
            # Event-driven path: the caller already knows which sessions changed.
            # The selection checkpoint is neither read nor written here; the
            # regular cycle stays its single writer.
            sessions = [{"session_id_hash": value} for value in explicit_session_ids]
        else:
            sessions = _select_sessions_for_cycle(
                store,
                limit=effective_limit,
                project=str(args.project or ""),
                provider=str(args.provider or ""),
                backend=backend,
                mode=os.environ.get("SESSION_MEMORY_SELECTION_MODE", "auto"),
                embedding_profile=embedding_profile,
                representation=representation,
                dead_letter_lookup=dead_letter_lookup,
                persist=not args.dry_run,
                ready_content_lookup=ready_content_lookup,
                shard_index=shard_index,
                shard_count=shard_count,
            )
    except SelectionBudgetExceeded as exc:
        budget = _selection_budget
        emit_progress(
            "selection",
            budget.done if budget else 0,
            budget.total if budget else 0,
            reason_code=SelectionBudgetExceeded.reason_code,
        )
        print(
            json.dumps(
                {
                    "schema_version": BUILD_CLI_SCHEMA_VERSION,
                    "error": "selection_budget_exhausted",
                    "reason": str(exc),
                    "dry_run": bool(args.dry_run),
                    "selected": 0,
                    "projected": 0,
                    "failed": 0,
                    "skipped": 0,
                    "sessions": [],
                },
                sort_keys=True,
            )
        )
        return 3
    except ProjectionDeadLetterLookupError as exc:
        print(
            json.dumps(
                {
                    "schema_version": BUILD_CLI_SCHEMA_VERSION,
                    "error": "dead_letter_lookup_unavailable",
                    "reason": str(exc),
                    "dry_run": bool(args.dry_run),
                    "selected": 0,
                    "projected": 0,
                    "failed": 0,
                    "skipped": 0,
                },
                sort_keys=True,
            )
        )
        return 2
    finally:
        _close_if_supported(dead_letter_lookup)
        # A walk pause leaves the budget exhausted on purpose; projection work
        # is bounded by the PG embedding cycle cap, not by selection time, so
        # the budget must not leak into the probes that follow.
        _selection_budget = None

    enforce_explicit_preflight = bool(explicit_session_ids) and (
        bool(args.dry_run) or bool(args.expected_target_digest)
    )
    if enforce_explicit_preflight:
        try:
            explicit_preflight = _explicit_target_preflight(store, explicit_session_ids)
        except Exception:
            print(
                json.dumps(
                    {
                        "schema_version": BUILD_CLI_SCHEMA_VERSION,
                        "error": "explicit_target_preflight_unavailable",
                        "dry_run": bool(args.dry_run),
                        "selected": 0,
                        "projected": 0,
                        "failed": 0,
                        "skipped": 0,
                        "sessions": [],
                        "target_set_digest": target_set_digest,
                        "expected_target_digest_match": expected_target_digest_match,
                    },
                    sort_keys=True,
                )
            )
            return 2
        if not explicit_preflight.get("source_ready"):
            failure = {
                "schema_version": BUILD_CLI_SCHEMA_VERSION,
                "dry_run": bool(args.dry_run),
                "selected": len(sessions),
                "projected": 0,
                "failed": 0,
                "skipped": 0,
                "sessions": [],
                "target_set_digest": target_set_digest,
                "expected_target_digest_match": expected_target_digest_match,
                "explicit_target_preflight": explicit_preflight,
                "execution_atomicity": EXPLICIT_TARGET_ATOMICITY,
            }
            failure["error"] = "explicit_target_preflight_failed"
            failure["reason"] = "one or more explicit targets lack visible source documents"
            print(json.dumps(failure, sort_keys=True))
            return 2

    selected_count = len(sessions)
    if not args.dry_run:
        emit_progress("selection", selected_count, selected_count)

    if args.dry_run:
        report = {
            "schema_version": BUILD_CLI_SCHEMA_VERSION,
            "dry_run": True,
            "selected": selected_count,
            "projected": 0,
            "failed": 0,
            "skipped": 0,
        }
        if enforce_explicit_preflight:
            report.update(
                {
                    "target_set_digest": target_set_digest,
                    "expected_target_digest_match": expected_target_digest_match,
                    "explicit_target_preflight": explicit_preflight,
                    "execution_atomicity": EXPLICIT_TARGET_ATOMICITY,
                }
            )
        print(json.dumps(report, sort_keys=True))
        return 0

    # --- Projector construction (live run only) ------------------------------
    from .session_memory_materializer import materialize_and_project
    from .source_revision import (
        SourceRevisionCurrentnessLimitError,
        SourceRevisionResolutionError,
    )
    # Fail-closed: 오타 등으로 알 수 없는 backend가 들어오면 조용히 fallback하지 않고
    # 명시적으로 거부한다.
    if backend != "postgres_pgvector":
        print(
            json.dumps(
                {
                    "schema_version": BUILD_CLI_SCHEMA_VERSION,
                    "error": "env_invalid",
                    "reason": (
                        "SESSION_MEMORY_PROJECTION_BACKEND는 'postgres_pgvector'여야 한다"
                    ),
                    "dry_run": False,
                    "selected": 0,
                    "projected": 0,
                    "failed": 0,
                    "skipped": 0,
                },
                sort_keys=True,
            )
        )
        return 2
    if backend == "postgres_pgvector":
        try:
            projector = _build_pg_projector(os.environ)
        except Exception:
            print(json.dumps({
                "schema_version": BUILD_CLI_SCHEMA_VERSION,
                "error": "pg_projector_unavailable",
                "dry_run": False, "selected": selected_count,
                "projected": 0, "failed": 0, "skipped": 0,
            }, sort_keys=True))
            return 2
        if projector is None:
            print(
                json.dumps(
                    {
                        "schema_version": BUILD_CLI_SCHEMA_VERSION,
                        "error": "env_missing",
                        "reason": "PGVECTOR_DSN is required for the postgres_pgvector projection backend",
                        "dry_run": False,
                        "selected": selected_count,
                        "projected": 0,
                        "failed": 0,
                        "skipped": 0,
                    },
                    sort_keys=True,
                )
            )
            return 2
        projector_profile = str(getattr(projector, "embedding_profile", "") or "")
        if projector_profile and projector_profile != embedding_profile:
            _close_if_supported(projector)
            print(
                json.dumps(
                    {
                        "schema_version": BUILD_CLI_SCHEMA_VERSION,
                        "error": "embedding_profile_mismatch",
                        "reason": "PG projector embedding profile does not match the resolved active profile",
                        "dry_run": False,
                        "selected": selected_count,
                        "projected": 0,
                        "failed": 0,
                        "skipped": 0,
                    },
                    sort_keys=True,
                )
            )
            return 2
        if (
            embedding_cycle_cap_enabled
            and selected_count <= 1
            and (explicit_session_ids or str(args.project or ""))
        ):
            exempt = getattr(projector, "exempt_from_cycle_budget", None)
            if callable(exempt):
                exempt()
    projected = 0
    failed = 0
    skipped = 0
    skipped_inconsistent = 0
    identity_conflicts_auto_resolved = 0
    segments_total = 0
    segments_reused = 0
    segments_embedded = 0
    terminal_skipped = 0
    terminal_audit_written = 0
    terminal_reason_counts: dict[str, int] = {}
    excluded_document_counts: dict[str, int] = {}
    session_reports: list[dict] = []

    try:
        for index, session in enumerate(sessions):
            session_id_hash = str(session.get("session_id_hash") or "")
            if not session_id_hash:
                skipped += 1
                continue
            failure_reason = ""
            attempt_known, attempt_source_hash = _attempt_source_hash(
                store, session_id_hash
            )
            try:
                if hasattr(projector, "last_local_identity_resolution"):
                    projector.last_local_identity_resolution = ""
                    projector.last_local_identity_bypassed_rows = 0
                result = materialize_and_project(
                    session_id_hash=session_id_hash,
                    store=store,
                    projector=projector,
                    backend=backend,
                    progress_callback=emit_progress,
                )
                projection = result.get("projection") or {}
                for reason, count in (result.get("excluded_document_counts") or {}).items():
                    excluded_document_counts[reason] = (
                        excluded_document_counts.get(reason, 0) + int(count)
                    )
                status = str(projection.get("status") or "")
                reason = _safe_reason_code(projection.get("reason"))
                if reason in TERMINAL_INPUT_REASONS and (
                    status == "failed" or not result.get("fully_materialized")
                ):
                    terminal_skipped += 1
                    terminal_reason_counts[reason] = terminal_reason_counts.get(reason, 0) + 1
                    outcome = "terminal_skipped"
                    failure_reason = reason
                    if reason == INCONSISTENT_HERMES_PROJECT_SCOPE:
                        skipped_inconsistent += 1
                    if _record_terminal_input_skip(
                        session_id_hash=session_id_hash,
                        provider=str(projection.get("provider") or session.get("provider") or ""),
                        project=str(projection.get("project") or session.get("project") or ""),
                        reason=reason,
                        source_hash_present=bool(projection.get("source_hash")),
                    ):
                        terminal_audit_written += 1
                elif status == "projected":
                    projected += 1
                    outcome = "projected"
                elif status == "pending" or not result.get("fully_materialized"):
                    skipped += 1
                    outcome = "pending"
                    # Carry the reason so downstream (stream_report) can tell a
                    # verified durable deferred embedding enqueue
                    # (embedding_chunks_pending: chunks already stored, the
                    # embedding consumer owns the rest) from unverified
                    # deferrals that enqueued nothing
                    # (embedding_chunks_pending_unverified: cache lock
                    # contention / budget; materialization_loss: the
                    # projector never ran). Only the former is progress.
                    failure_reason = reason
                else:
                    failed += 1
                    outcome = "failed"
                    failure_reason = reason
                session_reports.append(
                    {"session_id_hash": session_id_hash, "status": outcome, "error_class": failure_reason}
                )
            except SourceRevisionCurrentnessLimitError as exc:
                # A read-budget limit is retryable, so the session has to stay
                # pending: keep it on the ordinary failure lane instead of
                # settling it as a terminal input.
                failed += 1
                failure_reason = _safe_reason_code(type(exc).__name__)
                session_reports.append(
                    {
                        "session_id_hash": session_id_hash,
                        "status": "failed",
                        "error_class": type(exc).__name__,
                    }
                )
            except SourceRevisionResolutionError as exc:
                # An unresolvable active source revision is a contract outcome
                # for this revision, not a transport fault: retrying the same
                # revision cannot succeed. Treat it like the other terminal
                # input reasons: audit it, count it as terminal_skipped (so the
                # cycle exits 0), and let _persist_post_projection_pending
                # settle it into the exhausted set so selection leaves it out
                # until its source changes.
                reason = _safe_reason_code(
                    getattr(exc, "reason_code", "") or type(exc).__name__
                )
                # A concurrent ingest can activate a successor while this
                # revision fails. Compare identities read the same way before
                # and after the attempt: a projection_state hash is not
                # evidence of a revision change because it can lag the active
                # pointer. An unreadable identity is not proof of stability,
                # so it stays retryable instead of terminal.
                observed_known, observed_hash = _attempt_source_hash(
                    store, session_id_hash
                )
                if (
                    not attempt_known
                    or not observed_known
                    or (observed_hash and observed_hash != attempt_source_hash)
                ):
                    failure_reason = reason
                    if explicit_session_ids:
                        # The watch ACKs exit-0 runs and explicit builds have
                        # no checkpoint to hand off to: keep it retryable so
                        # the moved identity is redelivered (NAK), not lost.
                        failed += 1
                        row_status = "failed"
                    else:
                        skipped += 1
                        row_status = "pending"
                    session_reports.append(
                        {
                            "session_id_hash": session_id_hash,
                            "status": row_status,
                            "error_class": reason,
                        }
                    )
                else:
                    terminal_skipped += 1
                    terminal_reason_counts[reason] = (
                        terminal_reason_counts.get(reason, 0) + 1
                    )
                    failure_reason = reason
                    # Record the identity this attempt started from, the same
                    # one the exhaustion release check compares against.
                    recorded_source_hash = attempt_source_hash
                    if _record_terminal_input_skip(
                        session_id_hash=session_id_hash,
                        provider=str(session.get("provider") or ""),
                        project=str(session.get("project") or ""),
                        reason=reason,
                        source_hash_present=bool(recorded_source_hash),
                    ):
                        terminal_audit_written += 1
                    session_reports.append(
                        {
                            "session_id_hash": session_id_hash,
                            "status": "terminal_skipped",
                            "error_class": reason,
                            "source_hash": recorded_source_hash,
                        }
                    )
            except Exception as exc:
                failed += 1
                failure_reason = _safe_reason_code(type(exc).__name__)
                session_reports.append(
                    {
                        "session_id_hash": session_id_hash,
                        "status": "failed",
                        "error_class": type(exc).__name__,
                    }
                )
            if (
                str(getattr(projector, "last_local_identity_resolution", "") or "")
                == "new_local_v1_over_unverifiable_legacy"
            ):
                identity_conflicts_auto_resolved += 1
            segments_total += int(getattr(projector, "last_segments_total", 0) or 0)
            segments_reused += int(getattr(projector, "last_segments_reused", 0) or 0)
            segments_embedded += int(getattr(projector, "last_segments_embedded", 0) or 0)
            emit_progress("projection", index + 1, selected_count, reason_code=failure_reason)
    finally:
        _close_if_supported(projector)
    if terminal_reason_counts:
        print(
            json.dumps(
                {
                    "event": "terminal_input_skip_summary",
                    "terminal_skipped": terminal_skipped,
                    "reason_counts": dict(sorted(terminal_reason_counts.items())),
                },
                sort_keys=True,
                separators=(",", ":"),
            ),
            file=sys.stderr,
        )

    if (
        embedding_cycle_cap_enabled
        and selected_count == 1
        and projected == 0
        and terminal_skipped == 0
        and failed == 0
        and (explicit_session_ids or str(args.project or ""))
    ):
        failed = 1
        failure_reason = "single_session_not_projected"
        for row in session_reports:
            row.update(status="failed", error_class=failure_reason)
    output_session_reports = session_reports
    if args.redact_session_ids:
        output_session_reports = []
        for row in session_reports:
            redacted = dict(row)
            session_id_hash = str(redacted.pop("session_id_hash", "") or "")
            hex_part = (
                session_id_hash.split(":", 1)[1]
                if session_id_hash.startswith("sha256:")
                else ""
            )
            redacted["session_id_hash_prefix"] = hex_part[:10]
            output_session_reports.append(redacted)
    report = {
        "schema_version": BUILD_CLI_SCHEMA_VERSION,
        "dry_run": False,
        "selected": selected_count,
        "projected": projected,
        "failed": failed,
        "skipped": skipped,
        "skipped_inconsistent": skipped_inconsistent,
        "terminal_skipped": terminal_skipped,
        "terminal_audit_written": terminal_audit_written,
        "terminal_skipped_reason_counts": dict(sorted(terminal_reason_counts.items())),
        "excluded_document_counts": dict(sorted(excluded_document_counts.items())),
        "identity_conflicts_auto_resolved": identity_conflicts_auto_resolved,
        "segments_total": segments_total,
        "segments_reused": segments_reused,
        "segments_embedded": segments_embedded,
        "sessions": output_session_reports,
    }
    if enforce_explicit_preflight:
        report.update(
            {
                "target_set_digest": target_set_digest,
                "expected_target_digest_match": expected_target_digest_match,
                "explicit_target_preflight": explicit_preflight,
                "execution_atomicity": EXPLICIT_TARGET_ATOMICITY,
            }
        )
    if embedding_cycle_cap_enabled:
        report["embedding_cycle_limit"] = (
            embedding_budget["cycle_chunks"] if embedding_budget else 0
        )
        report["embedding_capped"] = bool(
            embedding_budget and effective_limit < args.limit
        )
    print(json.dumps(report, sort_keys=True))
    if not args.dry_run and not explicit_session_ids:
        _persist_post_projection_pending(session_reports, shard_index, shard_count)
    return 0 if failed == 0 else 1


def _explicit_target_set_digest(session_ids: list[str]) -> str:
    """Digest the canonical target set, independent of caller ordering.

    The preimage is the digest schema line followed by each canonical
    ``sha256:<lowercase hex>`` session hash in sorted order, one per line.
    It binds an approved batch without printing or persisting the raw target
    identifiers in the receipt.
    """

    preimage = "\n".join(
        [EXPLICIT_TARGET_DIGEST_SCHEMA, *sorted(set(session_ids)), ""]
    )
    return "sha256:" + hashlib.sha256(preimage.encode("utf-8")).hexdigest()


def _valid_sha256_digest(value: str) -> bool:
    return bool(re.fullmatch(r"sha256:[0-9a-f]{64}", str(value or "")))


def _explicit_target_preflight(store, session_ids: list[str]) -> dict:
    """Read-only source-presence summary for an explicit target batch.

    This is deliberately aggregated: target hashes stay in argv/internal state,
    while the CLI receipt exposes only counts. A target is source-ready when a
    transcript-session source document and at least one conversation chunk are
    visible for its session hash. Coverage/projection presence is reported as
    evidence but does not weaken that minimum source gate.
    """

    from .document_model import SourceDocType

    counts = {
        "target_count": len(session_ids),
        "transcript_session_present_count": 0,
        "conversation_chunk_present_count": 0,
        "coverage_manifest_present_count": 0,
        "projection_state_present_count": 0,
        "source_ready_count": 0,
    }
    for session_id_hash in session_ids:
        documents = store.find_by_session(
            session_id_hash=session_id_hash,
            fields=["doc_type"],
        )
        has_session = any(
            str(doc.get("doc_type") or "") == SourceDocType.TRANSCRIPT_SESSION
            for doc in documents
        )
        has_chunk = any(
            str(doc.get("doc_type") or "") == SourceDocType.CONVERSATION_CHUNK
            for doc in documents
        )
        has_coverage = any(
            str(doc.get("doc_type") or "") == SourceDocType.COVERAGE_MANIFEST
            for doc in documents
        )
        has_projection_state = any(
            str(doc.get("doc_type") or "") == SourceDocType.PROJECTION_STATE
            for doc in documents
        )
        counts["transcript_session_present_count"] += int(has_session)
        counts["conversation_chunk_present_count"] += int(has_chunk)
        counts["coverage_manifest_present_count"] += int(has_coverage)
        counts["projection_state_present_count"] += int(has_projection_state)
        counts["source_ready_count"] += int(has_session and has_chunk)
    counts["source_ready"] = counts["source_ready_count"] == counts["target_count"]
    return counts


def _explicit_session_ids(values) -> list[str] | None:
    """Normalise ``--session-id-hash`` values to the stored ``sha256:<lowercase hex>``
    form (a bare 64-hex digest is accepted); None when any value is malformed."""
    from ..session_memory.change_events import normalize_session_id_hash

    ordered: list[str] = []
    for raw in values or ():
        for part in str(raw or "").split(","):
            if not part.strip():
                continue
            value = normalize_session_id_hash(part)
            if value is None:
                return None
            if value not in ordered:
                ordered.append(value)
    return ordered


def _close_if_supported(resource) -> None:
    closer = getattr(resource, "close", None)
    if not callable(closer):
        return
    try:
        closer()
    except Exception:
        return


def _build_pg_dead_letter_lookup(environ):
    dsn = (
        environ.get("NEURON_LBRAIN_PGVECTOR_DSN", "")
        or environ.get("LLM_BRAIN_PGVECTOR_DSN", "")
        or environ.get("NEURON_LEDGER_PG_DSN", "")
    )
    if not dsn:
        return None
    from ..postgres_store.pgvector_store import PgVectorStore

    return PgVectorStore(
        dsn=dsn,
        pgvector_version=environ.get("LLM_BRAIN_PGVECTOR_VERSION", "0.8.0"),
    )



def _embedding_cycle_cap_enabled(environ) -> bool:
    """Cap logic is opt-in; the legacy path remains the default."""
    return str(environ.get("PG_EMBEDDING_CYCLE_CAP_ENABLED", "")).strip().lower() in {
        "1", "true", "yes", "on",
    }


DEFAULT_EMBEDDING_CYCLE_CHUNKS = 512
DEFAULT_EMBEDDING_SESSION_CHUNKS = 16
MAX_EMBEDDING_CYCLE_CHUNKS = 1000


def _embedding_cycle_budget(environ):
    """Conservative per-run embedding budget shared by full and incremental modes."""
    try:
        cycle = int(environ.get("PG_EMBEDDING_CHUNKS_PER_CYCLE",
                                str(DEFAULT_EMBEDDING_CYCLE_CHUNKS)))
        session = int(environ.get("PG_EMBEDDING_CHUNKS_PER_SESSION",
                                  str(DEFAULT_EMBEDDING_SESSION_CHUNKS)))
    except (TypeError, ValueError):
        raise ValueError("invalid_pg_embedding_budget") from None
    if cycle < 1 or session < 1:
        raise ValueError("invalid_pg_embedding_budget")
    return min(cycle, MAX_EMBEDDING_CYCLE_CHUNKS), session

def _build_pg_projector(environ):
    dsn = (
        environ.get("NEURON_LBRAIN_PGVECTOR_DSN", "")
        or environ.get("LLM_BRAIN_PGVECTOR_DSN", "")
        or environ.get("NEURON_LEDGER_PG_DSN", "")
    )
    if not dsn:
        return None
    import inspect
    from ..rag_ingress.pg_backfill import PgSessionMemoryProjector
    from ..postgres_store.pgvector_store import PgVectorStore
    from ..rag_ingress.embedding_provider import build_openai_embedding_provider, resolve_embedding_config
    from ..rag_ingress.pg_embedding_chunks import BoundedPgEmbedding

    store = PgVectorStore(dsn=dsn, pgvector_version=environ.get("LLM_BRAIN_PGVECTOR_VERSION", "0.8.0"))
    try:
        params = inspect.signature(build_openai_embedding_provider).parameters
    except (TypeError, ValueError):
        params = {}
    if "progress_callback" in params or any(
        p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values()
    ):
        provider = build_openai_embedding_provider(environ=environ, progress_callback=emit_progress)
    else:
        provider = build_openai_embedding_provider(environ=environ)
    try:
        chunks = BoundedPgEmbedding(
            provider,
            cache_path=environ.get("PG_EMBEDDING_CHUNK_CACHE", "/app/state/pg-embedding-chunks.sqlite3"),
            endpoint_scope=str(resolve_embedding_config(environ)["base_url"]),
            cycle_budget=int(environ.get("PG_EMBEDDING_CHUNKS_PER_CYCLE", "192")),
            session_budget=int(environ.get("PG_EMBEDDING_CHUNKS_PER_SESSION", "64")),
        )
        return PgSessionMemoryProjector(
            store=store,
            embed_provider=provider,
            chunk_embedder=chunks,
            representation=str(environ.get("SESSION_MEMORY_REPRESENTATION") or "session_v1"),
            segment_max_bytes=int(environ.get("SESSION_MEMORY_SEGMENT_MAX_BYTES", "4096")),
        )
    except Exception:
        _close_if_supported(provider)
        raise


if __name__ == "__main__":
    raise SystemExit(main())
