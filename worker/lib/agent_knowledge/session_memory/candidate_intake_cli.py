"""Proposal-only candidate intake for the LBrain work-memory product.

This module connects the existing PostgreSQL session-memory artifact surface to
the existing envelope miner and the existing Brain Steward proposal writer. It
creates no new approval path:

- candidates are written through ``BrainStewardService.candidate_create`` and
  therefore land in the review queue only (``needs_review`` / ``candidate``);
- accepted/current authority is never written here;
- the legacy RetiredIndexBridge mining path and the auto-accept autopilot loop
  are not used.

Cost safety is the default. The runner performs no model call and no write
unless a source of session chunks is actually available and the caller has
opted in with ``--enable``. ``--dry-run`` stops before any model call.

Multi-project scheduler runs are partial-failure tolerant by default: one
project's failure stays in that project's report while the run exit code
reflects only total project failure or a global runtime failure. Retryable
project failures receive one bounded additional attempt by default.

Repeat state is a durable checkpoint file that retains every successfully
processed source revision per project; it is not a rolling cache. It never mutates the existing
source projection cursor and never marks a failed candidate as a completed
projection.
"""

from __future__ import annotations

import argparse
import copy
import hashlib
import json
import os
import tempfile
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping, Sequence

import psycopg

from ..project_scope import infer_project_scope_kind
from .batch_miner import DEFAULT_MAX_CALL_CHARS

DEFAULT_BATCH_CANDIDATES = 5
DEFAULT_MAX_CANDIDATES_PER_CHUNK = 5
DEFAULT_MAX_CHUNKS_PER_RUN = 100
DEFAULT_REVISION_LIMIT = 64
DEFAULT_CHECKPOINT_VERSION = 1
DEFAULT_PROJECT_RETRIES = 1
MAX_PROJECT_RETRIES = 3
MAX_REPORT_PROJECT_DIGESTS = 32
_PROJECT_SUCCESS_STATUSES = frozenset({"completed", "no_source"})
_RETRYABLE_PROJECT_FAILURE_STATUSES = frozenset({"mining_failed"})
_PROPOSAL_ONLY_NOTE = (
    "candidate intake writes review-queue proposals only; accepted authority is unchanged"
)
_AUTO_EXCLUDED_PROJECT_PREFIXES = ("unknown-", "unresolved-", "rh-")
_AUTO_EXCLUDED_PROJECT_PARTS = ("probe", "worktree")
_GENERIC_PROJECT_NAMES = {
    "default",
    "tmp",
    "config",
    "workspace",
    "projects",
    "new project",
    "cli project",
    "[redacted_path]",
    "unknown",
    "unscoped",
    "none",
    "null",
    "lbrain-temporal-canary",
}


class CandidateIntakeConfigError(ValueError):
    """Raised when the intake is asked to run without the required inputs."""


def project_exclusion_reason(project: str) -> str:
    """Return the public-safe auto-exclusion class for a discovered project label."""

    value = str(project or "")
    normalized = value.strip().lower()
    if not normalized:
        return "empty"
    if normalized.startswith(_AUTO_EXCLUDED_PROJECT_PREFIXES):
        return "unknown_or_unresolved"
    if any(part in normalized for part in _AUTO_EXCLUDED_PROJECT_PARTS):
        return "probe_or_worktree"
    if value.startswith(("-", ".")) or "/" in value or "\\" in value:
        return "path_like"
    if normalized in _GENERIC_PROJECT_NAMES:
        return "generic"
    return ""


def _project_digest(project: str) -> str:
    return "sha256:" + hashlib.sha256(str(project).encode("utf-8")).hexdigest()


def normalize_project_allowlist(values: Iterable[str] | None) -> tuple[str, ...]:
    """Normalize repeated CLI/env allowlist values without exposing raw labels."""

    normalized: list[str] = []
    for value in values or ():
        for item in str(value or "").split(","):
            project = item.strip()
            if project and project not in normalized:
                normalized.append(project)
    return tuple(normalized)


def load_project_allowlist_file(path: str) -> tuple[str, ...]:
    """Load an explicit JSON project allowlist used with dynamic discovery."""

    if not path:
        return ()
    try:
        with open(path, encoding="utf-8") as handle:
            payload = json.load(handle)
    except (OSError, ValueError) as exc:
        raise CandidateIntakeConfigError("project policy file is missing or invalid") from exc
    if not isinstance(payload, Mapping) or not isinstance(payload.get("allowlist_projects"), list):
        raise CandidateIntakeConfigError("project policy requires allowlist_projects")
    if any(not isinstance(item, str) or not item.strip() for item in payload["allowlist_projects"]):
        raise CandidateIntakeConfigError("project policy allowlist entries must be nonempty strings")
    return normalize_project_allowlist(payload["allowlist_projects"])


def resolve_project_allowlist(
    cli_values: Iterable[str] | None,
    *,
    env_value: str = "",
    policy_file: str = "",
) -> tuple[str, ...]:
    """Combine CLI, environment, and policy-file allowlists in deterministic order."""

    return normalize_project_allowlist(
        [
            *(cli_values or ()),
            env_value,
            *load_project_allowlist_file(policy_file),
        ]
    )


def select_discovery_projects(
    projects: Sequence[str],
    *,
    allowlist: Sequence[str] = (),
    excluded: Sequence[str] = (),
) -> dict[str, Any]:
    """Select writable dynamic-discovery projects and return a public-safe report.

    Automatic hygiene exclusions always apply. When an allowlist is present the
    writable set is the intersection of active discovered projects and that
    allowlist; this prevents unreviewed active labels from becoming write scope.
    """

    allowset = set(allowlist or ())
    operator_excluded = {
        str(item or "").strip().lower() for item in (excluded or ()) if str(item or "").strip()
    }
    selected: list[str] = []
    excluded_reason_counts: dict[str, int] = {}
    excluded_digests: set[str] = set()
    for raw in projects:
        project = str(raw or "").strip()
        reason = project_exclusion_reason(project)
        if not reason and project.lower() in operator_excluded:
            reason = "operator_excluded"
        if reason:
            excluded_reason_counts[reason] = excluded_reason_counts.get(reason, 0) + 1
            excluded_digests.add(_project_digest(project))
            continue
        if allowset and project not in allowset:
            excluded_reason_counts["not_allowlisted"] = excluded_reason_counts.get("not_allowlisted", 0) + 1
            excluded_digests.add(_project_digest(project))
            continue
        if project not in selected:
            selected.append(project)
    scope_rank = {"repo": 0, "multi_repo": 1, "agent_ops": 2, "unscoped": 3}
    selected.sort(key=lambda item: scope_rank.get(infer_project_scope_kind(item), 0))
    digests = sorted(excluded_digests)
    return {
        "mode": "allowlist_with_discovery" if allowset else "discovery_auto_exclude",
        "discovered_count": len(projects),
        "selected_count": len(selected),
        "excluded_count": len(projects) - len(selected),
        "excluded_reason_counts": dict(sorted(excluded_reason_counts.items())),
        "excluded_project_digests": digests[:MAX_REPORT_PROJECT_DIGESTS],
        "excluded_project_digest_truncated_count": max(0, len(digests) - MAX_REPORT_PROJECT_DIGESTS),
        "allowlisted_missing_count": len(allowset - set(selected)) if allowset else 0,
        "projects": selected,
    }


@dataclass(frozen=True)
class CandidateIntakeSettings:
    """Bounded, explicit settings for one intake run."""

    project: str
    batch_candidates: int = DEFAULT_BATCH_CANDIDATES
    max_chunks_per_run: int = DEFAULT_MAX_CHUNKS_PER_RUN
    max_candidates_per_chunk: int = DEFAULT_MAX_CANDIDATES_PER_CHUNK
    max_call_chars: int = DEFAULT_MAX_CALL_CHARS
    enable_proposals: bool = False
    checkpoint_path: str = ""
    refresh_watermark: str = ""
    auto_accept_work_items: bool = False
    proposal_write_retries: int = 0

    def __post_init__(self) -> None:
        if not str(self.project or "").strip():
            raise CandidateIntakeConfigError("project is required")
        if not 1 <= int(self.batch_candidates) <= 100:
            raise CandidateIntakeConfigError("batch_candidates must be within 1..100")
        if not 1 <= int(self.max_candidates_per_chunk) <= 100:
            raise CandidateIntakeConfigError("max_candidates_per_chunk must be within 1..100")
        if not 1 <= int(self.max_chunks_per_run) <= 1000:
            raise CandidateIntakeConfigError("max_chunks_per_run must be within 1..1000")
        if int(self.max_call_chars) < 1:
            raise CandidateIntakeConfigError("max_call_chars must be positive")
        if not 0 <= int(self.proposal_write_retries) <= MAX_PROJECT_RETRIES:
            raise CandidateIntakeConfigError("proposal_write_retries must be within 0..3")


@dataclass(frozen=True)
class CandidateIntakeReport:
    """Deterministic, redaction-safe report of one intake run."""

    project: str
    status: str
    dry_run: bool
    enabled: bool
    examined_chunks: int = 0
    proposed_count: int = 0
    duplicate_count: int = 0
    skipped_count: int = 0
    error_code: str = ""
    remaining_chunks: int = 0
    auto_accepted_count: int = 0
    auto_accept_failed_count: int = 0
    auto_accept_error_classes: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "schema_version": "llm_brain_candidate_intake.v1",
            "project": self.project,
            "status": self.status,
            "dry_run": self.dry_run,
            "proposals_enabled": self.enabled,
            "examined_chunks": self.examined_chunks,
            "proposed_count": self.proposed_count,
            "duplicate_count": self.duplicate_count,
            "skipped_count": self.skipped_count,
            "error_code": self.error_code,
            "remaining_chunks": self.remaining_chunks,
            "proposal_only": self.auto_accepted_count == 0,
            "authoritative_memory_changed": self.auto_accepted_count > 0,
            "auto_accept_failed_count": self.auto_accept_failed_count,
            "note": _PROPOSAL_ONLY_NOTE,
        }
        if self.auto_accepted_count > 0:
            payload["auto_accepted_count"] = self.auto_accepted_count
        if self.auto_accept_error_classes:
            payload["auto_accept_error_classes"] = list(self.auto_accept_error_classes)
        return payload


def _hash_text(value: str) -> str:
    import hashlib

    return hashlib.sha256(str(value or "").encode("utf-8")).hexdigest()


def _unique_json_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON field")
        result[key] = value
    return result


def load_checkpoint(path: str) -> dict[str, Any]:
    """Read the durable checkpoint; an absent file is an empty checkpoint."""
    if not path:
        return {"version": DEFAULT_CHECKPOINT_VERSION, "projects": {}}
    checkpoint_file = Path(path).expanduser().resolve()
    if not checkpoint_file.exists():
        return {"version": DEFAULT_CHECKPOINT_VERSION, "projects": {}}
    try:
        raw = json.loads(checkpoint_file.read_text(encoding="utf-8"), object_pairs_hook=_unique_json_object)
        if not isinstance(raw, Mapping) or not isinstance(raw.get("projects"), Mapping):
            raise ValueError("invalid checkpoint structure")
        version = raw.get("version")
        if type(version) is not int or version != DEFAULT_CHECKPOINT_VERSION:
            raise ValueError("unsupported checkpoint version")
        for state in raw["projects"].values():
            if not isinstance(state, Mapping):
                raise ValueError("invalid checkpoint project")
            _revision_history(state)
            _source_history(state)
    except (OSError, TypeError, ValueError) as exc:
        # Resetting unreadable history can silently re-run paid model work.
        raise CandidateIntakeConfigError("checkpoint unreadable or invalid") from exc
    return {"version": version, "projects": copy.deepcopy(dict(raw["projects"]))}


@contextmanager
def _checkpoint_lock(path: str, suffix: str):
    """Hold a stable sidecar inode, never the atomically replaced data inode."""
    import fcntl

    target = Path(path).expanduser().resolve()
    target.parent.mkdir(parents=True, exist_ok=True)
    lock = target.with_name(target.name + suffix)
    fd = os.open(lock, os.O_CREAT | os.O_RDWR, 0o600)
    try:
        os.fchmod(fd, 0o600)
        fcntl.flock(fd, fcntl.LOCK_EX)
        yield target
    finally:
        # Close releases the advisory lock even on failures. Do not unlink the
        # sidecar: another process may already be waiting on this same inode.
        os.close(fd)


def _revision_history(state: Mapping[str, Any]) -> list[str]:
    raw = state.get("revisions", [])
    if not isinstance(raw, list) or any(not isinstance(v, str) or not v for v in raw):
        raise ValueError("invalid checkpoint revisions")
    legacy = state.get("source_hash")
    if legacy is not None and (not isinstance(legacy, str) or not legacy):
        raise ValueError("invalid checkpoint legacy revision")
    return list(dict.fromkeys(([legacy] if legacy else []) + raw))


def _source_history(state: Mapping[str, Any]) -> dict[str, str]:
    from .memory_card import validate_content_hash
    raw = state.get("source_revisions", {})
    if not isinstance(raw, Mapping):
        raise ValueError("invalid checkpoint source history")
    result = {}
    for key, revision in raw.items():
        validate_content_hash(key, "source_key")
        validate_content_hash(revision)
        result[key] = revision
    return result


def _merge_checkpoints(current: Mapping[str, Any], incoming: Mapping[str, Any]) -> dict[str, Any]:
    merged = copy.deepcopy(dict(current))
    projects = merged.setdefault("projects", {})
    for project, update in (incoming.get("projects") or {}).items():
        if not isinstance(update, Mapping):
            raise CandidateIntakeConfigError("invalid checkpoint project")
        old = projects.get(project, {})
        combined = {**old, **copy.deepcopy(dict(update))}
        combined["revisions"] = list(dict.fromkeys(_revision_history(old) + _revision_history(update)))
        sources = _source_history(old)
        for key, revision in _source_history(update).items():
            if key in sources and sources[key] != revision:
                raise CandidateIntakeConfigError("conflicting checkpoint source identity")
            sources[key] = revision
        if sources or "source_revisions" in old or "source_revisions" in update:
            combined["source_revisions"] = sources
        combined.pop("source_hash", None)
        combined.pop("revision_limit", None)
        projects[str(project)] = combined
    merged["version"] = DEFAULT_CHECKPOINT_VERSION
    return merged


def save_checkpoint(path: str, checkpoint: Mapping[str, Any]) -> None:
    """Merge concurrent history, fsync, then replace using a private temp file."""
    if not path:
        return
    with _checkpoint_lock(path, ".write.lock") as target:
        merged = _merge_checkpoints(load_checkpoint(str(target)), checkpoint)
        payload = json.dumps(merged, ensure_ascii=True, sort_keys=True, separators=(",", ":"))
        fd, name = tempfile.mkstemp(prefix=target.name + ".", suffix=".tmp", dir=target.parent)
        temporary = Path(name)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as stream:
                stream.write(payload)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temporary, target)
            directory = os.open(target.parent, os.O_RDONLY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
        finally:
            temporary.unlink(missing_ok=True)


def checkpoint_source_hash(project: str) -> str:
    """Stable, non-reversible key for one processed source revision."""
    return "sha256:" + _hash_text(project)


def already_processed(checkpoint: Mapping[str, Any], *, project: str, source_hash: str, source_key: str | None = None) -> bool:
    """True only when this exact project+revision was recorded as processed."""
    state = (checkpoint.get("projects") or {}).get(project)
    if not isinstance(state, Mapping):
        return False
    if source_key is not None:
        return _source_history(state).get(source_key) == source_hash
    # Legacy inspection remains supported; execution uses exact source identity.
    return bool(source_hash) and str(source_hash) in _revision_history(state)


def record_processed(
    checkpoint: dict[str, Any], *, project: str, source_hash: str, watermark: str,
    source_key: str | None = None,
) -> dict[str, Any]:
    """Retain completed revisions as durable history, never evict for a run cap."""
    if not source_hash:
        raise CandidateIntakeConfigError("source revision is required")
    projects = copy.deepcopy(dict(checkpoint.get("projects") or {}))
    state = dict(projects.get(project) or {})
    revisions = _revision_history(state)
    if source_hash not in revisions:
        revisions.append(source_hash)
    state.pop("source_hash", None)
    state.pop("revision_limit", None)
    if source_key is not None:
        sources = _source_history(state)
        sources[source_key] = source_hash
        state["source_revisions"] = sources
    state.update(revisions=revisions, last_source_hash=source_hash, refresh_watermark=watermark)
    projects[project] = state
    checkpoint["projects"] = projects
    return checkpoint


def _chunk_field(chunk: Mapping[str, Any], key: str) -> str:
    metadata = chunk.get("metadata") if isinstance(chunk.get("metadata"), Mapping) else {}
    value = chunk.get(key)
    if value is None:
        value = metadata.get(key)
    return "" if value is None else str(value)


def iter_source_hashes(chunks: Iterable[Mapping[str, Any]]) -> list[str]:
    """Deterministic, deduplicated revision list from the chunk source."""
    hashes: list[str] = []
    for chunk in chunks:
        content_hash = str((chunk or {}).get("content_hash") or "")
        if content_hash and content_hash not in hashes:
            hashes.append(content_hash)
    return hashes


def run_candidate_intake(
    *,
    settings: CandidateIntakeSettings,
    chunks: Sequence[Mapping[str, Any]],
    completion_fn: Callable[[list[dict]], Any],
    steward: Any,
    dry_run: bool = False,
    checkpoint: Mapping[str, Any] | None = None,
) -> tuple[CandidateIntakeReport, dict[str, Any]]:
    """Mine candidates from bounded session chunks and store proposals only.

    Returns the report and the updated checkpoint. Writes happen only when
    proposals are enabled and this is not a dry run, so a caller can prove the
    exact behaviour without a model or database.
    """
    if settings.checkpoint_path and settings.enable_proposals and not dry_run:
        with _checkpoint_lock(settings.checkpoint_path, ".project-" + _hash_text(settings.project) + ".lock") as path:
            # A stale caller snapshot is never authority over the durable file.
            current = load_checkpoint(str(path))
            report, state = _run_candidate_intake(
                settings=settings, chunks=chunks, completion_fn=completion_fn,
                steward=steward, dry_run=False, checkpoint=current,
            )
            if report.status == "completed" and state != current:
                save_checkpoint(str(path), state)
            return report, state
    return _run_candidate_intake(
        settings=settings, chunks=chunks, completion_fn=completion_fn,
        steward=steward, dry_run=dry_run, checkpoint=checkpoint,
    )


def _run_candidate_intake(
    *, settings: CandidateIntakeSettings, chunks: Sequence[Mapping[str, Any]],
    completion_fn: Callable[[list[dict]], Any], steward: Any,
    dry_run: bool, checkpoint: Mapping[str, Any] | None,
) -> tuple[CandidateIntakeReport, dict[str, Any]]:
    state = copy.deepcopy(dict(checkpoint if checkpoint is not None else load_checkpoint(settings.checkpoint_path)))
    # ``batch_candidates`` is the per-call batch width, not a cap on how many
    # chunks one run may examine. The chunk cap is its own bound so a run of
    # 20 chunks still mines all 20 across four batches.
    source = list(chunks)
    cap = int(settings.max_chunks_per_run)
    watermark = settings.refresh_watermark or settings.project
    if not source:
        return CandidateIntakeReport(project=settings.project, status="no_source",
            dry_run=dry_run, enabled=settings.enable_proposals), state
    if dry_run or not settings.enable_proposals:
        return CandidateIntakeReport(project=settings.project,
            status="dry_run" if dry_run else "disabled", dry_run=dry_run,
            enabled=settings.enable_proposals, examined_chunks=min(len(source), cap)), state

    from .batch_miner import BatchedEnvelopeMiner, _batch_source_key
    from .llm_brain_miner import _validate_chunk_source

    unique: dict[str, Mapping[str, Any]] = {}
    try:
        for chunk in source:
            provenance = _validate_chunk_source(chunk, scope="project")
            if provenance["project"] != settings.project:
                raise ValueError("source project mismatch")
            unique.setdefault(_batch_source_key(chunk, scope="project"), chunk)
    except (ValueError, KeyError, TypeError):
        return CandidateIntakeReport(project=settings.project, status="invalid_source",
            dry_run=False, enabled=True, error_code="invalid_source_scope_or_revision"), state

    previous = (state.get("projects") or {}).get(settings.project, {})
    unattributed_legacy = set(_revision_history(previous)) - set(_source_history(previous).values())
    if any(_chunk_field(chunk, "content_hash") in unattributed_legacy for chunk in unique.values()):
        # A legacy hash alone cannot identify which of two equal-content sources
        # was processed. Do not guess a source association or silently re-mine.
        return CandidateIntakeReport(project=settings.project, status="checkpoint_upgrade_required",
            dry_run=False, enabled=True, error_code="checkpoint_source_identity_required"), state

    fresh_all = [chunk for key, chunk in unique.items() if not already_processed(
        state, project=settings.project, source_hash=_chunk_field(chunk, "content_hash"), source_key=key)]
    already_seen = len(source) - len(fresh_all)
    # Apply the work cap after removing processed inputs, so repeated once runs
    # can reach the tail of a source file rather than forever inspecting its head.
    fresh = fresh_all[:cap]
    bounded = fresh
    if not fresh:
        return CandidateIntakeReport(project=settings.project, status="completed",
            dry_run=False, enabled=True, duplicate_count=already_seen), state

    batch_size = max(1, min(int(settings.batch_candidates), 100))
    miner = BatchedEnvelopeMiner(
        completion_fn=completion_fn,
        scope="project",
        max_candidates=settings.max_candidates_per_chunk,
        batch_size=batch_size,
        max_call_chars=max(1, int(settings.max_call_chars or DEFAULT_MAX_CALL_CHARS)),
    )
    try:
        candidates, mining_report = miner.mine_batches(fresh, refresh_watermark=watermark)
    except Exception:
        # A model-side failure is reported, never counted as completed work.
        return (
            CandidateIntakeReport(
                project=settings.project,
                status="mining_failed",
                dry_run=False,
                enabled=True,
                error_code="model_call_failed",
                examined_chunks=len(bounded),
            ),
            state,
        )

    proposed = 0
    duplicates = 0
    auto_accepted = 0
    auto_accept_failed = 0
    auto_accept_error_classes: list[str] = []
    seen_ids: set[str] = set()
    processed_sources: set[str] = set()

    for candidate in candidates:
        memory_id = str(candidate.get("memory_id") or "")
        if not memory_id or memory_id in seen_ids:
            continue
        seen_ids.add(memory_id)
        outcome = None
        write_attempts = 1 + max(0, min(int(settings.proposal_write_retries), MAX_PROJECT_RETRIES))
        for attempt in range(write_attempts):
            try:
                outcome = steward.candidate_create(
                    source_span=candidate,
                    refresh_watermark=watermark,
                    mark_needs_review=True,
                    review_reason="session-memory candidate intake",
                    proposer="candidate-intake",
                )
                break
            except Exception as exc:
                if attempt == write_attempts - 1:
                    if isinstance(exc, (psycopg.OperationalError, psycopg.InterfaceError)):
                        raise
                    # Earlier successful proposals may exist, but never claim source
                    # completion when a proposal write is failed or uncertain.
                    return CandidateIntakeReport(
                        project=settings.project, status="proposal_failed", dry_run=False,
                        enabled=True, examined_chunks=len(bounded), proposed_count=proposed,
                        error_code="proposal_write_failed",
                        auto_accepted_count=auto_accepted,
                        auto_accept_failed_count=auto_accept_failed,
                        auto_accept_error_classes=tuple(auto_accept_error_classes),
                    ), state
        if isinstance(outcome, Mapping) and outcome.get("proposal_write_performed") is False:
            duplicates += 1
        else:
            proposed += 1
        if (
            settings.auto_accept_work_items
            and getattr(steward, "allow_auto_accept", False)
            and callable(getattr(steward, "candidate_autopilot_accept", None))
        ):
            proposal_memory_id = str(
                (outcome.get("memory_id") if isinstance(outcome, Mapping) else "")
                or ((outcome.get("proposal") or {}).get("memory_id") if isinstance(outcome, Mapping) else "")
                or ""
            )
            if proposal_memory_id:
                try:
                    accept_outcome = steward.candidate_autopilot_accept(
                        candidate_memory_id=proposal_memory_id,
                        decision_id=f"autopilot-{proposal_memory_id}",
                    )
                    if isinstance(accept_outcome, Mapping) and (
                        accept_outcome.get("canonical_write_performed") is True
                        or accept_outcome.get("committed") is True
                    ):
                        auto_accepted += 1
                except Exception as exc:
                    auto_accept_failed += 1
                    error_class = type(exc).__name__ or "Exception"
                    if error_class not in auto_accept_error_classes:
                        auto_accept_error_classes.append(error_class)

    # Repeat state is keyed on the chunk's own content hash, so one project has
    # many revisions and no chunk is ever skipped by a project-level key.
    for chunk in fresh:
        revision = _chunk_field(chunk, "content_hash")
        if not revision or already_processed(state, project=settings.project, source_hash=revision,
                source_key=_batch_source_key(chunk, scope="project")):
            continue
        processed_sources.add(_batch_source_key(chunk, scope="project"))
        record_processed(
            state, project=settings.project, source_hash=revision, watermark=watermark,
            source_key=_batch_source_key(chunk, scope="project"),
        )
    duplicates += already_seen + (len(fresh) - len(processed_sources))
    skipped = mining_report.chunk_count - len(candidates)

    report = CandidateIntakeReport(
        project=settings.project,
        status="completed",
        dry_run=False,
        enabled=True,
        examined_chunks=len(bounded),
        proposed_count=proposed,
        duplicate_count=duplicates,
        skipped_count=skipped,
        remaining_chunks=len(fresh_all) - len(fresh),
        auto_accepted_count=auto_accepted,
        auto_accept_failed_count=auto_accept_failed,
        auto_accept_error_classes=tuple(auto_accept_error_classes),
    )
    return report, state


def _run_project_intake_with_retries(
    *,
    settings: CandidateIntakeSettings,
    chunks: Sequence[Mapping[str, Any]],
    completion_fn: Callable[[list[dict]], Any],
    steward: Any,
    project_retries: int,
    chunk_budget: int | None = None,
) -> tuple[CandidateIntakeReport, dict[str, Any], int, int, bool]:
    """Run one project with a small, explicit retry budget.

    Mining failures happen before proposal writes and are the only project-level
    retry here; proposal writes use their own bounded in-place retry. ``chunk_budget``
    is a conservative upper-bound accounting input: another attempt is allowed only
    when repeating the reported examined chunks still fits the remaining budget.
    """

    retries_remaining = max(0, min(int(project_retries), MAX_PROJECT_RETRIES))
    attempts = 0
    consumed_chunk_budget = 0
    retry_budget_exhausted = False
    while True:
        report, state = run_candidate_intake(
            settings=settings,
            chunks=chunks,
            completion_fn=completion_fn,
            steward=steward,
            dry_run=False,
        )
        attempts += 1
        attempt_cost = max(0, int(report.examined_chunks))
        consumed_chunk_budget += attempt_cost
        if report.status not in _RETRYABLE_PROJECT_FAILURE_STATUSES or retries_remaining <= 0:
            return report, state, attempts, consumed_chunk_budget, retry_budget_exhausted
        retries_remaining -= 1
        if chunk_budget is not None:
            remaining_budget = max(0, int(chunk_budget) - consumed_chunk_budget)
            if attempt_cost > remaining_budget:
                retry_budget_exhausted = True
                return report, state, attempts, consumed_chunk_budget, retry_budget_exhausted


def _project_report_payload(
    report: CandidateIntakeReport,
    *,
    attempts: int,
    retry_budget_exhausted: bool = False,
) -> dict[str, Any]:
    payload = report.to_dict()
    if attempts > 1:
        payload["project_attempts"] = attempts
    if retry_budget_exhausted:
        payload["retry_budget_exhausted"] = True
    return payload


def _multi_project_exit_code(
    *,
    project_count: int,
    failed_project_count: int,
    global_error_count: int = 0,
    fail_on_partial_failure: bool = False,
) -> int:
    """Scheduler exit semantics: partial failure is not an execution failure."""

    if global_error_count > 0:
        return 1
    if failed_project_count == 0:
        return 0
    if fail_on_partial_failure:
        return 1
    return 1 if project_count > 0 and failed_project_count >= project_count else 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="pg-memory-propose",
        description="Proposal-only session-memory candidate intake for LBrain.",
    )
    parser.add_argument("--project", required=True, help="single project scope or 'all' for PG active projects")
    parser.add_argument(
        "--allowlist-project",
        action="append",
        default=[],
        help="project allowed for dynamic discovery writes; repeatable or comma-separated",
    )
    parser.add_argument(
        "--project-policy-file",
        default="",
        help="JSON policy file with allowlist_projects for dynamic discovery writes",
    )
    parser.add_argument(
        "--mode",
        choices=("dry-run", "once", "continuous"),
        default="dry-run",
        help="dry-run inspects without model calls; once runs one batch",
    )
    parser.add_argument(
        "--enable",
        action="store_true",
        help="allow proposal writes; without it nothing is written",
    )
    parser.add_argument(
        "--source-json",
        default="",
        help="JSON array of redacted session chunks; required for once/continuous",
    )
    parser.add_argument(
        "--source-mode",
        choices=("json", "pg"),
        default="json",
        help="json reads --source-json; pg reads the project's newest PostgreSQL session chunks",
    )
    parser.add_argument(
        "--source-limit",
        type=int,
        default=20,
        help="pg source: newest chunks to load per run (1..200)",
    )
    parser.add_argument(
        "--batch-candidates",
        type=int,
        default=DEFAULT_BATCH_CANDIDATES,
        help="chunks per model call (1..100); cost scales with batches, not chunks",
    )
    parser.add_argument(
        "--max-chunks-per-run",
        type=int,
        default=DEFAULT_MAX_CHUNKS_PER_RUN,
        help="unprocessed unique chunks per run (1..1000); repeats advance to remaining input",
    )
    parser.add_argument(
        "--max-projects",
        type=int,
        default=20,
        help="dynamic discovery: maximum active projects per run (1..100)",
    )
    parser.add_argument(
        "--exclude-project",
        action="append",
        default=[],
        help="dynamic discovery: project to exclude; repeatable or comma-separated",
    )
    parser.add_argument(
        "--max-total-chunks-per-run",
        type=int,
        default=0,
        help="multi-project runs: total fresh-chunk model budget across projects; 0 keeps per-project bounds only",
    )
    parser.add_argument(
        "--project-retries",
        type=int,
        default=DEFAULT_PROJECT_RETRIES,
        help="additional bounded attempts for project mining failures and individual proposal writes (0..3)",
    )
    parser.add_argument(
        "--fail-on-partial-failure",
        action="store_true",
        help="multi-project runs: exit non-zero when any project fails; default tolerates partial failure",
    )
    parser.add_argument(
        "--max-call-chars",
        type=int,
        default=DEFAULT_MAX_CALL_CHARS,
        help="positive source-body character budget for batch splitting; not a hard prompt cap",
    )
    parser.add_argument(
        "--checkpoint",
        default="",
        help="durable checkpoint path for repeat state",
    )
    parser.add_argument(
        "--refresh-watermark",
        default="",
        help="mining watermark label recorded on created candidates",
    )
    parser.add_argument(
        "--auto-accept-work-items",
        dest="auto_accept_work_items",
        action="store_true",
        default=None,
        help="automatically promote structurally safe work candidates to auto_accepted",
    )
    parser.add_argument(
        "--no-auto-accept-work-items",
        dest="auto_accept_work_items",
        action="store_false",
        default=None,
        help="disable automatic promotion of structurally safe work candidates",
    )
    return parser


def _load_chunks(path: str) -> list[Mapping[str, Any]]:
    if not path:
        raise CandidateIntakeConfigError("--source-json is required for this mode")
    raw = json.loads(Path(path).read_text(encoding="utf-8"))
    if not isinstance(raw, list):
        raise CandidateIntakeConfigError("--source-json must contain a JSON array")
    if any(not isinstance(item, Mapping) for item in raw):
        raise CandidateIntakeConfigError("--source-json entries must be objects")
    return raw


def list_active_projects_from_pg(dsn: str, *, limit: int = 20) -> list[str]:
    """List projects with session chunks in PostgreSQL, ordered by freshest activity."""
    import psycopg

    bounded = max(1, min(int(limit), 100))
    with psycopg.connect(dsn, autocommit=True, connect_timeout=8) as conn:
        rows = conn.execute(
            "SELECT project FROM session_memory_chunks "
            "WHERE project IS NOT NULL AND project <> '' "
            "AND coalesce(provider, '') <> 'lbrain-temporal-canary' "
            "GROUP BY project ORDER BY MAX(updated_at) DESC LIMIT %s",
            (bounded,),
        ).fetchall()
    return [str(row[0]).strip() for row in rows if row and str(row[0] or "").strip()]


def load_chunks_from_pg(dsn: str, *, project: str, limit: int) -> list[Mapping[str, Any]]:
    """Load the newest redacted session chunks for one project from PostgreSQL."""
    import psycopg

    bounded = max(1, min(int(limit), 200))
    with psycopg.connect(dsn, autocommit=True, connect_timeout=8) as conn:
        rows = conn.execute(
            "SELECT chunk_id, content_markdown, content_hash, provider "
            "FROM session_memory_chunks WHERE project = %s "
            "AND coalesce(provider, '') <> 'lbrain-temporal-canary' "
            "ORDER BY updated_at DESC LIMIT %s",
            (project, bounded),
        ).fetchall()
    chunks: list[Mapping[str, Any]] = []
    for chunk_id, content, content_hash, provider in rows:
        body = str(content or "").strip()
        revision = str(content_hash or "").strip()
        if not body or not revision:
            continue
        chunks.append(
            {
                "content": body,
                "content_hash": revision,
                "metadata": {
                    "knowledge_id": str(chunk_id or ""),
                    "project": project,
                    "provider": str(provider or ""),
                },
            }
        )
    return chunks


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        allowlist_projects = resolve_project_allowlist(
            args.allowlist_project,
            env_value=os.environ.get("NEURON_MEMORY_INTAKE_PROJECT_ALLOWLIST", ""),
            policy_file=args.project_policy_file,
        )
    except CandidateIntakeConfigError as exc:
        print(json.dumps({"error_code": "invalid_project_policy", "message": str(exc)}, sort_keys=True))
        return 2
    auto_accept_work_items = (
        bool(args.auto_accept_work_items)
        if args.auto_accept_work_items is not None
        else (args.source_mode == "pg")
    )
    if not 0 <= int(args.project_retries) <= MAX_PROJECT_RETRIES:
        print(json.dumps({"error_code": "invalid_settings", "message": "project_retries must be within 0..3"}, sort_keys=True))
        return 2
    try:
        settings = CandidateIntakeSettings(
            project=args.project,
            batch_candidates=args.batch_candidates,
            max_chunks_per_run=args.max_chunks_per_run,
            max_call_chars=args.max_call_chars,
            enable_proposals=bool(args.enable),
            checkpoint_path=args.checkpoint,
            refresh_watermark=args.refresh_watermark,
            auto_accept_work_items=auto_accept_work_items,
            proposal_write_retries=int(args.project_retries),
        )
    except CandidateIntakeConfigError as exc:
        print(json.dumps({"error_code": "invalid_settings", "message": str(exc)}, sort_keys=True))
        return 2

    if not 1 <= int(args.max_projects) <= 100:
        print(json.dumps({"error_code": "invalid_settings", "message": "max_projects must be within 1..100"}, sort_keys=True))
        return 2
    if int(args.max_total_chunks_per_run) < 0:
        print(json.dumps({"error_code": "invalid_settings", "message": "max_total_chunks_per_run must be non-negative"}, sort_keys=True))
        return 2
    exclude_projects = normalize_project_allowlist(args.exclude_project)

    dry_run = args.mode == "dry-run"
    if args.mode == "continuous":
        # A continuous scheduler is a future gate; it is not enabled here.
        print(
            json.dumps(
                {
                    "error_code": "continuous_mode_not_enabled",
                    "message": "continuous mode requires an explicit scheduler gate",
                    "project": args.project,
                },
                sort_keys=True,
            )
        )
        return 2

    dsn = ""
    project_chunks: list[tuple[str, list[Mapping[str, Any]]]] = []
    discovery_report: dict[str, Any] | None = None
    dry_run_discovery_projects: list[str] = []
    try:
        if dry_run:
            chunks = []
            if args.source_mode == "pg" and settings.project in ("all", "*"):
                dsn = (
                    os.environ.get("NEURON_LBRAIN_PGVECTOR_DSN")
                    or os.environ.get("LLM_BRAIN_PGVECTOR_DSN")
                    or ""
                ).strip()
                if dsn:
                    discovered = list_active_projects_from_pg(dsn, limit=int(args.max_projects))
                    selection = select_discovery_projects(
                        discovered, allowlist=allowlist_projects, excluded=exclude_projects
                    )
                    dry_run_discovery_projects = list(selection["projects"])
                    discovery_report = {key: value for key, value in selection.items() if key != "projects"}
        elif args.source_mode == "pg":
            dsn = (
                os.environ.get("NEURON_LBRAIN_PGVECTOR_DSN")
                or os.environ.get("LLM_BRAIN_PGVECTOR_DSN")
                or ""
            ).strip()
            if not dsn:
                print(json.dumps({"error_code": "postgresql_required", "status": "failed"}, sort_keys=True))
                return 1
            if settings.project in ("all", "*"):
                discovered_projects = list_active_projects_from_pg(dsn, limit=int(args.max_projects))
                selection = select_discovery_projects(
                    discovered_projects, allowlist=allowlist_projects, excluded=exclude_projects
                )
                target_projects = list(selection["projects"])
                discovery_report = {key: value for key, value in selection.items() if key != "projects"}
            elif "," in settings.project:
                target_projects = [p.strip() for p in settings.project.split(",") if p.strip()]
            else:
                target_projects = [settings.project]
            for proj in target_projects:
                project_chunks.append((proj, load_chunks_from_pg(dsn, project=proj, limit=args.source_limit)))
            chunks = project_chunks[0][1] if len(project_chunks) == 1 else [c for _, cs in project_chunks for c in cs]
        else:
            chunks = _load_chunks(args.source_json)
            project_chunks = [(settings.project, chunks)]
    except (CandidateIntakeConfigError, OSError, ValueError, psycopg.Error) as exc:
        if args.source_mode == "pg":
            print(
                json.dumps(
                    {"error_code": "source_unavailable", "status": "failed", "error_type": type(exc).__name__,
                     "message": "PostgreSQL source is unavailable or invalid"}, sort_keys=True
                )
            )
            return 1
        print(
            json.dumps(
                {"error_code": "invalid_source", "error_type": type(exc).__name__,
                 "message": "--source-json is missing, unreadable, or invalid"}, sort_keys=True
            )
        )
        return 2

    if dry_run:
        report = CandidateIntakeReport(
            project=settings.project,
            status="dry_run",
            dry_run=True,
            enabled=settings.enable_proposals,
        )
        payload = report.to_dict()
        if dry_run_discovery_projects or discovery_report is not None:
            payload["discovered_projects"] = dry_run_discovery_projects
            payload["discovered_project_count"] = len(dry_run_discovery_projects)
            if discovery_report is not None:
                payload["project_discovery"] = discovery_report
        print(json.dumps(payload, sort_keys=True))
        return 0

    # Writing requires an injected steward and model function. They are built by
    # the registered entry point, never guessed here, and never defaulted to a
    # live model without explicit cost approval.
    from .extraction_llm import build_intake_completion_from_env

    if not settings.enable_proposals:
        report = CandidateIntakeReport(
            project=settings.project,
            status="disabled",
            dry_run=False,
            enabled=False,
            examined_chunks=len(chunks),
        )
        print(json.dumps(report.to_dict(), sort_keys=True))
        return 0

    if not settings.checkpoint_path:
        print(json.dumps({"error_code": "checkpoint_required", "message": "enabled once requires --checkpoint"}, sort_keys=True))
        return 2
    try:
        load_checkpoint(settings.checkpoint_path)
    except CandidateIntakeConfigError:
        print(json.dumps({"error_code": "checkpoint_unavailable", "status": "failed"}, sort_keys=True))
        return 1

    try:
        completion_fn = build_intake_completion_from_env()
    except Exception as exc:
        print(
            json.dumps(
                {"error_code": "model_unavailable", "status": "failed", "message": type(exc).__name__},
                sort_keys=True,
            )
        )
        return 1

    from .brain_steward import BrainStewardService

    ledger = None
    try:
        pgvector_store = _build_store_from_env()
    except Exception as exc:
        print(
            json.dumps(
                {"error_code": "postgresql_unavailable", "status": "failed", "error_type": type(exc).__name__},
                sort_keys=True,
            )
        )
        return 1
    if pgvector_store is None:
        print(json.dumps({"error_code": "postgresql_required", "status": "failed"}, sort_keys=True))
        return 1
    steward = BrainStewardService(
        ledger,
        pgvector_store=pgvector_store,
        allow_restricted=auto_accept_work_items,
        allow_auto_accept=auto_accept_work_items,
    )

    if len(project_chunks) > 1 or settings.project in ("all", "*"):
        reports = []
        failed_projects: list[str] = []
        global_error_count = 0
        budget: int | None = int(args.max_total_chunks_per_run) or None
        budget_exhausted = 0
        for proj, proj_chunks in project_chunks:
            if budget is not None and budget <= 0:
                budget_exhausted += 1
                continue
            per_project_cap = int(settings.max_chunks_per_run)
            if budget is not None:
                per_project_cap = max(1, min(per_project_cap, budget))
            proj_settings = CandidateIntakeSettings(
                project=proj,
                batch_candidates=settings.batch_candidates,
                max_chunks_per_run=max(1, per_project_cap),
                max_candidates_per_chunk=settings.max_candidates_per_chunk,
                max_call_chars=settings.max_call_chars,
                enable_proposals=settings.enable_proposals,
                checkpoint_path=settings.checkpoint_path,
                refresh_watermark=settings.refresh_watermark or proj,
                auto_accept_work_items=settings.auto_accept_work_items,
                proposal_write_retries=settings.proposal_write_retries,
            )
            try:
                rep, _state, attempts, consumed_budget, retry_budget_exhausted = _run_project_intake_with_retries(
                    settings=proj_settings,
                    chunks=proj_chunks,
                    completion_fn=completion_fn,
                    steward=steward,
                    project_retries=int(args.project_retries),
                    chunk_budget=budget,
                )
                reports.append(_project_report_payload(
                    rep,
                    attempts=attempts,
                    retry_budget_exhausted=retry_budget_exhausted,
                ))
                if budget is not None:
                    budget -= consumed_budget
                if rep.status not in _PROJECT_SUCCESS_STATUSES:
                    failed_projects.append(proj)
            except (CandidateIntakeConfigError, OSError, psycopg.OperationalError, psycopg.InterfaceError):
                global_error_count += 1
                failed_projects.append(proj)
                reports.append(CandidateIntakeReport(
                    project=proj,
                    status="failed",
                    dry_run=False,
                    enabled=True,
                    error_code="checkpoint_unavailable",
                ).to_dict())
                # Checkpoint history/locking is shared global runtime state. Do
                # not spend more model budget after it becomes unavailable.
                break
        failed_project_count = len(failed_projects)
        all_projects_failed = bool(project_chunks) and failed_project_count == len(project_chunks)
        result = {
            "schema_version": "llm_brain_candidate_intake_multi.v1",
            "project": settings.project,
            "status": "completed" if failed_project_count == 0 and global_error_count == 0 else "partial_failure",
            "reports": reports,
            "project_count": len(project_chunks),
            "failed_projects": failed_projects,
            "failed_project_count": failed_project_count,
            "all_projects_failed": all_projects_failed,
            "project_retries": int(args.project_retries),
        }
        if global_error_count:
            result["global_error_count"] = global_error_count
        if discovery_report is not None:
            result["project_discovery"] = discovery_report
        if int(args.max_total_chunks_per_run):
            result["max_total_chunks_per_run"] = int(args.max_total_chunks_per_run)
            if budget_exhausted:
                result["budget_exhausted_project_count"] = budget_exhausted
        print(json.dumps(result, sort_keys=True))
        return _multi_project_exit_code(
            project_count=len(project_chunks),
            failed_project_count=failed_project_count,
            global_error_count=global_error_count,
            fail_on_partial_failure=bool(args.fail_on_partial_failure),
        )

    try:
        report, _state, attempts, _consumed_budget, retry_budget_exhausted = _run_project_intake_with_retries(
            settings=settings,
            chunks=chunks,
            completion_fn=completion_fn,
            steward=steward,
            project_retries=int(args.project_retries),
        )
    except (CandidateIntakeConfigError, OSError, psycopg.OperationalError, psycopg.InterfaceError):
        print(json.dumps({"error_code": "checkpoint_unavailable", "status": "failed"}, sort_keys=True))
        return 1
    print(json.dumps(_project_report_payload(
        report,
        attempts=attempts,
        retry_budget_exhausted=retry_budget_exhausted,
    ), sort_keys=True))
    # ``no_source`` is a normal terminal outcome (project has nothing to intake),
    # matching the multi-project path above; only real failures are non-zero so a
    # scheduled run does not fail forever on an empty project.
    return _single_project_exit_code(report.status)


def _single_project_exit_code(status: str) -> int:
    """Exit 0 for normal terminal outcomes, non-zero only for real failures."""

    return 0 if status in ("completed", "no_source") else 1


def _build_store_from_env() -> Any:
    """Build the PostgreSQL store from the existing canonical DSN env names."""
    dsn = (
        os.environ.get("NEURON_LBRAIN_PGVECTOR_DSN")
        or os.environ.get("LLM_BRAIN_PGVECTOR_DSN")
        or ""
    ).strip()
    if not dsn:
        return None
    from ..postgres_store.pgvector_store import PgVectorStore

    return PgVectorStore(dsn=dsn)


if __name__ == "__main__":  # pragma: no cover - exercised through main()
    raise SystemExit(main())
