"""Checkpoint-based pending admission for Pi CouchDB selection.

The checkpoint snapshot is a point-in-time cost-avoidance input.  It can race a
live writer; correctness remains with the pipeline's lease-fenced acquisition,
commit, and promotion operations.  This module never uses source-ordinal
arithmetic as a completion proof.  Terminal coverage is evidenced by equality
with the source stream's terminal prefix-chain digest, while operation and
version facts decide whether that coverage is complete for the run contract.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Any

EXCLUSION_PI_CHECKPOINT_COMPLETED = "pi_checkpoint_completed"
EXCLUSION_PI_LEASE_IN_FLIGHT = "pi_lease_in_flight"
EXCLUSION_PI_CHECKPOINT_HOLD = "pi_checkpoint_hold"
EXCLUSION_PI_CHECKPOINT_VERSION_MISMATCH = "pi_checkpoint_version_mismatch"

PI_CHECKPOINT_EXCLUSION_REASONS = frozenset(
    {
        EXCLUSION_PI_CHECKPOINT_COMPLETED,
        EXCLUSION_PI_LEASE_IN_FLIGHT,
        EXCLUSION_PI_CHECKPOINT_HOLD,
        EXCLUSION_PI_CHECKPOINT_VERSION_MISMATCH,
    }
)

STATE_COMPLETE_FOR_CONTRACT = "complete_for_contract"
STATE_IN_FLIGHT = "in_flight"
STATE_INCOMPLETE_RETRYABLE = "incomplete_retryable"
STATE_HOLD_UNKNOWN = "hold_unknown"
STATE_CONTRACT_VERSION_MISMATCH = "contract_version_mismatch"


@dataclass(frozen=True)
class PiAdmissionDecision:
    selectable: bool
    state: str
    reason_code: str = ""
    timeline_eligible: bool = False


def _decision(
    selectable: bool,
    state: str,
    reason_code: str = "",
    *,
    timeline_eligible: bool = False,
) -> PiAdmissionDecision:
    return PiAdmissionDecision(
        selectable=selectable,
        state=state,
        reason_code=reason_code,
        timeline_eligible=timeline_eligible,
    )


def _pending() -> PiAdmissionDecision:
    return _decision(True, STATE_INCOMPLETE_RETRYABLE)


def _hold() -> PiAdmissionDecision:
    return _decision(False, STATE_HOLD_UNKNOWN, EXCLUSION_PI_CHECKPOINT_HOLD)


def _nonnegative_count(value: Any) -> int | None:
    if isinstance(value, bool):
        return None
    try:
        count = int(value)
    except (TypeError, ValueError):
        return None
    if count < 0:
        return None
    return count


def _lease_prefix(lease: Any) -> tuple[str, bool]:
    cursor = getattr(lease, "committed_cursor", None)
    cursor_prefix = str(getattr(cursor, "prefix_digest", "") or "")
    lease_prefix = str(getattr(lease, "prefix_digest", "") or "")
    consistent = not (cursor_prefix and lease_prefix and cursor_prefix != lease_prefix)
    return cursor_prefix or lease_prefix, consistent


def _version_pair(value: Any) -> tuple[str | None, str | None]:
    return (
        getattr(value, "extractor_version", None),
        getattr(value, "prompt_version", None),
    )


def classify_pi_checkpoint_snapshot(
    *,
    snapshot: Any,
    terminal_prefix_digest: str,
    extractor_version: str,
    prompt_version: str,
) -> PiAdmissionDecision:
    """Classify one session without ordinal-position completion arithmetic."""

    if snapshot is None or not str(terminal_prefix_digest or ""):
        return _hold()
    if bool(getattr(snapshot, "lease_live", False)):
        return _decision(False, STATE_IN_FLIGHT, EXCLUSION_PI_LEASE_IN_FLIGHT)

    committed = _nonnegative_count(getattr(snapshot, "committed_operation_count", None))
    unpromoted = _nonnegative_count(
        getattr(snapshot, "committed_unpromoted_operation_count", None)
    )
    superseded = _nonnegative_count(getattr(snapshot, "superseded_operation_count", None))
    if committed is None or unpromoted is None or superseded is None:
        return _hold()
    if unpromoted > committed:
        return _hold()

    lease_present = bool(getattr(snapshot, "lease_present", False))
    lease = getattr(snapshot, "lease", None)
    pairs = tuple(getattr(snapshot, "committed_version_pairs", ()) or ())

    if committed == 0:
        if unpromoted or superseded or pairs:
            return _hold()
        if lease_present and lease is None:
            return _hold()
        return _pending()

    if not lease_present or lease is None:
        return _hold()
    lease_prefix, consistent = _lease_prefix(lease)
    if not consistent or not lease_prefix:
        return _hold()

    if not pairs:
        return _hold()
    normalized_pairs: set[tuple[str, str]] = set()
    for pair in pairs:
        extractor, prompt = _version_pair(pair)
        if extractor is None or prompt is None or not extractor or not prompt:
            return _hold()
        normalized_pairs.add((extractor, prompt))
    if unpromoted:
        return _pending()
    if normalized_pairs != {(str(extractor_version), str(prompt_version))}:
        return _decision(
            False,
            STATE_CONTRACT_VERSION_MISMATCH,
            EXCLUSION_PI_CHECKPOINT_VERSION_MISMATCH,
        )

    if lease_prefix == str(terminal_prefix_digest):
        return _decision(
            False,
            STATE_COMPLETE_FOR_CONTRACT,
            EXCLUSION_PI_CHECKPOINT_COMPLETED,
            timeline_eligible=True,
        )
    return _pending()


class PiCheckpointAdmission:
    """Bulk-prefetched checkpoint lookup used by the CouchDB selector.

    ``snapshot_loader`` is deliberately abstract: production wiring passes the
    PostgreSQL ``load_pi_session_checkpoint_snapshot`` method, while this module
    has no PostgreSQL dependency.  References are grouped by project because the
    checkpoint API is project-scoped; each project is loaded in one bulk call,
    never per session.
    """

    def __init__(
        self,
        snapshot_loader: Any,
        *,
        extractor_version: str,
        prompt_version: str,
    ) -> None:
        if not callable(snapshot_loader):
            raise ValueError("PI checkpoint snapshot loader is required")
        self._snapshot_loader = snapshot_loader
        self._extractor_version = str(extractor_version or "")
        self._prompt_version = str(prompt_version or "")
        if not self._extractor_version or not self._prompt_version:
            raise ValueError("PI extraction contract versions are required")
        self._snapshots: dict[tuple[str, str], Any] = {}
        self._prepared = False

    def prepare(self, session_refs: Iterable[tuple[str, str]]) -> None:
        if self._prepared:
            raise RuntimeError("PI checkpoint admission was already prepared")
        refs: set[tuple[str, str]] = set()
        for item in session_refs:
            parts = tuple(item) if isinstance(item, (list, tuple)) else ()
            if len(parts) != 2 or not all(
                isinstance(part, str) and part for part in parts
            ):
                raise ValueError("PI checkpoint session reference is malformed")
            refs.add((parts[0], parts[1]))
        by_project: dict[str, set[str]] = {}
        for project, session_id_hash in refs:
            by_project.setdefault(project, set()).add(session_id_hash)
        snapshots: dict[tuple[str, str], Any] = {}
        for project in sorted(by_project):
            hashes = tuple(sorted(by_project[project]))
            loaded = self._snapshot_loader(project, hashes)
            if loaded is None:
                loaded = {}
            if not isinstance(loaded, Mapping):
                raise RuntimeError("PI checkpoint snapshot lookup is malformed")
            for key, value in loaded.items():
                if (
                    isinstance(key, tuple)
                    and len(key) == 2
                    and all(isinstance(part, str) for part in key)
                ):
                    snapshots[key] = value
        self._snapshots = snapshots
        self._prepared = True

    def classify(
        self,
        *,
        project: str,
        session_id_hash: str,
        terminal_prefix_digest: str,
    ) -> PiAdmissionDecision:
        if not self._prepared:
            raise RuntimeError("PI checkpoint admission was not prepared")
        snapshot = self._snapshots.get((project, session_id_hash))
        return classify_pi_checkpoint_snapshot(
            snapshot=snapshot,
            terminal_prefix_digest=terminal_prefix_digest,
            extractor_version=self._extractor_version,
            prompt_version=self._prompt_version,
        )


__all__ = [
    "EXCLUSION_PI_CHECKPOINT_COMPLETED",
    "EXCLUSION_PI_CHECKPOINT_HOLD",
    "EXCLUSION_PI_CHECKPOINT_VERSION_MISMATCH",
    "EXCLUSION_PI_LEASE_IN_FLIGHT",
    "PI_CHECKPOINT_EXCLUSION_REASONS",
    "STATE_COMPLETE_FOR_CONTRACT",
    "STATE_CONTRACT_VERSION_MISMATCH",
    "STATE_HOLD_UNKNOWN",
    "STATE_INCOMPLETE_RETRYABLE",
    "STATE_IN_FLIGHT",
    "PiAdmissionDecision",
    "PiCheckpointAdmission",
    "classify_pi_checkpoint_snapshot",
]
