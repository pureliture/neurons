"""Durable dead-letter ledger for quarantined Pi ``retry_later`` sessions.

The feed quarantines a session into ``FeedSelection.retry_later`` when bounded
ordinal-anomaly retries are exhausted.  That tuple alone is an invocation
artifact: it is lost when the run ends.  This module is the persistent ledger
such quarantines are recorded into (reason, attempt count, first/last attempt
timestamps) and the only input ``reprocess_dead_letter`` reads.

Contracts (Astra decision, fail-closed):

* a ledger entry stays *unresolved* until an actual graph promotion is
  confirmed for it; merely producing a candidate again never resolves it;
* reprocessing respects a hard attempt cap — exhausted entries stay
  unresolved and are never attempted again (no unbounded retry);
* unresolved entries always count as incomplete, never as success;
* automated reprocessing (``dead_letter_auto`` in the backfill lane) is
  opt-in, off by default, and bounded twice: at most
  ``dead_letter_auto_max_items`` entries are attempted in one run, and no
  entry is ever attempted beyond the ledger ``max_attempts`` cap — exhausted
  entries are never retried;
* when entries newly become ``exhausted`` in a run, the backfill lane emits
  exactly one machine-readable log line (state, count, per-reason-code
  counts; never a session hash) and exposes the exhausted total as
  ``dead_letter_exhausted`` in the run summary.  An optional exhausted hook
  callable may additionally receive that line; the default is log-only;
* the ledger file path is operator-supplied via ``--pi-dead-letter-file``
  (default empty = ledger disabled, nothing persisted).  Where the file is
  retained in production (host path, backup, rotation) is a separate ops
  decision, not defined by this contract;
* the on-disk ledger is a private ops artifact.  It stores session hashes so
  sessions can be re-selected exactly, but reports/log output must use the
  count-only :meth:`DeadLetterLedger.summary` surface, never entry dumps or
  individual hashes.  ``repr`` of an entry redacts the hash for the same
  reason.
"""

from __future__ import annotations

import json
import logging
import os
import re
from collections import Counter
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .couchdb_feed import (
    DEFAULT_ORDINAL_RETRY_LIMIT,
    EXCLUSION_CLASSIFICATIONS,
    FeedRetryLater,
    FeedSelection,
    iter_eligible_session_candidates,
    normalize_ordinal_retry_limit,
)

DEAD_LETTER_SCHEMA_VERSION = "neuron_pi_dead_letter.v1"
DEFAULT_MAX_DEAD_LETTER_ATTEMPTS = 3
MAX_DEAD_LETTER_ATTEMPTS = 10
DEFAULT_DEAD_LETTER_AUTO_MAX_ITEMS = 10
MAX_DEAD_LETTER_AUTO_MAX_ITEMS = 100

DEAD_LETTER_EXHAUSTED_EVENT = "pi_dead_letter_exhausted"
DEAD_LETTER_EXHAUSTED_REASON_CODE = "dead_letter_exhausted"

DEAD_LETTER_STATE_QUARANTINED = "quarantined"
DEAD_LETTER_STATE_EXHAUSTED = "exhausted"
DEAD_LETTER_STATE_RESOLVED = "resolved"
_DEAD_LETTER_STATES = frozenset(
    {
        DEAD_LETTER_STATE_QUARANTINED,
        DEAD_LETTER_STATE_EXHAUSTED,
        DEAD_LETTER_STATE_RESOLVED,
    }
)
_UNRESOLVED_STATES = frozenset(
    {DEAD_LETTER_STATE_QUARANTINED, DEAD_LETTER_STATE_EXHAUSTED}
)

# Last reprocess/recording outcome recorded per entry.  ``candidate_recovered``
# means the feed produced a candidate again; it is explicitly *not* a
# resolution — only ``graph_promoted`` (via mark_graph_promoted) resolves.
DEAD_LETTER_OUTCOME_QUARANTINED = "quarantined"
DEAD_LETTER_OUTCOME_CANDIDATE_RECOVERED = "candidate_recovered"
DEAD_LETTER_OUTCOME_EXCLUDED = "excluded"
DEAD_LETTER_OUTCOME_NOT_RECOVERED = "not_recovered"
DEAD_LETTER_OUTCOME_GRAPH_PROMOTED = "graph_promoted"

_HASH_RE = re.compile(r"sha256:[0-9a-f]{64}\Z")

# Terminal feed exclusions are permanent scope truth, never retry reasons:
# they must not enter the ledger or be selected for reprocessing.
_TERMINAL_EXCLUSION_REASON_CODES = frozenset(
    reason
    for reason, (classification, _justification) in EXCLUSION_CLASSIFICATIONS.items()
    if classification == "terminal"
)


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace(
        "+00:00", "Z"
    )


def normalize_dead_letter_max_attempts(value: int) -> int:
    """Validate and bound the dead-letter attempt cap (never unbounded)."""

    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError("dead_letter_max_attempts must be an integer between 1 and 10")
    if value < 1 or value > MAX_DEAD_LETTER_ATTEMPTS:
        raise ValueError("dead_letter_max_attempts must be an integer between 1 and 10")
    return value


def normalize_dead_letter_auto_max_items(value: int) -> int:
    """Validate the per-run auto-reprocess item bound (never unbounded)."""

    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(
            "dead_letter_auto_max_items must be an integer between 1 and 100"
        )
    if value < 1 or value > MAX_DEAD_LETTER_AUTO_MAX_ITEMS:
        raise ValueError(
            "dead_letter_auto_max_items must be an integer between 1 and 100"
        )
    return value


def newly_exhausted_entries(
    ledger: "DeadLetterLedger",
    before_exhausted_hashes: Iterable[str],
) -> tuple["DeadLetterEntry", ...]:
    """Exhausted entries that were not exhausted before the run."""

    before = {str(item or "") for item in before_exhausted_hashes}
    return tuple(
        entry
        for entry in ledger.exhausted_entries()
        if entry.session_id_hash not in before
    )


def format_dead_letter_exhausted_event(
    entries: Iterable["DeadLetterEntry"],
) -> str | None:
    """One machine-readable exhausted log line: state/count/reason codes only.

    Never carries a session hash or any per-session identity.
    """

    exhausted = [
        entry for entry in entries if entry.state == DEAD_LETTER_STATE_EXHAUSTED
    ]
    if not exhausted:
        return None
    reason_counts: Counter[str] = Counter(
        str(entry.reason_code or DEAD_LETTER_EXHAUSTED_REASON_CODE)
        for entry in exhausted
    )
    return json.dumps(
        {
            "event": DEAD_LETTER_EXHAUSTED_EVENT,
            "state": DEAD_LETTER_STATE_EXHAUSTED,
            "count": len(exhausted),
            "reason_codes": dict(sorted(reason_counts.items())),
        },
        sort_keys=True,
    )


def emit_dead_letter_exhausted_event(
    ledger: "DeadLetterLedger",
    before_exhausted_hashes: Iterable[str],
    *,
    hook: Callable[[str], None] | None = None,
    log: logging.Logger | None = None,
) -> str | None:
    """Emit the exhausted event once for newly exhausted entries, if any.

    Default surface is a single ``logging`` line; ``hook`` (webhook/command
    style caller code) additionally receives the same line when supplied.
    Returns the emitted line, or ``None`` when nothing newly exhausted.
    """

    line = format_dead_letter_exhausted_event(
        newly_exhausted_entries(ledger, before_exhausted_hashes)
    )
    if line is None:
        return None
    (log or logging.getLogger(__name__)).info(line)
    if hook is not None:
        hook(line)
    return line


@dataclass(frozen=True)
class DeadLetterEntry:
    """One quarantined session in the ledger.

    ``attempt_count`` counts ledger recording / reprocess rounds for the
    session (bounded by the ledger cap); ``ordinal_retry_attempts`` keeps the
    last feed run's own bounded-retry count for diagnostics.
    """

    session_id_hash: str = field(repr=False)
    project: str = ""
    provider: str = ""
    reason_code: str = ""
    detail_kind: str = ""
    expected_count: int | None = None
    actual_count: int | None = None
    ordinal_retry_attempts: int = 0
    last_confirmed_bookmark_present: bool = False
    attempt_count: int = 1
    first_seen_at: str = ""
    last_attempt_at: str = ""
    state: str = DEAD_LETTER_STATE_QUARANTINED
    last_outcome: str = DEAD_LETTER_OUTCOME_QUARANTINED
    resolved_at: str = ""

    @property
    def unresolved(self) -> bool:
        return self.state in _UNRESOLVED_STATES

    def to_dict(self) -> dict[str, Any]:
        """Serialize for the private ledger file.  Never print this to logs."""

        return {
            "session_id_hash": self.session_id_hash,
            "project": self.project,
            "provider": self.provider,
            "reason_code": self.reason_code,
            "detail_kind": self.detail_kind,
            "expected_count": self.expected_count,
            "actual_count": self.actual_count,
            "ordinal_retry_attempts": self.ordinal_retry_attempts,
            "last_confirmed_bookmark_present": self.last_confirmed_bookmark_present,
            "attempt_count": self.attempt_count,
            "first_seen_at": self.first_seen_at,
            "last_attempt_at": self.last_attempt_at,
            "state": self.state,
            "last_outcome": self.last_outcome,
            "resolved_at": self.resolved_at,
        }

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> "DeadLetterEntry":
        session_id_hash = str(payload.get("session_id_hash") or "")
        if _HASH_RE.fullmatch(session_id_hash) is None:
            raise ValueError("dead letter entry has an invalid session hash")
        state = str(payload.get("state") or DEAD_LETTER_STATE_QUARANTINED)
        if state not in _DEAD_LETTER_STATES:
            raise ValueError("dead letter entry has an unknown state")
        return cls(
            session_id_hash=session_id_hash,
            project=str(payload.get("project") or ""),
            provider=str(payload.get("provider") or ""),
            reason_code=str(payload.get("reason_code") or ""),
            detail_kind=str(payload.get("detail_kind") or ""),
            expected_count=_optional_int(payload.get("expected_count")),
            actual_count=_optional_int(payload.get("actual_count")),
            ordinal_retry_attempts=max(
                0, int(payload.get("ordinal_retry_attempts") or 0)
            ),
            last_confirmed_bookmark_present=bool(
                payload.get("last_confirmed_bookmark_present")
            ),
            attempt_count=max(1, int(payload.get("attempt_count") or 1)),
            first_seen_at=str(payload.get("first_seen_at") or ""),
            last_attempt_at=str(payload.get("last_attempt_at") or ""),
            state=state,
            last_outcome=str(
                payload.get("last_outcome") or DEAD_LETTER_OUTCOME_QUARANTINED
            ),
            resolved_at=str(payload.get("resolved_at") or ""),
        )


def _optional_int(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    return None


class DeadLetterLedger:
    """In-memory ledger keyed by session hash, persisted as one JSON file."""

    def __init__(
        self,
        entries: Iterable[DeadLetterEntry] = (),
        *,
        max_attempts: int = DEFAULT_MAX_DEAD_LETTER_ATTEMPTS,
        clock: Callable[[], str] | None = None,
    ) -> None:
        self._max_attempts = normalize_dead_letter_max_attempts(max_attempts)
        self._clock = clock or _utc_now_iso
        self._entries: dict[str, DeadLetterEntry] = {}
        for entry in entries:
            if _HASH_RE.fullmatch(entry.session_id_hash) is None:
                raise ValueError("dead letter entry has an invalid session hash")
            self._entries[entry.session_id_hash] = entry

    @property
    def max_attempts(self) -> int:
        return self._max_attempts

    def __len__(self) -> int:
        return len(self._entries)

    def __contains__(self, session_id_hash: str) -> bool:
        return session_id_hash in self._entries

    def get(self, session_id_hash: str) -> DeadLetterEntry | None:
        return self._entries.get(session_id_hash)

    def entries(self) -> tuple[DeadLetterEntry, ...]:
        return tuple(self._entries.values())

    def _state_for(self, attempt_count: int) -> str:
        if attempt_count >= self._max_attempts:
            return DEAD_LETTER_STATE_EXHAUSTED
        return DEAD_LETTER_STATE_QUARANTINED

    def record(
        self,
        items: Iterable[FeedRetryLater],
        *,
        now: str | None = None,
    ) -> tuple[DeadLetterEntry, ...]:
        """Record one quarantine round per item (attempt_count += 1 each).

        A previously resolved session that is quarantined again reopens with
        its attempt history preserved.
        """

        stamp = now or self._clock()
        changed: list[DeadLetterEntry] = []
        for item in items:
            session_id_hash = str(item.session_id_hash or "")
            if _HASH_RE.fullmatch(session_id_hash) is None:
                continue
            if str(item.reason_code or "") in _TERMINAL_EXCLUSION_REASON_CODES:
                continue
            existing = self._entries.get(session_id_hash)
            attempt_count = (existing.attempt_count if existing else 0) + 1
            entry = DeadLetterEntry(
                session_id_hash=session_id_hash,
                project=str(item.project or ""),
                provider=str(item.provider or ""),
                reason_code=str(item.reason_code or ""),
                detail_kind=str(item.detail_kind or ""),
                expected_count=item.expected_count,
                actual_count=item.actual_count,
                ordinal_retry_attempts=max(0, int(item.retry_attempts or 0)),
                last_confirmed_bookmark_present=bool(
                    item.last_confirmed_bookmark_present
                ),
                attempt_count=attempt_count,
                first_seen_at=existing.first_seen_at if existing else stamp,
                last_attempt_at=stamp,
                state=self._state_for(attempt_count),
                last_outcome=DEAD_LETTER_OUTCOME_QUARANTINED,
                resolved_at="",
            )
            self._entries[session_id_hash] = entry
            changed.append(entry)
        return tuple(changed)

    def record_attempt(
        self,
        session_id_hash: str,
        *,
        outcome: str,
        item: FeedRetryLater | None = None,
        reason_code: str = "",
        now: str | None = None,
    ) -> DeadLetterEntry | None:
        """Count one reprocess attempt for an unresolved entry.

        ``outcome`` is diagnostic only: candidate recovery keeps the entry
        unresolved.  Resolution happens exclusively in
        :meth:`mark_graph_promoted`.
        """

        existing = self._entries.get(session_id_hash)
        if existing is None or not existing.unresolved:
            return None
        stamp = now or self._clock()
        attempt_count = existing.attempt_count + 1
        entry = replace(
            existing,
            project=str(item.project or existing.project) if item else existing.project,
            provider=str(item.provider or existing.provider)
            if item
            else existing.provider,
            reason_code=(
                str(item.reason_code or reason_code or existing.reason_code)
                if item
                else (reason_code or existing.reason_code)
            ),
            detail_kind=str(item.detail_kind or existing.detail_kind)
            if item
            else existing.detail_kind,
            expected_count=item.expected_count if item else existing.expected_count,
            actual_count=item.actual_count if item else existing.actual_count,
            ordinal_retry_attempts=(
                max(0, int(item.retry_attempts or 0)) if item else existing.ordinal_retry_attempts
            ),
            attempt_count=attempt_count,
            last_attempt_at=stamp,
            state=self._state_for(attempt_count),
            last_outcome=outcome,
            resolved_at="",
        )
        self._entries[session_id_hash] = entry
        return entry

    def mark_graph_promoted(
        self,
        session_id_hashes: Iterable[str],
        *,
        now: str | None = None,
    ) -> tuple[DeadLetterEntry, ...]:
        """Resolve only sessions whose graph promotion was actually confirmed.

        Callers pass the exact set of sessions confirmed graph-promoted by the
        pipeline (never feed candidates alone).  Unknown or already-resolved
        hashes are ignored.
        """

        stamp = now or self._clock()
        resolved: list[DeadLetterEntry] = []
        for session_id_hash in session_id_hashes:
            existing = self._entries.get(str(session_id_hash or ""))
            if existing is None or not existing.unresolved:
                continue
            entry = replace(
                existing,
                state=DEAD_LETTER_STATE_RESOLVED,
                last_outcome=DEAD_LETTER_OUTCOME_GRAPH_PROMOTED,
                resolved_at=stamp,
            )
            self._entries[session_id_hash] = entry
            resolved.append(entry)
        return tuple(resolved)

    def unresolved_entries(self) -> tuple[DeadLetterEntry, ...]:
        return tuple(entry for entry in self._entries.values() if entry.unresolved)

    def unresolved_session_hashes(self) -> tuple[str, ...]:
        return tuple(entry.session_id_hash for entry in self.unresolved_entries())

    def eligible_entries(self) -> tuple[DeadLetterEntry, ...]:
        """Unresolved entries still under the attempt cap (reprocessable)."""

        return tuple(
            entry
            for entry in self.unresolved_entries()
            if entry.attempt_count < self._max_attempts
            and entry.reason_code not in _TERMINAL_EXCLUSION_REASON_CODES
        )

    def exhausted_entries(self) -> tuple[DeadLetterEntry, ...]:
        return tuple(
            entry
            for entry in self._entries.values()
            if entry.state == DEAD_LETTER_STATE_EXHAUSTED
        )

    def exhausted_session_hashes(self) -> tuple[str, ...]:
        return tuple(entry.session_id_hash for entry in self.exhausted_entries())

    def summary(self) -> dict[str, int]:
        """Count-only report surface; never carries individual hashes."""

        quarantined = sum(
            1
            for entry in self._entries.values()
            if entry.state == DEAD_LETTER_STATE_QUARANTINED
        )
        exhausted = sum(
            1
            for entry in self._entries.values()
            if entry.state == DEAD_LETTER_STATE_EXHAUSTED
        )
        resolved = sum(
            1
            for entry in self._entries.values()
            if entry.state == DEAD_LETTER_STATE_RESOLVED
        )
        return {
            "entries": len(self._entries),
            "quarantined": quarantined,
            "exhausted": exhausted,
            "resolved": resolved,
            "unresolved_total": quarantined + exhausted,
        }

    def save(self, path: str | Path) -> None:
        """Atomically persist the ledger (private ops artifact, mode 0600)."""

        target = Path(path)
        payload = {
            "schema_version": DEAD_LETTER_SCHEMA_VERSION,
            "max_attempts": self._max_attempts,
            "entries": [entry.to_dict() for entry in self._entries.values()],
        }
        target.parent.mkdir(parents=True, exist_ok=True)
        temporary = target.parent / f".{target.name}.{os.getpid()}.tmp"
        temporary.write_text(
            json.dumps(payload, sort_keys=True) + "\n", encoding="utf-8"
        )
        try:
            os.chmod(temporary, 0o600)
        except OSError:
            pass
        os.replace(temporary, target)

    @classmethod
    def load(
        cls,
        path: str | Path,
        *,
        max_attempts: int | None = None,
        clock: Callable[[], str] | None = None,
        missing_ok: bool = True,
    ) -> "DeadLetterLedger":
        target = Path(path)
        if not target.exists():
            if missing_ok:
                return cls(
                    max_attempts=max_attempts
                    if max_attempts is not None
                    else DEFAULT_MAX_DEAD_LETTER_ATTEMPTS,
                    clock=clock,
                )
            raise ValueError("dead letter ledger file not found")
        try:
            payload = json.loads(target.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            raise ValueError("dead letter ledger file unreadable") from exc
        if not isinstance(payload, Mapping) or not isinstance(
            payload.get("entries"), list
        ):
            raise ValueError("dead letter ledger file shape invalid")
        schema_version = payload.get("schema_version")
        if schema_version is not None and schema_version != DEAD_LETTER_SCHEMA_VERSION:
            raise ValueError("dead letter ledger file shape invalid")
        effective_max = max_attempts
        if effective_max is None:
            file_max = payload.get("max_attempts")
            effective_max = (
                file_max
                if isinstance(file_max, int) and not isinstance(file_max, bool)
                else DEFAULT_MAX_DEAD_LETTER_ATTEMPTS
            )
        try:
            entries = [DeadLetterEntry.from_dict(item) for item in payload["entries"]]
        except (AttributeError, KeyError, TypeError, ValueError) as exc:
            raise ValueError("dead letter ledger entry invalid") from exc
        if len({entry.session_id_hash for entry in entries}) != len(entries):
            raise ValueError("dead letter ledger entry invalid")
        ledger = cls(entries, max_attempts=effective_max, clock=clock)
        # Re-derive exhausted state under the effective cap so a lowered cap
        # cannot resurrect exhausted entries into the eligible set.
        for session_id_hash, entry in list(ledger._entries.items()):
            if entry.unresolved:
                ledger._entries[session_id_hash] = replace(
                    entry, state=ledger._state_for(entry.attempt_count)
                )
        return ledger


@dataclass(frozen=True)
class DeadLetterReprocessResult:
    """Outcome of one ledger-driven reprocess round.

    ``recovered_*`` sessions produced a feed candidate again but remain
    unresolved in the ledger until graph promotion is confirmed separately.
    """

    candidates: tuple[Any, ...] = ()
    attempted_session_hashes: tuple[str, ...] = ()
    recovered_session_hashes: tuple[str, ...] = ()
    still_unresolved_session_hashes: tuple[str, ...] = ()
    exhausted_session_hashes: tuple[str, ...] = ()
    selection: FeedSelection | None = None


def reprocess_dead_letter(
    store: Any,
    ledger: DeadLetterLedger,
    *,
    ordinal_retry_limit: int = DEFAULT_ORDINAL_RETRY_LIMIT,
    project: str = "",
    provider: str = "",
    require_tool_evidence: bool = False,
    now: str | None = None,
    max_items: int | None = None,
    pi_alldocs_enum: bool | None = None,
) -> DeadLetterReprocessResult:
    """Reprocess only sessions held in ``ledger`` (eligible entries).

    Selection is an exact allowlist lookup over the ledger's eligible hashes;
    no cursor scan is performed and the ledger is the sole input.  Each
    attempted entry consumes exactly one attempt; entries beyond
    ``max_items`` (the per-run auto bound, 1-100) are left untouched, and
    entries at the ledger attempt cap are never attempted.  Candidates
    recovered here stay unresolved until
    :meth:`DeadLetterLedger.mark_graph_promoted` is called with independently
    confirmed graph-promotion evidence.
    """

    retry_limit = normalize_ordinal_retry_limit(ordinal_retry_limit)
    eligible = ledger.eligible_entries()
    if max_items is not None:
        eligible = eligible[: normalize_dead_letter_auto_max_items(max_items)]
    if not eligible:
        return DeadLetterReprocessResult(
            exhausted_session_hashes=tuple(
                entry.session_id_hash
                for entry in ledger.unresolved_entries()
                if entry.state == DEAD_LETTER_STATE_EXHAUSTED
            )
        )
    hashes = [entry.session_id_hash for entry in eligible]
    selection = iter_eligible_session_candidates(
        store,
        project=str(project or ""),
        provider=str(provider or ""),
        limit=len(hashes),
        allowlist_session_hashes=hashes,
        require_tool_evidence=require_tool_evidence,
        ordinal_retry_limit=retry_limit,
        pi_alldocs_enum=pi_alldocs_enum,
    )
    candidate_hashes = {candidate.session_id_hash for candidate in selection.candidates}
    retry_by_hash = {
        str(item.session_id_hash): item for item in selection.retry_later
    }
    exclusion_by_hash: dict[str, str] = {}
    for item in selection.exclusions:
        exclusion_by_hash.setdefault(
            str(item.session_id_hash), str(item.reason_code or "")
        )
    recovered: list[str] = []
    still_unresolved: list[str] = []
    for entry in eligible:
        session_id_hash = entry.session_id_hash
        if session_id_hash in candidate_hashes:
            ledger.record_attempt(
                session_id_hash,
                outcome=DEAD_LETTER_OUTCOME_CANDIDATE_RECOVERED,
                now=now,
            )
            recovered.append(session_id_hash)
        elif session_id_hash in retry_by_hash:
            ledger.record_attempt(
                session_id_hash,
                outcome=DEAD_LETTER_OUTCOME_QUARANTINED,
                item=retry_by_hash[session_id_hash],
                now=now,
            )
        elif session_id_hash in exclusion_by_hash:
            ledger.record_attempt(
                session_id_hash,
                outcome=DEAD_LETTER_OUTCOME_EXCLUDED,
                reason_code=exclusion_by_hash[session_id_hash],
                now=now,
            )
        else:
            ledger.record_attempt(
                session_id_hash,
                outcome=DEAD_LETTER_OUTCOME_NOT_RECOVERED,
                now=now,
            )
        updated = ledger.get(session_id_hash)
        if updated is not None and updated.unresolved:
            still_unresolved.append(session_id_hash)
    return DeadLetterReprocessResult(
        candidates=tuple(selection.candidates),
        attempted_session_hashes=tuple(hashes),
        recovered_session_hashes=tuple(recovered),
        still_unresolved_session_hashes=tuple(still_unresolved),
        exhausted_session_hashes=tuple(
            entry.session_id_hash
            for entry in ledger.unresolved_entries()
            if entry.state == DEAD_LETTER_STATE_EXHAUSTED
        ),
        selection=selection,
    )


__all__ = [
    "DEAD_LETTER_EXHAUSTED_EVENT",
    "DEAD_LETTER_EXHAUSTED_REASON_CODE",
    "DEAD_LETTER_OUTCOME_CANDIDATE_RECOVERED",
    "DEAD_LETTER_OUTCOME_EXCLUDED",
    "DEAD_LETTER_OUTCOME_GRAPH_PROMOTED",
    "DEAD_LETTER_OUTCOME_NOT_RECOVERED",
    "DEAD_LETTER_OUTCOME_QUARANTINED",
    "DEAD_LETTER_SCHEMA_VERSION",
    "DEAD_LETTER_STATE_EXHAUSTED",
    "DEAD_LETTER_STATE_QUARANTINED",
    "DEAD_LETTER_STATE_RESOLVED",
    "DEFAULT_DEAD_LETTER_AUTO_MAX_ITEMS",
    "DEFAULT_MAX_DEAD_LETTER_ATTEMPTS",
    "MAX_DEAD_LETTER_ATTEMPTS",
    "MAX_DEAD_LETTER_AUTO_MAX_ITEMS",
    "DeadLetterEntry",
    "DeadLetterLedger",
    "DeadLetterReprocessResult",
    "emit_dead_letter_exhausted_event",
    "format_dead_letter_exhausted_event",
    "newly_exhausted_entries",
    "normalize_dead_letter_auto_max_items",
    "normalize_dead_letter_max_attempts",
    "reprocess_dead_letter",
]
