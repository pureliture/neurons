"""CouchDB transcript source adapter for the relationship-graph corpus runner.

The adapter presents the CouchDB feed as the same row shapes the ledger SQL
returns. Phase 1/2 extraction and graph writes stay in ``corpus_run``; this
module only selects sessions and translates existing feed parse results into
ledger-compatible rows. No CouchDB write API is ever called here.
"""

from __future__ import annotations

import hashlib
import re
from collections.abc import Mapping, Sequence
from typing import Any

from ..llm_brain_core.pi_compact.couchdb_feed import (
    FEED_EXCLUSION_UNCLASSIFIED,
    CouchSessionCandidate,
    build_source_snapshot,
    iter_eligible_session_candidates,
)
from ..llm_brain_core.pi_compact.timeline import build_session_timeline
from .corpus_sql import SELECT_CHUNKS, SELECT_SESSIONS, SELECT_TOOL_EVENTS, SELECT_TURNS

_REASON_RE = re.compile(r"[a-z][a-z0-9_]{0,95}\Z")


def _hash(value: str) -> str:
    return "sha256:" + hashlib.sha256(value.encode("utf-8")).hexdigest()


class _Rows:
    def __init__(self, rows: Sequence[dict[str, Any]]) -> None:
        self._rows = list(rows)

    def fetchall(self) -> list[dict[str, Any]]:
        return list(self._rows)


def _safe_reason(value: Any) -> str:
    reason = str(value or "")
    return reason if _REASON_RE.fullmatch(reason) else FEED_EXCLUSION_UNCLASSIFIED


def _translate_candidate(
    candidate: CouchSessionCandidate,
) -> tuple[dict[str, Any], list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    """Build ledger-shaped rows from one already parsed CouchDB session.

    The feed has already streamed/spooled each chunk and parsed its turns with
    the shared parser. Only opaque hashes, ordinals, roles and timestamps are
    retained here; transcript bodies are never copied into the result.
    """

    timeline = build_session_timeline(candidate, build_source_snapshot(candidate))
    session_id = candidate.session_id_hash

    turns: list[dict[str, Any]] = []
    turn_id_by_ordinal: dict[int, str] = {}
    for event in timeline.events:
        if event.role not in ("prompt", "response"):
            continue
        turn_id_by_ordinal.setdefault(event.ordinal, event.event_id)
        turns.append(
            {
                "session_id_hash": session_id,
                "turn_id_hash": event.event_id,
                "turn_index": event.ordinal,
                "role": "user" if event.role == "prompt" else "assistant",
                "observed_at": event.observed_at or "",
            }
        )
    turns.sort(key=lambda row: (row["turn_index"], row["turn_id_hash"]))

    events: list[dict[str, Any]] = []
    for event_index, event in enumerate(
        item for item in timeline.events if item.role == "work"
    ):
        parent_id = ""
        for candidate_ordinal in sorted(turn_id_by_ordinal, reverse=True):
            if candidate_ordinal <= event.ordinal:
                parent_id = turn_id_by_ordinal[candidate_ordinal]
                break
        if not parent_id and turns:
            parent_id = turns[0]["turn_id_hash"]
        if not parent_id:
            parent_id = _hash(f"rg-couchdb-work:{session_id}:{event_index}")
        events.append(
            {
                "session_id_hash": session_id,
                "turn_id_hash": parent_id,
                "tool_event_id_hash": event.event_id,
                "event_index": event_index,
                "tool_name": event.tool_name or event.work_kind,
                "event_type": "call",
            }
        )
    events.sort(
        key=lambda row: (
            row["session_id_hash"],
            row["event_index"],
            row["turn_id_hash"],
            row["tool_event_id_hash"],
        )
    )

    chunk_groups: dict[tuple[str, int, int], dict[str, Any]] = {}
    for turn in sorted(candidate.turns, key=lambda item: (item.ordinal, item.chunk_id)):
        chunk_id = turn.chunk_id or _hash(
            f"rg-couchdb-chunk:{session_id}:{turn.chunk_id}:{turn.chunk_body_hash}"
        )
        key = (chunk_id, turn.part_index, turn.part_count)
        entry = chunk_groups.setdefault(
            key,
            {
                "session_id_hash": session_id,
                "provider": candidate.provider,
                "project": candidate.project,
                "chunk_id": chunk_id,
                "turn_start_index": turn.ordinal,
                "turn_end_index": turn.ordinal,
                "part_index": turn.part_index,
                "part_count": turn.part_count,
                "char_end": 0,
            },
        )
        entry["turn_start_index"] = min(entry["turn_start_index"], turn.ordinal)
        entry["turn_end_index"] = max(entry["turn_end_index"], turn.ordinal)
        entry["char_end"] += len(turn.redacted_text.encode("utf-8"))
    chunks = sorted(
        chunk_groups.values(),
        key=lambda row: (
            row["session_id_hash"],
            row["turn_start_index"],
            row["turn_end_index"],
            row["part_index"],
            row["chunk_id"],
        ),
    )

    row = {
        "session_id_hash": session_id,
        "project": candidate.project,
        "provider": candidate.provider,
        "started_at": candidate.observed_at_start,
        "ended_at": candidate.observed_at_end,
        "source_status": "source_locator_private_spool_only",
        "source_locator_hash": candidate.source_locator_hash,
        "source_hash": candidate.source_hash,
    }
    return row, turns, events, chunks


class CouchDBCorpusLedger:
    """Read-only ledger-shaped view over parsed CouchDB transcript sessions."""

    def __init__(
        self,
        store: Any,
        *,
        project: str | None = None,
        limit: int | None = None,
        alldocs_page_size: int = 256,
    ) -> None:
        self.store = store
        self.project = project
        self.limit = limit
        self.alldocs_page_size = alldocs_page_size
        self._loaded = False
        self._sessions: list[dict[str, Any]] = []
        self._turns: dict[str, list[dict[str, Any]]] = {}
        self._events: dict[str, list[dict[str, Any]]] = {}
        self._chunks: dict[str, list[dict[str, Any]]] = {}
        self._exclusions: tuple[str, ...] = ()
        self.queries: list[str] = []

    @property
    def corpus_exclusions(self) -> tuple[str, ...]:
        self._load()
        return self._exclusions

    @property
    def session_order(self) -> tuple[tuple[str, str], ...]:
        self._load()
        return tuple(
            (str(row["project"]), str(row["session_id_hash"])) for row in self._sessions
        )

    def _load(self) -> None:
        if self._loaded:
            return
        self._loaded = True
        # Exact _all_docs ranges and exact-ID reads only: no Mango scan, no
        # broad `iter_by_type` fallback, and no per-session catch-all query.
        selection = iter_eligible_session_candidates(
            self.store,
            project=self.project or "",
            limit=self.limit or 0,
            pi_alldocs_enum=True,
            pi_scan_index=False,
            alldocs_page_size=self.alldocs_page_size,
        )
        self._exclusions = tuple(
            _safe_reason(getattr(item, "reason_code", item)) for item in selection.exclusions
        )
        translated = [_translate_candidate(item) for item in selection.candidates]
        self._sessions = [row for row, _turns, _events, _chunks in translated]
        for row, turns, events, chunks in translated:
            session_id = str(row["session_id_hash"])
            self._turns[session_id] = turns
            self._events[session_id] = events
            self._chunks[session_id] = chunks
        self._sessions.sort(
            key=lambda row: (str(row["project"]), str(row["session_id_hash"]))
        )
        if self.limit is not None:
            self._sessions = self._sessions[: self.limit]

    def execute(self, sql: str, params: Any = None) -> _Rows:
        self.queries.append(str(sql))
        self._load()
        if sql == SELECT_SESSIONS:
            return _Rows(self._sessions)
        if sql == SELECT_TURNS:
            wanted = set(params[0])
            rows = [
                row
                for session_id in sorted(wanted)
                for row in self._turns.get(session_id, ())
            ]
            rows.sort(
                key=lambda row: (
                    row["session_id_hash"],
                    row["turn_index"],
                    row["turn_id_hash"],
                )
            )
            return _Rows(rows)
        if sql == SELECT_TOOL_EVENTS:
            wanted = set(params[0])
            rows = [
                row
                for session_id in sorted(wanted)
                for row in self._events.get(session_id, ())
            ]
            rows.sort(
                key=lambda row: (
                    row["session_id_hash"],
                    row["event_index"],
                    row["turn_id_hash"],
                    row["tool_event_id_hash"],
                )
            )
            return _Rows(rows)
        if sql == SELECT_CHUNKS:
            project, providers, session_ids = params
            provider_set = set(providers)
            wanted = set(session_ids)
            rows = [
                row
                for session_id in sorted(wanted)
                for row in self._chunks.get(session_id, ())
                if row["project"] == project and row["provider"] in provider_set
            ]
            rows.sort(
                key=lambda row: (
                    row["session_id_hash"],
                    row["turn_start_index"],
                    row["turn_end_index"],
                    row["part_index"],
                    row["chunk_id"],
                )
            )
            return _Rows(rows)
        raise AssertionError("unexpected corpus SQL")


__all__ = ["CouchDBCorpusLedger"]
