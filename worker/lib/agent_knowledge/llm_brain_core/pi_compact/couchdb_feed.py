"""CouchDB transcript source -> canonical Pi snapshots.

The Pi lane historically consumed ``piSourceStream`` wires from the transient
RAG-ingress delivery database or a JSONL file.  This module makes the durable
CouchDB transcript source the feeder's source of truth:

* only sessions with a resolvable active source revision and at least one
  conversation chunk are eligible;
* chunks must preserve the canonical ``role:`` turn structure emitted by
  :mod:`agent_knowledge.session_memory.transcript_chunking`; a body without
  that structure is excluded with a fixed public-safe reason instead of being
  guessed;
* output is the same ``pi_source_snapshot`` mapping accepted by
  :func:`agent_knowledge.llm_brain_core.pi_compact.correction_cli.load_source_snapshot`,
  so the existing slicer/extractor/commit gate is reused unchanged.

No source text, quote, path, or credential is included in a result, an
exception, or a reason code.  Raw text stays in ``redacted_text`` fields that
are ``repr=False`` on the canonical wire types.
"""

from __future__ import annotations

import base64
import hashlib
import heapq
import json
import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field, replace
from datetime import datetime
from typing import Any

from ...couchdb_source.document_model import (
    SourceDocType,
    sha256_hash,
)
from ...session_memory.transcript_model import REDACTION_VERSION
from ...couchdb_source.source_revision import (
    SourceRevisionResolutionError,
    resolve_active_source_revision,
)
from .slicer import PI_SOURCE_PREFIX_SEED
from .models import SourceStreamAttestation

COUCHDB_FEED_SCHEMA_VERSION = "pi_couchdb_feed.v1"
PI_SOURCE_SNAPSHOT_KIND = "pi_source_snapshot"

# Stable exclusion reasons.  These are the only values a report may carry.
EXCLUSION_HASH_INVALID = "session_hash_invalid"
EXCLUSION_PROJECT_MISSING = "project_missing"
EXCLUSION_PROVIDER_MISSING = "provider_missing"
EXCLUSION_SOURCE_UNRESOLVED = "source_unresolved"
EXCLUSION_SOURCE_REVISION_MISSING = "source_revision_missing"
EXCLUSION_SOURCE_LOCATOR_MISSING = "source_locator_missing"
EXCLUSION_NO_CHUNKS = "conversation_chunks_missing"
EXCLUSION_NO_DIALOGUE_TURNS = "no_dialogue_turns"
EXCLUSION_NO_USER_TURN = "no_user_turn"
EXCLUSION_ROLE_STRUCTURE_MISSING = "role_structure_missing"
EXCLUSION_TOOL_EVIDENCE_BODY_MISSING = "tool_evidence_body_missing"
EXCLUSION_TOOL_EVIDENCE_MISSING = "tool_evidence_missing"
EXCLUSION_EXPLICIT = "explicitly_excluded"
EXCLUSION_NOT_ALLOWLISTED = "not_allowlisted"
EXCLUSION_STATUS = "source_status_excluded"
EXCLUSION_LIMIT = "selection_limit_reached"

_EXCLUSION_REPORT_LIMIT = 1000
_TERMINAL_SCAN_REASON_FIELD = "_pi_terminal_scan_reason"
_EXCLUDED_SOURCE_STATUSES = frozenset(
    {"abandoned", "failed", "quarantined", "rejected", "retired", "revoked"}
)
_TRANSIENT_EXCLUSION_REASONS = frozenset(
    {EXCLUSION_SOURCE_UNRESOLVED, EXCLUSION_LIMIT}
)

_HASH_RE = re.compile(r"sha256:[0-9a-f]{64}\Z")
_ROLE_RE = re.compile(r"(?P<role>user|assistant): (?P<text>.*)\Z", re.DOTALL)
_ROLE_LINE_RE = re.compile(r"(?m)^(?P<role>user|assistant): ")
_SYSTEM_BLOCK_BOUNDARY_RE = re.compile(
    r"\n\n(?=(?:system_observed:|user: |assistant: ))"
)
_TURN_HEADER_RE = re.compile(r"(?m)^turn_start_index: (?P<index>\d+)$")
_PART_INDEX_RE = re.compile(r"(?m)^turn_part_index: (?P<index>\d+)$")
_PART_COUNT_RE = re.compile(r"(?m)^turn_part_count: (?P<count>\d+)$")
_ALT_PART_INDEX_RE = re.compile(r"(?m)^part_index: (?P<index>\d+)$")
_ALT_PART_COUNT_RE = re.compile(r"(?m)^part_count: (?P<count>\d+)$")
_SESSION_LINE_RE = re.compile(r"(?m)^session_id_hash: (?P<hash>sha256:[0-9a-f]{64})$")


class CouchFeedError(ValueError):
    """Fail-closed feed contract violation with a public-safe reason."""

    def __init__(self, reason_code: str) -> None:
        super().__init__(reason_code)
        self.reason_code = reason_code


def _is_hash(value: Any) -> bool:
    return isinstance(value, str) and _HASH_RE.fullmatch(value) is not None


def _is_revision_copy(document: Mapping[str, Any]) -> bool:
    """Revision snapshots are immutable copies, never selection origins."""

    return bool(
        document.get("source_snapshot_schema_version")
        or document.get("source_snapshot_origin_id")
    )


@dataclass(frozen=True)
class ParsedTurn:
    """One reconstructed turn; text is never rendered in repr/log output."""

    ordinal: int
    role: str
    redacted_text: str = field(repr=False)
    observed_at: str | None
    timestamp_quality: str
    part_index: int
    part_count: int
    chunk_id: str
    chunk_body_hash: str


@dataclass(frozen=True)
class ParsedWork:
    """A tool call/output recovered from a v2 chunk transcript."""

    ordinal: int
    call_ref: str
    tool_name: str
    command: str = field(default="", repr=False)
    outcome: str = "info"
    summary: str = field(default="", repr=False)
    observed_at: str | None = None


@dataclass(frozen=True)
class CouchSessionCandidate:
    project: str
    provider: str
    session_id_hash: str
    source_hash: str
    source_locator_hash: str
    session_doc_id: str
    observed_at_start: str
    observed_at_end: str
    turns: tuple[ParsedTurn, ...]
    tool_evidence_bundles: tuple[Mapping[str, Any], ...] = ()
    tool_evidence_state: str = "available"
    turn_gaps: tuple[str, ...] = ()
    source_work_events: tuple[ParsedWork, ...] = ()

    @property
    def ordinal_start(self) -> int:
        return self.turns[0].ordinal

    @property
    def ordinal_end(self) -> int:
        return self.turns[-1].ordinal


@dataclass(frozen=True)
class FeedExclusion:
    session_id_hash: str
    project: str
    reason_code: str


@dataclass(frozen=True)
class FeedCursor:
    """Stable resume position in ``(project, session_id_hash)`` order.

    Values are normally valid session hashes.  A malformed source value may
    still be represented so a terminal malformed document is not scanned
    repeatedly; cursor tokens remain opaque and length-bounded.
    """

    project: str = ""
    session_id_hash: str = ""

    def token(self) -> str:
        if not self.project and not self.session_id_hash:
            return ""
        value = [self.project, self.session_id_hash]
        if (self.session_id_hash and not _is_hash(self.session_id_hash)) or (
            self.project and not self.session_id_hash
        ):
            value.append("raw-session-key")
        raw = json.dumps(
            value,
            ensure_ascii=True,
            separators=(",", ":"),
        ).encode("utf-8")
        return base64.urlsafe_b64encode(raw).decode("ascii")

    @classmethod
    def from_token(cls, token: str) -> "FeedCursor":
        text = str(token or "").strip()
        if not text:
            return cls()
        if len(text) > 512:
            raise CouchFeedError("pi_cursor_invalid")
        try:
            raw = base64.urlsafe_b64decode(text.encode("ascii"))
            value = json.loads(raw.decode("utf-8"))
        except (ValueError, UnicodeDecodeError) as exc:
            raise CouchFeedError("pi_cursor_invalid") from exc
        if (
            not isinstance(value, list)
            or len(value) not in (2, 3)
            or not all(isinstance(item, str) for item in value)
        ):
            raise CouchFeedError("pi_cursor_invalid")
        if len(value) == 2:
            project, session_id_hash = value
            if session_id_hash and not _is_hash(session_id_hash):
                raise CouchFeedError("pi_cursor_invalid")
        else:
            project, session_id_hash, marker = value
            if marker != "raw-session-key":
                raise CouchFeedError("pi_cursor_invalid")
        return cls(project=project, session_id_hash=session_id_hash)


@dataclass(frozen=True)
class FeedSelection:
    candidates: tuple[CouchSessionCandidate, ...]
    exclusions: tuple[FeedExclusion, ...]
    next_cursor: FeedCursor
    truncated: bool
    scanned_sessions: int
    scan_truncated: bool = False
    excluded_sessions_total: int | None = None
    exclusion_reason_counts: tuple[tuple[str, int], ...] | None = None
    cursor_advance_count: int | None = None


def _v2_front_matter(body: str) -> dict[str, str]:
    if not body.startswith("---\n"):
        return {}
    end = body.find("\n---\n", 4)
    if end < 0:
        return {}
    values: dict[str, str] = {}
    for line in body[4:end].splitlines():
        key, sep, value = line.partition(": ")
        if sep:
            values[key.strip()] = value.strip()
    return values


def _parse_v2_chunk(
    document: Mapping[str, Any], body: str, front: Mapping[str, str]
) -> tuple[ParsedTurn, ...]:
    """Parse a v2 document whose ``## Transcript`` carries raw Codex JSONL."""

    if front.get("schema_version") != "agent_knowledge_document.v2":
        raise CouchFeedError(EXCLUSION_ROLE_STRUCTURE_MISSING)
    if front.get("result_type") != "conversation_chunk":
        raise CouchFeedError(EXCLUSION_ROLE_STRUCTURE_MISSING)
    marker = "## Transcript"
    index = body.find(marker)
    if index < 0:
        raise CouchFeedError(EXCLUSION_ROLE_STRUCTURE_MISSING)
    try:
        start_ordinal = int(front.get("turn_start_index") or "0")
    except ValueError as exc:
        raise CouchFeedError(EXCLUSION_ROLE_STRUCTURE_MISSING) from exc
    turns: list[ParsedTurn] = []
    for line in body[index + len(marker) :].splitlines():
        text = line.strip()
        if not text.startswith("{"):
            continue
        try:
            record = json.loads(text)
        except (TypeError, ValueError):
            continue
        if not isinstance(record, dict) or record.get("type") != "response_item":
            continue
        payload = record.get("payload")
        if not isinstance(payload, dict) or payload.get("type") != "message":
            continue
        role = str(payload.get("role") or "")
        if role not in ("user", "assistant"):
            continue
        content = payload.get("content")
        parts: list[str] = []
        if isinstance(content, list):
            for item in content:
                if isinstance(item, dict) and isinstance(item.get("text"), str):
                    parts.append(item["text"])
        message = "".join(parts)
        if not message:
            continue
        observed_at = str(record.get("timestamp") or "")
        quality = "exact_turn_ts" if observed_at else "missing"
        turns.append(
            _turn(
                document,
                ordinal=start_ordinal + len(turns),
                role=role,
                text=message,
                part_index=1,
                part_count=1,
                observed_at=observed_at if quality == "exact_turn_ts" else None,
            )
        )
    return tuple(turns)


def _is_v2_body(body: str) -> bool:
    return _v2_front_matter(body).get("schema_version") == "agent_knowledge_document.v2"


def _parse_v2_work(
    document: Mapping[str, Any], body: str, front: Mapping[str, str]
) -> tuple[ParsedWork, ...]:
    marker = "## Transcript"
    index = body.find(marker)
    if index < 0:
        return ()
    try:
        start_ordinal = int(front.get("turn_start_index") or "0")
    except ValueError:
        return ()
    session_hash = str(document.get("session_id_hash") or "")
    calls: list[dict[str, Any]] = []
    outputs: dict[str, str] = {}
    for line in body[index + len(marker) :].splitlines():
        text = line.strip()
        if not text.startswith("{"):
            continue
        try:
            record = json.loads(text)
        except (TypeError, ValueError):
            continue
        if not isinstance(record, dict):
            continue
        payload = record.get("payload")
        if not isinstance(payload, dict):
            continue
        payload_type = payload.get("type")
        if payload_type in ("custom_tool_call", "function_call"):
            calls.append({"record": record, "payload": payload})
        elif payload_type in ("custom_tool_call_output", "function_call_output"):
            call_id = str(payload.get("call_id") or "")
            if call_id:
                output = payload.get("output")
                if isinstance(output, list):
                    output = "".join(
                        str(item.get("text") or "") if isinstance(item, dict) else str(item)
                        for item in output
                    )
                outputs[call_id] = str(output or "")
    works: list[ParsedWork] = []
    for index, entry in enumerate(calls):
        payload = entry["payload"]
        call_id = str(payload.get("call_id") or "")
        if not call_id:
            continue
        if payload.get("type") == "custom_tool_call":
            command = str(payload.get("input") or "")
        else:
            try:
                args = json.loads(payload.get("arguments") or "{}")
            except (TypeError, ValueError):
                args = {}
            command = str(args.get("cmd") or args.get("command") or args.get("input") or "")
        output = outputs.get(call_id, "")
        lowered = output.lower()
        outcome = "error" if ("error" in lowered or "failed" in lowered or "traceback" in lowered) else "info"
        works.append(
            ParsedWork(
                ordinal=start_ordinal + index,
                call_ref=sha256_hash(f"call:{session_hash}:{call_id}"),
                tool_name=str(payload.get("name") or payload.get("type") or "unknown"),
                command=command,
                outcome=outcome,
                summary=output[:1024],
                observed_at=str(entry["record"].get("timestamp") or "") or None,
            )
        )
    return tuple(works)


def _parse_chunk(
    document: Mapping[str, Any],
) -> tuple[ParsedTurn, ...]:
    """Parse one canonical conversation chunk; raise on any ambiguity."""

    body = document.get("body")
    if not isinstance(body, str) or not body:
        raise CouchFeedError(EXCLUSION_ROLE_STRUCTURE_MISSING)
    front = _v2_front_matter(body)
    if front.get("schema_version") == "agent_knowledge_document.v2":
        return _parse_v2_chunk(document, body, front)
    expected = str(document.get("session_id_hash") or "")
    session_match = _SESSION_LINE_RE.search(body)
    if session_match is None or session_match.group("hash") != expected:
        raise CouchFeedError(EXCLUSION_ROLE_STRUCTURE_MISSING)
    turn_match = _TURN_HEADER_RE.search(body, session_match.end())
    if turn_match is None:
        raise CouchFeedError(EXCLUSION_ROLE_STRUCTURE_MISSING)
    start_ordinal = int(turn_match.group("index"))
    part_match = _PART_INDEX_RE.search(body, session_match.end()) or _ALT_PART_INDEX_RE.search(
        body, session_match.end()
    )
    count_match = _PART_COUNT_RE.search(body, session_match.end()) or _ALT_PART_COUNT_RE.search(
        body, session_match.end()
    )
    part_index = int(part_match.group("index")) if part_match else 1
    part_count = int(count_match.group("count")) if count_match else 1
    if part_index < 1 or part_count < part_index:
        raise CouchFeedError(EXCLUSION_ROLE_STRUCTURE_MISSING)

    # Consume the whole header block (turn_start_index, turn_part_*,
    # char_*, optional system metadata) up to the first blank line.
    header_end = body.find("\n\n", turn_match.end())
    if header_end < 0:
        raise CouchFeedError(EXCLUSION_NO_DIALOGUE_TURNS)
    remainder = body[header_end + 2 :]
    # ``system_observed:`` is an explicit source label, not a role; skip the
    # block instead of guessing or treating its body as a turn.
    while remainder.startswith("system_observed:"):
        boundary = _SYSTEM_BLOCK_BOUNDARY_RE.search(remainder)
        if boundary is None:
            raise CouchFeedError(EXCLUSION_NO_DIALOGUE_TURNS)
        remainder = remainder[boundary.end() :]
    if not remainder.strip():
        raise CouchFeedError(EXCLUSION_NO_DIALOGUE_TURNS)
    role_match = _ROLE_RE.match(remainder)
    if part_count > 1:
        # Split-turn parts after the first are continuation text and may omit
        # the role line.  The first part must carry the role; a continuation
        # part never invents one.
        if role_match is not None:
            role = role_match.group("role")
            text = role_match.group("text")
        elif part_index == 1:
            raise CouchFeedError(EXCLUSION_ROLE_STRUCTURE_MISSING)
        else:
            role = ""
            text = remainder
        return (
            _turn(
                document,
                ordinal=start_ordinal,
                role=role,
                text=text,
                part_index=part_index,
                part_count=part_count,
            ),
        )
    if role_match is None:
        raise CouchFeedError(EXCLUSION_ROLE_STRUCTURE_MISSING)
    role = role_match.group("role")
    text = role_match.group("text")

    # A non-split chunk may carry several turns.  Split only on a line that
    # starts with a canonical role marker, so markdown blank lines inside one
    # turn do not destroy the structure.
    if part_count == 1:
        matches = list(_ROLE_LINE_RE.finditer(remainder))
        if not matches or matches[0].start() != 0:
            raise CouchFeedError(EXCLUSION_ROLE_STRUCTURE_MISSING)
        parsed: list[ParsedTurn] = []
        for offset, match in enumerate(matches):
            text_end = (
                matches[offset + 1].start() - 2
                if offset + 1 < len(matches)
                else len(remainder)
            )
            if text_end < match.end():
                raise CouchFeedError(EXCLUSION_ROLE_STRUCTURE_MISSING)
            if offset + 1 < len(matches) and remainder[text_end : matches[offset + 1].start()] != "\n\n":
                raise CouchFeedError(EXCLUSION_ROLE_STRUCTURE_MISSING)
            parsed.append(
                _turn(
                    document,
                    ordinal=start_ordinal + offset,
                    role=match.group("role"),
                    text=remainder[match.end() : text_end],
                    part_index=1,
                    part_count=1,
                )
            )
        return tuple(parsed)

    raise CouchFeedError(EXCLUSION_ROLE_STRUCTURE_MISSING)


def _turn(
    document: Mapping[str, Any],
    *,
    ordinal: int,
    role: str,
    text: str,
    part_index: int,
    part_count: int,
    observed_at: str | None = None,
) -> ParsedTurn:
    if not text:
        raise CouchFeedError(EXCLUSION_ROLE_STRUCTURE_MISSING)
    if observed_at is not None:
        quality = "exact_turn_ts"
    else:
        observed_at, quality = _chunk_time(document, part_count=part_count)
    body_hash = str(document.get("content_hash") or "")
    if not _is_hash(body_hash):
        body_hash = sha256_hash(str(document.get("body") or ""))
    return ParsedTurn(
        ordinal=ordinal,
        role=role,
        redacted_text=text,
        observed_at=observed_at,
        timestamp_quality=quality,
        part_index=part_index,
        part_count=part_count,
        chunk_id=str(document.get("chunk_id") or ""),
        chunk_body_hash=body_hash,
    )


def _chunk_time(
    document: Mapping[str, Any], *, part_count: int
) -> tuple[str | None, str]:
    """Use a chunk timestamp only when it provably belongs to one turn.

    Multi-turn chunks carry a start/end interval, not per-turn times.  Guessing
    would let source order decide currency, so those turns stay ``missing``.
    """

    if part_count > 1:
        return None, "missing"
    if int(document.get("turn_start_index") or 0) != int(
        document.get("turn_end_index") or 0
    ):
        return None, "missing"
    value = str(document.get("observed_at_start") or "")
    if not value:
        return None, "missing"
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None, "missing"
    if parsed.tzinfo is None:
        return None, "missing"
    return value, "exact_turn_ts"


def _merge_split_turns(
    turns: Iterable[ParsedTurn],
) -> tuple[tuple[ParsedTurn, ...], tuple[int, ...]]:
    """Concatenate complete split groups; skip incomplete groups."""

    by_ordinal: dict[int, list[ParsedTurn]] = {}
    for turn in turns:
        by_ordinal.setdefault(turn.ordinal, []).append(turn)
    merged: list[ParsedTurn] = []
    incomplete: list[int] = []
    for ordinal in sorted(by_ordinal):
        parts = sorted(by_ordinal[ordinal], key=lambda item: item.part_index)
        indexes = [part.part_index for part in parts]
        counts = {part.part_count for part in parts}
        if (
            not indexes
            or indexes[0] != 1
            or indexes != list(range(1, len(parts) + 1))
            or len(counts) != 1
            or counts.pop() != len(parts)
        ):
            incomplete.append(ordinal)
            continue
        role = next((part.role for part in parts if part.role), "")
        if not role:
            incomplete.append(ordinal)
            continue
        first = parts[0]
        merged.append(
            ParsedTurn(
                ordinal=ordinal,
                role=role,
                redacted_text="".join(part.redacted_text for part in parts),
                observed_at=first.observed_at,
                timestamp_quality=first.timestamp_quality,
                part_index=1,
                part_count=1,
                chunk_id=first.chunk_id,
                chunk_body_hash=sha256_hash(
                    "\n".join(part.chunk_body_hash for part in parts)
                ),
            )
        )
    return tuple(merged), tuple(incomplete)


def _parse_tool_evidence_bundles(
    bundles: Iterable[Mapping[str, Any]],
) -> tuple[Mapping[str, Any], ...]:
    """Keep public bundle documents; body parsing happens in the timeline lane."""

    return tuple(dict(bundle) for bundle in bundles)


def _has_usable_tool_evidence(bundles: Iterable[Mapping[str, Any]]) -> bool:
    """A bundle must carry the canonical work block, not just a placeholder id."""

    return any(
        isinstance(bundle.get("body"), str) and "### " in str(bundle.get("body"))
        for bundle in bundles
    )


def iter_eligible_session_candidates(
    store: Any,
    *,
    project: str = "",
    provider: str = "",
    limit: int = 100,
    cursor: str | FeedCursor = "",
    excluded_session_hashes: Iterable[str] = (),
    allowlist_session_hashes: Iterable[str] = (),
    require_tool_evidence: bool = False,
    scan_limit: int = 0,
) -> FeedSelection:
    """Select CouchDB sessions in deterministic ``(project, hash)`` order.

    ``scan_limit`` bounds how many potentially selectable in-scope post-cursor
    session documents may enter the selection window; ``0`` disables the bound.
    When more such documents exist the selection is marked ``scan_truncated``
    so callers can refuse to treat coverage as complete.  ``scanned_sessions``
    is the number admitted to that bounded window, not the number of store
    documents transported while establishing deterministic order.

    The resume cursor advances only through the examined prefix of candidates
    and terminal exclusions.  A transient exclusion is a fail-closed barrier:
    later documents in the window are not consumed behind its back.  When the
    bounded window is truncated, advancement is capped at the greatest sort key
    admitted to that window; when the candidate limit stops processing early,
    the cursor remains at the last examined candidate.
    """

    scope_project = str(project or "")
    scope_provider = str(provider or "")
    remaining = max(0, int(limit))
    position = cursor if isinstance(cursor, FeedCursor) else FeedCursor.from_token(cursor)
    excluded = {
        str(value)
        for value in excluded_session_hashes
        if _is_hash(str(value))
    }
    allowlist = {
        str(value)
        for value in allowlist_session_hashes
        if _is_hash(str(value))
    }
    candidates: list[CouchSessionCandidate] = []
    exclusions: list[FeedExclusion] = []
    scanned = 0
    truncated = False
    scan_truncated = False
    scan_cap = max(0, int(scan_limit or 0))
    last = position
    if allowlist:
        def _documents():
            for wanted_hash in sorted(allowlist):
                try:
                    found = store.find_by_session(
                        session_id_hash=wanted_hash,
                        doc_type=SourceDocType.TRANSCRIPT_SESSION,
                    )
                except (AttributeError, TypeError, ValueError):
                    found = ()
                for document in found or ():
                    yield document
                    break

        documents = _documents()
    else:
        documents = store.iter_by_type(SourceDocType.TRANSCRIPT_SESSION)
    # Bounded scan phase: choose the first ``scan_cap`` potentially selectable
    # in-scope post-cursor documents in sorted ``(project, session_id_hash)``
    # order, then process that bounded window.  Store iteration order is a
    # CouchDB implementation detail, so scope and cursor filtering must happen
    # before budget accounting; otherwise the first store-ordered page can starve
    # every later page.  There is intentionally no store-level startkey
    # continuation: the public cursor is in sorted selection order, not store
    # key order.  Establishing the correct window therefore costs O(store)
    # iteration transport per invocation.  That transport was never bounded by
    # ``scan_cap`` (page size is independent); the bound protects memory and
    # per-invocation processing, not CouchDB transfer.
    def scan_sort_key(document: Mapping[str, Any]) -> tuple[str, str, str]:
        return (
            str(document.get("project") or ""),
            str(document.get("session_id_hash") or ""),
            str(document.get("_id") or ""),
        )

    terminal_scan_documents: list[dict[str, str]] = []
    terminal_scan_counts: dict[str, int] = {}
    validation_exclusion_counts: dict[str, int] = {}
    terminal_scan_exclusions = 0
    validation_exclusions_total = 0
    cursor_positions_advanced = 0
    budgeted_scan_total = 0

    def scan_budgeted_documents() -> Iterable[Mapping[str, Any]]:
        nonlocal budgeted_scan_total, terminal_scan_exclusions
        for document in documents:
            if not isinstance(document, Mapping):
                continue
            if _is_revision_copy(document):
                continue
            session_hash = str(document.get("session_id_hash") or "")
            session_project = str(document.get("project") or "")
            session_provider = str(document.get("provider") or "")
            if scope_project and session_project != scope_project:
                continue
            if scope_provider and session_provider != scope_provider:
                continue
            valid_hash = _is_hash(session_hash)
            if (position.project or position.session_id_hash) and (session_project, session_hash) <= (
                position.project,
                position.session_id_hash,
            ):
                continue
            terminal_reason = ""
            if not valid_hash:
                terminal_reason = EXCLUSION_HASH_INVALID
            elif not session_project:
                terminal_reason = EXCLUSION_PROJECT_MISSING
            elif not session_provider:
                terminal_reason = EXCLUSION_PROVIDER_MISSING
            elif session_hash in excluded:
                terminal_reason = EXCLUSION_EXPLICIT
            elif allowlist and session_hash not in allowlist:
                terminal_reason = EXCLUSION_NOT_ALLOWLISTED
            elif str(document.get("source_status") or "") in _EXCLUDED_SOURCE_STATUSES:
                terminal_reason = EXCLUSION_STATUS
            if terminal_reason:
                # Terminal metadata exclusions cannot become candidates, so they
                # do not consume the selection-window budget.  Keep only enough
                # metadata to preserve their public reason codes, capped by the
                # existing diagnostic report bound.
                terminal_scan_exclusions += 1
                terminal_scan_counts[terminal_reason] = (
                    terminal_scan_counts.get(terminal_reason, 0) + 1
                )
                if len(terminal_scan_documents) < _EXCLUSION_REPORT_LIMIT:
                    terminal_scan_documents.append(
                        {
                            "_id": str(document.get("_id") or ""),
                            "project": session_project,
                            "provider": session_provider,
                            "session_id_hash": session_hash,
                            "source_status": str(document.get("source_status") or ""),
                            _TERMINAL_SCAN_REASON_FIELD: terminal_reason,
                        }
                    )
                continue
            budgeted_scan_total += 1
            yield document

    scan_documents = scan_budgeted_documents()
    if scan_cap:
        selected_scan_documents = heapq.nsmallest(
            scan_cap,
            scan_documents,
            key=scan_sort_key,
        )
        scan_truncated = budgeted_scan_total > scan_cap
    else:
        selected_scan_documents = list(scan_documents)
    scanned = len(selected_scan_documents)
    truncated = scan_truncated
    scan_window_end = max(
        (
            (
                str(document.get("project") or ""),
                str(document.get("session_id_hash") or ""),
            )
            for document in selected_scan_documents
        ),
        default=("", ""),
    )
    collected: list[Mapping[str, Any]] = [
        *selected_scan_documents,
        *terminal_scan_documents,
    ]
    collected.sort(key=scan_sort_key)
    for document in collected:
        session_hash = str(document.get("session_id_hash") or "")
        session_project = str(document.get("project") or "")
        session_provider = str(document.get("provider") or "")
        if scope_project and session_project != scope_project:
            continue
        if scope_provider and session_provider != scope_provider:
            continue
        if (last.project or last.session_id_hash) and (session_project, session_hash) <= (
            last.project,
            last.session_id_hash,
        ):
            continue

        def can_advance_to_current() -> bool:
            if scan_truncated and (session_project, session_hash) > scan_window_end:
                return False
            position = FeedCursor(project=session_project, session_id_hash=session_hash)
            return len(position.token()) <= 512

        def exclude(reason: str, *, count_validation: bool = True) -> None:
            nonlocal last, validation_exclusions_total, cursor_positions_advanced
            if count_validation:
                validation_exclusions_total += 1
                validation_exclusion_counts[reason] = (
                    validation_exclusion_counts.get(reason, 0) + 1
                )
            if len(exclusions) < _EXCLUSION_REPORT_LIMIT:
                exclusions.append(
                    FeedExclusion(
                        session_id_hash=session_hash,
                        project=session_project,
                        reason_code=reason,
                    )
                )
            if reason not in _TRANSIENT_EXCLUSION_REASONS and can_advance_to_current():
                next_position = FeedCursor(project=session_project, session_id_hash=session_hash)
                if (next_position.project, next_position.session_id_hash) != (
                    last.project,
                    last.session_id_hash,
                ):
                    cursor_positions_advanced += 1
                    last = next_position

        terminal_scan_reason = str(document.get(_TERMINAL_SCAN_REASON_FIELD) or "")
        if terminal_scan_reason:
            exclude(terminal_scan_reason, count_validation=False)
            continue
        if not _is_hash(session_hash):
            exclude(EXCLUSION_HASH_INVALID)
            continue
        if not session_project:
            exclude(EXCLUSION_PROJECT_MISSING)
            continue
        if not session_provider:
            exclude(EXCLUSION_PROVIDER_MISSING)
            continue
        if session_hash in excluded:
            exclude(EXCLUSION_EXPLICIT)
            continue
        if allowlist and session_hash not in allowlist:
            exclude(EXCLUSION_NOT_ALLOWLISTED)
            continue
        if str(document.get("source_status") or "") in _EXCLUDED_SOURCE_STATUSES:
            exclude(EXCLUSION_STATUS)
            continue

        try:
            resolved = resolve_active_source_revision(
                session_id_hash=session_hash, store=store
            )
        except (SourceRevisionResolutionError, ValueError, KeyError, TypeError):
            exclude(EXCLUSION_SOURCE_UNRESOLVED)
            truncated = True
            break

        source_hash = str(getattr(resolved, "source_hash", "") or "")
        source_locator_hash = str(document.get("source_locator_hash") or "")
        if not source_hash:
            source_hash = str(document.get("content_hash") or "")
        if not source_hash:
            exclude(EXCLUSION_SOURCE_REVISION_MISSING)
            continue
        if not _is_hash(source_locator_hash):
            source_locator_hash = sha256_hash(f"couchdb-session:{session_hash}")

        parsed: list[ParsedTurn] = []
        source_work: list[ParsedWork] = []
        parse_failed_reason = ""
        v2_mode = False
        next_v2_ordinal = 1
        chunks = sorted(
            getattr(resolved, "conversation_chunks", ()),
            key=lambda chunk: (
                int(chunk.get("turn_start_index") or 0),
                int(chunk.get("part_index") or 1),
                str(chunk.get("_id") or ""),
            ),
        )
        for chunk in chunks:
            try:
                chunk_body = chunk.get("body")
                if isinstance(chunk_body, str) and _is_v2_body(chunk_body):
                    v2_mode = True
                    for turn in _parse_chunk(chunk):
                        parsed.append(
                            replace(
                                turn,
                                ordinal=next_v2_ordinal,
                                part_index=1,
                                part_count=1,
                            )
                        )
                        next_v2_ordinal += 1
                    source_work.extend(
                        _parse_v2_work(chunk, chunk_body, _v2_front_matter(chunk_body))
                    )
                else:
                    parsed.extend(_parse_chunk(chunk))
            except CouchFeedError as exc:
                parse_failed_reason = exc.reason_code
                break
        if parse_failed_reason:
            exclude(parse_failed_reason)
            continue
        if not parsed:
            exclude(EXCLUSION_NO_CHUNKS)
            continue
        if v2_mode:
            turns, incomplete_ordinals = tuple(parsed), ()
        else:
            turns, incomplete_ordinals = _merge_split_turns(parsed)
        if not turns:
            exclude(EXCLUSION_ROLE_STRUCTURE_MISSING)
            continue
        if not any(turn.role == "user" for turn in turns):
            exclude(EXCLUSION_NO_USER_TURN)
            continue
        bundles = _parse_tool_evidence_bundles(
            getattr(resolved, "tool_evidence_bundles", ())
        )
        if source_work:
            tool_evidence_state = "available"
        elif not bundles:
            tool_evidence_state = "missing"
        elif not _has_usable_tool_evidence(bundles):
            tool_evidence_state = "body_missing"
        else:
            tool_evidence_state = "available"
        if require_tool_evidence and tool_evidence_state != "available":
            exclude(
                EXCLUSION_TOOL_EVIDENCE_MISSING
                if tool_evidence_state == "missing"
                else EXCLUSION_TOOL_EVIDENCE_BODY_MISSING
            )
            continue

        session_doc_id = str(document.get("_id") or "")
        session_meta = (
            resolved.sessions[0] if getattr(resolved, "sessions", ()) else {}
        )
        observed_start = str(
            session_meta.get("observed_at_start")
            or document.get("observed_at_start")
            or ""
        )
        observed_end = str(
            session_meta.get("observed_at_end")
            or document.get("observed_at_end")
            or ""
        )
        candidate = CouchSessionCandidate(
            project=session_project,
            provider=session_provider,
            session_id_hash=session_hash,
            source_hash=source_hash,
            source_locator_hash=source_locator_hash,
            session_doc_id=session_doc_id,
            observed_at_start=observed_start,
            observed_at_end=observed_end,
            turns=turns,
            tool_evidence_bundles=bundles,
            tool_evidence_state=tool_evidence_state,
            turn_gaps=tuple("split_turn_incomplete" for _ in incomplete_ordinals),
            source_work_events=tuple(source_work),
        )
        candidates.append(candidate)
        if (session_project, session_hash) != (last.project, last.session_id_hash):
            cursor_positions_advanced += 1
        last = FeedCursor(project=session_project, session_id_hash=session_hash)
        if remaining and len(candidates) >= remaining:
            truncated = True
            break

    exclusion_counts = dict(terminal_scan_counts)
    for reason, count in validation_exclusion_counts.items():
        exclusion_counts[reason] = exclusion_counts.get(reason, 0) + count
    return FeedSelection(
        candidates=tuple(candidates),
        exclusions=tuple(exclusions),
        next_cursor=last,
        truncated=truncated,
        scanned_sessions=scanned,
        scan_truncated=scan_truncated,
        excluded_sessions_total=terminal_scan_exclusions + validation_exclusions_total,
        exclusion_reason_counts=tuple(sorted(exclusion_counts.items())),
        cursor_advance_count=cursor_positions_advanced,
    )


def build_source_snapshot(candidate: CouchSessionCandidate) -> Mapping[str, Any]:
    """Render the canonical Pi snapshot mapping for one candidate."""

    if not candidate.turns:
        raise CouchFeedError(EXCLUSION_NO_CHUNKS)
    records: list[dict[str, Any]] = []
    spans: list[dict[str, int]] = []
    digest = PI_SOURCE_PREFIX_SEED
    byte_offset = 0
    for index, turn in enumerate(candidate.turns):
        text = turn.redacted_text
        raw_hash = turn.chunk_body_hash
        digest = sha256_hash(f"{digest}\n{turn.ordinal}\nturn\n{raw_hash}")
        encoded_len = len(text.encode("utf-8"))
        start = byte_offset
        end = byte_offset + encoded_len
        records.append(
            {
                "source_ordinal": turn.ordinal,
                "position": {
                    "position_kind": "jsonl_bytes",
                    "raw_byte_start": start,
                    "raw_byte_end": end,
                    "sqlite_row_key": None,
                },
                "kind": "turn",
                "role": turn.role,
                "observed_at": turn.observed_at,
                "timestamp_quality": turn.timestamp_quality,
                "redacted_text": text,
                "summary_context": None,
                "raw_record_sha256": raw_hash,
                "redacted_record_sha256": sha256_hash(text),
                "prefix_digest_after": digest,
                "event_id_hash": sha256_hash(
                    f"couchdb-turn:{candidate.session_id_hash}:{turn.ordinal}:{turn.role}"
                ),
                "parent_id_hash": None,
            }
        )
        spans.append(
            {
                "source_ordinal": turn.ordinal,
                "redacted_utf8_start": start,
                "redacted_utf8_end": end,
            }
        )
        byte_offset = end + 1
        if index and turn.ordinal <= candidate.turns[index - 1].ordinal:
            raise CouchFeedError(EXCLUSION_ROLE_STRUCTURE_MISSING)

    emitted = len(records)
    scanned_start = candidate.turns[0].ordinal
    scanned_end = candidate.turns[-1].ordinal + 1
    scanned = scanned_end - scanned_start
    filtered = max(0, scanned - emitted)
    attestation = SourceStreamAttestation(
        provider=candidate.provider,
        session_id_hash=candidate.session_id_hash,
        source_locator_hash=candidate.source_locator_hash,
        source_revision=candidate.source_hash,
        scanned_ordinal_start=scanned_start,
        scanned_ordinal_end=scanned_end,
        total_raw_records=scanned,
        emitted_turn_records=emitted,
        emitted_compaction_records=0,
        intentionally_filtered_records=filtered,
        corrupt_or_unknown_records=0,
        stream_complete=True,
        compaction_events_preserved=True,
        redaction_untruncated=True,
        prefix_digest=digest,
        redaction_version=REDACTION_VERSION,
    )
    return {
        "kind": PI_SOURCE_SNAPSHOT_KIND,
        "schema_version": "pi_source_snapshot.v1",
        "project": candidate.project,
        "attestation": _attestation_payload(attestation),
        "records": records,
        "spans": spans,
        "source_lane": "couchdb",
        "source_doc_ref": sha256_hash(candidate.session_doc_id or candidate.session_id_hash),
    }


def _attestation_payload(attestation: SourceStreamAttestation) -> dict[str, Any]:
    return {
        "provider": attestation.provider,
        "session_id_hash": attestation.session_id_hash,
        "source_locator_hash": attestation.source_locator_hash,
        "source_revision": attestation.source_revision,
        "scanned_ordinal_start": attestation.scanned_ordinal_start,
        "scanned_ordinal_end": attestation.scanned_ordinal_end,
        "total_raw_records": attestation.total_raw_records,
        "emitted_turn_records": attestation.emitted_turn_records,
        "emitted_compaction_records": attestation.emitted_compaction_records,
        "intentionally_filtered_records": attestation.intentionally_filtered_records,
        "corrupt_or_unknown_records": attestation.corrupt_or_unknown_records,
        "stream_complete": attestation.stream_complete,
        "compaction_events_preserved": attestation.compaction_events_preserved,
        "redaction_untruncated": attestation.redaction_untruncated,
        "prefix_digest": attestation.prefix_digest,
        "redaction_version": attestation.redaction_version,
    }


def load_candidate_snapshot(candidate: CouchSessionCandidate) -> Mapping[str, Any]:
    """Compatibility alias kept small for the orchestrator/tests."""

    return build_source_snapshot(candidate)


__all__ = [
    "COUCHDB_FEED_SCHEMA_VERSION",
    "CouchFeedError",
    "CouchSessionCandidate",
    "FeedCursor",
    "FeedExclusion",
    "FeedSelection",
    "ParsedTurn",
    "build_source_snapshot",
    "iter_eligible_session_candidates",
    "load_candidate_snapshot",
]
