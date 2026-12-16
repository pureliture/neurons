"""Deterministic prompt/work/response timeline for the Pi graph.

A timeline is built from the same CouchDB-backed snapshot the Pi fact
extractor consumes plus the session's public-safe tool-evidence bundles.  It
contains **no verbatim transcript text**: prompt/response events carry source
locators and content hashes, and their searchable text is populated later from
PG-verified Pi facts by the Neo4j promotion step.  Work events carry the
already-redacted tool summary because that summary is the evidence itself.

Event identity is content-addressed, so a re-feed of the same source revision
is idempotent and a changed revision produces new event ids without rewriting
an old event in place.
"""

from __future__ import annotations

import hashlib
import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from typing import Any, Literal

from .._util import public_safe_text
from .couchdb_feed import CouchSessionCandidate
from .models import SourceStreamAttestation

TimelineRole = Literal["prompt", "work", "response"]

_WORK_BLOCK_RE = re.compile(
    r"^### (?P<index>\d+) (?P<category>[^/\n]+)/(?P<outcome>[^\n]+)\n"
    r"- tool:[ \t]*(?P<tool>.*?)\n"
    r"- command:[ \t]*(?P<command>.*?)\n"
    r"(?:- observed_at:[ \t]*(?P<observed_at>[^\n]*)\n)?"
    r"- result:[ \t]*(?P<result>.*?)(?=\n### |\Z)",
    re.MULTILINE | re.DOTALL,
)
_MAX_SUMMARY_CHARS = 2048


@dataclass(frozen=True)
class TimelineEvent:
    event_id: str
    session_id_hash: str
    project: str
    provider: str
    role: TimelineRole
    ordinal: int
    observed_at: str | None
    timestamp_quality: str
    content_hash: str
    work_kind: str = ""
    call_ref: str = ""
    tool_name: str = ""
    outcome: str = ""
    command_summary: str = field(default="", repr=False)
    summary: str = field(default="", repr=False)
    search_text: str = field(default="", repr=False)

    def ordering_key(self) -> tuple[int, int, str]:
        # Prompt/response order is conversational ordinal order.  Work events
        # follow because tool evidence has no reliable turn ordinal; NEXT links
        # are therefore created only inside the prompt/response lane.
        rank = 0 if self.role in ("prompt", "response") else 1
        return (rank, self.ordinal, self.observed_at or "")


@dataclass(frozen=True)
class PiEventCandidate:
    """Read-state row returned by the Pi event query."""

    event_id: str
    project: str
    session_id_hash: str
    provider: str
    role: str
    ordinal: int
    observed_at: str | None
    timestamp_quality: str
    content_hash: str
    work_kind: str = ""
    call_ref: str = ""
    tool_name: str = ""
    outcome: str = ""
    command_summary: str = field(default="", repr=False)
    summary: str = field(default="", repr=False)
    fact_ids: tuple[str, ...] = ()
    fact_texts: tuple[str, ...] = ()


@dataclass(frozen=True)
class SessionTimeline:
    project: str
    provider: str
    session_id_hash: str
    source_hash: str
    source_locator_hash: str
    observed_at_start: str
    observed_at_end: str
    events: tuple[TimelineEvent, ...]
    gaps: tuple[str, ...] = ()


def stable_event_id(
    *,
    project: str,
    session_id_hash: str,
    role: str,
    ordinal: int,
    content_hash: str,
) -> str:
    payload = "|".join(
        ("pi-event.v1", project, session_id_hash, role, str(ordinal), content_hash)
    )
    return "sha256:" + hashlib.sha256(payload.encode("utf-8")).hexdigest()


_WORK_TEXT_LIMIT = 2048
# Quoted paths may contain spaces, so a quoted alternative must consume the
# whole quoted path before the unquoted one stops at the first space and
# leaks the tail.  There is deliberately no preceding-character restriction:
# the public-safe gate rejects a drive path even when a letter is glued to
# it, so the sanitizer must match it there too.
_WORK_WINDOWS_PATH_RE = re.compile(
    r'"[A-Za-z]:\\[^"\n]*"'
    r"|[A-Za-z]:\\[^\s\"'`]+"
    r"|'[A-Za-z]:\\[^'\n]*'"
    # Bare drive prefix (``C:\`` followed by whitespace/end) carries no path
    # tail for the alternatives above, but the gate still rejects it.
    r"|[A-Za-z]:\\"
)
_WORK_UNC_PATH_RE = re.compile(r"\\\\[A-Za-z0-9_.-]+[^\s\"'`]*")
# ``public_safe_text`` redaction only replaces ``~/`` / ``/private/`` /
# ``/Volumes/`` when a non-space tail follows; the bare prefix survives.
_WORK_BARE_PRIVATE_PREFIX_RE = re.compile(r"~/|/private/|/Volumes/")
# Gate-mirror secret assignment: the redactor requires a value token after
# ``[:=]``, so a valued-less ``SECRET =`` / ``password=`` survives it.
_WORK_SECRET_ASSIGNMENT_RE = re.compile(
    r"\b[A-Za-z0-9_]*(?:TOKEN|SECRET|API_KEY|PASSWORD|PASSWD)\b[\"']?\s*[:=][^\s\"']*",
    re.IGNORECASE,
)
_WORK_RAW_TRANSCRIPT_RE = re.compile(r"\braw[ _-]transcript\b", re.IGNORECASE)


def _work_text(value: Any, *, limit: int = _WORK_TEXT_LIMIT) -> str:
    """Redact work-event text before it is hashed or stored.

    ``public_safe_text`` does not remove every token the public-safe gate
    rejects (Windows drive paths, UNC paths, bare ``~/`` / ``/private/`` /
    ``/Volumes/`` prefixes, the literal ``raw transcript`` phrase, and
    valued-less secret assignments), so mask those residuals here.  Work
    events must be sanitized before ``content_hash`` is computed so the
    stored text and its hash stay consistent.
    """
    text = public_safe_text(str(value if value is not None else ""), max_chars=limit)
    text = _WORK_WINDOWS_PATH_RE.sub("[redacted_path]", text)
    text = _WORK_UNC_PATH_RE.sub("[redacted_path]", text)
    text = _WORK_BARE_PRIVATE_PREFIX_RE.sub("[redacted_path]", text)
    text = _WORK_SECRET_ASSIGNMENT_RE.sub("<redacted_secret>", text)
    return _WORK_RAW_TRANSCRIPT_RE.sub("redacted transcript", text)


def _source_work_events(
    candidate: CouchSessionCandidate, provider: str
) -> list[TimelineEvent]:
    events: list[TimelineEvent] = []
    for item in candidate.source_work_events:
        command = _work_text(item.command)
        summary = _work_text(item.summary)
        call_ref = _work_text(item.call_ref, limit=512)
        tool_name = _work_text(item.tool_name, limit=128)
        outcome = _work_text(item.outcome, limit=64)
        content_hash = "sha256:" + hashlib.sha256(
            "\x1f".join(
                (call_ref, tool_name, command, outcome, summary)
            ).encode("utf-8")
        ).hexdigest()
        events.append(
            TimelineEvent(
                event_id=stable_event_id(
                    project=candidate.project,
                    session_id_hash=candidate.session_id_hash,
                    role="work",
                    ordinal=item.ordinal,
                    content_hash=content_hash,
                ),
                session_id_hash=candidate.session_id_hash,
                project=candidate.project,
                provider=provider,
                role="work",
                ordinal=item.ordinal,
                observed_at=item.observed_at,
                timestamp_quality="exact_turn_ts" if item.observed_at else "missing",
                content_hash=content_hash,
                work_kind="tool_call",
                call_ref=call_ref,
                tool_name=tool_name,
                outcome=outcome,
                command_summary=command,
                summary=summary,
                search_text=_work_text(
                    " ".join((tool_name, command, outcome, summary)),
                    limit=4096,
                ),
            )
        )
    return events


def _tool_events(
    *,
    project: str,
    provider: str,
    session_id_hash: str,
    bundles: Iterable[Mapping[str, Any]],
) -> tuple[list[TimelineEvent], list[str]]:
    events: list[TimelineEvent] = []
    gaps: list[str] = []
    for bundle in bundles:
        if not isinstance(bundle, Mapping):
            gaps.append("tool_evidence_bundle_invalid")
            continue
        if str(bundle.get("session_id_hash") or "") != session_id_hash:
            gaps.append("tool_evidence_session_mismatch")
            continue
        body = bundle.get("body")
        if not isinstance(body, str) or not body:
            gaps.append("tool_evidence_body_missing")
            continue
        # The bundle's observed_at_start is only the earliest record time in
        # the bundle; stamping it on every work event as an exact time would
        # misdate later executions.  Only a per-record observed_at line in
        # the block itself proves an exact time; anything else stays missing.
        matches = list(_WORK_BLOCK_RE.finditer(body))
        if not matches:
            gaps.append("tool_evidence_structure_missing")
            continue
        for match in matches:
            index = int(match.group("index"))
            category = _work_text(match.group("category"), limit=64)
            outcome = _work_text(match.group("outcome"), limit=64)
            tool_name = _work_text(match.group("tool"), limit=128)
            command = _work_text(match.group("command"), limit=512)
            observed_at = (match.group("observed_at") or "").strip() or None
            quality = "exact_turn_ts" if observed_at else "missing"
            result = _work_text(match.group("result"), limit=_MAX_SUMMARY_CHARS)
            content_hash = "sha256:" + hashlib.sha256(
                "\x1f".join(
                    (str(index), category, outcome, tool_name, command, result)
                ).encode("utf-8")
            ).hexdigest()
            search_text = _work_text(
                " ".join((category, outcome, tool_name, command, result)),
                limit=4096,
            )
            event_id = stable_event_id(
                project=project,
                session_id_hash=session_id_hash,
                role="work",
                ordinal=index,
                content_hash=content_hash,
            )
            events.append(
                TimelineEvent(
                    event_id=event_id,
                    session_id_hash=session_id_hash,
                    project=project,
                    provider=provider,
                    role="work",
                    ordinal=index,
                    observed_at=observed_at,
                    timestamp_quality=quality,
                    content_hash=content_hash,
                    work_kind=category,
                    call_ref=event_id,
                    tool_name=tool_name,
                    outcome=outcome,
                    command_summary=command,
                    summary=result,
                    search_text=search_text,
                )
            )
    return events, gaps


def build_session_timeline(
    candidate: CouchSessionCandidate,
    snapshot: Mapping[str, Any],
) -> SessionTimeline:
    """Build prompt/response events from the snapshot and work from bundles."""

    raw_records = snapshot.get("records")
    if not isinstance(raw_records, (list, tuple)) or not raw_records:
        raise ValueError("pi couchdb snapshot has no records")
    attestation = SourceStreamAttestation(**_attestation_values(snapshot))
    events: list[TimelineEvent] = []
    for raw in raw_records:
        if not isinstance(raw, Mapping):
            raise ValueError("pi couchdb snapshot record is invalid")
        if str(raw.get("kind") or "") != "turn":
            continue
        role = str(raw.get("role") or "")
        if role not in ("user", "assistant"):
            continue
        ordinal = int(raw.get("source_ordinal") or 0)
        content_hash = str(raw.get("redacted_record_sha256") or "")
        event_role: TimelineRole = "prompt" if role == "user" else "response"
        events.append(
            TimelineEvent(
                event_id=stable_event_id(
                    project=candidate.project,
                    session_id_hash=candidate.session_id_hash,
                    role=event_role,
                    ordinal=ordinal,
                    content_hash=content_hash,
                ),
                session_id_hash=candidate.session_id_hash,
                project=candidate.project,
                provider=attestation.provider,
                role=event_role,
                ordinal=ordinal,
                observed_at=(
                    str(raw.get("observed_at"))
                    if str(raw.get("timestamp_quality") or "") == "exact_turn_ts"
                    else None
                ),
                timestamp_quality=str(raw.get("timestamp_quality") or "missing"),
                content_hash=content_hash,
            )
        )
    source_work = _source_work_events(candidate, attestation.provider)
    work, gaps = _tool_events(
        project=candidate.project,
        provider=attestation.provider,
        session_id_hash=candidate.session_id_hash,
        bundles=candidate.tool_evidence_bundles,
    )
    events.extend(source_work)
    events.extend(work)
    events.sort(key=lambda event: event.ordering_key())
    gaps.extend(candidate.turn_gaps)
    if candidate.tool_evidence_state != "available":
        gaps.append("work_unavailable")
    return SessionTimeline(
        project=candidate.project,
        provider=attestation.provider,
        session_id_hash=candidate.session_id_hash,
        source_hash=attestation.source_revision,
        source_locator_hash=attestation.source_locator_hash,
        observed_at_start=str(snapshot.get("observed_at_start") or candidate.observed_at_start),
        observed_at_end=str(snapshot.get("observed_at_end") or candidate.observed_at_end),
        events=tuple(events),
        gaps=tuple(gaps),
    )


def _attestation_values(snapshot: Mapping[str, Any]) -> dict[str, Any]:
    raw = snapshot.get("attestation")
    if not isinstance(raw, Mapping):
        raise ValueError("pi couchdb snapshot attestation is invalid")
    return dict(raw)


__all__ = [
    "PiEventCandidate",
    "SessionTimeline",
    "TimelineEvent",
    "TimelineRole",
    "build_session_timeline",
    "stable_event_id",
]
