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

Selector coherence contract
---------------------------

Scan order is the digest-normalized ``(project, session)`` key pair.  Cursor
wire keys are already normalized: use ``FeedCursor.from_scan_position`` for raw
source metadata and ``FeedCursor.from_wire_keys`` for deserialized tokens or
internally computed scan keys.  The direct constructor is intentionally strict
so a raw project label that happens to look hash-shaped cannot be mistaken for
a wire key.

The scan metadata prefilter and the validation loop share one implementation,
``_metadata_exclusion_reason``.  Its precedence is:

#. ``explicitly_excluded`` — operator scope dominates every source defect;
#. ``not_allowlisted`` — positive scope dominates every source defect;
#. ``source_status_excluded`` — terminal lifecycle state dominates correctable
   metadata because correcting that metadata cannot make the source eligible;
#. ``session_hash_invalid``;
#. ``project_missing``;
#. ``provider_missing``.

Terminal metadata exclusions are accounted before scan-window budgeting and
may advance the cursor.  Every non-terminal validation exclusion is a
fail-closed scan barrier: scanning stops, ``truncated`` is true, the cursor
never advances past that position, and ``FeedSelection.scan_barrier`` carries
the barrier explicitly to the aggregate report.  Scan-window and candidate
limits are invocation artifacts, not source-content barriers.

+---------------------------------+--------------+---------------------------------------------+
| reason                          | class        | scan-key correction principle               |
+=================================+==============+=============================================+
| session_hash_invalid            | repairable   | correction changes the session scan key     |
+---------------------------------+--------------+---------------------------------------------+
| project_missing                 | repairable   | correction changes the project scan key     |
+---------------------------------+--------------+---------------------------------------------+
| provider_missing                | repairable   | correction preserves the scan key           |
+---------------------------------+--------------+---------------------------------------------+
| source_unresolved               | transient    | replication/activation may converge         |
+---------------------------------+--------------+---------------------------------------------+
| source_revision_missing         | transient    | revision material may arrive later          |
+---------------------------------+--------------+---------------------------------------------+
| source_locator_missing          | repairable   | correction preserves the scan key           |
+---------------------------------+--------------+---------------------------------------------+
| conversation_chunks_missing     | transient    | membership replication may converge         |
+---------------------------------+--------------+---------------------------------------------+
| conversation_chunks_unparseable | repairable   | corrective revision restores parseability   |
+---------------------------------+--------------+---------------------------------------------+
| no_dialogue_turns               | repairable   | content correction preserves the scan key   |
+---------------------------------+--------------+---------------------------------------------+
| no_user_turn                    | terminal     | no user turn; not a conversation            |
+---------------------------------+--------------+---------------------------------------------+
| role_structure_missing          | repairable   | content correction preserves the scan key   |
+---------------------------------+--------------+---------------------------------------------+
| tool_evidence_body_missing      | repairable   | evidence correction preserves the scan key  |
+---------------------------------+--------------+---------------------------------------------+
| tool_evidence_missing           | transient    | evidence replication may converge           |
+---------------------------------+--------------+---------------------------------------------+
| explicitly_excluded             | terminal     | operator exclusion is scope truth           |
+---------------------------------+--------------+---------------------------------------------+
| not_allowlisted                 | terminal     | positive allowlist is scope truth           |
+---------------------------------+--------------+---------------------------------------------+
| source_status_excluded          | terminal     | lifecycle state is terminal scope truth     |
+---------------------------------+--------------+---------------------------------------------+
| selection_limit_reached         | transient    | invocation artifact; not emitted as a       |
|                                 |              | source exclusion                            |
+---------------------------------+--------------+---------------------------------------------+
| excluded_empty_project          | terminal     | blank project resolved from active metadata |
|                                 |              | or chunks when possible; otherwise retry    |
|                                 |              | cannot make the session eligible            |
+---------------------------------+--------------+---------------------------------------------+

A blank/whitespace project in active revision metadata is resolved from the
session document and chunk documents.  When none yields a usable project, the
session is recorded as ``excluded_empty_project`` (terminal) and the cursor
advances instead of reaching the timeline's public-safe project gate.

Scan-budget transport cost: ``scan_limit`` bounds the retained scan window,
not CouchDB transport or discovery work.  Each selector invocation still
iterates the scoped store because cryptographic key normalization is
order-incommensurable with any source-side CouchDB index; that incompatibility
is deliberate leak protection.  This O(store) transport cost is acceptable at
pilot scale, but the correct long-term direction is a dedicated design decision
between an application-side normalized-position index and raw-order scanning
with encoded-only public positions.  Do not treat the scan limit as proof of
bounded network or indexing cost.  When ``PI_SCAN_INDEX_ENABLED`` (or the
``pi_scan_index`` parameter) is set and no allowlist is given, the feed instead
streams the persisted ``pi_scan_*`` keys through the forced
``pi_scan_session`` Mango index in cursor order and stops pulling as soon as
the consumed prefix ends; a missing index or a failed ``_explain`` preflight
fails closed rather than falling back to the full scan.

No source text, quote, path, or credential is included in a result, an
exception, or a reason code.  Raw text stays in ``redacted_text`` fields that
are ``repr=False`` on the canonical wire types.
"""

from __future__ import annotations

import base64
import hashlib
import heapq
import inspect
import json
import os
import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import datetime
from typing import Any
from urllib.error import URLError

from ...couchdb_source.document_model import (
    SourceDocType,
    active_source_revision_pointer_doc_id,
    cursor_key_digest as _cursor_key_digest,
    pi_scan_position_keys,
    session_doc_id as _session_doc_id,
    sha256_hash,
)
from ...public_safe_util import extract_safe_top_frame
from ...session_memory.transcript_model import REDACTION_VERSION
from ...couchdb_source.source_revision import (
    SourceRevisionResolutionError,
    _is_immutable_source_copy,
    resolve_active_source_revision,
    resolve_active_source_revision_from_snapshot,
)
from .slicer import PI_SOURCE_PREFIX_SEED
from .models import SourceStreamAttestation

COUCHDB_FEED_SCHEMA_VERSION = "pi_couchdb_feed.v1"
PI_SOURCE_SNAPSHOT_KIND = "pi_source_snapshot"
DEFAULT_ORDINAL_RETRY_LIMIT = 2
MAX_ORDINAL_RETRY_LIMIT = 10
REASON_ORDINAL_RETRY_LATER = "feed_ordinal_retry_later"
ORDINAL_ANOMALY_DETAIL_KINDS = frozenset(
    {
        "feed_snapshot_ordinal_duplicate",
        "feed_snapshot_ordinal_regressed",
    }
)

# Stable exclusion reasons.  These are the only values a report may carry.
EXCLUSION_HASH_INVALID = "session_hash_invalid"
EXCLUSION_PROJECT_MISSING = "project_missing"
EXCLUSION_EMPTY_PROJECT = "excluded_empty_project"
EXCLUSION_PROVIDER_MISSING = "provider_missing"
EXCLUSION_SOURCE_UNRESOLVED = "source_unresolved"
EXCLUSION_SOURCE_REVISION_MISSING = "source_revision_missing"
EXCLUSION_SOURCE_LOCATOR_MISSING = "source_locator_missing"
EXCLUSION_NO_CHUNKS = "conversation_chunks_missing"
EXCLUSION_CHUNKS_UNPARSEABLE = "conversation_chunks_unparseable"
EXCLUSION_NO_DIALOGUE_TURNS = "no_dialogue_turns"
EXCLUSION_NO_USER_TURN = "no_user_turn"
EXCLUSION_ROLE_STRUCTURE_MISSING = "role_structure_missing"
EXCLUSION_TOOL_EVIDENCE_BODY_MISSING = "tool_evidence_body_missing"
EXCLUSION_TOOL_EVIDENCE_MISSING = "tool_evidence_missing"
EXCLUSION_EXPLICIT = "explicitly_excluded"
EXCLUSION_NOT_ALLOWLISTED = "not_allowlisted"
EXCLUSION_STATUS = "source_status_excluded"
EXCLUSION_LIMIT = "selection_limit_reached"
EXCLUSION_MEMBER_TOO_LARGE = "source_member_too_large"

PLAN_SKIP_HASH_INVALID = "plan_hash_invalid"
PLAN_SKIP_SESSION_DOC_MISSING = "session_doc_missing"
PLAN_SKIP_SESSION_DOC_INVALID = "session_doc_invalid"
PLAN_SKIP_DUPLICATE_IDENTITY = "duplicate_resolved_session_identity"
PLAN_SKIP_SCOPE_MISMATCH = "scope_filter_excluded"
PI_PLAN_RESOLVED_TARGETS_SCHEMA_VERSION = "pi_plan_resolved_targets.v1"

_EXCLUSION_REPORT_LIMIT = 1000
_EXCLUDED_SOURCE_STATUSES = frozenset(
    {"abandoned", "failed", "quarantined", "rejected", "retired", "revoked"}
)

# reason -> (classification, public-safe one-line justification).
EXCLUSION_CLASSIFICATIONS = {
    EXCLUSION_HASH_INVALID: (
        "repairable",
        "Correcting a malformed identity changes the scan key, so the scan must retry this position.",
    ),
    EXCLUSION_PROJECT_MISSING: (
        "repairable",
        "Adding the missing project changes the scan key, so the scan must retry this position.",
    ),
    EXCLUSION_EMPTY_PROJECT: (
        "terminal",
        "No active metadata or chunk project resolves the blank project, so retrying cannot make the session eligible.",
    ),
    EXCLUSION_PROVIDER_MISSING: (
        "repairable",
        "A corrective revision can restore provider metadata without changing the scan key.",
    ),
    EXCLUSION_SOURCE_UNRESOLVED: (
        "transient",
        "Revision resolution may succeed after replication or activation catches up.",
    ),
    EXCLUSION_SOURCE_REVISION_MISSING: (
        "transient",
        "Revision material may arrive or be activated after the current scan.",
    ),
    EXCLUSION_SOURCE_LOCATOR_MISSING: (
        "repairable",
        "A corrective revision can restore locator metadata without changing the scan key.",
    ),
    EXCLUSION_NO_CHUNKS: (
        "transient",
        "Missing conversation members may be a replication or transport gap.",
    ),
    EXCLUSION_CHUNKS_UNPARSEABLE: (
        "repairable",
        "Conversation chunks exist but could not be parsed into dialogue turns; a corrective revision can restore parseable chunk content at the same scan key.",
    ),
    EXCLUSION_NO_DIALOGUE_TURNS: (
        "repairable",
        "Malformed chunk content can be replaced with canonical dialogue structure.",
    ),
    EXCLUSION_NO_USER_TURN: (
        "terminal",
        "Parsed dialogue has no user turn, so the session is not a conversation and retrying it cannot make it eligible.",
    ),
    EXCLUSION_ROLE_STRUCTURE_MISSING: (
        "repairable",
        "A corrective revision can restore canonical role structure at the same scan key.",
    ),
    EXCLUSION_TOOL_EVIDENCE_BODY_MISSING: (
        "repairable",
        "A corrective evidence bundle can supply the missing body at the same scan key.",
    ),
    EXCLUSION_TOOL_EVIDENCE_MISSING: (
        "transient",
        "Missing tool-evidence members may be a replication or transport gap.",
    ),
    EXCLUSION_EXPLICIT: (
        "terminal",
        "The operator supplied an explicit exclusion for this scan scope.",
    ),
    EXCLUSION_NOT_ALLOWLISTED: (
        "terminal",
        "The positive allowlist excludes this session for this scan scope.",
    ),
    EXCLUSION_STATUS: (
        "terminal",
        "The source lifecycle status is a terminal exclusion state.",
    ),
    EXCLUSION_LIMIT: (
        "transient",
        "The scan bound is an invocation artifact rather than source content truth.",
    ),
    EXCLUSION_MEMBER_TOO_LARGE: (
        "transient",
        "One session member exceeds every bounded read including the spool fallback; the session is quarantined for a later retry without stopping the run.",
    ),
}
_TERMINAL_EXCLUSION_REASONS = frozenset(
    reason
    for reason, (classification, _justification) in EXCLUSION_CLASSIFICATIONS.items()
    if classification == "terminal"
)
_TRANSIENT_EXCLUSION_REASONS = frozenset(
    reason
    for reason, (classification, _justification) in EXCLUSION_CLASSIFICATIONS.items()
    if classification == "transient"
)
_REPAIRABLE_EXCLUSION_REASONS = frozenset(
    reason
    for reason, (classification, _justification) in EXCLUSION_CLASSIFICATIONS.items()
    if classification == "repairable"
)

# Closed detail_kind taxonomy for parse-failure exclusions. Values are
# branch labels only: never raw text, identifiers, or exception messages.
# ``reason_code``/classification above remain the sole verdict; detail_kind
# only subdivides why that verdict fired so code vs data defects separate.
FEED_EXCLUSION_UNCLASSIFIED = "feed_exclusion_unclassified"
FEED_EXCLUSION_DETAIL_KINDS_BY_REASON: dict[str, frozenset[str]] = {
    EXCLUSION_ROLE_STRUCTURE_MISSING: frozenset(
        {
            "feed_body_missing",
            "feed_legacy_session_mismatch",
            "feed_turn_header_missing",
            "feed_role_marker_missing",
            "feed_turn_range_mismatch",
            "feed_split_part_invalid",
            "feed_snapshot_turns_empty",
        }
    ),
    EXCLUSION_CHUNKS_UNPARSEABLE: frozenset(
        {
            "feed_front_matter_invalid",
            "feed_chunk_session_mismatch",
            "feed_chunk_format_unknown",
            "feed_zero_dialogue_records",
            "feed_split_incomplete",
        }
    ),
    EXCLUSION_NO_DIALOGUE_TURNS: frozenset(
        {
            "feed_dialogue_boundary_missing",
            "feed_system_only",
            "feed_dialogue_empty",
        }
    ),
}
FEED_EXCLUSION_DETAIL_KINDS = frozenset(
    {
        FEED_EXCLUSION_UNCLASSIFIED,
        *(
            detail
            for details in FEED_EXCLUSION_DETAIL_KINDS_BY_REASON.values()
            for detail in details
        ),
    }
)


def safe_exclusion_detail_kind(reason_code: str, detail_kind: object) -> str:
    """Return the closed detail label for a target reason, else the fallback.

    Non-target reasons carry no exclusion detail (``""``) so existing
    verdicts/reporting for them stay byte-identical. Unknown/arbitrary
    detail strings on target reasons collapse to the explicit fallback.
    """

    allowed = FEED_EXCLUSION_DETAIL_KINDS_BY_REASON.get(str(reason_code or ""))
    if allowed is None:
        return ""
    return detail_kind if isinstance(detail_kind, str) and detail_kind in allowed else FEED_EXCLUSION_UNCLASSIFIED

_HASH_RE = re.compile(r"sha256:[0-9a-f]{64}\Z")
_ROLE_RE = re.compile(r"(?P<role>user|assistant): (?P<text>.*)\Z", re.DOTALL)
_ROLE_LINE_RE = re.compile(r"(?m)^(?P<role>user|assistant): ")
_SYSTEM_BLOCK_BOUNDARY_RE = re.compile(
    r"\n\n(?=(?:system_observed:|system:|developer:|tool:|user: |assistant: ))"
)
_TURN_HEADER_RE = re.compile(r"(?m)^turn_start_index: (?P<index>\d+)$")
_PART_INDEX_RE = re.compile(r"(?m)^turn_part_index: (?P<index>\d+)$")
_PART_COUNT_RE = re.compile(r"(?m)^turn_part_count: (?P<count>\d+)$")
_ALT_PART_INDEX_RE = re.compile(r"(?m)^part_index: (?P<index>\d+)$")
_ALT_PART_COUNT_RE = re.compile(r"(?m)^part_count: (?P<count>\d+)$")
_SESSION_LINE_RE = re.compile(r"(?m)^session_id_hash: (?P<hash>sha256:[0-9a-f]{64})$")


class CouchFeedError(ValueError):
    """Fail-closed feed contract violation with a public-safe reason."""

    def __init__(
        self,
        reason_code: str,
        *,
        detail_kind: str = "",
        expected_count: int | None = None,
        actual_count: int | None = None,
        retry_attempts: int = 0,
        last_confirmed_bookmark_present: bool = False,
    ) -> None:
        super().__init__(reason_code)
        self.reason_code = reason_code
        self.detail_kind = detail_kind
        self.expected_count = expected_count
        self.actual_count = actual_count
        self.retry_attempts = max(0, int(retry_attempts))
        self.last_confirmed_bookmark_present = bool(last_confirmed_bookmark_present)


def is_ordinal_anomaly_error(exc: BaseException) -> bool:
    """Return True when ``exc`` represents a duplicate/regressed turn ordinal anomaly."""

    return (
        isinstance(exc, CouchFeedError)
        and exc.detail_kind in ORDINAL_ANOMALY_DETAIL_KINDS
    )


def normalize_ordinal_retry_limit(value: int) -> int:
    """Validate and bound the per-session ordinal anomaly retry limit."""

    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError("ordinal_retry_limit must be an integer between 0 and 10")
    if value < 0 or value > MAX_ORDINAL_RETRY_LIMIT:
        raise ValueError("ordinal_retry_limit must be an integer between 0 and 10")
    return value


_MAX_STORE_ERROR_CHAIN_DEPTH = 4
_TIMEOUT_ERROR_CLASS_NAMES = frozenset(
    {
        "TimeoutException",
        "ConnectTimeout",
        "ReadTimeout",
        "WriteTimeout",
        "PoolTimeout",
    }
)
_RESPONSE_TOO_LARGE_CLASS_NAMES = frozenset(
    {
        "CouchDBResponseTooLarge",
        "SourceStoreResponseTooLarge",
    }
)


def _iter_exception_chain(exc: BaseException) -> list[BaseException]:
    chain: list[BaseException] = []
    seen: set[int] = set()
    current: BaseException | None = exc
    while current is not None and len(chain) < _MAX_STORE_ERROR_CHAIN_DEPTH:
        ident = id(current)
        if ident in seen:
            break
        seen.add(ident)
        chain.append(current)
        next_exc = current.__cause__ if current.__cause__ is not None else current.__context__
        current = next_exc if isinstance(next_exc, BaseException) else None
    return chain


def _extract_store_http_status(exc: BaseException) -> int | None:
    for raw in (
        getattr(exc, "status_code", None),
        getattr(getattr(exc, "response", None), "status_code", None),
        getattr(exc, "code", None),
    ):
        if isinstance(raw, int) and not isinstance(raw, bool) and 100 <= raw <= 599:
            return raw
    return None


def _classify_store_exception(exc: BaseException) -> str:
    """Classify a store failure into an allowlisted ``feed_*`` detail_kind without reading messages."""

    chain = _iter_exception_chain(exc)
    for item in chain:
        if (
            getattr(item, "code", None) == "couchdb_response_too_large"
            or type(item).__name__ in _RESPONSE_TOO_LARGE_CLASS_NAMES
        ):
            return "feed_response_too_large"
    for item in chain:
        status = _extract_store_http_status(item)
        if status is not None:
            if 400 <= status <= 499:
                return "feed_http_4xx"
            if 500 <= status <= 599:
                return "feed_http_5xx"
            return "feed_http_status_unexpected"
    for item in chain:
        if (
            isinstance(item, TimeoutError)
            or type(item).__name__ in _TIMEOUT_ERROR_CLASS_NAMES
            or (
                isinstance(item, URLError)
                and isinstance(getattr(item, "reason", None), TimeoutError)
            )
        ):
            return "feed_timeout"
    for item in chain:
        if isinstance(item, (json.JSONDecodeError, UnicodeDecodeError)):
            return "feed_parse_error"
    for item in chain:
        if isinstance(item, (URLError, ConnectionError, OSError)):
            return "feed_transport_error"
    for item in chain:
        if isinstance(item, (TypeError, ValueError)):
            return "feed_selector_invalid"
    return "feed_store_error"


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
    couchdb_http: Any = None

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
    detail_kind: str = ""

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "detail_kind",
            safe_exclusion_detail_kind(self.reason_code, self.detail_kind),
        )


_CURSOR_TOKEN_VERSION = "pi-couchdb-feed-cursor.v2"
PI_CURSOR_LEGACY_SCAN_RESTART = "pi_cursor_legacy_scan_restart"
PI_CURSOR_LEGACY_SCAN_RESTART_MESSAGE = (
    "Legacy Pi cursor accepted, but it cannot be honored positionally "
    "because scan ordering changed; the scan restarts from the beginning."
)


def _normalized_project_key(project: str) -> str:
    return _cursor_key_digest("project", str(project or ""))


def _normalized_session_key(session_id_hash: str) -> str:
    value = str(session_id_hash or "")
    if _is_hash(value):
        return value
    return _cursor_key_digest("session", value)


def _scan_position_values(project: str, session_id_hash: str) -> tuple[str, str]:
    return pi_scan_position_keys(project, session_id_hash)


def _scan_position_key(document: Mapping[str, Any]) -> tuple[str, str]:
    return _scan_position_values(
        str(document.get("project") or ""),
        str(document.get("session_id_hash") or ""),
    )


PI_SCAN_INDEX_ENABLED_ENV = "PI_SCAN_INDEX_ENABLED"
PI_SCAN_INDEX_NAME = "pi_scan_session"
PI_SCAN_INDEX_DESIGN_DOCUMENT = "_design/pi_scan"
PI_SCAN_INDEX_PAGE_SIZE = 256
PI_SCAN_INDEX_UNAVAILABLE = "pi_scan_index_unavailable"
PI_SCAN_INDEX_FIELDS = (
    "_id",
    "doc_type",
    "pi_scan_project_key",
    "pi_scan_session_key",
    "project",
    "provider",
    "session_id_hash",
    "source_status",
    "source_snapshot_schema_version",
    "source_snapshot_origin_id",
    "source_locator_hash",
    "content_hash",
    "observed_at_start",
    "observed_at_end",
)
PI_SCAN_INDEX_SORT = (
    {"pi_scan_project_key": "asc"},
    {"pi_scan_session_key": "asc"},
)


PI_ALLDOCS_ENUM_ENABLED_ENV = "PI_ALLDOCS_ENUM_ENABLED"
PI_ALLDOCS_PAGE_SIZE = 256
PI_ALLDOCS_MAX_PAGE_SIZE = 10000
PI_ALLDOCS_SESSION_DOC_MAX_BYTES = 64 * 1024
PI_ALLDOCS_MEMBER_FETCH_BATCH_SIZE = 64
PI_ALLDOCS_SESSION_ID_PREFIX = f"{SourceDocType.TRANSCRIPT_SESSION}:"
PI_ALLDOCS_SESSION_ID_ENDKEY = f"{PI_ALLDOCS_SESSION_ID_PREFIX}\ufff0"
PI_ALLDOCS_UNAVAILABLE = "pi_alldocs_unavailable"
PI_ALLDOCS_ORDER_VIOLATION = "pi_alldocs_order_violation"
PI_ALLDOCS_DOC_MISMATCH = "pi_alldocs_doc_mismatch"
PI_ALLDOCS_CONFIG_CONFLICT = "pi_alldocs_config_conflict"
_PI_ALLDOCS_FATAL_REASONS = frozenset(
    {
        PI_ALLDOCS_UNAVAILABLE,
        PI_ALLDOCS_ORDER_VIOLATION,
        PI_ALLDOCS_DOC_MISMATCH,
        PI_ALLDOCS_CONFIG_CONFLICT,
    }
)
_ALLDOCS_CURSOR_TOKEN_VERSION = "pi-couchdb-feed-cursor.alldocs.v1"
_ALLDOCS_DOC_ID_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:+-]{0,255}\Z")
_ALLDOCS_REVISION_COPY_PREFIXES = (
    f"{PI_ALLDOCS_SESSION_ID_PREFIX}snapshot:",
    f"{PI_ALLDOCS_SESSION_ID_PREFIX}current:",
    f"{PI_ALLDOCS_SESSION_ID_PREFIX}revision:",
)


def _pi_alldocs_enum_enabled() -> bool:
    return str(os.environ.get(PI_ALLDOCS_ENUM_ENABLED_ENV) or "").strip().lower() in {
        "1",
        "true",
        "yes",
        "on",
    }


def _is_valid_alldocs_doc_id(value: Any) -> bool:
    return (
        isinstance(value, str)
        and not value.startswith("_design/")
        and _ALLDOCS_DOC_ID_RE.fullmatch(value) is not None
    )


def _pi_scan_index_enabled() -> bool:
    return str(os.environ.get(PI_SCAN_INDEX_ENABLED_ENV) or "").strip().lower() in {
        "1",
        "true",
        "yes",
        "on",
    }


COUCHDB_HTTP_STATS_ENABLED_ENV = "LLM_BRAIN_COUCHDB_HTTP_STATS_ENABLED"
_COUCHDB_HTTP_STATS_TRUTHY = frozenset({"1", "true", "yes", "on"})


def couchdb_http_stats_enabled(environ: Mapping[str, str] | None = None) -> bool:
    """Emission gate for CouchDB HTTP statistics (accumulation is always on)."""

    env = os.environ if environ is None else environ
    return str(env.get(COUCHDB_HTTP_STATS_ENABLED_ENV, "")).lower() in _COUCHDB_HTTP_STATS_TRUTHY


def _http_stats_snapshot(store: Any) -> Any:
    snapshot = getattr(store, "http_stats_snapshot", None)
    if callable(snapshot):
        try:
            return snapshot()
        except Exception:
            return None
    return None


def _http_stats_delta(store: Any, before: Any) -> Any:
    if before is None:
        return None
    delta = getattr(store, "http_stats_delta", None)
    if callable(delta):
        try:
            return delta(before)
        except Exception:
            return None
    return None


def _http_stats_add(total: Any, delta: Any) -> Any:
    """Add one validated stats block into an accumulator (either may be None)."""

    def _valid(block: Any) -> dict[str, Any] | None:
        if not isinstance(block, Mapping):
            return None
        out: dict[str, Any] = {}
        for key in ("requests", "response_bytes", "wait_ms"):
            value = block.get(key)
            out[key] = value if isinstance(value, int) and not isinstance(value, bool) and value >= 0 else 0
        ops = block.get("by_op")
        out["by_op"] = ops if isinstance(ops, Mapping) else {}
        return out

    acc = _valid(total)
    add = _valid(delta)
    if add is None:
        return acc
    if acc is None:
        acc = {"requests": 0, "response_bytes": 0, "wait_ms": 0, "by_op": {}}
    by_op: dict[str, Any] = {}
    for source in (acc["by_op"], add["by_op"]):
        for op, bucket in source.items():
            if not isinstance(bucket, Mapping):
                continue
            merged = by_op.setdefault(
                str(op), {"requests": 0, "response_bytes": 0, "wait_ms": 0}
            )
            for key in ("requests", "response_bytes", "wait_ms"):
                value = bucket.get(key)
                if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
                    merged[key] += value
    return {
        "requests": acc["requests"] + add["requests"],
        "response_bytes": acc["response_bytes"] + add["response_bytes"],
        "wait_ms": acc["wait_ms"] + add["wait_ms"],
        "by_op": by_op,
    }


def _pi_scan_index_selectors(
    *,
    cursor_project: str,
    cursor_session: str,
    scope_project: str,
) -> list[dict]:
    """Mango selectors covering ``(project_key, session_key) > cursor``.

    The tuple range is split into the cursor bucket (same project key,
    greater session key) and the range bucket (greater project key), each in
    index order; the buckets are disjoint and concatenated in that order.
    With a project scope the query seeks the scoped bucket directly, and a
    scope bucket entirely behind the cursor yields no selector at all.
    """

    base = {"doc_type": {"$eq": SourceDocType.TRANSCRIPT_SESSION}}
    if scope_project:
        scoped_key = _normalized_project_key(scope_project)
        if cursor_project and scoped_key < cursor_project:
            return []
        selector = {**base, "pi_scan_project_key": {"$eq": scoped_key}}
        if cursor_project and scoped_key == cursor_project:
            selector["pi_scan_session_key"] = {"$gt": cursor_session}
        return [selector]
    if cursor_project:
        return [
            {
                **base,
                "pi_scan_project_key": {"$eq": cursor_project},
                "pi_scan_session_key": {"$gt": cursor_session},
            },
            {**base, "pi_scan_project_key": {"$gt": cursor_project}},
        ]
    return [{**base, "pi_scan_project_key": {"$gt": ""}}]


def _pi_scan_index_field_names(index: Mapping[str, Any]) -> set[str]:
    names: set[str] = set()
    definition = index.get("def")
    fields = definition.get("fields") if isinstance(definition, Mapping) else None
    if isinstance(fields, list):
        for field in fields:
            if isinstance(field, str):
                names.add(field)
            elif isinstance(field, Mapping):
                names.update(str(name) for name in field)
    return names


def _require_pi_scan_index(store: Any, selectors: list[dict]) -> None:
    """Fail-closed ``_explain`` preflight for the forced Pi scan index.

    Any missing method, transport failure, or plan that does not select the
    exact non-partial ``pi_scan_session`` JSON index raises instead of
    letting the caller silently fall back to the unbounded legacy scan.
    """

    explain = getattr(store, "explain_find", None)
    if not callable(explain):
        raise CouchFeedError(
            PI_SCAN_INDEX_UNAVAILABLE,
            detail_kind="feed_explain_method_missing",
            expected_count=1,
            actual_count=0,
        )
    required_fields = {
        "doc_type",
        "pi_scan_project_key",
        "pi_scan_session_key",
    }
    for selector_index, selector in enumerate(selectors):
        try:
            payload = explain(
                selector=dict(selector),
                fields=list(PI_SCAN_INDEX_FIELDS),
                limit=PI_SCAN_INDEX_PAGE_SIZE,
                index_name=PI_SCAN_INDEX_NAME,
                index_design_document=PI_SCAN_INDEX_DESIGN_DOCUMENT,
                allow_fallback=False,
                sort=[dict(item) for item in PI_SCAN_INDEX_SORT],
            )
        except CouchFeedError:
            raise
        except Exception as exc:
            raise CouchFeedError(
                PI_SCAN_INDEX_UNAVAILABLE,
                detail_kind=_classify_store_exception(exc),
                expected_count=len(selectors),
                actual_count=selector_index,
            ) from exc
        index = payload.get("index") if isinstance(payload, Mapping) else None
        if not isinstance(index, Mapping):
            raise CouchFeedError(
                PI_SCAN_INDEX_UNAVAILABLE,
                detail_kind="feed_explain_doc_shape",
                expected_count=1,
                actual_count=0,
            )
        matched_attrs = (
            int(str(index.get("type") or "") == "json")
            + int(str(index.get("name") or "") == PI_SCAN_INDEX_NAME)
            + int(str(index.get("ddoc") or "") == PI_SCAN_INDEX_DESIGN_DOCUMENT)
        )
        if matched_attrs != 3:
            raise CouchFeedError(
                PI_SCAN_INDEX_UNAVAILABLE,
                detail_kind="feed_explain_index_mismatch",
                expected_count=3,
                actual_count=matched_attrs,
            )
        matched_fields = len(required_fields & _pi_scan_index_field_names(index))
        if matched_fields != len(required_fields):
            raise CouchFeedError(
                PI_SCAN_INDEX_UNAVAILABLE,
                detail_kind="feed_explain_fields_missing",
                expected_count=len(required_fields),
                actual_count=matched_fields,
            )
        definition = index.get("def")
        partial_filter_selector = (
            definition.get("partial_filter_selector")
            if isinstance(definition, Mapping)
            else index.get("partial_filter_selector")
        )
        if partial_filter_selector:
            partial_count = (
                len(partial_filter_selector)
                if isinstance(partial_filter_selector, Mapping)
                else 1
            )
            raise CouchFeedError(
                PI_SCAN_INDEX_UNAVAILABLE,
                detail_kind="feed_explain_partial_index",
                expected_count=0,
                actual_count=partial_count,
            )


def _pi_scan_document_key(document: Mapping[str, Any]) -> tuple[str, str]:
    """Stored scan key of an indexed document, cross-checked against its fields."""

    computed = _scan_position_values(
        str(document.get("project") or ""),
        str(document.get("session_id_hash") or ""),
    )
    stored_project = str(document.get("pi_scan_project_key") or "")
    stored_session = str(document.get("pi_scan_session_key") or "")
    if stored_project and stored_session:
        if (stored_project, stored_session) != computed:
            project_match = stored_project == computed[0]
            session_match = stored_session == computed[1]
            if not project_match and session_match:
                detail_kind = "feed_scan_project_key_mismatch"
            elif project_match and not session_match:
                detail_kind = "feed_scan_session_key_mismatch"
            else:
                detail_kind = "feed_scan_key_pair_mismatch"
            raise CouchFeedError(
                "pi_scan_index_key_mismatch",
                detail_kind=detail_kind,
                expected_count=2,
                actual_count=int(project_match) + int(session_match),
            )
        return (stored_project, stored_session)
    return computed


def _resolved_candidate_project(resolved: Any, *, session_project: str) -> str:
    """Resolve a usable project from active metadata, session doc, or chunks.

    ``require_non_empty`` strips whitespace before rejecting a project, so a
    whitespace-only source value is not usable even though it passes a raw
    truthiness check.  Active revision metadata is authoritative; the session
    document and chunk documents are the documented fallbacks.
    """

    sessions = getattr(resolved, "sessions", ())
    session_meta = sessions[0] if isinstance(sessions, (list, tuple)) and sessions else {}
    values: list[Any] = []
    if isinstance(session_meta, Mapping):
        values.append(session_meta.get("project"))
    values.append(session_project)
    chunks = getattr(resolved, "conversation_chunks", ())
    if isinstance(chunks, (list, tuple)):
        values.extend(
            chunk.get("project") for chunk in chunks if isinstance(chunk, Mapping)
        )
    for value in values:
        text = str(value or "").strip()
        if text:
            return text
    return ""


def _metadata_exclusion_reason(
    document: Mapping[str, Any],
    *,
    excluded_session_keys: frozenset[str],
    allowlist_session_keys: frozenset[str],
) -> str:
    """Classify metadata exclusions in the single scan-wide precedence order.

    Operator scope decisions come before source correctness validation so an
    explicitly skipped or out-of-scope defect cannot become a scan barrier.
    Normalized session keys are used for both lists; valid session hashes are
    already their own normalized keys, while malformed positions can still be
    skipped through the opaque key printed in exclusion diagnostics.
    Terminal lifecycle state dominates repairable metadata because correcting
    that metadata cannot make a terminal source eligible in the same scan.
    """

    session_hash = str(document.get("session_id_hash") or "")
    session_project = str(document.get("project") or "")
    session_provider = str(document.get("provider") or "")
    session_key = _normalized_session_key(session_hash)
    if session_key in excluded_session_keys:
        return EXCLUSION_EXPLICIT
    if allowlist_session_keys and session_key not in allowlist_session_keys:
        return EXCLUSION_NOT_ALLOWLISTED
    if str(document.get("source_status") or "") in _EXCLUDED_SOURCE_STATUSES:
        return EXCLUSION_STATUS
    if not _is_hash(session_hash):
        return EXCLUSION_HASH_INVALID
    if not session_project:
        return EXCLUSION_PROJECT_MISSING
    if not session_provider:
        return EXCLUSION_PROVIDER_MISSING
    return ""


@dataclass(frozen=True)
class FeedCursor:
    """Stable resume position in the normalized scan-key order.

    ``project`` and ``session_id_hash`` carry the same fixed-length public key
    space used for scan ordering.  Valid session hashes are already opaque and
    are retained; malformed session values and every project value are reduced
    to domain-separated SHA-256 digests before they can enter a cursor token or
    diagnostic exclusion.  The wire format is therefore fixed-length and never
    reversible to a malformed raw source identifier.

    ``cursor_migration_reason`` is non-positional input metadata for the legacy
    token migration path.  It is excluded from equality/repr and is never
    serialized into a new cursor token.
    """

    project: str = ""
    session_id_hash: str = ""
    cursor_migration_reason: str = field(default="", compare=False, repr=False)
    doc_id: str = field(default="", repr=False)

    @property
    def is_doc_id_cursor(self) -> bool:
        return bool(self.doc_id)

    def _invalid_key_error(self) -> CouchFeedError:
        valid_keys = int(_is_hash(self.project)) + int(_is_hash(self.session_id_hash))
        return CouchFeedError(
            "pi_cursor_invalid",
            detail_kind="feed_cursor_key_invalid",
            expected_count=2,
            actual_count=valid_keys,
        )

    def __post_init__(self) -> None:
        if self.doc_id:
            if self.project or self.session_id_hash:
                raise CouchFeedError(
                    "pi_cursor_invalid",
                    detail_kind="feed_cursor_key_invalid",
                    expected_count=1,
                    actual_count=1 + int(bool(self.project)) + int(bool(self.session_id_hash)),
                )
            if not _is_valid_alldocs_doc_id(self.doc_id):
                raise CouchFeedError(
                    "pi_cursor_invalid",
                    detail_kind="feed_cursor_key_invalid",
                    expected_count=1,
                    actual_count=0,
                )
            return
        if not self.project and not self.session_id_hash:
            return
        if not (_is_hash(self.project) and _is_hash(self.session_id_hash)):
            raise self._invalid_key_error()

    @classmethod
    def from_scan_position(
        cls, project: str, session_id_hash: str
    ) -> "FeedCursor":
        """Build a cursor from raw source metadata using discovery normalization."""

        normalized_project, normalized_session = _scan_position_values(
            project, session_id_hash
        )
        return cls(project=normalized_project, session_id_hash=normalized_session)

    @classmethod
    def from_wire_keys(
        cls,
        project: str,
        session_id_hash: str,
        *,
        cursor_migration_reason: str = "",
    ) -> "FeedCursor":
        """Build a cursor from already-normalized keys without reinterpreting them."""

        return cls(
            project=project,
            session_id_hash=session_id_hash,
            cursor_migration_reason=cursor_migration_reason,
        )

    @classmethod
    def from_doc_id(cls, doc_id: str) -> "FeedCursor":
        if not isinstance(doc_id, str) or not _is_valid_alldocs_doc_id(doc_id):
            raise CouchFeedError(
                "pi_cursor_invalid",
                detail_kind="feed_cursor_key_invalid",
                expected_count=1,
                actual_count=0,
            )
        return cls(doc_id=doc_id)

    def token(self) -> str:
        if self.doc_id:
            if not _is_valid_alldocs_doc_id(self.doc_id):
                raise CouchFeedError(
                    "pi_cursor_invalid",
                    detail_kind="feed_cursor_key_invalid",
                    expected_count=1,
                    actual_count=0,
                )
            raw = json.dumps(
                [_ALLDOCS_CURSOR_TOKEN_VERSION, self.doc_id],
                ensure_ascii=True,
                separators=(",", ":"),
            ).encode("utf-8")
            return base64.urlsafe_b64encode(raw).decode("ascii")
        if not self.project and not self.session_id_hash:
            return ""
        if not (_is_hash(self.project) and _is_hash(self.session_id_hash)):
            raise self._invalid_key_error()
        raw = json.dumps(
            [_CURSOR_TOKEN_VERSION, self.project, self.session_id_hash],
            ensure_ascii=True,
            separators=(",", ":"),
        ).encode("utf-8")
        return base64.urlsafe_b64encode(raw).decode("ascii")

    @classmethod
    def _parse_token(cls, token: str) -> tuple["FeedCursor", str]:
        text = str(token or "").strip()
        if not text:
            return cls(), ""
        if len(text) > 512:
            raise CouchFeedError(
                "pi_cursor_invalid",
                detail_kind="feed_cursor_too_long",
                expected_count=512,
                actual_count=len(text),
            )
        try:
            raw = base64.b64decode(text.encode("ascii"), altchars=b"-_", validate=True)
            value = json.loads(raw.decode("utf-8"))
        except (ValueError, UnicodeDecodeError) as exc:
            raise CouchFeedError(
                "pi_cursor_invalid",
                detail_kind="feed_cursor_parse_error",
                expected_count=1,
                actual_count=0,
            ) from exc
        if (
            isinstance(value, list)
            and len(value) == 2
            and value[0] == _ALLDOCS_CURSOR_TOKEN_VERSION
        ):
            if isinstance(value[1], str) and _is_valid_alldocs_doc_id(value[1]):
                return cls.from_doc_id(value[1]), ""
            raise CouchFeedError(
                "pi_cursor_invalid",
                detail_kind="feed_cursor_doc_shape",
                expected_count=2,
                actual_count=2,
            )
        if (
            isinstance(value, list)
            and len(value) == 2
            and all(isinstance(item, str) for item in value)
            and _is_hash(value[1])
        ):
            return (
                cls.from_wire_keys(
                    "",
                    "",
                    cursor_migration_reason=PI_CURSOR_LEGACY_SCAN_RESTART,
                ),
                PI_CURSOR_LEGACY_SCAN_RESTART,
            )
        if (
            not isinstance(value, list)
            or len(value) != 3
            or not all(isinstance(item, str) for item in value)
            or value[0] != _CURSOR_TOKEN_VERSION
            or not _is_hash(value[1])
            or not _is_hash(value[2])
        ):
            actual_count = len(value) if isinstance(value, list) else 0
            raise CouchFeedError(
                "pi_cursor_invalid",
                detail_kind="feed_cursor_doc_shape",
                expected_count=3,
                actual_count=actual_count,
            )
        return cls.from_wire_keys(value[1], value[2]), ""

    @classmethod
    def from_token(cls, token: str) -> "FeedCursor":
        return cls._parse_token(token)[0]


class _ScanBarrier(Exception):
    """Internal control flow for the first non-terminal scan position."""


@dataclass(frozen=True)
class FeedRetryLater:
    """Session quarantined for later retry after bounded ordinal-anomaly retries."""

    session_id_hash: str
    project: str
    provider: str
    reason_code: str
    detail_kind: str
    expected_count: int | None = None
    actual_count: int | None = None
    retry_attempts: int = 0
    last_confirmed_bookmark_present: bool = False
    top_frame: str = ""
    couchdb_http: Any = None


@dataclass(frozen=True)
class ResolvedPlanTarget:
    """One plan row mapped from exact CouchDB ``_id`` lookup to session identity."""

    plan_hash: str
    session_doc_id: str
    session_id_hash: str
    project: str
    provider: str
    identity_remapped: bool
    has_conversation_chunks: bool

    def job_args(self) -> tuple[str, ...]:
        if self.identity_remapped:
            return (
                "--pi-session-hash",
                self.session_id_hash,
                "--pi-session-doc-id",
                self.session_doc_id,
            )
        return ("--pi-session-hash", self.session_id_hash)


@dataclass(frozen=True)
class PlanTargetSkip:
    """Count-only public skip entry for a pre-filtered or unresolvable plan row."""

    reason_code: str
    identity_remapped: bool = False
    detail_kind: str = ""

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "detail_kind",
            safe_exclusion_detail_kind(self.reason_code, self.detail_kind),
        )


@dataclass(frozen=True)
class PlanTargetResolution:
    """Result of resolving plan hashes to CouchDB session identities and chunks."""

    targets: tuple[ResolvedPlanTarget, ...]
    skips: tuple[PlanTargetSkip, ...]
    skip_reason_counts: tuple[tuple[str, int], ...]
    input_count: int
    remapped_count: int
    deduped_count: int
    missing_chunks_count: int

    @property
    def resolved_session_hashes(self) -> tuple[str, ...]:
        return tuple(target.session_id_hash for target in self.targets)

    @property
    def session_doc_id_by_hash(self) -> dict[str, str]:
        return {target.session_id_hash: target.session_doc_id for target in self.targets}

    def public_summary(self) -> dict[str, Any]:
        """Return count-only public summary with zero raw hashes or doc IDs."""
        return {
            "input_targets": self.input_count,
            "resolved_targets": len(self.targets),
            "skipped_targets": len(self.skips),
            "remapped_identities": self.remapped_count,
            "deduped_identities": self.deduped_count,
            "filtered_no_chunks": self.missing_chunks_count,
            "skip_reasons": dict(self.skip_reason_counts),
        }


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
    # (reason_code, detail_kind, count) over every validation exclusion,
    # independent of the capped ``exclusions`` display tuple. ``None`` on
    # hand-built selections means derive from ``exclusions`` (compat).
    exclusion_detail_counts: tuple[tuple[str, str, int], ...] | None = None
    cursor_advance_count: int | None = None
    cursor_migration_reason: str = ""
    scan_barrier: bool = False
    scan_barrier_reason_code: str = ""
    retry_later: tuple[FeedRetryLater, ...] = ()
    ordinal_retry_recoveries: int = 0
    plan_resolution: PlanTargetResolution | None = None
    couchdb_http_enumeration: Any = None


def _split_front_matter(body: str) -> tuple[dict[str, str], str] | None:
    """Split a leading YAML-style front-matter block without nested-key shadowing."""

    if body.startswith("---\r\n"):
        offset = len("---\r\n")
    elif body.startswith("---\n"):
        offset = len("---\n")
    else:
        return None
    front_lines: list[str] = []
    consumed = offset
    for line in body[offset:].splitlines(keepends=True):
        if line.rstrip("\r\n") == "---":
            values: dict[str, str] = {}
            for front_line in front_lines:
                stripped_line = front_line.rstrip("\r\n")
                if (
                    not stripped_line
                    or stripped_line.startswith((" ", "\t", "#", "-"))
                ):
                    continue
                key, sep, value = stripped_line.partition(":")
                if not sep:
                    continue
                value = value.strip()
                if len(value) >= 2 and value[0] == value[-1] and value[0] in ("'", '"'):
                    value = value[1:-1]
                values[key.strip()] = value
            return values, body[consumed + len(line) :]
        front_lines.append(line)
        consumed += len(line)
    return None


def _v2_front_matter(body: str) -> dict[str, str]:
    return split[0] if (split := _split_front_matter(body)) is not None else {}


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


_CHUNK_METADATA_KEYS = frozenset(
    {
        "session_id_hash",
        "turn_start_index",
        "turn_end_index",
        "turn_part_index",
        "turn_part_count",
        "part_index",
        "part_count",
        "char_start",
        "char_end",
    }
)
_FRONT_MATTER_TRANSCRIPT_RE = re.compile(r"(?m)^## Transcript[ \t]*\r?$")
_FRONT_MATTER_TURNS_RE = re.compile(r"(?m)^## Turns[ \t]*\r?$")
_FRONT_MATTER_TOOL_EVENTS_RE = re.compile(r"(?m)^## Tool Events[ \t]*\r?$")
_FRONT_MATTER_CHUNK_TEXT_RE = re.compile(r"(?m)^### Chunk Text[ \t]*\r?$")
_FRONT_MATTER_TURN_HEADING_RE = re.compile(
    r"(?im)^### Turn (?P<index>\d+) (?P<role>\w+)(?:[ \t]*:(?P<text>[^\r\n]*)|[ \t]*)\r?$"
)
_FRONT_MATTER_ROLE_RE = re.compile(
    r"(?im)^(?P<role>user|assistant|system_observed|system|tool|developer|synthetic|function|thought|reasoning|tool_call|tool_result|human|model|gemini):(?:[ \t]+(?P<text>.*)|[ \t]*)$"
)
_FRONT_MATTER_BOLD_ROLE_RES = (
    re.compile(
        r"(?im)^\*\*(?P<role>user|assistant|system_observed|system|tool|developer|synthetic|human|model)\*\*[ \t]*:(?:[ \t]+(?P<text>.*)|[ \t]*)$"
    ),
    re.compile(
        r"(?im)^\*\*(?P<role>user|assistant|system_observed|system|tool|developer|synthetic|human|model):\*\*(?:[ \t]+(?P<text>.*)|[ \t]*)$"
    ),
)
_FRONT_MATTER_EXACT_HEADING_ROLE_RE = re.compile(
    r"(?im)^#{1,4}[ \t]+(?P<role>user|assistant|system|tool|developer|human|model|gemini|system_observed|synthetic)[ \t]*\r?$"
)
_FRONT_MATTER_OPENCODE_TOOL_RE = re.compile(
    r"(?im)^assistant[ \t]+\[tool:[^\]]+\].*$"
)
_FRONT_MATTER_DIALOGUE_ROLE_MAP = {
    "user": "user",
    "human": "user",
    "assistant": "assistant",
    "model": "assistant",
    "gemini": "assistant",
}
_FRONT_MATTER_NON_DIALOGUE_ROLES = frozenset(
    {
        "system_observed",
        "system",
        "tool",
        "developer",
        "synthetic",
        "function",
        "thought",
        "reasoning",
        "tool_call",
        "tool_result",
    }
)


def _match_front_matter_role_line(line: str) -> tuple[str, str | None] | None:
    """Match one recognized role-boundary line and normalize dialogue aliases."""

    match = _FRONT_MATTER_ROLE_RE.match(line)
    if match is None:
        for regex in _FRONT_MATTER_BOLD_ROLE_RES:
            match = regex.match(line)
            if match is not None:
                break
    if match is None:
        match = _FRONT_MATTER_EXACT_HEADING_ROLE_RE.match(line)
    if match is not None:
        role = match.group("role").lower()
        if role in _FRONT_MATTER_DIALOGUE_ROLE_MAP:
            return _FRONT_MATTER_DIALOGUE_ROLE_MAP[role], match.groupdict().get("text")
        if role in _FRONT_MATTER_NON_DIALOGUE_ROLES:
            return role, match.groupdict().get("text")
        return None
    if _FRONT_MATTER_OPENCODE_TOOL_RE.match(line) is not None:
        return "tool", None
    return None
_LEGACY_CHUNK_START_RE = re.compile(
    r"session_id_hash: (?P<hash>sha256:[0-9a-f]{64})(?:\r?\n){1,2}"
    r"turn_start_index: (?P<index>\d+)(?:\r?\n|$)"
)


def _parse_legacy_chunk_body(
    document: Mapping[str, Any],
    body: str,
    *,
    check_declared_turn_range: bool = True,
) -> tuple[ParsedTurn, ...]:
    expected = str(document.get("session_id_hash") or "")
    session_match = _SESSION_LINE_RE.search(body)
    if session_match is None or session_match.group("hash") != expected:
        raise CouchFeedError(
            EXCLUSION_ROLE_STRUCTURE_MISSING,
            detail_kind="feed_legacy_session_mismatch",
        )
    turn_match = _TURN_HEADER_RE.search(body, session_match.end())
    if turn_match is None:
        raise CouchFeedError(
            EXCLUSION_ROLE_STRUCTURE_MISSING,
            detail_kind="feed_turn_header_missing",
        )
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
        raise CouchFeedError(
            EXCLUSION_ROLE_STRUCTURE_MISSING,
            detail_kind="feed_split_part_invalid",
        )

    # Consume the whole header block (turn_start_index, turn_part_*,
    # char_*, optional system metadata) up to the first blank line.
    header_end = body.find("\n\n", turn_match.end())
    if header_end < 0:
        raise CouchFeedError(
            EXCLUSION_NO_DIALOGUE_TURNS,
            detail_kind="feed_dialogue_boundary_missing",
        )
    remainder = body[header_end + 2 :]
    # ``system_observed:`` is an explicit source label, not a role; skip the
    # block instead of guessing or treating its body as a turn.  Each skipped
    # block still consumed a source turn ordinal, so dialogue ordinals must
    # advance past it instead of being renumbered from the chunk start.
    skipped_system_turns = 0
    while re.match(r"^(?:system_observed|system|developer|tool):", remainder):
        boundary = _SYSTEM_BLOCK_BOUNDARY_RE.search(remainder)
        if boundary is None:
            raise CouchFeedError(
                EXCLUSION_NO_DIALOGUE_TURNS,
                detail_kind="feed_system_only",
            )
        remainder = remainder[boundary.end() :]
        skipped_system_turns += 1
    dialogue_start_ordinal = start_ordinal + skipped_system_turns
    if not remainder.strip():
        raise CouchFeedError(
            EXCLUSION_NO_DIALOGUE_TURNS,
            detail_kind="feed_system_only" if skipped_system_turns else "feed_dialogue_empty",
        )
    role_match = _ROLE_RE.match(remainder)
    if part_count > 1:
        # Split-turn parts after the first are continuation text and may omit
        # the role line.  The first part must carry the role; a continuation
        # part never invents one.
        if role_match is not None:
            role = role_match.group("role")
            text = role_match.group("text")
        elif part_index == 1:
            raise CouchFeedError(
                EXCLUSION_ROLE_STRUCTURE_MISSING,
                detail_kind="feed_role_marker_missing",
            )
        else:
            role = ""
            text = remainder
        return (
            _turn(
                document,
                ordinal=dialogue_start_ordinal,
                role=role,
                text=text,
                part_index=part_index,
                part_count=part_count,
            ),
        )
    if role_match is None:
        raise CouchFeedError(
            EXCLUSION_ROLE_STRUCTURE_MISSING,
            detail_kind="feed_role_marker_missing",
        )
    role = role_match.group("role")
    text = role_match.group("text")

    # A non-split chunk may carry several turns.  Split only on a line that
    # starts with a canonical role marker, so markdown blank lines inside one
    # turn do not destroy the structure.
    if part_count == 1:
        matches = list(_ROLE_LINE_RE.finditer(remainder))
        if not matches or matches[0].start() != 0:
            raise CouchFeedError(
                EXCLUSION_ROLE_STRUCTURE_MISSING,
                detail_kind="feed_role_marker_missing",
            )
        parsed: list[ParsedTurn] = []
        for offset, match in enumerate(matches):
            text_end = (
                matches[offset + 1].start() - 2
                if offset + 1 < len(matches)
                else len(remainder)
            )
            if text_end < match.end():
                raise CouchFeedError(
                    EXCLUSION_ROLE_STRUCTURE_MISSING,
                    detail_kind="feed_role_marker_missing",
                )
            if offset + 1 < len(matches) and remainder[text_end : matches[offset + 1].start()] != "\n\n":
                raise CouchFeedError(
                    EXCLUSION_ROLE_STRUCTURE_MISSING,
                    detail_kind="feed_turn_range_mismatch",
                )
            parsed.append(
                _turn(
                    document,
                    ordinal=dialogue_start_ordinal + offset,
                    role=match.group("role"),
                    text=remainder[match.end() : text_end],
                    part_index=1,
                    part_count=1,
                )
            )
        # A role marker quoted inside one turn's body is indistinguishable
        # from a real boundary by line shape alone.  When the chunk document
        # declares its source turn range, the parsed dialogue count plus the
        # skipped system turns must reproduce that range exactly; any
        # mismatch is ambiguous and fails closed instead of inventing turns.
        if check_declared_turn_range:
            raw_start = document.get("turn_start_index")
            raw_end = document.get("turn_end_index")
            if (
                raw_start is not None
                and raw_end is not None
                and str(raw_start) != ""
                and str(raw_end) != ""
            ):
                try:
                    expected_turns = int(raw_end) - int(raw_start) + 1
                except (TypeError, ValueError) as exc:
                    raise CouchFeedError(
                        EXCLUSION_ROLE_STRUCTURE_MISSING,
                        detail_kind="feed_turn_range_mismatch",
                    ) from exc
                if expected_turns < 1 or len(parsed) + skipped_system_turns != expected_turns:
                    raise CouchFeedError(
                        EXCLUSION_ROLE_STRUCTURE_MISSING,
                        detail_kind="feed_turn_range_mismatch",
                    )
        return tuple(parsed)

    raise CouchFeedError(
        EXCLUSION_ROLE_STRUCTURE_MISSING,
        detail_kind="feed_role_marker_missing",
    )


def _strip_tool_events_section(text: str) -> str:
    match = _FRONT_MATTER_TOOL_EVENTS_RE.search(text)
    if match is None:
        return text
    end = match.start()
    if end and text[end - 1] == "\n":
        end -= 1
        if end and text[end - 1] == "\r":
            end -= 1
    return text[:end]


def _front_matter_int(value: Any, *, default: int = 0) -> int:
    if value is None or str(value) == "":
        return default
    try:
        return int(str(value))
    except (TypeError, ValueError) as exc:
        raise CouchFeedError(
            EXCLUSION_CHUNKS_UNPARSEABLE,
            detail_kind="feed_front_matter_invalid",
        ) from exc


def _extract_jsonl_text_content(content: Any, *, claude_strict: bool = False) -> str:
    """Extract dialogue text from provider JSONL content shapes."""

    excluded_types = frozenset(
        {
            "thinking",
            "redacted_thinking",
            "tool_use",
            "tool_result",
            "server_tool_use",
            "tool_call",
            "function_call",
            "function_response",
            "reasoning",
            "thought",
        }
    )
    strict_types = frozenset(
        {None, "", "text", "input_text", "output_text", "markdown"}
    )
    loose_types = strict_types | {"output_markdown", "message"}

    def allowed_item_type(item_type: Any) -> bool:
        if isinstance(item_type, str) and item_type.lower() in excluded_types:
            return False
        normalized = item_type.lower() if isinstance(item_type, str) else item_type
        return normalized in (strict_types if claude_strict else loose_types)

    def extract_text_value(value: Any) -> str:
        if isinstance(value, str):
            return value
        if isinstance(value, dict) and isinstance(value.get("value"), str):
            return value["value"]
        return ""

    if isinstance(content, str):
        return content
    if isinstance(content, dict):
        if not allowed_item_type(content.get("type")):
            return ""
        if "text" in content:
            text = extract_text_value(content.get("text"))
            if text:
                return text
        if isinstance(content.get("value"), str) and allowed_item_type(content.get("type")):
            return content["value"]
        if "parts" in content:
            text = _extract_jsonl_text_content(
                content.get("parts"), claude_strict=claude_strict
            )
            if text:
                return text
        if "content" in content:
            text = _extract_jsonl_text_content(
                content.get("content"), claude_strict=claude_strict
            )
            if text:
                return text
        if (
            "text" not in content
            and "parts" not in content
            and "content" not in content
            and isinstance(content.get("message"), str)
        ):
            return content["message"]
        return ""
    if isinstance(content, list):
        parts: list[str] = []
        for item in content:
            if isinstance(item, str):
                parts.append(item)
                continue
            if not isinstance(item, dict) or not allowed_item_type(item.get("type")):
                continue
            text = extract_text_value(item.get("text"))
            if not text and isinstance(item.get("value"), str):
                text = item["value"]
            if not text and "content" in item:
                text = _extract_jsonl_text_content(
                    item.get("content"), claude_strict=claude_strict
                )
            if not text and "parts" in item:
                text = _extract_jsonl_text_content(
                    item.get("parts"), claude_strict=claude_strict
                )
            if text:
                parts.append(text)
        return "".join(parts)
    return ""


def _jsonl_transcript_slice(remainder: str) -> str:
    """Locate a JSONL transcript section without treating prose as JSONL."""

    marker = None
    for marker_re in (
        _FRONT_MATTER_TRANSCRIPT_RE,
        _FRONT_MATTER_TURNS_RE,
        _FRONT_MATTER_CHUNK_TEXT_RE,
    ):
        marker = marker_re.search(remainder)
        if marker is not None:
            break
    section = _strip_tool_events_section(remainder[marker.end() :] if marker else remainder)
    lines = section.splitlines()
    index = 0
    while index < len(lines):
        stripped = lines[index].strip()
        if (
            not stripped
            or stripped.startswith("#")
            or re.fullmatch(r"[-*_]{3,}", stripped)
            or stripped.startswith("- ")
            or stripped == "-"
        ):
            index += 1
            continue
        break
    if index >= len(lines):
        return ""
    first = lines[index].strip()
    if re.fullmatch(r"(?i)`{3,}(?:jsonl?|ndjson)?", first):
        content_start = index + 1
        while content_start < len(lines) and not lines[content_start].strip():
            content_start += 1
        if content_start >= len(lines) or not lines[content_start].strip().startswith("{"):
            return ""
        fenced_lines: list[str] = []
        for line in lines[content_start:]:
            if re.fullmatch(r"\s*`{3,}\s*", line):
                break
            fenced_lines.append(line)
        return "\n".join(fenced_lines)
    if first.startswith("{"):
        return section
    return ""


def _grok_turn(
    document: Mapping[str, Any],
    *,
    start_ordinal: int,
    turns_count: int,
    buffered_role: str,
    buffered_parts: list[str],
    observed_at: str,
) -> ParsedTurn | None:
    if not buffered_role or not buffered_parts:
        return None
    message = "".join(buffered_parts)
    if not message:
        return None
    return _turn(
        document,
        ordinal=start_ordinal + turns_count,
        role=buffered_role,
        text=message,
        part_index=1,
        part_count=1,
        observed_at=observed_at or None,
    )


def _flush_grok_jsonl_turn(
    document: Mapping[str, Any],
    turns: list[ParsedTurn],
    *,
    start_ordinal: int,
    buffered_role: str,
    buffered_parts: list[str],
    observed_at: str,
) -> None:
    turn = _grok_turn(
        document,
        start_ordinal=start_ordinal,
        turns_count=len(turns),
        buffered_role=buffered_role,
        buffered_parts=buffered_parts,
        observed_at=observed_at,
    )
    if turn is not None:
        turns.append(turn)


def _append_jsonl_turn(
    document: Mapping[str, Any],
    turns: list[ParsedTurn],
    *,
    start_ordinal: int,
    role: str,
    text: str,
    observed_at: str,
) -> None:
    if not text:
        return
    turns.append(
        _turn(
            document,
            ordinal=start_ordinal + len(turns),
            role=role,
            text=text,
            part_index=1,
            part_count=1,
            observed_at=observed_at or None,
        )
    )


class _JsonlStreamState:
    """Mutable has-records flag shared by the JSONL event generator."""

    __slots__ = ("has_jsonl_records",)

    def __init__(self) -> None:
        self.has_jsonl_records = False


def _iter_jsonl_turn_events(
    document: Mapping[str, Any],
    lines: Iterable[str],
    *,
    start_ordinal: int,
    state: _JsonlStreamState,
) -> Iterator[tuple[str, Any]]:
    """Yield ``("turn", ParsedTurn)`` / ``("codex", (role, text, ts))`` events.

    Single record-discrimination core shared by the materialized parser
    (:func:`_parse_front_matter_jsonl_turns`) and the streaming parser.
    Codex ``event_msg`` events are yielded separately because the caller
    only uses them when no direct turn was emitted at all.
    """

    emitted_count = 0
    grok_role = ""
    grok_parts: list[str] = []
    grok_observed_at = ""

    def make_turn(role: str, text: str, observed_at: str) -> ParsedTurn | None:
        nonlocal emitted_count
        if not text:
            return None
        turn = _turn(
            document,
            ordinal=start_ordinal + emitted_count,
            role=role,
            text=text,
            part_index=1,
            part_count=1,
            observed_at=observed_at or None,
        )
        emitted_count += 1
        return turn

    def take_grok_turn() -> ParsedTurn | None:
        nonlocal grok_role, grok_parts, grok_observed_at, emitted_count
        turn = _grok_turn(
            document,
            start_ordinal=start_ordinal,
            turns_count=emitted_count,
            buffered_role=grok_role,
            buffered_parts=grok_parts,
            observed_at=grok_observed_at,
        )
        grok_role = ""
        grok_parts = []
        grok_observed_at = ""
        if turn is not None:
            emitted_count += 1
        return turn

    for line in lines:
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
        payload_type = payload.get("type") if isinstance(payload, dict) else None
        record_type = record.get("type")
        message_obj = record.get("message")

        if record_type == "event_msg" and isinstance(payload, dict):
            state.has_jsonl_records = True
            observed_at = str(record.get("timestamp") or "")
            if payload_type in ("user_message", "agent_message", "assistant_message"):
                role = "user" if payload_type == "user_message" else "assistant"
                raw_content = (
                    payload.get("message")
                    if "message" in payload
                    else (payload.get("content") if "content" in payload else payload.get("text"))
                )
                text_content = _extract_jsonl_text_content(raw_content)
                if text_content:
                    yield "codex", (role, text_content, observed_at)
            elif payload_type == "message":
                raw_role = str(payload.get("role") or "").strip().lower()
                role = ""
                if raw_role in ("user", "human"):
                    role = "user"
                elif raw_role in ("assistant", "model"):
                    role = "assistant"
                raw_content = (
                    payload.get("content") if "content" in payload else payload.get("message")
                )
                text_content = _extract_jsonl_text_content(raw_content)
                if role and text_content:
                    yield "codex", (role, text_content, observed_at)
            continue

        # Codex response_item records. Metadata-only Codex records count as
        # recognized JSONL, but only response_item/message emits dialogue;
        # event_msg duplicates the same dialogue in real Codex transcripts.
        codex_payload_types = (
            "message",
            "custom_tool_call",
            "function_call",
            "custom_tool_call_output",
            "function_call_output",
            "reasoning",
        )
        if record_type == "response_item" or payload_type in codex_payload_types:
            state.has_jsonl_records = True
            if record_type == "response_item" and payload_type == "message":
                raw_role = str(payload.get("role") or "").lower()
                role = {
                    "user": "user",
                    "human": "user",
                    "assistant": "assistant",
                    "model": "assistant",
                }.get(raw_role, "")
                if role:
                    turn = make_turn(
                        role,
                        _extract_jsonl_text_content(payload.get("content")),
                        str(record.get("timestamp") or ""),
                    )
                    if turn is not None:
                        yield "turn", turn
            continue
        if record_type == "developer":
            state.has_jsonl_records = True
            continue
        if record_type in ("session_meta", "turn_context", "compacted", "event_msg") and (
            isinstance(payload, dict) or "timestamp" in record
        ):
            state.has_jsonl_records = True
            continue

        # Claude Code JSONL records.
        if record_type in ("user", "assistant") and isinstance(message_obj, dict):
            state.has_jsonl_records = True
            role = str(message_obj.get("role") or "").lower()
            if role in ("user", "assistant"):
                turn = make_turn(
                    role,
                    _extract_jsonl_text_content(
                        message_obj.get("content"), claude_strict=True
                    ),
                    str(record.get("timestamp") or ""),
                )
                if turn is not None:
                    yield "turn", turn
            continue
        if record_type in (
            "system",
            "progress",
            "summary",
            "file-history-snapshot",
            "queue-operation",
        ) and any(
            key in record
            for key in (
                "timestamp",
                "sessionId",
                "uuid",
                "message",
                "subtype",
                "snapshot",
                "operation",
                "summary",
                "data",
            )
        ):
            state.has_jsonl_records = True
            continue

        # OMP JSONL records.
        if record_type == "message" and isinstance(message_obj, dict):
            state.has_jsonl_records = True
            role = str(message_obj.get("role") or "").lower()
            if role in ("user", "assistant"):
                turn = make_turn(
                    role,
                    _extract_jsonl_text_content(
                        message_obj.get("content"), claude_strict=True
                    ),
                    str(record.get("timestamp") or message_obj.get("timestamp") or ""),
                )
                if turn is not None:
                    yield "turn", turn
            continue
        if record_type in (
            "session",
            "model_change",
            "thinking_level_change",
            "compaction",
            "branch_summary",
        ) and any(key in record for key in ("id", "timestamp", "version")):
            state.has_jsonl_records = True
            continue

        # Gemini CLI JSONL records.
        if (
            record_type in ("user", "gemini", "model", "assistant")
            and any(key in record for key in ("content", "parts", "text"))
            and not isinstance(message_obj, dict)
            and not isinstance(payload, dict)
        ):
            state.has_jsonl_records = True
            gemini_content = (
                record.get("content")
                if "content" in record
                else (record.get("parts") if "parts" in record else record.get("text"))
            )
            turn = make_turn(
                "user" if record_type == "user" else "assistant",
                _extract_jsonl_text_content(gemini_content),
                str(record.get("timestamp") or record.get("lastUpdated") or ""),
            )
            if turn is not None:
                yield "turn", turn
            continue

        # Grok updates.jsonl stream: coalesce chunk updates into one turn.
        params = record.get("params")
        update = params.get("update") if isinstance(params, dict) else None
        session_update = update.get("sessionUpdate") if isinstance(update, dict) else None
        if isinstance(params, dict) and isinstance(update, dict) and isinstance(session_update, str):
            state.has_jsonl_records = True
            timestamp = str(record.get("timestamp") or params.get("timestamp") or "")
            update_role = {
                "user_message_chunk": "user",
                "agent_message_chunk": "assistant",
            }.get(session_update, "")
            if update_role:
                chunk_text = _extract_jsonl_text_content(update.get("content"))
                if not chunk_text:
                    continue
                if grok_role and update_role != grok_role:
                    grok_turn = take_grok_turn()
                    if grok_turn is not None:
                        yield "turn", grok_turn
                if not grok_role:
                    grok_observed_at = timestamp
                grok_role = update_role
                grok_parts.append(chunk_text)
            if session_update == "turn_completed":
                grok_turn = take_grok_turn()
                if grok_turn is not None:
                    yield "turn", grok_turn
            continue

        # Antigravity source/content JSONL records.
        source = record.get("source")
        source_name = source.strip().upper() if isinstance(source, str) else ""
        record_type_name = str(record_type or "").strip().lower()
        if (
            source_name in ("USER", "MODEL", "ASSISTANT", "SYSTEM", "TOOL", "DEVELOPER")
            and ("content" in record or record_type_name in ("user_input", "planner_response"))
        ):
            state.has_jsonl_records = True
            role = ""
            if source_name == "USER" or record_type_name == "user_input":
                role = "user"
            elif source_name in ("MODEL", "ASSISTANT") or record_type_name == "planner_response":
                role = "assistant"
            if role:
                turn = make_turn(
                    role,
                    _extract_jsonl_text_content(record.get("content")),
                    str(
                        record.get("timestamp")
                        or record.get("observed_at")
                        or record.get("created_at")
                        or ""
                    ),
                )
                if turn is not None:
                    yield "turn", turn
            continue

        # Direct OpenAI/Antigravity-style role/content JSONL.
        direct_role = record.get("role")
        if (
            isinstance(direct_role, str)
            and direct_role.strip().lower()
            in ("user", "human", "assistant", "model", "gemini", "system", "tool", "developer")
            and any(key in record for key in ("content", "parts", "text"))
            and "payload" not in record
            and "message" not in record
        ):
            state.has_jsonl_records = True
            normalized = direct_role.strip().lower()
            if normalized in ("user", "human", "assistant", "model", "gemini"):
                direct_content = (
                    record.get("content")
                    if "content" in record
                    else (record.get("parts") if "parts" in record else record.get("text"))
                )
                turn = make_turn(
                    (
                        "user"
                        if normalized == "human"
                        else (
                            "assistant"
                            if normalized in ("model", "gemini")
                            else normalized
                        )
                    ),
                    _extract_jsonl_text_content(direct_content),
                    str(
                        record.get("timestamp")
                        or record.get("observed_at")
                        or record.get("created_at")
                        or ""
                    ),
                )
                if turn is not None:
                    yield "turn", turn
            continue

    grok_turn = take_grok_turn()
    if grok_turn is not None:
        yield "turn", grok_turn


def _parse_front_matter_jsonl_turns(
    document: Mapping[str, Any],
    remainder: str,
    *,
    start_ordinal: int,
) -> tuple[tuple[ParsedTurn, ...], bool]:
    transcript = _jsonl_transcript_slice(remainder)
    if not transcript:
        return (), False
    state = _JsonlStreamState()
    turns: list[ParsedTurn] = []
    codex_event_turns: list[tuple[str, str, str]] = []
    for kind, value in _iter_jsonl_turn_events(
        document,
        transcript.splitlines(),
        start_ordinal=start_ordinal,
        state=state,
    ):
        if kind == "turn":
            turns.append(value)
        else:
            codex_event_turns.append(value)
    if not turns:
        for role, text_content, observed_at in codex_event_turns:
            _append_jsonl_turn(
                document,
                turns,
                start_ordinal=start_ordinal,
                role=role,
                text=text_content,
                observed_at=observed_at,
            )
    return tuple(turns), state.has_jsonl_records


def _unquote_metadata_value(value: str) -> str:
    value = value.strip()
    if len(value) >= 2 and value[0] == value[-1] and value[0] in ("'", '"'):
        return value[1:-1]
    return value


def _metadata_key_and_value(line: str) -> tuple[str, str]:
    stripped = line.strip()
    if stripped.startswith("- "):
        stripped = stripped[2:].strip()
    key, sep, value = stripped.partition(":")
    if not sep or key not in _CHUNK_METADATA_KEYS:
        return "", ""
    return key, _unquote_metadata_value(value)


def _parse_front_matter_role_lines(
    document: Mapping[str, Any],
    section: str,
    *,
    start_ordinal: int,
    end_ordinal: int,
    part_index: int,
    part_count: int,
    after_section_marker: bool = False,
) -> tuple[tuple[ParsedTurn, ...], bool]:
    """Parse role-boundary lines; return ``(turns, has_role_structure)``."""

    lines = section.splitlines()
    matches: list[tuple[int, str, str | None]] = []
    for index, line in enumerate(lines):
        matched = _match_front_matter_role_line(line)
        if matched is not None:
            role, inline_text = matched
            matches.append((index, role, inline_text))

    if not matches:
        if part_count > 1 and part_index > 1 and section.strip():
            return (
                (
                    _turn(
                        document,
                        ordinal=start_ordinal,
                        role="",
                        text=section.strip(),
                        part_index=part_index,
                        part_count=part_count,
                    ),
                ),
                False,
            )
        return (), False

    expected = str(document.get("session_id_hash") or "")
    leading_lines: list[str] = []
    saw_unrecognized_leading = False
    multipart_continuation = part_count > 1 and part_index > 1
    for line in lines[: matches[0][0]]:
        stripped = line.strip()
        key, value = _metadata_key_and_value(line)
        if key == "session_id_hash" and expected and value and value != expected:
            raise CouchFeedError(
                EXCLUSION_CHUNKS_UNPARSEABLE,
                detail_kind="feed_chunk_session_mismatch",
            )
        if multipart_continuation and (after_section_marker or leading_lines):
            if key:
                continue
            leading_lines.append(line)
            continue
        if (
            not stripped
            or stripped.startswith("#")
            or stripped.startswith("- ")
            or stripped == "-"
            or re.fullmatch(r"[-*_]{3,}", stripped)
            or key
        ):
            continue
        if multipart_continuation:
            leading_lines.append(line)
            continue
        # Unrecognized prose before the first role line (a title or intro
        # line) carries no turn of its own.  Tolerate it only when the
        # declared single-part turn range accounts for every role line
        # exactly, so a dropped preamble turn can never shift ordinals.
        saw_unrecognized_leading = True

    if saw_unrecognized_leading:
        expected_turns = end_ordinal - start_ordinal + 1
        if part_count != 1 or expected_turns < 1 or len(matches) != expected_turns:
            return (), False

    leading_text = "\n".join(leading_lines).strip()
    single_turn_split = (
        part_count > 1
        and start_ordinal == end_ordinal
        and len(matches) <= 1
        and not leading_text
    )
    turns: list[ParsedTurn] = []
    if leading_text:
        turns.append(
            _turn(
                document,
                ordinal=start_ordinal,
                role="",
                text=leading_text,
                part_index=part_index,
                part_count=part_count,
            )
        )

    dialogue_count = 0
    for offset, (line_index, role, inline_text) in enumerate(matches):
        next_line_index = matches[offset + 1][0] if offset + 1 < len(matches) else len(lines)
        block_lines: list[str] = []
        if inline_text is not None:
            block_lines.append(inline_text)
        block_lines.extend(lines[line_index + 1 : next_line_index])
        text = "\n".join(block_lines).strip()
        if role not in ("user", "assistant") or not text:
            continue
        if part_count > 1 and single_turn_split:
            effective_part_index = part_index
            effective_part_count = part_count
        elif part_count > 1:
            effective_part_index = 1
            effective_part_count = 1
        else:
            effective_part_index = 1
            effective_part_count = 1
        turns.append(
            _turn(
                document,
                ordinal=start_ordinal + dialogue_count,
                role=role,
                text=text,
                part_index=effective_part_index,
                part_count=effective_part_count,
            )
        )
        dialogue_count += 1
    return tuple(turns), True


def _legacy_chunk_start_match(text: str) -> re.Match[str] | None:
    return _LEGACY_CHUNK_START_RE.match(text)


def _check_legacy_session_hash(
    document: Mapping[str, Any], match: re.Match[str]
) -> None:
    expected = str(document.get("session_id_hash") or "")
    if expected and match.group("hash") != expected:
        raise CouchFeedError(
            EXCLUSION_CHUNKS_UNPARSEABLE,
            detail_kind="feed_chunk_session_mismatch",
        )


def _parse_front_matter_turn_headings(
    document: Mapping[str, Any], remainder: str
) -> tuple[ParsedTurn, ...]:
    matches = list(_FRONT_MATTER_TURN_HEADING_RE.finditer(remainder))
    turns: list[ParsedTurn] = []
    for offset, match in enumerate(matches):
        end = matches[offset + 1].start() if offset + 1 < len(matches) else len(remainder)
        role = match.group("role").lower()
        inline_text = (match.groupdict().get("text") or "").strip()
        body_text = remainder[match.end() : end].strip()
        text = "\n".join(part for part in (inline_text, body_text) if part)
        if role not in ("user", "assistant") or not text:
            continue
        turns.append(
            _turn(
                document,
                ordinal=int(match.group("index")),
                role=role,
                text=text,
                part_index=1,
                part_count=1,
            )
        )
    return tuple(turns)


def _parse_front_matter_chunk(
    document: Mapping[str, Any],
    body: str,
    front: Mapping[str, str],
    remainder: str,
) -> tuple[ParsedTurn, ...]:
    del body  # Validation and parsing are anchored to the front-matter remainder.
    result_type = str(front.get("result_type") or "")
    if result_type and result_type != "conversation_chunk":
        raise CouchFeedError(
            EXCLUSION_CHUNKS_UNPARSEABLE,
            detail_kind="feed_front_matter_invalid",
        )
    expected = str(document.get("session_id_hash") or "")
    front_session_hash = str(front.get("session_id_hash") or "")
    if front_session_hash and expected and front_session_hash != expected:
        raise CouchFeedError(
            EXCLUSION_CHUNKS_UNPARSEABLE,
            detail_kind="feed_chunk_session_mismatch",
        )

    start_raw = front.get("turn_start_index")
    if start_raw is None or str(start_raw) == "":
        start_raw = document.get("turn_start_index")
    start_ordinal = _front_matter_int(start_raw, default=0)
    part_index = _front_matter_int(
        front.get("part_index")
        or front.get("turn_part_index")
        or document.get("part_index")
        or 1,
        default=1,
    )
    part_count = _front_matter_int(
        front.get("part_count")
        or front.get("turn_part_count")
        or document.get("part_count")
        or 1,
        default=1,
    )
    end_raw = front.get("turn_end_index")
    if end_raw is None or str(end_raw) == "":
        end_raw = document.get("turn_end_index")
    end_ordinal = _front_matter_int(end_raw, default=start_ordinal)
    if part_index < 1 or part_count < part_index:
        raise CouchFeedError(
            EXCLUSION_CHUNKS_UNPARSEABLE,
            detail_kind="feed_front_matter_invalid",
        )

    clean_remainder = _strip_tool_events_section(remainder)
    jsonl_turns, has_jsonl_records = _parse_front_matter_jsonl_turns(
        document,
        clean_remainder,
        start_ordinal=start_ordinal,
    )
    if jsonl_turns:
        return jsonl_turns
    if has_jsonl_records:
        return ()

    chunk_text_match = _FRONT_MATTER_CHUNK_TEXT_RE.search(clean_remainder)
    if chunk_text_match is not None:
        inner = clean_remainder[chunk_text_match.end() :].strip("\r\n")
        legacy_match = _legacy_chunk_start_match(inner)
        if legacy_match is not None:
            _check_legacy_session_hash(document, legacy_match)
            try:
                legacy_turns = _parse_legacy_chunk_body(
                    document,
                    inner,
                    check_declared_turn_range=False,
                )
            except CouchFeedError:
                legacy_turns = ()
            if legacy_turns:
                return legacy_turns
        chunk_text_turns, chunk_text_has_roles = _parse_front_matter_role_lines(
            document,
            inner,
            start_ordinal=start_ordinal,
            end_ordinal=end_ordinal,
            part_index=part_index,
            part_count=part_count,
            after_section_marker=True,
        )
        if chunk_text_turns:
            return chunk_text_turns
        if chunk_text_has_roles:
            return ()

    heading_turns = _parse_front_matter_turn_headings(document, clean_remainder)
    if heading_turns:
        return heading_turns

    transcript_match = _FRONT_MATTER_TRANSCRIPT_RE.search(clean_remainder)
    turns_match = _FRONT_MATTER_TURNS_RE.search(clean_remainder)
    if transcript_match is not None:
        section = clean_remainder[transcript_match.end() :]
    elif turns_match is not None:
        section = clean_remainder[turns_match.end() :]
    else:
        section = clean_remainder
    section = section.strip("\r\n")

    legacy_match = _legacy_chunk_start_match(section)
    if legacy_match is not None:
        _check_legacy_session_hash(document, legacy_match)
        try:
            legacy_turns = _parse_legacy_chunk_body(
                document,
                section,
                check_declared_turn_range=False,
            )
        except CouchFeedError:
            legacy_turns = ()
        if legacy_turns:
            return legacy_turns

    role_turns, has_role_structure = _parse_front_matter_role_lines(
        document,
        section,
        start_ordinal=start_ordinal,
        end_ordinal=end_ordinal,
        part_index=part_index,
        part_count=part_count,
        after_section_marker=transcript_match is not None or turns_match is not None,
    )
    if role_turns:
        return role_turns
    if has_role_structure:
        return ()
    raise CouchFeedError(
        EXCLUSION_CHUNKS_UNPARSEABLE,
        detail_kind="feed_chunk_format_unknown",
    )


def _parse_chunk(
    document: Mapping[str, Any],
) -> tuple[ParsedTurn, ...]:
    """Parse one canonical conversation chunk; raise on any ambiguity."""

    body = document.get("body")
    if not isinstance(body, str) or not body:
        raise CouchFeedError(
            EXCLUSION_ROLE_STRUCTURE_MISSING,
            detail_kind="feed_body_missing",
        )
    split = _split_front_matter(body)
    if split is None:
        return _parse_legacy_chunk_body(document, body, check_declared_turn_range=True)
    front, remainder = split
    return _parse_front_matter_chunk(document, body, front, remainder)


# --- Streaming chunk parse -------------------------------------------------
# Incremental equivalent of _parse_front_matter_chunk for front-matter
# bodies. Memory stays bounded by one turn (PI_STREAM_DEFAULT_MAX_TURN_BYTES)
# plus the classification counters; the full body is never materialized.
# Unsupported shapes (no front matter, legacy chunk starts, v2 bodies)
# raise _StreamUnsupportedChunk so callers can fall back to the existing
# materialized path instead of silently changing behavior.

PI_STREAM_MAX_FRONT_MATTER_BYTES = 1024 * 1024
PI_STREAM_MAX_FRONT_MATTER_LINES = 1024
PI_STREAM_DEFAULT_MAX_TURN_BYTES = 16 * 1024 * 1024
_STREAM_PARSED_TURNS_KEY = "_pi_stream_parsed_turns"
_STREAM_TRANSCRIPT_LINE_RE = re.compile(r"## Transcript[ \t]*\Z")
_STREAM_TURNS_LINE_RE = re.compile(r"## Turns[ \t]*\Z")
_STREAM_CHUNK_TEXT_LINE_RE = re.compile(r"### Chunk Text[ \t]*\Z")
_STREAM_TOOL_EVENTS_LINE_RE = re.compile(r"## Tool Events[ \t]*\Z")
_STREAM_LEGACY_HASH_LINE_RE = re.compile(r"session_id_hash: (sha256:[0-9a-f]{64})\Z")
_STREAM_LEGACY_TURN_LINE_RE = re.compile(r"turn_start_index: (\d+)\Z")
_STREAM_FENCE_RE = re.compile(r"`{3,}(?:jsonl?|ndjson)?\Z", re.IGNORECASE)
_STREAM_FENCE_CLOSE_RE = re.compile(r"\s*`{3,}\s*\Z")


class _StreamUnsupportedChunk(Exception):
    """Streaming shape not supported; caller must use the materialized path."""


def _stream_too_large() -> CouchFeedError:
    return CouchFeedError(
        EXCLUSION_MEMBER_TOO_LARGE,
        detail_kind="feed_member_too_large",
        expected_count=1,
        actual_count=0,
    )


def _normalized_stream_lines(
    lines: Iterable[str],
) -> Iterator[str]:
    for line in lines:
        if line.endswith("\n"):
            line = line[:-1]
        if line.endswith("\r"):
            line = line[:-1]
        yield line


def _stream_read_front_matter(lines: Iterator[str]) -> dict[str, str]:
    first = next(lines, None)
    if first is None or first != "---":
        raise _StreamUnsupportedChunk("streaming requires front matter")
    values: dict[str, str] = {}
    total_bytes = 0
    for count, line in enumerate(lines, start=1):
        if count > PI_STREAM_MAX_FRONT_MATTER_LINES:
            raise _StreamUnsupportedChunk("front matter exceeds line bound")
        total_bytes += len(line.encode("utf-8")) + 1
        if total_bytes > PI_STREAM_MAX_FRONT_MATTER_BYTES:
            raise _StreamUnsupportedChunk("front matter exceeds byte bound")
        if line == "---":
            return values
        if not line or line.startswith((" ", "\t", "#", "-")):
            continue
        key, sep, value = line.partition(":")
        if not sep:
            continue
        values[key.strip()] = _unquote_metadata_value(value)
    raise _StreamUnsupportedChunk("unterminated front matter")


def _stream_remainder_lines(
    line_factory: Callable[[], Iterator[str]],
) -> Iterator[str]:
    lines = _normalized_stream_lines(line_factory())
    _stream_read_front_matter(lines)
    for line in lines:
        if _STREAM_TOOL_EVENTS_LINE_RE.match(line):
            return
        yield line


def _stream_section_lines(
    line_factory: Callable[[], Iterator[str]],
    marker_re: re.Pattern[str] | None,
) -> Iterator[str]:
    seen_marker = marker_re is None
    for line in _stream_remainder_lines(line_factory):
        if not seen_marker:
            if marker_re is not None and marker_re.match(line):
                seen_marker = True
            continue
        yield line


def _stream_chunk_meta(
    document: Mapping[str, Any], front: Mapping[str, str]
) -> tuple[int, int, int, int]:
    result_type = str(front.get("result_type") or "")
    if result_type and result_type != "conversation_chunk":
        raise CouchFeedError(
            EXCLUSION_CHUNKS_UNPARSEABLE,
            detail_kind="feed_front_matter_invalid",
        )
    if front.get("schema_version") == "agent_knowledge_document.v2":
        raise _StreamUnsupportedChunk("v2 bodies use the materialized path")
    expected = str(document.get("session_id_hash") or "")
    front_session_hash = str(front.get("session_id_hash") or "")
    if front_session_hash and expected and front_session_hash != expected:
        raise CouchFeedError(
            EXCLUSION_CHUNKS_UNPARSEABLE,
            detail_kind="feed_chunk_session_mismatch",
        )
    start_raw = front.get("turn_start_index")
    if start_raw is None or str(start_raw) == "":
        start_raw = document.get("turn_start_index")
    start_ordinal = _front_matter_int(start_raw, default=0)
    part_index = _front_matter_int(
        front.get("part_index")
        or front.get("turn_part_index")
        or document.get("part_index")
        or 1,
        default=1,
    )
    part_count = _front_matter_int(
        front.get("part_count")
        or front.get("turn_part_count")
        or document.get("part_count")
        or 1,
        default=1,
    )
    end_raw = front.get("turn_end_index")
    if end_raw is None or str(end_raw) == "":
        end_raw = document.get("turn_end_index")
    end_ordinal = _front_matter_int(end_raw, default=start_ordinal)
    if part_index < 1 or part_count < part_index:
        raise CouchFeedError(
            EXCLUSION_CHUNKS_UNPARSEABLE,
            detail_kind="feed_front_matter_invalid",
        )
    return start_ordinal, part_index, part_count, end_ordinal


class _StreamClassification:
    __slots__ = (
        "has_transcript",
        "has_turns",
        "has_chunk_text",
        "jsonl_slice",
        "legacy_chunk_text",
        "legacy_section",
    )

    def __init__(self) -> None:
        self.has_transcript = False
        self.has_turns = False
        self.has_chunk_text = False
        self.jsonl_slice = False
        self.legacy_chunk_text = False
        self.legacy_section = False


def _stream_is_skippable_jsonl_preamble(line: str) -> bool:
    stripped = line.strip()
    return (
        not stripped
        or stripped.startswith("#")
        or re.fullmatch(r"[-*_]{3,}", stripped) is not None
        or stripped.startswith("- ")
        or stripped == "-"
    )


def _stream_classify(
    line_factory: Callable[[], Iterator[str]],
) -> _StreamClassification:
    """One bounded-memory pass deciding JSONL slice + legacy starts."""

    result = _StreamClassification()
    # Per-candidate JSONL state: key None = whole remainder.
    candidates: dict[str | None, dict[str, object]] = {
        None: {"stage": "skip", "slice": False, "fence": False},
        "transcript": {"stage": "wait", "slice": False, "fence": False},
        "turns": {"stage": "wait", "slice": False, "fence": False},
        "chunk_text": {"stage": "wait", "slice": False, "fence": False},
    }
    # Independent legacy-start probes, one per candidate section. The
    # section probe chosen at the end follows marker priority, matching
    # _parse_front_matter_chunk's transcript/turns/whole-remainder choice.
    legacy_probes: dict[str, dict[str, object]] = {
        "chunk_text": {"stage": "seek_marker", "hit": False, "blanks": 0},
        "transcript": {"stage": "seek_marker", "hit": False, "blanks": 0},
        "turns": {"stage": "seek_marker", "hit": False, "blanks": 0},
        "none": {"stage": "skip_blank", "hit": False, "blanks": 0},
    }

    def advance_legacy(probe_name: str, line: str, is_marker_line: bool) -> None:
        probe = legacy_probes[probe_name]
        stage = probe["stage"]
        if stage == "done":
            return
        if stage == "seek_marker":
            if is_marker_line:
                probe["stage"] = "skip_blank"
            return
        if stage == "skip_blank":
            if not line:
                return
            if _STREAM_LEGACY_HASH_LINE_RE.match(line):
                probe["stage"] = "turn"
                probe["blanks"] = 0
            else:
                probe["stage"] = "done"
            return
        # stage == "turn": legacy regex allows one blank line between fields.
        if not line:
            probe["blanks"] = int(probe["blanks"]) + 1
            if int(probe["blanks"]) > 1:
                probe["stage"] = "done"
            return
        if _STREAM_LEGACY_TURN_LINE_RE.match(line):
            probe["hit"] = True
        probe["stage"] = "done"

    for line in _stream_remainder_lines(line_factory):
        is_transcript = _STREAM_TRANSCRIPT_LINE_RE.match(line) is not None
        first_transcript = is_transcript and not result.has_transcript
        is_turns = _STREAM_TURNS_LINE_RE.match(line) is not None
        first_turns = is_turns and not result.has_turns
        is_chunk_text = _STREAM_CHUNK_TEXT_LINE_RE.match(line) is not None
        first_chunk_text = is_chunk_text and not result.has_chunk_text
        if first_transcript:
            result.has_transcript = True
            candidates["transcript"]["stage"] = "skip"
        if first_turns:
            result.has_turns = True
            candidates["turns"]["stage"] = "skip"
        if first_chunk_text:
            result.has_chunk_text = True
            candidates["chunk_text"]["stage"] = "skip"
        advance_legacy("chunk_text", line, first_chunk_text)
        advance_legacy("transcript", line, first_transcript)
        advance_legacy("turns", line, first_turns)
        advance_legacy("none", line, False)

        for candidate in candidates.values():
            stage = candidate["stage"]
            if stage == "wait":
                continue
            if stage == "skip":
                if _stream_is_skippable_jsonl_preamble(line):
                    continue
                stripped = line.strip()
                if _STREAM_FENCE_RE.fullmatch(stripped):
                    candidate["stage"] = "fence_blank"
                    candidate["fence"] = True
                    continue
                candidate["stage"] = "done"
                candidate["slice"] = stripped.startswith("{")
                continue
            if stage == "fence_blank":
                if not line.strip():
                    continue
                candidate["stage"] = "done"
                candidate["slice"] = line.strip().startswith("{")
                continue

    chosen: str | None
    if result.has_transcript:
        chosen = "transcript"
    elif result.has_turns:
        chosen = "turns"
    elif result.has_chunk_text:
        chosen = "chunk_text"
    else:
        chosen = None
    result.jsonl_slice = bool(candidates[chosen]["slice"])
    result.legacy_chunk_text = bool(legacy_probes["chunk_text"]["hit"])
    section_probe = chosen if chosen in ("transcript", "turns") else "none"
    result.legacy_section = bool(legacy_probes[section_probe]["hit"])
    return result


def _stream_jsonl_slice_lines(
    line_factory: Callable[[], Iterator[str]],
    classification: _StreamClassification,
) -> Iterator[str]:
    marker_re: re.Pattern[str] | None = None
    if classification.has_transcript:
        marker_re = _STREAM_TRANSCRIPT_LINE_RE
    elif classification.has_turns:
        marker_re = _STREAM_TURNS_LINE_RE
    elif classification.has_chunk_text:
        marker_re = _STREAM_CHUNK_TEXT_LINE_RE
    stage = "skip"
    fenced = False
    for line in _stream_section_lines(line_factory, marker_re):
        if stage == "skip":
            if _stream_is_skippable_jsonl_preamble(line):
                continue
            if _STREAM_FENCE_RE.fullmatch(line.strip()):
                stage = "fence_blank"
                fenced = True
                continue
            stage = "body"
            yield line
            continue
        if stage == "fence_blank":
            if not line.strip():
                continue
            stage = "body"
            yield line
            continue
        if fenced and _STREAM_FENCE_CLOSE_RE.match(line):
            return
        yield line
    return


def _iter_jsonl_chunk_turns(
    document: Mapping[str, Any],
    lines: Iterable[str],
    *,
    start_ordinal: int,
    state: _JsonlStreamState,
) -> Iterator[ParsedTurn]:
    codex_buffer: list[tuple[str, str, str]] = []
    emitted = 0
    for kind, value in _iter_jsonl_turn_events(
        document, lines, start_ordinal=start_ordinal, state=state
    ):
        if kind == "turn":
            emitted += 1
            yield value
        else:
            codex_buffer.append(value)
    if emitted == 0 and codex_buffer:
        buffer: list[ParsedTurn] = []
        for role, text_content, observed_at in codex_buffer:
            _append_jsonl_turn(
                document,
                buffer,
                start_ordinal=start_ordinal,
                role=role,
                text=text_content,
                observed_at=observed_at,
            )
        yield from buffer


class _RoleStreamState:
    __slots__ = ("enabled", "has_role_structure", "matches", "leading_lines", "saw_unrecognized_leading")

    def __init__(self) -> None:
        self.enabled = False
        self.has_role_structure = False
        self.matches: list[tuple[int, str, str | None]] = []
        self.leading_lines: list[str] = []
        self.saw_unrecognized_leading = False


def _stream_scan_role_lines(
    document: Mapping[str, Any],
    section_lines: Iterable[str],
    *,
    start_ordinal: int,
    end_ordinal: int,
    part_index: int,
    part_count: int,
    after_section_marker: bool,
    max_turn_bytes: int,
    state: _RoleStreamState,
) -> bool:
    """Scan matches + leading lines; False means the format is rejected."""

    matches = state.matches
    leading_lines = state.leading_lines
    expected = str(document.get("session_id_hash") or "")
    multipart_continuation = part_count > 1 and part_index > 1
    leading_bytes = 0
    for index, line in enumerate(section_lines):
        matched = _match_front_matter_role_line(line)
        if matched is not None:
            role, inline_text = matched
            matches.append((index, role, inline_text))
            continue
        if matches:
            continue
        stripped = line.strip()
        key, value = _metadata_key_and_value(line)
        if key == "session_id_hash" and expected and value and value != expected:
            raise CouchFeedError(
                EXCLUSION_CHUNKS_UNPARSEABLE,
                detail_kind="feed_chunk_session_mismatch",
            )
        if multipart_continuation and (after_section_marker or leading_lines):
            if key:
                continue
            leading_lines.append(line)
            leading_bytes += len(line.encode("utf-8")) + 1
            if leading_bytes > max_turn_bytes:
                raise _stream_too_large()
            continue
        if (
            not stripped
            or stripped.startswith("#")
            or stripped.startswith("- ")
            or stripped == "-"
            or re.fullmatch(r"[-*_]{3,}", stripped)
            or key
        ):
            continue
        if multipart_continuation:
            leading_lines.append(line)
            leading_bytes += len(line.encode("utf-8")) + 1
            if leading_bytes > max_turn_bytes:
                raise _stream_too_large()
            continue
        state.saw_unrecognized_leading = True
    if not matches:
        return False
    if state.saw_unrecognized_leading:
        expected_turns = end_ordinal - start_ordinal + 1
        if part_count != 1 or expected_turns < 1 or len(matches) != expected_turns:
            return False
    state.has_role_structure = True
    return True


def _iter_stream_role_lines(
    document: Mapping[str, Any],
    section_factory: Callable[[], Iterator[str]],
    *,
    start_ordinal: int,
    end_ordinal: int,
    part_index: int,
    part_count: int,
    after_section_marker: bool,
    max_turn_bytes: int,
    state: _RoleStreamState,
) -> Iterator[ParsedTurn]:
    enabled = _stream_scan_role_lines(
        document,
        section_factory(),
        start_ordinal=start_ordinal,
        end_ordinal=end_ordinal,
        part_index=part_index,
        part_count=part_count,
        after_section_marker=after_section_marker,
        max_turn_bytes=max_turn_bytes,
        state=state,
    )
    if not enabled:
        if state.matches:
            return
        if part_count > 1 and part_index > 1:
            buffered: list[str] = []
            total = 0
            for line in section_factory():
                total += len(line.encode("utf-8")) + 1
                if total > max_turn_bytes:
                    raise _stream_too_large()
                buffered.append(line)
            text = "\n".join(buffered).strip()
            if text:
                yield _turn(
                    document,
                    ordinal=start_ordinal,
                    role="",
                    text=text,
                    part_index=part_index,
                    part_count=part_count,
                )
        return

    leading_text = "\n".join(state.leading_lines).strip()
    if len(leading_text.encode("utf-8")) > max_turn_bytes:
        raise _stream_too_large()
    single_turn_split = (
        part_count > 1
        and start_ordinal == end_ordinal
        and len(state.matches) <= 1
        and not leading_text
    )
    if leading_text:
        yield _turn(
            document,
            ordinal=start_ordinal,
            role="",
            text=leading_text,
            part_index=part_index,
            part_count=part_count,
        )
    dialogue_count = 0
    match_by_index = {idx: (role, inline) for idx, role, inline in state.matches}
    current_role: str | None = None
    block_lines: list[str] = []
    block_bytes = 0

    def flush_block() -> ParsedTurn | None:
        nonlocal dialogue_count, block_lines, block_bytes
        if current_role is None:
            return None
        text = "\n".join(block_lines).strip()
        block_lines = []
        block_bytes = 0
        if current_role not in ("user", "assistant") or not text:
            return None
        if part_count > 1 and single_turn_split:
            effective_part_index, effective_part_count = part_index, part_count
        else:
            effective_part_index, effective_part_count = 1, 1
        turn = _turn(
            document,
            ordinal=start_ordinal + dialogue_count,
            role=current_role,
            text=text,
            part_index=effective_part_index,
            part_count=effective_part_count,
        )
        dialogue_count += 1
        return turn

    for index, line in enumerate(section_factory()):
        matched = match_by_index.get(index)
        if matched is not None:
            turn = flush_block()
            if turn is not None:
                yield turn
            current_role, inline_text = matched
            block_lines = []
            block_bytes = 0
            if inline_text is not None:
                block_lines.append(inline_text)
                block_bytes += len(inline_text.encode("utf-8")) + 1
                if block_bytes > max_turn_bytes:
                    raise _stream_too_large()
            continue
        if current_role is None:
            continue
        block_bytes += len(line.encode("utf-8")) + 1
        if block_bytes > max_turn_bytes:
            raise _stream_too_large()
        block_lines.append(line)
    turn = flush_block()
    if turn is not None:
        yield turn


def _iter_stream_headings(
    document: Mapping[str, Any],
    lines: Iterable[str],
    *,
    max_turn_bytes: int,
) -> Iterator[ParsedTurn]:
    current_index: int | None = None
    current_role = ""
    inline_text = ""
    body_lines: list[str] = []
    body_bytes = 0

    def flush_turn() -> ParsedTurn | None:
        if current_index is None:
            return None
        body_text = "\n".join(body_lines).strip()
        text = "\n".join(part for part in (inline_text, body_text) if part)
        if current_role not in ("user", "assistant") or not text:
            return None
        return _turn(
            document,
            ordinal=current_index,
            role=current_role,
            text=text,
            part_index=1,
            part_count=1,
        )

    for line in lines:
        match = _FRONT_MATTER_TURN_HEADING_RE.match(line)
        if match is not None:
            turn = flush_turn()
            if turn is not None:
                yield turn
            current_index = int(match.group("index"))
            current_role = match.group("role").lower()
            inline_text = (match.groupdict().get("text") or "").strip()
            body_lines = []
            body_bytes = 0
            continue
        if current_index is None:
            continue
        body_bytes += len(line.encode("utf-8")) + 1
        if body_bytes > max_turn_bytes:
            raise _stream_too_large()
        body_lines.append(line)
    turn = flush_turn()
    if turn is not None:
        yield turn


def _iter_parse_chunk_stream(
    document: Mapping[str, Any],
    line_factory: Callable[[], Iterator[str]],
    *,
    max_turn_bytes: int = PI_STREAM_DEFAULT_MAX_TURN_BYTES,
    front_sink: dict[str, str] | None = None,
) -> Iterator[ParsedTurn]:
    """Yield turns from a front-matter chunk body without materializing it.

    ``line_factory`` must return a fresh line iterator per call (the parser
    makes bounded-memory passes for classification and emission). Raises
    :class:`_StreamUnsupportedChunk` for shapes routed to the materialized
    parser, :class:`CouchFeedError` with the same reason codes as
    :func:`_parse_chunk` for parse failures, and
    ``EXCLUSION_MEMBER_TOO_LARGE`` when one turn exceeds ``max_turn_bytes``.
    """

    if isinstance(max_turn_bytes, bool) or not isinstance(max_turn_bytes, int) or max_turn_bytes < 1:
        raise ValueError("max_turn_bytes must be a positive integer")
    front_lines = _normalized_stream_lines(line_factory())
    front = _stream_read_front_matter(front_lines)
    if front_sink is not None:
        front_sink.update(front)
    start_ordinal, part_index, part_count, end_ordinal = _stream_chunk_meta(
        document, front
    )
    classification = _stream_classify(line_factory)

    def check_turn_size(turn: ParsedTurn) -> ParsedTurn:
        if len(turn.redacted_text.encode("utf-8")) > max_turn_bytes:
            raise _stream_too_large()
        return turn

    if classification.jsonl_slice:
        state = _JsonlStreamState()
        emitted = 0
        for turn in _iter_jsonl_chunk_turns(
            document,
            _stream_jsonl_slice_lines(line_factory, classification),
            start_ordinal=start_ordinal,
            state=state,
        ):
            emitted += 1
            yield check_turn_size(turn)
        if emitted or state.has_jsonl_records:
            return

    if classification.has_chunk_text:
        if classification.legacy_chunk_text:
            raise _StreamUnsupportedChunk("legacy chunk-text start")
        role_state = _RoleStreamState()
        emitted = 0
        for turn in _iter_stream_role_lines(
            document,
            lambda: _stream_section_lines(line_factory, _STREAM_CHUNK_TEXT_LINE_RE),
            start_ordinal=start_ordinal,
            end_ordinal=end_ordinal,
            part_index=part_index,
            part_count=part_count,
            after_section_marker=True,
            max_turn_bytes=max_turn_bytes,
            state=role_state,
        ):
            emitted += 1
            yield check_turn_size(turn)
        if emitted or role_state.has_role_structure:
            return

    heading_emitted = 0
    for turn in _iter_stream_headings(document, _stream_remainder_lines(line_factory), max_turn_bytes=max_turn_bytes):
        heading_emitted += 1
        yield check_turn_size(turn)
    if heading_emitted:
        return

    if classification.legacy_section:
        raise _StreamUnsupportedChunk("legacy section start")
    marker_re: re.Pattern[str] | None = None
    if classification.has_transcript:
        marker_re = _STREAM_TRANSCRIPT_LINE_RE
    elif classification.has_turns:
        marker_re = _STREAM_TURNS_LINE_RE
    role_state = _RoleStreamState()
    emitted = 0
    for turn in _iter_stream_role_lines(
        document,
        lambda marker_re=marker_re: _stream_section_lines(line_factory, marker_re),
        start_ordinal=start_ordinal,
        end_ordinal=end_ordinal,
        part_index=part_index,
        part_count=part_count,
        after_section_marker=(classification.has_transcript or classification.has_turns),
        max_turn_bytes=max_turn_bytes,
        state=role_state,
    ):
        emitted += 1
        yield check_turn_size(turn)
    if emitted or role_state.has_role_structure:
        return
    raise CouchFeedError(
        EXCLUSION_CHUNKS_UNPARSEABLE,
        detail_kind="feed_chunk_format_unknown",
    )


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
        raise CouchFeedError(
            EXCLUSION_ROLE_STRUCTURE_MISSING,
            detail_kind="feed_body_missing",
        )
    if observed_at is not None:
        quality = "exact_turn_ts"
    else:
        observed_at, quality = _chunk_time(document, part_count=part_count)
    # Hash the turn itself, never the enclosing chunk: appending a turn
    # re-chunks the tail and changes the chunk hash even when earlier turns
    # are byte-identical, which would rewrite already-committed prefix
    # digests.  Ordinal + role + own text keep the record hash stable.
    body_hash = sha256_hash(
        f"pi-turn.v1\n{ordinal}\n{role}\n{part_index}\n{part_count}\n{text}"
    )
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
        merged_text = "".join(part.redacted_text for part in parts)
        merged.append(
            ParsedTurn(
                ordinal=ordinal,
                role=role,
                redacted_text=merged_text,
                observed_at=first.observed_at,
                timestamp_quality=first.timestamp_quality,
                part_index=1,
                part_count=1,
                chunk_id=first.chunk_id,
                chunk_body_hash=sha256_hash(
                    f"pi-turn.v1\n{ordinal}\n{role}\n1\n1\n{merged_text}"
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


def validate_turn_ordinals(turns: Sequence[ParsedTurn]) -> None:
    """Fail closed when reconstructed turns contain duplicate or regressed ordinals.

    This is a post-enumeration snapshot data-integrity invariant (not a
    pagination check): ``pi_source_snapshot.v1`` and downstream
    :mod:`agent_knowledge.llm_brain_core.pi_compact.slicer` rely on strictly
    increasing ``source_ordinal`` values for ``offsets[source_ordinal]``,
    ``scanned_ordinal_start..end``, ``event_id_hash``, and prefix digests.
    """

    for index, turn in enumerate(turns):
        if index and turn.ordinal <= turns[index - 1].ordinal:
            detail_kind = (
                "feed_snapshot_ordinal_duplicate"
                if turn.ordinal == turns[index - 1].ordinal
                else "feed_snapshot_ordinal_regressed"
            )
            raise CouchFeedError(
                EXCLUSION_ROLE_STRUCTURE_MISSING,
                detail_kind=detail_kind,
                expected_count=len(turns),
                actual_count=index,
            )


def _parse_session_chunks(
    chunks: Sequence[Mapping[str, Any]],
    *,
    check_duplicates: bool = True,
    allow_empty_turns: bool = False,
) -> tuple[tuple[ParsedTurn, ...], tuple[int, ...], tuple[ParsedWork, ...], bool]:
    """Parse sorted session chunks and validate final snapshot ordinal monotonicity.

    In ``_all_docs`` mode this runs once after keyset ``_id``-range enumeration
    has gathered all chunks of the session, enforcing snapshot data integrity
    without driving pagination or bookmark retries.
    """

    parsed: list[ParsedTurn] = []
    source_work: list[ParsedWork] = []
    v2_mode = False
    next_v2_ordinal = 1
    def chunk_sort_key(chunk: Mapping[str, Any]) -> tuple[int, int, str]:
        front: Mapping[str, str] = {}
        body = chunk.get("body")
        if isinstance(body, str):
            split = _split_front_matter(body)
            if split is not None:
                front = split[0]
        start = chunk.get("turn_start_index") or front.get("turn_start_index") or 0
        part = (
            chunk.get("part_index")
            or chunk.get("turn_part_index")
            or front.get("part_index")
            or front.get("turn_part_index")
            or 1
        )
        try:
            start_int = int(start or 0)
        except (TypeError, ValueError):
            start_int = 0
        try:
            part_int = int(part or 1)
        except (TypeError, ValueError):
            part_int = 1
        return start_int, part_int, str(chunk.get("_id") or "")

    ordered_chunks = sorted(chunks, key=chunk_sort_key)
    if not ordered_chunks:
        return (), (), (), False
    for chunk in ordered_chunks:
        chunk_body = chunk.get("body")
        stream_turns = chunk.get(_STREAM_PARSED_TURNS_KEY)
        if isinstance(stream_turns, tuple):
            # Streamed at fetch time from a hash-verified spool; the body
            # was never materialized. Non-v2 by construction (the streaming
            # parser rejects v2 front matter as unsupported).
            parsed.extend(stream_turns)
        elif isinstance(chunk_body, str) and _is_v2_body(chunk_body):
            chunk_turns = _parse_chunk(chunk)
            if not chunk_turns:
                pass
            elif not v2_mode and any(
                turn.part_count > 1 and turn.role != "" for turn in chunk_turns
            ):
                parsed.extend(chunk_turns)
            elif (
                not v2_mode
                and chunk_turns
                and all(turn.role == "" for turn in chunk_turns)
                and any(turn.part_count > 1 for turn in chunk_turns)
                and parsed
                and parsed[-1].part_count > 1
                and parsed[-1].ordinal == chunk_turns[0].ordinal
            ):
                parsed.extend(chunk_turns)
            else:
                v2_mode = True
                if parsed:
                    # Mixed v1/v2 sessions: v2 snapshot ordinals are
                    # session-relative (renumbered from 1 for pure-v2), so
                    # continue after the last already-parsed turn instead of
                    # restarting at 1 and regressing/duplicating ordinals.
                    next_v2_ordinal = max(
                        next_v2_ordinal, parsed[-1].ordinal + 1
                    )
                for turn in chunk_turns:
                    if turn.role == "" and turn.part_count > 1:
                        if parsed:
                            last = parsed[-1]
                            merged_text = f"{last.redacted_text}\n{turn.redacted_text}"
                            parsed[-1] = replace(
                                last,
                                redacted_text=merged_text,
                                chunk_body_hash=sha256_hash(
                                    f"pi-turn.v1\n{last.ordinal}\n{last.role}\n1\n1\n{merged_text}"
                                ),
                            )
                        continue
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
    if not parsed:
        if allow_empty_turns:
            return (), (), tuple(source_work), False
        raise CouchFeedError(
            EXCLUSION_CHUNKS_UNPARSEABLE,
            detail_kind="feed_zero_dialogue_records",
        )
    if v2_mode and not any(turn.part_count > 1 for turn in parsed):
        turns: tuple[ParsedTurn, ...] = tuple(parsed)
        incomplete_ordinals: tuple[int, ...] = ()
    else:
        if check_duplicates:
            seen_turn_keys: set[tuple[int, int]] = set()
            for index, turn in enumerate(parsed):
                turn_key = (turn.ordinal, turn.part_index)
                if index > 0:
                    previous = parsed[index - 1]
                    if turn.ordinal < previous.ordinal:
                        raise CouchFeedError(
                            EXCLUSION_ROLE_STRUCTURE_MISSING,
                            detail_kind="feed_snapshot_ordinal_regressed",
                            expected_count=len(parsed),
                            actual_count=index,
                        )
                    if turn.ordinal == previous.ordinal and (
                        turn_key == (previous.ordinal, previous.part_index)
                        or turn.part_count == 1
                        or previous.part_count == 1
                        or turn.part_index <= previous.part_index
                    ):
                        raise CouchFeedError(
                            EXCLUSION_ROLE_STRUCTURE_MISSING,
                            detail_kind="feed_snapshot_ordinal_duplicate",
                            expected_count=len(parsed),
                            actual_count=index,
                        )
                if turn_key in seen_turn_keys:
                    raise CouchFeedError(
                        EXCLUSION_ROLE_STRUCTURE_MISSING,
                        detail_kind="feed_snapshot_ordinal_duplicate",
                        expected_count=len(parsed),
                        actual_count=index,
                    )
                seen_turn_keys.add(turn_key)
        turns, incomplete_ordinals = _merge_split_turns(parsed)
        if not turns and not allow_empty_turns:
            raise CouchFeedError(
                EXCLUSION_CHUNKS_UNPARSEABLE,
                detail_kind="feed_split_incomplete",
            )
    validate_turn_ordinals(turns)
    return turns, incomplete_ordinals, tuple(source_work), True


def _collect_session_docs_paged(
    store: Any,
    *,
    session_id_hash: str,
    doc_type: str,
    page_size: int = 128,
) -> list[dict[str, Any]]:
    """Collect non-snapshot session docs page-by-page without reading caches or ``update_seq``."""

    collected: list[dict[str, Any]] = []
    bookmark = ""
    seen_bookmarks: set[str] = set()
    while True:
        page_docs, next_bookmark = store.find_session_page(
            session_id_hash=session_id_hash,
            doc_type=doc_type,
            bookmark=bookmark,
            page_size=page_size,
        )
        for doc in page_docs or ():
            if isinstance(doc, Mapping) and not _is_immutable_source_copy(doc):
                collected.append(dict(doc))
        if not next_bookmark:
            break
        if next_bookmark == bookmark or next_bookmark in seen_bookmarks:
            raise CouchFeedError(EXCLUSION_SOURCE_UNRESOLVED, detail_kind="feed_store_error")
        seen_bookmarks.add(bookmark)
        bookmark = next_bookmark
    return collected


def _resolve_session_chunks_paged(
    store: Any,
    *,
    session_id_hash: str,
    max_ordinal_retries: int,
    page_size: int = 128,
) -> tuple[list[dict[str, Any]], int, bool]:
    """Read conversation chunks page-by-page and retry from the last confirmed bookmark on ordinal anomalies."""

    confirmed_bookmark = ""
    confirmed_chunks: list[dict[str, Any]] = []
    confirmed_doc_ids: set[str] = set()
    seen_bookmarks: set[str] = set()
    retries_used = 0
    while True:
        page_docs, next_bookmark = store.find_session_page(
            session_id_hash=session_id_hash,
            doc_type=SourceDocType.CONVERSATION_CHUNK,
            bookmark=confirmed_bookmark,
            page_size=page_size,
        )
        if not page_docs:
            break
        page_chunks = [
            dict(doc)
            for doc in page_docs
            if isinstance(doc, Mapping) and not _is_immutable_source_copy(doc)
        ]
        if page_chunks:
            try:
                page_doc_ids: set[str] = set()
                duplicate_doc_index: int | None = None
                for doc_index, doc in enumerate(page_chunks):
                    doc_id = str(doc.get("_id") or "")
                    if doc_id and (doc_id in confirmed_doc_ids or doc_id in page_doc_ids):
                        duplicate_doc_index = len(confirmed_chunks) + doc_index
                        break
                    if doc_id:
                        page_doc_ids.add(doc_id)
                candidate_chunks = confirmed_chunks + page_chunks
                if duplicate_doc_index is not None:
                    # Try turn-level validation first so counts stay turn-aligned when available.
                    _parse_session_chunks(candidate_chunks, check_duplicates=True, allow_empty_turns=True)
                    raise CouchFeedError(
                        EXCLUSION_ROLE_STRUCTURE_MISSING,
                        detail_kind="feed_snapshot_ordinal_duplicate",
                        expected_count=len(candidate_chunks),
                        actual_count=duplicate_doc_index,
                    )
                _parse_session_chunks(candidate_chunks, check_duplicates=True, allow_empty_turns=True)
            except CouchFeedError as exc:
                if is_ordinal_anomaly_error(exc):
                    if retries_used < max_ordinal_retries:
                        retries_used += 1
                        continue
                    raise CouchFeedError(
                        exc.reason_code,
                        detail_kind=exc.detail_kind,
                        expected_count=exc.expected_count,
                        actual_count=exc.actual_count,
                        retry_attempts=retries_used,
                        last_confirmed_bookmark_present=bool(confirmed_bookmark),
                    ) from exc
                raise
            confirmed_chunks.extend(page_chunks)
            confirmed_doc_ids.update(
                str(doc.get("_id") or "") for doc in page_chunks if doc.get("_id")
            )
        if not next_bookmark:
            break
        if next_bookmark == confirmed_bookmark or next_bookmark in seen_bookmarks:
            raise CouchFeedError(EXCLUSION_SOURCE_UNRESOLVED, detail_kind="feed_store_error")
        seen_bookmarks.add(confirmed_bookmark)
        confirmed_bookmark = next_bookmark
    return confirmed_chunks, retries_used, bool(confirmed_bookmark)


def _session_member_alldocs_range(
    doc_type: str, session_id_hash: str
) -> tuple[str, str]:
    """Return the exact ``_all_docs`` ``(startkey, endkey)`` for one session's docs.

    Canonical IDs from :mod:`agent_knowledge.couchdb_source.document_model` are:
    * ``transcript_session:{hash_hex}`` -> exact single-key range
    * ``conversation_chunk:{hash_hex}:{chunk_id}`` -> prefix range
    * ``tool_evidence_bundle:{hash_hex}:p{part_index:03d}`` -> prefix range
    Revision copies (``{doc_type}:snapshot:...``, ``current:...``, ``revision:...``)
    fall outside ``{doc_type}:{hash_hex}:`` because ``hash_hex`` is 64 hex chars.
    """

    if not _is_hash(session_id_hash):
        raise CouchFeedError(
            PI_ALLDOCS_UNAVAILABLE,
            detail_kind="feed_selector_invalid",
            expected_count=1,
            actual_count=0,
        )
    hash_hex = session_id_hash.split(":", 1)[1]
    if doc_type == SourceDocType.TRANSCRIPT_SESSION:
        exact_id = _session_doc_id(session_id_hash)
        return exact_id, exact_id
    if doc_type in (
        SourceDocType.CONVERSATION_CHUNK,
        SourceDocType.TOOL_EVIDENCE_BUNDLE,
    ):
        prefix = f"{doc_type}:{hash_hex}:"
        return prefix, f"{prefix}\ufff0"
    raise CouchFeedError(
        PI_ALLDOCS_UNAVAILABLE,
        detail_kind="feed_selector_invalid",
        expected_count=1,
        actual_count=0,
    )


def _materialize_member_documents(
    fetched_by_id: dict[str, Any],
    doc_ids: Sequence[str],
    *,
    expected_doc_type: str,
    expected_session_hash: str,
) -> list[dict[str, Any]]:
    """Validate fetched member documents and drop missing/copies uniformly."""

    documents: list[dict[str, Any]] = []
    for doc_id in doc_ids:
        document = fetched_by_id.get(doc_id)
        if document is None:
            continue
        if not isinstance(document, Mapping):
            raise CouchFeedError(
                PI_ALLDOCS_UNAVAILABLE,
                detail_kind="feed_alldocs_doc_shape",
                expected_count=len(doc_ids),
                actual_count=len(documents),
            )
        if document.get("_deleted") is True:
            continue
        if str(document.get("_id") or "") != doc_id:
            raise CouchFeedError(
                PI_ALLDOCS_DOC_MISMATCH,
                detail_kind="feed_alldocs_doc_id_mismatch",
                expected_count=1,
                actual_count=0,
            )
        if str(document.get("doc_type") or "") != expected_doc_type:
            continue
        if _is_revision_copy(document) or _is_immutable_source_copy(document):
            continue
        if str(document.get("session_id_hash") or "") != expected_session_hash:
            raise CouchFeedError(
                PI_ALLDOCS_DOC_MISMATCH,
                detail_kind="feed_alldocs_doc_id_mismatch",
                expected_count=1,
                actual_count=0,
            )
        documents.append(dict(document))
    return documents


def _is_response_too_large_error(exc: BaseException) -> bool:
    return _classify_store_exception(exc) == "feed_response_too_large"


def _accepts_keyword(fn: Any, name: str) -> bool:
    try:
        params = inspect.signature(fn).parameters
    except (TypeError, ValueError):
        return False
    if name in params:
        return True
    return any(p.kind is inspect.Parameter.VAR_KEYWORD for p in params.values())


PI_MEMBER_FETCH_MAX_RESPONSE_BYTES = 8 * 1024 * 1024
PI_LEGACY_DESCRIPTOR_FIELDS = (
    "_id",
    "doc_type",
    "session_id_hash",
    "content_hash",
    "project",
    # Small scalar fields the streaming chunk path needs to build an
    # equivalent document stub without fetching the oversized body.
    "chunk_id",
    "turn_start_index",
    "turn_end_index",
    "part_index",
    "part_count",
    "observed_at_start",
    "observed_at_end",
)


def _fetch_spooled_member_document(store: Any, doc_id: str, expected_hash: str) -> Any:
    """Fetch one oversized member through the spool seam.

    A single document can exceed the buffered page cap (8 MiB) by itself;
    the spool fallback streams it under the spool response budget instead of
    failing the whole session resolve closed inside the buffered path.
    """

    from ...couchdb_source.spool_reader import response_budget_bytes

    spooled = getattr(store, "get_document_spooled", None)
    if callable(spooled):
        try:
            document = spooled(doc_id, max_response_bytes=response_budget_bytes())
        except CouchFeedError:
            raise
        except Exception as exc:
            if _is_response_too_large_error(exc):
                raise CouchFeedError(
                    EXCLUSION_MEMBER_TOO_LARGE,
                    detail_kind="feed_member_too_large",
                    expected_count=1,
                    actual_count=0,
                ) from exc
            raise CouchFeedError(
                EXCLUSION_SOURCE_UNRESOLVED,
                detail_kind=_classify_store_exception(exc),
                expected_count=1,
                actual_count=0,
            ) from exc
        if document is None:
            return None
        if not isinstance(document, Mapping) or str(document.get("_id") or "") != doc_id:
            raise CouchFeedError(
                EXCLUSION_SOURCE_UNRESOLVED,
                detail_kind="feed_member_doc_mismatch",
                expected_count=1,
                actual_count=0,
            )
        if expected_hash and str(document.get("content_hash") or "") != expected_hash:
            raise CouchFeedError(
                EXCLUSION_SOURCE_UNRESOLVED,
                detail_kind="feed_member_hash_mismatch",
                expected_count=1,
                actual_count=0,
            )
        return document
    bounded = getattr(store, "get_bounded", None)
    if callable(bounded) and _accepts_keyword(bounded, "max_response_bytes"):
        try:
            return bounded(doc_id, max_response_bytes=response_budget_bytes())
        except CouchFeedError:
            raise
        except Exception as exc:
            if _is_response_too_large_error(exc):
                raise CouchFeedError(
                    EXCLUSION_MEMBER_TOO_LARGE,
                    detail_kind="feed_member_too_large",
                    expected_count=1,
                    actual_count=0,
                ) from exc
            raise CouchFeedError(
                EXCLUSION_SOURCE_UNRESOLVED,
                detail_kind=_classify_store_exception(exc),
                expected_count=1,
                actual_count=0,
            ) from exc
    raise CouchFeedError(
        EXCLUSION_MEMBER_TOO_LARGE,
        detail_kind="feed_member_too_large",
        expected_count=1,
        actual_count=0,
    )


def _fetch_streamed_chunk_document(
    store: Any,
    doc_id: str,
    expected_hash: str,
    *,
    expected_session_hash: str,
    metadata: Mapping[str, Any] | None,
) -> dict[str, Any] | None:
    """Fetch one oversized chunk via spool + incremental parse.

    Returns a lightweight document (descriptor metadata, no ``body``) whose
    ``_pi_stream_parsed_turns`` entry carries the turns parsed while the
    spool body streamed past. The spool seam verifies
    ``sha256(body) == expected_hash`` before any turn is produced, matching
    the hash check in :func:`_fetch_spooled_member_document`. Unsupported
    body shapes raise :class:`_StreamUnsupportedChunk` for materialized
    fallback; missing documents return ``None`` like the buffered path.
    """

    from ...couchdb_source.spool_reader import SpooledText, SpoolBudgetExceeded

    open_spool = getattr(store, "open_document_spool", None)
    if not callable(open_spool) or not expected_hash:
        raise _StreamUnsupportedChunk("store has no spool seam or no expected hash")
    try:
        body = open_spool(doc_id, expected_hash=expected_hash)
    except TypeError as exc:
        raise _StreamUnsupportedChunk("spool seam signature mismatch") from exc
    except CouchFeedError:
        raise
    except Exception as exc:
        if _is_response_too_large_error(exc) or isinstance(exc, SpoolBudgetExceeded):
            raise _stream_too_large() from exc
        if "HTTP 404" in str(exc):
            return None
        raise CouchFeedError(
            EXCLUSION_SOURCE_UNRESOLVED,
            detail_kind=_classify_store_exception(exc),
            expected_count=1,
            actual_count=0,
        ) from exc
    spool_metadata = getattr(body, "metadata", None) or {}
    if spool_metadata.get("_id") and str(spool_metadata.get("_id")) != doc_id:
        body.close()
        raise CouchFeedError(
            EXCLUSION_SOURCE_UNRESOLVED,
            detail_kind="feed_member_doc_mismatch",
            expected_count=1,
            actual_count=0,
        )
    if spool_metadata.get("doc_type") and str(spool_metadata.get("doc_type")) != (
        SourceDocType.CONVERSATION_CHUNK
    ):
        body.close()
        raise CouchFeedError(
            EXCLUSION_SOURCE_UNRESOLVED,
            detail_kind="feed_member_doc_mismatch",
            expected_count=1,
            actual_count=0,
        )
    stub: dict[str, Any] = {
        key: value for key, value in (metadata or {}).items() if key != "body"
    }
    stub["_id"] = doc_id
    stub["doc_type"] = SourceDocType.CONVERSATION_CHUNK
    stub["session_id_hash"] = expected_session_hash
    stub["content_hash"] = expected_hash
    text = SpooledText(body)
    front_sink: dict[str, str] = {}
    try:
        turns = tuple(
            _iter_parse_chunk_stream(
                stub,
                lambda: text.iter_lines(
                    max_line_bytes=PI_STREAM_DEFAULT_MAX_TURN_BYTES
                ),
                front_sink=front_sink,
            )
        )
    except _StreamUnsupportedChunk:
        raise
    except CouchFeedError:
        raise
    except SpoolBudgetExceeded as exc:
        raise _stream_too_large() from exc
    except Exception as exc:
        raise CouchFeedError(
            EXCLUSION_SOURCE_UNRESOLVED,
            detail_kind=_classify_store_exception(exc),
            expected_count=1,
            actual_count=0,
        ) from exc
    finally:
        text.close()
    document = dict(stub)
    for field in (
        "turn_start_index",
        "turn_end_index",
        "part_index",
        "part_count",
        "turn_part_index",
        "turn_part_count",
    ):
        if not document.get(field) and front_sink.get(field):
            document[field] = front_sink[field]
    document[_STREAM_PARSED_TURNS_KEY] = turns
    return document


def _fetch_legacy_member_documents(
    store: Any,
    doc_ids: Sequence[str],
    *,
    expected_doc_type: str,
    expected_session_hash: str,
    expected_hashes: Mapping[str, str] | None = None,
    prefetched: Mapping[str, Any] | None = None,
    stream_chunk_turns: bool = False,
    chunk_metadata_by_id: Mapping[str, Mapping[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    """Bulk-fetch legacy members with a byte cap, splitting, and spool fallback.

    Oversized batches split recursively; a single oversized member falls
    back to the spool seam. Only a member that exceeds even that raises
    :data:`EXCLUSION_MEMBER_TOO_LARGE`, which the selection loop quarantines
    per session instead of aborting the run.
    """

    ids = [str(doc_id) for doc_id in doc_ids]
    fetched_by_id: dict[str, Any] = {
        str(key): value for key, value in (prefetched or {}).items()
    }
    remaining = [doc_id for doc_id in ids if doc_id not in fetched_by_id]
    expected_hashes = expected_hashes or {}

    def unresolved(exc: BaseException) -> CouchFeedError:
        return CouchFeedError(
            EXCLUSION_SOURCE_UNRESOLVED,
            detail_kind=_classify_store_exception(exc),
            expected_count=len(ids),
            actual_count=len(fetched_by_id),
        )

    def fetch_oversized_single(doc_id: str) -> Any:
        if stream_chunk_turns:
            try:
                return _fetch_streamed_chunk_document(
                    store,
                    doc_id,
                    str(expected_hashes.get(doc_id) or ""),
                    expected_session_hash=expected_session_hash,
                    metadata=(chunk_metadata_by_id or {}).get(doc_id),
                )
            except _StreamUnsupportedChunk:
                pass
        return _fetch_spooled_member_document(
            store, doc_id, str(expected_hashes.get(doc_id) or "")
        )

    def fetch_single(doc_id: str) -> Any:
        try:
            return store.get(doc_id)
        except CouchFeedError:
            raise
        except Exception as exc:
            if _is_response_too_large_error(exc):
                return fetch_oversized_single(doc_id)
            raise unresolved(exc) from exc

    get_many = getattr(store, "get_many", None)
    if callable(get_many):

        def fetch_batch(batch: list[str]) -> None:
            try:
                if _accepts_keyword(get_many, "max_response_bytes"):
                    result = get_many(
                        batch,
                        max_response_bytes=PI_MEMBER_FETCH_MAX_RESPONSE_BYTES,
                    )
                else:
                    result = get_many(batch)
            except CouchFeedError:
                raise
            except Exception as exc:
                if _is_response_too_large_error(exc):
                    if len(batch) > 1:
                        middle = len(batch) // 2
                        fetch_batch(batch[:middle])
                        fetch_batch(batch[middle:])
                        return
                    fetched_by_id[batch[0]] = fetch_oversized_single(batch[0])
                    return
                raise unresolved(exc) from exc
            if not isinstance(result, Mapping):
                raise CouchFeedError(
                    EXCLUSION_SOURCE_UNRESOLVED,
                    detail_kind="feed_member_doc_shape",
                    expected_count=len(batch),
                    actual_count=0,
                )
            for fetched_id in batch:
                fetched_by_id[fetched_id] = result.get(fetched_id)

        for start in range(0, len(remaining), PI_ALLDOCS_MEMBER_FETCH_BATCH_SIZE):
            fetch_batch(remaining[start : start + PI_ALLDOCS_MEMBER_FETCH_BATCH_SIZE])
    else:
        for doc_id in remaining:
            fetched_by_id[doc_id] = fetch_single(doc_id)
    return _materialize_member_documents(
        fetched_by_id,
        ids,
        expected_doc_type=expected_doc_type,
        expected_session_hash=expected_session_hash,
    )


def _scan_legacy_session_descriptors(
    store: Any, session_hash: str
) -> tuple[dict[str, list[dict[str, Any]]], dict[str, dict[str, Any]]]:
    """One projected descriptor scan for a whole legacy session.

    ``fields`` projection keeps oversized member bodies out of the scan
    response entirely, so one huge document cannot trip the page byte cap
    during enumeration; bodies are fetched afterwards by exact ID.  Stores
    whose paged reader ignores ``fields`` return full documents instead —
    those rows are reported as prefetched bodies so the bulk fetch does not
    refetch them.  Returns ``(descriptors_by_type, prefetched_by_id)``.
    """

    doc_types = (
        SourceDocType.TRANSCRIPT_SESSION,
        SourceDocType.CONVERSATION_CHUNK,
        SourceDocType.TOOL_EVIDENCE_BUNDLE,
    )
    buckets: dict[str, list[dict[str, Any]]] = {doc_type: [] for doc_type in doc_types}
    prefetched: dict[str, Any] = {}
    fields = list(PI_LEGACY_DESCRIPTOR_FIELDS)
    documents: list[Any] = []
    try:
        find_session_page = getattr(store, "find_session_page", None)
        iter_by_session = getattr(store, "iter_by_session", None)
        find_by_session = getattr(store, "find_by_session", None)
        if callable(find_session_page):
            # Paged reads carry no fence/cache traffic (no db-info GET).
            page_fields: Any = fields if _accepts_keyword(find_session_page, "fields") else None
            for doc_type in doc_types:
                bookmark = ""
                seen_bookmarks: set[str] = set()
                while True:
                    kwargs: dict[str, Any] = {}
                    if page_fields is not None:
                        kwargs["fields"] = page_fields
                    page_docs, next_bookmark = find_session_page(
                        session_id_hash=session_hash,
                        doc_type=doc_type,
                        bookmark=bookmark,
                        page_size=128,
                        **kwargs,
                    )
                    documents.extend(page_docs or ())
                    if not next_bookmark:
                        break
                    if next_bookmark == bookmark or next_bookmark in seen_bookmarks:
                        raise CouchFeedError(
                            EXCLUSION_SOURCE_UNRESOLVED, detail_kind="feed_store_error"
                        )
                    seen_bookmarks.add(bookmark)
                    bookmark = next_bookmark
        elif callable(iter_by_session):
            for doc_type in doc_types:
                documents.extend(
                    iter_by_session(
                        session_id_hash=session_hash, doc_type=doc_type, fields=fields
                    )
                )
        elif callable(find_by_session):
            documents = list(
                find_by_session(
                    session_id_hash=session_hash, doc_type="", fields=fields
                )
                or ()
            )
        else:
            raise CouchFeedError(
                EXCLUSION_SOURCE_UNRESOLVED,
                detail_kind="feed_store_error",
                expected_count=1,
                actual_count=0,
            )
    except CouchFeedError:
        raise
    except Exception as exc:
        if _is_response_too_large_error(exc):
            raise CouchFeedError(
                EXCLUSION_MEMBER_TOO_LARGE,
                detail_kind="feed_descriptor_too_large",
                expected_count=1,
                actual_count=0,
            ) from exc
        raise CouchFeedError(
            EXCLUSION_SOURCE_UNRESOLVED,
            detail_kind=_classify_store_exception(exc),
            expected_count=1,
            actual_count=0,
        ) from exc
    descriptor_keys = set(PI_LEGACY_DESCRIPTOR_FIELDS) | {"_rev"}
    for document in documents:
        if not isinstance(document, Mapping):
            continue
        if _is_immutable_source_copy(document):
            continue
        if str(document.get("session_id_hash") or "") != session_hash:
            raise CouchFeedError(
                EXCLUSION_SOURCE_UNRESOLVED,
                detail_kind="feed_store_error",
                expected_count=1,
                actual_count=0,
            )
        doc_type = str(document.get("doc_type") or "")
        doc_id = str(document.get("_id") or "")
        if doc_type not in buckets or not doc_id:
            continue
        buckets[doc_type].append(dict(document))
        if set(document.keys()) - descriptor_keys:
            prefetched[doc_id] = dict(document)
    for bucket in buckets.values():
        bucket.sort(key=lambda descriptor: str(descriptor.get("_id") or ""))
    return buckets, prefetched


def _resolve_legacy_unpinned_snapshot(
    store: Any,
    *,
    session_hash: str,
    scope_project: str,
    session_project: str,
    session_document: Mapping[str, Any] | None,
    use_alldocs: bool,
    alldocs_page_size: int,
    retries_used: int,
) -> tuple[Any, bool, tuple[ParsedTurn, ...], tuple[int, ...], tuple[ParsedWork, ...], bool, int] | None:
    """Resolve one unpinned session: descriptor enumeration + bulk fetch.

    Returns the ``_resolve_and_parse_session`` tuple, an out-of-scope
    sentinel tuple, or ``None`` when an active-revision pointer appeared
    during the read (the caller then resolves the pinned revision).
    """

    if use_alldocs:
        if isinstance(session_document, Mapping):
            session_docs = [dict(session_document)]
        else:
            fetched_session = _fetch_alldocs_session_document(
                store,
                _session_doc_id(session_hash),
                expected_session_hash=session_hash,
            )
            session_docs = [dict(fetched_session)] if fetched_session is not None else []
        active_meta = session_docs[0] if session_docs else {}
        active_project = str(active_meta.get("project") or "")
        if scope_project and (active_project or session_project) != scope_project:
            return None, False, (), (), (), False, retries_used

        def collect_alldocs(doc_type: str) -> list[dict[str, Any]]:
            startkey, endkey = _session_member_alldocs_range(doc_type, session_hash)
            member_ids = list(
                iter_alldocs_range_ids(
                    store,
                    doc_type=doc_type,
                    startkey=startkey,
                    endkey=endkey,
                    page_size=alldocs_page_size,
                )
            )
            return _fetch_legacy_member_documents(
                store,
                member_ids,
                expected_doc_type=doc_type,
                expected_session_hash=session_hash,
            )

        chunks = collect_alldocs(SourceDocType.CONVERSATION_CHUNK)
        bundles = collect_alldocs(SourceDocType.TOOL_EVIDENCE_BUNDLE)
        try:
            pointer_after = store.get(active_source_revision_pointer_doc_id(session_hash))
        except CouchFeedError:
            raise
        except Exception as exc:
            raise CouchFeedError(
                PI_ALLDOCS_UNAVAILABLE,
                detail_kind=_classify_store_exception(exc),
                expected_count=1,
                actual_count=0,
            ) from exc
        if pointer_after is not None:
            return None
        documents = sorted(
            [*session_docs, *chunks, *bundles],
            key=lambda document: str(document.get("_id") or ""),
        )
        resolved = resolve_active_source_revision_from_snapshot(
            session_id_hash=session_hash,
            documents=documents,
        )
        turns, incomplete_ordinals, source_work, has_parsed = _parse_session_chunks(
            getattr(resolved, "conversation_chunks", ()),
            check_duplicates=True,
        )
        return resolved, True, turns, incomplete_ordinals, source_work, has_parsed, retries_used

    descriptors, prefetched_descriptors = _scan_legacy_session_descriptors(
        store, session_hash
    )
    session_descriptors = descriptors[SourceDocType.TRANSCRIPT_SESSION]
    chunk_descriptors = descriptors[SourceDocType.CONVERSATION_CHUNK]
    bundle_descriptors = descriptors[SourceDocType.TOOL_EVIDENCE_BUNDLE]
    meta_project = ""
    if isinstance(session_document, Mapping):
        meta_project = str(session_document.get("project") or "")
    if not meta_project and session_descriptors:
        meta_project = str(session_descriptors[0].get("project") or "")
    if scope_project and (meta_project or session_project) != scope_project:
        return None, False, (), (), (), False, retries_used

    def descriptor_hashes(
        rows: list[dict[str, Any]],
    ) -> dict[str, str]:
        return {
            str(row.get("_id") or ""): str(row.get("content_hash") or "")
            for row in rows
        }

    session_ids = [str(row.get("_id") or "") for row in session_descriptors]
    prefetched: dict[str, Any] = {
        doc_id: prefetched_descriptors[doc_id]
        for doc_id in session_ids
        if doc_id in prefetched_descriptors
    }
    if not session_ids and isinstance(session_document, Mapping):
        session_doc_id = str(session_document.get("_id") or "")
        if session_doc_id:
            session_ids = [session_doc_id]
            prefetched[session_doc_id] = dict(session_document)
    session_docs = _fetch_legacy_member_documents(
        store,
        session_ids,
        expected_doc_type=SourceDocType.TRANSCRIPT_SESSION,
        expected_session_hash=session_hash,
        expected_hashes=descriptor_hashes(session_descriptors),
        prefetched=prefetched,
    )
    chunks = _fetch_legacy_member_documents(
        store,
        [str(row.get("_id") or "") for row in chunk_descriptors],
        expected_doc_type=SourceDocType.CONVERSATION_CHUNK,
        expected_session_hash=session_hash,
        expected_hashes=descriptor_hashes(chunk_descriptors),
        prefetched={
            str(row.get("_id") or ""): prefetched_descriptors[str(row.get("_id") or "")]
            for row in chunk_descriptors
            if str(row.get("_id") or "") in prefetched_descriptors
        },
        # Backfill (legacy descriptor) path only: a single chunk over the
        # buffered cap streams from its hash-verified spool instead of
        # materializing the body. Other paths keep the buffered fetch.
        stream_chunk_turns=True,
        chunk_metadata_by_id={
            str(row.get("_id") or ""): row for row in chunk_descriptors
        },
    )
    bundles = _fetch_legacy_member_documents(
        store,
        [str(row.get("_id") or "") for row in bundle_descriptors],
        expected_doc_type=SourceDocType.TOOL_EVIDENCE_BUNDLE,
        expected_session_hash=session_hash,
        expected_hashes=descriptor_hashes(bundle_descriptors),
        prefetched={
            str(row.get("_id") or ""): prefetched_descriptors[str(row.get("_id") or "")]
            for row in bundle_descriptors
            if str(row.get("_id") or "") in prefetched_descriptors
        },
    )
    try:
        pointer_after = store.get(active_source_revision_pointer_doc_id(session_hash))
    except CouchFeedError:
        raise
    except Exception as exc:
        raise CouchFeedError(
            EXCLUSION_SOURCE_UNRESOLVED,
            detail_kind=_classify_store_exception(exc),
            expected_count=1,
            actual_count=0,
        ) from exc
    if pointer_after is not None:
        return None
    documents = sorted(
        [*session_docs, *chunks, *bundles],
        key=lambda document: str(document.get("_id") or ""),
    )
    resolved = resolve_active_source_revision_from_snapshot(
        session_id_hash=session_hash,
        documents=documents,
    )
    turns, incomplete_ordinals, source_work, has_parsed = _parse_session_chunks(
        getattr(resolved, "conversation_chunks", ()),
        check_duplicates=True,
    )
    return resolved, True, turns, incomplete_ordinals, source_work, has_parsed, retries_used


def _fetch_alldocs_member_documents(
    store: Any,
    doc_ids: Sequence[str],
    *,
    expected_doc_type: str,
    expected_session_hash: str,
) -> list[dict[str, Any]]:
    """Fetch enumerated session member docs by exact ID without Mango ``_find``."""

    if not doc_ids:
        return []
    get_many = getattr(store, "get_many", None)
    fetched_by_id: dict[str, Any] = {}
    if callable(get_many):
        for start in range(0, len(doc_ids), PI_ALLDOCS_MEMBER_FETCH_BATCH_SIZE):
            batch = list(doc_ids[start : start + PI_ALLDOCS_MEMBER_FETCH_BATCH_SIZE])
            try:
                batch_result = get_many(batch)
            except CouchFeedError:
                raise
            except Exception as exc:
                raise CouchFeedError(
                    PI_ALLDOCS_UNAVAILABLE,
                    detail_kind=_classify_store_exception(exc),
                    expected_count=len(doc_ids),
                    actual_count=len(fetched_by_id),
                ) from exc
            if not isinstance(batch_result, Mapping):
                raise CouchFeedError(
                    PI_ALLDOCS_UNAVAILABLE,
                    detail_kind="feed_alldocs_doc_shape",
                    expected_count=len(batch),
                    actual_count=0,
                )
            for doc_id in batch:
                fetched_by_id[doc_id] = batch_result.get(doc_id)
    else:
        for doc_id in doc_ids:
            try:
                fetched_by_id[doc_id] = store.get(doc_id)
            except CouchFeedError:
                raise
            except Exception as exc:
                raise CouchFeedError(
                    PI_ALLDOCS_UNAVAILABLE,
                    detail_kind=_classify_store_exception(exc),
                    expected_count=len(doc_ids),
                    actual_count=len(fetched_by_id),
                ) from exc

    return _materialize_member_documents(
        fetched_by_id,
        doc_ids,
        expected_doc_type=expected_doc_type,
        expected_session_hash=expected_session_hash,
    )


def _collect_session_docs_alldocs(
    store: Any,
    *,
    session_id_hash: str,
    doc_type: str,
    page_size: int = PI_ALLDOCS_PAGE_SIZE,
) -> list[dict[str, Any]]:
    """Enumerate all non-copy session member docs via ``_all_docs`` ``_id``-range keyset.

    Unlike :func:`_resolve_session_chunks_paged`, this performs zero Mango
    ``_find`` queries, zero bookmark checks, zero per-page ordinal checks, and
    no silent fallback.
    """

    startkey, endkey = _session_member_alldocs_range(doc_type, session_id_hash)
    doc_ids = list(
        iter_alldocs_range_ids(
            store,
            doc_type=doc_type,
            startkey=startkey,
            endkey=endkey,
            page_size=page_size,
        )
    )
    return _fetch_alldocs_member_documents(
        store,
        doc_ids,
        expected_doc_type=doc_type,
        expected_session_hash=session_id_hash,
    )


def _resolve_and_parse_session(
    store: Any,
    *,
    session_hash: str,
    scope_project: str,
    session_project: str,
    max_ordinal_retries: int,
    use_alldocs: bool = False,
    alldocs_page_size: int = PI_ALLDOCS_PAGE_SIZE,
    session_document: Mapping[str, Any] | None = None,
) -> tuple[Any, bool, tuple[ParsedTurn, ...], tuple[int, ...], tuple[ParsedWork, ...], bool, int]:
    """Resolve one session and parse chunks.

    Unpinned (legacy) sessions resolve with the pinned structure in both
    modes: one projected descriptor enumeration (alldocs ``_id`` ranges in
    ``use_alldocs`` mode, a single ``fields``-projected session scan
    otherwise) followed by bulk exact-ID member fetch with a byte cap,
    batch splitting, and a spool fallback for single oversized members.
    Pinned sessions resolve exact manifest/member IDs once in both modes.
    Both modes keep bounded ordinal-anomaly retries (each retry re-reads
    fresh documents; in alldocs mode the keyset ``_id`` range is
    re-enumerated from its start), then fail closed for ``retry_later``
    quarantine upstream. Anomalous pages are never skipped.

    Returns ``(resolved, in_scope, turns, incomplete_ordinals, source_work, has_parsed, retries_used)``.
    """

    try:
        pointer = store.get(active_source_revision_pointer_doc_id(session_hash))
    except CouchFeedError:
        raise
    except Exception as exc:
        raise CouchFeedError(
            PI_ALLDOCS_UNAVAILABLE if use_alldocs else EXCLUSION_SOURCE_UNRESOLVED,
            detail_kind=_classify_store_exception(exc),
            expected_count=1,
            actual_count=0,
        ) from exc
    if pointer is None:
        legacy_attempts = max_ordinal_retries
        for attempt in range(legacy_attempts + 1):
            try:
                legacy = _resolve_legacy_unpinned_snapshot(
                    store,
                    session_hash=session_hash,
                    scope_project=scope_project,
                    session_project=session_project,
                    session_document=session_document,
                    use_alldocs=use_alldocs,
                    alldocs_page_size=alldocs_page_size,
                    retries_used=attempt,
                )
            except CouchFeedError as exc:
                if is_ordinal_anomaly_error(exc):
                    if attempt < legacy_attempts:
                        continue
                    raise CouchFeedError(
                        exc.reason_code,
                        detail_kind=exc.detail_kind,
                        expected_count=exc.expected_count,
                        actual_count=exc.actual_count,
                        retry_attempts=attempt,
                        last_confirmed_bookmark_present=False,
                    ) from exc
                raise
            if legacy is not None:
                return legacy
            break

    if use_alldocs:
        for attempt in range(max_ordinal_retries + 1):
            try:
                resolved = resolve_active_source_revision(
                    session_id_hash=session_hash,
                    store=store,
                )
            except (
                CouchFeedError,
                SourceRevisionResolutionError,
                ValueError,
                KeyError,
                TypeError,
            ):
                raise
            except Exception as exc:
                raise CouchFeedError(
                    PI_ALLDOCS_UNAVAILABLE,
                    detail_kind=_classify_store_exception(exc),
                    expected_count=1,
                    actual_count=0,
                ) from exc
            if getattr(resolved, "is_legacy_unpinned", False):
                raise CouchFeedError(
                    PI_ALLDOCS_UNAVAILABLE,
                    detail_kind="feed_alldocs_doc_shape",
                    expected_count=1,
                    actual_count=0,
                )
            active_session_meta = (
                resolved.sessions[0] if getattr(resolved, "sessions", ()) else {}
            )
            effective_project = _resolved_candidate_project(
                resolved, session_project=session_project
            )
            if scope_project and effective_project != scope_project:
                return resolved, False, (), (), (), False, attempt
            try:
                turns, incomplete_ordinals, source_work, has_parsed = _parse_session_chunks(
                    getattr(resolved, "conversation_chunks", ()),
                    check_duplicates=True,
                )
                return resolved, True, turns, incomplete_ordinals, source_work, has_parsed, attempt
            except CouchFeedError as exc:
                if is_ordinal_anomaly_error(exc):
                    if attempt < max_ordinal_retries:
                        continue
                    raise CouchFeedError(
                        exc.reason_code,
                        detail_kind=exc.detail_kind,
                        expected_count=exc.expected_count,
                        actual_count=exc.actual_count,
                        retry_attempts=attempt,
                        last_confirmed_bookmark_present=False,
                    ) from exc
                raise
        raise AssertionError("unreachable alldocs ordinal retry loop exit")

    for attempt in range(max_ordinal_retries + 1):
        resolved = resolve_active_source_revision(
            session_id_hash=session_hash, store=store
        )
        active_session_meta = (
            resolved.sessions[0] if getattr(resolved, "sessions", ()) else {}
        )
        effective_project = _resolved_candidate_project(
            resolved, session_project=session_project
        )
        if scope_project and effective_project != scope_project:
            return resolved, False, (), (), (), False, attempt
        try:
            turns, incomplete_ordinals, source_work, has_parsed = _parse_session_chunks(
                getattr(resolved, "conversation_chunks", ()),
                check_duplicates=True,
            )
            return resolved, True, turns, incomplete_ordinals, source_work, has_parsed, attempt
        except CouchFeedError as exc:
            if is_ordinal_anomaly_error(exc):
                if attempt < max_ordinal_retries:
                    continue
                raise CouchFeedError(
                    exc.reason_code,
                    detail_kind=exc.detail_kind,
                    expected_count=exc.expected_count,
                    actual_count=exc.actual_count,
                    retry_attempts=attempt,
                    last_confirmed_bookmark_present=False,
                ) from exc
            raise
    raise AssertionError("unreachable ordinal retry loop exit")



def iter_alldocs_range_ids(
    store: Any,
    *,
    doc_type: str = SourceDocType.TRANSCRIPT_SESSION,
    start_after_id: str = "",
    startkey: str | None = None,
    endkey: str | None = None,
    page_size: int = PI_ALLDOCS_PAGE_SIZE,
) -> Iterable[str]:
    if (
        isinstance(page_size, bool)
        or not isinstance(page_size, int)
        or page_size < 1
        or page_size > PI_ALLDOCS_MAX_PAGE_SIZE
    ):
        raise CouchFeedError(
            PI_ALLDOCS_UNAVAILABLE,
            detail_kind="feed_selector_invalid",
            expected_count=1,
            actual_count=0,
        )
    list_range = getattr(store, "list_all_docs_range", None)
    if not callable(list_range):
        raise CouchFeedError(
            PI_ALLDOCS_UNAVAILABLE,
            detail_kind="feed_alldocs_method_missing",
            expected_count=1,
            actual_count=0,
        )
    id_prefix = f"{doc_type}:" if doc_type else ""
    effective_start_base = id_prefix if startkey is None else str(startkey)
    effective_endkey = (
        (f"{id_prefix}\ufff0" if id_prefix else "") if endkey is None else str(endkey)
    )
    revision_copy_prefixes = (
        (f"{id_prefix}snapshot:", f"{id_prefix}current:", f"{id_prefix}revision:")
        if id_prefix
        else ()
    )
    page_after_id = str(start_after_id or "")
    last_yielded_id = page_after_id
    while True:
        request_startkey = page_after_id if page_after_id else effective_start_base
        request_limit = page_size + 1 if page_after_id else page_size
        if effective_endkey and request_startkey and request_startkey > effective_endkey:
            break
        try:
            raw_rows = list_range(
                startkey=request_startkey,
                endkey=effective_endkey,
                limit=request_limit,
                inclusive_end=True,
            )
        except CouchFeedError:
            raise
        except Exception as exc:
            raise CouchFeedError(
                PI_ALLDOCS_UNAVAILABLE,
                detail_kind=_classify_store_exception(exc),
                expected_count=1,
                actual_count=0,
            ) from exc
        if not isinstance(raw_rows, list):
            raise CouchFeedError(
                PI_ALLDOCS_UNAVAILABLE,
                detail_kind="feed_alldocs_doc_shape",
                expected_count=1,
                actual_count=0,
            )
        if len(raw_rows) > request_limit:
            raise CouchFeedError(
                PI_ALLDOCS_UNAVAILABLE,
                detail_kind="feed_alldocs_page_overflow",
                expected_count=request_limit,
                actual_count=len(raw_rows),
            )
        if not raw_rows:
            break
        prev_in_page_id = ""
        for row_index, row in enumerate(raw_rows):
            if not isinstance(row, Mapping):
                raise CouchFeedError(
                    PI_ALLDOCS_UNAVAILABLE,
                    detail_kind="feed_alldocs_row_invalid",
                    expected_count=row_index + 1,
                    actual_count=row_index,
                )
            row_id = row.get("id")
            row_key = row.get("key")
            if (
                not isinstance(row_id, str)
                or not row_id
                or not isinstance(row_key, str)
                or not row_key
                or row_id != row_key
            ):
                raise CouchFeedError(
                    PI_ALLDOCS_UNAVAILABLE,
                    detail_kind="feed_alldocs_row_invalid",
                    expected_count=row_index + 1,
                    actual_count=row_index,
                )
            deleted = row.get("deleted", False)
            if not isinstance(deleted, bool):
                raise CouchFeedError(
                    PI_ALLDOCS_UNAVAILABLE,
                    detail_kind="feed_alldocs_row_invalid",
                    expected_count=row_index + 1,
                    actual_count=row_index,
                )
            rev = row.get("rev", "")
            if rev is not None and not isinstance(rev, str):
                raise CouchFeedError(
                    PI_ALLDOCS_UNAVAILABLE,
                    detail_kind="feed_alldocs_row_invalid",
                    expected_count=row_index + 1,
                    actual_count=row_index,
                )
            if (request_startkey and row_id < request_startkey) or (
                effective_endkey and row_id > effective_endkey
            ):
                raise CouchFeedError(
                    PI_ALLDOCS_ORDER_VIOLATION,
                    detail_kind="feed_alldocs_range_violation",
                    expected_count=row_index + 1,
                    actual_count=row_index,
                )
            if row_index > 0 and row_id <= prev_in_page_id:
                raise CouchFeedError(
                    PI_ALLDOCS_ORDER_VIOLATION,
                    detail_kind="feed_alldocs_order_violation",
                    expected_count=row_index + 1,
                    actual_count=row_index,
                )
            if page_after_id and row_id < page_after_id:
                raise CouchFeedError(
                    PI_ALLDOCS_ORDER_VIOLATION,
                    detail_kind="feed_alldocs_order_violation",
                    expected_count=row_index + 1,
                    actual_count=row_index,
                )
            prev_in_page_id = row_id
            if page_after_id and row_id == page_after_id:
                continue
            if deleted:
                continue
            if row_id.startswith("_design/"):
                continue
            if id_prefix and not row_id.startswith(id_prefix):
                continue
            if revision_copy_prefixes and row_id.startswith(revision_copy_prefixes):
                continue
            if last_yielded_id and row_id <= last_yielded_id:
                raise CouchFeedError(
                    PI_ALLDOCS_ORDER_VIOLATION,
                    detail_kind="feed_alldocs_order_violation",
                    expected_count=row_index + 1,
                    actual_count=row_index,
                )
            last_yielded_id = row_id
            yield row_id
        last_raw_id = str(raw_rows[-1]["id"])
        if len(raw_rows) < request_limit:
            break
        if effective_endkey and last_raw_id >= effective_endkey:
            break
        if page_after_id and last_raw_id <= page_after_id:
            raise CouchFeedError(
                PI_ALLDOCS_ORDER_VIOLATION,
                detail_kind="feed_alldocs_order_violation",
                expected_count=len(raw_rows),
                actual_count=0,
            )
        page_after_id = last_raw_id


def _fetch_alldocs_session_document(
    store: Any,
    doc_id: str,
    *,
    expected_session_hash: str = "",
) -> Mapping[str, Any] | None:
    get_bounded = getattr(store, "get_bounded", None)
    try:
        if callable(get_bounded):
            document = get_bounded(
                doc_id,
                max_response_bytes=PI_ALLDOCS_SESSION_DOC_MAX_BYTES,
            )
        else:
            document = store.get(doc_id)
    except CouchFeedError:
        raise
    except Exception as exc:
        raise CouchFeedError(
            PI_ALLDOCS_UNAVAILABLE,
            detail_kind=_classify_store_exception(exc),
            expected_count=1,
            actual_count=0,
        ) from exc
    if document is None:
        return None
    if not isinstance(document, Mapping):
        raise CouchFeedError(
            PI_ALLDOCS_UNAVAILABLE,
            detail_kind="feed_alldocs_doc_shape",
            expected_count=1,
            actual_count=0,
        )
    if document.get("_deleted") is True:
        return None
    if str(document.get("_id") or "") != doc_id:
        raise CouchFeedError(
            PI_ALLDOCS_DOC_MISMATCH,
            detail_kind="feed_alldocs_doc_id_mismatch",
            expected_count=1,
            actual_count=0,
        )
    if str(document.get("doc_type") or "") != SourceDocType.TRANSCRIPT_SESSION:
        return None
    if _is_revision_copy(document) or document.get("current_source_scope"):
        return None
    if (
        expected_session_hash
        and str(document.get("session_id_hash") or "") != expected_session_hash
    ):
        raise CouchFeedError(
            PI_ALLDOCS_DOC_MISMATCH,
            detail_kind="feed_alldocs_doc_id_mismatch",
            expected_count=1,
            actual_count=0,
        )
    return document


def _parse_plan_target_hash(value: Any) -> tuple[str, str] | None:
    if not isinstance(value, str):
        return None
    text = value.strip()
    if _is_hash(text):
        return text, _session_doc_id(text)
    if text.startswith(PI_ALLDOCS_SESSION_ID_PREFIX):
        suffix = text[len(PI_ALLDOCS_SESSION_ID_PREFIX) :]
        if re.fullmatch(r"[0-9a-f]{64}", suffix) is not None:
            return f"sha256:{suffix}", text
    return None


def _fetch_exact_session_document(
    store: Any, doc_id: str
) -> tuple[Mapping[str, Any] | None, str]:
    get_bounded = getattr(store, "get_bounded", None)
    try:
        if callable(get_bounded):
            document = get_bounded(
                doc_id,
                max_response_bytes=PI_ALLDOCS_SESSION_DOC_MAX_BYTES,
            )
        else:
            document = store.get(doc_id)
    except CouchFeedError:
        raise
    except Exception as exc:
        raise CouchFeedError(
            PI_ALLDOCS_UNAVAILABLE,
            detail_kind=_classify_store_exception(exc),
            expected_count=1,
            actual_count=0,
        ) from exc
    if document is None:
        return None, PLAN_SKIP_SESSION_DOC_MISSING
    if not isinstance(document, Mapping):
        raise CouchFeedError(
            PI_ALLDOCS_UNAVAILABLE,
            detail_kind="feed_alldocs_doc_shape",
            expected_count=1,
            actual_count=0,
        )
    if document.get("_deleted") is True:
        return None, PLAN_SKIP_SESSION_DOC_MISSING
    if str(document.get("_id") or "") != doc_id:
        raise CouchFeedError(
            PI_ALLDOCS_DOC_MISMATCH,
            detail_kind="feed_alldocs_doc_id_mismatch",
            expected_count=1,
            actual_count=0,
        )
    if str(document.get("doc_type") or "") != SourceDocType.TRANSCRIPT_SESSION:
        return None, PLAN_SKIP_SESSION_DOC_INVALID
    if _is_revision_copy(document) or document.get("current_source_scope"):
        return None, PLAN_SKIP_SESSION_DOC_INVALID
    return document, ""


def _store_get_wrapped(store: Any, doc_id: str) -> Any:
    try:
        return store.get(doc_id)
    except CouchFeedError:
        raise
    except Exception as exc:
        raise CouchFeedError(
            PI_ALLDOCS_UNAVAILABLE,
            detail_kind=_classify_store_exception(exc),
            expected_count=1,
            actual_count=0,
        ) from exc


def _conversation_chunk_parseability(
    chunk_doc: Mapping[str, Any],
) -> tuple[bool, str, str] | None:
    """Return parseability for one chunk; ``None`` means valid zero-dialogue records."""

    try:
        parsed_turns = _parse_chunk(chunk_doc)
    except CouchFeedError as exc:
        reason = exc.reason_code or EXCLUSION_CHUNKS_UNPARSEABLE
        return False, reason, safe_exclusion_detail_kind(reason, exc.detail_kind)
    if parsed_turns:
        return True, "", ""
    return None


def _session_has_conversation_chunks(
    store: Any,
    *,
    session_id_hash: str,
    scope_project: str = "",
    doc_project: str = "",
    use_alldocs: bool | None = None,
    alldocs_page_size: int = PI_ALLDOCS_PAGE_SIZE,
) -> tuple[bool, str, str, str]:
    pointer = _store_get_wrapped(
        store, active_source_revision_pointer_doc_id(session_id_hash)
    )
    if pointer is not None:
        if (
            not isinstance(pointer, Mapping)
            or str(pointer.get("doc_type") or "") != SourceDocType.ACTIVE_SOURCE_REVISION
            or str(pointer.get("session_id_hash") or "") != session_id_hash
        ):
            return False, EXCLUSION_SOURCE_UNRESOLVED, doc_project, ""
        manifest_id = str(pointer.get("manifest_id") or "")
        if not manifest_id:
            return False, EXCLUSION_SOURCE_UNRESOLVED, doc_project, ""
        manifest = _store_get_wrapped(store, manifest_id)
        if (
            not isinstance(manifest, Mapping)
            or str(manifest.get("doc_type") or "") != SourceDocType.SOURCE_REVISION_MANIFEST
            or str(manifest.get("session_id_hash") or "") != session_id_hash
            or not isinstance(manifest.get("members"), list)
        ):
            return False, EXCLUSION_SOURCE_UNRESOLVED, doc_project, ""
        effective_project = doc_project
        members = manifest["members"]
        if scope_project:
            session_members = [
                member
                for member in members
                if isinstance(member, Mapping)
                and str(member.get("source_doc_type") or member.get("doc_type") or "")
                == SourceDocType.TRANSCRIPT_SESSION
            ]
            if session_members:
                active_session_doc_id = str(
                    session_members[0].get("source_document_id") or ""
                )
                if active_session_doc_id:
                    active_session_doc = _store_get_wrapped(store, active_session_doc_id)
                    if isinstance(active_session_doc, Mapping) and active_session_doc.get(
                        "project"
                    ):
                        effective_project = str(active_session_doc.get("project") or "")
        if scope_project and effective_project != scope_project:
            return False, PLAN_SKIP_SCOPE_MISMATCH, effective_project, ""
        chunk_members = [
            member
            for member in members
            if isinstance(member, Mapping)
            and str(member.get("source_doc_type") or member.get("doc_type") or "")
            == SourceDocType.CONVERSATION_CHUNK
        ]
        if not chunk_members:
            return False, EXCLUSION_NO_CHUNKS, effective_project, ""
        for member in chunk_members:
            chunk_doc_id = str(member.get("source_document_id") or "")
            if not chunk_doc_id:
                return False, EXCLUSION_SOURCE_UNRESOLVED, effective_project, ""
            chunk_doc = _store_get_wrapped(store, chunk_doc_id)
            if not isinstance(chunk_doc, Mapping) or chunk_doc.get("_deleted") is True:
                return False, EXCLUSION_SOURCE_UNRESOLVED, effective_project, ""
            parseability = _conversation_chunk_parseability(chunk_doc)
            if parseability is None:
                continue
            parseable, reason, detail = parseability
            return parseable, reason, effective_project, detail
        return (
            False,
            EXCLUSION_CHUNKS_UNPARSEABLE,
            effective_project,
            "feed_zero_dialogue_records",
        )

    if scope_project and doc_project != scope_project:
        return False, PLAN_SKIP_SCOPE_MISMATCH, doc_project, ""

    effective_alldocs = (
        callable(getattr(store, "list_all_docs_range", None))
        if use_alldocs is None
        else bool(use_alldocs)
    )
    if effective_alldocs:
        if not callable(getattr(store, "list_all_docs_range", None)):
            raise CouchFeedError(
                PI_ALLDOCS_UNAVAILABLE,
                detail_kind="feed_alldocs_method_missing",
                expected_count=1,
                actual_count=0,
            )
        startkey, endkey = _session_member_alldocs_range(
            SourceDocType.CONVERSATION_CHUNK, session_id_hash
        )
        found_any_chunk = False
        for doc_id in iter_alldocs_range_ids(
            store,
            doc_type=SourceDocType.CONVERSATION_CHUNK,
            startkey=startkey,
            endkey=endkey,
            page_size=min(16, alldocs_page_size),
        ):
            docs = _fetch_alldocs_member_documents(
                store,
                [doc_id],
                expected_doc_type=SourceDocType.CONVERSATION_CHUNK,
                expected_session_hash=session_id_hash,
            )
            for chunk_doc in docs:
                found_any_chunk = True
                parseability = _conversation_chunk_parseability(chunk_doc)
                if parseability is None:
                    continue
                parseable, reason, detail = parseability
                return parseable, reason, doc_project, detail
        return (
            False,
            EXCLUSION_CHUNKS_UNPARSEABLE if found_any_chunk else EXCLUSION_NO_CHUNKS,
            doc_project,
            "feed_zero_dialogue_records" if found_any_chunk else "",
        )

    find_page = getattr(store, "find_session_page", None)
    if callable(find_page):
        bookmark = ""
        seen_bookmarks: set[str] = set()
        found_any_chunk = False
        while True:
            try:
                page_docs, next_bookmark = find_page(
                    session_id_hash=session_id_hash,
                    doc_type=SourceDocType.CONVERSATION_CHUNK,
                    bookmark=bookmark,
                    page_size=16,
                )
            except CouchFeedError:
                raise
            except Exception as exc:
                raise CouchFeedError(
                    PI_ALLDOCS_UNAVAILABLE,
                    detail_kind=_classify_store_exception(exc),
                    expected_count=1,
                    actual_count=0,
                ) from exc
            for doc in page_docs or ():
                if (
                    isinstance(doc, Mapping)
                    and not doc.get("_deleted")
                    and not _is_revision_copy(doc)
                    and not _is_immutable_source_copy(doc)
                ):
                    found_any_chunk = True
                    parseability = _conversation_chunk_parseability(doc)
                    if parseability is None:
                        continue
                    parseable, reason, detail = parseability
                    return parseable, reason, doc_project, detail
            if not next_bookmark:
                break
            if next_bookmark == bookmark or next_bookmark in seen_bookmarks:
                raise CouchFeedError(
                    EXCLUSION_SOURCE_UNRESOLVED, detail_kind="feed_store_error"
                )
            seen_bookmarks.add(bookmark)
            bookmark = next_bookmark
        return (
            False,
            EXCLUSION_CHUNKS_UNPARSEABLE if found_any_chunk else EXCLUSION_NO_CHUNKS,
            doc_project,
            "feed_zero_dialogue_records" if found_any_chunk else "",
        )

    find_by_session = getattr(store, "find_by_session", None)
    if callable(find_by_session):
        try:
            found_docs = find_by_session(
                session_id_hash=session_id_hash,
                doc_type=SourceDocType.CONVERSATION_CHUNK,
            )
        except CouchFeedError:
            raise
        except Exception as exc:
            raise CouchFeedError(
                PI_ALLDOCS_UNAVAILABLE,
                detail_kind=_classify_store_exception(exc),
                expected_count=1,
                actual_count=0,
            ) from exc
        found_any_chunk = False
        for doc in found_docs or ():
            if (
                isinstance(doc, Mapping)
                and not doc.get("_deleted")
                and not _is_revision_copy(doc)
                and not _is_immutable_source_copy(doc)
            ):
                found_any_chunk = True
                parseability = _conversation_chunk_parseability(doc)
                if parseability is None:
                    continue
                parseable, reason, detail = parseability
                return parseable, reason, doc_project, detail
        return (
            False,
            EXCLUSION_CHUNKS_UNPARSEABLE if found_any_chunk else EXCLUSION_NO_CHUNKS,
            doc_project,
            "feed_zero_dialogue_records" if found_any_chunk else "",
        )

    raise CouchFeedError(
        PI_ALLDOCS_UNAVAILABLE,
        detail_kind="feed_alldocs_method_missing",
        expected_count=1,
        actual_count=0,
    )


def resolve_pi_plan_targets(
    store: Any,
    plan_hashes: Iterable[str],
    *,
    project: str = "",
    provider: str = "",
    excluded_session_hashes: Iterable[str] = (),
    check_chunks: bool = True,
    use_alldocs: bool | None = None,
    alldocs_page_size: int = PI_ALLDOCS_PAGE_SIZE,
) -> PlanTargetResolution:
    """Resolve plan hashes via exact ``_id`` lookup and pre-filter chunkless sessions."""

    effective_alldocs = (
        callable(getattr(store, "list_all_docs_range", None))
        if use_alldocs is None
        else bool(use_alldocs)
    )
    if effective_alldocs and (
        isinstance(alldocs_page_size, bool)
        or not isinstance(alldocs_page_size, int)
        or alldocs_page_size < 1
        or alldocs_page_size > PI_ALLDOCS_MAX_PAGE_SIZE
    ):
        raise CouchFeedError(
            PI_ALLDOCS_UNAVAILABLE,
            detail_kind="feed_selector_invalid",
            expected_count=1,
            actual_count=0,
        )
    scope_project = str(project or "")
    scope_provider = str(provider or "")
    excluded = frozenset(
        _normalized_session_key(str(value))
        for value in excluded_session_hashes
        if _is_hash(str(value))
    )
    targets: list[ResolvedPlanTarget] = []
    skips: list[PlanTargetSkip] = []
    skip_counts: dict[str, int] = {}
    seen_resolved_hashes: set[str] = set()
    input_count = 0
    remapped_count = 0
    deduped_count = 0
    missing_chunks_count = 0

    def record_skip(
        reason_code: str, *, remapped: bool = False, detail_kind: str = ""
    ) -> None:
        skips.append(
            PlanTargetSkip(
                reason_code=reason_code,
                identity_remapped=remapped,
                detail_kind=detail_kind,
            )
        )
        skip_counts[reason_code] = skip_counts.get(reason_code, 0) + 1

    for raw in plan_hashes:
        input_count += 1
        parsed = _parse_plan_target_hash(raw)
        if parsed is None:
            record_skip(PLAN_SKIP_HASH_INVALID)
            continue
        plan_hash, exact_doc_id = parsed
        document, fetch_skip = _fetch_exact_session_document(store, exact_doc_id)
        if fetch_skip or document is None:
            record_skip(fetch_skip or PLAN_SKIP_SESSION_DOC_MISSING)
            continue
        resolved_hash = str(document.get("session_id_hash") or "")
        if not _is_hash(resolved_hash):
            record_skip(EXCLUSION_HASH_INVALID)
            continue
        remapped = resolved_hash != plan_hash
        if resolved_hash in excluded or plan_hash in excluded:
            record_skip(EXCLUSION_EXPLICIT, remapped=remapped)
            continue
        if str(document.get("source_status") or "") in _EXCLUDED_SOURCE_STATUSES:
            record_skip(EXCLUSION_STATUS, remapped=remapped)
            continue
        doc_project = str(document.get("project") or "")
        doc_provider = str(document.get("provider") or "")
        if not doc_project:
            record_skip(EXCLUSION_PROJECT_MISSING, remapped=remapped)
            continue
        if not doc_provider:
            record_skip(EXCLUSION_PROVIDER_MISSING, remapped=remapped)
            continue
        if scope_provider and doc_provider != scope_provider:
            record_skip(PLAN_SKIP_SCOPE_MISMATCH, remapped=remapped)
            continue
        if resolved_hash in seen_resolved_hashes:
            deduped_count += 1
            record_skip(PLAN_SKIP_DUPLICATE_IDENTITY, remapped=remapped)
            continue
        seen_resolved_hashes.add(resolved_hash)
        if check_chunks:
            has_chunks, chunk_skip, effective_project, chunk_detail = _session_has_conversation_chunks(
                store,
                session_id_hash=resolved_hash,
                scope_project=scope_project,
                doc_project=doc_project,
                use_alldocs=use_alldocs,
                alldocs_page_size=alldocs_page_size,
            )
            if not has_chunks:
                if chunk_skip == EXCLUSION_NO_CHUNKS:
                    missing_chunks_count += 1
                record_skip(
                    chunk_skip or EXCLUSION_NO_CHUNKS,
                    remapped=remapped,
                    detail_kind=chunk_detail,
                )
                continue
        else:
            if scope_project and doc_project != scope_project:
                record_skip(PLAN_SKIP_SCOPE_MISMATCH, remapped=remapped)
                continue
            effective_project = doc_project
            has_chunks = False
        if remapped:
            remapped_count += 1
        targets.append(
            ResolvedPlanTarget(
                plan_hash=plan_hash,
                session_doc_id=exact_doc_id,
                session_id_hash=resolved_hash,
                project=effective_project,
                provider=doc_provider,
                identity_remapped=remapped,
                has_conversation_chunks=has_chunks,
            )
        )
    return PlanTargetResolution(
        targets=tuple(targets),
        skips=tuple(skips),
        skip_reason_counts=tuple(sorted(skip_counts.items())),
        input_count=input_count,
        remapped_count=remapped_count,
        deduped_count=deduped_count,
        missing_chunks_count=missing_chunks_count,
    )


def _normalize_session_doc_id_map(
    session_doc_id_by_hash: Mapping[str, str] | None,
) -> dict[str, str]:
    if session_doc_id_by_hash is None:
        return {}
    if not isinstance(session_doc_id_by_hash, Mapping):
        raise CouchFeedError(
            PI_ALLDOCS_UNAVAILABLE,
            detail_kind="feed_selector_invalid",
            expected_count=1,
            actual_count=0,
        )
    normalized: dict[str, str] = {}
    for session_hash, doc_id in session_doc_id_by_hash.items():
        if (
            not _is_hash(session_hash)
            or not isinstance(doc_id, str)
            or not _is_valid_alldocs_doc_id(doc_id)
            or not doc_id.startswith(PI_ALLDOCS_SESSION_ID_PREFIX)
            or doc_id.startswith(_ALLDOCS_REVISION_COPY_PREFIXES)
        ):
            raise CouchFeedError(
                PI_ALLDOCS_UNAVAILABLE,
                detail_kind="feed_selector_invalid",
                expected_count=1,
                actual_count=0,
            )
        normalized[session_hash] = doc_id
    return normalized


def iter_eligible_session_candidates(
    store: Any,
    *,
    project: str = "",
    provider: str = "",
    limit: int = 100,
    cursor: str | FeedCursor = "",
    excluded_session_hashes: Iterable[str] = (),
    allowlist_session_hashes: Iterable[str] = (),
    plan_session_hashes: Iterable[str] = (),
    session_doc_id_by_hash: Mapping[str, str] | None = None,
    require_tool_evidence: bool = False,
    scan_limit: int = 0,
    pi_scan_index: bool | None = None,
    pi_alldocs_enum: bool | None = None,
    alldocs_page_size: int = PI_ALLDOCS_PAGE_SIZE,
    ordinal_retry_limit: int = DEFAULT_ORDINAL_RETRY_LIMIT,
) -> FeedSelection:
    """Select CouchDB sessions in deterministic normalized-key order.

    ``scan_limit`` bounds how many potentially selectable in-scope post-cursor
    session documents may enter the selection window; ``0`` disables the bound.
    When more such documents exist the selection is marked ``scan_truncated``
    so callers can refuse to treat coverage as complete.  ``scanned_sessions``
    is the number admitted to that bounded window, not the number of store
    documents transported while establishing deterministic order.
    With ``pi_scan_index`` enabled (or ``PI_SCAN_INDEX_ENABLED`` set; the
    parameter wins) and no allowlist, selection instead streams documents in
    persisted ``pi_scan_*`` index order from the cursor range, stops pulling
    at the candidate limit, the scan cap, or the first barrier, and advances
    the cursor only over the consumed prefix.  A missing index or failed
    ``_explain`` preflight raises ``pi_scan_index_unavailable`` fail-closed;
    there is no silent fallback to the full scan.  ``scanned_sessions`` then
    counts budgeted documents actually consumed.
    With ``pi_alldocs_enum`` enabled (or ``PI_ALLDOCS_ENUM_ENABLED`` set), both
    full-scan and allowlist scopes enumerate session documents and per-session
    chunk/tool-evidence members via CouchDB ``_all_docs`` ``_id``-range keyset
    pagination without Mango ``_find`` bookmarks or ordinal-based pagination,
    persisting ``doc_id`` resume tokens and failing closed on enumeration errors.

    The resume cursor advances only through the examined prefix of candidates
    and terminal exclusions.  A transient or repairable exclusion is a
    fail-closed barrier: later documents in the window are not consumed behind
    its back.  When the bounded window is truncated, advancement is capped at
    the greatest normalized sort key admitted to that window; when the
    candidate limit stops processing early, the cursor remains at the last
    examined candidate.
    """

    scope_project = str(project or "")
    scope_provider = str(provider or "")
    remaining = max(0, int(limit))
    http_entry_snapshot = _http_stats_snapshot(store)
    http_enumeration_delta: Any = None
    http_unattributed_delta: Any = None
    retry_limit = normalize_ordinal_retry_limit(ordinal_retry_limit)
    if isinstance(cursor, FeedCursor):
        position = cursor
        cursor_migration_reason = (
            cursor.cursor_migration_reason
            if cursor.cursor_migration_reason == PI_CURSOR_LEGACY_SCAN_RESTART
            else ""
        )
    else:
        position, cursor_migration_reason = FeedCursor._parse_token(cursor)
    raw_allowlist = tuple(allowlist_session_hashes)
    raw_plan_hashes = tuple(plan_session_hashes)
    if raw_allowlist and raw_plan_hashes:
        raise CouchFeedError(
            PI_ALLDOCS_CONFIG_CONFLICT,
            detail_kind="feed_selector_invalid",
            expected_count=1,
            actual_count=2,
        )
    doc_id_overrides = _normalize_session_doc_id_map(session_doc_id_by_hash)
    if raw_plan_hashes and doc_id_overrides:
        raise CouchFeedError(
            PI_ALLDOCS_CONFIG_CONFLICT,
            detail_kind="feed_selector_invalid",
            expected_count=1,
            actual_count=2,
        )
    excluded = frozenset(
        _normalized_session_key(str(value))
        for value in excluded_session_hashes
        if _is_hash(str(value))
    )
    allowlist = frozenset(
        _normalized_session_key(str(value))
        for value in raw_allowlist
        if _is_hash(str(value))
    )
    candidates: list[CouchSessionCandidate] = []
    validation_exclusions: list[FeedExclusion] = []
    retry_later_items: list[FeedRetryLater] = []
    first_retry_later_key: tuple[str, str] | None = None
    first_retry_later_doc_id: str | None = None
    ordinal_retry_recoveries = 0
    scanned = 0
    truncated = False
    scan_truncated = False
    scan_cap = max(0, int(scan_limit or 0))
    position_key = (position.project, position.session_id_hash)
    index_enabled = (
        _pi_scan_index_enabled() if pi_scan_index is None else bool(pi_scan_index)
    )
    alldocs_enabled = (
        _pi_alldocs_enum_enabled() if pi_alldocs_enum is None else bool(pi_alldocs_enum)
    )
    if alldocs_enabled and index_enabled:
        raise CouchFeedError(
            PI_ALLDOCS_CONFIG_CONFLICT,
            detail_kind="feed_selector_invalid",
            expected_count=1,
            actual_count=2,
        )
    use_alldocs_path = alldocs_enabled
    if use_alldocs_path:
        if position.project or position.session_id_hash:
            raise CouchFeedError(
                "pi_cursor_invalid",
                detail_kind="feed_cursor_mode_mismatch",
                expected_count=1,
                actual_count=0,
            )
        if position.doc_id and not position.doc_id.startswith(PI_ALLDOCS_SESSION_ID_PREFIX):
            raise CouchFeedError(
                "pi_cursor_invalid",
                detail_kind="feed_cursor_key_invalid",
                expected_count=1,
                actual_count=0,
            )
        last = FeedCursor.from_doc_id(position.doc_id) if position.doc_id else FeedCursor()
    else:
        if position.doc_id:
            raise CouchFeedError(
                "pi_cursor_invalid",
                detail_kind="feed_cursor_mode_mismatch",
                expected_count=2,
                actual_count=1,
            )
        last = FeedCursor.from_wire_keys(position.project, position.session_id_hash)

    plan_resolution: PlanTargetResolution | None = None
    if raw_plan_hashes:
        plan_resolution = resolve_pi_plan_targets(
            store,
            raw_plan_hashes,
            project=scope_project,
            provider=scope_provider,
            excluded_session_hashes=excluded_session_hashes,
            check_chunks=True,
            use_alldocs=(
                True
                if alldocs_enabled
                else (False if pi_alldocs_enum is False else None)
            ),
            alldocs_page_size=alldocs_page_size,
        )
        if not plan_resolution.targets:
            return FeedSelection(
                candidates=(),
                exclusions=(),
                next_cursor=last,
                truncated=False,
                scanned_sessions=0,
                scan_truncated=False,
                excluded_sessions_total=0,
                exclusion_reason_counts=(),
                exclusion_detail_counts=(),
                cursor_advance_count=0,
                cursor_migration_reason=cursor_migration_reason,
                plan_resolution=plan_resolution,
            )
        allowlist = frozenset(plan_resolution.resolved_session_hashes)
        doc_id_overrides = dict(plan_resolution.session_doc_id_by_hash)

    # ``pi_scan_index`` keeps the allowlist exact lookup path, whereas
    # ``pi_alldocs_enum`` handles both full-scan and allowlist scopes through
    # narrowed ``_all_docs`` ``_id``-range keyset enumeration.
    use_index_path = index_enabled and not allowlist
    pi_scan_selectors = (
        _pi_scan_index_selectors(
            cursor_project=position.project,
            cursor_session=position.session_id_hash,
            scope_project=scope_project,
        )
        if use_index_path
        else []
    )

    def make_documents() -> Iterable[Mapping[str, Any]]:
        if allowlist:
            find_page = getattr(store, "find_session_page", None)

            def _documents():
                for wanted_hash in sorted(allowlist):
                    if wanted_hash in doc_id_overrides:
                        exact_doc = _fetch_alldocs_session_document(
                            store,
                            doc_id_overrides[wanted_hash],
                            expected_session_hash=wanted_hash,
                        )
                        if exact_doc is not None:
                            yield exact_doc
                        continue
                    try:
                        if callable(find_page):
                            found = _collect_session_docs_paged(
                                store,
                                session_id_hash=wanted_hash,
                                doc_type=SourceDocType.TRANSCRIPT_SESSION,
                                page_size=16,
                            )
                        else:
                            found = store.find_by_session(
                                session_id_hash=wanted_hash,
                                doc_type=SourceDocType.TRANSCRIPT_SESSION,
                            )
                    except (AttributeError, TypeError, ValueError):
                        found = ()
                    for document in found or ():
                        yield document
                        break

            return _documents()
        return store.iter_by_type(SourceDocType.TRANSCRIPT_SESSION)

    # Bounded scan phase: choose the first ``scan_cap`` potentially selectable
    # in-scope post-cursor documents in normalized key order, then process that
    # bounded window.  Store iteration order is a CouchDB implementation detail,
    # so scope and cursor filtering must happen before budget accounting.  The
    # same normalized key space is used for window selection, cursor filtering,
    # and cursor serialization; malformed raw values never enter any of them.
    def scan_sort_key(document: Mapping[str, Any]) -> tuple[str, str, str]:
        return (
            *_scan_position_key(document),
            str(document.get("_id") or ""),
        )

    terminal_scan_documents: list[dict[str, str]] = []
    terminal_scan_counts: dict[str, int] = {}
    validation_exclusion_counts: dict[str, int] = {}
    validation_detail_counts: dict[tuple[str, str], int] = {}
    terminal_scan_exclusions = 0
    validation_exclusions_total = 0
    cursor_positions_advanced = 0
    budgeted_scan_total = 0
    terminal_scan_max_key: tuple[str, str] | None = None

    def scan_budgeted_documents() -> Iterable[Mapping[str, Any]]:
        nonlocal budgeted_scan_total, terminal_scan_exclusions, terminal_scan_max_key
        for document in make_documents():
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
            key = _scan_position_values(session_project, session_hash)
            if (position.project or position.session_id_hash) and key <= position_key:
                continue
            metadata_reason = _metadata_exclusion_reason(
                document,
                excluded_session_keys=excluded,
                allowlist_session_keys=allowlist,
            )
            if metadata_reason and metadata_reason in _TERMINAL_EXCLUSION_REASONS:
                # Terminal metadata exclusions cannot become candidates, so they
                # do not consume the selection-window budget.  The unbounded
                # watermark is fixed-length and independent of the capped
                # diagnostic entries retained for reporting.
                terminal_scan_exclusions += 1
                terminal_scan_counts[metadata_reason] = (
                    terminal_scan_counts.get(metadata_reason, 0) + 1
                )
                if terminal_scan_max_key is None or key > terminal_scan_max_key:
                    terminal_scan_max_key = key
                if len(terminal_scan_documents) < _EXCLUSION_REPORT_LIMIT:
                    terminal_scan_documents.append(
                        {
                            "project": key[0],
                            "provider": session_provider,
                            "session_id_hash": key[1],
                            "source_status": str(document.get("source_status") or ""),
                            "reason_code": metadata_reason,
                        }
                    )
                continue
            budgeted_scan_total += 1
            yield document

    def indexed_classify(
        document: Mapping[str, Any],
    ) -> tuple[str, tuple[str, str], str, str]:
        """Classify one streamed document exactly like ``scan_budgeted_documents``."""

        if not isinstance(document, Mapping) or _is_revision_copy(document):
            return ("skip", ("", ""), "", "")
        session_hash = str(document.get("session_id_hash") or "")
        session_project = str(document.get("project") or "")
        session_provider = str(document.get("provider") or "")
        if scope_project and session_project != scope_project:
            return ("skip", ("", ""), session_provider, "")
        if scope_provider and session_provider != scope_provider:
            return ("skip", ("", ""), session_provider, "")
        key = _pi_scan_document_key(document)
        if (position.project or position.session_id_hash) and key <= position_key:
            return ("skip", key, session_provider, "")
        metadata_reason = _metadata_exclusion_reason(
            document,
            excluded_session_keys=excluded,
            allowlist_session_keys=allowlist,
        )
        if metadata_reason and metadata_reason in _TERMINAL_EXCLUSION_REASONS:
            return ("terminal", key, session_provider, metadata_reason)
        return ("budgeted", key, session_provider, metadata_reason)

    def indexed_stream_documents() -> Iterable[Mapping[str, Any]]:
        previous_key: tuple[str, str] | None = None
        yielded_count = 0
        for selector_index, selector in enumerate(pi_scan_selectors):
            try:
                iterator = store.iter_by_type(
                    SourceDocType.TRANSCRIPT_SESSION,
                    fields=list(PI_SCAN_INDEX_FIELDS),
                    selector=selector,
                    page_size=PI_SCAN_INDEX_PAGE_SIZE,
                    sort=[dict(item) for item in PI_SCAN_INDEX_SORT],
                    use_index=[PI_SCAN_INDEX_DESIGN_DOCUMENT, PI_SCAN_INDEX_NAME],
                    allow_fallback=False,
                )
            except CouchFeedError:
                raise
            except Exception as exc:
                raise CouchFeedError(
                    PI_SCAN_INDEX_UNAVAILABLE,
                    detail_kind=_classify_store_exception(exc),
                    expected_count=len(pi_scan_selectors),
                    actual_count=selector_index,
                ) from exc
            try:
                for document in iterator:
                    if isinstance(document, Mapping):
                        key = _pi_scan_document_key(document)
                        if previous_key is not None and key < previous_key:
                            raise CouchFeedError(
                                "pi_scan_index_order_violation",
                                detail_kind="feed_scan_order_violation",
                                expected_count=yielded_count + 1,
                                actual_count=yielded_count,
                            )
                        previous_key = key
                    yielded_count += 1
                    yield document
            except CouchFeedError:
                raise
            except Exception as exc:
                raise CouchFeedError(
                    PI_SCAN_INDEX_UNAVAILABLE,
                    detail_kind=_classify_store_exception(exc),
                    expected_count=yielded_count + 1,
                    actual_count=yielded_count,
                ) from exc

    def indexed_budgeted_documents() -> Iterable[Mapping[str, Any]]:
        nonlocal budgeted_scan_total, terminal_scan_exclusions, terminal_scan_max_key
        nonlocal truncated, scan_truncated, last, cursor_positions_advanced
        stream = iter(indexed_stream_documents())

        def peek_budgeted_exists() -> bool:
            # Bounded lookahead: inspect at most ``scan_cap + 1`` raw streamed
            # documents.  A budgeted document or end-of-stream inside the
            # bound is conclusive; exhausting the bound without either is
            # inconclusive and reported as truncated (the safe direction:
            # coverage is never claimed complete over an unexamined suffix).
            # Without this bound a long terminal/provider-mismatch suffix
            # would reintroduce O(store) transport per call.
            for _ in range(scan_cap + 1):
                try:
                    document = next(stream)
                except StopIteration:
                    return False
                kind, _key, _provider, _reason = indexed_classify(document)
                if kind == "budgeted":
                    return True
            return True

        for document in stream:
            kind, key, session_provider, metadata_reason = indexed_classify(document)
            if kind == "skip":
                continue
            if kind == "terminal":
                # Consumed terminal exclusions advance the cursor as the
                # stream passes them; nothing past the stop point is counted
                # or advanced over (no terminal watermark rescan).
                terminal_scan_exclusions += 1
                terminal_scan_counts[metadata_reason] = (
                    terminal_scan_counts.get(metadata_reason, 0) + 1
                )
                if terminal_scan_max_key is None or key > terminal_scan_max_key:
                    terminal_scan_max_key = key
                if len(terminal_scan_documents) < _EXCLUSION_REPORT_LIMIT:
                    terminal_scan_documents.append(
                        {
                            "project": key[0],
                            "provider": session_provider,
                            "session_id_hash": key[1],
                            "source_status": str(document.get("source_status") or ""),
                            "reason_code": metadata_reason,
                        }
                    )
                if (
                    (first_retry_later_key is None or key < first_retry_later_key)
                    and key > (last.project, last.session_id_hash)
                ):
                    cursor_positions_advanced += 1
                    last = FeedCursor.from_wire_keys(key[0], key[1])
                continue
            budgeted_scan_total += 1
            if scan_cap and budgeted_scan_total >= scan_cap:
                # Bounded limit+1 lookahead decides scan_truncated before
                # the capped document is yielded; peeked documents are
                # never consumed or counted.
                scan_truncated = peek_budgeted_exists()
                if scan_truncated:
                    truncated = True
                yield document
                return
            yield document

    def alldocs_classify(
        document: Mapping[str, Any],
    ) -> tuple[str, tuple[str, str], str, str, str]:
        if not isinstance(document, Mapping) or _is_revision_copy(document):
            return ("skip", ("", ""), "", "", "")
        session_hash = str(document.get("session_id_hash") or "")
        session_project = str(document.get("project") or "")
        session_provider = str(document.get("provider") or "")
        doc_id = str(document.get("_id") or "")
        if scope_project and session_project != scope_project:
            return ("skip", ("", ""), session_provider, doc_id, "")
        if scope_provider and session_provider != scope_provider:
            return ("skip", ("", ""), session_provider, doc_id, "")
        if position.doc_id and doc_id <= position.doc_id:
            return ("skip", ("", ""), session_provider, doc_id, "")
        key = _scan_position_values(session_project, session_hash)
        metadata_reason = _metadata_exclusion_reason(
            document,
            excluded_session_keys=excluded,
            allowlist_session_keys=allowlist,
        )
        if metadata_reason and metadata_reason in _TERMINAL_EXCLUSION_REASONS:
            return ("terminal", key, session_provider, doc_id, metadata_reason)
        return ("budgeted", key, session_provider, doc_id, metadata_reason)

    def alldocs_fetched_documents() -> Iterable[Mapping[str, Any]]:
        if allowlist:
            for wanted_doc_id, wanted_hash in sorted(
                (
                    doc_id_overrides.get(session_hash, _session_doc_id(session_hash)),
                    session_hash,
                )
                for session_hash in allowlist
            ):
                if position.doc_id and wanted_doc_id <= position.doc_id:
                    continue
                for doc_id in iter_alldocs_range_ids(
                    store,
                    doc_type=SourceDocType.TRANSCRIPT_SESSION,
                    startkey=wanted_doc_id,
                    endkey=wanted_doc_id,
                    page_size=alldocs_page_size,
                ):
                    document = _fetch_alldocs_session_document(
                        store,
                        doc_id,
                        expected_session_hash=wanted_hash,
                    )
                    if document is not None:
                        yield document
            return
        for doc_id in iter_alldocs_range_ids(
            store,
            doc_type=SourceDocType.TRANSCRIPT_SESSION,
            start_after_id=position.doc_id,
            page_size=alldocs_page_size,
        ):
            document = _fetch_alldocs_session_document(store, doc_id)
            if document is not None:
                yield document

    def alldocs_budgeted_documents() -> Iterable[Mapping[str, Any]]:
        nonlocal budgeted_scan_total, terminal_scan_exclusions, terminal_scan_max_key
        nonlocal truncated, scan_truncated, last, cursor_positions_advanced
        stream = iter(alldocs_fetched_documents())

        def peek_budgeted_exists() -> bool:
            for _ in range(scan_cap + 1):
                try:
                    document = next(stream)
                except StopIteration:
                    return False
                kind, _key, _provider, _doc_id, _reason = alldocs_classify(document)
                if kind == "budgeted":
                    return True
            return True

        for document in stream:
            kind, key, session_provider, doc_id, metadata_reason = alldocs_classify(document)
            if kind == "skip":
                continue
            if kind == "terminal":
                terminal_scan_exclusions += 1
                terminal_scan_counts[metadata_reason] = (
                    terminal_scan_counts.get(metadata_reason, 0) + 1
                )
                if terminal_scan_max_key is None or key > terminal_scan_max_key:
                    terminal_scan_max_key = key
                if len(terminal_scan_documents) < _EXCLUSION_REPORT_LIMIT:
                    terminal_scan_documents.append(
                        {
                            "project": key[0],
                            "provider": session_provider,
                            "session_id_hash": key[1],
                            "source_status": str(document.get("source_status") or ""),
                            "reason_code": metadata_reason,
                        }
                    )
                if (
                    (first_retry_later_doc_id is None or doc_id < first_retry_later_doc_id)
                    and (not last.doc_id or doc_id > last.doc_id)
                ):
                    cursor_positions_advanced += 1
                    last = FeedCursor.from_doc_id(doc_id)
                continue
            budgeted_scan_total += 1
            if scan_cap and budgeted_scan_total >= scan_cap:
                scan_truncated = peek_budgeted_exists()
                if scan_truncated:
                    truncated = True
                yield document
                return
            yield document

    if use_alldocs_path:
        if (
            isinstance(alldocs_page_size, bool)
            or not isinstance(alldocs_page_size, int)
            or alldocs_page_size < 1
            or alldocs_page_size > PI_ALLDOCS_MAX_PAGE_SIZE
        ):
            raise CouchFeedError(
                PI_ALLDOCS_UNAVAILABLE,
                detail_kind="feed_selector_invalid",
                expected_count=1,
                actual_count=0,
            )
        if not callable(getattr(store, "list_all_docs_range", None)):
            raise CouchFeedError(
                PI_ALLDOCS_UNAVAILABLE,
                detail_kind="feed_alldocs_method_missing",
                expected_count=1,
                actual_count=0,
            )
        collected = alldocs_budgeted_documents()
        scan_window_end = ("", "")
    elif use_index_path:
        # Fail-closed preflight before any query: a missing index raises here
        # instead of degrading into the unbounded legacy full scan.
        _require_pi_scan_index(store, pi_scan_selectors)
        collected = indexed_budgeted_documents()
        scan_window_end = ("", "")
    else:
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
            (_scan_position_key(document) for document in selected_scan_documents),
            default=("", ""),
        )
        collected = list(selected_scan_documents)
        collected.sort(key=scan_sort_key)
        http_enumeration_delta = _http_stats_delta(store, http_entry_snapshot)
    scan_barrier_key: tuple[str, str] | None = None
    scan_barrier_reason_code = ""
    candidate_limit_key: tuple[str, str] | None = None
    if http_enumeration_delta is None:
        # Streamed enumeration interleaves with resolution; the enumeration
        # key then carries the pre-loop segment (plan/preflight reads).
        http_enumeration_delta = _http_stats_delta(store, http_entry_snapshot)
    try:
        for document in collected:
            session_hash = str(document.get("session_id_hash") or "")
            session_project = str(document.get("project") or "")
            session_provider = str(document.get("provider") or "")
            if scope_provider and session_provider != scope_provider:
                continue
            current_key = _scan_position_values(session_project, session_hash)
            current_doc_id = str(document.get("_id") or "")
            if use_alldocs_path:
                if last.doc_id and current_doc_id <= last.doc_id:
                    continue
            else:
                last_key = (last.project, last.session_id_hash)
                if (last.project or last.session_id_hash) and current_key <= last_key:
                    continue

            pending_http_delta: Any = None

            def can_advance_to_current() -> bool:
                return not (
                    scan_truncated
                    and scan_window_end != ("", "")
                    and current_key > scan_window_end
                )

            def exclude(reason: str, detail_kind: str = "") -> None:
                nonlocal last, validation_exclusions_total, cursor_positions_advanced, scan_barrier_key, scan_barrier_reason_code
                nonlocal http_unattributed_delta, pending_http_delta
                if pending_http_delta is not None:
                    http_unattributed_delta = _http_stats_add(
                        http_unattributed_delta, pending_http_delta
                    )
                    pending_http_delta = None
                validation_exclusions_total += 1
                validation_exclusion_counts[reason] = (
                    validation_exclusion_counts.get(reason, 0) + 1
                )
                effective_detail = safe_exclusion_detail_kind(reason, detail_kind)
                if effective_detail:
                    # Counted before/among the capped display list so the
                    # detail totals always cover every processed session.
                    detail_key = (reason, effective_detail)
                    validation_detail_counts[detail_key] = (
                        validation_detail_counts.get(detail_key, 0) + 1
                    )
                if len(validation_exclusions) < _EXCLUSION_REPORT_LIMIT:
                    validation_exclusions.append(
                        FeedExclusion(
                            session_id_hash=current_key[1],
                            project=current_key[0],
                            reason_code=reason,
                            detail_kind=effective_detail,
                        )
                    )
                if reason in _TERMINAL_EXCLUSION_REASONS and can_advance_to_current():
                    if use_alldocs_path:
                        if first_retry_later_doc_id is None or current_doc_id < first_retry_later_doc_id:
                            if not last.doc_id or current_doc_id > last.doc_id:
                                cursor_positions_advanced += 1
                                last = FeedCursor.from_doc_id(current_doc_id)
                            return
                    elif first_retry_later_key is None or current_key < first_retry_later_key:
                        next_position = FeedCursor.from_wire_keys(
                            current_key[0],
                            current_key[1],
                        )
                        if (next_position.project, next_position.session_id_hash) != (
                            last.project,
                            last.session_id_hash,
                        ):
                            cursor_positions_advanced += 1
                            last = next_position
                        return
                scan_barrier_key = current_key
                scan_barrier_reason_code = reason
                raise _ScanBarrier()

            metadata_reason = _metadata_exclusion_reason(
                document,
                excluded_session_keys=excluded,
                allowlist_session_keys=allowlist,
            )
            if metadata_reason:
                exclude(metadata_reason)
                continue

            pending_http_delta = None
            http_before = _http_stats_snapshot(store)
            try:
                (
                    resolved,
                    in_scope,
                    turns,
                    incomplete_ordinals,
                    source_work,
                    has_parsed,
                    retries_used,
                ) = _resolve_and_parse_session(
                    store,
                    session_hash=session_hash,
                    scope_project=scope_project,
                    session_project=session_project,
                    max_ordinal_retries=retry_limit,
                    use_alldocs=use_alldocs_path,
                    alldocs_page_size=alldocs_page_size,
                    session_document=document,
                )
            except CouchFeedError as exc:
                if exc.reason_code in _PI_ALLDOCS_FATAL_REASONS:
                    raise
                pending_http_delta = _http_stats_delta(store, http_before)
                if is_ordinal_anomaly_error(exc):
                    retry_later_items.append(
                        FeedRetryLater(
                            session_id_hash=session_hash,
                            project=session_project,
                            provider=session_provider,
                            reason_code=exc.reason_code,
                            detail_kind=exc.detail_kind,
                            expected_count=exc.expected_count,
                            actual_count=exc.actual_count,
                            retry_attempts=exc.retry_attempts,
                            last_confirmed_bookmark_present=exc.last_confirmed_bookmark_present,
                            top_frame=extract_safe_top_frame(exc),
                            couchdb_http=pending_http_delta,
                        )
                    )
                    pending_http_delta = None
                    truncated = True
                    if use_alldocs_path:
                        if (
                            first_retry_later_doc_id is None
                            or current_doc_id < first_retry_later_doc_id
                        ):
                            first_retry_later_doc_id = current_doc_id
                    elif first_retry_later_key is None or current_key < first_retry_later_key:
                        first_retry_later_key = current_key
                    continue
                if exc.reason_code == EXCLUSION_MEMBER_TOO_LARGE:
                    retry_later_items.append(
                        FeedRetryLater(
                            session_id_hash=session_hash,
                            project=session_project,
                            provider=session_provider,
                            reason_code=exc.reason_code,
                            detail_kind=exc.detail_kind or "feed_member_too_large",
                            expected_count=exc.expected_count,
                            actual_count=exc.actual_count,
                            retry_attempts=exc.retry_attempts,
                            top_frame=extract_safe_top_frame(exc),
                            couchdb_http=pending_http_delta,
                        )
                    )
                    pending_http_delta = None
                    truncated = True
                    if use_alldocs_path:
                        if (
                            first_retry_later_doc_id is None
                            or current_doc_id < first_retry_later_doc_id
                        ):
                            first_retry_later_doc_id = current_doc_id
                    elif first_retry_later_key is None or current_key < first_retry_later_key:
                        first_retry_later_key = current_key
                    continue
                exclude(exc.reason_code, exc.detail_kind)
                continue
            except (SourceRevisionResolutionError, ValueError, KeyError, TypeError):
                pending_http_delta = _http_stats_delta(store, http_before)
                exclude(EXCLUSION_SOURCE_UNRESOLVED)
                continue

            pending_http_delta = _http_stats_delta(store, http_before)
            if not in_scope:
                http_unattributed_delta = _http_stats_add(
                    http_unattributed_delta, pending_http_delta
                )
                pending_http_delta = None
                continue

            # The active revision's session metadata is authoritative for
            # project scope: the canonical session document can still carry
            # the pre-correction project after a corrective revision moved
            # the session.  Resolve first, then filter and build the
            # candidate from the active project.
            active_session_meta = (
                resolved.sessions[0] if getattr(resolved, "sessions", ()) else {}
            )
            effective_project = _resolved_candidate_project(
                resolved, session_project=session_project
            )
            if not effective_project:
                exclude(EXCLUSION_EMPTY_PROJECT)
                continue

            source_hash = str(getattr(resolved, "source_hash", "") or "")
            source_locator_hash = str(document.get("source_locator_hash") or "")
            if not source_hash:
                source_hash = str(document.get("content_hash") or "")
            if not source_hash:
                exclude(EXCLUSION_SOURCE_REVISION_MISSING)
                continue
            if not _is_hash(source_locator_hash):
                source_locator_hash = sha256_hash(f"couchdb-session:{session_hash}")

            if not has_parsed:
                exclude(EXCLUSION_NO_CHUNKS)
                continue
            if not turns:
                exclude(
                    EXCLUSION_ROLE_STRUCTURE_MISSING,
                    "feed_snapshot_turns_empty",
                )
                continue
            if not any(turn.role == "user" for turn in turns):
                exclude(EXCLUSION_NO_USER_TURN)
                continue
            if retries_used > 0:
                ordinal_retry_recoveries += 1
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
            session_meta = active_session_meta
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
                project=effective_project,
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
                couchdb_http=pending_http_delta,
            )
            pending_http_delta = None
            candidates.append(candidate)
            if use_alldocs_path:
                if (
                    (first_retry_later_doc_id is None or current_doc_id < first_retry_later_doc_id)
                    and (not last.doc_id or current_doc_id > last.doc_id)
                ):
                    cursor_positions_advanced += 1
                    last = FeedCursor.from_doc_id(current_doc_id)
            elif first_retry_later_key is None or current_key < first_retry_later_key:
                if current_key != (last.project, last.session_id_hash):
                    cursor_positions_advanced += 1
                last = FeedCursor.from_wire_keys(current_key[0], current_key[1])
            if remaining and len(candidates) >= remaining:
                candidate_limit_key = current_key
                truncated = True
                break
    except _ScanBarrier:
        truncated = True

    def terminal_watermark_before(
        bound_key: tuple[str, str], *, strict: bool
    ) -> tuple[tuple[str, str] | None, int, dict[str, int]]:
        greatest: tuple[str, str] | None = None
        count = 0
        reason_counts: dict[str, int] = {}
        if terminal_scan_exclusions <= _EXCLUSION_REPORT_LIMIT:
            for item in terminal_scan_documents:
                key = (str(item["project"]), str(item["session_id_hash"]))
                if key < bound_key or (not strict and key <= bound_key):
                    count += 1
                    reason = str(item["reason_code"])
                    reason_counts[reason] = reason_counts.get(reason, 0) + 1
                    if greatest is None or key > greatest:
                        greatest = key
            return greatest, count, reason_counts
        for document in make_documents():
            if not isinstance(document, Mapping) or _is_revision_copy(document):
                continue
            session_hash = str(document.get("session_id_hash") or "")
            session_project = str(document.get("project") or "")
            session_provider = str(document.get("provider") or "")
            if scope_project and session_project != scope_project:
                continue
            if scope_provider and session_provider != scope_provider:
                continue
            key = _scan_position_values(session_project, session_hash)
            if (position.project or position.session_id_hash) and key <= position_key:
                continue
            metadata_reason = _metadata_exclusion_reason(
                document,
                excluded_session_keys=excluded,
                allowlist_session_keys=allowlist,
            )
            if not metadata_reason or metadata_reason not in _TERMINAL_EXCLUSION_REASONS:
                continue
            if key < bound_key or (not strict and key <= bound_key):
                count += 1
                reason_counts[metadata_reason] = reason_counts.get(metadata_reason, 0) + 1
                if greatest is None or key > greatest:
                    greatest = key
        return greatest, count, reason_counts

    if use_index_path or use_alldocs_path:
        # Streamed enumeration already advanced ``last`` over exactly the
        # consumed terminal prefix; there is no watermark rescan to bound.
        indexed_exclusion_counts = dict(terminal_scan_counts)
        for reason, count in validation_exclusion_counts.items():
            indexed_exclusion_counts[reason] = (
                indexed_exclusion_counts.get(reason, 0) + count
            )
        indexed_exclusions = sorted(
            [
                FeedExclusion(
                    session_id_hash=str(item["session_id_hash"]),
                    project=str(item["project"]),
                    reason_code=str(item["reason_code"]),
                )
                for item in terminal_scan_documents
            ]
            + validation_exclusions,
            key=lambda item: (item.project, item.session_id_hash, item.reason_code),
        )[:_EXCLUSION_REPORT_LIMIT]
        return FeedSelection(
            candidates=tuple(candidates),
            exclusions=tuple(indexed_exclusions),
            next_cursor=last,
            truncated=truncated or scan_truncated,
            scanned_sessions=budgeted_scan_total,
            scan_truncated=scan_truncated,
            excluded_sessions_total=terminal_scan_exclusions
            + validation_exclusions_total,
            exclusion_reason_counts=tuple(sorted(indexed_exclusion_counts.items())),
            exclusion_detail_counts=tuple(
                sorted(
                    (reason, detail, count)
                    for (reason, detail), count in validation_detail_counts.items()
                )
            ),
            cursor_advance_count=cursor_positions_advanced,
            cursor_migration_reason=cursor_migration_reason,
            scan_barrier=scan_barrier_key is not None,
            scan_barrier_reason_code=scan_barrier_reason_code,
            retry_later=tuple(retry_later_items),
            ordinal_retry_recoveries=ordinal_retry_recoveries,
            plan_resolution=plan_resolution,
            couchdb_http_enumeration=_http_stats_add(
                http_enumeration_delta, http_unattributed_delta
            ),
        )

    terminal_watermark_key = terminal_scan_max_key
    terminal_watermark_count = terminal_scan_exclusions
    processed_terminal_counts = dict(terminal_scan_counts)
    bound_key: tuple[str, str] | None = None
    bound_strict = False
    if scan_truncated and scan_window_end != ("", ""):
        bound_key = scan_window_end
    if candidate_limit_key is not None and (
        bound_key is None or candidate_limit_key < bound_key
    ):
        bound_key = candidate_limit_key
        bound_strict = False
    if scan_barrier_key is not None and (
        bound_key is None or scan_barrier_key <= bound_key
    ):
        bound_key = scan_barrier_key
        bound_strict = True
    if first_retry_later_key is not None and (
        bound_key is None or first_retry_later_key <= bound_key
    ):
        bound_key = first_retry_later_key
        bound_strict = True
    if bound_key is not None:
        (
            terminal_watermark_key,
            terminal_watermark_count,
            processed_terminal_counts,
        ) = terminal_watermark_before(
            bound_key,
            strict=bound_strict,
        )
    if terminal_watermark_key is not None:
        last_key = (last.project, last.session_id_hash)
        if (
            not (last.project or last.session_id_hash)
            or terminal_watermark_key > last_key
        ):
            cursor_positions_advanced += terminal_watermark_count
            last = FeedCursor.from_wire_keys(
                terminal_watermark_key[0],
                terminal_watermark_key[1],
            )

    def terminal_entry_within_bound(item: Mapping[str, str]) -> bool:
        if bound_key is None:
            return True
        key = (str(item["project"]), str(item["session_id_hash"]))
        return key < bound_key or (not bound_strict and key <= bound_key)

    terminal_report_exclusions = [
        FeedExclusion(
            session_id_hash=str(item["session_id_hash"]),
            project=str(item["project"]),
            reason_code=str(item["reason_code"]),
        )
        for item in terminal_scan_documents
        if terminal_entry_within_bound(item)
    ]
    reported_exclusions = sorted(
        [*terminal_report_exclusions, *validation_exclusions],
        key=lambda item: (item.project, item.session_id_hash, item.reason_code),
    )[:_EXCLUSION_REPORT_LIMIT]
    exclusion_counts = dict(processed_terminal_counts)
    for reason, count in validation_exclusion_counts.items():
        exclusion_counts[reason] = exclusion_counts.get(reason, 0) + count
    return FeedSelection(
        candidates=tuple(candidates),
        exclusions=tuple(reported_exclusions),
        next_cursor=last,
        truncated=truncated,
        scanned_sessions=scanned,
        scan_truncated=scan_truncated,
        excluded_sessions_total=terminal_watermark_count + validation_exclusions_total,
        exclusion_reason_counts=tuple(sorted(exclusion_counts.items())),
        exclusion_detail_counts=tuple(
            sorted(
                (reason, detail, count)
                for (reason, detail), count in validation_detail_counts.items()
            )
        ),
        cursor_advance_count=cursor_positions_advanced,
        cursor_migration_reason=cursor_migration_reason,
        scan_barrier=scan_barrier_key is not None,
        scan_barrier_reason_code=scan_barrier_reason_code,
        retry_later=tuple(retry_later_items),
        ordinal_retry_recoveries=ordinal_retry_recoveries,
        plan_resolution=plan_resolution,
        couchdb_http_enumeration=_http_stats_add(
            http_enumeration_delta, http_unattributed_delta
        ),
    )

def build_source_snapshot(candidate: CouchSessionCandidate) -> Mapping[str, Any]:
    """Render the canonical Pi snapshot mapping for one candidate."""

    if not candidate.turns:
        raise CouchFeedError(
            EXCLUSION_NO_CHUNKS,
            detail_kind="feed_snapshot_turns_empty",
            expected_count=1,
            actual_count=0,
        )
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
            detail_kind = (
                "feed_snapshot_ordinal_duplicate"
                if turn.ordinal == candidate.turns[index - 1].ordinal
                else "feed_snapshot_ordinal_regressed"
            )
            raise CouchFeedError(
                EXCLUSION_ROLE_STRUCTURE_MISSING,
                detail_kind=detail_kind,
                expected_count=len(candidate.turns),
                actual_count=index,
            )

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
    "DEFAULT_ORDINAL_RETRY_LIMIT",
    "MAX_ORDINAL_RETRY_LIMIT",
    "ORDINAL_ANOMALY_DETAIL_KINDS",
    "PI_ALLDOCS_ENUM_ENABLED_ENV",
    "PI_ALLDOCS_PAGE_SIZE",
    "PI_ALLDOCS_MAX_PAGE_SIZE",
    "PI_ALLDOCS_SESSION_DOC_MAX_BYTES",
    "PI_ALLDOCS_SESSION_ID_PREFIX",
    "PI_ALLDOCS_SESSION_ID_ENDKEY",
    "PI_ALLDOCS_UNAVAILABLE",
    "PI_ALLDOCS_ORDER_VIOLATION",
    "PI_ALLDOCS_DOC_MISMATCH",
    "PI_ALLDOCS_CONFIG_CONFLICT",
    "PI_SCAN_INDEX_DESIGN_DOCUMENT",
    "PI_SCAN_INDEX_ENABLED_ENV",
    "PI_SCAN_INDEX_NAME",
    "PI_CURSOR_LEGACY_SCAN_RESTART",
    "PI_CURSOR_LEGACY_SCAN_RESTART_MESSAGE",
    "PI_PLAN_RESOLVED_TARGETS_SCHEMA_VERSION",
    "PLAN_SKIP_DUPLICATE_IDENTITY",
    "PLAN_SKIP_HASH_INVALID",
    "PLAN_SKIP_SCOPE_MISMATCH",
    "PLAN_SKIP_SESSION_DOC_INVALID",
    "PLAN_SKIP_SESSION_DOC_MISSING",
    "REASON_ORDINAL_RETRY_LATER",
    "CouchFeedError",
    "EXCLUSION_CHUNKS_UNPARSEABLE",
    "EXCLUSION_CLASSIFICATIONS",
    "EXCLUSION_EMPTY_PROJECT",
    "FEED_EXCLUSION_UNCLASSIFIED",
    "FEED_EXCLUSION_DETAIL_KINDS",
    "FEED_EXCLUSION_DETAIL_KINDS_BY_REASON",
    "safe_exclusion_detail_kind",
    "CouchSessionCandidate",
    "FeedCursor",
    "FeedExclusion",
    "FeedRetryLater",
    "FeedSelection",
    "ParsedTurn",
    "PlanTargetResolution",
    "PlanTargetSkip",
    "ResolvedPlanTarget",
    "build_source_snapshot",
    "is_ordinal_anomaly_error",
    "iter_alldocs_range_ids",
    "iter_eligible_session_candidates",
    "load_candidate_snapshot",
    "normalize_ordinal_retry_limit",
    "resolve_pi_plan_targets",
    "validate_turn_ordinals",
]
