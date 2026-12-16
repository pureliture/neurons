"""Pi session-fact graph store: STAGED -> PG commit -> PROMOTED.

Safety invariants implemented here:

* A model output is gated with ``ensure_public_safe`` before a driver session is
  opened. A rejected output produces zero Neo4j writes.
* Only derived, public-safe properties reach Neo4j. Verbatim evidence
  (``exact_quote``), redacted source records and compaction context are never
  stored in a node property or an error message.
* STAGED facts are invisible to ``query_fact_candidates``. Promotion is a
  lease-epoch-guarded transaction; stale epochs cannot change the graph.
* Fact currency is decided only from source time. Equal or ambiguous times are
  marked as conflicts, never overwritten by arrival order.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
import hashlib
import re
from typing import Any, Protocol
from uuid import uuid4

from neo4j import GraphDatabase

from ...postgres_store.pgvector_store import pi_support_id

from .._util import (
    ensure_public_safe,
    hash_payload,
    public_safe_text,
    require_non_empty,
    require_opaque_id,
    require_sha256,
)
from ..neo4j_write_policy import require_neo4j_writes_enabled
from ..runtime_graph import normalize_pi_read_allowlist

from .models import (
    EvidenceRef,
    GraphFactCandidate as CanonicalGraphFactCandidate,
    PiGraphAction,
    stable_operation_id,
    stable_pi_version_key,
)
from .timeline import PiEventCandidate as TimelineEventCandidate, SessionTimeline, TimelineEvent, stable_event_id


# Fields that carry source text and must never survive extraction validation.
_VERBATIM_FIELDS = (
    "exact_quote",
    "redacted_text",
    "summary_context",
    "source_text",
    "raw_record",
)


def _require_exact_non_empty(value: str, field: str) -> str:
    """Reject blank versions without changing the approved identifier string."""
    text = str(value or "")
    if not text.strip():
        raise ValueError(f"{field} is required")
    return text


class PiStoreError(RuntimeError):
    """Base class for fail-closed Pi graph errors (no raw content in messages)."""

    def __init__(
        self,
        message: str = "",
        *,
        detail_kind: str = "",
        expected_count: int | None = None,
        actual_count: int | None = None,
    ) -> None:
        super().__init__(message)
        self.detail_kind = detail_kind
        self.expected_count = expected_count
        self.actual_count = actual_count


class PiPublicSafeError(PiStoreError):
    """Model output failed the public-safe gate before any write."""


class PiStaleEpochError(PiStoreError):
    """Operation lease epoch does not match the committed lease."""


class PiOperationStateError(PiStoreError):
    """Operation is missing or in an unexpected lifecycle state."""


class PiFactOwnershipConflictError(PiStoreError):
    """A correction replacement cannot safely claim the existing fact owner."""


@dataclass(frozen=True)
class StoredSupportRef(EvidenceRef):
    """Canonical evidence locator plus the derived id used by PG gates."""

    support_id: str
    window_id: str = ""
    operation_id: str = ""


@dataclass(frozen=True)
class PiFactCandidate(CanonicalGraphFactCandidate):
    """Canonical candidate plus derived read-state needed for episode mapping."""

    lease_epoch: int = 0
    project: str = ""
    provider: str = ""
    session_id_hash: str = ""
    source_hash: str = ""
    slot_key: str = ""
    currentness: str = ""
    conflict: bool = False
    evidence_refs: tuple[StoredSupportRef, ...] = ()
    version_key: str = ""
    generation: int = 0


@dataclass(frozen=True)
class PiEventCandidate(TimelineEventCandidate):
    version_key: str = ""
    generation: int = 0
    support_triples: tuple[tuple[str, str, str], ...] = ()
    support_fact_ids: tuple[tuple[str, str], ...] = ()
    fact_text_by_id: tuple[tuple[str, str], ...] = ()


class PiPgAuthority(Protocol):
    """PG methods used by this slice; signatures are the shared contract."""

    def save_durable_pi_extraction(self, lease: Any, window: Any, result: Any) -> None: ...

    def commit_pi_window_operation(
        self,
        lease: Any,
        window_id: str,
        operation_id: str,
        new_cursor: Any,
        superseded_window_ids: Sequence[str] = (),
    ) -> None: ...

    def load_unpromoted_pi_operations(self, project: str, session_id_hash: str) -> tuple: ...

    def mark_pi_operation_promoted(
        self, project: str, window_id: str, operation_id: str
    ) -> None: ...

    def dispute_pi_supports(
        self, project: str, fact_id: str, support_ids: Sequence[str], reason_code: str
    ) -> str: ...

    def verify_committed_pi_supports(
        self,
        project: str,
        supports: Sequence[tuple[str, str, str]],  # (window_id, operation_id, support_id)
    ) -> set[str]: ...

    def verify_fenced_pi_supports(
        self, project: str, supports: Sequence[tuple[str, str, str]], *,
        version_key: str, generation: int, session_id_hash: str | None = None,
        allow_disputed: bool = False, correction_id: str | None = None,
        allow_unpromoted: bool = False,
    ) -> set[str]: ...

    def begin_fenced_pi_dispute_action(
        self, project: str, correction_id: str, *, version_key: str, generation: int, action_id: str,
    ) -> str: ...

    def finish_fenced_pi_dispute_action(
        self, project: str, correction_id: str, *, version_key: str, generation: int, action_id: str,
    ) -> None: ...

    def pending_pi_dispute_actions(
        self, project: str, version_key: str, generation: int,
    ) -> tuple[tuple[str, str, tuple[str, ...], str], ...]: ...

    def verify_fenced_fact_supersession(
        self, project: str, *, version_key: str, generation: int, session_id_hash: str,
        window_id: str, operation_id: str, old_operation_id: str, fact_id: str,
        correction_id: str, support_ids: Sequence[str],
    ) -> bool: ...


def _field(value: Any, name: str, default: Any = None) -> Any:
    """Read a field from a Mapping, Neo4j record, or plain object."""
    if value is None:
        return default
    if isinstance(value, Mapping):
        return value.get(name, default)
    getter = getattr(value, "get", None)
    if callable(getter):
        try:
            return getter(name, default)
        except TypeError:
            pass
    return getattr(value, name, default)


def _as_int(value: Any, field: str) -> int:
    if isinstance(value, bool) or value is None:
        raise ValueError(f"pi {field} must be an integer")
    try:
        return int(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"pi {field} must be an integer") from exc


def operation_id_for(
    *,
    window_id: str,
    extractor_version: str,
    prompt_version: str,
    correction_id: str = "",
    operation_kind: str = "window",
) -> str:
    """Delegate to canonical stable identity; no retry counter is included."""
    return stable_operation_id(
        window_id,
        extractor_version,
        prompt_version,
        operation_kind,
        correction_id or None,
    )


def canonical_support_id(value: Any) -> str:
    """Normalize a PG or stored support id to canonical sha256:<64hex>."""
    text = str(value or "")
    if text.startswith("pi-support:"):
        text = "sha256:" + text.split(":", 1)[1]
    require_sha256(text, "support_id")
    return text


def support_id_for(
    project: str,
    window_id: str,
    operation_id: str,
    fact_id: str,
    evidence: Any,
    entity_key: str = "",
) -> str:
    """PG canonical identity; no local hash duplicate."""
    return canonical_support_id(
        pi_support_id(project, window_id, operation_id, fact_id, evidence, entity_key)
    )


def _source_time(value: str, quality: str) -> datetime | None:
    """Parse source time only; ambiguity is resolved as conflict, never now()."""
    if quality != "exact_turn_ts" or not value:
        return None
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _version_scope(version_key: str, generation: int) -> dict[str, Any]:
    if not isinstance(version_key, str) or not version_key.strip():
        raise PiStoreError("pi version key is required")
    if type(generation) is not int or generation < 1:
        raise PiStoreError("pi generation is invalid")
    return {"version_key": version_key, "generation": generation}


def _require_scope(
    node: Any,
    payload: Mapping[str, Any],
    *,
    session: bool = False,
    missing_kind: str = "",
    mismatch_kind: str = "",
) -> None:
    names = ("project", "version_key", "session_id_hash") if session else ("project", "version_key")
    if node is None:
        raise PiStoreError(
            "pi graph provenance unavailable",
            detail_kind=missing_kind,
            expected_count=1,
            actual_count=0,
        )
    if any(_field(node, name) != payload[name] for name in names):
        matched = sum(1 for name in names if _field(node, name) == payload[name])
        raise PiStoreError(
            "pi graph provenance unavailable",
            detail_kind=mismatch_kind,
            expected_count=len(names),
            actual_count=matched,
        )


_OP_STATE = """
MATCH (o:PiOperation {project:$project, window_id:$window_id, operation_id:$operation_id})
RETURN o.status AS status, o.lease_epoch AS lease_epoch, o.version_key AS version_key,
       o.generation AS generation, o.payload_hash AS payload_hash
"""

_OP_IDENTITY_STATE = """
MATCH (o:PiOperation {project:$project, operation_id:$operation_id})
RETURN o AS operation
"""

_OP_CONSTRAINT = """
SHOW CONSTRAINTS YIELD type, labelsOrTypes, properties
WHERE type IN ['UNIQUENESS', 'NODE_KEY']
RETURN count(CASE WHEN labelsOrTypes = ['PiOperation'] AND properties = ['project', 'operation_id'] THEN 1 END) AS operation_count,
       count(CASE WHEN labelsOrTypes = ['PiOperationFence'] AND properties = ['project', 'operation_id'] THEN 1 END) AS fence_count,
       count(CASE WHEN labelsOrTypes = ['PiFact'] AND properties = ['project', 'version_key', 'fact_id'] THEN 1 END) AS fact_count,
       count(CASE WHEN labelsOrTypes = ['PiEntity'] AND properties = ['project', 'version_key', 'canonical_key'] THEN 1 END) AS entity_count
"""

_ONLINE_IDENTITY_INDEXES = """
SHOW INDEXES YIELD state, entityType, labelsOrTypes, properties, owningConstraint
WHERE state='ONLINE' AND entityType='NODE' AND owningConstraint IS NOT NULL
RETURN count(CASE WHEN labelsOrTypes=['PiOperation'] AND properties=['project','operation_id'] THEN 1 END) AS operation_count,
       count(CASE WHEN labelsOrTypes=['PiOperationFence'] AND properties=['project','operation_id'] THEN 1 END) AS operation_fence_count,
       count(CASE WHEN labelsOrTypes=['PiFact'] AND properties=['project','version_key','fact_id'] THEN 1 END) AS fact_count,
       count(CASE WHEN labelsOrTypes=['PiEntity'] AND properties=['project','version_key','canonical_key'] THEN 1 END) AS entity_count,
       count(CASE WHEN labelsOrTypes=['PiSupport'] AND properties=['project','support_id'] THEN 1 END) AS support_count,
       count(CASE WHEN labelsOrTypes=['PiSupportFence'] AND properties=['project','support_id'] THEN 1 END) AS support_fence_count,
       count(CASE WHEN labelsOrTypes=['PiSession'] AND properties=['project','version_key','session_id_hash'] THEN 1 END) AS session_count,
       count(CASE WHEN labelsOrTypes=['PiEvent'] AND properties=['project','version_key','event_id'] THEN 1 END) AS event_count,
       count(CASE WHEN labelsOrTypes=['PiTimelineFence'] AND properties=['project','version_key','session_id_hash'] THEN 1 END) AS timeline_fence_count,
       count(CASE WHEN labelsOrTypes=['PiEventFence'] AND properties=['project','version_key','event_id'] THEN 1 END) AS event_fence_count
"""

_LOCK_ACTION_WITNESS = """
MERGE (l:PiOperationFence {project:$project, operation_id:$key})
ON CREATE SET l.binding=$binding, l.outcome='open', l.serial=0
SET l.serial=l.serial+1
RETURN l.binding AS binding, l.outcome AS outcome
"""

_SET_ACTION_OUTCOME = """
MATCH (l:PiOperationFence {project:$project, operation_id:$key})
WHERE l.binding=$binding AND l.outcome='open'
SET l.outcome=$outcome
RETURN count(l) AS updated
"""

_SCHEMA_CONSTRAINT_INVENTORY = """
SHOW CONSTRAINTS YIELD name, type, entityType, labelsOrTypes, properties, ownedIndex, options, createStatement
RETURN name, type, entityType, labelsOrTypes, properties, ownedIndex, options, createStatement
ORDER BY name
"""

_SCHEMA_INDEX_INVENTORY = """
SHOW INDEXES YIELD name, type, state, entityType, labelsOrTypes, properties, owningConstraint, options, createStatement
RETURN name, type, state, entityType, labelsOrTypes, properties, owningConstraint, options, createStatement
ORDER BY name
"""

_LEGACY_GRAPH_NODES = """
MATCH (n {project:$project})
WHERE any(label IN labels(n) WHERE label IN $labels)
RETURN elementId(n) AS element_id, labels(n) AS labels, properties(n) AS props
"""

_LEGACY_GRAPH_RELATIONSHIPS = """
MATCH (a)-[r]->(b)
WHERE (a.project=$project OR b.project=$project)
  AND (any(label IN labels(a) WHERE label IN $labels) OR any(label IN labels(b) WHERE label IN $labels))
RETURN elementId(a) AS source, elementId(b) AS target, type(r) AS kind, properties(r) AS props
"""

_FACT_PROJECTION_FIELDS = (
    "fact_id", "slot_key", "subject_key", "predicate", "object_value", "object_key", "object_entity_key",
    "fact_text", "search_text", "slot_cardinality", "state_change", "prior_value_hint", "asserted_at", "timestamp_quality",
)
_ENTITY_PROJECTION_FIELDS = ("canonical_key", "name", "entity_type", "summary")
_FACT_MERGE_REQUIRED_FIELDS = ("slot_key", "subject_key", "predicate", "fact_text")
_FACT_MERGE_OBJECT_FIELDS = ("object_value", "object_entity_key")


def _fact_content_matches(
    existing_fact: Any,
    incoming_fact: Mapping[str, Any],
    payload: Mapping[str, Any],
) -> bool:
    """Return True only when an existing promoted PiFact matches every content field."""
    if existing_fact is None:
        return False
    if (
        _field(existing_fact, "project") != payload["project"]
        or _field(existing_fact, "version_key") != payload["version_key"]
        or _field(existing_fact, "fact_id") != incoming_fact["fact_id"]
    ):
        return False
    if _field(existing_fact, "status") != "PROMOTED":
        return False
    for name in _FACT_MERGE_REQUIRED_FIELDS:
        existing = _field(existing_fact, name)
        incoming = incoming_fact.get(name)
        if (
            not isinstance(existing, str)
            or not existing
            or not isinstance(incoming, str)
            or existing != incoming
        ):
            return False
    for name in _FACT_MERGE_OBJECT_FIELDS:
        existing = _field(existing_fact, name)
        incoming = incoming_fact.get(name)
        if existing is not None and not isinstance(existing, str):
            return False
        if incoming is not None and not isinstance(incoming, str):
            return False
        if (existing or "") != (incoming or ""):
            return False
    return True


def _correction_carryover_permitted(owning_supports: Sequence[Any], correction_id: str) -> bool:
    """A correction target whose owning supports are only partly deactivated
    must never transfer ownership through supersession carry-over.

    Deactivation evidence is exact: supports of facts outside the dispute are
    never stamped with this correction id, and fully disputed targets have no
    live owning support left.  A mix of both states therefore means the dispute
    did not cover the whole owning representation, and retiring the remaining
    live support at promotion would silently drop verified provenance.
    """
    touched = any(_field(support, "deactivated_by") == correction_id for support in owning_supports)
    live = any(
        _field(support, "active") is True and _field(support, "disputed") is False
        for support in owning_supports
    )
    return not (touched and live)


def _cached_event_fact_projection_matches(
    candidates: Sequence[Mapping[str, Any]],
    cached_fact_ids: Sequence[str],
    cached_fact_texts: Sequence[str],
    cached_search_text: str,
) -> bool:
    """Validate cached event facts without requiring pre-existing history.

    Current/conflict facts are mandatory because timeline promotion attaches
    them. Facts already outside that lane may honestly be absent; if they are
    cached, their active support chain still has to explain the cache entry.
    """
    cached_ids = [str(item) for item in cached_fact_ids]
    cached_texts = [str(item) for item in cached_fact_texts]
    if len(set(cached_ids)) != len(cached_ids) or len(set(cached_texts)) != len(cached_texts):
        return False
    eligible: dict[str, Mapping[str, Any]] = {}
    for candidate in candidates:
        fact_id = str(candidate.get("fact_id") or "")
        if not fact_id:
            return False
        if fact_id in eligible:
            if dict(candidate) != dict(eligible[fact_id]):
                return False
            continue
        eligible[fact_id] = candidate
    if any(fact_id not in eligible for fact_id in cached_ids):
        return False
    mandatory = {
        fact_id for fact_id, candidate in eligible.items()
        if str(candidate.get("currentness") or "") in ("current", "conflict")
    }
    if not mandatory.issubset(set(cached_ids)):
        return False
    ordered = sorted(
        eligible.values(),
        key=lambda candidate: (str(candidate.get("asserted_at") or ""), str(candidate.get("fact_id") or "")),
    )
    cached_order = [candidate for candidate in ordered if str(candidate.get("fact_id") or "") in set(cached_ids)]
    if [str(candidate.get("fact_id") or "") for candidate in cached_order] != cached_ids:
        return False
    expected_texts = list(dict.fromkeys(str(candidate.get("fact_text") or "") for candidate in cached_order))
    expected_search = ("".join(" " + text for text in expected_texts))[:4000]
    return cached_texts == expected_texts and str(cached_search_text or "") == expected_search

_LOCK_OPERATION_FENCE = """
MERGE (l:PiOperationFence {project:$project, operation_id:$operation_id})
ON CREATE SET l.serial=0
SET l.serial=l.serial+1
RETURN l.serial AS serial
"""

_STAGE_OPERATION = """
MERGE (o:PiOperation {project:$project, operation_id:$operation_id})
SET o.window_id=$window_id, o.lease_epoch=$lease_epoch,
    o.session_id_hash=$session_id_hash, o.status='STAGED',
    o.extractor_version=$extractor_version, o.prompt_version=$prompt_version,
    o.version_key=$version_key, o.generation=$generation,
    o.operation_kind=$operation_kind, o.correction_id=$correction_id, o.source_hash=$source_hash,
    o.source_locator_hash=$source_locator_hash, o.provider=$provider,
    o.payload_hash=$payload_hash
"""

_STAGE_ENTITIES = """
UNWIND $entities AS row
MERGE (e:PiEntity {project:$project, version_key:$version_key, canonical_key:row.canonical_key})
SET e.name=row.name, e.entity_type=row.entity_type, e.summary=row.summary,
    e.window_id=$window_id, e.operation_id=$operation_id,
    e.version_key=$version_key
"""

_STAGE_FACTS = """
UNWIND $facts AS row
MERGE (f:PiFact {project:$project, version_key:$version_key, fact_id:row.fact_id})
SET f.slot_key=row.slot_key, f.subject_key=row.subject_key,
    f.predicate=row.predicate, f.object_value=row.object_value,
    f.object_key=row.object_key, f.object_entity_key=row.object_entity_key,
    f.fact_text=row.fact_text, f.search_text=row.search_text,
    f.slot_cardinality=row.slot_cardinality, f.state_change=row.state_change,
    f.prior_value_hint=row.prior_value_hint,
    f.asserted_at=row.asserted_at, f.timestamp_quality=row.timestamp_quality,
    f.window_id=$window_id, f.operation_id=$operation_id,
    f.version_key=$version_key,
    f.status='STAGED', f.currentness='staged', f.conflict=false
"""

_SUPPORT_CONSTRAINT = """
SHOW CONSTRAINTS YIELD type, labelsOrTypes, properties
WHERE type IN ['UNIQUENESS', 'NODE_KEY']
  AND labelsOrTypes IN [['PiSupport'], ['PiSupportFence']]
  AND properties = ['project', 'support_id']
RETURN count(CASE WHEN labelsOrTypes = ['PiSupport'] THEN 1 END) AS support_count,
       count(CASE WHEN labelsOrTypes = ['PiSupportFence'] THEN 1 END) AS fence_count
"""

_LOCK_SUPPORT_FENCE = """
MERGE (l:PiSupportFence {project:$project, support_id:$row.support_id})
ON CREATE SET l.serial=0
SET l.serial = l.serial + 1
RETURN l.serial AS serial
"""

_FACT_IDENTITY_OWNER = """
MATCH (f:PiFact {project:$project, version_key:$version_key, fact_id:$fact_id})
RETURN f.operation_id AS owning_operation, f AS fact
"""

_FACT_EXISTING_SUPPORT_IDS = """
MATCH (f:PiFact {project:$project, version_key:$version_key, fact_id:$fact_id})
MATCH (f)<-[:SUPPORTS]-(s:PiSupport)
RETURN s.support_id AS support_id
"""

_LOCK_SUPPORT = """
MERGE (s:PiSupport {project:$project, support_id:$row.support_id})
ON CREATE SET s.version_key=$version_key, s.operation_id=$operation_id,
    s.window_id=$row.window_id, s.fact_id=$row.fact_id, s.entity_key=$row.entity_key,
    s.session_id_hash=$session_id_hash, s.source_ordinal=$row.source_ordinal,
    s.redacted_utf8_start=$row.redacted_utf8_start, s.redacted_utf8_end=$row.redacted_utf8_end,
    s.quote_sha256=$row.quote_sha256, s.observed_at=$row.observed_at,
    s.timestamp_quality=$row.timestamp_quality, s.active=true, s.disputed=false,
    s.deactivated_by=''
RETURN s AS support
"""

_CHECK_SUPPORT_TARGETS = """
MATCH (s:PiSupport {project:$project, version_key:$version_key, support_id:$row.support_id})
OPTIONAL MATCH (s)-[r:SUPPORTS|EVIDENCES]->(target)
RETURN count(r) AS target_count,
       sum(CASE WHEN r IS NULL THEN 0
                WHEN target.project = $project AND target.version_key = $version_key
                 AND (($row.fact_id <> '' AND type(r) = 'SUPPORTS' AND target:PiFact
                       AND target.fact_id = $row.fact_id)
                   OR ($row.entity_key <> '' AND type(r) = 'EVIDENCES' AND target:PiEntity
                       AND target.canonical_key = $row.entity_key)) THEN 0
                ELSE 1 END) AS invalid
"""

_STAGE_FACT_SUPPORTS = """
UNWIND $fact_supports AS row
MATCH (s:PiSupport {project:$project, version_key:$version_key, support_id:row.support_id})
SET s.lease_epoch=$lease_epoch
WITH s, row
MATCH (f:PiFact {project:$project, version_key:$version_key, fact_id:row.fact_id})
MERGE (s)-[:SUPPORTS]->(f)
"""

_STAGE_ENTITY_SUPPORTS = """
UNWIND $entity_supports AS row
MATCH (s:PiSupport {project:$project, version_key:$version_key, support_id:row.support_id})
SET s.lease_epoch=$lease_epoch
WITH s, row
MATCH (e:PiEntity {project:$project, version_key:$version_key, canonical_key:row.entity_key})
MERGE (s)-[:EVIDENCES]->(e)
"""

_STAGED_FACTS = """
MATCH (f:PiFact {project:$project, version_key:$version_key, operation_id:$operation_id})
RETURN f AS fact
"""

_CURRENT_FACTS = """
MATCH (c:PiFact {project:$project, version_key:$version_key, slot_key:$slot_key, currentness:'current'})
WHERE c.fact_id <> $fact_id
RETURN c.fact_id AS fact_id, c.asserted_at AS asserted_at,
       c.timestamp_quality AS timestamp_quality, c.object_key AS object_key,
       c.conflict AS conflict
"""

_SET_FACT = """
MATCH (f:PiFact {project:$project, version_key:$version_key, fact_id:$fact_id})
SET f.status='PROMOTED', f.currentness=$currentness, f.conflict=$conflict,
    f.supersedes=$supersedes, f.superseded_by=$superseded_by
"""

_SET_PRIOR_HISTORY = """
MATCH (c:PiFact {project:$project, version_key:$version_key, fact_id:$fact_id})
SET c.currentness='history', c.superseded_by=$new_fact_id, c.conflict=false
"""

_SET_PRIOR_CONFLICT = """
MATCH (c:PiFact {project:$project, version_key:$version_key, fact_id:$fact_id})
SET c.conflict=true
"""

_OP_SUPPORT_IDS = """
MATCH (o:PiOperation {project:$project, version_key:$version_key, operation_id:$operation_id})
MATCH (s:PiSupport {project:$project, operation_id:o.operation_id})
RETURN s.support_id AS support_id
"""

_SUPERSEDED_SUPPORT_IDS = """
UNWIND $window_ids AS wid
MATCH (o:PiOperation {project:$project, version_key:$version_key, window_id:wid})
WHERE o.operation_id <> $operation_id
MATCH (s:PiSupport {project:$project, operation_id:o.operation_id, window_id:wid})
WHERE s.active=true AND s.disputed=false
RETURN s.support_id AS support_id
"""

_SUPERSEDED_WINDOW_SUPPORT_IDS = """
UNWIND $window_ids AS wid
MATCH (o:PiOperation {project:$project, version_key:$version_key, window_id:wid})
WHERE o.operation_id <> $operation_id
MATCH (s:PiSupport {project:$project, operation_id:o.operation_id, window_id:wid})
RETURN s.support_id AS support_id
"""

_READ_SUPPORTS = """
UNWIND $support_ids AS sid
OPTIONAL MATCH (s:PiSupport {project:$project, version_key:$version_key, support_id:sid})
OPTIONAL MATCH (o:PiOperation {project:$project, version_key:$version_key, operation_id:s.operation_id})
OPTIONAL MATCH (s)-[:SUPPORTS|EVIDENCES]->(target)
RETURN sid AS support_id, s AS support, o AS operation, collect(target) AS targets
"""

_DEACTIVATE_SUPERSEDED = """
UNWIND $support_ids AS sid
MATCH (s:PiSupport {project:$project, version_key:$version_key, support_id:sid})
SET s.active=false, s.superseded=true
"""

_SET_OP_PROMOTED = """
MATCH (o:PiOperation {project:$project, version_key:$version_key, window_id:$window_id, operation_id:$operation_id})
SET o.status='PROMOTED'
"""

_QUERY_CANDIDATES = """
MATCH (candidate:PiSupport {project:$project, version_key:$version_key, active:true, disputed:false})
WHERE candidate.fact_id <> ''
MATCH (o:PiOperation {project:$project, version_key:$version_key, operation_id:candidate.operation_id, status:'PROMOTED'})
WHERE ($session_filter = '' OR candidate.session_id_hash = $session_filter)
MATCH (f:PiFact {project:$project, version_key:$version_key, fact_id:candidate.fact_id})
WHERE ($include_historical OR f.currentness IN ['current','conflict'])
  AND ($as_of IS NULL OR (f.asserted_at <> '' AND f.asserted_at <= $as_of))
  AND ($terms_empty OR any(term IN $terms WHERE f.search_text CONTAINS term))
WITH f, o, collect(candidate.support_id) AS support_ids
RETURN f AS fact, o AS operation, o.window_id AS window_id, o.lease_epoch AS lease_epoch,
       o.session_id_hash AS session_id_hash, o.provider AS provider,
       o.source_hash AS source_hash, support_ids
ORDER BY f.asserted_at DESC, f.fact_id, o.operation_id
LIMIT $limit
"""

_FACT_SCOPE_GUARD = """
MATCH (n {project:$project})
WHERE (n:PiFact OR n:PiEntity OR n:PiOperation OR n:PiSupport) AND n.version_key IS NULL
RETURN count(n) AS invalid
"""

_DEACTIVATE_SUPPORTS = """
UNWIND $support_ids AS sid
MATCH (s:PiSupport {project:$project, version_key:$version_key, support_id:sid})
SET s.active=false, s.disputed=true, s.deactivated_by=$correction_id
"""




# --- session timeline (prompt / work / response) ---------------------------
# Timeline nodes are structural provenance.  Prompt/response events never hold
# source text; promotion fills their search text from PG-verified Pi facts
# linked by (session_id_hash, source_ordinal).  Work events hold the already
# redacted tool-evidence summary.

_TIMELINE_CONSTRAINTS = """
SHOW CONSTRAINTS YIELD type, labelsOrTypes, properties
WHERE type IN ['UNIQUENESS', 'NODE_KEY']
RETURN count(CASE WHEN labelsOrTypes=['PiSession'] AND properties=['project','version_key','session_id_hash'] THEN 1 END) AS session_count,
       count(CASE WHEN labelsOrTypes=['PiEvent'] AND properties=['project','version_key','event_id'] THEN 1 END) AS event_count,
       count(CASE WHEN labelsOrTypes=['PiTimelineFence'] AND properties=['project','version_key','session_id_hash'] THEN 1 END) AS timeline_fence_count,
       count(CASE WHEN labelsOrTypes=['PiEventFence'] AND properties=['project','version_key','event_id'] THEN 1 END) AS event_fence_count
"""

_LOCK_TIMELINE_FENCE = """
MERGE (l:PiTimelineFence {project:$project, version_key:$version_key, session_id_hash:$session_id_hash})
ON CREATE SET l.serial=0
SET l.serial=l.serial+1
RETURN l.serial AS serial
"""

_LOCK_EVENT_FENCE = """
MERGE (l:PiEventFence {project:$project, version_key:$version_key, event_id:$event_id})
ON CREATE SET l.serial=0
SET l.serial=l.serial+1
RETURN l.serial AS serial
"""

_STAGE_TIMELINE_SESSION = """
MERGE (s:PiSession {project:$project, version_key:$version_key, session_id_hash:$session_id_hash})
ON CREATE SET s.first_seen_at=$now
SET s.provider=$provider, s.source_hash=$source_hash,
    s.source_locator_hash=$source_locator_hash,
    s.observed_at_start=$observed_at_start, s.observed_at_end=$observed_at_end,
    s.source_lane='couchdb', s.updated_at=$now,
    s.generation=$generation, s.status='STAGED'
"""

_STAGE_TIMELINE_EVENTS = """
UNWIND $events AS row
MERGE (e:PiEvent {project:$project, version_key:$version_key, event_id:row.event_id})
SET e.session_id_hash=$session_id_hash, e.provider=$provider,
    e.role=row.role, e.ordinal=row.ordinal,
    e.observed_at=row.observed_at, e.timestamp_quality=row.timestamp_quality,
    e.content_hash=row.content_hash, e.work_kind=row.work_kind,
    e.call_ref=row.call_ref,
    e.tool_name=row.tool_name, e.outcome=row.outcome,
    e.command_summary=row.command_summary, e.summary=row.summary,
    e.search_text=row.search_text, e.status='STAGED', e.generation=$generation,
    e.fact_ids=[], e.fact_texts=[]
WITH e
MATCH (s:PiSession {project:$project, version_key:$version_key, session_id_hash:$session_id_hash})
MERGE (s)-[:HAS_EVENT]->(e)
"""

_CLEAR_TIMELINE_NEXT = """
MATCH (s:PiSession {project:$project, version_key:$version_key, session_id_hash:$session_id_hash})
      -[:HAS_EVENT]->(e:PiEvent {project:$project, version_key:$version_key, session_id_hash:$session_id_hash})
OPTIONAL MATCH (e)-[r:NEXT]->(:PiEvent {project:$project, version_key:$version_key, session_id_hash:$session_id_hash})
FOREACH (_ IN CASE WHEN r IS NULL THEN [] ELSE [1] END | DELETE r)
"""

_MARK_OLD_TIMELINE_EVENTS = """
MATCH (s:PiSession {project:$project, version_key:$version_key, session_id_hash:$session_id_hash})
      -[:HAS_EVENT]->(old:PiEvent {project:$project, version_key:$version_key, session_id_hash:$session_id_hash})
WHERE NOT old.event_id IN $event_ids
SET old.status='HISTORY'
"""

_STAGE_TIMELINE_NEXT = """
UNWIND $pairs AS pair
MATCH (a:PiEvent {project:$project, version_key:$version_key, session_id_hash:$session_id_hash, event_id:pair[0]})
MATCH (b:PiEvent {project:$project, version_key:$version_key, session_id_hash:$session_id_hash, event_id:pair[1]})
MERGE (a)-[:NEXT]->(b)
"""

_PROMOTE_TIMELINE = """
MATCH (s:PiSession {project:$project, version_key:$version_key, session_id_hash:$session_id_hash})
WHERE s.generation=$generation
SET s.status='PROMOTED', s.promoted_at=$now
WITH s
MATCH (s)-[:HAS_EVENT]->(e:PiEvent {project:$project, version_key:$version_key, session_id_hash:$session_id_hash})
WHERE e.status='STAGED' AND e.generation=$generation
SET e.status='PROMOTED'
"""

_TIMELINE_SCOPE = """
MATCH (s:PiSession {project:$project, version_key:$version_key, session_id_hash:$session_id_hash})
OPTIONAL MATCH (s)-[:HAS_EVENT]->(e)
OPTIONAL MATCH (e)-[:NEXT]->(n)
RETURN s AS session, e AS event, n AS next_event
"""

_TIMELINE_SCOPE_GUARD = """
MATCH (s:PiSession {project:$project, session_id_hash:$session_id_hash})
WHERE s.version_key IS NULL
RETURN count(s) AS invalid
"""

_TIMELINE_EVENT_IDENTITIES = """
UNWIND $event_ids AS eid
MATCH (e:PiEvent {project:$project, version_key:$version_key, event_id:eid})
RETURN e AS event
"""

_TIMELINE_EVENT_SCOPE_GUARD = """
UNWIND $event_ids AS eid
MATCH (e:PiEvent {project:$project, event_id:eid})
WHERE e.version_key IS NULL
RETURN count(e) AS invalid
"""

_TIMELINE_SUPPORT_IDS = """
MATCH (e:PiEvent {project:$project, version_key:$version_key, session_id_hash:$session_id_hash})
WHERE e.role IN ['prompt','response'] AND e.status IN ['STAGED','PROMOTED']
MATCH (o:PiOperation {project:$project, version_key:$version_key, session_id_hash:$session_id_hash, status:'PROMOTED'})
MATCH (candidate:PiSupport {project:$project, version_key:$version_key,
        session_id_hash:$session_id_hash, operation_id:o.operation_id,
        source_ordinal:e.ordinal, active:true, disputed:false})
        -[:SUPPORTS]->(f:PiFact {project:$project, version_key:$version_key})
WHERE f.status='PROMOTED' AND f.currentness IN ['current','conflict']
RETURN DISTINCT candidate.support_id AS support_id
"""

_ATTACH_TIMELINE_FACTS = """
MATCH (e:PiEvent {project:$project, version_key:$version_key, session_id_hash:$session_id_hash, status:'PROMOTED'})
WHERE e.role IN ['prompt','response']
OPTIONAL MATCH (su:PiSupport {project:$project, version_key:$version_key,
        session_id_hash:$session_id_hash, source_ordinal:e.ordinal, active:true, disputed:false})
        -[:SUPPORTS]->(f:PiFact {project:$project, version_key:$version_key})
WHERE su.support_id IN $support_ids AND su.fact_id=f.fact_id AND coalesce(su.entity_key,'')=''
  AND f.status='PROMOTED' AND f.currentness IN ['current','conflict']
WITH e, f ORDER BY f.asserted_at ASC, f.fact_id ASC
WITH e, collect(DISTINCT f.fact_id) AS fact_ids, collect(DISTINCT f.fact_text) AS fact_texts
SET e.fact_ids=fact_ids, e.fact_texts=fact_texts,
    e.search_text=left(reduce(acc='', t IN fact_texts | acc + ' ' + t), 4000)
"""

_QUERY_EVENTS = """
MATCH (e:PiEvent {project:$project, version_key:$version_key})
OPTIONAL MATCH (s:PiSession {project:$project, version_key:$version_key, session_id_hash:e.session_id_hash})-[:HAS_EVENT]->(e)
WITH e, s
WHERE e.status='PROMOTED'
  AND ($session_filter = '' OR e.session_id_hash = $session_filter)
  AND ($roles = [] OR e.role IN $roles)
  AND ($as_of IS NULL OR coalesce(e.observed_at,'') = '' OR e.observed_at <= $as_of)
  AND (($exact AND e.event_id = $q)
       OR (NOT $exact AND ($q = ''
       OR e.event_id = $q
       OR toLower(coalesce(e.search_text,'')) CONTAINS $q
       OR toLower(coalesce(e.summary,'')) CONTAINS $q
       OR toLower(coalesce(e.command_summary,'')) CONTAINS $q
       OR toLower(coalesce(e.tool_name,'')) CONTAINS $q
       OR toLower(coalesce(e.work_kind,'')) CONTAINS $q)))
RETURN e AS event, s AS session
ORDER BY coalesce(e.observed_at,'') DESC, e.ordinal ASC
LIMIT $limit
"""

_SESSION_TIMELINE_CURRENT = """
MATCH (s:PiSession {project:$project, version_key:$version_key, session_id_hash:$session_id_hash})
WHERE s.status='PROMOTED' AND s.source_hash=$source_hash AND s.generation=$generation
RETURN count(s) AS current
"""

_EVENT_SCOPE_GUARD = """
MATCH (e:PiEvent {project:$project})
WHERE e.version_key IS NULL AND ($session_filter='' OR e.session_id_hash=$session_filter)
RETURN count(e) AS invalid
"""

_EVENT_FACT_SUPPORT_ROWS = """
MATCH (f:PiFact {project:$project, version_key:$version_key})
WHERE f.fact_id IN $fact_ids AND f.status='PROMOTED' AND f.currentness IN ['current','conflict']
MATCH (s:PiSupport)-[:SUPPORTS]->(f)
WHERE s.project=$project AND s.version_key=$version_key
  AND s.session_id_hash=$session_id_hash
  AND s.source_ordinal=$ordinal AND s.active=true AND s.disputed=false
MATCH (o:PiOperation {project:$project, version_key:$version_key, operation_id:s.operation_id, status:'PROMOTED'})
RETURN s.support_id AS support_id, f AS fact
"""

_SESSION_OPERATION_COMPLETENESS = """
MATCH (o:PiOperation {project:$project, version_key:$version_key})
WHERE o.generation=$generation
  AND ($sessions IS NULL OR o.session_id_hash IN $sessions)
RETURN o.session_id_hash AS session_id_hash,
       count(CASE WHEN o.status='PROMOTED' THEN 1 END) AS promoted_ops,
       count(CASE WHEN o.status='STAGED' THEN 1 END) AS staged_ops
"""

_SESSION_TIMELINE_COMPLETENESS = """
MATCH (s:PiSession {project:$project, version_key:$version_key})
WHERE s.generation=$generation
  AND ($sessions IS NULL OR s.session_id_hash IN $sessions)
RETURN s.session_id_hash AS session_id_hash,
       s.status AS status,
       coalesce(s.source_hash, '') AS source_hash
"""


def _event_row(event: TimelineEvent) -> dict[str, Any]:
    if event.role not in ("prompt", "work", "response"):
        raise ValueError("pi timeline role is unsupported")
    return {
        "event_id": require_sha256(event.event_id, "event_id"),
        "role": event.role,
        "ordinal": _as_int(event.ordinal, "ordinal"),
        "observed_at": event.observed_at or "",
        "timestamp_quality": event.timestamp_quality,
        "content_hash": require_sha256(event.content_hash, "content_hash"),
        "work_kind": event.work_kind,
        "call_ref": event.call_ref,
        "tool_name": event.tool_name,
        "outcome": event.outcome,
        "command_summary": event.command_summary,
        "summary": event.summary,
        "search_text": event.search_text,
    }





def _event_candidate(raw: Mapping[str, Any]) -> PiEventCandidate:
    event = dict(raw)
    fact_ids = event.get("fact_ids")
    fact_texts = event.get("fact_texts")
    return PiEventCandidate(
        event_id=str(event.get("event_id") or ""),
        project=str(event.get("project") or ""),
        session_id_hash=str(event.get("session_id_hash") or ""),
        provider=str(event.get("provider") or ""),
        role=str(event.get("role") or ""),
        ordinal=_as_int(event.get("ordinal", 0), "ordinal"),
        observed_at=str(event.get("observed_at") or "") or None,
        timestamp_quality=str(event.get("timestamp_quality") or "missing"),
        content_hash=str(event.get("content_hash") or ""),
        work_kind=str(event.get("work_kind") or ""),
        call_ref=str(event.get("call_ref") or ""),
        tool_name=str(event.get("tool_name") or ""),
        outcome=str(event.get("outcome") or ""),
        command_summary=str(event.get("command_summary") or ""),
        summary=str(event.get("summary") or ""),
        fact_ids=tuple(str(item) for item in fact_ids or () if item),
        fact_texts=tuple(str(item) for item in fact_texts or () if item),
        version_key=str(event.get("version_key") or ""),
        generation=_as_int(event.get("generation"), "generation"),
        support_triples=tuple(tuple(item) for item in event.get("support_triples", ())),
        support_fact_ids=tuple(tuple(item) for item in event.get("support_fact_ids", ())),
        fact_text_by_id=tuple(tuple(item) for item in event.get("fact_text_by_id", ())),
    )


class PiNeo4jStore:
    """Owns the new Pi graph; accepts an injected real Driver for testing."""

    def __init__(
        self,
        *,
        driver: Any = None,
        uri: str = "",
        user: str = "",
        password: str = "",
        database: str | None = None,
        read_allowlist: Iterable[str] | None = None,
    ) -> None:
        normalized_allowlist = normalize_pi_read_allowlist(read_allowlist)
        self._owns_driver = driver is None
        if driver is None:
            if not uri:
                raise ValueError("pi neo4j store needs a driver or uri")
            driver = GraphDatabase.driver(uri, auth=(user, password))
        self._driver = driver
        self._database = database or None
        self._read_allowlist = normalized_allowlist

    def _require_read_enabled(self, project: str) -> None:
        if not self._read_allowlist or project not in self._read_allowlist:
            raise PiStoreError("pi project not enabled")

    def close(self) -> None:
        if self._owns_driver:
            self._driver.close()

    def _session(self) -> Any:
        if self._database:
            return self._driver.session(database=self._database)
        return self._driver.session()

    def identity_schema_inventory(self) -> dict[str, Any]:
        """전체 DB의 constraint와 backing index 정의를 읽기 전용으로 수집한다."""
        def read_inventory(tx: Any) -> dict[str, Any]:
            constraints = [dict(row) for row in tx.run(_SCHEMA_CONSTRAINT_INVENTORY)]
            indexes = [dict(row) for row in tx.run(_SCHEMA_INDEX_INVENTORY)]
            for rows in (constraints, indexes):
                names = [row.get("name") for row in rows]
                if any(not isinstance(name, str) or not name for name in names) or len(names) != len(set(names)):
                    raise PiStoreError("pi schema inventory identity unavailable")
            snapshot = {"constraints": constraints, "indexes": indexes}
            ensure_public_safe(snapshot, "pi_schema_inventory")
            return {**snapshot, "fingerprint": hash_payload(snapshot)}
        with self._session() as session:
            return session.execute_read(read_inventory)

    def legacy_pi_node_counts(self, project: str) -> dict[str, dict[str, int]]:
        """라벨별 노드 수와 version_key 보유/미보유 수를 읽기 전용으로 센다."""

        project = require_non_empty(project, "project")
        labels = ("PiOperation", "PiFact", "PiEntity", "PiSupport", "PiSession", "PiEvent")
        counts: dict[str, dict[str, int]] = {}
        with self._session() as session:
            for label in labels:
                row = session.run(
                    f"MATCH (n:{label} {{project:$project}}) "
                    "RETURN count(n) AS total, count(n.version_key) AS with_version_key",
                    project=project,
                ).single()
                total = int(row.get("total") or 0) if row is not None else 0
                with_version = int(row.get("with_version_key") or 0) if row is not None else 0
                counts[label] = {
                    "total": total,
                    "with_version_key": with_version,
                    "without_version_key": total - with_version,
                }
        return counts

    def legacy_graph_provenance_inventory(self, pg: Any, project: str) -> dict[str, Any]:
        """PG receipt와 legacy graph의 provenance를 비교한다. writer fence 증거는 아니다."""
        from ...postgres_store.pi_checkpoint_store import _pi_evidence_dict

        project = require_non_empty(project, "project")
        before = pg.legacy_pi_provenance_inventory(project)
        operations = before["operations"]
        by_operation = {item["operation_id"]: item for item in operations}
        if len(by_operation) != len(operations):
            raise PiStoreError("pi legacy operation identity ambiguous")
        if any(not item["promoted"] for item in operations):
            raise PiStoreError("pi legacy unpromoted receipt remains")
        expected_supports = {item["support_id"]: {**item, "kind": "fact"} for item in before["supports"]}
        if len(expected_supports) != len(before["supports"]):
            raise PiStoreError("pi legacy support identity ambiguous")
        for operation in operations:
            for support in operation["entity_supports"]:
                sid = support["support_id"]
                if sid in expected_supports:
                    raise PiStoreError("pi legacy support identity ambiguous")
                expected_supports[sid] = {**support, "kind": "entity", "operation_id": operation["operation_id"],
                                          "window_id": operation["window_id"], "disputed": False}
        labels = ("PiOperation", "PiFact", "PiEntity", "PiSupport", "PiSession", "PiEvent")
        def read_graph(tx: Any) -> tuple[list[Any], list[Any]]:
            params = {"project": project, "labels": list(labels)}
            return (list(tx.run(_LEGACY_GRAPH_NODES, params)), list(tx.run(_LEGACY_GRAPH_RELATIONSHIPS, params)))
        with self._session() as session:
            raw_nodes, raw_relations = session.execute_read(read_graph)
        if pg.legacy_pi_provenance_inventory(project)["fingerprint"] != before["fingerprint"]:
            raise PiStoreError("pi legacy PG provenance changed during inventory")
        nodes: dict[str, dict[str, Any]] = {}
        logical_ids: set[tuple[str, str]] = set()
        id_fields = {"PiOperation": "operation_id", "PiFact": "fact_id", "PiEntity": "canonical_key",
                     "PiSupport": "support_id", "PiSession": "session_id_hash", "PiEvent": "event_id"}
        for row in raw_nodes:
            raw_labels = set(_field(row, "labels", ()) or ()) & set(labels)
            props = _field(row, "props")
            if len(raw_labels) != 1 or not isinstance(props, Mapping) or props.get("project") != project:
                raise PiStoreError("pi legacy graph node scope is ambiguous")
            label = next(iter(raw_labels))
            if any(key in props for key in ("exact_quote", "raw_text", "raw_transcript", "source_text")):
                raise PiStoreError("pi legacy graph contains forbidden raw fields")
            ensure_public_safe(dict(props), "pi_legacy_graph_properties")
            logical_id = require_non_empty(str(props.get(id_fields[label]) or ""), "legacy node identity")
            if (label, logical_id) in logical_ids:
                raise PiStoreError("pi legacy graph identity is duplicated")
            logical_ids.add((label, logical_id))
            element = str(_field(row, "element_id") or "")
            if not element or element in nodes:
                raise PiStoreError("pi legacy graph identity unavailable")
            nodes[element] = {"label": label, "id": logical_id, "props": dict(props)}
        graph_ops = {node["id"]: node for node in nodes.values() if node["label"] == "PiOperation"}
        if set(graph_ops) != set(by_operation):
            raise PiStoreError("pi legacy graph operation provenance unavailable")
        for op_id, node in graph_ops.items():
            props, operation = node["props"], by_operation[op_id]
            if (props.get("window_id") != operation["window_id"]
                    or props.get("session_id_hash") != operation["session_id_hash"]
                    or props.get("lease_epoch") != operation["lease_epoch"]
                    or stable_pi_version_key(str(props.get("extractor_version") or ""),
                                             str(props.get("prompt_version") or "")) != operation["version_key"]
                    or props.get("status") != "PROMOTED"):
                raise PiStoreError("pi legacy graph operation provenance mismatch")
            node["version"] = operation["version_key"]
        support_nodes: dict[str, dict[str, Any]] = {}
        for node in nodes.values():
            label, props = node["label"], node["props"]
            if label in ("PiFact", "PiEntity", "PiSupport"):
                operation = by_operation.get(str(props.get("operation_id") or ""))
                if operation is None or props.get("window_id") != operation["window_id"]:
                    raise PiStoreError("pi legacy graph owner provenance unavailable")
                node["version"] = operation["version_key"]
                if label == "PiFact" and node["id"] not in operation["fact_ids"]:
                    raise PiStoreError("pi legacy fact provenance mismatch")
                if label == "PiEntity" and node["id"] not in operation["entity_keys"]:
                    raise PiStoreError("pi legacy entity provenance mismatch")
                if label in ("PiFact", "PiEntity"):
                    fields = _FACT_PROJECTION_FIELDS if label == "PiFact" else _ENTITY_PROJECTION_FIELDS
                    hashes = operation["fact_projection_hashes" if label == "PiFact" else "entity_projection_hashes"]
                    if any(field not in props for field in fields) or hash_payload({field: props[field] for field in fields}) != hashes.get(node["id"]):
                        raise PiStoreError("pi legacy graph projection payload mismatch")
                if label == "PiSupport":
                    expected = expected_supports.get(node["id"])
                    if expected is None or expected["operation_id"] != operation["operation_id"]:
                        raise PiStoreError("pi legacy graph support provenance unavailable")
                    evidence = _pi_evidence_dict(props)
                    target_key = "fact_id" if expected["kind"] == "fact" else "entity_key"
                    other_key = "entity_key" if expected["kind"] == "fact" else "fact_id"
                    expected_active = operation["state"] == "committed" and not expected["disputed"]
                    if (props.get("session_id_hash") != operation["session_id_hash"]
                            or props.get("lease_epoch") != operation["lease_epoch"]
                            or props.get(target_key) != expected[target_key]
                            or (props.get(other_key) or "") != ""
                            or hash_payload(evidence) != expected["evidence_hash"]
                            or props.get("active") is not expected_active
                            or props.get("disputed") is not expected["disputed"]
                            or (operation["state"] == "superseded" and not expected["disputed"] and props.get("superseded") is not True)):
                        raise PiStoreError("pi legacy graph support provenance mismatch")
                    support_nodes[node["id"]] = node
            elif label in ("PiSession", "PiEvent"):
                session_id = node["id"] if label == "PiSession" else str(props.get("session_id_hash") or "")
                session_ops = [item for item in operations if item["session_id_hash"] == session_id]
                versions = {item["version_key"] for item in session_ops}
                if len(versions) != 1:
                    raise PiStoreError("pi legacy timeline version is ambiguous")
                node["version"] = next(iter(versions))
                if ((label == "PiSession" and props.get("status") != "PROMOTED")
                        or (label == "PiEvent" and props.get("status") not in ("PROMOTED", "HISTORY"))):
                    raise PiStoreError("pi legacy timeline stage remains")
                if label == "PiSession" and not any(
                    graph_ops[item["operation_id"]]["props"].get("source_hash") == props.get("source_hash")
                    and graph_ops[item["operation_id"]]["props"].get("source_locator_hash") == props.get("source_locator_hash")
                    and props.get("source_hash") and props.get("source_locator_hash") for item in session_ops
                ):
                    raise PiStoreError("pi legacy timeline source provenance unavailable")
                if label == "PiEvent":
                    try:
                        expected_id = stable_event_id(project=project, session_id_hash=session_id,
                                                      role=str(props.get("role") or ""), ordinal=int(props["ordinal"]),
                                                      content_hash=str(props.get("content_hash") or ""))
                    except (KeyError, TypeError, ValueError):
                        raise PiStoreError("pi legacy event identity unavailable") from None
                    if node["id"] != expected_id:
                        raise PiStoreError("pi legacy event identity mismatch")
            if props.get("version_key") not in (None, node.get("version")):
                raise PiStoreError("pi legacy graph version mismatch")
        if set(support_nodes) != set(expected_supports):
            raise PiStoreError("pi legacy graph support set mismatch")
        for label, field in (("PiFact", "fact_ids"), ("PiEntity", "entity_keys")):
            expected_ids = {(item["version_key"], identity) for item in operations for identity in item[field]}
            actual_ids = {(node["version"], node["id"]) for node in nodes.values() if node["label"] == label}
            if actual_ids != expected_ids:
                raise PiStoreError("pi legacy graph projection set mismatch")
        edges = []
        support_links: dict[str, int] = {}
        support_targets: dict[str, dict[str, Any]] = {}
        event_parents: dict[str, int] = {}
        for row in raw_relations:
            source, target = nodes.get(str(_field(row, "source"))), nodes.get(str(_field(row, "target")))
            kind, props = _field(row, "kind"), _field(row, "props")
            if source is None or target is None or not isinstance(props, Mapping) or source["version"] != target["version"]:
                raise PiStoreError("pi legacy graph relationship scope mismatch")
            source_props, target_props = source["props"], target["props"]
            if kind in ("SUPPORTS", "EVIDENCES"):
                expected_label = "PiFact" if kind == "SUPPORTS" else "PiEntity"
                target_field = "fact_id" if kind == "SUPPORTS" else "entity_key"
                if source["label"] != "PiSupport" or target["label"] != expected_label or source_props.get(target_field) != target["id"]:
                    raise PiStoreError("pi legacy support relationship mismatch")
                support_links[source["id"]] = support_links.get(source["id"], 0) + 1
                support_targets[source["id"]] = target
            elif kind == "HAS_EVENT":
                if source["label"] != "PiSession" or target["label"] != "PiEvent" or source["id"] != target_props.get("session_id_hash"):
                    raise PiStoreError("pi legacy timeline relationship mismatch")
                event_parents[target["id"]] = event_parents.get(target["id"], 0) + 1
            elif kind == "NEXT":
                if source["label"] != "PiEvent" or target["label"] != "PiEvent" or source_props.get("session_id_hash") != target_props.get("session_id_hash"):
                    raise PiStoreError("pi legacy event sequence mismatch")
            else:
                raise PiStoreError("pi legacy graph relationship type unavailable")
            ensure_public_safe(dict(props), "pi_legacy_graph_relationship")
            edges.append({"source": [source["label"], source["id"], source["version"]],
                          "target": [target["label"], target["id"], target["version"]],
                          "kind": kind, "property_hash": hash_payload(dict(props))})
        if any(support_links.get(sid) != 1 for sid in support_nodes):
            raise PiStoreError("pi legacy support relationship count mismatch")
        if any(event_parents.get(node["id"]) != 1 for node in nodes.values() if node["label"] == "PiEvent"):
            raise PiStoreError("pi legacy event parent count mismatch")
        for event in (node for node in nodes.values() if node["label"] == "PiEvent"):
            props = event["props"]
            if props.get("status") == "STAGED":
                raise PiStoreError("pi legacy timeline stage remains")
            if props.get("status") != "PROMOTED":
                continue
            if props.get("role") not in ("prompt", "response"):
                if props.get("fact_ids") or props.get("fact_texts"):
                    raise PiStoreError("pi legacy work event has fact projection")
                continue
            candidates = []
            for support_id, support in support_nodes.items():
                support_props = support["props"]
                target = support_targets.get(support_id)
                # Event fact attachments are historical provenance written when
                # the fact was current. A later cross-session supersession only
                # flips the fact's currentness to history; the support evidence
                # chain stays active and honest, so it must still explain the
                # cached projection. Filtering by currentness here would treat
                # a normal state transition as corruption and block migration.
                if (target is None or target["label"] != "PiFact" or support_props.get("active") is not True
                        or support_props.get("disputed") is not False
                        or support_props.get("session_id_hash") != props.get("session_id_hash")
                        or support_props.get("source_ordinal") != props.get("ordinal")
                        or target["props"].get("status") != "PROMOTED"):
                    continue
                owner = graph_ops.get(str(target["props"].get("operation_id") or ""))
                if owner is None or owner["props"].get("session_id_hash") != props.get("session_id_hash"):
                    continue
                candidates.append(target)
            projection_rows = [
                {
                    "fact_id": n["id"],
                    "fact_text": str(n["props"].get("fact_text") or ""),
                    "asserted_at": str(n["props"].get("asserted_at") or ""),
                    "currentness": str(n["props"].get("currentness") or ""),
                }
                for n in candidates
            ]
            if not _cached_event_fact_projection_matches(
                projection_rows,
                list(props.get("fact_ids") or ()),
                list(props.get("fact_texts") or ()),
                str(props.get("search_text") or ""),
            ):
                raise PiStoreError("pi legacy event fact provenance mismatch")
        node_records = [{"label": n["label"], "id": n["id"], "version_key": n["version"],
                         "property_keys": sorted(n["props"]), "property_hash": hash_payload(n["props"])}
                        for n in nodes.values()]
        node_records.sort(key=lambda n: (n["label"], n["id"]))
        edges.sort(key=lambda e: (e["kind"], e["source"], e["target"], e["property_hash"]))
        if len({hash_payload(edge) for edge in edges}) != len(edges):
            raise PiStoreError("pi legacy graph relationship is duplicated")
        snapshot = {"project": project, "pg_fingerprint": before["fingerprint"], "nodes": node_records, "relationships": edges}
        ensure_public_safe(snapshot, "pi_legacy_graph_inventory")
        return {**snapshot, "fingerprint": hash_payload(snapshot)}

    @classmethod
    def _prepare(
        cls, lease: Any, window: Any, result: Any
    ) -> dict[str, Any]:
        """Gate the whole output, then keep only derived public properties."""
        window_id = require_sha256(str(_field(window, "window_id") or ""), "window_id")
        operation_id = require_sha256(
            str(_field(result, "operation_id") or ""), "operation_id"
        )
        project = require_non_empty(str(_field(window, "project") or ""), "project")
        lease_epoch = _as_int(_field(lease, "lease_epoch"), "lease_epoch")
        if lease_epoch < 0:
            raise ValueError("pi lease_epoch must be non-negative")
        session_id_hash = require_sha256(
            str(_field(window, "session_id_hash") or _field(lease, "session_id_hash") or ""),
            "session_id_hash",
        )
        extractor_version = _require_exact_non_empty(
            str(_field(result, "extractor_version") or ""), "extractor_version"
        )
        prompt_version = _require_exact_non_empty(
            str(_field(result, "prompt_version") or ""), "prompt_version"
        )
        operation_kind = str(_field(result, "operation_kind") or "")
        correction_id = str(_field(result, "correction_id") or "")
        if ((operation_kind == "correction" and not re.fullmatch(r"pi-correction:[0-9a-f]{64}", correction_id))
                or (operation_kind != "correction" and correction_id)):
            raise PiPublicSafeError("pi correction identity is invalid")
        version_key = stable_pi_version_key(extractor_version, prompt_version)
        scope = _version_scope(_field(lease, "version_key"), _field(lease, "generation"))
        if scope["version_key"] != version_key:
            raise PiStoreError("pi lease version mismatch")
        if _field(lease, "project") != project or _field(lease, "session_id_hash") != session_id_hash:
            raise PiStoreError("pi lease scope mismatch")

        result_entities = tuple(_field(result, "entities", ()) or ())
        entities: list[dict[str, Any]] = []
        for entity in result_entities:
            key = require_opaque_id(_field(entity, "canonical_key"), "canonical_key")
            name = require_non_empty(str(_field(entity, "name") or ""), "entity name")
            entities.append(
                {
                    "canonical_key": key,
                    "name": name,
                    "entity_type": require_non_empty(
                        str(_field(entity, "entity_type") or ""), "entity_type"
                    ),
                    "summary": str(_field(entity, "summary") or ""),
                }
            )

        fact_payloads: list[dict[str, Any]] = []
        fact_supports: list[dict[str, Any]] = []
        for fact in _field(result, "facts", ()) or ():
            fact_id = require_opaque_id(_field(fact, "fact_id"), "fact_id")
            object_value = str(_field(fact, "object_value") or "")
            fact_text = str(_field(fact, "fact_text") or "")
            predicate = str(_field(fact, "predicate") or "")
            subject_key = str(_field(fact, "subject_key") or "")
            slot_key = str(_field(fact, "slot_key") or "")
            asserted_at = str(_field(fact, "asserted_at") or "")
            quality = str(_field(fact, "timestamp_quality") or "missing")
            fact_payloads.append(
                {
                    "fact_id": fact_id,
                    "slot_key": slot_key,
                    "subject_key": subject_key,
                    "predicate": predicate,
                    "object_value": object_value,
                    "object_key": hash_payload(object_value) if object_value else "",
                    "object_entity_key": str(_field(fact, "object_entity_key") or ""),
                    "fact_text": fact_text,
                    "search_text": " ".join(
                        [fact_id, slot_key, subject_key, predicate, object_value, fact_text]
                    ).lower(),
                    "slot_cardinality": str(_field(fact, "slot_cardinality") or ""),
                    "state_change": str(_field(fact, "state_change") or ""),
                    "prior_value_hint": str(_field(fact, "prior_value_hint") or ""),
                    "asserted_at": asserted_at,
                    "timestamp_quality": quality,
                }
            )
            for evidence in _field(fact, "evidence", ()) or ():
                fact_supports.append(
                    cls._evidence_payload(
                        evidence,
                        project=project,
                        window_id=window_id,
                        operation_id=operation_id,
                        fact_id=fact_id,
                        entity_key="",
                        session_id_hash=session_id_hash,
                    )
                )

        seen_fact_ids: set[str] = set()
        for fact_row in fact_payloads:
            fact_id = fact_row["fact_id"]
            if fact_id in seen_fact_ids:
                raise PiStoreError("pi fact identity is duplicated in output")
            seen_fact_ids.add(fact_id)

        entity_supports: list[dict[str, Any]] = []
        for entity, payload in zip(result_entities, entities, strict=True):
            for evidence in _field(entity, "evidence", ()) or ():
                entity_supports.append(
                    cls._evidence_payload(
                        evidence,
                        project=project,
                        window_id=window_id,
                        operation_id=operation_id,
                        fact_id="",
                        entity_key=payload["canonical_key"],
                        session_id_hash=session_id_hash,
                    )
                )

        gated = {
            "project": project,
            "window_id": window_id,
            "operation_id": operation_id,
            "version_key": version_key,
            "entities": entities,
            "facts": fact_payloads,
            "fact_supports": fact_supports,
            "entity_supports": entity_supports,
        }
        try:
            ensure_public_safe(gated, "pi_extraction_output")
        except ValueError as exc:
            raise PiPublicSafeError("pi output rejected by public-safe gate") from exc

        return {
            "project": project,
            "window_id": window_id,
            "operation_id": operation_id,
            "version_key": version_key,
            "generation": scope["generation"],
            "lease_epoch": lease_epoch,
            "session_id_hash": session_id_hash,
            "provider": str(_field(window, "provider") or ""),
            "source_hash": str(_field(window, "observed_source_revision") or ""),
            "source_locator_hash": str(_field(window, "source_locator_hash") or ""),
            "extractor_version": extractor_version,
            "prompt_version": prompt_version,
            "operation_kind": operation_kind,
            "correction_id": correction_id,
            "entities": entities,
            "facts": fact_payloads,
            "fact_supports": fact_supports,
            "entity_supports": entity_supports,
        }

    def validate_output(self, lease: Any, window: Any, result: Any) -> None:
        """Run the full gate before PG durable save or graph staging."""
        self._prepare(lease, window, result)

    def receipt_payload_hash(self, lease: Any, window: Any, result: Any) -> str:
        """Rebuild the graph payload fingerprint from a validated durable receipt."""
        return hash_payload(self._prepare(lease, window, result))

    @staticmethod
    def _evidence_payload(
        evidence: Any,
        *,
        project: str,
        window_id: str,
        operation_id: str,
        fact_id: str,
        entity_key: str,
        session_id_hash: str,
    ) -> dict[str, Any]:
        for name in _VERBATIM_FIELDS:
            verbatim = _field(evidence, name)
            if isinstance(verbatim, str) and verbatim:
                raise PiPublicSafeError("pi evidence contains discarded verbatim text")
        ordinal = _as_int(_field(evidence, "source_ordinal"), "source_ordinal")
        start = _as_int(_field(evidence, "redacted_utf8_start"), "redacted_utf8_start")
        end = _as_int(_field(evidence, "redacted_utf8_end"), "redacted_utf8_end")
        if start < 0 or end < start:
            raise ValueError("pi evidence offsets must be a valid half-open range")
        quote_sha = str(_field(evidence, "quote_sha256") or "")
        require_sha256(quote_sha, "quote_sha256")
        quality = str(_field(evidence, "timestamp_quality") or "missing")
        observed_at = None if quality == "missing" else str(_field(evidence, "observed_at") or "") or None
        support_id = support_id_for(
            project=project,
            window_id=window_id,
            operation_id=operation_id,
            fact_id=fact_id,
            evidence={
                "source_ordinal": ordinal,
                "redacted_utf8_start": start,
                "redacted_utf8_end": end,
                "quote_sha256": quote_sha,
                "observed_at": observed_at,
                "timestamp_quality": quality,
            },
            entity_key=entity_key,
        )
        return {
            "support_id": support_id,
            "window_id": window_id,
            "fact_id": fact_id,
            "entity_key": entity_key,
            "source_ordinal": ordinal,
            "redacted_utf8_start": start,
            "redacted_utf8_end": end,
            "quote_sha256": quote_sha,
            "observed_at": observed_at,
            "timestamp_quality": quality,
        }

    @staticmethod
    def _validate_ticket(ticket: Any, *, project: str, version_key: str, generation: int,
                         phase: str, session_id_hash: str = "", window_id: str = "",
                         operation_id: str = "") -> PiGraphAction:
        if not isinstance(ticket, PiGraphAction):
            raise PiStoreError("pi graph action ticket unavailable")
        if (ticket.project != project or ticket.version_key != version_key
                or ticket.generation != generation or ticket.phase != phase
                or (session_id_hash and ticket.session_id_hash != session_id_hash)
                or (window_id and ticket.window_id != window_id)
                or (operation_id and ticket.operation_id != operation_id)):
            raise PiStoreError("pi graph action ticket scope mismatch")
        return ticket

    @staticmethod
    def _lock_action_witness(tx: Any, ticket: PiGraphAction) -> str:
        op_constraint = tx.run(_OP_CONSTRAINT).single()
        if op_constraint is None or int(op_constraint.get("fence_count") or 0) < 1:
            raise PiStoreError("pi operation fence constraint unavailable")
        indexes = tx.run(_ONLINE_IDENTITY_INDEXES).single()
        if indexes is None or int(indexes.get("operation_fence_count") or 0) < 1:
            raise PiStoreError("pi operation fence backing index is not online")
        params = {
            "project": ticket.project,
            "key": f"pi-action:{ticket.action_id}",
            "binding": hash_payload(asdict(ticket)),
        }
        rows = list(tx.run(_LOCK_ACTION_WITNESS, params))
        if len(rows) != 1:
            raise PiStoreError("pi graph action witness identity ambiguous")
        row = rows[0]
        if _field(row, "binding") != params["binding"]:
            raise PiStoreError("pi graph action witness binding mismatch")
        outcome = _field(row, "outcome")
        if outcome not in ("open", "applied", "revoked"):
            raise PiStoreError("pi graph action witness outcome unavailable")
        return str(outcome)

    @staticmethod
    def _set_action_outcome(tx: Any, ticket: PiGraphAction, outcome: str) -> None:
        if outcome not in ("applied", "revoked"):
            raise PiStoreError("pi graph action witness outcome invalid")
        params = {
            "project": ticket.project,
            "key": f"pi-action:{ticket.action_id}",
            "binding": hash_payload(asdict(ticket)),
            "outcome": outcome,
        }
        rows = list(tx.run(_SET_ACTION_OUTCOME, params))
        if len(rows) != 1 or int(_field(rows[0], "updated") or 0) != 1:
            raise PiStoreError("pi graph action witness outcome update failed")

    @staticmethod
    def _ticketed_tx(tx: Any, ticket: PiGraphAction, pg: Any, write: Any, *args: Any) -> None:
        state = PiNeo4jStore._lock_action_witness(tx, ticket)
        verifier = getattr(pg, "verify_pi_action_ticket", None)
        if not callable(verifier) or not verifier(ticket) or state == "revoked":
            raise PiStoreError("pi graph action fence unavailable")
        if state == "applied":
            return
        write(tx, *args)
        PiNeo4jStore._set_action_outcome(tx, ticket, "applied")

    def revoke_action_witness(self, ticket: PiGraphAction) -> str:
        """Seal an uncommitted action witness as revoked; never revoke applied work."""
        require_neo4j_writes_enabled()
        if not isinstance(ticket, PiGraphAction):
            raise PiStoreError("pi graph action ticket unavailable")

        def seal(tx: Any) -> str:
            state = PiNeo4jStore._lock_action_witness(tx, ticket)
            if state == "open":
                PiNeo4jStore._set_action_outcome(tx, ticket, "revoked")
                return "revoked"
            if state == "revoked":
                return "revoked"
            raise PiStoreError("pi graph action witness already applied")

        with self._session() as session:
            return session.execute_write(seal)

    def reconcile_session_action(
        self, pg: Any, project: str, version_key: str, generation: int, session_id_hash: str,
    ) -> bool:
        """Settle any expired inflight action; report whether the scope is writable."""
        require_neo4j_writes_enabled()
        pending = pg.pending_pi_graph_action(project, version_key, generation, session_id_hash)
        if pending is None:
            return True
        ticket, expired = pending
        if not expired:
            return False
        def seal(tx: Any) -> str:
            state = PiNeo4jStore._lock_action_witness(tx, ticket)
            if state == "open":
                PiNeo4jStore._set_action_outcome(tx, ticket, "revoked")
                return "revoked"
            return state
        with self._session() as session:
            outcome = session.execute_write(seal)
        pg.reconcile_expired_pi_graph_action(ticket, outcome)
        return True

    @staticmethod
    def _stage_tx(tx: Any, payload: dict[str, Any], pg: Any = None) -> None:
        payload = {"correction_id": "", **payload}
        payload = {**payload, "payload_hash": hash_payload(payload)}
        op_constraint = tx.run(_OP_CONSTRAINT).single()
        if (op_constraint is None or int(op_constraint.get("operation_count") or 0) < 1
                or int(op_constraint.get("fence_count") or 0) < 1):
            raise PiStoreError("pi operation identity constraint unavailable")
        if (((payload.get("facts") or payload.get("fact_supports")) and int(op_constraint.get("fact_count") or 0) < 1)
                or ((payload.get("entities") or payload.get("entity_supports")) and int(op_constraint.get("entity_count") or 0) < 1)):
            raise PiStoreError("pi versioned identity constraint unavailable")
        if payload.get("facts") or payload.get("fact_supports") or payload.get("entity_supports"):
            constraint = tx.run(_SUPPORT_CONSTRAINT).single()
            if (constraint is None or int(constraint.get("support_count") or 0) < 1
                    or int(constraint.get("fence_count") or 0) < 1):
                raise PiStoreError("pi support identity constraint unavailable")
        required_indexes = ["operation_count", "operation_fence_count"]
        if payload.get("facts") or payload.get("fact_supports"):
            required_indexes.append("fact_count")
        if payload.get("entities") or payload.get("entity_supports"):
            required_indexes.append("entity_count")
        if payload.get("facts") or payload.get("fact_supports") or payload.get("entity_supports"):
            required_indexes.extend(("support_count", "support_fence_count"))
        indexes = tx.run(_ONLINE_IDENTITY_INDEXES).single()
        if indexes is None or any(int(indexes.get(key) or 0) < 1 for key in required_indexes):
            raise PiStoreError("pi identity backing index is not online")
        legacy = tx.run(_FACT_SCOPE_GUARD, payload).single()
        if legacy is None or _field(legacy, "invalid", None) is None or _field(legacy, "invalid"):
            raise PiStoreError("pi legacy graph version provenance unavailable")
        if tx.run(_LOCK_OPERATION_FENCE, payload).single() is None:
            raise PiStoreError("pi operation fence unavailable")
        prior = tx.run(_OP_IDENTITY_STATE, payload).single()
        if prior is not None:
            operation = _field(prior, "operation")
            keys = ("project", "operation_id", "window_id", "version_key", "generation", "lease_epoch",
                    "session_id_hash", "extractor_version", "prompt_version", "operation_kind", "correction_id",
                    "source_hash", "source_locator_hash", "provider", "payload_hash")
            if operation is None or any(_field(operation, key) != payload[key] for key in keys):
                raise PiOperationStateError("pi operation identity or payload conflict")
            if _field(operation, "status") == "PROMOTED":
                raise PiOperationStateError("pi promoted operation must be resumed without restaging")
        supports = sorted(
            (*payload.get("fact_supports", ()), *payload.get("entity_supports", ())),
            key=lambda row: row["support_id"],
        )
        fact_ids = [row["fact_id"] for row in payload.get("facts", ())]
        if len(fact_ids) != len(set(fact_ids)):
            raise PiStoreError("pi fact identity is duplicated in output")
        fact_locks = ["pi-fact-lock:" + hash_payload({"version_key": payload["version_key"], "fact_id": fact_id})
                      for fact_id in fact_ids]
        lock_ids = sorted(set(fact_locks + [row["support_id"] for row in supports]))
        for lock_id in lock_ids:
            if tx.run(_LOCK_SUPPORT_FENCE, {**payload, "row": {"support_id": lock_id}}).single() is None:
                raise PiStoreError("pi support fence unavailable")
        if pg is not None:
            verifier = getattr(pg, "verify_fenced_pi_graph_stage", None)
            if not callable(verifier) or not verifier(payload):
                raise PiStoreError("pi graph stage receipt or payload mismatch")
        facts_by_id = {row["fact_id"]: row for row in payload.get("facts", ())}
        merged_fact_ids: set[str] = set()
        for fact_id in sorted(fact_ids):
            owners = list(tx.run(_FACT_IDENTITY_OWNER, {**payload, "fact_id": fact_id}))
            if len(owners) > 1:
                raise PiStoreError("pi fact identity is ambiguous")
            if owners and _field(owners[0], "owning_operation") != payload["operation_id"]:
                old_operation = _field(owners[0], "owning_operation")
                existing_fact = _field(owners[0], "fact")
                old_ids = [row["support_id"] for row in tx.run(_FACT_EXISTING_SUPPORT_IDS, {**payload, "fact_id": fact_id})]
                # PiFact identity is project/version/fact scoped across sessions;
                # validate the existing owner's supports in that owner scope while
                # same_session below still blocks cross-session correction transfer.
                owner_scope = {key: value for key, value in payload.items() if key != "session_id_hash"}
                old_supports = PiNeo4jStore._validated_supports(tx, owner_scope, old_ids)
                same_session = all(
                    _field(s, "session_id_hash") == payload["session_id_hash"] for s in old_supports
                )
                owning_supports = [s for s in old_supports if _field(s, "operation_id") == old_operation]
                historic_supports = [s for s in old_supports if _field(s, "operation_id") != old_operation]
                owning_ids = [canonical_support_id(_field(s, "support_id")) for s in owning_supports]
                verifier = getattr(pg, "verify_fenced_fact_replacement", None)
                correction_identity = (payload["operation_kind"] == "correction" and bool(payload["correction_id"])
                                       and same_session and bool(owning_ids) and len(old_ids) == len(set(old_ids)))
                historic_clean = all(
                    _field(s, "active") is False
                    and (_field(s, "disputed") is True or _field(s, "superseded") is True)
                    for s in historic_supports
                )
                disputed_replacement = (
                    correction_identity and historic_clean and callable(verifier)
                    and all(_field(s, "active") is False and _field(s, "disputed") is True
                            and _field(s, "deactivated_by") == payload["correction_id"] for s in owning_supports)
                    and verifier(payload["project"], version_key=payload["version_key"],
                                 generation=payload["generation"], session_id_hash=payload["session_id_hash"],
                                 window_id=payload["window_id"], operation_id=payload["operation_id"],
                                 old_operation_id=old_operation, fact_id=fact_id,
                                 correction_id=payload["correction_id"], support_ids=owning_ids)
                )
                carryover = False
                if (not disputed_replacement and correction_identity
                        and _correction_carryover_permitted(owning_supports, payload["correction_id"])):
                    supersession_verifier = getattr(pg, "verify_fenced_fact_supersession", None)
                    live_supports = [
                        s for s in old_supports
                        if _field(s, "active") is True and _field(s, "disputed") is False
                    ]
                    states_clean = all(
                        (_field(s, "active") is True and _field(s, "disputed") is False)
                        or (_field(s, "active") is False
                            and (_field(s, "disputed") is True or _field(s, "superseded") is True))
                        for s in old_supports
                    )
                    live_ids = [canonical_support_id(_field(s, "support_id")) for s in live_supports]
                    carryover = (
                        states_clean and bool(live_ids) and callable(supersession_verifier)
                        and supersession_verifier(
                            payload["project"], version_key=payload["version_key"],
                            generation=payload["generation"], session_id_hash=payload["session_id_hash"],
                            window_id=payload["window_id"], operation_id=payload["operation_id"],
                            old_operation_id=old_operation, fact_id=fact_id,
                            correction_id=payload["correction_id"], support_ids=live_ids,
                        )
                    )
                if not disputed_replacement and not carryover:
                    live_owning_ids = [
                        canonical_support_id(_field(s, "support_id"))
                        for s in owning_supports
                        if _field(s, "active") is True and _field(s, "disputed") is False
                    ]
                    can_merge = (
                        payload["operation_kind"] != "correction"
                        and bool(live_owning_ids)
                        and _fact_content_matches(existing_fact, facts_by_id[fact_id], payload)
                    )
                    if can_merge:
                        # A fact that is no longer current/conflict (e.g.
                        # history after A -> B -> A) must not be silently
                        # support-merged: merged facts skip staging, so
                        # promotion never recomputes their source-time
                        # currentness. Leave it in new_facts instead; the
                        # identity MERGE re-stages it under this operation
                        # with the new asserted_at, and promotion decides
                        # currentness against the slot's current facts.
                        if str(_field(existing_fact, "currentness") or "") in ("current", "conflict"):
                            if pg is not None:
                                PiNeo4jStore._validated_supports(
                                    tx, owner_scope, live_owning_ids, pg=pg, allow_unpromoted=True,
                                )
                            merged_fact_ids.add(fact_id)
                    else:
                        raise PiFactOwnershipConflictError("pi fact already belongs to another operation")
        for row in supports:
            locked = tx.run(_LOCK_SUPPORT, {**payload, "row": row}).single()
            stored = _field(locked, "support") if locked is not None else None
            expected = {
                **{name: row[name] for name in (
                    "support_id", "window_id", "fact_id", "entity_key", "source_ordinal",
                    "redacted_utf8_start", "redacted_utf8_end", "quote_sha256", "observed_at",
                    "timestamp_quality",
                )},
                "project": payload["project"], "version_key": payload["version_key"],
                "operation_id": payload["operation_id"], "session_id_hash": payload["session_id_hash"],
            }
            if stored is None or any(_field(stored, key) != value for key, value in expected.items()):
                raise PiStoreError("pi support identity or payload conflict")
            targets = tx.run(_CHECK_SUPPORT_TARGETS, {**payload, "row": row}).single()
            if (targets is None or int(_field(targets, "invalid") or 0) != 0
                    or int(_field(targets, "target_count") or 0) > 1):
                raise PiStoreError("pi support target relationship conflict")
        state = tx.run(_OP_STATE, payload).single()
        if state is not None and (
            _field(state, "version_key") != payload["version_key"]
            or _field(state, "generation") != payload["generation"]
        ):
            raise PiOperationStateError("pi operation version or generation mismatch")
        tx.run(_STAGE_OPERATION, payload)
        if payload["entities"]:
            tx.run(_STAGE_ENTITIES, payload)
        new_facts = [row for row in payload["facts"] if row["fact_id"] not in merged_fact_ids]
        if new_facts:
            tx.run(_STAGE_FACTS, {**payload, "facts": new_facts})
        if payload["fact_supports"]:
            tx.run(_STAGE_FACT_SUPPORTS, payload)
        if payload["entity_supports"]:
            tx.run(_STAGE_ENTITY_SUPPORTS, payload)

    def stage_operation(self, lease: Any, window: Any, result: Any, *, pg: Any = None,
                        ticket: Any = None) -> None:
        """Gate first; a rejected output opens no session and writes nothing."""
        require_neo4j_writes_enabled()
        payload = self._prepare(lease, window, result)
        if pg is None:
            raise PiStoreError("pi graph stage receipt authority unavailable")
        ticket = self._validate_ticket(
            ticket, project=payload["project"], version_key=payload["version_key"],
            generation=payload["generation"], phase="stage",
            session_id_hash=payload["session_id_hash"], window_id=payload["window_id"],
            operation_id=payload["operation_id"],
        )
        with self._session() as session:
            session.execute_write(self._ticketed_tx, ticket, pg, self._stage_tx, payload, pg)

    def fenced_operation_status(
        self, project: str, window_id: str, operation_id: str, lease_epoch: int, *,
        version_key: str, generation: int, expected_payload_hash: str,
    ) -> str | None:
        """Read one exact graph operation without treating ambiguous identity as absent."""
        payload = {"project": require_non_empty(project, "project"),
                   "window_id": require_sha256(window_id, "window_id"),
                   "operation_id": require_sha256(operation_id, "operation_id"),
                   **_version_scope(version_key, generation)}
        require_sha256(expected_payload_hash, "expected_payload_hash")
        with self._session() as session:
            rows = session.execute_read(lambda tx: list(tx.run(_OP_IDENTITY_STATE, payload)))
        if not rows:
            return None
        if len(rows) != 1:
            raise PiOperationStateError("pi operation identity ambiguous")
        operation = _field(rows[0], "operation")
        if (operation is None or _field(operation, "window_id") != window_id
                or _field(operation, "version_key") != version_key
                or _field(operation, "generation") != generation
                or _field(operation, "lease_epoch") != lease_epoch
                or _field(operation, "payload_hash") != expected_payload_hash):
            raise PiOperationStateError("pi operation scope or epoch mismatch")
        status = _field(operation, "status")
        if status not in ("STAGED", "PROMOTED"):
            raise PiOperationStateError("pi operation state unavailable")
        return status

    @staticmethod
    def _decide_currentness(
        fact: Mapping[str, Any], current: list[Mapping[str, Any]]
    ) -> tuple[str, bool, str, str]:
        new_id = str(_field(fact, "fact_id") or "")
        new_time = _source_time(
            str(_field(fact, "asserted_at") or ""),
            str(_field(fact, "timestamp_quality") or "missing"),
        )
        new_key = str(_field(fact, "object_key") or "")
        if not current:
            return "current", False, "", ""
        ranked = sorted(
            current,
            key=lambda row: str(_field(row, "asserted_at") or ""),
            reverse=True,
        )
        latest = ranked[0]
        latest_time = _source_time(
            str(_field(latest, "asserted_at") or ""),
            str(_field(latest, "timestamp_quality") or "missing"),
        )
        if new_time is None or latest_time is None:
            return "conflict", True, str(_field(latest, "fact_id") or ""), ""
        if new_time > latest_time:
            return "current", False, str(_field(latest, "fact_id") or ""), ""
        if new_time < latest_time:
            return "history", False, "", str(_field(latest, "fact_id") or "")
        if new_key and new_key == str(_field(latest, "object_key") or ""):
            return "duplicate", False, "", str(_field(latest, "fact_id") or "")
        return "conflict", True, str(_field(latest, "fact_id") or ""), ""

    @staticmethod
    def _promote_tx(tx: Any, payload: dict[str, Any], pg: PiPgAuthority) -> None:
        counts = tx.run(_OP_CONSTRAINT).single()
        indexes = tx.run(_ONLINE_IDENTITY_INDEXES).single()
        if (counts is None or indexes is None or int(counts.get("operation_count") or 0) < 1
                or int(counts.get("fence_count") or 0) < 1
                or int(indexes.get("operation_count") or 0) < 1
                or int(indexes.get("operation_fence_count") or 0) < 1):
            raise PiStoreError("pi operation identity constraint or index unavailable")
        if tx.run(_LOCK_OPERATION_FENCE, payload).single() is None:
            raise PiStoreError("pi operation fence unavailable")
        state = tx.run(_OP_STATE, payload).single()
        if state is None:
            raise PiOperationStateError("pi operation is missing")
        status = str(_field(state, "status") or "")
        stored_epoch = _field(state, "lease_epoch")
        if stored_epoch is None:
            raise PiOperationStateError("pi operation has no lease epoch")
        stored_epoch = _as_int(stored_epoch, "lease_epoch")
        version_key = str(_field(state, "version_key") or "")
        if version_key != payload["version_key"] or _field(state, "generation") != payload["generation"]:
            raise PiOperationStateError("pi operation version key or generation mismatch")
        if status not in ("STAGED", "PROMOTED"):
            raise PiOperationStateError("pi operation is not staged")
        if stored_epoch != payload["lease_epoch"]:
            raise PiStaleEpochError("pi operation epoch mismatch")
        verifier = getattr(pg, "verify_fenced_pi_graph_promotion", None)
        if not callable(verifier) or not verifier(payload, _field(state, "payload_hash")):
            raise PiStoreError("pi graph promotion receipt or payload mismatch")
        scoped = {**payload, "version_key": version_key}
        support_ids = [row["support_id"] for row in tx.run(_OP_SUPPORT_IDS, scoped)]
        PiNeo4jStore._validated_supports(tx, scoped, support_ids, pg=pg, allow_unpromoted=True)
        if status == "PROMOTED":
            return
        superseded_ids = []
        retired_ids = []
        if payload["superseded_window_ids"]:
            superseded_ids = [row["support_id"] for row in tx.run(
                _SUPERSEDED_SUPPORT_IDS, {**scoped, "window_ids": payload["superseded_window_ids"]}
            )]
            PiNeo4jStore._validated_supports(tx, scoped, superseded_ids, pg=pg)
            retired_ids = [row["support_id"] for row in tx.run(
                _SUPERSEDED_WINDOW_SUPPORT_IDS, {**scoped, "window_ids": payload["superseded_window_ids"]}
            )]

        staged = [row for row in tx.run(_STAGED_FACTS, scoped)]
        for row in staged:
            fact_node = _field(row, "fact", row)
            if not isinstance(fact_node, Mapping):
                continue
            fact = dict(fact_node)
            fact_id = str(_field(fact, "fact_id") or "")
            if not fact_id:
                raise PiOperationStateError("pi staged fact has no id")
            current = [
                dict(item)
                for item in tx.run(
                    _CURRENT_FACTS,
                    {
                        "project": payload["project"],
                        "version_key": version_key,
                        "slot_key": _field(fact, "slot_key") or "",
                        "fact_id": fact_id,
                    },
                )
            ]
            currentness, conflict, supersedes, superseded_by = (
                PiNeo4jStore._decide_currentness(fact, current)
            )
            tx.run(
                _SET_FACT,
                {
                    "project": payload["project"],
                    "version_key": version_key,
                    "fact_id": fact_id,
                    "currentness": currentness,
                    "conflict": conflict,
                    "supersedes": supersedes,
                    "superseded_by": superseded_by,
                },
            )
            if currentness == "current" and supersedes:
                tx.run(
                    _SET_PRIOR_HISTORY,
                    {
                        "project": payload["project"],
                        "version_key": version_key,
                        "fact_id": supersedes,
                        "new_fact_id": fact_id,
                    },
                )
            elif currentness == "conflict" and supersedes:
                tx.run(
                    _SET_PRIOR_CONFLICT,
                    {
                        "project": payload["project"],
                        "version_key": version_key,
                        "fact_id": supersedes,
                    },
                )
        if retired_ids:
            tx.run(
                _DEACTIVATE_SUPERSEDED,
                {
                    "project": payload["project"],
                    "version_key": version_key,
                    "support_ids": retired_ids,
                },
            )
        tx.run(_SET_OP_PROMOTED, scoped)

    def promote_operation(
        self,
        project: str,
        window_id: str,
        operation_id: str,
        lease_epoch: int,
        superseded_window_ids: Sequence[str] = (),
        *,
        version_key: str,
        generation: int,
        pg: PiPgAuthority,
        ticket: Any = None,
    ) -> None:
        require_neo4j_writes_enabled()
        payload = {
            "project": require_non_empty(str(project or ""), "project"),
            "window_id": require_opaque_id(window_id, "window_id"),
            "operation_id": require_opaque_id(operation_id, "operation_id"),
            "lease_epoch": _as_int(lease_epoch, "lease_epoch"),
            "superseded_window_ids": tuple(str(item) for item in superseded_window_ids),
            **_version_scope(version_key, generation),
        }
        ticket = self._validate_ticket(
            ticket, project=payload["project"], version_key=payload["version_key"],
            generation=payload["generation"], phase="promote",
            window_id=payload["window_id"], operation_id=payload["operation_id"],
        )
        with self._session() as session:
            session.execute_write(self._ticketed_tx, ticket, pg, self._promote_tx, payload, pg)

    @staticmethod
    def _candidate_from_row(row: Any) -> PiFactCandidate:
        node = _field(row, "fact", row)
        raw_supports = _field(row, "supports", ()) or ()
        refs: list[StoredSupportRef] = []
        for item in raw_supports:
            if not isinstance(item, Mapping):
                continue
            support_quality = str(_field(item, "timestamp_quality") or "missing")
            observed = str(_field(item, "observed_at") or "") or None
            if support_quality == "missing":
                observed = None
            refs.append(
                StoredSupportRef(
                    source_ordinal=_as_int(_field(item, "source_ordinal"), "source_ordinal"),
                    redacted_utf8_start=_as_int(
                        _field(item, "redacted_utf8_start"), "redacted_utf8_start"
                    ),
                    redacted_utf8_end=_as_int(
                        _field(item, "redacted_utf8_end"), "redacted_utf8_end"
                    ),
                    quote_sha256=str(_field(item, "quote_sha256") or ""),
                    observed_at=observed,
                    timestamp_quality=support_quality,
                    support_id=canonical_support_id(_field(item, "support_id")),
                    window_id=str(_field(item, "window_id") or ""),
                    operation_id=str(_field(item, "operation_id") or ""),
                )
            )
        quality = str(_field(node, "timestamp_quality") or "missing")
        asserted = str(_field(node, "asserted_at") or "") or None
        if quality == "missing":
            asserted = None
        return PiFactCandidate(
            fact_id=str(_field(node, "fact_id") or ""),
            operation_id=str(
                _field(_field(row, "operation"), "operation_id")
                or _field(node, "operation_id")
                or ""
            ),
            window_id=str(_field(row, "window_id") or ""),
            subject_key=str(_field(node, "subject_key") or ""),
            predicate=str(_field(node, "predicate") or ""),
            object_value=str(_field(node, "object_value") or "") or None,
            object_entity_key=str(_field(node, "object_entity_key") or "") or None,
            fact_text=str(_field(node, "fact_text") or ""),
            asserted_at=asserted,
            timestamp_quality=quality,
            supports=tuple(ref.support_id for ref in refs),
            lease_epoch=_as_int(_field(row, "lease_epoch"), "lease_epoch"),
            project=str(_field(node, "project") or ""),
            provider=str(_field(row, "provider") or ""),
            session_id_hash=str(_field(row, "session_id_hash") or ""),
            source_hash=str(_field(row, "source_hash") or ""),
            slot_key=str(_field(node, "slot_key") or ""),
            currentness=str(_field(node, "currentness") or ""),
            conflict=bool(_field(node, "conflict", False)),
            evidence_refs=tuple(refs),
            version_key=str(_field(node, "version_key") or ""),
            generation=_as_int(_field(row, "generation"), "generation"),
        )

    @staticmethod
    def _query_tx(tx: Any, payload: dict[str, Any]) -> list[PiFactCandidate]:
        guard = tx.run(_FACT_SCOPE_GUARD, payload).single()
        if guard is None or _field(guard, "invalid", None) is None or _field(guard, "invalid"):
            raise PiStoreError("pi fact version provenance unavailable")
        # Rows are grouped per (fact, supporting operation). Merge rows of
        # one fact back into a single candidate, combining the live
        # supports of every supporting operation that matches the session
        # scope; prefer the fact-owning operation as provenance when present.
        merged_rows: dict[str, dict[str, Any]] = {}
        ordered_fact_ids: list[str] = []
        for raw in tx.run(_QUERY_CANDIDATES, payload):
            row = dict(raw)
            _require_scope(row.get("fact"), payload)
            _require_scope(row.get("operation"), payload)
            if _field(row.get("operation"), "generation") != payload["generation"]:
                raise PiStoreError("pi operation generation mismatch")
            scoped = {**payload, "session_id_hash": _field(row["operation"], "session_id_hash")}
            supports = PiNeo4jStore._validated_supports(tx, scoped, row.get("support_ids", ()))
            if any(_field(s, "fact_id") != _field(row["fact"], "fact_id") or _field(s, "entity_key") for s in supports):
                raise PiStoreError("pi fact support target mismatch")
            live = [s for s in supports if _field(s, "active") and not _field(s, "disputed")]
            row["generation"] = payload["generation"]
            fact_id = str(_field(row["fact"], "fact_id") or "")
            existing = merged_rows.get(fact_id)
            if existing is None:
                row["supports"] = list(live)
                merged_rows[fact_id] = row
                ordered_fact_ids.append(fact_id)
                continue
            seen = {
                canonical_support_id(_field(s, "support_id"))
                for s in existing["supports"]
            }
            for support in live:
                sid = canonical_support_id(_field(support, "support_id"))
                if sid not in seen:
                    existing["supports"].append(support)
                    seen.add(sid)
            owner_operation_id = str(_field(row["fact"], "operation_id") or "")
            row_operation_id = str(_field(row.get("operation"), "operation_id") or "")
            existing_operation_id = str(
                _field(existing.get("operation"), "operation_id") or ""
            )
            if row_operation_id == owner_operation_id and existing_operation_id != owner_operation_id:
                for key in ("operation", "window_id", "lease_epoch", "session_id_hash", "provider", "source_hash"):
                    if key in row:
                        existing[key] = row[key]
        return [
            PiNeo4jStore._candidate_from_row(merged_rows[fact_id])
            for fact_id in ordered_fact_ids
        ]

    def query_fact_candidates(
        self,
        project: str,
        query: str,
        *,
        as_of: str | None = None,
        include_historical: bool = False,
        limit: int = 50,
        session_id_hash: str = "",
        version_key: str = "",
        generation: int = 0,
    ) -> list[PiFactCandidate]:
        project_name = require_non_empty(str(project or ""), "project")
        self._require_read_enabled(project_name)
        terms = [
            public_safe_text(term, max_chars=120)
            for term in str(query or "").lower().split()
            if term
        ]
        if as_of is not None:
            as_of = require_non_empty(str(as_of), "as_of")
        payload = {
            "project": project_name,
            "terms": terms,
            "terms_empty": not terms,
            "as_of": as_of,
            "include_historical": bool(include_historical),
            "limit": max(1, min(_as_int(limit, "limit"), 100)),
            "session_filter": str(session_id_hash or ""),
            **_version_scope(version_key, generation),
        }
        with self._session() as session:
            return session.execute_read(self._query_tx, payload)

    @staticmethod
    def _validated_supports(
        tx: Any, payload: dict[str, Any], support_ids: Sequence[str], *,
        pg: PiPgAuthority | None = None, allow_disputed: bool = False,
        allow_unpromoted: bool = False,
    ) -> list[Mapping[str, Any]]:
        ids = tuple(dict.fromkeys(canonical_support_id(sid) for sid in support_ids))
        if not ids:
            return []
        rows = list(tx.run(_READ_SUPPORTS, {**payload, "support_ids": ids}))
        if len(rows) != len(ids):
            raise PiStoreError(
                "pi support identity unavailable",
                detail_kind="support_rows_count_mismatch",
                expected_count=len(ids),
                actual_count=len(rows),
            )
        supports = []
        triples = []
        for row in rows:
            support, operation = _field(row, "support"), _field(row, "operation")
            _require_scope(
                support, payload,
                missing_kind="support_node_missing",
                mismatch_kind="support_scope_mismatch",
            )
            _require_scope(
                operation, payload,
                missing_kind="operation_node_missing",
                mismatch_kind="operation_scope_mismatch",
            )
            if _field(operation, "generation") != payload["generation"]:
                raise PiStoreError(
                    "pi support operation generation mismatch",
                    detail_kind="operation_generation_mismatch",
                    expected_count=1,
                    actual_count=0,
                )
            if (payload.get("session_id_hash")
                    and _field(support, "session_id_hash") != payload["session_id_hash"]):
                raise PiStoreError(
                    "pi support operation mismatch",
                    detail_kind="support_session_mismatch",
                    expected_count=1,
                    actual_count=0,
                )
            operation_fields = ("session_id_hash", "window_id", "operation_id")
            if any(
                _field(support, name) != _field(operation, name)
                for name in operation_fields
            ):
                matched = sum(
                    1 for name in operation_fields
                    if _field(support, name) == _field(operation, name)
                )
                raise PiStoreError(
                    "pi support operation mismatch",
                    detail_kind="support_operation_mismatch",
                    expected_count=3,
                    actual_count=matched,
                )
            sid = canonical_support_id(_field(support, "support_id"))
            if sid != row["support_id"]:
                raise PiStoreError(
                    "pi support identity mismatch",
                    detail_kind="support_id_mismatch",
                    expected_count=1,
                    actual_count=0,
                )
            targets = _field(row, "targets", ()) or ()
            if len(targets) != 1:
                raise PiStoreError(
                    "pi support target identity unavailable",
                    detail_kind="support_target_count_mismatch",
                    expected_count=1,
                    actual_count=len(targets),
                )
            for target in targets:
                _require_scope(
                    target, payload,
                    missing_kind="target_node_missing",
                    mismatch_kind="target_scope_mismatch",
                )
                target_key = _field(support, "entity_key")
                if target_key:
                    matches = _field(target, "canonical_key") == target_key and not _field(support, "fact_id")
                else:
                    matches = _field(target, "fact_id") == _field(support, "fact_id")
                if not matches:
                    raise PiStoreError(
                        "pi support target mismatch",
                        detail_kind="support_target_mismatch",
                        expected_count=1,
                        actual_count=0,
                    )
            supports.append(support)
            triples.append((_field(support, "window_id"), _field(support, "operation_id"), sid))
        if pg is not None:
            verifier = getattr(pg, "verify_fenced_pi_supports", None)
            if not callable(verifier):
                raise PiStoreError("pi support receipt authority unavailable")
            verified = verifier(
                payload["project"], triples, version_key=payload["version_key"],
                generation=payload["generation"], session_id_hash=payload.get("session_id_hash"),
                allow_disputed=allow_disputed,
                correction_id=payload.get("correction_id") if allow_disputed else None,
                allow_unpromoted=allow_unpromoted,
            )
            verified_ids = {canonical_support_id(sid) for sid in verified}
            expected_ids = set(ids)
            if verified_ids != expected_ids:
                raise PiStoreError(
                    "pi committed support receipt mismatch",
                    detail_kind="pg_receipt_support_set_mismatch",
                    expected_count=0,
                    actual_count=len(verified_ids ^ expected_ids),
                )
        return supports

    @staticmethod
    def _deactivate_tx(tx: Any, payload: dict[str, Any], pg: PiPgAuthority) -> None:
        # Deactivation is deterministic.  When recovery replays a dispute whose
        # graph write already committed, the original receipt may since have
        # been superseded, so PG can no longer prove it as a live committed
        # receipt.  The exact locally committed end state is already the
        # intended outcome; treat it as an idempotent no-op instead of leaving
        # the durable dispute inflight forever.  Any deviation still requires
        # the normal PG-verified write path below.
        existing = PiNeo4jStore._validated_supports(tx, payload, payload["support_ids"])
        if existing and all(
            _field(support, "active") is False
            and _field(support, "disputed") is True
            and _field(support, "deactivated_by") == payload["correction_id"]
            for support in existing
        ):
            return
        PiNeo4jStore._validated_supports(
            tx, payload, payload["support_ids"], pg=pg, allow_disputed=True,
        )
        tx.run(_DEACTIVATE_SUPPORTS, payload)

    def deactivate_supports(
        self, project: str, support_ids: Sequence[str], correction_id: str, *,
        version_key: str, generation: int, pg: PiPgAuthority,
    ) -> None:
        require_neo4j_writes_enabled()
        ids = tuple(dict.fromkeys(
            canonical_support_id(item) for item in support_ids if str(item)
        ))
        if not ids:
            return
        payload = {
            "project": require_non_empty(str(project or ""), "project"),
            "support_ids": ids,
            "correction_id": require_non_empty(str(correction_id), "correction_id"),
            **_version_scope(version_key, generation),
        }
        with self._session() as session:
            session.execute_write(self._deactivate_tx, payload, pg)

    @staticmethod
    def _correction_blocked_tx(tx: Any, payload: dict[str, Any], coverage: frozenset[str]) -> bool:
        """True only when the stage ownership guard would certainly reject this
        correction replacement given the current graph state and the receipt's
        own supersession coverage.

        The verdict is conservative: any doubt returns False so the authoritative
        write-path guard decides.  A True verdict is re-evaluated on every replay
        pass, so a later dispute or supersession that changes the graph state
        makes the same receipt stageable again; nothing is discarded.
        """
        if payload.get("operation_kind") != "correction" or not payload.get("correction_id"):
            return False
        correction = payload["correction_id"]
        for fact_id in sorted(row["fact_id"] for row in payload.get("facts", ())):
            owners = list(tx.run(_FACT_IDENTITY_OWNER, {**payload, "fact_id": fact_id}))
            if (len(owners) != 1
                    or _field(owners[0], "owning_operation") == payload["operation_id"]):
                continue
            old_operation = _field(owners[0], "owning_operation")
            old_ids = [row["support_id"] for row in tx.run(
                _FACT_EXISTING_SUPPORT_IDS, {**payload, "fact_id": fact_id})]
            try:
                owner_scope = {key: value for key, value in payload.items() if key != "session_id_hash"}
                old_supports = PiNeo4jStore._validated_supports(tx, owner_scope, old_ids)
            except PiStoreError:
                return False
            same_session = all(
                _field(item, "session_id_hash") == payload["session_id_hash"] for item in old_supports
            )
            owning = [item for item in old_supports if _field(item, "operation_id") == old_operation]
            historic = [item for item in old_supports if _field(item, "operation_id") != old_operation]
            historic_clean = all(
                _field(item, "active") is False
                and (_field(item, "disputed") is True or _field(item, "superseded") is True)
                for item in historic
            )
            all_owning_deactivated = bool(owning) and all(
                _field(item, "active") is False and _field(item, "disputed") is True
                and _field(item, "deactivated_by") == correction
                for item in owning
            )
            replacement_possible = same_session and historic_clean and all_owning_deactivated
            live = [
                item for item in old_supports
                if _field(item, "active") is True and _field(item, "disputed") is False
            ]
            states_clean = all(
                (_field(item, "active") is True and _field(item, "disputed") is False)
                or (_field(item, "active") is False
                    and (_field(item, "disputed") is True or _field(item, "superseded") is True))
                for item in old_supports
            )
            live_covered = all(
                str(_field(item, "window_id") or "") in coverage for item in live
            )
            carryover_possible = (
                same_session
                and _correction_carryover_permitted(owning, correction)
                and states_clean and bool(live) and live_covered
            )
            if not replacement_possible and not carryover_possible:
                return True
        return False

    def correction_replacement_is_blocked(
        self, *, project: str, lease: Mapping[str, Any], window: Any, result: Any,
        superseded_window_ids: Sequence[str] = (),
    ) -> bool:
        """Read-only certain-rejection probe for replayed correction receipts.

        Never writes to either store; the authoritative guard inside the stage
        transaction stays the only writer-side decision, so a state change
        between this probe and the write attempt cannot weaken safety.
        """
        payload = self._prepare(lease, window, result)
        if require_non_empty(str(project or ""), "project") != payload["project"]:
            raise PiOperationStateError("pi correction probe project mismatch")
        coverage = frozenset(
            require_sha256(str(item), "superseded_window_id")
            for item in (superseded_window_ids or ()) if str(item)
        )
        with self._session() as session:
            return bool(session.execute_read(self._correction_blocked_tx, payload, coverage))

    def resume_unpromoted(
        self, *, pg: PiPgAuthority, project: str, session_id_hash: str,
        version_key: str, generation: int, lease: Mapping[str, Any],
    ) -> int:
        """Replay committed receipts from durable output; never call a model."""
        require_neo4j_writes_enabled()
        project = require_non_empty(str(project or ""), "project")
        session_id_hash = require_sha256(session_id_hash, "session_id_hash")
        _version_scope(version_key, generation)
        if (lease.get("project") != project or lease.get("session_id_hash") != session_id_hash
                or lease.get("version_key") != version_key or lease.get("generation") != generation):
            raise PiOperationStateError("pi resume lease scope mismatch")
        entries = pg.load_fenced_unpromoted_pi_operations(lease)
        resumed = 0
        for entry in entries or ():
            window = _field(entry, "window", entry)
            result = _field(entry, "result", entry)
            window_id = str(_field(window, "window_id") or _field(entry, "window_id") or "")
            operation_id = str(_field(result, "operation_id") or _field(entry, "operation_id") or "")
            if not window_id or not operation_id:
                raise PiOperationStateError("pi durable receipt has no operation identity")
            receipt_lease = {**lease, "lease_epoch": _as_int(_field(entry, "lease_epoch"), "lease_epoch")}
            status = self.fenced_operation_status(
                project, window_id, operation_id, _as_int(_field(entry, "lease_epoch"), "lease_epoch"),
                version_key=version_key, generation=generation,
                expected_payload_hash=self.receipt_payload_hash(receipt_lease, window, result),
            )
            superseded = tuple(_field(entry, "superseded_window_ids", ()) or ())
            if status is None:
                if self.correction_replacement_is_blocked(
                    project=project, lease=receipt_lease, window=window, result=result,
                    superseded_window_ids=superseded,
                ):
                    # Conservative read-only exclusion: a certainly rejected
                    # correction replacement does not open a session-wide
                    # inflight action, but its durable receipt is retained and
                    # re-probed on every later recovery pass.
                    continue
                action_id = "sha256:" + hashlib.sha256(uuid4().bytes).hexdigest()
                ticket = pg.begin_fenced_pi_graph_action(lease, window_id, operation_id, phase="stage", action_id=action_id)
                try:
                    self.stage_operation(receipt_lease, window, result, pg=pg, ticket=ticket)
                except PiFactOwnershipConflictError:
                    # The read-only probe cannot remove the cross-store race;
                    # if the authoritative transaction still rejects, seal the
                    # witness before removing only the inflight action row.
                    self.revoke_action_witness(ticket)
                    pg.finish_revoked_pi_graph_action(ticket)
                    continue
                pg.finish_fenced_pi_graph_action(project, version_key, generation, window_id, operation_id,
                                                 phase="stage", action_id=action_id)
            action_id = "sha256:" + hashlib.sha256(uuid4().bytes).hexdigest()
            ticket = pg.begin_fenced_pi_graph_action(lease, window_id, operation_id, phase="promote", action_id=action_id,
                                                     superseded_window_ids=superseded)
            self.promote_operation(
                project,
                window_id,
                operation_id,
                _as_int(_field(entry, "lease_epoch"), "lease_epoch"),
                superseded,
                version_key=version_key, generation=generation, pg=pg, ticket=ticket,
            )
            pg.finish_fenced_pi_graph_action(project, version_key, generation, window_id, operation_id,
                                             phase="promote", action_id=action_id)
            resumed += 1
        return resumed

    # --- session timeline projections -----------------------------------

    @staticmethod
    def _lock_timeline(tx: Any, payload: dict[str, Any], *, lock_events: bool) -> None:
        counts = tx.run(_TIMELINE_CONSTRAINTS).single()
        if counts is None or any(int(counts.get(key) or 0) < 1 for key in (
            "session_count", "event_count", "timeline_fence_count", "event_fence_count",
        )):
            raise PiStoreError("pi timeline identity constraints unavailable")
        indexes = tx.run(_ONLINE_IDENTITY_INDEXES).single()
        if indexes is None or any(int(indexes.get(key) or 0) < 1 for key in (
            "session_count", "event_count", "timeline_fence_count", "event_fence_count",
        )):
            raise PiStoreError("pi timeline identity backing index is not online")
        if tx.run(_LOCK_TIMELINE_FENCE, payload).single() is None:
            raise PiStoreError("pi timeline fence unavailable")
        if lock_events:
            for event_id in sorted(set(payload.get("event_ids", ()))):
                if tx.run(_LOCK_EVENT_FENCE, {**payload, "event_id": event_id}).single() is None:
                    raise PiStoreError("pi event fence unavailable")

    @staticmethod
    def _validate_timeline_scope(tx: Any, payload: dict[str, Any], *, required: bool = False) -> None:
        guard = tx.run(_TIMELINE_SCOPE_GUARD, payload).single()
        if guard is None or _field(guard, "invalid", None) is None or _field(guard, "invalid"):
            raise PiStoreError("pi timeline version provenance unavailable")
        if "event_ids" in payload:
            event_guard = tx.run(_TIMELINE_EVENT_SCOPE_GUARD, payload).single()
            if event_guard is None or _field(event_guard, "invalid", None) is None or _field(event_guard, "invalid"):
                raise PiStoreError("pi timeline version provenance unavailable")
        rows = list(tx.run(_TIMELINE_SCOPE, payload))
        if required and not rows:
            raise PiStoreError("pi timeline unavailable")
        for row in rows:
            _require_scope(row["session"], payload, session=True)
            for key in ("event", "next_event"):
                if row.get(key) is not None:
                    _require_scope(row[key], payload, session=True)
        if "event_ids" in payload:
            for row in tx.run(_TIMELINE_EVENT_IDENTITIES, payload):
                _require_scope(row["event"], payload, session=True)

    @staticmethod
    def _stage_timeline_tx(tx: Any, payload: dict[str, Any]) -> None:
        PiNeo4jStore._lock_timeline(tx, payload, lock_events=True)
        PiNeo4jStore._validate_timeline_scope(tx, payload)
        tx.run(_STAGE_TIMELINE_SESSION, payload)
        tx.run(_STAGE_TIMELINE_EVENTS, payload)
        tx.run(_CLEAR_TIMELINE_NEXT, payload)
        tx.run(_MARK_OLD_TIMELINE_EVENTS, payload)
        if payload["pairs"]:
            tx.run(_STAGE_TIMELINE_NEXT, payload)

    def stage_session_timeline(
        self, timeline: SessionTimeline, *, version_key: str, generation: int,
        pg: Any = None, ticket: Any = None,
    ) -> None:
        """Stage one session timeline; promoted state is unchanged until promote."""
        require_neo4j_writes_enabled()
        if not isinstance(timeline, SessionTimeline):
            raise ValueError("timeline must be a SessionTimeline")
        scope = _version_scope(version_key, generation)
        if not timeline.events:
            return
        if pg is None:
            raise PiStoreError("pi graph stage receipt authority unavailable")
        project = require_non_empty(str(timeline.project or ""), "project")
        session_id_hash = require_sha256(
            str(timeline.session_id_hash or ""), "session_id_hash"
        )
        source_hash = require_non_empty(str(timeline.source_hash or ""), "source_hash")
        source_locator_hash = require_sha256(
            str(timeline.source_locator_hash or ""), "source_locator_hash"
        )
        if any(event.project != project or event.session_id_hash != session_id_hash for event in timeline.events):
            raise PiStoreError("pi timeline event provenance mismatch")
        events = sorted(timeline.events, key=lambda item: item.ordering_key())
        rows = [_event_row(event) for event in events]
        try:
            ensure_public_safe(rows, "pi_timeline_events")
        except ValueError as exc:
            raise PiPublicSafeError("pi timeline rejected by public-safe gate") from exc
        payload = {
            "project": project,
            **scope,
            "session_id_hash": session_id_hash,
            "provider": require_non_empty(str(timeline.provider or ""), "provider"),
            "source_hash": source_hash,
            "source_locator_hash": source_locator_hash,
            "observed_at_start": str(timeline.observed_at_start or ""),
            "observed_at_end": str(timeline.observed_at_end or ""),
            "now": datetime.now(timezone.utc).isoformat(),
            "events": rows,
            "event_ids": [row["event_id"] for row in rows],
            "pairs": [
                [
                    events[index].event_id,
                    events[index + 1].event_id,
                ]
                for index in range(len(events) - 1)
                if events[index].role in ("prompt", "response")
                and events[index + 1].role in ("prompt", "response")
            ],
        }
        ticket = self._validate_ticket(
            ticket, project=payload["project"], version_key=payload["version_key"],
            generation=payload["generation"], phase="timeline_stage",
            session_id_hash=payload["session_id_hash"],
        )
        with self._session() as session:
            session.execute_write(self._ticketed_tx, ticket, pg, self._stage_timeline_tx, payload)

    @staticmethod
    def _promote_timeline_tx(tx: Any, payload: dict[str, Any], pg: PiPgAuthority) -> None:
        PiNeo4jStore._lock_timeline(tx, payload, lock_events=False)
        PiNeo4jStore._validate_timeline_scope(tx, payload, required=True)
        ids = [row["support_id"] for row in tx.run(_TIMELINE_SUPPORT_IDS, payload)]
        supports = PiNeo4jStore._validated_supports(tx, payload, ids, pg=pg)
        if any(_field(s, "entity_key") or not _field(s, "fact_id") for s in supports):
            raise PiStoreError("pi timeline requires fact support")
        for row in tx.run(_TIMELINE_SCOPE, payload):
            if _field(row["session"], "generation") != payload["generation"]:
                raise PiStoreError("pi timeline generation mismatch")
            if row.get("event") is not None and _field(row["event"], "generation") != payload["generation"]:
                raise PiStoreError("pi event generation mismatch")
        tx.run(_PROMOTE_TIMELINE, payload)
        tx.run(_ATTACH_TIMELINE_FACTS, {**payload, "support_ids": ids})

    def promote_session_timeline(
        self, project: str, session_id_hash: str, *,
        version_key: str, generation: int, pg: PiPgAuthority, ticket: Any = None,
    ) -> None:
        require_neo4j_writes_enabled()
        payload = {
            "project": require_non_empty(str(project or ""), "project"),
            **_version_scope(version_key, generation),
            "session_id_hash": require_sha256(
                str(session_id_hash or ""), "session_id_hash"
            ),
            "now": datetime.now(timezone.utc).isoformat(),
        }
        ticket = self._validate_ticket(
            ticket, project=payload["project"], version_key=payload["version_key"],
            generation=payload["generation"], phase="timeline_promote",
            session_id_hash=payload["session_id_hash"],
        )
        with self._session() as session:
            session.execute_write(self._ticketed_tx, ticket, pg, self._promote_timeline_tx, payload, pg)

    def session_timeline_is_current(
        self,
        project: str,
        session_id_hash: str,
        source_hash: str,
        *, version_key: str, generation: int,
    ) -> bool:
        payload = {
            "project": require_non_empty(str(project or ""), "project"),
            **_version_scope(version_key, generation),
            "session_id_hash": require_sha256(
                str(session_id_hash or ""), "session_id_hash"
            ),
            "source_hash": require_non_empty(str(source_hash or ""), "source_hash"),
        }
        with self._session() as session:
            row = session.execute_read(
                lambda tx: (
                    self._validate_timeline_scope(tx, payload),
                    tx.run(_SESSION_TIMELINE_CURRENT, payload).single(),
                )[1]
            )
        return bool(_field(row, "current", 0))

    @staticmethod
    def _query_events_tx(tx: Any, payload: dict[str, Any]) -> list[Any]:
        invalid = tx.run(_EVENT_SCOPE_GUARD, payload).single()
        if invalid is None or _field(invalid, "invalid", None) is None or _field(invalid, "invalid"):
            raise PiStoreError("pi event version unavailable")
        rows = [dict(row) for row in tx.run(_QUERY_EVENTS, payload)]
        for session_id in {_field(_field(row, "event"), "session_id_hash") for row in rows}:
            PiNeo4jStore._validate_timeline_scope(
                tx, {**payload, "session_id_hash": session_id}, required=True,
            )
        for row in rows:
            event = row["event"]
            fact_ids = tuple(_field(event, "fact_ids", ()) or ())
            fact_texts = tuple(_field(event, "fact_texts", ()) or ())
            if not fact_ids and not fact_texts:
                row["support_triples"] = ()
                row["support_fact_ids"] = ()
                row["live_fact_ids"] = ()
                row["live_fact_texts"] = ()
                continue
            if (_field(event, "role") not in ("prompt", "response")
                    or not fact_ids or not fact_texts or len(set(fact_ids)) != len(fact_ids)
                    or len(set(fact_texts)) != len(fact_texts)):
                raise PiStoreError("pi event fact projection is inconsistent")
            scoped = {**payload, "session_id_hash": _field(event, "session_id_hash"),
                      "ordinal": _field(event, "ordinal"), "fact_ids": list(fact_ids)}
            relations = list(tx.run(_EVENT_FACT_SUPPORT_ROWS, scoped))
            ids = [item["support_id"] for item in relations]
            supports = PiNeo4jStore._validated_supports(tx, scoped, ids)
            by_id = {canonical_support_id(_field(s, "support_id")): s for s in supports}
            triples = set()
            support_facts = set()
            live_facts: dict[str, Any] = {}
            for item in relations:
                fact, sid = item["fact"], canonical_support_id(item["support_id"])
                _require_scope(fact, scoped)
                support = by_id[sid]
                if (_field(support, "fact_id") != _field(fact, "fact_id")
                        or _field(support, "entity_key")):
                    raise PiStoreError("pi event support target mismatch")
                fact_id = str(_field(fact, "fact_id") or "")
                live_facts[fact_id] = fact
                triples.add((_field(support, "window_id"), _field(support, "operation_id"), sid))
                support_facts.add((sid, fact_id))
            ordered_facts = sorted(
                live_facts.values(),
                key=lambda fact: (str(_field(fact, "asserted_at") or ""), str(_field(fact, "fact_id") or "")),
            )
            row["live_fact_ids"] = tuple(str(_field(fact, "fact_id") or "") for fact in ordered_facts)
            row["live_fact_texts"] = tuple(dict.fromkeys(
                str(_field(fact, "fact_text") or "") for fact in ordered_facts
                if str(_field(fact, "fact_text") or "")
            ))
            row["live_fact_text_by_id"] = tuple(
                (str(_field(fact, "fact_id") or ""), str(_field(fact, "fact_text") or ""))
                for fact in ordered_facts
            )
            row["support_triples"] = tuple(sorted(triples))
            row["support_fact_ids"] = tuple(sorted(support_facts))
        return rows

    def query_event_candidates(
        self,
        project: str,
        query: str,
        *,
        limit: int = 10,
        roles: Sequence[str] = (),
        session_id_hash: str = "",
        version_key: str = "",
        generation: int = 0,
        exact: bool = False,
        as_of: str | None = None,
    ) -> tuple[PiEventCandidate, ...]:
        project_name = require_non_empty(str(project or ""), "project")
        self._require_read_enabled(project_name)
        if as_of is not None:
            as_of = require_non_empty(str(as_of), "as_of")
        bounded = max(1, min(int(limit), 100))
        payload = {
            "project": project_name,
            **_version_scope(version_key, generation),
            "q": str(query or "") if exact else str(query or "").strip().lower(),
            "exact": bool(exact),
            "roles": [role for role in roles if role in ("prompt", "work", "response")],
            "limit": bounded,
            "session_filter": str(session_id_hash or ""),
            "as_of": as_of,
        }
        with self._session() as session:
            rows = session.execute_read(
                self._query_events_tx, payload
            )
        events = []
        for row in rows:
            event = _field(row, "event", row)
            _require_scope(event, payload)
            scoped = {**payload, "session_id_hash": _field(event, "session_id_hash")}
            _require_scope(_field(row, "session"), scoped, session=True)
            if (_field(event, "generation") != generation
                    or _field(_field(row, "session"), "generation") != generation):
                raise PiStoreError("pi event generation mismatch")
            events.append(_event_candidate({
                **dict(event),
                "generation": generation,
                "fact_ids": row.get("live_fact_ids", _field(event, "fact_ids", ())),
                "fact_texts": row.get("live_fact_texts", _field(event, "fact_texts", ())),
                "support_triples": row.get("support_triples", ()),
                "support_fact_ids": row.get("support_fact_ids", ()),
                "fact_text_by_id": row.get("live_fact_text_by_id", ()),
            }))
        return tuple(events)

    def summarize_pi_session_completeness(
        self,
        project: str,
        *,
        version_key: str,
        generation: int,
        session_id_hashes: Sequence[str] | None = None,
    ) -> dict[str, dict[str, Any]]:
        """Read-only per-session Neo4j operation and timeline promotion status."""

        project_name = require_non_empty(str(project or ""), "project")
        scoped_sessions: list[str] | None = None
        if session_id_hashes is not None:
            scoped_sessions = list(
                dict.fromkeys(
                    require_sha256(str(item), "session_id_hash")
                    for item in session_id_hashes
                )
            )
            if not scoped_sessions:
                return {}
        payload = {
            "project": project_name,
            **_version_scope(version_key, generation),
            "sessions": scoped_sessions,
        }

        def read_summary(tx: Any) -> tuple[list[Any], list[Any]]:
            op_rows = [dict(row) for row in tx.run(_SESSION_OPERATION_COMPLETENESS, payload)]
            tl_rows = [dict(row) for row in tx.run(_SESSION_TIMELINE_COMPLETENESS, payload)]
            return op_rows, tl_rows

        with self._session() as session:
            op_rows, tl_rows = session.execute_read(read_summary)
        summary: dict[str, dict[str, Any]] = {}
        for row in op_rows:
            sid = str(_field(row, "session_id_hash", "") or "")
            if not sid:
                continue
            summary[sid] = {
                "promoted_ops": int(_field(row, "promoted_ops", 0) or 0),
                "staged_ops": int(_field(row, "staged_ops", 0) or 0),
                "timeline_promoted": False,
                "timeline_source_hash": "",
            }
        for row in tl_rows:
            sid = str(_field(row, "session_id_hash", "") or "")
            if not sid:
                continue
            entry = summary.setdefault(
                sid,
                {
                    "promoted_ops": 0,
                    "staged_ops": 0,
                    "timeline_promoted": False,
                    "timeline_source_hash": "",
                },
            )
            entry["timeline_promoted"] = str(_field(row, "status", "") or "") == "PROMOTED"
            entry["timeline_source_hash"] = str(_field(row, "source_hash", "") or "")
        return summary
