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

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Protocol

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

from .models import (
    EvidenceRef,
    GraphFactCandidate as CanonicalGraphFactCandidate,
    stable_operation_id,
    stable_pi_version_key,
)
from .timeline import PiEventCandidate, SessionTimeline, TimelineEvent


# Fields that carry source text and must never survive extraction validation.
_VERBATIM_FIELDS = (
    "exact_quote",
    "redacted_text",
    "summary_context",
    "source_text",
    "raw_record",
)


class PiStoreError(RuntimeError):
    """Base class for fail-closed Pi graph errors (no raw content in messages)."""


class PiPublicSafeError(PiStoreError):
    """Model output failed the public-safe gate before any write."""


class PiStaleEpochError(PiStoreError):
    """Operation lease epoch does not match the committed lease."""


class PiOperationStateError(PiStoreError):
    """Operation is missing or in an unexpected lifecycle state."""


@dataclass(frozen=True)
class StoredSupportRef(EvidenceRef):
    """Canonical evidence locator plus the derived id used by PG gates."""

    support_id: str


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


_OP_STATE = """
MATCH (o:PiOperation {project:$project, window_id:$window_id, operation_id:$operation_id})
RETURN o.status AS status, o.lease_epoch AS lease_epoch, o.version_key AS version_key
"""

_STAGE_OPERATION = """
MERGE (o:PiOperation {project:$project, operation_id:$operation_id})
SET o.window_id=$window_id, o.lease_epoch=$lease_epoch,
    o.session_id_hash=$session_id_hash, o.status='STAGED',
    o.extractor_version=$extractor_version, o.prompt_version=$prompt_version,
    o.version_key=$version_key,
    o.operation_kind=$operation_kind, o.source_hash=$source_hash,
    o.source_locator_hash=$source_locator_hash, o.provider=$provider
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

_CHECK_SUPPORT_VERSIONS = """
UNWIND $support_ids AS sid
MATCH (s:PiSupport {project:$project, support_id:sid})
WHERE s.version_key IS NULL OR s.version_key <> $version_key
RETURN count(s) AS conflicts
"""

_STAGE_FACT_SUPPORTS = """
UNWIND $fact_supports AS row
MERGE (s:PiSupport {project:$project, support_id:row.support_id})
SET s.window_id=row.window_id, s.operation_id=$operation_id,
    s.version_key=$version_key,
    s.fact_id=row.fact_id, s.entity_key='', s.lease_epoch=$lease_epoch,
    s.session_id_hash=$session_id_hash,
    s.source_ordinal=row.source_ordinal,
    s.redacted_utf8_start=row.redacted_utf8_start,
    s.redacted_utf8_end=row.redacted_utf8_end,
    s.quote_sha256=row.quote_sha256, s.observed_at=row.observed_at,
    s.timestamp_quality=row.timestamp_quality, s.active=true, s.disputed=false,
    s.deactivated_by=''
WITH s, row
MATCH (f:PiFact {project:$project, version_key:$version_key, fact_id:row.fact_id})
MERGE (s)-[:SUPPORTS]->(f)
"""

_STAGE_ENTITY_SUPPORTS = """
UNWIND $entity_supports AS row
MERGE (s:PiSupport {project:$project, support_id:row.support_id})
SET s.window_id=row.window_id, s.operation_id=$operation_id,
    s.version_key=$version_key,
    s.fact_id='', s.entity_key=row.entity_key, s.lease_epoch=$lease_epoch,
    s.session_id_hash=$session_id_hash,
    s.source_ordinal=row.source_ordinal,
    s.redacted_utf8_start=row.redacted_utf8_start,
    s.redacted_utf8_end=row.redacted_utf8_end,
    s.quote_sha256=row.quote_sha256, s.observed_at=row.observed_at,
    s.timestamp_quality=row.timestamp_quality, s.active=true, s.disputed=false,
    s.deactivated_by=''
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
SET f.currentness=$currentness, f.conflict=$conflict,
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

_DEACTIVATE_SUPERSEDED = """
UNWIND $window_ids AS wid
MATCH (s:PiSupport {project:$project, version_key:$version_key, window_id:wid})
SET s.active=false, s.superseded=true
"""

_SET_OP_PROMOTED = """
MATCH (o:PiOperation {project:$project, version_key:$version_key, window_id:$window_id, operation_id:$operation_id})
SET o.status='PROMOTED'
"""

_QUERY_CANDIDATES = """
MATCH (o:PiOperation {project:$project, status:'PROMOTED'})
WHERE ($session_filter = '' OR o.session_id_hash = $session_filter)
  AND ($version_key = '' OR o.version_key = $version_key)
MATCH (f:PiFact {project:$project, operation_id:o.operation_id})
WHERE ($include_historical OR f.currentness IN ['current','conflict'])
  AND ($as_of IS NULL OR (f.asserted_at <> '' AND f.asserted_at <= $as_of))
  AND ($terms_empty OR any(term IN $terms WHERE f.search_text CONTAINS term))
  AND ($version_key = '' OR f.version_key = $version_key)
WITH f, o
OPTIONAL MATCH (s:PiSupport {project:$project, fact_id:f.fact_id, active:true, disputed:false})
  -[:SUPPORTS]->(f)
WHERE $version_key = '' OR s.version_key = $version_key
WITH f, o, collect(s) AS raw_supports
RETURN f AS fact, o.window_id AS window_id, o.lease_epoch AS lease_epoch,
       o.session_id_hash AS session_id_hash, o.provider AS provider,
       o.source_hash AS source_hash,
       [s IN raw_supports WHERE s.active AND NOT s.disputed] AS supports
ORDER BY f.asserted_at DESC, f.fact_id
LIMIT $limit
"""

_DEACTIVATE_SUPPORTS = """
UNWIND $support_ids AS sid
MATCH (s:PiSupport {project:$project, support_id:sid})
SET s.active=false, s.deactivated_by=$correction_id
"""




# --- session timeline (prompt / work / response) ---------------------------
# Timeline nodes are structural provenance.  Prompt/response events never hold
# source text; promotion fills their search text from PG-verified Pi facts
# linked by (session_id_hash, source_ordinal).  Work events hold the already
# redacted tool-evidence summary.

_STAGE_TIMELINE_SESSION = """
MERGE (s:PiSession {project:$project, session_id_hash:$session_id_hash})
ON CREATE SET s.first_seen_at=$now
SET s.provider=$provider, s.source_hash=$source_hash,
    s.source_locator_hash=$source_locator_hash,
    s.observed_at_start=$observed_at_start, s.observed_at_end=$observed_at_end,
    s.source_lane='couchdb', s.updated_at=$now,
    s.status=CASE
      WHEN s.status='PROMOTED' AND s.source_hash=$source_hash THEN 'PROMOTED'
      ELSE 'STAGED'
    END
"""

_STAGE_TIMELINE_EVENTS = """
UNWIND $events AS row
MERGE (e:PiEvent {project:$project, event_id:row.event_id})
SET e.session_id_hash=$session_id_hash, e.provider=$provider,
    e.role=row.role, e.ordinal=row.ordinal,
    e.observed_at=row.observed_at, e.timestamp_quality=row.timestamp_quality,
    e.content_hash=row.content_hash, e.work_kind=row.work_kind,
    e.call_ref=row.call_ref,
    e.tool_name=row.tool_name, e.outcome=row.outcome,
    e.command_summary=row.command_summary, e.summary=row.summary,
    e.search_text=row.search_text, e.status='STAGED',
    e.fact_ids=[], e.fact_texts=[]
WITH e
MATCH (s:PiSession {project:$project, session_id_hash:$session_id_hash})
MERGE (s)-[:HAS_EVENT]->(e)
"""

_CLEAR_TIMELINE_NEXT = """
MATCH (s:PiSession {project:$project, session_id_hash:$session_id_hash})
      -[:HAS_EVENT]->(e:PiEvent)
OPTIONAL MATCH (e)-[r:NEXT]->()
FOREACH (_ IN CASE WHEN r IS NULL THEN [] ELSE [1] END | DELETE r)
"""

_MARK_OLD_TIMELINE_EVENTS = """
MATCH (s:PiSession {project:$project, session_id_hash:$session_id_hash})
      -[:HAS_EVENT]->(old:PiEvent)
WHERE NOT old.event_id IN $event_ids
SET old.status='HISTORY'
"""

_STAGE_TIMELINE_NEXT = """
UNWIND $pairs AS pair
MATCH (a:PiEvent {project:$project, event_id:pair[0]})
MATCH (b:PiEvent {project:$project, event_id:pair[1]})
MERGE (a)-[:NEXT]->(b)
"""

_PROMOTE_TIMELINE = """
MATCH (s:PiSession {project:$project, session_id_hash:$session_id_hash})
SET s.status='PROMOTED', s.promoted_at=$now
WITH s
MATCH (s)-[:HAS_EVENT]->(e:PiEvent)
SET e.status='PROMOTED'
"""

_ATTACH_TIMELINE_FACTS = """
MATCH (e:PiEvent {project:$project, session_id_hash:$session_id_hash})
WHERE e.role IN ['prompt','response'] AND e.status='PROMOTED'
MATCH (su:PiSupport {
        project:$project,
        source_ordinal:e.ordinal,
        active:true,
        disputed:false
      })-[:SUPPORTS]->(f:PiFact {project:$project})
MATCH (o:PiOperation {project:$project, operation_id:f.operation_id})
WHERE o.session_id_hash=$session_id_hash AND o.status='PROMOTED'
  AND f.status='PROMOTED'
  AND f.currentness IN ['current','conflict']
WITH e, f
ORDER BY f.asserted_at ASC, f.fact_id ASC
WITH e, collect(DISTINCT f.fact_id) AS fact_ids,
        collect(DISTINCT f.fact_text) AS fact_texts
SET e.fact_ids=fact_ids, e.fact_texts=fact_texts,
    e.search_text=left(reduce(acc='', t IN fact_texts | acc + ' ' + t), 4000)
"""

_QUERY_EVENTS = """
MATCH (e:PiEvent {project:$project})
WHERE e.status='PROMOTED'
  AND ($session_filter = '' OR e.session_id_hash = $session_filter)
  AND ($roles = [] OR e.role IN $roles)
  AND ($q = ''
       OR e.event_id = $q
       OR toLower(coalesce(e.search_text,'')) CONTAINS $q
       OR toLower(coalesce(e.summary,'')) CONTAINS $q
       OR toLower(coalesce(e.command_summary,'')) CONTAINS $q
       OR toLower(coalesce(e.tool_name,'')) CONTAINS $q
       OR toLower(coalesce(e.work_kind,'')) CONTAINS $q)
RETURN e AS event
ORDER BY coalesce(e.observed_at,'') DESC, e.ordinal ASC
LIMIT $limit
"""

_SESSION_TIMELINE_CURRENT = """
MATCH (s:PiSession {project:$project, session_id_hash:$session_id_hash})
WHERE s.status='PROMOTED' AND s.source_hash=$source_hash
RETURN count(s) AS current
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
    ) -> None:
        self._owns_driver = driver is None
        if driver is None:
            if not uri:
                raise ValueError("pi neo4j store needs a driver or uri")
            driver = GraphDatabase.driver(uri, auth=(user, password))
        self._driver = driver
        self._database = database or None

    def close(self) -> None:
        if self._owns_driver:
            self._driver.close()

    def _session(self) -> Any:
        if self._database:
            return self._driver.session(database=self._database)
        return self._driver.session()

    def _prepare(
        self, lease: Any, window: Any, result: Any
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
        extractor_version = require_non_empty(
            str(_field(result, "extractor_version") or ""), "extractor_version"
        )
        prompt_version = require_non_empty(
            str(_field(result, "prompt_version") or ""), "prompt_version"
        )
        version_key = stable_pi_version_key(extractor_version, prompt_version)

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
                    self._evidence_payload(
                        evidence,
                        project=project,
                        window_id=window_id,
                        operation_id=operation_id,
                        fact_id=fact_id,
                        entity_key="",
                        session_id_hash=session_id_hash,
                    )
                )

        entity_supports: list[dict[str, Any]] = []
        for entity, payload in zip(result_entities, entities, strict=True):
            for evidence in _field(entity, "evidence", ()) or ():
                entity_supports.append(
                    self._evidence_payload(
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
            "lease_epoch": lease_epoch,
            "session_id_hash": session_id_hash,
            "provider": str(_field(window, "provider") or ""),
            "source_hash": str(_field(window, "observed_source_revision") or ""),
            "source_locator_hash": str(_field(window, "source_locator_hash") or ""),
            "extractor_version": extractor_version,
            "prompt_version": prompt_version,
            "operation_kind": str(_field(result, "operation_kind") or ""),
            "entities": entities,
            "facts": fact_payloads,
            "fact_supports": fact_supports,
            "entity_supports": entity_supports,
        }

    def validate_output(self, lease: Any, window: Any, result: Any) -> None:
        """Run the full gate before PG durable save or graph staging."""
        self._prepare(lease, window, result)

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
    def _stage_tx(tx: Any, payload: dict[str, Any]) -> None:
        support_ids = [
            str(row.get("support_id") or "")
            for row in (*payload.get("fact_supports", ()), *payload.get("entity_supports", ()))
            if row.get("support_id")
        ]
        if support_ids:
            conflict = tx.run(
                _CHECK_SUPPORT_VERSIONS,
                {**payload, "support_ids": support_ids},
            ).single()
            if conflict is not None and int(conflict.get("conflicts") or 0) > 0:
                raise PiStoreError("pi support version conflict")
        tx.run(_STAGE_OPERATION, payload)
        if payload["entities"]:
            tx.run(_STAGE_ENTITIES, payload)
        if payload["facts"]:
            tx.run(_STAGE_FACTS, payload)
        if payload["fact_supports"]:
            tx.run(_STAGE_FACT_SUPPORTS, payload)
        if payload["entity_supports"]:
            tx.run(_STAGE_ENTITY_SUPPORTS, payload)

    def stage_operation(self, lease: Any, window: Any, result: Any) -> None:
        """Gate first; a rejected output opens no session and writes nothing."""
        payload = self._prepare(lease, window, result)
        with self._session() as session:
            session.execute_write(self._stage_tx, payload)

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
    def _promote_tx(tx: Any, payload: dict[str, Any]) -> None:
        state = tx.run(_OP_STATE, payload).single()
        if state is None:
            raise PiOperationStateError("pi operation is missing")
        status = str(_field(state, "status") or "")
        stored_epoch = _field(state, "lease_epoch")
        if stored_epoch is None:
            raise PiOperationStateError("pi operation has no lease epoch")
        stored_epoch = _as_int(stored_epoch, "lease_epoch")
        if status == "PROMOTED":
            if stored_epoch != payload["lease_epoch"]:
                raise PiStaleEpochError("pi operation epoch mismatch")
            return
        if status != "STAGED":
            raise PiOperationStateError("pi operation is not staged")
        if stored_epoch != payload["lease_epoch"]:
            raise PiStaleEpochError("pi operation epoch mismatch")
        version_key = str(_field(state, "version_key") or "")
        if not version_key:
            raise PiOperationStateError("pi operation has no version key")
        scoped = {**payload, "version_key": version_key}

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
        if payload["superseded_window_ids"]:
            tx.run(
                _DEACTIVATE_SUPERSEDED,
                {
                    "project": payload["project"],
                    "version_key": version_key,
                    "window_ids": list(payload["superseded_window_ids"]),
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
    ) -> None:
        payload = {
            "project": require_non_empty(str(project or ""), "project"),
            "window_id": require_opaque_id(window_id, "window_id"),
            "operation_id": require_opaque_id(operation_id, "operation_id"),
            "lease_epoch": _as_int(lease_epoch, "lease_epoch"),
            "superseded_window_ids": tuple(str(item) for item in superseded_window_ids),
        }
        with self._session() as session:
            session.execute_write(self._promote_tx, payload)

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
                )
            )
        quality = str(_field(node, "timestamp_quality") or "missing")
        asserted = str(_field(node, "asserted_at") or "") or None
        if quality == "missing":
            asserted = None
        return PiFactCandidate(
            fact_id=str(_field(node, "fact_id") or ""),
            operation_id=str(_field(node, "operation_id") or ""),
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
        )

    @staticmethod
    def _query_tx(tx: Any, payload: dict[str, Any]) -> list[PiFactCandidate]:
        rows = tx.run(_QUERY_CANDIDATES, payload)
        return [PiNeo4jStore._candidate_from_row(row) for row in rows]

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
    ) -> list[GraphFactCandidate]:
        terms = [
            public_safe_text(term, max_chars=120)
            for term in str(query or "").lower().split()
            if term
        ]
        if as_of is not None:
            as_of = require_non_empty(str(as_of), "as_of")
        payload = {
            "project": require_non_empty(str(project or ""), "project"),
            "terms": terms,
            "terms_empty": not terms,
            "as_of": as_of,
            "include_historical": bool(include_historical),
            "limit": max(1, min(_as_int(limit, "limit"), 100)),
            "session_filter": str(session_id_hash or ""),
            "version_key": str(version_key or ""),
        }
        with self._session() as session:
            return session.execute_read(self._query_tx, payload)

    @staticmethod
    def _deactivate_tx(tx: Any, payload: dict[str, Any]) -> None:
        tx.run(_DEACTIVATE_SUPPORTS, payload)

    def deactivate_supports(
        self, project: str, support_ids: Sequence[str], correction_id: str
    ) -> None:
        ids = tuple(dict.fromkeys(
            canonical_support_id(item) for item in support_ids if str(item)
        ))
        if not ids:
            return
        payload = {
            "project": require_non_empty(str(project or ""), "project"),
            "support_ids": ids,
            "correction_id": require_non_empty(str(correction_id), "correction_id"),
        }
        with self._session() as session:
            session.execute_write(self._deactivate_tx, payload)

    def resume_unpromoted(
        self, *, pg: PiPgAuthority, project: str, session_id_hash: str
    ) -> int:
        """Replay committed receipts from durable output; never call a model."""
        entries = pg.load_unpromoted_pi_operations(
            require_non_empty(str(project or ""), "project"),
            require_non_empty(str(session_id_hash or ""), "session_id_hash"),
        )
        resumed = 0
        for entry in entries or ():
            lease = _field(entry, "lease", entry)
            window = _field(entry, "window", entry)
            result = _field(entry, "result", entry)
            window_id = str(_field(window, "window_id") or _field(entry, "window_id") or "")
            operation_id = str(_field(result, "operation_id") or _field(entry, "operation_id") or "")
            if not window_id or not operation_id:
                raise PiOperationStateError("pi durable receipt has no operation identity")
            self.promote_operation(
                project,
                window_id,
                operation_id,
                _as_int(_field(lease, "lease_epoch"), "lease_epoch"),
                tuple(_field(entry, "superseded_window_ids", ()) or ()),
            )
            pg.mark_pi_operation_promoted(project, window_id, operation_id)
            resumed += 1
        return resumed

    # --- session timeline projections -----------------------------------

    @staticmethod
    def _stage_timeline_tx(tx: Any, payload: dict[str, Any]) -> None:
        tx.run(_STAGE_TIMELINE_SESSION, payload)
        tx.run(_STAGE_TIMELINE_EVENTS, payload)
        tx.run(_CLEAR_TIMELINE_NEXT, payload)
        tx.run(_MARK_OLD_TIMELINE_EVENTS, payload)
        if payload["pairs"]:
            tx.run(_STAGE_TIMELINE_NEXT, payload)

    def stage_session_timeline(self, timeline: SessionTimeline) -> None:
        """Stage one session timeline; promoted state is unchanged until promote."""
        if not isinstance(timeline, SessionTimeline):
            raise ValueError("timeline must be a SessionTimeline")
        if not timeline.events:
            return
        project = require_non_empty(str(timeline.project or ""), "project")
        session_id_hash = require_sha256(
            str(timeline.session_id_hash or ""), "session_id_hash"
        )
        source_hash = require_non_empty(str(timeline.source_hash or ""), "source_hash")
        source_locator_hash = require_sha256(
            str(timeline.source_locator_hash or ""), "source_locator_hash"
        )
        events = sorted(timeline.events, key=lambda item: item.ordering_key())
        rows = [_event_row(event) for event in events]
        try:
            ensure_public_safe(rows, "pi_timeline_events")
        except ValueError as exc:
            raise PiPublicSafeError("pi timeline rejected by public-safe gate") from exc
        payload = {
            "project": project,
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
        with self._session() as session:
            session.execute_write(self._stage_timeline_tx, payload)

    @staticmethod
    def _promote_timeline_tx(tx: Any, payload: dict[str, Any]) -> None:
        tx.run(_PROMOTE_TIMELINE, payload)
        tx.run(_ATTACH_TIMELINE_FACTS, payload)

    def promote_session_timeline(
        self, project: str, session_id_hash: str
    ) -> None:
        payload = {
            "project": require_non_empty(str(project or ""), "project"),
            "session_id_hash": require_sha256(
                str(session_id_hash or ""), "session_id_hash"
            ),
            "now": datetime.now(timezone.utc).isoformat(),
        }
        with self._session() as session:
            session.execute_write(self._promote_timeline_tx, payload)

    def session_timeline_is_current(
        self,
        project: str,
        session_id_hash: str,
        source_hash: str,
    ) -> bool:
        payload = {
            "project": require_non_empty(str(project or ""), "project"),
            "session_id_hash": require_sha256(
                str(session_id_hash or ""), "session_id_hash"
            ),
            "source_hash": require_non_empty(str(source_hash or ""), "source_hash"),
        }
        with self._session() as session:
            row = session.execute_read(
                lambda tx: tx.run(_SESSION_TIMELINE_CURRENT, payload).single()
            )
        return bool(_field(row, "current", 0))

    def query_event_candidates(
        self,
        project: str,
        query: str,
        *,
        limit: int = 10,
        roles: Sequence[str] = (),
        session_id_hash: str = "",
    ) -> tuple[PiEventCandidate, ...]:
        bounded = max(1, min(int(limit), 100))
        payload = {
            "project": require_non_empty(str(project or ""), "project"),
            "q": str(query or "").strip().lower(),
            "roles": [role for role in roles if role in ("prompt", "work", "response")],
            "limit": bounded,
            "session_filter": str(session_id_hash or ""),
        }
        with self._session() as session:
            rows = session.execute_read(
                lambda tx: list(tx.run(_QUERY_EVENTS, payload))
            )
        return tuple(
            _event_candidate(_field(row, "event", row))
            for row in rows
            if isinstance(_field(row, "event", row), Mapping)
        )
