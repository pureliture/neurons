"""Deterministic Neo4j authority-card graph adapter.

Stores canonical authority-card episodes and structured provenance without LLM
extraction or a Graphiti-level recall claim.
"""

from __future__ import annotations

import json
import re
import unicodedata
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from neo4j import GraphDatabase
from neo4j.exceptions import ConstraintError, Neo4jError, TransientError

from ._util import ensure_public_safe, hash_payload, require_sha256, short_hash, stable_json
from .graph import UpsertEpisodeResult
from .graph_scope import graph_group_id, graph_group_id_for_episode, graph_group_ids
from .hybrid_graph import METADATA_FIRST_HYBRID_GRAPH_SCHEMA
from .models import GraphMemoryResult, OntologyEpisode

DETERMINISTIC_GRAPH_SCHEMA_VERSION = "deterministic_neo4j_graph.v1"
DETERMINISTIC_READ_DETAIL = "deterministic_neo4j_lexical_only"

_EPISODE_LABEL = "LBrainGraphEpisode"
_CARD_LABEL = "LBrainAuthorityCard"
_REVISION_LABEL = "LBrainAuthorityRevision"
_SOURCE_REF_LABEL = "LBrainGraphSourceRef"
_SOURCE_EVENT_LABEL = "LBrainGraphSourceEvent"
_ENTITY_LABEL = "LBrainGraphEntity"
_STRUCTURED_REL = "LBRAIN_STRUCTURED_REL"

_SCHEMA_STATEMENTS = (
    f"""
    CREATE CONSTRAINT lbrain_graph_episode_identity IF NOT EXISTS
    FOR (e:{_EPISODE_LABEL}) REQUIRE (e.group_id, e.episode_id) IS UNIQUE
    """,
    f"""
    CREATE CONSTRAINT lbrain_authority_card_identity IF NOT EXISTS
    FOR (c:{_CARD_LABEL}) REQUIRE (c.group_id, c.authority_memory_id) IS UNIQUE
    """,
    f"""
    CREATE CONSTRAINT lbrain_authority_revision_identity IF NOT EXISTS
    FOR (r:{_REVISION_LABEL}) REQUIRE (r.group_id, r.authority_memory_id, r.content_hash) IS UNIQUE
    """,
    f"""
    CREATE CONSTRAINT lbrain_source_ref_identity IF NOT EXISTS
    FOR (s:{_SOURCE_REF_LABEL}) REQUIRE (s.group_id, s.source_ref_id) IS UNIQUE
    """,
    f"""
    CREATE CONSTRAINT lbrain_source_event_identity IF NOT EXISTS
    FOR (s:{_SOURCE_EVENT_LABEL}) REQUIRE (s.group_id, s.source_event_id) IS UNIQUE
    """,
    f"""
    CREATE CONSTRAINT lbrain_graph_entity_identity IF NOT EXISTS
    FOR (e:{_ENTITY_LABEL}) REQUIRE (e.group_id, e.entity_type, e.canonical_key) IS UNIQUE
    """,
)

_MATCH_EPISODE = f"""
MATCH (e:{_EPISODE_LABEL} {{group_id: $group_id, episode_id: $episode_id}})
RETURN e.content_json AS content_json
"""

_AUTHORITY_CARDS_BY_MEMORY_IDS = f"""
MATCH (c:{_CARD_LABEL} {{group_id: $group_id}})
WHERE c.authority_memory_id IN $memory_ids
RETURN c.authority_memory_id AS authority_memory_id
"""

_MERGE_EPISODE = f"""
MERGE (e:{_EPISODE_LABEL} {{group_id: $group_id, episode_id: $episode_id}})
ON CREATE SET e.content_json = $content_json,
              e.content_hash = $content_hash,
              e.idempotency_key = $idempotency_key,
              e.event_id = $event_id,
              e.entity_type = $entity_type,
              e.natural_id = $natural_id,
              e.lifecycle_state = $lifecycle_state,
              e.currentness = $currentness,
              e.valid_from = $valid_from,
              e.valid_to = $valid_to,
              e.observed_at = $observed_at,
              e.reference_time = $reference_time,
              e.ontology_version = $ontology_version,
              e.extractor_version = $extractor_version,
              e.project = $project,
              e.brain_id = $brain_id,
              e.card_type = $card_type,
              e.authority_memory_id = $authority_memory_id,
              e.authority_content_hash = $authority_content_hash,
              e.session_id_hash = $session_id_hash,
              e.search_text = $search_text,
              e.writer_schema_version = $writer_schema_version
RETURN e.content_json AS content_json
"""

_MERGE_AUTHORITY = f"""
MERGE (c:{_CARD_LABEL} {{group_id: $group_id, authority_memory_id: $authority_memory_id}})
ON CREATE SET c.project = $project,
              c.card_type = $card_type,
              c.writer_schema_version = $writer_schema_version
MERGE (r:{_REVISION_LABEL} {{
    group_id: $group_id,
    authority_memory_id: $authority_memory_id,
    content_hash: $authority_content_hash
}})
ON CREATE SET r.project = $project,
              r.card_type = $card_type,
              r.writer_schema_version = $writer_schema_version
WITH c, r
MATCH (e:{_EPISODE_LABEL} {{group_id: $group_id, episode_id: $episode_id}})
MERGE (e)-[describes:LBRAIN_DESCRIBES_REVISION]->(r)
SET describes.group_id = $group_id,
    describes.writer_schema_version = $writer_schema_version
MERGE (r)-[of:LBRAIN_REVISION_OF]->(c)
SET of.group_id = $group_id,
    of.writer_schema_version = $writer_schema_version
"""

_MERGE_SOURCE_REF = f"""
MERGE (s:{_SOURCE_REF_LABEL} {{group_id: $group_id, source_ref_id: $source_ref_id}})
ON CREATE SET s.project = $project,
              s.writer_schema_version = $writer_schema_version
WITH s
MATCH (e:{_EPISODE_LABEL} {{group_id: $group_id, episode_id: $episode_id}})
MERGE (e)-[rel:LBRAIN_HAS_SOURCE_REF]->(s)
SET rel.group_id = $group_id,
    rel.writer_schema_version = $writer_schema_version
"""

_MERGE_SOURCE_EVENT = f"""
MERGE (s:{_SOURCE_EVENT_LABEL} {{group_id: $group_id, source_event_id: $source_event_id}})
ON CREATE SET s.project = $project,
              s.writer_schema_version = $writer_schema_version
WITH s
MATCH (e:{_EPISODE_LABEL} {{group_id: $group_id, episode_id: $episode_id}})
MERGE (e)-[rel:LBRAIN_DERIVED_FROM_EVENT]->(s)
SET rel.group_id = $group_id,
    rel.writer_schema_version = $writer_schema_version
"""

_MERGE_STRUCTURED_RELATION = f"""
MERGE (a:{_ENTITY_LABEL} {{
    group_id: $group_id,
    entity_type: $source_entity_type,
    canonical_key: $source_canonical_key
}})
ON CREATE SET a.writer_schema_version = $writer_schema_version
MERGE (b:{_ENTITY_LABEL} {{
    group_id: $group_id,
    entity_type: $target_entity_type,
    canonical_key: $target_canonical_key
}})
ON CREATE SET b.writer_schema_version = $writer_schema_version
WITH a, b
MERGE (a)-[r:{_STRUCTURED_REL} {{group_id: $group_id, relation_key: $relation_key}}]->(b)
SET r.relation_type = $relation_type,
    r.fact = $fact,
    r.writer_schema_version = $writer_schema_version,
    r.episode_ids = CASE
        WHEN $episode_id IN coalesce(r.episode_ids, []) THEN r.episode_ids
        ELSE coalesce(r.episode_ids, []) + [$episode_id]
    END
"""

_SEARCH_EPISODES = f"""
MATCH (e:{_EPISODE_LABEL})
WHERE e.group_id IN $group_ids
  AND ($entity_types_empty OR e.entity_type IN $entity_types)
  AND ($terms_empty OR any(term IN $terms WHERE e.search_text CONTAINS term))
  AND ($session_id_hash = '' OR e.session_id_hash = $session_id_hash)
  AND ($include_historical OR e.currentness IN $allowed_currentness)
  AND (NOT $has_cursor OR coalesce(e.observed_at, '') < $cursor_observed_at OR (coalesce(e.observed_at, '') = $cursor_observed_at AND e.episode_id < $cursor_episode_id))
RETURN e.content_json AS content_json, coalesce(e.observed_at, '') AS observed_at, e.episode_id AS episode_id
ORDER BY coalesce(e.observed_at, '') DESC, e.episode_id DESC
LIMIT $candidate_limit
"""

_EPISODES_BY_IDS = f"""
MATCH (e:{_EPISODE_LABEL})
WHERE e.group_id IN $group_ids AND e.episode_id IN $episode_ids
RETURN e.content_json AS content_json
"""

_LEGACY_SEARCH_EPISODES = """
MATCH (e:Episodic)
WHERE e.group_id IN $group_ids
  AND size(coalesce(e.content, '')) <= $max_content_chars
  AND (NOT $has_cursor OR coalesce(e.valid_at, '') < $cursor_observed_at OR (coalesce(e.valid_at, '') = $cursor_observed_at AND e.uuid < $cursor_episode_id))
RETURN e.content AS content_json, coalesce(e.valid_at, '') AS valid_at, e.uuid AS uuid
ORDER BY coalesce(e.valid_at, '') DESC, e.uuid DESC
LIMIT $candidate_limit
"""

_LEGACY_EPISODES_BY_IDS = """
MATCH (e:Episodic)
WHERE e.group_id IN $group_ids AND e.uuid IN $episode_ids
  AND size(coalesce(e.content, '')) <= $max_content_chars
RETURN e.content AS content_json
"""

_TERM_RE = re.compile(r"[^a-zA-Z0-9_가-힣]+")
_ALLOWED_RELATION_KEYS = frozenset(
    {"source", "target", "type", "fact", "source_type", "target_type"}
)


class DeterministicNeo4jGraphError(RuntimeError):
    """Backend or stored-graph failure with a static public-safe reason."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


class AuthorityEpisodeRejected(ValueError):
    """Input is outside the verified authority-card projection contract."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


class DeterministicNeo4jGraphConflictError(DeterministicNeo4jGraphError):
    """A deterministic identity already exists with different canonical content."""


@dataclass(frozen=True)
class DeterministicNeo4jConfig:
    uri: str
    user: str = "neo4j"
    password: str = field(default="", repr=False)
    database: str = ""
    auth_disabled: bool = False
    default_group_id: str = ""


@dataclass(frozen=True)
class _ValidatedRelation:
    source_canonical_key: str
    target_canonical_key: str
    source_entity_type: str
    target_entity_type: str
    relation_type: str
    fact: str
    relation_key: str


@dataclass(frozen=True)
class _ValidatedEpisode:
    group_id: str
    project: str
    brain_id: str
    card_type: str
    authority_memory_id: str
    authority_content_hash: str
    session_id_hash: str
    content_json: str
    search_text: str
    source_ref_ids: tuple[str, ...]
    source_event_ids: tuple[str, ...]
    relations: tuple[_ValidatedRelation, ...]


class DeterministicNeo4jGraphMemoryAdapter:
    """GraphMemoryAdapter backed only by deterministic Neo4j MERGE operations."""

    def __init__(
        self,
        *,
        driver: Any = None,
        uri: str = "",
        user: str = "neo4j",
        password: str = "",
        database: str = "",
        auth_disabled: bool = False,
        default_group_id: str = "",
    ) -> None:
        if driver is None:
            if not str(uri or "").strip():
                raise ValueError("neo4j uri is required")
            auth = None if auth_disabled else (user, password)
            driver = GraphDatabase.driver(uri, auth=auth)
        self._driver = driver
        self._database = str(database or "")
        self._default_group_id = str(default_group_id or "")
        self._schema_ready = False
        # This lane never runs the entity-extraction pass. The projection state
        # classifier must keep it at episodic level.
        self._extract_entities = False

    @classmethod
    def from_config(cls, config: DeterministicNeo4jConfig) -> "DeterministicNeo4jGraphMemoryAdapter":
        return cls(
            uri=config.uri,
            user=config.user,
            password=config.password,
            database=config.database,
            auth_disabled=config.auth_disabled,
            default_group_id=config.default_group_id,
        )

    def close(self) -> None:
        close = getattr(self._driver, "close", None)
        if callable(close):
            close()

    def probe_connectivity(self) -> None:
        verify = getattr(self._driver, "verify_connectivity", None)
        if callable(verify):
            verify()
            return
        with self._session() as session:
            session.execute_read(lambda tx: tx.run("RETURN 1 AS ok").single())

    def authority_memory_ids_present(
        self,
        memory_ids: list[str] | tuple[str, ...],
        *,
        brain_id: str,
    ) -> frozenset[str]:
        wanted = list(dict.fromkeys(str(item) for item in memory_ids if str(item or "")))
        if not wanted:
            return frozenset()
        if len(wanted) > 2000:
            raise ValueError("authority memory id batch exceeds bound")
        group_id = graph_group_id(brain_id)
        if not group_id:
            raise DeterministicNeo4jGraphError("deterministic_neo4j_read_failed")
        try:
            rows = self._read_rows(
                _AUTHORITY_CARDS_BY_MEMORY_IDS,
                {"group_id": group_id, "memory_ids": wanted},
            )
        except Exception:
            raise DeterministicNeo4jGraphError("deterministic_neo4j_read_failed") from None
        return frozenset(
            str(row.get("authority_memory_id") or "")
            for row in rows
            if str(row.get("authority_memory_id") or "")
        )

    def upsert_episode(self, episode: OntologyEpisode) -> UpsertEpisodeResult:
        validated = _validate_authority_episode(episode, self._default_group_id)
        params = _episode_params(episode, validated)
        try:
            self._ensure_schema()
        except Exception:
            raise DeterministicNeo4jGraphError("deterministic_neo4j_write_failed") from None
        for attempt in (0, 1):
            try:
                with self._session() as session:
                    created = session.execute_write(
                        lambda tx: self._upsert_tx(tx, episode, validated, params)
                    )
                return "inserted" if created else "duplicate"
            except DeterministicNeo4jGraphConflictError:
                raise
            except Exception as exc:
                if attempt == 0 and _retryable_neo4j_error(exc):
                    continue
                raise DeterministicNeo4jGraphError("deterministic_neo4j_write_failed") from None
        raise DeterministicNeo4jGraphError("deterministic_neo4j_write_failed")

    def search_context(
        self,
        *,
        brain_id: str,
        query: str,
        entity_types: list[str] | None = None,
        limit: int = 10,
        as_of: str | None = None,
        include_historical: bool = False,
        session_id_hash: str = "",
    ) -> GraphMemoryResult:
        try:
            bounded = max(1, min(int(limit), 100))
            group_ids = self._read_group_ids(brain_id)
            types = [str(item) for item in (entity_types or []) if str(item or "")]
            terms = _terms(query)
            session_scope = str(session_id_hash or "")
            instant = _parse_instant(as_of) if as_of else None
            allowed_currentness = (
                ("current", "conflicted", "superseded")
                if instant is not None
                else ("current", "conflicted")
            )
            candidate_limit = max(200, bounded * 10)
            read_params = {
                "group_ids": list(group_ids),
                "entity_types": types,
                "entity_types_empty": not types,
                "terms": terms,
                "terms_empty": not terms,
                "session_id_hash": session_scope,
                "include_historical": bool(include_historical),
                "allowed_currentness": list(allowed_currentness),
                "candidate_limit": candidate_limit,
                "max_content_chars": 65536,
            }
            new_episodes, _new_episode_rows_seen = self._search_candidate_episodes(
                _SEARCH_EPISODES,
                read_params,
                sort_field="observed_at",
                id_field="episode_id",
                strict=True,
                types=types,
                terms=terms,
                session_id_hash=session_scope,
                instant=instant,
                include_historical=include_historical,
                allowed_currentness=allowed_currentness,
            )
            legacy_episodes, legacy_episode_rows_seen = self._search_candidate_episodes(
                _LEGACY_SEARCH_EPISODES,
                read_params,
                sort_field="valid_at",
                id_field="uuid",
                strict=False,
                types=types,
                terms=terms,
                session_id_hash=session_scope,
                instant=instant,
                include_historical=include_historical,
                allowed_currentness=allowed_currentness,
            )
            by_id: dict[str, OntologyEpisode] = {}
            for episode in legacy_episodes:
                by_id.setdefault(episode.episode_id, episode)
            for episode in new_episodes:
                by_id[episode.episode_id] = episode
            valid = list(by_id.values())
            if types:
                valid = [episode for episode in valid if episode.entity_type in types]
            if terms:
                valid = [
                    episode
                    for episode in valid
                    if any(term in episode.search_text() for term in terms)
                ]
            if session_scope:
                valid = [
                    episode
                    for episode in valid
                    if _episode_session_id_hash(episode) == session_scope
                ]
            if instant is not None:
                valid = [episode for episode in valid if _valid_at(episode, instant)]
            if not include_historical:
                valid = [
                    episode
                    for episode in valid
                    if episode.currentness in allowed_currentness
                ]
            valid.sort(key=lambda item: _read_sort_key(item, terms), reverse=True)
            details = (DETERMINISTIC_READ_DETAIL,)
            if legacy_episode_rows_seen:
                details += ("legacy_episodic_read",)
            return GraphMemoryResult(
                status="available",
                episodes=tuple(valid[:bounded]),
                details=details,
            )
        except Exception:
            return GraphMemoryResult(
                status="error",
                episodes=(),
                details=("deterministic_neo4j_read_failed",),
            )

    def _search_candidate_episodes(
        self,
        cypher: str,
        read_params: dict[str, Any],
        *,
        sort_field: str,
        id_field: str,
        strict: bool,
        types: list[str],
        terms: list[str],
        session_id_hash: str,
        instant: datetime | None,
        include_historical: bool,
        allowed_currentness: tuple[str, ...],
    ) -> tuple[list[OntologyEpisode], bool]:
        candidate_limit = int(read_params["candidate_limit"])
        episodes: list[OntologyEpisode] = []
        episode_rows_seen = False
        cursor_observed_at = ""
        cursor_episode_id = ""
        has_cursor = False
        for _page in range(50):
            page_params = dict(read_params)
            page_params.update(
                {
                    "has_cursor": has_cursor,
                    "cursor_observed_at": cursor_observed_at,
                    "cursor_episode_id": cursor_episode_id,
                }
            )
            page_rows = self._read_rows(cypher, page_params)
            for row in page_rows:
                episode = _episode_from_json(row.get("content_json"))
                if episode is None:
                    if strict:
                        raise DeterministicNeo4jGraphError("deterministic_neo4j_stored_episode_invalid")
                    continue
                episode_rows_seen = True
                if _episode_matches_read_scope(
                    episode,
                    types=types,
                    terms=terms,
                    session_id_hash=session_id_hash,
                    instant=instant,
                    include_historical=include_historical,
                    allowed_currentness=allowed_currentness,
                ):
                    episodes.append(episode)
            if len(episodes) >= candidate_limit or len(page_rows) < candidate_limit:
                break
            last = page_rows[-1]
            next_observed_at = str(last.get(sort_field) or "")
            next_episode_id = str(last.get(id_field) or "")
            if not next_episode_id or (
                next_observed_at == cursor_observed_at
                and next_episode_id == cursor_episode_id
            ):
                break
            cursor_observed_at = next_observed_at
            cursor_episode_id = next_episode_id
            has_cursor = True
        return episodes, episode_rows_seen

    def get_episodes_by_ids(
        self,
        episode_ids: list[str] | tuple[str, ...],
        *,
        brain_id: str = "",
        entity_types: list[str] | None = None,
    ) -> tuple[OntologyEpisode, ...]:
        wanted = list(dict.fromkeys(str(item) for item in episode_ids if str(item or "")))
        if not wanted:
            return ()
        try:
            group_ids = self._read_group_ids(brain_id)
            params = {"group_ids": list(group_ids), "episode_ids": wanted, "max_content_chars": 65536}
            rows = self._read_rows(_EPISODES_BY_IDS, params)
            legacy_rows = self._read_rows(_LEGACY_EPISODES_BY_IDS, params)
            by_id: dict[str, OntologyEpisode] = {}
            for row in legacy_rows:
                episode = _episode_from_json(row.get("content_json"))
                if episode is not None:
                    by_id.setdefault(episode.episode_id, episode)
            for row in rows:
                episode = _episode_from_json(row.get("content_json"))
                if episode is None:
                    raise DeterministicNeo4jGraphError("deterministic_neo4j_stored_episode_invalid")
                by_id[episode.episode_id] = episode
            requested = set(entity_types or ())
            if requested:
                by_id = {
                    episode_id: episode
                    for episode_id, episode in by_id.items()
                    if episode.entity_type in requested
                }
            return tuple(by_id[item] for item in wanted if item in by_id)
        except DeterministicNeo4jGraphError:
            raise
        except Exception:
            raise DeterministicNeo4jGraphError("deterministic_neo4j_read_failed") from None

    def _upsert_tx(
        self,
        tx: Any,
        episode: OntologyEpisode,
        validated: _ValidatedEpisode,
        params: dict[str, Any],
    ) -> bool:
        prior = tx.run(
            _MATCH_EPISODE,
            {"group_id": validated.group_id, "episode_id": episode.episode_id},
        ).single()
        created = prior is None
        merged = tx.run(_MERGE_EPISODE, params).single()
        if merged is None or str(merged.get("content_json") or "") != validated.content_json:
            raise DeterministicNeo4jGraphConflictError("deterministic_neo4j_identity_conflict")
        tx.run(_MERGE_AUTHORITY, params).consume()
        for source_ref_id in validated.source_ref_ids:
            tx.run(
                _MERGE_SOURCE_REF,
                {**params, "source_ref_id": source_ref_id},
            ).consume()
        for source_event_id in validated.source_event_ids:
            tx.run(
                _MERGE_SOURCE_EVENT,
                {**params, "source_event_id": source_event_id},
            ).consume()
        for relation in validated.relations:
            tx.run(
                _MERGE_STRUCTURED_RELATION,
                {
                    **params,
                    "source_canonical_key": relation.source_canonical_key,
                    "target_canonical_key": relation.target_canonical_key,
                    "source_entity_type": relation.source_entity_type,
                    "target_entity_type": relation.target_entity_type,
                    "relation_type": relation.relation_type,
                    "fact": relation.fact,
                    "relation_key": relation.relation_key,
                },
            ).consume()
        return created

    def _read_rows(self, cypher: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        with self._session() as session:
            return list(session.execute_read(lambda tx: list(tx.run(cypher, params))))

    def _read_group_ids(self, brain_id: str) -> tuple[str, ...]:
        scope = str(brain_id or self._default_group_id or "")
        group_ids = graph_group_ids(scope)
        if not group_ids:
            raise DeterministicNeo4jGraphError("deterministic_neo4j_scope_missing")
        return group_ids

    def _session(self) -> Any:
        if self._database:
            return self._driver.session(database=self._database)
        return self._driver.session()

    def _ensure_schema(self) -> None:
        if self._schema_ready:
            return
        with self._session() as session:
            run = getattr(session, "run", None)
            if not callable(run):
                raise DeterministicNeo4jGraphError("deterministic_neo4j_schema_unavailable")
            for statement in _SCHEMA_STATEMENTS:
                run(statement).consume()
        self._schema_ready = True


def _retryable_neo4j_error(exc: Exception) -> bool:
    if isinstance(exc, (ConstraintError, TransientError)):
        return True
    if not isinstance(exc, Neo4jError):
        return False
    code = str(getattr(exc, "code", "") or "")
    return "TransientError" in code or "Constraint" in code


def _validate_authority_episode(
    episode: OntologyEpisode,
    default_group_id: str,
) -> _ValidatedEpisode:
    if not isinstance(episode, OntologyEpisode):
        raise AuthorityEpisodeRejected("authority_episode_type_unsupported")
    metadata_first = episode.payload.get("metadata_first") is True
    if metadata_first:
        _validate_metadata_first_integrity(episode)
    else:
        expected_hash = hash_payload(
            {
                "entity_type": episode.entity_type,
                "natural_id": episode.natural_id,
                "payload": episode.payload,
                "currentness": episode.currentness,
                "relations": list(episode.relations),
            }
        )
        if episode.content_hash != expected_hash:
            raise AuthorityEpisodeRejected("authority_episode_revision_integrity_mismatch")
    if episode.idempotency_key != f"ontology-episode:{short_hash([episode.natural_id, episode.content_hash])}":
        raise AuthorityEpisodeRejected("authority_episode_identity_mismatch")
    expected_episode_id = (
        "episode:"
        + short_hash([episode.event_id, episode.natural_id, episode.content_hash])
    )
    if episode.episode_id != expected_episode_id:
        raise AuthorityEpisodeRejected("authority_episode_identity_mismatch")

    payload = episode.payload
    project = _required_text(payload.get("project"), "authority_project_missing", 120)
    brain_id = _required_text(payload.get("brain_id"), "authority_brain_scope_missing", 200)
    if brain_id != f"/project/{project}":
        raise AuthorityEpisodeRejected("authority_project_scope_mismatch")
    card_type = _required_text(payload.get("card_type"), "authority_card_type_missing", 80)
    memory_id = _required_text(
        payload.get("authority_memory_id"),
        "authority_memory_id_missing",
        240,
    )
    if payload.get("memory_id") and str(payload.get("memory_id")) != memory_id:
        raise AuthorityEpisodeRejected("authority_memory_id_mismatch")
    try:
        authority_hash = require_sha256(
            str(payload.get("content_hash") or ""),
            "authority content_hash",
        )
    except ValueError:
        raise AuthorityEpisodeRejected("authority_content_hash_invalid") from None
    try:
        ensure_public_safe(episode.to_dict(), "deterministic graph episode")
    except ValueError:
        raise AuthorityEpisodeRejected("authority_episode_not_public_safe") from None
    if not episode.lifecycle_state or not episode.currentness:
        raise AuthorityEpisodeRejected("authority_lifecycle_state_missing")
    group_id = graph_group_id_for_episode(episode, default_group_id)
    if not group_id:
        raise AuthorityEpisodeRejected("authority_brain_scope_missing")
    source_ref_ids = tuple(
        _required_text(item, "authority_source_ref_invalid", 240)
        for item in episode.source_ref_ids
    )
    source_event_ids = tuple(
        _required_text(item, "authority_source_event_invalid", 240)
        for item in episode.source_event_ids
    )
    if metadata_first:
        _validate_metadata_first_relations(episode.relations)
        relations = ()
    else:
        relations = tuple(_validate_relation(item) for item in episode.relations)
    content_json = stable_json(episode.to_dict())
    return _ValidatedEpisode(
        group_id=group_id,
        project=project,
        brain_id=brain_id,
        card_type=card_type,
        authority_memory_id=memory_id,
        authority_content_hash=authority_hash,
        session_id_hash=_episode_session_id_hash(episode),
        content_json=content_json,
        search_text=episode.search_text(),
        source_ref_ids=source_ref_ids,
        source_event_ids=source_event_ids,
        relations=relations,
    )


def _episode_params(episode: OntologyEpisode, validated: _ValidatedEpisode) -> dict[str, Any]:
    return {
        "group_id": validated.group_id,
        "episode_id": episode.episode_id,
        "content_json": validated.content_json,
        "content_hash": episode.content_hash,
        "idempotency_key": episode.idempotency_key,
        "event_id": episode.event_id,
        "entity_type": episode.entity_type,
        "natural_id": episode.natural_id,
        "lifecycle_state": episode.lifecycle_state,
        "currentness": episode.currentness,
        "valid_from": episode.valid_from,
        "valid_to": episode.valid_to,
        "observed_at": episode.observed_at,
        "reference_time": episode.reference_time,
        "ontology_version": episode.ontology_version,
        "extractor_version": episode.extractor_version,
        "project": validated.project,
        "brain_id": validated.brain_id,
        "card_type": validated.card_type,
        "authority_memory_id": validated.authority_memory_id,
        "authority_content_hash": validated.authority_content_hash,
        "session_id_hash": validated.session_id_hash,
        "search_text": validated.search_text,
        "writer_schema_version": DETERMINISTIC_GRAPH_SCHEMA_VERSION,
    }


def _validate_metadata_first_integrity(episode: OntologyEpisode) -> None:
    payload = episode.payload
    mismatch = "authority_episode_revision_integrity_mismatch"
    if payload.get("metadata_schema_version") != METADATA_FIRST_HYBRID_GRAPH_SCHEMA:
        raise AuthorityEpisodeRejected(mismatch)
    try:
        require_sha256(episode.content_hash, "episode content_hash")
        require_sha256(str(payload.get("source_payload_hash") or ""), "source_payload_hash")
        require_sha256(str(payload.get("source_text_hash") or ""), "source_text_hash")
    except ValueError:
        raise AuthorityEpisodeRejected(mismatch) from None
    unsigned_payload = {
        key: value
        for key, value in payload.items()
        if key != "graph_payload_hash"
    }
    if hash_payload(unsigned_payload) != payload.get("graph_payload_hash"):
        raise AuthorityEpisodeRejected(mismatch)


def _validate_metadata_first_relations(relations: tuple[dict[str, Any], ...]) -> None:
    for item in relations:
        if not isinstance(item, dict):
            raise AuthorityEpisodeRejected("authority_relation_invalid")
        try:
            require_sha256(str(item.get("source_relation_hash") or ""), "source_relation_hash")
        except ValueError:
            raise AuthorityEpisodeRejected("authority_relation_invalid") from None


def _validate_relation(value: Any) -> _ValidatedRelation:
    if not isinstance(value, dict):
        raise AuthorityEpisodeRejected("authority_relation_invalid")
    unknown = set(value) - _ALLOWED_RELATION_KEYS
    if unknown:
        raise AuthorityEpisodeRejected("authority_relation_shape_unsupported")
    source = _normalized_entity_key(value.get("source"), "authority_relation_source_invalid")
    target = _normalized_entity_key(value.get("target"), "authority_relation_target_invalid")
    relation_type = _normalized_relation_type(value.get("type"))
    source_type = _normalized_entity_type(value.get("source_type") or "Entity")
    target_type = _normalized_entity_type(value.get("target_type") or "Entity")
    fact = str(value.get("fact") or "")
    material = {
        "source_type": source_type,
        "source_key": source,
        "target_type": target_type,
        "target_key": target,
        "relation_type": relation_type,
        "fact": fact,
    }
    return _ValidatedRelation(
        source_canonical_key=source,
        target_canonical_key=target,
        source_entity_type=source_type,
        target_entity_type=target_type,
        relation_type=relation_type,
        fact=fact,
        relation_key=hash_payload(material),
    )


def _required_text(value: Any, reason: str, max_chars: int) -> str:
    text = str(value or "").strip()
    if not text or len(text) > max_chars:
        raise AuthorityEpisodeRejected(reason)
    return text


def _normalized_entity_key(value: Any, reason: str) -> str:
    text = unicodedata.normalize("NFKC", str(value or "")).casefold()
    text = " ".join(text.split())
    if not text or len(text) > 512:
        raise AuthorityEpisodeRejected(reason)
    return text


def _normalized_entity_type(value: Any) -> str:
    text = " ".join(str(value or "").split())
    if not text or len(text) > 120:
        raise AuthorityEpisodeRejected("authority_relation_entity_type_invalid")
    return text


def _normalized_relation_type(value: Any) -> str:
    text = unicodedata.normalize("NFKC", str(value or "")).casefold()
    text = "_".join(text.split())
    if not text or len(text) > 120 or not re.fullmatch(r"[a-z0-9_:\-.]+", text):
        raise AuthorityEpisodeRejected("authority_relation_type_invalid")
    return text


def _episode_from_json(value: Any) -> OntologyEpisode | None:
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        parsed = json.loads(value)
    except json.JSONDecodeError:
        return None
    if not isinstance(parsed, dict):
        return None
    required = (
        "episode_id",
        "event_id",
        "idempotency_key",
        "entity_type",
        "natural_id",
        "lifecycle_state",
        "currentness",
        "content_hash",
    )
    if any(not parsed.get(field) for field in required):
        return None
    try:
        return OntologyEpisode(
            episode_id=str(parsed["episode_id"]),
            event_id=str(parsed["event_id"]),
            idempotency_key=str(parsed["idempotency_key"]),
            entity_type=str(parsed["entity_type"]),
            natural_id=str(parsed["natural_id"]),
            lifecycle_state=str(parsed["lifecycle_state"]),
            currentness=str(parsed["currentness"]),
            source_event_ids=tuple(parsed.get("source_event_ids") or ()),
            source_ref_ids=tuple(parsed.get("source_ref_ids") or ()),
            valid_from=str(parsed.get("valid_from") or ""),
            valid_to=str(parsed.get("valid_to") or ""),
            observed_at=str(parsed.get("observed_at") or ""),
            reference_time=str(parsed.get("reference_time") or ""),
            content_hash=str(parsed["content_hash"]),
            ontology_version=str(parsed.get("ontology_version") or "1.0.0"),
            extractor_version=str(parsed.get("extractor_version") or "0.1.0"),
            payload=dict(parsed.get("payload") or {}),
            relations=tuple(dict(item) for item in parsed.get("relations") or ()),
        )
    except Exception:
        return None


def _terms(value: Any) -> list[str]:
    return [term for term in _TERM_RE.split(str(value or "").lower()) if term]


def _episode_session_id_hash(episode: OntologyEpisode) -> str:
    typed = episode.payload.get("typed_payload")
    typed = typed if isinstance(typed, dict) else {}
    return str(episode.payload.get("session_id_hash") or typed.get("session_id_hash") or "")


def _episode_matches_read_scope(
    episode: OntologyEpisode,
    *,
    types: list[str],
    terms: list[str],
    session_id_hash: str,
    instant: datetime | None,
    include_historical: bool,
    allowed_currentness: tuple[str, ...],
) -> bool:
    if types and episode.entity_type not in types:
        return False
    if terms and not any(term in episode.search_text() for term in terms):
        return False
    if session_id_hash and _episode_session_id_hash(episode) != session_id_hash:
        return False
    if instant is not None and not _valid_at(episode, instant):
        return False
    return include_historical or episode.currentness in allowed_currentness


def _parse_instant(value: str) -> datetime:
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        raise DeterministicNeo4jGraphError("deterministic_neo4j_as_of_invalid") from None
    if parsed.tzinfo is None:
        raise DeterministicNeo4jGraphError("deterministic_neo4j_as_of_invalid")
    return parsed


def _instant_value(value: str) -> float:
    if not value:
        return 0.0
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return 0.0
    if parsed.tzinfo is None:
        return 0.0
    return parsed.timestamp()


def _valid_at(episode: OntologyEpisode, instant: datetime) -> bool:
    valid_from = _instant_value(episode.valid_from)
    valid_to = _instant_value(episode.valid_to)
    if episode.valid_from and not valid_from:
        return False
    if episode.valid_to and not valid_to:
        return False
    target = instant.timestamp()
    return (not valid_from or valid_from <= target) and (not valid_to or target < valid_to)


def _read_sort_key(episode: OntologyEpisode, terms: list[str]) -> tuple[int, float, str]:
    text = episode.search_text()
    score = sum(1 for term in terms if term in text)
    return (
        score,
        max(_instant_value(episode.observed_at), _instant_value(episode.reference_time)),
        episode.episode_id,
    )


__all__ = [
    "AuthorityEpisodeRejected",
    "DETERMINISTIC_GRAPH_SCHEMA_VERSION",
    "DETERMINISTIC_READ_DETAIL",
    "DeterministicNeo4jConfig",
    "DeterministicNeo4jGraphConflictError",
    "DeterministicNeo4jGraphError",
    "DeterministicNeo4jGraphMemoryAdapter",
]
