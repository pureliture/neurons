"""Read adapter exposing promoted Pi facts through GraphMemoryAdapter types.

A Neo4j candidate is never public on its own: every candidate's supports are
verified against PG in one batch call. Unverified, disputed, or evidence-free
candidates are dropped; a PG failure returns status=error with no graph rows.
"""

from __future__ import annotations

from typing import Any

from .._util import ensure_public_safe, hash_payload, require_non_empty
from ..context_builder import project_from_brain_id
from ..graph import UpsertEpisodeResult
from ..models import GraphMemoryResult, OntologyEpisode
from .neo4j_store import PiFactCandidate, PiNeo4jStore


class PiVerificationError(RuntimeError):
    """PG support verification failed; no Pi fact may be exposed."""


_FACT_ENTITY_TYPE = "PiFact"


class PiNeo4jGraphMemoryAdapter:
    def __init__(
        self,
        store: PiNeo4jStore,
        pg: Any,
        *,
        default_project: str = "",
    ) -> None:
        self._store = store
        self._pg = pg
        self._default_project = str(default_project or "")

    def _project(self, brain_id: str) -> str:
        return require_non_empty(
            project_from_brain_id(str(brain_id or self._default_project or "")),
            "brain_id/project",
        )

    @staticmethod
    def _episode(candidate: PiFactCandidate) -> OntologyEpisode:
        supports = [
            {
                "support_id": ref.support_id,
                "source_ordinal": ref.source_ordinal,
                "redacted_utf8_start": ref.redacted_utf8_start,
                "redacted_utf8_end": ref.redacted_utf8_end,
                "quote_sha256": ref.quote_sha256,
                "observed_at": ref.observed_at,
                "timestamp_quality": ref.timestamp_quality,
            }
            for ref in candidate.evidence_refs
        ]
        payload: dict[str, Any] = {
            "source": "session_graph",
            "authority_source": "derived_session_graph",
            "fact_id": candidate.fact_id,
            "window_id": candidate.window_id,
            "operation_id": candidate.operation_id,
            "fact_text": candidate.fact_text,
            "subject_key": candidate.subject_key,
            "slot_key": candidate.slot_key,
            "predicate": candidate.predicate,
            "object_value": candidate.object_value,
            "object_entity_key": candidate.object_entity_key,
            "asserted_at": candidate.asserted_at,
            "timestamp_quality": candidate.timestamp_quality,
            "currentness": candidate.currentness,
            "temporal_conflict": candidate.conflict,
            "supports": supports,
        }
        ensure_public_safe(payload, "PiFact.payload")
        digest = hash_payload(payload).split(":", 1)[1]
        timestamp = candidate.asserted_at
        return OntologyEpisode(
            episode_id="pi_fact:" + digest[:32],
            event_id="pi_event:" + digest[:24],
            idempotency_key="pi_idem:" + digest[:32],
            entity_type=_FACT_ENTITY_TYPE,
            natural_id="pi_subject:" + hash_payload(candidate.subject_key).split(":", 1)[1][:24],
            lifecycle_state="derived",
            currentness=candidate.currentness,
            source_event_ids=(),
            source_ref_ids=(),
            valid_from=timestamp,
            valid_to="",
            observed_at=timestamp,
            reference_time=timestamp,
            content_hash=hash_payload(payload),
            ontology_version="pi.v1",
            extractor_version="",
            payload=payload,
            relations=(),
        )

    def _verified(
        self, project: str, candidates: list[PiFactCandidate]
    ) -> tuple[OntologyEpisode, ...]:
        usable = [candidate for candidate in candidates if candidate.evidence_refs]
        if not usable:
            return ()
        # PG verifies (window_id, operation_id, support_id), in that order.
        triples = [
            (candidate.window_id, candidate.operation_id, ref.support_id)
            for candidate in usable
            for ref in candidate.evidence_refs
        ]
        try:
            verified = self._pg.verify_committed_pi_supports(project, triples)
        except Exception as exc:
            raise PiVerificationError("pi support verification failed") from exc
        accepted: set[str] = set(verified or ())
        episodes: list[OntologyEpisode] = []
        for candidate in usable:
            if not all(ref.support_id in accepted for ref in candidate.evidence_refs):
                continue
            episodes.append(self._episode(candidate))
        return tuple(episodes)

    @staticmethod
    def _type_allowed(entity_types: list[str] | None) -> bool:
        return not entity_types or _FACT_ENTITY_TYPE in set(entity_types)

    def search_context(
        self,
        *,
        brain_id: str,
        query: str,
        entity_types: list[str] | None = None,
        limit: int = 10,
        as_of: str | None = None,
        include_historical: bool = False,
    ) -> GraphMemoryResult:
        project = self._project(brain_id)
        if not self._type_allowed(entity_types):
            return GraphMemoryResult(status="available", episodes=(), details=())
        bounded = max(1, min(int(limit), 100))
        candidates = self._store.query_fact_candidates(
            project, query, as_of=as_of,
            include_historical=include_historical, limit=bounded,
        )
        try:
            episodes = self._verified(project, candidates)
        except PiVerificationError:
            return GraphMemoryResult(
                status="error", episodes=(), details=("pg_verification_failed",)
            )
        return GraphMemoryResult(status="available", episodes=episodes, details=())

    def get_episodes_by_ids(
        self,
        episode_ids: list[str] | tuple[str, ...],
        *,
        brain_id: str = "",
        entity_types: list[str] | None = None,
        as_of: str | None = None,
        include_historical: bool = False,
    ) -> tuple[OntologyEpisode, ...]:
        project = self._project(brain_id)
        if not self._type_allowed(entity_types):
            return ()
        wanted = [str(item) for item in episode_ids if str(item or "")]
        if not wanted:
            return ()
        seen: set[str] = set()
        candidates: list[GraphFactCandidate] = []
        for fact_id in wanted:
            for candidate in self._store.query_fact_candidates(
                project,
                fact_id,
                as_of=as_of,
                include_historical=include_historical,
                limit=max(1, min(len(wanted), 50)),
            ):
                if candidate.fact_id != fact_id or candidate.fact_id in seen:
                    continue
                seen.add(candidate.fact_id)
                candidates.append(candidate)
        try:
            verified = self._verified(project, candidates)
        except PiVerificationError:
            return ()
        by_id = {str(episode.payload.get("fact_id") or ""): episode for episode in verified}
        return tuple(by_id[fact_id] for fact_id in wanted if fact_id in by_id)

    def upsert_episode(self, episode: OntologyEpisode) -> UpsertEpisodeResult:
        # Pi graph is derived-only. Authority episodes belong to the user graph
        # and PG; writing one here would conflate derived facts with authority.
        return "failed"


__all__ = ["PiNeo4jGraphMemoryAdapter", "PiVerificationError"]
