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
from .timeline import PiEventCandidate


class PiVerificationError(RuntimeError):
    """PG support verification failed; no Pi fact may be exposed."""


_FACT_ENTITY_TYPE = "PiFact"
_EVENT_ENTITY_TYPE = "PiTimelineEvent"
_ALLOWED_ENTITY_TYPES = frozenset({_FACT_ENTITY_TYPE, _EVENT_ENTITY_TYPE})


class PiNeo4jGraphMemoryAdapter:
    def __init__(
        self,
        store: PiNeo4jStore,
        pg: Any,
        *,
        default_project: str = "",
        version_key: str = "",
    ) -> None:
        self._store = store
        self._pg = pg
        self._default_project = str(default_project or "")
        self._version_key = str(version_key or "")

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
            "project": candidate.project,
            "session_id_hash": candidate.session_id_hash,
            "provider": candidate.provider,
            "source_hash": candidate.source_hash,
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
        return not entity_types or bool(_ALLOWED_ENTITY_TYPES & set(entity_types))

    @staticmethod
    def _event_episode(candidate: PiEventCandidate) -> OntologyEpisode:
        payload: dict[str, Any] = {
            "source": "session_graph",
            "authority_source": "derived_session_graph",
            "event_id": candidate.event_id,
            "project": candidate.project,
            "session_id_hash": candidate.session_id_hash,
            "provider": candidate.provider,
            "role": candidate.role,
            "ordinal": candidate.ordinal,
            "observed_at": candidate.observed_at or "",
            "timestamp_quality": candidate.timestamp_quality,
            "content_hash": candidate.content_hash,
            "work_kind": candidate.work_kind,
            "call_ref": candidate.call_ref,
            "tool_name": candidate.tool_name,
            "outcome": candidate.outcome,
            "command_summary": candidate.command_summary,
            "summary": candidate.summary,
            "fact_ids": list(candidate.fact_ids),
            "fact_texts": list(candidate.fact_texts),
        }
        ensure_public_safe(payload, "PiTimelineEvent.payload")
        digest = hash_payload(payload).split(":", 1)[1]
        timestamp = candidate.observed_at or ""
        return OntologyEpisode(
            episode_id="pi_timeline:" + digest[:32],
            event_id="pi_timeline_event:" + digest[:24],
            idempotency_key="pi_timeline_idem:" + digest[:32],
            entity_type=_EVENT_ENTITY_TYPE,
            natural_id="pi_session:"
            + hash_payload(candidate.session_id_hash).split(":", 1)[1][:24],
            lifecycle_state="derived",
            currentness="current",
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
        project = self._project(brain_id)
        if not self._type_allowed(entity_types):
            return GraphMemoryResult(status="available", episodes=(), details=())
        bounded = max(1, min(int(limit), 100))
        requested = set(entity_types or ())
        want_facts = not requested or _FACT_ENTITY_TYPE in requested
        want_events = not requested or _EVENT_ENTITY_TYPE in requested
        episodes: list[OntologyEpisode] = []
        fact_kwargs: dict[str, Any] = {
            "as_of": as_of,
            "include_historical": include_historical,
            "limit": bounded,
            "version_key": self._version_key,
        }
        event_kwargs: dict[str, Any] = {"limit": bounded}
        if session_id_hash:
            fact_kwargs["session_id_hash"] = session_id_hash
            event_kwargs["session_id_hash"] = session_id_hash
        if want_facts:
            candidates = self._store.query_fact_candidates(
                project, query, **fact_kwargs
            )
            try:
                episodes.extend(self._verified(project, candidates))
            except PiVerificationError:
                return GraphMemoryResult(
                    status="error", episodes=(), details=("pg_verification_failed",)
                )
            if want_events:
                episodes.extend(
                    self._event_episode(candidate)
                    for candidate in self._store.query_event_candidates(
                        project, query, **event_kwargs
                    )
                    if candidate.role in {"prompt", "work", "response"}
                )
        elif want_events:
            episodes.extend(
                self._event_episode(candidate)
                for candidate in self._store.query_event_candidates(
                    project, query, **event_kwargs
                )
                if candidate.role in {"prompt", "work", "response"}
            )
        return GraphMemoryResult(status="available", episodes=tuple(episodes), details=())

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
        event_wanted = [item for item in wanted if item.startswith("pi_event:")]
        fact_wanted = [item for item in wanted if item not in event_wanted]
        for fact_id in fact_wanted:
            for candidate in self._store.query_fact_candidates(
                project,
                fact_id,
                as_of=as_of,
                include_historical=include_historical,
                limit=max(1, min(len(wanted), 50)),
                version_key=self._version_key,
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
        wanted_events = {
            item.removeprefix("pi_event:"): item for item in event_wanted
        }
        for event_id in wanted_events:
            for candidate in self._store.query_event_candidates(
                project, event_id, limit=max(1, min(len(wanted), 50))
            ):
                if candidate.event_id != event_id:
                    continue
                episode = self._event_episode(candidate)
                by_id[wanted_events[event_id]] = episode
                break
        return tuple(by_id[fact_id] for fact_id in wanted if fact_id in by_id)

    def upsert_episode(self, episode: OntologyEpisode) -> UpsertEpisodeResult:
        # Pi graph is derived-only. Authority episodes belong to the user graph
        # and PG; writing one here would conflate derived facts with authority.
        return "failed"


__all__ = [
    "PiNeo4jGraphMemoryAdapter",
    "PiVerificationError",
]
