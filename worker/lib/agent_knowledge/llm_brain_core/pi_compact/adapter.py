"""Read adapter exposing promoted Pi facts through GraphMemoryAdapter types.

A Neo4j candidate is never public on its own: every candidate's supports are
verified against PG in one batch call. Unverified, disputed, or evidence-free
candidates are dropped; registry or verification failure exposes no graph rows.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import replace
from typing import Any

from .._util import ensure_public_safe, hash_payload, require_non_empty, require_sha256
from ..context_builder import project_from_brain_id
from ..graph import UpsertEpisodeResult
from ..models import GraphMemoryResult, OntologyEpisode
from ..runtime_graph import normalize_pi_read_allowlist
from .neo4j_store import PiEventCandidate, PiFactCandidate, PiNeo4jStore


class PiVerificationError(RuntimeError):
    """Pi read authority is unavailable; no graph result may be exposed."""

    def __init__(self, message: str, *, reason: str = "") -> None:
        super().__init__(message)
        self.reason = str(reason or "")


# Distinguishable availability reason codes for the version registry lane.
# ``registry_schema_missing`` means the isolation DDL was never applied (schema
# migration needed); ``project_not_registered`` means the table exists but this
# project has no row (registration or legacy migration needed). Both fail closed
# exactly as before; the codes only make the operator-facing state diagnosable.
PI_VERSION_AVAILABLE = "available"
PI_VERSION_SCHEMA_MISSING = "registry_schema_missing"
PI_VERSION_PROJECT_NOT_REGISTERED = "project_not_registered"
PI_VERSION_NOT_STABLE = "registry_not_stable"
PI_VERSION_UNAVAILABLE = "registry_unavailable"
_PI_SUPPORT_VERIFY_BATCH_SIZE = (65535 - 9) // 3
_PI_VERSION_REASONS = frozenset(
    {
        PI_VERSION_AVAILABLE,
        PI_VERSION_SCHEMA_MISSING,
        PI_VERSION_PROJECT_NOT_REGISTERED,
        PI_VERSION_NOT_STABLE,
        PI_VERSION_UNAVAILABLE,
    }
)


def probe_pi_version_state(pg: Any, project: str) -> str:
    """Classify registry availability with one read-only probe, never raising.

    The probe distinguishes a missing registry table (schema apply required)
    from a missing project row (legacy migration or registration required) and
    from a non-stable row. Any unexpected shape collapses to the indeterminate
    ``registry_unavailable`` so callers stay fail-closed. Stores that do not
    expose the first-party ``_scope`` connection surface (test fakes) cannot be
    probed and also yield ``registry_unavailable``.
    """

    scope = getattr(pg, "_scope", None)
    if not callable(scope):
        return PI_VERSION_UNAVAILABLE
    try:
        with scope(write=False) as db:
            with db.cursor() as cur:
                cur.execute("SELECT to_regclass(%s) AS reg", ("pi_project_version_registry",))
                marker = cur.fetchone()
                reg = marker.get("reg") if isinstance(marker, dict) else (marker[0] if marker else None)
                if reg is None:
                    return PI_VERSION_SCHEMA_MISSING
                cur.execute(
                    "SELECT transition_state FROM pi_project_version_registry WHERE project = %s",
                    (str(project or ""),),
                )
                row = cur.fetchone()
                if row is None:
                    return PI_VERSION_PROJECT_NOT_REGISTERED
                state = row.get("transition_state") if isinstance(row, dict) else row[0]
                if state == "stable":
                    return PI_VERSION_AVAILABLE
                return PI_VERSION_NOT_STABLE
    except Exception:
        return PI_VERSION_UNAVAILABLE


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
        read_allowlist: Iterable[str] | None = None,
    ) -> None:
        self._store = store
        self._pg = pg
        self._default_project = str(default_project or "")
        self._version_key = str(version_key or "")
        self._read_allowlist = normalize_pi_read_allowlist(read_allowlist)

    def _require_read_enabled(self, project: str) -> None:
        if not self._read_allowlist or project not in self._read_allowlist:
            raise PiVerificationError("pi project not enabled")

    def _project(self, brain_id: str) -> str:
        return require_non_empty(
            project_from_brain_id(str(brain_id or self._default_project or "")),
            "brain_id/project",
        )

    def _snapshot(self, project: str) -> tuple[str, int, int]:
        try:
            snapshot = self._pg.read_pi_version_snapshot(project)
        except Exception as exc:
            # Failure semantics are unchanged (fail closed); the probe only
            # attaches a distinguishable reason for operators and migration
            # tooling. The probe never raises and never leaks backend detail.
            raise PiVerificationError(
                "pi version registry unavailable",
                reason=probe_pi_version_state(self._pg, project),
            ) from exc
        if snapshot.project != project:
            raise PiVerificationError("pi version registry project mismatch")
        version = require_sha256(snapshot.active_version_key, "active_version_key")
        generation = snapshot.generation
        if type(generation) is not int or generation < 1:
            raise PiVerificationError("pi version registry generation invalid")
        epoch = snapshot.registry_epoch
        if type(epoch) is not int or epoch < 1:
            raise PiVerificationError("pi version registry epoch invalid")
        if self._version_key and self._version_key != version:
            raise PiVerificationError("pi active version mismatch")
        return version, generation, epoch

    def _check_snapshot(self, project: str, snapshot: tuple[str, int, int]) -> None:
        # Cross-store reads are not atomic. Discard the entire response if the
        # registered active version/generation changed, including empty results.
        if self._snapshot(project) != snapshot:
            raise PiVerificationError("pi version registry changed")

    @staticmethod
    def _validate_candidates(
        project: str, version: str, generation: int, candidates: Any, identity: str,
        session_id_hash: str = "",
    ) -> None:
        seen: set[str] = set()
        for candidate in candidates:
            if (
                candidate.project != project
                or getattr(candidate, "version_key", None) != version
                or getattr(candidate, "generation", None) != generation
                or (session_id_hash and candidate.session_id_hash != session_id_hash)
            ):
                raise PiVerificationError("pi candidate scope mismatch")
            logical_id = getattr(candidate, identity)
            if logical_id in seen:
                raise PiVerificationError("pi candidate identity ambiguous")
            seen.add(logical_id)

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
        self, project: str, candidates: list[PiFactCandidate], *,
        version_key: str, generation: int, session_id_hash: str = "",
    ) -> tuple[OntologyEpisode, ...]:
        usable = [candidate for candidate in candidates if candidate.evidence_refs]
        if not usable:
            return ()
        # PG verifies (window_id, operation_id, support_id), in that order.
        # A merged fact may carry supports from several operations; each
        # ref prefers its own support's window/operation when recorded.
        triples = [
            (
                getattr(ref, "window_id", "") or candidate.window_id,
                getattr(ref, "operation_id", "") or candidate.operation_id,
                ref.support_id,
            )
            for candidate in usable
            for ref in candidate.evidence_refs
        ]
        try:
            verified = self._pg.verify_fenced_pi_supports(
                project, triples, version_key=version_key, generation=generation,
                session_id_hash=session_id_hash or None,
            )
        except Exception as exc:
            raise PiVerificationError("pi support verification failed") from exc
        accepted: set[str] = set(verified or ())
        episodes: list[OntologyEpisode] = []
        for candidate in usable:
            if not all(ref.support_id in accepted for ref in candidate.evidence_refs):
                continue
            episodes.append(self._episode(candidate))
        return tuple(episodes)

    def _pending_disputed_support_ids(
        self, project: str, *, version_key: str, generation: int,
    ) -> set[str]:
        pending = getattr(self._pg, "pending_pi_dispute_actions", None)
        if not callable(pending):
            raise PiVerificationError("pi dispute provenance unavailable")
        try:
            rows = pending(project, version_key, generation)
        except Exception as exc:
            raise PiVerificationError("pi dispute provenance unavailable") from exc
        disputed: set[str] = set()
        for row in rows or ():
            try:
                support_ids = row[2]
            except (TypeError, IndexError) as exc:
                raise PiVerificationError("pi dispute provenance malformed") from exc
            disputed.update(str(item) for item in support_ids)
        return disputed

    @staticmethod
    def _drop_disputed_event_facts(
        candidate: PiEventCandidate, verified: set[str], disputed: set[str],
    ) -> PiEventCandidate:
        triples = tuple(tuple(item) for item in getattr(candidate, "support_triples", ()))
        expected = {item[2] for item in triples}
        missing = expected - verified
        if not missing:
            return candidate
        text_pairs = tuple(tuple(item) for item in getattr(candidate, "fact_text_by_id", ()))
        if text_pairs:
            if any(len(item) != 2 for item in text_pairs):
                raise PiVerificationError("pi timeline fact projection is inconsistent")
            text_by_fact = dict(text_pairs)
            if len(text_by_fact) != len(text_pairs) or set(text_by_fact) != set(candidate.fact_ids):
                raise PiVerificationError("pi timeline fact projection is inconsistent")
        else:
            if len(candidate.fact_ids) != len(candidate.fact_texts):
                raise PiVerificationError("pi timeline fact projection is inconsistent")
            text_by_fact = dict(zip(candidate.fact_ids, candidate.fact_texts))
        links = tuple(tuple(item) for item in getattr(candidate, "support_fact_ids", ()))
        if not links:
            raise PiVerificationError("pi timeline fact support association unavailable")
        fact_by_support: dict[str, str] = {}
        for item in links:
            if len(item) != 2:
                raise PiVerificationError("pi timeline fact support association malformed")
            support_id, fact_id = item
            if fact_id not in candidate.fact_ids or support_id not in expected:
                raise PiVerificationError("pi timeline fact support association mismatch")
            if fact_by_support.setdefault(support_id, fact_id) != fact_id:
                raise PiVerificationError("pi timeline fact support association ambiguous")
        if any(item[2] not in fact_by_support for item in triples):
            raise PiVerificationError("pi timeline fact support association unavailable")
        kept_indexes: list[int] = []
        for index, fact_id in enumerate(candidate.fact_ids):
            linked = [sid for sid, linked_fact in fact_by_support.items() if linked_fact == fact_id]
            if not linked:
                raise PiVerificationError("pi timeline fact provenance unavailable")
            if any(sid in verified for sid in linked):
                kept_indexes.append(index)
            elif not all(sid in disputed for sid in linked):
                raise PiVerificationError("pi timeline support verification failed")
        kept_fact_ids = tuple(candidate.fact_ids[index] for index in kept_indexes)
        kept_ids = set(kept_fact_ids)
        filtered = replace(
            candidate,
            fact_ids=kept_fact_ids,
            fact_texts=tuple(dict.fromkeys(text_by_fact[fact_id] for fact_id in kept_fact_ids if text_by_fact[fact_id])),
            fact_text_by_id=tuple((fact_id, text_by_fact[fact_id]) for fact_id in kept_fact_ids),
            support_triples=tuple(
                item for item in triples
                if item[2] in verified and fact_by_support[item[2]] in kept_ids
            ),
            support_fact_ids=tuple(
                item for item in links
                if item[0] in verified and item[1] in kept_ids
            ),
        )
        return filtered

    def _verified_events(
        self, project: str, candidates: Any, *, version_key: str, generation: int,
    ) -> tuple[OntologyEpisode, ...]:
        entries: list[tuple[Any, tuple[tuple[str, str, str], ...]]] = []
        grouped: dict[str, set[tuple[str, str, str]]] = {}
        for candidate in candidates:
            triples = tuple(tuple(item) for item in getattr(candidate, "support_triples", ()))
            if any(len(item) != 3 for item in triples):
                raise PiVerificationError("pi timeline support identity malformed")
            if (candidate.fact_ids or candidate.fact_texts) and (
                candidate.role not in ("prompt", "response") or not triples
            ):
                raise PiVerificationError("pi timeline fact provenance unavailable")
            entries.append((candidate, triples))
            if triples:
                grouped.setdefault(candidate.session_id_hash, set()).update(triples)

        verified_by_session: dict[str, set[str]] = {}
        for session_id_hash, session_triples in grouped.items():
            triples = tuple(sorted(session_triples))
            expected = {support_id for _, _, support_id in triples}
            verified: set[str] = set()
            for offset in range(0, len(triples), _PI_SUPPORT_VERIFY_BATCH_SIZE):
                verified.update(self._pg.verify_fenced_pi_supports(
                    project,
                    triples[offset:offset + _PI_SUPPORT_VERIFY_BATCH_SIZE],
                    version_key=version_key,
                    generation=generation,
                    session_id_hash=session_id_hash,
                ) or ())
            if verified - expected:
                raise PiVerificationError("pi timeline support verification failed")
            verified_by_session[session_id_hash] = verified

        disputed: set[str] | None = None
        episodes: list[OntologyEpisode] = []
        for candidate, triples in entries:
            if triples:
                expected = {support_id for _, _, support_id in triples}
                verified = verified_by_session.get(candidate.session_id_hash, set()) & expected
                missing = expected - verified
                if missing:
                    if disputed is None:
                        disputed = self._pending_disputed_support_ids(
                            project, version_key=version_key, generation=generation,
                        )
                    if missing - disputed:
                        raise PiVerificationError("pi timeline support verification failed")
                    candidate = self._drop_disputed_event_facts(candidate, verified, disputed)
            if candidate.role in {"prompt", "work", "response"}:
                episodes.append(self._event_episode(candidate))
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

    def projection_health(self, project: str) -> dict[str, Any]:
        """Explicit backend freshness signal for the read path.

        Pi reads never depend on the legacy memory-card projection outbox, and
        the Pi stage/promotion pipeline exposes no read-side freshness probe in
        this baseline. Returning no data is the honest answer: absent keys mean
        unknown, never borrowed outbox state or invented lag values.
        """
        return {}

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
        try:
            self._require_read_enabled(project)
            snapshot = self._snapshot(project)
            version, generation, _ = snapshot
            episodes: list[OntologyEpisode] = []
            if self._type_allowed(entity_types):
                bounded = max(1, min(int(limit), 100))
                requested = set(entity_types or ())
                scope: dict[str, Any] = {
                    "limit": bounded, "version_key": version, "generation": generation,
                }
                if session_id_hash:
                    scope["session_id_hash"] = session_id_hash
                if not requested or _FACT_ENTITY_TYPE in requested:
                    candidates = self._store.query_fact_candidates(
                        project, query, as_of=as_of,
                        include_historical=include_historical, **scope,
                    )
                    self._validate_candidates(
                        project, version, generation, candidates, "fact_id", session_id_hash,
                    )
                    episodes.extend(self._verified(
                        project, candidates, version_key=version, generation=generation,
                        session_id_hash=session_id_hash,
                    ))
                if not requested or _EVENT_ENTITY_TYPE in requested:
                    events = self._store.query_event_candidates(project, query, as_of=as_of, **scope)
                    self._validate_candidates(
                        project, version, generation, events, "event_id", session_id_hash,
                    )
                    episodes.extend(self._verified_events(
                        project, events, version_key=version, generation=generation,
                    ))
            self._check_snapshot(project, snapshot)
            return GraphMemoryResult(status="available", episodes=tuple(episodes), details=())
        except Exception:
            return GraphMemoryResult(status="error", episodes=(), details=("pi_unavailable",))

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
        try:
            self._require_read_enabled(project)
            snapshot = self._snapshot(project)
            version, generation, _ = snapshot
            wanted = [str(item) for item in episode_ids if str(item or "")]
            requested = set(entity_types or ())
            candidates: list[PiFactCandidate] = []
            by_id: dict[str, OntologyEpisode] = {}
            if self._type_allowed(entity_types):
                scope = {
                    "limit": max(1, min(len(wanted), 50)),
                    "version_key": version, "generation": generation,
                }
                for logical_id in dict.fromkeys(wanted):
                    if logical_id.startswith("pi_event:"):
                        if requested and _EVENT_ENTITY_TYPE not in requested:
                            continue
                        event_id = logical_id.removeprefix("pi_event:")
                        events = self._store.query_event_candidates(project, event_id, exact=True, **scope)
                        self._validate_candidates(project, version, generation, events, "event_id")
                        for episode in self._verified_events(
                            project, events, version_key=version, generation=generation,
                        ):
                            if episode.payload["event_id"] == event_id:
                                by_id[logical_id] = episode
                    elif not requested or _FACT_ENTITY_TYPE in requested:
                        facts = self._store.query_fact_candidates(
                            project, logical_id, as_of=as_of,
                            include_historical=include_historical, **scope,
                        )
                        self._validate_candidates(project, version, generation, facts, "fact_id")
                        candidates.extend(
                            candidate for candidate in facts if candidate.fact_id == logical_id
                        )
                verified = self._verified(
                    project, candidates, version_key=version, generation=generation,
                )
                by_id.update(
                    (str(episode.payload["fact_id"]), episode) for episode in verified
                )
            self._check_snapshot(project, snapshot)
            return tuple(by_id[logical_id] for logical_id in wanted if logical_id in by_id)
        except Exception as exc:
            # This API has no status field: an empty success would conceal an
            # unavailable registry or stale generation from metadata callers.
            raise PiVerificationError("pi graph unavailable") from exc

    def upsert_episode(self, episode: OntologyEpisode) -> UpsertEpisodeResult:
        # Pi graph is derived-only. Authority episodes belong to the user graph
        # and PG; writing one here would conflate derived facts with authority.
        return "failed"


__all__ = [
    "PiNeo4jGraphMemoryAdapter",
    "PiVerificationError",
]
