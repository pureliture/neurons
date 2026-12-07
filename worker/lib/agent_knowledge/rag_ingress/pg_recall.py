"""PG-backed brain.query recall.

By default, PG candidates remain joined to CouchDB projection receipts. During
the explicit migrated-reader cutover, ``PG_RECALL_DIRECT_MIGRATED=true`` serves
ready, integrity-valid PostgreSQL rows directly. No path falls back to an external vector service.
"""

from __future__ import annotations

import base64
import math
import re
from datetime import datetime, timedelta, timezone
from typing import Any, Callable

from ..postgres_store.pgvector_store import PgVectorStore
from ..llm_brain_core.temporal_envelope import build_temporal_envelope


def _session_temporal_block(
    *,
    observed_at: Any,
    recorded_at: Any,
    valid_from: Any = None,
    valid_to: Any = None,
    as_of: Any = None,
    currentness: str = "current",
    lifecycle_status: str = "accepted",
    projection_lag_seconds: float | int | None = None,
    **kwargs: Any,
) -> dict[str, Any]:
    """Build a public-safe 22-field Section 8 temporal block for one PG session chunk.

    Delegates to build_temporal_envelope to guarantee schema parity between card and chunk lanes.
    """
    return build_temporal_envelope(
        observed_at=observed_at,
        recorded_at=recorded_at,
        valid_from=valid_from,
        valid_to=valid_to,
        as_of=as_of,
        currentness=currentness,
        lifecycle_status=lifecycle_status,
        projection_lag_seconds=projection_lag_seconds,
        card_type="",
        **kwargs,
    )


def _age_summary(obs, age_seconds, confidence):
    if obs is None:
        return "나이 불명 (observed_at 없음)"
    if confidence == "anomalous":
        return "시간 이상 (미래 관측 시각)"
    if age_seconds is None:
        return "나이 불명"
    days = age_seconds // 86400
    if days >= 180:
        bucket = "historical"
    elif days >= 30:
        bucket = "old"
    elif days >= 7:
        bucket = "aging"
    elif days >= 1:
        bucket = "recent"
    else:
        bucket = "fresh"
    return f"관측 {days}일 전 · 현재 유효 · 신선도 미검증 ({bucket})"

from ..couchdb_source.document_model import sha256_hash
from .pg_backfill import validated_pg_embedding_profile
from .pg_embedding_privacy import assert_pg_embedding_egress_safe
from ..session_memory.brain_query import project_from_brain_id
from .authority_join import join_mirror_hits_to_authority
from .couchdb_authority import CouchDBProjectionStateAuthorityResolver


def _direct_migrated_reader_enabled(environ: Any) -> bool:
    return str(environ.get("PG_RECALL_DIRECT_MIGRATED") or "").strip().casefold() == "true"

_SYNTHETIC_CANARY_PROVIDER = "lbrain-temporal-canary"
_RECALL_LIMIT = 5
# Bounded direct-PG integrity validation: inspect at most 100 candidates plus
# one SQL sentinel. If that window cannot produce the requested result count,
# fail explicitly rather than treating truncation as an empty successful recall.
_RECALL_CANDIDATE_LIMIT = 100
_SEGMENT_DIVERSITY_ROUNDS = 5
_SEGMENT_CANDIDATE_SESSIONS = 20
_SEGMENT_TURN_RANGE = re.compile(r"^segment: \d+ turns (\d+)-(\d+)$", re.MULTILINE)

BrainQuerySearch = Callable[[str, str], list[dict[str, Any]]]


def _is_synthetic_canary_pg_row(provider: str) -> bool:
    """Keep additive projection canaries out of public PG recall lanes."""
    return provider.strip().casefold() == _SYNTHETIC_CANARY_PROVIDER


def build_pg_brain_query_search_from_env(environ: Any) -> BrainQuerySearch | None:
    """Build the PG recall callable from env, or None when not configured.

    Requires a ``NEURON_LBRAIN_PGVECTOR_DSN``/``LLM_BRAIN_PGVECTOR_DSN``/
    ``NEURON_LEDGER_PG_DSN``.  An absent DSN disables this optional lane. Once
    configured, construction errors are explicit redacted failures, never silent
    fallback.
    """

    dsn = (
        environ.get("NEURON_LBRAIN_PGVECTOR_DSN", "")
        or environ.get("LLM_BRAIN_PGVECTOR_DSN", "")
        or environ.get("NEURON_LEDGER_PG_DSN", "")
    )
    if not dsn:
        return None
    direct_migrated = _direct_migrated_reader_enabled(environ)
    representation = str(environ.get("SESSION_MEMORY_REPRESENTATION") or "session_v1")
    if representation not in {"session_v1", "segment_v1"}:
        raise RuntimeError("unsupported session-memory representation")
    try:
        segment_length_penalty = float(
            environ.get("SESSION_MEMORY_SEGMENT_LENGTH_PENALTY", "0.01")
        )
    except (TypeError, ValueError):
        raise RuntimeError("invalid session-memory segment length penalty") from None
    if not math.isfinite(segment_length_penalty) or segment_length_penalty < 0:
        raise RuntimeError("invalid session-memory segment length penalty")
    couch_store = None
    embed_provider = None
    try:
        if not direct_migrated:
            couch_url = str(environ.get("COUCHDB_URL") or "").strip()
            if not couch_url:
                raise RuntimeError("PG recall requires CouchDB authority")
            from ..couchdb_source.couchdb_http_store import CouchDBHttpSourceStore

            user = str(environ.get("COUCHDB_USER") or "")
            password = str(environ.get("COUCHDB_PASSWORD") or "")
            auth_header = (
                "Basic " + base64.b64encode(f"{user}:{password}".encode("utf-8")).decode("ascii")
                if user
                else ""
            )
            couch_store = CouchDBHttpSourceStore(
                base_url=couch_url,
                db=str(environ.get("COUCHDB_DB") or "transcript_source"),
                auth_header=auth_header,
            )
        from .embedding_provider import build_openai_embedding_provider

        pg_store = PgVectorStore(
            dsn=dsn,
            pgvector_version=environ.get("LLM_BRAIN_PGVECTOR_VERSION", "0.8.0"),
        )
        embed_provider = build_openai_embedding_provider(environ=environ)
        active_profile = validated_pg_embedding_profile(embed_provider)
        from ..model_connectors import LOCAL_EMBEDDING_PROFILE_ID

        if representation == "segment_v1" and (
            active_profile != LOCAL_EMBEDDING_PROFILE_ID or direct_migrated
        ):
            raise RuntimeError("segment_v1 recall requires authority-backed local PG")
        if active_profile == LOCAL_EMBEDDING_PROFILE_ID and hasattr(pg_store, "embedding_profile"):
            pg_store.embedding_profile = LOCAL_EMBEDDING_PROFILE_ID
    except Exception:
        closer = getattr(embed_provider, "close", None)
        if callable(closer):
            closer()
        raise RuntimeError("PG recall construction failed") from None

    def _search(
        query: str,
        brain_id: str,
        *,
        as_of: str | None = None,
        include_historical: bool = False,
        session_id_hash: str | None = None,
        **kwargs: Any,
    ) -> list[dict[str, Any]]:
        project = project_from_brain_id(brain_id)
        if project is None:
            raise RuntimeError("PG recall requires project scope")
        session_scope = str(session_id_hash or "")
        session_scope_kwargs = {"session_id_hash": session_scope} if session_scope else {}

        as_of_dt = None
        if as_of:
            from ..llm_brain_core.temporal_envelope import _parse_instant, CLOCK_SKEW_TOLERANCE_SECONDS
            as_of_dt, _ = _parse_instant(as_of)
            if as_of_dt is None:
                raise ValueError("as_of must be an ISO-8601 timestamp")
            now = datetime.now(timezone.utc)
            if as_of_dt > now + timedelta(seconds=CLOCK_SKEW_TOLERANCE_SECONDS):
                raise ValueError(
                    f"invalid_as_of_future: as_of cannot be more than 5 minutes in the future (requested={as_of_dt.isoformat()}, now={now.isoformat()})"
                )

        # Query embedding leaves the tailnet too; preserve text or reject it.
        assert_pg_embedding_egress_safe(query)
        vector = embed_provider.embed(query)

        is_local_profile = active_profile == LOCAL_EMBEDDING_PROFILE_ID
        def _validate_candidates(
            candidates: list[dict[str, Any]],
        ) -> tuple[list[dict[str, Any]], int]:
            validated: list[dict[str, Any]] = []
            rejected = 0
            for candidate in candidates:
                row = pg_store.get_chunk(candidate["chunk_id"])
                if row is None or row.chunk_id != candidate["chunk_id"]:
                    rejected += 1
                    continue
                if is_local_profile:
                    from ..local_embedding.canonical import (
                        canonical_input_hash_v1,
                        canonical_session_input_v1,
                    )

                    local_emb = (
                        pg_store.get_local_embedding_row(
                            target_type="session_chunk",
                            target_id=candidate["chunk_id"],
                            embedding_profile=active_profile,
                        )
                        if hasattr(pg_store, "get_local_embedding_row")
                        else None
                    )
                    try:
                        if representation == "segment_v1":
                            from ..local_embedding.canonical import compute_input_hash

                            expected_input_hash = compute_input_hash(row.content_markdown)
                        else:
                            expected_input_hash = canonical_input_hash_v1(
                                canonical_session_input_v1(row.content_markdown)
                            )
                    except ValueError:
                        rejected += 1
                        continue
                    if local_emb is not None:
                        if (
                            local_emb.get("embedding_state") != "ready"
                            or local_emb.get("embedding_profile") != active_profile
                            or local_emb.get("content_hash") != row.content_hash
                            or local_emb.get("input_hash") != expected_input_hash
                            or local_emb.get("embedding") is None
                            or len(local_emb.get("embedding") or ()) != embed_provider.size
                        ):
                            rejected += 1
                            continue
                    elif (
                        candidate.get("embedding_state", row.embedding_state) != "ready"
                        or candidate.get("embedding_model", row.embedding_model) != embed_provider.model
                        or candidate.get("embedding_profile", active_profile) != active_profile
                    ):
                        rejected += 1
                        continue
                elif (
                    row.embedding_state != "ready"
                    or row.embedding_model != embed_provider.model
                    or row.embedding is None
                    or len(row.embedding) != embed_provider.size
                ):
                    rejected += 1
                    continue
                if (
                    row.project != project
                    or sha256_hash(row.content_markdown) != row.content_hash
                    or any(
                        getattr(row, key) != candidate[key]
                        for key in (
                            "session_id_hash",
                            "content_hash",
                            "content_markdown",
                            "provider",
                            "project",
                        )
                    )
                    or _is_synthetic_canary_pg_row(row.provider)
                ):
                    rejected += 1
                    continue
                validated.append({
                    "session_id_hash": row.session_id_hash,
                    "content_hash": row.content_hash,
                    "memory_id": row.chunk_id,
                    "summary": row.content_markdown,
                    "provider": row.provider,
                    "project": row.project,
                    "score": 1.0 - float(candidate["distance"]),
                    "observed_at": row.observed_at,
                    "recorded_at": row.created_at,
                    "authority_currentness": getattr(row, "authority_currentness", getattr(row, "currentness", "current")),
                })
            return validated, rejected

        resolver = None
        if representation == "segment_v1" and not direct_migrated:
            resolver = CouchDBProjectionStateAuthorityResolver(
                couch_store,
                filters={"project": project},
                backend="postgres_pgvector_local" if is_local_profile else "postgres_pgvector",
                embedding_profile=active_profile if is_local_profile else "",
                pg_store=pg_store if is_local_profile else None,
            )

        integrity_rejections = 0
        authority_rejections = 0
        segment_authority_receipts: dict[str, dict[str, Any]] = {}
        diversity_rounds = 0
        last_round_candidate_count = 0
        if representation == "segment_v1":
            validated_hits: list[dict[str, Any]] = []
            raw_chunks: list[dict[str, Any]] = []
            candidate_session_hints: dict[str, dict[str, str]] = {}
            for _round_index in range(_SEGMENT_DIVERSITY_ROUNDS):
                raw_chunks = pg_store.search_session_chunks_local(
                    query_vector=vector,
                    project=project,
                    limit=_RECALL_CANDIDATE_LIMIT,
                    exclude_session_id_hashes=sorted(candidate_session_hints),
                    profile_id=active_profile,
                    **session_scope_kwargs,
                )
                raw_chunks.sort(
                    key=lambda candidate: (
                        float(candidate.get("distance") or 0.0),
                        str(candidate.get("chunk_id") or ""),
                    )
                )
                diversity_rounds += 1
                last_round_candidate_count = len(raw_chunks)
                for candidate in raw_chunks:
                    session_id_hash = str(candidate.get("session_id_hash") or "")
                    if session_id_hash:
                        candidate_session_hints.setdefault(
                            session_id_hash,
                            {
                                "provider": str(candidate.get("provider") or ""),
                                "project": str(candidate.get("project") or ""),
                            },
                        )
                if (
                    len(candidate_session_hints) >= _SEGMENT_CANDIDATE_SESSIONS
                    or not raw_chunks
                ):
                    break

            for session_id_hash, scope in candidate_session_hints.items():
                authorized = resolver.resolve_session_segments(
                    {
                        "session_id_hash": session_id_hash,
                        "provider": scope["provider"],
                        "project": scope["project"],
                    }
                )
                if (
                    authorized is None
                    or authorized.get("representation") != "segment_v1"
                    or authorized.get("provider") != scope["provider"]
                    or authorized.get("project") != scope["project"]
                ):
                    authority_rejections += 1
                    continue
                segment_ids = list(authorized.get("segment_ids") or ())
                segment_content_hashes = list(
                    authorized.get("segment_content_hashes") or ()
                )
                if not segment_ids or len(segment_content_hashes) != len(segment_ids):
                    authority_rejections += 1
                    continue
                segment_authority_receipts[session_id_hash] = authorized
                approved_chunks = pg_store.search_session_chunks_local_by_ids(
                    query_vector=vector,
                    chunk_ids=segment_ids,
                    limit=1,
                    profile_id=active_profile,
                )
                approved_chunks.sort(
                    key=lambda candidate: (
                        float(candidate.get("distance") or 0.0),
                        str(candidate.get("chunk_id") or ""),
                    )
                )
                session_hits, rejected = _validate_candidates(approved_chunks)
                integrity_rejections += rejected
                content_hash_by_id = dict(zip(segment_ids, segment_content_hashes))
                for hit in session_hits:
                    if content_hash_by_id.get(hit["memory_id"]) != hit["content_hash"]:
                        integrity_rejections += 1
                        continue
                    hit.update(
                        representation="segment_v1",
                        segment_ids=segment_ids,
                        segment_content_hashes=segment_content_hashes,
                    )
                    validated_hits.append(hit)
        else:
            raw_chunks = pg_store.search_session_chunks(
                query_vector=vector,
                project=project,
                limit=_RECALL_CANDIDATE_LIMIT + 1,
                **session_scope_kwargs,
            )
            validated_hits, integrity_rejections = _validate_candidates(
                raw_chunks[:_RECALL_CANDIDATE_LIMIT]
            )
            if not direct_migrated:
                resolver = CouchDBProjectionStateAuthorityResolver(
                    couch_store,
                    filters={"project": project},
                    backend="postgres_pgvector_local" if is_local_profile else "postgres_pgvector",
                    embedding_profile=active_profile if is_local_profile else "",
                    pg_store=pg_store if is_local_profile else None,
                )

        if direct_migrated:
            authorized_hits = validated_hits
        elif representation == "segment_v1":
            authorized_hits = validated_hits
        else:
            authorized_hits = join_mirror_hits_to_authority(
                validated_hits, resolver=resolver, drop_unresolved=True
            )

        all_hits: list[dict[str, Any]] = []
        for hit in authorized_hits:
            if _is_synthetic_canary_pg_row(str(hit.get("provider") or "")):
                continue
            curr = str(hit.get("authority_currentness") or "current")
            temporal_block = _session_temporal_block(
                observed_at=hit.get("observed_at"),
                recorded_at=hit.get("recorded_at"),
                as_of=as_of,
                currentness=curr,
                projection_lag_seconds=hit.get("projection_lag_seconds"),
            )
            all_hits.append({
                "result_type": "session_memory",
                "retrieval_lane": "pg_semantic",
                "memory_id": str(hit["memory_id"]),
                "card_type": "",
                "summary": str(hit["summary"]),
                "provider": str(hit.get("provider") or ""),
                "project": str(hit.get("project") or ""),
                "currentness": curr,
                "score": hit["score"],
                "content_hash": str(hit["content_hash"]),
                "temporal": temporal_block,
            })
            if hit.get("representation") == "segment_v1":
                all_hits[-1].update(
                    session_id_hash=str(hit.get("session_id_hash") or ""),
                    representation="segment_v1",
                    segment_ids=list(hit.get("segment_ids") or ()),
                    segment_content_hashes=list(
                        hit.get("segment_content_hashes") or ()
                    ),
                )

        group_rejections = [0]
        if representation == "segment_v1" and not direct_migrated:
            all_hits = _group_segment_recall_hits(
                all_hits,
                pg_store=pg_store,
                authority_resolver=resolver,
                length_penalty=segment_length_penalty,
                rejection_count=group_rejections,
                authority_receipts=segment_authority_receipts,
            )

        current_hits: list[dict[str, Any]] = []
        past_hits: list[dict[str, Any]] = []
        for hit in all_hits:
            t = hit["temporal"]
            curr = hit["currentness"]
            if t.get("time_confidence") == "anomalous" or t.get("temporal_relation") == "future":
                continue
            if curr in ("superseded", "stale", "retired"):
                past_hits.append(hit)
            elif curr == "current":
                current_hits.append(hit)
            else:
                past_hits.append(hit)

        if include_historical:
            results = current_hits + past_hits
        elif current_hits:
            results = current_hits
        else:
            results = past_hits
            for hit in results:
                hit["fallback_reason"] = "no_current_match"

        if len(results) < _RECALL_LIMIT:
            if representation == "segment_v1":
                if (
                    diversity_rounds == _SEGMENT_DIVERSITY_ROUNDS
                    and last_round_candidate_count == _RECALL_CANDIDATE_LIMIT
                ):
                    raise RuntimeError("PG recall candidate limit exhausted")
            elif len(raw_chunks) > _RECALL_CANDIDATE_LIMIT:
                # brain.query maps this to projection_state=unavailable, not fresh [].
                raise RuntimeError("PG recall candidate limit exhausted")
        if representation == "segment_v1":
            results.sort(key=lambda hit: float(hit.get("score") or 0.0), reverse=True)
        return results[:_RECALL_LIMIT]

    if representation == "segment_v1" and active_profile == LOCAL_EMBEDDING_PROFILE_ID:
        def _search_session_memory_segments(
            query: str,
            project: str,
            *,
            session_id_hash: str | None = None,
        ) -> list[dict[str, Any]]:
            return _search(
                query,
                f"/project/{project}",
                session_id_hash=session_id_hash,
            )

        setattr(_search, "search_session_memory_segments", _search_session_memory_segments)

        def _fetch_session_memory_segment(
            chunk_id_prefix: str,
            project: str,
        ) -> dict[str, Any] | None:
            if direct_migrated:
                return None
            row = pg_store.get_session_chunk_by_id_prefix(
                project=project,
                chunk_id_prefix=chunk_id_prefix,
            )
            if (
                row is None
                or row.project != project
                or sha256_hash(row.content_markdown) != row.content_hash
                or _is_synthetic_canary_pg_row(row.provider)
            ):
                return None

            authority_resolver = CouchDBProjectionStateAuthorityResolver(
                couch_store,
                filters={"project": project},
                backend="postgres_pgvector_local",
                embedding_profile=active_profile,
                pg_store=pg_store,
            )
            authorized = authority_resolver.resolve_session_segments(
                {
                    "session_id_hash": row.session_id_hash,
                    "provider": row.provider,
                    "project": row.project,
                }
            )
            if (
                authorized is None
                or authorized.get("representation") != "segment_v1"
                or authorized.get("provider") != row.provider
                or authorized.get("project") != row.project
            ):
                return None
            segment_ids = list(authorized.get("segment_ids") or ())
            segment_content_hashes = list(
                authorized.get("segment_content_hashes") or ()
            )
            if (
                not segment_ids
                or len(segment_content_hashes) != len(segment_ids)
                or any(
                    not isinstance(segment_id, str)
                    or re.fullmatch(r"seg_[0-9a-f]{60}", segment_id) is None
                    for segment_id in segment_ids
                )
                or any(
                    not isinstance(content_hash, str)
                    or re.fullmatch(r"sha256:[0-9a-f]{64}", content_hash) is None
                    for content_hash in segment_content_hashes
                )
            ):
                return None
            try:
                segment_index = segment_ids.index(row.chunk_id)
            except ValueError:
                return None
            if segment_content_hashes[segment_index] != row.content_hash:
                return None

            currentness = str(
                getattr(row, "authority_currentness", getattr(row, "currentness", "current"))
                or "current"
            )
            hit = {
                "result_type": "session_memory",
                "retrieval_lane": "pg_semantic",
                "memory_id": row.chunk_id,
                "card_type": "",
                "summary": row.content_markdown,
                "provider": row.provider,
                "project": row.project,
                "currentness": currentness,
                "score": 0.0,
                "content_hash": row.content_hash,
                "temporal": _session_temporal_block(
                    observed_at=row.observed_at,
                    recorded_at=row.created_at,
                    as_of=None,
                    currentness=currentness,
                    projection_lag_seconds=None,
                ),
                "session_id_hash": row.session_id_hash,
                "representation": "segment_v1",
                "segment_ids": segment_ids,
                "segment_content_hashes": segment_content_hashes,
            }
            grouped = _group_segment_recall_hits(
                [hit],
                pg_store=pg_store,
                authority_resolver=authority_resolver,
                length_penalty=segment_length_penalty,
                authority_receipts={row.session_id_hash: authorized},
            )
            return grouped[0] if len(grouped) == 1 else None

        setattr(_search, "fetch_session_memory_segment", _fetch_session_memory_segment)
    return _search


def _segment_turn_range(text: str) -> tuple[int, int] | None:
    match = _SEGMENT_TURN_RANGE.search(text)
    return (int(match.group(1)), int(match.group(2))) if match else None


def _group_segment_recall_hits(
    hits: list[dict[str, Any]],
    *,
    pg_store: PgVectorStore,
    authority_resolver: Any,
    length_penalty: float,
    rejection_count: list[int] | None = None,
    authority_receipts: dict[str, dict[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    segment_hits: dict[str, list[dict[str, Any]]] = {}
    session_hits: list[dict[str, Any]] = []
    for hit in hits:
        if hit.get("representation") == "segment_v1" and hit.get("session_id_hash"):
            segment_hits.setdefault(str(hit["session_id_hash"]), []).append(hit)
        else:
            session_hits.append(hit)

    grouped: list[dict[str, Any]] = []
    for session_id_hash, candidates in segment_hits.items():
        best = max(candidates, key=lambda hit: float(hit.get("score") or 0.0))
        authorized = (authority_receipts or {}).get(session_id_hash)
        if authorized is None:
            authorized = authority_resolver.resolve(
                {
                    "session_id_hash": session_id_hash,
                    "content_hash": best.get("content_hash"),
                    "memory_id": best.get("memory_id"),
                    "provider": best.get("provider"),
                    "project": best.get("project"),
                }
            )
        if authorized is None or authorized.get("representation") != "segment_v1":
            if rejection_count is not None:
                rejection_count[0] += 1
            continue
        segment_ids = list(authorized.get("segment_ids") or ())
        segment_content_hashes = list(
            authorized.get("segment_content_hashes") or ()
        )
        if len(segment_content_hashes) != len(segment_ids):
            if rejection_count is not None:
                rejection_count[0] += 1
            continue
        try:
            best_index = segment_ids.index(str(best["memory_id"]))
        except (ValueError, KeyError):
            if rejection_count is not None:
                rejection_count[0] += 1
            continue
        if segment_content_hashes[best_index] != best.get("content_hash"):
            if rejection_count is not None:
                rejection_count[0] += 1
            continue
        neighbors: list[tuple[int, dict[str, Any]]] = [
            (best_index, best),
        ]
        for index in (best_index - 1, best_index + 1):
            if index < 0 or index >= len(segment_ids):
                continue
            row = pg_store.get_chunk(segment_ids[index])
            if (
                row is None
                or row.session_id_hash != session_id_hash
                or row.provider != authorized.get("provider")
                or row.project != authorized.get("project")
                or sha256_hash(row.content_markdown) != row.content_hash
                or row.content_hash != segment_content_hashes[index]
            ):
                continue
            if row.chunk_id != segment_ids[index]:
                continue
            neighbors.append(
                (
                    index,
                    {
                        "summary": row.content_markdown,
                        "content_hash": row.content_hash,
                    },
                )
            )
        neighbors.sort(key=lambda item: item[0])
        ranges = [
            parsed
            for _, neighbor in neighbors
            if (parsed := _segment_turn_range(str(neighbor.get("summary") or ""))) is not None
        ]
        result = dict(best)
        result["segment_ids"] = segment_ids
        result["segment_content_hashes"] = segment_content_hashes
        result["summary"] = "\n\n".join(
            str(neighbor.get("summary") or "") for _, neighbor in neighbors
        )
        result["best_segment_content_hash"] = str(best.get("content_hash") or "")
        result["returned_segment_ids"] = [
            str(neighbor.get("memory_id") or segment_ids[index])
            for index, neighbor in neighbors
        ]
        result["returned_segment_content_hashes"] = [
            str(neighbor.get("content_hash") or "")
            for _, neighbor in neighbors
        ]
        result["content_hash"] = sha256_hash(result["summary"])
        result["score"] = float(best.get("score") or 0.0) - (
            length_penalty * math.log(len(segment_ids))
        )
        if ranges:
            result["segment_turn_range"] = {
                "start": min(turns[0] for turns in ranges),
                "end": max(turns[1] for turns in ranges),
            }
        grouped.append(result)
    return sorted(
        [*session_hits, *grouped],
        key=lambda hit: float(hit.get("score") or 0.0),
        reverse=True,
    )
