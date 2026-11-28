from __future__ import annotations

import json
import os
import uuid
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Mapping

from .canonical import (
    card_input_v1,
    compute_input_hash,
    session_input_v1,
)
from .profile import (
    LOCAL_EMBEDDING_PROFILE_ID,
)


def _cell(row: Any, key: str, index: int) -> Any:
    """Read one column from a psycopg row regardless of row factory (tuple or dict_row)."""
    if isinstance(row, Mapping):
        return row[key]
    return row[index]


def _scalar_count(row: Any) -> int:
    if row is None:
        return 0
    if isinstance(row, Mapping):
        return int(next(iter(row.values())) or 0)
    return int(row[0] or 0)


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


@dataclass(frozen=True)
class PgBackfillProgress:
    eligible_cards: int = 0
    ready_cards: int = 0
    missing_cards: int = 0
    eligible_sessions: int = 0
    ready_sessions: int = 0
    missing_sessions: int = 0
    enqueued_cards: int = 0
    enqueued_sessions: int = 0
    batches_executed: int = 0
    claimed: int = 0
    completed: int = 0
    stale_fenced: int = 0
    retried: int = 0
    quarantined: int = 0
    outbox_queued: int = 0
    outbox_processing: int = 0
    outbox_failed_retryable: int = 0
    outbox_dead_letter: int = 0
    tombstones_count: int = 0
    legacy_card_embeddings_preserved: int = 0
    legacy_session_embeddings_preserved: int = 0
    eligible_session_receipts: int = 0
    ready_session_receipts: int = 0
    missing_session_receipts: int = 0
    session_receipts_verified: bool = False

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class LocalEmbeddingCutoverReport:
    profile_id: str = LOCAL_EMBEDDING_PROFILE_ID
    checked_at: str = field(default_factory=_utc_now_iso)
    ready: bool = False
    blocking_reasons: tuple[str, ...] = ()
    pg: PgBackfillProgress | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "profile_id": self.profile_id,
            "checked_at": self.checked_at,
            "ready": self.ready,
            "blocking_reasons": list(self.blocking_reasons),
            "pg": self.pg.to_dict() if self.pg is not None else None,
        }


def inspect_pg_local_embedding_state(
    store: Any,
    *,
    profile_id: str = LOCAL_EMBEDDING_PROFILE_ID,
    couchdb_store: Any | None = None,
) -> PgBackfillProgress:
    """Read-only inspection of PostgreSQL local embedding backfill and outbox state."""
    with store._scope(write=False) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT COUNT(*)
                  FROM memory_cards
                 WHERE lifecycle_state IN ('accepted', 'human_accepted', 'auto_accepted')
                   AND authorization_status = 'active'
                   AND currentness IN ('current', 'superseded')
                """
            )
            eligible_cards = _scalar_count(cur.fetchone())

            cur.execute(
                """
                SELECT COUNT(*)
                  FROM memory_cards mc
                  JOIN card_local_embeddings cle
                    ON cle.memory_id = mc.memory_id
                   AND cle.profile_id = %s
                   AND cle.source_content_hash = mc.content_hash
                   AND cle.state = 'ready'
                 WHERE mc.lifecycle_state IN ('accepted', 'human_accepted', 'auto_accepted')
                   AND mc.authorization_status = 'active'
                   AND mc.currentness IN ('current', 'superseded')
                """,
                (profile_id,),
            )
            ready_cards = _scalar_count(cur.fetchone())

            cur.execute("SELECT COUNT(*) FROM session_memory_chunks")
            eligible_sessions = _scalar_count(cur.fetchone())

            cur.execute("SELECT COUNT(DISTINCT session_id_hash) FROM session_memory_chunks")
            eligible_session_receipts = _scalar_count(cur.fetchone())

            cur.execute(
                """
                SELECT COUNT(*)
                  FROM session_memory_chunks smc
                  JOIN session_local_embeddings sle
                    ON sle.chunk_id = smc.chunk_id
                   AND sle.profile_id = %s
                   AND sle.source_content_hash = smc.content_hash
                   AND sle.state = 'ready'
                """,
                (profile_id,),
            )
            ready_sessions = _scalar_count(cur.fetchone())

            ready_session_receipts = 0
            session_receipts_verified = False
            if couchdb_store is not None:
                from ..rag_ingress.pg_representation import valid_local_pg_receipt_metadata
                from ..couchdb_source.session_memory_materializer import materialize_session_memory

                cur.execute(
                    """
                    SELECT DISTINCT smc.session_id_hash
                      FROM session_memory_chunks smc
                      JOIN session_local_embeddings sle
                        ON sle.chunk_id = smc.chunk_id
                       AND sle.profile_id = %s
                       AND sle.source_content_hash = smc.content_hash
                       AND sle.state = 'ready'
                    """,
                    (profile_id,),
                )
                session_id_hashes = [
                    str(_cell(r, "session_id_hash", 0) or "") for r in cur.fetchall() or ()
                ]
                for sid_hash in session_id_hashes:
                    if not sid_hash:
                        continue
                    try:
                        doc = couchdb_store.get(f"projection_state:{sid_hash}")
                    except Exception:
                        doc = None
                    if isinstance(doc, dict):
                        receipts = doc.get("backend_receipts")
                        if isinstance(receipts, dict):
                            local_map = receipts.get("postgres_pgvector_local")
                            if isinstance(local_map, dict):
                                rec = local_map.get(profile_id)
                                if isinstance(rec, dict) and rec.get("receipt_version") == 3:
                                    try:
                                        current_mat = materialize_session_memory(
                                            session_id_hash=sid_hash,
                                            store=couchdb_store,
                                        )
                                        if valid_local_pg_receipt_metadata(
                                            rec,
                                            store=store,
                                            current_materialized=current_mat,
                                            require_ready_vector=True,
                                        ):
                                            ready_session_receipts += 1
                                    except Exception:
                                        pass
                session_receipts_verified = True

            cur.execute(
                """
                SELECT status AS status, COUNT(*) AS n
                  FROM local_embedding_outbox
                 WHERE profile_id = %s
                 GROUP BY status
                """,
                (profile_id,),
            )
            outbox_counts = {str(_cell(row, "status", 0)): int(_cell(row, "n", 1)) for row in cur.fetchall() or ()}

            cur.execute(
                """
                SELECT COUNT(*)
                  FROM local_embedding_tombstones
                 WHERE profile_id = %s
                   AND deleted_at IS NOT NULL
                """,
                (profile_id,),
            )
            tombstones_count = _scalar_count(cur.fetchone())

            cur.execute("SELECT COUNT(*) FROM memory_cards WHERE embedding IS NOT NULL")
            legacy_cards = _scalar_count(cur.fetchone())

            cur.execute("SELECT COUNT(*) FROM session_memory_chunks WHERE embedding IS NOT NULL")
            legacy_sessions = _scalar_count(cur.fetchone())

    missing_session_receipts = (
        max(0, eligible_session_receipts - ready_session_receipts)
        if session_receipts_verified
        else eligible_session_receipts
    )

    return PgBackfillProgress(
        eligible_cards=eligible_cards,
        ready_cards=ready_cards,
        missing_cards=max(0, eligible_cards - ready_cards),
        eligible_sessions=eligible_sessions,
        ready_sessions=ready_sessions,
        missing_sessions=max(0, eligible_sessions - ready_sessions),
        eligible_session_receipts=eligible_session_receipts,
        ready_session_receipts=ready_session_receipts,
        missing_session_receipts=missing_session_receipts,
        session_receipts_verified=session_receipts_verified,
        outbox_queued=outbox_counts.get("queued", 0),
        outbox_processing=outbox_counts.get("processing", 0),
        outbox_failed_retryable=outbox_counts.get("failed", 0),
        outbox_dead_letter=outbox_counts.get("dead_letter", 0),
        tombstones_count=tombstones_count,
        legacy_card_embeddings_preserved=legacy_cards,
        legacy_session_embeddings_preserved=legacy_sessions,
    )


def enqueue_missing_pg_local_embeddings(
    store: Any,
    *,
    profile_id: str = LOCAL_EMBEDDING_PROFILE_ID,
    limit_per_kind: int = 200,
    include_cards: bool = True,
    include_sessions: bool = True,
) -> tuple[int, int]:
    """Bounded enqueue of missing/stale cards and session_memory_chunks into local_embedding_outbox."""
    bounded_limit = max(1, min(int(limit_per_kind), 5000))
    enqueued_cards = 0
    enqueued_sessions = 0

    with store._scope(write=False) as conn:
        with conn.cursor() as cur:
            if include_cards:
                cur.execute(
                    """
                    SELECT mc.memory_id, mc.content_hash, mc.summary, mc.title, mc.typed_payload
                      FROM memory_cards mc
                      LEFT JOIN card_local_embeddings cle
                        ON cle.memory_id = mc.memory_id
                       AND cle.profile_id = %s
                       AND cle.source_content_hash = mc.content_hash
                       AND cle.state IN ('ready', 'failed')
                      LEFT JOIN local_embedding_tombstones t
                        ON t.target_type = 'memory_card'
                       AND t.target_id = mc.memory_id
                       AND t.profile_id = %s
                       AND t.deleted_at IS NOT NULL
                     WHERE mc.lifecycle_state IN ('accepted', 'human_accepted', 'auto_accepted')
                       AND mc.authorization_status = 'active'
                       AND mc.currentness IN ('current', 'superseded')
                       AND cle.memory_id IS NULL
                       AND t.target_id IS NULL
                       AND NOT EXISTS (
                           SELECT 1 FROM local_embedding_outbox o
                            WHERE o.target_type = 'memory_card'
                              AND o.target_id = mc.memory_id
                              AND o.profile_id = %s
                              AND o.source_content_hash = mc.content_hash
                              AND o.status IN ('queued', 'processing', 'failed', 'dead_letter')
                       )
                     ORDER BY mc.updated_at ASC, mc.memory_id ASC
                     LIMIT %s
                    """,
                    (profile_id, profile_id, profile_id, bounded_limit),
                )
                card_rows = cur.fetchall() or ()
            else:
                card_rows = ()

            if include_sessions:
                cur.execute(
                    """
                    SELECT smc.chunk_id, smc.content_hash, smc.content_markdown
                      FROM session_memory_chunks smc
                      LEFT JOIN session_local_embeddings sle
                        ON sle.chunk_id = smc.chunk_id
                       AND sle.profile_id = %s
                       AND sle.source_content_hash = smc.content_hash
                       AND sle.state IN ('ready', 'failed')
                      LEFT JOIN local_embedding_tombstones t
                        ON t.target_type = 'session_chunk'
                       AND t.target_id = smc.chunk_id
                       AND t.profile_id = %s
                       AND t.deleted_at IS NOT NULL
                     WHERE sle.chunk_id IS NULL
                       AND t.target_id IS NULL
                       AND NOT EXISTS (
                           SELECT 1 FROM local_embedding_outbox o
                            WHERE o.target_type = 'session_chunk'
                              AND o.target_id = smc.chunk_id
                              AND o.profile_id = %s
                              AND o.source_content_hash = smc.content_hash
                              AND o.status IN ('queued', 'processing', 'failed', 'dead_letter')
                       )
                     ORDER BY smc.updated_at ASC, smc.chunk_id ASC
                     LIMIT %s
                    """,
                    (profile_id, profile_id, profile_id, bounded_limit),
                )
                session_rows = cur.fetchall() or ()
            else:
                session_rows = ()

    for card_row in card_rows:
        memory_id = _cell(card_row, "memory_id", 0)
        content_hash = _cell(card_row, "content_hash", 1)
        summary = _cell(card_row, "summary", 2)
        title = _cell(card_row, "title", 3)
        typed_payload_raw = _cell(card_row, "typed_payload", 4)
        typed_payload = (
            typed_payload_raw
            if isinstance(typed_payload_raw, dict)
            else (
                json.loads(typed_payload_raw)
                if isinstance(typed_payload_raw, str) and typed_payload_raw.strip()
                else {}
            )
        )
        try:
            payload_text = card_input_v1(
                summary=str(summary or ""),
                title=str(title or ""),
                typed_payload=typed_payload,
            )
            store.enqueue_local_outbox(
                target_type="memory_card",
                target_id=str(memory_id),
                source_content_hash=str(content_hash),
                payload_text=payload_text,
                profile_id=profile_id,
            )
            enqueued_cards += 1
        except ValueError:
            # Parent deleted or modified concurrently; skip safely
            continue

    for session_row in session_rows:
        chunk_id = _cell(session_row, "chunk_id", 0)
        content_hash = _cell(session_row, "content_hash", 1)
        content_markdown = _cell(session_row, "content_markdown", 2)
        try:
            payload_text = session_input_v1(str(content_markdown or ""))
            store.enqueue_local_outbox(
                target_type="session_chunk",
                target_id=str(chunk_id),
                source_content_hash=str(content_hash),
                payload_text=payload_text,
                profile_id=profile_id,
            )
            enqueued_sessions += 1
        except ValueError:
            continue

    return enqueued_cards, enqueued_sessions


def _resolve_embedding_fn(embedder: Any) -> Callable[[str], list[float]]:
    if callable(embedder) and not hasattr(embedder, "embed") and not hasattr(embedder, "embed_texts"):
        return embedder
    if hasattr(embedder, "embed"):
        return embedder.embed
    if hasattr(embedder, "embed_query"):
        return embedder.embed_query
    if hasattr(embedder, "embed_texts"):
        return lambda text: list(embedder.embed_texts([text])[0].vector)
    raise TypeError(f"Unsupported embedder for LocalEmbeddingOutboxWorker: {type(embedder)!r}")


def backfill_pg_local_embeddings(
    store: Any,
    embedder: Any,
    *,
    profile_id: str = LOCAL_EMBEDDING_PROFILE_ID,
    batch_size: int = 32,
    max_batches: int = 10,
    enqueue_limit_per_kind: int = 200,
    lease_seconds: int = 30,
    max_retries: int = 5,
    worker_id: str | None = None,
    couchdb_store: Any | None = None,
) -> PgBackfillProgress:
    """Bounded, idempotent, resumable PostgreSQL backfill for cards and session chunks."""
    from ..postgres_store.outbox_worker import LocalEmbeddingOutboxWorker

    bounded_batch = max(1, min(int(batch_size), 64))
    bounded_max_batches = max(1, int(max_batches))
    enq_cards, enq_sessions = enqueue_missing_pg_local_embeddings(
        store,
        profile_id=profile_id,
        limit_per_kind=enqueue_limit_per_kind,
    )
    worker = LocalEmbeddingOutboxWorker(
        store=store,
        worker_id=worker_id or f"m3-pg-backfill-{uuid.uuid4().hex[:8]}",
        batch_size=bounded_batch,
        lease_seconds=lease_seconds,
        embedding_fn=_resolve_embedding_fn(embedder),
        max_retries=max_retries,
        embedding_profile=profile_id,
    )
    batches_executed = 0
    total_claimed = 0
    total_completed = 0
    total_stale = 0
    total_failed = 0

    for _ in range(bounded_max_batches):
        claimed = worker.run_once(batch_size=bounded_batch)
        if claimed == 0:
            break
        batches_executed += 1
        total_claimed += claimed
        total_completed += worker.last_batch_completed
        total_stale += worker.last_batch_stale
        total_failed += worker.last_batch_failed

    if couchdb_store is not None:
        from ..couchdb_source.session_memory_materializer import materialize_session_memory
        from ..model_connectors import DEFAULT_EMBEDDING_PROFILE_ID
        from ..rag_ingress.pg_backfill import _derive_pg_chunk_id_impl
        from ..rag_ingress.pg_embedding_chunks import CHUNKED_PROFILE
        from ..rag_ingress.pg_representation import (
            LOCAL_SESSION_REPRESENTATION_KIND,
            build_local_representation_receipt_v3,
            derive_local_pg_chunk_id,
            valid_local_pg_receipt_metadata,
            valid_local_representation_receipt_v3,
        )

        with store._scope(write=False) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT smc.chunk_id, smc.project, smc.provider, smc.session_id_hash,
                           smc.content_hash, sle.input_hash
                      FROM session_memory_chunks smc
                      JOIN session_local_embeddings sle
                        ON sle.chunk_id = smc.chunk_id
                       AND sle.profile_id = %s
                       AND sle.source_content_hash = smc.content_hash
                       AND sle.state = 'ready'
                    """,
                    (profile_id,),
                )
                ready_session_rows = cur.fetchall() or ()

        for s_row in ready_session_rows:
            s_chunk_id = str(_cell(s_row, "chunk_id", 0))
            s_project = str(_cell(s_row, "project", 1))
            s_provider = str(_cell(s_row, "provider", 2) or "unspecified")
            s_sid_hash = str(_cell(s_row, "session_id_hash", 3))
            s_content_hash = str(_cell(s_row, "content_hash", 4))
            s_input_hash = str(_cell(s_row, "input_hash", 5))
            doc_id = f"projection_state:{s_sid_hash}"
            try:
                state_doc = couchdb_store.get(doc_id)
            except Exception:
                state_doc = None
            if not isinstance(state_doc, dict):
                continue

            try:
                current_mat = materialize_session_memory(
                    session_id_hash=s_sid_hash,
                    store=couchdb_store,
                )
            except Exception:
                current_mat = None

            if current_mat is None or not getattr(current_mat, "fully_materialized", False):
                continue

            s_source_hash = getattr(current_mat, "source_hash", "") or ""
            s_active_content_hash = getattr(current_mat, "content_hash", "") or ""
            if not s_source_hash or not s_active_content_hash:
                continue

            # Only issue receipt for chunk matching the current materialization's active content hash
            if s_content_hash != s_active_content_hash:
                continue

            receipts = state_doc.get("backend_receipts")
            if not isinstance(receipts, dict):
                receipts = {}
            local_map = receipts.get("postgres_pgvector_local")
            if not isinstance(local_map, dict):
                local_map = {}
            existing_rec = local_map.get(profile_id)
            needs_receipt = (
                not isinstance(existing_rec, dict)
                or existing_rec.get("receipt_version") != 3
                or not valid_local_pg_receipt_metadata(
                    existing_rec,
                    store=store,
                    current_materialized=current_mat,
                    require_ready_vector=True,
                )
            )
            if not needs_receipt:
                continue

            # Determine identity scheme matching the existing chunk
            try:
                local_v1_id = derive_local_pg_chunk_id(
                    project=s_project,
                    provider=s_provider,
                    session_id_hash=s_sid_hash,
                    source_hash=s_source_hash,
                    content_hash=s_content_hash,
                    embedding_profile=profile_id,
                )
            except Exception:
                local_v1_id = ""

            try:
                legacy_v1_id = _derive_pg_chunk_id_impl(
                    project=s_project,
                    provider=s_provider,
                    session_id_hash=s_sid_hash,
                    source_hash=s_source_hash,
                    content_hash=s_content_hash,
                    embedding_profile=DEFAULT_EMBEDDING_PROFILE_ID,
                )
            except Exception:
                legacy_v1_id = ""

            try:
                legacy_v2_id = _derive_pg_chunk_id_impl(
                    project=s_project,
                    provider=s_provider,
                    session_id_hash=s_sid_hash,
                    source_hash=s_source_hash,
                    content_hash=s_content_hash,
                    embedding_profile=CHUNKED_PROFILE,
                )
            except Exception:
                legacy_v2_id = ""

            if s_chunk_id and s_chunk_id == local_v1_id:
                scheme = "local_v1"
            elif s_chunk_id and s_chunk_id in (legacy_v1_id, legacy_v2_id):
                scheme = "legacy_exact"
            else:
                scheme = "legacy_reuse"

            try:
                new_rec = build_local_representation_receipt_v3(
                    representation_kind=LOCAL_SESSION_REPRESENTATION_KIND,
                    project=s_project,
                    provider=s_provider,
                    session_id_hash=s_sid_hash,
                    active_content_hash=s_active_content_hash,
                    projected_source_hash=s_source_hash,
                    representation_content_hash=s_content_hash,
                    session_memory_knowledge_id=s_chunk_id,
                    identity_scheme=scheme,
                    embedding_profile=profile_id,
                    input_hash=s_input_hash,
                )
                if valid_local_representation_receipt_v3(
                    new_rec,
                    store=store,
                    current_materialized=current_mat,
                    require_ready_vector=True,
                ):
                    local_map[profile_id] = new_rec
                    receipts["postgres_pgvector_local"] = local_map
                    state_doc["backend_receipts"] = receipts
                    couchdb_store.put(state_doc)
            except Exception:
                pass

    snapshot = inspect_pg_local_embedding_state(
        store, profile_id=profile_id, couchdb_store=couchdb_store
    )
    return PgBackfillProgress(
        eligible_cards=snapshot.eligible_cards,
        ready_cards=snapshot.ready_cards,
        missing_cards=snapshot.missing_cards,
        eligible_sessions=snapshot.eligible_sessions,
        ready_sessions=snapshot.ready_sessions,
        missing_sessions=snapshot.missing_sessions,
        eligible_session_receipts=snapshot.eligible_session_receipts,
        ready_session_receipts=snapshot.ready_session_receipts,
        missing_session_receipts=snapshot.missing_session_receipts,
        session_receipts_verified=snapshot.session_receipts_verified,
        enqueued_cards=enq_cards,
        enqueued_sessions=enq_sessions,
        batches_executed=batches_executed,
        claimed=total_claimed,
        completed=total_completed,
        stale_fenced=total_stale,
        retried=total_failed,
        quarantined=snapshot.outbox_dead_letter,
        outbox_queued=snapshot.outbox_queued,
        outbox_processing=snapshot.outbox_processing,
        outbox_failed_retryable=snapshot.outbox_failed_retryable,
        outbox_dead_letter=snapshot.outbox_dead_letter,
        tombstones_count=snapshot.tombstones_count,
        legacy_card_embeddings_preserved=snapshot.legacy_card_embeddings_preserved,
        legacy_session_embeddings_preserved=snapshot.legacy_session_embeddings_preserved,
    )


def evaluate_cutover_readiness(
    *,
    pg_progress: PgBackfillProgress | None = None,
    profile_id: str = LOCAL_EMBEDDING_PROFILE_ID,
    direct_migrated_reader: bool | None = None,
) -> LocalEmbeddingCutoverReport:
    """Fail-closed cutover readiness check for PostgreSQL."""
    is_direct = (
        direct_migrated_reader
        if direct_migrated_reader is not None
        else (os.getenv("PG_RECALL_DIRECT_MIGRATED", "").strip().casefold() == "true")
    )
    blocking: list[str] = []
    if pg_progress is None:
        blocking.append("no_backend_inspected")

    if pg_progress is not None:
        if pg_progress.missing_cards > 0:
            blocking.append(f"pg_missing_cards={pg_progress.missing_cards}")
        if pg_progress.missing_sessions > 0:
            blocking.append(f"pg_missing_sessions={pg_progress.missing_sessions}")
        if not is_direct:
            if not pg_progress.session_receipts_verified:
                blocking.append("pg_session_receipts_unverified_for_couchdb_authority")
            elif pg_progress.missing_session_receipts > 0:
                blocking.append(f"pg_missing_session_receipts={pg_progress.missing_session_receipts}")
        if pg_progress.outbox_queued > 0:
            blocking.append(f"pg_outbox_queued={pg_progress.outbox_queued}")
        if pg_progress.outbox_processing > 0:
            blocking.append(f"pg_outbox_processing={pg_progress.outbox_processing}")
        if pg_progress.outbox_failed_retryable > 0:
            blocking.append(f"pg_outbox_failed_retryable={pg_progress.outbox_failed_retryable}")
        if pg_progress.outbox_dead_letter > 0:
            blocking.append(f"pg_outbox_dead_letter={pg_progress.outbox_dead_letter}")

    return LocalEmbeddingCutoverReport(
        profile_id=profile_id,
        ready=len(blocking) == 0,
        blocking_reasons=tuple(blocking),
        pg=pg_progress,
    )
