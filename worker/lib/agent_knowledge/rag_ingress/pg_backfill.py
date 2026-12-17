"""PG session-memory projector for the postgres_pgvector backend.

Derives a deterministic chunk_id within 64 chars from a scoped identity
digest (project/provider/session/source/content/embedding profile).
Validates ownership, content, and embedding profile before reuse.
"""

from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import inspect
import json
import sys
import os
from typing import Any

from ..couchdb_source.document_model import assert_index_target_allowed, sha256_hash
from ..local_embedding.canonical import (
    canonical_input_hash_v1, canonical_session_input_v1, split_utf8_chunks_v1,
)
from ..local_embedding.profile import LOCAL_MODEL2VEC_MAX_CHUNK_BYTES
from ..model_connectors import (
    DEFAULT_EMBEDDING_DIM,
    DEFAULT_EMBEDDING_MODEL,
    DEFAULT_EMBEDDING_PROFILE_ID,
    LOCAL_EMBEDDING_DIM,
    LOCAL_EMBEDDING_MODEL,
    LOCAL_EMBEDDING_PROFILE_ID,
)
from ..postgres_store.pgvector_store import PgVectorStore, SessionChunk, _as_optional_datetime
from ..session_chunk_storage import (
    DEFAULT_MAX_BYTES as SESSION_CHUNK_STORAGE_MAX_BYTES,
    derived_chunk_id,
    split_oversized_utf8,
)
from .pg_embedding_privacy import assert_pg_embedding_egress_safe
from .pg_embedding_chunks import (
    CHUNK_BYTES, CHUNKED_PROFILE, INVALID_TEXT_NUL,
    BoundedPgEmbedding, EmbeddingChunksPending, InvalidProjectionText, assert_pg_text_safe,
)


def _derive_pg_chunk_id_impl(
    *,
    project: str,
    provider: str,
    session_id_hash: str,
    source_hash: str,
    content_hash: str,
    embedding_profile: str = "",
) -> str:
    """64-char deterministic chunk_id from scoped identity."""
    profile = embedding_profile or DEFAULT_EMBEDDING_PROFILE_ID
    identity = json.dumps([
        str(project or ""),
        str(provider or ""),
        str(session_id_hash or ""),
        str(source_hash or ""),
        str(content_hash or ""),
        profile,
    ], ensure_ascii=False, separators=(",", ":"))
    # sha256 hex = 64 chars exactly, fits the constraint
    return hashlib.sha256(identity.encode("utf-8")).hexdigest()


def _pg_identity_lock(*, session_id_hash: str, project: str, provider: str,
                      content_hash: str, embedding_model: str) -> str:
    """Shared absence fence, including ready-body reuse across source revisions."""
    return hashlib.sha256(
        json.dumps(
            [session_id_hash, project, provider, content_hash, embedding_model],
            ensure_ascii=False,
            separators=(",", ":"),
        ).encode("utf-8")
    ).hexdigest()


def validated_pg_embedding_profile(provider: Any) -> str:
    model_and_size = (getattr(provider, "model", ""), getattr(provider, "size", 0))
    if model_and_size == (DEFAULT_EMBEDDING_MODEL, DEFAULT_EMBEDDING_DIM):
        return DEFAULT_EMBEDDING_PROFILE_ID
    if model_and_size == (LOCAL_EMBEDDING_MODEL, LOCAL_EMBEDDING_DIM):
        return LOCAL_EMBEDDING_PROFILE_ID
    raise ValueError("unsupported PG embedding profile")


def normalized_pg_halfvec(sql_store, vector) -> list[float]:
    """Canonical readback using INSERT's literal and PostgreSQL halfvec cast.

    Executes only SELECT; callers may reuse this for read-only preflight.
    Python binary16 can differ at float32 double-rounding boundaries.
    """
    from ..postgres_store.pgvector_store import _parse_vector, _vector_literal

    with sql_store.transaction() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT %s::halfvec AS embedding", (_vector_literal(vector),))
            normalized = _parse_vector(cur.fetchone()["embedding"])
            # PostgreSQL text->float32->halfvec can underflow even when a
            # direct Python binary16 cast is nonzero. Cosine requires a norm.
            import math
            if (normalized is None or not normalized
                or not all(math.isfinite(value) for value in normalized)
                or not any(value != 0.0 for value in normalized)):
                raise ValueError("PG normalized vector has no finite nonzero norm")
            return normalized


def project_pg_representation(*, materialized, source_store, sql_store, embed_provider, body: str,
                              expected_vector=None, dry_run: bool = False) -> dict:
    """Local-only verified transform -> SQL readback -> current-source CAS.

    Recompute the complete authority materialization; never relabel its A as B.
    No hash override, provenance claim, or arbitrary transform is accepted.
    The separate legacy importer validates context before supplying its adapter
    and expected_vector. The latter fences collisions and halfvec readback.
    """
    from ..couchdb_source.session_memory_materializer import (
        materialize_session_memory, _commit_projection_state_if_source_current,
    )
    from ..public_safe_util import public_safe_mask_body
    from .pg_representation import REPRESENTATION_KIND, mapping_digest

    profile = validated_pg_embedding_profile(embed_provider)
    assert_index_target_allowed(materialized.target_profile)
    current = materialize_session_memory(session_id_hash=materialized.session_id_hash, store=source_store)
    fields = ("session_id_hash", "provider", "project", "target_profile", "body", "content_hash",
              "source_hash", "fully_materialized", "conversation_chunk_count", "tool_evidence_bundle_count")
    if (not current.fully_materialized or not materialized.fully_materialized
        or any(getattr(current, key) != getattr(materialized, key) for key in fields)
        or sha256_hash(materialized.body) != materialized.content_hash
        or not isinstance(body, str) or body != public_safe_mask_body(current.body)):
        raise ValueError("PG representation verification failed")
    try:
        assert_pg_text_safe(current.body, body, current.session_id_hash,
                            current.project, current.provider, current.source_hash)
    except InvalidProjectionText:
        if dry_run:
            raise
        status, _state = _commit_projection_state_if_source_current(
            materialized=current, store=source_store, projection_status="failed",
            failure_reason=INVALID_TEXT_NUL, failure_source_hash=current.source_hash,
            backend="postgres_pgvector",
        )
        return {"status": "failed", "reason": (
            status if status == "source_revision_changed" else INVALID_TEXT_NUL), "ref": ""}
    b_hash = sha256_hash(body)
    # Preserve the source's observation time (see project() for rationale).
    observed_raw = (
        getattr(current, "observed_at_start", None)
        or getattr(current, "observed_at_end", None)
        or getattr(current, "materialized_at", None)
    )
    observed_at = _as_optional_datetime(observed_raw)
    chunk_id = _derive_pg_chunk_id_impl(
        project=current.project, provider=current.provider, session_id_hash=current.session_id_hash,
        source_hash=current.source_hash, content_hash=b_hash, embedding_profile=profile,
    )
    mapping = dict(
        receipt_version=2, representation_kind=REPRESENTATION_KIND, embedding_profile=profile,
        session_id_hash=current.session_id_hash, provider=current.provider, project=current.project,
        active_content_hash=current.content_hash, projected_source_hash=current.source_hash,
        representation_content_hash=b_hash, session_memory_knowledge_id=chunk_id,
    )
    mapping["provenance_digest"] = mapping_digest(mapping)

    normalized_expected = (normalized_pg_halfvec(sql_store, expected_vector)
                           if expected_vector is not None else None)

    def validate(row, *, supplied=False):
        if (row.session_id_hash, row.project, row.provider, row.content_hash, row.content_markdown,
            row.embedding_model, row.embedding_state) != (
            current.session_id_hash, current.project, current.provider, b_hash, body,
            embed_provider.model, "ready"
        ) or row.embedding is None or len(row.embedding) != embed_provider.size:
            raise ValueError("PG representation row mismatch")
        if expected_vector is not None:
            # Fresh adapter output must equal the original supplied vector;
            # existing/reusable/readback rows must equal PostgreSQL's result.
            expected = expected_vector if supplied else normalized_expected
            if list(row.embedding) != list(expected):
                raise ValueError("PG representation vector mismatch")

    def reusable_row(conn=None):
        from ..couchdb_source.document_model import projection_state_doc_id
        from .pg_representation import valid_pg_receipt_metadata

        state = source_store.get(projection_state_doc_id(current.session_id_hash)) or {}
        previous = (state.get("backend_receipts") or {}).get("postgres_pgvector", {})
        # Same-body renewal can reuse only an already verified v2 mapping.
        # Dry-run and apply must inspect the same historical target.
        if (valid_pg_receipt_metadata(previous) and previous.get("receipt_version") == 2
            and previous.get("projection_status") == "projected"
            and all(previous.get(key) == mapping[key] for key in (
                "session_id_hash", "project", "provider", "active_content_hash",
                "representation_content_hash", "embedding_profile", "representation_kind",
            ))):
            return sql_store.get_chunk(previous["session_memory_knowledge_id"], conn=conn)
        return None

    if dry_run:
        row = sql_store.get_chunk(chunk_id)
        if row is None:
            row = reusable_row()
        if row is not None:
            validate(row)
        return {"status": "validated", "reason": "", "ref": ""}

    # Share the normal projector's identity fence before any absence/reuse read.
    # Exclude source revision so same-body renewals serialize too. All writers
    # acquire this advisory lock before row writes; never upsert an existing row.
    identity_lock = _pg_identity_lock(
        session_id_hash=current.session_id_hash, project=current.project,
        provider=current.provider, content_hash=b_hash, embedding_model=embed_provider.model,
    )
    with sql_store.transaction() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (identity_lock,))
        row = sql_store.get_chunk(chunk_id, conn=conn)
        if row is not None:
            validate(row)
        else:
            reusable = reusable_row(conn=conn)
            if reusable is not None:
                validate(reusable)
                vector = reusable.embedding
            else:
                assert_pg_embedding_egress_safe(body)
                vector = embed_provider.embed(body)
            row = SessionChunk(
                chunk_id=chunk_id, session_id_hash=current.session_id_hash,
                project=current.project, provider=current.provider, content_markdown=body,
                content_hash=b_hash, embedding_model=embed_provider.model,
                embedding_state="ready", embedding=vector,
                observed_at=observed_at,
            )
            validate(row, supplied=reusable is None)
            sql_store.insert_chunk(row, conn=conn, insert_only=True)
    stored = sql_store.get_chunk(chunk_id)
    if stored is None:
        raise ValueError("PG representation readback missing")
    validate(stored)
    status, _state = _commit_projection_state_if_source_current(
        materialized=materialized, store=source_store, projection_status="projected",
        ref=chunk_id, backend="postgres_pgvector", representation_receipt=mapping,
    )
    if status == "source_revision_changed":
        return {"status": "failed", "reason": status, "ref": ""}
    return {"status": "projected", "reason": "", "ref": chunk_id}




def _embedding_cycle_cap_enabled() -> bool:
    """Cap logic is opt-in; legacy projection behavior remains the default."""
    return str(os.environ.get("PG_EMBEDDING_CYCLE_CAP_ENABLED", "")).strip().lower() in {
        "1", "true", "yes", "on",
    }


def _defer_local_embedding_enabled() -> bool:
    """Leave durable local embedding work to the dedicated outbox consumer."""
    return str(os.environ.get("SESSION_MEMORY_DEFER_LOCAL_EMBEDDING", "")).strip().lower() in {
        "1", "true", "yes", "on",
    }


def _accepts_kwarg(fn: Any, name: str) -> bool:
    try:
        params = inspect.signature(fn).parameters.values()
    except (TypeError, ValueError):
        return False
    return any(
        param.name == name or param.kind == inspect.Parameter.VAR_KEYWORD
        for param in params
    )


def _call_with_conn_if_supported(fn: Any, *args: Any, conn: Any, **kwargs: Any) -> Any:
    if conn is not None and _accepts_kwarg(fn, "conn"):
        kwargs["conn"] = conn
    return fn(*args, **kwargs)


def _batched(values: list[Any], batch_size: int):
    for offset in range(0, len(values), batch_size):
        yield values[offset : offset + batch_size]


def _local_cycle_embedding_budget() -> int:
    """Bound actual local embedding egress per build cycle (not just plan size)."""
    try:
        value = int(os.environ.get("PG_EMBEDDING_CHUNKS_PER_CYCLE", "512"))
    except (TypeError, ValueError):
        raise ValueError("invalid_pg_embedding_budget") from None
    if value < 1:
        raise ValueError("invalid_pg_embedding_budget")
    return min(value, 1000)


def _local_embedding_actual_chunks(text: str) -> int:
    """Actual canonical chunks one local embed call sends for ``text``.

    The local client splits a document into <=8192-byte chunks internally,
    so one outbox job can egress many chunks. Count with the same splitter
    the client uses; fall back to a byte ceiling if it cannot process text.
    """
    try:
        return max(1, len(split_utf8_chunks_v1(text)))
    except Exception:
        return max(
            1,
            -(-len(text.encode("utf-8", "surrogatepass")) // LOCAL_MODEL2VEC_MAX_CHUNK_BYTES),
        )


def _local_claim_batch_size() -> int:
    """Bounded single-claim size for inline local embedding work."""
    from ..postgres_store.outbox_worker import (
        LOCAL_OUTBOX_DEFAULT_CLAIM_BATCH_SIZE,
        LOCAL_OUTBOX_MAX_CLAIM_BATCH_SIZE,
    )

    try:
        value = int(
            os.environ.get(
                "PG_EMBEDDING_CLAIM_BATCH_SIZE",
                str(LOCAL_OUTBOX_DEFAULT_CLAIM_BATCH_SIZE),
            )
        )
    except (TypeError, ValueError):
        raise ValueError("invalid_pg_embedding_claim_batch_size") from None
    if not 1 <= value <= LOCAL_OUTBOX_MAX_CLAIM_BATCH_SIZE:
        raise ValueError("invalid_pg_embedding_claim_batch_size")
    return value


class _CycleBudgetEmbedder:
    """Fallback bounded egress for callers without BoundedPgEmbedding."""

    def __init__(self, delegate, budget: int) -> None:
        self.delegate = delegate
        self.remaining = budget

    def embed(
        self,
        text: str,
        *,
        content_hash: str = "",
        session_usage: dict[str, int] | None = None,
    ) -> list[float]:
        del content_hash, session_usage
        if self.remaining <= 0:
            raise EmbeddingChunksPending()
        self.remaining -= 1
        return list(self.delegate.embed(text))

    def close(self) -> None:
        closer = getattr(self.delegate, "close", None)
        if callable(closer):
            closer()
class PgSessionMemoryProjector:
    """Project session-memory into the PgVectorStore.

    Validates target_profile ownership, embedding dimension and model,
    and verifies the stored chunk is ready after save.
    """

    def __init__(
        self,
        store: PgVectorStore,
        embed_provider: Any,
        *,
        chunk_embedder=None,
        allow_deferred_on_model_unavailable: bool = True,
        representation: str = "session_v1",
        segment_max_bytes: int = 4096,
    ) -> None:
        if representation not in {"session_v1", "segment_v1"}:
            raise ValueError("unsupported session-memory representation")
        if isinstance(segment_max_bytes, bool) or int(segment_max_bytes) <= 0:
            raise ValueError("segment_max_bytes must be positive")
        self._profile = validated_pg_embedding_profile(embed_provider)
        self._store = store
        self._embed = embed_provider
        self._chunk_embedder = chunk_embedder
        self._allow_deferred = bool(allow_deferred_on_model_unavailable)
        self._representation = representation
        self._segment_max_bytes = int(segment_max_bytes)
        self._cycle_cap_enabled = _embedding_cycle_cap_enabled()
        if self._cycle_cap_enabled:
            self._local_egress_remaining = _local_cycle_embedding_budget()
            if self._chunk_embedder is None:
                self._chunk_embedder = _CycleBudgetEmbedder(
                    self._embed, self._local_egress_remaining
                )
        else:
            self._local_egress_remaining = 0
        self.last_local_representation_receipt: dict[str, Any] | None = None
        self.last_local_identity_scheme: str | None = None
        self.last_local_identity_bypassed_rows: int = 0
        self.last_local_identity_resolution: str = ""
        self.last_segments_total = 0
        self.last_segments_reused = 0
        self.last_segments_embedded = 0

    @property
    def embedding_profile(self) -> str:
        return self._profile

    def project(self, *, target_profile: str, document: dict[str, Any]) -> str:
        self.last_local_identity_bypassed_rows = 0
        self.last_local_identity_resolution = ""
        self.last_local_representation_receipt = None
        self.last_segments_total = 0
        self.last_segments_reused = 0
        self.last_segments_embedded = 0
        assert_index_target_allowed(target_profile)

        body = str(document.get("body") or "")
        content_hash = str(document.get("content_hash") or "")
        if content_hash != sha256_hash(body):
            raise ValueError("PG content hash mismatch")
        session_id_hash = str(document.get("session_id_hash") or "")
        project = str(document.get("project") or "")
        provider = str(document.get("provider") or "unspecified")
        source_hash = str(document.get("source_hash") or "")
        # Preserve the source's observation time. Never fall back to now(): an
        # unknown age must stay unknown rather than masquerade as fresh.
        observed_raw = (
            document.get("observed_at_start")
            or document.get("observed_at_end")
            or document.get("materialized_at")
        )
        observed_at = _as_optional_datetime(observed_raw)
        assert_pg_text_safe(body, session_id_hash, project, provider, source_hash, content_hash)
        if self._representation == "segment_v1" and self._profile != LOCAL_EMBEDDING_PROFILE_ID:
            raise ValueError("segment_v1 requires the local embedding profile")
        if self._profile == LOCAL_EMBEDDING_PROFILE_ID:
            oversized = len(body.encode("utf-8")) > SESSION_CHUNK_STORAGE_MAX_BYTES
            if self._representation == "segment_v1" or oversized:
                if oversized and not tuple(document.get("conversation_views") or ()):
                    from ..session_memory.chunk_overlap import ChunkView

                    document = {
                        **document,
                        "conversation_views": (
                            ChunkView(
                                content_hash=content_hash,
                                turn_start_index=0,
                                turn_end_index=0,
                                part_index=1,
                                part_count=1,
                                char_start=0,
                                char_end=len(body),
                                redaction_version="",
                                text=body,
                            ),
                        ),
                    }
                return self._project_local_segments(
                    document=document,
                    session_id_hash=session_id_hash,
                    project=project,
                    provider=provider,
                    source_hash=source_hash,
                    content_hash=content_hash,
                    observed_at=observed_at,
                    requested_representation=(
                        "session_v1"
                        if oversized and self._representation == "session_v1"
                        else ""
                    ),
                )
            return self._project_local_profile(
                body=body,
                content_hash=content_hash,
                session_id_hash=session_id_hash,
                project=project,
                provider=provider,
                source_hash=source_hash,
                observed_at=observed_at,
            )
        embedding_model = getattr(self._embed, "model", "")
        embedding_size = getattr(self._embed, "size", 0)
        # len(text) is a cheap lower bound; only small strings need a byte count.
        chunked = len(body) > CHUNK_BYTES or len(body.encode("utf-8")) > CHUNK_BYTES
        embedding_profile = CHUNKED_PROFILE if chunked else self._profile
        embedding_revision = 2 if chunked else 1

        chunk_id = _derive_pg_chunk_id_impl(
            project=project,
            provider=provider,
            session_id_hash=session_id_hash,
            source_hash=source_hash,
            content_hash=content_hash,
            embedding_profile=embedding_profile,
        )
        if len(body.encode("utf-8")) > SESSION_CHUNK_STORAGE_MAX_BYTES:
            return self._project_oversized_gemini_chunks(
                body=body,
                content_hash=content_hash,
                session_id_hash=session_id_hash,
                project=project,
                provider=provider,
                source_hash=source_hash,
                observed_at=observed_at,
                base_chunk_id=chunk_id,
                embedding_model=embedding_model,
                embedding_size=embedding_size,
                embedding_revision=embedding_revision,
            )
        identity_lock = _pg_identity_lock(
            session_id_hash=session_id_hash, project=project, provider=provider,
            content_hash=content_hash, embedding_model=embedding_model,
        )

        def validate_identity(row: SessionChunk) -> None:
            if (row.session_id_hash, row.project, row.provider, row.content_hash,
                row.content_markdown, row.embedding_model) != (
                session_id_hash, project, provider, content_hash, body, embedding_model
            ):
                raise ValueError("PG chunk identity mismatch")

        def reuse_ready(row: SessionChunk | None) -> str | None:
            if row is None or row.embedding_state != "ready":
                return None
            if row.embedding_revision != embedding_revision:
                return None
            validate_identity(row)
            if row.embedding is None or len(row.embedding) != embedding_size:
                raise ValueError("PG ready chunk vector mismatch")
            return row.chunk_id

        reused = reuse_ready(self._store.get_chunk(chunk_id))
        if reused is not None:
            return reused
        reused = None if chunked else reuse_ready(
            self._store.find_ready_chunk_by_identity(
                session_id_hash=session_id_hash,
                project=project,
                provider=provider,
                content_hash=content_hash,
                embedding_model=embedding_model,
            )
        )
        if reused is not None:
            return reused

        # Validate embedding dimension
        if embedding_size <= 0:
            raise ValueError(f"embedding provider has invalid size: {embedding_size}")

        # Reuse above is private and causes no external egress, even if an
        # existing ready body contains credentials. It does not certify that
        # body's historical embedding provenance. Only new embedding is gated.
        # Reject, never redact: the unchanged body must match its content hash.
        assert_pg_embedding_egress_safe(body)
        if not self._cycle_cap_enabled:
            if chunked:
                if self._chunk_embedder is None:
                    raise ValueError("bounded PG chunk embedder is required for large input")
                vector = self._chunk_embedder.embed(body, content_hash=content_hash)
            else:
                vector = self._embed.embed(body)
        else:
            if self._chunk_embedder is None:
                raise ValueError("bounded PG chunk embedder is required")
            if chunked and isinstance(self._chunk_embedder, _CycleBudgetEmbedder):
                # The fallback forwards the whole body unsplit; storing its
                # vector under CHUNKED_PROFILE/revision 2 would fabricate
                # chunk-aggregated provenance. Require a chunk-capable
                # embedder, as in the non-cycle branch above.
                raise ValueError("bounded PG chunk embedder is required for large input")
            vector = self._chunk_embedder.embed(body, content_hash=content_hash)
        if len(vector) != embedding_size:
            raise ValueError(
                f"embedding returned {len(vector)} dims, expected {embedding_size}"
            )

        chunk = SessionChunk(
            chunk_id=chunk_id,
            session_id_hash=session_id_hash,
            project=project,
            provider=provider,
            chunk_index=0,
            content_markdown=body,
            content_hash=content_hash,
            embedding_state="ready",
            embedding=vector,
            embedding_model=embedding_model,
            embedding_revision=embedding_revision,
            observed_at=observed_at,
        )
        # Serialize this projection lane per identity, including the absent-row
        # case (a row lock alone cannot fence concurrent first inserts).
        with self._store.transaction() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
                    (identity_lock,),
                )
            concurrent = reuse_ready(self._store.get_chunk(chunk_id, conn=conn))
            if concurrent is not None:
                return concurrent
            concurrent = None if chunked else reuse_ready(
                self._store.find_ready_chunk_by_identity(
                    session_id_hash=session_id_hash,
                    project=project,
                    provider=provider,
                    content_hash=content_hash,
                    embedding_model=embedding_model,
                    conn=conn,
                )
            )
            if concurrent is not None:
                return concurrent
            self._store.insert_chunk(chunk, conn=conn)

        # Verify ready readback
        stored = self._store.get_chunk(chunk_id)
        if stored is None or stored.embedding_state != "ready":
            raise RuntimeError(
                f"chunk {chunk_id} not in ready state after insert"
            )

        validate_identity(stored)
        if stored.embedding is None or len(stored.embedding) != embedding_size:
            raise ValueError("PG ready chunk vector mismatch")
        return chunk_id

    def _project_oversized_gemini_chunks(
        self,
        *,
        body: str,
        content_hash: str,
        session_id_hash: str,
        project: str,
        provider: str,
        source_hash: str,
        observed_at: Any,
        base_chunk_id: str,
        embedding_model: str,
        embedding_size: int,
        embedding_revision: int,
    ) -> str:
        if self._chunk_embedder is None:
            raise ValueError("bounded PG chunk embedder is required for oversized input")
        assert_pg_embedding_egress_safe(body)
        pieces = split_oversized_utf8(body, max_bytes=SESSION_CHUNK_STORAGE_MAX_BYTES)
        if len(pieces) <= 1:
            raise ValueError("oversized PG input did not produce storage splits")
        part_hashes = [sha256_hash(piece) for piece in pieces]
        part_ids = [derived_chunk_id(base_chunk_id, index) for index in range(len(pieces))]

        def validate_piece(row: SessionChunk, piece: str, piece_hash: str) -> None:
            if (
                row.session_id_hash,
                row.project,
                row.provider,
                row.content_hash,
                row.content_markdown,
                row.embedding_model,
            ) != (session_id_hash, project, provider, piece_hash, piece, embedding_model):
                raise ValueError("PG split chunk identity mismatch")

        def reusable_piece(row: SessionChunk | None, piece: str, piece_hash: str) -> bool:
            if row is None:
                return False
            validate_piece(row, piece, piece_hash)
            return bool(
                row.embedding_state == "ready"
                and row.embedding_revision == embedding_revision
                and row.embedding is not None
                and len(row.embedding) == embedding_size
            )

        vectors: dict[str, list[float]] = {}
        session_usage = {"requested": 0}
        initial_rows = {part_id: self._store.get_chunk(part_id) for part_id in part_ids}
        for part_id, piece, piece_hash in zip(part_ids, pieces, part_hashes):
            if reusable_piece(initial_rows[part_id], piece, piece_hash):
                continue
            assert_pg_embedding_egress_safe(piece)
            embed_kwargs = {"content_hash": piece_hash}
            if isinstance(self._chunk_embedder, BoundedPgEmbedding):
                embed_kwargs["session_usage"] = session_usage
            vector = self._chunk_embedder.embed(piece, **embed_kwargs)
            if len(vector) != embedding_size:
                raise ValueError(
                    f"embedding returned {len(vector)} dims, expected {embedding_size}"
                )
            vectors[part_id] = vector

        identity_lock = _pg_identity_lock(
            session_id_hash=session_id_hash,
            project=project,
            provider=provider,
            content_hash=content_hash,
            embedding_model=embedding_model,
        )
        with self._store.transaction() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
                    (identity_lock,),
                )
            for index, (part_id, piece, piece_hash) in enumerate(zip(part_ids, pieces, part_hashes)):
                concurrent = self._store.get_chunk(part_id, conn=conn)
                if concurrent is not None:
                    validate_piece(concurrent, piece, piece_hash)
                    if reusable_piece(concurrent, piece, piece_hash):
                        continue
                vector = vectors.get(part_id)
                if vector is None:
                    raise ValueError("PG split chunk vector unavailable after concurrent mutation")
                self._store.insert_chunk(
                    SessionChunk(
                        chunk_id=part_id,
                        session_id_hash=session_id_hash,
                        project=project,
                        provider=provider,
                        chunk_index=0,
                        content_markdown=piece,
                        content_hash=piece_hash,
                        embedding_state="ready",
                        embedding=vector,
                        embedding_model=embedding_model,
                        embedding_revision=embedding_revision,
                        observed_at=observed_at,
                    ),
                    conn=conn,
                )

        for part_id, piece, piece_hash in zip(part_ids, pieces, part_hashes):
            stored = self._store.get_chunk(part_id)
            if stored is None or not reusable_piece(stored, piece, piece_hash):
                raise RuntimeError("PG split chunk missing or not ready after insert")
        return base_chunk_id

    def _project_local_segments(
        self,
        *,
        document: dict[str, Any],
        session_id_hash: str,
        project: str,
        provider: str,
        source_hash: str,
        content_hash: str,
        observed_at: Any,
        requested_representation: str = "",
    ) -> str:
        import json
        from types import SimpleNamespace

        from ..local_embedding.canonical import compute_input_hash
        from ..model_connectors import LOCAL_EMBEDDING_DIM, LOCAL_EMBEDDING_MODEL
        from ..postgres_store.outbox_worker import LocalEmbeddingOutboxWorker
        from ..postgres_store.pgvector_store import SessionChunk
        from ..session_memory.segments import build_segments
        from ..couchdb_source.document_model import sha256_hash
        from .pg_representation import build_local_segment_receipt_v4

        if getattr(self._embed, "size", 0) != LOCAL_EMBEDDING_DIM:
            raise ValueError("local embedding provider has invalid size")
        assert_pg_embedding_egress_safe(str(document.get("body") or ""))
        materialized = SimpleNamespace(
            session_id_hash=session_id_hash,
            project=project,
            provider=provider,
            conversation_views=tuple(document.get("conversation_views") or ()),
            tool_evidence_bodies=tuple(document.get("tool_evidence_bodies") or ()),
        )
        segments = build_segments(
            materialized,
            max_bytes=min(self._segment_max_bytes, SESSION_CHUNK_STORAGE_MAX_BYTES),
        )
        self.last_segments_total = len(segments)
        segment_ids: list[str] = [segment.segment_id for segment in segments]
        input_hash_by_id: dict[str, str] = {}

        def _input_hash_for(segment: Any) -> str:
            cached = input_hash_by_id.get(segment.segment_id)
            if cached is None:
                cached = compute_input_hash(segment.text)
                input_hash_by_id[segment.segment_id] = cached
            return cached

        def _load_rows_and_local_rows(ids: list[str]) -> tuple[dict[str, Any], dict[str, dict]]:
            chunk_bulk = getattr(self._store, "get_chunks_by_ids", None)
            if callable(chunk_bulk):
                rows = dict(chunk_bulk(ids))
            else:
                rows = {}
                for chunk_id in ids:
                    row = self._store.get_chunk(chunk_id)
                    if row is not None:
                        rows[chunk_id] = row
            existing_ids = [chunk_id for chunk_id in ids if chunk_id in rows]
            local_bulk = getattr(self._store, "get_local_embedding_rows", None)
            if callable(local_bulk):
                local_rows = dict(
                    local_bulk(
                        target_type="session_chunk",
                        target_ids=existing_ids,
                        embedding_profile=LOCAL_EMBEDDING_PROFILE_ID,
                    )
                )
            else:
                local_rows = {}
                for chunk_id in existing_ids:
                    local_row = self._store.get_local_embedding_row(
                        target_type="session_chunk",
                        target_id=chunk_id,
                        embedding_profile=LOCAL_EMBEDDING_PROFILE_ID,
                    )
                    if local_row is not None:
                        local_rows[chunk_id] = local_row
            return rows, local_rows

        initial_rows, initial_local_rows = _load_rows_and_local_rows(segment_ids)
        pending_work: list[tuple[Any, SessionChunk, bool]] = []
        for segment in segments:
            assert_pg_text_safe(segment.text, session_id_hash, project, provider, source_hash)
            assert_pg_embedding_egress_safe(segment.text)
            row = initial_rows.get(segment.segment_id)
            if row is not None and (
                row.session_id_hash != session_id_hash
                or row.project != project
                or row.provider != provider
                or row.content_markdown != segment.text
                or row.content_hash != segment.content_hash
            ):
                raise ValueError("PG segment identity conflict: row scope or body mismatch")
            local_row = initial_local_rows.get(segment.segment_id) if row is not None else None
            expected_input_hash = _input_hash_for(segment)
            ready = bool(
                row is not None
                and local_row is not None
                and local_row.get("state") == "ready"
                and local_row.get("source_content_hash") == segment.content_hash
                and local_row.get("input_hash") == expected_input_hash
                and local_row.get("vector") is not None
                and len(local_row["vector"]) == LOCAL_EMBEDDING_DIM
            )
            if ready:
                self.last_segments_reused += 1
            else:
                chunk = SessionChunk(
                    chunk_id=segment.segment_id,
                    session_id_hash=session_id_hash,
                    project=project,
                    provider=provider,
                    chunk_index=segment.segment_index,
                    content_markdown=segment.text,
                    content_hash=segment.content_hash,
                    embedding_model=LOCAL_EMBEDDING_MODEL,
                    embedding_state="pending",
                    embedding_revision=1,
                    observed_at=observed_at,
                )
                pending_work.append((segment, chunk, row is None))

        pending_ids: list[str] = []
        transaction_factory = getattr(self._store, "transaction", None)
        for batch in _batched(pending_work, 200):
            if callable(transaction_factory):
                with transaction_factory() as conn:
                    for segment, chunk, insert_only in batch:
                        _call_with_conn_if_supported(
                            self._store.insert_chunk_with_local_outbox,
                            chunk,
                            conn=conn,
                            profile_id=LOCAL_EMBEDDING_PROFILE_ID,
                            insert_only=insert_only,
                        )
                        pending_ids.append(segment.segment_id)
            else:
                for segment, chunk, insert_only in batch:
                    self._store.insert_chunk_with_local_outbox(
                        chunk,
                        profile_id=LOCAL_EMBEDDING_PROFILE_ID,
                        insert_only=insert_only,
                    )
                    pending_ids.append(segment.segment_id)

        if pending_ids and _defer_local_embedding_enabled():
            pending_set = set(pending_ids)
            bulk_dead_letters = getattr(self._store, "get_dead_letter_local_outbox_target_ids", None)
            if callable(bulk_dead_letters):
                from .pg_embedding_chunks import LocalEmbeddingTerminalFailure

                dead_ids = bulk_dead_letters(
                    target_type="session_chunk",
                    targets=[
                        {
                            "target_id": segment.segment_id,
                            "source_content_hash": segment.content_hash,
                            "input_hash": input_hash_by_id[segment.segment_id],
                        }
                        for segment in segments
                        if segment.segment_id in pending_set
                    ],
                    profile_id=LOCAL_EMBEDDING_PROFILE_ID,
                )
                self.last_local_representation_receipt = None
                for segment in segments:
                    if segment.segment_id in pending_set and segment.segment_id in dead_ids:
                        raise LocalEmbeddingTerminalFailure()
                # All pending chunks were durably inserted with their local
                # outbox rows above; embedding is deferred to the consumer.
                raise EmbeddingChunksPending(durable_deferred_enqueue=True)

            deferred_error = None
            for segment in segments:
                if segment.segment_id not in pending_set:
                    continue
                try:
                    self._raise_local_pending_or_terminal(
                        target_id=segment.segment_id,
                        content_hash=segment.content_hash,
                        input_hash=input_hash_by_id[segment.segment_id],
                    )
                except EmbeddingChunksPending as exc:
                    deferred_error = deferred_error or exc
            if deferred_error is not None:
                # Same durable-enqueue context as the bulk branch above: the
                # outbox inserts already committed before this classification.
                deferred_error.durable_deferred_enqueue = True
                raise deferred_error
            raise EmbeddingChunksPending(durable_deferred_enqueue=True)

        if self._cycle_cap_enabled:
            if pending_ids and self._local_egress_remaining > 0:
                segment_by_id = {segment.segment_id: segment for segment in segments}
                pending_costs = [
                    _local_embedding_actual_chunks(segment_by_id[pid].text)
                    for pid in pending_ids
                    if pid in segment_by_id
                ]
                # Claim only jobs whose cumulative actual chunk cost fits the
                # remaining budget; the rest stay pending for the next cycle.
                job_budget = 0
                cumulative = 0
                for cost in pending_costs:
                    if cumulative + cost > self._local_egress_remaining:
                        break
                    cumulative += cost
                    job_budget += 1
                claim_batch_size = _local_claim_batch_size()
                # ``remaining`` counts jobs (bounded repeated claims); the
                # chunk budget itself is charged per actual chunk below.
                remaining = job_budget
                cost_index = 0
                while remaining > 0:
                    worker = LocalEmbeddingOutboxWorker(
                        store=self._store,
                        embedding_fn=self._embed.embed,
                        batch_size=min(claim_batch_size, remaining),
                        lease_seconds=60,
                        embedding_profile=LOCAL_EMBEDDING_PROFILE_ID,
                    )
                    try:
                        worker.run_once()
                    finally:
                        attempted = int(getattr(worker, "last_batch_attempted", 0) or 0)
                        if attempted > 0:
                            charge = sum(pending_costs[cost_index:cost_index + attempted]) or attempted
                            self._local_egress_remaining = max(
                                0, self._local_egress_remaining - charge
                            )
                            cost_index += attempted
                    if attempted < 1:
                        break
                    remaining -= min(attempted, remaining)
                    if worker.last_batch_failed and not self._allow_deferred:
                        raise RuntimeError("local embedding model call failed during projection")
                    if attempted < worker.batch_size:
                        break
        else:
            for _ in pending_ids:
                worker = LocalEmbeddingOutboxWorker(
                    store=self._store,
                    embedding_fn=self._embed.embed,
                    batch_size=1,
                    lease_seconds=60,
                    embedding_profile=LOCAL_EMBEDDING_PROFILE_ID,
                )
                worker.run_once()
                if worker.last_batch_failed and not self._allow_deferred:
                    raise RuntimeError("local embedding model call failed during projection")

        stored_rows, stored_local_rows = _load_rows_and_local_rows(segment_ids)
        for segment in segments:
            stored = stored_rows.get(segment.segment_id)
            local_row = stored_local_rows.get(segment.segment_id)
            if (
                stored is None
                or stored.session_id_hash != session_id_hash
                or stored.project != project
                or stored.provider != provider
                or stored.content_markdown != segment.text
                or stored.content_hash != segment.content_hash
                or local_row is None
                or local_row.get("state") != "ready"
                or local_row.get("source_content_hash") != segment.content_hash
                or local_row.get("input_hash") != input_hash_by_id[segment.segment_id]
                or local_row.get("vector") is None
                or len(local_row["vector"]) != LOCAL_EMBEDDING_DIM
            ):
                self._raise_local_pending_or_terminal(
                    target_id=segment.segment_id,
                    content_hash=segment.content_hash,
                    input_hash=input_hash_by_id[segment.segment_id],
                )

        self.last_segments_embedded = len(pending_ids)
        digest = sha256_hash(json.dumps(segment_ids, ensure_ascii=False, separators=(",", ":")))
        self.last_local_representation_receipt = build_local_segment_receipt_v4(
            project=project,
            provider=provider,
            session_id_hash=session_id_hash,
            active_content_hash=content_hash,
            projected_source_hash=source_hash,
            representation_content_hash=content_hash,
            session_memory_knowledge_id=segment_ids[0],
            embedding_profile=LOCAL_EMBEDDING_PROFILE_ID,
            segment_ids=segment_ids,
            segment_content_hashes=[segment.content_hash for segment in segments],
            segment_set_digest=digest,
            requested_representation=requested_representation or None,
        )
        return segment_ids[0]

    def _raise_local_pending_or_terminal(
        self,
        *,
        target_id: str,
        content_hash: str,
        input_hash: str,
    ) -> None:
        """Classify a non-ready local row without turning a dead letter into pending.

        A dead-lettered job is terminal for the current source until an operator
        requeues it. A missing lookup is a programming/config error and is
        surfaced instead of being silently downgraded to pending.

        Every call site runs after the local outbox row was committed in the
        same transaction, so a retryable row is a durable deferred enqueue: the
        outbox consumer owns completion. It must be reported as verified
        progress, not as lock-contention/budget pending that enqueued nothing.
        """
        from .pg_embedding_chunks import (
            EmbeddingChunksPending,
            LocalEmbeddingTerminalFailure,
        )

        checker = getattr(self._store, "has_dead_letter_local_outbox", None)
        if checker is None:
            raise RuntimeError("local dead-letter lookup unavailable")
        terminal = bool(
            checker(
                target_type="session_chunk",
                target_id=target_id,
                profile_id=LOCAL_EMBEDDING_PROFILE_ID,
                source_content_hash=content_hash,
                input_hash=input_hash,
            )
        )
        self.last_local_representation_receipt = None
        if terminal:
            raise LocalEmbeddingTerminalFailure()
        raise EmbeddingChunksPending(durable_deferred_enqueue=True)

    def _project_local_profile(
        self,
        *,
        body: str,
        content_hash: str,
        session_id_hash: str,
        project: str,
        provider: str,
        source_hash: str,
        observed_at: Any,
    ) -> str:
        from .pg_representation import (
            LOCAL_SESSION_REPRESENTATION_KIND,
            build_local_representation_receipt_v3,
            derive_local_pg_chunk_id,
        )

        embedding_size = getattr(self._embed, "size", 0)
        if embedding_size != LOCAL_EMBEDDING_DIM:
            raise ValueError(f"local embedding provider has invalid size: {embedding_size}")

        assert_pg_embedding_egress_safe(body)
        input_text = canonical_session_input_v1(body)
        input_hash = canonical_input_hash_v1(input_text)
        body_bytes = len(body.encode("utf-8"))
        is_over_8k = body_bytes > CHUNK_BYTES

        legacy_v1_id = (
            _derive_pg_chunk_id_impl(
                project=project,
                provider=provider,
                session_id_hash=session_id_hash,
                source_hash=source_hash,
                content_hash=content_hash,
                embedding_profile=DEFAULT_EMBEDDING_PROFILE_ID,
            )
            if source_hash
            else ""
        )
        legacy_v2_id = (
            _derive_pg_chunk_id_impl(
                project=project,
                provider=provider,
                session_id_hash=session_id_hash,
                source_hash=source_hash,
                content_hash=content_hash,
                embedding_profile=CHUNKED_PROFILE,
            )
            if source_hash
            else ""
        )
        local_v1_id = (
            derive_local_pg_chunk_id(
                project=project,
                provider=provider,
                session_id_hash=session_id_hash,
                source_hash=source_hash,
                content_hash=content_hash,
                embedding_profile=LOCAL_EMBEDDING_PROFILE_ID,
            )
            if source_hash
            else ""
        )

        def _validate_row_scope_and_body(row: SessionChunk) -> None:
            if (
                row.session_id_hash,
                row.project,
                row.provider,
                row.content_hash,
                row.content_markdown,
            ) != (
                session_id_hash,
                project,
                provider,
                content_hash,
                body,
            ):
                raise ValueError("PG chunk identity conflict: row scope or body mismatch")

        with self._store.transaction() as conn:
            self._store.acquire_session_identity_lock(
                project=project,
                provider=provider,
                session_id_hash=session_id_hash,
                content_hash=content_hash,
                conn=conn,
            )
            scope_rows = self._store.find_session_chunks_by_natural_scope(
                session_id_hash=session_id_hash,
                project=project,
                provider=provider,
                content_hash=content_hash,
                conn=conn,
            )
            candidate_rows: dict[str, SessionChunk] = {
                srow.chunk_id: srow for srow in scope_rows
            }
            for cand_id in (legacy_v1_id, legacy_v2_id, local_v1_id):
                if cand_id and cand_id not in candidate_rows:
                    direct_row = self._store.get_chunk(cand_id, conn=conn)
                    if direct_row is not None:
                        candidate_rows[cand_id] = direct_row

            valid_rows: dict[str, SessionChunk] = {}
            for candidate_id, candidate in candidate_rows.items():
                try:
                    _validate_row_scope_and_body(candidate)
                except ValueError:
                    continue
                valid_rows[candidate_id] = candidate

            exact_legacy_matches = [
                cid for cid in (legacy_v1_id, legacy_v2_id) if cid and cid in valid_rows
            ]
            identity_resolution = ""
            if local_v1_id and local_v1_id in candidate_rows:
                chosen_id = local_v1_id
                identity_scheme = "local_v1"
                existing_parent = True
                if len(candidate_rows) > 1:
                    identity_resolution = "local_v1_preferred"
            elif len(exact_legacy_matches) == 1 and len(valid_rows) == 1:
                chosen_id = exact_legacy_matches[0]
                identity_scheme = "legacy_exact"
                existing_parent = True
            elif len(valid_rows) == 1 and not exact_legacy_matches and not is_over_8k:
                single_row = next(iter(valid_rows.values()))
                chosen_id = single_row.chunk_id
                identity_scheme = "legacy_reuse"
                existing_parent = True
            else:
                if not source_hash or not local_v1_id:
                    raise ValueError(
                        "PG chunk identity conflict: source_hash is required to create a new local_v1 chunk"
                    )
                chosen_id = local_v1_id
                identity_scheme = "local_v1"
                existing_parent = False
                if candidate_rows:
                    identity_resolution = "new_local_v1_over_unverifiable_legacy"

            self.last_local_identity_bypassed_rows = len(candidate_rows) - int(
                existing_parent
            )
            if existing_parent:
                _validate_row_scope_and_body(candidate_rows[chosen_id])
            self.last_local_identity_resolution = identity_resolution
            if identity_resolution:
                print(
                    "[pg-identity] "
                    f"resolution={identity_resolution} "
                    f"bypassed={self.last_local_identity_bypassed_rows}",
                    file=sys.stderr,
                )

            if existing_parent:
                outbox_id = self._store._enqueue_local_outbox_on(
                    conn,
                    target_type="session_chunk",
                    target_id=chosen_id,
                    source_content_hash=content_hash,
                    payload_text=input_text,
                    profile_id=LOCAL_EMBEDDING_PROFILE_ID,
                    acquire_locks=False,
                )
            else:
                new_chunk = SessionChunk(
                    chunk_id=chosen_id,
                    session_id_hash=session_id_hash,
                    project=project,
                    provider=provider,
                    chunk_index=0,
                    content_markdown=body,
                    content_hash=content_hash,
                    embedding_state="pending",
                    embedding=None,
                    embedding_model=LOCAL_EMBEDDING_MODEL,
                    embedding_revision=1,
                    observed_at=observed_at,
                )
                _, outbox_id = self._store.insert_chunk_with_local_outbox(
                    new_chunk,
                    conn=conn,
                    profile_id=LOCAL_EMBEDDING_PROFILE_ID,
                    already_locked_identity=True,
                )

        # Model call happens strictly outside the PG transaction.
        # If the model service is temporarily unavailable and deferred mode is enabled,
        # the parent row and durable local_embedding_outbox job remain committed.
        if (
            outbox_id is not None
            and not _defer_local_embedding_enabled()
            and callable(getattr(self._embed, "embed", None))
        ):
            # One job egresses as many canonical chunks as the body splits
            # into; only run inline when they all fit the remaining budget,
            # otherwise leave the durable outbox job pending for next cycle.
            actual_chunks = (
                _local_embedding_actual_chunks(body) if self._cycle_cap_enabled else 0
            )
            if not self._cycle_cap_enabled or actual_chunks <= self._local_egress_remaining:
                from ..postgres_store.outbox_worker import LocalEmbeddingOutboxWorker

                worker = LocalEmbeddingOutboxWorker(
                    store=self._store,
                    embedding_fn=self._embed.embed,
                    batch_size=1,
                    lease_seconds=60,
                    embedding_profile=LOCAL_EMBEDDING_PROFILE_ID,
                )
                try:
                    worker.run_once()
                finally:
                    if self._cycle_cap_enabled:
                        attempted = int(getattr(worker, "last_batch_attempted", 1) or 0)
                        if attempted > 0:
                            self._local_egress_remaining = max(
                                0,
                                self._local_egress_remaining - actual_chunks * attempted,
                            )
                if worker.last_batch_failed and not self._allow_deferred:
                    raise RuntimeError("local embedding model call failed during projection")

        stored = self._store.get_chunk(chosen_id)
        if stored is None:
            raise RuntimeError(f"chunk {chosen_id} missing after local projection commit")
        _validate_row_scope_and_body(stored)

        local_row = self._store.get_local_embedding_row(
            target_type="session_chunk",
            target_id=chosen_id,
            embedding_profile=LOCAL_EMBEDDING_PROFILE_ID,
        )
        if (
            local_row is None
            or local_row.get("state") != "ready"
            or local_row.get("source_content_hash") != content_hash
            or local_row.get("input_hash") != input_hash
        ):
            self._raise_local_pending_or_terminal(
                target_id=chosen_id,
                content_hash=content_hash,
                input_hash=input_hash,
            )

        self.last_local_identity_scheme = identity_scheme
        if source_hash:
            self.last_local_representation_receipt = build_local_representation_receipt_v3(
                representation_kind=LOCAL_SESSION_REPRESENTATION_KIND,
                project=project,
                provider=provider,
                session_id_hash=session_id_hash,
                active_content_hash=content_hash,
                projected_source_hash=source_hash,
                representation_content_hash=content_hash,
                session_memory_knowledge_id=chosen_id,
                identity_scheme=identity_scheme,
                embedding_profile=LOCAL_EMBEDDING_PROFILE_ID,
                input_hash=input_hash,
            )
        else:
            self.last_local_representation_receipt = None
        return chosen_id

    def exempt_from_cycle_budget(self) -> None:
        if not self._cycle_cap_enabled:
            return
        self._local_egress_remaining = max(self._local_egress_remaining, 1_000_000)
        embedder = getattr(self, "_chunk_embedder", None)
        if isinstance(embedder, _CycleBudgetEmbedder) or hasattr(embedder, "remaining"):
            embedder.remaining = max(int(getattr(embedder, "remaining", 0) or 0), 1_000_000)
        if hasattr(embedder, "session_budget"):
            embedder.session_budget = max(
                int(getattr(embedder, "session_budget", 0) or 0), 1_000_000
            )

    def close(self) -> None:
        if self._chunk_embedder is not None:
            self._chunk_embedder.close()
        embed_close = getattr(self._embed, "close", None)
        if callable(embed_close):
            embed_close()
