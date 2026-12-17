"""Local-profile PG identity conflict resolution tests."""

from __future__ import annotations

import json
from contextlib import contextmanager
from copy import deepcopy

import pytest

from agent_knowledge.couchdb_source.document_model import (
    INDEX_RECALL_PROFILE,
    sha256_hash,
)
from agent_knowledge.local_embedding.canonical import (
    canonical_input_hash_v1,
    canonical_session_input_v1,
    compute_input_hash,
)
from agent_knowledge.model_connectors import (
    DEFAULT_EMBEDDING_PROFILE_ID,
    LOCAL_EMBEDDING_DIM,
    LOCAL_EMBEDDING_MODEL,
    LOCAL_EMBEDDING_PROFILE_ID,
)
from agent_knowledge.postgres_store.pgvector_store import SessionChunk
from agent_knowledge.rag_ingress.pg_backfill import (
    PgSessionMemoryProjector,
    _derive_pg_chunk_id_impl,
)
from agent_knowledge.rag_ingress.pg_embedding_chunks import CHUNKED_PROFILE
from agent_knowledge.rag_ingress.pg_representation import (
    build_local_segment_receipt_v4,
    derive_local_pg_chunk_id,
    valid_local_pg_receipt_metadata,
)
from agent_knowledge.session_memory.chunk_overlap import ChunkView


class LocalEmbedProvider:
    size = LOCAL_EMBEDDING_DIM
    model = LOCAL_EMBEDDING_MODEL


class SegmentEmbedProvider(LocalEmbedProvider):
    def __init__(self) -> None:
        self.calls = 0

    def embed(self, text: str) -> list[float]:
        self.calls += 1
        return [0.25] * self.size


class InMemoryLocalPgStore:
    def __init__(self) -> None:
        self.rows: dict[str, SessionChunk] = {}
        self.local_embeddings: dict[str, dict] = {}
        self.insert_count = 0

    @contextmanager
    def transaction(self):
        yield self

    def acquire_session_identity_lock(self, **_kwargs) -> None:
        return None

    def find_session_chunks_by_natural_scope(
        self,
        *,
        session_id_hash: str,
        project: str,
        provider: str,
        content_hash: str,
        **_kwargs,
    ) -> list[SessionChunk]:
        return [
            row
            for row in self.rows.values()
            if (
                row.session_id_hash,
                row.project,
                row.provider,
                row.content_hash,
            )
            == (session_id_hash, project, provider, content_hash)
        ]

    def get_chunk(self, chunk_id: str, **_kwargs) -> SessionChunk | None:
        return self.rows.get(chunk_id)

    def _enqueue_local_outbox_on(self, *_args, **_kwargs) -> None:
        return None

    def insert_chunk_with_local_outbox(
        self,
        chunk: SessionChunk,
        **_kwargs,
    ) -> tuple[str, None]:
        self.rows[chunk.chunk_id] = chunk
        self.insert_count += 1
        self._set_ready_local_embedding(chunk)
        return chunk.chunk_id, None

    def get_local_embedding_row(
        self,
        *,
        target_type: str,
        target_id: str,
        embedding_profile: str,
    ) -> dict | None:
        assert target_type == "session_chunk"
        assert embedding_profile == LOCAL_EMBEDDING_PROFILE_ID
        return self.local_embeddings.get(target_id)

    def has_dead_letter_local_outbox(self, **_kwargs) -> bool:
        return False

    def seed_row(self, row: SessionChunk) -> None:
        self.rows[row.chunk_id] = row
        self._set_ready_local_embedding(row)

    def _set_ready_local_embedding(self, row: SessionChunk) -> None:
        input_hash = canonical_input_hash_v1(
            canonical_session_input_v1(row.content_markdown)
        )
        self.local_embeddings[row.chunk_id] = {
            "state": "ready",
            "source_content_hash": row.content_hash,
            "embedding_profile": LOCAL_EMBEDDING_PROFILE_ID,
            "content_hash": row.content_hash,
            "input_hash": input_hash,
            "embedding_state": "ready",
            "embedding": [0.0] * LOCAL_EMBEDDING_DIM,
        }


def _document(body: str = "synthetic local memory") -> dict[str, str]:
    return {
        "body": body,
        "content_hash": sha256_hash(body),
        "session_id_hash": sha256_hash("synthetic-session"),
        "source_hash": sha256_hash("synthetic-source"),
        "project": "synthetic-project",
        "provider": "synthetic-provider",
    }


def _row(
    chunk_id: str,
    document: dict[str, str],
    *,
    body: str | None = None,
) -> SessionChunk:
    return SessionChunk(
        chunk_id=chunk_id,
        session_id_hash=document["session_id_hash"],
        project=document["project"],
        provider=document["provider"],
        chunk_index=0,
        content_markdown=body if body is not None else document["body"],
        content_hash=document["content_hash"],
        embedding_state="ready",
        embedding=[0.0] * LOCAL_EMBEDDING_DIM,
        embedding_model=LOCAL_EMBEDDING_MODEL,
        embedding_revision=1,
        observed_at=None,
    )


def _identity_ids(document: dict[str, str]) -> tuple[str, str, str]:
    legacy_v1 = _derive_pg_chunk_id_impl(
        project=document["project"],
        provider=document["provider"],
        session_id_hash=document["session_id_hash"],
        source_hash=document["source_hash"],
        content_hash=document["content_hash"],
        embedding_profile=DEFAULT_EMBEDDING_PROFILE_ID,
    )
    legacy_v2 = _derive_pg_chunk_id_impl(
        project=document["project"],
        provider=document["provider"],
        session_id_hash=document["session_id_hash"],
        source_hash=document["source_hash"],
        content_hash=document["content_hash"],
        embedding_profile=CHUNKED_PROFILE,
    )
    local_v1 = derive_local_pg_chunk_id(
        project=document["project"],
        provider=document["provider"],
        session_id_hash=document["session_id_hash"],
        source_hash=document["source_hash"],
        content_hash=document["content_hash"],
    )
    return legacy_v1, legacy_v2, local_v1


def test_segment_projection_reuses_ready_rows_and_only_embeds_changed_tail(monkeypatch):
    class SegmentStore(InMemoryLocalPgStore):
        def insert_chunk_with_local_outbox(self, chunk: SessionChunk, **_kwargs):
            self.rows[chunk.chunk_id] = chunk
            self.insert_count += 1
            self.local_embeddings[chunk.chunk_id] = {
                "state": "pending",
                "source_content_hash": chunk.content_hash,
                "input_hash": compute_input_hash(chunk.content_markdown),
                "vector": None,
            }
            return chunk.chunk_id, self.insert_count

    class Worker:
        def __init__(self, *, store, embedding_fn, **_kwargs):
            self.store = store
            self.embedding_fn = embedding_fn
            self.last_batch_failed = False

        def run_once(self):
            pending = [
                chunk_id
                for chunk_id, local in self.store.local_embeddings.items()
                if local["state"] == "pending"
            ][: int(getattr(self, "batch_size", 1))]
            for chunk_id in pending:
                text = self.store.rows[chunk_id].content_markdown
                self.store.local_embeddings[chunk_id].update(
                    state="ready",
                    vector=self.embedding_fn(text),
                )
            self.last_batch_attempted = len(pending)
            return len(pending)

    monkeypatch.setattr(
        "agent_knowledge.postgres_store.outbox_worker.LocalEmbeddingOutboxWorker",
        Worker,
    )

    def view(index: int, text: str) -> ChunkView:
        return ChunkView(
            content_hash=sha256_hash(f"view-{index}-{text}"),
            turn_start_index=index,
            turn_end_index=index,
            part_index=1,
            part_count=1,
            char_start=0,
            char_end=len(text),
            redaction_version="test",
            text=text,
        )

    views = [view(index, chr(96 + index) * 70) for index in range(1, 4)]
    body = "synthetic session body with turns one two three"
    document = {
        **_document(body),
        "conversation_views": tuple(views),
        "tool_evidence_bodies": (),
    }
    store = SegmentStore()
    provider = SegmentEmbedProvider()
    projector = PgSessionMemoryProjector(
        store,
        provider,
        representation="segment_v1",
        segment_max_bytes=350,
    )

    projector.project(target_profile=INDEX_RECALL_PROFILE, document=document)
    original_rows = deepcopy(store.rows)
    original_ids = set(store.rows)
    assert projector.last_segments_total == 2
    assert projector.last_segments_reused == 0
    assert projector.last_segments_embedded == 2
    assert store.insert_count == 2
    assert provider.calls == 2

    projector.project(target_profile=INDEX_RECALL_PROFILE, document=document)
    assert projector.last_segments_reused == 2
    assert projector.last_segments_embedded == 0
    assert store.insert_count == 2
    assert provider.calls == 2
    assert store.rows == original_rows

    appended_document = {
        **document,
        "body": body + " and appended fourth turn",
        "content_hash": sha256_hash(body + " and appended fourth turn"),
        "source_hash": sha256_hash("synthetic-source-after-append"),
        "conversation_views": (*views, view(4, "d" * 70)),
    }
    projector.project(target_profile=INDEX_RECALL_PROFILE, document=appended_document)
    assert projector.last_segments_total == 2
    assert projector.last_segments_reused == 1
    assert projector.last_segments_embedded == 1
    assert store.insert_count == 3
    assert provider.calls == 3
    assert all(store.rows[chunk_id] == original_rows[chunk_id] for chunk_id in original_ids)


def test_segment_receipt_v4_binds_ordered_segment_ids():
    segment_ids = ["seg_" + "a" * 60, "seg_" + "b" * 60]
    digest = sha256_hash(
        json.dumps(segment_ids, ensure_ascii=False, separators=(",", ":"))
    )
    receipt = build_local_segment_receipt_v4(
        project="synthetic-project",
        provider="synthetic-provider",
        session_id_hash=sha256_hash("synthetic-session"),
        active_content_hash=sha256_hash("source-body"),
        projected_source_hash=sha256_hash("source-revision"),
        representation_content_hash=sha256_hash("source-body"),
        session_memory_knowledge_id=segment_ids[0],
        embedding_profile=LOCAL_EMBEDDING_PROFILE_ID,
        segment_ids=segment_ids,
        segment_content_hashes=[
            sha256_hash("segment a"),
            sha256_hash("segment b"),
        ],
        segment_set_digest=digest,
    )

    assert valid_local_pg_receipt_metadata(receipt)
    assert receipt["representation"] == "segment_v1"
    assert receipt["segment_ids"] == segment_ids
    assert receipt["segment_content_hashes"] == [
        sha256_hash("segment a"),
        sha256_hash("segment b"),
    ]
    assert receipt["segment_set_digest"] == digest
    assert receipt["session_memory_knowledge_id"] == segment_ids[0]
    assert not valid_local_pg_receipt_metadata(
        {**receipt, "segment_content_hashes": [sha256_hash("segment a")]}
    )
    assert not valid_local_pg_receipt_metadata(
        {
            **receipt,
            "segment_content_hashes": [sha256_hash("segment a"), "invalid"],
        }
    )
    assert not valid_local_pg_receipt_metadata(
        {
            **receipt,
            "segment_content_hashes": [
                sha256_hash("different segment a"),
                sha256_hash("segment b"),
            ],
        }
    )


@pytest.mark.parametrize(
    ("scenario", "expected_resolution", "expected_bypassed", "expected_inserts"),
    [
        ("large_nonderivable", "new_local_v1_over_unverifiable_legacy", 1, 1),
        ("multiple_natural", "new_local_v1_over_unverifiable_legacy", 2, 1),
        ("multiple_exact", "new_local_v1_over_unverifiable_legacy", 2, 1),
        ("local_and_legacy", "local_v1_preferred", 1, 0),
        ("exact_and_extra", "new_local_v1_over_unverifiable_legacy", 2, 1),
    ],
)
def test_ambiguous_local_identity_uses_or_creates_local_v1(
    scenario: str,
    expected_resolution: str,
    expected_bypassed: int,
    expected_inserts: int,
    capsys,
) -> None:
    body = "long " * 1800 if scenario == "large_nonderivable" else "synthetic local memory"
    document = _document(body)
    store = InMemoryLocalPgStore()
    legacy_v1, legacy_v2, local_v1 = _identity_ids(document)

    if scenario == "large_nonderivable":
        store.seed_row(_row("natural-large", document))
    elif scenario == "multiple_natural":
        store.seed_row(_row("natural-a", document))
        store.seed_row(_row("natural-b", document))
    elif scenario == "multiple_exact":
        store.seed_row(_row(legacy_v1, document))
        store.seed_row(_row(legacy_v2, document))
    elif scenario == "local_and_legacy":
        store.seed_row(_row(local_v1, document))
        store.seed_row(_row(legacy_v1, document))
    elif scenario == "exact_and_extra":
        store.seed_row(_row(legacy_v1, document))
        store.seed_row(_row("natural-extra", document))

    legacy_snapshot = {
        chunk_id: deepcopy(row)
        for chunk_id, row in store.rows.items()
        if chunk_id != local_v1
    }
    projector = PgSessionMemoryProjector(store, LocalEmbedProvider())

    first_id = projector.project(target_profile="session-memory", document=document)
    first_log = capsys.readouterr().err.strip()
    assert first_id == local_v1
    assert projector.last_local_identity_scheme == "local_v1"
    assert projector.last_local_identity_resolution == expected_resolution
    assert projector.last_local_identity_bypassed_rows == expected_bypassed
    assert store.insert_count == expected_inserts
    assert first_log == (
        "[pg-identity] "
        f"resolution={expected_resolution} bypassed={expected_bypassed}"
    )
    for chunk_id, row in legacy_snapshot.items():
        assert store.rows[chunk_id] == row

    second_id = projector.project(target_profile="session-memory", document=document)
    second_log = capsys.readouterr().err.strip()
    assert second_id == first_id
    assert projector.last_local_identity_resolution == "local_v1_preferred"
    assert projector.last_local_identity_bypassed_rows == expected_bypassed
    assert second_log == (
        "[pg-identity] "
        f"resolution=local_v1_preferred bypassed={expected_bypassed}"
    )
    assert store.insert_count == expected_inserts
    for chunk_id, row in legacy_snapshot.items():
        assert store.rows[chunk_id] == row
    receipt = projector.last_local_representation_receipt
    assert receipt is not None
    assert valid_local_pg_receipt_metadata(
        receipt,
        store=store,
        require_ready_vector=True,
    )


def test_nonchosen_body_mismatch_does_not_block_exact_legacy_reuse() -> None:
    document = _document()
    store = InMemoryLocalPgStore()
    legacy_v1, _, _local_v1 = _identity_ids(document)
    bad_row = _row("natural-bad", document, body="different body")
    exact_row = _row(legacy_v1, document)
    store.seed_row(bad_row)
    store.seed_row(exact_row)
    projector = PgSessionMemoryProjector(store, LocalEmbedProvider())

    chunk_id = projector.project(target_profile="session-memory", document=document)

    assert chunk_id == legacy_v1
    assert projector.last_local_identity_scheme == "legacy_exact"
    assert projector.last_local_identity_bypassed_rows == 1
    assert projector.last_local_identity_resolution == ""
    assert store.rows["natural-bad"] == bad_row


def test_chosen_local_v1_body_mismatch_still_fails_closed() -> None:
    document = _document()
    store = InMemoryLocalPgStore()
    _legacy_v1, _legacy_v2, local_v1 = _identity_ids(document)
    bad_local_row = _row(local_v1, document, body="different body")
    store.seed_row(bad_local_row)
    projector = PgSessionMemoryProjector(store, LocalEmbedProvider())

    with pytest.raises(ValueError, match="row scope or body mismatch"):
        projector.project(target_profile="session-memory", document=document)

    assert store.rows[local_v1] == bad_local_row


def test_small_single_verified_natural_row_remains_legacy_reuse() -> None:
    document = _document()
    store = InMemoryLocalPgStore()
    store.seed_row(_row("natural-verified", document))
    projector = PgSessionMemoryProjector(store, LocalEmbedProvider())

    chunk_id = projector.project(target_profile="session-memory", document=document)

    assert chunk_id == "natural-verified"
    assert projector.last_local_identity_scheme == "legacy_reuse"
    assert projector.last_local_identity_resolution == ""
    assert projector.last_local_identity_bypassed_rows == 0
    assert store.insert_count == 0
    assert projector.last_local_representation_receipt is not None
    assert valid_local_pg_receipt_metadata(
        projector.last_local_representation_receipt,
        store=store,
        require_ready_vector=True,
    )


def test_no_rows_creates_local_v1_without_conflict_resolution() -> None:
    document = _document()
    store = InMemoryLocalPgStore()
    projector = PgSessionMemoryProjector(store, LocalEmbedProvider())

    chunk_id = projector.project(target_profile="session-memory", document=document)

    assert chunk_id == _identity_ids(document)[2]
    assert projector.last_local_identity_scheme == "local_v1"
    assert projector.last_local_identity_resolution == ""
    assert projector.last_local_identity_bypassed_rows == 0
    assert store.insert_count == 1


def test_ambiguous_rows_still_require_source_hash_for_local_v1() -> None:
    document = _document()
    document["source_hash"] = ""
    store = InMemoryLocalPgStore()
    store.seed_row(_row("natural-a", document))
    store.seed_row(_row("natural-b", document))
    projector = PgSessionMemoryProjector(store, LocalEmbedProvider())

    with pytest.raises(ValueError, match="source_hash is required"):
        projector.project(target_profile="session-memory", document=document)

    assert store.insert_count == 0


def test_defer_local_embedding_enqueues_without_inline_worker(monkeypatch):
    from agent_knowledge.rag_ingress.pg_embedding_chunks import EmbeddingChunksPending

    class PendingSegmentStore(InMemoryLocalPgStore):
        def insert_chunk_with_local_outbox(self, chunk: SessionChunk, **_kwargs):
            self.rows[chunk.chunk_id] = chunk
            self.insert_count += 1
            self.local_embeddings[chunk.chunk_id] = {
                "state": "pending",
                "source_content_hash": chunk.content_hash,
                "input_hash": compute_input_hash(chunk.content_markdown),
                "vector": None,
            }
            return chunk.chunk_id, self.insert_count

    class CountingWorker:
        created = 0

        def __init__(self, **_kwargs):
            CountingWorker.created += 1

        def run_once(self):
            raise AssertionError("deferred mode must not run inline worker")

    monkeypatch.setattr(
        "agent_knowledge.postgres_store.outbox_worker.LocalEmbeddingOutboxWorker",
        CountingWorker,
    )
    monkeypatch.setenv("SESSION_MEMORY_DEFER_LOCAL_EMBEDDING", "1")

    def view(index: int, text: str) -> ChunkView:
        return ChunkView(
            content_hash=sha256_hash(f"defer-view-{index}-{text}"),
            turn_start_index=index,
            turn_end_index=index,
            part_index=1,
            part_count=1,
            char_start=0,
            char_end=len(text),
            redaction_version="test",
            text=text,
        )

    body = "deferred synthetic session body"
    document = {
        **_document(body),
        "conversation_views": (view(1, "a" * 70), view(2, "b" * 70)),
        "tool_evidence_bodies": (),
    }
    store = PendingSegmentStore()
    provider = SegmentEmbedProvider()
    projector = PgSessionMemoryProjector(
        store,
        provider,
        representation="segment_v1",
        segment_max_bytes=350,
    )

    with pytest.raises(EmbeddingChunksPending):
        projector.project(target_profile=INDEX_RECALL_PROFILE, document=document)

    assert CountingWorker.created == 0
    assert provider.calls == 0
    assert store.insert_count == 1
    assert len(store.local_embeddings) == 1
    assert all(row["state"] == "pending" for row in store.local_embeddings.values())
    assert all(row["vector"] is None for row in store.local_embeddings.values())


class PendingSessionProfileStore(InMemoryLocalPgStore):
    def __init__(self, *, dead_letter: bool = False) -> None:
        super().__init__()
        self.dead_letter = dead_letter
        self.outbox_enqueue_count = 0

    def insert_chunk_with_local_outbox(self, chunk: SessionChunk, **_kwargs):
        self.rows[chunk.chunk_id] = chunk
        self.insert_count += 1
        self.outbox_enqueue_count += 1
        input_text = canonical_session_input_v1(chunk.content_markdown)
        self.local_embeddings[chunk.chunk_id] = {
            "state": "pending",
            "source_content_hash": chunk.content_hash,
            "input_hash": canonical_input_hash_v1(input_text),
            "vector": None,
        }
        return chunk.chunk_id, self.insert_count

    def has_dead_letter_local_outbox(self, **_kwargs) -> bool:
        return self.dead_letter


def test_defer_local_embedding_session_v1_enqueues_without_inline_worker(monkeypatch):
    from agent_knowledge.rag_ingress.pg_embedding_chunks import EmbeddingChunksPending

    class CountingWorker:
        created = 0

        def __init__(self, **_kwargs):
            CountingWorker.created += 1

        def run_once(self):
            raise AssertionError("deferred session_v1 must not run inline worker")

    monkeypatch.setattr(
        "agent_knowledge.postgres_store.outbox_worker.LocalEmbeddingOutboxWorker",
        CountingWorker,
    )
    monkeypatch.setenv("SESSION_MEMORY_DEFER_LOCAL_EMBEDDING", "1")

    body = "small deferred session body"
    document = _document(body)
    store = PendingSessionProfileStore()
    provider = SegmentEmbedProvider()
    projector = PgSessionMemoryProjector(store, provider, representation="session_v1")

    with pytest.raises(EmbeddingChunksPending) as excinfo:
        projector.project(target_profile=INDEX_RECALL_PROFILE, document=document)

    # The local outbox row for this chunk is committed: the pending must be a
    # verified durable enqueue so the build guard counts it as progress.
    assert excinfo.value.durable_deferred_enqueue is True
    assert CountingWorker.created == 0
    assert provider.calls == 0
    assert store.insert_count == 1
    assert store.outbox_enqueue_count == 1
    assert len(store.local_embeddings) == 1
    assert all(row["state"] == "pending" for row in store.local_embeddings.values())
    assert all(row["vector"] is None for row in store.local_embeddings.values())


def test_defer_local_embedding_session_v1_preserves_dead_letter_terminal(monkeypatch):
    from agent_knowledge.rag_ingress.pg_embedding_chunks import LocalEmbeddingTerminalFailure

    class CountingWorker:
        created = 0

        def __init__(self, **_kwargs):
            CountingWorker.created += 1

    monkeypatch.setattr(
        "agent_knowledge.postgres_store.outbox_worker.LocalEmbeddingOutboxWorker",
        CountingWorker,
    )
    monkeypatch.setenv("SESSION_MEMORY_DEFER_LOCAL_EMBEDDING", "1")

    store = PendingSessionProfileStore(dead_letter=True)
    provider = SegmentEmbedProvider()
    projector = PgSessionMemoryProjector(store, provider, representation="session_v1")

    with pytest.raises(LocalEmbeddingTerminalFailure):
        projector.project(target_profile=INDEX_RECALL_PROFILE, document=_document("dead letter session body"))

    assert CountingWorker.created == 0
    assert provider.calls == 0
    assert store.outbox_enqueue_count == 1


def _batch_view(index: int) -> ChunkView:
    text = f"turn-{index:03d}-" + "x" * 70
    return ChunkView(
        content_hash=sha256_hash(f"batch-view-{index}-{text}"),
        turn_start_index=index,
        turn_end_index=index,
        part_index=1,
        part_count=1,
        char_start=0,
        char_end=len(text),
        redaction_version="test",
        text=text,
    )


def _batch_document(count: int) -> dict:
    body = "batch synthetic session body"
    return {
        **_document(body),
        "conversation_views": tuple(_batch_view(index) for index in range(count)),
        "tool_evidence_bodies": (),
    }


class _PendingSegmentStoreBase(InMemoryLocalPgStore):
    def __init__(self) -> None:
        super().__init__()
        self.per_chunk_reads = 0
        self.per_embedding_reads = 0
        self.per_dead_letter_reads = 0

    def insert_chunk_with_local_outbox(self, chunk: SessionChunk, **_kwargs):
        self.rows[chunk.chunk_id] = chunk
        self.insert_count += 1
        self.local_embeddings[chunk.chunk_id] = {
            "state": "pending",
            "source_content_hash": chunk.content_hash,
            "input_hash": compute_input_hash(chunk.content_markdown),
            "vector": None,
        }
        return chunk.chunk_id, self.insert_count

    def get_chunk(self, chunk_id: str, **_kwargs):
        self.per_chunk_reads += 1
        return super().get_chunk(chunk_id, **_kwargs)

    def get_local_embedding_row(self, **kwargs):
        self.per_embedding_reads += 1
        return super().get_local_embedding_row(**kwargs)

    def has_dead_letter_local_outbox(self, **kwargs) -> bool:
        self.per_dead_letter_reads += 1
        return False


class BulkRecordingSegmentStore(_PendingSegmentStoreBase):
    def __init__(self, *, dead_ids: set[str] | None = None) -> None:
        super().__init__()
        self.dead_ids = set(dead_ids or ())
        self.bulk_chunk_reads = 0
        self.bulk_embedding_reads = 0
        self.bulk_dead_letter_reads = 0
        self.transaction_calls = 0
        self.insert_connections = []

    @contextmanager
    def transaction(self):
        self.transaction_calls += 1
        yield self

    def get_chunks_by_ids(self, chunk_ids, **_kwargs):
        self.bulk_chunk_reads += 1
        return {chunk_id: self.rows[chunk_id] for chunk_id in chunk_ids if chunk_id in self.rows}

    def get_local_embedding_rows(self, *, target_ids, **_kwargs):
        self.bulk_embedding_reads += 1
        return {target_id: self.local_embeddings[target_id] for target_id in target_ids if target_id in self.local_embeddings}

    def get_dead_letter_local_outbox_target_ids(self, *, targets, **_kwargs):
        self.bulk_dead_letter_reads += 1
        return {
            str(item["target_id"])
            for item in targets
            if str(item.get("target_id") or "") in self.dead_ids
        }

    def insert_chunk_with_local_outbox(self, chunk: SessionChunk, **kwargs):
        self.insert_connections.append(kwargs.get("conn"))
        return super().insert_chunk_with_local_outbox(chunk, **kwargs)


def _run_deferred_segment_projection(store, document, monkeypatch):
    from agent_knowledge.rag_ingress.pg_embedding_chunks import EmbeddingChunksPending

    monkeypatch.setenv("SESSION_MEMORY_DEFER_LOCAL_EMBEDDING", "1")
    projector = PgSessionMemoryProjector(
        store,
        SegmentEmbedProvider(),
        representation="segment_v1",
        segment_max_bytes=300,
    )
    with pytest.raises(EmbeddingChunksPending):
        projector.project(target_profile=INDEX_RECALL_PROFILE, document=document)
    return projector


def test_segment_defer_bulk_path_matches_fallback_and_uses_bounded_batches(monkeypatch):
    document = _batch_document(205)
    fallback_store = _PendingSegmentStoreBase()
    bulk_store = BulkRecordingSegmentStore()

    fallback_projector = _run_deferred_segment_projection(fallback_store, document, monkeypatch)
    bulk_projector = _run_deferred_segment_projection(bulk_store, document, monkeypatch)

    assert bulk_projector.last_segments_total == 205
    assert bulk_projector.last_segments_total == fallback_projector.last_segments_total
    assert bulk_projector.last_segments_reused == fallback_projector.last_segments_reused == 0
    assert bulk_store.insert_count == fallback_store.insert_count == 205
    assert set(bulk_store.rows) == set(fallback_store.rows)
    assert {
        chunk_id: (row.content_hash, row.content_markdown)
        for chunk_id, row in bulk_store.rows.items()
    } == {
        chunk_id: (row.content_hash, row.content_markdown)
        for chunk_id, row in fallback_store.rows.items()
    }
    assert {
        chunk_id: (row["state"], row["source_content_hash"], row["input_hash"], row["vector"])
        for chunk_id, row in bulk_store.local_embeddings.items()
    } == {
        chunk_id: (row["state"], row["source_content_hash"], row["input_hash"], row["vector"])
        for chunk_id, row in fallback_store.local_embeddings.items()
    }

    assert fallback_store.per_chunk_reads == 205
    assert fallback_store.per_embedding_reads == 0
    assert fallback_store.per_dead_letter_reads == 205

    assert bulk_store.bulk_chunk_reads == 1
    assert bulk_store.bulk_embedding_reads == 1
    assert bulk_store.bulk_dead_letter_reads == 1
    assert bulk_store.per_chunk_reads == 0
    assert bulk_store.per_embedding_reads == 0
    assert bulk_store.per_dead_letter_reads == 0
    assert bulk_store.transaction_calls == 2
    assert len(bulk_store.insert_connections) == 205
    assert all(conn is bulk_store for conn in bulk_store.insert_connections)


def test_segment_defer_bulk_dead_letter_matches_fallback_terminal_order(monkeypatch):
    from agent_knowledge.rag_ingress.pg_embedding_chunks import (
        EmbeddingChunksPending,
        LocalEmbeddingTerminalFailure,
    )

    document = _batch_document(3)
    probe_store = _PendingSegmentStoreBase()
    _run_deferred_segment_projection(probe_store, document, monkeypatch)
    first_id = next(iter(probe_store.rows))

    bulk_store = BulkRecordingSegmentStore(dead_ids={first_id})
    monkeypatch.setenv("SESSION_MEMORY_DEFER_LOCAL_EMBEDDING", "1")
    projector = PgSessionMemoryProjector(
        bulk_store,
        SegmentEmbedProvider(),
        representation="segment_v1",
        segment_max_bytes=300,
    )
    with pytest.raises(LocalEmbeddingTerminalFailure):
        projector.project(target_profile=INDEX_RECALL_PROFILE, document=document)
    assert bulk_store.bulk_dead_letter_reads == 1
    assert bulk_store.per_dead_letter_reads == 0

    fallback_store = _PendingSegmentStoreBase()
    fallback_store.has_dead_letter_local_outbox = lambda **kwargs: kwargs["target_id"] == first_id
    monkeypatch.setenv("SESSION_MEMORY_DEFER_LOCAL_EMBEDDING", "1")
    fallback_projector = PgSessionMemoryProjector(
        fallback_store,
        SegmentEmbedProvider(),
        representation="segment_v1",
        segment_max_bytes=300,
    )
    with pytest.raises(LocalEmbeddingTerminalFailure):
        fallback_projector.project(target_profile=INDEX_RECALL_PROFILE, document=document)
    assert not isinstance(LocalEmbeddingTerminalFailure(), EmbeddingChunksPending)


def test_segment_bulk_reused_rows_match_fallback_counts(monkeypatch):
    class NoopWorker:
        def __init__(self, **_kwargs):
            self.last_batch_failed = False
            self.last_batch_attempted = 0

        def run_once(self):
            return 0

    monkeypatch.setattr(
        "agent_knowledge.postgres_store.outbox_worker.LocalEmbeddingOutboxWorker",
        NoopWorker,
    )

    class ReadySegmentStore(BulkRecordingSegmentStore):
        def insert_chunk_with_local_outbox(self, chunk: SessionChunk, **kwargs):
            self.rows[chunk.chunk_id] = chunk
            self.insert_count += 1
            self.insert_connections.append(kwargs.get("conn"))
            self.local_embeddings[chunk.chunk_id] = {
                "state": "ready",
                "source_content_hash": chunk.content_hash,
                "input_hash": compute_input_hash(chunk.content_markdown),
                "vector": [0.0] * LOCAL_EMBEDDING_DIM,
            }
            return chunk.chunk_id, self.insert_count

    document = _batch_document(3)
    store = ReadySegmentStore()
    projector = PgSessionMemoryProjector(
        store,
        SegmentEmbedProvider(),
        representation="segment_v1",
        segment_max_bytes=300,
    )
    projector.project(target_profile=INDEX_RECALL_PROFILE, document=document)
    assert projector.last_segments_total == 3

    store.bulk_chunk_reads = 0
    store.bulk_embedding_reads = 0
    store.per_chunk_reads = 0
    store.per_embedding_reads = 0
    store.transaction_calls = 0
    insert_count_before = store.insert_count

    monkeypatch.setenv("SESSION_MEMORY_DEFER_LOCAL_EMBEDDING", "1")
    projector.project(target_profile=INDEX_RECALL_PROFILE, document=document)

    assert projector.last_segments_reused == 3
    assert projector.last_segments_embedded == 0
    assert store.insert_count == insert_count_before
    assert store.transaction_calls == 0
    assert store.bulk_chunk_reads == 2
    assert store.bulk_embedding_reads == 2
    assert store.per_chunk_reads == 0
    assert store.per_embedding_reads == 0


def test_segment_bulk_identity_conflict_matches_fallback(monkeypatch):
    document = _batch_document(3)
    probe_store = _PendingSegmentStoreBase()
    _run_deferred_segment_projection(probe_store, document, monkeypatch)
    conflict_id = next(iter(probe_store.rows))
    conflict_template = probe_store.rows[conflict_id]

    def seeded_conflict(store):
        store.rows[conflict_id] = SessionChunk(
            chunk_id=conflict_template.chunk_id,
            session_id_hash=conflict_template.session_id_hash,
            project=conflict_template.project,
            provider=conflict_template.provider,
            chunk_index=conflict_template.chunk_index,
            content_markdown=conflict_template.content_markdown + "mutated",
            content_hash=conflict_template.content_hash,
            embedding_model=conflict_template.embedding_model,
            embedding_state="pending",
            embedding_revision=1,
            observed_at=conflict_template.observed_at,
        )

    outcomes = []
    for store in (_PendingSegmentStoreBase(), BulkRecordingSegmentStore()):
        seeded_conflict(store)
        monkeypatch.setenv("SESSION_MEMORY_DEFER_LOCAL_EMBEDDING", "1")
        projector = PgSessionMemoryProjector(
            store,
            SegmentEmbedProvider(),
            representation="segment_v1",
            segment_max_bytes=300,
        )
        with pytest.raises(ValueError, match="PG segment identity conflict"):
            projector.project(target_profile=INDEX_RECALL_PROFILE, document=document)
        outcomes.append((store.insert_count, projector.last_segments_reused))

    assert outcomes[0] == outcomes[1] == (0, 0)
