from __future__ import annotations

import hashlib
import logging

from agent_knowledge.postgres_store.pgvector_store import (
    PgVectorStore,
    SESSION_MEMORY_CHUNK_CONTENT_HASH_CORRECTED_EVENT,
    SessionChunk,
    session_memory_chunk_content_hash_correction_count,
)
from agent_knowledge.session_chunk_storage import (
    DEFAULT_MAX_BYTES,
    derived_chunk_id,
    split_oversized_utf8,
)


def _hash(text: str) -> str:
    return "sha256:" + hashlib.sha256(text.encode("utf-8")).hexdigest()


class FakeCursor:
    def __init__(self, conn):
        self.conn = conn
        self.next_row = None
        self.rowcount = 0

    def __enter__(self):
        return self

    def __exit__(self, *_exc):
        return False

    def execute(self, sql, params=None):
        self.next_row = None
        self.rowcount = 0
        if "INSERT INTO session_memory_chunks" in sql:
            self.conn.chunk_values[params[0]] = params
            self.rowcount = 1
        elif "SELECT outbox_id" in sql and "FROM embedding_outbox" in sql:
            self.next_row = None
        elif "INSERT INTO embedding_outbox" in sql:
            self.conn.outbox_id += 1
            self.conn.outbox_values.append(params)
            self.next_row = {"outbox_id": self.conn.outbox_id}
        return None

    def fetchone(self):
        return self.next_row


class FakeConnection:
    def __init__(self):
        self.chunk_values = {}
        self.outbox_values = []
        self.outbox_id = 0

    def cursor(self):
        return FakeCursor(self)


def _chunk(chunk_id: str, body: str, *, content_hash: str = "") -> SessionChunk:
    return SessionChunk(
        chunk_id=chunk_id,
        session_id_hash="sha256:" + "a" * 64,
        project="canonical-split-test",
        provider="test-provider",
        chunk_index=7,
        content_markdown=body,
        content_hash=content_hash,
    )


def test_normalize_computes_missing_content_hash_from_exact_utf8_body():
    body = "canonical 본문 ✓"
    normalized = PgVectorStore._normalize_chunk(_chunk("small", body))
    assert normalized.content_hash == _hash(body)


def test_insert_corrects_caller_hash_with_public_safe_warning_and_counter(caplog):
    body = "secret-canary-body-that-must-not-be-logged"
    conn = FakeConnection()
    store = PgVectorStore(connection=conn)
    before = session_memory_chunk_content_hash_correction_count()
    with caplog.at_level(logging.WARNING):
        returned = store.insert_chunk(_chunk("hash-mismatch", body, content_hash="sha256:" + "0" * 64))
    assert returned == "hash-mismatch"
    assert conn.chunk_values[returned][7] == _hash(body)
    assert store.session_memory_chunk_content_hash_corrections == 1
    assert session_memory_chunk_content_hash_correction_count() == before + 1
    assert SESSION_MEMORY_CHUNK_CONTENT_HASH_CORRECTED_EVENT in caplog.text
    assert body not in caplog.text
    assert "hash-mismatch" not in caplog.text
    assert "sha256:" + "0" * 64 not in caplog.text


def test_insert_splits_oversized_body_deterministically_and_preserves_small_id():
    conn = FakeConnection()
    store = PgVectorStore(connection=conn)
    small_body = "small canonical body"
    small_hash = _hash(small_body)
    assert store.insert_chunk(_chunk("small-root", small_body, content_hash=small_hash)) == "small-root"
    assert conn.chunk_values["small-root"][5] == small_body
    assert conn.chunk_values["small-root"][7] == small_hash

    body = ("0123456789가나다✓" * 40_000)[: DEFAULT_MAX_BYTES + 4097]
    expected_pieces = split_oversized_utf8(body, max_bytes=DEFAULT_MAX_BYTES)
    assert len(expected_pieces) > 1
    returned = store.insert_chunk(_chunk("oversized-root", body))

    assert returned == derived_chunk_id("oversized-root", 0)
    assert "oversized-root" not in conn.chunk_values
    stored = [
        conn.chunk_values[derived_chunk_id("oversized-root", index)]
        for index in range(len(expected_pieces))
    ]
    assert [row[5] for row in stored] == list(expected_pieces)
    assert "".join(row[5] for row in stored) == body
    assert all(len(row[5].encode("utf-8")) <= DEFAULT_MAX_BYTES for row in stored)
    assert [row[7] for row in stored] == [_hash(piece) for piece in expected_pieces]
    assert all(row[4] == 7 for row in stored)
    assert all(row[9] == "pending" for row in stored)
    assert len(conn.outbox_values) >= len(expected_pieces)
    outbox_payloads = [row[3] for row in conn.outbox_values[-len(expected_pieces):]]
    assert outbox_payloads == list(expected_pieces)


class ProjectorFakeCursor:
    def __enter__(self):
        return self

    def __exit__(self, *_exc):
        return False

    def execute(self, *_args):
        return None


class ProjectorFakeStore:
    def __init__(self):
        self.rows = {}

    def transaction(self):
        store = self

        class Tx:
            def __enter__(self):
                return store

            def __exit__(self, *_exc):
                return False

        return Tx()

    def cursor(self):
        return ProjectorFakeCursor()

    def get_chunk(self, chunk_id, **_kwargs):
        return self.rows.get(chunk_id)

    def insert_chunk(self, chunk, **_kwargs):
        self.rows[chunk.chunk_id] = chunk
        return chunk.chunk_id


class GeminiProvider:
    model = "gemini-embedding-2"
    size = 3072

    def embed(self, text):
        return [1.0] + [0.0] * (self.size - 1)


class BoundedEmbedder:
    def __init__(self):
        self.inputs = []

    def embed(self, text, *, content_hash):
        assert content_hash == _hash(text)
        self.inputs.append(text)
        return [1.0] + [0.0] * 3071


def test_gemini_projection_splits_oversized_body_into_ready_bounded_rows():
    from agent_knowledge.rag_ingress.pg_backfill import (
        PgSessionMemoryProjector,
        _derive_pg_chunk_id_impl,
    )
    from agent_knowledge.rag_ingress.pg_embedding_chunks import CHUNKED_PROFILE

    body = "x" * (DEFAULT_MAX_BYTES + 17)
    document = {
        "body": body,
        "content_hash": _hash(body),
        "session_id_hash": "sha256:" + "b" * 64,
        "source_hash": "sha256:" + "c" * 64,
        "project": "canonical-split-test",
        "provider": "test-provider",
    }
    store = ProjectorFakeStore()
    embedder = BoundedEmbedder()
    projector = PgSessionMemoryProjector(store, GeminiProvider(), chunk_embedder=embedder)

    root_id = projector.project(target_profile="session-memory", document=document)
    expected_root = _derive_pg_chunk_id_impl(
        project=document["project"],
        provider=document["provider"],
        session_id_hash=document["session_id_hash"],
        source_hash=document["source_hash"],
        content_hash=document["content_hash"],
        embedding_profile=CHUNKED_PROFILE,
    )
    assert root_id == expected_root
    pieces = split_oversized_utf8(body, max_bytes=DEFAULT_MAX_BYTES)
    assert len(pieces) == 2
    assert embedder.inputs == list(pieces)
    assert root_id not in store.rows
    rows = [store.rows[derived_chunk_id(root_id, index)] for index in range(len(pieces))]
    assert [row.content_markdown for row in rows] == list(pieces)
    assert [row.content_hash for row in rows] == [_hash(piece) for piece in pieces]
    assert all(len(row.content_markdown.encode("utf-8")) <= DEFAULT_MAX_BYTES for row in rows)
    assert all(row.embedding_state == "ready" for row in rows)

    embedder.inputs.clear()
    assert projector.project(target_profile="session-memory", document=document) == root_id
    assert embedder.inputs == []


def test_ready_lookup_accepts_contiguous_ready_split_family():
    from agent_knowledge.couchdb_source.build_cli import _ready_chunk_or_split_family_matches

    body = "y" * (DEFAULT_MAX_BYTES + 31)
    pieces = split_oversized_utf8(body, max_bytes=DEFAULT_MAX_BYTES)
    root_id = "z" * 64
    store = ProjectorFakeStore()
    for index, piece in enumerate(pieces):
        store.rows[derived_chunk_id(root_id, index)] = _chunk(
            derived_chunk_id(root_id, index),
            piece,
            content_hash=_hash(piece),
        )
        row = store.rows[derived_chunk_id(root_id, index)]
        row.embedding_state = "ready"
        row.embedding = [1.0]
        row.session_id_hash = "sha256:" + "d" * 64
        row.project = "canonical-split-test"
        row.provider = "test-provider"

    assert _ready_chunk_or_split_family_matches(
        store,
        chunk_id=root_id,
        content_hash=_hash(body),
        session_id_hash="sha256:" + "d" * 64,
        project="canonical-split-test",
        provider="test-provider",
    )
    missing_tail = ProjectorFakeStore()
    missing_tail.rows[derived_chunk_id(root_id, 0)] = store.rows[derived_chunk_id(root_id, 0)]
    assert not _ready_chunk_or_split_family_matches(
        missing_tail,
        chunk_id=root_id,
        content_hash=_hash(body),
        session_id_hash="sha256:" + "d" * 64,
        project="canonical-split-test",
        provider="test-provider",
    )


def test_authority_accepts_deterministic_split_part_for_v1_receipt(monkeypatch):
    from agent_knowledge.couchdb_source.document_model import ProjectionStatus, projection_state_doc_id
    from agent_knowledge.rag_ingress.couchdb_authority import CouchDBProjectionStateAuthorityResolver

    body = "q" * (DEFAULT_MAX_BYTES + 19)
    pieces = split_oversized_utf8(body, max_bytes=DEFAULT_MAX_BYTES)
    root_id = "f" * 64
    session_id_hash = "sha256:" + "e" * 64
    source_hash = "sha256:" + "1" * 64
    receipt = {
        "projection_status": ProjectionStatus.PROJECTED,
        "projected_source_hash": source_hash,
        "active_content_hash": _hash(body),
        "session_memory_knowledge_id": root_id,
        "provider": "test-provider",
        "project": "canonical-split-test",
        "materialized_at": "2026-12-08T00:00:00+00:00",
        "failure_reason": "",
    }
    state = dict(receipt)
    state["backend_receipts"] = {"postgres_pgvector": dict(receipt)}

    class StateStore:
        def get(self, doc_id):
            return state if doc_id == projection_state_doc_id(session_id_hash) else None

    monkeypatch.setattr(
        "agent_knowledge.rag_ingress.couchdb_authority.session_source_revision_from_couchdb_source",
        lambda **_kwargs: source_hash,
    )
    resolver = CouchDBProjectionStateAuthorityResolver(
        StateStore(),
        backend="postgres_pgvector",
    )
    hit = {
        "memory_id": derived_chunk_id(root_id, 0),
        "content_hash": _hash(pieces[0]),
        "session_id_hash": session_id_hash,
        "provider": "test-provider",
        "project": "canonical-split-test",
    }
    assert resolver.resolve(hit) is not None
    hit["memory_id"] = derived_chunk_id(root_id + "other", 0)
    assert resolver.resolve(hit) is None


def test_local_oversized_session_v1_falls_back_to_bounded_segment_receipt(monkeypatch):
    from agent_knowledge.local_embedding.canonical import compute_input_hash
    from agent_knowledge.model_connectors import (
        LOCAL_EMBEDDING_DIM,
        LOCAL_EMBEDDING_MODEL,
        LOCAL_EMBEDDING_PROFILE_ID,
    )
    from agent_knowledge.rag_ingress.pg_backfill import PgSessionMemoryProjector
    from agent_knowledge.rag_ingress.pg_representation import valid_local_pg_receipt_metadata

    class LocalProvider:
        size = LOCAL_EMBEDDING_DIM
        model = LOCAL_EMBEDDING_MODEL

        def embed(self, text):
            return [0.5] * LOCAL_EMBEDDING_DIM

    class LocalStore(ProjectorFakeStore):
        def __init__(self):
            super().__init__()
            self.local_embeddings = {}

        def acquire_session_identity_lock(self, **_kwargs):
            return None

        def find_session_chunks_by_natural_scope(self, **_kwargs):
            return []

        def insert_chunk_with_local_outbox(self, chunk, **_kwargs):
            self.rows[chunk.chunk_id] = chunk
            self.local_embeddings[chunk.chunk_id] = {
                "state": "ready",
                "source_content_hash": chunk.content_hash,
                "input_hash": compute_input_hash(chunk.content_markdown),
                "vector": [0.5] * LOCAL_EMBEDDING_DIM,
            }
            return chunk.chunk_id, 1

        def get_local_embedding_row(self, *, target_id, **_kwargs):
            return self.local_embeddings.get(target_id)

        def has_dead_letter_local_outbox(self, **_kwargs):
            return False

    class NoopWorker:
        def __init__(self, **_kwargs):
            self.last_batch_attempted = 0
            self.last_batch_failed = False

        def run_once(self):
            return 0

    monkeypatch.setattr(
        "agent_knowledge.postgres_store.outbox_worker.LocalEmbeddingOutboxWorker",
        NoopWorker,
    )
    body = "".join(f"local-oversized-{index} " for index in range(30_000))
    assert len(body.encode("utf-8")) > DEFAULT_MAX_BYTES
    document = {
        "body": body,
        "content_hash": _hash(body),
        "session_id_hash": "sha256:" + "9" * 64,
        "source_hash": "sha256:" + "8" * 64,
        "project": "canonical-split-test",
        "provider": "test-provider",
    }
    store = LocalStore()
    projector = PgSessionMemoryProjector(store, LocalProvider())

    first_id = projector.project(target_profile="session-memory", document=document)

    assert first_id in store.rows
    assert len(store.rows) > 1
    assert all(len(row.content_markdown.encode("utf-8")) <= DEFAULT_MAX_BYTES for row in store.rows.values())
    assert all(row.content_hash == _hash(row.content_markdown) for row in store.rows.values())
    receipt = projector.last_local_representation_receipt
    assert receipt is not None
    assert receipt["representation"] == "segment_v1"
    assert valid_local_pg_receipt_metadata(receipt, store=store, require_ready_vector=True)


def test_lightweight_storage_split_matches_canonical_utf8_chunking():
    from agent_knowledge.local_embedding.canonical import split_utf8_chunks_v1

    samples = [
        "abcdef" * 30,
        "가나다✓" * 40,
        "ascii-✓-한글-🙂" * 25,
    ]
    for text in samples:
        for max_bytes in (4, 7, 32, 128):
            if len(text.encode("utf-8")) <= max_bytes:
                continue
            assert split_oversized_utf8(text, max_bytes=max_bytes) == split_utf8_chunks_v1(
                text,
                max_chunk_bytes=max_bytes,
            )


def test_insert_with_local_outbox_splits_and_enqueues_each_piece():
    conn = FakeConnection()
    store = PgVectorStore(connection=conn)
    locks = []
    outbox = []

    def fake_locks(_conn, *, identity_parts_list, **_kwargs):
        locks.extend(tuple(parts) for parts in identity_parts_list)

    def fake_enqueue(_conn, *, target_id, source_content_hash, payload_text, **_kwargs):
        outbox.append((target_id, source_content_hash, payload_text))
        return len(outbox)

    store._acquire_local_locks_on = fake_locks
    store._enqueue_local_outbox_on = fake_enqueue
    body = "l" * (DEFAULT_MAX_BYTES + 23)
    pieces = split_oversized_utf8(body, max_bytes=DEFAULT_MAX_BYTES)

    returned, first_outbox_id = store.insert_chunk_with_local_outbox(
        _chunk("local-root", body),
        profile_id="local-test-profile",
    )

    assert returned == derived_chunk_id("local-root", 0)
    assert first_outbox_id == 1
    assert len(outbox) == len(pieces)
    assert [item[0] for item in outbox] == [
        derived_chunk_id("local-root", index) for index in range(len(pieces))
    ]
    assert [item[1] for item in outbox] == [_hash(piece) for piece in pieces]
    assert [item[2] for item in outbox] == list(pieces)
    assert len(locks) == len(pieces)
    assert all(
        conn.chunk_values[derived_chunk_id("local-root", index)][7] == _hash(piece)
        for index, piece in enumerate(pieces)
    )


def test_bounded_embedding_session_budget_is_shared_across_storage_pieces(tmp_path):
    import pytest

    from agent_knowledge.rag_ingress.pg_embedding_chunks import (
        BoundedPgEmbedding,
        EmbeddingChunksPending,
    )

    class TinyProvider:
        model = "tiny-embedding"
        size = 2

        def __init__(self):
            self.calls = 0

        def embed(self, text):
            self.calls += 1
            return [1.0, 1.0]

    provider = TinyProvider()
    bounded = BoundedPgEmbedding(
        provider,
        cache_path=str(tmp_path / "embedding-cache.sqlite3"),
        endpoint_scope="test",
        cycle_budget=10,
        session_budget=3,
    )
    first = "x" * 8200
    second = "y" * 8200
    third = "z" * 8200

    session_usage = {"requested": 0}
    bounded.embed(first, content_hash=_hash(first), session_usage=session_usage)
    assert provider.calls == 2
    with pytest.raises(EmbeddingChunksPending):
        bounded.embed(second, content_hash=_hash(second), session_usage=session_usage)
    assert provider.calls == 3

    bounded.embed(third, content_hash=_hash(third), session_usage={"requested": 0})
    assert provider.calls == 5


def test_oversized_gemini_projection_checks_egress_policy_before_boundary_split():
    import pytest
    from agent_knowledge.rag_ingress.pg_backfill import PgSessionMemoryProjector

    suffix = "_key=synthetic-value\n"
    prefix_len = DEFAULT_MAX_BYTES - len("\napi".encode("utf-8"))
    body = ("x" * prefix_len) + "\napi" + suffix
    pieces = split_oversized_utf8(body, max_bytes=DEFAULT_MAX_BYTES)
    assert len(pieces) == 2
    assert pieces[0].endswith("\napi")
    assert pieces[1].startswith("_key=")
    document = {
        "body": body,
        "content_hash": _hash(body),
        "session_id_hash": "sha256:" + "7" * 64,
        "source_hash": "sha256:" + "6" * 64,
        "project": "canonical-split-test",
        "provider": "test-provider",
    }
    store = ProjectorFakeStore()
    embedder = BoundedEmbedder()
    projector = PgSessionMemoryProjector(store, GeminiProvider(), chunk_embedder=embedder)

    with pytest.raises(ValueError, match="secret egress policy"):
        projector.project(target_profile="session-memory", document=document)
    assert embedder.inputs == []
    assert store.rows == {}


def test_oversized_local_fallback_checks_egress_policy_before_segment_split():
    import pytest
    from agent_knowledge.model_connectors import LOCAL_EMBEDDING_DIM, LOCAL_EMBEDDING_MODEL
    from agent_knowledge.rag_ingress.pg_backfill import PgSessionMemoryProjector

    class LocalProvider:
        size = LOCAL_EMBEDDING_DIM
        model = LOCAL_EMBEDDING_MODEL

        def embed(self, text):
            return [0.5] * LOCAL_EMBEDDING_DIM

    suffix = "_key=synthetic-value\n"
    prefix_len = DEFAULT_MAX_BYTES - len("\napi".encode("utf-8"))
    body = ("x" * prefix_len) + "\napi" + suffix
    document = {
        "body": body,
        "content_hash": _hash(body),
        "session_id_hash": "sha256:" + "5" * 64,
        "source_hash": "sha256:" + "4" * 64,
        "project": "canonical-split-test",
        "provider": "test-provider",
    }
    store = ProjectorFakeStore()
    projector = PgSessionMemoryProjector(store, LocalProvider())

    with pytest.raises(ValueError, match="secret egress policy"):
        projector.project(target_profile="session-memory", document=document)
    assert store.rows == {}


def test_insert_preserves_private_spool_provenance_and_rejects_raw_locator_path():
    import pytest

    conn = FakeConnection()
    store = PgVectorStore(connection=conn)
    chunk = SessionChunk(
        chunk_id="prov-root",
        session_id_hash="sha256:" + "a" * 64,
        project="canonical-split-test",
        provider="hermes",
        content_markdown="user: hi\n\nassistant: ok",
        source_status="source_locator_private_spool_only",
        source_locator_hash="",
    )
    assert store.insert_chunk(chunk) == "prov-root"
    assert conn.chunk_values["prov-root"][15] == "source_locator_private_spool_only"
    assert conn.chunk_values["prov-root"][16] == ""

    body = "p" * (DEFAULT_MAX_BYTES + 128)
    pieces = split_oversized_utf8(body, max_bytes=DEFAULT_MAX_BYTES)
    store.insert_chunk(
        SessionChunk(
            chunk_id="prov-split",
            session_id_hash="sha256:" + "a" * 64,
            project="canonical-split-test",
            provider="hermes",
            content_markdown=body,
            source_status="source_locator_private_spool_only",
            source_locator_hash="",
        )
    )
    for index in range(len(pieces)):
        part_row = conn.chunk_values[derived_chunk_id("prov-split", index)]
        assert part_row[15] == "source_locator_private_spool_only"
        assert part_row[16] == ""

    with pytest.raises(ValueError, match="source_locator_hash"):
        store.insert_chunk(
            SessionChunk(
                chunk_id="bad-locator",
                session_id_hash="sha256:" + "a" * 64,
                project="canonical-split-test",
                provider="hermes",
                content_markdown="user: hi",
                source_status="source_locator_private_spool_only",
                source_locator_hash="/Users/private/raw.jsonl",
            )
        )
