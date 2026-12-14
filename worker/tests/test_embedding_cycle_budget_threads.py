"""PK-560 group 2: embedding cycle budget must count actual chunks sent."""

from __future__ import annotations

from contextlib import contextmanager

import pytest

from agent_knowledge.couchdb_source.document_model import INDEX_RECALL_PROFILE, sha256_hash
from agent_knowledge.model_connectors import DEFAULT_EMBEDDING_DIM, DEFAULT_EMBEDDING_MODEL
from agent_knowledge.rag_ingress.pg_backfill import PgSessionMemoryProjector
from agent_knowledge.rag_ingress.pg_embedding_chunks import CHUNK_BYTES, EmbeddingChunksPending
from agent_knowledge.session_memory.chunk_overlap import ChunkView
from test_embedding_transmission_cap import CappedStore, CappedWorker
from test_pg_backfill_local_identity import SegmentEmbedProvider, _document

WORKER = "agent_knowledge.postgres_store.outbox_worker.LocalEmbeddingOutboxWorker"


class RaisingWorker:
    """run_once records attempted jobs, then raises like a failed mark call."""

    attempted_on_raise = 1
    last_batch_attempted = 0
    last_batch_failed = 0
    batch_size = 1

    def __init__(self, *, store, embedding_fn, batch_size=1, **_kwargs) -> None:
        self.store = store
        self.embedding_fn = embedding_fn
        self.batch_size = batch_size

    def run_once(self, *, batch_size=None):
        self.last_batch_attempted = self.attempted_on_raise
        raise RuntimeError("boom")


def _views(texts: list[str]) -> dict:
    views = tuple(
        ChunkView(
            content_hash=sha256_hash(text),
            turn_start_index=index,
            turn_end_index=index,
            part_index=1,
            part_count=1,
            char_start=0,
            char_end=len(text),
            redaction_version="test",
            text=text,
        )
        for index, text in enumerate(texts)
    )
    return {
        **_document("synthetic session body"),
        "conversation_views": views,
        "tool_evidence_bodies": (),
    }


def test_session_v1_body_over_budget_chunks_is_deferred_unsent(monkeypatch) -> None:
    monkeypatch.setenv("PG_EMBEDDING_CYCLE_CAP_ENABLED", "1")
    monkeypatch.setenv("PG_EMBEDDING_CHUNKS_PER_CYCLE", "3")
    monkeypatch.setattr(WORKER, CappedWorker)
    store = CappedStore()
    provider = SegmentEmbedProvider()
    projector = PgSessionMemoryProjector(store, provider)
    body = "x" * 30_000  # 4 canonical chunks at 8192 bytes

    with pytest.raises(EmbeddingChunksPending):
        projector.project(target_profile=INDEX_RECALL_PROFILE, document=_document(body))

    assert provider.calls == 0
    assert projector._local_egress_remaining == 3


def test_segment_bodies_count_actual_chunks_not_jobs(monkeypatch) -> None:
    monkeypatch.setenv("PG_EMBEDDING_CYCLE_CAP_ENABLED", "1")
    monkeypatch.setenv("PG_EMBEDDING_CHUNKS_PER_CYCLE", "5")
    monkeypatch.setattr(WORKER, CappedWorker)
    store = CappedStore()
    provider = SegmentEmbedProvider()
    projector = PgSessionMemoryProjector(
        store, provider, representation="segment_v1", segment_max_bytes=20_000
    )
    texts = [f"segment {i} " + ("x" * 19_000) for i in range(3)]  # 3 chunks each

    with pytest.raises(EmbeddingChunksPending):
        projector.project(target_profile=INDEX_RECALL_PROFILE, document=_views(texts))

    assert provider.calls == 1  # only one 3-chunk segment fits in a budget of 5
    assert projector._local_egress_remaining == 2


def test_segment_run_once_exception_still_charges_attempted(monkeypatch) -> None:
    monkeypatch.setenv("PG_EMBEDDING_CYCLE_CAP_ENABLED", "1")
    monkeypatch.setenv("PG_EMBEDDING_CHUNKS_PER_CYCLE", "5")
    RaisingWorker.attempted_on_raise = 2
    monkeypatch.setattr(WORKER, RaisingWorker)
    store = CappedStore()
    provider = SegmentEmbedProvider()
    projector = PgSessionMemoryProjector(
        store, provider, representation="segment_v1", segment_max_bytes=80
    )
    document = _views([f"segment {i} " + ("x" * 64) for i in range(3)])

    with pytest.raises(RuntimeError, match="boom"):
        projector.project(target_profile=INDEX_RECALL_PROFILE, document=document)

    assert projector._local_egress_remaining == 3


def test_local_profile_run_once_exception_still_charges_attempted(monkeypatch) -> None:
    monkeypatch.setenv("PG_EMBEDDING_CYCLE_CAP_ENABLED", "1")
    monkeypatch.setenv("PG_EMBEDDING_CHUNKS_PER_CYCLE", "5")
    RaisingWorker.attempted_on_raise = 1
    monkeypatch.setattr(WORKER, RaisingWorker)
    store = CappedStore()
    provider = SegmentEmbedProvider()
    projector = PgSessionMemoryProjector(store, provider)

    with pytest.raises(RuntimeError, match="boom"):
        projector.project(
            target_profile=INDEX_RECALL_PROFILE,
            document=_document("synthetic local memory"),
        )

    assert projector._local_egress_remaining == 4


class _FakeCursor:
    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, *args, **kwargs):
        return None


class _FakeConn:
    def cursor(self):
        return _FakeCursor()


class _ChunkStore:
    def __init__(self) -> None:
        self.rows = {}

    def get_chunk(self, chunk_id, conn=None):
        return self.rows.get(chunk_id)

    def find_ready_chunk_by_identity(self, **_kwargs):
        return None

    @contextmanager
    def transaction(self):
        yield _FakeConn()

    def insert_chunk(self, chunk, conn=None):
        self.rows[chunk.chunk_id] = chunk


class _DefaultProvider:
    model = DEFAULT_EMBEDDING_MODEL
    size = DEFAULT_EMBEDDING_DIM

    def __init__(self) -> None:
        self.calls: list[str] = []

    def embed(self, text: str) -> list[float]:
        self.calls.append(text)
        return [0.5] * self.size


def _run_live_capture(tmp_path, monkeypatch, extra_argv: list[str]) -> dict:
    import json as _json

    import agent_knowledge.session_memory.dirty_session_memory_sync as sync
    import agent_knowledge.session_memory.neuron_session_memory as nsm
    from test_neuron_session_memory import _live_approval, _live_argv

    monkeypatch.setenv("RETIRED_INDEX_BRIDGE_API_KEY", "test-token")
    monkeypatch.setenv("PG_EMBEDDING_CYCLE_CAP_ENABLED", "1")
    monkeypatch.setenv("PG_EMBEDDING_CHUNKS_PER_CYCLE", "512")
    monkeypatch.setenv("PG_EMBEDDING_CHUNKS_PER_SESSION", "16")
    monkeypatch.setattr(sync, "resolve_dataset_id", lambda **kw: "ds-session-memory")
    argv = [*_live_argv(tmp_path), "--limit", "50", *extra_argv]
    captured: dict = {}

    def _stub(**kw):
        captured.update(kw)
        return {"seed": {"seeded_sessions": 0}, "build": {"status": "ok", "processed": 0}}

    monkeypatch.setattr(nsm, "run_neuron_session_memory_build_once", _stub)
    (tmp_path / "approval.json").write_text(_json.dumps(_live_approval(argv)), encoding="utf-8")
    assert nsm.main(argv) == 0
    return captured


@pytest.mark.parametrize(
    ("configured", "expected"),
    [(0, 32), (100, 32), (10, 10)],
)
def test_live_max_processed_per_run_is_cycle_capped(monkeypatch, tmp_path, configured, expected) -> None:
    captured = _run_live_capture(
        tmp_path, monkeypatch, ["--max-processed-per-run", str(configured)]
    )
    assert captured["config"].max_processed_per_run == expected
    assert captured["delivery_limit"] == 32


def test_cycle_budget_fallback_rejects_chunked_body(monkeypatch) -> None:
    monkeypatch.setenv("PG_EMBEDDING_CYCLE_CAP_ENABLED", "1")
    monkeypatch.setenv("PG_EMBEDDING_CHUNKS_PER_CYCLE", "512")
    provider = _DefaultProvider()
    projector = PgSessionMemoryProjector(_ChunkStore(), provider)  # no chunk_embedder
    body = "y" * (CHUNK_BYTES + 1)

    with pytest.raises(ValueError, match="bounded PG chunk embedder is required"):
        projector.project(target_profile=INDEX_RECALL_PROFILE, document=_document(body))

    assert provider.calls == []
