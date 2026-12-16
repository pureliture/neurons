"""PK-552 G4: legacy completion linkage, blocked terminal, exhausted cap."""

from __future__ import annotations

from agent_knowledge.couchdb_source import build_cli
from agent_knowledge.couchdb_source import document_model as dm
from agent_knowledge.couchdb_source.source_store import InMemoryCouchDBSourceStore
from agent_knowledge.llm_brain_core.runtime import (
    session_source_revision_from_couchdb_source,
)
from agent_knowledge.model_connectors import LOCAL_EMBEDDING_PROFILE_ID
from agent_knowledge.rag_ingress.pg_embedding_chunks import PG_INPUT_POLICY_VERSION
from agent_knowledge.session_memory.transcript_model import TranscriptChunk, TranscriptSession

PROJECT = "neurons"
PROVIDER = "claude"


def _seed(store, raw_id):
    sid = dm.build_session_id_hash(PROVIDER, raw_id)
    session = TranscriptSession(
        session_id_hash=sid, provider=PROVIDER, project=PROJECT,
        started_at="2026-06-17T00:00:00Z",
    )
    store.put(dm.build_transcript_session_document(session=session))
    chunk = TranscriptChunk.from_text(
        chunk_id="chunk_00", session_id_hash=sid, provider=PROVIDER, project=PROJECT,
        turn_start_index=0, turn_end_index=0, text=f"body for {raw_id}",
    )
    chunk_doc = dm.build_conversation_chunk_document(chunk=chunk)
    store.put(chunk_doc)
    store.put(dm.build_coverage_manifest_document(
        session_id_hash=sid, provider=PROVIDER, project=PROJECT,
        conversation_chunk_count=1, tool_evidence_bundle_count=0,
        conversation_content_hashes=[chunk_doc["content_hash"]],
        tool_evidence_coverage_hashes=[],
        conversation_revision_tokens=[
            dm.build_source_revision_token(chunk_doc, material_hash_field="content_hash")
        ],
        observed_at_start=session.started_at, observed_at_end=session.started_at,
        project_authority={"project": PROJECT, "ambiguous": False,
                           "eligible_for_retirement": True},
    ))
    source_hash = session_source_revision_from_couchdb_source(
        session_id_hash=sid, source_store=store
    )
    return sid, str(chunk_doc["content_hash"]), source_hash


def _legacy_state(sid, *, active_content_hash, receipt_version=None, source_hash=""):
    state = dm.build_projection_state_document(
        session_id_hash=sid, provider=PROVIDER, project=PROJECT,
        projection_status=dm.ProjectionStatus.PROJECTED,
        projected_source_hash="",
        active_content_hash=active_content_hash,
    )
    if source_hash:
        state["source_hash"] = source_hash
    receipt = {
        "projection_status": dm.ProjectionStatus.PROJECTED,
        "active_content_hash": active_content_hash,
        "session_memory_knowledge_id": "pg-ref",
    }
    if receipt_version is not None:
        receipt["receipt_version"] = receipt_version
    state["backend_receipts"] = {"postgres_pgvector": receipt}
    return state


def _ready_true(**_kwargs):
    return True


def _projected_state(sid, *, source_hash, representation_content_hash):
    state = dm.build_projection_state_document(
        session_id_hash=sid, provider=PROVIDER, project=PROJECT,
        projection_status=dm.ProjectionStatus.PROJECTED,
        projected_source_hash=source_hash,
        active_content_hash=representation_content_hash,
    )
    # Legacy receipt shape under test: no active_content_hash anywhere, the
    # receipt carries only representation_content_hash.
    state["active_content_hash"] = ""
    state["backend_receipts"] = {
        "postgres_pgvector": {
            "projection_status": dm.ProjectionStatus.PROJECTED,
            "projected_source_hash": source_hash,
            "representation_content_hash": representation_content_hash,
            "session_memory_knowledge_id": "pg-ref",
        }
    }
    return state


def test_evaluate_probe_uses_representation_content_hash_not_source_hash():
    store = InMemoryCouchDBSourceStore()
    sid, chunk_hash, source_hash = _seed(store, "probe-representation-hash")
    store.put(_projected_state(
        sid, source_hash=source_hash, representation_content_hash=chunk_hash,
    ))
    seen = []

    def lookup(**kwargs):
        seen.append(kwargs)
        return kwargs.get("content_hash") == chunk_hash

    needs, _session = build_cli._evaluate_session_change(
        store, sid, project=PROJECT, provider=PROVIDER,
        ready_content_lookup=lookup,
    )
    assert needs is False
    assert seen
    assert seen[0]["content_hash"] == chunk_hash


def test_full_walk_reselects_when_pg_ready_row_missing():
    store = InMemoryCouchDBSourceStore()
    sid, chunk_hash, source_hash = _seed(store, "full-walk-missing-ready")
    store.put(_projected_state(
        sid, source_hash=source_hash, representation_content_hash=chunk_hash,
    ))
    selected = build_cli._select_sessions_needing_projection(
        store, limit=0, project=PROJECT, provider=PROVIDER,
        backend="postgres_pgvector",
        ready_content_lookup=lambda **_kwargs: False,
    )
    assert [row["session_id_hash"] for row in selected] == [sid]


def test_full_walk_missing_ready_row_still_respects_blocked_source_hash():
    store = InMemoryCouchDBSourceStore()
    sid, chunk_hash, source_hash = _seed(store, "full-walk-blocked-ready")
    state = _projected_state(
        sid, source_hash=source_hash, representation_content_hash=chunk_hash,
    )
    state["projection_attempt"] = {
        "postgres_pgvector": {
            "status": dm.ProjectionStatus.FAILED,
            "reason": "secret_egress_policy",
            "source_hash": source_hash,
            "policy_version": PG_INPUT_POLICY_VERSION,
        }
    }
    store.put(state)
    selected = build_cli._select_sessions_needing_projection(
        store, limit=0, project=PROJECT, provider=PROVIDER,
        backend="postgres_pgvector",
        ready_content_lookup=lambda **_kwargs: False,
    )
    assert selected == []


def test_legacy_receipt_from_older_source_hash_is_reselected():
    store = InMemoryCouchDBSourceStore()
    sid, chunk_hash, _src = _seed(store, "legacy-stale-content")
    store.put(_legacy_state(
        sid, active_content_hash=chunk_hash, source_hash="sha256:" + "c" * 64
    ))
    needs, _session = build_cli._evaluate_session_change(
        store, sid, project=PROJECT, provider=PROVIDER,
        ready_content_lookup=_ready_true,
    )
    assert needs is True


def test_legacy_receipt_without_ready_lookup_is_reselected():
    store = InMemoryCouchDBSourceStore()
    sid, chunk_hash, src = _seed(store, "legacy-no-lookup")
    store.put(_legacy_state(sid, active_content_hash=chunk_hash, source_hash=src))
    needs, _session = build_cli._evaluate_session_change(
        store, sid, project=PROJECT, provider=PROVIDER,
    )
    assert needs is True


def test_legacy_linked_receipt_is_complete():
    store = InMemoryCouchDBSourceStore()
    sid, chunk_hash, src = _seed(store, "legacy-linked")
    store.put(_legacy_state(sid, active_content_hash=chunk_hash, source_hash=src))
    needs, _session = build_cli._evaluate_session_change(
        store, sid, project=PROJECT, provider=PROVIDER,
        ready_content_lookup=_ready_true,
    )
    assert needs is False


def test_legacy_exception_respects_requested_representation():
    store = InMemoryCouchDBSourceStore()
    sid, chunk_hash, src = _seed(store, "legacy-segment-receipt")
    store.put(_legacy_state(
        sid, active_content_hash=chunk_hash, receipt_version=4, source_hash=src
    ))
    needs, _session = build_cli._evaluate_session_change(
        store, sid, project=PROJECT, provider=PROVIDER, representation="session_v1",
        ready_content_lookup=_ready_true,
    )
    assert needs is True


def test_legacy_exception_respects_requested_embedding_profile():
    store = InMemoryCouchDBSourceStore()
    sid, chunk_hash, src = _seed(store, "legacy-local-profile")
    store.put(_legacy_state(sid, active_content_hash=chunk_hash, source_hash=src))
    needs, _session = build_cli._evaluate_session_change(
        store, sid, project=PROJECT, provider=PROVIDER,
        embedding_profile=LOCAL_EMBEDDING_PROFILE_ID,
        ready_content_lookup=_ready_true,
    )
    assert needs is True


def test_blocked_current_source_hash_is_not_reselected_incrementally():
    store = InMemoryCouchDBSourceStore()
    sid, _chunk_hash, source_hash = _seed(store, "blocked-current")
    state = dm.build_projection_state_document(
        session_id_hash=sid, provider=PROVIDER, project=PROJECT,
        projection_status=dm.ProjectionStatus.PENDING,
    )
    state["projection_attempt"] = {
        "postgres_pgvector": {
            "status": dm.ProjectionStatus.FAILED,
            "reason": "secret_egress_policy",
            "source_hash": source_hash,
            "policy_version": PG_INPUT_POLICY_VERSION,
        }
    }
    store.put(state)
    needs, _session = build_cli._evaluate_session_change(
        store, sid, project=PROJECT, provider=PROVIDER,
    )
    assert needs is False


def test_full_walk_segment_receipt_checks_each_segment_ready_row():
    store = InMemoryCouchDBSourceStore()
    sid, _chunk_hash, source_hash = _seed(store, "full-walk-segment-ready")
    segment_ids = ["segment-a", "segment-b"]
    segment_hashes = ["sha256:" + "a" * 64, "sha256:" + "b" * 64]
    representation_hash = "sha256:" + "c" * 64
    state = dm.build_projection_state_document(
        session_id_hash=sid,
        provider=PROVIDER,
        project=PROJECT,
        projection_status=dm.ProjectionStatus.PROJECTED,
        session_memory_knowledge_id=segment_ids[0],
        active_content_hash=representation_hash,
        source_hash=source_hash,
        projected_source_hash=source_hash,
    )
    state["backend_receipts"] = {
        "postgres_pgvector_local": {
            LOCAL_EMBEDDING_PROFILE_ID: {
                "receipt_version": 4,
                "representation": "segment_v1",
                "projection_status": dm.ProjectionStatus.PROJECTED,
                "projected_source_hash": source_hash,
                "active_content_hash": representation_hash,
                "representation_content_hash": representation_hash,
                "session_memory_knowledge_id": segment_ids[0],
                "embedding_profile": LOCAL_EMBEDDING_PROFILE_ID,
                "segment_ids": segment_ids,
                "segment_content_hashes": segment_hashes,
            }
        }
    }
    store.put(state)
    expected = list(zip(segment_ids, segment_hashes))
    calls = []

    def lookup(**kwargs):
        pair = (kwargs["chunk_id"], kwargs["content_hash"])
        calls.append(pair)
        return pair in expected

    selected = build_cli._select_sessions_needing_projection(
        store,
        limit=0,
        project=PROJECT,
        provider=PROVIDER,
        backend="postgres_pgvector",
        embedding_profile=LOCAL_EMBEDDING_PROFILE_ID,
        representation="segment_v1",
        ready_content_lookup=lookup,
    )
    assert selected == []
    assert calls == expected


def test_full_walk_probes_representation_hash_before_active_hash():
    store = InMemoryCouchDBSourceStore()
    sid, _chunk_hash, source_hash = _seed(store, "full-walk-representation-hash")
    active_hash = "sha256:" + "a" * 64
    representation_hash = "sha256:" + "b" * 64
    state = dm.build_projection_state_document(
        session_id_hash=sid,
        provider=PROVIDER,
        project=PROJECT,
        projection_status=dm.ProjectionStatus.PROJECTED,
        session_memory_knowledge_id="masked-chunk",
        active_content_hash=active_hash,
        source_hash=source_hash,
        projected_source_hash=source_hash,
    )
    state["backend_receipts"] = {
        "postgres_pgvector": {
            "projection_status": dm.ProjectionStatus.PROJECTED,
            "projected_source_hash": source_hash,
            "active_content_hash": active_hash,
            "representation_content_hash": representation_hash,
            "session_memory_knowledge_id": "masked-chunk",
        }
    }
    store.put(state)
    calls = []

    def lookup(**kwargs):
        calls.append((kwargs["chunk_id"], kwargs["content_hash"]))
        return kwargs["chunk_id"] == "masked-chunk" and kwargs["content_hash"] == representation_hash

    selected = build_cli._select_sessions_needing_projection(
        store,
        limit=0,
        project=PROJECT,
        provider=PROVIDER,
        backend="postgres_pgvector",
        representation="session_v1",
        ready_content_lookup=lookup,
    )
    assert selected == []
    assert calls == [("masked-chunk", representation_hash)]


def test_full_walk_local_lane_uses_selected_receipt_chunk_id():
    store = InMemoryCouchDBSourceStore()
    sid, _chunk_hash, source_hash = _seed(store, "full-walk-local-session-receipt")
    local_hash = "sha256:" + "e" * 64
    remote_hash = "sha256:" + "f" * 64
    state = dm.build_projection_state_document(
        session_id_hash=sid,
        provider=PROVIDER,
        project=PROJECT,
        projection_status=dm.ProjectionStatus.PROJECTED,
        session_memory_knowledge_id="local-chunk",
        active_content_hash=local_hash,
        source_hash=source_hash,
        projected_source_hash=source_hash,
    )
    state["backend_receipts"] = {
        "postgres_pgvector": {
            "projection_status": dm.ProjectionStatus.PROJECTED,
            "projected_source_hash": source_hash,
            "active_content_hash": remote_hash,
            "representation_content_hash": remote_hash,
            "session_memory_knowledge_id": "remote-chunk",
        },
        "postgres_pgvector_local": {
            LOCAL_EMBEDDING_PROFILE_ID: {
                "projection_status": dm.ProjectionStatus.PROJECTED,
                "projected_source_hash": source_hash,
                "active_content_hash": local_hash,
                "representation_content_hash": local_hash,
                "session_memory_knowledge_id": "local-chunk",
            }
        },
    }
    store.put(state)
    calls = []

    def lookup(**kwargs):
        calls.append((kwargs["chunk_id"], kwargs["content_hash"]))
        return kwargs["chunk_id"] == "local-chunk" and kwargs["content_hash"] == local_hash

    selected = build_cli._select_sessions_needing_projection(
        store,
        limit=0,
        project=PROJECT,
        provider=PROVIDER,
        backend="postgres_pgvector",
        embedding_profile=LOCAL_EMBEDDING_PROFILE_ID,
        representation="session_v1",
        ready_content_lookup=lookup,
    )
    assert selected == []
    assert calls == [("local-chunk", local_hash)]


def test_full_walk_remote_lane_ignores_local_segment_receipt():
    store = InMemoryCouchDBSourceStore()
    sid, _chunk_hash, source_hash = _seed(store, "full-walk-mixed-lane-receipt")
    remote_hash = "sha256:" + "d" * 64
    state = dm.build_projection_state_document(
        session_id_hash=sid,
        provider=PROVIDER,
        project=PROJECT,
        projection_status=dm.ProjectionStatus.PROJECTED,
        session_memory_knowledge_id="remote-chunk",
        active_content_hash=remote_hash,
        source_hash=source_hash,
        projected_source_hash=source_hash,
    )
    state["backend_receipts"] = {
        "postgres_pgvector": {
            "projection_status": dm.ProjectionStatus.PROJECTED,
            "projected_source_hash": source_hash,
            "active_content_hash": remote_hash,
            "representation_content_hash": remote_hash,
            "session_memory_knowledge_id": "remote-chunk",
        },
        "postgres_pgvector_local": {
            LOCAL_EMBEDDING_PROFILE_ID: {
                "receipt_version": 4,
                "representation": "segment_v1",
                "projection_status": dm.ProjectionStatus.PROJECTED,
                "projected_source_hash": source_hash,
                "active_content_hash": "sha256:" + "e" * 64,
                "representation_content_hash": "sha256:" + "e" * 64,
                "session_memory_knowledge_id": "local-segment",
                "embedding_profile": LOCAL_EMBEDDING_PROFILE_ID,
                "segment_ids": ["local-segment", "local-segment-2"],
                "segment_content_hashes": [
                    "sha256:" + "f" * 64,
                    "sha256:" + "0" * 64,
                ],
            }
        },
    }
    store.put(state)
    calls = []

    def lookup(**kwargs):
        calls.append((kwargs["chunk_id"], kwargs["content_hash"]))
        return kwargs["chunk_id"] == "remote-chunk" and kwargs["content_hash"] == remote_hash

    selected = build_cli._select_sessions_needing_projection(
        store,
        limit=0,
        project=PROJECT,
        provider=PROVIDER,
        backend="postgres_pgvector",
        representation="session_v1",
        ready_content_lookup=lookup,
    )
    assert selected == []
    assert calls == [("remote-chunk", remote_hash)]


def test_exhausted_session_does_not_consume_full_walk_limit(tmp_path, monkeypatch):
    monkeypatch.setenv("SESSION_MEMORY_SELECTION_CHECKPOINT", str(tmp_path / "cp.json"))
    store = InMemoryCouchDBSourceStore()
    # InMemory iteration is sorted by _id; the exhausted session must sort
    # first so it would consume the walk limit before filtering (thread D).
    seeded = [_seed(store, "exhausted-a"), _seed(store, "unfinished-b")]
    seeded.sort(key=lambda item: item[0])
    (sid_a, _ah, source_a), (sid_b, _bh, _sb) = seeded
    state_a = dm.build_projection_state_document(
        session_id_hash=sid_a, provider=PROVIDER, project=PROJECT,
        projection_status=dm.ProjectionStatus.PENDING,
    )
    state_a["source_hash"] = source_a
    store.put(state_a)
    build_cli._write_selection_checkpoint(
        str(tmp_path / "cp.json"), "",
        pending_session_ids=[], full_walk_in_progress=False,
        embedding_profile="", representation="session_v1",
        exhausted_session_ids={sid_a: source_a},
    )
    selected = build_cli._select_sessions_for_cycle(
        store, limit=1, project=PROJECT, provider=PROVIDER,
        backend="postgres_pgvector", mode="full",
    )
    assert [row["session_id_hash"] for row in selected] == [sid_b]
