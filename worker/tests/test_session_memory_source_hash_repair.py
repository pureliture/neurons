from __future__ import annotations

from pathlib import Path

from agent_knowledge.couchdb_source import build_cli
from agent_knowledge.couchdb_source import document_model as dm
from agent_knowledge.couchdb_source.source_store import InMemoryCouchDBSourceStore
from agent_knowledge.llm_brain_core.runtime import session_source_revision_from_couchdb_source
from agent_knowledge.model_connectors import LOCAL_EMBEDDING_PROFILE_ID
from agent_knowledge.session_memory.transcript_model import TranscriptChunk, TranscriptSession

PROJECT = "neurons"
PROVIDER = "claude"


def _seed(store: InMemoryCouchDBSourceStore, raw_id: str, *, status: str = "") -> str:
    sid = dm.build_session_id_hash(PROVIDER, raw_id)
    session = TranscriptSession(
        session_id_hash=sid,
        provider=PROVIDER,
        project=PROJECT,
        started_at="2026-06-17T00:00:00Z",
    )
    store.put(dm.build_transcript_session_document(session=session))
    chunk = TranscriptChunk.from_text(
        chunk_id="chunk_00",
        session_id_hash=sid,
        provider=PROVIDER,
        project=PROJECT,
        turn_start_index=0,
        turn_end_index=0,
        text=f"body for {raw_id}",
    )
    chunk_doc = dm.build_conversation_chunk_document(chunk=chunk)
    store.put(chunk_doc)
    store.put(
        dm.build_coverage_manifest_document(
            session_id_hash=sid,
            provider=PROVIDER,
            project=PROJECT,
            conversation_chunk_count=1,
            tool_evidence_bundle_count=0,
            conversation_content_hashes=[chunk_doc["content_hash"]],
            tool_evidence_coverage_hashes=[],
            conversation_revision_tokens=[
                dm.build_source_revision_token(chunk_doc, material_hash_field="content_hash")
            ],
            observed_at_start=session.started_at,
            observed_at_end=session.started_at,
            project_authority={
                "project": PROJECT,
                "ambiguous": False,
                "eligible_for_retirement": True,
            },
        )
    )
    if status:
        source_hash = session_source_revision_from_couchdb_source(
            session_id_hash=sid, source_store=store
        )
        state = dm.build_projection_state_document(
            session_id_hash=sid,
            provider=PROVIDER,
            project=PROJECT,
            projection_status=status,
            projected_source_hash=(
                "sha256:" + "b" * 64
                if status == dm.ProjectionStatus.PROJECTED
                else source_hash
            ),
            active_content_hash="sha256:" + "a" * 64,
            source_hash=source_hash,
            failure_reason="boom" if status == dm.ProjectionStatus.FAILED else "",
        )
        if status == dm.ProjectionStatus.PROJECTED:
            state["backend_receipts"] = {
                "postgres_pgvector": {
                    "projection_status": status,
                    "projected_source_hash": "sha256:" + "b" * 64,
                }
            }
        store.put(state)
    return sid


def _source_hash(store, sid: str) -> str:
    return session_source_revision_from_couchdb_source(session_id_hash=sid, source_store=store)


def _checkpoint(tmp_path: Path, *, pending: list[str], attempts=None) -> Path:
    path = tmp_path / "selection-checkpoint.json"
    build_cli._write_selection_checkpoint(
        str(path),
        "0",
        pending_session_ids=pending,
        full_walk_in_progress=True,
        pending_attempts=attempts,
        embedding_profile="",
        representation="session_v1",
    )
    return path


def _cycle(store, *, limit: int = 10, ready_content_lookup=None, persist: bool = True) -> list[dict]:
    return build_cli._select_sessions_for_cycle(
        store,
        limit=limit,
        project=PROJECT,
        provider=PROVIDER,
        backend="postgres_pgvector",
        mode="incremental",
        ready_content_lookup=ready_content_lookup,
        persist=persist,
    )


def test_source_hash_drift_with_same_content_is_repaired_and_drained() -> None:
    store = InMemoryCouchDBSourceStore()
    sid = _seed(store, "drifted", status=dm.ProjectionStatus.PROJECTED)
    expected = _source_hash(store, sid)

    needs, _ = build_cli._evaluate_session_change(
        store,
        sid,
        project=PROJECT,
        provider=PROVIDER,
        ready_content_lookup=lambda **_: True,
    )
    repaired = store.get(dm.projection_state_doc_id(sid))

    assert needs is False
    assert repaired is not None
    assert repaired["projected_source_hash"] == expected
    assert repaired["backend_receipts"]["postgres_pgvector"]["projected_source_hash"] == expected


def test_source_hash_repair_only_updates_verified_lane_receipt() -> None:
    store = InMemoryCouchDBSourceStore()
    sid = _seed(store, "repair-lane-scope", status=dm.ProjectionStatus.PROJECTED)
    state = store.get(dm.projection_state_doc_id(sid))
    local_hash = "sha256:" + "c" * 64
    state["backend_receipts"]["postgres_pgvector_local"] = {
        LOCAL_EMBEDDING_PROFILE_ID: {
            "projection_status": dm.ProjectionStatus.PROJECTED,
            "projected_source_hash": "sha256:" + "b" * 64,
            "active_content_hash": local_hash,
            "representation_content_hash": local_hash,
            "segment_ids": ["local-segment"],
            "segment_content_hashes": ["sha256:" + "d" * 64],
        }
    }
    store.put(state)

    needs, _ = build_cli._evaluate_session_change(
        store,
        sid,
        project=PROJECT,
        provider=PROVIDER,
        ready_content_lookup=lambda **_: True,
    )
    repaired = store.get(dm.projection_state_doc_id(sid))

    assert needs is False
    assert repaired["backend_receipts"]["postgres_pgvector"]["projected_source_hash"] == _source_hash(store, sid)
    local = repaired["backend_receipts"]["postgres_pgvector_local"][LOCAL_EMBEDDING_PROFILE_ID]
    assert local["projected_source_hash"] == "sha256:" + "b" * 64
    assert local["active_content_hash"] == local_hash
    assert local["representation_content_hash"] == local_hash


def test_changed_content_stays_pending() -> None:
    store = InMemoryCouchDBSourceStore()
    sid = _seed(store, "changed", status=dm.ProjectionStatus.PROJECTED)

    needs, _ = build_cli._evaluate_session_change(
        store,
        sid,
        project=PROJECT,
        provider=PROVIDER,
        ready_content_lookup=lambda **_: False,
    )

    assert needs is True


def test_failed_session_stays_pending() -> None:
    store = InMemoryCouchDBSourceStore()
    sid = _seed(store, "failed", status=dm.ProjectionStatus.FAILED)

    pending = build_cli._resolve_pending_sessions(store, [sid], project=PROJECT, provider=PROVIDER)

    assert [row["session_id_hash"] for row in pending] == [sid]


def test_attempt_cap_is_persisted_and_exhausted_sessions_are_not_reselected(tmp_path: Path, monkeypatch) -> None:
    store = InMemoryCouchDBSourceStore()
    sid = _seed(store, "capped", status=dm.ProjectionStatus.FAILED)
    path = _checkpoint(tmp_path, pending=[sid], attempts={sid: 6})
    monkeypatch.setenv("SESSION_MEMORY_SELECTION_CHECKPOINT", str(path))

    first = _cycle(store)
    checkpoint = build_cli._read_selection_checkpoint(str(path))
    assert first == []
    assert checkpoint["pending_session_attempts"][sid] == 6
    assert sid in checkpoint["exhausted_session_ids"]

    second = _cycle(store)
    assert second == []


def test_ready_check_probes_current_content_not_stored_hash() -> None:
    # PK-559 (#420/#421/#423): a PG ready row for the previously projected
    # content must not mark a changed source as already projected.
    store = InMemoryCouchDBSourceStore()
    sid = _seed(store, "drifted-content", status=dm.ProjectionStatus.PROJECTED)
    state = store.get(dm.projection_state_doc_id(sid))

    stored_only = build_cli._ready_content_matches(
        store,
        lambda **kw: kw["content_hash"] == "sha256:" + "a" * 64,
        state,
        session_id_hash=sid,
        project=PROJECT,
        provider=PROVIDER,
    )
    assert stored_only is False

    from agent_knowledge.couchdb_source.session_memory_materializer import (
        materialize_session_memory,
    )

    current_hash = materialize_session_memory(session_id_hash=sid, store=store).content_hash
    current_only = build_cli._ready_content_matches(
        store,
        lambda **kw: kw["content_hash"] == current_hash,
        state,
        session_id_hash=sid,
        project=PROJECT,
        provider=PROVIDER,
    )
    assert current_only is True


def test_repair_re_reads_canonical_state_for_partial_full_walk_state() -> None:
    # PK-559 (#420 U3): partial find_by_type state must not be written back.
    store = InMemoryCouchDBSourceStore()
    sid = _seed(store, "partial", status=dm.ProjectionStatus.PROJECTED)
    expected = _source_hash(store, sid)
    canonical = store.get(dm.projection_state_doc_id(sid))
    partial = {
        "_id": canonical["_id"],
        "session_id_hash": sid,
        "projection_status": canonical["projection_status"],
        "backend_receipts": canonical["backend_receipts"],
    }

    assert build_cli._repair_projected_source_hash(store, partial, sid, expected) is True
    repaired = store.get(dm.projection_state_doc_id(sid))
    assert repaired["doc_type"] == canonical["doc_type"]
    assert repaired["projected_source_hash"] == expected


def test_recorded_source_hash_resolves_current_revision() -> None:
    # PK-559 (#420 VU): exhausted release must compare against the real
    # current source hash, not the stale projection_state.source_hash.
    store = InMemoryCouchDBSourceStore()
    sid = _seed(store, "recorded", status=dm.ProjectionStatus.PROJECTED)
    state = store.get(dm.projection_state_doc_id(sid))
    state["source_hash"] = "sha256:" + "c" * 64
    store.put(state)

    assert build_cli._recorded_source_hash(store, sid) == _source_hash(store, sid)


def test_dry_run_cycle_reports_repair_without_writing(tmp_path: Path, monkeypatch) -> None:
    # PK-559 (#420 Vd): persist=False must not let selection write CouchDB.
    store = InMemoryCouchDBSourceStore()
    sid = _seed(store, "dryrun", status=dm.ProjectionStatus.PROJECTED)
    path = _checkpoint(tmp_path, pending=[])
    monkeypatch.setenv("SESSION_MEMORY_SELECTION_CHECKPOINT", str(path))

    selected = _cycle(store, ready_content_lookup=lambda **_: True, persist=False)

    assert sid not in [row["session_id_hash"] for row in selected]
    state = store.get(dm.projection_state_doc_id(sid))
    assert state["projected_source_hash"] == "sha256:" + "b" * 64


def test_pg_missing_probe_uses_actual_scope_and_receipt_chunk() -> None:
    # PK-559 (#444 qw7O): empty CLI scope must not probe PG identity with "".
    store = InMemoryCouchDBSourceStore()
    sid = _seed(store, "scoped", status=dm.ProjectionStatus.PROJECTED)
    current = _source_hash(store, sid)
    state = store.get(dm.projection_state_doc_id(sid))
    state["projected_source_hash"] = current
    state["backend_receipts"]["postgres_pgvector"]["projected_source_hash"] = current
    state["backend_receipts"]["postgres_pgvector"]["session_memory_knowledge_id"] = "chunk_receipt_1"
    store.put(state)
    seen: dict = {}

    def probe(**kwargs):
        seen.update(kwargs)
        return True

    needs, _ = build_cli._evaluate_session_change(
        store, sid, project="", provider="", ready_content_lookup=probe
    )
    assert needs is False
    assert seen["project"] == PROJECT
    assert seen["provider"] == PROVIDER
    assert seen["chunk_id"] == "chunk_receipt_1"


def test_local_ready_lookup_uses_local_embedding_row() -> None:
    # PK-559 (#444 qw7R): local rows are ready in the local table while the
    # parent chunk stays pending/NULL, so identity checks must not require a
    # ready parent row.
    from agent_knowledge.model_connectors import LOCAL_EMBEDDING_PROFILE_ID

    class _LocalStore:
        def get_local_embedding_row(self, **_kwargs):
            return {
                "state": "ready",
                "vector": [0.1] * 4,
                "source_content_hash": "sha256:" + "d" * 64,
            }

        def find_ready_chunk_by_identity(self, **_kwargs):
            return None

    lookup = build_cli._build_ready_content_lookup(_LocalStore(), LOCAL_EMBEDDING_PROFILE_ID)
    base = {"session_id_hash": "sha256:" + "e" * 64, "project": PROJECT, "provider": PROVIDER}
    assert lookup(**base, content_hash="sha256:" + "d" * 64, chunk_id="chunk_local_1") is True
    assert lookup(**base, content_hash="sha256:" + "f" * 64, chunk_id="chunk_local_1") is False
    assert lookup(**base, content_hash="sha256:" + "d" * 64, chunk_id="") is False


def test_new_session_selected_after_completed_pending_drains(tmp_path: Path, monkeypatch) -> None:
    store = InMemoryCouchDBSourceStore()
    completed = _seed(store, "completed", status=dm.ProjectionStatus.PROJECTED)
    fresh = _seed(store, "fresh")
    path = _checkpoint(tmp_path, pending=[completed])
    monkeypatch.setenv("SESSION_MEMORY_SELECTION_CHECKPOINT", str(path))

    selected = _cycle(store, ready_content_lookup=lambda **_: True)

    assert [row["session_id_hash"] for row in selected] == [fresh]
