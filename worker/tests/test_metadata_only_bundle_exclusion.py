"""Typed terminal exclusion of hashless, bodyless tool_evidence_bundle rows.

Unit-only: in-memory CouchDB store, no live services and no document bodies in
the test output. A metadata-only stub is excluded with a reason code while the
rest of its session still projects; a body-bearing unhashed bundle stays
fail-closed.
"""

from __future__ import annotations

import contextlib
import io
import json
import os
from pathlib import Path
from unittest.mock import patch

import pytest

from agent_knowledge.couchdb_source import build_cli, document_model as dm
from agent_knowledge.couchdb_source import session_memory_materializer as nsm
from agent_knowledge.couchdb_source import source_revision as sr
from agent_knowledge.couchdb_source.source_store import InMemoryCouchDBSourceStore
from agent_knowledge.session_memory.transcript_model import TranscriptChunk, TranscriptSession

PROVIDER = "codex"
PROJECT = "neurons"
CHUNK_TEXT = "synthetic conversation body for exclusion tests"
REASON = "excluded_metadata_only_bundle"


def _seed(
    store: InMemoryCouchDBSourceStore,
    raw_id: str,
    *,
    bundle_fields: dict | None = None,
    with_bundle: bool = True,
    with_coverage: bool = True,
    coverage_bundle_count: int = 0,
) -> str:
    sid = dm.build_session_id_hash(PROVIDER, raw_id)
    session = TranscriptSession(
        session_id_hash=sid,
        provider=PROVIDER,
        project=PROJECT,
        started_at="2026-12-01T00:00:00Z",
        ended_at="2026-12-01T00:01:00Z",
    )
    session_doc = dm.build_transcript_session_document(session=session)
    store.put(session_doc)
    chunk = TranscriptChunk.from_text(
        chunk_id=f"chunk-{raw_id}",
        session_id_hash=sid,
        provider=PROVIDER,
        project=PROJECT,
        turn_start_index=0,
        turn_end_index=1,
        text=CHUNK_TEXT,
    )
    store.put(dm.build_conversation_chunk_document(chunk=chunk))
    if with_bundle:
        bundle = {
            "_id": dm.tool_evidence_bundle_doc_id(sid, 0),
            "doc_type": dm.SourceDocType.TOOL_EVIDENCE_BUNDLE,
            "session_id_hash": sid,
            "provider": PROVIDER,
            "project": PROJECT,
        }
        # The in-memory fields projection materialises absent fields as None;
        # seed the same scalar shape so both hash paths see one document.
        for field in sr._LEGACY_METADATA_FIELDS[dm.SourceDocType.TOOL_EVIDENCE_BUNDLE]:
            bundle.setdefault(field, None)
        if bundle_fields:
            bundle.update(bundle_fields)
        store._docs[bundle["_id"]] = bundle
    if with_coverage:
        source_hash = sr.resolve_active_source_revision(
            store=store, session_id_hash=sid
        ).source_hash
        session_doc["source_hash"] = source_hash
        store.put(session_doc)
        coverage = dm.build_coverage_manifest_document(
            session_id_hash=sid,
            provider=PROVIDER,
            project=PROJECT,
            conversation_chunk_count=1,
            tool_evidence_bundle_count=coverage_bundle_count,
            conversation_content_hashes=[chunk.content_hash],
            tool_evidence_coverage_hashes=[],
            observed_at_start=session.started_at,
            observed_at_end=session.ended_at,
        )
        coverage["source_hash"] = source_hash
        store.put(coverage)
    return sid


def test_metadata_only_bundle_is_excluded_and_other_member_still_projects() -> None:
    store = InMemoryCouchDBSourceStore()
    sid = _seed(store, "metadata-only-stub")

    resolved = sr.resolve_legacy_source_metadata(store=store, session_id_hash=sid)

    assert resolved is not None
    assert dict(resolved.excluded_document_counts) == {REASON: 1}
    assert resolved.tool_evidence_bundles == ()
    assert len(resolved.conversation_chunks) == 1
    assert resolved.source_hash

    materialized = nsm.materialize_session_memory(session_id_hash=sid, store=store)
    assert CHUNK_TEXT in materialized.body
    assert materialized.tool_evidence_bundle_count == 0
    assert dict(materialized.excluded_document_counts) == {REASON: 1}

    result = nsm.materialize_and_project(
        session_id_hash=sid,
        store=store,
        projector=nsm.RecordingSessionMemoryProjector(),
    )
    assert result["projection"]["status"] == dm.ProjectionStatus.PROJECTED
    assert dict(result["excluded_document_counts"]) == {REASON: 1}


def test_body_bearing_bundle_without_hash_stays_fail_closed() -> None:
    store = InMemoryCouchDBSourceStore()
    sid = _seed(
        store,
        "unhashed-body",
        bundle_fields={
            "body": "unhashed tool body",
            "part_index": 0,
            "part_count": 1,
            "evidence_index_start": 0,
            "evidence_index_end": 0,
        },
        with_coverage=False,
    )

    with pytest.raises(sr.SourceRevisionResolutionError, match="material hash"):
        sr.resolve_legacy_source_metadata(store=store, session_id_hash=sid)
    with pytest.raises(sr.SourceRevisionResolutionError):
        nsm.materialize_session_memory(session_id_hash=sid, store=store)


def test_normal_bundle_keeps_existing_behavior() -> None:
    store = InMemoryCouchDBSourceStore()
    sid = _seed(store, "normal-bundle", with_bundle=False)
    chunk = store.find_by_session(
        session_id_hash=sid, doc_type=dm.SourceDocType.CONVERSATION_CHUNK
    )[0]
    bundle = dm.build_tool_evidence_bundle_document(
        session_id_hash=sid,
        provider=PROVIDER,
        project=PROJECT,
        part_index=0,
        part_count=1,
        evidence_index_start=0,
        evidence_index_end=0,
        record_content_hashes=[chunk["content_hash"]],
        body="hashed tool body",
    )
    store.put(bundle)
    coverage = store.get(dm.coverage_manifest_doc_id(sid))
    assert coverage is not None
    coverage["tool_evidence_bundle_count"] = 1
    coverage["source_hash"] = sr.resolve_active_source_revision(
        store=store, session_id_hash=sid
    ).source_hash
    store.put(coverage)

    resolved = sr.resolve_legacy_source_metadata(store=store, session_id_hash=sid)
    assert resolved is not None
    assert not resolved.excluded_document_counts
    assert len(resolved.tool_evidence_bundles) == 1
    materialized = nsm.materialize_session_memory(session_id_hash=sid, store=store)
    assert materialized.tool_evidence_bundle_count == 1
    assert not materialized.excluded_document_counts


def _run_build(store: InMemoryCouchDBSourceStore, tmp_path: Path) -> dict:
    checkpoint = tmp_path / "checkpoint.json"
    approval = tmp_path / "approval.json"
    argv = ["--limit", "2", "--approval", str(approval)]
    approval.write_text(
        json.dumps(
            {
                "schema_version": "agent_knowledge_live_approval.v1",
                "operation": "couchdb_session_memory_build",
                "operator_approval": {"approved": True},
                "redaction_required": True,
                "rollback_or_abort_criteria": ["abort on error"],
                "timeout_seconds": 60,
                "command": {"argv": argv},
            }
        ),
        encoding="utf-8",
    )
    checkpoint.write_text(json.dumps({"schema_version": "build_checkpoint.v1"}), encoding="utf-8")
    env = {
        "COUCHDB_URL": "http://couchdb.test",
        "COUCHDB_USER": "",
        "COUCHDB_PASSWORD": "",
        "COUCHDB_DB": "transcript_source",
        "SESSION_MEMORY_PROJECTION_BACKEND": "postgres_pgvector",
        "SESSION_MEMORY_SELECTION_MODE": "full",
        "SESSION_MEMORY_SELECTION_CHECKPOINT": str(checkpoint),
        "LLM_BRAIN_LEDGER_PATH": str(tmp_path / "ledger.sqlite3"),
    }
    stdout, stderr = io.StringIO(), io.StringIO()
    with contextlib.ExitStack() as stack:
        stack.enter_context(patch.dict(os.environ, env, clear=True))
        stack.enter_context(patch("sys.stdout", stdout))
        stack.enter_context(patch("sys.stderr", stderr))
        stack.enter_context(
            patch(
                "agent_knowledge.couchdb_source.couchdb_http_store.CouchDBHttpSourceStore",
                lambda **kwargs: store,
            )
        )
        stack.enter_context(
            patch(
                "agent_knowledge.couchdb_source.build_cli._build_pg_projector",
                lambda environ: nsm.RecordingSessionMemoryProjector(),
            )
        )
        stack.enter_context(
            patch(
                "agent_knowledge.couchdb_source.build_cli._build_pg_dead_letter_lookup",
                lambda environ: None,
            )
        )
        code = build_cli.main(argv)
    assert code == 0, stderr.getvalue()
    return json.loads(stdout.getvalue().splitlines()[-1])


def test_run_report_records_excluded_bundle_count(tmp_path: Path) -> None:
    store = InMemoryCouchDBSourceStore()
    _seed(store, "reported-exclusion")

    report = _run_build(store, tmp_path)

    assert report["failed"] == 0
    assert report["projected"] == 1
    assert report["excluded_document_counts"] == {REASON: 1}
