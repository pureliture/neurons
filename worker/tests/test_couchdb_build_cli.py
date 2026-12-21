"""Tests for the couchdb-session-memory-build CLI (build_cli.main).

Uses InMemoryCouchDBSourceStore seeded with synthetic sessions. Tests:
- dry-run: selects pending sessions and performs no projector writes
- live run requires a valid approval file (missing / unapproved -> fail-closed)
- live run with RecordingSessionMemoryProjector projects pending sessions
  and emits the expected JSON report
- idempotent re-run: already-projected sessions are skipped
"""
from __future__ import annotations

import json
import os
import sys
from io import StringIO
from pathlib import Path
from unittest.mock import patch

import pytest

from agent_knowledge.couchdb_source import build_cli
from agent_knowledge.couchdb_source import document_model as dm
from agent_knowledge.couchdb_source.build_cli import (
    BUILD_CLI_SCHEMA_VERSION,
    _close_if_supported,
    _explicit_target_set_digest,
    _select_sessions_for_cycle,
    _select_sessions_incremental,
    _select_sessions_needing_projection,
    main,
)
from agent_knowledge.couchdb_source.session_memory_materializer import (
    RecordingSessionMemoryProjector,
    _with_projection_attempt,
    materialize_and_project,
    materialize_session_memory,
    project_session_memory,
)
from agent_knowledge.rag_ingress.pg_embedding_chunks import PG_INPUT_POLICY_VERSION
from agent_knowledge.rag_ingress.pg_embedding_privacy import EGRESS_POLICY_ERROR
from agent_knowledge.couchdb_source.source_revision import (
    SourceRevisionCurrentnessLimitError,
    SourceRevisionResolutionError,
    active_source_origin_document_ids,
    activate_source_revision,
    build_revision_scoped_source_documents,
    resolve_active_source_revision,
)
from agent_knowledge.couchdb_source.source_store import (
    InMemoryCouchDBSourceStore,
    _apply_sort_spec,
)
from agent_knowledge.llm_brain_core.runtime import (
    session_source_revision_from_couchdb_source,
)
from agent_knowledge.session_memory.transcript_model import (
    TranscriptChunk,
    TranscriptSession,
)


# ---------------------------------------------------------------------------
# Test data helpers
# ---------------------------------------------------------------------------

def _build_synthetic_session(
    store: InMemoryCouchDBSourceStore,
    *,
    provider: str,
    project: str,
    raw_id: str,
    body: str = "user asked; assistant answered",
) -> str:
    """Seed one complete session (transcript_session + chunk + coverage). Returns session_id_hash."""
    sid = dm.build_session_id_hash(provider, raw_id)
    session = TranscriptSession(
        session_id_hash=sid,
        provider=provider,
        project=project,
        started_at="2026-06-17T00:00:00Z",
    )
    store.put(dm.build_transcript_session_document(session=session))
    chunk = TranscriptChunk.from_text(
        chunk_id="chunk_00",
        session_id_hash=sid,
        provider=provider,
        project=project,
        turn_start_index=0,
        turn_end_index=0,
        text=body,
    )
    chunk_doc = dm.build_conversation_chunk_document(chunk=chunk)
    store.put(chunk_doc)
    cov = dm.build_coverage_manifest_document(
        session_id_hash=sid,
        provider=provider,
        project=project,
        conversation_chunk_count=1,
        tool_evidence_bundle_count=0,
        conversation_content_hashes=[chunk_doc["content_hash"]],
        tool_evidence_coverage_hashes=[],
        conversation_revision_tokens=[
            dm.build_source_revision_token(
                chunk_doc,
                material_hash_field="content_hash",
            )
        ],
        observed_at_start=session.started_at,
        observed_at_end=session.started_at,
        project_authority={"project": project, "ambiguous": False, "eligible_for_retirement": True},
    )
    store.put(cov)
    return sid


def _build_current_only_active_session(
    store: InMemoryCouchDBSourceStore,
    *,
    provider: str,
    project: str,
    raw_id: str,
    body: str = "current-only source",
) -> str:
    """Seed an active corrective source without a canonical legacy session row."""

    sid = dm.build_session_id_hash(provider, raw_id)
    session = TranscriptSession(
        session_id_hash=sid,
        provider=provider,
        project=project,
        started_at="2026-06-17T00:00:00Z",
    )
    chunk = TranscriptChunk.from_text(
        chunk_id="chunk_00",
        session_id_hash=sid,
        provider=provider,
        project=project,
        turn_start_index=0,
        turn_end_index=0,
        text=body,
    )
    current_documents = build_revision_scoped_source_documents(
        documents=[
            dm.build_transcript_session_document(session=session),
            dm.build_conversation_chunk_document(chunk=chunk),
        ],
        source_snapshot_hash=dm.sha256_hash(f"current-only:{raw_id}"),
        scope_kind="current",
    )
    for document in current_documents:
        store.put_if_absent(document)
    activate_source_revision(
        store=store,
        session_id_hash=sid,
        source_document_ids=tuple(document["_id"] for document in current_documents),
    )
    return sid


def _mark_projected(
    store: InMemoryCouchDBSourceStore,
    sid: str,
    provider: str,
    project: str,
    *,
    include_pg_receipt: bool = True,
) -> None:
    """Mark a session as already projected (PROJECTED status)."""
    source_hash = session_source_revision_from_couchdb_source(
        session_id_hash=sid,
        source_store=store,
    )
    state = dm.build_projection_state_document(
        session_id_hash=sid,
        provider=provider,
        project=project,
        projection_status=dm.ProjectionStatus.PROJECTED,
        session_memory_knowledge_id="index-ref-fake",
        active_content_hash="sha256:" + "a" * 64,
    )
    state["source_hash"] = source_hash
    state["projected_source_hash"] = source_hash
    if include_pg_receipt:
        state["backend_receipts"] = {
            "postgres_pgvector": {
                "projection_status": dm.ProjectionStatus.PROJECTED,
                "projected_source_hash": source_hash,
                "session_memory_knowledge_id": "pg-ref-fake",
                "active_content_hash": "sha256:" + "a" * 64,
            }
        }
    store.put(state)


def _write_approval(tmp_path: Path, *, argv: list[str]) -> Path:
    payload = {
        "schema_version": "agent_knowledge_live_approval.v1",
        "operation": "couchdb_session_memory_build",
        "operator_approval": {"approved": True},
        "redaction_required": True,
        "rollback_or_abort_criteria": ["abort on error"],
        "timeout_seconds": 60,
        "command": {"argv": argv},
    }
    p = tmp_path / "approval.json"
    p.write_text(json.dumps(payload), encoding="utf-8")
    return p


class CountingGetStore(InMemoryCouchDBSourceStore):
    def __init__(self) -> None:
        super().__init__()
        self.get_count = 0

    def get(self, doc_id: str) -> dict | None:
        self.get_count += 1
        return super().get(doc_id)


class RecordingSelectionStore(InMemoryCouchDBSourceStore):
    def __init__(self) -> None:
        super().__init__()
        self.find_calls: list[dict] = []
        self.iter_calls: list[dict] = []
        self.iter_yield_counts: dict[str, int] = {}

    def find_by_type(
        self,
        doc_type: str,
        *,
        fields: list[str] | None = None,
        selector: dict | None = None,
        limit: int = 0,
        page_size: int = 10000,
        sort: list | None = None,
        use_index: str | list[str] = "",
        allow_fallback: bool = True,
    ) -> list[dict]:
        if not allow_fallback and not use_index:
            raise ValueError("allow_fallback=False requires use_index")
        self._record_call(self.find_calls, doc_type, fields, selector, limit, page_size)
        docs = self._matching_docs(doc_type, selector=selector, fields=fields)
        if sort:
            docs = _apply_sort_spec(docs, sort)
        return docs[:limit] if limit > 0 else docs

    def iter_by_type(
        self,
        doc_type: str,
        *,
        fields: list[str] | None = None,
        selector: dict | None = None,
        limit: int = 0,
        page_size: int = 10000,
        sort: list | None = None,
        use_index: str | list[str] = "",
        allow_fallback: bool = True,
    ):
        if not allow_fallback and not use_index:
            raise ValueError("allow_fallback=False requires use_index")
        self._record_call(self.iter_calls, doc_type, fields, selector, limit, page_size)
        docs = self._matching_docs(doc_type, selector=selector, fields=fields)
        if sort:
            docs = _apply_sort_spec(docs, sort)
        yielded = 0
        for doc in docs:
            if limit > 0 and yielded >= limit:
                break
            yielded += 1
            self.iter_yield_counts[doc_type] = self.iter_yield_counts.get(doc_type, 0) + 1
            yield doc

    def _matching_docs(
        self,
        doc_type: str,
        *,
        selector: dict | None = None,
        fields: list[str] | None = None,
    ) -> list[dict]:
        selector = selector or {}
        docs: list[dict] = []
        for doc in sorted(self._docs.values(), key=lambda item: str(item.get("_id") or "")):
            if doc.get("doc_type") != doc_type:
                continue
            if any(doc.get(key) != value for key, value in selector.items()):
                continue
            docs.append({field: doc.get(field) for field in fields} if fields else dict(doc))
        return docs

    @staticmethod
    def _record_call(
        calls: list[dict],
        doc_type: str,
        fields: list[str] | None,
        selector: dict | None,
        limit: int,
        page_size: int,
    ) -> None:
        calls.append(
            {
                "doc_type": doc_type,
                "fields": fields,
                "selector": selector,
                "limit": limit,
                "page_size": page_size,
            }
        )


# ---------------------------------------------------------------------------
# Helper that runs main() with an InMemoryCouchDBSourceStore
# ---------------------------------------------------------------------------

def _run_main(
    argv: list[str],
    store: InMemoryCouchDBSourceStore,
    *,
    projector=None,
    extra_env: dict | None = None,
) -> tuple[int, dict]:
    """Run main() with the InMemoryStore injected; capture stdout JSON."""
    env = {
        "COUCHDB_URL": "http://localhost:5984",
        "COUCHDB_USER": "admin",
        "COUCHDB_PASSWORD": "secret",
        "COUCHDB_DB": "transcript_source",
        "SESSION_MEMORY_PROJECTION_BACKEND": "postgres_pgvector",
    }
    if extra_env:
        env.update(extra_env)

    buf = StringIO()

    # Patch the store creation AND the projector (optional)
    def _fake_store_factory(*a, **kw):
        return store

    patches: list = [
        patch("agent_knowledge.couchdb_source.build_cli.CouchDBHttpSourceStore", _fake_store_factory),
        patch.dict(os.environ, env),
        patch("sys.stdout", buf),
    ]
    if projector is not None:
        patches.append(
            patch("agent_knowledge.couchdb_source.build_cli.RetiredIndexBridgeSessionMemoryProjector", lambda **kw: projector)
        )

    with __builtins_context(*patches):
        rc = main(argv)

    output = buf.getvalue().strip()
    report = json.loads(output) if output else {}
    return rc, report


class __builtins_context:
    """Context manager that applies a list of patch objects."""
    def __init__(self, *patches):
        self._patches = patches

    def __enter__(self):
        for p in self._patches:
            p.__enter__()
        return self

    def __exit__(self, *args):
        for p in reversed(self._patches):
            p.__exit__(*args)


# ---------------------------------------------------------------------------
# Simpler helper using contextlib.ExitStack
# ---------------------------------------------------------------------------

import contextlib


def _run(
    argv: list[str],
    store: InMemoryCouchDBSourceStore,
    *,
    projector=None,
    extra_env=None,
    store_attrs=None,
) -> tuple[int, dict]:
    """Run main() with an InMemoryCouchDBSourceStore injected.

    build_cli.py uses local imports inside main(), so we patch at the source module
    level. The local import ``from .couchdb_http_store import CouchDBHttpSourceStore``
    resolves from ``agent_knowledge.couchdb_source.couchdb_http_store``.
    """
    env = {
        "COUCHDB_URL": "http://localhost:5984",
        "COUCHDB_USER": "admin",
        "COUCHDB_PASSWORD": "secret",
        "COUCHDB_DB": "transcript_source",
        "SESSION_MEMORY_PROJECTION_BACKEND": "postgres_pgvector",
    }
    if extra_env:
        env.update(extra_env)

    buf = StringIO()

    # Fake CouchDBHttpSourceStore that ignores constructor args and returns our in-memory store
    class _FakeHttpStore:
        def __init__(self, *a, **kw):
            pass

        def find_by_type(self, *a, **kw):
            return store.find_by_type(*a, **kw)

        def iter_by_type(self, *a, **kw):
            return store.iter_by_type(*a, **kw)

        def get(self, *a, **kw):
            return store.get(*a, **kw)

        def put(self, *a, **kw):
            return store.put(*a, **kw)

        def put_if_revision(self, *a, **kw):
            return store.put_if_revision(*a, **kw)

        def merge_transcript_session_aggregate(self, *a, **kw):
            return store.merge_transcript_session_aggregate(*a, **kw)

        def find_by_session(self, *a, **kw):
            return store.find_by_session(*a, **kw)

        def delete(self, *a, **kw):
            return store.delete(*a, **kw)

        def get_bounded(self, *a, **kw):
            return store.get_bounded(*a, **kw)

        def iter_by_session(self, *a, **kw):
            return store.iter_by_session(*a, **kw)

    for attr_name, attr_value in (store_attrs or {}).items():
        setattr(_FakeHttpStore, attr_name, attr_value)

    with contextlib.ExitStack() as stack:
        # Patch the class in its home module so the local import resolves to our fake
        stack.enter_context(
            patch("agent_knowledge.couchdb_source.couchdb_http_store.CouchDBHttpSourceStore", _FakeHttpStore)
        )
        stack.enter_context(patch.dict(os.environ, env))
        stack.enter_context(patch("sys.stdout", buf))
        if projector is not None:
            # Patch the PostgreSQL projector factory, the live projection target.
            stack.enter_context(
                patch(
                    "agent_knowledge.couchdb_source.build_cli._build_pg_projector",
                    lambda _environ: projector,
                )
            )
        rc = main(argv)

    output = buf.getvalue().strip()
    report = json.loads(output) if output else {}
    return rc, report


# ---------------------------------------------------------------------------
# session selection helper tests
# ---------------------------------------------------------------------------

class TestSelectSessionsNeedingProjection:
    def test_selects_current_only_active_snapshot_once_when_pending_or_stale(self) -> None:
        store = InMemoryCouchDBSourceStore()
        sid = _build_current_only_active_session(
            store,
            provider="codex",
            project="neurons",
            raw_id="current-only",
        )
        active = resolve_active_source_revision(store=store, session_id_hash=sid)

        pending = dm.build_projection_state_document(
            session_id_hash=sid,
            provider="codex",
            project="neurons",
            projection_status=dm.ProjectionStatus.PENDING,
            source_hash=active.source_hash,
        )
        store.put(pending)

        selected_pending = _select_sessions_needing_projection(store, limit=0, backend="postgres_pgvector")

        assert [session["session_id_hash"] for session in selected_pending] == [sid]
        assert [session["_id"] for session in selected_pending] == [active.sessions[0]["_id"]]

        stale = dict(pending)
        stale["projection_status"] = dm.ProjectionStatus.PROJECTED
        stale["projected_source_hash"] = dm.sha256_hash("stale current-only projection")
        store.put(stale)

        selected_stale = _select_sessions_needing_projection(store, limit=0, backend="postgres_pgvector")

        assert [session["session_id_hash"] for session in selected_stale] == [sid]
        assert [session["_id"] for session in selected_stale] == [active.sessions[0]["_id"]]

        current = dict(stale)
        current["projected_source_hash"] = active.source_hash
        current["backend_receipts"] = {
            "postgres_pgvector": {
                "projection_status": dm.ProjectionStatus.PROJECTED,
                "projected_source_hash": active.source_hash,
            }
        }
        store.put(current)

        assert _select_sessions_needing_projection(store, limit=0, backend="postgres_pgvector") == []
        assert _select_sessions_needing_projection(store, limit=0, project="other", backend="postgres_pgvector") == []
        assert _select_sessions_needing_projection(store, limit=0, provider="claude", backend="postgres_pgvector") == []

        other_sid = _build_current_only_active_session(
            store,
            provider="codex",
            project="neurons",
            raw_id="current-only-limit",
        )

        selected_limited = _select_sessions_needing_projection(store, limit=1, backend="postgres_pgvector")

        assert [session["session_id_hash"] for session in selected_limited] == [other_sid]

    def test_current_only_selection_ignores_orphan_current_and_generic_snapshots(self) -> None:
        store = InMemoryCouchDBSourceStore()
        sid = _build_current_only_active_session(
            store,
            provider="codex",
            project="neurons",
            raw_id="active-current",
        )
        active = resolve_active_source_revision(store=store, session_id_hash=sid)
        orphan_current = dict(active.sessions[0])
        orphan_current["_id"] = f"{orphan_current['_id']}:orphan"
        store.put_if_absent(orphan_current)

        orphan_sid = dm.build_session_id_hash("codex", "generic-orphan")
        orphan_session = TranscriptSession(
            session_id_hash=orphan_sid,
            provider="codex",
            project="neurons",
            started_at="2026-06-17T00:00:00Z",
        )
        orphan_chunk = TranscriptChunk.from_text(
            chunk_id="chunk_00",
            session_id_hash=orphan_sid,
            provider="codex",
            project="neurons",
            turn_start_index=0,
            turn_end_index=0,
            text="generic orphan source",
        )
        generic_orphans = build_revision_scoped_source_documents(
            documents=[
                dm.build_transcript_session_document(session=orphan_session),
                dm.build_conversation_chunk_document(chunk=orphan_chunk),
            ],
            source_snapshot_hash=dm.sha256_hash("generic-orphan"),
        )
        for document in generic_orphans:
            store.put_if_absent(document)

        selected = _select_sessions_needing_projection(store, limit=0)

        assert [session["session_id_hash"] for session in selected] == [sid]
        assert [session["_id"] for session in selected] == [active.sessions[0]["_id"]]

    def test_selects_active_generic_successor_of_current_only_source(self) -> None:
        store = InMemoryCouchDBSourceStore()
        sid = _build_current_only_active_session(
            store,
            provider="codex",
            project="neurons",
            raw_id="current-successor",
        )
        current = resolve_active_source_revision(store=store, session_id_hash=sid)
        successor_chunk = dm.build_conversation_chunk_document(
            chunk=TranscriptChunk.from_text(
                chunk_id="successor",
                session_id_hash=sid,
                provider="codex",
                project="neurons",
                turn_start_index=1,
                turn_end_index=1,
                text="current-only successor source",
            )
        )
        store.put_if_absent(successor_chunk)
        successor = activate_source_revision(
            store=store,
            session_id_hash=sid,
            source_document_ids=(
                *active_source_origin_document_ids(current),
                successor_chunk["_id"],
            ),
            expected_predecessor=current,
        )
        store.put(
            dm.build_projection_state_document(
                session_id_hash=sid,
                provider="codex",
                project="neurons",
                projection_status=dm.ProjectionStatus.PENDING,
                source_hash=successor.source_hash,
            )
        )

        selected = _select_sessions_needing_projection(store, limit=0)

        assert [session["session_id_hash"] for session in selected] == [sid]
        assert [session["_id"] for session in selected] == [successor.sessions[0]["_id"]]
        assert selected[0]["source_snapshot_schema_version"]

    def test_canonical_legacy_session_remains_preferred_over_current_snapshot(self) -> None:
        store = InMemoryCouchDBSourceStore()
        sid = _build_synthetic_session(
            store,
            provider="codex",
            project="neurons",
            raw_id="canonical-priority",
        )
        _build_current_only_active_session(
            store,
            provider="codex",
            project="neurons",
            raw_id="canonical-priority",
        )

        selected = _select_sessions_needing_projection(store, limit=1)

        assert [session["session_id_hash"] for session in selected] == [sid]
        assert [session["_id"] for session in selected] == [dm.session_doc_id(sid)]

    def test_scoped_legacy_candidate_uses_active_revision_scope(self) -> None:
        store = InMemoryCouchDBSourceStore()
        sid = _build_synthetic_session(
            store,
            provider="codex",
            project="legacy-project",
            raw_id="corrected-scope",
        )
        active_documents = []
        for document in store.find_by_session(session_id_hash=sid):
            if document["doc_type"] not in {
                dm.SourceDocType.TRANSCRIPT_SESSION,
                dm.SourceDocType.CONVERSATION_CHUNK,
            }:
                continue
            corrected = dict(document)
            corrected["provider"] = "claude"
            corrected["project"] = "current-project"
            active_documents.append(corrected)
        revision_documents = build_revision_scoped_source_documents(
            documents=active_documents,
            source_snapshot_hash=dm.sha256_hash("corrected-scope"),
        )
        for document in revision_documents:
            store.put_if_absent(document)
        active = activate_source_revision(
            store=store,
            session_id_hash=sid,
            source_document_ids=tuple(document["_id"] for document in revision_documents),
        )

        assert active.sessions[0]["provider"] == "claude"
        assert active.sessions[0]["project"] == "current-project"
        assert _select_sessions_needing_projection(
            store,
            limit=0,
            provider="codex",
            project="legacy-project",
        ) == []

    def test_current_only_selection_fails_closed_for_corrupt_active_pointer(self) -> None:
        store = InMemoryCouchDBSourceStore()
        sid = _build_current_only_active_session(
            store,
            provider="codex",
            project="neurons",
            raw_id="corrupt-current",
        )
        pointer_id = dm.active_source_revision_pointer_doc_id(sid)
        store._docs[pointer_id]["manifest_hash"] = dm.sha256_hash("corrupt pointer")

        with pytest.raises(SourceRevisionResolutionError):
            _select_sessions_needing_projection(store, limit=0)

    def test_returns_sessions_without_projection_state(self) -> None:
        store = InMemoryCouchDBSourceStore()
        sid1 = _build_synthetic_session(store, provider="claude", project="neurons", raw_id="s1")
        sid2 = _build_synthetic_session(store, provider="claude", project="neurons", raw_id="s2")

        selected = _select_sessions_needing_projection(store, limit=0)
        sids = {s.get("session_id_hash") for s in selected}
        assert sid1 in sids
        assert sid2 in sids

    def test_excludes_already_projected(self) -> None:
        store = InMemoryCouchDBSourceStore()
        sid1 = _build_synthetic_session(store, provider="claude", project="neurons", raw_id="s1")
        sid2 = _build_synthetic_session(store, provider="claude", project="neurons", raw_id="s2")
        _mark_projected(store, sid1, "claude", "neurons")

        selected = _select_sessions_needing_projection(store, limit=0, backend="postgres_pgvector")
        sids = {s.get("session_id_hash") for s in selected}
        assert sid1 not in sids
        assert sid2 in sids

    def test_skips_egress_blocked_session_until_source_changes(self) -> None:
        store = InMemoryCouchDBSourceStore()
        sid = _build_synthetic_session(
            store, provider="claude", project="neurons", raw_id="egress-blocked"
        )
        source_hash = session_source_revision_from_couchdb_source(
            session_id_hash=sid, source_store=store
        )
        state = dm.build_projection_state_document(
            session_id_hash=sid,
            provider="claude",
            project="neurons",
            projection_status="failed",
            failure_reason="secret_egress_policy",
        )
        state["failure_source_hash"] = source_hash
        state["backend_receipts"] = {
            "postgres_pgvector": {
                "projection_status": "failed",
                "projected_source_hash": "",
                "active_content_hash": "",
                "session_memory_knowledge_id": "",
                "provider": "claude",
                "project": "neurons",
                "materialized_at": "2026-10-12T00:00:00+00:00",
                "failure_reason": "secret_egress_policy",
            }
        }
        store.put(state)

        assert (
            _select_sessions_needing_projection(
                store, limit=0, backend="postgres_pgvector"
            )
            == []
        )

        distinct_chunk = TranscriptChunk.from_text(
            chunk_id="chunk_01",
            session_id_hash=sid,
            provider="claude",
            project="neurons",
            turn_start_index=1,
            turn_end_index=1,
            text="a distinct follow-up was observed",
        )
        store.put(dm.build_conversation_chunk_document(chunk=distinct_chunk))

        selected = _select_sessions_needing_projection(
            store, limit=0, backend="postgres_pgvector"
        )
        assert [row["session_id_hash"] for row in selected] == [sid]

    def test_incremental_selection_only_visits_changed_sessions(self) -> None:
        store = InMemoryCouchDBSourceStore()
        sid_a = _build_synthetic_session(store, provider="claude", project="neurons", raw_id="inc-a")
        sid_b = _build_synthetic_session(store, provider="claude", project="neurons", raw_id="inc-b")
        baseline_seq = store.read_change_sequence()
        _mark_projected(store, sid_a, "claude", "neurons")
        pending = dm.build_projection_state_document(
            session_id_hash=sid_b,
            provider="claude",
            project="neurons",
            projection_status=dm.ProjectionStatus.PENDING,
        )
        store.put(pending)
        chunk = TranscriptChunk.from_text(
            chunk_id="chunk_01",
            session_id_hash=sid_b,
            provider="claude",
            project="neurons",
            turn_start_index=1,
            turn_end_index=1,
            text="a distinct follow-up was observed",
        )
        store.put(dm.build_conversation_chunk_document(chunk=chunk))

        selected, checkpoint, changed = _select_sessions_incremental(
            store,
            checkpoint={"last_seq": baseline_seq},
            limit=10,
            backend="postgres_pgvector",
        )
        assert [row["session_id_hash"] for row in selected] == [sid_b]
        assert changed >= 2

        selected2, checkpoint2, changed2 = _select_sessions_incremental(
            store,
            checkpoint=checkpoint,
            limit=10,
            backend="postgres_pgvector",
        )
        assert selected2 == [] and changed2 == 0

    def test_incremental_selection_resumes_after_limit_cut(self) -> None:
        store = InMemoryCouchDBSourceStore()
        sids = [
            _build_synthetic_session(store, provider="claude", project="neurons", raw_id=name)
            for name in ("cut-a", "cut-b", "cut-c")
        ]
        baseline_seq = store.read_change_sequence()
        for index, sid in enumerate(sids):
            chunk = TranscriptChunk.from_text(
                chunk_id=f"chunk_{index:02d}",
                session_id_hash=sid,
                provider="claude",
                project="neurons",
                turn_start_index=1,
                turn_end_index=1,
                text=f"follow-up {index}",
            )
            store.put(dm.build_conversation_chunk_document(chunk=chunk))

        first, cp1, _ = _select_sessions_incremental(
            store, checkpoint={"last_seq": baseline_seq}, limit=1, backend="postgres_pgvector"
        )
        second, cp2, _ = _select_sessions_incremental(
            store, checkpoint=cp1, limit=1, backend="postgres_pgvector"
        )
        third, cp3, _ = _select_sessions_incremental(
            store, checkpoint=cp2, limit=1, backend="postgres_pgvector"
        )
        assert len(first) == 1 and len(second) == 1 and len(third) == 1
        got = {row["session_id_hash"] for row in first + second + third}
        assert got == set(sids)
        fourth, _, _ = _select_sessions_incremental(
            store, checkpoint=cp3, limit=1, backend="postgres_pgvector"
        )
        assert fourth == []

    def test_selection_cycle_checkpoint_file_roundtrip(self, tmp_path, monkeypatch) -> None:
        store = InMemoryCouchDBSourceStore()
        sid = _build_synthetic_session(store, provider="claude", project="neurons", raw_id="cyc-1")
        cp_file = tmp_path / "selection-checkpoint.json"
        monkeypatch.setenv("SESSION_MEMORY_SELECTION_CHECKPOINT", str(cp_file))
        monkeypatch.setenv("SESSION_MEMORY_SELECTION_MODE", "auto")

        first = _select_sessions_for_cycle(
            store, limit=10, project="", provider="", backend="postgres_pgvector", mode="auto"
        )
        assert [row["session_id_hash"] for row in first] == [sid]
        assert cp_file.exists()
        # A selected session stays durable pending work until its projection is
        # verified; acknowledging it without projecting would lose it.
        _mark_projected(store, sid, "claude", "neurons")

        second = _select_sessions_for_cycle(
            store, limit=10, project="", provider="", backend="postgres_pgvector", mode="auto"
        )
        assert second == []

        sid2 = _build_synthetic_session(store, provider="claude", project="neurons", raw_id="cyc-2")
        third = _select_sessions_for_cycle(
            store, limit=10, project="", provider="", backend="postgres_pgvector", mode="auto"
        )
        assert [row["session_id_hash"] for row in third] == [sid2]

    def test_reselects_projected_session_when_source_changes_but_state_is_untouched(self) -> None:
        store = InMemoryCouchDBSourceStore()
        sid = _build_synthetic_session(
            store, provider="claude", project="neurons", raw_id="source-changed"
        )
        _mark_projected(store, sid, "claude", "neurons")
        state_id = dm.projection_state_doc_id(sid)
        state_before = store.get(state_id)

        distinct_chunk = TranscriptChunk.from_text(
            chunk_id="chunk_01",
            session_id_hash=sid,
            provider="claude",
            project="neurons",
            turn_start_index=1,
            turn_end_index=1,
            text="a distinct follow-up was observed",
        )
        store.put(dm.build_conversation_chunk_document(chunk=distinct_chunk))

        assert store.get(state_id) == state_before

        selected = _select_sessions_needing_projection(store, limit=0, backend="postgres_pgvector")

        assert [row["session_id_hash"] for row in selected] == [sid]
        raw_source_hash = session_source_revision_from_couchdb_source(
            session_id_hash=sid,
            source_store=store,
        )

        materialize_and_project(
            session_id_hash=sid,
            store=store,
            projector=RecordingSessionMemoryProjector(),
            backend="postgres_pgvector",
        )

        coverage = store.get(dm.coverage_manifest_doc_id(sid))
        projected = store.get(dm.projection_state_doc_id(sid))
        assert coverage is not None
        assert projected is not None
        assert coverage["conversation_chunk_count"] == 2
        assert coverage["source_hash"] == raw_source_hash
        assert projected["backend_receipts"]["postgres_pgvector"]["projected_source_hash"] == raw_source_hash
        assert _select_sessions_needing_projection(store, limit=0, backend="postgres_pgvector") == []

    def test_exact_duplicate_source_keeps_projected_session_skipped(self) -> None:
        store = InMemoryCouchDBSourceStore()
        sid = _build_synthetic_session(
            store, provider="claude", project="neurons", raw_id="exact-duplicate"
        )
        _mark_projected(store, sid, "claude", "neurons")

        duplicate = TranscriptChunk.from_text(
            chunk_id="chunk_00",
            session_id_hash=sid,
            provider="claude",
            project="neurons",
            turn_start_index=0,
            turn_end_index=0,
            text="user asked; assistant answered",
        )
        stored = store.put(dm.build_conversation_chunk_document(chunk=duplicate))

        assert stored.outcome == "duplicate"
        assert _select_sessions_needing_projection(store, limit=0, backend="postgres_pgvector") == []

    def test_ignores_stale_state_source_hash_when_source_matches_projected_hash(self) -> None:
        store = InMemoryCouchDBSourceStore()
        sid = _build_synthetic_session(
            store, provider="claude", project="neurons", raw_id="state-only-drift"
        )
        _mark_projected(store, sid, "claude", "neurons")
        state_id = dm.projection_state_doc_id(sid)
        state = dict(store.get(state_id) or {})
        state["source_hash"] = dm.sha256_hash("stale state-only source revision")
        store.put(state)

        assert _select_sessions_needing_projection(store, limit=0, backend="postgres_pgvector") == []

    def test_reselects_legacy_projected_session_without_matching_source_hash(self) -> None:
        store = InMemoryCouchDBSourceStore()
        sid = _build_synthetic_session(
            store, provider="claude", project="neurons", raw_id="legacy-unknown-source"
        )
        legacy = dm.build_projection_state_document(
            session_id_hash=sid,
            provider="claude",
            project="neurons",
            projection_status=dm.ProjectionStatus.PROJECTED,
            session_memory_knowledge_id="index-ref-fake",
            active_content_hash="sha256:" + "a" * 64,
        )
        store.put(legacy)

        selected = _select_sessions_needing_projection(store, limit=0)

        assert [row["session_id_hash"] for row in selected] == [sid]

    def test_ignores_projected_state_with_non_authoritative_id(self) -> None:
        store = InMemoryCouchDBSourceStore()
        sid = _build_synthetic_session(store, provider="claude", project="neurons", raw_id="s1")
        stale_state = dm.build_projection_state_document(
            session_id_hash=sid,
            provider="claude",
            project="neurons",
            projection_status=dm.ProjectionStatus.PROJECTED,
            session_memory_knowledge_id="index-ref-fake",
            active_content_hash="sha256:" + "a" * 64,
        )
        stale_state["_id"] = "projection_state:legacy-stale-id"
        store.put(stale_state)

        selected = _select_sessions_needing_projection(store, limit=0)

        assert [s.get("session_id_hash") for s in selected] == [sid]

    def test_limit_caps_selection(self) -> None:
        store = InMemoryCouchDBSourceStore()
        for i in range(5):
            _build_synthetic_session(store, provider="claude", project="neurons", raw_id=f"s{i}")

        selected = _select_sessions_needing_projection(store, limit=2)
        assert len(selected) == 2

    def test_limit_zero_means_no_cap(self) -> None:
        store = InMemoryCouchDBSourceStore()
        for i in range(4):
            _build_synthetic_session(store, provider="claude", project="neurons", raw_id=f"s{i}")

        selected = _select_sessions_needing_projection(store, limit=0)
        assert len(selected) == 4

    def test_limit_does_not_shrink_full_walk_page_size(self, monkeypatch) -> None:
        page_sizes: list[int] = []
        real_iter = build_cli._iter_by_type

        def spy(store, doc_type, *, fields, selector, page_size=10000, sort=None):
            if doc_type == dm.SourceDocType.TRANSCRIPT_SESSION:
                page_sizes.append(page_size)
            return real_iter(
                store,
                doc_type,
                fields=fields,
                selector=selector,
                page_size=page_size,
                sort=sort,
            )

        monkeypatch.setattr(build_cli, "_iter_by_type", spy)
        store = InMemoryCouchDBSourceStore()
        _build_synthetic_session(store, provider="claude", project="neurons", raw_id="page-size")

        _select_sessions_needing_projection(store, limit=1)

        assert page_sizes == [build_cli._SELECTION_SCAN_PAGE_SIZE]

    def test_selection_emits_scan_progress_events(self, monkeypatch) -> None:
        events: list[tuple[str, int, int]] = []
        ticks = {"now": 0.0}

        def fake_clock() -> float:
            ticks["now"] += build_cli._SELECTION_PROGRESS_INTERVAL_SECONDS
            return ticks["now"]

        monkeypatch.setattr(
            build_cli,
            "emit_progress",
            lambda stage, done, total, **_kw: events.append((stage, done, total)),
        )
        monkeypatch.setattr(build_cli, "_selection_progress_last_emit", 0.0)
        monkeypatch.setattr(build_cli.time, "monotonic", fake_clock)
        store = InMemoryCouchDBSourceStore()
        for i in range(3):
            _build_synthetic_session(store, provider="claude", project="neurons", raw_id=f"hb{i}")

        selected = _select_sessions_needing_projection(store, limit=0)

        assert len(selected) == 3
        assert ("selection", 1, 0) in events
        assert ("selection", 3, 0) in events
        assert all(stage == "selection" for stage, _done, _total in events)

    def test_scopes_selection_by_project_and_provider(self) -> None:
        store = InMemoryCouchDBSourceStore()
        a = _build_synthetic_session(store, provider="claude", project="neurons", raw_id="a")
        b = _build_synthetic_session(store, provider="codex", project="neurons", raw_id="b")
        c = _build_synthetic_session(store, provider="claude", project="dendrite", raw_id="c")

        by_project = {
            s.get("session_id_hash")
            for s in _select_sessions_needing_projection(store, limit=0, project="neurons")
        }
        assert by_project == {a, b}

        by_provider = {
            s.get("session_id_hash")
            for s in _select_sessions_needing_projection(store, limit=0, provider="claude")
        }
        assert by_provider == {a, c}

        scoped = {
            s.get("session_id_hash")
            for s in _select_sessions_needing_projection(
                store, limit=0, project="neurons", provider="claude"
            )
        }
        assert scoped == {a}

    def test_selection_does_not_get_each_projected_session(self) -> None:
        store = CountingGetStore()
        for i in range(20):
            sid = _build_synthetic_session(store, provider="claude", project="neurons", raw_id=f"done-{i}")
            _mark_projected(store, sid, "claude", "neurons")
        pending = _build_synthetic_session(store, provider="claude", project="neurons", raw_id="pending")
        store.get_count = 0

        selected = _select_sessions_needing_projection(store, limit=1, backend="postgres_pgvector")

        assert [s.get("session_id_hash") for s in selected] == [pending]
        assert store.get_count == 0

    def test_active_projected_session_reselects_stale_revision_without_get(self) -> None:
        store = CountingGetStore()
        sid = _build_synthetic_session(
            store,
            provider="claude",
            project="neurons",
            raw_id="active-stale",
        )
        source_documents = store.find_by_session(session_id_hash=sid)
        activate_source_revision(
            store=store,
            session_id_hash=sid,
            source_document_ids=tuple(
                document["_id"]
                for document in source_documents
                if document["doc_type"]
                in {
                    dm.SourceDocType.TRANSCRIPT_SESSION,
                    dm.SourceDocType.CONVERSATION_CHUNK,
                }
            ),
        )
        _mark_projected(store, sid, "claude", "neurons")
        additional = TranscriptChunk.from_text(
            chunk_id="chunk_01",
            session_id_hash=sid,
            provider="claude",
            project="neurons",
            turn_start_index=1,
            turn_end_index=1,
            text="active revision follow-up",
        )
        additional_document = dm.build_conversation_chunk_document(chunk=additional)
        store.put(additional_document)
        active_documents = store.find_by_session(session_id_hash=sid)
        activate_source_revision(
            store=store,
            session_id_hash=sid,
            source_document_ids=tuple(
                document["_id"]
                for document in (*source_documents, additional_document)
                if document["doc_type"]
                in {
                    dm.SourceDocType.TRANSCRIPT_SESSION,
                    dm.SourceDocType.CONVERSATION_CHUNK,
                }
            ),
        )
        store.get_count = 0

        selected = _select_sessions_needing_projection(store, limit=1)

        assert [document["session_id_hash"] for document in selected] == [sid]
        assert store.get_count == 0

    def test_pushes_projected_status_and_scope_to_store_selectors(self) -> None:
        store = RecordingSelectionStore()
        pending = _build_synthetic_session(store, provider="claude", project="neurons", raw_id="pending")
        other_project = _build_synthetic_session(store, provider="claude", project="dendrite", raw_id="other")
        projected = _build_synthetic_session(store, provider="claude", project="neurons", raw_id="projected")
        _mark_projected(store, projected, "claude", "neurons")
        _mark_projected(store, other_project, "claude", "dendrite")

        selected = _select_sessions_needing_projection(
            store,
            limit=0,
            project="neurons",
            provider="claude",
            backend="postgres_pgvector",
        )

        assert [s.get("session_id_hash") for s in selected] == [pending]
        state_call = next(
            call for call in store.iter_calls if call["doc_type"] == dm.SourceDocType.PROJECTION_STATE
        )
        assert state_call["selector"] == {
            "project": "neurons",
            "provider": "claude",
        }
        session_call = next(
            call for call in store.iter_calls if call["doc_type"] == dm.SourceDocType.TRANSCRIPT_SESSION
        )
        assert session_call["selector"] == {"project": "neurons", "provider": "claude"}

    def test_limit_stops_session_iteration_before_full_corpus(self) -> None:
        store = RecordingSelectionStore()
        for i in range(20):
            _build_synthetic_session(store, provider="claude", project="neurons", raw_id=f"pending-{i:02d}")

        selected = _select_sessions_needing_projection(store, limit=2)

        assert len(selected) == 2
        # Early stop no longer depends on shrinking the page to the limit: the
        # generator is abandoned after the cap is reached.
        assert store.iter_yield_counts[dm.SourceDocType.TRANSCRIPT_SESSION] == 2

    def test_in_memory_selection_uses_deterministic_id_order(self) -> None:
        store = InMemoryCouchDBSourceStore()
        second = _build_synthetic_session(store, provider="claude", project="neurons", raw_id="b")
        first = _build_synthetic_session(store, provider="claude", project="neurons", raw_id="a")

        selected = _select_sessions_needing_projection(store, limit=1)

        assert [s.get("session_id_hash") for s in selected] == sorted([first, second])[:1]


# ---------------------------------------------------------------------------
# Dry-run tests
# ---------------------------------------------------------------------------

class TestDryRun:
    def test_dry_run_selects_pending_sessions(self) -> None:
        store = InMemoryCouchDBSourceStore()
        _build_synthetic_session(store, provider="claude", project="neurons", raw_id="s1")
        _build_synthetic_session(store, provider="claude", project="neurons", raw_id="s2")

        rc, report = _run(["--dry-run"], store)

        assert rc == 0
        assert report["schema_version"] == BUILD_CLI_SCHEMA_VERSION
        assert report["dry_run"] is True
        assert report["selected"] == 2
        assert report["projected"] == 0

    def test_dry_run_performs_no_writes(self) -> None:
        store = InMemoryCouchDBSourceStore()
        _build_synthetic_session(store, provider="claude", project="neurons", raw_id="s1")

        projector = RecordingSessionMemoryProjector()
        rc, report = _run(["--dry-run"], store, projector=projector)

        assert rc == 0
        assert projector.calls == []  # never called

    def test_dry_run_does_not_require_approval(self) -> None:
        store = InMemoryCouchDBSourceStore()
        _build_synthetic_session(store, provider="claude", project="neurons", raw_id="s1")

        # No --approval flag at all -> dry-run should succeed
        rc, report = _run(["--dry-run"], store)
        assert rc == 0

    def test_dry_run_with_limit(self) -> None:
        store = InMemoryCouchDBSourceStore()
        for i in range(4):
            _build_synthetic_session(store, provider="claude", project="neurons", raw_id=f"s{i}")

        rc, report = _run(["--dry-run", "--limit", "2"], store)
        assert rc == 0
        assert report["selected"] == 2

    def test_dry_run_empty_store(self) -> None:
        store = InMemoryCouchDBSourceStore()
        rc, report = _run(["--dry-run"], store)
        assert rc == 0
        assert report["selected"] == 0

    def test_dry_run_skips_already_projected(self) -> None:
        store = InMemoryCouchDBSourceStore()
        sid1 = _build_synthetic_session(store, provider="claude", project="neurons", raw_id="s1")
        _mark_projected(store, sid1, "claude", "neurons")
        _build_synthetic_session(store, provider="claude", project="neurons", raw_id="s2")

        rc, report = _run(["--dry-run"], store)
        assert rc == 0
        assert report["selected"] == 1  # only s2 is pending


# ---------------------------------------------------------------------------
# Default projection backend (SESSION_MEMORY_PROJECTION_BACKEND unset)
# ---------------------------------------------------------------------------

class TestDefaultProjectionBackend:
    """The code default must match the live lane (``postgres_pgvector``).

    Only PostgreSQL is a supported projection backend; the unset case uses it.
    """

    _COUCHDB_ENV = {
        "COUCHDB_URL": "http://localhost:5984",
        "COUCHDB_USER": "admin",
        "COUCHDB_PASSWORD": "secret",
        "COUCHDB_DB": "transcript_source",
    }

    def _run_without_backend_env(self, argv, store, *, pg_projector, extra_env=None):
        env = dict(self._COUCHDB_ENV)
        if extra_env:
            env.update(extra_env)
        buf = StringIO()

        def _fail_projector(_environ):
            raise AssertionError("projection projector must not be built when the backend env is unset")

        with contextlib.ExitStack() as stack:
            stack.enter_context(
                patch(
                    "agent_knowledge.couchdb_source.couchdb_http_store.CouchDBHttpSourceStore",
                    lambda **kw: store,
                )
            )
            stack.enter_context(patch.dict(os.environ, env, clear=True))
            stack.enter_context(patch("sys.stdout", buf))
            stack.enter_context(
                patch("agent_knowledge.couchdb_source.build_cli._build_pg_projector", _fail_projector)
            )
            stack.enter_context(
                patch(
                    "agent_knowledge.couchdb_source.build_cli._build_pg_projector",
                    lambda _environ: pg_projector,
                )
            )
            rc = main(argv)
        output = buf.getvalue().strip()
        return rc, (json.loads(output) if output else {})

    def test_function_defaults_are_postgres_pgvector(self) -> None:
        import inspect

        from agent_knowledge.couchdb_source import build_cli, session_memory_materializer

        for fn in (
            build_cli._select_sessions_needing_projection,
            build_cli._select_sessions_incremental,
            session_memory_materializer.project_session_memory,
            session_memory_materializer.materialize_and_project,
            session_memory_materializer._commit_projection_state_if_source_current,
            session_memory_materializer._projection_state_for_materialization,
        ):
            assert inspect.signature(fn).parameters["backend"].default == "postgres_pgvector", fn

    def test_unset_backend_env_uses_postgres_pgvector_projector(self, tmp_path) -> None:
        store = InMemoryCouchDBSourceStore()
        sid = _build_synthetic_session(store, provider="claude", project="neurons", raw_id="s1")
        argv = ["--approval", str(_write_approval(tmp_path, argv=["--approval", str(tmp_path / "approval.json")]))]
        projector = RecordingSessionMemoryProjector()

        rc, report = self._run_without_backend_env(argv, store, pg_projector=projector)

        assert rc == 0
        assert report["projected"] == 1
        assert len(projector.calls) == 1
        state = store.get(dm.projection_state_doc_id(sid))
        receipt = (state.get("backend_receipts") or {}).get("postgres_pgvector") or {}
        assert receipt.get("projection_status") == dm.ProjectionStatus.PROJECTED

    def test_unset_backend_env_fails_closed_on_missing_pg_dsn(self, tmp_path) -> None:
        store = InMemoryCouchDBSourceStore()
        _build_synthetic_session(store, provider="claude", project="neurons", raw_id="s1")
        argv = ["--approval", str(_write_approval(tmp_path, argv=["--approval", str(tmp_path / "approval.json")]))]

        rc, report = self._run_without_backend_env(argv, store, pg_projector=None)

        assert rc == 2
        assert report["error"] == "env_missing"
        assert "PGVECTOR_DSN" in report["reason"]

    def test_explicit_postgres_backend_builds_pg_projector(self, tmp_path) -> None:
        store = InMemoryCouchDBSourceStore()
        sid = _build_synthetic_session(store, provider="claude", project="neurons", raw_id="s1")
        argv = ["--approval", str(_write_approval(tmp_path, argv=["--approval", str(tmp_path / "approval.json")]))]
        projector = RecordingSessionMemoryProjector()

        rc, report = _run(argv, store, projector=projector, extra_env={"SESSION_MEMORY_PROJECTION_BACKEND": "postgres_pgvector"})

        assert rc == 0
        assert report["projected"] == 1
        assert len(projector.calls) == 1
        state = store.get(dm.projection_state_doc_id(sid))
        receipt = state["backend_receipts"]["postgres_pgvector"]
        assert receipt["projection_status"] == dm.ProjectionStatus.PROJECTED
        assert receipt["projected_source_hash"] == session_source_revision_from_couchdb_source(
            session_id_hash=sid,
            source_store=store,
        )


class TestSourceRevisionResolutionFailure:
    """An unresolvable active revision is terminal, not a failed cycle."""

    def _run_with_materializer_error(self, tmp_path, monkeypatch, error):
        store = InMemoryCouchDBSourceStore()
        _build_synthetic_session(store, provider="claude", project="neurons", raw_id="s1")
        approval = _write_approval(tmp_path, argv=["--approval", str(tmp_path / "approval.json")])

        def _raise(**_kwargs):
            raise error

        monkeypatch.setattr(
            "agent_knowledge.couchdb_source.session_memory_materializer.materialize_and_project",
            _raise,
        )
        return _run(
            ["--approval", str(approval)],
            store,
            projector=RecordingSessionMemoryProjector(),
        )

    def test_unresolvable_source_revision_is_terminal_skip_and_exits_zero(
        self, tmp_path, monkeypatch
    ) -> None:
        rc, report = self._run_with_materializer_error(
            tmp_path,
            monkeypatch,
            SourceRevisionResolutionError(
                "active source revision member changed",
                reason_code="active_source_member_changed",
            ),
        )

        assert rc == 0
        assert report["failed"] == 0
        assert report["terminal_skipped"] == 1
        assert report["terminal_skipped_reason_counts"] == {
            "active_source_member_changed": 1
        }
        assert [row["status"] for row in report["sessions"]] == ["terminal_skipped"]

    def test_generic_projection_error_still_fails(self, tmp_path, monkeypatch) -> None:
        rc, report = self._run_with_materializer_error(
            tmp_path,
            monkeypatch,
            RuntimeError("unexpected projection failure"),
        )

        assert rc == 1
        assert report["failed"] == 1
        assert report["terminal_skipped"] == 0

    def test_currentness_limit_remains_pending_instead_of_terminal(
        self, tmp_path, monkeypatch
    ) -> None:
        checkpoint_path = tmp_path / "selection-checkpoint.json"
        monkeypatch.setenv("SESSION_MEMORY_SELECTION_CHECKPOINT", str(checkpoint_path))
        rc, report = self._run_with_materializer_error(
            tmp_path,
            monkeypatch,
            SourceRevisionCurrentnessLimitError("read budget exceeded"),
        )

        assert rc == 1
        assert report["failed"] == 1
        assert report["terminal_skipped"] == 0
        assert [row["status"] for row in report["sessions"]] == ["failed"]
        # Retryable read budget: the identity must not be settled terminal.
        checkpoint = json.loads(checkpoint_path.read_text(encoding="utf-8"))
        assert report["sessions"][0]["session_id_hash"] not in (
            checkpoint.get("exhausted_session_ids") or {}
        )

    def test_body_hash_mismatch_suppresses_until_source_identity_changes(
        self, tmp_path, monkeypatch
    ) -> None:
        store = InMemoryCouchDBSourceStore()
        sid = _build_synthetic_session(store, provider="claude", project="neurons", raw_id="s1")
        checkpoint_path = tmp_path / "selection-checkpoint.json"
        monkeypatch.setenv("SESSION_MEMORY_SELECTION_CHECKPOINT", str(checkpoint_path))
        # Force the full walk so exclusion is decided by the exhausted identity
        # rather than by an empty change feed.
        monkeypatch.setenv("SESSION_MEMORY_SELECTION_MODE", "full")
        approval = _write_approval(
            tmp_path, argv=["--approval", str(tmp_path / "approval.json")]
        )

        def _raise_body_mismatch(**_kwargs):
            raise SourceRevisionResolutionError(
                "active source revision source body does not match its material hash",
                reason_code="source_body_hash_mismatch",
            )

        monkeypatch.setattr(
            "agent_knowledge.couchdb_source.session_memory_materializer.materialize_and_project",
            _raise_body_mismatch,
        )
        argv = ["--approval", str(approval)]
        rc, report = _run(argv, store, projector=RecordingSessionMemoryProjector())
        assert rc == 0 and report["terminal_skipped"] == 1

        source_hash = session_source_revision_from_couchdb_source(
            session_id_hash=sid, source_store=store
        )
        checkpoint = json.loads(checkpoint_path.read_text(encoding="utf-8"))
        assert checkpoint["exhausted_session_ids"] == {sid: source_hash}

        # Same source identity (body drift is invisible to the currentness
        # hash): the exhausted record must keep suppressing the session.
        rc, report = _run(argv, store, projector=RecordingSessionMemoryProjector())
        assert rc == 0
        assert report["selected"] == 0

        # A real source identity change releases the suppression.
        active = resolve_active_source_revision(store=store, session_id_hash=sid)
        successor_chunk = dm.build_conversation_chunk_document(
            chunk=TranscriptChunk.from_text(
                chunk_id="successor",
                session_id_hash=sid,
                provider="claude",
                project="neurons",
                turn_start_index=1,
                turn_end_index=1,
                text="successor source after suppression",
            )
        )
        store.put_if_absent(successor_chunk)
        activate_source_revision(
            store=store,
            session_id_hash=sid,
            source_document_ids=(
                *active_source_origin_document_ids(active),
                successor_chunk["_id"],
            ),
        )
        rc, report = _run(argv, store, projector=RecordingSessionMemoryProjector())
        assert report["selected"] == 1

    def test_terminal_audit_failure_does_not_abort_the_cycle(
        self, tmp_path, monkeypatch
    ) -> None:
        store = InMemoryCouchDBSourceStore()
        _build_synthetic_session(store, provider="claude", project="neurons", raw_id="s1")
        _build_synthetic_session(store, provider="claude", project="neurons", raw_id="s2")
        monkeypatch.setenv("SESSION_MEMORY_SELECTION_CHECKPOINT", str(tmp_path / "checkpoint.json"))
        monkeypatch.setenv("LLM_BRAIN_LEDGER_PATH", str(tmp_path / "ledger.sqlite"))
        audit_calls: list[int] = []

        def _broken_audit(*_args, **_kwargs):
            audit_calls.append(1)
            raise RuntimeError("audit ledger unavailable")

        monkeypatch.setattr(
            "agent_knowledge.couchdb_source.build_cli.record_terminal_skipped_audit",
            _broken_audit,
        )

        def _raise(**_kwargs):
            raise SourceRevisionResolutionError(
                "active source revision member changed",
                reason_code="active_source_member_changed",
            )

        monkeypatch.setattr(
            "agent_knowledge.couchdb_source.session_memory_materializer.materialize_and_project",
            _raise,
        )
        approval = _write_approval(
            tmp_path, argv=["--approval", str(tmp_path / "approval.json")]
        )
        rc, report = _run(
            ["--approval", str(approval)],
            store,
            projector=RecordingSessionMemoryProjector(),
        )

        # The failing audit must not abort the remaining sessions or the report.
        assert len(audit_calls) == 2
        assert rc == 0
        assert report["terminal_skipped"] == 2
        assert [row["status"] for row in report["sessions"]] == [
            "terminal_skipped",
            "terminal_skipped",
        ]

    def test_source_moved_during_failure_is_not_settled_terminal(
        self, tmp_path, monkeypatch
    ) -> None:
        from agent_knowledge.couchdb_source import session_memory_materializer

        store = InMemoryCouchDBSourceStore()
        sid = _build_synthetic_session(store, provider="claude", project="neurons", raw_id="s1")
        checkpoint_path = tmp_path / "selection-checkpoint.json"
        monkeypatch.setenv("SESSION_MEMORY_SELECTION_CHECKPOINT", str(checkpoint_path))
        monkeypatch.setenv("SESSION_MEMORY_SELECTION_MODE", "full")
        approval = _write_approval(
            tmp_path, argv=["--approval", str(tmp_path / "approval.json")]
        )
        argv = ["--approval", str(approval)]

        real_materialize = session_memory_materializer.materialize_and_project

        def _fail_after_successor_activation(**_kwargs):
            active = resolve_active_source_revision(store=store, session_id_hash=sid)
            successor_chunk = dm.build_conversation_chunk_document(
                chunk=TranscriptChunk.from_text(
                    chunk_id="successor",
                    session_id_hash=sid,
                    provider="claude",
                    project="neurons",
                    turn_start_index=1,
                    turn_end_index=1,
                    text="successor activated during the failed attempt",
                )
            )
            store.put_if_absent(successor_chunk)
            activate_source_revision(
                store=store,
                session_id_hash=sid,
                source_document_ids=(
                    *active_source_origin_document_ids(active),
                    successor_chunk["_id"],
                ),
            )
            raise SourceRevisionResolutionError(
                "active source revision member changed",
                reason_code="active_source_member_changed",
            )

        monkeypatch.setattr(
            "agent_knowledge.couchdb_source.session_memory_materializer.materialize_and_project",
            _fail_after_successor_activation,
        )
        rc, report = _run(argv, store, projector=RecordingSessionMemoryProjector())
        assert rc == 0
        assert report["terminal_skipped"] == 0
        assert [row["status"] for row in report["sessions"]] == ["pending"]
        checkpoint = json.loads(checkpoint_path.read_text(encoding="utf-8"))
        assert checkpoint.get("exhausted_session_ids") in (None, {})

        # The healthy successor must not be suppressed.
        monkeypatch.setattr(
            "agent_knowledge.couchdb_source.session_memory_materializer.materialize_and_project",
            real_materialize,
        )
        rc, report = _run(argv, store, projector=RecordingSessionMemoryProjector())
        assert rc == 0
        assert report["selected"] == 1
        assert report["projected"] == 1

    def test_corrupt_member_with_stable_pointer_is_terminal_until_pointer_changes(
        self, tmp_path, monkeypatch
    ) -> None:
        store = InMemoryCouchDBSourceStore()
        sid = _build_synthetic_session(store, provider="claude", project="neurons", raw_id="s1")
        checkpoint_path = tmp_path / "selection-checkpoint.json"
        monkeypatch.setenv("SESSION_MEMORY_SELECTION_CHECKPOINT", str(checkpoint_path))
        approval = _write_approval(
            tmp_path, argv=["--approval", str(tmp_path / "approval.json")]
        )
        argv = ["--approval", str(approval)]

        # Seed a projection_state hash for the legacy source.
        bulk_store = {"base_url": "http://couchdb.test"}
        rc, report = _run(
            argv,
            store,
            projector=RecordingSessionMemoryProjector(),
            store_attrs=bulk_store,
        )
        assert rc == 0 and report["projected"] == 1

        # Activate B, then remove one of its pinned source documents: full
        # resolution and currentness fail, while the pointer identity stays B.
        active = resolve_active_source_revision(store=store, session_id_hash=sid)
        successor_chunk = dm.build_conversation_chunk_document(
            chunk=TranscriptChunk.from_text(
                chunk_id="successor",
                session_id_hash=sid,
                provider="claude",
                project="neurons",
                turn_start_index=1,
                turn_end_index=1,
                text="successor source with a damaged member",
            )
        )
        store.put_if_absent(successor_chunk)
        activate_source_revision(
            store=store,
            session_id_hash=sid,
            source_document_ids=(
                *active_source_origin_document_ids(active),
                successor_chunk["_id"],
            ),
        )
        source_hash = session_source_revision_from_couchdb_source(
            session_id_hash=sid, source_store=store
        )
        damaged = resolve_active_source_revision(store=store, session_id_hash=sid)
        snapshot_chunk_id = str(damaged.conversation_chunks[0]["_id"])
        saved_chunk = store._docs.pop(snapshot_chunk_id)

        # Force this one cycle onto the damaged session: production reaches it
        # through the bulk-hash path when it is not the probe session.
        from agent_knowledge.couchdb_source import build_cli as build_cli_module

        real_select = build_cli_module._select_sessions_for_cycle
        monkeypatch.setattr(
            build_cli_module,
            "_select_sessions_for_cycle",
            lambda *_args, **_kwargs: [
                {
                    "_id": sid,
                    "session_id_hash": sid,
                    "provider": "claude",
                    "project": "neurons",
                }
            ],
        )
        rc, report = _run(
            argv,
            store,
            projector=RecordingSessionMemoryProjector(),
            store_attrs=bulk_store,
        )
        monkeypatch.setattr(build_cli_module, "_select_sessions_for_cycle", real_select)

        # The pointer did not move, so the stale projection hash must not be
        # read as a revision change: the failure stays terminal, not pending.
        assert rc == 0
        assert report["terminal_skipped"] == 1
        assert [row["status"] for row in report["sessions"]] == ["terminal_skipped"]
        checkpoint = json.loads(checkpoint_path.read_text(encoding="utf-8"))
        assert checkpoint["exhausted_session_ids"] == {sid: source_hash}

        # Next cycle: the stable pointer keeps the suppression even though
        # currentness cannot validate the damaged revision.
        rc, report = _run(
            argv,
            store,
            projector=RecordingSessionMemoryProjector(),
            store_attrs=bulk_store,
        )
        assert rc == 0
        assert report["selected"] == 0

        # A real pointer change releases the suppression.
        store._docs[snapshot_chunk_id] = saved_chunk
        repaired_chunk = dm.build_conversation_chunk_document(
            chunk=TranscriptChunk.from_text(
                chunk_id="repaired",
                session_id_hash=sid,
                provider="claude",
                project="neurons",
                turn_start_index=2,
                turn_end_index=2,
                text="source revision after repair",
            )
        )
        store.put_if_absent(repaired_chunk)
        activate_source_revision(
            store=store,
            session_id_hash=sid,
            source_document_ids=(
                *active_source_origin_document_ids(damaged),
                repaired_chunk["_id"],
            ),
        )
        rc, report = _run(
            argv,
            store,
            projector=RecordingSessionMemoryProjector(),
            store_attrs=bulk_store,
        )
        assert rc == 0
        assert report["selected"] == 1
        assert report["projected"] == 1

    def test_explicit_build_with_moved_identity_stays_retryable(
        self, tmp_path, monkeypatch
    ) -> None:
        store = InMemoryCouchDBSourceStore()
        sid = _build_synthetic_session(store, provider="claude", project="neurons", raw_id="s1")

        def _fail_after_successor_activation(**_kwargs):
            active = resolve_active_source_revision(store=store, session_id_hash=sid)
            successor_chunk = dm.build_conversation_chunk_document(
                chunk=TranscriptChunk.from_text(
                    chunk_id="successor",
                    session_id_hash=sid,
                    provider="claude",
                    project="neurons",
                    turn_start_index=1,
                    turn_end_index=1,
                    text="successor activated during the explicit attempt",
                )
            )
            store.put_if_absent(successor_chunk)
            activate_source_revision(
                store=store,
                session_id_hash=sid,
                source_document_ids=(
                    *active_source_origin_document_ids(active),
                    successor_chunk["_id"],
                ),
            )
            raise SourceRevisionResolutionError(
                "active source revision member changed",
                reason_code="active_source_member_changed",
            )

        monkeypatch.setattr(
            "agent_knowledge.couchdb_source.session_memory_materializer.materialize_and_project",
            _fail_after_successor_activation,
        )
        argv = ["--approval", str(tmp_path / "approval.json"), "--session-id-hash", sid]
        approval = _write_approval(tmp_path, argv=argv)
        rc, report = _run(
            [*argv[:1], str(approval), *argv[2:]],
            store,
            projector=RecordingSessionMemoryProjector(),
        )

        # The watch ACKs exit-0 runs: a moved identity must stay retryable so
        # the event is redelivered (NAK) instead of silently dropped.
        assert rc == 1
        assert report["failed"] == 1
        assert [row["status"] for row in report["sessions"]] == ["failed"]

    def test_release_keeps_suppression_when_pointer_unreadable(self) -> None:
        from agent_knowledge.couchdb_source.build_cli import _release_changed_exhausted

        class _UnreadableStore:
            def get(self, _doc_id):
                raise RuntimeError("store unavailable")

        identity = "sha256:" + "1" * 64
        exhausted = {identity: "sha256:" + "2" * 64}
        pending_attempts = {identity: 3}

        _release_changed_exhausted(_UnreadableStore(), exhausted, pending_attempts)

        assert exhausted == {identity: "sha256:" + "2" * 64}
        assert pending_attempts == {identity: 3}


# ---------------------------------------------------------------------------
# Approval gate tests (live run)
# ---------------------------------------------------------------------------


class TestApprovalGate:
    def test_live_run_without_approval_fails_closed(self, tmp_path) -> None:
        store = InMemoryCouchDBSourceStore()
        _build_synthetic_session(store, provider="claude", project="neurons", raw_id="s1")

        # No --approval arg
        rc, report = _run([], store)
        assert rc == 2
        assert report.get("error") == "approval_rejected"

    def test_live_run_with_missing_approval_file_fails(self, tmp_path) -> None:
        store = InMemoryCouchDBSourceStore()
        _build_synthetic_session(store, provider="claude", project="neurons", raw_id="s1")

        rc, report = _run(["--approval", str(tmp_path / "nonexistent.json")], store)
        assert rc == 2
        assert "approval_rejected" == report.get("error")

    def test_live_run_with_unapproved_payload_fails(self, tmp_path) -> None:
        store = InMemoryCouchDBSourceStore()
        _build_synthetic_session(store, provider="claude", project="neurons", raw_id="s1")
        argv = ["--approval", str(tmp_path / "approval.json")]

        payload = {
            "schema_version": "agent_knowledge_live_approval.v1",
            "operation": "couchdb_session_memory_build",
            "operator_approval": {"approved": False},  # not approved
            "redaction_required": True,
            "rollback_or_abort_criteria": ["abort on error"],
            "timeout_seconds": 60,
            "command": {"argv": argv},
        }
        (tmp_path / "approval.json").write_text(json.dumps(payload), encoding="utf-8")

        rc, report = _run(argv, store)
        assert rc == 2
        assert report.get("error") == "approval_rejected"

    def test_live_run_with_wrong_operation_fails(self, tmp_path) -> None:
        store = InMemoryCouchDBSourceStore()
        _build_synthetic_session(store, provider="claude", project="neurons", raw_id="s1")
        argv = ["--approval", str(tmp_path / "approval.json")]

        payload = {
            "schema_version": "agent_knowledge_live_approval.v1",
            "operation": "wrong_operation",  # mismatch
            "operator_approval": {"approved": True},
            "redaction_required": True,
            "rollback_or_abort_criteria": ["abort on error"],
            "timeout_seconds": 60,
            "command": {"argv": argv},
        }
        (tmp_path / "approval.json").write_text(json.dumps(payload), encoding="utf-8")

        rc, report = _run(argv, store)
        assert rc == 2
        assert report.get("error") == "approval_rejected"

    def test_live_run_with_argv_mismatch_fails(self, tmp_path) -> None:
        store = InMemoryCouchDBSourceStore()
        _build_synthetic_session(store, provider="claude", project="neurons", raw_id="s1")
        actual_argv = ["--approval", str(tmp_path / "approval.json")]
        # approval contains different argv
        wrong_argv = ["--approval", str(tmp_path / "approval.json"), "--extra"]

        payload = {
            "schema_version": "agent_knowledge_live_approval.v1",
            "operation": "couchdb_session_memory_build",
            "operator_approval": {"approved": True},
            "redaction_required": True,
            "rollback_or_abort_criteria": ["abort on error"],
            "timeout_seconds": 60,
            "command": {"argv": wrong_argv},  # different from actual
        }
        (tmp_path / "approval.json").write_text(json.dumps(payload), encoding="utf-8")

        rc, report = _run(actual_argv, store)
        assert rc == 2
        assert report.get("error") == "approval_rejected"


# ---------------------------------------------------------------------------
# Live run tests (with valid approval)
# ---------------------------------------------------------------------------

class TestLiveRun:
    @pytest.mark.parametrize(
        ("resolution", "expected_count"),
        [
            ("new_local_v1_over_unverifiable_legacy", 1),
            ("local_v1_preferred", 0),
        ],
    )
    def test_live_run_counts_only_new_local_identity_conflicts(
        self,
        tmp_path,
        resolution: str,
        expected_count: int,
    ) -> None:
        class AutoResolvingProjector(RecordingSessionMemoryProjector):
            last_local_identity_resolution = ""
            last_local_identity_bypassed_rows = 0

            def project(self, *, target_profile: str, document: dict) -> str:
                chunk_id = super().project(
                    target_profile=target_profile,
                    document=document,
                )
                self.last_local_identity_resolution = resolution
                return chunk_id

        store = InMemoryCouchDBSourceStore()
        _build_synthetic_session(store, provider="claude", project="neurons", raw_id="s1")
        approval_path = tmp_path / "approval.json"
        argv = ["--approval", str(approval_path)]
        _write_approval(tmp_path, argv=argv)

        rc, report = _run(argv, store, projector=AutoResolvingProjector())

        assert rc == 0
        assert report["selected"] == 1
        assert report["projected"] == 1
        assert report["identity_conflicts_auto_resolved"] == expected_count

    def test_live_run_projects_pending_sessions(self, tmp_path) -> None:
        store = InMemoryCouchDBSourceStore()
        _build_synthetic_session(store, provider="claude", project="neurons", raw_id="s1")
        _build_synthetic_session(store, provider="claude", project="neurons", raw_id="s2")

        approval_path = tmp_path / "approval.json"
        argv = ["--approval", str(approval_path)]
        approval_payload = {
            "schema_version": "agent_knowledge_live_approval.v1",
            "operation": "couchdb_session_memory_build",
            "operator_approval": {"approved": True},
            "redaction_required": True,
            "rollback_or_abort_criteria": ["abort on error"],
            "timeout_seconds": 60,
            "command": {"argv": argv},
        }
        approval_path.write_text(json.dumps(approval_payload), encoding="utf-8")

        projector = RecordingSessionMemoryProjector()
        projector.last_segments_total = 3
        projector.last_segments_reused = 1
        projector.last_segments_embedded = 2
        rc, report = _run(argv, store, projector=projector)

        assert rc == 0
        assert report["schema_version"] == BUILD_CLI_SCHEMA_VERSION
        assert report["dry_run"] is False
        assert report["selected"] == 2
        assert report["projected"] == 2
        assert report["failed"] == 0
        assert len(projector.calls) == 2
        assert report["segments_total"] == 6
        assert report["segments_reused"] == 2
        assert report["segments_embedded"] == 4

    def test_live_run_emits_valid_json_report(self, tmp_path) -> None:
        store = InMemoryCouchDBSourceStore()
        _build_synthetic_session(store, provider="codex", project="openclaw", raw_id="s1")

        approval_path = tmp_path / "approval.json"
        argv = ["--approval", str(approval_path)]
        approval_payload = {
            "schema_version": "agent_knowledge_live_approval.v1",
            "operation": "couchdb_session_memory_build",
            "operator_approval": {"approved": True},
            "redaction_required": True,
            "rollback_or_abort_criteria": ["abort on error"],
            "timeout_seconds": 60,
            "command": {"argv": argv},
        }
        approval_path.write_text(json.dumps(approval_payload), encoding="utf-8")

        projector = RecordingSessionMemoryProjector()
        rc, report = _run(argv, store, projector=projector)

        # Report must have all required keys
        for key in (
            "schema_version",
            "dry_run",
            "selected",
            "projected",
            "failed",
            "skipped",
            "identity_conflicts_auto_resolved",
            "segments_total",
            "segments_reused",
            "segments_embedded",
        ):
            assert key in report, f"missing key: {key}"
    def test_live_run_records_projection_state_in_store(self, tmp_path) -> None:
        store = InMemoryCouchDBSourceStore()
        sid = _build_synthetic_session(store, provider="claude", project="neurons", raw_id="sess-a")

        approval_path = tmp_path / "approval.json"
        argv = ["--approval", str(approval_path)]
        approval_payload = {
            "schema_version": "agent_knowledge_live_approval.v1",
            "operation": "couchdb_session_memory_build",
            "operator_approval": {"approved": True},
            "redaction_required": True,
            "rollback_or_abort_criteria": ["abort on error"],
            "timeout_seconds": 60,
            "command": {"argv": argv},
        }
        approval_path.write_text(json.dumps(approval_payload), encoding="utf-8")

        projector = RecordingSessionMemoryProjector()
        rc, _ = _run(argv, store, projector=projector)
        assert rc == 0

        state = store.get(dm.projection_state_doc_id(sid))
        assert state is not None
        receipt = state["backend_receipts"]["postgres_pgvector"]
        assert receipt["projection_status"] == dm.ProjectionStatus.PROJECTED
        assert receipt["projected_source_hash"] == session_source_revision_from_couchdb_source(
            session_id_hash=sid,
            source_store=store,
        )

    def test_live_run_projector_target_profile_is_session_memory(self, tmp_path) -> None:
        store = InMemoryCouchDBSourceStore()
        _build_synthetic_session(store, provider="claude", project="neurons", raw_id="s1")

        approval_path = tmp_path / "approval.json"
        argv = ["--approval", str(approval_path)]
        approval_payload = {
            "schema_version": "agent_knowledge_live_approval.v1",
            "operation": "couchdb_session_memory_build",
            "operator_approval": {"approved": True},
            "redaction_required": True,
            "rollback_or_abort_criteria": ["abort on error"],
            "timeout_seconds": 60,
            "command": {"argv": argv},
        }
        approval_path.write_text(json.dumps(approval_payload), encoding="utf-8")

        projector = RecordingSessionMemoryProjector()
        _run(argv, store, projector=projector)

        assert projector.calls[0]["target_profile"] == dm.INDEX_RECALL_PROFILE


class TestProjectorCleanup:
    def test_close_if_supported_calls_close_once(self) -> None:
        calls = []

        class _Closable:
            def close(self):
                calls.append("closed")

        _close_if_supported(_Closable())

        assert calls == ["closed"]

    def test_close_if_supported_ignores_missing_or_failing_close(self) -> None:
        class _Failing:
            def close(self):
                raise RuntimeError("close failed")

        _close_if_supported(object())
        _close_if_supported(_Failing())


# ---------------------------------------------------------------------------
# Idempotency tests
# ---------------------------------------------------------------------------

class TestIdempotency:
    def test_already_projected_sessions_skipped_on_rerun(self, tmp_path) -> None:
        store = InMemoryCouchDBSourceStore()
        sid1 = _build_synthetic_session(store, provider="claude", project="neurons", raw_id="s1")
        _build_synthetic_session(store, provider="claude", project="neurons", raw_id="s2")

        # First run: projects both
        approval_path = tmp_path / "approval.json"
        argv = ["--approval", str(approval_path)]
        approval_payload = {
            "schema_version": "agent_knowledge_live_approval.v1",
            "operation": "couchdb_session_memory_build",
            "operator_approval": {"approved": True},
            "redaction_required": True,
            "rollback_or_abort_criteria": ["abort on error"],
            "timeout_seconds": 60,
            "command": {"argv": argv},
        }
        approval_path.write_text(json.dumps(approval_payload), encoding="utf-8")

        projector1 = RecordingSessionMemoryProjector()
        rc, report1 = _run(argv, store, projector=projector1)
        assert rc == 0
        assert report1["projected"] == 2
        assert len(projector1.calls) == 2

        # Second run: both already PROJECTED -> none selected
        projector2 = RecordingSessionMemoryProjector()
        rc, report2 = _run(argv, store, projector=projector2)
        assert rc == 0
        assert report2["selected"] == 0
        assert report2["projected"] == 0
        assert len(projector2.calls) == 0

    def test_partial_projection_reruns_only_pending(self, tmp_path) -> None:
        store = InMemoryCouchDBSourceStore()
        sid1 = _build_synthetic_session(store, provider="claude", project="neurons", raw_id="s1")
        _build_synthetic_session(store, provider="claude", project="neurons", raw_id="s2")

        # Manually mark only s1 as projected
        _mark_projected(store, sid1, "claude", "neurons")

        approval_path = tmp_path / "approval.json"
        argv = ["--approval", str(approval_path)]
        approval_payload = {
            "schema_version": "agent_knowledge_live_approval.v1",
            "operation": "couchdb_session_memory_build",
            "operator_approval": {"approved": True},
            "redaction_required": True,
            "rollback_or_abort_criteria": ["abort on error"],
            "timeout_seconds": 60,
            "command": {"argv": argv},
        }
        approval_path.write_text(json.dumps(approval_payload), encoding="utf-8")

        projector = RecordingSessionMemoryProjector()
        rc, report = _run(argv, store, projector=projector)

        assert rc == 0
        assert report["selected"] == 1  # only s2 pending
        assert report["projected"] == 1
        assert len(projector.calls) == 1


# ---------------------------------------------------------------------------
# Report redaction: no raw ids/paths/bodies in output
# ---------------------------------------------------------------------------

class TestReportRedaction:
    def test_report_does_not_contain_raw_session_id_hash(self, tmp_path) -> None:
        store = InMemoryCouchDBSourceStore()
        sid = _build_synthetic_session(store, provider="claude", project="neurons", raw_id="s1")

        rc, report = _run(["--dry-run"], store)

        output_str = json.dumps(report)
        # The raw sha256 hex portion of the session_id_hash should not appear in the report
        # (report only contains counts)
        assert sid not in output_str

    def test_report_keys_are_only_counts_and_schema(self, tmp_path) -> None:
        store = InMemoryCouchDBSourceStore()
        _build_synthetic_session(store, provider="claude", project="neurons", raw_id="s1")

        rc, report = _run(["--dry-run"], store)

        allowed_keys = {"schema_version", "dry_run", "selected", "projected", "failed", "skipped"}
        assert set(report.keys()) <= allowed_keys

class _EgressBlockedProjector:
    def project(self, *, target_profile: str, document: dict) -> str:
        raise ValueError(EGRESS_POLICY_ERROR)


class TestProjectionAttemptAudit:
    def test_lane_success_restores_remaining_terminal_summary(self) -> None:
        remote_hash = "sha256:" + "1" * 64
        local_hash = "sha256:" + "2" * 64
        state = {"projection_status": dm.ProjectionStatus.PENDING}
        state = _with_projection_attempt(
            state,
            backend="postgres_pgvector",
            status=dm.ProjectionStatus.FAILED,
            reason="secret_egress_policy",
            source_hash=remote_hash,
        )
        state = _with_projection_attempt(
            state,
            backend="postgres_pgvector_local",
            status=dm.ProjectionStatus.FAILED,
            reason="inconsistent_hermes_project_scope",
            source_hash=local_hash,
        )
        assert state["terminal_failure_backend"] == "postgres_pgvector_local"
        assert state["terminal_failure_reason"] == "inconsistent_hermes_project_scope"

        state = _with_projection_attempt(
            state,
            backend="postgres_pgvector_local",
            status=dm.ProjectionStatus.PROJECTED,
            reason="",
            source_hash=local_hash,
        )

        assert state["projection_attempt"]["postgres_pgvector"]["reason"] == "secret_egress_policy"
        assert state["terminal_failure_backend"] == "postgres_pgvector"
        assert state["terminal_failure_reason"] == "secret_egress_policy"
        assert state["terminal_failure_source_hash"] == remote_hash
        assert state["terminal_failure_policy_version"] == PG_INPUT_POLICY_VERSION
        assert state["failure_reason"] == "secret_egress_policy"
        assert state["failure_source_hash"] == remote_hash

    def test_terminal_failure_on_projected_session_is_audited_and_blocked(self) -> None:
        store = InMemoryCouchDBSourceStore()
        sid = _build_synthetic_session(
            store, provider="claude", project="neurons", raw_id="egress-refresh"
        )
        materialized = materialize_session_memory(session_id_hash=sid, store=store)
        old_source_hash = "sha256:" + "b" * 64
        state = dm.build_projection_state_document(
            session_id_hash=sid,
            provider="claude",
            project="neurons",
            projection_status=dm.ProjectionStatus.PENDING,
        )
        state["source_hash"] = materialized.source_hash
        state["backend_receipts"] = {
            "postgres_pgvector": {
                "projection_status": dm.ProjectionStatus.PROJECTED,
                "projected_source_hash": old_source_hash,
                "active_content_hash": "sha256:" + "a" * 64,
                "session_memory_knowledge_id": "old-ref",
                "provider": "claude",
                "project": "neurons",
            }
        }
        store.put(state)

        result = project_session_memory(
            materialized=materialized,
            store=store,
            projector=_EgressBlockedProjector(),
            backend="postgres_pgvector",
        )
        assert result["status"] == dm.ProjectionStatus.FAILED
        assert result["reason"] == "secret_egress_policy"

        persisted = store.get(dm.projection_state_doc_id(sid))
        receipt = persisted["backend_receipts"]["postgres_pgvector"]
        # The last successful mapping must survive the failed refresh.
        assert receipt["projection_status"] == dm.ProjectionStatus.PROJECTED
        assert receipt["projected_source_hash"] == old_source_hash
        attempt = persisted["projection_attempt"]["postgres_pgvector"]
        assert attempt["status"] == dm.ProjectionStatus.FAILED
        assert attempt["reason"] == "secret_egress_policy"
        assert attempt["source_hash"] == materialized.source_hash
        assert attempt["policy_version"] == PG_INPUT_POLICY_VERSION
        assert persisted["failure_reason"] == "secret_egress_policy"
        assert persisted["terminal_failure_reason"] == "secret_egress_policy"
        assert persisted["terminal_failure_source_hash"] == materialized.source_hash

        assert (
            _select_sessions_needing_projection(
                store, limit=0, backend="postgres_pgvector"
            )
            == []
        )

        # A new source revision must re-queue the session without an operator action.
        distinct_chunk = TranscriptChunk.from_text(
            chunk_id="chunk_01",
            session_id_hash=sid,
            provider="claude",
            project="neurons",
            turn_start_index=1,
            turn_end_index=1,
            text="a distinct follow-up was observed",
        )
        store.put(dm.build_conversation_chunk_document(chunk=distinct_chunk))
        selected = _select_sessions_needing_projection(
            store, limit=0, backend="postgres_pgvector"
        )
        assert [session["session_id_hash"] for session in selected] == [sid]

    def test_legacy_top_level_failure_is_not_hidden_by_projected_receipt(self) -> None:
        store = InMemoryCouchDBSourceStore()
        sid = _build_synthetic_session(
            store, provider="claude", project="neurons", raw_id="legacy-egress"
        )
        source_hash = session_source_revision_from_couchdb_source(
            session_id_hash=sid, source_store=store
        )
        state = dm.build_projection_state_document(
            session_id_hash=sid,
            provider="claude",
            project="neurons",
            projection_status="failed",
            failure_reason="secret_egress_policy",
        )
        state["failure_source_hash"] = source_hash
        state["backend_receipts"] = {
            "postgres_pgvector": {
                "projection_status": "projected",
                "projected_source_hash": "sha256:" + "d" * 64,
                "active_content_hash": "sha256:" + "a" * 64,
                "session_memory_knowledge_id": "old-ref",
                "provider": "claude",
                "project": "neurons",
            }
        }
        store.put(state)

        assert (
            _select_sessions_needing_projection(
                store, limit=0, backend="postgres_pgvector"
            )
            == []
        )

    def test_policy_version_bump_requeues_stale_terminal_attempt(
        self, tmp_path, monkeypatch
    ) -> None:
        store = InMemoryCouchDBSourceStore()
        sid = _build_synthetic_session(
            store, provider="claude", project="neurons", raw_id="policy-bump"
        )
        source_hash = session_source_revision_from_couchdb_source(
            session_id_hash=sid, source_store=store
        )
        old_version = PG_INPUT_POLICY_VERSION - 1
        state = dm.build_projection_state_document(
            session_id_hash=sid,
            provider="claude",
            project="neurons",
            projection_status=dm.ProjectionStatus.PENDING,
        )
        state["source_hash"] = source_hash
        state["backend_receipts"] = {
            "postgres_pgvector": {
                "projection_status": dm.ProjectionStatus.PROJECTED,
                "projected_source_hash": "sha256:" + "e" * 64,
                "active_content_hash": "sha256:" + "a" * 64,
                "session_memory_knowledge_id": "old-ref",
                "provider": "claude",
                "project": "neurons",
            }
        }
        state["projection_attempt"] = {
            "postgres_pgvector": {
                "status": dm.ProjectionStatus.FAILED,
                "reason": "secret_egress_policy",
                "source_hash": source_hash,
                "recorded_at": "2026-10-22T00:00:00+00:00",
                "policy_version": old_version,
            }
        }
        state["terminal_failure_policy_version"] = old_version
        state["terminal_failure_source_hash"] = source_hash
        state["terminal_failure_reason"] = "secret_egress_policy"
        store.put(state)

        checkpoint_path = tmp_path / "selection-checkpoint.json"
        monkeypatch.setenv("SESSION_MEMORY_SELECTION_CHECKPOINT", str(checkpoint_path))
        monkeypatch.setenv("SESSION_MEMORY_SELECTION_MODE", "incremental")
        sequence = store.read_change_sequence()

        def write_checkpoint(policy_version: int) -> None:
            checkpoint_path.write_text(
                json.dumps(
                    {
                        "schema_version": "session_memory_selection_checkpoint.v1",
                        "pg_input_policy_version": policy_version,
                        "last_seq": sequence,
                        "updated_at": "2026-10-22T00:00:00+00:00",
                    }
                ),
                encoding="utf-8",
            )

        write_checkpoint(PG_INPUT_POLICY_VERSION)
        assert (
            _select_sessions_for_cycle(
                store,
                limit=10,
                project="",
                provider="",
                backend="postgres_pgvector",
                mode="incremental",
            )
            == []
        )

        write_checkpoint(old_version)
        selected = _select_sessions_for_cycle(
            store,
            limit=10,
            project="",
            provider="",
            backend="postgres_pgvector",
            mode="incremental",
        )
        assert [session["session_id_hash"] for session in selected] == [sid]

    def test_source_revision_change_is_audited_without_blocking_new_revision(self) -> None:
        store = InMemoryCouchDBSourceStore()
        sid = _build_synthetic_session(
            store, provider="claude", project="neurons", raw_id="egress-race"
        )
        materialized = materialize_session_memory(session_id_hash=sid, store=store)
        old_source_hash = "sha256:" + "c" * 64
        state = dm.build_projection_state_document(
            session_id_hash=sid,
            provider="claude",
            project="neurons",
            projection_status=dm.ProjectionStatus.PENDING,
        )
        state["source_hash"] = materialized.source_hash
        state["backend_receipts"] = {
            "postgres_pgvector": {
                "projection_status": dm.ProjectionStatus.PROJECTED,
                "projected_source_hash": old_source_hash,
                "active_content_hash": "sha256:" + "a" * 64,
                "session_memory_knowledge_id": "old-ref",
                "provider": "claude",
                "project": "neurons",
            }
        }
        store.put(state)

        # The source advances after materialization but before the commit.
        distinct_chunk = TranscriptChunk.from_text(
            chunk_id="chunk_01",
            session_id_hash=sid,
            provider="claude",
            project="neurons",
            turn_start_index=1,
            turn_end_index=1,
            text="a distinct follow-up was observed",
        )
        store.put(dm.build_conversation_chunk_document(chunk=distinct_chunk))

        result = project_session_memory(
            materialized=materialized,
            store=store,
            projector=_EgressBlockedProjector(),
            backend="postgres_pgvector",
        )
        assert result["status"] == dm.ProjectionStatus.FAILED
        assert result["state_write_skipped"] == "source_revision_changed"

        persisted = store.get(dm.projection_state_doc_id(sid))
        attempt = persisted["projection_attempt"]["postgres_pgvector"]
        assert attempt["source_hash"] == materialized.source_hash
        assert attempt["reason"] == "secret_egress_policy"

        # The audit is for the stale revision, so the new revision must be selected.
        selected = _select_sessions_needing_projection(
            store, limit=0, backend="postgres_pgvector"
        )
        assert [session["session_id_hash"] for session in selected] == [sid]




# ---------------------------------------------------------------------------
# Explicit session selection (--session-id-hash, event-driven RUN_MODE=watch)
# ---------------------------------------------------------------------------

class TestExplicitSessionSelection:
    def test_explicit_sessions_bypass_checkpoint_and_report_per_session(self, tmp_path, monkeypatch) -> None:
        store = InMemoryCouchDBSourceStore()
        sid1 = _build_synthetic_session(store, provider="claude", project="neurons", raw_id="s1")
        _build_synthetic_session(store, provider="claude", project="neurons", raw_id="s2")
        checkpoint_path = tmp_path / "selection-checkpoint.json"
        monkeypatch.setenv("SESSION_MEMORY_SELECTION_CHECKPOINT", str(checkpoint_path))

        argv = ["--session-id-hash", sid1, "--approval", str(tmp_path / "approval.json")]
        _write_approval(tmp_path, argv=argv)
        projector = RecordingSessionMemoryProjector()
        rc, report = _run(argv, store, projector=projector)

        assert rc == 0
        assert report["selected"] == 1 and report["projected"] == 1
        assert report["sessions"] == [{"session_id_hash": sid1, "status": "projected", "error_class": ""}]
        assert len(projector.calls) == 1
        assert not checkpoint_path.exists()  # explicit runs never write the checkpoint

    def test_explicit_sessions_accept_comma_lists_and_dedup(self, tmp_path) -> None:
        store = InMemoryCouchDBSourceStore()
        sid1 = _build_synthetic_session(store, provider="claude", project="neurons", raw_id="s1")
        sid2 = _build_synthetic_session(store, provider="claude", project="neurons", raw_id="s2")

        argv = ["--session-id-hash", f"{sid1},{sid2}", "--session-id-hash", sid1, "--approval", str(tmp_path / "approval.json")]
        _write_approval(tmp_path, argv=argv)
        rc, report = _run(argv, store, projector=RecordingSessionMemoryProjector())

        assert rc == 0
        assert [row["session_id_hash"] for row in report["sessions"]] == [sid1, sid2]

    def test_malformed_session_id_hash_fails_closed(self, tmp_path) -> None:
        store = InMemoryCouchDBSourceStore()
        argv = ["--session-id-hash", "raw-session-id", "--approval", str(tmp_path / "approval.json")]
        _write_approval(tmp_path, argv=argv)

        rc, report = _run(argv, store)

        assert rc == 2
        assert report["error"] == "invalid_session_id_hash"
        assert "raw-session-id" not in json.dumps(report)

    def test_regular_cycle_report_also_lists_sessions(self, tmp_path) -> None:
        store = InMemoryCouchDBSourceStore()
        sid1 = _build_synthetic_session(store, provider="claude", project="neurons", raw_id="s1")
        argv = ["--approval", str(tmp_path / "approval.json")]
        _write_approval(tmp_path, argv=argv)

        rc, report = _run(argv, store, projector=RecordingSessionMemoryProjector())

        assert rc == 0
        assert report["sessions"] == [{"session_id_hash": sid1, "status": "projected", "error_class": ""}]

    def test_bare_hex_session_id_hash_is_normalised_to_stored_form(self, tmp_path) -> None:
        store = InMemoryCouchDBSourceStore()
        sid1 = _build_synthetic_session(store, provider="claude", project="neurons", raw_id="s1")
        assert sid1.startswith("sha256:")
        bare_upper = sid1.split(":", 1)[1].upper()

        argv = ["--session-id-hash", bare_upper, "--approval", str(tmp_path / "approval.json")]
        _write_approval(tmp_path, argv=argv)
        projector = RecordingSessionMemoryProjector()
        rc, report = _run(argv, store, projector=projector)

        assert rc == 0
        assert report["sessions"] == [{"session_id_hash": sid1, "status": "projected", "error_class": ""}]
        assert len(projector.calls) == 1

    def test_other_prefix_or_wrong_length_session_id_hash_is_rejected(self, tmp_path) -> None:
        for bad in ("md5:" + "a" * 64, "a" * 63, "sha256:" + "a" * 63):
            store = InMemoryCouchDBSourceStore()
            argv = ["--session-id-hash", bad, "--approval", str(tmp_path / "approval.json")]
            _write_approval(tmp_path, argv=argv)
            rc, report = _run(argv, store)
            assert rc == 2 and report["error"] == "invalid_session_id_hash", bad

    def test_expected_target_digest_mismatch_blocks_before_projection(self, tmp_path) -> None:
        store = InMemoryCouchDBSourceStore()
        sid1 = _build_synthetic_session(store, provider="claude", project="neurons", raw_id="s1")
        wrong_digest = "sha256:" + "0" * 64
        argv = [
            "--session-id-hash", sid1,
            "--expected-target-digest", wrong_digest,
            "--approval", str(tmp_path / "approval.json"),
        ]
        _write_approval(tmp_path, argv=argv)
        projector = RecordingSessionMemoryProjector()

        rc, report = _run(argv, store, projector=projector)

        assert rc == 2
        assert report["error"] == "target_digest_mismatch"
        assert report["expected_target_digest_match"] is False
        assert len(projector.calls) == 0
        assert sid1 not in json.dumps(report)

    def test_matching_digest_and_redaction_are_reported_without_raw_ids(self, tmp_path) -> None:
        store = InMemoryCouchDBSourceStore()
        sid1 = _build_synthetic_session(store, provider="claude", project="neurons", raw_id="s1")
        digest = _explicit_target_set_digest([sid1])
        argv = [
            "--session-id-hash", sid1,
            "--expected-target-digest", digest,
            "--redact-session-ids",
            "--approval", str(tmp_path / "approval.json"),
        ]
        _write_approval(tmp_path, argv=argv)
        projector = RecordingSessionMemoryProjector()

        rc, report = _run(argv, store, projector=projector)

        assert rc == 0
        assert report["target_set_digest"] == digest
        assert report["expected_target_digest_match"] is True
        assert report["explicit_target_preflight"]["source_ready"] is True
        assert report["execution_atomicity"] == "per_session_non_atomic"
        assert report["sessions"] == [
            {
                "session_id_hash_prefix": sid1.split(":", 1)[1][:10],
                "status": "projected",
                "error_class": "",
            }
        ]
        assert sid1 not in json.dumps(report)

    def test_explicit_preflight_blocks_digest_bound_batch_when_any_target_source_is_missing(self, tmp_path) -> None:
        store = InMemoryCouchDBSourceStore()
        sid1 = _build_synthetic_session(store, provider="claude", project="neurons", raw_id="s1")
        missing = "sha256:" + "f" * 64
        digest = _explicit_target_set_digest([sid1, missing])
        argv = [
            "--session-id-hash", f"{sid1},{missing}",
            "--expected-target-digest", digest,
            "--approval", str(tmp_path / "approval.json"),
        ]
        _write_approval(tmp_path, argv=argv)
        projector = RecordingSessionMemoryProjector()

        rc, report = _run(argv, store, projector=projector)

        assert rc == 2
        assert report["error"] == "explicit_target_preflight_failed"
        assert report["explicit_target_preflight"]["target_count"] == 2
        assert report["explicit_target_preflight"]["source_ready_count"] == 1
        assert report["explicit_target_preflight"]["source_ready"] is False
        assert len(projector.calls) == 0
        assert sid1 not in json.dumps(report)
        assert missing not in json.dumps(report)

    def test_missing_explicit_source_without_digest_preserves_event_driven_batch_behavior(self, tmp_path) -> None:
        store = InMemoryCouchDBSourceStore()
        sid1 = _build_synthetic_session(store, provider="claude", project="neurons", raw_id="s1")
        missing = "sha256:" + "f" * 64
        argv = [
            "--session-id-hash", f"{sid1},{missing}",
            "--approval", str(tmp_path / "approval.json"),
        ]
        _write_approval(tmp_path, argv=argv)
        projector = RecordingSessionMemoryProjector()

        rc, report = _run(argv, store, projector=projector)

        assert rc == 0
        assert len(projector.calls) == 1
        assert [row["session_id_hash"] for row in report["sessions"]] == [sid1, missing]
        assert [row["status"] for row in report["sessions"]] == ["projected", "pending"]
        # Missing source never reaches the projector: incomplete
        # materialization, not a verified enqueue (PR #675 thread 1).
        assert report["sessions"][1]["error_class"] == "materialization_loss"
        assert report["skipped"] == 1
        assert "explicit_target_preflight" not in report
        assert "execution_atomicity" not in report

    def test_explicit_dry_run_preflight_blocks_missing_source_without_writes(self) -> None:
        store = InMemoryCouchDBSourceStore()
        sid1 = _build_synthetic_session(store, provider="claude", project="neurons", raw_id="s1")
        missing = "sha256:" + "f" * 64
        argv = ["--dry-run", "--session-id-hash", f"{sid1},{missing}"]

        rc, report = _run(argv, store)

        assert rc == 2
        assert report["error"] == "explicit_target_preflight_failed"
        assert report["explicit_target_preflight"]["target_count"] == 2
        assert report["explicit_target_preflight"]["source_ready_count"] == 1
        assert report["explicit_target_preflight"]["source_ready"] is False
        assert sid1 not in json.dumps(report)
        assert missing not in json.dumps(report)

    def test_explicit_preflight_reads_only_document_types(self) -> None:
        class FieldsRecordingStore(InMemoryCouchDBSourceStore):
            def __init__(self) -> None:
                super().__init__()
                self.fields_seen: list[list[str] | None] = []

            def find_by_session(self, *args, **kwargs):
                self.fields_seen.append(kwargs.get("fields"))
                return super().find_by_session(*args, **kwargs)

        store = FieldsRecordingStore()
        sid1 = _build_synthetic_session(store, provider="claude", project="neurons", raw_id="s1")
        argv = ["--dry-run", "--session-id-hash", sid1]

        rc, report = _run(argv, store)

        assert rc == 0
        assert report["explicit_target_preflight"]["source_ready"] is True
        assert store.fields_seen == [["doc_type"]]

    def test_explicit_dry_run_reports_preflight_counts_without_writes_or_approval(self, tmp_path) -> None:
        store = InMemoryCouchDBSourceStore()
        sid1 = _build_synthetic_session(store, provider="claude", project="neurons", raw_id="s1")
        argv = ["--dry-run", "--session-id-hash", sid1]

        rc, report = _run(argv, store)

        assert rc == 0
        assert report["dry_run"] is True
        assert report["selected"] == 1
        assert report["target_set_digest"] == _explicit_target_set_digest([sid1])
        assert report["explicit_target_preflight"] == {
            "target_count": 1,
            "transcript_session_present_count": 1,
            "conversation_chunk_present_count": 1,
            "coverage_manifest_present_count": 1,
            "projection_state_present_count": 0,
            "source_ready_count": 1,
            "source_ready": True,
        }
        assert not (tmp_path / "approval.json").exists()


def test_embedding_chunks_pending_records_pending_projection_state(tmp_path) -> None:
    from agent_knowledge.rag_ingress.pg_embedding_chunks import EmbeddingChunksPending

    store = InMemoryCouchDBSourceStore()
    sid = _build_synthetic_session(store, provider="claude", project="neurons", raw_id="deferred-pending")
    approval_path = tmp_path / "approval.json"
    argv = ["--approval", str(approval_path)]
    approval_path.write_text(json.dumps({
        "schema_version": "agent_knowledge_live_approval.v1",
        "operation": "couchdb_session_memory_build",
        "operator_approval": {"approved": True},
        "redaction_required": True,
        "rollback_or_abort_criteria": ["abort on error"],
        "timeout_seconds": 60,
        "command": {"argv": argv},
    }), encoding="utf-8")

    class PendingProjector:
        def project(self, **_kwargs):
            # Simulate the durable-enqueue raise site (outbox inserts already
            # committed in PgSessionMemoryProjector's deferred branch).
            raise EmbeddingChunksPending(durable_deferred_enqueue=True)

    rc, report = _run(argv, store, projector=PendingProjector())

    assert rc == 0
    assert report["selected"] == 1
    assert report["projected"] == 0
    assert report["failed"] == 0
    assert report["sessions"][0]["status"] == "pending"
    # Verified-enqueue marker surfaced on the row so stream_report can count
    # this pending outcome as durable progress (PR #675 thread 1).
    assert report["sessions"][0]["error_class"] == "embedding_chunks_pending"
    state = store.get(dm.projection_state_doc_id(sid))
    assert state is not None
    receipt = state["backend_receipts"]["postgres_pgvector"]
    assert receipt["projection_status"] == dm.ProjectionStatus.PENDING
    assert receipt["failure_reason"] == "embedding_chunks_pending"
    assert receipt.get("projected_source_hash") in ("", None)
    assert receipt.get("session_memory_knowledge_id") in ("", None)


def test_unverified_embedding_pending_is_not_verified_progress(tmp_path) -> None:
    """Lock-contention/budget deferral enqueued nothing (PR #675 round 2).

    A bare EmbeddingChunksPending (e.g. BoundedPgEmbedding cache flock
    contention) still records the same retryable PENDING projection state,
    but the surfaced row reason must be the unverified variant so
    stream_report never counts it as durable progress.
    """
    from agent_knowledge.rag_ingress.pg_embedding_chunks import EmbeddingChunksPending

    assert EmbeddingChunksPending().durable_deferred_enqueue is False

    store = InMemoryCouchDBSourceStore()
    sid = _build_synthetic_session(store, provider="claude", project="neurons", raw_id="lock-pending")
    approval_path = tmp_path / "approval.json"
    argv = ["--approval", str(approval_path)]
    approval_path.write_text(json.dumps({
        "schema_version": "agent_knowledge_live_approval.v1",
        "operation": "couchdb_session_memory_build",
        "operator_approval": {"approved": True},
        "redaction_required": True,
        "rollback_or_abort_criteria": ["abort on error"],
        "timeout_seconds": 60,
        "command": {"argv": argv},
    }), encoding="utf-8")

    class LockContendedProjector:
        def project(self, **_kwargs):
            raise EmbeddingChunksPending()

    rc, report = _run(argv, store, projector=LockContendedProjector())

    assert rc == 0
    assert report["sessions"][0]["status"] == "pending"
    assert report["sessions"][0]["error_class"] == "embedding_chunks_pending_unverified"
    state = store.get(dm.projection_state_doc_id(sid))
    assert state is not None
    receipt = state["backend_receipts"]["postgres_pgvector"]
    assert receipt["projection_status"] == dm.ProjectionStatus.PENDING
    # Committed state reason stays compatible for retry; only the surfaced
    # row reason distinguishes verified enqueue from unverified deferral.
    assert receipt["failure_reason"] == "embedding_chunks_pending"


def test_projector_failure_result_carries_error_class(tmp_path) -> None:
    store = InMemoryCouchDBSourceStore()
    sid = _build_synthetic_session(store, provider="claude", project="neurons", raw_id="projector-boom")
    approval_path = tmp_path / "approval.json"
    argv = ["--approval", str(approval_path)]
    approval_path.write_text(json.dumps({
        "schema_version": "agent_knowledge_live_approval.v1",
        "operation": "couchdb_session_memory_build",
        "operator_approval": {"approved": True},
        "redaction_required": True,
        "rollback_or_abort_criteria": ["abort on error"],
        "timeout_seconds": 60,
        "command": {"argv": argv},
    }), encoding="utf-8")

    class BoomProjector:
        def project(self, **_kwargs):
            raise RuntimeError("synthetic projector boom")

    rc, report = _run(argv, store, projector=BoomProjector())

    assert rc == 1
    assert report["selected"] == 1
    assert report["failed"] == 1
    assert report["sessions"] == [
        {"session_id_hash": sid, "status": "failed", "error_class": "runtimeerror"}
    ]
