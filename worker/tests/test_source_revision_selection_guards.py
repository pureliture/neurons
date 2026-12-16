"""Bulk selection guards: deadline, invalid-active isolation, legacy budget."""

from __future__ import annotations

import time
from typing import Any

import pytest

from agent_knowledge.couchdb_source import document_model as dm
from agent_knowledge.couchdb_source.source_revision import (
    SourceRevisionDeferredBudget,
    activate_source_revision,
    iter_active_source_hashes,
    iter_legacy_source_hashes,
    resolve_active_source_revision,
)
from agent_knowledge.couchdb_source.source_store import InMemoryCouchDBSourceStore
from agent_knowledge.llm_brain_core.couchdb_projection_cli import _iter_session_revisions
from agent_knowledge.session_memory.transcript_model import TranscriptChunk, TranscriptSession


def _add_session(store: InMemoryCouchDBSourceStore, sid: str, label: str, *, project: str = "neurons") -> None:
    store.put(
        dm.build_transcript_session_document(
            session=TranscriptSession(
                session_id_hash=sid,
                provider="codex",
                project=project,
                started_at="2026-11-01T00:00:00Z",
                ended_at="2026-11-01T00:01:00Z",
            )
        )
    )
    for index in range(2):
        store.put(
            dm.build_conversation_chunk_document(
                chunk=TranscriptChunk.from_text(
                    chunk_id=f"{label}-{index}",
                    session_id_hash=sid,
                    provider="codex",
                    project=project,
                    turn_start_index=index,
                    turn_end_index=index,
                    text=f"body {label} {index}",
                )
            )
        )


def _add_chunk(store: InMemoryCouchDBSourceStore, sid: str, label: str, index: int) -> None:
    store.put(
        dm.build_conversation_chunk_document(
            chunk=TranscriptChunk.from_text(
                chunk_id=f"{label}-{index}",
                session_id_hash=sid,
                provider="codex",
                project="neurons",
                turn_start_index=index,
                turn_end_index=index,
                text=f"body {label} {index}",
            )
        )
    )


def _activated_store(label: str) -> tuple[InMemoryCouchDBSourceStore, str]:
    sid = dm.build_session_id_hash("codex", label)
    store = InMemoryCouchDBSourceStore()
    _add_session(store, sid, label)
    activate_source_revision(store=store, session_id_hash=sid)
    return store, sid


class _Delegate:
    def __init__(self, inner: Any) -> None:
        self.inner = inner

    def __getattr__(self, name: str) -> Any:
        return getattr(self.inner, name)


def test_deadline_exceeded_during_prefetch_defers() -> None:
    store, sid = _activated_store("guard-deadline")

    class SlowFetchStore(_Delegate):
        def get_many(self, doc_ids: list[str]) -> dict[str, Any]:
            time.sleep(0.3)
            return {doc_id: self.inner.get(doc_id) for doc_id in doc_ids}

    with pytest.raises(SourceRevisionDeferredBudget):
        resolve_active_source_revision(
            session_id_hash=sid,
            store=SlowFetchStore(store),  # type: ignore[arg-type]
            deadline_monotonic=time.monotonic() + 0.05,
        )


def test_past_revision_manifest_does_not_invalidate() -> None:
    store, sid = _activated_store("guard-past-manifest")
    _add_chunk(store, sid, "guard-past-manifest", 2)
    activate_source_revision(store=store, session_id_hash=sid)

    hashes, invalid = iter_active_source_hashes(store)

    assert sid in hashes
    assert sid not in invalid


def test_missing_manifest_pointer_is_invalid() -> None:
    store, sid = _activated_store("guard-missing-manifest")

    class NoManifestStore(_Delegate):
        def iter_by_type(self, doc_type: str, *args: Any, **kwargs: Any):  # type: ignore[no-untyped-def]
            if doc_type == dm.SourceDocType.SOURCE_REVISION_MANIFEST:
                return iter([])
            return self.inner.iter_by_type(doc_type, *args, **kwargs)

    hashes, invalid = iter_active_source_hashes(NoManifestStore(store))  # type: ignore[arg-type]

    assert sid not in hashes
    assert sid in invalid


def test_orphan_manifest_without_pointer_is_invalid() -> None:
    sid = dm.build_session_id_hash("codex", "guard-orphan")
    store = InMemoryCouchDBSourceStore()
    _add_session(store, sid, "guard-orphan")
    store.put(
        {
            "_id": "source_revision_manifest:guard-orphan-x",
            "doc_type": dm.SourceDocType.SOURCE_REVISION_MANIFEST,
            "session_id_hash": sid,
            "source_hash": "sha256:" + "0" * 64,
        }
    )

    hashes, invalid = iter_active_source_hashes(store)

    assert sid not in hashes
    assert sid in invalid


def test_response_too_large_manifest_scan_is_isolated() -> None:
    store, sid = _activated_store("guard-too-large")

    class TooLargeError(Exception):
        code = "couchdb_response_too_large"

    class LargeManifestStore(_Delegate):
        def iter_by_type(self, doc_type: str, *args: Any, **kwargs: Any):  # type: ignore[no-untyped-def]
            if doc_type == dm.SourceDocType.SOURCE_REVISION_MANIFEST:
                raise TooLargeError("manifest page too large")
            return self.inner.iter_by_type(doc_type, *args, **kwargs)

    hashes, invalid = iter_active_source_hashes(LargeManifestStore(store))  # type: ignore[arg-type]

    assert sid not in hashes
    assert sid in invalid


def test_legacy_scan_total_budget_omits_sessions(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("NEURON_LEGACY_SCAN_MAX_TOTAL_COMPACT_BYTES", "1")
    sid = dm.build_session_id_hash("codex", "guard-legacy-budget")
    store = InMemoryCouchDBSourceStore()
    _add_session(store, sid, "guard-legacy-budget")

    assert iter_legacy_source_hashes(store) == {}


def test_session_selection_passes_project_selector_to_legacy_scan() -> None:
    alpha = dm.build_session_id_hash("codex", "guard-selector-alpha")
    beta = dm.build_session_id_hash("codex", "guard-selector-beta")
    store = InMemoryCouchDBSourceStore()
    _add_session(store, alpha, "guard-selector-alpha", project="alpha")
    _add_session(store, beta, "guard-selector-beta", project="beta")

    selectors: list[dict] = []

    class RecordingStore(_Delegate):
        def iter_by_type(self, doc_type: str, *args: Any, **kwargs: Any):  # type: ignore[no-untyped-def]
            selector = kwargs.get("selector")
            if isinstance(selector, dict):
                selectors.append(dict(selector))
            return self.inner.iter_by_type(doc_type, *args, **kwargs)

    sessions = list(
        _iter_session_revisions(RecordingStore(store), project="alpha", provider="")  # type: ignore[arg-type]
    )

    assert [s["session_id_hash"] for s in sessions] == [alpha]
    assert any(selector.get("project") == "alpha" for selector in selectors)
