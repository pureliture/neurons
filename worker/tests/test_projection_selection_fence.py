"""Bulk snapshot fence: legacy scan fence, retry recollection, filtered probe."""

from __future__ import annotations

from typing import Any

from agent_knowledge.couchdb_source import document_model as dm
from agent_knowledge.couchdb_source.source_revision import (
    activate_source_revision,
    iter_legacy_source_hashes,
)
from agent_knowledge.couchdb_source.source_store import InMemoryCouchDBSourceStore
from agent_knowledge.llm_brain_core import couchdb_projection_cli as cli
from agent_knowledge.session_memory.transcript_model import TranscriptChunk, TranscriptSession


def _add_session(store: InMemoryCouchDBSourceStore, sid: str, label: str, *, project: str) -> None:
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
    store.put(
        dm.build_conversation_chunk_document(
            chunk=TranscriptChunk.from_text(
                chunk_id=f"{label}-0",
                session_id_hash=sid,
                provider="codex",
                project=project,
                turn_start_index=0,
                turn_end_index=0,
                text=f"body {label}",
            )
        )
    )


class _Delegate:
    def __init__(self, inner: Any) -> None:
        self.inner = inner

    def __getattr__(self, name: str) -> Any:
        return getattr(self.inner, name)


def test_legacy_scan_rejects_moving_fence() -> None:
    sid = dm.build_session_id_hash("codex", "fence-churn")
    store = InMemoryCouchDBSourceStore()
    _add_session(store, sid, "fence-churn", project="neurons")

    class ChurningStore(_Delegate):
        def __init__(self, inner: Any) -> None:
            super().__init__(inner)
            self.seq = 0

        def read_change_sequence(self) -> str:
            self.seq += 1
            return str(self.seq)

    assert iter_legacy_source_hashes(ChurningStore(store)) == {}


def test_legacy_scan_keeps_stable_fence_hashes() -> None:
    sid = dm.build_session_id_hash("codex", "fence-stable")
    store = InMemoryCouchDBSourceStore()
    _add_session(store, sid, "fence-stable", project="neurons")

    class StableStore(_Delegate):
        def read_change_sequence(self) -> str:
            return "7"

    assert set(iter_legacy_source_hashes(StableStore(store))) == {sid}


def test_probe_runs_on_first_filter_passing_session(monkeypatch: Any) -> None:
    in_sid = dm.build_session_id_hash("codex", "probe-in")
    out_sid = dm.build_session_id_hash("codex", "probe-out")
    store = InMemoryCouchDBSourceStore()
    _add_session(store, in_sid, "probe-in", project="alpha")
    _add_session(store, out_sid, "probe-out", project="beta")
    activate_source_revision(store=store, session_id_hash=in_sid)

    calls: list[str] = []
    original = cli.session_source_revision_from_couchdb_source

    def recording(*, session_id_hash: str, source_store: Any) -> str:
        calls.append(session_id_hash)
        return original(session_id_hash=session_id_hash, source_store=source_store)

    monkeypatch.setattr(cli, "session_source_revision_from_couchdb_source", recording)

    sessions = list(
        cli._iter_session_revisions(
            store,
            project="alpha",
            provider="",
            active_hashes={out_sid: "sha256:" + "0" * 64, in_sid: "sha256:" + "1" * 64},
            invalid_active=set(),
            legacy_hashes={in_sid: "sha256:" + "2" * 64},
        )
    )

    assert [s["session_id_hash"] for s in sessions] == [in_sid]
    assert calls == [in_sid]


def test_selection_recollects_bulk_snapshots_on_retry(monkeypatch: Any) -> None:
    calls = {"active": 0, "legacy": 0}

    def fake_active(source_store: Any) -> tuple[dict[str, str], set[str]]:
        calls["active"] += 1
        return {}, set()

    selectors: list[dict[str, str] | None] = []

    def fake_legacy(
        source_store: Any, selector: dict[str, str] | None = None
    ) -> dict[str, str]:
        calls["legacy"] += 1
        selectors.append(dict(selector) if selector else None)
        return {}

    monkeypatch.setattr(cli, "iter_active_source_hashes", fake_active)
    monkeypatch.setattr(cli, "iter_legacy_source_hashes", fake_legacy)

    def session_row(index: int) -> dict[str, Any]:
        return {
            "_id": f"session-{index}",
            "session_id_hash": f"sid-{index}",
            "project": "p",
            "provider": "",
            "source_hash": f"sha256:{index}",
        }

    pass_number = {"value": 0}

    def fake_iter(source_store: Any, **kwargs: Any):  # type: ignore[no-untyped-def]
        pass_number["value"] += 1
        if pass_number["value"] == 2:
            yield session_row(1)
            yield session_row(2)
        else:
            yield session_row(1)

    monkeypatch.setattr(cli, "_iter_session_revisions", fake_iter)

    selection = cli._select_sessions_bounded(
        InMemoryCouchDBSourceStore(), project="alpha", provider="codex", limit=10
    )

    assert [s["session_id_hash"] for s in selection.sessions] == ["sid-1"]
    assert calls == {"active": 2, "legacy": 2}
    assert selectors == [{"project": "alpha", "provider": "codex"}] * 2
