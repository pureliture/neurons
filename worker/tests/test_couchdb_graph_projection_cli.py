from __future__ import annotations

import base64
import hashlib
import json
import re
from pathlib import Path
from typing import Any

from agent_knowledge.couchdb_source import document_model as dm
from agent_knowledge.couchdb_source.couchdb_http_store import (
    DEFAULT_COUCHDB_REQUEST_TIMEOUT_SECONDS,
    CouchDBHttpSourceStore,
)
from agent_knowledge.couchdb_source.source_store import InMemoryCouchDBSourceStore
from agent_knowledge.couchdb_source.source_revision import LEGACY_SOURCE_SCAN_PAGE_SIZE
from agent_knowledge.ledger import Ledger
import pytest

from agent_knowledge.couchdb_source.source_revision import SourceRevisionSnapshotChangedError
from agent_knowledge.llm_brain_core import couchdb_projection_cli
from agent_knowledge.llm_brain_core.couchdb_projection_cli import run_couchdb_projection
from agent_knowledge.llm_brain_core.graph import FakeGraphMemoryAdapter
from agent_knowledge.llm_brain_core.graph_projection_status_cli import build_graph_projection_status
from agent_knowledge.llm_brain_core.runtime import (
    session_source_revision_from_couchdb_source,
)
from agent_knowledge.session_memory.transcript_model import TranscriptChunk, TranscriptSession


PROVIDER = "codex"
PROJECT = "neurons"


class _EntityFlagFakeGraph(FakeGraphMemoryAdapter):
    _extract_entities = True


class _FailingEntityGraph(_EntityFlagFakeGraph):
    def upsert_episode(self, episode):  # type: ignore[no-untyped-def]
        if episode.payload.get("session_id_hash") == self._failing_sid:
            raise ValueError("synthetic projection failure")
        return super().upsert_episode(episode)

    def __init__(self, failing_sid: str) -> None:
        super().__init__()
        self._failing_sid = failing_sid


class _FailingSetEntityGraph(_EntityFlagFakeGraph):
    def __init__(self, failing_sids: set[str]) -> None:
        super().__init__()
        self._failing_sids = set(failing_sids)

    def upsert_episode(self, episode):  # type: ignore[no-untyped-def]
        if episode.payload.get("session_id_hash") in self._failing_sids:
            raise ValueError("synthetic persistent projection failure")
        return super().upsert_episode(episode)


class _ExplodingEntityGraph(_EntityFlagFakeGraph):
    def upsert_episode(self, episode):  # type: ignore[no-untyped-def]
        raise AssertionError("graph adapter should not be called while locked")


class _DisabledEntityGraph(_EntityFlagFakeGraph):
    def upsert_episode(self, episode):  # type: ignore[no-untyped-def]
        return "skipped_disabled"


def _seed_session(
    store: InMemoryCouchDBSourceStore,
    *,
    raw_id: str,
    project: str = PROJECT,
    provider: str = PROVIDER,
    body: str = "user asked about ontology projection; assistant answered with a plan",
) -> str:
    sid = dm.build_session_id_hash(provider, raw_id)
    session = TranscriptSession(
        session_id_hash=sid,
        provider=provider,
        project=project,
        started_at="2026-06-21T00:00:00Z",
    )
    store.put(dm.build_transcript_session_document(session=session))
    chunk = TranscriptChunk.from_text(
        chunk_id=f"chunk_{raw_id}",
        session_id_hash=sid,
        provider=provider,
        project=project,
        turn_start_index=0,
        turn_end_index=0,
        text=body,
    )
    chunk_doc = dm.build_conversation_chunk_document(chunk=chunk)
    store.put(chunk_doc)
    store.put(
        dm.build_coverage_manifest_document(
            session_id_hash=sid,
            provider=provider,
            project=project,
            conversation_chunk_count=1,
            tool_evidence_bundle_count=0,
            conversation_content_hashes=[chunk_doc["content_hash"]],
            tool_evidence_coverage_hashes=[],
            project_authority={
                "project": project,
                "ambiguous": False,
                "eligible_for_retirement": True,
            },
        )
    )
    return sid


def _project(
    *,
    tmp_path: Path,
    store: InMemoryCouchDBSourceStore,
    graph_adapter: Any,
    limit: int,
    dead_letter_jsonl: Path | None = None,
    progress_jsonl: Path | None = None,
    runtime_dir: Path | None = None,
    max_projects: int = 0,
) -> dict[str, Any]:
    return run_couchdb_projection(
        ledger_path=tmp_path / "ledger.sqlite3",
        source_store=store,
        limit=limit,
        project=PROJECT,
        provider=PROVIDER,
        enable_graph=True,
        graph_required=False,
        extract_entities=True,
        reextract_entities=False,
        resume=True,
        dead_letter_jsonl=dead_letter_jsonl,
        progress_jsonl=progress_jsonl,
        report_every=100,
        max_projects=max_projects,
        graph_adapter=graph_adapter,
        runtime_dir=runtime_dir,
    )


def test_projects_more_than_one_hundred_sessions_and_resumes_entity_level(tmp_path):
    store = InMemoryCouchDBSourceStore()
    for index in range(105):
        _seed_session(store, raw_id=f"session-{index:03d}")

    first = _project(
        tmp_path=tmp_path,
        store=store,
        graph_adapter=_EntityFlagFakeGraph(),
        limit=105,
    )

    assert first["status"] == "ok"
    assert first["canonical_counts"]["selected_sessions"] == 105
    assert first["truncated"] is False
    assert "project" not in first["filters"]
    assert first["filters"]["project_set"] is True
    assert first["filters"]["project_ref"].startswith("sha256:")
    assert first["target_extraction_level"] == "entity"
    assert first["projection"]["attempted"] == 105
    assert first["projection"]["projected"] == 105
    assert first["projection"]["skipped_resumed"] == 0
    assert first["projection"]["failed"] == 0

    second = _project(
        tmp_path=tmp_path,
        store=store,
        graph_adapter=_EntityFlagFakeGraph(),
        limit=105,
    )

    assert second["status"] == "ok"
    assert second["canonical_counts"]["selected_sessions"] == 0
    assert second["projection"]["attempted"] == 0
    assert second["projection"]["projected"] == 0
    assert second["projection"]["skipped_resumed"] == 0
    assert second["projection"]["failed"] == 0


def test_source_hash_change_invalidates_graph_projection_resume(tmp_path):
    store = InMemoryCouchDBSourceStore()
    raw_id = "stable-natural-id"
    _seed_session(store, raw_id=raw_id, body="first body mentions Graphiti and Neo4j")

    first = _project(
        tmp_path=tmp_path,
        store=store,
        graph_adapter=_EntityFlagFakeGraph(),
        limit=1,
    )

    assert first["projection"]["projected"] == 1

    _seed_session(store, raw_id=raw_id, body="changed body mentions DeepSeek and Gemini")
    second = _project(
        tmp_path=tmp_path,
        store=store,
        graph_adapter=_EntityFlagFakeGraph(),
        limit=1,
    )

    assert second["projection"]["projected"] == 1
    assert second["projection"]["skipped_resumed"] == 0
    assert second["projection"]["failed"] == 0


def test_max_projects_stops_after_bounded_non_resumed_upserts(tmp_path):
    store = InMemoryCouchDBSourceStore()
    for index in range(5):
        _seed_session(store, raw_id=f"bounded-{index}")

    first = _project(
        tmp_path=tmp_path,
        store=store,
        graph_adapter=_EntityFlagFakeGraph(),
        limit=2,
    )
    assert first["projection"]["projected"] == 2

    second = _project(
        tmp_path=tmp_path,
        store=store,
        graph_adapter=_EntityFlagFakeGraph(),
        limit=5,
        max_projects=2,
    )

    assert second["status"] == "ok"
    assert second["canonical_counts"]["selected_sessions"] == 3
    assert second["projection"]["attempted"] == 2
    assert second["projection"]["skipped_resumed"] == 0
    assert second["projection"]["projected"] == 2
    assert second["projection"]["failed"] == 0
    assert second["projection"]["stopped_after_max_projects"] is True
    assert second["truncated"] is True


def test_limited_resume_prioritizes_unprojected_sessions(tmp_path):
    store = InMemoryCouchDBSourceStore()
    for index in range(3):
        _seed_session(store, raw_id=f"new-session-priority-{index}")

    first = _project(
        tmp_path=tmp_path,
        store=store,
        graph_adapter=_EntityFlagFakeGraph(),
        limit=2,
    )
    assert first["projection"]["projected"] == 2

    second = _project(
        tmp_path=tmp_path,
        store=store,
        graph_adapter=_EntityFlagFakeGraph(),
        limit=2,
    )

    assert second["projection"]["attempted"] == 1
    assert second["projection"]["projected"] == 1
    assert second["projection"]["skipped_resumed"] == 0
    assert second["projection"]["failed"] == 0


def test_reextract_advances_to_unprojected_tail_before_reprocessing_current_sessions(tmp_path):
    store = InMemoryCouchDBSourceStore()
    sids = [_seed_session(store, raw_id=f"reextract-{index}") for index in range(3)]
    # canonical selection order is (project, provider, session_id_hash); same project/
    # provider here, so the canonically-last sid stays unprojected after a limit=2 pass.
    last_unprojected = sorted(sids)[-1]

    first = _project(
        tmp_path=tmp_path,
        store=store,
        graph_adapter=_EntityFlagFakeGraph(),
        limit=2,
    )
    assert first["projection"]["projected"] == 2

    reextract_graph = _EntityFlagFakeGraph()
    second = run_couchdb_projection(
        ledger_path=tmp_path / "ledger.sqlite3",
        source_store=store,
        limit=2,
        project=PROJECT,
        provider=PROVIDER,
        enable_graph=True,
        graph_required=False,
        extract_entities=True,
        reextract_entities=True,
        resume=True,
        report_every=100,
        max_projects=0,
        graph_adapter=reextract_graph,
    )

    touched = {
        str(episode.payload.get("session_id_hash") or "")
        for episode in reextract_graph._episodes.values()
    }
    # A bounded reextract pass must first close the never-projected tail instead of
    # repeatedly spending the global limit on already-current rows.
    assert second["projection"]["attempted"] == 2
    assert last_unprojected in touched



def test_reextract_flag_reprojects_already_projected_session(tmp_path):
    store = InMemoryCouchDBSourceStore()
    _seed_session(store, raw_id="reextract-bypass")

    first = _project(
        tmp_path=tmp_path,
        store=store,
        graph_adapter=_EntityFlagFakeGraph(),
        limit=5,
    )
    assert first["projection"]["projected"] == 1

    second = run_couchdb_projection(
        ledger_path=tmp_path / "ledger.sqlite3",
        source_store=store,
        limit=5,
        project=PROJECT,
        provider=PROVIDER,
        enable_graph=True,
        graph_required=False,
        extract_entities=True,
        reextract_entities=True,
        resume=True,
        report_every=100,
        graph_adapter=_EntityFlagFakeGraph(),
    )
    assert second["status"] == "ok"
    assert second["projection"]["attempted"] == 1
    assert second["projection"]["projected"] == 1
    assert second["projection"]["skipped_resumed"] == 0


def test_no_reextract_flag_keeps_resume_skip_and_ok_exit(tmp_path, monkeypatch, capsys):
    store = InMemoryCouchDBSourceStore()
    _seed_session(store, raw_id="resume-kept")
    monkeypatch.setattr(
        couchdb_projection_cli, "_build_source_store", lambda **_kwargs: store
    )
    monkeypatch.setattr(
        couchdb_projection_cli,
        "build_graph_adapter_from_env",
        lambda **_kwargs: _EntityFlagFakeGraph(),
    )
    argv = [
        "--ledger",
        str(tmp_path / "ledger.sqlite3"),
        "--limit",
        "5",
        "--project",
        PROJECT,
        "--provider",
        PROVIDER,
        "--enable-graph",
        "--extract-entities",
        "--report-every",
        "100",
    ]

    assert couchdb_projection_cli.main(argv) == 0
    first = json.loads(capsys.readouterr().out)
    assert first["projection"]["projected"] == 1

    # No flag: resume excludes already-current sessions from selection, so the
    # second run neither re-projects nor fails; exit-code contract stays intact.
    assert couchdb_projection_cli.main(argv) == 0
    second = json.loads(capsys.readouterr().out)
    assert second["projection"]["attempted"] == 0
    assert second["projection"]["projected"] == 0
    assert second["status"] == "ok"


def test_adapter_force_reextract_bypasses_cli_resume_skip(tmp_path):
    class _ForcedEntityGraph(_EntityFlagFakeGraph):
        _force_reextract_entities = True

    store = InMemoryCouchDBSourceStore()
    _seed_session(store, raw_id="adapter-force")
    first = _project(
        tmp_path=tmp_path,
        store=store,
        graph_adapter=_EntityFlagFakeGraph(),
        limit=5,
    )
    assert first["projection"]["projected"] == 1

    second = run_couchdb_projection(
        ledger_path=tmp_path / "ledger.sqlite3",
        source_store=store,
        limit=5,
        project=PROJECT,
        provider=PROVIDER,
        enable_graph=True,
        graph_required=False,
        extract_entities=True,
        reextract_entities=False,
        resume=True,
        report_every=100,
        graph_adapter=_ForcedEntityGraph(),
    )
    assert second["projection"]["projected"] == 1
    assert second["projection"]["skipped_resumed"] == 0


def test_unscoped_limit_round_robins_across_projects_instead_of_starving_later_project(tmp_path):
    store = InMemoryCouchDBSourceStore()
    _seed_session(store, raw_id="alpha-1", project="alpha")
    _seed_session(store, raw_id="alpha-2", project="alpha")
    _seed_session(store, raw_id="beta-1", project="beta")

    first_graph = _EntityFlagFakeGraph()
    first = run_couchdb_projection(
        ledger_path=tmp_path / "ledger.sqlite3",
        source_store=store,
        limit=1,
        project="",
        provider=PROVIDER,
        enable_graph=True,
        graph_required=False,
        extract_entities=True,
        resume=True,
        graph_adapter=first_graph,
    )
    second_graph = _EntityFlagFakeGraph()
    second = run_couchdb_projection(
        ledger_path=tmp_path / "ledger.sqlite3",
        source_store=store,
        limit=1,
        project="",
        provider=PROVIDER,
        enable_graph=True,
        graph_required=False,
        extract_entities=True,
        resume=True,
        graph_adapter=second_graph,
    )

    first_projects = {
        str(episode.payload.get("project") or "")
        for episode in first_graph._episodes.values()
    }
    second_projects = {
        str(episode.payload.get("project") or "")
        for episode in second_graph._episodes.values()
    }
    assert first["projection"]["projected"] == 1
    assert second["projection"]["projected"] == 1
    assert first_projects == {"alpha"}
    assert second_projects == {"beta"}


def test_persistent_cursor_advances_past_repeated_failures_to_pending_tail(tmp_path):
    store = InMemoryCouchDBSourceStore()
    session_ids = [
        _seed_session(store, raw_id=f"persistent-failure-{index}")
        for index in range(4)
    ]
    failing = set(sorted(session_ids)[:2])
    runtime_dir = tmp_path / "runtime"

    first = _project(
        tmp_path=tmp_path,
        store=store,
        graph_adapter=_FailingSetEntityGraph(failing),
        limit=2,
        runtime_dir=runtime_dir,
    )
    second_graph = _FailingSetEntityGraph(failing)
    second = _project(
        tmp_path=tmp_path,
        store=store,
        graph_adapter=second_graph,
        limit=2,
        runtime_dir=runtime_dir,
    )

    touched_second = {
        str(episode.payload.get("session_id_hash") or "")
        for episode in second_graph._episodes.values()
    }
    assert first["status"] == "failed"
    assert first["projection"]["failed"] == 2
    assert first["scheduler"]["persistent_cursor_enabled"] is True
    assert first["scheduler"]["cursor_advance"] == 2
    assert second["status"] == "ok"
    assert second["projection"]["projected"] == 2
    assert touched_second == set(session_ids) - failing
    assert second["scheduler"]["cursor_offset"] == 2


def test_partial_projection_continues_and_writes_dead_letter(tmp_path):
    store = InMemoryCouchDBSourceStore()
    _seed_session(store, raw_id="good")
    failing_sid = _seed_session(store, raw_id="bad")
    dead_letter = tmp_path / "dead-letter.jsonl"

    report = _project(
        tmp_path=tmp_path,
        store=store,
        graph_adapter=_FailingEntityGraph(failing_sid),
        limit=2,
        dead_letter_jsonl=dead_letter,
    )

    assert report["status"] == "partial"
    assert report["projection"]["attempted"] == 2
    assert report["projection"]["projected"] == 1
    assert report["projection"]["failed"] == 1
    assert report["projection"]["failure_reasons"] == {"ValueError": 1}

    lines = [json.loads(line) for line in dead_letter.read_text(encoding="utf-8").splitlines()]
    assert len(lines) == 1
    assert lines[0]["session_id_hash"] == failing_sid
    assert "project" not in lines[0]
    assert lines[0]["project_ref"].startswith("sha256:")
    assert lines[0]["reason_code"] == "ValueError"
    assert lines[0]["stage"] == "project"


def test_hermes_profile_vs_profile_session_is_skipped_inconsistent_not_failed(tmp_path, monkeypatch):
    monkeypatch.setenv("HERMES_PROFILE_NAMES", "profile-a,profile-b")
    store = InMemoryCouchDBSourceStore()
    good_sid = _seed_session(store, raw_id="hermes-good", project="profile-a", provider="hermes")
    mixed_sid = _seed_session(store, raw_id="hermes-mixed", project="profile-a", provider="hermes")
    chunk = TranscriptChunk.from_text(
        chunk_id="chunk_hermes-mixed-other-profile",
        session_id_hash=mixed_sid,
        provider="hermes",
        project="profile-b",
        turn_start_index=1,
        turn_end_index=1,
        text="assistant continued under another hermes profile",
    )
    store.put(dm.build_conversation_chunk_document(chunk=chunk))
    dead_letter = tmp_path / "dead-letter.jsonl"
    progress = tmp_path / "progress.jsonl"

    report = run_couchdb_projection(
        ledger_path=tmp_path / "ledger.sqlite3",
        source_store=store,
        limit=2,
        project=None,
        provider="hermes",
        enable_graph=True,
        graph_required=False,
        extract_entities=True,
        reextract_entities=False,
        resume=True,
        dead_letter_jsonl=dead_letter,
        progress_jsonl=progress,
        report_every=100,
        max_projects=0,
        graph_adapter=_EntityFlagFakeGraph(),
    )

    assert report["status"] == "ok"
    assert report["projection"]["attempted"] == 2
    assert report["projection"]["projected"] == 1
    assert report["projection"]["skipped_inconsistent"] == 1
    assert report["projection"]["failed"] == 0
    assert not dead_letter.exists()
    events = [json.loads(line) for line in progress.read_text(encoding="utf-8").splitlines()]
    skipped = [e for e in events if e["event"] == "progress" and e["status"] == "skipped_inconsistent"]
    assert len(skipped) == 1
    assert skipped[0]["reason_code"] == "inconsistent_hermes_project_scope"
    assert good_sid != mixed_sid


def _run_hermes_projection(tmp_path, store, *, progress: Path) -> dict[str, Any]:
    return run_couchdb_projection(
        ledger_path=tmp_path / "ledger.sqlite3",
        source_store=store,
        limit=10,
        project=None,
        provider="hermes",
        enable_graph=True,
        graph_required=False,
        extract_entities=True,
        reextract_entities=False,
        resume=True,
        dead_letter_jsonl=tmp_path / "dead-letter.jsonl",
        progress_jsonl=progress,
        report_every=100,
        max_projects=0,
        graph_adapter=_EntityFlagFakeGraph(),
    )


def _source_invalid_rows(tmp_path) -> list[tuple[str, str, str, str]]:
    with Ledger(tmp_path / "ledger.sqlite3")._connect() as connection:
        rows = connection.execute(
            "SELECT natural_id, source_hash, upsert_result, extraction_level "
            "FROM llm_brain_graph_projection_state WHERE upsert_result = 'source_invalid' "
            "ORDER BY natural_id"
        ).fetchall()
    return [(r["natural_id"], r["source_hash"], r["upsert_result"], r["extraction_level"]) for r in rows]


def test_hermes_inconsistent_session_is_pinned_source_invalid_until_source_changes(tmp_path, monkeypatch):
    monkeypatch.setenv("HERMES_PROFILE_NAMES", "profile-a,profile-b")
    store = InMemoryCouchDBSourceStore()
    _seed_session(store, raw_id="hermes-good", project="profile-a", provider="hermes")
    mixed_sid = _seed_session(store, raw_id="hermes-mixed", project="profile-a", provider="hermes")
    store.put(
        dm.build_conversation_chunk_document(
            chunk=TranscriptChunk.from_text(
                chunk_id="chunk_hermes-mixed-other-profile",
                session_id_hash=mixed_sid,
                provider="hermes",
                project="profile-b",
                turn_start_index=1,
                turn_end_index=1,
                text="assistant continued under another hermes profile",
            )
        )
    )
    mixed_natural_id = mixed_sid.replace(":", "_")
    first_hash = session_source_revision_from_couchdb_source(session_id_hash=mixed_sid, source_store=store)

    # (1) first run: counted as skipped_inconsistent AND pinned in projection state.
    first = _run_hermes_projection(tmp_path, store, progress=tmp_path / "p1.jsonl")
    assert first["projection"]["skipped_inconsistent"] == 1
    assert first["projection"]["projected"] == 1
    assert not (tmp_path / "dead-letter.jsonl").exists()
    assert _source_invalid_rows(tmp_path) == [(mixed_natural_id, first_hash, "source_invalid", "entity")]

    # (2) second resume run: the pinned revision is current, so nothing is re-selected.
    second = _run_hermes_projection(tmp_path, store, progress=tmp_path / "p2.jsonl")
    assert second["canonical_counts"]["eligible_sessions"] == 0
    assert second["projection"]["attempted"] == 0
    assert second["projection"]["skipped_inconsistent"] == 0

    # (4) status CLI: excluded from valid sources/backlog like any source_invalid row.
    status = build_graph_projection_status(
        ledger_path=tmp_path / "ledger.sqlite3",
        source_store=store,
        project="profile-a",
        provider="hermes",
    )
    assert status["source"]["session_count"] == 2
    assert status["projection_state"]["entity_source_invalid"] == 1
    assert status["projection_state"]["entity_valid_source_sessions"] == 1
    assert status["projection_state"]["entity_session_projected"] == 1
    assert status["projection_state"]["entity_session_backlog"] == 0
    assert status["projection_state"]["entity_coverage_ratio"] == 1.0

    # (3) a new source revision (still inconsistent) is re-evaluated and re-pinned
    # under the new hash instead of staying hidden behind the old one.
    store.put(
        dm.build_conversation_chunk_document(
            chunk=TranscriptChunk.from_text(
                chunk_id="chunk_hermes-mixed-more",
                session_id_hash=mixed_sid,
                provider="hermes",
                project="profile-b",
                turn_start_index=2,
                turn_end_index=2,
                text="more text under the other profile",
            )
        )
    )
    second_hash = session_source_revision_from_couchdb_source(session_id_hash=mixed_sid, source_store=store)
    assert second_hash != first_hash
    third = _run_hermes_projection(tmp_path, store, progress=tmp_path / "p3.jsonl")
    assert third["projection"]["attempted"] == 1
    assert third["projection"]["skipped_inconsistent"] == 1
    assert _source_invalid_rows(tmp_path) == [(mixed_natural_id, second_hash, "source_invalid", "entity")]


def test_hermes_inconsistent_session_recovers_when_source_becomes_consistent(tmp_path, monkeypatch):
    monkeypatch.setenv("HERMES_PROFILE_NAMES", "profile-a,profile-b")
    store = InMemoryCouchDBSourceStore()
    mixed_sid = _seed_session(store, raw_id="hermes-mixed", project="profile-a", provider="hermes")
    bad_chunk = dm.build_conversation_chunk_document(
        chunk=TranscriptChunk.from_text(
            chunk_id="chunk_hermes-mixed-other-profile",
            session_id_hash=mixed_sid,
            provider="hermes",
            project="profile-b",
            turn_start_index=1,
            turn_end_index=1,
            text="assistant continued under another hermes profile",
        )
    )
    store.put(bad_chunk)
    first = _run_hermes_projection(tmp_path, store, progress=tmp_path / "p1.jsonl")
    assert first["projection"]["skipped_inconsistent"] == 1

    # Source correction (the stray profile chunk is removed) changes the revision,
    # so the session is selected again and now projects.
    store.delete(bad_chunk["_id"])
    recovered = _run_hermes_projection(tmp_path, store, progress=tmp_path / "p2.jsonl")
    assert recovered["projection"]["attempted"] == 1
    assert recovered["projection"]["projected"] == 1
    assert recovered["projection"]["skipped_inconsistent"] == 0
    status = build_graph_projection_status(
        ledger_path=tmp_path / "ledger.sqlite3",
        source_store=store,
        project="profile-a",
        provider="hermes",
    )
    assert status["projection_state"]["entity_source_invalid"] == 0
    assert status["projection_state"]["entity_session_backlog"] == 0


def test_graph_disabled_reports_skipped_disabled_not_duplicate(tmp_path):
    store = InMemoryCouchDBSourceStore()
    _seed_session(store, raw_id="disabled")
    progress = tmp_path / "progress.jsonl"

    report = _project(
        tmp_path=tmp_path,
        store=store,
        graph_adapter=_DisabledEntityGraph(),
        limit=1,
        progress_jsonl=progress,
    )

    assert report["status"] == "ok"
    assert report["projection"]["attempted"] == 1
    assert report["projection"]["skipped_disabled"] == 1
    assert report["projection"]["projected"] == 0
    assert report["projection"]["duplicates"] == 0
    assert report["projection"]["failed"] == 0

    events = [json.loads(line) for line in progress.read_text(encoding="utf-8").splitlines()]
    progress_events = [event for event in events if event["event"] == "progress"]
    assert len(progress_events) == 1
    assert progress_events[0]["status"] == "skipped_disabled"
    assert progress_events[0]["skipped_disabled"] == 1


def test_progress_jsonl_uses_project_ref_not_raw_project(tmp_path):
    store = InMemoryCouchDBSourceStore()
    _seed_session(store, raw_id="progress")
    progress = tmp_path / "progress.jsonl"

    _project(
        tmp_path=tmp_path,
        store=store,
        graph_adapter=_EntityFlagFakeGraph(),
        limit=1,
        progress_jsonl=progress,
    )

    events = [json.loads(line) for line in progress.read_text(encoding="utf-8").splitlines()]
    progress_events = [event for event in events if event["event"] == "progress"]
    assert len(progress_events) == 1
    assert "project" not in progress_events[0]
    assert progress_events[0]["project_ref"].startswith("sha256:")
    assert {event["run_id"] for event in events} == {events[0]["run_id"]}
    assert events[0]["project_set"] is True
    assert events[0]["project_ref"].startswith("sha256:")
    assert events[0]["provider"] == PROVIDER
    assert events[0]["target_extraction_level"] == "entity"
    assert events[0]["started_at"].endswith("Z")
    assert events[-1]["event"] == "complete"
    assert events[-1]["completed_at"].endswith("Z")
    assert events[-1]["project_ref"] == events[0]["project_ref"]


def test_prestart_failure_writes_sanitized_progress_failed_event(tmp_path, monkeypatch):
    store = InMemoryCouchDBSourceStore()
    progress = tmp_path / "progress.jsonl"

    def _raise(*args, **kwargs):
        raise couchdb_projection_cli.GraphProjectionDeadlineExceeded("raw deadline detail")

    monkeypatch.setattr(couchdb_projection_cli, "_select_sessions_bounded", _raise)
    with pytest.raises(couchdb_projection_cli.GraphProjectionDeadlineExceeded):
        _project(
            tmp_path=tmp_path,
            store=store,
            graph_adapter=_EntityFlagFakeGraph(),
            limit=1,
            progress_jsonl=progress,
        )

    events = [json.loads(line) for line in progress.read_text(encoding="utf-8").splitlines()]
    assert len(events) == 1
    assert events[0]["event"] == "failed"
    assert events[0]["status"] == "failed"
    assert events[0]["reason_code"] == "graph_projection_deadline_exceeded"
    assert events[0]["after_start"] is False
    assert "raw deadline detail" not in json.dumps(events)


def test_deadline_inside_session_loop_propagates_and_failed_carries_run_id(tmp_path, monkeypatch):
    store = InMemoryCouchDBSourceStore()
    _seed_session(store, raw_id="deadline-first")
    _seed_session(store, raw_id="deadline-second")
    progress = tmp_path / "progress.jsonl"
    calls = {"project": 0}

    def _raise_deadline(*args, **kwargs):
        calls["project"] += 1
        raise couchdb_projection_cli.GraphProjectionDeadlineExceeded()

    monkeypatch.setattr(
        couchdb_projection_cli, "_project_one_with_diagnostics", _raise_deadline
    )
    with pytest.raises(couchdb_projection_cli.GraphProjectionDeadlineExceeded):
        _project(
            tmp_path=tmp_path,
            store=store,
            graph_adapter=_EntityFlagFakeGraph(),
            limit=2,
            progress_jsonl=progress,
        )

    assert calls["project"] == 1
    events = [json.loads(line) for line in progress.read_text(encoding="utf-8").splitlines()]
    failed_events = [event for event in events if event["event"] == "failed"]
    assert len(failed_events) == 1
    assert failed_events[0]["after_start"] is True
    assert failed_events[0]["run_id"] == events[0]["run_id"]


def test_deadline_flag_at_loop_entry_blocks_any_session_work(tmp_path, monkeypatch):
    import signal as _signal

    store = InMemoryCouchDBSourceStore()
    _seed_session(store, raw_id="deadline-entry")
    progress = tmp_path / "progress.jsonl"
    calls = {"upsert": 0}

    class _CountingGraph(_EntityFlagFakeGraph):
        def upsert_episode(self, episode):  # type: ignore[no-untyped-def]
            calls["upsert"] += 1
            return super().upsert_episode(episode)

    monkeypatch.setattr(
        couchdb_projection_cli,
        "_start_projection_deadline",
        lambda _seconds: [_signal.SIG_DFL, (0.0, 0.0), True],
    )
    with pytest.raises(couchdb_projection_cli.GraphProjectionDeadlineExceeded):
        _project(
            tmp_path=tmp_path,
            store=store,
            graph_adapter=_CountingGraph(),
            limit=1,
            progress_jsonl=progress,
        )
    assert calls["upsert"] == 0


def test_failed_progress_write_oserror_does_not_replace_original_exception(tmp_path, monkeypatch):
    store = InMemoryCouchDBSourceStore()
    progress = tmp_path / "progress.jsonl"

    def _raise_original(*args, **kwargs):
        raise ValueError("synthetic selection failure")

    def _raise_oserror(*args, **kwargs):
        raise OSError("progress destination unwritable")

    monkeypatch.setattr(couchdb_projection_cli, "_select_sessions_bounded", _raise_original)
    monkeypatch.setattr(couchdb_projection_cli, "_write_jsonl", _raise_oserror)
    with pytest.raises(ValueError, match="synthetic selection failure"):
        _project(
            tmp_path=tmp_path,
            store=store,
            graph_adapter=_EntityFlagFakeGraph(),
            limit=1,
            progress_jsonl=progress,
        )


def test_status_attributes_prestart_failed_to_latest_attempt(tmp_path):
    from agent_knowledge.llm_brain_core.graph_projection_status_cli import (
        _summarize_progress,
    )

    progress = tmp_path / "progress.jsonl"
    progress.write_text(
        "\n".join(
            [
                json.dumps({"event": "start", "run_id": "run:old", "selected": 1}),
                json.dumps(
                    {
                        "event": "complete",
                        "run_id": "run:old",
                        "status": "ok",
                        "selected": 1,
                        "projected": 5,
                        "skipped_resumed": 3,
                        "failed": 0,
                        "completed_at": "2026-07-16T00:00:42Z",
                    }
                ),
                json.dumps(
                    {
                        "event": "failed",
                        "status": "failed",
                        "reason_code": "graph_projection_deadline_exceeded",
                        "after_start": False,
                    }
                ),
            ]
        )
        + "\n",
        encoding="utf-8",
    )

    summary = _summarize_progress([progress])

    assert summary["latest_run_completed"] is False
    assert summary["latest_run_status"] == "failed"
    assert summary["event_counts"]["failed"] == 1
    assert summary["projected"] == 0
    assert summary["skipped_resumed"] == 0
    assert summary["latest_run_completed_at"] == ""


def test_status_attributes_poststart_failed_with_run_id(tmp_path):
    from agent_knowledge.llm_brain_core.graph_projection_status_cli import (
        _summarize_progress,
    )

    progress = tmp_path / "progress.jsonl"
    progress.write_text(
        "\n".join(
            [
                json.dumps({"event": "start", "run_id": "run:cur", "selected": 2}),
                json.dumps(
                    {
                        "event": "failed",
                        "status": "failed",
                        "run_id": "run:cur",
                        "reason_code": "graph_projection_deadline_exceeded",
                        "after_start": True,
                    }
                ),
            ]
        )
        + "\n",
        encoding="utf-8",
    )

    summary = _summarize_progress([progress])

    assert summary["latest_run_completed"] is False
    assert summary["latest_run_status"] == "failed"
    assert summary["event_counts"]["failed"] == 1


def test_projection_report_run_ref_binds_status_without_exposing_raw_run_id(tmp_path):
    store = InMemoryCouchDBSourceStore()
    _seed_session(store, raw_id="run-ref-binding")
    progress = tmp_path / "progress.jsonl"
    dead_letter = tmp_path / "dead-letter.jsonl"

    report = _project(
        tmp_path=tmp_path,
        store=store,
        graph_adapter=_EntityFlagFakeGraph(),
        limit=1,
        progress_jsonl=progress,
        dead_letter_jsonl=dead_letter,
    )
    status = build_graph_projection_status(
        ledger_path=tmp_path / "ledger.sqlite3",
        source_store=store,
        project=PROJECT,
        provider=PROVIDER,
        progress_jsonl=[progress],
        dead_letter_jsonl=[dead_letter],
    )

    raw_run_id = str(json.loads(progress.read_text(encoding="utf-8").splitlines()[0])["run_id"])
    assert report["run_ref"] == "sha256:" + hashlib.sha256(raw_run_id.encode("utf-8")).hexdigest()[:12]
    assert re.fullmatch(r"sha256:[0-9a-f]{12}", report["run_ref"])
    assert report["run_ref"] == status["progress"]["latest_entity_run"]["run_ref"]
    rendered_report = json.dumps(report, sort_keys=True)
    assert "run_id" not in rendered_report
    assert raw_run_id not in rendered_report


def test_runtime_lock_skips_without_calling_graph_adapter(tmp_path):
    import fcntl

    store = InMemoryCouchDBSourceStore()
    _seed_session(store, raw_id="locked")
    runtime = tmp_path / "runtime"
    runtime.mkdir(parents=True)
    holder = (runtime / "graph-project.lock").open("a+", encoding="utf-8")
    fcntl.flock(holder.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    try:
        report = _project(
            tmp_path=tmp_path,
            store=store,
            graph_adapter=_ExplodingEntityGraph(),
            limit=1,
            runtime_dir=runtime,
        )
    finally:
        fcntl.flock(holder.fileno(), fcntl.LOCK_UN)
        holder.close()

    assert report["status"] == "already_running"
    assert report["runtime_lock"] == {"enabled": True, "acquired": False}
    assert report["mutation_performed"] is False
    assert report["raw_paths_printed"] is False


def test_status_reports_entity_coverage_backlog_and_lag(tmp_path):
    store = InMemoryCouchDBSourceStore()
    for raw_id in ("status-a", "status-b", "status-c"):
        _seed_session(store, raw_id=raw_id)
    _project(
        tmp_path=tmp_path,
        store=store,
        graph_adapter=_EntityFlagFakeGraph(),
        limit=2,
    )

    report = build_graph_projection_status(
        ledger_path=tmp_path / "ledger.sqlite3",
        source_store=store,
        project=PROJECT,
        provider=PROVIDER,
    )

    assert report["status"] == "ok"
    assert "project" not in report["filters"]
    assert report["filters"]["project_ref"].startswith("sha256:")
    assert report["source"]["session_count"] == 3
    assert report["projection_state"]["episodic_session_projected"] == 0
    assert report["projection_state"]["episodic_session_noncurrent"] == 3
    assert report["projection_state"]["entity_session_projected"] == 2
    assert report["projection_state"]["entity_session_backlog"] == 1
    assert report["projection_state"]["source_hash_mismatch_count"] == 0
    assert report["projection_state"]["stale_projected_session_count"] == 0
    assert 0.66 < report["projection_state"]["entity_coverage_ratio"] < 0.67
    assert report["artifact_age"]["artifact_session_count"] == 2
    assert report["artifact_age"]["artifact_missing_session_count"] == 1
    assert report["artifact_age"]["artifact_age_unknown_count"] == 0
    assert report["artifact_age"]["artifact_source_hash_mismatch_count"] == 0
    assert report["lag"]["oldest_unprojected_started_at"] == "2026-06-21T00:00:00Z"
    assert report["raw_paths_printed"] is False


def test_status_counts_source_hash_mismatch_as_stale_backlog(tmp_path):
    store = InMemoryCouchDBSourceStore()
    raw_id = "status-source-change"
    _seed_session(store, raw_id=raw_id, body="Initial graph source.")
    _project(
        tmp_path=tmp_path,
        store=store,
        graph_adapter=_EntityFlagFakeGraph(),
        limit=1,
    )
    _seed_session(store, raw_id=raw_id, body="Changed graph source.")

    report = build_graph_projection_status(
        ledger_path=tmp_path / "ledger.sqlite3",
        source_store=store,
        project=PROJECT,
        provider=PROVIDER,
    )

    assert report["projection_state"]["source_hash_mismatch_count"] == 1
    assert report["projection_state"]["stale_projected_session_count"] == 1
    assert report["projection_state"]["entity_session_projected"] == 0
    assert report["projection_state"]["entity_session_backlog"] == 1
    assert report["artifact_age"]["artifact_source_hash_mismatch_count"] == 1


def test_status_fails_closed_for_legacy_projection_state_without_source_hash(tmp_path):
    store = InMemoryCouchDBSourceStore()
    session_id_hash = _seed_session(store, raw_id="legacy-state-without-source-hash")
    natural_id = session_id_hash.replace(":", "_")
    ledger_path = tmp_path / "ledger.sqlite3"
    Ledger(ledger_path)

    # Model a pre-currentness table.  The status command opens its ledger
    # read-only, so it must not rely on a write-time migration to add the
    # source_hash column.
    with Ledger(ledger_path)._connect() as connection:
        connection.execute("DROP TABLE llm_brain_graph_projection_state")
        connection.executescript(
            """
            CREATE TABLE llm_brain_graph_projection_state (
                episode_id TEXT NOT NULL,
                extraction_level TEXT NOT NULL DEFAULT 'episodic',
                project TEXT NOT NULL DEFAULT '',
                entity_type TEXT NOT NULL DEFAULT '',
                natural_id TEXT NOT NULL DEFAULT '',
                upsert_result TEXT NOT NULL DEFAULT '',
                projected_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                UNIQUE(episode_id, extraction_level)
            );
            """
        )
        connection.execute(
            """
            INSERT INTO llm_brain_graph_projection_state (
                episode_id, extraction_level, project, entity_type, natural_id,
                upsert_result, projected_at, updated_at
            ) VALUES (?, 'entity', ?, 'Session', ?, 'inserted',
                CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
            """,
            ("legacy:source-hash", PROJECT, natural_id),
        )

    report = build_graph_projection_status(
        ledger_path=ledger_path,
        source_store=store,
        project=PROJECT,
        provider=PROVIDER,
    )

    state = report["projection_state"]
    assert report["status"] == "ok"
    assert state["entity_session_projected"] == 0
    assert state["entity_session_backlog"] == 1
    assert state["source_hash_mismatch_count"] == 1
    assert state["stale_projected_session_count"] == 1


def test_status_digest_changes_for_same_session_distinct_source_revision(tmp_path):
    store = InMemoryCouchDBSourceStore()
    raw_id = "status-digest-source-change"
    _seed_session(store, raw_id=raw_id, body="Initial graph source.")
    _project(
        tmp_path=tmp_path,
        store=store,
        graph_adapter=_EntityFlagFakeGraph(),
        limit=1,
    )
    before = build_graph_projection_status(
        ledger_path=tmp_path / "ledger.sqlite3",
        source_store=store,
        project=PROJECT,
        provider=PROVIDER,
    )

    _seed_session(store, raw_id=raw_id, body="Distinct graph source revision.")
    after = build_graph_projection_status(
        ledger_path=tmp_path / "ledger.sqlite3",
        source_store=store,
        project=PROJECT,
        provider=PROVIDER,
    )

    assert before["source"]["session_count"] == after["source"]["session_count"] == 1
    before_state = before["projection_state"]
    after_state = after["projection_state"]
    for field in (
        "source_state_digest",
        "graph_projection_state_digest",
        "session_memory_projection_state_digest",
        "source_projection_state_digest",
    ):
        assert before_state[field].startswith("sha256:")
        assert after_state[field].startswith("sha256:")
    assert before_state["source_state_digest"] != after_state["source_state_digest"]
    assert (
        before_state["source_projection_state_digest"]
        != after_state["source_projection_state_digest"]
    )
    assert (
        before_state["graph_projection_state_digest"]
        == after_state["graph_projection_state_digest"]
    )


def test_status_digest_is_stable_for_same_session_exact_duplicate(tmp_path):
    store = InMemoryCouchDBSourceStore()
    raw_id = "status-digest-exact-duplicate"
    body = "Stable graph source."
    _seed_session(store, raw_id=raw_id, body=body)
    _project(
        tmp_path=tmp_path,
        store=store,
        graph_adapter=_EntityFlagFakeGraph(),
        limit=1,
    )
    before = build_graph_projection_status(
        ledger_path=tmp_path / "ledger.sqlite3",
        source_store=store,
        project=PROJECT,
        provider=PROVIDER,
    )

    _seed_session(store, raw_id=raw_id, body=body)
    after = build_graph_projection_status(
        ledger_path=tmp_path / "ledger.sqlite3",
        source_store=store,
        project=PROJECT,
        provider=PROVIDER,
    )

    assert (
        before["projection_state"]["source_projection_state_digest"]
        == after["projection_state"]["source_projection_state_digest"]
    )


def test_status_includes_stale_canonical_session_memory_projection_currentness(tmp_path):
    store = InMemoryCouchDBSourceStore()
    session_id_hash = _seed_session(
        store,
        raw_id="canonical-session-memory-stale",
        body="Current canonical source revision.",
    )
    stale_source_hash = dm.sha256_hash("prior canonical source revision")
    store.put(
        dm.build_projection_state_document(
            session_id_hash=session_id_hash,
            provider=PROVIDER,
            project=PROJECT,
            projection_status=dm.ProjectionStatus.PROJECTED,
            active_content_hash=dm.sha256_hash("projected session memory"),
            source_hash=stale_source_hash,
            projected_source_hash=stale_source_hash,
            materialized_at="2026-06-21T00:01:00Z",
        )
    )
    Ledger(tmp_path / "ledger.sqlite3")

    report = build_graph_projection_status(
        ledger_path=tmp_path / "ledger.sqlite3",
        source_store=store,
        project=PROJECT,
        provider=PROVIDER,
    )

    state = report["projection_state"]
    assert state["session_memory_projection_current_count"] == 0
    assert state["session_memory_projection_noncurrent_count"] == 1
    assert state["session_memory_source_hash_mismatch_count"] == 1
    assert state["session_memory_stale_projected_session_count"] == 1
    assert state["source_hash_mismatch_count"] == 1
    assert state["stale_projected_session_count"] == 1


def test_status_reports_one_stale_lane_even_when_other_lane_is_current(tmp_path):
    store = InMemoryCouchDBSourceStore()
    session_id_hash = _seed_session(store, raw_id="mixed-lane-currentness")
    natural_id = session_id_hash.replace(":", "_")
    current_source_hash = session_source_revision_from_couchdb_source(
        session_id_hash=session_id_hash,
        source_store=store,
    )
    stale_source_hash = dm.sha256_hash("stale episodic source")

    with Ledger(tmp_path / "ledger.sqlite3")._connect() as connection:
        for level, source_hash in (
            ("episodic", stale_source_hash),
            ("entity", current_source_hash),
        ):
            connection.execute(
                """
                INSERT INTO llm_brain_graph_projection_state (
                    episode_id, extraction_level, project, entity_type, natural_id,
                    group_id, brain_id, content_hash, source_hash, ontology_version,
                    extractor_version, upsert_result, projected_at, updated_at
                ) VALUES (?, ?, ?, 'Session', ?, '', '', '', ?, '', '', 'inserted',
                    CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
                """,
                (f"mixed:{level}", level, PROJECT, natural_id, source_hash),
            )

    report = build_graph_projection_status(
        ledger_path=tmp_path / "ledger.sqlite3",
        source_store=store,
        project=PROJECT,
        provider=PROVIDER,
    )

    assert report["projection_state"]["entity_session_projected"] == 1
    assert report["projection_state"]["source_hash_mismatch_count"] == 1
    assert report["projection_state"]["stale_projected_session_count"] == 1


def test_status_excludes_source_invalid_sessions_from_valid_backlog(tmp_path):
    store = InMemoryCouchDBSourceStore()
    projected_sid = _seed_session(store, raw_id="valid-projected")
    invalid_sid = _seed_session(store, raw_id="invalid-source")
    backlog_sid = _seed_session(store, raw_id="valid-backlog")
    _ = (projected_sid, backlog_sid)
    projected_natural_id = projected_sid.replace(":", "_")
    invalid_natural_id = invalid_sid.replace(":", "_")
    projected_source_hash = session_source_revision_from_couchdb_source(
        session_id_hash=projected_sid,
        source_store=store,
    )
    invalid_source_hash = session_source_revision_from_couchdb_source(
        session_id_hash=invalid_sid,
        source_store=store,
    )
    with Ledger(tmp_path / "ledger.sqlite3")._connect() as connection:
        connection.execute(
            """
            INSERT INTO llm_brain_graph_projection_state (
                episode_id, extraction_level, project, entity_type, natural_id,
                group_id, brain_id, content_hash, source_hash, ontology_version,
                extractor_version, upsert_result, projected_at, updated_at
            ) VALUES (?, 'entity', ?, 'Session', ?, '', '', '', ?, '', '', 'inserted',
                CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
            """,
            (
                f"projected:{projected_natural_id}",
                PROJECT,
                projected_natural_id,
                projected_source_hash,
            ),
        )
        connection.execute(
            """
            INSERT INTO llm_brain_graph_projection_state (
                episode_id, extraction_level, project, entity_type, natural_id,
                group_id, brain_id, content_hash, source_hash, ontology_version,
                extractor_version, upsert_result, projected_at, updated_at
            ) VALUES (?, 'entity', ?, 'Session', ?, '', '', '', ?, '', '', 'source_invalid',
                CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
            """,
            (
                f"source-invalid:{invalid_natural_id}",
                PROJECT,
                invalid_natural_id,
                invalid_source_hash,
            ),
        )

    report = build_graph_projection_status(
        ledger_path=tmp_path / "ledger.sqlite3",
        source_store=store,
        project=PROJECT,
        provider=PROVIDER,
    )

    assert report["source"]["session_count"] == 3
    assert report["projection_state"]["entity_valid_source_sessions"] == 2
    assert report["projection_state"]["entity_source_invalid"] == 1
    assert report["projection_state"]["entity_session_projected"] == 1
    assert report["projection_state"]["entity_session_backlog"] == 1
    assert report["projection_state"]["entity_coverage_ratio"] == 0.5


def test_status_scopes_recency_metrics_to_selected_provider(tmp_path):
    store = InMemoryCouchDBSourceStore()
    _seed_session(store, raw_id="codex-projected")
    _project(
        tmp_path=tmp_path,
        store=store,
        graph_adapter=_EntityFlagFakeGraph(),
        limit=1,
    )

    # Same project, but the natural_id belongs to a session outside the codex
    # provider scope. The projection_state table has no provider column, so this
    # row must be excluded via the selected source-set intersection.
    foreign_natural_id = "claude_session_outside_scope"
    with Ledger(tmp_path / "ledger.sqlite3")._connect() as connection:
        connection.execute(
            """
            INSERT INTO llm_brain_graph_projection_state (
                episode_id, extraction_level, project, entity_type, natural_id,
                group_id, brain_id, content_hash, ontology_version,
                extractor_version, upsert_result, projected_at, updated_at
            ) VALUES (?, 'entity', ?, 'Session', ?, '', '', '', '', '', 'inserted',
                CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
            """,
            (f"foreign:{foreign_natural_id}", PROJECT, foreign_natural_id),
        )

    report = build_graph_projection_status(
        ledger_path=tmp_path / "ledger.sqlite3",
        source_store=store,
        project=PROJECT,
        provider=PROVIDER,
    )

    assert report["source"]["session_count"] == 1
    assert report["projection_state"]["entity_session_projected"] == 1
    # The foreign-provider row must not inflate provider-scoped recency metrics.
    assert report["projection_state"]["entity_projected_last_24h"] == 1
    assert report["projection_state"]["entity_projected_last_1h"] == 1


def test_status_summarizes_progress_and_dead_letters_without_raw_project(tmp_path):
    store = InMemoryCouchDBSourceStore()
    _seed_session(store, raw_id="status-progress")
    Ledger(tmp_path / "ledger.sqlite3")
    progress = tmp_path / "progress.jsonl"
    progress.write_text(
        "\n".join(
            [
                json.dumps(
                    {
                        "event": "start",
                        "run_id": "run:current",
                        "selected": 1,
                        "project_set": True,
                        "project_ref": "sha256:scope",
                        "provider": PROVIDER,
                        "target_extraction_level": "entity",
                        "started_at": "2026-07-16T00:00:00Z",
                    }
                ),
                json.dumps(
                    {
                        "event": "progress",
                        "run_id": "run:current",
                        "index": 1,
                        "selected": 1,
                        "project": PROJECT,
                        "projected": 0,
                        "skipped_resumed": 0,
                        "failed": 1,
                        "elapsed_ms": 42,
                    }
                ),
                json.dumps(
                    {
                        "event": "complete",
                        "run_id": "run:current",
                        "status": "partial",
                        "selected": 1,
                        "projected": 0,
                        "skipped_resumed": 0,
                        "failed": 1,
                        "project_set": True,
                        "project_ref": "sha256:scope",
                        "provider": PROVIDER,
                        "target_extraction_level": "entity",
                        "completed_at": "2026-07-16T00:00:42Z",
                    }
                ),
            ]
        ),
        encoding="utf-8",
    )
    dead_letter = tmp_path / "dead-letter.jsonl"
    dead_letter.write_text(
        json.dumps(
            {
                "run_id": "run:current",
                "project": PROJECT,
                "reason_code": "ValueError",
            }
        )
        + "\n",
        encoding="utf-8",
    )

    report = build_graph_projection_status(
        ledger_path=tmp_path / "ledger.sqlite3",
        source_store=store,
        project=PROJECT,
        provider=PROVIDER,
        progress_jsonl=[progress],
        dead_letter_jsonl=[dead_letter],
    )

    assert report["progress"]["event_counts"] == {
        "complete": 1,
        "progress": 1,
        "start": 1,
    }
    assert report["progress"]["last_index"] == 1
    assert report["progress"]["failed"] == 1
    assert report["progress"]["avg_checkpoint_elapsed_ms"] == 42
    assert report["progress"]["latest_run_completed"] is True
    assert report["progress"]["latest_run_status"] == "partial"
    assert report["progress"]["latest_run_ref"].startswith("sha256:")
    assert report["progress"]["latest_run_project_set"] is True
    assert report["progress"]["latest_run_project_ref"] == "sha256:scope"
    assert report["progress"]["latest_run_provider"] == PROVIDER
    assert report["progress"]["latest_run_target_extraction_level"] == "entity"
    assert report["progress"]["latest_run_scope_consistent"] is True
    assert report["progress"]["latest_run_started_at"] == "2026-07-16T00:00:00Z"
    assert report["progress"]["latest_run_completed_at"] == "2026-07-16T00:00:42Z"
    assert report["dead_letter"] == {
        "count": 1,
        "total_count": 1,
        "failure_reasons": {"ValueError": 1},
    }
    assert PROJECT not in json.dumps(report, sort_keys=True)


def test_status_marks_latest_started_run_incomplete_and_scopes_old_dead_letters(tmp_path):
    store = InMemoryCouchDBSourceStore()
    _seed_session(store, raw_id="status-incomplete")
    Ledger(tmp_path / "ledger.sqlite3")
    progress = tmp_path / "progress.jsonl"
    progress.write_text(
        "\n".join(
            [
                json.dumps({"event": "start", "run_id": "run:old", "selected": 1}),
                json.dumps(
                    {
                        "event": "complete",
                        "run_id": "run:old",
                        "status": "ok",
                        "selected": 1,
                        "projected": 1,
                        "failed": 0,
                    }
                ),
                json.dumps({"event": "start", "run_id": "run:current", "selected": 1}),
            ]
        ),
        encoding="utf-8",
    )
    dead_letter = tmp_path / "dead-letter.jsonl"
    dead_letter.write_text(
        json.dumps({"run_id": "run:old", "reason_code": "OldFailure"}) + "\n",
        encoding="utf-8",
    )

    report = build_graph_projection_status(
        ledger_path=tmp_path / "ledger.sqlite3",
        source_store=store,
        project=PROJECT,
        provider=PROVIDER,
        progress_jsonl=[progress],
        dead_letter_jsonl=[dead_letter],
    )

    assert report["progress"]["event_counts"] == {"start": 1}
    assert report["progress"]["latest_run_completed"] is False
    assert report["progress"]["latest_run_status"] == ""
    assert report["dead_letter"] == {
        "count": 0,
        "total_count": 1,
        "failure_reasons": {},
    }


def test_status_preserves_scoped_entity_attempt_across_newer_episodic_runs(tmp_path):
    store = InMemoryCouchDBSourceStore()
    _seed_session(store, raw_id="status-run-kind")
    Ledger(tmp_path / "ledger.sqlite3")
    project_ref = "sha256:" + hashlib.sha256(PROJECT.encode()).hexdigest()[:12]
    progress = tmp_path / "progress.jsonl"

    def event(run_id: str, event_name: str, level: str, **extra: Any) -> dict[str, Any]:
        return {
            "event": event_name,
            "run_id": run_id,
            "project_set": True,
            "project_ref": project_ref,
            "provider": "",
            "target_extraction_level": level,
            **extra,
        }

    payloads = [
        event(
            "run:entity",
            "start",
            "entity",
            selected=1,
            started_at="2026-07-16T00:00:00Z",
        ),
        event(
            "run:entity",
            "complete",
            "entity",
            status="ok",
            selected=1,
            projected=1,
            failed=0,
            completed_at="2026-07-16T00:00:10Z",
        ),
        event(
            "run:episodic",
            "start",
            "episodic",
            selected=1,
            started_at="2026-07-16T00:01:00Z",
        ),
        event(
            "run:episodic",
            "complete",
            "episodic",
            status="ok",
            selected=1,
            projected=1,
            failed=0,
            completed_at="2026-07-16T00:01:10Z",
        ),
    ]
    progress.write_text(
        "\n".join(json.dumps(payload) for payload in payloads) + "\n",
        encoding="utf-8",
    )

    report = build_graph_projection_status(
        ledger_path=tmp_path / "ledger.sqlite3",
        source_store=store,
        project=PROJECT,
        progress_jsonl=[progress],
    )

    assert report["progress"]["latest_run_target_extraction_level"] == "episodic"
    entity = report["progress"]["latest_entity_run"]
    assert entity["completed"] is True
    assert entity["status"] == "ok"
    assert entity["target_extraction_level"] == "entity"
    assert entity["dead_letter_count"] == 0
    assert "run_id" not in json.dumps(report, sort_keys=True)

    payloads.append(
        event(
            "run:entity-new",
            "start",
            "entity",
            selected=1,
            started_at="2026-07-16T00:02:00Z",
        )
    )
    progress.write_text(
        "\n".join(json.dumps(payload) for payload in payloads) + "\n",
        encoding="utf-8",
    )
    incomplete = build_graph_projection_status(
        ledger_path=tmp_path / "ledger.sqlite3",
        source_store=store,
        project=PROJECT,
        progress_jsonl=[progress],
    )
    assert incomplete["progress"]["latest_entity_run"]["completed"] is False


def test_projection_selection_streams_bounded_pages_and_does_not_load_projection_history(
    tmp_path, monkeypatch
):
    from agent_knowledge.llm_brain_core.ledger_adapter import LedgerGraphProjectionStateStore

    class _PagedSourceStore(InMemoryCouchDBSourceStore):
        def __init__(self):
            super().__init__()
            self.page_sizes = []

        def find_by_type(self, *args, **kwargs):
            raise AssertionError("graph selection must not materialize all CouchDB rows")

        def iter_by_type(self, *args, page_size=10000, **kwargs):
            self.page_sizes.append(page_size)
            assert 0 < page_size <= LEGACY_SOURCE_SCAN_PAGE_SIZE
            yield from super().iter_by_type(*args, page_size=page_size, **kwargs)

    def _forbid_history_materialization(*args, **kwargs):
        raise AssertionError("graph selection must query exact currentness, not load history")

    monkeypatch.setattr(
        LedgerGraphProjectionStateStore,
        "list_projected_source_hash_sets",
        _forbid_history_materialization,
    )
    store = _PagedSourceStore()
    for index in range(7):
        _seed_session(store, raw_id=f"bounded-selection-{index}")

    graph = _EntityFlagFakeGraph()
    first = _project(
        tmp_path=tmp_path,
        store=store,
        graph_adapter=graph,
        limit=3,
    )
    assert store.page_sizes and max(store.page_sizes) <= LEGACY_SOURCE_SCAN_PAGE_SIZE
    assert first["canonical_counts"]["source_sessions"] == 7
    assert first["canonical_counts"]["eligible_sessions"] == 7
    assert first["canonical_counts"]["selected_sessions"] == 3
    assert first["truncated"] is True
    assert first["projection"]["projected"] == 3
    assert store.page_sizes and max(store.page_sizes) <= LEGACY_SOURCE_SCAN_PAGE_SIZE


def test_projection_selection_resumes_tail_after_bounded_page_cut(tmp_path):
    store = InMemoryCouchDBSourceStore()
    session_ids = [
        _seed_session(store, raw_id=f"bounded-tail-{index:03d}")
        for index in range(11)
    ]
    runtime_dir = tmp_path / "runtime"
    projected_ids = set()

    for _ in range(4):
        graph = _EntityFlagFakeGraph()
        report = _project(
            tmp_path=tmp_path,
            store=store,
            graph_adapter=graph,
            limit=3,
            runtime_dir=runtime_dir,
        )
        projected_ids.update(
            str(episode.payload.get("session_id_hash") or "")
            for episode in graph._episodes.values()
        )
        assert report["projection"]["attempted"] <= 3

    assert projected_ids == set(session_ids)


def test_projection_selection_restarts_scan_after_source_update_and_delete(tmp_path):
    class _ChangingSourceStore(InMemoryCouchDBSourceStore):
        def __init__(self):
            super().__init__()
            self.scan_count = 0
            self.deleted_session = ""
            self.added_session = ""

        def iter_by_type(self, *args, page_size=10000, **kwargs):
            self.scan_count += 1
            scan_number = self.scan_count
            yield from super().iter_by_type(*args, page_size=page_size, **kwargs)
            if scan_number == 1:
                _seed_session(
                    self,
                    raw_id="source-race-1",
                    body="the source changed between bounded selection passes",
                )
                assert self.delete(dm.session_doc_id(self.deleted_session)) is True
                self.added_session = _seed_session(
                    self,
                    raw_id="source-added-during-scan",
                )

    store = _ChangingSourceStore()
    session_ids = [
        _seed_session(store, raw_id=f"source-race-{index}")
        for index in range(5)
    ]
    store.deleted_session = session_ids[0]

    graph = _EntityFlagFakeGraph()
    report = _project(
        tmp_path=tmp_path,
        store=store,
        graph_adapter=graph,
        limit=20,
    )
    projected_ids = {
        str(episode.payload.get("session_id_hash") or "")
        for episode in graph._episodes.values()
    }
    expected_final_ids = set(session_ids) - {store.deleted_session}
    expected_final_ids.add(store.added_session)

    assert report["canonical_counts"]["source_sessions"] == len(expected_final_ids)
    assert projected_ids == expected_final_ids
    assert store.scan_count >= 4


def test_exact_projection_currentness_is_scoped_by_level_project_and_source_hash(tmp_path):
    from agent_knowledge.llm_brain_core.ledger_adapter import LedgerGraphProjectionStateStore

    ledger_path = tmp_path / "ledger.sqlite3"
    ledger = Ledger(ledger_path)
    with ledger._connect() as connection:
        connection.execute(
            """
            INSERT INTO llm_brain_graph_projection_state (
                episode_id, extraction_level, project, entity_type, natural_id,
                source_hash, upsert_result, projected_at, updated_at
            ) VALUES (?, ?, ?, 'Session', ?, ?, ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
            """,
            (
                "entity-invalid-source",
                "entity",
                PROJECT,
                "session_hash",
                "sha256:current-source",
                "source_invalid",
            ),
        )
        connection.execute(
            """
            INSERT INTO llm_brain_graph_projection_state (
                episode_id, extraction_level, project, entity_type, natural_id,
                source_hash, upsert_result, projected_at, updated_at
            ) VALUES (?, ?, ?, 'Session', ?, ?, ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
            """,
            (
                "episodic-current-source",
                "episodic",
                PROJECT,
                "session_hash",
                "sha256:episodic-source",
                "inserted",
            ),
        )
    state = LedgerGraphProjectionStateStore(ledger)

    assert state.has_projected_source_hash(
        PROJECT,
        "session_hash",
        "sha256:episodic-source",
        extraction_level="episodic",
        entity_type="Session",
    ) is True
    assert state.has_projected_source_hash(
        PROJECT,
        "session_hash",
        "sha256:episodic-source",
        extraction_level="entity",
        entity_type="Session",
    ) is False
    assert state.has_projected_source_hash(
        PROJECT,
        "session_hash",
        "sha256:current-source",
        extraction_level="episodic",
        entity_type="Session",
        include_source_invalid=True,
    ) is True
    assert state.has_projected_source_hash(
        "other-project",
        "session_hash",
        "sha256:episodic-source",
        extraction_level="episodic",
        entity_type="Session",
    ) is False
    assert state.has_projected_source_hash(
        PROJECT,
        "session_hash",
        "sha256:stale-source",
        extraction_level="episodic",
        entity_type="Session",
    ) is False


def _corrupt_session_material_hash(store: InMemoryCouchDBSourceStore, sid: str) -> None:
    """Drop the chunk content_hash out of band so currentness cannot resolve this session."""
    for doc_id, doc in list(store._docs.items()):
        if doc.get("doc_type") == dm.SourceDocType.CONVERSATION_CHUNK and doc.get("session_id_hash") == sid:
            store._docs[doc_id] = {k: v for k, v in doc.items() if k != "content_hash"}


def test_unresolved_source_session_is_excluded_and_dead_lettered_without_stopping_batch(tmp_path):
    store = InMemoryCouchDBSourceStore()
    healthy = {_seed_session(store, raw_id=f"healthy-{index}") for index in range(3)}
    corrupted = _seed_session(store, raw_id="corrupted-material-hash")
    _corrupt_session_material_hash(store, corrupted)
    dead_letter = tmp_path / "dead-letter.jsonl"
    graph = _EntityFlagFakeGraph()

    report = _project(
        tmp_path=tmp_path,
        store=store,
        graph_adapter=graph,
        limit=10,
        dead_letter_jsonl=dead_letter,
    )

    touched = {
        str(episode.payload.get("session_id_hash") or "")
        for episode in graph._episodes.values()
    }
    assert touched == healthy
    assert report["status"] == "partial"
    assert report["projection"]["projected"] == 3
    assert report["projection"]["failed"] == 0
    assert report["canonical_counts"]["source_sessions"] == 4
    assert report["canonical_counts"]["eligible_sessions"] == 3
    assert report["selection"] == {
        "unresolved_sessions": 1,
        "unresolved_dead_lettered": 1,
        "unresolved_reasons": {"SourceRevisionResolutionError": 1},
    }
    lines = [json.loads(line) for line in dead_letter.read_text(encoding="utf-8").splitlines()]
    assert len(lines) == 1
    assert lines[0]["stage"] == "select"
    assert lines[0]["reason_code"] == "SourceRevisionResolutionError"
    assert lines[0]["session_id_hash"] == corrupted
    assert lines[0]["run_id"].startswith("run:")


def test_unresolved_only_selection_reports_partial_with_nothing_attempted(tmp_path):
    store = InMemoryCouchDBSourceStore()
    corrupted = _seed_session(store, raw_id="only-corrupted")
    _corrupt_session_material_hash(store, corrupted)

    report = _project(tmp_path=tmp_path, store=store, graph_adapter=_EntityFlagFakeGraph(), limit=5)

    assert report["status"] == "partial"
    assert report["projection"]["attempted"] == 0
    assert report["selection"]["unresolved_sessions"] == 1


def test_snapshot_changed_during_selection_still_fails_the_batch(tmp_path, monkeypatch):
    store = InMemoryCouchDBSourceStore()
    _seed_session(store, raw_id="churn")

    def _changed(**_kwargs):
        raise SourceRevisionSnapshotChangedError("snapshot changed")

    monkeypatch.setattr(couchdb_projection_cli, "session_source_revision_from_couchdb_source", _changed)

    with pytest.raises(SourceRevisionSnapshotChangedError):
        _project(tmp_path=tmp_path, store=store, graph_adapter=_EntityFlagFakeGraph(), limit=5)


def test_status_counts_unresolved_source_sessions_instead_of_failing(tmp_path):
    store = InMemoryCouchDBSourceStore()
    _seed_session(store, raw_id="status-healthy-a")
    _seed_session(store, raw_id="status-healthy-b")
    corrupted = _seed_session(store, raw_id="status-corrupted")
    _corrupt_session_material_hash(store, corrupted)
    Ledger(tmp_path / "ledger.sqlite3")

    report = build_graph_projection_status(
        ledger_path=tmp_path / "ledger.sqlite3",
        source_store=store,
        project=PROJECT,
        provider=PROVIDER,
    )

    assert report["status"] == "partial"
    assert report["source"] == {
        "session_count": 3,
        "unresolved_sessions": 1,
        "unresolved_reasons": {"SourceRevisionResolutionError": 1},
    }
    assert report["projection_state"]["entity_valid_source_sessions"] == 2
    assert report["projection_state"]["entity_session_backlog"] == 3
    assert report["projection_state"]["episodic_session_noncurrent"] == 3
    assert report["projection_state"]["entity_coverage_ratio"] == 0.0


def test_status_keeps_unresolved_sessions_in_coverage_denominator(tmp_path):
    store = InMemoryCouchDBSourceStore()
    for index in range(9):
        _seed_session(store, raw_id=f"coverage-healthy-{index}")
    corrupted = _seed_session(store, raw_id="coverage-corrupted")
    _corrupt_session_material_hash(store, corrupted)
    dead_letter = tmp_path / "dead-letter.jsonl"
    projection = _project(
        tmp_path=tmp_path,
        store=store,
        graph_adapter=_EntityFlagFakeGraph(),
        limit=10,
        dead_letter_jsonl=dead_letter,
    )
    assert projection["status"] == "partial"
    assert projection["projection"]["projected"] == 9

    report = build_graph_projection_status(
        ledger_path=tmp_path / "ledger.sqlite3",
        source_store=store,
        project=PROJECT,
        provider=PROVIDER,
        dead_letter_jsonl=[dead_letter],
    )

    assert report["status"] == "partial"
    assert report["source"]["session_count"] == 10
    assert report["source"]["unresolved_sessions"] == 1
    state = report["projection_state"]
    assert state["entity_session_projected"] == 9
    assert state["entity_valid_source_sessions"] == 9
    assert state["entity_source_invalid"] == 0
    assert state["entity_session_backlog"] == 1
    assert state["entity_coverage_ratio"] == 0.9
    assert report["dead_letter"]["count"] == 1
    assert report["dead_letter"]["failure_reasons"] == {"SourceRevisionResolutionError": 1}


def test_status_cli_exit_code_is_nonzero_for_partial_report(tmp_path, monkeypatch, capsys):
    from agent_knowledge.llm_brain_core import graph_projection_status_cli as status_cli

    monkeypatch.setattr(status_cli, "_build_source_store", lambda **kwargs: object())
    reports = iter([{"status": "ok", "source": {}}, {"status": "partial", "source": {}}])
    monkeypatch.setattr(status_cli, "build_graph_projection_status", lambda **kwargs: next(reports))
    argv = ["--ledger", str(tmp_path / "ledger.sqlite"), "--couchdb-url", "http://127.0.0.1:1"]

    assert status_cli.main(argv) == 0
    assert json.loads(capsys.readouterr().out)["status"] == "ok"
    assert status_cli.main(argv) == 1
    assert json.loads(capsys.readouterr().out)["status"] == "partial"


def test_projection_surfaces_http_status_and_safe_provider_error_codes_without_raw_message(tmp_path):
    import httpx
    import openai

    class RateLimitError(RuntimeError):
        """Local wrapper: the cause chain carries the safe HTTP/code tokens."""

    store = InMemoryCouchDBSourceStore()
    sid_code = _seed_session(store, raw_id="bad-req-code")
    sid_unsafe_code = _seed_session(store, raw_id="bad-req-unsafe-code")
    sid_regex_bypass = _seed_session(store, raw_id="bad-req-regex-bypass")
    sid_ratelimit = _seed_session(store, raw_id="rate-limit-wrapped")
    dead_letter = tmp_path / "dead-letter.jsonl"
    progress = tmp_path / "progress.jsonl"

    class _ProviderErrorGraph(_EntityFlagFakeGraph):
        def upsert_episode(self, episode):  # type: ignore[no-untyped-def]
            sid = episode.payload.get("session_id_hash")
            req = httpx.Request("POST", "https://api.example.invalid/v1/chat/completions")
            if sid == sid_code:
                resp = httpx.Response(
                    400,
                    request=req,
                    json={
                        "error": {
                            "message": "Sensitive transcript /Users/bob API_KEY=topsecret123 sk-"
                            + "abcdef1234567890",
                            "type": "invalid_request_error",
                            "code": "context_length_exceeded",
                        }
                    },
                )
                raise openai.BadRequestError("400 sensitive body", response=resp, body=resp.json())
            if sid == sid_unsafe_code:
                # Upstream puts a secret into `code`: closed allowlist replaces `code` with
                # `unknown_error_code` and uses known `type` in `reason_code`.
                resp = httpx.Response(
                    400,
                    request=req,
                    json={
                        "error": {
                            "message": "raw prompt echo",
                            "type": "invalid_request_error",
                            "code": "sk-proj-" + "secret1234567890abcdef",
                        }
                    },
                )
                raise openai.BadRequestError("400 unsafe code", response=resp, body=resp.json())
            if sid == sid_regex_bypass:
                # Counterexample: separator-bearing personal/secret strings that would pass a
                # regex/prefix denylist must still be replaced with generic enum values.
                resp = httpx.Response(
                    400,
                    request=req,
                    json={
                        "error": {
                            "message": "raw prompt echo",
                            "type": "project_secret:codename-apollo",
                            "code": "alice.kim:diabetes-record",
                        }
                    },
                )
                raise openai.BadRequestError("400 regex-bypass leak", response=resp, body=resp.json())
            if sid == sid_ratelimit:
                resp = httpx.Response(
                    429,
                    request=req,
                    json={
                        "error": {
                            "message": "Quota details for org secret",
                            "type": "tokens",
                            "code": "rate_limit_exceeded",
                        }
                    },
                )
                cause = openai.RateLimitError("429 secret", response=resp, body=resp.json())
                raise RateLimitError("wrapped rate limit /Users/bob") from cause
            return super().upsert_episode(episode)

    report = _project(
        tmp_path=tmp_path,
        store=store,
        graph_adapter=_ProviderErrorGraph(),
        limit=5,
        dead_letter_jsonl=dead_letter,
        progress_jsonl=progress,
    )

    rendered_report = json.dumps(report, sort_keys=True)
    raw_dead_letter = dead_letter.read_text(encoding="utf-8")
    raw_progress = progress.read_text(encoding="utf-8")

    assert report["status"] == "failed"
    assert report["projection"]["failed"] == 4
    assert report["projection"]["failure_reasons"] == {
        "BadRequestError:http_400:context_length_exceeded": 1,
        "BadRequestError:http_400:invalid_request_error": 1,
        "BadRequestError:http_400:unknown_error_code": 1,
        "RateLimitError:http_429:rate_limit_exceeded": 1,
    }

    dl_rows = {
        row["session_id_hash"]: row
        for row in (json.loads(line) for line in raw_dead_letter.splitlines())
    }
    assert dl_rows[sid_code]["reason_code"] == "BadRequestError:http_400:context_length_exceeded"
    assert dl_rows[sid_code]["http_status"] == 400
    assert dl_rows[sid_code]["error_code"] == "context_length_exceeded"
    assert dl_rows[sid_unsafe_code]["reason_code"] == "BadRequestError:http_400:invalid_request_error"
    assert dl_rows[sid_unsafe_code]["error_code"] == "unknown_error_code"
    assert dl_rows[sid_regex_bypass]["reason_code"] == "BadRequestError:http_400:unknown_error_code"
    assert dl_rows[sid_regex_bypass]["error_code"] == "unknown_error_code"
    assert dl_rows[sid_regex_bypass]["error_type"] == "unknown_error_type"
    assert dl_rows[sid_ratelimit]["reason_code"] == "RateLimitError:http_429:rate_limit_exceeded"
    assert dl_rows[sid_ratelimit]["http_status"] == 429

    for blob in (rendered_report, raw_dead_letter, raw_progress):
        assert "/Users/bob" not in blob
        assert "topsecret123" not in blob
        assert ("sk-" + "abcdef1234567890") not in blob
        assert ("sk-proj-" + "secret") not in blob
        assert "raw prompt echo" not in blob
        assert "alice.kim" not in blob
        assert "diabetes" not in blob
        assert "apollo" not in blob


def test_bounded_selection_retries_transient_slot_collision_before_duplicate_error(monkeypatch):
    store = InMemoryCouchDBSourceStore()
    _seed_session(store, raw_id="slot-collision-a", project="neurons")
    _seed_session(store, raw_id="slot-collision-b", project="neurons")
    original_rank = couchdb_projection_cli._round_robin_rank
    rank_calls = {"count": 0}

    def _collide_once(*args, **kwargs):
        rank_calls["count"] += 1
        if rank_calls["count"] == 2:
            return 0
        return original_rank(*args, **kwargs)

    original_iter = couchdb_projection_cli._iter_session_revisions
    iter_calls = {"count": 0}

    def _reverse_second_pass(source_store, *, project, provider, **kwargs):
        iter_calls["count"] += 1
        rows = list(original_iter(source_store, project=project, provider=provider, **kwargs))
        if iter_calls["count"] == 2:
            rows.reverse()
        yield from rows

    monkeypatch.setattr(couchdb_projection_cli, "_iter_session_revisions", _reverse_second_pass)
    monkeypatch.setattr(couchdb_projection_cli, "_round_robin_rank", _collide_once)
    selection = couchdb_projection_cli._select_sessions_bounded(
        store,
        project="",
        provider=PROVIDER,
        limit=2,
    )

    assert len(selection.sessions) == 2


def test_bounded_selection_keeps_stable_slot_collision_as_duplicate_error(monkeypatch):
    store = InMemoryCouchDBSourceStore()
    _seed_session(store, raw_id="stable-collision-a", project="neurons")
    _seed_session(store, raw_id="stable-collision-b", project="neurons")

    monkeypatch.setattr(couchdb_projection_cli, "_round_robin_rank", lambda *args, **kwargs: 0)
    with pytest.raises(ValueError, match="duplicate session identity") as excinfo:
        couchdb_projection_cli._select_sessions_bounded(
            store,
            project="",
            provider=PROVIDER,
            limit=2,
        )

    assert excinfo.value.reason_code == "graph_selection_duplicate_session"


def test_bounded_selection_snapshot_race_fails_closed_with_safe_reason_code(
    tmp_path, monkeypatch
):
    from agent_knowledge.llm_brain_core.graph_trigger_cli import run_graph_trigger

    store = InMemoryCouchDBSourceStore()
    _seed_session(store, raw_id="race-initial")
    pass_counter = {"calls": 0}
    orig_iter = couchdb_projection_cli._iter_session_revisions

    def _churning_iter(source_store, *, project, provider, **_kwargs):
        pass_counter["calls"] += 1
        yield from orig_iter(source_store, project=project, provider=provider)
        # Inject a new session after each pass so pass 1 and pass 2 never match across attempts.
        _seed_session(store, raw_id=f"race-injected-{pass_counter['calls']}")

    monkeypatch.setattr(couchdb_projection_cli, "_iter_session_revisions", _churning_iter)
    monkeypatch.setattr(couchdb_projection_cli, "_build_source_store", lambda **_kwargs: store)

    trigger_report = run_graph_trigger(
        ledger_path=tmp_path / "ledger.sqlite3",
        runtime_dir=tmp_path / "runtime",
        execute=True,
        couchdb_url="http://127.0.0.1:5984",
    )

    assert trigger_report["status"] == "failed"
    assert trigger_report["mutation_performed"] is False
    assert trigger_report["step"]["exit_code"] == 1
    assert trigger_report["step"]["report"]["error_class"] == "ValueError"
    assert trigger_report["step"]["report"]["reason_code"] == "graph_source_snapshot_changed"

    # Transient single-burst arrival (including a brand-new project between pass 1 and pass 2)
    # must recover cleanly on the second bounded snapshot attempt instead of crashing early.
    recover_store = InMemoryCouchDBSourceStore()
    _seed_session(recover_store, raw_id="recover-base", project="neurons")
    recover_calls = {"n": 0}

    def _transient_iter(source_store, *, project, provider, **_kwargs):
        recover_calls["n"] += 1
        yield from orig_iter(source_store, project=project, provider=provider)
        if recover_calls["n"] == 1:
            _seed_session(recover_store, raw_id="recover-same-proj", project="neurons")
            _seed_session(recover_store, raw_id="recover-new-proj", project="neurons-ops")

    monkeypatch.setattr(couchdb_projection_cli, "_iter_session_revisions", _transient_iter)
    recovered = run_couchdb_projection(
        ledger_path=tmp_path / "recover" / "ledger.sqlite3",
        source_store=recover_store,
        limit=5,
        project="",
        provider=PROVIDER,
        enable_graph=True,
        graph_required=False,
        extract_entities=True,
        graph_adapter=_EntityFlagFakeGraph(),
    )
    assert recovered["status"] == "ok"
    assert recovered["projection"]["projected"] == 3


def test_projection_records_safe_error_param_and_step_across_dead_letter_progress_and_summary(
    tmp_path,
):
    import httpx
    import openai
    from agent_knowledge.public_safe_util import ensure_public_safe

    store = InMemoryCouchDBSourceStore()
    sid_messages = _seed_session(store, raw_id="400-param-messages")
    sid_schema = _seed_session(store, raw_id="400-param-schema")
    sid_poisoned = _seed_session(store, raw_id="400-param-poisoned")
    dead_letter = tmp_path / "dl-param-step.jsonl"
    progress = tmp_path / "prog-param-step.jsonl"

    class _ParamStepErrorGraph(_EntityFlagFakeGraph):
        def upsert_episode(self, episode):
            sid = str(episode.payload.get("session_id_hash") or "")
            req = httpx.Request("POST", "https://llm.example.invalid/v1/chat/completions")
            if sid == sid_messages:
                resp = httpx.Response(
                    400,
                    request=req,
                    json={
                        "error": {
                            "message": "Context overflow /Users/alice Bearer sk-" + "1234567890",
                            "type": "invalid_request_error",
                            "param": "messages[1].content",
                            "code": None,
                        }
                    },
                )
                exc = openai.BadRequestError("400 messages", response=resp, body=resp.json())
                exc.error_step = "dedupe_nodes.nodes"  # type: ignore[attr-defined]
                raise exc
            if sid == sid_schema:
                resp = httpx.Response(
                    400,
                    request=req,
                    json={
                        "error": {
                            "message": "anyOf unsupported in schema",
                            "type": "invalid_request_error",
                            "param": "response_format.json_schema.schema",
                            "code": None,
                        }
                    },
                )
                exc = openai.BadRequestError("400 schema", response=resp, body=resp.json())
                exc.error_step = "extract_edges.edge"  # type: ignore[attr-defined]
                raise exc
            if sid == sid_poisoned:
                resp = httpx.Response(
                    400,
                    request=req,
                    json={
                        "error": {
                            "message": "raw transcript leak",
                            "type": "invalid_request_error",
                            "param": "alice.kim:secret-param",
                            "code": None,
                        }
                    },
                )
                exc = openai.BadRequestError("400 poisoned", response=resp, body=resp.json())
                exc.error_step = "step:/Users/alice/private"  # type: ignore[attr-defined]
                raise exc
            return super().upsert_episode(episode)

    report = _project(
        tmp_path=tmp_path,
        store=store,
        graph_adapter=_ParamStepErrorGraph(),
        limit=5,
        dead_letter_jsonl=dead_letter,
        progress_jsonl=progress,
    )
    ensure_public_safe(report, field="projection_report_param_step")
    assert report["status"] == "failed"
    assert report["projection"]["failure_params"] == {
        "messages[].content": 1,
        "response_format.json_schema.schema": 1,
        "unknown_error_param": 1,
    }
    assert report["projection"]["failure_steps"] == {
        "dedupe_nodes.nodes": 1,
        "extract_edges.edge": 1,
        "unknown_error_step": 1,
    }

    dl_rows = {
        row["session_id_hash"]: row
        for row in (json.loads(line) for line in dead_letter.read_text(encoding="utf-8").splitlines())
    }
    assert dl_rows[sid_messages]["error_param"] == "messages[].content"
    assert dl_rows[sid_messages]["error_step"] == "dedupe_nodes.nodes"
    assert dl_rows[sid_schema]["error_param"] == "response_format.json_schema.schema"
    assert dl_rows[sid_schema]["error_step"] == "extract_edges.edge"
    assert dl_rows[sid_poisoned]["error_param"] == "unknown_error_param"
    assert dl_rows[sid_poisoned]["error_step"] == "unknown_error_step"

    prog_rows = [
        json.loads(line)
        for line in progress.read_text(encoding="utf-8").splitlines()
        if json.loads(line).get("event") == "progress"
    ]
    assert {r.get("error_step") for r in prog_rows} == {
        "dedupe_nodes.nodes",
        "extract_edges.edge",
        "unknown_error_step",
    }
    for raw_blob in (
        json.dumps(report, sort_keys=True),
        dead_letter.read_text(encoding="utf-8"),
        progress.read_text(encoding="utf-8"),
    ):
        assert "alice" not in raw_blob
        assert ("sk-" + "1234567890") not in raw_blob


def test_projection_cli_and_status_deduplicate_immutable_snapshot_session_copies(tmp_path):
    store = InMemoryCouchDBSourceStore()
    sid = _seed_session(store, raw_id="snapshot-dup-unresolved")
    _corrupt_session_material_hash(store, sid)
    session_doc = store.get(dm.session_doc_id(sid))
    assert session_doc is not None
    # Stage an immutable snapshot copy of the transcript_session doc (like build_cli does).
    snapshot_doc = dict(session_doc)
    snapshot_doc.pop("_rev", None)
    snapshot_doc["_id"] = f"transcript_session:snapshot:dup001:{sid}"
    snapshot_doc["source_snapshot_schema_version"] = "couchdb_source_revision_snapshot.v1"
    snapshot_doc["source_snapshot_scope"] = dm.sha256_hash("scope:dup001")
    snapshot_doc["source_snapshot_origin_id"] = session_doc["_id"]
    store.put(snapshot_doc)

    # Also seed one healthy session with a duplicate immutable snapshot copy.
    healthy_sid = _seed_session(store, raw_id="snapshot-dup-healthy")
    healthy_canonical = store.get(dm.session_doc_id(healthy_sid))
    assert healthy_canonical is not None
    healthy_snap = dict(healthy_canonical)
    healthy_snap.pop("_rev", None)
    healthy_snap["_id"] = f"transcript_session:snapshot:dup002:{healthy_sid}"
    healthy_snap["source_snapshot_schema_version"] = "couchdb_source_revision_snapshot.v1"
    healthy_snap["source_snapshot_scope"] = dm.sha256_hash("scope:dup002")
    healthy_snap["source_snapshot_origin_id"] = healthy_canonical["_id"]
    store.put(healthy_snap)

    report = _project(
        tmp_path=tmp_path,
        store=store,
        graph_adapter=FakeGraphMemoryAdapter(),
        limit=10,
    )
    assert report["canonical_counts"]["source_sessions"] == 2
    assert report["selection"]["unresolved_sessions"] == 1
    assert report["selection"]["unresolved_reasons"] == {"SourceRevisionResolutionError": 1}

    status = build_graph_projection_status(
        ledger_path=tmp_path / "ledger.sqlite3",
        source_store=store,
        project=PROJECT,
        provider=PROVIDER,
    )
    assert status["source"]["session_count"] == 2
    assert status["source"]["unresolved_sessions"] == 1
    assert status["source"]["unresolved_reasons"] == {"SourceRevisionResolutionError": 1}



def test_pi_couchdb_dry_run_scan_barrier_exits_one(tmp_path, monkeypatch, capsys):
    store = InMemoryCouchDBSourceStore()
    session_hash = _seed_session(store, raw_id="pi-scan-barrier")
    session_doc = next(
        doc
        for doc in store._docs.values()
        if doc.get("doc_type") == dm.SourceDocType.TRANSCRIPT_SESSION
        and doc.get("session_id_hash") == session_hash
    )
    session_doc["provider"] = ""
    monkeypatch.setattr(
        couchdb_projection_cli,
        "_build_source_store",
        lambda **_kwargs: store,
    )

    argv = [
        "--ledger",
        str(tmp_path / "ledger.sqlite3"),
        "--pi-couchdb",
        "--dry-run-select",
    ]
    assert couchdb_projection_cli.main(argv) == 1

    captured = capsys.readouterr()
    report = json.loads(captured.out)
    assert report["status"] == "failed"
    assert report["selection"]["scan_barrier"] is True
    assert report["selection"]["scan_barrier_reason_code"] == "provider_missing"


def test_pi_couchdb_no_work_exits_zero(tmp_path, monkeypatch, capsys):
    from agent_knowledge.llm_brain_core.pi_compact import correction_cli, couchdb_backfill

    monkeypatch.setattr(
        couchdb_projection_cli,
        "_build_source_store",
        lambda **_kwargs: object(),
    )
    monkeypatch.setattr(
        correction_cli,
        "build_pi_runtime",
        lambda **_kwargs: (object(), object(), object()),
    )
    monkeypatch.setattr(
        couchdb_backfill,
        "run_couchdb_pi_backfill",
        lambda **_kwargs: {"status": "no_work"},
    )

    argv = ["--ledger", str(tmp_path / "ledger.sqlite3"), "--pi-couchdb"]
    assert couchdb_projection_cli.main(argv) == 0
    assert json.loads(capsys.readouterr().out)["status"] == "no_work"
def test_pi_couchdb_defaults_owner_when_pi_owner_omitted(tmp_path, monkeypatch, capsys):
    from agent_knowledge.llm_brain_core.pi_compact import correction_cli, couchdb_backfill

    monkeypatch.setattr(
        couchdb_projection_cli,
        "_build_source_store",
        lambda **_kwargs: object(),
    )
    monkeypatch.setattr(
        correction_cli,
        "build_pi_runtime",
        lambda **_kwargs: (object(), object(), object()),
    )
    captured: dict[str, Any] = {}

    def _backfill(**kwargs):
        captured.update(kwargs)
        return {"status": "no_work"}

    monkeypatch.setattr(couchdb_backfill, "run_couchdb_pi_backfill", _backfill)

    argv = ["--ledger", str(tmp_path / "ledger.sqlite3"), "--pi-couchdb"]
    assert couchdb_projection_cli.main(argv) == 0
    assert captured["owner"] == correction_cli.DEFAULT_OWNER

    captured.clear()
    argv_with_owner = [*argv, "--pi-owner", "custom-owner"]
    assert couchdb_projection_cli.main(argv_with_owner) == 0
    assert captured["owner"] == "custom-owner"


def test_pi_couchdb_dead_letter_auto_flags_plumbed(tmp_path, monkeypatch, capsys):
    from agent_knowledge.llm_brain_core.pi_compact import correction_cli, couchdb_backfill

    monkeypatch.setattr(
        couchdb_projection_cli,
        "_build_source_store",
        lambda **_kwargs: object(),
    )
    monkeypatch.setattr(
        correction_cli,
        "build_pi_runtime",
        lambda **_kwargs: (object(), object(), object()),
    )
    captured: dict[str, Any] = {}

    def _backfill(**kwargs):
        captured.update(kwargs)
        return {"status": "no_work", "dead_letter_exhausted": 0}

    monkeypatch.setattr(couchdb_backfill, "run_couchdb_pi_backfill", _backfill)

    ledger_path = tmp_path / "dead-letter.json"
    argv = [
        "--ledger",
        str(tmp_path / "ledger.sqlite3"),
        "--pi-couchdb",
        "--pi-dead-letter-file",
        str(ledger_path),
        "--pi-dead-letter-auto",
        "--pi-dead-letter-auto-max-items",
        "2",
    ]
    assert couchdb_projection_cli.main(argv) == 0
    assert captured["dead_letter_auto"] is True
    assert captured["dead_letter_auto_max_items"] == 2
    assert captured["dead_letter_path"] == str(ledger_path)
    capsys.readouterr()


def test_pi_couchdb_dead_letter_auto_requires_file(tmp_path):
    argv = [
        "--ledger",
        str(tmp_path / "ledger.sqlite3"),
        "--pi-couchdb",
        "--pi-dead-letter-auto",
    ]
    with pytest.raises(SystemExit) as excinfo:
        couchdb_projection_cli.main(argv)
    assert excinfo.value.code == 2


def test_pi_couchdb_corrupt_dead_letter_fails_closed(tmp_path, monkeypatch, capsys):
    from agent_knowledge.llm_brain_core.pi_compact import correction_cli, couchdb_backfill

    def _must_not_build(**_kwargs):
        raise AssertionError("runtime must not be built for a corrupt ledger")

    monkeypatch.setattr(correction_cli, "build_pi_runtime", _must_not_build)
    monkeypatch.setattr(couchdb_backfill, "run_couchdb_pi_backfill", _must_not_build)
    monkeypatch.setattr(
        couchdb_projection_cli,
        "_build_source_store",
        lambda **_kwargs: (_ for _ in ()).throw(
            AssertionError("source store must not be built")
        ),
    )

    corrupt = tmp_path / "dead-letter.json"
    corrupt.write_text("{not json", encoding="utf-8")
    argv = [
        "--ledger",
        str(tmp_path / "ledger.sqlite3"),
        "--pi-couchdb",
        "--pi-dead-letter-file",
        str(corrupt),
        "--pi-dead-letter-auto",
    ]
    assert couchdb_projection_cli.main(argv) == 1
    err = capsys.readouterr().err
    payload = json.loads(err)
    assert payload["status"] == "failed"
    assert str(corrupt) not in err
    assert "not json" not in err


def _b64_json_payload(value: object) -> str:
    raw = json.dumps(value, ensure_ascii=True, separators=(",", ":")).encode("utf-8")
    return base64.urlsafe_b64encode(raw).decode("ascii")


def test_pi_couchdb_legacy_cursor_migration_warning_goes_to_stderr(
    tmp_path, monkeypatch, capsys
):
    store = InMemoryCouchDBSourceStore()
    monkeypatch.setattr(
        couchdb_projection_cli,
        "_build_source_store",
        lambda **_kwargs: store,
    )
    legacy_project = "cursor-only-project"
    legacy_session = "sha256:" + hashlib.sha256(b"cursor-only-session").hexdigest()
    token = _b64_json_payload([legacy_project, legacy_session])

    argv = [
        "--ledger",
        str(tmp_path / "ledger.sqlite3"),
        "--pi-couchdb",
        "--dry-run-select",
        "--pi-cursor",
        token,
    ]
    assert couchdb_projection_cli.main(argv) == 0

    captured = capsys.readouterr()
    report = json.loads(captured.out)
    migration = report["cursor_migration"]
    assert migration["reason_code"] == "pi_cursor_legacy_scan_restart"
    assert "WARNING:" in captured.err
    assert "cannot be honored positionally" in captured.err
    assert "restarts from the beginning" in captured.err
    combined_output = captured.out + captured.err
    assert legacy_project not in combined_output
    assert legacy_session not in combined_output


_wrong_version_cursor = _b64_json_payload(
    [
        "pi-couchdb-feed-cursor.v1",
        "sha256:" + "0" * 64,
        "sha256:" + "1" * 64,
    ]
)


@pytest.mark.parametrize(
    "cursor_token",
    [
        "not-a-cursor",
        "A" * 513,
        _wrong_version_cursor,
        "!" + _b64_json_payload(["project", "session"]),
        _b64_json_payload(["project", 1]),
        _b64_json_payload(["project", "not-a-hash"]),
        _b64_json_payload({"project": "project", "session_id_hash": "session"}),
        _b64_json_payload(
            [
                "pi-couchdb-feed-cursor.v2",
                "not-a-hash",
                "sha256:" + "1" * 64,
            ]
        ),
    ],
)
def test_pi_couchdb_invalid_cursor_still_exits_one(
    tmp_path, monkeypatch, capsys, cursor_token
):
    store = InMemoryCouchDBSourceStore()
    monkeypatch.setattr(
        couchdb_projection_cli,
        "_build_source_store",
        lambda **_kwargs: store,
    )

    argv = [
        "--ledger",
        str(tmp_path / "ledger.sqlite3"),
        "--pi-couchdb",
        "--dry-run-select",
        "--pi-cursor",
        cursor_token,
    ]
    assert couchdb_projection_cli.main(argv) == 1

    captured = capsys.readouterr()
    assert captured.out == ""
    error_report = json.loads(captured.err)
    assert error_report["status"] == "failed"
    assert error_report["reason_code"]
    assert cursor_token not in captured.err


def test_couchdb_request_timeout_option_forwarded_to_source_store(tmp_path, monkeypatch):
    default_store = couchdb_projection_cli._build_source_store(
        couchdb_url="http://couch.test:5984",
        couchdb_db="transcript_source",
        couchdb_user="",
        couchdb_password_env="COUCHDB_PASSWORD",
    )
    assert isinstance(default_store, CouchDBHttpSourceStore)
    assert default_store.request_timeout_seconds == DEFAULT_COUCHDB_REQUEST_TIMEOUT_SECONDS == 30.0

    custom_store = couchdb_projection_cli._build_source_store(
        couchdb_url="http://couch.test:5984",
        couchdb_db="transcript_source",
        couchdb_user="",
        couchdb_password_env="COUCHDB_PASSWORD",
        request_timeout_seconds=75.5,
    )
    assert custom_store.request_timeout_seconds == 75.5

    recorded_timeouts: list[float] = []
    mem_store = InMemoryCouchDBSourceStore()

    def _spy_build_source_store(**kwargs):
        recorded_timeouts.append(kwargs["request_timeout_seconds"])
        return mem_store

    monkeypatch.setattr(couchdb_projection_cli, "_build_source_store", _spy_build_source_store)
    monkeypatch.setattr(
        couchdb_projection_cli,
        "build_graph_adapter_from_env",
        lambda **_kwargs: _EntityFlagFakeGraph(),
    )

    base_argv = ["--ledger", str(tmp_path / "ledger.sqlite3")]
    assert couchdb_projection_cli.main(base_argv) == 0
    assert couchdb_projection_cli.main([*base_argv, "--couchdb-request-timeout-sec", "75.5"]) == 0
    assert couchdb_projection_cli.main([*base_argv, "--pi-couchdb", "--dry-run-select"]) == 0
    assert (
        couchdb_projection_cli.main(
            [*base_argv, "--pi-couchdb", "--dry-run-select", "--couchdb-request-timeout-sec", "90"]
        )
        == 0
    )
    assert recorded_timeouts == [30.0, 75.5, 30.0, 90.0]


@pytest.mark.parametrize("bad_cli_value", ["0", "-5", "nan", "inf", "-inf", "not-a-number"])
def test_couchdb_request_timeout_option_rejects_non_positive_values(tmp_path, bad_cli_value):
    with pytest.raises(SystemExit) as raised:
        couchdb_projection_cli.main(
            [
                "--ledger",
                str(tmp_path / "ledger.sqlite3"),
                "--couchdb-request-timeout-sec",
                bad_cli_value,
            ]
        )
    assert raised.value.code == 2


@pytest.mark.parametrize("bad_timeout", [0, -1.0, float("nan"), float("inf"), True])
def test_build_source_store_rejects_non_positive_timeout(bad_timeout):
    with pytest.raises(ValueError, match="request_timeout_seconds"):
        couchdb_projection_cli._build_source_store(
            couchdb_url="http://couch.test:5984",
            couchdb_db="transcript_source",
            couchdb_user="",
            couchdb_password_env="COUCHDB_PASSWORD",
            request_timeout_seconds=bad_timeout,
        )


def test_pi_cursor_file_loads_and_atomically_persists_next_cursor(tmp_path, monkeypatch, capsys):
    from agent_knowledge.llm_brain_core.pi_compact import correction_cli, couchdb_backfill
    from agent_knowledge.llm_brain_core.pi_compact.couchdb_feed import FeedCursor

    saved_cursor = FeedCursor.from_scan_position("saved-project", "sha256:" + "1" * 64).token()
    next_cursor = FeedCursor.from_scan_position("next-project", "sha256:" + "2" * 64).token()
    cursor_file = tmp_path / "nested" / "pi.cursor"
    cursor_file.parent.mkdir()
    cursor_file.write_text(saved_cursor + "\n", encoding="utf-8")
    captured_kwargs: dict[str, Any] = {}

    monkeypatch.setattr(couchdb_projection_cli, "_build_source_store", lambda **_kwargs: object())
    monkeypatch.setattr(
        correction_cli,
        "build_pi_runtime",
        lambda **_kwargs: (object(), object(), object()),
    )

    def _backfill(**kwargs):
        captured_kwargs.update(kwargs)
        return {
            "status": "ok",
            "scheduler": {"next_cursor": next_cursor, "cursor_advance": 1},
        }

    monkeypatch.setattr(couchdb_backfill, "run_couchdb_pi_backfill", _backfill)
    argv = [
        "--ledger",
        str(tmp_path / "ledger.sqlite3"),
        "--pi-couchdb",
        "--pi-cursor-file",
        str(cursor_file),
        "--pi-fail-fast",
    ]
    assert couchdb_projection_cli.main(argv) == 0
    assert captured_kwargs["cursor"] == saved_cursor
    assert captured_kwargs["fail_fast"] is True
    assert cursor_file.read_text(encoding="utf-8") == next_cursor + "\n"
    output = capsys.readouterr()
    assert str(cursor_file) not in output.out
    assert str(cursor_file) not in output.err


def test_pi_cursor_file_is_not_written_for_dry_run_or_zero_advance(tmp_path, monkeypatch, capsys):
    from agent_knowledge.llm_brain_core.pi_compact import correction_cli, couchdb_backfill
    from agent_knowledge.llm_brain_core.pi_compact.couchdb_feed import FeedCursor

    saved_cursor = FeedCursor.from_scan_position("saved-project", "sha256:" + "3" * 64).token()
    next_cursor = FeedCursor.from_scan_position("next-project", "sha256:" + "4" * 64).token()
    cursor_file = tmp_path / "pi.cursor"
    original = saved_cursor + "\n"
    cursor_file.write_text(original, encoding="utf-8")
    monkeypatch.setattr(couchdb_projection_cli, "_build_source_store", lambda **_kwargs: object())
    monkeypatch.setattr(
        correction_cli,
        "build_pi_runtime",
        lambda **_kwargs: (object(), object(), object()),
    )
    monkeypatch.setattr(
        couchdb_backfill,
        "run_couchdb_pi_backfill",
        lambda **_kwargs: {
            "status": "ok",
            "scheduler": {"next_cursor": next_cursor, "cursor_advance": 1},
        },
    )
    base_argv = [
        "--ledger",
        str(tmp_path / "ledger.sqlite3"),
        "--pi-couchdb",
        "--pi-cursor-file",
        str(cursor_file),
    ]
    assert couchdb_projection_cli.main([*base_argv, "--dry-run-select"]) == 0
    assert cursor_file.read_text(encoding="utf-8") == original

    monkeypatch.setattr(
        couchdb_backfill,
        "run_couchdb_pi_backfill",
        lambda **_kwargs: {
            "status": "partial",
            "scheduler": {"next_cursor": next_cursor, "cursor_advance": 0},
        },
    )
    assert couchdb_projection_cli.main(base_argv) == 1
    assert cursor_file.read_text(encoding="utf-8") == original
    output = capsys.readouterr()
    assert str(cursor_file) not in output.out
    assert str(cursor_file) not in output.err


def test_pi_cursor_file_write_failure_returns_sanitized_json_error(tmp_path, monkeypatch, capsys):
    from agent_knowledge.llm_brain_core.pi_compact import correction_cli, couchdb_backfill
    from agent_knowledge.llm_brain_core.pi_compact.couchdb_feed import FeedCursor

    explicit_cursor = FeedCursor.from_scan_position("saved-project", "sha256:" + "5" * 64).token()
    next_cursor = FeedCursor.from_scan_position("next-project", "sha256:" + "6" * 64).token()
    cursor_file = tmp_path / "pi.cursor"
    monkeypatch.setattr(couchdb_projection_cli, "_build_source_store", lambda **_kwargs: object())
    monkeypatch.setattr(
        correction_cli,
        "build_pi_runtime",
        lambda **_kwargs: (object(), object(), object()),
    )
    monkeypatch.setattr(
        couchdb_backfill,
        "run_couchdb_pi_backfill",
        lambda **_kwargs: {
            "status": "ok",
            "scheduler": {"next_cursor": next_cursor, "cursor_advance": 1},
        },
    )

    def _raise_write_failure(*args, **kwargs):
        raise ValueError("pi cursor file write failed")

    monkeypatch.setattr(couchdb_projection_cli, "_write_pi_cursor_file", _raise_write_failure)
    argv = [
        "--ledger",
        str(tmp_path / "ledger.sqlite3"),
        "--pi-couchdb",
        "--pi-cursor",
        explicit_cursor,
        "--pi-cursor-file",
        str(cursor_file),
    ]
    assert couchdb_projection_cli.main(argv) == 1
    output = capsys.readouterr()
    assert output.out == ""
    error_report = json.loads(output.err)
    assert error_report["status"] == "failed"
    assert error_report["message"] == "couchdb pi backfill failed"
    assert error_report["raw_paths_printed"] is False
    assert str(cursor_file) not in output.err


def test_pi_couchdb_cli_emits_safe_feed_error_diagnostics(tmp_path, monkeypatch, capsys):
    from agent_knowledge.llm_brain_core.pi_compact import correction_cli
    from agent_knowledge.transport_contract import ProxyResponse

    # (a) Overlapping-chunk session reproduces build_source_snapshot CouchFeedError without unknown_reason_code.
    store = InMemoryCouchDBSourceStore()
    session_hash = "sha256:" + "4" * 64
    store.put(
        dm.build_transcript_session_document(
            session=TranscriptSession(
                session_id_hash=session_hash,
                provider=PROVIDER,
                project=PROJECT,
                started_at="2026-01-01T00:00:00Z",
                ended_at="2026-01-01T00:10:00Z",
                source_locator_hash="sha256:" + "5" * 64,
            )
        )
    )
    store.put(
        dm.build_conversation_chunk_document(
            chunk=TranscriptChunk.from_text(
                chunk_id="chunk_1_v1",
                session_id_hash=session_hash,
                provider=PROVIDER,
                project=PROJECT,
                turn_start_index=1,
                turn_end_index=2,
                text=(
                    f"session_id_hash: {session_hash}\nturn_start_index: 1\n\n"
                    "user: SECRET_CLI_V1_TEXT\n\nassistant: reply1"
                ),
            )
        )
    )
    # Second chunk genuinely overlaps the first (ordinal 1 again), so the
    # parsed ordinals regress [1, 2, 1] on every attempt.
    store.put(
        dm.build_conversation_chunk_document(
            chunk=TranscriptChunk.from_text(
                chunk_id="chunk_2_overlap",
                session_id_hash=session_hash,
                provider=PROVIDER,
                project=PROJECT,
                turn_start_index=1,
                turn_end_index=1,
                text=(
                    f"session_id_hash: {session_hash}\nturn_start_index: 1\n\n"
                    "user: SECRET_CLI_V2_TEXT"
                ),
            )
        )
    )

    monkeypatch.setattr(couchdb_projection_cli, "_build_source_store", lambda **_kwargs: store)
    monkeypatch.setattr(
        correction_cli,
        "build_pi_runtime",
        lambda **_kwargs: (object(), object(), object()),
    )

    argv_mixed = [
        "--ledger",
        str(tmp_path / "ledger.sqlite3"),
        "--pi-couchdb",
        "--pi-session-hash",
        session_hash,
    ]
    assert couchdb_projection_cli.main(argv_mixed) == 1
    mixed_out = capsys.readouterr()
    assert mixed_out.err == ""
    mixed_report = json.loads(mixed_out.out)
    assert mixed_report["status"] == "failed"
    assert mixed_report["reason_code"] == "feed_ordinal_retry_later"
    assert mixed_report["pi"]["session_counts"]["retry_later"] == 1
    assert mixed_report["pi"]["session_counts"]["healthy"] == 0
    assert mixed_report["pi"]["session_counts"]["graph_promoted"] == 0
    assert mixed_report["raw_paths_printed"] is False
    mixed_diag = mixed_report["pi"]["gap_diagnostics"][0]
    assert mixed_diag["error_class"] == "CouchFeedError"
    assert mixed_diag["reason_code"] == "role_structure_missing"
    assert mixed_diag["detail_kind"] == "feed_snapshot_ordinal_regressed"
    assert mixed_diag["expected_count"] == 3
    assert mixed_diag["actual_count"] == 2
    assert "/" not in mixed_diag.get("top_frame", "")
    assert "SECRET_CLI_" not in mixed_out.out
    assert session_hash not in mixed_out.out

    # (b) PI_SCAN_INDEX_ENABLED=1 _explain HTTP 400 emits http_status + feed_http_4xx detail_kind.
    http_store = CouchDBHttpSourceStore(
        base_url="http://127.0.0.1:5984",
        db="transcript_source",
        transport=lambda *_a, **_k: ProxyResponse(
            status_code=400,
            body=b'{"error":"bad_request","reason":"SECRET_EXPLAIN_SELECTOR"}',
        ),
        readonly_request_max_retries=0,
    )
    monkeypatch.setenv("PI_SCAN_INDEX_ENABLED", "1")
    monkeypatch.setattr(couchdb_projection_cli, "_build_source_store", lambda **_kwargs: http_store)
    argv_index = [
        "--ledger",
        str(tmp_path / "ledger.sqlite3"),
        "--pi-couchdb",
        "--dry-run-select",
    ]
    assert couchdb_projection_cli.main(argv_index) == 1
    index_out = capsys.readouterr()
    assert index_out.out == ""
    index_report = json.loads(index_out.err)
    assert index_report["error_class"] == "CouchFeedError"
    assert index_report["reason_code"] == "CouchFeedError:http_400:pi_scan_index_unavailable"
    assert index_report["http_status"] == 400
    assert index_report["detail_kind"] == "feed_http_4xx"
    assert index_report["expected_count"] == 1
    assert index_report["actual_count"] == 0
    assert index_report["top_frame"] == "couchdb_feed.py:_require_pi_scan_index"
    assert index_report["raw_paths_printed"] is False
    assert "SECRET_EXPLAIN_SELECTOR" not in index_out.err

    # (c) Invalid cursor emits pi_cursor_invalid + detail_kind + counts + top_frame without echoing token.
    monkeypatch.delenv("PI_SCAN_INDEX_ENABLED", raising=False)
    monkeypatch.setattr(couchdb_projection_cli, "_build_source_store", lambda **_kwargs: store)
    secret_cursor = "SECRET_CURSOR_TOKEN_LEAK"
    argv_cursor = [
        "--ledger",
        str(tmp_path / "ledger.sqlite3"),
        "--pi-couchdb",
        "--dry-run-select",
        "--pi-cursor",
        secret_cursor,
    ]
    assert couchdb_projection_cli.main(argv_cursor) == 1
    cursor_out = capsys.readouterr()
    assert cursor_out.out == ""
    cursor_report = json.loads(cursor_out.err)
    assert cursor_report["error_class"] == "CouchFeedError"
    assert cursor_report["reason_code"] == "pi_cursor_invalid"
    assert cursor_report["detail_kind"] == "feed_cursor_parse_error"
    assert cursor_report["expected_count"] == 1
    assert cursor_report["actual_count"] == 0
    assert cursor_report["top_frame"] == "couchdb_feed.py:_parse_token"
    assert cursor_report["raw_paths_printed"] is False
    assert secret_cursor not in cursor_out.err


@pytest.mark.parametrize(
    "flag,expected",
    (("--pi-alldocs-enum", True), ("--no-pi-alldocs-enum", False)),
)
def test_pi_alldocs_enum_cli_flag_passthrough(tmp_path, monkeypatch, capsys, flag, expected):
    from agent_knowledge.llm_brain_core.pi_compact import correction_cli, couchdb_backfill

    monkeypatch.setattr(couchdb_projection_cli, "_build_source_store", lambda **_kwargs: object())
    monkeypatch.setattr(
        correction_cli,
        "build_pi_runtime",
        lambda **_kwargs: (object(), object(), object()),
    )
    captured: dict[str, Any] = {}

    def _backfill(**kwargs):
        captured.update(kwargs)
        return {"status": "no_work"}

    monkeypatch.setattr(couchdb_backfill, "run_couchdb_pi_backfill", _backfill)
    argv = [
        "--ledger",
        str(tmp_path / "ledger.sqlite3"),
        "--pi-couchdb",
        flag,
    ]
    assert couchdb_projection_cli.main(argv) == 0
    assert captured["pi_alldocs_enum"] is expected
    capsys.readouterr()


def test_pi_cursor_file_roundtrips_alldocs_doc_id_cursor_token(tmp_path, monkeypatch, capsys):
    from agent_knowledge.llm_brain_core.pi_compact import correction_cli, couchdb_backfill
    from agent_knowledge.llm_brain_core.pi_compact.couchdb_feed import (
        PI_ALLDOCS_SESSION_ID_PREFIX,
        FeedCursor,
    )

    saved_cursor = FeedCursor.from_doc_id(
        f"{PI_ALLDOCS_SESSION_ID_PREFIX}aaaa0000"
    ).token()
    next_cursor = FeedCursor.from_doc_id(
        f"{PI_ALLDOCS_SESSION_ID_PREFIX}bbbb0000"
    ).token()
    cursor_file = tmp_path / "nested" / "pi.cursor"
    cursor_file.parent.mkdir()
    cursor_file.write_text(saved_cursor + "\n", encoding="utf-8")
    captured: dict[str, Any] = {}
    monkeypatch.setattr(couchdb_projection_cli, "_build_source_store", lambda **_kwargs: object())
    monkeypatch.setattr(
        correction_cli,
        "build_pi_runtime",
        lambda **_kwargs: (object(), object(), object()),
    )

    def _backfill(**kwargs):
        captured.update(kwargs)
        return {
            "status": "ok",
            "scheduler": {"next_cursor": next_cursor, "cursor_advance": 1},
        }

    monkeypatch.setattr(couchdb_backfill, "run_couchdb_pi_backfill", _backfill)
    argv = [
        "--ledger",
        str(tmp_path / "ledger.sqlite3"),
        "--pi-couchdb",
        "--pi-alldocs-enum",
        "--pi-cursor-file",
        str(cursor_file),
    ]
    assert couchdb_projection_cli.main(argv) == 0
    assert captured["pi_alldocs_enum"] is True
    assert captured["cursor"] == saved_cursor
    assert cursor_file.read_text(encoding="utf-8") == next_cursor + "\n"
    assert FeedCursor.from_token(cursor_file.read_text(encoding="utf-8").strip()).doc_id.endswith("bbbb0000")
    output = capsys.readouterr()
    assert str(cursor_file) not in output.out
    assert str(cursor_file) not in output.err


def test_pi_alldocs_enum_with_session_hash_allowlist_dry_run_select(
    tmp_path, monkeypatch, capsys
):
    from agent_knowledge.llm_brain_core.pi_compact.couchdb_feed import FeedCursor

    target_hash = dm.sha256_hash("codex:cli-allowlist-target")
    other_hash = dm.sha256_hash("codex:cli-allowlist-other")
    target_hex = target_hash.split(":", 1)[1]
    base = InMemoryCouchDBSourceStore()
    for sid, label in ((target_hash, "target"), (other_hash, "other")):
        base.put(
            dm.build_transcript_session_document(
                session=TranscriptSession(
                    session_id_hash=sid,
                    provider=PROVIDER,
                    project=PROJECT,
                    started_at="2026-01-01T00:00:00Z",
                    ended_at="2026-01-01T00:05:00Z",
                    source_locator_hash=dm.sha256_hash(f"/private/{label}.jsonl"),
                    observed_at_start="2026-01-01T00:00:00Z",
                    observed_at_end="2026-01-01T00:05:00Z",
                )
            )
        )
        chunk = TranscriptChunk.from_text(
            chunk_id=f"c1-{label}",
            session_id_hash=sid,
            provider=PROVIDER,
            project=PROJECT,
            turn_start_index=1,
            turn_end_index=2,
            text=(
                f"session_id_hash: {sid}\nturn_start_index: 1\n\n"
                f"user: hello {label}\n\nassistant: world {label}"
            ),
            observed_at_start="2026-01-01T00:00:00Z",
            observed_at_end="2026-01-01T00:05:00Z",
        )
        base.put(dm.build_conversation_chunk_document(chunk=chunk))

    class _TrackingCliStore:
        def __init__(self, inner: InMemoryCouchDBSourceStore) -> None:
            self._inner = inner
            self.range_calls: list[dict] = []

        def list_all_docs_range(self, **kwargs):
            self.range_calls.append(dict(kwargs))
            return self._inner.list_all_docs_range(**kwargs)

        def find_session_page(self, *_args, **_kwargs):
            raise AssertionError("find_session_page must not be called")

        def find_by_session(self, *_args, **_kwargs):
            raise AssertionError("find_by_session must not be called")

        def iter_by_type(self, *_args, **_kwargs):
            raise AssertionError("iter_by_type must not be called")

        def __getattr__(self, name):
            return getattr(self._inner, name)

    tracking = _TrackingCliStore(base)
    monkeypatch.setattr(couchdb_projection_cli, "_build_source_store", lambda **_kwargs: tracking)

    argv = [
        "--ledger",
        str(tmp_path / "ledger.sqlite3"),
        "--pi-couchdb",
        "--pi-alldocs-enum",
        "--pi-session-hash",
        target_hash,
        "--dry-run-select",
    ]
    assert couchdb_projection_cli.main(argv) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["status"] == "ok"
    assert payload["selection"]["eligible_sessions"] == 1
    next_cursor = FeedCursor.from_token(payload["selection"]["next_cursor"])
    assert next_cursor.is_doc_id_cursor
    assert next_cursor.doc_id == f"transcript_session:{target_hex}"
    assert any(
        call["startkey"] == f"transcript_session:{target_hex}"
        and call["endkey"] == f"transcript_session:{target_hex}"
        for call in tracking.range_calls
    )
    assert any(
        call["startkey"] == f"conversation_chunk:{target_hex}:"
        and call["endkey"] == f"conversation_chunk:{target_hex}:\ufff0"
        for call in tracking.range_calls
    )


def _pi_cli_hash(label: str) -> str:
    return dm.sha256_hash(label)


def _seed_pi_cli_remapped_store() -> tuple[InMemoryCouchDBSourceStore, str, str, str, str]:
    base = InMemoryCouchDBSourceStore()
    plan_hash = _pi_cli_hash("plan:cli-remap")
    actual_hash = _pi_cli_hash("couch:cli-actual")
    doc = dm.build_transcript_session_document(
        session=TranscriptSession(
            session_id_hash=actual_hash,
            provider=PROVIDER,
            project=PROJECT,
            started_at="2026-01-01T00:00:00Z",
            ended_at="2026-01-01T00:05:00Z",
            source_locator_hash=_pi_cli_hash("/private/cli-remap.jsonl"),
            observed_at_start="2026-01-01T00:00:00Z",
            observed_at_end="2026-01-01T00:05:00Z",
        )
    )
    doc["_id"] = f"transcript_session:{plan_hash.split(':', 1)[1]}"
    base.put(doc)
    chunk = TranscriptChunk.from_text(
        chunk_id="c-cli-remap",
        session_id_hash=actual_hash,
        provider=PROVIDER,
        project=PROJECT,
        turn_start_index=1,
        turn_end_index=2,
        text=(
            f"session_id_hash: {actual_hash}\nturn_start_index: 1\n\n"
            "user: hello cli remap\n\nassistant: world cli remap"
        ),
        observed_at_start="2026-01-01T00:00:00Z",
        observed_at_end="2026-01-01T00:05:00Z",
    )
    base.put(dm.build_conversation_chunk_document(chunk=chunk))
    no_chunks_hash = _pi_cli_hash("codex:cli-no-chunks")
    base.put(
        dm.build_transcript_session_document(
            session=TranscriptSession(
                session_id_hash=no_chunks_hash,
                provider=PROVIDER,
                project=PROJECT,
                started_at="2026-01-01T00:00:00Z",
                ended_at="2026-01-01T00:05:00Z",
                source_locator_hash=_pi_cli_hash("/private/cli-no-chunks.jsonl"),
                observed_at_start="2026-01-01T00:00:00Z",
                observed_at_end="2026-01-01T00:05:00Z",
            )
        )
    )
    missing_hash = _pi_cli_hash("codex:cli-missing")
    return base, plan_hash, actual_hash, no_chunks_hash, missing_hash


def test_pi_resolve_plan_only_writes_targets_file_and_roundtrips(tmp_path, monkeypatch, capsys):
    base, plan_hash, actual_hash, no_chunks_hash, missing_hash = _seed_pi_cli_remapped_store()
    plan_hex = plan_hash.split(":", 1)[1]
    monkeypatch.setattr(couchdb_projection_cli, "_build_source_store", lambda **_kwargs: base)

    plan_file = tmp_path / "plan-rows.jsonl"
    plan_file.write_text(
        "\n".join(
            [
                json.dumps({"session_id_hash": plan_hash}),
                json.dumps({"session_id_hash": no_chunks_hash}),
                json.dumps({"session_id_hash": missing_hash}),
                "not-a-hash",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    targets_file = tmp_path / "resolved-targets.json"
    argv = [
        "--ledger",
        str(tmp_path / "ledger.sqlite3"),
        "--pi-couchdb",
        "--pi-resolve-plan-only",
        "--pi-plan-hashes-file",
        str(plan_file),
        "--pi-resolved-targets-file",
        str(targets_file),
    ]
    assert couchdb_projection_cli.main(argv) == 0
    out = capsys.readouterr().out
    payload = json.loads(out)
    assert payload["status"] == "ok"
    assert payload["dry_run"] is True
    assert payload["mutation_performed"] is False
    assert payload["raw_paths_printed"] is False
    resolution = payload["plan_resolution"]
    assert resolution["input_targets"] == 4
    assert resolution["resolved_targets"] == 1
    assert resolution["skipped_targets"] == 3
    assert resolution["remapped_identities"] == 1
    assert resolution["filtered_no_chunks"] == 1
    assert resolution["skip_reasons"] == {
        "conversation_chunks_missing": 1,
        "session_doc_missing": 1,
        "plan_hash_invalid": 1,
    }
    for sensitive in (plan_hash, actual_hash, plan_hex, str(plan_file), str(targets_file)):
        assert sensitive not in out

    import stat

    assert stat.S_IMODE(targets_file.stat().st_mode) == 0o600
    written = json.loads(targets_file.read_text(encoding="utf-8"))
    assert len(written["targets"]) == 1
    target = written["targets"][0]
    assert target["session_id_hash"] == actual_hash
    assert target["session_doc_id"] == f"transcript_session:{plan_hex}"
    assert target["identity_remapped"] is True
    assert target["job_args"] == [
        "--pi-session-hash",
        actual_hash,
        "--pi-session-doc-id",
        f"transcript_session:{plan_hex}",
    ]

    # Round-trip: the written targets file resolves back to the same single target,
    # proving session_doc_id takes precedence over the remapped session_id_hash.
    roundtrip_file = tmp_path / "resolved-targets-roundtrip.json"
    argv_roundtrip = [
        "--ledger",
        str(tmp_path / "ledger.sqlite3"),
        "--pi-couchdb",
        "--pi-resolve-plan-only",
        "--pi-plan-hashes-file",
        str(targets_file),
        "--pi-resolved-targets-file",
        str(roundtrip_file),
    ]
    assert couchdb_projection_cli.main(argv_roundtrip) == 0
    roundtrip_payload = json.loads(capsys.readouterr().out)
    assert roundtrip_payload["status"] == "ok"
    assert roundtrip_payload["plan_resolution"]["resolved_targets"] == 1
    roundtrip = json.loads(roundtrip_file.read_text(encoding="utf-8"))
    assert len(roundtrip["targets"]) == 1
    assert roundtrip["targets"][0]["session_id_hash"] == actual_hash
    assert roundtrip["targets"][0]["session_doc_id"] == f"transcript_session:{plan_hex}"
    assert roundtrip["targets"][0]["job_args"] == target["job_args"]


def test_pi_resolve_plan_only_no_work_when_all_rows_unresolvable(tmp_path, monkeypatch, capsys):
    base, _plan_hash, _actual, no_chunks_hash, missing_hash = _seed_pi_cli_remapped_store()
    monkeypatch.setattr(couchdb_projection_cli, "_build_source_store", lambda **_kwargs: base)

    plan_file = tmp_path / "plan-rows.jsonl"
    plan_file.write_text(
        "\n".join(
            [
                json.dumps({"session_id_hash": no_chunks_hash}),
                json.dumps({"session_id_hash": missing_hash}),
                "not-a-hash",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    targets_file = tmp_path / "resolved-targets.json"
    argv = [
        "--ledger",
        str(tmp_path / "ledger.sqlite3"),
        "--pi-couchdb",
        "--pi-resolve-plan-only",
        "--pi-plan-hashes-file",
        str(plan_file),
        "--pi-resolved-targets-file",
        str(targets_file),
    ]
    assert couchdb_projection_cli.main(argv) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["status"] == "no_work"
    assert payload["reason_code"] == "no_eligible_work"
    assert payload["plan_resolution"]["resolved_targets"] == 0
    assert payload["plan_resolution"]["skipped_targets"] == 3
    written = json.loads(targets_file.read_text(encoding="utf-8"))
    assert written["targets"] == []


class _TrackingCliStore:
    def __init__(self, inner: InMemoryCouchDBSourceStore) -> None:
        self._inner = inner
        self.range_calls: list[dict] = []

    def list_all_docs_range(self, **kwargs):
        self.range_calls.append(dict(kwargs))
        return self._inner.list_all_docs_range(**kwargs)

    def find_session_page(self, *_args, **_kwargs):
        raise AssertionError("find_session_page must not be called")

    def find_by_session(self, *_args, **_kwargs):
        raise AssertionError("find_by_session must not be called")

    def iter_by_type(self, *_args, **_kwargs):
        raise AssertionError("iter_by_type must not be called")

    def __getattr__(self, name):
        return getattr(self._inner, name)


def test_pi_session_doc_id_alldocs_allowlist_resolves_and_conflict_fails(tmp_path, monkeypatch, capsys):
    base, plan_hash, actual_hash, _no_chunks, _missing = _seed_pi_cli_remapped_store()
    plan_hex = plan_hash.split(":", 1)[1]
    tracking = _TrackingCliStore(base)
    monkeypatch.setattr(couchdb_projection_cli, "_build_source_store", lambda **_kwargs: tracking)

    argv = [
        "--ledger",
        str(tmp_path / "ledger.sqlite3"),
        "--pi-couchdb",
        "--pi-alldocs-enum",
        "--pi-session-hash",
        actual_hash,
        "--pi-session-doc-id",
        f"transcript_session:{plan_hex}",
        "--dry-run-select",
    ]
    assert couchdb_projection_cli.main(argv) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["status"] == "ok"
    assert payload["selection"]["eligible_sessions"] == 1

    # Conflicting duplicate --pi-session-doc-id mappings to the same actual hash fail closed.
    other_plan = _pi_cli_hash("plan:cli-remap-other")
    other_doc = dm.build_transcript_session_document(
        session=TranscriptSession(
            session_id_hash=actual_hash,
            provider=PROVIDER,
            project=PROJECT,
            started_at="2026-01-01T00:00:00Z",
            ended_at="2026-01-01T00:05:00Z",
            source_locator_hash=_pi_cli_hash("/private/cli-remap-other.jsonl"),
            observed_at_start="2026-01-01T00:00:00Z",
            observed_at_end="2026-01-01T00:05:00Z",
        )
    )
    other_doc["_id"] = f"transcript_session:{other_plan.split(':', 1)[1]}"
    base.put(other_doc)
    argv_conflict = [
        "--ledger",
        str(tmp_path / "ledger.sqlite3"),
        "--pi-couchdb",
        "--pi-alldocs-enum",
        "--pi-session-hash",
        actual_hash,
        "--pi-session-doc-id",
        f"transcript_session:{plan_hex}",
        "--pi-session-doc-id",
        f"transcript_session:{other_plan.split(':', 1)[1]}",
        "--dry-run-select",
    ]
    assert couchdb_projection_cli.main(argv_conflict) != 0
    err = capsys.readouterr().err
    assert "pi_alldocs_doc_mismatch" in err


def test_pi_owner_derives_from_run_id_unless_overridden(tmp_path, monkeypatch, capsys):
    from agent_knowledge.llm_brain_core.pi_compact import correction_cli, couchdb_backfill

    monkeypatch.setattr(
        couchdb_projection_cli,
        "_build_source_store",
        lambda **_kwargs: object(),
    )
    monkeypatch.setattr(
        correction_cli,
        "build_pi_runtime",
        lambda **_kwargs: (object(), object(), object()),
    )
    captured: dict[str, Any] = {}

    def _backfill(**kwargs):
        captured.update(kwargs)
        return {"status": "no_work"}

    monkeypatch.setattr(couchdb_backfill, "run_couchdb_pi_backfill", _backfill)

    argv = [
        "--ledger",
        str(tmp_path / "ledger.sqlite3"),
        "--pi-couchdb",
        "--run-id",
        "tranche-1-job-02",
    ]
    assert couchdb_projection_cli.main(argv) == 0
    assert captured["owner"] == f"{correction_cli.DEFAULT_OWNER}:tranche-1-job-02"

    captured.clear()
    argv_with_owner = [*argv, "--pi-owner", "custom-owner"]
    assert couchdb_projection_cli.main(argv_with_owner) == 0
    assert captured["owner"] == "custom-owner"


def test_pi_cli_flag_conflicts_exit_with_usage_error(tmp_path):
    ledger = str(tmp_path / "ledger.sqlite3")

    with pytest.raises(SystemExit) as excinfo:
        couchdb_projection_cli.main(
            [
                "--ledger",
                ledger,
                "--pi-couchdb",
                "--pi-resolved-targets-file",
                str(tmp_path / "targets.json"),
            ]
        )
    assert excinfo.value.code == 2

    with pytest.raises(SystemExit) as excinfo:
        couchdb_projection_cli.main(
            ["--ledger", ledger, "--pi-couchdb", "--pi-resolve-plan-only"]
        )
    assert excinfo.value.code == 2

    with pytest.raises(SystemExit) as excinfo:
        couchdb_projection_cli.main(
            [
                "--ledger",
                ledger,
                "--pi-couchdb",
                "--pi-plan-session-hash",
                dm.sha256_hash("plan:conflict"),
                "--pi-session-hash",
                dm.sha256_hash("couch:conflict"),
            ]
        )
    assert excinfo.value.code == 2

    with pytest.raises(SystemExit) as excinfo:
        couchdb_projection_cli.main(
            [
                "--ledger",
                ledger,
                "--pi-couchdb",
                "--pi-session-doc-id",
                "transcript_session:" + "a" * 64,
            ]
        )
    assert excinfo.value.code == 2


def _put_pi_cli_frontmatter_session(
    store: InMemoryCouchDBSourceStore,
    *,
    label: str,
    transcript_text: str,
) -> str:
    sid = _pi_cli_hash(f"codex:{label}")
    store.put(
        dm.build_transcript_session_document(
            session=TranscriptSession(
                session_id_hash=sid,
                provider=PROVIDER,
                project=PROJECT,
                started_at="2026-01-01T00:00:00Z",
                ended_at="2026-01-01T00:05:00Z",
                source_locator_hash=_pi_cli_hash(f"/private/{label}.jsonl"),
                observed_at_start="2026-01-01T00:00:00Z",
                observed_at_end="2026-01-01T00:05:00Z",
            )
        )
    )
    body = (
        "---\n"
        "schema_version: agent_knowledge_document.v2\n"
        "result_type: conversation_chunk\n"
        f"session_id_hash: {sid}\n"
        "turn_start_index: 1\n"
        "turn_end_index: 2\n"
        "part_index: 1\n"
        "part_count: 1\n"
        "provenance:\n"
        "  capture_request_id: cli-test\n"
        "---\n"
        "# Conversation Chunk\n\n"
        "## Transcript\n"
        f"{transcript_text}"
    )
    chunk = TranscriptChunk.from_text(
        chunk_id=f"chunk-{label}",
        session_id_hash=sid,
        provider=PROVIDER,
        project=PROJECT,
        turn_start_index=1,
        turn_end_index=2,
        text=body,
        observed_at_start="2026-01-01T00:00:00Z",
        observed_at_end="2026-01-01T00:05:00Z",
    )
    store.put(dm.build_conversation_chunk_document(chunk=chunk))
    return sid


def test_pi_resolve_plan_only_distinguishes_unparseable_frontmatter_chunks(
    tmp_path, monkeypatch, capsys
):
    base = InMemoryCouchDBSourceStore()
    valid_hash = _put_pi_cli_frontmatter_session(
        base,
        label="cli-rich-valid",
        transcript_text="user: cli rich hello\nassistant: cli rich answer\n",
    )
    unparseable_hash = _put_pi_cli_frontmatter_session(
        base,
        label="cli-rich-unparseable",
        transcript_text="plain prose without dialogue roles\n",
    )
    chunkless_hash = _pi_cli_hash("codex:cli-rich-chunkless")
    base.put(
        dm.build_transcript_session_document(
            session=TranscriptSession(
                session_id_hash=chunkless_hash,
                provider=PROVIDER,
                project=PROJECT,
                started_at="2026-01-01T00:00:00Z",
                ended_at="2026-01-01T00:05:00Z",
                source_locator_hash=_pi_cli_hash("/private/cli-rich-chunkless.jsonl"),
                observed_at_start="2026-01-01T00:00:00Z",
                observed_at_end="2026-01-01T00:05:00Z",
            )
        )
    )
    monkeypatch.setattr(couchdb_projection_cli, "_build_source_store", lambda **_kwargs: base)

    plan_file = tmp_path / "frontmatter-plan-rows.jsonl"
    plan_file.write_text(
        "\n".join(
            json.dumps({"session_id_hash": value})
            for value in (valid_hash, unparseable_hash, chunkless_hash)
        )
        + "\n",
        encoding="utf-8",
    )
    targets_file = tmp_path / "frontmatter-resolved-targets.json"
    argv = [
        "--ledger",
        str(tmp_path / "ledger.sqlite3"),
        "--pi-couchdb",
        "--pi-resolve-plan-only",
        "--pi-plan-hashes-file",
        str(plan_file),
        "--pi-resolved-targets-file",
        str(targets_file),
    ]

    assert couchdb_projection_cli.main(argv) == 0
    out = capsys.readouterr().out
    payload = json.loads(out)
    resolution = payload["plan_resolution"]
    assert resolution["resolved_targets"] == 1
    assert resolution["filtered_no_chunks"] == 1
    assert resolution["skip_reasons"] == {
        "conversation_chunks_missing": 1,
        "conversation_chunks_unparseable": 1,
    }
    for sensitive in (
        valid_hash,
        unparseable_hash,
        chunkless_hash,
        valid_hash.split(":", 1)[1],
        str(plan_file),
        str(targets_file),
    ):
        assert sensitive not in out


def _detail_selection():
    from agent_knowledge.llm_brain_core.pi_compact.couchdb_feed import (
        FeedCursor,
        FeedExclusion,
        FeedSelection,
    )

    session_hash = "sha256:" + "c" * 64
    cursor = FeedCursor.from_scan_position("neurons", session_hash)
    return FeedSelection(
        candidates=(),
        exclusions=(
            FeedExclusion(
                session_id_hash=session_hash,
                project="neurons",
                reason_code="role_structure_missing",
                detail_kind="feed_role_marker_missing",
            ),
        ),
        next_cursor=cursor,
        truncated=True,
        scanned_sessions=1012,
        excluded_sessions_total=1012,
        exclusion_reason_counts=(
            ("conversation_chunks_unparseable", 7),
            ("role_structure_missing", 1005),
        ),
        # Totals cover every processed session, far beyond the single
        # reported exclusion entry above (report-cap simulation).
        exclusion_detail_counts=(
            ("conversation_chunks_unparseable", "feed_zero_dialogue_records", 7),
            ("role_structure_missing", "feed_role_marker_missing", 1000),
            ("role_structure_missing", "feed_turn_header_missing", 5),
        ),
        scan_barrier=True,
        scan_barrier_reason_code="role_structure_missing",
    )


def test_pi_couchdb_dry_and_execute_report_exclusion_detail_counts_uncapped(monkeypatch):
    from agent_knowledge.llm_brain_core.pi_compact import couchdb_backfill

    selection = _detail_selection()
    monkeypatch.setattr(
        couchdb_backfill,
        "iter_eligible_session_candidates",
        lambda *args, **kwargs: selection,
    )
    expected_details = {
        "conversation_chunks_unparseable": {"feed_zero_dialogue_records": 7},
        "role_structure_missing": {
            "feed_role_marker_missing": 1000,
            "feed_turn_header_missing": 5,
        },
    }
    expected_reasons = {
        "conversation_chunks_unparseable": 7,
        "role_structure_missing": 1005,
    }

    dry = couchdb_backfill.run_couchdb_pi_backfill(
        source_store=object(), pg=None, store=None, client=None, dry_run_select=True
    )
    assert dry["status"] == "failed"
    assert dry["dry_run"] is True
    assert dry["selection"]["exclusion_detail_counts"] == expected_details
    assert dry["selection"]["exclusion_reasons"] == expected_reasons
    assert dry["selection"]["excluded_sessions"] == 1012
    assert dry["selection"]["exclusion_entries_reported"] == 1
    assert dry["selection"]["exclusions_truncated"] is True
    assert dry["selection"]["scan_barrier_reason_code"] == "role_structure_missing"
    assert dry["selection"]["next_cursor"] == selection.next_cursor.token()
    # Existing JSON contract keys preserved alongside the new field.
    for key in (
        "scanned_sessions",
        "eligible_sessions",
        "exclusion_classifications",
        "retry_later_sessions",
        "selection_digest",
    ):
        assert key in dry["selection"]
    assert dry["selection"]["exclusion_classifications"]["role_structure_missing"][
        "classification"
    ] == "repairable"

    executed = couchdb_backfill.run_couchdb_pi_backfill(
        source_store=object(), pg=None, store=None, client=None
    )
    assert executed["selection"]["exclusion_detail_counts"] == expected_details
    assert executed["selection"]["exclusion_reasons"] == expected_reasons
    assert executed["selection"]["excluded_sessions"] == 1012
    assert executed["selection"]["exclusion_entries_reported"] == 1
    assert executed["selection"]["exclusions_truncated"] is True
    assert executed["reason_code"] == "role_structure_missing"
    assert executed["scheduler"]["next_cursor"] == selection.next_cursor.token()


def test_pi_couchdb_dry_run_real_store_reports_parse_detail(tmp_path, monkeypatch, capsys):
    store = InMemoryCouchDBSourceStore()
    session_hash = _seed_session(store, raw_id="pi-detail-dry-run")
    chunk_doc = next(
        doc
        for doc in store._docs.values()
        if doc.get("doc_type") == dm.SourceDocType.CONVERSATION_CHUNK
        and doc.get("session_id_hash") == session_hash
    )
    # Legacy body without its session header: same verdict as before, now
    # subdivided. Recompute the content hash so hash verification passes.
    chunk_doc["body"] = "user asked about ontology projection; assistant answered"
    chunk_doc["content_hash"] = dm.sha256_hash(chunk_doc["body"])
    monkeypatch.setattr(
        couchdb_projection_cli,
        "_build_source_store",
        lambda **_kwargs: store,
    )

    argv = ["--ledger", str(tmp_path / "ledger.sqlite3"), "--pi-couchdb", "--dry-run-select"]
    assert couchdb_projection_cli.main(argv) == 1
    report = json.loads(capsys.readouterr().out)
    assert report["selection"]["scan_barrier_reason_code"] == "role_structure_missing"
    assert report["selection"]["exclusion_reasons"] == {"role_structure_missing": 1}
    assert report["selection"]["exclusion_detail_counts"] == {
        "role_structure_missing": {"feed_legacy_session_mismatch": 1}
    }
