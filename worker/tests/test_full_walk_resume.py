"""Resumable full-walk slices and bounded exhausted-session release.

A remote full walk rescans the whole corpus, so one pass can outrun the
selection budget. The walk must checkpoint the slice it reached and continue
there next cycle instead of failing the job and restarting from the head.
"""
from __future__ import annotations

import contextlib
import io
import os
from pathlib import Path
from types import SimpleNamespace

from agent_knowledge.couchdb_source import build_cli
from agent_knowledge.couchdb_source import document_model as dm
from agent_knowledge.couchdb_source.source_revision import (
    SourceRevisionCurrentnessLimitError,
    iter_active_source_hashes,
    iter_legacy_source_hashes,
)
from agent_knowledge.couchdb_source.source_store import InMemoryCouchDBSourceStore
from test_pending_state_sweep import _seed

PROJECT = "neurons"
PROVIDER = "claude"


def _hex(sid: str) -> str:
    return sid.split(":", 1)[1]


def _remote_store() -> InMemoryCouchDBSourceStore:
    store = InMemoryCouchDBSourceStore()
    # Slicing is the remote-corpus path; the flag only selects the walk shape
    # in this orchestration test (selection itself is stubbed).
    store.base_url = "http://couchdb.test"
    return store


def _cycle(
    store,
    checkpoint: Path,
    *,
    limit: int = 10,
    mode: str = "auto",
    embedding_profile: str = "",
    representation: str = "session_v1",
):
    with contextlib.redirect_stderr(io.StringIO()):
        return build_cli._select_sessions_for_cycle(
            store,
            limit=limit,
            project="",
            provider="",
            backend="postgres_pgvector",
            mode=mode,
            embedding_profile=embedding_profile,
            representation=representation,
        )


def _session(raw: str) -> dict:
    return {"session_id_hash": dm.build_session_id_hash(PROVIDER, raw)}


def test_remote_walk_budget_pause_checkpoints_slice_and_resumes(
    tmp_path: Path, monkeypatch
) -> None:
    store = _remote_store()
    start_seq = store.read_change_sequence()
    checkpoint = tmp_path / "selection.json"
    monkeypatch.setenv("SESSION_MEMORY_SELECTION_CHECKPOINT", str(checkpoint))
    chosen = _session("slice-work")
    calls: list[str] = []
    paused_once = False

    def fake_select(_store, *, limit, id_prefix="", **_kwargs):
        nonlocal paused_once
        calls.append(id_prefix)
        if not paused_once:
            paused_once = True
            raise build_cli.SelectionBudgetExceeded("selection budget exhausted")
        if id_prefix == "00":
            return [chosen]
        return []

    monkeypatch.setattr(
        build_cli, "_select_sessions_needing_projection", fake_select
    )

    assert _cycle(store, checkpoint) == []
    paused = build_cli._read_selection_checkpoint(str(checkpoint))
    assert paused.get("full_walk_in_progress") is True
    assert paused.get("full_walk_resume") == "00"
    assert paused.get("full_walk_start_seq") == start_seq
    assert paused.get("last_seq") == ""

    calls.clear()
    selected = _cycle(store, checkpoint)
    assert [row["session_id_hash"] for row in selected] == [chosen["session_id_hash"]]
    settled = build_cli._read_selection_checkpoint(str(checkpoint))
    assert settled.get("last_seq") == start_seq
    assert settled.get("full_walk_in_progress") is not True
    assert "full_walk_resume" not in settled
    assert "full_walk_start_seq" not in settled
    assert calls[-1] == "ff"


def test_remote_walk_cap_keeps_current_slice_for_the_next_cycle(
    tmp_path: Path, monkeypatch
) -> None:
    store = _remote_store()
    checkpoint = tmp_path / "selection.json"
    monkeypatch.setenv("SESSION_MEMORY_SELECTION_CHECKPOINT", str(checkpoint))
    chosen = _session("cap-work")
    calls: list[str] = []

    def fake_select(_store, *, limit, id_prefix="", **_kwargs):
        calls.append(id_prefix)
        return [chosen]

    monkeypatch.setattr(
        build_cli, "_select_sessions_needing_projection", fake_select
    )

    assert [row["session_id_hash"] for row in _cycle(store, checkpoint, limit=1)] == [
        chosen["session_id_hash"]
    ]
    state = build_cli._read_selection_checkpoint(str(checkpoint))
    # The slice may have been cut at the cap, so its cursor must not advance.
    assert state.get("full_walk_resume") == "00"
    assert state.get("full_walk_in_progress") is True
    assert state.get("last_seq") == ""
    assert calls == ["00"]


def test_remote_walk_budget_pause_after_a_complete_slice_keeps_selection(
    tmp_path: Path, monkeypatch
) -> None:
    store = _remote_store()
    checkpoint = tmp_path / "selection.json"
    monkeypatch.setenv("SESSION_MEMORY_SELECTION_CHECKPOINT", str(checkpoint))
    first = _session("done-slice")
    calls: list[str] = []

    def fake_select(_store, *, limit, id_prefix="", **_kwargs):
        calls.append(id_prefix)
        if id_prefix == "00":
            return [first]
        raise build_cli.SelectionBudgetExceeded("selection budget exhausted")

    monkeypatch.setattr(
        build_cli, "_select_sessions_needing_projection", fake_select
    )

    selected = _cycle(store, checkpoint)
    assert [row["session_id_hash"] for row in selected] == [first["session_id_hash"]]
    state = build_cli._read_selection_checkpoint(str(checkpoint))
    assert state.get("full_walk_resume") == "01"
    assert [sid for sid in build_cli._pending_session_ids(state)] == [
        first["session_id_hash"]
    ]


def test_select_sessions_needing_projection_respects_slice_prefix() -> None:
    store = InMemoryCouchDBSourceStore()
    sids = [_seed(store, f"scoped-{index}") for index in range(4)]
    target_prefix = _hex(sids[0])[:2]
    expected = {sid for sid in sids if _hex(sid)[:2] == target_prefix}

    selected = build_cli._select_sessions_needing_projection(
        store,
        limit=0,
        backend="postgres_pgvector",
        id_prefix=target_prefix,
    )

    assert {row["session_id_hash"] for row in selected} == expected


def test_iter_active_source_hashes_respects_id_prefix() -> None:
    store = InMemoryCouchDBSourceStore()
    sids = [_seed(store, f"prefix-{index}") for index in range(4)]
    target_prefix = _hex(sids[0])[:2]
    expected = {sid for sid in sids if _hex(sid)[:2] == target_prefix}

    hashes, invalid = iter_active_source_hashes(store, id_prefix=target_prefix)

    assert set(hashes) == expected
    assert invalid == set()


def test_iter_legacy_source_hashes_respects_session_id_prefix() -> None:
    store = InMemoryCouchDBSourceStore()
    sids = [_seed(store, f"legacy-prefix-{index}") for index in range(4)]
    target_prefix = _hex(sids[0])[:2]
    expected = {sid for sid in sids if _hex(sid)[:2] == target_prefix}

    hashes = iter_legacy_source_hashes(store, session_id_prefix=target_prefix)

    assert set(hashes) == expected


def test_recorded_source_hash_bounds_currentness_probe(monkeypatch) -> None:
    store = InMemoryCouchDBSourceStore()
    sid = dm.build_session_id_hash(PROVIDER, "bounded-probe")
    state_hash = "sha256:" + "c" * 64
    store.put(
        dm.build_projection_state_document(
            session_id_hash=sid,
            provider=PROVIDER,
            project=PROJECT,
            projection_status=dm.ProjectionStatus.FAILED,
            source_hash=state_hash,
        )
    )
    seen: list[int | None] = []

    def fake_resolve(*, session_id_hash, store, max_rows=None):
        del session_id_hash, store
        seen.append(max_rows)
        raise SourceRevisionCurrentnessLimitError(
            "bounded", reason_code="source_revision_row_limit_exceeded"
        )

    monkeypatch.setattr(
        "agent_knowledge.couchdb_source.source_revision.resolve_source_hash_for_currentness",
        fake_resolve,
    )

    assert build_cli._recorded_source_hash(store, sid, max_rows=17) == state_hash
    assert seen == [17]


def test_no_scan_cycle_preserves_the_walk_cursor(tmp_path: Path, monkeypatch) -> None:
    store = _remote_store()
    checkpoint = tmp_path / "selection.json"
    pending = _session("pending-fills-cap")
    build_cli._write_selection_checkpoint(
        str(checkpoint),
        "",
        pending_session_ids=[pending["session_id_hash"]],
        full_walk_in_progress=True,
        full_walk_resume="05",
        full_walk_start_seq="seq-42",
    )
    monkeypatch.setenv("SESSION_MEMORY_SELECTION_CHECKPOINT", str(checkpoint))
    monkeypatch.setattr(
        build_cli,
        "_resolve_pending_sessions",
        lambda *_args, **_kwargs: [pending],
    )

    def must_not_scan(*_args, **_kwargs):
        raise AssertionError("walk must not run when pending fills the cap")

    monkeypatch.setattr(
        build_cli, "_select_sessions_needing_projection", must_not_scan
    )

    assert _cycle(store, checkpoint, limit=1) == [pending]
    state = build_cli._read_selection_checkpoint(str(checkpoint))
    assert state.get("full_walk_resume") == "05"
    assert state.get("full_walk_start_seq") == "seq-42"
    assert state.get("full_walk_in_progress") is True


def test_config_mismatch_restarts_the_walk_cursor(tmp_path: Path, monkeypatch) -> None:
    store = _remote_store()
    _seed(store, "config-seq")
    checkpoint = tmp_path / "selection.json"
    build_cli._write_selection_checkpoint(
        str(checkpoint),
        "",
        full_walk_in_progress=True,
        full_walk_resume="80",
        full_walk_start_seq="seq-old",
        embedding_profile="old-profile",
    )
    monkeypatch.setenv("SESSION_MEMORY_SELECTION_CHECKPOINT", str(checkpoint))
    seen: list[str] = []

    def fake_select(_store, *, limit, id_prefix="", **_kwargs):
        seen.append(id_prefix)
        return []

    monkeypatch.setattr(
        build_cli, "_select_sessions_needing_projection", fake_select
    )

    _cycle(store, checkpoint, embedding_profile="new-profile")

    assert seen[0] == "00"
    state = build_cli._read_selection_checkpoint(str(checkpoint))
    assert state.get("last_seq") == store.read_change_sequence()
    assert "full_walk_resume" not in state


def test_resume_without_start_sequence_restarts_the_walk(
    tmp_path: Path, monkeypatch
) -> None:
    store = _remote_store()
    _seed(store, "resume-seq")
    checkpoint = tmp_path / "selection.json"
    build_cli._write_selection_checkpoint(
        str(checkpoint),
        "",
        full_walk_in_progress=True,
        full_walk_resume="80",
    )
    monkeypatch.setenv("SESSION_MEMORY_SELECTION_CHECKPOINT", str(checkpoint))
    seen: list[str] = []

    def fake_select(_store, *, limit, id_prefix="", **_kwargs):
        seen.append(id_prefix)
        return []

    monkeypatch.setattr(
        build_cli, "_select_sessions_needing_projection", fake_select
    )

    _cycle(store, checkpoint)

    assert seen[0] == "00"
    state = build_cli._read_selection_checkpoint(str(checkpoint))
    assert state.get("last_seq") == store.read_change_sequence()


def test_resume_reuses_the_original_start_sequence(
    tmp_path: Path, monkeypatch
) -> None:
    store = _remote_store()
    _seed(store, "original-seq")
    checkpoint = tmp_path / "selection.json"
    build_cli._write_selection_checkpoint(
        str(checkpoint),
        "",
        full_walk_in_progress=True,
        full_walk_resume="fe",
        full_walk_start_seq="seq-original",
    )
    monkeypatch.setenv("SESSION_MEMORY_SELECTION_CHECKPOINT", str(checkpoint))
    seen: list[str] = []

    def fake_select(_store, *, limit, id_prefix="", **_kwargs):
        seen.append(id_prefix)
        return []

    monkeypatch.setattr(
        build_cli, "_select_sessions_needing_projection", fake_select
    )

    _cycle(store, checkpoint)

    assert seen == ["fe", "ff"]
    state = build_cli._read_selection_checkpoint(str(checkpoint))
    assert state.get("last_seq") == "seq-original"


def test_exhausted_release_rotates_across_cycles(monkeypatch) -> None:
    identities = ["sha256:aa", "sha256:bb", "sha256:cc"]
    exhausted = {identity: "sha256:same" for identity in identities}
    attempts = {identity: 6 for identity in identities}
    probed: list[str] = []

    def fake_pointer(_store, identity):
        probed.append(identity)
        return True, "sha256:same"

    ticks = iter([0.0, 0.0, 100.0, 0.0, 0.0, 100.0, 0.0, 0.0, 100.0, 0.0, 0.0, 100.0])
    monkeypatch.setattr(build_cli, "_pointer_identity", fake_pointer)
    monkeypatch.setattr(
        build_cli, "time", SimpleNamespace(monotonic=lambda: next(ticks))
    )

    cursor = build_cli._release_changed_exhausted(
        object(), exhausted, attempts
    )
    assert cursor == "sha256:aa"
    cursor = build_cli._release_changed_exhausted(
        object(), exhausted, attempts, after=cursor
    )
    assert cursor == "sha256:bb"
    cursor = build_cli._release_changed_exhausted(
        object(), exhausted, attempts, after=cursor
    )
    assert cursor == "sha256:cc"
    cursor = build_cli._release_changed_exhausted(
        object(), exhausted, attempts, after=cursor
    )
    assert cursor == "sha256:aa"
    assert probed == [
        "sha256:aa",
        "sha256:bb",
        "sha256:cc",
        "sha256:aa",
    ]


def test_active_snapshot_selector_stays_bounded_to_the_slice() -> None:
    store = InMemoryCouchDBSourceStore()
    first = second = ""
    for index in range(8):
        candidate = dm.build_session_id_hash(PROVIDER, f"snapshot-{index}")
        if not first:
            first = candidate
        elif _hex(candidate)[:2] != _hex(first)[:2]:
            second = candidate
            break
    assert second
    store.put(
        {
            "_id": f"transcript_session:snapshot:{_hex(first)[-24:]}",
            "doc_type": dm.SourceDocType.TRANSCRIPT_SESSION,
            "session_id_hash": first,
        }
    )
    store.put(
        {
            "_id": f"transcript_session:snapshot:{_hex(second)[-24:]}",
            "doc_type": dm.SourceDocType.TRANSCRIPT_SESSION,
            "session_id_hash": second,
        }
    )

    rows = list(
        build_cli._iter_by_type(
            store,
            dm.SourceDocType.TRANSCRIPT_SESSION,
            fields=["_id", "session_id_hash"],
            selector=build_cli._active_snapshot_selector(
                dm.SourceDocType.TRANSCRIPT_SESSION, _hex(first)[:2]
            ),
        )
    )

    assert {row["session_id_hash"] for row in rows} == {first}
