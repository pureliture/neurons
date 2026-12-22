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

import pytest

from agent_knowledge.couchdb_source import build_cli
from agent_knowledge.couchdb_source import document_model as dm
from agent_knowledge.couchdb_source.source_revision import (
    SourceRevisionCurrentnessLimitError,
    iter_active_source_hashes,
    iter_legacy_source_hashes,
)
from agent_knowledge.couchdb_source.source_store import InMemoryCouchDBSourceStore
from agent_knowledge.session_memory.transcript_model import TranscriptChunk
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

    cursor, released, _capped = build_cli._release_changed_exhausted(
        object(), exhausted, attempts
    )
    assert (cursor, released) == ("sha256:aa", [])
    cursor, released, _capped = build_cli._release_changed_exhausted(
        object(), exhausted, attempts, after=cursor
    )
    assert (cursor, released) == ("sha256:bb", [])
    cursor, released, _capped = build_cli._release_changed_exhausted(
        object(), exhausted, attempts, after=cursor
    )
    assert (cursor, released) == ("sha256:cc", [])
    cursor, released, _capped = build_cli._release_changed_exhausted(
        object(), exhausted, attempts, after=cursor
    )
    assert (cursor, released) == ("sha256:aa", [])
    assert probed == [
        "sha256:aa",
        "sha256:bb",
        "sha256:cc",
        "sha256:aa",
    ]


def test_budget_check_between_slices_checkpoints_completed_slices(
    tmp_path: Path, monkeypatch
) -> None:
    store = _remote_store()
    checkpoint = tmp_path / "selection.json"
    monkeypatch.setenv("SESSION_MEMORY_SELECTION_CHECKPOINT", str(checkpoint))
    calls: list[str] = []

    def fake_select(_store, *, limit, id_prefix="", **_kwargs):
        calls.append(id_prefix)
        return []

    monkeypatch.setattr(
        build_cli, "_select_sessions_needing_projection", fake_select
    )
    checks = {"n": 0}

    def fake_check() -> None:
        checks["n"] += 1
        if checks["n"] > 2:
            raise build_cli.SelectionBudgetExceeded("budget")

    monkeypatch.setattr(build_cli, "_check_selection_budget", fake_check)

    _cycle(store, checkpoint)

    state = build_cli._read_selection_checkpoint(str(checkpoint))
    assert state.get("full_walk_resume") == "02"
    assert state.get("full_walk_in_progress") is True
    assert calls == ["00", "01"]


def test_budget_expiry_on_the_last_slice_keeps_it_pausable(
    tmp_path: Path, monkeypatch
) -> None:
    store = _remote_store()
    checkpoint = tmp_path / "selection.json"
    monkeypatch.setenv("SESSION_MEMORY_SELECTION_CHECKPOINT", str(checkpoint))
    slices: list[str] = []

    def fake_select(_store, *, limit, id_prefix="", **_kwargs):
        slices.append(id_prefix)
        return []

    monkeypatch.setattr(
        build_cli, "_select_sessions_needing_projection", fake_select
    )
    checks = {"n": 0}

    def fake_check() -> None:
        checks["n"] += 1
        # 256 slice-start checks, then the deadline passes exactly when the
        # last slice completed.
        if checks["n"] > 256:
            raise build_cli.SelectionBudgetExceeded("budget")

    monkeypatch.setattr(build_cli, "_check_selection_budget", fake_check)

    _cycle(store, checkpoint)

    state = build_cli._read_selection_checkpoint(str(checkpoint))
    assert slices[-1] == "ff"
    assert state.get("full_walk_resume") == "ff"
    assert state.get("full_walk_in_progress") is True
    assert state.get("last_seq") == ""


def test_skipped_release_probe_does_not_overwrite_the_recorded_hash(
    tmp_path: Path, monkeypatch
) -> None:
    store = _remote_store()
    checkpoint = tmp_path / "selection.json"
    identity = "sha256:" + "a" * 64
    recorded = "sha256:" + "b" * 64
    build_cli._write_selection_checkpoint(
        str(checkpoint),
        "",
        pending_attempts={identity: 6},
        exhausted_session_ids={identity: recorded},
    )
    monkeypatch.setenv("SESSION_MEMORY_SELECTION_CHECKPOINT", str(checkpoint))
    monkeypatch.setattr(build_cli, "_EXHAUSTED_RELEASE_BUDGET_SECONDS", 0.0)
    monkeypatch.setattr(build_cli, "_pointer_identity", lambda *_a, **_k: (True, ""))
    monkeypatch.setattr(
        build_cli, "_recorded_source_hash", lambda *_a, **_k: "sha256:" + "c" * 64
    )

    _cycle(store, checkpoint)

    state = build_cli._read_selection_checkpoint(str(checkpoint))
    assert state["exhausted_session_ids"][identity] == recorded
    assert state["pending_session_attempts"][identity] == 6


def test_postponed_exhausted_change_is_rescheduled(tmp_path: Path, monkeypatch) -> None:
    store = _remote_store()
    sid = _seed(store, "changed-while-exhausted")
    since = store.read_change_sequence()
    # A later, mappable change for the same session.
    store.put(
        dm.build_conversation_chunk_document(
            chunk=TranscriptChunk.from_text(
                chunk_id="chunk_01",
                session_id_hash=sid,
                provider=PROVIDER,
                project=PROJECT,
                turn_start_index=1,
                turn_end_index=1,
                text="later change",
            )
        )
    )
    checkpoint = tmp_path / "selection.json"
    build_cli._write_selection_checkpoint(
        str(checkpoint),
        since,
        exhausted_session_ids={sid: "sha256:" + "d" * 64},
        pending_attempts={sid: 6},
    )
    monkeypatch.setenv("SESSION_MEMORY_SELECTION_CHECKPOINT", str(checkpoint))
    # Simulate a rotation that did not reach this identity this cycle.
    monkeypatch.setattr(build_cli, "_EXHAUSTED_RELEASE_BUDGET_SECONDS", 0.0)

    _cycle(store, checkpoint)

    postponed = build_cli._read_selection_checkpoint(str(checkpoint))
    assert postponed.get("deferred_release_session_ids") == [sid]
    assert sid in postponed.get("exhausted_session_ids", {})

    _cycle(store, checkpoint)

    resumed = build_cli._read_selection_checkpoint(str(checkpoint))
    assert "deferred_release_session_ids" not in resumed
    assert sid not in resumed.get("exhausted_session_ids", {})
    assert sid in build_cli._pending_session_ids(resumed)


def test_snapshot_only_session_is_discovered_in_a_slice() -> None:
    store = InMemoryCouchDBSourceStore()
    store.base_url = "http://couchdb.test"  # exercise the bulk-hash path
    sid = _seed(store, "snapshot-only")
    canonical = dm.session_doc_id(sid)
    document = store.get(canonical)
    assert document is not None
    # Keep only a current/snapshot copy: its id sorts outside the hex range.
    store._docs.pop(canonical)
    snapshot = dict(document)
    snapshot["_id"] = f"transcript_session:snapshot:{_hex(sid)[-24:]}"
    snapshot.pop("_rev", None)
    store.put(snapshot)

    selected = build_cli._select_sessions_needing_projection(
        store,
        limit=0,
        backend="postgres_pgvector",
        id_prefix=_hex(sid)[:2],
    )

    assert [row["session_id_hash"] for row in selected] == [sid]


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


def test_pointer_discovery_finds_snapshot_session_with_unknown_id_shape(
    monkeypatch,
) -> None:
    store = InMemoryCouchDBSourceStore()
    store.base_url = "http://couchdb.test"
    sid = _seed(store, "detached-snapshot")
    canonical = dm.session_doc_id(sid)
    assert store.get(canonical) is not None
    # Keep only the active snapshot copy and blind the id-prefix snapshot scan:
    # discovery must come from the sliced active pointer.
    store._docs.pop(canonical)
    monkeypatch.setattr(
        build_cli,
        "_active_snapshot_selector",
        lambda *_args, **_kwargs: {"_id": {"$eq": "transcript_session:__absent__"}},
    )

    selected = build_cli._select_sessions_needing_projection(
        store,
        limit=0,
        backend="postgres_pgvector",
        id_prefix=_hex(sid)[:2],
    )

    assert [row["session_id_hash"] for row in selected] == [sid]


def test_release_cursor_is_checkpointed_and_resumed(
    tmp_path: Path, monkeypatch
) -> None:
    store = _remote_store()
    checkpoint = tmp_path / "selection.json"
    first = "sha256:" + "a" * 64
    second = "sha256:" + "b" * 64
    settled = "sha256:" + "e" * 64
    build_cli._write_selection_checkpoint(
        str(checkpoint),
        "",
        pending_attempts={first: 6, second: 6},
        exhausted_session_ids={first: settled, second: settled},
    )
    monkeypatch.setenv("SESSION_MEMORY_SELECTION_CHECKPOINT", str(checkpoint))
    monkeypatch.setattr(build_cli, "_EXHAUSTED_RELEASE_BUDGET_SECONDS", 0.001)
    clock = {"now": 0.0}
    monkeypatch.setattr(
        build_cli, "time", SimpleNamespace(monotonic=lambda: clock["now"])
    )
    probes: list[str] = []

    def slow_pointer(_store, identity):
        probes.append(identity)
        # Controlled clock: the next loop check is deterministically over
        # budget, with no sleep-based race before the probe.
        clock["now"] += 1.0
        return True, settled

    monkeypatch.setattr(build_cli, "_pointer_identity", slow_pointer)

    _cycle(store, checkpoint)
    state = build_cli._read_selection_checkpoint(str(checkpoint))
    assert probes == [first]
    assert state.get("exhausted_release_cursor") == first

    probes.clear()
    clock["now"] += 1.0
    _cycle(store, checkpoint)
    assert probes[0] == second


def test_config_mismatch_clears_cursor_when_pending_fills_the_cap(
    tmp_path: Path, monkeypatch
) -> None:
    store = _remote_store()
    checkpoint = tmp_path / "selection.json"
    pending = _session("pending-before-restart")
    build_cli._write_selection_checkpoint(
        str(checkpoint),
        "",
        pending_session_ids=[pending["session_id_hash"]],
        full_walk_in_progress=True,
        full_walk_resume="80",
        full_walk_start_seq="seq-old",
        embedding_profile="old-profile",
    )
    monkeypatch.setenv("SESSION_MEMORY_SELECTION_CHECKPOINT", str(checkpoint))
    resolved = [[pending]]
    monkeypatch.setattr(
        build_cli,
        "_resolve_pending_sessions",
        lambda *_a, **_k: resolved.pop(0) if resolved else [],
    )
    seen: list[str] = []

    def fake_select(_store, *, limit, id_prefix="", **_kwargs):
        seen.append(id_prefix)
        return []

    monkeypatch.setattr(
        build_cli, "_select_sessions_needing_projection", fake_select
    )

    _cycle(store, checkpoint, limit=1, embedding_profile="new-profile")
    state = build_cli._read_selection_checkpoint(str(checkpoint))
    assert state.get("embedding_profile") == "new-profile"
    assert "full_walk_resume" not in state
    assert "full_walk_start_seq" not in state

    _cycle(store, checkpoint, limit=1, embedding_profile="new-profile")
    assert seen[0] == "00"


def test_released_identity_is_rescheduled_next_cycle(
    tmp_path: Path, monkeypatch
) -> None:
    store = _remote_store()
    sid = _seed(store, "released-then-rescheduled")
    checkpoint = tmp_path / "selection.json"
    build_cli._write_selection_checkpoint(
        str(checkpoint),
        "",
        exhausted_session_ids={sid: "sha256:" + "0" * 64},
        pending_attempts={sid: 6},
    )
    monkeypatch.setenv("SESSION_MEMORY_SELECTION_CHECKPOINT", str(checkpoint))

    _cycle(store, checkpoint)
    state = build_cli._read_selection_checkpoint(str(checkpoint))
    assert sid not in state.get("exhausted_session_ids", {})
    assert state.get("deferred_release_session_ids") == [sid]

    _cycle(store, checkpoint)
    state = build_cli._read_selection_checkpoint(str(checkpoint))
    assert sid in build_cli._pending_session_ids(state)


def test_deferred_release_without_source_change_keeps_attempts(
    tmp_path: Path, monkeypatch
) -> None:
    store = _remote_store()
    checkpoint = tmp_path / "selection.json"
    identity = "sha256:" + "2" * 64
    recorded = "sha256:" + "3" * 64
    build_cli._write_selection_checkpoint(
        str(checkpoint),
        "",
        exhausted_session_ids={identity: recorded},
        pending_attempts={identity: 6},
        deferred_release_session_ids=[identity],
    )
    monkeypatch.setenv("SESSION_MEMORY_SELECTION_CHECKPOINT", str(checkpoint))
    monkeypatch.setattr(
        build_cli, "_pointer_identity", lambda *_a, **_k: (True, recorded)
    )

    _cycle(store, checkpoint)

    state = build_cli._read_selection_checkpoint(str(checkpoint))
    assert state["exhausted_session_ids"][identity] == recorded
    assert state["pending_session_attempts"][identity] == 6
    assert identity not in build_cli._pending_session_ids(state)


def test_deferred_verification_is_carried_over_when_out_of_time(
    tmp_path: Path, monkeypatch
) -> None:
    store = _remote_store()
    checkpoint = tmp_path / "selection.json"
    identity = "sha256:" + "4" * 64
    recorded = "sha256:" + "5" * 64
    build_cli._write_selection_checkpoint(
        str(checkpoint),
        "",
        exhausted_session_ids={identity: recorded},
        pending_attempts={identity: 6},
        deferred_release_session_ids=[identity],
    )
    monkeypatch.setenv("SESSION_MEMORY_SELECTION_CHECKPOINT", str(checkpoint))
    monkeypatch.setattr(build_cli, "_DEFERRED_RELEASE_BUDGET_SECONDS", 0.0)
    monkeypatch.setattr(build_cli, "_EXHAUSTED_RELEASE_BUDGET_SECONDS", 0.0)
    probed: list[str] = []
    monkeypatch.setattr(
        build_cli,
        "_pointer_identity",
        lambda _store, sid: (probed.append(sid), (True, ""))[1],
    )

    _cycle(store, checkpoint)

    assert probed == []
    state = build_cli._read_selection_checkpoint(str(checkpoint))
    assert state.get("deferred_release_session_ids") == [identity]


def test_pointer_discovery_isolates_lookup_errors(
    tmp_path: Path, monkeypatch
) -> None:
    store = _remote_store()
    sid = _seed(store, "lookup-error")
    store._docs.pop(dm.session_doc_id(sid))
    monkeypatch.setattr(
        build_cli,
        "_active_snapshot_selector",
        lambda *_args, **_kwargs: {"_id": {"$eq": "transcript_session:__absent__"}},
    )

    def boom(**_kwargs):
        raise RuntimeError("lookup failed")

    monkeypatch.setattr(store, "find_by_session", boom)

    assert (
        build_cli._select_sessions_needing_projection(
            store,
            limit=0,
            backend="postgres_pgvector",
            id_prefix=_hex(sid)[:2],
        )
        == []
    )


def test_capped_release_probe_retries_with_a_larger_cap(monkeypatch) -> None:
    identity = "sha256:" + "9" * 64
    recorded = "sha256:" + "a" * 64
    exhausted = {identity: recorded}
    attempts = {identity: 6}
    calls: list[int | None] = []

    def fake_hash(_store, _sid, *, max_rows=None, deadline=None, report_capped=False):
        calls.append(max_rows)
        return "sha256:" + "b" * 64, len(calls) == 1

    monkeypatch.setattr(build_cli, "_recorded_source_hash", fake_hash)
    monkeypatch.setattr(build_cli, "_pointer_identity", lambda *_a, **_k: (True, ""))

    _cursor, released, _capped = build_cli._release_changed_exhausted(
        object(), exhausted, attempts, remaining_seconds=1000
    )

    assert calls == [
        build_cli._EXHAUSTED_RELEASE_MAX_ROWS,
        build_cli._CAPPED_RELEASE_RETRY_MAX_ROWS,
    ]
    assert released == [identity]


def test_capped_release_probe_keeps_suppression_without_budget(
    monkeypatch,
) -> None:
    identity = "sha256:" + "c" * 64
    exhausted = {identity: "sha256:" + "d" * 64}
    attempts = {identity: 6}
    calls: list[int | None] = []

    def fake_hash(_store, _sid, *, max_rows=None, deadline=None, report_capped=False):
        calls.append(max_rows)
        return "sha256:" + "e" * 64, True

    monkeypatch.setattr(build_cli, "_recorded_source_hash", fake_hash)
    monkeypatch.setattr(build_cli, "_pointer_identity", lambda *_a, **_k: (True, ""))

    cursor, released, _capped = build_cli._release_changed_exhausted(
        object(), exhausted, attempts, remaining_seconds=0
    )

    assert calls == [build_cli._EXHAUSTED_RELEASE_MAX_ROWS]
    assert released == []
    assert cursor == identity
    assert identity in exhausted


def test_capped_deferred_probe_keeps_attempts(tmp_path: Path, monkeypatch) -> None:
    store = _remote_store()
    checkpoint = tmp_path / "selection.json"
    identity = "sha256:" + "f" * 64
    recorded = "sha256:" + "1" * 64
    build_cli._write_selection_checkpoint(
        str(checkpoint),
        "",
        exhausted_session_ids={identity: recorded},
        pending_attempts={identity: 6},
        deferred_release_session_ids=[identity],
    )
    monkeypatch.setenv("SESSION_MEMORY_SELECTION_CHECKPOINT", str(checkpoint))
    monkeypatch.setattr(build_cli, "_pointer_identity", lambda *_a, **_k: (True, ""))
    monkeypatch.setattr(
        build_cli,
        "_recorded_source_hash",
        lambda *_a, **_k: ("sha256:" + "2" * 64, True),
    )

    _cycle(store, checkpoint)

    state = build_cli._read_selection_checkpoint(str(checkpoint))
    assert state["exhausted_session_ids"][identity] == recorded
    assert state["pending_session_attempts"][identity] == 6
    assert state.get("deferred_release_session_ids") == [identity]
    assert identity not in build_cli._pending_session_ids(state)


def test_large_release_retry_rotates_with_its_own_cursor(monkeypatch) -> None:
    first = "sha256:" + "a" * 64
    second = "sha256:" + "b" * 64
    exhausted = {first: "sha256:" + "c" * 64, second: "sha256:" + "c" * 64}
    attempts = {first: 6, second: 6}
    calls: list[tuple[str, int | None, float | None]] = []

    def fake_hash(_store, sid, *, max_rows=None, deadline=None, report_capped=False):
        calls.append((sid, max_rows, deadline))
        return "sha256:" + "d" * 64, True

    monkeypatch.setattr(build_cli, "_recorded_source_hash", fake_hash)
    monkeypatch.setattr(build_cli, "_pointer_identity", lambda *_a, **_k: (True, ""))

    _cursor, _released, capped = build_cli._release_changed_exhausted(
        object(), exhausted, attempts, capped_after=second, remaining_seconds=1000
    )
    assert capped == first
    large = [call for call in calls if call[1] == build_cli._CAPPED_RELEASE_RETRY_MAX_ROWS]
    assert [call[0] for call in large] == [first]
    assert large[0][2] is not None

    calls.clear()
    _cursor, _released, capped = build_cli._release_changed_exhausted(
        object(), exhausted, attempts, capped_after=first, remaining_seconds=1000
    )
    assert capped == second
    large = [call for call in calls if call[1] == build_cli._CAPPED_RELEASE_RETRY_MAX_ROWS]
    assert [call[0] for call in large] == [second]


def test_deferred_queue_rotates_across_cycles(tmp_path: Path, monkeypatch) -> None:
    store = _remote_store()
    checkpoint = tmp_path / "selection.json"
    first = "sha256:" + "1" * 64
    second = "sha256:" + "2" * 64
    recorded = "sha256:" + "3" * 64
    build_cli._write_selection_checkpoint(
        str(checkpoint),
        "",
        exhausted_session_ids={first: recorded, second: recorded},
        pending_attempts={first: 6, second: 6},
        deferred_release_session_ids=[first, second],
    )
    monkeypatch.setenv("SESSION_MEMORY_SELECTION_CHECKPOINT", str(checkpoint))
    monkeypatch.setattr(build_cli, "_DEFERRED_RELEASE_BUDGET_SECONDS", 0.001)
    monkeypatch.setattr(build_cli, "_EXHAUSTED_RELEASE_BUDGET_SECONDS", 0.0)
    clock = {"now": 0.0}
    monkeypatch.setattr(
        build_cli, "time", SimpleNamespace(monotonic=lambda: clock["now"])
    )

    def blocked_pointer(_store, identity):
        clock["now"] += 1.0
        return False, ""

    monkeypatch.setattr(build_cli, "_pointer_identity", blocked_pointer)

    _cycle(store, checkpoint)

    state = build_cli._read_selection_checkpoint(str(checkpoint))
    # The tail the budget did not reach goes first next cycle.
    assert state.get("deferred_release_session_ids") == [second, first]


def test_explicit_row_cap_is_the_effective_limit() -> None:
    from agent_knowledge.couchdb_source.source_revision import (
        SourceRevisionCurrentnessLimitError,
        _consume_currentness_row,
    )

    # Above the default guard, an explicit cap is honored.
    _consume_currentness_row({"rows": 9000, "compact_bytes": 0, "max_rows": 100_000})

    try:
        _consume_currentness_row({"rows": 9000, "compact_bytes": 0})
    except SourceRevisionCurrentnessLimitError:
        pass
    else:  # pragma: no cover - the default guard must still apply
        raise AssertionError("default guard did not apply")


def test_split_family_probe_batches_part_reads() -> None:
    import hashlib

    from agent_knowledge.session_chunk_storage import derived_chunk_id

    chunk_id = "session_chunk:root"
    session_id_hash = "sha256:" + "a" * 64
    bodies = ["part-one", "part-two", "part-three"]
    rows = {
        derived_chunk_id(chunk_id, index): SimpleNamespace(
            session_id_hash=session_id_hash,
            project=PROJECT,
            provider=PROVIDER,
            embedding_state="ready",
            content_markdown=body,
            content_hash="sha256:" + hashlib.sha256(body.encode("utf-8")).hexdigest(),
        )
        for index, body in enumerate(bodies)
    }
    combined = "sha256:" + hashlib.sha256("".join(bodies).encode("utf-8")).hexdigest()

    class BulkStore:
        def __init__(self) -> None:
            self.bulk_calls = 0
            self.single_calls = 0

        def get_chunk(self, chunk_id: str):
            self.single_calls += 1
            return None

        def get_chunks_by_ids(self, chunk_ids):
            self.bulk_calls += 1
            return {cid: rows[cid] for cid in chunk_ids if cid in rows}

    store = BulkStore()
    assert build_cli._ready_chunk_or_split_family_matches(
        store,
        chunk_id=chunk_id,
        content_hash=combined,
        session_id_hash=session_id_hash,
        project=PROJECT,
        provider=PROVIDER,
    )
    # One batched read instead of one PG round trip per part.
    assert store.bulk_calls == 1
    assert store.single_calls == 1  # the root probe only


def test_split_family_probe_honours_budget_between_batches(monkeypatch) -> None:
    ticks = iter([0.0, 1.0, 2.0])
    monkeypatch.setattr(
        build_cli,
        "_selection_budget",
        build_cli._SelectionBudget(1.5, monotonic=lambda: next(ticks, 10_000.0)),
    )
    calls = {"n": 0}

    class Store:
        def get_chunk(self, chunk_id: str):
            return None

        def get_chunks_by_ids(self, chunk_ids):
            calls["n"] += 1
            return {cid: SimpleNamespace() for cid in chunk_ids}

    with pytest.raises(build_cli.SelectionBudgetExceeded):
        build_cli._ready_chunk_or_split_family_matches(
            Store(),
            chunk_id="session_chunk:root",
            content_hash="sha256:" + "b" * 64,
            session_id_hash="sha256:" + "a" * 64,
            project=PROJECT,
            provider=PROVIDER,
        )
    assert calls["n"] == 1


def test_ready_row_probe_does_not_swallow_a_budget_stop() -> None:
    def lookup(**_kwargs) -> bool:
        raise build_cli.SelectionBudgetExceeded("budget")

    with pytest.raises(build_cli.SelectionBudgetExceeded):
        build_cli._pg_ready_row_missing(
            {"active_content_hash": "sha256:" + "b" * 64},
            session_id_hash="sha256:" + "a" * 64,
            project=PROJECT,
            provider=PROVIDER,
            ready_content_lookup=lookup,
        )


def _walk_resume(state: dict) -> str:
    return str(state.get("full_walk_sub_resume") or state.get("full_walk_resume") or "")


def test_deep_resume_prefix_stays_readable_by_older_builds(
    tmp_path: Path, monkeypatch
) -> None:
    checkpoint = tmp_path / "selection.json"
    monkeypatch.setenv("SESSION_MEMORY_SELECTION_CHECKPOINT", str(checkpoint))
    build_cli._write_selection_checkpoint(
        str(checkpoint),
        "",
        full_walk_in_progress=True,
        full_walk_resume="0400",
        full_walk_start_seq="seq",
    )

    state = build_cli._read_selection_checkpoint(str(checkpoint))
    # Older builds only know full_walk_resume and must not see a prefix that
    # their one-byte successor reads as "walk finished".
    assert state.get("full_walk_resume") == "04"
    assert state.get("full_walk_sub_resume") == "0400"
    assert _walk_resume(state) == "0400"


def test_walk_resumes_at_the_split_prefix(tmp_path: Path, monkeypatch) -> None:
    store = _remote_store()
    checkpoint = tmp_path / "selection.json"
    monkeypatch.setenv("SESSION_MEMORY_SELECTION_CHECKPOINT", str(checkpoint))
    build_cli._write_selection_checkpoint(
        str(checkpoint),
        "seq",
        full_walk_in_progress=True,
        full_walk_resume="0400",
        full_walk_start_seq="seq-0",
    )
    calls: list[str] = []

    def fake_select(_store, *, limit, id_prefix="", **_kwargs):
        calls.append(id_prefix)
        return []

    monkeypatch.setattr(
        build_cli, "_select_sessions_needing_projection", fake_select
    )

    _cycle(store, checkpoint)

    assert calls[0] == "0400"


def test_completed_slice_resets_the_stall_before_the_next_pause(
    tmp_path: Path, monkeypatch
) -> None:
    store = _remote_store()
    checkpoint = tmp_path / "selection.json"
    monkeypatch.setenv("SESSION_MEMORY_SELECTION_CHECKPOINT", str(checkpoint))

    stops = {"00": 1}

    def fake_select(_store, *, limit, id_prefix="", **_kwargs):
        if id_prefix == "01" or stops.get(id_prefix):
            if stops.get(id_prefix):
                stops[id_prefix] -= 1
            raise build_cli.SelectionBudgetExceeded("selection budget exhausted")
        return []

    monkeypatch.setattr(
        build_cli, "_select_sessions_needing_projection", fake_select
    )

    _cycle(store, checkpoint)
    assert _walk_resume(build_cli._read_selection_checkpoint(str(checkpoint))) == "00"

    # Slice 00 completes and the cursor advances; the stop in 01 is the first
    # one for that slice, so it must not inherit 00's stall count and split 01.
    _cycle(store, checkpoint)
    state = build_cli._read_selection_checkpoint(str(checkpoint))
    assert _walk_resume(state) == "01"
    assert state.get("full_walk_stall") == 1

    # A second stop on the same unfinished slice does split it.
    _cycle(store, checkpoint)
    assert _walk_resume(build_cli._read_selection_checkpoint(str(checkpoint))) == "0100"


def test_next_walk_slice_rejoins_parent_after_split() -> None:
    assert build_cli._next_walk_slice("00") == "01"
    assert build_cli._next_walk_slice("0c00") == "0c01"
    assert build_cli._next_walk_slice("0cff") == "0d"
    assert build_cli._next_walk_slice("ff") == ""
    assert build_cli._next_walk_slice("ffff") == ""


def test_repeated_budget_pause_splits_the_stalled_slice(
    tmp_path: Path, monkeypatch
) -> None:
    store = _remote_store()
    checkpoint = tmp_path / "selection.json"
    monkeypatch.setenv("SESSION_MEMORY_SELECTION_CHECKPOINT", str(checkpoint))

    def fake_select(_store, *, limit, id_prefix="", **_kwargs):
        if id_prefix == "00":
            raise build_cli.SelectionBudgetExceeded("selection budget exhausted")
        return []

    monkeypatch.setattr(
        build_cli, "_select_sessions_needing_projection", fake_select
    )

    _cycle(store, checkpoint)
    first = build_cli._read_selection_checkpoint(str(checkpoint))
    assert _walk_resume(first) == "00"
    assert first.get("full_walk_stall") == 1

    _cycle(store, checkpoint)
    split = build_cli._read_selection_checkpoint(str(checkpoint))
    assert _walk_resume(split) == "0000"
    # The top-level field stays readable by older builds.
    assert split.get("full_walk_resume") == "00"
    assert "full_walk_stall" not in split

    # The split range is scanned like any other slice and the walk completes.
    _cycle(store, checkpoint)
    done = build_cli._read_selection_checkpoint(str(checkpoint))
    assert done.get("full_walk_in_progress") is not True
    assert done.get("last_seq")


def test_post_projection_persist_keeps_the_walk_stall(
    tmp_path: Path, monkeypatch
) -> None:
    checkpoint = tmp_path / "selection.json"
    monkeypatch.setenv("SESSION_MEMORY_SELECTION_CHECKPOINT", str(checkpoint))
    build_cli._write_selection_checkpoint(
        str(checkpoint),
        "",
        full_walk_in_progress=True,
        full_walk_resume="0c00",
        full_walk_start_seq="seq",
        full_walk_stall=1,
    )

    build_cli._persist_post_projection_pending([])

    state = build_cli._read_selection_checkpoint(str(checkpoint))
    assert _walk_resume(state) == "0c00"
    assert state.get("full_walk_resume") == "0c"
    assert state.get("full_walk_stall") == 1
