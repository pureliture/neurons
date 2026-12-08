from __future__ import annotations

import hashlib
import json
import re

import pytest

from agent_knowledge.session_memory.candidate_intake_cli import (
    CandidateIntakeConfigError,
    CandidateIntakeReport,
    CandidateIntakeSettings,
    _single_project_exit_code,
    already_processed,

    checkpoint_source_hash,
    load_checkpoint,
    main,
    project_exclusion_reason,
    record_processed,
    resolve_project_allowlist,
    run_candidate_intake,
    save_checkpoint,
    select_discovery_projects,
)


PROJECT = "neurons"


def _hash(tag: int) -> str:
    """A valid 71-char sha256 hash for fixture chunk identities."""
    return "sha256:" + hashlib.sha256(str(tag).encode()).hexdigest()


def default_chunk_hash() -> str:
    """The hash of the default fixture chunk."""
    return _hash(0)


def _chunk(content_hash: str = _hash(0)) -> dict:
    return {
        "content": "The team decided to keep PostgreSQL as the authority store.",
        "content_hash": content_hash,
        "metadata": {
            "knowledge_id": "session-1",
            "project": PROJECT,
            "provider": "codex",
            "redaction_version": "v2",
        },
    }


def _completion(messages):
    keys = re.findall(r"SOURCE_KEY: ([^\s]+)", messages[-1]["content"])
    return json.dumps([{"source_key": key, "candidate": _decision()} for key in keys])


class CountingCompletion:
    def __init__(self):
        self.calls = 0

    def __call__(self, messages):
        self.calls += 1
        return _completion(messages)


def _decision() -> dict:
    return {
        "card_type": "decision",
        "title": "Authority store",
        "statement": "PostgreSQL is the authority store.",
        "typed_payload": {
            "decision": "Use PostgreSQL",
            "rationale": "One authority store",
            "alternatives": [],
            "consequence": "Graph stays derived",
            "authority_ref": "design-note",
        },
    }


class RecordingSteward:
    def __init__(self):
        self.calls = []

    def candidate_create(self, **kwargs):
        self.calls.append(kwargs)
        return {
            "schema_version": "brain_steward_proposal.v1",
            "accepted": False,
            "authoritative_memory_changed": False,
            "proposal": {"memory_id": "mem_steward_test"},
        }


def _settings(**overrides):
    base = {"project": PROJECT, "batch_candidates": 5}
    base.update(overrides)
    return CandidateIntakeSettings(**base)


# --------------------------------------------------------------- settings gate


def test_empty_project_is_rejected_fail_closed():
    with pytest.raises(CandidateIntakeConfigError, match="project"):
        CandidateIntakeSettings(project="")


def test_unbounded_batch_is_rejected():
    with pytest.raises(CandidateIntakeConfigError, match="batch_candidates"):
        _settings(batch_candidates=0)
    with pytest.raises(CandidateIntakeConfigError, match="batch_candidates"):
        _settings(batch_candidates=101)


# ------------------------------------------------- no model call, no write by default


def test_disabled_run_makes_no_model_call_and_no_write():
    calls = {"model": 0, "write": 0}

    def completion(messages):
        calls["model"] += 1
        return _completion(messages)

    steward = RecordingSteward()
    original = steward.candidate_create

    def counted(**kwargs):
        calls["write"] += 1
        return original(**kwargs)

    steward.candidate_create = counted
    report, _state = run_candidate_intake(
        settings=_settings(enable_proposals=False),
        chunks=[_chunk()],
        completion_fn=completion,
        steward=steward,
    )

    assert report.status == "disabled"
    assert calls["model"] == 0
    assert calls["write"] == 0
    assert report.enabled is False


def test_dry_run_makes_no_model_call_and_no_write():
    calls = {"model": 0}

    def completion(messages):
        calls["model"] += 1
        return _completion(messages)

    steward = RecordingSteward()
    report, _state = run_candidate_intake(
        settings=_settings(enable_proposals=True),
        chunks=[_chunk()],
        completion_fn=completion,
        steward=steward,
        dry_run=True,
    )

    assert report.status == "dry_run"
    assert calls["model"] == 0
    assert steward.calls == []


# ---------------------------------------------------------- enabled proposal write


def test_enabled_run_writes_review_queue_proposals_only():
    steward = RecordingSteward()
    report, _state = run_candidate_intake(
        settings=_settings(enable_proposals=True),
        chunks=[_chunk()],
        completion_fn=_completion,
        steward=steward,
    )

    assert report.status == "completed"
    assert report.proposed_count == 1
    assert len(steward.calls) == 1
    call = steward.calls[0]
    assert call["mark_needs_review"] is True
    assert call["proposer"] == "candidate-intake"
    assert call["source_span"]["project"] == PROJECT
    assert call["source_span"]["brain_id"] == f"/project/{PROJECT}"
    assert call["source_span"]["content_hash"] == default_chunk_hash()


def test_miner_failure_is_skipped_and_never_counted_as_projection_complete():
    def broken(_messages):
        return "not json at all"

    steward = RecordingSteward()
    report, state = run_candidate_intake(
        settings=_settings(enable_proposals=True),
        chunks=[_chunk()],
        completion_fn=broken,
        steward=steward,
    )

    assert report.status == "mining_failed"
    assert report.proposed_count == 0
    assert steward.calls == []
    # Assert the actual failed source, not a different project-hash key.
    assert already_processed(state, project=PROJECT, source_hash=default_chunk_hash()) is False


# ------------------------------------------------------------- checkpoint repeat state


def test_checkpoint_roundtrip_is_atomic_and_repeat_safe(tmp_path):
    path = tmp_path / "nested" / "checkpoint.json"
    checkpoint = {"version": 1, "projects": {}}
    source_hash = checkpoint_source_hash(PROJECT)
    record_processed(
        checkpoint, project=PROJECT, source_hash=source_hash, watermark="wm"
    )
    save_checkpoint(str(path), checkpoint)

    reloaded = load_checkpoint(str(path))
    assert already_processed(reloaded, project=PROJECT, source_hash=source_hash) is True
    assert already_processed(reloaded, project="other", source_hash=source_hash) is False
    assert not (tmp_path / "nested" / "checkpoint.json.tmp").exists()


def test_checkpoint_keeps_many_revisions_of_one_project(tmp_path):
    """One project has many revisions; none of them may silently vanish."""
    path = tmp_path / "checkpoint.json"
    checkpoint = {"version": 1, "projects": {}}
    revisions = [checkpoint_source_hash(f"{PROJECT}-{index}") for index in range(5)]
    for revision in revisions:
        record_processed(checkpoint, project=PROJECT, source_hash=revision, watermark="wm")
    save_checkpoint(str(path), checkpoint)

    reloaded = load_checkpoint(str(path))
    for revision in revisions:
        assert already_processed(reloaded, project=PROJECT, source_hash=revision) is True


def test_legacy_single_hash_checkpoint_is_still_readable(tmp_path):
    path = tmp_path / "legacy.json"
    source_hash = checkpoint_source_hash(PROJECT)
    path.write_text(
        json.dumps({"version": 1, "projects": {PROJECT: {"source_hash": source_hash}}}),
        encoding="utf-8",
    )

    reloaded = load_checkpoint(str(path))
    assert already_processed(reloaded, project=PROJECT, source_hash=source_hash) is True


def test_missing_checkpoint_file_is_an_empty_checkpoint(tmp_path):
    assert load_checkpoint(str(tmp_path / "absent.json")) == {"version": 1, "projects": {}}


def test_corrupt_checkpoint_fails_closed_without_losing_history(tmp_path):
    path = tmp_path / "checkpoint.json"
    path.write_text("{not json", encoding="utf-8")
    with pytest.raises(CandidateIntakeConfigError, match="checkpoint"):
        load_checkpoint(str(path))


def test_second_run_after_a_completed_revision_skips_duplicates():
    steward = RecordingSteward()
    settings = _settings(enable_proposals=True)
    report, state = run_candidate_intake(
        settings=settings,
        chunks=[_chunk()],
        completion_fn=_completion,
        steward=steward,
        checkpoint={},
    )
    assert report.proposed_count == 1

    steward_again = RecordingSteward()
    repeat, _state = run_candidate_intake(
        settings=settings,
        chunks=[_chunk()],
        completion_fn=_completion,
        steward=steward_again,
        checkpoint=state,
    )
    assert repeat.duplicate_count == 1
    assert steward_again.calls == []


def test_empty_source_is_reported_not_completed():
    steward = RecordingSteward()
    report, _state = run_candidate_intake(
        settings=_settings(enable_proposals=True),
        chunks=[],
        completion_fn=_completion,
        steward=steward,
    )
    assert report.status == "no_source"
    assert steward.calls == []


@pytest.mark.parametrize(
    ("status", "expected"),
    [("completed", 0), ("no_source", 0), ("failed", 1), ("partial_failure", 1)],
)
def test_single_project_exit_code_treats_no_source_as_success(status, expected):
    """A scheduled run must not fail forever on a project with no source."""

    assert _single_project_exit_code(status) == expected


# ------------------------------------------------------------------- CLI boundary


def test_cli_dry_run_writes_nothing_and_reports_dry_run(capsys):
    code = main(["--project", PROJECT, "--mode", "dry-run"])
    payload = json.loads(capsys.readouterr().out)
    assert code == 0
    assert payload["status"] == "dry_run"
    assert payload["proposal_only"] is True
    assert payload["authoritative_memory_changed"] is False


def test_cli_once_without_source_fails_closed(capsys):
    code = main(["--project", PROJECT, "--mode", "once"])
    payload = json.loads(capsys.readouterr().out)
    assert code == 2
    assert payload["error_code"] == "invalid_source"
    assert "--source-json" in payload["message"]


def test_cli_continuous_is_not_enabled_without_an_explicit_gate(capsys):
    code = main(["--project", PROJECT, "--mode", "continuous"])
    payload = json.loads(capsys.readouterr().out)
    assert code == 2
    assert payload["error_code"] == "continuous_mode_not_enabled"


def test_cli_once_without_enable_writes_no_proposals(tmp_path, capsys):
    source = tmp_path / "chunks.json"
    source.write_text(json.dumps([_chunk()]), encoding="utf-8")
    code = main(["--project", PROJECT, "--mode", "once", "--source-json", str(source)])
    payload = json.loads(capsys.readouterr().out)
    assert code == 0
    assert payload["status"] == "disabled"
    assert payload["proposed_count"] == 0


# ----------------------------------------------------------- batching and cost shape


def test_enabled_run_batches_chunks_into_fewer_model_calls():
    completion = CountingCompletion()
    steward = RecordingSteward()
    report, _state = run_candidate_intake(
        settings=_settings(enable_proposals=True, batch_candidates=5),
        chunks=[_chunk(_hash(i)) for i in range(3)],
        completion_fn=completion,
        steward=steward,
    )

    # Three chunks in one batch cost one model call, not three.
    assert completion.calls == 1
    assert report.proposed_count >= 1


def test_twenty_chunks_cost_four_model_calls():
    completion = CountingCompletion()
    steward = RecordingSteward()
    report, _state = run_candidate_intake(
        settings=_settings(enable_proposals=True, batch_candidates=5),
        chunks=[_chunk(_hash(i)) for i in range(20)],
        completion_fn=completion,
        steward=steward,
    )

    assert completion.calls == 4
    assert report.examined_chunks == 20


def test_every_distinct_chunk_is_processed_not_dropped_by_a_project_key():
    """Three different chunks in one project must yield three proposals."""
    steward = RecordingSteward()
    report, _state = run_candidate_intake(
        settings=_settings(enable_proposals=True, batch_candidates=5),
        chunks=[_chunk(_hash(i)) for i in range(3)],
        completion_fn=CountingCompletion(),
        steward=steward,
    )

    assert len(steward.calls) == 3
    assert report.duplicate_count == 0
    hashes = {call["source_span"]["content_hash"] for call in steward.calls}
    assert len(hashes) == 3


def test_revision_within_the_same_project_is_processed_once():
    """A repeated revision is skipped; a new revision is not."""
    steward = RecordingSteward()
    settings = _settings(enable_proposals=True, batch_candidates=5)
    first, state = run_candidate_intake(
        settings=settings,
        chunks=[_chunk(_hash(1))],
        completion_fn=CountingCompletion(),
        steward=steward,
        checkpoint={"version": 1, "projects": {}},
    )
    assert len(steward.calls) == 1

    again = RecordingSteward()
    second, _state = run_candidate_intake(
        settings=settings,
        chunks=[_chunk(_hash(1)), _chunk(_hash(2))],
        completion_fn=CountingCompletion(),
        steward=again,
        checkpoint=state,
    )

    # The seen revision stays a duplicate; the new one is processed.
    assert second.duplicate_count == 1
    assert len(again.calls) == 1
    assert again.calls[0]["source_span"]["content_hash"] == _hash(2)


def test_model_failure_is_reported_not_counted_as_completed():
    def broken(_messages):
        raise RuntimeError("model unavailable")

    steward = RecordingSteward()
    report, state = run_candidate_intake(
        settings=_settings(enable_proposals=True),
        chunks=[_chunk(_hash(1))],
        completion_fn=broken,
        steward=steward,
    )

    assert report.status == "mining_failed"
    assert report.error_code == "model_call_failed"
    assert steward.calls == []
    assert already_processed(
        state, project=PROJECT, source_hash=_hash(1)
    ) is False


def test_load_chunks_from_pg_maps_rows(monkeypatch):
    import sys
    from types import SimpleNamespace

    captured = {}

    class _FakeResult:
        def __init__(self, rows):
            self._rows = rows

        def fetchall(self):
            return self._rows

    class _FakeConn:
        def __init__(self):
            self.rows = [
                ("chunk-1", "body one", _hash(1), "codex"),
                ("chunk-2", "   ", _hash(2), "codex"),
            ]

        def execute(self, sql, params):
            captured["sql"] = " ".join(str(sql).split())
            captured["params"] = params
            return _FakeResult(self.rows)

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

    fake = SimpleNamespace(connect=lambda dsn, **kwargs: _FakeConn())
    monkeypatch.setitem(sys.modules, "psycopg", fake)

    from agent_knowledge.session_memory.candidate_intake_cli import load_chunks_from_pg

    chunks = load_chunks_from_pg("postgresql://x/db", project=PROJECT, limit=5)

    assert len(chunks) == 1
    assert chunks[0]["content"] == "body one"
    assert chunks[0]["content_hash"] == _hash(1)
    assert chunks[0]["metadata"]["knowledge_id"] == "chunk-1"
    assert chunks[0]["metadata"]["project"] == PROJECT
    assert "session_memory_chunks" in captured["sql"]
    assert captured["params"] == (PROJECT, 5)


def test_auto_accept_work_items_promotes_valid_candidates_and_redacts_paths():
    class AutoAcceptRecordingSteward(RecordingSteward):
        allow_auto_accept = True

        def __init__(self):
            super().__init__()
            self.auto_accepts = []

        def candidate_autopilot_accept(self, **kwargs):
            self.auto_accepts.append(kwargs)
            return {
                "schema_version": "brain_steward_commit.v1",
                "committed": True,
                "authoritative_memory_changed": True,
            }

    def completion_with_path(messages):
        keys = re.findall(r"SOURCE_KEY: ([^\s]+)", messages[-1]["content"])
        return json.dumps(
            [
                {
                    "source_key": key,
                    "candidate": {
                        "card_type": "task",
                        "title": "Hermes stocks S3 in progress at /Users/alice/repo/app.py",
                        "statement": "S1/S2 completed, S3 paper trading API verification in progress.",
                        "typed_payload": {
                            "task": "Verify S3 paper trading API",
                            "task_state": "in_progress",
                            "next_action": "Run integration tests on /Users/alice/repo/tests",
                            "blocker": "",
                            "owner_hint": "hermes",
                            "status": "in_progress",
                        },
                    },
                }
                for key in keys
            ]
        )

    steward = AutoAcceptRecordingSteward()
    report, _ = run_candidate_intake(
        settings=_settings(enable_proposals=True, auto_accept_work_items=True),
        chunks=[_chunk(_hash(10))],
        completion_fn=completion_with_path,
        steward=steward,
    )
    assert report.status == "completed"
    assert report.proposed_count == 1
    assert report.auto_accepted_count == 1
    assert len(steward.calls) == 1
    assert "/Users/alice" not in steward.calls[0]["source_span"]["title"]
    assert len(steward.auto_accepts) == 1
    assert steward.auto_accepts[0]["candidate_memory_id"] == "mem_steward_test"


# ------------------------------------------------------ dynamic project hygiene


@pytest.mark.parametrize(
    ("project", "reason"),
    [
        ("unknown-session", "unknown_or_unresolved"),
        ("unresolved-atlas", "unknown_or_unresolved"),
        ("rh-20261208", "unknown_or_unresolved"),
        ("canary-probe", "probe_or_worktree"),
        ("feature-worktree", "probe_or_worktree"),
        ("-path-like", "path_like"),
        ("repo/project", "path_like"),
        ("workspace", "generic"),
        ("Projects", "generic"),
        ("neurons", ""),
        (".openclaw", "path_like"),
    ],
)
def test_dynamic_project_exclusion_reason_is_deterministic(project, reason):
    assert project_exclusion_reason(project) == reason


def test_discovery_selection_reports_only_counts_and_digests():
    projects = ["neurons", "atlas", "unknown-session", "repo/project", "workspace", "probe-canary"]

    selection = select_discovery_projects(projects)

    assert selection["mode"] == "discovery_auto_exclude"
    assert selection["projects"] == ["neurons", "atlas"]
    assert selection["selected_count"] == 2
    assert selection["excluded_count"] == 4
    assert selection["excluded_reason_counts"] == {
        "generic": 1,
        "path_like": 1,
        "probe_or_worktree": 1,
        "unknown_or_unresolved": 1,
    }
    assert len(selection["excluded_project_digests"]) == 4
    serialized = json.dumps(selection)
    assert "unknown-session" not in serialized
    assert "repo/project" not in serialized
    assert "workspace" not in serialized
    assert "probe-canary" not in serialized


def test_allowlist_with_discovery_intersects_active_projects_and_hides_excluded_names():
    selection = select_discovery_projects(
        ["neurons", "atlas", "unknown-session", "repo/project"],
        allowlist=["neurons", "missing-project", "unknown-session"],
    )

    assert selection["mode"] == "allowlist_with_discovery"
    assert selection["projects"] == ["neurons"]
    assert selection["excluded_reason_counts"] == {
        "not_allowlisted": 1,
        "path_like": 1,
        "unknown_or_unresolved": 1,
    }
    # The explicit but inactive allowlist entry is counted, not named.
    assert selection["allowlisted_missing_count"] == 2
    assert "missing-project" not in json.dumps(selection)
    assert "unknown-session" not in json.dumps(selection)


def test_project_allowlist_resolution_combines_cli_env_and_policy_file(tmp_path, monkeypatch):
    policy = tmp_path / "policy.json"
    policy.write_text(json.dumps({"allowlist_projects": ["neurons", "atlas"]}), encoding="utf-8")

    resolved = resolve_project_allowlist(
        ["neurons,hermes", "neurons"],
        env_value="atlas,neurons",
        policy_file=str(policy),
    )

    assert resolved == ("neurons", "hermes", "atlas")


def test_auto_accept_failure_is_counted_with_public_error_class_only():
    class FailingAutoAcceptSteward(RecordingSteward):
        allow_auto_accept = True

        def candidate_autopilot_accept(self, **kwargs):
            raise RuntimeError("sensitive implementation detail")

    steward = FailingAutoAcceptSteward()
    report, _state = run_candidate_intake(
        settings=_settings(enable_proposals=True, auto_accept_work_items=True),
        chunks=[_chunk()],
        completion_fn=_completion,
        steward=steward,
    )

    assert report.status == "completed"
    assert report.auto_accepted_count == 0
    assert report.auto_accept_failed_count == 1
    assert report.auto_accept_error_classes == ("RuntimeError",)
    payload = report.to_dict()
    assert payload["auto_accept_failed_count"] == 1
    assert payload["auto_accept_error_classes"] == ["RuntimeError"]
    assert "sensitive implementation detail" not in json.dumps(payload)
