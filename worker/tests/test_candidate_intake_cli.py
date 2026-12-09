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


def test_proposal_write_retry_uses_same_candidate_without_remining():
    class FlakySteward(RecordingSteward):
        def candidate_create(self, **kwargs):
            self.calls.append(kwargs)
            if len(self.calls) == 1:
                raise OSError("synthetic transient write failure")
            return {
                "schema_version": "brain_steward_proposal.v1",
                "accepted": False,
                "authoritative_memory_changed": False,
                "proposal_write_performed": True,
                "memory_id": "mem_steward_test",
                "proposal": {"memory_id": "mem_steward_test"},
            }

    completion = CountingCompletion()
    steward = FlakySteward()
    report, _state = run_candidate_intake(
        settings=_settings(enable_proposals=True, proposal_write_retries=1),
        chunks=[_chunk(_hash(1))],
        completion_fn=completion,
        steward=steward,
    )

    assert report.status == "completed"
    assert report.proposed_count == 1
    assert completion.calls == 1
    assert len(steward.calls) == 2
    assert steward.calls[0]["source_span"] == steward.calls[1]["source_span"]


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


# ------------------------------------------------------ dynamic intake hardening


@pytest.mark.parametrize(
    "project",
    ["unknown", "unscoped", "none", "null", "lbrain-temporal-canary", " Unknown ", "NONE", "LBrain-Temporal-Canary"],
)
def test_nonauthoritative_project_names_are_generic_excluded(project):
    assert project_exclusion_reason(project) == "generic"


def test_operator_excluded_projects_are_not_selected():
    selection = select_discovery_projects(
        ["neurons", "atlas", "stocks"],
        excluded=["ATLAS ", "missing"],
    )

    assert selection["projects"] == ["neurons", "stocks"]
    assert selection["excluded_reason_counts"] == {"operator_excluded": 1}
    assert len(selection["excluded_project_digests"]) == 1
    assert "atlas" not in json.dumps({k: v for k, v in selection.items() if k != "projects"})


def test_list_active_projects_filters_canary_and_clamps_limit(monkeypatch):
    import sys
    from types import SimpleNamespace

    captured = {}

    class _FakeResult:
        def __init__(self, rows):
            self._rows = rows

        def fetchall(self):
            return self._rows

    class _FakeConn:
        def execute(self, sql, params):
            captured["sql"] = " ".join(str(sql).split())
            captured["params"] = params
            return _FakeResult([("neurons",), ("atlas",)])

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

    fake = SimpleNamespace(connect=lambda dsn, **kwargs: _FakeConn())
    monkeypatch.setitem(sys.modules, "psycopg", fake)

    from agent_knowledge.session_memory.candidate_intake_cli import list_active_projects_from_pg

    projects = list_active_projects_from_pg("postgresql://x/db", limit=500)

    assert projects == ["neurons", "atlas"]
    assert "lbrain-temporal-canary" in captured["sql"]
    assert captured["params"] == (100,)


def test_load_chunks_from_pg_filters_canary_provider(monkeypatch):
    import sys
    from types import SimpleNamespace

    captured = {}

    class _FakeResult:
        def fetchall(self):
            return []

    class _FakeConn:
        def execute(self, sql, params):
            captured["sql"] = " ".join(str(sql).split())
            return _FakeResult()

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

    fake = SimpleNamespace(connect=lambda dsn, **kwargs: _FakeConn())
    monkeypatch.setitem(sys.modules, "psycopg", fake)

    from agent_knowledge.session_memory.candidate_intake_cli import load_chunks_from_pg

    load_chunks_from_pg("postgresql://x/db", project=PROJECT, limit=5)

    assert "coalesce(provider, '') <> 'lbrain-temporal-canary'" in captured["sql"]


@pytest.mark.parametrize("value", ["0", "101"])
def test_cli_rejects_out_of_range_max_projects(value, capsys):
    from agent_knowledge.session_memory.candidate_intake_cli import main

    assert main(["--project", "neurons", "--max-projects", value]) == 2
    payload = json.loads(capsys.readouterr().out)
    assert payload["error_code"] == "invalid_settings"


def test_cli_rejects_negative_max_total_chunks(capsys):
    from agent_knowledge.session_memory.candidate_intake_cli import main

    assert main(["--project", "neurons", "--max-total-chunks-per-run", "-1"]) == 2
    payload = json.loads(capsys.readouterr().out)
    assert payload["error_code"] == "invalid_settings"


def _pg_fake_modules(monkeypatch, projects, chunks_by_project):
    import sys
    from types import SimpleNamespace

    class _FakeResult:
        def __init__(self, rows):
            self._rows = rows

        def fetchall(self):
            return self._rows

    class _FakeConn:
        def execute(self, sql, params):
            normalized = " ".join(str(sql).split())
            if "GROUP BY project" in normalized:
                return _FakeResult([(name,) for name in projects])
            project = params[0]
            rows = [
                (f"chunk-{project}-{index}", body, content_hash, "codex")
                for index, (body, content_hash) in enumerate(chunks_by_project.get(project, []), start=1)
            ]
            return _FakeResult(rows)

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

    fake = SimpleNamespace(connect=lambda dsn, **kwargs: _FakeConn())
    monkeypatch.setitem(sys.modules, "psycopg", fake)


def _enable_pg_run_mocks(monkeypatch, completion):
    import agent_knowledge.session_memory.candidate_intake_cli as intake_cli
    import agent_knowledge.session_memory.extraction_llm as extraction_llm
    import agent_knowledge.session_memory.brain_steward as brain_steward

    monkeypatch.setattr(extraction_llm, "build_intake_completion_from_env", lambda: completion)
    monkeypatch.setattr(intake_cli, "_build_store_from_env", lambda: object())
    monkeypatch.setattr(brain_steward, "BrainStewardService", lambda *a, **kw: RecordingSteward())


def test_dry_run_all_pg_reports_discovered_projects_without_writes(monkeypatch, capsys):
    _pg_fake_modules(
        monkeypatch,
        ["neurons", "atlas", "unknown-session"],
        {},
    )
    monkeypatch.setenv("NEURON_LBRAIN_PGVECTOR_DSN", "postgresql://tester@example.invalid/db")

    from agent_knowledge.session_memory.candidate_intake_cli import main

    assert main(["--project", "all", "--mode", "dry-run", "--source-mode", "pg"]) == 0
    payload = json.loads(capsys.readouterr().out)

    assert payload["status"] == "dry_run"
    assert payload["discovered_projects"] == ["neurons", "atlas"]
    assert payload["discovered_project_count"] == 2
    assert payload["project_discovery"]["excluded_reason_counts"] == {"unknown_or_unresolved": 1}
    assert "entries" not in payload or payload.get("proposals_enabled") is False


def test_multi_project_budget_caps_total_model_chunks(monkeypatch, capsys, tmp_path):
    hashes = {name: _hash(index) for index, name in enumerate(("alpha", "beta"), start=1)}
    _pg_fake_modules(
        monkeypatch,
        ["alpha", "beta"],
        {
            "alpha": [("body alpha one", hashes["alpha"]), ("body alpha two", _hash(11))],
            "beta": [("body beta one", hashes["beta"]), ("body beta two", _hash(12))],
        },
    )
    monkeypatch.setenv("NEURON_LBRAIN_PGVECTOR_DSN", "postgresql://tester@example.invalid/db")
    completion = CountingCompletion()
    _enable_pg_run_mocks(monkeypatch, completion)
    checkpoint = tmp_path / "checkpoint.json"

    from agent_knowledge.session_memory.candidate_intake_cli import main

    exit_code = main([
        "--project", "all", "--mode", "once", "--enable",
        "--source-mode", "pg", "--checkpoint", str(checkpoint),
        "--no-auto-accept-work-items", "--max-total-chunks-per-run", "3",
    ])
    payload = json.loads(capsys.readouterr().out)

    assert exit_code == 0
    reports = {report["project"]: report for report in payload["reports"]}
    assert reports["alpha"]["examined_chunks"] == 2
    assert reports["beta"]["examined_chunks"] == 1
    assert payload["max_total_chunks_per_run"] == 3
    assert sum(report["examined_chunks"] for report in payload["reports"]) <= 3


def test_budget_exhaustion_skips_remaining_projects_safely(monkeypatch, capsys, tmp_path):
    _pg_fake_modules(
        monkeypatch,
        ["alpha", "beta"],
        {
            "alpha": [("body alpha one", _hash(1)), ("body alpha two", _hash(2))],
            "beta": [("body beta one", _hash(3))],
        },
    )
    monkeypatch.setenv("NEURON_LBRAIN_PGVECTOR_DSN", "postgresql://tester@example.invalid/db")
    _enable_pg_run_mocks(monkeypatch, CountingCompletion())
    checkpoint = tmp_path / "checkpoint.json"

    from agent_knowledge.session_memory.candidate_intake_cli import main

    exit_code = main([
        "--project", "all", "--mode", "once", "--enable",
        "--source-mode", "pg", "--checkpoint", str(checkpoint),
        "--no-auto-accept-work-items", "--max-total-chunks-per-run", "2",
    ])
    payload = json.loads(capsys.readouterr().out)

    assert exit_code == 0
    projects_in_reports = [report["project"] for report in payload["reports"]]
    assert projects_in_reports == ["alpha"]
    assert payload["budget_exhausted_project_count"] == 1


def test_already_processed_project_does_not_consume_budget(monkeypatch, capsys, tmp_path):
    from agent_knowledge.session_memory.batch_miner import _batch_source_key
    from agent_knowledge.session_memory.candidate_intake_cli import (
        load_checkpoint,
        record_processed,
        save_checkpoint,
    )

    alpha_hash = _hash(1)
    alpha_chunk = {
        "content": "body alpha one",
        "content_hash": alpha_hash,
        "metadata": {"knowledge_id": "chunk-alpha-1", "project": "alpha", "provider": "codex"},
    }
    checkpoint = tmp_path / "checkpoint.json"
    state = load_checkpoint(str(checkpoint))
    record_processed(
        state,
        project="alpha",
        source_hash=alpha_hash,
        watermark="alpha",
        source_key=_batch_source_key(alpha_chunk, scope="project"),
    )
    save_checkpoint(str(checkpoint), state)

    _pg_fake_modules(
        monkeypatch,
        ["alpha", "beta"],
        {
            "alpha": [("body alpha one", alpha_hash)],
            "beta": [("body beta one", _hash(3)), ("body beta two", _hash(4))],
        },
    )
    monkeypatch.setenv("NEURON_LBRAIN_PGVECTOR_DSN", "postgresql://tester@example.invalid/db")
    _enable_pg_run_mocks(monkeypatch, CountingCompletion())

    from agent_knowledge.session_memory.candidate_intake_cli import main

    exit_code = main([
        "--project", "all", "--mode", "once", "--enable",
        "--source-mode", "pg", "--checkpoint", str(checkpoint),
        "--no-auto-accept-work-items", "--max-total-chunks-per-run", "2",
    ])
    payload = json.loads(capsys.readouterr().out)

    assert exit_code == 0
    reports = {report["project"]: report for report in payload["reports"]}
    assert reports["alpha"]["examined_chunks"] == 0
    assert reports["beta"]["examined_chunks"] == 2
    assert "budget_exhausted_project_count" not in payload


def _project_completion(calls, failing_projects=()):
    def completion(messages):
        content = messages[-1]["content"]
        project = "alpha" if "body alpha" in content else "beta" if "body beta" in content else "unknown"
        calls[project] = calls.get(project, 0) + 1
        if project in failing_projects:
            raise RuntimeError("synthetic model outage")
        return _completion(messages)

    return completion


def _multi_project_pg_rows():
    return {
        "alpha": [("body alpha one", _hash(1))],
        "beta": [("body beta one", _hash(2))],
    }


def _run_multi_project_once(monkeypatch, tmp_path, completion, extra_argv=()):
    _pg_fake_modules(monkeypatch, ["alpha", "beta"], _multi_project_pg_rows())
    monkeypatch.setenv("NEURON_LBRAIN_PGVECTOR_DSN", "postgresql://tester@example.invalid/db")
    _enable_pg_run_mocks(monkeypatch, completion)
    checkpoint = tmp_path / "checkpoint.json"

    from agent_knowledge.session_memory.candidate_intake_cli import main

    return main([
        "--project", "all", "--mode", "once", "--enable",
        "--source-mode", "pg", "--checkpoint", str(checkpoint),
        "--no-auto-accept-work-items", *extra_argv,
    ])


def test_multi_project_one_failure_is_partial_success_exit_zero_and_retried_once(monkeypatch, capsys, tmp_path):
    calls = {}
    exit_code = _run_multi_project_once(monkeypatch, tmp_path, _project_completion(calls, {"beta"}))
    payload = json.loads(capsys.readouterr().out)

    assert exit_code == 0
    assert payload["status"] == "partial_failure"
    assert payload["failed_projects"] == ["beta"]
    assert payload["failed_project_count"] == 1
    assert payload["all_projects_failed"] is False
    reports = {report["project"]: report for report in payload["reports"]}
    assert reports["alpha"]["status"] == "completed"
    assert reports["beta"]["status"] == "mining_failed"
    assert reports["beta"]["error_code"] == "model_call_failed"
    assert reports["beta"]["project_attempts"] == 2
    assert calls["beta"] == 2


def test_multi_project_all_failures_remain_exit_one(monkeypatch, capsys, tmp_path):
    calls = {}
    exit_code = _run_multi_project_once(monkeypatch, tmp_path, _project_completion(calls, {"alpha", "beta"}))
    payload = json.loads(capsys.readouterr().out)

    assert exit_code == 1
    assert payload["status"] == "partial_failure"
    assert payload["failed_projects"] == ["alpha", "beta"]
    assert payload["failed_project_count"] == 2
    assert payload["all_projects_failed"] is True
    assert all(report["status"] == "mining_failed" for report in payload["reports"])
    assert calls == {"alpha": 2, "beta": 2}


def test_multi_project_retry_success_clears_failure_and_preserves_attempt_count(monkeypatch, capsys, tmp_path):
    calls = {}

    def fail_beta_once(messages):
        content = messages[-1]["content"]
        if "body beta" in content:
            calls["beta"] = calls.get("beta", 0) + 1
            if calls["beta"] == 1:
                raise RuntimeError("synthetic transient outage")
        return _completion(messages)

    exit_code = _run_multi_project_once(monkeypatch, tmp_path, fail_beta_once)
    payload = json.loads(capsys.readouterr().out)

    assert exit_code == 0
    assert payload["status"] == "completed"
    assert payload["failed_projects"] == []
    reports = {report["project"]: report for report in payload["reports"]}
    assert reports["beta"]["status"] == "completed"
    assert reports["beta"]["project_attempts"] == 2
    assert calls["beta"] == 2


def test_multi_project_global_dsn_error_is_exit_one(monkeypatch, capsys, tmp_path):
    monkeypatch.delenv("NEURON_LBRAIN_PGVECTOR_DSN", raising=False)
    monkeypatch.delenv("LLM_BRAIN_PGVECTOR_DSN", raising=False)
    checkpoint = tmp_path / "checkpoint.json"

    from agent_knowledge.session_memory.candidate_intake_cli import main

    exit_code = main([
        "--project", "all", "--mode", "once", "--enable",
        "--source-mode", "pg", "--checkpoint", str(checkpoint),
    ])
    payload = json.loads(capsys.readouterr().out)

    assert exit_code == 1
    assert payload["error_code"] == "postgresql_required"
    assert payload["status"] == "failed"


def test_multi_project_all_completed_is_exit_zero(monkeypatch, capsys, tmp_path):
    calls = {}
    exit_code = _run_multi_project_once(monkeypatch, tmp_path, _project_completion(calls))
    payload = json.loads(capsys.readouterr().out)

    assert exit_code == 0
    assert payload["status"] == "completed"
    assert payload["failed_projects"] == []
    assert payload["failed_project_count"] == 0
    assert payload["all_projects_failed"] is False
    assert [report["status"] for report in payload["reports"]] == ["completed", "completed"]


def test_fail_on_partial_failure_restores_legacy_exit_one(monkeypatch, capsys, tmp_path):
    calls = {}
    exit_code = _run_multi_project_once(
        monkeypatch,
        tmp_path,
        _project_completion(calls, {"beta"}),
        extra_argv=["--fail-on-partial-failure"],
    )
    payload = json.loads(capsys.readouterr().out)

    assert exit_code == 1
    assert payload["status"] == "partial_failure"
    assert payload["failed_projects"] == ["beta"]


def test_project_retries_zero_disables_retry(monkeypatch, capsys, tmp_path):
    calls = {}
    exit_code = _run_multi_project_once(
        monkeypatch,
        tmp_path,
        _project_completion(calls, {"beta"}),
        extra_argv=["--project-retries", "0"],
    )
    payload = json.loads(capsys.readouterr().out)
    reports = {report["project"]: report for report in payload["reports"]}

    assert exit_code == 0
    assert reports["beta"]["status"] == "mining_failed"
    assert "project_attempts" not in reports["beta"]
    assert calls["beta"] == 1


def test_project_retry_does_not_exceed_total_chunk_budget(monkeypatch, capsys, tmp_path):
    calls = {}
    exit_code = _run_multi_project_once(
        monkeypatch,
        tmp_path,
        _project_completion(calls, {"beta"}),
        extra_argv=["--max-total-chunks-per-run", "2"],
    )
    payload = json.loads(capsys.readouterr().out)
    reports = {report["project"]: report for report in payload["reports"]}

    assert exit_code == 0
    assert reports["beta"]["status"] == "mining_failed"
    assert reports["beta"]["retry_budget_exhausted"] is True
    assert "project_attempts" not in reports["beta"]
    assert calls["beta"] == 1


@pytest.mark.parametrize("value", ["-1", "4"])
def test_cli_rejects_unbounded_project_retries(value, capsys):
    from agent_knowledge.session_memory.candidate_intake_cli import main

    assert main(["--project", "neurons", "--project-retries", value]) == 2
    payload = json.loads(capsys.readouterr().out)
    assert payload["error_code"] == "invalid_settings"


def test_single_project_retry_failure_remains_exit_one(monkeypatch, capsys, tmp_path):
    def broken(_messages):
        raise RuntimeError("synthetic persistent model outage")

    source = tmp_path / "source.json"
    source.write_text(json.dumps([_chunk(_hash(1))]), encoding="utf-8")
    checkpoint = tmp_path / "checkpoint.json"
    _enable_pg_run_mocks(monkeypatch, broken)

    from agent_knowledge.session_memory.candidate_intake_cli import main

    exit_code = main([
        "--project", PROJECT, "--mode", "once", "--enable",
        "--source-json", str(source), "--checkpoint", str(checkpoint),
    ])
    payload = json.loads(capsys.readouterr().out)

    assert exit_code == 1
    assert payload["status"] == "mining_failed"
    assert payload["error_code"] == "model_call_failed"
    assert payload["project_attempts"] == 2


def test_pg_discovery_operational_error_returns_source_unavailable(monkeypatch, capsys):
    import psycopg

    import agent_knowledge.session_memory.candidate_intake_cli as intake_cli

    monkeypatch.setenv("NEURON_LBRAIN_PGVECTOR_DSN", "postgresql://tester@example.invalid/db")

    def raise_operational(*args, **kwargs):
        raise psycopg.OperationalError("synthetic connection failure")

    monkeypatch.setattr(intake_cli, "list_active_projects_from_pg", raise_operational)

    rc = intake_cli.main([
        "--project", "all", "--mode", "once", "--enable", "--source-mode", "pg",
        "--no-auto-accept-work-items",
    ])
    payload = json.loads(capsys.readouterr().out)

    assert rc == 1
    assert payload["error_code"] == "source_unavailable"
    assert payload["status"] == "failed"
    assert payload["error_type"] == "OperationalError"


def test_multi_project_proposal_write_connection_failure_is_global(monkeypatch, capsys, tmp_path):
    import psycopg

    import agent_knowledge.session_memory.brain_steward as brain_steward
    import agent_knowledge.session_memory.candidate_intake_cli as intake_cli
    import agent_knowledge.session_memory.extraction_llm as extraction_llm

    class FailingSteward:
        allow_auto_accept = False

        def candidate_create(self, **kwargs):
            raise psycopg.OperationalError("synthetic write connection failure")

    _pg_fake_modules(monkeypatch, ["alpha", "beta"], _multi_project_pg_rows())
    monkeypatch.setenv("NEURON_LBRAIN_PGVECTOR_DSN", "postgresql://tester@example.invalid/db")
    monkeypatch.setattr(extraction_llm, "build_intake_completion_from_env", lambda: CountingCompletion())
    monkeypatch.setattr(intake_cli, "_build_store_from_env", lambda: object())
    monkeypatch.setattr(brain_steward, "BrainStewardService", lambda *a, **kw: FailingSteward())

    rc = intake_cli.main([
        "--project", "all", "--mode", "once", "--enable", "--source-mode", "pg",
        "--checkpoint", str(tmp_path / "checkpoint.json"), "--no-auto-accept-work-items",
    ])
    payload = json.loads(capsys.readouterr().out)

    assert rc == 1
    assert payload["global_error_count"] == 1
    assert payload["failed_projects"] == ["alpha"]
    assert payload["reports"][0]["status"] == "failed"
