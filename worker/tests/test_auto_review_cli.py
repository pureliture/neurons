from __future__ import annotations

import json
import sys
import types

from agent_knowledge import cli
from agent_knowledge.session_memory import auto_review_cli


def _report(status="shadow"):
    return {
        "schema_version": "steward_auto_review.v1",
        "project": "neurons",
        "mode": "shadow",
        "status": status,
        "examined_count": 0,
        "gate1_passed_count": 0,
        "verifier_approve_count": 0,
        "verifier_reject_count": 0,
        "verifier_escalate_human_count": 0,
        "verifier_error_count": 0,
        "gate1_escalate_human_count": 0,
        "gate_blocker_counts": {},
        "commit_cap": 5,
        "deferred_by_cap_count": 0,
        "committed_count": 0,
        "commit_failed_count": 0,
        "write_performed": False,
        "kill_switch_blocked": False,
        "public_output": "aggregate_only",
    }


def test_steward_auto_review_is_registered_as_lazy_human_gated_command():
    assert "steward-auto-review" in cli.COMMAND_HANDLERS
    assert cli.COMMAND_METADATA["steward-auto-review"] == {
        "runtime_category": "human_gated_auto_review",
        "deletion_candidate": False,
        "live_mutation_requires_approval": True,
    }


def test_cli_defaults_to_shadow_and_honors_kill_switch(monkeypatch, capsys):
    captured = {}
    monkeypatch.setattr(auto_review_cli, "_build_store_from_env", lambda: object())
    monkeypatch.setenv(auto_review_cli.KILL_SWITCH_ENV, "1")

    def fake_run(**kwargs):
        captured.update(kwargs)
        report = _report("blocked_kill_switch")
        report["kill_switch_blocked"] = True
        return report, []

    monkeypatch.setattr(auto_review_cli, "run_steward_auto_review", fake_run)

    rc = auto_review_cli.main(["--project", "neurons"])

    assert rc == 0
    assert captured["dry_run"] is True
    assert captured["kill_switch_blocked"] is True
    assert captured["steward"].allow_review_commit is True
    assert captured["steward"].allow_auto_accept is False
    output = json.loads(capsys.readouterr().out)
    assert output["status"] == "blocked_kill_switch"
    assert output["write_performed"] is False


def test_cli_apply_is_explicit_and_bounded(monkeypatch):
    captured = {}
    monkeypatch.setattr(auto_review_cli, "_build_store_from_env", lambda: object())
    monkeypatch.delenv(auto_review_cli.KILL_SWITCH_ENV, raising=False)

    def fake_run(**kwargs):
        captured.update(kwargs)
        return _report("apply"), []

    monkeypatch.setattr(auto_review_cli, "run_steward_auto_review", fake_run)

    rc = auto_review_cli.main([
        "--project", "neurons", "--apply", "--max-commits", "3",
        "--allow-card-type", "task,status", "--confidence-threshold", "0.9",
    ])

    assert rc == 0
    assert captured["dry_run"] is False
    assert captured["policy"].max_commits == 3
    assert captured["policy"].allowed_card_types == ("task", "status")
    assert captured["policy"].confidence_threshold == 0.9


def test_cli_rejects_invalid_commit_cap(monkeypatch, capsys):
    monkeypatch.setattr(auto_review_cli, "_build_store_from_env", lambda: object())

    rc = auto_review_cli.main(["--project", "neurons", "--max-commits", "21"])

    assert rc == 2
    assert json.loads(capsys.readouterr().out)["error_code"] == "invalid_auto_review_settings"


def test_verifier_plugin_loads_module_attribute_without_shell(monkeypatch):
    module = types.ModuleType("unit_verifier_plugin")

    def verify(_payload):
        return {"verdict": "escalate_human", "rationale": "manual", "verifier_id": "unit"}

    module.verify = verify
    monkeypatch.setitem(sys.modules, "unit_verifier_plugin", module)

    assert auto_review_cli.load_verifier_plugin("unit_verifier_plugin:verify") is verify


def test_cli_without_dsn_fails_closed(monkeypatch, capsys):
    monkeypatch.setattr(auto_review_cli, "_build_store_from_env", lambda: None)

    rc = auto_review_cli.main(["--project", "neurons"])

    assert rc == 3
    assert json.loads(capsys.readouterr().out)["error_code"] == "postgresql_required"
