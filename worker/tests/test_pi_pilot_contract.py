"""Contract tests for the Pi CLI integration and synthetic pilot harness.

No live PG/Neo4j/Pi/model call is made: the harness injects deterministic
fakes, and the CLI assertions inspect argv/report contracts only.
"""
from __future__ import annotations

import inspect
import json
from pathlib import Path

from agent_knowledge import cli
from agent_knowledge.llm_brain_core import couchdb_projection_cli, graph_trigger_cli
from agent_knowledge.llm_brain_core.pi_compact import correction_cli, pilot_runner
from agent_knowledge.public_safe_util import SafeReasonCode


def _dump(report: dict) -> str:
    return json.dumps(report, sort_keys=True)


def test_five_pilot_cases_pass_without_raw_or_secret_leakage():
    reports = pilot_runner.run_all_pilots()
    assert tuple(report["case"] for report in reports) == pilot_runner.PILOT_CASES
    assert all(report["status"] == "ok" for report in reports)
    assert all(report["mode"] == "synthetic" for report in reports)
    assert all(report["real_resources_used"] is False for report in reports)
    serialized = "\n".join(_dump(report) for report in reports)
    for forbidden in ("/Users/", "/private/", "Bearer ", "ANTHROPIC_API_KEY=", "PI_EVIDENCE_"):
        assert forbidden not in serialized


def test_compaction_residual_and_incremental_do_not_recall_committed_windows():
    compacted = pilot_runner.case_compaction_twice_and_residual()
    assert compacted["first"]["counts"]["windows_sliced"] == 1
    assert compacted["second"]["counts"]["model_calls"] == 0
    incremental = pilot_runner.case_long_session_incremental()
    assert incremental["first"]["counts"]["windows_sliced"] == 1
    assert incremental["second"]["counts"]["windows_sliced"] == 2
    assert incremental["model_calls"] == 3


def test_late_backfill_as_of_and_correction_reverify():
    as_of = pilot_runner.case_late_backfill_as_of()
    assert len(as_of["as_of_candidates"]) == 1
    assert as_of["candidate_count"] == 1
    correction = pilot_runner.case_correction_reverify()
    assert correction["correction"]["status"] == "ok"
    assert correction["correction"]["pipeline"]["verified_supports"] > 0
    assert correction["missing_source"]["status"] == "excluded_source_missing"


def test_canonical_cursor_and_support_identities_are_used():
    cursor = correction_cli.cursor_from_mapping(
        {"source_ordinal": 3, "redacted_utf8_end": 12, "prefix_digest": "sha256:" + "a" * 64}
    )
    assert cursor.redacted_utf8_offset == 12
    assert correction_cli.PI_PIPELINE_SCHEMA_VERSION.startswith("neuron_pi_pipeline")
    pilot = pilot_runner.case_no_compaction()
    assert pilot["pipeline"]["counts"]["model_calls"] == 1


def test_pi_commands_are_lazy_and_registered(monkeypatch):
    assert cli.COMMAND_HANDLERS["graph-fact-correct"] is not None
    assert cli.COMMAND_HANDLERS["pi-pilot"] is not None
    seen: list[tuple[str, str]] = []

    class _FakeModule:
        def __getattr__(self, attribute):
            def handler(argv):
                seen.append((attribute, ",".join(argv or [])))
                return 0

            return handler

    monkeypatch.setattr(cli, "import_module", lambda name, package=None: _FakeModule())
    assert cli.COMMAND_HANDLERS["graph-fact-correct"](["--sentinel"]) == 0
    assert cli.COMMAND_HANDLERS["pi-pilot"](["--sentinel"]) == 0
    assert seen == [("main", "--sentinel"), ("main", "--sentinel")]


def test_graph_trigger_forwards_pi_flags_and_keeps_side_effect_contract():
    captured: dict[str, list[str]] = {}

    def child(argv):
        captured["argv"] = list(argv or [])
        print(
            json.dumps(
                {
                    "status": "ok",
                    "projection": {"projected": 1, "duplicates": 0, "failed": 0},
                    "pi": {"counts": {"windows_promoted": 1, "model_calls": 1}},
                }
            )
        )
        return 0

    report = graph_trigger_cli.run_graph_trigger(
        ledger_path=Path("/tmp/ledger"),
        runtime_dir=Path("/tmp/runtime"),
        execute=True,
        pi_source_jsonl="/tmp/source.jsonl",
        pi_owner="pilot-worker",
        pg_dsn="unused-offline-value",
        neo4j_uri="bolt://offline.invalid",
        provider="pilot",
        model="pilot-model",
        graph_main=child,
    )
    assert report["status"] == "ok"
    assert report["plan"]["pi_window_pipeline"] is True
    assert report["mutation_performed"] is True
    assert report["network_used"] is True
    argv = captured["argv"]
    for flag in ("--pi-source-jsonl", "--pi-owner", "--pg-dsn", "--neo4j-uri",
                 "--pi-provider", "--pi-model", "--pi-budget-bytes", "--pi-ttl-seconds",
                 "--pi-extractor-version", "--pi-prompt-version"):
        assert flag in argv


def test_graph_trigger_forwards_state_db_lane_without_file_lane():
    captured: dict[str, list[str]] = {}

    def child(argv):
        captured["argv"] = list(argv or [])
        print(json.dumps({"status": "ok", "projection": {"projected": 0}}))
        return 0

    report = graph_trigger_cli.run_graph_trigger(
        ledger_path=Path("/tmp/ledger"),
        runtime_dir=Path("/tmp/runtime"),
        execute=True,
        pi_state_db="/tmp/state.db",
        graph_main=child,
    )
    assert report["status"] == "ok"
    assert report["plan"]["pi_window_pipeline"] is True
    assert report["plan"]["pi_source_lane"] == "delivery_state_db"
    assert "--pi-state-db" in captured["argv"]
    assert "--pi-source-jsonl" not in captured["argv"]


def test_correction_dry_run_is_explicit_and_inert():
    report = correction_cli.run_graph_fact_correction(
        project="pi-pilot-project",
        fact_id="pi_fact:abc",
        support_ids=("pi-support:fake",),
        dry_run=True,
    )
    assert report["status"] == "dry_run"
    assert report["mutation_performed"] is False
    assert report["support_count"] == 1


def test_build_pi_runtime_forwards_pod_model_auth_names(monkeypatch):
    captured: dict = {}

    class _Client:
        def __init__(self, **kwargs):
            captured.update(kwargs)

    monkeypatch.setattr(correction_cli, "PiRpcClient", _Client)
    correction_cli.build_pi_runtime(
        environ={}, pg=object(), store=object(), provider="anthropic", model="pi-test"
    )
    names = tuple(captured["passthrough_env_names"])
    assert "LLM_BRAIN_LLM_API_KEY" in names
    assert "OPENCODE_API_KEY" in names
    assert "NEURON_LEDGER_PG_DSN" not in names


def test_pi_rpc_error_uses_allowlisted_reason():
    exc = correction_cli.PiRpcError("pi rpc prompt timed out")
    assert correction_cli._safe_reason(exc) == SafeReasonCode.PI_RPC_TIMEOUT.value


def test_backfill_defaults_defer_to_canonical_constants() -> None:
    params = inspect.signature(couchdb_projection_cli.run_pi_backfill).parameters
    assert params["budget_bytes"].default is None
    assert params["ttl_seconds"].default is None


def test_correction_cli_forwards_pi_version_arguments(monkeypatch):
    captured = {}

    def fake_run(**kwargs):
        captured.update(kwargs)
        return {"status": "dry_run"}

    monkeypatch.setattr(correction_cli, "run_graph_fact_correction", fake_run)
    assert correction_cli.main(["--project", "p", "--fact-id", "f"]) == 0
    assert captured["extractor_version"] == correction_cli.DEFAULT_EXTRACTOR_VERSION
    assert captured["prompt_version"] == correction_cli.DEFAULT_PROMPT_VERSION
    assert correction_cli.main([
        "--project", "p", "--fact-id", "f",
        "--pi-extractor-version", "pi-window.v9", "--pi-prompt-version", "pi-graph.v9",
    ]) == 0
    assert captured["extractor_version"] == "pi-window.v9"
    assert captured["prompt_version"] == "pi-graph.v9"


def test_pilot_neo4j_fake_models_superseded_support_selection_and_deactivation():
    from agent_knowledge.llm_brain_core.pi_compact.neo4j_store import (
        _DEACTIVATE_SUPERSEDED,
        _SUPERSEDED_SUPPORT_IDS,
        _SUPERSEDED_WINDOW_SUPPORT_IDS,
    )
    from agent_knowledge.llm_brain_core.pi_compact.pilot_fakes import _FakeDriver

    def hashed(label):
        import hashlib
        return "sha256:" + hashlib.sha256(label.encode()).hexdigest()

    project = "pilot-project"
    version = hashed("version")
    old_window = hashed("old-window")
    old_operation = hashed("old-operation")
    new_operation = hashed("new-operation")
    old_support = hashed("old-support")
    new_support = hashed("new-support")
    driver = _FakeDriver()
    driver.supports[old_support] = {
        "support_id": old_support,
        "project": project,
        "version_key": version,
        "window_id": old_window,
        "operation_id": old_operation,
        "active": True,
        "disputed": False,
    }
    driver.supports[new_support] = {
        "support_id": new_support,
        "project": project,
        "version_key": version,
        "window_id": old_window,
        "operation_id": new_operation,
        "active": True,
        "disputed": False,
    }
    params = {
        "project": project,
        "version_key": version,
        "window_ids": [old_window],
        "operation_id": new_operation,
    }

    rows = driver.response(_SUPERSEDED_SUPPORT_IDS, dict(params))
    assert [row["support_id"] for row in rows] == [old_support]

    driver.response(_DEACTIVATE_SUPERSEDED, {**params, "support_ids": [old_support]})
    assert driver.supports[old_support]["active"] is False
    assert driver.supports[old_support]["superseded"] is True
    assert driver.supports[old_support]["disputed"] is False

    retired = driver.response(_SUPERSEDED_WINDOW_SUPPORT_IDS, dict(params))
    assert [row["support_id"] for row in retired] == [old_support]


def test_build_pi_runtime_store_is_fail_closed_and_correction_scopes_project(monkeypatch):
    import pytest
    from agent_knowledge.llm_brain_core.pi_compact.neo4j_store import PiNeo4jStore, PiStoreError

    class _ZeroSessionDriver:
        def session(self, **kwargs):
            raise AssertionError("driver.session must not open when read gate denies")

    monkeypatch.setattr(
        "agent_knowledge.llm_brain_core.pi_compact.neo4j_store.GraphDatabase.driver",
        lambda *args, **kwargs: _ZeroSessionDriver(),
    )
    monkeypatch.setattr(correction_cli, "PgVectorStore", lambda **kwargs: object())
    monkeypatch.setattr(correction_cli, "PiPgAuthorityAdapter", lambda pg: object())
    monkeypatch.setattr(correction_cli, "PiRpcClient", lambda **kwargs: object())

    _, default_store, _ = correction_cli.build_pi_runtime(
        environ={},
        pg_dsn="postgresql://postgres@127.0.0.1/db",
        neo4j_uri="bolt://127.0.0.1:7687",
    )
    assert isinstance(default_store, PiNeo4jStore)
    with pytest.raises(PiStoreError, match="pi project not enabled"):
        default_store.query_fact_candidates(
            "proj-a", "decision", version_key="sha256:" + "a" * 64, generation=1,
        )

    captured_allowlists = []
    orig_build = correction_cli.build_pi_runtime

    def _recording_build(**kwargs):
        captured_allowlists.append(kwargs.get("read_allowlist"))
        raise RuntimeError("stop-after-build")

    monkeypatch.setattr(correction_cli, "build_pi_runtime", _recording_build)
    report = correction_cli.run_graph_fact_correction(
        project="proj-a",
        fact_id="pi_fact:a",
        support_ids=("sha256:" + "1" * 64,),
    )
    assert report["status"] == "failed"
    assert captured_allowlists == [("proj-a",)]
    assert callable(orig_build)
