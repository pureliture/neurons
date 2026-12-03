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


def test_failed_model_attempt_is_counted_without_advancing_cursor():
    pg, store, _ = pilot_runner._runtime()
    snapshot = pilot_runner._snapshot((pilot_runner._record(0),), revision="r1")

    class FailedClient:
        def prompt(self, message):
            raise correction_cli.PiRpcError("pi rpc prompt timed out")

    report = pilot_runner._run(snapshot, pg, store, FailedClient())
    assert report["status"] == "failed"
    assert report["reason_code"] == SafeReasonCode.PI_RPC_TIMEOUT.value
    assert report["counts"]["model_calls"] == 1
    assert report["counts"]["cursor_advances"] == 0
    assert not pg.outputs
    assert not pg.operations


def test_pre_prompt_failure_does_not_count_as_model_call(monkeypatch):
    pg, store, client = pilot_runner._runtime()
    snapshot = pilot_runner._snapshot((pilot_runner._record(0),), revision="r1")

    def fail_before_prompt(*args, **kwargs):
        raise correction_cli.PiRpcError("extraction window has no target records or spans")

    monkeypatch.setattr(correction_cli, "extract_window", fail_before_prompt)
    report = pilot_runner._run(snapshot, pg, store, client)
    assert report["status"] == "failed"
    assert report["counts"]["model_calls"] == 0
    assert not client.calls


def test_public_safety_report_contains_only_allowlisted_rule():
    pg, store, _ = pilot_runner._runtime()
    snapshot = pilot_runner._snapshot((pilot_runner._record(0),), revision="r1")

    class FailedClient:
        def prompt(self, message):
            raise correction_cli.PiRpcError(
                "pi rpc output failed public safety gate",
                reason_code=SafeReasonCode.PI_PUBLIC_SAFE_REJECTED.value,
                safe_rule="private_path",
                safe_field="facts[].fact_text",
            )

    report = pilot_runner._run(snapshot, pg, store, FailedClient())
    assert report["reason_code"] == SafeReasonCode.PI_PUBLIC_SAFE_REJECTED.value
    assert report["public_safe_rule"] == "private_path"
    assert report["public_safe_field"] == "facts[].fact_text"
    assert report["counts"]["model_calls"] == 1
    assert report["counts"]["cursor_advances"] == 0


def test_v2_same_session_replay_preserves_cursor_and_does_not_duplicate():
    pg, store, client = pilot_runner._runtime()
    snapshot = pilot_runner._snapshot((pilot_runner._record(0),), revision="r1")
    first = pilot_runner._run(snapshot, pg, store, client)
    first_ops = dict(pg.operations)
    first_supports = dict(pg.supports)
    second = pilot_runner._run(snapshot, pg, store, client)
    assert first["status"] == second["status"] == "ok"
    assert first["counts"]["model_calls"] == 1
    assert second["counts"]["model_calls"] == 0
    assert pg.operations == first_ops
    assert pg.supports == first_supports


def test_backfill_defaults_defer_to_canonical_constants() -> None:
    params = inspect.signature(couchdb_projection_cli.run_pi_backfill).parameters
    assert params["budget_bytes"].default is None
    assert params["ttl_seconds"].default is None
