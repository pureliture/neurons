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
    assert len(as_of["as_of_candidates"]) == 2
    assert as_of["candidate_count"] == 3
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
    assert cli.COMMAND_HANDLERS["pi-completeness-verify"] is not None
    assert cli.COMMAND_HANDLERS["pi-pilot"] is not None
    assert cli.COMMAND_METADATA["pi-completeness-verify"] == {
        "runtime_category": "read_only",
        "deletion_candidate": False,
        "live_mutation_requires_approval": False,
    }
    seen: list[tuple[str, str]] = []

    class _FakeModule:
        def __getattr__(self, attribute):
            def handler(argv):
                seen.append((attribute, ",".join(argv or [])))
                return 0

            return handler

    monkeypatch.setattr(cli, "import_module", lambda name, package=None: _FakeModule())
    assert cli.COMMAND_HANDLERS["graph-fact-correct"](["--sentinel"]) == 0
    assert cli.COMMAND_HANDLERS["pi-completeness-verify"](["--sentinel"]) == 0
    assert cli.COMMAND_HANDLERS["pi-pilot"](["--sentinel"]) == 0
    assert seen == [
        ("main", "--sentinel"),
        ("main", "--sentinel"),
        ("main", "--sentinel"),
    ]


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

def test_backfill_omitted_budgets_forward_canonical_defaults(tmp_path, monkeypatch) -> None:
    source = tmp_path / "source.jsonl"
    source.write_text(
        json.dumps({"kind": "pi_source_snapshot", "project": "p"}) + "\n", encoding="utf-8"
    )
    captured: dict = {}

    def fake_pipeline(**kwargs):
        captured.update(kwargs)
        return {"status": "ok", "counts": {"windows_promoted": 1}}

    monkeypatch.setattr(correction_cli, "run_pi_window_pipeline", fake_pipeline)
    monkeypatch.setattr(correction_cli, "load_source_snapshot", lambda snapshot: (object(), ()))

    report = couchdb_projection_cli.run_pi_backfill(
        pi_source_jsonl=source, project="p", pg=object(), store=object(), client=object(),
    )

    assert report["status"] == "ok"
    assert captured["budget_bytes"] == correction_cli.DEFAULT_BUDGET_BYTES
    assert captured["ttl_seconds"] == correction_cli.DEFAULT_TTL_SECONDS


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


def test_duplicate_fact_id_is_deduped_before_pg_save():
    pg, store, _client = pilot_runner._runtime()

    class _DuplicateFactClient(pilot_runner._FixtureClient):
        def prompt(self, message: str) -> str:
            payload = json.loads(super().prompt(message))
            payload["facts"].append(dict(payload["facts"][0]))
            return json.dumps(payload, separators=(",", ":"))

    snapshot = pilot_runner._snapshot(
        (pilot_runner._record(0), pilot_runner._record(1)), revision="pilot-rev-dup"
    )
    report = pilot_runner._run(snapshot, pg, store, _DuplicateFactClient())

    # Repeated assertions of one semantic fact inside a window collapse to a
    # single fact (evidence merged) instead of failing the whole window.
    assert report["status"] == "ok"
    assert report["counts"]["windows_promoted"] == 1
    assert pg.commit_calls == 1
    saved_facts = []
    for output in pg.outputs.values():
        result = output[0] if isinstance(output, tuple) else output
        saved_facts.extend(getattr(result, "facts", []))
    saved_ids = [fact.fact_id for fact in saved_facts]
    assert len(saved_ids) == 2
    assert len(set(saved_ids)) == len(saved_ids)


def test_stage_inflight_action_recovers_without_model_call():
    from agent_knowledge.llm_brain_core.pi_compact.neo4j_store import (
        PiNeo4jStore,
        PiStoreError,
    )
    from agent_knowledge.llm_brain_core.pi_compact.pilot_fakes import _FakeDriver, _FakePg

    class _InflightPg(_FakePg):
        def __init__(self) -> None:
            super().__init__()
            self.expired = False
            self.pending_ticket = None
            self.reconciled: list[str] = []

        def begin_fenced_pi_graph_action(self, lease, window_id, operation_id, *, phase, action_id, **kwargs):
            ticket = super().begin_fenced_pi_graph_action(
                lease, window_id, operation_id, phase=phase, action_id=action_id, **kwargs
            )
            self.pending_ticket = ticket
            return ticket

        def pending_pi_graph_action(self, project, version_key, generation, session_id_hash):
            ticket = self.pending_ticket
            if ticket is None:
                return None
            if self.graph_actions.get((ticket.window_id, ticket.operation_id, ticket.phase)) != ticket.action_id:
                return None
            return (ticket, self.expired)

        def reconcile_expired_pi_graph_action(self, ticket, outcome):
            self.reconciled.append(outcome)
            self.graph_actions.pop((ticket.window_id, ticket.operation_id, ticket.phase), None)
            if self.pending_ticket is ticket:
                self.pending_ticket = None

    pg = _InflightPg()
    driver = _FakeDriver()
    store = PiNeo4jStore(driver=driver, read_allowlist=(pilot_runner._PROJECT,))
    client = pilot_runner._FixtureClient()
    snapshot = pilot_runner._snapshot(
        (pilot_runner._record(0), pilot_runner._record(1)), revision="pilot-rev-inflight"
    )

    real_stage = store.stage_operation

    def _failing_stage(*_args, **_kwargs):
        raise PiStoreError("synthetic stage failure")

    store.stage_operation = _failing_stage  # type: ignore[method-assign]
    first = pilot_runner._run(snapshot, pg, store, client)
    store.stage_operation = real_stage  # type: ignore[method-assign]

    assert first["status"] == "failed"
    assert first["reason_code"] == "PiStoreError"
    diagnostic = first["error_diagnostics"]
    assert diagnostic["error_class"] == "PiStoreError"
    assert diagnostic["stage"] == "graph_stage"
    assert "/" not in diagnostic["top_frame"]
    assert len(pg.outputs) == 1
    assert len(pg.operations) == 1
    assert next(iter(pg.operations.values()))["promoted"] is False
    assert any(phase == "stage" for _, _, phase in pg.graph_actions)
    assert driver.facts == {}
    assert driver.operation_nodes == {}

    second = pilot_runner._run(snapshot, pg, store, client)
    assert second["status"] == "busy"
    assert second["reason_code"] == "pi_graph_action_inflight"
    assert second["counts"]["model_calls"] == 0

    pg.expired = True
    third = pilot_runner._run(snapshot, pg, store, client)
    assert third["status"] == "ok"
    assert third["counts"]["model_calls"] == 0
    assert third["counts"]["windows_resumed"] == 1
    assert pg.reconciled == ["revoked"]
    assert driver.facts
    assert next(iter(pg.operations.values()))["promoted"] is True


def test_build_pi_runtime_forwards_optional_rpc_limits_from_env(monkeypatch):
    captured_default: dict = {}
    captured_configured: dict = {}

    class _RecordingClient:
        def __init__(self, target):
            self._target = target

        def __call__(self, **kwargs):
            self._target.update(kwargs)
            return object()

    monkeypatch.setattr(correction_cli, "PiRpcClient", _RecordingClient(captured_default))
    correction_cli.build_pi_runtime(
        environ={"PI_RPC_TIMEOUT_SECONDS": "invalid", "PI_RPC_MAX_OUTPUT_BYTES": "-5"},
        pg=object(),
        store=object(),
        provider="anthropic",
        model="pi-test",
    )
    assert "timeout_seconds" not in captured_default
    assert "stream_idle_timeout_seconds" not in captured_default
    assert "max_output_bytes" not in captured_default
    assert "max_stream_bytes" not in captured_default

    monkeypatch.setattr(correction_cli, "PiRpcClient", _RecordingClient(captured_configured))
    correction_cli.build_pi_runtime(
        environ={
            "PI_RPC_TIMEOUT_SECONDS": "420",
            "PI_RPC_STREAM_IDLE_TIMEOUT_SECONDS": "90.5",
            "PI_RPC_MAX_OUTPUT_BYTES": "4194304",
            "PI_RPC_MAX_STREAM_BYTES": "16777216",
        },
        pg=object(),
        store=object(),
        provider="anthropic",
        model="pi-test",
    )
    assert captured_configured["timeout_seconds"] == 420.0
    assert captured_configured["stream_idle_timeout_seconds"] == 90.5
    assert captured_configured["max_output_bytes"] == 4194304
    assert captured_configured["max_stream_bytes"] == 16777216


def test_pipeline_fails_closed_without_writing_when_rpc_truncation_or_json_exhausted(monkeypatch):
    from agent_knowledge.llm_brain_core.pi_compact.extractor import PiRpcError

    monkeypatch.setattr("agent_knowledge.llm_brain_core.pi_compact.extractor.time.sleep", lambda _s: None)

    class _AlwaysTruncatedClient:
        def __init__(self) -> None:
            self.calls = 0

        def prompt(self, _message: str) -> str:
            self.calls += 1
            raise PiRpcError(
                "pi rpc assistant response truncated",
                reason_code=SafeReasonCode.PI_RPC_TRUNCATED.value,
                detail_kind="pi_rpc_stop_reason_length",
            )

    class _AlwaysBadJsonClient:
        def __init__(self) -> None:
            self.calls = 0

        def prompt(self, _message: str) -> str:
            self.calls += 1
            return '{"entities":[{"source_ordinal":0,"exact_quote":"a"}],"facts":[{"fact_id":'

    for client, expected_reason, expected_detail, expected_calls in (
        (_AlwaysTruncatedClient(), SafeReasonCode.PI_RPC_TRUNCATED.value, "pi_rpc_stop_reason_length", 4),
        (_AlwaysBadJsonClient(), SafeReasonCode.PI_RPC_INVALID_JSON.value, "pi_rpc_json_truncated", 3),
    ):
        pg, store, _default_client = pilot_runner._runtime()
        snapshot = pilot_runner._snapshot(
            (pilot_runner._record(0), pilot_runner._record(1)),
            revision=f"pilot-rev-{expected_reason}",
        )
        report = pilot_runner._run(snapshot, pg, store, client)
        assert report["status"] == "failed"
        assert report["reason_code"] == expected_reason
        assert pg.outputs == {}
        assert pg.operations == {}
        assert pg.commit_calls == 0
        assert pg.graph_actions == {}
        assert client.calls == expected_calls
        diag = report["error_diagnostics"]
        assert diag["stage"] == "extract"
        assert diag["reason_code"] == expected_reason
        assert diag["detail_kind"] == expected_detail
        assert diag["top_frame"].startswith("extractor.py:")
        if expected_reason == SafeReasonCode.PI_RPC_INVALID_JSON.value:
            assert diag["json_diag"]["length_bucket"] == "65_256"
            assert diag["json_diag"]["leading_char_class"] == "{"
            assert diag["json_diag"]["trailing_char_class"] == "punct"
            assert diag["json_diag"]["brace_balanced"] is False
            assert diag["json_diag"]["stages"]["looks_truncated"] is True


def test_pipeline_recovers_stop_reason_length_via_split_and_fails_closed_on_half_failure(monkeypatch):
    from agent_knowledge.llm_brain_core.pi_compact.extractor import PiRpcError

    monkeypatch.setattr("agent_knowledge.llm_brain_core.pi_compact.extractor.time.sleep", lambda _s: None)

    class _SplitRecoveryPilotClient:
        def __init__(self, *, fail_ordinal: int | None = None) -> None:
            self.calls = 0
            self.fail_ordinal = fail_ordinal

        def prompt(self, message: str) -> str:
            self.calls += 1
            payload = json.loads(message[message.index("{") :])
            records = payload["target_records"]
            if len(records) > 1:
                raise PiRpcError(
                    "pi rpc assistant response truncated",
                    reason_code=SafeReasonCode.PI_RPC_TRUNCATED.value,
                    detail_kind="pi_rpc_stop_reason_length",
                )
            ordinal = int(records[0]["source_ordinal"])
            if self.fail_ordinal is not None and ordinal == self.fail_ordinal:
                raise PiRpcError(
                    "pi rpc assistant response truncated",
                    reason_code=SafeReasonCode.PI_RPC_TRUNCATED.value,
                    detail_kind="pi_rpc_stop_reason_length",
                )
            quote = f"PI_EVIDENCE_{ordinal}"
            return json.dumps(
                {
                    "entities": [
                        {
                            "canonical_key": f"entity-{ordinal}",
                            "name": f"Entity {ordinal}",
                            "entity_type": "concept",
                            "summary": f"summary {ordinal}",
                            "evidence": [{"source_ordinal": ordinal, "exact_quote": quote}],
                        }
                    ],
                    "facts": [
                        {
                            "fact_id": f"fact-{ordinal}",
                            "slot_key": f"slot-{ordinal}",
                            "subject_key": f"entity-{ordinal}",
                            "predicate": "records",
                            "object_value": quote,
                            "object_entity_key": None,
                            "fact_text": f"records {quote}",
                            "slot_cardinality": "single",
                            "state_change": "asserted",
                            "prior_value_hint": None,
                            "evidence": [{"source_ordinal": ordinal, "exact_quote": quote}],
                        }
                    ],
                },
                ensure_ascii=True,
            )

    pg_ok, store_ok, _ = pilot_runner._runtime()
    snapshot_ok = pilot_runner._snapshot(
        (pilot_runner._record(0), pilot_runner._record(1)),
        revision="pilot-rev-split-ok",
    )
    ok_client = _SplitRecoveryPilotClient()
    ok_report = pilot_runner._run(snapshot_ok, pg_ok, store_ok, ok_client)
    assert ok_report["status"] == "ok"
    assert ok_report["counts"]["windows_promoted"] == 1
    assert pg_ok.commit_calls == 1
    assert len(pg_ok.outputs) == 1
    assert ok_client.calls == 4

    pg_fail, store_fail, _ = pilot_runner._runtime()
    snapshot_fail = pilot_runner._snapshot(
        (pilot_runner._record(0), pilot_runner._record(1)),
        revision="pilot-rev-split-fail",
    )
    fail_client = _SplitRecoveryPilotClient(fail_ordinal=1)
    fail_report = pilot_runner._run(snapshot_fail, pg_fail, store_fail, fail_client)
    assert fail_report["status"] == "failed"
    assert fail_report["reason_code"] == SafeReasonCode.PI_RPC_TRUNCATED.value
    assert fail_report["error_diagnostics"]["detail_kind"] == "pi_rpc_stop_reason_length"
    assert pg_fail.outputs == {}
    assert pg_fail.operations == {}
    assert pg_fail.commit_calls == 0
    assert pg_fail.graph_actions == {}

    monkeypatch.setenv("PI_RPC_MAX_SPLIT_DEPTH", "0")
    pg_nosplit, store_nosplit, _ = pilot_runner._runtime()
    no_split_client = _SplitRecoveryPilotClient()
    nosplit_report = pilot_runner._run(
        pilot_runner._snapshot(
            (pilot_runner._record(0), pilot_runner._record(1)),
            revision="pilot-rev-nosplit",
        ),
        pg_nosplit,
        store_nosplit,
        no_split_client,
    )
    assert nosplit_report["status"] == "failed"
    assert no_split_client.calls == 3


def test_pipeline_json_preamble_recovery_and_safe_malformed_diagnostics(monkeypatch):
    monkeypatch.setattr("agent_knowledge.llm_brain_core.pi_compact.extractor.time.sleep", lambda _s: None)

    class _PreambleJsonClient:
        def __init__(self) -> None:
            self.calls = 0

        def prompt(self, _message: str) -> str:
            self.calls += 1
            return (
                '<think>Evaluating "context" and {"entities":[]}</think>\n'
                'Note: skipped "irrelevant" items.\n'
                + json.dumps(
                    {
                        "entities": [
                            {
                                "canonical_key": "entity-0",
                                "name": "Entity 0",
                                "entity_type": "concept",
                                "summary": "summary 0",
                                "evidence": [{"source_ordinal": 0, "exact_quote": "PI_EVIDENCE_0"}],
                            }
                        ],
                        "facts": [
                            {
                                "fact_id": "fact-0",
                                "slot_key": "slot-0",
                                "subject_key": "entity-0",
                                "predicate": "records",
                                "object_value": "PI_EVIDENCE_0",
                                "object_entity_key": None,
                                "fact_text": "records PI_EVIDENCE_0",
                                "slot_cardinality": "single",
                                "state_change": "asserted",
                                "prior_value_hint": None,
                                "evidence": [{"source_ordinal": 0, "exact_quote": "PI_EVIDENCE_0"}],
                            }
                        ],
                    },
                    ensure_ascii=True,
                )
                + '\nFooter: "complete".'
            )

    pg_ok, store_ok, _ = pilot_runner._runtime()
    ok_client = _PreambleJsonClient()
    ok_report = pilot_runner._run(
        pilot_runner._snapshot((pilot_runner._record(0),), revision="pilot-rev-json-preamble-ok"),
        pg_ok,
        store_ok,
        ok_client,
    )
    assert ok_report["status"] == "ok"
    assert ok_report["counts"]["windows_promoted"] == 1
    assert ok_client.calls == 1
    assert pg_ok.commit_calls == 1

    class _LeakyMalformedClient:
        def __init__(self) -> None:
            self.calls = 0

        def prompt(self, _message: str) -> str:
            self.calls += 1
            return (
                'Draft SECRET_BODY_TOKEN_XYZ /Users/alice/raw.jsonl: '
                '{"entities":[],"facts":[]} '
                'Revised: {"entities":[{"k":"v"}],"facts":[]}'
            )

    pg_fail, store_fail, _ = pilot_runner._runtime()
    fail_client = _LeakyMalformedClient()
    fail_report = pilot_runner._run(
        pilot_runner._snapshot((pilot_runner._record(0),), revision="pilot-rev-json-malformed-diag"),
        pg_fail,
        store_fail,
        fail_client,
    )
    assert fail_report["status"] == "failed"
    assert fail_report["reason_code"] == SafeReasonCode.PI_RPC_INVALID_JSON.value
    assert fail_client.calls == 3
    assert pg_fail.outputs == {}
    assert pg_fail.commit_calls == 0
    diag = fail_report["error_diagnostics"]
    assert diag["detail_kind"] == "pi_rpc_json_malformed"
    json_diag = diag["json_diag"]
    assert json_diag["length_bucket"] == "65_256"
    assert json_diag["leading_char_class"] == "x"
    assert json_diag["trailing_char_class"] == "}"
    assert json_diag["balanced_brace_count"] == 2
    assert json_diag["parsed_object_count"] == 2
    assert json_diag["schema_object_count"] == 2
    assert json_diag["brace_balanced"] is True
    assert all(isinstance(v, bool) for v in json_diag["stages"].values())
    serialized = _dump(fail_report)
    assert "SECRET_BODY_TOKEN_XYZ" not in serialized
    assert "/Users/alice" not in serialized


def test_completeness_verifier_separates_graph_promoted_pg_only_and_missing_on_pilot_fakes():
    from agent_knowledge.llm_brain_core.pi_compact.completeness import verify_pi_completeness

    pg, store, client = pilot_runner._runtime()
    promoted_snapshot = pilot_runner._snapshot(
        (pilot_runner._record(0), pilot_runner._record(1)),
        revision="pilot-rev-complete",
    )
    promoted_report = pilot_runner._run(promoted_snapshot, pg, store, client)
    assert promoted_report["status"] == "ok"
    assert promoted_report["promotion_stage"] == "graph_promoted"
    assert promoted_report["pg_committed"] is True

    pg_only_session = "sha256:" + "c" * 64
    pg_only_snapshot = pilot_runner._snapshot(
        (pilot_runner._record(0), pilot_runner._record(1)),
        revision="pilot-rev-pg-only",
    )
    pg_only_snapshot["attestation"]["session_id_hash"] = pg_only_session
    pg_only_window = pilot_runner.canonical_window(
        pilot_runner.slicer.slice_source_stream(
            records=pilot_runner.load_source_snapshot(pg_only_snapshot)[1],
            attestation=pilot_runner.load_source_snapshot(pg_only_snapshot)[0],
            project=pilot_runner._PROJECT,
            provider=pilot_runner._PROVIDER,
            session_id_hash=pg_only_session,
            source_locator_hash=pilot_runner._LOCATOR,
            redaction_version=pilot_runner._REDACTION_VERSION,
            committed_cursor=None,
            budget_bytes=pilot_runner.DEFAULT_BUDGET_BYTES,
        ).windows[0],
        project=pilot_runner._PROJECT,
        session_id_hash=pg_only_session,
        source_locator_hash=pilot_runner._LOCATOR,
    )
    pg_only_lease = pg.acquire_fenced_pi_lease(
        pilot_runner._PROJECT,
        pg_only_session,
        "pilot-worker",
        pilot_runner.DEFAULT_TTL_SECONDS,
        version_key=pg.version,
        generation=pg.generation,
    )
    pg_only_op = "sha256:" + "d" * 64
    pg.outputs[(pg_only_op, pg_only_window.window_id)] = (
        type(
            "_Result",
            (),
            {"operation_id": pg_only_op, "window_id": pg_only_window.window_id, "entities": (), "facts": ()},
        )(),
        "pilot-rev-pg-only",
    )
    pg.windows[(pg_only_op, pg_only_window.window_id)] = pg_only_window
    pg.commit_fenced_pi_window(
        pg_only_lease, pg_only_window.window_id, pg_only_op, pg_only_window.end_cursor
    )

    missing_session = "sha256:" + "e" * 64

    complete_only = verify_pi_completeness(
        project=pilot_runner._PROJECT,
        target_session_hashes=[pilot_runner._SESSION],
        pg=pg,
        store=store,
        require_timeline=False,
    )
    assert complete_only["status"] == "complete"
    assert complete_only["complete"] is True
    assert complete_only["counts"]["graph_promoted_complete"] == 1
    assert complete_only["counts"]["pg_only"] == 0

    mixed = verify_pi_completeness(
        project=pilot_runner._PROJECT,
        target_session_hashes=[pilot_runner._SESSION, pg_only_session, missing_session],
        pg=pg,
        store=store,
        require_timeline=False,
    )
    assert mixed["status"] == "partial"
    assert mixed["complete"] is False
    assert mixed["counts"]["target_sessions"] == 3
    assert mixed["counts"]["graph_promoted_complete"] == 1
    assert mixed["counts"]["pg_only"] == 1
    assert mixed["counts"]["missing_from_pg"] == 1
    assert mixed["counts"]["missing_from_neo4j"] == 2
    assert mixed["counts"]["unresolved_total"] == 2
    assert "pg_only_sessions_remain" in mixed["reason_codes"]
    assert "missing_from_pg" in mixed["reason_codes"]
    serialized = _dump(mixed)
    assert pilot_runner._SESSION not in serialized
    assert pg_only_session not in serialized
    assert missing_session not in serialized


def test_pipeline_env_split_depth_8_reaches_leaf_and_fails_closed_without_writes(monkeypatch):
    from agent_knowledge.llm_brain_core.pi_compact.extractor import PiRpcError

    monkeypatch.setattr("agent_knowledge.llm_brain_core.pi_compact.extractor.time.sleep", lambda _s: None)
    monkeypatch.setenv("PI_RPC_MAX_SPLIT_DEPTH", "8")

    class _AlwaysTruncatedDepthClient:
        def __init__(self) -> None:
            self.calls = 0
            self.saw_single_record_prompt = False

        def prompt(self, message: str) -> str:
            self.calls += 1
            _head, _sep, payload_text = message.partition("\n")
            payload = json.loads(payload_text)
            if len(payload["target_records"]) == 1:
                self.saw_single_record_prompt = True
            raise PiRpcError(
                "pi rpc assistant response truncated",
                reason_code=SafeReasonCode.PI_RPC_TRUNCATED.value,
                detail_kind="pi_rpc_stop_reason_length",
            )

    pg, store, _ = pilot_runner._runtime()
    snapshot = pilot_runner._snapshot(
        tuple(pilot_runner._record(index) for index in range(65)),
        revision="pilot-rev-depth-8",
    )
    client = _AlwaysTruncatedDepthClient()
    report = pilot_runner._run(snapshot, pg, store, client)

    assert report["status"] == "failed"
    assert report["reason_code"] == SafeReasonCode.PI_RPC_TRUNCATED.value
    diagnostics = report["error_diagnostics"]
    assert diagnostics["detail_kind"] == "pi_rpc_stop_reason_length"
    assert diagnostics["expected_count"] == 8
    assert diagnostics["actual_count"] == 6
    assert client.calls == 9
    assert client.saw_single_record_prompt is True
    assert pg.outputs == {}
    assert pg.operations == {}
    assert pg.commit_calls == 0
    assert pg.graph_actions == {}


def test_pipeline_schema_and_public_safety_detail_kinds_are_safe_and_write_nothing(monkeypatch):
    monkeypatch.setattr("agent_knowledge.llm_brain_core.pi_compact.extractor.time.sleep", lambda _s: None)

    def unsafe_payload() -> str:
        return json.dumps(
            {
                "entities": [],
                "facts": [
                    {
                        "fact_id": "unsafe-fact",
                        "slot_key": "unsafe-slot",
                        "subject_key": "unsafe-subject",
                        "predicate": "contains",
                        "object_value": "unsafe",
                        "object_entity_key": None,
                        "fact_text": "credential API_KEY: s3cr3t",
                        "slot_cardinality": "single",
                        "state_change": "asserted",
                        "prior_value_hint": None,
                        "evidence": [{"source_ordinal": 0, "exact_quote": "PI_EVIDENCE_0"}],
                    }
                ],
            },
            ensure_ascii=True,
        )

    class _StaticClient:
        def __init__(self, response: str) -> None:
            self.response = response
            self.calls: list[str] = []

        def prompt(self, message: str) -> str:
            self.calls.append(message)
            return self.response

    cases = [
        (_StaticClient('{"entities":[],"facts":"invalid"}'), "pi_rpc_schema_type_mismatch", 1),
        (_StaticClient(unsafe_payload()), "pi_rpc_public_safety_rejected", 2),
    ]

    for client, expected_detail, expected_calls in cases:
        pg, store, _ = pilot_runner._runtime()
        snapshot = pilot_runner._snapshot(
            (pilot_runner._record(0),),
            revision=f"pilot-rev-{expected_detail}",
        )
        report = pilot_runner._run(snapshot, pg, store, client)
        assert report["status"] == "failed"
        assert report["reason_code"] == SafeReasonCode.PI_RPC_INVALID_OUTPUT.value
        diagnostics = report["error_diagnostics"]
        assert diagnostics["detail_kind"] == expected_detail
        assert len(client.calls) == expected_calls
        assert pg.outputs == {}
        assert pg.operations == {}
        assert pg.commit_calls == 0
        assert pg.graph_actions == {}
        assert "s3cr3t" not in repr(report)
