from __future__ import annotations

import json

from agent_knowledge.llm_brain_core.bulk_semantic_trigger_cli import (
    main,
    run_bulk_semantic_trigger,
)


def test_bulk_semantic_trigger_dry_run_reports_bounded_plan_without_child_call(tmp_path):
    report = run_bulk_semantic_trigger(
        ledger_path=tmp_path / "ledger.sqlite3",
        runtime_dir=tmp_path / "runtime",
        limit=17,
        execute=False,
        bulk_main=_exploding_child,
    )

    rendered = json.dumps(report, sort_keys=True)
    assert report["status"] == "dry_run"
    assert report["mutation_performed"] is False
    assert report["network_used"] is False
    assert report["plan"]["bounded"] is True
    assert report["plan"]["limit"] == 17
    assert report["plan"]["child_command"] == "couchdb-graph-bulk-semantic"
    assert report["plan"]["runtime_lock"] == "graph-project.lock"
    assert report["raw_paths_printed"] is False
    assert str(tmp_path) not in rendered


def test_bulk_semantic_trigger_execute_calls_child_with_lock_and_redacted_plan(tmp_path):
    calls: list[list[str]] = []

    def _child(argv):  # type: ignore[no-untyped-def]
        calls.append(list(argv or []))
        print(
            json.dumps(
                {
                    "schema_version": "child.bulk",
                    "status": "ok",
                    "projection": {"materialized": 2, "projected": 2, "failed": 0},
                    "semantic": {
                        "entities_written": 5,
                        "relations_written": 3,
                        "llm_batches": 1,
                    },
                }
            )
        )
        return 0

    report = run_bulk_semantic_trigger(
        ledger_path=tmp_path / "ledger.sqlite3",
        runtime_dir=tmp_path / "runtime",
        limit=3,
        project="neurons",
        provider="codex",
        max_projects=5,
        execute=True,
        trial_neo4j_writer=True,
        bulk_main=_child,
    )

    assert report["status"] == "ok"
    assert report["mutation_performed"] is True
    assert report["network_used"] is True
    assert len(calls) == 1
    argv = calls[0]
    assert ["--limit", "3"] == argv[2:4]
    assert "--runtime-dir" in argv
    assert "--max-projects" in argv
    # bulk lane never runs Graphiti per-session entity extraction.
    assert "--enable-graph" not in argv
    assert "--extract-entities" not in argv
    # per-call sizing is child<-env authority unless explicitly forwarded.
    assert "--max-sessions-per-call" not in argv
    assert "--max-session-chars" not in argv
    assert "neurons" not in json.dumps(report, sort_keys=True)



def test_bulk_semantic_trigger_forwards_full_input_flags(tmp_path):
    calls: list[list[str]] = []

    def _child(argv):  # type: ignore[no-untyped-def]
        calls.append(list(argv or []))
        print(json.dumps({"status": "ok", "projection": {"materialized": 0}, "semantic": {}}))
        return 0

    report = run_bulk_semantic_trigger(
        ledger_path=tmp_path / "ledger.sqlite3",
        runtime_dir=tmp_path / "runtime",
        limit=1,
        execute=True,
        trial_neo4j_writer=True,
        deferred_jsonl=str(tmp_path / "deferred.jsonl"),
        full_input_policy_version="full-input.v1",
        privacy_forbidden_markers=("PRIVATE",),
        stream_mode=True,
        bulk_main=_child,
    )
    assert report["status"] == "ok"
    argv = calls[0]
    assert ["--deferred-jsonl", str(tmp_path / "deferred.jsonl")] == argv[argv.index("--deferred-jsonl"):argv.index("--deferred-jsonl") + 2]
    assert "--full-input-policy-version" in argv
    assert "--trial-neo4j-writer" in argv
    assert "--privacy-forbidden-marker" in argv
    assert "--stream-mode" in argv
    assert "PRIVATE" in argv

def test_bulk_semantic_trigger_forwards_optional_per_call_caps_when_set(tmp_path):
    calls: list[list[str]] = []

    def _child(argv):  # type: ignore[no-untyped-def]
        calls.append(list(argv or []))
        print(json.dumps({"schema_version": "child.bulk", "status": "ok"}))
        return 0

    run_bulk_semantic_trigger(
        ledger_path=tmp_path / "ledger.sqlite3",
        runtime_dir=tmp_path / "runtime",
        max_sessions_per_call=7,
        max_session_chars=900,
        execute=True,
        trial_neo4j_writer=True,
        bulk_main=_child,
    )

    argv = calls[0]
    assert ["--max-sessions-per-call", "7"] == argv[argv.index("--max-sessions-per-call"):argv.index("--max-sessions-per-call") + 2]
    assert ["--max-session-chars", "900"] == argv[argv.index("--max-session-chars"):argv.index("--max-session-chars") + 2]


def test_bulk_semantic_trigger_already_running_is_not_counted_as_mutation(tmp_path):
    def _child(argv):  # type: ignore[no-untyped-def]
        _ = argv
        print(json.dumps({"schema_version": "child.bulk", "status": "already_running"}))
        return 0

    report = run_bulk_semantic_trigger(
        ledger_path=tmp_path / "ledger.sqlite3",
        runtime_dir=tmp_path / "runtime",
        execute=True,
        trial_neo4j_writer=True,
        bulk_main=_child,
    )

    assert report["status"] == "already_running"
    assert report["mutation_performed"] is False
    assert report["network_used"] is False


def test_bulk_semantic_trigger_failed_child_returns_failed_status(tmp_path):
    def _child(argv):  # type: ignore[no-untyped-def]
        _ = argv
        print(json.dumps({"schema_version": "child.bulk", "status": "failed"}))
        return 1

    report = run_bulk_semantic_trigger(
        ledger_path=tmp_path / "ledger.sqlite3",
        runtime_dir=tmp_path / "runtime",
        execute=True,
        trial_neo4j_writer=True,
        bulk_main=_child,
    )

    assert report["status"] == "failed"
    assert report["step"]["exit_code"] == 1


def test_bulk_semantic_trigger_partial_write_then_failure_still_reports_side_effects(tmp_path):
    # 부분 write 후 child가 실패(status=failed, exit 1)해도 실제 기록 신호가 있으면
    # mutation/network를 거짓 음성으로 숨기지 않는다.
    def _child(argv):  # type: ignore[no-untyped-def]
        _ = argv
        print(
            json.dumps(
                {
                    "schema_version": "child.bulk",
                    "status": "failed",
                    "projection": {"materialized": 1, "projected": 1, "failed": 2},
                    "semantic": {
                        "entities_written": 4,
                        "relations_written": 0,
                        "llm_batches": 1,
                    },
                }
            )
        )
        return 1

    report = run_bulk_semantic_trigger(
        ledger_path=tmp_path / "ledger.sqlite3",
        runtime_dir=tmp_path / "runtime",
        execute=True,
        trial_neo4j_writer=True,
        bulk_main=_child,
    )

    assert report["status"] == "failed"
    assert report["mutation_performed"] is True
    assert report["network_used"] is True


def test_bulk_semantic_trigger_ok_with_zero_writes_reports_no_side_effects(tmp_path):
    # status=ok이지만 0건 write면 mutation/network를 거짓 양성으로 보고하지 않는다.
    def _child(argv):  # type: ignore[no-untyped-def]
        _ = argv
        print(
            json.dumps(
                {
                    "schema_version": "child.bulk",
                    "status": "ok",
                    "projection": {"materialized": 0, "projected": 0, "failed": 0},
                    "semantic": {
                        "entities_written": 0,
                        "relations_written": 0,
                        "llm_batches": 0,
                    },
                }
            )
        )
        return 0

    report = run_bulk_semantic_trigger(
        ledger_path=tmp_path / "ledger.sqlite3",
        runtime_dir=tmp_path / "runtime",
        execute=True,
        trial_neo4j_writer=True,
        bulk_main=_child,
    )

    assert report["status"] == "ok"
    assert report["mutation_performed"] is False
    assert report["network_used"] is False


def _exploding_child(argv):  # type: ignore[no-untyped-def]
    _ = argv
    raise AssertionError("child command should not be called")


def test_bulk_semantic_trigger_execute_without_writer_is_structured_and_child_free(tmp_path):
    secret = "SECRET-TOKEN-9f3a"
    ledger = tmp_path / "ledger.sqlite3"
    runtime = tmp_path / "runtime"

    report = run_bulk_semantic_trigger(
        ledger_path=ledger,
        runtime_dir=runtime,
        limit=7,
        project="SECRET-PROJECT-9f3a",
        provider="SECRET-PROVIDER-9f3a",
        couchdb_password_env="SECRET_PASSWORD_ENV",
        privacy_forbidden_markers=(secret,),
        execute=True,
        bulk_main=_exploding_child,
    )

    assert report["status"] == "failed"
    assert report["mutation_performed"] is False
    assert report["network_used"] is False
    assert report["raw_paths_printed"] is False
    assert report["step"]["stderr_present"] is False
    rendered = json.dumps(report, sort_keys=True)
    assert "Traceback" not in rendered
    assert str(tmp_path) not in rendered
    assert secret not in rendered
    assert "SECRET-PROJECT-9f3a" not in rendered
    assert "SECRET-PROVIDER-9f3a" not in rendered
    assert "SECRET_PASSWORD_ENV" not in rendered
    assert not ledger.exists()
    assert not runtime.exists()


def test_bulk_semantic_trigger_cli_without_writer_prints_failed_json_and_nonzero(
    monkeypatch, tmp_path, capsys
):
    monkeypatch.delenv("LLM_BRAIN_BULK_TRIAL_NEO4J_WRITER", raising=False)
    ledger = tmp_path / "ledger.sqlite3"
    runtime = tmp_path / "runtime"
    secret = "RAW-MARKER-9f3a"

    rc = main([
        "--ledger", str(ledger),
        "--runtime-dir", str(runtime),
        "--execute",
        "--project", "SECRET-PROJECT-9f3a",
        "--privacy-forbidden-marker", secret,
    ])
    captured = capsys.readouterr()

    assert rc == 1
    assert captured.err == ""
    report = json.loads(captured.out)
    assert report["status"] == "failed"
    assert report["mutation_performed"] is False
    assert report["network_used"] is False
    assert report["raw_paths_printed"] is False
    assert "Traceback" not in captured.out
    assert str(tmp_path) not in captured.out
    assert secret not in captured.out
    assert "SECRET-PROJECT-9f3a" not in captured.out
    assert not ledger.exists()
    assert not runtime.exists()
