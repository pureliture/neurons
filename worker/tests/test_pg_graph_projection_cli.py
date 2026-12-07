"""Outbox CLI must not report failed projection as a successful cron run."""
from __future__ import annotations

from unittest.mock import patch

from agent_knowledge.llm_brain_core.runtime_graph import GRAPH_BACKEND_UNAVAILABLE_MESSAGE
from agent_knowledge.postgres_store.graph_projection_cli import main


def test_once_reports_failed_claims_and_exits_nonzero(monkeypatch, capsys):
    monkeypatch.setenv("NEURON_LBRAIN_PGVECTOR_DSN", "postgresql://test-only/unused")

    class Worker:
        last_batch_failed = 1

        def __init__(self, **_kwargs):
            pass

        def run_once(self):
            return 2

    with patch("agent_knowledge.postgres_store.graph_projection_cli.PgVectorStore"), patch(
        "agent_knowledge.postgres_store.graph_projection_cli.build_graph_adapter_from_env"
    ) as build_graph, patch(
        "agent_knowledge.postgres_store.graph_projection_cli.GraphProjectionWorker", Worker
    ):
        assert main(["--once"]) == 1
    build_graph.assert_called_once_with(enable_flag=True, required_flag=True)
    output = capsys.readouterr().out
    assert "claimed 2" in output and "failed 1" in output


def test_once_clean_batch_succeeds(monkeypatch, capsys):
    monkeypatch.setenv("NEURON_LBRAIN_PGVECTOR_DSN", "postgresql://test-only/unused")

    class Worker:
        last_batch_failed = 0

        def __init__(self, **_kwargs):
            pass

        def run_once(self):
            return 1

    with patch("agent_knowledge.postgres_store.graph_projection_cli.PgVectorStore"), patch(
        "agent_knowledge.postgres_store.graph_projection_cli.build_graph_adapter_from_env"
    ), patch("agent_knowledge.postgres_store.graph_projection_cli.GraphProjectionWorker", Worker):
        assert main(["--once"]) == 0
    assert "failed 0" in capsys.readouterr().out


def test_once_stale_completion_exits_nonzero(monkeypatch, capsys):
    monkeypatch.setenv("NEURON_LBRAIN_PGVECTOR_DSN", "postgresql://test-only/unused")

    class Worker:
        last_batch_failed = 0
        last_batch_stale = 1

        def __init__(self, **_kwargs):
            pass

        def run_once(self):
            return 1

    with patch("agent_knowledge.postgres_store.graph_projection_cli.PgVectorStore"), patch(
        "agent_knowledge.postgres_store.graph_projection_cli.build_graph_adapter_from_env"
    ), patch("agent_knowledge.postgres_store.graph_projection_cli.GraphProjectionWorker", Worker):
        assert main(["--once"]) == 1
    output = capsys.readouterr().out
    assert "failed 0" in output and "stale 1" in output


def test_retry_dead_letters_requires_source_ids(monkeypatch, capsys):
    monkeypatch.setenv("NEURON_LBRAIN_PGVECTOR_DSN", "postgresql://test-only/unused")

    with patch("agent_knowledge.postgres_store.graph_projection_cli.PgVectorStore"), patch(
        "agent_knowledge.postgres_store.graph_projection_cli.GraphProjectionWorker"
    ):
        assert main(["--once", "--retry-dead-letters"]) == 2
    err = capsys.readouterr().err
    assert "requires --source-ids" in err


def test_retry_dead_letters_with_source_ids_resets_and_runs(monkeypatch, capsys):
    monkeypatch.setenv("NEURON_LBRAIN_PGVECTOR_DSN", "postgresql://test-only/unused")

    class Store:
        def __init__(self, **_kwargs):
            pass
        def reset_graph_projection_dead_letters(self, *, source_ids=None):
            assert source_ids == ["src_a", "src_b"]
            return 2

    class Worker:
        last_batch_failed = 0

        def __init__(self, **_kwargs):
            pass

        def run_once(self):
            return 2

    with patch("agent_knowledge.postgres_store.graph_projection_cli.PgVectorStore", Store), patch(
        "agent_knowledge.postgres_store.graph_projection_cli.build_graph_adapter_from_env"
    ), patch("agent_knowledge.postgres_store.graph_projection_cli.GraphProjectionWorker", Worker):
        assert main(["--once", "--retry-dead-letters", "--source-ids", "src_a,src_b"]) == 0
    out = capsys.readouterr().out
    assert "reset 2 dead-letter" in out


def test_retry_dead_letters_required_backend_fails_before_pg_mutation(monkeypatch, capsys):
    # required graph consumption must abort before PG connect, dead-letter
    # reset, or an outbox lease claim; no data may change on this path.
    monkeypatch.delenv("LLM_BRAIN_GRAPH_ENABLED", raising=False)
    touched: list[str] = []

    class Store:
        def __init__(self, **_kwargs):
            touched.append("pg_connect")

        def reset_graph_projection_dead_letters(self, *, source_ids=None):
            touched.append("dead_letter_reset")
            return 1

    class Worker:
        def __init__(self, **_kwargs):
            touched.append("worker_claim")

        def run_once(self):
            touched.append("run_once")
            return 0

    with patch("agent_knowledge.postgres_store.graph_projection_cli.PgVectorStore", Store), patch(
        "agent_knowledge.postgres_store.graph_projection_cli.GraphProjectionWorker", Worker
    ):
        # The CLI checks the DSN before reaching the Graph boundary; supply a
        # non-secret test DSN so the required factory failure is what we assert.
        assert (
            main(
                [
                    "--once",
                    "--pg-dsn",
                    "postgresql://test-only/unused",
                    "--retry-dead-letters",
                    "--source-ids",
                    "src_a",
                ]
            )
            == 1
        )

    captured = capsys.readouterr()
    assert (
        f"error: failed to build graph adapter: {GRAPH_BACKEND_UNAVAILABLE_MESSAGE}"
        in captured.err
    )
    assert captured.out == ""
    assert touched == []
