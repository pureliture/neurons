"""Neo4j write preflight must precede every PG/store/client touch."""

from __future__ import annotations

import pytest

from agent_knowledge.llm_brain_core.pi_compact.correction import (
    correct_fact,
    resume_corrections,
)
from agent_knowledge.llm_brain_core.pi_compact.correction_cli import (
    build_pi_runtime,
    run_graph_fact_correction,
    run_pi_window_pipeline,
)
from agent_knowledge.llm_brain_core.pi_compact.couchdb_backfill import (
    run_couchdb_pi_backfill,
)


class _Untouchable:
    def __getattr__(self, name: str) -> None:
        raise AssertionError(f"runtime touched before preflight: {name}")


_ENTRIES = (
    lambda f: correct_fact(
        pg=f, store=f, project="neurons", fact_id="fact",
        support_ids=("support",), correction_id="correction",
    ),
    lambda f: resume_corrections(
        pg=f, store=f, project="neurons",
        session_id_hash="sha256:" + "1" * 64, lease=f,
    ),
    lambda f: run_pi_window_pipeline(
        pg=f, store=f, client=f, snapshot={}, project="neurons",
    ),
    lambda f: build_pi_runtime(
        environ={"LLM_BRAIN_GRAPH_STORE": "pg"}, pg=f, store=f, client=f,
    ),
    lambda f: run_couchdb_pi_backfill(
        source_store=f, pg=f, store=f, client=f, project="neurons",
    ),
)


@pytest.mark.parametrize(
    "entry", _ENTRIES,
    ids=("correct_fact", "resume_corrections", "window_pipeline", "runtime", "backfill"),
)
def test_pg_graph_store_blocks_before_runtime_contact(monkeypatch, entry) -> None:
    monkeypatch.setenv("LLM_BRAIN_GRAPH_STORE", "pg")
    with pytest.raises(RuntimeError, match="neo4j writes disabled"):
        entry(_Untouchable())


def test_graph_fact_correction_dry_run_allowed(monkeypatch) -> None:
    monkeypatch.setenv("LLM_BRAIN_GRAPH_STORE", "pg")
    fake = _Untouchable()
    report = run_graph_fact_correction(
        project="neurons", fact_id="fact", support_ids=("support",),
        pg=fake, store=fake, client=fake, dry_run=True,
    )
    assert report["status"] == "dry_run"


def test_injected_environ_blocks_without_process_env(monkeypatch) -> None:
    monkeypatch.delenv("LLM_BRAIN_GRAPH_STORE", raising=False)
    fake = _Untouchable()
    injected = {"LLM_BRAIN_GRAPH_STORE": "pg"}
    with pytest.raises(RuntimeError, match="neo4j writes disabled"):
        build_pi_runtime(environ=injected, pg=fake, store=fake, client=fake)
    with pytest.raises(RuntimeError, match="neo4j writes disabled"):
        run_couchdb_pi_backfill(
            source_store=fake, pg=fake, store=fake, client=fake, environ=injected,
        )
