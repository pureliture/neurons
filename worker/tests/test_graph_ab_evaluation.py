"""Graph vs PG-only A/B harness: aggregate math + privacy guarantees.

Fake stores only — no datastore, no network. Secret-looking strings are
planted in hit bodies/identifiers; the serialized report must never contain
them.
"""

from __future__ import annotations

import json
import re
from types import SimpleNamespace

import pytest

from agent_knowledge.evaluation.cli import (
    _legacy_hits,
    _parse_configs,
    build_legacy_adapter_from_env,
    build_model_judge_from_env,
)
from agent_knowledge.evaluation.cli import main as cli_main
from agent_knowledge.evaluation.core import (
    LEGACY_TREATMENT_CONFIG,
    SUPPORTED_CONFIGS,
    EvaluationError,
    QueryInput,
    assert_aggregate_only,
    load_queries,
    make_model_graded_judge,
    parse_graded_scores,
    run_evaluation,
)

SECRET_BODY = "SECRET_SESSION_BODY_DO_NOT_LEAK_7f3a"
SECRET_HASH = "sha256:" + "ab" * 32


def _hit(memory_id: str, score: float) -> dict:
    return {
        "memory_id": memory_id,
        "score": score,
        "summary": SECRET_BODY,
        "snippet": SECRET_BODY,
        "content_hash": SECRET_HASH,
        "session_id_hash": SECRET_HASH,
    }


class _FakeStore:
    """config name -> {query: hits}; a query may map to an exception."""

    def __init__(self, table: dict[str, dict[str, object]]):
        self.table = table
        self.calls: list[str] = []

    def search(self, query: str, brain_id: str, limit_k: int) -> list[dict]:
        self.calls.append(query)
        result = self.table[query]
        if isinstance(result, Exception):
            raise result
        return list(result)  # type: ignore[arg-type]


def _clock_sequence(*values: float):
    it = iter(values)
    return lambda: next(it)


def _queries(*texts: str) -> list[QueryInput]:
    return [QueryInput(query=t, brain_id="/project/demo") for t in texts]


def test_aggregate_overlap_unique_and_stats():
    pg = _FakeStore(
        {
            "q1": [_hit("a", 0.9), _hit("b", 0.5), _hit("c", 0.1)],
            "q2": [_hit("a", 0.8)],
        }
    )
    graph = _FakeStore(
        {
            "q1": [_hit("a", 0.9), _hit("b", 0.5), _hit("d-graph-only", 0.7)],
            "q2": RuntimeError("boom with SECRET_SESSION_BODY_DO_NOT_LEAK_7f3a inside"),
        }
    )
    report = run_evaluation(
        _queries("q1", "q2"),
        {"pg_only": pg.search, "pg_plus_graph": graph.search},
        limit_k=3,
        clock=_clock_sequence(0.0, 0.1, 0.1, 0.1, 10.0, 10.3, 10.3, 10.3),
    )

    # per-config aggregates
    pg_agg = report["configs"]["pg_only"]
    assert pg_agg["returned"] == {"count": 2, "mean": 2.0, "p50": 2.0, "max": 3.0, "total": 4}
    assert pg_agg["score"]["mean"] == pytest.approx((0.9 + 0.5 + 0.1 + 0.8) / 4)
    assert pg_agg["score"]["p50"] == pytest.approx(0.65)
    assert pg_agg["errors"] == 0
    assert pg_agg["relevance"] is None

    graph_agg = report["configs"]["pg_plus_graph"]
    assert graph_agg["queries_succeeded"] == 1
    assert graph_agg["errors"] == 1
    assert graph_agg["error_rate"] == 0.5
    # exception message never surfaces; only the type name
    assert graph_agg["error_types"] == {"RuntimeError": 1}
    assert graph_agg["latency_ms"]["p50"] == 150.0  # latencies [300ms, 0ms] -> interpolated p50

    # paired comparison over q1 only (q2 errored on graph side)
    cmp = report["comparison"]
    assert cmp["queries_compared"] == 1
    assert cmp["overlap_at_k_mean"] == pytest.approx(2 / 3)
    assert cmp["jaccard_at_k_mean"] == pytest.approx(2 / 4)
    assert cmp["base_recall_at_k_mean"] == pytest.approx(2 / 3)
    assert cmp["treatment_unique_rate_mean"] == pytest.approx(1 / 3)
    assert cmp["base_unique_rate_mean"] == pytest.approx(1 / 3)
    assert cmp["treatment_only_total"] == 1
    assert cmp["union_total"] == 4
    assert cmp["treatment_unique_share_of_union"] == pytest.approx(0.25)
    assert report["query_count"] == 2
    assert report["limit_k"] == 3


def test_report_never_contains_bodies_or_identifiers():
    store = _FakeStore({"q": [_hit("mem-secret-id", 0.5), _hit("other", 0.25)]})
    report = run_evaluation(_queries("q"), {"pg_only": store.search}, limit_k=5)
    serialized = json.dumps(report, ensure_ascii=False)
    assert SECRET_BODY not in serialized
    assert SECRET_HASH not in serialized
    assert "mem-secret-id" not in serialized
    assert '"memory_id"' not in serialized
    assert '"summary"' not in serialized
    assert '"query": "q"' not in serialized  # query text not echoed
    assert_aggregate_only(report)  # no raise


def test_assert_aggregate_only_rejects_forbidden_key_and_hash():
    with pytest.raises(EvaluationError):
        assert_aggregate_only({"configs": {"pg_only": {"memory_id": "x"}}})
    with pytest.raises(EvaluationError):
        assert_aggregate_only({"configs": {"pg_only": {"mean": SECRET_HASH}}})


def test_internal_judge_relevance_aggregate_only():
    store = _FakeStore({"q": [_hit("a", 0.9), _hit("b", 0.1)]})

    def judge(query, hits):
        assert all(h["summary"] == SECRET_BODY for h in hits)  # in-process only
        return [1.0, 0.0]

    report = run_evaluation(
        _queries("q"), {"pg_only": store.search}, limit_k=5, judge=judge
    )
    assert report["judge"] == "internal"
    relevance = report["configs"]["pg_only"]["relevance"]
    assert relevance["count"] == 2
    assert relevance["mean"] == pytest.approx(0.5)


def test_single_config_has_no_comparison():
    store = _FakeStore({"q": [_hit("a", 1.0)]})
    report = run_evaluation(_queries("q"), {"pg_only": store.search}, limit_k=5)
    assert report["comparison"] is None
    assert report["configs"]["pg_only"]["latency_ms"]["count"] == 1


def test_anonymous_hits_count_but_never_overlap():
    def anon(query, brain_id, limit_k):
        return [{"score": 0.5, "summary": SECRET_BODY}]

    report = run_evaluation(
        _queries("q"), {"pg_only": anon, "pg_plus_graph": anon}, limit_k=5
    )
    assert report["configs"]["pg_only"]["returned"]["total"] == 1
    cmp = report["comparison"]
    assert cmp["overlap_at_k_mean"] == 0.0
    assert cmp["treatment_unique_rate_mean"] == 1.0


def test_load_queries_validation():
    parsed = load_queries(
        {"queries": ["alpha", {"query": "beta", "project": "demo"}]},
        default_project="fallback",
    )
    assert [q.brain_id for q in parsed] == ["/project/fallback", "/project/demo"]
    with pytest.raises(EvaluationError):
        load_queries([], default_project="x")
    with pytest.raises(EvaluationError):
        load_queries([{"query": "  "}], default_project="x")
    with pytest.raises(EvaluationError):
        load_queries([{"brain_id": "/other/x", "query": "q"}])
    with pytest.raises(EvaluationError):
        load_queries(["q"] * 501, default_project="x")


def test_run_evaluation_rejects_bad_inputs():
    store = _FakeStore({"q": []})
    with pytest.raises(EvaluationError):
        run_evaluation(_queries("q"), {"pg_only": store.search}, limit_k=0)
    with pytest.raises(EvaluationError):
        run_evaluation(_queries("q"), {"unknown_cfg": store.search}, limit_k=5)
    with pytest.raises(EvaluationError):
        run_evaluation([], {"pg_only": store.search}, limit_k=5)


def test_cli_dry_run_writes_plan_only(tmp_path):
    queries = tmp_path / "q.json"
    queries.write_text(
        json.dumps({"queries": [{"query": "alpha topic", "project": "demo"}]}),
        encoding="utf-8",
    )
    out = tmp_path / "report.json"
    assert cli_main(["--queries", str(queries), "--out", str(out), "--limit-k", "5"]) == 0
    report = json.loads(out.read_text(encoding="utf-8"))
    assert report["mode"] == "dry_run"
    assert report["query_count"] == 1
    assert report["configs_requested"] == ["pg_only", "pg_plus_graph"]
    assert "alpha topic" not in out.read_text(encoding="utf-8")


def test_cli_execute_requires_ledger(tmp_path):
    queries = tmp_path / "q.json"
    queries.write_text(json.dumps(["topic"]), encoding="utf-8")
    out = tmp_path / "report.json"
    rc = cli_main(
        [
            "--queries", str(queries), "--out", str(out),
            "--project", "demo", "--no-dry-run",
        ]
    )
    assert rc == 2
    assert not out.exists()


def test_model_judge_aggregation_accuracy():
    store = _FakeStore(
        {"q": [_hit("a", 0.9), _hit("b", 0.5), _hit("c", 0.4), _hit("d", 0.1)]}
    )
    captured: list[list[dict]] = []

    def fake_completion(messages):
        captured.append(messages)
        return '{"scores": [3, 2, 1, 0]}'

    report = run_evaluation(
        _queries("q"),
        {"pg_only": store.search},
        limit_k=5,
        graded_judge=make_model_graded_judge(fake_completion),
    )
    # prompt (in-memory only): query + numbered results, identity fields excluded
    assert len(captured) == 1
    assert "0 to 3" in captured[0][0]["content"]
    user = captured[0][1]["content"]
    assert "[1]" in user and "[4]" in user and SECRET_BODY in user
    assert '"memory_id"' not in user

    assert report["judge"] == "model"
    judged = report["configs"]["pg_only"]["judged_relevance"]
    assert judged == {
        "count": 4,
        "mean": 1.5,
        "relevant_count": 2,
        "relevant_rate": 0.5,
        "judge_errors": 0,
    }
    assert report["configs"]["pg_only"]["relevance"] is None  # legacy path untouched


def test_model_judge_graph_unique_relevance():
    pg = _FakeStore({"q": [_hit("a", 0.9), _hit("b", 0.5)]})
    graph = _FakeStore({"q": [_hit("a", 0.9), _hit("c-graph", 0.7), _hit("d-graph", 0.2)]})
    by_id = {"a": 0, "b": 2, "c-graph": 3, "d-graph": 1}

    def fake_graded(query, hits):
        return [by_id[h["memory_id"]] for h in hits]

    report = run_evaluation(
        _queries("q"),
        {"pg_only": pg.search, "pg_plus_graph": graph.search},
        limit_k=5,
        graded_judge=fake_graded,
    )
    cmp = report["comparison"]
    assert cmp["treatment_only_total"] == 2
    assert cmp["treatment_unique_judged_count"] == 2
    assert cmp["treatment_unique_relevant_count"] == 1
    assert cmp["treatment_unique_relevant_rate"] == pytest.approx(0.5)
    assert cmp["treatment_unique_mean_score"] == pytest.approx(2.0)
    assert report["configs"]["pg_only"]["judged_relevance"]["mean"] == pytest.approx(1.0)
    assert report["configs"]["pg_plus_graph"]["judged_relevance"]["relevant_rate"] == pytest.approx(1 / 3)


def test_model_judge_report_has_no_forbidden_patterns():
    store = _FakeStore({"q": [_hit("mem-secret-id", 0.5), _hit("other", 0.25)]})

    def fake_completion(messages):
        return '{"scores": [2, 0]}'

    report = run_evaluation(
        _queries("q"),
        {"pg_only": store.search},
        limit_k=5,
        graded_judge=make_model_graded_judge(fake_completion),
    )
    serialized = json.dumps(report, ensure_ascii=False)
    assert SECRET_BODY not in serialized
    assert SECRET_HASH not in serialized
    assert "mem-secret-id" not in serialized
    assert not re.search(r"[0-9a-f]{64}", serialized, re.IGNORECASE)
    assert set(report["configs"]["pg_only"]["judged_relevance"]) == {
        "count", "mean", "relevant_count", "relevant_rate", "judge_errors",
    }
    assert_aggregate_only(report)  # no raise


def test_model_judge_error_counts_per_item_and_keeps_aggregates():
    store = _FakeStore({"q": [_hit("a", 0.9), _hit("b", 0.1)]})

    def failing_completion(messages):
        raise RuntimeError(f"boom {SECRET_BODY}")

    report = run_evaluation(
        _queries("q"),
        {"pg_only": store.search},
        limit_k=5,
        graded_judge=make_model_graded_judge(failing_completion),
    )
    agg = report["configs"]["pg_only"]
    assert agg["returned"]["total"] == 2  # search aggregates survive judge failure
    assert agg["errors"] == 2  # one per judged item, not per query, not fatal
    assert agg["error_types"] == {"judge:RuntimeError": 2}
    assert agg["judged_relevance"] == {
        "count": 0, "mean": None, "relevant_count": 0, "relevant_rate": None, "judge_errors": 2,
    }
    assert SECRET_BODY not in json.dumps(report, ensure_ascii=False)


def test_model_judge_invalid_scores_counted_per_item():
    store = _FakeStore({"q": [_hit("a", 0.9), _hit("b", 0.5), _hit("c", 0.1)]})

    def fake_completion(messages):
        return '{"scores": [2, 99, "x"]}'

    report = run_evaluation(
        _queries("q"),
        {"pg_only": store.search},
        limit_k=5,
        graded_judge=make_model_graded_judge(fake_completion),
    )
    judged = report["configs"]["pg_only"]["judged_relevance"]
    assert judged["count"] == 1
    assert judged["mean"] == 2.0
    assert judged["relevant_count"] == 1
    assert judged["judge_errors"] == 2
    assert report["configs"]["pg_only"]["error_types"] == {"judge:InvalidScore": 2}


def test_parse_graded_scores_shapes():
    assert parse_graded_scores('{"scores": [3, 0]}', 2) == [3, 0]
    assert parse_graded_scores("[1, 2]", 2) == [1, 2]
    assert parse_graded_scores('{"1": 2, "2": 3}', 2) == [2, 3]
    assert parse_graded_scores("```json\n{\"scores\": [2]}\n```", 1) == [2]
    assert parse_graded_scores("not json", 2) == [None, None]
    assert parse_graded_scores('{"scores": [3]}', 3) == [3, None, None]
    assert parse_graded_scores('{"scores": [true, 2.0]}', 2) == [None, 2]


def test_build_model_judge_fail_fast_without_endpoint():
    with pytest.raises(EvaluationError):
        build_model_judge_from_env(environ={})
    judge = build_model_judge_from_env(environ={}, completion_fn=lambda m: '{"scores": [1]}')
    assert list(judge("q", [_hit("a", 0.5)])) == [1]


def test_cli_dry_run_with_judge_model_is_plan_only(tmp_path):
    queries = tmp_path / "q.json"
    queries.write_text(
        json.dumps({"queries": [{"query": "alpha topic", "project": "demo"}]}),
        encoding="utf-8",
    )
    out = tmp_path / "report.json"
    rc = cli_main(["--queries", str(queries), "--out", str(out), "--judge", "model"])
    assert rc == 0
    report = json.loads(out.read_text(encoding="utf-8"))
    assert report["judge"] == "model"
    assert "alpha topic" not in out.read_text(encoding="utf-8")


def _legacy_episode(memory_id: str, summary: str) -> SimpleNamespace:
    return SimpleNamespace(
        episode_id=f"episode:{memory_id}",
        event_id="event-1",
        content_hash="hash",
        payload={"authority_memory_id": memory_id, "summary": summary},
    )


def test_legacy_config_is_supported_and_parseable():
    assert LEGACY_TREATMENT_CONFIG == "pg_plus_legacy_graph"
    assert LEGACY_TREATMENT_CONFIG in SUPPORTED_CONFIGS
    assert _parse_configs("pg_only,pg_plus_graph,pg_plus_legacy_graph") == (
        "pg_only", "pg_plus_graph", "pg_plus_legacy_graph",
    )


def test_legacy_adapter_builder_forces_deterministic_backend_and_never_pi():
    captured: dict = {}

    class FakeAdapter:
        pass

    def fake_builder(*, environ, enable_flag):
        captured["environ"] = dict(environ)
        captured["enable_flag"] = enable_flag
        return FakeAdapter()

    adapter = build_legacy_adapter_from_env(
        {
            "LLM_BRAIN_PI_GRAPH_ENABLED": "true",
            "LLM_BRAIN_GRAPH_BACKEND": "something-else",
            "LLM_BRAIN_NEO4J_URI": "bolt://example.invalid",
        },
        build_fn=fake_builder,
    )
    assert isinstance(adapter, FakeAdapter)
    assert captured["environ"]["LLM_BRAIN_PI_GRAPH_ENABLED"] == "false"
    assert captured["environ"]["LLM_BRAIN_GRAPH_BACKEND"] == "deterministic_neo4j"
    assert captured["environ"]["LLM_BRAIN_NEO4J_URI"] == "bolt://example.invalid"
    assert captured["enable_flag"] is True


def test_legacy_hits_use_only_legacy_adapter_without_pi():
    class FakeService:
        def __init__(self):
            self.calls = []

        def brain_query(self, *, brain_id, query, limit):
            self.calls.append((brain_id, query, limit))
            return {"results": [_hit("pg-1", 0.9)]}  # no session_graph lane

    class FakeLegacyAdapter:
        def __init__(self):
            self.calls = []

        def search_context(self, *, brain_id, query, limit):
            self.calls.append((brain_id, query, limit))
            return SimpleNamespace(
                status="available",
                episodes=(_legacy_episode("mem-legacy", SECRET_BODY),),
            )

    service, adapter = FakeService(), FakeLegacyAdapter()
    hits = _legacy_hits(service, adapter, query="q", brain_id="/project/demo", limit_k=3)
    assert [h["memory_id"] for h in hits] == ["pg-1", "mem-legacy"]
    assert service.calls == [("/project/demo", "q", 3)]
    assert adapter.calls == [("/project/demo", "q", 3)]
    assert hits[1]["summary"] == SECRET_BODY  # in-process judge text only


def test_legacy_config_wiring_binds_no_pi_adapter(monkeypatch):
    import agent_knowledge.evaluation.cli as cli
    import agent_knowledge.knowledge_search_service as kss
    import agent_knowledge.ledger as ledger_mod
    import agent_knowledge.llm_brain_core.runtime_graph as rg
    import agent_knowledge.llm_brain_core.shadow_search_adapter as ssa

    class FakeLedger:
        @classmethod
        def open_read_only(cls, path):
            return cls()

    monkeypatch.setattr(ledger_mod, "Ledger", FakeLedger)
    monkeypatch.setattr(kss, "build_index_client", lambda: None)

    bound: list = []

    class FakeService:
        def __init__(self, **kwargs):
            bound.append(kwargs.get("graph_adapter"))

        def brain_query(self, *, brain_id, query, limit):
            return {"results": [_hit("pg-1", 0.9)]}

    monkeypatch.setattr(kss, "KnowledgeSearchService", FakeService)

    pi_adapter = object()

    def fake_pi_builder(**kwargs):
        return pi_adapter

    monkeypatch.setattr(rg, "build_graph_adapter_from_env", fake_pi_builder)
    monkeypatch.setattr(ssa, "build_shadow_search_adapter_from_env", lambda legacy, pg, env: legacy)
    monkeypatch.setattr(
        cli, "build_legacy_adapter_from_env",
        lambda env: SimpleNamespace(
            search_context=lambda *, brain_id, query, limit: SimpleNamespace(
                status="available",
                episodes=(_legacy_episode("mem-legacy", "legacy text"),),
            )
        ),
    )

    fns, lanes = cli.build_search_fns_from_env(
        configs=("pg_only", "pg_plus_graph", "pg_plus_legacy_graph"),
        ledger_path="unused",
        environ={},
    )
    # pg_only and the legacy lane bind no graph adapter; Pi binds only its own.
    assert bound == [None, pi_adapter, None]
    assert lanes["pg_plus_legacy_graph"] == {
        "pg_recall": False, "graph": False, "legacy_graph": True,
    }
    assert lanes["pg_plus_graph"]["graph"] is True
    hits = fns["pg_plus_legacy_graph"]("q", "/project/demo", 3)
    assert [h["memory_id"] for h in hits] == ["pg-1", "mem-legacy"]


def test_three_config_comparisons_and_unique_hit_relevance():
    pg = _FakeStore({"q": [_hit("a", 0.9), _hit("b", 0.5)]})
    pi = _FakeStore({"q": [_hit("a", 0.9), _hit("pi-only", 0.7)]})
    legacy = _FakeStore({"q": [_hit("a", 0.9), _hit("legacy-only", 0.6)]})
    scores = {"a": 0, "b": 1, "pi-only": 3, "legacy-only": 2}

    def graded(query, hits):
        return [scores[h["memory_id"]] for h in hits]

    report = run_evaluation(
        _queries("q"),
        {
            "pg_only": pg.search,
            "pg_plus_graph": pi.search,
            "pg_plus_legacy_graph": legacy.search,
        },
        limit_k=5,
        graded_judge=graded,
        treatments=("pg_plus_graph", "pg_plus_legacy_graph"),
    )
    assert set(report["configs"]) == {
        "pg_only", "pg_plus_graph", "pg_plus_legacy_graph",
    }
    assert report["comparison"] is None
    assert set(report["comparisons"]) == {"pg_plus_graph", "pg_plus_legacy_graph"}
    pi_cmp = report["comparisons"]["pg_plus_graph"]
    legacy_cmp = report["comparisons"]["pg_plus_legacy_graph"]
    assert pi_cmp["treatment_unique_judged_count"] == 1
    assert pi_cmp["treatment_unique_relevant_count"] == 1
    assert pi_cmp["treatment_unique_relevant_rate"] == 1.0
    assert legacy_cmp["treatment_unique_judged_count"] == 1
    assert legacy_cmp["treatment_unique_relevant_count"] == 1
    assert legacy_cmp["treatment_unique_relevant_rate"] == 1.0
    assert legacy_cmp["treatment_unique_mean_score"] == pytest.approx(2.0)
    assert legacy_cmp["overlap_at_k_mean"] == pytest.approx(1 / 5)
    assert legacy_cmp["base_recall_at_k_mean"] == pytest.approx(0.5)
    assert report["configs"]["pg_plus_legacy_graph"]["judged_relevance"]["mean"] == (
        pytest.approx(1.0)
    )


def test_three_config_report_never_contains_bodies_or_identifiers():
    pg = _FakeStore({"q": [_hit("a", 0.5), _hit("b", 0.25)]})
    pi = _FakeStore({"q": [_hit("a", 0.5), _hit("pi-only", 0.4)]})
    legacy = _FakeStore({"q": [_hit("a", 0.5), _hit("legacy-only", 0.3)]})
    report = run_evaluation(
        _queries("q"),
        {
            "pg_only": pg.search,
            "pg_plus_graph": pi.search,
            "pg_plus_legacy_graph": legacy.search,
        },
        limit_k=5,
        treatments=("pg_plus_graph", "pg_plus_legacy_graph"),
    )
    serialized = json.dumps(report, ensure_ascii=False)
    for secret in (SECRET_BODY, SECRET_HASH, "pi-only", "legacy-only", "mem-secret-id"):
        assert secret not in serialized
    assert '"summary"' not in serialized
    assert not re.search(r"[0-9a-f]{64}", serialized, re.IGNORECASE)
    assert_aggregate_only(report)


def test_cli_dry_run_with_three_configs_is_plan_only(tmp_path):
    queries = tmp_path / "q.json"
    queries.write_text(json.dumps(["alpha topic"]), encoding="utf-8")
    out = tmp_path / "report.json"
    rc = cli_main([
        "--queries", str(queries), "--out", str(out), "--project", "demo",
        "--configs", "pg_only,pg_plus_graph,pg_plus_legacy_graph",
    ])
    assert rc == 0
    report = json.loads(out.read_text(encoding="utf-8"))
    assert report["configs_requested"] == [
        "pg_only", "pg_plus_graph", "pg_plus_legacy_graph",
    ]
    assert "alpha topic" not in out.read_text(encoding="utf-8")
