"""Graph vs PG-only A/B harness: aggregate math + privacy guarantees.

Fake stores only — no datastore, no network. Secret-looking strings are
planted in hit bodies/identifiers; the serialized report must never contain
them.
"""

from __future__ import annotations

import json

import pytest

from agent_knowledge.evaluation.cli import main as cli_main
from agent_knowledge.evaluation.core import (
    EvaluationError,
    QueryInput,
    assert_aggregate_only,
    load_queries,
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
