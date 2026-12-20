"""Graph vs PG-only A/B harness: aggregate math + privacy guarantees.

Fake stores only — no datastore, no network. Secret-looking strings are
planted in hit bodies/identifiers; the serialized report must never contain
them.
"""

from __future__ import annotations

import json
import re

import pytest

from agent_knowledge.evaluation.cli import _ordered_mixed_hits, _parse_configs
from agent_knowledge.evaluation.cli import build_model_judge_from_env
from agent_knowledge.evaluation.cli import main as cli_main
from agent_knowledge.evaluation.core import (
    EvaluationError,
    FusionSpec,
    QueryInput,
    SUPPORTED_CONFIGS,
    assert_aggregate_only,
    fuse_hits,
    load_queries,
    make_model_graded_judge,
    parse_fusion_specs,
    parse_graded_scores,
    run_evaluation,
)
from agent_knowledge.evaluation.pg_graph_adapter import (
    DEFAULT_PG_GRAPH_VERSION_KEY,
    HIT_FIELDS,
    PgGraphSearchAdapter,
)
from agent_knowledge.postgres_store.pg_graph_store import PgGraphStore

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


def _pairs(*items: tuple[str, float | None]) -> list[tuple[str, dict]]:
    pairs: list[tuple[str, dict]] = []
    for memory_id, score in items:
        hit = (
            _hit(memory_id, score)
            if score is not None
            else {"memory_id": memory_id, "summary": SECRET_BODY}
        )
        pairs.append((f"fp-{memory_id}", hit))
    return pairs


def _ids(hits) -> list[str]:
    return [hit["memory_id"] for hit in hits]


def _pair_ids(pairs) -> list[str]:
    return [hit["memory_id"] for _, hit in pairs]


def test_fusion_spec_parsing_defaults_and_rejections():
    assert parse_fusion_specs(None) == (FusionSpec("concat"),)
    assert parse_fusion_specs("") == (FusionSpec("concat"),)
    assert parse_fusion_specs(()) == ()
    specs = parse_fusion_specs("rrf,min-score=0.5,graph-weight=1.25")
    assert [spec.name for spec in specs] == ["rrf", "min-score", "graph-weight"]
    assert specs[0].k == 60
    assert [spec.as_arg() for spec in specs] == [
        "rrf",
        "min-score=0.5",
        "graph-weight=1.25",
    ]
    assert parse_fusion_specs("rrf:k=5")[0].k == 5
    for raw in (
        "nope",
        "rrf:k=x",
        "rrf:k=-1",
        "rrf=5",
        "concat=1",
        "min-score=x",
        "min-score=nan",
        "graph-weight=-1",
        "rrf,rrf:k=5",
    ):
        with pytest.raises(EvaluationError):
            parse_fusion_specs(raw)


def test_fusion_concat_keeps_lane_order_and_is_deterministic():
    base = _pairs(("a", 0.9), ("b", 0.5))
    graph = _pairs(("b", 0.5), ("c", 0.7))
    spec = FusionSpec("concat")
    first = fuse_hits(spec, base, graph, limit_k=5)
    assert _ids(first) == ["a", "b", "c"]
    assert first == fuse_hits(spec, base, graph, limit_k=5)
    assert _pair_ids(base) == ["a", "b"]  # inputs are not mutated
    assert _ids(fuse_hits(spec, base, graph, limit_k=2)) == ["a", "b"]


def test_fusion_rrf_uses_ranks_k_and_tie_break():
    base = _pairs(("a", 0.1), ("b", 0.2), ("c", 0.3))
    graph = _pairs(("c", 0.9))
    out = fuse_hits(FusionSpec("rrf", k=0), base, graph, limit_k=3)
    assert _ids(out) == ["c", "a", "b"]  # c = 1 + 1/3
    assert out[0]["score"] == pytest.approx(1 + 1 / 3)
    assert _ids(fuse_hits(FusionSpec("rrf"), base, graph, limit_k=3)) == ["c", "a", "b"]

    tied = fuse_hits(
        FusionSpec("rrf", k=0), _pairs(("a", 0.1)), _pairs(("b", 0.9)), limit_k=2
    )
    assert _ids(tied) == ["a", "b"]  # equal fused score: base lane first


def test_fusion_min_score_filters_missing_and_keeps_order():
    base = _pairs(("a", 0.9), ("b", 0.2), ("e", 0.5))
    graph = _pairs(("b", 0.2), ("c", 0.8), ("d", None))
    out = fuse_hits(FusionSpec("min-score", threshold=0.5), base, graph, limit_k=5)
    assert _ids(out) == ["a", "e", "c"]  # threshold is inclusive; missing score excluded
    assert out[0]["score"] == 0.9


def test_fusion_graph_weight_rescores_treatment_only_deterministically():
    base = _pairs(("a", 0.4), ("b", 0.3))
    graph = _pairs(("c", 0.2), ("b", 0.3))
    spec = FusionSpec("graph-weight", weight=2.0)
    out = fuse_hits(spec, base, graph, limit_k=5)
    assert _ids(out) == ["a", "c", "b"]  # c: 0.2 * 2 == a: 0.4; base wins tie
    assert out[1]["score"] == pytest.approx(0.4)
    assert _ids(fuse_hits(FusionSpec("graph-weight", weight=0.5), base, graph, limit_k=5)) == [
        "a",
        "b",
        "c",
    ]
    assert _pair_ids(base) == ["a", "b"]


def test_fusion_default_regression_and_multi_strategy_report_allowlist():
    pg = _FakeStore({"q": [_hit("a", 0.9), _hit("b", 0.2)]})
    graph = _FakeStore({"q": [_hit("a", 0.9), _hit("c", 0.8)]})
    configs = {"pg_only": pg.search, "pg_plus_graph": graph.search}

    def run(**kwargs):
        return run_evaluation(
            _queries("q"),
            configs,
            limit_k=3,
            clock=_clock_sequence(0.0, 0.1, 0.0, 0.2),
            **kwargs,
        )

    without_fusion = run(fusions=())
    default = run()
    assert without_fusion["fusion"] == {}
    assert default["configs"] == without_fusion["configs"]
    assert default["comparison"] == without_fusion["comparison"]
    assert set(default["fusion"]) == {"concat"}
    assert default["fusion"]["concat"]["metrics"]["latency_ms_mean"] == 300.0

    by_id = {"a": 0, "b": 1, "c": 3}
    report = run(
        graded_judge=lambda query, hits: [by_id[hit["memory_id"]] for hit in hits],
        fusions="concat,rrf:k=1,min-score=0.5,graph-weight=2",
    )
    assert set(report["fusion"]) == {"concat", "rrf", "min-score", "graph-weight"}
    assert report["fusion"]["rrf"]["spec"] == "rrf:k=1"
    expected_summary = {
        "returned_total",
        "judged_mean",
        "judged_relevant_rate",
        "relevance_mean",
        "unique_judged_count",
        "unique_relevant_rate",
        "unique_mean_score",
        "latency_ms_mean",
    }
    for section in report["fusion"].values():
        assert set(section["metrics"]) == expected_summary
        assert section["comparison"]["base"] == "pg_only"
        assert section["comparison"]["queries_compared"] == 1
    assert report["fusion"]["concat"]["metrics"]["returned_total"] == 3
    assert report["fusion"]["min-score"]["metrics"]["returned_total"] == 2
    assert report["fusion"]["graph-weight"]["metrics"]["judged_mean"] == pytest.approx(4 / 3)
    assert report["fusion"]["concat"]["metrics"]["unique_relevant_rate"] == 1.0
    assert report["fusion"]["concat"]["comparison"]["treatment_unique_mean_score"] == 3.0

    serialized = json.dumps(report, ensure_ascii=False)
    assert SECRET_BODY not in serialized
    assert SECRET_HASH not in serialized
    assert '"memory_id"' not in serialized
    assert_aggregate_only(report)


def test_cli_dry_run_records_fusion_plan_and_rejects_bad_spec(tmp_path):
    queries = tmp_path / "q.json"
    queries.write_text(json.dumps(["alpha topic"]), encoding="utf-8")
    out = tmp_path / "report.json"
    assert (
        cli_main(
            [
                "--queries", str(queries), "--out", str(out), "--project", "demo",
                "--fusion", "rrf:k=20,min-score=0.5",
            ]
        )
        == 0
    )
    report = json.loads(out.read_text(encoding="utf-8"))
    assert report["fusion_requested"] == ["rrf:k=20", "min-score=0.5"]
    assert "alpha topic" not in out.read_text(encoding="utf-8")

    bad_out = tmp_path / "bad.json"
    assert (
        cli_main(
            [
                "--queries", str(queries), "--out", str(bad_out), "--project", "demo",
                "--fusion", "rrf,rrf:k=5",
            ]
        )
        == 2
    )
    assert not bad_out.exists()


_PG_GRAPH_VERSION = "sha256:" + "a" * 64


class _FakeGraphCursor:
    def __init__(self, conn: "_FakeGraphConnection") -> None:
        self._conn = conn

    def __enter__(self) -> "_FakeGraphCursor":
        return self

    def __exit__(self, *exc: object) -> bool:
        return False

    def execute(self, sql: str, params: object = None) -> None:
        self._conn.executed.append((sql, params))

    def fetchall(self) -> list[dict]:
        sql, params = self._conn.executed[-1]
        if "GROUP BY version_key" in sql:
            return [
                {"version_key": key, "count": count}
                for key, count in sorted(self._conn.version_counts.items())
            ]
        if "ILIKE ANY" in sql:
            # Params: (project, version_key, patterns, patterns, patterns, limit)
            scope = (params or (None, None))[:2]
            terms = [
                str(pattern).strip("%")
                for pattern in ((params or (None, None, ()))[2] or ())
            ]
            bounded = int((params or ())[-1]) if params else 50
            matched = []
            for row in self._conn.candidates:
                if self._conn.filter_scope and (
                    row.get("project") != scope[0]
                    or row.get("version_key") != scope[1]
                ):
                    continue
                text = (
                    f"{row.get('label') or ''} "
                    f"{json.dumps(row.get('props') or {}, ensure_ascii=False)}"
                ).lower()
                if any(term in text for term in terms):
                    matched.append(dict(row))
            return matched[:bounded]
        if "FROM graph_edges e" in sql:
            anchor = str((params or ())[0])
            return list(self._conn.neighbors_by_anchor.get(anchor, ()))
        return []


class _FakeGraphConnection:
    def __init__(
        self,
        *,
        candidates: list[dict] | None = None,
        neighbors_by_anchor: dict[str, list[dict]] | None = None,
        version_counts: dict[str, int] | None = None,
        filter_scope: bool = True,
    ) -> None:
        self.candidates = candidates or []
        self.neighbors_by_anchor = neighbors_by_anchor or {}
        self.filter_scope = filter_scope
        self.version_counts = (
            {_PG_GRAPH_VERSION: len(self.candidates)}
            if version_counts is None
            else dict(version_counts)
        )
        self.executed: list[tuple[str, object]] = []

    def cursor(self) -> _FakeGraphCursor:
        return _FakeGraphCursor(self)

    def commit(self) -> None:
        raise AssertionError("read-only graph lane must not commit")

    def rollback(self) -> None:
        raise AssertionError("read-only graph lane must not roll back injected connection")

    def close(self) -> None:
        raise AssertionError("read-only graph lane must not close injected connection")


def _graph_node(
    node_id: str,
    label: str,
    props: dict,
    project: str = "demo",
    version_key: str = _PG_GRAPH_VERSION,
) -> dict:
    return {
        "node_id": node_id,
        "label": label,
        "project": project,
        "version_key": version_key,
        "props": props,
    }


def _neighbor_row(node_id: str, label: str) -> dict:
    return {
        "neighbor_node_id": node_id,
        "neighbor_label": label,
        "neighbor_project": "demo",
        "neighbor_version_key": _PG_GRAPH_VERSION,
    }


def _pg_graph_search(
    conn: _FakeGraphConnection, *, version_key: str = _PG_GRAPH_VERSION
) -> PgGraphSearchAdapter:
    return PgGraphSearchAdapter(
        PgGraphStore(connection=conn), version_key=version_key
    )


def test_pg_graph_adapter_matches_scopes_and_includes_one_hop_deterministically():
    candidates = [
        _graph_node("n-a", "PiFact", {"name": "alpha"}),
        _graph_node("n-z", "PiFact", {"name": "alpha topic", "body": SECRET_BODY}),
    ]
    neighbors = {
        "n-z": [_neighbor_row("n-n1", "PiEntity")],
        "n-a": [_neighbor_row("n-n2", "ProjectionEntity")],
    }
    conn = _FakeGraphConnection(candidates=candidates, neighbors_by_anchor=neighbors)
    adapter = _pg_graph_search(conn)

    hits = adapter.search("alpha topic", "/project/demo", 4)
    assert [hit["memory_id"] for hit in hits] == [
        "pggraph:n-z",
        "pggraph:n-a",
        "pggraph:n-n1",
        "pggraph:n-n2",
    ]
    assert [hit["score"] for hit in hits] == [1.0, 0.5, 0.5, 0.25]

    count_sql, count_params = conn.executed[0]
    assert "GROUP BY version_key" in count_sql
    assert count_params == ("demo",)
    search_sql, search_params = conn.executed[1]
    assert "props::text ILIKE ANY" in search_sql
    assert "ORDER BY (" in search_sql
    assert search_params == (
        "demo",
        _PG_GRAPH_VERSION,
        ["%alpha%", "%topic%"],
        ["%alpha%", "%topic%"],
        ["%alpha%", "%topic%"],
        50,
    )
    neighbor_params = [params for sql, params in conn.executed[2:] if "graph_edges e" in sql]
    assert neighbor_params == [
        ("n-z", "demo", _PG_GRAPH_VERSION, "n-z", "demo", _PG_GRAPH_VERSION),
        ("n-a", "demo", _PG_GRAPH_VERSION, "n-a", "demo", _PG_GRAPH_VERSION),
    ]

    reversed_conn = _FakeGraphConnection(
        candidates=list(reversed(candidates)), neighbors_by_anchor=neighbors
    )
    assert adapter.search("alpha topic", "/project/demo", 4) == hits
    assert _pg_graph_search(reversed_conn).search("alpha topic", "/project/demo", 4) == hits


def test_pg_graph_adapter_rejects_empty_project_and_default_version_key():
    conn = _FakeGraphConnection()
    adapter = _pg_graph_search(conn)

    with pytest.raises(EvaluationError, match="project"):
        adapter.search("alpha", "", 5)
    with pytest.raises(EvaluationError, match="version_key"):
        _pg_graph_search(conn, version_key=DEFAULT_PG_GRAPH_VERSION_KEY).search(
            "alpha", "/project/demo", 5
        )
    assert conn.executed == []


def test_pg_graph_adapter_rejects_cross_scope_rows_without_leaking_values():
    conn = _FakeGraphConnection(
        candidates=[_graph_node("n-other", "PiFact", {"name": "alpha"}, project="other")],
        filter_scope=False,
    )
    with pytest.raises(EvaluationError) as excinfo:
        _pg_graph_search(conn).search("alpha", "/project/demo", 5)
    assert "other" not in str(excinfo.value)
    assert SECRET_BODY not in str(excinfo.value)


def test_pg_graph_adapter_hits_and_report_stay_allowlisted():
    conn = _FakeGraphConnection(
        candidates=[_graph_node("n-secret", "PiFact", {"name": "alpha", "body": SECRET_BODY})],
        neighbors_by_anchor={"n-secret": [_neighbor_row("n-peer", "PiEntity")]},
    )
    hits = _pg_graph_search(conn).search("alpha", "/project/demo", 2)
    assert all(set(hit) == set(HIT_FIELDS) for hit in hits)
    assert SECRET_BODY not in json.dumps(hits, ensure_ascii=False)

    pg = _FakeStore({"alpha": [_hit("pg-a", 0.2)]})
    report = run_evaluation(
        _queries("alpha"),
        {"pg_only": pg.search, "pg_plus_pg_graph": _pg_graph_search(conn).search},
        limit_k=2,
        treatment="pg_plus_pg_graph",
    )
    serialized = json.dumps(report, ensure_ascii=False)
    assert SECRET_BODY not in serialized
    assert SECRET_HASH not in serialized
    assert "n-secret" not in serialized
    assert "pggraph:n-secret" not in serialized
    assert report["comparison"]["treatment"] == "pg_plus_pg_graph"
    assert_aggregate_only(report)


def test_mixed_lane_order_is_deterministic():
    pg_hits = [
        {"memory_id": "pg-a", "score": 0.4},
        {"memory_id": "pg-b", "score": 0.1},
    ]
    graph_hits = [
        {"memory_id": "pggraph:g", "score": 0.4, "source": "pg_graph"},
        {"memory_id": "pggraph:z", "score": 0.2, "source": "pg_graph"},
    ]
    out = _ordered_mixed_hits(pg_hits, graph_hits)
    assert [hit["memory_id"] for hit in out] == [
        "pg-a",
        "pggraph:g",
        "pggraph:z",
        "pg-b",
    ]
    assert out == _ordered_mixed_hits(pg_hits, graph_hits)
    assert [hit["memory_id"] for hit in pg_hits] == ["pg-a", "pg-b"]


def test_unsupported_config_is_rejected_by_cli_and_core(tmp_path):
    assert "pg_plus_pg_graph" in SUPPORTED_CONFIGS
    with pytest.raises(EvaluationError):
        _parse_configs("pg_only,not-a-config")
    with pytest.raises(EvaluationError):
        run_evaluation(_queries("q"), {"not-a-config": _FakeStore({"q": []}).search})

    queries = tmp_path / "q.json"
    queries.write_text(json.dumps(["alpha topic"]), encoding="utf-8")
    out = tmp_path / "unsupported.json"
    assert cli_main(
        ["--queries", str(queries), "--out", str(out), "--configs", "not-a-config"]
    ) == 2
    assert not out.exists()


def test_cli_dry_run_accepts_pg_graph_config_without_datastore(tmp_path):
    queries = tmp_path / "q.json"
    queries.write_text(
        json.dumps({"queries": [{"query": "alpha topic", "project": "demo"}]}),
        encoding="utf-8",
    )
    out = tmp_path / "report.json"
    assert (
        cli_main(
            [
                "--queries", str(queries), "--out", str(out),
                "--configs", "pg_only,pg_plus_pg_graph",
            ]
        )
        == 0
    )
    report = json.loads(out.read_text(encoding="utf-8"))
    assert report["configs_requested"] == ["pg_only", "pg_plus_pg_graph"]
    assert "alpha topic" not in out.read_text(encoding="utf-8")

_ALPHA_QUERY = "alpha topic"
_MULTI_FUSION = "concat,rrf:k=20,min-score=0.5,graph-weight=1.5"


def _cli_queries(tmp_path):
    path = tmp_path / "queries.json"
    path.write_text(json.dumps([_ALPHA_QUERY]), encoding="utf-8")
    return str(path)


def _cli_tables(configs):
    tables = {}
    if "pg_only" in configs:
        tables["pg_only"] = {
            _ALPHA_QUERY: [_hit("mem-a", 0.9), _hit("mem-b", 0.2)],
        }
    if "pg_plus_graph" in configs:
        tables["pg_plus_graph"] = {
            _ALPHA_QUERY: [_hit("mem-a", 0.9), _hit("mem-g", 0.7)],
        }
    if "pg_plus_pg_graph" in configs:
        tables["pg_plus_pg_graph"] = {
            _ALPHA_QUERY: [_hit("mem-a", 0.9), _hit("mem-pg-g", 0.6)],
        }
    return tables


def _install_cli_search_fakes(
    monkeypatch, tables, *, judge_completion=None, diagnostics_providers=None
):
    stores = {name: _FakeStore(table) for name, table in tables.items()}

    def fake_build_search_fns(*, configs, ledger_path, environ=None):
        assert ledger_path
        assert set(configs) <= set(stores)
        return (
            {name: stores[name].search for name in configs},
            {
                name: {
                    "pg_recall": True,
                    "graph": name != "pg_only",
                    "pg_graph_tables": name == "pg_plus_pg_graph",
                }
                for name in configs
            },
            dict(diagnostics_providers or {}),
        )

    monkeypatch.setattr(
        "agent_knowledge.evaluation.cli.build_search_fns_from_env", fake_build_search_fns
    )
    if judge_completion is not None:

        def fake_build_model_judge(*, model="", environ=None, completion_fn=None):
            return make_model_graded_judge(completion_fn or judge_completion)

        monkeypatch.setattr(
            "agent_knowledge.evaluation.cli.build_model_judge_from_env",
            fake_build_model_judge,
        )
    return stores


def _run_cli_execute(
    tmp_path,
    monkeypatch,
    *,
    configs=("pg_only", "pg_plus_graph"),
    fusion=None,
    judge=None,
    judge_completion=None,
    diagnostics_providers=None,
    out_name="report.json",
):
    _install_cli_search_fakes(
        monkeypatch,
        _cli_tables(configs),
        judge_completion=judge_completion,
        diagnostics_providers=diagnostics_providers,
    )
    out = tmp_path / out_name
    args = [
        "--queries",
        _cli_queries(tmp_path),
        "--out",
        str(out),
        "--project",
        "demo",
        "--ledger",
        str(tmp_path / "unused-ledger.sqlite"),
        "--configs",
        ",".join(configs),
        "--no-dry-run",
    ]
    if fusion is not None:
        args.extend(("--fusion", fusion))
    if judge is not None:
        args.extend(("--judge", judge))
    return cli_main(args), (json.loads(out.read_text(encoding="utf-8")) if out.exists() else None)


def _assert_clean_aggregate_report(report):
    serialized = json.dumps(report, ensure_ascii=False, sort_keys=True)
    assert SECRET_BODY not in serialized
    assert SECRET_HASH not in serialized
    assert "mem-a" not in serialized
    assert '"memory_id"' not in serialized
    assert_aggregate_only(report)


def _run_direct_fusion(fusions):
    pg = _FakeStore({_ALPHA_QUERY: [_hit("a", 0.9), _hit("b", 0.2)]})
    graph = _FakeStore({_ALPHA_QUERY: [_hit("a", 0.9), _hit("c", 0.7)]})
    return run_evaluation(
        [QueryInput(query=_ALPHA_QUERY, brain_id="/project/demo")],
        {"pg_only": pg.search, "pg_plus_graph": graph.search},
        limit_k=3,
        fusions=fusions,
        clock=lambda: 0.0,
    )


def test_cli_execute_accepts_preparsed_default_and_multi_fusion(tmp_path, monkeypatch):
    rc, report = _run_cli_execute(tmp_path, monkeypatch, out_name="default.json")
    assert rc == 0
    assert set(report["fusion"]) == {"concat"}
    assert report["fusion"]["concat"]["spec"] == "concat"
    _assert_clean_aggregate_report(report)

    rc, report = _run_cli_execute(
        tmp_path, monkeypatch, fusion=_MULTI_FUSION, out_name="multi.json"
    )
    assert rc == 0
    assert set(report["fusion"]) == {"concat", "rrf", "min-score", "graph-weight"}
    assert report["fusion"]["rrf"]["spec"] == "rrf:k=20"
    assert report["fusion"]["min-score"]["spec"] == "min-score=0.5"
    assert report["fusion"]["graph-weight"]["spec"] == "graph-weight=1.5"
    _assert_clean_aggregate_report(report)


def test_cli_execute_fusion_config_combinations_and_treatment(tmp_path, monkeypatch):
    cases = (
        (("pg_only", "pg_plus_graph"), "pg_plus_graph"),
        (("pg_only", "pg_plus_pg_graph"), "pg_plus_pg_graph"),
        (("pg_only",), None),
        (("pg_only", "pg_plus_graph", "pg_plus_pg_graph"), "pg_plus_graph"),
        (("pg_plus_graph", "pg_plus_pg_graph"), None),
    )
    for position, (configs, expected_treatment) in enumerate(cases):
        rc, report = _run_cli_execute(
            tmp_path,
            monkeypatch,
            configs=configs,
            fusion="rrf:k=20,graph-weight=1.5",
            out_name=f"configs-{position}.json",
        )
        assert rc == 0
        assert set(report["configs"]) == set(configs)
        if expected_treatment is None:
            assert report["comparison"] is None
            assert report["fusion"] == {}
        else:
            assert report["comparison"]["treatment"] == expected_treatment
            assert set(report["fusion"]) == {"rrf", "graph-weight"}
        _assert_clean_aggregate_report(report)


def test_cli_execute_fusion_with_model_judge(tmp_path, monkeypatch):
    prompts = []

    def fake_completion(messages):
        prompts.append(messages)
        return '{"scores": [3, 3, 3, 3]}'

    rc, report = _run_cli_execute(
        tmp_path,
        monkeypatch,
        fusion=_MULTI_FUSION,
        judge="model",
        judge_completion=fake_completion,
        out_name="judge.json",
    )
    assert rc == 0
    assert prompts
    assert report["judge"] == "model"
    assert set(report["fusion"]) == {"concat", "rrf", "min-score", "graph-weight"}
    for section in report["fusion"].values():
        assert section["metrics"]["judged_mean"] == 3.0
        assert section["metrics"]["judged_relevant_rate"] == 1.0
    _assert_clean_aggregate_report(report)


def test_fusion_preparsed_and_mixed_inputs_match_string_input():
    expected = _run_direct_fusion(_MULTI_FUSION)
    once = parse_fusion_specs(_MULTI_FUSION)
    for raw in (
        once,
        list(once),
        [FusionSpec("concat"), "rrf:k=20", "min-score=0.5", "graph-weight=1.5"],
    ):
        assert _run_direct_fusion(raw) == expected
    assert _run_direct_fusion(FusionSpec("concat")) == _run_direct_fusion("concat")
    assert _run_direct_fusion((FusionSpec("rrf", k=20),)) == _run_direct_fusion("rrf:k=20")


def test_fusion_parse_is_idempotent_and_preserves_defaults():
    specs = parse_fusion_specs(_MULTI_FUSION)
    assert parse_fusion_specs(specs) == specs
    assert parse_fusion_specs([spec.as_arg() for spec in specs]) == specs
    assert parse_fusion_specs(FusionSpec("rrf", k=20)) == (FusionSpec("rrf", k=20),)
    assert parse_fusion_specs(None) == (FusionSpec("concat"),)
    assert parse_fusion_specs("") == (FusionSpec("concat"),)
    assert parse_fusion_specs("   ") == (FusionSpec("concat"),)
    assert parse_fusion_specs(()) == ()
    assert parse_fusion_specs([]) == ()


@pytest.mark.parametrize(
    "spec",
    [
        FusionSpec("nope"),
        FusionSpec("rrf", k=-1),
        FusionSpec("rrf", k=True),
        FusionSpec("rrf", threshold=0.5),
        FusionSpec("min-score"),
        FusionSpec("min-score", threshold=float("nan")),
        FusionSpec("min-score", threshold=True),
        FusionSpec("graph-weight"),
        FusionSpec("graph-weight", weight=-1.0),
        FusionSpec("graph-weight", weight=float("inf")),
        FusionSpec("concat", threshold=0.5),
        FusionSpec("concat", k=1),
    ],
)
def test_prebuilt_fusion_specs_are_validated(spec):
    with pytest.raises(EvaluationError, match="unsupported fusion strategy|parameter|requires|invalid|takes no"):
        parse_fusion_specs(spec)
    with pytest.raises(EvaluationError):
        parse_fusion_specs((spec,))
    with pytest.raises(EvaluationError):
        _run_direct_fusion((spec,))


def test_fusion_duplicate_strategies_are_rejected_for_mixed_inputs():
    with pytest.raises(EvaluationError, match="duplicate fusion strategy"):
        parse_fusion_specs((FusionSpec("rrf", k=10), FusionSpec("rrf", k=20)))
    with pytest.raises(EvaluationError, match="duplicate fusion strategy"):
        parse_fusion_specs((FusionSpec("rrf"), "rrf:k=5"))
    with pytest.raises(EvaluationError, match="duplicate fusion strategy"):
        _run_direct_fusion([FusionSpec("rrf"), "rrf:k=5"])


def test_fuse_hits_validates_prebuilt_spec():
    with pytest.raises(EvaluationError):
        fuse_hits(
            FusionSpec("graph-weight"),
            _pairs(("a", 0.9)),
            _pairs(("g", 0.7)),
            limit_k=3,
        )


@pytest.mark.parametrize(
    "fusion_arg",
    (
        "concat,rrf:k=0,min-score=0,graph-weight=0",
        "rrf:k=60,min-score=-0.5,graph-weight=1.5",
    ),
)
def test_dry_run_fusion_requested_json_roundtrip(tmp_path, fusion_arg):
    queries = _cli_queries(tmp_path)
    first = tmp_path / "plan.json"
    assert (
        cli_main(
            [
                "--queries",
                queries,
                "--out",
                str(first),
                "--project",
                "demo",
                "--fusion",
                fusion_arg,
            ]
        )
        == 0
    )
    requested = json.loads(json.dumps(json.loads(first.read_text(encoding="utf-8"))["fusion_requested"]))
    expected = parse_fusion_specs(fusion_arg)
    assert parse_fusion_specs(requested) == expected

    second = tmp_path / "replan.json"
    assert (
        cli_main(
            [
                "--queries",
                queries,
                "--out",
                str(second),
                "--project",
                "demo",
                "--fusion",
                ",".join(requested),
            ]
        )
        == 0
    )
    assert json.loads(second.read_text(encoding="utf-8"))["fusion_requested"] == requested


@pytest.mark.parametrize(
    "fusion_arg",
    (
        "concat,rrf:k=0,min-score=0,graph-weight=0",
        "rrf:k=60,min-score=-0.5,graph-weight=1.5",
    ),
)
def test_execute_fusion_spec_json_roundtrip(tmp_path, monkeypatch, fusion_arg):
    rc, report = _run_cli_execute(tmp_path, monkeypatch, fusion=fusion_arg)
    assert rc == 0
    reloaded = json.loads(json.dumps(report))
    specs = parse_fusion_specs(
        [section["spec"] for section in reloaded["fusion"].values()]
    )
    assert {spec.name: spec for spec in specs} == {
        spec.name: spec for spec in parse_fusion_specs(fusion_arg)
    }
    _assert_clean_aggregate_report(reloaded)


_OTHER_PG_GRAPH_VERSION = "sha256:" + "b" * 64
_STALE_PG_GRAPH_VERSION = "sha256:" + "c" * 64


def test_pg_graph_adapter_diagnostics_are_aggregate_and_accurate():
    candidates = [
        _graph_node("n-a", "PiFact", {"name": "alpha"}),
        _graph_node("n-z", "PiFact", {"name": "alpha topic", "body": SECRET_BODY}),
        _graph_node("n-m", "PiFact", {"name": "unrelated"}),
    ]
    neighbors = {"n-z": [_neighbor_row("n-n1", "PiEntity")]}
    conn = _FakeGraphConnection(candidates=candidates, neighbors_by_anchor=neighbors)
    adapter = _pg_graph_search(conn)

    hits = adapter.search("alpha topic", "/project/demo", 4)
    assert [hit["memory_id"] for hit in hits] == [
        "pggraph:n-z",
        "pggraph:n-a",
        "pggraph:n-n1",
    ]

    diag = adapter.diagnostics()
    assert diag["queries_evaluated"] == 1
    assert diag["candidates"] == {"count": 1, "mean": 2.0, "p50": 2.0, "max": 2.0}
    assert diag["scored_positive"] == {"count": 1, "mean": 2.0, "p50": 2.0, "max": 2.0}
    assert diag["score"] == {"count": 2, "min": 0.5, "p50": 0.75, "max": 1.0}
    assert diag["scope_nodes"] == {"count": 1, "mean": 3.0, "p50": 3.0, "max": 3.0}
    assert diag["scope_nodes_any_version"]["max"] == 3.0
    assert diag["scope_version_keys"]["max"] == 1.0
    assert diag["empty_scope_queries"] == 0
    assert diag["zero_candidate_queries"] == 0
    assert diag["pre_top_k"]["max"] == 3.0
    assert diag["neighbor_added"]["max"] == 1.0
    assert diag["hits"]["max"] == 3.0
    assert diag["version_key_resolution"] == {
        "pinned": 1,
        "auto_resolved": 0,
        "auto_unresolved": 0,
    }
    serialized = json.dumps(diag, ensure_ascii=False)
    assert SECRET_BODY not in serialized
    assert "n-z" not in serialized
    assert _PG_GRAPH_VERSION not in serialized
    assert_aggregate_only(diag)


def test_pg_graph_adapter_auto_version_key_resolves_dominant_scope():
    candidates = [
        _graph_node("n-old", "PiFact", {"name": "alpha"}),
        _graph_node("n-g1", "PiFact", {"name": "alpha"}, version_key=_OTHER_PG_GRAPH_VERSION),
        _graph_node(
            "n-g2", "PiFact", {"name": "alpha topic"}, version_key=_OTHER_PG_GRAPH_VERSION
        ),
    ]
    version_counts = {_PG_GRAPH_VERSION: 1, _OTHER_PG_GRAPH_VERSION: 2}
    conn = _FakeGraphConnection(candidates=candidates, version_counts=version_counts)

    # Pinned to a stale key: scope has data but the pinned slice is empty.
    pinned = _pg_graph_search(conn, version_key=_STALE_PG_GRAPH_VERSION)
    assert pinned.search("alpha", "/project/demo", 5) == []
    diag = pinned.diagnostics()
    assert diag["scope_nodes"]["max"] == 0.0
    assert diag["scope_nodes_any_version"]["max"] == 3.0
    assert diag["scope_version_keys"]["max"] == 2.0
    assert diag["empty_scope_queries"] == 1
    assert diag["zero_candidate_queries"] == 1
    assert diag["version_key_resolution"]["pinned"] == 1

    # auto resolves the dominant version_key inside the query scope.
    auto = _pg_graph_search(conn, version_key="auto")
    hits = auto.search("alpha topic", "/project/demo", 5)
    assert [hit["memory_id"] for hit in hits] == ["pggraph:n-g2", "pggraph:n-g1"]
    assert [hit["source"] for hit in hits] == ["pg_graph", "pg_graph"]
    diag = auto.diagnostics()
    assert diag["version_key_resolution"] == {
        "pinned": 0,
        "auto_resolved": 1,
        "auto_unresolved": 0,
    }
    assert diag["scope_nodes"]["max"] == 2.0


def test_pg_graph_adapter_auto_version_key_empty_scope_returns_empty():
    conn = _FakeGraphConnection(version_counts={})
    adapter = _pg_graph_search(conn, version_key="auto")
    assert adapter.search("alpha", "/project/demo", 5) == []
    diag = adapter.diagnostics()
    assert diag["version_key_resolution"] == {
        "pinned": 0,
        "auto_resolved": 0,
        "auto_unresolved": 1,
    }
    assert diag["empty_scope_queries"] == 1
    assert diag["zero_candidate_queries"] == 1
    assert not [sql for sql, _ in conn.executed if "ILIKE ANY" in sql]


def test_pg_graph_lane_auto_unique_hits_reach_comparison():
    candidates = [
        _graph_node("n-g", "PiFact", {"name": "alpha"}, version_key=_OTHER_PG_GRAPH_VERSION)
    ]
    conn = _FakeGraphConnection(
        candidates=candidates, version_counts={_OTHER_PG_GRAPH_VERSION: 1}
    )
    base = _FakeStore({"alpha": [_hit("pg-a", 0.9)]})
    adapter = _pg_graph_search(conn, version_key="auto")
    report = run_evaluation(
        _queries("alpha"),
        {"pg_only": base.search, "pg_plus_pg_graph": adapter.search},
        limit_k=5,
        treatment="pg_plus_pg_graph",
    )
    assert report["comparison"]["treatment_only_total"] == 1
    merge = report["diagnostics"]["pg_graph_lane"]["merge"]
    assert merge["queries_compared"] == 1
    assert merge["hits"]["total"] == 1
    assert merge["in_top_k"]["total"] == 1
    assert merge["overlap_base"]["total"] == 0
    assert merge["score"] == {"count": 1, "min": 1.0, "p50": 1.0, "max": 1.0}
    assert_aggregate_only(report)
    serialized = json.dumps(report, ensure_ascii=False)
    assert "n-g" not in serialized
    assert _OTHER_PG_GRAPH_VERSION not in serialized


def test_pg_graph_lane_merge_diagnostics_track_top_k_and_base_overlap():
    def treatment(query, brain_id, limit_k):
        return [
            {"memory_id": "pg-a", "score": 0.9, "summary": SECRET_BODY},
            {
                "memory_id": "pggraph:g1",
                "score": 0.8,
                "source": "pg_graph",
                "summary": SECRET_BODY,
            },
            {"memory_id": "pg-b", "score": 0.7, "summary": SECRET_BODY},
            {
                "memory_id": "pggraph:g2",
                "score": 0.1,
                "source": "pg_graph",
                "summary": SECRET_BODY,
            },
        ]

    base = _FakeStore({"q": [_hit("pg-a", 0.9), _hit("pg-b", 0.7)]})
    report = run_evaluation(
        _queries("q"),
        {"pg_only": base.search, "pg_plus_pg_graph": treatment},
        limit_k=2,
        treatment="pg_plus_pg_graph",
    )
    merge = report["diagnostics"]["pg_graph_lane"]["merge"]
    assert merge["queries_compared"] == 1
    assert merge["hits"] == {"count": 1, "mean": 2.0, "p50": 2.0, "max": 2.0, "total": 2}
    assert merge["in_top_k"]["total"] == 1  # only pggraph:g1 survives the top-2 cut
    assert merge["overlap_base"]["total"] == 0
    assert merge["score"] == {"count": 2, "min": 0.1, "p50": 0.45, "max": 0.8}
    assert report["comparison"]["treatment_only_total"] == 1
    assert_aggregate_only(report)
    serialized = json.dumps(report, ensure_ascii=False)
    assert "pggraph:g1" not in serialized
    assert SECRET_BODY not in serialized


def test_non_pg_graph_runs_emit_empty_diagnostics():
    store = _FakeStore({"q": [_hit("a", 1.0)]})
    report = run_evaluation(_queries("q"), {"pg_only": store.search}, limit_k=5)
    assert report["diagnostics"] == {}
    assert_aggregate_only(report)


def test_cli_execute_merges_pg_graph_lane_store_diagnostics(tmp_path, monkeypatch):
    providers = {
        "pg_plus_pg_graph": lambda: {
            "queries_evaluated": 1,
            "candidates": {"count": 1, "mean": 2.0, "p50": 2.0, "max": 2.0},
        }
    }
    rc, report = _run_cli_execute(
        tmp_path,
        monkeypatch,
        configs=("pg_only", "pg_plus_pg_graph"),
        diagnostics_providers=providers,
    )
    assert rc == 0
    lane = report["diagnostics"]["pg_graph_lane"]
    assert lane["store"]["queries_evaluated"] == 1
    assert lane["merge"]["queries_compared"] == 1
    _assert_clean_aggregate_report(report)


def test_build_search_fns_from_env_pg_graph_lane_wires_without_name_error(monkeypatch):
    import agent_knowledge.evaluation.cli as cli
    import agent_knowledge.evaluation.pg_graph_adapter as pga
    import agent_knowledge.knowledge_search_service as kss
    import agent_knowledge.ledger as ledger_mod
    import agent_knowledge.postgres_store.pg_graph_store as pgs
    import agent_knowledge.postgres_store.pgvector_store as pv
    import agent_knowledge.rag_ingress.pg_recall as recall

    class _Adapter:
        def __init__(self) -> None:
            self.consumed = 0

        def search(self, query, brain_id, limit_k, include_relations=False):
            return []

        def consume_last_dropped_candidates(self):
            self.consumed += 1
            return []

        def diagnostics(self):
            return {}

    class _Service:
        def __init__(self, **kwargs) -> None:
            self.kwargs = kwargs

        def brain_query(self, *, brain_id, query, limit):
            return {"results": []}

    monkeypatch.setattr(
        ledger_mod.Ledger, "open_read_only", staticmethod(lambda path: object())
    )
    monkeypatch.setattr(kss, "KnowledgeSearchService", _Service)
    monkeypatch.setattr(kss, "build_index_client", lambda: object())
    monkeypatch.setattr(pv, "PgVectorStore", lambda **kwargs: object())
    monkeypatch.setattr(
        recall, "build_pg_brain_query_search_from_env", lambda env: (lambda *a, **k: [])
    )
    monkeypatch.setattr(pgs, "PgGraphStore", lambda **kwargs: object())
    adapter = _Adapter()
    monkeypatch.setattr(
        pga,
        "build_pg_graph_search_adapter_from_env",
        lambda store, *, version_key, environ: adapter,
    )

    env = {
        "NEURON_LBRAIN_PGVECTOR_DSN": "postgresql://fake/db",
        "LLM_BRAIN_PGVECTOR_DSN": "postgresql://fake/db",
        "NEURON_LBRAIN_PG_GRAPH_VERSION_KEY": "sha256:" + "a" * 64,
    }
    fns, lanes, diagnostics = cli.build_search_fns_from_env(
        configs=("pg_only", "pg_plus_pg_graph"), ledger_path="unused.sqlite", environ=env
    )

    assert set(fns) == {"pg_only", "pg_plus_pg_graph"}
    assert lanes["pg_plus_pg_graph"]["pg_graph_tables"] is True
    assert (
        getattr(fns["pg_plus_pg_graph"], "_consume_dropped_candidates")
        == adapter.consume_last_dropped_candidates
    )
    assert fns["pg_plus_pg_graph"]("q", "/project/demo", 3) == []
    assert diagnostics == {"pg_plus_pg_graph": adapter.diagnostics}
