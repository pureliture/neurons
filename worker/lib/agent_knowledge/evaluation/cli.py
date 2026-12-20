"""CLI: ``python -m agent_knowledge.evaluation.cli`` (graph vs PG-only A/B).

Default is dry-run: validates the query set and writes a plan-only report
without touching any datastore. ``--no-dry-run`` builds the real search
services from existing env wiring (``NEURON_LBRAIN_PGVECTOR_DSN`` /
``LLM_BRAIN_PGVECTOR_DSN`` / ``NEURON_LEDGER_PG_DSN``, Pi graph env) and
executes both configurations. Output contains aggregate numbers only.

``--judge model`` and ``--answer model`` are opt-in: prompt text (memory only)
is sent to the already-configured internal model endpoint built from the
existing model env (``resolve_model_connection_config`` +
``build_openai_compat_completion_fn``). No endpoint is configured for you
and failure to resolve one fails fast instead of silently skipping the
judge. ``--judge none`` (default) never enables judging; the legacy
in-process ``judge=`` injection in ``core.run_evaluation`` is unchanged.

``--fusion`` adds per-strategy aggregate sections over the two paired
result lists (default: ``concat``). Merge rules are in-memory and covered
in ``worker/docs/runbooks/graph-ab-evaluation.md``.

``--relational``은 검증된 top-k 경로와 사실 정밀도를 추가하고,
``--answer model``은 검색 결과로 답변을 생성한다. ``--judge model``은
생성된 답변 또는 입력 파일에 있는 답변의 경로 사용을 판정한다.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from .core import (
    DEFAULT_BASE_CONFIG,
    DEFAULT_FUSION,
    DEFAULT_PG_GRAPH_CONFIG,
    DEFAULT_TREATMENT_CONFIG,
    FUSION_NAMES,
    SUPPORTED_CONFIGS,
    CompletionFn,
    EvaluationError,
    FusionSpec,
    GradedJudge,
    QueryInput,
    SearchFn,
    assert_aggregate_only,
    load_queries,
    make_model_graded_judge,
    parse_fusion_specs,
    run_evaluation,
    validate_min_score,
)
from .relational import RELATIONAL_CONFIGS, RELATIONAL_SCHEMA, load_relational_queries

_PG_DSN_ENVS = ("NEURON_LBRAIN_PGVECTOR_DSN", "LLM_BRAIN_PGVECTOR_DSN", "NEURON_LEDGER_PG_DSN")


def _pg_dsn(environ: Mapping[str, str]) -> str:
    return next((str(environ.get(name) or "") for name in _PG_DSN_ENVS if environ.get(name)), "")


def _response_hits(response: Mapping[str, Any]) -> list[Mapping[str, Any]]:
    """Ordered hits from a brain_query response, without double-counting lanes.

    ``results`` is the compat projection of the PG/ledger lanes; Pi graph
    facts/events are appended after it (graph-only increment lane).
    """
    hits: list[Mapping[str, Any]] = []
    for key in ("results", "session_graph", "session_graph_events"):
        lane = response.get(key)
        if isinstance(lane, list):
            hits.extend(item for item in lane if isinstance(item, Mapping))
    return hits


def _ordered_mixed_hits(
    pg_hits: Sequence[Mapping[str, Any]],
    graph_hits: Sequence[Mapping[str, Any]],
) -> list[Mapping[str, Any]]:
    """Deterministic PG-first merge; graph hits may outrank by score."""
    combined = list(pg_hits) + list(graph_hits)

    def sort_key(item: tuple[int, Mapping[str, Any]]) -> tuple[float, int, int, str]:
        index, hit = item
        value = hit.get("score")
        score = (
            float(value)
            if isinstance(value, (int, float))
            and not isinstance(value, bool)
            and math.isfinite(float(value))
            else 0.0
        )
        source_rank = 1 if hit.get("source") == "pg_graph" else 0
        return (-score, source_rank, index, str(hit.get("memory_id") or ""))

    return [hit for _, hit in sorted(enumerate(combined), key=sort_key)]


def build_search_fns_from_env(
    *,
    configs: tuple[str, ...],
    ledger_path: str,
    environ: Mapping[str, str] | None = None,
    include_relations: bool = False,
) -> tuple[
    dict[str, SearchFn],
    dict[str, dict[str, bool]],
    dict[str, Any],
]:
    """Build real search functions mirroring ``agent_knowledge.cli`` wiring.

    ``pg_only`` binds no graph adapter; ``pg_plus_graph`` binds the env Pi
    graph adapter (shadow-wrapped exactly as the service CLI does);
    ``pg_plus_pg_graph`` merges PG hits with read-only graph-table hits. Fails
    fast when the graph config is requested but no usable adapter exists,
    so a silent pg==pg comparison can never be reported as an A/B result.
    Returns (search_fns, lanes_bound, diagnostics_providers) where lanes_bound
    carries booleans only and diagnostics_providers maps a config name to a
    zero-arg callable producing aggregate-only lane diagnostics.
    """
    env = os.environ if environ is None else environ
    from ..knowledge_search_service import KnowledgeSearchService, build_index_client
    from ..ledger import Ledger

    ledger = Ledger.open_read_only(ledger_path)
    pg_search = None
    pgvector_store = None
    if _pg_dsn(env):
        from ..postgres_store.pgvector_store import PgVectorStore
        from ..rag_ingress.pg_recall import build_pg_brain_query_search_from_env

        pg_search = build_pg_brain_query_search_from_env(env)
        pgvector_store = PgVectorStore(
            dsn=_pg_dsn(env),
            pgvector_version=env.get("LLM_BRAIN_PGVECTOR_VERSION", "0.8.0"),
        )

    graph_adapter = None
    if "pg_plus_graph" in configs:
        from ..llm_brain_core.graph import (
            NullGraphMemoryAdapter,
            UnavailableGraphMemoryAdapter,
        )
        from ..llm_brain_core.runtime_graph import build_graph_adapter_from_env
        from ..llm_brain_core.shadow_search_adapter import build_shadow_search_adapter_from_env

        graph_adapter = build_shadow_search_adapter_from_env(
            build_graph_adapter_from_env(enable_flag=True),
            pgvector_store,
            env,
        )
        if isinstance(graph_adapter, (NullGraphMemoryAdapter, UnavailableGraphMemoryAdapter)):
            raise EvaluationError(
                "pg_plus_graph requested but no usable graph adapter from env; "
                "set the Pi graph env (see runbook) or drop the config"
            )

    pg_graph_adapter = None
    if DEFAULT_PG_GRAPH_CONFIG in configs:
        from ..postgres_store.pg_graph_store import PgGraphStore
        from .pg_graph_adapter import PG_GRAPH_VERSION_KEY_ENV, build_pg_graph_search_adapter_from_env

        dsn = _pg_dsn(env)
        version_key = str(env.get(PG_GRAPH_VERSION_KEY_ENV) or "").strip()
        if not dsn or not version_key:
            raise EvaluationError(
                "pg_plus_pg_graph requires a PG DSN and "
                f"{PG_GRAPH_VERSION_KEY_ENV}; see the runbook"
            )
        pg_graph_adapter = build_pg_graph_search_adapter_from_env(
            PgGraphStore(dsn=dsn), version_key=version_key, environ=env
        )

    def make_service(adapter: Any) -> KnowledgeSearchService:
        return KnowledgeSearchService(
            ledger=ledger,
            retired_index_bridge=build_index_client(),
            dataset_ids=[],
            graph_adapter=adapter,
            pg_search=pg_search,
            pgvector_store=pgvector_store,
        )

    fns: dict[str, SearchFn] = {}
    lanes: dict[str, dict[str, bool]] = {}
    for name in configs:
        is_pg_graph_lane = name == DEFAULT_PG_GRAPH_CONFIG
        service = make_service(
            None if is_pg_graph_lane else (graph_adapter if name == "pg_plus_graph" else None)
        )

        def _search(
            query: str,
            brain_id: str,
            limit_k: int,
            *,
            _service: KnowledgeSearchService = service,
            _graph: Any = pg_graph_adapter if is_pg_graph_lane else None,
        ) -> list[Mapping[str, Any]]:
            response = _service.brain_query(brain_id=brain_id, query=query, limit=limit_k)
            pg_hits = _response_hits(response)
            if _graph is None:
                return pg_hits
            return _ordered_mixed_hits(
                pg_hits, _graph.search(query, brain_id, limit_k, include_relations=include_relations)
            )

        if is_pg_graph_lane and pg_graph_adapter is not None:
            # Private attribute: the 3-tuple return contract is unchanged,
            # while core can move per-query dropped candidates in memory.
            setattr(
                _search,
                "_consume_dropped_candidates",
                pg_graph_adapter.consume_last_dropped_candidates,
            )
        fns[name] = _search
        lanes[name] = {
            "pg_recall": pg_search is not None,
            "graph": name == "pg_plus_graph" or is_pg_graph_lane,
            "pg_graph_tables": is_pg_graph_lane,
        }
    diagnostics_providers: dict[str, Any] = {}
    if pg_graph_adapter is not None:
        diagnostics_providers[DEFAULT_PG_GRAPH_CONFIG] = pg_graph_adapter.diagnostics
    return fns, lanes, diagnostics_providers


def build_model_judge_from_env(
    *,
    model: str = "",
    environ: Mapping[str, str] | None = None,
    completion_fn: CompletionFn | None = None,
) -> GradedJudge:
    """Build the opt-in 0~3 model judge from existing configured model env.

    Uses only the established paths: ``resolve_model_connection_config``
    (``LLM_BRAIN_LLM_BASE_URL``/``OPENAI_BASE_URL``, ``LLM_BRAIN_LLM_MODEL``)
    and ``build_openai_compat_completion_fn``. An injected ``completion_fn``
    (tests) bypasses env entirely. Fails fast with a content-free error
    when no base URL is configured — never a silent ``none`` fallback.
    """
    if completion_fn is not None:
        return make_model_graded_judge(completion_fn)
    return make_model_graded_judge(build_model_completion_from_env(model=model, environ=environ))


def build_model_completion_from_env(
    *,
    model: str = "",
    environ: Mapping[str, str] | None = None,
    allow_empty_text: bool = False,
) -> CompletionFn:
    """답변 생성과 판정에 사용하는 공통 모델 연결을 구성한다."""
    env = os.environ if environ is None else environ
    from ..model_connectors.env import resolve_model_connection_config
    from ..session_memory.llm_judge import DEFAULT_JUDGE_MODEL

    config = resolve_model_connection_config(env)
    if not config.llm.base_url:
        if allow_empty_text:
            raise EvaluationError(
                "--answer model requires a configured model endpoint "
                "(LLM_BRAIN_LLM_BASE_URL or OPENAI_BASE_URL)"
            )
        raise EvaluationError(
            "--judge model requires a configured model endpoint "
            "(LLM_BRAIN_LLM_BASE_URL or OPENAI_BASE_URL); refusing to skip judging"
        )
    chosen_model = model or config.llm.model or DEFAULT_JUDGE_MODEL
    api_key = str(env.get("LLM_BRAIN_LLM_API_KEY") or env.get("OPENAI_API_KEY") or "")
    from ..session_memory.extraction_llm import build_openai_compat_completion_fn

    return build_openai_compat_completion_fn(
        config.llm.base_url, chosen_model, api_key=api_key, allow_empty_text=allow_empty_text
    )


def _parse_configs(raw: str) -> tuple[str, ...]:
    configs = tuple(part.strip() for part in raw.split(",") if part.strip())
    if not configs:
        raise EvaluationError("--configs must name at least one configuration")
    unknown = set(configs) - set(SUPPORTED_CONFIGS)
    if unknown:
        raise EvaluationError(f"unsupported config(s): {sorted(unknown)}; supported={list(SUPPORTED_CONFIGS)}")
    if len(set(configs)) != len(configs):
        raise EvaluationError("--configs contains duplicates")
    return configs


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="graph-ab-evaluation",
        description="Aggregate-only pg_only / pg_plus_graph / pg_plus_pg_graph evaluation",
    )
    parser.add_argument("--queries", required=True, help="JSON query set file")
    parser.add_argument("--out", required=True, help="aggregate report JSON output path")
    parser.add_argument(
        "--configs",
        help=(
            f"comma-separated subset of: {','.join(SUPPORTED_CONFIGS)} "
            "(relational default: pg_only,pg_plus_pg_graph; otherwise pg_only,pg_plus_graph)"
        ),
    )
    parser.add_argument("--relational", action="store_true", help="evaluate directed top-k paths")
    parser.add_argument(
        "--preserve-evidence",
        default=None,
        help=(
            "private directory for per-query relational evidence "
            "(requires --relational; created 0700 with a 0600 JSONL file)"
        ),
    )
    parser.add_argument(
        "--min-score",
        type=float,
        default=None,
        help="drop pg graph hits below this finite non-negative score (--relational)",
    )
    parser.add_argument("--limit-k", type=int, default=5)
    parser.add_argument("--project", default="", help="default /project/<project> for queries without one")
    parser.add_argument("--ledger", default="", help="ledger path (required for --no-dry-run)")
    parser.add_argument(
        "--dry-run",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="plan-only, no datastore access (default). Use --no-dry-run to execute.",
    )
    parser.add_argument(
        "--judge",
        choices=("none", "model"),
        default="none",
        help=(
            "'none' (default) or 'model' using the configured internal model endpoint: "
            "score hits 0~3, or judge answers under --relational; aggregates only"
        ),
    )
    parser.add_argument(
        "--answer",
        choices=("model",),
        help="generate answers from selected top-k hit text (requires --relational)",
    )
    parser.add_argument(
        "--judge-model",
        default="",
        help="override the model for judge and answer (default: LLM_BRAIN_LLM_MODEL, then the llm_judge default)",
    )
    parser.add_argument(
        "--fusion",
        default=DEFAULT_FUSION,
        help=(
            "comma-separated merge strategies over paired config results: "
            f"{list(FUSION_NAMES)}; rrf:k=<int> (default k=60), "
            "min-score=<float>, graph-weight=<float> (default: concat)"
        ),
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        if args.answer is not None and not args.relational:
            raise EvaluationError("--answer requires --relational")
        if args.preserve_evidence is not None:
            if not args.relational:
                raise EvaluationError("--preserve-evidence requires --relational")
            if not str(args.preserve_evidence).strip():
                raise EvaluationError("--preserve-evidence requires a non-empty directory")
        min_score = validate_min_score(args.min_score)
        default_configs = (
            RELATIONAL_CONFIGS if args.relational else (DEFAULT_BASE_CONFIG, DEFAULT_TREATMENT_CONFIG)
        )
        configs = _parse_configs(",".join(default_configs) if args.configs is None else args.configs)
        if args.relational and set(configs) - set(RELATIONAL_CONFIGS):
            raise EvaluationError("relational evaluation supports pg_only and pg_plus_pg_graph")
        if args.relational and not 1 <= args.limit_k <= 50:
            raise EvaluationError("limit_k must be within 1..50")
        fusion_specs: tuple[FusionSpec, ...] = parse_fusion_specs(args.fusion)
        raw_queries = json.loads(Path(args.queries).read_text(encoding="utf-8"))
        cases = (
            load_relational_queries(raw_queries, default_project=args.project)
            if args.relational else None
        )
        queries: list[QueryInput] = (
            [case.input for case in cases] if cases is not None
            else load_queries(raw_queries, default_project=args.project)
        )

        if args.dry_run:
            report: dict[str, Any] = {
                "schema": "graph_ab_evaluation.v1",
                "mode": "dry_run",
                "query_count": len(queries),
                "limit_k": args.limit_k,
                "configs_requested": list(configs),
                "fusion_requested": [spec.as_arg() for spec in fusion_specs],
                "judge": None if args.judge == "none" else "model",
            }
            if cases is not None:
                report["relational"] = {"schema": RELATIONAL_SCHEMA}
            if args.answer == "model":
                report["answer_generation"] = "model"
            assert_aggregate_only(report)
        else:
            if not args.ledger:
                raise EvaluationError("--ledger is required with --no-dry-run")
            answer_completion = (
                build_model_completion_from_env(model=args.judge_model, allow_empty_text=True)
                if args.answer == "model" else None
            )
            search_options = {"include_relations": True} if cases is not None else {}
            fns, lanes, diagnostics_providers = build_search_fns_from_env(
                configs=configs, ledger_path=args.ledger, **search_options
            )
            graded_judge = (
                build_model_judge_from_env(model=args.judge_model)
                if args.judge == "model" and cases is None else None
            )
            path_judge = None
            if args.judge == "model" and cases is not None:
                path_judge = (
                    answer_completion if answer_completion is not None
                    else build_model_completion_from_env(model=args.judge_model)
                )
            treatment = (
                DEFAULT_PG_GRAPH_CONFIG
                if DEFAULT_PG_GRAPH_CONFIG in configs
                and DEFAULT_TREATMENT_CONFIG not in configs
                else DEFAULT_TREATMENT_CONFIG
            )
            report = run_evaluation(
                queries,
                fns,
                limit_k=args.limit_k,
                treatment=treatment,
                graded_judge=graded_judge,
                fusions=fusion_specs,
                relational_queries=cases,
                path_judge=path_judge,
                answer_completion=answer_completion,
                preserve_evidence_dir=args.preserve_evidence,
                min_score=min_score,
            )
            report["lanes_bound"] = lanes
            if DEFAULT_PG_GRAPH_CONFIG in diagnostics_providers:
                report.setdefault("diagnostics", {}).setdefault("pg_graph_lane", {})[
                    "store"
                ] = diagnostics_providers[DEFAULT_PG_GRAPH_CONFIG]()
            assert_aggregate_only(report)
        Path(args.out).write_text(
            json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
    except Exception as exc:
        if not args.relational and not isinstance(exc, (OSError, ValueError)):
            raise
        reason = (
            "invalid input or unavailable evaluation dependency"
            if args.relational or isinstance(exc, OSError) else f"{type(exc).__name__}: {exc}"
        )
        print(f"graph-ab-evaluation: {reason}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
