"""CLI: ``python -m agent_knowledge.evaluation.cli`` (graph vs PG-only A/B).

Default is dry-run: validates the query set and writes a plan-only report
without touching any datastore. ``--no-dry-run`` builds the real search
services from existing env wiring (``NEURON_LBRAIN_PGVECTOR_DSN`` /
``LLM_BRAIN_PGVECTOR_DSN`` / ``NEURON_LEDGER_PG_DSN``, Pi graph env, legacy
``deterministic_neo4j`` env) and executes the selected configurations. Output
contains aggregate numbers only.

``--judge model`` is the single opt-in exception: hit text (memory only)
is sent to the already-configured internal model endpoint built from the
existing model env (``resolve_model_connection_config`` +
``build_openai_compat_completion_fn``). No endpoint is configured for you
and failure to resolve one fails fast instead of silently skipping the
judge. ``--judge none`` (default) never enables judging; the legacy
in-process ``judge=`` injection in ``core.run_evaluation`` is unchanged.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from collections.abc import Mapping
from pathlib import Path
from typing import Any, Callable

from .core import (
    DEFAULT_BASE_CONFIG,
    LEGACY_TREATMENT_CONFIG,
    SUPPORTED_CONFIGS,
    CompletionFn,
    EvaluationError,
    GradedJudge,
    QueryInput,
    SearchFn,
    assert_aggregate_only,
    load_queries,
    make_model_graded_judge,
    run_evaluation,
)

_PG_DSN_ENVS = ("NEURON_LBRAIN_PGVECTOR_DSN", "LLM_BRAIN_PGVECTOR_DSN", "NEURON_LEDGER_PG_DSN")
_MAX_LEGACY_HIT_TEXT_CHARS = 2000
_LEGACY_TEXT_FIELDS = ("summary", "title", "fact_text", "text")


def _pg_dsn(environ: Mapping[str, str]) -> str:
    return next((str(environ.get(name) or "") for name in _PG_DSN_ENVS if environ.get(name)), "")


def build_legacy_adapter_from_env(
    env: Mapping[str, str],
    *,
    build_fn: Callable[..., Any] | None = None,
) -> Any:
    """Build the legacy ``deterministic_neo4j`` read adapter, never the Pi lane.

    Reuses the shared runtime builder with an explicit env override so Pi
    cannot be selected even when Pi env is set. No new connection path or
    credential is introduced.
    """
    if build_fn is None:
        from ..llm_brain_core.runtime_graph import (
            build_graph_adapter_from_env as shared_builder,
        )

        build_fn = shared_builder
    forced = dict(env)
    forced["LLM_BRAIN_PI_GRAPH_ENABLED"] = "false"
    forced["LLM_BRAIN_GRAPH_BACKEND"] = "deterministic_neo4j"
    return build_fn(environ=forced, enable_flag=True)


def _legacy_episode_hit(episode: Any) -> Mapping[str, Any]:
    """Map a legacy graph episode to a harness hit (identity + judge text only)."""
    payload = getattr(episode, "payload", None)
    if not isinstance(payload, Mapping):
        payload = {}
    memory_id = str(payload.get("authority_memory_id") or "")
    if not memory_id:
        memory_id = str(getattr(episode, "episode_id", "") or "")
    text = ""
    for field in _LEGACY_TEXT_FIELDS:
        value = payload.get(field)
        if isinstance(value, str) and value.strip():
            text = value.strip()[:_MAX_LEGACY_HIT_TEXT_CHARS]
            break
    return {"memory_id": memory_id, "summary": text}


def _legacy_hits(
    service: Any,
    adapter: Any,
    *,
    query: str,
    brain_id: str,
    limit_k: int,
) -> list[Mapping[str, Any]]:
    """PG hits from a graph-free service + legacy graph-only increment hits.

    The PG service is built without any graph adapter, so ``session_graph``
    (the Pi lane) is never populated. Only ``adapter`` (legacy
    deterministic_neo4j) contributes the increment hits.
    """
    response = service.brain_query(brain_id=brain_id, query=query, limit=limit_k)
    hits = list(_response_hits(response))
    result = adapter.search_context(brain_id=brain_id, query=query, limit=limit_k)
    if getattr(result, "status", "") == "available":
        hits.extend(
            _legacy_episode_hit(episode)
            for episode in (getattr(result, "episodes", ()) or ())
        )
    return hits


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


def build_search_fns_from_env(
    *,
    configs: tuple[str, ...],
    ledger_path: str,
    environ: Mapping[str, str] | None = None,
) -> tuple[dict[str, SearchFn], dict[str, dict[str, bool]]]:
    """Build real search functions mirroring ``agent_knowledge.cli`` wiring.

    ``pg_only`` binds no graph adapter; ``pg_plus_graph`` binds the env Pi
    graph adapter (shadow-wrapped exactly as the service CLI does);
    ``pg_plus_legacy_graph`` binds the legacy deterministic_neo4j adapter to
    a graph-free PG service (no Pi). Fails fast when a graph config is
    requested but no usable adapter exists, so a silent pg==pg comparison
    can never be reported as an A/B result. Returns (search_fns,
    lanes_bound) where lanes_bound carries booleans only.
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

    from ..llm_brain_core.graph import (
        NullGraphMemoryAdapter,
        UnavailableGraphMemoryAdapter,
    )

    graph_adapter = None
    if "pg_plus_graph" in configs:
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

    legacy_adapter = None
    if LEGACY_TREATMENT_CONFIG in configs:
        legacy_adapter = build_legacy_adapter_from_env(env)
        if isinstance(legacy_adapter, (NullGraphMemoryAdapter, UnavailableGraphMemoryAdapter)):
            raise EvaluationError(
                "pg_plus_legacy_graph requested but no usable deterministic_neo4j "
                "adapter from env; set LLM_BRAIN_NEO4J_URI (legacy read env, see "
                "runbook) or drop the config"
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
        if name == LEGACY_TREATMENT_CONFIG:
            # Graph-free PG service: no Pi adapter, so session_graph stays empty.
            pg_service = make_service(None)

            def _search_legacy(
                query: str,
                brain_id: str,
                limit_k: int,
                *,
                _service: KnowledgeSearchService = pg_service,
                _adapter: Any = legacy_adapter,
            ) -> list[Mapping[str, Any]]:
                return _legacy_hits(
                    _service, _adapter,
                    query=query, brain_id=brain_id, limit_k=limit_k,
                )

            fns[name] = _search_legacy
            lanes[name] = {
                "pg_recall": pg_search is not None,
                "graph": False,
                "legacy_graph": True,
            }
            continue

        service = make_service(graph_adapter if name == "pg_plus_graph" else None)

        def _search(
            query: str,
            brain_id: str,
            limit_k: int,
            *,
            _service: KnowledgeSearchService = service,
        ) -> list[Mapping[str, Any]]:
            response = _service.brain_query(brain_id=brain_id, query=query, limit=limit_k)
            return _response_hits(response)

        fns[name] = _search
        lanes[name] = {
            "pg_recall": pg_search is not None,
            "graph": name == "pg_plus_graph",
        }
    return fns, lanes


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
    env = os.environ if environ is None else environ
    from ..model_connectors.env import resolve_model_connection_config
    from ..session_memory.llm_judge import DEFAULT_JUDGE_MODEL

    config = resolve_model_connection_config(env)
    if not config.llm.base_url:
        raise EvaluationError(
            "--judge model requires a configured model endpoint "
            "(LLM_BRAIN_LLM_BASE_URL or OPENAI_BASE_URL); refusing to skip judging"
        )
    chosen_model = model or config.llm.model or DEFAULT_JUDGE_MODEL
    api_key = str(env.get("LLM_BRAIN_LLM_API_KEY") or env.get("OPENAI_API_KEY") or "")
    from ..session_memory.extraction_llm import build_openai_compat_completion_fn

    completion = build_openai_compat_completion_fn(
        config.llm.base_url, chosen_model, api_key=api_key
    )
    return make_model_graded_judge(completion)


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
        description=(
            "Aggregate-only pg_only vs pg_plus_graph / pg_plus_legacy_graph A/B evaluation"
        ),
    )
    parser.add_argument("--queries", required=True, help="JSON query set file")
    parser.add_argument("--out", required=True, help="aggregate report JSON output path")
    parser.add_argument(
        "--configs",
        default="pg_only,pg_plus_graph",
        help="comma-separated subset of: pg_only,pg_plus_graph,pg_plus_legacy_graph",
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
            "relevance judging: 'none' (default, no judging) or 'model' — send hit text "
            "in memory to the already-configured internal model endpoint (existing env) "
            "and score each top-k hit 0~3; report carries aggregates only"
        ),
    )
    parser.add_argument(
        "--judge-model",
        default="",
        help="override the judge model for --judge model (default: LLM_BRAIN_LLM_MODEL, then the llm_judge default)",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        configs = _parse_configs(args.configs)
        raw_queries = json.loads(Path(args.queries).read_text(encoding="utf-8"))
        queries: list[QueryInput] = load_queries(raw_queries, default_project=args.project)

        if args.dry_run:
            report: dict[str, Any] = {
                "schema": "graph_ab_evaluation.v1",
                "mode": "dry_run",
                "query_count": len(queries),
                "limit_k": args.limit_k,
                "configs_requested": list(configs),
                "judge": None if args.judge == "none" else "model",
            }
            assert_aggregate_only(report)
        else:
            if not args.ledger:
                raise EvaluationError("--ledger is required with --no-dry-run")
            fns, lanes = build_search_fns_from_env(configs=configs, ledger_path=args.ledger)
            graded_judge = (
                build_model_judge_from_env(model=args.judge_model) if args.judge == "model" else None
            )
            treatments = tuple(name for name in configs if name != DEFAULT_BASE_CONFIG)
            report = run_evaluation(
                queries,
                fns,
                limit_k=args.limit_k,
                graded_judge=graded_judge,
                treatments=treatments if len(treatments) > 1 else None,
            )
            report["lanes_bound"] = lanes
            assert_aggregate_only(report)
    except (EvaluationError, OSError, ValueError) as exc:
        print(f"graph-ab-evaluation: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 2

    Path(args.out).write_text(
        json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
