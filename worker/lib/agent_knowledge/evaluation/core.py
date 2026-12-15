"""Aggregate-only A/B comparison of retrieval configurations.

Privacy contract
----------------
* Hit bodies are consumed in-process and dropped after fingerprint/score
  extraction. Raw identity values exist only transiently as SHA-256
  fingerprints used for set overlap within a single run.
* The report is built from an allowlist of aggregate fields and verified
  with :func:`assert_aggregate_only` before it can be written.
* A relevance judge, when supplied, runs in-process only (cluster-internal
  model injected by the caller). This module has no HTTP/external call path;
  without a judge, relevance metrics are ``None`` and all score-based
  metrics still compute.
"""

from __future__ import annotations

import hashlib
import json
import math
import re
import time
from collections import Counter
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

DEFAULT_BASE_CONFIG = "pg_only"
DEFAULT_TREATMENT_CONFIG = "pg_plus_graph"
SUPPORTED_CONFIGS = (DEFAULT_BASE_CONFIG, DEFAULT_TREATMENT_CONFIG)
REPORT_SCHEMA = "graph_ab_evaluation.v1"

# (query, brain_id, limit_k) -> ordered hits (mappings with identity/score fields)
SearchFn = Callable[[str, str, int], Iterable[Mapping[str, Any]]]
# (query, hits) -> relevance scores in [0, 1], aligned with hits. In-process only.
RelevanceJudge = Callable[[str, Sequence[Mapping[str, Any]]], Sequence[float]]

_IDENTITY_FIELDS = (
    "memory_id",
    "chunk_id",
    "knowledge_id",
    "fact_id",
    "event_id",
    "content_hash",
)
_SCORE_FIELDS = ("score", "_semantic_score", "semantic_score", "similarity", "_score")

_FORBIDDEN_KEYS = frozenset(
    {
        *_IDENTITY_FIELDS,
        "session_id_hash",
        "session_hash",
        "snippet",
        "summary",
        "fact_text",
        "fact_texts",
        "text",
        "body",
        "query",
        "queries",
        "source_hash",
        "object_id",
        "node_id",
    }
)
_FORBIDDEN_PATTERNS = (
    re.compile(r"sha256:[0-9a-f]{64}", re.IGNORECASE),
    re.compile(r"\b[0-9a-f]{64}\b", re.IGNORECASE),
)

_MAX_QUERIES = 500
_MAX_LIMIT_K = 50


class EvaluationError(ValueError):
    """Raised for invalid harness inputs (never carries hit/query content)."""


@dataclass(frozen=True)
class QueryInput:
    query: str
    brain_id: str


def _fingerprint(hit: Mapping[str, Any], *, position: int, scope: str) -> str:
    identity = ""
    for field in _IDENTITY_FIELDS:
        value = hit.get(field)
        if value:
            identity = f"{field}:{value}"
            break
    if not identity:
        # No stable identity field: config-scoped token. Counts still work;
        # such hits never overlap across configurations.
        identity = f"anonymous:{scope}:{position}"
    return hashlib.sha256(identity.encode("utf-8")).hexdigest()


def _hit_score(hit: Mapping[str, Any]) -> float | None:
    for field in _SCORE_FIELDS:
        value = hit.get(field)
        if isinstance(value, (int, float)) and math.isfinite(float(value)):
            return float(value)
    confidence = hit.get("confidence")
    if isinstance(confidence, Mapping):
        value = confidence.get("score")
        if isinstance(value, (int, float)) and math.isfinite(float(value)):
            return float(value)
    return None


def _percentile(values: Sequence[float], pct: float) -> float | None:
    """Linear-interpolation percentile (numpy default method)."""
    if not values:
        return None
    ordered = sorted(values)
    if len(ordered) == 1:
        return ordered[0]
    rank = (pct / 100.0) * (len(ordered) - 1)
    low = math.floor(rank)
    high = math.ceil(rank)
    if low == high:
        return ordered[int(rank)]
    return ordered[low] + (ordered[high] - ordered[low]) * (rank - low)


def _round(value: float | None) -> float | None:
    return None if value is None else round(float(value), 6)


def _stats(values: Sequence[float], *, with_p95: bool = False) -> dict[str, Any]:
    if not values:
        return {"count": 0, "mean": None, "p50": None, "max": None, **({"p95": None} if with_p95 else {})}
    out: dict[str, Any] = {
        "count": len(values),
        "mean": _round(sum(values) / len(values)),
        "p50": _round(_percentile(values, 50)),
        "max": _round(max(values)),
    }
    if with_p95:
        out["p95"] = _round(_percentile(values, 95))
    return out


def load_queries(raw: Any, *, default_project: str = "") -> list[QueryInput]:
    """Parse query-set JSON: a list, or ``{"queries": [...]}``.

    Items are strings or objects with ``query`` plus optional ``brain_id``
    or ``project``. Query text stays in-process; it is never echoed into
    the report.
    """
    items = raw.get("queries") if isinstance(raw, Mapping) else raw
    if not isinstance(items, list) or not items:
        raise EvaluationError("queries file must be a non-empty JSON list or {queries: [...]}")
    if len(items) > _MAX_QUERIES:
        raise EvaluationError(f"queries file exceeds {_MAX_QUERIES} entries")
    queries: list[QueryInput] = []
    for item in items:
        if isinstance(item, str):
            text, brain_id = item, ""
        elif isinstance(item, Mapping):
            text = str(item.get("query") or "")
            brain_id = str(item.get("brain_id") or "")
            if not brain_id and item.get("project"):
                brain_id = f"/project/{item['project']}"
        else:
            raise EvaluationError("each query must be a string or an object with query")
        text = text.strip()
        if not text:
            raise EvaluationError("query text must be non-empty")
        if not brain_id:
            if not default_project:
                raise EvaluationError("brain_id/project required per query or via --project")
            brain_id = f"/project/{default_project}"
        if not brain_id.startswith("/project/"):
            raise EvaluationError("brain_id must be /project/<project>")
        queries.append(QueryInput(query=text, brain_id=brain_id))
    return queries


def _run_one_config(
    name: str,
    search: SearchFn,
    queries: Sequence[QueryInput],
    *,
    limit_k: int,
    judge: RelevanceJudge | None,
    clock: Callable[[], float],
) -> tuple[dict[str, Any], dict[int, list[str]]]:
    """Run one configuration. Returns (aggregate, per-query fingerprints)."""
    returned: list[float] = []
    scores: list[float] = []
    latencies_ms: list[float] = []
    relevance: list[float] = []
    error_types: Counter[str] = Counter()
    errors = 0
    fingerprints: dict[int, list[str]] = {}

    for index, item in enumerate(queries):
        start = clock()
        try:
            hits = [h for h in search(item.query, item.brain_id, limit_k) if isinstance(h, Mapping)]
        except Exception as exc:  # aggregate-only: exception type name, never message
            errors += 1
            error_types[type(exc).__name__] += 1
            latencies_ms.append((clock() - start) * 1000.0)
            continue
        latencies_ms.append((clock() - start) * 1000.0)
        returned.append(float(len(hits)))
        fps: list[str] = []
        seen: set[str] = set()
        for position, hit in enumerate(hits):
            fp = _fingerprint(hit, position=position, scope=name)
            if fp not in seen:
                seen.add(fp)
                fps.append(fp)
            score = _hit_score(hit)
            if score is not None:
                scores.append(score)
        fingerprints[index] = fps
        if judge is not None and hits:
            try:
                judged = judge(item.query, hits)
            except Exception as exc:
                errors += 1
                error_types[f"judge:{type(exc).__name__}"] += 1
                continue
            for value in judged:
                if isinstance(value, (int, float)) and math.isfinite(float(value)):
                    relevance.append(min(1.0, max(0.0, float(value))))
        # hits go out of scope here; only fingerprints/scores survive

    succeeded = len(returned)
    aggregate = {
        "queries_attempted": len(queries),
        "queries_succeeded": succeeded,
        "errors": errors,
        "error_rate": _round(errors / len(queries)) if queries else None,
        "error_types": dict(sorted(error_types.items())),
        "returned": _stats(returned) | {"total": int(sum(returned))},
        "score": _stats(scores, with_p95=True),
        "latency_ms": {
            "count": len(latencies_ms),
            "mean": _round(sum(latencies_ms) / len(latencies_ms)) if latencies_ms else None,
            "p50": _round(_percentile(latencies_ms, 50)),
            "p95": _round(_percentile(latencies_ms, 95)),
            "max": _round(max(latencies_ms)) if latencies_ms else None,
        },
        "relevance": _stats(relevance) if judge is not None else None,
    }
    return aggregate, fingerprints


def _comparison(
    base_name: str,
    treatment_name: str,
    base_fps: Mapping[int, list[str]],
    treatment_fps: Mapping[int, list[str]],
    *,
    limit_k: int,
) -> dict[str, Any]:
    """Paired overlap/unique metrics over queries both configs answered."""
    paired = sorted(set(base_fps) & set(treatment_fps))
    overlaps: list[float] = []
    jaccards: list[float] = []
    base_recalls: list[float] = []
    treatment_unique_rates: list[float] = []
    base_unique_rates: list[float] = []
    treatment_only_total = 0
    base_only_total = 0
    union_total = 0

    for index in paired:
        base_topk = set(base_fps[index][:limit_k])
        treat_topk = set(treatment_fps[index][:limit_k])
        intersection = base_topk & treat_topk
        union = base_topk | treat_topk
        overlaps.append(len(intersection) / limit_k)
        jaccards.append(len(intersection) / len(union) if union else 1.0)
        base_recalls.append(len(intersection) / len(base_topk) if base_topk else 1.0)
        treatment_unique_rates.append(
            len(treat_topk - base_topk) / len(treat_topk) if treat_topk else 0.0
        )
        base_unique_rates.append(
            len(base_topk - treat_topk) / len(base_topk) if base_topk else 0.0
        )
        treatment_only_total += len(treat_topk - base_topk)
        base_only_total += len(base_topk - treat_topk)
        union_total += len(union)

    def mean_or_none(values: Sequence[float]) -> float | None:
        return _round(sum(values) / len(values)) if values else None

    return {
        "base": base_name,
        "treatment": treatment_name,
        "queries_compared": len(paired),
        "overlap_at_k_mean": mean_or_none(overlaps),
        "jaccard_at_k_mean": mean_or_none(jaccards),
        "base_recall_at_k_mean": mean_or_none(base_recalls),
        "treatment_unique_rate_mean": mean_or_none(treatment_unique_rates),
        "base_unique_rate_mean": mean_or_none(base_unique_rates),
        "treatment_only_total": treatment_only_total,
        "base_only_total": base_only_total,
        "union_total": union_total,
        "treatment_unique_share_of_union": (
            _round(treatment_only_total / union_total) if union_total else None
        ),
    }


def run_evaluation(
    queries: Sequence[QueryInput],
    configs: Mapping[str, SearchFn],
    *,
    limit_k: int = 5,
    base: str = DEFAULT_BASE_CONFIG,
    treatment: str = DEFAULT_TREATMENT_CONFIG,
    judge: RelevanceJudge | None = None,
    clock: Callable[[], float] = time.perf_counter,
) -> dict[str, Any]:
    if not (1 <= int(limit_k) <= _MAX_LIMIT_K):
        raise EvaluationError(f"limit_k must be within 1..{_MAX_LIMIT_K}")
    if not queries:
        raise EvaluationError("at least one query is required")
    if not configs:
        raise EvaluationError("at least one configuration is required")
    unknown = set(configs) - set(SUPPORTED_CONFIGS)
    if unknown:
        raise EvaluationError(f"unsupported config(s): {sorted(unknown)}")

    aggregates: dict[str, Any] = {}
    per_query: dict[str, dict[int, list[str]]] = {}
    for name, search in configs.items():
        aggregate, fps = _run_one_config(
            name, search, queries, limit_k=int(limit_k), judge=judge, clock=clock
        )
        aggregates[name] = aggregate
        per_query[name] = fps

    comparison = None
    if base in per_query and treatment in per_query:
        comparison = _comparison(
            base, treatment, per_query[base], per_query[treatment], limit_k=int(limit_k)
        )

    report: dict[str, Any] = {
        "schema": REPORT_SCHEMA,
        "mode": "execute",
        "query_count": len(queries),
        "limit_k": int(limit_k),
        "configs": aggregates,
        "comparison": comparison,
        "judge": "internal" if judge is not None else None,
    }
    assert_aggregate_only(report)
    return report


def assert_aggregate_only(report: Any) -> None:
    """Fail if the report carries forbidden keys or identifier-like values."""
    stack: list[Any] = [report]
    while stack:
        node = stack.pop()
        if isinstance(node, Mapping):
            for key, value in node.items():
                if str(key).casefold() in _FORBIDDEN_KEYS:
                    raise EvaluationError(f"report contains forbidden key: {key}")
                stack.append(value)
        elif isinstance(node, (list, tuple)):
            stack.extend(node)
    serialized = json.dumps(report, ensure_ascii=False, sort_keys=True)
    for pattern in _FORBIDDEN_PATTERNS:
        if pattern.search(serialized):
            raise EvaluationError("report contains an identifier-like value")
