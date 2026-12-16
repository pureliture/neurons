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
* The opt-in graded (0~3) model judge follows the same rule: hit text is
  placed in the prompt only in memory and handed to an injected completion
  function (the existing configured model client built by the CLI). Its
  parsed per-item scores are reduced to aggregate numbers in the same run;
  raw judge output and hit bodies never reach the report or logs.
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
LEGACY_TREATMENT_CONFIG = "pg_plus_legacy_graph"
SUPPORTED_CONFIGS = (
    DEFAULT_BASE_CONFIG,
    DEFAULT_TREATMENT_CONFIG,
    LEGACY_TREATMENT_CONFIG,
)
REPORT_SCHEMA = "graph_ab_evaluation.v1"

# (query, brain_id, limit_k) -> ordered hits (mappings with identity/score fields)
SearchFn = Callable[[str, str, int], Iterable[Mapping[str, Any]]]
# (query, hits) -> relevance scores in [0, 1], aligned with hits. In-process only.
RelevanceJudge = Callable[[str, Sequence[Mapping[str, Any]]], Sequence[float]]
# chat messages -> assistant text (existing model-client shape, e.g.
# ``session_memory.extraction_llm.build_openai_compat_completion_fn``).
CompletionFn = Callable[[list[dict[str, str]]], str]
# (query, hits) -> per-hit graded scores in [0, 3] (int) or None, aligned
# with hits. ``None``/out-of-range/missing entries count as per-item judge
# errors. In-process only; supplied by ``make_model_graded_judge``.
GradedJudge = Callable[[str, Sequence[Mapping[str, Any]]], Sequence[Any]]

JUDGE_SCORE_MAX = 3
RELEVANT_SCORE_MIN = 2  # graded score >= 2 counts as relevant

_HIT_TEXT_FIELDS = ("summary", "snippet", "fact_text", "text", "body", "content", "title")
_MAX_JUDGE_TEXT_CHARS = 2000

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


def _graded_value(value: Any, *, allow_str: bool = False) -> int | None:
    """Coerce a judge score to an int in [0, JUDGE_SCORE_MAX], else None."""
    if isinstance(value, bool):
        return None
    if allow_str and isinstance(value, str):
        value = value.strip()
        if not value:
            return None
        try:
            value = float(value)
        except ValueError:
            return None
    if isinstance(value, int):
        number = value
    elif isinstance(value, float) and math.isfinite(value) and value.is_integer():
        number = int(value)
    else:
        return None
    return number if 0 <= number <= JUDGE_SCORE_MAX else None


def _hit_text(hit: Mapping[str, Any]) -> str:
    """In-memory prompt text for one hit (identity fields never included)."""
    for field in _HIT_TEXT_FIELDS:
        value = hit.get(field)
        if isinstance(value, str) and value.strip():
            return value.strip()[:_MAX_JUDGE_TEXT_CHARS]
    return ""


def build_graded_judge_messages(query: str, hit_texts: Sequence[str]) -> list[dict[str, str]]:
    """Numbered prompt: query + results -> per-number 0~3 scores JSON only."""
    system = (
        "You are a relevance judge for a memory retrieval system. "
        f"Score each numbered result from 0 to {JUDGE_SCORE_MAX} for relevance to the query "
        "(0=irrelevant, 1=weakly related, 2=relevant, 3=directly answers the query). "
        'Respond with ONLY a JSON object: {"scores": [<one int per result number, in order>]}'
    )
    lines = "\n\n".join(
        f"[{number}] {text}" for number, text in enumerate(hit_texts, start=1)
    )
    user = f"QUERY:\n{query.strip()[:_MAX_JUDGE_TEXT_CHARS]}\n\nRESULTS:\n{lines}\n\nANSWER:"
    return [
        {"role": "system", "content": system},
        {"role": "user", "content": user},
    ]


def parse_graded_scores(raw: Any, expected: int) -> list[int | None]:
    """Parse judge JSON into per-item 0~3 scores aligned to ``expected`` items.

    Accepted shapes: ``{"scores": [...]}``, a bare list, or a 1-based map
    ``{"1": score, ...}`` (optionally fenced / wrapped in prose). Anything
    unparsable, out of range, or missing becomes ``None`` for that item so
    the caller can count it as a per-item judge error. Never raises and
    never embeds ``raw`` in an error.
    """
    if expected <= 0:
        return []
    invalid: list[int | None] = [None] * expected
    if not isinstance(raw, str) or not raw.strip():
        return invalid
    text = raw.strip()
    if text.startswith("```"):
        text = text.strip("`").strip()
        if text[:4].lower() == "json":
            text = text[4:].strip()
    parsed: Any = None
    try:
        parsed = json.loads(text)
    except ValueError:
        starts = [i for i in (text.find("{"), text.find("[")) if i >= 0]
        ends = [i for i in (text.rfind("}"), text.rfind("]")) if i >= 0]
        if not starts or not ends:
            return invalid
        try:
            parsed = json.loads(text[min(starts) : max(ends) + 1])
        except ValueError:
            return invalid
    sequence: Any = None
    if isinstance(parsed, list):
        sequence = parsed
    elif isinstance(parsed, Mapping):
        inner = parsed.get("scores")
        if isinstance(inner, list):
            sequence = inner
        elif isinstance(inner, Mapping):
            sequence = [inner.get(str(n)) for n in range(1, expected + 1)]
        else:
            sequence = [parsed.get(str(n)) for n in range(1, expected + 1)]
    if not isinstance(sequence, list):
        return invalid
    scores = [
        _graded_value(sequence[pos], allow_str=True) if pos < len(sequence) else None
        for pos in range(expected)
    ]
    return scores


def make_model_graded_judge(completion_fn: CompletionFn) -> GradedJudge:
    """Adapt an injected completion client to a per-hit 0~3 graded judge.

    ``completion_fn`` is the existing configured model path (messages ->
    assistant text). Transport errors propagate to the caller, which counts
    them per item by exception type only.
    """

    def _judge(query: str, hits: Sequence[Mapping[str, Any]]) -> list[int | None]:
        texts = [_hit_text(hit) for hit in hits]
        raw = completion_fn(build_graded_judge_messages(query, texts))
        return parse_graded_scores(raw, len(texts))

    return _judge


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
    graded_judge: GradedJudge | None,
    clock: Callable[[], float],
) -> tuple[dict[str, Any], dict[int, list[str]], dict[int, dict[str, int]]]:
    """Run one configuration: (aggregate, per-query fingerprints, per-query graded scores by fingerprint)."""
    returned: list[float] = []
    scores: list[float] = []
    latencies_ms: list[float] = []
    relevance: list[float] = []
    graded_scores: list[int] = []
    graded_by_query: dict[int, dict[str, int]] = {}
    judge_errors = 0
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
        hit_fps: list[str] = []
        seen: set[str] = set()
        for position, hit in enumerate(hits):
            fp = _fingerprint(hit, position=position, scope=name)
            hit_fps.append(fp)
            if fp not in seen:
                seen.add(fp)
                fps.append(fp)
            score = _hit_score(hit)
            if score is not None:
                scores.append(score)
        fingerprints[index] = fps
        if graded_judge is not None and hits:
            try:
                raw_scores = list(graded_judge(item.query, hits))
            except Exception as exc:  # per-item count; type name only, never the message
                judge_errors += len(hits)
                errors += len(hits)
                error_types[f"judge:{type(exc).__name__}"] += len(hits)
            else:
                per_query_scores: dict[str, int] = {}
                for position, fp in enumerate(hit_fps):
                    value = _graded_value(raw_scores[position]) if position < len(raw_scores) else None
                    if value is None:
                        judge_errors += 1
                        errors += 1
                        error_types["judge:InvalidScore"] += 1
                        continue
                    graded_scores.append(value)
                    per_query_scores.setdefault(fp, value)
                if per_query_scores:
                    graded_by_query[index] = per_query_scores
        elif judge is not None and hits:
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
        "judged_relevance": (
            {
                "count": len(graded_scores),
                "mean": _round(sum(graded_scores) / len(graded_scores)) if graded_scores else None,
                "relevant_count": sum(1 for value in graded_scores if value >= RELEVANT_SCORE_MIN),
                "relevant_rate": (
                    _round(
                        sum(1 for value in graded_scores if value >= RELEVANT_SCORE_MIN)
                        / len(graded_scores)
                    )
                    if graded_scores
                    else None
                ),
                "judge_errors": judge_errors,
            }
            if graded_judge is not None
            else None
        ),
    }
    return aggregate, fingerprints, graded_by_query


def _comparison(
    base_name: str,
    treatment_name: str,
    base_fps: Mapping[int, list[str]],
    treatment_fps: Mapping[int, list[str]],
    *,
    limit_k: int,
    treatment_graded: Mapping[int, Mapping[str, int]] | None = None,
) -> dict[str, Any]:
    """Paired overlap/unique metrics over queries both configs answered.

    With a graded judge, also reports relevance over treatment-only
    (graph-unique) hits: fingerprints present in the treatment top-k but
    absent from the base top-k, restricted to hits with a valid score.
    """
    paired = sorted(set(base_fps) & set(treatment_fps))
    overlaps: list[float] = []
    jaccards: list[float] = []
    base_recalls: list[float] = []
    treatment_unique_rates: list[float] = []
    base_unique_rates: list[float] = []
    treatment_only_total = 0
    treatment_unique_scores: list[int] = []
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
        if treatment_graded is not None:
            scored = treatment_graded.get(index, {})
            treatment_unique_scores.extend(
                scored[fp] for fp in (treat_topk - base_topk) if fp in scored
            )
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
        "treatment_unique_judged_count": len(treatment_unique_scores),
        "treatment_unique_relevant_count": sum(
            1 for value in treatment_unique_scores if value >= RELEVANT_SCORE_MIN
        ),
        "treatment_unique_relevant_rate": (
            _round(
                sum(1 for value in treatment_unique_scores if value >= RELEVANT_SCORE_MIN)
                / len(treatment_unique_scores)
            )
            if treatment_unique_scores
            else None
        ),
        "treatment_unique_mean_score": (
            _round(sum(treatment_unique_scores) / len(treatment_unique_scores))
            if treatment_unique_scores
            else None
        ),
    }


def run_evaluation(
    queries: Sequence[QueryInput],
    configs: Mapping[str, SearchFn],
    *,
    limit_k: int = 5,
    base: str = DEFAULT_BASE_CONFIG,
    treatment: str = DEFAULT_TREATMENT_CONFIG,
    treatments: Sequence[str] | None = None,
    judge: RelevanceJudge | None = None,
    graded_judge: GradedJudge | None = None,
    clock: Callable[[], float] = time.perf_counter,
) -> dict[str, Any]:
    """Run each config and compare every treatment against ``base``.

    ``treatments`` (when supplied) selects the treatment lanes to compare;
    each gets its own paired metrics, including unique-hit relevance. With no
    ``treatments`` the legacy single ``comparison`` (base vs ``treatment``)
    is preserved.
    """
    if judge is not None and graded_judge is not None:
        raise EvaluationError("judge and graded_judge are mutually exclusive")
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
    per_query_graded: dict[str, dict[int, dict[str, int]]] = {}
    for name, search in configs.items():
        aggregate, fps, graded = _run_one_config(
            name,
            search,
            queries,
            limit_k=int(limit_k),
            judge=judge,
            graded_judge=graded_judge,
            clock=clock,
        )
        aggregates[name] = aggregate
        per_query[name] = fps
        per_query_graded[name] = graded

    treatment_names: tuple[str, ...] = (treatment,) if treatments is None else tuple(treatments)
    comparison = None
    comparisons: dict[str, Any] | None = None
    if base in per_query:
        built: dict[str, Any] = {}
        for name in treatment_names:
            if name not in per_query:
                continue
            built[name] = _comparison(
                base,
                name,
                per_query[base],
                per_query[name],
                limit_k=int(limit_k),
                treatment_graded=(
                    per_query_graded.get(name) if graded_judge is not None else None
                ),
            )
        if treatments is None:
            comparison = built.get(treatment)
        else:
            comparisons = built
            if len(built) == 1:
                comparison = next(iter(built.values()))

    report: dict[str, Any] = {
        "schema": REPORT_SCHEMA,
        "mode": "execute",
        "query_count": len(queries),
        "limit_k": int(limit_k),
        "configs": aggregates,
        "comparison": comparison,
        "judge": "model" if graded_judge is not None else ("internal" if judge is not None else None),
    }
    if comparisons is not None:
        report["comparisons"] = comparisons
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
