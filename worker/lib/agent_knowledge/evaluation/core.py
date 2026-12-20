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
* Optional fusion strategies merge the two per-query result lists in memory
  only. Merge keys are in-run fingerprints, never raw identifiers, and the
  report carries aggregate sections per strategy.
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
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from .relational import RelationalQuery

DEFAULT_BASE_CONFIG = "pg_only"
DEFAULT_TREATMENT_CONFIG = "pg_plus_graph"
DEFAULT_PG_GRAPH_CONFIG = "pg_plus_pg_graph"
SUPPORTED_CONFIGS = (
    DEFAULT_BASE_CONFIG,
    DEFAULT_TREATMENT_CONFIG,
    DEFAULT_PG_GRAPH_CONFIG,
)
REPORT_SCHEMA = "graph_ab_evaluation.v1"

# ``source`` tag marking hits produced by the pg graph-table lane
# (``pg_graph_adapter``). Kept here so merge diagnostics can identify the
# lane without importing the adapter module.
PG_GRAPH_HIT_SOURCE = "pg_graph"

DEFAULT_FUSION = "concat"
FUSION_NAMES = ("concat", "rrf", "min-score", "graph-weight")
DEFAULT_RRF_K = 60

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


@dataclass(frozen=True)
class FusionSpec:
    """One deterministic merge rule over a paired base/treatment query."""

    name: str
    k: int = DEFAULT_RRF_K
    threshold: float | None = None
    weight: float | None = None

    def as_arg(self) -> str:
        if self.name == "rrf" and self.k != DEFAULT_RRF_K:
            return f"rrf:k={self.k}"
        if self.name == "min-score" and self.threshold is not None:
            return f"min-score={self.threshold}"
        if self.name == "graph-weight" and self.weight is not None:
            return f"graph-weight={self.weight}"
        return self.name


# (aggregate, per-query fps, per-query graded scores, per-query (fp, hit) pairs,
#  per-query latency ms). Hits stay in-process and never reach the report.
ConfigRun = tuple[
    dict[str, Any],
    dict[int, list[str]],
    dict[int, dict[str, int]],
    dict[int, list[tuple[str, Mapping[str, Any]]]],
    dict[int, float],
]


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


def _validate_fusion_spec(spec: FusionSpec) -> FusionSpec:
    """Validate a prebuilt ``FusionSpec``; return it unchanged on success."""
    if spec.name not in FUSION_NAMES:
        raise EvaluationError("unsupported fusion strategy")
    if isinstance(spec.k, bool) or isinstance(spec.threshold, bool) or isinstance(spec.weight, bool):
        raise EvaluationError("fusion parameters must not be bool")
    if spec.name == "concat":
        if spec.k != DEFAULT_RRF_K or spec.threshold is not None or spec.weight is not None:
            raise EvaluationError("concat takes no parameter")
    elif spec.name == "rrf":
        if (
            not isinstance(spec.k, int)
            or spec.k < 0
            or spec.threshold is not None
            or spec.weight is not None
        ):
            raise EvaluationError("rrf has invalid parameters")
    elif spec.name == "min-score":
        threshold = spec.threshold
        if (
            threshold is None
            or not isinstance(threshold, (int, float))
            or not math.isfinite(float(threshold))
            or spec.k != DEFAULT_RRF_K
            or spec.weight is not None
        ):
            raise EvaluationError("min-score requires a finite threshold")
    else:
        weight = spec.weight
        if (
            weight is None
            or not isinstance(weight, (int, float))
            or not math.isfinite(float(weight))
            or float(weight) < 0
            or spec.k != DEFAULT_RRF_K
            or spec.threshold is not None
        ):
            raise EvaluationError("graph-weight requires a finite non-negative weight")
    return spec


def _parse_fusion_token(token: str) -> FusionSpec:
    """Parse one comma-separated ``--fusion`` token into a validated spec."""
    head, equals, argument = token.strip().lower().partition("=")
    name, colon, option = head.partition(":")
    name = name.strip()
    spec: FusionSpec
    if name == "concat":
        if equals or colon:
            raise EvaluationError("concat takes no parameter")
        spec = FusionSpec(name)
    elif name == "rrf":
        k = DEFAULT_RRF_K
        if colon:
            if option.strip() != "k" or not equals:
                raise EvaluationError("rrf parameter must be rrf:k=<int>")
            try:
                k = int(argument.strip())
            except ValueError as exc:
                raise EvaluationError("rrf k must be an integer") from exc
            if k < 0:
                raise EvaluationError("rrf k must be non-negative")
        elif equals:
            raise EvaluationError("rrf parameter must be rrf:k=<int>")
        spec = FusionSpec(name, k=k)
    elif name in ("min-score", "graph-weight"):
        if colon or not equals:
            raise EvaluationError(f"{name} requires =<float>")
        try:
            value = float(argument.strip())
        except ValueError as exc:
            raise EvaluationError(f"{name} must be a finite number") from exc
        if not math.isfinite(value) or (name == "graph-weight" and value < 0):
            raise EvaluationError(f"{name} has an invalid value")
        if name == "min-score":
            spec = FusionSpec(name, threshold=value)
        else:
            spec = FusionSpec(name, weight=value)
    else:
        raise EvaluationError("unsupported fusion strategy")
    return _validate_fusion_spec(spec)


def parse_fusion_specs(
    raw: str | FusionSpec | Sequence[str | FusionSpec] | None = None,
) -> tuple[FusionSpec, ...]:
    """Parse ``--fusion`` entries; ``None`` means the concat default.

    Accepted syntax: ``concat``, ``rrf`` / ``rrf:k=<int>`` (k >= 0),
    ``min-score=<float>``, ``graph-weight=<float>`` (w >= 0). A prebuilt
    ``FusionSpec`` or a sequence mixing strings and specs is accepted and
    validated. An explicit empty sequence disables fusion; an empty CLI
    string keeps the default.
    """
    if raw is None:
        return (FusionSpec(DEFAULT_FUSION),)
    if isinstance(raw, FusionSpec):
        return (_validate_fusion_spec(raw),)
    if isinstance(raw, str):
        tokens = [part for part in raw.split(",") if part.strip()]
        if not tokens:
            return (FusionSpec(DEFAULT_FUSION),)
        specs = [_parse_fusion_token(token) for token in tokens]
    elif isinstance(raw, Sequence) and not isinstance(raw, (bytes, bytearray)):
        specs = []
        for item in raw:
            if isinstance(item, FusionSpec):
                specs.append(_validate_fusion_spec(item))
                continue
            for part in str(item).split(","):
                if part.strip():
                    specs.append(_parse_fusion_token(part))
    else:
        raise EvaluationError("fusion input must be a string, FusionSpec, or a sequence")
    if len({spec.name for spec in specs}) != len(specs):
        raise EvaluationError("duplicate fusion strategy")
    return tuple(specs)


def fuse_hits(
    spec: FusionSpec,
    base: Sequence[tuple[str, Mapping[str, Any]]],
    treatment: Sequence[tuple[str, Mapping[str, Any]]],
    *,
    limit_k: int,
) -> list[Mapping[str, Any]]:
    """Merge two ranked lanes into a deterministic top-k list.

    Lanes are ``(fingerprint, hit)`` pairs in rank order: ``base`` first,
    then ``treatment``. Fingerprint dedupe keeps the first occurrence, so a
    hit shared by both lanes counts as base (graph-weight applies only to
    treatment-only hits). Missing scores are 0 for ordering and are excluded
    by min-score. Ties keep base before treatment, then earlier rank.
    """
    spec = _validate_fusion_spec(spec)
    ranked: list[tuple[str, Mapping[str, Any], str, int]] = []
    seen: set[str] = set()
    for lane, pairs in (("base", base), ("treatment", treatment)):
        for rank, (fp, hit) in enumerate(pairs, start=1):
            if fp in seen:
                continue
            seen.add(fp)
            ranked.append((fp, hit, lane, rank))

    fused_scores: dict[str, float] = {}
    if spec.name == "rrf":
        for pairs in (base, treatment):
            for rank, (fp, _) in enumerate(pairs, start=1):
                fused_scores[fp] = fused_scores.get(fp, 0.0) + 1.0 / (spec.k + rank)

    selected: list[tuple[str, Mapping[str, Any], str, int, float]] = []
    for order, (fp, hit, lane, rank) in enumerate(ranked):
        original = _hit_score(hit)
        if spec.name == "min-score":
            if original is None or original < spec.threshold:
                continue
            effective = original
        elif spec.name == "rrf":
            effective = fused_scores[fp]
        elif spec.name == "graph-weight":
            effective = (original or 0.0) * (spec.weight if lane == "treatment" else 1.0)
        else:  # concat: preserve lane order and original scores
            effective = original if original is not None else 0.0
        selected.append((fp, hit, lane, order, effective))

    if spec.name in ("rrf", "graph-weight"):
        selected.sort(key=lambda item: (-item[4], 0 if item[2] == "base" else 1, item[3]))
    ordered = selected[:limit_k]

    fused: list[Mapping[str, Any]] = []
    for fp, hit, _, _, effective in ordered:
        copied = dict(hit)
        if spec.name in ("rrf", "graph-weight"):
            copied["score"] = effective
        fused.append(copied)
    return fused


def validate_min_score(value: Any) -> float | None:
    """Validate an optional relational score threshold without echoing it."""
    if value is None:
        return None
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not math.isfinite(float(value))
        or float(value) < 0
    ):
        raise EvaluationError("min_score must be a finite non-negative number")
    return float(value)


def _run_one_config(
    name: str,
    search: SearchFn,
    queries: Sequence[QueryInput],
    *,
    limit_k: int,
    judge: RelevanceJudge | None,
    graded_judge: GradedJudge | None,
    clock: Callable[[], float],
    dropped_out: dict[int, list[Mapping[str, Any]]] | None = None,
) -> ConfigRun:
    """Run one configuration; hits stay in-process (see :data:`ConfigRun`).

    When ``dropped_out`` is supplied, a search function carrying the private
    ``_consume_dropped_candidates`` attribute has its per-query dropped
    candidates moved into it in memory and cleared from the adapter.
    """
    returned: list[float] = []
    scores: list[float] = []
    latencies_ms: list[float] = []
    relevance: list[float] = []
    graded_scores: list[int] = []
    graded_by_query: dict[int, dict[str, int]] = {}
    hit_pairs_by_query: dict[int, list[tuple[str, Mapping[str, Any]]]] = {}
    latency_by_query: dict[int, float] = {}
    judge_errors = 0
    error_types: Counter[str] = Counter()
    errors = 0
    fingerprints: dict[int, list[str]] = {}

    def collect_dropped(index: int) -> None:
        if dropped_out is None:
            return
        consumer = getattr(search, "_consume_dropped_candidates", None)
        if not callable(consumer):
            return
        try:
            entries = list(consumer())
        except Exception:  # dropped evidence is best-effort, never a search failure
            entries = []
        if entries:
            dropped_out[index] = entries

    for index, item in enumerate(queries):
        start = clock()
        try:
            hits = [h for h in search(item.query, item.brain_id, limit_k) if isinstance(h, Mapping)]
        except Exception as exc:  # aggregate-only: exception type name, never message
            errors += 1
            error_types[type(exc).__name__] += 1
            elapsed_ms = (clock() - start) * 1000.0
            collect_dropped(index)
            latencies_ms.append(elapsed_ms)
            continue
        elapsed_ms = (clock() - start) * 1000.0
        collect_dropped(index)
        latencies_ms.append(elapsed_ms)
        latency_by_query[index] = latencies_ms[-1]
        returned.append(float(len(hits)))
        fps: list[str] = []
        hit_fps: list[str] = []
        hit_pairs: list[tuple[str, Mapping[str, Any]]] = []
        seen: set[str] = set()
        for position, hit in enumerate(hits):
            fp = _fingerprint(hit, position=position, scope=name)
            hit_fps.append(fp)
            hit_pairs.append((fp, hit))
            if fp not in seen:
                seen.add(fp)
                fps.append(fp)
            score = _hit_score(hit)
            if score is not None:
                scores.append(score)
        fingerprints[index] = fps
        hit_pairs_by_query[index] = hit_pairs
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
    return aggregate, fingerprints, graded_by_query, hit_pairs_by_query, latency_by_query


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


def _score_stats(values: Sequence[float]) -> dict[str, Any]:
    """count/min/p50/max distribution; ``None`` fields when empty."""
    if not values:
        return {"count": 0, "min": None, "p50": None, "max": None}
    return {
        "count": len(values),
        "min": _round(min(values)),
        "p50": _round(_percentile(values, 50)),
        "max": _round(max(values)),
    }


def _pg_graph_lane_diagnostics(
    base_fps: Mapping[int, list[str]],
    treatment_pairs: Mapping[int, list[tuple[str, Mapping[str, Any]]]],
    *,
    limit_k: int,
) -> dict[str, Any]:
    """Per-query pg-graph-lane merge diagnostics; aggregate numbers only.

    Splits the treatment lane by ``source == PG_GRAPH_HIT_SOURCE`` and
    reports: graph hits before the treatment top-k cut, how many of those
    fingerprints survive into the top-k, how many collide with the base
    top-k set (expected zero — the lane is ``pggraph:``-namespaced), and the
    graph hit score distribution. All values are counts or score stats.
    """
    paired = sorted(set(base_fps) & set(treatment_pairs))
    graph_hits: list[float] = []
    graph_in_top_k: list[float] = []
    graph_overlap_base: list[float] = []
    graph_scores: list[float] = []
    for index in paired:
        pairs = treatment_pairs[index]
        graph_pairs = [
            (fp, hit) for fp, hit in pairs if hit.get("source") == PG_GRAPH_HIT_SOURCE
        ]
        graph_fps = {fp for fp, _ in graph_pairs}
        top_k_fps = {fp for fp, _ in pairs[:limit_k]}
        base_top_k = set(base_fps[index][:limit_k])
        graph_hits.append(float(len(graph_pairs)))
        graph_in_top_k.append(float(len(graph_fps & top_k_fps)))
        graph_overlap_base.append(float(len(graph_fps & base_top_k)))
        for _, hit in graph_pairs:
            score = _hit_score(hit)
            if score is not None:
                graph_scores.append(score)
    return {
        "queries_compared": len(paired),
        "hits": _stats(graph_hits) | {"total": int(sum(graph_hits))},
        "in_top_k": _stats(graph_in_top_k) | {"total": int(sum(graph_in_top_k))},
        "overlap_base": _stats(graph_overlap_base) | {"total": int(sum(graph_overlap_base))},
        "score": _score_stats(graph_scores),
    }


def run_evaluation(
    queries: Sequence[QueryInput],
    configs: Mapping[str, SearchFn],
    *,
    limit_k: int = 5,
    base: str = DEFAULT_BASE_CONFIG,
    treatment: str = DEFAULT_TREATMENT_CONFIG,
    judge: RelevanceJudge | None = None,
    graded_judge: GradedJudge | None = None,
    clock: Callable[[], float] = time.perf_counter,
    fusions: Sequence[FusionSpec | str] | FusionSpec | str | None = None,
    relational_queries: Sequence[RelationalQuery] | None = None,
    path_judge: CompletionFn | None = None,
    answer_completion: CompletionFn | None = None,
    preserve_evidence_dir: str | Path | None = None,
    min_score: float | None = None,
    dropped_candidates_by_config: (
        Mapping[str, Mapping[int, Sequence[Mapping[str, Any]]]] | None
    ) = None,
) -> dict[str, Any]:
    min_score = validate_min_score(min_score)
    if preserve_evidence_dir is not None:
        if relational_queries is None:
            raise EvaluationError("evidence preservation requires relational cases")
        if not str(preserve_evidence_dir).strip():
            raise EvaluationError("evidence directory must be a non-empty path")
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
    if relational_queries is not None:
        from .relational import RELATIONAL_CONFIGS

        if [case.input for case in relational_queries] != list(queries):
            raise EvaluationError("relational cases must match the evaluation query sequence")
        if set(configs) - set(RELATIONAL_CONFIGS):
            raise EvaluationError("relational evaluation supports pg_only and pg_plus_pg_graph")
    else:
        if path_judge is not None:
            raise EvaluationError("path judge requires relational cases")
        if answer_completion is not None:
            raise EvaluationError("answer generation requires relational cases")

    fusion_specs = parse_fusion_specs(fusions)

    aggregates: dict[str, Any] = {}
    per_query: dict[str, dict[int, list[str]]] = {}
    per_query_graded: dict[str, dict[int, dict[str, int]]] = {}
    hit_pairs_by_config: dict[str, dict[int, list[tuple[str, Mapping[str, Any]]]]] = {}
    latency_by_config: dict[str, dict[int, float]] = {}
    collected_dropped: dict[str, dict[int, list[Mapping[str, Any]]]] = {
        name: {} for name in configs
    }
    for name, search in configs.items():
        aggregate, fps, graded, hit_pairs, latencies = _run_one_config(
            name,
            search,
            queries,
            limit_k=int(limit_k),
            judge=judge,
            graded_judge=graded_judge,
            clock=clock,
            dropped_out=collected_dropped[name],
        )
        aggregates[name] = aggregate
        per_query[name] = fps
        per_query_graded[name] = graded
        hit_pairs_by_config[name] = hit_pairs
        latency_by_config[name] = latencies
    if dropped_candidates_by_config:
        for name, per_query_dropped in dropped_candidates_by_config.items():
            target = collected_dropped.setdefault(name, {})
            for index, entries in per_query_dropped.items():
                target.setdefault(int(index), []).extend(entries)

    comparison = None
    if base in per_query and treatment in per_query:
        comparison = _comparison(
            base,
            treatment,
            per_query[base],
            per_query[treatment],
            limit_k=int(limit_k),
            treatment_graded=per_query_graded.get(treatment) if graded_judge is not None else None,
        )

    fusion_sections: dict[str, Any] = {}
    if fusion_specs and base in hit_pairs_by_config and treatment in hit_pairs_by_config:
        paired = sorted(
            set(hit_pairs_by_config[base]) & set(hit_pairs_by_config[treatment])
        )
        if paired:
            fusion_queries = [queries[index] for index in paired]
            for spec in fusion_specs:
                fused_lists = [
                    fuse_hits(
                        spec,
                        hit_pairs_by_config[base][index],
                        hit_pairs_by_config[treatment][index],
                        limit_k=int(limit_k),
                    )
                    for index in paired
                ]
                fused_iter = iter(fused_lists)

                def fused_search(
                    query: str,
                    brain_id: str,
                    limit: int,
                    *,
                    _iter: Any = fused_iter,
                ) -> list[Mapping[str, Any]]:
                    return next(_iter)

                # Fusion latency = both config search latencies; in-memory
                # merging is CPU-only and excluded from this paired metric.
                # _run_one_config converts its clock to ms, so feed it seconds.
                clock_values: list[float] = []
                elapsed = 0.0
                for index in paired:
                    latency_ms = latency_by_config[base].get(index, 0.0) + latency_by_config[
                        treatment
                    ].get(index, 0.0)
                    elapsed += latency_ms / 1000.0
                    clock_values.extend((elapsed - latency_ms / 1000.0, elapsed))
                fused_clock_iter = iter(clock_values)

                def fused_clock(*, _iter: Any = fused_clock_iter) -> float:
                    return next(_iter)

                fused_name = f"fusion:{spec.name}"
                aggregate, fps, graded, _, _ = _run_one_config(
                    fused_name,
                    fused_search,
                    fusion_queries,
                    limit_k=int(limit_k),
                    judge=judge,
                    graded_judge=graded_judge,
                    clock=fused_clock,
                )
                fps_by_original = {paired[pos]: value for pos, value in fps.items()}
                graded_by_original = {paired[pos]: value for pos, value in graded.items()}
                fused_comparison = _comparison(
                    base,
                    fused_name,
                    per_query[base],
                    fps_by_original,
                    limit_k=int(limit_k),
                    treatment_graded=graded_by_original if graded_judge is not None else None,
                )
                judged = aggregate["judged_relevance"]
                relevance = aggregate["relevance"]
                fusion_sections[spec.name] = {
                    "spec": spec.as_arg(),
                    "aggregate": aggregate,
                    "comparison": fused_comparison,
                    "metrics": {
                        "returned_total": aggregate["returned"]["total"],
                        "judged_mean": judged["mean"] if judged is not None else None,
                        "judged_relevant_rate": (
                            judged["relevant_rate"] if judged is not None else None
                        ),
                        "relevance_mean": relevance["mean"] if relevance is not None else None,
                        "unique_judged_count": fused_comparison[
                            "treatment_unique_judged_count"
                        ],
                        "unique_relevant_rate": fused_comparison[
                            "treatment_unique_relevant_rate"
                        ],
                        "unique_mean_score": fused_comparison["treatment_unique_mean_score"],
                        "latency_ms_mean": aggregate["latency_ms"]["mean"],
                    },
                }

    diagnostics: dict[str, Any] = {}
    if (
        treatment == DEFAULT_PG_GRAPH_CONFIG
        and base in hit_pairs_by_config
        and treatment in hit_pairs_by_config
    ):
        diagnostics["pg_graph_lane"] = {
            "merge": _pg_graph_lane_diagnostics(
                per_query[base],
                hit_pairs_by_config[treatment],
                limit_k=int(limit_k),
            )
        }

    report: dict[str, Any] = {
        "schema": REPORT_SCHEMA,
        "mode": "execute",
        "query_count": len(queries),
        "limit_k": int(limit_k),
        "configs": aggregates,
        "comparison": comparison,
        "judge": (
            "model" if graded_judge is not None or path_judge is not None
            else ("internal" if judge is not None else None)
        ),
        "fusion": fusion_sections,
        "diagnostics": diagnostics,
    }
    if relational_queries is not None:
        from .relational import summarize_relational

        report["relational"] = summarize_relational(
            relational_queries,
            hit_pairs_by_config,
            limit_k=int(limit_k),
            completion=path_judge,
            answer_completion=answer_completion,
            preserve_evidence_dir=preserve_evidence_dir,
            min_score=min_score,
            dropped_candidates_by_config=collected_dropped,
        )
    if answer_completion is not None:
        report["answer_generation"] = "model"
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
