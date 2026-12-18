"""Graph vs PG-only A/B utility evaluation harness.

Aggregate-only output: query texts, hit bodies, and raw identifiers never
reach the report. Overlap is computed over in-memory SHA-256 fingerprints
of hit identity fields; only aggregate numbers are emitted.
"""

from .core import (
    DEFAULT_BASE_CONFIG,
    DEFAULT_FUSION,
    DEFAULT_RRF_K,
    DEFAULT_TREATMENT_CONFIG,
    FUSION_NAMES,
    JUDGE_SCORE_MAX,
    RELEVANT_SCORE_MIN,
    SUPPORTED_CONFIGS,
    CompletionFn,
    EvaluationError,
    FusionSpec,
    GradedJudge,
    QueryInput,
    SearchFn,
    assert_aggregate_only,
    build_graded_judge_messages,
    fuse_hits,
    load_queries,
    make_model_graded_judge,
    parse_fusion_specs,
    parse_graded_scores,
    run_evaluation,
)

__all__ = [
    "DEFAULT_BASE_CONFIG",
    "DEFAULT_FUSION",
    "DEFAULT_RRF_K",
    "DEFAULT_TREATMENT_CONFIG",
    "FUSION_NAMES",
    "JUDGE_SCORE_MAX",
    "RELEVANT_SCORE_MIN",
    "SUPPORTED_CONFIGS",
    "CompletionFn",
    "EvaluationError",
    "FusionSpec",
    "GradedJudge",
    "QueryInput",
    "SearchFn",
    "assert_aggregate_only",
    "build_graded_judge_messages",
    "fuse_hits",
    "load_queries",
    "make_model_graded_judge",
    "parse_fusion_specs",
    "parse_graded_scores",
    "run_evaluation",
]
