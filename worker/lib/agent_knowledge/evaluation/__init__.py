"""Graph vs PG-only A/B utility evaluation harness.

Aggregate-only output: query texts, hit bodies, and raw identifiers never
reach the report. Overlap is computed over in-memory SHA-256 fingerprints
of hit identity fields; only aggregate numbers are emitted.
"""

from .core import (
    DEFAULT_BASE_CONFIG,
    DEFAULT_TREATMENT_CONFIG,
    SUPPORTED_CONFIGS,
    EvaluationError,
    QueryInput,
    SearchFn,
    assert_aggregate_only,
    load_queries,
    run_evaluation,
)

__all__ = [
    "DEFAULT_BASE_CONFIG",
    "DEFAULT_TREATMENT_CONFIG",
    "SUPPORTED_CONFIGS",
    "EvaluationError",
    "QueryInput",
    "SearchFn",
    "assert_aggregate_only",
    "load_queries",
    "run_evaluation",
]
