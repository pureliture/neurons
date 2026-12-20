#!/usr/bin/env python3
"""Blind audit for private ``graph_relational_evidence.v1`` JSONL files.

Standard library only; runs from any working directory. The public stdout is
an allowlisted aggregate JSON object: no file path, relation type from the
expected path, node label, query text, identifier, hash, or body is printed.
The optional sample CSV hides the expected path type, the harness verdict,
the judge result, the configuration, and the query index so a human can
score the returned chains blind.
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import math
import os
import random
import re
import sys
from collections.abc import Mapping, Sequence
from typing import Any

EVIDENCE_SCHEMA = "graph_relational_evidence.v1"
AUDIT_SCHEMA = "relational_evidence_audit.v1"
EVIDENCE_FILENAME = "relational_evidence.jsonl"

FAILURE_REASONS = (
    "invalid_chain",
    "direction_mismatch",
    "hop_count_mismatch",
    "relation_mismatch",
)
DROP_REASONS = ("score_threshold", "top_k_cutoff")
CONFIG_NAME = re.compile(r"[a-z][a-z0-9_]{0,63}")
SAFE_RELATION = re.compile(r"[A-Z][A-Z0-9_]{0,63}")
SAFE_SLOT = re.compile(r"n[0-9]+")

FORBIDDEN_PATTERNS = (
    re.compile(r"sha256:[0-9a-f]{64}", re.IGNORECASE),
    re.compile(
        r"\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b",
        re.IGNORECASE,
    ),
    re.compile(r"\b[0-9a-f]{32,}\b", re.IGNORECASE),
    re.compile(r"pggraph:", re.IGNORECASE),
    re.compile(r"\bBearer\s+\S+", re.IGNORECASE),
    re.compile(r"\bBasic\s+\S+", re.IGNORECASE),
    re.compile(r"(?:token|api_key)\s*=", re.IGNORECASE),
    re.compile(r"/Users/"),
    re.compile(r"/project/"),
    re.compile(r"\bsess[_:-][A-Za-z0-9]", re.IGNORECASE),
)

SUMMARY_METRIC_KEYS = frozenset(
    {
        "returned_paths_total",
        "returned_paths_matched",
        "returned_paths_unmatched",
        "returned_path_match_rate",
        "failure_reasons",
        "queries_with_type_matching_path",
        "queries_with_type_matching_path_rate",
        "queries_without_returned_paths",
        "queries_path_exists_true",
        "queries_path_exists_rate",
        "queries_path_exists_without_type_match",
        "queries_type_match_without_path_exists",
        "queries_with_dropped_candidates",
        "dropped_candidates_total",
        "dropped_by_reason",
        "dropped_score",
        "queries_with_dropped_expected_evidence",
        "queries_with_dropped_expected_evidence_rate",
        "missed_path_queries_total",
        "missed_path_with_dropped_expected_evidence",
        "missed_path_with_dropped_expected_evidence_rate",
        "missed_path_recoverable_nodes_count",
        "missed_path_recoverable_nodes_rate",
        "missed_path_recoverable_path_count",
        "missed_path_recoverable_path_rate",
        "dropped_expected_nodes_total",
        "dropped_expected_facts_total",
        "dropped_expected_node_score",
    }
)
STAT_KEYS = frozenset({"count", "min", "mean", "max"})
CSV_COLUMNS = (
    "sample_id",
    "hop_count",
    "node_label_chain",
    "edge_chain",
    "returned_node_label_count",
    "dropped_candidate_count",
    "auditor_verdict",
    "auditor_score",
    "auditor_notes",
)


class AuditError(Exception):
    """Invalid evidence or output; messages never carry paths or content."""


def _int(value: Any) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        return 0
    return value


def _number(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    number = float(value)
    return number if math.isfinite(number) else None


def _rate(numerator: int, denominator: int) -> float | None:
    return round(numerator / denominator, 6) if denominator else None


def _forbidden(text: str) -> bool:
    return any(pattern.search(text) for pattern in FORBIDDEN_PATTERNS)


# -- evidence loading --------------------------------------------------------


def _load_records(path: str) -> list[dict[str, Any]]:
    target = os.path.join(path, EVIDENCE_FILENAME) if os.path.isdir(path) else path
    records: list[dict[str, Any]] = []
    try:
        with open(target, encoding="utf-8") as handle:
            for line in handle:
                if not line.strip():
                    continue
                try:
                    record = json.loads(line)
                except ValueError:
                    raise AuditError("evidence input is not valid JSONL") from None
                _validate_record(record)
                records.append(record)
    except OSError:
        raise AuditError("evidence input is unreadable") from None
    return records


def _validate_record(record: Any) -> None:
    if not isinstance(record, Mapping):
        raise AuditError("evidence record must be a JSON object")
    if record.get("schema") != EVIDENCE_SCHEMA:
        raise AuditError("evidence record has an unsupported schema")
    config = record.get("config")
    if not isinstance(config, str) or not CONFIG_NAME.fullmatch(config):
        raise AuditError("evidence record has an invalid configuration name")
    index = record.get("query_index")
    if isinstance(index, bool) or not isinstance(index, int) or index < 0:
        raise AuditError("evidence record has an invalid query index")
    expected = record.get("expected_path_type")
    if not isinstance(expected, Mapping):
        raise AuditError("evidence record has no expected path type")
    relations, directions = expected.get("relations"), expected.get("directions")
    hop_count = expected.get("hop_count")
    if (
        not isinstance(relations, list)
        or not all(isinstance(item, str) for item in relations)
        or not isinstance(directions, list)
        or len(directions) != len(relations)
        or not all(item in ("out", "in") for item in directions)
        or isinstance(hop_count, bool)
        or not isinstance(hop_count, int)
        or hop_count != len(relations)
    ):
        raise AuditError("evidence record has an invalid expected path type")
    if not isinstance(record.get("returned_paths"), list):
        raise AuditError("evidence record has invalid returned paths")
    dropped = record.get("dropped_candidates")
    if not isinstance(dropped, Mapping):
        raise AuditError("evidence record has no dropped candidate summary")
    for key in ("count", "expected_node_count", "expected_fact_count"):
        value = dropped.get(key)
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            raise AuditError("evidence record has an invalid dropped candidate count")
    metrics = record.get("metrics")
    if not isinstance(metrics, Mapping) or not isinstance(metrics.get("path_exists"), bool):
        raise AuditError("evidence record has no path verdict")


# -- (i) rule-based path type matching ---------------------------------------


def _classify(path: Mapping[str, Any], expected: Mapping[str, Any]) -> str | None:
    nodes, edges = path.get("nodes"), path.get("edges")
    hop_count = path.get("hop_count")
    if (
        not isinstance(nodes, list)
        or not isinstance(edges, list)
        or not nodes
        or isinstance(hop_count, bool)
        or not isinstance(hop_count, int)
        or hop_count != len(edges)
        or len(nodes) != len(edges) + 1
    ):
        return "invalid_chain"
    slots: list[str] = []
    for node in nodes:
        if not isinstance(node, Mapping):
            return "invalid_chain"
        slot, label = node.get("slot"), node.get("label")
        if (
            not isinstance(slot, str)
            or not SAFE_SLOT.fullmatch(slot)
            or slot in slots
            or not isinstance(label, str)
            or not label.strip()
        ):
            return "invalid_chain"
        slots.append(slot)
    relations: list[str] = []
    directions: list[str] = []
    for position, edge in enumerate(edges):
        if not isinstance(edge, Mapping):
            return "invalid_chain"
        if edge.get("from_slot") != slots[position] or edge.get("to_slot") != slots[position + 1]:
            return "invalid_chain"
        relation, direction = edge.get("relation"), edge.get("direction")
        if not isinstance(relation, str) or not SAFE_RELATION.fullmatch(relation):
            return "invalid_chain"
        if direction not in ("out", "in"):
            return "invalid_chain"
        relations.append(relation)
        directions.append(str(direction))
    expected_relations = list(expected.get("relations") or [])
    expected_directions = list(expected.get("directions") or [])
    if len(edges) != expected.get("hop_count"):
        return "hop_count_mismatch"
    if relations == expected_relations and directions != expected_directions:
        return "direction_mismatch"
    if relations != expected_relations:
        return "relation_mismatch"
    if directions != expected_directions:
        return "direction_mismatch"
    return None


# -- (ii) aggregate summaries ------------------------------------------------


def _merge_stat_dicts(entries: Sequence[Any]) -> dict[str, Any]:
    stats = [entry for entry in entries if isinstance(entry, Mapping)]
    count = sum(_int(entry.get("count")) for entry in stats)
    minimum = [
        number
        for entry in stats
        if (number := _number(entry.get("min"))) is not None
    ]
    maximum = [
        number
        for entry in stats
        if (number := _number(entry.get("max"))) is not None
    ]
    weighted = sum(
        number * _int(entry.get("count"))
        for entry in stats
        if (number := _number(entry.get("mean"))) is not None
    )
    return {
        "count": count,
        "min": round(min(minimum), 6) if minimum else None,
        "mean": round(weighted / count, 6) if count else None,
        "max": round(max(maximum), 6) if maximum else None,
    }


def _aggregate(records: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    returned_total = matched = 0
    failure_reasons = {reason: 0 for reason in FAILURE_REASONS}
    queries_with_match = 0
    queries_without_paths = 0
    path_exists_true = 0
    path_exists_without_match = 0
    match_without_path_exists = 0
    queries_with_dropped = 0
    dropped_total = 0
    dropped_by_reason = {reason: 0 for reason in DROP_REASONS}
    dropped_score: list[Any] = []
    expected_score: list[Any] = []
    dropped_expected_queries = 0
    missed_total = 0
    missed_expected = 0
    missed_nodes = 0
    missed_paths = 0
    expected_nodes_total = 0
    expected_facts_total = 0

    for record in records:
        expected = record["expected_path_type"]
        paths = record["returned_paths"]
        if not paths:
            queries_without_paths += 1
        matched_any = False
        for path in paths:
            if not isinstance(path, Mapping):
                reason = "invalid_chain"
            else:
                reason = _classify(path, expected)
            returned_total += 1
            if reason is None:
                matched += 1
                matched_any = True
            else:
                failure_reasons[reason] += 1
        if matched_any:
            queries_with_match += 1
        path_exists = bool(record["metrics"]["path_exists"])
        if path_exists:
            path_exists_true += 1
        if path_exists and not matched_any:
            path_exists_without_match += 1
        if matched_any and not path_exists:
            match_without_path_exists += 1

        dropped = record["dropped_candidates"]
        dropped_count = _int(dropped.get("count"))
        if dropped_count > 0:
            queries_with_dropped += 1
        dropped_total += dropped_count
        by_reason = dropped.get("by_reason")
        if isinstance(by_reason, Mapping):
            for reason in DROP_REASONS:
                dropped_by_reason[reason] += _int(by_reason.get(reason))
        dropped_score.append(dropped.get("score"))
        expected_score.append(dropped.get("expected_node_score"))
        if dropped.get("contains_expected_evidence") is True:
            dropped_expected_queries += 1
        expected_nodes_total += _int(dropped.get("expected_node_count"))
        expected_facts_total += _int(dropped.get("expected_fact_count"))
        if not path_exists:
            missed_total += 1
            if dropped.get("contains_expected_evidence") is True:
                missed_expected += 1
            if dropped.get("would_complete_expected_nodes") is True:
                missed_nodes += 1
            if dropped.get("would_complete_expected_path") is True:
                missed_paths += 1

    total = len(records)
    return {
        "returned_paths_total": returned_total,
        "returned_paths_matched": matched,
        "returned_paths_unmatched": returned_total - matched,
        "returned_path_match_rate": _rate(matched, returned_total),
        "failure_reasons": failure_reasons,
        "queries_with_type_matching_path": queries_with_match,
        "queries_with_type_matching_path_rate": _rate(queries_with_match, total),
        "queries_without_returned_paths": queries_without_paths,
        "queries_path_exists_true": path_exists_true,
        "queries_path_exists_rate": _rate(path_exists_true, total),
        "queries_path_exists_without_type_match": path_exists_without_match,
        "queries_type_match_without_path_exists": match_without_path_exists,
        "queries_with_dropped_candidates": queries_with_dropped,
        "dropped_candidates_total": dropped_total,
        "dropped_by_reason": dropped_by_reason,
        "dropped_score": _merge_stat_dicts(dropped_score),
        "queries_with_dropped_expected_evidence": dropped_expected_queries,
        "queries_with_dropped_expected_evidence_rate": _rate(
            dropped_expected_queries, total
        ),
        "missed_path_queries_total": missed_total,
        "missed_path_with_dropped_expected_evidence": missed_expected,
        "missed_path_with_dropped_expected_evidence_rate": _rate(
            missed_expected, missed_total
        ),
        "missed_path_recoverable_nodes_count": missed_nodes,
        "missed_path_recoverable_nodes_rate": _rate(missed_nodes, missed_total),
        "missed_path_recoverable_path_count": missed_paths,
        "missed_path_recoverable_path_rate": _rate(missed_paths, missed_total),
        "dropped_expected_nodes_total": expected_nodes_total,
        "dropped_expected_facts_total": expected_facts_total,
        "dropped_expected_node_score": _merge_stat_dicts(expected_score),
    }


def assert_audit_summary_aggregate_only(summary: Any) -> None:
    """Strict allowlist: aggregates, known reason keys, no free text."""
    if not isinstance(summary, Mapping):
        raise AuditError("audit summary must be an object")
    if set(summary) - {"schema", "records_total", "configs"}:
        raise AuditError("audit summary contains an unexpected field")
    if summary.get("schema") != AUDIT_SCHEMA:
        raise AuditError("audit summary has an unsupported schema")
    if isinstance(summary.get("records_total"), bool) or not isinstance(
        summary.get("records_total"), int
    ):
        raise AuditError("audit summary has an invalid record count")
    configs = summary.get("configs")
    if not isinstance(configs, Mapping):
        raise AuditError("audit summary has no configuration aggregates")
    for name, values in configs.items():
        if not isinstance(name, str) or not CONFIG_NAME.fullmatch(name):
            raise AuditError("audit summary has an invalid configuration name")
        if not isinstance(values, Mapping) or set(values) - SUMMARY_METRIC_KEYS:
            raise AuditError("audit summary contains an unexpected metric")
        for key, value in values.items():
            if key == "failure_reasons":
                if not isinstance(value, Mapping) or set(value) - set(FAILURE_REASONS):
                    raise AuditError("audit summary has invalid failure reasons")
                if any(isinstance(item, bool) or not isinstance(item, int) for item in value.values()):
                    raise AuditError("audit summary has invalid failure counts")
            elif key == "dropped_by_reason":
                if not isinstance(value, Mapping) or set(value) - set(DROP_REASONS):
                    raise AuditError("audit summary has invalid drop reasons")
                if any(isinstance(item, bool) or not isinstance(item, int) for item in value.values()):
                    raise AuditError("audit summary has invalid drop counts")
            elif key in ("dropped_score", "dropped_expected_node_score"):
                if not isinstance(value, Mapping) or set(value) - STAT_KEYS:
                    raise AuditError("audit summary has invalid score statistics")
                if any(
                    isinstance(item, bool)
                    or not (item is None or isinstance(item, (int, float)))
                    for item in value.values()
                ):
                    raise AuditError("audit summary has invalid score values")
            elif isinstance(value, bool) or not (
                value is None or isinstance(value, (int, float))
            ):
                raise AuditError("audit summary contains a non-aggregate value")
    serialized = json.dumps(summary, ensure_ascii=False, sort_keys=True)
    if _forbidden(serialized):
        raise AuditError("audit summary contains an identifier-like value")


# -- (iii) blind sample CSV ---------------------------------------------------


def _path_chains(path: Any) -> tuple[str, str]:
    if not isinstance(path, Mapping):
        return "", ""
    nodes = path.get("nodes")
    labels = (
        [
            str(node.get("label"))
            for node in nodes
            if isinstance(node, Mapping) and isinstance(node.get("label"), str)
        ]
        if isinstance(nodes, list)
        else []
    )
    edges = path.get("edges")
    edge_text = (
        " -> ".join(
            f"{edge.get('relation')}:{edge.get('direction')}"
            for edge in edges
            if isinstance(edge, Mapping)
        )
        if isinstance(edges, list)
        else ""
    )
    return " -> ".join(labels), edge_text


def _sample_rows(
    records: Sequence[Mapping[str, Any]], *, sample_size: int, seed: int
) -> list[list[str]]:
    # One unit per returned path (an empty unit when there is none), sorted
    # deterministically and then shuffled. ``expected_path_type`` is never read.
    pool: list[tuple[str, int, int, Any, Mapping[str, Any]]] = []
    for record in records:
        config, index = str(record["config"]), int(record["query_index"])
        paths = record.get("returned_paths")
        if isinstance(paths, list) and paths:
            for path_index, path in enumerate(paths):
                pool.append((config, index, path_index, path, record))
        else:
            pool.append((config, index, 0, None, record))
    pool.sort(key=lambda item: item[:3])
    random.Random(seed).shuffle(pool)
    rows: list[list[str]] = []
    for position, (_config, _index, _path_index, path, record) in enumerate(
        pool[:sample_size], start=1
    ):
        label_chain, edge_chain = _path_chains(path)
        labels = record.get("returned_node_labels")
        dropped = record.get("dropped_candidates")
        row = [
            f"S{position:04d}",
            str(_int(path.get("hop_count")) if isinstance(path, Mapping) else 0),
            label_chain,
            edge_chain,
            str(len(labels)) if isinstance(labels, list) else "0",
            str(_int(dropped.get("count"))) if isinstance(dropped, Mapping) else "0",
            "",
            "",
            "",
        ]
        for cell in row:
            if _forbidden(cell):
                raise AuditError("sample contains a forbidden value")
        rows.append(row)
    return rows


def _write_private(path: str, data: bytes) -> None:
    absolute = os.path.abspath(path)
    parent, name = os.path.dirname(absolute), os.path.basename(absolute)
    missing: list[str] = []
    current = parent
    while current and not os.path.isdir(current):
        missing.append(current)
        current = os.path.dirname(current)
    for directory in reversed(missing):
        os.mkdir(directory, 0o700)
    dir_fd = os.open(
        parent, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
    )
    try:
        try:
            fd = os.open(
                name,
                os.O_WRONLY
                | os.O_CREAT
                | os.O_EXCL
                | getattr(os, "O_NOFOLLOW", 0),
                0o600,
                dir_fd=dir_fd,
            )
        except FileExistsError:
            raise AuditError("output file already exists; refusing to overwrite") from None
        created = os.fstat(fd)
        try:
            os.fchmod(fd, 0o600)
            with os.fdopen(fd, "wb") as handle:
                fd = -1
                handle.write(data)
        except BaseException:
            if fd >= 0:
                os.close(fd)
            try:
                current_info = os.stat(name, dir_fd=dir_fd)
                if (current_info.st_dev, current_info.st_ino) == (
                    created.st_dev,
                    created.st_ino,
                ):
                    os.unlink(name, dir_fd=dir_fd)
            except OSError:
                pass
            raise
    finally:
        os.close(dir_fd)


def _write_sample_csv(path: str, rows: Sequence[Sequence[str]]) -> None:
    buffer = io.StringIO()
    writer = csv.writer(buffer, lineterminator="\n")
    writer.writerow(CSV_COLUMNS)
    writer.writerows(rows)
    _write_private(path, buffer.getvalue().encode("utf-8"))


# -- CLI ---------------------------------------------------------------------


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="audit-relational-evidence",
        description="Blind audit of private relational evidence (aggregates only)",
    )
    parser.add_argument(
        "--evidence",
        required=True,
        help="relational_evidence.jsonl or the directory containing it",
    )
    parser.add_argument("--config", default=None, help="only audit one configuration")
    parser.add_argument(
        "--sample-csv", default=None, help="write a blind-scoring sample CSV (0600)"
    )
    parser.add_argument("--sample-size", type=int, default=20)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--out", default=None, help="write the aggregate JSON here")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        if args.sample_size < 0:
            raise AuditError("sample size must be non-negative")
        for value in (args.evidence, args.sample_csv, args.out):
            if value is not None and not str(value).strip():
                raise AuditError("paths must be non-empty")
        records = _load_records(args.evidence)
        if args.config is not None:
            records = [record for record in records if record["config"] == args.config]
        configs = sorted({str(record["config"]) for record in records})
        summary = {
            "schema": AUDIT_SCHEMA,
            "records_total": len(records),
            "configs": {
                name: _aggregate(
                    [record for record in records if record["config"] == name]
                )
                for name in configs
            },
        }
        assert_audit_summary_aggregate_only(summary)
        if args.sample_csv is not None:
            rows = _sample_rows(
                records, sample_size=args.sample_size, seed=args.seed
            )
            _write_sample_csv(args.sample_csv, rows)
        if args.out is not None:
            _write_private(
                args.out,
                (json.dumps(summary, ensure_ascii=True, sort_keys=True) + "\n").encode(
                    "utf-8"
                ),
            )
        print(json.dumps(summary, ensure_ascii=True, sort_keys=True))
    except AuditError as exc:
        print(f"audit-relational-evidence: {exc}", file=sys.stderr)
        return 2
    except OSError:
        print("audit-relational-evidence: input or output unavailable", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
