"""Private per-query relational evidence: masking, path extraction, and files.

The evidence file is a write-only audit artifact for a small, explicit
allowlist of structural fields (labels, relation types, slots, aggregate
counts). Query text, path descriptions, answers, hit bodies, and every raw
identifier are never part of a record; :func:`assert_evidence_record_safe`
fails closed on both forbidden keys and identifier-shaped values before a
single byte is written.

Files are created private from the first byte: the directory is pinned with
``O_DIRECTORY | O_NOFOLLOW`` and forced to ``0700``, the JSONL file is created
with ``O_CREAT | O_EXCL | O_NOFOLLOW`` at ``0600`` and ``fchmod``-ed before
the first write. An existing file is never overwritten.
"""

from __future__ import annotations

import json
import math
import os
import re
import stat
from collections.abc import Mapping, Sequence
from typing import Any

from .core import EvaluationError, PG_GRAPH_HIT_SOURCE
from .pg_graph_adapter import _SAFE_LABELS

EVIDENCE_SCHEMA = "graph_relational_evidence.v1"
EVIDENCE_FILENAME = "relational_evidence.jsonl"
MAX_PATH_HOPS = 5
MAX_RETURNED_PATHS = 32
_MAX_GENERATED_PATHS = 4096
UNKNOWN_LABEL = "Unknown"
MASKED_RELATION = "MASKED_RELATION"
SAFE_RELATION = re.compile(r"[A-Z][A-Z0-9_]{0,63}")
DROP_REASONS = ("score_threshold", "top_k_cutoff")

FORBIDDEN_KEYS = frozenset(
    {
        "memory_id",
        "node_id",
        "chunk_id",
        "fact_id",
        "event_id",
        "content_hash",
        "session_id",
        "session_id_hash",
        "session_hash",
        "source_hash",
        "summary",
        "snippet",
        "fact_text",
        "text",
        "body",
        "query",
        "queries",
        "description",
        "answer",
        "answers",
        "project",
        "brain_id",
        "version_key",
        "props",
        "object_id",
    }
)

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


def _finite_score(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    number = float(value)
    return number if math.isfinite(number) else None


def _percentile(values: Sequence[float], pct: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    if len(ordered) == 1:
        return ordered[0]
    rank = (pct / 100.0) * (len(ordered) - 1)
    low, high = math.floor(rank), math.ceil(rank)
    if low == high:
        return ordered[int(rank)]
    return ordered[low] + (ordered[high] - ordered[low]) * (rank - low)


def _stats(values: Sequence[float]) -> dict[str, Any]:
    """count/min/mean/p50/max; all ``None`` except count when empty."""
    if not values:
        return {"count": 0, "min": None, "mean": None, "p50": None, "max": None}
    return {
        "count": len(values),
        "min": round(min(values), 6),
        "mean": round(sum(values) / len(values), 6),
        "p50": round(_percentile(values, 50), 6),
        "max": round(max(values), 6),
    }


def assert_evidence_record_safe(record: Any) -> None:
    """Fail closed on forbidden keys or identifier-like evidence values."""
    metrics = record.get("metrics") if isinstance(record, Mapping) else None
    if isinstance(metrics, Mapping) and "answer_generation" in metrics:
        metadata = metrics["answer_generation"]
        if not isinstance(metadata, Mapping) or set(metadata) != {"status", "length", "sha256"}:
            raise EvaluationError("invalid answer generation evidence")
        status, length, digest = metadata["status"], metadata["length"], metadata["sha256"]
        if status == "answered":
            if (
                type(length) is not int
                or length <= 0
                or not isinstance(digest, str)
                or not re.fullmatch(r"[0-9a-f]{64}", digest)
            ):
                raise EvaluationError("invalid answer generation evidence")
            # Exempt only this validated digest; raw hashes anywhere else still fail closed.
            record = dict(record, metrics=dict(metrics, answer_generation=dict(metadata, sha256=None)))
        elif status == "answer_empty":
            if type(length) is not int or length != 0 or digest is not None:
                raise EvaluationError("invalid answer generation evidence")
        elif status not in ("answer_error", "skipped_search_error") or length is not None or digest is not None:
            raise EvaluationError("invalid answer generation evidence")

    stack: list[Any] = [record]
    while stack:
        node = stack.pop()
        if isinstance(node, Mapping):
            for key, value in node.items():
                if str(key).casefold() in FORBIDDEN_KEYS:
                    raise EvaluationError("evidence record contains a forbidden key")
                stack.append(value)
        elif isinstance(node, (list, tuple)):
            stack.extend(node)
    serialized = json.dumps(record, ensure_ascii=False, sort_keys=True, default=str)
    for pattern in FORBIDDEN_PATTERNS:
        if pattern.search(serialized):
            raise EvaluationError("evidence record contains an identifier-like value")


def expected_path_type(
    nodes: Sequence[str], relations: Sequence[str]
) -> dict[str, Any]:
    """Directed expected type: node order is the direction, so all hops are out."""
    ordered_relations = [str(relation) for relation in relations]
    directions = ["out"] * len(ordered_relations)
    return {
        "hop_count": len(ordered_relations),
        "relations": ordered_relations,
        "directions": directions,
        "signature": " -> ".join(
            f"{relation}:{direction}"
            for relation, direction in zip(ordered_relations, directions, strict=True)
        ),
    }


def _slot_map(
    hits: Sequence[Mapping[str, Any]],
) -> tuple[dict[str, str], dict[str, str], list[str]]:
    """Assign ``n0, n1, ...`` by top-k appearance; mask labels fail-closed."""
    slots: dict[str, str] = {}
    labels: dict[str, str] = {}
    order: list[str] = []
    for hit in hits:
        if not isinstance(hit, Mapping) or hit.get("source") != PG_GRAPH_HIT_SOURCE:
            continue
        memory_id = hit.get("memory_id")
        if not isinstance(memory_id, str) or not memory_id or memory_id in slots:
            continue
        slots[memory_id] = f"n{len(order)}"
        order.append(memory_id)
        raw_label = hit.get("_graph_label")
        labels[memory_id] = (
            raw_label
            if isinstance(raw_label, str) and raw_label in _SAFE_LABELS
            else UNKNOWN_LABEL
        )
    return slots, labels, order


def _edge_set(
    hits: Sequence[Mapping[str, Any]], slots: Mapping[str, str]
) -> set[tuple[str, str, str]]:
    """Directed ``(from_slot, relation, to_slot)`` edges inside the top-k."""
    edges: set[tuple[str, str, str]] = set()
    for hit in hits:
        if not isinstance(hit, Mapping):
            continue
        source = hit.get("memory_id")
        if source not in slots:
            continue
        raw_edges = hit.get("_graph_edges", ())
        if not isinstance(raw_edges, (tuple, list)):
            continue
        for edge in raw_edges:
            if not isinstance(edge, (tuple, list)) or len(edge) != 2:
                continue
            relation, target = edge
            if not isinstance(relation, str) or not isinstance(target, str):
                continue
            if target not in slots:
                continue
            edges.add(
                (
                    slots[source],
                    relation if SAFE_RELATION.fullmatch(relation) else MASKED_RELATION,
                    slots[target],
                )
            )
    return edges


def _directed_paths(
    edges: Sequence[tuple[str, str, str]], expected_hop_count: int
) -> list[tuple[tuple[str, ...], tuple[tuple[str, str], ...]]]:
    adjacency: dict[str, list[tuple[str, str]]] = {}
    for source, relation, target in sorted(edges):
        adjacency.setdefault(source, []).append((target, relation))
    results: list[tuple[tuple[str, ...], tuple[tuple[str, str], ...]]] = []

    def walk(nodes: tuple[str, ...], path: tuple[tuple[str, str], ...]) -> None:
        if len(results) >= _MAX_GENERATED_PATHS:
            return
        extended = False
        if len(path) < MAX_PATH_HOPS:
            for target, relation in adjacency.get(nodes[-1], ()):
                if target in nodes:
                    continue
                extended = True
                walk(nodes + (target,), path + ((relation, "out"),))
        if path and (not extended or len(path) == expected_hop_count):
            results.append((nodes, path))

    for start in sorted(adjacency):
        walk((start,), ())
    return results


def _slot_order(slot: str) -> int:
    """Numeric slot order: ``n2`` before ``n10``, unlike string order."""
    match = re.fullmatch(r"n([0-9]+)", slot)
    return int(match.group(1)) if match else -1


def _path_sort_key(
    entry: tuple[tuple[str, ...], tuple[tuple[str, str], ...]],
) -> tuple[tuple[int, ...], tuple[tuple[str, str], ...]]:
    nodes, path = entry
    return tuple(_slot_order(node) for node in nodes), path


def _mixed_paths(
    edges: Sequence[tuple[str, str, str]],
) -> list[tuple[tuple[str, ...], tuple[tuple[str, str], ...]]]:
    """Simple undirected trails (2..5 hops) carrying at least one ``in`` edge."""
    adjacency: dict[str, list[tuple[str, str, str]]] = {}
    for source, relation, target in sorted(edges):
        adjacency.setdefault(source, []).append((target, relation, "out"))
        adjacency.setdefault(target, []).append((source, relation, "in"))
    seen: set[tuple[tuple[str, ...], tuple[tuple[str, str], ...]]] = set()
    results: list[tuple[tuple[str, ...], tuple[tuple[str, str], ...]]] = []

    def walk(
        nodes: tuple[str, ...],
        path: tuple[tuple[str, str], ...],
        has_in: bool,
    ) -> None:
        if len(results) >= _MAX_GENERATED_PATHS:
            return
        if len(path) >= 2 and has_in:
            # Both orientations are kept: the reverse view is what exposes a
            # direction mismatch to the auditor, and slot numbers must not
            # decide which one survives.
            key = (nodes, path)
            if key not in seen:
                seen.add(key)
                results.append(key)
        if len(path) == MAX_PATH_HOPS:
            return
        for target, relation, direction in adjacency.get(nodes[-1], ()):
            if target in nodes:
                continue
            walk(
                nodes + (target,),
                path + ((relation, direction),),
                has_in or direction == "in",
            )

    for start in sorted(adjacency):
        walk((start,), (), False)
    return results


def _path_record(
    nodes: tuple[str, ...],
    path: tuple[tuple[str, str], ...],
    labels: Mapping[str, str],
) -> dict[str, Any]:
    return {
        "hop_count": len(path),
        "nodes": [
            {"slot": node, "label": labels.get(node, UNKNOWN_LABEL)} for node in nodes
        ],
        "edges": [
            {
                "from_slot": nodes[position],
                "to_slot": nodes[position + 1],
                "relation": relation,
                "direction": direction,
            }
            for position, (relation, direction) in enumerate(path)
        ],
    }


def extract_returned_paths(
    hits: Sequence[Mapping[str, Any]], *, expected_hop_count: int
) -> tuple[list[dict[str, Any]], list[str]]:
    """Slots, labels, directed pass, then direction-carrying mixed pass."""
    slots, labels, order = _slot_map(hits)
    slot_labels = {slots[memory_id]: label for memory_id, label in labels.items()}
    edges = _edge_set(hits, slots)
    directed = sorted(
        _directed_paths(sorted(edges), expected_hop_count), key=_path_sort_key
    )
    combined: list[tuple[tuple[str, ...], tuple[tuple[str, str], ...]]] = list(
        directed
    )
    directed_keys = set(directed)
    for entry in sorted(_mixed_paths(sorted(edges)), key=_path_sort_key):
        if entry not in directed_keys:
            combined.append(entry)
        if len(combined) >= MAX_RETURNED_PATHS:
            break
    records = [
        _path_record(nodes, path, slot_labels)
        for nodes, path in combined[:MAX_RETURNED_PATHS]
    ]
    return records, [labels[memory_id] for memory_id in order]


def merge_dropped_candidates(
    entries: Sequence[Mapping[str, Any]], *, kept_ids: set[str]
) -> list[dict[str, Any]]:
    """Dedupe by memory_id, drop survivors, keep the best score and edge info."""
    merged: dict[str, dict[str, Any]] = {}
    for entry in entries:
        memory_id = entry.get("memory_id")
        if not isinstance(memory_id, str) or not memory_id or memory_id in kept_ids:
            continue
        score = _finite_score(entry.get("score"))
        label = entry.get("_graph_label")
        current = merged.get(memory_id)
        if current is None:
            record: dict[str, Any] = {
                "memory_id": memory_id,
                "score": score,
                "_graph_label": label if isinstance(label, str) else "",
                "reason": (
                    entry.get("reason")
                    if entry.get("reason") in DROP_REASONS
                    else "top_k_cutoff"
                ),
            }
            raw_edges = entry.get("_graph_edges")
            if "_graph_edges" in entry and isinstance(raw_edges, (tuple, list)):
                record["_graph_edges"] = tuple(raw_edges)
            merged[memory_id] = record
            continue
        if score is not None and (current["score"] is None or score > current["score"]):
            current["score"] = score
        if "_graph_edges" in entry and "_graph_edges" not in current:
            current["_graph_edges"] = tuple(entry["_graph_edges"])
        if entry.get("reason") == "score_threshold":
            current["reason"] = "score_threshold"
        if not current["_graph_label"] and isinstance(label, str):
            current["_graph_label"] = label
    return [merged[memory_id] for memory_id in sorted(merged)]


def summarize_dropped_candidates(
    dropped: Sequence[Mapping[str, Any]],
    *,
    expected_nodes: Sequence[str],
    expected_edges: Sequence[tuple[str, str, str]],
    kept_nodes: set[str],
    kept_edges: set[tuple[str, str, str]],
    path_found: bool,
    threshold: float | None,
) -> dict[str, Any]:
    """Aggregate-only account of what the top-k cut hid, computed in memory."""
    expected = set(expected_nodes)
    dropped_nodes = {str(entry["memory_id"]) for entry in dropped}
    scores = [score for entry in dropped if (score := _finite_score(entry.get("score"))) is not None]
    by_reason = {reason: 0 for reason in DROP_REASONS}
    for entry in dropped:
        reason = entry.get("reason")
        if reason in by_reason:
            by_reason[reason] += 1
    expected_entries = [entry for entry in dropped if entry.get("memory_id") in expected]
    expected_scores = [
        score for entry in expected_entries if (score := _finite_score(entry.get("score"))) is not None
    ]
    expected_fact_count = sum(
        1 for entry in expected_entries if entry.get("_graph_label") == "PiFact"
    )
    available_nodes = set(kept_nodes) | dropped_nodes
    known_edges = set(kept_edges)
    for entry in dropped:
        raw_edges = entry.get("_graph_edges")
        if "_graph_edges" not in entry or not isinstance(raw_edges, (tuple, list)):
            continue
        source = str(entry["memory_id"])
        for edge in raw_edges:
            if isinstance(edge, (tuple, list)) and len(edge) == 2 and isinstance(edge[0], str) and isinstance(edge[1], str):
                known_edges.add((source, edge[0], edge[1]))
    nodes_complete = expected <= available_nodes
    edges_complete = nodes_complete and all(edge in known_edges for edge in expected_edges)
    if path_found:
        # A path that already exists cannot be "completed" by dropped hits;
        # keep this consistent with would_complete_expected_nodes.
        would_complete_path: bool | None = False
    elif edges_complete:
        would_complete_path = True
    elif not nodes_complete:
        would_complete_path = False
    elif any(
        entry.get("memory_id") in expected and "_graph_edges" not in entry
        for entry in dropped
    ):
        would_complete_path = None
    else:
        would_complete_path = False
    return {
        "threshold": threshold,
        "count": len(dropped),
        "by_reason": by_reason,
        "score": _stats(scores),
        "expected_node_count": len(expected_entries),
        "expected_fact_count": expected_fact_count,
        "contains_expected_evidence": bool(expected_entries),
        "would_complete_expected_nodes": bool(
            not path_found and expected <= available_nodes
        ),
        "would_complete_expected_path": would_complete_path,
        "expected_node_score": _stats(expected_scores),
    }


def _open_private_dir(directory: str) -> int:
    """Create missing components at 0700, then pin the target without symlinks."""
    absolute = os.path.abspath(directory)
    parent = os.path.dirname(absolute)
    missing: list[str] = []
    current = parent
    while current and not os.path.isdir(current):
        missing.append(current)
        current = os.path.dirname(current)
    for path in reversed(missing):
        os.mkdir(path, 0o700)
    try:
        info = os.lstat(absolute)
    except FileNotFoundError:
        os.mkdir(absolute, 0o700)
    else:
        if stat.S_ISLNK(info.st_mode):
            raise EvaluationError("evidence directory must not be a symlink")
        if not stat.S_ISDIR(info.st_mode):
            raise EvaluationError("evidence path must be a directory")
    dir_fd = os.open(
        absolute, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0)
    )
    if not stat.S_ISDIR(os.fstat(dir_fd).st_mode):
        os.close(dir_fd)
        raise EvaluationError("evidence path must be a directory")
    os.fchmod(dir_fd, 0o700)
    return dir_fd


def write_relational_evidence(
    directory: str | os.PathLike[str], records: Sequence[Mapping[str, Any]]
) -> None:
    """Validate every record, then create ``relational_evidence.jsonl`` once."""
    for record in records:
        assert_evidence_record_safe(record)
    path = os.fspath(directory)
    if not isinstance(path, str) or not path.strip():
        raise EvaluationError("evidence directory must be a non-empty path")
    try:
        dir_fd = _open_private_dir(path)
    except EvaluationError:
        raise
    except OSError:
        raise EvaluationError("evidence directory could not be created") from None
    fd = -1
    try:
        try:
            fd = os.open(
                EVIDENCE_FILENAME,
                os.O_WRONLY
                | os.O_CREAT
                | os.O_EXCL
                | getattr(os, "O_NOFOLLOW", 0),
                0o600,
                dir_fd=dir_fd,
            )
        except FileExistsError:
            raise EvaluationError("evidence file already exists; refusing to overwrite") from None
        except OSError:
            raise EvaluationError("evidence file could not be created") from None
        created = os.fstat(fd)
        try:
            os.fchmod(fd, 0o600)
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                fd = -1
                for record in records:
                    handle.write(
                        json.dumps(
                            record,
                            ensure_ascii=True,
                            sort_keys=True,
                            separators=(",", ":"),
                        )
                        + "\n"
                    )
        except BaseException:
            if fd >= 0:
                os.close(fd)
                fd = -1
            try:
                current = os.stat(EVIDENCE_FILENAME, dir_fd=dir_fd)
                if (current.st_dev, current.st_ino) == (created.st_dev, created.st_ino):
                    os.unlink(EVIDENCE_FILENAME, dir_fd=dir_fd)
            except OSError:
                pass
            raise
    except EvaluationError:
        raise
    except OSError:
        raise EvaluationError("evidence write failed") from None
    finally:
        os.close(dir_fd)
