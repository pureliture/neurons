"""Operator-gated selective replay for active PG cards missing in deterministic Neo4j."""

from __future__ import annotations

import argparse
import json
import os
import re
from collections import Counter, defaultdict
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any

from ..llm_brain_core.runtime_graph import build_graph_adapter_from_env
from .pgvector_store import PgVectorStore

SCHEMA_VERSION = "graph_replay_missing.v1"
_SCAN_BATCH_SIZE = 500
_MAX_LIMIT = 2000
_MEMORY_ID_MAX_CHARS = 64
_CONTENT_HASH_RE = re.compile(r"^sha256:[0-9a-f]{64}$")


class GraphReplayVerificationError(RuntimeError):
    pass


def _bounded_positive_int(value: str) -> int:
    result = int(value)
    if result < 1 or result > _MAX_LIMIT:
        raise argparse.ArgumentTypeError(f"value must be between 1 and {_MAX_LIMIT}")
    return result


def _non_negative_int(value: str) -> int:
    result = int(value)
    if result < 0:
        raise argparse.ArgumentTypeError("value must be non-negative")
    return result


def _parse_projects(values: Sequence[str]) -> list[str] | None:
    projects = [str(item or "").strip() for item in values or []]
    projects = [item for item in projects if item]
    if not projects or projects == ["all"]:
        return None
    if "all" in projects:
        raise ValueError("project all cannot be combined with explicit projects")
    return list(dict.fromkeys(projects))


def _load_memory_ids(path: str) -> list[str]:
    try:
        lines = Path(path).read_text(encoding="utf-8").splitlines()
    except Exception:
        raise ValueError("memory ids file cannot be read") from None
    memory_ids = list(dict.fromkeys(line.strip() for line in lines if line.strip()))
    if not memory_ids or len(memory_ids) > _MAX_LIMIT:
        raise ValueError("memory ids file must contain between 1 and 2000 ids")
    if any(len(item) > _MEMORY_ID_MAX_CHARS for item in memory_ids):
        raise ValueError("memory ids file contains an invalid id")
    return memory_ids


def _potential_classification(row: Mapping[str, Any]) -> str:
    if bool(row.get("has_active_outbox")):
        return ""
    content_hash = str(row.get("content_hash") or "")
    if not row.get("project") or not _CONTENT_HASH_RE.fullmatch(content_hash):
        return ""
    if row.get("outbox_projection_id") is None:
        return "no_outbox"
    if (
        str(row.get("outbox_status") or "") == "completed"
        and str(row.get("outbox_content_hash") or "") == content_hash
        and str(row.get("outbox_source_revision") or "")
    ):
        return "completed_missing_node"
    return ""


def _verify_present_memory_ids(
    rows: Sequence[Mapping[str, Any]],
    verifier: Callable[..., set[str]],
) -> dict[str, set[str]]:
    by_project: dict[str, list[str]] = {}
    for row in rows:
        project = str(row.get("project") or "")
        memory_id = str(row.get("memory_id") or "")
        if project and memory_id:
            by_project.setdefault(project, []).append(memory_id)
    present: dict[str, set[str]] = {}
    try:
        for project, memory_ids in by_project.items():
            present[project] = set(
                verifier(
                    list(dict.fromkeys(memory_ids)),
                    brain_id=f"/project/{project}",
                )
            )
    except Exception as exc:
        raise GraphReplayVerificationError() from exc
    return present


def _collect_graph_replay_plan(
    *,
    store: Any,
    verifier: Callable[..., set[str]],
    projects: Sequence[str] | None,
    memory_ids: Sequence[str] | None,
    limit: int,
    conn: Any,
) -> dict[str, Any]:
    selected: list[dict[str, Any]] = []
    classification_counts: Counter[str] = Counter()
    scanned_count = 0
    already_present = 0
    project_counts: dict[str, dict[str, int]] = defaultdict(
        lambda: {
            "scanned": 0,
            "no_outbox": 0,
            "completed_missing_node": 0,
            "already_present_in_neo4j": 0,
        }
    )
    after_memory_id: str | None = None
    pending: list[tuple[dict[str, Any], str]] = []

    def flush_pending() -> None:
        nonlocal already_present
        if not pending:
            return
        rows = [row for row, _classification in pending]
        present_by_project = _verify_present_memory_ids(rows, verifier)
        for row, classification in pending:
            project = str(row.get("project") or "")
            memory_id = str(row.get("memory_id") or "")
            if memory_id in present_by_project.get(project, set()):
                already_present += 1
                project_counts[project]["already_present_in_neo4j"] += 1
                continue
            if len(selected) >= limit:
                continue
            target = dict(row)
            target["replay_classification"] = classification
            selected.append(target)
            classification_counts[classification] += 1
            project_counts[project][classification] += 1
        pending.clear()

    while len(selected) < limit:
        batch = store.list_active_memory_card_graph_projection_states(
            projects=projects,
            memory_ids=memory_ids,
            after_memory_id=after_memory_id,
            batch_size=_SCAN_BATCH_SIZE,
            conn=conn,
        )
        if not batch:
            break
        scanned_count += len(batch)
        after_memory_id = str(batch[-1].get("memory_id") or after_memory_id or "")
        for row in batch:
            project = str(row.get("project") or "")
            project_counts[project]["scanned"] += 1
            classification = _potential_classification(row)
            if classification:
                pending.append((dict(row), classification))
        flush_pending()
        if len(batch) < _SCAN_BATCH_SIZE:
            break
    flush_pending()

    return {
        "scanned_count": scanned_count,
        "missing_count": len(selected),
        "classification_counts": {
            "no_outbox": int(classification_counts["no_outbox"]),
            "completed_missing_node": int(classification_counts["completed_missing_node"]),
        },
        "already_present_in_neo4j_count": already_present,
        "projects": {
            project: dict(counts)
            for project, counts in sorted(project_counts.items())
            if project
        },
        "targets": selected,
    }


def main(argv: list[str] | None = None, *, environ: Mapping[str, str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="neuron-knowledge pg-graph-replay-missing")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--dry-run", action="store_true", help="Plan only; this is the default")
    mode.add_argument("--apply", action="store_true", help="Apply the selective outbox requeue")
    parser.add_argument("--project", action="append", default=[], help="Project to scan; repeat or use 'all' (default: all)")
    parser.add_argument("--limit", type=_bounded_positive_int, default=200)
    parser.add_argument("--expected-count", type=_non_negative_int, default=None)
    parser.add_argument("--memory-ids-file", default="")
    args = parser.parse_args(argv)

    env = os.environ if environ is None else environ
    dry_run = not args.apply
    report: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "status": "planned" if dry_run else "apply_requested",
        "dry_run": dry_run,
        "limit": args.limit,
        "expected_count": args.expected_count,
        "scanned_count": 0,
        "missing_count": 0,
        "classification_counts": {"no_outbox": 0, "completed_missing_node": 0},
        "already_present_in_neo4j_count": 0,
        "projects": {},
        "enqueued_count": 0,
        "requeued_count": 0,
        "mutation_performed": False,
    }

    def emit(status: str, **fields: Any) -> None:
        print(json.dumps({**report, "status": status, **fields}, sort_keys=True))

    try:
        projects = _parse_projects(args.project)
        memory_ids = _load_memory_ids(args.memory_ids_file) if args.memory_ids_file else None
    except ValueError:
        emit("configuration_rejected")
        return 2
    if args.apply and args.expected_count is None:
        emit("expected_count_required")
        return 2
    dsn = env.get("NEURON_LBRAIN_PGVECTOR_DSN", "")
    if not dsn:
        emit("configuration_required")
        return 2

    try:
        graph_adapter = build_graph_adapter_from_env(environ=env, enable_flag=True, required_flag=True)
    except Exception:
        emit("graph_unavailable")
        return 1
    verifier_method = getattr(graph_adapter, "authority_memory_ids_present", None)
    if not callable(verifier_method):
        emit("graph_backend_unsupported")
        return 2

    def verifier(memory_ids_batch: Sequence[str], *, brain_id: str) -> set[str]:
        return set(verifier_method(list(memory_ids_batch), brain_id=brain_id))

    try:
        store = PgVectorStore(dsn=dsn)
    except Exception:
        emit("replay_failed", error_code="pg_store_unavailable")
        return 1

    try:
        with store.transaction() as conn:
            plan = _collect_graph_replay_plan(
                store=store,
                verifier=verifier,
                projects=projects,
                memory_ids=memory_ids,
                limit=int(args.limit),
                conn=conn,
            )
            report.update({key: value for key, value in plan.items() if key != "targets"})
            if args.expected_count is not None and int(args.expected_count) != int(plan["missing_count"]):
                emit("expected_count_mismatch")
                return 2
            if args.apply:
                mutation_counts = store.apply_graph_replay_missing_targets(
                    plan["targets"],
                    conn=conn,
                )
                report.update(mutation_counts)
    except GraphReplayVerificationError:
        emit("graph_unavailable")
        return 1
    except Exception as exc:
        emit("replay_failed", error_code=type(exc).__name__)
        return 1

    mutation_performed = bool(report["enqueued_count"] or report["requeued_count"])
    if args.apply:
        emit("applied", mutation_performed=mutation_performed)
    else:
        emit("planned", mutation_performed=False)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
