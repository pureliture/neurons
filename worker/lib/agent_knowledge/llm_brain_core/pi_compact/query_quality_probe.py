"""Read-only bounded query-quality probe (baseline / trend, not a final verdict).

Fixed query set: for up to MAX_PROJECTS registered projects that have memory
cards, take up to SAMPLE_N most recent session hashes from the private resolved
inventory, then run the real read paths:

  * PG graph reads on graph_nodes / graph_edges (project + version_key scope,
    LIMIT 5): project-scoped nodes/edges, rel_type-filtered edges, bidirectional
    1-hop neighbours, depth-3 recursive N-hop (CYCLE), and the RG_NEXT_TURN
    session timeline. Neo4j has been retired: the former PiNeo4jGraphMemoryAdapter
    paths (search_context / get_episodes_by_ids) were removed from this probe
    entirely — there is no legacy/Neo4j mode in the default or any other path.
  * store list_context_cards(project=..., query=FIXED_QUERY, limit=5) per
    sampled session (PG recall).

Hardening:

  * Every PostgreSQL query runs inside ``BEGIN READ ONLY`` with
    ``statement_timeout=5s``. Each read path (project selection, each graph
    query, each card query) runs in its *own* read-only transaction with a
    store bound to that connection where applicable, so a failed statement
    that puts one transaction into PostgreSQL's aborted state cannot
    contaminate the remaining paths' measurements; each path rolls back
    independently. Within project selection, each table count additionally
    runs under a SAVEPOINT so one failed count (e.g. a timeout) cannot abort
    the selection transaction for the remaining counts.
  * Graph scope is (project, version_key). The measured version is resolved
    authoritatively: the caller-explicit ``--version-key`` /
    ``QUALITY_VERSION_KEY`` value when supplied (the PgGraphStore explicit
    caller-scope contract), otherwise the official relationship-graph
    projection version from
    ``relationship_graph.schema.compute_relationship_version_key`` with its
    defaults. No data-driven heuristic (such as picking the most common
    version present in the tables) is used: a heuristic scope would not
    guarantee the current corpus version and could silently drift. The
    resolved value is used only as a query parameter and is never written
    to the result or stdout; a digest of it is folded into
    ``sample_fingerprint`` so a version change marks metrics incomparable
    instead of silently comparing across versions.
  * Duplicate graph rows are counted by node_id / edge_id respectively;
    duplicate cards by memory_id.
  * Graph metrics have no baseline yet (the previous baseline measured the
    retired Neo4j paths), so they are reported as ``new_metrics`` and listed
    as incomparable against such baselines instead of being silently compared.
    list_context_cards metrics keep the previous baseline comparison.
  * Sample drift is detected with a set digest (``sample_fingerprint``) of the
    (project, session) sample. Raw session hashes are never written to the
    result; only the digest and aggregate counts are stored. When the sample
    changed (or the baseline predates fingerprints), the affected metrics are
    listed in ``comparison.incomparable_metrics``. The baseline's own
    ``pg_rows`` record is preserved verbatim (including the legacy
    ``session_chunks`` key); current counts use ``session_memory_chunks``.

Credentials arrive via a private payload file (path argument or env var);
stdout and the result file contain aggregate counts only — no session hashes,
version keys, card/memory IDs, node/edge IDs, or result bodies.

No writes, no DDL, no migrations, no Job creation. This module only issues
SELECTs through existing store surfaces; it does not modify product adapters
or stores.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import time
from collections import Counter
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

MAX_PROJECTS = 5
SAMPLE_N = 20
FIXED_QUERY = "session project pipeline quality"
LIMIT = 5
STATEMENT_TIMEOUT = "5s"
BEGIN_READONLY_SQL = "BEGIN READ ONLY"
SET_TIMEOUT_SQL = f"SET LOCAL statement_timeout = '{STATEMENT_TIMEOUT}'"
GRAPH_MAX_DEPTH = 3

API_CARDS = "list_context_cards"

# (api, id column used for duplicate counting, (project, version_key) pairs,
#  SQL). Markers /* ... */ identify each query for test fakes; PG ignores them.
GRAPH_QUERIES: tuple[tuple[str, str, int, str], ...] = (
    (
        "graph_project_nodes", "node_id", 1,
        "/* graph_project_nodes */ SELECT node_id FROM graph_nodes "
        "WHERE project = %s AND version_key = %s ORDER BY node_id LIMIT 5",
    ),
    (
        "graph_project_edges", "edge_id", 1,
        "/* graph_project_edges */ SELECT edge_id FROM graph_edges "
        "WHERE project = %s AND version_key = %s ORDER BY edge_id LIMIT 5",
    ),
    (
        "graph_edges_by_rel_type", "edge_id", 1,
        "/* graph_edges_by_rel_type */ SELECT edge_id FROM graph_edges "
        "WHERE project = %s AND version_key = %s AND rel_type = 'RG_NEXT_TURN' "
        "ORDER BY edge_id LIMIT 5",
    ),
    (
        "graph_neighbors_1hop", "edge_id", 3,
        "/* graph_neighbors_1hop */ SELECT e.edge_id FROM graph_edges e "
        "WHERE e.project = %s AND e.version_key = %s AND ("
        "e.src_id IN (SELECT node_id FROM graph_nodes "
        "WHERE project = %s AND version_key = %s ORDER BY node_id LIMIT 5) OR "
        "e.dst_id IN (SELECT node_id FROM graph_nodes "
        "WHERE project = %s AND version_key = %s ORDER BY node_id LIMIT 5)) "
        "ORDER BY e.edge_id LIMIT 5",
    ),
    (
        "graph_neighbors_nhop", "node_id", 3,
        "/* graph_neighbors_nhop */ WITH RECURSIVE walk(node_id, depth) AS ("
        "(SELECT node_id, 0 FROM graph_nodes "
        "WHERE project = %s AND version_key = %s ORDER BY node_id LIMIT 1) "
        "UNION ALL "
        "SELECT nxt.node_id, w.depth + 1 FROM walk w JOIN LATERAL ("
        "SELECT e.dst_id AS node_id FROM graph_edges e "
        "WHERE e.src_id = w.node_id AND e.project = %s AND e.version_key = %s "
        "UNION ALL "
        "SELECT e.src_id FROM graph_edges e "
        "WHERE e.dst_id = w.node_id AND e.project = %s AND e.version_key = %s"
        ") nxt ON TRUE WHERE w.depth < 3"
        ") CYCLE node_id SET is_cycle USING path_ids "
        # Accumulate distinct nodes across all depths (min depth per node)
        # before limiting: with a single seed, depth-0 is one row and cannot
        # monopolise LIMIT 5 the way five seeds did.
        "SELECT node_id FROM ("
        "SELECT node_id, MIN(depth) AS depth FROM walk GROUP BY node_id"
        ") accumulated ORDER BY depth, node_id LIMIT 5",
    ),
    (
        "graph_session_timeline", "node_id", 6,
        "/* graph_session_timeline */ WITH RECURSIVE walk(session_node_id, node_id, step) AS ("
        "SELECT s.node_id, t.node_id, 0 FROM graph_nodes s "
        "JOIN graph_edges he ON he.src_id = s.node_id AND he.rel_type = 'RG_HAS_TURN' "
        "AND he.project = %s AND he.version_key = %s "
        "JOIN graph_nodes t ON t.node_id = he.dst_id AND t.label = 'RgTurn' "
        "AND t.project = %s AND t.version_key = %s "
        "WHERE s.label = 'RgSession' AND s.project = %s AND s.version_key = %s "
        "AND NOT EXISTS (SELECT 1 FROM graph_edges prev "
        "WHERE prev.dst_id = t.node_id AND prev.rel_type = 'RG_NEXT_TURN' "
        "AND prev.project = %s AND prev.version_key = %s) "
        "UNION ALL "
        "SELECT w.session_node_id, e.dst_id, w.step + 1 FROM walk w "
        "JOIN graph_edges e ON e.src_id = w.node_id AND e.rel_type = 'RG_NEXT_TURN' "
        "AND e.project = %s AND e.version_key = %s "
        "JOIN graph_nodes nxt ON nxt.node_id = e.dst_id AND nxt.label = 'RgTurn' "
        "AND nxt.project = %s AND nxt.version_key = %s "
        "WHERE w.step < 1000"
        ") CYCLE node_id SET is_cycle USING path_ids "
        "SELECT node_id FROM walk ORDER BY step, node_id LIMIT 5",
    ),
)
GRAPH_APIS = tuple(api for api, _key, _pairs, _sql in GRAPH_QUERIES)
APIS = GRAPH_APIS + (API_CARDS,)
_SUCCESS_STATUSES = frozenset({"ok", "available"})
_COMPARED_METRICS = ("success_rate", "returned_total", "duplicate_entries", "p50_ms", "p95_ms")


def pct(values: Sequence[float], p: float) -> float | None:
    if not values:
        return None
    s = sorted(values)
    k = max(0, min(len(s) - 1, int(round((len(s) - 1) * p))))
    return round(s[k], 2)


def _id_duplicates(ids: Sequence[str]) -> int:
    present = [item for item in ids if item]
    return len(present) - len(set(present))


def card_memory_id_duplicates(cards: Sequence[Any]) -> int:
    """Count duplicate cards by memory_id (never by a card_id field)."""
    ids: list[str] = []
    for card in cards:
        if isinstance(card, Mapping):
            value = card.get("memory_id")
        else:
            value = getattr(card, "memory_id", None)
        ids.append(str(value) if value else "")
    return _id_duplicates(ids)


def _row_at(row: Any, index: int, key: str | None = None) -> Any:
    """Read one column from a dict-row or tuple-row alike.

    Dict rows are read by key when available (falling back to position);
    sequence rows are read by position. This is the single row-shape
    adapter for every query in this module: reading a named column from a
    tuple row by position-0 fallback silently returns the wrong column.
    """
    if isinstance(row, Mapping):
        if key is not None and key in row:
            return row[key]
        values = list(row.values())
        return values[index] if index < len(values) else None
    return row[index]


def _row_id(row: Any, key: str) -> str:
    value = _row_at(row, 0, key)
    return str(value) if value is not None else ""


@contextmanager
def readonly_transaction(store: Any) -> Iterator[Any]:
    """Yield a connection inside BEGIN READ ONLY + statement_timeout=5s.

    The store's own scope owns rollback/close for connections it opened, so
    exiting the block ends the read-only transaction without any write path.
    """
    with store._scope() as db:
        with db.cursor() as cur:
            cur.execute(BEGIN_READONLY_SQL)
            cur.execute(SET_TIMEOUT_SQL)
        yield db


def _resolve_version_key(explicit: str = "") -> str:
    """Authoritative measured version for graph scope.

    Caller-explicit value wins (PgGraphStore contract); otherwise the
    official relationship-graph projection version with schema defaults.
    The returned value must never be printed or persisted directly.
    """
    explicit = str(explicit or "").strip()
    if explicit:
        return explicit
    from ...relationship_graph.schema import compute_relationship_version_key

    return compute_relationship_version_key()


def sample_fingerprint(sample: Mapping[str, Sequence[str]], version_key: str = "") -> str:
    """Digest of the (project, session) sample *set* plus measured version.

    Only this digest is persisted; raw session hashes and the version value
    itself never leave the inventory file / caller memory. Folding the
    version digest in means a measured-version change alone marks the
    sample changed (metrics incomparable) instead of comparing across
    versions.
    """
    version_digest = hashlib.sha256(str(version_key or "").encode("utf-8")).hexdigest()
    canonical = {
        "sample": [
            [str(project), sorted(str(session) for session in sessions)]
            for project, sessions in sorted(sample.items())
        ],
        "version_digest": version_digest,
    }
    encoded = json.dumps(canonical, ensure_ascii=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _metric_names(apis: Sequence[str]) -> list[str]:
    return [f"{api}.{metric}" for api in apis for metric in _COMPARED_METRICS]


def compare_to_baseline(sample_digest: str, baseline: Mapping[str, Any] | None) -> dict[str, Any]:
    """Judge metric comparability against a previous result, preserving it.

    list_context_cards keeps the historical baseline comparison. PG-graph
    APIs are ``new_metrics`` whenever the baseline has no entry for them
    (the previous baseline measured retired Neo4j paths); against a
    PG-graph-era baseline they follow the same sample-drift rule as cards.
    """
    baseline_by_api: dict[str, Any] = {}
    if baseline is not None and isinstance(baseline.get("by_api"), Mapping):
        baseline_by_api = baseline["by_api"]
    graph_new = [api for api in GRAPH_APIS if api not in baseline_by_api]

    if baseline is None:
        return {
            "baseline_provided": False,
            "sample_changed": None,
            "comparable": None,
            "incomparable_reason": None,
            "incomparable_metrics": [],
            "preserved_baseline_pg_rows": None,
            "new_metrics": graph_new,
            "new_metrics_reason": "no_pg_graph_baseline",
        }
    preserved = baseline.get("pg_rows")
    sample_section = baseline.get("sample") if isinstance(baseline.get("sample"), Mapping) else {}
    baseline_digest = baseline.get("sample_fingerprint") or sample_section.get("sample_fingerprint")
    if not baseline_digest:
        # Legacy baselines (pre-fingerprint, e.g. session_chunks era) cannot
        # prove the sample is unchanged: say so instead of comparing anyway.
        return {
            "baseline_provided": True,
            "sample_changed": None,
            "comparable": False,
            "incomparable_reason": "baseline_missing_sample_fingerprint",
            "incomparable_metrics": _metric_names((API_CARDS,)),
            "preserved_baseline_pg_rows": preserved,
            "new_metrics": graph_new,
            "new_metrics_reason": "no_pg_graph_baseline" if graph_new else None,
        }
    changed = str(baseline_digest) != sample_digest
    graph_incomparable = (
        [api for api in GRAPH_APIS if api in baseline_by_api] if changed else []
    )
    return {
        "baseline_provided": True,
        "sample_changed": changed,
        "comparable": not changed,
        "incomparable_reason": "sample_changed" if changed else None,
        "incomparable_metrics": _metric_names((API_CARDS, *graph_incomparable)) if changed else [],
        "preserved_baseline_pg_rows": preserved,
        "new_metrics": graph_new,
        "new_metrics_reason": "no_pg_graph_baseline" if graph_new else None,
    }


def _row_value(row: Any, key: str | None = None) -> Any:
    return _row_at(row, 0, key)


def _fetch_project_set(cur: Any, sql: str) -> set[str]:
    cur.execute(sql)
    return {str(_row_value(row, "project")) for row in cur.fetchall() if _row_value(row, "project")}


def _fetch_count(cur: Any, sql: str) -> int | None:
    # SAVEPOINT (no write; READ ONLY + statement_timeout stay in effect) so a
    # failed count rolls back to the savepoint instead of leaving the whole
    # selection transaction aborted for the remaining counts.
    try:
        cur.execute("SAVEPOINT probe_count")
        try:
            cur.execute(sql)
            row = cur.fetchone()
        except Exception:
            cur.execute("ROLLBACK TO SAVEPOINT probe_count")
            cur.execute("RELEASE SAVEPOINT probe_count")
            return None
        cur.execute("RELEASE SAVEPOINT probe_count")
    except Exception:
        return None
    if row is None:
        return None
    value = _row_value(row)
    return int(value) if value is not None else None


def _select_projects(
    store: Any, inventory: Mapping[str, Sequence[str]]
) -> tuple[list[str], dict[str, int | None]]:
    """Select sampled projects and table counts (read-only).

    Registry membership (stable transition) is project eligibility only;
    the measured graph version is resolved separately by
    ``_resolve_version_key`` and never read back from table contents.
    """
    with readonly_transaction(store) as db:
        with db.cursor() as cur:
            registered = _fetch_project_set(
                cur,
                "SELECT project FROM pi_project_version_registry "
                "WHERE transition_state='stable'",
            )
            with_cards = _fetch_project_set(cur, "SELECT DISTINCT project FROM memory_cards")
            pg_rows = {
                "memory_cards": _fetch_count(cur, "SELECT COUNT(*) FROM memory_cards"),
                "session_memory_chunks": _fetch_count(cur, "SELECT COUNT(*) FROM session_memory_chunks"),
                "graph_nodes": _fetch_count(cur, "SELECT COUNT(*) FROM graph_nodes"),
                "graph_edges": _fetch_count(cur, "SELECT COUNT(*) FROM graph_edges"),
                "registry": _fetch_count(cur, "SELECT COUNT(*) FROM pi_project_version_registry"),
            }
    selected = [p for p in inventory if p in registered and p in with_cards][:MAX_PROJECTS]
    return selected, pg_rows


def _aggregate(probes: list[dict[str, Any]]) -> dict[str, Any]:
    by_api: dict[str, Any] = {}
    for api in APIS:
        rows = [probe for probe in probes if probe["api"] == api]
        if not rows:
            continue
        lat = [row["latency_ms"] for row in rows]
        by_api[api] = {
            "calls": len(rows),
            "success_rate": round(
                sum(row["status"] in _SUCCESS_STATUSES for row in rows) / len(rows), 3
            ),
            "returned_total": sum(row["returned"] for row in rows),
            "duplicate_entries": sum(row["duplicates"] for row in rows),
            "p50_ms": pct(lat, 0.5),
            "p95_ms": pct(lat, 0.95),
            "error_classes": dict(Counter(row["error"] for row in rows if row["error"])),
            "status_counts": dict(Counter(row["status"] for row in rows)),
        }
    return by_api


def run_probe(
    *,
    store: Any,
    inventory: Mapping[str, Sequence[str]],
    baseline: Mapping[str, Any] | None = None,
    version_key: str = "",
    store_binder: Any,
    clock: Any = time.monotonic,
) -> dict[str, Any]:
    """Run the fixed read-only probe against an injected PG store surface.

    ``store`` provides ``_scope()`` (selection + graph SQL transactions);
    ``store_binder(connection)`` returns a PG store bound to a read-only
    transaction connection for list_context_cards.
    """
    normalized = {
        str(project): [str(session) for session in sessions]
        for project, sessions in inventory.items()
    }
    selected, pg_rows = _select_projects(store, normalized)
    measured_version = _resolve_version_key(version_key)
    sample = {project: normalized[project][:SAMPLE_N] for project in selected}
    digest = sample_fingerprint(sample, measured_version)
    sessions_total = sum(len(sessions) for sessions in sample.values())

    probes: list[dict[str, Any]] = []

    # PG graph paths: one READ ONLY transaction per query. A failed statement
    # aborts only its own transaction, never the next query's measurement.
    for project in selected:
        for api, id_key, scope_pairs, sql in GRAPH_QUERIES:
            params = tuple([project, measured_version] * scope_pairs)
            with readonly_transaction(store) as db:
                with db.cursor() as cur:
                    t0 = clock()
                    try:
                        cur.execute(sql, params)
                        rows = cur.fetchall()
                        status, err = "ok", ""
                        ids = [_row_id(row, id_key) for row in rows]
                        returned = len(rows)
                    except Exception as exc:
                        status, err, ids, returned = "exception", type(exc).__name__, [], 0
                    latency = round((clock() - t0) * 1000, 2)
            probes.append({
                "api": api, "status": status,
                "returned": returned, "duplicates": _id_duplicates(ids),
                "latency_ms": latency, "error": err,
            })

    # PG recall path: one READ ONLY transaction per sampled session.
    for project in selected:
        for _session_hash in sample[project]:
            with readonly_transaction(store) as db:
                bound_store = store_binder(db)
                t0 = clock()
                try:
                    cards = bound_store.list_context_cards(
                        project=project, query=FIXED_QUERY, limit=LIMIT,
                    )
                    card_status, card_err = "ok", ""
                    card_n = len(cards)
                    card_dup = card_memory_id_duplicates(cards)
                except Exception as exc:
                    card_status, card_err, card_n, card_dup = "exception", type(exc).__name__, 0, 0
                latency = round((clock() - t0) * 1000, 2)
            probes.append({
                "api": API_CARDS, "status": card_status,
                "returned": card_n, "duplicates": card_dup,
                "latency_ms": latency, "error": card_err,
            })

    by_api = _aggregate(probes)
    comparison = compare_to_baseline(digest, baseline)

    flags: list[str] = []
    if sum(entry["duplicate_entries"] for entry in by_api.values()) > 0:
        flags.append("duplicate_entries_detected")
    if any(
        by_api.get(api, {}).get("status_counts", {}).get("exception", 0) > 0
        for api in GRAPH_APIS
    ):
        flags.append("graph_errors_detected")

    if sessions_total == 0:
        verdict = "empty_sample"
    elif comparison["comparable"] is False:
        verdict = "incomparable_sample_changed" if comparison["sample_changed"] else "incomparable_baseline"
    else:
        verdict = "baseline/trend_only_not_final"

    return {
        "kind": "query-quality-baseline-readonly",
        "built_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "verdict": verdict,
        "flags": flags,
        "read_only": True,
        "statement_timeout": STATEMENT_TIMEOUT,
        "fixed_query": FIXED_QUERY,
        "limit": LIMIT,
        "sample_n": SAMPLE_N,
        "max_projects": MAX_PROJECTS,
        "sample": {
            "projects_sampled": len(selected),
            "sessions_total": sessions_total,
            "sessions_per_project_counts": sorted(len(s) for s in sample.values()),
            "sample_fingerprint": digest,
        },
        "pg_rows": pg_rows,
        "by_api": by_api,
        "comparison": comparison,
    }


def _print_summary(result: Mapping[str, Any]) -> None:
    by_api = result.get("by_api") or {}
    for api in APIS:
        entry = by_api.get(api)
        if not entry:
            continue
        print(
            f"{api} calls={entry['calls']} success={entry['success_rate']} "
            f"returned={entry['returned_total']} dup={entry['duplicate_entries']} "
            f"p50={entry['p50_ms']} p95={entry['p95_ms']} errors={len(entry['error_classes'])}"
        )
    print("verdict", result.get("verdict"))
    print("projects_sampled", (result.get("sample") or {}).get("projects_sampled"))


def _write_result(path: str, result: Mapping[str, Any]) -> None:
    # Create/restrict to 0600 before any result bytes are written; a plain
    # open("w") under a 022 umask would briefly expose the file at 0644.
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as handle:
        os.fchmod(handle.fileno(), 0o600)
        json.dump(result, handle, ensure_ascii=True, separators=(",", ":"))


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Read-only query-quality probe (aggregate output only).")
    parser.add_argument("--payload", default=os.environ.get("QUALITY_PAYLOAD"),
                        help="private JSON file with dsn (env: QUALITY_PAYLOAD)")
    parser.add_argument("--inventory", default=os.environ.get("QUALITY_INVENTORY"),
                        help="private JSON file with projects->session hashes (env: QUALITY_INVENTORY)")
    parser.add_argument("--result", default=os.environ.get("QUALITY_RESULT"),
                        help="result JSON path, written 0600 (env: QUALITY_RESULT); stdout is the default")
    parser.add_argument("--baseline", default=os.environ.get("QUALITY_BASELINE"),
                        help="previous result JSON for drift comparison (env: QUALITY_BASELINE); never overwritten")
    parser.add_argument("--version-key", default=os.environ.get("QUALITY_VERSION_KEY"),
                        help="explicit measured graph version_key (env: QUALITY_VERSION_KEY); never printed")
    args = parser.parse_args(argv)

    if not args.payload or not args.inventory:
        parser.error("--payload and --inventory are required (argument or QUALITY_PAYLOAD/QUALITY_INVENTORY env)")
    if args.result and args.baseline and (
        Path(args.result).resolve() == Path(args.baseline).resolve()
    ):
        parser.error("--result must differ from --baseline: the baseline record is preserved, never overwritten")

    with open(args.payload) as handle:
        payload = json.load(handle)
    with open(args.inventory) as handle:
        inventory = json.load(handle)["projects"]
    baseline = None
    if args.baseline:
        with open(args.baseline) as handle:
            baseline = json.load(handle)

    # Lazy imports: importing this module (and its tests) needs no live deps.
    from agent_knowledge.postgres_store.pgvector_store import PgVectorStore

    def store_binder(connection: Any) -> Any:
        return PgVectorStore(connection=connection)

    store = PgVectorStore(dsn=payload["dsn"])
    try:
        result = run_probe(
            store=store, inventory=inventory, baseline=baseline,
            version_key=args.version_key or "",
            store_binder=store_binder,
        )
        exit_code = 0
    except Exception as exc:
        result = {
            "kind": "query-quality-baseline-readonly",
            "built_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "verdict": "BLOCKED",
            "blocked_paths": {"postgres": type(exc).__name__},
            "flags": [],
            "read_only": True,
            "statement_timeout": STATEMENT_TIMEOUT,
            "fixed_query": FIXED_QUERY,
            "limit": LIMIT,
            "sample_n": SAMPLE_N,
            "max_projects": MAX_PROJECTS,
            "sample": {"projects_sampled": 0, "sessions_total": 0,
                       "sessions_per_project_counts": [], "sample_fingerprint": None},
            "pg_rows": {"memory_cards": None, "session_memory_chunks": None,
                        "graph_nodes": None, "graph_edges": None, "registry": None},
            "by_api": {},
            "comparison": compare_to_baseline("", baseline),
        }
        exit_code = 2

    if args.result:
        _write_result(args.result, result)
    _print_summary(result)
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
