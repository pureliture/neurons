"""Read-only bounded query-quality probe (baseline / trend, not a final verdict).

Fixed query set: for up to MAX_PROJECTS registered projects that have memory
cards, take up to SAMPLE_N most recent session hashes from the private resolved
inventory, then run the real read paths:

  * graph adapter search_context(brain_id=project, query=FIXED_QUERY, limit=5)
  * graph adapter get_episodes_by_ids(...) using ids returned by search_context
  * store list_context_cards(project=project, query=FIXED_QUERY, limit=5)

Hardening over the original pilot probe:

  * Every PostgreSQL query runs inside ``BEGIN READ ONLY`` with
    ``statement_timeout=5s``. Each read path (project selection,
    search_context incl. adapter-internal PG verification,
    get_episodes_by_ids, list_context_cards) runs in its *own* read-only
    transaction with a store bound to that connection, so a failed statement
    that puts one transaction into PostgreSQL's aborted state cannot
    contaminate the remaining paths' measurements; each path rolls back
    independently. Within project selection, each table count additionally
    runs under a SAVEPOINT so one failed count (e.g. a timeout) cannot abort
    the selection transaction for the remaining counts.
  * Graph exact-ID re-query follows the adapter contract: fact episodes are
    re-queried by ``payload.fact_id`` verbatim and event episodes by
    ``"pi_event:" + payload.event_id``. The ``episode_id`` attribute is a
    derived digest and never matches, which is why the pilot probe recorded
    zero get_episodes_by_ids returns.
  * Duplicate cards are counted by ``memory_id`` (the pilot originally read a
    nonexistent ``card_id`` field and inflated duplicates).
  * Graph unavailability is recorded as verdict ``BLOCKED`` with the cause in
    ``blocked_paths``; it is never folded into a success rate.
  * Sample drift is detected with a set digest (``sample_fingerprint``) of the
    (project, session) sample. Raw session hashes are never written to the
    result; only the digest and aggregate counts are stored. When a baseline
    result is supplied and the sample changed (or the baseline predates
    fingerprints), the affected metrics are listed in
    ``comparison.incomparable_metrics`` instead of being silently compared.
    The baseline's own ``pg_rows`` record is preserved verbatim (including the
    legacy ``session_chunks`` key); current counts use the current table name
    ``session_memory_chunks``.

Credentials arrive via a private payload file (path argument or env var);
stdout and the result file contain aggregate counts only — no session hashes,
card/memory IDs, fact/event IDs, or result bodies.

No writes, no DDL, no migrations, no Job creation. This module only composes
existing store/adapter read methods; it does not modify them.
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

API_SEARCH = "search_context"
API_BY_IDS = "get_episodes_by_ids"
API_CARDS = "list_context_cards"
APIS = (API_SEARCH, API_BY_IDS, API_CARDS)
_SUCCESS_STATUSES = frozenset({"ok", "available"})
_COMPARED_METRICS = ("success_rate", "returned_total", "duplicate_entries", "p50_ms", "p95_ms")


def pct(values: Sequence[float], p: float) -> float | None:
    if not values:
        return None
    s = sorted(values)
    k = max(0, min(len(s) - 1, int(round((len(s) - 1) * p))))
    return round(s[k], 2)


def graph_logical_id(episode: Any) -> str | None:
    """Map an adapter episode to the id get_episodes_by_ids expects.

    Adapter contract (PiNeo4jGraphMemoryAdapter.get_episodes_by_ids): fact
    episodes are addressed by ``payload.fact_id`` verbatim; event episodes by
    ``"pi_event:" + payload.event_id`` where the payload value is the bare
    event id. The episode ``episode_id``/``event_id`` attributes are derived
    digests and are deliberately not used.
    """
    payload = getattr(episode, "payload", None)
    if not isinstance(payload, Mapping):
        return None
    fact_id = payload.get("fact_id")
    if fact_id:
        return str(fact_id)
    event_id = payload.get("event_id")
    if event_id:
        text = str(event_id)
        return text if text.startswith("pi_event:") else "pi_event:" + text
    return None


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


def sample_fingerprint(sample: Mapping[str, Sequence[str]]) -> str:
    """Digest of the (project, session) sample *set* for drift detection.

    Only this digest is persisted; raw session hashes never leave the
    inventory file / caller memory.
    """
    canonical = [
        [str(project), sorted(str(session) for session in sessions)]
        for project, sessions in sorted(sample.items())
    ]
    encoded = json.dumps(canonical, ensure_ascii=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def compare_to_baseline(sample_digest: str, baseline: Mapping[str, Any] | None) -> dict[str, Any]:
    """Judge metric comparability against a previous result, preserving it."""
    all_metrics = [f"{api}.{metric}" for api in APIS for metric in _COMPARED_METRICS]
    if baseline is None:
        return {
            "baseline_provided": False,
            "sample_changed": None,
            "comparable": None,
            "incomparable_reason": None,
            "incomparable_metrics": [],
            "preserved_baseline_pg_rows": None,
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
            "incomparable_metrics": all_metrics,
            "preserved_baseline_pg_rows": preserved,
        }
    changed = str(baseline_digest) != sample_digest
    return {
        "baseline_provided": True,
        "sample_changed": changed,
        "comparable": not changed,
        "incomparable_reason": "sample_changed" if changed else None,
        "incomparable_metrics": all_metrics if changed else [],
        "preserved_baseline_pg_rows": preserved,
    }


def _row_value(row: Any, key: str | None = None) -> Any:
    if isinstance(row, Mapping):
        if key is not None and key in row:
            return row[key]
        return next(iter(row.values()), None)
    return row[0]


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


def _select_projects(store: Any, inventory: Mapping[str, Sequence[str]]) -> tuple[list[str], dict[str, int | None]]:
    """Select sampled projects and table counts in one read-only transaction."""
    with readonly_transaction(store) as db:
        with db.cursor() as cur:
            registered = _fetch_project_set(
                cur,
                "SELECT project FROM pi_project_version_registry WHERE transition_state='stable'",
            )
            with_cards = _fetch_project_set(cur, "SELECT DISTINCT project FROM memory_cards")
            pg_rows = {
                "memory_cards": _fetch_count(cur, "SELECT COUNT(*) FROM memory_cards"),
                "session_memory_chunks": _fetch_count(cur, "SELECT COUNT(*) FROM session_memory_chunks"),
                "registry": _fetch_count(cur, "SELECT COUNT(*) FROM pi_project_version_registry"),
            }
    selected = [p for p in inventory if p in registered and p in with_cards][:MAX_PROJECTS]
    return selected, pg_rows


def _graph_cause(result: Any, status: str) -> str:
    details = [str(item) for item in (getattr(result, "details", ()) or ()) if str(item)]
    return ",".join(sorted(set(details))) or status


def _aggregate(probes: list[dict[str, Any]]) -> dict[str, Any]:
    by_api: dict[str, Any] = {}
    for api in APIS:
        rows = [probe for probe in probes if probe["api"] == api]
        if not rows:
            continue
        lat = [row["latency_ms"] for row in rows]
        entry = {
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
        if api == API_BY_IDS:
            entry["requested_ids_total"] = sum(row.get("requested_ids", 0) for row in rows)
        if api == API_SEARCH:
            entry["unmappable_ids_total"] = sum(row.get("unmappable_ids", 0) for row in rows)
        by_api[api] = entry
    return by_api


def run_probe(
    *,
    store: Any,
    inventory: Mapping[str, Sequence[str]],
    baseline: Mapping[str, Any] | None = None,
    store_binder: Any,
    adapter_binder: Any,
    graph_factory: Any,
    clock: Any = time.monotonic,
) -> dict[str, Any]:
    """Run the fixed read-only probe against injected store/adapter factories.

    ``store_binder(connection)`` returns a PG store bound to the read-only
    transaction connection; ``adapter_binder(graph, bound_store, projects)``
    returns the graph adapter reading through that bound store;
    ``graph_factory(projects)`` creates the graph store once selection is
    known, because the store enforces its own per-project read allowlist
    independently of the adapter's.
    """
    normalized = {
        str(project): [str(session) for session in sessions]
        for project, sessions in inventory.items()
    }
    selected, pg_rows = _select_projects(store, normalized)
    sample = {project: normalized[project][:SAMPLE_N] for project in selected}
    digest = sample_fingerprint(sample)
    sessions_total = sum(len(sessions) for sessions in sample.values())
    graph = graph_factory(tuple(selected)) if sessions_total else None

    probes: list[dict[str, Any]] = []
    blocked_causes: dict[str, set[str]] = {}

    def block(api: str, cause: str) -> None:
        if cause:
            blocked_causes.setdefault(api, set()).add(cause)

    projects_tuple = tuple(selected)
    for project in selected:
        for session_hash in sample[project]:
            # One READ ONLY transaction per read path: a PG statement failure
            # aborts only its own transaction, so search_context (incl. the
            # adapter's internal PG verification), get_episodes_by_ids and
            # list_context_cards measurements stay independent.
            with readonly_transaction(store) as db:
                adapter = adapter_binder(graph, store_binder(db), projects_tuple)
                t0 = clock()
                mapped_ids: list[str] = []
                try:
                    result = adapter.search_context(
                        brain_id=project, query=FIXED_QUERY, limit=LIMIT,
                        session_id_hash=session_hash,
                    )
                    status = str(getattr(result, "status", "") or "unknown")
                    episodes = list(getattr(result, "episodes", ()) or ())
                    mapped_ids = [
                        logical
                        for logical in (graph_logical_id(ep) for ep in episodes)
                        if logical
                    ]
                    err = ""
                    if status != "available":
                        cause = _graph_cause(result, status)
                        block(API_SEARCH, cause)
                        block(API_BY_IDS, cause)
                except Exception as exc:
                    status, err = "exception", type(exc).__name__
                    episodes = []
                    block(API_SEARCH, err)
                    block(API_BY_IDS, err)
                probes.append({
                    "api": API_SEARCH, "status": status,
                    "returned": len(episodes),
                    "duplicates": _id_duplicates(mapped_ids),
                    "unmappable_ids": len(episodes) - len(mapped_ids),
                    "latency_ms": round((clock() - t0) * 1000, 2), "error": err,
                })

            if mapped_ids:
                with readonly_transaction(store) as db:
                    adapter = adapter_binder(graph, store_binder(db), projects_tuple)
                    wanted = mapped_ids[:LIMIT]
                    t0 = clock()
                    try:
                        got = adapter.get_episodes_by_ids(wanted, brain_id=project)
                        got_status, got_n, got_err = "ok", len(got or ()), ""
                    except Exception as exc:
                        got_status, got_n, got_err = "exception", 0, type(exc).__name__
                        block(API_BY_IDS, got_err)
                    probes.append({
                        "api": API_BY_IDS, "status": got_status,
                        "returned": got_n, "duplicates": 0,
                        "requested_ids": len(wanted),
                        "latency_ms": round((clock() - t0) * 1000, 2), "error": got_err,
                    })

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
                probes.append({
                    "api": API_CARDS, "status": card_status,
                    "returned": card_n, "duplicates": card_dup,
                    "latency_ms": round((clock() - t0) * 1000, 2), "error": card_err,
                })

    by_api = _aggregate(probes)
    blocked_paths = {
        api: ",".join(sorted(causes)) for api, causes in blocked_causes.items() if causes
    }
    if blocked_paths:
        graph_status = "BLOCKED"
    elif any(probe["api"] == API_SEARCH for probe in probes):
        graph_status = "available"
    else:
        graph_status = "not_attempted"

    comparison = compare_to_baseline(digest, baseline)
    flags: list[str] = []
    if sum(entry["duplicate_entries"] for entry in by_api.values()) > 0:
        flags.append("duplicate_entries_detected")
    if by_api.get(API_SEARCH, {}).get("unmappable_ids_total", 0) > 0:
        flags.append("unmappable_graph_ids")

    if sessions_total == 0:
        verdict = "empty_sample"
    elif graph_status == "BLOCKED":
        verdict = "BLOCKED"
    elif comparison["comparable"] is False:
        verdict = "incomparable_sample_changed" if comparison["sample_changed"] else "incomparable_baseline"
    else:
        verdict = "baseline/trend_only_not_final"

    return {
        "kind": "query-quality-baseline-readonly",
        "built_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "verdict": verdict,
        "graph_status": graph_status,
        "blocked_paths": blocked_paths,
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
    print("graph_status", result.get("graph_status"))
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
                        help="private JSON file with dsn/neo_uri/neo_user/neo_pw (env: QUALITY_PAYLOAD)")
    parser.add_argument("--inventory", default=os.environ.get("QUALITY_INVENTORY"),
                        help="private JSON file with projects->session hashes (env: QUALITY_INVENTORY)")
    parser.add_argument("--result", default=os.environ.get("QUALITY_RESULT"),
                        help="result JSON path, written 0600 (env: QUALITY_RESULT); stdout is the default")
    parser.add_argument("--baseline", default=os.environ.get("QUALITY_BASELINE"),
                        help="previous result JSON for drift comparison (env: QUALITY_BASELINE); never overwritten")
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

    # Lazy imports: importing this module (and its tests) needs no PG/Neo4j deps.
    from agent_knowledge.llm_brain_core.pi_compact.adapter import PiNeo4jGraphMemoryAdapter
    from agent_knowledge.llm_brain_core.pi_compact.neo4j_store import PiNeo4jStore
    from agent_knowledge.postgres_store.pgvector_store import PgVectorStore

    def store_binder(connection: Any) -> Any:
        return PgVectorStore(connection=connection)

    def adapter_binder(graph: Any, bound_store: Any, projects: tuple[str, ...]) -> Any:
        # The adapter is deny-all without an explicit read allowlist; the
        # sampled projects are exactly the projects this probe may read.
        return PiNeo4jGraphMemoryAdapter(graph, bound_store, read_allowlist=projects)

    def graph_factory(projects: tuple[str, ...]) -> Any:
        # PiNeo4jStore enforces its own read allowlist independently of the
        # adapter's; both must name the selected projects or every graph
        # read is denied before it starts.
        return PiNeo4jStore(
            uri=payload["neo_uri"], user=payload["neo_user"], password=payload["neo_pw"],
            read_allowlist=projects,
        )

    store = PgVectorStore(dsn=payload["dsn"])
    try:
        result = run_probe(
            store=store, graph_factory=graph_factory, inventory=inventory, baseline=baseline,
            store_binder=store_binder, adapter_binder=adapter_binder,
        )
        exit_code = 0
    except Exception as exc:
        result = {
            "kind": "query-quality-baseline-readonly",
            "built_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "verdict": "BLOCKED",
            "graph_status": "not_attempted",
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
            "pg_rows": {"memory_cards": None, "session_memory_chunks": None, "registry": None},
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
