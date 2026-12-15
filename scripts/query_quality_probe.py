#!/usr/bin/env python3
"""Read-only bounded query-quality probe (baseline / trend, not a final verdict).

Fixed query set: for up to MAX_PROJECTS registered projects that have memory
cards, take up to SAMPLE_N most recent session hashes from the private resolved
inventory, then run the real read paths:

  * graph adapter search_context(brain_id=project, query=FIXED_QUERY, limit=5)
  * graph adapter get_episodes_by_ids(...) using ids returned by search_context
  * store list_context_cards(project=project, query=FIXED_QUERY, limit=5)

Metrics: success rate, returned counts, duplicate entries, p50/p95 latency,
error classes. Duplicate entries are counted per call from the card
identifier field ``memory_id`` only (valid ids minus unique valid ids);
missing/None/empty identifiers are counted separately as
``missing_id_entries`` and are never treated as duplicates or as a healthy
result. The same card reappearing in a different call is not a duplicate.
PostgreSQL reads are wrapped in BEGIN READ ONLY with statement_timeout 5s
on every connection scope (including scopes opened inside the store/adapter
through the same PgVectorStore instance). Setup failure aborts the probe.
No writes, no migrations, no Job creation.

Paths are overridable via QUALITY_LIB, QUALITY_DEPS, QUALITY_PAYLOAD,
QUALITY_INVENTORY and QUALITY_RESULT; defaults are the container paths
(/app/lib, /probe/payload.json, /probe/inventory.json, /probe/result.json).
Credentials are passed via a private payload file; stdout has aggregate counts
only. Full metrics (no hashes/bodies) go to a private 0600 JSON file.
"""
from __future__ import annotations

import argparse
import json, os, sys, time
from collections import Counter
from collections.abc import Mapping
from contextlib import contextmanager
from datetime import datetime, timezone

MAX_PROJECTS = 5
SAMPLE_N = 20
FIXED_QUERY = "session project pipeline quality"
LIMIT = 5
STMT_TIMEOUT = "5s"
PROBE_VERSION = "2.0.0"
CARD_ID_FIELD = "memory_id"

DEFAULT_LIB = "/app/lib"
DEFAULT_PAYLOAD = "/probe/payload.json"
DEFAULT_INVENTORY = "/probe/inventory.json"
DEFAULT_RESULT = "/probe/result.json"

APIS = ("search_context", "get_episodes_by_ids", "list_context_cards")


def probe_config(env=None):
    """Resolve probe paths from the environment (container defaults)."""
    env = os.environ if env is None else env
    return {
        "lib": env.get("QUALITY_LIB") or DEFAULT_LIB,
        "deps": env.get("QUALITY_DEPS") or "",
        "payload": env.get("QUALITY_PAYLOAD") or DEFAULT_PAYLOAD,
        "inventory": env.get("QUALITY_INVENTORY") or DEFAULT_INVENTORY,
        "result": env.get("QUALITY_RESULT") or DEFAULT_RESULT,
    }


def pct(values, p):
    if not values:
        return None
    s = sorted(values)
    k = max(0, min(len(s) - 1, int(round((len(s) - 1) * p))))
    return round(s[k], 2)


def _is_missing(value):
    return value is None or (isinstance(value, str) and value.strip() == "")


def duplicate_stats(values):
    """Per-call duplicate count plus missing-id count for one call's ids.

    duplicates = valid ids - unique valid ids. Missing (None/absent/empty)
    ids are excluded from the duplicate count and reported separately.
    """
    valid = [str(v) for v in values if not _is_missing(v)]
    missing = len(values) - len(valid)
    return len(valid) - len(set(valid)), missing


def extract_field(item, field):
    if isinstance(item, Mapping):
        return item.get(field)
    return getattr(item, field, None)


def card_ids(cards):
    """Card identifiers for duplicate counting: the memory_id field only."""
    return [extract_field(card, CARD_ID_FIELD) for card in cards]


def episode_ids(episodes):
    raw = []
    for ep in episodes:
        value = extract_field(ep, "episode_id")
        if value is None:
            value = extract_field(ep, "id")
        raw.append(value)
    return raw


def episode_lookup_ids(episodes):
    """Logical ids accepted by get_episodes_by_ids.

    The adapter resolves a bare id as a ``fact_id`` and a ``pi_event:`` id as a
    timeline ``event_id``; search display ids (``pi_fact:``/``pi_timeline:``)
    are not lookup keys.
    """
    raw = []
    for ep in episodes:
        payload = extract_field(ep, "payload") or {}
        if not isinstance(payload, Mapping):
            continue
        fact_id, event_id = payload.get("fact_id"), payload.get("event_id")
        if not _is_missing(fact_id):
            raw.append(str(fact_id))
        elif not _is_missing(event_id):
            raw.append("pi_event:" + str(event_id))
    return raw


def row_project(row):
    """Project column from a PG row: Mapping rows by name, tuples by index."""
    if isinstance(row, Mapping):
        return row["project"]
    return row[0]


def select_projects(inventory_projects, registered_rows, with_cards_rows,
                    max_projects=MAX_PROJECTS):
    registered = {row_project(r) for r in registered_rows}
    with_cards = {row_project(r) for r in with_cards_rows}
    return [p for p in inventory_projects
            if p in registered and p in with_cards][:max_projects]


def apply_readonly(cur):
    cur.execute("BEGIN READ ONLY")
    cur.execute(f"SET LOCAL statement_timeout = '{STMT_TIMEOUT}'")


@contextmanager
def readonly_scope(pg):
    """Yield a connection from pg._scope() forced read-only (5s timeout).

    Any failure while applying BEGIN READ ONLY / statement_timeout
    propagates and aborts the caller; it is never swallowed.
    """
    with pg._scope() as db:
        with db.cursor() as cur:
            apply_readonly(cur)
        yield db


def install_readonly_scope(pg, fatal=None):
    """Force every scope opened through this PgVectorStore instance read-only.

    The store/adapter open their own _scope() connections internally; wrapping
    the instance attribute from inside this probe makes BEGIN READ ONLY +
    statement_timeout apply to those connections too, without changing any
    Store implementation. A failure is recorded in ``fatal`` (probe-owned
    state) and re-raised; callers must re-raise it outside their API error
    handlers via :func:`raise_setup_failure`.
    """
    orig_scope = pg._scope

    @contextmanager
    def scoped(*args, **kwargs):
        with orig_scope(*args, **kwargs) as db:
            with db.cursor() as cur:
                try:
                    apply_readonly(cur)
                except Exception as exc:
                    if fatal is not None:
                        fatal.append(exc)
                    raise
            yield db

    pg._scope = scoped
    return pg


def raise_setup_failure(fatal):
    """Abort the probe when a read-only setup failure was recorded.

    The adapter/store may convert an internal setup failure into an ordinary
    error result instead of raising it, so this is checked after every API
    call, not only inside ``except`` blocks. Never returns when ``fatal`` is
    non-empty.
    """
    if fatal:
        raise RuntimeError("read-only setup failed") from fatal[0]


def summarize_probes(probes):
    by_api = {}
    for api in APIS:
        rows = [p for p in probes if p["api"] == api]
        if not rows:
            continue
        lat = [r["latency_ms"] for r in rows]
        duplicates = sum(r["duplicates"] for r in rows)
        missing = sum(r.get("missing_id_entries", 0) for r in rows)
        by_api[api] = {
            "calls": len(rows),
            "success_rate": round(sum(r["status"] in ("ok", "available") for r in rows) / len(rows), 3),
            "returned_total": sum(r["returned"] for r in rows),
            "duplicate_entries": duplicates,
            "missing_id_entries": missing,
            # Missing identifiers mean the duplicate metric cannot be judged
            # healthy for this API, even when duplicates == 0.
            "duplicates_ok": missing == 0 and duplicates == 0,
            "duplicate_status": (
                "missing_ids" if missing else
                "duplicates_found" if duplicates else "ok"
            ),
            "p50_ms": pct(lat, 0.5), "p95_ms": pct(lat, 0.95),
            "error_classes": dict(Counter(r["error"] for r in rows if r["error"])),
            "status_counts": dict(Counter(r["status"] for r in rows)),
        }
    return by_api


def write_result(dest, payload):
    """Write the result JSON with private permissions before any content."""
    fd = os.open(dest, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        # Tighten a pre-existing file before a single byte is written.
        os.fchmod(fd, 0o600)
    except BaseException:
        os.close(fd)
        raise
    with os.fdopen(fd, "w") as f:
        json.dump(payload, f, ensure_ascii=True, separators=(",", ":"))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.parse_args(argv)

    cfg = probe_config()
    sys.path.insert(0, cfg["lib"])
    for dep in reversed([d for d in cfg["deps"].split(os.pathsep) if d]):
        sys.path.insert(0, dep)

    # Imported lazily so --help / unit tests work without the container libs.
    from agent_knowledge.llm_brain_core.pi_compact.adapter import PiNeo4jGraphMemoryAdapter
    from agent_knowledge.llm_brain_core.pi_compact.neo4j_store import PiNeo4jStore
    from agent_knowledge.postgres_store.pgvector_store import PgVectorStore

    payload = json.load(open(cfg["payload"]))
    dsn, neo_uri, neo_user, neo_pw = (payload["dsn"], payload["neo_uri"],
                                      payload["neo_user"], payload["neo_pw"])
    inventory = json.load(open(cfg["inventory"]))["projects"]

    pg = PgVectorStore(dsn=dsn)
    # Every PG connection used from here on (direct or via store/adapter)
    # is forced BEGIN READ ONLY with a 5s statement timeout; a setup failure
    # is recorded and re-raised outside the API error handlers below.
    setup_failures = []
    install_readonly_scope(pg, setup_failures)
    # Bounded read-only session on PostgreSQL.
    with pg._scope() as db:
        with db.cursor() as cur:
            cur.execute("SELECT 1")
            cur.fetchone()
    # Registered projects that also have cards (bound to inventory scope).
    with pg._scope() as db:
        with db.cursor() as cur:
            cur.execute("SELECT project FROM pi_project_version_registry WHERE transition_state='stable'")
            registered_rows = cur.fetchall()
            cur.execute("SELECT DISTINCT project FROM memory_cards")
            with_cards_rows = cur.fetchall()
    selected = select_projects(inventory, registered_rows, with_cards_rows)

    graph = PiNeo4jStore(uri=neo_uri, user=neo_user, password=neo_pw,
                         read_allowlist=selected)
    adapter = PiNeo4jGraphMemoryAdapter(graph, pg, read_allowlist=selected)

    probes = []
    for project in selected:
        sessions = inventory[project][:SAMPLE_N]
        for sid in sessions:
            # search_context
            t0 = time.monotonic()
            try:
                res = adapter.search_context(
                    brain_id=project, query=FIXED_QUERY, limit=LIMIT,
                    session_id_hash=sid,
                )
                status = str(getattr(res, "status", "unknown"))
                eps = list(getattr(res, "episodes", ()) or ())
                n = len(eps)
                ids = episode_ids(eps)
                dup, missing = duplicate_stats(ids)
                lookup_ids = episode_lookup_ids(eps)
                err = ""
            except Exception as exc:
                status, n, dup, missing, ids, err = "exception", 0, 0, 0, [], type(exc).__name__
                lookup_ids = []
            raise_setup_failure(setup_failures)
            probes.append({"api": "search_context", "project": project, "status": status,
                           "returned": n, "duplicates": dup,
                           "missing_id_entries": missing,
                           "latency_ms": round((time.monotonic() - t0) * 1000, 2), "error": err})
            # get_episodes_by_ids on lookup keys from the episodes above (bounded)
            if lookup_ids:
                t0 = time.monotonic()
                try:
                    got = adapter.get_episodes_by_ids(lookup_ids[:LIMIT], brain_id=project)
                    gstatus, gn = "ok", len(got)
                    gerr = ""
                except Exception as exc:
                    gstatus, gn, gerr = "exception", 0, type(exc).__name__
                raise_setup_failure(setup_failures)
                probes.append({"api": "get_episodes_by_ids", "project": project, "status": gstatus,
                               "returned": gn, "duplicates": 0, "missing_id_entries": 0,
                               "latency_ms": round((time.monotonic() - t0) * 1000, 2), "error": gerr})
            # store list_context_cards
            t0 = time.monotonic()
            try:
                cards = pg.list_context_cards(project=project, query=FIXED_QUERY, limit=LIMIT)
                cstatus, cn = "ok", len(cards)
                cdup, cmissing = duplicate_stats(card_ids(cards))
                cerr = ""
            except Exception as exc:
                cstatus, cn, cdup, cmissing, cerr = "exception", 0, 0, 0, type(exc).__name__
            raise_setup_failure(setup_failures)
            probes.append({"api": "list_context_cards", "project": project, "status": cstatus,
                           "returned": cn, "duplicates": cdup,
                           "missing_id_entries": cmissing,
                           "latency_ms": round((time.monotonic() - t0) * 1000, 2), "error": cerr})

    by_api = summarize_probes(probes)
    out = {
        "kind": "query-quality-baseline-readonly",
        "probe_version": PROBE_VERSION,
        "card_id_field": CARD_ID_FIELD,
        "limit": LIMIT,
        "built_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "verdict": "baseline/trend_only_not_final",
        "read_only": True, "statement_timeout": STMT_TIMEOUT,
        "fixed_query": FIXED_QUERY, "sample_n": SAMPLE_N, "max_projects": MAX_PROJECTS,
        "projects_sampled": len(selected),
        "pg_rows": {"memory_cards": None, "session_chunks": None, "registry": None},
        "by_api": by_api,
    }
    write_result(cfg["result"], out)
    for api, v in by_api.items():
        print(f"{api} calls={v['calls']} success={v['success_rate']} returned={v['returned_total']} dup={v['duplicate_entries']} missing_id_entries={v['missing_id_entries']} duplicates_ok={v['duplicates_ok']} p50={v['p50_ms']} p95={v['p95_ms']} errors={len(v['error_classes'])}")
    print("projects_sampled", len(selected))


if __name__ == "__main__":
    main()
