"""Read-only CouchDB -> Pi feed/query smoke for the semantic graph.

This runner is intentionally NOT part of CI. It performs GET/POST ``_find``
reads only against CouchDB, builds feed snapshots/timelines for five eligible
sessions, and drives the in-memory Pi timeline read lane. It never writes to
CouchDB, PostgreSQL, or Neo4j and never prints credentials or source text.

Required environment (share names, not values, with Atlas):
  COUCHDB_URL, COUCHDB_DB, COUCHDB_USER, COUCHDB_PASSWORD

Run with an implementation branch:
  PI_SEMANTIC_LIVE=1 PYTHONPATH=/path/to/impl/worker/lib \
    python tests/pi_semantic_live_couchdb_smoke.py --project neurons --limit 5

Without the environment names the script exits with a blocked JSON report.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from collections import Counter
from typing import Any

_REQUIRED_ENV = ("COUCHDB_URL", "COUCHDB_DB", "COUCHDB_USER", "COUCHDB_PASSWORD")


def _blocked(missing: list[str]) -> dict[str, Any]:
    return {
        "status": "blocked",
        "reason": "couchdb_readonly_credentials_missing",
        "missing_env": missing,
        "secret_values_printed": False,
        "writes": False,
    }


class _LimitedSessionStore:
    """Expose only a bounded candidate set to the feed selector."""

    def __init__(self, store: Any, documents: list[dict[str, Any]]) -> None:
        self._store = store
        self._documents = tuple(documents)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._store, name)

    def iter_by_type(self, doc_type: str, **kwargs: Any):
        from agent_knowledge.couchdb_source.document_model import SourceDocType

        if doc_type == SourceDocType.TRANSCRIPT_SESSION:
            return iter(self._documents)
        return self._store.iter_by_type(doc_type, **kwargs)


def _timeline_store(events: list[Any]) -> Any:
    class _Store:
        def query_fact_candidates(self, project: str, query: str, **_: Any):
            return ()

        def query_event_candidates(
            self,
            project: str,
            query: str,
            *,
            limit: int = 10,
            roles=(),
            session_id_hash: str = "",
        ):
            bounded = max(0, int(limit))
            selected = [
                event
                for event in events
                if event.project == project
                and (not roles or event.role in roles)
                and (
                    not session_id_hash
                    or event.session_id_hash == session_id_hash
                )
            ]
            return tuple(selected[:bounded])

    return _Store()


class _ResolverStore:
    def graph_projection_health(self, project: str, *, as_of=None, steward_only=False):
        return {"unprojected": False, "projection_lag_ms": None}

    def list_authorized_cards(self, **kwargs):
        return []

    def list_approved_memory_cards(self, **kwargs):
        return []

    def get_memory_card(self, card_id):
        return None


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", default="neurons")
    parser.add_argument("--query", default="lease")
    parser.add_argument("--limit", type=int, default=5)
    args = parser.parse_args(argv)

    if os.environ.get("PI_SEMANTIC_LIVE") != "1":
        print(json.dumps(_blocked(_REQUIRED_ENV), indent=2))
        return 2
    missing = [name for name in _REQUIRED_ENV if not os.environ.get(name)]
    if missing:
        print(json.dumps(_blocked(missing), indent=2))
        return 2

    try:
        from agent_knowledge.couchdb_source.couchdb_http_store import (
            DEFAULT_COUCHDB_DB,
            CouchDBHttpSourceStore,
            basic_auth_header,
        )
        from agent_knowledge.couchdb_source.document_model import SourceDocType
        from agent_knowledge.llm_brain_core.pi_compact import couchdb_feed, timeline
        from agent_knowledge.llm_brain_core.pi_compact.adapter import (
            PiNeo4jGraphMemoryAdapter,
        )
        from agent_knowledge.llm_brain_core.graph_first_resolver import GraphFirstResolver
    except Exception as exc:  # environment/import failure, no secret output
        print(json.dumps({"status": "blocked", "reason": f"import:{type(exc).__name__}"}, indent=2))
        return 2

    store = CouchDBHttpSourceStore(
        base_url=os.environ["COUCHDB_URL"],
        db=os.environ.get("COUCHDB_DB", DEFAULT_COUCHDB_DB),
        auth_header=basic_auth_header(
            user=os.environ["COUCHDB_USER"],
            password=os.environ["COUCHDB_PASSWORD"],
        ),
    )
    try:
        descriptors = store.find_by_type(
            SourceDocType.TRANSCRIPT_SESSION,
            fields=["_id", "project", "session_id_hash", "source_status"],
            limit=200,
        )
        candidate_ids = [
            str(document.get("_id") or "")
            for document in descriptors
            if str(document.get("project") or "") == args.project
            and str(document.get("session_id_hash") or "")
        ][: max(100, min(int(args.limit), 5) * 20)]
        fetched = store.get_many(candidate_ids, page_size=50)
        bounded = [document for document in fetched.values() if isinstance(document, dict)]
        selection = couchdb_feed.iter_eligible_session_candidates(
            _LimitedSessionStore(store, bounded),
            project=args.project,
            limit=max(1, min(int(args.limit), 5)),
        )
        timelines = []
        for candidate in selection.candidates:
            snapshot = couchdb_feed.build_source_snapshot(candidate)
            timelines.append(timeline.build_session_timeline(candidate, snapshot))
        events = [event for session_timeline in timelines for event in session_timeline.events]
        adapter = PiNeo4jGraphMemoryAdapter(store=_timeline_store(events), pg=object())
        resolver = GraphFirstResolver(_ResolverStore(), adapter)
        result = resolver.resolve(project=args.project, query=args.query, limit=20)
        items = result.get("items") or []
        report = {
            "status": "ok",
            "writes": False,
            "secret_values_printed": False,
            "sessions_selected": len(selection.candidates),
            "sessions_scanned": selection.scanned_sessions,
            "exclusions": [
                {"reason_code": reason, "count": count}
                for reason, count in sorted(
                    Counter(exclusion.reason_code for exclusion in selection.exclusions).items()
                )
            ],
            "timelines": len(timelines),
            "events": len(events),
            "roles": {
                role: sum(1 for event in events if event.role == role)
                for role in ("prompt", "work", "response")
            },
            "gaps": sorted({gap for session_timeline in timelines for gap in session_timeline.gaps}),
            "query_items": len(items),
            "query_roles": sorted(
                {
                    str((item.get("typed_payload") or {}).get("role") or "")
                    for item in items
                }
            ),
            "source_doc_type": SourceDocType.TRANSCRIPT_SESSION,
        }
    except Exception as exc:
        report = {
            "status": "error",
            "writes": False,
            "secret_values_printed": False,
            "error_type": type(exc).__name__,
        }
        print(json.dumps(report, indent=2))
        return 1
    print(json.dumps(report, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
