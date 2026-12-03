"""Read-only Neo4j PiFact smoke for the semantic graph.

Queries promoted PiFact candidates for a real project (default:
``pi-lease-verify``). It never writes, never prints fact text, and only emits
counts and opaque fact ids.

Required env (values never printed):
  NEO4J_URI, NEO4J_USER, NEO4J_PASSWORD
"""

from __future__ import annotations

import argparse
import json
import os
from typing import Any

_REQUIRED_ENV = ("NEO4J_URI", "NEO4J_USER", "NEO4J_PASSWORD")


def _blocked(missing: list[str]) -> dict[str, Any]:
    return {
        "status": "blocked",
        "reason": "neo4j_readonly_credentials_missing",
        "missing_env": missing,
        "secret_values_printed": False,
        "writes": False,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", default="pi-lease-verify")
    parser.add_argument("--query", default="lease")
    parser.add_argument("--limit", type=int, default=3)
    args = parser.parse_args(argv)

    missing = [name for name in _REQUIRED_ENV if not os.environ.get(name)]
    if missing:
        print(json.dumps(_blocked(missing), indent=2))
        return 2

    try:
        from neo4j import GraphDatabase

        from agent_knowledge.llm_brain_core.pi_compact.neo4j_store import PiNeo4jStore

        driver = GraphDatabase.driver(
            os.environ["NEO4J_URI"],
            auth=(os.environ["NEO4J_USER"], os.environ["NEO4J_PASSWORD"]),
            notifications_min_severity="OFF",
        )
        store = PiNeo4jStore(driver=driver)
        try:
            facts = store.query_fact_candidates(
                args.project,
                args.query,
                limit=max(1, min(int(args.limit), 20)),
            )
        finally:
            driver.close()
    except Exception as exc:
        print(
            json.dumps(
                {
                    "status": "error",
                    "writes": False,
                    "secret_values_printed": False,
                    "error_type": type(exc).__name__,
                },
                indent=2,
            )
        )
        return 1

    print(
        json.dumps(
            {
                "status": "ok",
                "writes": False,
                "secret_values_printed": False,
                "project": args.project,
                "query": args.query,
                "facts": len(facts),
                "fact_ids": [fact.fact_id for fact in facts],
                "evidence_refs": [len(fact.evidence_refs) for fact in facts],
            },
            indent=2,
        )
    )
    return 0 if facts else 1


if __name__ == "__main__":
    raise SystemExit(main())
