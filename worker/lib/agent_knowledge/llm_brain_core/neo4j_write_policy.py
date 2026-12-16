"""Runtime policy for direct Neo4j writes.

PG-backed graph runs must not touch Neo4j directly. Read paths are unaffected.
"""

from __future__ import annotations

from collections.abc import Mapping
import os

_GRAPH_STORE_ENV = "LLM_BRAIN_GRAPH_STORE"
_WRITES_ENV = "LLM_BRAIN_NEO4J_WRITES_ENABLED"
_TRUTHY = frozenset({"1", "true", "yes", "on"})
_DISABLED = "neo4j writes disabled"


def _allows(environ: Mapping[str, str]) -> bool:
    if environ.get(_GRAPH_STORE_ENV, "").strip().lower() not in ("", "neo4j"):
        return False
    return environ.get(_WRITES_ENV, "true").strip().lower() in _TRUTHY


def require_neo4j_writes_enabled(environ: Mapping[str, str] | None = None) -> None:
    """Refuse direct Neo4j writes unless every checked environment allows them."""
    if not _allows(os.environ) or (environ is not None and not _allows(environ)):
        raise RuntimeError(_DISABLED)
