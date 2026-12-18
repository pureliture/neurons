"""Read-only bridge from an A/B text query to scoped ``graph_nodes`` hits.

The runtime graph protocol (:mod:`agent_knowledge.llm_brain_core.graph`) is
``search_context`` / ``get_episodes_by_ids`` / ``upsert_episode`` on episode
objects. The A/B harness consumes a different, smaller read contract:
``(query, brain_id, limit_k) -> ordered hit mappings`` (``SearchFn``). This
adapter implements that harness contract directly for the PG graph tables,
so no episode/props body is turned into a hit.

``version_key`` is an explicit constructor input. Its default is the empty
string, a fail-closed sentinel that matches no operational row (those require
``sha256:<64hex>``); the CLI requires ``NEURON_LBRAIN_PG_GRAPH_VERSION_KEY``
before binding this lane. Keyword matching uses ``ILIKE`` over ``label`` and
``props::text`` and therefore needs no expression index.
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping, Sequence
from typing import Any

from ..llm_brain_core.context_builder import project_from_brain_id
from ..postgres_store.pg_graph_store import PgGraphStore
from .core import EvaluationError

DEFAULT_PG_GRAPH_VERSION_KEY = ""
PG_GRAPH_VERSION_KEY_ENV = "NEURON_LBRAIN_PG_GRAPH_VERSION_KEY"
PG_GRAPH_HIT_SOURCE = "pg_graph"

_MAX_QUERY_TERMS = 8
_MAX_LIMIT_K = 50
_NEIGHBOR_SCORE_FACTOR = 0.5
_TERM_RE = re.compile(r"[^\W_]+", re.UNICODE)

# Only known graph labels may appear in the in-memory judge text.
_SAFE_LABELS = frozenset(
    {
        "OntologyEpisode",
        "PiEntity",
        "PiEvent",
        "PiFact",
        "PiOperation",
        "PiSession",
        "ProjectionEntity",
        "ProjectionSourceEvent",
        "ProjectionSourceRef",
        "PiSupport",
    }
)

HIT_FIELDS = ("memory_id", "score", "source", "summary")


def _query_terms(query: str) -> list[str]:
    seen: set[str] = set()
    terms: list[str] = []
    for raw in _TERM_RE.findall(str(query or "").lower()):
        if raw not in seen:
            seen.add(raw)
            terms.append(raw)
        if len(terms) == _MAX_QUERY_TERMS:
            break
    return terms


def _node_text(row: Mapping[str, Any]) -> str:
    props = row.get("props")
    if isinstance(props, Mapping):
        props_text = json.dumps(props, ensure_ascii=False, sort_keys=True)
    else:
        props_text = str(props or "")
    return f"{row.get('label') or ''} {props_text}".lower()


def _score(row: Mapping[str, Any], terms: Sequence[str]) -> float:
    text = _node_text(row)
    return sum(1 for term in terms if term in text) / len(terms)


def _safe_summary(label: Any) -> str:
    chosen = str(label or "")
    return f"pg graph node: {chosen if chosen in _SAFE_LABELS else 'node'}"


class PgGraphSearchAdapter:
    """Harness-shaped search over one ``(project, version_key)`` graph scope."""

    def __init__(
        self,
        store: PgGraphStore,
        *,
        version_key: str = DEFAULT_PG_GRAPH_VERSION_KEY,
    ) -> None:
        self._store = store
        self._version_key = str(version_key or "")

    def search(
        self,
        query: str,
        brain_id: str,
        limit_k: int,
    ) -> list[Mapping[str, Any]]:
        """Return at most ``limit_k`` hits ordered by score then node_id."""

        project = project_from_brain_id(brain_id)
        if not project.strip():
            raise EvaluationError("pg graph lane requires a non-empty project")
        if not self._version_key:
            raise EvaluationError("pg graph lane requires an explicit version_key")

        limit = max(1, min(int(limit_k), _MAX_LIMIT_K))
        terms = _query_terms(query)
        if not terms:
            return []

        try:
            with self._store.transaction() as conn:
                rows = self._store.search_nodes(
                    terms,
                    project=project,
                    version_key=self._version_key,
                    limit=max(limit * 4, 50),
                    conn=conn,
                )
                scored: list[tuple[str, float, str]] = []
                for row in rows:
                    if not isinstance(row, Mapping):
                        continue
                    node_id = str(row.get("node_id") or "")
                    if not node_id:
                        continue
                    value = _score(row, terms)
                    if value > 0:
                        scored.append((node_id, value, str(row.get("label") or "")))
                scored.sort(key=lambda item: (-item[1], item[0]))

                ranked: dict[str, tuple[float, str]] = {
                    node_id: (value, label)
                    for node_id, value, label in scored[:limit]
                }
                for node_id, value, _label in scored[:limit]:
                    neighborhood = self._store.neighbors(
                        node_id,
                        project=project,
                        version_key=self._version_key,
                        direction="both",
                        conn=conn,
                    )
                    neighbor_value = value * _NEIGHBOR_SCORE_FACTOR
                    for neighbor in neighborhood.get("nodes", ()):
                        neighbor_id = str(neighbor.get("node_id") or "")
                        if not neighbor_id:
                            continue
                        current = ranked.get(neighbor_id)
                        if current is None or neighbor_value > current[0]:
                            ranked[neighbor_id] = (
                                neighbor_value,
                                str(neighbor.get("label") or ""),
                            )
        except EvaluationError:
            raise
        except Exception as exc:
            # No store error, query, project or version_key reaches the report.
            raise EvaluationError("pg graph lane search failed") from exc

        ordered = sorted(ranked.items(), key=lambda item: (-item[1][0], item[0]))[:limit]
        return [
            {
                "memory_id": f"pggraph:{node_id}",
                "score": round(value, 6),
                "source": PG_GRAPH_HIT_SOURCE,
                "summary": _safe_summary(label),
            }
            for node_id, (value, label) in ordered
        ]
