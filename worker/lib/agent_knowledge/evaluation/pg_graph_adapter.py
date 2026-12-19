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
before binding this lane. The opt-in ``auto`` value resolves, per query
project, the version_key covering the most scoped nodes — needed when a
project's graph rows are fragmented across several projection versions and a
single pinned key would miss them. Keyword matching uses ``ILIKE`` over
``label`` and ``props::text`` and therefore needs no expression index.

Every ``search`` call feeds :class:`PgGraphLaneDiagnostics`, an
aggregate-only accumulator (counts and score distributions — no node ids,
props text, or version_key values survive) exposed via ``diagnostics()``.
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping, Sequence
from typing import Any

from ..llm_brain_core.context_builder import project_from_brain_id
from ..postgres_store.pg_graph_store import PgGraphStore
from .core import PG_GRAPH_HIT_SOURCE, EvaluationError

DEFAULT_PG_GRAPH_VERSION_KEY = ""
AUTO_PG_GRAPH_VERSION_KEY = "auto"
PG_GRAPH_VERSION_KEY_ENV = "NEURON_LBRAIN_PG_GRAPH_VERSION_KEY"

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


def _lane_stats(values: Sequence[float]) -> dict[str, Any]:
    """count/mean/p50/max over per-query numbers; ``None`` when empty."""
    if not values:
        return {"count": 0, "mean": None, "p50": None, "max": None}
    ordered = sorted(values)
    count = len(ordered)
    mid = ordered[count // 2] if count % 2 else (ordered[count // 2 - 1] + ordered[count // 2]) / 2
    return {
        "count": count,
        "mean": round(sum(ordered) / count, 6),
        "p50": round(mid, 6),
        "max": round(ordered[-1], 6),
    }


class PgGraphLaneDiagnostics:
    """Aggregate-only per-search counters for the pg graph lane.

    Records counts and score distributions per ``search`` call — enough to
    tell apart an empty scope, a version_key mismatch, a term-matching miss,
    and a top-k truncation. No node ids, props text, version_key values, or
    query text is retained.
    """

    def __init__(self) -> None:
        self._queries = 0
        self._candidates: list[float] = []
        self._scored_positive: list[float] = []
        self._scores: list[float] = []
        self._scope_nodes: list[float] = []
        self._scope_nodes_any_version: list[float] = []
        self._scope_version_keys: list[float] = []
        self._pre_top_k: list[float] = []
        self._neighbor_added: list[float] = []
        self._hits: list[float] = []
        self._empty_scope_queries = 0
        self._zero_candidate_queries = 0
        self._pinned = 0
        self._auto_resolved = 0
        self._auto_unresolved = 0

    def record(
        self,
        *,
        candidates: int,
        scored_positive: int,
        scores: Sequence[float],
        scope_nodes: int,
        scope_nodes_any_version: int,
        scope_version_keys: int,
        pre_top_k: int,
        neighbor_added: int,
        hits: int,
        version_key_mode: str,
    ) -> None:
        self._queries += 1
        self._candidates.append(float(candidates))
        self._scored_positive.append(float(scored_positive))
        self._scores.extend(float(score) for score in scores)
        self._scope_nodes.append(float(scope_nodes))
        self._scope_nodes_any_version.append(float(scope_nodes_any_version))
        self._scope_version_keys.append(float(scope_version_keys))
        self._pre_top_k.append(float(pre_top_k))
        self._neighbor_added.append(float(neighbor_added))
        self._hits.append(float(hits))
        if scope_nodes == 0:
            self._empty_scope_queries += 1
        if candidates == 0:
            self._zero_candidate_queries += 1
        if version_key_mode == "pinned":
            self._pinned += 1
        elif version_key_mode == "auto_resolved":
            self._auto_resolved += 1
        else:
            self._auto_unresolved += 1

    def aggregate(self) -> dict[str, Any]:
        """Reduce records to allowlisted aggregate fields."""
        return {
            "queries_evaluated": self._queries,
            "candidates": _lane_stats(self._candidates),
            "scored_positive": _lane_stats(self._scored_positive),
            "score": _score_stats(self._scores),
            "scope_nodes": _lane_stats(self._scope_nodes),
            "scope_nodes_any_version": _lane_stats(self._scope_nodes_any_version),
            "scope_version_keys": _lane_stats(self._scope_version_keys),
            "empty_scope_queries": self._empty_scope_queries,
            "zero_candidate_queries": self._zero_candidate_queries,
            "pre_top_k": _lane_stats(self._pre_top_k),
            "neighbor_added": _lane_stats(self._neighbor_added),
            "hits": _lane_stats(self._hits),
            "version_key_resolution": {
                "pinned": self._pinned,
                "auto_resolved": self._auto_resolved,
                "auto_unresolved": self._auto_unresolved,
            },
        }


def _score_stats(values: Sequence[float]) -> dict[str, Any]:
    """count/min/p50/max over per-candidate match scores."""
    if not values:
        return {"count": 0, "min": None, "p50": None, "max": None}
    ordered = sorted(values)
    count = len(ordered)
    mid = ordered[count // 2] if count % 2 else (ordered[count // 2 - 1] + ordered[count // 2]) / 2
    return {
        "count": count,
        "min": round(ordered[0], 6),
        "p50": round(mid, 6),
        "max": round(ordered[-1], 6),
    }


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
        self._diagnostics = PgGraphLaneDiagnostics()
        self._resolved_version_keys: dict[str, str | None] = {}

    def diagnostics(self) -> dict[str, Any]:
        """Aggregate-only counters collected by this adapter's searches."""
        return self._diagnostics.aggregate()

    def _resolve_version_key(
        self,
        project: str,
        version_counts: Mapping[str, int],
    ) -> tuple[str | None, str]:
        """Effective ``(version_key, mode)`` for one query scope.

        ``pinned`` returns the configured key unchanged. ``auto`` picks the
        version_key covering the most nodes in this project (ties break on
        the key itself for determinism) or ``None`` when the scope is empty;
        the choice is cached per project so a run stays deterministic.
        """
        if self._version_key != AUTO_PG_GRAPH_VERSION_KEY:
            return self._version_key, "pinned"
        if project not in self._resolved_version_keys:
            resolved = None
            if version_counts:
                resolved = sorted(
                    version_counts.items(), key=lambda item: (-item[1], item[0])
                )[0][0]
            self._resolved_version_keys[project] = resolved
        resolved = self._resolved_version_keys[project]
        return resolved, "auto_resolved" if resolved is not None else "auto_unresolved"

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
                version_counts = self._store.count_nodes_by_version_key(
                    project=project, conn=conn
                )
                version_key, version_key_mode = self._resolve_version_key(
                    project, version_counts
                )
                scope_nodes_any = sum(version_counts.values())
                if version_key is None:
                    self._diagnostics.record(
                        candidates=0,
                        scored_positive=0,
                        scores=(),
                        scope_nodes=0,
                        scope_nodes_any_version=scope_nodes_any,
                        scope_version_keys=len(version_counts),
                        pre_top_k=0,
                        neighbor_added=0,
                        hits=0,
                        version_key_mode=version_key_mode,
                    )
                    return []
                rows = self._store.search_nodes(
                    terms,
                    project=project,
                    version_key=version_key,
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
                neighbor_added = 0
                for node_id, value, _label in scored[:limit]:
                    neighborhood = self._store.neighbors(
                        node_id,
                        project=project,
                        version_key=version_key,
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
                            if current is None:
                                neighbor_added += 1

                ordered = sorted(
                    ranked.items(), key=lambda item: (-item[1][0], item[0])
                )[:limit]
                self._diagnostics.record(
                    candidates=len(rows),
                    scored_positive=len(scored),
                    scores=[value for _id, value, _label in scored],
                    scope_nodes=version_counts.get(version_key, 0),
                    scope_nodes_any_version=scope_nodes_any,
                    scope_version_keys=len(version_counts),
                    pre_top_k=len(ranked),
                    neighbor_added=neighbor_added,
                    hits=len(ordered),
                    version_key_mode=version_key_mode,
                )
        except EvaluationError:
            raise
        except Exception as exc:
            # No store error, query, project or version_key reaches the report.
            raise EvaluationError("pg graph lane search failed") from exc

        return [
            {
                "memory_id": f"pggraph:{node_id}",
                "score": round(value, 6),
                "source": PG_GRAPH_HIT_SOURCE,
                "summary": _safe_summary(label),
            }
            for node_id, (value, label) in ordered
        ]
