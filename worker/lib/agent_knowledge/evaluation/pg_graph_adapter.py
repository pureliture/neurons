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
``NEURON_LBRAIN_PG_GRAPH_MATCH_MODE=embedding`` is an explicit opt-in that
ranks bounded scoped semantic labels through transient pgvector arguments;
the default remains keyword matching and no embedding endpoint is consulted.

Every ``search`` call feeds :class:`PgGraphLaneDiagnostics`, an
aggregate-only accumulator (counts and score distributions — no node ids,
props text, or version_key values survive) exposed via ``diagnostics()``.
"""

from __future__ import annotations

import json
import math
import re
from collections import OrderedDict
from collections.abc import Callable, Mapping, Sequence
from typing import Any

from ..llm_brain_core.context_builder import project_from_brain_id
from ..postgres_store.pg_graph_store import PgGraphStore
from ..rag_ingress.pg_embedding_privacy import assert_pg_embedding_egress_safe
from .core import PG_GRAPH_HIT_SOURCE, EvaluationError

DEFAULT_PG_GRAPH_VERSION_KEY = ""
AUTO_PG_GRAPH_VERSION_KEY = "auto"
PG_GRAPH_VERSION_KEY_ENV = "NEURON_LBRAIN_PG_GRAPH_VERSION_KEY"
PG_GRAPH_MATCH_MODE_ENV = "NEURON_LBRAIN_PG_GRAPH_MATCH_MODE"
PG_GRAPH_MIN_SCORE_ENV = "NEURON_LBRAIN_PG_GRAPH_MIN_SCORE"

_MAX_QUERY_TERMS = 8
_MAX_LIMIT_K = 50
_NEIGHBOR_SCORE_FACTOR = 0.5
_EMBEDDING_CANDIDATE_LIMIT = 512
_EMBEDDING_CACHE_LIMIT = 2048
_EMBEDDING_TEXT_LIMIT = 2000
_EMBEDDING_FIELDS = {"PiEntity": ("name", "summary"), "PiFact": ("fact_text", "predicate")}
_EMBEDDING_IDENTIFIER_RE = re.compile(r"(?:sha256:)?\b[0-9a-f]{64}\b", re.IGNORECASE)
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


def _embedding_text(row: Mapping[str, Any]) -> str:
    """허용된 semantic props만 연결하고 식별자 모양 문자열은 제거한다."""
    props = row.get("props")
    if isinstance(props, str):
        props = json.loads(props)
    if not isinstance(props, Mapping):
        return ""
    values = (props.get(key) for key in _EMBEDDING_FIELDS.get(row.get("label"), ()))
    return _EMBEDDING_IDENTIFIER_RE.sub(
        " ",
        "\n".join(
            value.strip() for value in values if isinstance(value, str) and value.strip()
        ),
    ).strip()


def _min_score_from_env(environ: Mapping[str, str]) -> float:
    """Parse the optional minimum score; invalid values are content-free errors."""
    raw = environ.get(PG_GRAPH_MIN_SCORE_ENV)
    if raw is None or not str(raw).strip():
        return 0.0
    try:
        value = float(str(raw).strip())
    except ValueError:
        raise EvaluationError(
            "pg graph min score must be a finite non-negative number"
        ) from None
    if not math.isfinite(value) or value < 0:
        raise EvaluationError("pg graph min score must be a finite non-negative number")
    return value


def build_pg_graph_search_adapter_from_env(
    store: PgGraphStore, *, version_key: str, environ: Mapping[str, str]
) -> PgGraphSearchAdapter:
    """env의 opt-in match mode에 따라 그래프 검색 adapter를 만든다."""
    min_score = _min_score_from_env(environ)
    mode = str(environ.get(PG_GRAPH_MATCH_MODE_ENV, "keyword")).strip()
    if mode == "keyword":
        return PgGraphSearchAdapter(store, version_key=version_key, min_score=min_score)
    if mode != "embedding":
        raise EvaluationError("pg graph match mode must be keyword or embedding")
    from ..rag_ingress.embedding_provider import build_openai_embedding_provider

    if not str(environ.get("LLM_BRAIN_EMBEDDING_BASE_URL") or "").strip():
        raise EvaluationError("pg graph embedding requires a configured embedding endpoint")
    try:
        provider = build_openai_embedding_provider(environ=environ)
    except Exception:
        raise EvaluationError("pg graph embedding requires a configured embedding endpoint") from None
    return PgGraphSearchAdapter(
        store, version_key=version_key, embed=provider.embed, min_score=min_score
    )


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
        embed: Callable[[str], Sequence[float]] | None = None,
        min_score: float = 0.0,
    ) -> None:
        if (
            isinstance(min_score, bool)
            or not isinstance(min_score, (int, float))
            or not math.isfinite(float(min_score))
            or float(min_score) < 0
        ):
            raise EvaluationError("pg graph min score must be a finite non-negative number")
        self._store = store
        self._version_key = str(version_key or "")
        self._embed = embed
        self._min_score = float(min_score)
        self._dropped_candidates: list[dict[str, Any]] = []
        self._embedding_cache: OrderedDict[str, tuple[float, ...]] = OrderedDict()
        self._truncated_embedding_queries = 0
        self._diagnostics = PgGraphLaneDiagnostics()
        self._resolved_version_keys: dict[str, str | None] = {}

    def consume_last_dropped_candidates(self) -> list[dict[str, Any]]:
        """Return and clear this adapter's last search's dropped candidates.

        In-memory only: entries carry ``memory_id``, ``score``,
        ``_graph_label`` and ``reason``; nothing here reaches ``diagnostics``
        or any report.
        """
        dropped = self._dropped_candidates
        self._dropped_candidates = []
        return dropped

    def diagnostics(self) -> dict[str, Any]:
        """Aggregate-only counters collected by this adapter's searches."""
        aggregate = self._diagnostics.aggregate()
        if self._embed is None:
            return aggregate
        return aggregate | {
            "match_mode": "embedding",
            "embedding_candidate_cap": _EMBEDDING_CANDIDATE_LIMIT,
            "embedding_candidate_truncated_queries": self._truncated_embedding_queries,
        }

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

    def _vector(self, text: str, *, cache: bool = False) -> tuple[float, ...]:
        """embedding vector를 정규화하고 semantic 입력만 bounded LRU에 보관한다."""
        assert self._embed is not None
        assert_pg_embedding_egress_safe(text)
        text = text[:_EMBEDDING_TEXT_LIMIT]
        if cache and text in self._embedding_cache:
            self._embedding_cache.move_to_end(text)
            return self._embedding_cache[text]
        values = tuple(float(value) for value in self._embed(text))
        length = math.hypot(*values)
        if not math.isfinite(length) or length <= 0:
            raise EvaluationError("pg graph embedding returned an invalid vector")
        normalized = tuple(value / length for value in values)
        if cache:
            self._embedding_cache[text] = normalized
            if len(self._embedding_cache) > _EMBEDDING_CACHE_LIMIT:
                self._embedding_cache.popitem(last=False)
        return normalized

    def _prepare_embeddings(
        self, query: str, rows: Sequence[Mapping[str, Any]]
    ) -> tuple[list[Mapping[str, Any]], tuple[float, ...], list[tuple[float, ...]]]:
        """DB 트랜잭션 밖에서 제한된 노드와 질의를 벡터화한다."""
        if len(rows) > _EMBEDDING_CANDIDATE_LIMIT:
            self._truncated_embedding_queries += 1
        candidates = [
            (row, _embedding_text(row))
            for row in rows[:_EMBEDDING_CANDIDATE_LIMIT]
            if row.get("node_id")
        ]
        candidates = [(row, text) for row, text in candidates if text]
        if not candidates:
            return [], (), []
        query_vector = self._vector(query.strip())
        vectors = [self._vector(text, cache=True) for _, text in candidates]
        if any(len(vector) != len(query_vector) for vector in vectors):
            raise EvaluationError("pg graph embedding dimensions do not match")
        return [row for row, _ in candidates], query_vector, vectors

    def _rank_embedding_matches(
        self,
        candidates: list[Mapping[str, Any]],
        query_vector: tuple[float, ...],
        vectors: list[tuple[float, ...]],
        *,
        limit: int,
        conn: Any,
    ) -> tuple[int, list[tuple[str, float, str]], list[dict[str, Any]]]:
        if not candidates:
            return 0, [], []
        nearest = self._store.rank_embeddings(query_vector, vectors, limit=limit, conn=conn)
        nearest_by_ordinal = {
            int(item["ordinal"]): float(item["score"]) for item in nearest
        }
        matches: list[tuple[str, float, str]] = []
        dropped: list[dict[str, Any]] = []
        for ordinal, (row, vector) in enumerate(
            zip(candidates, vectors, strict=True), start=1
        ):
            node_id = str(row["node_id"])
            label = str(row["label"] or "")
            nearest_score = nearest_by_ordinal.get(ordinal)
            if nearest_score is None:
                # Both vectors are normalized, so their dot product is the
                # cosine similarity: no additional SQL is needed to explain
                # a candidate the SQL limit (or the positivity filter) cut.
                dot = sum(
                    left * right
                    for left, right in zip(query_vector, vector, strict=True)
                )
                dropped.append(
                    {
                        "memory_id": f"pggraph:{node_id}",
                        "score": round(float(dot), 6),
                        "_graph_label": label,
                        "reason": (
                            "score_threshold"
                            if dot <= 0 or dot < self._min_score
                            else "top_k_cutoff"
                        ),
                    }
                )
                continue
            if nearest_score <= 0 or nearest_score < self._min_score:
                dropped.append(
                    {
                        "memory_id": f"pggraph:{node_id}",
                        "score": round(float(nearest_score), 6),
                        "_graph_label": label,
                        "reason": "score_threshold",
                    }
                )
                continue
            matches.append((node_id, min(1.0, nearest_score), label))
        return len(candidates), matches, dropped

    def search(
        self,
        query: str,
        brain_id: str,
        limit_k: int,
        *,
        include_relations: bool = False,
    ) -> list[Mapping[str, Any]]:
        """Return at most ``limit_k`` hits ordered by score then node_id."""

        self._dropped_candidates = []
        dropped: list[dict[str, Any]] = []
        project = project_from_brain_id(brain_id)
        if not project.strip():
            raise EvaluationError("pg graph lane requires a non-empty project")
        if not self._version_key:
            raise EvaluationError("pg graph lane requires an explicit version_key")

        limit = max(1, min(int(limit_k), _MAX_LIMIT_K))
        terms = _query_terms(query) if self._embed is None else []
        if not query.strip() or (self._embed is None and not terms):
            return []

        outgoing: dict[str, list[tuple[str, str]]] = {}
        try:
            embedded = None
            if self._embed is not None:
                with self._store.transaction() as conn:
                    version_counts = self._store.count_nodes_by_version_key(
                        project=project, conn=conn
                    )
                    version_key, version_key_mode = self._resolve_version_key(
                        project, version_counts
                    )
                    rows = (
                        self._store.embedding_nodes(
                            project=project,
                            version_key=version_key,
                            labels=sorted(_EMBEDDING_FIELDS),
                            limit=_EMBEDDING_CANDIDATE_LIMIT + 1,
                            conn=conn,
                        )
                        if version_key is not None
                        else []
                    )
                embedded = self._prepare_embeddings(query, rows)
            with self._store.transaction() as conn:
                if embedded is None:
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
                if embedded is not None:
                    candidates, scored, threshold_dropped = self._rank_embedding_matches(
                        *embedded,
                        limit=max(limit * 4, 50),
                        conn=conn,
                    )
                    dropped.extend(threshold_dropped)
                else:
                    rows = self._store.search_nodes(
                        terms,
                        project=project,
                        version_key=version_key,
                        limit=max(limit * 4, 50),
                        conn=conn,
                    )
                    candidates = len(rows)
                    scored = []
                    for row in rows:
                        if not isinstance(row, Mapping):
                            continue
                        node_id = str(row.get("node_id") or "")
                        if not node_id:
                            continue
                        value = _score(row, terms)
                        if value <= 0 or value < self._min_score:
                            dropped.append(
                                {
                                    "memory_id": f"pggraph:{node_id}",
                                    "score": round(float(value), 6),
                                    "_graph_label": str(row.get("label") or ""),
                                    "reason": "score_threshold",
                                }
                            )
                            continue
                        scored.append((node_id, value, str(row.get("label") or "")))
                scored.sort(key=lambda item: (-item[1], item[0]))

                ranked: dict[str, tuple[float, str]] = {
                    node_id: (value, label)
                    for node_id, value, label in scored[:limit]
                }
                neighbor_added = 0
                neighbor_threshold: dict[str, tuple[float, str]] = {}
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
                        neighbor_label = str(neighbor.get("label") or "")
                        if self._min_score > 0 and neighbor_value < self._min_score:
                            if neighbor_id in ranked:
                                continue
                            previous = neighbor_threshold.get(neighbor_id)
                            if previous is None or neighbor_value > previous[0]:
                                neighbor_threshold[neighbor_id] = (
                                    neighbor_value,
                                    neighbor_label,
                                )
                            continue
                        neighbor_threshold.pop(neighbor_id, None)
                        current = ranked.get(neighbor_id)
                        if current is None or neighbor_value > current[0]:
                            ranked[neighbor_id] = (neighbor_value, neighbor_label)
                            if current is None:
                                neighbor_added += 1
                for neighbor_id in sorted(neighbor_threshold):
                    neighbor_value, neighbor_label = neighbor_threshold[neighbor_id]
                    dropped.append(
                        {
                            "memory_id": f"pggraph:{neighbor_id}",
                            "score": round(float(neighbor_value), 6),
                            "_graph_label": neighbor_label,
                            "reason": "score_threshold",
                        }
                    )

                ordered = sorted(
                    ranked.items(), key=lambda item: (-item[1][0], item[0])
                )[:limit]
                ordered_ids = {node_id for node_id, _ in ordered}
                cutoff: dict[str, tuple[float, str]] = {}
                for node_id, value, label in scored[limit:]:
                    if node_id not in ordered_ids:
                        cutoff[node_id] = (value, label)
                for node_id, (value, label) in ranked.items():
                    if node_id in ordered_ids:
                        continue
                    current = cutoff.get(node_id)
                    if current is None or value > current[0]:
                        cutoff[node_id] = (value, label)
                for node_id in sorted(cutoff):
                    value, label = cutoff[node_id]
                    dropped.append(
                        {
                            "memory_id": f"pggraph:{node_id}",
                            "score": round(float(value), 6),
                            "_graph_label": label,
                            "reason": "top_k_cutoff",
                        }
                    )
                if include_relations:
                    edges = self._store.edges_between_nodes(
                        [node_id for node_id, _ in ordered],
                        project=project,
                        version_key=version_key,
                        conn=conn,
                    )
                    for edge in edges:
                        outgoing.setdefault(edge["src_id"], []).append(
                            (edge["rel_type"], f"pggraph:{edge['dst_id']}")
                        )
                self._diagnostics.record(
                    candidates=candidates,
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
        except Exception:
            # No store error, query, project or version_key reaches the report.
            raise EvaluationError("pg graph lane search failed") from None

        surviving = {f"pggraph:{node_id}" for node_id in ordered_ids}
        merged_dropped: dict[str, dict[str, Any]] = {}
        for entry in dropped:
            memory_id = str(entry.get("memory_id") or "")
            if not memory_id or memory_id in surviving:
                continue
            current = merged_dropped.get(memory_id)
            if current is None:
                merged_dropped[memory_id] = entry
                continue
            new_score = float(entry["score"])
            old_score = float(current["score"])
            if new_score > old_score:
                current["score"] = new_score
            if current["reason"] != "score_threshold":
                current["reason"] = entry["reason"]
        self._dropped_candidates = (
            [merged_dropped[key] for key in sorted(merged_dropped)]
            if include_relations
            else []
        )
        return [
            {
                "memory_id": f"pggraph:{node_id}",
                "score": round(value, 6),
                "source": PG_GRAPH_HIT_SOURCE,
                "summary": _safe_summary(label),
                **(
                    {
                        "_graph_label": label if label in _SAFE_LABELS else "",
                        "_graph_edges": tuple(outgoing.get(node_id, ())),
                    }
                    if include_relations
                    else {}
                ),
            }
            for node_id, (value, label) in ordered
        ]
