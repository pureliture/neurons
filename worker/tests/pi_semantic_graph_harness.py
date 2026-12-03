"""Qualitative validation harness for the Pi semantic graph read lane.

The harness is deliberately test-only infrastructure: it never writes to
CouchDB, PostgreSQL, Neo4j, or a production service. It builds redacted
synthetic PiFact episodes from a query set and drives the implementation's
public resolver (``GraphFirstResolver``) or ``brain.query`` lane.

Validation layers are intentionally explicit:

* fixture read lane -- query -> derived PiFact item -> support/provenance
* legacy isolation -- legacy Episodic episodes must never be a fallback
* as_of/currentness -- future facts must not leak into a historical view
* empty/failure -- no relevant evidence must not become a fabricated result
* pipeline selection -- not verified here (fixture excludes quarantine)
* extraction semantic quality -- not verified here (no live model call)
* live CouchDB readback and production -- not verified here

Run against an implementation branch by putting its ``worker/lib`` first on
``PYTHONPATH``; this file stays on the independent test branch.
"""

from __future__ import annotations

import argparse
import hashlib
import inspect
import json
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Iterable, Mapping, Sequence

TEST_DIR = Path(__file__).resolve().parent
WORKER_DIR = TEST_DIR.parent
DEFAULT_QUERY_SET = TEST_DIR / "fixtures" / "pi_semantic_graph_queries.json"

_LEGACY_SOURCES = {"episodic", "legacy_episodic", "graphiti", "legacy_graph", "graphiti_neo4j"}
_LEGACY_ENTITY_TYPES = {"EpisodicNode", "LegacyEpisodicNode"}
_DISPUTED = {"disputed", "dispute", "inactive", "revoked", "failed", "unverified"}
_PROVENANCE_ALIASES = {
    "project": ("project", "project_id", "repository"),
    "provider": ("provider", "source_provider"),
    "session_id_hash": ("session_id_hash", "session_id", "session_ref", "session_hash"),
    "role": ("role", "turn_role", "source_role", "message_role", "event_role"),
    "action_kind": ("action_kind", "turn_kind", "kind", "event_kind"),
    "call_ref": ("call_ref", "tool_call_id", "call_id", "linked_call_id"),
    "outcome": ("outcome", "tool_outcome", "result_status"),
    "target_path": ("target_path", "path", "edited_path"),
}


def _sha256_text(value: str) -> str:
    return "sha256:" + hashlib.sha256(value.encode("utf-8")).hexdigest()


def _parse_instant(value: Any) -> datetime | None:
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _as_list(value: Any) -> list[Any]:
    if value is None:
        return []
    if isinstance(value, (list, tuple, set)):
        return list(value)
    return [value]


def _first(mapping: Mapping[str, Any], names: Sequence[str]) -> Any:
    for name in names:
        value = mapping.get(name)
        if value is None:
            continue
        if isinstance(value, str) and not value.strip():
            continue
        return value
    return None


def _dedupe(values: Iterable[str]) -> list[str]:
    seen: set[str] = set()
    result: list[str] = []
    for value in values:
        if value not in seen:
            seen.add(value)
            result.append(value)
    return result


def load_query_set(path: Path = DEFAULT_QUERY_SET) -> dict[str, Any]:
    payload = json.loads(path.read_text(encoding="utf-8"))
    if payload.get("version") != "pi-semantic-graph-query-set.v1":
        raise ValueError(f"unsupported query set version: {payload.get('version')!r}")
    return payload


def _session_index(dataset: Mapping[str, Any]) -> dict[str, Mapping[str, Any]]:
    return {str(session["id"]): session for session in dataset.get("sessions", [])}


def _turn_index(session: Mapping[str, Any]) -> dict[int, Mapping[str, Any]]:
    return {int(turn["ordinal"]): turn for turn in session.get("turns", [])}


def _sessions_by_hash(dataset: Mapping[str, Any]) -> dict[str, Mapping[str, Any]]:
    return {
        str(session["session_id_hash"]): session
        for session in dataset.get("sessions", [])
    }


def _session_hash(dataset: Mapping[str, Any], session_id: Any) -> str:
    session = _session_index(dataset).get(str(session_id or ""))
    return str(session["session_id_hash"]) if session is not None else ""


def _expected_session_hashes(
    dataset: Mapping[str, Any], session_ids: Sequence[Any]
) -> set[str]:
    by_id = _session_index(dataset)
    return {
        str(by_id[str(session_id)]["session_id_hash"])
        for session_id in session_ids
        if str(session_id) in by_id
    }


def _predicate_for(action_kind: str) -> str:
    return {
        "prompt": "requested",
        "tool_call": "ran_tool",
        "edit": "edited",
        "tool_result": "observed",
        "response": "responded",
    }.get(action_kind, "stated")


def _support_for(session: Mapping[str, Any], turn: Mapping[str, Any]) -> dict[str, Any]:
    text = str(turn.get("redacted_text") or "")
    dispute = str(turn.get("dispute_status") or "verified_active")
    observed_at = turn.get("observed_at")
    quality = str(turn.get("timestamp_quality") or "missing")
    return {
        "support_id": _sha256_text(
            f"{session['session_id_hash']}:{turn['ordinal']}:{turn.get('action_kind')}:support"
        ),
        "source_ordinal": int(turn["ordinal"]),
        "redacted_utf8_start": 0,
        "redacted_utf8_end": len(text.encode("utf-8")),
        "quote_sha256": str(turn.get("quote_sha256") or _sha256_text(text)),
        "observed_at": observed_at,
        "timestamp_quality": quality,
        "dispute_status": dispute,
    }


def _fact_payload(session: Mapping[str, Any], turn: Mapping[str, Any]) -> dict[str, Any]:
    text = str(turn.get("redacted_text") or "")
    action_kind = str(turn.get("action_kind") or "response")
    role = str(turn.get("role") or "assistant")
    ordinal = int(turn["ordinal"])
    currentness = str(turn.get("currentness") or "current")
    observed_at = turn.get("observed_at")
    quality = str(turn.get("timestamp_quality") or "missing")
    fact_id = "pi_fact:" + _sha256_text(
        f"{session['session_id_hash']}:{ordinal}:{action_kind}:{text}"
    ).split(":", 1)[1][:24]
    support = _support_for(session, turn)
    search_text = " ".join(
        str(value)
        for value in (
            text,
            role,
            action_kind,
            turn.get("call_ref"),
            turn.get("outcome"),
            turn.get("target_path"),
            session.get("provider"),
            session.get("agent"),
        )
        if value
    ).lower()
    return {
        "source": "session_graph",
        "authority_source": "derived_session_graph",
        "fact_id": fact_id,
        "window_id": session["window_id"],
        "operation_id": session["operation_id"],
        "fact_text": text,
        "subject_key": f"{session['project']}:{session['session_id_hash'][-12:]}:{action_kind}",
        "slot_key": f"session.turn.{ordinal}.{action_kind}",
        "predicate": _predicate_for(action_kind),
        "object_value": text,
        "object_entity_key": "",
        "asserted_at": observed_at,
        "timestamp_quality": quality,
        "currentness": currentness,
        "temporal_conflict": False,
        "supports": [support],
        "project": session["project"],
        "provider": session["provider"],
        "agent": session.get("agent", ""),
        "session_id_hash": session["session_id_hash"],
        "source_revision": session["source_revision"],
        "role": role,
        "action_kind": action_kind,
        "turn_index": ordinal,
        "source_ordinal": ordinal,
        "call_ref": turn.get("call_ref", ""),
        "outcome": turn.get("outcome", ""),
        "target_path": turn.get("target_path", ""),
        "search_text": search_text,
    }


def _episode_from_payload(
    payload: Mapping[str, Any],
    *,
    entity_type: str,
    currentness: str,
    observed_at: str | None,
) -> SimpleNamespace:
    canonical = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return SimpleNamespace(
        event_id="pi_event:" + _sha256_text(canonical).split(":", 1)[1][:24],
        entity_type=entity_type,
        natural_id=str(payload.get("subject_key") or ""),
        payload=dict(payload),
        lifecycle_state="derived",
        currentness=currentness,
        valid_from=observed_at,
        observed_at=observed_at,
        content_hash=_sha256_text(canonical),
    )


def _legacy_episode(session: Mapping[str, Any], turn: Mapping[str, Any]) -> SimpleNamespace:
    payload = _fact_payload(session, turn)
    payload.update(
        {
            "source": "episodic",
            "authority_source": "legacy_episodic",
            "fact_text": str(turn.get("redacted_text") or "legacy episodic result"),
            "object_value": str(turn.get("redacted_text") or "legacy episodic result"),
        }
    )
    return _episode_from_payload(
        payload,
        entity_type="EpisodicNode",
        currentness="current",
        observed_at=turn.get("observed_at"),
    )


def build_episodes(
    dataset: Mapping[str, Any], *, include_quarantine: bool = False
) -> list[SimpleNamespace]:
    """Build redacted PiFact episodes; quarantine is excluded by default."""
    episodes: list[SimpleNamespace] = []
    for session in dataset.get("sessions", []):
        if bool(session.get("permanent_quarantine")) and not include_quarantine:
            continue
        turns = list(session.get("turns", []))
        if bool(session.get("legacy")):
            if turns:
                episodes.append(_legacy_episode(session, turns[0]))
            continue
        for turn in turns:
            payload = _fact_payload(session, turn)
            episodes.append(
                _episode_from_payload(
                    payload,
                    entity_type="PiFact",
                    currentness=str(turn.get("currentness") or "current"),
                    observed_at=turn.get("observed_at"),
                )
            )
    return episodes


class FixtureGraph:
    """Deterministic fake graph adapter; retrieval is token-overlap only."""

    def __init__(self, episodes: Sequence[SimpleNamespace], query_set: Mapping[str, Any]) -> None:
        self.episodes = tuple(episodes)
        self.query_tokens = {
            str(query.get("query") or ""): list(query.get("retrieval_tokens") or [])
            for query in query_set.get("queries", [])
        }
        self.kwargs: dict[str, Any] | None = None

    def search_context(
        self,
        *,
        brain_id: str,
        query: str,
        limit: int,
        as_of: str = "",
        include_historical: bool = False,
        session_id_hash: str = "",
        **_: Any,
    ) -> SimpleNamespace:
        self.kwargs = {
            "brain_id": brain_id,
            "query": query,
            "limit": limit,
            "as_of": as_of,
            "include_historical": include_historical,
        }
        project = brain_id.rsplit("/", 1)[-1]
        candidates = [
            episode
            for episode in self.episodes
            if str(episode.payload.get("project") or "") == project
            and (
                not session_id_hash
                or str(episode.payload.get("session_id_hash") or "") == session_id_hash
            )
        ]
        tokens = self.query_tokens.get(query) or []
        if tokens:
            lowered = [token.casefold() for token in tokens if str(token).strip()]
            selected = [
                episode
                for episode in candidates
                if any(
                    token in str(episode.payload.get("search_text") or "").casefold()
                    for token in lowered
                )
            ]
        else:
            selected = []
        if not include_historical and not as_of:
            selected = [
                episode
                for episode in selected
                if str(episode.payload.get("currentness") or "current") != "history"
            ]
        return SimpleNamespace(
            status="available",
            episodes=tuple(selected[: max(0, int(limit))]),
            details=(),
        )


def build_timeline_events(dataset: Mapping[str, Any]) -> list[SimpleNamespace]:
    """Build prompt/work/response PiTimelineEvent fixtures from the query set."""
    events: list[SimpleNamespace] = []
    for session in dataset.get("sessions", []):
        if bool(session.get("permanent_quarantine")) or bool(session.get("legacy")):
            continue
        for turn in session.get("turns", []):
            action = str(turn.get("action_kind") or "response")
            role = (
                "prompt"
                if str(turn.get("role") or "") == "user"
                else "response"
                if action == "response"
                else "work"
            )
            text = str(turn.get("redacted_text") or "")
            event_id = "pi_event:" + _sha256_text(
                f"{session['session_id_hash']}:{turn['ordinal']}:{role}:{text}"
            ).split(":", 1)[1][:24]
            search_text = " ".join(
                str(value)
                for value in (
                    text,
                    action,
                    turn.get("call_ref"),
                    turn.get("outcome"),
                    turn.get("target_path"),
                    session.get("provider"),
                    session.get("agent"),
                )
                if value
            ).lower()
            events.append(
                SimpleNamespace(
                    event_id=event_id,
                    project=session["project"],
                    session_id_hash=session["session_id_hash"],
                    provider=session["provider"],
                    role=role,
                    ordinal=int(turn["ordinal"]),
                    observed_at=turn.get("observed_at"),
                    timestamp_quality=str(turn.get("timestamp_quality") or "missing"),
                    content_hash=str(turn.get("quote_sha256") or _sha256_text(text)),
                    work_kind=action if role == "work" else "",
                    tool_name=(
                        "shell"
                        if action == "tool_call"
                        else "editor"
                        if action == "edit"
                        else ""
                    ),
                    outcome=str(turn.get("outcome") or ("success" if role == "work" else "")),
                    call_ref=str(turn.get("call_ref") or ""),
                    command_summary=text if role == "work" else "",
                    summary=text if role == "work" else "",
                    search_text=search_text,
                    fact_ids=(),
                    fact_texts=(text,) if role in {"prompt", "response"} else (),
                )
            )
    return events


class FixtureTimelineStore:
    """Minimal PiNeo4jStore-shaped read surface for timeline events only."""

    def __init__(self, events: Sequence[SimpleNamespace], query_set: Mapping[str, Any]) -> None:
        self.events = tuple(events)
        self.query_tokens = {
            str(query.get("query") or ""): list(query.get("retrieval_tokens") or [])
            for query in query_set.get("queries", [])
        }

    def query_fact_candidates(self, project: str, query: str, **_: Any):
        return ()

    def query_event_candidates(
        self,
        project: str,
        query: str,
        *,
        limit: int = 10,
        roles: Sequence[str] = (),
        session_id_hash: str = "",
    ):
        if query == "*":
            selected = [event for event in self.events if event.project == project]
        else:
            tokens = self.query_tokens.get(query) or []
            if not tokens:
                return ()
            lowered = [token.casefold() for token in tokens if str(token).strip()]
            selected = [
                event
                for event in self.events
                if event.project == project
                and (
                    not session_id_hash
                    or event.session_id_hash == session_id_hash
                )
                and any(token in event.search_text.casefold() for token in lowered)
            ]
        if roles:
            selected = [event for event in selected if event.role in roles]
        return tuple(selected[: max(0, int(limit))])


class _Store:
    def graph_projection_health(self, project: str, *, as_of=None, steward_only=False):
        return {"unprojected": False, "projection_lag_ms": None}

    def list_authorized_cards(self, **kwargs):
        return []

    def list_approved_memory_cards(self, **kwargs):
        return []

    def get_memory_card(self, card_id):
        return None


class _Ledger:
    def list_llm_brain_memory_cards(self, **kwargs):
        return []

    def list_approved_memory_cards(self, **kwargs):
        return []

    def get_memory_card(self, card_id):
        return None


def _load_impl():
    """Import the implementation under test; fail with a precise message."""
    try:
        from agent_knowledge.llm_brain_core.graph_first_resolver import GraphFirstResolver
    except Exception as exc:  # pragma: no cover - environment dependent
        raise RuntimeError(
            "cannot import agent_knowledge; put the implementation branch's worker/lib on PYTHONPATH"
        ) from exc
    return GraphFirstResolver


def brain_query_supports_session_filter() -> bool:
    from agent_knowledge.knowledge_search_service import KnowledgeSearchService

    parameters = inspect.signature(KnowledgeSearchService.brain_query).parameters
    if "session_id_hash" in parameters:
        return True
    return any(
        parameter.kind is inspect.Parameter.VAR_KEYWORD for parameter in parameters.values()
    )


def resolver_supports_session_filter() -> bool:
    GraphFirstResolver = _load_impl()
    parameters = inspect.signature(GraphFirstResolver.resolve).parameters
    if "session_id_hash" in parameters or "session" in parameters:
        return True
    return any(
        parameter.kind is inspect.Parameter.VAR_KEYWORD for parameter in parameters.values()
    )


def _resolve_resolver(
    query: Mapping[str, Any], graph: FixtureGraph, dataset: Mapping[str, Any]
) -> dict[str, Any]:
    GraphFirstResolver = _load_impl()
    resolver = GraphFirstResolver(_Store(), graph)
    kwargs: dict[str, Any] = {
        "project": str(query["project"]),
        "query": str(query.get("query") or ""),
        "limit": 20,
    }
    if query.get("as_of"):
        kwargs["as_of"] = str(query["as_of"])
    if query.get("include_historical"):
        kwargs["include_historical"] = True
    if query.get("session_filter"):
        kwargs["session_id_hash"] = _session_hash(dataset, query["session_filter"])
    return resolver.resolve(**kwargs)


def _resolve_timeline(
    query: Mapping[str, Any], store: FixtureTimelineStore, dataset: Mapping[str, Any]
) -> dict[str, Any]:
    from agent_knowledge.llm_brain_core.graph_first_resolver import GraphFirstResolver
    from agent_knowledge.llm_brain_core.pi_compact.adapter import PiNeo4jGraphMemoryAdapter

    adapter = PiNeo4jGraphMemoryAdapter(store=store, pg=object())
    resolver = GraphFirstResolver(_Store(), adapter)
    kwargs: dict[str, Any] = {
        "project": str(query["project"]),
        "query": str(query.get("query") or ""),
        "limit": 20,
    }
    if query.get("as_of"):
        kwargs["as_of"] = str(query["as_of"])
    if query.get("include_historical"):
        kwargs["include_historical"] = True
    if query.get("session_filter"):
        kwargs["session_id_hash"] = _session_hash(dataset, query["session_filter"])
    return resolver.resolve(**kwargs)


def _resolve_brain_query(
    query: Mapping[str, Any],
    graph: FixtureGraph,
    timeline_store: FixtureTimelineStore,
    ledger: Any,
    dataset: Mapping[str, Any],
) -> dict[str, Any]:
    from agent_knowledge.knowledge_search_service import KnowledgeSearchService

    if query.get("lane") == "timeline":
        from agent_knowledge.llm_brain_core.pi_compact.adapter import PiNeo4jGraphMemoryAdapter

        adapter = PiNeo4jGraphMemoryAdapter(store=timeline_store, pg=object())
    else:
        adapter = graph
    service = KnowledgeSearchService(
        ledger=ledger,
        retired_index_bridge=None,
        dataset_ids=[],
        graph_adapter=adapter,
    )
    kwargs: dict[str, Any] = {
        "brain_id": f"/project/{query['project']}",
        "query": str(query.get("query") or ""),
        "limit": 20,
    }
    if query.get("as_of"):
        kwargs["as_of"] = str(query["as_of"])
    if query.get("session_filter"):
        kwargs["session_id_hash"] = _session_hash(dataset, query["session_filter"])
    return service.brain_query(**kwargs)


def _items(
    result: Mapping[str, Any], backend: str, lane: str = "session_graph"
) -> list[dict[str, Any]]:
    if backend == "brain_query":
        key = "session_graph_events" if lane == "timeline" else "session_graph"
        return list(result.get(key) or [])
    return list(result.get("items") or [])


def _metadata(result: Mapping[str, Any], backend: str) -> dict[str, Any]:
    if backend == "brain_query":
        audit = result.get("audit") or {}
        return {"graph_status": audit.get("session_graph_status", "")}
    metadata = result.get("metadata") or {}
    return dict(metadata)


def _merged(item: Mapping[str, Any]) -> dict[str, Any]:
    merged = dict(item)
    typed = item.get("typed_payload")
    if isinstance(typed, Mapping):
        merged.update(typed)
    for key in ("provenance", "session", "operation", "context"):
        nested = merged.get(key)
        if not isinstance(nested, Mapping):
            continue
        for nested_key, nested_value in nested.items():
            merged.setdefault(str(nested_key), nested_value)
    return merged


def _action_kind(merged: Mapping[str, Any]) -> Any:
    value = _first(merged, _PROVENANCE_ALIASES["action_kind"])
    if value is not None:
        return value
    role = _first(merged, _PROVENANCE_ALIASES["role"])
    if str(role or "") in {"work", "tool", "prompt", "response"}:
        return role
    return None


def _supports(merged: Mapping[str, Any]) -> list[dict[str, Any]]:
    for key in ("supports", "evidence", "support_refs"):
        raw = merged.get(key)
        if isinstance(raw, (list, tuple)):
            return [dict(entry) for entry in raw if isinstance(entry, Mapping)]
    return []


def _item_text(item: Mapping[str, Any], merged: Mapping[str, Any]) -> str:
    values = [
        item.get("summary"),
        item.get("title"),
        merged.get("fact_text"),
        merged.get("object_value"),
        merged.get("summary"),
        merged.get("search_text"),
        merged.get("command_summary"),
    ]
    fact_texts = merged.get("fact_texts")
    if isinstance(fact_texts, (list, tuple)):
        values.extend(fact_texts)
    return " ".join(str(value) for value in values if value)


def _timeline_supports(dataset: Mapping[str, Any], merged: Mapping[str, Any]) -> list[dict[str, Any]]:
    session = _sessions_by_hash(dataset).get(
        str(_first(merged, _PROVENANCE_ALIASES["session_id_hash"]) or "")
    )
    if session is None:
        return []
    ordinal = _first(merged, ("ordinal", "source_ordinal"))
    turn = _turn_index(session).get(int(ordinal)) if isinstance(ordinal, int) else None
    if turn is None:
        return []
    text = str(turn.get("redacted_text") or "")
    return [
        {
            "support_id": str(_first(merged, ("event_id", "support_id")) or ""),
            "source_ordinal": int(ordinal),
            "redacted_utf8_start": 0,
            "redacted_utf8_end": len(text.encode("utf-8")),
            "quote_sha256": str(
                _first(merged, ("content_hash", "quote_sha256"))
                or turn.get("quote_sha256")
                or ""
            ),
            "observed_at": _first(merged, ("observed_at", "asserted_at")),
            "timestamp_quality": str(_first(merged, ("timestamp_quality",)) or "missing"),
            "dispute_status": "verified_active",
        }
    ]


def _metadata_legacy_marker(metadata: Mapping[str, Any]) -> str | None:
    for key in ("retrieval_path", "graph_status", "authority_join_status"):
        value = str(metadata.get(key) or "").strip().lower()
        if any(marker in value for marker in ("episodic", "legacy", "graphiti")):
            return f"{key}={value}"
    sources = metadata.get("sources")
    if isinstance(sources, Mapping):
        for key, value in sources.items():
            text = f"{key}={value}".lower()
            if any(marker in text for marker in ("episodic", "legacy", "graphiti")):
                return f"sources.{key}={value}"
    return None


def _legacy_marker(item: Mapping[str, Any]) -> str | None:
    merged = _merged(item)
    for key in ("source", "authority_source", "entity_type", "memory_id", "event_id"):
        value = str(merged.get(key) or "").strip().lower()
        if not value:
            continue
        if value in _LEGACY_SOURCES or value in _LEGACY_ENTITY_TYPES:
            return f"{key}={value}"
        if any(marker in value for marker in ("episodic", "legacy_graph", "graphiti")):
            return f"{key}={value}"
    return None


def _check_required_fields(
    query: Mapping[str, Any], merged: Mapping[str, Any], supports: Sequence[Mapping[str, Any]]
) -> list[str]:
    expected = query.get("expected") or {}
    reasons: list[str] = []
    for field_name in expected.get("required_fields") or []:
        aliases = _PROVENANCE_ALIASES.get(field_name, (field_name,))
        if field_name == "action_kind":
            value = _action_kind(merged)
        else:
            value = _first(merged, aliases)
        if value is None and field_name in {"call_ref", "outcome"}:
            value = _first(supports[0] if supports else {}, aliases)
        if value is None and field_name == "call_ref":
            if not expected.get("explicit_call_ref") and _first(
                merged, ("tool_name", "command_summary")
            ) is not None:
                continue
        if value is None:
            reasons.append(f"missing_provenance:{field_name}")
    return reasons


def _check_supports(
    query: Mapping[str, Any], merged: Mapping[str, Any], supports: Sequence[Mapping[str, Any]]
) -> list[str]:
    expected = query.get("expected") or {}
    reasons: list[str] = []
    if not supports:
        return ["missing_supports"]
    active = [
        support
        for support in supports
        if str(support.get("dispute_status") or "verified_active").lower() not in _DISPUTED
    ]
    if not active:
        reasons.append("no_active_support")
    required = list(expected.get("required_support_fields") or [])
    if not required:
        dataset_required = [
            "support_id",
            "source_ordinal",
            "redacted_utf8_start",
            "redacted_utf8_end",
            "quote_sha256",
            "timestamp_quality",
        ]
        required = dataset_required
    for support in active or supports:
        for field_name in required:
            if support.get(field_name) is None:
                reasons.append(f"support_missing:{field_name}")
        ordinal = support.get("source_ordinal")
        if not isinstance(ordinal, int) or isinstance(ordinal, bool) or ordinal < 0:
            reasons.append("support_invalid:source_ordinal")
        start = support.get("redacted_utf8_start")
        end = support.get("redacted_utf8_end")
        if not (
            isinstance(start, int)
            and not isinstance(start, bool)
            and isinstance(end, int)
            and not isinstance(end, bool)
            and 0 <= start <= end
        ):
            reasons.append("support_invalid:redacted_utf8_range")
        quote = str(support.get("quote_sha256") or "")
        if not quote.startswith("sha256:") or len(quote) != 71:
            reasons.append("support_invalid:quote_sha256")
        quality = str(support.get("timestamp_quality") or "")
        if quality not in {"exact_turn_ts", "missing"}:
            reasons.append(f"support_invalid:timestamp_quality={quality}")
        if quality == "exact_turn_ts" and not support.get("observed_at"):
            reasons.append("support_missing:observed_at")
    expected_ordinals = {int(value) for value in expected.get("ordinals") or []}
    if expected_ordinals:
        actual = {
            int(support["source_ordinal"])
            for support in supports
            if isinstance(support.get("source_ordinal"), int)
        }
        if not actual & expected_ordinals:
            reasons.append("support_ordinal_mismatch")
    expected_calls = {str(value) for value in expected.get("call_refs") or []}
    if expected_calls:
        call_ref = _first(merged, _PROVENANCE_ALIASES["call_ref"])
        if not call_ref:
            call_ref = _first(supports[0], _PROVENANCE_ALIASES["call_ref"])
        if str(call_ref or "") not in expected_calls and (
            expected.get("explicit_call_ref")
            or _first(merged, ("tool_name", "command_summary")) is None
        ):
            reasons.append("call_ref_mismatch")
    expected_outcomes = {str(value) for value in expected.get("outcomes") or []}
    if expected_outcomes:
        outcome = _first(merged, _PROVENANCE_ALIASES["outcome"])
        if str(outcome or "") not in expected_outcomes:
            reasons.append("outcome_mismatch")
    return reasons


def _check_time(
    query: Mapping[str, Any],
    sample: Mapping[str, Any],
    merged: Mapping[str, Any],
    supports: Sequence[Mapping[str, Any]],
    dataset: Mapping[str, Any],
) -> list[str]:
    expected = query.get("expected") or {}
    session_id = _first(merged, _PROVENANCE_ALIASES["session_id_hash"])
    sessions = _sessions_by_hash(dataset)
    session = sessions.get(str(session_id or ""))
    if session is None:
        return []
    turns = _turn_index(session)
    expected_ordinals = [int(value) for value in expected.get("ordinals") or []]
    ordinals = [
        int(support["source_ordinal"])
        for support in supports
        if isinstance(support.get("source_ordinal"), int)
    ]
    ordinal = next((value for value in ordinals if not expected_ordinals or value in expected_ordinals), None)
    turn = turns.get(ordinal) if ordinal is not None else None
    if turn is None:
        return []
    expected_time = _parse_instant(turn.get("observed_at"))
    quality = str(
        _first(merged, ("timestamp_quality",))
        or _first(supports[0], ("timestamp_quality",))
        or ""
    )
    expected_quality = str(turn.get("timestamp_quality") or "missing")
    if expected_quality == "exact_turn_ts" and quality != "exact_turn_ts":
        return ["timestamp_quality_mismatch"]
    if quality == "missing" or expected_quality == "missing":
        return []
    actual_time = _parse_instant(
        _first(merged, ("observed_at", "asserted_at", "source_observed_at"))
        or _first(supports[0], ("observed_at",))
    )
    if actual_time is None:
        return ["missing_observed_at"]
    if expected_time is not None:
        tolerance = int(dataset.get("tolerance", {}).get("time_seconds", 300))
        if abs((actual_time - expected_time).total_seconds()) > tolerance:
            return ["observed_at_out_of_tolerance"]
    return []


def _check_support_locator(
    dataset: Mapping[str, Any],
    query: Mapping[str, Any],
    merged: Mapping[str, Any],
    supports: Sequence[Mapping[str, Any]],
) -> list[str]:
    """Compare ordinal/quote/range against the redacted fixture source."""
    session_id = _first(merged, _PROVENANCE_ALIASES["session_id_hash"])
    session = _sessions_by_hash(dataset).get(str(session_id or ""))
    if session is None:
        return []
    turns = _turn_index(session)
    reasons: list[str] = []
    for support in supports:
        ordinal = support.get("source_ordinal")
        if not isinstance(ordinal, int):
            continue
        turn = turns.get(ordinal)
        if turn is None:
            reasons.append(f"support_unknown_ordinal:{ordinal}")
            continue
        text = str(turn.get("redacted_text") or "")
        if support.get("redacted_utf8_start") != 0:
            reasons.append(f"support_range_start_mismatch:{ordinal}")
        if support.get("redacted_utf8_end") != len(text.encode("utf-8")):
            reasons.append(f"support_range_end_mismatch:{ordinal}")
        expected_quote = str(turn.get("quote_sha256") or "")
        if expected_quote and str(support.get("quote_sha256") or "") != expected_quote:
            reasons.append(f"support_quote_mismatch:{ordinal}")
    return reasons


def _infer_project(
    merged: dict[str, Any], query: Mapping[str, Any], result_project: str
) -> None:
    """Scope project is a valid result-level provenance when item omits it."""
    if not result_project or str(result_project) != str(query.get("project") or ""):
        return
    if _first(merged, _PROVENANCE_ALIASES["project"]) is None:
        merged["project"] = result_project
        merged["_project_inferred_from_scope"] = True


def _check_project_scope(query: Mapping[str, Any], merged: Mapping[str, Any]) -> list[str]:
    project = _first(merged, _PROVENANCE_ALIASES["project"])
    if project is not None and str(project) != str(query["project"]):
        return [f"project_scope_mismatch:{project}"]
    return []


def _check_as_of(query: Mapping[str, Any], item: Mapping[str, Any], merged: Mapping[str, Any]) -> list[str]:
    as_of = _parse_instant(query.get("as_of"))
    if as_of is None:
        return []
    asserted = _parse_instant(
        _first(merged, ("asserted_at", "observed_at", "source_observed_at"))
    )
    if asserted is not None and asserted > as_of:
        return ["as_of_violation:future_fact"]
    return []


def _check_forbid_sessions(
    forbidden: set[str], item: Mapping[str, Any], merged: Mapping[str, Any]
) -> list[str]:
    if not forbidden:
        return []
    session = _first(merged, _PROVENANCE_ALIASES["session_id_hash"])
    if str(session or "") in forbidden:
        return [f"forbidden_session:{session}"]
    return []


def evaluate_query(
    dataset: Mapping[str, Any],
    query: Mapping[str, Any],
    result: Mapping[str, Any],
    *,
    backend: str,
) -> dict[str, Any]:
    expected = query.get("expected") or {}
    items = _items(result, backend, str(query.get("lane") or "session_graph"))
    metadata = _metadata(result, backend)
    reasons: list[str] = []
    result_project = str(result.get("project") or "")
    metadata_marker = _metadata_legacy_marker(metadata)
    if metadata_marker:
        reasons.append(f"legacy_metadata:{metadata_marker}")
    if str(metadata.get("graph_status") or "").lower() == "error" and items:
        reasons.append("items_returned_with_error_status")
    matching: list[tuple[dict[str, Any], dict[str, Any], list[dict[str, Any]]]] = []
    forbidden_sessions = _expected_session_hashes(
        dataset, (query.get("expected") or {}).get("forbid_sessions") or []
    )

    for item in items:
        marker = _legacy_marker(item)
        if marker:
            reasons.append(f"legacy_lane_present:{marker}")
        merged = _merged(item)
        _infer_project(merged, query, result_project)
        reasons.extend(_check_as_of(query, item, merged))
        reasons.extend(_check_forbid_sessions(forbidden_sessions, item, merged))

    if bool(expected.get("empty")):
        if items:
            reasons.append(f"expected_empty_but_items_returned:{len(items)}")
        return _case(
            query,
            "PASS" if not reasons else "FAIL",
            _dedupe(reasons),
            items,
            metadata,
            notes=[str(query.get("notes") or "")],
        )

    expected_sessions = _expected_session_hashes(dataset, expected.get("sessions") or [])
    expected_roles = {str(value) for value in expected.get("roles") or []}
    expected_actions = {str(value) for value in expected.get("action_kinds") or []}
    expected_ordinals = {int(value) for value in expected.get("ordinals") or []}
    expected_calls = {str(value) for value in expected.get("call_refs") or []}
    expected_outcomes = {str(value) for value in expected.get("outcomes") or []}
    must_include = [str(value) for value in expected.get("must_include_any") or []]

    for item in items:
        merged = _merged(item)
        _infer_project(merged, query, result_project)
        session = _first(merged, _PROVENANCE_ALIASES["session_id_hash"])
        if expected_sessions and str(session or "") not in expected_sessions:
            continue
        role = _first(merged, _PROVENANCE_ALIASES["role"])
        if expected_roles and str(role or "") not in expected_roles:
            continue
        action = _action_kind(merged)
        if expected_actions and str(action or "") not in expected_actions:
            continue
        supports = _supports(merged)
        if not supports and query.get("lane") == "timeline":
            supports = _timeline_supports(dataset, merged)
        ordinals = {
            int(support["source_ordinal"])
            for support in supports
            if isinstance(support.get("source_ordinal"), int)
        }
        if expected_ordinals and supports and not (ordinals & expected_ordinals):
            continue
        text = _item_text(item, merged)
        if must_include and not any(token.casefold() in text.casefold() for token in must_include):
            continue
        call_ref = _first(merged, _PROVENANCE_ALIASES["call_ref"])
        if expected_calls and str(call_ref or "") not in expected_calls:
            continue
        outcome = _first(merged, _PROVENANCE_ALIASES["outcome"])
        if expected_outcomes and str(outcome or "") not in expected_outcomes:
            continue
        matching.append((item, merged, supports))

    minimum = int(expected.get("min_items", 1))
    if len(matching) < minimum:
        reasons.append(f"matching_items={len(matching)}<min_items={minimum}")
        reasons.extend(_candidate_diagnostics(query, items))

    for item, merged, supports in matching:
        reasons.extend(_check_required_fields(query, merged, supports))
        reasons.extend(_check_supports(query, merged, supports))
        reasons.extend(_check_time(query, item, merged, supports, dataset))
        reasons.extend(_check_support_locator(dataset, query, merged, supports))
        reasons.extend(_check_project_scope(query, merged))

    if not items and not bool(expected.get("empty")):
        reasons.append("no_items_returned")

    status = "PASS" if not reasons else "FAIL"
    return _case(
        query,
        status,
        _dedupe(reasons),
        items,
        metadata,
        notes=[str(query.get("notes") or "")],
    )


def _candidate_diagnostics(
    query: Mapping[str, Any], items: Sequence[Mapping[str, Any]]
) -> list[str]:
    """Explain why otherwise-returned candidates did not match the expectation."""
    expected = query.get("expected") or {}
    reasons: list[str] = []
    for item in list(items)[:2]:
        merged = _merged(item)
        missing = [
            field_name
            for field_name in expected.get("required_fields") or []
            if _first(merged, _PROVENANCE_ALIASES.get(field_name, (field_name,))) is None
        ]
        if missing:
            reasons.append("candidate_missing_provenance:" + ",".join(missing))
            continue
        session = _first(merged, _PROVENANCE_ALIASES["session_id_hash"])
        role = _first(merged, _PROVENANCE_ALIASES["role"])
        action = _action_kind(merged)
        reasons.append(
            f"candidate_not_matched:session={session or '?'},role={role or '?'},action={action or '?'}"
        )
    return reasons


def _case(
    query: Mapping[str, Any],
    status: str,
    reasons: Sequence[str],
    items: Sequence[Mapping[str, Any]],
    metadata: Mapping[str, Any],
    *,
    notes: Sequence[str] = (),
) -> dict[str, Any]:
    return {
        "id": str(query.get("id") or ""),
        "project": str(query.get("project") or ""),
        "query": str(query.get("query") or ""),
        "lane": str(query.get("lane") or "session_graph"),
        "acceptance": bool(query.get("acceptance", True)),
        "status": status,
        "reasons": list(reasons),
        "item_count": len(items),
        "metadata": dict(metadata),
        "notes": [note for note in notes if note],
        "criteria": list(query.get("criteria") or []),
    }


def run_query_set(
    query_set_path: Path = DEFAULT_QUERY_SET,
    *,
    backend: str = "resolver",
) -> dict[str, Any]:
    dataset = load_query_set(query_set_path)
    episodes = build_episodes(dataset)
    graph = FixtureGraph(episodes, dataset)
    timeline_store = FixtureTimelineStore(build_timeline_events(dataset), dataset)
    cases: list[dict[str, Any]] = []
    session_filter_supported = (
        resolver_supports_session_filter()
        if backend == "resolver"
        else brain_query_supports_session_filter()
    )
    brain_ledger: Any | None = None
    ledger_temp: tempfile.TemporaryDirectory[str] | None = None
    if backend == "brain_query":
        from agent_knowledge.ledger import Ledger

        ledger_temp = tempfile.TemporaryDirectory(prefix="pi-semantic-ledger-")
        brain_ledger = Ledger(Path(ledger_temp.name) / "ledger.sqlite3")
    for query in dataset.get("queries", []):
        if query.get("session_filter") and not session_filter_supported:
            cases.append(
                _case(
                    query,
                    "UNVERIFIED",
                    ["session_filter_unsupported"],
                    [],
                    {"graph_status": "not_queried"},
                    notes=[
                        "GraphFirstResolver.resolve has no session filter; this is an explicit gap, not a silent pass."
                    ],
                )
            )
            continue
        try:
            if backend == "brain_query":
                result = _resolve_brain_query(
                    query, graph, timeline_store, brain_ledger, dataset
                )
            elif query.get("lane") == "timeline":
                result = _resolve_timeline(query, timeline_store, dataset)
            else:
                result = _resolve_resolver(query, graph, dataset)
        except Exception as exc:  # keep raw messages out of the report
            cases.append(
                _case(
                    query,
                    "FAIL",
                    [f"backend_error:{type(exc).__name__}"],
                    [],
                    {"graph_status": "error"},
                    notes=[str(query.get("notes") or "")],
                )
            )
            continue
        cases.append(evaluate_query(dataset, query, result, backend=backend))

    acceptance = [case for case in cases if case["acceptance"]]
    gaps = [case for case in cases if not case["acceptance"]]
    acceptance_failures = [case for case in acceptance if case["status"] == "FAIL"]
    acceptance_unverified = [case for case in acceptance if case["status"] == "UNVERIFIED"]
    if ledger_temp is not None:
        ledger_temp.cleanup()
    if acceptance_failures:
        overall = "FAIL"
    elif acceptance_unverified:
        overall = "UNVERIFIED"
    else:
        overall = "PASS"
    return {
        "query_set": str(query_set_path),
        "backend": backend,
        "implementation": _implementation_info(),
        "summary": {
            "overall": overall,
            "acceptance_total": len(acceptance),
            "acceptance_pass": sum(1 for case in acceptance if case["status"] == "PASS"),
            "acceptance_fail": len(acceptance_failures),
            "acceptance_unverified": len(acceptance_unverified),
            "gap_total": len(gaps),
        },
        "cases": cases,
        "gaps": gaps,
        "not_verified": [
            "extraction_semantic_quality (no live Pi model call)",
            "live_couchdb_readback (no production/source read)",
            "pipeline_session_selection (fixture excludes quarantine; feeder not exercised)",
            "neo4j_pg_promotion (fixture episodes; store/adapter not exercised)",
        ],
    }


def _implementation_info() -> dict[str, Any]:
    try:
        import agent_knowledge

        return {
            "agent_knowledge": str(getattr(agent_knowledge, "__file__", "")),
            "python": sys.version.split()[0],
        }
    except Exception as exc:  # pragma: no cover - environment dependent
        return {"import_error": type(exc).__name__}


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--query-set", type=Path, default=DEFAULT_QUERY_SET)
    parser.add_argument("--backend", choices=("resolver", "brain_query"), default="resolver")
    parser.add_argument("--output", type=Path, default=None)
    args = parser.parse_args(list(argv) if argv is not None else None)
    if not str(WORKER_DIR / "lib") in sys.path:
        # Fallback only: an explicit PYTHONPATH (implementation branch) wins.
        sys.path.append(str(WORKER_DIR / "lib"))
    report = run_query_set(args.query_set, backend=args.backend)
    text = json.dumps(report, ensure_ascii=False, indent=2)
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(text + "\n", encoding="utf-8")
        print(json.dumps(report["summary"], ensure_ascii=False, indent=2))
    else:
        print(text)
    return 0 if report["summary"]["overall"] in {"PASS", "UNVERIFIED"} else 1


if __name__ == "__main__":
    raise SystemExit(main())
