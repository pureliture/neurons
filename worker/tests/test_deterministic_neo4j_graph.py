from __future__ import annotations

import copy
import json
from dataclasses import replace
from typing import Any

import pytest

from agent_knowledge.llm_brain_core.deterministic_neo4j_graph import (
    _AUTHORITY_CARDS_BY_MEMORY_IDS,
    _EPISODES_BY_IDS,
    _MATCH_EPISODE,
    _MERGE_AUTHORITY,
    _MERGE_EPISODE,
    _MERGE_SOURCE_EVENT,
    _MERGE_SOURCE_REF,
    _MERGE_STRUCTURED_RELATION,
    _LEGACY_EPISODES_BY_IDS,
    _LEGACY_SEARCH_EPISODES,
    _SCHEMA_STATEMENTS,
    _SEARCH_EPISODES,
    AuthorityEpisodeRejected,
    DETERMINISTIC_READ_DETAIL,
    DeterministicNeo4jGraphConflictError,
    DeterministicNeo4jGraphError,
    DeterministicNeo4jGraphMemoryAdapter,
)
from agent_knowledge.llm_brain_core.graph_first_resolver import GraphFirstResolver
from agent_knowledge.llm_brain_core.graph_scope import graph_group_id
from agent_knowledge.llm_brain_core.models import OntologyEpisode
from agent_knowledge.llm_brain_core.ontology import episode_from_memory_card

HASH_A = "sha256:" + "a" * 64
HASH_B = "sha256:" + "b" * 64


def _hash256(index: int) -> str:
    return "sha256:" + f"{index:064x}"


def _iso_minute(index: int) -> str:
    return f"2026-02-01T{index // 60:02d}:{index % 60:02d}:00+00:00"


class FakeResult:
    def __init__(self, rows: list[dict[str, Any]] | None = None) -> None:
        self._rows = list(rows or [])

    def single(self) -> dict[str, Any] | None:
        return self._rows[0] if self._rows else None

    def consume(self) -> None:
        return None

    def __iter__(self):
        return iter(self._rows)


class FakeTx:
    def __init__(self, driver: "FakeDriver") -> None:
        self.driver = driver

    def run(self, query: str, params: dict[str, Any] | None = None) -> FakeResult:
        params = dict(params or {})
        state = self.driver.state
        if query == _MATCH_EPISODE:
            row = state["episodes"].get((params["group_id"], params["episode_id"]))
            return FakeResult([{"content_json": row["content_json"]}] if row else [])
        if query == _AUTHORITY_CARDS_BY_MEMORY_IDS:
            wanted = set(params["memory_ids"])
            return FakeResult([
                {"authority_memory_id": key[1]}
                for key in state["cards"]
                if key[0] == params["group_id"] and key[1] in wanted
            ])
        if query == _MERGE_EPISODE:
            stored = state["episodes"].setdefault((params["group_id"], params["episode_id"]), copy.deepcopy(params))
            return FakeResult([{"content_json": stored["content_json"]}])
        if query == _MERGE_AUTHORITY:
            card_key = (params["group_id"], params["authority_memory_id"])
            revision_key = (
                params["group_id"],
                params["authority_memory_id"],
                params["authority_content_hash"],
            )
            state["cards"].setdefault(card_key, {
                "project": params["project"],
                "card_type": params["card_type"],
            })
            state["revisions"].setdefault(revision_key, {
                "project": params["project"],
                "card_type": params["card_type"],
            })
            state["episode_revision_edges"].add((params["group_id"], params["episode_id"], *revision_key[1:]))
            state["revision_card_edges"].add((revision_key, card_key))
            return FakeResult()
        if query == _MERGE_SOURCE_REF:
            key = (params["group_id"], params["source_ref_id"])
            state["source_refs"].setdefault(key, {"project": params["project"]})
            state["episode_source_ref_edges"].add((params["group_id"], params["episode_id"], params["source_ref_id"]))
            return FakeResult()
        if query == _MERGE_SOURCE_EVENT:
            key = (params["group_id"], params["source_event_id"])
            state["source_events"].setdefault(key, {"project": params["project"]})
            state["episode_source_event_edges"].add((params["group_id"], params["episode_id"], params["source_event_id"]))
            return FakeResult()
        if query == _MERGE_STRUCTURED_RELATION:
            source_key = (params["group_id"], params["source_entity_type"], params["source_canonical_key"])
            target_key = (params["group_id"], params["target_entity_type"], params["target_canonical_key"])
            state["entities"].setdefault(source_key, {})
            state["entities"].setdefault(target_key, {})
            rel_key = (source_key, target_key, params["relation_key"])
            relation = state["relations"].setdefault(rel_key, {
                "relation_type": params["relation_type"],
                "fact": params["fact"],
                "episode_ids": [],
            })
            if params["episode_id"] not in relation["episode_ids"]:
                relation["episode_ids"].append(params["episode_id"])
            return FakeResult()
        if query == _SEARCH_EPISODES:
            rows = []
            for stored in state["episodes"].values():
                if stored["group_id"] not in params["group_ids"]:
                    continue
                if params["entity_types"] and stored["entity_type"] not in params["entity_types"]:
                    continue
                if params["terms"] and not any(term in stored["search_text"] for term in params["terms"]):
                    continue
                if params["session_id_hash"] and stored.get("session_id_hash") != params["session_id_hash"]:
                    continue
                if (
                    not params["include_historical"]
                    and stored.get("currentness") not in params["allowed_currentness"]
                ):
                    continue
                observed_at = stored.get("observed_at") or ""
                episode_id = stored.get("episode_id") or ""
                if params["has_cursor"] and not (
                    observed_at < params["cursor_observed_at"]
                    or (
                        observed_at == params["cursor_observed_at"]
                        and episode_id < params["cursor_episode_id"]
                    )
                ):
                    continue
                rows.append(stored)
            rows.sort(
                key=lambda item: (item.get("observed_at") or "", item.get("episode_id") or ""),
                reverse=True,
            )
            return FakeResult([
                {
                    "content_json": item["content_json"],
                    "observed_at": item.get("observed_at") or "",
                    "episode_id": item.get("episode_id") or "",
                }
                for item in rows[: params["candidate_limit"]]
            ])
        if query == _EPISODES_BY_IDS:
            wanted = set(params["episode_ids"])
            return FakeResult([
                {"content_json": stored["content_json"]}
                for stored in state["episodes"].values()
                if stored["group_id"] in params["group_ids"] and stored["episode_id"] in wanted
            ])
        if query == _LEGACY_SEARCH_EPISODES:
            rows = []
            for key, stored in state["legacy_episodic"].items():
                if key[0] not in params["group_ids"]:
                    continue
                if len(stored.get("content_json") or "") > params["max_content_chars"]:
                    continue
                valid_at = stored.get("valid_at") or ""
                uuid = stored.get("uuid") or stored.get("episode_id") or key[1]
                if params["has_cursor"] and not (
                    valid_at < params["cursor_observed_at"]
                    or (
                        valid_at == params["cursor_observed_at"]
                        and uuid < params["cursor_episode_id"]
                    )
                ):
                    continue
                rows.append((valid_at, uuid, stored))
            rows.sort(key=lambda item: (item[0], item[1]), reverse=True)
            return FakeResult([
                {
                    "content_json": stored["content_json"],
                    "valid_at": valid_at,
                    "uuid": uuid,
                }
                for valid_at, uuid, stored in rows[: params["candidate_limit"]]
            ])
        if query == _LEGACY_EPISODES_BY_IDS:
            wanted = set(params["episode_ids"])
            return FakeResult([
                {"content_json": stored["content_json"]}
                for key, stored in state["legacy_episodic"].items()
                if key[0] in params["group_ids"] and key[1] in wanted
            ])
        if query.strip() == "RETURN 1 AS ok":
            return FakeResult([{"ok": 1}])
        raise AssertionError(f"unhandled query: {query[:120]}")


class FakeSession:
    def __init__(self, driver: "FakeDriver") -> None:
        self.driver = driver

    def __enter__(self) -> "FakeSession":
        return self

    def __exit__(self, *_args: Any) -> None:
        return None

    def run(self, query: str, params: dict[str, Any] | None = None) -> FakeResult:
        if query in _SCHEMA_STATEMENTS:
            if query not in self.driver.state["schema_statements"]:
                self.driver.state["schema_statements"].append(query)
            return FakeResult()
        return FakeTx(self.driver).run(query, params)

    def execute_write(self, callback):
        snapshot = copy.deepcopy(self.driver.state)
        try:
            return callback(FakeTx(self.driver))
        except Exception:
            self.driver.state = snapshot
            raise

    def execute_read(self, callback):
        return callback(FakeTx(self.driver))


class FakeDriver:
    def __init__(self) -> None:
        self.state = self._empty_state()
        self.closed = False

    @staticmethod
    def _empty_state() -> dict[str, Any]:
        return {
            "schema_statements": [],
            "legacy_episodic": {},
            "episodes": {},
            "cards": {},
            "revisions": {},
            "source_refs": {},
            "source_events": {},
            "entities": {},
            "relations": {},
            "episode_revision_edges": set(),
            "revision_card_edges": set(),
            "episode_source_ref_edges": set(),
            "episode_source_event_edges": set(),
        }

    def session(self, **_kwargs: Any) -> FakeSession:
        return FakeSession(self)

    def verify_connectivity(self) -> None:
        return None

    def close(self) -> None:
        self.closed = True


def _card(
    memory_id: str = "mc_deterministic_1",
    content_hash: str = HASH_A,
    *,
    project: str = "alpha",
    title: str = "Use deterministic graph writer",
    summary: str = "Store approved authority cards in Neo4j.",
    currentness: str = "current",
    valid_from: str = "2026-01-01T00:00:00+00:00",
    valid_to: str = "",
    observed_at: str = "2026-01-01T00:00:00+00:00",
    session_id_hash: str = "",
) -> dict[str, Any]:
    typed_payload: dict[str, Any] = {"decision": "Use deterministic graph writer"}
    if session_id_hash:
        typed_payload["session_id_hash"] = session_id_hash
    return {
        "memory_id": memory_id,
        "project": project,
        "brain_id": f"/project/{project}",
        "card_type": "decision",
        "title": title,
        "summary": summary,
        "typed_payload": typed_payload,
        "lifecycle_state": "accepted",
        "currentness": currentness,
        "valid_from": valid_from,
        "valid_to": valid_to,
        "observed_at": observed_at,
        "created_at": observed_at,
        "content_hash": content_hash,
        "source_refs": [{"source_ref_id": "src_decision_1"}],
        "derived_from": ["evt_source_1"],
    }


def _episode(
    memory_id: str = "mc_deterministic_1",
    content_hash: str = HASH_A,
    *,
    relations: tuple[dict[str, Any], ...] = (),
    **card_overrides: Any,
) -> OntologyEpisode:
    card = _card(memory_id, content_hash, **card_overrides)
    project = str(card["project"])
    episode = episode_from_memory_card(card, project=project)
    if not relations:
        return episode
    return OntologyEpisode.from_payload(
        event_id=episode.event_id,
        entity_type=episode.entity_type,
        natural_id=episode.natural_id,
        payload=episode.payload,
        lifecycle_state=episode.lifecycle_state,
        currentness=episode.currentness,
        source_event_ids=episode.source_event_ids,
        source_ref_ids=episode.source_ref_ids,
        valid_from=episode.valid_from,
        valid_to=episode.valid_to,
        observed_at=episode.observed_at,
        reference_time=episode.reference_time,
        ontology_version=episode.ontology_version,
        extractor_version=episode.extractor_version,
        relations=relations,
    )


def _adapter() -> tuple[DeterministicNeo4jGraphMemoryAdapter, FakeDriver]:
    driver = FakeDriver()
    return DeterministicNeo4jGraphMemoryAdapter(driver=driver), driver


def _store_for(card: dict[str, Any]):
    class Store:
        def graph_projection_health(self, project, *, as_of=None, steward_only=False): return {"unprojected": False, "projection_lag_ms": 0}
        def list_authorized_cards(self, **kwargs): return [card] if card["memory_id"] in set(kwargs.get("memory_ids") or []) else []

    return Store()


def test_upsert_replay_is_idempotent_and_uses_authority_revision_identity():
    adapter, driver = _adapter()
    episode = _episode()

    assert adapter.upsert_episode(episode) == "inserted"
    first = copy.deepcopy(driver.state)
    assert adapter.upsert_episode(episode) == "duplicate"

    assert driver.state["episodes"] == first["episodes"]
    assert len(driver.state["episodes"]) == 1
    assert len(driver.state["cards"]) == 1
    assert len(driver.state["revisions"]) == 1
    revision_key = next(iter(driver.state["revisions"]))
    assert revision_key[1:] == ("mc_deterministic_1", HASH_A)
    assert len(driver.state["episode_revision_edges"]) == 1
    assert len(driver.state["revision_card_edges"]) == 1
    assert len(driver.state["schema_statements"]) == len(_SCHEMA_STATEMENTS)


def test_same_episode_identity_with_different_content_is_conflict_and_rolls_back():
    adapter, driver = _adapter()
    episode = _episode()
    assert adapter.upsert_episode(episode) == "inserted"
    key = next(iter(driver.state["episodes"]))
    stored = driver.state["episodes"][key]
    tampered = dict(json.loads(stored["content_json"]))
    tampered["event_id"] = "evt:tampered"
    stored["content_json"] = json.dumps(tampered, sort_keys=True)
    before = copy.deepcopy(driver.state)

    with pytest.raises(DeterministicNeo4jGraphConflictError):
        adapter.upsert_episode(episode)

    assert driver.state == before
    assert len(driver.state["episodes"]) == 1


def test_revision_nodes_separate_authority_entity_from_content_revision():
    adapter, driver = _adapter()
    first = _episode(content_hash=HASH_A)
    second = _episode(content_hash=HASH_B, summary="Revised authority card summary.")

    assert adapter.upsert_episode(second) == "inserted"
    assert adapter.upsert_episode(first) == "inserted"

    assert len(driver.state["episodes"]) == 2
    assert len(driver.state["cards"]) == 1
    assert len(driver.state["revisions"]) == 2
    assert len(driver.state["episode_revision_edges"]) == 2
    assert len(driver.state["revision_card_edges"]) == 2


def test_read_contract_and_resolver_join_metadata_remain_available():
    adapter, _driver = _adapter()
    episode = _episode()
    assert adapter.upsert_episode(episode) == "inserted"

    result = adapter.search_context(
        brain_id="/project/alpha",
        query="deterministic writer",
        limit=5,
    )
    assert result.status == "available"
    assert DETERMINISTIC_READ_DETAIL in result.details
    assert [item.episode_id for item in result.episodes] == [episode.episode_id]
    returned = result.episodes[0]
    assert returned.payload["authority_memory_id"] == "mc_deterministic_1"
    assert returned.payload["content_hash"] == HASH_A

    card = _card()
    card["source"] = "graph_card"
    card["authority_source"] = "postgres"

    payload = GraphFirstResolver(_store_for(card), adapter).resolve(
        project="alpha",
        query="deterministic writer",
    )
    metadata = payload["metadata"]
    assert metadata["graph_status"] == "available"
    assert metadata["retrieval_path"] == "graph_neo4j"
    assert metadata["fallback_used"] is False
    assert metadata["authority_join_status"] == "verified"
    assert payload["items"][0]["id"] == "mc_deterministic_1"


def test_get_episodes_by_ids_preserves_requested_order_and_empty_input():
    adapter, _driver = _adapter()
    first = _episode("mc_deterministic_1", HASH_A)
    second = _episode("mc_deterministic_2", HASH_B, title="Second decision")
    adapter.upsert_episode(first)
    adapter.upsert_episode(second)

    assert adapter.get_episodes_by_ids([], brain_id="/project/alpha") == ()
    rows = adapter.get_episodes_by_ids(
        [second.episode_id, first.episode_id, second.episode_id],
        brain_id="/project/alpha",
    )
    assert [item.episode_id for item in rows] == [second.episode_id, first.episode_id]
    scoped = adapter.get_episodes_by_ids(
        [first.episode_id],
        brain_id="/project/alpha",
        entity_types=["Task"],
    )
    assert scoped == ()


def test_missing_authority_metadata_and_invalid_content_hash_are_rejected():
    adapter, driver = _adapter()
    episode = _episode()
    payload = dict(episode.payload)
    payload.pop("authority_memory_id")
    rejected = OntologyEpisode.from_payload(
        event_id=episode.event_id,
        entity_type=episode.entity_type,
        natural_id=episode.natural_id,
        payload=payload,
        lifecycle_state=episode.lifecycle_state,
        currentness=episode.currentness,
        observed_at=episode.observed_at,
    )
    with pytest.raises(AuthorityEpisodeRejected, match="authority_memory_id_missing"):
        adapter.upsert_episode(rejected)

    bad_card = _card()
    bad_card["content_hash"] = "not-a-sha256"
    with pytest.raises((AuthorityEpisodeRejected, ValueError)):
        adapter.upsert_episode(episode_from_memory_card(bad_card, project="alpha"))
    assert driver.state["episodes"] == {}


def test_structured_relation_endpoints_use_normalized_keys_without_content_hash_resolution():
    adapter, driver = _adapter()
    relation = {
        "source": "  Neo4j   Graph ",
        "target": "Authority Card",
        "type": "stores",
        "fact": "Neo4j stores approved card revisions.",
    }
    episode = _episode(relations=(relation,))

    assert adapter.upsert_episode(episode) == "inserted"
    assert adapter.upsert_episode(episode) == "duplicate"

    assert len(driver.state["entities"]) == 2
    keys = set(driver.state["entities"])
    assert any(key[2] == "neo4j graph" for key in keys)
    assert len(driver.state["relations"]) == 1
    stored_relation = next(iter(driver.state["relations"].values()))
    assert stored_relation["episode_ids"] == [episode.episode_id]


def test_backend_error_is_explicit_for_get_and_error_status_for_search():
    class FailingDriver(FakeDriver):
        def session(self, **_kwargs):
            raise RuntimeError("backend down")

    adapter = DeterministicNeo4jGraphMemoryAdapter(driver=FailingDriver())
    result = adapter.search_context(brain_id="/project/alpha", query="anything")
    assert result.status == "error"
    assert result.details == ("deterministic_neo4j_read_failed",)
    with pytest.raises(DeterministicNeo4jGraphError):
        adapter.get_episodes_by_ids(["episode:x"], brain_id="/project/alpha")


def test_default_read_filters_noncurrent_authority_revision():
    adapter, _driver = _adapter()
    old = _episode(content_hash=HASH_A, currentness="superseded")
    current = _episode(content_hash=HASH_B, summary="Revised authority card summary.")
    adapter.upsert_episode(old)
    adapter.upsert_episode(current)

    result = adapter.search_context(
        brain_id="/project/alpha",
        query="authority",
        limit=10,
    )
    assert result.status == "available"
    assert [item.content_hash for item in result.episodes] == [current.content_hash]

    historical = adapter.search_context(
        brain_id="/project/alpha",
        query="authority",
        limit=10,
        include_historical=True,
    )
    assert {item.content_hash for item in historical.episodes} == {old.content_hash, current.content_hash}

    empty_query = adapter.search_context(brain_id="/project/alpha", query="", limit=10)
    assert empty_query.status == "available"
    assert empty_query.episodes


def test_as_of_read_includes_superseded_episode_valid_at_that_instant():
    adapter, _driver = _adapter()
    superseded = _episode(
        "mc_as_of_superseded",
        _hash256(700),
        currentness="superseded",
        valid_from="2026-01-01T00:00:00+00:00",
        valid_to="2026-02-01T00:00:00+00:00",
        observed_at="2026-01-01T00:00:00+00:00",
    )
    assert adapter.upsert_episode(superseded) == "inserted"

    result = adapter.search_context(
        brain_id="/project/alpha",
        query="deterministic",
        limit=10,
        as_of="2026-01-15T00:00:00+00:00",
        include_historical=False,
    )

    assert result.status == "available"
    assert [item.episode_id for item in result.episodes] == [superseded.episode_id]

    outside_validity = adapter.search_context(
        brain_id="/project/alpha",
        query="deterministic",
        limit=10,
        as_of="2026-02-15T00:00:00+00:00",
        include_historical=False,
    )
    assert outside_validity.status == "available"
    assert outside_validity.episodes == ()


def test_default_read_preserves_conflicted_but_excludes_superseded_and_retired():
    adapter, _driver = _adapter()
    episodes = [
        _episode("mc_default_current", _hash256(701), currentness="current"),
        _episode("mc_default_conflicted", _hash256(702), currentness="conflicted"),
        _episode("mc_default_superseded", _hash256(703), currentness="superseded"),
        _episode("mc_default_retired", _hash256(704), currentness="retired"),
    ]
    for episode in episodes:
        assert adapter.upsert_episode(episode) == "inserted"

    result = adapter.search_context(
        brain_id="/project/alpha",
        query="deterministic",
        limit=10,
    )

    assert result.status == "available"
    memory_ids = {item.payload["authority_memory_id"] for item in result.episodes}
    assert memory_ids == {"mc_default_current", "mc_default_conflicted"}


def test_authority_memory_ids_present_uses_exact_current_project_scope():
    adapter, _driver = _adapter()
    alpha = _episode(project="alpha")
    beta = _episode(project="beta")
    adapter.upsert_episode(alpha)
    adapter.upsert_episode(beta)

    alpha_id = alpha.payload["authority_memory_id"]
    beta_id = beta.payload["authority_memory_id"]

    assert adapter.authority_memory_ids_present([alpha_id, beta_id], brain_id="/project/alpha") == frozenset({alpha_id})
    assert adapter.authority_memory_ids_present([alpha_id, beta_id], brain_id="/project/beta") == frozenset({beta_id})
    assert adapter.authority_memory_ids_present([], brain_id="/project/alpha") == frozenset()


def test_project_group_isolation_for_write_and_read():
    adapter, driver = _adapter()
    alpha = _episode(project="alpha")
    beta = _episode(project="beta")
    adapter.upsert_episode(alpha)
    adapter.upsert_episode(beta)

    alpha_result = adapter.search_context(brain_id="/project/alpha", query="deterministic", limit=10)
    beta_result = adapter.search_context(brain_id="/project/beta", query="deterministic", limit=10)
    assert [item.episode_id for item in alpha_result.episodes] == [alpha.episode_id]
    assert [item.episode_id for item in beta_result.episodes] == [beta.episode_id]
    assert adapter.get_episodes_by_ids([beta.episode_id], brain_id="/project/alpha") == ()
    assert len({key[0] for key in driver.state["episodes"]}) == 2


def test_legacy_episodic_read_is_pg_authority_verified_without_graphiti_restore():
    adapter, driver = _adapter()
    legacy = _episode()
    group_id = graph_group_id("/project/alpha")
    driver.state["legacy_episodic"][(group_id, legacy.episode_id)] = {
        "content_json": json.dumps(legacy.to_dict(), ensure_ascii=True, sort_keys=True, separators=(",", ":")),
        "valid_at": legacy.valid_from,
        "episode_id": legacy.episode_id,
        "uuid": legacy.episode_id,
    }

    result = adapter.search_context(brain_id="/project/alpha", query="deterministic writer", limit=5)
    assert result.status == "available"
    assert "legacy_episodic_read" in result.details
    assert [item.episode_id for item in result.episodes] == [legacy.episode_id]
    assert adapter.get_episodes_by_ids([legacy.episode_id], brain_id="/project/alpha") == (legacy,)

    card = _card()
    card["source"] = "graph_card"
    card["authority_source"] = "postgres"

    payload = GraphFirstResolver(_store_for(card), adapter).resolve(project="alpha", query="deterministic writer")
    assert payload["metadata"]["graph_status"] == "available"
    assert payload["metadata"]["retrieval_path"] == "graph_neo4j"
    assert payload["metadata"]["authority_join_status"] == "verified"
    assert payload["items"][0]["id"] == "mc_deterministic_1"


def test_late_old_revision_does_not_hide_latest_pg_authority_card():
    adapter, driver = _adapter()
    latest = _episode(content_hash=HASH_B, summary="Latest authority revision.")
    old = _episode(content_hash=HASH_A, summary="Old authority revision.")

    assert adapter.upsert_episode(latest) == "inserted"
    assert adapter.upsert_episode(old) == "inserted"
    assert (len(driver.state["episodes"]), len(driver.state["revisions"]), len(driver.state["episode_revision_edges"])) == (2, 2, 2)

    assert adapter.upsert_episode(old) == "duplicate"
    assert (len(driver.state["episodes"]), len(driver.state["revisions"]), len(driver.state["episode_revision_edges"])) == (2, 2, 2)

    latest_card = _card(content_hash=HASH_B, summary="Latest authority revision.")
    latest_card["source"] = "graph_card"
    latest_card["authority_source"] = "postgres"

    payload = GraphFirstResolver(_store_for(latest_card), adapter).resolve(project="alpha", query="authority revision")
    assert payload["items"][0]["id"] == latest_card["memory_id"]
    assert payload["metadata"]["retrieval_path"] == "graph_neo4j"
    assert payload["metadata"]["authority_join_status"] == "mismatch"
    assert payload["metadata"]["fallback_used"] is False


def test_late_lifecycle_snapshot_cannot_overwrite_immutable_revision_identity():
    adapter, driver = _adapter()
    current_snapshot = _episode(content_hash=HASH_A, currentness="current")
    demoted_snapshot = _episode(content_hash=HASH_A, currentness="superseded")

    assert adapter.upsert_episode(demoted_snapshot) == "inserted"
    assert adapter.upsert_episode(current_snapshot) == "inserted"

    assert (len(driver.state["episodes"]), len(driver.state["revisions"])) == (2, 1)
    revision = next(iter(driver.state["revisions"].values()))
    assert revision == {"project": "alpha", "card_type": "decision"}
    assert len(driver.state["episode_revision_edges"]) == 2


def test_schema_and_write_results_are_consumed_before_durable_outcome(monkeypatch):
    consumed = []
    monkeypatch.setattr(FakeResult, "consume", lambda self: consumed.append(1))
    adapter, driver = _adapter()
    relation = {"source": "PostgreSQL", "target": "Neo4j", "type": "projects_to", "fact": "PostgreSQL authority cards project to Neo4j."}
    episode = _episode(relations=(relation,))

    assert adapter.upsert_episode(episode) == "inserted"
    assert len(consumed) == len(_SCHEMA_STATEMENTS) + 4
    assert driver.state["relations"]


def test_session_scope_filter_is_applied_before_candidate_limit():
    adapter, _driver = _adapter()
    target_session = _hash256(1000)
    other_session = _hash256(2000)
    target = _episode(
        "mc_session_target",
        _hash256(1),
        session_id_hash=target_session,
    )
    assert adapter.upsert_episode(target) == "inserted"
    for index in range(205):
        observed_at = _iso_minute(index)
        filler = _episode(
            f"mc_session_filler_{index}",
            _hash256(100 + index),
            session_id_hash=other_session,
            valid_from=observed_at,
            observed_at=observed_at,
        )
        assert adapter.upsert_episode(filler) == "inserted"

    result = adapter.search_context(
        brain_id="/project/alpha",
        query="deterministic",
        limit=10,
        session_id_hash=target_session,
    )

    assert result.status == "available"
    assert [item.episode_id for item in result.episodes] == [target.episode_id]


def test_as_of_scope_keyset_paginates_past_newer_mismatches():
    adapter, _driver = _adapter()
    target = _episode(
        "mc_as_of_target",
        _hash256(301),
    )
    assert adapter.upsert_episode(target) == "inserted"
    for index in range(205):
        observed_at = _iso_minute(index)
        filler = _episode(
            f"mc_as_of_filler_{index}",
            _hash256(400 + index),
            valid_from=observed_at,
            observed_at=observed_at,
        )
        assert adapter.upsert_episode(filler) == "inserted"

    result = adapter.search_context(
        brain_id="/project/alpha",
        query="deterministic",
        limit=10,
        as_of="2026-01-15T00:00:00+00:00",
        include_historical=True,
    )

    assert result.status == "available"
    assert [item.episode_id for item in result.episodes] == [target.episode_id]


def test_metadata_first_hybrid_adapter_roundtrip_through_deterministic_graph():
    from agent_knowledge.llm_brain_core.hybrid_graph import (
        InMemoryHybridTextMirror,
        MetadataFirstHybridGraphAdapter,
        metadata_first_episode,
    )

    graph, driver = _adapter()
    adapter = MetadataFirstHybridGraphAdapter(graph, text_mirror=InMemoryHybridTextMirror())
    relation = {
        "source": "PostgreSQL",
        "target": "Neo4j",
        "type": "projects_to",
        "fact": "PostgreSQL authority cards project to Neo4j.",
    }
    with_relation = _episode(
        "mc_metadata_relation",
        HASH_A,
        relations=(relation,),
        title="Metadata relation decision",
    )
    plain = _episode(
        "mc_metadata_plain",
        HASH_B,
        title="Metadata plain decision",
    )

    assert adapter.upsert_episode(with_relation) == "inserted"
    assert adapter.upsert_episode(with_relation) == "duplicate"
    assert adapter.upsert_episode(plain) == "inserted"

    result = adapter.search_context(
        brain_id="/project/alpha",
        query="relation",
        limit=10,
    )
    assert result.status == "available"
    assert [item.episode_id for item in result.episodes] == [with_relation.episode_id]
    assert "metadata_first_hybrid" in result.details

    exact = adapter.get_episodes_by_ids(
        [with_relation.episode_id, plain.episode_id],
        brain_id="/project/alpha",
    )
    assert [item.episode_id for item in exact] == [with_relation.episode_id, plain.episode_id]
    assert exact[0] == metadata_first_episode(with_relation)
    assert exact[1] == metadata_first_episode(plain)
    assert exact[0].payload["metadata_first"] is True
    assert exact[0].relations[0]["source_relation_hash"].startswith("sha256:")
    assert "source" not in exact[0].relations[0]
    assert driver.state["relations"] == {}


def test_metadata_first_hybrid_adapter_rejects_tampered_graph_payload_hash(monkeypatch):
    import agent_knowledge.llm_brain_core.hybrid_graph as hybrid_graph

    graph, driver = _adapter()
    original_metadata_first_episode = hybrid_graph.metadata_first_episode

    def tampered_metadata_first_episode(episode: OntologyEpisode) -> OntologyEpisode:
        metadata_episode = original_metadata_first_episode(episode)
        payload = dict(metadata_episode.payload)
        payload["graph_payload_hash"] = HASH_B
        return replace(metadata_episode, payload=payload)

    monkeypatch.setattr(
        hybrid_graph,
        "metadata_first_episode",
        tampered_metadata_first_episode,
    )
    adapter = hybrid_graph.MetadataFirstHybridGraphAdapter(graph)

    with pytest.raises(AuthorityEpisodeRejected, match="authority_episode_revision_integrity_mismatch"):
        adapter.upsert_episode(_episode("mc_metadata_tampered", HASH_A))
    assert driver.state["episodes"] == {}
