from __future__ import annotations

import base64
import json
import sys
from types import SimpleNamespace

import pytest
from pydantic import ValidationError
from agent_knowledge.mcp_payload import tool_result_bytes
from agent_knowledge.couchdb_source.document_model import sha256_hash
from agent_knowledge.public_safe_util import public_safe_text
from agent_knowledge.session_memory.transcript_model import TRUNCATED_TEXT_MARKER

import agent_knowledge.llm_brain_core.graph_first_resolver as resolver_module
from agent_knowledge.llm_brain_core.graph_first_resolver import (
    GraphFirstResolver,
    _ResolveRequest,
    _segment_excerpt,
    _shrink_card,
)


HASH_A = "sha256:" + "a" * 64
HASH_B = "sha256:" + "b" * 64


def _card(memory_id: str = "mem_a", content_hash: str = HASH_A, card_type: str = "decision") -> dict:
    return {"memory_id": memory_id, "project": "neurons", "card_type": card_type, "title": "결정", "summary": "PostgreSQL을 권위 저장소로 사용", "typed_payload": {"decision": "PostgreSQL 사용"}, "currentness": "current", "content_hash": content_hash}


def _episode(memory_id: str = "mem_a", content_hash: str = HASH_A):
    return SimpleNamespace(payload={"authority_memory_id": memory_id, "content_hash": content_hash})


class Store:
    def __init__(self, cards=None, *, unprojected=False, calls=None, failure=None, evidence=None,
                 context_cards=None):
        self.cards = list(cards or [_card()])
        self.context_cards = list(context_cards) if context_cards is not None else None
        self.unprojected = unprojected
        self.calls = calls if calls is not None else []
        self.failure = failure
        self.evidence = evidence if evidence is not None else {"edges": [], "truncated": False}

    def graph_projection_health(self, project, *, as_of=None, steward_only=False):
        assert steward_only is True
        self.calls.append("health")
        if self.failure == "health":
            raise RuntimeError("database down")
        return {"unprojected": self.unprojected, "projection_lag_ms": 42 if self.unprojected else None}

    def list_authorized_cards(self, **kwargs):
        assert kwargs["steward_only"] is True
        self.calls.append(("list", kwargs.get("memory_ids")))
        if self.failure == "list":
            raise RuntimeError("database down")
        wanted = kwargs.get("memory_ids")
        cards = self.cards if wanted is None else [c for c in self.cards if c["memory_id"] in wanted]
        if wanted is None:
            cards = [c for c in sorted(cards, key=lambda c: c["memory_id"])
                     if c["memory_id"] > (kwargs.get("after_memory_id") or "")]
        return cards[:kwargs.get("limit", 100)]

    def list_context_cards(self, **kwargs):
        assert kwargs["steward_only"] is True
        self.calls.append(("context", kwargs))
        if self.failure == "context":
            raise RuntimeError("database down")
        return list(self.context_cards or self.cards)[:kwargs.get("limit", 100)]

    def hybrid_search(self, **kwargs):
        assert kwargs["steward_only"] is True
        self.calls.append("hybrid")
        if self.failure == "hybrid":
            raise RuntimeError("database down")
        return self.cards

    def read_authorized_evidence(self, **kwargs):
        self.calls.append(("evidence", kwargs))
        if self.failure == "evidence":
            raise RuntimeError("database down")
        return {"root_hashes": {c["memory_id"]: c["content_hash"] for c in self.cards
                                if c["memory_id"] in kwargs["root_memory_ids"]}, **self.evidence}


class Graph:
    def __init__(self, episodes=(), status="available", calls=None):
        self.episodes, self.status = tuple(episodes), status
        self.calls = calls if calls is not None else []

    def search_context(self, **kwargs):
        self.calls.append("graph")
        assert kwargs["brain_id"] == "/project/neurons"
        return SimpleNamespace(status=self.status, episodes=self.episodes)


class SessionMemoryStore(Store):
    def search_session_chunks(self, *_args, **_kwargs):
        return []


def _segment_body(index: int, *, marker: str | None = None, marker_at_end: bool = False) -> str:
    prefix = f"한국어 segment {index} English body: "
    filler = "한글 English 본문 "
    body = prefix
    target_bytes = 4096
    if marker is None:
        while len((body + filler).encode("utf-8")) <= target_bytes:
            body += filler
        body += "x" * (target_bytes - len(body.encode("utf-8")))
        return body

    content_bytes = target_bytes - len((body + marker).encode("utf-8"))
    repetitions = max(1, content_bytes // len(filler.encode("utf-8")))
    if marker_at_end:
        return body + filler * repetitions + marker
    left = filler * (repetitions // 2)
    right = filler * (repetitions - repetitions // 2)
    return body + left + marker + right


def _segment_hit(index: int, body: str | None = None) -> dict:
    segment_body = body if body is not None else _segment_body(index)
    text = (
        "# session-memory synthetic project\n"
        f"session_id_hash: sha256:{index:064x}\n"
        f"segment: {index} turns {index * 2}-{index * 2 + 1}\n"
        "## conversation\n"
        "## Transcript\n"
        f"{segment_body}"
    )
    return {
        "memory_id": f"segment-{index}",
        "summary": text,
        "content_hash": sha256_hash(text),
        "score": 0.99 - index * 0.01,
        "currentness": "current",
        "segment_turn_range": {"start": index * 2, "end": index * 2 + 1},
    }


def _segment_resolver(hits: list[dict], *, cards=None, episodes=()):
    return GraphFirstResolver(
        SessionMemoryStore(cards=cards),
        Graph(episodes),
        lambda _query: [0.1, 0.2],
        session_memory_search=lambda _query, _project: hits,
    )


def _memory_fetch_hit(body: str) -> dict:
    chunk_id = "seg_" + "a" * 52 + "b" * 8
    text = (
        "# session-memory synthetic project\n"
        "session_id_hash: sha256:" + "a" * 64 + "\n"
        "segment: 0 turns 1-2\n"
        "## conversation\n"
        "## Transcript\n"
        f"{body}"
    )
    return {
        "memory_id": chunk_id,
        "summary": text,
        "content_hash": sha256_hash(text),
        "score": 0.9,
        "currentness": "current",
        "segment_turn_range": {"start": 1, "end": 2},
    }


def _public_memory_body(hit: dict) -> str:
    body = resolver_module._session_chunk_body(hit["summary"].strip())
    return resolver_module._safe(body, len(body) + 1)


def test_query_is_graph_first_then_authority_join_and_preserves_graph_order():
    calls = []
    store = Store(cards=[_card("mem_b", HASH_B), _card("mem_a", HASH_A)], calls=calls)
    graph = Graph([_episode("mem_a", HASH_A), _episode("mem_b", HASH_B)], calls=calls)

    result = GraphFirstResolver(store, graph).resolve(project="neurons", query="authority")

    assert calls == ["graph", "health", ("list", ["mem_a", "mem_b"])]
    assert [item["id"] for item in result["items"]] == ["mem_a", "mem_b"]
    assert result["metadata"] == {
        "retrieval_path": "graph_neo4j", "graph_status": "available", "authority_join_status": "verified",
        "fallback_used": False, "projection_lag_ms": None, "has_more": False,
        "session_memory_merged": False,
        "freshness": {
            "projection_lag_ms": None, "unprojected_cards": False, "session_memory_available": False,
            "session_memory_last_built_at": None, "session_memory_last_observed_at": None,
            "session_memory_pending_chunks": None, "session_memory_pending_sessions": None,
        },
        "sources": {"graph_card": 2, "session_memory": 0},
        "temporal_coverage": {"items": 2, "with_observed_at": 0, "unknown_age": 2, "anomalous_time": 0},
    }
    assert all(item["source"] == "graph_card" for item in result["items"])


def test_authority_join_uses_payload_card_hash_not_episode_hash():
    episode = SimpleNamespace(
        payload={"authority_memory_id": "mem_a", "content_hash": HASH_A},
        content_hash=HASH_B,
    )

    result = GraphFirstResolver(Store(), Graph([episode])).resolve(project="neurons", query="authority")

    assert [item["id"] for item in result["items"]] == ["mem_a"]
    assert result["metadata"]["authority_join_status"] == "verified"


def test_unprojected_graph_keeps_verified_graph_order_and_supplements_from_pgvector():
    calls = []
    store = Store(cards=[_card("mem_a", HASH_A), _card("mem_b", HASH_B)], unprojected=True, calls=calls)
    # The PG scorer supplies finite scores; this test isolates graph/PG ordering.
    for card in store.cards:
        card["semantic_score"] = 0.9
    graph = Graph([_episode()], calls=calls)
    embedded = []

    result = GraphFirstResolver(store, graph, lambda query: embedded.append(query) or [0.1, 0.2]).resolve(project="neurons", query="x")

    assert calls == ["graph", "health", ("list", ["mem_a"]), "hybrid", ("list", ["mem_a", "mem_b"])]
    assert embedded == ["x"]
    assert [item["id"] for item in result["items"]] == ["mem_a", "mem_b"]
    assert result["metadata"]["retrieval_path"] == "graph_neo4j"
    assert result["metadata"]["graph_status"] == "projection_lag"
    assert result["metadata"]["fallback_used"] is True


def test_healthy_empty_fully_projected_stays_empty_without_fallback():
    calls = []
    result = GraphFirstResolver(Store(calls=calls), Graph([], calls=calls), lambda _: [0.1]).resolve(project="neurons", query="none")

    assert calls == ["graph", "health"]
    assert result["items"] == []
    assert result["metadata"]["retrieval_path"] == "graph_neo4j"


def test_missing_and_mismatched_graph_keys_are_excluded_without_false_fallback():
    store = Store()
    graph = Graph([_episode(), SimpleNamespace(payload={}), _episode("mem_a", HASH_B)])

    result = GraphFirstResolver(store, graph, lambda _: [0.1]).resolve(project="neurons", query="x")

    assert [item["id"] for item in result["items"]] == ["mem_a"]
    assert result["metadata"]["authority_join_status"] == "mismatch"
    assert result["metadata"]["fallback_used"] is False


@pytest.mark.parametrize("expires_at", ["2020-01-01T00:00:00Z", "not-a-timestamp"])
def test_expired_or_invalid_status_graph_hit_is_filtered_before_authority_join(expires_at):
    card = _card("mem_expired_status", HASH_A, card_type="status")
    card["typed_payload"] = {"expires_at": expires_at}
    episode = SimpleNamespace(payload={
        "authority_memory_id": "mem_expired_status",
        "content_hash": HASH_A,
        "card_type": "status",
        "typed_payload": {"expires_at": expires_at},
    })

    result = GraphFirstResolver(Store(cards=[card]), Graph([episode])).resolve(project="neurons", query="x")

    assert result["items"] == []
    assert result["metadata"]["retrieval_path"] == "graph_neo4j"
    assert result["metadata"]["authority_join_status"] == "verified"
    assert result["metadata"]["fallback_used"] is False


def test_unexpired_status_graph_hit_still_joins_authority_card():
    card = _card("mem_live_status", HASH_A, card_type="status")
    card["typed_payload"] = {"expires_at": "2999-01-01T00:00:00Z"}
    episode = SimpleNamespace(payload={
        "authority_memory_id": "mem_live_status",
        "content_hash": HASH_A,
        "card_type": "status",
        "typed_payload": {"expires_at": "2999-01-01T00:00:00Z"},
    })

    result = GraphFirstResolver(Store(cards=[card]), Graph([episode])).resolve(project="neurons", query="x")

    assert [item["id"] for item in result["items"]] == ["mem_live_status"]
    assert result["metadata"]["authority_join_status"] == "verified"


def test_expired_legacy_status_does_not_degrade_mixed_authority_join():
    valid = _card("mem_valid_decision", HASH_B, card_type="decision")
    expired_status = _card("mem_expired_status", HASH_A, card_type="status")
    episodes = [
        _episode("mem_valid_decision", HASH_B),
        SimpleNamespace(payload={
            "authority_memory_id": "mem_expired_status",
            "content_hash": HASH_A,
            "card_type": "status",
            "typed_payload": {"expires_at": "2020-01-01T00:00:00Z"},
        }),
    ]

    result = GraphFirstResolver(Store(cards=[valid, expired_status]), Graph(episodes)).resolve(project="neurons", query="x")

    assert [item["id"] for item in result["items"]] == ["mem_valid_decision"]
    assert result["metadata"]["authority_join_status"] == "verified"
    assert result["metadata"]["fallback_used"] is False


def test_missing_embedder_and_database_failure_are_explicit_not_empty_success():
    unavailable = GraphFirstResolver(Store(), None).resolve(project="neurons", query="x")
    assert unavailable["metadata"]["retrieval_path"] == "none"
    assert unavailable["error_code"] == "embedding_unavailable"

    failed = GraphFirstResolver(Store(failure="list"), Graph([_episode()])).resolve(project="neurons", query="x")
    assert failed["metadata"]["authority_join_status"] == "unavailable"
    assert failed["error_code"] == "authority_store_unavailable"

    no_store = GraphFirstResolver(None, Graph([_episode()])).resolve(project="neurons", query="x")
    assert no_store["metadata"]["graph_status"] == "unavailable"
    assert no_store["error_code"] == "authority_store_unavailable"


def test_invalid_as_of_fails_closed():
    resolver = GraphFirstResolver(Store(), Graph([]))
    with pytest.raises(ValidationError):
        resolver.resolve(project="neurons", query="x", as_of="2026/09/05")


def test_utc_date_as_of_normalizes_to_midnight_and_slim_guardrails_field_is_kept():
    request = _ResolveRequest(project="neurons", mode="list", as_of="2026-09-05")
    result = GraphFirstResolver(Store()).resolve(project="neurons", mode="list")

    assert request.as_of == "2026-09-05T00:00:00+00:00"
    assert result["active_guardrails"] == []


def test_context_uses_preselected_current_work_decision_status_and_guardrail():
    task = _card("mem_task", card_type="task")
    task["typed_payload"] = {"task_state": "Finish latest work", "next_action": "Run tests"}
    decision = _card("mem_decision", card_type="decision")
    decision["typed_payload"] = {"decision": "Use the approved current design"}
    status = _card("mem_status", card_type="status")
    status["typed_payload"] = {"status_value": "blocked pending verification"}
    guardrail = _card("mem_guardrail", card_type="preference")
    guardrail["typed_payload"] = {"rule": "Keep proposal writes review-only", "scope": "neurons"}
    old_preference = _card("mem_old_preference", card_type="preference")
    old_preference["summary"] = "old preference " * 700
    old_preference["typed_payload"] = {"rule": "old preference " * 700, "scope": "general"}
    selected = [task, decision, status, guardrail, old_preference]
    store = Store(cards=[old_preference, task, decision, status, guardrail], context_cards=selected)

    result = GraphFirstResolver(store).resolve(
        project="neurons", query="latest task decision", mode="context", limit=4,
    )

    assert result.get("error_code") is None, result
    context_call = next(call for call in store.calls if call[0] == "context")
    assert context_call[1]["query"] == "latest task decision"
    assert context_call[1]["limit"] == 5
    assert [item["id"] for item in result["items"]] == [
        "mem_task", "mem_decision", "mem_status", "mem_guardrail",
    ]
    assert result["tasks"][0]["task"] == "Finish latest work"
    assert result["decisions"][0]["decision"] == "Use the approved current design"
    assert result["statuses"][0]["status"] == "blocked pending verification"
    assert result["active_guardrails"] == ["Keep proposal writes review-only"]
    assert tool_result_bytes(result) <= 4096


def test_list_keeps_stable_memory_id_keyset_contract_after_context_split():
    cards = [_card("mem_b", HASH_B), _card("mem_a", HASH_A)]
    store = Store(cards=cards)
    resolver = GraphFirstResolver(store)

    first = resolver.resolve(project="neurons", mode="list", limit=1)
    second = resolver.resolve(
        project="neurons", mode="list", limit=1, cursor=first["next_cursor"],
    )

    assert [item["id"] for item in first["items"] + second["items"]] == ["mem_a", "mem_b"]
    assert [call[0] for call in store.calls if isinstance(call, tuple)] == ["list", "list"]


def test_query_mode_rejects_missing_or_whitespace_query():
    resolver = GraphFirstResolver(Store(), Graph([]))
    with pytest.raises(ValidationError, match="non-empty query"):
        resolver.resolve(project="neurons")
    with pytest.raises(ValidationError, match="non-empty query"):
        resolver.resolve(project="neurons", query=" \t ")


def test_single_unicode_item_fits_final_default_json_with_cursor_and_keeps_identity(monkeypatch):
    monkeypatch.setattr(resolver_module, "_MAX_BYTES", 4096)
    cards = [_card("mem_a", HASH_A), _card("mem_b", HASH_B)]
    cards[0]["title"] = "한글😀" * 2000
    cards[0]["summary"] = "근거😀" * 2000
    cards[0]["typed_payload"] = {"decision": "결정😀" * 2000, "rationale": "이유😀" * 2000}

    result = GraphFirstResolver(Store(cards=cards)).resolve(project="neurons", mode="list", limit=1)

    # Bodies are never truncated; a single oversized item is still returned whole
    # and the cursor carries the remaining cards.
    assert len(__import__("json").dumps(result, ensure_ascii=False).encode("utf-8")) > 4096
    assert result["next_cursor"] is not None
    assert result["items"][0]["id"] == "mem_a"
    assert result["items"][0]["summary"] == cards[0]["summary"]
    assert result["items"][0]["content_hash"] == HASH_A


def test_fallback_uses_query_text_to_rank_equally_embedded_authorized_cards():
    class TextRankingStore(Store):
        def hybrid_search(self, **kwargs):
            assert kwargs["steward_only"] is True
            assert kwargs["project"] == "neurons"
            assert kwargs["text_query"] == "postgres authority"
            # The PG hybrid scorer ranks the lexical match ahead of a vector tie.
            return [self.cards[1], self.cards[0]]

    cards = [_card("mem_a", HASH_A), _card("mem_b", HASH_B)]
    cards[0]["title"] = "unrelated topic"
    cards[1]["title"] = "postgres authority"
    result = GraphFirstResolver(TextRankingStore(cards=cards), None, lambda _: [0.1]).resolve(
        project="neurons", query="postgres authority", limit=1,
    )
    assert [item["id"] for item in result["items"]] == ["mem_b"]
    assert result["metadata"]["retrieval_path"] == "pgvector_fallback"


def test_fallback_drops_stale_ranked_hash_and_labels_embedding_failure():
    store = Store(cards=[_card("mem_a", HASH_A)])
    store.hybrid_search = lambda **kwargs: [_card("mem_a", HASH_B)]
    stale = GraphFirstResolver(store, None, lambda _: [0.1]).resolve(project="neurons", query="x")
    assert stale["items"] == []
    assert stale["metadata"]["fallback_used"] is True

    failed = GraphFirstResolver(Store(), None, lambda _: (_ for _ in ()).throw(RuntimeError("embed"))).resolve(project="neurons", query="x")
    assert failed["error_code"] == "embedding_unavailable"


def test_fallback_rejects_unrelated_negative_semantic_score():
    card = _card("mem_unrelated", HASH_A)
    card["title"] = "The current database uses PostgreSQL"
    card["summary"] = "Storage implementation notes"
    card["similarity_score"] = -0.18
    store = Store(cards=[card])

    result = GraphFirstResolver(store, None, lambda _query: [0.1] * 3072).resolve(
        project="neurons", query="unrelated astronomy question", limit=5
    )

    assert result["items"] == []
    assert result["metadata"]["retrieval_path"] == "pgvector_fallback"


@pytest.mark.parametrize("score", [None, float("nan"), float("inf"), True, "0.99"])
def test_fallback_rejects_missing_or_invalid_semantic_score_without_lexical_match(score):
    card = _card()
    if score is not None:
        card["similarity_score"] = score
    result = GraphFirstResolver(Store(cards=[card]), None, lambda _: [0.1]).resolve(
        project="neurons", query="unrelated astronomy question",
    )
    assert result["items"] == []
    assert result["metadata"]["authority_join_status"] == "verified"


@pytest.mark.parametrize(
    ("semantic_score", "blended_score", "expected_ids"),
    [(0.75, 0.6, ["mem_a"]), (0.74, 0.99, [])],
)
def test_fallback_uses_existing_semantic_threshold_not_blended_rank(
    semantic_score, blended_score, expected_ids,
):
    card = _card()
    card.update(semantic_score=semantic_score, similarity_score=blended_score)
    result = GraphFirstResolver(Store(cards=[card]), None, lambda _: [0.1]).resolve(
        project="neurons", query="unrelated astronomy question",
    )
    assert [item["id"] for item in result["items"]] == expected_ids


def test_fallback_keeps_lexically_relevant_card_even_with_negative_semantic_score():
    card = _card()
    card.update(title="postgres authority", similarity_score=-0.18)
    result = GraphFirstResolver(Store(cards=[card]), None, lambda _: [0.1]).resolve(
        project="neurons", query="postgres authority",
    )
    assert [item["id"] for item in result["items"]] == ["mem_a"]


def test_partial_graph_error_code_is_capped_and_shrinking_always_progresses(monkeypatch):
    monkeypatch.setattr(resolver_module, "_MAX_BYTES", 4096)
    card = _card()
    card["title"] = "😀" * 2000
    card["summary"] = "한글" * 2000
    card["typed_payload"] = {"decision": "결정" * 2000}
    result = GraphFirstResolver(
        Store(cards=[card], unprojected=True),
        Graph([_episode()]),
        lambda _: (_ for _ in ()).throw(RuntimeError("embed")),
    ).resolve(project="neurons", query="x")

    two_chars = {"title": "ab"}
    assert _shrink_card(two_chars) is True
    assert two_chars["title"] == ""
    assert result["error_code"] == "embedding_unavailable"
    assert result["items"][0]["summary"] == card["summary"]


def test_unicode_budget_and_cursor_are_stable_and_bound_to_candidates(monkeypatch):
    monkeypatch.setattr(resolver_module, "_MAX_BYTES", 4096)
    cards = [_card(f"mem_{i}", "sha256:" + f"{i:064x}") for i in range(4)]
    for card in cards:
        card["title"] = "한글😀" * 100
        card["summary"] = "상세 내용😀" * 200
    resolver = GraphFirstResolver(Store(cards=cards))

    first = resolver.resolve(project="neurons", mode="list", limit=2)
    pages = [first]
    while pages[-1]["next_cursor"]:
        pages.append(resolver.resolve(project="neurons", mode="list", limit=2, cursor=pages[-1]["next_cursor"]))

    assert all(
        tool_result_bytes(page) <= 4096 or len(page["items"]) == 1
        for page in pages
    )
    assert [item["id"] for page in pages for item in page["items"]] == ["mem_0", "mem_1", "mem_2", "mem_3"]
    with pytest.raises(ValueError, match="cursor"):
        resolver.resolve(project="other", mode="list", limit=2, cursor=first["next_cursor"])


def _edge(root_id="mem_a", src_id="mem_a", dst_id="mem_b", depth=1):
    return {
        "root_id": root_id,
        "src_id": src_id,
        "dst_id": dst_id,
        "rel_type": "supports",
        "provenance_hash": "sha256:" + "c" * 64,
        "src_content_hash": HASH_A,
        "dst_content_hash": HASH_B,
        "depth": depth,
        "visited_path": [src_id, dst_id],
        "inferred_summary": "must not escape the explicit PG projection",
        "source_ref": "/private/transcript.md",
    }


def test_with_evidence_uses_one_bounded_batch_and_emits_only_explicit_hash_projection():
    calls = []
    store = Store(cards=[_card("mem_a", HASH_A, "note")], calls=calls,
                  evidence={"edges": [_edge()], "truncated": False, "max_depth": 5})

    result = GraphFirstResolver(store).resolve(
        project="neurons", mode="list", limit=2, response_mode="with_evidence"
    )

    evidence_calls = [call for call in calls if isinstance(call, tuple) and call[0] == "evidence"]
    assert len(evidence_calls) == 1
    assert evidence_calls[0][1] == {
        "project": "neurons", "root_memory_ids": ["mem_a"],
        "as_of": None, "max_depth": 5, "limit": 100,
    }
    assert result["schema_version"] == "lbrain_slim_context.v1"
    assert result["evidence"]["content_hashes"] == {"mem_b": HASH_B}
    assert result["evidence"]["explicit_edges"] == [{
        key: _edge()[key] for key in ("src_id", "dst_id", "rel_type", "provenance_hash")
    }]
    assert result["metadata"]["evidence_authority"] == "postgresql_explicit_edges"
    assert result["metadata"]["evidence_max_depth"] == 5
    assert result["metadata"]["evidence_truncated"] is False


def test_with_evidence_never_returns_edges_for_cards_dropped_by_byte_pagination(monkeypatch):
    monkeypatch.setattr(resolver_module, "_MAX_BYTES", 4096)
    cards = [_card("mem_a", HASH_A), _card("mem_b", HASH_B)]
    for card in cards:
        card["title"] = "한글😀" * 2000
        card["summary"] = "근거😀" * 2000
        card["typed_payload"] = {"decision": "결정😀" * 2000}
    store = Store(cards=cards, evidence={
        "edges": [_edge("mem_a"), _edge("mem_b", "mem_b", "mem_a")], "truncated": False,
    })

    result = GraphFirstResolver(store).resolve(
        project="neurons", mode="list", limit=2, response_mode="with_evidence"
    )

    returned_ids = {item["id"] for item in result["items"]}
    assert returned_ids == {"mem_a"}
    assert {edge["src_id"] for edge in result["evidence"]["explicit_edges"]} <= returned_ids


def test_with_evidence_marks_overflow_and_db_failure_as_explicit_tool_errors(monkeypatch):
    monkeypatch.setattr(resolver_module, "_MAX_BYTES", 4096)
    edges = [_edge(dst_id=f"child_{index:03d}") for index in range(100)]
    large = GraphFirstResolver(Store(evidence={"edges": edges, "truncated": False})).resolve(
        project="neurons", mode="list", response_mode="with_evidence"
    )
    assert large["metadata"]["evidence_truncated"] is True
    assert len(large["evidence"]["explicit_edges"]) < len(edges)
    assert large["items"][0]["summary"] == _card()["summary"]
    assert large["decisions"][0]["decision"] == _card()["typed_payload"]["decision"]

    unavailable = GraphFirstResolver(Store(failure="evidence")).resolve(
        project="neurons", mode="list", response_mode="with_evidence"
    )
    assert unavailable["error_code"] == "evidence_unavailable"
    assert tool_result_bytes(unavailable) <= 4096


def test_segment_excerpt_centers_query_hits_without_breaking_utf8_characters():
    marker = "violet lantern cobalt"
    text = ("한국어🙂 앞부분 " * 120) + marker + (" 뒷부분🙂 " * 120)

    excerpt = _segment_excerpt(text, 96, {"violet", "lantern", "cobalt"})

    encoded = excerpt.encode("utf-8")
    assert len(encoded) <= 96
    assert encoded.decode("utf-8") == excerpt
    assert marker in excerpt


def test_segment_excerpt_uses_prefix_without_hits_and_leaves_short_text_unchanged():
    text = "앞부분🙂한글 " + "본문🙂한글 " * 50

    excerpt = _segment_excerpt(text, 28, {"absent-marker"})

    assert excerpt.endswith("…")
    assert text.startswith(excerpt[:-1])
    assert _segment_excerpt("짧은 🙂", 32, {"absent-marker"}) == "짧은 🙂"


def test_query_mode_fits_five_segment_cards_and_preserves_end_marker():
    marker = "violet lantern cobalt"
    hits = [
        _segment_hit(
            index,
            _segment_body(
                index,
                marker=marker if index == 4 else None,
                marker_at_end=True,
            ) if index == 4 else _segment_body(index),
        )
        for index in range(5)
    ]
    resolver = _segment_resolver(hits)
    request = _ResolveRequest(project="neurons", query=marker, limit=5)
    originals = {
        card["memory_id"]: card["summary"]
        for card in resolver._session_chunk_cards(request)
    }

    result = resolver.resolve(project="neurons", mode="query", query=marker, limit=5)

    assert "error_code" not in result
    assert len(result["items"]) == 5
    assert all(item["summary"] == originals[item["id"]] for item in result["items"])
    assert any(marker in item["summary"] for item in result["items"])
    assert all("summary_truncated" not in item for item in result["items"])
    assert all("summary_truncated" not in status for status in result["statuses"])


def test_segment_summary_fitting_does_not_change_graph_card_content():
    graph_card = _card("graph-card", HASH_B)
    graph_card["summary"] = "graph card summary remains unchanged"
    hits = [_segment_hit(index) for index in range(5)]
    resolver = _segment_resolver(
        hits,
        cards=[graph_card],
        episodes=[_episode("graph-card", HASH_B)],
    )

    result = resolver.resolve(
        project="neurons",
        mode="query",
        query="absent-marker",
        limit=6,
    )

    assert len(result["items"]) == 6
    assert any(item.get("source") == "session_memory" for item in result["items"])
    graph_item = next(item for item in result["items"] if item["id"] == "graph-card")
    assert graph_item["summary"] == graph_card["summary"]
    assert graph_item["content_hash"] == graph_card["content_hash"]


def test_small_segment_summary_within_budget_is_unchanged():
    hit = _segment_hit(0, "짧은 본문")
    resolver = _segment_resolver([hit])
    original_card = resolver._session_chunk_cards(
        _ResolveRequest(project="neurons", query="짧은 본문", limit=1)
    )[0]

    result = resolver.resolve(
        project="neurons",
        mode="query",
        query="짧은 본문",
        limit=1,
    )

    item = result["items"][0]
    assert item["summary"] == original_card["summary"]
    assert len(item["summary"].encode("utf-8")) < 256
    assert item["content_hash"] == original_card["content_hash"] == hit["content_hash"]
    assert "summary_truncated" not in item
    assert tool_result_bytes(result) <= resolver_module._MAX_BYTES


def test_segment_title_is_deduplicated_and_untrimmed_summary_keeps_original_hash():
    hit = _segment_hit(0)
    resolver = _segment_resolver([hit])
    request = _ResolveRequest(project="neurons", query="absent-marker", limit=1)
    original_card = resolver._session_chunk_cards(request)[0]

    result = resolver.resolve(
        project="neurons",
        mode="query",
        query="absent-marker",
        limit=1,
    )

    item = result["items"][0]
    assert len(item["title"]) <= 121
    assert item["summary"] == original_card["summary"]
    assert item["content_hash"] == original_card["content_hash"]
    assert "summary_truncated" not in item
    assert "title" not in result["statuses"][0]
    assert "status" in result["statuses"][0]


def test_memory_fetch_returns_small_public_body_with_hash_in_minimal_mode():
    hit = _memory_fetch_hit("한글🙂본문 " * 630)
    memory_id = f"chunk:{hit['memory_id'][:56]}"
    resolver = GraphFirstResolver(
        SessionMemoryStore(),
        session_memory_fetch=lambda _prefix, _project: hit,
    )

    result = resolver.resolve(
        project="neurons",
        memory_id=memory_id,
        response_mode="minimal",
        as_of="2020-01-01",
        include_historical=True,
        max_age=0,
        currentness="retired",
        time_confidence="anomalous",
        limit=20,
    )

    item = result["items"][0]
    expected = _public_memory_body(hit)
    assert "error_code" not in result
    assert item["summary"] == expected
    assert item["content_hash"] == sha256_hash(expected)
    assert "summary_truncated" not in item
    assert "full_content_hash" not in item
    assert "summary_byte_range" not in item
    assert result["next_cursor"] is None
    assert "temporal_view" not in result
    assert result["metadata"] == {
        "retrieval_path": "session_memory_fetch",
        "graph_status": "not_used",
        "authority_join_status": "verified",
        "fallback_used": False,
        "projection_lag_ms": None,
        "authority_source": "postgres",
        "session_memory_merged": True,
        "has_more": False,
        "sources": {"graph_card": 0, "session_memory": 1},
        "temporal_coverage": {
            "items": 1,
            "with_observed_at": 0,
            "unknown_age": 1,
            "anomalous_time": 0,
        },
    }
    assert tool_result_bytes(result) <= resolver_module._MAX_BYTES
    assert "summary" not in result["statuses"][0]
    assert "full_content_hash" not in result["statuses"][0]
    assert "summary_byte_range" not in result["statuses"][0]


def test_memory_fetch_does_not_truncate_when_public_redaction_expands_text():
    secrets = [f"Bearer t{index}" for index in range(1600)]
    hit = _memory_fetch_hit(" ".join(secrets))
    memory_id = f"chunk:{hit['memory_id'][:56]}"
    resolver = GraphFirstResolver(
        None,
        session_memory_fetch=lambda _prefix, _project: hit,
    )

    pages = [
        resolver.resolve(
            project="neurons",
            memory_id=memory_id,
        )
    ]
    while pages[-1]["next_cursor"]:
        pages.append(
            resolver.resolve(
                project="neurons",
                memory_id=memory_id,
                cursor=pages[-1]["next_cursor"],
            )
        )

    fetched_body = "".join(page["items"][0]["summary"] for page in pages)
    expected_body = public_safe_text(
        resolver_module._session_chunk_body(hit["summary"]),
        max_chars=sys.maxsize,
    )
    assert len(expected_body) > len(" ".join(secrets))
    assert TRUNCATED_TEXT_MARKER not in fetched_body, "fetch body must not be truncated"
    assert fetched_body == expected_body, "fetch pages must preserve the full public-safe body"
    assert not any(secret in fetched_body for secret in secrets)


def test_memory_fetch_round_trips_from_a_truncated_query_item():
    marker = "fetch marker"
    body = ("앞 내용🙂 " * 1600) + marker + ("뒤 내용🙂 " * 1600)
    hit = _memory_fetch_hit(body)
    memory_id = f"chunk:{hit['memory_id'][:56]}"
    resolver = GraphFirstResolver(
        SessionMemoryStore(),
        Graph([]),
        lambda _query: [0.1, 0.2],
        session_memory_search=lambda _query, _project: [hit],
        session_memory_fetch=lambda _prefix, _project: hit,
    )

    query_result = resolver.resolve(
        project="neurons",
        query=marker,
        mode="query",
        limit=1,
    )
    query_item = query_result["items"][0]
    expected = _public_memory_body(hit)
    assert query_item["id"] == memory_id
    assert query_item["summary"] == expected
    assert "summary_truncated" not in query_item

    pages = [
        resolver.resolve(
            project="neurons",
            memory_id=query_item["id"],
        )
    ]
    while pages[-1]["next_cursor"]:
        pages.append(
            resolver.resolve(
                project="neurons",
                memory_id=query_item["id"],
                cursor=pages[-1]["next_cursor"],
            )
        )

    fragments = [page["items"][0]["summary"] for page in pages]
    assert "".join(fragments) == expected
    assert all(tool_result_bytes(page) <= resolver_module._MAX_BYTES for page in pages)
    if len(pages) == 1:
        assert pages[0]["items"][0]["content_hash"] == sha256_hash(expected)
        assert "full_content_hash" not in pages[0]["items"][0]
        assert "summary_byte_range" not in pages[0]["items"][0]
    else:
        assert all(page["items"][0]["content_hash"] == sha256_hash(fragment)
                   for page, fragment in zip(pages, fragments))
        assert all(page["items"][0]["full_content_hash"] == sha256_hash(expected)
                   for page in pages)
        ranges = [page["items"][0]["summary_byte_range"] for page in pages]
        assert ranges[0]["start"] == 0
        assert all(left["end"] == right["start"] for left, right in zip(ranges, ranges[1:]))
        assert ranges[-1]["end"] == ranges[-1]["total"] == len(expected.encode("utf-8"))
    assert pages[-1]["next_cursor"] is None


def test_memory_fetch_pages_large_korean_body_and_rejects_invalid_cursors():
    hit = _memory_fetch_hit("한국어🙂본문 " * 6100)
    memory_id = f"chunk:{hit['memory_id'][:56]}"
    expected = _public_memory_body(hit)
    active_hit = {"value": hit}
    resolver = GraphFirstResolver(
        None,
        session_memory_fetch=lambda _prefix, _project: active_hit["value"],
    )

    first = resolver.resolve(project="neurons", memory_id=memory_id)
    assert first["next_cursor"] is not None
    cursor = first["next_cursor"]
    decoded = json.loads(
        base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4)).decode("utf-8")
    )
    invalid_cursors = (
        ("A" if cursor[0] != "A" else "B") + cursor[1:],
        resolver_module._encode_cursor(decoded[0], decoded[1] + 1),
        resolver_module._encode_cursor(
            decoded[0],
            len(expected.encode("utf-8")),
        ),
    )

    for invalid_cursor in invalid_cursors:
        with pytest.raises(ValueError, match="cursor"):
            resolver.resolve(
                project="neurons",
                memory_id=memory_id,
                cursor=invalid_cursor,
            )

    pages = [first]
    while pages[-1]["next_cursor"]:
        pages.append(
            resolver.resolve(
                project="neurons",
                memory_id=memory_id,
                cursor=pages[-1]["next_cursor"],
            )
        )
    fragments = [page["items"][0]["summary"] for page in pages]
    assert len(pages) > 1
    assert all(tool_result_bytes(page) <= resolver_module._MAX_BYTES for page in pages)
    assert "".join(fragments) == expected
    assert sha256_hash("".join(fragments)) == pages[0]["items"][0]["full_content_hash"]
    assert all(item["content_hash"] == sha256_hash(item["summary"])
               for page in pages for item in page["items"])
    ranges = [page["items"][0]["summary_byte_range"] for page in pages]
    assert ranges[0]["start"] == 0
    assert all(left["end"] == right["start"] for left, right in zip(ranges, ranges[1:]))
    assert ranges[-1]["end"] == ranges[-1]["total"] == len(expected.encode("utf-8"))
    assert pages[-1]["next_cursor"] is None

    active_hit["value"] = _memory_fetch_hit("한국어🙂본문 " * 6100 + "changed")
    with pytest.raises(ValueError, match="cursor"):
        resolver.resolve(
            project="neurons",
            memory_id=memory_id,
            cursor=cursor,
        )


def test_memory_fetch_errors_and_request_validation():
    hit = _memory_fetch_hit("본문")
    memory_id = f"chunk:{hit['memory_id'][:56]}"

    assert GraphFirstResolver(None).resolve(
        project="neurons",
        memory_id=memory_id,
    )["error_code"] == "memory_fetch_unavailable"
    assert GraphFirstResolver(
        None,
        session_memory_fetch=lambda _prefix, _project: None,
    ).resolve(project="neurons", memory_id=memory_id)["error_code"] == "memory_not_found"

    def fail_fetch(_prefix, _project):
        raise RuntimeError("authority unavailable")

    assert GraphFirstResolver(
        None,
        session_memory_fetch=fail_fetch,
    ).resolve(project="neurons", memory_id=memory_id)["error_code"] == "authority_store_unavailable"
    mismatch = dict(hit, memory_id="seg_" + "c" * 60)
    assert GraphFirstResolver(
        None,
        session_memory_fetch=lambda _prefix, _project: mismatch,
    ).resolve(project="neurons", memory_id=memory_id)["error_code"] == "memory_not_found"

    request = _ResolveRequest(project="neurons", memory_id=memory_id)
    assert request.query == ""
    for values in (
        {"mode": "context"},
        {"response_mode": "with_evidence"},
        {"memory_id": "chunk:abc"},
        {"memory_id": "chunk:" + "a" * 56},
        {"memory_id": "chunk:session_" + "a" * 48},
    ):
        with pytest.raises(ValidationError):
            _ResolveRequest(project="neurons", **({"memory_id": memory_id} | values))


def test_memory_fetch_reports_budget_error_when_no_utf8_character_fits(monkeypatch):
    hit = _memory_fetch_hit("본문")
    memory_id = f"chunk:{hit['memory_id'][:56]}"
    monkeypatch.setattr(resolver_module, "_MAX_BYTES", 1)
    result = GraphFirstResolver(
        None,
        session_memory_fetch=lambda _prefix, _project: hit,
    ).resolve(project="neurons", memory_id=memory_id)
    assert result["error_code"] == "response_budget_exceeded"


def test_evidence_revision_or_authorization_change_between_reads_fails_closed():
    store = Store(evidence={"edges": [], "root_hashes": {"mem_a": HASH_B}})
    changed = GraphFirstResolver(store).resolve(project="neurons", mode="list", response_mode="with_evidence")
    assert changed["error_code"] == "evidence_unavailable"
    assert changed["items"] == []
    store.evidence["root_hashes"] = {}
    revoked = GraphFirstResolver(store).resolve(project="neurons", mode="list", response_mode="with_evidence")
    assert revoked["error_code"] == "evidence_unavailable"


def test_non_card_session_episodes_and_session_facts_do_not_degrade_authority_join_status():
    session_episode = SimpleNamespace(
        entity_type="Session",
        payload={"brain_id": "/project/neurons", "provider": "codex", "summary": "session trace"},
    )
    session_fact = SimpleNamespace(
        entity_type="GraphFact",
        valid_from="2026-08-01T00:00:00+00:00",
        valid_to="",
        payload={
            "fact": "session fact without authority card",
            "authority_sources": [],
            "source_entity_types": ["Session"],
        },
    )
    only_session_result = GraphFirstResolver(
        Store(),
        Graph([session_episode, session_fact]),
        lambda _: [0.1],
    ).resolve(project="neurons", query="session trace")
    assert only_session_result["items"] == []
    assert only_session_result["metadata"]["authority_join_status"] == "verified"

    mixed_result = GraphFirstResolver(
        Store(),
        Graph([session_episode, session_fact, _episode("mem_a", HASH_A)]),
        lambda _: [0.1],
    ).resolve(project="neurons", query="session trace")
    assert [item["id"] for item in mixed_result["items"]] == ["mem_a"]
    assert mixed_result["metadata"]["authority_join_status"] == "verified"


def test_session_chunk_semantic_fallback_returns_work_in_progress_status_when_cards_empty():
    class ChunkFallbackStore(Store):
        def list_context_cards(self, **kwargs):
            self.calls.append(("context", kwargs))
            return []

        def hybrid_search(self, **kwargs):
            self.calls.append("hybrid")
            return []

        def search_session_chunks(self, query_vector, project=None, limit=5, conn=None):
            self.calls.append(("chunks", project))
            return [
                {
                    "chunk_id": "chk_hermes_s3",
                    "project": project or "hermes-stocks-agent",
                    "provider": "hermes",
                    "content_markdown": "# Hermes Stocks S3 진행 상태\nS1, S2 완료 후 S3 모의투자 기간별 성과 API 및 체결 원장 검증 진행 중",
                    "content_hash": HASH_A,
                    "distance": 0.18,
                }
            ]

    store = ChunkFallbackStore(cards=[])
    resolver = GraphFirstResolver(store, Graph([]), lambda _: [0.1, 0.2])

    query_res = resolver.resolve(
        project="hermes-stocks-agent",
        mode="query",
        query="모의투자 에이전트 개발 어디까지 진행했지?",
    )
    assert [item["id"] for item in query_res["items"]] == ["chunk:chk_hermes_s3"]
    assert "S3" in query_res["statuses"][0]["status"]
    assert query_res["metadata"]["retrieval_path"] == "pgvector_fallback"
    assert query_res["metadata"]["fallback_used"] is True

    ctx_res = resolver.resolve(
        project="hermes-stocks-agent",
        mode="context",
        query="모의투자 에이전트 개발 진행",
    )
    assert [item["id"] for item in ctx_res["items"]] == ["chunk:chk_hermes_s3"]
    assert "S3" in ctx_res["statuses"][0]["status"]
    assert ctx_res["metadata"]["fallback_used"] is True


_SESSION_CHUNK_HEADER = (
    "# session-memory hermes hermes-stocks-agent\n"
    "session_id_hash: sha256:{sid}\n\n"
    "## conversation\n\n"
    "---\n"
    "schema_version: agent_knowledge_document.v2\n"
    "provider: hermes\n"
    "project: hermes-stocks-agent\n"
    "---\n"
    "# Conversation Chunk\n\n"
    "## Context\n\n"
    "- provider: hermes\n\n"
    "## Transcript\n\n"
)


def test_session_chunk_cards_use_transcript_body_not_shared_header():
    from agent_knowledge.llm_brain_core.graph_first_resolver import _session_chunk_body

    body = _session_chunk_body(
        _SESSION_CHUNK_HEADER.format(sid="a1")
        + "user: LANGUAGE CONTRACT: 모든 자연어 응답은 한국어로 작성한다.\n\n"
        "[paper-trader-kr-decision] KR sleeve 모의투자 판단 실행\n"
    )
    assert body.startswith("[paper-trader-kr-decision]")
    assert "session_id_hash" not in body
    assert "LANGUAGE CONTRACT" not in body

    # marker가 없는 청크도 front matter와 session-memory 헤더는 건너뛴다.
    no_marker = _session_chunk_body(
        "# session-memory hermes x\nsession_id_hash: sha256:b2\n\n## conversation\n\n"
        "---\nprovider: hermes\n---\nS3 체결 원장 검증 진행 중\n"
    )
    assert no_marker == "S3 체결 원장 검증 진행 중"

    # 본문이 전혀 없으면 원문을 그대로 돌려줘 카드가 사라지지 않는다.
    assert _session_chunk_body("plain text only") == "plain text only"


def test_session_chunk_unknown_currentness_is_not_promoted_to_current():
    class ChunkStore(Store):
        def list_context_cards(self, **kwargs):
            return []

        def hybrid_search(self, **kwargs):
            return []

        def search_session_chunks(self, query_vector, project=None, limit=5, conn=None):
            return [
                {
                    "chunk_id": "chk_unverified",
                    "project": project or "neurons",
                    "content_markdown": _SESSION_CHUNK_HEADER.format(sid="u1") + "user: 오래된 작업 기록\n",
                    "content_hash": HASH_A,
                    "distance": 0.1,
                }
            ]

    cards = GraphFirstResolver(
        ChunkStore(cards=[]), Graph([]), lambda _: [0.1, 0.2]
    )._session_chunk_cards(
        SimpleNamespace(
            project="neurons", query="작업", limit=5, mode="query", response_mode="answer",
            session_id_hash="",
        )
    )
    assert cards
    assert cards[0]["currentness"] == "unverified"


def test_session_chunk_fallback_titles_differ_across_sessions():
    class DistinctChunkStore(Store):
        def list_context_cards(self, **kwargs):
            return []

        def hybrid_search(self, **kwargs):
            return []

        def search_session_chunks(self, query_vector, project=None, limit=5, conn=None):
            return [
                {
                    "chunk_id": f"chk_{idx}",
                    "project": project or "hermes-stocks-agent",
                    "content_markdown": _SESSION_CHUNK_HEADER.format(sid=f"sid{idx}") + f"user: 모의투자 작업 {label}\n",
                    "content_hash": (HASH_A, HASH_B)[idx],
                    "distance": 0.1 + idx * 0.01,
                }
                for idx, label in enumerate(["S1 초기화", "S2 검증"])
            ]

    result = GraphFirstResolver(DistinctChunkStore(cards=[]), Graph([]), lambda _: [0.1, 0.2]).resolve(
        project="hermes-stocks-agent", mode="query", query="모의투자 작업", limit=5
    )
    titles = [item["title"] for item in result["items"]]
    # 라벨은 응답 예산(_MAX_BYTES) 안에 두 카드가 모두 직렬화되는 길이로 유지한다.
    assert titles == ["모의투자 작업 S1 초기화", "모의투자 작업 S2 검증"]
    assert all("session-memory" not in status["status"] for status in result["statuses"])
    assert all("title" in status for status in result["statuses"])


def test_context_status_state_token_keeps_title_and_supplements_topical_chunk_fallback():
    unrelated_status_card = {
        "memory_id": "mem_steward_sla",
        "project": "hermes-stocks-agent",
        "card_type": "status",
        "title": "US postmarket SLA evidence prefetch completed for 2026-10-15",
        "summary": "The US postmarket SLA evidence-prefetch worker completed its run.",
        "typed_payload": {
            "status_value": "completed",
            "observed_at": "2026-10-15T20:11:44Z",
        },
        "currentness": "current",
        "content_hash": HASH_A,
    }

    class TopicalContextStore(Store):
        def list_context_cards(self, **kwargs):
            return [dict(unrelated_status_card)]

        def hybrid_search(self, **kwargs):
            return []

        def search_session_chunks(self, query_vector, project=None, limit=5, conn=None):
            return [
                {
                    "chunk_id": "chk_paper_trader",
                    "project": project or "hermes-stocks-agent",
                    "content_markdown": (
                        _SESSION_CHUNK_HEADER.format(sid="sid_pt")
                        + "user: [paper-trader-kr-decision] KR 모의투자 에이전트 개발 진행 상태 S3 검증\n"
                    ),
                    "content_hash": HASH_B,
                    "distance": 0.12,
                }
            ]

    resolver = GraphFirstResolver(
        TopicalContextStore(cards=[unrelated_status_card]),
        Graph([]),
        lambda _: [0.1, 0.2],
    )
    ctx_res = resolver.resolve(
        project="hermes-stocks-agent",
        mode="context",
        query="모의투자 에이전트 개발 진행 상태",
        limit=5,
    )
    assert ctx_res["metadata"]["retrieval_path"] == "pgvector_fallback"
    assert ctx_res["metadata"]["fallback_used"] is True
    assert [item["id"] for item in ctx_res["items"]] == [
        "chunk:chk_paper_trader",
        "mem_steward_sla",
    ]
    assert "paper-trader-kr-decision" in ctx_res["statuses"][0]["status"]
    assert "US postmarket SLA evidence prefetch completed" in ctx_res["statuses"][1]["status"]
    assert ctx_res["statuses"][1]["status_state"] == "completed"


HASH_C = "sha256:" + "c" * 64


class SharedBrainStore(Store):
    """graph card와 다른 에이전트의 session-memory 청크를 함께 가진 PG 대역."""

    def __init__(self, *args, chunks=None, freshness=None, **kwargs):
        super().__init__(*args, **kwargs)
        self.chunks = list(chunks or [])
        self.freshness = freshness

    def search_session_chunks(self, query_vector, project=None, limit=5, conn=None):
        self.calls.append(("chunks", project))
        return list(self.chunks)

    def session_memory_freshness(self, project):
        self.calls.append(("freshness", project))
        if self.freshness is None:
            raise RuntimeError("freshness unavailable")
        return dict(self.freshness)


def _chunk_row(chunk_id: str, text: str, content_hash: str, distance: float = 0.2) -> dict:
    return {
        "chunk_id": chunk_id,
        "project": "neurons",
        "provider": "codex",
        "content_markdown": _SESSION_CHUNK_HEADER.format(sid=chunk_id) + text,
        "content_hash": content_hash,
        "distance": distance,
        "observed_at": "2026-11-09T01:00:00+00:00",
        "created_at": "2026-11-09T01:05:00+00:00",
    }


def test_query_always_merges_session_memory_with_graph_cards_by_rank_fusion():
    calls = []
    store = SharedBrainStore(
        cards=[_card("mem_a", HASH_A)],
        calls=calls,
        chunks=[_chunk_row("chk_agent_b", "user: authority 저장소를 PostgreSQL로 결정했다\n", HASH_B)],
        freshness={
            "last_built_at": "2026-11-09T01:05:00+00:00",
            "last_observed_at": "2026-11-09T01:00:00+00:00",
            "pending_chunks": 1,
            "pending_sessions": 1,
        },
    )
    graph = Graph([_episode("mem_a", HASH_A)], calls=calls)

    result = GraphFirstResolver(store, graph, lambda _: [0.1, 0.2]).resolve(project="neurons", query="authority 결정")

    # 관련 card가 있어도 session-memory 검색은 생략되지 않는다.
    assert ("chunks", "neurons") in calls
    assert [item["id"] for item in result["items"]] == ["mem_a", "chunk:chk_agent_b"]
    assert [item["source"] for item in result["items"]] == ["graph_card", "session_memory"]
    assert result["metadata"]["retrieval_path"] == "graph_neo4j"
    assert result["metadata"]["fallback_used"] is False
    assert result["metadata"]["session_memory_merged"] is True
    assert result["metadata"]["sources"] == {"graph_card": 1, "session_memory": 1}
    freshness = result["metadata"]["freshness"]
    assert freshness["session_memory_available"] is True
    assert freshness["session_memory_last_built_at"] == "2026-11-09T01:05:00+00:00"
    assert freshness["session_memory_pending_chunks"] == 1
    assert freshness["session_memory_pending_sessions"] == 1
    assert freshness["unprojected_cards"] is False


def test_rank_fusion_lets_higher_ranked_session_memory_precede_lower_ranked_cards():
    store = SharedBrainStore(
        cards=[_card("mem_a", HASH_A), _card("mem_b", HASH_B)],
        chunks=[_chunk_row("chk_top", "user: authority 결정 최신 세션\n", HASH_C, distance=0.05)],
    )
    graph = Graph([_episode("mem_a", HASH_A), _episode("mem_b", HASH_B)])

    result = GraphFirstResolver(store, graph, lambda _: [0.1]).resolve(project="neurons", query="authority 결정")

    # RRF: card 1위와 chunk 1위는 동점이며 권위 card가 먼저, chunk 1위가 card 2위보다 앞선다.
    assert [item["id"] for item in result["items"]] == ["mem_a", "chunk:chk_top", "mem_b"]


def test_session_memory_duplicates_by_content_hash_are_collapsed():
    text = "user: 같은 세션 본문이 legacy/local id로 두 번 저장됨\n"
    store = SharedBrainStore(
        cards=[],
        chunks=[_chunk_row("chk_legacy", text, HASH_C, 0.1), _chunk_row("chk_local", text, HASH_C, 0.11)],
    )

    result = GraphFirstResolver(store, Graph([]), lambda _: [0.1]).resolve(project="neurons", query="세션 본문")

    assert [item["id"] for item in result["items"]] == ["chunk:chk_legacy"]
    assert result["metadata"]["retrieval_path"] == "pgvector_fallback"
    assert result["metadata"]["fallback_used"] is True
    assert result["metadata"]["sources"] == {"graph_card": 0, "session_memory": 1}


def test_freshness_probe_failure_is_reported_as_unavailable_not_error():
    store = SharedBrainStore(cards=[_card()], chunks=[], freshness=None)
    result = GraphFirstResolver(store, Graph([_episode()]), lambda _: [0.1]).resolve(project="neurons", query="authority")
    assert "error_code" not in result
    assert result["metadata"]["freshness"]["session_memory_available"] is False
    assert result["metadata"]["session_memory_merged"] is False


@pytest.mark.parametrize("health", [{}, {"unprojected": None}])
def test_adapter_projection_health_unknown_is_preserved_not_false(health):
    class UnknownHealthGraph(Graph):
        def projection_health(self, _project):
            return dict(health)

    store = Store(cards=[_card()], unprojected=True)
    result = GraphFirstResolver(store, UnknownHealthGraph([_episode()])).resolve(
        project="neurons",
        query="authority",
    )

    assert result["metadata"]["graph_status"] == "available"
    assert result["metadata"]["fallback_used"] is False
    assert result["metadata"]["freshness"]["unprojected_cards"] is None
    assert result["metadata"]["freshness"]["projection_lag_ms"] is None


def test_as_of_query_does_not_merge_session_memory():
    store = SharedBrainStore(cards=[_card()], chunks=[_chunk_row("chk_x", "user: authority\n", HASH_B)])
    result = GraphFirstResolver(store, Graph([_episode()]), lambda _: [0.1]).resolve(
        project="neurons", query="authority", as_of="2026-11-01"
    )
    assert [item["id"] for item in result["items"]] == ["mem_a"]
    assert result["metadata"]["session_memory_merged"] is False


def test_query_embeds_once_per_request_even_when_fallback_and_session_memory_run():
    embedded = []
    store = SharedBrainStore(cards=[_card()], chunks=[_chunk_row("chk_x", "user: authority\n", HASH_B)])
    for card in store.cards:
        card["semantic_score"] = 0.9
    result = GraphFirstResolver(store, Graph([], status="unavailable"), lambda q: embedded.append(q) or [0.1]).resolve(
        project="neurons", query="authority"
    )
    assert embedded == ["authority"]
    assert [item["id"] for item in result["items"]] == ["mem_a", "chunk:chk_x"]
    assert result["metadata"]["retrieval_path"] == "pgvector_fallback"
    assert result["metadata"]["session_memory_merged"] is True


def test_session_chunk_matching_approved_card_content_hash_is_folded_into_the_card():
    store = SharedBrainStore(
        cards=[_card("mem_a", HASH_A)],
        chunks=[_chunk_row("chk_same", "user: 같은 결정 본문\n", HASH_A, 0.05),
                _chunk_row("chk_other", "user: authority 다른 세션 지식\n", HASH_C, 0.2)],
        freshness={"last_built_at": "2026-11-09T01:05:00+00:00", "last_observed_at": None,
                   "pending_chunks": 0, "pending_sessions": 0},
    )
    result = GraphFirstResolver(store, Graph([_episode("mem_a", HASH_A)]), lambda _: [0.1]).resolve(
        project="neurons", query="authority 결정"
    )
    assert [(item["id"], item["source"]) for item in result["items"]] == [
        ("mem_a", "graph_card"), ("chunk:chk_other", "session_memory"),
    ]
    assert result["metadata"]["sources"] == {"graph_card": 1, "session_memory": 1}
    assert result["metadata"]["session_memory_merged"] is True


def test_session_chunk_with_same_normalized_body_as_card_summary_is_folded_despite_hash_mismatch():
    summary = "Authority 저장소는   PostgreSQL로 확정한다."
    store = SharedBrainStore(
        cards=[{**_card("mem_a", HASH_A), "summary": summary}],
        chunks=[_chunk_row("chk_body", "authority 저장소는 postgresql로 확정한다.", HASH_B, 0.05)],
    )
    result = GraphFirstResolver(store, Graph([_episode("mem_a", HASH_A)]), lambda _: [0.1]).resolve(
        project="neurons", query="authority"
    )
    assert [(item["id"], item["source"]) for item in result["items"]] == [("mem_a", "graph_card")]
    assert result["metadata"]["sources"] == {"graph_card": 1, "session_memory": 0}
    assert result["metadata"]["session_memory_merged"] is True


def _stale_graph_store(*cards):
    store = Store(cards=list(cards))
    for card in store.cards:
        card["semantic_score"] = 0.9
    return store


def test_graph_keys_absent_from_authority_fall_back_to_pgvector():
    # Derived index points at cards PG no longer has (join reports `mismatch`):
    # do not return an empty success, go to the authority's own search and keep
    # the observed join status visible.
    calls = []
    store = _stale_graph_store(_card("mem_b", HASH_B))
    store.calls = calls
    graph = Graph([_episode("mem_gone", HASH_A)], calls=calls)

    result = GraphFirstResolver(store, graph, lambda _: [0.1]).resolve(project="neurons", query="x")

    assert calls == ["graph", "health", ("list", ["mem_gone"]), "hybrid", ("list", ["mem_b"])]
    assert [item["id"] for item in result["items"]] == ["mem_b"]
    assert result["metadata"]["retrieval_path"] == "pgvector_fallback"
    assert result["metadata"]["graph_status"] == "available"
    assert result["metadata"]["authority_join_status"] == "mismatch"
    assert result["metadata"]["fallback_used"] is True
    assert "error_code" not in result


def test_graph_episodes_without_authority_keys_fall_back_to_pgvector_as_unavailable():
    store = _stale_graph_store(_card("mem_b", HASH_B))
    graph = Graph([SimpleNamespace(payload={}), SimpleNamespace(payload={"authority_memory_id": "x"})])

    result = GraphFirstResolver(store, graph, lambda _: [0.1]).resolve(project="neurons", query="x")

    assert [item["id"] for item in result["items"]] == ["mem_b"]
    assert result["metadata"]["retrieval_path"] == "pgvector_fallback"
    assert result["metadata"]["authority_join_status"] == "unavailable"
    assert result["metadata"]["fallback_used"] is True


def test_graph_keys_all_mismatched_fall_back_to_pgvector_with_mismatch_status():
    store = _stale_graph_store(_card("mem_a", HASH_A))
    graph = Graph([_episode("mem_a", HASH_B)])

    result = GraphFirstResolver(store, graph, lambda _: [0.1]).resolve(project="neurons", query="x")

    assert [item["id"] for item in result["items"]] == ["mem_a"]
    assert result["metadata"]["retrieval_path"] == "pgvector_fallback"
    assert result["metadata"]["authority_join_status"] == "mismatch"
    assert result["metadata"]["fallback_used"] is True


def test_stale_graph_without_embedder_is_explicit_error_not_empty_success():
    result = GraphFirstResolver(Store(), Graph([_episode("mem_gone", HASH_A)])).resolve(project="neurons", query="x")

    assert result["items"] == []
    assert result["error_code"] == "embedding_unavailable"
    assert result["metadata"]["graph_status"] == "available"


def test_session_filter_applies_to_session_memory_lane_not_only_graph_cards():
    wanted = "sha256:" + "1" * 64
    other = "sha256:" + "2" * 64

    class ChunkStore(Store):
        def search_session_chunks(self, query_vector, project=None, limit=5, conn=None):
            return [
                {
                    "chunk_id": "chk_wanted",
                    "session_id_hash": wanted,
                    "project": project,
                    "content_markdown": "# wanted session\npostgres authority decision",
                    "content_hash": HASH_A,
                    "distance": 0.1,
                },
                {
                    "chunk_id": "chk_other",
                    "session_id_hash": other,
                    "project": project,
                    "content_markdown": "# other session\npostgres authority decision",
                    "content_hash": HASH_B,
                    "distance": 0.1,
                },
            ]

    resolver = GraphFirstResolver(ChunkStore(cards=[_card("mem_a", HASH_A)]), None, lambda _: [0.1])

    result = resolver.resolve(
        project="neurons",
        query="postgres authority",
        session_id_hash=wanted,
    )

    # Provenance-less authority cards are excluded together with other-session chunks.
    assert [item["id"] for item in result["items"]] == ["chunk:chk_wanted"]


def test_session_scope_is_passed_to_chunk_store_before_limiting():
    wanted = "sha256:" + "1" * 64
    other = "sha256:" + "2" * 64

    class ScopedChunkStore(Store):
        def __init__(self):
            super().__init__(cards=[])
            self.scopes = []

        def search_session_chunks(self, query_vector, project=None, limit=5, conn=None, session_id_hash=None):
            self.scopes.append(session_id_hash)
            rows = [
                {
                    "chunk_id": f"chk_other_{index}",
                    "session_id_hash": other,
                    "project": project,
                    "content_markdown": f"postgres authority other session {index}",
                    "content_hash": "sha256:" + f"{index + 10:064x}",
                    "distance": 0.01,
                }
                for index in range(12)
            ]
            rows.append(
                {
                    "chunk_id": "chk_wanted_tail",
                    "session_id_hash": wanted,
                    "project": project,
                    "content_markdown": "postgres authority wanted session",
                    "content_hash": HASH_C,
                    "distance": 0.2,
                }
            )
            if session_id_hash:
                rows = [row for row in rows if row["session_id_hash"] == session_id_hash]
            return rows[:limit]

    store = ScopedChunkStore()
    result = GraphFirstResolver(store, None, lambda _: [0.1]).resolve(
        project="neurons",
        query="postgres authority",
        session_id_hash=wanted,
        limit=5,
    )

    assert store.scopes == [wanted]
    assert [item["id"] for item in result["items"]] == ["chunk:chk_wanted_tail"]


def test_session_scope_is_passed_to_session_memory_search_callback():
    wanted = "sha256:" + "1" * 64
    other = "sha256:" + "2" * 64
    calls = []

    wanted_hit = _segment_hit(1)
    wanted_hit["session_id_hash"] = wanted
    other_hit = _segment_hit(2)
    other_hit["session_id_hash"] = other

    def search(query, project, *, session_id_hash=None):
        calls.append((query, project, session_id_hash))
        return [wanted_hit] if session_id_hash == wanted else [other_hit]

    resolver = GraphFirstResolver(
        SessionMemoryStore(cards=[]),
        session_memory_search=search,
    )
    cards = resolver._session_chunk_cards(
        _ResolveRequest(
            project="neurons",
            query="segment",
            session_id_hash=wanted,
        )
    )

    assert calls == [("segment", "neurons", wanted)]
    assert [card["memory_id"] for card in cards] == ["chunk:segment-1"]


def test_session_scope_survives_cross_session_duplicate_chunk_dedupe():
    wanted = "sha256:" + "1" * 64
    other = "sha256:" + "2" * 64
    shared_body = "# session\npostgres authority decision"

    class ChunkStore(Store):
        def search_session_chunks(self, query_vector, project=None, limit=5, conn=None):
            return [
                {
                    "chunk_id": "chk_other",
                    "session_id_hash": other,
                    "project": project,
                    "content_markdown": shared_body,
                    "content_hash": HASH_A,
                    "distance": 0.05,
                },
                {
                    "chunk_id": "chk_wanted",
                    "session_id_hash": wanted,
                    "project": project,
                    "content_markdown": shared_body,
                    "content_hash": HASH_A,
                    "distance": 0.1,
                },
            ]

    resolver = GraphFirstResolver(ChunkStore(cards=[]), None, lambda _: [0.1])

    result = resolver.resolve(
        project="neurons",
        query="postgres authority",
        session_id_hash=wanted,
    )

    # 범위 밖 사본이 먼저 정렬돼도 범위 안 청크가 결과에서 사라지면 안 된다.
    assert [item["id"] for item in result["items"]] == ["chunk:chk_wanted"]


def test_fallback_hybrid_scope_is_applied_before_candidate_limit():
    wanted = "sha256:" + "1" * 64
    other = "sha256:" + "2" * 64
    wanted_card = _card("mem_wanted", HASH_C)
    wanted_card["typed_payload"]["session_id_hash"] = wanted
    wanted_card["semantic_score"] = 0.9

    class FallbackStore(Store):
        def __init__(self):
            super().__init__(cards=[wanted_card])
            self.scopes = []

        def hybrid_search(self, **kwargs):
            self.scopes.append(kwargs.get("session_id_hash"))
            rows = []
            for index in range(100):
                row = _card(f"mem_other_{index}", "sha256:" + f"{index + 20:064x}")
                row["typed_payload"]["session_id_hash"] = other
                row["semantic_score"] = 0.99
                rows.append(row)
            rows.append(dict(wanted_card))
            if kwargs.get("session_id_hash"):
                rows = [row for row in rows if row["typed_payload"].get("session_id_hash") == kwargs["session_id_hash"]]
            return rows[:100]

    store = FallbackStore()
    resolver = GraphFirstResolver(store, None, lambda _: [0.1])
    cards, error, fallback_used, _join = resolver._fallback_cards(
        _ResolveRequest(project="neurons", query="postgres authority", session_id_hash=wanted)
    )

    assert error is None and fallback_used is True
    assert store.scopes == [wanted]
    assert [card["memory_id"] for card in cards] == ["mem_wanted"]


def test_lexical_scope_is_applied_before_candidate_limit():
    wanted = "sha256:" + "1" * 64
    other = "sha256:" + "2" * 64
    wanted_card = _card("mem_wanted", HASH_C)
    wanted_card["typed_payload"]["session_id_hash"] = wanted

    class LexicalStore(Store):
        def __init__(self):
            super().__init__(cards=[wanted_card])
            self.scopes = []

        def search_cards_lexical(self, *, project, text, limit=5, as_of=None, steward_only=False, session_id_hash=None):
            self.scopes.append(session_id_hash)
            rows = []
            for index in range(20):
                row = _card(f"mem_other_{index}", "sha256:" + f"{index + 20:064x}")
                row["typed_payload"]["session_id_hash"] = other
                rows.append(row)
            rows.append(dict(wanted_card))
            if session_id_hash:
                rows = [row for row in rows if row["typed_payload"].get("session_id_hash") == session_id_hash]
            return rows[:limit]

    store = LexicalStore()
    resolver = GraphFirstResolver(store, None)
    cards = resolver._lexical_cards(
        _ResolveRequest(project="neurons", query="postgres", session_id_hash=wanted)
    )

    assert store.scopes == [wanted]
    assert [card["memory_id"] for card in cards] == ["mem_wanted"]
