"""PG Pi write-path tests with an injected connection.

No live PostgreSQL or Neo4j is used. The fake connection records the real
``PgGraphStore`` SQL calls and simulates scoped node upserts, so replay, fence
nodes and fail-closed behavior are exercised through the production code.
"""

from __future__ import annotations

import inspect
import json
from types import SimpleNamespace

import pytest

from agent_knowledge.llm_brain_core.neo4j_write_policy import (
    require_pi_store_writes_enabled,
)
from agent_knowledge.llm_brain_core.pi_compact import correction_cli
from agent_knowledge.llm_brain_core.pi_compact.models import PiGraphAction, stable_pi_version_key
from agent_knowledge.postgres_store.pg_graph_store import GraphStoreError
from agent_knowledge.llm_brain_core.pi_compact.neo4j_store import PiNeo4jStore, PiStoreError
from agent_knowledge.llm_brain_core.pi_compact.pg_pi_store import PgPiStore
from agent_knowledge.llm_brain_core.pi_compact.timeline import SessionTimeline, TimelineEvent
from agent_knowledge.llm_brain_core.runtime_graph import build_pi_write_store_from_env
from agent_knowledge.postgres_store.pg_graph_store import PgGraphStore

_PROJECT = "neurons"
_SESSION = "sha256:" + "a2" * 32
_WINDOW = "sha256:" + "a" * 64
_OP = "sha256:" + "d" * 64
_QUOTE = "sha256:" + "b" * 64
_FACT = "pi_fact:abc"
_VERSION = stable_pi_version_key("pi-1", "prompt-1")
_GENERATION = 7
_EPOCH = 3


class FakeCursor:
    def __init__(self, conn: FakeConnection) -> None:
        self._conn = conn

    def __enter__(self) -> FakeCursor:
        return self

    def __exit__(self, *_exc: object) -> bool:
        return False

    def execute(self, sql: str, params: object = None) -> None:
        self._conn.calls.append(("execute", sql, params))
        if self._conn.error is not None:
            raise self._conn.error
        if "SELECT node_id, label, project, version_key, content_hash, props" in sql:
            self._selected = self._conn.nodes.get(str(params[0])) if params else None

    def executemany(self, sql: str, params: object = None) -> None:
        self._conn.calls.append(("executemany", sql, list(params or [])))
        if self._conn.error is not None:
            raise self._conn.error

    def fetchone(self) -> object:
        selected = getattr(self, "_selected", None)
        self._selected = None
        if selected is not None:
            return dict(selected)
        return None

    def fetchall(self) -> list[dict]:
        sql = self._conn.calls[-1][1]
        params = self._conn.calls[-1][2]
        if "unnest(" not in sql or not params:
            return []
        result: list[dict] = []
        for node_id, label, project, version, content_hash, props in zip(*params):
            existing = self._conn.nodes.get(str(node_id))
            if existing is not None and (
                existing["label"], existing["project"], existing["version_key"]
            ) != (label, project, version):
                continue
            self._conn.nodes[str(node_id)] = {
                "node_id": node_id,
                "label": label,
                "project": project,
                "version_key": version,
                "content_hash": content_hash,
                "props": props,
            }
            result.append({"node_id": node_id})
        return result


class FakeConnection:
    def __init__(self, *, error: Exception | None = None) -> None:
        self.calls: list[tuple] = []
        self.nodes: dict[str, dict] = {}
        self.error = error
        self.commits = 0
        self.rollbacks = 0

    def cursor(self) -> FakeCursor:
        return FakeCursor(self)

    def commit(self) -> None:
        self.commits += 1

    def rollback(self) -> None:
        self.rollbacks += 1

    def close(self) -> None:
        raise AssertionError("injected connection must not be closed")


class FakePg:
    def __init__(self, **disabled: bool) -> None:
        self.disabled = disabled

    def _allow(self, name: str) -> bool:
        return not self.disabled.get(name, False)

    def verify_pi_action_ticket(self, ticket: PiGraphAction) -> bool:
        return self._allow("ticket")

    def verify_fenced_pi_graph_stage(self, payload: dict) -> bool:
        return self._allow("stage")

    def verify_fenced_pi_graph_promotion(self, payload: dict, graph_hash: object) -> bool:
        return self._allow("promotion") and bool(graph_hash)

    def verify_fenced_pi_supports(self, project, supports, **kwargs) -> set[str]:
        if not self._allow("supports"):
            raise RuntimeError("support verification failed")
        return {triple[2] for triple in supports}

    def pending_pi_graph_action(self, *args) -> None:
        return None

    def reconcile_expired_pi_graph_action(self, ticket, outcome) -> None:
        raise AssertionError("no expired actions in this fake")


def _store(conn: FakeConnection | None = None) -> tuple[PgPiStore, FakeConnection]:
    conn = conn or FakeConnection()
    return PgPiStore(graph=PgGraphStore(connection=conn)), conn


def _ticket(phase: str = "stage", *, action_id: str = "sha256:" + "9" * 64) -> PiGraphAction:
    return PiGraphAction(
        project=_PROJECT, version_key=_VERSION, generation=_GENERATION,
        session_id_hash=_SESSION, window_id=_WINDOW, operation_id=_OP,
        phase=phase, action_id=action_id, owner="worker-1",
        lease_epoch=_EPOCH,
    )


def _lease():
    return SimpleNamespace(
        project=_PROJECT, session_id_hash=_SESSION, owner="worker-1",
        lease_epoch=_EPOCH, version_key=_VERSION, generation=_GENERATION,
    )


def _window():
    return SimpleNamespace(
        window_id=_WINDOW, project=_PROJECT, session_id_hash=_SESSION,
        provider="couchdb", observed_source_revision="source-1",
        source_locator_hash="sha256:" + "e" * 64,
    )


def _evidence():
    return SimpleNamespace(
        source_ordinal=1, redacted_utf8_start=3, redacted_utf8_end=8,
        quote_sha256=_QUOTE, observed_at="2026-01-01T00:00:00+00:00",
        timestamp_quality="exact_turn_ts",
    )


def _result():
    return SimpleNamespace(
        operation_id=_OP, extractor_version="pi-1", prompt_version="prompt-1",
        operation_kind="window", entities=(),
        facts=(SimpleNamespace(
            fact_id=_FACT, slot_key="decision", subject_key="pi_subject:1",
            predicate="records", object_value="done", object_entity_key="",
            fact_text="Decision recorded", slot_cardinality="one",
            state_change="assert", prior_value_hint="",
            asserted_at="2026-01-01T00:00:00+00:00",
            timestamp_quality="exact_turn_ts", object_key="", evidence=(_evidence(),),
        ),),
    )


def _timeline() -> SessionTimeline:
    event = TimelineEvent(
        event_id="sha256:" + "1" * 64, session_id_hash=_SESSION, project=_PROJECT,
        provider="couchdb", role="prompt", ordinal=1,
        observed_at="2026-01-01T00:00:00+00:00", timestamp_quality="exact_turn_ts",
        content_hash="sha256:" + "2" * 64, summary="redacted summary",
    )
    return SessionTimeline(
        project=_PROJECT, provider="couchdb", session_id_hash=_SESSION,
        source_hash="source-1", source_locator_hash="sha256:" + "e" * 64,
        observed_at_start="2026-01-01T00:00:00+00:00",
        observed_at_end="2026-01-01T00:00:00+00:00", events=(event,),
    )


def _node_ids(conn: FakeConnection) -> set[str]:
    return set(conn.nodes)


def test_write_interface_matches_neo4j_store():
    write_methods = (
        "stage_operation", "promote_operation", "revoke_action_witness",
        "reconcile_session_action", "deactivate_supports", "resume_unpromoted",
        "stage_session_timeline", "promote_session_timeline",
    )
    for name in write_methods:
        assert inspect.signature(getattr(PgPiStore, name)) == inspect.signature(
            getattr(PiNeo4jStore, name)
        )


def test_stage_operation_is_scoped_and_idempotent():
    store, conn = _store()
    ticket = _ticket()
    store.stage_operation(_lease(), _window(), _result(), pg=FakePg(), ticket=ticket)
    first = _node_ids(conn)
    assert any(node.startswith("sha256:") for node in first)
    assert all(row["project"] == _PROJECT and row["version_key"] == _VERSION
               for row in conn.nodes.values())

    store.stage_operation(_lease(), _window(), _result(), pg=FakePg(), ticket=ticket)
    assert _node_ids(conn) == first
    witness = next(
        row for row in conn.nodes.values()
        if json.loads(row["props"]).get("action_id") == ticket.action_id
    )
    assert json.loads(witness["props"])["outcome"] == "applied"
    assert conn.rollbacks == 0


def test_stage_operation_fails_without_receipt_verifier():
    store, conn = _store()
    with pytest.raises(PiStoreError, match="receipt or payload mismatch"):
        store.stage_operation(
            _lease(), _window(), _result(),
            pg=FakePg(stage=True), ticket=_ticket(),
        )
    assert not conn.nodes


def test_promote_operation_is_idempotent():
    store, conn = _store()
    store.stage_operation(
        _lease(), _window(), _result(), pg=FakePg(), ticket=_ticket("stage")
    )
    kwargs = {
        "version_key": _VERSION, "generation": _GENERATION,
        "pg": FakePg(), "ticket": _ticket("promote", action_id="sha256:" + "8" * 64),
    }
    store.promote_operation(_PROJECT, _WINDOW, _OP, _EPOCH, **kwargs)
    operation = next(
        row for row in conn.nodes.values()
        if "status" in json.loads(row["props"])
        and json.loads(row["props"]).get("operation_id") == _OP
    )
    assert json.loads(operation["props"])["status"] == "PROMOTED"
    before = _node_ids(conn)
    store.promote_operation(_PROJECT, _WINDOW, _OP, _EPOCH, **kwargs)
    assert _node_ids(conn) == before


def test_graph_failure_propagates_instead_of_skipping():
    conn = FakeConnection(error=RuntimeError("connection lost"))
    store, _ = _store(conn)
    with pytest.raises(GraphStoreError, match="pg graph store operation failed"):
        store.stage_operation(
            _lease(), _window(), _result(), pg=FakePg(), ticket=_ticket()
        )


def test_timeline_stage_writes_fence_nodes():
    store, conn = _store()
    store.stage_session_timeline(
        _timeline(), version_key=_VERSION, generation=_GENERATION,
        pg=FakePg(), ticket=_ticket("timeline_stage"),
    )
    labels = {row["label"] for row in conn.nodes.values()}
    assert {"PiTimelineFence", "PiEventFence", "PiSession", "PiEvent"} <= labels
    assert all(row["version_key"] == _VERSION for row in conn.nodes.values())


def test_pg_flag_is_safe_and_selects_pg_store():
    env = {
        "LLM_BRAIN_GRAPH_STORE": "pg",
        "NEURON_LBRAIN_PGVECTOR_DSN": "postgresql://localhost/db",
    }
    store = build_pi_write_store_from_env(env)
    assert isinstance(store, PgPiStore)
    require_pi_store_writes_enabled(store, env)

    default = build_pi_write_store_from_env(
        {"LLM_BRAIN_NEO4J_URI": "bolt://localhost:7687"}
    )
    assert isinstance(default, PiNeo4jStore)
    with pytest.raises(RuntimeError, match="neo4j writes disabled"):
        require_pi_store_writes_enabled(default, {"LLM_BRAIN_GRAPH_STORE": "pg"})
def test_build_pi_runtime_uses_pg_store_when_selected(monkeypatch):
    monkeypatch.setattr(correction_cli, "PgVectorStore", lambda **kwargs: object())
    monkeypatch.setattr(correction_cli, "PiPgAuthorityAdapter", lambda pg: object())
    monkeypatch.setattr(correction_cli, "PiRpcClient", lambda **kwargs: object())
    _, store, _ = correction_cli.build_pi_runtime(
        environ={
            "LLM_BRAIN_GRAPH_STORE": "pg",
            "NEURON_LBRAIN_PGVECTOR_DSN": "postgresql://localhost/db",
        },
        pg_dsn="postgresql://localhost/db",
    )
    assert isinstance(store, PgPiStore)
