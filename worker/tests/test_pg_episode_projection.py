"""PgGraphStore.upsert_episode contract: stateful synthetic fakes only.

No DSN, network, live PostgreSQL, or production payloads. The fake plays both
a caller-owned connection shared by stores and an owned connection returned by
a patched ``_open_connection`` for transaction cleanup checks.
"""

from __future__ import annotations

from dataclasses import replace
import json

import pytest

from agent_knowledge.llm_brain_core.models import OntologyEpisode
from agent_knowledge.postgres_store.outbox_worker import GraphProjectionWorker
from agent_knowledge.postgres_store.pg_graph_store import (
    GraphNodeIdentityConflictError,
    GraphStoreError,
    PgGraphStore,
)
from agent_knowledge.postgres_store.pgvector_store import GraphOutboxJob

_PROJECT = "neurons"
_BRAIN = f"/project/{_PROJECT}"
_V1 = "sha256:" + "a" * 64
_V2 = "sha256:" + "b" * 64
_AUTH_HASH = "sha256:" + "c" * 64
_OTHER_HASH = "sha256:" + "d" * 64
_TRANSIENT = "TRANSIENT_ONLY_MARKER"
_REFS = ("ref:shared:1", "ref:shared:1")
_EVENTS = ("evt:source:1",)


def _episode(
    *,
    project: str = _PROJECT,
    brain_id: str | None = None,
    version_key: str | None = None,
    refs: tuple[str, ...] = _REFS,
    events: tuple[str, ...] = _EVENTS,
    extraction_text: str = "",
) -> OntologyEpisode:
    payload: dict[str, object] = {
        "project": project,
        "brain_id": brain_id if brain_id is not None else f"/project/{project}",
        "authority_memory_id": "card:authority:1",
        "content_hash": _AUTH_HASH,
        "title": "Title",
        "summary": "Summary",
    }
    if version_key is not None:
        payload["version_key"] = version_key
    return OntologyEpisode.from_payload(
        event_id="evt:projection:1",
        entity_type="Decision",
        natural_id="decision:authority:1",
        payload=payload,
        source_ref_ids=refs,
        source_event_ids=events,
        extraction_text=extraction_text,
    )


class _Cursor:
    def __init__(self, conn: "_Conn") -> None:
        self.conn = conn

    def __enter__(self) -> "_Cursor":
        return self

    def __exit__(self, *_exc: object) -> bool:
        return False

    def execute(self, sql: str, params: object = None) -> None:
        self.conn.execute(sql, params)

    def executemany(self, sql: str, params_seq: object = None) -> None:
        self.conn.executemany(sql, list(params_seq or []))

    def fetchone(self) -> object:
        return self.conn.one

    def fetchall(self) -> list[dict]:
        return list(self.conn.many)


class _Conn:
    """Root keyed by its real PK; identity SELECT checks label/project/version."""

    def __init__(self, *, fail_edges: bool = False) -> None:
        self.fail_edges = fail_edges
        self.root: tuple[object, ...] = ()
        self.roots: dict[str, dict[str, object]] = {}
        self.batch: list[tuple[object, ...]] = []
        self.edges: list[tuple[object, ...]] = []
        self.one: object = None
        self.many: list[dict] = []
        self.commits = 0
        self.rollbacks = 0
        self.closes = 0

    def cursor(self) -> _Cursor:
        return _Cursor(self)

    def execute(self, sql: str, params: object = None) -> None:
        text = " ".join(sql.split())
        values = tuple(params or ())
        if "DO NOTHING" in text and "RETURNING node_id" in text:
            self.root = values[:6]
            node_id, label, project, version_key, content_hash, _props = self.root
            key = str(node_id)
            if key in self.roots:
                self.one = None
            else:
                self.roots[key] = {
                    "label": label,
                    "project": project,
                    "version_key": version_key,
                    "content_hash": content_hash,
                }
                self.one = {"node_id": node_id}
            return
        if "SELECT content_hash" in text:
            key, label, project, version_key = (str(value) for value in values[:4])
            row = self.roots.get(key)
            if row is not None and (
                row["label"], row["project"], row["version_key"]
            ) == (label, project, version_key):
                self.one = {"content_hash": row["content_hash"]}
            else:
                self.one = None
            return
        if "FROM unnest(" in text:
            self.batch.append(values)
            self.many = [{"node_id": node_id} for node_id in values[0]]
            return
        if "INSERT INTO graph_edges" in text:
            self.edges.append(values[:6])
            if self.fail_edges:
                raise RuntimeError("synthetic edge failure")

    def executemany(self, sql: str, rows: list[object]) -> None:
        self.edges.extend(tuple(row)[:6] for row in rows)
        if self.fail_edges:
            raise RuntimeError("synthetic edge failure")

    def commit(self) -> None:
        self.commits += 1

    def rollback(self) -> None:
        self.rollbacks += 1

    def close(self) -> None:
        self.closes += 1


def _keys(conn: _Conn) -> tuple[dict[str, list[str]], list[tuple[str, str, str]]]:
    batch = conn.batch[0]
    labels: dict[str, list[str]] = {}
    for node_id, label in zip(batch[0], batch[1]):
        labels.setdefault(str(label), []).append(str(node_id))
    edges = [(str(src), str(rel), str(dst)) for src, dst, rel, *_ in conn.edges]
    return labels, edges


def test_upsert_episode_writes_root_batch_nodes_and_three_directed_edges() -> None:
    conn = _Conn()
    episode = _episode(extraction_text=_TRANSIENT)
    assert PgGraphStore(connection=conn).upsert_episode(episode) == "inserted"

    root_id, label, project, version, content_hash, root_props = conn.root
    assert (label, str(project), str(content_hash)) == ("OntologyEpisode", _PROJECT, episode.content_hash)
    assert str(version).startswith("sha256:")
    labels, edges = _keys(conn)
    assert set(labels) == {"ProjectionEntity", "ProjectionSourceRef", "ProjectionSourceEvent"}
    assert len(labels["ProjectionEntity"]) == len(labels["ProjectionSourceEvent"]) == 1
    assert len(labels["ProjectionSourceRef"]) == 1  # repeated ref ids fold
    assert edges == sorted(
        [
            (str(root_id), "DESCRIBES", labels["ProjectionEntity"][0]),
            (str(root_id), "REFERENCES", labels["ProjectionSourceRef"][0]),
            (str(root_id), "DERIVED_FROM", labels["ProjectionSourceEvent"][0]),
        ]
    )
    assert all(str(edge[3]) == project and str(edge[4]) == version for edge in conn.edges)
    props = [str(root_props), *map(str, conn.batch[0][5]), *(str(edge[5]) for edge in conn.edges)]
    assert all(_TRANSIENT not in text for text in props)


def test_duplicate_adds_no_batch_or_edges_and_never_commits_caller_connection() -> None:
    conn = _Conn()
    episode = _episode()
    assert PgGraphStore(connection=conn).upsert_episode(episode) == "inserted"
    batch_count, edge_count = len(conn.batch), len(conn.edges)

    assert PgGraphStore(connection=conn).upsert_episode(episode) == "duplicate"
    assert (len(conn.batch), len(conn.edges)) == (batch_count, edge_count)
    assert (conn.commits, conn.closes) == (0, 0)


def test_fresh_fakes_produce_identical_node_and_edge_keys() -> None:
    episode = _episode(version_key=_V1)
    first, second = _Conn(), _Conn()
    assert PgGraphStore(connection=first).upsert_episode(episode) == "inserted"
    assert PgGraphStore(connection=second).upsert_episode(episode) == "inserted"
    assert first.root == second.root
    assert _keys(first) == _keys(second)


def test_same_episode_id_with_changed_hash_is_rejected() -> None:
    conn = _Conn()
    store = PgGraphStore(connection=conn)
    episode = _episode()
    assert store.upsert_episode(episode) == "inserted"

    changed = replace(episode, content_hash=_OTHER_HASH)
    assert changed.episode_id == episode.episode_id
    with pytest.raises(GraphNodeIdentityConflictError):
        store.upsert_episode(changed)


def test_same_episode_id_separates_project_only_and_version_only() -> None:
    conn = _Conn()
    store = PgGraphStore(connection=conn)
    base = _episode(version_key=_V1)
    variants = (
        replace(base, payload={**base.payload, "project": "other", "brain_id": "/project/other"}),
        replace(base, payload={**base.payload, "version_key": _V2}),
    )
    seen = []
    for episode in (base, *variants):
        assert episode.episode_id == base.episode_id
        assert store.upsert_episode(episode) == "inserted"
        seen.append((str(conn.root[0]), str(conn.root[2]), str(conn.root[3]), _keys(conn)[1]))
    assert len({row[0] for row in seen}) == 3
    assert {(row[1], row[2]) for row in seen} == {
        (_PROJECT, _V1), ("other", _V1), (_PROJECT, _V2)
    }
    assert len({tuple(row[3]) for row in seen}) == 3


def test_missing_version_key_is_allowed_but_invalid_scope_is_rejected() -> None:
    store = PgGraphStore(connection=_Conn())
    assert store.upsert_episode(_episode()) == "inserted"
    with pytest.raises((ValueError, GraphStoreError)):
        store.upsert_episode(_episode(version_key="not-a-version"))
    with pytest.raises((ValueError, GraphStoreError)):
        store.upsert_episode(_episode(brain_id="/project/other"))


def test_edge_failure_rolls_back_owned_connection(monkeypatch: pytest.MonkeyPatch) -> None:
    conn = _Conn(fail_edges=True)
    store = PgGraphStore(dsn="postgresql://hidden/test")
    monkeypatch.setattr(store, "_open_connection", lambda: conn)
    with pytest.raises(GraphStoreError):
        store.upsert_episode(_episode())
    assert conn.commits == 0
    assert conn.rollbacks >= 1
    assert conn.closes >= 1


class _LeaseStore:
    """Leased outbox seam; a non-None connection disables the heartbeat thread."""

    connection = object()

    def __init__(self, job: GraphOutboxJob) -> None:
        self.jobs = [job]
        self.completed: list[dict] = []
        self.failed: list[dict] = []

    def claim_graph_projection_leases(self, **_kwargs: object) -> list[GraphOutboxJob]:
        jobs, self.jobs = self.jobs, []
        return jobs

    def mark_graph_projection_completed(self, **kwargs: object) -> None:
        self.completed.append(dict(kwargs))

    def mark_graph_projection_failed(self, **kwargs: object) -> None:
        self.failed.append(dict(kwargs))


def _job(projection_id: int) -> tuple[GraphOutboxJob, dict[str, object]]:
    payload: dict[str, object] = {
        "source_type": "memory_card",
        "source_id": "card:authority:1",
        "source_revision": _AUTH_HASH,
        "content_hash": _AUTH_HASH,
        "authority_memory_id": "card:authority:1",
        "project": _PROJECT,
        "brain_id": _BRAIN,
        "card_type": "decision",
        "title": "Title",
        "summary": "Summary",
        "typed_payload": {"rule": "Rule"},
        "lifecycle_state": "accepted",
        "currentness": "current",
    }
    job = GraphOutboxJob(
        projection_id=projection_id,
        source_type="memory_card",
        source_id="card:authority:1",
        source_revision=_AUTH_HASH,
        content_hash=_AUTH_HASH,
        episode_payload=payload,
        status="processing",
        fencing_token=projection_id,
    )
    return job, payload


def _run(conn: _Conn, projection_id: int) -> tuple[_LeaseStore, GraphProjectionWorker, dict[str, object]]:
    job, payload = _job(projection_id)
    store = _LeaseStore(job)
    worker = GraphProjectionWorker(
        store=store,
        graph_adapter=PgGraphStore(connection=conn),
        worker_id=f"w-pg-{projection_id}",
    )
    assert worker.run_once() == 1
    return store, worker, payload


def test_worker_preserves_authority_in_root_payload() -> None:
    conn = _Conn()
    store, worker, payload = _run(conn, 1)
    assert len(store.completed) == 1 and store.failed == []
    assert worker.last_batch_completed == 1
    preserved = json.loads(str(conn.root[5]))["payload"]
    assert preserved["authority_memory_id"] == payload["authority_memory_id"]
    assert preserved["content_hash"] == payload["content_hash"]


def test_worker_completes_duplicate_redelivery() -> None:
    conn = _Conn()
    _run(conn, 1)
    store, worker, _payload = _run(conn, 2)
    assert len(store.completed) == 1 and store.failed == []
    assert worker.last_batch_completed == 1


def test_worker_never_completes_failed_upsert() -> None:
    store, worker, _payload = _run(_Conn(fail_edges=True), 3)
    assert store.completed == []
    assert len(store.failed) == 1
    assert worker.last_batch_failed == 1
