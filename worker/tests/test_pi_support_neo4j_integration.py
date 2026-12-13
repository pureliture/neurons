"""Opt-in tests against an explicitly isolated local Neo4j database."""
from __future__ import annotations

import os
import json
import re
import subprocess
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier, Event
from urllib.parse import urlparse
from uuid import uuid4

import pytest
from neo4j import GraphDatabase

from agent_knowledge.llm_brain_core.pi_compact.neo4j_store import PiNeo4jStore, PiStoreError


def _verify_disposable_container(container_id: str, nonce: str) -> None:
    """Verify the named process and create a marker only inside that container."""
    if not re.fullmatch(r"[0-9a-f]{64}", container_id) or not re.fullmatch(r"[0-9a-f]{32}", nonce):
        pytest.fail("disposable container ID and nonce are required")
    try:
        proc = subprocess.run(["docker", "inspect", container_id], check=True,
                              capture_output=True, text=True, timeout=20)
        item = json.loads(proc.stdout)[0]
        config, host = item["Config"], item["HostConfig"]
        labels = config.get("Labels") or {}
        valid = (
            item["Id"] == container_id and item["State"]["Running"] is True
            and config["Image"] == "neo4j:5.26-community"
            and "NEO4J_AUTH=none" in config.get("Env", [])
            and labels.get("ai.codex.pi-disposable") == "true"
            and labels.get("ai.codex.pi-nonce") == nonce
            and host.get("AutoRemove") is True and not host.get("Privileged")
            and host.get("NetworkMode") == "bridge" and not host.get("Binds")
            and all(mount.get("Type") == "volume" and re.fullmatch(r"[0-9a-f]{64}", mount.get("Name", ""))
                    for mount in item.get("Mounts", []))
        )
        if not valid:
            pytest.fail("container is not a verified disposable Neo4j instance")
        subprocess.run(
            ["docker", "exec", container_id, "cypher-shell", "-a", "bolt://localhost:7687",
             f"MERGE (:PiTestInstance {{nonce:'{nonce}'}})"],
            check=True, capture_output=True, text=True, timeout=20,
        )
    except (OSError, subprocess.SubprocessError, ValueError, KeyError, IndexError):
        pytest.fail("disposable Neo4j container verification failed")


def test_disposable_guard_rejects_bind_mount_before_container_write(monkeypatch):
    container_id, nonce = "a" * 64, "b" * 32
    item = {"Id": container_id, "State": {"Running": True},
            "Config": {"Image": "neo4j:5.26-community", "Env": ["NEO4J_AUTH=none"],
                       "Labels": {"ai.codex.pi-disposable": "true", "ai.codex.pi-nonce": nonce}},
            "HostConfig": {"AutoRemove": True, "Privileged": False, "NetworkMode": "bridge", "Binds": []},
            "Mounts": [{"Type": "bind"}]}
    calls = []
    def fake_run(argv, **kwargs):
        calls.append(argv)
        return subprocess.CompletedProcess(argv, 0, stdout=json.dumps([item]), stderr="")
    monkeypatch.setattr(subprocess, "run", fake_run)
    with pytest.raises(pytest.fail.Exception, match="not a verified disposable"):
        _verify_disposable_container(container_id, nonce)
    assert len(calls) == 1 and calls[0][1] == "inspect"


def _require_disposable_marker(session, nonce: str) -> None:
    marker = session.run("MATCH (m:PiTestInstance {nonce:$nonce}) RETURN count(m) AS n", nonce=nonce).single(strict=True)
    if marker["n"] != 1:
        pytest.fail("Bolt endpoint does not match the verified disposable container")


def test_disposable_guard_rejects_foreign_bolt_endpoint_before_writes():
    class ForeignSession:
        def __init__(self):
            self.queries = []
        def run(self, query, **kwargs):
            self.queries.append(query)
            return self
        def single(self, strict):
            return {"n": 0}
    session = ForeignSession()
    with pytest.raises(pytest.fail.Exception, match="does not match"):
        _require_disposable_marker(session, "a" * 32)
    assert len(session.queries) == 1 and session.queries[0].startswith("MATCH ")


@pytest.fixture(scope="session")
def disposable_identity():
    uri = os.environ.get("PI_TEST_NEO4J_URI", "")
    if os.environ.get("PI_TEST_NEO4J_ISOLATED") != "yes":
        pytest.skip("requires an explicitly isolated Neo4j")
    parsed = urlparse(uri)
    if (parsed.scheme != "bolt" or parsed.hostname not in {"127.0.0.1", "localhost", "::1"}
            or parsed.username is not None or parsed.password is not None
            or parsed.path or parsed.query or parsed.fragment):
        pytest.fail("integration database must use a loopback address")
    nonce = os.environ.get("PI_TEST_NEO4J_NONCE", "")
    _verify_disposable_container(os.environ.get("PI_TEST_NEO4J_CONTAINER_ID", ""), nonce)
    return uri, nonce


@pytest.fixture
def isolated_graph(disposable_identity):
    uri, nonce = disposable_identity
    driver = GraphDatabase.driver(uri, auth=None)
    project = "pi-test-" + uuid4().hex
    try:
        with driver.session() as session:
            _require_disposable_marker(session, nonce)
            session.run("CREATE CONSTRAINT pi_test_support IF NOT EXISTS FOR (s:PiSupport) REQUIRE (s.project, s.support_id) IS UNIQUE").consume()
            session.run("CREATE CONSTRAINT pi_test_fence IF NOT EXISTS FOR (s:PiSupportFence) REQUIRE (s.project, s.support_id) IS UNIQUE").consume()
            session.run("CREATE CONSTRAINT pi_test_operation IF NOT EXISTS FOR (s:PiOperation) REQUIRE (s.project, s.operation_id) IS UNIQUE").consume()
            session.run("CREATE CONSTRAINT pi_test_operation_fence IF NOT EXISTS FOR (s:PiOperationFence) REQUIRE (s.project, s.operation_id) IS UNIQUE").consume()
            session.run("CREATE CONSTRAINT pi_test_fact_v IF NOT EXISTS FOR (f:PiFact) REQUIRE (f.project, f.version_key, f.fact_id) IS UNIQUE").consume()
            session.run("CREATE CONSTRAINT pi_test_entity_v IF NOT EXISTS FOR (e:PiEntity) REQUIRE (e.project, e.version_key, e.canonical_key) IS UNIQUE").consume()
            session.run("CREATE CONSTRAINT pi_test_session IF NOT EXISTS FOR (s:PiSession) REQUIRE (s.project, s.version_key, s.session_id_hash) IS UNIQUE").consume()
            session.run("CREATE CONSTRAINT pi_test_event IF NOT EXISTS FOR (s:PiEvent) REQUIRE (s.project, s.version_key, s.event_id) IS UNIQUE").consume()
            session.run("CREATE CONSTRAINT pi_test_timeline_fence IF NOT EXISTS FOR (s:PiTimelineFence) REQUIRE (s.project, s.version_key, s.session_id_hash) IS UNIQUE").consume()
            session.run("CREATE CONSTRAINT pi_test_event_fence IF NOT EXISTS FOR (s:PiEventFence) REQUIRE (s.project, s.version_key, s.event_id) IS UNIQUE").consume()
            session.run("CALL db.awaitIndexes(60)").consume()
    except BaseException:
        driver.close()
        raise
    try:
        yield driver, project
    finally:
        try:
            with driver.session() as session:
                session.run("MATCH (n {project:$project}) DETACH DELETE n", project=project).consume()
        finally:
            driver.close()


def test_isolated_graph_fixture_closes_driver_when_setup_fails(monkeypatch):
    closed = []

    class Result:
        def consume(self):
            return None

    class Session:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def run(self, query, **kwargs):
            if "pi_test_fence" in query:
                raise RuntimeError("constraint failed")
            return Result()

    class Driver:
        def session(self):
            return Session()

        def close(self):
            closed.append(True)

    monkeypatch.setattr(GraphDatabase, "driver", lambda *args, **kwargs: Driver())
    monkeypatch.setattr(
        "test_pi_support_neo4j_integration._require_disposable_marker",
        lambda session, nonce: None,
    )
    fixture = isolated_graph.__wrapped__(("bolt://127.0.0.1:7687", "a" * 32))

    with pytest.raises(RuntimeError, match="constraint failed"):
        next(fixture)

    assert closed == [True]


def test_isolated_graph_fixture_closes_driver_when_teardown_delete_fails(monkeypatch):
    closed = []

    class Result:
        def consume(self):
            return None

    class Session:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def run(self, query, **kwargs):
            if "DETACH DELETE" in query:
                raise RuntimeError("cleanup failed")
            return Result()

    class Driver:
        def session(self):
            return Session()

        def close(self):
            closed.append(True)

    monkeypatch.setattr(GraphDatabase, "driver", lambda *args, **kwargs: Driver())
    monkeypatch.setattr(
        "test_pi_support_neo4j_integration._require_disposable_marker",
        lambda session, nonce: None,
    )
    fixture = isolated_graph.__wrapped__(("bolt://127.0.0.1:7687", "a" * 32))
    next(fixture)

    with pytest.raises(RuntimeError, match="cleanup failed"):
        next(fixture)

    assert closed == [True]


def _payload(project: str, version: str, quote: str = "sha256:" + "a" * 64):
    support = {
        "support_id": "sha256:" + "b" * 64, "window_id": "sha256:" + "d" * 64, "fact_id": "fact",
        "entity_key": "", "source_ordinal": 1, "redacted_utf8_start": 0,
        "redacted_utf8_end": 2, "quote_sha256": quote, "observed_at": None,
        "timestamp_quality": "missing",
    }
    return {"project": project, "version_key": version, "generation": 1, "window_id": "sha256:" + "d" * 64,
            "operation_id": "sha256:" + "e" * 64, "lease_epoch": 1, "session_id_hash": "session",
            "extractor_version": "extractor", "prompt_version": "prompt", "operation_kind": "window",
            "source_hash": "source", "source_locator_hash": "locator", "provider": "test",
            "entities": [], "facts": [], "fact_supports": [support], "entity_supports": []}


def _stage(driver, payload):
    with driver.session() as session:
        session.execute_write(PiNeo4jStore._stage_tx, payload)


def test_schema_inventory_reads_real_constraints_and_online_indexes(isolated_graph):
    driver, project = isolated_graph
    store = PiNeo4jStore(driver=driver, read_allowlist=(project,))
    first = store.identity_schema_inventory()
    second = store.identity_schema_inventory()
    assert first == second and first["fingerprint"].startswith("sha256:")
    constraints = {row["name"]: row for row in first["constraints"]}
    indexes = {row["name"]: row for row in first["indexes"]}
    fact = constraints["pi_test_fact_v"]
    assert fact["labelsOrTypes"] == ["PiFact"]
    assert fact["properties"] == ["project", "version_key", "fact_id"]
    assert fact["createStatement"] and indexes[fact["ownedIndex"]]["state"] == "ONLINE"
    with driver.session() as session:
        assert session.run("MATCH (n {project:$p}) RETURN count(n) AS n", p=project).single(strict=True)["n"] == 0


def test_existing_support_version_and_payload_conflicts_rollback(isolated_graph):
    driver, project = isolated_graph
    _stage(driver, _payload(project, "v1"))
    for changed in (_payload(project, "v2"), _payload(project, "v1", "sha256:" + "c" * 64)):
        with pytest.raises(PiStoreError, match="payload conflict"):
            _stage(driver, changed)
    with driver.session() as session:
        row = session.run("MATCH (s:PiSupport {project:$p}) RETURN s.version_key AS v, s.quote_sha256 AS q", p=project).single(strict=True)
        assert dict(row) == {"v": "v1", "q": "sha256:" + "a" * 64}


def test_existing_support_wrong_target_aborts_stage_without_mutation(isolated_graph):
    driver, project = isolated_graph
    payload = _payload(project, "v1")
    _stage(driver, payload)
    with driver.session() as session:
        session.run("""MATCH (s:PiSupport {project:$p})
                       CREATE (f:PiFact {project:$p, version_key:'v2', fact_id:'other'})
                       CREATE (s)-[:SUPPORTS]->(f)""", p=project).consume()
    with pytest.raises(PiStoreError, match="target relationship conflict"):
        _stage(driver, payload)
    with driver.session() as session:
        row = session.run("""MATCH (s:PiSupport {project:$p})-[r:SUPPORTS]->(f)
                             RETURN count(r) AS n, collect(f.version_key) AS versions""", p=project).single(strict=True)
        assert row["n"] == 1 and row["versions"] == ["v2"]


def test_existing_operation_rejects_changed_payload(isolated_graph):
    driver, project = isolated_graph
    payload = _payload(project, "v1")
    _stage(driver, payload)
    changed = {**payload, "facts": [{"fact_id": "changed"}]}
    with pytest.raises(PiStoreError, match="identity or payload conflict"):
        _stage(driver, changed)
    with driver.session() as session:
        row = session.run("""MATCH (o:PiOperation {project:$p})
                             OPTIONAL MATCH (f:PiFact {project:$p})
                             RETURN o.payload_hash AS digest, count(f) AS facts""", p=project).single(strict=True)
        assert row["digest"].startswith("sha256:") and row["facts"] == 0


@pytest.mark.parametrize("claim", ["version", "payload"])
def test_concurrent_conflicting_support_claims_have_one_winner(isolated_graph, claim):
    driver, project = isolated_graph
    barrier = Barrier(2)
    def write(index):
        barrier.wait(timeout=10)
        try:
            version = "v2" if claim == "version" and index else "v1"
            quote = "sha256:" + ("c" if claim == "payload" and index else "a") * 64
            _stage(driver, _payload(project, version, quote))
            return "ok"
        except PiStoreError:
            return "conflict"
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(write, (0, 1)))
    assert sorted(results) == ["conflict", "ok"]
    with driver.session() as session:
        assert session.run("MATCH (s:PiSupport {project:$p}) RETURN count(s) AS n", p=project).single(strict=True)["n"] == 1


def test_concurrent_distinct_operations_contend_on_support_fence(isolated_graph):
    driver, project = isolated_graph
    barrier = Barrier(2)
    def write(index):
        payload = _payload(project, "v1", "sha256:" + ("a" if index == 0 else "c") * 64)
        payload["operation_id"] = "sha256:" + ("e" if index == 0 else "f") * 64
        barrier.wait(timeout=10)
        try:
            _stage(driver, payload)
            return "ok"
        except PiStoreError:
            return "conflict"
    with ThreadPoolExecutor(max_workers=2) as pool:
        assert sorted(pool.map(write, (0, 1))) == ["conflict", "ok"]
    with driver.session() as session:
        supports = session.run("MATCH (s:PiSupport {project:$p}) RETURN count(s) AS n", p=project).single(strict=True)["n"]
        operations = session.run("MATCH (o:PiOperation {project:$p}) RETURN count(o) AS n", p=project).single(strict=True)["n"]
        assert supports == operations == 1


def test_legacy_support_without_version_is_not_backfilled(isolated_graph):
    driver, project = isolated_graph
    payload = _payload(project, "v1")
    with driver.session() as session:
        session.run("CREATE (:PiSupport {project:$p, support_id:$sid})", p=project,
                    sid=payload["fact_supports"][0]["support_id"]).consume()
    with pytest.raises(PiStoreError, match="version provenance unavailable"):
        _stage(driver, payload)
    with driver.session() as session:
        assert session.run("MATCH (s:PiSupport {project:$p}) RETURN s.version_key AS v", p=project).single(strict=True)["v"] is None


@pytest.mark.parametrize("label,key", [("PiFact", "fact_id"), ("PiEntity", "canonical_key"), ("PiOperation", "operation_id")])
def test_legacy_unversioned_node_blocks_stage(isolated_graph, label, key):
    driver, project = isolated_graph
    with driver.session() as session:
        session.run(f"CREATE (n:{label} {{project:$p, {key}:$key}})", p=project, key="legacy").consume()
    with pytest.raises(PiStoreError, match="version provenance unavailable"):
        _stage(driver, _payload(project, "v1"))
    with driver.session() as session:
        assert session.run("MATCH (n {project:$p}) RETURN count(n) AS n", p=project).single(strict=True)["n"] == 1


def test_fact_candidates_and_support_relationships_are_version_scoped(isolated_graph):
    driver, project = isolated_graph
    for index, version in enumerate(("v1", "v2"), 1):
        payload = _payload(project, version)
        payload["operation_id"] = "sha256:" + str(index + 2) * 64
        payload["fact_supports"][0]["support_id"] = "sha256:" + str(index) * 64
        with driver.session() as session:
            session.run("CREATE (:PiFact {project:$p, version_key:$v, fact_id:'fact', operation_id:$op, subject_key:'subject', predicate:'predicate', fact_text:'needle', currentness:'current', search_text:'needle', timestamp_quality:'missing'})", p=project, v=version, op=payload["operation_id"]).consume()
        _stage(driver, payload)
        with driver.session() as session:
            session.run("MATCH (o:PiOperation {project:$p, version_key:$v}) SET o.status='PROMOTED'", p=project, v=version).consume()
    store = PiNeo4jStore(driver=driver, read_allowlist=(project,))
    for index, version in enumerate(("v1", "v2"), 1):
        rows = store.query_fact_candidates(project, "needle", version_key=version, generation=1)
        assert len(rows) == 1
        assert rows[0].supports == ("sha256:" + str(index) * 64,)
    with pytest.raises(PiStoreError):
        store.query_fact_candidates(project, "needle")


def test_conflicting_writer_waits_for_uncommitted_support_then_fails(isolated_graph):
    driver, project = isolated_graph
    locked, attempted, release, finished = Event(), Event(), Event(), Event()

    def first():
        def transaction(tx):
            PiNeo4jStore._stage_tx(tx, _payload(project, "v1"))
            locked.set()
            assert release.wait(10)
        with driver.session() as session:
            session.execute_write(transaction)

    def second():
        assert locked.wait(10)
        def transaction(tx):
            attempted.set()
            payload = _payload(project, "v2")
            payload["operation_id"] = "sha256:" + "f" * 64
            PiNeo4jStore._stage_tx(tx, payload)
        try:
            with driver.session() as session:
                session.execute_write(transaction)
        finally:
            finished.set()

    with ThreadPoolExecutor(max_workers=2) as pool:
        one = pool.submit(first)
        two = pool.submit(second)
        try:
            assert attempted.wait(10)
            assert not finished.wait(0.5)
        finally:
            release.set()
        one.result(timeout=10)
        with pytest.raises(PiStoreError, match="payload conflict"):
            two.result(timeout=10)


def test_support_retry_preserves_dispute_state(isolated_graph):
    driver, project = isolated_graph
    payload = _payload(project, "v1")
    _stage(driver, payload)
    with driver.session() as session:
        session.run("MATCH (s:PiSupport {project:$p}) SET s.active=false, s.disputed=true", p=project).consume()
    _stage(driver, payload)
    with driver.session() as session:
        row = session.run("MATCH (s:PiSupport {project:$p}) RETURN count(s) AS n, collect(s.active) AS active, collect(s.disputed) AS disputed", p=project).single(strict=True)
        assert dict(row) == {"n": 1, "active": [False], "disputed": [True]}


@pytest.mark.parametrize("label", ["PiSupport", "PiSupportFence"])
def test_stage_fails_before_writes_without_identity_constraint(isolated_graph, label):
    driver, project = isolated_graph
    name = "pi_test_support" if label == "PiSupport" else "pi_test_fence"
    with driver.session() as session:
        session.run(f"DROP CONSTRAINT {name} IF EXISTS").consume()
    try:
        with pytest.raises(PiStoreError, match="constraint unavailable"):
            _stage(driver, _payload(project, "v1"))
        with driver.session() as session:
            assert session.run("MATCH (n {project:$p}) RETURN count(n) AS n", p=project).single(strict=True)["n"] == 0
    finally:
        with driver.session() as session:
            session.run(f"CREATE CONSTRAINT {name} IF NOT EXISTS FOR (s:{label}) REQUIRE (s.project, s.support_id) IS UNIQUE").consume()
            session.run("CALL db.awaitIndexes(60)").consume()


@pytest.mark.parametrize("label,name,key,field", [
    ("PiFact", "pi_test_fact_v", "fact_id", "facts"),
    ("PiEntity", "pi_test_entity_v", "canonical_key", "entities"),
])
def test_stage_fails_without_versioned_identity_constraint(isolated_graph, label, name, key, field):
    driver, project = isolated_graph
    with driver.session() as session:
        session.run(f"DROP CONSTRAINT {name} IF EXISTS").consume()
    try:
        payload = _payload(project, "v1")
        payload[field] = [{key: "test"}]
        with pytest.raises(PiStoreError, match="versioned identity constraint unavailable"):
            _stage(driver, payload)
        with driver.session() as session:
            assert session.run("MATCH (n {project:$p}) RETURN count(n) AS n", p=project).single(strict=True)["n"] == 0
    finally:
        with driver.session() as session:
            session.run(f"CREATE CONSTRAINT {name} IF NOT EXISTS FOR (n:{label}) REQUIRE (n.project,n.version_key,n.{key}) IS UNIQUE").consume()
            session.run("CALL db.awaitIndexes(60)").consume()
