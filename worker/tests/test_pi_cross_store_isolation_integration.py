"""Cross-store primitive checks using two independently verified disposable DBs."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from threading import Event

import psycopg
import pytest

from agent_knowledge.llm_brain_core.pi_compact.neo4j_store import PiNeo4jStore, PiStoreError
from agent_knowledge.llm_brain_core.pi_compact.adapter import PiNeo4jGraphMemoryAdapter
from agent_knowledge.llm_brain_core.pi_compact.models import SourceCursor, stable_operation_id, stable_pi_version_key
from agent_knowledge.llm_brain_core.pi_compact.timeline import SessionTimeline, TimelineEvent, stable_event_id
from test_pi_registry_postgres_integration import _commit_case, disposable_postgres, legacy_pg_project, pg_project
from agent_knowledge.postgres_store.pgvector_store import PgVectorStore
from test_pi_support_neo4j_integration import disposable_identity, isolated_graph


def _project_operation(store, graph, project, window, cursor, lease, version, generation, result, digits):
    store.commit_fenced_pi_window(lease, window["window_id"], result["operation_id"], cursor)
    lease["committed_cursor"] = cursor
    for phase, digit in zip(("stage", "promote"), digits):
        action = "sha256:" + (digit + str(generation) + digit * 64)[:64]
        ticket = store.begin_fenced_pi_graph_action(lease, window["window_id"], result["operation_id"], phase=phase, action_id=action)
        if phase == "stage":
            graph.stage_operation(lease, window, result, pg=store, ticket=ticket)
        else:
            graph.promote_operation(project, window["window_id"], result["operation_id"], lease["lease_epoch"],
                                    version_key=version, generation=generation, pg=store, ticket=ticket)
        store.finish_fenced_pi_graph_action(project, version, generation, window["window_id"], result["operation_id"],
                                            phase=phase, action_id=action)


def _forged_ticket(project, version, lease, window, result, phase):
    from agent_knowledge.llm_brain_core.pi_compact.models import PiGraphAction
    return PiGraphAction(
        project=project, version_key=version, generation=1,
        session_id_hash=lease["session_id_hash"], window_id=window["window_id"],
        operation_id=result["operation_id"], phase=phase,
        action_id="sha256:" + "0" * 64, owner=lease["owner"], lease_epoch=lease["lease_epoch"],
    )


def _read(graph, store, project):
    result = PiNeo4jGraphMemoryAdapter(graph, store).search_context(
        brain_id=project, query="synthetic", entity_types=["PiFact"])
    return {"status": result.status, "facts": [e.payload.get("fact_text") for e in result.episodes],
            "details": list(result.details)}


def _transition(store, dsn, project, active, write):
    with psycopg.connect(dsn) as conn:
        conn.execute("UPDATE pi_version_session_leases SET lease_until=clock_timestamp()-interval '1 second' WHERE project=%s", (project,))
    epoch = store.begin_pi_version_drain(project, 1)
    return store.complete_pi_version_transition(project, registry_epoch=epoch, active_version_key=active, write_version_key=write)



def test_legacy_graph_inventory_validates_pg_and_timeline_without_mutation(legacy_pg_project, isolated_graph):
    dsn, project, version = legacy_pg_project
    driver, _ = isolated_graph
    from agent_knowledge.postgres_store.pgvector_store import PgVectorStore
    store = PgVectorStore(dsn=dsn)
    graph = PiNeo4jStore(driver=driver)
    session_id, window_id = "sha256:" + "1" * 64, "sha256:" + "2" * 64
    source, locator, content = ("sha256:" + digit * 64 for digit in ("6", "7", "8"))
    lease = store.acquire_pi_session_lease(project, session_id, "legacy-owner", 90)
    window = {"project": project, "session_id_hash": session_id, "window_id": window_id}
    evidence = {"source_ordinal": 1, "redacted_utf8_start": 0, "redacted_utf8_end": 2,
                "quote_sha256": "sha256:" + "3" * 64, "observed_at": None, "timestamp_quality": "missing"}
    fact = {"fact_id": "fact", "slot_key": "slot", "subject_key": "subject", "predicate": "is",
            "object_value": "value", "object_entity_key": None, "fact_text": "synthetic legacy fact",
            "slot_cardinality": "one", "state_change": "asserted", "prior_value_hint": None,
            "asserted_at": None, "timestamp_quality": "missing", "evidence": [evidence]}
    operation = stable_operation_id(window_id, "synthetic-extractor", "synthetic-prompt", "window")
    result = {"window_id": window_id, "operation_id": operation, "extractor_version": "synthetic-extractor",
              "prompt_version": "synthetic-prompt", "operation_kind": "window", "entities": [], "facts": [fact]}
    cursor = SourceCursor(source_ordinal=1, redacted_utf8_offset=2, prefix_digest="sha256:" + "5" * 64)
    store.save_durable_pi_extraction(lease, window, result)
    store.commit_pi_window_operation(lease, window_id, operation, cursor)
    store.mark_pi_operation_promoted(project, window_id, operation)
    with psycopg.connect(dsn) as conn:
        support = conn.execute("SELECT support_id FROM pi_fact_supports WHERE project=%s", (project,)).fetchone()[0]
        conn.execute("UPDATE pi_session_leases SET lease_until=clock_timestamp()-interval '1 second' WHERE project=%s", (project,))
    event = stable_event_id(project=project, session_id_hash=session_id, role="prompt", ordinal=1, content_hash=content)
    projection = PiNeo4jStore._prepare({"project": project, "session_id_hash": session_id, "version_key": version,
                                         "generation": 1, "lease_epoch": 1}, window, result)["facts"][0]
    fact_props = {**projection, "project": project, "operation_id": operation, "window_id": window_id,
                  "status": "PROMOTED", "currentness": "current"}
    try:
        with driver.session() as session:
            session.run("""CREATE (o:PiOperation {project:$p, operation_id:$op, window_id:$w, session_id_hash:$session,
                            lease_epoch:1, status:'PROMOTED', extractor_version:'synthetic-extractor',
                            prompt_version:'synthetic-prompt', source_hash:$source, source_locator_hash:$locator})
                           CREATE (f:PiFact) SET f += $fact_props
                           CREATE (s:PiSupport {project:$p, support_id:$sid, operation_id:$op, window_id:$w,
                            session_id_hash:$session, lease_epoch:1, fact_id:'fact', entity_key:'', source_ordinal:1,
                            redacted_utf8_start:0, redacted_utf8_end:2, quote_sha256:$quote,
                            timestamp_quality:'missing', active:true, disputed:false})-[:SUPPORTS]->(f)
                           CREATE (t:PiSession {project:$p, session_id_hash:$session, source_hash:$source, source_locator_hash:$locator, status:'PROMOTED'})
                           CREATE (e:PiEvent {project:$p, event_id:$event, session_id_hash:$session,
                            role:'prompt', ordinal:1, content_hash:$content, status:'PROMOTED',
                            fact_ids:['fact'], fact_texts:['synthetic legacy fact'], search_text:' synthetic legacy fact'})
                           CREATE (t)-[:HAS_EVENT]->(e)""", p=project, op=operation, w=window_id, session=session_id,
                        sid=support, quote=evidence["quote_sha256"], source=source, locator=locator,
                        event=event, content=content, fact_props=fact_props).consume()
        before = graph.legacy_graph_provenance_inventory(store, project)
        assert before == graph.legacy_graph_provenance_inventory(store, project)
        assert len(before["nodes"]) == 5 and len(before["relationships"]) == 2
        assert {node["version_key"] for node in before["nodes"]} == {version}
        assert "synthetic legacy fact" not in str(before)
        with driver.session() as session:
            session.run("MATCH (f:PiFact {project:$p}) SET f.fact_text='synthetic altered fact'", p=project).consume()
        with pytest.raises(PiStoreError, match="projection payload mismatch"):
            graph.legacy_graph_provenance_inventory(store, project)
        with driver.session() as session:
            session.run("MATCH (f:PiFact {project:$p}) SET f.fact_text='synthetic legacy fact'", p=project).consume()
            session.run("MATCH (e:PiEvent {project:$p}) SET e.fact_texts=['synthetic wrong fact']", p=project).consume()
        with pytest.raises(PiStoreError, match="event fact provenance mismatch"):
            graph.legacy_graph_provenance_inventory(store, project)
        with driver.session() as session:
            session.run("MATCH (e:PiEvent {project:$p}) SET e.fact_texts=['synthetic legacy fact']", p=project).consume()
            session.run("MATCH (s:PiSupport {project:$p}) SET s.version_key=$version", p=project, version="sha256:" + "f" * 64).consume()
        with pytest.raises(PiStoreError, match="version mismatch"):
            graph.legacy_graph_provenance_inventory(store, project)
    finally:
        with driver.session() as session:
            session.run("MATCH (n {project:$project}) DETACH DELETE n", project=project).consume()


def test_two_versions_really_stage_and_promote_without_overwriting(pg_project, isolated_graph):
    dsn, project, v1 = pg_project
    driver, _ = isolated_graph
    store, lease1, window, result1, cursor = _commit_case(dsn, project, v1, include_entity=True)
    graph = PiNeo4jStore(driver=driver)

    def project_operation(lease, version, generation, result):
        _project_operation(store, graph, project, window, cursor, lease, version, generation, result, "78")

    def snapshot(session, version):
        row = session.run("""MATCH (f:PiFact {project:$p,version_key:$v,fact_id:'fact'})
                             MATCH (e:PiEntity {project:$p,version_key:$v,canonical_key:'entity'})
                             MATCH (o:PiOperation {project:$p,version_key:$v})
                             RETURN properties(f) AS fact, properties(e) AS entity, properties(o) AS operation""",
                          p=project, v=version).single(strict=True)
        return dict(row)

    try:
        with driver.session() as session:
            session.run("CREATE CONSTRAINT pi_test_fact_v IF NOT EXISTS FOR (f:PiFact) REQUIRE (f.project,f.version_key,f.fact_id) IS UNIQUE").consume()
            session.run("CREATE CONSTRAINT pi_test_entity_v IF NOT EXISTS FOR (e:PiEntity) REQUIRE (e.project,e.version_key,e.canonical_key) IS UNIQUE").consume()
            session.run("CALL db.awaitIndexes(60)").consume()
        project_operation(lease1, v1, 1, result1)
        with driver.session() as session:
            before = snapshot(session, v1)
        v2 = stable_pi_version_key("second-extractor", "synthetic-prompt")
        with psycopg.connect(dsn) as conn:
            conn.execute("UPDATE pi_project_version_registry SET active_version_key=%s, write_version_key=%s, generation=2 WHERE project=%s", (v2, v2, project))
        lease2 = store.acquire_fenced_pi_lease(project, lease1["session_id_hash"], "second-owner", 30, version_key=v2, generation=2)
        result2 = {**result1, "operation_id": stable_operation_id(window["window_id"], "second-extractor", "synthetic-prompt", "window"), "extractor_version": "second-extractor",
                   "entities": [{**result1["entities"][0], "name": "Second"}],
                   "facts": [{**result1["facts"][0], "fact_text": "synthetic second fact"}]}
        store.save_fenced_pi_extraction(lease2, window, result2, cursor)
        project_operation(lease2, v2, 2, result2)
        with driver.session() as session:
            assert snapshot(session, v1) == before
            assert snapshot(session, v2)["entity"]["name"] == "Second"
            assert session.run("MATCH (s:PiSupport {project:$p}) RETURN count(s) AS n", p=project).single(strict=True)["n"] == 4
        assert len(graph.query_fact_candidates(project, "synthetic", version_key=v1, generation=1)) == 1
        assert len(graph.query_fact_candidates(project, "synthetic", version_key=v2, generation=2)) == 1
        result = PiNeo4jGraphMemoryAdapter(graph, store).search_context(brain_id=project, query="synthetic", entity_types=["PiFact"])
        assert len(result.episodes) == 1 and result.episodes[0].payload["fact_text"] == "synthetic second fact"
    finally:
        with driver.session() as session:
            session.run("MATCH (n {project:$project}) DETACH DELETE n", project=project).consume()


def test_pg_receipt_admits_only_matching_graph_stage_and_promotion(pg_project, isolated_graph):
    dsn, project, version = pg_project
    driver, _ = isolated_graph
    store, lease, window, result, cursor = _commit_case(dsn, project, version)
    graph = PiNeo4jStore(driver=driver)
    try:
        store.commit_fenced_pi_window(lease, window["window_id"], result["operation_id"], cursor)
        lease["committed_cursor"] = cursor
        with pytest.raises(PiStoreError, match="ticket unavailable"):
            graph.stage_operation(lease, window, result, pg=store)
        forged = ticketless = None
        with pytest.raises(PiStoreError, match="fence unavailable"):
            graph.stage_operation(lease, window, result, pg=store, ticket=_forged_ticket(project, version, lease, window, result, "stage"))
        for phase, digit in (("stage", "7"), ("promote", "8")):
            action = "sha256:" + digit * 64
            ticket = store.begin_fenced_pi_graph_action(lease, window["window_id"], result["operation_id"], phase=phase, action_id=action)
            if phase == "stage":
                changed = {**result, "facts": [{**result["facts"][0], "fact_text": "different synthetic fact"}]}
                with pytest.raises(PiStoreError, match="receipt or payload mismatch"):
                    graph.stage_operation(lease, window, changed, pg=store, ticket=ticket)
                graph.stage_operation(lease, window, result, pg=store, ticket=ticket)
            else:
                graph.promote_operation(project, window["window_id"], result["operation_id"], lease["lease_epoch"],
                                        version_key=version, generation=1, pg=store, ticket=ticket)
            store.finish_fenced_pi_graph_action(project, version, 1, window["window_id"], result["operation_id"], phase=phase, action_id=action)
        candidates = graph.query_fact_candidates(project, "synthetic", version_key=version, generation=1)
        assert len(candidates) == 1 and len(candidates[0].supports) == 1
        with psycopg.connect(dsn) as conn:
            pg_support = conn.execute("SELECT support_id FROM pi_version_fact_supports WHERE project=%s AND version_key=%s", (project, version)).fetchone()[0]
        assert candidates[0].supports == (pg_support,)
        triples = [(window["window_id"], result["operation_id"], pg_support)]
        assert store.verify_fenced_pi_supports(project, triples, version_key=version, generation=1,
                                                session_id_hash=lease["session_id_hash"]) == {pg_support}
        assert store.verify_fenced_pi_supports(project, triples, version_key=version, generation=1,
                                                session_id_hash="sha256:" + "f" * 64) == set()
        with pytest.raises(RuntimeError, match="generation"):
            store.verify_fenced_pi_supports(project, triples, version_key=version, generation=2,
                                             session_id_hash=lease["session_id_hash"])
    finally:
        with driver.session() as session:
            session.run("MATCH (n {project:$project}) DETACH DELETE n", project=project).consume()


@pytest.mark.parametrize("already_staged", [False, True])
def test_unpromoted_receipt_resumes_after_lease_expiry(pg_project, isolated_graph, already_staged):
    dsn, project, version = pg_project
    driver, _ = isolated_graph
    store, lease, window, result, cursor = _commit_case(dsn, project, version)
    graph = PiNeo4jStore(driver=driver)
    try:
        store.commit_fenced_pi_window(lease, window["window_id"], result["operation_id"], cursor)
        lease["committed_cursor"] = cursor
        if already_staged:
            action = "sha256:" + "a" * 64
            ticket = store.begin_fenced_pi_graph_action(lease, window["window_id"], result["operation_id"], phase="stage", action_id=action)
            graph.stage_operation(lease, window, result, pg=store, ticket=ticket)
            store.finish_fenced_pi_graph_action(project, version, 1, window["window_id"], result["operation_id"], phase="stage", action_id=action)
        with psycopg.connect(dsn) as conn:
            conn.execute("UPDATE pi_version_session_leases SET lease_until=clock_timestamp()-interval '1 second' WHERE project=%s", (project,))
        fresh = store.acquire_fenced_pi_lease(project, lease["session_id_hash"], "replacement", 30, version_key=version, generation=1)
        assert fresh["lease_epoch"] == lease["lease_epoch"] + 1
        assert graph.resume_unpromoted(pg=store, project=project, session_id_hash=lease["session_id_hash"],
                                       version_key=version, generation=1, lease=fresh) == 1
        candidates = graph.query_fact_candidates(project, "synthetic", version_key=version, generation=1)
        assert len(candidates) == 1 and len(candidates[0].supports) == 1
        assert store.load_fenced_unpromoted_pi_operations(fresh) == ()
    finally:
        with driver.session() as session:
            session.run("MATCH (n {project:$project}) DETACH DELETE n", project=project).consume()


def test_resume_rejects_graph_payload_hash_mismatch(pg_project, isolated_graph):
    dsn, project, version = pg_project
    driver, _ = isolated_graph
    store, lease, window, result, cursor = _commit_case(dsn, project, version)
    graph = PiNeo4jStore(driver=driver)
    try:
        store.commit_fenced_pi_window(lease, window["window_id"], result["operation_id"], cursor)
        lease["committed_cursor"] = cursor
        action = "sha256:" + "a" * 64
        ticket = store.begin_fenced_pi_graph_action(lease, window["window_id"], result["operation_id"], phase="stage", action_id=action)
        graph.stage_operation(lease, window, result, pg=store, ticket=ticket)
        store.finish_fenced_pi_graph_action(project, version, 1, window["window_id"], result["operation_id"], phase="stage", action_id=action)
        with driver.session() as session:
            session.run("MATCH (o:PiOperation {project:$p}) SET o.payload_hash=$h", p=project, h="sha256:" + "f" * 64).consume()
        with pytest.raises(PiStoreError, match="scope or epoch mismatch"):
            graph.resume_unpromoted(pg=store, project=project, session_id_hash=lease["session_id_hash"],
                                    version_key=version, generation=1, lease=lease)
        assert store.count_inflight_pi_graph_actions(project, 1) == 0
        assert len(store.load_fenced_unpromoted_pi_operations(lease)) == 1
    finally:
        with driver.session() as session:
            session.run("MATCH (n {project:$project}) DETACH DELETE n", project=project).consume()


def test_drain_keeps_admitted_cross_store_action_visible(pg_project, isolated_graph):
    dsn, project, version = pg_project
    driver, _ = isolated_graph
    store, lease, window, result, cursor = _commit_case(dsn, project, version)
    graph = PiNeo4jStore(driver=driver)
    action = "sha256:" + "9" * 64
    try:
        store.commit_fenced_pi_window(lease, window["window_id"], result["operation_id"], cursor)
        lease["committed_cursor"] = cursor
        ticket = store.begin_fenced_pi_graph_action(lease, window["window_id"], result["operation_id"], phase="stage", action_id=action)
        store.begin_pi_version_drain(project, 1)
        assert store.count_inflight_pi_graph_actions(project, 1) == 1
        graph.stage_operation(lease, window, result, pg=store, ticket=ticket)
        with pytest.raises(RuntimeError, match="admission is closed"):
            ticket = store.begin_fenced_pi_graph_action(lease, window["window_id"], result["operation_id"], phase="promote", action_id=action)
        store.finish_fenced_pi_graph_action(project, version, 1, window["window_id"], result["operation_id"], phase="stage", action_id=action)
        assert store.count_inflight_pi_graph_actions(project, 1) == 0
    finally:
        with driver.session() as session:
            session.run("MATCH (n {project:$project}) DETACH DELETE n", project=project).consume()


def test_waiting_stage_rechecks_expired_lease_after_graph_fence(pg_project, isolated_graph):
    dsn, project, version = pg_project
    driver, _ = isolated_graph
    store, lease, window, result, cursor = _commit_case(dsn, project, version)
    graph = PiNeo4jStore(driver=driver)
    action = "sha256:" + "9" * 64
    holder_session = driver.session()
    holder = holder_session.begin_transaction()
    attempted = Event()
    try:
        store.commit_fenced_pi_window(lease, window["window_id"], result["operation_id"], cursor)
        lease["committed_cursor"] = cursor
        ticket = store.begin_fenced_pi_graph_action(lease, window["window_id"], result["operation_id"], phase="stage", action_id=action)
        holder.run("""MERGE (l:PiOperationFence {project:$p,operation_id:$op})
                      ON CREATE SET l.serial=0 SET l.serial=l.serial+1""", p=project, op=result["operation_id"]).consume()
        payload = graph._prepare(lease, window, result)
        def stage():
            with driver.session() as session:
                def execute(tx):
                    class SignalTx:
                        def run(self, cypher, params=None):
                            if "MERGE (l:PiOperationFence" in cypher:
                                attempted.set()
                            return tx.run(cypher, params)
                    return PiNeo4jStore._stage_tx(SignalTx(), payload, store)
                return session.execute_write(execute)
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(stage)
            try:
                assert attempted.wait(timeout=30) and not future.done()
                with psycopg.connect(dsn) as conn:
                    conn.execute("UPDATE pi_version_session_leases SET lease_until=clock_timestamp()-interval '1 second' WHERE project=%s", (project,))
                fresh = store.acquire_fenced_pi_lease(project, lease["session_id_hash"], "replacement", 90, version_key=version, generation=1)
                assert fresh is None
            finally:
                holder.commit()
            with pytest.raises(PiStoreError, match="receipt or payload mismatch"):
                future.result(timeout=30)
        assert graph.reconcile_session_action(store, project, version, 1, lease["session_id_hash"]) is True
        fresh = store.acquire_fenced_pi_lease(project, lease["session_id_hash"], "replacement", 90, version_key=version, generation=1)
        assert fresh is not None and fresh["lease_epoch"] == lease["lease_epoch"] + 1
        store.begin_pi_version_drain(project, 1)
        blockers = store.pi_version_drain_blockers(project, 1)
        assert blockers["graph_actions"] == 0 and blockers["unpromoted_receipts"] == 1
        with driver.session() as session:
            assert session.run("MATCH (n {project:$p}) WHERE n:PiOperation OR n:PiFact OR n:PiSupport RETURN count(n) AS n", p=project).single(strict=True)["n"] == 0
    finally:
        holder_session.close()
        with driver.session() as session:
            session.run("MATCH (n {project:$project}) DETACH DELETE n", project=project).consume()


def test_dispute_deactivates_only_pg_verified_version_support(pg_project, isolated_graph):
    dsn, project, version = pg_project
    driver, _ = isolated_graph
    store, lease, window, result, cursor = _commit_case(dsn, project, version)
    graph = PiNeo4jStore(driver=driver)
    try:
        store.commit_fenced_pi_window(lease, window["window_id"], result["operation_id"], cursor)
        lease["committed_cursor"] = cursor
        for phase, digit in (("stage", "a"), ("promote", "b")):
            action = "sha256:" + digit * 64
            ticket = store.begin_fenced_pi_graph_action(lease, window["window_id"], result["operation_id"], phase=phase, action_id=action)
            if phase == "stage":
                graph.stage_operation(lease, window, result, pg=store, ticket=ticket)
            else:
                graph.promote_operation(project, window["window_id"], result["operation_id"], lease["lease_epoch"],
                                        version_key=version, generation=1, pg=store, ticket=ticket)
            store.finish_fenced_pi_graph_action(project, version, 1, window["window_id"], result["operation_id"], phase=phase, action_id=action)
        candidate = graph.query_fact_candidates(project, "synthetic", version_key=version, generation=1)[0]
        support_id = candidate.supports[0]
        dispute = store.dispute_fenced_supports(project, candidate.fact_id, [support_id], "pi_fact_correction", version_key=version, generation=1)
        assert store.count_inflight_pi_graph_actions(project, 1) == 1
        triples = [(window["window_id"], result["operation_id"], support_id)]
        assert store.verify_fenced_pi_supports(project, triples, version_key=version, generation=1, session_id_hash=lease["session_id_hash"]) == set()
        action = "sha256:" + "c" * 64
        store.begin_fenced_pi_dispute_action(project, dispute, version_key=version, generation=1, action_id=action)
        with pytest.raises(PiStoreError, match="receipt mismatch"):
            graph.deactivate_supports(project, [support_id], "pi-correction:wrong", version_key=version, generation=1, pg=store)
        with driver.session() as session:
            assert session.run("MATCH (s:PiSupport {project:$p,support_id:$sid}) RETURN s.active AS active", p=project, sid=support_id).single(strict=True)["active"] is True
        graph.deactivate_supports(project, [support_id], dispute, version_key=version, generation=1, pg=store)
        store.finish_fenced_pi_dispute_action(project, dispute, version_key=version, generation=1, action_id=action)
        assert store.count_inflight_pi_graph_actions(project, 1) == 0
        with driver.session() as session:
            row = session.run("MATCH (s:PiSupport {project:$p,support_id:$sid}) RETURN s.active AS active, s.disputed AS disputed", p=project, sid=support_id).single(strict=True)
            assert dict(row) == {"active": False, "disputed": True}
    finally:
        with driver.session() as session:
            session.run("MATCH (n {project:$project}) DETACH DELETE n", project=project).consume()


def test_same_window_correction_replaces_only_fully_disputed_fact(pg_project, isolated_graph):
    dsn, project, version = pg_project
    driver, _ = isolated_graph
    store, lease, window, original, cursor = _commit_case(dsn, project, version)
    store.renew_fenced_pi_lease(lease, 180)
    graph = PiNeo4jStore(driver=driver)
    try:
        store.commit_fenced_pi_window(lease, window["window_id"], original["operation_id"], cursor)
        lease["committed_cursor"] = cursor
        for phase, digit in (("stage", "a"), ("promote", "b")):
            action = "sha256:" + digit * 64
            ticket = store.begin_fenced_pi_graph_action(lease, window["window_id"], original["operation_id"], phase=phase, action_id=action)
            if phase == "stage":
                graph.stage_operation(lease, window, original, pg=store, ticket=ticket)
            else:
                graph.promote_operation(project, window["window_id"], original["operation_id"], lease["lease_epoch"],
                                        version_key=version, generation=1, pg=store, ticket=ticket)
            store.finish_fenced_pi_graph_action(project, version, 1, window["window_id"], original["operation_id"], phase=phase, action_id=action)
        previous = graph.query_fact_candidates(project, "synthetic", version_key=version, generation=1)[0]
        dispute = store.dispute_fenced_supports(project, previous.fact_id, previous.supports, "pi_fact_correction", version_key=version, generation=1)
        action = "sha256:" + "c" * 64
        store.begin_fenced_pi_dispute_action(project, dispute, version_key=version, generation=1, action_id=action)
        graph.deactivate_supports(project, previous.supports, dispute, version_key=version, generation=1, pg=store)
        store.finish_fenced_pi_dispute_action(project, dispute, version_key=version, generation=1, action_id=action)
        operation = stable_operation_id(window["window_id"], original["extractor_version"], original["prompt_version"], "correction", dispute)
        corrected = {**original, "operation_id": operation, "operation_kind": "correction", "correction_id": dispute,
                     "facts": [{**original["facts"][0], "fact_text": "synthetic corrected fact"}]}
        store.save_fenced_pi_extraction(lease, window, corrected, cursor)
        store.commit_fenced_pi_window(lease, window["window_id"], operation, cursor, (window["window_id"],))
        stage_action = "sha256:" + "d" * 64
        ticket = store.begin_fenced_pi_graph_action(lease, window["window_id"], operation, phase="stage", action_id=stage_action)
        with pytest.raises(PiStoreError, match="receipt or payload mismatch"):
            graph.stage_operation(lease, window, {**corrected, "correction_id": "pi-correction:" + "f" * 64}, pg=store, ticket=ticket)
        with driver.session() as session:
            assert session.run("MATCH (f:PiFact {project:$p,fact_id:'fact'}) RETURN f.fact_text AS t", p=project).single(strict=True)["t"] == "synthetic fact"
        graph.stage_operation(lease, window, corrected, pg=store, ticket=ticket)
        store.finish_fenced_pi_graph_action(project, version, 1, window["window_id"], operation, phase="stage", action_id=stage_action)
        promote_action = "sha256:" + "e" * 64
        ticket = store.begin_fenced_pi_graph_action(lease, window["window_id"], operation, phase="promote", action_id=promote_action,
                                           superseded_window_ids=(window["window_id"],))
        graph.promote_operation(project, window["window_id"], operation, lease["lease_epoch"], (window["window_id"],),
                                version_key=version, generation=1, pg=store, ticket=ticket)
        store.finish_fenced_pi_graph_action(project, version, 1, window["window_id"], operation, phase="promote", action_id=promote_action)
        rows = graph.query_fact_candidates(project, "synthetic", version_key=version, generation=1)
        assert len(rows) == 1 and rows[0].fact_text == "synthetic corrected fact"
        assert set(rows[0].supports).isdisjoint(previous.supports)
        with psycopg.connect(dsn) as conn:
            states = dict(conn.execute("SELECT operation_id, state FROM pi_version_window_operations WHERE project=%s", (project,)).fetchall())
            assert states == {original["operation_id"]: "superseded", operation: "committed"}
        second_dispute = store.dispute_fenced_supports(project, rows[0].fact_id, rows[0].supports, "pi_fact_correction", version_key=version, generation=1)
        action = "sha256:" + "1" * 64
        store.begin_fenced_pi_dispute_action(project, second_dispute, version_key=version, generation=1, action_id=action)
        graph.deactivate_supports(project, rows[0].supports, second_dispute, version_key=version, generation=1, pg=store)
        store.finish_fenced_pi_dispute_action(project, second_dispute, version_key=version, generation=1, action_id=action)
        second_op = stable_operation_id(window["window_id"], original["extractor_version"], original["prompt_version"], "correction", second_dispute)
        second = {**corrected, "operation_id": second_op, "correction_id": second_dispute,
                  "facts": [{**original["facts"][0], "fact_text": "synthetic twice corrected fact"}]}
        store.save_fenced_pi_extraction(lease, window, second, cursor)
        store.commit_fenced_pi_window(lease, window["window_id"], second_op, cursor, (window["window_id"],))
        for phase, digit in (("stage", "2"), ("promote", "3")):
            action = "sha256:" + digit * 64
            superseded = (window["window_id"],) if phase == "promote" else ()
            ticket = store.begin_fenced_pi_graph_action(lease, window["window_id"], second_op, phase=phase, action_id=action,
                                               superseded_window_ids=superseded)
            if phase == "stage":
                graph.stage_operation(lease, window, second, pg=store, ticket=ticket)
            else:
                graph.promote_operation(project, window["window_id"], second_op, lease["lease_epoch"], superseded,
                                        version_key=version, generation=1, pg=store, ticket=ticket)
            store.finish_fenced_pi_graph_action(project, version, 1, window["window_id"], second_op, phase=phase, action_id=action)
        rows = graph.query_fact_candidates(project, "synthetic", version_key=version, generation=1)
        assert len(rows) == 1 and rows[0].fact_text == "synthetic twice corrected fact"
        with driver.session() as session:
            assert session.run("MATCH (s:PiSupport {project:$p})-[:SUPPORTS]->(:PiFact {project:$p}) RETURN count(s) AS n", p=project).single(strict=True)["n"] == 3
    finally:
        with driver.session() as session:
            session.run("MATCH (n {project:$project}) DETACH DELETE n", project=project).consume()


def test_timeline_event_fact_requires_scoped_pg_provenance(pg_project, isolated_graph):
    dsn, project, version = pg_project
    driver, _ = isolated_graph
    store, lease, window, result, cursor = _commit_case(dsn, project, version)
    graph = PiNeo4jStore(driver=driver)
    try:
        store.commit_fenced_pi_window(lease, window["window_id"], result["operation_id"], cursor)
        lease["committed_cursor"] = cursor
        for phase, digit in (("stage", "a"), ("promote", "b")):
            action = "sha256:" + digit * 64
            ticket = store.begin_fenced_pi_graph_action(lease, window["window_id"], result["operation_id"], phase=phase, action_id=action)
            if phase == "stage":
                graph.stage_operation(lease, window, result, pg=store, ticket=ticket)
            else:
                graph.promote_operation(project, window["window_id"], result["operation_id"], lease["lease_epoch"],
                                        version_key=version, generation=1, pg=store, ticket=ticket)
            store.finish_fenced_pi_graph_action(project, version, 1, window["window_id"], result["operation_id"], phase=phase, action_id=action)
        content = "sha256:" + "d" * 64
        event_id = stable_event_id(project=project, session_id_hash=lease["session_id_hash"],
                                   role="prompt", ordinal=1, content_hash=content)
        event = TimelineEvent(event_id=event_id, project=project, provider="synthetic",
                              session_id_hash=lease["session_id_hash"], role="prompt", ordinal=1,
                              observed_at=None, timestamp_quality="missing", content_hash=content)
        timeline = SessionTimeline(project=project, provider="synthetic", session_id_hash=lease["session_id_hash"],
                                   source_hash="sha256:" + "e" * 64, source_locator_hash="sha256:" + "f" * 64,
                                   observed_at_start="", observed_at_end="", events=(event,))
        assert store.fenced_promoted_pi_support_ordinals(project, lease["session_id_hash"], version_key=version, generation=1) == {1}
        for phase, digit in (("timeline_stage", "c"), ("timeline_promote", "d")):
            action = "sha256:" + digit * 64
            ticket = store.begin_fenced_pi_graph_action(lease, window["window_id"], result["operation_id"], phase=phase, action_id=action)
            if phase == "timeline_stage":
                graph.stage_session_timeline(timeline, version_key=version, generation=1, pg=store, ticket=ticket)
            else:
                graph.promote_session_timeline(project, lease["session_id_hash"], version_key=version, generation=1, pg=store, ticket=ticket)
            store.finish_fenced_pi_graph_action(project, version, 1, window["window_id"], result["operation_id"], phase=phase, action_id=action)
        adapter = PiNeo4jGraphMemoryAdapter(graph, store)
        found = adapter.search_context(brain_id=project, query="synthetic", entity_types=["PiTimelineEvent"])
        assert found.status == "available" and found.episodes[0].payload["fact_ids"] == ["fact"]
        with driver.session() as session:
            session.run("MATCH (e:PiEvent {project:$p,event_id:$eid}) SET e.fact_texts=['tampered']", p=project, eid=event_id).consume()
        refused = adapter.search_context(brain_id=project, query="synthetic", entity_types=["PiTimelineEvent"])
        assert refused.status == "error" and refused.episodes == ()
    finally:
        with driver.session() as session:
            session.run("MATCH (n {project:$project}) DETACH DELETE n", project=project).consume()


def test_staged_fill_activation_and_rollback_use_transition_api(pg_project, isolated_graph):
    dsn, project, v1 = pg_project
    driver, _ = isolated_graph
    store, lease1, window, result1, cursor = _commit_case(dsn, project, v1, include_entity=True)
    graph = PiNeo4jStore(driver=driver)
    v2 = stable_pi_version_key("second-extractor", "synthetic-prompt")
    try:
        _project_operation(store, graph, project, window, cursor, lease1, v1, 1, result1, "78")
        first = _read(graph, store, project)
        assert first["status"] == "available" and first["facts"] == ["synthetic fact"]
        _transition(store, dsn, project, v1, v2)
        assert _read(graph, store, project)["facts"] == ["synthetic fact"]
        lease2 = store.acquire_fenced_pi_lease(project, lease1["session_id_hash"], "second-owner", 30, version_key=v2, generation=1)
        result2 = {**result1, "operation_id": stable_operation_id(window["window_id"], "second-extractor", "synthetic-prompt", "window"), "extractor_version": "second-extractor",
                   "entities": [{**result1["entities"][0], "name": "Second"}],
                   "facts": [{**result1["facts"][0], "fact_text": "synthetic second fact"}]}
        store.save_fenced_pi_extraction(lease2, window, result2, cursor)
        _project_operation(store, graph, project, window, cursor, lease2, v2, 1, result2, "9a")
        assert _read(graph, store, project)["facts"] == ["synthetic fact"]
        _transition(store, dsn, project, v2, v2)
        assert _read(graph, store, project)["facts"] == ["synthetic second fact"]
        _transition(store, dsn, project, v1, v1)
        assert _read(graph, store, project)["facts"] == ["synthetic fact"]
        snapshot = store.read_pi_version_snapshot(project)
        assert snapshot.generation == 1 and snapshot.registry_epoch == 7
        with driver.session() as session:
            count = session.run("MATCH (f:PiFact {project:$p, version_key:$v, fact_id:'fact'}) RETURN count(f) AS n",
                                p=project, v=v2).single(strict=True)["n"]
            assert count == 1
    finally:
        with driver.session() as session:
            session.run("MATCH (n {project:$project}) DETACH DELETE n", project=project).consume()


def _expire_pg_leases(dsn, project):
    with psycopg.connect(dsn) as conn:
        conn.execute("UPDATE pi_version_session_leases SET lease_until=clock_timestamp()-interval '1 second' WHERE project=%s", (project,))


def test_crash_before_graph_write_blocks_takeover_until_revoked(pg_project, isolated_graph):
    """(a) begin in PG, crash before any graph write: takeover waits for reconcile."""
    dsn, project, version = pg_project
    driver, _ = isolated_graph
    store, lease, window, result, cursor = _commit_case(dsn, project, version)
    graph = PiNeo4jStore(driver=driver)
    try:
        store.commit_fenced_pi_window(lease, window["window_id"], result["operation_id"], cursor)
        lease["committed_cursor"] = cursor
        action = "sha256:" + "a" * 64
        ticket = store.begin_fenced_pi_graph_action(lease, window["window_id"], result["operation_id"], phase="stage", action_id=action)
        _expire_pg_leases(dsn, project)
        assert store.acquire_fenced_pi_lease(project, lease["session_id_hash"], "replacement", 30,
                                             version_key=version, generation=1) is None
        assert graph.reconcile_session_action(store, project, version, 1, lease["session_id_hash"]) is True
        with driver.session() as session:
            row = session.run("""MATCH (l:PiOperationFence {project:$p, operation_id:$key})
                                 RETURN l.outcome AS outcome""",
                              p=project, key="pi-action:" + action).single(strict=True)
            assert row["outcome"] == "revoked"
        assert store.count_inflight_pi_graph_actions(project, 1) == 0
        with psycopg.connect(dsn) as conn:
            state = conn.execute("SELECT count(*) FROM pi_version_graph_actions WHERE project=%s AND state='inflight'", (project,)).fetchone()[0]
            assert state == 0
            receipt = conn.execute("SELECT state FROM pi_version_window_operations WHERE project=%s", (project,)).fetchone()[0]
            assert receipt == "committed"
        fresh = store.acquire_fenced_pi_lease(project, lease["session_id_hash"], "replacement", 30,
                                              version_key=version, generation=1)
        assert fresh is not None and fresh["lease_epoch"] == lease["lease_epoch"] + 1
        with pytest.raises(PiStoreError, match="fence unavailable"):
            graph.stage_operation(lease, window, result, pg=store, ticket=ticket)
        with driver.session() as session:
            count = session.run("MATCH (o:PiOperation {project:$p}) RETURN count(o) AS n", p=project).single(strict=True)["n"]
            assert count == 0
        replay_action = "sha256:" + "b" * 64
        receipt_lease = {**fresh, "lease_epoch": lease["lease_epoch"]}
        replay = store.begin_fenced_pi_graph_action(fresh, window["window_id"], result["operation_id"], phase="stage", action_id=replay_action)
        graph.stage_operation(receipt_lease, window, result, pg=store, ticket=replay)
        store.finish_fenced_pi_graph_action(project, version, 1, window["window_id"], result["operation_id"],
                                            phase="stage", action_id=replay_action)
        with driver.session() as session:
            count = session.run("MATCH (o:PiOperation {project:$p}) RETURN count(o) AS n", p=project).single(strict=True)["n"]
            assert count == 1
    finally:
        with driver.session() as session:
            session.run("MATCH (n {project:$project}) DETACH DELETE n", project=project).consume()


def test_crash_after_graph_commit_before_pg_finish_recovers_applied(pg_project, isolated_graph):
    """(b) graph committed + witness applied, crash before PG finish: reconcile completes."""
    dsn, project, version = pg_project
    driver, _ = isolated_graph
    store, lease, window, result, cursor = _commit_case(dsn, project, version)
    graph = PiNeo4jStore(driver=driver)
    try:
        store.commit_fenced_pi_window(lease, window["window_id"], result["operation_id"], cursor)
        lease["committed_cursor"] = cursor
        stage_action = "sha256:" + "a" * 64
        ticket = store.begin_fenced_pi_graph_action(lease, window["window_id"], result["operation_id"], phase="stage", action_id=stage_action)
        graph.stage_operation(lease, window, result, pg=store, ticket=ticket)
        store.finish_fenced_pi_graph_action(project, version, 1, window["window_id"], result["operation_id"],
                                            phase="stage", action_id=stage_action)
        promote_action = "sha256:" + "b" * 64
        ticket = store.begin_fenced_pi_graph_action(lease, window["window_id"], result["operation_id"], phase="promote", action_id=promote_action)
        graph.promote_operation(project, window["window_id"], result["operation_id"], lease["lease_epoch"],
                                version_key=version, generation=1, pg=store, ticket=ticket)
        # crash: no finish_fenced_pi_graph_action for the promote
        _expire_pg_leases(dsn, project)
        assert store.acquire_fenced_pi_lease(project, lease["session_id_hash"], "replacement", 30,
                                             version_key=version, generation=1) is None
        assert graph.reconcile_session_action(store, project, version, 1, lease["session_id_hash"]) is True
        assert store.count_inflight_pi_graph_actions(project, 1) == 0
        with psycopg.connect(dsn) as conn:
            row = conn.execute("SELECT state, promoted_at FROM pi_version_window_operations WHERE project=%s", (project,)).fetchone()
            assert row[0] == "committed" and row[1] is not None
            action_state = conn.execute("SELECT state FROM pi_version_graph_actions WHERE project=%s AND action_id=%s",
                                        (project, promote_action)).fetchone()[0]
            assert action_state == "completed"
        read = _read(graph, store, project)
        assert read["status"] == "available" and read["facts"] == ["synthetic fact"]
        # reconcile is idempotent when repeated
        assert graph.reconcile_session_action(store, project, version, 1, lease["session_id_hash"]) is True
        fresh = store.acquire_fenced_pi_lease(project, lease["session_id_hash"], "replacement", 30,
                                              version_key=version, generation=1)
        assert fresh is not None and store.load_fenced_unpromoted_pi_operations(fresh) == ()
    finally:
        with driver.session() as session:
            session.run("MATCH (n {project:$project}) DETACH DELETE n", project=project).consume()


def test_reconcile_waits_for_inflight_graph_lock_and_sees_applied(pg_project, isolated_graph):
    """(c) paused writer inside the graph tx: takeover blocked, reconcile waits, then applied."""
    dsn, project, version = pg_project
    driver, _ = isolated_graph
    store, lease, window, result, cursor = _commit_case(dsn, project, version)
    graph = PiNeo4jStore(driver=driver)
    entered = Event()
    release = Event()
    try:
        store.commit_fenced_pi_window(lease, window["window_id"], result["operation_id"], cursor)
        lease["committed_cursor"] = cursor
        action = "sha256:" + "a" * 64
        ticket = store.begin_fenced_pi_graph_action(lease, window["window_id"], result["operation_id"], phase="stage", action_id=action)
        payload = graph._prepare(lease, window, result)

        def paused_write(tx, *args):
            PiNeo4jStore._stage_tx(tx, *args)
            entered.set()
            assert release.wait(timeout=60)

        def stage():
            with driver.session() as session:
                return session.execute_write(PiNeo4jStore._ticketed_tx, ticket, store, paused_write, payload, store)

        outcomes = {}
        def reconcile():
            outcomes["ready"] = graph.reconcile_session_action(store, project, version, 1, lease["session_id_hash"])
            outcomes["reconciled"] = True

        with ThreadPoolExecutor(max_workers=2) as pool:
            stage_future = pool.submit(stage)
            try:
                assert entered.wait(timeout=30)
                _expire_pg_leases(dsn, project)
                # writer holds the witness lock mid-transaction: takeover is blocked
                assert store.acquire_fenced_pi_lease(project, lease["session_id_hash"], "replacement", 30,
                                                     version_key=version, generation=1) is None
                reconcile_future = pool.submit(reconcile)
                # reconcile blocks on the held Neo4j witness lock; no takeover meanwhile
                assert not reconcile_future.done()
                import time as _time
                _time.sleep(2)
                assert not reconcile_future.done()
                assert store.acquire_fenced_pi_lease(project, lease["session_id_hash"], "replacement", 30,
                                                     version_key=version, generation=1) is None
                release.set()
                stage_future.result(timeout=30)
                assert reconcile_future.result(timeout=30) is None or True
            finally:
                release.set()
        assert outcomes.get("ready") is True
        with driver.session() as session:
            row = session.run("""MATCH (l:PiOperationFence {project:$p, operation_id:$key})
                                 RETURN l.outcome AS outcome""",
                              p=project, key="pi-action:" + action).single(strict=True)
            assert row["outcome"] == "applied"
            count = session.run("MATCH (o:PiOperation {project:$p}) RETURN count(o) AS n", p=project).single(strict=True)["n"]
            assert count == 1
        # only after the applied outcome is visible may a new lease be taken
        fresh = store.acquire_fenced_pi_lease(project, lease["session_id_hash"], "replacement", 30,
                                              version_key=version, generation=1)
        assert fresh is not None and fresh["lease_epoch"] == lease["lease_epoch"] + 1
    finally:
        release.set()
        with driver.session() as session:
            session.run("MATCH (n {project:$project}) DETACH DELETE n", project=project).consume()


def test_timeline_action_recovery_blocks_duplicate_and_validates_read(pg_project, isolated_graph):
    """(d) timeline crash mid-flight: duplicate path stays busy, recovery yields correct read."""
    dsn, project, version = pg_project
    driver, _ = isolated_graph
    store, lease, window, result, cursor = _commit_case(dsn, project, version)
    graph = PiNeo4jStore(driver=driver)
    try:
        store.commit_fenced_pi_window(lease, window["window_id"], result["operation_id"], cursor)
        lease["committed_cursor"] = cursor
        for phase, digit in (("stage", "a"), ("promote", "b")):
            action = "sha256:" + digit * 64
            ticket = store.begin_fenced_pi_graph_action(lease, window["window_id"], result["operation_id"], phase=phase, action_id=action)
            if phase == "stage":
                graph.stage_operation(lease, window, result, pg=store, ticket=ticket)
            else:
                graph.promote_operation(project, window["window_id"], result["operation_id"], lease["lease_epoch"],
                                        version_key=version, generation=1, pg=store, ticket=ticket)
            store.finish_fenced_pi_graph_action(project, version, 1, window["window_id"], result["operation_id"],
                                                phase=phase, action_id=action)
        content = "sha256:" + "d" * 64
        event = TimelineEvent(event_id=stable_event_id(project=project, session_id_hash=lease["session_id_hash"],
                                                       role="prompt", ordinal=1, content_hash=content),
                              project=project, provider="synthetic",
                              session_id_hash=lease["session_id_hash"], role="prompt", ordinal=1,
                              observed_at=None, timestamp_quality="missing", content_hash=content)
        timeline = SessionTimeline(project=project, provider="synthetic", session_id_hash=lease["session_id_hash"],
                                   source_hash="sha256:" + "e" * 64, source_locator_hash="sha256:" + "f" * 64,
                                   observed_at_start="", observed_at_end="", events=(event,))
        # crash after timeline_stage graph commit but before PG finish
        stage_action = "sha256:" + "c" * 64
        ticket = store.begin_fenced_pi_graph_action(lease, window["window_id"], result["operation_id"],
                                                    phase="timeline_stage", action_id=stage_action)
        graph.stage_session_timeline(timeline, version_key=version, generation=1, pg=store, ticket=ticket)
        # live inflight action: recovery reports busy, duplicate must not be claimed
        assert graph.reconcile_session_action(store, project, version, 1, lease["session_id_hash"]) is False
        assert not graph.session_timeline_is_current(project, lease["session_id_hash"], timeline.source_hash,
                                                     version_key=version, generation=1)
        _expire_pg_leases(dsn, project)
        assert store.acquire_fenced_pi_lease(project, lease["session_id_hash"], "replacement", 30,
                                             version_key=version, generation=1) is None
        assert graph.reconcile_session_action(store, project, version, 1, lease["session_id_hash"]) is True
        fresh = store.acquire_fenced_pi_lease(project, lease["session_id_hash"], "replacement", 30,
                                              version_key=version, generation=1)
        assert fresh is not None
        # resume: stage is already applied in graph, replay then promote
        replay_action = "sha256:" + "5" * 64
        ticket = store.begin_fenced_pi_graph_action(fresh, window["window_id"], result["operation_id"],
                                                    phase="timeline_stage", action_id=replay_action)
        graph.stage_session_timeline(timeline, version_key=version, generation=1, pg=store, ticket=ticket)
        store.finish_fenced_pi_graph_action(project, version, 1, window["window_id"], result["operation_id"],
                                            phase="timeline_stage", action_id=replay_action)
        promote_action = "sha256:" + "6" * 64
        ticket = store.begin_fenced_pi_graph_action(fresh, window["window_id"], result["operation_id"],
                                                    phase="timeline_promote", action_id=promote_action)
        graph.promote_session_timeline(project, lease["session_id_hash"], version_key=version, generation=1,
                                       pg=store, ticket=ticket)
        store.finish_fenced_pi_graph_action(project, version, 1, window["window_id"], result["operation_id"],
                                            phase="timeline_promote", action_id=promote_action)
        assert graph.session_timeline_is_current(project, lease["session_id_hash"], timeline.source_hash,
                                                 version_key=version, generation=1) is True
        epoch = store.begin_pi_version_drain(project, 1)
        assert store.pi_version_drain_blockers(project, 1)["graph_actions"] == 0
        store.abort_pi_version_drain(project, registry_epoch=epoch)
        adapter = PiNeo4jGraphMemoryAdapter(graph, store)
        found = adapter.search_context(brain_id=project, query="synthetic", entity_types=["PiTimelineEvent"])
        assert found.status == "available" and len(found.episodes) == 1
    finally:
        with driver.session() as session:
            session.run("MATCH (n {project:$project}) DETACH DELETE n", project=project).consume()


def test_witness_mismatch_blocks_write_and_preserves_admission(pg_project, isolated_graph):
    """(e) forged/conflicting witness state blocks the write; PG admission untouched."""
    dsn, project, version = pg_project
    driver, _ = isolated_graph
    store, lease, window, result, cursor = _commit_case(dsn, project, version)
    graph = PiNeo4jStore(driver=driver)
    try:
        store.commit_fenced_pi_window(lease, window["window_id"], result["operation_id"], cursor)
        lease["committed_cursor"] = cursor
        action = "sha256:" + "a" * 64
        ticket = store.begin_fenced_pi_graph_action(lease, window["window_id"], result["operation_id"], phase="stage", action_id=action)
        with driver.session() as session:
            session.run("""MERGE (l:PiOperationFence {project:$p, operation_id:$key})
                           SET l.binding=$binding, l.outcome='open', l.serial=1""",
                        p=project, key="pi-action:" + action, binding="sha256:" + "0" * 64).consume()
        with pytest.raises(PiStoreError, match="binding mismatch"):
            graph.stage_operation(lease, window, result, pg=store, ticket=ticket)
        with driver.session() as session:
            count = session.run("MATCH (o:PiOperation {project:$p}) RETURN count(o) AS n", p=project).single(strict=True)["n"]
            assert count == 0
        # admission row is untouched: takeover stays blocked until recovery
        assert store.count_inflight_pi_graph_actions(project, 1) == 1
        _expire_pg_leases(dsn, project)
        assert store.acquire_fenced_pi_lease(project, lease["session_id_hash"], "replacement", 30,
                                             version_key=version, generation=1) is None
    finally:
        with driver.session() as session:
            session.run("MATCH (n {project:$project}) DETACH DELETE n", project=project).consume()


def test_revision_reuse_stages_original_source_hash(pg_project, isolated_graph):
    """(f) output saved at revision A, re-observed at B: graph keeps source_hash of A."""
    dsn, project, version = pg_project
    driver, _ = isolated_graph
    store = PgVectorStore(dsn=dsn)
    graph = PiNeo4jStore(driver=driver)
    session_id, window_id = "sha256:" + "1" * 64, "sha256:" + "2" * 64
    lease = store.acquire_fenced_pi_lease(project, session_id, "owner", 30, version_key=version, generation=1)
    window = {"project": project, "session_id_hash": session_id, "window_id": window_id,
              "observed_source_revision": "rev-a"}
    evidence = {"source_ordinal": 1, "redacted_utf8_start": 0, "redacted_utf8_end": 2,
                "quote_sha256": "sha256:" + "3" * 64, "observed_at": None, "timestamp_quality": "missing"}
    fact = {"fact_id": "fact", "slot_key": "slot", "subject_key": "subject", "predicate": "is",
            "object_value": "value", "object_entity_key": None, "fact_text": "synthetic fact",
            "slot_cardinality": "one", "state_change": "asserted", "prior_value_hint": None,
            "asserted_at": None, "timestamp_quality": "missing", "evidence": [evidence]}
    operation = stable_operation_id(window_id, "synthetic-extractor", "synthetic-prompt", "window")
    result = {"window_id": window_id, "operation_id": operation, "extractor_version": "synthetic-extractor",
              "prompt_version": "synthetic-prompt", "operation_kind": "window", "entities": [], "facts": [fact]}
    cursor = SourceCursor(source_ordinal=1, redacted_utf8_offset=2, prefix_digest="sha256:" + "5" * 64)
    try:
        store.save_fenced_pi_extraction(lease, window, result, cursor)
        store.commit_fenced_pi_window(lease, window_id, operation, cursor)
        lease["committed_cursor"] = cursor
        observed_b = {**window, "observed_source_revision": "rev-b"}
        loaded = store.load_fenced_pi_extraction(lease, observed_b, operation, cursor)
        assert loaded is not None
        rebuilt, revision = loaded
        assert revision == "rev-a"
        stage_window = {**window, "observed_source_revision": revision}
        action = "sha256:" + "a" * 64
        ticket = store.begin_fenced_pi_graph_action(lease, window_id, operation, phase="stage", action_id=action)
        graph.stage_operation(lease, stage_window, rebuilt, pg=store, ticket=ticket)
        store.finish_fenced_pi_graph_action(project, version, 1, window_id, operation,
                                            phase="stage", action_id=action)
        with driver.session() as session:
            row = session.run("MATCH (o:PiOperation {project:$p}) RETURN o.source_hash AS source_hash",
                              p=project).single(strict=True)
            assert row["source_hash"] == "rev-a"
    finally:
        with driver.session() as session:
            session.run("MATCH (n {project:$project}) DETACH DELETE n", project=project).consume()
