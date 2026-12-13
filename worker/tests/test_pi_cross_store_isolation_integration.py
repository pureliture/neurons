"""Cross-store primitive checks using two independently verified disposable DBs."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from threading import Event

import psycopg
import pytest

from agent_knowledge.llm_brain_core.pi_compact.neo4j_store import PiNeo4jStore, PiStoreError
from agent_knowledge.llm_brain_core.pi_compact.adapter import PiNeo4jGraphMemoryAdapter
from agent_knowledge.llm_brain_core.pi_compact.correction import PiCorrectionError, correct_fact, resume_corrections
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
    result = PiNeo4jGraphMemoryAdapter(graph, store, read_allowlist=(project,)).search_context(
        brain_id=project, query="synthetic", entity_types=["PiFact"])
    return {"status": result.status, "facts": [e.payload.get("fact_text") for e in result.episodes],
            "details": list(result.details)}


def _commit_two_fact_case(dsn, project, version):
    store = PgVectorStore(dsn=dsn)
    session, window_id = "sha256:" + "1" * 64, "sha256:" + "2" * 64
    lease = store.acquire_fenced_pi_lease(project, session, "owner", 90, version_key=version, generation=1)
    window = {"project": project, "session_id_hash": session, "window_id": window_id}
    evidence_a = {"source_ordinal": 1, "redacted_utf8_start": 0, "redacted_utf8_end": 2,
                  "quote_sha256": "sha256:" + "3" * 64, "observed_at": None, "timestamp_quality": "missing"}
    evidence_b = {"source_ordinal": 1, "redacted_utf8_start": 2, "redacted_utf8_end": 4,
                  "quote_sha256": "sha256:" + "4" * 64, "observed_at": None, "timestamp_quality": "missing"}
    def fact(fact_id, slot, text, evidence):
        return {"fact_id": fact_id, "slot_key": slot, "subject_key": "subject", "predicate": "is",
                "object_value": "value", "object_entity_key": None, "fact_text": text,
                "slot_cardinality": "one", "state_change": "asserted", "prior_value_hint": None,
                "asserted_at": None, "timestamp_quality": "missing", "evidence": [evidence]}
    operation = stable_operation_id(window_id, "synthetic-extractor", "synthetic-prompt", "window")
    result = {"window_id": window_id, "operation_id": operation, "extractor_version": "synthetic-extractor",
              "prompt_version": "synthetic-prompt", "operation_kind": "window", "entities": [],
              "facts": [fact("fact-a", "slot-a", "synthetic alpha fact", evidence_a),
                        fact("fact-b", "slot-b", "synthetic beta fact", evidence_b)]}
    cursor = SourceCursor(source_ordinal=1, redacted_utf8_offset=4, prefix_digest="sha256:" + "5" * 64)
    store.save_fenced_pi_extraction(lease, window, result, cursor)
    return store, lease, window, result, cursor


def _finish_graph_phase(store, graph, project, version, lease, window, result, phase, action, superseded=()):
    ticket = store.begin_fenced_pi_graph_action(
        lease, window["window_id"], result["operation_id"], phase=phase, action_id=action,
        superseded_window_ids=superseded,
    )
    if phase == "stage":
        graph.stage_operation(lease, window, result, pg=store, ticket=ticket)
    else:
        graph.promote_operation(project, window["window_id"], result["operation_id"], lease["lease_epoch"], superseded,
                                version_key=version, generation=1, pg=store, ticket=ticket)
    store.finish_fenced_pi_graph_action(project, version, 1, window["window_id"], result["operation_id"],
                                        phase=phase, action_id=action)


def _project_committed(store, graph, project, version, lease, window, result, cursor, digits="ab"):
    _project_operation(store, graph, project, window, cursor, lease, version, 1, result, digits)


def _dispute_row(dsn, project):
    with psycopg.connect(dsn) as conn:
        return conn.execute(
            "SELECT correction_id, state, action_id FROM pi_version_disputes WHERE project=%s",
            (project,),
        ).fetchone()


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
    graph = PiNeo4jStore(driver=driver, read_allowlist=(project,))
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
    graph = PiNeo4jStore(driver=driver, read_allowlist=(project,))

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
        result = PiNeo4jGraphMemoryAdapter(graph, store, read_allowlist=(project,)).search_context(brain_id=project, query="synthetic", entity_types=["PiFact"])
        assert len(result.episodes) == 1 and result.episodes[0].payload["fact_text"] == "synthetic second fact"
    finally:
        with driver.session() as session:
            session.run("MATCH (n {project:$project}) DETACH DELETE n", project=project).consume()


def test_pg_receipt_admits_only_matching_graph_stage_and_promotion(pg_project, isolated_graph):
    dsn, project, version = pg_project
    driver, _ = isolated_graph
    store, lease, window, result, cursor = _commit_case(dsn, project, version)
    graph = PiNeo4jStore(driver=driver, read_allowlist=(project,))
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
    graph = PiNeo4jStore(driver=driver, read_allowlist=(project,))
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
    graph = PiNeo4jStore(driver=driver, read_allowlist=(project,))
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
    graph = PiNeo4jStore(driver=driver, read_allowlist=(project,))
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
    graph = PiNeo4jStore(driver=driver, read_allowlist=(project,))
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
    graph = PiNeo4jStore(driver=driver, read_allowlist=(project,))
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
        store.finish_fenced_pi_dispute_action(project, dispute, version_key=version, generation=1, action_id=action)
        restarted_action = "sha256:" + "4" * 64
        assert store.begin_fenced_pi_dispute_action(project, dispute, version_key=version, generation=1,
                                                    action_id=restarted_action) == restarted_action
        assert _dispute_row(dsn, project) == (dispute, "inflight", restarted_action)
        assert store.count_inflight_pi_graph_actions(project, 1) == 1
        store.finish_fenced_pi_dispute_action(project, dispute, version_key=version, generation=1,
                                              action_id=restarted_action)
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
    graph = PiNeo4jStore(driver=driver, read_allowlist=(project,))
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


def test_correction_retry_before_graph_deactivation_reuses_durable_action(pg_project, isolated_graph, monkeypatch):
    """(a) failure before graph deactivation leaves inflight state that the same correction can finish."""
    dsn, project, version = pg_project
    driver, _ = isolated_graph
    store, lease, window, result, cursor = _commit_case(dsn, project, version)
    graph = PiNeo4jStore(driver=driver, read_allowlist=(project,))
    try:
        _project_committed(store, graph, project, version, lease, window, result, cursor)
        candidate = graph.query_fact_candidates(project, "synthetic", version_key=version, generation=1)[0]
        original_deactivate = graph.deactivate_supports
        def fail_before_write(*args, **kwargs):
            raise PiStoreError("injected deactivation failure")
        monkeypatch.setattr(graph, "deactivate_supports", fail_before_write)
        with pytest.raises(PiCorrectionError, match="deactivation failed"):
            correct_fact(pg=store, store=graph, project=project, fact_id=candidate.fact_id,
                         support_ids=candidate.supports, correction_id="pi-correction:external")
        correction_id, state, durable_action = _dispute_row(dsn, project)
        assert state == "inflight" and durable_action.startswith("sha256:")
        monkeypatch.setattr(graph, "deactivate_supports", original_deactivate)

        receipt = correct_fact(pg=store, store=graph, project=project, fact_id=candidate.fact_id,
                               support_ids=candidate.supports, correction_id="pi-correction:external")

        assert receipt.dispute_id == correction_id
        assert _dispute_row(dsn, project) == (correction_id, "completed", durable_action)
        assert store.pending_pi_dispute_actions(project, version, 1) == ()
        with driver.session() as session:
            row = session.run("""MATCH (s:PiSupport {project:$p,support_id:$sid})
                                 RETURN s.active AS active, s.disputed AS disputed, s.deactivated_by AS by""",
                              p=project, sid=candidate.supports[0]).single(strict=True)
            assert dict(row) == {"active": False, "disputed": True, "by": correction_id}
    finally:
        with driver.session() as session:
            session.run("MATCH (n {project:$project}) DETACH DELETE n", project=project).consume()


def test_correction_retry_after_graph_commit_before_finish_is_idempotent(pg_project, isolated_graph, monkeypatch):
    """(b) replay after a post-commit failure applies the deterministic write only once."""
    dsn, project, version = pg_project
    driver, _ = isolated_graph
    store, lease, window, result, cursor = _commit_case(dsn, project, version)
    graph = PiNeo4jStore(driver=driver, read_allowlist=(project,))
    try:
        _project_committed(store, graph, project, version, lease, window, result, cursor)
        candidate = graph.query_fact_candidates(project, "synthetic", version_key=version, generation=1)[0]
        original_deactivate = graph.deactivate_supports
        def fail_after_write(*args, **kwargs):
            original_deactivate(*args, **kwargs)
            raise PiStoreError("injected post-commit failure")
        monkeypatch.setattr(graph, "deactivate_supports", fail_after_write)
        with pytest.raises(PiCorrectionError, match="deactivation failed"):
            correct_fact(pg=store, store=graph, project=project, fact_id=candidate.fact_id,
                         support_ids=candidate.supports, correction_id="pi-correction:external")
        correction_id, state, durable_action = _dispute_row(dsn, project)
        assert state == "inflight"
        with driver.session() as session:
            before_retry = session.run("""MATCH (s:PiSupport {project:$p,support_id:$sid})
                                          RETURN s.active AS active, s.disputed AS disputed, s.deactivated_by AS by""",
                                       p=project, sid=candidate.supports[0]).single(strict=True)
            assert dict(before_retry) == {"active": False, "disputed": True, "by": correction_id}
        monkeypatch.setattr(graph, "deactivate_supports", original_deactivate)

        correct_fact(pg=store, store=graph, project=project, fact_id=candidate.fact_id,
                     support_ids=candidate.supports, correction_id="pi-correction:external")
        # Repeating finish with the same durable action id is an idempotent no-op.
        store.finish_fenced_pi_dispute_action(project, correction_id, version_key=version, generation=1,
                                              action_id=durable_action)

        assert _dispute_row(dsn, project) == (correction_id, "completed", durable_action)
        with driver.session() as session:
            row = session.run("""MATCH (s:PiSupport {project:$p})
                                 RETURN count(s) AS n, collect(s.active) AS active, collect(s.deactivated_by) AS by""",
                              p=project).single(strict=True)
            assert row["n"] == 1 and row["active"] == [False] and row["by"] == [correction_id]
    finally:
        with driver.session() as session:
            session.run("MATCH (n {project:$project}) DETACH DELETE n", project=project).consume()


def test_resume_corrections_replays_inflight_dispute(pg_project, isolated_graph):
    """(c) recovery re-applies the exact deterministic deactivation and finishes the durable action."""
    dsn, project, version = pg_project
    driver, _ = isolated_graph
    store, lease, window, result, cursor = _commit_case(dsn, project, version)
    graph = PiNeo4jStore(driver=driver, read_allowlist=(project,))
    try:
        _project_committed(store, graph, project, version, lease, window, result, cursor)
        candidate = graph.query_fact_candidates(project, "synthetic", version_key=version, generation=1)[0]
        dispute = store.dispute_fenced_supports(project, candidate.fact_id, candidate.supports,
                                                "pi_fact_correction", version_key=version, generation=1)
        action = "sha256:" + "c" * 64
        assert store.begin_fenced_pi_dispute_action(project, dispute, version_key=version, generation=1,
                                                    action_id=action) == action
        assert store.pending_pi_dispute_actions(project, version, 1) == (
            (dispute, candidate.fact_id, tuple(sorted(candidate.supports)), action),
        )

        assert resume_corrections(pg=store, store=graph, project=project,
                                  session_id_hash=lease["session_id_hash"], lease=lease) == 1

        assert _dispute_row(dsn, project) == (dispute, "completed", action)
        assert store.pending_pi_dispute_actions(project, version, 1) == ()
        with driver.session() as session:
            row = session.run("""MATCH (s:PiSupport {project:$p,support_id:$sid})
                                 RETURN s.active AS active, s.disputed AS disputed""",
                              p=project, sid=candidate.supports[0]).single(strict=True)
            assert dict(row) == {"active": False, "disputed": True}
    finally:
        with driver.session() as session:
            session.run("MATCH (n {project:$project}) DETACH DELETE n", project=project).consume()


def test_inflight_dispute_action_cannot_be_claimed_by_other_correction(pg_project, isolated_graph):
    """(d) a different deterministic correction identity cannot take over the inflight row."""
    dsn, project, version = pg_project
    driver, _ = isolated_graph
    store, lease, window, result, cursor = _commit_case(dsn, project, version)
    graph = PiNeo4jStore(driver=driver, read_allowlist=(project,))
    try:
        _project_committed(store, graph, project, version, lease, window, result, cursor)
        candidate = graph.query_fact_candidates(project, "synthetic", version_key=version, generation=1)[0]
        dispute = store.dispute_fenced_supports(project, candidate.fact_id, candidate.supports,
                                                "pi_fact_correction", version_key=version, generation=1)
        action = "sha256:" + "c" * 64
        store.begin_fenced_pi_dispute_action(project, dispute, version_key=version, generation=1, action_id=action)
        other_correction = "pi-correction:" + "0" * 64
        with pytest.raises(RuntimeError, match="unavailable or unowned"):
            store.begin_fenced_pi_dispute_action(project, other_correction, version_key=version, generation=1,
                                                 action_id="sha256:" + "1" * 64)
        assert _dispute_row(dsn, project) == (dispute, "inflight", action)
    finally:
        with driver.session() as session:
            session.run("MATCH (n {project:$project}) DETACH DELETE n", project=project).consume()


def test_correction_carryover_reextracts_unchanged_fact_in_superseded_window(pg_project, isolated_graph):
    """(e) a correction owns the whole replacement truth while supersession covers unchanged facts."""
    dsn, project, version = pg_project
    driver, _ = isolated_graph
    store, lease, window, original, cursor = _commit_two_fact_case(dsn, project, version)
    graph = PiNeo4jStore(driver=driver, read_allowlist=(project,))
    try:
        _project_committed(store, graph, project, version, lease, window, original, cursor)
        before = {row.fact_id: row for row in graph.query_fact_candidates(project, "synthetic", version_key=version, generation=1)}
        receipt = correct_fact(pg=store, store=graph, project=project, fact_id="fact-a",
                               support_ids=before["fact-a"].supports, correction_id="pi-correction:external")
        correction = receipt.dispute_id
        operation = stable_operation_id(window["window_id"], original["extractor_version"], original["prompt_version"],
                                        "correction", correction)
        corrected_facts = [
            {**original["facts"][0], "fact_text": "synthetic alpha corrected"},
            dict(original["facts"][1]),
        ]
        corrected = {**original, "operation_id": operation, "operation_kind": "correction",
                     "correction_id": correction, "facts": corrected_facts}
        store.save_fenced_pi_extraction(lease, window, corrected, cursor)
        store.commit_fenced_pi_window(lease, window["window_id"], operation, cursor, (window["window_id"],))
        _finish_graph_phase(store, graph, project, version, lease, window, corrected, "stage", "sha256:" + "d" * 64)
        _finish_graph_phase(store, graph, project, version, lease, window, corrected, "promote", "sha256:" + "e" * 64,
                            superseded=(window["window_id"],))

        rows = graph.query_fact_candidates(project, "synthetic", version_key=version, generation=1)
        assert {row.fact_id: row.fact_text for row in rows} == {
            "fact-a": "synthetic alpha corrected",
            "fact-b": "synthetic beta fact",
        }
        old_supports = sorted(before["fact-a"].supports + before["fact-b"].supports)
        assert all(set(row.supports).isdisjoint(old_supports) for row in rows)
        with driver.session() as session:
            support_rows = session.run("""UNWIND $ids AS sid
                                          MATCH (s:PiSupport {project:$p,support_id:sid})
                                          RETURN s.active AS active, s.disputed AS disputed, s.superseded AS superseded""",
                                       p=project, ids=old_supports).data()
            assert len(support_rows) == 2
            assert all(row["active"] is False and row["superseded"] is True for row in support_rows)
        _expire_pg_leases(dsn, project)
        store.begin_pi_version_drain(project, 1)
        assert store.pi_version_drain_blockers(project, 1) == {
            "graph_actions": 0, "disputes": 0, "unpromoted_receipts": 0,
            "uncommitted_outputs": 0, "live_leases": 0,
        }
    finally:
        with driver.session() as session:
            session.run("MATCH (n {project:$project}) DETACH DELETE n", project=project).consume()


def _add_foreign_active_support(store, graph, project, version, lease, session_id_hash, original, cursor,
                                *, transfer_owner):
    foreign_window_id = "sha256:" + "8" * 64
    foreign_window = {"project": project, "session_id_hash": session_id_hash, "window_id": foreign_window_id}
    foreign_operation = stable_operation_id(foreign_window_id, original["extractor_version"], original["prompt_version"], "window")
    foreign = {**original, "window_id": foreign_window_id, "operation_id": foreign_operation}
    store.save_fenced_pi_extraction(lease, foreign_window, foreign, cursor)
    store.commit_fenced_pi_window(lease, foreign_window_id, foreign_operation, cursor)
    prepared = graph._prepare(lease, foreign_window, foreign)
    support = dict(prepared["fact_supports"][0])
    support_props = {key: value for key, value in {
        **support, "project": project, "version_key": version,
        "operation_id": foreign_operation, "session_id_hash": session_id_hash,
        "lease_epoch": lease["lease_epoch"], "active": True, "disputed": False,
        "deactivated_by": "",
    }.items() if value is not None}
    with graph._session() as session:
        session.execute_write(lambda tx: tx.run("""
            CREATE (o:PiOperation {project:$project, operation_id:$operation_id, window_id:$window_id,
                version_key:$version_key, generation:$generation, lease_epoch:$lease_epoch,
                session_id_hash:$session_id_hash, status:'PROMOTED', operation_kind:'window'})
            CREATE (s:PiSupport) SET s += $support_props
            WITH s, o
            MATCH (f:PiFact {project:$project, version_key:$version_key, fact_id:$fact_id})
            CREATE (s)-[:SUPPORTS]->(f)
            WITH f, o
            SET f.operation_id = CASE WHEN $transfer_owner THEN o.operation_id ELSE f.operation_id END,
                f.window_id = CASE WHEN $transfer_owner THEN o.window_id ELSE f.window_id END
        """, project=project, operation_id=foreign_operation, window_id=foreign_window_id,
             version_key=version, generation=1, lease_epoch=lease["lease_epoch"], session_id_hash=session_id_hash,
             support_props=support_props, fact_id=original["facts"][0]["fact_id"], transfer_owner=transfer_owner).consume())
    foreign_action = "sha256:" + "9" * 64
    store.begin_fenced_pi_graph_action(lease, foreign_window_id, foreign_operation,
                                       phase="promote", action_id=foreign_action)
    store.finish_fenced_pi_graph_action(project, version, 1, foreign_window_id, foreign_operation,
                                        phase="promote", action_id=foreign_action)
    return foreign_window_id, foreign_operation, support["support_id"]


def _assert_foreign_coverage_correction_rejected(pg_project, isolated_graph, *, transfer_owner):
    dsn, project, version = pg_project
    driver, _ = isolated_graph
    store, lease, window, original, cursor = _commit_case(dsn, project, version)
    graph = PiNeo4jStore(driver=driver, read_allowlist=(project,))
    try:
        _project_committed(store, graph, project, version, lease, window, original, cursor)
        candidate = graph.query_fact_candidates(project, "synthetic", version_key=version, generation=1)[0]
        _add_foreign_active_support(store, graph, project, version, lease, lease["session_id_hash"], original, cursor,
                                    transfer_owner=transfer_owner)
        receipt = correct_fact(pg=store, store=graph, project=project, fact_id=candidate.fact_id,
                               support_ids=candidate.supports, correction_id="pi-correction:external")
        correction = receipt.dispute_id
        operation = stable_operation_id(window["window_id"], original["extractor_version"], original["prompt_version"],
                                        "correction", correction)
        corrected = {**original, "operation_id": operation, "operation_kind": "correction", "correction_id": correction,
                     "facts": [{**original["facts"][0], "fact_text": "synthetic corrected fact"}]}
        store.save_fenced_pi_extraction(lease, window, corrected, cursor)
        store.commit_fenced_pi_window(lease, window["window_id"], operation, cursor, (window["window_id"],))
        action = "sha256:" + "4" * 64
        ticket = store.begin_fenced_pi_graph_action(lease, window["window_id"], operation, phase="stage", action_id=action)
        with pytest.raises(PiStoreError, match="already belongs to another operation"):
            graph.stage_operation(lease, window, corrected, pg=store, ticket=ticket)
    finally:
        with driver.session() as session:
            session.run("MATCH (n {project:$project}) DETACH DELETE n", project=project).consume()


def test_correction_rejects_fact_owned_by_unsuperseded_window(pg_project, isolated_graph):
    """(f) the owning operation's window must itself be inside receipt supersession coverage."""
    _assert_foreign_coverage_correction_rejected(pg_project, isolated_graph, transfer_owner=True)


def test_correction_rejects_active_support_outside_supersession_coverage(pg_project, isolated_graph):
    """(g) live support outside supersession coverage keeps the ownership transfer closed."""
    _assert_foreign_coverage_correction_rejected(pg_project, isolated_graph, transfer_owner=False)


def test_correction_carryover_accepts_live_support_in_covered_window(pg_project, isolated_graph):
    """Live duplicate representations are transferable when every live window is covered."""
    dsn, project, version = pg_project
    driver, _ = isolated_graph
    store, lease, window, original, cursor = _commit_case(dsn, project, version)
    graph = PiNeo4jStore(driver=driver, read_allowlist=(project,))
    try:
        _project_committed(store, graph, project, version, lease, window, original, cursor)
        candidate = graph.query_fact_candidates(project, "synthetic", version_key=version, generation=1)[0]
        foreign_window, _foreign_operation, foreign_support = _add_foreign_active_support(
            store, graph, project, version, lease, lease["session_id_hash"], original, cursor,
            transfer_owner=False,
        )
        receipt = correct_fact(pg=store, store=graph, project=project, fact_id=candidate.fact_id,
                               support_ids=candidate.supports, correction_id="pi-correction:external")
        correction = receipt.dispute_id
        operation = stable_operation_id(window["window_id"], original["extractor_version"], original["prompt_version"],
                                        "correction", correction)
        corrected = {**original, "operation_id": operation, "operation_kind": "correction", "correction_id": correction,
                     "facts": [{**original["facts"][0], "fact_text": "synthetic corrected fact"}]}
        coverage = (window["window_id"], foreign_window)
        store.save_fenced_pi_extraction(lease, window, corrected, cursor)
        store.commit_fenced_pi_window(lease, window["window_id"], operation, cursor, coverage)
        _finish_graph_phase(store, graph, project, version, lease, window, corrected, "stage", "sha256:" + "6" * 64)
        _finish_graph_phase(store, graph, project, version, lease, window, corrected, "promote", "sha256:" + "7" * 64,
                            superseded=coverage)

        rows = graph.query_fact_candidates(project, "synthetic", version_key=version, generation=1)
        assert len(rows) == 1 and rows[0].fact_text == "synthetic corrected fact"
        with driver.session() as session:
            row = session.run("""MATCH (s:PiSupport {project:$p,support_id:$sid})
                                 RETURN s.active AS active, s.superseded AS superseded""",
                              p=project, sid=foreign_support).single(strict=True)
            assert dict(row) == {"active": False, "superseded": True}
    finally:
        with driver.session() as session:
            session.run("MATCH (n {project:$project}) DETACH DELETE n", project=project).consume()


def _project_prompt_timeline(store, graph, project, version, lease, window, result):
    content = "sha256:" + "d" * 64
    event = TimelineEvent(event_id=stable_event_id(project=project, session_id_hash=lease["session_id_hash"],
                                                   role="prompt", ordinal=1, content_hash=content),
                          project=project, provider="synthetic", session_id_hash=lease["session_id_hash"],
                          role="prompt", ordinal=1, observed_at=None, timestamp_quality="missing",
                          content_hash=content)
    timeline = SessionTimeline(project=project, provider="synthetic", session_id_hash=lease["session_id_hash"],
                               source_hash="sha256:" + "e" * 64, source_locator_hash="sha256:" + "f" * 64,
                               observed_at_start="", observed_at_end="", events=(event,))
    for phase, digit in (("timeline_stage", "c"), ("timeline_promote", "d")):
        action = "sha256:" + digit * 64
        ticket = store.begin_fenced_pi_graph_action(lease, window["window_id"], result["operation_id"],
                                                    phase=phase, action_id=action)
        if phase == "timeline_stage":
            graph.stage_session_timeline(timeline, version_key=version, generation=1, pg=store, ticket=ticket)
        else:
            graph.promote_session_timeline(project, lease["session_id_hash"], version_key=version, generation=1,
                                           pg=store, ticket=ticket)
        store.finish_fenced_pi_graph_action(project, version, 1, window["window_id"], result["operation_id"],
                                            phase=phase, action_id=action)
    return event.event_id


def test_event_recall_excludes_deactivated_facts_without_failing_event(pg_project, isolated_graph):
    """(h) live supports derive event facts; dead cached facts do not poison unrelated recall."""
    dsn, project, version = pg_project
    driver, _ = isolated_graph
    store, lease, window, original, cursor = _commit_two_fact_case(dsn, project, version)
    graph = PiNeo4jStore(driver=driver, read_allowlist=(project,))
    try:
        _project_committed(store, graph, project, version, lease, window, original, cursor)
        _project_prompt_timeline(store, graph, project, version, lease, window, original)
        adapter = PiNeo4jGraphMemoryAdapter(graph, store, read_allowlist=(project,))
        before_rows = {row.fact_id: row for row in graph.query_fact_candidates(project, "synthetic", version_key=version, generation=1)}
        correct_fact(pg=store, store=graph, project=project, fact_id="fact-a",
                     support_ids=before_rows["fact-a"].supports, correction_id="pi-correction:external")

        found = adapter.search_context(brain_id=project, query="synthetic", entity_types=["PiTimelineEvent"])
        assert found.status == "available" and found.details == ()
        assert len(found.episodes) == 1
        assert found.episodes[0].payload["fact_ids"] == ["fact-b"]
        assert found.episodes[0].payload["fact_texts"] == ["synthetic beta fact"]
        events = graph.query_event_candidates(project, "synthetic", version_key=version, generation=1)
        assert len(events) == 1 and len(events[0].support_triples) == 1
        assert events[0].support_triples[0][2] in before_rows["fact-b"].supports

        correct_fact(pg=store, store=graph, project=project, fact_id="fact-b",
                     support_ids=before_rows["fact-b"].supports, correction_id="pi-correction:external")
        empty = adapter.search_context(brain_id=project, query="synthetic", entity_types=["PiTimelineEvent"])
        assert empty.status == "available" and empty.details == ()
        assert len(empty.episodes) == 1
        assert empty.episodes[0].payload["fact_ids"] == []
        assert empty.episodes[0].payload["fact_texts"] == []
    finally:
        with driver.session() as session:
            session.run("MATCH (n {project:$project}) DETACH DELETE n", project=project).consume()


def test_event_recall_still_fails_closed_on_support_target_corruption(pg_project, isolated_graph):
    """(i) target identity corruption remains a hard provenance error."""
    dsn, project, version = pg_project
    driver, _ = isolated_graph
    store, lease, window, original, cursor = _commit_two_fact_case(dsn, project, version)
    graph = PiNeo4jStore(driver=driver, read_allowlist=(project,))
    try:
        _project_committed(store, graph, project, version, lease, window, original, cursor)
        _project_prompt_timeline(store, graph, project, version, lease, window, original)
        support = graph.query_fact_candidates(project, "synthetic", version_key=version, generation=1)[0].supports[0]
        with driver.session() as session:
            session.run("MATCH (s:PiSupport {project:$p,support_id:$sid}) SET s.fact_id='corrupted'",
                        p=project, sid=support).consume()
        with pytest.raises(PiStoreError, match="support target mismatch"):
            graph.query_event_candidates(project, "synthetic", version_key=version, generation=1)
    finally:
        with driver.session() as session:
            session.run("MATCH (n {project:$project}) DETACH DELETE n", project=project).consume()


def test_timeline_event_fact_requires_scoped_pg_provenance(pg_project, isolated_graph):
    dsn, project, version = pg_project
    driver, _ = isolated_graph
    store, lease, window, result, cursor = _commit_case(dsn, project, version)
    graph = PiNeo4jStore(driver=driver, read_allowlist=(project,))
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
        adapter = PiNeo4jGraphMemoryAdapter(graph, store, read_allowlist=(project,))
        found = adapter.search_context(brain_id=project, query="synthetic", entity_types=["PiTimelineEvent"])
        assert found.status == "available" and found.episodes[0].payload["fact_ids"] == ["fact"]
        with driver.session() as session:
            session.run("MATCH (e:PiEvent {project:$p,event_id:$eid}) SET e.fact_texts=['tampered']", p=project, eid=event_id).consume()
        refreshed = adapter.search_context(brain_id=project, query="synthetic", entity_types=["PiTimelineEvent"])
        assert refreshed.status == "available"
        assert refreshed.episodes[0].payload["fact_texts"] == ["synthetic fact"]
    finally:
        with driver.session() as session:
            session.run("MATCH (n {project:$project}) DETACH DELETE n", project=project).consume()


def test_staged_fill_activation_and_rollback_use_transition_api(pg_project, isolated_graph):
    dsn, project, v1 = pg_project
    driver, _ = isolated_graph
    store, lease1, window, result1, cursor = _commit_case(dsn, project, v1, include_entity=True)
    graph = PiNeo4jStore(driver=driver, read_allowlist=(project,))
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
    graph = PiNeo4jStore(driver=driver, read_allowlist=(project,))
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
    graph = PiNeo4jStore(driver=driver, read_allowlist=(project,))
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
    graph = PiNeo4jStore(driver=driver, read_allowlist=(project,))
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
    graph = PiNeo4jStore(driver=driver, read_allowlist=(project,))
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
        adapter = PiNeo4jGraphMemoryAdapter(graph, store, read_allowlist=(project,))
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
    graph = PiNeo4jStore(driver=driver, read_allowlist=(project,))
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
    graph = PiNeo4jStore(driver=driver, read_allowlist=(project,))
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


def test_hold_cursor_correction_crash_before_finish_resumes_without_reextraction(pg_project, isolated_graph):
    """Crash after the promote graph commit but before PG finish: the retry of
    the hold-cursor correction must complete with zero model calls."""
    from agent_knowledge.llm_brain_core.pi_compact import pilot_runner
    from agent_knowledge.llm_brain_core.pi_compact.correction_cli import run_pi_window_pipeline

    dsn, project, version = pg_project
    driver, _ = isolated_graph
    store = PgVectorStore(dsn=dsn)
    graph = PiNeo4jStore(driver=driver, read_allowlist=(project,))
    client = pilot_runner._FixtureClient()
    snapshot = pilot_runner._snapshot((pilot_runner._record(0),), revision="rev-1")
    base = dict(pg=store, store=graph, client=client, snapshot=snapshot, project=project,
                owner="owner", extractor_version="synthetic-extractor", prompt_version="synthetic-prompt")

    initial = run_pi_window_pipeline(**base)
    assert initial["status"] == "ok", initial
    initial_calls = len(client.calls)
    assert initial_calls == 1

    with psycopg.connect(dsn) as conn:
        row = conn.execute(
            "SELECT window_id FROM pi_version_window_operations WHERE project=%s LIMIT 1",
            (project,)).fetchone()
        assert row is not None
        window_id = row[0]
        support_rows = conn.execute(
            """SELECT support_id, fact_id FROM pi_version_fact_supports
                WHERE project=%s AND window_id=%s AND entity_key=''""",
            (project, window_id)).fetchall()
    assert len(support_rows) == 1 and support_rows[0][1].startswith("pi_fact:")
    support = support_rows[0]
    dispute = store.dispute_fenced_supports(project, support[1], (support[0],), "pi_fact_correction",
                                            version_key=version, generation=1)
    dispute_action = "sha256:" + "c" * 64
    store.begin_fenced_pi_dispute_action(project, dispute, version_key=version, generation=1, action_id=dispute_action)
    graph.deactivate_supports(project, (support[0],), dispute, version_key=version, generation=1, pg=store)
    store.finish_fenced_pi_dispute_action(project, dispute, version_key=version, generation=1, action_id=dispute_action)
    correction = dict(base, operation_kind="correction", correction_id=dispute, cursor_policy="hold",
                      superseded_window_ids=(window_id,), window_id_filter=window_id, verify_supports=True)

    real_finish = store.finish_fenced_pi_graph_action
    injected = {"raised": False}

    def flaky_finish(*args, **kwargs):
        phase = kwargs.get("phase")
        if phase == "promote" and not injected["raised"]:
            injected["raised"] = True
            raise RuntimeError("injected crash after graph commit before pg finish")
        return real_finish(*args, **kwargs)

    store.finish_fenced_pi_graph_action = flaky_finish
    crashed = run_pi_window_pipeline(**correction)
    assert injected["raised"] is True
    assert crashed["status"] == "failed", crashed
    correction_calls = len(client.calls)
    assert correction_calls == initial_calls + 1
    del store.finish_fenced_pi_graph_action

    # the durable receipt exists and the graph already holds the operation
    correction_operation = stable_operation_id(
        window_id, "synthetic-extractor", "synthetic-prompt", "correction", dispute)
    with psycopg.connect(dsn) as conn:
        row = conn.execute(
            """SELECT o.state, o.promoted_at, a.state FROM pi_version_window_operations o
                 JOIN pi_version_graph_actions a ON a.project=o.project AND a.window_id=o.window_id
                   AND a.operation_id=o.operation_id AND a.phase='promote'
                WHERE o.project=%s AND o.window_id=%s AND o.operation_id=%s""",
            (project, window_id, correction_operation)).fetchone()
    assert row is not None and row[0] == "committed" and row[1] is None and row[2] == "inflight"

    _expire_pg_leases(dsn, project)
    retried = run_pi_window_pipeline(**correction)
    assert retried["status"] == "ok", retried
    assert retried["counts"]["model_calls"] == 0
    assert len(client.calls) == correction_calls
    assert retried["verified_supports"] >= 1
    assert retried["counts"]["windows_resumed"] >= 1

    recalled = _read(graph, store, project)
    assert recalled["status"] == "available"
    assert "synthetic pi fact" in recalled["facts"]
    _expire_pg_leases(dsn, project)
    epoch = store.begin_pi_version_drain(project, 1)
    blockers = store.pi_version_drain_blockers(project, 1)
    assert not any(blockers.values()), blockers
    store.abort_pi_version_drain(project, registry_epoch=epoch)


def _promote_pg_only(store, project, version, lease, window_id, operation_id, digit):
    action = "sha256:" + digit * 64
    store.begin_fenced_pi_graph_action(lease, window_id, operation_id, phase="promote", action_id=action)
    store.finish_fenced_pi_graph_action(project, version, 1, window_id, operation_id,
                                        phase="promote", action_id=action)


def test_owner_window_coverage_check_is_isolated_from_live_support_coverage(pg_project):
    """A covered live support cannot hide an owning window outside supersession coverage."""
    dsn, project, version = pg_project
    store, lease, window, original, cursor = _commit_case(dsn, project, version)
    session = lease["session_id_hash"]
    fact_id = original["facts"][0]["fact_id"]

    def save_commit_promote(window_id, digit):
        operation = stable_operation_id(window_id, original["extractor_version"], original["prompt_version"], "window")
        result = {**original, "window_id": window_id, "operation_id": operation}
        scoped_window = {"project": project, "session_id_hash": session, "window_id": window_id}
        store.save_fenced_pi_extraction(lease, scoped_window, result, cursor)
        store.commit_fenced_pi_window(lease, window_id, operation, cursor)
        _promote_pg_only(store, project, version, lease, window_id, operation, digit)
        return operation

    original_operation = original["operation_id"]
    store.commit_fenced_pi_window(lease, window["window_id"], original_operation, cursor)
    lease["committed_cursor"] = cursor
    lease["prefix_digest"] = cursor.prefix_digest
    _promote_pg_only(store, project, version, lease, window["window_id"], original_operation, "a")
    covered_window = "sha256:" + "6" * 64
    owner_window = "sha256:" + "7" * 64
    covered_operation = save_commit_promote(covered_window, "b")
    owner_operation = save_commit_promote(owner_window, "c")

    with psycopg.connect(dsn) as conn:
        original_support = conn.execute(
            """SELECT support_id FROM pi_version_fact_supports
                WHERE project=%s AND window_id=%s AND operation_id=%s AND entity_key=''""",
            (project, window["window_id"], original_operation)).fetchone()[0]
        covered_support = conn.execute(
            """SELECT support_id FROM pi_version_fact_supports
                WHERE project=%s AND window_id=%s AND operation_id=%s AND entity_key=''""",
            (project, covered_window, covered_operation)).fetchone()[0]
    dispute = store.dispute_fenced_supports(project, fact_id, (original_support,), "pi_fact_correction",
                                            version_key=version, generation=1)
    dispute_action = "sha256:" + "d" * 64
    store.begin_fenced_pi_dispute_action(project, dispute, version_key=version, generation=1, action_id=dispute_action)
    store.finish_fenced_pi_dispute_action(project, dispute, version_key=version, generation=1, action_id=dispute_action)

    correction_operation = stable_operation_id(window["window_id"], original["extractor_version"],
                                               original["prompt_version"], "correction", dispute)
    corrected = {**original, "operation_id": correction_operation, "operation_kind": "correction",
                 "correction_id": dispute}
    store.save_fenced_pi_extraction(lease, window, corrected, cursor)
    store.commit_fenced_pi_window(lease, window["window_id"], correction_operation, cursor,
                                  (window["window_id"], covered_window))
    stage_action = "sha256:" + "e" * 64
    store.begin_fenced_pi_graph_action(lease, window["window_id"], correction_operation,
                                       phase="stage", action_id=stage_action)
    verify = {
        "project": project, "version_key": version, "generation": 1, "session_id_hash": session,
        "window_id": window["window_id"], "operation_id": correction_operation, "fact_id": fact_id,
        "correction_id": dispute, "support_ids": (covered_support,),
    }
    assert store.verify_fenced_fact_supersession(old_operation_id=covered_operation, **verify) is True
    assert store.verify_fenced_fact_supersession(old_operation_id=owner_operation, **verify) is False


def test_resume_corrections_recovers_pending_and_inflight_disputes_during_drain(pg_project, isolated_graph):
    dsn, project, version = pg_project
    driver, _ = isolated_graph
    store, lease, window, original, cursor = _commit_two_fact_case(dsn, project, version)
    graph = PiNeo4jStore(driver=driver, read_allowlist=(project,))
    try:
        _project_committed(store, graph, project, version, lease, window, original, cursor)
        candidates = {row.fact_id: row for row in graph.query_fact_candidates(project, "synthetic", version_key=version, generation=1)}
        pending_dispute = store.dispute_fenced_supports(
            project, "fact-a", candidates["fact-a"].supports, "pi_fact_correction", version_key=version, generation=1)
        inflight_dispute = store.dispute_fenced_supports(
            project, "fact-b", candidates["fact-b"].supports, "pi_fact_correction", version_key=version, generation=1)
        inflight_action = "sha256:" + "3" * 64
        store.begin_fenced_pi_dispute_action(project, inflight_dispute, version_key=version, generation=1,
                                             action_id=inflight_action)
        epoch = store.begin_pi_version_drain(project, 1)
        assert store.pi_version_drain_blockers(project, 1)["disputes"] == 2

        assert resume_corrections(pg=store, store=graph, project=project,
                                  session_id_hash=lease["session_id_hash"], lease=lease) == 2

        with psycopg.connect(dsn) as conn:
            rows = dict(conn.execute("SELECT correction_id, state || ':' || COALESCE(action_id, '') FROM pi_version_disputes WHERE project=%s", (project,)).fetchall())
        assert rows[pending_dispute].startswith("completed:sha256:")
        assert rows[inflight_dispute] == "completed:" + inflight_action
        assert store.pi_version_drain_blockers(project, 1)["disputes"] == 0
        with driver.session() as session:
            states = session.run("MATCH (s:PiSupport {project:$p}) RETURN s.active AS active, s.disputed AS disputed", p=project).data()
        assert states and all(row["active"] is False and row["disputed"] is True for row in states)
        store.abort_pi_version_drain(project, registry_epoch=epoch)
    finally:
        with driver.session() as session:
            session.run("MATCH (n {project:$project}) DETACH DELETE n", project=project).consume()


def test_recovered_unpromoted_correction_is_reverified_without_reextraction(pg_project, isolated_graph):
    from agent_knowledge.llm_brain_core.pi_compact import pilot_runner
    from agent_knowledge.llm_brain_core.pi_compact.correction_cli import run_pi_window_pipeline

    dsn, project, version = pg_project
    driver, _ = isolated_graph
    store = PgVectorStore(dsn=dsn)
    graph = PiNeo4jStore(driver=driver, read_allowlist=(project,))
    client = pilot_runner._FixtureClient()
    snapshot = pilot_runner._snapshot((pilot_runner._record(0),), revision="rev-1")
    base = dict(pg=store, store=graph, client=client, snapshot=snapshot, project=project,
                owner="owner", extractor_version="synthetic-extractor", prompt_version="synthetic-prompt")
    try:
        assert run_pi_window_pipeline(**base)["status"] == "ok"
        with psycopg.connect(dsn) as conn:
            window_id = conn.execute("SELECT window_id FROM pi_version_window_operations WHERE project=%s LIMIT 1", (project,)).fetchone()[0]
            support = conn.execute(
                """SELECT support_id, fact_id FROM pi_version_fact_supports
                    WHERE project=%s AND window_id=%s AND entity_key=''""",
                (project, window_id)).fetchone()
        dispute = store.dispute_fenced_supports(project, support[1], (support[0],), "pi_fact_correction",
                                                version_key=version, generation=1)
        dispute_action = "sha256:" + "c" * 64
        store.begin_fenced_pi_dispute_action(project, dispute, version_key=version, generation=1, action_id=dispute_action)
        graph.deactivate_supports(project, (support[0],), dispute, version_key=version, generation=1, pg=store)
        store.finish_fenced_pi_dispute_action(project, dispute, version_key=version, generation=1, action_id=dispute_action)
        correction = dict(base, operation_kind="correction", correction_id=dispute, cursor_policy="hold",
                          superseded_window_ids=(window_id,), window_id_filter=window_id, verify_supports=True)
        real_stage = graph.stage_operation
        def fail_stage(*args, **kwargs):
            raise PiStoreError("injected crash before graph stage")
        graph.stage_operation = fail_stage
        crashed = run_pi_window_pipeline(**correction)
        graph.stage_operation = real_stage
        assert crashed["status"] == "failed"
        calls_after_crash = len(client.calls)

        verify_calls = []
        real_verify = store.verify_fenced_pi_supports
        def counting_verify(*args, **kwargs):
            verify_calls.append(True)
            return real_verify(*args, **kwargs)
        store.verify_fenced_pi_supports = counting_verify
        _expire_pg_leases(dsn, project)
        retried = run_pi_window_pipeline(**correction)

        assert retried["status"] == "ok", retried
        assert retried["counts"]["model_calls"] == 0 and len(client.calls) == calls_after_crash
        assert verify_calls and retried["verified_supports"] >= 1
    finally:
        with driver.session() as session:
            session.run("MATCH (n {project:$project}) DETACH DELETE n", project=project).consume()


class _TwoEvidenceClient:
    """Fixture client whose single fact has two distinct verified evidence spans."""

    def __init__(self):
        self.calls = []

    def prompt(self, message: str) -> str:
        import json as _json
        self.calls.append(message)
        _head, separator, payload_text = message.partition("\n")
        if not separator:
            raise RuntimeError("fixture prompt has no payload")
        payload = _json.loads(payload_text)
        target = list(payload.get("target_records") or ())
        ordinal = int(target[0]["source_ordinal"])
        window_id = str(payload.get("window_id") or "")
        digest = __import__("hashlib").sha256(window_id.encode("utf-8")).hexdigest()[:12]
        evidence = [
            {"source_ordinal": ordinal, "exact_quote": "synthetic"},
            {"source_ordinal": ordinal, "exact_quote": f"PI_EVIDENCE_{ordinal}"},
        ]
        return _json.dumps({
            "entities": [],
            "facts": [{
                "fact_id": "pi_fact:" + digest,
                "slot_key": "pi_slot",
                "subject_key": "pi_subject:" + digest,
                "predicate": "records",
                "object_value": "pi_value",
                "object_entity_key": None,
                "fact_text": "synthetic pi fact",
                "slot_cardinality": "one",
                "state_change": "assert",
                "prior_value_hint": None,
                "evidence": evidence,
            }],
        }, separators=(",", ":"))


def test_rejected_correction_replay_is_revoked_without_blocking_or_deleting(pg_project, isolated_graph):
    """A deterministic ownership rejection is excluded for that replay pass.

    The durable correction receipt and all evidence remain, the sibling support
    is not retired, the witness is revoked, and a later normal replay is not
    blocked by the rejected correction replacement.
    """
    from agent_knowledge.llm_brain_core.pi_compact import pilot_runner
    from agent_knowledge.llm_brain_core.pi_compact.correction_cli import run_pi_window_pipeline

    dsn, project, version = pg_project
    driver, _ = isolated_graph
    store = PgVectorStore(dsn=dsn)
    graph = PiNeo4jStore(driver=driver, read_allowlist=(project,))
    client = _TwoEvidenceClient()
    snapshot = pilot_runner._snapshot((pilot_runner._record(0),), revision="rev-1")
    base = dict(pg=store, store=graph, client=client, snapshot=snapshot, project=project,
                owner="owner", extractor_version="synthetic-extractor", prompt_version="synthetic-prompt")
    try:
        initial = run_pi_window_pipeline(**base)
        assert initial["status"] == "ok", initial
        with psycopg.connect(dsn) as conn:
            window_id = conn.execute(
                "SELECT window_id FROM pi_version_window_operations WHERE project=%s AND state='committed' LIMIT 1",
                (project,),
            ).fetchone()[0]
            supports = conn.execute(
                """SELECT support_id, fact_id FROM pi_version_fact_supports
                    WHERE project=%s AND window_id=%s AND entity_key='' ORDER BY support_id""",
                (project, window_id),
            ).fetchall()
        assert len(supports) == 2
        disputed_support, sibling_support = supports[0][0], supports[1][0]
        fact_id = supports[0][1]
        dispute = store.dispute_fenced_supports(
            project, fact_id, (disputed_support,), "pi_fact_correction",
            version_key=version, generation=1,
        )
        dispute_action = "sha256:" + "c" * 64
        store.begin_fenced_pi_dispute_action(project, dispute, version_key=version, generation=1, action_id=dispute_action)
        graph.deactivate_supports(project, (disputed_support,), dispute, version_key=version, generation=1, pg=store)
        store.finish_fenced_pi_dispute_action(project, dispute, version_key=version, generation=1, action_id=dispute_action)

        correction = dict(base, operation_kind="correction", correction_id=dispute, cursor_policy="hold",
                          superseded_window_ids=(window_id,), window_id_filter=window_id, verify_supports=True)
        correction_operation = stable_operation_id(
            window_id, "synthetic-extractor", "synthetic-prompt", "correction", dispute,
        )
        # Force the first attempt past the conservative pre-probe so the
        # cross-store race path exercises immediate witness revocation.  Later
        # retries use the real probe and therefore never open an action.
        real_probe = graph.correction_replacement_is_blocked
        graph.correction_replacement_is_blocked = lambda **kwargs: False
        try:
            rejected = run_pi_window_pipeline(**correction)
        finally:
            graph.correction_replacement_is_blocked = real_probe
        assert rejected["status"] == "failed", rejected
        calls_after_rejection = len(client.calls)

        with psycopg.connect(dsn) as conn:
            receipt = conn.execute(
                """SELECT state, promoted_at FROM pi_version_window_operations
                    WHERE project=%s AND window_id=%s AND operation_id=%s""",
                (project, window_id, correction_operation),
            ).fetchone()
            assert receipt is not None and receipt[0] == "committed" and receipt[1] is None
            output_count = conn.execute(
                """SELECT count(*) FROM pi_version_extraction_outputs
                    WHERE project=%s AND window_id=%s AND operation_id=%s""",
                (project, window_id, correction_operation),
            ).fetchone()[0]
            support_count = conn.execute(
                "SELECT count(*) FROM pi_version_fact_supports WHERE project=%s AND fact_id=%s",
                (project, fact_id),
            ).fetchone()[0]
            inflight = conn.execute(
                "SELECT count(*) FROM pi_version_graph_actions WHERE project=%s AND state='inflight'",
                (project,),
            ).fetchone()[0]
        assert output_count == 1
        assert support_count == 4
        assert inflight == 0
        with driver.session() as session:
            revoked = session.run(
                """MATCH (l:PiOperationFence {project:$p})
                   WHERE l.operation_id STARTS WITH 'pi-action:' AND l.outcome='revoked'
                   RETURN count(l) AS n""",
                p=project,
            ).single(strict=True)["n"]
            original_states = session.run(
                """MATCH (s:PiSupport {project:$p, version_key:$v})
                   WHERE s.support_id IN [$disputed,$sibling]
                   RETURN s.support_id AS support_id, s.active AS active, s.disputed AS disputed""",
                p=project, v=version, disputed=disputed_support, sibling=sibling_support,
            )
            states = {row["support_id"]: (row["active"], row["disputed"]) for row in original_states}
        assert revoked >= 1
        assert states[disputed_support] == (False, True)
        assert states[sibling_support] == (True, False)

        retried = run_pi_window_pipeline(**correction)
        assert retried["status"] == "failed", retried
        assert len(client.calls) == calls_after_rejection
        normal = run_pi_window_pipeline(**base)
        assert normal["status"] == "ok", normal
        with psycopg.connect(dsn) as conn:
            inflight = conn.execute(
                "SELECT count(*) FROM pi_version_graph_actions WHERE project=%s AND state='inflight'",
                (project,),
            ).fetchone()[0]
            receipt = conn.execute(
                """SELECT state, promoted_at FROM pi_version_window_operations
                    WHERE project=%s AND window_id=%s AND operation_id=%s""",
                (project, window_id, correction_operation),
            ).fetchone()
        assert inflight == 0
        assert receipt[0] == "committed" and receipt[1] is None
    finally:
        with driver.session() as session:
            session.run("MATCH (n {project:$project}) DETACH DELETE n", project=project).consume()


def test_graph_fact_correction_retry_after_completion_reuses_terminal_receipt(pg_project, isolated_graph):
    from agent_knowledge.llm_brain_core.pi_compact import pilot_runner
    from agent_knowledge.llm_brain_core.pi_compact.correction_cli import run_graph_fact_correction, run_pi_window_pipeline

    dsn, project, version = pg_project
    driver, _ = isolated_graph
    store = PgVectorStore(dsn=dsn)
    graph = PiNeo4jStore(driver=driver, read_allowlist=(project,))
    client = pilot_runner._FixtureClient()
    snapshot = pilot_runner._snapshot((pilot_runner._record(0),), revision="rev-1")
    base = dict(pg=store, store=graph, client=client, snapshot=snapshot, project=project,
                owner="owner", extractor_version="synthetic-extractor", prompt_version="synthetic-prompt")
    try:
        assert run_pi_window_pipeline(**base)["status"] == "ok"
        with psycopg.connect(dsn) as conn:
            window_id = conn.execute("SELECT window_id FROM pi_version_window_operations WHERE project=%s LIMIT 1", (project,)).fetchone()[0]
            support = conn.execute(
                """SELECT support_id, fact_id FROM pi_version_fact_supports
                    WHERE project=%s AND window_id=%s AND entity_key=''""",
                (project, window_id)).fetchone()
        correction = dict(project=project, fact_id=support[1], support_ids=(support[0],),
                          source_snapshot=snapshot, window_id=window_id, pg=store, store=graph, client=client,
                          owner="owner", extractor_version="synthetic-extractor", prompt_version="synthetic-prompt")
        first = run_graph_fact_correction(**correction)
        assert first["status"] == "ok", first
        calls_after_first = len(client.calls)
        dispute_before = _dispute_row(dsn, project)

        retried = run_graph_fact_correction(**correction)

        assert retried["status"] == "ok", retried
        assert len(client.calls) == calls_after_first
        assert retried["pipeline"]["counts"]["model_calls"] == 0
        assert retried["pipeline"]["verified_supports"] >= 1
        assert _dispute_row(dsn, project) == dispute_before
    finally:
        with driver.session() as session:
            session.run("MATCH (n {project:$project}) DETACH DELETE n", project=project).consume()
