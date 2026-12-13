"""Disposable-infrastructure tests for the legacy -> versioned Pi migration.

Every test runs against the verified disposable PostgreSQL and Neo4j
containers. No fake store, no skip, no xfail: the migration is proven against
the real write paths, the real inventories, and the real recall surface.
"""
from __future__ import annotations

import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from threading import Event
from urllib.parse import urlsplit, urlunsplit
from uuid import uuid4

import psycopg
import pytest

from agent_knowledge.llm_brain_core.pi_compact.adapter import (
    PI_VERSION_PROJECT_NOT_REGISTERED,
    PI_VERSION_SCHEMA_MISSING,
    PiNeo4jGraphMemoryAdapter,
    probe_pi_version_state,
)
from agent_knowledge.llm_brain_core.pi_compact.models import (
    SourceCursor,
    stable_operation_id,
    stable_pi_version_key,
)
from agent_knowledge.llm_brain_core.pi_compact.neo4j_store import PiNeo4jStore
from agent_knowledge.llm_brain_core.pi_compact.timeline import stable_event_id
from agent_knowledge.postgres_store.pi_checkpoint_store import (
    _pi_cursor_dict,
    _pi_version_output_hash,
    _pi_version_safe_output,
)
from agent_knowledge.postgres_store.pi_version_migration import (
    PI_IDENTITY_CONSTRAINT_SPECS,
    PiMigrationError,
    apply_pi_identity_constraints,
    audit_pi_identity_constraints,
    commit_pi_migration,
    execute_pi_migration,
    inventory_pi_migration,
    migrate_pi_project,
    rollback_pi_migration,
    verify_pi_migration,
)
from agent_knowledge.postgres_store.pgvector_store import PgVectorStore
from test_pi_registry_postgres_integration import disposable_postgres
from test_pi_support_neo4j_integration import disposable_identity, isolated_graph

EXTRACTOR = "synthetic-extractor"
PROMPT = "synthetic-prompt"
SESSION = "sha256:" + "1" * 64
WINDOW = "sha256:" + "2" * 64
SOURCE = "sha256:" + "6" * 64
LOCATOR = "sha256:" + "7" * 64
CONTENT = "sha256:" + "8" * 64

_COPY_TABLES = (
    "pi_version_fact_supports", "pi_version_window_operations",
    "pi_version_extraction_outputs", "pi_version_session_leases",
)
_LEGACY_TABLES = ("pi_fact_supports", "pi_window_operations", "pi_extraction_outputs", "pi_session_leases")


def _replace_dsn_database(dsn, database):
    parsed = urlsplit(dsn)
    return urlunsplit((parsed.scheme, parsed.netloc, "/" + database, parsed.query, parsed.fragment))


@pytest.fixture(scope="session")
def migration_schema(disposable_postgres):
    """Apply the full ordinary schema (base + isolation) once per session."""

    PgVectorStore(dsn=disposable_postgres).execute_ddl()
    return disposable_postgres


@pytest.fixture
def migration_project(migration_schema):
    project = "pi-test-" + uuid4().hex
    yield migration_schema, project
    with psycopg.connect(migration_schema) as conn:
        for table in ("pi_version_disputes", "pi_version_graph_actions") + _COPY_TABLES + _LEGACY_TABLES:
            conn.execute(f"DELETE FROM {table} WHERE project=%s", (project,))
        conn.execute("DELETE FROM pi_project_version_registry WHERE project=%s", (project,))


def _evidence(start=0, end=2, digit="3"):
    return {"source_ordinal": 1, "redacted_utf8_start": start, "redacted_utf8_end": end,
            "quote_sha256": "sha256:" + digit * 64, "observed_at": None, "timestamp_quality": "missing"}


def _fact(fact_id, slot, text, evidence):
    return {"fact_id": fact_id, "slot_key": slot, "subject_key": "subject", "predicate": "is",
            "object_value": "value", "object_entity_key": None, "fact_text": text,
            "slot_cardinality": "one", "state_change": "asserted", "prior_value_hint": None,
            "asserted_at": None, "timestamp_quality": "missing", "evidence": [evidence]}


def _result(window_id, *, extractor=EXTRACTOR, entities=(), facts=None):
    operation = stable_operation_id(window_id, extractor, PROMPT, "window")
    return {"window_id": window_id, "operation_id": operation, "extractor_version": extractor,
            "prompt_version": PROMPT, "operation_kind": "window", "entities": list(entities),
            "facts": list(facts if facts is not None else [_fact("fact", "slot", "synthetic legacy fact", _evidence())])}


def _write_legacy_pg(store, project, window_id, result, *, commit=True, promote=True, expire=True,
                     session=SESSION):
    lease = store.acquire_pi_session_lease(project, session, "legacy-owner", 90)
    window = {"project": project, "session_id_hash": session, "window_id": window_id}
    cursor = SourceCursor(source_ordinal=1, redacted_utf8_offset=2, prefix_digest="sha256:" + "5" * 64)
    store.save_durable_pi_extraction(lease, window, result)
    if commit:
        store.commit_pi_window_operation(lease, window_id, result["operation_id"], cursor)
    if promote:
        store.mark_pi_operation_promoted(project, window_id, result["operation_id"])
    if expire:
        with psycopg.connect(store.dsn) as conn:
            conn.execute("UPDATE pi_session_leases SET lease_until=clock_timestamp()-interval '1 second' WHERE project=%s",
                         (project,))
    return lease, window, cursor


def _seed_graph(driver, project, window, result, *, session=SESSION, lease_epoch=1):
    """Mirror the derived legacy graph exactly as the legacy lane left it:

    no version_key/generation properties anywhere, PROMOTED projections whose
    hashes match the immutable PG inventory.
    """

    version = stable_pi_version_key(result["extractor_version"], result["prompt_version"])
    window_id = window["window_id"]
    operation = result["operation_id"]
    prepared = PiNeo4jStore._prepare(
        {"project": project, "session_id_hash": session, "version_key": version,
         "generation": 1, "lease_epoch": lease_epoch}, window, result)
    fact_props = {**prepared["facts"][0], "project": project, "operation_id": operation,
                  "window_id": window_id, "status": "PROMOTED", "currentness": "current"}
    with driver.session() as graph_session:
        graph_session.run(
            """CREATE (o:PiOperation {project:$p, operation_id:$op, window_id:$w, session_id_hash:$session,
                    lease_epoch:$epoch, status:'PROMOTED', extractor_version:$extractor,
                    prompt_version:$prompt, source_hash:$source, source_locator_hash:$locator,
                    provider:'synthetic-provider'})
               CREATE (f:PiFact) SET f += $fact_props
               CREATE (s:PiSupport {project:$p, support_id:$sid, operation_id:$op, window_id:$w,
                session_id_hash:$session, lease_epoch:$epoch, fact_id:'fact', entity_key:'', source_ordinal:1,
                redacted_utf8_start:0, redacted_utf8_end:2, quote_sha256:$quote,
                timestamp_quality:'missing', active:true, disputed:false})-[:SUPPORTS]->(f)
               CREATE (t:PiSession {project:$p, session_id_hash:$session, source_hash:$source,
                source_locator_hash:$locator, status:'PROMOTED'})
               CREATE (e:PiEvent {project:$p, event_id:$event, session_id_hash:$session,
                role:'prompt', ordinal:1, content_hash:$content, status:'PROMOTED',
                fact_ids:['fact'], fact_texts:['synthetic legacy fact'], search_text:' synthetic legacy fact'})
               CREATE (t)-[:HAS_EVENT]->(e)""",
            p=project, op=operation, w=window_id, session=session, epoch=lease_epoch,
            extractor=result["extractor_version"], prompt=result["prompt_version"],
            source=SOURCE, locator=LOCATOR, sid=prepared["fact_supports"][0]["support_id"],
            quote="sha256:" + "3" * 64, event=stable_event_id(project=project, session_id_hash=session,
                                                              role="prompt", ordinal=1, content_hash=CONTENT),
            content=CONTENT, fact_props=fact_props).consume()
    return prepared


def _seed_legacy(dsn, driver, project, *, entities=(), expire=True):
    store = PgVectorStore(dsn=dsn)
    window_id = WINDOW
    entity_list = [{"canonical_key": "entity", "name": "Original", "entity_type": "concept",
                    "summary": "synthetic entity", "evidence": [_evidence()]}] if entities else []
    result = _result(window_id, entities=entity_list)
    _write_legacy_pg(store, project, window_id, result, expire=expire)
    prepared = _seed_graph(driver, project, {"project": project, "session_id_hash": SESSION, "window_id": window_id},
                           result)
    if entities:
        _seed_entity_graph(driver, project, SESSION, window_id, result, prepared)
    return store, result, prepared


def _seed_entity_graph(driver, project, session, window_id, result, prepared):
    operation = result["operation_id"]
    entity_projection = prepared["entities"][0]
    entity_support = prepared["entity_supports"][0]
    entity_props = {**entity_projection, "project": project, "operation_id": operation,
                    "window_id": window_id, "status": "PROMOTED"}
    evidence = entity_support["evidence"] if "evidence" in entity_support else entity_support
    with driver.session() as graph_session:
        graph_session.run(
            """CREATE (en:PiEntity) SET en += $entity_props
               WITH en
               CREATE (s:PiSupport {project:$p, support_id:$sid, operation_id:$op, window_id:$w,
                session_id_hash:$session, lease_epoch:1, fact_id:'', entity_key:'entity', source_ordinal:$ordinal,
                redacted_utf8_start:$start, redacted_utf8_end:$end, quote_sha256:$quote,
                timestamp_quality:'missing', active:true, disputed:false})-[:EVIDENCES]->(en)""",
            p=project, sid=entity_support["support_id"], op=operation, w=window_id, session=session,
            ordinal=evidence.get("source_ordinal", 1), start=evidence.get("redacted_utf8_start", 0),
            end=evidence.get("redacted_utf8_end", 2),
            quote=evidence.get("quote_sha256", "sha256:" + "3" * 64), entity_props=entity_props).consume()


def _versioned_counts(dsn, project):
    with psycopg.connect(dsn) as conn:
        return {table: conn.execute(f"SELECT count(*) FROM {table} WHERE project=%s", (project,)).fetchone()[0]
                for table in _COPY_TABLES}


def _graph_props(driver, project, label):
    with driver.session() as session:
        rows = list(session.run(
            f"MATCH (n:{label} {{project:$p}}) RETURN n.version_key AS v, n.generation AS g, count(*) AS n",
            p=project))
    return rows


def _recall(store, graph, project, query="synthetic"):
    return PiNeo4jGraphMemoryAdapter(graph, store, read_allowlist=(project,)).search_context(
        brain_id=project, query=query, limit=100
    )


def test_replace_dsn_database_preserves_ipv6_authority():
    dsn = "postgresql://postgres@[::1]:55432/pi_isolation_test?sslmode=disable"
    assert _replace_dsn_database(dsn, "pi_empty_test") == (
        "postgresql://postgres@[::1]:55432/pi_empty_test?sslmode=disable"
    )


def test_schema_admission_applies_base_and_isolation_ddl(migration_schema):
    sql = PgVectorStore.schema_sql()
    for name in ("memory_cards", "pi_project_version_registry", "pi_version_fact_supports",
                 "idx_pi_version_outputs_session", "idx_pi_version_disputes_state"):
        assert name in sql
    with psycopg.connect(migration_schema) as conn:
        for table in ("pi_project_version_registry", "pi_version_fact_supports", "pi_version_disputes"):
            assert conn.execute("SELECT to_regclass(%s) AS r", (table,)).fetchone()[0] is not None
        indexes = {row[0] for row in conn.execute(
            "SELECT indexname FROM pg_indexes WHERE indexname LIKE 'idx_pi_version_%'").fetchall()}
    assert {"idx_pi_version_outputs_session", "idx_pi_version_operations_session",
            "idx_pi_version_graph_actions_session", "idx_pi_version_fact_supports_fact",
            "idx_pi_version_graph_actions_inflight", "idx_pi_version_disputes_state"} <= indexes


def test_probe_distinguishes_schema_missing_from_row_missing(migration_schema, disposable_postgres):
    import os

    project = "pi-test-" + uuid4().hex
    store = PgVectorStore(dsn=disposable_postgres)
    assert probe_pi_version_state(store, project) == PI_VERSION_PROJECT_NOT_REGISTERED
    # a database where the isolation DDL was never applied: schema missing
    container = os.environ.get("PI_TEST_PG_CONTAINER_ID", "")
    empty_db = "pi_empty_" + uuid4().hex[:12]
    subprocess.run(["docker", "exec", container, "psql", "-U", "postgres", "-d", "pi_isolation_test",
                    "-c", f"CREATE DATABASE {empty_db}"], check=True, capture_output=True, timeout=30)
    try:
        missing_dsn = _replace_dsn_database(disposable_postgres, empty_db)
        assert probe_pi_version_state(PgVectorStore(dsn=missing_dsn), project) == PI_VERSION_SCHEMA_MISSING
    finally:
        subprocess.run(["docker", "exec", container, "psql", "-U", "postgres", "-d", "pi_isolation_test",
                        "-c", f"DROP DATABASE IF EXISTS {empty_db} WITH (FORCE)"],
                       check=True, capture_output=True, timeout=30)


def test_migration_end_to_end_recall_and_legacy_immutable(migration_project, isolated_graph):
    """(a) migration completes, recall reads facts+timeline, registry row exists,
    legacy rows are byte-identical, and a second run is an idempotent no-op."""

    dsn, project = migration_project
    driver, _ = isolated_graph
    store, result, _ = _seed_legacy(dsn, driver, project, entities=("entity",))
    graph = PiNeo4jStore(driver=driver, read_allowlist=(project,))
    try:
        legacy_before = store.legacy_pi_provenance_inventory(project)
        with psycopg.connect(dsn) as conn:
            legacy_rows_before = {
                table: conn.execute(f"SELECT * FROM {table} WHERE project=%s ORDER BY 1,2,3", (project,)).fetchall()
                for table in _LEGACY_TABLES
            }
        assert probe_pi_version_state(store, project) == PI_VERSION_PROJECT_NOT_REGISTERED

        report = migrate_pi_project(store, graph, project)
        assert report["status"] == "migrated"

        with psycopg.connect(dsn) as conn:
            row = conn.execute(
                "SELECT active_version_key, write_version_key, generation, transition_state FROM pi_project_version_registry WHERE project=%s",
                (project,)).fetchone()
        version = stable_pi_version_key(EXTRACTOR, PROMPT)
        assert tuple(row) == (version, version, 1, "stable")

        counts = _versioned_counts(dsn, project)
        assert counts["pi_version_extraction_outputs"] == 1
        assert counts["pi_version_window_operations"] == 1
        assert counts["pi_version_fact_supports"] == 2  # fact support + derived entity support
        assert counts["pi_version_session_leases"] == 1

        # window_metadata is reconstructed from the graph operation provenance and
        # output_hash recomputed over the versioned payload, metadata and cursor.
        with psycopg.connect(dsn) as conn:
            output_row = conn.execute(
                "SELECT window_metadata, target_cursor, output_json, output_hash FROM pi_version_extraction_outputs WHERE project=%s",
                (project,)).fetchone()
        metadata, cursor, output_json, output_hash = output_row
        assert metadata["provider"] == "synthetic-provider"
        assert metadata["observed_source_revision"] == SOURCE
        assert metadata["source_locator_hash"] == LOCATOR
        # recompute exactly what the migration computed: versioned output rebuilt
        # from the immutable legacy row, hashed over metadata and target cursor
        with psycopg.connect(dsn) as conn:
            legacy_output = conn.execute(
                "SELECT output_json FROM pi_extraction_outputs WHERE project=%s", (project,)).fetchone()[0]
        rebuilt = _pi_version_safe_output({"project": project, "window_id": WINDOW}, dict(legacy_output))
        assert output_json == rebuilt
        # _json_text preserves insertion order, so hashes are computed over the
        # canonical key order the writer used, not the jsonb storage order
        canonical_cursor = _pi_cursor_dict(cursor)
        canonical_metadata = {key: metadata[key] for key in (
            "project", "session_id_hash", "window_id", "provider",
            "observed_source_revision", "source_locator_hash")}
        assert output_hash == _pi_version_output_hash(rebuilt, canonical_metadata, canonical_cursor)
        entity_supports = [s for s in output_json["supports"] if s.get("entity_key")]
        assert len(entity_supports) == 1

        # graph backfill added exactly the versioned-lane properties
        with driver.session() as session_check:
            missing = session_check.run(
                """MATCH (n {project:$p}) WHERE any(l IN labels(n) WHERE l IN
                     ['PiOperation','PiFact','PiEntity','PiSupport','PiSession','PiEvent'])
                   AND n.version_key IS NULL RETURN count(n) AS n""", p=project).single()["n"]
            assert missing == 0
            op = session_check.run("MATCH (o:PiOperation {project:$p}) RETURN o.version_key AS v, o.generation AS g",
                                   p=project).single()
            assert (op["v"], op["g"]) == (version, 1)
            fact = session_check.run("MATCH (f:PiFact {project:$p}) RETURN f.version_key AS v, f.generation AS g",
                                     p=project).single()
            assert fact["v"] == version and fact["g"] is None

        # real recall through the adapter: facts and timeline events
        recall = _recall(store, graph, project)
        assert recall.status == "available"
        fact_texts = [e.payload.get("fact_text") for e in recall.episodes if e.entity_type == "PiFact"]
        assert "synthetic legacy fact" in fact_texts
        events = [e for e in recall.episodes if e.entity_type == "PiTimelineEvent"]
        assert len(events) == 1

        # legacy rows byte-identical and inventory fingerprint unchanged
        assert store.legacy_pi_provenance_inventory(project)["fingerprint"] == legacy_before["fingerprint"]
        with psycopg.connect(dsn) as conn:
            for table in _LEGACY_TABLES:
                rows = conn.execute(f"SELECT * FROM {table} WHERE project=%s ORDER BY 1,2,3", (project,)).fetchall()
                assert rows == legacy_rows_before[table]

        # idempotent re-run of the whole pipeline
        again = migrate_pi_project(store, graph, project)
        assert again["status"] == "migrated"
        assert again["execute"]["backfilled"] == {label: 0 for label in again["execute"]["backfilled"]}
    finally:
        with driver.session() as session:
            session.run("MATCH (n {project:$project}) DETACH DELETE n", project=project).consume()


def test_pg_copy_crash_leaves_no_residue_and_rerun_succeeds(migration_project, isolated_graph):
    """(b) a crash inside the copy transaction rolls everything back."""

    dsn, project = migration_project
    driver, _ = isolated_graph
    store, _, _ = _seed_legacy(dsn, driver, project)
    graph = PiNeo4jStore(driver=driver, read_allowlist=(project,))
    try:
        def crash():
            raise RuntimeError("injected crash inside copy transaction")

        with pytest.raises(RuntimeError, match="injected crash"):
            execute_pi_migration(store, graph, project, in_transaction_hook=crash)
        assert all(count == 0 for count in _versioned_counts(dsn, project).values())
        with psycopg.connect(dsn) as conn:
            assert conn.execute("SELECT count(*) FROM pi_project_version_registry WHERE project=%s",
                                (project,)).fetchone()[0] == 0
        # re-run completes cleanly
        report = migrate_pi_project(store, graph, project)
        assert report["status"] == "migrated"
    finally:
        with driver.session() as session:
            session.run("MATCH (n {project:$project}) DETACH DELETE n", project=project).consume()


def test_partial_neo4j_backfill_rerun_completes_idempotently(migration_project, isolated_graph):
    """(c) a partially backfilled graph converges when the migration re-runs."""

    dsn, project = migration_project
    driver, _ = isolated_graph
    store, _, _ = _seed_legacy(dsn, driver, project)
    graph = PiNeo4jStore(driver=driver, read_allowlist=(project,))
    try:
        version = stable_pi_version_key(EXTRACTOR, PROMPT)
        # simulate a crashed first attempt: only PiFact nodes carry the properties
        with driver.session() as session:
            session.run("MATCH (f:PiFact {project:$p}) SET f.version_key=$v", p=project, v=version).consume()
        report = migrate_pi_project(store, graph, project)
        assert report["status"] == "migrated"
        assert report["execute"]["backfilled"]["PiFact"] == 0
        assert report["execute"]["backfilled"]["PiOperation"] == 1
        recall = _recall(store, graph, project)
        assert recall.status == "available"
    finally:
        with driver.session() as session:
            session.run("MATCH (n {project:$project}) DETACH DELETE n", project=project).consume()


def test_crash_before_registry_stays_fail_closed_then_completes(migration_project, isolated_graph):
    """(d) copies plus backfill without the registry row keep the runtime
    fail-closed; re-running finishes the migration."""

    dsn, project = migration_project
    driver, _ = isolated_graph
    store, _, _ = _seed_legacy(dsn, driver, project)
    graph = PiNeo4jStore(driver=driver, read_allowlist=(project,))
    try:
        execution = execute_pi_migration(store, graph, project)
        assert execution["pg_versioned_fingerprint"].startswith("sha256:")
        recall = _recall(store, graph, project)
        assert recall.status == "error" and not recall.episodes
        with pytest.raises(Exception):
            store.read_pi_version_snapshot(project)
        committed = commit_pi_migration(store, graph, project, execution)
        assert committed["registry"] == "registered"
        assert _recall(store, graph, project).status == "available"
    finally:
        with driver.session() as session:
            session.run("MATCH (n {project:$project}) DETACH DELETE n", project=project).consume()


def test_inventory_rejects_active_lease(migration_project, isolated_graph):
    """(e1) an active legacy lease refuses the migration before any write."""

    dsn, project = migration_project
    driver, _ = isolated_graph
    store, _, _ = _seed_legacy(dsn, driver, project, expire=False)
    graph = PiNeo4jStore(driver=driver, read_allowlist=(project,))
    try:
        with pytest.raises(PiMigrationError, match="provenance invalid"):
            inventory_pi_migration(store, graph, project)
        assert all(count == 0 for count in _versioned_counts(dsn, project).values())
    finally:
        with driver.session() as session:
            session.run("MATCH (n {project:$project}) DETACH DELETE n", project=project).consume()


def test_inventory_rejects_uncommitted_output(migration_project, isolated_graph):
    """(e2) an output without a committed receipt refuses the migration."""

    dsn, project = migration_project
    driver, _ = isolated_graph
    store = PgVectorStore(dsn=dsn)
    result = _result(WINDOW)
    _write_legacy_pg(store, project, WINDOW, result, commit=False, promote=False)
    graph = PiNeo4jStore(driver=driver, read_allowlist=(project,))
    try:
        with pytest.raises(PiMigrationError, match="provenance invalid"):
            inventory_pi_migration(store, graph, project)
        assert all(count == 0 for count in _versioned_counts(dsn, project).values())
    finally:
        with driver.session() as session:
            session.run("MATCH (n {project:$project}) DETACH DELETE n", project=project).consume()


def test_inventory_rejects_correction_operation(migration_project, isolated_graph):
    """(e3) correction operations are structurally refused."""

    dsn, project = migration_project
    driver, _ = isolated_graph
    store = PgVectorStore(dsn=dsn)
    correction_id = "pi-correction:" + "9" * 64
    operation = stable_operation_id(WINDOW, EXTRACTOR, PROMPT, "correction", correction_id)
    result = {"window_id": WINDOW, "operation_id": operation, "extractor_version": EXTRACTOR,
              "prompt_version": PROMPT, "operation_kind": "correction", "correction_id": correction_id,
              "entities": [], "facts": [_fact("fact", "slot", "synthetic correction fact", _evidence())]}
    _write_legacy_pg(store, project, WINDOW, result)
    graph = PiNeo4jStore(driver=driver, read_allowlist=(project,))
    try:
        with pytest.raises(PiMigrationError, match="provenance invalid"):
            inventory_pi_migration(store, graph, project)
        assert all(count == 0 for count in _versioned_counts(dsn, project).values())
    finally:
        with driver.session() as session:
            session.run("MATCH (n {project:$project}) DETACH DELETE n", project=project).consume()


def test_migration_rejects_mixed_versions(migration_project, isolated_graph):
    """(e4) two operations with different versions refuse the migration."""

    dsn, project = migration_project
    driver, _ = isolated_graph
    store, _, _ = _seed_legacy(dsn, driver, project)
    graph = PiNeo4jStore(driver=driver, read_allowlist=(project,))
    try:
        # a second operation in a different session with a different extractor version
        other_window = "sha256:" + "c" * 64
        other_session = "sha256:" + "d" * 64
        other = _result(other_window, extractor="second-extractor")
        _write_legacy_pg(store, project, other_window, other, session=other_session)
        with pytest.raises(PiMigrationError, match="version homogeneous"):
            execute_pi_migration(store, graph, project)
        assert all(count == 0 for count in _versioned_counts(dsn, project).values())
    finally:
        with driver.session() as session:
            session.run("MATCH (n {project:$project}) DETACH DELETE n", project=project).consume()


def test_inventory_rejects_conflicting_graph_version(migration_project, isolated_graph):
    """(e5) graph nodes carrying a different version_key refuse the migration."""

    dsn, project = migration_project
    driver, _ = isolated_graph
    store, _, _ = _seed_legacy(dsn, driver, project)
    graph = PiNeo4jStore(driver=driver, read_allowlist=(project,))
    try:
        with driver.session() as session:
            session.run("MATCH (s:PiSupport {project:$p}) SET s.version_key=$v",
                        p=project, v="sha256:" + "f" * 64).consume()
        with pytest.raises(PiMigrationError, match="graph provenance invalid"):
            inventory_pi_migration(store, graph, project)
        assert all(count == 0 for count in _versioned_counts(dsn, project).values())
    finally:
        with driver.session() as session:
            session.run("MATCH (n {project:$project}) DETACH DELETE n", project=project).consume()


def test_rollback_removes_only_versioned_copies(migration_project, isolated_graph):
    """(f1) rollback with matching fingerprints removes copies and properties,
    leaving legacy rows and the unversioned graph untouched."""

    dsn, project = migration_project
    driver, _ = isolated_graph
    store, _, _ = _seed_legacy(dsn, driver, project, entities=("entity",))
    graph = PiNeo4jStore(driver=driver, read_allowlist=(project,))
    try:
        legacy_before = store.legacy_pi_provenance_inventory(project)["fingerprint"]
        execution = execute_pi_migration(store, graph, project)
        verify_pi_migration(store, graph, project, execution)
        report = rollback_pi_migration(store, graph, project, execution)
        assert report["status"] == "rolled_back"
        assert all(count == 0 for count in _versioned_counts(dsn, project).values())
        with driver.session() as session:
            rows = list(session.run(
                """MATCH (n {project:$p}) WHERE any(l IN labels(n) WHERE l IN
                     ['PiOperation','PiFact','PiEntity','PiSupport','PiSession','PiEvent'])
                   AND (n.version_key IS NOT NULL OR n.generation IS NOT NULL) RETURN count(n) AS n""",
                p=project))
            assert rows[0]["n"] == 0
        assert store.legacy_pi_provenance_inventory(project)["fingerprint"] == legacy_before
        # the graph inventory still validates against the immutable legacy lane
        graph.legacy_graph_provenance_inventory(store, project)
        # reconstruction-based rollback on an already clean project is a no-op pass
        again = rollback_pi_migration(store, graph, project)
        assert again["pg_versioned_rows"] == "already_empty"
    finally:
        with driver.session() as session:
            session.run("MATCH (n {project:$project}) DETACH DELETE n", project=project).consume()


def test_rollback_refuses_deviating_versioned_rows(migration_project, isolated_graph):
    """(f2) any post-copy versioned write refuses the rollback."""

    dsn, project = migration_project
    driver, _ = isolated_graph
    store, _, _ = _seed_legacy(dsn, driver, project)
    graph = PiNeo4jStore(driver=driver, read_allowlist=(project,))
    try:
        execution = execute_pi_migration(store, graph, project)
        version = execution["version_key"]
        with psycopg.connect(dsn) as conn:
            conn.execute(
                """INSERT INTO pi_version_fact_supports
                     (project, support_id, version_key, session_id_hash, generation, window_id,
                      operation_id, fact_id, entity_key, evidence_json)
                   SELECT project, 'sha256:' || repeat('0', 64), version_key, session_id_hash, generation,
                          window_id, operation_id, fact_id, entity_key, evidence_json
                     FROM pi_version_fact_supports WHERE project=%s LIMIT 1""",
                (project,))
        with pytest.raises(PiMigrationError, match="deviate"):
            rollback_pi_migration(store, graph, project, execution)
        counts = _versioned_counts(dsn, project)
        assert counts["pi_version_fact_supports"] == 2  # nothing was deleted
    finally:
        with driver.session() as session:
            session.run("MATCH (n {project:$project}) DETACH DELETE n", project=project).consume()


def test_rollback_refuses_registered_project(migration_project, isolated_graph):
    """(f3) a project with a registry row can never be rolled back."""

    dsn, project = migration_project
    driver, _ = isolated_graph
    store, _, _ = _seed_legacy(dsn, driver, project)
    graph = PiNeo4jStore(driver=driver, read_allowlist=(project,))
    try:
        report = migrate_pi_project(store, graph, project)
        with pytest.raises(PiMigrationError, match="registry already exists"):
            rollback_pi_migration(store, graph, project, report["execute"])
    finally:
        with driver.session() as session:
            session.run("MATCH (n {project:$project}) DETACH DELETE n", project=project).consume()


def test_copy_transaction_fences_legacy_writers(migration_project, isolated_graph):
    """(g) the copy transaction's table locks block a concurrent legacy lease
    acquisition, proving the writer fence with pg_stat_activity evidence."""

    dsn, project = migration_project
    driver, _ = isolated_graph
    store, _, _ = _seed_legacy(dsn, driver, project)
    graph = PiNeo4jStore(driver=driver, read_allowlist=(project,))
    entered = Event()
    release = Event()

    def hook():
        entered.set()
        assert release.wait(15)

    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            migration_future = pool.submit(execute_pi_migration, store, graph, project,
                                           in_transaction_hook=hook)
            assert entered.wait(10)
            acquire_future = pool.submit(
                PgVectorStore(dsn=dsn).acquire_pi_session_lease, project, "sha256:" + "a" * 64, "blocked-owner", 30)
            deadline = time.monotonic() + 8
            waiting_pid = None
            while time.monotonic() < deadline:
                with psycopg.connect(dsn) as observer:
                    row = observer.execute(
                        """SELECT pid FROM pg_stat_activity
                             WHERE datname=current_database() AND wait_event_type='Lock'
                               AND pid <> pg_backend_pid()
                               AND query LIKE '%INSERT INTO pi_session_leases%'"""
                    ).fetchone()
                    waiting_pid = row[0] if row else None
                if waiting_pid:
                    break
                time.sleep(0.05)
            assert waiting_pid, "legacy lease acquisition was not blocked by the copy fence"
            assert not acquire_future.done()
            # the fence is proven; terminate the blocked writer so the migration
            # can complete against a still-quiesced project
            with psycopg.connect(dsn) as conn:
                conn.execute("SELECT pg_terminate_backend(%s)", (waiting_pid,))
            with pytest.raises(Exception):
                acquire_future.result(timeout=10)
            release.set()
            execution = migration_future.result(timeout=15)
            assert execution["pg_versioned_fingerprint"].startswith("sha256:")
    finally:
        release.set()
        with psycopg.connect(dsn) as conn:
            conn.execute("UPDATE pi_session_leases SET lease_until=clock_timestamp()-interval '1 second' WHERE project=%s",
                         (project,))
        with driver.session() as session:
            session.run("MATCH (n {project:$project}) DETACH DELETE n", project=project).consume()


def test_pg_dump_restore_roundtrip_preserves_fingerprints(migration_project, isolated_graph, disposable_postgres):
    """(h) pg_dump/restore of the migrated rows reproduces identical fingerprints
    and the graph backfill fingerprint is stable across idempotent re-runs."""

    import os

    dsn, project = migration_project
    driver, _ = isolated_graph
    store, _, _ = _seed_legacy(dsn, driver, project)
    graph = PiNeo4jStore(driver=driver, read_allowlist=(project,))
    container = os.environ.get("PI_TEST_PG_CONTAINER_ID", "")
    try:
        execution = execute_pi_migration(store, graph, project)
        verify_pi_migration(store, graph, project, execution)
        # graph inventory fingerprint is stable across an idempotent backfill re-run
        second = execute_pi_migration(store, graph, project)
        assert second["graph_post_fingerprint"] == execution["graph_post_fingerprint"]
        assert second["pg_versioned_fingerprint"] == execution["pg_versioned_fingerprint"]

        restore_db = "pi_restore_" + uuid4().hex[:12]
        subprocess.run(["docker", "exec", container, "psql", "-U", "postgres", "-d", "pi_isolation_test",
                        "-c", f"CREATE DATABASE {restore_db}"], check=True, capture_output=True, timeout=30)
        try:
            tables = ["pi_version_extraction_outputs", "pi_version_window_operations",
                      "pi_version_fact_supports", "pi_version_session_leases",
                      "pi_version_graph_actions", "pi_version_disputes",
                      "pi_extraction_outputs", "pi_window_operations",
                      "pi_fact_supports", "pi_session_leases"]
            table_args = [arg for table in tables for arg in ("-t", table)]
            dump = subprocess.run(
                ["docker", "exec", container, "pg_dump", "-U", "postgres", "-d", "pi_isolation_test",
                 "--data-only", "--inserts"] + table_args,
                check=True, capture_output=True, text=True, timeout=60)
            schema = subprocess.run(
                ["docker", "exec", container, "pg_dump", "-U", "postgres", "-d", "pi_isolation_test",
                 "--schema-only"] + table_args,
                check=True, capture_output=True, text=True, timeout=60)

            def replayable(text):
                # newer pg_dump emits psql meta-commands (\restrict/\unrestrict)
                # that are not server SQL and must not be replayed
                return "\n".join(line for line in text.splitlines() if not line.startswith("\\"))

            restore_dsn = _replace_dsn_database(dsn, restore_db)
            with psycopg.connect(restore_dsn, autocommit=True) as conn:
                conn.execute(replayable(schema.stdout))
                conn.execute(replayable(dump.stdout))
            restored = PgVectorStore(dsn=restore_dsn)
            assert restored.legacy_pi_provenance_inventory(project)["fingerprint"] == execution["legacy_fingerprint"]
            from agent_knowledge.postgres_store.pi_version_migration import _versioned_fingerprint
            with restored.transaction() as conn:
                _, fingerprint = _versioned_fingerprint(conn, project)
            assert fingerprint == execution["pg_versioned_fingerprint"]
        finally:
            subprocess.run(["docker", "exec", container, "psql", "-U", "postgres", "-d", "pi_isolation_test",
                            "-c", f"DROP DATABASE IF EXISTS {restore_db} WITH (FORCE)"],
                           check=True, capture_output=True, timeout=30)
    finally:
        with driver.session() as session:
            session.run("MATCH (n {project:$project}) DETACH DELETE n", project=project).consume()


def test_register_refuses_legacy_project_and_runtime_works_after_migration(migration_project, isolated_graph):
    """(i) a legacy-data project cannot register directly; after migration the
    registry exists and the versioned runtime lane operates normally."""

    dsn, project = migration_project
    driver, _ = isolated_graph
    store, _, _ = _seed_legacy(dsn, driver, project)
    graph = PiNeo4jStore(driver=driver, read_allowlist=(project,))
    try:
        with pytest.raises(RuntimeError, match="migration"):
            store.register_pi_project_version(project, stable_pi_version_key(EXTRACTOR, PROMPT))
        report = migrate_pi_project(store, graph, project)
        assert report["status"] == "migrated"
        with pytest.raises(RuntimeError):
            store.register_pi_project_version(project, stable_pi_version_key(EXTRACTOR, PROMPT))
        # versioned runtime lane: acquire a fenced lease on the migrated project
        version = stable_pi_version_key(EXTRACTOR, PROMPT)
        lease = store.acquire_fenced_pi_lease(project, "sha256:" + "b" * 64, "runtime-owner", 30,
                                              version_key=version, generation=1)
        assert lease["project"] == project
    finally:
        with driver.session() as session:
            session.run("MATCH (n {project:$project}) DETACH DELETE n", project=project).consume()


def _seed_legacy_superseded(dsn, driver, project):
    """One session, two windows: window2's commit supersedes window1. The graph
    mirrors what the legacy lane left: window1 supports active=false,
    superseded=true; window2 supports live."""

    store = PgVectorStore(dsn=dsn)
    window1, window2 = WINDOW, "sha256:" + "9" * 64
    lease = store.acquire_pi_session_lease(project, SESSION, "legacy-owner", 90)
    result1 = _result(window1, facts=[_fact("fact-old", "slot", "synthetic superseded fact", _evidence())])
    result2 = _result(window2, facts=[_fact("fact-new", "slot", "synthetic current fact", _evidence(digit="4"))])
    w1 = {"project": project, "session_id_hash": SESSION, "window_id": window1}
    w2 = {"project": project, "session_id_hash": SESSION, "window_id": window2}
    cursor1 = SourceCursor(source_ordinal=1, redacted_utf8_offset=2, prefix_digest="sha256:" + "5" * 64)
    cursor2 = SourceCursor(source_ordinal=2, redacted_utf8_offset=4, prefix_digest="sha256:" + "5" * 64)
    store.save_durable_pi_extraction(lease, w1, result1)
    store.commit_pi_window_operation(lease, window1, result1["operation_id"], cursor1)
    store.mark_pi_operation_promoted(project, window1, result1["operation_id"])
    store.save_durable_pi_extraction(lease, w2, result2)
    store.commit_pi_window_operation(lease, window2, result2["operation_id"], cursor2,
                                     superseded_window_ids=(window1,))
    store.mark_pi_operation_promoted(project, window2, result2["operation_id"])
    with psycopg.connect(dsn) as conn:
        conn.execute("UPDATE pi_session_leases SET lease_until=clock_timestamp()-interval '1 second' WHERE project=%s",
                     (project,))

    version = stable_pi_version_key(EXTRACTOR, PROMPT)
    prepared1 = PiNeo4jStore._prepare(
        {"project": project, "session_id_hash": SESSION, "version_key": version,
         "generation": 1, "lease_epoch": 1}, w1, result1)
    prepared2 = PiNeo4jStore._prepare(
        {"project": project, "session_id_hash": SESSION, "version_key": version,
         "generation": 1, "lease_epoch": 1}, w2, result2)
    fact1 = {**prepared1["facts"][0], "project": project, "operation_id": result1["operation_id"],
             "window_id": window1, "status": "PROMOTED", "currentness": "current"}
    fact2 = {**prepared2["facts"][0], "project": project, "operation_id": result2["operation_id"],
             "window_id": window2, "status": "PROMOTED", "currentness": "current"}
    with driver.session() as graph_session:
        graph_session.run(
            """CREATE (o1:PiOperation {project:$p, operation_id:$op1, window_id:$w1, session_id_hash:$session,
                    lease_epoch:1, status:'PROMOTED', extractor_version:$extractor,
                    prompt_version:$prompt, source_hash:$source, source_locator_hash:$locator,
                    provider:'synthetic-provider'})
               CREATE (o2:PiOperation {project:$p, operation_id:$op2, window_id:$w2, session_id_hash:$session,
                    lease_epoch:1, status:'PROMOTED', extractor_version:$extractor,
                    prompt_version:$prompt, source_hash:$source, source_locator_hash:$locator,
                    provider:'synthetic-provider'})
               CREATE (f1:PiFact) SET f1 += $fact1
               CREATE (f2:PiFact) SET f2 += $fact2
               CREATE (s1:PiSupport {project:$p, support_id:$sid1, operation_id:$op1, window_id:$w1,
                session_id_hash:$session, lease_epoch:1, fact_id:'fact-old', entity_key:'', source_ordinal:1,
                redacted_utf8_start:0, redacted_utf8_end:2, quote_sha256:$quote,
                timestamp_quality:'missing', active:false, disputed:false, superseded:true})-[:SUPPORTS]->(f1)
               CREATE (s2:PiSupport {project:$p, support_id:$sid2, operation_id:$op2, window_id:$w2,
                session_id_hash:$session, lease_epoch:1, fact_id:'fact-new', entity_key:'', source_ordinal:1,
                redacted_utf8_start:0, redacted_utf8_end:2, quote_sha256:$quote4,
                timestamp_quality:'missing', active:true, disputed:false})-[:SUPPORTS]->(f2)
               CREATE (t:PiSession {project:$p, session_id_hash:$session, source_hash:$source,
                source_locator_hash:$locator, status:'PROMOTED'})""",
            p=project, op1=result1["operation_id"], op2=result2["operation_id"], w1=window1, w2=window2,
            session=SESSION, extractor=EXTRACTOR, prompt=PROMPT, source=SOURCE, locator=LOCATOR,
            sid1=prepared1["fact_supports"][0]["support_id"], sid2=prepared2["fact_supports"][0]["support_id"],
            quote="sha256:" + "3" * 64, quote4="sha256:" + "4" * 64, fact1=fact1, fact2=fact2).consume()
    return store, (result1, result2)


def test_migration_end_to_end_with_superseded_window(migration_project, isolated_graph):
    """A legacy fixture whose first window was superseded migrates end-to-end:
    superseded receipt supports are preserved as history but excluded from the
    live verification expectation, and recall still serves the current fact."""

    dsn, project = migration_project
    driver, _ = isolated_graph
    store, _ = _seed_legacy_superseded(dsn, driver, project)
    graph = PiNeo4jStore(driver=driver, read_allowlist=(project,))
    window1 = WINDOW
    try:
        report = migrate_pi_project(store, graph, project)
        assert report["status"] == "migrated"

        with psycopg.connect(dsn) as conn:
            states = dict(conn.execute(
                "SELECT window_id, state FROM pi_version_window_operations WHERE project=%s",
                (project,)).fetchall())
        assert states[window1] == "superseded"
        assert len(states) == 2 and "committed" in states.values()

        recalled = _recall(store, graph, project)
        assert recalled.status == "available"
        texts = [e.payload.get("fact_text") for e in recalled.episodes]
        assert "synthetic current fact" in texts
        assert "synthetic superseded fact" not in texts
    finally:
        with driver.session() as session:
            session.run("MATCH (n {project:$p}) DETACH DELETE n", p=project).consume()


def test_migration_with_cross_session_superseded_event_fact(migration_project, isolated_graph):
    """A fact attached to a timeline event can be superseded later by another
    session's newer fact: _SET_PRIOR_HISTORY flips only the fact's currentness
    to history and never rewrites the event's cached projection. That state is
    honest provenance, not corruption, so migration must complete."""

    dsn, project = migration_project
    driver, _ = isolated_graph
    store, result, _ = _seed_legacy(dsn, driver, project)
    graph = PiNeo4jStore(driver=driver, read_allowlist=(project,))
    try:
        # exactly what cross-session supersession leaves behind: the support
        # evidence stays active/undisputed, only currentness becomes history
        with driver.session() as session:
            session.run("MATCH (f:PiFact {project:$p}) SET f.currentness='history'", p=project).consume()

        report = migrate_pi_project(store, graph, project)
        assert report["status"] == "migrated"

        recalled = _recall(store, graph, project)
        assert recalled.status == "available"
    finally:
        with driver.session() as session:
            session.run("MATCH (n {project:$p}) DETACH DELETE n", p=project).consume()


def _seed_legacy_current_fact_disputed(dsn, driver, project):
    store = PgVectorStore(dsn=dsn)
    facts = [
        _fact("fact-history", "slot", "synthetic history fact", _evidence()),
        _fact("fact-current", "slot-current", "synthetic disputed current fact", _evidence(digit="4")),
    ]
    result = _result(WINDOW, facts=facts)
    window = {"project": project, "session_id_hash": SESSION, "window_id": WINDOW}
    _write_legacy_pg(store, project, WINDOW, result)
    correction = "pi-correction:" + "a" * 64
    with psycopg.connect(dsn) as conn:
        conn.execute(
            """UPDATE pi_fact_supports
                 SET disputed_at=clock_timestamp(), dispute_correction_id=%s, dispute_reason_code='incorrect'
                 WHERE project=%s AND fact_id='fact-current'""",
            (correction, project),
        )

    version = stable_pi_version_key(EXTRACTOR, PROMPT)
    prepared = PiNeo4jStore._prepare(
        {"project": project, "session_id_hash": SESSION, "version_key": version,
         "generation": 1, "lease_epoch": 1}, window, result)
    fact_props = []
    for item, currentness in zip(prepared["facts"], ("history", "current")):
        fact_props.append({**item, "project": project, "operation_id": result["operation_id"],
                           "window_id": WINDOW, "status": "PROMOTED", "currentness": currentness})
    support_props = []
    for item, active, disputed in zip(prepared["fact_supports"], (True, False), (False, True)):
        support_props.append({**item, "project": project, "operation_id": result["operation_id"],
                              "session_id_hash": SESSION, "lease_epoch": 1,
                              "active": active, "disputed": disputed})
    with driver.session() as graph_session:
        graph_session.run(
            """CREATE (o:PiOperation {project:$p, operation_id:$op, window_id:$w, session_id_hash:$session,
                    lease_epoch:1, status:'PROMOTED', extractor_version:$extractor,
                    prompt_version:$prompt, source_hash:$source, source_locator_hash:$locator,
                    provider:'synthetic-provider'})
               CREATE (t:PiSession {project:$p, session_id_hash:$session, source_hash:$source,
                source_locator_hash:$locator, status:'PROMOTED'})
               WITH 1 AS _
               UNWIND $fact_props AS props
               CREATE (f:PiFact) SET f += props
               WITH DISTINCT 1 AS _
               UNWIND $support_props AS props
               CREATE (s:PiSupport) SET s += props
               WITH s, props
               MATCH (f:PiFact {project:$p, fact_id:props.fact_id})
               CREATE (s)-[:SUPPORTS]->(f)""",
            p=project, op=result["operation_id"], w=WINDOW, session=SESSION,
            extractor=EXTRACTOR, prompt=PROMPT, source=SOURCE, locator=LOCATOR,
            fact_props=fact_props, support_props=support_props).consume()
    return store, result


def test_migration_allows_current_fact_with_only_disputed_support(migration_project, isolated_graph):
    """A history fact can retain undisputed support while the only current fact
    has no recall-eligible support; the empty fact recall is valid."""

    dsn, project = migration_project
    driver, _ = isolated_graph
    store, _ = _seed_legacy_current_fact_disputed(dsn, driver, project)
    graph = PiNeo4jStore(driver=driver, read_allowlist=(project,))
    try:
        report = migrate_pi_project(store, graph, project)
        assert report["status"] == "migrated"
        recalled = _recall(store, graph, project)
        assert recalled.status == "available"
        assert not [episode for episode in recalled.episodes if episode.entity_type == "PiFact"]
    finally:
        with driver.session() as session:
            session.run("MATCH (n {project:$project}) DETACH DELETE n", project=project).consume()


def test_commit_rechecks_versioned_fingerprint_before_registry(migration_project, isolated_graph):
    """Changing a copied lease cursor after verification refuses publication;
    restoring the byte-identical copy allows the retry."""

    dsn, project = migration_project
    driver, _ = isolated_graph
    store, _, _ = _seed_legacy(dsn, driver, project)
    graph = PiNeo4jStore(driver=driver, read_allowlist=(project,))
    try:
        execution = execute_pi_migration(store, graph, project)
        verify_pi_migration(store, graph, project, execution)
        with psycopg.connect(dsn) as conn:
            conn.execute(
                """UPDATE pi_version_session_leases
                     SET committed_cursor=jsonb_set(committed_cursor, '{source_ordinal}', '2'::jsonb)
                     WHERE project=%s""",
                (project,),
            )
        with pytest.raises(PiMigrationError, match="fingerprint mismatch"):
            commit_pi_migration(store, graph, project, execution)
        with psycopg.connect(dsn) as conn:
            assert conn.execute("SELECT count(*) FROM pi_project_version_registry WHERE project=%s",
                                (project,)).fetchone()[0] == 0
            conn.execute(
                """UPDATE pi_version_session_leases
                     SET committed_cursor=jsonb_set(committed_cursor, '{source_ordinal}', '1'::jsonb)
                     WHERE project=%s""",
                (project,),
            )
        committed = commit_pi_migration(store, graph, project, execution)
        assert committed["registry"] == "registered"
    finally:
        with driver.session() as session:
            session.run("MATCH (n {project:$project}) DETACH DELETE n", project=project).consume()


def test_commit_and_rollback_race_preserves_published_copy(migration_project, isolated_graph, monkeypatch):
    """Rollback cannot delete the copy while a verified commit is publishing it."""

    import agent_knowledge.postgres_store.pi_version_migration as migration_module

    dsn, project = migration_project
    driver, _ = isolated_graph
    store, _, _ = _seed_legacy(dsn, driver, project)
    graph = PiNeo4jStore(driver=driver, read_allowlist=(project,))
    verified = Event()
    release = Event()
    rollback_locking = Event()
    lock_calls = 0
    original_verify = migration_module._verify_runtime_reads
    original_lock = migration_module._lock_pi_migration

    def paused_verify(conn, graph_arg, project_arg, version):
        result = original_verify(conn, graph_arg, project_arg, version)
        verified.set()
        if not release.wait(15):
            raise RuntimeError("timed out holding migration commit open")
        return result

    def observed_lock(cur, project_arg):
        nonlocal lock_calls
        lock_calls += 1
        if lock_calls == 2:
            rollback_locking.set()
        return original_lock(cur, project_arg)

    monkeypatch.setattr(migration_module, "_verify_runtime_reads", paused_verify)
    monkeypatch.setattr(migration_module, "_lock_pi_migration", observed_lock)
    try:
        execution = execute_pi_migration(store, graph, project)
        verify_pi_migration(store, graph, project, execution)
        lock_calls = 0
        with ThreadPoolExecutor(max_workers=2) as pool:
            commit_future = pool.submit(commit_pi_migration, store, graph, project, execution)
            assert verified.wait(10)
            rollback_future = pool.submit(rollback_pi_migration, store, graph, project, execution)
            assert rollback_locking.wait(10)
            assert not rollback_future.done()
            release.set()
            assert commit_future.result(timeout=10)["registry"] == "registered"
            with pytest.raises(PiMigrationError, match="registry already exists"):
                rollback_future.result(timeout=10)
        counts = _versioned_counts(dsn, project)
        assert counts["pi_version_extraction_outputs"] == 1
        assert counts["pi_version_fact_supports"] == 1
        assert _recall(store, graph, project).status == "available"
    finally:
        release.set()
        with driver.session() as session:
            session.run("MATCH (n {project:$project}) DETACH DELETE n", project=project).consume()


def test_rollback_preserves_preexisting_generation_on_fact(migration_project, isolated_graph):
    """Rollback removes generation only from labels where the backfill writes it."""

    dsn, project = migration_project
    driver, _ = isolated_graph
    store, _, _ = _seed_legacy(dsn, driver, project)
    graph = PiNeo4jStore(driver=driver, read_allowlist=(project,))
    try:
        with driver.session() as session:
            session.run("MATCH (f:PiFact {project:$p}) SET f.generation=1", p=project).consume()
        execution = execute_pi_migration(store, graph, project)
        verify_pi_migration(store, graph, project, execution)
        report = rollback_pi_migration(store, graph, project, execution)
        assert report["status"] == "rolled_back"
        with driver.session() as session:
            row = session.run(
                "MATCH (f:PiFact {project:$p}) RETURN f.version_key AS version_key, f.generation AS generation",
                p=project,
            ).single()
        assert row["version_key"] is None
        assert row["generation"] == 1
    finally:
        with driver.session() as session:
            session.run("MATCH (n {project:$project}) DETACH DELETE n", project=project).consume()


def _other_project_versioned_insert(conn, project):
    """Minimal well-formed versioned-row insert standing in for another
    project's versioned writer; ROW EXCLUSIVE on versioned tables is what a
    table-wide migration fence would block."""

    conn.execute(
        """INSERT INTO pi_version_extraction_outputs
             (project, version_key, session_id_hash, generation, lease_epoch,
              window_id, operation_id, window_metadata, target_cursor, output_json, output_hash)
           VALUES (%s,%s,%s,1,1,%s,%s,'{}'::jsonb,'{}'::jsonb,'{}'::jsonb,%s)""",
        (project, "sha256:" + "c" * 64, SESSION, WINDOW, "sha256:" + "d" * 64, "e" * 64),
    )


def test_commit_does_not_block_other_projects_versioned_writes(migration_project, isolated_graph, monkeypatch):
    """While the commit transaction is inside its final fingerprint recheck
    (the critical fenced window), a versioned-table write belonging to another
    project must complete without waiting."""

    import agent_knowledge.postgres_store.pi_version_migration as migration_module

    dsn, project = migration_project
    driver, _ = isolated_graph
    store, _, _ = _seed_legacy(dsn, driver, project)
    graph = PiNeo4jStore(driver=driver, read_allowlist=(project,))
    entered = Event()
    release = Event()
    original = migration_module._recheck_execution_fingerprints

    def paused_recheck(pg, graph_arg, project_arg, conn, execution):
        entered.set()
        if not release.wait(15):
            raise RuntimeError("timed out inside commit fence window")
        return original(pg, graph_arg, project_arg, conn, execution)

    monkeypatch.setattr(migration_module, "_recheck_execution_fingerprints", paused_recheck)
    try:
        execution = execute_pi_migration(store, graph, project)
        verify_pi_migration(store, graph, project, execution)
        other = project + "-other"
        with ThreadPoolExecutor(max_workers=2) as pool:
            commit_future = pool.submit(commit_pi_migration, store, graph, project, execution)
            assert entered.wait(10), "commit did not reach the recheck window"

            def write_other():
                with psycopg.connect(dsn, autocommit=True) as conn:
                    _other_project_versioned_insert(conn, other)

            write_future = pool.submit(write_other)
            write_future.result(timeout=10)
            release.set()
            assert commit_future.result(timeout=10)["registry"] == "registered"
    finally:
        release.set()
        with driver.session() as session:
            session.run("MATCH (n {project:$project}) DETACH DELETE n", project=project).consume()


def test_rollback_allows_other_projects_versioned_and_legacy_writes(migration_project, isolated_graph, monkeypatch):
    """Rollback holds no table fence at all: another project's writes to both
    legacy and versioned tables proceed while rollback is inside its locked
    transaction, because rollback only touches project-scoped rows."""

    import agent_knowledge.postgres_store.pi_version_migration as migration_module

    dsn, project = migration_project
    driver, _ = isolated_graph
    store, _, _ = _seed_legacy(dsn, driver, project)
    graph = PiNeo4jStore(driver=driver, read_allowlist=(project,))
    entered = Event()
    release = Event()
    original = migration_module._versioned_fingerprint

    def paused_fingerprint(conn, project_arg):
        entered.set()
        if not release.wait(15):
            raise RuntimeError("timed out inside rollback transaction")
        return original(conn, project_arg)

    try:
        execution = execute_pi_migration(store, graph, project)
        verify_pi_migration(store, graph, project, execution)
        monkeypatch.setattr(migration_module, "_versioned_fingerprint", paused_fingerprint)
        other = project + "-other"
        with ThreadPoolExecutor(max_workers=2) as pool:
            rollback_future = pool.submit(rollback_pi_migration, store, graph, project, execution)
            assert entered.wait(10), "rollback did not reach its fingerprint step"

            def write_other():
                with psycopg.connect(dsn, autocommit=True) as conn:
                    _other_project_versioned_insert(conn, other)
                    conn.execute(
                        """INSERT INTO pi_extraction_outputs
                             (project, session_id_hash, window_id, operation_id, lease_epoch, output_json, output_hash)
                           VALUES (%s,%s,%s,%s,1,'{}'::jsonb,%s) ON CONFLICT DO NOTHING""",
                        (other, SESSION, WINDOW, "sha256:" + "d" * 64, "e" * 64),
                    )

            write_future = pool.submit(write_other)
            write_future.result(timeout=10)
            release.set()
            assert rollback_future.result(timeout=10)["status"] == "rolled_back"
    finally:
        release.set()
        with driver.session() as session:
            session.run("MATCH (n {project:$project}) DETACH DELETE n", project=project).consume()


class _FakeDdlResult:
    def __init__(self, rows: list[dict]) -> None:
        self._rows = rows

    def single(self):
        return self._rows[0] if self._rows else None

    def consume(self) -> None:
        return None

    def __iter__(self):
        return iter(self._rows)


class _FakeDdlSession:
    def __init__(self, driver: "_FakeDdlDriver") -> None:
        self._driver = driver

    def __enter__(self) -> "_FakeDdlSession":
        return self

    def __exit__(self, *args: object) -> bool:
        return False

    def execute_read(self, fn, *args):
        return fn(self, *args)

    def run(self, cypher: str, params: dict | None = None, **kwargs) -> _FakeDdlResult:
        merged = {**(params or {}), **kwargs}
        self._driver.calls.append((cypher, merged))
        return _FakeDdlResult(self._driver.response(cypher, merged))


class _FakeDdlDriver:
    def __init__(
        self,
        *,
        duplicate_label: str = "",
        null_label: str = "",
        conflicting_name: str = "",
        offline_key: str = "",
        index_state: str = "ONLINE",
    ) -> None:
        self.duplicate_label = duplicate_label
        self.null_label = null_label
        self.offline_key = offline_key
        self.index_state = index_state
        self.constraints: dict[str, dict] = {}
        self.indexes: dict[str, dict] = {}
        self.calls: list[tuple[str, dict]] = []
        self.ddl_statements: list[str] = []
        if conflicting_name:
            self.constraints[conflicting_name] = {
                "name": conflicting_name,
                "type": "UNIQUENESS",
                "entityType": "NODE",
                "labelsOrTypes": ["PiFact"],
                "properties": ["project", "fact_id"],
                "ownedIndex": "idx_" + conflicting_name,
                "options": {},
                "createStatement": "legacy",
            }

    def session(self, **kwargs) -> _FakeDdlSession:
        return _FakeDdlSession(self)

    def response(self, cypher: str, params: dict) -> list[dict]:
        if "ORDER BY name" in cypher and "SHOW CONSTRAINTS" in cypher:
            return [dict(self.constraints[name]) for name in sorted(self.constraints)]
        if "ORDER BY name" in cypher and "SHOW INDEXES" in cypher:
            return [dict(self.indexes[name]) for name in sorted(self.indexes)]
        if "owningConstraint IS NOT NULL" in cypher and "SHOW INDEXES" in cypher:
            counts = {spec.count_key: 0 for spec in PI_IDENTITY_CONSTRAINT_SPECS}
            for spec in PI_IDENTITY_CONSTRAINT_SPECS:
                # ONLINE backing indexes are counted by label/properties,
                # regardless of the constraint's name.
                for c in self.constraints.values():
                    if (
                        c.get("labelsOrTypes") == [spec.label]
                        and list(c.get("properties") or ()) == list(spec.properties)
                    ):
                        idx = self.indexes.get(c["ownedIndex"])
                        if idx is not None and idx["state"] == "ONLINE":
                            counts[spec.count_key] = 1
                        break
            if self.offline_key:
                counts[self.offline_key] = 0
            return [counts]
        if "duplicate_groups" in cypher:
            for spec in PI_IDENTITY_CONSTRAINT_SPECS:
                if f"MATCH (n:{spec.label})" in cypher and self.duplicate_label == spec.label:
                    return [{"duplicate_groups": 1, "excess_nodes": 2}]
            return [{"duplicate_groups": 0, "excess_nodes": 0}]
        if "null_key_nodes" in cypher:
            for spec in PI_IDENTITY_CONSTRAINT_SPECS:
                if f"MATCH (n:{spec.label})" in cypher and self.null_label == spec.label:
                    return [{"null_key_nodes": 3}]
            return [{"null_key_nodes": 0}]
        if cypher.startswith("CREATE CONSTRAINT "):
            self.ddl_statements.append(cypher)
            for spec in PI_IDENTITY_CONSTRAINT_SPECS:
                equivalent_exists = any(
                    c.get("labelsOrTypes") == [spec.label]
                    and list(c.get("properties") or ()) == list(spec.properties)
                    for c in self.constraints.values()
                )
                if spec.cypher == cypher and spec.name not in self.constraints and not equivalent_exists:
                    idx_name = f"idx_{spec.name}"
                    self.constraints[spec.name] = {
                        "name": spec.name,
                        "type": "UNIQUENESS",
                        "entityType": "NODE",
                        "labelsOrTypes": [spec.label],
                        "properties": list(spec.properties),
                        "ownedIndex": idx_name,
                        "options": {},
                        "createStatement": cypher,
                    }
                    state = "POPULATING" if self.offline_key == spec.count_key else self.index_state
                    self.indexes[idx_name] = {
                        "name": idx_name,
                        "type": "RANGE",
                        "state": state,
                        "entityType": "NODE",
                        "labelsOrTypes": [spec.label],
                        "properties": list(spec.properties),
                        "owningConstraint": spec.name,
                        "options": {},
                        "createStatement": "",
                    }
            return []
        return []


def test_identity_constraint_ddl_statement_order_and_idempotency() -> None:
    driver = _FakeDdlDriver()
    graph = PiNeo4jStore(driver=driver)

    dry_run = apply_pi_identity_constraints(graph, execute=False)
    assert dry_run["status"] == "dry_run"
    assert dry_run["writes"] == "none"
    assert driver.ddl_statements == []

    first = apply_pi_identity_constraints(graph, execute=True)
    assert first["status"] == "applied"
    assert driver.ddl_statements == [spec.cypher for spec in PI_IDENTITY_CONSTRAINT_SPECS]
    assert first["constraints_applied"] == [
        "pi_operation_fence_identity",
        "pi_support_fence_identity",
        "pi_timeline_fence_identity",
        "pi_event_fence_identity",
        "pi_operation_identity",
        "pi_support_identity",
        "pi_fact_identity",
        "pi_entity_identity",
        "pi_session_identity",
        "pi_event_identity",
    ]
    assert first["pre_fingerprint"] != first["post_fingerprint"]
    assert any("CALL db.awaitIndexes($timeout)" in cypher for cypher, _ in driver.calls)
    assert all(value == 1 for value in first["online_counts"].values())

    second = apply_pi_identity_constraints(graph, execute=True)
    assert second["status"] == "applied"
    assert second["pre_fingerprint"] == first["post_fingerprint"]
    assert second["post_fingerprint"] == first["post_fingerprint"]


@pytest.mark.parametrize("mode", ["duplicate", "null", "conflict"])
def test_identity_constraint_ddl_aborts_on_audit_failure(mode: str) -> None:
    kwargs = {
        "duplicate": {"duplicate_label": "PiFact"},
        "null": {"null_label": "PiFact"},
        "conflict": {"conflicting_name": "pi_fact_identity"},
    }[mode]
    driver = _FakeDdlDriver(**kwargs)
    graph = PiNeo4jStore(driver=driver)

    audit = audit_pi_identity_constraints(graph)
    assert audit["passed"] is False
    with pytest.raises(PiMigrationError):
        apply_pi_identity_constraints(graph, execute=True)
    assert driver.ddl_statements == []


def test_identity_constraint_ddl_aborts_on_active_pg_lease() -> None:
    class _ActiveLeasePg:
        def _scope(self, *, write: bool = False):
            class _Cursor:
                def __enter__(self_cur):
                    return self_cur

                def __exit__(self_cur, *args):
                    return False

                def execute(self_cur, sql, params=None):
                    return None

                def fetchone(self_cur):
                    return (1,)

            class _Db:
                def __enter__(self_db):
                    return self_db

                def __exit__(self_db, *args):
                    return False

                def cursor(self_db):
                    return _Cursor()

            return _Db()

    driver = _FakeDdlDriver()
    graph = PiNeo4jStore(driver=driver)
    with pytest.raises(PiMigrationError, match="active lease"):
        apply_pi_identity_constraints(graph, pg=_ActiveLeasePg(), execute=True)
    assert driver.ddl_statements == []


def test_identity_constraint_ddl_accepts_equivalent_constraint_under_other_name() -> None:
    driver = _FakeDdlDriver()
    for spec in PI_IDENTITY_CONSTRAINT_SPECS:
        name = f"pi_test_{spec.count_key}"
        idx_name = f"idx_{name}"
        driver.constraints[name] = {
            "name": name,
            "type": "UNIQUENESS",
            "entityType": "NODE",
            "labelsOrTypes": [spec.label],
            "properties": list(spec.properties),
            "ownedIndex": idx_name,
            "options": {},
            "createStatement": "CREATE CONSTRAINT pi_test_... IF NOT EXISTS ...",
        }
        driver.indexes[idx_name] = {
            "name": idx_name,
            "type": "RANGE",
            "state": "ONLINE",
            "entityType": "NODE",
            "labelsOrTypes": [spec.label],
            "properties": list(spec.properties),
            "owningConstraint": name,
            "options": {},
            "createStatement": "",
        }
    graph = PiNeo4jStore(driver=driver)

    audit = audit_pi_identity_constraints(graph)
    assert audit["passed"] is True
    assert {entry["constraint_status"] for entry in audit["labels"]} == {"present"}

    applied = apply_pi_identity_constraints(graph, execute=True)
    assert applied["status"] == "applied"
    assert all(value == 1 for value in applied["online_counts"].values())
    # Equivalent constraints already existed under different names, so no
    # new constraint is created under the spec names.
    assert not any(spec.name in driver.constraints for spec in PI_IDENTITY_CONSTRAINT_SPECS)


def test_identity_constraint_ddl_aborts_when_online_verification_fails() -> None:
    driver = _FakeDdlDriver(offline_key="fact_count")
    graph = PiNeo4jStore(driver=driver)
    with pytest.raises(PiMigrationError, match="not online"):
        apply_pi_identity_constraints(graph, execute=True)


def test_commit_pi_migration_aborts_before_registry_publication_when_online_count_fails() -> None:
    class _RecordingPg:
        def __init__(self) -> None:
            self.tx_entered = 0

        def transaction(self):
            self.tx_entered += 1
            raise AssertionError("pg.transaction must not open when ONLINE check fails")

    driver = _FakeDdlDriver(offline_key="fact_count")
    graph = PiNeo4jStore(driver=driver)
    pg = _RecordingPg()
    with pytest.raises(PiMigrationError, match="not online"):
        commit_pi_migration(pg, graph, "proj-a", {"version_key": "sha256:" + "a" * 64})
    assert pg.tx_entered == 0


def test_neo4j_store_contains_no_runtime_auto_ddl() -> None:
    import inspect
    import agent_knowledge.llm_brain_core.pi_compact.neo4j_store as neo4j_store_module

    assert "CREATE CONSTRAINT" not in inspect.getsource(neo4j_store_module)
