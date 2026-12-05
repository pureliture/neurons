"""Opt-in integration checks against a verified disposable PostgreSQL container."""
from __future__ import annotations

import json
import os
import re
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier, Event
from urllib.parse import urlparse
from uuid import uuid4

import psycopg
import pytest

from agent_knowledge.llm_brain_core.pi_compact.models import SourceCursor, stable_operation_id, stable_pi_version_key
from agent_knowledge.postgres_store.pi_checkpoint_store import _pi_safe_output
from agent_knowledge.postgres_store.pgvector_store import PgVectorStore


@pytest.fixture(scope="session")
def disposable_postgres():
    if os.environ.get("PI_TEST_PG_ISOLATED") != "yes":
        pytest.skip("requires an explicitly isolated PostgreSQL container")
    container_id = os.environ.get("PI_TEST_PG_CONTAINER_ID", "")
    nonce = os.environ.get("PI_TEST_PG_NONCE", "")
    dsn = os.environ.get("PI_TEST_PG_DSN", "")
    parsed = urlparse(dsn)
    if (not re.fullmatch(r"[0-9a-f]{64}", container_id)
            or not re.fullmatch(r"[0-9a-f]{32}", nonce)
            or parsed.hostname not in {"127.0.0.1", "localhost", "::1"}
            or parsed.scheme != "postgresql" or parsed.username != "postgres"
            or parsed.password is not None or parsed.query or parsed.fragment
            or parsed.path != "/pi_isolation_test"):
        pytest.fail("disposable PostgreSQL identity is required")
    try:
        proc = subprocess.run(["docker", "inspect", container_id], check=True,
                              capture_output=True, text=True, timeout=20)
        item = json.loads(proc.stdout)[0]
        config, host = item["Config"], item["HostConfig"]
        labels = config.get("Labels") or {}
        valid = (item["Id"] == container_id and item["State"]["Running"] is True
            and config["Image"] == "pgvector/pgvector:pg17"
            and "POSTGRES_HOST_AUTH_METHOD=trust" in config.get("Env", [])
            and "POSTGRES_DB=pi_isolation_test" in config.get("Env", [])
            and labels.get("ai.codex.pi-disposable") == "true"
            and labels.get("ai.codex.pi-nonce") == nonce
            and host.get("AutoRemove") is True and not host.get("Privileged")
            and host.get("NetworkMode") == "bridge" and not host.get("Binds")
            and all(mount.get("Type") == "volume" and re.fullmatch(r"[0-9a-f]{64}", mount.get("Name", ""))
                    for mount in item.get("Mounts", [])))
        if not valid:
            pytest.fail("container is not a verified disposable PostgreSQL instance")
        sql = ("CREATE TABLE IF NOT EXISTS pi_test_instance (nonce text PRIMARY KEY); "
               f"INSERT INTO pi_test_instance VALUES ('{nonce}') ON CONFLICT DO NOTHING")
        subprocess.run(["docker", "exec", container_id, "psql", "-U", "postgres", "-d", "pi_isolation_test", "-v", "ON_ERROR_STOP=1", "-c", sql],
                       check=True, capture_output=True, text=True, timeout=20)
    except (OSError, subprocess.SubprocessError, ValueError, KeyError, IndexError):
        pytest.fail("disposable PostgreSQL container verification failed")
    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM pi_test_instance WHERE nonce = %s", (nonce,))
            if cur.fetchone()[0] != 1:
                pytest.fail("PostgreSQL endpoint does not match the verified disposable container")
            schema = (Path(__file__).parents[1] / "lib/agent_knowledge/postgres_store/pi_isolation_schema.sql").read_text()
            for name in ("pi_project_version_registry", "pi_version_session_leases", "pi_version_extraction_outputs",
                         "pi_version_window_operations", "pi_version_fact_supports", "pi_version_graph_actions",
                         "pi_version_disputes"):
                match = re.search(r"CREATE TABLE IF NOT EXISTS " + name + r" \([\s\S]*?\n\);", schema)
                if match is None:
                    pytest.fail("version registry schema is missing")
                cur.execute(match.group(0))
    return dsn


@pytest.fixture
def pg_project(disposable_postgres):
    project = "pi-test-" + uuid4().hex
    version = stable_pi_version_key("synthetic-extractor", "synthetic-prompt")
    with psycopg.connect(disposable_postgres) as conn:
        conn.execute("INSERT INTO pi_project_version_registry (project, active_version_key, write_version_key, generation, transition_state) VALUES (%s,%s,%s,1,'stable')", (project, version, version))
    yield disposable_postgres, project, version
    with psycopg.connect(disposable_postgres) as conn:
        conn.execute("DELETE FROM pi_version_disputes WHERE project=%s", (project,))
        conn.execute("DELETE FROM pi_version_graph_actions WHERE project=%s", (project,))
        conn.execute("DELETE FROM pi_version_fact_supports WHERE project=%s", (project,))
        conn.execute("DELETE FROM pi_version_window_operations WHERE project=%s", (project,))
        conn.execute("DELETE FROM pi_version_extraction_outputs WHERE project=%s", (project,))
        conn.execute("DELETE FROM pi_version_session_leases WHERE project=%s", (project,))
        conn.execute("DELETE FROM pi_project_version_registry WHERE project=%s", (project,))


@pytest.fixture
def legacy_pg_project(pg_project):
    dsn, project, version = pg_project
    schema = (Path(__file__).parents[1] / "lib/agent_knowledge/postgres_store/pgvector_schema.sql").read_text()
    with psycopg.connect(dsn) as conn:
        for name in ("pi_session_leases", "pi_extraction_outputs", "pi_window_operations", "pi_fact_supports"):
            match = re.search(r"CREATE TABLE IF NOT EXISTS " + name + r" \([\s\S]*?\n\);", schema)
            if match is None:
                pytest.fail("legacy PI schema is missing")
            conn.execute(match.group(0))
    yield dsn, project, version
    with psycopg.connect(dsn) as conn:
        for name in ("pi_fact_supports", "pi_window_operations", "pi_extraction_outputs", "pi_session_leases"):
            conn.execute(f"DELETE FROM {name} WHERE project=%s", (project,))


def test_legacy_inventory_checks_receipts_and_support_provenance(legacy_pg_project):
    dsn, project, version = legacy_pg_project
    store = PgVectorStore(dsn=dsn)
    session, window_id = "sha256:" + "1" * 64, "sha256:" + "2" * 64
    lease = store.acquire_pi_session_lease(project, session, "legacy-owner", 30)
    window = {"project": project, "session_id_hash": session, "window_id": window_id}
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
    with pytest.raises(RuntimeError, match="lease is still active"):
        store.legacy_pi_provenance_inventory(project)
    with psycopg.connect(dsn) as conn:
        conn.execute("UPDATE pi_session_leases SET lease_until=clock_timestamp()-interval '1 second' WHERE project=%s", (project,))
    inventory = store.legacy_pi_provenance_inventory(project)
    assert inventory == store.legacy_pi_provenance_inventory(project)
    assert inventory["fingerprint"].startswith("sha256:") and len(inventory["supports"]) == 1
    assert inventory["operations"][0]["version_key"] == version
    assert "synthetic legacy fact" not in str(inventory)
    with psycopg.connect(dsn) as conn:
        conn.execute("UPDATE pi_fact_supports SET evidence_json=jsonb_set(evidence_json, '{source_ordinal}', '2'::jsonb) WHERE project=%s", (project,))
    with pytest.raises(RuntimeError, match="support provenance is ambiguous"):
        store.legacy_pi_provenance_inventory(project)


def test_stale_generation_rolls_back_when_transition_wins_registry_lock(pg_project):
    dsn, project, version = pg_project
    attempted = Event()
    store = PgVectorStore(dsn=dsn)
    def acquire():
        attempted.set()
        return store.acquire_fenced_pi_lease(project, "sha256:" + "a" * 64, "owner", 30,
                                             version_key=version, generation=1)
    with ThreadPoolExecutor(max_workers=1) as pool, psycopg.connect(dsn) as transition:
        transition.execute("SELECT project FROM pi_project_version_registry WHERE project=%s FOR UPDATE", (project,))
        future = pool.submit(acquire)
        assert attempted.wait(5)
        deadline = time.monotonic() + 5
        waiting = False
        while time.monotonic() < deadline:
            with psycopg.connect(dsn) as observer:
                waiting = observer.execute(
                    """SELECT EXISTS (SELECT 1 FROM pg_stat_activity
                         WHERE datname=current_database() AND wait_event_type='Lock'
                           AND query LIKE 'SELECT write_version_key%')"""
                ).fetchone()[0]
            if waiting:
                break
            time.sleep(0.05)
        assert waiting and not future.done()
        transition.execute("UPDATE pi_project_version_registry SET generation=2 WHERE project=%s", (project,))
        transition.commit()
        with pytest.raises(RuntimeError, match="generation"):
            future.result(timeout=10)
    with psycopg.connect(dsn) as conn:
        assert conn.execute("SELECT count(*) FROM pi_version_session_leases WHERE project=%s", (project,)).fetchone()[0] == 0


def test_other_project_acquires_while_registry_row_is_locked(pg_project):
    dsn, project, version = pg_project
    other = "pi-test-" + uuid4().hex
    with psycopg.connect(dsn) as conn:
        conn.execute("INSERT INTO pi_project_version_registry (project, active_version_key, write_version_key, generation, transition_state) VALUES (%s,%s,%s,1,'stable')", (other, version, version))
    try:
        with ThreadPoolExecutor(max_workers=1) as pool, psycopg.connect(dsn) as locked:
            locked.execute("SELECT project FROM pi_project_version_registry WHERE project=%s FOR UPDATE", (project,))
            future = pool.submit(PgVectorStore(dsn=dsn).acquire_fenced_pi_lease, other,
                                 "sha256:" + "b" * 64, "owner", 30, version_key=version, generation=1)
            assert future.result(timeout=5)["project"] == other
    finally:
        with psycopg.connect(dsn) as conn:
            conn.execute("DELETE FROM pi_version_session_leases WHERE project=%s", (other,))
            conn.execute("DELETE FROM pi_project_version_registry WHERE project=%s", (other,))


def test_same_project_competing_owners_obtain_only_one_lease(pg_project):
    dsn, project, version = pg_project
    barrier = Barrier(2)
    def acquire(owner):
        barrier.wait(timeout=5)
        return PgVectorStore(dsn=dsn).acquire_fenced_pi_lease(
            project, "sha256:" + "c" * 64, owner, 30, version_key=version, generation=1
        )
    with ThreadPoolExecutor(max_workers=2) as pool:
        leases = list(pool.map(acquire, ("owner-a", "owner-b")))
    assert sum(lease is not None for lease in leases) == 1
    with psycopg.connect(dsn) as conn:
        assert conn.execute("SELECT count(*) FROM pi_version_session_leases WHERE project=%s", (project,)).fetchone()[0] == 1


def test_drain_denies_admission_and_version_cursor_starts_at_genesis(pg_project):
    dsn, project, version = pg_project
    session = "sha256:" + "d" * 64
    store = PgVectorStore(dsn=dsn)
    first = store.acquire_fenced_pi_lease(project, session, "owner", 30, version_key=version, generation=1)
    assert first is not None
    next_version = stable_pi_version_key("synthetic-extractor", "synthetic-prompt-next")
    with psycopg.connect(dsn) as conn:
        conn.execute("UPDATE pi_version_session_leases SET committed_cursor=jsonb_set(committed_cursor, '{source_ordinal}', '42'::jsonb) WHERE project=%s", (project,))
        conn.execute("UPDATE pi_project_version_registry SET transition_state='draining' WHERE project=%s", (project,))
    with pytest.raises(RuntimeError, match="generation"):
        store.acquire_fenced_pi_lease(project, session, "other", 30, version_key=version, generation=1)
    with psycopg.connect(dsn) as conn:
        conn.execute("UPDATE pi_project_version_registry SET active_version_key=%s, write_version_key=%s, generation=2, transition_state='stable' WHERE project=%s", (next_version, next_version, project))
    second = store.acquire_fenced_pi_lease(project, session, "owner", 30, version_key=next_version, generation=2)
    assert second is not None and second["committed_cursor"]["source_ordinal"] == 0
    with psycopg.connect(dsn) as conn:
        old_cursor = conn.execute("SELECT committed_cursor FROM pi_version_session_leases WHERE project=%s AND version_key=%s", (project, version)).fetchone()[0]
        assert old_cursor["source_ordinal"] == 42


def test_renewal_rejects_stale_generation_and_wrong_owner(pg_project):
    dsn, project, version = pg_project
    store = PgVectorStore(dsn=dsn)
    lease = store.acquire_fenced_pi_lease(project, "sha256:" + "e" * 64, "owner", 30,
                                          version_key=version, generation=1)
    assert lease is not None
    store.renew_fenced_pi_lease(lease, 60)
    with pytest.raises(RuntimeError, match="lease is stale"):
        store.renew_fenced_pi_lease({**lease, "owner": "another-owner"}, 60)
    with psycopg.connect(dsn) as conn:
        conn.execute("UPDATE pi_project_version_registry SET generation=2 WHERE project=%s", (project,))
    with pytest.raises(RuntimeError, match="generation"):
        store.renew_fenced_pi_lease(lease, 60)


def test_durable_output_rejects_conflict_stale_cursor_and_generation(pg_project):
    dsn, project, version = pg_project
    store = PgVectorStore(dsn=dsn)
    session, window_id = "sha256:" + "f" * 64, "sha256:" + "a" * 64
    lease = store.acquire_fenced_pi_lease(project, session, "owner", 30,
                                          version_key=version, generation=1)
    assert lease is not None
    window = {"project": project, "session_id_hash": session, "window_id": window_id}
    result = {"window_id": window_id, "operation_id": stable_operation_id(window_id, "synthetic-extractor", "synthetic-prompt", "window"),
              "extractor_version": "synthetic-extractor", "prompt_version": "synthetic-prompt",
              "operation_kind": "window", "entities": [], "facts": []}
    target = SourceCursor(**lease["committed_cursor"])
    store.save_fenced_pi_extraction(lease, window, result, target)
    store.save_fenced_pi_extraction(lease, window, result, target)
    conflict_entity = {"canonical_key": "entity", "name": "synthetic", "entity_type": "concept", "summary": "", "evidence": []}
    with pytest.raises(RuntimeError, match="output identity changed"):
        store.save_fenced_pi_extraction(lease, window, {**result, "entities": [conflict_entity]}, target)
    with psycopg.connect(dsn) as conn:
        conn.execute("UPDATE pi_version_session_leases SET committed_cursor=jsonb_set(committed_cursor, '{source_ordinal}', '1'::jsonb) WHERE project=%s", (project,))
    with pytest.raises(RuntimeError, match="cursor is stale"):
        store.save_fenced_pi_extraction(lease, window, result, target)
    with psycopg.connect(dsn) as conn:
        conn.execute("UPDATE pi_project_version_registry SET generation=2 WHERE project=%s", (project,))
    with pytest.raises(RuntimeError, match="generation"):
        store.save_fenced_pi_extraction(lease, window, result, target)
    with psycopg.connect(dsn) as conn:
        assert conn.execute("SELECT count(*) FROM pi_version_extraction_outputs WHERE project=%s", (project,)).fetchone()[0] == 1


def test_durable_output_checks_payload_even_if_stored_hash_matches(pg_project):
    dsn, project, version = pg_project
    store = PgVectorStore(dsn=dsn)
    session, window_id = "sha256:" + "a" * 64, "sha256:" + "b" * 64
    lease = store.acquire_fenced_pi_lease(project, session, "owner", 30, version_key=version, generation=1)
    window = {"project": project, "session_id_hash": session, "window_id": window_id}
    result = {"window_id": window_id, "operation_id": stable_operation_id(window_id, "synthetic-extractor", "synthetic-prompt", "window"),
              "extractor_version": "synthetic-extractor", "prompt_version": "synthetic-prompt",
              "operation_kind": "window", "entities": [], "facts": []}
    target = SourceCursor(**lease["committed_cursor"])
    store.save_fenced_pi_extraction(lease, window, result, target)
    with psycopg.connect(dsn) as conn:
        conn.execute("UPDATE pi_version_extraction_outputs SET output_json=jsonb_set(output_json, '{operation_kind}', '\"tampered\"'::jsonb) WHERE project=%s", (project,))
    with pytest.raises(RuntimeError, match="output identity changed"):
        store.save_fenced_pi_extraction(lease, window, result, target)


def _commit_case(dsn, project, version, *, include_entity=False):
    store = PgVectorStore(dsn=dsn)
    session, window_id = "sha256:" + "1" * 64, "sha256:" + "2" * 64
    lease = store.acquire_fenced_pi_lease(project, session, "owner", 30, version_key=version, generation=1)
    window = {"project": project, "session_id_hash": session, "window_id": window_id}
    evidence = {"source_ordinal": 1, "redacted_utf8_start": 0, "redacted_utf8_end": 2,
                "quote_sha256": "sha256:" + "3" * 64, "observed_at": None, "timestamp_quality": "missing"}
    fact = {"fact_id": "fact", "slot_key": "slot", "subject_key": "subject", "predicate": "is",
            "object_value": "value", "object_entity_key": None, "fact_text": "synthetic fact",
            "slot_cardinality": "one", "state_change": "asserted", "prior_value_hint": None,
            "asserted_at": None, "timestamp_quality": "missing", "evidence": [evidence]}
    result = {"window_id": window_id, "operation_id": stable_operation_id(window_id, "synthetic-extractor", "synthetic-prompt", "window"),
              "extractor_version": "synthetic-extractor", "prompt_version": "synthetic-prompt",
              "operation_kind": "window", "entities": [], "facts": [fact]}
    if include_entity:
        result["entities"] = [{"canonical_key": "entity", "name": "Original", "entity_type": "concept",
                               "summary": "synthetic entity", "evidence": [evidence]}]
    cursor = SourceCursor(source_ordinal=1, redacted_utf8_offset=2, prefix_digest="sha256:" + "5" * 64)
    store.save_fenced_pi_extraction(lease, window, result, cursor)
    return store, lease, window, result, cursor


def test_receipt_support_and_cursor_commit_are_idempotent(pg_project):
    dsn, project, version = pg_project
    store, lease, window, result, cursor = _commit_case(dsn, project, version)
    for _ in range(2):
        store.commit_fenced_pi_window(lease, window["window_id"], result["operation_id"], cursor)
    with psycopg.connect(dsn) as conn:
        assert conn.execute("SELECT count(*) FROM pi_version_window_operations WHERE project=%s", (project,)).fetchone()[0] == 1
        assert conn.execute("SELECT count(*) FROM pi_version_fact_supports WHERE project=%s AND version_key=%s", (project, version)).fetchone()[0] == 1
        assert conn.execute("SELECT committed_cursor->>'source_ordinal' FROM pi_version_session_leases WHERE project=%s", (project,)).fetchone()[0] == "1"


@pytest.mark.parametrize("committed", [False, True])
def test_saved_output_recovery_requires_no_committed_receipt(pg_project, committed):
    dsn, project, version = pg_project
    store, lease, window, result, cursor = _commit_case(dsn, project, version)
    if committed:
        store.commit_fenced_pi_window(lease, window["window_id"], result["operation_id"], cursor)
    with psycopg.connect(dsn) as conn:
        conn.execute("UPDATE pi_version_session_leases SET lease_until=clock_timestamp()-interval '1 second' WHERE project=%s", (project,))
    fresh = store.acquire_fenced_pi_lease(project, lease["session_id_hash"], "new-owner", 30, version_key=version, generation=1)
    if committed:
        with pytest.raises(RuntimeError, match="cannot be rebound"):
            store.load_fenced_pi_extraction(fresh, window, result["operation_id"], cursor)
    else:
        recovered = store.load_fenced_pi_extraction(fresh, window, result["operation_id"], cursor)
        assert recovered[0]["operation_id"] == result["operation_id"]
        store.commit_fenced_pi_window(fresh, window["window_id"], result["operation_id"], cursor)
    with psycopg.connect(dsn) as conn:
        epoch = conn.execute("SELECT lease_epoch FROM pi_version_extraction_outputs WHERE project=%s", (project,)).fetchone()[0]
        assert epoch == (lease["lease_epoch"] if committed else fresh["lease_epoch"])


def test_support_identity_collision_rolls_back_receipt_and_cursor(pg_project):
    dsn, project, version = pg_project
    store, lease, window, result, cursor = _commit_case(dsn, project, version)
    support = _pi_safe_output(window, result)["supports"][0]
    with psycopg.connect(dsn) as conn:
        conn.execute("""INSERT INTO pi_version_fact_supports
            (project,support_id,version_key,session_id_hash,generation,window_id,operation_id,fact_id,evidence_json)
            VALUES (%s,%s,%s,%s,1,%s,%s,%s,%s::jsonb)""",
            (project, support["support_id"], stable_pi_version_key("other", "version"), lease["session_id_hash"],
             window["window_id"], result["operation_id"], support["fact_id"], json.dumps(support["evidence"])))
    with pytest.raises(RuntimeError, match="support identity changed"):
        store.commit_fenced_pi_window(lease, window["window_id"], result["operation_id"], cursor)
    with psycopg.connect(dsn) as conn:
        assert conn.execute("SELECT count(*) FROM pi_version_window_operations WHERE project=%s", (project,)).fetchone()[0] == 0
        assert conn.execute("SELECT committed_cursor->>'source_ordinal' FROM pi_version_session_leases WHERE project=%s", (project,)).fetchone()[0] == "0"


def test_stale_generation_rolls_back_receipt_supports_and_cursor(pg_project):
    dsn, project, version = pg_project
    store, lease, window, result, cursor = _commit_case(dsn, project, version)
    with psycopg.connect(dsn) as conn:
        conn.execute("UPDATE pi_project_version_registry SET generation=2 WHERE project=%s", (project,))
    with pytest.raises(RuntimeError, match="generation"):
        store.commit_fenced_pi_window(lease, window["window_id"], result["operation_id"], cursor)
    with psycopg.connect(dsn) as conn:
        assert conn.execute("SELECT count(*) FROM pi_version_window_operations WHERE project=%s", (project,)).fetchone()[0] == 0
        assert conn.execute("SELECT count(*) FROM pi_version_fact_supports WHERE project=%s", (project,)).fetchone()[0] == 0
        assert conn.execute("SELECT committed_cursor->>'source_ordinal' FROM pi_version_session_leases WHERE project=%s", (project,)).fetchone()[0] == "0"


def test_retry_does_not_recreate_missing_support(pg_project):
    dsn, project, version = pg_project
    store, lease, window, result, cursor = _commit_case(dsn, project, version)
    store.commit_fenced_pi_window(lease, window["window_id"], result["operation_id"], cursor)
    with psycopg.connect(dsn) as conn:
        conn.execute("DELETE FROM pi_version_fact_supports WHERE project=%s", (project,))
    with pytest.raises(RuntimeError, match="support identity changed"):
        store.commit_fenced_pi_window(lease, window["window_id"], result["operation_id"], cursor)
    with psycopg.connect(dsn) as conn:
        assert conn.execute("SELECT count(*) FROM pi_version_fact_supports WHERE project=%s", (project,)).fetchone()[0] == 0


def test_entity_support_is_durable_and_version_scoped(pg_project):
    dsn, project, version = pg_project
    store = PgVectorStore(dsn=dsn)
    session, window_id = "sha256:" + "a" * 64, "sha256:" + "b" * 64
    lease = store.acquire_fenced_pi_lease(project, session, "owner", 30, version_key=version, generation=1)
    evidence = {"source_ordinal": 1, "redacted_utf8_start": 0, "redacted_utf8_end": 2,
                "quote_sha256": "sha256:" + "c" * 64, "observed_at": None, "timestamp_quality": "missing"}
    window = {"project": project, "session_id_hash": session, "window_id": window_id}
    result = {"window_id": window_id, "operation_id": stable_operation_id(window_id, "synthetic-extractor", "synthetic-prompt", "window"),
              "extractor_version": "synthetic-extractor", "prompt_version": "synthetic-prompt",
              "operation_kind": "window", "facts": [], "entities": [{"canonical_key": "entity",
                  "name": "synthetic", "entity_type": "tool", "summary": "", "evidence": [evidence]}]}
    cursor = SourceCursor(source_ordinal=1, redacted_utf8_offset=2, prefix_digest="sha256:" + "e" * 64)
    store.save_fenced_pi_extraction(lease, window, result, cursor)
    store.commit_fenced_pi_window(lease, window_id, result["operation_id"], cursor)
    with psycopg.connect(dsn) as conn:
        row = conn.execute("SELECT version_key, fact_id, entity_key FROM pi_version_fact_supports WHERE project=%s", (project,)).fetchone()
    assert row == (version, "", "entity")


def test_graph_drain_blocks_admission_and_tracks_unfinished_actions(pg_project):
    dsn, project, version = pg_project
    store, lease, window, result, cursor = _commit_case(dsn, project, version)
    action_id = "sha256:" + "6" * 64
    with pytest.raises(RuntimeError, match="no current committed receipt"):
        store.begin_fenced_pi_graph_action(lease, window["window_id"], result["operation_id"], phase="stage", action_id=action_id)
    store.commit_fenced_pi_window(lease, window["window_id"], result["operation_id"], cursor)
    lease["committed_cursor"] = cursor
    store.begin_fenced_pi_graph_action(lease, window["window_id"], result["operation_id"], phase="stage", action_id=action_id)
    with pytest.raises(RuntimeError, match="already inflight"):
        store.begin_fenced_pi_graph_action(lease, window["window_id"], result["operation_id"], phase="stage", action_id=action_id)
    store.begin_pi_version_drain(project, 1)
    assert store.count_inflight_pi_graph_actions(project, 1) == 1
    with pytest.raises(RuntimeError, match="admission is closed"):
        store.begin_fenced_pi_graph_action(lease, window["window_id"], result["operation_id"], phase="promote", action_id=action_id)
    with pytest.raises(RuntimeError, match="not owned"):
        store.finish_fenced_pi_graph_action(project, version, 1, window["window_id"], result["operation_id"], phase="stage", action_id="sha256:" + "7" * 64)
    assert store.count_inflight_pi_graph_actions(project, 1) == 1
    store.finish_fenced_pi_graph_action(project, version, 1, window["window_id"], result["operation_id"], phase="stage", action_id=action_id)
    assert store.count_inflight_pi_graph_actions(project, 1) == 0


@pytest.mark.parametrize("committed", [False, True])
def test_drain_reports_unfinished_receipt_even_without_graph_action(pg_project, committed):
    dsn, project, version = pg_project
    store, lease, window, result, cursor = _commit_case(dsn, project, version)
    if committed:
        store.commit_fenced_pi_window(lease, window["window_id"], result["operation_id"], cursor)
    with pytest.raises(RuntimeError, match="drain is unavailable"):
        store.pi_version_drain_blockers(project, 1)
    store.begin_pi_version_drain(project, 1)
    blockers = store.pi_version_drain_blockers(project, 1)
    assert blockers == {"graph_actions": 0, "disputes": 0,
                        "unpromoted_receipts": int(committed), "uncommitted_outputs": int(not committed),
                        "live_leases": 1}
    with psycopg.connect(dsn) as conn:
        conn.execute("UPDATE pi_version_session_leases SET lease_until=clock_timestamp()-interval '1 second' WHERE project=%s", (project,))
    blockers = store.pi_version_drain_blockers(project, 1)
    assert blockers["live_leases"] == 0
    assert blockers["unpromoted_receipts" if committed else "uncommitted_outputs"] == 1
    with pytest.raises(RuntimeError, match="drain is unavailable"):
        store.pi_version_drain_blockers(project, 2)


def test_expired_action_lease_keeps_drain_blocked(pg_project):
    dsn, project, version = pg_project
    store, lease, window, result, cursor = _commit_case(dsn, project, version)
    action_id = "sha256:" + "8" * 64
    store.commit_fenced_pi_window(lease, window["window_id"], result["operation_id"], cursor)
    lease["committed_cursor"] = cursor
    store.begin_fenced_pi_graph_action(lease, window["window_id"], result["operation_id"], phase="promote", action_id=action_id)
    store.begin_pi_version_drain(project, 1)
    with psycopg.connect(dsn) as conn:
        conn.execute("UPDATE pi_version_session_leases SET lease_until=clock_timestamp()-interval '1 second' WHERE project=%s", (project,))
    with pytest.raises(RuntimeError, match="expired"):
        store.finish_fenced_pi_graph_action(project, version, 1, window["window_id"], result["operation_id"], phase="promote", action_id=action_id)
    assert store.count_inflight_pi_graph_actions(project, 1) == 1
    with psycopg.connect(dsn) as conn:
        assert conn.execute("SELECT promoted_at FROM pi_version_window_operations WHERE project=%s", (project,)).fetchone()[0] is None


def test_timeline_can_use_promoted_receipt_after_lease_epoch_changes(pg_project):
    dsn, project, version = pg_project
    store, lease, window, result, cursor = _commit_case(dsn, project, version)
    store.commit_fenced_pi_window(lease, window["window_id"], result["operation_id"], cursor)
    lease["committed_cursor"] = cursor
    action = "sha256:" + "9" * 64
    store.begin_fenced_pi_graph_action(lease, window["window_id"], result["operation_id"], phase="promote", action_id=action)
    store.finish_fenced_pi_graph_action(project, version, 1, window["window_id"], result["operation_id"], phase="promote", action_id=action)
    with psycopg.connect(dsn) as conn:
        conn.execute("UPDATE pi_version_session_leases SET lease_until=clock_timestamp()-interval '1 second' WHERE project=%s", (project,))
    fresh = store.acquire_fenced_pi_lease(project, lease["session_id_hash"], "new-owner", 30, version_key=version, generation=1)
    assert fresh["lease_epoch"] == lease["lease_epoch"] + 1
    assert store.find_fenced_timeline_receipt(fresh) == (window["window_id"], result["operation_id"])
    with pytest.raises(RuntimeError, match="no current committed receipt"):
        store.begin_fenced_pi_graph_action(fresh, window["window_id"], result["operation_id"], phase="stage", action_id=action)
    store.begin_fenced_pi_graph_action(fresh, window["window_id"], result["operation_id"], phase="timeline_stage", action_id=action)
    store.finish_fenced_pi_graph_action(project, version, 1, window["window_id"], result["operation_id"], phase="timeline_stage", action_id=action)
    store.begin_fenced_pi_graph_action(fresh, window["window_id"], result["operation_id"], phase="timeline_stage", action_id=action)
    with psycopg.connect(dsn) as conn:
        conn.execute("UPDATE pi_version_session_leases SET lease_until=clock_timestamp()-interval '1 second' WHERE project=%s", (project,))
    newest = store.acquire_fenced_pi_lease(project, lease["session_id_hash"], "third-owner", 30, version_key=version, generation=1)
    assert newest is None
    assert store.count_inflight_pi_graph_actions(project, 1) == 1
    pending = store.pending_pi_graph_action(project, version, 1, lease["session_id_hash"])
    assert pending is not None
    ticket, expired = pending
    assert expired is True and ticket.phase == "timeline_stage" and ticket.owner == "new-owner"
    store.reconcile_expired_pi_graph_action(ticket, "revoked")
    assert store.count_inflight_pi_graph_actions(project, 1) == 0
    reclaimed = store.acquire_fenced_pi_lease(project, lease["session_id_hash"], "third-owner", 30, version_key=version, generation=1)
    assert reclaimed is not None and reclaimed["lease_epoch"] == fresh["lease_epoch"] + 1


def _expire_leases(dsn, project):
    with psycopg.connect(dsn) as conn:
        conn.execute("UPDATE pi_version_session_leases SET lease_until=clock_timestamp()-interval '1 second' WHERE project=%s", (project,))


def test_register_creates_stable_registry_and_rejects_duplicate(disposable_postgres):
    dsn = disposable_postgres
    project = "pi-test-" + uuid4().hex
    version = stable_pi_version_key("synthetic-extractor", "synthetic-prompt")
    store = PgVectorStore(dsn=dsn)
    try:
        snapshot = store.register_pi_project_version(project, version)
        assert snapshot.project == project
        assert snapshot.active_version_key == version and snapshot.write_version_key == version
        assert snapshot.generation == 1 and snapshot.registry_epoch == 1
        with pytest.raises(RuntimeError, match="already exists"):
            store.register_pi_project_version(project, version)
    finally:
        with psycopg.connect(dsn) as conn:
            conn.execute("DELETE FROM pi_project_version_registry WHERE project=%s", (project,))


def test_register_rejects_project_with_legacy_rows(legacy_pg_project):
    dsn, project, version = legacy_pg_project
    other = "pi-test-" + uuid4().hex
    session = "sha256:" + "0" * 64
    store = PgVectorStore(dsn=dsn)
    with psycopg.connect(dsn) as conn:
        conn.execute("INSERT INTO pi_session_leases (project, session_id_hash, owner, lease_until) VALUES (%s,%s,%s,clock_timestamp())",
                     (other, session, "legacy-owner"))
    try:
        with pytest.raises(RuntimeError, match="requires migration"):
            store.register_pi_project_version(other, version)
        with psycopg.connect(dsn) as conn:
            assert conn.execute("SELECT count(*) FROM pi_project_version_registry WHERE project=%s", (other,)).fetchone()[0] == 0
    finally:
        with psycopg.connect(dsn) as conn:
            conn.execute("DELETE FROM pi_session_leases WHERE project=%s", (other,))


def test_transition_requires_drain_and_matching_epoch(pg_project):
    dsn, project, v1 = pg_project
    v2 = stable_pi_version_key("second-extractor", "synthetic-prompt")
    store = PgVectorStore(dsn=dsn)
    with pytest.raises(RuntimeError, match="unavailable"):
        store.complete_pi_version_transition(project, registry_epoch=1, active_version_key=v1, write_version_key=v2)
    assert store.begin_pi_version_drain(project, 1) == 2
    assert store.begin_pi_version_drain(project, 1) == 2
    with pytest.raises(RuntimeError, match="unavailable"):
        store.complete_pi_version_transition(project, registry_epoch=1, active_version_key=v1, write_version_key=v2)
    with psycopg.connect(dsn) as conn:
        row = conn.execute("SELECT active_version_key, write_version_key, transition_state, registry_epoch FROM pi_project_version_registry WHERE project=%s", (project,)).fetchone()
        assert row[0] == v1 and row[1] == v1 and row[2] == "draining" and row[3] == 2


def test_transition_blocked_by_live_lease_then_completes(pg_project):
    dsn, project, v1 = pg_project
    v2 = stable_pi_version_key("second-extractor", "synthetic-prompt")
    session = "sha256:" + "d" * 64
    store = PgVectorStore(dsn=dsn)
    lease = store.acquire_fenced_pi_lease(project, session, "owner", 30, version_key=v1, generation=1)
    assert lease is not None
    epoch = store.begin_pi_version_drain(project, 1)
    with pytest.raises(RuntimeError, match="not complete"):
        store.complete_pi_version_transition(project, registry_epoch=epoch, active_version_key=v1, write_version_key=v2)
    with psycopg.connect(dsn) as conn:
        row = conn.execute("SELECT active_version_key, write_version_key, transition_state, registry_epoch FROM pi_project_version_registry WHERE project=%s", (project,)).fetchone()
        assert row[0] == v1 and row[1] == v1 and row[2] == "draining" and row[3] == 2
    _expire_leases(dsn, project)
    snapshot = store.complete_pi_version_transition(project, registry_epoch=epoch, active_version_key=v1, write_version_key=v2)
    assert snapshot.active_version_key == v1 and snapshot.write_version_key == v2
    assert snapshot.generation == 1 and snapshot.registry_epoch == 3
    reread = store.read_pi_version_snapshot(project)
    assert reread == snapshot
    lease2 = store.acquire_fenced_pi_lease(project, session, "o2", 30, version_key=v2, generation=1)
    assert lease2 is not None and lease2["committed_cursor"]["source_ordinal"] == 0
    with pytest.raises(RuntimeError):
        store.acquire_fenced_pi_lease(project, session, "o3", 30, version_key=v1, generation=1)


def test_activation_requires_promoted_data_for_new_active_version(pg_project):
    dsn, project, v1 = pg_project
    v2 = stable_pi_version_key("second-extractor", "synthetic-prompt")
    store = PgVectorStore(dsn=dsn)
    with psycopg.connect(dsn) as conn:
        conn.execute("""INSERT INTO pi_version_window_operations
            (project, version_key, session_id_hash, generation, lease_epoch, window_id, operation_id,
             cursor_json, output_hash, state, promoted_at)
            VALUES (%s,%s,%s,2,1,%s,%s,'{}'::jsonb,%s,'committed',NOW())""",
            (project, v2, "sha256:" + "9" * 64, "sha256:" + "a" * 64, "sha256:" + "b" * 64, "0" * 64))
    epoch = store.begin_pi_version_drain(project, 1)
    with pytest.raises(RuntimeError, match="no promoted data"):
        store.complete_pi_version_transition(project, registry_epoch=epoch, active_version_key=v2, write_version_key=v2)
    with psycopg.connect(dsn) as conn:
        row = conn.execute("SELECT transition_state, registry_epoch FROM pi_project_version_registry WHERE project=%s", (project,)).fetchone()
        assert row[0] == "draining" and row[1] == 2


def test_abort_drain_restores_stable_and_bumps_epoch(pg_project):
    dsn, project, v1 = pg_project
    store = PgVectorStore(dsn=dsn)
    epoch = store.begin_pi_version_drain(project, 1)
    assert epoch == 2
    snapshot = store.abort_pi_version_drain(project, registry_epoch=2)
    assert snapshot.active_version_key == v1 and snapshot.write_version_key == v1
    assert snapshot.generation == 1 and snapshot.registry_epoch == 3
    with pytest.raises(RuntimeError, match="unavailable"):
        store.abort_pi_version_drain(project, registry_epoch=2)


def test_transition_rejects_noop(pg_project):
    dsn, project, v1 = pg_project
    store = PgVectorStore(dsn=dsn)
    epoch = store.begin_pi_version_drain(project, 1)
    with pytest.raises(RuntimeError, match="changes nothing"):
        store.complete_pi_version_transition(project, registry_epoch=epoch, active_version_key=v1, write_version_key=v1)


def test_forged_operation_identity_is_rejected_before_save(pg_project):
    dsn, project, version = pg_project
    store, lease, window, result, cursor = _commit_case(dsn, project, version)
    forged_window_id = "sha256:" + "9" * 64
    forged_window = {"project": project, "session_id_hash": lease["session_id_hash"], "window_id": forged_window_id}
    forged = {"window_id": forged_window_id, "operation_id": "sha256:" + "0" * 64,
              "extractor_version": "synthetic-extractor", "prompt_version": "synthetic-prompt",
              "operation_kind": "window", "entities": [], "facts": []}
    with pytest.raises(ValueError, match="derived operation identity"):
        store.save_fenced_pi_extraction(lease, forged_window, forged, cursor)
    with psycopg.connect(dsn) as conn:
        assert conn.execute("SELECT count(*) FROM pi_version_extraction_outputs WHERE project=%s", (project,)).fetchone()[0] == 1


@pytest.mark.parametrize("phase", ["timeline_stage", "timeline_promote"])
def test_timeline_actions_rejected_during_staged_fill(pg_project, phase):
    dsn, project, v1 = pg_project
    v2 = stable_pi_version_key("second-extractor", "synthetic-prompt")
    store, lease1, window, result1, cursor = _commit_case(dsn, project, v1)
    store.commit_fenced_pi_window(lease1, window["window_id"], result1["operation_id"], cursor)
    lease1["committed_cursor"] = cursor
    action = "sha256:" + "8" * 64
    store.begin_fenced_pi_graph_action(lease1, window["window_id"], result1["operation_id"], phase="promote", action_id=action)
    store.finish_fenced_pi_graph_action(project, v1, 1, window["window_id"], result1["operation_id"], phase="promote", action_id=action)
    _expire_leases(dsn, project)
    epoch = store.begin_pi_version_drain(project, 1)
    store.complete_pi_version_transition(project, registry_epoch=epoch, active_version_key=v1, write_version_key=v2)
    lease2 = store.acquire_fenced_pi_lease(project, lease1["session_id_hash"], "second-owner", 30, version_key=v2, generation=1)
    assert lease2 is not None
    result2 = {"window_id": window["window_id"],
               "operation_id": stable_operation_id(window["window_id"], "second-extractor", "synthetic-prompt", "window"),
               "extractor_version": "second-extractor", "prompt_version": "synthetic-prompt",
               "operation_kind": "window", "entities": [], "facts": result1["facts"]}
    store.save_fenced_pi_extraction(lease2, window, result2, cursor)
    store.commit_fenced_pi_window(lease2, window["window_id"], result2["operation_id"], cursor)
    lease2["committed_cursor"] = cursor
    store.begin_fenced_pi_graph_action(lease2, window["window_id"], result2["operation_id"], phase="promote", action_id=action)
    store.finish_fenced_pi_graph_action(project, v2, 1, window["window_id"], result2["operation_id"], phase="promote", action_id=action)
    with pytest.raises(RuntimeError, match="admission is closed"):
        store.begin_fenced_pi_graph_action(lease2, window["window_id"], result2["operation_id"], phase=phase, action_id="sha256:" + "7" * 64)
    store.begin_fenced_pi_graph_action(lease2, window["window_id"], result2["operation_id"], phase="stage", action_id="sha256:" + "7" * 64)
    store.finish_fenced_pi_graph_action(project, v2, 1, window["window_id"], result2["operation_id"], phase="stage", action_id="sha256:" + "7" * 64)


def test_commit_blocked_while_graph_action_inflight(pg_project):
    dsn, project, version = pg_project
    store, lease, window, result, cursor = _commit_case(dsn, project, version)
    store.commit_fenced_pi_window(lease, window["window_id"], result["operation_id"], cursor)
    lease["committed_cursor"] = cursor
    action = "sha256:" + "8" * 64
    store.begin_fenced_pi_graph_action(lease, window["window_id"], result["operation_id"], phase="stage", action_id=action)
    store.commit_fenced_pi_window(lease, window["window_id"], result["operation_id"], cursor)
    second_window_id = "sha256:" + "9" * 64
    second_window = {"project": project, "session_id_hash": lease["session_id_hash"], "window_id": second_window_id}
    second_result = {"window_id": second_window_id,
                     "operation_id": stable_operation_id(second_window_id, "synthetic-extractor", "synthetic-prompt", "window"),
                     "extractor_version": "synthetic-extractor", "prompt_version": "synthetic-prompt",
                     "operation_kind": "window", "entities": [], "facts": []}
    second_cursor = SourceCursor(source_ordinal=2, redacted_utf8_offset=4, prefix_digest="sha256:" + "5" * 64)
    store.save_fenced_pi_extraction(lease, second_window, second_result, second_cursor)
    with pytest.raises(RuntimeError, match="already inflight"):
        store.commit_fenced_pi_window(lease, second_window_id, second_result["operation_id"], second_cursor)
    with psycopg.connect(dsn) as conn:
        assert conn.execute("SELECT count(*) FROM pi_version_window_operations WHERE project=%s", (project,)).fetchone()[0] == 1
        assert conn.execute("SELECT committed_cursor->>'source_ordinal' FROM pi_version_session_leases WHERE project=%s", (project,)).fetchone()[0] == "1"
    store.finish_fenced_pi_graph_action(project, version, 1, window["window_id"], result["operation_id"], phase="stage", action_id=action)
    store.commit_fenced_pi_window(lease, second_window_id, second_result["operation_id"], second_cursor)
    with psycopg.connect(dsn) as conn:
        assert conn.execute("SELECT count(*) FROM pi_version_window_operations WHERE project=%s", (project,)).fetchone()[0] == 2


def test_load_reuses_stored_revision_and_rejects_scope_or_digest_drift(pg_project):
    dsn, project, version = pg_project
    store = PgVectorStore(dsn=dsn)
    session, window_id = "sha256:" + "1" * 64, "sha256:" + "2" * 64
    lease = store.acquire_fenced_pi_lease(project, session, "owner", 30, version_key=version, generation=1)
    locator = "sha256:" + "6" * 64
    window = {"project": project, "session_id_hash": session, "window_id": window_id,
              "provider": "synthetic", "observed_source_revision": "rev-1", "source_locator_hash": locator}
    evidence = {"source_ordinal": 1, "redacted_utf8_start": 0, "redacted_utf8_end": 2,
                "quote_sha256": "sha256:" + "3" * 64, "observed_at": None, "timestamp_quality": "missing"}
    fact = {"fact_id": "fact", "slot_key": "slot", "subject_key": "subject", "predicate": "is",
            "object_value": "value", "object_entity_key": None, "fact_text": "synthetic fact",
            "slot_cardinality": "one", "state_change": "asserted", "prior_value_hint": None,
            "asserted_at": None, "timestamp_quality": "missing", "evidence": [evidence]}
    result = {"window_id": window_id, "operation_id": stable_operation_id(window_id, "synthetic-extractor", "synthetic-prompt", "window"),
              "extractor_version": "synthetic-extractor", "prompt_version": "synthetic-prompt",
              "operation_kind": "window", "entities": [], "facts": [fact]}
    cursor = SourceCursor(source_ordinal=1, redacted_utf8_offset=2, prefix_digest="sha256:" + "5" * 64)
    store.save_fenced_pi_extraction(lease, window, result, cursor)
    newer = {**window, "observed_source_revision": "rev-2"}
    recovered, revision = store.load_fenced_pi_extraction(lease, newer, result["operation_id"], cursor)
    assert revision == "rev-1" and recovered["operation_id"] == result["operation_id"]
    store.commit_fenced_pi_window(lease, window_id, result["operation_id"], cursor)
    lease["committed_cursor"] = cursor
    action = "sha256:" + "8" * 64
    store.begin_fenced_pi_graph_action(lease, window_id, result["operation_id"], phase="stage", action_id=action)
    with psycopg.connect(dsn) as conn:
        digest_before = conn.execute("SELECT output_hash FROM pi_version_extraction_outputs WHERE project=%s", (project,)).fetchone()[0]
    store.finish_fenced_pi_graph_action(project, version, 1, window_id, result["operation_id"], phase="stage", action_id=action)
    with psycopg.connect(dsn) as conn:
        assert conn.execute("SELECT output_hash FROM pi_version_extraction_outputs WHERE project=%s", (project,)).fetchone()[0] == digest_before
    with pytest.raises(RuntimeError, match="scope is unavailable"):
        store.load_fenced_pi_extraction(lease, {**newer, "source_locator_hash": "sha256:" + "7" * 64}, result["operation_id"], cursor)
    moved = SourceCursor(source_ordinal=2, redacted_utf8_offset=4, prefix_digest="sha256:" + "5" * 64)
    with pytest.raises(RuntimeError, match="scope is unavailable"):
        store.load_fenced_pi_extraction(lease, newer, result["operation_id"], moved)
    with psycopg.connect(dsn) as conn:
        conn.execute("UPDATE pi_version_extraction_outputs SET output_json=jsonb_set(output_json, '{facts,0,fact_text}', '\"tampered fact\"'::jsonb) WHERE project=%s", (project,))
    with pytest.raises(RuntimeError, match="integrity mismatch"):
        store.load_fenced_pi_extraction(lease, newer, result["operation_id"], cursor)


def test_completed_dispute_reopen_rejected_after_version_transition(pg_project):
    """A completed v1 dispute cannot reopen once active/write moved to v2."""
    dsn, project, v1 = pg_project
    v2 = stable_pi_version_key("second-extractor", "synthetic-prompt")
    store, lease, window, result, cursor = _commit_case(dsn, project, v1)
    store.commit_fenced_pi_window(lease, window["window_id"], result["operation_id"], cursor)
    lease["committed_cursor"] = cursor
    action = "sha256:" + "8" * 64
    store.begin_fenced_pi_graph_action(lease, window["window_id"], result["operation_id"], phase="promote", action_id=action)
    store.finish_fenced_pi_graph_action(project, v1, 1, window["window_id"], result["operation_id"], phase="promote", action_id=action)
    support_id = _pi_safe_output(window, result)["supports"][0]["support_id"]
    dispute = store.dispute_fenced_supports(project, "fact", (support_id,),
                                            "pi_fact_correction", version_key=v1, generation=1)
    begin_action = "sha256:" + "9" * 64
    assert store.begin_fenced_pi_dispute_action(project, dispute, version_key=v1, generation=1,
                                                action_id=begin_action) == begin_action
    store.finish_fenced_pi_dispute_action(project, dispute, version_key=v1, generation=1, action_id=begin_action)
    # a completed dispute may reopen while v1 is still the active write version
    reopen = "sha256:" + "a" * 64
    assert store.begin_fenced_pi_dispute_action(project, dispute, version_key=v1, generation=1,
                                                action_id=reopen) == reopen
    store.finish_fenced_pi_dispute_action(project, dispute, version_key=v1, generation=1, action_id=reopen)
    # version transition with an unchanged generation: reopening must close
    with psycopg.connect(dsn) as conn:
        conn.execute("UPDATE pi_project_version_registry SET active_version_key=%s, write_version_key=%s WHERE project=%s",
                     (v2, v2, project))
    with pytest.raises(RuntimeError, match="version unavailable"):
        store.begin_fenced_pi_dispute_action(project, dispute, version_key=v1, generation=1,
                                             action_id="sha256:" + "b" * 64)
    with psycopg.connect(dsn) as conn:
        row = conn.execute("SELECT state FROM pi_version_disputes WHERE project=%s AND correction_id=%s",
                           (project, dispute)).fetchone()
        assert row[0] == "completed"
