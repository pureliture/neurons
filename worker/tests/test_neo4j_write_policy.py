"""Direct Neo4j writes fail closed on PG/unknown runtimes; reads stay open."""

from __future__ import annotations

import pytest

from agent_knowledge.llm_brain_core.bulk_full_input_neo4j_writer import Neo4jShadowWriter
from agent_knowledge.llm_brain_core.neo4j_write_policy import require_neo4j_writes_enabled
from agent_knowledge.llm_brain_core.pi_compact.neo4j_store import PiNeo4jStore
from agent_knowledge.postgres_store import pi_version_migration

_STORE = "LLM_BRAIN_GRAPH_STORE"
_WRITES = "LLM_BRAIN_NEO4J_WRITES_ENABLED"
_MESSAGE = "neo4j writes disabled"
_HASH = "sha256:" + "a" * 64


@pytest.fixture(autouse=True)
def _clean_runtime(monkeypatch):
    monkeypatch.delenv(_STORE, raising=False)
    monkeypatch.delenv(_WRITES, raising=False)


class _Forbidden:
    """Any use past the entry guard is a test failure."""

    def __getattr__(self, name):
        raise AssertionError(f"touched before guard: {name}")


_GUARD = _Forbidden()


class _Result(list):
    def single(self):
        return self[0] if self else None


class _ReadSession:
    def __init__(self, *, rows=(), single=None):
        self._result = _Result([single] if single is not None else rows)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute_read(self, work):
        return work(self)

    def run(self, *args, **kwargs):
        return self._result


class _ReadDriver:
    def __init__(self, *, rows=(), single=None):
        self._session_obj = _ReadSession(rows=rows, single=single)

    def session(self, *args, **kwargs):
        return self._session_obj

    def _session(self):
        return self._session_obj


_PI_WRITES = (
    ("revoke_action_witness", (_GUARD,), {}),
    ("reconcile_session_action", (_GUARD, "project", "version", 0, _HASH), {}),
    ("stage_operation", (None, None, None), {"pg": _GUARD}),
    ("promote_operation", ("project", "window", "operation", 0),
     {"version_key": "version", "generation": 0, "pg": _GUARD}),
    ("deactivate_supports", ("project", [_HASH], "correction"),
     {"version_key": "version", "generation": 0, "pg": _GUARD}),
    ("stage_session_timeline", (_GUARD,),
     {"version_key": "version", "generation": 0, "pg": _GUARD}),
    ("promote_session_timeline", ("project", _HASH),
     {"version_key": "version", "generation": 0, "pg": _GUARD}),
    ("resume_unpromoted", (),
     {"pg": _GUARD, "project": "project", "session_id_hash": _HASH,
      "version_key": "version", "generation": 0, "lease": {}}),
)

_SHADOW_WRITES = (
    ("write_batch", ([], _GUARD), {}),
    ("set_legacy_marker", (), {"uid": "uid", "marker": "marker"}),
    ("delete_synthetic", (), {"chunk_key": "chunk"}),
    ("delete_legacy_marker", (), {"uid": "uid"}),
)

_MIGRATION_WRITES = (
    ("execute_pi_migration", (_GUARD, _GUARD, "project"), {}),
    ("rollback_pi_migration", (_GUARD, _GUARD, "project"), {}),
    ("apply_pi_identity_constraints", (_GUARD,), {"execute": True}),
    ("_backfill_label", (_GUARD, "project", "version", 0, "PiFact"), {}),
    ("_strip_backfill", (_GUARD, "project", "version", 0), {}),
)


def _denied(call, *args, **kwargs):
    with pytest.raises(RuntimeError) as exc:
        call(*args, **kwargs)
    assert str(exc.value) == _MESSAGE


def test_default_allows():
    require_neo4j_writes_enabled()


@pytest.mark.parametrize("store", [None, "neo4j", "Neo4j", " Neo4J "])
def test_store_allows(store, monkeypatch):
    if store is not None:
        monkeypatch.setenv(_STORE, store)
    require_neo4j_writes_enabled()


@pytest.mark.parametrize("store", ["pg", "unknown", " PG "])
def test_store_blocks(store, monkeypatch):
    monkeypatch.setenv(_STORE, store)
    _denied(require_neo4j_writes_enabled)


@pytest.mark.parametrize("value", ["1", "true", "yes", "on", " TRUE ", "On"])
def test_writes_truthy_allows(value, monkeypatch):
    monkeypatch.setenv(_WRITES, value)
    require_neo4j_writes_enabled()


@pytest.mark.parametrize("value", ["0", "false", "no", "off", "", "junk"])
def test_writes_non_truthy_blocks(value, monkeypatch):
    monkeypatch.setenv(_WRITES, value)
    _denied(require_neo4j_writes_enabled)


def test_pg_plus_true_still_blocks(monkeypatch):
    monkeypatch.setenv(_STORE, " PG ")
    monkeypatch.setenv(_WRITES, "true")
    _denied(require_neo4j_writes_enabled)


def test_passed_environ_is_also_checked(monkeypatch):
    monkeypatch.setenv(_STORE, "neo4j")
    _denied(require_neo4j_writes_enabled, {_STORE: "pg"})


def test_process_environ_blocks_even_when_passed_allows(monkeypatch):
    monkeypatch.setenv(_STORE, "pg")
    _denied(require_neo4j_writes_enabled, {_STORE: " Neo4J ", _WRITES: "YES"})


def test_passed_environ_non_truthy_blocks():
    _denied(require_neo4j_writes_enabled, {_WRITES: "off"})


def test_both_environs_allow(monkeypatch):
    monkeypatch.setenv(_STORE, "neo4j")
    require_neo4j_writes_enabled({_STORE: " Neo4J ", _WRITES: " YES "})


@pytest.mark.parametrize("name,args,kwargs", _PI_WRITES)
def test_pi_store_writes_blocked_before_session_or_pg(name, args, kwargs, monkeypatch):
    monkeypatch.setenv(_STORE, "pg")
    store = PiNeo4jStore(driver=_GUARD)
    _denied(getattr(store, name), *args, **kwargs)


@pytest.mark.parametrize("name,args,kwargs", _SHADOW_WRITES)
def test_shadow_writes_blocked_before_driver_session(name, args, kwargs, monkeypatch):
    monkeypatch.setenv(_STORE, "pg")
    writer = object.__new__(Neo4jShadowWriter)
    writer._driver = _GUARD
    _denied(getattr(writer, name), *args, **kwargs)


@pytest.mark.parametrize("name,args,kwargs", _MIGRATION_WRITES)
def test_migration_writes_blocked_before_db_access(name, args, kwargs, monkeypatch):
    monkeypatch.setenv(_STORE, "pg")
    _denied(getattr(pi_version_migration, name), *args, **kwargs)


def test_pi_store_read_path_survives_pg_runtime(monkeypatch):
    monkeypatch.setenv(_STORE, "pg")
    report = PiNeo4jStore(driver=_ReadDriver()).identity_schema_inventory()
    assert report["constraints"] == [] and report["indexes"] == []


def test_shadow_read_path_survives_pg_runtime(monkeypatch):
    monkeypatch.setenv(_STORE, "pg")
    writer = object.__new__(Neo4jShadowWriter)
    writer._driver = _ReadDriver(single={"m": "legacy-original"})
    assert writer.legacy_marker(uid="uid") == "legacy-original"


def test_migration_read_path_survives_pg_runtime(monkeypatch):
    monkeypatch.setenv(_STORE, "pg")
    present, _ = pi_version_migration._read_online_identity_index_counts(_ReadDriver())
    assert present is False


def test_identity_dry_run_stays_read_only_under_pg(monkeypatch):
    monkeypatch.setenv(_STORE, "pg")
    audit = {"conflicting_constraints": 0, "labels": (), "schema_fingerprint": "fp"}
    monkeypatch.setattr(pi_version_migration, "audit_pi_identity_constraints", lambda graph: audit)
    report = pi_version_migration.apply_pi_identity_constraints(_GUARD)
    assert report["status"] == "dry_run" and report["audit"] is audit
