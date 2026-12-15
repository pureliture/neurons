"""Fake-store unit tests for the audit-gated legacy Pi project migration.

No PostgreSQL/Neo4j: fake stores implement the duck-typed protocol consumed
by ``pi_legacy_project_migration`` and a fake execute/rollback pipeline stands
in for ``migrate_pi_project``/``rollback_pi_migration`` (the real executor is
covered against disposable infrastructure in ``test_pi_version_migration``).
"""

from __future__ import annotations

import json

from agent_knowledge.postgres_store.pi_legacy_project_migration import (
    audit_pi_legacy_project,
    migrate_pi_legacy_project,
    rollback_pi_legacy_project,
)

PROJECT = "pi-legacy-audit-test"
VK_ONE = "a" * 64
VK_TWO = "b" * 64
PG_FP = "c" * 64
GRAPH_FP_PRE = "d" * 64
GRAPH_FP_POST = "e" * 64
PGV_FP = "f" * 64
SECRET_SESSION = "sha256:" + "9" * 64

_VERSIONED_TABLES = (
    "pi_version_extraction_outputs", "pi_version_window_operations",
    "pi_version_fact_supports", "pi_version_session_leases",
    "pi_version_graph_actions", "pi_version_disputes",
)


class FakePg:
    def __init__(self, *, operations=(), support_count=0, pg_error=None, active_leases=0):
        self.operations = list(operations)
        self.support_count = support_count
        self.pg_error = pg_error
        self.active_leases = active_leases
        self.registry_version = ""
        self.versioned_counts = {table: 0 for table in _VERSIONED_TABLES}

    def legacy_pi_counts(self, project):
        return {
            "pi_session_leases": len(self.operations),
            "pi_extraction_outputs": len(self.operations),
            "pi_window_operations": len(self.operations),
            "pi_fact_supports": self.support_count,
            "active_leases": self.active_leases,
        }

    def pi_versioned_counts(self, project):
        registered = bool(self.registry_version)
        return {
            "registry": {
                "registered": registered,
                "active_version_key": self.registry_version,
                "write_version_key": self.registry_version,
                "generation": 1 if registered else 0,
                "transition_state": "stable" if registered else "",
            },
            "tables": dict(self.versioned_counts),
        }

    def legacy_pi_provenance_inventory(self, project):
        if self.pg_error:
            raise RuntimeError(self.pg_error)
        return {
            "project": project,
            "operations": self.operations,
            "supports": [{}] * self.support_count,
            "fingerprint": PG_FP,
        }


def _node_counts(with_version=0, without_version=0):
    per_label = {}
    for label in ("PiOperation", "PiFact", "PiEntity", "PiSupport", "PiSession", "PiEvent"):
        per_label[label] = {
            "total": with_version + without_version,
            "with_version_key": with_version,
            "without_version_key": without_version,
        }
    return per_label


class FakeGraph:
    def __init__(self, *, counts=None, graph_error=None):
        self.counts = counts if counts is not None else _node_counts(without_version=2)
        self.graph_error = graph_error
        self.backfilled = False

    def legacy_pi_node_counts(self, project):
        return {label: dict(counts) for label, counts in self.counts.items()}

    def legacy_graph_provenance_inventory(self, pg, project):
        if self.graph_error:
            raise RuntimeError(self.graph_error)
        return {"fingerprint": GRAPH_FP_POST if self.backfilled else GRAPH_FP_PRE}


def _verified_pg():
    return FakePg(
        operations=[
            {"version_key": VK_ONE, "session_id_hash": SECRET_SESSION},
            {"version_key": VK_ONE, "session_id_hash": SECRET_SESSION},
        ],
        support_count=3,
    )


def _fake_execute(calls):
    def execute(pg, graph, project):
        calls.append(project)
        pg.registry_version = VK_ONE
        pg.versioned_counts = {table: 2 for table in _VERSIONED_TABLES}
        graph.backfilled = True
        graph.counts = _node_counts(with_version=2)
        return {
            "project": project,
            "version_key": VK_ONE,
            "generation": 1,
            "status": "migrated",
            "execute": {
                "version_key": VK_ONE,
                "generation": 1,
                "legacy_fingerprint": PG_FP,
                "graph_pre_fingerprint": GRAPH_FP_PRE,
                "graph_post_fingerprint": GRAPH_FP_POST,
                "pg_versioned_fingerprint": PGV_FP,
            },
        }

    return execute


def _fake_rollback(calls):
    def rollback(pg, graph, project, execution=None):
        calls.append((project, dict(execution or {})))
        pg.registry_version = ""
        pg.versioned_counts = {table: 0 for table in _VERSIONED_TABLES}
        graph.backfilled = False
        graph.counts = _node_counts(without_version=2)
        return {"status": "rolled_back", "project": project}

    return rollback


def test_audit_verified_project_is_migratable_with_counts_only():
    pg, graph = _verified_pg(), FakeGraph()
    report = audit_pi_legacy_project(pg, graph, PROJECT)

    assert report["disposition"] == "migratable"
    assert report["reason_codes"] == []
    assert report["expected_version_key"] == VK_ONE
    assert report["expected_version_basis"] == "single_distinct_legacy_operation_version"
    assert report["version_distribution"] == {VK_ONE: 2}
    assert report["legacy_pg_counts"] == {
        "pi_session_leases": 2,
        "pi_extraction_outputs": 2,
        "pi_window_operations": 2,
        "pi_fact_supports": 3,
        "active_leases": 0,
        "total_rows": 9,
    }
    assert report["legacy_graph_node_counts"]["totals"] == {
        "total": 12, "with_version_key": 0, "without_version_key": 12,
    }
    assert report["provenance"]["pg_verifiable"] is True
    assert report["provenance"]["graph_verifiable"] is True
    assert report["provenance"]["pg_fingerprint"] == PG_FP
    # Raw legacy values from the inventory are never copied into the audit.
    assert SECRET_SESSION not in json.dumps(report)


def test_dry_run_is_default_and_writes_nothing():
    pg, graph = _verified_pg(), FakeGraph()
    calls = []

    report = migrate_pi_legacy_project(pg, graph, PROJECT, execute_pipeline=_fake_execute(calls))

    assert report["status"] == "dry_run"
    assert report["writes"] == "none"
    assert calls == []
    assert pg.registry_version == ""
    assert report["pre_state"]["legacy_fingerprint"] == PG_FP
    assert report["pre_state"]["legacy_graph_node_total"] == 12


def test_execute_verified_project_migrates_and_records_rollback_state():
    pg, graph = _verified_pg(), FakeGraph()
    calls = []

    report = migrate_pi_legacy_project(
        pg, graph, PROJECT, dry_run=False, execute_pipeline=_fake_execute(calls),
    )

    assert report["status"] == "migrated"
    assert calls == [PROJECT]
    assert pg.registry_version == VK_ONE
    assert report["execution"]["pg_versioned_fingerprint"] == PGV_FP
    assert report["rollback_record"]["legacy_fingerprint"] == PG_FP
    assert report["rollback_record"]["graph_pre_fingerprint"] == GRAPH_FP_PRE
    assert report["rollback_record"]["graph_post_fingerprint"] == GRAPH_FP_POST
    assert report["rollback_record"]["registered_before"] is False


def test_unverified_pg_provenance_skips_with_reason_code():
    pg = FakePg(operations=[{"version_key": VK_ONE}], pg_error="PI legacy lease is still active")
    graph = FakeGraph()
    calls = []

    audit = audit_pi_legacy_project(pg, graph, PROJECT)
    assert audit["disposition"] == "blocked"
    assert audit["reason_codes"] == ["legacy_lease_active"]
    assert audit["provenance"]["pg_verifiable"] is False
    assert audit["provenance"]["graph_verifiable"] is None
    assert audit["expected_version_basis"] == "not_assignable"

    report = migrate_pi_legacy_project(
        pg, graph, PROJECT, dry_run=False, execute_pipeline=_fake_execute(calls),
    )
    assert report["status"] == "skipped"
    assert report["reason_codes"] == ["legacy_lease_active"]
    assert report["writes"] == "none"
    assert calls == []
    assert pg.registry_version == ""


def test_unknown_provenance_error_maps_to_generic_reason_code():
    pg = FakePg(operations=[{"version_key": VK_ONE}], pg_error="boom")
    audit = audit_pi_legacy_project(pg, FakeGraph(), PROJECT)
    assert audit["disposition"] == "blocked"
    assert audit["reason_codes"] == ["legacy_provenance_unavailable"]


def test_mixed_versions_block_with_distribution():
    pg = FakePg(operations=[{"version_key": VK_ONE}, {"version_key": VK_TWO}])
    audit = audit_pi_legacy_project(pg, FakeGraph(), PROJECT)
    assert audit["disposition"] == "blocked"
    assert audit["reason_codes"] == ["version_not_homogeneous"]
    assert audit["version_distribution"] == {VK_ONE: 1, VK_TWO: 1}
    assert audit["expected_version_key"] == ""


def test_unverified_graph_provenance_blocks():
    pg = _verified_pg()
    graph = FakeGraph(graph_error="pi legacy graph operation provenance unavailable")
    audit = audit_pi_legacy_project(pg, graph, PROJECT)
    assert audit["disposition"] == "blocked"
    assert audit["reason_codes"] == ["graph_operation_provenance_unavailable"]
    assert audit["provenance"]["pg_verifiable"] is True
    assert audit["provenance"]["graph_verifiable"] is False


def test_execute_is_idempotent_after_completion():
    pg, graph = _verified_pg(), FakeGraph()
    calls = []
    execute = _fake_execute(calls)

    first = migrate_pi_legacy_project(pg, graph, PROJECT, dry_run=False, execute_pipeline=execute)
    second = migrate_pi_legacy_project(pg, graph, PROJECT, dry_run=False, execute_pipeline=execute)

    assert first["status"] == "migrated"
    assert second["status"] == "already_migrated"
    assert second["writes"] == "none"
    assert calls == [PROJECT]


def test_rollback_restores_fake_pre_migration_state():
    pg, graph = _verified_pg(), FakeGraph()
    execute_calls, rollback_calls = [], []

    migrated = migrate_pi_legacy_project(
        pg, graph, PROJECT, dry_run=False, execute_pipeline=_fake_execute(execute_calls),
    )
    report = rollback_pi_legacy_project(
        pg, graph, PROJECT,
        execution=migrated["execution"],
        rollback_pipeline=_fake_rollback(rollback_calls),
    )

    assert report["status"] == "rolled_back"
    assert rollback_calls[0][1]["pg_versioned_fingerprint"] == PGV_FP
    assert pg.registry_version == ""
    assert graph.backfilled is False
    assert report["pre_state"]["legacy_fingerprint"] == PG_FP


def test_cli_parser_audit_and_dry_run_flags():
    from agent_knowledge.postgres_store.pi_version_migration_cli import _parser

    args = _parser().parse_args([
        "--project", PROJECT,
        "--pg-dsn", "postgresql://postgres@127.0.0.1/db",
        "--neo4j-uri", "bolt://127.0.0.1:7687",
        "--audit",
    ])
    assert args.audit is True
    assert args.execute is False
    assert args.dry_run is False


def test_cli_execute_and_dry_run_are_mutually_exclusive():
    from agent_knowledge.postgres_store.pi_version_migration_cli import main

    assert main([
        "--project", PROJECT,
        "--pg-dsn", "postgresql://postgres@127.0.0.1/db",
        "--neo4j-uri", "bolt://127.0.0.1:7687",
        "--execute", "--dry-run",
    ]) == 2


def test_cli_audit_mode_uses_audit_report(monkeypatch, capsys):
    import agent_knowledge.llm_brain_core.pi_compact.neo4j_store as neo4j_module
    import agent_knowledge.postgres_store.pi_legacy_project_migration as legacy_module
    import agent_knowledge.postgres_store.pi_version_migration_cli as cli_module
    import agent_knowledge.postgres_store.pgvector_store as pg_module

    class _FakePg:
        def __init__(self, *, dsn):
            self.dsn = dsn

    class _FakeGraph:
        def __init__(self, *, uri, user, password, read_allowlist=()):
            pass

        def close(self):
            return None

    monkeypatch.setattr(pg_module, "PgVectorStore", _FakePg)
    monkeypatch.setattr(neo4j_module, "PiNeo4jStore", _FakeGraph)
    monkeypatch.setattr(
        legacy_module, "audit_pi_legacy_project",
        lambda pg, graph, project: {"project": project, "disposition": "blocked"},
    )

    assert cli_module.main([
        "--project", PROJECT,
        "--pg-dsn", "postgresql://postgres@127.0.0.1/db",
        "--neo4j-uri", "bolt://127.0.0.1:7687",
        "--audit",
    ]) == 0
    out = json.loads(capsys.readouterr().out)
    assert out["disposition"] == "blocked"


def test_cli_execute_skipped_exits_1_with_report(monkeypatch, capsys):
    import agent_knowledge.llm_brain_core.pi_compact.neo4j_store as neo4j_module
    import agent_knowledge.postgres_store.pi_legacy_project_migration as legacy_module
    import agent_knowledge.postgres_store.pi_version_migration_cli as cli_module
    import agent_knowledge.postgres_store.pgvector_store as pg_module

    class _FakePg:
        def __init__(self, *, dsn):
            self.dsn = dsn

    class _FakeGraph:
        def __init__(self, *, uri, user, password, read_allowlist=()):
            pass

        def close(self):
            return None

    def _fake_migrate(pg, graph, project, *, dry_run=True):
        assert dry_run is False
        return {"project": project, "status": "skipped", "reason_codes": ["legacy_lease_active"]}

    monkeypatch.setattr(pg_module, "PgVectorStore", _FakePg)
    monkeypatch.setattr(neo4j_module, "PiNeo4jStore", _FakeGraph)
    monkeypatch.setattr(legacy_module, "migrate_pi_legacy_project", _fake_migrate)

    assert cli_module.main([
        "--project", PROJECT,
        "--pg-dsn", "postgresql://postgres@127.0.0.1/db",
        "--neo4j-uri", "bolt://127.0.0.1:7687",
        "--execute",
    ]) == 1
    out = json.loads(capsys.readouterr().out)
    assert out["status"] == "skipped"
    assert out["reason_codes"] == ["legacy_lease_active"]
