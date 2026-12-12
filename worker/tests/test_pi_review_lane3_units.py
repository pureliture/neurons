from __future__ import annotations

import pytest

import agent_knowledge.postgres_store.pi_version_migration as migration_module
from agent_knowledge.postgres_store.pi_version_migration import _verify_fenced_supports_batched
from agent_knowledge.postgres_store.pi_version_migration_cli import (
    _neo4j_loopback_only,
    _neo4j_password,
    _parser,
    _pg_loopback_only,
)


def _sha256_text(value: str) -> str:
    return "sha256:" + value * 64


def test_support_verification_batches_at_postgres_bind_limit(monkeypatch):
    triples = [
        ("sha256:" + f"{index:064x}", "sha256:" + f"{index + 10:064x}", "sha256:" + f"{index + 20:064x}")
        for index in range(1, 6)
    ]
    calls = []

    class RecordingStore:
        def verify_fenced_pi_supports(self, project, batch, *, version_key, generation):
            calls.append(tuple(batch))
            return {item[2] for item in batch}

    monkeypatch.setattr(migration_module, "_PI_SUPPORT_VERIFY_BATCH_SIZE", 2)
    verified = _verify_fenced_supports_batched(
        RecordingStore(), "project", triples, _sha256_text("a"),
    )

    assert migration_module._PI_SUPPORT_VERIFY_BATCH_SIZE == 2
    assert [len(batch) for batch in calls] == [2, 2, 1]
    assert verified == {item[2] for item in triples}


def test_support_verification_batch_constant_matches_postgres_parameter_limit():
    import agent_knowledge.postgres_store.pi_version_migration as module

    assert module._PI_SUPPORT_VERIFY_BATCH_SIZE == 21842
    assert 9 + 3 * module._PI_SUPPORT_VERIFY_BATCH_SIZE == 65535


@pytest.mark.parametrize(
    "dsn",
    (
        "postgresql://postgres@127.0.0.1:5432/pi_isolation_test",
        "postgresql://postgres@[::1]:5432/pi_isolation_test",
        "host=127.0.0.1 dbname=pi_isolation_test user=postgres",
    ),
)
def test_pg_loopback_guard_accepts_direct_loopback_conninfo(dsn):
    assert _pg_loopback_only(dsn, environ={}) == dsn


@pytest.mark.parametrize(
    "dsn",
    (
        "postgresql://127.0.0.1/db?host=198.51.100.8",
        "postgresql://127.0.0.1/db?%68ost=198.51.100.8",
        "postgresql://127.0.0.1/db?host=127.0.0.1",
        "postgresql://127.0.0.1/db?hostaddr=198.51.100.8",
        "postgresql://127.0.0.1/db?service=migration",
        "hostaddr=198.51.100.8 host=localhost dbname=db",
        "service=migration host=localhost dbname=db",
        "host=127.0.0.1,198.51.100.8 dbname=db",
        "dbname=db user=postgres",
    ),
)
def test_pg_loopback_guard_rejects_indirect_or_nonloopback_targets(dsn):
    with pytest.raises(ValueError):
        _pg_loopback_only(dsn, environ={})


@pytest.mark.parametrize("name", ("PGHOSTADDR", "PGSERVICE"))
def test_pg_loopback_guard_rejects_environment_target_overrides(name):
    dsn = "postgresql://postgres@127.0.0.1:5432/pi_isolation_test"
    with pytest.raises(ValueError, match="PGHOSTADDR|PGSERVICE"):
        _pg_loopback_only(dsn, environ={name: "set-by-test"})


def test_neo4j_loopback_guard_requires_direct_bolt_scheme():
    assert _neo4j_loopback_only("bolt://127.0.0.1:7687") == "bolt://127.0.0.1:7687"
    assert _neo4j_loopback_only("bolt://[::1]:7687") == "bolt://[::1]:7687"
    with pytest.raises(ValueError, match="bolt"):
        _neo4j_loopback_only("neo4j://127.0.0.1:7687")
    with pytest.raises(ValueError, match="loopback"):
        _neo4j_loopback_only("bolt://198.51.100.8:7687")


def _parse_cli(*extra):
    return _parser().parse_args([
        "--project", "project",
        "--pg-dsn", "postgresql://postgres@127.0.0.1/db",
        "--neo4j-uri", "bolt://127.0.0.1:7687",
        *extra,
    ])


def test_neo4j_password_can_come_from_named_environment_variable():
    args = _parse_cli()
    assert _neo4j_password(args, {"LLM_BRAIN_NEO4J_PASSWORD": "synthetic-env-value"}) == "synthetic-env-value"
    custom = _parse_cli("--neo4j-password-env", "PI_TEST_NEO4J_SECRET")
    assert _neo4j_password(custom, {"PI_TEST_NEO4J_SECRET": "synthetic-custom-value"}) == "synthetic-custom-value"


def test_neo4j_password_argv_compatibility_and_exclusive_input():
    args = _parse_cli("--neo4j-password", "synthetic-argv-value")
    assert _neo4j_password(args, {}) == "synthetic-argv-value"
    with pytest.raises(SystemExit):
        _parse_cli("--neo4j-password", "synthetic-argv-value", "--neo4j-password-env", "PI_TEST_NEO4J_SECRET")


def test_migration_cli_supports_audit_ddl_and_apply_ddl(monkeypatch, capsys):
    import json
    import agent_knowledge.postgres_store.pi_version_migration as migration_module
    import agent_knowledge.postgres_store.pi_version_migration_cli as cli_module
    import agent_knowledge.postgres_store.pgvector_store as pg_module
    import agent_knowledge.llm_brain_core.pi_compact.neo4j_store as neo4j_module

    # Non-DDL modes still require --project
    assert cli_module.main([
        "--pg-dsn", "postgresql://postgres@127.0.0.1/db",
        "--neo4j-uri", "bolt://127.0.0.1:7687",
    ]) == 2

    calls: list[tuple[bool, frozenset[str]]] = []

    class _FakePg:
        def __init__(self, *, dsn: str) -> None:
            self.dsn = dsn

    class _FakeGraph:
        def __init__(self, *, uri: str, user: str, password: str, read_allowlist=()) -> None:
            self.read_allowlist = frozenset(read_allowlist)

        def close(self) -> None:
            return None

    def _fake_apply(graph, *, pg=None, execute=False, await_indexes_seconds=120):
        calls.append((execute, graph.read_allowlist))
        return {"status": "applied" if execute else "dry_run", "writes": "none" if not execute else "ddl"}

    monkeypatch.setattr(pg_module, "PgVectorStore", _FakePg)
    monkeypatch.setattr(neo4j_module, "PiNeo4jStore", _FakeGraph)
    monkeypatch.setattr(migration_module, "apply_pi_identity_constraints", _fake_apply)

    capsys.readouterr()
    assert cli_module.main([
        "--pg-dsn", "postgresql://postgres@127.0.0.1/db",
        "--neo4j-uri", "bolt://127.0.0.1:7687",
        "--audit-ddl",
    ]) == 0
    out_audit = json.loads(capsys.readouterr().out)
    assert out_audit["status"] == "dry_run"

    assert cli_module.main([
        "--pg-dsn", "postgresql://postgres@127.0.0.1/db",
        "--neo4j-uri", "bolt://127.0.0.1:7687",
        "--apply-ddl",
    ]) == 0
    out_apply = json.loads(capsys.readouterr().out)
    assert out_apply["status"] == "applied"
    assert calls == [(False, frozenset()), (True, frozenset())]

    with pytest.raises(SystemExit):
        _parser().parse_args([
            "--pg-dsn", "postgresql://postgres@127.0.0.1/db",
            "--neo4j-uri", "bolt://127.0.0.1:7687",
            "--audit-ddl", "--apply-ddl",
        ])

