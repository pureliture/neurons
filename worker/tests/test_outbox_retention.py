"""Retention policy for the reproducible local embedding outbox."""
from __future__ import annotations

import json

import pytest

from agent_knowledge.postgres_store import outbox_retention


def test_plan_is_pure_and_defaults_to_14_days(capsys):
    code = outbox_retention.main(["--dry-run"])
    assert code == 0
    report = json.loads(capsys.readouterr().out)
    assert report["status"] == "planned"
    assert report["retention_days"] == 14
    assert report["mutation_performed"] is False
    assert report["reproducible_from"] == ["memory_cards", "session_memory_chunks"]


def test_activation_required_without_execute(capsys):
    code = outbox_retention.main(["--retention-days", "30"])
    assert code == 2
    report = json.loads(capsys.readouterr().out)
    assert report["status"] == "planned"
    assert report["mutation_performed"] is False


def test_retention_days_bounds():
    assert outbox_retention.retention_days("14") == 14
    with pytest.raises(Exception):
        outbox_retention.retention_days("0")
    with pytest.raises(Exception):
        outbox_retention.retention_days("400")


def test_execute_uses_only_terminal_reproducible_statuses(monkeypatch):
    seen = {}

    class FakeCursor:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def execute(self, sql, params=None):
            seen["sql"] = sql
            seen["params"] = params
            if "WITH doomed" in sql:
                seen["delete_params"] = params

        def fetchone(self):
            return (3, 5000)

        def fetchall(self):
            return [(1000,), (2000,), (3000,)]

    class FakeConn:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def cursor(self):
            return FakeCursor()

    fake_psycopg = type("Psycopg", (), {"connect": lambda dsn: FakeConn()})
    monkeypatch.setitem(__import__("sys").modules, "psycopg", fake_psycopg)

    report = outbox_retention.execute_retention(
        dsn="postgresql://unused", retention_days_value=14, limit=2)
    assert report["deleted"] == 3
    assert report["released_bytes"] == 6000
    assert report["mutation_performed"] is True
    assert "completed" in seen["delete_params"][0]
    assert "cas_skipped" in seen["delete_params"][0]
    assert "failed" not in seen["delete_params"][0]
    assert "dead_letter" not in seen["delete_params"][0]
    assert seen["delete_params"][1] == 14
    assert seen["delete_params"][2] == 2


def test_execute_rejects_missing_dsn():
    with pytest.raises(ValueError):
        outbox_retention.execute_retention(dsn="")


def test_execute_rejects_out_of_range():
    with pytest.raises(ValueError):
        outbox_retention.execute_retention(dsn="postgresql://unused", retention_days_value=0)
