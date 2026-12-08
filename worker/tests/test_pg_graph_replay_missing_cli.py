"""Regression contracts for selective deterministic-graph replay planning."""

from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timezone
import hashlib
import json

import pytest

from agent_knowledge.postgres_store import graph_replay_cli


def _hash(text: str) -> str:
    return "sha256:" + hashlib.sha256(text.encode()).hexdigest()


def _row(
    memory_id: str,
    *,
    project: str = "neurons",
    authorization_status: str = "active",
    outbox_status: str | None = None,
    projection_id: int = 1,
) -> dict:
    content_hash = _hash(memory_id)
    instant = datetime(2026, 1, 1, tzinfo=timezone.utc)
    has_outbox = outbox_status is not None
    return {
        "memory_id": memory_id,
        "project": project,
        "card_type": "decision",
        "title": "Bearer sk-test-secret and /Users/private/replay-path",
        "summary": "sensitive replay summary",
        "typed_payload": {"note": "raw transcript-like private body"},
        "lifecycle_state": "accepted",
        "authorization_status": authorization_status,
        "currentness": "current",
        "valid_from": instant,
        "valid_to": None,
        "content_hash": content_hash,
        "created_at": instant,
        "updated_at": instant,
        "observed_at": None,
        "outbox_projection_id": projection_id if has_outbox else None,
        "outbox_source_revision": content_hash if has_outbox else None,
        "outbox_content_hash": content_hash if has_outbox else None,
        "outbox_status": outbox_status,
        "has_active_outbox": outbox_status in {"queued", "processing"},
    }


class FakeStore:
    def __init__(self, rows):
        self.rows = sorted((dict(row) for row in rows), key=lambda item: item["memory_id"])
        self.apply_calls = []
        self.next_projection_id = 10_000

    @contextmanager
    def transaction(self):
        yield self

    def list_active_memory_card_graph_projection_states(
        self,
        *,
        projects=None,
        memory_ids=None,
        after_memory_id=None,
        batch_size=500,
        conn=None,
    ):
        assert conn is self
        rows = [row for row in self.rows if row["authorization_status"] == "active"]
        if projects is not None:
            rows = [row for row in rows if row["project"] in set(projects)]
        if memory_ids is not None:
            rows = [row for row in rows if row["memory_id"] in set(memory_ids)]
        if after_memory_id:
            rows = [row for row in rows if row["memory_id"] > after_memory_id]
        return [dict(row) for row in rows[:batch_size]]

    def apply_graph_replay_missing_targets(self, targets, *, conn=None):
        assert conn is self
        self.apply_calls.append([dict(target) for target in targets])
        enqueued = 0
        requeued = 0
        for target in targets:
            row = next(item for item in self.rows if item["memory_id"] == target["memory_id"])
            assert row["authorization_status"] == "active"
            if target["replay_classification"] == "no_outbox":
                assert row["outbox_projection_id"] is None
                row["outbox_projection_id"] = self.next_projection_id
                self.next_projection_id += 1
                row["outbox_source_revision"] = row["content_hash"]
                row["outbox_content_hash"] = row["content_hash"]
                row["outbox_status"] = "queued"
                row["has_active_outbox"] = True
                enqueued += 1
            else:
                assert target["replay_classification"] == "completed_missing_node"
                assert row["outbox_status"] == "completed"
                row["outbox_status"] = "queued"
                row["has_active_outbox"] = True
                requeued += 1
        return {"enqueued_count": enqueued, "requeued_count": requeued}


class FakeGraph:
    def __init__(self, *, present=(), fail: bool = False):
        self.present = set(present)
        self.fail = fail
        self.calls = []

    def authority_memory_ids_present(self, memory_ids, *, brain_id):
        self.calls.append((tuple(memory_ids), brain_id))
        if self.fail:
            raise RuntimeError("Neo4j at private-host failed with Bearer sk-live-secret")
        return set(memory_ids) & self.present


def _install(monkeypatch, store, graph):
    monkeypatch.setattr(graph_replay_cli, "PgVectorStore", lambda dsn: store)
    monkeypatch.setattr(
        graph_replay_cli,
        "build_graph_adapter_from_env",
        lambda *args, **kwargs: graph,
    )


def _env():
    return {"NEURON_LBRAIN_PGVECTOR_DSN": "postgresql://example.invalid/db"}


def _fixture_rows():
    return [
        _row("aa-no-outbox"),
        _row("ab-completed-missing", outbox_status="completed", projection_id=11),
        _row("ac-disabled", authorization_status="disabled"),
        _row("ad-completed-present", outbox_status="completed", projection_id=12),
        _row("ae-already-queued", outbox_status="queued", projection_id=13),
    ]


def test_dry_run_selects_only_active_missing_rows_and_writes_nothing(monkeypatch, capsys):
    store = FakeStore(_fixture_rows())
    graph = FakeGraph(present={"ad-completed-present"})
    _install(monkeypatch, store, graph)

    rc = graph_replay_cli.main(["--limit", "10"], environ=_env())

    assert rc == 0
    out = json.loads(capsys.readouterr().out)
    assert out["status"] == "planned"
    assert out["dry_run"] is True
    assert out["classification_counts"] == {"no_outbox": 1, "completed_missing_node": 1}
    assert out["missing_count"] == 2
    assert out["already_present_in_neo4j_count"] == 1
    assert out["enqueued_count"] == 0
    assert out["requeued_count"] == 0
    assert out["mutation_performed"] is False
    assert store.apply_calls == []
    rendered = json.dumps(out, sort_keys=True)
    assert "aa-no-outbox" not in rendered
    assert "ab-completed-missing" not in rendered
    assert "sk-test-secret" not in rendered
    assert "/Users/private" not in rendered
    assert "raw transcript-like" not in rendered


def test_apply_requires_expected_count_before_backend_or_store_access(capsys):
    rc = graph_replay_cli.main(["--apply"], environ=_env())

    assert rc == 2
    out = json.loads(capsys.readouterr().out)
    assert out["status"] == "expected_count_required"
    assert out["mutation_performed"] is False


def test_expected_count_mismatch_fails_closed_without_mutation(monkeypatch, capsys):
    store = FakeStore(_fixture_rows())
    graph = FakeGraph(present={"ad-completed-present"})
    _install(monkeypatch, store, graph)

    rc = graph_replay_cli.main(["--apply", "--expected-count", "3", "--limit", "10"], environ=_env())

    assert rc == 2
    out = json.loads(capsys.readouterr().out)
    assert out["status"] == "expected_count_mismatch"
    assert out["missing_count"] == 2
    assert out["mutation_performed"] is False
    assert store.apply_calls == []


def test_apply_enqueues_and_requeues_both_classes_then_rerun_is_idempotent(monkeypatch, capsys):
    store = FakeStore(_fixture_rows())
    graph = FakeGraph(present={"ad-completed-present"})
    _install(monkeypatch, store, graph)

    rc = graph_replay_cli.main(["--apply", "--expected-count", "2", "--limit", "10"], environ=_env())

    assert rc == 0
    out = json.loads(capsys.readouterr().out)
    assert out["status"] == "applied"
    assert out["enqueued_count"] == 1
    assert out["requeued_count"] == 1
    assert out["mutation_performed"] is True
    assert len(store.apply_calls) == 1
    assert {item["replay_classification"] for item in store.apply_calls[0]} == {"no_outbox", "completed_missing_node"}

    capsys.readouterr()
    rc = graph_replay_cli.main(["--limit", "10"], environ=_env())
    assert rc == 0
    second = json.loads(capsys.readouterr().out)
    assert second["missing_count"] == 0
    assert second["classification_counts"] == {"no_outbox": 0, "completed_missing_node": 0}
    assert len(store.apply_calls) == 1


def test_neo4j_unavailable_fails_closed_without_mutation_or_secret_leak(monkeypatch, capsys):
    store = FakeStore(_fixture_rows())
    graph = FakeGraph(fail=True)
    _install(monkeypatch, store, graph)

    rc = graph_replay_cli.main(["--apply", "--expected-count", "2", "--limit", "10"], environ=_env())

    assert rc == 1
    out = json.loads(capsys.readouterr().out)
    assert out["status"] == "graph_unavailable"
    assert out["mutation_performed"] is False
    assert store.apply_calls == []
    rendered = json.dumps(out, sort_keys=True)
    assert "private-host" not in rendered
    assert "sk-live-secret" not in rendered


def test_memory_ids_file_is_positive_allowlist(monkeypatch, capsys, tmp_path):
    store = FakeStore(_fixture_rows())
    graph = FakeGraph(present={"ad-completed-present"})
    _install(monkeypatch, store, graph)
    allowlist = tmp_path / "ids.txt"
    allowlist.write_text("ab-completed-missing\nac-disabled\n", encoding="utf-8")

    rc = graph_replay_cli.main(["--memory-ids-file", str(allowlist), "--limit", "10"], environ=_env())

    assert rc == 0
    out = json.loads(capsys.readouterr().out)
    assert out["classification_counts"] == {"no_outbox": 0, "completed_missing_node": 1}
    assert out["missing_count"] == 1
    assert "ab-completed-missing" not in json.dumps(out)


def test_dry_run_and_apply_together_are_rejected_with_exit_2():
    with pytest.raises(SystemExit) as excinfo:
        graph_replay_cli.main(["--dry-run", "--apply"], environ=_env())
    assert excinfo.value.code == 2


def test_command_is_registered_as_human_gated_additive_repair():
    from agent_knowledge.cli import COMMAND_HANDLERS, COMMAND_METADATA

    assert "pg-graph-replay-missing" in COMMAND_HANDLERS
    assert COMMAND_METADATA["pg-graph-replay-missing"] == {
        "runtime_category": "human_gated_additive_repair",
        "deletion_candidate": False,
        "live_mutation_requires_approval": True,
    }
