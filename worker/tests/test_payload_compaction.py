"""Compaction keeps payloads restorable and SQL metadata filters working."""
from __future__ import annotations

import json
import sqlite3
import zlib
from datetime import datetime, timedelta, timezone

from agent_knowledge.rag_ingress import payload_compaction
from agent_knowledge.rag_ingress.payload_compaction import (
    build_stub,
    compact,
    decode_payload_row,
    ensure_compaction_schema,
    plan,
)

OLD = (datetime.now(timezone.utc) - timedelta(days=40)).isoformat()
NEW = (datetime.now(timezone.utc) - timedelta(days=2)).isoformat()


def _envelope(project="p1", body="x" * 5000):
    return {
        "schemaVersion": "rag_ingress_enqueue.v1",
        "kind": "conversation_chunk",
        "source": {"project": project},
        "payload": {"document": {
            "body": body,
            "metadata": {"project": project, "type": "conversation_chunk"},
        }},
    }


def _db(tmp_path, rows):
    path = tmp_path / "ingest-state.sqlite"
    con = sqlite3.connect(str(path))
    con.execute("CREATE TABLE delivery_payloads ("
                "idempotency_key TEXT PRIMARY KEY, payload_hash TEXT NOT NULL, "
                "envelope_fingerprint TEXT NOT NULL DEFAULT '', payload_json TEXT NOT NULL, "
                "recorded_at TEXT NOT NULL)")
    for key, env, at in rows:
        con.execute("INSERT INTO delivery_payloads (idempotency_key, payload_hash, payload_json, recorded_at) "
                    "VALUES (?, ?, ?, ?)", (key, "sha256:abc", json.dumps(env), at))
    con.commit()
    con.close()
    return path


def test_stub_preserves_json_extract_fields():
    stub = json.loads(build_stub(_envelope(project="alpha")))
    con = sqlite3.connect(":memory:")
    con.execute("CREATE TABLE t (payload_json TEXT)")
    con.execute("INSERT INTO t VALUES (?)", (json.dumps(stub),))
    project = con.execute(
        "SELECT json_extract(payload_json, '$.payload.document.metadata.project') FROM t"
    ).fetchone()[0]
    kind = con.execute(
        "SELECT json_extract(payload_json, '$.payload.document.metadata.type') FROM t"
    ).fetchone()[0]
    assert project == "alpha"
    assert kind == "conversation_chunk"


def test_compact_restores_exact_envelope_and_keeps_json_extract(tmp_path):
    old = _envelope(project="old-project", body="A" * 20000)
    recent = _envelope(project="new-project", body="B" * 30000)
    path = _db(tmp_path, [("old", old, OLD), ("new", recent, NEW)])

    before = plan(db_path=path, retention_days=14)
    assert before["eligible"] == 1
    assert before["mutation_performed"] is False

    result = compact(db_path=path, retention_days=14, vacuum=False)
    assert result["compacted"] == 1
    assert result["freed_bytes"] > 0

    con = sqlite3.connect(str(path))
    con.row_factory = sqlite3.Row
    old_row = dict(con.execute(
        "SELECT * FROM delivery_payloads WHERE idempotency_key='old'").fetchone())
    new_row = dict(con.execute(
        "SELECT * FROM delivery_payloads WHERE idempotency_key='new'").fetchone())
    count = con.execute(
        "SELECT count(*) FROM delivery_payloads WHERE json_valid(payload_json)=1 "
        "AND json_extract(payload_json, '$.payload.document.metadata.project')='old-project'"
    ).fetchone()[0]
    con.close()

    assert decode_payload_row(old_row) == old
    assert decode_payload_row(new_row) == recent
    assert old_row["payload_json_zlib"] is not None
    assert new_row["payload_json_zlib"] is None
    assert count == 1


def test_plan_counts_only_uncompacted_aged_rows(tmp_path):
    old = _envelope(body="Z" * 10000)
    path = _db(tmp_path, [("old", old, OLD)])
    con = sqlite3.connect(str(path))
    ensure_compaction_schema(con)
    blob = zlib.compress(json.dumps(old).encode(), 6)
    con.execute("UPDATE delivery_payloads SET payload_json_zlib=? WHERE idempotency_key='old'", (blob,))
    con.commit()
    con.close()
    assert plan(db_path=path, retention_days=14)["eligible"] == 0


def test_decode_returns_none_for_corrupt_blob():
    assert decode_payload_row({"payload_json_zlib": b"not-zlib", "payload_json": ""}) is None
    assert decode_payload_row({"payload_json_zlib": None, "payload_json": "not-json"}) is None


def test_compact_excludes_pi_source_stream_rows(tmp_path):
    pi_env = _envelope(project="pi-project", body="P" * 20000)
    pi_env["piSourceStream"] = {"attestation": {"provider": "pi-test"}, "records": []}
    plain_env = _envelope(project="plain-project", body="Q" * 20000)
    path = _db(tmp_path, [("pi-old", pi_env, OLD), ("plain-old", plain_env, OLD)])

    assert plan(db_path=path, retention_days=14)["eligible"] == 1

    result = compact(db_path=path, retention_days=14, vacuum=False)
    assert result["compacted"] == 1

    con = sqlite3.connect(str(path))
    con.row_factory = sqlite3.Row
    pi_row = dict(con.execute(
        "SELECT * FROM delivery_payloads WHERE idempotency_key='pi-old'").fetchone())
    plain_row = dict(con.execute(
        "SELECT * FROM delivery_payloads WHERE idempotency_key='plain-old'").fetchone())
    con.close()

    # piSourceStream readers select on the inline JSON, so Pi envelopes are
    # never compacted behind a stub that drops the wire field.
    assert pi_row["payload_json_zlib"] is None
    assert decode_payload_row(pi_row) == pi_env
    assert plain_row["payload_json_zlib"] is not None
    assert decode_payload_row(plain_row) == plain_env


def test_plan_sees_committed_wal_rows_before_checkpoint(tmp_path):
    path = tmp_path / "ingest-state.sqlite"
    writer = sqlite3.connect(str(path))
    try:
        writer.execute("PRAGMA journal_mode=WAL")
        writer.execute("CREATE TABLE delivery_payloads ("
                       "idempotency_key TEXT PRIMARY KEY, payload_hash TEXT NOT NULL, "
                       "payload_json TEXT NOT NULL, recorded_at TEXT NOT NULL)")
        writer.execute(
            "INSERT INTO delivery_payloads VALUES (?, ?, ?, ?)",
            ("wal-old", "sha256:abc", json.dumps(_envelope(body="W" * 5000)), OLD),
        )
        writer.commit()
        # Writer stays open: the row lives only in the WAL, uncheckpointed.
        report = plan(db_path=path, retention_days=14)
        assert report["eligible"] == 1
    finally:
        writer.close()


def test_compact_reports_committed_rows_when_vacuum_fails(tmp_path, monkeypatch):
    path = _db(tmp_path, [("old", _envelope(body="V" * 20000), OLD)])

    class FailingVacuumConnection(sqlite3.Connection):
        def execute(self, sql, *args, **kwargs):
            if str(sql).strip().upper() == "VACUUM":
                raise sqlite3.OperationalError("vacuum failed (simulated)")
            return super().execute(sql, *args, **kwargs)

    real_connect = sqlite3.connect

    def connect(*args, **kwargs):
        kwargs["factory"] = FailingVacuumConnection
        return real_connect(*args, **kwargs)

    monkeypatch.setattr(payload_compaction.sqlite3, "connect", connect)

    report = compact(db_path=path, retention_days=14, vacuum=True)

    assert report["compacted"] == 1
    assert report["mutation_performed"] is True
    assert report["vacuumed"] is False
    assert report["vacuum_failed"] is True

    con = sqlite3.connect(str(path))
    con.row_factory = sqlite3.Row
    row = dict(con.execute(
        "SELECT * FROM delivery_payloads WHERE idempotency_key='old'").fetchone())
    con.close()
    assert row["payload_json_zlib"] is not None
    assert decode_payload_row(row)["payload"]["document"]["body"] == "V" * 20000


def test_main_activation_required(tmp_path, capsys):
    from agent_knowledge.rag_ingress import payload_compaction
    path = _db(tmp_path, [])
    code = payload_compaction.main(["--db", str(path)])
    assert code == 0
    report = json.loads(capsys.readouterr().out)
    assert report["status"] == "planned"
