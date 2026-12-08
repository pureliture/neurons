from __future__ import annotations

import hashlib
import json
import os
import sqlite3
from pathlib import Path

from agent_knowledge.rag_ingress.backfill_apply import apply_backfill_to_state_db
from agent_knowledge.rag_ingress.delivery_payload_gate import PAYLOAD_OK, resolve_delivery_payload
from agent_knowledge.rag_ingress.state_db import RAGIngressStateDB


def _payload(*, key="k1", body="hello delivery body"):
    return {
        "schemaVersion": "rag_ingress_enqueue.v1",
        "source": {"host": "mac_mini", "producer": "test", "provider": "codex", "project": "p"},
        "payload": {
            "kind": "redacted_rag_ready_document",
            "redactionVersion": "redaction.v2",
            "document": {
                "filename": "doc.md",
                "contentType": "text/markdown",
                "body": body,
                "metadata": {"type": "conversation_chunk", "knowledge_id": f"kn_{key}"},
            },
        },
        "contentHash": "sha256:" + hashlib.sha256(body.encode("utf-8")).hexdigest(),
        "targetProfile": "index-transcript-memory",
        "kind": "conversation_chunk",
        "idempotencyKey": key,
    }


def _private_dir(tmp_path) -> Path:
    private = tmp_path / "private"
    private.mkdir(parents=True, exist_ok=True)
    os.chmod(private, 0o700)
    return private


def _state_db(tmp_path, archive_dir: Path | None = None) -> RAGIngressStateDB:
    private = _private_dir(tmp_path)
    return RAGIngressStateDB(private / "state.sqlite", payload_archive_dir=archive_dir)


def _seed(state_db: RAGIngressStateDB, *payloads: dict) -> None:
    result = apply_backfill_to_state_db(state_db=state_db, payloads=list(payloads), dry_run=False)
    assert result["conflict_count"] == 0


def test_archive_opt_in_records_metadata_and_reads_payload_transparently(tmp_path, monkeypatch):
    monkeypatch.delenv("INGRESS_PAYLOAD_ARCHIVE_DIR", raising=False)
    archive_dir = tmp_path / "payload-archive"
    state_db = _state_db(tmp_path, archive_dir)
    payload = _payload(key="archive-a", body="archive body " * 100)

    _seed(state_db, payload)

    row = state_db.get_row("delivery_payloads", "idempotency_key", "archive-a")
    assert row["storage_kind"] == "archive_zstd"
    assert row["payload_json"] == ""
    assert row["payload_ref"]
    assert row["payload_bytes"] > 0
    assert row["payload_compressed_bytes"] > 0
    assert row["payload_codec"] == "zstd"
    archive_object = archive_dir / row["payload_ref"]
    assert archive_object.is_file()
    assert state_db.get_delivery_payload("archive-a") == payload

    resolved, gate = resolve_delivery_payload(
        state_db,
        idempotency_key="archive-a",
        expected_payload_hash=payload["contentHash"],
    )
    assert gate == PAYLOAD_OK
    assert resolved == payload


def test_archive_env_opt_in_and_default_inline_behavior(tmp_path, monkeypatch):
    archive_dir = tmp_path / "env-payload-archive"
    monkeypatch.setenv("INGRESS_PAYLOAD_ARCHIVE_DIR", str(archive_dir))
    private = _private_dir(tmp_path)
    archive_db = RAGIngressStateDB(private / "env-state.sqlite")
    archive_payload = _payload(key="archive-env", body="env archive body " * 50)
    assert archive_db.record_delivery_payload(archive_payload) == "recorded"
    archive_row = archive_db.get_row("delivery_payloads", "idempotency_key", "archive-env")
    assert archive_row["storage_kind"] == "archive_zstd"
    assert archive_row["payload_json"] == ""
    assert archive_db.get_delivery_payload("archive-env") == archive_payload

    monkeypatch.delenv("INGRESS_PAYLOAD_ARCHIVE_DIR", raising=False)
    inline_db = RAGIngressStateDB(private / "inline-state.sqlite")
    inline_payload = _payload(key="inline-default", body="inline body")
    assert inline_db.record_delivery_payload(inline_payload) == "recorded"
    inline_row = inline_db.get_row("delivery_payloads", "idempotency_key", "inline-default")
    assert inline_row["storage_kind"] == "sqlite_inline"
    assert inline_row["payload_ref"] == ""
    assert inline_row["payload_json"] != ""
    assert inline_db.get_delivery_payload("inline-default") == inline_payload


def test_mixed_inline_and_archive_payloads_resolve_through_same_gate(tmp_path, monkeypatch):
    monkeypatch.delenv("INGRESS_PAYLOAD_ARCHIVE_DIR", raising=False)
    private = _private_dir(tmp_path)
    state_path = private / "state.sqlite"
    inline_db = RAGIngressStateDB(state_path)
    inline_payload = _payload(key="inline-mixed", body="inline mixed body")
    _seed(inline_db, inline_payload)

    archive_db = RAGIngressStateDB(state_path, payload_archive_dir=tmp_path / "payload-archive")
    archive_payload = _payload(key="archive-mixed", body="archive mixed body " * 80)
    _seed(archive_db, archive_payload)

    for payload in (inline_payload, archive_payload):
        resolved, gate = resolve_delivery_payload(
            archive_db,
            idempotency_key=payload["idempotencyKey"],
            expected_payload_hash=payload["contentHash"],
        )
        assert gate == PAYLOAD_OK
        assert resolved == payload

    inline_row = archive_db.get_row("delivery_payloads", "idempotency_key", "inline-mixed")
    archive_row = archive_db.get_row("delivery_payloads", "idempotency_key", "archive-mixed")
    assert inline_row["storage_kind"] == "sqlite_inline"
    assert inline_row["payload_json"] != ""
    assert archive_row["storage_kind"] == "archive_zstd"
    assert archive_row["payload_json"] == ""


def test_legacy_delivery_payload_schema_adds_archive_columns_without_rewrite(tmp_path, monkeypatch):
    monkeypatch.delenv("INGRESS_PAYLOAD_ARCHIVE_DIR", raising=False)
    private = _private_dir(tmp_path)
    state_path = private / "legacy-state.sqlite"
    payload = _payload(key="legacy-inline", body="legacy inline body")
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"))

    connection = sqlite3.connect(state_path)
    try:
        connection.execute(
            """
            CREATE TABLE delivery_payloads (
                idempotency_key TEXT PRIMARY KEY,
                payload_hash TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                recorded_at TEXT NOT NULL
            )
            """
        )
        connection.execute(
            "INSERT INTO delivery_payloads VALUES (?, ?, ?, ?)",
            ("legacy-inline", payload["contentHash"], canonical, "2026-01-01T00:00:00+00:00"),
        )
        connection.commit()
    finally:
        connection.close()
    os.chmod(state_path, 0o600)

    state_db = RAGIngressStateDB(state_path)
    row = state_db.get_row("delivery_payloads", "idempotency_key", "legacy-inline")
    assert row["storage_kind"] == "sqlite_inline"
    assert row["payload_ref"] == ""
    assert row["payload_bytes"] == 0
    assert row["payload_compressed_bytes"] == 0
    assert row["payload_codec"] == ""
    assert row["payload_json"] == canonical
    assert state_db.get_delivery_payload("legacy-inline") == payload


def test_archive_payload_fails_closed_when_archive_not_configured(tmp_path, monkeypatch):
    monkeypatch.delenv("INGRESS_PAYLOAD_ARCHIVE_DIR", raising=False)
    private = _private_dir(tmp_path)
    state_path = private / "state.sqlite"
    archive_db = RAGIngressStateDB(state_path, payload_archive_dir=tmp_path / "payload-archive")
    payload = _payload(key="archive-unavailable", body="archive unavailable body")
    assert archive_db.record_delivery_payload(payload) == "recorded"

    no_archive_db = RAGIngressStateDB(state_path)
    assert no_archive_db.get_delivery_payload("archive-unavailable") is None
