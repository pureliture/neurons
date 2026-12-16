from __future__ import annotations

import hashlib
import os
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path

from agent_knowledge.couchdb_source import document_model as dm
from agent_knowledge.llm_brain_core.pi_compact import correction_cli
from agent_knowledge.rag_ingress.payload_compaction import compact as compact_payloads
from agent_knowledge.rag_ingress.state_db import (
    CommandResultSpec,
    DeliveryJobSpec,
    RAGIngressStateDB,
)
from agent_knowledge.rag_ingress.temporal_metadata_backfill import (
    _payload_rows as backfill_payload_rows,
    _required_state_schema_preflight as backfill_preflight,
)
from agent_knowledge.rag_ingress.temporal_revision_rebuild import (
    _payload_rows as rebuild_payload_rows,
)


PROJECT = "consumer-archive-project"


def _private_dir(tmp_path: Path) -> Path:
    private = tmp_path / "private"
    private.mkdir(parents=True, exist_ok=True)
    os.chmod(private, 0o700)
    return private


def _archive_state_db(tmp_path: Path) -> RAGIngressStateDB:
    private = _private_dir(tmp_path)
    archive_root = tmp_path / "payload-archive"
    return RAGIngressStateDB(private / "state.sqlite", payload_archive_dir=archive_root)


def _payload(
    key: str,
    *,
    project: str = PROJECT,
    body: str = "redacted consumer body",
    wire: dict | None = None,
) -> dict:
    envelope = {
        "schemaVersion": "rag_ingress_enqueue.v1",
        "source": {"provider": "codex", "project": project},
        "payload": {
            "kind": "redacted_rag_ready_document",
            "redactionVersion": "redaction.v2",
            "document": {
                "body": body,
                "metadata": {"type": "conversation_chunk", "project": project},
            },
        },
        "contentHash": "sha256:" + hashlib.sha256(body.encode("utf-8")).hexdigest(),
        "targetProfile": "index-transcript-memory",
        "kind": "conversation_chunk",
        "idempotencyKey": key,
    }
    if wire is not None:
        envelope["piSourceStream"] = wire
    return envelope


def _record_payload(
    state_db: RAGIngressStateDB,
    payload: dict,
    *,
    status: str = "succeeded",
) -> None:
    assert state_db.record_delivery_payload(payload) == "recorded"
    key = str(payload["idempotencyKey"])
    payload_hash = str(payload["contentHash"])
    suffix = hashlib.sha256(key.encode()).hexdigest()[:12]
    job_id = f"job-{suffix}"
    state_db.command_transaction().execute(
        command_id=f"command-{suffix}",
        command_type="transcript_ingest",
        idempotency_key=key,
        payload_hash=payload_hash,
        result=CommandResultSpec(decision="accepted"),
        delivery_jobs=[
            DeliveryJobSpec(
                job_id=job_id,
                target_profile="index-transcript-memory",
                document_kind="conversation_chunk",
                idempotency_key=key,
                payload_hash=payload_hash,
            )
        ],
    )
    if status != "pending":
        state_db.record_delivery_evidence(job_id, status=status)


def _scan_columns(state_db: RAGIngressStateDB, key: str) -> tuple[str, str, str]:
    with state_db.connect() as connection:
        row = connection.execute(
            """
            SELECT storage_kind, payload_project, payload_document_type
            FROM delivery_payloads WHERE idempotency_key = ?
            """,
            (key,),
        ).fetchone()
    assert row is not None
    return (
        str(row["storage_kind"]),
        str(row["payload_project"]),
        str(row["payload_document_type"]),
    )


def test_scan_metadata_columns_populated_for_inline_and_archive_rows(tmp_path: Path) -> None:
    private = _private_dir(tmp_path / "inline-root")
    inline_db = RAGIngressStateDB(private / "state.sqlite")
    assert inline_db.record_delivery_payload(_payload("inline-key")) == "recorded"
    assert _scan_columns(inline_db, "inline-key") == (
        "sqlite_inline",
        PROJECT,
        "conversation_chunk",
    )

    archive_db = _archive_state_db(tmp_path / "archive-root")
    assert archive_db.record_delivery_payload(_payload("archive-key")) == "recorded"
    storage_kind, scan_project, scan_type = _scan_columns(archive_db, "archive-key")
    assert storage_kind == "archive_zstd"
    assert scan_project == PROJECT
    assert scan_type == "conversation_chunk"


def test_scan_metadata_falls_back_to_source_project_and_envelope_kind(tmp_path: Path) -> None:
    archive_db = _archive_state_db(tmp_path)
    payload = _payload("fallback-key")
    document = payload["payload"]["document"]
    document["metadata"] = {"type": "", "project": ""}
    assert archive_db.record_delivery_payload(payload) == "recorded"
    _kind, scan_project, scan_type = _scan_columns(archive_db, "fallback-key")
    assert scan_project == PROJECT
    assert scan_type == "conversation_chunk"


def test_backfill_preflight_accepts_archive_only_project_evidence(tmp_path: Path) -> None:
    state_db = _archive_state_db(tmp_path)
    _record_payload(state_db, _payload("archive-preflight-key"))

    assert backfill_preflight(state_db, project=PROJECT) is None
    other = backfill_preflight(state_db, project="some-other-project")
    assert other is not None
    assert other["error"] == "state_db_retained_payload_evidence_unavailable"


def test_backfill_payload_rows_include_archive_rows(tmp_path: Path) -> None:
    state_db = _archive_state_db(tmp_path)
    _record_payload(state_db, _payload("archive-scan-key"))
    _record_payload(state_db, _payload("other-project-key", project="other-project"))

    rows = list(backfill_payload_rows(state_db, project=PROJECT))

    keys = [row["idempotency_key"] for row in rows]
    assert keys == ["archive-scan-key"]
    assert rows[0]["delivery_status"] == "succeeded"


def test_revision_rebuild_payload_rows_include_archive_rows(tmp_path: Path) -> None:
    state_db = _archive_state_db(tmp_path)
    _record_payload(state_db, _payload("archive-revision-key"))
    _record_payload(state_db, _payload("other-project-key", project="other-project"))

    rows = list(rebuild_payload_rows(state_db, project=PROJECT))

    keys = [row.idempotency_key for row in rows]
    assert keys == ["archive-revision-key"]
    assert rows[0].delivery_status == "succeeded"


def _wire() -> dict:
    texts = ("user fact about project alpha", "", "assistant answer")
    digest = dm.PI_SOURCE_PREFIX_SEED
    byte_offset = 0
    records: list[dict] = []
    spans: list[dict] = []
    turns = 0
    compactions = 0
    for index, text in enumerate(texts):
        ordinal = index + 2
        is_compaction = index == 1
        kind = "compaction_complete" if is_compaction else "turn"
        role = None if is_compaction else ("user" if index % 2 == 0 else "assistant")
        turns += int(not is_compaction)
        compactions += int(is_compaction)
        raw_hash = dm.sha256_hash(f"raw-{ordinal}")
        digest = dm.sha256_hash(f"{digest}\n{ordinal}\n{kind}\n{raw_hash}")
        byte_end = byte_offset + len(text.encode("utf-8"))
        records.append(
            {
                "source_ordinal": ordinal,
                "position": {
                    "position_kind": "jsonl_bytes",
                    "raw_byte_start": ordinal * 100,
                    "raw_byte_end": ordinal * 100 + len(text.encode("utf-8")),
                    "sqlite_row_key": None,
                },
                "kind": kind,
                "role": role,
                "observed_at": None if is_compaction else f"2026-11-28T00:00:{ordinal:02d}Z",
                "timestamp_quality": "missing" if is_compaction else "exact_turn_ts",
                "redacted_text": text,
                "summary_context": "compaction notes" if is_compaction else None,
                "raw_record_sha256": raw_hash,
                "redacted_record_sha256": dm.sha256_hash(text),
                "prefix_digest_after": digest,
                "event_id_hash": None,
                "parent_id_hash": None,
            }
        )
        spans.append(
            {
                "source_ordinal": ordinal,
                "redacted_utf8_start": byte_offset,
                "redacted_utf8_end": byte_end,
            }
        )
        byte_offset = byte_end + 1
    return {
        "schema_version": dm.PI_SOURCE_WIRE_SCHEMA_VERSION,
        "provider": "pi-test",
        "session_id_hash": dm.sha256_hash("pi-session"),
        "source_locator_hash": dm.sha256_hash("/private/pi/session.jsonl"),
        "source_revision": "rev-001",
        "records": records,
        "spans": spans,
        "attestation": {
            "provider": "pi-test",
            "session_id_hash": dm.sha256_hash("pi-session"),
            "source_locator_hash": dm.sha256_hash("/private/pi/session.jsonl"),
            "source_revision": "rev-001",
            "scanned_ordinal_start": 2,
            "scanned_ordinal_end": len(texts) + 2,
            "total_raw_records": len(texts) + 2,
            "emitted_turn_records": turns,
            "emitted_compaction_records": compactions,
            "intentionally_filtered_records": 2,
            "corrupt_or_unknown_records": 0,
            "stream_complete": True,
            "compaction_events_preserved": True,
            "redaction_untruncated": True,
            "prefix_digest": digest,
            "redaction_version": dm.REDACTION_VERSION,
        },
        "extraction_eligible": True,
    }


def test_correction_snapshots_include_archive_wire_rows(tmp_path: Path) -> None:
    state_db = _archive_state_db(tmp_path)
    _record_payload(state_db, _payload("archive-wire-key", wire=_wire()))
    with state_db.connect() as connection:
        row = connection.execute(
            "SELECT payload_json, storage_kind FROM delivery_payloads WHERE idempotency_key = ?",
            ("archive-wire-key",),
        ).fetchone()
    assert row is not None
    assert str(row["storage_kind"]) == "archive_zstd"
    assert str(row["payload_json"]) == ""

    snapshots, gaps = correction_cli.iter_delivery_source_snapshots(
        state_db, project=PROJECT
    )

    assert gaps == ()
    assert len(snapshots) == 1
    assert snapshots[0]["kind"] == "pi_source_snapshot"
    assert snapshots[0]["project"] == PROJECT
    attestation, records = correction_cli.load_source_snapshot(snapshots[0])
    assert attestation.provider == "pi-test"
    assert len(records) == 3


def test_correction_snapshots_skip_archive_rows_without_wire_silently(tmp_path: Path) -> None:
    state_db = _archive_state_db(tmp_path)
    _record_payload(state_db, _payload("archive-wireless-key"))

    snapshots, gaps = correction_cli.iter_delivery_source_snapshots(
        state_db, project=PROJECT
    )

    assert snapshots == ()
    assert gaps == ()


def test_correction_snapshots_fail_closed_when_archive_unavailable(tmp_path: Path) -> None:
    state_db = _archive_state_db(tmp_path)
    _record_payload(state_db, _payload("archive-unavailable-key", wire=_wire()))
    private = state_db.path.parent
    reader_without_archive = RAGIngressStateDB(private / "state.sqlite", read_only=True)

    snapshots, gaps = correction_cli.iter_delivery_source_snapshots(
        reader_without_archive, project=PROJECT
    )

    assert snapshots == ()
    assert gaps == ("pi_delivery_payload_invalid",)

def test_correction_snapshots_include_pi_rows_skipped_by_compaction(tmp_path: Path) -> None:
    private = _private_dir(tmp_path)
    state_db = RAGIngressStateDB(private / "state.sqlite")
    _record_payload(state_db, _payload("pi-compaction-key", wire=_wire()))
    _record_payload(state_db, _payload("plain-compaction-key"))
    old = (datetime.now(timezone.utc) - timedelta(days=40)).isoformat()
    with sqlite3.connect(str(state_db.path)) as connection:
        connection.execute(
            "UPDATE delivery_payloads SET recorded_at = ? WHERE idempotency_key IN (?, ?)",
            (old, "pi-compaction-key", "plain-compaction-key"),
        )

    result = compact_payloads(db_path=state_db.path, retention_days=14)
    assert result["compacted"] == 1

    with state_db.connect() as connection:
        pi_row = connection.execute(
            "SELECT payload_json_zlib FROM delivery_payloads WHERE idempotency_key = ?",
            ("pi-compaction-key",),
        ).fetchone()
        plain_row = connection.execute(
            "SELECT payload_json_zlib FROM delivery_payloads WHERE idempotency_key = ?",
            ("plain-compaction-key",),
        ).fetchone()
    assert pi_row is not None and pi_row["payload_json_zlib"] is None
    assert plain_row is not None and plain_row["payload_json_zlib"] is not None

    snapshots, gaps = correction_cli.iter_delivery_source_snapshots(
        state_db, project=PROJECT
    )

    assert gaps == ()
    assert len(snapshots) == 1
    assert snapshots[0]["project"] == PROJECT
