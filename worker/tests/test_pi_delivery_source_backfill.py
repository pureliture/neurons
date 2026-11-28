"""Synthetic StateDB -> Pi snapshot lane; no live DB, model or Neo4j access."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path

import pytest

from agent_knowledge.couchdb_source import document_model as dm
from agent_knowledge.llm_brain_core import couchdb_projection_cli
from agent_knowledge.llm_brain_core.pi_compact import correction_cli
from agent_knowledge.rag_ingress.state_db import (
    CommandResultSpec,
    DeliveryJobSpec,
    RAGIngressStateDB,
)

PROJECT = "neurons"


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


def _state_db(tmp_path: Path) -> RAGIngressStateDB:
    private = tmp_path / "private"
    private.mkdir(mode=0o700)
    os.chmod(private, 0o700)
    return RAGIngressStateDB(private / "state.sqlite")


def _payload(key: str, wire: dict, *, project: str = PROJECT) -> dict:
    return {
        "schemaVersion": "rag_ingress_enqueue.v1",
        "source": {"provider": "pi-test", "project": project},
        "payload": {
            "kind": "redacted_rag_ready_document",
            "redactionVersion": dm.REDACTION_VERSION,
            "document": {
                "body": "redacted body",
                "metadata": {"type": "conversation_chunk", "project": project},
            },
        },
        "contentHash": "sha256:" + hashlib.sha256(key.encode()).hexdigest(),
        "targetProfile": "index-transcript-memory",
        "kind": "conversation_chunk",
        "idempotencyKey": key,
        "piSourceStream": wire,
    }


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


def test_helper_reads_succeeded_wire_as_canonical_snapshot(tmp_path: Path) -> None:
    state_db = _state_db(tmp_path)
    _record_payload(state_db, _payload("succeeded-key", _wire()))
    _record_payload(state_db, _payload("pending-key", _wire()), status="pending")

    snapshots, gaps = correction_cli.iter_delivery_source_snapshots(
        state_db, project=PROJECT
    )

    assert gaps == ()
    assert len(snapshots) == 1
    snapshot = snapshots[0]
    assert snapshot["kind"] == "pi_source_snapshot"
    assert snapshot["project"] == PROJECT
    attestation, records = correction_cli.load_source_snapshot(snapshot)
    assert attestation.provider == "pi-test"
    assert len(records) == 3


def test_helper_reports_wire_gaps_without_returning_source(tmp_path: Path) -> None:
    state_db = _state_db(tmp_path)
    wire = _wire()
    wire["schema_version"] = "pi_source_stream.v2"
    _record_payload(state_db, _payload("bad-schema", wire))

    snapshots, gaps = correction_cli.iter_delivery_source_snapshots(state_db)

    assert snapshots == ()
    assert gaps == ("pi_delivery_pi_source_schema_unsupported",)
    assert "pi-source-session" not in json.dumps(gaps)


def _fake_pipeline(seen: list[dict]):
    def pipeline(*, snapshot: dict, **_kwargs) -> dict:
        seen.append(snapshot)
        return {"status": "ok", "counts": {"windows_promoted": 1}}

    return pipeline


def test_backfill_state_lane_uses_helper_and_keeps_report_public(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    state_db = _state_db(tmp_path)
    _record_payload(state_db, _payload("succeeded-key", _wire()))
    seen: list[dict] = []
    monkeypatch.setattr(correction_cli, "run_pi_window_pipeline", _fake_pipeline(seen))

    report = couchdb_projection_cli.run_pi_backfill(
        state_db=state_db,
        project=PROJECT,
        pg=object(),
        store=object(),
        client=object(),
    )

    assert report["status"] == "ok"
    assert report["pi"]["source_lane"] == "delivery_state_db"
    assert len(seen) == 1
    assert seen[0]["kind"] == "pi_source_snapshot"
    assert "user fact about project alpha" not in json.dumps(report, sort_keys=True)


def test_backfill_invalid_wire_gap_does_not_advance_cursor(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    state_db = _state_db(tmp_path)
    wire = _wire()
    wire["records"][0]["redacted_text"] = "/Users/example/.codex/private/token-value"
    _record_payload(state_db, _payload("unredacted", wire))
    seen: list[dict] = []
    monkeypatch.setattr(correction_cli, "run_pi_window_pipeline", _fake_pipeline(seen))

    report = couchdb_projection_cli.run_pi_backfill(
        state_db=state_db,
        project=PROJECT,
        pg=object(),
        store=object(),
        client=object(),
    )

    assert report["status"] == "failed"
    assert "pi_delivery_wire_unredacted" in report["pi"]["gaps"]
    assert report["pi"]["counts"]["cursor_advances"] == 0
    assert seen == []
    assert "/Users/example/.codex/private/token-value" not in json.dumps(
        report, sort_keys=True
    )


def test_file_source_path_is_preserved(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    state_db = _state_db(tmp_path)
    wire = _wire()
    wire["schema_version"] = "pi_source_stream.v2"
    _record_payload(state_db, _payload("bad-schema", wire))
    source = tmp_path / "source.jsonl"
    source.write_text(
        json.dumps(
            {
                "kind": "pi_source_snapshot",
                "project": PROJECT,
                "attestation": _wire()["attestation"],
                "records": _wire()["records"],
            }
        )
        + "\n",
        encoding="utf-8",
    )
    seen: list[dict] = []
    monkeypatch.setattr(correction_cli, "run_pi_window_pipeline", _fake_pipeline(seen))

    report = couchdb_projection_cli.run_pi_backfill(
        pi_source_jsonl=source,
        state_db=state_db,
        project=PROJECT,
        pg=object(),
        store=object(),
        client=object(),
    )

    assert report["status"] == "ok"
    assert report["pi"]["source_lane"] == "jsonl"
    assert len(seen) == 1
