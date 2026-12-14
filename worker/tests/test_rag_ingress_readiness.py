from __future__ import annotations

import hashlib
import json
import os
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
import zstandard as zstd

from agent_knowledge.rag_ingress.product_surface_switch_plan import (
    build_m9_product_surface_switch_plan,
)
from agent_knowledge.rag_ingress.retirement_readiness import (
    build_m9_derived_memory_authority_evidence_packet,
    build_m9_legacy_retirement_plan,
    build_m9_legacy_retirement_readiness_report,
    build_m9_product_surface_evidence_packet,
)
from agent_knowledge.rag_ingress.payload_compaction import compact as compact_payloads
from agent_knowledge.rag_ingress.state_db import (
    CommandResultSpec,
    DeliveryJobSpec,
    RAGIngressStateDB,
)
from agent_knowledge.rag_ingress.state_shadow_readiness import (
    build_state_shadow_readiness_report,
)


def _private_dir(tmp_path: Path) -> Path:
    private = tmp_path / "private"
    private.mkdir(mode=0o700)
    os.chmod(private, 0o700)
    return private


def _legacy_ledger(path: Path, *, queued: int = 0) -> None:
    with sqlite3.connect(path) as connection:
        connection.execute(
            """
            CREATE TABLE knowledge_items (
                knowledge_id TEXT PRIMARY KEY,
                status TEXT NOT NULL,
                ingress_job_id TEXT DEFAULT ''
            )
            """
        )
        for index in range(queued):
            connection.execute(
                """
                INSERT INTO knowledge_items (knowledge_id, status, ingress_job_id)
                VALUES (?, 'queued', ?)
                """,
                (f"kn_{index}", f"job_{index}"),
            )


def _accepted_product_surface_packet() -> dict[str, object]:
    return build_m9_product_surface_evidence_packet(
        dry_run=True,
        redact_paths=True,
        reason="unit product surface evidence",
        mcp_state_db_recall_configured=True,
        codex_hook_state_db_recall_configured=True,
        session_entry_hook_state_db_recall_configured=True,
        mcp_evidence_mode="config",
        codex_hook_evidence_mode="config",
        session_entry_hook_evidence_mode="config",
    )


def _accepted_authority_packet() -> dict[str, object]:
    return build_m9_derived_memory_authority_evidence_packet(
        dry_run=True,
        redact_paths=True,
        reason="unit authority evidence",
        authority="renamed-ledger-owned",
        reviewed_authority_disposition=True,
    )


def _readiness_payload(*, key: str, body: str) -> dict[str, object]:
    return {
        "schemaVersion": "rag_ingress_enqueue.v1",
        "source": {"provider": "pytest", "project": "retirement-readiness"},
        "payload": {
            "kind": "redacted_rag_ready_document",
            "redactionVersion": "redaction.v2",
            "document": {
                "body": body,
                "metadata": {
                    "type": "conversation_chunk",
                    "project": "retirement-readiness",
                },
            },
        },
        "contentHash": "sha256:" + hashlib.sha256(body.encode("utf-8")).hexdigest(),
        "targetProfile": "index-transcript-memory",
        "kind": "conversation_chunk",
        "idempotencyKey": key,
    }


def _record_succeeded_delivery(state_db: RAGIngressStateDB, payload: dict[str, object]) -> str:
    key = str(payload["idempotencyKey"])
    payload_hash = str(payload["contentHash"])
    suffix = hashlib.sha256(key.encode("utf-8")).hexdigest()[:12]
    job_id = f"job-{suffix}"
    assert state_db.record_delivery_payload(payload) == "recorded"
    result = state_db.command_transaction().execute(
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
    assert result.status == "completed"
    assert job_id in result.delivery_job_ids
    state_db.record_delivery_evidence(
        job_id,
        status="succeeded",
        dataset_ref="target-ref",
        document_ref="document-ref",
        run="run-ref",
    )
    return job_id


def _archive_backed_state(
    tmp_path: Path,
    *,
    key: str,
    body: str,
) -> tuple[Path, Path, Path, Path, str]:
    private = _private_dir(tmp_path)
    state_db_path = private / "rag-ingress-state.sqlite"
    ledger = private / "legacy-ledger.sqlite"
    queue = private / "queue"
    archive_dir = tmp_path / "payload-archive"
    state_db = RAGIngressStateDB(state_db_path, payload_archive_dir=archive_dir)
    payload = _readiness_payload(key=key, body=body)
    _record_succeeded_delivery(state_db, payload)
    _legacy_ledger(ledger)
    queue.mkdir()
    row = state_db.get_row("delivery_payloads", "idempotency_key", key)
    assert row["storage_kind"] == "archive_zstd"
    assert row["payload_json"] == ""
    return state_db_path, ledger, queue, archive_dir, str(row["payload_ref"])


def _readiness_report(
    *,
    state_db_path: Path,
    ledger: Path,
    queue: Path,
    payload_archive_dir: Path | None = None,
) -> dict[str, object]:
    return build_m9_legacy_retirement_readiness_report(
        state_db_path=state_db_path,
        legacy_ledger_path=ledger,
        queue_root=queue,
        dry_run=True,
        redact_paths=True,
        payload_archive_dir=payload_archive_dir,
        derived_memory_authority="not-evaluated",
        product_surface_evidence=_accepted_product_surface_packet(),
        derived_memory_authority_evidence=_accepted_authority_packet(),
    )


def test_state_shadow_readiness_missing_candidate_does_not_create_db(tmp_path: Path):
    private = _private_dir(tmp_path)
    state_db = private / "missing-state.sqlite"
    ledger = private / "legacy-ledger.sqlite"
    queue = private / "queue"
    _legacy_ledger(ledger)
    queue.mkdir()

    report = build_state_shadow_readiness_report(
        state_db_path=state_db,
        legacy_ledger_path=ledger,
        queue_root=queue,
        dry_run=True,
        redact_paths=True,
    )

    assert not state_db.exists()
    assert report["mutation_performed"] is False
    assert report["network_used"] is False
    assert report["raw_paths_printed"] is False
    assert report["state_db_candidate"]["exists"] is False
    assert "state_db_candidate_missing" in report["blocking_codes"]
    assert report["cutover_status"] == "cutover_blocked"


def test_state_shadow_readiness_empty_candidate_is_green_but_not_cutover(tmp_path: Path):
    private = _private_dir(tmp_path)
    state_db = private / "rag-ingress-state.sqlite"
    ledger = private / "legacy-ledger.sqlite"
    queue = private / "queue"
    RAGIngressStateDB(state_db)
    _legacy_ledger(ledger)
    queue.mkdir()

    report = build_state_shadow_readiness_report(
        state_db_path=state_db,
        legacy_ledger_path=ledger,
        queue_root=queue,
        dry_run=True,
        redact_paths=True,
        now_iso="2026-06-13T00:00:00+00:00",
    )

    assert report["blockers"] == []
    assert report["shadow_readiness_status"] == "shadow_ready_pending_external_gates"
    assert report["production_authority_status"] == "NO-GO"
    assert report["cutover_status"] == "cutover_blocked"
    assert report["soak"]["green_this_run"] is True
    assert report["soak"]["consecutive_green_runs"] == 1


def test_state_shadow_readiness_blocks_undispositioned_legacy_mismatch(tmp_path: Path):
    private = _private_dir(tmp_path)
    state_db = private / "rag-ingress-state.sqlite"
    ledger = private / "legacy-ledger.sqlite"
    queue = private / "queue"
    RAGIngressStateDB(state_db)
    _legacy_ledger(ledger, queued=1)
    queue.mkdir()

    report = build_state_shadow_readiness_report(
        state_db_path=state_db,
        legacy_ledger_path=ledger,
        queue_root=queue,
        dry_run=True,
        redact_paths=True,
    )

    assert report["legacy_ledger"]["queued_ingress_count"] == 1
    assert report["parity_summary"]["legacy_shadow_mismatch_dispositioned"] is False
    assert "legacy_shadow_queued_count_mismatch" in report["blocking_codes"]


def test_product_surface_switch_plan_is_redacted_and_approval_gated():
    raw_ledger = "/private/example-agent-knowledge/ledger.sqlite"
    raw_state = "/private/example-agent-knowledge/rag-ingress-state.sqlite"
    raw_retired_index_bridge = "http://127.0.0.1:19380"

    plan = build_m9_product_surface_switch_plan(
        dry_run=True,
        redact_paths=True,
        reason="unit switch plan",
        agent_knowledge_command="agent-knowledge",
        project="workspace-index-advisor",
        ledger_path=raw_ledger,
        state_db_recall=raw_state,
        dataset_ids=("ds_transcript_memory",),
        index_url=raw_retired_index_bridge,
        token_env="RETIRED_INDEX_BRIDGE_API_KEY",
    )

    encoded = json.dumps(plan, sort_keys=True)
    assert plan["status"] == "ready_to_approve"
    assert plan["mutation_performed"] is False
    assert plan["provider_config_mutation_performed"] is False
    assert plan["network_used"] is False
    assert plan["approval_required_before_live_mutation"] is True
    assert raw_ledger not in encoded
    assert raw_state not in encoded
    assert raw_retired_index_bridge not in encoded
    assert "ds_transcript_memory" not in encoded


def test_product_surface_switch_plan_rejects_non_dry_run():
    with pytest.raises(ValueError, match="requires --dry-run"):
        build_m9_product_surface_switch_plan(
            dry_run=False,
            redact_paths=True,
            reason="unit switch plan",
            agent_knowledge_command="agent-knowledge",
            project="workspace-index-advisor",
            ledger_path="/private/example/ledger.sqlite",
            state_db_recall="/private/example/state.sqlite",
            dataset_ids=("ds_transcript_memory",),
        )


def test_retirement_readiness_blocks_without_live_evidence_packets(tmp_path: Path):
    private = _private_dir(tmp_path)
    state_db = private / "rag-ingress-state.sqlite"
    ledger = private / "legacy-ledger.sqlite"
    queue = private / "queue"
    RAGIngressStateDB(state_db)
    _legacy_ledger(ledger)
    queue.mkdir()

    report = build_m9_legacy_retirement_readiness_report(
        state_db_path=state_db,
        legacy_ledger_path=ledger,
        queue_root=queue,
        dry_run=True,
        redact_paths=True,
        derived_memory_authority="not-evaluated",
    )

    assert report["mutation_performed"] is False
    assert report["network_used"] is False
    assert report["legacy_retirement_status"] == "NO-GO"
    assert "product_surface_evidence_packet_required_for_live_closure" in report["blocking_codes"]
    assert "derived_memory_authority_evidence_packet_required_for_live_closure" in report["blocking_codes"]


def test_retirement_readiness_accepts_digest_bound_evidence_packets(tmp_path: Path):
    private = _private_dir(tmp_path)
    state_db = private / "rag-ingress-state.sqlite"
    ledger = private / "legacy-ledger.sqlite"
    queue = private / "queue"
    RAGIngressStateDB(state_db)
    _legacy_ledger(ledger)
    queue.mkdir()

    report = build_m9_legacy_retirement_readiness_report(
        state_db_path=state_db,
        legacy_ledger_path=ledger,
        queue_root=queue,
        dry_run=True,
        redact_paths=True,
        derived_memory_authority="not-evaluated",
        product_surface_evidence=_accepted_product_surface_packet(),
        derived_memory_authority_evidence=_accepted_authority_packet(),
    )

    assert report["retirement_readiness_status"] == "retirement_ready_for_operator_approval"
    assert report["legacy_retirement_status"] == "ready_for_operator_approval"
    assert report["blockers"] == []
    assert report["product_surface"]["evidence_source"] == "packet"
    assert report["derived_memory_authority"]["evidence_source"] == "packet"


def test_retirement_readiness_resolves_archive_payloads_transparently(tmp_path: Path, monkeypatch):
    monkeypatch.delenv("INGRESS_PAYLOAD_ARCHIVE_DIR", raising=False)
    state_db, ledger, queue, archive_dir, _payload_ref = _archive_backed_state(
        tmp_path,
        key="archive-readiness-ok",
        body="archive readiness body",
    )

    report = _readiness_report(
        state_db_path=state_db,
        ledger=ledger,
        queue=queue,
        payload_archive_dir=archive_dir,
    )

    coverage = report["state_db_product_coverage"]
    assert report["blockers"] == []
    assert coverage["succeeded_delivery_count"] == 1
    assert coverage["payload_missing_count"] == 0
    assert coverage["payload_hash_mismatch_count"] == 0
    assert coverage["matched_payload_type_counts"] == {"conversation_chunk": 1}


def test_retirement_readiness_uses_archive_env_when_dir_not_passed(tmp_path: Path, monkeypatch):
    state_db, ledger, queue, archive_dir, _payload_ref = _archive_backed_state(
        tmp_path,
        key="archive-readiness-env",
        body="archive readiness env body",
    )
    monkeypatch.setenv("INGRESS_PAYLOAD_ARCHIVE_DIR", str(archive_dir))

    report = _readiness_report(state_db_path=state_db, ledger=ledger, queue=queue)

    assert report["blockers"] == []
    assert report["state_db_product_coverage"]["payload_missing_count"] == 0


def test_retirement_readiness_reads_compacted_inline_payloads(tmp_path: Path, monkeypatch):
    monkeypatch.delenv("INGRESS_PAYLOAD_ARCHIVE_DIR", raising=False)
    private = _private_dir(tmp_path)
    state_db_path = private / "rag-ingress-state.sqlite"
    ledger = private / "legacy-ledger.sqlite"
    queue = private / "queue"
    state_db = RAGIngressStateDB(state_db_path)
    _record_succeeded_delivery(
        state_db,
        _readiness_payload(key="compacted-readiness-ok", body="compacted readiness body"),
    )
    _legacy_ledger(ledger)
    queue.mkdir()
    with sqlite3.connect(str(state_db_path)) as connection:
        connection.execute(
            "UPDATE delivery_payloads SET recorded_at = ? WHERE idempotency_key = ?",
            (
                (datetime.now(timezone.utc) - timedelta(days=40)).isoformat(),
                "compacted-readiness-ok",
            ),
        )
    assert compact_payloads(db_path=state_db_path, retention_days=14)["compacted"] == 1
    # The report opens the DB immutable, which ignores the WAL; checkpoint so
    # the compacted stub is what the report actually reads.
    with sqlite3.connect(str(state_db_path)) as connection:
        connection.execute("PRAGMA wal_checkpoint(TRUNCATE)")

    report = _readiness_report(state_db_path=state_db_path, ledger=ledger, queue=queue)

    coverage = report["state_db_product_coverage"]
    assert report["blockers"] == []
    assert coverage["payload_missing_count"] == 0
    assert coverage["payload_hash_mismatch_count"] == 0
    assert coverage["matched_payload_type_counts"] == {"conversation_chunk": 1}


def test_retirement_readiness_archive_payload_fails_closed_without_archive_config(
    tmp_path: Path,
    monkeypatch,
):
    monkeypatch.delenv("INGRESS_PAYLOAD_ARCHIVE_DIR", raising=False)
    state_db, ledger, queue, _archive_dir, _payload_ref = _archive_backed_state(
        tmp_path,
        key="archive-readiness-unconfigured",
        body="archive readiness unconfigured body",
    )

    report = _readiness_report(state_db_path=state_db, ledger=ledger, queue=queue)

    coverage = report["state_db_product_coverage"]
    assert coverage["payload_missing_count"] == 1
    assert coverage["payload_hash_mismatch_count"] == 0
    assert report["blocking_codes"] == ["state_db_payload_missing_for_succeeded_delivery"]
    assert report["legacy_retirement_status"] == "NO-GO"


def test_retirement_readiness_archive_payload_fails_closed_when_object_missing(
    tmp_path: Path,
    monkeypatch,
):
    monkeypatch.delenv("INGRESS_PAYLOAD_ARCHIVE_DIR", raising=False)
    state_db, ledger, queue, archive_dir, payload_ref = _archive_backed_state(
        tmp_path,
        key="archive-readiness-missing-object",
        body="archive readiness missing object body",
    )
    (archive_dir / payload_ref).unlink()

    report = _readiness_report(
        state_db_path=state_db,
        ledger=ledger,
        queue=queue,
        payload_archive_dir=archive_dir,
    )

    coverage = report["state_db_product_coverage"]
    assert coverage["payload_missing_count"] == 1
    assert report["blocking_codes"] == ["state_db_payload_missing_for_succeeded_delivery"]
    assert report["legacy_retirement_status"] == "NO-GO"


def test_retirement_readiness_archive_payload_fails_closed_when_object_corrupt(
    tmp_path: Path,
    monkeypatch,
):
    monkeypatch.delenv("INGRESS_PAYLOAD_ARCHIVE_DIR", raising=False)
    state_db, ledger, queue, archive_dir, payload_ref = _archive_backed_state(
        tmp_path,
        key="archive-readiness-corrupt-object",
        body="archive readiness corrupt object body",
    )
    archive_object = archive_dir / payload_ref
    archive_object.write_bytes(zstd.ZstdCompressor(level=3).compress(b"tampered payload"))

    report = _readiness_report(
        state_db_path=state_db,
        ledger=ledger,
        queue=queue,
        payload_archive_dir=archive_dir,
    )

    coverage = report["state_db_product_coverage"]
    assert coverage["payload_missing_count"] == 1
    assert report["blocking_codes"] == ["state_db_payload_missing_for_succeeded_delivery"]
    assert report["legacy_retirement_status"] == "NO-GO"


def test_legacy_retirement_plan_stays_blocked_until_readiness_is_ready(tmp_path: Path):
    private = _private_dir(tmp_path)
    state_db = private / "rag-ingress-state.sqlite"
    ledger = private / "legacy-ledger.sqlite"
    queue = private / "queue"
    RAGIngressStateDB(state_db)
    _legacy_ledger(ledger)
    queue.mkdir()
    readiness = build_m9_legacy_retirement_readiness_report(
        state_db_path=state_db,
        legacy_ledger_path=ledger,
        queue_root=queue,
        dry_run=True,
        redact_paths=True,
        derived_memory_authority="not-evaluated",
    )

    plan = build_m9_legacy_retirement_plan(
        dry_run=True,
        redact_paths=True,
        reason="unit legacy retirement plan",
        readiness_report=readiness,
    )

    assert plan["status"] == "blocked"
    assert plan["mutation_performed"] is False
    assert plan["network_used"] is False
    assert plan["approval_required_before_live_mutation"] is True
    assert "retirement_readiness_report_not_ready" in plan["blocking_codes"]
