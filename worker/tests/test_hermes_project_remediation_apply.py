"""Tests for the fail-closed Hermes remediation executor."""

from __future__ import annotations

import json
import os

from agent_knowledge.couchdb_source import document_model as dm
from agent_knowledge.couchdb_source.hermes_project_remediation import build_hermes_project_remediation_plan, selected_plan_document
from agent_knowledge.couchdb_source.hermes_project_remediation_apply import execute_plan, validate_plan_guards
from agent_knowledge.couchdb_source.source_store import InMemoryCouchDBSourceStore, payload_hash
from agent_knowledge.session_memory.transcript_model import TranscriptChunk, TranscriptSession

PROVIDER = "hermes"
PROFILE = "profile-a"
WORKSPACE = "workspace-one"
PROFILES = frozenset({PROFILE, "profile-b"})


def seed(store: InMemoryCouchDBSourceStore, raw_id: str) -> str:
    sid = dm.build_session_id_hash(PROVIDER, raw_id)
    store.put(dm.build_transcript_session_document(session=TranscriptSession(session_id_hash=sid, provider=PROVIDER, project=WORKSPACE, started_at="2026-06-21T00:00:00Z")))
    for index, project in enumerate((WORKSPACE, PROFILE)):
        store.put(dm.build_conversation_chunk_document(chunk=TranscriptChunk.from_text(chunk_id=f"chunk_{raw_id}_{index}", session_id_hash=sid, provider=PROVIDER, project=project, turn_start_index=index, turn_end_index=index, text=f"synthetic turn {index}")))
    return sid


def make_plan(store: InMemoryCouchDBSourceStore, sids: list[str]) -> dict:
    report = build_hermes_project_remediation_plan(store=store, profile_names=PROFILES, allowlist=sids, expected_target_count=len(sids))
    assert report["status"] == "dry_run"
    return selected_plan_document(report)


def one_store() -> tuple[InMemoryCouchDBSourceStore, str, dict]:
    store = InMemoryCouchDBSourceStore()
    sid = seed(store, "one")
    return store, sid, make_plan(store, [sid])


def preimage(plan: dict) -> dict:
    return plan["target_sessions"][0]["correction_documents"][0]


def test_dry_run_validates_without_writing_or_backup(tmp_path):
    store, _sid, plan = one_store()
    pre = preimage(plan)
    before = store.get(pre["doc_id"])
    result = execute_plan(store=store, plan=plan, backup_dir=tmp_path / "backup", apply=False)
    after = store.get(pre["doc_id"])
    assert result["status"] == "dry_run"
    assert result["counts"]["validated_documents"] == 1
    assert result["counts"]["written_documents"] == 0
    assert after == before
    assert not (tmp_path / "backup").exists()


def test_plan_digest_and_count_mismatch_fail_closed():
    store, sid, plan = one_store()
    assert "plan_digest_mismatch" in validate_plan_guards(plan, expected_digest="sha256:" + "0" * 64, expected_count=1)
    assert "target_count_mismatch" in validate_plan_guards(plan, expected_digest=plan["selected_plan_digest"], expected_count=2)


def test_blocked_or_protected_plan_entries_are_rejected():
    _store, _sid, plan = one_store()
    blocked = dict(plan)
    blocked["blocked_profile_vs_profile_scope"] = 1
    assert "plan_contains_blocked_or_successor_entries" in validate_plan_guards(blocked, expected_digest=plan["selected_plan_digest"], expected_count=1)
    protected = json.loads(json.dumps(plan))
    protected["target_sessions"][0]["protection"]["active_source_revision"] = True
    assert "plan_contains_protected_session" in validate_plan_guards(protected, expected_digest=plan["selected_plan_digest"], expected_count=1)


def test_revision_conflict_aborts_without_overwrite(tmp_path):
    store, _sid, plan = one_store()
    pre = preimage(plan)
    changed = store.get(pre["doc_id"])
    changed["observed_at_end"] = "2026-06-21T00:00:01Z"
    store.put(changed)
    result = execute_plan(store=store, plan=plan, backup_dir=tmp_path, apply=True)
    current = store.get(pre["doc_id"])
    assert result["status"] == "conflict_aborted"
    assert result["counts"]["written_documents"] == 0
    assert current["project"] == PROFILE
    assert not list(tmp_path.glob("remediation-backup-*.json"))


def test_apply_changes_only_project_and_envelope_preserving_payload_hash(tmp_path):
    store, _sid, plan = one_store()
    pre = preimage(plan)
    before = store.get(pre["doc_id"])
    result = execute_plan(store=store, plan=plan, backup_dir=tmp_path, apply=True)
    after = store.get(pre["doc_id"])
    assert result["status"] == "applied"
    assert result["counts"]["written_documents"] == 1
    assert after["project"] == WORKSPACE
    assert payload_hash(after) == payload_hash(before)
    assert after["payload_hash"] == before["payload_hash"]
    assert after["envelope_fingerprint"] != before["envelope_fingerprint"]
    for key, value in before.items():
        if key not in {"project", "envelope_fingerprint", "_rev"}:
            assert after[key] == value


def test_second_apply_is_idempotent_skip_without_extra_write(tmp_path):
    store, _sid, plan = one_store()
    first = execute_plan(store=store, plan=plan, backup_dir=tmp_path, apply=True)
    pre = preimage(plan)
    after_first = store.get(pre["doc_id"])
    second = execute_plan(store=store, plan=plan, backup_dir=tmp_path, apply=True)
    after_second = store.get(pre["doc_id"])
    assert first["status"] == "applied"
    assert second["status"] == "applied"
    assert second["counts"]["skipped_documents"] == 1
    assert second["counts"]["written_documents"] == 0
    assert after_second == after_first


def test_active_source_revision_created_after_plan_aborts_before_touch(tmp_path):
    store, sid, plan = one_store()
    store.put({"_id": dm.active_source_revision_pointer_doc_id(sid), "doc_type": dm.SourceDocType.ACTIVE_SOURCE_REVISION, "session_id_hash": sid})
    pre = preimage(plan)
    before = store.get(pre["doc_id"])
    result = execute_plan(store=store, plan=plan, backup_dir=tmp_path, apply=True)
    assert result["status"] == "conflict_aborted"
    assert result["conflict_reason_counts"] == {"active_source_revision_present": 1}
    assert store.get(pre["doc_id"]) == before
    assert result["counts"]["written_documents"] == 0


def test_backup_file_is_private_and_contains_metadata_snapshot(tmp_path):
    store, _sid, plan = one_store()
    result = execute_plan(store=store, plan=plan, backup_dir=tmp_path, apply=True)
    assert result["backup_file_written"] is True
    backups = list(tmp_path.glob("remediation-backup-*.json"))
    assert len(backups) == 1
    assert oct(backups[0].stat().st_mode & 0o777) == "0o600"
    rows = json.loads(backups[0].read_text())["documents"]
    assert len(rows) == 1
    assert set(rows[0]) >= {"_id", "_rev", "project", "payload_hash"}
    assert "body" not in json.dumps(rows)


def test_max_sessions_canary_limits_apply_batch(tmp_path):
    store = InMemoryCouchDBSourceStore()
    sid1 = seed(store, "canary-one")
    sid2 = seed(store, "canary-two")
    plan = make_plan(store, [sid1, sid2])
    result = execute_plan(store=store, plan=plan, backup_dir=tmp_path, apply=True, max_sessions=1)
    assert result["status"] == "applied"
    assert result["counts"]["planned_sessions"] == 1
    assert result["counts"]["written_documents"] == 1


def test_empty_max_sessions_zero_means_no_selection(tmp_path):
    store, _sid, plan = one_store()
    result = execute_plan(store=store, plan=plan, backup_dir=tmp_path, apply=False, max_sessions=0)
    assert result["counts"]["planned_sessions"] == 1
