"""Tests for the fail-closed Hermes remediation executor."""

from __future__ import annotations

import json
import os
import posixpath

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


# ------------------------------------------- evidence-backed session corrections

from agent_knowledge.couchdb_source.hermes_project_remediation import (
    build_evidence_backed_plan,
    normalize_evidence_project,
)

EVIDENCE_SOURCE = "hermes_sqlite_cwd"
CORRECT = "correct-workspace"


def seed_mislabeled(store: InMemoryCouchDBSourceStore, raw_id: str) -> str:
    """One session whose session document AND chunks all carry the wrong label."""
    sid = dm.build_session_id_hash(PROVIDER, raw_id)
    store.put(dm.build_transcript_session_document(session=TranscriptSession(session_id_hash=sid, provider=PROVIDER, project=PROFILE, started_at="2026-06-21T00:00:00Z")))
    for index in range(2):
        store.put(dm.build_conversation_chunk_document(chunk=TranscriptChunk.from_text(chunk_id=f"chunk_{raw_id}_{index}", session_id_hash=sid, provider=PROVIDER, project=PROFILE, turn_start_index=index, turn_end_index=index, text=f"synthetic turn {index}")))
    return sid


def evidence_plan(store: InMemoryCouchDBSourceStore, sids: list[str], cwd: str = CORRECT) -> dict:
    entries = [{"session_id_hash": sid, "cwd": cwd, "evidence_source": EVIDENCE_SOURCE} for sid in sids]
    report = build_evidence_backed_plan(store=store, evidence_entries=entries, expected_target_count=len(sids))
    assert report["status"] == "dry_run", report.get("invariant_failures")
    return selected_plan_document(report)


def test_normalize_evidence_project_uses_pure_string_rules():
    assert normalize_evidence_project("/x/y/neurons/.worktrees/some-slug") == "neurons"
    assert normalize_evidence_project("/x/y/neurons/.worktrees") == "neurons"
    assert normalize_evidence_project("/x/y/search-files-summary-evidence") == "search-files-summary-evidence"
    assert normalize_evidence_project("neurons") == "neurons"
    assert normalize_evidence_project("") == ""
    assert normalize_evidence_project("/.worktrees/foo") == ""


def test_session_doc_correction_without_evidence_is_rejected(tmp_path):
    store = InMemoryCouchDBSourceStore()
    sid = seed_mislabeled(store, "noev")
    plan = evidence_plan(store, [sid])
    # Strip evidence provenance from every preimage: the base contract must reject session docs again.
    stripped = json.loads(json.dumps(plan))
    session_doc_ids = set()
    for entry in stripped["target_sessions"]:
        kept = []
        for pre in entry["correction_documents"]:
            pre.pop("evidence_source", None)
            if pre["doc_type"] == dm.SourceDocType.TRANSCRIPT_SESSION:
                session_doc_ids.add(pre["doc_id"])
            kept.append(pre)
        entry["correction_documents"] = kept
    assert session_doc_ids, "expected at least one session preimage in the evidence plan"
    result = execute_plan(store=store, plan=stripped, backup_dir=tmp_path, apply=True)
    assert result["status"] == "conflict_aborted"
    assert result["counts"]["written_documents"] == 0
    assert result["conflict_reason_counts"].get("uncorrectable_doc_type", 0) >= 1
    for doc_id in session_doc_ids:
        assert store.get(doc_id)["project"] == PROFILE


def test_evidence_backed_session_and_chunk_corrected_together(tmp_path):
    store = InMemoryCouchDBSourceStore()
    sid = seed_mislabeled(store, "evone")
    plan = evidence_plan(store, [sid])
    preimages = plan["target_sessions"][0]["correction_documents"]
    doc_types = {pre["doc_type"] for pre in preimages}
    assert dm.SourceDocType.TRANSCRIPT_SESSION in doc_types
    assert dm.SourceDocType.CONVERSATION_CHUNK in doc_types
    assert all(pre.get("evidence_source") == EVIDENCE_SOURCE for pre in preimages)
    before = {pre["doc_id"]: dict(store.get(pre["doc_id"])) for pre in preimages}
    result = execute_plan(store=store, plan=plan, backup_dir=tmp_path, apply=True)
    assert result["status"] == "applied"
    assert result["counts"]["written_documents"] == len(preimages)
    for pre in preimages:
        after = store.get(pre["doc_id"])
        prior = before[pre["doc_id"]]
        assert after["project"] == CORRECT
        # Content identity is project-excluding: the label is the one field being corrected.
        assert payload_hash({k: v for k, v in after.items() if k != "project"}) == payload_hash({k: v for k, v in prior.items() if k != "project"})
        # The stored bookkeeping hash is never rewritten.
        assert after["payload_hash"] == prior["payload_hash"]
        assert after["envelope_fingerprint"] != prior["envelope_fingerprint"]
        for key, value in prior.items():
            if key not in {"project", "envelope_fingerprint", "_rev"}:
                assert after[key] == value


def test_evidence_backed_preimage_mismatch_fails_closed(tmp_path):
    store = InMemoryCouchDBSourceStore()
    sid = seed_mislabeled(store, "evtwo")
    plan = evidence_plan(store, [sid])
    target = plan["target_sessions"][0]["correction_documents"][0]
    changed = store.get(target["doc_id"])
    changed["observed_at_end"] = "2026-06-21T00:00:01Z"
    store.put(changed)
    result = execute_plan(store=store, plan=plan, backup_dir=tmp_path, apply=True)
    assert result["status"] == "conflict_aborted"
    assert result["counts"]["written_documents"] == 0
    for pre in plan["target_sessions"][0]["correction_documents"]:
        assert store.get(pre["doc_id"])["project"] == PROFILE


def test_evidence_backed_dry_run_writes_nothing(tmp_path):
    store = InMemoryCouchDBSourceStore()
    sid = seed_mislabeled(store, "evdry")
    plan = evidence_plan(store, [sid])
    preimages = plan["target_sessions"][0]["correction_documents"]
    before = {pre["doc_id"]: dict(store.get(pre["doc_id"])) for pre in preimages}
    result = execute_plan(store=store, plan=plan, backup_dir=tmp_path / "backup", apply=False)
    assert result["status"] == "dry_run"
    assert result["counts"]["written_documents"] == 0
    assert not (tmp_path / "backup").exists()
    for pre in preimages:
        assert store.get(pre["doc_id"]) == before[pre["doc_id"]]


def test_evidence_plan_excludes_already_correct_and_protected_sessions():
    store = InMemoryCouchDBSourceStore()
    correct_sid = dm.build_session_id_hash(PROVIDER, "already")
    store.put(dm.build_transcript_session_document(session=TranscriptSession(session_id_hash=correct_sid, provider=PROVIDER, project=CORRECT, started_at="2026-06-21T00:00:00Z")))
    store.put(dm.build_conversation_chunk_document(chunk=TranscriptChunk.from_text(chunk_id="chunk_already_0", session_id_hash=correct_sid, provider=PROVIDER, project=CORRECT, turn_start_index=0, turn_end_index=0, text="synthetic turn")))
    protected_sid = seed_mislabeled(store, "protected")
    store.put({"_id": dm.active_source_revision_pointer_doc_id(protected_sid), "doc_type": dm.SourceDocType.ACTIVE_SOURCE_REVISION, "session_id_hash": protected_sid})
    entries = [
        {"session_id_hash": correct_sid, "cwd": CORRECT, "evidence_source": EVIDENCE_SOURCE},
        {"session_id_hash": protected_sid, "cwd": CORRECT, "evidence_source": EVIDENCE_SOURCE},
    ]
    report = build_evidence_backed_plan(store=store, evidence_entries=entries)
    assert report["counts"]["already_correct_sessions"] == 1
    assert report["counts"]["requires_successor_source_revision"] == 1
    assert report["counts"]["selected_target_sessions"] == 0
    assert report["target_sessions"] == []


def test_evidence_entries_require_source_and_unique_sessions():
    store = InMemoryCouchDBSourceStore()
    sid = seed_mislabeled(store, "evdup")
    import pytest
    with pytest.raises(ValueError):
        build_evidence_backed_plan(store=store, evidence_entries=[{"session_id_hash": sid, "cwd": CORRECT, "evidence_source": ""}])
    with pytest.raises(ValueError):
        build_evidence_backed_plan(store=store, evidence_entries=[
            {"session_id_hash": sid, "cwd": CORRECT, "evidence_source": EVIDENCE_SOURCE},
            {"session_id_hash": sid, "cwd": CORRECT, "evidence_source": EVIDENCE_SOURCE},
        ])


def test_evidence_plan_normalizes_worktree_cwd_to_repo_label():
    store = InMemoryCouchDBSourceStore()
    sid = seed_mislabeled(store, "evwt")
    entries = [{"session_id_hash": sid, "cwd": "/x/y/neurons/.worktrees/feat-x", "evidence_source": EVIDENCE_SOURCE}]
    report = build_evidence_backed_plan(store=store, evidence_entries=entries, expected_target_count=1)
    assert report["status"] == "dry_run"
    assert report["target_sessions"][0]["canonical_project"] == "neurons"
    assert "feat-x" not in json.dumps(report["target_sessions"])


# ------------------------------------------- provider-parameterized evidence plans

import pytest

NON_HERMES_PROVIDERS = ("omp", "antigravity", "opencode")


def seed_provider_mislabeled(store: InMemoryCouchDBSourceStore, provider: str, raw_id: str) -> str:
    sid = dm.build_session_id_hash(provider, raw_id)
    store.put(dm.build_transcript_session_document(session=TranscriptSession(session_id_hash=sid, provider=provider, project=provider, started_at="2026-06-21T00:00:00Z")))
    for index in range(2):
        store.put(dm.build_conversation_chunk_document(chunk=TranscriptChunk.from_text(chunk_id=f"chunk_{raw_id}_{index}", session_id_hash=sid, provider=provider, project=provider, turn_start_index=index, turn_end_index=index, text=f"synthetic turn {index}")))
    return sid


@pytest.mark.parametrize("provider", NON_HERMES_PROVIDERS)
def test_evidence_backed_plan_roundtrip_for_non_hermes_providers(tmp_path, provider):
    store = InMemoryCouchDBSourceStore()
    sid = seed_provider_mislabeled(store, provider, "nonhermes")
    evidence_source = f"{provider}_local_evidence"
    entries = [{"session_id_hash": sid, "cwd": CORRECT, "evidence_source": evidence_source}]
    report = build_evidence_backed_plan(store=store, evidence_entries=entries, expected_target_count=1, provider=provider)
    assert report["status"] == "dry_run"
    assert report["provider"] == provider
    plan = selected_plan_document(report)
    preimages = plan["target_sessions"][0]["correction_documents"]
    assert {pre["doc_type"] for pre in preimages} == {dm.SourceDocType.TRANSCRIPT_SESSION, dm.SourceDocType.CONVERSATION_CHUNK}
    assert all(pre.get("evidence_source") == evidence_source for pre in preimages)

    before = {pre["doc_id"]: dict(store.get(pre["doc_id"])) for pre in preimages}
    dry = execute_plan(store=store, plan=plan, backup_dir=tmp_path / "dry", apply=False)
    assert dry["status"] == "dry_run"
    assert dry["counts"]["validated_documents"] == len(preimages)
    assert dry["counts"]["written_documents"] == 0
    assert not (tmp_path / "dry").exists()
    for pre in preimages:
        assert store.get(pre["doc_id"]) == before[pre["doc_id"]]

    applied = execute_plan(store=store, plan=plan, backup_dir=tmp_path / "apply", apply=True)
    assert applied["status"] == "applied"
    assert applied["counts"]["written_documents"] == len(preimages)
    for pre in preimages:
        after = store.get(pre["doc_id"])
        prior = before[pre["doc_id"]]
        assert after["project"] == CORRECT
        assert after["payload_hash"] == prior["payload_hash"]
        assert after["envelope_fingerprint"] != prior["envelope_fingerprint"]
        for key, value in prior.items():
            if key not in {"project", "envelope_fingerprint", "_rev"}:
                assert after[key] == value


def test_evidence_backed_plan_rejects_empty_or_blank_provider():
    store = InMemoryCouchDBSourceStore()
    entries = [{"session_id_hash": "sha256:" + "0" * 64, "cwd": CORRECT, "evidence_source": EVIDENCE_SOURCE}]
    for bad in ("", "   ", None):
        with pytest.raises(ValueError):
            build_evidence_backed_plan(store=store, evidence_entries=entries, provider=bad)


def test_evidence_backed_plan_provider_isolation(tmp_path):
    store = InMemoryCouchDBSourceStore()
    hermes_sid = seed_mislabeled(store, "hermes-iso")
    omp_sid = seed_provider_mislabeled(store, "omp", "omp-iso")

    # Evidence for the hermes session must be invisible to an omp-scoped plan.
    hermes_entries = [{"session_id_hash": hermes_sid, "cwd": CORRECT, "evidence_source": EVIDENCE_SOURCE}]
    cross = build_evidence_backed_plan(store=store, evidence_entries=hermes_entries, provider="omp")
    assert cross["counts"]["selected_target_sessions"] == 0
    assert cross["counts"]["evidence_unknown_sessions"] == 1
    assert "evidence_contains_unknown_sessions" in cross["invariant_failures"]

    # The omp-scoped plan corrects only omp documents; hermes documents stay untouched.
    omp_entries = [{"session_id_hash": omp_sid, "cwd": CORRECT, "evidence_source": "omp_local_evidence"}]
    report = build_evidence_backed_plan(store=store, evidence_entries=omp_entries, expected_target_count=1, provider="omp")
    assert report["status"] == "dry_run"
    plan = selected_plan_document(report)
    preimages = [pre for entry in plan["target_sessions"] for pre in entry["correction_documents"]]
    hermes_doc_ids = {dm.session_doc_id(hermes_sid), dm.conversation_chunk_doc_id(hermes_sid, "chunk_hermes-iso_0"), dm.conversation_chunk_doc_id(hermes_sid, "chunk_hermes-iso_1")}
    assert hermes_doc_ids.isdisjoint({pre["doc_id"] for pre in preimages})
    hermes_before = {doc_id: dict(store.get(doc_id)) for doc_id in hermes_doc_ids}
    applied = execute_plan(store=store, plan=plan, backup_dir=tmp_path, apply=True)
    assert applied["status"] == "applied"
    for doc_id in hermes_doc_ids:
        assert store.get(doc_id) == hermes_before[doc_id]
        assert store.get(doc_id)["project"] == PROFILE
    assert store.get(dm.session_doc_id(omp_sid))["project"] == CORRECT


# ------------------------------------------- legacy-schema preimage opt-in

def _strip_to_legacy(store: InMemoryCouchDBSourceStore, doc_id: str) -> None:
    """Shape a stored document into verifiable pre-envelope-bookkeeping legacy form."""
    doc = dict(store._docs[doc_id])
    doc.pop("envelope_fingerprint", None)
    doc["payload_hash"] = "sha256:" + "ab" * 32
    store._docs[doc_id] = doc


def _chunk_doc_ids(sid: str, raw_id: str, count: int = 2) -> list[str]:
    return [dm.conversation_chunk_doc_id(sid, f"chunk_{raw_id}_{index}") for index in range(count)]


def test_legacy_documents_are_fail_closed_without_opt_in():
    store = InMemoryCouchDBSourceStore()
    sid = seed_mislabeled(store, "legoff")
    for doc_id in _chunk_doc_ids(sid, "legoff"):
        _strip_to_legacy(store, doc_id)
    entries = [{"session_id_hash": sid, "cwd": CORRECT, "evidence_source": EVIDENCE_SOURCE}]
    report = build_evidence_backed_plan(store=store, evidence_entries=entries)
    assert report["counts"]["selected_target_sessions"] == 0
    assert report["counts"]["blocked_invalid_correction_preimage"] == 1
    assert report["invalid_preimage_reason_counts"].get("payload_hash_bookkeeping_mismatch", 0) >= 1


def test_legacy_preimage_opt_in_roundtrip_preserves_bookkeeping_and_body(tmp_path):
    store = InMemoryCouchDBSourceStore()
    sid = seed_mislabeled(store, "legon")
    chunk_ids = _chunk_doc_ids(sid, "legon")
    for doc_id in chunk_ids:
        _strip_to_legacy(store, doc_id)
    entries = [{"session_id_hash": sid, "cwd": CORRECT, "evidence_source": EVIDENCE_SOURCE}]
    report = build_evidence_backed_plan(store=store, evidence_entries=entries, expected_target_count=1, allow_legacy_preimage=True)
    assert report["status"] == "dry_run", report.get("invariant_failures")
    assert (report.get("compatibility") or {}).get("legacy_preimage_opt_in") is True
    plan = selected_plan_document(report)
    preimages = plan["target_sessions"][0]["correction_documents"]
    legacy_preimages = [pre for pre in preimages if pre.get("legacy_schema")]
    assert legacy_preimages, "expected legacy chunk preimages"
    assert all(str(pre.get("immutable_content_digest") or "").startswith("sha256:") for pre in legacy_preimages)
    # session documents keep the base strict contract (verbatim stored bookkeeping guard)
    session_preimages = [pre for pre in preimages if pre["doc_type"] == dm.SourceDocType.TRANSCRIPT_SESSION]
    assert session_preimages and not any(pre.get("legacy_schema") for pre in session_preimages)

    before = {pre["doc_id"]: dict(store.get(pre["doc_id"])) for pre in preimages}
    dry = execute_plan(store=store, plan=plan, backup_dir=tmp_path / "dry", apply=False)
    assert dry["status"] == "dry_run"
    assert dry["counts"]["validated_documents"] == len(preimages)
    applied = execute_plan(store=store, plan=plan, backup_dir=tmp_path / "apply", apply=True)
    assert applied["status"] == "applied"
    assert applied["counts"]["written_documents"] == len(preimages)
    for pre in preimages:
        after = store.get(pre["doc_id"])
        prior = before[pre["doc_id"]]
        assert after["project"] == CORRECT
        # stored bookkeeping is never rewritten, even when it is unverifiable legacy data
        assert after["payload_hash"] == prior["payload_hash"]
        for key, value in prior.items():
            if key not in {"project", "envelope_fingerprint", "_rev"}:
                assert after[key] == value


def test_legacy_opt_in_still_rejects_corrupted_modern_documents():
    store = InMemoryCouchDBSourceStore()
    sid = seed_mislabeled(store, "legmod")
    # modern-schema document (envelope present) whose bookkeeping does not recompute:
    # legacy drift cannot explain this, so even the opt-in must stay fail-closed.
    for doc_id in _chunk_doc_ids(sid, "legmod"):
        doc = dict(store._docs[doc_id])
        assert doc.get("envelope_fingerprint")
        doc["payload_hash"] = "sha256:" + "cd" * 32
        store._docs[doc_id] = doc
    entries = [{"session_id_hash": sid, "cwd": CORRECT, "evidence_source": EVIDENCE_SOURCE}]
    report = build_evidence_backed_plan(store=store, evidence_entries=entries, allow_legacy_preimage=True)
    assert report["counts"]["selected_target_sessions"] == 0
    assert report["counts"]["blocked_invalid_correction_preimage"] == 1


def test_legacy_apply_detects_immutable_digest_mismatch(tmp_path):
    store = InMemoryCouchDBSourceStore()
    sid = seed_mislabeled(store, "legdig")
    chunk_ids = _chunk_doc_ids(sid, "legdig")
    for doc_id in chunk_ids:
        _strip_to_legacy(store, doc_id)
    entries = [{"session_id_hash": sid, "cwd": CORRECT, "evidence_source": EVIDENCE_SOURCE}]
    report = build_evidence_backed_plan(store=store, evidence_entries=entries, expected_target_count=1, allow_legacy_preimage=True)
    plan = selected_plan_document(report)
    # mutate an invariant metadata field after the plan was frozen
    victim = dict(store._docs[chunk_ids[0]])
    victim["turn_end_index"] = int(victim.get("turn_end_index") or 0) + 5
    store._docs[chunk_ids[0]] = victim
    result = execute_plan(store=store, plan=plan, backup_dir=tmp_path, apply=True)
    assert result["status"] == "conflict_aborted"
    assert result["counts"]["written_documents"] == 0
    assert result["conflict_reason_counts"].get("immutable_content_digest_mismatch", 0) >= 1
    for doc_id in chunk_ids:
        assert store.get(doc_id)["project"] == PROFILE


def test_legacy_bundle_missing_coverage_hash_correctable_only_with_opt_in(tmp_path):
    store = InMemoryCouchDBSourceStore()
    sid = seed_mislabeled(store, "legcov")
    bundle_id = dm.tool_evidence_bundle_doc_id(sid, 0)
    bundle = {
        "_id": bundle_id,
        "doc_type": dm.SourceDocType.TOOL_EVIDENCE_BUNDLE,
        "provider": PROVIDER,
        "project": PROFILE,
        "session_id_hash": sid,
        "content_hash": "sha256:" + "11" * 32,
        "observed_at_start": "2026-06-21T00:00:00Z",
        "observed_at_end": "2026-06-21T00:00:01Z",
    }
    store.put(bundle)
    _strip_to_legacy(store, bundle_id)
    store._docs[bundle_id] = {key: value for key, value in store._docs[bundle_id].items() if key != "coverage_hash"}
    entries = [{"session_id_hash": sid, "cwd": CORRECT, "evidence_source": EVIDENCE_SOURCE}]
    strict_report = build_evidence_backed_plan(store=store, evidence_entries=entries)
    assert strict_report["counts"]["selected_target_sessions"] == 0
    report = build_evidence_backed_plan(store=store, evidence_entries=entries, expected_target_count=1, allow_legacy_preimage=True)
    assert report["status"] == "dry_run", report.get("invariant_failures")
    plan = selected_plan_document(report)
    bundle_preimages = [pre for entry in plan["target_sessions"] for pre in entry["correction_documents"] if pre["doc_id"] == bundle_id]
    assert len(bundle_preimages) == 1 and bundle_preimages[0].get("legacy_schema")
    applied = execute_plan(store=store, plan=plan, backup_dir=tmp_path, apply=True)
    assert applied["status"] == "applied"
    assert store.get(bundle_id)["project"] == CORRECT
    assert "coverage_hash" not in store.get(bundle_id)


def test_legacy_apply_rejects_document_that_has_envelope_even_with_valid_preimage(tmp_path):
    store = InMemoryCouchDBSourceStore()
    sid = seed_mislabeled(store, "legenv")
    chunk_ids = _chunk_doc_ids(sid, "legenv")
    for doc_id in chunk_ids:
        _strip_to_legacy(store, doc_id)
    entries = [{"session_id_hash": sid, "cwd": CORRECT, "evidence_source": EVIDENCE_SOURCE}]
    report = build_evidence_backed_plan(store=store, evidence_entries=entries, expected_target_count=1, allow_legacy_preimage=True)
    plan = selected_plan_document(report)
    # Executor-side defense in depth: if the live document somehow carries an
    # envelope fingerprint (not legacy-schema), the legacy path must refuse it
    # independently of what the planner pinned.
    doc = dict(store._docs[chunk_ids[0]])
    doc["envelope_fingerprint"] = "sha256:" + "ef" * 32
    store._docs[chunk_ids[0]] = doc
    result = execute_plan(store=store, plan=plan, backup_dir=tmp_path, apply=True)
    assert result["status"] == "conflict_aborted"
    assert result["counts"]["written_documents"] == 0
    assert result["conflict_reason_counts"].get("legacy_preimage_has_envelope", 0) >= 1

# ------------------------------------------- project_scope_kind evidence remediation

def test_scope_classification_is_opt_in_and_default_behavior_is_unchanged():
    store = InMemoryCouchDBSourceStore()
    sid = seed_mislabeled(store, "scopedef")
    cwd = posixpath.join("/Users/example", ".hermes", "profiles", "atlas")
    entries = [{"session_id_hash": sid, "cwd": cwd, "evidence_source": EVIDENCE_SOURCE}]

    default_report = build_evidence_backed_plan(store=store, evidence_entries=entries, expected_target_count=1)
    assert default_report["status"] == "dry_run"
    default_entry = default_report["target_sessions"][0]
    assert default_entry["canonical_project"] == "atlas"
    assert "canonical_project_scope_kind" not in default_entry
    assert all("replacement_project_scope_kind" not in pre for pre in default_entry["correction_documents"])

    scoped_report = build_evidence_backed_plan(
        store=store,
        evidence_entries=entries,
        expected_target_count=1,
        use_scope_classification=True,
    )
    assert scoped_report["status"] == "dry_run"
    scoped_entry = scoped_report["target_sessions"][0]
    assert scoped_entry["canonical_project"] == "ops-atlas"
    assert scoped_entry["canonical_project_scope_kind"] == "agent_ops"
    assert all(pre["replacement_project_scope_kind"] == "agent_ops" for pre in scoped_entry["correction_documents"])


def test_scope_classification_matrix_repo_multi_repo_and_agent_ops():
    store = InMemoryCouchDBSourceStore()
    cases = [
        (
            seed_mislabeled(store, "scopeagent"),
            posixpath.join("/Users/example", ".hermes", "profiles", "atlas"),
            "ops-atlas",
            "agent_ops",
        ),
        (
            seed_mislabeled(store, "scopemulti"),
            posixpath.join("/Volumes", "AI-SSD", "relocated", "projects-full"),
            "cross-project",
            "multi_repo",
        ),
        (
            seed_mislabeled(store, "scoperepo"),
            posixpath.join("/Volumes", "AI-SSD", "relocated", "projects-full", "neurons", ".worktrees", "fix-1"),
            "neurons",
            "repo",
        ),
    ]
    entries = [{"session_id_hash": sid, "cwd": cwd, "evidence_source": EVIDENCE_SOURCE} for sid, cwd, _project, _kind in cases]
    report = build_evidence_backed_plan(
        store=store,
        evidence_entries=entries,
        expected_target_count=len(cases),
        use_scope_classification=True,
    )
    assert report["status"] == "dry_run", report.get("invariant_failures")
    by_sid = {entry["session_id_hash"]: entry for entry in report["target_sessions"]}
    for sid, _cwd, project, scope_kind in cases:
        entry = by_sid[sid]
        assert entry["canonical_project"] == project
        assert entry["canonical_project_scope_kind"] == scope_kind
        assert entry["correction_documents"]
        assert all(pre["replacement_project"] == project for pre in entry["correction_documents"])
        assert all(pre["replacement_project_scope_kind"] == scope_kind for pre in entry["correction_documents"])


def test_scope_classification_unscoped_evidence_is_excluded_without_guessing():
    store = InMemoryCouchDBSourceStore()
    cases = [
        (seed_mislabeled(store, "scopehome"), "~"),
        (seed_mislabeled(store, "scopetmp"), posixpath.join("/tmp", "capture")),
        (seed_mislabeled(store, "scopescratch"), posixpath.join("/var", "scratch", "capture")),
    ]
    entries = [{"session_id_hash": sid, "cwd": cwd, "evidence_source": EVIDENCE_SOURCE} for sid, cwd in cases]
    report = build_evidence_backed_plan(
        store=store,
        evidence_entries=entries,
        use_scope_classification=True,
    )
    assert report["status"] == "dry_run", report.get("invariant_failures")
    assert report["counts"]["selected_target_sessions"] == 0
    assert report["counts"]["selected_correction_documents"] == 0
    assert report["invalid_preimage_reason_counts"].get("unscoped_evidence_project") == len(cases)


def test_scope_classification_apply_sets_additive_scope_and_preserves_payload(tmp_path):
    store = InMemoryCouchDBSourceStore()
    sid = seed_mislabeled(store, "scopeapply")
    cwd = posixpath.join("/Volumes", "AI-SSD", "relocated", "projects-full", "neurons", ".worktrees", "fix-1")
    report = build_evidence_backed_plan(
        store=store,
        evidence_entries=[{"session_id_hash": sid, "cwd": cwd, "evidence_source": EVIDENCE_SOURCE}],
        expected_target_count=1,
        use_scope_classification=True,
    )
    assert report["status"] == "dry_run", report.get("invariant_failures")
    plan = selected_plan_document(report)
    preimages = plan["target_sessions"][0]["correction_documents"]
    before = {pre["doc_id"]: dict(store.get(pre["doc_id"])) for pre in preimages}

    result = execute_plan(store=store, plan=plan, backup_dir=tmp_path, apply=True)
    assert result["status"] == "applied", result
    mutable = {"project", "project_scope_kind", "envelope_fingerprint", "_rev"}
    for pre in preimages:
        after = store.get(pre["doc_id"])
        prior = before[pre["doc_id"]]
        assert after["project"] == "neurons"
        assert after["project_scope_kind"] == "repo"
        assert after["payload_hash"] == prior["payload_hash"]
        assert payload_hash({k: v for k, v in after.items() if k not in {"project", "project_scope_kind"}}) == payload_hash({k: v for k, v in prior.items() if k not in {"project", "project_scope_kind"}})
        for key, value in prior.items():
            if key not in mutable:
                assert after[key] == value


def test_legacy_scope_roundtrip_sets_scope_without_digest_or_payload_mutation(tmp_path):
    from agent_knowledge.couchdb_source.hermes_project_remediation import immutable_content_digest

    store = InMemoryCouchDBSourceStore()
    sid = seed_mislabeled(store, "legscope")
    for doc_id in _chunk_doc_ids(sid, "legscope"):
        _strip_to_legacy(store, doc_id)
    cwd = posixpath.join("/Users/example", ".hermes", "profiles", "atlas")
    report = build_evidence_backed_plan(
        store=store,
        evidence_entries=[{"session_id_hash": sid, "cwd": cwd, "evidence_source": EVIDENCE_SOURCE}],
        expected_target_count=1,
        allow_legacy_preimage=True,
        use_scope_classification=True,
    )
    assert report["status"] == "dry_run", report.get("invariant_failures")
    plan = selected_plan_document(report)
    preimages = plan["target_sessions"][0]["correction_documents"]
    assert preimages
    assert all(pre["replacement_project"] == "ops-atlas" for pre in preimages)
    assert all(pre["replacement_project_scope_kind"] == "agent_ops" for pre in preimages)
    assert any(pre.get("legacy_schema") for pre in preimages)
    before = {pre["doc_id"]: dict(store.get(pre["doc_id"])) for pre in preimages}

    result = execute_plan(store=store, plan=plan, backup_dir=tmp_path, apply=True)
    assert result["status"] == "applied", result
    assert result["counts"]["written_documents"] == len(preimages)
    for pre in preimages:
        after = store.get(pre["doc_id"])
        prior = before[pre["doc_id"]]
        assert after["project"] == "ops-atlas"
        assert after["project_scope_kind"] == "agent_ops"
        assert after["payload_hash"] == prior["payload_hash"]
        assert payload_hash({k: v for k, v in after.items() if k not in {"project", "project_scope_kind"}}) == payload_hash({k: v for k, v in prior.items() if k not in {"project", "project_scope_kind"}})
        if pre.get("legacy_schema"):
            assert immutable_content_digest(after) == immutable_content_digest(prior)
