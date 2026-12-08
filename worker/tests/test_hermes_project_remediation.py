"""Read-only selective remediation planner for mixed Hermes project labels."""

from __future__ import annotations

import copy
import json

from agent_knowledge.couchdb_source import document_model as dm
from agent_knowledge.couchdb_source.hermes_project_remediation import (
    CLASS_BLOCKED_MULTI_WORKSPACE,
    CLASS_BLOCKED_PROFILE_ONLY,
    CLASS_BLOCKED_STAGED_REVISION,
    CLASS_ELIGIBLE,
    CLASS_REQUIRES_SUCCESSOR,
    build_hermes_project_remediation_plan,
    load_allowlist,
    public_report,
    selected_plan_document,
    write_selected_plan,
)
from agent_knowledge.couchdb_source.source_store import (
    InMemoryCouchDBSourceStore,
    _document_envelope_fingerprint,
    payload_hash,
)
from agent_knowledge.session_memory.transcript_model import TranscriptChunk, TranscriptSession

PROVIDER = "hermes"
PROFILE_A = "profile-a"
PROFILE_B = "profile-b"
WORKSPACE = "workspace-one"
OTHER_WORKSPACE = "workspace-two"
PROFILES = frozenset({PROFILE_A, PROFILE_B})


def _seed_mixed_session(
    store: InMemoryCouchDBSourceStore,
    *,
    raw_id: str,
    session_project: str,
    chunk_projects: tuple[str, ...],
) -> str:
    sid = dm.build_session_id_hash(PROVIDER, raw_id)
    store.put(
        dm.build_transcript_session_document(
            session=TranscriptSession(
                session_id_hash=sid,
                provider=PROVIDER,
                project=session_project,
                started_at="2026-06-21T00:00:00Z",
            )
        )
    )
    for index, project in enumerate(chunk_projects):
        store.put(
            dm.build_conversation_chunk_document(
                chunk=TranscriptChunk.from_text(
                    chunk_id=f"chunk_{raw_id}_{index:02d}",
                    session_id_hash=sid,
                    provider=PROVIDER,
                    project=project,
                    turn_start_index=index,
                    turn_end_index=index,
                    text=f"synthetic remediation test turn {index}",
                )
            )
        )
    return sid


def _seed_single_label_session(store: InMemoryCouchDBSourceStore) -> None:
    _seed_mixed_session(
        store,
        raw_id="single",
        session_project=WORKSPACE,
        chunk_projects=(WORKSPACE,),
    )


def test_project_only_correction_changes_envelope_but_not_payload_hash():
    store = InMemoryCouchDBSourceStore()
    sid = _seed_mixed_session(
        store,
        raw_id="eligible",
        session_project=WORKSPACE,
        chunk_projects=(WORKSPACE, PROFILE_A),
    )
    report = build_hermes_project_remediation_plan(
        store=store,
        profile_names=PROFILES,
        allowlist=[sid],
        expected_target_count=1,
    )

    assert report["status"] == "dry_run"
    assert report["classification_counts"][CLASS_ELIGIBLE] == 1
    assert report["counts"]["selected_target_sessions"] == 1
    assert report["counts"]["selected_correction_documents"] == 1
    entry = report["target_sessions"][0]
    assert entry["session_document_guard"]["expected_project"] == WORKSPACE
    assert entry["session_document_guard"]["expected_rev"]
    assert entry["source_membership_digest"].startswith("sha256:")
    preimage = entry["correction_documents"][0]
    original = store.get(preimage["doc_id"])
    corrected = copy.deepcopy(original)
    corrected["project"] = WORKSPACE

    assert preimage["expected_project"] == PROFILE_A
    assert preimage["replacement_project"] == WORKSPACE
    assert preimage["expected_payload_hash"] == payload_hash(original)
    assert preimage["expected_envelope_fingerprint"] == _document_envelope_fingerprint(original)
    assert payload_hash(corrected) == payload_hash(original)
    assert _document_envelope_fingerprint(corrected) != _document_envelope_fingerprint(original)


def test_profile_only_sessions_are_blocked_and_allowlist_selection_fails_closed():
    store = InMemoryCouchDBSourceStore()
    blocked_sid = _seed_mixed_session(
        store,
        raw_id="profile-only",
        session_project=PROFILE_A,
        chunk_projects=(PROFILE_A, PROFILE_B),
    )
    report = build_hermes_project_remediation_plan(
        store=store,
        profile_names=PROFILES,
        allowlist=[blocked_sid],
    )

    assert report["status"] == "invariant_failed"
    assert report["classification_counts"][CLASS_BLOCKED_PROFILE_ONLY] == 1
    assert report["counts"]["selected_target_sessions"] == 0
    assert "allowlist_contains_blocked_or_ineligible_sessions" in report["invariant_failures"]


def test_multiple_workspace_sessions_are_blocked_separately():
    store = InMemoryCouchDBSourceStore()
    _seed_mixed_session(
        store,
        raw_id="multi-workspace",
        session_project=WORKSPACE,
        chunk_projects=(WORKSPACE, OTHER_WORKSPACE),
    )
    report = build_hermes_project_remediation_plan(store=store, profile_names=PROFILES)

    assert report["classification_counts"][CLASS_BLOCKED_MULTI_WORKSPACE] == 1
    assert report["classification_counts"][CLASS_ELIGIBLE] == 0


def test_missing_legacy_bookkeeping_is_recomputed_without_reading_source_body():
    store = InMemoryCouchDBSourceStore()
    _seed_mixed_session(
        store,
        raw_id="legacy-no-bookkeeping",
        session_project=WORKSPACE,
        chunk_projects=(WORKSPACE, PROFILE_A),
    )
    for doc in store._docs.values():
        if doc.get("doc_type") == dm.SourceDocType.CONVERSATION_CHUNK and doc.get("project") == PROFILE_A:
            doc.pop("payload_hash", None)
            doc.pop("envelope_fingerprint", None)

    original_get = store.get

    def forbidden_get(doc_id):
        raise AssertionError("planner must not fetch source bodies by document id")

    store.get = forbidden_get
    try:
        report = build_hermes_project_remediation_plan(store=store, profile_names=PROFILES)
    finally:
        store.get = original_get

    assert report["classification_counts"][CLASS_ELIGIBLE] == 1
    assert report["invalid_preimage_reason_counts"] == {}
    preimage = report["target_sessions"][0]["correction_documents"][0]
    assert preimage["payload_hash_source"] == "recomputed_metadata"
    assert preimage["expected_payload_hash"].startswith("sha256:")
    assert preimage["envelope_fingerprint_source"] == "unavailable_metadata_only"


def test_active_source_revision_requires_successor_not_in_place_cas():
    store = InMemoryCouchDBSourceStore()
    sid = _seed_mixed_session(
        store,
        raw_id="pinned",
        session_project=WORKSPACE,
        chunk_projects=(WORKSPACE, PROFILE_A),
    )
    store.put(
        {
            "_id": dm.active_source_revision_pointer_doc_id(sid),
            "doc_type": dm.SourceDocType.ACTIVE_SOURCE_REVISION,
            "session_id_hash": sid,
        }
    )

    report = build_hermes_project_remediation_plan(store=store, profile_names=PROFILES)

    assert report["classification_counts"][CLASS_REQUIRES_SUCCESSOR] == 1
    assert report["classification_counts"][CLASS_ELIGIBLE] == 0


def test_staged_source_revision_control_plane_blocks_in_place_cas():
    store = InMemoryCouchDBSourceStore()
    sid = _seed_mixed_session(
        store,
        raw_id="staged",
        session_project=WORKSPACE,
        chunk_projects=(WORKSPACE, PROFILE_A),
    )
    store.put(
        {
            "_id": dm.source_revision_member_doc_id(sid, "revision-token", "origin-doc"),
            "doc_type": dm.SourceDocType.SOURCE_REVISION_MEMBER,
            "session_id_hash": sid,
        }
    )

    report = build_hermes_project_remediation_plan(store=store, profile_names=PROFILES)

    assert report["classification_counts"][CLASS_BLOCKED_STAGED_REVISION] == 1
    assert report["classification_counts"][CLASS_ELIGIBLE] == 0


def test_public_report_strips_hash_addressed_entries_and_plan_file_is_selected_only(tmp_path):
    store = InMemoryCouchDBSourceStore()
    sid = _seed_mixed_session(
        store,
        raw_id="eligible",
        session_project=WORKSPACE,
        chunk_projects=(WORKSPACE, PROFILE_A),
    )
    other = _seed_mixed_session(
        store,
        raw_id="eligible-other",
        session_project=WORKSPACE,
        chunk_projects=(WORKSPACE, PROFILE_B),
    )
    report = build_hermes_project_remediation_plan(
        store=store,
        profile_names=PROFILES,
        allowlist=[sid],
        expected_target_count=1,
    )

    public = public_report(report)
    assert "target_sessions" not in public
    assert "selected_session_id_hashes" not in public
    assert public["raw_session_or_document_ids_printed"] is False

    plan_path = tmp_path / "selected-plan.json"
    write_selected_plan(report, plan_path)
    assert oct(plan_path.stat().st_mode & 0o777) == "0o600"
    plan = json.loads(plan_path.read_text(encoding="utf-8"))
    assert plan["mode"] == "dry_run_preimages_only"
    assert len(plan["target_sessions"]) == 1
    assert plan["target_sessions"][0]["session_id_hash"] == sid
    assert plan["target_sessions"][0]["session_id_hash"] != other
    serialized = json.dumps(plan)
    assert "body" not in serialized
    assert "source_locator" not in serialized
    assert selected_plan_document(report)["selected_plan_digest"] == report["selected_plan_digest"]


def test_allowlist_parser_accepts_json_and_rejects_invalid(tmp_path):
    valid = dm.build_session_id_hash(PROVIDER, "raw")
    path = tmp_path / "allowlist.json"
    path.write_text(json.dumps({"session_id_hashes": [valid]}), encoding="utf-8")
    assert load_allowlist(path) == frozenset({valid})

    invalid = tmp_path / "invalid.txt"
    invalid.write_text("not-a-hash\n", encoding="utf-8")
    try:
        load_allowlist(invalid)
    except ValueError as exc:
        assert "invalid" in str(exc)
    else:  # pragma: no cover
        raise AssertionError("invalid allowlist entry must fail closed")


def test_expected_target_count_mismatch_is_reported_without_selecting_blocked_sessions():
    store = InMemoryCouchDBSourceStore()
    _seed_single_label_session(store)
    _seed_mixed_session(
        store,
        raw_id="eligible",
        session_project=WORKSPACE,
        chunk_projects=(WORKSPACE, PROFILE_A),
    )
    report = build_hermes_project_remediation_plan(
        store=store,
        profile_names=PROFILES,
        expected_target_count=2,
    )

    assert report["status"] == "invariant_failed"
    assert report["counts"]["eligible_target_sessions"] == 1
    assert "target_count_mismatch" in report["invariant_failures"]
