"""Fail-closed executor for hash-addressed Hermes project remediation plans."""

from __future__ import annotations

import argparse
import copy
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from ..project_scope import canonicalize_project_scope_kind
from .source_store import _document_envelope_fingerprint, payload_hash
from .hermes_project_remediation import correction_payload_identity, immutable_content_digest
from . import document_model as dm

COMMAND = "hermes-project-remediation-apply"
SCHEMA_VERSION = "hermes_project_remediation_apply.v1"
PLAN_SCHEMA_VERSION = "hermes_project_remediation_preimages.v1"
BACKUP_SCHEMA_VERSION = "hermes_project_remediation_backup.v1"
CORRECTABLE_TYPES = {dm.SourceDocType.CONVERSATION_CHUNK, dm.SourceDocType.TOOL_EVIDENCE_BUNDLE}


def _canonical_json(value: object) -> str:
    return json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":"))


def load_plan(path: Path) -> dict[str, Any]:
    plan = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(plan, dict) or plan.get("schema_version") != PLAN_SCHEMA_VERSION:
        raise ValueError("invalid_plan_schema")
    if plan.get("mode") != "dry_run_preimages_only" or plan.get("strict_fail_closed") is not True:
        raise ValueError("invalid_plan_mode")
    sessions = plan.get("target_sessions")
    if not isinstance(sessions, list):
        raise ValueError("invalid_plan_sessions")
    return plan


def validate_plan_guards(plan: dict[str, Any], *, expected_digest: str, expected_count: int) -> list[str]:
    failures: list[str] = []
    if str(plan.get("selected_plan_digest") or "") != str(expected_digest or ""):
        failures.append("plan_digest_mismatch")
    sessions = plan.get("target_sessions") or []
    if len(sessions) != int(expected_count):
        failures.append("target_count_mismatch")
    blocked_keys = [key for key in plan if str(key).startswith("blocked_") or str(key) == "requires_successor_source_revision"]
    if blocked_keys:
        failures.append("plan_contains_blocked_or_successor_entries")
    for entry in sessions:
        protection = entry.get("protection") or {}
        if protection.get("active_source_revision") or protection.get("source_revision_member") or protection.get("source_revision_manifest"):
            failures.append("plan_contains_protected_session")
            break
    return failures


def _selected_sessions(plan: dict[str, Any], max_sessions: int) -> list[dict[str, Any]]:
    sessions = list(plan.get("target_sessions") or [])
    return sessions[: max(0, int(max_sessions))] if max_sessions else sessions


def _payload_identity(document: dict[str, Any]) -> str:
    """Payload identity with the mutable label excluded.

    Chunk and bundle payload identity never includes these metadata labels, so
    this is a no-op for the base contract. The transcript_session store fallback
    identity historically covers every non-bookkeeping field including the
    correction-mutable project metadata; excluding it here keeps the
    content-invariance check meaningful while the pre-patch project value itself
    stays pinned by ``expected_project``.
    """

    return correction_payload_identity(document)


def _preimage_mismatch(current: dict[str, Any], preimage: dict[str, Any]) -> str:
    if str(current.get("_rev") or "") != str(preimage.get("expected_rev") or ""):
        return "revision_mismatch"
    if str(current.get("project") or "") != str(preimage.get("expected_project") or ""):
        return "project_mismatch"
    if str(current.get("content_hash") or "") != str(preimage.get("expected_content_hash") or ""):
        return "content_hash_mismatch"
    if str(current.get("coverage_hash") or "") != str(preimage.get("expected_coverage_hash") or ""):
        return "coverage_hash_mismatch"
    if preimage.get("legacy_schema"):
        if str(current.get("envelope_fingerprint") or ""):
            return "legacy_preimage_has_envelope"
        expected_digest = str(preimage.get("immutable_content_digest") or "")
        if not expected_digest:
            return "legacy_preimage_missing_digest"
        if immutable_content_digest(current) != expected_digest:
            return "immutable_content_digest_mismatch"
        return ""
    recomputed = _payload_identity(current)
    if recomputed != str(preimage.get("expected_payload_hash") or ""):
        return "payload_hash_mismatch"
    return ""


def _validate_doc_shape(doc: dict[str, Any], preimage: dict[str, Any]) -> str:
    doc_type = str(doc.get("doc_type") or "")
    if doc_type not in CORRECTABLE_TYPES:
        # A transcript_session document is the canonical identity anchor in the
        # base contract. Only a preimage carrying an explicit external evidence
        # provenance token may correct it; without one the base contract is
        # unchanged and the document stays uncorrectable.
        if not (
            doc_type == dm.SourceDocType.TRANSCRIPT_SESSION
            and str(preimage.get("evidence_source") or "").strip()
        ):
            return "uncorrectable_doc_type"
    if doc.get("source_snapshot_schema_version") or doc.get("current_source_scope"):
        return "revision_scoped_immutable_copy"
    return ""


def _collect_documents(sessions: list[dict[str, Any]]) -> list[dict[str, Any]]:
    docs: list[dict[str, Any]] = []
    for entry in sessions:
        for preimage in entry.get("correction_documents") or []:
            if not isinstance(preimage, dict) or not preimage.get("doc_id"):
                raise ValueError("invalid_correction_preimage")
            docs.append(preimage)
    return docs


def _snapshot(doc: dict[str, Any]) -> dict[str, Any]:
    return {key: doc.get(key) for key in ("_id", "_rev", "doc_type", "provider", "project", "project_scope_kind", "session_id_hash", "content_hash", "coverage_hash", "payload_hash", "envelope_fingerprint")}


def _write_backup(path: Path, rows: list[dict[str, Any]]) -> None:
    payload = _canonical_json({"schema_version": BACKUP_SCHEMA_VERSION, "created_at": datetime.now(timezone.utc).isoformat(), "documents": rows}) + "\n"
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as handle:
        handle.write(payload)


def _put_cas(store: Any, doc_id: str, updated: dict[str, Any], expected_rev: str) -> str:
    """One-shot CAS PUT. Never retry over a conflicting revision."""
    if hasattr(store, "_request") and hasattr(store, "_doc_path"):
        status, response = store._request("PUT", store._doc_path(doc_id), json_body=updated)
        if status == 409:
            raise RuntimeError("revision_conflict")
        if status not in (201, 202) or not response.get("ok"):
            raise RuntimeError("write_failed")
        return str(response.get("rev") or "")
    # InMemoryCouchDBSourceStore test adapter: commit only if the exact revision is unchanged.
    current = store._docs.get(doc_id)
    if current is None or str(current.get("_rev") or "") != expected_rev:
        raise RuntimeError("revision_conflict")
    rev_number = int(expected_rev.split("-", 1)[0]) + 1
    rev = f"{rev_number}-" + str(updated.get("payload_hash") or "").split(":", 1)[-1][:12]
    stored = copy.deepcopy(updated)
    stored["_rev"] = rev
    store._docs[doc_id] = stored
    store._note_change(doc_id)
    return rev


def _already_corrected(current: dict[str, Any], preimage: dict[str, Any]) -> bool:
    if str(current.get("project") or "") != str(preimage.get("replacement_project") or ""):
        return False
    replacement_scope_kind = canonicalize_project_scope_kind(preimage.get("replacement_project_scope_kind"))
    if replacement_scope_kind and str(current.get("project_scope_kind") or "") != replacement_scope_kind:
        return False
    if str(current.get("content_hash") or "") != str(preimage.get("expected_content_hash") or ""):
        return False
    if str(current.get("coverage_hash") or "") != str(preimage.get("expected_coverage_hash") or ""):
        return False
    return _payload_identity(current) == str(preimage.get("expected_payload_hash") or "")


def _protection_reason(store: Any, sessions: list[dict[str, Any]]) -> str:
    sids = {str(entry.get("session_id_hash") or "") for entry in sessions}
    for doc_type, reason in (
        (dm.SourceDocType.ACTIVE_SOURCE_REVISION, "active_source_revision_present"),
        (dm.SourceDocType.SOURCE_REVISION_MEMBER, "source_revision_member_present"),
        (dm.SourceDocType.SOURCE_REVISION_MANIFEST, "source_revision_manifest_present"),
    ):
        for doc in store.iter_by_type(doc_type, fields=["_id", "doc_type", "session_id_hash"], page_size=2000):
            if str(doc.get("session_id_hash") or "") in sids:
                return reason
    return ""


def _session_guard_mismatch(store: Any, sessions: list[dict[str, Any]]) -> str:
    for entry in sessions:
        guard = entry.get("session_document_guard") or {}
        doc_id = str(guard.get("doc_id") or "")
        current = store.get(doc_id) if doc_id else None
        if current is None:
            return "session_guard_missing"
        if str(current.get("_rev") or "") != str(guard.get("expected_rev") or ""):
            return "session_guard_revision_mismatch"
        if str(current.get("project") or "") != str(guard.get("expected_project") or ""):
            return "session_guard_project_mismatch"
    return ""


def execute_plan(*, store: Any, plan: dict[str, Any], backup_dir: Path, apply: bool, max_sessions: int = 0) -> dict[str, Any]:
    sessions = _selected_sessions(plan, max_sessions)
    preimages = _collect_documents(sessions)
    result: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "status": "dry_run" if not apply else "planned",
        "mode": "apply" if apply else "dry_run",
        "strict_fail_closed": True,
        "counts": {"planned_sessions": len(sessions), "planned_documents": len(preimages), "validated_documents": 0, "written_documents": 0, "conflicts": 0, "skipped_documents": 0},
        "conflict_reason_counts": {},
        "backup_file_written": False,
        "raw_session_or_document_ids_printed": False,
    }
    current_docs: dict[str, dict[str, Any]] = {}
    conflicts: dict[str, int] = {}
    guard_reason = _protection_reason(store, sessions) or _session_guard_mismatch(store, sessions)
    if guard_reason:
        result["status"] = "conflict_aborted"
        result["conflict_reason_counts"] = {guard_reason: 1}
        result["counts"]["conflicts"] = 1
        return result
    skipped: dict[str, dict[str, Any]] = {}
    for preimage in preimages:
        doc_id = str(preimage.get("doc_id") or "")
        current = store.get(doc_id)
        reason = "missing_document" if current is None else _validate_doc_shape(current, preimage) or _preimage_mismatch(current, preimage)
        if reason and current is not None and not _validate_doc_shape(current, preimage) and _already_corrected(current, preimage):
            skipped[doc_id] = current
            result["counts"]["skipped_documents"] += 1
            continue
        if reason:
            conflicts[reason] = conflicts.get(reason, 0) + 1
            continue
        current_docs[doc_id] = current
        result["counts"]["validated_documents"] += 1
    result["conflict_reason_counts"] = dict(sorted(conflicts.items()))
    result["counts"]["conflicts"] = sum(conflicts.values())
    if conflicts:
        result["status"] = "conflict_aborted"
        return result
    if not apply:
        return result

    backup_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    os.chmod(backup_dir, 0o700)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    backup_path = backup_dir / ("remediation-backup-" + str(plan.get("selected_plan_digest") or "unknown").removeprefix("sha256:")[:16] + "-" + stamp + ".json")
    _write_backup(backup_path, [_snapshot(doc) for doc in current_docs.values()])
    result["backup_file_written"] = True

    try:
        for preimage in preimages:
            doc_id = str(preimage["doc_id"])
            if doc_id in skipped:
                continue
            current = store.get(doc_id)
            reason = "missing_document" if current is None else _preimage_mismatch(current, preimage)
            if reason:
                raise RuntimeError(reason)
            original_payload_hash = _payload_identity(current)
            original_content_digest = immutable_content_digest(current) if preimage.get("legacy_schema") else ""
            updated = copy.deepcopy(current)
            updated["project"] = str(preimage.get("replacement_project") or "")
            replacement_scope_kind = canonicalize_project_scope_kind(preimage.get("replacement_project_scope_kind"))
            if replacement_scope_kind:
                updated["project_scope_kind"] = replacement_scope_kind
            if _payload_identity(updated) != original_payload_hash:
                raise RuntimeError("payload_hash_would_change")
            if original_content_digest and immutable_content_digest(updated) != original_content_digest:
                raise RuntimeError("immutable_content_digest_would_change")
            updated["envelope_fingerprint"] = _document_envelope_fingerprint(updated)
            updated["_rev"] = str(preimage["expected_rev"])
            _put_cas(store, doc_id, updated, str(preimage["expected_rev"]))
            result["counts"]["written_documents"] += 1
    except RuntimeError as exc:
        result["status"] = "conflict_aborted"
        result["conflict_reason_counts"] = {str(exc): 1}
        result["counts"]["conflicts"] = 1
        return result
    result["status"] = "applied"
    return result


def _build_store(args: argparse.Namespace) -> Any:
    from .couchdb_http_store import CouchDBHttpSourceStore, basic_auth_header
    base_url = str(args.couchdb_url or os.environ.get("COUCHDB_URL") or "")
    if not base_url:
        raise ValueError("COUCHDB_URL is required")
    user = str(args.couchdb_user or os.environ.get("COUCHDB_USER") or "")
    password = str(os.environ.get(str(args.couchdb_password_env)) or "")
    return CouchDBHttpSourceStore(base_url=base_url, db=str(args.couchdb_db or os.environ.get("COUCHDB_DB") or "transcript_source"), auth_header=basic_auth_header(user=user, password=password) if user else "", request_timeout_seconds=float(args.couchdb_timeout_seconds))


def _parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog=COMMAND)
    p.add_argument("--plan-file", required=True)
    p.add_argument("--expected-plan-digest", required=True)
    p.add_argument("--expected-target-count", type=int, required=True)
    p.add_argument("--backup-dir", required=True)
    p.add_argument("--apply", action="store_true")
    p.add_argument("--max-sessions", type=int, required=True)
    p.add_argument("--couchdb-url", default="")
    p.add_argument("--couchdb-db", default="transcript_source")
    p.add_argument("--couchdb-user", default="")
    p.add_argument("--couchdb-password-env", default="COUCHDB_PASSWORD")
    p.add_argument("--couchdb-timeout-seconds", type=float, default=120.0)
    return p


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        plan = load_plan(Path(args.plan_file))
        failures = validate_plan_guards(plan, expected_digest=args.expected_plan_digest, expected_count=args.expected_target_count)
        if failures:
            result = {"schema_version": SCHEMA_VERSION, "status": "invariant_failed", "invariant_failures": failures, "raw_session_or_document_ids_printed": False}
            print(json.dumps(result, sort_keys=True))
            return 1
        result = execute_plan(store=_build_store(args), plan=plan, backup_dir=Path(args.backup_dir), apply=bool(args.apply), max_sessions=int(args.max_sessions))
        print(json.dumps(result, sort_keys=True))
        return 0 if result["status"] in {"dry_run", "applied"} else 1
    except Exception as exc:
        print(json.dumps({"schema_version": SCHEMA_VERSION, "status": "failed", "error_class": type(exc).__name__, "raw_session_or_document_ids_printed": False}, sort_keys=True), file=sys.stderr)
        return 1
