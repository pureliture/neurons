"""Read-only planner for selective Hermes project-label remediation.

The planner never writes to CouchDB. It classifies mixed-label Hermes sessions
with the same shared scope policy used by the build lanes, then emits exact
compare-and-swap preimages only for sessions that are eligible for a project-
metadata-only correction. Profile-only, multi-workspace, unknown-label, and
active-revision-pinned sessions remain fail-closed and are never selected.

Only metadata fields are read. Source bodies are never fetched; exact preimages
recompute payload hashes from bookkeeping-independent metadata and use stored
envelope fingerprints only when already present. Missing legacy bookkeeping is
diagnostic, not a blocker, because the CAS revision plus cryptographic content
hash already binds the exact pre-patch document state.
"""

from __future__ import annotations

import argparse
import copy
import hashlib
import json
import os
import sys
from collections import Counter, defaultdict
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

from . import document_model as dm
from ..project_scope import canonicalize_project_scope_kind, classify_project_scope
from .source_store import payload_hash
from .hermes_project_scope import (
    HERMES_PROFILE_NAMES_ENV,
    decide_hermes_project_scope,
    is_workspace_value,
    parse_profile_names,
)


COMMAND = "hermes-project-remediation-plan"
SCHEMA_VERSION = "hermes_project_remediation_plan.v1"
PLAN_FILE_SCHEMA_VERSION = "hermes_project_remediation_preimages.v1"
PATCH_OPERATION = "project_metadata_only_cas"

CLASS_SINGLE_LABEL = "single_label"
CLASS_ELIGIBLE = "eligible_unpinned_project_metadata_correction"
CLASS_REQUIRES_SUCCESSOR = "requires_successor_source_revision"
CLASS_BLOCKED_STAGED_REVISION = "blocked_staged_source_revision_control_plane"
CLASS_BLOCKED_PROFILE_ONLY = "blocked_profile_vs_profile_scope"
CLASS_BLOCKED_MULTI_WORKSPACE = "blocked_multiple_workspace_scope"
CLASS_BLOCKED_UNRESOLVED = "blocked_unresolved_or_unknown_scope"
CLASS_BLOCKED_INVALID_PREIMAGE = "blocked_invalid_correction_preimage"
CLASS_BLOCKED_MISSING_SESSION = "blocked_missing_or_ambiguous_session_document"

SOURCE_METADATA_FIELDS = [
    "_id",
    "_rev",
    "doc_type",
    "provider",
    "project",
    "session_id_hash",
    "content_hash",
    "coverage_hash",
    "payload_hash",
    "envelope_fingerprint",
    "turn_start_index",
    "turn_end_index",
    "part_index",
    "part_count",
    "char_start",
    "char_end",
    "observed_at_start",
    "observed_at_end",
    "source_snapshot_schema_version",
    "current_source_scope",
]
CONTROL_METADATA_FIELDS = ["_id", "doc_type", "provider", "project", "session_id_hash"]
CORRECTABLE_SOURCE_TYPES = frozenset(
    {dm.SourceDocType.CONVERSATION_CHUNK, dm.SourceDocType.TOOL_EVIDENCE_BUNDLE}
)

EVIDENCE_CORRECTABLE_SOURCE_TYPES = frozenset(
    {
        dm.SourceDocType.CONVERSATION_CHUNK,
        dm.SourceDocType.TOOL_EVIDENCE_BUNDLE,
        dm.SourceDocType.TRANSCRIPT_SESSION,
    }
)
EVIDENCE_SCHEMA_VERSION = "hermes_project_remediation_evidence.v1"


def normalize_evidence_project(cwd: str) -> str:
    """Normalize a capture-time evidence path into a project label, string rules only.

    The Hermes sqlite evidence is a frozen historical string: the path may not
    exist anymore, so no filesystem or Git lookup is ever performed here. The
    one structural rule beyond the generic canonicalization is the worktree
    convention: ``.../<repo>/.worktrees/<slug>`` belongs to ``<repo>`` -- the
    worktree slug is a scratch checkout, never a project label. Bare labels
    without path separators pass through unchanged, so already-normalized
    evidence stays stable.
    """

    from ..session_memory.transcript_model import canonicalize_project

    value = str(cwd or "").strip()
    if not value:
        return ""
    parts = [part for part in value.replace("\\", "/").split("/") if part]
    lowered = [part.lower() for part in parts]
    if ".worktrees" in lowered:
        index = lowered.index(".worktrees")
        if index == 0:
            return ""
        parts = parts[:index]
    if not parts:
        return ""
    return canonicalize_project("/".join(parts))


def _canonical_json(value: object) -> str:
    return json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":"))


def _digest(value: object) -> str:
    return "sha256:" + hashlib.sha256(_canonical_json(value).encode("utf-8")).hexdigest()


def _sort_docs(documents: Iterable[dict]) -> list[dict]:
    return sorted(documents, key=lambda doc: str(doc.get("_id") or ""))


def _iter_type(store: Any, doc_type: str, *, provider: str = "", fields: list[str] | None = None) -> list[dict]:
    selector = {"provider": provider} if provider else None
    return _sort_docs(
        store.iter_by_type(
            doc_type,
            fields=fields,
            selector=selector,
            page_size=2000,
        )
    )


def _label_kind(value: str, profile_names: frozenset[str]) -> str:
    if value in profile_names:
        return "profile"
    if is_workspace_value(value, profile_names):
        return "workspace"
    return "other"


def _shape_counts(labels: Iterable[str], profile_names: frozenset[str]) -> Counter:
    counts: Counter[str] = Counter()
    for value in labels:
        counts[_label_kind(value, profile_names)] += 1
    return counts


def _pair_shape(session_project: str, chunk_projects: Iterable[str], profile_names: frozenset[str]) -> str:
    chunk_counts = _shape_counts(chunk_projects, profile_names)
    return (
        "session="
        + _label_kind(session_project, profile_names)
        + ";chunk_workspace="
        + str(chunk_counts.get("workspace", 0))
        + ";chunk_profiles="
        + str(chunk_counts.get("profile", 0))
        + ";chunk_other="
        + str(chunk_counts.get("other", 0))
    )


def _valid_hash_token(value: str) -> bool:
    if not value.startswith("sha256:") or len(value) != len("sha256:") + 64:
        return False
    try:
        int(value.removeprefix("sha256:"), 16)
    except ValueError:
        return False
    return True


def load_allowlist(path: Path) -> frozenset[str]:
    """Load private session-id-hash allowlist input without echoing entries."""

    text = path.read_text(encoding="utf-8")
    values: list[str] = []
    try:
        parsed = json.loads(text)
    except json.JSONDecodeError:
        parsed = None
    if isinstance(parsed, list):
        values.extend(str(item or "") for item in parsed)
    elif isinstance(parsed, dict):
        raw = parsed.get("session_id_hashes") or parsed.get("sessions") or []
        if not isinstance(raw, list):
            raise ValueError("allowlist session list is invalid")
        values.extend(str(item or "") for item in raw)
    else:
        values.extend(line.strip() for line in text.splitlines())
    normalized = {value.strip() for value in values if value.strip() and not value.strip().startswith("#")}
    invalid = [value for value in normalized if not _valid_hash_token(value)]
    if invalid:
        raise ValueError("allowlist contains invalid session_id_hash entries")
    return frozenset(normalized)


def _source_doc_key(doc: Mapping[str, object]) -> str:
    return str(doc.get("_id") or "")


def _session_guard_preimage(document: Mapping[str, object]) -> tuple[dict, str]:
    """Return the exact canonical session guard used to bind a correction batch."""

    if str(document.get("doc_type") or "") != dm.SourceDocType.TRANSCRIPT_SESSION:
        return {}, "session_doc_type_mismatch"
    if document.get("source_snapshot_schema_version") or document.get("current_source_scope"):
        return {}, "revision_scoped_immutable_copy"
    if not str(document.get("_rev") or ""):
        return {}, "missing_expected_revision"
    payload_hash_value = str(document.get("payload_hash") or "")
    envelope_fingerprint = str(document.get("envelope_fingerprint") or "")
    return {
        "doc_id": str(document.get("_id") or ""),
        "doc_type": str(document.get("doc_type") or ""),
        "guard_operation": "canonical_session_identity_cas_guard",
        "expected_rev": str(document.get("_rev") or ""),
        "expected_project": str(document.get("project") or ""),
        "expected_payload_hash": payload_hash_value,
        "payload_hash_source": "stored_bookkeeping" if payload_hash_value else "unavailable_metadata_only",
        "expected_envelope_fingerprint": envelope_fingerprint,
        "envelope_fingerprint_source": "stored_bookkeeping" if envelope_fingerprint else "unavailable_metadata_only",
    }, ""


def _membership_digest(documents: Iterable[Mapping[str, object]]) -> str:
    rows = []
    for doc in documents:
        rows.append({
            "doc_id": str(doc.get("_id") or ""),
            "doc_type": str(doc.get("doc_type") or ""),
            "rev": str(doc.get("_rev") or ""),
            "project": str(doc.get("project") or ""),
            "content_hash": str(doc.get("content_hash") or ""),
            "coverage_hash": str(doc.get("coverage_hash") or ""),
        })
    return _digest(sorted(rows, key=lambda row: str(row["doc_id"])))


IMMUTABLE_DIGEST_EXCLUDED_FIELDS = frozenset({"project", "project_scope_kind", "_rev", "envelope_fingerprint", "body"})
LEGACY_PREIMAGE_REASONS = frozenset({"payload_hash_bookkeeping_mismatch", "missing_coverage_hash"})


def immutable_content_digest(document: Mapping[str, object]) -> str:
    """SHA-256 over every invariant document field.

    Excludes only the fields the correction is allowed to touch (``project``,
    ``project_scope_kind``, ``envelope_fingerprint``) plus the volatile ``_rev``
    and the raw ``body``.
    The body is still pinned transitively: chunk ``content_hash`` is
    ``sha256(body)`` by construction in the document model, so covering
    ``content_hash`` inside this digest commits to the exact body bytes without
    the planner ever reading raw source text. Stored bookkeeping
    (``payload_hash``/``coverage_hash``) is covered as-is, so any drift or
    rewrite of those fields is detected at apply time.
    """

    payload = {key: value for key, value in dict(document).items() if key not in IMMUTABLE_DIGEST_EXCLUDED_FIELDS}
    return "sha256:" + hashlib.sha256(_canonical_json(payload).encode("utf-8")).hexdigest()


def correction_payload_identity(document: Mapping[str, object]) -> str:
    """Payload identity excluding the metadata fields this correction may change."""

    mutable_correction_fields = {"project", "project_scope_kind"}
    return payload_hash({key: value for key, value in dict(document).items() if key not in mutable_correction_fields})


def _is_legacy_schema_document(document: Mapping[str, object]) -> bool:
    """True only for verifiable pre-envelope-bookkeeping documents.

    ``envelope_fingerprint`` bookkeeping was introduced with the canonical
    envelope dedupe contract; documents ingested before that schema carry no
    fingerprint at all. A document that *has* a fingerprint but fails payload
    bookkeeping recomputation is corrupted in a way legacy schema drift cannot
    explain and must never enter the legacy path.
    """

    if str(document.get("envelope_fingerprint") or ""):
        return False
    if document.get("source_snapshot_schema_version") or document.get("current_source_scope"):
        return False
    return bool(str(document.get("_rev") or ""))


def _legacy_correction_preimage(
    document: Mapping[str, object],
    canonical_project: str,
    *,
    evidence_source: str,
    replacement_project_scope_kind: str = "",
) -> tuple[dict, str]:
    """Strict preimage for verifiable legacy-schema documents.

    Never rewrites stored bookkeeping: the unverifiable legacy ``payload_hash``
    is pinned verbatim inside ``immutable_content_digest`` instead of being
    recomputed. The digest covers every invariant field (body transitively via
    ``content_hash``), so the apply-time CAS contract still proves byte-exact
    invariance of everything except the corrected label.
    """

    doc_type = str(document.get("doc_type") or "")
    if doc_type == dm.SourceDocType.CONVERSATION_CHUNK and not str(document.get("content_hash") or ""):
        return {}, "missing_content_hash"
    preimage = {
        "doc_id": str(document.get("_id") or ""),
        "doc_type": doc_type,
        "patch_operation": PATCH_OPERATION,
        "expected_rev": str(document.get("_rev") or ""),
        "expected_project": str(document.get("project") or ""),
        "replacement_project": canonical_project,
        "expected_content_hash": str(document.get("content_hash") or ""),
        "expected_coverage_hash": str(document.get("coverage_hash") or ""),
        "expected_payload_hash": str(document.get("payload_hash") or ""),
        "payload_hash_source": "legacy_stored_unverifiable_pinned",
        "expected_envelope_fingerprint": str(document.get("envelope_fingerprint") or ""),
        "envelope_fingerprint_source": "unavailable_metadata_only",
        "legacy_schema": True,
        "immutable_content_digest": immutable_content_digest(document),
    }
    scope_kind = canonicalize_project_scope_kind(replacement_project_scope_kind)
    if scope_kind:
        preimage["replacement_project_scope_kind"] = scope_kind
    if evidence_source:
        preimage["evidence_source"] = evidence_source
    return preimage, ""


def _correction_preimage(
    document: Mapping[str, object],
    canonical_project: str,
    *,
    evidence_source: str = "",
    replacement_project_scope_kind: str = "",
) -> tuple[dict, str]:
    """Return a safe exact preimage or ``({}, reason)``.

    ``transcript_session`` documents are the canonical identity anchor in the
    base contract and are never corrected from internal labels alone. An
    explicit external evidence provenance token (for example the frozen Hermes
    sqlite capture-time working directory) is the only way a session document
    may enter the correction set.
    """

    doc_type = str(document.get("doc_type") or "")
    evidence = str(evidence_source or "").strip()
    correctable = doc_type in CORRECTABLE_SOURCE_TYPES or (
        evidence and doc_type == dm.SourceDocType.TRANSCRIPT_SESSION
    )
    if not correctable:
        return {}, "uncorrectable_doc_type"
    if document.get("source_snapshot_schema_version") or document.get("current_source_scope"):
        return {}, "revision_scoped_immutable_copy"
    if not str(document.get("_rev") or ""):
        return {}, "missing_expected_revision"
    if doc_type == dm.SourceDocType.CONVERSATION_CHUNK and not str(document.get("content_hash") or ""):
        return {}, "missing_content_hash"
    if doc_type == dm.SourceDocType.TOOL_EVIDENCE_BUNDLE and not str(document.get("coverage_hash") or ""):
        return {}, "missing_coverage_hash"
    recomputed_payload_hash = correction_payload_identity(document)
    stored_payload_hash = str(document.get("payload_hash") or "")
    if stored_payload_hash and doc_type in CORRECTABLE_SOURCE_TYPES:
        # Chunks and bundles never fold the project label into their payload
        # identity, so the stored bookkeeping hash must recompute exactly. For
        # transcript_session documents the store's fallback payload identity
        # historically includes the mutable label field; the correction
        # contract therefore pins the project-excluding recomputation and the
        # project value itself is pinned separately through expected_project.
        unstripped = payload_hash(dict(document))
        if stored_payload_hash != unstripped:
            return {}, "payload_hash_bookkeeping_mismatch"
    envelope_fingerprint = str(document.get("envelope_fingerprint") or "")
    preimage = {
        "doc_id": str(document.get("_id") or ""),
        "doc_type": doc_type,
        "patch_operation": PATCH_OPERATION,
        "expected_rev": str(document.get("_rev") or ""),
        "expected_project": str(document.get("project") or ""),
        "replacement_project": canonical_project,
        "expected_content_hash": str(document.get("content_hash") or ""),
        "expected_coverage_hash": str(document.get("coverage_hash") or ""),
        "expected_payload_hash": recomputed_payload_hash,
        "payload_hash_source": "stored_bookkeeping_verified" if stored_payload_hash else "recomputed_metadata",
        "expected_envelope_fingerprint": envelope_fingerprint,
        "envelope_fingerprint_source": "stored_bookkeeping" if envelope_fingerprint else "unavailable_metadata_only",
    }
    scope_kind = canonicalize_project_scope_kind(replacement_project_scope_kind)
    if scope_kind:
        preimage["replacement_project_scope_kind"] = scope_kind
    if evidence:
        preimage["evidence_source"] = evidence
    return preimage, ""


def build_hermes_project_remediation_plan(
    *,
    store: Any,
    profile_names: Iterable[str],
    allowlist: Iterable[str] | None = None,
    expected_target_count: int | None = None,
) -> dict[str, Any]:
    """Build a complete read-only remediation plan.

    The returned full report contains hash-only target entries. Use
    :func:`public_report` for stdout-safe output; write the filtered plan file
    only to an operator-chosen private path.
    """

    profiles = frozenset(str(value or "") for value in profile_names if str(value or ""))
    if not profiles:
        raise ValueError("HERMES_PROFILE_NAMES must not be empty")
    allow = frozenset(str(value or "") for value in (allowlist or ()) if str(value or ""))
    try:
        database_identity = store.get_db_identity()
    except Exception:
        database_identity = {"unavailable": True}

    session_docs = _iter_type(
        store,
        dm.SourceDocType.TRANSCRIPT_SESSION,
        provider="hermes",
        fields=SOURCE_METADATA_FIELDS,
    )
    chunk_docs = _iter_type(
        store,
        dm.SourceDocType.CONVERSATION_CHUNK,
        provider="hermes",
        fields=SOURCE_METADATA_FIELDS,
    )
    bundle_docs = _iter_type(
        store,
        dm.SourceDocType.TOOL_EVIDENCE_BUNDLE,
        provider="hermes",
        fields=SOURCE_METADATA_FIELDS,
    )
    control_docs = {
        doc_type: _iter_type(store, doc_type, fields=CONTROL_METADATA_FIELDS)
        for doc_type in (
            dm.SourceDocType.ACTIVE_SOURCE_REVISION,
            dm.SourceDocType.COVERAGE_MANIFEST,
            dm.SourceDocType.PROJECTION_STATE,
            dm.SourceDocType.RETENTION_MANIFEST,
            dm.SourceDocType.SOURCE_REVISION_MEMBER,
            dm.SourceDocType.SOURCE_REVISION_MANIFEST,
        )
    }

    sessions_by_sid: dict[str, list[dict]] = defaultdict(list)
    source_by_sid: dict[str, list[dict]] = defaultdict(list)
    for doc in session_docs:
        sid = str(doc.get("session_id_hash") or "")
        if sid:
            sessions_by_sid[sid].append(doc)
    for doc in (*chunk_docs, *bundle_docs):
        sid = str(doc.get("session_id_hash") or "")
        if sid:
            source_by_sid[sid].append(doc)

    control_sids = {
        doc_type: {
            str(doc.get("session_id_hash") or "")
            for doc in docs
            if str(doc.get("session_id_hash") or "")
        }
        for doc_type, docs in control_docs.items()
    }

    all_sids = sorted(set(sessions_by_sid) | set(source_by_sid))
    classification_counts: Counter[str] = Counter()
    notes: Counter[str] = Counter()
    pair_shapes: Counter[str] = Counter()
    protection_shapes: Counter[str] = Counter()
    target_workspace_count: set[str] = set()
    correction_doc_type_counts: Counter[str] = Counter()
    invalid_preimage_reasons: Counter[str] = Counter()
    eligible_entries: list[dict[str, Any]] = []
    eligible_sids: set[str] = set()
    blocked_sids: set[str] = set()

    for sid in all_sids:
        session_members = sessions_by_sid.get(sid, [])
        source_members = source_by_sid.get(sid, [])
        docs = [*session_members, *source_members]
        labels = {str(doc.get("project") or "") for doc in docs if str(doc.get("project") or "")}
        if len(labels) <= 1:
            classification_counts[CLASS_SINGLE_LABEL] += 1
            continue

        session_project = str((session_members[0] if session_members else source_members[0]).get("project") or "")
        chunk_projects = {
            str(doc.get("project") or "")
            for doc in source_members
            if doc.get("doc_type") == dm.SourceDocType.CONVERSATION_CHUNK and str(doc.get("project") or "")
        }
        pair_shapes[_pair_shape(session_project, chunk_projects, profiles)] += 1
        decision = decide_hermes_project_scope(
            docs,
            provider="hermes",
            session_project=session_project,
            session_doc_ids=[_source_doc_key(doc) for doc in session_members],
            profile_names=profiles,
        )
        for note in decision.notes:
            notes[note] += 1

        protection = {
            "active_source_revision": sid in control_sids[dm.SourceDocType.ACTIVE_SOURCE_REVISION],
            "coverage_manifest": sid in control_sids[dm.SourceDocType.COVERAGE_MANIFEST],
            "projection_state": sid in control_sids[dm.SourceDocType.PROJECTION_STATE],
            "retention_manifest": sid in control_sids[dm.SourceDocType.RETENTION_MANIFEST],
            "tool_evidence_bundle": any(
                doc.get("doc_type") == dm.SourceDocType.TOOL_EVIDENCE_BUNDLE for doc in source_members
            ),
            "source_revision_member": sid in control_sids[dm.SourceDocType.SOURCE_REVISION_MEMBER],
            "source_revision_manifest": sid in control_sids[dm.SourceDocType.SOURCE_REVISION_MANIFEST],
        }
        protection_shapes[
            "+".join(f"{key}={str(value).lower()}" for key, value in sorted(protection.items()))
        ] += 1

        label_counts = _shape_counts(labels, profiles)
        if decision.inconsistent:
            if label_counts.get("workspace", 0) > 1:
                classification = CLASS_BLOCKED_MULTI_WORKSPACE
            elif label_counts.get("workspace", 0) == 0 and label_counts.get("profile", 0) > 1:
                classification = CLASS_BLOCKED_PROFILE_ONLY
            else:
                classification = CLASS_BLOCKED_UNRESOLVED
            classification_counts[classification] += 1
            blocked_sids.add(sid)
            continue
        if len(session_members) != 1:
            classification_counts[CLASS_BLOCKED_MISSING_SESSION] += 1
            blocked_sids.add(sid)
            continue
        if not decision.normalized_projects:
            classification_counts[CLASS_BLOCKED_UNRESOLVED] += 1
            blocked_sids.add(sid)
            continue
        if protection["active_source_revision"]:
            classification_counts[CLASS_REQUIRES_SUCCESSOR] += 1
            blocked_sids.add(sid)
            continue
        if protection["source_revision_member"] or protection["source_revision_manifest"]:
            classification_counts[CLASS_BLOCKED_STAGED_REVISION] += 1
            blocked_sids.add(sid)
            continue

        session_full = session_members[0]
        session_guard, session_guard_reason = _session_guard_preimage(session_full)
        if session_guard_reason or str(session_full.get("project") or "") != decision.canonical_project:
            classification_counts[CLASS_BLOCKED_INVALID_PREIMAGE] += 1
            blocked_sids.add(sid)
            invalid_preimage_reasons[session_guard_reason or "canonical_session_project_mismatch"] += 1
            continue

        normalized_labels = set(decision.normalized_projects)
        correction_candidates = [
            doc
            for doc in source_members
            if str(doc.get("project") or "") in normalized_labels
            and str(doc.get("doc_type") or "") in CORRECTABLE_SOURCE_TYPES
        ]
        preimages: list[dict[str, object]] = []
        invalid: list[str] = []
        for metadata in correction_candidates:
            document = metadata
            preimage, reason = _correction_preimage(document, decision.canonical_project)
            if reason:
                invalid.append(reason)
                continue
            if str(metadata.get("project") or "") != str(document.get("project") or ""):
                invalid.append("project_changed_during_plan")
                continue
            preimages.append(preimage)
        if invalid or len(preimages) != len(correction_candidates) or not preimages:
            classification_counts[CLASS_BLOCKED_INVALID_PREIMAGE] += 1
            blocked_sids.add(sid)
            for reason in invalid or ["empty_correction_set"]:
                invalid_preimage_reasons[reason] += 1
            continue

        classification_counts[CLASS_ELIGIBLE] += 1
        eligible_sids.add(sid)
        target_workspace_count.add(decision.canonical_project)
        for preimage in preimages:
            correction_doc_type_counts[str(preimage["doc_type"])] += 1
        eligible_entries.append(
            {
                "session_id_hash": sid,
                "original_project": decision.original_project,
                "canonical_project": decision.canonical_project,
                "normalized_project_label_count": len(decision.normalized_projects),
                "policy_notes": list(decision.notes),
                "protection": protection,
                "session_document_guard": session_guard,
                "source_membership_digest": _membership_digest(docs),
                "correction_documents": sorted(preimages, key=lambda item: str(item["doc_id"])),
            }
        )

    eligible_entries.sort(key=lambda item: str(item["session_id_hash"]))
    unknown_allowlist = allow - set(all_sids)
    ineligible_allowlist = (allow & set(all_sids)) - eligible_sids
    selected_entries = [entry for entry in eligible_entries if entry["session_id_hash"] in allow]
    selected_sids = {str(entry["session_id_hash"]) for entry in selected_entries}
    correction_total = sum(len(entry["correction_documents"]) for entry in selected_entries)
    eligible_correction_total = sum(len(entry["correction_documents"]) for entry in eligible_entries)

    invariant_failures: list[str] = []
    if unknown_allowlist:
        invariant_failures.append("allowlist_contains_unknown_sessions")
    if ineligible_allowlist:
        invariant_failures.append("allowlist_contains_blocked_or_ineligible_sessions")
    if expected_target_count is not None:
        actual_target_count = len(selected_entries) if allow else len(eligible_entries)
        if actual_target_count != int(expected_target_count):
            invariant_failures.append("target_count_mismatch")

    full_report: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "status": "invariant_failed" if invariant_failures else "dry_run",
        "mode": "read_only_dry_run",
        "strict_fail_closed": True,
        "compatibility": {
            "project_metadata_not_in_payload_hash": True,
            "ordinary_reingress_would_conflict_on_envelope_fingerprint": True,
            "unpinned_correction_requires_exact_cas_preimage": True,
            "pinned_correction_requires_immutable_successor_source_revision": True,
            "planner_reads_source_bodies": False,
        },
        "provider": "hermes",
        "database_identity_digest": _digest(database_identity),
        "profile_count": len(profiles),
        "counts": {
            "hermes_sessions": len(all_sids),
            "single_label_sessions": classification_counts[CLASS_SINGLE_LABEL],
            "multi_label_sessions": len(all_sids) - classification_counts[CLASS_SINGLE_LABEL],
            "eligible_target_sessions": classification_counts[CLASS_ELIGIBLE],
            "selected_target_sessions": len(selected_entries),
            "selected_correction_documents": correction_total,
            "eligible_correction_documents": eligible_correction_total,
            "blocked_sessions": len(blocked_sids),
            "blocked_profile_vs_profile_scope": classification_counts[CLASS_BLOCKED_PROFILE_ONLY],
            "blocked_multiple_workspace_scope": classification_counts[CLASS_BLOCKED_MULTI_WORKSPACE],
            "blocked_unresolved_or_unknown_scope": classification_counts[CLASS_BLOCKED_UNRESOLVED],
            "blocked_invalid_correction_preimage": classification_counts[CLASS_BLOCKED_INVALID_PREIMAGE],
            "requires_successor_source_revision": classification_counts[CLASS_REQUIRES_SUCCESSOR],
            "blocked_staged_source_revision_control_plane": classification_counts[CLASS_BLOCKED_STAGED_REVISION],
            "distinct_target_workspaces": len(target_workspace_count),
            "allowlist_entries": len(allow),
            "allowlist_unknown_entries": len(unknown_allowlist),
            "allowlist_ineligible_entries": len(ineligible_allowlist),
        },
        "classification_counts": {
            name: classification_counts[name]
            for name in (
                CLASS_SINGLE_LABEL,
                CLASS_ELIGIBLE,
                CLASS_REQUIRES_SUCCESSOR,
                CLASS_BLOCKED_STAGED_REVISION,
                CLASS_BLOCKED_PROFILE_ONLY,
                CLASS_BLOCKED_MULTI_WORKSPACE,
                CLASS_BLOCKED_UNRESOLVED,
                CLASS_BLOCKED_INVALID_PREIMAGE,
                CLASS_BLOCKED_MISSING_SESSION,
            )
        },
        "pair_shape_counts": dict(sorted(pair_shapes.items())),
        "policy_note_counts": dict(sorted(notes.items())),
        "protection_shape_counts": dict(sorted(protection_shapes.items())),
        "correction_doc_type_counts": dict(sorted(correction_doc_type_counts.items())),
        "invalid_preimage_reason_counts": dict(sorted(invalid_preimage_reasons.items())),
        "invariant_failures": invariant_failures,
        "expected_target_count": expected_target_count,
        "eligible_plan_digest": _digest(eligible_entries),
        "selected_plan_digest": _digest(selected_entries),
        "target_sessions": eligible_entries,
        "selected_session_id_hashes": sorted(selected_sids),
    }
    return full_report


def build_evidence_backed_plan(
    *,
    store: Any,
    evidence_entries: Iterable[Mapping[str, object]],
    expected_target_count: int | None = None,
    provider: str = "hermes",
    allow_legacy_preimage: bool = False,
    use_scope_classification: bool = False,
) -> dict[str, Any]:
    """Build a remediation plan whose correction authority is external evidence.

    Unlike the internal-label planner above, every correction here is justified
    by an explicit frozen capture-time provenance record (for example the
    Hermes sqlite working directory at capture time). Each entry carries:

    - ``session_id_hash``: the hash-addressed session identity;
    - ``cwd``: the frozen evidence string. Bare already-normalized labels pass
      through unchanged; ``.../<repo>/.worktrees/<slug>`` collapses to
      ``<repo>`` by pure string rules -- no filesystem or Git lookup;
    - ``evidence_source``: a non-empty provenance token recorded on every
      preimage so the executor can tell evidence-backed session corrections
      apart from the base internal-label contract.

    Only sessions whose stored labels disagree with the evidence become
    targets. Protected sessions (active or staged source revisions) stay
    blocked exactly like the base planner, and blocked entries never reach the
    plan document. With ``use_scope_classification=True``, scoped evidence may
    carry ``replacement_project_scope_kind`` as additive correction metadata;
    unscoped evidence remains excluded instead of guessed.
    """

    provider = str(provider or "").strip()
    if not provider:
        raise ValueError("evidence-backed remediation requires a non-empty provider")

    entries = list(evidence_entries or ())
    seen: set[str] = set()
    normalized_evidence: dict[str, dict[str, str]] = {}
    invalid_evidence_reasons: Counter[str] = Counter()
    for raw in entries:
        if not isinstance(raw, Mapping):
            raise ValueError("evidence entries must be mappings")
        sid = str(raw.get("session_id_hash") or "")
        source = str(raw.get("evidence_source") or "").strip()
        if not sid or not source:
            raise ValueError("evidence entries require session_id_hash and evidence_source")
        if sid in seen:
            raise ValueError("duplicate evidence session")
        seen.add(sid)
        raw_correct = str(raw.get("cwd") or raw.get("correct_project") or "")
        correct = normalize_evidence_project(raw_correct)
        scope_kind = ""
        if use_scope_classification:
            scope_kind, scoped_project = classify_project_scope(raw_correct)
            correct = scoped_project if scope_kind in {"repo", "multi_repo", "agent_ops"} else ""
        normalized_evidence[sid] = {
            "correct_project": correct,
            "evidence_source": source,
            "project_scope_kind": scope_kind,
            "unscoped_evidence": "yes" if use_scope_classification and raw_correct.strip() and scope_kind == "unscoped" else "",
        }

    # Session documents are small metadata-only documents, and their store
    # fallback payload identity covers every non-bookkeeping field. Iterating
    # them in full keeps the preimage recomputation byte-exact; chunk/bundle
    # identity is metadata-defined and stays projected.
    session_docs = _iter_type(store, dm.SourceDocType.TRANSCRIPT_SESSION, provider=provider, fields=None)
    chunk_docs = _iter_type(store, dm.SourceDocType.CONVERSATION_CHUNK, provider=provider, fields=SOURCE_METADATA_FIELDS)
    bundle_docs = _iter_type(store, dm.SourceDocType.TOOL_EVIDENCE_BUNDLE, provider=provider, fields=SOURCE_METADATA_FIELDS)
    control_docs = {
        doc_type: _iter_type(store, doc_type, fields=CONTROL_METADATA_FIELDS)
        for doc_type in (
            dm.SourceDocType.ACTIVE_SOURCE_REVISION,
            dm.SourceDocType.COVERAGE_MANIFEST,
            dm.SourceDocType.PROJECTION_STATE,
            dm.SourceDocType.RETENTION_MANIFEST,
            dm.SourceDocType.SOURCE_REVISION_MEMBER,
            dm.SourceDocType.SOURCE_REVISION_MANIFEST,
        )
    }
    sessions_by_sid: dict[str, list[dict]] = defaultdict(list)
    source_by_sid: dict[str, list[dict]] = defaultdict(list)
    for doc in session_docs:
        sessions_by_sid[str(doc.get("session_id_hash") or "")].append(doc)
    for doc in (*chunk_docs, *bundle_docs):
        source_by_sid[str(doc.get("session_id_hash") or "")].append(doc)
    control_sids = {
        doc_type: {str(doc.get("session_id_hash") or "") for doc in docs if str(doc.get("session_id_hash") or "")}
        for doc_type, docs in control_docs.items()
    }

    classification_counts: Counter[str] = Counter()
    invalid_preimage_reasons: Counter[str] = Counter()
    eligible_entries: list[dict[str, Any]] = []
    unknown_sids: set[str] = set()

    for sid in sorted(normalized_evidence):
        evidence = normalized_evidence[sid]
        correct = evidence["correct_project"]
        source = evidence["evidence_source"]
        scope_kind = evidence.get("project_scope_kind") or ""
        session_members = sessions_by_sid.get(sid, [])
        source_members = source_by_sid.get(sid, [])
        if not session_members and not source_members:
            unknown_sids.add(sid)
            classification_counts["evidence_unknown_session"] += 1
            continue
        if not correct:
            reason = "unscoped_evidence_project" if evidence.get("unscoped_evidence") else "empty_evidence_project"
            classification_counts[CLASS_BLOCKED_INVALID_PREIMAGE] += 1
            invalid_preimage_reasons[reason] += 1
            if reason == "empty_evidence_project":
                invalid_evidence_reasons[reason] += 1
            continue
        if len(session_members) != 1:
            classification_counts[CLASS_BLOCKED_MISSING_SESSION] += 1
            continue
        if sid in control_sids[dm.SourceDocType.ACTIVE_SOURCE_REVISION]:
            classification_counts[CLASS_REQUIRES_SUCCESSOR] += 1
            continue
        if sid in control_sids[dm.SourceDocType.SOURCE_REVISION_MEMBER] or sid in control_sids[dm.SourceDocType.SOURCE_REVISION_MANIFEST]:
            classification_counts[CLASS_BLOCKED_STAGED_REVISION] += 1
            continue

        session_full = session_members[0]
        session_guard, session_guard_reason = _session_guard_preimage(session_full)
        if session_guard_reason:
            classification_counts[CLASS_BLOCKED_INVALID_PREIMAGE] += 1
            invalid_preimage_reasons[session_guard_reason] += 1
            continue

        docs = [session_full, *source_members]
        correction_candidates = [
            doc
            for doc in docs
            if str(doc.get("project") or "") != correct
            and str(doc.get("doc_type") or "") in EVIDENCE_CORRECTABLE_SOURCE_TYPES
        ]
        if not correction_candidates:
            classification_counts[CLASS_SINGLE_LABEL] += 1
            continue
        preimages: list[dict[str, object]] = []
        invalid: list[str] = []
        for document in correction_candidates:
            preimage, reason = _correction_preimage(
                document,
                correct,
                evidence_source=source,
                replacement_project_scope_kind=scope_kind,
            )
            if reason and allow_legacy_preimage and reason in LEGACY_PREIMAGE_REASONS:
                fetched = store.get(str(document.get("_id") or ""))
                # Raw source bodies are never needed: the digest pins them
                # transitively through content_hash, so drop the field before
                # any further handling instead of retaining it in memory.
                full_document = (
                    {key: value for key, value in fetched.items() if key != "body"} if fetched else None
                )
                if full_document and _is_legacy_schema_document(full_document):
                    preimage, reason = _legacy_correction_preimage(
                        full_document,
                        correct,
                        evidence_source=source,
                        replacement_project_scope_kind=scope_kind,
                    )
            if reason:
                invalid.append(reason)
                continue
            preimages.append(preimage)
        if invalid or len(preimages) != len(correction_candidates):
            classification_counts[CLASS_BLOCKED_INVALID_PREIMAGE] += 1
            for reason in invalid or ["empty_correction_set"]:
                invalid_preimage_reasons[reason] += 1
            continue

        protection = {
            "active_source_revision": False,
            "coverage_manifest": sid in control_sids[dm.SourceDocType.COVERAGE_MANIFEST],
            "projection_state": sid in control_sids[dm.SourceDocType.PROJECTION_STATE],
            "retention_manifest": sid in control_sids[dm.SourceDocType.RETENTION_MANIFEST],
            "tool_evidence_bundle": any(doc.get("doc_type") == dm.SourceDocType.TOOL_EVIDENCE_BUNDLE for doc in source_members),
            "source_revision_member": False,
            "source_revision_manifest": False,
        }
        classification_counts[CLASS_ELIGIBLE] += 1
        eligible_entries.append(
            {
                "session_id_hash": sid,
                "original_project": str(session_full.get("project") or ""),
                "canonical_project": correct,
                **({"canonical_project_scope_kind": scope_kind} if use_scope_classification and scope_kind else {}),
                "evidence_source": source,
                "normalized_project_label_count": len({str(doc.get("project") or "") for doc in docs}),
                "policy_notes": ["evidence_backed_sqlite_cwd"],
                "protection": protection,
                "session_document_guard": session_guard,
                "source_membership_digest": _membership_digest(docs),
                "correction_documents": sorted(preimages, key=lambda item: str(item["doc_id"])),
            }
        )

    eligible_entries.sort(key=lambda item: str(item["session_id_hash"]))
    selected_sids = {str(entry["session_id_hash"]) for entry in eligible_entries}
    correction_total = sum(len(entry["correction_documents"]) for entry in eligible_entries)

    invariant_failures: list[str] = []
    if unknown_sids:
        invariant_failures.append("evidence_contains_unknown_sessions")
    if invalid_evidence_reasons:
        invariant_failures.append("evidence_contains_invalid_entries")
    if expected_target_count is not None and len(eligible_entries) != int(expected_target_count):
        invariant_failures.append("target_count_mismatch")

    try:
        database_identity = store.get_db_identity()
    except Exception:
        database_identity = {"unavailable": True}

    return {
        "schema_version": SCHEMA_VERSION,
        "status": "invariant_failed" if invariant_failures else "dry_run",
        "mode": "read_only_dry_run",
        "strict_fail_closed": True,
        "compatibility": {
            "project_metadata_not_in_payload_hash": True,
            "ordinary_reingress_would_conflict_on_envelope_fingerprint": True,
            "unpinned_correction_requires_exact_cas_preimage": True,
            "pinned_correction_requires_immutable_successor_source_revision": True,
            "planner_reads_source_bodies": False,
            "evidence_backed_session_document_correction": True,
            "legacy_preimage_opt_in": bool(allow_legacy_preimage),
            "legacy_preimage_body_pinned_via_content_hash": True,
            "scope_classification_opt_in": bool(use_scope_classification),
        },
        "provider": provider,
        "database_identity_digest": _digest(database_identity),
        "counts": {
            "evidence_entries": len(entries),
            "eligible_target_sessions": classification_counts[CLASS_ELIGIBLE],
            "selected_target_sessions": len(eligible_entries),
            "selected_correction_documents": correction_total,
            "already_correct_sessions": classification_counts[CLASS_SINGLE_LABEL],
            "blocked_missing_session_document": classification_counts[CLASS_BLOCKED_MISSING_SESSION],
            "blocked_invalid_correction_preimage": classification_counts[CLASS_BLOCKED_INVALID_PREIMAGE],
            "requires_successor_source_revision": classification_counts[CLASS_REQUIRES_SUCCESSOR],
            "blocked_staged_source_revision_control_plane": classification_counts[CLASS_BLOCKED_STAGED_REVISION],
            "evidence_unknown_sessions": classification_counts["evidence_unknown_session"],
        },
        "invalid_preimage_reason_counts": dict(sorted(invalid_preimage_reasons.items())),
        "invariant_failures": invariant_failures,
        "expected_target_count": expected_target_count,
        "eligible_plan_digest": _digest(eligible_entries),
        "selected_plan_digest": _digest(eligible_entries),
        "target_sessions": eligible_entries,
        "selected_session_id_hashes": sorted(selected_sids),
    }

def public_report(report: Mapping[str, Any]) -> dict[str, Any]:
    """Strip hash-addressed session entries from operator-facing output."""

    public = {
        key: copy.deepcopy(value)
        for key, value in report.items()
        if key not in {"target_sessions", "selected_session_id_hashes"}
    }
    public["raw_session_or_document_ids_printed"] = False
    return public


def selected_plan_document(report: Mapping[str, Any]) -> dict[str, Any]:
    selected = set(str(value or "") for value in report.get("selected_session_id_hashes") or [])
    entries = [
        entry
        for entry in report.get("target_sessions") or []
        if str(entry.get("session_id_hash") or "") in selected
    ]
    return {
        "schema_version": PLAN_FILE_SCHEMA_VERSION,
        "mode": "dry_run_preimages_only",
        "patch_operation": PATCH_OPERATION,
        "strict_fail_closed": True,
        "selected_plan_digest": report.get("selected_plan_digest"),
        "database_identity_digest": report.get("database_identity_digest"),
        "target_sessions": entries,
    }


def write_selected_plan(report: Mapping[str, Any], path: Path) -> None:
    """Write hash-only preimages to a new private operator file."""

    if path.exists():
        raise ValueError("plan output path already exists")
    parent = path.parent
    if not parent.exists():
        raise ValueError("plan output parent does not exist")
    payload = _canonical_json(selected_plan_document(report)) + "\n"
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as handle:
        handle.write(payload)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog=COMMAND)
    parser.add_argument("--couchdb-url", default="")
    parser.add_argument("--couchdb-db", default="transcript_source")
    parser.add_argument("--couchdb-user", default="")
    parser.add_argument("--couchdb-password-env", default="COUCHDB_PASSWORD")
    parser.add_argument("--couchdb-timeout-seconds", type=float, default=120.0)
    parser.add_argument("--allowlist", default="")
    parser.add_argument("--expected-target-count", type=int, default=0)
    parser.add_argument("--plan-out", default="")
    return parser


def _build_store(args: argparse.Namespace) -> Any:
    from .couchdb_http_store import CouchDBHttpSourceStore, basic_auth_header

    base_url = str(args.couchdb_url or os.environ.get("COUCHDB_URL") or "").strip()
    if not base_url:
        raise ValueError("COUCHDB_URL is required")
    user = str(args.couchdb_user or os.environ.get("COUCHDB_USER") or "")
    password = str(os.environ.get(str(args.couchdb_password_env or "COUCHDB_PASSWORD")) or "")
    return CouchDBHttpSourceStore(
        base_url=base_url,
        db=str(args.couchdb_db or os.environ.get("COUCHDB_DB") or "transcript_source"),
        auth_header=basic_auth_header(user=user, password=password) if user else "",
        request_timeout_seconds=float(args.couchdb_timeout_seconds),
    )


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    try:
        allowlist = load_allowlist(Path(args.allowlist)) if args.allowlist else frozenset()
        expected = int(args.expected_target_count) if int(args.expected_target_count) > 0 else None
        report = build_hermes_project_remediation_plan(
            store=_build_store(args),
            profile_names=parse_profile_names(os.environ.get(HERMES_PROFILE_NAMES_ENV, "")),
            allowlist=allowlist,
            expected_target_count=expected,
        )
        if args.plan_out:
            if not allowlist:
                raise ValueError("plan output requires an explicit allowlist")
            if report["status"] != "dry_run":
                raise ValueError("plan output is disabled when invariant checks fail")
            write_selected_plan(report, Path(args.plan_out))
        output = public_report(report)
        output["plan_file_written"] = bool(args.plan_out)
        print(json.dumps(output, sort_keys=True))
        return 0 if report["status"] == "dry_run" else 1
    except Exception as exc:
        print(
            json.dumps(
                {
                    "schema_version": SCHEMA_VERSION,
                    "status": "failed",
                    "error_class": type(exc).__name__,
                    "raw_session_or_document_ids_printed": False,
                },
                sort_keys=True,
            ),
            file=sys.stderr,
        )
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
