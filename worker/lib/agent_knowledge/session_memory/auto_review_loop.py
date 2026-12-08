"""Fail-closed two-gate steward auto-review runner.

The runner is deliberately separate from the Discord/human review lane. It reads
pending steward candidates, applies a deterministic hard gate, asks an injected
verifier for a structured second opinion, and only then reuses the signed review
bundle commit path. The public report is aggregate-only; per-candidate internal
decisions are returned separately for tests and callers that already hold the
privileged service object.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Callable, Mapping, Sequence

from .brain_steward import BrainStewardService
from .memory_card import (
    REVIEW_LIFECYCLE_STATES,
    validate_memory_card_envelope,
    validate_observed_at,
    validate_status_expires_at,
)
from .memory_evaluation import classify_candidate_block_reason

AUTO_REVIEW_SCHEMA_VERSION = "steward_auto_review.v1"
DEFAULT_ALLOWED_CARD_TYPES = ("task", "status", "evidence", "drift")
DEFAULT_ALLOWED_GOVERNANCE_TIERS = ("low", "medium")
DEFAULT_CONFIDENCE_THRESHOLD = 0.85
DEFAULT_MAX_COMMITS = 5
MAX_AUTO_REVIEW_COMMITS = 20
VERIFIER_VERDICTS = {"approve", "reject", "escalate_human"}
_POLICY_OR_GUARDRAIL_TERMS = ("policy", "guardrail", "정책", "가드레일")
_AUTHORITY_CHANGE_RESOLUTION_ACTIONS = {"mark_superseded"}

Verifier = Callable[[Mapping[str, Any]], Mapping[str, Any]]


@dataclass(frozen=True)
class AutoReviewPolicy:
    """Bounded deterministic policy for the first hard gate."""

    allowed_card_types: tuple[str, ...] = DEFAULT_ALLOWED_CARD_TYPES
    allowed_governance_tiers: tuple[str, ...] = DEFAULT_ALLOWED_GOVERNANCE_TIERS
    confidence_threshold: float = DEFAULT_CONFIDENCE_THRESHOLD
    queue_limit: int = 100
    max_commits: int = DEFAULT_MAX_COMMITS
    policy_version: str = "auto-review-policy.v1"

    def __post_init__(self) -> None:
        if not self.allowed_card_types or any(not str(item).strip() for item in self.allowed_card_types):
            raise ValueError("auto review requires allowed card types")
        if not self.allowed_governance_tiers or any(
            item not in {"low", "medium", "high"} for item in self.allowed_governance_tiers
        ):
            raise ValueError("auto review governance tiers invalid")
        if not 0 <= float(self.confidence_threshold) <= 1:
            raise ValueError("auto review confidence threshold must be within 0..1")
        if not 1 <= int(self.queue_limit) <= 100:
            raise ValueError("auto review queue limit must be within 1..100")
        if not 0 <= int(self.max_commits) <= MAX_AUTO_REVIEW_COMMITS:
            raise ValueError("auto review max commits must be within 0..20")
        if not str(self.policy_version).strip():
            raise ValueError("auto review policy version is required")


def _digest(value: str) -> str:
    return "sha256:" + hashlib.sha256(str(value).encode("utf-8")).hexdigest()


def _parse_time(value: Any) -> datetime | None:
    if value in (None, ""):
        return None
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except (TypeError, ValueError):
        return None
    if parsed.tzinfo is None:
        return None
    return parsed


def _iter_hash_values(value: Any) -> list[str]:
    """Collect only explicitly named revision/hash fields from opaque locators."""

    hashes: list[str] = []
    if isinstance(value, Mapping):
        for key, child in value.items():
            key_text = str(key)
            if key_text in {"content_hash", "revision", "revision_hash", "source_revision"} and isinstance(child, str):
                hashes.append(child)
            else:
                hashes.extend(_iter_hash_values(child))
    elif isinstance(value, list):
        for child in value:
            hashes.extend(_iter_hash_values(child))
    return hashes


def _source_revision_matches(card: Mapping[str, Any]) -> bool:
    content_hash = str(card.get("content_hash") or "")
    if not content_hash:
        return False
    evidence_hashes = [str(item) for item in (card.get("evidence_hashes") or [])]
    if content_hash in evidence_hashes:
        return True
    refs = [*(card.get("source_refs") or []), *(card.get("evidence_refs") or [])]
    return any(content_hash in _iter_hash_values(ref) for ref in refs)


def _subject_key(card: Mapping[str, Any]) -> tuple[str, str, str, str]:
    return BrainStewardService._review_subject_key(card)


def _has_policy_or_guardrail_shape(card: Mapping[str, Any]) -> bool:
    # Preference cards are user-policy/guardrail-shaped by nature. Textual terms
    # are only an additional conservative tripwire; false positives escalate to a
    # human rather than causing an unsafe write.
    if str(card.get("card_type") or "") == "preference":
        return True
    text = (str(card.get("title") or "") + " " + str(card.get("summary") or "")).lower()
    return any(term in text for term in _POLICY_OR_GUARDRAIL_TERMS)


def _primary_source_identity(card: Mapping[str, Any]) -> tuple[str, str, str, str]:
    refs = card.get("source_refs") or []
    primary = refs[0] if refs and isinstance(refs[0], Mapping) else {}
    chunk_id = str(
        primary.get("source_id")
        or primary.get("knowledge_id")
        or primary.get("chunk_id")
        or primary.get("ref_id")
        or ""
    )
    return (
        chunk_id,
        str(card.get("project") or ""),
        str(card.get("provider") or ""),
        str(card.get("content_hash") or ""),
    )


def _pg_source_revision_checker(pg: Any) -> Callable[[Mapping[str, Any]], bool]:
    def check(card: Mapping[str, Any]) -> bool:
        chunk_id, project, provider, content_hash = _primary_source_identity(card)
        if not chunk_id or not content_hash:
            return False
        try:
            return pg.session_chunk_revision_state(
                chunk_id=chunk_id,
                project=project,
                provider=provider,
                content_hash=content_hash,
            ) == "match"
        except Exception:
            return False
    return check


def evaluate_gate1(
    card: Mapping[str, Any],
    *,
    review_cards: Sequence[Mapping[str, Any]],
    current_cards: Sequence[Mapping[str, Any]],
    policy: AutoReviewPolicy,
    now: datetime | None = None,
    source_revision_checker: Callable[[Mapping[str, Any]], bool] | None = None,
) -> dict[str, Any]:
    """Evaluate the deterministic hard gate for one pending candidate."""

    instant = now or datetime.now(timezone.utc)
    blockers: list[str] = []
    checks: dict[str, bool] = {}

    def add(condition: bool, reason: str, check: str) -> None:
        checks[check] = bool(condition)
        if not condition:
            blockers.append(reason)

    try:
        validate_memory_card_envelope(card)
        envelope_valid = True
    except ValueError:
        envelope_valid = False
    add(envelope_valid, "invalid_envelope", "envelope_valid")

    lifecycle_pending = str(card.get("lifecycle_state") or "") in REVIEW_LIFECYCLE_STATES
    add(lifecycle_pending, "member_not_pending", "pending_lifecycle")

    proposal_kind = str(card.get("steward_proposal_kind") or "candidate")
    authority_change = (
        proposal_kind in {"stale", "supersede"}
        or bool(card.get("supersedes"))
        or bool(card.get("steward_target_memory_id"))
    )
    add(not authority_change, "authority_change_excluded", "not_authority_change")

    card_type_allowed = str(card.get("card_type") or "") in set(policy.allowed_card_types)
    add(card_type_allowed, "card_type_not_allowlisted", "card_type_allowlisted")

    governance_allowed = str(card.get("governance_tier") or "") in set(policy.allowed_governance_tiers)
    add(governance_allowed, "governance_tier_not_allowlisted", "governance_tier_allowlisted")

    try:
        confidence = float(card.get("confidence") or 0.0)
    except (TypeError, ValueError):
        confidence = 0.0
    add(confidence >= float(policy.confidence_threshold), "low_confidence", "confidence_threshold")

    source_refs_present = bool(card.get("source_refs"))
    add(source_refs_present, "missing_source_refs", "source_refs_present")
    source_revision_matches = _source_revision_matches(card)
    if source_revision_matches and source_revision_checker is not None:
        source_revision_matches = bool(source_revision_checker(card))
    add(source_revision_matches, "source_revision_mismatch", "source_revision_matches")

    memory_id = str(card.get("memory_id") or "")
    content_hash = str(card.get("content_hash") or "")
    exact_duplicate = any(
        str(other.get("memory_id") or "") != memory_id
        and content_hash
        and str(other.get("content_hash") or "") == content_hash
        for other in [*review_cards, *current_cards]
    )
    add(not exact_duplicate, "exact_duplicate", "no_exact_duplicate")

    subject = _subject_key(card)
    current_conflict = any(
        str(other.get("memory_id") or "") != memory_id and _subject_key(other) == subject
        for other in current_cards
    )
    add(not current_conflict, "same_subject_already_current", "no_current_subject_conflict")
    queue_conflict = any(
        str(other.get("memory_id") or "") != memory_id and _subject_key(other) == subject
        for other in review_cards
    )
    add(not queue_conflict, "same_subject_in_review_queue", "no_queue_subject_conflict")

    temporal_valid = True
    if card.get("observed_at") not in (None, ""):
        try:
            validate_observed_at(card.get("observed_at"))
        except ValueError:
            temporal_valid = False
    active_until = card.get("active_until")
    if active_until not in (None, ""):
        parsed_active_until = _parse_time(active_until)
        if parsed_active_until is None or parsed_active_until <= instant:
            temporal_valid = False
    add(temporal_valid, "temporal_invalid", "temporal_valid")

    status_temporal_valid = True
    if str(card.get("card_type") or "") == "status":
        payload = card.get("typed_payload") if isinstance(card.get("typed_payload"), Mapping) else {}
        expires_at = payload.get("expires_at")
        if expires_at in (None, ""):
            status_temporal_valid = False
        else:
            try:
                validate_status_expires_at(expires_at)
                parsed_expiry = _parse_time(expires_at)
                if parsed_expiry is None or parsed_expiry <= instant:
                    status_temporal_valid = False
            except ValueError:
                status_temporal_valid = False
    add(status_temporal_valid, "status_expiry_not_valid_future", "status_expiry_valid_future")

    conflict_free = not card.get("conflicts") and str(card.get("currentness") or "") != "conflicted"
    add(conflict_free, "conflict", "conflict_free")

    payload = card.get("typed_payload") if isinstance(card.get("typed_payload"), Mapping) else {}
    high_drift = str(card.get("card_type") or "") == "drift" and payload.get("severity") == "high"
    add(not high_drift, "high_severity_drift", "not_high_severity_drift")
    resolution_change = str(card.get("card_type") or "") == "drift" and str(
        payload.get("resolution_action") or ""
    ) in _AUTHORITY_CHANGE_RESOLUTION_ACTIONS
    add(not resolution_change, "authority_change_excluded", "not_authority_resolution")

    policy_or_guardrail = _has_policy_or_guardrail_shape(card)
    add(not policy_or_guardrail, "policy_or_guardrail_change", "not_policy_or_guardrail")

    structural_reason = classify_candidate_block_reason(card)
    if structural_reason:
        blockers.append(structural_reason)
        checks["existing_structural_gate"] = False
    else:
        checks["existing_structural_gate"] = True

    unique_blockers = list(dict.fromkeys(blockers))
    return {
        "passed": not unique_blockers,
        "blockers": unique_blockers,
        "checks": checks,
        "policy_version": policy.policy_version,
    }


def validate_verifier_verdict(raw: Any) -> dict[str, str]:
    """Validate the structured second-gate verdict; callers fail closed on error."""

    if not isinstance(raw, Mapping):
        raise ValueError("verifier verdict must be an object")
    verdict = str(raw.get("verdict") or "")
    rationale = str(raw.get("rationale") or "")
    verifier_id = str(raw.get("verifier_id") or "")
    if verdict not in VERIFIER_VERDICTS:
        raise ValueError("verifier verdict invalid")
    if not rationale.strip() or len(rationale) > 2000:
        raise ValueError("verifier rationale invalid")
    if (not verifier_id.strip() or len(verifier_id) > 96 or verifier_id != verifier_id.strip()
            or any(char.isspace() for char in verifier_id)):
        raise ValueError("verifier identity invalid")
    return {"verdict": verdict, "rationale": rationale, "verifier_id": verifier_id}


def _verifier_input(card: Mapping[str, Any], bundle_item: Mapping[str, Any], gate1: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "schema_version": "steward_auto_review_verifier_input.v1",
        "candidate": {
            "memory_id": str(card.get("memory_id") or ""),
            "project": str(card.get("project") or ""),
            "brain_id": str(card.get("brain_id") or ""),
            "scope": str(card.get("scope") or ""),
            "card_type": str(card.get("card_type") or ""),
            "title": str(card.get("title") or ""),
            "summary": str(card.get("summary") or ""),
            "governance_tier": str(card.get("governance_tier") or ""),
            "confidence": card.get("confidence"),
            "review_context": dict(bundle_item.get("context") or {}),
        },
        "gate1": {
            "passed": bool(gate1.get("passed")),
            "checks": dict(gate1.get("checks") or {}),
            "policy_version": str(gate1.get("policy_version") or ""),
        },
    }


def _empty_report(*, project: str, dry_run: bool, policy: AutoReviewPolicy, kill_switch_blocked: bool) -> dict[str, Any]:
    return {
        "schema_version": AUTO_REVIEW_SCHEMA_VERSION,
        "project": project,
        "mode": "shadow" if dry_run else "apply",
        "status": "shadow" if dry_run else "apply",
        "examined_count": 0,
        "gate1_passed_count": 0,
        "verifier_approve_count": 0,
        "verifier_reject_count": 0,
        "verifier_escalate_human_count": 0,
        "verifier_error_count": 0,
        "gate1_escalate_human_count": 0,
        "gate_blocker_counts": {},
        "commit_cap": int(policy.max_commits),
        "deferred_by_cap_count": 0,
        "committed_count": 0,
        "commit_failed_count": 0,
        "write_performed": False,
        "kill_switch_blocked": bool(kill_switch_blocked),
        "public_output": "aggregate_only",
    }


def run_steward_auto_review(
    *,
    steward: BrainStewardService,
    project: str,
    brain_id: str = "",
    scope: str = "project",
    policy: AutoReviewPolicy | None = None,
    verifier: Verifier | None = None,
    dry_run: bool = True,
    kill_switch_blocked: bool = False,
    now: datetime | None = None,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Run the two-gate loop and return ``(public_report, internal_decisions)``.

    ``internal_decisions`` contains memory ids solely for in-process tests and the
    privileged caller. It must not be printed as the CLI/public report.
    """

    active_policy = policy or AutoReviewPolicy()
    if not str(project or "").strip():
        raise ValueError("auto review requires project")
    target_brain_id = brain_id or f"/project/{project}"
    instant = now or datetime.now(timezone.utc)
    report = _empty_report(project=project, dry_run=dry_run, policy=active_policy,
                           kill_switch_blocked=kill_switch_blocked)
    pg = steward._pg()
    review_cards = pg.list_steward_cards(project=project, review_only=True, limit=active_policy.queue_limit)
    current_cards = pg.list_steward_current_context(project=project)
    report["examined_count"] = len(review_cards)
    decisions: list[dict[str, Any]] = []
    commit_ready: list[dict[str, Any]] = []
    source_revision_checker = _pg_source_revision_checker(pg)

    for card in review_cards:
        memory_id = str(card.get("memory_id") or "")
        gate1 = evaluate_gate1(
            card,
            review_cards=review_cards,
            current_cards=current_cards,
            policy=active_policy,
            now=instant,
            source_revision_checker=source_revision_checker,
        )
        decision: dict[str, Any] = {
            "memory_id": memory_id,
            "memory_digest": _digest(memory_id),
            "gate1": gate1,
            "decision": "escalate_human",
            "reason": "gate1_blocked" if not gate1["passed"] else "verifier_unavailable",
        }
        if not gate1["passed"]:
            report["gate1_escalate_human_count"] += 1
            for blocker in gate1["blockers"]:
                counts = report["gate_blocker_counts"]
                counts[blocker] = counts.get(blocker, 0) + 1
            decisions.append(decision)
            continue

        report["gate1_passed_count"] += 1
        try:
            card_brain_id = str(card.get("brain_id") or target_brain_id)
            card_scope = str(card.get("scope") or scope)
            bundle = steward.review_bundle_read(project=project, brain_id=card_brain_id,
                                                scope=card_scope, member_ids=[memory_id])
            bundle_items = bundle.get("items") if isinstance(bundle, Mapping) else []
            bundle_item = bundle_items[0] if bundle_items else {}
            bundle_blockers = list(bundle_item.get("blockers") or [])
        except Exception:
            bundle = None
            bundle_item = {}
            bundle_blockers = ["bundle_unavailable"]
        if bundle_blockers:
            decision["reason"] = "bundle_blocked"
            decision["bundle_blockers"] = bundle_blockers
            report["verifier_escalate_human_count"] += 1
            decisions.append(decision)
            continue
        if verifier is None:
            report["verifier_error_count"] += 1
            report["verifier_escalate_human_count"] += 1
            decisions.append(decision)
            continue

        try:
            verdict = validate_verifier_verdict(verifier(_verifier_input(card, bundle_item, gate1)))
        except Exception:
            decision["reason"] = "verifier_error"
            report["verifier_error_count"] += 1
            report["verifier_escalate_human_count"] += 1
            decisions.append(decision)
            continue

        decision["verifier"] = verdict
        if verdict["verdict"] == "escalate_human":
            decision["reason"] = "verifier_escalated"
            report["verifier_escalate_human_count"] += 1
            decisions.append(decision)
            continue
        decision["decision"] = verdict["verdict"]
        decision["reason"] = "two_gates_passed"
        decision["bundle"] = bundle
        if verdict["verdict"] == "approve":
            report["verifier_approve_count"] += 1
        else:
            report["verifier_reject_count"] += 1
        commit_ready.append(decision)
        decisions.append(decision)

    if kill_switch_blocked:
        report["status"] = "blocked_kill_switch"
        report["deferred_by_cap_count"] = 0
        return report, decisions

    commits_attempted = 0
    for decision in commit_ready:
        if commits_attempted >= int(active_policy.max_commits):
            report["deferred_by_cap_count"] += 1
            decision["decision"] = "deferred_by_cap"
            continue
        commits_attempted += 1
        if dry_run:
            decision["decision"] = "would_" + str(decision["decision"])
            continue
        verdict = decision["verifier"]
        gate1 = decision["gate1"]
        bundle = decision["bundle"]
        memory_id = decision["memory_id"]
        gate_results = {
            "gate1": {"passed": True, "checks": dict(gate1.get("checks") or {})},
            "bundle": {"blocker_count": 0},
            "verifier": {"verdict": verdict["verdict"], "verifier_id": verdict["verifier_id"]},
            "policy_version": active_policy.policy_version,
        }
        try:
            commit = steward.review_bundle_commit(
                project=project,
                brain_id=str(bundle.get("brain_id") or target_brain_id),
                scope=str(bundle.get("scope") or scope),
                member_ids=[memory_id],
                snapshot_token=str(bundle.get("snapshot_token") or ""),
                action=verdict["verdict"],
                actor="agent:" + verdict["verifier_id"],
                decision_id="auto-review:" + memory_id,
                reason=verdict["rationale"],
                reviewer=verdict["verifier_id"],
                decision_rationale=verdict["rationale"],
                gate_results=gate_results,
            )
        except Exception as exc:
            decision["decision"] = "commit_failed"
            decision["commit_error_class"] = type(exc).__name__ or "Exception"
            report["commit_failed_count"] += 1
            report["status"] = "commit_failed"
            continue
        if commit.get("canonical_write_performed") is True:
            decision["decision"] = "committed_" + verdict["verdict"]
            report["committed_count"] += 1
            report["write_performed"] = True
        else:
            decision["decision"] = "commit_not_performed"
            report["commit_failed_count"] += 1
            report["status"] = "commit_failed"

    if report["commit_failed_count"] == 0 and report["status"] not in {"blocked_kill_switch"}:
        report["status"] = "shadow" if dry_run else "apply"
    report["gate_blocker_counts"] = dict(sorted(report["gate_blocker_counts"].items()))
    return report, decisions
