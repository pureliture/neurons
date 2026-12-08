from __future__ import annotations

import hashlib
import json
from copy import deepcopy
from datetime import datetime, timezone

import pytest

from agent_knowledge.session_memory.auto_review_loop import (
    AutoReviewPolicy,
    evaluate_gate1,
    run_steward_auto_review,
)
from agent_knowledge.session_memory.brain_steward import BrainStewardService
from agent_knowledge.session_memory.memory_miner import build_memory_card_candidate_from_source_span


PROJECT = "neurons"
NOW = datetime(2026, 12, 8, tzinfo=timezone.utc)


class NoCardLedger:
    read_only = False


def _hash(value: str) -> str:
    return "sha256:" + hashlib.sha256(value.encode()).hexdigest()


def _payload(card_type: str, content_hash: str) -> dict:
    if card_type == "task":
        return {
            "task_state": "active",
            "next_action": "verify the bounded runner",
            "blocker": "",
            "owner_hint": "hermes",
            "status": "active",
        }
    if card_type == "status":
        return {
            "status_value": "in_progress",
            "observed_at": "2026-12-08T00:00:00+00:00",
            "expires_at": "2099-01-01T00:00:00+00:00",
            "current_authority": "",
        }
    if card_type == "evidence":
        return {
            "evidence_kind": "commit",
            "result_status": "pass",
            "hash_refs": [content_hash],
            "count_refs": [],
        }
    if card_type == "drift":
        return {
            "subject": "runner state",
            "expected_state": "bounded",
            "observed_state": "bounded",
            "drift_kind": "none",
            "severity": "low",
            "authority_lane": "implementation",
            "source_precedence_rank": 1,
            "resolution_action": "needs_review",
            "suggested_action": "review the drift manually",
            "basis_refs": [{"source_id": "basis"}],
        }
    if card_type == "decision":
        return {
            "decision": "keep the bounded runner",
            "rationale": "fail closed",
            "alternatives": [],
            "consequence": "human review remains available",
            "authority_ref": "design",
        }
    return {
        "preference": "prefer safe rollout",
        "explicitness": "explicit",
        "repeated_count": 1,
        "confirmation_status": "confirmed",
        "applies_to": "runtime",
    }


def _card(
    memory_id: str,
    title: str,
    *,
    card_type: str = "task",
    tag: str | None = None,
    confidence: float = 0.92,
    governance_tier: str = "low",
) -> dict:
    content_hash = _hash(tag or memory_id)
    typed_payload = _payload(card_type, content_hash)
    card = build_memory_card_candidate_from_source_span(
        {
            "card_type": card_type,
            "project": PROJECT,
            "provider": "hermes",
            "scope": "project",
            "title": title,
            "redacted_summary": f"{title} summary",
            "typed_payload": typed_payload,
            "content_hash": content_hash,
            "source_ref": {"source_id": "source-locator", "content_hash": content_hash},
            "span_ref": {"span_id": "span-locator"},
            "confidence": confidence,
            "confidence_basis": "unit test evidence",
            "governance_tier": governance_tier,
        },
        refresh_watermark="test-watermark",
    )
    card["memory_id"] = memory_id
    card["authorization_status"] = "disabled"
    card["steward_proposal_kind"] = "candidate"
    return card


def _row(card: dict) -> dict:
    sql = {
        key: deepcopy(card[key])
        for key in (
            "memory_id",
            "project",
            "card_type",
            "title",
            "summary",
            "typed_payload",
            "content_hash",
            "lifecycle_state",
            "authorization_status",
            "currentness",
        )
    }
    sql.update(valid_from="2026-12-08T00:00:00+00:00", valid_to=None)
    return {"card": deepcopy(card), "sql": sql}


class AutoReviewStore:
    def __init__(self, cards: list[dict], current: list[dict] | None = None, *, source_state: str = "match"):
        self.cards = {card["memory_id"]: deepcopy(card) for card in cards}
        self.current = deepcopy(current or [])
        self.source_state = source_state
        self.decision_writes: list[dict] = []
        self.bundle_results: list[dict] = []

    def session_chunk_revision_state(self, *, chunk_id, project, provider, content_hash):
        return self.source_state

    def list_steward_cards(self, *, project: str = "", review_only: bool = False,
                           accepted_only: bool = False, current_only: bool = False, limit: int = 20) -> list[dict]:
        rows = list(self.cards.values())
        if project:
            rows = [card for card in rows if card.get("project") == project]
        if review_only:
            rows = [card for card in rows if card.get("lifecycle_state") in {"candidate", "needs_review", "suggested_accept"}]
        return deepcopy(rows[:limit])

    def list_steward_current_context(self, project: str = "") -> list[dict]:
        rows = self.current
        if project:
            rows = [card for card in rows if card.get("project") == project]
        return deepcopy(rows)

    def read_steward_bundle_state(self, *, project, brain_id, scope, member_ids):
        members = [_row(self.cards[memory_id]) for memory_id in member_ids]
        current = [_row(card) for card in self.current if card.get("project") == project]
        return {"members": members, "current": current}

    def steward_bundle_decision(self, *, decide, **kwargs):
        result = decide(self)
        self.bundle_results.append(result)
        return result

    def steward_decision(self, *, decision_id, memory_id, content_hash, action, actor, transform):
        current = deepcopy(self.cards[memory_id])
        changed, target = transform(current, None)
        self.cards[memory_id] = deepcopy(changed)
        write = {
            "decision_id": decision_id,
            "memory_id": memory_id,
            "content_hash": content_hash,
            "action": action,
            "actor": actor,
        }
        self.decision_writes.append(write)
        return {"card": deepcopy(changed), "target": target}


def _service(store: AutoReviewStore) -> BrainStewardService:
    return BrainStewardService(NoCardLedger(), pgvector_store=store, allow_restricted=True)


def _verifier(verdict: str = "approve"):
    def verify(_payload):
        return {"verdict": verdict, "rationale": f"{verdict} rationale", "verifier_id": "unit-verifier"}
    return verify


def _run(store: AutoReviewStore, *, verifier=None, dry_run=True, kill=False, max_commits=5):
    policy = AutoReviewPolicy(max_commits=max_commits)
    return run_steward_auto_review(
        steward=_service(store),
        project=PROJECT,
        policy=policy,
        verifier=verifier,
        dry_run=dry_run,
        kill_switch_blocked=kill,
        now=NOW,
    )


def test_shadow_dry_run_never_commits_and_public_report_is_aggregate_only():
    card = _card("mem-auto-1", " bounded runner ")
    store = AutoReviewStore([card])

    report, decisions = _run(store, verifier=_verifier(), dry_run=True)

    assert report["status"] == "shadow"
    assert report["examined_count"] == 1
    assert report["gate1_passed_count"] == 1
    assert report["verifier_approve_count"] == 1
    assert report["committed_count"] == 0
    assert report["write_performed"] is False
    assert decisions[0]["decision"] == "would_approve"
    assert store.decision_writes == []
    serialized = json.dumps(report)
    assert "mem-auto-1" not in serialized
    assert "source-locator" not in serialized


def test_apply_commits_through_bundle_and_records_reviewer_rationale_and_gates():
    card = _card("mem-auto-1", "bounded runner")
    store = AutoReviewStore([card])

    report, decisions = _run(store, verifier=_verifier(), dry_run=False)

    assert report["status"] == "apply"
    assert report["committed_count"] == 1
    assert report["write_performed"] is True
    assert decisions[0]["decision"] == "committed_approve"
    assert len(store.decision_writes) == 1
    write = store.decision_writes[0]
    assert write["action"] == "approve"
    assert write["actor"] == "agent:unit-verifier"
    assert store.cards["mem-auto-1"]["lifecycle_state"] == "human_accepted"
    bundle_result = store.bundle_results[0]
    assert bundle_result["reviewer"] == "unit-verifier"
    assert bundle_result["decision_rationale"] == "approve rationale"
    assert bundle_result["gate_results"]["gate1"]["passed"] is True
    assert bundle_result["gate_results"]["verifier"]["verdict"] == "approve"


def test_verifier_reject_can_commit_reject_with_reason():
    card = _card("mem-auto-1", "bounded runner")
    store = AutoReviewStore([card])

    report, decisions = _run(store, verifier=_verifier("reject"), dry_run=False)

    assert report["committed_count"] == 1
    assert decisions[0]["decision"] == "committed_reject"
    assert store.decision_writes[0]["action"] == "reject"
    assert store.cards["mem-auto-1"]["lifecycle_state"] == "human_rejected"


def test_shadow_mode_simulates_commit_cap_like_apply():
    first = _card("mem-auto-1", "first runner", tag="first")
    second = _card("mem-auto-2", "second runner", tag="second")
    store = AutoReviewStore([first, second])

    report, decisions = _run(store, verifier=_verifier(), dry_run=True, max_commits=1)

    assert report["committed_count"] == 0
    assert report["write_performed"] is False
    assert report["deferred_by_cap_count"] == 1
    assert sorted(decision["decision"] for decision in decisions) == ["deferred_by_cap", "would_approve"]
    assert store.decision_writes == []


def test_kill_switch_blocks_all_commits_even_after_both_gates_pass():
    card = _card("mem-auto-1", "bounded runner")
    store = AutoReviewStore([card])

    report, _decisions = _run(store, verifier=_verifier(), dry_run=False, kill=True)

    assert report["status"] == "blocked_kill_switch"
    assert report["kill_switch_blocked"] is True
    assert report["committed_count"] == 0
    assert store.decision_writes == []


def test_max_commits_cap_defers_additional_verified_candidates():
    first = _card("mem-auto-1", "first runner", tag="first")
    second = _card("mem-auto-2", "second runner", tag="second")
    store = AutoReviewStore([first, second])

    report, decisions = _run(store, verifier=_verifier(), dry_run=False, max_commits=1)

    assert report["committed_count"] == 1
    assert report["deferred_by_cap_count"] == 1
    assert len(store.decision_writes) == 1
    assert sorted(decision["decision"] for decision in decisions) == ["committed_approve", "deferred_by_cap"]


@pytest.mark.parametrize("verifier", [None, lambda _payload: (_ for _ in ()).throw(RuntimeError("boom"))])
def test_missing_or_error_verifier_fails_closed_to_human_escalation(verifier):
    card = _card("mem-auto-1", "bounded runner")
    store = AutoReviewStore([card])

    report, decisions = _run(store, verifier=verifier, dry_run=False)

    assert report["committed_count"] == 0
    assert report["verifier_error_count"] == 1
    assert report["verifier_escalate_human_count"] == 1
    assert decisions[0]["decision"] == "escalate_human"
    assert store.decision_writes == []


def test_malformed_verifier_output_fails_closed():
    card = _card("mem-auto-1", "bounded runner")
    store = AutoReviewStore([card])

    report, decisions = _run(
        store,
        verifier=lambda _payload: {"verdict": "approve", "rationale": "", "verifier_id": "unit-verifier"},
        dry_run=False,
    )

    assert report["committed_count"] == 0
    assert decisions[0]["decision"] == "escalate_human"
    assert store.decision_writes == []


@pytest.mark.parametrize("source_state", ["missing", "mismatch"])
def test_missing_or_mismatched_authoritative_source_revision_escalates(source_state):
    card = _card("mem-auto-1", "bounded runner")
    store = AutoReviewStore([card], source_state=source_state)

    report, decisions = _run(store, verifier=_verifier(), dry_run=False)

    assert "source_revision_mismatch" in decisions[0]["gate1"]["blockers"]
    assert decisions[0]["decision"] == "escalate_human"
    assert report["committed_count"] == 0
    assert store.decision_writes == []


@pytest.mark.parametrize(
    ("card_type", "mutate", "expected"),
    [
        ("task", lambda card: card.update(governance_tier="high"), "governance_tier_not_allowlisted"),
        ("task", lambda card: card.update(conflicts=[{"memory_id": "other"}]), "conflict"),
        ("status", lambda card: card["typed_payload"].update(expires_at="not-a-time"), "status_expiry_not_valid_future"),
        ("drift", lambda card: card["typed_payload"].update(severity="high"), "high_severity_drift"),
    ],
)
def test_required_high_risk_inputs_escalate_human_without_writes(card_type, mutate, expected):
    card = _card("mem-auto-1", "bounded runner", card_type=card_type)
    mutate(card)
    store = AutoReviewStore([card])

    report, decisions = _run(store, verifier=_verifier(), dry_run=False)

    assert expected in decisions[0]["gate1"]["blockers"]
    assert decisions[0]["decision"] == "escalate_human"
    assert report["gate1_escalate_human_count"] == 1
    assert report["committed_count"] == 0
    assert store.decision_writes == []


def _gate(card: dict, *, review_cards=None, current_cards=None) -> dict:
    return evaluate_gate1(
        card,
        review_cards=review_cards if review_cards is not None else [card],
        current_cards=current_cards or [],
        policy=AutoReviewPolicy(),
        now=NOW,
    )


@pytest.mark.parametrize(
    ("mutate", "expected"),
    [
        (lambda card: card.pop("title"), "invalid_envelope"),
        (lambda card: card.update(lifecycle_state="human_accepted"), "member_not_pending"),
        (lambda card: card.update(steward_proposal_kind="stale"), "authority_change_excluded"),
        (lambda card: card.update(steward_proposal_kind="supersede"), "authority_change_excluded"),
        (lambda card: card.update(supersedes=["mem-old"]), "authority_change_excluded"),
        (lambda card: card.update(steward_target_memory_id="mem-old"), "authority_change_excluded"),
        (lambda card: card.update(card_type="decision"), "card_type_not_allowlisted"),
        (lambda card: card.update(governance_tier="high"), "governance_tier_not_allowlisted"),
        (lambda card: card.update(confidence=0.2), "low_confidence"),
        (lambda card: card.update(source_refs=[]), "missing_source_refs"),
        (lambda card: card.update(source_refs=[{"source_id": "source-locator"}], evidence_hashes=[], evidence_refs=[]), "source_revision_mismatch"),
        (lambda card: card.update(observed_at="not-a-time"), "temporal_invalid"),
        (lambda card: card.update(active_until="2020-01-01T00:00:00+00:00"), "temporal_invalid"),
        (lambda card: card.update(currentness="conflicted"), "conflict"),
        (lambda card: card.update(conflicts=[{"memory_id": "other"}]), "conflict"),
        (lambda card: card.update(title="Policy guardrail change"), "policy_or_guardrail_change"),
    ],
)
def test_gate1_blocks_each_required_deterministic_condition(mutate, expected):
    card = _card("mem-auto-1", "bounded runner")
    mutate(card)

    result = _gate(card)

    assert result["passed"] is False
    assert expected in result["blockers"]


def test_gate1_blocks_status_missing_malformed_and_expired_expiry():
    for value in ("", "not-a-time", "2020-01-01T00:00:00+00:00"):
        card = _card("mem-auto-1", "status runner", card_type="status")
        card["typed_payload"]["expires_at"] = value

        result = _gate(card)

        assert result["passed"] is False
        assert "status_expiry_not_valid_future" in result["blockers"]


def test_gate1_blocks_exact_duplicate_and_competing_subjects():
    card = _card("mem-auto-1", "unique runner", tag="same-content")
    exact = _card("mem-auto-2", "different title", tag="same-content")
    same_subject = _card("mem-auto-3", "unique runner", tag="other-content")
    current = _card("mem-current", "unique runner", tag="current-content")

    exact_result = _gate(card, review_cards=[card, exact])
    queue_result = _gate(card, review_cards=[card, same_subject])
    current_result = _gate(card, review_cards=[card], current_cards=[current])

    assert "exact_duplicate" in exact_result["blockers"]
    assert "same_subject_in_review_queue" in queue_result["blockers"]
    assert "same_subject_already_current" in current_result["blockers"]


def test_gate1_blocks_high_drift_and_authority_resolution():
    card = _card("mem-auto-1", "drift runner", card_type="drift")
    card["typed_payload"]["severity"] = "high"
    resolution = _card("mem-auto-2", "drift replacement", card_type="drift", tag="resolution")
    resolution["typed_payload"]["resolution_action"] = "mark_superseded"

    high_result = _gate(card)
    resolution_result = _gate(resolution)

    assert "high_severity_drift" in high_result["blockers"]
    assert "authority_change_excluded" in resolution_result["blockers"]


def test_gate1_blocks_preference_as_policy_or_guardrail_shape_even_if_type_allowlisted():
    card = _card("mem-auto-1", "preference runner", card_type="preference")
    policy = AutoReviewPolicy(allowed_card_types=("preference",))

    result = evaluate_gate1(card, review_cards=[card], current_cards=[], policy=policy, now=NOW)

    assert result["passed"] is False
    assert "policy_or_guardrail_change" in result["blockers"]


def test_valid_task_passes_gate1():
    card = _card("mem-auto-1", "bounded runner")

    result = _gate(card)

    assert result["passed"] is True
    assert result["blockers"] == []
