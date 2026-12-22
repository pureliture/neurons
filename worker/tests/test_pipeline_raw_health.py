"""Synthetic contract tests for the optional raw-pipeline health lane."""

from __future__ import annotations

import importlib.util
import json
import os
import stat
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

import pytest

WORKER = Path(__file__).resolve().parents[1]
DEPLOY = WORKER / "deploy" / "pipeline-freshness"
NOW = 1_900_000_000


def _load(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


raw_health = _load("pipeline_raw_health_impl", DEPLOY / "raw_health.py")
check = _load("pipeline_freshness_check_raw_integration", DEPLOY / "check.py")


def aggregate(now: int, *, count=0, oldest_at=None, last_at=None, observed_at=None, status="ok"):
    observed = now if observed_at is None else observed_at
    if status != "ok":
        return {"status": status, "observed_at": observed}
    return {
        "status": "ok",
        "observed_at": observed,
        "count": count,
        "oldest_at": oldest_at,
        "last_at": last_at,
    }


def spool(now: int, *, count=0, oldest_at=None, observed_at=None, status="ok"):
    observed = now if observed_at is None else observed_at
    if status != "ok":
        return {"status": status, "observed_at": observed}
    return {"status": "ok", "observed_at": observed, "count": count, "oldest_at": oldest_at}


def runtime(now: int, status="ready", *, observed_at=None):
    return {"status": status, "observed_at": now if observed_at is None else observed_at}


def empty_stage(now: int, *, last_at=None):
    return aggregate(now, count=0, oldest_at=None, last_at=last_at)


def mature_stage(now: int):
    return aggregate(now, count=1, oldest_at=now - 80 * 60, last_at=now - 75 * 60)


def recent_stage(now: int):
    return aggregate(now, count=1, oldest_at=now - 10 * 60, last_at=now - 9 * 60)


def old_ack(now: int):
    return empty_stage(now, last_at=now - raw_health.WINDOW_SECONDS - 60)


def observation(now: int, **overrides):
    payload = {
        "schema_version": "neurons_raw_health_observation.v1",
        "observed_at": now,
        "source_input": empty_stage(now),
        "spool": spool(now),
        "mac_runtime": runtime(now),
        "capture": empty_stage(now),
        "ingress": empty_stage(now),
        "object_store": empty_stage(now),
        "raw_ledger": empty_stage(now),
        "raw_ack": old_ack(now),
    }
    for key, value in overrides.items():
        if value is Ellipsis:
            payload.pop(key, None)
        else:
            payload[key] = value
    return payload


def stalled_mac_observation(now: int, status="entrypoint_missing", *, candidate=None):
    payload = observation(
        now,
        source_input=mature_stage(now),
        mac_runtime=runtime(now, status),
        object_store=None,
        raw_ledger=None,
    )
    payload["Ready"] = True
    payload["operator_note"] = "synthetic free text that must never be echoed"
    if candidate is not None:
        payload["candidate"] = candidate
    return payload


def fresh_candidate(now: int):
    return {
        "observed_at": now - 60,
        "inactive": True,
        "entrypoints_ok": True,
        "dry_run_ok": True,
    }


def completed_intervention(stage: str, completed_at: int, observed_at: int):
    return {
        stage: {
            "status": "completed",
            "completed_at": completed_at,
            "observed_at": observed_at,
        }
    }


def write_snapshot(path: Path, payload) -> Path:
    path.write_text(json.dumps(payload, sort_keys=True), encoding="utf-8")
    return path


def run_payload(tmp_path: Path, payload, now=NOW, name="snapshot.json"):
    snapshot = write_snapshot(tmp_path / name, payload)
    state_dir = tmp_path / "state"
    state_dir.mkdir(exist_ok=True)
    return raw_health.run(snapshot, state_dir, now), state_dir


def read_state(state_dir: Path):
    return json.loads((state_dir / "raw-health.json").read_text(encoding="utf-8"))


def expected_state(
    *,
    faults=None,
    candidate_planned=False,
    interventions=None,
    last_observed_at=None,
    last_fault_at=None,
):
    fault_map = faults or {}
    return {
        "faults": fault_map,
        "candidate_planned": candidate_planned,
        "interventions": interventions or {},
        "last_observed_at": last_observed_at,
        "last_fault_at": dict(fault_map) if last_fault_at is None else last_fault_at,
    }


@pytest.mark.parametrize("failure", ["entrypoint_missing", "exit_127"])
def test_mac_runtime_failure_is_first_stall_and_extras_are_ignored(tmp_path, failure):
    report, state_dir = run_payload(tmp_path, stalled_mac_observation(NOW, failure))

    assert report["status"] == "stalled"
    assert report["stage"] == "mac_runtime"
    assert report["reason"] == failure
    assert report["localization"] == "direct_runtime"
    assert report["events"] == ["incident_opened"]
    assert report["incident_open"] is True
    assert report["stages"]["object_store"]["state"] == "unknown"
    assert report["stages"]["raw_ledger"]["state"] == "unknown"
    assert read_state(state_dir) == expected_state(
        faults={"mac_runtime": NOW}, last_observed_at=NOW
    )
    encoded = json.dumps(report, sort_keys=True)
    assert "synthetic free text" not in encoded
    assert "Ready" not in encoded


@pytest.mark.parametrize("failure", ["entrypoint_missing", "exit_127"])
def test_integrated_derived_healthy_raw_mac_stall_exits_one(tmp_path, monkeypatch, capsys, failure):
    monkeypatch.syspath_prepend(str(DEPLOY))
    snapshot = write_snapshot(tmp_path / "snapshot.json", stalled_mac_observation(NOW, failure))
    state_dir = tmp_path / "state"
    state_dir.mkdir()
    monkeypatch.setenv("PIPELINE_RAW_HEALTH_SNAPSHOT", str(snapshot))
    monkeypatch.setenv("PIPELINE_RAW_HEALTH_STATE_DIR", str(state_dir))
    monkeypatch.setattr(check, "collect_k8s", lambda now: {})
    monkeypatch.setattr(
        check,
        "_db_snapshot",
        lambda: (0, 0, 0, 0, 0, 0, 0, 0, 0),
    )
    monkeypatch.setattr(check, "_now", lambda: datetime.fromtimestamp(NOW, timezone.utc))
    monkeypatch.setattr(check, "PROBE_MODE", "full")

    assert check.main() == 1
    payload = json.loads(capsys.readouterr().out)
    assert payload["status"] == "stalled"
    assert payload["derived_freshness_status"] == "healthy"
    assert payload["chunk_age_minutes"] == 0
    assert payload["raw_health"]["status"] == "stalled"
    assert payload["raw_health"]["stage"] == "mac_runtime"
    assert payload["raw_health"]["reason"] == failure
    assert payload["raw_health"]["stages"]["object_store"]["state"] == "unknown"


def test_zero_input_with_old_ack_and_ready_mac_is_idle():
    report = raw_health.assess(observation(NOW), NOW)
    assert report["status"] == "idle"
    assert report["reason"] == "no_observed_input_or_spool"


@pytest.mark.parametrize(
    "key,value,reason",
    [
        ("raw_ack", aggregate(NOW, status="permission_denied"), "permission_denied"),
        ("raw_ack", None, "not_observed"),
        ("raw_ack", empty_stage(NOW, last_at=NOW - raw_health.WINDOW_SECONDS - 60) | {"observed_at": NOW - 1300}, "stale_observation"),
        ("source_input", aggregate(NOW, status="unavailable"), "unavailable"),
        ("source_input", None, "not_observed"),
    ],
)
def test_denied_missing_or_stale_ack_or_source_is_unknown_not_idle(key, value, reason):
    report = raw_health.assess(observation(NOW, **{key: value}), NOW)
    assert report["status"] == "unknown"
    assert report["reason"] == reason


def test_recent_input_within_grace_is_waiting_not_progress_or_failure():
    report = raw_health.assess(observation(NOW, source_input=recent_stage(NOW)), NOW)
    assert report["status"] == "waiting"
    assert report["reason"] == "input_within_grace"


def test_mature_input_distinguishes_readable_old_completion_from_unobservable_ack():
    stalled = raw_health.assess(_chain_observation(NOW, "raw_ack"), NOW)
    assert stalled["status"] == "stalled"
    assert stalled["stage"] == "raw_ack"
    assert stalled["reason"] == "input_without_raw_ack"

    stale_ack = empty_stage(NOW, last_at=NOW - raw_health.WINDOW_SECONDS - 60) | {"observed_at": NOW - 1300}
    unknown_payload = _chain_observation(NOW, "raw_ack")
    unknown_payload["raw_ack"] = stale_ack
    unknown = raw_health.assess(unknown_payload, NOW)
    assert unknown["status"] == "unknown"
    assert unknown["reason"] == "stale_observation"

    missing_payload = _chain_observation(NOW, "raw_ack")
    missing_payload["raw_ack"] = None
    missing = raw_health.assess(missing_payload, NOW)
    assert missing["status"] == "unknown"
    assert missing["reason"] == "not_observed"


def test_completed_input_then_idle_does_not_open_or_hold_incident(tmp_path):
    input_at = NOW - 80 * 60
    ack_at = input_at + 5 * 60
    completed = observation(
        NOW,
        source_input=aggregate(NOW, count=1, oldest_at=input_at, last_at=input_at),
        raw_ack=aggregate(NOW, count=1, oldest_at=ack_at, last_at=ack_at),
    )
    first, state_dir = run_payload(tmp_path, completed)
    assert first["status"] == "unknown"
    assert first["reason"] == "input_completion_unproven"
    assert first["events"] == []
    assert first["incident_open"] is False
    assert read_state(state_dir)["faults"] == {}

    later = input_at + raw_health.WINDOW_SECONDS + 600
    idle_after_window = observation(
        later,
        source_input=empty_stage(later, last_at=input_at),
        raw_ack=empty_stage(later, last_at=ack_at),
    )
    second = raw_health.run(
        write_snapshot(tmp_path / "idle-after-window.json", idle_after_window),
        state_dir,
        later,
    )
    assert second["status"] == "idle"
    assert second["reason"] == "no_observed_input_or_spool"
    assert second["events"] == []
    assert second["incident_open"] is False
    assert read_state(state_dir)["faults"] == {}


def test_ack_at_latest_input_timestamp_does_not_prove_completion():
    input_at = NOW - 80 * 60
    report = raw_health.assess(
        observation(
            NOW,
            source_input=aggregate(NOW, count=1, oldest_at=input_at, last_at=input_at),
            raw_ack=aggregate(NOW, count=1, oldest_at=input_at, last_at=input_at),
        ),
        NOW,
    )

    assert report["status"] == "unknown"
    assert report["reason"] == "input_completion_unproven"


def test_mixed_input_cohort_is_unknown_without_mature_pending_spool():
    oldest_input_at = NOW - 80 * 60
    newest_input_at = NOW - 10 * 60
    ack_at = oldest_input_at + 5 * 60
    mixed = observation(
        NOW,
        source_input=aggregate(
            NOW,
            count=2,
            oldest_at=oldest_input_at,
            last_at=newest_input_at,
        ),
        raw_ack=aggregate(NOW, count=1, oldest_at=ack_at, last_at=ack_at),
    )
    report = raw_health.assess(mixed, NOW)
    assert report["status"] == "unknown"
    assert report["reason"] == "input_completion_unproven"

    mature_spool = observation(
        NOW,
        source_input=aggregate(
            NOW,
            count=2,
            oldest_at=oldest_input_at,
            last_at=newest_input_at,
        ),
        spool=spool(NOW, count=1, oldest_at=oldest_input_at),
        raw_ack=aggregate(NOW, count=1, oldest_at=ack_at, last_at=ack_at),
    )
    stalled = raw_health.assess(mature_spool, NOW)
    assert stalled["status"] == "stalled"
    assert stalled["reason"] == "input_without_raw_ack"


def test_mixed_input_cohort_stalls_when_oldest_input_is_unacknowledged():
    oldest_input_at = NOW - 80 * 60
    newest_input_at = NOW - 10 * 60
    mixed_source = aggregate(
        NOW,
        count=2,
        oldest_at=oldest_input_at,
        last_at=newest_input_at,
    )
    for raw_ack_metric in (
        aggregate(NOW, count=0, oldest_at=None, last_at=None),
        aggregate(
            NOW,
            count=1,
            oldest_at=oldest_input_at - 60,
            last_at=oldest_input_at - 60,
        ),
    ):
        report = raw_health.assess(
            observation(NOW, source_input=mixed_source, raw_ack=raw_ack_metric),
            NOW,
        )
        assert report["status"] == "stalled"
        assert report["reason"] == "input_without_raw_ack"

    boundary_ack = aggregate(
        NOW,
        count=1,
        oldest_at=oldest_input_at,
        last_at=oldest_input_at,
    )
    boundary = raw_health.assess(
        observation(NOW, source_input=mixed_source, raw_ack=boundary_ack),
        NOW,
    )
    assert boundary["status"] == "unknown"
    assert boundary["reason"] == "input_completion_unproven"


def _chain_observation(now: int, zero_stage: str, *, upstream_denied=None, nonempty_spool=False):
    values = {
        "source_input": mature_stage(now),
        "spool": spool(now, count=1, oldest_at=now - 80 * 60) if nonempty_spool else spool(now),
        "capture": mature_stage(now),
        "ingress": mature_stage(now),
        "object_store": mature_stage(now),
        "raw_ledger": mature_stage(now),
        "raw_ack": old_ack(now),
    }
    if zero_stage != "raw_ack":
        values[zero_stage] = empty_stage(now)
    if upstream_denied is not None:
        values[upstream_denied] = aggregate(now, status="permission_denied")
    return observation(now, **values)


@pytest.mark.parametrize(
    "zero_stage,expected",
    [
        ("capture", "capture"),
        ("ingress", "ingress"),
        ("object_store", "object_store"),
        ("raw_ledger", "raw_ledger"),
        ("raw_ack", "raw_ack"),
    ],
)
def test_first_observed_zero_after_mature_upstream_is_localized(zero_stage, expected):
    report = raw_health.assess(_chain_observation(NOW, zero_stage), NOW)
    assert report["status"] == "stalled"
    assert report["stage"] == expected
    assert report["reason"] == "input_without_raw_ack"
    assert report["localization"] == "first_observed_gap"


def test_denied_upstream_prevents_assigning_a_later_gap():
    report = raw_health.assess(
        _chain_observation(NOW, "object_store", upstream_denied="ingress"), NOW
    )
    assert report["status"] == "stalled"
    assert report["stage"] == "raw_ack"
    assert report["localization"] == "unlocalized"


def test_nonempty_spool_bypasses_capture_and_localizes_ingress():
    # The helper starts with capture mature; use the explicit replay shape:
    # capture accepted nothing, but mature queue occupancy proves past capture.
    payload = _chain_observation(NOW, "ingress", nonempty_spool=True)
    payload["capture"] = empty_stage(NOW)
    report = raw_health.assess(payload, NOW)
    assert report["status"] == "stalled"
    assert report["stage"] == "ingress"


def test_capture_gap_is_not_skipped_when_capture_is_missing_even_with_mature_spool():
    payload = _chain_observation(NOW, "ingress", nonempty_spool=True)
    payload["capture"] = None
    report = raw_health.assess(payload, NOW)
    assert report["status"] == "stalled"
    assert report["stage"] == "raw_ack"
    assert report["localization"] == "unlocalized"


def test_unlocalized_ack_symptom_uses_stage_coverage_action(tmp_path):
    payload = _chain_observation(NOW, "ingress", nonempty_spool=True)
    payload["capture"] = None
    report, _ = run_payload(tmp_path, payload)
    assert report["stage"] == "raw_ack"
    assert report["localization"] == "unlocalized"
    assert report["action"]["kind"] == "inspect_raw_stage_coverage"
    assert report["action"]["owner"] == "neurons"
    assert report["recheck_stages"] == ["raw_ack"]


def test_verified_ack_gap_keeps_ack_path_action(tmp_path):
    report, _ = run_payload(tmp_path, _chain_observation(NOW, "raw_ack"))
    assert report["stage"] == "raw_ack"
    assert report["localization"] == "first_observed_gap"
    assert report["action"]["kind"] == "inspect_ack_path"
    assert report["action"]["owner"] == "neurons"


def test_ack_observation_time_defines_input_maturity():
    old_completion = NOW - raw_health.WINDOW_SECONDS - 60
    delayed_ack = empty_stage(NOW, last_at=old_completion) | {"observed_at": NOW - 15 * 60}
    still_recent_input = aggregate(
        NOW,
        count=1,
        oldest_at=NOW - 75 * 60,
        last_at=NOW - 74 * 60,
    )
    payload = observation(NOW, source_input=still_recent_input, raw_ack=delayed_ack)
    report = raw_health.assess(payload, NOW)
    assert report["status"] == "waiting"
    assert report["reason"] == "input_within_grace"

    later = NOW + 600
    mature_by_fresh_ack = observation(
        later,
        source_input=aggregate(
            later,
            count=1,
            oldest_at=NOW - 75 * 60,
            last_at=NOW - 74 * 60,
        ),
        raw_ack=empty_stage(later, last_at=old_completion),
    )
    fresh = raw_health.assess(mature_by_fresh_ack, later)
    assert fresh["status"] == "stalled"
    assert fresh["reason"] == "input_without_raw_ack"


@pytest.mark.parametrize(
    "candidate",
    [
        {"observed_at": NOW - 60, "inactive": True, "entrypoints_ok": True},
        {"observed_at": NOW - 60, "inactive": True, "entrypoints_ok": True, "dry_run_ok": 1},
        {"observed_at": NOW - raw_health.CANDIDATE_MAX_AGE - 1, "inactive": True, "entrypoints_ok": True, "dry_run_ok": True},
        {"observed_at": NOW + 60, "inactive": True, "entrypoints_ok": True, "dry_run_ok": True},
    ],
)
def test_invalid_incomplete_or_stale_candidate_does_not_plan(tmp_path, candidate):
    report, _ = run_payload(tmp_path, stalled_mac_observation(NOW, candidate=candidate))
    assert report["candidate_verified"] is False
    assert "candidate_plan_ready" not in report["events"]
    assert report["action"]["kind"] == "check_inactive_candidate_attestation"
    assert report["action"]["approval_required"] is False


def test_fresh_candidate_plans_once_across_repeated_calls(tmp_path):
    payload = stalled_mac_observation(NOW, candidate=fresh_candidate(NOW))
    first, state_dir = run_payload(tmp_path, payload)
    assert first["events"] == ["incident_opened", "candidate_plan_ready"]
    assert first["action"]["kind"] == "plan_candidate_activation"
    assert first["action"]["approval_required"] is True
    assert first["action"]["plan_steps"] == [
        "record_previous_target",
        "approve_and_switch_candidate",
        "measure_capture_and_raw_ack",
        "restore_previous_target_if_no_progress",
    ]

    second = raw_health.run(tmp_path / "snapshot.json", state_dir, NOW + 60)
    assert second["events"] == []
    assert second["incident_open"] is True
    assert read_state(state_dir)["candidate_planned"] is True


def test_distinct_fault_during_open_episode_emits_stage_added_once(tmp_path):
    first, state_dir = run_payload(tmp_path, stalled_mac_observation(NOW))
    assert first["events"] == ["incident_opened"]

    later = NOW + 300
    capture_gap = observation(
        later,
        source_input=mature_stage(later),
        capture=empty_stage(later),
    )
    second = raw_health.run(write_snapshot(tmp_path / "capture-gap.json", capture_gap), state_dir, later)
    assert second["status"] == "stalled"
    assert second["stage"] == "capture"
    assert second["events"] == ["stage_added"]
    assert read_state(state_dir)["faults"] == {"mac_runtime": NOW, "capture": later}

    repeated = raw_health.run(tmp_path / "capture-gap.json", state_dir, later)
    assert repeated["events"] == []


def test_candidate_proof_during_recovery_does_not_emit_plan_ready(tmp_path):
    first, state_dir = run_payload(tmp_path, stalled_mac_observation(NOW))
    assert first["events"] == ["incident_opened"]

    later = NOW + 300
    recovering = observation(
        later,
        raw_ack=aggregate(later, count=1, oldest_at=NOW + 1, last_at=NOW + 2),
        capture=empty_stage(later),
        candidate=fresh_candidate(later),
    )
    report = raw_health.run(write_snapshot(tmp_path / "recovering.json", recovering), state_dir, later)
    assert report["status"] == "recovery_pending"
    assert report["candidate_verified"] is True
    assert "candidate_plan_ready" not in report["events"]
    assert report["incident_open"] is True


def test_out_of_order_snapshot_does_not_reopen_or_close_and_next_fault_opens(tmp_path):
    first, state_dir = run_payload(tmp_path, stalled_mac_observation(NOW))
    assert first["events"] == ["incident_opened"]

    recovery_time = NOW + 600
    recovered_payload = observation(
        recovery_time,
        mac_runtime=runtime(recovery_time, "ready"),
        capture=aggregate(recovery_time, count=1, oldest_at=NOW + 1, last_at=NOW + 2),
        raw_ack=aggregate(recovery_time, count=1, oldest_at=NOW + 3, last_at=NOW + 4),
    )
    recovered = raw_health.run(
        write_snapshot(tmp_path / "recovered.json", recovered_payload), state_dir, recovery_time
    )
    assert recovered["events"] == ["progress_resumed"]
    assert read_state(state_dir) == expected_state(last_observed_at=recovery_time)
    state_before = (state_dir / "raw-health.json").read_bytes()

    old_envelope = NOW + 100
    replay_time = NOW + 900
    old_fault = stalled_mac_observation(old_envelope)
    replay = raw_health.run(
        write_snapshot(tmp_path / "old-fault.json", old_fault), state_dir, replay_time
    )
    assert replay["status"] == "unknown"
    assert replay["reason"] == "out_of_order_observation"
    assert replay["tracking_status"] == "available"
    assert replay["events"] == []
    assert replay["incident_open"] is False
    assert replay["recheck_stages"] == []
    assert (state_dir / "raw-health.json").read_bytes() == state_before

    current_fault = stalled_mac_observation(replay_time)
    reopened = raw_health.run(
        write_snapshot(tmp_path / "current-fault.json", current_fault), state_dir, replay_time
    )
    assert reopened["status"] == "stalled"
    assert reopened["events"] == ["incident_opened"]
    assert reopened["incident_open"] is True
    assert read_state(state_dir)["faults"] == {"mac_runtime": replay_time}


def test_stale_candidate_removes_activation_action_without_reemitting_plan_event(tmp_path):
    first, state_dir = run_payload(tmp_path, stalled_mac_observation(NOW, candidate=fresh_candidate(NOW)))
    assert first["events"] == ["incident_opened", "candidate_plan_ready"]

    later = NOW + raw_health.CANDIDATE_MAX_AGE + 600
    stale_candidate = {
        "observed_at": NOW - 60,
        "inactive": True,
        "entrypoints_ok": True,
        "dry_run_ok": True,
    }
    stale_payload = stalled_mac_observation(later, candidate=stale_candidate)
    stale = raw_health.run(write_snapshot(tmp_path / "stale-candidate.json", stale_payload), state_dir, later)
    assert stale["candidate_verified"] is False
    assert stale["action"]["kind"] == "check_inactive_candidate_attestation"
    assert stale["events"] == []

    fresh_again = stalled_mac_observation(later, candidate=fresh_candidate(later))
    renewed = raw_health.run(write_snapshot(tmp_path / "fresh-candidate.json", fresh_again), state_dir, later)
    assert renewed["candidate_verified"] is True
    assert renewed["action"]["kind"] == "plan_candidate_activation"
    assert renewed["events"] == []


def test_nonproof_signals_do_not_close_mac_episode(tmp_path):
    initial = stalled_mac_observation(NOW, candidate=fresh_candidate(NOW))
    first, state_dir = run_payload(tmp_path, initial)
    assert first["incident_open"] is True

    later = NOW + 300
    unknown_payload = observation(later, raw_ack=None)
    unknown = raw_health.run(write_snapshot(tmp_path / "unknown.json", unknown_payload), state_dir, later)
    assert unknown["status"] == "unknown"
    assert unknown["incident_open"] is True
    assert unknown["events"] == []

    idle = raw_health.run(write_snapshot(tmp_path / "idle.json", observation(later)), state_dir, later)
    assert idle["status"] == "recovery_pending"
    assert idle["incident_open"] is True

    ack_without_capture = observation(
        later,
        raw_ack=aggregate(later, count=1, oldest_at=NOW + 1, last_at=NOW + 2),
        capture=empty_stage(later),
    )
    pending = raw_health.run(write_snapshot(tmp_path / "ack-only.json", ack_without_capture), state_dir, later)
    assert pending["status"] == "recovery_pending"
    assert pending["reason"] == "post_detection_progress_unproven"
    assert pending["incident_open"] is True
    assert read_state(state_dir)["faults"] == {"mac_runtime": NOW}


def test_post_fault_capture_ack_and_ready_recovers_once(tmp_path):
    first, state_dir = run_payload(tmp_path, stalled_mac_observation(NOW))
    assert first["events"] == ["incident_opened"]

    later = NOW + 600
    recovered_payload = observation(
        later,
        mac_runtime=runtime(later, "ready"),
        capture=aggregate(later, count=1, oldest_at=NOW + 1, last_at=NOW + 2),
        raw_ack=aggregate(later, count=1, oldest_at=NOW + 3, last_at=NOW + 4),
    )
    recovered = raw_health.run(write_snapshot(tmp_path / "recovered.json", recovered_payload), state_dir, later)
    assert recovered["status"] == "progressing"
    assert recovered["events"] == ["progress_resumed"]
    assert recovered["post_action_verified"] == []
    assert recovered["incident_open"] is False
    assert read_state(state_dir) == expected_state(last_observed_at=later)

    again = raw_health.run(tmp_path / "recovered.json", state_dir, later + 60)
    assert again["events"] == []
    assert again["incident_open"] is False


def test_intervention_normalization_is_timestamp_only_and_ignores_invalid_entries():
    valid = completed_intervention("mac_runtime", NOW - 120, NOW - 30)
    valid["mac_runtime"]["operator_note"] = "must not be propagated"
    payload = observation(
        NOW,
        interventions={
            **valid,
            "capture": {"status": "running", "completed_at": NOW - 10, "observed_at": NOW},
            "not_a_stage": {"status": "completed", "completed_at": NOW - 10, "observed_at": NOW},
        },
    )
    report = raw_health.assess(payload, NOW)
    assert report["interventions"] == {
        "mac_runtime": {"completed_at": NOW - 120, "observed_at": NOW - 30}
    }
    assert "operator_note" not in json.dumps(report)


def test_pre_action_progress_cannot_close_and_post_action_proof_recovers_once(tmp_path):
    first, state_dir = run_payload(tmp_path, stalled_mac_observation(NOW))
    assert first["events"] == ["incident_opened"]

    later = NOW + 600
    attested = completed_intervention("mac_runtime", NOW + 300, later)
    pre_action_proof = observation(
        later,
        mac_runtime=runtime(later, "ready"),
        capture=aggregate(later, count=1, oldest_at=NOW + 100, last_at=NOW + 200),
        raw_ack=aggregate(later, count=1, oldest_at=NOW + 210, last_at=NOW + 250),
        interventions=attested,
    )
    pending = raw_health.run(write_snapshot(tmp_path / "pre-action.json", pre_action_proof), state_dir, later)
    assert pending["status"] == "recovery_pending"
    assert pending["events"] == []
    assert pending["post_action_verified"] == []
    assert read_state(state_dir)["interventions"] == {"mac_runtime": NOW + 300}

    post_action_time = NOW + 900
    post_action_proof = observation(
        post_action_time,
        mac_runtime=runtime(post_action_time, "ready"),
        capture=aggregate(post_action_time, count=1, oldest_at=NOW + 350, last_at=NOW + 400),
        raw_ack=aggregate(post_action_time, count=1, oldest_at=NOW + 450, last_at=NOW + 500),
    )
    recovered = raw_health.run(
        write_snapshot(tmp_path / "post-action.json", post_action_proof), state_dir, post_action_time
    )
    assert recovered["status"] == "progressing"
    assert recovered["events"] == ["recovered"]
    assert recovered["post_action_verified"] == ["mac_runtime"]
    assert recovered["incident_open"] is False
    assert read_state(state_dir) == expected_state(last_observed_at=post_action_time)

    again = raw_health.run(tmp_path / "post-action.json", state_dir, post_action_time)
    assert again["events"] == []
    assert again["post_action_verified"] == []


def test_attestation_completed_before_detection_is_not_saved(tmp_path):
    first, state_dir = run_payload(tmp_path, stalled_mac_observation(NOW))
    assert first["events"] == ["incident_opened"]
    later = NOW + 300
    early_attestation = completed_intervention("mac_runtime", NOW - 1, later)
    payload = observation(later, raw_ack=None, interventions=early_attestation)
    report = raw_health.run(write_snapshot(tmp_path / "early-attestation.json", payload), state_dir, later)
    assert report["status"] == "unknown"
    assert report["incident_open"] is True
    assert read_state(state_dir)["interventions"] == {}


def test_latest_fault_observation_advances_recovery_proof_floor(tmp_path):
    first, state_dir = run_payload(tmp_path, stalled_mac_observation(NOW, "exit_127"))
    assert first["events"] == ["incident_opened"]

    latest_fault_time = NOW + 600
    attested_still_broken = stalled_mac_observation(latest_fault_time, "exit_127")
    attested_still_broken["interventions"] = completed_intervention(
        "mac_runtime", NOW + 300, latest_fault_time
    )
    repeated = raw_health.run(
        write_snapshot(tmp_path / "still-exit-127.json", attested_still_broken),
        state_dir,
        latest_fault_time,
    )
    assert repeated["status"] == "stalled"
    assert repeated["events"] == []
    assert read_state(state_dir)["interventions"] == {"mac_runtime": NOW + 300}
    assert read_state(state_dir)["last_fault_at"] == {"mac_runtime": latest_fault_time}

    pre_latest_time = NOW + 900
    pre_latest_proof = observation(
        pre_latest_time,
        mac_runtime=runtime(pre_latest_time, "ready"),
        capture=aggregate(pre_latest_time, count=1, oldest_at=NOW + 350, last_at=NOW + 400),
        raw_ack=aggregate(pre_latest_time, count=1, oldest_at=NOW + 450, last_at=NOW + 500),
    )
    pending = raw_health.run(
        write_snapshot(tmp_path / "pre-latest-proof.json", pre_latest_proof),
        state_dir,
        pre_latest_time,
    )
    assert pending["status"] == "recovery_pending"
    assert pending["events"] == []
    assert pending["post_action_verified"] == []
    assert pending["incident_open"] is True

    post_latest_time = NOW + 1200
    post_latest_proof = observation(
        post_latest_time,
        mac_runtime=runtime(post_latest_time, "ready"),
        capture=aggregate(post_latest_time, count=1, oldest_at=NOW + 650, last_at=NOW + 700),
        raw_ack=aggregate(post_latest_time, count=1, oldest_at=NOW + 750, last_at=NOW + 800),
    )
    recovered = raw_health.run(
        write_snapshot(tmp_path / "post-latest-proof.json", post_latest_proof),
        state_dir,
        post_latest_time,
    )
    assert recovered["status"] == "progressing"
    assert recovered["events"] == ["recovered"]
    assert recovered["post_action_verified"] == ["mac_runtime"]
    assert recovered["incident_open"] is False
    assert read_state(state_dir) == expected_state(last_observed_at=post_latest_time)

    repeated_recovery = raw_health.run(
        tmp_path / "post-latest-proof.json", state_dir, post_latest_time
    )
    assert repeated_recovery["events"] == []


def test_reused_mac_fault_measurement_does_not_move_recovery_floor(tmp_path):
    first, state_dir = run_payload(tmp_path, stalled_mac_observation(NOW, "exit_127"))
    assert first["events"] == ["incident_opened"]

    reused_measurement_at = NOW + 60
    repeated_envelope_at = NOW + 600
    repeated_payload = stalled_mac_observation(repeated_envelope_at, "exit_127")
    repeated_payload["mac_runtime"]["observed_at"] = reused_measurement_at
    repeated = raw_health.run(
        write_snapshot(tmp_path / "reused-measurement.json", repeated_payload),
        state_dir,
        repeated_envelope_at,
    )
    assert repeated["status"] == "stalled"
    assert repeated["events"] == []
    assert read_state(state_dir)["last_fault_at"] == {"mac_runtime": reused_measurement_at}

    recovery_envelope_at = NOW + 900
    recovery_payload = observation(
        recovery_envelope_at,
        mac_runtime=runtime(recovery_envelope_at, "ready"),
        capture=aggregate(
            recovery_envelope_at,
            count=1,
            oldest_at=NOW + 240,
            last_at=NOW + 300,
        ),
        raw_ack=aggregate(
            recovery_envelope_at,
            count=1,
            oldest_at=NOW + 360,
            last_at=NOW + 420,
        ),
    )
    recovered = raw_health.run(
        write_snapshot(tmp_path / "recovered.json", recovery_payload),
        state_dir,
        recovery_envelope_at,
    )
    assert recovered["status"] == "progressing"
    assert recovered["events"] == ["progress_resumed"]
    assert recovered["incident_open"] is False


def test_fault_measurement_does_not_weaken_first_detection_floor(tmp_path):
    initial_payload = stalled_mac_observation(NOW, "exit_127")
    initial_payload["mac_runtime"]["observed_at"] = NOW - 120
    first, state_dir = run_payload(tmp_path, initial_payload)
    assert first["events"] == ["incident_opened"]
    assert read_state(state_dir)["last_fault_at"] == {"mac_runtime": NOW}

    later = NOW + 300
    pre_detection_progress = observation(
        later,
        mac_runtime=runtime(later, "ready"),
        capture=aggregate(later, count=1, oldest_at=NOW - 60, last_at=NOW - 30),
        raw_ack=aggregate(later, count=1, oldest_at=NOW - 25, last_at=NOW - 20),
    )
    pending = raw_health.run(
        write_snapshot(tmp_path / "pre-detection-progress.json", pre_detection_progress),
        state_dir,
        later,
    )
    assert pending["status"] == "recovery_pending"
    assert pending["events"] == []
    assert pending["incident_open"] is True
    assert read_state(state_dir)["faults"] == {"mac_runtime": NOW}


def _ledger_gap_observation(now: int):
    return observation(
        now,
        source_input=mature_stage(now),
        capture=mature_stage(now),
        ingress=mature_stage(now),
        object_store=mature_stage(now),
        raw_ledger=empty_stage(now),
    )


def test_ledger_gap_requires_same_stage_and_ack_movement_before_recovery(tmp_path):
    first, state_dir = run_payload(tmp_path, _ledger_gap_observation(NOW))
    assert first["stage"] == "raw_ledger"
    assert first["events"] == ["incident_opened"]

    later = NOW + 600
    ack_only = observation(
        later,
        raw_ledger=empty_stage(later),
        raw_ack=aggregate(later, count=1, oldest_at=NOW + 3, last_at=NOW + 4),
    )
    pending = raw_health.run(write_snapshot(tmp_path / "ack-only.json", ack_only), state_dir, later)
    assert pending["status"] == "recovery_pending"
    assert pending["recheck_stages"] == ["raw_ledger"]
    assert pending["action"]["kind"] == "measure_same_stages"
    assert pending["incident_open"] is True

    both_moved = observation(
        later,
        raw_ledger=aggregate(later, count=1, oldest_at=NOW + 1, last_at=NOW + 2),
        raw_ack=aggregate(later, count=1, oldest_at=NOW + 3, last_at=NOW + 4),
    )
    recovered = raw_health.run(write_snapshot(tmp_path / "both.json", both_moved), state_dir, later)
    assert recovered["status"] == "progressing"
    assert recovered["events"] == ["progress_resumed"]
    assert recovered["post_action_verified"] == []
    assert recovered["incident_open"] is False


def test_bool_count_is_invalid_metric_and_never_zero_filled():
    payload = observation(NOW)
    payload["capture"]["count"] = True
    report = raw_health.assess(payload, NOW)
    assert report["stages"]["capture"]["state"] == "unknown"
    assert report["stages"]["capture"]["reason"] == "invalid_observation"
    assert report["stages"]["capture"]["count"] is None


@pytest.mark.parametrize(
    "mutate",
    [
        lambda payload: payload.update(observed_at=True),
        lambda payload: payload.update(observed_at=NOW + 1),
        lambda payload: payload["raw_ack"].update(last_at=NOW + 1),
    ],
)
def test_future_and_invalid_numeric_observations_are_unknown(mutate):
    payload = observation(NOW)
    mutate(payload)
    report = raw_health.assess(payload, NOW)
    assert report["status"] == "unknown"
    assert report["reason"] == "invalid_observation"


def test_oversize_and_malformed_snapshot_are_sanitized_and_do_not_reset_state(tmp_path):
    first, state_dir = run_payload(tmp_path, stalled_mac_observation(NOW))
    assert first["status"] == "stalled"
    before = (state_dir / "raw-health.json").read_bytes()

    oversize = tmp_path / "oversize.json"
    oversize.write_text('{"schema_version":"' + ("x" * (raw_health.MAX_BYTES + 1)) + '"}', encoding="utf-8")
    large = raw_health.run(oversize, state_dir, NOW)
    assert large["status"] == "unknown"
    assert large["reason"] == "input_too_large"
    assert (state_dir / "raw-health.json").read_bytes() == before

    malformed = tmp_path / "malformed.json"
    malformed.write_text('{"secret-path":"' + str(tmp_path) + '",', encoding="utf-8")
    bad = raw_health.run(malformed, state_dir, NOW)
    assert bad["status"] == "unknown"
    assert bad["reason"] == "malformed_json"
    encoded = json.dumps(bad, sort_keys=True)
    assert str(tmp_path) not in encoded
    assert "secret-path" not in encoded
    assert (state_dir / "raw-health.json").read_bytes() == before

    recursive = tmp_path / "recursive.json"
    recursive.write_text("[" * 5000 + "0" + "]" * 5000, encoding="utf-8")
    deep = raw_health.run(recursive, state_dir, NOW)
    assert deep["status"] == "unknown"
    assert deep["reason"] == "malformed_json"
    assert (state_dir / "raw-health.json").read_bytes() == before

    huge_integer = tmp_path / "huge-integer.json"
    huge_integer.write_text('{"schema_version":' + ("9" * 5000) + "}", encoding="utf-8")
    integer_report = raw_health.run(huge_integer, state_dir, NOW)
    assert integer_report["status"] == "unknown"
    assert integer_report["reason"] == "malformed_json"
    assert (state_dir / "raw-health.json").read_bytes() == before


def test_missing_snapshot_is_distinct_input_missing(tmp_path):
    state_dir = tmp_path / "state"
    state_dir.mkdir()
    report = raw_health.run(tmp_path / "missing.json", state_dir, NOW)
    assert report["status"] == "unknown"
    assert report["reason"] == "input_missing"


def test_state_symlink_is_rejected_without_overwriting_target(tmp_path):
    snapshot = write_snapshot(tmp_path / "snapshot.json", observation(NOW))
    target = tmp_path / "target-state.json"
    target.write_text(json.dumps(expected_state()), encoding="utf-8")
    state_dir = tmp_path / "state"
    state_dir.mkdir()
    os.symlink(target, state_dir / "raw-health.json")
    report = raw_health.run(snapshot, state_dir, NOW)
    assert report["status"] == "unknown"
    assert report["reason"] == "state_unavailable"
    assert report["tracking_status"] == "unavailable"
    assert json.loads(target.read_text(encoding="utf-8")) == expected_state()


def test_state_write_fsyncs_file_before_directory(tmp_path, monkeypatch):
    sync_kinds = []
    real_fsync = raw_health.os.fsync

    def recording_fsync(fd):
        mode = os.fstat(fd).st_mode
        if stat.S_ISDIR(mode):
            sync_kinds.append("directory")
        elif stat.S_ISREG(mode):
            sync_kinds.append("file")
        else:
            sync_kinds.append("other")
        return real_fsync(fd)

    monkeypatch.setattr(raw_health.os, "fsync", recording_fsync)
    report, _ = run_payload(tmp_path, stalled_mac_observation(NOW))

    assert report["events"] == ["incident_opened"]
    assert "file" in sync_kinds
    assert "directory" in sync_kinds
    assert sync_kinds.index("file") < sync_kinds.index("directory")


@pytest.mark.parametrize("failure_kind", ["file", "directory"])
def test_state_sync_failure_does_not_report_durable_success(tmp_path, monkeypatch, failure_kind):
    real_fsync = raw_health.os.fsync

    def failing_fsync(fd):
        mode = os.fstat(fd).st_mode
        current_kind = (
            "directory" if stat.S_ISDIR(mode) else "file" if stat.S_ISREG(mode) else "other"
        )
        if current_kind == failure_kind:
            raise OSError("simulated sync failure")
        return real_fsync(fd)

    monkeypatch.setattr(raw_health.os, "fsync", failing_fsync)
    report, _ = run_payload(tmp_path, stalled_mac_observation(NOW))

    assert report["status"] == "stalled"
    assert report["tracking_status"] == "unavailable"
    assert report["tracking_reason"] == "state_unavailable"
    assert report["events"] == []
    assert report["incident_open"] is None
    assert report["action"] is None


def patch_one_directory_fsync_failure(monkeypatch):
    real_fsync = raw_health.os.fsync
    failed = False

    def flaky_fsync(fd):
        nonlocal failed
        mode = os.fstat(fd).st_mode
        if stat.S_ISDIR(mode) and not failed:
            failed = True
            raise OSError("simulated directory sync failure")
        return real_fsync(fd)

    monkeypatch.setattr(raw_health.os, "fsync", flaky_fsync)


def test_directory_sync_failure_rolls_back_incident_and_candidate_for_retry(tmp_path, monkeypatch):
    patch_one_directory_fsync_failure(monkeypatch)
    payload = stalled_mac_observation(NOW, candidate=fresh_candidate(NOW))
    first, state_dir = run_payload(tmp_path, payload)

    assert first["status"] == "stalled"
    assert first["tracking_status"] == "unavailable"
    assert first["events"] == []
    assert not (state_dir / "raw-health.json").exists()

    retry = raw_health.run(tmp_path / "snapshot.json", state_dir, NOW)
    assert retry["events"] == ["incident_opened", "candidate_plan_ready"]
    assert retry["incident_open"] is True
    assert read_state(state_dir)["candidate_planned"] is True


def test_directory_sync_failure_rolls_back_stage_added_for_retry(tmp_path, monkeypatch):
    first, state_dir = run_payload(tmp_path, stalled_mac_observation(NOW))
    assert first["events"] == ["incident_opened"]

    later = NOW + 300
    capture_gap = observation(
        later,
        source_input=mature_stage(later),
        capture=empty_stage(later),
    )
    snapshot = write_snapshot(tmp_path / "capture-gap.json", capture_gap)
    patch_one_directory_fsync_failure(monkeypatch)
    failed_write = raw_health.run(snapshot, state_dir, later)

    assert failed_write["status"] == "stalled"
    assert failed_write["tracking_status"] == "unavailable"
    assert failed_write["events"] == []
    assert read_state(state_dir)["faults"] == {"mac_runtime": NOW}

    retry = raw_health.run(snapshot, state_dir, later)
    assert retry["events"] == ["stage_added"]
    assert read_state(state_dir)["faults"] == {"mac_runtime": NOW, "capture": later}


def test_directory_sync_failure_rolls_back_recovery_for_retry(tmp_path, monkeypatch):
    first, state_dir = run_payload(tmp_path, stalled_mac_observation(NOW))
    assert first["events"] == ["incident_opened"]

    later = NOW + 600
    recovered_payload = observation(
        later,
        mac_runtime=runtime(later, "ready"),
        capture=aggregate(later, count=1, oldest_at=NOW + 1, last_at=NOW + 2),
        raw_ack=aggregate(later, count=1, oldest_at=NOW + 3, last_at=NOW + 4),
    )
    snapshot = write_snapshot(tmp_path / "recovered.json", recovered_payload)
    patch_one_directory_fsync_failure(monkeypatch)
    failed_write = raw_health.run(snapshot, state_dir, later)

    assert failed_write["status"] == "unknown"
    assert failed_write["reason"] == "state_unavailable"
    assert failed_write["tracking_status"] == "unavailable"
    assert failed_write["events"] == []
    assert read_state(state_dir)["faults"] == {"mac_runtime": NOW}

    retry = raw_health.run(snapshot, state_dir, later)
    assert retry["status"] == "progressing"
    assert retry["events"] == ["progress_resumed"]
    assert retry["incident_open"] is False
    assert read_state(state_dir) == expected_state(last_observed_at=later)


@pytest.mark.parametrize(
    "state",
    [
        {"faults": {}, "candidate_planned": True, "interventions": {}, "last_observed_at": None, "last_fault_at": {}},
        {"faults": {"capture": NOW + 1}, "candidate_planned": False, "interventions": {}, "last_observed_at": None, "last_fault_at": {"capture": NOW + 1}},
        {"faults": {"not_a_stage": NOW}, "candidate_planned": False, "interventions": {}, "last_observed_at": None, "last_fault_at": {"not_a_stage": NOW}},
        {"faults": {"capture": True}, "candidate_planned": False, "interventions": {}, "last_observed_at": None, "last_fault_at": {"capture": True}},
        {"faults": {}, "candidate_planned": False, "interventions": {}, "last_observed_at": None, "last_fault_at": {}, "extra": 1},
        {"faults": {"capture": NOW - 10}, "candidate_planned": False, "interventions": {"ingress": NOW}, "last_observed_at": None, "last_fault_at": {"capture": NOW - 10}},
        {"faults": {"capture": NOW - 10}, "candidate_planned": False, "interventions": {"capture": NOW - 10}, "last_observed_at": None, "last_fault_at": {"capture": NOW - 10}},
        {"faults": {"capture": NOW - 10}, "candidate_planned": False, "interventions": {"capture": NOW + 1}, "last_observed_at": None, "last_fault_at": {"capture": NOW - 10}},
        {"faults": {}, "candidate_planned": False, "interventions": {}, "last_observed_at": NOW + 1, "last_fault_at": {}},
        {"faults": {}, "candidate_planned": False, "interventions": {}, "last_observed_at": True, "last_fault_at": {}},
        {"faults": {}, "candidate_planned": False, "interventions": {}, "last_observed_at": None},
        {"faults": {"capture": NOW - 10}, "candidate_planned": False, "interventions": {}, "last_observed_at": None, "last_fault_at": {}},
        {"faults": {"capture": NOW - 10}, "candidate_planned": False, "interventions": {}, "last_observed_at": None, "last_fault_at": {"ingress": NOW - 10}},
        {"faults": {"capture": NOW - 10}, "candidate_planned": False, "interventions": {}, "last_observed_at": None, "last_fault_at": {"capture": NOW - 11}},
        {"faults": {"capture": NOW - 10}, "candidate_planned": False, "interventions": {}, "last_observed_at": None, "last_fault_at": {"capture": NOW + 1}},
        {"faults": {"capture": NOW - 10}, "candidate_planned": False, "interventions": {}, "last_observed_at": None, "last_fault_at": {"capture": True}},
    ],
)
def test_invalid_state_shapes_preserve_hard_stall_without_tracking(tmp_path, state):
    snapshot = write_snapshot(tmp_path / "snapshot.json", stalled_mac_observation(NOW))
    state_dir = tmp_path / "state"
    state_dir.mkdir()
    state_file = state_dir / "raw-health.json"
    original = json.dumps(state, sort_keys=True).encode()
    state_file.write_bytes(original)

    report = raw_health.run(snapshot, state_dir, NOW)
    assert report["status"] == "stalled"
    assert report["stage"] == "mac_runtime"
    assert report["reason"] == "entrypoint_missing"
    assert report["tracking_status"] == "unavailable"
    assert report["tracking_reason"] == "state_unavailable"
    assert report["events"] == []
    assert report["incident_open"] is None
    assert report["action"] is None
    assert state_file.read_bytes() == original


def test_malformed_state_preserves_hard_stall_without_tracking(tmp_path):
    snapshot = write_snapshot(tmp_path / "snapshot.json", stalled_mac_observation(NOW))
    state_dir = tmp_path / "state"
    state_dir.mkdir()
    state_file = state_dir / "raw-health.json"
    state_file.write_text("{not-json", encoding="utf-8")
    report = raw_health.run(snapshot, state_dir, NOW)
    assert report["status"] == "stalled"
    assert report["stage"] == "mac_runtime"
    assert report["reason"] == "entrypoint_missing"
    assert report["tracking_status"] == "unavailable"
    assert report["tracking_reason"] == "state_unavailable"
    assert report["action"] is None
    assert state_file.read_text(encoding="utf-8") == "{not-json"


def test_normal_input_with_unavailable_state_remains_unknown(tmp_path):
    snapshot = write_snapshot(tmp_path / "snapshot.json", observation(NOW))
    state_dir = tmp_path / "state"
    state_dir.mkdir()
    (state_dir / "raw-health.json").write_text("{not-json", encoding="utf-8")
    report = raw_health.run(snapshot, state_dir, NOW)
    assert report["status"] == "unknown"
    assert report["stage"] is None
    assert report["reason"] == "state_unavailable"
    assert report["tracking_status"] == "unavailable"
    assert report["tracking_reason"] == "state_unavailable"

def test_snapshot_alias_of_state_is_rejected_before_lock_creation(tmp_path):
    state_dir = tmp_path / "state"
    state_dir.mkdir()
    state_file = state_dir / "raw-health.json"
    state_file.write_text(
        json.dumps(expected_state()),
        encoding="utf-8",
    )
    report = raw_health.run(state_file, state_dir, NOW)
    assert report["status"] == "unknown"
    assert report["reason"] == "input_alias_rejected"
    assert not (state_dir / "raw-health.lock").exists()


def test_subprocess_cli_sequence_emits_json_and_durable_deduped_events(tmp_path):
    snapshot = write_snapshot(tmp_path / "snapshot.json", stalled_mac_observation(NOW))
    state_dir = tmp_path / "state"
    state_dir.mkdir()
    command = [
        sys.executable,
        str(DEPLOY / "raw_health.py"),
        str(snapshot),
        str(state_dir),
        "--at",
        str(NOW),
    ]
    first = subprocess.run(command, text=True, capture_output=True, check=False)
    assert first.returncode == 1
    assert first.stderr == ""
    first_payload = json.loads(first.stdout)
    assert first_payload["status"] == "stalled"
    assert first_payload["events"] == ["incident_opened"]
    assert len(first.stdout.splitlines()) == 1

    second = subprocess.run(command, text=True, capture_output=True, check=False)
    assert second.returncode == 1
    second_payload = json.loads(second.stdout)
    assert second_payload["events"] == []
    assert second_payload["incident_open"] is True

    unknown_snapshot = write_snapshot(tmp_path / "unknown.json", observation(NOW, raw_ack=None))
    unknown = subprocess.run(
        [sys.executable, str(DEPLOY / "raw_health.py"), str(unknown_snapshot), str(state_dir), "--at", str(NOW)],
        text=True,
        capture_output=True,
        check=False,
    )
    assert unknown.returncode == 3
    assert json.loads(unknown.stdout)["status"] == "unknown"


def _integrate_main(
    tmp_path,
    monkeypatch,
    capsys,
    payload,
    snapshot_row=(0, 0, 0, 0, 0, 0, 0, 0, 0),
    *,
    state_content=None,
    kube_error=False,
):
    monkeypatch.syspath_prepend(str(DEPLOY))
    state_dir = tmp_path / "state"
    state_dir.mkdir(exist_ok=True)
    if state_content is not None:
        (state_dir / "raw-health.json").write_text(state_content, encoding="utf-8")
    if payload is not None:
        snapshot = write_snapshot(tmp_path / "snapshot.json", payload)
        monkeypatch.setenv("PIPELINE_RAW_HEALTH_SNAPSHOT", str(snapshot))
        monkeypatch.setenv("PIPELINE_RAW_HEALTH_STATE_DIR", str(state_dir))
    if kube_error:
        def fail_kube(now):
            raise RuntimeError("synthetic kube failure")
        monkeypatch.setattr(check, "collect_k8s", fail_kube)
    else:
        monkeypatch.setattr(check, "collect_k8s", lambda now: {})
    if isinstance(snapshot_row, BaseException):
        def fail_db():
            raise snapshot_row
        monkeypatch.setattr(check, "_db_snapshot", fail_db)
    else:
        monkeypatch.setattr(check, "_db_snapshot", lambda: snapshot_row)
    monkeypatch.setattr(check, "_now", lambda: datetime.fromtimestamp(NOW, timezone.utc))
    monkeypatch.setattr(check, "PROBE_MODE", "full")
    code = check.main()
    return code, json.loads(capsys.readouterr().out)


def test_opt_out_full_mode_has_no_raw_key(tmp_path, monkeypatch, capsys):
    monkeypatch.delenv("PIPELINE_RAW_HEALTH_SNAPSHOT", raising=False)
    monkeypatch.delenv("PIPELINE_RAW_HEALTH_STATE_DIR", raising=False)
    code, payload = _integrate_main(tmp_path, monkeypatch, capsys, None)
    assert code == 0
    assert payload["status"] == "healthy"
    assert "raw_health" not in payload


def test_probe_mode_remains_untouched_even_when_raw_is_configured(tmp_path, monkeypatch, capsys):
    payload = stalled_mac_observation(NOW)
    monkeypatch.syspath_prepend(str(DEPLOY))
    snapshot = write_snapshot(tmp_path / "snapshot.json", payload)
    state_dir = tmp_path / "state"
    state_dir.mkdir()
    monkeypatch.setenv("PIPELINE_RAW_HEALTH_SNAPSHOT", str(snapshot))
    monkeypatch.setenv("PIPELINE_RAW_HEALTH_STATE_DIR", str(state_dir))
    monkeypatch.setattr(check, "collect_k8s", lambda now: {})
    monkeypatch.setattr(check, "_db_snapshot", lambda: pytest.fail("probe mode must not read the DB"))
    monkeypatch.setattr(check, "PROBE_MODE", "probe")

    assert check.main() == 0
    output = json.loads(capsys.readouterr().out)
    assert output["mode"] == "probe"
    assert output["status"] == "healthy"
    assert "raw_health" not in output


def test_raw_stall_is_visible_when_derived_db_observation_fails(tmp_path, monkeypatch, capsys):
    code, payload = _integrate_main(
        tmp_path,
        monkeypatch,
        capsys,
        stalled_mac_observation(NOW),
        RuntimeError("synthetic db failure"),
    )
    assert code == 1
    assert payload["status"] == "stalled"
    assert payload["derived_freshness_status"] == "unknown"
    assert payload["reason"] == "derived_observation_unavailable"
    assert payload["raw_health"]["status"] == "stalled"


def test_raw_stall_is_visible_when_kube_observation_fails(tmp_path, monkeypatch, capsys):
    code, payload = _integrate_main(
        tmp_path,
        monkeypatch,
        capsys,
        stalled_mac_observation(NOW),
        kube_error=True,
    )
    assert code == 1
    assert payload["status"] == "stalled"
    assert payload["derived_freshness_status"] == "unknown"
    assert payload["reason"] == "derived_observation_unavailable"
    assert payload["raw_health"]["status"] == "stalled"
    assert payload["raw_health"]["stage"] == "mac_runtime"


def test_full_check_preserves_raw_stall_exit_when_state_is_unusable(tmp_path, monkeypatch, capsys):
    code, payload = _integrate_main(
        tmp_path,
        monkeypatch,
        capsys,
        stalled_mac_observation(NOW),
        state_content="{not-json",
    )
    assert code == 1
    assert payload["status"] == "stalled"
    assert payload["raw_health"]["status"] == "stalled"
    assert payload["raw_health"]["stage"] == "mac_runtime"
    assert payload["raw_health"]["reason"] == "entrypoint_missing"
    assert payload["raw_health"]["tracking_status"] == "unavailable"
    assert payload["raw_health"]["tracking_reason"] == "state_unavailable"
    assert payload["raw_health"]["incident_open"] is None


def test_raw_unknown_with_derived_healthy_changes_json_but_not_exit(tmp_path, monkeypatch, capsys):
    code, payload = _integrate_main(
        tmp_path,
        monkeypatch,
        capsys,
        observation(NOW, raw_ack=None),
    )
    assert code == 0
    assert payload["status"] == "unknown"
    assert payload["derived_freshness_status"] == "healthy"
    assert payload["raw_health"]["status"] == "unknown"


def test_partial_env_returns_fixed_unknown_without_importing_implementation(tmp_path, monkeypatch):
    monkeypatch.delenv("PIPELINE_RAW_HEALTH_STATE_DIR", raising=False)
    monkeypatch.setenv("PIPELINE_RAW_HEALTH_SNAPSHOT", str(tmp_path / "snapshot.json"))
    monkeypatch.setitem(sys.modules, "raw_health", None)
    report = check._raw_health(NOW)
    assert report["status"] == "unknown"
    assert report["reason"] == "raw_health_unavailable"
    assert report["tracking_status"] == "unknown"
    assert report["incident_open"] is None
