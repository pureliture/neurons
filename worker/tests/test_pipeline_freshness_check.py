"""Pipeline freshness checker: CronJob completion evidence for short-lived lanes.

The live checker runs from a ConfigMap-mounted ``check.py``; the vendored
source of truth is ``worker/deploy/pipeline-freshness/check.py``. These tests
drive ``probe_lane``/``evaluate`` with a fake Kubernetes client so the lane
judgement logic is covered without a cluster.
"""

from __future__ import annotations

import importlib.util
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

WORKER = Path(__file__).resolve().parents[1]
NOW = datetime(2026, 12, 13, 13, 0, tzinfo=timezone.utc)


def _load_check():
    path = WORKER / "deploy" / "pipeline-freshness" / "check.py"
    spec = importlib.util.spec_from_file_location("pipeline_freshness_check", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


check = _load_check()


@pytest.fixture(autouse=True)
def _pinned_thresholds(monkeypatch):
    monkeypatch.setattr(check, "CRONJOB_SUCCESS_MAX_MIN", 15)
    monkeypatch.setattr(check, "PROGRESS_MAX_MIN", 15)
    monkeypatch.setattr(check, "STARTUP_GRACE_MIN", 5)
    monkeypatch.setattr(check, "OUTBOX_MAX_MIN", 30)
    monkeypatch.setattr(check, "GRAPH_MAX_MIN", 30)
    monkeypatch.setattr(check, "GRAPH_IDLE_MAX_MIN", 120)
    monkeypatch.setattr(check, "CHUNK_MAX_HOURS", 24)
    monkeypatch.setattr(check, "DEAD_LETTER_MAX", 0)


def _ts(minutes_ago: float) -> str:
    return (NOW - timedelta(minutes=minutes_ago)).strftime("%Y-%m-%dT%H:%M:%SZ")


def _lane(name: str) -> dict:
    return next(lane for lane in check.LANES if lane["name"] == name)


def _job(name, *, start_min_ago, active=False, succeeded=False, completed_min_ago=None, uid="uid-1"):
    status = {"startTime": _ts(start_min_ago)}
    if active:
        status["active"] = 1
    if succeeded:
        status["succeeded"] = 1
        if completed_min_ago is not None:
            status["completionTime"] = _ts(completed_min_ago)
    return {"metadata": {"name": name, "uid": uid}, "status": status}


def _pod(name, job_name, *, start_min_ago, phase="Running", job_uid="uid-1"):
    return {
        "metadata": {
            "name": name,
            "ownerReferences": [{"kind": "Job", "uid": job_uid}],
            "labels": {"job-name": job_name},
        },
        "spec": {"containers": [{"name": "main"}]},
        "status": {"phase": phase, "startTime": _ts(start_min_ago)},
    }


def _progress_line(minutes_ago: float) -> str:
    event = {
        "schema_version": "pipeline_progress.v1",
        "stage": "embedding_batch",
        "done": 3,
        "total": 3,
    }
    return f"{_ts(minutes_ago)} {json.dumps(event, sort_keys=True, separators=(',', ':'))}"


class FakeClient:
    """Minimal KubeClient stand-in keyed by the paths probe_lane requests."""

    namespace = "neurons"

    def __init__(self, *, jobs_by_label=None, pods_by_job=None, logs_by_pod=None, cronjobs=None):
        self.jobs_by_label = jobs_by_label or {}
        self.pods_by_job = pods_by_job or {}
        self.logs_by_pod = logs_by_pod or {}
        # cronjobs: name -> payload dict, or an exception instance to raise.
        self.cronjobs = cronjobs or {}

    def get_json(self, path, params=None):
        if "/cronjobs/" in path:
            name = path.rsplit("/", 1)[-1]
            payload = self.cronjobs.get(name)
            if isinstance(payload, BaseException):
                raise payload
            if payload is None:
                raise check.ProbeError("not_found")
            return payload
        if path.endswith("/jobs"):
            label = (params or {}).get("labelSelector", "").split("=", 1)[-1]
            return {"items": self.jobs_by_label.get(label, [])}
        if path.endswith("/pods"):
            label = (params or {}).get("labelSelector", "").split("=", 1)[-1]
            job_name = label.split("=", 1)[-1] if label.startswith("job-name=") else label
            return {"items": self.pods_by_job.get(job_name, [])}
        raise AssertionError(f"unexpected path {path}")

    def get_text(self, path, params=None):
        pod_name = path.split("/pods/", 1)[1].split("/", 1)[0]
        return self.logs_by_pod.get(pod_name, "")


def _eval(lanes, **overrides):
    kwargs = {
        "local_pending": 0,
        "local_processing": 0,
        "local_dead": 0,
        "local_since": 0,
        "graph_pending": 0,
        "graph_processing": 0,
        "graph_since": 0,
        "chunk_age": 1,
    }
    kwargs.update(overrides)
    return check.evaluate(lanes, **kwargs)


def _live_like_lanes():
    """Mirror the observed live mismatch: every lane caught at job_age 0-2m in
    startup grace, chunk_age=1, embedding completing, graph queue empty with
    its DB completion 328m old while its CronJob succeeds every minute."""
    clients = {
        "session-memory-build": FakeClient(
            jobs_by_label={
                "neurons-session-memory-build": [
                    _job("sb-active", start_min_ago=0, active=True, uid="uid-sb"),
                    _job("sb-done", start_min_ago=8, succeeded=True, completed_min_ago=3, uid="uid-sb0"),
                ]
            },
            cronjobs={"neurons-session-memory-build": check.ProbeError("rbac_denied")},
        ),
        "embedding-outbox": FakeClient(
            jobs_by_label={
                "neurons-embedding-outbox": [
                    _job("eo-active", start_min_ago=2, active=True, uid="uid-eo"),
                    _job("eo-done", start_min_ago=10, succeeded=True, completed_min_ago=2, uid="uid-eo0"),
                ]
            },
            cronjobs={"neurons-embedding-outbox": check.ProbeError("rbac_denied")},
        ),
        "pg-graph-outbox": FakeClient(
            jobs_by_label={
                "neurons-pg-graph-outbox": [
                    _job("pg-active", start_min_ago=0, active=True, uid="uid-pg"),
                    _job("pg-done", start_min_ago=2, succeeded=True, completed_min_ago=1, uid="uid-pg0"),
                ]
            },
            cronjobs={"neurons-pg-graph-outbox": check.ProbeError("rbac_denied")},
        ),
    }
    return {name: check.probe_lane(client, _lane(name), NOW) for name, client in clients.items()}


# ---------------------------------------------------------------------------
# CronJob completion evidence
# ---------------------------------------------------------------------------


def test_recent_cronjob_success_turns_startup_grace_lanes_healthy():
    lanes = _live_like_lanes()
    for lane in lanes.values():
        assert lane["state"] == "progressing"
        assert lane["reason"] == "cronjob_recent_success"
        assert lane["progress_source"] == "cronjob_completion"
        assert lane["last_progress_minutes"] is not None
        assert lane["last_progress_minutes"] <= check.CRONJOB_SUCCESS_MAX_MIN

    problems, unknowns = _eval(
        lanes,
        local_pending=2282,
        local_since=0,
        graph_pending=0,
        graph_since=328,
        chunk_age=1,
    )
    assert problems == []
    assert unknowns == []


def test_recent_success_without_active_job_is_idle_evidence():
    client = FakeClient(
        jobs_by_label={
            "neurons-embedding-outbox": [
                _job("eo-done", start_min_ago=7, succeeded=True, completed_min_ago=4),
            ]
        }
    )
    lane = check.probe_lane(client, _lane("embedding-outbox"), NOW)
    assert lane["state"] == "idle"
    assert lane["reason"] == "cronjob_recent_success"
    assert lane["active"] is False
    assert lane["last_progress_minutes"] == 4


def test_cronjob_last_successful_time_is_fallback_evidence():
    client = FakeClient(
        jobs_by_label={"neurons-embedding-outbox": []},
        cronjobs={
            "neurons-embedding-outbox": {"status": {"lastSuccessfulTime": _ts(3)}},
        },
    )
    lane = check.probe_lane(client, _lane("embedding-outbox"), NOW)
    assert lane["state"] == "idle"
    assert lane["reason"] == "cronjob_recent_success"
    assert lane["cronjob_last_success_minutes"] == 3


def test_unreadable_cronjob_without_success_keeps_idle_default():
    # Phantom/standby lanes have no CronJob and no Jobs: behaviour is unchanged.
    client = FakeClient(cronjobs={"neurons-session-memory-build-b": check.ProbeError("not_found")})
    lane = check.probe_lane(client, _lane("session-memory-build-b"), NOW)
    assert lane["state"] == "idle"
    assert lane["reason"] == "no_active_job"
    assert lane["last_progress_minutes"] is None


def test_old_success_and_no_active_job_keeps_embedding_backlog_stalled():
    client = FakeClient(
        jobs_by_label={
            "neurons-embedding-outbox": [
                _job("eo-old", start_min_ago=65, succeeded=True, completed_min_ago=60),
            ]
        }
    )
    lanes = _live_like_lanes()
    lanes["embedding-outbox"] = check.probe_lane(client, _lane("embedding-outbox"), NOW)
    assert lanes["embedding-outbox"]["state"] == "idle"
    assert lanes["embedding-outbox"]["reason"] == "no_active_job"
    assert lanes["embedding-outbox"]["cronjob_last_success_minutes"] == 60

    problems, unknowns = _eval(lanes, local_pending=10, local_since=60)
    assert any("embedding outbox stalled" in problem for problem in problems)


def test_old_success_and_no_active_job_keeps_graph_idle_a_problem():
    client = FakeClient(
        jobs_by_label={
            "neurons-pg-graph-outbox": [
                _job("pg-old", start_min_ago=65, succeeded=True, completed_min_ago=60),
            ]
        }
    )
    lanes = _live_like_lanes()
    lanes["pg-graph-outbox"] = check.probe_lane(client, _lane("pg-graph-outbox"), NOW)

    problems, unknowns = _eval(lanes, graph_pending=0, graph_since=328)
    assert any("graph projection idle" in problem for problem in problems)


def test_graph_backlog_is_not_masked_by_fresh_cronjob_success():
    client = FakeClient(
        jobs_by_label={
            "neurons-pg-graph-outbox": [
                _job("pg-done", start_min_ago=3, succeeded=True, completed_min_ago=1),
            ]
        }
    )
    lanes = _live_like_lanes()
    lanes["pg-graph-outbox"] = check.probe_lane(client, _lane("pg-graph-outbox"), NOW)
    assert lanes["pg-graph-outbox"]["reason"] == "cronjob_recent_success"

    problems, unknowns = _eval(lanes, graph_pending=5, graph_since=60)
    assert any("graph projection stalled" in problem for problem in problems)


def test_problems_still_fail_despite_fresh_cronjob_success():
    lanes = _live_like_lanes()

    problems, _ = _eval(lanes, local_dead=3)
    assert any("dead letters" in problem for problem in problems)

    problems, _ = _eval(lanes, chunk_age=25 * 60)
    assert any("no new chunk" in problem for problem in problems)


def test_startup_grace_preserved_without_any_success_evidence():
    client = FakeClient(
        jobs_by_label={
            "neurons-embedding-outbox": [
                _job("eo-active", start_min_ago=1, active=True),
            ]
        }
    )
    lane = check.probe_lane(client, _lane("embedding-outbox"), NOW)
    assert lane["state"] == "starting"
    assert lane["reason"] == "startup_grace"
    assert lane["last_progress_minutes"] is None


# ---------------------------------------------------------------------------
# progress_events path regression (long-running/resident-style lanes)
# ---------------------------------------------------------------------------


def _running_client(*, log_text, succeeded_min_ago=None):
    jobs = [_job("eo-active", start_min_ago=20, active=True, uid="uid-eo")]
    if succeeded_min_ago is not None:
        jobs.append(
            _job("eo-done", start_min_ago=25, succeeded=True, completed_min_ago=succeeded_min_ago, uid="uid-eo0")
        )
    return FakeClient(
        jobs_by_label={"neurons-embedding-outbox": jobs},
        pods_by_job={"eo-active": [_pod("eo-pod", "eo-active", start_min_ago=20, job_uid="uid-eo")]},
        logs_by_pod={"eo-pod": log_text},
    )


def test_progress_events_path_still_progressing_without_cronjob_success():
    client = _running_client(log_text=_progress_line(2))
    lane = check.probe_lane(client, _lane("embedding-outbox"), NOW)
    assert lane["state"] == "progressing"
    assert lane["reason"] == "progress_advancing"
    assert lane["progress_source"] == "progress_events"
    assert lane["progress_events"] == 1
    assert lane["last_progress_minutes"] == 2


def test_progress_events_path_still_stalled_when_events_age_out():
    client = _running_client(log_text=_progress_line(30))
    lane = check.probe_lane(client, _lane("embedding-outbox"), NOW)
    assert lane["state"] == "stalled"
    assert lane["reason"] == "progress_stalled"


def test_reason_code_progress_event_counts_as_progress():
    event = {
        "schema_version": "pipeline_progress.v1",
        "stage": "projection",
        "done": 2,
        "total": 3,
        "reason_code": "provider_timeout",
    }
    line = f"{_ts(2)} {json.dumps(event, sort_keys=True, separators=(',', ':'))}"
    client = _running_client(log_text=line)

    lane = check.probe_lane(client, _lane("embedding-outbox"), NOW)

    assert lane["state"] == "progressing"
    assert lane["progress_source"] == "progress_events"
    assert lane["progress_events"] == 1


def test_unknown_extra_key_progress_event_is_ignored():
    event = {
        "schema_version": "pipeline_progress.v1",
        "stage": "projection",
        "done": 2,
        "total": 3,
        "unexpected": "not-part-of-the-schema",
    }
    line = f"{_ts(2)} {json.dumps(event, sort_keys=True, separators=(',', ':'))}"
    client = _running_client(log_text=line)

    lane = check.probe_lane(client, _lane("embedding-outbox"), NOW)

    assert lane["state"] == "unknown"
    assert lane["reason"] == "no_progress_signal"


def test_invalid_reason_code_progress_event_is_ignored():
    event = {
        "schema_version": "pipeline_progress.v1",
        "stage": "projection",
        "done": 2,
        "total": 3,
        "reason_code": "not a closed identifier",
    }
    line = f"{_ts(2)} {json.dumps(event, sort_keys=True, separators=(',', ':'))}"
    client = _running_client(log_text=line)

    lane = check.probe_lane(client, _lane("embedding-outbox"), NOW)

    assert lane["state"] == "unknown"
    assert lane["reason"] == "no_progress_signal"


def test_null_reason_code_progress_event_is_ignored():
    event = {
        "schema_version": "pipeline_progress.v1",
        "stage": "projection",
        "done": 2,
        "total": 3,
        "reason_code": None,
    }
    line = f"{_ts(2)} {json.dumps(event, sort_keys=True, separators=(',', ':'))}"
    client = _running_client(log_text=line)

    lane = check.probe_lane(client, _lane("embedding-outbox"), NOW)

    assert lane["state"] == "unknown"
    assert lane["reason"] == "no_progress_signal"


def test_no_progress_signal_still_unknown_without_success():
    client = _running_client(log_text="")
    lane = check.probe_lane(client, _lane("embedding-outbox"), NOW)
    assert lane["state"] == "unknown"
    assert lane["reason"] == "no_progress_signal"


def test_no_progress_signal_filled_by_fresh_cronjob_success():
    client = _running_client(log_text="", succeeded_min_ago=4)
    lane = check.probe_lane(client, _lane("embedding-outbox"), NOW)
    assert lane["state"] == "progressing"
    assert lane["reason"] == "cronjob_recent_success"
    assert lane["last_progress_minutes"] == 4


# ---------------------------------------------------------------------------
# PR #589 review regressions (Codex P2 x3, CodeRabbit Major x4)
# ---------------------------------------------------------------------------


def _hand_lane(state, *, reason="manual", active=False, progress_source=None, last_progress=None):
    return {
        "state": state,
        "reason": reason,
        "active": active,
        "progress_source": progress_source,
        "last_progress_minutes": last_progress,
    }


def test_review1_cronjob_progressing_embedding_backlog_180_is_stalled():
    # Succeeded Jobs are not proof of draining: pending=100 with the last DB
    # completion 180m ago must not be healthy on CronJob evidence alone.
    lanes = _live_like_lanes()
    assert lanes["embedding-outbox"]["progress_source"] == "cronjob_completion"
    problems, unknowns = _eval(lanes, local_pending=100, local_since=180)
    assert any("embedding outbox stalled" in problem for problem in problems)


def test_review1_cronjob_progressing_graph_backlog_180_is_stalled():
    lanes = _live_like_lanes()
    assert lanes["pg-graph-outbox"]["progress_source"] == "cronjob_completion"
    problems, unknowns = _eval(lanes, graph_pending=100, graph_since=180)
    assert any("graph projection stalled" in problem for problem in problems)


def test_review1_progress_events_progressing_keeps_original_semantics():
    # Real per-batch progress events are completion evidence in themselves;
    # the CronJob weak-evidence backlog rule must not change that path.
    lanes = _live_like_lanes()
    lanes["embedding-outbox"] = _hand_lane(
        "progressing", active=True, progress_source="progress_events", last_progress=1
    )
    problems, unknowns = _eval(lanes, local_pending=100, local_since=180)
    assert problems == []


def test_review2_jobs_api_failure_unknown_inactive_blocks_healthy():
    class ExplodingClient(FakeClient):
        def get_json(self, path, params=None):
            if path.endswith("/jobs"):
                raise check.ProbeError("rbac_denied")
            return super().get_json(path, params)

    lanes = {lane["name"]: check.probe_lane(ExplodingClient(), lane, NOW) for lane in check.LANES}
    for lane in lanes.values():
        assert lane["state"] == "unknown"
        assert lane["active"] is False

    # DB is perfectly clean, yet unobservable lanes must not report healthy.
    problems, unknowns = _eval(lanes)
    assert problems == []
    assert unknowns
    assert any("rbac_denied" in unknown for unknown in unknowns)


def test_review3_session_memory_build_b_and_c_are_counted():
    lanes = _live_like_lanes()
    lanes["session-memory-build-b"] = _hand_lane("unknown", reason="rbac_denied")
    lanes["session-memory-build-c"] = _hand_lane(
        "stalled", reason="progress_stalled", active=True, last_progress=45
    )
    problems, unknowns = _eval(lanes)
    assert any("session-memory build-b" in unknown for unknown in unknowns)
    assert any("session-memory build-c stalled" in problem for problem in problems)


def test_review4_graph_dead_letter_is_problem_and_blocks_idle_exception():
    lanes = _live_like_lanes()
    problems, unknowns = _eval(lanes, graph_since=328, graph_dead=2)
    assert any("graph projection dead letters: 2" in problem for problem in problems)

    problems, unknowns = _eval(lanes, graph_since=328, graph_dead=0)
    assert problems == []
    assert unknowns == []


def test_review5_failed_only_backlog_blocks_graph_idle():
    # pending counts retryable failed rows, so a failed-only queue is not
    # the empty queue the graph idle exception requires.
    lanes = _live_like_lanes()
    lanes["pg-graph-outbox"] = _hand_lane(
        "idle", reason="cronjob_recent_success", progress_source="cronjob_completion", last_progress=2
    )
    problems, unknowns = _eval(lanes, graph_pending=3, graph_since=328)
    assert any("graph projection stalled" in problem for problem in problems)


def test_review5_transient_failed_with_fresh_completion_not_stalled():
    # Failed rows join pending, but elevation still requires the existing
    # backlog age/activity conditions: fresh completions mean the workers
    # are draining and the failed rows are mid-retry.
    lanes = _live_like_lanes()
    problems, unknowns = _eval(lanes, local_pending=3, local_since=1)
    assert problems == []
    assert unknowns == []


def test_review5_snapshot_sql_counts_failed_and_graph_dead_letter(monkeypatch):
    import sys
    import types

    captured = {}

    class FakeConn:
        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def execute(self, sql):
            captured.setdefault("sqls", []).append(sql)
            return self

        def fetchone(self):
            return (1, 0, 0, 1, 2, 0, 3, 60, 1)

        def rollback(self):
            pass

    fake_psycopg = types.SimpleNamespace(connect=lambda dsn: FakeConn())
    monkeypatch.setitem(sys.modules, "psycopg", fake_psycopg)
    monkeypatch.setenv("NEURON_LBRAIN_PGVECTOR_DSN", "postgresql://test.invalid/db")

    row = check._db_snapshot()
    assert row == (1, 0, 0, 1, 2, 0, 3, 60, 1)
    sql = captured["sqls"][-1]
    # Both outboxes: failed rows are unfinished backlog, graph dead letters
    # are aggregated separately and selected after graph.processing.
    assert sql.count("status IN ('queued','processing','failed')") == 2
    assert "count(*) FILTER (WHERE status = 'dead_letter')" in sql
    assert "graph.pending, graph.processing, graph.dead_letter, graph.since_done_min" in sql
