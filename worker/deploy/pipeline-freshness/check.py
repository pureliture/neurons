"""Pipeline freshness check. Exits non-zero when the neurons pipeline is stalled.

Two independent questions, two independent signals:

1. Pipeline stall (DB backlog + sub-batch progress)
   - local_embedding_outbox pending > 0 and no completion for OUTBOX_MAX_MIN
   - graph_projection_outbox pending > 0 and no completion for GRAPH_MAX_MIN
   - no new session chunk for CHUNK_MAX_HOURS while nothing is in flight
   - dead letters above DEAD_LETTER_MAX
   A pending backlog is NOT a stall while the lane's active Job is emitting real
   progress for the current pod: ``pipeline_progress.v1`` events are written per
   validated embedding HTTP batch (and per build stage), so heartbeat/lease
   liveness is never counted. A long legitimate job therefore stays healthy.

   CronJob lanes are the exception to the progress-only rule: they run for a
   few minutes every 1-5 minutes, so at almost any probe instant the only
   active Job is inside startup grace and no completed incarnation's logs are
   ever read; without another signal such a lane can never be observed
   progressing. A recent successful completion of the lane's own CronJob
   (latest succeeded Job ``completionTime``, falling back to the CronJob's
   ``status.lastSuccessfulTime``) is therefore accepted as progress evidence
   when it is within ``CRONJOB_SUCCESS_MAX_MIN``. This only fills the gaps
   where no progress evidence exists yet (no active Job, startup/pod grace,
   no progress signal): hard pod failures and every DB backlog/dead-letter/
   chunk rule still decide stalls, so a lane whose jobs succeed without
   draining a backlog, or whose data stops advancing, is still reported
   stalled. Startup grace is kept only when no recent-success evidence
   exists either.

2. Probe availability (separate UNKNOWN signal, PIPELINE_PROBE_MODE=probe)
   The Kubernetes API read itself can fail (RBAC 403, log GC, API outage) and an
   instrumented lane can run an image without progress events. Neither proves a
   stall, so they are reported as UNKNOWN instead of being called stalled or
   healthy. This mode skips the DB entirely and exits 3 when any lane is
   unobservable; the Prometheus UNKNOWN alert keys on this Job.

   Lanes whose image does not emit progress at all (graph outbox) are reported
   with state=unknown and coverage=none; they are not counted as covered and do
   not raise the UNKNOWN alert because the gap is static, not a new failure.

Exit codes: 0 healthy, 1 stalled (full mode) / unobservable (probe mode),
2 misconfigured, 3 unobservable (full mode reports it in JSON without exit 1).
Prints one JSON line with counts, fixed enums, and minute values only: no pod,
job, session, or payload identifiers.
"""

import json
import os
import re
import ssl
import sys
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone

OUTBOX_MAX_MIN = int(os.environ.get("PIPELINE_OUTBOX_MAX_MIN", "30"))
GRAPH_MAX_MIN = int(os.environ.get("PIPELINE_GRAPH_MAX_MIN", "30"))
CHUNK_MAX_HOURS = int(os.environ.get("PIPELINE_CHUNK_MAX_HOURS", "24"))
GRAPH_IDLE_MAX_MIN = int(os.environ.get("PIPELINE_GRAPH_IDLE_MAX_MIN", "120"))
DEAD_LETTER_MAX = int(os.environ.get("PIPELINE_DEAD_LETTER_MAX", "0"))

# A dead letter is only a live stall when the target still has no ready derived
# embedding for the *current* hashes. This mirrors
# PgVectorStore._retire_satisfied_local_dead_letters_on: a satisfied row has
# already been backfilled (or retired) and must not be reported as unresolved.
UNRESOLVED_DEAD_LETTER_CTE = """
dead AS (
  SELECT o.target_id, o.profile_id
  FROM local_embedding_outbox o
  WHERE o.status = 'dead_letter'
    AND NOT EXISTS (
      SELECT 1 FROM session_local_embeddings s
       WHERE o.target_type = 'session_chunk'
         AND s.chunk_id = o.target_id
         AND s.profile_id = o.profile_id
         AND s.state = 'ready'
         AND s.source_content_hash = o.source_content_hash
         AND s.input_hash = o.input_hash
    )
    AND NOT EXISTS (
      SELECT 1 FROM card_local_embeddings c
       WHERE o.target_type = 'memory_card'
         AND c.memory_id = o.target_id
         AND c.profile_id = o.profile_id
         AND c.state = 'ready'
         AND c.source_content_hash = o.source_content_hash
         AND c.input_hash = o.input_hash
    )
)"""

PROGRESS_MAX_MIN = int(os.environ.get("PIPELINE_PROGRESS_MAX_MIN", "15"))
# Freshness bound for CronJob completion evidence (latest succeeded Job).
# Kept separate from PROGRESS_MAX_MIN so the two signals can be tuned
# independently; both default to 15 minutes (3 missed 5-minute cycles).
CRONJOB_SUCCESS_MAX_MIN = int(os.environ.get("PIPELINE_CRONJOB_SUCCESS_MAX_MIN", "15"))
STARTUP_GRACE_MIN = int(os.environ.get("PIPELINE_STARTUP_GRACE_MIN", "5"))
LOG_TAIL_LINES = int(os.environ.get("PIPELINE_PROGRESS_TAIL_LINES", "200"))
LOG_LIMIT_BYTES = int(os.environ.get("PIPELINE_PROGRESS_LOG_LIMIT_BYTES", "262144"))
K8S_TIMEOUT_SECONDS = float(os.environ.get("PIPELINE_K8S_TIMEOUT_SECONDS", "10"))
PROBE_MODE = os.environ.get("PIPELINE_PROBE_MODE", "full").strip().lower()

PROGRESS_SCHEMA = "pipeline_progress.v1"
PROGRESS_STAGES = frozenset(
    {"selection", "materialization", "materialization_body", "projection", "embedding_batch"}
)
PROGRESS_REQUIRED_KEYS = frozenset({"schema_version", "stage", "done", "total"})
PROGRESS_ALLOWED_KEYS = PROGRESS_REQUIRED_KEYS | {"reason_code"}
PROGRESS_REASON_CODE = re.compile(r"^[a-z0-9_]{1,48}$")
PROGRESS_LINE = re.compile(r"^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.\d+)?(Z|[+-]\d{2}:\d{2}) ")

LANES = (
    {"name": "session-memory-build", "label": "neurons-session-memory-build", "cronjob": "neurons-session-memory-build", "instrumented": True},
    {"name": "session-memory-build-b", "label": "neurons-session-memory-build-b", "cronjob": "neurons-session-memory-build-b", "instrumented": True},
    {"name": "session-memory-build-c", "label": "neurons-session-memory-build-c", "cronjob": "neurons-session-memory-build-c", "instrumented": True},
    {"name": "embedding-outbox", "label": "neurons-embedding-outbox", "cronjob": "neurons-embedding-outbox", "instrumented": True},
    {"name": "pg-graph-outbox", "label": "neurons-pg-graph-outbox", "cronjob": "neurons-pg-graph-outbox", "instrumented": False},
)

STATE_HEALTHY_TEXT = {
    "idle": "idle",
    "starting": "starting",
    "progressing": "progressing",
    "stalled": "stalled",
    "unknown": "unknown",
}


def _raw_health_unavailable() -> dict:
    return {
        "schema_version": "neurons_raw_health.v1",
        "status": "unknown",
        "stage": None,
        "reason": "raw_health_unavailable",
        "localization": None,
        "observed_at": None,
        "tracking_status": "unknown",
        "tracking_reason": None,
        "candidate_verified": False,
        "stages": {},
        "interventions": {},
        "events": [],
        "incident_open": None,
        "action": {
            "owner": "pipeline_observer",
            "kind": "inspect_observation",
            "approval_required": False,
            "stage": None,
        },
        "recheck_stages": [],
        "post_action_verified": [],
    }


def _raw_health(now_epoch: int) -> dict | None:
    snapshot = os.environ.get("PIPELINE_RAW_HEALTH_SNAPSHOT")
    state_dir = os.environ.get("PIPELINE_RAW_HEALTH_STATE_DIR")
    if snapshot is None and state_dir is None:
        return None
    if not snapshot or not state_dir:
        return _raw_health_unavailable()
    try:
        from raw_health import run
    except Exception:
        return _raw_health_unavailable()
    try:
        return run(snapshot, state_dir, now_epoch)
    except Exception:
        return _raw_health_unavailable()


def _include_raw(payload, code, raw):
    if raw is not None:
        payload.update(derived_freshness_status=payload["status"], raw_health=raw)
        if raw["status"] == "stalled":
            payload["status"], code = "stalled", 1
        elif raw["status"] in ("unknown", "recovery_pending", "waiting") and payload["status"] == "healthy":
            payload["status"] = "unknown"  # preserve legacy non-stall exit; distinct raw state in JSON
    print(json.dumps(payload, sort_keys=True))
    return code


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _parse_ts(value):
    if not value:
        return None
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00")).astimezone(timezone.utc)
    except (TypeError, ValueError):
        return None


def _minutes_since(moment, now) -> int | None:
    if moment is None:
        return None
    return max(0, int((now - moment).total_seconds() // 60))


class ProbeError(Exception):
    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


class KubeClient:
    def __init__(self) -> None:
        self.base_url = (
            os.environ.get("KUBERNETES_API_URL", "https://kubernetes.default.svc").strip().rstrip("/")
        )
        self.namespace = (
            os.environ.get("KUBERNETES_NAMESPACE", "").strip() or self._service_account_namespace()
        )
        self.token_file = os.environ.get(
            "KUBERNETES_TOKEN_FILE", "/var/run/secrets/kubernetes.io/serviceaccount/token"
        )
        self.ca_file = os.environ.get(
            "KUBERNETES_CA_FILE", "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"
        )
        self._token = None

    @staticmethod
    def _service_account_namespace() -> str:
        try:
            with open("/var/run/secrets/kubernetes.io/serviceaccount/namespace", encoding="utf-8") as handle:
                return handle.read().strip() or "neurons"
        except OSError:
            return "neurons"

    def _auth_token(self) -> str:
        if self._token is None:
            try:
                with open(self.token_file, encoding="utf-8") as handle:
                    self._token = handle.read().strip()
            except OSError as exc:
                raise ProbeError("token_unavailable") from exc
            if not self._token:
                raise ProbeError("token_unavailable")
        return self._token

    def _open(self, path: str, params: dict | None = None):
        url = self.base_url + path
        if params:
            url += "?" + urllib.parse.urlencode(params)
        request = urllib.request.Request(
            url,
            headers={
                "Authorization": f"Bearer {self._auth_token()}",
                "Accept": "application/json",
            },
        )
        context = None
        if self.base_url.startswith("https://"):
            try:
                context = ssl.create_default_context(cafile=self.ca_file)
            except (OSError, ssl.SSLError) as exc:
                raise ProbeError("ca_unavailable") from exc
        try:
            return urllib.request.urlopen(request, timeout=K8S_TIMEOUT_SECONDS, context=context)
        except urllib.error.HTTPError as exc:
            if exc.code == 403:
                raise ProbeError("rbac_denied") from exc
            if exc.code == 404:
                raise ProbeError("not_found") from exc
            raise ProbeError("api_unavailable") from exc
        except (urllib.error.URLError, OSError, ssl.SSLError) as exc:
            raise ProbeError("api_unavailable") from exc

    def get_json(self, path: str, params: dict | None = None):
        with self._open(path, params) as response:
            try:
                return json.loads(response.read().decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise ProbeError("api_invalid_response") from exc

    def get_text(self, path: str, params: dict | None = None) -> str:
        with self._open(path, params) as response:
            try:
                return response.read().decode("utf-8", "replace")
            except OSError as exc:
                raise ProbeError("api_unavailable") from exc


def _lane_jobs(client: KubeClient, label: str) -> list[dict]:
    payload = client.get_json(
        f"/apis/batch/v1/namespaces/{urllib.parse.quote(client.namespace)}/jobs",
        {"labelSelector": f"app.kubernetes.io/name={label}"},
    )
    jobs = payload.get("items") if isinstance(payload, dict) else None
    if not isinstance(jobs, list):
        raise ProbeError("api_invalid_response")
    return [job for job in jobs if isinstance(job, dict)]


def _active_jobs(jobs: list[dict]) -> list[dict]:
    active = []
    for job in jobs:
        status = job.get("status") if isinstance(job, dict) else None
        if not isinstance(status, dict):
            continue
        if int(status.get("active") or 0) > 0:
            active.append(job)
    return active


def _job_completion_time(job: dict) -> datetime | None:
    """Completion moment of a succeeded Job, or None while it has not completed."""
    status = job.get("status") or {}
    if not isinstance(status, dict):
        return None
    completed = _parse_ts(status.get("completionTime"))
    if completed is not None:
        return completed
    for condition in status.get("conditions") or []:
        if (
            isinstance(condition, dict)
            and condition.get("type") == "Complete"
            and str(condition.get("status")) == "True"
        ):
            return _parse_ts(condition.get("lastTransitionTime"))
    return None


def _last_job_success(jobs: list[dict]) -> datetime | None:
    """Latest completion among the lane's retained succeeded Jobs.

    Retained history is bounded by the CronJob's successfulJobsHistoryLimit,
    which is exactly the recent window completion evidence cares about.
    """
    moments = []
    for job in jobs:
        status = job.get("status") or {}
        if not isinstance(status, dict) or int(status.get("succeeded") or 0) <= 0:
            continue
        moment = _job_completion_time(job)
        if moment is not None:
            moments.append(moment)
    return max(moments) if moments else None


def _cronjob_last_success(client: KubeClient, cronjob_name: str) -> datetime | None:
    """CronJob ``status.lastSuccessfulTime`` as a fallback completion signal.

    The jobs list above is the primary source (the checker's RBAC already
    allows it). The CronJob object may be unreadable (no cronjobs RBAC grant
    yet, or a lane whose CronJob does not exist): that must degrade to "no
    fallback evidence", never to a lane failure, so ProbeError is swallowed
    here and the existing progress/grace/idle paths decide.
    """
    try:
        payload = client.get_json(
            f"/apis/batch/v1/namespaces/{urllib.parse.quote(client.namespace)}"
            f"/cronjobs/{urllib.parse.quote(cronjob_name)}"
        )
    except ProbeError:
        return None
    if not isinstance(payload, dict):
        return None
    status = payload.get("status") or {}
    if not isinstance(status, dict):
        return None
    return _parse_ts(status.get("lastSuccessfulTime"))


def _success_fresh(lane: dict) -> bool:
    """True when the lane carries fresh CronJob-completion progress evidence."""
    if lane.get("progress_source") != "cronjob_completion":
        return False
    age = lane.get("last_progress_minutes")
    return isinstance(age, int) and not isinstance(age, bool) and age <= CRONJOB_SUCCESS_MAX_MIN


def _job_identity(job: dict) -> tuple[datetime | None, str]:
    metadata = job.get("metadata") or {}
    status = job.get("status") or {}
    return _parse_ts(status.get("startTime")), str(metadata.get("name") or "")


def _pods_for_job(client: KubeClient, job_name: str) -> list[dict]:
    payload = client.get_json(
        f"/api/v1/namespaces/{urllib.parse.quote(client.namespace)}/pods",
        {"labelSelector": f"job-name={job_name}"},
    )
    pods = payload.get("items") if isinstance(payload, dict) else None
    if not isinstance(pods, list):
        raise ProbeError("api_invalid_response")
    return [pod for pod in pods if isinstance(pod, dict)]


def _pod_started(pod: dict) -> datetime | None:
    status = pod.get("status") or {}
    return _parse_ts(status.get("startTime"))


def _pod_owned_by(pod: dict, job_uid: str) -> bool:
    refs = (pod.get("metadata") or {}).get("ownerReferences") or []
    return any(
        isinstance(ref, dict) and ref.get("kind") == "Job" and ref.get("uid") == job_uid
        for ref in refs
    )


def _pod_phase(pod: dict) -> str:
    status = pod.get("status") or {}
    return str(status.get("phase") or "Unknown")


def _progress_events(log_text: str) -> tuple[int, datetime | None]:
    count = 0
    last = None
    for line in log_text.splitlines():
        if PROGRESS_SCHEMA not in line:
            continue
        marker = PROGRESS_LINE.match(line)
        if marker is None:
            continue
        try:
            event = json.loads(line[marker.end():])
        except json.JSONDecodeError:
            continue
        if not isinstance(event, dict):
            continue
        keys = set(event)
        if not PROGRESS_REQUIRED_KEYS.issubset(keys) or keys - PROGRESS_ALLOWED_KEYS:
            continue
        if event.get("schema_version") != PROGRESS_SCHEMA:
            continue
        if event.get("stage") not in PROGRESS_STAGES:
            continue
        reason_code = event.get("reason_code")
        if reason_code is not None and (
            not isinstance(reason_code, str) or PROGRESS_REASON_CODE.fullmatch(reason_code) is None
        ):
            continue
        counters = [event.get("done"), event.get("total")]
        if any(isinstance(value, bool) or not isinstance(value, int) or value < 0 for value in counters):
            continue
        moment = _parse_ts(marker.group(1) + marker.group(2))
        if moment is None:
            continue
        count += 1
        if last is None or moment > last:
            last = moment
    return count, last


def probe_lane(client: KubeClient, lane: dict, now: datetime) -> dict:
    """Observe one lane's active Job and its bounded recent progress."""

    result = {
        "active": False,
        "state": "idle",
        "pod_phase": "none",
        "job_age_minutes": None,
        "last_progress_minutes": None,
        "progress_events": 0,
        "progress_source": None,
        "cronjob_last_success_minutes": None,
        "coverage": "progress_events" if lane["instrumented"] else "none",
        "reason": "no_active_job",
    }

    def _apply_cronjob_success(state: str) -> None:
        # Recent succeeded Job completion is the lane's progress evidence;
        # last_progress_minutes therefore carries the completion age.
        result.update(
            state=state,
            reason="cronjob_recent_success",
            coverage="cronjob_completion",
            progress_source="cronjob_completion",
        )
        result["last_progress_minutes"] = result["cronjob_last_success_minutes"]

    try:
        all_jobs = _lane_jobs(client, lane["label"])
        success_moment = _last_job_success(all_jobs)
        if success_moment is None:
            success_moment = _cronjob_last_success(client, lane.get("cronjob") or lane["label"])
        success_age = _minutes_since(success_moment, now)
        result["cronjob_last_success_minutes"] = success_age
        success_fresh = success_age is not None and success_age <= CRONJOB_SUCCESS_MAX_MIN

        jobs = _active_jobs(all_jobs)
        if not jobs:
            if success_fresh:
                _apply_cronjob_success("idle")
            return result
        jobs.sort(key=lambda job: _job_identity(job)[0] or datetime.min.replace(tzinfo=timezone.utc))
        started, job_name = _job_identity(jobs[-1])
        job_age = _minutes_since(started, now)
        result["active"] = True
        result["job_age_minutes"] = job_age
        if job_age is not None and job_age < STARTUP_GRACE_MIN:
            if success_fresh:
                # A short CronJob incarnation is always inside grace at probe
                # time; the previous incarnation's success is the evidence.
                _apply_cronjob_success("progressing")
            else:
                result.update(state="starting", reason="startup_grace")
            return result

        pods = _pods_for_job(client, job_name)
        job_uid = str(((jobs[-1].get("metadata") or {}).get("uid")) or "")
        if job_uid and any(
            ((pod.get("metadata") or {}).get("ownerReferences") or []) for pod in pods
        ):
            # Owner check when the API reports ownerReferences: a label alone
            # cannot distinguish a foreign pod reusing the same job-name.
            pods = [pod for pod in pods if _pod_owned_by(pod, job_uid)]
        if not pods:
            result.update(state="unknown", reason="pod_missing")
            return result
        pods.sort(key=lambda pod: _pod_started(pod) or datetime.min.replace(tzinfo=timezone.utc))
        pod = pods[-1]
        phase = _pod_phase(pod)
        result["pod_phase"] = phase
        started_pod = _pod_started(pod)
        pod_age = _minutes_since(started_pod, now)
        if phase == "Pending":
            if pod_age is not None and pod_age < STARTUP_GRACE_MIN:
                if success_fresh:
                    _apply_cronjob_success("progressing")
                else:
                    result.update(state="starting", reason="pod_starting")
            else:
                result.update(state="unknown", reason="pod_pending")
            return result
        if phase not in {"Running", "Succeeded"}:
            result.update(state="unknown", reason="pod_not_running")
            return result
        if pod_age is not None and pod_age < STARTUP_GRACE_MIN:
            # A fresh container after a retry gets the same grace as a fresh Job.
            if success_fresh:
                _apply_cronjob_success("progressing")
            else:
                result.update(state="starting", reason="pod_starting")
            return result

        container = ""
        containers = ((pod.get("spec") or {}).get("containers") or [])
        if containers:
            container = str(containers[0].get("name") or "")
        params = {
            "tailLines": str(LOG_TAIL_LINES),
            "limitBytes": str(LOG_LIMIT_BYTES),
            "timestamps": "true",
        }
        if container:
            params["container"] = container
        log_text = client.get_text(
            f"/api/v1/namespaces/{urllib.parse.quote(client.namespace)}"
            f"/pods/{urllib.parse.quote(str((pod.get('metadata') or {}).get('name') or ''))}/log",
            params,
        )
        count, last = _progress_events(log_text)
        result["progress_events"] = count
        if count:
            age = _minutes_since(last, now)
            result["last_progress_minutes"] = age
            result["progress_source"] = "progress_events"
            if age is not None and age <= PROGRESS_MAX_MIN:
                result.update(state="progressing", reason="progress_advancing")
            else:
                result.update(state="stalled", reason="progress_stalled")
            return result
        if success_fresh:
            _apply_cronjob_success("progressing")
        elif lane["instrumented"]:
            result.update(state="unknown", reason="no_progress_signal")
        else:
            result.update(state="unknown", reason="not_instrumented")
        return result
    except ProbeError as exc:
        result.update(state="unknown", reason=exc.reason)
        return result


def collect_k8s(now: datetime) -> dict:
    client = KubeClient()
    return {lane["name"]: probe_lane(client, lane, now) for lane in LANES}


def _lane(lanes: dict, name: str) -> dict:
    return lanes.get(name) or {"state": "unknown", "reason": "lane_missing"}


_LANE_LABELS = {
    "session-memory-build": "session-memory build",
    "session-memory-build-b": "session-memory build-b",
    "session-memory-build-c": "session-memory build-c",
    "embedding-outbox": "embedding outbox",
    "pg-graph-outbox": "pg-graph-outbox",
}


def evaluate(lanes: dict, *, local_pending, local_processing, local_dead, local_since,
             graph_pending, graph_processing, graph_since, chunk_age, graph_dead=0):
    problems = []
    unknowns = []
    unknown_noted: set[str] = set()

    def _note_unknown(name: str, message: str) -> None:
        # One unknown entry per lane: the specific backlog message wins when
        # it is noted first, the generic observability sweep fills the rest.
        if name not in unknown_noted:
            unknown_noted.add(name)
            unknowns.append(message)

    # Backlog/staleness rules. A succeeded CronJob is weak evidence: it proves
    # the container exited 0, not that queue rows completed. So a stall-aged
    # backlog is a problem even when the lane looks "progressing" on CronJob
    # completion evidence alone. Lanes emitting real progress events keep the
    # original semantics (events are per-batch completion evidence; a DB
    # completion would be written for the same batch).
    local_state = _lane(lanes, "embedding-outbox")
    local_stall = bool(local_pending) and (
        local_since is None or local_since > OUTBOX_MAX_MIN
    )
    if local_stall and local_state["state"] == "idle" and not _success_fresh(local_state):
        # No active consumer and no completion: the queue is not being drained.
        problems.append(
            f"embedding outbox stalled: {local_pending} pending, last completion {local_since}m ago"
        )
    elif local_stall and local_state["state"] == "unknown":
        _note_unknown(
            "embedding-outbox",
            f"embedding outbox backlog {local_pending} pending but progress unobservable "
            f"({local_state.get('reason')})",
        )
    elif local_stall and _success_fresh(local_state):
        # Jobs succeed but completions stopped: succeeding is not draining.
        problems.append(
            f"embedding outbox stalled: {local_pending} pending, last completion {local_since}m ago "
            f"(CronJob succeeding but not draining)"
        )

    graph_state = _lane(lanes, "pg-graph-outbox")
    graph_stall = bool(graph_pending) and (graph_since is None or graph_since > GRAPH_MAX_MIN)
    if graph_stall:
        if _success_fresh(graph_state):
            # Same weak-evidence rule as embedding: per-minute successes with
            # no DB completion for GRAPH_MAX_MIN are not draining the queue.
            problems.append(
                f"graph projection stalled: {graph_pending} pending, last completion {graph_since}m ago "
                f"(CronJob succeeding but not draining)"
            )
        elif graph_state["state"] == "starting" or graph_state["active"]:
            # Active Job: progress is not instrumented for this lane, so the
            # completion counter alone cannot prove a stall. The active Job's
            # deadline and the idle rule below bound how long this can hide.
            pass
        elif graph_state["state"] == "unknown":
            _note_unknown(
                "pg-graph-outbox",
                f"graph outbox backlog {graph_pending} pending but progress unobservable "
                f"({graph_state.get('reason')})",
            )
        else:
            problems.append(
                f"graph projection stalled: {graph_pending} pending, last completion {graph_since}m ago"
            )

    # A dead consumer or producer leaves the queue empty (or rows claimed but never
    # finished), so backlog alone cannot prove the lane is alive. Only count a
    # claimed row as liveness when a Job is actually active; progress events decide
    # whether an instrumented lane advances.
    graph_active = bool(graph_state.get("active"))
    if graph_since is not None and graph_since > GRAPH_IDLE_MAX_MIN:
        if (
            _success_fresh(graph_state)
            and not graph_pending
            and not graph_processing
            and not graph_dead
        ):
            # Consumer CronJob keeps succeeding, the queue is empty and
            # nothing dead-lettered: no completion timestamp exists to
            # refresh precisely because there was nothing to complete. That
            # is genuine idle, not a stall. A non-empty backlog (including
            # retryable failed rows, counted in pending) still falls through.
            pass
        elif graph_active and int(graph_processing or 0) > 0:
            pass  # active Job owns claimed rows; its deadline bounds this window
        elif graph_active:
            _note_unknown(
                "pg-graph-outbox",
                f"graph outbox active with no claimed row and no completion for {graph_since}m",
            )
        else:
            problems.append(
                f"graph projection idle: no completion for {graph_since}m (pending {graph_pending})"
            )

    if local_dead > DEAD_LETTER_MAX:
        problems.append(f"embedding dead letters: {local_dead} items gave up retrying")
    if graph_dead > DEAD_LETTER_MAX:
        problems.append(f"graph projection dead letters: {graph_dead} items gave up retrying")
    if chunk_age is not None and chunk_age > CHUNK_MAX_HOURS * 60 and not local_pending and not graph_pending:
        problems.append(f"no new chunk for {chunk_age // 60}h (idle or upstream stall)")

    # Direct observation sweep over EVERY probed lane (including
    # session-memory-build-b/c): a lane whose progress stopped is a stall
    # even with no DB backlog, and an unobservable lane is UNKNOWN. This
    # counts unknown lanes with no active Job too (e.g. the jobs-list API
    # failed before any Job could be observed): "no active job seen" must
    # never be conflated with "observably idle", so an all-lanes API outage
    # with a healthy DB still cannot report healthy.
    for name, lane in lanes.items():
        label = _LANE_LABELS.get(name, name)
        if lane.get("state") == "unknown":
            active_note = "active but progress unobservable" if lane.get("active") else (
                "progress unobservable (no active job observed)"
            )
            _note_unknown(name, f"{label} {active_note} ({lane.get('reason')})")
        if lane.get("state") == "stalled":
            backlog = ""
            if name == "embedding-outbox" and local_pending:
                backlog = f", {local_pending} pending"
            problems.append(
                f"{label} stalled: no sub-batch progress for "
                f"{lane.get('last_progress_minutes')}m{backlog}"
            )

    return problems, unknowns


def _db_snapshot():
    import psycopg

    DSN = os.environ.get("NEURON_LEDGER_PG_DSN") or os.environ.get("NEURON_LBRAIN_PGVECTOR_DSN")
    if not DSN:
        return None
    # "pending" counts every unfinished row of both outboxes, matching the
    # store's own claim sets (PgVectorStore claim queries use
    # status IN ('queued','processing','failed')): failed rows are retryable
    # and get re-claimed by the workers, so they are backlog, not terminal.
    # They only become problems through the existing backlog+age/activity
    # rules in evaluate(), so a transient failed row ahead of a fresh
    # completion does not stall the report by itself. Graph dead letters
    # have no satisfied-retirement path (unlike local_embedding_outbox), so
    # the raw status='dead_letter' count is the unresolved count.
    SQL = f"""
    WITH {UNRESOLVED_DEAD_LETTER_CTE}, local AS (
      SELECT
        count(*) FILTER (WHERE status IN ('queued','processing','failed'))           AS pending,
        count(*) FILTER (WHERE status = 'processing')                                AS processing,
        (SELECT count(*) FROM dead)                                                   AS dead_letter,
        round(extract(epoch from (now() - max(updated_at) FILTER (WHERE status='completed')))/60)::bigint
                                                                                      AS since_done_min
      FROM local_embedding_outbox
    ), graph AS (
      SELECT
        count(*) FILTER (WHERE status IN ('queued','processing','failed'))           AS pending,
        count(*) FILTER (WHERE status = 'processing')                                AS processing,
        count(*) FILTER (WHERE status = 'dead_letter')                               AS dead_letter,
        round(extract(epoch from (now() - max(updated_at) FILTER (WHERE status='completed')))/60)::bigint
                                                                                      AS since_done_min
      FROM graph_projection_outbox
    ), chunks AS (
      SELECT round(extract(epoch from (now() - max(created_at)))/60)::bigint AS age_min
      FROM session_memory_chunks
    )
    SELECT local.pending, local.processing, local.dead_letter, local.since_done_min,
           graph.pending, graph.processing, graph.dead_letter, graph.since_done_min, chunks.age_min
    FROM local, graph, chunks
    """
    with psycopg.connect(DSN) as c:
        c.execute("BEGIN READ ONLY")
        c.execute("SET LOCAL statement_timeout='15s'")
        row = c.execute(SQL).fetchone()
        c.rollback()
    return row


def main() -> int:
    now = _now()
    raw = None if PROBE_MODE == "probe" else _raw_health(int(now.timestamp()))
    try:
        lanes = collect_k8s(now)
    except Exception:
        if raw is None:
            raise
        return _include_raw({"status": "unknown", "reason": "derived_observation_unavailable"}, 3, raw)

    if PROBE_MODE == "probe":
        unobservable = []
        for name, state in lanes.items():
            reason = state.get("reason")
            if state.get("state") == "unknown" and reason != "not_instrumented":
                unobservable.append(
                    f"{name}: progress unobservable ({reason})"
                )
        status = "unobservable" if unobservable else "healthy"
        print(json.dumps({
            "schema_version": "neurons_pipeline_freshness.v1",
            "mode": "probe",
            "status": status,
            "lanes": lanes,
            "problems": unobservable,
        }, sort_keys=True))
        return 1 if unobservable else 0

    try:
        snapshot = _db_snapshot()
    except Exception:
        if raw is None:
            raise
        return _include_raw({"status": "unknown", "reason": "derived_observation_unavailable"}, 3, raw)
    if snapshot is None:
        return _include_raw({"status": "misconfigured", "reason": "no postgres dsn"}, 2, raw)
    local_pending, local_processing, local_dead, local_since, graph_pending, graph_processing, graph_dead, graph_since, chunk_age = snapshot

    problems, unknowns = evaluate(
        lanes,
        local_pending=local_pending,
        local_processing=local_processing,
        local_dead=local_dead,
        local_since=local_since,
        graph_pending=graph_pending,
        graph_processing=graph_processing,
        graph_dead=graph_dead,
        graph_since=graph_since,
        chunk_age=chunk_age,
    )
    status = "stalled" if problems else ("unknown" if unknowns else "healthy")
    payload = {
        "schema_version": "neurons_pipeline_freshness.v1",
        "status": status,
        "chunk_age_minutes": chunk_age,
        "local_pending": local_pending,
        "local_processing": local_processing,
        "local_dead_letters": local_dead,
        "local_since_completion_minutes": local_since,
        "graph_pending": graph_pending,
        "graph_processing": graph_processing,
        "graph_dead_letters": graph_dead,
        "graph_since_completion_minutes": graph_since,
        "lanes": lanes,
        "problems": problems,
        "unknowns": unknowns,
    }
    return _include_raw(payload, 1 if problems else 0, raw)


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:  # fail closed: never report healthy on an internal error
        print(json.dumps({"status": "unknown", "reason": type(exc).__name__}, sort_keys=True))
        sys.exit(3)
