"""Lease heartbeat and stale-fence behavior for the graph projection outbox worker.

Synthetic jobs/fakes only. No DB, network, Neo4j, or production data. These
tests cover the PG outbox ownership lane only; writer-side Neo4j idempotence
is a separate contract.
"""

from __future__ import annotations

from dataclasses import replace
import threading
import time

from agent_knowledge.postgres_store.outbox_worker import GraphProjectionWorker
from agent_knowledge.postgres_store.pgvector_store import GraphOutboxJob


def _payload(source_id: str = "card-1", revision: str = "sha256:" + "c" * 64) -> dict:
    return {
        "source_type": "memory_card",
        "source_id": source_id,
        "source_revision": revision,
        "content_hash": revision,
        "authority_memory_id": source_id,
        "project": "neurons",
        "card_type": "decision",
        "title": "Title",
        "summary": "Summary",
        "typed_payload": {"rule": "Rule"},
        "lifecycle_state": "accepted",
        "currentness": "current",
    }


def _job(projection_id: int, fencing_token: int, *, source_id: str | None = None) -> GraphOutboxJob:
    source = source_id or f"card-{projection_id}"
    payload = _payload(source)
    return GraphOutboxJob(
        projection_id=projection_id,
        source_type="memory_card",
        source_id=source,
        source_revision=payload["source_revision"],
        content_hash=payload["content_hash"],
        episode_payload=payload,
        status="processing",
        fencing_token=fencing_token,
    )


class _LeaseStore:
    _UNSET = object()

    def __init__(self, jobs, *, renew=True, renew_raises=False, renew_result=_UNSET):
        self._jobs = list(jobs)
        self.renew = renew
        self.renew_raises = renew_raises
        self.renew_result = renew_result
        self.renewals: list[dict] = []
        self.completions: list[dict] = []
        self.failures: list[dict] = []
        self.claims: list[dict] = []
        self._lock = threading.Lock()

    def claim_graph_projection_leases(self, **kwargs):
        self.claims.append(dict(kwargs))
        jobs, self._jobs = self._jobs, []
        return jobs

    def renew_graph_projection_lease(self, **kwargs):
        with self._lock:
            self.renewals.append(dict(kwargs))
        if self.renew_raises:
            raise RuntimeError("synthetic db down")
        if self.renew_result is not self._UNSET:
            return self.renew_result
        return self.renew

    def mark_graph_projection_completed(self, **kwargs):
        with self._lock:
            self.completions.append(dict(kwargs))

    def mark_graph_projection_failed(self, **kwargs):
        with self._lock:
            self.failures.append(dict(kwargs))


class _Adapter:
    def __init__(self, *, seconds: float = 0.0, outcome: str = "inserted"):
        self.seconds = seconds
        self.outcome = outcome
        self.calls = []

    def upsert_episode(self, episode):
        self.calls.append(episode)
        if self.seconds:
            time.sleep(self.seconds)
        return self.outcome


def _worker(store, adapter, *, lease_seconds=1) -> GraphProjectionWorker:
    return GraphProjectionWorker(
        store=store,
        graph_adapter=adapter,
        batch_size=1,
        lease_seconds=lease_seconds,
        poll_interval_seconds=0.01,
    )


def test_heartbeat_renews_lease_during_slow_graph_upsert():
    job = _job(1, 7)
    store = _LeaseStore([job])
    adapter = _Adapter(seconds=0.8)
    worker = _worker(store, adapter, lease_seconds=1)

    worker.run_once()

    assert worker.last_batch_completed == 1
    assert store.completions and store.completions[0]["fencing_token"] == 7
    assert store.renewals, "slow graph upsert must renew its projection lease"
    assert all(r["projection_id"] == 1 and r["fencing_token"] == 7 for r in store.renewals)
    assert all(r["worker_id"] == worker.worker_id for r in store.renewals)


def test_heartbeat_renews_waiting_jobs_in_the_same_claimed_batch():
    jobs = [_job(1, 7), _job(2, 8)]
    store = _LeaseStore(jobs)
    adapter = _Adapter(seconds=0.7)
    worker = GraphProjectionWorker(
        store=store,
        graph_adapter=adapter,
        batch_size=2,
        lease_seconds=0.6,
        poll_interval_seconds=0.01,
    )

    worker.run_once()

    assert {r["projection_id"] for r in store.renewals} == {1, 2}
    assert worker.last_batch_completed == 2


def test_lease_contention_keeps_processing():
    job = _job(1, 7)
    store = _LeaseStore([job], renew_result=None)
    worker = _worker(store, _Adapter(seconds=0.6), lease_seconds=0.6)

    worker.run_once()

    assert store.renewals
    assert store.completions
    assert worker.last_batch_stale == 0
    assert worker.last_batch_completed == 1


def test_lost_lease_skips_completion_ack():
    job = _job(1, 7)
    store = _LeaseStore([job], renew=False)
    worker = _worker(store, _Adapter(seconds=0.6), lease_seconds=0.6)

    worker.run_once()

    assert store.renewals
    assert store.completions == []
    assert store.failures == []
    assert worker.last_batch_stale == 1
    assert worker.last_batch_failed == 0


def test_transient_renew_error_keeps_processing():
    job = _job(1, 7)
    store = _LeaseStore([job], renew_raises=True)
    worker = _worker(store, _Adapter(seconds=0.4), lease_seconds=0.6)

    worker.run_once()

    assert store.completions
    assert worker.last_batch_completed == 1
    assert worker.last_batch_failed == 0


def test_heartbeat_stops_after_run_once():
    job = _job(1, 7)
    store = _LeaseStore([job])
    worker = _worker(store, _Adapter(seconds=0.25), lease_seconds=0.6)

    worker.run_once()
    count = len(store.renewals)
    time.sleep(0.9)

    assert len(store.renewals) == count


class _RaceStore:
    """Stateful lease/fencing model used to exercise two-worker races."""

    def __init__(self, jobs, *, deny_renew_for: str | None = None):
        self._lock = threading.Lock()
        self._rows = {
            job.projection_id: {
                "job": job,
                "status": "queued",
                "token": 0,
                "worker": None,
                "lease_until": 0.0,
            }
            for job in jobs
        }
        self._deny_renew_for = deny_renew_for
        self.completions: list[dict] = []
        self.claims: list[dict] = []
        self.renewals: list[dict] = []

    def claim_graph_projection_leases(self, *, worker_id, batch_size, lease_seconds, **_kwargs):
        now = time.monotonic()
        claimed = []
        with self._lock:
            for row in self._rows.values():
                if len(claimed) >= batch_size:
                    break
                claimable = row["status"] == "queued" or (
                    row["status"] == "processing" and row["lease_until"] < now
                )
                if not claimable:
                    continue
                row["status"] = "processing"
                row["token"] += 1
                row["worker"] = worker_id
                row["lease_until"] = now + lease_seconds
                claimed.append(
                    replace(
                        row["job"],
                        status="processing",
                        fencing_token=row["token"],
                        worker_id=worker_id,
                    )
                )
                self.claims.append({"worker_id": worker_id, "projection_id": row["job"].projection_id})
        return claimed

    def renew_graph_projection_lease(self, *, projection_id, worker_id, fencing_token, lease_seconds):
        renewed = False
        if worker_id != self._deny_renew_for:
            with self._lock:
                row = self._rows[projection_id]
                if (
                    row["status"] == "processing"
                    and row["worker"] == worker_id
                    and row["token"] == fencing_token
                    and row["lease_until"] > time.monotonic()
                ):
                    row["lease_until"] = time.monotonic() + lease_seconds
                    renewed = True
        self.renewals.append({"worker_id": worker_id, "projection_id": projection_id, "renewed": renewed})
        return renewed

    def mark_graph_projection_completed(self, *, projection_id, worker_id, fencing_token):
        with self._lock:
            row = self._rows[projection_id]
            if (
                row["status"] == "processing"
                and row["worker"] == worker_id
                and row["token"] == fencing_token
                and row["lease_until"] > time.monotonic()
            ):
                row["status"] = "completed"
                self.completions.append({"projection_id": projection_id, "worker": worker_id})
                return
            raise ValueError("graph projection job not owned")

    def mark_graph_projection_failed(self, **_kwargs):
        return None

    def status(self, projection_id):
        with self._lock:
            return self._rows[projection_id]["status"]

    def lease_until(self, projection_id):
        with self._lock:
            return self._rows[projection_id]["lease_until"]


def _wait_for(condition, *, timeout=2.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if condition():
            return
        time.sleep(0.01)
    raise AssertionError("condition was not met before timeout")


def test_active_projection_lease_blocks_second_worker_claim():
    job = _job(1, 1)
    store = _RaceStore([job])
    released = threading.Event()

    class SlowAdapter:
        def upsert_episode(self, _episode):
            released.set()
            time.sleep(1.2)
            return "inserted"

    worker_a = _worker(store, SlowAdapter(), lease_seconds=1)
    worker_b = _worker(store, _Adapter(), lease_seconds=1)
    thread = threading.Thread(target=worker_a.run_once)
    thread.start()
    assert released.wait(1.0)
    _wait_for(
        lambda: any(
            renewal["worker_id"] == worker_a.worker_id and renewal["renewed"]
            for renewal in store.renewals
        )
    )

    attempts_b = worker_b.run_once()

    thread.join(timeout=3)
    assert attempts_b == 0
    assert worker_a.last_batch_completed == 1
    assert store.status(1) == "completed"
    assert store.completions == [{"projection_id": 1, "worker": worker_a.worker_id}]


def test_expired_projection_lease_is_reclaimed_and_stale_worker_skips_ack():
    job = _job(1, 1)
    store = _RaceStore([job])
    worker_a = _worker(store, _Adapter(seconds=1.6), lease_seconds=1)
    store._deny_renew_for = worker_a.worker_id
    worker_b = _worker(store, _Adapter(), lease_seconds=1)
    thread = threading.Thread(target=worker_a.run_once)
    thread.start()
    _wait_for(lambda: 0 < store.lease_until(1) < time.monotonic())

    worker_b.run_once()
    thread.join(timeout=3)

    assert store.status(1) == "completed"
    assert store.completions == [{"projection_id": 1, "worker": worker_b.worker_id}]
    assert worker_a.last_batch_stale == 1
    assert worker_a.last_batch_completed == 0


def test_terminal_projection_failure_is_marked_non_retryable():
    job = _job(1, 7)
    job.episode_payload["content_hash"] = "sha256:" + "d" * 64
    store = _LeaseStore([job], renew_result=None)
    worker = _worker(store, _Adapter(), lease_seconds=1)

    worker.run_once()

    assert store.failures
    assert store.failures[0]["retryable"] is False
    assert store.failures[0]["fencing_token"] == 7
    assert store.completions == []


def test_transient_projection_failure_is_marked_retryable():
    job = _job(1, 7)
    store = _LeaseStore([job], renew_result=None)

    class DownAdapter:
        def upsert_episode(self, _episode):
            raise ConnectionError("synthetic graph down")

    worker = _worker(store, DownAdapter(), lease_seconds=1)
    worker.run_once()

    assert store.claims[0]["max_retries"] == worker.max_retries
    assert store.failures
    assert store.failures[0]["retryable"] is True
    assert store.failures[0]["error_message"] == "ConnectionError"


def test_lost_lease_skips_failure_ack():
    job = _job(1, 7)
    store = _LeaseStore([job], renew=False)

    class SlowDownAdapter:
        def upsert_episode(self, _episode):
            time.sleep(0.6)
            raise ConnectionError("synthetic graph down")

    worker = _worker(store, SlowDownAdapter(), lease_seconds=0.6)
    worker.run_once()

    assert store.renewals
    assert store.failures == []
    assert store.completions == []
    assert worker.last_batch_stale == 1
    assert worker.last_batch_failed == 0
