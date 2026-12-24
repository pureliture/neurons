"""Server-side consume→deliver→state worker, reusing agent-knowledge.

This Python worker reuses the existing agent-knowledge ingest pipeline
(``document_from_ingress_payload`` + ``IndexAdapter``) and owns server-volume
state, driven by a NATS JetStream consumer.

SAFETY (critical): the live stream ``RAG_INGRESS_QUEUE`` uses ``WorkQueue``
retention, which forbids a second overlapping consumer. The default mode is
therefore the isolated shadow stream (``RAG_INGRESS_SHADOW`` / subject
``rag.shadow.>``). Consuming the live stream is an explicit opt-in: selecting
``RAG_INGRESS_QUEUE`` must be paired with ``allow_live`` (or
``ALLOW_LIVE_QUEUE=1`` for the CLI), and the worker then only binds to the
existing durable consumer after validating stream, subject, ack policy, and
``max_deliver`` configuration. It never creates or modifies the live stream or
consumer; missing permissions, a missing consumer, or configuration drift fail
closed.

Modes:
  - ``process`` : process one in-memory payload (used by the local dry-run / smoke).
  - ``consume`` : async NATS JetStream loop; isolated shadow by default, live only
    through the opt-in described above.

Delivery is gated by ``deliver``: in shadow/parallel observation it is False
(record state only). Live delivery additionally requires the deployment's
explicit delivery opt-in and uses the canonical CouchDB delivery path.
"""
from __future__ import annotations

import json
import os
import sqlite3
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timezone
from itertools import count
from pathlib import Path
from typing import Callable, Mapping

from .couchdb_delivery_backend import CouchDBDeliveryBackend
from .delivery_executor import DeliveryExecutor
from .index_adapter import IndexAdapter
from .server_runtime import (
    apply_server_redaction,
    document_from_ingress_payload,
    normalize_ingest_job_payload,
    public_ingress_leak_violations,
)
from .state_db import RAGIngressStateDB
from .state_sink import StateDBIngressSink
from .couchdb_delivery_backend import _payload_has_pi_wire, _wire_payload_is_conservatively_redacted
from ..couchdb_source.document_model import PiSourceStreamRejected, validate_pi_source_stream
# Fixed producer reason codes for a redaction failure. The validator reports
# them as wire rejections; the ingress status must still name redaction so the
# two fail-closed paths stay distinguishable in state and reports.
_PI_WIRE_REDACTION_REASONS = frozenset(
    {"pi_source_leak_blocked", "pi_source_redaction_not_fixed_point"}
)

SHADOW_LOG_DDL = """
CREATE TABLE IF NOT EXISTS shadow_ingest_log (
    idempotency_key TEXT PRIMARY KEY,
    content_hash    TEXT NOT NULL,
    document_kind   TEXT NOT NULL,
    target_profile  TEXT NOT NULL,
    status          TEXT NOT NULL,
    dataset_ref     TEXT DEFAULT '',
    document_ref    TEXT DEFAULT '',
    delivered       INTEGER NOT NULL DEFAULT 0,
    recorded_at     TEXT NOT NULL,
    updated_at      TEXT NOT NULL
);
"""

_DELIVERY_BACKEND_COUCHDB = "couchdb"
_DELIVERY_BACKENDS = frozenset({_DELIVERY_BACKEND_COUCHDB})


@dataclass
class ShadowResult:
    status: str
    idempotency_key: str
    content_hash_present: bool
    delivered: bool
    dataset_ref: str = ""
    document_ref: str = ""


class DeliveryDeferred(RuntimeError):
    """Canonical state, not broker redelivery count, owns the retry deadline."""

    def __init__(self, *, job_id: str, next_retry_at: str):
        super().__init__("canonical_delivery_deferred")
        self.job_id = job_id
        self.next_retry_at = next_retry_at

    def delay_seconds(self) -> float:
        deadline = datetime.fromisoformat(self.next_retry_at)
        return max((deadline - datetime.now(timezone.utc)).total_seconds(), 0.01)


class IngestStateStore:
    """Legacy observer SQLite plus an explicit, lazy canonical-state mode.

    The default remains the legacy observer contract: it creates only
    the legacy SQLite parent/table.  CouchDB delivery opts in with
    ``canonical_state=True``; its state DB is created only on first access so the
    strict private-parent check is confined to that mode.
    """

    def __init__(self, path: Path | str, *, canonical_state: bool = False):
        self.path = Path(path)
        self._canonical_state = canonical_state
        self._state_db: RAGIngressStateDB | None = None
        if not canonical_state:
            self.path.parent.mkdir(parents=True, exist_ok=True)

    @property
    def state_db(self) -> RAGIngressStateDB:
        if not self._canonical_state:
            raise RuntimeError("canonical state db is disabled for the legacy delivery mode")
        if self._state_db is None:
            self._state_db = RAGIngressStateDB(self.path)
        return self._state_db

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.path, timeout=30)
        conn.execute("PRAGMA busy_timeout=30000;")
        conn.execute(SHADOW_LOG_DDL)
        return conn

    def record(self, *, idempotency_key: str, content_hash: str, document_kind: str,
               target_profile: str, status: str, dataset_ref: str = "",
               document_ref: str = "", delivered: bool = False, now_iso: str) -> None:
        conn = self._connect()
        try:
            conn.execute(
                """
                INSERT INTO shadow_ingest_log
                  (idempotency_key, content_hash, document_kind, target_profile,
                   status, dataset_ref, document_ref, delivered, recorded_at, updated_at)
                VALUES (?,?,?,?,?,?,?,?,?,?)
                ON CONFLICT(idempotency_key) DO UPDATE SET
                  status=excluded.status, dataset_ref=excluded.dataset_ref,
                  document_ref=excluded.document_ref, delivered=excluded.delivered,
                  updated_at=excluded.updated_at
                """,
                (idempotency_key, content_hash, document_kind, target_profile, status,
                 dataset_ref, document_ref, 1 if delivered else 0, now_iso, now_iso),
            )
            conn.commit()
        finally:
            conn.close()

    def counts(self) -> dict:
        conn = self._connect()
        try:
            rows = conn.execute(
                "SELECT status, COUNT(*) FROM shadow_ingest_log GROUP BY status"
            ).fetchall()
            return {str(s): int(n) for s, n in rows}
        finally:
            conn.close()

    def get_delivered(self, idempotency_key: str) -> tuple[str, str] | None:
        """Return ``(dataset_ref, document_ref)`` for an already-delivered row,
        or ``None``. Lets the worker dedup a NATS at-least-once redelivery
        against its own durable log (restart-safe, no backend round-trip)
        before re-uploading."""
        conn = self._connect()
        try:
            row = conn.execute(
                "SELECT dataset_ref, document_ref FROM shadow_ingest_log "
                "WHERE idempotency_key = ? AND delivered = 1 AND document_ref != ''",
                (idempotency_key,),
            ).fetchone()
            if row is None:
                return None
            return str(row[0]), str(row[1])
        finally:
            conn.close()


def _now_iso() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def _new_lease_owner() -> str:
    return f"shadow-worker:{os.getpid()}:{uuid.uuid4().hex}"






def _normalize_consumed_ingest_payload(payload: dict) -> dict:
    """Normalize the flat Java live-wire shape before canonical state comparison."""

    has_wire = "piSourceStream" in payload
    incoming_wire = payload.get("piSourceStream")
    normalized = normalize_ingest_job_payload(payload)
    if has_wire and "piSourceStream" not in normalized:
        normalized = dict(normalized)
        normalized["piSourceStream"] = incoming_wire
    return normalized


def process_payload(payload: dict, *, store: IngestStateStore,
                    backend: IndexAdapter | CouchDBDeliveryBackend | None,
                    deliver: bool, lease_owner: str | None = None) -> ShadowResult:
    """Build the RagReadyDocument from a rag_ingress_enqueue.v1 payload, record
    state, and (if deliver) submit to the selected backend. No live stream is touched.

    The CouchDB branch first fail-closes any wire payload that is not already
    conservatively redacted, then commits its canonical state row and lets the
    backend enforce full public-ingress redaction. Any other ``IndexAdapter``
    implementation keeps its own direct redaction -> dedup -> submit -> observer
    behavior."""
    payload = _normalize_consumed_ingest_payload(payload)
    document = document_from_ingress_payload(payload)
    ik = document.idempotency_key
    if isinstance(backend, CouchDBDeliveryBackend):
        state_db = store.state_db
        if not _wire_payload_is_conservatively_redacted(payload):
            store.record(
                idempotency_key=ik, content_hash=document.content_hash,
                document_kind=document.document_kind, target_profile=document.target_profile,
                status="quarantined_wire_redaction", delivered=False, now_iso=_now_iso(),
            )
            return ShadowResult(
                status="quarantined_wire_redaction", idempotency_key=ik,
                content_hash_present=bool(document.content_hash), delivered=False,
            )

        if _payload_has_pi_wire(payload):
            try:
                validate_pi_source_stream(payload["piSourceStream"])
            except PiSourceStreamRejected as exc:
                # The producer's public-safe text fixed point is authoritative.
                # A leak is a redaction quarantine even when the validator
                # surfaces it as a wire rejection; every other reject stays a
                # contract quarantine. Both happen before canonical acceptance,
                # backend submit, or any source write.
                status = (
                    "quarantined_wire_redaction"
                    if exc.reason in _PI_WIRE_REDACTION_REASONS
                    else "quarantined_wire_contract"
                )
                store.record(
                    idempotency_key=ik, content_hash=document.content_hash,
                    document_kind=document.document_kind, target_profile=document.target_profile,
                    status=status, delivered=False, now_iso=_now_iso(),
                )
                return ShadowResult(
                    status=status, idempotency_key=ik,
                    content_hash_present=bool(document.content_hash), delivered=False,
                )

        accepted = StateDBIngressSink(state_db=state_db).accept_payload(payload)
        already_present = bool(accepted.get("already_present"))
        if not already_present:
            store.record(
                idempotency_key=ik, content_hash=document.content_hash,
                document_kind=document.document_kind, target_profile=document.target_profile,
                status="received", now_iso=_now_iso(),
            )
        if not deliver:
            store.record(
                idempotency_key=ik, content_hash=document.content_hash,
                document_kind=document.document_kind, target_profile=document.target_profile,
                status="observed_no_deliver", delivered=False, now_iso=_now_iso(),
            )
            return ShadowResult(status="observed_no_deliver", idempotency_key=ik,
                                content_hash_present=bool(document.content_hash), delivered=False)
        receipt = DeliveryExecutor(
            state_db=state_db,
            backend=backend,
            lease_owner=lease_owner or _new_lease_owner(),
        ).execute_once_with_receipt(str(accepted["job_id"]), max_attempts=5)
        outcome = receipt.status
        if outcome == "quarantined":
            store.record(
                idempotency_key=ik, content_hash=document.content_hash,
                document_kind=document.document_kind, target_profile=document.target_profile,
                status="quarantined_delivery", delivered=False, now_iso=_now_iso(),
            )
            return ShadowResult(
                status="quarantined_delivery", idempotency_key=ik,
                content_hash_present=bool(document.content_hash), delivered=False,
            )
        if outcome != "succeeded":
            current = state_db.get_delivery_job(str(accepted["job_id"]))
            if current is not None:
                deadline = str(current.get("next_retry_at") or current.get("lease_until") or "")
                if deadline:
                    raise DeliveryDeferred(job_id=str(accepted["job_id"]), next_retry_at=deadline)
            raise RuntimeError(f"canonical delivery did not succeed: {outcome}")
        job = state_db.get_delivery_job(str(accepted["job_id"]))
        if job is None:
            raise RuntimeError("canonical delivery proof is missing")
        shadow_status = "delivered" if receipt.submit_attempted else "deduplicated"
        store.record(
            idempotency_key=ik, content_hash=document.content_hash,
            document_kind=document.document_kind, target_profile=document.target_profile,
            status=shadow_status, dataset_ref=str(job["index_target_id"]),
            document_ref=str(job["index_document_id"]), delivered=True, now_iso=_now_iso(),
        )
        return ShadowResult(
            status=shadow_status,
            idempotency_key=ik,
            content_hash_present=bool(document.content_hash),
            delivered=True,
            dataset_ref=str(job["index_target_id"]),
            document_ref=str(job["index_document_id"]),
        )

    redacted_payload = apply_server_redaction(payload)
    redacted_document = document_from_ingress_payload(redacted_payload)
    if deliver and backend is not None:
        existing = store.get_delivered(ik)
        if existing is None:
            handle = backend.find_by_natural_key(
                target_profile=redacted_document.target_profile,
                idempotency_key=ik,
                payload_hash=redacted_document.content_hash,
            )
            if handle is not None:
                existing = (handle.dataset_ref, handle.document_ref)
        if existing is not None:
            dataset_ref, document_ref = existing
            store.record(
                idempotency_key=ik, content_hash=redacted_document.content_hash,
                document_kind=redacted_document.document_kind, target_profile=redacted_document.target_profile,
                status="delivered", dataset_ref=dataset_ref,
                document_ref=document_ref, delivered=True, now_iso=_now_iso(),
            )
            return ShadowResult(
                status="deduplicated", idempotency_key=ik,
                content_hash_present=bool(redacted_document.content_hash), delivered=True,
                dataset_ref=dataset_ref, document_ref=document_ref,
            )
    store.record(
        idempotency_key=ik, content_hash=redacted_document.content_hash,
        document_kind=redacted_document.document_kind, target_profile=redacted_document.target_profile,
        status="received", now_iso=_now_iso(),
    )
    leaks = public_ingress_leak_violations(redacted_document.body)
    if leaks:
        store.record(
            idempotency_key=ik, content_hash=redacted_document.content_hash,
            document_kind=redacted_document.document_kind, target_profile=redacted_document.target_profile,
            status="quarantined_leak", delivered=False, now_iso=_now_iso(),
        )
        return ShadowResult(status="quarantined_leak", idempotency_key=ik,
                            content_hash_present=bool(redacted_document.content_hash), delivered=False)
    if not deliver or backend is None:
        store.record(
            idempotency_key=ik, content_hash=redacted_document.content_hash,
            document_kind=redacted_document.document_kind, target_profile=redacted_document.target_profile,
            status="observed_no_deliver", delivered=False, now_iso=_now_iso(),
        )
        return ShadowResult(status="observed_no_deliver", idempotency_key=ik,
                            content_hash_present=bool(redacted_document.content_hash), delivered=False)
    submit = backend.submit_document(redacted_document)
    store.record(
        idempotency_key=ik, content_hash=redacted_document.content_hash,
        document_kind=redacted_document.document_kind, target_profile=redacted_document.target_profile,
        status="delivered", dataset_ref=submit.dataset_ref,
        document_ref=submit.document_ref, delivered=True, now_iso=_now_iso(),
    )
    return ShadowResult(status="delivered", idempotency_key=ik,
                        content_hash_present=bool(redacted_document.content_hash), delivered=True,
                        dataset_ref=submit.dataset_ref, document_ref=submit.document_ref)


async def run_consume(*, nats_url: str, stream: str, subject: str, durable: str,
                      store: IngestStateStore,
                      backend: IndexAdapter | CouchDBDeliveryBackend | None,
                      deliver: bool, max_messages: int | None, idle_timeout: float = 5.0,
                      allow_live: bool = False, max_deliver: int = 5,
                      fetch_batch: int = 1, concurrency: int = 1,
                      pressure_open: Callable[[], bool] | None = None,
                      lease_owner: str | None = None,
                      lease_owner_factory: Callable[[str, int], str] | None = None,
                      session_change_collector=None,
                      log: Callable[[str], None] = print) -> dict:
    """Async JetStream pull-consume loop.

    Defaults to the isolated shadow stream; consuming the live RAG_INGRESS_QUEUE
    requires the explicit ``allow_live`` opt-in (G2 cutover). Faithful to the Java
    ``IngestWorker`` contract: success->ack, transient failure->nak, but once a
    message has been delivered ``max_deliver`` times it is ack-dropped (quarantine)
    instead of nak'd so a poison message cannot block the WorkQueue head. When
    ``pressure_open`` is given, fetching pauses while the target is not OPEN."""
    if stream == "RAG_INGRESS_QUEUE" and not allow_live:
        raise ValueError("shadow worker must not consume the live RAG_INGRESS_QUEUE stream")
    import asyncio
    import nats  # nats-py

    nc = await nats.connect(nats_url)
    js = nc.jetstream()
    # ensure the (isolated) stream exists; NEVER create/modify the live stream.
    if stream != "RAG_INGRESS_QUEUE":
        try:
            await js.stream_info(stream)
        except Exception:
            await js.add_stream(name=stream, subjects=[subject])
    if stream == "RAG_INGRESS_QUEUE":
        # The existing durable owns its ACK floor and pending work. Binding must
        # not call pull_subscribe, which may create/update the consumer.
        try:
            stream_info = await js.stream_info(stream)
            if subject not in (stream_info.config.subjects or []):
                raise ValueError("live_stream_subject_mismatch")
            consumer_info = await js.consumer_info(stream, durable)
            config = consumer_info.config
            if (
                consumer_info.name != durable
                or config.durable_name != durable
                or config.filter_subject != subject
                or getattr(config, "filter_subjects", None)
                or config.deliver_subject
                or config.ack_policy != "explicit"
                or config.max_deliver != max_deliver
            ):
                raise ValueError("live_consumer_configuration_mismatch")
            sub = await js.pull_subscribe_bind(consumer=durable, stream=stream)
        except Exception:
            await nc.drain()
            raise  # Missing consumer, permissions or drift never trigger create.
    else:
        sub = await js.pull_subscribe(subject, durable=durable, stream=stream)
    if session_change_collector is not None:
        # session-memory wake-up lane (best-effort). The stream is ensured once
        # so a publish never fails merely because the consumer has not started.
        from ..session_memory.change_events import (
            ensure_session_memory_stream,
            publish_collected_best_effort,
        )

        try:
            await ensure_session_memory_stream(js)
        except Exception as exc:  # noqa: BLE001
            log(f"session_change_stream_unavailable error={type(exc).__name__}")
    processed = 0
    results: list[str] = []
    concurrency = max(int(concurrency), 1)
    # ``asyncio.to_thread`` runs on the loop's default executor, whose default
    # size is ``min(32, cpu_count + 4)`` (8 on a 4-core node). That silently
    # capped effective delivery concurrency at 8 while the semaphore admitted
    # more, so extra fetched messages waited past their ack deadline and were
    # redelivered. Size the pool to the configured concurrency instead, and
    # never fetch more messages than can start immediately.
    loop = asyncio.get_running_loop()
    loop.set_default_executor(
        ThreadPoolExecutor(max_workers=concurrency, thread_name_prefix="ingress-delivery")
    )
    fetch_batch = min(max(int(fetch_batch), 1), concurrency)
    # ``lease_owner`` is a process/run identifier, never a handler lease. Two
    # exact duplicate messages can be fetched in one concurrent batch, so each
    # handler must claim with a distinct owner or the same owner would bypass
    # the state DB's live-lease exclusion.
    lease_owner_base = lease_owner or _new_lease_owner()
    handler_sequence = count(1)
    semaphore = asyncio.Semaphore(concurrency)
    log(
        f"worker consume loop started stream={stream} durable={durable} "
        f"concurrency={concurrency} fetch_batch={fetch_batch}"
    )

    async def handle_msg(msg) -> str:
        async with semaphore:
            handle_number = next(handler_sequence)
            handler_lease_owner = (
                lease_owner_factory(lease_owner_base, handle_number)
                if lease_owner_factory is not None
                else f"{lease_owner_base}:handle-{handle_number}"
            )
            started = time.monotonic()
            try:
                payload = json.loads(msg.data.decode("utf-8"))
                res = await asyncio.to_thread(
                    process_payload, payload, store=store, backend=backend,
                    deliver=deliver, lease_owner=handler_lease_owner,
                )
                await msg.ack()
                elapsed_ms = int((time.monotonic() - started) * 1000)
                log(
                    f"worker processed status={res.status} delivered={res.delivered} "
                    f"elapsed_ms={elapsed_ms}"
                )
                if session_change_collector is not None:
                    await publish_collected_best_effort(js, session_change_collector, log=log)
                return res.status
            except DeliveryDeferred as exc:
                await msg.nak(delay=exc.delay_seconds())
                log("worker deferred canonical_retry_deadline")
                return "nak"
            except Exception as exc:  # noqa: BLE001
                attempts = _num_delivered(msg)
                if attempts >= max_deliver:
                    try:
                        _record_poison(store, msg, attempts)
                    except Exception as record_error:
                        await msg.nak(delay=60)
                        log(f"worker quarantine_record_failed error={type(record_error).__name__}")
                        return "nak"
                    await msg.ack()  # Durable terminal evidence must precede removal.
                    log(f"worker quarantine(max_deliver={attempts}) error={type(exc).__name__}")
                    return "quarantined_max_deliver"
                await msg.nak()
                log(f"worker nak(attempt={attempts}) error={type(exc).__name__}")
                return "nak"

    # Keep the window full instead of draining one batch before the next fetch.
    # A batch that waits for ``asyncio.gather`` runs at the speed of its slowest
    # message (a cold legacy rebuild can take ~50s while most messages take
    # seconds), so the barrier, not the pool, capped throughput.
    inflight: set[asyncio.Task] = set()
    try:
        # The exit condition reads completed work only: reserved in-flight
        # handlers must finish (and ack/nak) before a bounded run returns.
        # ``wanted`` below keeps the fetch reservation so the loop never
        # over-fetches past max_messages while handlers are still running.
        while max_messages is None or processed < max_messages:
            if pressure_open is not None and not pressure_open():
                log("worker paused: target pressure not OPEN")
                await asyncio.sleep(idle_timeout)
                continue
            wanted = fetch_batch - len(inflight)
            if max_messages is not None:
                wanted = min(wanted, max_messages - processed - len(inflight))
            if wanted > 0 and len(inflight) < concurrency:
                try:
                    msgs = await sub.fetch(wanted, timeout=idle_timeout)
                except TimeoutError:
                    # An idle pull fetch is normal; permanent fetch failures are not.
                    msgs = ()
                except Exception as exc:
                    log(f"worker fetch failed error={type(exc).__name__}")
                    raise RuntimeError(
                        f"worker fetch failed error={type(exc).__name__}"
                    ) from None
                for msg in msgs:
                    inflight.add(asyncio.create_task(handle_msg(msg)))
            if not inflight:
                if max_messages is not None:
                    break
                continue  # idle fetch timeout on a long-running live loop: keep polling
            done, inflight = await asyncio.wait(
                inflight, return_when=asyncio.FIRST_COMPLETED
            )
            for task in done:
                status = task.result()
                if status != "nak":
                    processed += 1
                if max_messages is not None:
                    results.append(status)
    finally:
        # Cancelling asyncio.wait does not cancel its input tasks, so owned
        # handlers are cancelled and awaited here on every exit path
        # (normal, error, or caller cancellation); the connection drains too.
        for task in inflight:
            task.cancel()
        if inflight:
            await asyncio.gather(*inflight, return_exceptions=True)
        await nc.drain()
    return {"processed": processed, "statuses": results, "store_counts": store.counts()}


def _num_delivered(msg) -> int:
    try:
        return int(msg.metadata.num_delivered)
    except Exception:
        return 1


def _record_poison(store: IngestStateStore, msg, attempts: int) -> None:
    try:
        seq = int(msg.metadata.sequence.stream)
    except Exception:
        seq = 0
    if getattr(store, "_canonical_state", False):
        try:
            payload = json.loads(msg.data.decode("utf-8"))
        except (UnicodeError, ValueError, AttributeError):
            payload = None
        if isinstance(payload, dict) and payload.get("idempotencyKey"):
            payload = _normalize_consumed_ingest_payload(payload)
            key = str(payload["idempotencyKey"])
            job = store.state_db.get_row("delivery_jobs", "idempotency_key", key)
            if job is not None:
                retained = store.state_db.get_delivery_payload(key)
                if retained != payload:
                    raise RuntimeError("transport_quarantine_payload_identity")
                store.state_db.quarantine_transport_delivery(
                    str(job["job_id"]), expected_updated_at=str(job["updated_at"])
                )
                current = store.state_db.get_delivery_job(str(job["job_id"]))
                if current is None or current["status"] not in {"succeeded", "quarantined"}:
                    raise RuntimeError("transport_quarantine_not_terminal")
                if current["status"] == "quarantined":
                    store.record(idempotency_key=key, content_hash=str(job["payload_hash"]),
                        document_kind=str(job["document_kind"]), target_profile=str(job["target_profile"]),
                        status="quarantined_max_deliver", delivered=False, now_iso=_now_iso())
    store.record(
        idempotency_key=f"poison:{seq}", content_hash="", document_kind="unknown",
        target_profile="unknown", status="quarantined_max_deliver", delivered=False,
        now_iso=_now_iso(),
    )


def build_synthetic_event(*, tag: str) -> dict:
    """A synthetic, benign rag_ingress_enqueue.v1 event for the isolated smoke."""
    import hashlib
    body = (
        "---\n"
        "schema_version: agent_knowledge_document.v2\n"
        "result_type: conversation_chunk\n"
        "provider: claude\n"
        f"project: {tag}\n"
        "privacy_level: private\n"
        "---\n\n"
        f"# G1 shadow NATS smoke ({tag})\n\n"
        "Synthetic content for the isolated RAG_INGRESS_SHADOW smoke. No real "
        "transcript content. Deleted after run=DONE.\n"
    )
    content_hash = "sha256:" + hashlib.sha256(body.encode()).hexdigest()
    return {
        "schemaVersion": "rag_ingress_enqueue.v1",
        "kind": "conversation_chunk",
        "contentHash": content_hash,
        "idempotencyKey": f"{tag}",
        "targetProfile": "index-transcript-memory",
        "source": {"provider": "claude", "project": tag, "host": "shadow", "producer": "g1-smoke"},
        "payload": {
            "kind": "redacted_rag_ready_document",
            "redactionVersion": "redaction.v2",
            "document": {
                "contentType": "text/markdown",
                "filename": f"{tag}.md",
                "body": body,
                "metadata": {
                    "schema_version": "agent_knowledge_document.v2",
                    "result_type": "conversation_chunk",
                    "provider": "claude", "project": tag, "privacy_level": "private",
                },
            },
        },
    }


async def run_smoke(*, nats_url: str, stream: str, subject: str, durable: str,
                    store: IngestStateStore,
                    backend: IndexAdapter | CouchDBDeliveryBackend | None,
                    deliver: bool, tag: str, lease_owner: str | None = None,
                    log: Callable[[str], None] = print) -> dict:
    """Isolated end-to-end NATS smoke: ensure shadow stream → publish 1 synthetic
    event → consume 1 → process. Never touches RAG_INGRESS_QUEUE."""
    if stream == "RAG_INGRESS_QUEUE":
        raise ValueError("smoke must not use the live RAG_INGRESS_QUEUE stream")
    import nats

    publish_subject = subject.replace(".>", ".transcript") if subject.endswith(".>") else subject
    nc = await nats.connect(nats_url)
    js = nc.jetstream()
    try:
        await js.stream_info(stream)
    except Exception:
        await js.add_stream(name=stream, subjects=[subject])
    event = build_synthetic_event(tag=tag)
    await js.publish(publish_subject, json.dumps(event).encode("utf-8"))
    log(f"smoke published to {publish_subject}")
    await nc.drain()
    consume = await run_consume(
        nats_url=nats_url, stream=stream, subject=subject, durable=durable,
        store=store, backend=backend, deliver=deliver, max_messages=1, idle_timeout=10.0,
        lease_owner=lease_owner, log=log,
    )
    return {"tag": tag, "content_hash": event["contentHash"], **consume}


def main() -> int:
    """Env-driven shadow-consume entrypoint (Ubuntu shadow container).

    Required env: RAG_INGRESS_NATS_URL, SHADOW_SUBJECT, SHADOW_DURABLE,
    INGEST_STATE_DB_PATH. SHADOW_STREAM defaults to RAG_INGRESS_SHADOW; live
    consumption requires ALLOW_LIVE_QUEUE=1 and binds an existing durable consumer.
    Delivery is OFF by
    default (SHADOW_DELIVER=0). ``INGRESS_DELIVERY_BACKEND=couchdb`` is the only
    supported sink: it constructs a CouchDBDeliveryBackend with
    COUCHDB_URL/COUCHDB_USER/COUCHDB_PASSWORD/COUCHDB_DB and uses the private
    canonical SQLite state at INGEST_STATE_DB_PATH."""
    import argparse
    import asyncio

    parser = argparse.ArgumentParser(prog="rag-ingress-shadow-worker")
    parser.add_argument("--mode", choices=["consume", "smoke"], default="consume")
    parser.add_argument("--max-messages", type=int, default=None)
    parser.add_argument("--idle-timeout", type=float, default=5.0)
    parser.add_argument("--tag", default="g1-shadow-smoke")
    args = parser.parse_args()

    stream = os.environ.get("SHADOW_STREAM", "RAG_INGRESS_SHADOW")
    allow_live = os.environ.get("ALLOW_LIVE_QUEUE", "0") == "1"
    if stream == "RAG_INGRESS_QUEUE" and not allow_live:
        raise SystemExit("refusing: set ALLOW_LIVE_QUEUE=1 to consume the live RAG_INGRESS_QUEUE")
    deliver = os.environ.get("SHADOW_DELIVER", "0") == "1"
    configured_backend = os.environ.get("INGRESS_DELIVERY_BACKEND")
    delivery_backend = (
        _DELIVERY_BACKEND_COUCHDB
        if configured_backend is None
        else configured_backend.strip().lower()
    )
    if delivery_backend not in _DELIVERY_BACKENDS:
        raise SystemExit(
            "INGRESS_DELIVERY_BACKEND must be one of: couchdb"
        )
    couchdb_config = None
    if deliver and delivery_backend == _DELIVERY_BACKEND_COUCHDB:
        couchdb_config = {
            "COUCHDB_URL": str(os.environ.get("COUCHDB_URL") or ""),
            "COUCHDB_USER": str(os.environ.get("COUCHDB_USER") or ""),
            "COUCHDB_PASSWORD": str(os.environ.get("COUCHDB_PASSWORD") or ""),
            "COUCHDB_DB": str(os.environ.get("COUCHDB_DB") or ""),
        }
        missing = [
            name for name, value in couchdb_config.items() if not value.strip()
        ]
        if missing:
            raise SystemExit(
                "INGRESS_DELIVERY_BACKEND=couchdb requires non-empty "
                + ", ".join(missing)
            )
    store = IngestStateStore(
        os.environ["INGEST_STATE_DB_PATH"],
        canonical_state=deliver and delivery_backend == _DELIVERY_BACKEND_COUCHDB,
    )
    lease_owner = _new_lease_owner()
    backend = None
    session_change_collector = None
    if deliver:
        if delivery_backend == _DELIVERY_BACKEND_COUCHDB:
            from .couchdb_delivery_backend import build_couchdb_delivery_backend
            from ..session_memory.change_events import SessionChangeCollector, publish_enabled

            if publish_enabled(os.environ):
                session_change_collector = SessionChangeCollector()
            assert couchdb_config is not None
            backend = build_couchdb_delivery_backend(
                state_db=store.state_db,
                couchdb_url=couchdb_config["COUCHDB_URL"],
                couchdb_user=couchdb_config["COUCHDB_USER"],
                couchdb_password=couchdb_config["COUCHDB_PASSWORD"],
                couchdb_db=couchdb_config["COUCHDB_DB"],
                environ=os.environ,
                on_session_changed=session_change_collector,
            )
    nats_url = os.environ.get("RAG_INGRESS_NATS_URL", "nats://127.0.0.1:4222")
    subject = os.environ.get("SHADOW_SUBJECT", "rag.shadow.>")
    durable = os.environ.get("SHADOW_DURABLE", "shadow_python_worker")
    max_deliver = int(os.environ.get("MAX_DELIVER", "5"))
    fetch_batch = int(os.environ.get("WORKER_FETCH_BATCH", "1"))
    concurrency = int(os.environ.get("WORKER_CONCURRENCY", "1"))
    pressure_url = os.environ.get("RAG_INGRESS_PRESSURE_URL", "")
    pressure_open = build_delivery_pressure_check(pressure_url, delivery_backend=delivery_backend)
    if args.mode == "smoke":
        result = asyncio.run(run_smoke(
            nats_url=nats_url, stream=stream, subject=subject, durable=durable,
            store=store, backend=backend, deliver=deliver, tag=args.tag,
            lease_owner=lease_owner,
        ))
    else:
        result = asyncio.run(run_consume(
            nats_url=nats_url, stream=stream, subject=subject, durable=durable,
            store=store, backend=backend, deliver=deliver,
            max_messages=args.max_messages, idle_timeout=args.idle_timeout,
            allow_live=allow_live, max_deliver=max_deliver,
            fetch_batch=fetch_batch, concurrency=concurrency,
            pressure_open=pressure_open, lease_owner=lease_owner,
            session_change_collector=session_change_collector,
        ))
    print(json.dumps(result, sort_keys=True))
    return 0


def build_delivery_pressure_check(status_url: str, *, delivery_backend: str) -> Callable[[], bool] | None:
    """Return the live pressure gate for backends that are governed by /status.

    The /status endpoint reports the retired target adapter's backlog pressure. A
    CouchDB sink must not pause behind that signal, or CouchDB-native ingest
    deadlocks whenever the retired target is intentionally unconfigured.
    """
    if str(delivery_backend or "").strip().lower() == "couchdb":
        return None
    if not status_url:
        return None
    return build_pressure_check(status_url)


def build_pressure_check(status_url: str, *, ttl: float = 10.0) -> Callable[[], bool]:
    """Cached pressure gate reusing the ingress-api's own verdict (single source,
    no policy re-implementation). Polls ``GET <status_url>`` at most once per
    ``ttl`` seconds; returns True (OPEN) on read failure (fail-open) so a flaky
    /status read never stalls delivery — divergence from Java fail-closed is
    deliberate because serial fetch(1)+maxDeliver already bound overload risk."""
    import urllib.request
    state = {"ts": -1e9, "open": True}

    def check() -> bool:
        now = time.time()
        if now - state["ts"] < ttl:
            return state["open"]
        try:
            with urllib.request.urlopen(status_url, timeout=5) as resp:
                data = json.load(resp)
            node = data.get("target") or data.get("queue") or data
            pressure = str((node or {}).get("pressure") or "OPEN").upper()
            state["open"] = pressure == "OPEN"
        except Exception:
            state["open"] = True
        state["ts"] = now
        return state["open"]

    return check


if __name__ == "__main__":
    raise SystemExit(main())
