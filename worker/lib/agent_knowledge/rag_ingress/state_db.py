"""SQLite state foundation for server-owned RAG ingress command transactions.

This database stays separate from client ledgers and records the command, inbox,
domain projection, delivery-outbox, and replay payload contracts.
"""

from __future__ import annotations

import copy
import hashlib
import re
import json
import os
import sqlite3
import stat
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Callable, Iterable, Mapping

from .idempotency import (
    IdempotencyDecision,
    IdempotencyOutcome,
    classify_idempotency,
    envelope_fingerprint,
    plain_json_value,
)
from .payload_archive import PayloadArchive, PayloadArchiveError


SQLITE_BUSY_TIMEOUT_MS = 60000


class StateDBError(RuntimeError):
    pass


class InjectedTransactionFailure(StateDBError):
    pass


class ValidationRejected(StateDBError):
    def __init__(self, *, error_class: str, decision: str = "validation_failed"):
        super().__init__(error_class)
        self.error_class = error_class
        self.decision = decision


class StaleOwnerRejected(StateDBError):
    pass


@dataclass(frozen=True)
class DeliveryJobSpec:
    job_id: str
    target_profile: str
    document_kind: str
    idempotency_key: str
    payload_hash: str
    status: str = "pending"
    next_retry_at: str = ""
    envelope_fingerprint: str = ""


@dataclass(frozen=True)
class DomainRecordSpec:
    domain_record_id: str
    domain_kind: str
    lifecycle_status: str
    resource_id_hash: str = ""
    session_id_hash: str = ""
    payload_hash: str = ""
    payload_ref: str = ""
    projection: Mapping[str, object] | None = None


@dataclass(frozen=True)
class CommandResultSpec:
    decision: str
    result_payload_ref: str = ""
    domain_versions_written: Mapping[str, object] | None = None
    error_class: str = ""


@dataclass(frozen=True)
class CommandTransactionResult:
    command_id: str
    status: str
    delivery_job_ids: tuple[str, ...]


class ClosingSqliteConnection(sqlite3.Connection):
    def __exit__(self, exc_type, exc_value, traceback):
        result = super().__exit__(exc_type, exc_value, traceback)
        self.close()
        return result


class RAGIngressStateDB:
    def __init__(
        self,
        path: Path | str,
        *,
        read_only: bool = False,
        payload_archive_dir: Path | str | None = None,
    ):
        self.path = Path(path)
        self.read_only = bool(read_only)
        configured_archive_dir = payload_archive_dir
        if configured_archive_dir is None:
            configured_archive_dir = os.environ.get("INGRESS_PAYLOAD_ARCHIVE_DIR") or None
        archive_dir_text = str(configured_archive_dir or "").strip()
        self.payload_archive_dir = Path(archive_dir_text) if archive_dir_text else None
        self._payload_archive = PayloadArchive(self.payload_archive_dir) if self.payload_archive_dir else None
        if self.read_only:
            parent = self.path.parent
            if parent.is_symlink() or parent.stat().st_mode & 0o077:
                raise ValueError("state db parent must be private")
            self._validate_existing_database_file(read_only=True)
            return
        self._prepare_parent_directory()
        self._prepare_database_file()
        if self._payload_archive is not None:
            self._payload_archive.ensure_writable()
        self._initialize()

    def _prepare_parent_directory(self) -> None:
        parent = self.path.parent
        if parent.is_symlink():
            raise ValueError("state db parent must not be a symlink")
        existed = parent.exists()
        parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        if not existed:
            return
        if parent.stat().st_mode & 0o077:
            raise ValueError("state db parent must be private")

    def _prepare_database_file(self) -> None:
        """Create an absent state DB atomically; never repair existing paths.

        The private directory is an access boundary, but the database path must
        still reject a symlink or foreign/loose existing file. New state uses
        O_EXCL + O_NOFOLLOW at 0600 before SQLite opens it.
        """
        if self.path.is_symlink() or self.path.exists():
            self._validate_existing_database_file(read_only=False)
            return
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
        try:
            descriptor = os.open(self.path, flags, 0o600)
        except FileExistsError:
            # A concurrent creator won. Treat it as an existing object and
            # validate it rather than changing its mode or ownership.
            self._validate_existing_database_file(read_only=False)
            return
        try:
            metadata = os.fstat(descriptor)
            if not stat.S_ISREG(metadata.st_mode):
                raise ValueError("state db must be a regular file")
            if metadata.st_uid != os.getuid() or metadata.st_mode & 0o077:
                raise ValueError("state db file must be owner-private")
        finally:
            os.close(descriptor)

    def _validate_existing_database_file(self, *, read_only: bool) -> None:
        try:
            metadata = self.path.lstat()
        except FileNotFoundError as exc:
            mode = "read-only" if read_only else "existing"
            raise ValueError(f"{mode} state db must be an existing regular file") from exc
        if stat.S_ISLNK(metadata.st_mode) or not stat.S_ISREG(metadata.st_mode):
            raise ValueError("state db must be a regular file, not a symlink or special path")
        if metadata.st_uid != os.getuid():
            raise ValueError("state db file owner must match the running user")
        if metadata.st_mode & 0o077:
            raise ValueError("state db file must be owner-private")

    def connect(self) -> sqlite3.Connection:
        database = self.path
        uri = False
        if self.read_only:
            wal_path = self.path.with_name(self.path.name + "-wal")
            shm_path = self.path.with_name(self.path.name + "-shm")
            if wal_path.exists() != shm_path.exists():
                raise ValueError("read-only WAL state is incomplete")
            immutable = "" if wal_path.exists() else "&immutable=1"
            database = self.path.resolve().as_uri() + f"?mode=ro{immutable}"
            uri = True
        connection = sqlite3.connect(
            database,
            timeout=SQLITE_BUSY_TIMEOUT_MS / 1000,
            factory=ClosingSqliteConnection,
            uri=uri,
        )
        connection.row_factory = sqlite3.Row
        connection.execute(f"PRAGMA busy_timeout={SQLITE_BUSY_TIMEOUT_MS};")
        connection.execute("PRAGMA foreign_keys=ON;")
        if self.read_only:
            connection.execute("PRAGMA query_only=ON;")
        else:
            connection.execute("PRAGMA synchronous=NORMAL;")
        return connection

    def _initialize(self) -> None:
        with self.connect() as connection:
            connection.execute("PRAGMA journal_mode=WAL;")
            connection.executescript(
                """
                CREATE TABLE IF NOT EXISTS inbox_events (
                    event_id TEXT PRIMARY KEY,
                    idempotency_key TEXT NOT NULL,
                    payload_hash TEXT NOT NULL,
                    envelope_fingerprint TEXT NOT NULL DEFAULT '',
                    source TEXT DEFAULT '',
                    kind TEXT DEFAULT '',
                    target_profile TEXT DEFAULT '',
                    payload_ref TEXT DEFAULT '',
                    received_at TEXT NOT NULL,
                    persisted_at TEXT NOT NULL,
                    accept_outcome TEXT NOT NULL,
                    consumed_by_command_id TEXT DEFAULT '',
                    consumed_at TEXT DEFAULT '',
                    outcome_reason TEXT DEFAULT '',
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_inbox_events_idempotency_key
                    ON inbox_events(idempotency_key, created_at);

                CREATE TABLE IF NOT EXISTS commands (
                    command_id TEXT PRIMARY KEY,
                    command_type TEXT NOT NULL,
                    resource_id_hash TEXT DEFAULT '',
                    session_id_hash TEXT DEFAULT '',
                    idempotency_key TEXT NOT NULL,
                    payload_hash TEXT NOT NULL,
                    envelope_fingerprint TEXT NOT NULL DEFAULT '',
                    input_epoch TEXT DEFAULT '',
                    status TEXT NOT NULL,
                    lease_owner TEXT DEFAULT '',
                    lease_until TEXT DEFAULT '',
                    attempt_count INTEGER NOT NULL DEFAULT 0,
                    last_error_class TEXT DEFAULT '',
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );
                CREATE UNIQUE INDEX IF NOT EXISTS idx_commands_idempotency_key
                    ON commands(idempotency_key);
                CREATE INDEX IF NOT EXISTS idx_commands_status_lease
                    ON commands(status, lease_until);

                CREATE TABLE IF NOT EXISTS command_results (
                    result_id TEXT PRIMARY KEY,
                    command_id TEXT NOT NULL REFERENCES commands(command_id) ON DELETE RESTRICT,
                    decision TEXT NOT NULL,
                    result_payload_ref TEXT DEFAULT '',
                    domain_versions_written TEXT DEFAULT '{}',
                    error_class TEXT DEFAULT '',
                    created_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_command_results_command_id
                    ON command_results(command_id, created_at);

                CREATE TABLE IF NOT EXISTS domain_records (
                    domain_record_id TEXT PRIMARY KEY,
                    command_id TEXT NOT NULL REFERENCES commands(command_id) ON DELETE RESTRICT,
                    resource_id_hash TEXT DEFAULT '',
                    session_id_hash TEXT DEFAULT '',
                    domain_kind TEXT NOT NULL,
                    lifecycle_status TEXT NOT NULL,
                    version INTEGER NOT NULL,
                    payload_hash TEXT DEFAULT '',
                    payload_ref TEXT DEFAULT '',
                    projection_json TEXT DEFAULT '{}',
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );
                CREATE UNIQUE INDEX IF NOT EXISTS idx_domain_records_resource_kind_version
                    ON domain_records(resource_id_hash, domain_kind, version);
                CREATE INDEX IF NOT EXISTS idx_domain_records_command_id
                    ON domain_records(command_id);

                CREATE TABLE IF NOT EXISTS delivery_jobs (
                    job_id TEXT PRIMARY KEY,
                    command_id TEXT NOT NULL REFERENCES commands(command_id) ON DELETE RESTRICT,
                    idempotency_key TEXT NOT NULL,
                    payload_hash TEXT NOT NULL,
                    envelope_fingerprint TEXT NOT NULL DEFAULT '',
                    target_profile TEXT NOT NULL,
                    document_kind TEXT NOT NULL,
                    status TEXT NOT NULL,
                    attempt_count INTEGER NOT NULL DEFAULT 0,
                    next_retry_at TEXT DEFAULT '',
                    lease_owner TEXT DEFAULT '',
                    lease_until TEXT DEFAULT '',
                    index_target_id TEXT DEFAULT '',
                    index_document_id TEXT DEFAULT '',
                    index_run_id TEXT DEFAULT '',
                    last_error_class TEXT DEFAULT '',
                    last_reconciled_at TEXT DEFAULT '',
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );
                CREATE UNIQUE INDEX IF NOT EXISTS idx_delivery_jobs_idempotency_key
                    ON delivery_jobs(idempotency_key);
                CREATE INDEX IF NOT EXISTS idx_delivery_jobs_status_lease
                    ON delivery_jobs(status, lease_until);

                -- M8.1: redacted wire payload persistence so a pending delivery_jobs
                -- row can recover the document it must deliver (delivery_jobs itself
                -- stays hash-only). payload_json is the already-redacted
                -- rag_ingress_enqueue.v1 request body, keyed by the same
                -- idempotency_key as commands/delivery_jobs.
                CREATE TABLE IF NOT EXISTS delivery_payloads (
                    idempotency_key TEXT PRIMARY KEY,
                    payload_hash TEXT NOT NULL,
                    envelope_fingerprint TEXT NOT NULL DEFAULT '',
                    payload_json TEXT NOT NULL,
                    recorded_at TEXT NOT NULL,
                    storage_kind TEXT NOT NULL DEFAULT 'sqlite_inline',
                    payload_ref TEXT NOT NULL DEFAULT '',
                    payload_bytes INTEGER NOT NULL DEFAULT 0,
                    payload_compressed_bytes INTEGER NOT NULL DEFAULT 0,
                    payload_codec TEXT NOT NULL DEFAULT '',
                    payload_project TEXT NOT NULL DEFAULT '',
                    payload_document_type TEXT NOT NULL DEFAULT ''
                );
                """
            )
            connection.execute("BEGIN IMMEDIATE")
            try:
                _migrate_backend_neutral_delivery_schema(connection)
                _migrate_envelope_fingerprint_schema(connection)
                _migrate_payload_archive_schema(connection)
            except Exception:
                connection.rollback()
                raise
            connection.commit()

    def command_transaction(self) -> "CommandTransaction":
        return CommandTransaction(self)

    def record_inbox_shadow(
        self,
        payload: Mapping[str, object],
        *,
        payload_ref: str = "",
        event_id: str = "",
        now: datetime | None = None,
    ) -> IdempotencyDecision:
        idempotency_key = str(payload.get("idempotencyKey") or payload.get("idempotency_key") or "")
        payload_hash = str(payload.get("contentHash") or payload.get("payload_hash") or "")
        if not idempotency_key:
            raise ValueError("idempotencyKey is required")
        if not payload_hash:
            raise ValueError("contentHash is required")
        fingerprint = envelope_fingerprint(payload)
        with self.connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            # The committed command is authoritative: it is the row that gates
            # command creation and delivery jobs. Check it before the inbox
            # shadow so a re-sync cannot pass on a stale inbox-only view.
            command = connection.execute(
                """
                SELECT * FROM commands
                WHERE idempotency_key = ?
                ORDER BY created_at ASC
                LIMIT 1
                """,
                (idempotency_key,),
            ).fetchone()
            existing = command
            if existing is None:
                existing = connection.execute(
                    """
                    SELECT * FROM inbox_events
                    WHERE idempotency_key = ?
                    AND accept_outcome IN ('accepted', 'quarantined', 'replayable')
                    ORDER BY created_at ASC
                    LIMIT 1
                    """,
                    (idempotency_key,),
                ).fetchone()
            decision = classify_idempotency(
                _row_to_dict(existing) if existing else None,
                idempotency_key=idempotency_key,
                payload_hash=payload_hash,
                envelope_fingerprint=fingerprint,
            )
            stamp = _iso(now)
            event = event_id or _new_id("inbox")
            # Repeated apply attempts may reuse an operator-supplied event id.
            # Keep every audit row instead of turning a duplicate/conflict into
            # an uncaught PRIMARY KEY error.
            while connection.execute(
                "SELECT 1 FROM inbox_events WHERE event_id = ?", (event,)
            ).fetchone() is not None:
                event = f"{event}_{uuid.uuid4().hex[:12]}"
            connection.execute(
                """
                INSERT INTO inbox_events (
                    event_id, idempotency_key, payload_hash, envelope_fingerprint,
                    source, kind, target_profile, payload_ref, received_at,
                    persisted_at, accept_outcome, outcome_reason, created_at, updated_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    event,
                    idempotency_key,
                    payload_hash,
                    fingerprint,
                    _json_dumps(payload.get("source") or {}),
                    str(payload.get("kind") or ""),
                    str(payload.get("targetProfile") or payload.get("target_profile") or ""),
                    payload_ref,
                    stamp,
                    stamp,
                    decision.outcome,
                    decision.reason,
                    stamp,
                    stamp,
                ),
            )
            return decision

    def create_command(
        self,
        *,
        command_id: str,
        command_type: str,
        idempotency_key: str,
        payload_hash: str,
        resource_id_hash: str = "",
        session_id_hash: str = "",
        input_epoch: str = "",
        status: str = "pending",
        envelope_fingerprint: str = "",
        now: datetime | None = None,
    ) -> IdempotencyDecision:
        stamp = _iso(now)
        with self.connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            existing = connection.execute(
                """
                SELECT * FROM commands
                WHERE idempotency_key = ?
                ORDER BY created_at ASC
                LIMIT 1
                """,
                (idempotency_key,),
            ).fetchone()
            decision = classify_idempotency(
                _row_to_dict(existing) if existing else None,
                idempotency_key=idempotency_key,
                payload_hash=payload_hash,
                envelope_fingerprint=envelope_fingerprint,
            )
            if not decision.accepted:
                return decision
            try:
                connection.execute(
                    """
                    INSERT INTO commands (
                        command_id, command_type, resource_id_hash, session_id_hash,
                        idempotency_key, payload_hash, envelope_fingerprint,
                        input_epoch, status, created_at, updated_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        command_id,
                        command_type,
                        resource_id_hash,
                        session_id_hash,
                        idempotency_key,
                        payload_hash,
                        envelope_fingerprint,
                        input_epoch,
                        status,
                        stamp,
                        stamp,
                    ),
                )
            except sqlite3.IntegrityError:
                return IdempotencyDecision(IdempotencyOutcome.CONFLICT, "command_key_race")
            return decision

    def claim_command(
        self,
        command_id: str,
        *,
        lease_owner: str,
        now: datetime | None = None,
        lease_seconds: int = 60,
        max_attempts: int = 3,
    ) -> bool:
        stamp_dt = now or _utc_now()
        stamp = _iso(stamp_dt)
        lease_until = _iso(stamp_dt + timedelta(seconds=lease_seconds))
        with self.connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute("SELECT * FROM commands WHERE command_id = ?", (command_id,)).fetchone()
            if row is None:
                raise KeyError(command_id)
            row_dict = _row_to_dict(row)
            if _lease_is_live(row_dict, stamp_dt) and row_dict.get("lease_owner") not in {"", lease_owner}:
                return False
            attempt_count = int(row_dict.get("attempt_count") or 0) + 1
            if attempt_count > max_attempts:
                connection.execute(
                    """
                    UPDATE commands
                    SET status = 'quarantined', attempt_count = ?, last_error_class = ?,
                        updated_at = ?
                    WHERE command_id = ?
                    """,
                    (attempt_count, "lease_attempt_limit", stamp, command_id),
                )
                return False
            connection.execute(
                """
                UPDATE commands
                SET status = 'claimed', lease_owner = ?, lease_until = ?,
                    attempt_count = ?, updated_at = ?
                WHERE command_id = ?
                """,
                (lease_owner, lease_until, attempt_count, stamp, command_id),
            )
            return True

    def complete_claimed_command(
        self,
        command_id: str,
        *,
        lease_owner: str,
        now: datetime | None = None,
    ) -> bool:
        stamp_dt = now or _utc_now()
        stamp = _iso(stamp_dt)
        with self.connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute("SELECT * FROM commands WHERE command_id = ?", (command_id,)).fetchone()
            if row is None:
                raise KeyError(command_id)
            row_dict = _row_to_dict(row)
            if row_dict.get("lease_owner") != lease_owner or not _lease_is_live(row_dict, stamp_dt):
                connection.execute(
                    """
                    UPDATE commands
                    SET last_error_class = ?, updated_at = ?
                    WHERE command_id = ?
                    """,
                    ("stale_owner_rejected", stamp, command_id),
                )
                return False
            connection.execute(
                "UPDATE commands SET status = 'completed', updated_at = ? WHERE command_id = ?",
                (stamp, command_id),
            )
            return True

    def create_delivery_job(
        self,
        *,
        job_id: str,
        command_id: str,
        idempotency_key: str,
        payload_hash: str,
        target_profile: str,
        document_kind: str,
        status: str = "pending",
        envelope_fingerprint: str = "",
        now: datetime | None = None,
    ) -> None:
        spec = DeliveryJobSpec(
            job_id=job_id,
            idempotency_key=idempotency_key,
            payload_hash=payload_hash,
            target_profile=target_profile,
            document_kind=document_kind,
            status=status,
            envelope_fingerprint=envelope_fingerprint,
        )
        stamp = _iso(now)
        with self.connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            if connection.execute(
                "SELECT 1 FROM commands WHERE command_id = ?",
                (command_id,),
            ).fetchone() is None:
                raise StateDBError("delivery job must reference a committed command")
            existing = _find_delivery_job_by_idempotency_key(connection, spec.idempotency_key)
            decision = classify_idempotency(
                existing,
                idempotency_key=spec.idempotency_key,
                payload_hash=spec.payload_hash,
                envelope_fingerprint=spec.envelope_fingerprint,
            )
            if not decision.accepted:
                if decision.conflict:
                    raise StateDBError("delivery idempotency conflict")
                return
            _insert_delivery_job(connection, spec, stamp, command_id=command_id)

    def claim_delivery_job(
        self,
        job_id: str,
        *,
        lease_owner: str,
        now: datetime | None = None,
        lease_seconds: int = 60,
        max_attempts: int = 3,
    ) -> bool:
        stamp_dt = now or _utc_now()
        stamp = _iso(stamp_dt)
        lease_until = _iso(stamp_dt + timedelta(seconds=lease_seconds))
        with self.connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute("SELECT * FROM delivery_jobs WHERE job_id = ?", (job_id,)).fetchone()
            if row is None:
                raise KeyError(job_id)
            row_dict = _row_to_dict(row)
            status = str(row_dict.get("status") or "")
            if status in {"succeeded", "quarantined"}:
                return False
            if status == "pending":
                pass
            elif status in {IdempotencyOutcome.REPLAYABLE, "failed_retryable"}:
                # Retry states may be reclaimed only once their explicit retry
                # deadline is due. An absent deadline is malformed, not due.
                next_retry_at = str(row_dict.get("next_retry_at") or "")
                if not next_retry_at or next_retry_at > stamp:
                    return False
            elif status in {"claimed", "executing"}:
                # A live lease belongs to its current owner; an expired lease can
                # be reclaimed by any worker without a pending-state reset.
                if _lease_is_live(row_dict, stamp_dt) and row_dict.get("lease_owner") not in {"", lease_owner}:
                    return False
            else:
                return False
            attempt_count = int(row_dict.get("attempt_count") or 0)
            if attempt_count >= max_attempts:
                connection.execute(
                    """
                    UPDATE delivery_jobs
                    SET status = 'quarantined', lease_owner = '', lease_until = '',
                        last_error_class = ?, updated_at = ?
                    WHERE job_id = ?
                    """,
                    ("lease_attempt_limit", stamp, job_id),
                )
                return False
            connection.execute(
                """
                UPDATE delivery_jobs
                SET status = 'claimed', lease_owner = ?, lease_until = ?,
                    updated_at = ?
                WHERE job_id = ?
                """,
                (lease_owner, lease_until, stamp, job_id),
            )
            return True

    def quarantine_transport_delivery(
        self, job_id: str, *, expected_updated_at: str, now: datetime | None = None
    ) -> None:
        """Terminalize only an unleased exact version; never erase success or payload."""
        stamp_dt = now or _utc_now()
        with self.connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute("SELECT * FROM delivery_jobs WHERE job_id = ?", (job_id,)).fetchone()
            if row is None:
                raise KeyError(job_id)
            current = _row_to_dict(row)
            if current.get("status") in {"succeeded", "quarantined"}:
                return
            if current.get("updated_at") != expected_updated_at or _lease_is_live(current, stamp_dt):
                raise StaleOwnerRejected("transport_quarantine_version_or_lease")
            if connection.execute("SELECT 1 FROM delivery_payloads WHERE idempotency_key = ?",
                                  (current["idempotency_key"],)).fetchone() is None:
                raise StateDBError("transport_quarantine_payload_missing")
            connection.execute(
                """UPDATE delivery_jobs SET status = 'quarantined', lease_owner = '', lease_until = '',
                   next_retry_at = '', last_error_class = CASE WHEN last_error_class = ''
                   THEN 'transport_max_deliver' ELSE last_error_class END, updated_at = ? WHERE job_id = ?""",
                (_iso(stamp_dt), job_id),
            )

    def record_replayable_attempt(
        self,
        job_id: str,
        *,
        lease_owner: str = "",
        now: datetime | None = None,
        max_attempts: int = 3,
        next_retry_seconds: int = 60,
    ) -> str:
        stamp_dt = now or _utc_now()
        stamp = _iso(stamp_dt)
        next_retry_at = _iso(stamp_dt + timedelta(seconds=next_retry_seconds))
        with self.connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute("SELECT * FROM delivery_jobs WHERE job_id = ?", (job_id,)).fetchone()
            if row is None:
                raise KeyError(job_id)
            row_dict = _row_to_dict(row)
            if lease_owner:
                stale_owner = (
                    row_dict.get("lease_owner") != lease_owner
                    or not _lease_is_live(row_dict, stamp_dt)
                )
            else:
                stale_owner = _lease_is_live(row_dict, stamp_dt)
            if stale_owner:
                return "stale_owner_rejected"
            attempt_count = int(row["attempt_count"] or 0) + 1
            if attempt_count >= max_attempts:
                status = "quarantined"
                # The cap explains terminal status, not the remote failure.
                # Keep uncertainty visible for later read-only reconciliation.
                last_error_class = row_dict.get("last_error_class") or "remote_outcome_uncertain"
                next_retry_at = ""
            else:
                status = IdempotencyOutcome.REPLAYABLE
                last_error_class = "remote_outcome_uncertain"
            connection.execute(
                """
                UPDATE delivery_jobs
                SET status = ?, attempt_count = ?, next_retry_at = ?,
                    lease_owner = '', lease_until = '', last_error_class = ?, updated_at = ?
                WHERE job_id = ?
                """,
                (status, attempt_count, next_retry_at, last_error_class, stamp, job_id),
            )
            return status

    def mark_delivery_executing(
        self,
        job_id: str,
        *,
        lease_owner: str,
        now: datetime | None = None,
    ) -> bool:
        stamp_dt = now or _utc_now()
        stamp = _iso(stamp_dt)
        with self.connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute("SELECT * FROM delivery_jobs WHERE job_id = ?", (job_id,)).fetchone()
            if row is None:
                raise KeyError(job_id)
            row_dict = _row_to_dict(row)
            if row_dict.get("lease_owner") != lease_owner or not _lease_is_live(row_dict, stamp_dt):
                return False
            connection.execute(
                "UPDATE delivery_jobs SET status = 'executing', updated_at = ? WHERE job_id = ?",
                (stamp, job_id),
            )
            return True

    def record_delivery_evidence(
        self,
        job_id: str,
        *,
        status: str,
        dataset_ref: str = "",
        document_ref: str = "",
        run: str = "",
        last_error_class: str = "",
        observed_at: datetime | None = None,
    ) -> None:
        stamp = _iso(observed_at)
        if status not in {"succeeded", "failed_retryable", "quarantined", "replayable"}:
            raise ValueError("unsupported delivery evidence status")
        with self.connect() as connection:
            connection.execute(
                """
                UPDATE delivery_jobs
                SET status = ?, index_target_id = ?, index_document_id = ?,
                    index_run_id = ?, last_error_class = ?, last_reconciled_at = ?,
                    lease_owner = '', lease_until = '', updated_at = ?
                WHERE job_id = ?
                """,
                (status, dataset_ref, document_ref, run, last_error_class, stamp, stamp, job_id),
            )

    def complete_delivery_with_evidence(
        self,
        job_id: str,
        *,
        lease_owner: str,
        status: str,
        dataset_ref: str = "",
        document_ref: str = "",
        run: str = "",
        last_error_class: str = "",
        observed_at: datetime | None = None,
        now: datetime | None = None,
    ) -> bool:
        stamp_dt = now or _utc_now()
        stamp = _iso(stamp_dt)
        evidence_stamp = _iso(observed_at or stamp_dt)
        if status not in {"succeeded", "failed_retryable", "quarantined"}:
            raise ValueError("unsupported delivery completion status")
        with self.connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute("SELECT * FROM delivery_jobs WHERE job_id = ?", (job_id,)).fetchone()
            if row is None:
                raise KeyError(job_id)
            row_dict = _row_to_dict(row)
            if row_dict.get("lease_owner") != lease_owner or not _lease_is_live(row_dict, stamp_dt):
                return False
            connection.execute(
                """
                UPDATE delivery_jobs
                SET status = ?, index_target_id = ?, index_document_id = ?,
                    index_run_id = ?, last_error_class = ?, last_reconciled_at = ?,
                    lease_owner = '', lease_until = '', updated_at = ?
                WHERE job_id = ?
                """,
                (status, dataset_ref, document_ref, run, last_error_class, evidence_stamp, stamp, job_id),
            )
            audit_id = "source-correction:" + job_id
            if connection.execute("SELECT 1 FROM domain_records WHERE domain_record_id = ?", (audit_id,)).fetchone():
                connection.execute(
                    """INSERT INTO command_results (result_id, command_id, decision, domain_versions_written, error_class, created_at)
                       VALUES (?, ?, ?, ?, ?, ?)""",
                    (_new_id("correction_attempt"), row_dict["command_id"], "procedural_source_attempt_" + status,
                     _json_dumps({"job_id": job_id, "correction_audit_id": audit_id, "run": run,
                                  "document_ref": document_ref, "dataset_ref": dataset_ref}), last_error_class, stamp),
                )
                connection.execute("UPDATE delivery_jobs SET attempt_count = attempt_count + 1 WHERE job_id = ?", (job_id,))
            return True

    def record_failed_retryable_attempt(
        self,
        job_id: str,
        *,
        run: str = "",
        dataset_ref: str = "",
        document_ref: str = "",
        error_class: str = "async_parse_failed",
        lease_owner: str = "",
        observed_at: datetime | None = None,
        now: datetime | None = None,
        max_attempts: int = 3,
        next_retry_seconds: int = 60,
    ) -> str:
        stamp_dt = now or _utc_now()
        stamp = _iso(stamp_dt)
        evidence_stamp = _iso(observed_at or stamp_dt)
        next_retry_at = _iso(stamp_dt + timedelta(seconds=next_retry_seconds))
        with self.connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute("SELECT * FROM delivery_jobs WHERE job_id = ?", (job_id,)).fetchone()
            if row is None:
                raise KeyError(job_id)
            row_dict = _row_to_dict(row)
            if lease_owner:
                stale_owner = (
                    row_dict.get("lease_owner") != lease_owner
                    or not _lease_is_live(row_dict, stamp_dt)
                )
            else:
                stale_owner = _lease_is_live(row_dict, stamp_dt)
            if stale_owner:
                return "stale_owner_rejected"
            attempt_count = int(row["attempt_count"] or 0) + 1
            if attempt_count >= max_attempts:
                status = "quarantined"
                next_retry_at = ""
            else:
                status = "failed_retryable"
            connection.execute(
                """
                UPDATE delivery_jobs
                SET status = ?, attempt_count = ?, next_retry_at = ?,
                    index_target_id = ?, index_document_id = ?, index_run_id = ?,
                    lease_owner = '', lease_until = '', last_error_class = ?,
                    last_reconciled_at = ?, updated_at = ?
                WHERE job_id = ?
                """,
                (
                    status,
                    attempt_count,
                    next_retry_at,
                    dataset_ref,
                    document_ref,
                    run,
                    error_class,
                    evidence_stamp,
                    stamp,
                    job_id,
                ),
            )
            return status

    def consume_inbox_with_command(
        self,
        *,
        inbox_event_id: str,
        command_id: str,
        command_type: str,
        idempotency_key: str,
        payload_hash: str,
        envelope_fingerprint: str = "",
        result: CommandResultSpec,
        domain_records: Iterable[DomainRecordSpec],
        delivery_jobs: Iterable[DeliveryJobSpec],
        resource_id_hash: str = "",
        session_id_hash: str = "",
        input_epoch: str = "",
        now: datetime | None = None,
        inject_failure_at: str = "",
    ) -> CommandTransactionResult:
        return self.command_transaction().execute(
            command_id=command_id,
            command_type=command_type,
            idempotency_key=idempotency_key,
            payload_hash=payload_hash,
            envelope_fingerprint=envelope_fingerprint,
            result=result,
            domain_records=domain_records,
            delivery_jobs=delivery_jobs,
            inbox_event_id=inbox_event_id,
            resource_id_hash=resource_id_hash,
            session_id_hash=session_id_hash,
            input_epoch=input_epoch,
            now=now,
            inject_failure_at=inject_failure_at,
        )

    def get_delivery_job(self, job_id: str) -> dict | None:
        return self.get_row("delivery_jobs", "job_id", job_id)

    def list_delivery_jobs(
        self,
        *,
        status: str,
        limit: int = 50,
        due_at: datetime | None = None,
        document_kind: str = "",
        target_profile: str = "",
        job_ids: Iterable[str] = (),
    ) -> list[dict]:
        query = """
            SELECT * FROM delivery_jobs
            WHERE status = ?
        """
        arguments: list[object] = [status]
        if due_at is not None:
            query += " AND (next_retry_at = '' OR next_retry_at <= ?)"
            arguments.append(_iso(due_at))
        if document_kind:
            query += " AND document_kind = ?"
            arguments.append(document_kind)
        if target_profile:
            query += " AND target_profile = ?"
            arguments.append(target_profile)
        normalized_job_ids = _normalized_job_ids(job_ids)
        if normalized_job_ids:
            placeholders = ", ".join("?" for _ in normalized_job_ids)
            query += f" AND job_id IN ({placeholders})"
            arguments.extend(normalized_job_ids)
        query += " ORDER BY created_at ASC, rowid ASC LIMIT ?"
        arguments.append(int(limit))
        with self.connect() as connection:
            rows = connection.execute(
                query,
                arguments,
            ).fetchall()
        return [_row_to_dict(row) for row in rows]

    def record_delivery_payload(
        self,
        payload: Mapping[str, object],
        *,
        now: datetime | None = None,
    ) -> str:
        """Persist the redacted wire payload for later delivery; returns an outcome.

        Idempotent and fail-closed: re-recording the same idempotency_key with
        the same canonical envelope is ``already_present``; a different envelope
        (including metadata-only changes) is a ``conflict`` and the stored
        payload is NOT overwritten. Legacy rows without a fingerprint conflict.
        """
        idempotency_key = str(payload.get("idempotencyKey") or "")
        payload_hash = str(payload.get("contentHash") or "")
        if not idempotency_key:
            raise ValueError("idempotencyKey is required")
        if not payload_hash:
            raise ValueError("contentHash is required")
        fingerprint = envelope_fingerprint(payload)
        canonical_payload_json = _json_dumps(payload)
        archive_result = None
        if self._payload_archive is not None:
            # Publish immutable bytes before the metadata commit. If the database
            # commit fails, the reconcile lane can classify the object as an orphan;
            # a committed metadata ref never points at a payload that was not first
            # durably written and hash-verified.
            archive_result = self._payload_archive.write_text(canonical_payload_json)
        with self.connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            existing = connection.execute(
                """
                SELECT idempotency_key, payload_hash, envelope_fingerprint
                FROM delivery_payloads WHERE idempotency_key = ?
                """,
                (idempotency_key,),
            ).fetchone()
            if existing is not None:
                decision = classify_idempotency(
                    _row_to_dict(existing),
                    idempotency_key=idempotency_key,
                    payload_hash=payload_hash,
                    envelope_fingerprint=fingerprint,
                )
                if decision.duplicate:
                    return "already_present"
                return "conflict"
            canonical_bytes = canonical_payload_json.encode("utf-8")
            if archive_result is None:
                stored_payload_json = canonical_payload_json
                storage_kind = "sqlite_inline"
                payload_ref = ""
                payload_bytes = len(canonical_bytes)
                payload_compressed_bytes = 0
                payload_codec = ""
            else:
                stored_payload_json = ""
                storage_kind = "archive_zstd"
                payload_ref = archive_result.payload_ref
                payload_bytes = archive_result.payload_bytes
                payload_compressed_bytes = archive_result.payload_compressed_bytes
                payload_codec = archive_result.payload_codec
            scan_project, scan_document_type = payload_scan_metadata(payload)
            try:
                connection.execute(
                    """
                    INSERT INTO delivery_payloads (
                        idempotency_key, payload_hash, envelope_fingerprint,
                        payload_json, recorded_at, storage_kind, payload_ref,
                        payload_bytes, payload_compressed_bytes, payload_codec,
                        payload_project, payload_document_type
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        idempotency_key,
                        payload_hash,
                        fingerprint,
                        stored_payload_json,
                        _iso(now),
                        storage_kind,
                        payload_ref,
                        payload_bytes,
                        payload_compressed_bytes,
                        payload_codec,
                        scan_project,
                        scan_document_type,
                    ),
                )
            except sqlite3.IntegrityError:
                return "conflict"
            return "recorded"

    def apply_backfill_payload(
        self,
        payload: Mapping[str, object],
        *,
        event_id: str,
        command_id: str,
        result: CommandResultSpec,
        domain_records: Iterable[DomainRecordSpec],
        delivery_jobs: Iterable[DeliveryJobSpec],
        now: datetime | None = None,
    ) -> str:
        """Atomically apply one backfill envelope (inbox+command+job+payload).

        A matching existing command is an idempotent re-sync: the payload
        fill-gap is verified against the stored command (and jobs for
        REPLAYABLE rows, whose terminal status otherwise bypasses the
        fingerprint check) and no unconsumed duplicate inbox row is added.
        With no command, a pre-existing unconsumed accepted inbox row is
        resumed and consumed by the command created in the same transaction;
        a delivery_payloads conflict rolls back every other write.
        """
        plain_payload = plain_json_value(payload)
        if not isinstance(plain_payload, dict):
            raise ValueError("payload must be a mapping")
        idempotency_key = str(plain_payload.get("idempotencyKey") or "")
        payload_hash = str(plain_payload.get("contentHash") or "")
        if not idempotency_key:
            raise ValueError("idempotencyKey is required")
        if not payload_hash:
            raise ValueError("contentHash is required")
        fingerprint = envelope_fingerprint(plain_payload)
        stamp_dt = now or _utc_now()
        stamp = _iso(stamp_dt)
        lease_until = _iso(stamp_dt + timedelta(seconds=60))
        domain_specs = tuple(domain_records)
        job_specs = tuple(delivery_jobs)
        canonical_payload_json = _json_dumps(plain_payload)
        archive_result = None
        if self._payload_archive is not None:
            archive_result = self._payload_archive.write_text(canonical_payload_json)
        with self.connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            try:

                def _payload_outcome() -> str:
                    row = connection.execute(
                        "SELECT * FROM delivery_payloads WHERE idempotency_key = ?",
                        (idempotency_key,),
                    ).fetchone()
                    if row is None:
                        return "absent"
                    decision = classify_idempotency(
                        _row_to_dict(row),
                        idempotency_key=idempotency_key,
                        payload_hash=payload_hash,
                        envelope_fingerprint=fingerprint,
                    )
                    return "duplicate" if decision.duplicate else "conflict"

                def _insert_payload_row() -> None:
                    if archive_result is None:
                        stored_payload_json = canonical_payload_json
                        storage_kind = "sqlite_inline"
                        payload_ref = ""
                        payload_bytes = len(canonical_payload_json.encode("utf-8"))
                        payload_compressed_bytes = 0
                        payload_codec = ""
                    else:
                        stored_payload_json = ""
                        storage_kind = "archive_zstd"
                        payload_ref = archive_result.payload_ref
                        payload_bytes = archive_result.payload_bytes
                        payload_compressed_bytes = archive_result.payload_compressed_bytes
                        payload_codec = archive_result.payload_codec
                    scan_project, scan_document_type = payload_scan_metadata(plain_payload)
                    connection.execute(
                        """
                        INSERT INTO delivery_payloads (
                            idempotency_key, payload_hash, envelope_fingerprint,
                            payload_json, recorded_at, storage_kind, payload_ref,
                            payload_bytes, payload_compressed_bytes, payload_codec,
                            payload_project, payload_document_type
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            idempotency_key,
                            payload_hash,
                            fingerprint,
                            stored_payload_json,
                            stamp,
                            storage_kind,
                            payload_ref,
                            payload_bytes,
                            payload_compressed_bytes,
                            payload_codec,
                            scan_project,
                            scan_document_type,
                        ),
                    )

                def _insert_inbox_row(outcome: str, reason: str) -> str:
                    event = event_id or _new_id("inbox")
                    while connection.execute(
                        "SELECT 1 FROM inbox_events WHERE event_id = ?", (event,)
                    ).fetchone() is not None:
                        event = f"{event}_{uuid.uuid4().hex[:12]}"
                    connection.execute(
                        """
                        INSERT INTO inbox_events (
                            event_id, idempotency_key, payload_hash, envelope_fingerprint,
                            source, kind, target_profile, payload_ref, received_at,
                            persisted_at, accept_outcome, outcome_reason, created_at, updated_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            event,
                            idempotency_key,
                            payload_hash,
                            fingerprint,
                            _json_dumps(plain_payload.get("source") or {}),
                            str(plain_payload.get("kind") or ""),
                            str(plain_payload.get("targetProfile") or ""),
                            "",
                            stamp,
                            stamp,
                            outcome,
                            reason,
                            stamp,
                            stamp,
                        ),
                    )
                    return event

                def _matches(row: Mapping[str, object]) -> bool:
                    return (
                        str(row.get("envelope_fingerprint") or "") == fingerprint
                        and bool(fingerprint)
                        and str(row.get("payload_hash") or "") == payload_hash
                    )

                def _fill_gap_payload() -> str:
                    outcome = _payload_outcome()
                    if outcome == "absent":
                        _insert_payload_row()
                        return "already_present"
                    if outcome == "duplicate":
                        return "already_present"
                    connection.rollback()
                    return "conflict"

                command_row = connection.execute(
                    """
                    SELECT * FROM commands
                    WHERE idempotency_key = ?
                    ORDER BY created_at ASC
                    LIMIT 1
                    """,
                    (idempotency_key,),
                ).fetchone()
                if command_row is not None:
                    command_dict = _row_to_dict(command_row)
                    decision = classify_idempotency(
                        command_dict,
                        idempotency_key=idempotency_key,
                        payload_hash=payload_hash,
                        envelope_fingerprint=fingerprint,
                    )
                    if decision.outcome == IdempotencyOutcome.REPLAYABLE:
                        job_rows = connection.execute(
                            "SELECT * FROM delivery_jobs WHERE idempotency_key = ?",
                            (idempotency_key,),
                        ).fetchall()
                        if not _matches(command_dict) or any(
                            not _matches(_row_to_dict(row)) for row in job_rows
                        ):
                            _insert_inbox_row("conflict", "replayable_envelope_mismatch")
                            connection.commit()
                            return "conflict"
                        outcome = _fill_gap_payload()
                        if outcome == "already_present":
                            connection.commit()
                        return outcome
                    if decision.duplicate:
                        outcome = _fill_gap_payload()
                        if outcome == "already_present":
                            connection.commit()
                        return outcome
                    _insert_inbox_row(decision.outcome, decision.reason)
                    connection.commit()
                    return "conflict"

                if _payload_outcome() == "conflict":
                    connection.rollback()
                    return "conflict"

                inbox_row = connection.execute(
                    """
                    SELECT * FROM inbox_events
                    WHERE idempotency_key = ?
                    AND accept_outcome IN ('accepted', 'quarantined', 'replayable')
                    ORDER BY created_at ASC
                    LIMIT 1
                    """,
                    (idempotency_key,),
                ).fetchone()
                consume_event_id = ""
                if inbox_row is not None:
                    inbox_dict = _row_to_dict(inbox_row)
                    inbox_decision = classify_idempotency(
                        inbox_dict,
                        idempotency_key=idempotency_key,
                        payload_hash=payload_hash,
                        envelope_fingerprint=fingerprint,
                    )
                    if inbox_decision.outcome == IdempotencyOutcome.REPLAYABLE and not _matches(inbox_dict):
                        _insert_inbox_row("conflict", "replayable_envelope_mismatch")
                        connection.commit()
                        return "conflict"
                    if inbox_decision.conflict:
                        _insert_inbox_row("conflict", inbox_decision.reason)
                        connection.commit()
                        return "conflict"
                    if not str(inbox_dict.get("consumed_by_command_id") or ""):
                        consume_event_id = str(inbox_dict.get("event_id") or "")
                if not consume_event_id:
                    consume_event_id = _insert_inbox_row(
                        IdempotencyOutcome.ACCEPTED, "new_idempotency_key"
                    )

                delivery_plan = _plan_delivery_jobs(connection, job_specs)
                if delivery_plan.conflict is not None or (job_specs and not delivery_plan.to_insert):
                    connection.rollback()
                    return "conflict"

                connection.execute(
                    """
                    INSERT INTO commands (
                        command_id, command_type, resource_id_hash, session_id_hash,
                        idempotency_key, payload_hash, envelope_fingerprint,
                        input_epoch, status, lease_owner, lease_until,
                        attempt_count, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'claimed', ?, ?, 1, ?, ?)
                    """,
                    (
                        command_id,
                        "transcript_ingest",
                        "",
                        "",
                        idempotency_key,
                        payload_hash,
                        fingerprint,
                        "",
                        "command-transaction",
                        lease_until,
                        stamp,
                        stamp,
                    ),
                )
                _consume_inbox_event(connection, consume_event_id, command_id, stamp)
                connection.execute(
                    "UPDATE commands SET status = 'validated', updated_at = ? WHERE command_id = ?",
                    (stamp, command_id),
                )
                inserted_versions = [
                    _insert_domain_record(connection, spec, stamp, command_id=command_id)
                    for spec in domain_specs
                ]
                final_result = result
                if inserted_versions and result.domain_versions_written is None:
                    final_result = CommandResultSpec(
                        decision=result.decision,
                        result_payload_ref=result.result_payload_ref,
                        domain_versions_written={"domain_records": inserted_versions},
                        error_class=result.error_class,
                    )
                _insert_command_result(connection, command_id=command_id, result=final_result, stamp=stamp)
                for job in delivery_plan.to_insert:
                    _insert_delivery_job(connection, job, stamp, command_id=command_id)
                if _payload_outcome() == "absent":
                    _insert_payload_row()
                connection.execute(
                    "UPDATE commands SET status = 'completed', updated_at = ? WHERE command_id = ?",
                    (stamp, command_id),
                )
                connection.commit()
                return "applied"
            except sqlite3.IntegrityError:
                connection.rollback()
                return "conflict"
            except Exception:
                connection.rollback()
                raise

    def get_delivery_payload(self, idempotency_key: str) -> dict | None:
        row = self.get_row("delivery_payloads", "idempotency_key", idempotency_key)
        if row is None:
            return None
        storage_kind = str(row.get("storage_kind") or "sqlite_inline")
        if storage_kind == "archive_zstd":
            if self._payload_archive is None:
                return None
            payload_ref = str(row.get("payload_ref") or "")
            try:
                payload_json = self._payload_archive.read_text(payload_ref)
            except (PayloadArchiveError, ValueError, OSError):
                return None
            try:
                payload = json.loads(payload_json)
            except json.JSONDecodeError:
                return None
            return payload if isinstance(payload, dict) else None
        elif storage_kind != "sqlite_inline":
            return None
        from .payload_compaction import decode_payload_row
        return decode_payload_row(row)

    def get_effective_delivery_payload(self, idempotency_key: str) -> dict | None:
        original = self.get_delivery_payload(idempotency_key)
        job = self.get_row("delivery_jobs", "idempotency_key", idempotency_key)
        if original is None or job is None:
            return original
        audit = self.get_domain_record("source-correction:" + str(job["job_id"]))
        if audit is None:
            return original
        projection = json.loads(audit["projection_json"])
        corrected = copy.deepcopy(original)
        old_hash = original["payload"]["document"]["metadata"]["session_id_hash"]
        if not re.fullmatch(r"[0-9a-f]{64}", old_hash):
            raise StateDBError("source_correction_original_drift")
        corrected["payload"]["document"]["metadata"]["session_id_hash"] = "sha256:" + old_hash
        if (projection["old_payload"] != original or projection["corrected_payload"] != corrected
                or projection["job_id"] != job["job_id"]
                or job["document_kind"] != "repo_usage_pattern"
                or job["target_profile"] != "index-procedural-memory"):
            raise StateDBError("source_correction_original_drift")
        return corrected

    def retry_quarantined_delivery_job(
        self, job_id: str, *, expected_updated_at: str, reason: str,
        operator: str, now: datetime | None = None,
    ) -> str:
        """One audited retry of a terminally quarantined delivery job.

        Human-approved re-arm after the quarantine cause is remediated out of
        band. Resets the job to ``pending`` with a zeroed attempt count so the
        next drain/executor pass re-runs delivery from the retained payload.
        The audit record preserves the prior error class and the retry reason;
        the CAS preimage (``expected_updated_at``) rejects racing mutations.
        """
        stamp_dt = now or _utc_now()
        stamp = _iso(stamp_dt)
        if not str(reason or "").strip():
            raise ValueError("retry reason is required")
        if not str(operator or "").strip():
            raise ValueError("retry operator is required")
        with self.connect() as connection:
            connection.execute("PRAGMA synchronous=FULL")
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute("SELECT * FROM delivery_jobs WHERE job_id = ?", (job_id,)).fetchone()
            if row is None:
                raise KeyError(job_id)
            job = _row_to_dict(row)
            if job["status"] != "quarantined":
                raise StateDBError("retry_quarantine_requires_quarantined_status")
            if job["updated_at"] != expected_updated_at or _lease_is_live(job, stamp_dt):
                raise StaleOwnerRejected("retry_quarantine_preimage_or_lease")
            retained = connection.execute(
                "SELECT 1 FROM delivery_payloads WHERE idempotency_key = ?",
                (job["idempotency_key"],),
            ).fetchone()
            if retained is None:
                raise StateDBError("retry_quarantine_payload_missing")
            correction = connection.execute(
                "SELECT 1 FROM domain_records WHERE domain_record_id = ?",
                ("source-correction:" + job_id,),
            ).fetchone()
            if correction is not None:
                raise StateDBError("retry_quarantine_correction_reconcile_required")
            prior_attempts = connection.execute(
                "SELECT COUNT(*) FROM domain_records WHERE resource_id_hash = ? AND domain_kind = 'delivery_retry'",
                (job_id,),
            ).fetchone()[0]
            version = int(prior_attempts) + 1
            audit_id = f"retry-quarantine:{job_id}:{version}"
            projection = {
                "schema_version": "delivery_retry_quarantine.v1",
                "job_id": job_id,
                "idempotency_key": job["idempotency_key"],
                "document_kind": job["document_kind"],
                "target_profile": job["target_profile"],
                "historical_error": job["last_error_class"],
                "historical_attempt_count": job["attempt_count"],
                "reason": str(reason).strip(),
                "operator": str(operator).strip(),
            }
            connection.execute(
                """INSERT INTO domain_records (domain_record_id, command_id, resource_id_hash,
                   domain_kind, lifecycle_status, version, payload_hash, projection_json, created_at, updated_at)
                   VALUES (?, ?, ?, 'delivery_retry', 'preserved', ?, ?, ?, ?, ?)""",
                (audit_id, job["command_id"], job_id, version, job["payload_hash"], _json_dumps(projection), stamp, stamp),
            )
            connection.execute(
                """INSERT INTO command_results (result_id, command_id, decision, domain_versions_written, created_at)
                   VALUES (?, ?, 'delivery_retry_recorded', ?, ?)""",
                (audit_id, job["command_id"], _json_dumps({audit_id: version}), stamp),
            )
            connection.execute(
                """UPDATE delivery_jobs
                   SET status = 'pending', attempt_count = 0, next_retry_at = '',
                       lease_owner = '', lease_until = '', updated_at = ?
                   WHERE job_id = ? AND updated_at = ? AND status = 'quarantined'""",
                (stamp, job_id, expected_updated_at),
            )
            return audit_id

    def correct_procedural_source_hash(
        self, job_id: str, *, expected_updated_at: str,
        expected_payload_identity: str, lease_owner: str, now: datetime | None = None,
    ) -> str:
        """One audited metadata correction; preserve the original wire and job key."""
        stamp_dt = now or _utc_now()
        stamp = _iso(stamp_dt)
        if not lease_owner:
            raise ValueError("source correction lease owner is required")
        with self.connect() as connection:
            connection.execute("PRAGMA synchronous=FULL")
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute("SELECT * FROM delivery_jobs WHERE job_id = ?", (job_id,)).fetchone()
            if row is None:
                raise KeyError(job_id)
            job = _row_to_dict(row)
            audit_id = "source-correction:" + job_id
            if connection.execute("SELECT 1 FROM domain_records WHERE domain_record_id = ?", (audit_id,)).fetchone():
                raise StateDBError("source_correction_already_recorded_get_only")
            if (job["updated_at"] != expected_updated_at or _lease_is_live(job, stamp_dt)
                    or job["status"] != "replayable" or job["attempt_count"] != 1
                    or job["last_error_class"] != "remote_outcome_uncertain"
                    or job["document_kind"] != "repo_usage_pattern"
                    or job["target_profile"] != "index-procedural-memory"):
                raise StaleOwnerRejected("source_correction_preimage_or_lease")
            retained = connection.execute("SELECT * FROM delivery_payloads WHERE idempotency_key = ?", (job["idempotency_key"],)).fetchone()
            if retained is None:
                raise StateDBError("source_correction_payload_missing")
            from .payload_compaction import decode_payload_row
            original = decode_payload_row(retained)
            if original is None:
                raise StateDBError("source_correction_payload_decode_failed")
            identity = "sha256:" + hashlib.sha256(_json_dumps(original).encode()).hexdigest()
            if identity != expected_payload_identity:
                raise StateDBError("source_correction_payload_identity_mismatch")
            body = original["payload"]["document"]["body"]
            content_hash = "sha256:" + hashlib.sha256(body.encode()).hexdigest()
            if (content_hash != job["payload_hash"] or content_hash != retained["payload_hash"]
                    or content_hash != original["contentHash"]
                    or original["idempotencyKey"] != job["idempotency_key"]
                    or original["kind"] != job["document_kind"]
                    or original["targetProfile"] != job["target_profile"]):
                raise StateDBError("source_correction_payload_contract_mismatch")
            old_hash = original["payload"]["document"]["metadata"]["session_id_hash"]
            if not re.fullmatch(r"[0-9a-f]{64}", old_hash):
                raise StateDBError("source_correction_not_bare_sha256")
            corrected = copy.deepcopy(original)
            corrected["payload"]["document"]["metadata"]["session_id_hash"] = "sha256:" + old_hash
            projection = {
                "schema_version": "procedural_source_correction.v1", "job_id": job_id,
                "old_job": job, "old_payload": original, "corrected_payload": corrected,
                "old_payload_identity": identity,
                "new_payload_identity": "sha256:" + hashlib.sha256(_json_dumps(corrected).encode()).hexdigest(),
                "changed_field": "payload.document.metadata.session_id_hash",
                "scope": "raw_source_only", "historical_error": job["last_error_class"],
            }
            connection.execute(
                """INSERT INTO domain_records (domain_record_id, command_id, resource_id_hash,
                   domain_kind, lifecycle_status, version, payload_hash, projection_json, created_at, updated_at)
                   VALUES (?, ?, ?, 'procedural_source_correction', 'preserved', 1, ?, ?, ?, ?)""",
                (audit_id, job["command_id"], job_id, identity, _json_dumps(projection), stamp, stamp),
            )
            connection.execute(
                """INSERT INTO command_results (result_id, command_id, decision, domain_versions_written, created_at)
                   VALUES (?, ?, 'procedural_source_correction_preserved', ?, ?)""",
                (audit_id, job["command_id"], _json_dumps({audit_id: 1}), stamp),
            )
            connection.execute(
                """UPDATE delivery_jobs SET status = 'claimed', lease_owner = ?, lease_until = ?,
                   updated_at = ? WHERE job_id = ? AND updated_at = ?""",
                (lease_owner, _iso(stamp_dt + timedelta(seconds=600)), stamp, job_id, expected_updated_at),
            )
            return audit_id

    def get_domain_record(self, domain_record_id: str) -> dict | None:
        return self.get_row("domain_records", "domain_record_id", domain_record_id)

    def get_row(self, table: str, key_column: str, key_value: str) -> dict | None:
        _assert_safe_identifier(table)
        _assert_safe_identifier(key_column)
        with self.connect() as connection:
            row = connection.execute(
                f"SELECT * FROM {table} WHERE {key_column} = ?",
                (key_value,),
            ).fetchone()
        return _row_to_dict(row) if row else None

    def list_rows(self, table: str) -> list[dict]:
        _assert_safe_identifier(table)
        with self.connect() as connection:
            rows = connection.execute(f"SELECT * FROM {table} ORDER BY rowid").fetchall()
        return [_row_to_dict(row) for row in rows]

    def scalar(self, sql: str, params: Iterable[object] = ()) -> object:
        with self.connect() as connection:
            row = connection.execute(sql, tuple(params)).fetchone()
        return row[0] if row else None


class CommandTransaction:
    def __init__(self, state_db: RAGIngressStateDB):
        self._state_db = state_db
        self._connection: sqlite3.Connection | None = None

    @property
    def connection(self) -> sqlite3.Connection:
        if self._connection is None:
            raise RuntimeError("transaction connection is available only while executing")
        return self._connection

    def execute(
        self,
        *,
        command_id: str,
        command_type: str,
        idempotency_key: str,
        payload_hash: str,
        envelope_fingerprint: str = "",
        result: CommandResultSpec,
        domain_records: Iterable[DomainRecordSpec] = (),
        delivery_jobs: Iterable[DeliveryJobSpec],
        validate: Callable[["CommandTransaction"], None] | None = None,
        mutate: Callable[["CommandTransaction"], Mapping[str, object] | None] | None = None,
        inbox_event_id: str = "",
        resource_id_hash: str = "",
        session_id_hash: str = "",
        input_epoch: str = "",
        lease_owner: str = "command-transaction",
        lease_seconds: int = 60,
        now: datetime | None = None,
        inject_failure_at: str = "",
    ) -> CommandTransactionResult:
        stamp_dt = now or _utc_now()
        stamp = _iso(stamp_dt)
        lease_until = _iso(stamp_dt + timedelta(seconds=lease_seconds))
        domain_specs = tuple(domain_records)
        job_specs = tuple(delivery_jobs)
        with self._state_db.connect() as connection:
            self._connection = connection
            connection.execute("BEGIN IMMEDIATE")
            try:
                existing = connection.execute(
                    """
                    SELECT * FROM commands
                    WHERE idempotency_key = ?
                    ORDER BY created_at ASC
                    LIMIT 1
                    """,
                    (idempotency_key,),
                ).fetchone()
                decision = classify_idempotency(
                    _row_to_dict(existing) if existing else None,
                    idempotency_key=idempotency_key,
                    payload_hash=payload_hash,
                    envelope_fingerprint=envelope_fingerprint,
                )
                if not decision.accepted:
                    connection.rollback()
                    return CommandTransactionResult(command_id, decision.outcome, ())
                try:
                    connection.execute(
                        """
                        INSERT INTO commands (
                            command_id, command_type, resource_id_hash, session_id_hash,
                            idempotency_key, payload_hash, envelope_fingerprint,
                            input_epoch, status, lease_owner, lease_until,
                            attempt_count, created_at, updated_at
                        )
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'claimed', ?, ?, 1, ?, ?)
                        """,
                        (
                            command_id,
                            command_type,
                            resource_id_hash,
                            session_id_hash,
                            idempotency_key,
                            payload_hash,
                            envelope_fingerprint,
                            input_epoch,
                            lease_owner,
                            lease_until,
                            stamp,
                            stamp,
                        ),
                    )
                except sqlite3.IntegrityError:
                    connection.rollback()
                    return CommandTransactionResult(command_id, "conflict", ())
                if inbox_event_id:
                    _consume_inbox_event(connection, inbox_event_id, command_id, stamp)
                _maybe_fail(inject_failure_at, "claim")

                try:
                    if validate is not None:
                        validate(self)
                except ValidationRejected as exc:
                    connection.execute(
                        """
                        UPDATE commands
                        SET status = 'validation_failed', last_error_class = ?, updated_at = ?
                        WHERE command_id = ?
                        """,
                        (exc.error_class, stamp, command_id),
                    )
                    _insert_command_result(
                        connection,
                        command_id=command_id,
                        result=CommandResultSpec(decision=exc.decision, error_class=exc.error_class),
                        stamp=stamp,
                    )
                    connection.commit()
                    return CommandTransactionResult(command_id, "validation_failed", ())
                _maybe_fail(inject_failure_at, "validate")

                connection.execute(
                    "UPDATE commands SET status = 'validated', updated_at = ? WHERE command_id = ?",
                    (stamp, command_id),
                )
                delivery_plan = _plan_delivery_jobs(connection, job_specs)
                if delivery_plan.conflict is not None:
                    connection.execute(
                        """
                        UPDATE commands
                        SET status = 'quarantined', last_error_class = ?, updated_at = ?
                        WHERE command_id = ?
                        """,
                        ("idempotency_conflict", stamp, command_id),
                    )
                    _insert_command_result(
                        connection,
                        command_id=command_id,
                        result=CommandResultSpec(decision="conflict", error_class="idempotency_conflict"),
                        stamp=stamp,
                    )
                    connection.commit()
                    return CommandTransactionResult(command_id, "quarantined", ())
                if job_specs and not delivery_plan.to_insert:
                    _insert_command_result(
                        connection,
                        command_id=command_id,
                        result=CommandResultSpec(decision="duplicate"),
                        stamp=stamp,
                    )
                    connection.execute(
                        "UPDATE commands SET status = 'completed', updated_at = ? WHERE command_id = ?",
                        (stamp, command_id),
                    )
                    connection.commit()
                    return CommandTransactionResult(
                        command_id,
                        "completed",
                        tuple(delivery_plan.duplicate_job_ids),
                    )
                domain_versions = mutate(self) if mutate is not None else None
                _maybe_fail(inject_failure_at, "mutate")

                inserted_versions = []
                for domain_record in domain_specs:
                    inserted_versions.append(
                        _insert_domain_record(connection, domain_record, stamp, command_id=command_id)
                    )
                _maybe_fail(inject_failure_at, "domain")

                final_result = result
                if (domain_versions is not None or inserted_versions) and result.domain_versions_written is None:
                    final_result = CommandResultSpec(
                        decision=result.decision,
                        result_payload_ref=result.result_payload_ref,
                        domain_versions_written=domain_versions or {"domain_records": inserted_versions},
                        error_class=result.error_class,
                    )
                _insert_command_result(connection, command_id=command_id, result=final_result, stamp=stamp)
                _maybe_fail(inject_failure_at, "result")

                inserted_job_ids: list[str] = []
                for job in delivery_plan.to_insert:
                    _insert_delivery_job(connection, job, stamp, command_id=command_id)
                    inserted_job_ids.append(job.job_id)
                _maybe_fail(inject_failure_at, "jobs")

                connection.execute(
                    "UPDATE commands SET status = 'completed', updated_at = ? WHERE command_id = ?",
                    (stamp, command_id),
                )
                _maybe_fail(inject_failure_at, "commit")
                connection.commit()
                return CommandTransactionResult(
                    command_id=command_id,
                    status="completed",
                    delivery_job_ids=tuple(delivery_plan.duplicate_job_ids + inserted_job_ids),
                )
            except Exception:
                connection.rollback()
                raise
            finally:
                self._connection = None


def _consume_inbox_event(connection: sqlite3.Connection, event_id: str, command_id: str, stamp: str) -> None:
    cursor = connection.execute(
        """
        UPDATE inbox_events
        SET consumed_by_command_id = ?, consumed_at = ?, updated_at = ?
        WHERE event_id = ? AND consumed_by_command_id = ''
        """,
        (command_id, stamp, stamp, event_id),
    )
    if cursor.rowcount != 1:
        raise StateDBError("inbox event is missing or already consumed")


def _insert_command_result(
    connection: sqlite3.Connection,
    *,
    command_id: str,
    result: CommandResultSpec,
    stamp: str,
) -> None:
    connection.execute(
        """
        INSERT INTO command_results (
            result_id, command_id, decision, result_payload_ref,
            domain_versions_written, error_class, created_at
        )
        VALUES (?, ?, ?, ?, ?, ?, ?)
        """,
        (
            _new_id("cmdres"),
            command_id,
            result.decision,
            result.result_payload_ref,
            _json_dumps(result.domain_versions_written or {}),
            result.error_class,
            stamp,
        ),
    )


def _insert_delivery_job(
    connection: sqlite3.Connection,
    job: DeliveryJobSpec,
    stamp: str,
    *,
    command_id: str,
) -> None:
    connection.execute(
        """
        INSERT INTO delivery_jobs (
            job_id, command_id, idempotency_key, payload_hash,
            envelope_fingerprint, target_profile, document_kind, status,
            next_retry_at, created_at, updated_at
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            job.job_id,
            command_id,
            job.idempotency_key,
            job.payload_hash,
            job.envelope_fingerprint,
            job.target_profile,
            job.document_kind,
            job.status,
            job.next_retry_at,
            stamp,
            stamp,
        ),
    )


def _insert_domain_record(
    connection: sqlite3.Connection,
    domain_record: DomainRecordSpec,
    stamp: str,
    *,
    command_id: str,
) -> dict:
    version = _next_domain_record_version(
        connection,
        resource_id_hash=domain_record.resource_id_hash,
        domain_kind=domain_record.domain_kind,
    )
    connection.execute(
        """
        INSERT INTO domain_records (
            domain_record_id, command_id, resource_id_hash, session_id_hash,
            domain_kind, lifecycle_status, version, payload_hash, payload_ref,
            projection_json, created_at, updated_at
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            domain_record.domain_record_id,
            command_id,
            domain_record.resource_id_hash,
            domain_record.session_id_hash,
            domain_record.domain_kind,
            domain_record.lifecycle_status,
            version,
            domain_record.payload_hash,
            domain_record.payload_ref,
            _json_dumps(domain_record.projection or {}),
            stamp,
            stamp,
        ),
    )
    return {
        "domain_record_id": domain_record.domain_record_id,
        "domain_kind": domain_record.domain_kind,
        "version": version,
    }


def _next_domain_record_version(
    connection: sqlite3.Connection,
    *,
    resource_id_hash: str,
    domain_kind: str,
) -> int:
    row = connection.execute(
        """
        SELECT COALESCE(MAX(version), 0) + 1
        FROM domain_records
        WHERE resource_id_hash = ? AND domain_kind = ?
        """,
        (resource_id_hash, domain_kind),
    ).fetchone()
    return int(row[0])


@dataclass(frozen=True)
class _DeliveryPlan:
    to_insert: tuple[DeliveryJobSpec, ...]
    duplicate_job_ids: list[str]
    conflict: IdempotencyDecision | None = None


def _plan_delivery_jobs(connection: sqlite3.Connection, jobs: tuple[DeliveryJobSpec, ...]) -> _DeliveryPlan:
    to_insert: list[DeliveryJobSpec] = []
    duplicate_job_ids: list[str] = []
    planned_keys: dict[str, dict] = {}
    for job in jobs:
        planned = planned_keys.get(job.idempotency_key)
        decision = classify_idempotency(
            planned,
            idempotency_key=job.idempotency_key,
            payload_hash=job.payload_hash,
            envelope_fingerprint=job.envelope_fingerprint,
        )
        existing_job_id = str(planned["job_id"]) if planned else job.job_id
        if decision.outcome == IdempotencyOutcome.ACCEPTED:
            existing = _find_delivery_job_by_idempotency_key(connection, job.idempotency_key)
            if existing is not None:
                existing_job_id = str(existing.get("job_id") or job.job_id)
            decision = classify_idempotency(
                existing,
                idempotency_key=job.idempotency_key,
                payload_hash=job.payload_hash,
                envelope_fingerprint=job.envelope_fingerprint,
            )
        if decision.outcome == IdempotencyOutcome.DUPLICATE:
            duplicate_job_ids.append(existing_job_id)
            continue
        if decision.outcome != IdempotencyOutcome.ACCEPTED:
            return _DeliveryPlan((), duplicate_job_ids, decision)
        to_insert.append(job)
        planned_keys[job.idempotency_key] = {
            "idempotency_key": job.idempotency_key,
            "payload_hash": job.payload_hash,
            "envelope_fingerprint": job.envelope_fingerprint,
            "job_id": job.job_id,
        }
    return _DeliveryPlan(tuple(to_insert), duplicate_job_ids)


def _find_delivery_job_by_idempotency_key(connection: sqlite3.Connection, idempotency_key: str) -> dict | None:
    row = connection.execute(
        """
        SELECT * FROM delivery_jobs
        WHERE idempotency_key = ?
        ORDER BY created_at ASC
        LIMIT 1
        """,
        (idempotency_key,),
    ).fetchone()
    return _row_to_dict(row) if row else None


def _maybe_fail(inject_failure_at: str, stage: str) -> None:
    if inject_failure_at == stage:
        raise InjectedTransactionFailure(f"injected failure at {stage}")


def _lease_is_live(row: Mapping[str, object], now: datetime) -> bool:
    lease_until = str(row.get("lease_until") or "")
    if not lease_until:
        return False
    try:
        parsed = datetime.fromisoformat(lease_until)
    except ValueError:
        return False
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed > now


def _row_to_dict(row: sqlite3.Row | None) -> dict:
    if row is None:
        return {}
    return {key: row[key] for key in row.keys()}


def _json_dumps(value: object) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def _new_id(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex}"


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _iso(value: datetime | None = None) -> str:
    stamp = value or _utc_now()
    if stamp.tzinfo is None:
        stamp = stamp.replace(tzinfo=timezone.utc)
    return stamp.astimezone(timezone.utc).isoformat()


def _normalized_job_ids(job_ids: Iterable[str]) -> tuple[str, ...]:
    if isinstance(job_ids, str):
        job_ids = (job_ids,)
    return tuple(dict.fromkeys(str(job_id or "") for job_id in job_ids))


def _assert_safe_identifier(value: str) -> None:
    if not value.replace("_", "").isalnum():
        raise ValueError("unsafe SQL identifier")


def _table_exists(connection: sqlite3.Connection, table: str) -> bool:
    row = connection.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?",
        (table,),
    ).fetchone()
    return row is not None


def _column_names(connection: sqlite3.Connection, table: str) -> set[str]:
    if not _table_exists(connection, table):
        return set()
    return {str(row[1]) for row in connection.execute(f"PRAGMA table_info({table})").fetchall()}


def _ensure_column(connection: sqlite3.Connection, table: str, column: str, ddl: str) -> None:
    _assert_safe_identifier(table)
    _assert_safe_identifier(column)
    if column in _column_names(connection, table):
        return
    connection.execute(f"ALTER TABLE {table} ADD COLUMN {column} {ddl}")


def _copy_column_if_present(
    connection: sqlite3.Connection,
    table: str,
    *,
    old_column: str,
    new_column: str,
) -> None:
    _assert_safe_identifier(table)
    _assert_safe_identifier(old_column)
    _assert_safe_identifier(new_column)
    columns = _column_names(connection, table)
    if old_column not in columns or new_column not in columns:
        return
    connection.execute(
        f"""
        UPDATE {table}
        SET {new_column} = {old_column}
        WHERE ({new_column} IS NULL OR {new_column} = '')
          AND {old_column} IS NOT NULL
          AND {old_column} != ''
        """
    )


def _migrate_backend_neutral_delivery_schema(connection: sqlite3.Connection) -> None:
    _ensure_column(connection, "delivery_jobs", "index_target_id", "TEXT DEFAULT ''")
    _ensure_column(connection, "delivery_jobs", "index_document_id", "TEXT DEFAULT ''")
    _ensure_column(connection, "delivery_jobs", "index_run_id", "TEXT DEFAULT ''")
    for old_column in ("ragflow_dataset_id", "index_dataset_id"):
        _copy_column_if_present(
            connection,
            "delivery_jobs",
            old_column=old_column,
            new_column="index_target_id",
        )
    _copy_column_if_present(
        connection,
        "delivery_jobs",
        old_column="ragflow_document_id",
        new_column="index_document_id",
    )
    for old_column in ("ragflow_run", "index_run"):
        _copy_column_if_present(
            connection,
            "delivery_jobs",
            old_column=old_column,
            new_column="index_run_id",
        )


def _migrate_envelope_fingerprint_schema(connection: sqlite3.Connection) -> None:
    """Add canonical fingerprint columns to legacy databases, fail-closed.

    Legacy rows keep the ``''`` default and therefore conflict rather than
    being mistaken for verified duplicates. Fresh databases already declare the
    columns in ``CREATE TABLE``; this migration is idempotent for both cases.
    """

    for table in ("inbox_events", "commands", "delivery_jobs", "delivery_payloads"):
        _ensure_column(connection, table, "envelope_fingerprint", "TEXT NOT NULL DEFAULT ''")


def _migrate_payload_archive_schema(connection: sqlite3.Connection) -> None:
    """Add payload storage metadata without rewriting legacy inline rows."""

    _ensure_column(connection, "delivery_payloads", "storage_kind", "TEXT NOT NULL DEFAULT 'sqlite_inline'")
    _ensure_column(connection, "delivery_payloads", "payload_ref", "TEXT NOT NULL DEFAULT ''")
    _ensure_column(connection, "delivery_payloads", "payload_bytes", "INTEGER NOT NULL DEFAULT 0")
    _ensure_column(
        connection,
        "delivery_payloads",
        "payload_compressed_bytes",
        "INTEGER NOT NULL DEFAULT 0",
    )
    _ensure_column(connection, "delivery_payloads", "payload_codec", "TEXT NOT NULL DEFAULT ''")
    _ensure_column(connection, "delivery_payloads", "payload_project", "TEXT NOT NULL DEFAULT ''")
    _ensure_column(connection, "delivery_payloads", "payload_document_type", "TEXT NOT NULL DEFAULT ''")


def payload_scan_metadata(payload: Mapping[str, object]) -> tuple[str, str]:
    """Extract the project/document-type scan metadata for a wire envelope.

    The fallback chain mirrors the json_extract expressions recovery consumers
    historically applied to inline payload_json: document metadata first, then
    envelope-level source/kind. Empty values fall through exactly like the
    NULLIF chain in SQL. The extracted pair lets direct-SQL consumers match
    archive rows whose payload_json is intentionally empty.
    """

    nested = payload.get("payload")
    document = nested.get("document") if isinstance(nested, Mapping) else {}
    metadata = document.get("metadata") if isinstance(document, Mapping) else {}
    metadata = metadata if isinstance(metadata, Mapping) else {}

    project = metadata.get("project")
    if not (isinstance(project, str) and project):
        source = payload.get("source")
        source = source if isinstance(source, Mapping) else {}
        source_project = source.get("project")
        project = source_project if isinstance(source_project, str) else ""

    document_type = metadata.get("type")
    if not (isinstance(document_type, str) and document_type):
        kind = payload.get("kind")
        document_type = kind if isinstance(kind, str) else ""

    return str(project or ""), str(document_type or "")
