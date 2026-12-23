"""server-owned raw health aggregate snapshot producer.

이 모듈은 선택적 raw health lane의 **server-side 부분 aggregate**만 만든다.
Mac/dendrite가 증명해야 하는 `source_input`, `spool`, `mac_runtime`, `capture`,
`candidate`, `interventions`는 채우지 않는다. 따라서 출력은 해당 필드가 없는
sparse `neurons_raw_health_observation.v1` 문서이며, consumer는 이를 전체
healthy가 아니라 coverage 부족의 unknown으로 판정해야 한다.

producer는 raw body, source path, session id, machine id, token을 읽거나 출력하지
않는다. PostgreSQL 집계 count/min/max와 S3 object metadata(해시 key, 크기,
Last-Modified)만 사용하고, 출력에는 epoch count summary만 남긴다.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import queue
import sys
import threading
import time
import uuid
from dataclasses import dataclass
from pathlib import Path

from .raw_archive import S3ObjectStore, object_key

OBSERVATION_SCHEMA = "neurons_raw_health_observation.v1"
WINDOW_SECONDS = 2 * 60 * 60
MAX_SNAPSHOT_BYTES = 32 * 1024
DEFAULT_MAX_PENDING_OBJECT_CANDIDATES = 100
DEFAULT_STATEMENT_TIMEOUT_MS = 15_000
OBJECT_MEASUREMENT_BUDGET_SECONDS = 20.0
SERVER_METRIC_NAMES = ("ingress", "object_store", "raw_ledger", "raw_ack")

# 통제된 집계만 허용한다. table/column은 외부 입력이 아니라 이 모듈의 고정값이다.
_WINDOW_AGGREGATE_SOURCES = frozenset(
    {
        ("raw_archive_intent", "created_at"),
        ("raw_object", "first_stored_at"),
        ("source_snapshot", "recorded_at"),
        ("raw_archive_completion", "recorded_at"),
    }
)


class SnapshotCollectionError(RuntimeError):
    """측정을 부분값으로 채우지 않고 unknown으로 fallback해야 하는 오류."""


@dataclass(frozen=True)
class WindowAggregate:
    """integer epoch cohort window의 count/min/max 요약.

    `count=0`이면 `oldest_at`/`last_at`은 None이어야 하고, `previous_last_at`은
    window 이전 마지막 관측(있다면)이다.
    """

    count: int
    oldest_at: int | None = None
    last_at: int | None = None
    previous_last_at: int | None = None


@dataclass(frozen=True)
class PendingObjectCandidate:
    content_sha256: str
    object_recorded: bool


@dataclass(frozen=True)
class PgInputs:
    ingress: WindowAggregate
    object_store: WindowAggregate
    raw_ledger: WindowAggregate
    raw_ack: WindowAggregate
    pending_object_candidates: tuple[PendingObjectCandidate, ...]
    pending_object_candidates_failed: bool = False


def _strict_epoch(value: object) -> bool:
    return type(value) is int and value >= 0


def _validate_envelope(envelope_at: int, window_seconds: int) -> int:
    if not _strict_epoch(envelope_at):
        raise ValueError("envelope_at must be a nonnegative integer epoch")
    if type(window_seconds) is not int or window_seconds <= 0:
        raise ValueError("window_seconds must be a positive integer")
    return envelope_at - window_seconds


def aggregate_metric(aggregate: WindowAggregate, *, observed_at: int) -> dict:
    """consumer가 받는 aggregate metric shape로 변환한다."""
    if not _strict_epoch(observed_at):
        raise ValueError("observed_at must be a nonnegative integer epoch")
    if type(aggregate.count) is not int or aggregate.count < 0:
        raise ValueError("aggregate count must be a nonnegative integer")
    for name in ("oldest_at", "last_at", "previous_last_at"):
        value = getattr(aggregate, name)
        if value is not None and not _strict_epoch(value):
            raise ValueError(f"{name} must be a nonnegative integer epoch or None")

    if aggregate.count > 0:
        if aggregate.oldest_at is None or aggregate.last_at is None:
            raise ValueError("nonzero aggregate requires oldest_at and last_at")
        if aggregate.oldest_at > aggregate.last_at:
            raise ValueError("oldest_at must not exceed last_at")
        if aggregate.last_at > observed_at:
            raise ValueError("last_at must not exceed observed_at")
        oldest_at = aggregate.oldest_at
        last_at = aggregate.last_at
    else:
        if aggregate.oldest_at is not None or aggregate.last_at is not None:
            raise ValueError("zero aggregate must not carry in-window timestamps")
        if aggregate.previous_last_at is not None and aggregate.previous_last_at > observed_at:
            raise ValueError("previous_last_at must not exceed observed_at")
        oldest_at = None
        last_at = aggregate.previous_last_at

    return {
        "status": "ok",
        "observed_at": observed_at,
        "count": aggregate.count,
        "oldest_at": oldest_at,
        "last_at": last_at,
    }


def failure_metric(status: str, *, observed_at: int) -> dict:
    if status not in ("permission_denied", "unavailable"):
        raise ValueError("failure status must be permission_denied or unavailable")
    if not _strict_epoch(observed_at):
        raise ValueError("observed_at must be a nonnegative integer epoch")
    return {"status": status, "observed_at": observed_at}


def query_window_aggregate(
    cur,
    *,
    table: str,
    column: str,
    envelope_at: int,
    window_seconds: int = WINDOW_SECONDS,
) -> WindowAggregate:
    """고정된 PG event column을 cohort window 규칙으로 집계한다.

    consumer는 integer epoch strict 경계 `(window_start, envelope]`를 요구한다.
    초 미만 timestamp를 floor로 변환하므로, 경계 직후 1초 미만의 row가 잘못된
    integer boundary로 접히지 않게 SQL 하한은 `window_start + 1`부터 읽는다.
    이는 최대 1초 미만의 보수적 제외이며 임의 추정보다 안전하다.
    """
    if (table, column) not in _WINDOW_AGGREGATE_SOURCES:
        raise ValueError("unapproved aggregate source")
    window_start = _validate_envelope(envelope_at, window_seconds)
    lower = window_start + 1
    upper = envelope_at + 1
    cur.execute(
        f"""
        SELECT count(*)::bigint,
               floor(extract(epoch from min({column})))::bigint,
               floor(extract(epoch from max({column})))::bigint
        FROM {table}
        WHERE {column} IS NOT NULL
          AND {column} >= to_timestamp(%s)
          AND {column} < to_timestamp(%s)
        """,
        (lower, upper),
    )
    row = cur.fetchone()
    count = int(row[0] or 0) if row else 0
    if count > 0:
        oldest_at = int(row[1])
        last_at = int(row[2])
        return WindowAggregate(count=count, oldest_at=oldest_at, last_at=last_at)

    cur.execute(
        f"""
        SELECT floor(extract(epoch from max({column})))::bigint
        FROM {table}
        WHERE {column} IS NOT NULL
          AND {column} < to_timestamp(%s)
        """,
        (lower,),
    )
    previous_row = cur.fetchone()
    previous_last = int(previous_row[0]) if previous_row and previous_row[0] is not None else None
    return WindowAggregate(count=0, previous_last_at=previous_last)


def query_pending_object_candidates(
    cur,
    *,
    envelope_at: int,
    window_seconds: int = WINDOW_SECONDS,
    max_candidates: int = DEFAULT_MAX_PENDING_OBJECT_CANDIDATES,
) -> tuple[PendingObjectCandidate, ...]:
    """PG commit 전에 객체가 만들어졌을 가능성이 있는 pending intent를 bounded 조회한다."""
    window_start = _validate_envelope(envelope_at, window_seconds)
    if type(max_candidates) is not int or not 1 <= max_candidates <= 10_000:
        raise ValueError("max_candidates must be within 1..10000")
    lower = window_start + 1
    upper = envelope_at + 1
    cur.execute(
        """
        SELECT count(*)::bigint
        FROM raw_archive_intent
        WHERE status = 'pending'
          AND updated_at >= to_timestamp(%s)
          AND updated_at < to_timestamp(%s)
        """,
        (lower, upper),
    )
    row = cur.fetchone()
    count = int(row[0] or 0) if row else 0
    if count > max_candidates:
        raise SnapshotCollectionError("pending_object_candidate_bound_exceeded")

    cur.execute(
        """
        SELECT i.content_sha256,
               EXISTS (
                   SELECT 1 FROM raw_object o
                   WHERE o.content_sha256 = i.content_sha256
               ) AS object_recorded
        FROM raw_archive_intent i
        WHERE i.status = 'pending'
          AND i.updated_at >= to_timestamp(%s)
          AND i.updated_at < to_timestamp(%s)
        ORDER BY i.updated_at, i.content_sha256
        LIMIT %s
        """,
        (lower, upper, max_candidates + 1),
    )
    rows = cur.fetchall()
    # count query와 row query는 READ COMMITTED에서 서로 다른 statement snapshot을
    # 볼 수 있다. 경합으로 row가 늘어난 경우에도 상한은 출력 측에서 강제한다.
    if len(rows) > max_candidates:
        raise SnapshotCollectionError("pending_object_candidate_bound_exceeded")
    by_digest: dict[str, bool] = {}
    for digest, object_recorded in rows:
        digest_text = str(digest)
        # raw_object는 content-global이다. 같은 digest가 여러 intent에 있어도
        # recorded 표시가 하나면 직접 HEAD로 중복 집계하지 않는다.
        by_digest[digest_text] = by_digest.get(digest_text, False) or bool(object_recorded)
    return tuple(
        PendingObjectCandidate(content_sha256=digest, object_recorded=recorded)
        for digest, recorded in sorted(by_digest.items())
    )


def query_pg_inputs(
    cur,
    *,
    envelope_at: int,
    window_seconds: int = WINDOW_SECONDS,
    max_pending_object_candidates: int = DEFAULT_MAX_PENDING_OBJECT_CANDIDATES,
) -> PgInputs:
    """server-owned stage 집계에 필요한 PG 입력을 한번에 읽는다."""
    ingress = query_window_aggregate(
        cur,
        table="raw_archive_intent",
        column="created_at",
        envelope_at=envelope_at,
        window_seconds=window_seconds,
    )
    object_store = query_window_aggregate(
        cur,
        table="raw_object",
        column="first_stored_at",
        envelope_at=envelope_at,
        window_seconds=window_seconds,
    )
    raw_ledger = query_window_aggregate(
        cur,
        table="source_snapshot",
        column="recorded_at",
        envelope_at=envelope_at,
        window_seconds=window_seconds,
    )
    raw_ack = query_window_aggregate(
        cur,
        table="raw_archive_completion",
        column="recorded_at",
        envelope_at=envelope_at,
        window_seconds=window_seconds,
    )
    candidates_failed = False
    try:
        candidates = query_pending_object_candidates(
            cur,
            envelope_at=envelope_at,
            window_seconds=window_seconds,
            max_candidates=max_pending_object_candidates,
        )
    except SnapshotCollectionError:
        candidates = ()
        candidates_failed = True
    return PgInputs(
        ingress=ingress,
        object_store=object_store,
        raw_ledger=raw_ledger,
        raw_ack=raw_ack,
        pending_object_candidates=candidates,
        pending_object_candidates_failed=candidates_failed,
    )


def combine_window_aggregate(
    base: WindowAggregate,
    extra_events: list[int],
) -> WindowAggregate:
    """PG object row 집계와 bounded direct-S3 object event를 합친다."""
    for event in extra_events:
        if not _strict_epoch(event):
            raise ValueError("extra object event must be a nonnegative integer epoch")
    if not extra_events:
        return base
    oldest_candidates = list(extra_events)
    last_candidates = list(extra_events)
    if base.count > 0:
        if base.oldest_at is None or base.last_at is None:
            raise ValueError("nonzero base aggregate requires timestamps")
        oldest_candidates.append(base.oldest_at)
        last_candidates.append(base.last_at)
    return WindowAggregate(
        count=base.count + len(extra_events),
        oldest_at=min(oldest_candidates),
        last_at=max(last_candidates),
        previous_last_at=base.previous_last_at,
    )


def _failure_status(exc: BaseException) -> str:
    sqlstate = getattr(exc, "sqlstate", None)
    if sqlstate in {"28000", "28P01", "42501"}:
        return "permission_denied"
    text = str(exc)
    if "status=401" in text or "status=403" in text:
        return "permission_denied"
    return "unavailable"


def _measure_direct_object_events(
    objects,
    direct_candidates: list[PendingObjectCandidate],
    *,
    envelope_at: int,
    window_start: int,
    deadline: float,
) -> list[int]:
    extra_events: list[int] = []
    configured_timeout = getattr(objects, "timeout_seconds", None)
    for candidate in direct_candidates:
        remaining = deadline - time.monotonic()
        if remaining <= 0.001:
            raise SnapshotCollectionError("object_measurement_budget_exceeded")
        request_timeout = remaining
        if (
            type(configured_timeout) in (int, float)
            and math.isfinite(configured_timeout)
            and configured_timeout > 0
        ):
            request_timeout = min(request_timeout, float(configured_timeout))
        stored = objects.stat_object(
            object_key(candidate.content_sha256),
            timeout_seconds=request_timeout,
        )
        if time.monotonic() >= deadline:
            raise SnapshotCollectionError("object_measurement_budget_exceeded")
        if stored is None:
            continue
        if stored.last_modified is None:
            raise SnapshotCollectionError("object_last_modified_missing")
        event_epoch = int(stored.last_modified.timestamp())
        if window_start < event_epoch <= envelope_at:
            extra_events.append(event_epoch)
    return extra_events


def _measure_direct_object_events_bounded(
    objects,
    direct_candidates: list[PendingObjectCandidate],
    *,
    envelope_at: int,
    window_start: int,
) -> list[int]:
    """wall-clock budget 안에 완료된 direct object 측정만 결과로 인정한다."""
    budget = OBJECT_MEASUREMENT_BUDGET_SECONDS
    if type(budget) not in (int, float) or not math.isfinite(budget) or budget <= 0:
        raise SnapshotCollectionError("object_measurement_budget_invalid")
    deadline = time.monotonic() + float(budget)
    outcomes: queue.Queue[tuple[str, object]] = queue.Queue(maxsize=1)

    def measure() -> None:
        try:
            events = _measure_direct_object_events(
                objects,
                direct_candidates,
                envelope_at=envelope_at,
                window_start=window_start,
                deadline=deadline,
            )
        except Exception as exc:
            outcomes.put(("error", exc))
        else:
            outcomes.put(("ok", events))

    worker = threading.Thread(
        target=measure,
        name="raw-health-object-measurement",
        daemon=True,
    )
    worker.start()
    worker.join(float(budget))
    if worker.is_alive():
        raise SnapshotCollectionError("object_measurement_budget_exceeded")
    try:
        outcome, value = outcomes.get_nowait()
    except queue.Empty as exc:
        raise SnapshotCollectionError("object_measurement_result_missing") from exc
    if outcome == "error":
        if isinstance(value, Exception):
            raise value
        raise SnapshotCollectionError("object_measurement_result_invalid")
    if time.monotonic() >= deadline:
        raise SnapshotCollectionError("object_measurement_budget_exceeded")
    if not isinstance(value, list):
        raise SnapshotCollectionError("object_measurement_result_invalid")
    return value


def build_server_metrics(
    inputs: PgInputs,
    *,
    objects,
    envelope_at: int,
    window_seconds: int = WINDOW_SECONDS,
) -> dict[str, dict]:
    """PG 입력과 read-only S3 metadata로 server-owned metric 네 개를 만든다."""
    window_start = _validate_envelope(envelope_at, window_seconds)
    metrics: dict[str, dict] = {
        "ingress": aggregate_metric(inputs.ingress, observed_at=envelope_at),
    }
    metrics["raw_ledger"] = aggregate_metric(inputs.raw_ledger, observed_at=envelope_at)
    metrics["raw_ack"] = aggregate_metric(inputs.raw_ack, observed_at=envelope_at)

    try:
        if inputs.pending_object_candidates_failed:
            raise SnapshotCollectionError("pending_object_candidate_bound_exceeded")
        direct_candidates = [
            candidate
            for candidate in inputs.pending_object_candidates
            if not candidate.object_recorded
        ]
        if direct_candidates and (objects is None or not hasattr(objects, "stat_object")):
            raise SnapshotCollectionError("object_measurement_unconfigured")

        extra_events = (
            _measure_direct_object_events_bounded(
                objects,
                direct_candidates,
                envelope_at=envelope_at,
                window_start=window_start,
            )
            if direct_candidates
            else []
        )
        object_aggregate = combine_window_aggregate(inputs.object_store, extra_events)
        metrics["object_store"] = aggregate_metric(object_aggregate, observed_at=envelope_at)
    except Exception as exc:
        metrics["object_store"] = failure_metric(_failure_status(exc), observed_at=envelope_at)
    return metrics


def sparse_observation(metrics: dict[str, dict], *, envelope_at: int) -> dict:
    if not _strict_epoch(envelope_at):
        raise ValueError("envelope_at must be a nonnegative integer epoch")
    unknown = set(metrics).difference(SERVER_METRIC_NAMES)
    if unknown:
        raise ValueError(f"unexpected server metric: {sorted(unknown)[0]}")
    payload = {
        "schema_version": OBSERVATION_SCHEMA,
        "observed_at": envelope_at,
    }
    for name in SERVER_METRIC_NAMES:
        if name in metrics:
            payload[name] = metrics[name]
    return payload


def failed_observation(status: str, *, envelope_at: int) -> dict:
    return sparse_observation(
        {name: failure_metric(status, observed_at=envelope_at) for name in SERVER_METRIC_NAMES},
        envelope_at=envelope_at,
    )


def collect_server_observation(
    conn,
    *,
    objects,
    schema: str = "raw_archive",
    envelope_at: int | None = None,
    window_seconds: int = WINDOW_SECONDS,
    max_pending_object_candidates: int = DEFAULT_MAX_PENDING_OBJECT_CANDIDATES,
    statement_timeout_ms: int = DEFAULT_STATEMENT_TIMEOUT_MS,
) -> dict:
    """read-only PG 집계와 bounded S3 metadata로 sparse observation을 수집한다."""
    envelope = int(time.time()) if envelope_at is None else envelope_at
    try:
        _validate_envelope(envelope, window_seconds)
    except ValueError:
        raise
    if type(statement_timeout_ms) is not int or not 1_000 <= statement_timeout_ms <= 120_000:
        raise ValueError("statement_timeout_ms must be within 1000..120000")

    try:
        with conn.transaction():
            with conn.cursor() as cur:
                # PostgreSQL은 BEGIN 직후 첫 statement에서만 transaction mode를
                # 바꿀 수 있다. aggregate와 candidate가 같은 snapshot을 보게
                # REPEATABLE READ를 SET LOCAL보다 앞에 고정한다.
                cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
                cur.execute(f"SET LOCAL statement_timeout = {statement_timeout_ms}")
                if schema:
                    import psycopg

                    cur.execute(
                        psycopg.sql.SQL("SET LOCAL search_path TO {}").format(
                            psycopg.sql.Identifier(schema)
                        )
                    )
                inputs = query_pg_inputs(
                    cur,
                    envelope_at=envelope,
                    window_seconds=window_seconds,
                    max_pending_object_candidates=max_pending_object_candidates,
                )
    except Exception as exc:
        return failed_observation(_failure_status(exc), envelope_at=envelope)

    try:
        metrics = build_server_metrics(
            inputs,
            objects=objects,
            envelope_at=envelope,
            window_seconds=window_seconds,
        )
    except Exception as exc:
        return failed_observation(_failure_status(exc), envelope_at=envelope)
    return sparse_observation(metrics, envelope_at=envelope)


def write_observation_atomic(path: Path | str, payload: dict) -> None:
    """snapshot을 같은 directory의 0600 temp 파일로 fsync 후 atomic replace한다."""
    target = Path(path)
    if target.is_symlink():
        raise ValueError("snapshot output path must not be a symlink")
    parent = target.parent
    if parent.is_symlink() or not parent.is_dir():
        raise ValueError("snapshot output parent must be an existing non-symlink directory")
    encoded = (json.dumps(payload, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8")
    if len(encoded) > MAX_SNAPSHOT_BYTES:
        raise ValueError("snapshot output exceeds bounded size")
    tmp = parent / f".{target.name}.{os.getpid()}.{uuid.uuid4().hex}.tmp"
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(tmp, flags, 0o600)
    try:
        with os.fdopen(fd, "wb") as handle:
            os.fchmod(handle.fileno(), 0o600)
            handle.write(encoded)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, target)
        dir_fd = os.open(parent, os.O_RDONLY)
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)
    except Exception:
        tmp.unlink(missing_ok=True)
        raise


def _float_env(name: str, default: float) -> float | None:
    raw = os.environ.get(name)
    if raw is None:
        return default
    try:
        return float(raw)
    except ValueError:
        return None


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="collect server-owned raw health aggregate metrics into a sparse observation snapshot"
    )
    parser.add_argument("--output", default=os.environ.get("RAW_HEALTH_SNAPSHOT_OUTPUT", ""))
    parser.add_argument("--dsn", default=os.environ.get("RAW_ARCHIVE_PG_DSN", ""))
    parser.add_argument("--schema", default=os.environ.get("RAW_ARCHIVE_PG_SCHEMA", "raw_archive"))
    parser.add_argument("--endpoint", default=os.environ.get("RAW_ARCHIVE_S3_ENDPOINT", ""))
    parser.add_argument("--bucket", default=os.environ.get("RAW_ARCHIVE_S3_BUCKET", ""))
    parser.add_argument(
        "--s3-timeout",
        type=float,
        default=_float_env("RAW_ARCHIVE_S3_TIMEOUT", 30.0),
    )
    parser.add_argument(
        "--max-pending-object-candidates",
        type=int,
        default=DEFAULT_MAX_PENDING_OBJECT_CANDIDATES,
    )
    parser.add_argument("--statement-timeout-ms", type=int, default=DEFAULT_STATEMENT_TIMEOUT_MS)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    required = {
        "RAW_HEALTH_SNAPSHOT_OUTPUT": args.output,
        "RAW_ARCHIVE_PG_DSN": args.dsn,
        "RAW_ARCHIVE_S3_ENDPOINT": args.endpoint,
        "RAW_ARCHIVE_S3_BUCKET": args.bucket,
        "RAW_ARCHIVE_S3_ACCESS_KEY": os.environ.get("RAW_ARCHIVE_S3_ACCESS_KEY", ""),
        "RAW_ARCHIVE_S3_SECRET_KEY": os.environ.get("RAW_ARCHIVE_S3_SECRET_KEY", ""),
    }
    missing = [name for name, value in required.items() if not value]
    if missing:
        print(f"missing configuration: {', '.join(missing)}", file=sys.stderr)
        return 2
    if not args.schema:
        print("invalid configuration: schema", file=sys.stderr)
        return 2
    if args.max_pending_object_candidates < 1 or args.max_pending_object_candidates > 10_000:
        print("invalid configuration: max_pending_object_candidates", file=sys.stderr)
        return 2
    if args.statement_timeout_ms < 1_000 or args.statement_timeout_ms > 120_000:
        print("invalid configuration: statement_timeout_ms", file=sys.stderr)
        return 2
    if (
        args.s3_timeout is None
        or not math.isfinite(args.s3_timeout)
        or args.s3_timeout <= 0
        or args.s3_timeout > 120
    ):
        print("invalid configuration: s3_timeout", file=sys.stderr)
        return 2

    envelope = int(time.time())
    objects = S3ObjectStore(
        args.endpoint,
        args.bucket,
        required["RAW_ARCHIVE_S3_ACCESS_KEY"],
        required["RAW_ARCHIVE_S3_SECRET_KEY"],
        timeout_seconds=args.s3_timeout,
    )
    try:
        import psycopg

        with psycopg.connect(args.dsn, connect_timeout=10) as conn:
            payload = collect_server_observation(
                conn,
                objects=objects,
                schema=args.schema,
                envelope_at=envelope,
                max_pending_object_candidates=args.max_pending_object_candidates,
                statement_timeout_ms=args.statement_timeout_ms,
            )
    except Exception as exc:
        # DSN/연결/드라이버 오류 문구는 경로나 비밀을 포함할 수 있으므로 출력하지
        # 않고, freshness evidence만 unavailable sparse snapshot으로 남긴다.
        payload = failed_observation(_failure_status(exc), envelope_at=envelope)

    try:
        write_observation_atomic(args.output, payload)
    except (OSError, ValueError):
        print("snapshot write failed", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
