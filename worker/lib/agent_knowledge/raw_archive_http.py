"""클러스터 내부 전용 raw archive 수신 endpoint (설계 v2 §5.5).

ingress(Java, 별도 이슈)가 원문 바이트를 이 endpoint로 스트리밍하면, body를
임시 파일에 흘려 쓴 뒤 크기·SHA-256을 검증하고 durable intent 프로토콜
(``ingest_raw_archive_file``: PG intent → S3 stream PUT → PG committed)로
저장한다. S3 성공 후 PG 기록이 실패해도 pending intent가 남아 재시도·
reconcile로 복구할 수 있다(이전 collect() 경로는 PG 실패 시 고아 객체를
남겼다). 외부에 노출하지 않는 것이 전제이며, 내부 Bearer token 인증 없이는
어떤 요청도 받지 않는다.

계약 전문은 ``worker/docs/raw-archive-ingress.md`` 참고. 이 모듈의 불변식:

* 메모리 전량 버퍼링 금지 — 청크 단위로 임시 파일에 쓰고 해시를 갱신한다.
* 성공·실패·중단 모두 임시 파일을 지운다. 시작 시 이전 프로세스가 남긴
  임시 파일도 swept 한다.
* 원문 body, source path, session id, machine id를 로그·응답에 남기지 않는다.
  로그에는 provider, 크기, 결과 코드만 남긴다. X-Session-Id는 로깅·저장하지
  않고 멱등 키 해시에만 접는다(신원 규칙은 ``effective_source_id`` 참고).
"""

from __future__ import annotations

import argparse
import datetime
import hashlib
import hmac
import json
import logging
import math
import os
import re
import socket
import sys
import tempfile
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

from .raw_archive import (
    KNOWN_PROVIDERS,
    ArchiveStore,
    IntentInProgress,
    IntentKey,
    S3ObjectStore,
    ingest_raw_archive_file,
    sha256_hex,
)
from .raw_archive_freshness_report import (
    MAX_REPORT_BYTES,
    canonical_report_json,
    validate_freshness_report,
)

logger = logging.getLogger(__name__)

#: ingress → worker 내부 endpoint 경로.
ENDPOINT_PATH = "/internal/raw-archive/receive"

#: freshness report 전용 내부 endpoint 경로 (Phase 2 §8.3).
FRESHNESS_ENDPOINT_PATH = "/internal/raw-archive/freshness-report"

#: freshness report 동시 처리 상한 — raw upload slot과 독립적인 별도 세마포어다.
#: 대용량 upload가 slot을 전부 점유해도 작은 freshness report는 처리돼야 한다.
DEFAULT_MAX_CONCURRENT_FRESHNESS = 4

#: freshness 저장 write timeout 상한(ms) — 작은 upsert가 늦은 storage에 오래 묶이지 않게.
DEFAULT_FRESHNESS_STATEMENT_TIMEOUT_MS = 5000

#: 기본 최대 크기 256 MiB.
DEFAULT_MAX_BYTES = 256 * 1024 * 1024

#: 기본 소켓 읽기 timeout(초). 중단된 전송을 이 시간 안에 정리한다.
DEFAULT_READ_TIMEOUT = 30.0

#: 동시 수신 상한(backpressure). 초과 시 503 + Retry-After.
DEFAULT_MAX_CONCURRENT = 4

_CHUNK_BYTES = 1024 * 1024
_TEMP_PREFIX = "raw-incoming-"
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_HEADER_VALUE_RE = re.compile(r"^[!-~]{1,256}$")

TOKEN_ENV = "RAW_ARCHIVE_INGEST_TOKEN"


def effective_source_id(
    *, provider: str, machine_id: str, source_id: str, session_id: str | None
) -> str:
    """intent/snapshot 멱등 키에 쓸 source 신원.

    ``X-Session-Id``가 있으면 (provider, machine, source, session)을 해시해
    접는다: SQLite처럼 한 locator 아래 여러 세션이 섞이는 클라이언트도
    세션별 intent/snapshot으로 갈리고, 409 범위도 세션으로 좁혀진다.
    세션 원값은 저장·로그에 남지 않고 해시 결과만 남는다. 세션이 없어도
    (provider, machine, source)를 같은 방식으로 해시한다 — 원 ``source_id``는
    intent/snapshot에 저장하지 않는다(raw-archive-ingress.md 계약). 구 계약으로
    저장된 no-session 행과는 fingerprint가 달라 새 revision으로 쌓인다.
    클라이언트가 이미 composite source_id를 보내도 이 해시는 결정적이라
    이중 적용해도 안전하다.
    """
    if not session_id:
        payload = "\x00".join(
            ("raw-archive-source-v1", provider, machine_id, source_id)
        ).encode("utf-8")
        return sha256_hex(payload)
    payload = "\x00".join(
        ("raw-archive-session-v1", provider, machine_id, source_id, session_id)
    ).encode("utf-8")
    return sha256_hex(payload)


class RawArchiveIngressServer(ThreadingHTTPServer):
    """수신 설정과 저장 어댑터를 담은 서버."""

    daemon_threads = True

    def __init__(
        self,
        server_address: tuple[str, int],
        *,
        token: str,
        objects: S3ObjectStore,
        store: ArchiveStore,
        temp_dir: str | Path,
        max_bytes: int = DEFAULT_MAX_BYTES,
        read_timeout: float = DEFAULT_READ_TIMEOUT,
        max_concurrent: int = DEFAULT_MAX_CONCURRENT,
        max_concurrent_freshness: int = DEFAULT_MAX_CONCURRENT_FRESHNESS,
        freshness_statement_timeout_ms: int = DEFAULT_FRESHNESS_STATEMENT_TIMEOUT_MS,
    ) -> None:
        if not token:
            raise ValueError("internal token is required")
        if max_bytes < 1:
            raise ValueError("max_bytes must be positive")
        self.token = token.encode("utf-8")
        self.objects = objects
        self.store = store
        self.temp_dir = Path(temp_dir)
        self.temp_dir.mkdir(parents=True, exist_ok=True)
        try:
            os.chmod(self.temp_dir, 0o700)
        except OSError:
            pass
        self.max_bytes = max_bytes
        self.read_timeout = read_timeout
        self.max_concurrent = max(1, max_concurrent)
        self.max_concurrent_freshness = max(1, max_concurrent_freshness)
        self.freshness_statement_timeout_ms = max(1, int(freshness_statement_timeout_ms))
        self._slots = threading.BoundedSemaphore(self.max_concurrent)
        # freshness는 raw upload slot과 독립적인 별도 세마포어다 (Phase 2 §8.3:
        # 4개 대용량 upload가 slot을 점유해도 freshness report는 처리된다).
        self._freshness_slots = threading.BoundedSemaphore(self.max_concurrent_freshness)
        # 동시 연결 상한은 upload + freshness 합계로 건다: 연결 단계에서 freshness가
        # upload에 밀려 거절되지 않게 headroom을 둔다. freshness 요청은 ≤64KiB의
        # bounded memory read라 스레드 비용이 작다.
        self._conn_slots = threading.BoundedSemaphore(
            self.max_concurrent + self.max_concurrent_freshness
        )
        super().__init__(server_address, _RawArchiveHandler)
        # bind 성공 후에만 sweep — 포트 충돌로 죽는 두 번째 프로세스가
        # 실행 중인 첫 프로세스의 임시 파일을 지우지 않게 한다.
        sweep_stale_temp_files(self.temp_dir)

    def process_request(self, request: socket.socket, client_address: object) -> None:
        if not self._conn_slots.acquire(blocking=False):
            self._reject_busy_connection(request)
            return
        try:
            super().process_request(request, client_address)  # type: ignore[arg-type]
        except Exception:
            self._conn_slots.release()
            raise
        # 슬롯은 process_request_thread의 finally에서 돌려준다.

    def process_request_thread(self, request: socket.socket, client_address: object) -> None:
        try:
            super().process_request_thread(request, client_address)  # type: ignore[arg-type]
        finally:
            self._conn_slots.release()

    def _reject_busy_connection(self, request: socket.socket) -> None:
        logger.info("raw archive rejected status=503 error=busy")
        body = json.dumps(
            {"error": "busy", "retry_after": 5, "status": "error"},
            ensure_ascii=True,
            sort_keys=True,
        ).encode("utf-8")
        response = (
            b"HTTP/1.1 503 Service Unavailable\r\n"
            b"Content-Type: application/json\r\n"
            b"Content-Length: " + str(len(body)).encode("ascii") + b"\r\n"
            b"Retry-After: 5\r\n"
            b"Connection: close\r\n\r\n" + body
        )
        try:
            request.settimeout(5.0)
            request.sendall(response)
            # 쓰기 방향만 닫고, 클라이언트가 보낸 요청 바이트를 소량 drain한다.
            # 읽지 않은 데이터가 남은 채 닫으면 TCP RST가 나가 503이 유실된다.
            try:
                request.shutdown(socket.SHUT_WR)
            except OSError:
                pass
            request.settimeout(0.5)
            drained = 0
            while drained < 65536:
                chunk = request.recv(4096)
                if not chunk:
                    break
                drained += len(chunk)
        except OSError:
            pass
        self.shutdown_request(request)

    def handle_error(self, _request: object, _client_address: object) -> None:
        # 기본 구현은 트레이스백을 stderr에 찍는다 — 예외 메시지·경로가 새지 않게 막는다.
        logger.info("raw archive handler error")


def sweep_stale_temp_files(temp_dir: str | Path) -> int:
    """이 endpoint가 만든 임시 파일을 전부 지운다. 시작 시 1회 호출."""
    removed = 0
    for entry in Path(temp_dir).glob(f"{_TEMP_PREFIX}*"):
        try:
            entry.unlink()
            removed += 1
        except OSError:
            continue
    return removed


def build_raw_archive_server(
    host: str = "127.0.0.1",
    port: int = 0,
    *,
    token: str,
    objects: S3ObjectStore,
    store: ArchiveStore,
    temp_dir: str | Path,
    max_bytes: int = DEFAULT_MAX_BYTES,
    read_timeout: float = DEFAULT_READ_TIMEOUT,
    max_concurrent: int = DEFAULT_MAX_CONCURRENT,
    max_concurrent_freshness: int = DEFAULT_MAX_CONCURRENT_FRESHNESS,
    freshness_statement_timeout_ms: int = DEFAULT_FRESHNESS_STATEMENT_TIMEOUT_MS,
) -> RawArchiveIngressServer:
    return RawArchiveIngressServer(
        (host, port),
        token=token,
        objects=objects,
        store=store,
        temp_dir=temp_dir,
        max_bytes=max_bytes,
        read_timeout=read_timeout,
        max_concurrent=max_concurrent,
        max_concurrent_freshness=max_concurrent_freshness,
        freshness_statement_timeout_ms=freshness_statement_timeout_ms,
    )


def _parse_observed_at(raw: str | None) -> datetime.datetime | None:
    if raw is None:
        return None
    try:
        value = datetime.datetime.fromisoformat(raw)
    except ValueError:
        return None
    if value.tzinfo is None:
        return None
    return value.astimezone(datetime.timezone.utc)


class _RawArchiveHandler(BaseHTTPRequestHandler):
    server: RawArchiveIngressServer
    protocol_version = "HTTP/1.1"

    def setup(self) -> None:
        super().setup()
        # 헤더 수신 단계부터 timeout을 건다 — 헤더를 보내지 않는 연결이
        # 스레드·소켓을 무한 점유하지 않게 한다.
        self.connection.settimeout(self.server.read_timeout)

    # -- 진입 -----------------------------------------------------------------

    def do_POST(self) -> None:  # noqa: N802 - BaseHTTPRequestHandler contract
        self.close_connection = True
        if self.path == FRESHNESS_ENDPOINT_PATH:
            self._dispatch_freshness()
            return
        if self.path != ENDPOINT_PATH:
            self._fail(404, "not_found")
            return
        if not self._authorized():
            self._fail(401, "unauthorized")
            return
        if not self._slots_acquire():
            self._fail(503, "busy", retry_after=5)
            return
        try:
            self._receive()
        except (BrokenPipeError, ConnectionResetError, TimeoutError, OSError):
            # 클라이언트 중단/timeout. 임시 파일은 _receive의 finally가 정리했다.
            logger.info("raw archive receive aborted provider=%s", self._provider_for_log())
        except Exception:  # noqa: BLE001 - 응답·로그 노출 없이 중단으로 접는다
            logger.info("raw archive receive aborted provider=%s", self._provider_for_log())
        finally:
            self.server._slots.release()

    def _slots_acquire(self) -> bool:
        return self.server._slots.acquire(blocking=False)

    def _provider_for_log(self) -> str:
        provider = self.headers.get("X-Provider") or ""
        return provider if provider in KNOWN_PROVIDERS else "-"

    def _authorized(self) -> bool:
        header = self.headers.get("Authorization") or ""
        expected = b"Bearer " + self.server.token
        return hmac.compare_digest(header.encode("utf-8", "surrogatepass"), expected)

    # -- freshness report 수신 (Phase 2 §8.3) ----------------------------------

    def _dispatch_freshness(self) -> None:
        if not self._authorized():
            self._fail(401, "unauthorized")
            return
        if not self.server._freshness_slots.acquire(blocking=False):
            self._fail(503, "busy", retry_after=5)
            return
        try:
            self._receive_freshness()
        except (BrokenPipeError, ConnectionResetError, TimeoutError, OSError):
            logger.info("freshness report receive aborted")
        except Exception:  # noqa: BLE001 - 응답·로그 노출 없이 중단으로 접는다
            logger.info("freshness report receive aborted")
        finally:
            self.server._freshness_slots.release()

    def _receive_freshness(self) -> None:
        """bounded memory read로 v1 report를 재검증하고 latest-only로 upsert한다.

        machine id는 body가 아니라 ingress가 credential verification에서 유도해
        내부 header로만 전달한 값이다. 로그·응답에 machine id/body를 남기지 않는다.
        """
        server = self.server
        te_values = self.headers.get_all("Transfer-Encoding", [])
        if any(value.strip().lower() != "identity" for value in te_values):
            self._fail(400, "unsupported_transfer_encoding")
            return

        media_type = (self.headers.get("Content-Type") or "").split(";")[0].strip().lower()
        if media_type != "application/json":
            self._fail(400, "invalid_content_type")
            return

        machine_id = self.headers.get("X-Machine-Id") or ""
        if _HEADER_VALUE_RE.fullmatch(machine_id) is None:
            self._fail(400, "invalid_headers")
            return

        declared = self._declared_length()
        if declared is None:
            self._fail(411, "length_required")
            return
        if declared <= 0:
            self._fail(400, "invalid_length")
            return
        if declared > MAX_REPORT_BYTES:
            self._fail(413, "payload_too_large")
            return

        # ≤64KiB의 bounded memory read — streaming 임시 파일 계층 없이 읽는다.
        self.connection.settimeout(server.read_timeout)
        chunks: list[bytes] = []
        remaining = declared
        truncated = False
        while remaining > 0:
            chunk = self.rfile.read(remaining)
            if not chunk:
                truncated = True
                break
            chunks.append(chunk)
            remaining -= len(chunk)
        if truncated:
            self._fail(400, "truncated_body")
            return
        raw = b"".join(chunks)

        report, error = validate_freshness_report(raw)
        if report is None:
            self._fail(400, error)
            return

        try:
            outcome = server.store.upsert_client_freshness(
                machine_id=machine_id,
                schema_version=report["schema_version"],
                status=report["status"],
                input_state=report["input_state"],
                checked_at=report["_checked_at_utc"],
                report_sha256=sha256_hex(raw),
                report_json=canonical_report_json(report),
                statement_timeout_ms=server.freshness_statement_timeout_ms,
            )
        except Exception:  # noqa: BLE001 - 예외 메시지(DSN/내부 경로)를 로그에 남기지 않는다
            logger.info("freshness report store failed")
            self._fail(503, "storage_unavailable")
            return

        logger.info("freshness report stored outcome=%s", outcome)
        self._write_json(200, {"status": "accepted", "result": outcome})

    # -- 수신·검증·저장 --------------------------------------------------------

    def _receive(self) -> None:
        server = self.server
        # chunked 등 identity가 아닌 Transfer-Encoding은 받지 않는다.
        # Content-Length: 0 + 빈 해시 조합으로 빈 archive가 저장되지 않게,
        # 임시 파일을 만들기 전에 거절한다.
        te_values = self.headers.get_all("Transfer-Encoding", [])
        if any(value.strip().lower() != "identity" for value in te_values):
            self._fail(400, "unsupported_transfer_encoding")
            return

        media_type = (self.headers.get("Content-Type") or "").split(";")[0].strip().lower()
        if media_type != "application/octet-stream":
            self._fail(400, "invalid_content_type")
            return

        provider = self.headers.get("X-Provider") or ""
        machine_id = self.headers.get("X-Machine-Id") or ""
        source_id = self.headers.get("X-Source-Id") or ""
        session_id = self.headers.get("X-Session-Id") or ""
        expected_sha = (self.headers.get("X-Content-Sha256") or "").strip()
        if (
            provider not in KNOWN_PROVIDERS
            or _HEADER_VALUE_RE.fullmatch(machine_id) is None
            or _HEADER_VALUE_RE.fullmatch(source_id) is None
            or _SHA256_RE.fullmatch(expected_sha) is None
            or (session_id and _HEADER_VALUE_RE.fullmatch(session_id) is None)
        ):
            self._fail(400, "invalid_headers")
            return
        eff_source_id = effective_source_id(
            provider=provider,
            machine_id=machine_id,
            source_id=source_id,
            session_id=session_id or None,
        )

        observed_at = _parse_observed_at(self.headers.get("X-Observed-At"))
        if self.headers.get("X-Observed-At") is not None and observed_at is None:
            self._fail(400, "invalid_headers")
            return

        declared = self._declared_length()
        if declared is None:
            self._fail(411, "length_required")
            return
        if declared <= 0:
            self._fail(400, "invalid_length")
            return
        x_length = self.headers.get("X-Content-Length")
        if x_length is not None:
            try:
                if int(x_length) != declared:
                    self._fail(400, "length_mismatch")
                    return
            except ValueError:
                self._fail(400, "length_mismatch")
                return
        if declared > server.max_bytes:
            self._fail(413, "payload_too_large")
            return

        # 원본 source 식별은 헤더 값을 그대로 경로에 쓰지 않고 해시로 접는다.
        # (경로 탈출 방지 + session/source 원값의 저장·로그 노출 회피)
        # 임시 파일명은 여전히 source 신원 해시로 결정적이다: collect()의
        # 멱등성이 아니라, 같은 source의 동시 수신을 O_EXCL로 막아
        # 설계 §5.4의 "같은 source 다른 내용 처리 중 → 409"를 지키기 위해서다.
        stem_source = "\x00".join((provider, machine_id, eff_source_id)).encode("utf-8")
        stem = hashlib.sha256(stem_source).hexdigest()

        total = 0
        digest = hashlib.sha256()
        tmp_path: Path | None = None
        # 응답은 임시 파일 정리 뒤에 보낸다. 정리 전에 응답을 보내면 클라이언트가
        # 응답을 받는 시점에 스풀 파일이 남아 있어, 뒤이은 같은 source 수신이
        # O_EXCL로 막히거나 검사 시점에 잔류 파일이 보이는 레이스가 생긴다.
        response: tuple[str, int, Any, Any] | None = None
        try:
            self.connection.settimeout(server.read_timeout)
            tmp_path = server.temp_dir / f"{_TEMP_PREFIX}{stem}.bin"
            try:
                fd = os.open(tmp_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            except FileExistsError:
                tmp_path = None
                response = ("fail", 409, "receive_in_progress", None)
            else:
                truncated = False
                with os.fdopen(fd, "wb") as tmp:
                    remaining = declared
                    while remaining > 0:
                        chunk = self.rfile.read(min(_CHUNK_BYTES, remaining))
                        if not chunk:
                            # 선언 길이보다 먼저 끊김 — 클라이언트 중단/절단.
                            truncated = True
                            break
                        remaining -= len(chunk)
                        total += len(chunk)
                        digest.update(chunk)
                        tmp.write(chunk)
                    if not truncated:
                        tmp.flush()
                        os.fsync(tmp.fileno())
                if truncated:
                    response = ("fail", 400, "truncated_body", None)
                elif not hmac.compare_digest(digest.hexdigest(), expected_sha):
                    response = ("fail", 400, "hash_mismatch", None)
                else:
                    try:
                        result = ingest_raw_archive_file(
                            key=IntentKey(
                                machine_id=machine_id,
                                provider=provider,
                                source_id=eff_source_id,
                                content_sha256=expected_sha,
                            ),
                            path=tmp_path,
                            size_bytes=total,
                            objects=server.objects,
                            store=server.store,
                            observed_at=observed_at,
                        )
                    except IntentInProgress as exc:
                        response = (
                            "fail",
                            409,
                            "intent_in_progress",
                            exc.retry_after_seconds,
                        )
                    except Exception:  # noqa: BLE001 - psycopg 등 RawArchiveError 밖의 저장 실패 포함
                        # 예외 메시지에는 임시 경로·DSN이 들어갈 수 있어 로그에 남기지 않는다.
                        # S3 PUT 성공 후 PG 실패면 pending intent가 남아 재시도·reconcile로 복구한다.
                        logger.info(
                            "raw archive ingest failed provider=%s size=%d", provider, total
                        )
                        response = ("fail", 503, "storage_unavailable", None)
                    else:
                        logger.info(
                            "raw archive stored provider=%s size=%d created=%s",
                            provider,
                            total,
                            result.status_code == 201,
                        )
                        response = (
                            "success",
                            result.status_code,
                            {
                                "status": "stored",
                                "content_sha256": expected_sha,
                                "size_bytes": total,
                                "object_created": result.object_created,
                                "snapshot_created": result.snapshot_created,
                                "revision": result.revision,
                                "intent_status": result.intent_status,
                            },
                            None,
                        )
        finally:
            if tmp_path is not None:
                try:
                    tmp_path.unlink(missing_ok=True)
                except OSError:
                    pass

        if response is not None:
            if response[0] == "success":
                self._write_json(response[1], response[2])
            else:
                self._fail(response[1], response[2], retry_after=response[3])

    def _declared_length(self) -> int | None:
        raw = self.headers.get("Content-Length")
        if raw is None:
            return None
        try:
            value = int(raw)
        except ValueError:
            return -1
        return value if value >= 0 else -1

    # -- 응답 ------------------------------------------------------------------

    def _fail(self, status: int, error: str, *, retry_after: int | None = None) -> None:
        logger.info("raw archive rejected status=%d error=%s", status, error)
        body_extra: dict[str, Any] = {}
        if retry_after is not None:
            body_extra["retry_after"] = retry_after
        try:
            self._write_json(status, {"status": "error", "error": error}, body_extra)
        except OSError:
            pass  # 클라이언트가 이미 끊겼다.

    def _write_json(
        self, status: int, value: dict[str, Any], extra: dict[str, Any] | None = None
    ) -> None:
        if extra:
            value = {**value, **extra}
        body = json.dumps(value, ensure_ascii=True, sort_keys=True).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        if extra and "retry_after" in extra:
            self.send_header("Retry-After", str(extra["retry_after"]))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, _format: str, *_args: object) -> None:
        # 기본 접근 로그는 경로·헤더를 남길 수 있어 끈다.
        return


def main(argv: list[str] | None = None) -> int:
    """`raw-archive-worker-ingress` 진입점. 비밀은 환경변수에서만 읽는다."""
    env = os.environ
    parser = argparse.ArgumentParser(prog="raw-archive-worker-ingress")
    parser.add_argument("--host", default=env.get("RAW_ARCHIVE_INGEST_HOST", "127.0.0.1"))
    parser.add_argument(
        "--port", type=int, default=int(env.get("RAW_ARCHIVE_INGEST_PORT", "8791"))
    )
    parser.add_argument(
        "--temp-dir", default=env.get("RAW_ARCHIVE_INGEST_TEMP_DIR", "")
    )
    parser.add_argument(
        "--max-bytes",
        type=int,
        default=int(env.get("RAW_ARCHIVE_INGEST_MAX_BYTES", str(DEFAULT_MAX_BYTES))),
    )
    parser.add_argument(
        "--read-timeout",
        type=float,
        default=env.get("RAW_ARCHIVE_INGEST_READ_TIMEOUT", str(DEFAULT_READ_TIMEOUT)),
    )
    parser.add_argument(
        "--max-concurrent",
        type=int,
        default=env.get("RAW_ARCHIVE_INGEST_MAX_CONCURRENT", str(DEFAULT_MAX_CONCURRENT)),
    )
    parser.add_argument(
        "--s3-timeout",
        type=float,
        default=env.get("RAW_ARCHIVE_S3_TIMEOUT", "120.0"),
    )
    parser.add_argument("--endpoint", default=env.get("RAW_ARCHIVE_S3_ENDPOINT", ""))
    parser.add_argument("--bucket", default=env.get("RAW_ARCHIVE_S3_BUCKET", ""))
    parser.add_argument("--dsn", default=env.get("RAW_ARCHIVE_PG_DSN", ""))
    parser.add_argument(
        "--schema", default=env.get("RAW_ARCHIVE_PG_SCHEMA", "raw_archive")
    )
    args = parser.parse_args(argv)

    invalid: list[str] = []
    if args.max_bytes <= 0:
        invalid.append("--max-bytes must be positive")
    if args.read_timeout <= 0 or not math.isfinite(args.read_timeout):
        invalid.append("--read-timeout must be positive")
    if args.max_concurrent < 1:
        invalid.append("--max-concurrent must be >= 1")
    if args.s3_timeout <= 0 or not math.isfinite(args.s3_timeout):
        invalid.append("--s3-timeout must be positive")
    if invalid:
        for message in invalid:
            print(message, file=sys.stderr)
        return 2

    token = env.get(TOKEN_ENV, "")
    required = {
        TOKEN_ENV: token,
        "RAW_ARCHIVE_S3_ENDPOINT": args.endpoint,
        "RAW_ARCHIVE_S3_BUCKET": args.bucket,
        "RAW_ARCHIVE_S3_ACCESS_KEY": env.get("RAW_ARCHIVE_S3_ACCESS_KEY", ""),
        "RAW_ARCHIVE_S3_SECRET_KEY": env.get("RAW_ARCHIVE_S3_SECRET_KEY", ""),
        "RAW_ARCHIVE_PG_DSN": args.dsn,
    }
    missing = [name for name, value in required.items() if not value]
    if missing:
        print(f"missing configuration: {', '.join(missing)}", file=sys.stderr)
        return 2

    objects = S3ObjectStore(
        args.endpoint,
        args.bucket,
        required["RAW_ARCHIVE_S3_ACCESS_KEY"],
        required["RAW_ARCHIVE_S3_SECRET_KEY"],
        timeout_seconds=args.s3_timeout,
    )
    objects.ensure_bucket()
    store = ArchiveStore(args.dsn, schema=args.schema)
    store.ensure_schema()
    temp_dir = (
        Path(args.temp_dir)
        if args.temp_dir
        else Path(tempfile.gettempdir()) / "raw-archive-ingress"
    )
    server = build_raw_archive_server(
        args.host,
        args.port,
        token=token,
        objects=objects,
        store=store,
        temp_dir=temp_dir,
        max_bytes=args.max_bytes,
        read_timeout=args.read_timeout,
        max_concurrent=args.max_concurrent,
    )
    try:
        server.serve_forever()
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
