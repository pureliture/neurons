"""원문 트랜스크립트 보관소.

CouchDB `transcript_source` 는 redacted 파생본 저장소다. 이 모듈은 그 원본 바이트를
불변으로 보관하는 별도 경로이고, 두 저장소를 섞지 않는다.

설계에서 바꾸지 않는 것:

* 저장 단위는 **파일 1개 = 객체 1개**다. 세션으로 묶지 않는다. 묶는 순간 원본 바이트가
  아니게 되고, 나중에 묶는 규칙을 바꾸면 원본을 잃는다.
* 객체 키는 **내용 해시**다. 같은 바이트는 몇 번을 올려도 객체 1개다.
* 스냅샷의 정체는 **(파일 지문, 개정번호)** 다. 내용 해시로 정체를 만들면 파일이
  A→B→A 로 돌아갈 때 이전 스냅샷을 덮어쓴다(2026-12-03 리뷰에서 재현).
* 원문은 삭제하지 않는다. `retention_policy` 는 파생물 정리용이다.

의도적으로 하나의 모듈에 둔다. 값 객체·저장소·수집기가 같은 불변식을 공유하는데
파일을 나누면 그 불변식을 여러 곳에서 다시 설명해야 하고, 구현체를 가짜와 진짜로
두 벌 유지해야 한다. 제공자 경로 규칙도 새로 쓰지 않고 `couchdb_source.migration_cli`
의 것을 그대로 쓴다(경로를 아는 곳은 한 곳이어야 한다).

수집기는 `observe_source` 하나만 호출한다. 업로드는 `put_if_absent` 라 같은 내용이면
저장소가 거절하므로, "이미 있는지 먼저 물어보고 올린다"는 두 단계 확인이 필요 없다.
"""

from __future__ import annotations

import datetime
import email.utils
import errno
import hashlib
import math
import os
import re
import sys
import hmac
import http.client
import urllib.parse
import xml.etree.ElementTree as ET
from collections.abc import Callable, Iterable, Iterator, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import BinaryIO

KNOWN_PROVIDERS = frozenset(
    {
        "claude",
        "codex",
        "gemini",
        "antigravity",
        "hermes",
        "paseo",
        "grok",
        "opencode",
        "omp",
        "devin",
    }
)
DEFAULT_MEDIA_TYPE = "application/octet-stream"
DEFAULT_MAX_FILE_BYTES = 256 * 1024 * 1024
DEFAULT_INTENT_LEASE_SECONDS = 300

#: 스트리밍 읽기·전송 청크 크기. 전체 body를 메모리에 올리지 않기 위한 상한이다.
STREAM_CHUNK_BYTES = 1024 * 1024

#: S3 단일 PUT 상한(5GiB). 이보다 크면 스트리밍 단일 PUT을 쓰지 않는다.
_S3_SINGLE_PUT_MAX_BYTES = 5 * 1024 * 1024 * 1024
_PROVIDER_LIST = ", ".join(f"'{p}'" for p in sorted(KNOWN_PROVIDERS))


class RawArchiveError(Exception):
    """원문 보관소 계약 위반."""


class CollectorError(RawArchiveError):
    """수집 계약 위반."""

class _StreamVerificationError(RawArchiveError):
    """스트림이 선언 크기·해시와 어긋났다. complete_body_sent 면 서버에 완전한 body 가 닿았다."""

    def __init__(self, message: str, *, complete_body_sent: bool) -> None:
        super().__init__(message)
        self.complete_body_sent = complete_body_sent


def _require_timezone_aware(value: datetime.datetime, field_name: str) -> None:
    """tzinfo가 있어도 utcoffset()이 None이면 naive다(표준 라이브러리 계약)."""
    if value.tzinfo is None or value.utcoffset() is None:
        raise RawArchiveError(f"{field_name} must be timezone-aware")


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def object_key(content_sha256: str) -> str:
    """내용 주소 객체 키. 앞 두 글자로 나눠 한 디렉터리에 몰리지 않게 한다."""
    if len(content_sha256) != 64 or any(c not in "0123456789abcdef" for c in content_sha256):
        raise RawArchiveError(f"content_sha256 must be 64 lowercase hex chars: {content_sha256!r}")
    return f"raw/sha256/{content_sha256[:2]}/{content_sha256}"


def source_fingerprint(provider: str, machine_id: str, source_path: str) -> str:
    """파일 신원. 경로가 아니라 (제공자, 기계, 경로) 조합의 해시다."""
    if provider not in KNOWN_PROVIDERS:
        raise RawArchiveError(f"unknown provider: {provider!r}")
    if not machine_id:
        raise RawArchiveError("machine_id is required")
    if not source_path:
        raise RawArchiveError("source_path is required")
    try:
        payload = "\x00".join((provider, machine_id, source_path)).encode("utf-8")
    except UnicodeEncodeError as exc:
        # surrogateescape 파일명 등 UTF-8로 표현 못 하는 신원은 PG text에도 못 넣는다.
        # 조용히 깨뜨리지 않고 보관소 오류로 거부한다(호출자는 파일 단위로 기록).
        raise RawArchiveError("source identity fields must be UTF-8 encodable") from exc
    return hashlib.sha256(payload).hexdigest()


@dataclass(frozen=True)
class RawObject:
    content_sha256: str
    size_bytes: int
    media_type: str = DEFAULT_MEDIA_TYPE

    def __post_init__(self) -> None:
        object_key(self.content_sha256)
        if self.size_bytes < 0:
            raise RawArchiveError("size_bytes must be >= 0")
        if not self.media_type:
            raise RawArchiveError("media_type must not be empty")

    @property
    def key(self) -> str:
        return object_key(self.content_sha256)


@dataclass(frozen=True)
class SourceIdentity:
    provider: str
    machine_id: str
    source_path: str
    session_hint: str = ""

    def __post_init__(self) -> None:
        source_fingerprint(self.provider, self.machine_id, self.source_path)

    @property
    def fingerprint(self) -> str:
        return source_fingerprint(self.provider, self.machine_id, self.source_path)


@dataclass(frozen=True)
class SourceSnapshot:
    identity: SourceIdentity
    content_sha256: str
    size_bytes: int
    observed_at: datetime.datetime
    revision: int
    modified_at: datetime.datetime | None = None

    def __post_init__(self) -> None:
        RawObject(self.content_sha256, self.size_bytes)
        if self.revision < 1:
            raise RawArchiveError("revision must be >= 1")
        _require_timezone_aware(self.observed_at, "observed_at")
        if self.modified_at is not None:
            _require_timezone_aware(self.modified_at, "modified_at")

    @property
    def key(self) -> tuple[str, int]:
        return (self.identity.fingerprint, self.revision)


@dataclass(frozen=True)
class RecordResult:
    object_created: bool
    snapshot_created: bool
    revision: int


# --------------------------------------------------------------------- intent
# 완료 프로토콜(설계 §5.6): PG intent(pending) → S3 put-if-absent → PG committed.
# 201 은 intent 가 committed 된 뒤에만 돌려준다. 같은 키의 재전송은 200 이고
# snapshot_created 는 False 다. 살아 있는 lease 는 409(InProgress) 로 알린다.


@dataclass(frozen=True)
class IntentKey:
    """멱등 키: (machine_id, provider, source_id, content_sha256)."""

    machine_id: str
    provider: str
    source_id: str
    content_sha256: str

    def __post_init__(self) -> None:
        if self.provider not in KNOWN_PROVIDERS:
            raise RawArchiveError(f"unknown provider: {self.provider!r}")
        if not self.machine_id:
            raise RawArchiveError("machine_id is required")
        if not self.source_id:
            raise RawArchiveError("source_id is required")
        object_key(self.content_sha256)

    @property
    def object_key(self) -> str:
        return object_key(self.content_sha256)

    def lock_seed(self) -> str:
        # NUL은 PostgreSQL text 파라미터로 전달할 수 없으므로 unit separator를 쓴다.
        return "\x1f".join(
            ("raw-archive-intent", self.machine_id, self.provider, self.source_id, self.content_sha256)
        )


@dataclass(frozen=True)
class IntentRecord:
    key: IntentKey
    size_bytes: int
    status: str  # pending | committed | failed
    lease_expires_at: datetime.datetime | None
    created_at: datetime.datetime
    updated_at: datetime.datetime
    snapshot_created: bool | None = None
    revision: int | None = None


@dataclass(frozen=True)
class IntentClaim:
    outcome: str  # claimed | committed | in_progress
    record: IntentRecord
    created: bool = False
    reclaimed: bool = False
    retry_after_seconds: int = 0


class IntentInProgress(RawArchiveError):
    """살아 있는 lease. 호출자는 409 + Retry-After 로 응답한다."""

    def __init__(self, key: IntentKey, retry_after_seconds: int) -> None:
        self.intent_key = key
        self.retry_after_seconds = max(1, int(retry_after_seconds))
        super().__init__(
            f"intent in progress: retry after {self.retry_after_seconds}s "
            f"(provider={key.provider} sha256={key.content_sha256})"
        )


@dataclass(frozen=True)
class IngestResult:
    status_code: int  # 201 신규 완료 | 200 이미 committed
    snapshot_created: bool
    object_created: bool
    revision: int | None
    intent_status: str


@dataclass(frozen=True)
class StoredObject:
    key: str
    size_bytes: int
    last_modified: datetime.datetime | None


# --------------------------------------------------------------------------- S3


class S3ObjectStore:
    """S3 프로토콜 클라이언트. 표준 라이브러리만 쓴다(boto3 미설치 환경).

    `put_if_absent` 는 먼저 HEAD 로 존재를 확인하고, 없으면 `If-None-Match: *`
    조건부 PUT 을 보낸다. 존재하는 객체에 대용량 조건부 PUT 을 보내면
    SeaweedFS(4.56)가 412 대신 연결을 끊으므로(ECONNRESET), HEAD 선확인이
    멱등 성공 경로를 지킨다. 서버가 조건부 PUT 을 무시해도 결과는 같다 —
    키가 내용 해시라 같은 키에 다른 바이트가 올 수 없다.
    """

    def __init__(
        self,
        endpoint: str,
        bucket: str,
        access_key: str,
        secret_key: str,
        region: str = "us-east-1",
        timeout_seconds: float = 120.0,
    ) -> None:
        self.endpoint = endpoint
        self.bucket = bucket
        self.access_key = access_key
        self.secret_key = secret_key
        self.region = region
        self.timeout_seconds = timeout_seconds

    def _parts(self) -> tuple[str, int, bool]:
        parsed = urllib.parse.urlparse(self.endpoint)
        host = parsed.hostname
        if not host:
            raise RawArchiveError(f"endpoint has no host: {self.endpoint!r}")
        port = parsed.port or (443 if parsed.scheme == "https" else 80)
        return host, port, parsed.scheme == "https"

    @staticmethod
    def _canonical_query(
        query: dict[str, str] | Iterable[tuple[str, str]] | None = None,
    ) -> str:
        """SigV4 canonical query string. 전송 query 와 서명 canonical 이 같은 문자열이어야 한다.

        AWS 규칙: 키·값을 RFC3986 인코딩(unreserved `A-Za-z0-9-_.~` 만 그대로,
        공백은 `+` 가 아닌 `%20`), 인코딩된 키로 정렬하고 같은 키면 인코딩된
        값으로 정렬, 빈 값도 `k=` 로 쓴다. `urlencode` 는 입력 순서를 유지하고
        공백을 `+` 로 바꿔 canonical 과 어긋난다.
        """
        if not query:
            return ""
        items = query.items() if isinstance(query, dict) else query
        encoded = [
            (
                urllib.parse.quote(str(key), safe="-_.~"),
                urllib.parse.quote(str(value), safe="-_.~"),
            )
            for key, value in items
        ]
        encoded.sort(key=lambda pair: (pair[0], pair[1]))
        return "&".join(f"{key}={value}" for key, value in encoded)

    def _signed(
        self,
        method: str,
        path: str,
        payload_hash: str,
        extra: dict[str, str],
        query: dict[str, str] | Iterable[tuple[str, str]] | None = None,
    ) -> dict[str, str]:
        canonical_query = self._canonical_query(query)
        host, port, _ = self._parts()
        host_header = f"{host}:{port}"
        now = datetime.datetime.now(datetime.timezone.utc)
        amz_date = now.strftime("%Y%m%dT%H%M%SZ")
        date_stamp = now.strftime("%Y%m%d")
        scope = f"{date_stamp}/{self.region}/s3/aws4_request"

        headers = dict(extra)
        headers.update(
            {
                "host": host_header,
                "x-amz-content-sha256": payload_hash,
                "x-amz-date": amz_date,
            }
        )
        names = sorted(headers)
        canonical = "\n".join(
            [
                method,
                path,
                canonical_query,
                "".join(f"{n}:{headers[n].strip()}\n" for n in names),
                ";".join(names),
                payload_hash,
            ]
        )
        to_sign = "\n".join(
            [
                "AWS4-HMAC-SHA256",
                amz_date,
                scope,
                hashlib.sha256(canonical.encode("utf-8")).hexdigest(),
            ]
        )
        signing_key = ("AWS4" + self.secret_key).encode("utf-8")
        for part in (date_stamp, self.region, "s3", "aws4_request"):
            signing_key = hmac.new(signing_key, part.encode("utf-8"), hashlib.sha256).digest()
        signature = hmac.new(signing_key, to_sign.encode("utf-8"), hashlib.sha256).hexdigest()

        sent = {n: v for n, v in headers.items() if n != "host"}
        sent["Host"] = host_header
        sent["Authorization"] = (
            "AWS4-HMAC-SHA256 "
            f"Credential={self.access_key}/{scope}, "
            f"SignedHeaders={';'.join(names)}, Signature={signature}"
        )
        return sent

    def _send(
        self,
        method: str,
        path: str,
        body: bytes,
        extra: dict[str, str] | None = None,
        query: dict[str, str] | Iterable[tuple[str, str]] | None = None,
    ) -> tuple[int, bytes]:
        status, body, _headers = self._send_with_headers(
            method, path, body, extra=extra, query=query
        )
        return status, body

    def _send_with_headers(
        self,
        method: str,
        path: str,
        body: bytes,
        extra: dict[str, str] | None = None,
        query: dict[str, str] | Iterable[tuple[str, str]] | None = None,
        timeout_seconds: float | None = None,
    ) -> tuple[int, bytes, dict[str, str]]:
        host, port, use_tls = self._parts()
        # 전송 query 와 서명 canonical query 는 같은 헬퍼 산출물 하나만 쓴다.
        canonical_query = self._canonical_query(query)
        headers = self._signed(method, path, sha256_hex(body), extra or {}, query=query)
        headers["Content-Length"] = str(len(body))
        conn_cls = http.client.HTTPSConnection if use_tls else http.client.HTTPConnection
        effective_timeout = self.timeout_seconds if timeout_seconds is None else timeout_seconds
        conn = conn_cls(host, port, timeout=effective_timeout)
        try:
            conn.request(
                method,
                f"{path}?{canonical_query}" if canonical_query else path,
                body=body,
                headers=headers,
            )
            resp = conn.getresponse()
            response_headers = {k.lower(): v for k, v in resp.getheaders()}
            return resp.status, resp.read(), response_headers
        except (OSError, http.client.HTTPException) as exc:
            # IncompleteRead 등 HTTP 프로토콜 오류는 OSError가 아니다.
            raise RawArchiveError(f"{method} {path} failed: {exc}") from exc
        finally:
            conn.close()

    def _object_path(self, key: str) -> str:
        segments = [self.bucket, *key.split("/")]
        return "/" + "/".join(urllib.parse.quote(s, safe="-_.~") for s in segments)

    def put_if_absent(self, key: str, data: bytes, *, media_type: str = DEFAULT_MEDIA_TYPE) -> bool:
        if self.exists(key):
            return False
        try:
            status, body = self._send(
                "PUT", self._object_path(key), data, {"if-none-match": "*", "content-type": media_type}
            )
        except (OSError, RawArchiveError):
            # PUT 전송 중 연결이 끊겼을 수 있다. 객체가 실제로 들어갔으면
            # 멱등 성공으로 처리하고, 아니면 원래 오류를 그대로 전파한다.
            try:
                if self.exists(key):
                    return False
            except (OSError, RawArchiveError):
                pass
            raise
        if status in (200, 201, 204):
            return True
        if status in (409, 412):
            # 조건부 PUT 거절은 객체 존재를 보장하지 않는다 (동시 삭제 등).
            # 존재를 확인했을 때만 중복으로 보고, 아니면 재시도 가능 실패로 남긴다.
            if self.exists(key):
                return False
            raise RawArchiveError(
                f"PUT {key} failed: status={status} (object existence unconfirmed) "
                f"body={body[:200]!r}"
            )
        raise RawArchiveError(f"PUT {key} failed: status={status} body={body[:200]!r}")

    def _send_stream_put(
        self,
        path: str,
        stream: BinaryIO,
        *,
        size_bytes: int,
        payload_sha256: str,
        extra: dict[str, str],
    ) -> tuple[int, bytes, str]:
        """파일형 stream을 고정 청크로 보내고 실제 전송분 해시를 돌려준다.

        Content-Length와 SigV4 payload 해시(내용 해시)를 PUT 전에 알므로
        단일 PUT으로 충분하다 — multipart 가 필요 없다.
        """
        host, port, use_tls = self._parts()
        headers = self._signed("PUT", path, payload_sha256, extra)
        headers["Content-Length"] = str(size_bytes)
        conn_cls = http.client.HTTPSConnection if use_tls else http.client.HTTPConnection
        conn = conn_cls(host, port, timeout=self.timeout_seconds)
        hasher = hashlib.sha256()
        sent = 0
        try:
            conn.putrequest("PUT", path)
            for name, value in headers.items():
                if name.lower() != "host":  # putrequest 가 이미 넣었다
                    conn.putheader(name, value)
            conn.endheaders()
            while True:
                chunk = stream.read(STREAM_CHUNK_BYTES)
                if not chunk:
                    break
                if sent + len(chunk) > size_bytes:
                    raise _StreamVerificationError(
                        f"stream exceeds expected size {size_bytes} for {path}",
                        complete_body_sent=sent == size_bytes,
                    )
                hasher.update(chunk)
                conn.send(chunk)
                sent += len(chunk)
            if sent != size_bytes:
                raise _StreamVerificationError(
                    f"stream ended early: {sent} < {size_bytes} for {path}",
                    complete_body_sent=False,
                )
            resp = conn.getresponse()
            return resp.status, resp.read(), hasher.hexdigest()
        except _StreamVerificationError:
            raise
        except (OSError, http.client.HTTPException) as exc:
            raise RawArchiveError(f"PUT {path} failed: {exc}") from exc
        finally:
            conn.close()

    def put_if_absent_stream(
        self,
        key: str,
        open_stream: Callable[[], BinaryIO],
        *,
        size_bytes: int,
        payload_sha256: str,
        media_type: str = DEFAULT_MEDIA_TYPE,
    ) -> bool:
        """스트림을 청크 단위로 PUT 한다. 전체 body를 메모리에 올리지 않는다.

        `open_stream` 은 HEAD 선확인을 통과할 때만 호출된다. 전송 중 해시·크기가
        선언과 어긋나 서버에 완전한 body 가 닿았으면 그 객체를 삭제하고 실패한다.
        """
        if size_bytes < 0 or size_bytes > _S3_SINGLE_PUT_MAX_BYTES:
            raise RawArchiveError(f"stream size out of single-PUT range: {size_bytes}")
        if self.exists(key):
            return False
        try:
            with open_stream() as stream:
                status, body, actual_sha256 = self._send_stream_put(
                    self._object_path(key),
                    stream,
                    size_bytes=size_bytes,
                    payload_sha256=payload_sha256,
                    extra={"if-none-match": "*", "content-type": media_type},
                )
        except _StreamVerificationError as exc:
            if exc.complete_body_sent:
                try:
                    self.delete(key)
                except (OSError, RawArchiveError):
                    pass
            raise RawArchiveError(str(exc)) from exc
        except (OSError, RawArchiveError):
            # PUT 전송 중 연결이 끊겼을 수 있다 (put_if_absent 와 같은 복구).
            try:
                if self.exists(key):
                    return False
            except (OSError, RawArchiveError):
                pass
            raise
        if status in (200, 201, 204):
            if actual_sha256 != payload_sha256:
                try:
                    self.delete(key)
                except (OSError, RawArchiveError):
                    pass
                raise RawArchiveError(
                    f"content_sha256 mismatch for {key}: "
                    f"expected={payload_sha256} actual={actual_sha256}"
                )
            return True
        if status in (409, 412):
            # 조건부 PUT 거절은 객체 존재를 보장하지 않는다 (동시 삭제 등).
            # 존재를 확인했을 때만 중복으로 보고, 아니면 재시도 가능 실패로 남긴다.
            if self.exists(key):
                return False
            raise RawArchiveError(
                f"PUT {key} failed: status={status} (object existence unconfirmed) "
                f"body={body[:200]!r}"
            )
        raise RawArchiveError(f"PUT {key} failed: status={status} body={body[:200]!r}")

    def get(self, key: str) -> bytes:
        status, body = self._send("GET", self._object_path(key), b"")
        if status != 200:
            raise RawArchiveError(f"GET {key} failed: status={status}")
        return body

    def exists(self, key: str) -> bool:
        status, _ = self._send("HEAD", self._object_path(key), b"")
        if status == 200:
            return True
        if status == 404:
            return False
        # 403은 부재를 확정하지 않는다(자격 부족 등). 존재 단정도 부재 단정도 금지.
        raise RawArchiveError(f"HEAD {key} failed: status={status}")

    def stat_object(self, key: str, *, timeout_seconds: float | None = None) -> StoredObject | None:
        """HEAD metadata를 돌려준다. 없으면 None, indeterminate면 fail-closed 예외."""
        if timeout_seconds is not None and (
            not math.isfinite(timeout_seconds) or timeout_seconds <= 0
        ):
            raise RawArchiveError("HEAD timeout must be positive")
        status, _body, headers = self._send_with_headers(
            "HEAD",
            self._object_path(key),
            b"",
            timeout_seconds=timeout_seconds,
        )
        if status == 404:
            return None
        if status != 200:
            raise RawArchiveError(f"HEAD {key} failed: status={status}")
        try:
            size_bytes = int(headers.get("content-length", ""))
        except ValueError as exc:
            raise RawArchiveError(f"HEAD {key} missing valid content-length") from exc
        if size_bytes < 0:
            raise RawArchiveError(f"HEAD {key} missing valid content-length")
        last_modified = None
        last_modified_raw = headers.get("last-modified", "")
        if last_modified_raw:
            try:
                parsed = email.utils.parsedate_to_datetime(last_modified_raw)
            except (TypeError, ValueError) as exc:
                raise RawArchiveError(f"HEAD {key} invalid last-modified") from exc
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=datetime.timezone.utc)
            last_modified = parsed
        return StoredObject(key=key, size_bytes=size_bytes, last_modified=last_modified)

    def delete(self, key: str) -> bool:
        status, body = self._send("DELETE", self._object_path(key), b"")
        if status in (200, 204):
            return True
        if status == 404:
            return False
        raise RawArchiveError(f"DELETE {key} failed: status={status} body={body[:200]!r}")

    def list_objects(self, prefix: str = "raw/sha256/") -> list[StoredObject]:
        """ListObjectsV2. reconciliation 의 고아 객체 탐색용이다."""
        path = "/" + urllib.parse.quote(self.bucket, safe="-_.~")
        found: list[StoredObject] = []
        token = ""
        while True:
            params = {"list-type": "2", "prefix": prefix, "max-keys": "1000"}
            if token:
                params["continuation-token"] = token
            status, body = self._send("GET", path, b"", query=params)
            if status != 200:
                raise RawArchiveError(f"LIST {prefix} failed: status={status} body={body[:200]!r}")
            root = ET.fromstring(body)

            def local_name(tag: object) -> str:
                # S3 호환 서버마다 기본 네임스페이스가 다르다(예: 2006-03-01,
                # 2009-10-26). 태그 전체가 아니라 localname으로만 찾는다.
                return tag.rsplit("}", 1)[-1] if isinstance(tag, str) else ""

            def child_text(el: ET.Element, name: str) -> str:
                for child in el:
                    if local_name(child.tag) == name:
                        return child.text if child.text else ""
                return ""

            for contents in root:
                if local_name(contents.tag) != "Contents":
                    continue
                lm_raw = child_text(contents, "LastModified")
                last_modified = None
                if lm_raw:
                    parsed = datetime.datetime.fromisoformat(lm_raw.replace("Z", "+00:00"))
                    last_modified = parsed if parsed.tzinfo else parsed.replace(tzinfo=datetime.timezone.utc)
                found.append(
                    StoredObject(
                        key=child_text(contents, "Key"),
                        size_bytes=int(child_text(contents, "Size") or 0),
                        last_modified=last_modified,
                    )
                )
            if child_text(root, "IsTruncated").lower() != "true":
                return found
            token = child_text(root, "NextContinuationToken")
            if not token:
                raise RawArchiveError(f"LIST {prefix} truncated without continuation token")

    def ensure_bucket(self) -> None:
        path = "/" + urllib.parse.quote(self.bucket, safe="-_.~")
        status, _body = self._send("HEAD", path, b"")
        if status == 200:
            return
        if status != 404:
            raise RawArchiveError(f"bucket head failed: status={status}")
        body = b""
        if self.region != "us-east-1":
            # us-east-1 밖에서는 LocationConstraint 없는 생성 요청을 거부한다.
            region = (
                self.region.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
            )
            body = (
                '<?xml version="1.0" encoding="UTF-8"?>'
                '<CreateBucketConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
                f"<LocationConstraint>{region}</LocationConstraint>"
                "</CreateBucketConfiguration>"
            ).encode("utf-8")
        headers = self._signed("PUT", path, sha256_hex(body), {})
        headers["Content-Length"] = str(len(body))
        host, port, use_tls = self._parts()
        conn_cls = http.client.HTTPSConnection if use_tls else http.client.HTTPConnection
        conn = conn_cls(host, port, timeout=self.timeout_seconds)
        try:
            conn.request("PUT", path, body=body, headers=headers)
            resp = conn.getresponse()
            try:
                resp_body = resp.read()
            except (OSError, http.client.HTTPException) as exc:
                raise RawArchiveError(f"bucket create failed: {exc}") from exc
            if resp.status in (200, 204):
                return
            if resp.status == 409:
                code = ""
                try:
                    for el in ET.fromstring(resp_body):
                        if el.tag.rsplit("}", 1)[-1] == "Code":
                            code = el.text or ""
                            break
                except ET.ParseError:
                    pass
                if code == "BucketAlreadyOwnedByYou":
                    return
                raise RawArchiveError(
                    f"bucket create failed: status=409 code={code or 'unknown'}"
                )
            raise RawArchiveError(f"bucket create failed: status={resp.status}")
        finally:
            conn.close()


# ------------------------------------------------------------------ PostgreSQL

SCHEMA_SQL = f"""
CREATE TABLE IF NOT EXISTS raw_object (
    content_sha256  text PRIMARY KEY CHECK (content_sha256 ~ '^[0-9a-f]{{64}}$'),
    size_bytes      bigint NOT NULL CHECK (size_bytes >= 0),
    media_type      text NOT NULL CHECK (media_type <> ''),
    store_key       text GENERATED ALWAYS AS
                      ('raw/sha256/' || left(content_sha256, 2) || '/' || content_sha256) STORED,
    first_stored_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS raw_object_by_first_stored_at
    ON raw_object (first_stored_at);

CREATE TABLE IF NOT EXISTS source_file (
    fingerprint    text PRIMARY KEY CHECK (fingerprint ~ '^[0-9a-f]{{64}}$'),
    provider       text NOT NULL CHECK (provider IN ({_PROVIDER_LIST})),
    machine_id     text NOT NULL,
    source_path    text NOT NULL,
    session_hint   text NOT NULL DEFAULT '',
    first_seen_at  timestamptz NOT NULL DEFAULT now(),
    last_seen_at   timestamptz NOT NULL DEFAULT now(),
    -- 마지막 스캔에서 보이지 않은 시각. NULL 이면 정상.
    -- 이 값이 없으면 "파일이 사라졌다"와 "아직 안 읽었다"를 구분할 수 없다.
    missing_since  timestamptz
);

CREATE TABLE IF NOT EXISTS source_snapshot (
    fingerprint    text NOT NULL REFERENCES source_file(fingerprint) ON DELETE RESTRICT,
    revision       integer NOT NULL CHECK (revision >= 1),
    content_sha256 text NOT NULL REFERENCES raw_object(content_sha256) ON DELETE RESTRICT,
    observed_at    timestamptz NOT NULL,
    modified_at    timestamptz,
    -- 원본 관측 시각이 아니라 서버가 이 revision을 durable ledger에 기록한 시각.
    -- 2026-12 이전 row는 NULL일 수 있으며 health aggregate는 NULL을 최신 완료 증거로 쓰지 않는다.
    recorded_at    timestamptz,
    PRIMARY KEY (fingerprint, revision)
);

CREATE INDEX IF NOT EXISTS source_snapshot_by_content
    ON source_snapshot (content_sha256);

-- intent protocol을 통한 새 revision의 durable completion만 따로 남긴다.
-- manual collect/observe_source는 raw ledger에는 들어가지만 client publishing ack가 아니다.
CREATE TABLE IF NOT EXISTS raw_archive_completion (
    fingerprint  text NOT NULL,
    revision     integer NOT NULL CHECK (revision >= 1),
    recorded_at  timestamptz NOT NULL,
    PRIMARY KEY (fingerprint, revision),
    FOREIGN KEY (fingerprint, revision)
        REFERENCES source_snapshot (fingerprint, revision) ON DELETE RESTRICT
);

CREATE INDEX IF NOT EXISTS raw_archive_completion_by_recorded_at
    ON raw_archive_completion (recorded_at);

CREATE TABLE IF NOT EXISTS parse_run (
    run_id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    content_sha256   text NOT NULL REFERENCES raw_object(content_sha256) ON DELETE RESTRICT,
    parser_name      text NOT NULL,
    parser_version   text NOT NULL,
    attempt          integer NOT NULL DEFAULT 1 CHECK (attempt >= 1),
    status           text NOT NULL CHECK (status IN ('pending', 'running', 'succeeded', 'failed')),
    started_at       timestamptz NOT NULL DEFAULT now(),
    finished_at      timestamptz,
    lease_expires_at timestamptz,
    error            text,
    UNIQUE (content_sha256, parser_name, parser_version, attempt),
    CHECK (finished_at IS NULL OR finished_at >= started_at),
    CHECK (status IN ('pending', 'running') OR finished_at IS NOT NULL)
);

CREATE INDEX IF NOT EXISTS parse_run_by_content ON parse_run (content_sha256);
CREATE INDEX IF NOT EXISTS parse_run_queue
    ON parse_run (status, started_at) WHERE status IN ('pending', 'running');

CREATE TABLE IF NOT EXISTS retention_policy (
    name         text PRIMARY KEY,
    tier         text NOT NULL CHECK (tier IN ('raw_immutable', 'derived_short', 'derived_long')),
    max_age_days integer CHECK (max_age_days IS NULL OR max_age_days >= 0),
    note         text NOT NULL DEFAULT '',
    CHECK (tier <> 'raw_immutable' OR max_age_days IS NULL)
);

CREATE TABLE IF NOT EXISTS raw_archive_intent (
    machine_id       text NOT NULL,
    provider         text NOT NULL CHECK (provider IN ({_PROVIDER_LIST})),
    source_id        text NOT NULL,
    content_sha256   text NOT NULL CHECK (content_sha256 ~ '^[0-9a-f]{{64}}$'),
    size_bytes       bigint NOT NULL CHECK (size_bytes >= 0),
    status           text NOT NULL CHECK (status IN ('pending', 'committed', 'failed')),
    lease_expires_at timestamptz,
    snapshot_created boolean,
    revision         integer,
    created_at       timestamptz NOT NULL DEFAULT now(),
    updated_at       timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (machine_id, provider, source_id, content_sha256)
);

CREATE INDEX IF NOT EXISTS raw_archive_intent_pending
    ON raw_archive_intent (status, created_at) WHERE status = 'pending';
CREATE INDEX IF NOT EXISTS raw_archive_intent_by_created_at
    ON raw_archive_intent (created_at);
CREATE INDEX IF NOT EXISTS raw_archive_intent_by_content
    ON raw_archive_intent (content_sha256, status);

-- machine당 최신 client freshness report 1건만 유지하는 latest-only additive
-- table이다. received_at/first_received_at은 server clock이고 checked_at은
-- 진단용 client clock이다. machine id는 server 내부 식별자로만 저장하며
-- alert/log 출력에 쓰지 않는다. history는 초기 범위가 아니다.
CREATE TABLE IF NOT EXISTS raw_archive_client_freshness_latest (
    machine_id        text PRIMARY KEY,
    schema_version    text NOT NULL,
    status            text NOT NULL,
    input_state       text NOT NULL,
    checked_at        timestamptz NOT NULL,
    first_received_at timestamptz NOT NULL,
    received_at       timestamptz NOT NULL,
    report_sha256     text NOT NULL CHECK (report_sha256 ~ '^[0-9a-f]{{64}}$'),
    report            jsonb NOT NULL
);
"""

PROVIDER_CONSTRAINT_MIGRATION_SQL = f"""
ALTER TABLE source_file DROP CONSTRAINT IF EXISTS source_file_provider_check;
ALTER TABLE source_file ADD CONSTRAINT source_file_provider_check
    CHECK (provider IN ({_PROVIDER_LIST}));

ALTER TABLE raw_archive_intent DROP CONSTRAINT IF EXISTS raw_archive_intent_provider_check;
ALTER TABLE raw_archive_intent ADD CONSTRAINT raw_archive_intent_provider_check
    CHECK (provider IN ({_PROVIDER_LIST}));
"""

# 기존 설치에는 CREATE TABLE IF NOT EXISTS가 새 column을 추가하지 않으므로
# 서버 기록 시각 column과 집계 index를 별도 idempotent migration으로 둔다.
# 기존 row는 임의 추정값으로 backfill하지 않고 NULL로 둔다.
SNAPSHOT_RECORDED_AT_MIGRATION_SQL = """
ALTER TABLE source_snapshot ADD COLUMN IF NOT EXISTS recorded_at timestamptz;
CREATE INDEX IF NOT EXISTS source_snapshot_by_recorded_at
    ON source_snapshot (recorded_at) WHERE recorded_at IS NOT NULL;
"""

# health aggregate producer는 시간 범위 count/min/max를 주기적으로 읽는다.
# 기존 설치에도 primary key 탐색만으로 이 쿼리가 전체 table scan이 되지 않게
# event timestamp index를 idempotent하게 보강한다.
AGGREGATE_EVENT_INDEX_MIGRATION_SQL = """
CREATE INDEX IF NOT EXISTS raw_object_by_first_stored_at
    ON raw_object (first_stored_at);
CREATE INDEX IF NOT EXISTS raw_archive_intent_by_created_at
    ON raw_archive_intent (created_at);
"""

# 기존 설치에는 intent publishing completion의 immutable ledger가 없다.
# 과거 row를 추정 backfill하지 않고, migration 이후의 새 completion만 기록한다.
RAW_COMPLETION_MIGRATION_SQL = """
CREATE TABLE IF NOT EXISTS raw_archive_completion (
    fingerprint  text NOT NULL,
    revision     integer NOT NULL CHECK (revision >= 1),
    recorded_at  timestamptz NOT NULL,
    PRIMARY KEY (fingerprint, revision),
    FOREIGN KEY (fingerprint, revision)
        REFERENCES source_snapshot (fingerprint, revision) ON DELETE RESTRICT
);

CREATE INDEX IF NOT EXISTS raw_archive_completion_by_recorded_at
    ON raw_archive_completion (recorded_at);
"""


class ArchiveStore:
    """PostgreSQL 메타데이터 저장소.

    관측은 `pg_advisory_xact_lock` 으로 파일 단위 직렬화한다. 개정번호를 읽고 +1 하는
    사이에 다른 프로세스가 끼어들면 같은 개정이 두 번 생기고, 그걸 사후에 고칠 방법이
    없기 때문이다.
    """

    def __init__(self, dsn: str, schema: str = "") -> None:
        self.dsn = dsn
        self.schema = schema

    def _connect(self):
        import psycopg

        conn = psycopg.connect(self.dsn)
        if self.schema:
            try:
                with conn.cursor() as cur:
                    cur.execute(
                        psycopg.sql.SQL("SET search_path TO {}").format(
                            psycopg.sql.Identifier(self.schema)
                        )
                    )
                conn.commit()
            except BaseException:
                conn.close()
                raise
        return conn

    def ensure_schema(self) -> None:
        import psycopg

        conn = self._connect()
        try:
            with conn.cursor() as cur:
                if self.schema:
                    cur.execute(
                        psycopg.sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(
                            psycopg.sql.Identifier(self.schema)
                        )
                    )
                    cur.execute(
                        psycopg.sql.SQL("SET search_path TO {}").format(
                            psycopg.sql.Identifier(self.schema)
                        )
                    )
                cur.execute(SCHEMA_SQL)
                cur.execute(PROVIDER_CONSTRAINT_MIGRATION_SQL)
                cur.execute(SNAPSHOT_RECORDED_AT_MIGRATION_SQL)
                cur.execute(AGGREGATE_EVENT_INDEX_MIGRATION_SQL)
                cur.execute(RAW_COMPLETION_MIGRATION_SQL)
            conn.commit()
        finally:
            conn.close()

    def observe_source(self, snapshot: SourceSnapshot) -> RecordResult:
        conn = self._connect()
        try:
            with conn.transaction():
                with conn.cursor() as cur:
                    return self._observe_source_cur(cur, snapshot)
        finally:
            conn.close()

    @staticmethod
    def _observe_source_cur(cur, snapshot: SourceSnapshot) -> RecordResult:
        """커서 안에서 raw_object/source_file/source_snapshot 를 기록한다.

        호출자가 트랜잭션 경계를 정한다. commit_intent 는 intent 갱신과
        같은 트랜잭션으로 묶기 위해 이 메서드를 쓴다.
        """
        ident = snapshot.identity
        digest = snapshot.content_sha256
        cur.execute(
            "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
            (ident.fingerprint,),
        )
        cur.execute(
            "INSERT INTO raw_object (content_sha256, size_bytes, media_type) "
            "VALUES (%s, %s, %s) "
            "ON CONFLICT (content_sha256) DO NOTHING RETURNING 1",
            (digest, snapshot.size_bytes, DEFAULT_MEDIA_TYPE),
        )
        object_created = cur.fetchone() is not None
        if not object_created:
            cur.execute(
                "SELECT size_bytes, media_type FROM raw_object "
                "WHERE content_sha256 = %s",
                (digest,),
            )
            size, media = cur.fetchone()
            if size != snapshot.size_bytes or media != DEFAULT_MEDIA_TYPE:
                raise RawArchiveError(
                    f"raw_object attribute mismatch for {digest}: "
                    f"stored=({size},{media!r}) "
                    f"new=({snapshot.size_bytes},{DEFAULT_MEDIA_TYPE!r})"
                )
        # unchanged 여도 last_seen_at 은 움직여야 한다("언제 마지막으로 봤나").
        cur.execute(
            "INSERT INTO source_file "
            "(fingerprint, provider, machine_id, source_path, session_hint) "
            "VALUES (%s, %s, %s, %s, %s) "
            "ON CONFLICT (fingerprint) DO UPDATE "
            "SET last_seen_at = now(), missing_since = NULL",
            (
                ident.fingerprint,
                ident.provider,
                ident.machine_id,
                ident.source_path,
                ident.session_hint,
            ),
        )
        cur.execute(
            "SELECT revision, content_sha256 FROM source_snapshot "
            "WHERE fingerprint = %s ORDER BY revision DESC LIMIT 1",
            (ident.fingerprint,),
        )
        row = cur.fetchone()
        if row and row[1] == digest:
            return RecordResult(object_created, False, row[0])
        revision = (row[0] if row else 0) + 1
        cur.execute(
            "INSERT INTO source_snapshot "
            "(fingerprint, revision, content_sha256, observed_at, modified_at, recorded_at) "
            "VALUES (%s, %s, %s, %s, %s, clock_timestamp())",
            (
                ident.fingerprint,
                revision,
                digest,
                snapshot.observed_at,
                snapshot.modified_at,
            ),
        )
        return RecordResult(object_created, True, revision)

    @staticmethod
    def _record_completion_cur(cur, snapshot: SourceSnapshot, result: RecordResult) -> None:
        """intent protocol로 완료된 새 revision만 immutable completion ledger에 남긴다."""
        if not result.snapshot_created or result.revision is None:
            return
        cur.execute(
            "INSERT INTO raw_archive_completion (fingerprint, revision, recorded_at) "
            "VALUES (%s, %s, clock_timestamp())",
            (snapshot.identity.fingerprint, result.revision),
        )

    _INTENT_COLUMNS = (
        "machine_id, provider, source_id, content_sha256, size_bytes, status, "
        "lease_expires_at, snapshot_created, revision, created_at, updated_at"
    )

    @staticmethod
    def _intent_from_row(row) -> IntentRecord:
        machine, provider, source_id, digest, size, status, lease, snap, rev, created, updated = row
        return IntentRecord(
            key=IntentKey(machine, provider, source_id, digest),
            size_bytes=size,
            status=status,
            lease_expires_at=lease,
            created_at=created,
            updated_at=updated,
            snapshot_created=snap,
            revision=rev,
        )

    def claim_intent(
        self,
        key: IntentKey,
        size_bytes: int,
        *,
        now: datetime.datetime,
        lease_seconds: int = DEFAULT_INTENT_LEASE_SECONDS,
    ) -> IntentClaim:
        """pending 행을 만들거나, 만료 lease 를 회수하거나, 남의 lease 를 알린다."""
        _require_timezone_aware(now, "now")
        if lease_seconds <= 0:
            raise RawArchiveError("lease_seconds must be > 0")
        lease_expires = now + datetime.timedelta(seconds=lease_seconds)
        where = "machine_id = %s AND provider = %s AND source_id = %s AND content_sha256 = %s"
        key_params = (key.machine_id, key.provider, key.source_id, key.content_sha256)
        conn = self._connect()
        try:
            with conn.transaction():
                with conn.cursor() as cur:
                    cur.execute(
                        "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
                        (key.lock_seed(),),
                    )
                    cur.execute(
                        f"SELECT {self._INTENT_COLUMNS} FROM raw_archive_intent WHERE {where}",
                        key_params,
                    )
                    row = cur.fetchone()
                    if row is None:
                        cur.execute(
                            "INSERT INTO raw_archive_intent "
                            "(machine_id, provider, source_id, content_sha256, size_bytes, "
                            "status, lease_expires_at, created_at, updated_at) "
                            "VALUES (%s, %s, %s, %s, %s, 'pending', %s, %s, %s) "
                            f"RETURNING {self._INTENT_COLUMNS}",
                            (*key_params, size_bytes, lease_expires, now, now),
                        )
                        return IntentClaim(
                            "claimed", self._intent_from_row(cur.fetchone()), created=True
                        )
                    record = self._intent_from_row(row)
                    if record.size_bytes != size_bytes:
                        raise RawArchiveError(
                            f"intent size mismatch for {key.content_sha256}: "
                            f"stored={record.size_bytes} new={size_bytes}"
                        )
                    if record.status == "committed":
                        return IntentClaim("committed", record)
                    if (
                        record.status == "pending"
                        and record.lease_expires_at is not None
                        and record.lease_expires_at > now
                    ):
                        retry = math.ceil((record.lease_expires_at - now).total_seconds())
                        return IntentClaim(
                            "in_progress", record, retry_after_seconds=retry
                        )
                    # pending + 만료 lease, 또는 failed: 재호출이 새 lease 를 잡는다.
                    cur.execute(
                        "UPDATE raw_archive_intent SET status = 'pending', "
                        "lease_expires_at = %s, snapshot_created = NULL, revision = NULL, "
                        f"updated_at = %s WHERE {where} RETURNING {self._INTENT_COLUMNS}",
                        (lease_expires, now, *key_params),
                    )
                    return IntentClaim(
                        "claimed", self._intent_from_row(cur.fetchone()), reclaimed=True
                    )
        finally:
            conn.close()

    def get_intent(self, key: IntentKey) -> IntentRecord | None:
        conn = self._connect()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    f"SELECT {self._INTENT_COLUMNS} FROM raw_archive_intent "
                    "WHERE machine_id = %s AND provider = %s AND source_id = %s "
                    "AND content_sha256 = %s",
                    (key.machine_id, key.provider, key.source_id, key.content_sha256),
                )
                row = cur.fetchone()
        finally:
            conn.close()
        return self._intent_from_row(row) if row else None

    def list_intents(
        self, *, status: str | None = None, limit: int = 1000
    ) -> list[IntentRecord]:
        conn = self._connect()
        try:
            with conn.cursor() as cur:
                if status is None:
                    cur.execute(
                        f"SELECT {self._INTENT_COLUMNS} FROM raw_archive_intent "
                        "ORDER BY created_at, machine_id, provider, source_id LIMIT %s",
                        (limit,),
                    )
                else:
                    cur.execute(
                        f"SELECT {self._INTENT_COLUMNS} FROM raw_archive_intent "
                        "WHERE status = %s ORDER BY created_at, machine_id, provider, "
                        "source_id LIMIT %s",
                        (status, limit),
                    )
                rows = cur.fetchall()
        finally:
            conn.close()
        return [self._intent_from_row(row) for row in rows]

    def commit_intent(self, key: IntentKey, snapshot: SourceSnapshot) -> RecordResult:
        """snapshot 기록과 intent committed 갱신을 한 트랜잭션으로 묶는다."""
        if snapshot.content_sha256 != key.content_sha256:
            raise RawArchiveError("snapshot content_sha256 does not match intent key")
        where = "machine_id = %s AND provider = %s AND source_id = %s AND content_sha256 = %s"
        key_params = (key.machine_id, key.provider, key.source_id, key.content_sha256)
        conn = self._connect()
        try:
            with conn.transaction():
                with conn.cursor() as cur:
                    cur.execute(
                        "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
                        (key.lock_seed(),),
                    )
                    cur.execute(
                        f"SELECT status FROM raw_archive_intent WHERE {where}",
                        key_params,
                    )
                    row = cur.fetchone()
                    if row is None:
                        raise RawArchiveError(f"intent not found: {key.content_sha256}")
                    if row[0] != "pending":
                        raise RawArchiveError(
                            f"intent not pending: status={row[0]} sha256={key.content_sha256}"
                        )
                    result = self._observe_source_cur(cur, snapshot)
                    self._record_completion_cur(cur, snapshot, result)
                    cur.execute(
                        "UPDATE raw_archive_intent SET status = 'committed', "
                        "snapshot_created = %s, revision = %s, lease_expires_at = NULL, "
                        f"updated_at = now() WHERE {where} AND status = 'pending'",
                        (result.snapshot_created, result.revision, *key_params),
                    )
                    if cur.rowcount != 1:
                        raise RawArchiveError(
                            f"intent commit lost race: sha256={key.content_sha256}"
                        )
                    return result
        finally:
            conn.close()

    def upsert_client_freshness(
        self,
        *,
        machine_id: str,
        schema_version: str,
        status: str,
        input_state: str,
        checked_at: datetime.datetime,
        report_sha256: str,
        report_json: str,
        statement_timeout_ms: int = 5000,
    ) -> str:
        """machine당 최신 client freshness report 1건을 upsert한다 (additive latest-only).

        first insert는 ``first_received_at``/``received_at``을 같은 server clock으로,
        subsequent update는 ``first_received_at``을 보존하고 ``received_at``만 갱신한다.
        client가 보낸 시각은 ``checked_at`` 진단 필드에만 들어가고 수신 시각에는 쓰지
        않는다. 반환값은 ``inserted`` 또는 ``updated``. ``report_json``은 server-side
        schema 검증을 통과한 JSON 문자열이며 원문 bytes의 sha256과 함께 저장한다.
        """
        _require_timezone_aware(checked_at, "checked_at")
        if not machine_id:
            raise RawArchiveError("machine_id must be non-empty")
        timeout_ms = int(statement_timeout_ms)
        if timeout_ms <= 0:
            raise RawArchiveError("statement_timeout_ms must be > 0")
        conn = self._connect()
        try:
            with conn.transaction():
                with conn.cursor() as cur:
                    # int-cast한 리터럴만 넣는다 — SET은 bind parameter를 받지 못한다.
                    cur.execute(f"SET LOCAL statement_timeout = {timeout_ms}")
                    cur.execute(
                        "SELECT 1 FROM raw_archive_client_freshness_latest "
                        "WHERE machine_id = %s",
                        (machine_id,),
                    )
                    exists = cur.fetchone() is not None
                    if exists:
                        cur.execute(
                            "UPDATE raw_archive_client_freshness_latest SET "
                            "schema_version = %s, status = %s, input_state = %s, "
                            "checked_at = %s, received_at = now(), "
                            "report_sha256 = %s, report = %s::jsonb "
                            "WHERE machine_id = %s",
                            (
                                schema_version,
                                status,
                                input_state,
                                checked_at,
                                report_sha256,
                                report_json,
                                machine_id,
                            ),
                        )
                        return "updated"
                    cur.execute(
                        "INSERT INTO raw_archive_client_freshness_latest "
                        "(machine_id, schema_version, status, input_state, checked_at, "
                        "first_received_at, received_at, report_sha256, report) "
                        "VALUES (%s, %s, %s, %s, %s, now(), now(), %s, %s::jsonb)",
                        (
                            machine_id,
                            schema_version,
                            status,
                            input_state,
                            checked_at,
                            report_sha256,
                            report_json,
                        ),
                    )
                    return "inserted"
        finally:
            conn.close()

    def refresh_committed_snapshot(
        self, key: IntentKey, snapshot: SourceSnapshot
    ) -> RecordResult:
        """이미 committed 된 intent의 재전송을 최신 snapshot과 대조한다.

        최신 snapshot이 같은 내용이면 ``snapshot_created=False`` 로 둔다.
        A→B→A처럼 최신이 다른 내용이면 ``_observe_source_cur`` 규칙대로
        새 revision을 만들고(A가 rev3), intent 행의 revision/
        snapshot_created도 마지막 결과로 갱신한다. 같은 트랜잭션에서
        intent 잠금 → fingerprint 잠금 순서로 묶어 ``commit_intent`` 와
        잠금 순서가 어긋나지 않는다.
        """
        if snapshot.content_sha256 != key.content_sha256:
            raise RawArchiveError("snapshot content_sha256 does not match intent key")
        where = "machine_id = %s AND provider = %s AND source_id = %s AND content_sha256 = %s"
        key_params = (key.machine_id, key.provider, key.source_id, key.content_sha256)
        conn = self._connect()
        try:
            with conn.transaction():
                with conn.cursor() as cur:
                    cur.execute(
                        "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
                        (key.lock_seed(),),
                    )
                    cur.execute(
                        f"SELECT status FROM raw_archive_intent WHERE {where}",
                        key_params,
                    )
                    row = cur.fetchone()
                    if row is None:
                        raise RawArchiveError(f"intent not found: {key.content_sha256}")
                    if row[0] != "committed":
                        raise RawArchiveError(
                            f"intent not committed: status={row[0]} sha256={key.content_sha256}"
                        )
                    result = self._observe_source_cur(cur, snapshot)
                    self._record_completion_cur(cur, snapshot, result)
                    cur.execute(
                        "UPDATE raw_archive_intent SET "
                        "snapshot_created = %s, revision = %s, lease_expires_at = NULL, "
                        f"updated_at = now() WHERE {where} AND status = 'committed'",
                        (result.snapshot_created, result.revision, *key_params),
                    )
                    if cur.rowcount != 1:
                        raise RawArchiveError(
                            f"intent refresh lost race: sha256={key.content_sha256}"
                        )
                    return result
        finally:
            conn.close()

    def mark_intent_failed(self, key: IntentKey, *, now: datetime.datetime) -> bool:
        conn = self._connect()
        try:
            with conn.transaction():
                with conn.cursor() as cur:
                    cur.execute(
                        "UPDATE raw_archive_intent SET status = 'failed', "
                        "lease_expires_at = NULL, updated_at = %s "
                        "WHERE machine_id = %s AND provider = %s AND source_id = %s "
                        "AND content_sha256 = %s AND status = 'pending'",
                        (
                            now,
                            key.machine_id,
                            key.provider,
                            key.source_id,
                            key.content_sha256,
                        ),
                    )
                    return cur.rowcount == 1
        finally:
            conn.close()

    def has_object_record(self, content_sha256: str) -> bool:
        """raw_object 행이나 committed intent 가 있으면 고아가 아니다."""
        object_key(content_sha256)
        conn = self._connect()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT EXISTS(SELECT 1 FROM raw_object WHERE content_sha256 = %s) "
                    "OR EXISTS(SELECT 1 FROM raw_archive_intent "
                    "WHERE content_sha256 = %s AND status = 'committed')",
                    (content_sha256, content_sha256),
                )
                return bool(cur.fetchone()[0])
        finally:
            conn.close()

    def mark_missing(
        self,
        *,
        machine_id: str,
        providers: Sequence[str],
        seen: set[str],
        at: datetime.datetime,
    ) -> int:
        """이번 스캔에서 보이지 않은 파일에 소실 시각을 남긴다.

        전체 목록을 훑은 경우에만 호출해야 한다. 일부 제공자만 스캔하고 호출하면
        나머지 제공자의 파일이 잘못 소실로 표시된다. 다시 보이면 `observe_source`
        가 `missing_since` 를 지운다.

        이번 스캔에서 열거됐지만 관측되지 않은(seen) 파일의 소실 표시는 해제한다.
        스캔 시작(`at`) 뒤에 다른 실행이 다시 관측한 파일은 소실로 표시하지 않는다.
        """
        if not providers:
            return 0
        conn = self._connect()
        try:
            with conn.transaction():
                with conn.cursor() as cur:
                    if seen:
                        cur.execute(
                            "UPDATE source_file SET missing_since = NULL "
                            "WHERE machine_id = %s AND provider = ANY(%s) "
                            "AND fingerprint = ANY(%s) AND missing_since IS NOT NULL",
                            (machine_id, list(providers), sorted(seen)),
                        )
                    cur.execute(
                        "UPDATE source_file SET missing_since = %s "
                        "WHERE machine_id = %s AND provider = ANY(%s) "
                        "AND missing_since IS NULL AND NOT (fingerprint = ANY(%s)) "
                        "AND last_seen_at <= %s",
                        (at, machine_id, list(providers), sorted(seen), at),
                    )
                    return cur.rowcount
        finally:
            conn.close()

    def snapshot(self, fingerprint: str, revision: int) -> SourceSnapshot | None:
        conn = self._connect()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT content_sha256, observed_at, modified_at, "
                    "(SELECT size_bytes FROM raw_object r WHERE r.content_sha256 = s.content_sha256), "
                    "provider, machine_id, source_path, session_hint "
                    "FROM source_snapshot s JOIN source_file f USING (fingerprint) "
                    "WHERE fingerprint = %s AND revision = %s",
                    (fingerprint, revision),
                )
                row = cur.fetchone()
        finally:
            conn.close()
        if row is None:
            return None
        content, observed_at, modified_at, size, provider, machine, path, hint = row
        return SourceSnapshot(
            identity=SourceIdentity(provider, machine, path, hint),
            content_sha256=content,
            size_bytes=size,
            observed_at=observed_at,
            revision=revision,
            modified_at=modified_at,
        )


# --------------------------------------------------------------- intent ingest


def _intent_snapshot(
    key: IntentKey,
    size_bytes: int,
    at: datetime.datetime,
    snapshot: SourceSnapshot | None = None,
) -> SourceSnapshot:
    """intent 신원과 일치하는 기본 snapshot. 명시 snapshot이 있으면 그대로 쓴다.

    기본값은 ``source_path=key.source_id`` 로 고정한다 — ingest·복구
    (reconcile)·재전송 새로고침이 같은 fingerprint를 쓰게 하는 유일한
    규칙이다. 실제 경로는 ingress 계약에 없으므로 이 대용이 신원이다.
    """
    if snapshot is not None:
        return snapshot
    return SourceSnapshot(
        identity=SourceIdentity(
            provider=key.provider,
            machine_id=key.machine_id,
            source_path=key.source_id,
        ),
        content_sha256=key.content_sha256,
        size_bytes=size_bytes,
        observed_at=at,
        revision=1,
    )


def _validate_ingest_snapshot(
    key: IntentKey, size_bytes: int, snapshot: SourceSnapshot | None
) -> None:
    if snapshot is None:
        return
    if snapshot.content_sha256 != key.content_sha256 or snapshot.size_bytes != size_bytes:
        raise RawArchiveError("snapshot does not match intent key/data")
    if (
        snapshot.identity.provider != key.provider
        or snapshot.identity.machine_id != key.machine_id
    ):
        raise RawArchiveError("snapshot identity does not match intent key")


def _committed_replay(store, key: IntentKey, snapshot: SourceSnapshot) -> IngestResult:
    """committed intent 재전송: 최신 snapshot과 대조해 A→B→A를 보존한다."""
    result = store.refresh_committed_snapshot(key, snapshot)
    return IngestResult(
        status_code=201 if result.snapshot_created else 200,
        snapshot_created=result.snapshot_created,
        object_created=result.object_created,
        revision=result.revision,
        intent_status="committed",
    )


def _snapshot_for_intent(record: IntentRecord) -> SourceSnapshot:
    """intent 만으로 복구 snapshot 을 만든다(`_intent_snapshot` 기본 규칙)."""
    return _intent_snapshot(record.key, record.size_bytes, record.created_at)


def ingest_raw_archive(
    *,
    key: IntentKey,
    data: bytes,
    objects,
    store,
    snapshot: SourceSnapshot | None = None,
    now: datetime.datetime | None = None,
    observed_at: datetime.datetime | None = None,
    lease_seconds: int = DEFAULT_INTENT_LEASE_SECONDS,
) -> IngestResult:
    """intent(pending) → S3 put-if-absent → committed 순서를 실행한다.

    - 이미 committed 인 같은 키: 쓰지 않고 200, snapshot_created=False.
    - 살아 있는 lease: IntentInProgress(호출자 409 + Retry-After).
    - 만료 lease 회수 시 객체가 이미 있으면 PUT 을 건너뛰고 PG 만 기록한다.
      S3 성공 후 PG 실패로 pending 이 남았을 때의 재시도가 이 경로다.
    - snapshot 을 주지 않으면 intent 로부터 복구용 snapshot 을 만든다
      (경로는 source_id 대용, `_snapshot_for_intent` 참고).
    """
    clock = now or datetime.datetime.now(datetime.timezone.utc)
    _require_timezone_aware(clock, "now")
    if observed_at is not None:
        _require_timezone_aware(observed_at, "observed_at")
    if sha256_hex(data) != key.content_sha256:
        raise RawArchiveError(
            f"content_sha256 mismatch: key={key.content_sha256} actual={sha256_hex(data)}"
        )
    _validate_ingest_snapshot(key, len(data), snapshot)
    # lease 시계(clock)와 snapshot 관측 시각을 분리한다: 관측 시각으로 lease를
    # 만들면 같은 헤더 재전송이 영원히 409가 된다.
    to_record = _intent_snapshot(key, len(data), observed_at or clock, snapshot)
    claim = store.claim_intent(key, len(data), now=clock, lease_seconds=lease_seconds)
    if claim.outcome == "committed":
        return _committed_replay(store, key, to_record)
    if claim.outcome == "in_progress":
        raise IntentInProgress(key, claim.retry_after_seconds)
    if claim.record.size_bytes != len(data):
        raise RawArchiveError("intent size mismatch")
    object_created = False
    if claim.reclaimed and objects.exists(key.object_key):
        # 재시도: 객체는 이미 있다. 다시 쓰지 않고 PG committed 만 기록한다.
        pass
    else:
        object_created = objects.put_if_absent(
            key.object_key, data, media_type=DEFAULT_MEDIA_TYPE
        )
    result = store.commit_intent(key, to_record)
    return IngestResult(
        status_code=201,
        snapshot_created=result.snapshot_created,
        object_created=object_created,
        revision=result.revision,
        intent_status="committed",
    )


def ingest_raw_archive_file(
    *,
    key: IntentKey,
    path: Path,
    size_bytes: int,
    objects,
    store,
    snapshot: SourceSnapshot | None = None,
    now: datetime.datetime | None = None,
    observed_at: datetime.datetime | None = None,
    lease_seconds: int = DEFAULT_INTENT_LEASE_SECONDS,
) -> IngestResult:
    """``ingest_raw_archive`` 의 파일형 버전. 본문을 메모리에 올리지 않는다.

    호출자는 ``path`` 의 크기·해시를 ``key`` 와 이미 대조한 뒤 넘긴다
    (HTTP 수신 경로는 임시 파일을 흘려쓰며 검증한다). 순서는 동일하다:
    claim → (회수+객체 존재 시 PUT 생략) stream PUT → commit. S3 성공 후
    PG 실패로 pending이 남으면 lease 만료 뒤 재시도가 PG만 기록하고,
    reconcile도 같은 pending을 복구한다.
    """
    clock = now or datetime.datetime.now(datetime.timezone.utc)
    _require_timezone_aware(clock, "now")
    if observed_at is not None:
        _require_timezone_aware(observed_at, "observed_at")
    if size_bytes < 0:
        raise RawArchiveError("size_bytes must be >= 0")
    _validate_ingest_snapshot(key, size_bytes, snapshot)
    to_record = _intent_snapshot(key, size_bytes, observed_at or clock, snapshot)
    claim = store.claim_intent(key, size_bytes, now=clock, lease_seconds=lease_seconds)
    if claim.outcome == "committed":
        return _committed_replay(store, key, to_record)
    if claim.outcome == "in_progress":
        raise IntentInProgress(key, claim.retry_after_seconds)
    if claim.record.size_bytes != size_bytes:
        raise RawArchiveError("intent size mismatch")
    object_created = False
    if claim.reclaimed and objects.exists(key.object_key):
        pass
    else:
        object_created = objects.put_if_absent_stream(
            key.object_key,
            lambda: Path(path).open("rb"),
            size_bytes=size_bytes,
            payload_sha256=key.content_sha256,
            media_type=DEFAULT_MEDIA_TYPE,
        )
    result = store.commit_intent(key, to_record)
    return IngestResult(
        status_code=201,
        snapshot_created=result.snapshot_created,
        object_created=object_created,
        revision=result.revision,
        intent_status="committed",
    )


@dataclass
class ReconcileOutcome:
    apply: bool = False
    pending_seen: int = 0
    recovered_committed: int = 0
    would_commit: int = 0
    marked_failed: int = 0
    would_fail: int = 0
    in_progress_skipped: int = 0
    pending_recent: int = 0
    orphans_seen: int = 0
    orphans_deleted: int = 0
    orphans_would_delete: int = 0
    orphans_retained: int = 0
    errors: list[tuple[str, str]] = field(default_factory=list)

    @property
    def failed(self) -> int:
        return len(self.errors)


def reconcile(
    *,
    objects,
    store,
    now: datetime.datetime | None = None,
    apply: bool = False,
    stale_after_seconds: int = 3600,
    orphans: bool = False,
    orphan_retention_days: int = 30,
    limit: int = 1000,
) -> ReconcileOutcome:
    """오래된 pending intent 를 복구/정리하고, 원하면 고아 객체를 센다.

    기본값은 dry-run 이다. apply=False 면 어떤 상태도 바꾸지 않는다
    (S3 조회와 PG 조회만 한다).

    - pending + 살아 있는 lease: 건너뛴다.
    - pending + lease 만료 + S3 객체 존재: committed 로 복구한다.
    - pending + lease 만료 + 객체 없음 + stale_after 경과: failed 로 정리한다.
    - orphans=True 면 committed 기록이 없는 객체 중 retention 을 넘긴 것만
      GC 후보로 센다(apply 일 때만 삭제).
    """
    clock = now or datetime.datetime.now(datetime.timezone.utc)
    _require_timezone_aware(clock, "now")
    outcome = ReconcileOutcome(apply=apply)
    pending_hashes: set[str] = set()
    for record in store.list_intents(status="pending", limit=limit):
        outcome.pending_seen += 1
        label = record.key.content_sha256
        try:
            if (
                record.lease_expires_at is not None
                and record.lease_expires_at > clock
            ):
                outcome.in_progress_skipped += 1
                continue
            if objects.exists(record.key.object_key):
                pending_hashes.add(record.key.content_sha256)
                if apply:
                    store.commit_intent(record.key, _snapshot_for_intent(record))
                    outcome.recovered_committed += 1
                else:
                    outcome.would_commit += 1
            elif record.created_at <= clock - datetime.timedelta(seconds=stale_after_seconds):
                if apply:
                    store.mark_intent_failed(record.key, now=clock)
                    outcome.marked_failed += 1
                else:
                    outcome.would_fail += 1
            else:
                outcome.pending_recent += 1
        except RawArchiveError as exc:
            outcome.errors.append((label, str(exc)))
    if orphans:
        cutoff = clock - datetime.timedelta(days=orphan_retention_days)
        for stored in objects.list_objects():
            digest = stored.key.rsplit("/", 1)[-1]
            try:
                object_key(digest)
            except RawArchiveError:
                continue
            outcome.orphans_seen += 1
            try:
                if digest in pending_hashes or store.has_object_record(digest):
                    outcome.orphans_retained += 1
                    continue
                if stored.last_modified is not None and stored.last_modified > cutoff:
                    outcome.orphans_retained += 1
                    continue
                if apply:
                    objects.delete(stored.key)
                    outcome.orphans_deleted += 1
                else:
                    outcome.orphans_would_delete += 1
            except RawArchiveError as exc:
                outcome.errors.append((digest, str(exc)))
    return outcome

# ---------------------------------------------------------------------- collect


@dataclass
class CollectOutcome:
    observed: int = 0
    objects_created: int = 0
    snapshots_created: int = 0
    bytes_read: int = 0
    marked_missing: int = 0
    errors: list[tuple[str, str]] = field(default_factory=list)

    @property
    def failed(self) -> int:
        return len(self.errors)


def _sanitize_error_text(text: str, home: Path) -> str:
    """오류 문구에 남은 비공개 절대경로를 출력용으로 비식별화한다."""
    scrubbed = text.replace(str(home), "<home>")
    return re.sub(r"'(/(?:[^'])*)'", "'<path>'", scrubbed)


def discover_source_files(
    *,
    home: Path,
    providers: Iterable[str] | None = None,
    limit: int | None = None,
    hermes_manifest=None,
) -> Iterator[tuple[str, Path]]:
    """제공자별 원문 파일을 돌려준다.

    경로 규칙은 `couchdb_source.migration_cli` 가 이미 알고 있으므로 다시 정의하지 않는다.
    """
    from .couchdb_source.migration_cli import default_source_roots, enumerate_provider_files

    roots = default_source_roots()
    base = Path.home()
    if Path(home) != base:
        # 배치 규칙은 default_source_roots 한 곳에만 둔다. 다른 홈을 주면 그 접두사만
        # 갈아끼운다(테스트·이관 검증용).
        roots = {
            provider: (home / root.relative_to(base)) if root.is_relative_to(base) else root
            for provider, root in roots.items()
        }
    if limit is not None and limit <= 0:
        return
    # 기본값은 providers가 None일 때만. 빈 선택은 빈 결과여야 한다.
    selected = list(providers) if providers is not None else sorted(roots)
    emitted = 0
    for provider in selected:
        root = roots.get(provider)
        if root is None:
            raise RawArchiveError(f"no source root for provider: {provider!r}")
        if not Path(root).is_absolute():
            root = home / root
        if provider == "hermes" and hermes_manifest is None:
            # manifest 없는 hermes는 enumerate가 조용히 0건을 반환한다(fail-closed이나 무음).
            raise RawArchiveError(
                "hermes provider requires an admission manifest "
                "(pass --hermes-admission-manifest)"
            )
        for path in enumerate_provider_files(
            provider, Path(root), hermes_manifest=hermes_manifest
        ):
            if not path.is_absolute():
                path = home / path
            yield provider, path
            emitted += 1
            if limit is not None and emitted >= limit:
                return


def _hash_source_file(
    path: Path, max_bytes: int, chunk_bytes: int = STREAM_CHUNK_BYTES
) -> tuple[str, int, os.stat_result]:
    """청크 단위로 읽으며 (내용 해시, 크기, 읽기 전 stat) 을 돌려준다.

    상한을 넘는 바이트가 읽히면 즉시 중단한다 — 파일이 읽는 동안 커져도
    상한 초과분은 보관소에 닿지 않는다. 읽은 뒤 stat 이 바뀌었으면 신원·시각이
    어긋난 기록을 남기지 않도록 거부한다.
    """
    try:
        stat = path.stat()
    except OSError as exc:
        raise CollectorError(f"stat failed: {exc}") from exc
    if stat.st_size > max_bytes:
        raise CollectorError(f"file too large: {stat.st_size} > {max_bytes}")
    hasher = hashlib.sha256()
    total = 0
    try:
        stream = path.open("rb")
    except OSError as exc:
        if exc.errno == errno.ENOENT:
            raise CollectorError("file disappeared during collection") from exc
        raise CollectorError(f"read failed: {exc}") from exc
    with stream:
        try:
            while True:
                chunk = stream.read(chunk_bytes)
                if not chunk:
                    break
                total += len(chunk)
                if total > max_bytes:
                    raise CollectorError(f"file too large: {total} > {max_bytes}")
                hasher.update(chunk)
        except CollectorError:
            raise
        except OSError as exc:
            if exc.errno == errno.ENOENT:
                raise CollectorError("file disappeared during collection") from exc
            raise CollectorError(f"read failed: {exc}") from exc
    try:
        after = path.stat()
    except OSError as exc:
        if exc.errno == errno.ENOENT:
            raise CollectorError("file disappeared during collection") from exc
        raise CollectorError(f"stat failed: {exc}") from exc
    if (after.st_size, after.st_mtime_ns, after.st_ino) != (
        stat.st_size,
        stat.st_mtime_ns,
        stat.st_ino,
    ):
        raise CollectorError("file changed during collection")
    return hasher.hexdigest(), total, stat


def collect(
    *,
    files: Iterable[tuple[str, Path]],
    objects: S3ObjectStore,
    store: ArchiveStore,
    machine_id: str,
    home: Path,
    now: datetime.datetime | None = None,
    max_file_bytes: int = DEFAULT_MAX_FILE_BYTES,
    strict: bool = False,
    providers: Sequence[str] | None = None,
) -> CollectOutcome:
    """파일을 원문 보관소에 넣는다. 원본은 읽기만 한다.

    ``providers`` 를 주면 전체 스캔으로 보고, 이번에 보이지 않은 파일에 소실 시각을
    남긴다. 일부만 훑는 호출에서는 넘기지 마라 — 나머지가 잘못 소실로 표시된다.
    """
    clock = now or datetime.datetime.now(datetime.timezone.utc)
    if clock.tzinfo is None or clock.utcoffset() is None:
        raise CollectorError("now must be timezone-aware")

    outcome = CollectOutcome()
    seen: set[str] = set()
    for provider, path in files:
        outcome.observed += 1
        try:
            relative = str(path.relative_to(home))
        except ValueError:
            relative = Path(path).name
        # 열거에서 보였다는 사실만으로 존재로 친다. 읽기 실패는 일시적일 수 있으므로
        # 그것 때문에 소실로 몰지 않는다. 지문이 거부되면 파일 단위 오류로 남긴다.
        try:
            fingerprint = source_fingerprint(provider, machine_id, relative)
        except RawArchiveError as exc:
            outcome.errors.append((relative, str(exc)))
            if strict:
                raise
            continue
        seen.add(fingerprint)
        try:
            digest, size_bytes, stat = _hash_source_file(path, max_file_bytes)
        except CollectorError as exc:
            outcome.errors.append((relative, _sanitize_error_text(str(exc), home)))
            if strict:
                raise
            continue

        outcome.bytes_read += size_bytes
        obj = RawObject(digest, size_bytes)
        try:
            # 두 번째 패스는 파일형 stream 으로 직접 PUT 한다. 전송분 해시·크기는
            # put_if_absent_stream 이 선언값과 다시 맞춰 검증한다.
            if objects.put_if_absent_stream(
                obj.key,
                lambda: path.open("rb"),
                size_bytes=size_bytes,
                payload_sha256=digest,
                media_type=obj.media_type,
            ):
                outcome.objects_created += 1
            snapshot = SourceSnapshot(
                identity=SourceIdentity(provider, machine_id, relative, path.stem),
                content_sha256=digest,
                size_bytes=size_bytes,
                observed_at=clock,
                revision=1,
                modified_at=datetime.datetime.fromtimestamp(
                    stat.st_mtime, tz=datetime.timezone.utc
                ),
            )
            if store.observe_source(snapshot).snapshot_created:
                outcome.snapshots_created += 1
        except Exception as exc:
            # 메타데이터 저장소(psycopg 등)는 RawArchiveError 밖 예외를 던질 수 있다.
            # strict=False에서는 파일 단위 오류로 기록하고 다음 파일을 계속한다.
            outcome.errors.append(
                (relative, _sanitize_error_text(str(exc), home))
            )
            if strict:
                raise

    if providers:
        outcome.marked_missing = store.mark_missing(
            machine_id=machine_id, providers=list(providers), seen=seen, at=clock
        )
    return outcome


def main(argv: list[str] | None = None) -> int:
    """`neuron-knowledge raw-archive-collect` 진입점.

    비밀은 인자로 받지 않고 환경변수에서만 읽는다(셸 기록·프로세스 목록에 남지 않게).
    """
    import argparse
    import os

    env = os.environ
    parser = argparse.ArgumentParser(prog="neuron-knowledge raw-archive-collect")
    parser.add_argument("--provider", action="append", required=True,
                        help="수집할 제공자. 여러 번 줄 수 있다")
    parser.add_argument("--machine-id", required=True, help="이 기계의 안정된 식별자")
    parser.add_argument("--home", default=str(Path.home()))
    parser.add_argument("--limit", type=int, default=None)
    parser.add_argument(
        "--hermes-admission-manifest",
        default=env.get("RAW_ARCHIVE_HERMES_ADMISSION_MANIFEST", ""),
        help="hermes 제공자 수집에 필수인 admission manifest 경로",
    )
    parser.add_argument("--dry-run", action="store_true", help="파일 목록만 세고 아무것도 쓰지 않는다")
    parser.add_argument("--strict", action="store_true", help="첫 오류에서 멈춘다")
    parser.add_argument(
        "--max-file-bytes",
        type=int,
        default=env.get("RAW_ARCHIVE_MAX_FILE_BYTES", str(DEFAULT_MAX_FILE_BYTES)),
        help="파일당 최대 바이트",
    )
    parser.add_argument(
        "--s3-timeout",
        type=float,
        default=env.get("RAW_ARCHIVE_S3_TIMEOUT", "120.0"),
        help="S3 요청 timeout(초)",
    )
    parser.add_argument("--endpoint", default=env.get("RAW_ARCHIVE_S3_ENDPOINT", ""))
    parser.add_argument("--bucket", default=env.get("RAW_ARCHIVE_S3_BUCKET", ""))
    parser.add_argument("--dsn", default=env.get("RAW_ARCHIVE_PG_DSN", ""))
    parser.add_argument(
        "--schema",
        default=env.get("RAW_ARCHIVE_PG_SCHEMA", "raw_archive"),
        help="메타데이터 스키마. 없으면 만든다",
    )
    args = parser.parse_args(argv)

    if args.max_file_bytes <= 0:
        print("--max-file-bytes must be positive", file=sys.stderr)
        return 2
    if args.s3_timeout <= 0 or not math.isfinite(args.s3_timeout):
        print("--s3-timeout must be positive", file=sys.stderr)
        return 2

    if "hermes" in args.provider and not args.hermes_admission_manifest:
        print(
            "hermes provider requires --hermes-admission-manifest",
            file=sys.stderr,
        )
        return 2
    hermes_manifest = None
    if args.hermes_admission_manifest:
        from .couchdb_source.hermes_admission import load_hermes_admission_manifest

        try:
            hermes_manifest = load_hermes_admission_manifest(
                args.hermes_admission_manifest
            )
        except ValueError:
            print("hermes admission manifest invalid", file=sys.stderr)
            return 2

    home = Path(args.home)
    files = list(
        discover_source_files(
            home=home,
            providers=args.provider,
            limit=args.limit,
            hermes_manifest=hermes_manifest,
        )
    )

    if args.dry_run:
        # 경로가 로그에 남지 않도록 제공자별 개수만 출력한다.
        counts: dict[str, int] = {}
        for provider, _path in files:
            counts[provider] = counts.get(provider, 0) + 1
        print(f"would collect files={len(files)}")
        for provider in sorted(counts):
            print(f"  {provider}\t{counts[provider]}")
        return 0

    required = {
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
    outcome = collect(
        files=files,
        objects=objects,
        store=store,
        machine_id=args.machine_id,
        home=home,
        max_file_bytes=args.max_file_bytes,
        strict=args.strict,
        # --limit 은 부분 스캔이다. 이때 소실 표시를 켜면 안 본 파일이 전부
        # 소실로 몰린다(2026-12-03 에 --limit 1 로 7건이 잘못 표시됐다).
        providers=None if args.limit is not None else args.provider,
    )
    print(
        f"observed={outcome.observed} objects={outcome.objects_created} "
        f"snapshots={outcome.snapshots_created} missing={outcome.marked_missing} "
        f"bytes={outcome.bytes_read} errors={outcome.failed}"
    )
    for path, reason in outcome.errors:
        label = Path(path).name if Path(path).is_absolute() else path
        print(f"  ERROR {label}: {_sanitize_error_text(reason, home)}")
    return 1 if outcome.failed else 0


def reconcile_main(argv: list[str] | None = None) -> int:
    """`neuron-knowledge raw-archive-reconcile` 진입점.

    기본은 dry-run 이다. 상태를 바꾸려면 --apply 가 있어야 하고, 고아 객체
    GC 는 --orphans 를 더해야 한다(역시 --apply 전에는 지우지 않는다).
    """
    import argparse
    import os
    import sys

    env = os.environ
    parser = argparse.ArgumentParser(prog="neuron-knowledge raw-archive-reconcile")
    parser.add_argument("--apply", action="store_true", help="상태를 실제로 바꾼다(기본 dry-run)")
    parser.add_argument("--orphans", action="store_true", help="고아 객체 GC 후보를 센다")
    parser.add_argument("--retention-days", type=int, default=30,
                        help="고아 객체로 지울 수 있는 최소 나이(일)")
    parser.add_argument("--stale-after-seconds", type=int, default=3600,
                        help="객체 없는 pending 을 failed 로 정리하는 기준 나이(초)")
    parser.add_argument("--limit", type=int, default=1000)
    parser.add_argument("--endpoint", default=env.get("RAW_ARCHIVE_S3_ENDPOINT", ""))
    parser.add_argument("--bucket", default=env.get("RAW_ARCHIVE_S3_BUCKET", ""))
    parser.add_argument("--dsn", default=env.get("RAW_ARCHIVE_PG_DSN", ""))
    parser.add_argument(
        "--schema",
        default=env.get("RAW_ARCHIVE_PG_SCHEMA", "raw_archive"),
        help="메타데이터 스키마. 없으면 만든다",
    )
    args = parser.parse_args(argv)

    required = {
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
    )
    store = ArchiveStore(args.dsn, schema=args.schema)
    store.ensure_schema()
    outcome = reconcile(
        objects=objects,
        store=store,
        apply=args.apply,
        stale_after_seconds=args.stale_after_seconds,
        orphans=args.orphans,
        orphan_retention_days=args.retention_days,
        limit=args.limit,
    )
    mode = "apply" if outcome.apply else "dry-run"
    print(
        f"mode={mode} pending={outcome.pending_seen} "
        f"recovered={outcome.recovered_committed} would_commit={outcome.would_commit} "
        f"failed={outcome.marked_failed} would_fail={outcome.would_fail} "
        f"in_progress={outcome.in_progress_skipped} recent={outcome.pending_recent} "
        f"orphans={outcome.orphans_seen} deleted={outcome.orphans_deleted} "
        f"would_delete={outcome.orphans_would_delete} retained={outcome.orphans_retained} "
        f"errors={outcome.failed}"
    )
    for label, reason in outcome.errors:
        print(f"  ERROR {label}: {reason}", file=sys.stderr)
    return 1 if outcome.failed else 0
