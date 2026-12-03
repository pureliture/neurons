"""원문 바이트를 담는 객체 저장소 seam 과 구현체.

두 가지 구현만 둔다.

* :class:`InMemoryObjectStore` — 테스트용. 네트워크 없이 계약을 검증한다.
* :class:`S3ObjectStore` — S3 프로토콜(SeaweedFS, MinIO 등)용. 표준 라이브러리만 쓴다.

표준 라이브러리만 쓰는 이유는 이 저장소의 다른 모듈과 같다. 운영 노드에는 boto3 가 없고,
pip 설치 없이 도는 경로를 유지해야 한다. 서명은 SigV4 이고, 키가 내용에서 결정되므로
같은 객체를 다시 올리는 것은 언제나 같은 결과다(멱등).
"""

from __future__ import annotations

import datetime
import hashlib
import hmac
import http.client
import urllib.parse
from collections.abc import Iterator
from dataclasses import dataclass, field
from typing import Protocol, runtime_checkable

from .models import RawArchiveError

_ALGORITHM = "AWS4-HMAC-SHA256"
_SERVICE = "s3"
_EMPTY_SHA256 = hashlib.sha256(b"").hexdigest()


class ObjectStoreError(RawArchiveError):
    """객체 저장소 통신 실패."""


@runtime_checkable
class ObjectStore(Protocol):
    def put_if_absent(self, key: str, data: bytes, *, media_type: str = "") -> bool:
        """객체를 쓴다. 이미 같은 키가 있으면 아무것도 하지 않고 False."""
        ...

    def get(self, key: str) -> bytes: ...

    def exists(self, key: str) -> bool: ...


@dataclass
class InMemoryObjectStore:
    """테스트용. 바이트를 그대로 들고 있는다."""

    objects: dict[str, bytes] = field(default_factory=dict)
    put_calls: int = 0

    def put_if_absent(self, key: str, data: bytes, *, media_type: str = "") -> bool:
        self.put_calls += 1
        if key in self.objects:
            if self.objects[key] != data:
                raise ObjectStoreError(
                    f"content-addressed key collision on {key}: stored bytes differ"
                )
            return False
        self.objects[key] = data
        return True

    def get(self, key: str) -> bytes:
        try:
            return self.objects[key]
        except KeyError as exc:
            raise ObjectStoreError(f"object not found: {key}") from exc

    def exists(self, key: str) -> bool:
        return key in self.objects

    def keys(self) -> Iterator[str]:
        return iter(self.objects)


def _sign(key: bytes, msg: str) -> bytes:
    return hmac.new(key, msg.encode("utf-8"), hashlib.sha256).digest()


def _signing_key(secret: str, date_stamp: str, region: str) -> bytes:
    k_date = _sign(("AWS4" + secret).encode("utf-8"), date_stamp)
    k_region = _sign(k_date, region)
    k_service = _sign(k_region, _SERVICE)
    return _sign(k_service, "aws4_request")


@dataclass(frozen=True)
class S3ObjectStore:
    """S3 프로토콜 클라이언트.

    ``put_if_absent`` 는 ``If-None-Match: *`` 를 함께 보낸다. 서버가 이 헤더를
    무시해도 결과는 같다 — 키가 내용 해시라서 같은 키에 다른 바이트가 올 수 없다.
    """

    endpoint: str
    bucket: str
    access_key: str
    secret_key: str
    region: str = "us-east-1"
    timeout_seconds: int = 120

    def _parts(self) -> tuple[str, int, bool]:
        parsed = urllib.parse.urlparse(self.endpoint)
        host = parsed.hostname
        if not host:
            raise ObjectStoreError(f"endpoint has no host: {self.endpoint!r}")
        port = parsed.port or (443 if parsed.scheme == "https" else 80)
        return host, port, parsed.scheme == "https"

    def _path(self, key: str) -> str:
        segments = [self.bucket, *key.split("/")]
        return "/" + "/".join(urllib.parse.quote(s, safe="-_.~") for s in segments)

    def _sign(
        self,
        method: str,
        path: str,
        payload_hash: str,
        extra_headers: dict[str, str] | None = None,
    ) -> dict[str, str]:
        host, port, _ = self._parts()
        host_header = f"{host}:{port}"
        now = datetime.datetime.now(datetime.timezone.utc)
        amz_date = now.strftime("%Y%m%dT%H%M%SZ")
        date_stamp = now.strftime("%Y%m%d")
        scope = f"{date_stamp}/{self.region}/{_SERVICE}/aws4_request"

        headers = dict(extra_headers or {})
        headers.update(
            {
                "host": host_header,
                "x-amz-content-sha256": payload_hash,
                "x-amz-date": amz_date,
            }
        )
        names = sorted(headers)
        canonical_headers = "".join(f"{n}:{headers[n].strip()}\n" for n in names)
        canonical_request = "\n".join(
            [method, path, "", canonical_headers, ";".join(names), payload_hash]
        )
        string_to_sign = "\n".join(
            [
                _ALGORITHM,
                amz_date,
                scope,
                hashlib.sha256(canonical_request.encode("utf-8")).hexdigest(),
            ]
        )
        signature = hmac.new(
            _signing_key(self.secret_key, date_stamp, self.region),
            string_to_sign.encode("utf-8"),
            hashlib.sha256,
        ).hexdigest()

        sent = {n: v for n, v in headers.items() if n != "host"}
        sent["Host"] = host_header
        sent["Authorization"] = (
            f"{_ALGORITHM} Credential={self.access_key}/{scope}, "
            f"SignedHeaders={';'.join(names)}, Signature={signature}"
        )
        return sent

    def _request(
        self,
        method: str,
        key: str,
        body: bytes = b"",
        extra_headers: dict[str, str] | None = None,
    ) -> tuple[int, bytes]:
        host, port, use_tls = self._parts()
        path = self._path(key)
        payload_hash = hashlib.sha256(body).hexdigest()
        headers = self._sign(method, path, payload_hash, extra_headers)
        headers["Content-Length"] = str(len(body))
        conn_cls = http.client.HTTPSConnection if use_tls else http.client.HTTPConnection
        conn = conn_cls(host, port, timeout=self.timeout_seconds)
        try:
            conn.request(method, path, body=body, headers=headers)
            resp = conn.getresponse()
            return resp.status, resp.read()
        except OSError as exc:
            raise ObjectStoreError(f"{method} {key} failed: {exc}") from exc
        finally:
            conn.close()

    def put_if_absent(self, key: str, data: bytes, *, media_type: str = "") -> bool:
        extra = {"if-none-match": "*"}
        if media_type:
            extra["content-type"] = media_type
        status, body = self._request("PUT", key, data, extra)
        if status in (200, 201, 204):
            return True
        if status in (409, 412):
            return False
        raise ObjectStoreError(f"PUT {key} failed: status={status} body={body[:200]!r}")

    def get(self, key: str) -> bytes:
        status, body = self._request("GET", key)
        if status == 200:
            return body
        raise ObjectStoreError(f"GET {key} failed: status={status}")

    def exists(self, key: str) -> bool:
        status, _ = self._request("HEAD", key)
        if status == 200:
            return True
        if status in (403, 404):
            return False
        raise ObjectStoreError(f"HEAD {key} failed: status={status}")

    def ensure_bucket(self) -> None:
        """버킷이 없으면 만든다. 이미 있으면 409 이고 그대로 둔다."""
        path = "/" + urllib.parse.quote(self.bucket, safe="-_.~")
        payload_hash = _EMPTY_SHA256
        host, port, use_tls = self._parts()
        headers = self._sign("PUT", path, payload_hash)
        headers["Content-Length"] = "0"
        conn_cls = http.client.HTTPSConnection if use_tls else http.client.HTTPConnection
        conn = conn_cls(host, port, timeout=self.timeout_seconds)
        try:
            conn.request("PUT", path, body=b"", headers=headers)
            resp = conn.getresponse()
            resp.read()
            if resp.status not in (200, 204, 409):
                raise ObjectStoreError(f"bucket create failed: status={resp.status}")
        finally:
            conn.close()
