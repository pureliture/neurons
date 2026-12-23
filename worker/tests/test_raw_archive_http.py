"""raw archive 내부 수신 endpoint 테스트 (#564).

실제 HTTP 서버를 스레드로 띄우고 http.client/raw socket으로 요청한다.
저장소는 recording fake를 쓴다 — collect() 어댑터 경유까지 포함한다.
"""

from __future__ import annotations

import dataclasses
import datetime
import hashlib
import http.client
import math
import json
import logging
import socket
import threading
import time
from pathlib import Path

import pytest

from agent_knowledge.raw_archive import (
    DEFAULT_MEDIA_TYPE,
    IntentClaim,
    IntentRecord,
    RawArchiveError,
    RecordResult,
    SourceSnapshot,
    sha256_hex,
)
import agent_knowledge.raw_archive_http as http_module
from agent_knowledge.raw_archive_http import (
    DEFAULT_MAX_CONCURRENT,
    DEFAULT_READ_TIMEOUT,
    ENDPOINT_PATH,
    build_raw_archive_server,
    sweep_stale_temp_files,
)

TOKEN = "test-internal-token"
_SESSION_MARKER = "SESSION-MARKER-9f3c-secret"
_BODY_MARKER = b"BODY-MARKER-USED-FOR-LOG-CHECK"


class _RecordingObjects:
    def __init__(self) -> None:
        self.put: list[tuple[str, bytes]] = []
        self._seen: set[str] = set()

    def exists(self, key: str) -> bool:
        return key in self._seen

    def put_if_absent_stream(self, key, open_stream, *, size_bytes, payload_sha256,
                             media_type=DEFAULT_MEDIA_TYPE) -> bool:
        with open_stream() as stream:
            data = stream.read()
        assert len(data) == size_bytes
        assert sha256_hex(data) == payload_sha256
        self.put.append((key, data))
        if key in self._seen:
            return False
        self._seen.add(key)
        return True


class _RecordingStore:
    """PG ArchiveStore 계약 모사: intent claim/commit/refresh + fingerprint별 최신 revision.

    ``observe_source``는 collect()용 기존 계약을 유지하고, HTTP durable
    intent 경로는 claim/commit/refresh를 쓴다. refresh는 최신과 같으면
    snapshot을 추가하지 않는다(PG observe 규칙과 동일).
    """

    def __init__(self) -> None:
        self.snapshots: list[SourceSnapshot] = []
        self._latest: dict[str, str] = {}
        self._revisions: dict[str, int] = {}
        self._objects: set[str] = set()
        self.intents: dict = {}

    def _record(self, snapshot: SourceSnapshot, *, append_snapshot: bool = True) -> RecordResult:
        fingerprint = snapshot.identity.fingerprint
        digest = snapshot.content_sha256
        object_created = digest not in self._objects
        self._objects.add(digest)
        if self._latest.get(fingerprint) == digest:
            return RecordResult(object_created, False, self._revisions[fingerprint])
        if append_snapshot:
            self.snapshots.append(snapshot)
        revision = self._revisions.get(fingerprint, 0) + 1
        self._revisions[fingerprint] = revision
        self._latest[fingerprint] = digest
        return RecordResult(object_created, True, revision)

    def observe_source(self, snapshot: SourceSnapshot) -> RecordResult:
        self.snapshots.append(snapshot)
        result = self._record(snapshot, append_snapshot=False)
        return result

    def claim_intent(self, key, size_bytes, *, now, lease_seconds=300):
        lease = now + datetime.timedelta(seconds=lease_seconds)
        record = self.intents.get(key)
        if record is None:
            record = IntentRecord(key, size_bytes, "pending", lease, now, now)
            self.intents[key] = record
            return IntentClaim("claimed", record, created=True)
        if record.size_bytes != size_bytes:
            raise RawArchiveError("intent size mismatch")
        if record.status == "committed":
            return IntentClaim("committed", record)
        if record.status == "pending" and record.lease_expires_at and record.lease_expires_at > now:
            retry = math.ceil((record.lease_expires_at - now).total_seconds())
            return IntentClaim("in_progress", record, retry_after_seconds=retry)
        record = dataclasses.replace(
            record, status="pending", lease_expires_at=lease, updated_at=now,
            snapshot_created=None, revision=None,
        )
        self.intents[key] = record
        return IntentClaim("claimed", record, reclaimed=True)

    def commit_intent(self, key, snapshot):
        record = self.intents[key]
        assert record.status == "pending"
        result = self.observe_source(snapshot)
        self.intents[key] = dataclasses.replace(
            record, status="committed", lease_expires_at=None,
            snapshot_created=result.snapshot_created, revision=result.revision,
        )
        return result

    def refresh_committed_snapshot(self, key, snapshot):
        record = self.intents.get(key)
        if record is None or record.status != "committed":
            raise RawArchiveError("intent not committed (fake)")
        result = self._record(snapshot)
        self.intents[key] = dataclasses.replace(
            record, snapshot_created=result.snapshot_created, revision=result.revision,
        )
        return result


class _Server:
    def __init__(self, tmp_path: Path, *, max_bytes: int = 256 * 1024 * 1024,
                 max_concurrent: int = 4, objects=None, store=None,
                 read_timeout: float = 30.0) -> None:
        self.temp_dir = tmp_path / "spool"
        self.objects = objects or _RecordingObjects()
        self.store = store or _RecordingStore()
        self.server = build_raw_archive_server(
            "127.0.0.1", 0,
            token=TOKEN,
            objects=self.objects,
            store=self.store,
            temp_dir=self.temp_dir,
            max_bytes=max_bytes,
            max_concurrent=max_concurrent,
            read_timeout=read_timeout,
        )
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()

    def leftovers(self) -> list[Path]:
        return sorted(self.temp_dir.glob("*")) if self.temp_dir.exists() else []

    def post(self, body: bytes, *, headers: dict[str, str] | None = None,
             token: str | None = TOKEN, sha: str | None = None,
             session_id: str = _SESSION_MARKER,
             path: str = ENDPOINT_PATH) -> tuple[int, dict]:
        hdrs = {
            "Content-Type": "application/octet-stream",
            "X-Provider": "claude",
            "X-Machine-Id": "machine-1",
            "X-Source-Id": "locator-hash-1",
            "X-Session-Id": session_id,
            "X-Content-Sha256": sha if sha is not None else sha256_hex(body),
            "X-Content-Length": str(len(body)),
        }
        if token is not None:
            hdrs["Authorization"] = f"Bearer {token}"
        if headers:
            hdrs.update(headers)
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        try:
            conn.request("POST", path, body=body, headers=hdrs)
            resp = conn.getresponse()
            raw = resp.read()
            return resp.status, json.loads(raw or b"{}")
        finally:
            conn.close()


@pytest.fixture()
def srv(tmp_path: Path):
    server = _Server(tmp_path)
    yield server
    server.close()


# ---------------------------------------------------------------- 정상 경로

def test_receive_1mib_stores_with_matching_hash_and_size(srv: _Server) -> None:
    body = (b"x" * 1024 + b"\n") * 1024  # 1 MiB + ε 보정 아래
    body = body[: 1024 * 1024]
    assert len(body) == 1024 * 1024

    status, payload = srv.post(body)

    assert status == 201
    assert payload["status"] == "stored"
    assert payload["size_bytes"] == len(body)
    assert payload["content_sha256"] == hashlib.sha256(body).hexdigest()
    assert srv.objects.put[0][1] == body
    assert srv.store.snapshots[0].size_bytes == len(body)
    assert srv.leftovers() == []
    # source 원값은 저장되지 않는다: 해시로 접힌 신원만 남는다.
    snap = srv.store.snapshots[0]
    assert _SESSION_MARKER not in snap.identity.source_path
    assert "locator-hash-1" not in snap.identity.source_path


def test_repeated_same_payload_is_idempotent_200(srv: _Server) -> None:
    body = b"same-content\n" * 100
    assert srv.post(body)[0] == 201
    assert srv.leftovers() == []
    status, payload = srv.post(body)
    assert status == 200
    assert payload["snapshot_created"] is False
    assert srv.leftovers() == []


def test_content_a_b_a_creates_new_revision_each_time(srv: _Server) -> None:
    body_a = b"content-a\n" * 10
    body_b = b"content-b\n" * 10
    for body in (body_a, body_b, body_a):
        status, payload = srv.post(body)
        assert status == 201
        assert payload["snapshot_created"] is True
        assert srv.leftovers() == []
    assert srv.leftovers() == []


def test_a_to_a_duplicate_leaves_no_spool_after_each_post(srv: _Server) -> None:
    """A->A 중복 케이스: 첫 POST 201 직후와 중복 200 직후 모두 스풀이 없어야 한다."""
    body = b"a-to-a-duplicate\n" * 100
    assert srv.post(body)[0] == 201
    assert srv.leftovers() == []
    status, payload = srv.post(body)
    assert status == 200
    assert payload["snapshot_created"] is False
    assert srv.leftovers() == []


def test_spool_removed_before_response_reaches_client(
    srv: _Server, monkeypatch: pytest.MonkeyPatch
) -> None:
    """응답 전송이 느려져도 클라이언트가 응답을 받는 시점에 스풀이 없어야 한다.

    PK-681/PK-708 회귀: 서버가 응답을 먼저 보내고 스풀을 지우면, 스레드
    스케줄이 늦은 환경에서 클라이언트가 응답을 읽은 직후 ``raw-incoming-*``
    파일이 남아 있는 것처럼 보인다. 응답 직후 서버 스레드를 일부러 늦춰
    그 순서를 결정적으로 재현한다.
    """
    original_write_json = http_module._RawArchiveHandler._write_json

    def slow_write_json(self, status, value, extra=None):
        original_write_json(self, status, value, extra)
        time.sleep(0.3)

    monkeypatch.setattr(http_module._RawArchiveHandler, "_write_json", slow_write_json)
    body = b"spool-before-response\n" * 100
    assert srv.post(body)[0] == 201
    assert srv.leftovers() == []
    status, payload = srv.post(body)
    assert status == 200
    assert payload["snapshot_created"] is False
    assert srv.leftovers() == []


def test_zero_length_body_is_400_invalid_length_and_never_stores(srv: _Server) -> None:
    status, payload = srv.post(b"", sha=sha256_hex(b""))
    assert status == 400
    assert payload["error"] == "invalid_length"
    assert srv.objects.put == []
    assert srv.store.snapshots == []
    assert srv.leftovers() == []


@pytest.mark.parametrize("provider", ["omp", "devin"])
def test_receive_allows_omp_and_devin_providers(srv: _Server, provider: str) -> None:
    body = f"{provider}-payload\n".encode()
    status, payload = srv.post(body, headers={"X-Provider": provider})
    assert status == 201
    assert payload["status"] == "stored"
    assert srv.store.snapshots[-1].identity.provider == provider
    assert srv.leftovers() == []


def test_receive_rejects_unknown_provider(srv: _Server) -> None:
    status, payload = srv.post(
        b"payload\n", headers={"X-Provider": "not-a-provider"}
    )
    assert status == 400
    assert payload["error"] == "invalid_headers"
    assert srv.store.snapshots == []
    assert srv.leftovers() == []


# ---------------------------------------------------------------- 거부 경로

def test_oversize_declared_is_413_and_no_temp_left(tmp_path: Path) -> None:
    server = _Server(tmp_path, max_bytes=1024)
    try:
        body = b"x" * 2048
        status, _ = server.post(body)
        assert status == 413
        assert server.objects.put == []
        assert server.leftovers() == []
    finally:
        server.close()


def test_hash_mismatch_is_400_and_no_temp_left(srv: _Server) -> None:
    status, payload = srv.post(b"payload", sha="0" * 64)
    assert status == 400
    assert payload == {"status": "error", "error": "hash_mismatch"}
    assert srv.objects.put == []
    assert srv.leftovers() == []


def test_missing_content_length_is_411(srv: _Server) -> None:
    sock = socket.create_connection(("127.0.0.1", srv.port), timeout=10)
    try:
        sock.sendall(
            (
                f"POST {ENDPOINT_PATH} HTTP/1.1\r\nHost: 127.0.0.1\r\n"
                "Content-Type: application/octet-stream\r\n"
                f"Authorization: Bearer {TOKEN}\r\n"
                "X-Provider: claude\r\nX-Machine-Id: machine-1\r\n"
                "X-Source-Id: locator-no-length\r\n"
                f"X-Content-Sha256: {'0' * 64}\r\n\r\n"
            ).encode()
        )
        raw = sock.recv(65536)
    finally:
        sock.close()
    assert b" 411 " in raw.split(b"\r\n", 1)[0]
    assert srv.objects.put == []
    assert srv.leftovers() == []


def test_missing_and_wrong_token_are_401(srv: _Server) -> None:
    body = b"payload"
    assert srv.post(body, token=None)[0] == 401
    assert srv.post(body, token="wrong")[0] == 401
    assert srv.objects.put == []
    assert srv.leftovers() == []


def test_declared_length_mismatch_is_400(srv: _Server) -> None:
    status, _ = srv.post(b"payload", headers={"X-Content-Length": "999"})
    assert status == 400
    assert srv.objects.put == []
    assert srv.leftovers() == []


def test_wrong_path_is_404(srv: _Server) -> None:
    assert srv.post(b"payload", path="/nope")[0] == 404


def test_client_abort_mid_body_leaves_no_temp(srv: _Server) -> None:
    body = b"partial-body-that-never-completes" * 10
    sock = socket.create_connection(("127.0.0.1", srv.port), timeout=10)
    try:
        headers = (
            f"POST {ENDPOINT_PATH} HTTP/1.1\r\nHost: 127.0.0.1\r\n"
            "Content-Type: application/octet-stream\r\n"
            f"Authorization: Bearer {TOKEN}\r\n"
            "X-Provider: claude\r\nX-Machine-Id: machine-1\r\n"
            "X-Source-Id: locator-abort\r\n"
            f"X-Content-Sha256: {sha256_hex(body)}\r\n"
            f"Content-Length: {len(body)}\r\n\r\n"
        )
        sock.sendall(headers.encode() + body[:10])
        # 소켓을 연 채로 서버가 나머지 body를 기다리는 상태(임시 파일 존재)를 만든다.
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline and not srv.leftovers():
            time.sleep(0.05)
        assert srv.leftovers(), "수신이 시작되어 임시 파일이 생겨야 한다"
    finally:
        sock.close()

    deadline = time.monotonic() + 10
    while time.monotonic() < deadline and srv.leftovers():
        time.sleep(0.05)
    assert srv.leftovers() == []
    assert srv.objects.put == []

def test_backpressure_returns_503_when_slots_full(tmp_path: Path) -> None:
    gate = threading.Event()

    class _BlockingObjects(_RecordingObjects):
        def put_if_absent_stream(self, key, open_stream, *, size_bytes, payload_sha256, media_type=DEFAULT_MEDIA_TYPE):  # type: ignore[override]
            gate.wait(timeout=10)
            return super().put_if_absent_stream(key, open_stream, size_bytes=size_bytes, payload_sha256=payload_sha256, media_type=media_type)

    server = _Server(tmp_path, max_concurrent=1, objects=_BlockingObjects())
    results: list[tuple[int, dict]] = []
    try:
        t = threading.Thread(target=lambda: results.append(server.post(b"slow" * 100)))
        t.start()
        # 첫 요청이 collect()에 들어갈 때까지 대기 (슬롯 점유 확인)
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline and not server.leftovers():
            time.sleep(0.05)
        status, payload = server.post(b"second", headers={"X-Source-Id": "locator-2"})
        assert status == 503
        assert payload["error"] == "busy"
        gate.set()
        t.join(timeout=10)
        assert results and results[0][0] == 201
    finally:
        gate.set()
        server.close()
    assert server.leftovers() == []


# ---------------------------------------------------------------- 시작 sweep / 로그

def test_startup_sweep_removes_stale_temp_files(tmp_path: Path) -> None:
    temp_dir = tmp_path / "spool"
    temp_dir.mkdir(parents=True)
    stale = temp_dir / "raw-incoming-deadbeef.bin"
    stale.write_bytes(b"stale")
    keep = temp_dir / "unrelated.txt"
    keep.write_text("keep")

    server = _Server(tmp_path)
    try:
        assert not stale.exists()
        assert keep.exists()
    finally:
        server.close()

    # 헬퍼 직접 호출도 같은 규칙
    stale.write_bytes(b"stale2")
    assert sweep_stale_temp_files(temp_dir) == 1
    assert not stale.exists()


def test_logs_do_not_contain_body_session_or_path(srv: _Server, caplog: pytest.LogCaptureFixture) -> None:
    body = _BODY_MARKER + b"\n" + b"y" * 4096
    with caplog.at_level(logging.INFO, logger="agent_knowledge.raw_archive_http"):
        status, payload = srv.post(body)
        assert status == 201
        # 실패 경로도 같은 로깅 표면을 거친다
        assert srv.post(body, sha="0" * 64)[0] == 400

    text = caplog.text + json.dumps(payload)
    assert _BODY_MARKER.decode() not in text
    assert _SESSION_MARKER not in text
    assert str(srv.temp_dir) not in text
    assert "machine-1" not in text
    assert "locator-hash-1" not in text

# ---------------------------------------------------------------- 추가 경로

def test_storage_exception_is_503_without_leak_or_temp(tmp_path: Path) -> None:
    class _FailingStore(_RecordingStore):
        def claim_intent(self, *args, **kwargs):  # type: ignore[override]
            raise RuntimeError("dsn=postgres://secret-marker@/tmp/private-spool")

        def observe_source(self, snapshot):  # type: ignore[override]
            raise RuntimeError("dsn=postgres://secret-marker@/tmp/private-spool")

    server = _Server(tmp_path, store=_FailingStore())
    try:
        status, payload = server.post(b"payload")
        assert status == 503
        assert payload["error"] == "storage_unavailable"
        assert "secret-marker" not in json.dumps(payload)
        assert server.leftovers() == []
    finally:
        server.close()


def test_invalid_content_length_is_400(tmp_path: Path) -> None:
    server = _Server(tmp_path)
    try:
        body = b"payload"
        req = (
            f"POST {ENDPOINT_PATH} HTTP/1.1\r\nHost: 127.0.0.1\r\n"
            "Content-Type: application/octet-stream\r\n"
            f"Authorization: Bearer {TOKEN}\r\n"
            "X-Provider: claude\r\nX-Machine-Id: machine-1\r\n"
            "X-Source-Id: locator-badlen\r\n"
            f"X-Content-Sha256: {sha256_hex(body)}\r\n"
            "Content-Length: abc\r\n\r\n"
        ).encode() + body
        with socket.create_connection(("127.0.0.1", server.port), timeout=10) as sock:
            sock.sendall(req)
            status_line = sock.recv(4096).decode("latin-1").splitlines()[0]
        assert " 400 " in status_line
        assert server.objects.put == []
        assert server.leftovers() == []
    finally:
        server.close()


def test_read_timeout_cleans_temp(tmp_path: Path) -> None:
    server = _Server(tmp_path, read_timeout=0.3)
    try:
        body = b"x" * 4096
        sock = socket.create_connection(("127.0.0.1", server.port), timeout=10)
        try:
            headers = (
                f"POST {ENDPOINT_PATH} HTTP/1.1\r\nHost: 127.0.0.1\r\n"
                "Content-Type: application/octet-stream\r\n"
                f"Authorization: Bearer {TOKEN}\r\n"
                "X-Provider: claude\r\nX-Machine-Id: machine-1\r\n"
                "X-Source-Id: locator-slow\r\n"
                f"X-Content-Sha256: {sha256_hex(body)}\r\n"
                f"Content-Length: {len(body)}\r\n\r\n"
            )
            sock.sendall(headers.encode() + body[:10])
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline and not server.leftovers():
                time.sleep(0.05)
            assert server.leftovers(), "수신이 시작되어 임시 파일이 생겨야 한다"
            # 소켓을 연 채로 둔다 — read timeout(0.3s)으로 서버가 정리해야 한다.
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline and server.leftovers():
                time.sleep(0.05)
            assert server.leftovers() == []
        finally:
            sock.close()
        assert server.objects.put == []
    finally:
        server.close()


def test_same_source_concurrent_is_409(tmp_path: Path) -> None:
    gate = threading.Event()
    entered = threading.Event()

    class _BlockingObjects(_RecordingObjects):
        def put_if_absent_stream(self, key, open_stream, *, size_bytes, payload_sha256, media_type=DEFAULT_MEDIA_TYPE):  # type: ignore[override]
            entered.set()
            gate.wait(timeout=10)
            return super().put_if_absent_stream(key, open_stream, size_bytes=size_bytes, payload_sha256=payload_sha256, media_type=media_type)

    server = _Server(tmp_path, objects=_BlockingObjects())
    results: list[tuple[int, dict]] = []
    try:
        t = threading.Thread(target=lambda: results.append(server.post(b"first-body")))
        t.start()
        assert entered.wait(timeout=10)
        assert server.post(b"second-body")[0] == 409
        gate.set()
        t.join(timeout=10)
        assert results and results[0][0] == 201
        assert [data for _, data in server.objects.put] == [b"first-body"]
    finally:
        gate.set()
        server.close()
    assert server.leftovers() == []

# ---------------------------------------------------------------- CodeRabbit #572 회귀

def test_failed_second_bind_preserves_first_server_temp(tmp_path: Path) -> None:
    first = _Server(tmp_path)
    try:
        live = first.temp_dir / "raw-incoming-live.bin"
        live.write_bytes(b"live")
        with pytest.raises(OSError):
            build_raw_archive_server(
                "127.0.0.1", first.port,
                token=TOKEN,
                objects=_RecordingObjects(),
                store=_RecordingStore(),
                temp_dir=first.temp_dir,
            )
        assert live.exists()
    finally:
        first.close()


def test_chunked_transfer_encoding_rejected_before_temp(srv: _Server) -> None:
    req = (
        f"POST {ENDPOINT_PATH} HTTP/1.1\r\nHost: 127.0.0.1\r\n"
        "Content-Type: application/octet-stream\r\n"
        f"Authorization: Bearer {TOKEN}\r\n"
        "Transfer-Encoding: chunked\r\n"
        "Content-Length: 0\r\n"
        "X-Provider: claude\r\nX-Machine-Id: machine-1\r\n"
        "X-Source-Id: locator-chunked\r\n"
        f"X-Content-Sha256: {sha256_hex(b'')}\r\n\r\n"
    ).encode()
    with socket.create_connection(("127.0.0.1", srv.port), timeout=10) as sock:
        sock.sendall(req)
        data = b""
        while True:
            chunk = sock.recv(4096)
            if not chunk:
                break
            data += chunk
    assert b" 400 " in data.splitlines()[0]
    assert b"unsupported_transfer_encoding" in data
    assert srv.objects.put == []
    assert srv.store.snapshots == []
    assert srv.leftovers() == []
    # identity는 허용된다 (과잉 거절 방지). http.client는 Transfer-Encoding이 있으면
    # Content-Length를 자동 생략하므로 명시한다.
    status, _ = srv.post(
        b"payload",
        headers={"Transfer-Encoding": "identity", "Content-Length": "7"},
    )
    assert status == 201


def test_headerless_connection_times_out(tmp_path: Path) -> None:
    server = _Server(tmp_path, read_timeout=0.3)
    try:
        with socket.create_connection(("127.0.0.1", server.port), timeout=5) as sock:
            sock.settimeout(5)
            assert sock.recv(1) == b""
        assert server.objects.put == []
    finally:
        server.close()


def test_excess_idle_connection_gets_503_before_thread(tmp_path: Path) -> None:
    # 연결 상한은 upload + freshness 독립 headroom의 합계다 (Phase 2 §8.3:
    # upload slot 포화가 freshness 연결을 밀어내지 않게 별도 여유분을 둔다).
    # 상한 전체를 idle 연결로 채우면 다음 연결은 스레드를 만들기 전에 거절돼야 한다.
    server = _Server(tmp_path, max_concurrent=1)
    conn_cap = server.server.max_concurrent + server.server.max_concurrent_freshness
    idles = [
        socket.create_connection(("127.0.0.1", server.port), timeout=10)
        for _ in range(conn_cap)
    ]
    try:
        with socket.create_connection(("127.0.0.1", server.port), timeout=10) as extra:
            extra.sendall(f"POST {ENDPOINT_PATH} HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n".encode())
            data = b""
            while True:
                chunk = extra.recv(4096)
                if not chunk:
                    break
                data += chunk
        assert b" 503 " in data.splitlines()[0]
        assert b'"busy"' in data
        assert server.objects.put == []
    finally:
        for idle in idles:
            idle.close()
        server.close()


# ---------------------------------------------------------------- main CLI


class _FakeHttpServer:
    def serve_forever(self) -> None:
        return None

    def server_close(self) -> None:
        return None


def _install_http_main_fakes(monkeypatch: pytest.MonkeyPatch, captured: dict) -> None:
    class _FakeS3:
        def __init__(self, *args: object, timeout_seconds: float = 120.0) -> None:
            captured["s3_timeout"] = timeout_seconds

        def ensure_bucket(self) -> None:
            return None

    class _FakeStore:
        def __init__(self, *args: object, **kwargs: object) -> None:
            captured["store_kwargs"] = kwargs

        def ensure_schema(self) -> None:
            return None

    def _fake_build(*args: object, **kwargs: object) -> _FakeHttpServer:
        captured["build_kwargs"] = kwargs
        return _FakeHttpServer()

    monkeypatch.setattr(http_module, "S3ObjectStore", _FakeS3)
    monkeypatch.setattr(http_module, "ArchiveStore", _FakeStore)
    monkeypatch.setattr(http_module, "build_raw_archive_server", _fake_build)
    monkeypatch.setenv("RAW_ARCHIVE_INGEST_TOKEN", TOKEN)
    monkeypatch.setenv("RAW_ARCHIVE_S3_ACCESS_KEY", "ak")
    monkeypatch.setenv("RAW_ARCHIVE_S3_SECRET_KEY", "sk")



def test_http_main_env_options_reach_server_and_s3(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    captured: dict = {}
    _install_http_main_fakes(monkeypatch, captured)
    monkeypatch.setenv("RAW_ARCHIVE_INGEST_READ_TIMEOUT", "7.5")
    monkeypatch.setenv("RAW_ARCHIVE_INGEST_MAX_CONCURRENT", "2")
    monkeypatch.setenv("RAW_ARCHIVE_S3_TIMEOUT", "9.5")
    rc = http_module.main([
        "--endpoint", "http://s3.invalid", "--bucket", "b", "--dsn", "dsn",
        "--temp-dir", str(tmp_path / "spool"),
    ])
    assert rc == 0
    assert captured["build_kwargs"]["read_timeout"] == 7.5
    assert captured["build_kwargs"]["max_concurrent"] == 2
    assert captured["s3_timeout"] == 9.5
    assert DEFAULT_READ_TIMEOUT == 30.0
    assert DEFAULT_MAX_CONCURRENT == 4


def test_http_main_cli_options_override_env(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    captured: dict = {}
    _install_http_main_fakes(monkeypatch, captured)
    monkeypatch.setenv("RAW_ARCHIVE_INGEST_READ_TIMEOUT", "7.5")
    monkeypatch.setenv("RAW_ARCHIVE_INGEST_MAX_CONCURRENT", "2")
    monkeypatch.setenv("RAW_ARCHIVE_S3_TIMEOUT", "9.5")
    rc = http_module.main([
        "--endpoint", "http://s3.invalid", "--bucket", "b", "--dsn", "dsn",
        "--temp-dir", str(tmp_path / "spool"),
        "--read-timeout", "3.25", "--max-concurrent", "3", "--s3-timeout", "4.5",
    ])
    assert rc == 0
    assert captured["build_kwargs"]["read_timeout"] == 3.25
    assert captured["build_kwargs"]["max_concurrent"] == 3
    assert captured["s3_timeout"] == 4.5


@pytest.mark.parametrize(
    "argv_flag,argv_value,message",
    [
        ("--read-timeout", "0", "--read-timeout"),
        ("--read-timeout", "-1", "--read-timeout"),
        ("--read-timeout", "nan", "--read-timeout"),
        ("--max-bytes", "0", "--max-bytes"),
        ("--max-concurrent", "0", "--max-concurrent"),
        ("--s3-timeout", "0", "--s3-timeout"),
        ("--s3-timeout", "-2.5", "--s3-timeout"),
    ],
)
def test_http_main_rejects_invalid_option_values(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
    argv_flag: str, argv_value: str, message: str,
) -> None:
    captured: dict = {}
    _install_http_main_fakes(monkeypatch, captured)
    rc = http_module.main([
        "--endpoint", "http://s3.invalid", "--bucket", "b", "--dsn", "dsn",
        argv_flag, argv_value,
    ])
    assert rc == 2
    assert message in capsys.readouterr().err
    assert "build_kwargs" not in captured


# ---------------------------------------------------------------- durable intent

def test_http_session_id_splits_source_identity(tmp_path: Path) -> None:
    server = _Server(tmp_path)
    try:
        body = b"same-bytes"
        status1, payload1 = server.post(body, session_id="session-a")
        status2, payload2 = server.post(body, session_id="session-b")
        assert (status1, status2) == (201, 201)
        assert payload1["revision"] == payload2["revision"] == 1

        eff_a = http_module.effective_source_id(
            provider="claude", machine_id="machine-1",
            source_id="locator-hash-1", session_id="session-a",
        )
        eff_b = http_module.effective_source_id(
            provider="claude", machine_id="machine-1",
            source_id="locator-hash-1", session_id="session-b",
        )
        assert eff_a != eff_b
        paths = {snap.identity.source_path for snap in server.store.snapshots}
        assert paths == {eff_a, eff_b}
        assert {record.key.source_id for record in server.store.intents.values()} == {eff_a, eff_b}
        assert all("session-a" not in p and "session-b" not in p for p in paths)

        # 같은 세션 재전송은 이미 최신이므로 200.
        status3, payload3 = server.post(body, session_id="session-a")
        assert status3 == 200
        assert payload3["snapshot_created"] is False
        assert payload3["revision"] == 1
    finally:
        server.close()
    assert server.leftovers() == []


def test_http_no_session_source_id_is_hashed_not_raw(tmp_path: Path) -> None:
    server = _Server(tmp_path)
    try:
        status, _payload = server.post(b"no-session-body", session_id="")
        assert status == 201
        raw = "locator-hash-1"
        eff = http_module.effective_source_id(
            provider="claude", machine_id="machine-1",
            source_id=raw, session_id=None,
        )
        assert eff != raw
        assert {record.key.source_id for record in server.store.intents.values()} == {eff}
        assert {snap.identity.source_path for snap in server.store.snapshots} == {eff}
    finally:
        server.close()
    assert server.leftovers() == []


def test_http_lease_uses_server_clock_not_observed_at(tmp_path: Path) -> None:
    class _CommitFailsOnce(_RecordingStore):
        def __init__(self) -> None:
            super().__init__()
            self.commit_failures_remaining = 1

        def commit_intent(self, key, snapshot):  # type: ignore[override]
            if self.commit_failures_remaining > 0:
                self.commit_failures_remaining -= 1
                raise RuntimeError("pg commit failed (injected)")
            return super().commit_intent(key, snapshot)

    server = _Server(tmp_path, store=_CommitFailsOnce())
    try:
        body = b"lease-clock-body"
        observed = "2020-01-01T00:00:00+00:00"
        status, _payload = server.post(
            body, session_id="session-a", headers={"X-Observed-At": observed}
        )
        assert status == 503
        (record,) = server.store.intents.values()
        assert record.status == "pending"
        real_now = datetime.datetime.now(datetime.timezone.utc)
        # Lease는 관측 시각이 아닌 서버 현재 시각 기준이어야 한다.
        assert real_now - datetime.timedelta(seconds=5) <= record.lease_expires_at
        assert record.lease_expires_at <= real_now + datetime.timedelta(seconds=305)

        # lease 만료(서버 시각 경과)를 흉내내고 같은 헤더로 재시도하면 복구된다.
        key = record.key
        server.store.intents[key] = dataclasses.replace(
            record,
            lease_expires_at=real_now - datetime.timedelta(seconds=1),
        )
        status2, payload2 = server.post(
            body, session_id="session-a", headers={"X-Observed-At": observed}
        )
        assert status2 == 201
        assert payload2["snapshot_created"] is True
        assert [data for _, data in server.objects.put] == [body]
        assert server.store.intents[key].status == "committed"
        # snapshot 관측 시각은 X-Observed-At를 그대로 보존한다.
        assert server.store.snapshots[-1].observed_at == datetime.datetime(
            2020, 1, 1, tzinfo=datetime.timezone.utc
        )
    finally:
        server.close()
    assert server.leftovers() == []


def test_http_aba_replay_creates_new_revision(tmp_path: Path) -> None:
    server = _Server(tmp_path)
    try:
        body_a, body_b = b"body-a", b"body-b"
        assert server.post(body_a, session_id="session-a")[0] == 201
        status_b, payload_b = server.post(body_b, session_id="session-a")
        assert (status_b, payload_b["revision"]) == (201, 2)
        status_back, payload_back = server.post(body_a, session_id="session-a")
        assert status_back == 201
        assert payload_back["snapshot_created"] is True
        assert payload_back["revision"] == 3
        status_again, payload_again = server.post(body_a, session_id="session-a")
        assert status_again == 200
        assert payload_again["snapshot_created"] is False
        assert payload_again["revision"] == 3
        assert [data for _, data in server.objects.put] == [body_a, body_b]
    finally:
        server.close()
    assert server.leftovers() == []


def test_http_pg_failure_after_put_retry_commits_without_reput(tmp_path: Path) -> None:
    class _CommitFailsOnce(_RecordingStore):
        def __init__(self) -> None:
            super().__init__()
            self.commit_failures_remaining = 1

        def commit_intent(self, key, snapshot):  # type: ignore[override]
            if self.commit_failures_remaining > 0:
                self.commit_failures_remaining -= 1
                raise RuntimeError("pg commit failed (injected)")
            return super().commit_intent(key, snapshot)

    server = _Server(tmp_path, store=_CommitFailsOnce())
    try:
        body = b"durable-body"
        status, payload = server.post(body, session_id="session-a")
        assert status == 503
        assert payload["error"] == "storage_unavailable"
        assert [data for _, data in server.objects.put] == [body]
        assert [r.status for r in server.store.intents.values()] == ["pending"]

        # lease 만료(서버 시각 경과)를 흉내낸다 — 관측 헤더를 바꾸지 않는다.
        (pending_key, pending_record) = next(iter(server.store.intents.items()))
        server.store.intents[pending_key] = dataclasses.replace(
            pending_record,
            lease_expires_at=datetime.datetime.now(datetime.timezone.utc)
            - datetime.timedelta(seconds=1),
        )
        status2, payload2 = server.post(body, session_id="session-a")
        assert status2 == 201
        assert payload2["snapshot_created"] is True
        # 재시도는 S3 PUT을 건너뛰고 PG committed만 기록했다.
        assert [data for _, data in server.objects.put] == [body]
        assert [r.status for r in server.store.intents.values()] == ["committed"]
    finally:
        server.close()
    assert server.leftovers() == []
