"""raw archive 내부 수신 endpoint 테스트 (#564).

실제 HTTP 서버를 스레드로 띄우고 http.client/raw socket으로 요청한다.
저장소는 recording fake를 쓴다 — collect() 어댑터 경유까지 포함한다.
"""

from __future__ import annotations

import hashlib
import http.client
import json
import logging
import socket
import threading
import time
from pathlib import Path

import pytest

from agent_knowledge.raw_archive import (
    DEFAULT_MEDIA_TYPE,
    RecordResult,
    SourceSnapshot,
    sha256_hex,
)
from agent_knowledge.raw_archive_http import (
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
    """같은 fingerprint+내용은 snapshot_created=False (PG observe_source 계약 모사)."""

    def __init__(self) -> None:
        self.snapshots: list[SourceSnapshot] = []
        self._seen: set[tuple[str, str]] = set()

    def observe_source(self, snapshot: SourceSnapshot) -> RecordResult:
        self.snapshots.append(snapshot)
        key = (snapshot.identity.fingerprint, snapshot.content_sha256)
        created = key not in self._seen
        self._seen.add(key)
        return RecordResult(True, created, len(self.snapshots))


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
    status, payload = srv.post(body)
    assert status == 200
    assert payload["snapshot_created"] is False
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
    server = _Server(tmp_path, max_concurrent=1)
    idle = socket.create_connection(("127.0.0.1", server.port), timeout=10)
    try:
        with socket.create_connection(("127.0.0.1", server.port), timeout=10) as second:
            second.sendall(f"POST {ENDPOINT_PATH} HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n".encode())
            data = b""
            while True:
                chunk = second.recv(4096)
                if not chunk:
                    break
                data += chunk
        assert b" 503 " in data.splitlines()[0]
        assert b'"busy"' in data
        assert server.objects.put == []
    finally:
        idle.close()
        server.close()
