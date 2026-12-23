"""freshness report 내부 수신 endpoint 테스트 (Phase 2 §8.3).

실제 HTTP 서버를 스레드로 띄우고 http.client/raw socket으로 요청한다.
저장소는 recording fake를 쓴다. machine id·body·credential이 로그에 새지
않는지도 검증한다.
"""

from __future__ import annotations

import datetime
import hashlib
import http.client
import json
import logging
import socket
import threading
from pathlib import Path

import pytest

from agent_knowledge.raw_archive import sha256_hex
from agent_knowledge.raw_archive_freshness_report import (
    FRESHNESS_SCHEMA_VERSION,
    MAX_REPORT_BYTES,
)
from agent_knowledge.raw_archive_http import (
    ENDPOINT_PATH,
    FRESHNESS_ENDPOINT_PATH,
    build_raw_archive_server,
)

TOKEN = "test-internal-token"
_MACHINE_MARKER = "machine-marker-zz9-secret"
_BODY_MARKER = "zzbodymarker9"


def _report_dict(**overrides: object) -> dict:
    base: dict = {
        "schema_version": FRESHNESS_SCHEMA_VERSION,
        "status": "healthy",
        "input_state": "capture_observed",
        "checked_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "coverage": {"scan": "full", "commit_time": "complete", "witness": "present"},
        "counts": {"pending": 0, "quarantined": 12, "capture_events_24h": 40},
        "providers": {"omp": {"pending": 0, "oldest_debt_age_seconds": 0}},
        "problems": [],
        "unknowns": [],
        "scan_truncated": False,
        "quarantine_baseline_at": None,
    }
    base.update(overrides)
    return base


def _encode(report: dict) -> bytes:
    return json.dumps(report, separators=(",", ":")).encode("utf-8")


class _FakeObjects:
    def exists(self, key: str) -> bool:
        return False

    def put_if_absent_stream(self, key, open_stream, *, size_bytes, payload_sha256,
                             media_type="application/octet-stream") -> bool:
        return True


class _FreshnessStore:
    """PG upsert 계약 모사: machine당 최신 1건, insert/update 구분."""

    def __init__(self, *, fail: bool = False) -> None:
        self.calls: list[dict] = []
        self.rows: dict[str, dict] = {}
        self.fail = fail

    def upsert_client_freshness(self, *, machine_id, schema_version, status,
                                input_state, checked_at, report_sha256,
                                report_json, statement_timeout_ms) -> str:
        if self.fail:
            raise RuntimeError("synthetic storage failure")
        self.calls.append(
            {
                "machine_id": machine_id,
                "schema_version": schema_version,
                "status": status,
                "input_state": input_state,
                "checked_at": checked_at,
                "report_sha256": report_sha256,
                "report_json": report_json,
                "statement_timeout_ms": statement_timeout_ms,
            }
        )
        outcome = "updated" if machine_id in self.rows else "inserted"
        self.rows[machine_id] = self.calls[-1]
        return outcome


class _Server:
    def __init__(self, tmp_path: Path, *, max_concurrent: int = 4,
                 max_concurrent_freshness: int = 4, store=None) -> None:
        self.store = store or _FreshnessStore()
        self.server = build_raw_archive_server(
            "127.0.0.1", 0,
            token=TOKEN,
            objects=_FakeObjects(),
            store=self.store,
            temp_dir=tmp_path / "spool",
            max_concurrent=max_concurrent,
            max_concurrent_freshness=max_concurrent_freshness,
        )
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()

    def post_freshness(self, body: bytes, *, headers: dict | None = None,
                       token: str | None = TOKEN,
                       machine_id: str = "machine-1") -> tuple[int, dict]:
        hdrs = {
            "Content-Type": "application/json",
            "X-Machine-Id": machine_id,
        }
        if token is not None:
            hdrs["Authorization"] = f"Bearer {token}"
        if headers:
            hdrs.update(headers)
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        try:
            conn.request("POST", FRESHNESS_ENDPOINT_PATH, body=body, headers=hdrs)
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

def test_valid_report_accepted_and_stored(srv: _Server) -> None:
    body = _encode(_report_dict())
    status, payload = srv.post_freshness(body)
    assert status == 200
    assert payload["status"] == "accepted"
    assert payload["result"] == "inserted"
    assert len(srv.store.calls) == 1
    call = srv.store.calls[0]
    assert call["machine_id"] == "machine-1"
    assert call["schema_version"] == FRESHNESS_SCHEMA_VERSION
    assert call["status"] == "healthy"
    assert call["input_state"] == "capture_observed"
    assert call["report_sha256"] == sha256_hex(body)
    assert json.loads(call["report_json"])["schema_version"] == FRESHNESS_SCHEMA_VERSION
    # canonical json에는 내부 메타 키가 없다.
    assert "_checked_at_utc" not in call["report_json"]
    assert isinstance(call["statement_timeout_ms"], int)


def test_first_insert_then_update_outcome(srv: _Server) -> None:
    body1 = _encode(_report_dict(status="healthy"))
    body2 = _encode(_report_dict(status="degraded"))
    assert srv.post_freshness(body1)[1]["result"] == "inserted"
    status, payload = srv.post_freshness(body2)
    assert status == 200
    assert payload["result"] == "updated"
    assert len(srv.store.calls) == 2
    assert srv.store.rows["machine-1"]["status"] == "degraded"


def test_machines_are_independent_rows(srv: _Server) -> None:
    body = _encode(_report_dict())
    assert srv.post_freshness(body, machine_id="machine-a")[1]["result"] == "inserted"
    assert srv.post_freshness(body, machine_id="machine-b")[1]["result"] == "inserted"
    assert srv.post_freshness(body, machine_id="machine-a")[1]["result"] == "updated"


# ---------------------------------------------------------------- 거절 계약

def test_unknown_key_rejected_400(srv: _Server) -> None:
    report = _report_dict()
    report["machine_id"] = "client-attempted-override"
    status, payload = srv.post_freshness(_encode(report))
    assert status == 400
    assert payload["error"] == "unknown_key"
    assert srv.store.calls == []


def test_missing_key_rejected_400(srv: _Server) -> None:
    report = _report_dict()
    del report["counts"]
    status, payload = srv.post_freshness(_encode(report))
    assert status == 400
    assert payload["error"] == "missing_key"


def test_invalid_json_rejected_400(srv: _Server) -> None:
    status, payload = srv.post_freshness(b"{not json")
    assert status == 400
    assert payload["error"] == "invalid_json"


def test_oversize_body_rejected_413(srv: _Server) -> None:
    big = b" " * (MAX_REPORT_BYTES + 1)
    conn = http.client.HTTPConnection("127.0.0.1", srv.port, timeout=10)
    try:
        conn.request(
            "POST", FRESHNESS_ENDPOINT_PATH, body=big,
            headers={
                "Content-Type": "application/json",
                "Authorization": f"Bearer {TOKEN}",
                "X-Machine-Id": "machine-1",
            },
        )
        resp = conn.getresponse()
        payload = json.loads(resp.read() or b"{}")
        assert resp.status == 413
        assert payload["error"] == "payload_too_large"
    finally:
        conn.close()
    assert srv.store.calls == []


def test_wrong_content_type_rejected_400(srv: _Server) -> None:
    status, payload = srv.post_freshness(
        _encode(_report_dict()), headers={"Content-Type": "application/octet-stream"}
    )
    assert status == 400
    assert payload["error"] == "invalid_content_type"


def test_missing_auth_rejected_401(srv: _Server) -> None:
    status, payload = srv.post_freshness(_encode(_report_dict()), token=None)
    assert status == 401
    assert payload["error"] == "unauthorized"
    assert srv.store.calls == []


def test_wrong_auth_rejected_401(srv: _Server) -> None:
    status, payload = srv.post_freshness(_encode(_report_dict()), token="wrong")
    assert status == 401


def test_missing_machine_id_rejected_400(srv: _Server) -> None:
    conn = http.client.HTTPConnection("127.0.0.1", srv.port, timeout=10)
    body = _encode(_report_dict())
    try:
        conn.putrequest("POST", FRESHNESS_ENDPOINT_PATH)
        conn.putheader("Content-Type", "application/json")
        conn.putheader("Authorization", f"Bearer {TOKEN}")
        conn.putheader("Content-Length", str(len(body)))
        conn.endheaders(body)
        resp = conn.getresponse()
        payload = json.loads(resp.read() or b"{}")
        assert resp.status == 400
        assert payload["error"] == "invalid_headers"
    finally:
        conn.close()
    assert srv.store.calls == []


def test_machine_id_header_value_is_never_echoed(srv: _Server) -> None:
    body = _encode(_report_dict())
    status, payload = srv.post_freshness(body, machine_id=_MACHINE_MARKER)
    assert status == 200
    assert _MACHINE_MARKER not in json.dumps(payload)


def test_chunked_transfer_encoding_rejected(srv: _Server) -> None:
    body = _encode(_report_dict())
    req = (
        f"POST {FRESHNESS_ENDPOINT_PATH} HTTP/1.1\r\nHost: 127.0.0.1\r\n"
        "Content-Type: application/json\r\n"
        f"Authorization: Bearer {TOKEN}\r\n"
        "Transfer-Encoding: chunked\r\n"
        "X-Machine-Id: machine-1\r\n\r\n"
    ).encode() + body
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
    assert srv.store.calls == []


def test_missing_content_length_rejected_411(srv: _Server) -> None:
    body = _encode(_report_dict())
    req = (
        f"POST {FRESHNESS_ENDPOINT_PATH} HTTP/1.1\r\nHost: 127.0.0.1\r\n"
        "Content-Type: application/json\r\n"
        f"Authorization: Bearer {TOKEN}\r\n"
        "X-Machine-Id: machine-1\r\n"
        "Connection: close\r\n\r\n"
    ).encode() + body
    with socket.create_connection(("127.0.0.1", srv.port), timeout=10) as sock:
        sock.sendall(req)
        data = b""
        while True:
            chunk = sock.recv(4096)
            if not chunk:
                break
            data += chunk
    assert b" 411 " in data.splitlines()[0]
    assert b"length_required" in data


def test_truncated_body_rejected_400(srv: _Server) -> None:
    body = _encode(_report_dict())
    declared = len(body) + 100  # 실제보다 크게 선언 → EOF로 truncated
    req = (
        f"POST {FRESHNESS_ENDPOINT_PATH} HTTP/1.1\r\nHost: 127.0.0.1\r\n"
        "Content-Type: application/json\r\n"
        f"Authorization: Bearer {TOKEN}\r\n"
        "X-Machine-Id: machine-1\r\n"
        f"Content-Length: {declared}\r\n"
        "Connection: close\r\n\r\n"
    ).encode() + body
    with socket.create_connection(("127.0.0.1", srv.port), timeout=10) as sock:
        sock.sendall(req)
        sock.shutdown(socket.SHUT_WR)  # body 절단 — EOF
        data = b""
        while True:
            chunk = sock.recv(4096)
            if not chunk:
                break
            data += chunk
    assert b" 400 " in data.splitlines()[0]
    assert b"truncated_body" in data
    assert srv.store.calls == []


def test_storage_failure_is_503(srv: _Server) -> None:
    srv.store.fail = True
    status, payload = srv.post_freshness(_encode(_report_dict()))
    assert status == 503
    assert payload["error"] == "storage_unavailable"


def test_wrong_path_is_404(srv: _Server) -> None:
    conn = http.client.HTTPConnection("127.0.0.1", srv.port, timeout=10)
    try:
        conn.request(
            "POST", "/internal/raw-archive/freshness-reportx",
            body=b"{}",
            headers={
                "Content-Type": "application/json",
                "Authorization": f"Bearer {TOKEN}",
                "X-Machine-Id": "machine-1",
            },
        )
        resp = conn.getresponse()
        assert resp.status == 404
        resp.read()
    finally:
        conn.close()


# ---------------------------------------------------------------- slot 독립성

def test_freshness_processed_when_upload_slots_saturated(srv: _Server) -> None:
    """4개 upload slot을 전부 점유해도 freshness는 독립 slot으로 처리된다 (§8.3)."""
    # upload slot 전부를 직접 점유해 대용량 업로드 동시 진행 상황을 결정적으로 모사.
    acquired = [srv.server._slots.acquire(blocking=False) for _ in range(4)]
    assert all(acquired)
    assert srv.server._slots.acquire(blocking=False) is False  # 정말 포화
    try:
        status, payload = srv.post_freshness(_encode(_report_dict()))
        assert status == 200
        assert payload["status"] == "accepted"
    finally:
        for _ in range(4):
            srv.server._slots.release()


def test_freshness_slots_exhausted_returns_503(tmp_path: Path) -> None:
    server = _Server(tmp_path, max_concurrent_freshness=2)
    try:
        acquired = [server.server._freshness_slots.acquire(blocking=False) for _ in range(2)]
        assert all(acquired)
        try:
            status, payload = server.post_freshness(_encode(_report_dict()))
            assert status == 503
            assert payload["error"] == "busy"
        finally:
            for _ in range(2):
                server.server._freshness_slots.release()
    finally:
        server.close()


def test_upload_endpoint_still_works_after_freshness(srv: _Server) -> None:
    """additive 회귀: 기존 upload 경로는 freshness 추가와 무관하게 동작한다."""
    body = b"upload-bytes\n" * 10
    conn = http.client.HTTPConnection("127.0.0.1", srv.port, timeout=10)
    try:
        conn.request(
            "POST", ENDPOINT_PATH, body=body,
            headers={
                "Content-Type": "application/octet-stream",
                "Authorization": f"Bearer {TOKEN}",
                "X-Provider": "claude",
                "X-Machine-Id": "machine-1",
                "X-Source-Id": "locator-1",
                "X-Content-Sha256": sha256_hex(body),
                "X-Content-Length": str(len(body)),
            },
        )
        resp = conn.getresponse()
        # fake store는 intent 프로토콜을 구현하지 않으므로 저장 실패(503)가
        # 정상 — 중요한 것은 freshness 추가 후에도 upload 경로가 라우팅되고
        # 인증·검증을 거쳐 저장 단계까지 도달한다는 것이다.
        assert resp.status in (200, 201, 503)
        resp.read()
    finally:
        conn.close()


# ---------------------------------------------------------------- privacy

def test_machine_id_and_body_never_in_logs(srv: _Server, caplog: pytest.LogCaptureFixture) -> None:
    report = _report_dict()
    report["unknowns"] = [_BODY_MARKER]
    report["extra_secret_key"] = "zz"  # unknown key reject 유도
    with caplog.at_level(logging.INFO):
        status, _ = srv.post_freshness(_encode(report), machine_id=_MACHINE_MARKER)
    assert status == 400
    for record in caplog.records:
        rendered = record.getMessage()
        assert _MACHINE_MARKER not in rendered
        assert _BODY_MARKER not in rendered
        assert TOKEN not in rendered


def test_rejected_error_tokens_are_safe_fixed_tokens(srv: _Server) -> None:
    report = _report_dict()
    report["evil key with spaces\n"] = 1
    status, payload = srv.post_freshness(_encode(report))
    assert status == 400
    error = payload["error"]
    assert error == error.lower()
    assert " " not in error and "\n" not in error
