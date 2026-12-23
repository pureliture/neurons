"""원문 보관소 테스트.

단위 테스트는 수집기가 저장소에 무엇을 넘기는지만 확인한다. 개정번호 계산 같은 실제
불변식은 PostgreSQL 구현 한 곳에만 있으므로 그 부분은 `ATLAS_TEST_PG_DSN` 이 있을 때
실제 DB 로 검증한다(없으면 skip).
"""

from __future__ import annotations

import hashlib
import hmac
import http.server
import io
import os
import socket
import threading
import urllib.parse
from datetime import datetime, timezone, tzinfo
from pathlib import Path

import pytest

from agent_knowledge.raw_archive import (
    DEFAULT_MAX_FILE_BYTES,
    DEFAULT_MEDIA_TYPE,
    KNOWN_PROVIDERS,
    AGGREGATE_EVENT_INDEX_MIGRATION_SQL,
    PROVIDER_CONSTRAINT_MIGRATION_SQL,
    RAW_COMPLETION_MIGRATION_SQL,
    SCHEMA_SQL,
    SNAPSHOT_RECORDED_AT_MIGRATION_SQL,
    ArchiveStore,
    CollectOutcome,
    CollectorError,
    IntentKey,
    RawArchiveError,
    RawObject,
    RecordResult,
    S3ObjectStore,
    source_fingerprint,
    SourceIdentity,
    SourceSnapshot,
    STREAM_CHUNK_BYTES,
    collect,
    ingest_raw_archive_file,
    object_key,
    sha256_hex,
)

FIXED_NOW = datetime(2026, 12, 3, 1, 0, tzinfo=timezone.utc)


def _identity(provider: str = "claude", path: str = ".claude/projects/p/s1.jsonl") -> SourceIdentity:
    return SourceIdentity(provider=provider, machine_id="test-machine", source_path=path)


# ---------------------------------------------------------------- 값 객체


def test_object_key_fans_out_by_first_two_chars() -> None:
    digest = "ab" + "0" * 62
    assert object_key(digest) == f"raw/sha256/ab/{digest}"


@pytest.mark.parametrize("bad", ["", "XYZ", "a" * 63, "A" * 64, "g" * 64])
def test_object_key_rejects_non_sha256(bad: str) -> None:
    with pytest.raises(RawArchiveError):
        object_key(bad)


def test_unknown_provider_is_rejected() -> None:
    with pytest.raises(RawArchiveError):
        SourceIdentity(provider="not-a-provider", machine_id="m", source_path="x")


@pytest.mark.parametrize("provider", ["omp", "devin"])
def test_new_providers_are_known_and_accepted(provider: str) -> None:
    assert provider in KNOWN_PROVIDERS
    identity = SourceIdentity(provider=provider, machine_id="m", source_path="x")
    assert identity.provider == provider
    key = IntentKey(
        machine_id="m", provider=provider, source_id="s", content_sha256="a" * 64
    )
    assert key.provider == provider


def test_known_providers_include_omp_and_devin() -> None:
    assert {"omp", "devin"} <= KNOWN_PROVIDERS
    assert len(KNOWN_PROVIDERS) == 10


def test_intent_key_rejects_unknown_provider() -> None:
    with pytest.raises(RawArchiveError):
        IntentKey(
            machine_id="m",
            provider="not-a-provider",
            source_id="s",
            content_sha256="a" * 64,
        )


def test_schema_and_provider_migration_include_new_providers() -> None:
    for sql in (SCHEMA_SQL, PROVIDER_CONSTRAINT_MIGRATION_SQL):
        assert "'omp'" in sql
        assert "'devin'" in sql
    assert (
        "DROP CONSTRAINT IF EXISTS source_file_provider_check"
        in PROVIDER_CONSTRAINT_MIGRATION_SQL
    )
    assert (
        "ADD CONSTRAINT source_file_provider_check"
        in PROVIDER_CONSTRAINT_MIGRATION_SQL
    )
    assert (
        "DROP CONSTRAINT IF EXISTS raw_archive_intent_provider_check"
        in PROVIDER_CONSTRAINT_MIGRATION_SQL
    )
    assert (
        "ADD CONSTRAINT raw_archive_intent_provider_check"
        in PROVIDER_CONSTRAINT_MIGRATION_SQL
    )


def test_snapshot_recorded_at_schema_and_migration_are_idempotent() -> None:
    assert "recorded_at    timestamptz" in SCHEMA_SQL
    assert "source_snapshot_by_recorded_at" not in SCHEMA_SQL
    assert "raw_object_by_first_stored_at" in SCHEMA_SQL
    assert "raw_archive_intent_by_created_at" in SCHEMA_SQL
    assert "CREATE TABLE IF NOT EXISTS raw_archive_completion" in SCHEMA_SQL
    assert "raw_archive_completion_by_recorded_at" in SCHEMA_SQL
    assert "ADD COLUMN IF NOT EXISTS recorded_at" in SNAPSHOT_RECORDED_AT_MIGRATION_SQL
    assert "CREATE INDEX IF NOT EXISTS source_snapshot_by_recorded_at" in (
        SNAPSHOT_RECORDED_AT_MIGRATION_SQL
    )
    assert "CREATE INDEX IF NOT EXISTS raw_object_by_first_stored_at" in (
        AGGREGATE_EVENT_INDEX_MIGRATION_SQL
    )
    assert "CREATE INDEX IF NOT EXISTS raw_archive_intent_by_created_at" in (
        AGGREGATE_EVENT_INDEX_MIGRATION_SQL
    )
    assert "CREATE TABLE IF NOT EXISTS raw_archive_completion" in RAW_COMPLETION_MIGRATION_SQL
    assert "CREATE INDEX IF NOT EXISTS raw_archive_completion_by_recorded_at" in (
        RAW_COMPLETION_MIGRATION_SQL
    )


def test_fingerprint_is_stable_and_path_sensitive() -> None:
    assert _identity(path="a.jsonl").fingerprint == _identity(path="a.jsonl").fingerprint
    assert _identity(path="a.jsonl").fingerprint != _identity(path="b.jsonl").fingerprint


class _NoneOffsetTz(tzinfo):
    """tzinfo는 있으나 utcoffset()이 None인 경계값. naive와 같다."""

    def utcoffset(self, dt):  # noqa: ANN001
        return None

    def dst(self, dt):  # noqa: ANN001
        return None

    def tzname(self, dt):  # noqa: ANN001
        return None


def test_snapshot_rejects_tzinfo_with_none_utcoffset() -> None:
    bad = datetime(2026, 12, 3, 1, 0, tzinfo=_NoneOffsetTz())
    with pytest.raises(RawArchiveError, match="observed_at"):
        SourceSnapshot(
            identity=_identity(), content_sha256="ab" * 32, size_bytes=len(b"x"),
            observed_at=bad, revision=1,
        )
    with pytest.raises(RawArchiveError, match="modified_at"):
        SourceSnapshot(
            identity=_identity(), content_sha256="ab" * 32, size_bytes=len(b"x"),
            observed_at=FIXED_NOW, revision=1, modified_at=bad,
        )


def test_fingerprint_rejects_undecodable_source_path() -> None:
    undecodable = os.fsdecode(b"bad\xff.jsonl")
    with pytest.raises(RawArchiveError):
        source_fingerprint("claude", "m1", undecodable)


def test_snapshot_rejects_negative_size_and_naive_time() -> None:
    with pytest.raises(RawArchiveError):
        RawObject("a" * 64, -1)
    naive = datetime(2026, 12, 3, 1, 0)
    with pytest.raises(RawArchiveError):
        SourceSnapshot(identity=_identity(), content_sha256="a" * 64, size_bytes=1,
                       observed_at=naive, revision=1)
    with pytest.raises(RawArchiveError):
        SourceSnapshot(identity=_identity(), content_sha256="a" * 64, size_bytes=1,
                       observed_at=FIXED_NOW, revision=1, modified_at=naive)


# ---------------------------------------------------------------- S3 클라이언트


class _Handler(http.server.BaseHTTPRequestHandler):
    recorded: list[dict] = []
    canned: dict[str, int] = {}
    queued: dict[str, list[int]] = {}
    get_bodies: list[bytes] = []
    put_bodies: list[bytes] = []
    head_headers: dict[str, str] = {}
    drop_put: bool = False
    def _handle(self, method: str) -> None:
        length = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(length) if length else b""
        type(self).recorded.append(
            {
                "method": method,
                "path": self.path,
                "headers": {k.lower(): v for k, v in self.headers.items()},
                "body": body,
            }
        )
        if method == "PUT" and type(self).drop_put:
            self.close_connection = True
            try:
                self.connection.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            self.connection.close()
            return
        queued = type(self).queued.get(method)
        status = queued.pop(0) if queued else type(self).canned.get(method, 200)
        response_body = b""
        if method == "GET" and type(self).get_bodies:
            response_body = type(self).get_bodies.pop(0)
        if method == "PUT" and type(self).put_bodies:
            response_body = type(self).put_bodies.pop(0)
        self.send_response(status)
        response_headers = dict(type(self).head_headers) if method == "HEAD" else {}
        if not any(name.lower() == "content-length" for name in response_headers):
            response_headers["Content-Length"] = str(len(response_body))
        for name, value in response_headers.items():
            self.send_header(name, value)
        self.end_headers()
        if response_body:
            self.wfile.write(response_body)

    def do_PUT(self) -> None:  # noqa: N802
        self._handle("PUT")

    def do_GET(self) -> None:  # noqa: N802
        self._handle("GET")

    def do_HEAD(self) -> None:  # noqa: N802
        self._handle("HEAD")

    def log_message(self, fmt: str, *args) -> None:
        return


@pytest.fixture()
def fake_s3():
    _Handler.recorded = []
    _Handler.canned = {}
    _Handler.queued = {}
    _Handler.drop_put = False
    _Handler.get_bodies = []
    _Handler.put_bodies = []
    _Handler.head_headers = {}
    server = http.server.HTTPServer(("127.0.0.1", 0), _Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        yield server, _Handler
    finally:
        server.shutdown()
        server.server_close()


def _client(server) -> S3ObjectStore:
    return S3ObjectStore(
        endpoint=f"http://127.0.0.1:{server.server_port}",
        bucket="raw-archive",
        access_key="AK",
        secret_key="SK",
    )

def _reference_canonical_query(pairs: list[tuple[str, str]]) -> str:
    """테스트 독립 참조: RFC3986 인코딩 후 키·값 정렬, 빈 값은 `k=`."""
    encoded = sorted(
        (
            urllib.parse.quote(k, safe="-_.~"),
            urllib.parse.quote(v, safe="-_.~"),
        )
        for k, v in pairs
    )
    return "&".join(f"{k}={v}" for k, v in encoded)


def _reference_signature(call: dict) -> str:
    """기록된 요청에서 Authorization 서명을 AWS 규칙으로 독립 재계산한다."""
    headers = call["headers"]
    auth_parts = dict(
        part.strip().split("=", 1)
        for part in headers["authorization"].split(" ", 1)[1].split(", ")
    )
    signed_names = auth_parts["SignedHeaders"].split(";")
    parsed = urllib.parse.urlsplit(call["path"])
    pairs = urllib.parse.parse_qsl(parsed.query, keep_blank_values=True)
    canonical = "\n".join(
        [
            call["method"],
            parsed.path,
            _reference_canonical_query(pairs),
            "".join(f"{n}:{headers[n].strip()}\n" for n in signed_names),
            ";".join(signed_names),
            headers["x-amz-content-sha256"],
        ]
    )
    amz_date = headers["x-amz-date"]
    date_stamp = amz_date[:8]
    scope = f"{date_stamp}/us-east-1/s3/aws4_request"
    to_sign = "\n".join(
        [
            "AWS4-HMAC-SHA256",
            amz_date,
            scope,
            hashlib.sha256(canonical.encode()).hexdigest(),
        ]
    )
    key = ("AWS4SK").encode()
    for part in (date_stamp, "us-east-1", "s3", "aws4_request"):
        key = hmac.new(key, part.encode(), hashlib.sha256).digest()
    return hmac.new(key, to_sign.encode(), hashlib.sha256).hexdigest()


def _assert_signature_matches_reference(call: dict) -> None:
    auth_parts = dict(
        part.strip().split("=", 1)
        for part in call["headers"]["authorization"].split(" ", 1)[1].split(", ")
    )
    assert auth_parts["Signature"] == _reference_signature(call)


def _list_xml(
    *,
    truncated: bool,
    token: str = "",
    keys: tuple[str, ...] = (),
    namespace: str = "http://s3.amazonaws.com/doc/2009-10-26/",
) -> bytes:
    from xml.sax.saxutils import escape

    contents = "".join(
        f"<Contents><Key>{escape(k)}</Key><Size>3</Size>"
        "<LastModified>2026-12-03T01:00:00Z</LastModified></Contents>"
        for k in keys
    )
    token_xml = f"<NextContinuationToken>{escape(token)}</NextContinuationToken>" if token else ""
    return (
        '<?xml version="1.0" encoding="UTF-8"?>'
        f'<ListBucketResult xmlns="{namespace}">'
        f"<IsTruncated>{str(truncated).lower()}</IsTruncated>{token_xml}{contents}"
        "</ListBucketResult>"
    ).encode()


def test_canonical_query_sorts_encodes_and_keeps_empty_values() -> None:
    pairs = [("b", "2"), ("a", ""), ("b", "1"), ("a", "x y/z=")]
    assert S3ObjectStore._canonical_query(pairs) == _reference_canonical_query(pairs)
    assert S3ObjectStore._canonical_query(pairs) == "a=&a=x%20y%2Fz%3D&b=1&b=2"
    assert S3ObjectStore._canonical_query(None) == ""


def test_s3_list_sigv4_matches_reference_and_encodes_continuation_token(fake_s3) -> None:
    server, handler = fake_s3
    token = "tok=/+ a&b=c~d"
    handler.get_bodies = [
        _list_xml(truncated=True, token=token),
        _list_xml(truncated=False, keys=("raw/sha256/ab/abcd",)),
    ]
    found = _client(server).list_objects()
    assert [o.key for o in found] == ["raw/sha256/ab/abcd"]
    assert len(handler.recorded) == 2
    expected = [
        _reference_canonical_query(
            [("list-type", "2"), ("prefix", "raw/sha256/"), ("max-keys", "1000")]
        ),
        _reference_canonical_query(
            [
                ("list-type", "2"),
                ("prefix", "raw/sha256/"),
                ("max-keys", "1000"),
                ("continuation-token", token),
            ]
        ),
    ]
    assert expected[0] == "list-type=2&max-keys=1000&prefix=raw%2Fsha256%2F"
    for call, expected_query in zip(handler.recorded, expected, strict=True):
        assert call["method"] == "GET"
        assert call["path"] == f"/raw-archive?{expected_query}"
        if "continuation-token" in expected_query:
            assert "tok%3D%2F%2B%20a%26b%3Dc~d" in call["path"]
        _assert_signature_matches_reference(call)


@pytest.mark.parametrize(
    "namespace",
    [
        "http://s3.amazonaws.com/doc/2006-03-01/",
        "http://s3.amazonaws.com/doc/2009-10-26/",
    ],
)
def test_s3_list_parses_regardless_of_namespace(fake_s3, namespace: str) -> None:
    server, handler = fake_s3
    keys = ("raw/sha256/ab/abcd", "raw/sha256/cd/1234")
    handler.get_bodies = [_list_xml(truncated=False, keys=keys, namespace=namespace)]
    found = _client(server).list_objects()
    assert [o.key for o in found] == list(keys)
    assert [o.size_bytes for o in found] == [3, 3]
    expected_lm = datetime(2026, 12, 3, 1, 0, tzinfo=timezone.utc)
    assert [o.last_modified for o in found] == [expected_lm, expected_lm]


def test_s3_list_paginates_full_page_then_continuation(fake_s3) -> None:
    server, handler = fake_s3
    ns = "http://s3.amazonaws.com/doc/2006-03-01/"
    first_page = tuple(f"raw/sha256/ab/{i:064d}" for i in range(1000))
    second_page = ("raw/sha256/zz/last1", "raw/sha256/zz/last2")
    handler.get_bodies = [
        _list_xml(truncated=True, token="next-page", keys=first_page, namespace=ns),
        _list_xml(truncated=False, keys=second_page, namespace=ns),
    ]
    found = _client(server).list_objects()
    assert len(found) == 1002
    assert [o.key for o in found[:2]] == list(first_page[:2])
    assert [o.key for o in found[-2:]] == list(second_page)
    assert len(handler.recorded) == 2
    assert "max-keys=1000" in handler.recorded[0]["path"]
    assert "continuation-token=next-page" in handler.recorded[1]["path"]


def test_s3_list_malformed_xml_raises_parse_error(fake_s3) -> None:
    import xml.etree.ElementTree as ET

    server, handler = fake_s3
    handler.get_bodies = [b"<ListBucketResult><Contents>"]
    with pytest.raises(ET.ParseError):
        _client(server).list_objects()


def test_s3_put_get_head_signatures_match_reference(fake_s3) -> None:
    server, handler = fake_s3
    handler.canned = {"HEAD": 404, "PUT": 200, "GET": 200}
    client = _client(server)
    assert client.put_if_absent("raw/sha256/ab/abcd", b"hello") is True
    assert client.get("raw/sha256/ab/abcd") == b""
    handler.canned = {"HEAD": 200}
    assert client.exists("raw/sha256/ab/abcd") is True
    by_method = {c["method"]: c for c in handler.recorded}
    assert set(by_method) == {"HEAD", "PUT", "GET"}
    for call in by_method.values():
        assert "?" not in call["path"]
        _assert_signature_matches_reference(call)


def test_s3_put_uses_conditional_header_and_sigv4(fake_s3) -> None:
    server, handler = fake_s3
    handler.canned = {"HEAD": 404}
    assert _client(server).put_if_absent("raw/sha256/ab/abcd", b"hello") is True
    assert [c["method"] for c in handler.recorded] == ["HEAD", "PUT"]
    call = handler.recorded[-1]
    assert call["method"] == "PUT"
    assert call["path"] == "/raw-archive/raw/sha256/ab/abcd"
    assert call["headers"]["if-none-match"] == "*"
    assert call["headers"]["content-type"] == DEFAULT_MEDIA_TYPE
    auth = call["headers"]["authorization"]
    assert auth.startswith("AWS4-HMAC-SHA256 Credential=AK/")
    assert "SignedHeaders=content-type;host;if-none-match;x-amz-content-sha256;x-amz-date" in auth
    assert call["headers"]["x-amz-content-sha256"] == hashlib.sha256(b"hello").hexdigest()
    assert call["body"] == b"hello"


def test_s3_ensure_bucket_tolerates_existing(fake_s3) -> None:
    server, handler = fake_s3
    handler.canned = {"HEAD": 404, "PUT": 409}
    handler.put_bodies = [
        b'<?xml version="1.0" encoding="UTF-8"?>'
        b"<Error><Code>BucketAlreadyOwnedByYou</Code></Error>"
    ]
    _client(server).ensure_bucket()  # 예외가 나지 않아야 한다
    assert [c["method"] for c in handler.recorded] == ["HEAD", "PUT"]


def test_s3_ensure_bucket_rejects_bucket_owned_by_another(fake_s3) -> None:
    server, handler = fake_s3
    handler.canned = {"HEAD": 404, "PUT": 409}
    handler.put_bodies = [
        b'<?xml version="1.0" encoding="UTF-8"?>'
        b"<Error><Code>BucketAlreadyExists</Code></Error>"
    ]
    with pytest.raises(RawArchiveError, match="BucketAlreadyExists"):
        _client(server).ensure_bucket()


def test_s3_ensure_bucket_sends_location_constraint_outside_us_east_1(fake_s3) -> None:
    server, handler = fake_s3
    handler.canned = {"HEAD": 404, "PUT": 200}
    client = S3ObjectStore(
        endpoint=f"http://127.0.0.1:{server.server_port}",
        bucket="raw-archive",
        access_key="AK",
        secret_key="SK",
        region="us-west-2",
    )
    client.ensure_bucket()
    put = handler.recorded[-1]
    assert put["method"] == "PUT"
    assert b"<LocationConstraint>us-west-2</LocationConstraint>" in put["body"]
    assert put["headers"]["x-amz-content-sha256"] == hashlib.sha256(put["body"]).hexdigest()
    assert put["headers"]["content-length"] == str(len(put["body"]))


def test_s3_ensure_bucket_empty_body_in_us_east_1(fake_s3) -> None:
    server, handler = fake_s3
    handler.canned = {"HEAD": 404, "PUT": 200}
    _client(server).ensure_bucket()
    put = handler.recorded[-1]
    assert put["method"] == "PUT"
    assert put["body"] == b""
    assert put["headers"]["content-length"] == "0"


def test_s3_ensure_bucket_skips_put_when_head_200(fake_s3) -> None:
    server, handler = fake_s3
    handler.canned = {"HEAD": 200}
    _client(server).ensure_bucket()
    assert [c["method"] for c in handler.recorded] == ["HEAD"]


def test_s3_ensure_bucket_raises_on_unexpected_head_status(fake_s3) -> None:
    server, handler = fake_s3
    handler.canned = {"HEAD": 403}
    with pytest.raises(RawArchiveError):
        _client(server).ensure_bucket()
    assert [c["method"] for c in handler.recorded] == ["HEAD"]


def test_s3_precondition_failure_means_already_present(fake_s3) -> None:
    server, handler = fake_s3
    handler.queued = {"HEAD": [404, 200]}
    handler.canned = {"PUT": 412}
    assert _client(server).put_if_absent("k", b"x") is False
    assert [c["method"] for c in handler.recorded] == ["HEAD", "PUT", "HEAD"]


def test_s3_precondition_failure_unconfirmed_raises(fake_s3) -> None:
    server, handler = fake_s3
    handler.canned = {"HEAD": 404, "PUT": 412}
    with pytest.raises(RawArchiveError, match="412"):
        _client(server).put_if_absent("k", b"x")
    assert [c["method"] for c in handler.recorded] == ["HEAD", "PUT", "HEAD"]


def test_s3_put_if_absent_existing_object_skips_put_large_body(fake_s3) -> None:
    server, handler = fake_s3
    handler.canned = {"HEAD": 200}
    large = b"x" * (12 * 1024 * 1024)
    assert _client(server).put_if_absent("k", large) is False
    assert [c["method"] for c in handler.recorded] == ["HEAD"]


def test_s3_put_if_absent_absent_puts_once(fake_s3) -> None:
    server, handler = fake_s3
    handler.canned = {"HEAD": 404, "PUT": 200}
    assert _client(server).put_if_absent("k", b"hello") is True
    assert [c["method"] for c in handler.recorded] == ["HEAD", "PUT"]
    assert handler.recorded[-1]["body"] == b"hello"


def test_s3_put_if_absent_put_connection_error_recovers_via_head(fake_s3) -> None:
    server, handler = fake_s3
    handler.queued = {"HEAD": [404, 200]}
    handler.drop_put = True
    large = b"y" * (12 * 1024 * 1024)
    assert _client(server).put_if_absent("k", large) is False
    assert [c["method"] for c in handler.recorded] == ["HEAD", "PUT", "HEAD"]


def test_s3_put_if_absent_put_connection_error_propagates_when_absent(fake_s3) -> None:
    server, handler = fake_s3
    handler.queued = {"HEAD": [404, 404]}
    handler.drop_put = True
    with pytest.raises(RawArchiveError):
        _client(server).put_if_absent("k", b"x")
    assert [c["method"] for c in handler.recorded] == ["HEAD", "PUT", "HEAD"]


def test_s3_head_404_absent_and_403_indeterminate(fake_s3) -> None:
    server, handler = fake_s3
    client = _client(server)
    handler.canned = {"HEAD": 404}
    assert client.exists("k") is False
    handler.canned = {"HEAD": 403}
    with pytest.raises(RawArchiveError, match="403"):
        client.exists("k")
    handler.canned = {"HEAD": 200}
    assert client.exists("k") is True


def test_s3_stat_object_reads_size_and_last_modified(fake_s3) -> None:
    import email.utils

    server, handler = fake_s3
    handler.canned = {"HEAD": 200}
    handler.head_headers = {
        "Content-Length": "17",
        "Last-Modified": email.utils.format_datetime(FIXED_NOW, usegmt=True),
    }
    stored = _client(server).stat_object("raw/sha256/ab/abcd")
    assert stored is not None
    assert stored.key == "raw/sha256/ab/abcd"
    assert stored.size_bytes == 17
    assert stored.last_modified == FIXED_NOW


def test_s3_stat_object_404_is_none_and_bad_metadata_fails_closed(fake_s3) -> None:
    server, handler = fake_s3
    client = _client(server)
    handler.canned = {"HEAD": 404}
    assert client.stat_object("k") is None

    handler.canned = {"HEAD": 200}
    handler.head_headers = {"Content-Length": "not-a-number"}
    with pytest.raises(RawArchiveError, match="content-length"):
        client.stat_object("k")

    handler.head_headers = {"Content-Length": "-1"}
    with pytest.raises(RawArchiveError, match="content-length"):
        client.stat_object("k")

    handler.head_headers = {"Content-Length": "3", "Last-Modified": "not-a-date"}
    with pytest.raises(RawArchiveError, match="last-modified"):
        client.stat_object("k")

    with pytest.raises(RawArchiveError, match="timeout"):
        client.stat_object("k", timeout_seconds=0)


def _truncated_response_server(*, put: bool):
    class _TruncatedHandler(http.server.BaseHTTPRequestHandler):
        def _reply_truncated(self) -> None:
            self.send_response(200)
            self.send_header("Content-Length", "100")
            self.end_headers()
            self.wfile.write(b"x")
            self.close_connection = True

        def do_GET(self) -> None:  # noqa: N802
            self._reply_truncated()

        def do_HEAD(self) -> None:  # noqa: N802
            self.send_response(404)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def do_PUT(self) -> None:  # noqa: N802
            length = int(self.headers.get("Content-Length") or 0)
            self.rfile.read(length)
            self._reply_truncated()

        def log_message(self, fmt: str, *args) -> None:
            return

    server = http.server.HTTPServer(("127.0.0.1", 0), _TruncatedHandler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


def test_s3_truncated_response_is_archive_error() -> None:
    server = _truncated_response_server(put=False)
    try:
        with pytest.raises(RawArchiveError):
            _client(server).get("k")
    finally:
        server.shutdown()
        server.server_close()


def test_s3_stream_put_truncated_response_is_archive_error() -> None:
    server = _truncated_response_server(put=True)
    try:
        data = b"x" * 100
        with pytest.raises(RawArchiveError):
            _client(server).put_if_absent_stream(
                "k", lambda: io.BytesIO(data),
                size_bytes=len(data), payload_sha256=sha256_hex(data),
            )
    finally:
        server.shutdown()
        server.server_close()

# ---------------------------------------------------------- S3 스트리밍 PUT


class _StatefulS3Handler(http.server.BaseHTTPRequestHandler):
    """객체를 실제로 저장하는 가짜 S3. Content-Length를 다 받지 못한 PUT은 저장하지 않는다."""

    objects: dict[str, bytes] = {}
    recorded: list[dict] = []

    def _key(self) -> str:
        return self.path.split("/", 2)[-1].split("?", 1)[0]

    def _reply(self, status: int) -> None:
        self.send_response(status)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def do_HEAD(self) -> None:  # noqa: N802
        type(self).recorded.append({"method": "HEAD", "path": self.path, "headers": {}})
        self._reply(200 if self._key() in type(self).objects else 404)

    def do_PUT(self) -> None:  # noqa: N802
        length = int(self.headers.get("Content-Length") or 0)
        body = b""
        while len(body) < length:
            chunk = self.rfile.read(min(65536, length - len(body)))
            if not chunk:
                break
            body += chunk
        type(self).recorded.append(
            {"method": "PUT", "path": self.path,
             "headers": {k.lower(): v for k, v in self.headers.items()},
             "complete": len(body) == length}
        )
        if len(body) == length:
            type(self).objects[self._key()] = body
            self._reply(200)
        else:
            self._reply(400)

    def do_DELETE(self) -> None:  # noqa: N802
        type(self).recorded.append({"method": "DELETE", "path": self.path, "headers": {}})
        type(self).objects.pop(self._key(), None)
        self._reply(200)

    def log_message(self, fmt: str, *args) -> None:
        return


@pytest.fixture()
def stateful_s3():
    _StatefulS3Handler.objects = {}
    _StatefulS3Handler.recorded = []
    server = http.server.HTTPServer(("127.0.0.1", 0), _StatefulS3Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        yield server, _StatefulS3Handler
    finally:
        server.shutdown()
        server.server_close()


class _RecordingStream(io.BytesIO):
    def __init__(self, data: bytes) -> None:
        super().__init__(data)
        self.read_sizes: list[int] = []

    def read(self, n: int = -1) -> bytes:
        self.read_sizes.append(n)
        return super().read(n)


def test_s3_stream_put_reads_in_chunks_and_stores_exact_bytes(stateful_s3) -> None:
    server, handler = stateful_s3
    data = bytes(range(256)) * (10 * 1024) + b"tail"
    stream = _RecordingStream(data)
    created = _client(server).put_if_absent_stream(
        "raw/sha256/ab/" + "ab" * 32, lambda: stream,
        size_bytes=len(data), payload_sha256=sha256_hex(data),
    )
    assert created is True
    assert stream.read_sizes and max(stream.read_sizes) <= STREAM_CHUNK_BYTES
    assert len(stream.read_sizes) > 1
    assert [c["method"] for c in handler.recorded] == ["HEAD", "PUT"]
    put = handler.recorded[-1]
    assert put["complete"] is True
    assert put["headers"]["content-length"] == str(len(data))
    assert put["headers"]["x-amz-content-sha256"] == sha256_hex(data)
    assert list(handler.objects.values()) == [data]


def test_s3_stream_put_hash_mismatch_deletes_object(stateful_s3) -> None:
    server, handler = stateful_s3
    data = b"x" * 100
    with pytest.raises(RawArchiveError, match="content_sha256 mismatch"):
        _client(server).put_if_absent_stream(
            "k", lambda: io.BytesIO(data),
            size_bytes=len(data), payload_sha256=sha256_hex(b"different"),
        )
    assert handler.objects == {}
    assert [c["method"] for c in handler.recorded] == ["HEAD", "PUT", "DELETE"]


def test_s3_stream_put_oversized_stream_aborts_without_object(stateful_s3) -> None:
    server, handler = stateful_s3
    with pytest.raises(RawArchiveError, match="exceeds expected size"):
        _client(server).put_if_absent_stream(
            "k", lambda: io.BytesIO(b"x" * 100),
            size_bytes=10, payload_sha256=sha256_hex(b"x" * 10),
        )
    assert handler.objects == {}


def test_s3_stream_put_existing_object_never_opens_stream(stateful_s3) -> None:
    server, handler = stateful_s3
    handler.objects["k"] = b"already there"

    def _boom():
        raise AssertionError("stream must not be opened for an existing object")

    assert _client(server).put_if_absent_stream(
        "k", _boom, size_bytes=3, payload_sha256=sha256_hex(b"new")
    ) is False
    assert [c["method"] for c in handler.recorded] == ["HEAD"]


def test_s3_stream_put_409_confirmed_present_returns_false(fake_s3) -> None:
    server, handler = fake_s3
    handler.queued = {"HEAD": [404, 200]}
    handler.canned = {"PUT": 409}
    data = b"x" * 100
    assert _client(server).put_if_absent_stream(
        "k", lambda: io.BytesIO(data),
        size_bytes=len(data), payload_sha256=sha256_hex(data),
    ) is False
    assert [c["method"] for c in handler.recorded] == ["HEAD", "PUT", "HEAD"]


def test_s3_stream_put_409_unconfirmed_absence_raises(fake_s3) -> None:
    server, handler = fake_s3
    handler.canned = {"HEAD": 404, "PUT": 409}
    data = b"x" * 100
    with pytest.raises(RawArchiveError, match="409"):
        _client(server).put_if_absent_stream(
            "k", lambda: io.BytesIO(data),
            size_bytes=len(data), payload_sha256=sha256_hex(data),
        )
    assert [c["method"] for c in handler.recorded] == ["HEAD", "PUT", "HEAD"]


# ---------------------------------------------------------------- 수집기


class _RecordingObjects:
    def __init__(self) -> None:
        self.put: list[tuple[str, bytes]] = []

    def put_if_absent_stream(self, key, open_stream, *, size_bytes, payload_sha256,
                             media_type=DEFAULT_MEDIA_TYPE) -> bool:
        with open_stream() as stream:
            data = stream.read()
        assert len(data) == size_bytes
        assert sha256_hex(data) == payload_sha256
        self.put.append((key, data))
        return True


class _RecordingStore:
    def __init__(self) -> None:
        self.snapshots: list[SourceSnapshot] = []

    def observe_source(self, snapshot: SourceSnapshot) -> RecordResult:
        self.snapshots.append(snapshot)
        return RecordResult(True, True, len(self.snapshots))


def _write(path: Path, data: bytes) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    return path


def test_collect_sends_content_addressed_object_and_snapshot(tmp_path: Path) -> None:
    path = _write(tmp_path / ".claude/projects/p/s1.jsonl", b'{"m":"hi"}\n')
    objects = _RecordingObjects()
    store = _RecordingStore()

    outcome: CollectOutcome = collect(
        files=[("claude", path)], objects=objects, store=store,
        machine_id="m1", home=tmp_path, now=FIXED_NOW,
    )

    data = path.read_bytes()
    assert outcome.observed == 1
    assert outcome.objects_created == 1
    assert outcome.snapshots_created == 1
    assert objects.put == [(object_key(sha256_hex(data)), data)]
    snap = store.snapshots[0]
    assert snap.content_sha256 == sha256_hex(data)
    assert snap.identity.source_path == ".claude/projects/p/s1.jsonl"
    assert snap.identity.session_hint == "s1"
    assert snap.modified_at is not None and snap.modified_at.tzinfo is not None


def test_source_file_is_not_modified(tmp_path: Path) -> None:
    path = _write(tmp_path / ".claude/projects/p/s1.jsonl", b"keep me\n")
    before = (path.read_bytes(), path.stat().st_mtime_ns)
    collect(files=[("claude", path)], objects=_RecordingObjects(), store=_RecordingStore(),
            machine_id="m1", home=tmp_path, now=FIXED_NOW)
    assert (path.read_bytes(), path.stat().st_mtime_ns) == before


def test_oversized_file_is_rejected_without_upload(tmp_path: Path) -> None:
    path = _write(tmp_path / ".claude/projects/p/s1.jsonl", b"x" * 2048)
    objects = _RecordingObjects()
    outcome = collect(files=[("claude", path)], objects=objects, store=_RecordingStore(),
                      machine_id="m1", home=tmp_path, now=FIXED_NOW, max_file_bytes=1024)
    assert outcome.failed == 1
    assert objects.put == []
    assert "file too large" in outcome.errors[0][1]


def test_collector_error_is_raised_in_strict_mode(tmp_path: Path) -> None:
    path = _write(tmp_path / ".claude/projects/p/s1.jsonl", b"x" * 2048)
    with pytest.raises(CollectorError):
        collect(files=[("claude", path)], objects=_RecordingObjects(), store=_RecordingStore(),
                machine_id="m1", home=tmp_path, now=FIXED_NOW,
                max_file_bytes=1024, strict=True)


def test_collect_streams_large_file_to_s3(tmp_path: Path, stateful_s3) -> None:
    server, handler = stateful_s3
    data = bytes(range(256)) * (10 * 1024) + b"tail"
    path = _write(tmp_path / ".claude/projects/p/s1.jsonl", data)
    store = _RecordingStore()

    outcome = collect(
        files=[("claude", path)], objects=_client(server), store=store,
        machine_id="m1", home=tmp_path, now=FIXED_NOW,
    )

    digest = sha256_hex(data)
    assert outcome.failed == 0
    assert outcome.objects_created == 1
    assert outcome.bytes_read == len(data)
    assert handler.objects == {object_key(digest): data}
    snap = store.snapshots[0]
    assert snap.content_sha256 == digest and snap.size_bytes == len(data)


def test_collect_aborts_when_read_grows_past_limit(tmp_path: Path, monkeypatch) -> None:
    path = _write(tmp_path / ".claude/projects/p/s1.jsonl", b"small")
    objects = _RecordingObjects()

    def _growing_open(self, mode="rb", *args, **kwargs):  # noqa: ANN001 - Path.open 대체
        return io.BytesIO(b"x" * 4096)

    monkeypatch.setattr(Path, "open", _growing_open)
    outcome = collect(
        files=[("claude", path)], objects=objects, store=_RecordingStore(),
        machine_id="m1", home=tmp_path, now=FIXED_NOW, max_file_bytes=1024,
    )
    assert outcome.failed == 1
    assert objects.put == []
    assert "file too large" in outcome.errors[0][1]


def test_collect_store_failure_is_per_file_error(tmp_path: Path) -> None:
    class _FlakyStore(_RecordingStore):
        def __init__(self) -> None:
            super().__init__()
            self.calls = 0

        def observe_source(self, snapshot: SourceSnapshot) -> RecordResult:
            self.calls += 1
            if self.calls == 1:
                raise RuntimeError("metadata store down")
            return super().observe_source(snapshot)

    first = _write(tmp_path / ".claude/projects/p/s1.jsonl", b"one\n")
    second = _write(tmp_path / ".claude/projects/p/s2.jsonl", b"two\n")
    store = _FlakyStore()
    outcome = collect(
        files=[("claude", first), ("claude", second)], objects=_RecordingObjects(),
        store=store, machine_id="m1", home=tmp_path, now=FIXED_NOW,
    )
    assert outcome.failed == 1
    assert "metadata store down" in outcome.errors[0][1]
    assert outcome.snapshots_created == 1
    assert len(store.snapshots) == 1


def test_collect_undecodable_filename_is_per_file_error(tmp_path: Path) -> None:
    # APFS는 디코딩 불가 파일명을 만들 수 없어, 열거된 경로 문자열만으로 재현한다.
    # 지문 거부(수정 후)가 파일 읽기 전에 일어나야 한다.
    bad = Path(".claude/projects/p") / os.fsdecode(b"bad\xff.jsonl")
    good = _write(tmp_path / ".claude/projects/p/s1.jsonl", b"good\n")
    outcome = collect(
        files=[("claude", bad), ("claude", good)], objects=_RecordingObjects(),
        store=_RecordingStore(), machine_id="m1", home=tmp_path, now=FIXED_NOW,
    )
    assert outcome.failed == 1
    assert outcome.snapshots_created == 1


def test_collect_rejects_now_with_none_utcoffset(tmp_path: Path) -> None:
    path = _write(tmp_path / ".claude/projects/p/s1.jsonl", b"x\n")
    with pytest.raises(CollectorError, match="now"):
        collect(
            files=[("claude", path)], objects=_RecordingObjects(),
            store=_RecordingStore(), machine_id="m1", home=tmp_path,
            now=datetime(2026, 12, 3, 1, 0, tzinfo=_NoneOffsetTz()),
        )


# ---------------------------------------------------------------- PostgreSQL


# 전용 테스트 DB 를 먼저 본다. 공용 제어 DB 는 CREATE 권한이 없어 스키마를 만들 수 없다.
PG_DSN = os.environ.get("ATLAS_TEST_PG_RAW_ARCHIVE_DSN", "") or os.environ.get(
    "ATLAS_TEST_PG_DSN", ""
)
requires_pg = pytest.mark.skipif(not PG_DSN, reason="ATLAS_TEST_PG_DSN not set")


def _can_create_schema() -> bool:
    """테스트 DB 가 스키마 생성 권한을 주는지 확인한다.

    권한이 없다는 사실이 확인될 때만 PG 테스트를 skip 한다. DSN이 설정됐는데
    연결·조회가 실패하면 그대로 전파한다 — 설정된 실행이 조용히 skip으로
    가려지면 안 된다.
    """
    if not PG_DSN:
        return False
    import psycopg

    with psycopg.connect(PG_DSN, connect_timeout=10) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT has_database_privilege(current_database(), 'CREATE')")
            return bool(cur.fetchone()[0])


@pytest.fixture()
def pg_store():
    if not _can_create_schema():
        pytest.skip("test database does not grant CREATE; PG integration tests skipped")
    schema = f"raw_archive_test_{os.getpid()}"
    store = ArchiveStore(PG_DSN, schema=schema)
    store.ensure_schema()
    try:
        yield store
    finally:
        import psycopg

        with psycopg.connect(PG_DSN) as conn:
            with conn.cursor() as cur:
                cur.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
            conn.commit()


def _snap(store: ArchiveStore, content: bytes, *, provider: str = "claude",
          path: str = "p/s.jsonl") -> RecordResult:
    return store.observe_source(
        SourceSnapshot(
            identity=SourceIdentity(provider, "m1", path, "s"),
            content_sha256=sha256_hex(content),
            size_bytes=len(content),
            observed_at=FIXED_NOW,
            revision=1,
        )
    )


@requires_pg
def test_pg_file_returning_to_previous_content_keeps_every_revision(pg_store: ArchiveStore) -> None:
    """A -> B -> A 로 되돌아가도 세 스냅샷이 남아야 한다(리뷰에서 재현된 결함)."""
    assert _snap(pg_store, b"AAA\n").revision == 1
    assert _snap(pg_store, b"BBB\n").revision == 2
    third = _snap(pg_store, b"AAA\n")
    assert third.revision == 3
    assert third.snapshot_created is True

    fingerprint = SourceIdentity("claude", "m1", "p/s.jsonl").fingerprint
    revs = [pg_store.snapshot(fingerprint, r) for r in (1, 2, 3)]
    assert [s.revision for s in revs] == [1, 2, 3]
    assert revs[0].content_sha256 == revs[2].content_sha256 != revs[1].content_sha256


@requires_pg
def test_pg_unchanged_content_does_not_add_revision(pg_store: ArchiveStore) -> None:
    first = _snap(pg_store, b"same\n")
    second = _snap(pg_store, b"same\n")
    assert second.snapshot_created is False
    assert second.revision == first.revision


@requires_pg
def test_pg_snapshot_recorded_at_is_server_write_time(pg_store: ArchiveStore) -> None:
    import psycopg

    before = datetime.now(timezone.utc)
    result = _snap(pg_store, b"recorded-at\n")
    after = datetime.now(timezone.utc)
    assert result.snapshot_created is True

    fingerprint = SourceIdentity("claude", "m1", "p/s.jsonl", "s").fingerprint
    with psycopg.connect(PG_DSN) as conn:
        with conn.cursor() as cur:
            cur.execute(f"SET search_path TO {pg_store.schema}")
            cur.execute(
                "SELECT observed_at, recorded_at FROM source_snapshot "
                "WHERE fingerprint = %s AND revision = %s",
                (fingerprint, result.revision),
            )
            observed_at, recorded_at = cur.fetchone()
    assert observed_at == FIXED_NOW
    assert recorded_at is not None
    assert before <= recorded_at <= after


@requires_pg
def test_pg_client_freshness_insert_then_update_preserves_first_received(
    pg_store: ArchiveStore,
) -> None:
    """latest-only upsert 계약: 첫 insert는 inserted, 재전송은 updated를 반환하고
    first_received_at은 보존하며 received_at만 server clock으로 갱신한다."""
    import psycopg

    checked = datetime(2026, 12, 20, 1, 0, tzinfo=timezone.utc)
    digest = "ab" * 32
    report_json = '{"schema_version":"dendrite_raw_archive_freshness.v1","status":"healthy"}'
    outcome = pg_store.upsert_client_freshness(
        machine_id="pg-test-machine",
        schema_version="dendrite_raw_archive_freshness.v1",
        status="healthy",
        input_state="capture_observed",
        checked_at=checked,
        report_sha256=digest,
        report_json=report_json,
    )
    assert outcome == "inserted"

    digest2 = "cd" * 32
    outcome2 = pg_store.upsert_client_freshness(
        machine_id="pg-test-machine",
        schema_version="dendrite_raw_archive_freshness.v1",
        status="degraded",
        input_state="live_debt_present",
        checked_at=checked,
        report_sha256=digest2,
        report_json=report_json,
    )
    assert outcome2 == "updated"

    with psycopg.connect(PG_DSN) as conn:
        with conn.cursor() as cur:
            cur.execute(f"SET search_path TO {pg_store.schema}")
            cur.execute(
                "SELECT status, input_state, checked_at, first_received_at, received_at, "
                "report_sha256, report FROM raw_archive_client_freshness_latest "
                "WHERE machine_id = %s",
                ("pg-test-machine",),
            )
            row = cur.fetchone()
            cur.execute(
                "SELECT count(*) FROM raw_archive_client_freshness_latest "
                "WHERE machine_id = %s",
                ("pg-test-machine",),
            )
            count = cur.fetchone()[0]
    assert count == 1
    status, input_state, checked_at, first_received_at, received_at, sha, report = row
    assert status == "degraded"
    assert input_state == "live_debt_present"
    assert checked_at == checked
    assert sha == digest2
    assert first_received_at is not None and received_at is not None
    assert received_at >= first_received_at
    assert report["schema_version"] == "dendrite_raw_archive_freshness.v1"


@requires_pg
def test_pg_client_freshness_received_at_is_server_write_time(
    pg_store: ArchiveStore,
) -> None:
    """received_at은 client가 보낸 checked_at이 아니라 server clock이어야 한다."""
    import psycopg

    before = datetime.now(timezone.utc)
    pg_store.upsert_client_freshness(
        machine_id="pg-test-clock",
        schema_version="dendrite_raw_archive_freshness.v1",
        status="stalled",
        input_state="input_observability_unknown",
        checked_at=datetime(2020, 1, 1, tzinfo=timezone.utc),
        report_sha256="ef" * 32,
        report_json='{"status":"stalled"}',
    )
    after = datetime.now(timezone.utc)

    with psycopg.connect(PG_DSN) as conn:
        with conn.cursor() as cur:
            cur.execute(f"SET search_path TO {pg_store.schema}")
            cur.execute(
                "SELECT checked_at, first_received_at, received_at "
                "FROM raw_archive_client_freshness_latest WHERE machine_id = %s",
                ("pg-test-clock",),
            )
            checked_at, first_received_at, received_at = cur.fetchone()
    assert checked_at == datetime(2020, 1, 1, tzinfo=timezone.utc)
    assert before <= received_at <= after
    assert first_received_at == received_at


@requires_pg
def test_pg_client_freshness_rejects_naive_checked_at(pg_store: ArchiveStore) -> None:
    with pytest.raises(RawArchiveError, match="checked_at"):
        pg_store.upsert_client_freshness(
            machine_id="pg-test-naive",
            schema_version="v",
            status="healthy",
            input_state="capture_observed",
            checked_at=datetime(2026, 1, 1),
            report_sha256="ab" * 32,
            report_json="{}",
        )


@requires_pg
def test_pg_client_freshness_concurrent_first_upserts_do_not_fail(
    pg_store: ArchiveStore,
) -> None:
    """같은 machine의 첫 report 두 건이 동시에 도착해도 어느 쪽도 실패하지 않아야 한다.

    SELECT-then-INSERT 구현은 한 트랜잭션을 primary key 충돌로 죽였다. 원자적
    INSERT .. ON CONFLICT로 한쪽은 inserted, 다른 쪽은 updated를 반환한다.
    """
    import threading

    checked = datetime(2026, 12, 20, 1, 0, tzinfo=timezone.utc)

    def _upsert(results: dict, tag: str) -> None:
        try:
            outcome = pg_store.upsert_client_freshness(
                machine_id="pg-test-race",
                schema_version="v",
                status="healthy",
                input_state="capture_observed",
                checked_at=checked,
                report_sha256="ab" * 32,
                report_json="{}",
            )
            results[tag] = outcome
        except Exception as exc:  # noqa: BLE001 - 실패 유형을 결과로 기록한다
            results[tag] = f"error:{type(exc).__name__}"

    for attempt in range(5):
        import psycopg

        with psycopg.connect(PG_DSN) as conn:
            with conn.cursor() as cur:
                cur.execute(f"SET search_path TO {pg_store.schema}")
                cur.execute(
                    "DELETE FROM raw_archive_client_freshness_latest "
                    "WHERE machine_id = %s",
                    ("pg-test-race",),
                )
            conn.commit()

        barrier = threading.Barrier(3)
        results: dict = {}

        def run(tag: str) -> None:
            barrier.wait()
            _upsert(results, tag)

        threads = [threading.Thread(target=run, args=(f"t{i}",)) for i in range(2)]
        for thread in threads:
            thread.start()
        barrier.wait()
        for thread in threads:
            thread.join(timeout=30)

        assert len(results) == 2
        outcomes = sorted(results.values())
        assert outcomes == ["inserted", "updated"], f"attempt {attempt}: {outcomes}"


@requires_pg
def test_pg_client_freshness_machines_are_independent_rows(pg_store: ArchiveStore) -> None:
    import psycopg

    for machine in ("pg-test-a", "pg-test-b"):
        outcome = pg_store.upsert_client_freshness(
            machine_id=machine,
            schema_version="v",
            status="healthy",
            input_state="capture_observed",
            checked_at=datetime(2026, 1, 1, tzinfo=timezone.utc),
            report_sha256="ab" * 32,
            report_json="{}",
        )
        assert outcome == "inserted"
    with psycopg.connect(PG_DSN) as conn:
        with conn.cursor() as cur:
            cur.execute(f"SET search_path TO {pg_store.schema}")
            cur.execute("SELECT count(*) FROM raw_archive_client_freshness_latest")
            count = cur.fetchone()[0]
    assert count == 2


def test_client_freshness_schema_is_additive_latest_only() -> None:
    assert "CREATE TABLE IF NOT EXISTS raw_archive_client_freshness_latest" in SCHEMA_SQL
    assert "machine_id        text PRIMARY KEY" in SCHEMA_SQL
    assert "first_received_at timestamptz NOT NULL" in SCHEMA_SQL
    assert "received_at       timestamptz NOT NULL" in SCHEMA_SQL
    assert "report_sha256" in SCHEMA_SQL
    assert "report            jsonb NOT NULL" in SCHEMA_SQL
    # history 테이블은 초기 범위가 아니다.
    assert "raw_archive_client_freshness_history" not in SCHEMA_SQL


@requires_pg
def test_pg_ensure_schema_adds_recorded_at_to_existing_snapshot_table(pg_store: ArchiveStore) -> None:
    import psycopg

    with psycopg.connect(PG_DSN) as conn:
        with conn.cursor() as cur:
            cur.execute(f"SET search_path TO {pg_store.schema}")
            cur.execute("ALTER TABLE source_snapshot DROP COLUMN recorded_at")
            cur.execute("DROP TABLE IF EXISTS raw_archive_completion")
        conn.commit()

    pg_store.ensure_schema()

    with psycopg.connect(PG_DSN) as conn:
        with conn.cursor() as cur:
            cur.execute(f"SET search_path TO {pg_store.schema}")
            cur.execute(
                "SELECT data_type, is_nullable FROM information_schema.columns "
                "WHERE table_schema = %s AND table_name = 'source_snapshot' "
                "AND column_name = 'recorded_at'",
                (pg_store.schema,),
            )
            row = cur.fetchone()
            cur.execute("SELECT to_regclass('raw_archive_completion') IS NOT NULL")
            completion_exists = cur.fetchone()[0]
    assert row is not None
    assert row[0] == "timestamp with time zone"
    assert row[1] == "YES"
    assert completion_exists is True


@requires_pg
def test_pg_intent_commit_records_immutable_completion_ledger(
    pg_store: ArchiveStore, tmp_path: Path
) -> None:
    """direct observe_source는 ledger만 남기고 intent completion은 남기지 않는다."""
    import psycopg

    _snap(pg_store, b"manual-only\n", path="manual.jsonl")

    data_a = b'{"rev":"a"}\n'
    data_b = b'{"rev":"b"}\n'
    key_a = IntentKey(
        machine_id="m1",
        provider="claude",
        source_id="completion-source",
        content_sha256=sha256_hex(data_a),
    )
    key_b = IntentKey(
        machine_id="m1",
        provider="claude",
        source_id="completion-source",
        content_sha256=sha256_hex(data_b),
    )
    objects = _RecordingObjects()

    def ingest(key: IntentKey, data: bytes, name: str):
        path = tmp_path / name
        path.write_bytes(data)
        return ingest_raw_archive_file(
            key=key,
            path=path,
            size_bytes=len(data),
            objects=objects,
            store=pg_store,
            now=FIXED_NOW,
        )

    first = ingest(key_a, data_a, "a.bin")
    second = ingest(key_b, data_b, "b.bin")
    back = ingest(key_a, data_a, "a-again.bin")
    again = ingest(key_a, data_a, "a-final.bin")
    assert (first.snapshot_created, second.snapshot_created, back.snapshot_created) == (True, True, True)
    assert again.snapshot_created is False

    fingerprint = SourceIdentity("claude", "m1", "completion-source").fingerprint
    with psycopg.connect(PG_DSN) as conn:
        with conn.cursor() as cur:
            cur.execute(f"SET search_path TO {pg_store.schema}")
            cur.execute(
                "SELECT revision, recorded_at IS NOT NULL FROM raw_archive_completion "
                "WHERE fingerprint = %s ORDER BY revision",
                (fingerprint,),
            )
            rows = cur.fetchall()
            cur.execute("SELECT count(*) FROM raw_archive_completion")
            total = cur.fetchone()[0]
    assert rows == [(1, True), (2, True), (3, True)]
    assert total == 3


@requires_pg
def test_pg_rejects_object_attribute_mismatch(pg_store: ArchiveStore) -> None:
    content = b"payload\n"
    _snap(pg_store, content)
    with pytest.raises(RawArchiveError):
        pg_store.observe_source(
            SourceSnapshot(
                identity=_identity(path="other.jsonl"),
                content_sha256=sha256_hex(content),
                size_bytes=len(content) + 1,
                observed_at=FIXED_NOW,
                revision=1,
            )
        )


@requires_pg
def test_pg_schema_rejects_raw_retention_expiry_and_unknown_provider(
    pg_store: ArchiveStore,
) -> None:
    import psycopg

    with psycopg.connect(PG_DSN) as conn:
        with conn.cursor() as cur:
            cur.execute(f"SET search_path TO {pg_store.schema}")
            conn.commit()
            with pytest.raises(psycopg.errors.CheckViolation):
                cur.execute(
                    "INSERT INTO retention_policy (name, tier, max_age_days) "
                    "VALUES ('bad', 'raw_immutable', 30)"
                )
            conn.rollback()
            with pytest.raises(psycopg.errors.CheckViolation):
                cur.execute(
                    "INSERT INTO source_file (fingerprint, provider, machine_id, source_path) "
                    f"VALUES ('{'a' * 64}', 'unknown-cli', 'm', 'p')"
                )
            conn.rollback()


@requires_pg
def test_pg_ensure_schema_migrates_existing_provider_constraints(
    pg_store: ArchiveStore,
) -> None:
    """기존 8종 CHECK로 되돌린 뒤 ensure_schema 재호출 시 omp/devin이 허용되어야 한다."""
    import psycopg

    old_providers = ", ".join(
        f"'{p}'"
        for p in (
            "antigravity",
            "claude",
            "codex",
            "gemini",
            "grok",
            "hermes",
            "opencode",
            "paseo",
        )
    )
    with psycopg.connect(PG_DSN) as conn:
        with conn.cursor() as cur:
            cur.execute(f"SET search_path TO {pg_store.schema}")
            cur.execute(
                "ALTER TABLE source_file "
                "DROP CONSTRAINT IF EXISTS source_file_provider_check"
            )
            cur.execute(
                "ALTER TABLE source_file "
                "ADD CONSTRAINT source_file_provider_check "
                f"CHECK (provider IN ({old_providers}))"
            )
            cur.execute(
                "ALTER TABLE raw_archive_intent "
                "DROP CONSTRAINT IF EXISTS raw_archive_intent_provider_check"
            )
            cur.execute(
                "ALTER TABLE raw_archive_intent "
                "ADD CONSTRAINT raw_archive_intent_provider_check "
                f"CHECK (provider IN ({old_providers}))"
            )
        conn.commit()
        with conn.cursor() as cur:
            cur.execute(f"SET search_path TO {pg_store.schema}")
            with pytest.raises(psycopg.errors.Error):
                cur.execute(
                    "INSERT INTO source_file "
                    "(fingerprint, provider, machine_id, source_path) "
                    f"VALUES ('{'a' * 64}', 'omp', 'm', 'p')"
                )
            conn.rollback()

    pg_store.ensure_schema()

    _snap(pg_store, b"omp\n", provider="omp", path="omp/s.jsonl")
    _snap(pg_store, b"devin\n", provider="devin", path="devin/s.jsonl")

    with psycopg.connect(PG_DSN) as conn:
        with conn.cursor() as cur:
            cur.execute(f"SET search_path TO {pg_store.schema}")
            for provider in ("omp", "devin"):
                content = f"{provider}\n".encode()
                cur.execute(
                    "INSERT INTO raw_archive_intent "
                    "(machine_id, provider, source_id, content_sha256, "
                    "size_bytes, status) "
                    "VALUES (%s, %s, %s, %s, %s, 'pending')",
                    (
                        "m1",
                        provider,
                        f"src-{provider}",
                        sha256_hex(content),
                        len(content),
                    ),
                )
        conn.commit()
        with conn.cursor() as cur:
            cur.execute(f"SET search_path TO {pg_store.schema}")
            with pytest.raises(psycopg.errors.Error):
                cur.execute(
                    "INSERT INTO source_file "
                    "(fingerprint, provider, machine_id, source_path) "
                    f"VALUES ('{'b' * 64}', 'not-a-provider', 'm', 'p')"
                )
            conn.rollback()
            with pytest.raises(psycopg.errors.Error):
                cur.execute(
                    "INSERT INTO raw_archive_intent "
                    "(machine_id, provider, source_id, content_sha256, "
                    "size_bytes, status) "
                    "VALUES ('m1', 'not-a-provider', 'src-bad', %s, %s, 'pending')",
                    (sha256_hex(b"bad\n"), len(b"bad\n")),
                )
            conn.rollback()

def test_discover_rejects_unknown_provider(tmp_path: Path) -> None:
    from agent_knowledge.raw_archive import discover_source_files

    with pytest.raises(RawArchiveError):
        list(discover_source_files(home=tmp_path, providers=["not-a-provider"]))


def test_discover_empty_provider_selection_yields_nothing(tmp_path: Path) -> None:
    from agent_knowledge.raw_archive import discover_source_files

    _write(tmp_path / ".claude" / "projects" / "p" / "s1.jsonl", b"x\n")
    assert list(discover_source_files(home=tmp_path, providers=[])) == []


def test_discover_limit_zero_yields_nothing(tmp_path: Path) -> None:
    from agent_knowledge.raw_archive import discover_source_files

    _write(tmp_path / ".claude" / "projects" / "p" / "s1.jsonl", b"x\n")
    assert list(discover_source_files(home=tmp_path, providers=["claude"], limit=0)) == []


def test_discover_hermes_without_manifest_raises(tmp_path: Path) -> None:
    from agent_knowledge.raw_archive import discover_source_files

    with pytest.raises(RawArchiveError, match="hermes"):
        list(discover_source_files(home=tmp_path, providers=["hermes"]))


def test_discover_passes_hermes_manifest(tmp_path: Path, monkeypatch) -> None:
    import agent_knowledge.couchdb_source.migration_cli as migration_cli
    from agent_knowledge.couchdb_source.hermes_admission import HermesAdmissionManifest
    from agent_knowledge.raw_archive import discover_source_files

    captured: dict = {}

    def _fake_enumerate(provider, root, **kwargs):  # noqa: ANN001
        captured["provider"] = provider
        captured.update(kwargs)
        return []

    monkeypatch.setattr(migration_cli, "enumerate_provider_files", _fake_enumerate)
    manifest = HermesAdmissionManifest(cutoff="2026-11-25T00:00:00Z", entries={})
    assert list(
        discover_source_files(
            home=tmp_path, providers=["hermes"], hermes_manifest=manifest
        )
    ) == []
    assert captured["provider"] == "hermes"
    assert captured["hermes_manifest"] is manifest


def test_connect_closes_connection_when_schema_init_fails(monkeypatch) -> None:
    import psycopg

    closed = False

    class _BadCursor:
        def __enter__(self):
            return self

        def __exit__(self, *args: object) -> None:
            return None

        def execute(self, *args: object, **kwargs: object) -> None:
            raise RuntimeError("set failed")

    class _FakeConn:
        def cursor(self):
            return _BadCursor()

        def commit(self) -> None:
            return None

        def close(self) -> None:
            nonlocal closed
            closed = True

    monkeypatch.setattr(psycopg, "connect", lambda dsn: _FakeConn())
    store = ArchiveStore("dsn", schema="raw_archive")
    with pytest.raises(RuntimeError, match="set failed"):
        store._connect()
    assert closed


def test_collect_error_reason_has_no_absolute_path(tmp_path: Path) -> None:
    gone = tmp_path / ".claude" / "projects" / "p" / "gone.jsonl"
    outcome = collect(
        files=[("claude", gone)], objects=_RecordingObjects(),
        store=_RecordingStore(), machine_id="m1", home=tmp_path, now=FIXED_NOW,
    )
    assert outcome.failed == 1
    assert str(tmp_path) not in outcome.errors[0][0]
    assert str(tmp_path) not in outcome.errors[0][1]


def test_cli_error_output_has_no_absolute_paths(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys
) -> None:
    import agent_knowledge.raw_archive as ra
    from agent_knowledge.raw_archive import main

    _write(tmp_path / ".claude" / "projects" / "p" / "s1.jsonl", b"x\n")
    captured: dict = {}
    _install_collect_main_fakes(monkeypatch, captured)
    absolute = str(tmp_path / ".claude" / "projects" / "p" / "s1.jsonl")

    def _fake_collect(**kwargs: object) -> CollectOutcome:
        return CollectOutcome(
            observed=1, errors=[(absolute, f"stat failed: [Errno 2] '{absolute}'")]
        )

    monkeypatch.setattr(ra, "collect", _fake_collect)
    rc = main(_collect_main_argv(tmp_path))
    out = capsys.readouterr().out
    assert rc == 1
    assert str(tmp_path) not in out
    assert absolute not in out


def test_cli_hermes_without_admission_manifest_fails(tmp_path: Path, capsys) -> None:
    from agent_knowledge.raw_archive import main

    rc = main(["--provider", "hermes", "--machine-id", "m1", "--dry-run", "--home", str(tmp_path)])
    assert rc == 2
    assert "hermes" in capsys.readouterr().err.lower()


# ---------------------------------------------------------------- tombstone


@requires_pg
def test_pg_missing_file_is_recorded_and_cleared_on_return(pg_store: ArchiveStore) -> None:
    """스캔에서 사라진 파일에 소실 시각이 남고, 다시 보이면 지워져야 한다."""
    import psycopg

    content = b"hello\n"
    _snap(pg_store, content, path="gone.jsonl")
    fingerprint = SourceIdentity("claude", "m1", "gone.jsonl").fingerprint

    def missing_since():
        with psycopg.connect(PG_DSN) as conn:
            with conn.cursor() as cur:
                cur.execute(f"SET search_path TO {pg_store.schema}")
                cur.execute("SELECT missing_since FROM source_file WHERE fingerprint = %s",
                            (fingerprint,))
                return cur.fetchone()[0]

    assert missing_since() is None
    marked = pg_store.mark_missing(
        machine_id="m1", providers=["claude"], seen=set(), at=datetime.now(timezone.utc)
    )
    assert marked == 1
    assert missing_since() is not None

    _snap(pg_store, content, path="gone.jsonl")
    assert missing_since() is None


@requires_pg
def test_pg_mark_missing_is_scoped_to_scanned_providers(pg_store: ArchiveStore) -> None:
    """훑지 않은 제공자의 파일은 소실로 표시하면 안 된다."""
    _snap(pg_store, b"a\n", provider="claude", path="a.jsonl")
    _snap(pg_store, b"b\n", provider="codex", path="b.jsonl")

    marked = pg_store.mark_missing(
        machine_id="m1", providers=["claude"], seen=set(), at=datetime.now(timezone.utc)
    )
    assert marked == 1

    import psycopg

    with psycopg.connect(PG_DSN) as conn:
        with conn.cursor() as cur:
            cur.execute(f"SET search_path TO {pg_store.schema}")
            cur.execute("SELECT provider, missing_since IS NULL FROM source_file ORDER BY provider")
            rows = cur.fetchall()
    assert rows == [("claude", False), ("codex", True)]


@requires_pg
def test_pg_mark_missing_ignores_files_observed_after_scan_start(pg_store: ArchiveStore) -> None:
    """스캔 시작 뒤 다시 관측된 파일은 겹치는 다른 스캔이 소실로 표시하면 안 된다."""
    _snap(pg_store, b"a\n", path="a.jsonl")
    fingerprint = SourceIdentity("claude", "m1", "a.jsonl").fingerprint

    before_all = datetime(2020, 1, 1, tzinfo=timezone.utc)
    assert pg_store.mark_missing(
        machine_id="m1", providers=["claude"], seen=set(), at=before_all
    ) == 0

    import psycopg

    with psycopg.connect(PG_DSN) as conn:
        with conn.cursor() as cur:
            cur.execute(f"SET search_path TO {pg_store.schema}")
            cur.execute(
                "SELECT missing_since FROM source_file WHERE fingerprint = %s", (fingerprint,)
            )
            assert cur.fetchone()[0] is None


@requires_pg
def test_pg_mark_missing_clears_seen_files(pg_store: ArchiveStore) -> None:
    """열거됐지만 읽기 실패 등으로 관측되지 않은 파일도 이번 스캔에서 소실을 해제한다."""
    _snap(pg_store, b"a\n", path="a.jsonl")
    fingerprint = SourceIdentity("claude", "m1", "a.jsonl").fingerprint
    now = datetime.now(timezone.utc)
    assert pg_store.mark_missing(
        machine_id="m1", providers=["claude"], seen=set(), at=now
    ) == 1

    assert pg_store.mark_missing(
        machine_id="m1", providers=["claude"], seen={fingerprint}, at=now
    ) == 0

    import psycopg

    with psycopg.connect(PG_DSN) as conn:
        with conn.cursor() as cur:
            cur.execute(f"SET search_path TO {pg_store.schema}")
            cur.execute(
                "SELECT missing_since FROM source_file WHERE fingerprint = %s", (fingerprint,)
            )
            assert cur.fetchone()[0] is None


@requires_pg
def test_pg_schema_name_requiring_quoting_works() -> None:
    """하이픈이 든 스키마명은 식별자로 인용해야 SET/CREATE가 된다."""
    import psycopg

    schema = f"raw-archive-{os.getpid()}"
    store = ArchiveStore(PG_DSN, schema=schema)
    try:
        store.ensure_schema()
        _snap(store, b"a\n", path="a.jsonl")
    finally:
        with psycopg.connect(PG_DSN) as conn:
            conn.autocommit = True
            with conn.cursor() as cur:
                cur.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')


# ---------------------------------------------------------------- CLI


def test_cli_dry_run_lists_files_without_writing(tmp_path: Path, capsys) -> None:
    from agent_knowledge.raw_archive import main

    _write(tmp_path / ".claude" / "projects" / "p" / "s1.jsonl", b"x\n")
    rc = main(["--provider", "claude", "--machine-id", "m1",
               "--home", str(tmp_path), "--dry-run"])
    out = capsys.readouterr().out
    assert rc == 0
    assert "would collect files=1" in out
    assert "claude" in out and "1" in out
    # dry-run 출력에 비공개 경로나 파일명이 남으면 안 된다.
    assert str(tmp_path) not in out
    assert "s1.jsonl" not in out


def test_cli_rejects_missing_configuration(
    tmp_path: Path, capsys, monkeypatch: pytest.MonkeyPatch
) -> None:
    from agent_knowledge.raw_archive import main

    for name in (
        "RAW_ARCHIVE_S3_ENDPOINT",
        "RAW_ARCHIVE_S3_BUCKET",
        "RAW_ARCHIVE_S3_ACCESS_KEY",
        "RAW_ARCHIVE_S3_SECRET_KEY",
        "RAW_ARCHIVE_PG_DSN",
    ):
        monkeypatch.delenv(name, raising=False)
    _write(tmp_path / ".claude" / "projects" / "p" / "s1.jsonl", b"x\n")
    rc = main(["--provider", "claude", "--machine-id", "m1", "--home", str(tmp_path)])
    assert rc == 2
    assert "missing configuration" in capsys.readouterr().err


def test_default_max_file_bytes_is_256_mib() -> None:
    assert DEFAULT_MAX_FILE_BYTES == 256 * 1024 * 1024


def _install_collect_main_fakes(monkeypatch: pytest.MonkeyPatch, captured: dict) -> None:
    import agent_knowledge.raw_archive as ra

    class _FakeS3:
        def __init__(self, *args: object, timeout_seconds: float = 120.0) -> None:
            captured["s3_timeout"] = timeout_seconds

        def ensure_bucket(self) -> None:
            return None

    class _FakeStore:
        def __init__(self, *args: object, **kwargs: object) -> None:
            return None

        def ensure_schema(self) -> None:
            return None

    def _fake_collect(**kwargs: object) -> CollectOutcome:
        captured["collect_kwargs"] = kwargs
        return CollectOutcome()

    monkeypatch.setattr(ra, "S3ObjectStore", _FakeS3)
    monkeypatch.setattr(ra, "ArchiveStore", _FakeStore)
    monkeypatch.setattr(ra, "collect", _fake_collect)
    monkeypatch.setenv("RAW_ARCHIVE_S3_ACCESS_KEY", "ak")
    monkeypatch.setenv("RAW_ARCHIVE_S3_SECRET_KEY", "sk")


def _collect_main_argv(tmp_path: Path, *extra: str) -> list[str]:
    return [
        "--provider", "claude", "--machine-id", "m1", "--home", str(tmp_path),
        "--limit", "1", "--endpoint", "http://s3.invalid", "--bucket", "b",
        "--dsn", "dsn", *extra,
    ]


def test_cli_env_max_file_bytes_and_s3_timeout_are_passed_through(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from agent_knowledge.raw_archive import main

    _write(tmp_path / ".claude" / "projects" / "p" / "s1.jsonl", b"x\n")
    captured: dict = {}
    _install_collect_main_fakes(monkeypatch, captured)
    monkeypatch.setenv("RAW_ARCHIVE_MAX_FILE_BYTES", "12345")
    monkeypatch.setenv("RAW_ARCHIVE_S3_TIMEOUT", "33.5")
    assert main(_collect_main_argv(tmp_path)) == 0
    assert captured["collect_kwargs"]["max_file_bytes"] == 12345
    assert captured["s3_timeout"] == 33.5


def test_cli_flags_override_env_max_file_bytes_and_s3_timeout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from agent_knowledge.raw_archive import main

    _write(tmp_path / ".claude" / "projects" / "p" / "s1.jsonl", b"x\n")
    captured: dict = {}
    _install_collect_main_fakes(monkeypatch, captured)
    monkeypatch.setenv("RAW_ARCHIVE_MAX_FILE_BYTES", "12345")
    monkeypatch.setenv("RAW_ARCHIVE_S3_TIMEOUT", "33.5")
    rc = main(_collect_main_argv(
        tmp_path, "--max-file-bytes", "6789", "--s3-timeout", "12.25"))
    assert rc == 0
    assert captured["collect_kwargs"]["max_file_bytes"] == 6789
    assert captured["s3_timeout"] == 12.25


@pytest.mark.parametrize(
    "extra,message",
    [
        (["--max-file-bytes", "0"], "--max-file-bytes"),
        (["--s3-timeout", "0"], "--s3-timeout"),
        (["--s3-timeout", "-1"], "--s3-timeout"),
    ],
)
def test_cli_rejects_nonpositive_max_file_bytes_and_s3_timeout(
    tmp_path: Path, capsys, extra: list[str], message: str
) -> None:
    from agent_knowledge.raw_archive import main

    _write(tmp_path / ".claude" / "projects" / "p" / "s1.jsonl", b"x\n")
    rc = main(_collect_main_argv(tmp_path, *extra))
    assert rc == 2
    assert message in capsys.readouterr().err
