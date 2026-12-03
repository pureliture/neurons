"""원문 보관소 계약 테스트.

여기서 고정하는 것:

* 파일 1개 = 객체 1개, 키는 내용 해시(같은 바이트는 한 번만 저장)
* 같은 파일이 자라면 스냅샷이 늘고 이전 스냅샷은 남는다
* 원본 파일을 읽기만 한다(수집 후에도 바이트·mtime 그대로)
* 저장 실패는 파일 단위로 모이고, ``strict`` 에서만 전체 중단한다
"""

from __future__ import annotations

import hashlib
import http.server
import threading
from datetime import datetime, timezone
from pathlib import Path

import pytest

from agent_knowledge.raw_archive.collector import collect
from agent_knowledge.raw_archive.discovery import Locator, discover
from agent_knowledge.raw_archive.models import (
    RawArchiveError,
    RawObject,
    SourceIdentity,
    SourceSnapshot,
    object_key,
    sha256_hex,
)
from agent_knowledge.raw_archive.object_store import (
    InMemoryObjectStore,
    ObjectStoreError,
    S3ObjectStore,
)
from agent_knowledge.raw_archive.repository import (
    SCHEMA_SQL,
    InMemoryArchiveRepository,
    RepositoryError,
)

FIXED_NOW = datetime(2026, 12, 3, 1, 0, tzinfo=timezone.utc)


def _identity(provider: str = "claude", path: str = ".claude/projects/p/s1.jsonl") -> SourceIdentity:
    return SourceIdentity(provider=provider, machine_id="test-machine", source_path=path)


# ---------- models ----------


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


def test_source_fingerprint_is_stable_and_path_sensitive() -> None:
    a = _identity(path="a.jsonl")
    b = _identity(path="a.jsonl")
    c = _identity(path="b.jsonl")
    assert a.fingerprint == b.fingerprint
    assert a.fingerprint != c.fingerprint


# ---------- discovery ----------


def test_discovery_matches_patterns_and_skips_symlinks(tmp_path: Path) -> None:
    real = tmp_path / ".claude" / "projects" / "p1"
    real.mkdir(parents=True)
    (real / "s1.jsonl").write_bytes(b'{"a":1}\n')
    (real / "notes.txt").write_text("not a transcript")

    outside = tmp_path / "outside.jsonl"
    outside.write_bytes(b"secret")
    (real / "link.jsonl").symlink_to(outside)

    found = list(
        discover(
            home=tmp_path,
            machine_id="m1",
            locators=[Locator("claude", ".claude/projects/*/*.jsonl")],
        )
    )
    assert [f.path.name for f in found] == ["s1.jsonl"]
    assert found[0].identity.session_hint == "s1"
    assert found[0].identity.source_path == ".claude/projects/p1/s1.jsonl"


def test_discovery_limit_is_honoured(tmp_path: Path) -> None:
    d = tmp_path / ".claude" / "projects" / "p"
    d.mkdir(parents=True)
    for i in range(5):
        (d / f"s{i}.jsonl").write_bytes(b"x")
    found = list(
        discover(
            home=tmp_path,
            machine_id="m1",
            locators=[Locator("claude", ".claude/projects/*/*.jsonl")],
            limit=2,
        )
    )
    assert len(found) == 2


# ---------- collector ----------


def _write(path: Path, data: bytes) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    return path


def test_collect_stores_bytes_once_and_records_snapshot(tmp_path: Path) -> None:
    path = _write(tmp_path / ".claude/projects/p/s1.jsonl", b'{"m":"hi"}\n')
    store = InMemoryObjectStore()
    repo = InMemoryArchiveRepository()

    outcome = collect(
        discovered=list(
            discover(home=tmp_path, machine_id="m1",
                     locators=[Locator("claude", ".claude/projects/*/*.jsonl")])
        ),
        store=store,
        repository=repo,
        now=FIXED_NOW,
    )

    digest = sha256_hex(path.read_bytes())
    assert outcome.observed == 1
    assert outcome.objects_created == 1
    assert outcome.snapshots_created == 1
    assert store.get(object_key(digest)) == path.read_bytes()
    assert len(repo.snapshots) == 1


def test_second_run_skips_unchanged_file(tmp_path: Path) -> None:
    _write(tmp_path / ".claude/projects/p/s1.jsonl", b"one\n")
    locators = [Locator("claude", ".claude/projects/*/*.jsonl")]
    store = InMemoryObjectStore()
    repo = InMemoryArchiveRepository()

    collect(discovered=list(discover(home=tmp_path, machine_id="m1", locators=locators)),
            store=store, repository=repo, now=FIXED_NOW)
    calls_after_first = store.put_calls

    outcome = collect(
        discovered=list(discover(home=tmp_path, machine_id="m1", locators=locators)),
        store=store, repository=repo, now=FIXED_NOW,
    )

    assert outcome.skipped_unchanged == 1
    assert outcome.objects_created == 0
    assert store.put_calls == calls_after_first


def test_growing_file_creates_new_snapshot_and_keeps_old(tmp_path: Path) -> None:
    path = tmp_path / ".claude/projects/p/s1.jsonl"
    _write(path, b"line1\n")
    locators = [Locator("claude", ".claude/projects/*/*.jsonl")]
    store = InMemoryObjectStore()
    repo = InMemoryArchiveRepository()

    collect(discovered=list(discover(home=tmp_path, machine_id="m1", locators=locators)),
            store=store, repository=repo, now=FIXED_NOW)

    _write(path, b"line1\nline2\n")
    outcome = collect(
        discovered=list(discover(home=tmp_path, machine_id="m1", locators=locators)),
        store=store, repository=repo, now=FIXED_NOW,
    )

    assert outcome.snapshots_created == 1
    assert len(repo.snapshots) == 2
    revisions = sorted(s.revision for s in repo.snapshots.values())
    assert revisions == [1, 2]
    # 두 판본 모두 객체로 남아 있다.
    assert len(store.objects) == 2


def test_identical_bytes_in_two_paths_share_one_object(tmp_path: Path) -> None:
    data = b"same-bytes\n"
    _write(tmp_path / ".claude/projects/p/s1.jsonl", data)
    _write(tmp_path / ".claude/projects/p/s2.jsonl", data)
    store = InMemoryObjectStore()
    repo = InMemoryArchiveRepository()

    outcome = collect(
        discovered=list(
            discover(home=tmp_path, machine_id="m1",
                     locators=[Locator("claude", ".claude/projects/*/*.jsonl")])
        ),
        store=store, repository=repo, now=FIXED_NOW,
    )

    assert outcome.observed == 2
    assert outcome.objects_created == 1
    assert outcome.snapshots_created == 2
    assert len(store.objects) == 1


def test_source_file_is_not_modified(tmp_path: Path) -> None:
    path = _write(tmp_path / ".claude/projects/p/s1.jsonl", b"keep me\n")
    before = (path.read_bytes(), path.stat().st_mtime_ns)
    collect(
        discovered=list(
            discover(home=tmp_path, machine_id="m1",
                     locators=[Locator("claude", ".claude/projects/*/*.jsonl")])
        ),
        store=InMemoryObjectStore(), repository=InMemoryArchiveRepository(), now=FIXED_NOW,
    )
    after = (path.read_bytes(), path.stat().st_mtime_ns)
    assert before == after


class _FailingStore:
    def put_if_absent(self, key: str, data: bytes, *, media_type: str = "") -> bool:
        raise ObjectStoreError("boom")

    def get(self, key: str) -> bytes:
        raise ObjectStoreError("boom")

    def exists(self, key: str) -> bool:
        return False


def test_store_failure_is_recorded_per_file(tmp_path: Path) -> None:
    _write(tmp_path / ".claude/projects/p/s1.jsonl", b"a\n")
    _write(tmp_path / ".claude/projects/p/s2.jsonl", b"b\n")

    outcome = collect(
        discovered=list(
            discover(home=tmp_path, machine_id="m1",
                     locators=[Locator("claude", ".claude/projects/*/*.jsonl")])
        ),
        store=_FailingStore(), repository=InMemoryArchiveRepository(), now=FIXED_NOW,
    )

    assert outcome.observed == 2
    assert outcome.failed == 2
    assert outcome.objects_created == 0


def test_strict_mode_stops_on_first_store_failure(tmp_path: Path) -> None:
    _write(tmp_path / ".claude/projects/p/s1.jsonl", b"a\n")
    with pytest.raises(ObjectStoreError):
        collect(
            discovered=list(
                discover(home=tmp_path, machine_id="m1",
                         locators=[Locator("claude", ".claude/projects/*/*.jsonl")])
            ),
            store=_FailingStore(), repository=InMemoryArchiveRepository(),
            now=FIXED_NOW, strict=True,
        )


def test_oversized_file_is_rejected_without_reading(tmp_path: Path) -> None:
    _write(tmp_path / ".claude/projects/p/s1.jsonl", b"x" * 2048)
    store = InMemoryObjectStore()
    outcome = collect(
        discovered=list(
            discover(home=tmp_path, machine_id="m1",
                     locators=[Locator("claude", ".claude/projects/*/*.jsonl")])
        ),
        store=store, repository=InMemoryArchiveRepository(), now=FIXED_NOW,
        max_file_bytes=1024,
    )
    assert outcome.failed == 1
    assert store.put_calls == 0
    assert "file too large" in outcome.errors[0].reason


def test_file_returning_to_previous_content_keeps_every_revision(tmp_path: Path) -> None:
    """A -> B -> A 로 되돌아가도 세 스냅샷이 모두 남아야 한다.

    처음에는 스냅샷 키를 내용 해시로 만들어서 세 번째 관측이 첫 번째를 덮어썼다
    (2026-12-03 스키마 리뷰에서 재현). 정체를 (파일, 개정번호)로 바꾼 뒤의 회귀 테스트다.
    """
    path = tmp_path / ".claude/projects/p/s1.jsonl"
    locators = [Locator("claude", ".claude/projects/*/*.jsonl")]
    store = InMemoryObjectStore()
    repo = InMemoryArchiveRepository()

    _write(path, b"AAA\n")
    collect(discovered=list(discover(home=tmp_path, machine_id="m1", locators=locators)),
            store=store, repository=repo, now=FIXED_NOW)
    _write(path, b"BBB\n")
    collect(discovered=list(discover(home=tmp_path, machine_id="m1", locators=locators)),
            store=store, repository=repo, now=FIXED_NOW)
    _write(path, b"AAA\n")
    outcome = collect(
        discovered=list(discover(home=tmp_path, machine_id="m1", locators=locators)),
        store=store, repository=repo, now=FIXED_NOW,
    )

    fingerprint = next(iter(repo.snapshots))[0]
    revisions = [s.revision for s in repo.snapshots_for_source(fingerprint)]
    contents = [repo.snapshot(fingerprint, r).content_sha256 for r in revisions]

    assert outcome.snapshots_created == 1
    assert revisions == [1, 2, 3]
    assert contents[0] == contents[2] != contents[1]


def test_repository_rejects_object_attribute_mismatch() -> None:
    repo = InMemoryArchiveRepository()
    digest = "c" * 64
    assert repo.record_object(RawObject(digest, 10)) is True
    assert repo.record_object(RawObject(digest, 10)) is False
    with pytest.raises(RepositoryError):
        repo.record_object(RawObject(digest, 11))


def test_collector_records_media_type_consistently(tmp_path: Path) -> None:
    _write(tmp_path / ".claude/projects/p/s1.jsonl", b"x\n")
    store = InMemoryObjectStore()
    repo = InMemoryArchiveRepository()
    collect(
        discovered=list(
            discover(home=tmp_path, machine_id="m1",
                     locators=[Locator("claude", ".claude/projects/*/*.jsonl")])
        ),
        store=store, repository=repo, now=FIXED_NOW,
    )
    stored = next(iter(repo.objects.values()))
    assert stored.media_type == "application/octet-stream"


def test_snapshot_and_modified_at_require_timezone() -> None:
    naive = datetime(2026, 12, 3, 1, 0)
    with pytest.raises(RawArchiveError):
        SourceSnapshot(identity=_identity(), content_sha256="a" * 64, size_bytes=1,
                       observed_at=naive, revision=1)
    with pytest.raises(RawArchiveError):
        SourceSnapshot(identity=_identity(), content_sha256="a" * 64, size_bytes=1,
                       observed_at=FIXED_NOW, revision=1, modified_at=naive)


def test_schema_sql_declares_immutable_raw_tables() -> None:
    for table in ("raw_object", "source_file", "source_snapshot", "parse_run", "retention_policy"):
        assert f"CREATE TABLE IF NOT EXISTS {table}" in SCHEMA_SQL
    # 원문 테이블에는 삭제 시각 컬럼을 두지 않는다(불변).
    raw_block = SCHEMA_SQL.split("CREATE TABLE IF NOT EXISTS source_file")[0]
    assert "deleted_at" not in raw_block


# ---------- S3 store (fake HTTP server) ----------


class _Handler(http.server.BaseHTTPRequestHandler):
    recorded: list[dict] = []
    canned: dict[str, int] = {}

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
        status = type(self).canned.get(method, 200)
        self.send_response(status)
        self.send_header("Content-Length", "0")
        self.end_headers()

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
    server = http.server.HTTPServer(("127.0.0.1", 0), _Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield server, _Handler
    finally:
        server.shutdown()
        server.server_close()


def test_s3_put_sends_conditional_header_and_signed_request(fake_s3) -> None:
    server, handler = fake_s3
    store = S3ObjectStore(
        endpoint=f"http://127.0.0.1:{server.server_port}",
        bucket="raw-archive",
        access_key="AK",
        secret_key="SK",
    )

    assert store.put_if_absent("raw/sha256/ab/abcd", b"hello") is True

    call = handler.recorded[-1]
    assert call["method"] == "PUT"
    assert call["path"] == "/raw-archive/raw/sha256/ab/abcd"
    assert call["headers"]["if-none-match"] == "*"
    auth = call["headers"]["authorization"]
    assert auth.startswith("AWS4-HMAC-SHA256 Credential=AK/")
    assert "SignedHeaders=host;if-none-match;x-amz-content-sha256;x-amz-date" in auth
    assert call["headers"]["x-amz-content-sha256"] == hashlib.sha256(b"hello").hexdigest()
    assert call["body"] == b"hello"


def test_s3_put_precondition_failure_means_already_present(fake_s3) -> None:
    server, handler = fake_s3
    handler.canned = {"PUT": 412}
    store = S3ObjectStore(
        endpoint=f"http://127.0.0.1:{server.server_port}",
        bucket="b", access_key="AK", secret_key="SK",
    )
    assert store.put_if_absent("k", b"x") is False


def test_s3_head_404_is_absent_and_403_is_absent(fake_s3) -> None:
    server, handler = fake_s3
    store = S3ObjectStore(
        endpoint=f"http://127.0.0.1:{server.server_port}",
        bucket="b", access_key="AK", secret_key="SK",
    )
    handler.canned = {"HEAD": 404}
    assert store.exists("k") is False
    handler.canned = {"HEAD": 403}
    assert store.exists("k") is False
    handler.canned = {"HEAD": 200}
    assert store.exists("k") is True


def test_raw_object_rejects_negative_size() -> None:
    with pytest.raises(RawArchiveError):
        RawObject("a" * 64, -1)
