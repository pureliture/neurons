"""raw archive intent 프로토콜 단위 테스트 (#567).

fake S3/PG 스토어로 PG intent(pending) → S3 put-if-absent → PG committed
순서, lease, crash 복구, reconciliation dry-run 을 검증한다. 실제 PG 는
기존 gated 마커(test_raw_archive.py)를 따르며 여기서는 만들지 않는다.
"""

from __future__ import annotations

import datetime
import math
from dataclasses import replace

import pytest

from agent_knowledge.raw_archive import (
    IntentClaim,
    IntentInProgress,
    IntentKey,
    IntentRecord,
    RawArchiveError,
    RecordResult,
    SourceIdentity,
    SourceSnapshot,
    StoredObject,
    ingest_raw_archive,
    ingest_raw_archive_file,
    object_key,
    reconcile,
    reconcile_main,
    sha256_hex,
)

FIXED_NOW = datetime.datetime(2026, 12, 9, 1, 0, tzinfo=datetime.timezone.utc)
DATA = b'{"m":"hi"}\n'


def _key(data: bytes = DATA, *, source_id: str = "src-1") -> IntentKey:
    return IntentKey(
        machine_id="test-machine",
        provider="claude",
        source_id=source_id,
        content_sha256=sha256_hex(data),
    )


def test_lock_seed_is_pg_text_safe_and_stable() -> None:
    seed = _key().lock_seed()
    assert "\x00" not in seed
    assert seed == _key().lock_seed()
    assert seed != _key(source_id="src-2").lock_seed()


def _later(seconds: float) -> datetime.datetime:
    return FIXED_NOW + datetime.timedelta(seconds=seconds)


class FakeObjects:
    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}
        self.put_calls: list[str] = []
        self.delete_calls: list[str] = []
        self.last_modified: dict[str, datetime.datetime] = {}

    def put_if_absent(self, key: str, data: bytes, *, media_type: str = "application/octet-stream") -> bool:
        self.put_calls.append(key)
        if key in self.objects:
            return False
        self.objects[key] = data
        return True

    def put_if_absent_stream(self, key, open_stream, *, size_bytes, payload_sha256,
                             media_type="application/octet-stream") -> bool:
        self.put_calls.append(key)
        with open_stream() as stream:
            data = stream.read()
        assert len(data) == size_bytes
        assert sha256_hex(data) == payload_sha256
        if key in self.objects:
            return False
        self.objects[key] = data
        return True

    def exists(self, key: str) -> bool:
        return key in self.objects

    def delete(self, key: str) -> bool:
        self.delete_calls.append(key)
        return self.objects.pop(key, None) is not None

    def list_objects(self, prefix: str = "raw/sha256/") -> list[StoredObject]:
        return [
            StoredObject(key, len(data), self.last_modified.get(key))
            for key, data in sorted(self.objects.items())
            if key.startswith(prefix)
        ]


class FakeIntentStore:
    """ArchiveStore 의 intent 메서드만 흉내낸다(상태 전이는 PG 와 동일하게)."""

    def __init__(self) -> None:
        self.intents: dict[IntentKey, IntentRecord] = {}
        self.snapshots: list[SourceSnapshot] = []
        self.recorded_objects: set[str] = set()
        self.commit_failures_remaining = 0
        self._revisions: dict[str, list[str]] = {}

    def claim_intent(self, key, size_bytes, *, now, lease_seconds=300) -> IntentClaim:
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
        record = replace(
            record, status="pending", lease_expires_at=lease, updated_at=now,
            snapshot_created=None, revision=None,
        )
        self.intents[key] = record
        return IntentClaim("claimed", record, reclaimed=True)

    def commit_intent(self, key, snapshot) -> RecordResult:
        if self.commit_failures_remaining > 0:
            self.commit_failures_remaining -= 1
            raise RawArchiveError("pg commit failed (injected)")
        record = self.intents[key]
        assert record.status == "pending"
        fingerprint = snapshot.identity.fingerprint
        history = self._revisions.setdefault(fingerprint, [])
        object_created = snapshot.content_sha256 not in self.recorded_objects
        self.recorded_objects.add(snapshot.content_sha256)
        if history and history[-1] == snapshot.content_sha256:
            result = RecordResult(object_created, False, len(history))
        else:
            history.append(snapshot.content_sha256)
            result = RecordResult(object_created, True, len(history))
        self.snapshots.append(snapshot)
        self.intents[key] = replace(
            record, status="committed", lease_expires_at=None,
            snapshot_created=result.snapshot_created, revision=result.revision,
        )
        return result

    def refresh_committed_snapshot(self, key, snapshot) -> RecordResult:
        record = self.intents.get(key)
        if record is None or record.status != "committed":
            raise RawArchiveError("intent not committed (fake)")
        fingerprint = snapshot.identity.fingerprint
        history = self._revisions.setdefault(fingerprint, [])
        object_created = snapshot.content_sha256 not in self.recorded_objects
        self.recorded_objects.add(snapshot.content_sha256)
        if history and history[-1] == snapshot.content_sha256:
            result = RecordResult(object_created, False, len(history))
        else:
            history.append(snapshot.content_sha256)
            result = RecordResult(object_created, True, len(history))
            self.snapshots.append(snapshot)
        self.intents[key] = replace(
            record,
            snapshot_created=result.snapshot_created,
            revision=result.revision,
        )
        return result

    def mark_intent_failed(self, key, *, now) -> bool:
        record = self.intents.get(key)
        if record is None or record.status != "pending":
            return False
        self.intents[key] = replace(record, status="failed", lease_expires_at=None, updated_at=now)
        return True

    def list_intents(self, *, status=None, limit=1000) -> list[IntentRecord]:
        rows = [r for r in self.intents.values() if status is None or r.status == status]
        return sorted(rows, key=lambda r: (r.created_at, r.key.source_id))[:limit]

    def has_object_record(self, content_sha256: str) -> bool:
        if content_sha256 in self.recorded_objects:
            return True
        return any(
            r.key.content_sha256 == content_sha256 and r.status == "committed"
            for r in self.intents.values()
        )


def _snapshot(key: IntentKey, size: int, *, path: str = ".claude/projects/p/s1.jsonl") -> SourceSnapshot:
    return SourceSnapshot(
        identity=SourceIdentity("claude", "test-machine", path),
        content_sha256=key.content_sha256,
        size_bytes=size,
        observed_at=FIXED_NOW,
        revision=1,
    )


def test_ingest_new_returns_201_and_records_snapshot() -> None:
    objects, store = FakeObjects(), FakeIntentStore()
    key = _key()
    result = ingest_raw_archive(
        key=key, data=DATA, objects=objects, store=store,
        snapshot=_snapshot(key, len(DATA)), now=FIXED_NOW,
    )
    assert result.status_code == 201
    assert result.snapshot_created is True
    assert result.object_created is True
    assert objects.objects[key.object_key] == DATA
    assert store.intents[key].status == "committed"
    assert store.snapshots[0].identity.source_path == ".claude/projects/p/s1.jsonl"


def test_duplicate_same_key_returns_200_without_rewrite() -> None:
    objects, store = FakeObjects(), FakeIntentStore()
    key = _key()
    ingest_raw_archive(key=key, data=DATA, objects=objects, store=store, now=FIXED_NOW)
    puts = list(objects.put_calls)
    again = ingest_raw_archive(key=key, data=DATA, objects=objects, store=store, now=_later(10))
    assert again.status_code == 200
    assert again.snapshot_created is False
    assert again.object_created is False
    assert objects.put_calls == puts
    assert len(store.snapshots) == 1


def test_live_lease_raises_in_progress_with_retry_after() -> None:
    objects, store = FakeObjects(), FakeIntentStore()
    key = _key()
    store.claim_intent(key, len(DATA), now=FIXED_NOW, lease_seconds=300)
    with pytest.raises(IntentInProgress) as caught:
        ingest_raw_archive(key=key, data=DATA, objects=objects, store=store, now=_later(60))
    assert caught.value.retry_after_seconds == 240
    assert objects.put_calls == []
    assert store.intents[key].status == "pending"


def test_stale_lease_is_reclaimed() -> None:
    objects, store = FakeObjects(), FakeIntentStore()
    key = _key()
    store.claim_intent(key, len(DATA), now=FIXED_NOW, lease_seconds=300)
    result = ingest_raw_archive(
        key=key, data=DATA, objects=objects, store=store, now=_later(301)
    )
    assert result.status_code == 201
    assert objects.put_calls == [key.object_key]
    assert store.intents[key].status == "committed"


def test_s3_success_pg_failure_retry_skips_put_and_commits_pg_only() -> None:
    objects, store = FakeObjects(), FakeIntentStore()
    store.commit_failures_remaining = 1
    key = _key()
    with pytest.raises(RawArchiveError, match="pg commit failed"):
        ingest_raw_archive(key=key, data=DATA, objects=objects, store=store, now=FIXED_NOW)
    # S3 에는 객체가 있지만 PG 는 pending 그대로다.
    assert objects.exists(key.object_key)
    assert objects.put_calls == [key.object_key]
    assert store.intents[key].status == "pending"
    assert store.snapshots == []
    # lease 만료 후 재시도: PUT 없이 PG 만 committed 로 간다.
    result = ingest_raw_archive(
        key=key, data=DATA, objects=objects, store=store, now=_later(301)
    )
    assert result.status_code == 201
    assert result.snapshot_created is True
    assert result.object_created is False
    assert objects.put_calls == [key.object_key]
    assert store.intents[key].status == "committed"
    assert len(store.snapshots) == 1


def test_hash_mismatch_is_rejected_before_any_intent() -> None:
    objects, store = FakeObjects(), FakeIntentStore()
    key = _key(b"expected\n")
    with pytest.raises(RawArchiveError, match="mismatch"):
        ingest_raw_archive(key=key, data=DATA, objects=objects, store=store, now=FIXED_NOW)
    assert store.intents == {}
    assert objects.put_calls == []


def _seed_pending(store: FakeIntentStore, objects: FakeObjects, data: bytes, *, source_id: str,
                  at: datetime.datetime, with_object: bool) -> IntentKey:
    key = _key(data, source_id=source_id)
    store.claim_intent(key, len(data), now=at, lease_seconds=300)
    if with_object:
        objects.objects[key.object_key] = data
    return key


def test_reconcile_apply_recovers_crash_and_fails_old_pending_without_object() -> None:
    objects, store = FakeObjects(), FakeIntentStore()
    recovered = _seed_pending(store, objects, b"crash\n", source_id="s-crash", at=FIXED_NOW, with_object=True)
    lost = _seed_pending(store, objects, b"lost\n", source_id="s-lost", at=FIXED_NOW, with_object=False)
    live = _seed_pending(store, objects, b"live\n", source_id="s-live", at=_later(7000), with_object=True)
    outcome = reconcile(objects=objects, store=store, now=_later(7200), apply=True)
    assert outcome.errors == []
    assert outcome.recovered_committed == 1
    assert outcome.marked_failed == 1
    assert outcome.in_progress_skipped == 1
    assert store.intents[recovered].status == "committed"
    assert store.intents[recovered].snapshot_created is True
    assert store.intents[lost].status == "failed"
    assert store.intents[live].status == "pending"


def test_reconcile_dry_run_changes_no_state() -> None:
    objects, store = FakeObjects(), FakeIntentStore()
    recovered = _seed_pending(store, objects, b"crash\n", source_id="s-crash", at=FIXED_NOW, with_object=True)
    lost = _seed_pending(store, objects, b"lost\n", source_id="s-lost", at=FIXED_NOW, with_object=False)
    outcome = reconcile(objects=objects, store=store, now=_later(7200), apply=False)
    assert outcome.would_commit == 1
    assert outcome.would_fail == 1
    assert outcome.recovered_committed == 0
    assert outcome.marked_failed == 0
    assert store.intents[recovered].status == "pending"
    assert store.intents[lost].status == "pending"
    assert store.snapshots == []


def test_reconcile_orphans_respect_retention_and_dry_run() -> None:
    objects, store = FakeObjects(), FakeIntentStore()
    known = _key(b"known\n", source_id="s-known")
    ingest_raw_archive(key=known, data=b"known\n", objects=objects, store=store, now=FIXED_NOW)
    old_orphan = object_key(sha256_hex(b"old orphan\n"))
    young_orphan = object_key(sha256_hex(b"young orphan\n"))
    objects.objects[old_orphan] = b"old orphan\n"
    objects.objects[young_orphan] = b"young orphan\n"
    objects.last_modified[old_orphan] = FIXED_NOW + datetime.timedelta(days=6)
    objects.last_modified[young_orphan] = FIXED_NOW + datetime.timedelta(days=45)
    now = _later(46 * 86400)
    dry = reconcile(objects=objects, store=store, now=now, apply=False,
                    orphans=True, orphan_retention_days=30)
    assert dry.orphans_seen == 3
    assert dry.orphans_would_delete == 1
    assert dry.orphans_deleted == 0
    assert set(objects.objects) == {known.object_key, old_orphan, young_orphan}
    applied = reconcile(objects=objects, store=store, now=now, apply=True,
                        orphans=True, orphan_retention_days=30)
    assert applied.orphans_deleted == 1
    assert old_orphan not in objects.objects
    assert young_orphan in objects.objects
    assert known.object_key in objects.objects


def test_reconcile_cli_rejects_missing_configuration(monkeypatch, capsys) -> None:
    for name in (
        "RAW_ARCHIVE_S3_ENDPOINT", "RAW_ARCHIVE_S3_BUCKET", "RAW_ARCHIVE_S3_ACCESS_KEY",
        "RAW_ARCHIVE_S3_SECRET_KEY", "RAW_ARCHIVE_PG_DSN",
    ):
        monkeypatch.delenv(name, raising=False)
    assert reconcile_main([]) == 2
    assert "missing configuration" in capsys.readouterr().err


def test_cli_handler_registered() -> None:
    from agent_knowledge import cli

    assert cli.COMMAND_HANDLERS["raw-archive-reconcile"] is reconcile_main


def test_committed_replay_aba_creates_new_revision_then_idempotent() -> None:
    objects, store = FakeObjects(), FakeIntentStore()
    data_a, data_b = b'{"rev":"a"}\n', b'{"rev":"b"}\n'
    key_a, key_b = _key(data_a), _key(data_b)
    first = ingest_raw_archive(key=key_a, data=data_a, objects=objects, store=store, now=FIXED_NOW)
    assert (first.status_code, first.snapshot_created, first.revision) == (201, True, 1)
    second = ingest_raw_archive(key=key_b, data=data_b, objects=objects, store=store, now=_later(10))
    assert (second.status_code, second.snapshot_created, second.revision) == (201, True, 2)
    # A로 되돌아간 재전송: intent는 이미 committed지만 최신(B)과 다르므로
    # rev3 스냅샷을 새로 만들어야 한다(덮어쓰기·유실 금지).
    back = ingest_raw_archive(key=key_a, data=data_a, objects=objects, store=store, now=_later(20))
    assert (back.status_code, back.snapshot_created, back.revision) == (201, True, 3)
    assert back.object_created is False
    assert store.intents[key_a].revision == 3
    # 최신이 이미 A이므로 다시 재전송하면 200, 새 스냅샷 없음.
    again = ingest_raw_archive(key=key_a, data=data_a, objects=objects, store=store, now=_later(30))
    assert (again.status_code, again.snapshot_created, again.revision) == (200, False, 3)


def test_ingest_file_pg_failure_retry_skips_put_and_commits(tmp_path) -> None:
    objects, store = FakeObjects(), FakeIntentStore()
    store.commit_failures_remaining = 1
    key = _key()
    body_file = tmp_path / "body.bin"
    body_file.write_bytes(DATA)
    with pytest.raises(RawArchiveError, match="pg commit failed"):
        ingest_raw_archive_file(
            key=key, path=body_file, size_bytes=len(DATA),
            objects=objects, store=store, now=FIXED_NOW,
        )
    assert objects.exists(key.object_key)
    assert store.intents[key].status == "pending"
    assert objects.put_calls == [key.object_key]

    result = ingest_raw_archive_file(
        key=key, path=body_file, size_bytes=len(DATA),
        objects=objects, store=store, now=_later(301),
    )
    assert result.status_code == 201
    assert result.snapshot_created is True
    # 재시도는 PUT을 건너뛰고 PG만 기록했다.
    assert objects.put_calls == [key.object_key]
    assert store.intents[key].status == "committed"
