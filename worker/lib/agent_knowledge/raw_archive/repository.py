"""원문 보관소 메타데이터 seam 과 스키마.

객체 저장소에는 바이트만 있고, "어디서 온 무엇인지"는 여기 남는다. 두 저장소를
분리한 이유는 수명이 다르기 때문이다. 바이트는 불변이고, 메타데이터는 계속
갱신된다(같은 파일이 자라면 새 스냅샷이 붙는다).

이 모듈은 seam(Protocol)과 in-memory 구현, 그리고 PostgreSQL DDL 을 함께 둔다.
PG 구현은 다음 조각에서 붙인다 — 지금은 수집 경로의 계약을 테스트로 고정한다.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Protocol, runtime_checkable

from .models import RawArchiveError, RawObject, SourceSnapshot

SCHEMA_SQL = """
-- 원문 바이트 한 덩어리. 키가 내용 해시라서 행 자체가 중복 제거 단위다.
CREATE TABLE IF NOT EXISTS raw_object (
    content_sha256  text PRIMARY KEY CHECK (content_sha256 ~ '^[0-9a-f]{64}$'),
    size_bytes      bigint NOT NULL CHECK (size_bytes >= 0),
    media_type      text NOT NULL,
    store_key       text NOT NULL,
    first_stored_at timestamptz NOT NULL DEFAULT now()
);

-- 수집 대상 파일의 정체. 경로가 아니라 (제공자, 기계, 경로) 조합의 해시가 키다.
CREATE TABLE IF NOT EXISTS source_file (
    fingerprint    text PRIMARY KEY CHECK (fingerprint ~ '^[0-9a-f]{64}$'),
    provider       text NOT NULL,
    machine_id     text NOT NULL,
    source_path    text NOT NULL,
    path_sha256    text NOT NULL,
    session_hint   text NOT NULL DEFAULT '',
    first_seen_at  timestamptz NOT NULL DEFAULT now(),
    last_seen_at   timestamptz NOT NULL DEFAULT now(),
    UNIQUE (provider, machine_id, source_path)
);

-- 어느 시점에 그 파일이 어떤 내용이었는지. 이전 스냅샷은 지우지 않는다.
CREATE TABLE IF NOT EXISTS source_snapshot (
    snapshot_id    text PRIMARY KEY,
    fingerprint    text NOT NULL REFERENCES source_file(fingerprint),
    content_sha256 text NOT NULL REFERENCES raw_object(content_sha256),
    size_bytes     bigint NOT NULL CHECK (size_bytes >= 0),
    revision       integer NOT NULL CHECK (revision >= 1),
    observed_at    timestamptz NOT NULL,
    modified_at    timestamptz,
    UNIQUE (fingerprint, content_sha256)
);

-- 같은 내용을 다시 관측해도 스냅샷은 하나다. revision 은 최초 관측 순서를 남긴다.
CREATE INDEX IF NOT EXISTS source_snapshot_by_content
    ON source_snapshot (content_sha256);

-- 어떤 파서 판본이 어떤 원문을 처리했는지. 재분석 판단 근거로 쓴다.
CREATE TABLE IF NOT EXISTS parse_run (
    run_id          bigserial PRIMARY KEY,
    content_sha256  text NOT NULL REFERENCES raw_object(content_sha256),
    parser_name     text NOT NULL,
    parser_version  text NOT NULL,
    status          text NOT NULL CHECK (status IN ('pending', 'running', 'succeeded', 'failed')),
    started_at      timestamptz NOT NULL DEFAULT now(),
    finished_at     timestamptz,
    error           text,
    UNIQUE (content_sha256, parser_name, parser_version)
);

-- 보관 정책. 원문은 삭제 대상이 아니며, 이 표는 파생물 정리를 위해 존재한다.
CREATE TABLE IF NOT EXISTS retention_policy (
    name           text PRIMARY KEY,
    tier           text NOT NULL CHECK (tier IN ('raw_immutable', 'derived_short', 'derived_long')),
    max_age_days   integer CHECK (max_age_days IS NULL OR max_age_days >= 0),
    note           text NOT NULL DEFAULT ''
);
"""


class RepositoryError(RawArchiveError):
    """메타데이터 저장 실패."""


@dataclass(frozen=True)
class RecordResult:
    object_created: bool
    snapshot_created: bool
    revision: int


@runtime_checkable
class ArchiveRepository(Protocol):
    def record_object(self, obj: RawObject) -> bool:
        """객체 행을 남긴다. 새로 만들었으면 True."""
        ...

    def observe_source(self, snapshot: SourceSnapshot) -> RecordResult:
        """파일 관측 1건을 기록한다. 같은 내용이면 스냅샷을 늘리지 않는다."""
        ...

    def latest_content_for_source(self, fingerprint: str) -> str:
        """그 파일의 가장 최근 내용 해시. 없으면 빈 문자열."""
        ...

    def snapshot(self, snapshot_id: str) -> SourceSnapshot | None: ...


@dataclass
class InMemoryArchiveRepository:
    objects: dict[str, RawObject] = field(default_factory=dict)
    sources: dict[str, dict] = field(default_factory=dict)
    snapshots: dict[str, SourceSnapshot] = field(default_factory=dict)

    def record_object(self, obj: RawObject) -> bool:
        if obj.content_sha256 in self.objects:
            return False
        self.objects[obj.content_sha256] = obj
        return True

    def observe_source(self, snapshot: SourceSnapshot) -> RecordResult:
        ident = snapshot.identity
        created_object = self.record_object(
            RawObject(snapshot.content_sha256, snapshot.size_bytes)
        )

        existing = self.sources.get(ident.fingerprint)
        if existing is None:
            self.sources[ident.fingerprint] = {
                "identity": ident,
                "revision": 1,
                "content_sha256": snapshot.content_sha256,
            }
            self.snapshots[snapshot.snapshot_id] = snapshot
            return RecordResult(created_object, True, 1)

        if existing["content_sha256"] == snapshot.content_sha256:
            return RecordResult(created_object, False, existing["revision"])

        revision = existing["revision"] + 1
        self.sources[ident.fingerprint] = {
            "identity": ident,
            "revision": revision,
            "content_sha256": snapshot.content_sha256,
        }
        self.snapshots[snapshot.snapshot_id] = SourceSnapshot(
            identity=ident,
            content_sha256=snapshot.content_sha256,
            size_bytes=snapshot.size_bytes,
            observed_at=snapshot.observed_at,
            revision=revision,
            modified_at=snapshot.modified_at,
        )
        return RecordResult(created_object, True, revision)

    def latest_content_for_source(self, fingerprint: str) -> str:
        entry = self.sources.get(fingerprint)
        return entry["content_sha256"] if entry else ""

    def snapshot(self, snapshot_id: str) -> SourceSnapshot | None:
        return self.snapshots.get(snapshot_id)


def build_snapshot(
    *,
    identity,
    content_sha256: str,
    size_bytes: int,
    observed_at: datetime,
    modified_at: datetime | None = None,
    revision: int = 1,
) -> SourceSnapshot:
    """수집기가 만드는 스냅샷. revision 은 저장소가 정하므로 기본 1 로 두고 다시 채운다."""
    return SourceSnapshot(
        identity=identity,
        content_sha256=content_sha256,
        size_bytes=size_bytes,
        observed_at=observed_at,
        revision=revision,
        modified_at=modified_at,
    )
