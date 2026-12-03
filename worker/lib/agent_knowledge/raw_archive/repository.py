"""원문 보관소 메타데이터 seam 과 스키마.

객체 저장소에는 바이트만 있고, "어디서 온 무엇인지"는 여기 남는다. 두 저장소를
분리한 이유는 수명이 다르기 때문이다. 바이트는 불변이고, 메타데이터는 계속
갱신된다(같은 파일이 자라면 새 스냅샷이 붙는다).

스냅샷의 정체는 **(파일 지문, 개정번호)** 다. 처음에는 내용 해시로 정체를 만들었지만
파일이 A→B→A 로 되돌아가면 이전 A 스냅샷과 키가 충돌해 조용히 덮어쓰는 결함이
있었다(2026-12-03 스키마 리뷰에서 재현). 그래서 내용 해시는 "무엇을 담았나"로만
쓰고, 정체는 별도로 둔다.

이 모듈은 seam(Protocol)과 in-memory 구현, 그리고 PostgreSQL DDL 을 함께 둔다.
PG 구현은 다음 조각에서 붙인다.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Protocol, runtime_checkable

from .models import KNOWN_PROVIDERS, RawArchiveError, RawObject, SourceSnapshot

_PROVIDER_LIST = ", ".join(f"'{p}'" for p in sorted(KNOWN_PROVIDERS))

SCHEMA_SQL = f"""
-- 원문 바이트 한 덩어리. 키가 내용 해시라서 행 자체가 중복 제거 단위다.
-- store_key 는 유도값이므로 생성 컬럼으로 고정한다(같은 해시에 다른 키가 들어가는 일 방지).
CREATE TABLE IF NOT EXISTS raw_object (
    content_sha256  text PRIMARY KEY CHECK (content_sha256 ~ '^[0-9a-f]{{64}}$'),
    size_bytes      bigint NOT NULL CHECK (size_bytes >= 0),
    media_type      text NOT NULL CHECK (media_type <> ''),
    store_key       text GENERATED ALWAYS AS
                      ('raw/sha256/' || left(content_sha256, 2) || '/' || content_sha256) STORED,
    first_stored_at timestamptz NOT NULL DEFAULT now()
);

-- 수집 대상 파일의 정체. 경로가 아니라 (제공자, 기계, 경로) 조합의 해시가 키다.
CREATE TABLE IF NOT EXISTS source_file (
    fingerprint    text PRIMARY KEY CHECK (fingerprint ~ '^[0-9a-f]{{64}}$'),
    provider       text NOT NULL CHECK (provider IN ({_PROVIDER_LIST})),
    machine_id     text NOT NULL,
    source_path    text NOT NULL,
    session_hint   text NOT NULL DEFAULT '',
    first_seen_at  timestamptz NOT NULL DEFAULT now(),
    last_seen_at   timestamptz NOT NULL DEFAULT now()
);

-- 어느 시점에 그 파일이 어떤 내용이었는지. 이전 스냅샷은 지우지 않는다.
-- 정체는 (fingerprint, revision) 이고, 내용 해시는 참조일 뿐이다.
-- 크기는 raw_object 가 갖는다(같은 해시는 항상 같은 크기라 이중 저장하지 않는다).
CREATE TABLE IF NOT EXISTS source_snapshot (
    fingerprint    text NOT NULL REFERENCES source_file(fingerprint) ON DELETE RESTRICT,
    revision       integer NOT NULL CHECK (revision >= 1),
    content_sha256 text NOT NULL REFERENCES raw_object(content_sha256) ON DELETE RESTRICT,
    observed_at    timestamptz NOT NULL,
    modified_at    timestamptz,
    PRIMARY KEY (fingerprint, revision)
);

-- 같은 내용이 여러 파일·여러 개정에 나타날 수 있으므로 역방향 조회용 인덱스만 둔다.
CREATE INDEX IF NOT EXISTS source_snapshot_by_content
    ON source_snapshot (content_sha256);

-- 어떤 파서 판본이 어떤 원문을 처리했는지.
-- UNIQUE 에 attempt 를 넣어 실패 후 재시도가 이력을 지우지 않게 한다.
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

CREATE INDEX IF NOT EXISTS parse_run_by_content
    ON parse_run (content_sha256);
CREATE INDEX IF NOT EXISTS parse_run_queue
    ON parse_run (status, started_at) WHERE status IN ('pending', 'running');

-- 보관 정책. 원문은 삭제 대상이 아니며, 이 표는 파생물 정리를 위해 존재한다.
CREATE TABLE IF NOT EXISTS retention_policy (
    name           text PRIMARY KEY,
    tier           text NOT NULL CHECK (tier IN ('raw_immutable', 'derived_short', 'derived_long')),
    max_age_days   integer CHECK (max_age_days IS NULL OR max_age_days >= 0),
    note           text NOT NULL DEFAULT '',
    -- 원문 불변 계층에는 기한을 붙일 수 없다.
    CHECK (tier <> 'raw_immutable' OR max_age_days IS NULL)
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

    def snapshot(self, fingerprint: str, revision: int) -> SourceSnapshot | None: ...


@dataclass
class InMemoryArchiveRepository:
    """테스트용. PG 구현이 지켜야 할 불변식을 그대로 흉내 낸다."""

    objects: dict[str, RawObject] = field(default_factory=dict)
    sources: dict[str, dict] = field(default_factory=dict)
    snapshots: dict[tuple[str, int], SourceSnapshot] = field(default_factory=dict)

    def record_object(self, obj: RawObject) -> bool:
        existing = self.objects.get(obj.content_sha256)
        if existing is not None:
            # 같은 해시에 다른 크기·타입이 오면 해시 불변식 위반이다. 조용히 넘기지 않는다.
            if existing.size_bytes != obj.size_bytes or existing.media_type != obj.media_type:
                raise RepositoryError(
                    f"raw_object attribute mismatch for {obj.content_sha256}: "
                    f"stored=({existing.size_bytes},{existing.media_type!r}) "
                    f"new=({obj.size_bytes},{obj.media_type!r})"
                )
            return False
        self.objects[obj.content_sha256] = obj
        return True

    def _latest_revision(self, fingerprint: str) -> int:
        return max((rev for (fp, rev) in self.snapshots if fp == fingerprint), default=0)

    def observe_source(self, snapshot: SourceSnapshot) -> RecordResult:
        ident = snapshot.identity
        created_object = self.record_object(
            RawObject(snapshot.content_sha256, snapshot.size_bytes)
        )

        latest_rev = self._latest_revision(ident.fingerprint)
        self.sources.setdefault(ident.fingerprint, {"identity": ident})

        if latest_rev and self.snapshots[(ident.fingerprint, latest_rev)].content_sha256 == (
            snapshot.content_sha256
        ):
            return RecordResult(created_object, False, latest_rev)

        revision = latest_rev + 1
        stored = SourceSnapshot(
            identity=ident,
            content_sha256=snapshot.content_sha256,
            size_bytes=snapshot.size_bytes,
            observed_at=snapshot.observed_at,
            revision=revision,
            modified_at=snapshot.modified_at,
        )
        self.snapshots[stored.key] = stored
        return RecordResult(created_object, True, revision)

    def latest_content_for_source(self, fingerprint: str) -> str:
        rev = self._latest_revision(fingerprint)
        return self.snapshots[(fingerprint, rev)].content_sha256 if rev else ""

    def snapshots_for_source(self, fingerprint: str) -> list[SourceSnapshot]:
        return [
            self.snapshots[key] for key in sorted(self.snapshots) if key[0] == fingerprint
        ]

    def snapshot(self, fingerprint: str, revision: int) -> SourceSnapshot | None:
        return self.snapshots.get((fingerprint, revision))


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
