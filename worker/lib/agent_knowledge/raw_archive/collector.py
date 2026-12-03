"""탐색한 파일을 객체 저장소와 메타데이터 저장소에 넘긴다.

수집 경로의 안전 원칙:

* 원본 파일을 **읽기만** 한다. 자르기·이동·삭제·압축 해제를 하지 않는다.
* 저장에 실패한 파일은 건너뛰고 오류로 모은다. 한 파일 때문에 전체가 멈추지 않는다
  — 다만 호출자가 ``strict=True`` 로 전체 중단을 고를 수 있다.
* 같은 내용은 다시 올리지 않는다. 파일이 자라면 내용 해시가 달라지므로 새 스냅샷이
  생기고, 이전 스냅샷은 그대로 남는다.
"""

from __future__ import annotations

import errno
from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

from .discovery import DiscoveredFile
from .models import RawArchiveError, RawObject, SourceSnapshot, sha256_hex
from .object_store import ObjectStore, ObjectStoreError
from .repository import ArchiveRepository

# 이 크기를 넘는 파일은 한 번에 메모리로 올리지 않는다. 원문 트랜스크립트는 보통
# 수십 MB 이하이지만, 예외적으로 큰 파일이 전체 수집을 멈추지 않게 상한을 둔다.
DEFAULT_MAX_FILE_BYTES = 512 * 1024 * 1024


@dataclass(frozen=True)
class CollectError:
    source_path: str
    reason: str


@dataclass
class CollectOutcome:
    observed: int = 0
    objects_created: int = 0
    snapshots_created: int = 0
    skipped_unchanged: int = 0
    bytes_read: int = 0
    errors: list[CollectError] = field(default_factory=list)

    @property
    def failed(self) -> int:
        return len(self.errors)


class CollectorError(RawArchiveError):
    """수집 계약 위반."""


def _read_exact(path: Path, max_bytes: int) -> bytes:
    try:
        size = path.stat().st_size
    except OSError as exc:
        raise CollectorError(f"stat failed: {exc}") from exc
    if size > max_bytes:
        raise CollectorError(f"file too large: {size} > {max_bytes}")
    try:
        return path.read_bytes()
    except OSError as exc:
        if exc.errno == errno.ENOENT:
            raise CollectorError("file disappeared during collection") from exc
        raise CollectorError(f"read failed: {exc}") from exc


def collect(
    *,
    discovered: Iterable[DiscoveredFile],
    store: ObjectStore,
    repository: ArchiveRepository,
    now: datetime | None = None,
    max_file_bytes: int = DEFAULT_MAX_FILE_BYTES,
    strict: bool = False,
) -> CollectOutcome:
    """파일을 원문 보관소에 넣는다.

    ``now`` 를 인자로 받는 이유는 테스트에서 시각을 고정하기 위해서다.
    """
    clock = now or datetime.now(timezone.utc)
    if clock.tzinfo is None:
        raise CollectorError("now must be timezone-aware")

    outcome = CollectOutcome()

    for item in discovered:
        outcome.observed += 1
        relative = str(item.identity.source_path)
        try:
            data = _read_exact(item.path, max_file_bytes)
        except CollectorError as exc:
            outcome.errors.append(CollectError(relative, str(exc)))
            if strict:
                raise
            continue

        outcome.bytes_read += len(data)
        digest = sha256_hex(data)
        fingerprint = item.identity.fingerprint

        if repository.latest_content_for_source(fingerprint) == digest:
            outcome.skipped_unchanged += 1
            continue

        try:
            created = store.put_if_absent(
                RawObject(digest, len(data)).key, data, media_type=""
            )
        except ObjectStoreError as exc:
            outcome.errors.append(CollectError(relative, f"store: {exc}"))
            if strict:
                raise
            continue

        if created:
            outcome.objects_created += 1

        try:
            stat = item.path.stat()
            modified_at = datetime.fromtimestamp(stat.st_mtime, tz=timezone.utc)
        except OSError:
            modified_at = None

        snapshot = SourceSnapshot(
            identity=item.identity,
            content_sha256=digest,
            size_bytes=len(data),
            observed_at=clock,
            revision=1,  # 실제 revision 은 저장소가 정한다.
            modified_at=modified_at,
        )
        result = repository.observe_source(snapshot)
        if result.snapshot_created:
            outcome.snapshots_created += 1

    return outcome
