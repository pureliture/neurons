"""원문 보관소의 값 객체와 저장 키 규칙.

이 모듈은 **원문 트랜스크립트를 바이트 그대로** 보관하기 위한 최소 계약만 담는다.
CouchDB 파생 저장소(`couchdb_source`)와 섞지 않는다는 경계를 지키기 위해
별도 패키지로 두고, 여기서는 redaction 을 하지 않는다.

핵심 결정 (2026-12-03 사용자 승인):

* 저장 단위는 **파일 1개 = 객체 1개**다. 세션 단위로 묶지 않는다.
  묶는 순간 원본 바이트가 아니게 되고, 나중에 묶는 규칙을 바꾸면 원본을 잃는다.
* 객체 키는 **내용 해시**로 정한다. 같은 바이트는 몇 번을 올려도 객체 1개다.
* 경로·세션 정보는 객체가 아니라 메타데이터에 둔다. 그래야 같은 파일이
  자라거나 이름이 바뀌어도 내용 중복이 생기지 않는다.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from datetime import datetime

# 원문 보관소가 지금 다루는 제공자. 새 CLI 가 생기면 여기만 늘린다.
KNOWN_PROVIDERS = frozenset(
    {
        "claude",
        "codex",
        "gemini",
        "antigravity",
        "hermes",
        "paseo",
        "grok",
        "opencode",
    }
)

# 객체 본문은 절대 압축을 풀거나 재인코딩하지 않는다. 그래서 media type 은
# "무엇으로 읽을지"만 알려주는 힌트이고, 판단 근거는 바이트 해시다.
DEFAULT_MEDIA_TYPE = "application/octet-stream"


class RawArchiveError(Exception):
    """원문 보관소 계약 위반."""


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def object_key(content_sha256: str) -> str:
    """내용 주소 객체 키.

    앞 두 글자로 나눠 한 디렉터리에 객체가 몰리지 않게 한다.
    같은 바이트는 항상 같은 키가 되므로 업로드는 멱등이다.
    """
    if len(content_sha256) != 64 or any(c not in "0123456789abcdef" for c in content_sha256):
        raise RawArchiveError(f"content_sha256 must be 64 lowercase hex chars: {content_sha256!r}")
    return f"raw/sha256/{content_sha256[:2]}/{content_sha256}"


def source_fingerprint(provider: str, machine_id: str, source_path: str) -> str:
    """파일 신원. 같은 제공자·기계·경로는 같은 파일로 본다.

    경로는 여기서만 쓰고, 해시로 바꿔 메타데이터에 남긴다. 원문 보관소 메타데이터는
    비공개 DB 에 있으므로 경로 자체를 보관해도 되지만, 해시를 함께 두면 경로가
    바뀌어도 같은 파일인지 대조할 수 있다.
    """
    if provider not in KNOWN_PROVIDERS:
        raise RawArchiveError(f"unknown provider: {provider!r}")
    if not machine_id:
        raise RawArchiveError("machine_id is required")
    if not source_path:
        raise RawArchiveError("source_path is required")
    payload = "\x00".join((provider, machine_id, source_path)).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


@dataclass(frozen=True)
class RawObject:
    """저장소에 실제로 들어간 바이트 한 덩어리."""

    content_sha256: str
    size_bytes: int
    media_type: str = DEFAULT_MEDIA_TYPE

    def __post_init__(self) -> None:
        object_key(self.content_sha256)
        if self.size_bytes < 0:
            raise RawArchiveError("size_bytes must be >= 0")

    @property
    def key(self) -> str:
        return object_key(self.content_sha256)


@dataclass(frozen=True)
class SourceIdentity:
    """이 바이트가 어디서 왔는지."""

    provider: str
    machine_id: str
    source_path: str
    session_hint: str = ""

    def __post_init__(self) -> None:
        source_fingerprint(self.provider, self.machine_id, self.source_path)

    @property
    def fingerprint(self) -> str:
        return source_fingerprint(self.provider, self.machine_id, self.source_path)

    @property
    def path_sha256(self) -> str:
        return hashlib.sha256(self.source_path.encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class SourceSnapshot:
    """어느 시점에 그 파일이 어떤 내용이었는지 한 건.

    같은 파일이 자라면 내용 해시가 달라지므로 스냅샷이 여러 건 쌓인다.
    이전 스냅샷은 지우지 않는다 — 원문 보관소의 목적이 그것이다.
    """

    identity: SourceIdentity
    content_sha256: str
    size_bytes: int
    observed_at: datetime
    revision: int
    modified_at: datetime | None = None

    def __post_init__(self) -> None:
        RawObject(self.content_sha256, self.size_bytes)
        if self.revision < 1:
            raise RawArchiveError("revision must be >= 1")
        if self.observed_at.tzinfo is None:
            raise RawArchiveError("observed_at must be timezone-aware")
        if self.modified_at is not None and self.modified_at.tzinfo is None:
            raise RawArchiveError("modified_at must be timezone-aware")

    @property
    def key(self) -> tuple[str, int]:
        """스냅샷의 정체는 (파일, 개정번호)다.

        내용 해시만으로 정체를 만들면 파일이 A→B→A 로 되돌아갈 때 이전 A 스냅샷과
        키가 충돌해 조용히 덮어쓰게 된다(2026-12-03 스키마 리뷰에서 확인).
        """
        return (self.identity.fingerprint, self.revision)
