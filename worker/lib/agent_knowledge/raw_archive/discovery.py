"""원문 파일 탐색.

여기서는 파일 목록과 신원만 만든다. 내용은 읽지 않는다 — 읽는 것은 수집기 몫이고,
탐색 단계에서 내용을 읽으면 대량 스캔이 느려지고 실수로 본문이 로그에 남을 위험이 생긴다.

경로 규칙은 제공자마다 다르고 자주 바뀐다. 그래서 기본 규칙을 코드에 박아두되
호출자가 :class:`Locator` 목록을 직접 넘길 수 있게 열어둔다.
"""

from __future__ import annotations

from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from pathlib import Path

from .models import KNOWN_PROVIDERS, RawArchiveError, SourceIdentity


@dataclass(frozen=True)
class Locator:
    """제공자 하나의 파일 위치 규칙.

    ``pattern`` 은 홈 디렉터리 기준 상대 경로이며 ``glob`` 문법을 쓴다.
    """

    provider: str
    pattern: str
    suffix: str = ""

    def __post_init__(self) -> None:
        if self.provider not in KNOWN_PROVIDERS:
            raise RawArchiveError(f"unknown provider: {self.provider!r}")
        if not self.pattern:
            raise RawArchiveError("pattern is required")


@dataclass(frozen=True)
class DiscoveredFile:
    path: Path
    identity: SourceIdentity

    @property
    def size_bytes(self) -> int:
        return self.path.stat().st_size


# 기본 규칙. 실제 환경에서 확인한 위치만 넣는다(2026-12-03).
DEFAULT_LOCATORS: tuple[Locator, ...] = (
    Locator("claude", ".claude/projects/*/*.jsonl"),
    Locator("codex", ".codex/sessions/*/*/*.jsonl"),
    Locator("hermes", ".hermes/profiles/*/sessions/*.json"),
    Locator("hermes", ".hermes/sessions/*.json"),
)


def discover(
    *,
    home: Path,
    machine_id: str,
    locators: Iterable[Locator] = DEFAULT_LOCATORS,
    limit: int | None = None,
) -> Iterator[DiscoveredFile]:
    """규칙에 맞는 파일을 돌려준다. 심볼릭 링크는 따라가지 않는다.

    ``machine_id`` 는 호출자가 정한다. 호스트 이름을 쓰지 않는 이유는 이름이 바뀌어도
    같은 기계로 이어져야 하기 때문이다.
    """
    if not machine_id:
        raise RawArchiveError("machine_id is required")

    emitted = 0
    for locator in locators:
        for path in sorted(home.glob(locator.pattern)):
            if not path.is_file() or path.is_symlink():
                continue
            if locator.suffix and not path.name.endswith(locator.suffix):
                continue
            relative = path.relative_to(home)
            identity = SourceIdentity(
                provider=locator.provider,
                machine_id=machine_id,
                source_path=str(relative),
                session_hint=path.stem,
            )
            yield DiscoveredFile(path=path, identity=identity)
            emitted += 1
            if limit is not None and emitted >= limit:
                return
