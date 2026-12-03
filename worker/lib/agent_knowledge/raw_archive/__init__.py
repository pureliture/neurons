"""원문 트랜스크립트 보관소.

CouchDB `transcript_source` 는 redacted 파생본 저장소이고, 이 패키지는 그 원본
바이트를 불변으로 보관하는 별도 경로다. 두 저장소를 섞지 않는다.
"""

from .models import RawObject, SourceIdentity, SourceSnapshot, object_key, sha256_hex

__all__ = [
    "RawObject",
    "SourceIdentity",
    "SourceSnapshot",
    "object_key",
    "sha256_hex",
]
