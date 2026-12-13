"""Redaction memo cache accounting must measure UTF-8 bytes, not characters."""

from agent_knowledge import redaction
from agent_knowledge.redaction import redact_text_v2


def _reset_cache() -> None:
    with redaction._REDACTION_CACHE_LOCK:
        redaction._REDACTION_CACHE.clear()
        redaction._REDACTION_CACHE_BYTES = 0


def _actual_cached_bytes() -> int:
    return sum(
        len(value.encode("utf-8", "surrogatepass"))
        for value in redaction._REDACTION_CACHE.values()
    )


def test_redaction_cache_per_item_limit_counts_utf8_bytes() -> None:
    _reset_cache()
    try:
        # 300k four-byte emoji: 300k characters but 1.2MB of UTF-8, above the
        # 1MiB per-item cap. It must not be retained in the cache.
        text = "\U0001f600" * 300_000
        assert redact_text_v2(text) == text
        assert redaction._REDACTION_CACHE == {}
        assert redaction._REDACTION_CACHE_BYTES == 0
    finally:
        _reset_cache()


def test_redaction_cache_total_limit_counts_utf8_bytes() -> None:
    _reset_cache()
    try:
        # 12 distinct entries of ~800KB UTF-8 each: 2.4M characters total
        # (under the 8MiB character accounting) but ~9.6MB of UTF-8 bytes,
        # above the 8MiB total cap, so the oldest entries must be evicted.
        for index in range(12):
            text = "\U0001f600" * 200_000 + str(index)
            assert redact_text_v2(text) == text
        assert _actual_cached_bytes() <= redaction._REDACTION_CACHE_MAX_BYTES
        assert redaction._REDACTION_CACHE_BYTES == _actual_cached_bytes()
    finally:
        _reset_cache()
