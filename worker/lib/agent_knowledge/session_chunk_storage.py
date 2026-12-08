"""Shared deterministic sizing and identity rules for session-memory chunk splits.

This module intentionally has no embedding/runtime imports so lightweight CLI
startup can use the storage identity rules without loading the brain runtime.
"""

from __future__ import annotations

import hashlib
from collections.abc import Iterator

DEFAULT_OVERSIZED_THRESHOLD_BYTES = 524288
DEFAULT_MAX_BYTES = 524288


def derived_chunk_id(original_chunk_id: str, part_index: int) -> str:
    original = str(original_chunk_id)
    part = int(part_index)
    suffix = f"__split_{part:04d}"
    if len(original) + len(suffix) <= 64:
        return original + suffix
    digest = hashlib.sha256(f"{original}\x00{part}".encode("utf-8")).hexdigest()
    prefix_len = 16
    part_str = str(part)
    available = 64 - prefix_len - 2 - len(part_str)
    hash_len = min(32, available)
    if hash_len < 1:
        return (digest + part_str)[:64]
    return f"{original[:prefix_len]}_{digest[:hash_len]}_{part_str}"


def derived_split_part_index(original_chunk_id: str, candidate_chunk_id: str) -> int | None:
    original = str(original_chunk_id)
    candidate = str(candidate_chunk_id)
    if not candidate or candidate == original:
        return None
    readable_suffix = "__split_"
    if candidate.startswith(original + readable_suffix):
        raw_part = candidate[len(original + readable_suffix):]
    else:
        prefix = original[:16] + "_"
        if not candidate.startswith(prefix) or "_" not in candidate[len(prefix):]:
            return None
        raw_part = candidate.rsplit("_", 1)[-1]
    if not raw_part.isdigit():
        return None
    part = int(raw_part)
    if derived_chunk_id(original, part) != candidate:
        return None
    return part


def _iter_utf8_chunks(text: str, *, max_chunk_bytes: int) -> Iterator[str]:
    total_chars = len(text)
    char_offset = 0
    carry = b""
    while True:
        more_source = char_offset < total_chars
        if more_source:
            # One extra character provides the look-ahead byte needed to detect
            # a UTF-8 continuation at the cut, matching the byte-slice version.
            window = text[char_offset:char_offset + max_chunk_bytes + 1]
            char_offset += len(window)
            data = carry + window.encode("utf-8", errors="strict")
            more_source = char_offset < total_chars
        else:
            data = carry

        # Drain every complete chunk from this window so the carry cannot grow
        # across iterations (bounded by one window plus one partial chunk).
        while len(data) > max_chunk_bytes:
            end = max_chunk_bytes
            # Back up if the cut lands on a UTF-8 continuation byte (0b10xxxxxx).
            while end > 0 and (data[end] & 0xC0) == 0x80:
                end -= 1
            if end <= 0:
                raise ValueError("unable to advance UTF-8 chunk boundary")
            yield data[:end].decode("utf-8", errors="strict")
            data = data[end:]

        if not more_source:
            if data:
                yield data.decode("utf-8", errors="strict")
            return
        carry = data


def iter_utf8_chunks(text: str, *, max_chunk_bytes: int) -> Iterator[str]:
    if not isinstance(text, str):
        raise TypeError("embedding input must be a string")
    if text == "":
        raise ValueError("embedding input must not be empty")
    if max_chunk_bytes < 4:
        raise ValueError("max_chunk_bytes must be >= 4")
    yield from _iter_utf8_chunks(text, max_chunk_bytes=max_chunk_bytes)


def split_oversized_utf8(text: str, *, max_bytes: int = DEFAULT_MAX_BYTES) -> tuple[str, ...]:
    if len(text.encode("utf-8")) <= max_bytes:
        return (text,)
    if max_bytes < 4:
        raise ValueError("max_bytes must be >= 4")
    return tuple(iter_utf8_chunks(text, max_chunk_bytes=max_bytes))
