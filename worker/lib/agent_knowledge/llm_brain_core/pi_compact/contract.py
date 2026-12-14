"""Contract helpers shared by Pi extraction and its correction CLI lane.

Both paths derive candidate tokens from the same bounded target records and
apply the same fallback for an absent model supplied state change.
"""

from __future__ import annotations

import re
from typing import Any

_CANDIDATE_TOKEN_RE = re.compile(r"[A-Z][A-Z0-9_]{3,}")


def candidate_tokens(window: Any) -> tuple[str, ...]:
    """Return sorted, unique uppercase tokens from this window's target spans.

    A record split across windows appears whole in every window's
    target_records, but only the bytes inside this window's target_spans are
    evidence for this window. When a span carries the slicer's authoritative
    record_start_offset, tokens are read from that span's slice only. Spans
    without it (legacy/duck-typed windows) fall back to the full record, and
    a window with no spans at all keeps the previous full-record scan.
    """
    records = {
        int(record.source_ordinal): record for record in window.target_records
    }
    tokens: set[str] = set()
    spans = getattr(window, "target_spans", ()) or ()
    if not spans:
        for record in records.values():
            tokens.update(_CANDIDATE_TOKEN_RE.findall(str(record.redacted_text)))
        return tuple(sorted(tokens))
    for span in spans:
        record = records.get(int(span.source_ordinal))
        if record is None:
            continue
        base = getattr(span, "record_start_offset", None)
        if base is None:
            tokens.update(_CANDIDATE_TOKEN_RE.findall(str(record.redacted_text)))
            continue
        raw = str(record.redacted_text).encode("utf-8")
        lo = max(0, int(span.redacted_utf8_start) - int(base))
        hi = max(lo, int(span.redacted_utf8_end) - int(base))
        tokens.update(
            _CANDIDATE_TOKEN_RE.findall(raw[lo:hi].decode("utf-8", errors="ignore"))
        )
    return tuple(sorted(tokens))


def normalize_state_change(value: Any) -> str:
    """Keep a supplied non-empty string; otherwise use the asserted fallback."""
    return value if isinstance(value, str) and value else "asserted"
