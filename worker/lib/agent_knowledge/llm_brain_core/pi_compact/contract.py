"""Contract helpers shared by Pi extraction and its correction CLI lane.

Both paths derive candidate tokens from the same bounded target records and
apply the same fallback for an absent model supplied state change.
"""

from __future__ import annotations

import re
from typing import Any

_CANDIDATE_TOKEN_RE = re.compile(r"[A-Z][A-Z0-9_]{3,}")


def candidate_tokens(window: Any) -> tuple[str, ...]:
    """Return sorted, unique uppercase tokens from target redacted text."""
    return tuple(
        sorted(
            {
                token
                for record in window.target_records
                for token in _CANDIDATE_TOKEN_RE.findall(str(record.redacted_text))
            }
        )
    )


def normalize_state_change(value: Any) -> str:
    """Keep a supplied non-empty string; otherwise use the asserted fallback."""
    return value if isinstance(value, str) and value else "asserted"
