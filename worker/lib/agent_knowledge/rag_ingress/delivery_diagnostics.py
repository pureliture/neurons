"""Redaction-safe structured counters for delivery exception classification.

Only fixed tokens (exception class/module, reason code, stage) are emitted.
Exception text, payload bodies and selector values never enter the log line.
"""
from __future__ import annotations

import json
import os
import re
import sys
import traceback

_TOKEN_ALLOWED = frozenset("abcdefghijklmnopqrstuvwxyz0123456789_")
_CLASS_ALLOWED = frozenset(
    "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_"
)
_MODULE_ALLOWED = frozenset("abcdefghijklmnopqrstuvwxyz0123456789_.")
_UNCLASSIFIED = "unclassified"
_SITE_FILES = frozenset(
    {
        "source_revision.py",
        "document_model.py",
        "couchdb_http_store.py",
        "session_memory_materializer.py",
        "source_store.py",
        "couchdb_delivery_backend.py",
        "tool_evidence_bundler.py",
        "current_source_supersession.py",
        "pg_backfill.py",
        "rag_ready_document.py",
        "delivery_executor.py",
    }
)
_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")
_SITE_ALLOWED = frozenset(
    "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_.:|"
)


def safe_token(value: object) -> str:
    token = str(value or "").strip().lower()
    if not token or any(char not in _TOKEN_ALLOWED for char in token):
        return _UNCLASSIFIED
    return token


def safe_class(value: object) -> str:
    """Keep the exact exception class name; reject anything not identifier-like."""

    name = str(value or "").strip()
    if not name or len(name) > 128 or any(char not in _CLASS_ALLOWED for char in name):
        return _UNCLASSIFIED
    return name


def safe_reason_code(value: object) -> str:
    """Accept only colon-joined fixed identifiers (no free-form exception text)."""

    code = str(value or "").strip().lower()
    parts = code.split(":")
    if (
        not code
        or len(code) > 128
        or any(not part or any(char not in _TOKEN_ALLOWED for char in part) for part in parts)
    ):
        return _UNCLASSIFIED
    return code


def safe_site(value: object) -> str:
    """Accept only whitelisted code-location tokens (file:function:line)."""

    site = str(value or "").strip()
    if (
        not site
        or len(site) > 512
        or any(char not in _SITE_ALLOWED for char in site)
    ):
        return _UNCLASSIFIED
    return site


def safe_exception_site(exc: BaseException | None) -> str:
    """Whitelisted code location only: file:function:line, never source text."""

    if exc is None:
        return _UNCLASSIFIED
    try:
        frames = []
        for frame in reversed(traceback.extract_tb(exc.__traceback__)):
            filename = os.path.basename(frame.filename)
            if filename not in _SITE_FILES or not _IDENTIFIER.fullmatch(frame.name or ""):
                continue
            lineno = frame.lineno
            if not isinstance(lineno, int) or not 0 < lineno < 100000:
                continue
            frames.append(f"{filename}:{frame.name}:{lineno}")
            if len(frames) == 4:
                break
        return "|".join(frames) if frames else _UNCLASSIFIED
    except Exception:  # noqa: BLE001 - diagnostics must never fail delivery
        return _UNCLASSIFIED


def emit_delivery_exception_diagnostic(
    *,
    phase: str,
    outcome: str,
    stage: str,
    exception_type: str,
    exception_module: str,
    reason_code: str,
    exception_site: str = _UNCLASSIFIED,
) -> None:
    """Append one JSON counter line; diagnostics never change delivery flow."""

    module = str(exception_module or "").strip().lower()
    if not module or any(char not in _MODULE_ALLOWED for char in module):
        module = _UNCLASSIFIED
    try:
        print(
            json.dumps(
                {
                    "event": "delivery_exception_diagnostic",
                    "phase": safe_token(phase),
                    "outcome": safe_token(outcome),
                    "stage": safe_token(stage),
                    "exception_type": safe_class(exception_type),
                    "exception_module": module,
                    "reason_code": safe_reason_code(reason_code),
                    "exception_site": safe_site(exception_site),
                    "count": 1,
                },
                sort_keys=True,
            ),
            file=sys.stderr,
            flush=True,
        )
    except Exception:  # noqa: BLE001 - diagnostics must never fail delivery
        pass
