"""Pi v1.7.0 RPC extraction over an already-bounded extraction window.

Scope: one correlated JSONL prompt per window, strict output schema,
consumer-side evidence attribution against the window's redacted UTF-8 byte
spans, and fail-closed process handling. Pi owns transcript compaction,
transport retry and schema-constrained generation; none of those are
reimplemented here.

No raw transcript, quote, secret, or private path is written to a result, an
exception, or a log. Source-derived timestamps come only from SourceRecord.
"""

from __future__ import annotations

import hashlib
import json
import math
import os
import queue
import re
import signal
import subprocess
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Protocol, runtime_checkable

from ...public_safe_util import (
    OPAQUE_ID_RE,
    SafeReasonCode,
    ensure_public_safe,
    sanitize_http_status,
)
from . import contract
from .models import (
    EvidenceRef,
    ExtractedEntity,
    ExtractedFact,
    ExtractionResult,
    ExtractionWindow,
    ModelEvidenceQuote,
    SourceSpan,
    stable_fact_id,
    stable_operation_id,
)


_EVIDENCE_SCHEMA: dict[str, Any] = {
    "type": "object",
    "additionalProperties": False,
    "required": ["source_ordinal", "exact_quote"],
    "properties": {
        "source_ordinal": {"type": "integer"},
        "exact_quote": {"type": "string", "minLength": 1},
    },
}

_ENTITY_SCHEMA: dict[str, Any] = {
    "type": "object",
    "additionalProperties": False,
    "required": ["canonical_key", "name", "entity_type", "summary", "evidence"],
    "properties": {
        "canonical_key": {"type": "string", "minLength": 1},
        "name": {"type": "string", "minLength": 1},
        "entity_type": {"type": "string", "minLength": 1},
        "summary": {"type": "string"},
        "evidence": {"type": "array", "items": _EVIDENCE_SCHEMA},
    },
}

_FACT_SCHEMA: dict[str, Any] = {
    "type": "object",
    "additionalProperties": False,
    "required": [
        "fact_id",
        "slot_key",
        "subject_key",
        "predicate",
        "object_value",
        "object_entity_key",
        "fact_text",
        "slot_cardinality",
        "state_change",
        "prior_value_hint",
        "evidence",
    ],
    "properties": {
        "fact_id": {"type": "string", "minLength": 1},
        "slot_key": {"type": "string", "minLength": 1},
        "subject_key": {"type": "string", "minLength": 1},
        "predicate": {"type": "string", "minLength": 1},
        "object_value": {"type": ["string", "null"]},
        "object_entity_key": {"type": ["string", "null"]},
        "fact_text": {"type": "string", "minLength": 1},
        "slot_cardinality": {"type": "string", "minLength": 1},
        "state_change": {"type": "string"},
        "prior_value_hint": {"type": ["string", "null"]},
        "evidence": {"type": "array", "items": _EVIDENCE_SCHEMA},
    },
}

PI_GRAPH_SCHEMA: dict[str, Any] = {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "type": "object",
    "additionalProperties": False,
    "required": ["entities", "facts"],
    "properties": {
        "entities": {"type": "array", "items": _ENTITY_SCHEMA},
        "facts": {"type": "array", "items": _FACT_SCHEMA},
    },
}

_DEFAULT_TIMEOUT_SECONDS = 600
_DEFAULT_STREAM_IDLE_TIMEOUT_SECONDS = 300
_DEFAULT_MAX_OUTPUT_BYTES = 2 * 1024 * 1024
_DEFAULT_MAX_STREAM_BYTES = 32 * 1024 * 1024
_DEFAULT_MAX_TRUNCATION_RETRIES = 2
_DEFAULT_MAX_INVALID_JSON_RETRIES = 2
_DEFAULT_RETRY_BACKOFF_SECONDS = 0.5
_MAX_RETRY_BACKOFF_SECONDS = 5.0
_DEFAULT_MAX_SPLIT_DEPTH = 6
MAX_SPLIT_DEPTH_CAP = 8
_MAX_TOTAL_CALLS_CAP = 512
_DEFAULT_MAX_PUBLIC_SAFETY_RETRIES = 1
_MIN_SINGLE_RECORD_SPLIT_BYTES = 256
_MAX_SPLIT_CONTEXT_CHARS = 4096
_VALID_JSON_ESCAPES: frozenset[str] = frozenset({'"', "\\", "/", "b", "f", "n", "r", "t", "u"})
_HEX_DIGITS: frozenset[str] = frozenset("0123456789abcdefABCDEF")
_MAX_STDERR_CAPTURE_BYTES = 8192
_BLOCKING_UI_METHODS: frozenset[str] = frozenset({"select", "confirm", "input", "editor"})
_TRUNCATION_STOP_REASONS: frozenset[str] = frozenset(
    {"length", "max_tokens", "max_output_tokens"}
)
_STREAM_CAP_SENTINEL = object()

# Graph-runtime image contract: nonroot home, isolated temp dir, empty cwd.
_PI_HOME = "/home/appuser"
_PI_TMPDIR = "/tmp/pi-work"
_PI_WORK_CWD = "/var/empty-pi-cwd"

# Only model credentials and TLS/proxy egress variables may cross into Pi.
# DB, queue, cluster and other infrastructure credentials are never inherited.
_ALLOWED_AUTH_ENV_NAMES: frozenset[str] = frozenset(
    {
        "ANTHROPIC_API_KEY",
        "ANTHROPIC_AUTH_TOKEN",
        "ANTHROPIC_BASE_URL",
        "OPENAI_API_KEY",
        "OPENAI_BASE_URL",
        "GOOGLE_API_KEY",
        "GEMINI_API_KEY",
        "OPENROUTER_API_KEY",
        "LLM_BRAIN_LLM_API_KEY",
        "LLM_BRAIN_LLM_BASE_URL",
        "OPENCODE_API_KEY",
    }
)
_ALLOWED_TLS_ENV_NAMES: frozenset[str] = frozenset(
    {
        "SSL_CERT_FILE",
        "SSL_CERT_DIR",
        "NODE_EXTRA_CA_CERTS",
        "HTTPS_PROXY",
        "HTTP_PROXY",
        "NO_PROXY",
    }
)


_PI_RPC_REASON_RULES: tuple[tuple[str, str], ...] = (
    ("timed out", SafeReasonCode.PI_RPC_TIMEOUT.value),
    ("stream closed", SafeReasonCode.PI_RPC_STREAM_CLOSED.value),
    ("handled without a run", SafeReasonCode.PI_RPC_DECLINED.value),
    ("command failed", SafeReasonCode.PI_RPC_DECLINED.value),
    ("not acknowledged", SafeReasonCode.PI_RPC_NOT_SETTLED.value),
    ("did not settle", SafeReasonCode.PI_RPC_NOT_SETTLED.value),
    ("no final assistant result", SafeReasonCode.PI_RPC_NO_RESULT.value),
    ("truncated", SafeReasonCode.PI_RPC_TRUNCATED.value),
    ("provider request failed", SafeReasonCode.PI_RPC_PROVIDER_ERROR.value),
    ("could not accept prompt", SafeReasonCode.PI_RPC_PROCESS.value),
    ("interactive ui", SafeReasonCode.PI_RPC_DECLINED.value),
    ("aborted", SafeReasonCode.PI_RPC_NOT_SETTLED.value),
    ("could not start", SafeReasonCode.PI_RPC_PROCESS.value),
    ("no stdin/stdout", SafeReasonCode.PI_RPC_PROCESS.value),
    ("evidence", SafeReasonCode.PI_RPC_EVIDENCE_INVALID.value),
    ("window", SafeReasonCode.PI_RPC_PRECONDITION_FAILED.value),
    ("json", SafeReasonCode.PI_RPC_INVALID_JSON.value),
)


def _pi_rpc_reason(message: str) -> str:
    lowered = message.lower()
    for needle, reason in _PI_RPC_REASON_RULES:
        if needle in lowered:
            return reason
    return SafeReasonCode.PI_RPC_INVALID_OUTPUT.value


class PiRpcError(RuntimeError):
    def __init__(
        self,
        message: str,
        reason_code: str | None = None,
        http_status: int | None = None,
        *,
        detail_kind: str = "",
        expected_count: int | None = None,
        actual_count: int | None = None,
        json_diag: Mapping[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.reason_code = reason_code or _pi_rpc_reason(message)
        self.http_status = sanitize_http_status(http_status)
        self.detail_kind = detail_kind
        self.expected_count = expected_count
        self.actual_count = actual_count
        self.json_diag = dict(json_diag) if isinstance(json_diag, Mapping) else None


@runtime_checkable
class PiPromptClient(Protocol):
    def prompt(self, message: str) -> str: ...


def _digest(text: str) -> str:
    return "sha256:" + hashlib.sha256(text.encode("utf-8")).hexdigest()


def _validate_strict(value: Any, schema: Mapping[str, Any], path: str = "$") -> None:
    """Validate the JSON Schema subset used by PI_GRAPH_SCHEMA."""
    expected = schema.get("type")
    expected_types = expected if isinstance(expected, list) else [expected]
    if "object" in expected_types:
        if not isinstance(value, dict):
            raise PiRpcError(
                f"pi rpc output {path} must be an object",
                detail_kind="pi_rpc_schema_type_mismatch",
            )
        properties = schema.get("properties", {})
        if schema.get("additionalProperties") is False:
            if set(value) - set(properties):
                raise PiRpcError(
                    f"pi rpc output {path} has unexpected fields",
                    detail_kind="pi_rpc_schema_unexpected_field",
                )
        for key in schema.get("required", ()):
            if key not in value:
                raise PiRpcError(
                    f"pi rpc output {path} is missing a required field",
                    detail_kind="pi_rpc_schema_missing_field",
                )
        for key, item in value.items():
            if key in properties:
                _validate_strict(item, properties[key], f"{path}.{key}")
        return
    if value is None:
        if "null" in expected_types:
            return
        raise PiRpcError(
            f"pi rpc output {path} must not be null",
            detail_kind="pi_rpc_schema_type_mismatch",
        )
    if "array" in expected_types:
        if not isinstance(value, list):
            raise PiRpcError(
                f"pi rpc output {path} must be an array",
                detail_kind="pi_rpc_schema_type_mismatch",
            )
        items = schema.get("items")
        if isinstance(items, Mapping):
            for index, item in enumerate(value):
                _validate_strict(item, items, f"{path}[{index}]")
        return
    if "string" in expected_types:
        if not isinstance(value, str):
            raise PiRpcError(
                f"pi rpc output {path} must be a string",
                detail_kind="pi_rpc_schema_type_mismatch",
            )
        if len(value) < int(schema.get("minLength", 0)):
            raise PiRpcError(
                f"pi rpc output {path} is too short",
                detail_kind="pi_rpc_schema_length_invalid",
            )
        max_length = schema.get("maxLength")
        if max_length is not None and len(value) > int(max_length):
            raise PiRpcError(
                f"pi rpc output {path} is too long",
                detail_kind="pi_rpc_schema_length_invalid",
            )
        return
    if "integer" in expected_types:
        if isinstance(value, bool) or not isinstance(value, int):
            raise PiRpcError(
                f"pi rpc output {path} must be an integer",
                detail_kind="pi_rpc_schema_type_mismatch",
            )
        return
    raise PiRpcError(
        f"pi rpc output {path} has an unsupported type",
        detail_kind="pi_rpc_schema_type_mismatch",
    )


def _child_env(passthrough_names: Sequence[str]) -> dict[str, str]:
    """Build the exact child environment; never copy os.environ wholesale."""
    env: dict[str, str] = {}
    path = os.environ.get("PATH")
    if path is not None:
        env["PATH"] = path
    env["HOME"] = _PI_HOME
    env["TMPDIR"] = _PI_TMPDIR
    for name in passthrough_names:
        if name not in _ALLOWED_AUTH_ENV_NAMES and name not in _ALLOWED_TLS_ENV_NAMES:
            raise PiRpcError("pi rpc environment name is not allowed")
        value = os.environ.get(name)
        if value is not None:
            env[name] = value
    return env


def _text_from_content_blocks(content: Any) -> str | None:
    """Join text blocks only; thinking/tool blocks are never read or retained."""
    if not isinstance(content, list):
        return None
    parts: list[str] = []
    for block in content:
        if not isinstance(block, Mapping) or block.get("type") != "text":
            continue
        text = block.get("text")
        if isinstance(text, str):
            parts.append(text)
    return "".join(parts) if parts else None


def _message_end_text(record: Mapping[str, Any]) -> str | None:
    """Read authoritative final assistant text from a Pi message_end event."""
    message = record.get("message")
    if not isinstance(message, Mapping) or message.get("role") != "assistant":
        return None
    content = message.get("content")
    if isinstance(content, str):
        return content
    return _text_from_content_blocks(content)


def _normalize_stop_reason(record: Mapping[str, Any]) -> str:
    """Normalize stop/finish reasons from Pi events and nested messages."""
    candidates: list[Any] = [
        record.get(key)
        for key in ("stopReason", "stop_reason", "finishReason", "finish_reason", "reason")
    ]
    nested_message = record.get("message")
    if isinstance(nested_message, Mapping):
        candidates.extend(
            nested_message.get(key)
            for key in ("stopReason", "stop_reason", "finishReason", "finish_reason")
        )
    for raw in candidates:
        if isinstance(raw, str):
            token = raw.strip().lower()
            if token in _TRUNCATION_STOP_REASONS:
                return "length"
            if token:
                return token
    return ""


_PI_RPC_AUTH_ERROR_RE = re.compile(
    r"no api key|api key|apikey|unauthorized|authentication|invalid_api_key|invalid key|forbidden|credentials|\b(?:401|403)\b"
)
_PI_RPC_RATE_LIMITED_RE = re.compile(
    r"rate limit|rate_limit|too many requests|quota|\b429\b"
)
_PI_RPC_MODEL_NOT_FOUND_RE = re.compile(
    r"model not found|unknown model|no model selected|model_not_found|\b404\b"
)


def _provider_error_text(value: Any, *, depth: int = 0) -> str:
    if isinstance(value, str):
        return value.strip()
    if not isinstance(value, Mapping) or depth > 1:
        return ""
    parts: list[str] = []
    for key in ("errorMessage", "message", "error", "reason", "code", "status"):
        item = value.get(key)
        if isinstance(item, str) and item.strip():
            parts.append(item.strip())
        elif isinstance(item, int) and not isinstance(item, bool):
            parts.append(str(item))
        elif isinstance(item, Mapping):
            nested = _provider_error_text(item, depth=depth + 1)
            if nested:
                parts.append(nested)
    return " ".join(parts)


def _classify_provider_error(raw: Any) -> str | None:
    """Classify provider diagnostics without retaining or emitting raw text."""
    text = _provider_error_text(raw).lower()
    if not text:
        return None
    if _PI_RPC_AUTH_ERROR_RE.search(text):
        return SafeReasonCode.PI_RPC_AUTH_ERROR.value
    if _PI_RPC_RATE_LIMITED_RE.search(text):
        return SafeReasonCode.PI_RPC_RATE_LIMITED.value
    if _PI_RPC_MODEL_NOT_FOUND_RE.search(text):
        return SafeReasonCode.PI_RPC_MODEL_NOT_FOUND.value
    return SafeReasonCode.PI_RPC_PROVIDER_ERROR.value


_PI_RPC_HTTP_STATUS_RE = re.compile(
    r"\b(400|401|403|404|408|409|422|429|500|502|503|504)\b"
)


def _explicit_http_status(value: Any, *, depth: int = 0) -> int | None:
    if not isinstance(value, Mapping) or depth > 1:
        return None
    for key in ("status", "status_code"):
        item = value.get(key)
        if isinstance(item, int) and not isinstance(item, bool):
            status = sanitize_http_status(item)
            if status is not None:
                return status
        elif isinstance(item, Mapping):
            status = _explicit_http_status(item, depth=depth + 1)
            if status is not None:
                return status
    for key in ("error", "errorMessage", "message"):
        item = value.get(key)
        if isinstance(item, Mapping):
            status = _explicit_http_status(item, depth=depth + 1)
            if status is not None:
                return status
    return None


def _extract_safe_http_status(raw: Any) -> int | None:
    """Extract only a closed HTTP status token from structured provider data."""
    explicit = _explicit_http_status(raw)
    if explicit is not None:
        return explicit
    text = _provider_error_text(raw)
    if not text:
        return None
    match = _PI_RPC_HTTP_STATUS_RE.search(text)
    return int(match.group(1)) if match else None


class PiRpcClient:
    """One correlated Pi JSONL prompt command with a bounded process group."""

    def __init__(
        self,
        *,
        executable: str = "pi",
        provider: str = "",
        model: str = "",
        timeout_seconds: float = _DEFAULT_TIMEOUT_SECONDS,
        stream_idle_timeout_seconds: float | None = _DEFAULT_STREAM_IDLE_TIMEOUT_SECONDS,
        max_output_bytes: int = _DEFAULT_MAX_OUTPUT_BYTES,
        max_stream_bytes: int = _DEFAULT_MAX_STREAM_BYTES,
        passthrough_env_names: Sequence[str] = (),
    ) -> None:
        self._executable = executable
        self._provider = provider
        self._model = model
        raw_timeout = float(timeout_seconds)
        self._timeout_seconds = raw_timeout if raw_timeout > 0 else 1.0
        if stream_idle_timeout_seconds is None:
            self._stream_idle_timeout_seconds: float | None = None
        else:
            raw_idle = float(stream_idle_timeout_seconds)
            self._stream_idle_timeout_seconds = (
                min(self._timeout_seconds, raw_idle) if raw_idle > 0 else None
            )
        self._max_output_bytes = max(1, int(max_output_bytes))
        self._max_stream_bytes = max(1, int(max_stream_bytes))
        self._passthrough_env_names = tuple(passthrough_env_names)
        self._next_request_id = 1

    @property
    def command(self) -> list[str]:
        cmd = [
            self._executable,
            "--mode",
            "rpc",
            "--no-session",
            "--no-tools",
            "--no-extensions",
            "--no-mcp",
            "--no-skills",
            "--no-context-files",
            "--no-approve",
        ]
        provider = self._provider.strip()
        model = self._model.strip()
        if provider and model:
            prefix = f"{provider}/"
            if model.startswith(prefix) and len(model) > len(prefix):
                model = model[len(prefix) :]
            cmd += ["--provider", provider]
        if model:
            cmd += ["--model", model]
        return cmd

    def prompt(self, message: str) -> str:
        """Run exactly one prompt command; never retry inside this client."""
        env = _child_env(self._passthrough_env_names)
        request_id = f"pi-extract-{self._next_request_id}"
        self._next_request_id += 1
        try:
            proc = subprocess.Popen(
                self.command,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                env=env,
                cwd=_PI_WORK_CWD,
                text=True,
                bufsize=1,
                start_new_session=True,
            )
        except OSError:
            raise PiRpcError("pi rpc process could not start") from None
        if proc.stdin is None or proc.stdout is None:
            self._terminate(proc)
            raise PiRpcError("pi rpc process has no stdin/stdout")
        lines: queue.SimpleQueue[Any] = queue.SimpleQueue()
        stderr_chunks: list[str] = []
        max_stream_bytes = self._max_stream_bytes

        def _reader() -> None:
            stream_bytes = 0
            try:
                for line in proc.stdout:
                    stream_bytes += len(line.encode("utf-8"))
                    if stream_bytes > max_stream_bytes:
                        lines.put((_STREAM_CAP_SENTINEL, stream_bytes))
                        return
                    lines.put(line)
            finally:
                lines.put(None)

        reader = threading.Thread(target=_reader, daemon=True)
        reader.start()
        stderr_reader: threading.Thread | None = None
        stderr_pipe = getattr(proc, "stderr", None)
        if stderr_pipe is not None:
            def _drain_stderr() -> None:
                captured = 0
                while True:
                    try:
                        chunk = stderr_pipe.read(1024)
                    except (OSError, ValueError):
                        break
                    if not chunk:
                        break
                    remaining = _MAX_STDERR_CAPTURE_BYTES - captured
                    if remaining > 0:
                        piece = chunk[:remaining]
                        stderr_chunks.append(piece)
                        captured += len(piece)

            stderr_reader = threading.Thread(target=_drain_stderr, daemon=True)
            stderr_reader.start()

        response_ok = False
        settled = False
        stream_closed = False
        final_text: str | None = None
        update_text: str | None = None
        saw_assistant_message_end = False
        last_stop_reason: str = ""
        truncation_detail_kind = ""
        last_error_reason: str | None = None
        last_http_status: int | None = None
        deadline = time.monotonic() + self._timeout_seconds
        try:
            try:
                proc.stdin.write(
                    json.dumps({"id": request_id, "type": "prompt", "message": message}) + "\n"
                )
                proc.stdin.flush()
            except OSError:
                self._terminate(proc, graceful=False)
                if stderr_reader is not None:
                    stderr_reader.join(timeout=1)
                stderr_text = "".join(stderr_chunks)
                stderr_reason = _classify_provider_error(stderr_text)
                raise PiRpcError(
                    "pi rpc process could not accept prompt",
                    reason_code=stderr_reason or SafeReasonCode.PI_RPC_PROCESS.value,
                    http_status=_extract_safe_http_status(stderr_text),
                ) from None
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise PiRpcError(
                        "pi rpc prompt timed out",
                        reason_code=SafeReasonCode.PI_RPC_TIMEOUT.value,
                        detail_kind="pi_rpc_total_timeout",
                    )
                wait_timeout = remaining
                idle_bounded = False
                if (
                    self._stream_idle_timeout_seconds is not None
                    and self._stream_idle_timeout_seconds < remaining
                ):
                    wait_timeout = self._stream_idle_timeout_seconds
                    idle_bounded = True
                try:
                    item = lines.get(timeout=wait_timeout)
                except queue.Empty:
                    is_idle = idle_bounded and (deadline - time.monotonic()) > 0
                    raise PiRpcError(
                        (
                            "pi rpc stream idle timed out"
                            if is_idle
                            else "pi rpc prompt timed out"
                        ),
                        reason_code=SafeReasonCode.PI_RPC_TIMEOUT.value,
                        detail_kind=(
                            "pi_rpc_stream_idle_timeout"
                            if is_idle
                            else "pi_rpc_total_timeout"
                        ),
                    ) from None
                if item is None:
                    stream_closed = True
                    break
                if (
                    isinstance(item, tuple)
                    and len(item) == 2
                    and item[0] is _STREAM_CAP_SENTINEL
                ):
                    final_text = None
                    update_text = None
                    observed_bytes = int(item[1])
                    raise PiRpcError(
                        "pi rpc assistant response truncated: stream exceeded byte cap",
                        reason_code=SafeReasonCode.PI_RPC_TRUNCATED.value,
                        detail_kind="pi_rpc_stream_cap_exceeded",
                        expected_count=self._max_stream_bytes,
                        actual_count=observed_bytes,
                    )
                line = str(item)
                try:
                    record = json.loads(line)
                except (json.JSONDecodeError, TypeError):
                    continue
                if not isinstance(record, dict):
                    continue
                kind = record.get("type")
                if kind == "message_update":
                    event = record.get("assistantMessageEvent")
                    if isinstance(event, Mapping):
                        if str(event.get("type", "")).startswith("toolcall_"):
                            raise PiRpcError("pi rpc produced a tool call")
                        if event.get("type") == "text_delta" and not isinstance(
                            event.get("delta"), str
                        ):
                            raise PiRpcError("pi rpc text delta was not text")
                        if event.get("type") == "error":
                            raw_error = event.get("error") or event.get("reason")
                            last_error_reason = _classify_provider_error(
                                raw_error
                            ) or SafeReasonCode.PI_RPC_PROVIDER_ERROR.value
                            last_http_status = (
                                _extract_safe_http_status(raw_error) or last_http_status
                            )
                        if _normalize_stop_reason(event) == "length":
                            final_text = None
                            update_text = None
                            last_stop_reason = "length"
                            truncation_detail_kind = "pi_rpc_stop_reason_length"
                            continue
                        event_text = _text_from_content_blocks(event.get("content"))
                        if event_text is not None:
                            byte_len = len(event_text.encode("utf-8"))
                            if byte_len > self._max_output_bytes:
                                final_text = None
                                update_text = None
                                raise PiRpcError(
                                    "pi rpc assistant response truncated: exceeded output byte cap",
                                    reason_code=SafeReasonCode.PI_RPC_TRUNCATED.value,
                                    detail_kind="pi_rpc_output_cap_exceeded",
                                    expected_count=self._max_output_bytes,
                                    actual_count=byte_len,
                                )
                            final_text = None
                            update_text = event_text
                            saw_assistant_message_end = False
                elif kind == "response":
                    if record.get("command") == "parse" and record.get("success") is False:
                        raise PiRpcError(
                            "pi rpc prompt command failed",
                            reason_code=SafeReasonCode.PI_RPC_DECLINED.value,
                        )
                    if record.get("id") != request_id or record.get("command") != "prompt":
                        continue
                    if record.get("success") is not True:
                        classified = _classify_provider_error(record.get("error"))
                        reason_code = (
                            classified
                            if classified
                            in {
                                SafeReasonCode.PI_RPC_AUTH_ERROR.value,
                                SafeReasonCode.PI_RPC_MODEL_NOT_FOUND.value,
                                SafeReasonCode.PI_RPC_RATE_LIMITED.value,
                            }
                            else SafeReasonCode.PI_RPC_DECLINED.value
                        )
                        raise PiRpcError(
                            "pi rpc prompt command failed",
                            reason_code=reason_code,
                            http_status=_extract_safe_http_status(record.get("error")),
                        )
                    data = record.get("data")
                    if isinstance(data, Mapping) and data.get("disposition") == "handled":
                        raise PiRpcError("pi rpc prompt was handled without a run")
                    response_ok = True
                elif kind == "message_end":
                    message_record = record.get("message")
                    if (
                        isinstance(message_record, Mapping)
                        and message_record.get("role") == "assistant"
                    ):
                        saw_assistant_message_end = True
                        stop_reason = _normalize_stop_reason(message_record)
                        if stop_reason in {"error", "aborted", "length"}:
                            final_text = None
                            update_text = None
                            last_stop_reason = stop_reason
                            if stop_reason == "length":
                                truncation_detail_kind = "pi_rpc_stop_reason_length"
                            elif stop_reason == "error":
                                raw_error = message_record.get("errorMessage")
                                last_error_reason = _classify_provider_error(
                                    raw_error
                                ) or SafeReasonCode.PI_RPC_PROVIDER_ERROR.value
                                last_http_status = (
                                    _extract_safe_http_status(raw_error) or last_http_status
                                )
                        elif last_stop_reason == "length" and not stop_reason:
                            final_text = None
                            update_text = None
                        else:
                            text = _message_end_text(record)
                            candidate_text = text if text is not None else update_text
                            if candidate_text is not None:
                                byte_len = len(candidate_text.encode("utf-8"))
                                if byte_len > self._max_output_bytes:
                                    final_text = None
                                    update_text = None
                                    raise PiRpcError(
                                        "pi rpc assistant response truncated: exceeded output byte cap",
                                        reason_code=SafeReasonCode.PI_RPC_TRUNCATED.value,
                                        detail_kind="pi_rpc_output_cap_exceeded",
                                        expected_count=self._max_output_bytes,
                                        actual_count=byte_len,
                                    )
                                final_text = candidate_text
                                update_text = None
                                last_stop_reason = stop_reason
                                truncation_detail_kind = ""
                                last_error_reason = None
                                last_http_status = None
                elif kind == "auto_retry_end":
                    if record.get("success") is False:
                        raw_error = record.get("finalError")
                        last_error_reason = (
                            _classify_provider_error(raw_error)
                            or last_error_reason
                            or SafeReasonCode.PI_RPC_PROVIDER_ERROR.value
                        )
                        last_http_status = (
                            _extract_safe_http_status(raw_error) or last_http_status
                        )
                elif kind == "extension_ui_request":
                    if str(record.get("method") or "") in _BLOCKING_UI_METHODS:
                        raise PiRpcError(
                            "pi rpc requested interactive ui",
                            reason_code=SafeReasonCode.PI_RPC_DECLINED.value,
                        )
                elif kind == "agent_settled":
                    if record.get("aborted") is not False:
                        raise PiRpcError("pi rpc agent settled aborted")
                    settled = True
                    break
        finally:
            try:
                proc.stdin.close()
            except (OSError, ValueError):
                pass
            self._terminate(proc, graceful=True)
            reader.join(timeout=1)
            if stderr_reader is not None:
                stderr_reader.join(timeout=1)
        if stream_closed:
            stderr_text = "".join(stderr_chunks)
            err_reason = last_error_reason or _classify_provider_error(stderr_text)
            reason_code = (
                err_reason
                if err_reason
                in {
                    SafeReasonCode.PI_RPC_AUTH_ERROR.value,
                    SafeReasonCode.PI_RPC_MODEL_NOT_FOUND.value,
                    SafeReasonCode.PI_RPC_RATE_LIMITED.value,
                }
                else SafeReasonCode.PI_RPC_STREAM_CLOSED.value
            )
            raise PiRpcError(
                "pi rpc stream closed before agent_settled",
                reason_code=reason_code,
                http_status=last_http_status or _extract_safe_http_status(stderr_text),
            )
        if not response_ok:
            raise PiRpcError("pi rpc prompt command was not acknowledged")
        if not settled:
            raise PiRpcError("pi rpc agent did not settle")
        if last_stop_reason == "length":
            raise PiRpcError(
                "pi rpc assistant response truncated",
                reason_code=SafeReasonCode.PI_RPC_TRUNCATED.value,
                detail_kind=truncation_detail_kind or "pi_rpc_stop_reason_length",
            )
        if last_stop_reason == "aborted":
            raise PiRpcError(
                "pi rpc assistant response aborted",
                reason_code=SafeReasonCode.PI_RPC_NOT_SETTLED.value,
            )
        if last_stop_reason == "error" or (
            final_text is None and last_error_reason is not None
        ):
            raise PiRpcError(
                "pi rpc provider request failed",
                reason_code=last_error_reason or SafeReasonCode.PI_RPC_PROVIDER_ERROR.value,
                http_status=last_http_status,
            )
        if not saw_assistant_message_end and update_text is not None:
            raise PiRpcError(
                "pi rpc assistant response truncated: missing message_end",
                reason_code=SafeReasonCode.PI_RPC_TRUNCATED.value,
                detail_kind="pi_rpc_missing_message_end",
            )
        if final_text is None:
            stderr_reason = _classify_provider_error("".join(stderr_chunks))
            if stderr_reason is not None:
                raise PiRpcError(
                    "pi rpc provider request failed",
                    reason_code=stderr_reason,
                    http_status=_extract_safe_http_status("".join(stderr_chunks)),
                )
            raise PiRpcError(
                "pi rpc produced no final assistant result",
                reason_code=SafeReasonCode.PI_RPC_NO_RESULT.value,
            )
        return final_text

    @staticmethod
    def _terminate(proc: subprocess.Popen[str], *, graceful: bool = True) -> None:
        """Close the process group; allow orderly stdin-EOF shutdown first."""
        if graceful:
            try:
                proc.wait(timeout=5)
                return
            except subprocess.TimeoutExpired:
                pass
        if proc.poll() is None:
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except (ProcessLookupError, PermissionError):
                try:
                    proc.kill()
                except OSError:
                    pass
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except (ProcessLookupError, PermissionError):
                pass
            proc.wait()


_FENCED_BLOCK_RE = re.compile(
    r"(`{3,}|~{3,})[A-Za-z0-9_+-]*[ \t]*(?:\r?\n)?(.*?)(?:\r?\n)?[ \t]*\1",
    re.DOTALL,
)
_OPENING_FENCE_RE = re.compile(r"(`{3,}|~{3,})[A-Za-z0-9_+-]*[ \t]*(?:\r?\n)?")
_XML_JSON_BLOCK_RE = re.compile(
    r"<(json|output|response|result)\b[^>]*>(.*?)</\1>",
    re.DOTALL | re.IGNORECASE,
)
_LEADING_THINKING_RE = re.compile(
    r"^\s*<(think|thought|reasoning)\b[^>]*>.*?</\1>\s*",
    re.DOTALL | re.IGNORECASE,
)
_TRAILING_THINKING_RE = re.compile(
    r"\s*<(think|thought|reasoning)\b[^>]*>.*?</\1>\s*$",
    re.DOTALL | re.IGNORECASE,
)
_EDGE_CHAR_CLASSES: frozenset[str] = frozenset({"{", "}", "[", "]", "`", '"', "'", "<", ">"})


def _is_schema_dict(value: Any) -> bool:
    return (
        isinstance(value, dict)
        and isinstance(value.get("entities"), list)
        and isinstance(value.get("facts"), list)
    )


def _is_strict_schema_dict(value: Any) -> bool:
    return _is_schema_dict(value) and set(value.keys()) == {"entities", "facts"}


def _merge_parsed_schema_objects(objects: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    entities: list[Any] = []
    facts: list[Any] = []
    for obj in objects:
        entities.extend(obj["entities"])
        facts.extend(obj["facts"])
    return {"entities": entities, "facts": facts}


def _strip_edge_thinking_blocks(text: str) -> tuple[str, bool]:
    current = text
    changed = False
    while True:
        updated = _LEADING_THINKING_RE.sub("", current, count=1)
        updated = _TRAILING_THINKING_RE.sub("", updated, count=1)
        if updated == current:
            break
        current = updated
        changed = True
    return (current.strip(), changed)


def _repair_safe_json_syntax(text: str) -> str | None:
    """Repair only non-structural JSON syntax errors without closing truncated data.

    Escapes invalid backslashes and unescaped ASCII control characters inside
    already-closed JSON string literals, strips non-string JSONC comments (failing
    closed on unclosed ``/*``), and strips trailing commas directly preceding
    ``}`` or ``]``. Returns None if any string or block comment is unclosed or
    no change is needed.
    """
    string_repaired: list[str] = []
    in_string = False
    index = 0
    length = len(text)
    while index < length:
        ch = text[index]
        if in_string:
            if ch == '"':
                in_string = False
                string_repaired.append(ch)
                index += 1
                continue
            if ch == "\\":
                if index + 1 >= length:
                    return None
                next_ch = text[index + 1]
                if next_ch == "u":
                    hex_slice = text[index + 2 : index + 6]
                    if len(hex_slice) == 4 and all(digit in _HEX_DIGITS for digit in hex_slice):
                        string_repaired.append("\\u")
                    else:
                        string_repaired.append("\\\\u")
                elif next_ch in _VALID_JSON_ESCAPES:
                    string_repaired.append("\\" + next_ch)
                else:
                    # Preserve literal backslashes (e.g. regex `\d+` or `\'`).
                    string_repaired.append("\\\\" + next_ch)
                index += 2
                continue
            codepoint = ord(ch)
            if codepoint < 0x20:
                if ch == "\n":
                    string_repaired.append("\\n")
                elif ch == "\r":
                    string_repaired.append("\\r")
                elif ch == "\t":
                    string_repaired.append("\\t")
                else:
                    string_repaired.append(f"\\u{codepoint:04x}")
                index += 1
                continue
            string_repaired.append(ch)
            index += 1
            continue
        if ch == '"':
            in_string = True
        string_repaired.append(ch)
        index += 1
    if in_string:
        return None

    stage1 = "".join(string_repaired)
    comment_stripped: list[str] = []
    in_string = False
    escaped = False
    pos = 0
    stage1_len = len(stage1)
    while pos < stage1_len:
        ch = stage1[pos]
        if in_string:
            comment_stripped.append(ch)
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == '"':
                in_string = False
            pos += 1
            continue
        if ch == '"':
            in_string = True
            comment_stripped.append(ch)
            pos += 1
            continue
        if ch == "/" and pos + 1 < stage1_len:
            next_ch = stage1[pos + 1]
            if next_ch == "/":
                pos += 2
                while pos < stage1_len and stage1[pos] != "\n":
                    pos += 1
                continue
            if next_ch == "*":
                close_idx = stage1.find("*/", pos + 2)
                if close_idx < 0:
                    return None
                comment_stripped.append(" ")
                pos = close_idx + 2
                continue
        comment_stripped.append(ch)
        pos += 1

    stage2 = "".join(comment_stripped)
    comma_repaired: list[str] = []
    in_string = False
    escaped = False
    stage2_len = len(stage2)
    for idx, ch in enumerate(stage2):
        if in_string:
            comma_repaired.append(ch)
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == '"':
                in_string = False
            continue
        if ch == '"':
            in_string = True
            comma_repaired.append(ch)
            continue
        if ch == ",":
            look = idx + 1
            while look < stage2_len and stage2[look] in " \t\r\n":
                look += 1
            if look < stage2_len and stage2[look] in "}]":
                continue
        comma_repaired.append(ch)
    result = "".join(comma_repaired)
    return result if result != text else None


def _try_load_json_dict(candidate: str) -> dict[str, Any] | None:
    """Decode a JSON object or safely repair non-structural syntax errors."""
    text = candidate.strip()
    if not text:
        return None
    variants = [text]
    repaired = _repair_safe_json_syntax(text)
    if repaired is not None:
        variants.append(repaired)
    for variant in variants:
        try:
            decoded = json.loads(variant)
        except (json.JSONDecodeError, TypeError):
            continue
        if isinstance(decoded, str):
            inner = decoded.strip()
            if inner.startswith("{") and inner.endswith("}"):
                inner_variants = [inner]
                inner_repaired = _repair_safe_json_syntax(inner)
                if inner_repaired is not None:
                    inner_variants.append(inner_repaired)
                for inner_variant in inner_variants:
                    try:
                        inner_decoded = json.loads(inner_variant)
                    except (json.JSONDecodeError, TypeError):
                        continue
                    if isinstance(inner_decoded, dict):
                        return inner_decoded
        if isinstance(decoded, dict):
            return decoded
    return None


def _try_load_json_array_wrapper(candidate: str) -> dict[str, Any] | None:
    """Decode a top-level array wrapping one schema object or strict schema parts."""
    text = candidate.strip()
    if not text or not text.startswith("["):
        return None
    variants = [text]
    repaired = _repair_safe_json_syntax(text)
    if repaired is not None:
        variants.append(repaired)
    for variant in variants:
        try:
            decoded = json.loads(variant)
        except (json.JSONDecodeError, TypeError):
            continue
        if not isinstance(decoded, list) or not decoded:
            continue
        if len(decoded) == 1 and _is_schema_dict(decoded[0]):
            return decoded[0]
        if len(decoded) >= 2 and all(_is_strict_schema_dict(item) for item in decoded):
            return _merge_parsed_schema_objects(decoded)
    return None


def _extract_fenced_and_xml_candidates(text: str) -> list[str]:
    candidates: list[str] = []
    seen: set[str] = set()

    def _add(raw: str) -> None:
        item = raw.strip()
        if item and item not in seen:
            seen.add(item)
            candidates.append(item)

    for match in _FENCED_BLOCK_RE.finditer(text):
        _add(match.group(2))
    for match in _XML_JSON_BLOCK_RE.finditer(text):
        _add(match.group(2))
    open_match = _OPENING_FENCE_RE.search(text)
    if open_match is not None:
        marker = open_match.group(1)
        close_pos = text.rfind(marker, open_match.end())
        if close_pos > open_match.end():
            _add(text[open_match.end() : close_pos])
    return candidates


def _extract_top_level_json_objects(
    text: str,
) -> tuple[list[dict[str, Any]], list[tuple[int, int]], bool]:
    """Scan ``text`` at brace depth 0 for complete top-level JSON objects."""
    decoder = json.JSONDecoder()
    objects: list[dict[str, Any]] = []
    spans: list[tuple[int, int]] = []
    depth = 0
    in_string = False
    escaped = False
    obj_start: int | None = None
    index = 0
    length = len(text)
    while index < length:
        ch = text[index]
        if in_string:
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == '"':
                in_string = False
            index += 1
            continue
        if ch == '"':
            in_string = True
            index += 1
            continue
        if ch == "{":
            if depth == 0:
                try:
                    decoded, end_index = decoder.raw_decode(text, index)
                except json.JSONDecodeError:
                    obj_start = index
                    depth += 1
                else:
                    if isinstance(decoded, dict):
                        objects.append(decoded)
                        spans.append((index, end_index))
                    index = end_index
                    continue
            else:
                depth += 1
        elif ch == "}":
            if depth > 0:
                depth -= 1
                if depth == 0 and obj_start is not None:
                    repaired_obj = _try_load_json_dict(text[obj_start : index + 1])
                    if isinstance(repaired_obj, dict):
                        objects.append(repaired_obj)
                        spans.append((obj_start, index + 1))
                    obj_start = None
            else:
                return ([], [], False)
        index += 1
    return (objects, spans, depth == 0 and not in_string)


def _looks_like_truncated_json(text: str) -> bool:
    stack: list[str] = []
    in_string = False
    escaped = False
    saw_container = False
    index = 0
    length = len(text)
    while index < length:
        ch = text[index]
        if in_string:
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == '"':
                in_string = False
            index += 1
            continue
        if ch == "/" and index + 1 < length:
            next_ch = text[index + 1]
            if next_ch == "/":
                nl = text.find("\n", index + 2)
                index = length if nl < 0 else nl + 1
                continue
            if next_ch == "*":
                close_idx = text.find("*/", index + 2)
                if close_idx < 0:
                    return saw_container
                index = close_idx + 2
                continue
        if ch == '"':
            if saw_container or text[:index].strip() == "":
                in_string = True
        elif ch in "{[":
            stack.append(ch)
            saw_container = True
        elif ch == "}":
            if stack and stack[-1] == "{":
                stack.pop()
            elif not saw_container:
                index += 1
                continue
            else:
                remainder = text[index + 1 :]
                if "{" in remainder or "[" in remainder:
                    stack.clear()
                    saw_container = False
                else:
                    return False
        elif ch == "]":
            if stack and stack[-1] == "[":
                stack.pop()
            elif not saw_container:
                index += 1
                continue
            else:
                remainder = text[index + 1 :]
                if "{" in remainder or "[" in remainder:
                    stack.clear()
                    saw_container = False
                else:
                    return False
        index += 1
    if stack:
        return True
    if in_string and (saw_container or text.lstrip().startswith('"')):
        return True
    if saw_container and text.rstrip().endswith((",", ":")):
        return True
    return False


def _has_open_container_before(head: str) -> bool:
    stack: list[str] = []
    for ch in head:
        if ch in "{[":
            stack.append(ch)
        elif ch == "}":
            if stack and stack[-1] == "{":
                stack.pop()
        elif ch == "]":
            if stack and stack[-1] == "[":
                stack.pop()
    return bool(stack)


def _is_safe_tail_after_object(tail: str) -> bool:
    tail_clean = tail.strip()
    if not tail_clean:
        return True
    if "{" in tail_clean or "[" in tail_clean:
        return False
    if tail_clean.startswith((",", ":")) or tail_clean.endswith((",", ":")):
        return False
    return not _looks_like_truncated_json(tail_clean)


def _find_isolated_schema_object(text: str) -> dict[str, Any] | None:
    """Locate one strict schema object surrounded by non-JSON prose (even with stray quotes)."""
    decoder = json.JSONDecoder()
    found: list[tuple[int, int, dict[str, Any]]] = []
    index = 0
    length = len(text)
    while index < length:
        if text[index] != "{":
            index += 1
            continue
        candidate_end: int | None = None
        candidate_obj: dict[str, Any] | None = None
        try:
            decoded, end_index = decoder.raw_decode(text, index)
        except json.JSONDecodeError:
            depth = 0
            in_str = False
            esc = False
            scan = index
            while scan < length:
                ch = text[scan]
                if in_str:
                    if esc:
                        esc = False
                    elif ch == "\\":
                        esc = True
                    elif ch == '"':
                        in_str = False
                else:
                    if ch == '"':
                        in_str = True
                    elif ch == "{":
                        depth += 1
                    elif ch == "}":
                        depth -= 1
                        if depth == 0:
                            repaired = _try_load_json_dict(text[index : scan + 1])
                            if isinstance(repaired, dict):
                                candidate_obj = repaired
                                candidate_end = scan + 1
                            break
                scan += 1
        else:
            if isinstance(decoded, dict):
                candidate_obj = decoded
                candidate_end = end_index
        if candidate_obj is not None and candidate_end is not None and _is_strict_schema_dict(candidate_obj):
            found.append((index, candidate_end, candidate_obj))
            index = candidate_end
            continue
        index += 1
    if len(found) != 1:
        return None
    pos, end_pos, obj = found[0]
    if _has_open_container_before(text[:pos]):
        return None
    if not _is_safe_tail_after_object(text[end_pos:]):
        return None
    return obj


def _json_length_bucket(length: int) -> str:
    if length <= 0:
        return "0"
    if length <= 64:
        return "1_64"
    if length <= 256:
        return "65_256"
    if length <= 1024:
        return "257_1024"
    if length <= 4096:
        return "1025_4096"
    if length <= 16384:
        return "4097_16384"
    if length <= 65536:
        return "16385_65536"
    return "65537_plus"


def _classify_json_edge_char(text: str, *, end: bool = False) -> str:
    if not text:
        return "none"
    ch = text[-1] if end else text[0]
    if ch in _EDGE_CHAR_CLASSES:
        return ch
    if ch in ".!?:,;":
        return "punct"
    if ch.isdigit():
        return "digit"
    if ch.isalpha():
        return "x"
    return "other"


def _analyze_brace_balance(text: str) -> tuple[int, int, bool]:
    depth = 0
    balanced_count = 0
    in_string = False
    escaped = False
    underflow = False
    for ch in text:
        if in_string:
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == '"':
                in_string = False
            continue
        if ch == '"':
            in_string = True
        elif ch == "{":
            depth += 1
        elif ch == "}":
            if depth > 0:
                depth -= 1
                if depth == 0:
                    balanced_count += 1
            else:
                underflow = True
    return (balanced_count, depth, depth == 0 and not in_string and not underflow)


def _build_json_failure_diag(
    *,
    raw_stripped: str,
    working: str,
    parsed_object_count: int,
    schema_object_count: int,
    stages: Mapping[str, bool],
) -> dict[str, Any]:
    balanced_count, unclosed_depth, brace_balanced = _analyze_brace_balance(working)
    return {
        "length_bucket": _json_length_bucket(len(raw_stripped)),
        "leading_char_class": _classify_json_edge_char(raw_stripped, end=False),
        "trailing_char_class": _classify_json_edge_char(raw_stripped, end=True),
        "balanced_brace_count": balanced_count,
        "parsed_object_count": max(0, int(parsed_object_count)),
        "schema_object_count": max(0, int(schema_object_count)),
        "unclosed_brace_depth": unclosed_depth,
        "brace_balanced": brace_balanced,
        "stages": dict(stages),
    }


def _dedupe_schema_dicts(dicts: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    unique: list[dict[str, Any]] = []
    seen: set[str] = set()
    for item in dicts:
        canonical = json.dumps(item, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
        if canonical not in seen:
            seen.add(canonical)
            unique.append(item)
    return unique


def _parse_json_object(text: str) -> dict[str, Any]:
    stripped = text.strip().lstrip("\ufeff").strip()
    stages: dict[str, bool] = {
        "direct_parse": False,
        "syntax_repair_changed": False,
        "thinking_stripped": False,
        "fenced_block_found": False,
        "fenced_block_parsed": False,
        "outer_span_attempted": False,
        "outer_span_parsed": False,
        "top_level_balanced": False,
        "top_level_object_found": False,
        "multi_object_merged": False,
        "array_wrapper_parsed": False,
        "preamble_scan_matched": False,
        "looks_truncated": False,
    }
    if not stripped:
        raise PiRpcError(
            "pi rpc response contained no JSON object",
            reason_code=SafeReasonCode.PI_RPC_INVALID_JSON.value,
            detail_kind="pi_rpc_json_empty",
            json_diag=_build_json_failure_diag(
                raw_stripped="",
                working="",
                parsed_object_count=0,
                schema_object_count=0,
                stages=stages,
            ),
        )

    direct = _try_load_json_dict(stripped)
    if direct is not None:
        return direct

    working, thinking_stripped = _strip_edge_thinking_blocks(stripped)
    stages["thinking_stripped"] = thinking_stripped
    if not working:
        stages["looks_truncated"] = _looks_like_truncated_json(stripped)
        raise PiRpcError(
            "pi rpc response was not a JSON object",
            reason_code=SafeReasonCode.PI_RPC_INVALID_JSON.value,
            detail_kind="pi_rpc_json_malformed",
            json_diag=_build_json_failure_diag(
                raw_stripped=stripped,
                working="",
                parsed_object_count=0,
                schema_object_count=0,
                stages=stages,
            ),
        )

    if thinking_stripped:
        post_think = _try_load_json_dict(working)
        if post_think is not None:
            return post_think

    stages["syntax_repair_changed"] = _repair_safe_json_syntax(working) is not None

    direct_array = _try_load_json_array_wrapper(working)
    if direct_array is not None:
        return direct_array

    fenced_candidates = _extract_fenced_and_xml_candidates(working)
    stages["fenced_block_found"] = bool(fenced_candidates)
    fenced_dicts: list[dict[str, Any]] = []
    for candidate in fenced_candidates:
        value = _try_load_json_dict(candidate) or _try_load_json_array_wrapper(candidate)
        if isinstance(value, dict):
            fenced_dicts.append(value)
    if fenced_dicts:
        stages["fenced_block_parsed"] = True
        schema_fenced = _dedupe_schema_dicts(
            [item for item in fenced_dicts if _is_schema_dict(item)]
        )
        if len(schema_fenced) == 1:
            return schema_fenced[0]
        if not schema_fenced and len(fenced_dicts) == 1:
            return fenced_dicts[0]

    parsed_object_count = len(fenced_dicts)
    schema_object_count = len(
        _dedupe_schema_dicts([item for item in fenced_dicts if _is_schema_dict(item)])
    )

    start, end = working.find("{"), working.rfind("}")
    if start >= 0 and end > start and _is_safe_tail_after_object(working[end + 1 :]):
        stages["outer_span_attempted"] = True
        span_value = _try_load_json_dict(working[start : end + 1])
        if isinstance(span_value, dict):
            stages["outer_span_parsed"] = True
            return span_value

    top_objects, top_spans, balanced = _extract_top_level_json_objects(working)
    stages["top_level_balanced"] = balanced
    stages["top_level_object_found"] = bool(top_objects)
    top_schema_all = [item for item in top_objects if _is_schema_dict(item)]
    parsed_object_count = max(parsed_object_count, len(top_objects))
    schema_object_count = max(
        schema_object_count, len(_dedupe_schema_dicts(top_schema_all))
    )
    if balanced and top_objects:
        tail_after_top = working[top_spans[-1][1] :].strip()
        tail_ok = (
            not tail_after_top.startswith((",", ":"))
            and not tail_after_top.endswith((",", ":"))
            and not _looks_like_truncated_json(tail_after_top)
        )
        if tail_ok:
            if len(top_objects) == 1:
                return top_objects[0]
            unique_schema = _dedupe_schema_dicts(top_schema_all)
            if len(top_schema_all) == 1:
                return top_schema_all[0]
            if len(unique_schema) == 1 and len(top_schema_all) == len(top_objects):
                return unique_schema[0]
            if (
                len(top_schema_all) == len(top_objects)
                and all(_is_strict_schema_dict(item) for item in top_objects)
                and not working[: top_spans[0][0]].strip()
                and not working[top_spans[-1][1] :].strip()
                and all(
                    working[prev[1] : curr[0]].strip() in {"", ","}
                    for prev, curr in zip(top_spans, top_spans[1:])
                )
            ):
                stages["multi_object_merged"] = True
                return _merge_parsed_schema_objects(top_objects)

    isolated = _find_isolated_schema_object(working)
    if isolated is not None:
        stages["preamble_scan_matched"] = True
        return isolated

    looks_truncated = _looks_like_truncated_json(working)
    stages["looks_truncated"] = looks_truncated
    detail_kind = (
        "pi_rpc_json_truncated" if looks_truncated else "pi_rpc_json_malformed"
    )
    raise PiRpcError(
        "pi rpc response was not a JSON object",
        reason_code=SafeReasonCode.PI_RPC_INVALID_JSON.value,
        detail_kind=detail_kind,
        json_diag=_build_json_failure_diag(
            raw_stripped=stripped,
            working=working,
            parsed_object_count=parsed_object_count,
            schema_object_count=schema_object_count,
            stages=stages,
        ),
    )


def _build_prompt(
    window: Any,
    *,
    extractor_version: str,
    prompt_version: str,
    operation_kind: str,
    correction_id: str | None,
    compact_retry: bool = False,
    compact_level: int = 0,
    invalid_json_retry: bool = False,
    invalid_json_level: int = 0,
    public_safety_retry: bool = False,
) -> str:
    target_records = [
        {
            "source_ordinal": int(record.source_ordinal),
            "redacted_text": str(record.redacted_text),
        }
        for record in window.target_records
    ]
    target_spans = [
        {
            "source_ordinal": int(span.source_ordinal),
            "redacted_utf8_start": int(span.redacted_utf8_start),
            "redacted_utf8_end": int(span.redacted_utf8_end),
        }
        for span in window.target_spans
    ]
    candidate_tokens = contract.candidate_tokens(window)
    payload = {
        "schema": PI_GRAPH_SCHEMA,
        "window_id": str(window.window_id),
        "extractor_version": extractor_version,
        "prompt_version": prompt_version,
        "operation_kind": operation_kind,
        "correction_id": correction_id or "",
        "target_records": target_records,
        "target_spans": target_spans,
        "context_reference_not_evidence": {
            "compaction_summary": window.context_compaction_summary,
            "prev_turn": window.context_prev_turn,
            "known_entities": window.context_known_entities,
        },
        "candidate_tokens_from_target_records": candidate_tokens,
    }
    level = max(int(compact_level), 1 if compact_retry else 0)
    compact_instruction = ""
    if level == 1:
        compact_instruction = (
            "Previous response was truncated at the output token limit. "
            "Return a strictly compact minified JSON object: keep summary and fact_text "
            "concise (<=120 chars), cite the shortest unique exact_quote substring per ordinal, "
            "and omit redundant entities. "
        )
    elif level >= 2:
        compact_instruction = (
            "Previous response was truncated at the output token limit again. "
            "Return a strictly compact minified JSON object with no markdown fences: "
            "keep summary and fact_text <=60 chars, cite only the shortest unique "
            "exact_quote substring (<=60 chars), deduplicate facts per slot_key, "
            "and omit all redundant entities. "
        )
    json_level = max(int(invalid_json_level), 1 if invalid_json_retry else 0)
    json_instruction = ""
    if json_level == 1:
        json_instruction = (
            "Previous response was not valid JSON. Return ONLY one complete, valid, "
            "minified JSON object starting with '{' and ending with '}', with no prose, "
            "no markdown fences, no trailing commas, and valid JSON string escaping "
            "(double-escape backslashes as \\\\ and encode newlines as \\n). "
        )
    elif json_level >= 2:
        json_instruction = (
            "Previous response was not valid JSON. Strict JSON mode: emit ONLY one "
            "single-line RFC 8259 JSON object beginning with '{' and ending with '}' "
            "and matching the schema, with every backslash and control character "
            "escaped, no trailing commas, no markdown fences, and no explanatory text. "
        )
    safety_instruction = (
        "Never emit local filesystem paths (/Users/, ~/, /Volumes/, /private/, Windows paths), "
        "Bearer tokens, raw_transcript literals, or secret/token/api_key/password assignments "
        "in any field; describe paths and credentials abstractly. "
    )
    if public_safety_retry:
        safety_instruction += (
            "Previous response failed the public safety gate: remove all local paths, "
            "raw_transcript literals, Bearer tokens, and KEY=/TOKEN: assignments from every "
            "field and paraphrase abstractly. "
        )
    return (
        "Return one minified JSON object that matches the schema exactly. "
        "For every target_ordinal, decide whether it asserts a fact. If it does, emit a fact for it. "
        "Do not skip an assertion because the sentence is short, templated, or repetitive. "
        "Use the explicit entity token in the turn as canonical_key/name/object_value when present. "
        "Cite an exact_quote substring from that ordinal's redacted_text. "
        "Context is reference only and is never evidence. Do not emit observed_at or timestamp_quality. "
        + safety_instruction
        + compact_instruction
        + json_instruction
        + "\n"
        + json.dumps(payload, ensure_ascii=True, sort_keys=True, separators=(",", ":"))
    )


def _safe_text(value: Any, field: str) -> str:
    text = value if isinstance(value, str) else ""
    try:
        ensure_public_safe(text, field)
    except ValueError:
        raise PiRpcError(
            "pi rpc output failed public safety gate",
            detail_kind="pi_rpc_public_safety_rejected",
        ) from None
    return text


def _safe_optional_text(value: Any, field: str) -> str | None:
    if value is None:
        return None
    return _safe_text(value, field)


def _safe_opaque_id(value: Any, field: str) -> str:
    text = _safe_text(value, field)
    if OPAQUE_ID_RE.fullmatch(text):
        return text
    return "id_" + hashlib.sha256(text.encode("utf-8")).hexdigest()[:32]


def _safe_optional_opaque_id(value: Any, field: str) -> str | None:
    if value is None:
        return None
    return _safe_opaque_id(value, field)


def _base_intervals(
    ordered_records: Sequence[Any],
    spans: Mapping[int, Sequence[tuple[int, int]]],
    *,
    exact_first_base: int | None = None,
    exact_bases: Mapping[int, int] | None = None,
) -> dict[int, tuple[int, int]] | None:
    """Candidate base interval per target record, or None when inconsistent.

    Spans are absolute offsets in the newline-joined redacted stream, while a
    quote match is local to one record. For each record the base lies in
    [max span end - record length, min span start]. Target records need not
    be stream-consecutive (compaction/filtered records are omitted), so
    intervals are derived per record and only propagated across span-adjacent
    neighbours (prev span end + 1 == next span start), which proves stream
    adjacency. A split record's first span starts mid-record, so the span
    start alone is not the base; when an interval is not a single point,
    _resolve_evidence narrows it per quote by span containment and fails
    closed when the base remains indeterminate instead of fabricating offsets.
    """
    intervals: dict[int, tuple[int, int]] = {}
    lengths: dict[int, int] = {}
    for record in ordered_records:
        ordinal = int(record.source_ordinal)
        record_spans = spans.get(ordinal, ())
        if not record_spans:
            return None
        length = len(str(record.redacted_text).encode("utf-8"))
        high = max(item[1] for item in record_spans)
        low = min(item[0] for item in record_spans)
        record_lower = max(0, high - length)
        if record_lower > low:
            return None
        intervals[ordinal] = (record_lower, low)
        lengths[ordinal] = length
    original_intervals = dict(intervals)
    if exact_first_base is not None and ordered_records:
        first_ordinal = int(ordered_records[0].source_ordinal)
        lo, hi = intervals[first_ordinal]
        if exact_first_base < lo or exact_first_base > hi:
            return None
        intervals[first_ordinal] = (exact_first_base, exact_first_base)
    # Propagate exact bases across stream-adjacent neighbours until stable.
    ordinals = [int(record.source_ordinal) for record in ordered_records]
    changed = True
    while changed:
        changed = False
        for prev_ordinal, next_ordinal in zip(ordinals, ordinals[1:]):
            prev_high = max(item[1] for item in spans[prev_ordinal])
            next_low = min(item[0] for item in spans[next_ordinal])
            if prev_high + 1 != next_low:
                continue
            prev_lo, prev_hi = intervals[prev_ordinal]
            next_lo, next_hi = intervals[next_ordinal]
            if prev_lo == prev_hi and next_lo != next_hi:
                intervals[next_ordinal] = (next_low, next_low)
                changed = True
            elif next_lo == next_hi and prev_lo != prev_hi:
                prev_base = prev_high - lengths[prev_ordinal]
                if prev_lo <= prev_base <= prev_hi:
                    intervals[prev_ordinal] = (prev_base, prev_base)
                    changed = True
    # Authoritative slicer bases (SourceSpan.record_start_offset) override
    # inference: a split record's later pieces carry their true base even
    # when span containment alone leaves the base indeterminate. A base
    # outside the span-derived interval is inconsistent, so fail closed.
    if exact_bases:
        for ordinal, base in exact_bases.items():
            bounds = original_intervals.get(int(ordinal))
            if bounds is None:
                return None
            lo, hi = bounds
            if int(base) < lo or int(base) > hi:
                return None
            intervals[int(ordinal)] = (int(base), int(base))
    return intervals


def _exact_first_base(
    window: Any,
    spans: Mapping[int, Sequence[tuple[int, int]]],
) -> int | None:
    """First record's base when the window provably starts at a record start.

    The slicer resumes a split record at a cursor on that same ordinal whose
    offset equals the first span start (and is non-zero; the genesis cursor
    sits at offset 0). Any other start cursor means the first span is the
    record's first piece, so its start is the record base. Returns None for
    a mid-record resume, where the interval/containment logic decides.
    """
    if not window.target_records:
        return None
    first = window.target_records[0]
    first_spans = spans.get(int(first.source_ordinal), ())
    if not first_spans:
        return None
    first_start = min(item[0] for item in first_spans)
    cursor = getattr(window, "start_cursor", None)
    if cursor is not None:
        cursor_ordinal = int(cursor.source_ordinal)
        cursor_offset = int(cursor.redacted_utf8_offset)
        if (
            cursor_ordinal == int(first.source_ordinal)
            and cursor_offset == first_start
            and cursor_offset != 0
        ):
            return None
    return first_start


def _quote_record_base(
    lower: int,
    upper: int,
    *,
    local_start: int,
    length: int,
    record_spans: Sequence[tuple[int, int]],
) -> int | None:
    """Absolute record base for one quote match, or None when indeterminate."""
    if lower == upper:
        return lower
    allowed: list[tuple[int, int]] = []
    for lo, hi in record_spans:
        start = max(lower, lo - local_start)
        end = min(upper, hi - local_start - length)
        if start <= end:
            allowed.append((start, end))
    allowed.sort()
    merged: list[list[int]] = []
    for start, end in allowed:
        if merged and start <= merged[-1][1] + 1:
            merged[-1][1] = max(merged[-1][1], end)
        else:
            merged.append([start, end])
    if sum(end - start + 1 for start, end in merged) != 1:
        return None
    return merged[0][0]


def _resolve_evidence(
    raw_evidence: Any,
    records: Mapping[int, Any],
    spans: Mapping[int, Sequence[tuple[int, int]]],
    base_intervals: Mapping[int, tuple[int, int]],
) -> tuple[EvidenceRef, ...]:
    """Attribute lexical evidence to a target record; drop exact quotes."""
    if not isinstance(raw_evidence, list) or not raw_evidence:
        raise PiRpcError(
            "pi rpc entity or fact has no evidence", detail_kind="pi_rpc_evidence_missing"
        )
    refs: list[EvidenceRef] = []
    for item in raw_evidence:
        if not isinstance(item, dict):
            raise PiRpcError(
                "pi rpc evidence item must be an object",
                detail_kind="pi_rpc_evidence_ordinal_invalid",
            )
        ordinal = item.get("source_ordinal")
        quote_text = item.get("exact_quote")
        if not isinstance(ordinal, int) or isinstance(ordinal, bool):
            raise PiRpcError(
                "pi rpc evidence ordinal is invalid",
                detail_kind="pi_rpc_evidence_ordinal_invalid",
            )
        record = records.get(ordinal)
        if record is None:
            raise PiRpcError(
                "pi rpc evidence ordinal is outside the window",
                detail_kind="pi_rpc_evidence_ordinal_invalid",
            )
        interval = base_intervals.get(ordinal)
        if interval is None:
            raise PiRpcError(
                "pi rpc evidence base is indeterminate",
                detail_kind="pi_rpc_evidence_base_indeterminate",
            )
        lower, upper = interval
        full_text = str(record.redacted_text)
        haystack = full_text.encode("utf-8")
        candidates: list[str] = []
        if isinstance(quote_text, str) and quote_text:
            candidates.append(quote_text)
        if full_text:
            candidates.append(full_text)
        chosen: tuple[str, int, int] | None = None
        for candidate in candidates:
            needle = candidate.encode("utf-8")
            matches: list[int] = []
            position = haystack.find(needle)
            while position >= 0:
                matches.append(position)
                position = haystack.find(needle, position + 1)
            if len(matches) != 1:
                continue
            base = _quote_record_base(
                lower,
                upper,
                local_start=matches[0],
                length=len(needle),
                record_spans=spans.get(ordinal, ()),
            )
            if base is None:
                raise PiRpcError(
                    "pi rpc evidence base is indeterminate",
                    detail_kind="pi_rpc_evidence_base_indeterminate",
                )
            start, end = matches[0] + base, matches[0] + len(needle) + base
            chosen = (candidate, start, end)
            break
        if chosen is None:
            raise PiRpcError(
                "pi rpc evidence quote is not unique in the target",
                detail_kind="pi_rpc_evidence_quote_ambiguous",
            )
        quote_text, start, end = chosen
        quote = ModelEvidenceQuote(source_ordinal=ordinal, exact_quote=quote_text)
        refs.append(
            EvidenceRef(
                source_ordinal=ordinal,
                redacted_utf8_start=start,
                redacted_utf8_end=end,
                quote_sha256=_digest(quote.exact_quote),
                observed_at=record.observed_at,
                timestamp_quality=record.timestamp_quality,
            )
        )
    return tuple(refs)


def _source_time(refs: Sequence[EvidenceRef]) -> tuple[str | None, str]:
    first = refs[0]
    return first.observed_at, str(first.timestamp_quality)


@dataclass(frozen=True, slots=True)
class _SlicedRecord:
    source_ordinal: int
    redacted_text: str
    observed_at: str | None
    timestamp_quality: str


@dataclass(frozen=True, slots=True)
class _ExtractionSlice:
    window_id: str
    target_records: tuple[Any, ...]
    target_spans: tuple[SourceSpan, ...]
    context_compaction_summary: str | None
    context_prev_turn: str | None
    context_known_entities: tuple[str, ...]
    base_intervals: Mapping[int, tuple[int, int]]


@dataclass
class _CallBudget:
    max_calls: int
    calls: int = 0
    error_retries: int = 0

    def remaining(self) -> int:
        return max(0, self.max_calls - self.calls)


def _find_utf8_split_offset(data: bytes) -> int | None:
    """Return a clean UTF-8 byte offset near midpoint, preferring newlines."""
    length = len(data)
    if length < _MIN_SINGLE_RECORD_SPLIT_BYTES:
        return None
    mid = length // 2
    window_lo = max(1, length // 4)
    window_hi = min(length - 1, (3 * length) // 4)
    best_nl: int | None = None
    best_dist = length + 1
    search_from = window_lo - 1
    while search_from < window_hi:
        nl = data.find(b"\n", search_from, window_hi)
        if nl < 0:
            break
        candidate = nl + 1
        if window_lo <= candidate <= window_hi:
            dist = abs(candidate - mid)
            if dist < best_dist:
                best_dist = dist
                best_nl = candidate
        search_from = nl + 1
    if best_nl is not None:
        return best_nl
    left = mid
    while left > 0 and (data[left] & 0xC0) == 0x80:
        left -= 1
    if 0 < left < length:
        return left
    right = mid + 1
    while right < length and (data[right] & 0xC0) == 0x80:
        right += 1
    if 0 < right < length:
        return right
    return None


def _bound_split_context(text: str | None, *, keep_tail: bool) -> str | None:
    if text is None or len(text) <= _MAX_SPLIT_CONTEXT_CHARS:
        return text
    if keep_tail:
        return text[-_MAX_SPLIT_CONTEXT_CHARS:]
    return text[:_MAX_SPLIT_CONTEXT_CHARS]


def _split_extraction_slice(
    current_slice: _ExtractionSlice,
) -> tuple[_ExtractionSlice, _ExtractionSlice] | None:
    """Split an oversized slice by balanced records or exact single-record UTF-8 spans."""
    records = current_slice.target_records
    if len(records) >= 2:
        span_weights: dict[int, int] = {}
        for span in current_slice.target_spans:
            ordinal = int(span.source_ordinal)
            active = max(
                0,
                int(span.redacted_utf8_end) - int(span.redacted_utf8_start),
            )
            span_weights[ordinal] = span_weights.get(ordinal, 0) + active
        weights = [
            max(
                1,
                span_weights.get(int(record.source_ordinal), 0)
                or len(str(record.redacted_text).encode("utf-8")),
            )
            for record in records
        ]
        total_weight = sum(weights)
        half_weight = total_weight / 2.0
        default_split = len(records) // 2
        best_split = default_split
        best_score = (total_weight + 1.0, len(records) + 1)
        prefix = 0
        for index in range(1, len(records)):
            prefix += weights[index - 1]
            score = (abs(prefix - half_weight), abs(index - default_split))
            if score < best_score:
                best_score = score
                best_split = index
        left_records = tuple(records[:best_split])
        right_records = tuple(records[best_split:])
        left_ordinals = {int(record.source_ordinal) for record in left_records}
        right_ordinals = {int(record.source_ordinal) for record in right_records}
        left_spans = tuple(
            span for span in current_slice.target_spans if int(span.source_ordinal) in left_ordinals
        )
        right_spans = tuple(
            span for span in current_slice.target_spans if int(span.source_ordinal) in right_ordinals
        )
        if not left_spans or not right_spans:
            return None
        return (
            _ExtractionSlice(
                window_id=current_slice.window_id,
                target_records=left_records,
                target_spans=left_spans,
                context_compaction_summary=_bound_split_context(
                    current_slice.context_compaction_summary,
                    keep_tail=False,
                ),
                context_prev_turn=_bound_split_context(
                    current_slice.context_prev_turn,
                    keep_tail=True,
                ),
                context_known_entities=current_slice.context_known_entities,
                base_intervals={
                    ord_: current_slice.base_intervals[ord_] for ord_ in left_ordinals
                },
            ),
            _ExtractionSlice(
                window_id=current_slice.window_id,
                target_records=right_records,
                target_spans=right_spans,
                context_compaction_summary=_bound_split_context(
                    current_slice.context_compaction_summary,
                    keep_tail=False,
                ),
                context_prev_turn=_bound_split_context(
                    current_slice.context_prev_turn,
                    keep_tail=True,
                ),
                context_known_entities=current_slice.context_known_entities,
                base_intervals={
                    ord_: current_slice.base_intervals[ord_] for ord_ in right_ordinals
                },
            ),
        )

    if len(records) != 1:
        return None
    record = records[0]
    ordinal = int(record.source_ordinal)
    base_interval = current_slice.base_intervals.get(ordinal)
    if base_interval is None or base_interval[0] != base_interval[1]:
        return None
    base = base_interval[0]
    text_bytes = str(record.redacted_text).encode("utf-8")
    record_spans = [
        span for span in current_slice.target_spans if int(span.source_ordinal) == ordinal
    ]
    if not record_spans:
        return None
    span_lo = min(int(span.redacted_utf8_start) for span in record_spans)
    span_hi = max(int(span.redacted_utf8_end) for span in record_spans)
    local_lo = span_lo - base
    local_hi = span_hi - base
    if local_lo < 0 or local_hi > len(text_bytes) or local_hi <= local_lo:
        return None
    active_bytes = text_bytes[local_lo:local_hi]
    split_local = _find_utf8_split_offset(active_bytes)
    if split_local is None:
        return None
    mid_abs = span_lo + split_local
    try:
        left_text = active_bytes[:split_local].decode("utf-8")
        right_text = active_bytes[split_local:].decode("utf-8")
    except UnicodeDecodeError:
        return None
    left_spans = tuple(
        SourceSpan(
            source_ordinal=ordinal,
            redacted_utf8_start=max(int(span.redacted_utf8_start), span_lo),
            redacted_utf8_end=min(int(span.redacted_utf8_end), mid_abs),
        )
        for span in record_spans
        if min(int(span.redacted_utf8_end), mid_abs) > max(int(span.redacted_utf8_start), span_lo)
    )
    right_spans = tuple(
        SourceSpan(
            source_ordinal=ordinal,
            redacted_utf8_start=max(int(span.redacted_utf8_start), mid_abs),
            redacted_utf8_end=min(int(span.redacted_utf8_end), span_hi),
        )
        for span in record_spans
        if min(int(span.redacted_utf8_end), span_hi) > max(int(span.redacted_utf8_start), mid_abs)
    )
    if not left_spans or not right_spans:
        return None
    left_record = _SlicedRecord(
        source_ordinal=ordinal,
        redacted_text=left_text,
        observed_at=record.observed_at,
        timestamp_quality=str(record.timestamp_quality),
    )
    right_record = _SlicedRecord(
        source_ordinal=ordinal,
        redacted_text=right_text,
        observed_at=record.observed_at,
        timestamp_quality=str(record.timestamp_quality),
    )
    return (
        _ExtractionSlice(
            window_id=current_slice.window_id,
            target_records=(left_record,),
            target_spans=left_spans,
            context_compaction_summary=_bound_split_context(
                current_slice.context_compaction_summary,
                keep_tail=False,
            ),
            context_prev_turn=_bound_split_context(
                current_slice.context_prev_turn,
                keep_tail=True,
            ),
            context_known_entities=current_slice.context_known_entities,
            base_intervals={ordinal: (span_lo, span_lo)},
        ),
        _ExtractionSlice(
            window_id=current_slice.window_id,
            target_records=(right_record,),
            target_spans=right_spans,
            context_compaction_summary=_bound_split_context(
                current_slice.context_compaction_summary,
                keep_tail=False,
            ),
            context_prev_turn=_bound_split_context(
                current_slice.context_prev_turn,
                keep_tail=True,
            ),
            context_known_entities=current_slice.context_known_entities,
            base_intervals={ordinal: (mid_abs, mid_abs)},
        ),
    )


def _evidence_sort_key(ref: EvidenceRef) -> tuple[int, int, int, str]:
    return (
        int(ref.source_ordinal),
        int(ref.redacted_utf8_start),
        int(ref.redacted_utf8_end),
        str(ref.quote_sha256),
    )


def _merge_evidence_refs(
    left: Sequence[EvidenceRef],
    right: Sequence[EvidenceRef],
) -> tuple[EvidenceRef, ...]:
    merged: dict[tuple[int, int, int, str], EvidenceRef] = {}
    for ref in (*left, *right):
        key = _evidence_sort_key(ref)
        if key not in merged:
            merged[key] = ref
    return tuple(merged[key] for key in sorted(merged))


def _normalize_model_output(value: Any, *, records: Mapping[int, Any]) -> Any:
    """Losslessly normalize common model-output spelling quirks before strict validation."""
    if not isinstance(value, dict):
        return value
    normalized = dict(value)
    for collection_name in ("entities", "facts"):
        collection = normalized.get(collection_name)
        if not isinstance(collection, list):
            continue
        normalized_collection: list[Any] = []
        for item in collection:
            if not isinstance(item, dict):
                normalized_collection.append(item)
                continue
            item_copy = dict(item)
            evidence = item_copy.get("evidence")
            if isinstance(evidence, dict):
                evidence = [evidence]
                item_copy["evidence"] = evidence
            if isinstance(evidence, list):
                evidence_items: list[Any] = []
                for evidence_item in evidence:
                    if not isinstance(evidence_item, dict):
                        evidence_items.append(evidence_item)
                        continue
                    evidence_copy = dict(evidence_item)
                    if "exact_quote" not in evidence_copy and "quote" in evidence_copy:
                        evidence_copy["exact_quote"] = evidence_copy.pop("quote")
                    ordinal = evidence_copy.get("source_ordinal")
                    if (
                        isinstance(ordinal, str)
                        and ordinal.strip().isascii()
                        and ordinal.strip().isdigit()
                    ):
                        ordinal = int(ordinal.strip())
                        evidence_copy["source_ordinal"] = ordinal
                    if (
                        isinstance(ordinal, int)
                        and not isinstance(ordinal, bool)
                        and ordinal in records
                        and evidence_copy.get("exact_quote") in (None, "")
                    ):
                        full_text = str(records[ordinal].redacted_text)
                        if full_text:
                            evidence_copy["exact_quote"] = full_text
                    evidence_items.append(evidence_copy)
                item_copy["evidence"] = evidence_items
            if collection_name == "entities":
                if item_copy.get("summary") is None:
                    item_copy["summary"] = ""
            else:
                if item_copy.get("fact_id") is None:
                    item_copy["fact_id"] = "llm-omitted"
                if item_copy.get("state_change") is None:
                    item_copy["state_change"] = ""
                if item_copy.get("slot_cardinality") is None:
                    item_copy["slot_cardinality"] = "single"
                for nullable_key in (
                    "object_value",
                    "object_entity_key",
                    "prior_value_hint",
                ):
                    if nullable_key not in item_copy:
                        item_copy[nullable_key] = None
                object_value = item_copy.get("object_value")
                if isinstance(object_value, bool):
                    item_copy["object_value"] = "true" if object_value else "false"
                elif isinstance(object_value, int):
                    item_copy["object_value"] = str(object_value)
                elif isinstance(object_value, float) and math.isfinite(object_value):
                    item_copy["object_value"] = str(object_value)
            normalized_collection.append(item_copy)
        normalized[collection_name] = normalized_collection
    return normalized


def _parse_and_build_items(
    value: dict[str, Any],
    *,
    records: Mapping[int, Any],
    spans: Mapping[int, Sequence[tuple[int, int]]],
    base_intervals: Mapping[int, tuple[int, int]],
) -> tuple[list[ExtractedEntity], list[ExtractedFact]]:
    value = _normalize_model_output(value, records=records)
    _validate_strict(value, PI_GRAPH_SCHEMA)
    entities: list[ExtractedEntity] = []
    for item in value["entities"]:
        evidence = _resolve_evidence(item["evidence"], records, spans, base_intervals)
        entities.append(
            ExtractedEntity(
                canonical_key=_safe_opaque_id(item["canonical_key"], "canonical_key"),
                name=_safe_text(item["name"], "name"),
                entity_type=_safe_text(item["entity_type"], "entity_type"),
                summary=_safe_text(item["summary"], "summary"),
                evidence=evidence,
            )
        )
    facts_by_id: dict[str, ExtractedFact] = {}
    for item in value["facts"]:
        evidence = _resolve_evidence(item["evidence"], records, spans, base_intervals)
        asserted_at, timestamp_quality = _source_time(evidence)
        # Untrusted LLM fact_id is checked only for public safety; the stored
        # identity is derived deterministically from semantic content keys.
        _safe_text(item["fact_id"], "fact_id")
        slot_key = _safe_text(item["slot_key"], "slot_key")
        subject_key = _safe_opaque_id(item["subject_key"], "subject_key")
        predicate = _safe_text(item["predicate"], "predicate")
        object_value = _safe_optional_text(item["object_value"], "object_value")
        object_entity_key = _safe_optional_opaque_id(
            item["object_entity_key"], "object_entity_key"
        )
        fact_text = _safe_text(item["fact_text"], "fact_text")
        fact_id = stable_fact_id(
            slot_key=slot_key,
            subject_key=subject_key,
            predicate=predicate,
            object_value=object_value,
            object_entity_key=object_entity_key,
            fact_text=fact_text,
        )
        fact = ExtractedFact(
            fact_id=fact_id,
            slot_key=slot_key,
            subject_key=subject_key,
            predicate=predicate,
            object_value=object_value,
            object_entity_key=object_entity_key,
            fact_text=fact_text,
            slot_cardinality=_safe_text(item["slot_cardinality"], "slot_cardinality"),
            state_change=contract.normalize_state_change(
                _safe_text(item["state_change"], "state_change")
            ),
            prior_value_hint=_safe_optional_text(
                item["prior_value_hint"], "prior_value_hint"
            ),
            asserted_at=asserted_at,
            timestamp_quality=timestamp_quality,  # type: ignore[arg-type]
            evidence=evidence,
        )
        # The deterministic identity ignores the untrusted LLM fact_id, so
        # repeated assertions of the same semantic fact inside one window
        # collapse to one fact (evidence merged, source time recomputed)
        # instead of failing the whole window as a duplicate identity.
        existing_fact = facts_by_id.get(fact_id)
        facts_by_id[fact_id] = (
            fact if existing_fact is None else _merge_fact_pair(existing_fact, fact)
        )
    return (entities, list(facts_by_id.values()))


def _merge_subwindow_outputs(
    left: tuple[list[ExtractedEntity], list[ExtractedFact]],
    right: tuple[list[ExtractedEntity], list[ExtractedFact]],
) -> tuple[list[ExtractedEntity], list[ExtractedFact]]:
    """Merge verified sub-window results while deduplicating split-boundary repeats."""
    entities_by_key: dict[str, ExtractedEntity] = {}
    for entity in (*left[0], *right[0]):
        existing = entities_by_key.get(entity.canonical_key)
        if existing is None:
            entities_by_key[entity.canonical_key] = entity
            continue
        chosen_summary = (
            existing.summary
            if len(existing.summary) >= len(entity.summary)
            else entity.summary
        )
        entities_by_key[entity.canonical_key] = ExtractedEntity(
            canonical_key=existing.canonical_key,
            name=existing.name or entity.name,
            entity_type=existing.entity_type or entity.entity_type,
            summary=chosen_summary,
            evidence=_merge_evidence_refs(existing.evidence, entity.evidence),
        )

    facts_by_id: dict[str, ExtractedFact] = {}
    for fact in (*left[1], *right[1]):
        existing_fact = facts_by_id.get(fact.fact_id)
        facts_by_id[fact.fact_id] = (
            fact if existing_fact is None else _merge_fact_pair(existing_fact, fact)
        )
    return (list(entities_by_key.values()), list(facts_by_id.values()))


def _merge_fact_pair(existing_fact: ExtractedFact, fact: ExtractedFact) -> ExtractedFact:
    """Merge two assertions of one semantic fact (same deterministic id)."""

    merged_evidence = _merge_evidence_refs(existing_fact.evidence, fact.evidence)
    asserted_at, timestamp_quality = _source_time(merged_evidence)
    return ExtractedFact(
        fact_id=existing_fact.fact_id,
        slot_key=existing_fact.slot_key,
        subject_key=existing_fact.subject_key,
        predicate=existing_fact.predicate,
        object_value=existing_fact.object_value,
        object_entity_key=existing_fact.object_entity_key,
        fact_text=existing_fact.fact_text,
        slot_cardinality=existing_fact.slot_cardinality,
        state_change=existing_fact.state_change,
        prior_value_hint=existing_fact.prior_value_hint or fact.prior_value_hint,
        asserted_at=asserted_at,
        timestamp_quality=timestamp_quality,  # type: ignore[arg-type]
        evidence=merged_evidence,
    )


def extract_window(
    window: ExtractionWindow,
    *,
    client: PiPromptClient,
    extractor_version: str,
    prompt_version: str,
    operation_kind: str,
    correction_id: str | None = None,
    max_truncation_retries: int = _DEFAULT_MAX_TRUNCATION_RETRIES,
    max_invalid_json_retries: int = _DEFAULT_MAX_INVALID_JSON_RETRIES,
    max_split_depth: int = _DEFAULT_MAX_SPLIT_DEPTH,
    max_public_safety_retries: int = _DEFAULT_MAX_PUBLIC_SAFETY_RETRIES,
    retry_backoff_seconds: float = _DEFAULT_RETRY_BACKOFF_SECONDS,
    before_retry: Callable[[], None] | None = None,
    sleep: Callable[[float], None] = time.sleep,
) -> ExtractionResult:
    """Extract one bounded window with one Pi request and verify its evidence.

    Context, summaries and other windows can never become evidence: only exact
    quotes located inside this window's redacted target spans are attributed.
    """
    if not window.target_records or not window.target_spans:
        raise PiRpcError("extraction window has no target records or spans")
    for label, value in (
        ("extractor_version", extractor_version),
        ("prompt_version", prompt_version),
        ("operation_kind", operation_kind),
    ):
        if not value:
            raise PiRpcError(f"{label} is required")
    records = {int(record.source_ordinal): record for record in window.target_records}
    if len(records) != len(window.target_records):
        raise PiRpcError("extraction window has duplicate source ordinals")
    spans: dict[int, list[tuple[int, int]]] = {}
    exact_bases: dict[int, int] = {}
    for span in window.target_spans:
        lo, hi = int(span.redacted_utf8_start), int(span.redacted_utf8_end)
        if lo < 0 or hi <= lo:
            raise PiRpcError("extraction window has an invalid span")
        spans.setdefault(int(span.source_ordinal), []).append((lo, hi))
        record_base = getattr(span, "record_start_offset", None)
        if record_base is not None:
            ordinal = int(span.source_ordinal)
            if ordinal in exact_bases and exact_bases[ordinal] != int(record_base):
                raise PiRpcError("extraction window has indeterminate record bases")
            exact_bases[ordinal] = int(record_base)

    base_intervals = _base_intervals(
        window.target_records,
        spans,
        exact_first_base=_exact_first_base(window, spans),
        exact_bases=exact_bases or None,
    )
    if base_intervals is None:
        raise PiRpcError("extraction window has indeterminate record bases")

    truncation_limit = max(0, int(max_truncation_retries))
    invalid_json_limit = max(0, int(max_invalid_json_retries))
    split_depth_limit = max(0, int(max_split_depth))
    raw_backoff = float(retry_backoff_seconds)
    base_backoff = (
        min(raw_backoff, _MAX_RETRY_BACKOFF_SECONDS) if raw_backoff > 0 else 0.0
    )
    public_safety_limit = max(0, int(max_public_safety_retries))
    min_root_calls = 1 + truncation_limit + invalid_json_limit + public_safety_limit
    capped_depth = min(split_depth_limit, MAX_SPLIT_DEPTH_CAP)
    per_leaf_calls = 3 + min(invalid_json_limit, 2) + min(public_safety_limit, 1)
    max_total_calls = max(
        min_root_calls,
        min(_MAX_TOTAL_CALLS_CAP, (1 << capped_depth) * per_leaf_calls + 2),
    )
    budget = _CallBudget(max_calls=max_total_calls)
    root_slice = _ExtractionSlice(
        window_id=str(window.window_id),
        target_records=tuple(window.target_records),
        target_spans=tuple(window.target_spans),
        context_compaction_summary=window.context_compaction_summary,
        context_prev_turn=window.context_prev_turn,
        context_known_entities=tuple(window.context_known_entities),
        base_intervals=base_intervals,
    )

    def _attach_truncation_depth(exc: PiRpcError, split_depth: int) -> None:
        if exc.expected_count is None and exc.actual_count is None:
            exc.expected_count = split_depth_limit
            exc.actual_count = split_depth

    def _extract_slice(
        current_slice: _ExtractionSlice,
        *,
        split_depth: int,
        initial_compact_level: int,
        sleep_on_start: bool,
        renew_on_start: bool,
        trigger_exc: PiRpcError | None = None,
    ) -> tuple[list[ExtractedEntity], list[ExtractedFact]]:
        slice_records = {
            int(record.source_ordinal): record for record in current_slice.target_records
        }
        slice_spans: dict[int, list[tuple[int, int]]] = {}
        for span in current_slice.target_spans:
            slice_spans.setdefault(int(span.source_ordinal), []).append(
                (int(span.redacted_utf8_start), int(span.redacted_utf8_end))
            )

        split_children = (
            _split_extraction_slice(current_slice)
            if (split_depth < split_depth_limit and truncation_limit > 0)
            else None
        )
        if split_children is not None:
            local_truncation_limit = 1 if (split_depth == 0 and truncation_limit >= 2) else 0
        else:
            local_truncation_limit = (
                truncation_limit if split_depth == 0 else min(truncation_limit, 1)
            )

        truncation_retries = 0
        invalid_json_retries = 0
        public_safety_retries = 0
        public_safety_retry = False
        extra_compact_level = max(0, int(initial_compact_level))
        sleep_before_next = sleep_on_start
        renew_before_next = renew_on_start

        while True:
            if budget.calls > 0:
                if budget.remaining() < 1:
                    if trigger_exc is not None:
                        _attach_truncation_depth(trigger_exc, split_depth)
                        raise trigger_exc
                    exc = PiRpcError(
                        "pi rpc assistant response truncated",
                        reason_code=SafeReasonCode.PI_RPC_TRUNCATED.value,
                        detail_kind="pi_rpc_stop_reason_length",
                    )
                    _attach_truncation_depth(exc, split_depth)
                    raise exc
                if sleep_before_next and base_backoff > 0:
                    delay = min(
                        base_backoff * (2 ** min(max(0, budget.error_retries - 1), 10)),
                        _MAX_RETRY_BACKOFF_SECONDS,
                    )
                    if delay > 0:
                        sleep(delay)
                if renew_before_next and before_retry is not None:
                    before_retry()
            budget.calls += 1
            sleep_before_next = False
            renew_before_next = False

            compact_level = min(2, extra_compact_level + truncation_retries)
            try:
                raw_text = client.prompt(
                    _build_prompt(
                        current_slice,
                        extractor_version=extractor_version,
                        prompt_version=prompt_version,
                        operation_kind=operation_kind,
                        correction_id=correction_id,
                        compact_retry=compact_level > 0,
                        compact_level=compact_level,
                        invalid_json_retry=invalid_json_retries > 0,
                        invalid_json_level=invalid_json_retries,
                        public_safety_retry=public_safety_retry,
                    )
                )
                value = _parse_json_object(raw_text)
                return _parse_and_build_items(
                    value,
                    records=slice_records,
                    spans=slice_spans,
                    base_intervals=current_slice.base_intervals,
                )
            except PiRpcError as exc:
                if exc.reason_code == SafeReasonCode.PI_RPC_TRUNCATED.value:
                    if truncation_retries < local_truncation_limit and budget.remaining() >= 1:
                        truncation_retries += 1
                        budget.error_retries += 1
                        sleep_before_next = True
                        renew_before_next = True
                        continue
                    if split_children is not None and budget.remaining() >= 2:
                        budget.error_retries += 1
                        left_slice, right_slice = split_children
                        next_compact = min(
                            2,
                            max(1, extra_compact_level + (1 if split_depth >= 1 else 0)),
                        )
                        left_items = _extract_slice(
                            left_slice,
                            split_depth=split_depth + 1,
                            initial_compact_level=next_compact,
                            sleep_on_start=True,
                            renew_on_start=True,
                            trigger_exc=exc,
                        )
                        right_items = _extract_slice(
                            right_slice,
                            split_depth=split_depth + 1,
                            initial_compact_level=next_compact,
                            sleep_on_start=False,
                            renew_on_start=True,
                            trigger_exc=exc,
                        )
                        return _merge_subwindow_outputs(left_items, right_items)
                    _attach_truncation_depth(exc, split_depth)
                    raise
                if (
                    exc.reason_code == SafeReasonCode.PI_RPC_INVALID_OUTPUT.value
                    and exc.detail_kind == "pi_rpc_public_safety_rejected"
                    and public_safety_retries < public_safety_limit
                    and budget.remaining() >= 1
                ):
                    public_safety_retries += 1
                    public_safety_retry = True
                    budget.error_retries += 1
                    sleep_before_next = True
                    renew_before_next = True
                    continue
                if (
                    exc.reason_code == SafeReasonCode.PI_RPC_INVALID_JSON.value
                    and invalid_json_retries < invalid_json_limit
                    and budget.remaining() >= 1
                ):
                    invalid_json_retries += 1
                    if exc.detail_kind == "pi_rpc_json_truncated":
                        extra_compact_level = max(extra_compact_level, 1)
                    budget.error_retries += 1
                    sleep_before_next = True
                    renew_before_next = True
                    continue
                raise

    entities, facts = _extract_slice(
        root_slice,
        split_depth=0,
        initial_compact_level=0,
        sleep_on_start=False,
        renew_on_start=False,
    )
    return ExtractionResult(
        operation_id=stable_operation_id(
            str(window.window_id),
            extractor_version,
            prompt_version,
            operation_kind,
            correction_id,
        ),
        window_id=str(window.window_id),
        extractor_version=extractor_version,
        prompt_version=prompt_version,
        operation_kind=operation_kind,
        entities=tuple(entities),
        facts=tuple(facts),
        correction_id=correction_id,
    )
