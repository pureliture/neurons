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
import os
import queue
import re
import signal
import subprocess
import threading
import time
from collections.abc import Callable, Mapping, Sequence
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
_MAX_STDERR_CAPTURE_BYTES = 8192
_BLOCKING_UI_METHODS: frozenset[str] = frozenset({"select", "confirm", "input", "editor"})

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
    ) -> None:
        super().__init__(message)
        self.reason_code = reason_code or _pi_rpc_reason(message)
        self.http_status = sanitize_http_status(http_status)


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
            raise PiRpcError(f"pi rpc output {path} must be an object")
        properties = schema.get("properties", {})
        if schema.get("additionalProperties") is False:
            if set(value) - set(properties):
                raise PiRpcError(f"pi rpc output {path} has unexpected fields")
        for key in schema.get("required", ()):
            if key not in value:
                raise PiRpcError(f"pi rpc output {path} is missing a required field")
        for key, item in value.items():
            if key in properties:
                _validate_strict(item, properties[key], f"{path}.{key}")
        return
    if value is None:
        if "null" in expected_types:
            return
        raise PiRpcError(f"pi rpc output {path} must not be null")
    if "array" in expected_types:
        if not isinstance(value, list):
            raise PiRpcError(f"pi rpc output {path} must be an array")
        items = schema.get("items")
        if isinstance(items, Mapping):
            for index, item in enumerate(value):
                _validate_strict(item, items, f"{path}[{index}]")
        return
    if "string" in expected_types:
        if not isinstance(value, str):
            raise PiRpcError(f"pi rpc output {path} must be a string")
        if len(value) < int(schema.get("minLength", 0)):
            raise PiRpcError(f"pi rpc output {path} is too short")
        max_length = schema.get("maxLength")
        if max_length is not None and len(value) > int(max_length):
            raise PiRpcError(f"pi rpc output {path} is too long")
        return
    if "integer" in expected_types:
        if isinstance(value, bool) or not isinstance(value, int):
            raise PiRpcError(f"pi rpc output {path} must be an integer")
        return
    raise PiRpcError(f"pi rpc output {path} has an unsupported type")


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
        timeout_seconds: int = _DEFAULT_TIMEOUT_SECONDS,
        passthrough_env_names: Sequence[str] = (),
    ) -> None:
        self._executable = executable
        self._provider = provider
        self._model = model
        self._timeout_seconds = max(1, int(timeout_seconds))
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
        lines: queue.SimpleQueue[str | None] = queue.SimpleQueue()
        stderr_chunks: list[str] = []

        def _reader() -> None:
            try:
                for line in proc.stdout:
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
        last_stop_reason: str = ""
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
                    raise PiRpcError("pi rpc prompt timed out")
                try:
                    line = lines.get(timeout=remaining)
                except queue.Empty:
                    raise PiRpcError("pi rpc prompt timed out") from None
                if line is None:
                    stream_closed = True
                    break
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
                        if (
                            event.get("type") == "done"
                            and str(event.get("reason") or "").strip().lower() == "length"
                        ):
                            final_text = None
                            last_stop_reason = "length"
                        event_text = _text_from_content_blocks(event.get("content"))
                        if event_text is not None:
                            final_text = event_text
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
                        stop_reason = str(message_record.get("stopReason") or "").strip().lower()
                        if stop_reason in {"error", "aborted", "length"}:
                            final_text = None
                            last_stop_reason = stop_reason
                            if stop_reason == "error":
                                raw_error = message_record.get("errorMessage")
                                last_error_reason = _classify_provider_error(
                                    raw_error
                                ) or SafeReasonCode.PI_RPC_PROVIDER_ERROR.value
                                last_http_status = (
                                    _extract_safe_http_status(raw_error) or last_http_status
                                )
                        else:
                            text = _message_end_text(record)
                            if text is not None:
                                final_text = text
                                if not (last_stop_reason == "length" and not stop_reason):
                                    last_stop_reason = stop_reason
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


def _parse_json_object(text: str) -> dict[str, Any]:
    stripped = text.strip()
    if not stripped:
        raise PiRpcError("pi rpc response contained no JSON object")
    candidates: list[str] = [stripped]
    if stripped.startswith("```"):
        lines = stripped.splitlines()
        if lines and lines[0].strip().startswith("```"):
            lines = lines[1:]
        if lines and lines[-1].strip() == "```":
            lines = lines[:-1]
        candidates.insert(0, "\n".join(lines).strip())
    start, end = stripped.find("{"), stripped.rfind("}")
    if start >= 0 and end > start:
        candidates.append(stripped[start : end + 1])
    for candidate in candidates:
        try:
            value = json.loads(candidate)
        except (json.JSONDecodeError, TypeError):
            continue
        if isinstance(value, dict):
            return value
    raise PiRpcError("pi rpc response was not a JSON object")


def _build_prompt(
    window: ExtractionWindow,
    *,
    extractor_version: str,
    prompt_version: str,
    operation_kind: str,
    correction_id: str | None,
    compact_retry: bool = False,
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
    return (
        "Return one minified JSON object that matches the schema exactly. "
        "For every target_ordinal, decide whether it asserts a fact. If it does, emit a fact for it. "
        "Do not skip an assertion because the sentence is short, templated, or repetitive. "
        "Use the explicit entity token in the turn as canonical_key/name/object_value when present. "
        "Cite an exact_quote substring from that ordinal's redacted_text. "
        "Context is reference only and is never evidence. Do not emit observed_at or timestamp_quality.\n"
        + (
            "Previous response was truncated at the output token limit. "
            "Return a strictly compact minified JSON object: keep summary and fact_text "
            "concise (<=120 chars), cite the shortest unique exact_quote substring per ordinal, "
            "and omit redundant entities. "
            if compact_retry
            else ""
        )
        + json.dumps(payload, ensure_ascii=True, sort_keys=True, separators=(",", ":"))
    )


def _safe_text(value: Any, field: str) -> str:
    text = value if isinstance(value, str) else ""
    try:
        ensure_public_safe(text, field)
    except ValueError:
        raise PiRpcError("pi rpc output failed public safety gate") from None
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
        raise PiRpcError("pi rpc entity or fact has no evidence")
    refs: list[EvidenceRef] = []
    for item in raw_evidence:
        if not isinstance(item, dict):
            raise PiRpcError("pi rpc evidence item must be an object")
        ordinal = item.get("source_ordinal")
        quote_text = item.get("exact_quote")
        if not isinstance(ordinal, int) or isinstance(ordinal, bool):
            raise PiRpcError("pi rpc evidence ordinal is invalid")
        record = records.get(ordinal)
        if record is None:
            raise PiRpcError("pi rpc evidence ordinal is outside the window")
        interval = base_intervals.get(ordinal)
        if interval is None:
            raise PiRpcError("pi rpc evidence base is indeterminate")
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
                raise PiRpcError("pi rpc evidence base is indeterminate")
            start, end = matches[0] + base, matches[0] + len(needle) + base
            chosen = (candidate, start, end)
            break
        if chosen is None:
            raise PiRpcError("pi rpc evidence quote is not unique in the target")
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


def extract_window(
    window: ExtractionWindow,
    *,
    client: PiPromptClient,
    extractor_version: str,
    prompt_version: str,
    operation_kind: str,
    correction_id: str | None = None,
    max_truncation_retries: int = 1,
    before_retry: Callable[[], None] | None = None,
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
    for span in window.target_spans:
        lo, hi = int(span.redacted_utf8_start), int(span.redacted_utf8_end)
        if lo < 0 or hi <= lo:
            raise PiRpcError("extraction window has an invalid span")
        spans.setdefault(int(span.source_ordinal), []).append((lo, hi))

    base_intervals = _base_intervals(
        window.target_records,
        spans,
        exact_first_base=_exact_first_base(window, spans),
    )
    if base_intervals is None:
        raise PiRpcError("extraction window has indeterminate record bases")

    retries = max(0, int(max_truncation_retries))
    raw_text = ""
    for attempt in range(retries + 1):
        if attempt > 0 and before_retry is not None:
            before_retry()
        try:
            raw_text = client.prompt(
                _build_prompt(
                    window,
                    extractor_version=extractor_version,
                    prompt_version=prompt_version,
                    operation_kind=operation_kind,
                    correction_id=correction_id,
                    compact_retry=attempt > 0,
                )
            )
            break
        except PiRpcError as exc:
            if (
                exc.reason_code == SafeReasonCode.PI_RPC_TRUNCATED.value
                and attempt < retries
            ):
                continue
            raise
    value = _parse_json_object(raw_text)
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
    facts: list[ExtractedFact] = []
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
        facts.append(
            ExtractedFact(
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
