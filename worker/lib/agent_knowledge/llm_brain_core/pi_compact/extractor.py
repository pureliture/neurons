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
import signal
import subprocess
import threading
import time
from collections.abc import Mapping, Sequence
from typing import Any, Protocol, runtime_checkable

from ...public_safe_util import (
    OPAQUE_ID_RE,
    PRIVATE_OUTPUT_RE,
    SECRET_ASSIGNMENT_RE,
    SafeReasonCode,
    ensure_public_safe,
)
from . import contract
from .models import (
    EvidenceRef,
    ExtractedEntity,
    ExtractedFact,
    ExtractionResult,
    ExtractionWindow,
    ModelEvidenceQuote,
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
    ("no final assistant result", SafeReasonCode.PI_RPC_NO_FINAL_RESPONSE.value),
    ("aborted", SafeReasonCode.PI_RPC_NOT_SETTLED.value),
    ("could not start", SafeReasonCode.PI_RPC_PROCESS.value),
    ("no stdin/stdout", SafeReasonCode.PI_RPC_PROCESS.value),
    ("tool call", SafeReasonCode.PI_RPC_PROTOCOL.value),
    ("text delta", SafeReasonCode.PI_RPC_PROTOCOL.value),
    ("environment name", SafeReasonCode.PI_RPC_PRECONDITION_FAILED.value),
    ("evidence", SafeReasonCode.PI_RPC_EVIDENCE_INVALID.value),
    ("window", SafeReasonCode.PI_RPC_PRECONDITION_FAILED.value),
    ("json", SafeReasonCode.PI_RPC_INVALID_JSON.value),
)


def _pi_rpc_reason(message: str) -> str:
    lowered = message.lower()
    for needle, reason in _PI_RPC_REASON_RULES:
        if needle in lowered:
            return reason
    if lowered.startswith("pi rpc output $"):
        return SafeReasonCode.PI_RPC_INVALID_OUTPUT.value
    return SafeReasonCode.FAILED.value


class PiRpcError(RuntimeError):
    def __init__(
        self, message: str, reason_code: str | None = None, *, safe_rule: str | None = None,
        safe_field: str | None = None,
    ) -> None:
        super().__init__(message)
        self.reason_code = reason_code or _pi_rpc_reason(message)
        self.safe_rule = safe_rule
        self.safe_field = safe_field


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
        self.last_finish_reason: str | None = None
        self.last_output_diagnostics: dict[str, Any] = {}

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
        if self._provider:
            cmd += ["--provider", self._provider]
        if self._model:
            cmd += ["--model", self._model]
        return cmd

    def prompt(self, message: str) -> str:
        """Run exactly one prompt command; never retry inside this client."""
        self.last_finish_reason = None
        self.last_output_diagnostics = {}
        started = time.monotonic()
        try:
            result = self._prompt(message)
        except PiRpcError as exc:
            self.last_output_diagnostics["elapsed_ms"] = max(0, int((time.monotonic() - started) * 1000))
            exc.output_diagnostics = dict(self.last_output_diagnostics)
            raise
        self.last_output_diagnostics["elapsed_ms"] = max(0, int((time.monotonic() - started) * 1000))
        return result

    def _prompt(self, message: str) -> str:
        env = _child_env(self._passthrough_env_names)
        request_id = f"pi-extract-{self._next_request_id}"
        self._next_request_id += 1
        try:
            proc = subprocess.Popen(
                self.command,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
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

        def _reader() -> None:
            try:
                for line in proc.stdout:
                    lines.put(line)
            finally:
                lines.put(None)

        reader = threading.Thread(target=_reader, daemon=True)
        reader.start()
        response_ok = False
        settled = False
        final_text: str | None = None
        deadline = time.monotonic() + self._timeout_seconds
        try:
            proc.stdin.write(
                json.dumps({"id": request_id, "type": "prompt", "message": message}) + "\n"
            )
            proc.stdin.flush()
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise PiRpcError("pi rpc prompt timed out")
                try:
                    line = lines.get(timeout=remaining)
                except queue.Empty:
                    raise PiRpcError("pi rpc prompt timed out") from None
                if line is None:
                    raise PiRpcError("pi rpc stream closed before agent_settled")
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
                elif kind == "response":
                    if record.get("id") != request_id or record.get("command") != "prompt":
                        continue
                    if record.get("success") is not True:
                        raise PiRpcError("pi rpc prompt command failed")
                    data = record.get("data")
                    if isinstance(data, Mapping) and data.get("disposition") == "handled":
                        raise PiRpcError("pi rpc prompt was handled without a run")
                    response_ok = True
                elif kind == "message_end":
                    msg = record.get("message")
                    if not isinstance(msg, Mapping) or msg.get("role") != "assistant":
                        continue
                    final_text = None
                    self.last_finish_reason = None
                    self.last_output_diagnostics.clear()
                    reason = next((msg.get(k) for k in ("stopReason", "stop_reason", "finishReason", "finish_reason") if msg.get(k) is not None), None)
                    if reason in ("stop", "length", "toolUse", "error", "aborted"):
                        self.last_finish_reason = reason
                        self.last_output_diagnostics["finish_reason"] = reason
                    text = _message_end_text(record)
                    if text is not None:
                        final_text = text
                        encoded = text.encode("utf-8")
                        self.last_output_diagnostics.update(
                            output_bytes=len(encoded), output_sha256=hashlib.sha256(encoded).hexdigest()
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
        if not response_ok:
            raise PiRpcError("pi rpc prompt command was not acknowledged")
        if not settled:
            raise PiRpcError("pi rpc agent did not settle")
        if final_text is None:
            raise PiRpcError("pi rpc produced no final assistant result")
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
        "Use the explicit entity token in the turn as canonical_key/name/object_value when present and public-safe. "
        "Cite an exact_quote substring from that ordinal's redacted_text. "
        "Except for exact_quote, all output strings are public and must not contain private "
        "filesystem paths, bearer credentials, secret assignments, or the phrase 'raw transcript'. "
        "Use a meaningful public-safe description instead; do not invent or change facts. "
        "If a fact cannot be represented safely without changing its meaning, preserve it rather than omit it. "
        "Keep exact_quote verbatim even when it contains such text; it is used only for evidence. "
        "Context is reference only and is never evidence. Do not emit observed_at or timestamp_quality.\n"
        + json.dumps(payload, ensure_ascii=True, sort_keys=True, separators=(",", ":"))
    )


_PUBLIC_SAFE_FIELD_PATHS = {
    **{name: "entities[]." + name for name in ("canonical_key", "name", "entity_type", "summary")},
    **{name: "facts[]." + name for name in (
        "fact_id", "slot_key", "subject_key", "predicate", "object_value",
        "object_entity_key", "fact_text", "slot_cardinality", "state_change", "prior_value_hint",
    )},
}


def _safe_text(value: Any, field: str) -> str:
    text = value if isinstance(value, str) else ""
    try:
        ensure_public_safe(text, field)
    except ValueError:
        rule = "unknown"
        match = PRIVATE_OUTPUT_RE.search(text)
        if match:
            token = match.group().lower()
            if token.startswith("raw"):
                rule = "raw_transcript_phrase"
            elif token.startswith("bearer"):
                rule = "bearer_prefix"
            elif token.startswith("\\\\"):
                rule = "unc_path"
            elif len(token) == 3 and token[1:] == ":\\":
                rule = "windows_drive_path"
            else:
                rule = "private_path"
        elif SECRET_ASSIGNMENT_RE.search(text):
            rule = "secret_assignment"
        raise PiRpcError(
            "pi rpc output failed public safety gate",
            reason_code=SafeReasonCode.PI_PUBLIC_SAFE_REJECTED.value,
            safe_rule=rule,
            safe_field=_PUBLIC_SAFE_FIELD_PATHS.get(field),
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


def _derive_record_bases(
    ordered_records: Sequence[Any],
    spans: Mapping[int, Sequence[tuple[int, int]]],
) -> dict[int, int] | None:
    """Use each target span start as that record's absolute byte base.

    Producer spans may be budget-capped, so their ends and the newline-joined
    record lengths cannot be used to chain bases. The span start is authoritative
    for the record it belongs to and is sufficient to place local quote offsets.
    """
    bases: dict[int, int] = {}
    for record in ordered_records:
        ordinal = int(record.source_ordinal)
        record_spans = spans.get(ordinal, ())
        if not record_spans:
            return None
        start = min(item[0] for item in record_spans)
        if start < 0:
            return None
        bases[ordinal] = start
    return bases


def _resolve_evidence(
    raw_evidence: Any,
    records: Mapping[int, Any],
    spans: Mapping[int, Sequence[tuple[int, int]]],
    bases: Mapping[int, int],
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
        base = bases.get(ordinal)
        if base is None:
            raise PiRpcError("pi rpc evidence base is indeterminate")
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


def _extract_window_impl(
    window: ExtractionWindow,
    *,
    client: PiPromptClient,
    extractor_version: str,
    prompt_version: str,
    operation_kind: str,
    correction_id: str | None = None,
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

    bases = _derive_record_bases(window.target_records, spans)
    if bases is None:
        raise PiRpcError("extraction window has indeterminate record bases")

    raw_text = client.prompt(
        _build_prompt(
            window,
            extractor_version=extractor_version,
            prompt_version=prompt_version,
            operation_kind=operation_kind,
            correction_id=correction_id,
        )
    )
    value = _parse_json_object(raw_text)
    _validate_strict(value, PI_GRAPH_SCHEMA)

    entities: list[ExtractedEntity] = []
    for item in value["entities"]:
        evidence = _resolve_evidence(item["evidence"], records, spans, bases)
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
        evidence = _resolve_evidence(item["evidence"], records, spans, bases)
        asserted_at, timestamp_quality = _source_time(evidence)
        facts.append(
            ExtractedFact(
                fact_id=_safe_opaque_id(item["fact_id"], "fact_id"),
                slot_key=_safe_opaque_id(item["slot_key"], "slot_key"),
                subject_key=_safe_opaque_id(item["subject_key"], "subject_key"),
                predicate=_safe_text(item["predicate"], "predicate"),
                object_value=_safe_optional_text(item["object_value"], "object_value"),
                object_entity_key=_safe_optional_opaque_id(
                    item["object_entity_key"], "object_entity_key"
                ),
                fact_text=_safe_text(item["fact_text"], "fact_text"),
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
    )


def extract_window(
    window: ExtractionWindow, *, client: PiPromptClient, extractor_version: str,
    prompt_version: str, operation_kind: str, correction_id: str | None = None,
) -> ExtractionResult:
    """Attach bounded, content-free diagnostics to failed model responses."""
    started = time.monotonic()
    diagnostics: dict[str, Any] = {}

    class _MeasuredClient:
        def prompt(self, message: str) -> str:
            text = client.prompt(message)
            encoded = text.encode("utf-8")
            diagnostics.update(output_bytes=len(encoded), output_sha256=hashlib.sha256(encoded).hexdigest())
            reason = getattr(client, "last_finish_reason", None)
            if reason in ("stop", "length", "toolUse", "error", "aborted"):
                diagnostics["finish_reason"] = reason
            return text

    try:
        return _extract_window_impl(
            window, client=_MeasuredClient(), extractor_version=extractor_version,
            prompt_version=prompt_version, operation_kind=operation_kind,
            correction_id=correction_id,
        )
    except PiRpcError as exc:
        existing = getattr(exc, "output_diagnostics", {})
        if isinstance(existing, dict):
            diagnostics.update(existing)
        diagnostics["elapsed_ms"] = max(0, int((time.monotonic() - started) * 1000))
        exc.output_diagnostics = diagnostics
        raise
