"""Deterministic regressions for window-bounded Pi RPC extraction."""

from __future__ import annotations

import hashlib
import io
import inspect
import json
from unittest.mock import patch
from types import SimpleNamespace

import pytest
from agent_knowledge.public_safe_util import OPAQUE_ID_RE, SafeReasonCode

from agent_knowledge.llm_brain_core.pi_compact.contract import (
    candidate_tokens,
    normalize_state_change,
)
from agent_knowledge.llm_brain_core.pi_compact.extractor import (
    PI_GRAPH_SCHEMA,
    PiRpcClient,
    PiRpcError,
    _child_env,
    _DEFAULT_TIMEOUT_SECONDS,
    _parse_json_object,
    extract_window,
)
from agent_knowledge.llm_brain_core.pi_compact.correction_cli import (
    DEFAULT_TTL_SECONDS,
    _needs_fact_retry,
    _safe_reason,
)
from agent_knowledge.llm_brain_core.pi_compact.models import (
    SourceCursor,
    SourcePosition,
    SourceRecord,
    SourceSpan,
    stable_fact_id,
    stable_operation_id,
    stable_window_id,
)

_H = "sha256:" + "a" * 64


def _record(
    ordinal: int,
    text: str,
    *,
    observed_at: str | None = None,
    quality: str = "missing",
) -> SourceRecord:
    return SourceRecord(
        source_ordinal=ordinal,
        position=SourcePosition("jsonl_bytes", 0, max(1, len(text.encode("utf-8")))),
        kind="turn",
        role="assistant",
        observed_at=observed_at,
        timestamp_quality=quality,  # type: ignore[arg-type]
        redacted_text=text,
        summary_context=None,
        raw_record_sha256=_H,
        redacted_record_sha256=_H,
        prefix_digest_after=_H,
    )


def _window(
    *records: SourceRecord, span_end: int | None = None, span_start: int = 0
) -> object:
    spans = tuple(
        SourceSpan(
            source_ordinal=record.source_ordinal,
            redacted_utf8_start=span_start,
            redacted_utf8_end=(
                span_start + span_end
                if span_end is not None
                else span_start + len(record.redacted_text.encode("utf-8"))
            ),
        )
        for record in records
    )
    window_id = stable_window_id("proj", _H, _H, "boundary", spans, _H)
    first, last = records[0], records[-1]
    return _Window(
        window_id=window_id,
        project="proj",
        provider="synthetic",
        session_id_hash=_H,
        source_locator_hash=_H,
        boundary_anchor="boundary",
        start_cursor=SourceCursor(first.source_ordinal, 0, _H),
        end_cursor=SourceCursor(last.source_ordinal, 0, _H),
        target_records=records,
        target_spans=spans,
        slice_content_hash=_H,
        observed_source_revision="rev-1",
        context_compaction_summary="summary mentions Outside only",
        context_prev_turn="previous turn mentions Outside only",
        context_known_entities=("Outside",),
    )


class _Window:
    """Duck-typed window fixture; the extractor reads only declared fields."""

    def __init__(self, **kwargs: object) -> None:
        for key, value in kwargs.items():
            setattr(self, key, value)


def _payload(
    quote: str = "alpha", *, summary: str = "structured agent calls", ordinal: int = 4
) -> dict:
    evidence = [{"source_ordinal": ordinal, "exact_quote": quote}]
    return {
        "entities": [
            {
                "canonical_key": "pi-rpc",
                "name": "Pi RPC",
                "entity_type": "Service",
                "summary": summary,
                "evidence": evidence,
            }
        ],
        "facts": [
            {
                "fact_id": "fact-1",
                "slot_key": "slot-1",
                "subject_key": "pi-rpc",
                "predicate": "feeds",
                "object_value": "graph",
                "object_entity_key": "graph-key",
                "fact_text": "Pi RPC feeds the graph",
                "slot_cardinality": "one",
                "state_change": "added",
                "prior_value_hint": None,
                "evidence": evidence,
            }
        ],
    }


class _FakeClient:
    def __init__(self, payload: dict | None = None) -> None:
        self.payload = payload if payload is not None else _payload()
        self.messages: list[str] = []

    def prompt(self, message: str) -> str:
        self.messages.append(message)
        return " \n" + json.dumps(self.payload, ensure_ascii=True) + " \n"


def _run(payload: dict | None = None, window: object | None = None):
    client = _FakeClient(payload)
    window = window if window is not None else _window(_record(4, "alpha beta"))
    result = extract_window(
        window,  # type: ignore[arg-type]
        client=client,
        extractor_version="extractor-v1",
        prompt_version="prompt-v1",
        operation_kind="initial",
    )
    return result, client


class _FakeStdin(io.StringIO):
    def close(self) -> None:
        pass


class _FakeProc:
    def __init__(self, records: list[dict], *, exit_code: int = 0) -> None:
        self.stdin = _FakeStdin()
        self.stdout = io.StringIO(
            "".join(json.dumps(record) + "\n" for record in records)
        )
        self.exit_code = exit_code
        self.wait_count = 0
        self.killed = False

    def poll(self) -> int:
        return self.exit_code

    def wait(self, timeout: float | None = None) -> int:
        self.wait_count += 1
        return self.exit_code

    def kill(self) -> None:
        self.killed = True


def _records(*, success: bool = True, aborted: bool = False) -> list[dict]:
    return [
        {
            "id": "pi-extract-1",
            "type": "response",
            "command": "prompt",
            "success": success,
            "data": {"disposition": "started"},
        },
        {
            "type": "message_update",
            "assistantMessageEvent": {"type": "text_delta", "delta": "streamed"},
        },
        {
            "type": "message_end",
            "message": {
                "role": "assistant",
                "content": [{"type": "text", "text": '{"sessions":[]}'}],
            },
        },
        {"type": "agent_settled", "aborted": aborted},
    ]


def _prompt_with(fake: _FakeProc, **kwargs: object) -> tuple[str, dict]:
    captured: dict = {}

    def _popen(*args: object, **popen_kwargs: object) -> _FakeProc:
        captured["args"] = args[0]
        captured.update(popen_kwargs)
        return fake

    with patch(
        "agent_knowledge.llm_brain_core.pi_compact.extractor.subprocess.Popen",
        side_effect=_popen,
    ):
        text = PiRpcClient(**kwargs).prompt("synthetic prompt")  # type: ignore[arg-type]
    return text, captured


def test_schema_requires_evidence_and_excludes_source_timestamps() -> None:
    assert PI_GRAPH_SCHEMA["additionalProperties"] is False
    entity = PI_GRAPH_SCHEMA["properties"]["entities"]["items"]
    fact = PI_GRAPH_SCHEMA["properties"]["facts"]["items"]
    assert "observed_at" not in entity["properties"]
    assert "timestamp_quality" not in fact["properties"]
    assert entity["properties"]["evidence"]["items"]["required"] == [
        "source_ordinal",
        "exact_quote",
    ]


def test_extract_window_resolves_evidence_and_drops_quotes() -> None:
    result, client = _run()
    assert len(client.messages) == 1
    assert "alpha beta" in client.messages[0]  # target redacted text, not context
    assert "Outside" in client.messages[0]  # context reference, not evidence
    assert "For every target_ordinal, decide whether it asserts a fact" in client.messages[0]
    assert "templated" in client.messages[0]
    assert "synthetic" not in client.messages[0]
    assert result.operation_id == stable_operation_id(
        result.window_id, "extractor-v1", "prompt-v1", "initial"
    )
    ref = result.entities[0].evidence[0]
    assert ref.source_ordinal == 4
    assert (ref.redacted_utf8_start, ref.redacted_utf8_end) == (0, 5)
    assert ref.quote_sha256 == "sha256:" + hashlib.sha256(b"alpha").hexdigest()
    assert ref.observed_at is None and ref.timestamp_quality == "missing"
    assert result.facts[0].asserted_at is None
    assert "alpha" not in repr(result)
    assert "Outside" not in repr(result.entities[0].evidence)


def test_empty_model_state_change_is_normalized_to_asserted() -> None:
    payload = _payload()
    payload["facts"][0]["state_change"] = ""
    result, _ = _run(payload)
    assert result.facts[0].state_change == "asserted"


def test_invalid_model_keys_are_normalized_to_opaque_ids() -> None:
    payload = _payload()
    payload["entities"][0]["canonical_key"] = "human readable key"
    result, _ = _run(payload)
    assert OPAQUE_ID_RE.fullmatch(result.entities[0].canonical_key)


def test_slot_key_keeps_raw_identity_for_stored_fact_reconciliation() -> None:
    payload = _payload()
    payload["facts"][0]["slot_key"] = "pi-rpc feeds"
    result, _ = _run(payload)
    assert result.facts[0].slot_key == "pi-rpc feeds"


def test_unusable_model_quote_falls_back_to_full_target_text() -> None:
    payload = _payload()
    payload["entities"][0]["evidence"][0]["exact_quote"] = "alpha alpha"
    result, _ = _run(payload)
    ref = result.entities[0].evidence[0]
    assert ref.quote_sha256 == "sha256:" + hashlib.sha256(b"alpha beta").hexdigest()


def test_empty_extraction_with_candidate_tokens_needs_fact_retry() -> None:
    window = _window(_record(4, "alpha PI_EVIDENCE_4"))
    empty = SimpleNamespace(facts=(), entities=())
    assert _needs_fact_retry(window, empty)
    assert not _needs_fact_retry(_window(_record(4, "plain text only")), empty)
    entity_only = SimpleNamespace(facts=(), entities=(object(),))
    assert _needs_fact_retry(window, entity_only)


def test_candidate_tokens_are_sorted_unique_and_ignore_short_tokens() -> None:
    window = _window(
        _record(4, "PI_ZED AB abcd PI_ALPHA PI_ALPHA"),
        _record(5, "PI_BETA xy"),
    )
    assert candidate_tokens(window) == ("PI_ALPHA", "PI_BETA", "PI_ZED")


def test_candidate_tokens_limited_to_target_spans() -> None:
    text = "plain words PI_EVIDENCE_4 trailing"
    window = _window(_record(4, text))
    window.target_spans = (
        SourceSpan(
            source_ordinal=4,
            redacted_utf8_start=0,
            redacted_utf8_end=5,
            record_start_offset=0,
        ),
    )
    assert candidate_tokens(window) == ()
    window.target_spans = (
        SourceSpan(
            source_ordinal=4,
            redacted_utf8_start=12,
            redacted_utf8_end=25,
            record_start_offset=0,
        ),
    )
    assert candidate_tokens(window) == ("PI_EVIDENCE_4",)


def test_extract_window_split_piece_partial_quote_uses_authoritative_record_base() -> None:
    # Second budget piece of one large record: span (30, 98) of a 98-byte
    # record whose authoritative base is 0. A partial quote inside the span
    # must resolve at its true record-local offset (40, 58), not at a base
    # inferred from the span start.
    text = "x" * 40 + "needle phrase here" + "y" * 40
    window = _window(_record(4, text), span_start=30, span_end=68)
    window.target_spans = (
        SourceSpan(
            source_ordinal=4,
            redacted_utf8_start=30,
            redacted_utf8_end=98,
            record_start_offset=0,
        ),
    )
    window.start_cursor = SourceCursor(4, 30, _H)
    result, _ = _run(_payload(quote="needle phrase here"), window=window)
    ref = result.entities[0].evidence[0]
    assert (ref.redacted_utf8_start, ref.redacted_utf8_end) == (40, 58)


def test_normalize_state_change_keeps_nonempty_strings_only() -> None:
    assert normalize_state_change("added") == "added"
    assert normalize_state_change(" ") == " "
    assert normalize_state_change("") == "asserted"
    assert normalize_state_change(None) == "asserted"
    assert normalize_state_change(0) == "asserted"


def test_extract_window_rejects_context_or_other_window_evidence() -> None:
    with pytest.raises(PiRpcError, match="outside the window"):
        _run(_payload(quote="Outside", ordinal=99))

def test_extract_window_falls_back_on_ambiguous_quote() -> None:
    window = _window(_record(4, "alpha alpha beta"))
    result, _ = _run(window=window)
    ref = result.entities[0].evidence[0]
    assert ref.quote_sha256 == "sha256:" + hashlib.sha256(b"alpha alpha beta").hexdigest()


def test_extract_window_accepts_quote_beyond_budget_capped_span() -> None:
    window = _window(_record(4, "alpha beta"), span_end=3)
    result, _ = _run(window=window)
    ref = result.entities[0].evidence[0]
    assert (ref.redacted_utf8_start, ref.redacted_utf8_end) == (0, 5)


def test_extract_window_keeps_absolute_offsets_for_nonzero_record_base() -> None:
    window = _window(_record(4, "alpha beta"), span_start=60)
    result, _ = _run(window=window)
    ref = result.entities[0].evidence[0]
    assert (ref.redacted_utf8_start, ref.redacted_utf8_end) == (60, 65)


def test_extract_window_uses_span_start_for_budget_capped_base() -> None:
    # _window's start cursor (ordinal 4, offset 0) does not resume the record
    # mid-way, so span (60, 63) is the record's first piece at base 60 even
    # though it is budget-capped.
    window = _window(_record(4, "alpha beta"), span_start=60, span_end=3)
    result, _ = _run(window=window)
    ref = result.entities[0].evidence[0]
    assert (ref.redacted_utf8_start, ref.redacted_utf8_end) == (60, 65)


def test_extract_window_split_record_piece_uses_real_record_base() -> None:
    # Second budget piece of "alpha beta": span (6, 10) starts mid-record, so
    # beta's absolute position is (6, 10), not span_start + local offset.
    window = _window(_record(4, "alpha beta"), span_start=6, span_end=4)
    window.start_cursor = SourceCursor(4, 6, _H)
    result, _ = _run(_payload(quote="beta"), window=window)
    ref = result.entities[0].evidence[0]
    assert (ref.redacted_utf8_start, ref.redacted_utf8_end) == (6, 10)


def test_extract_window_chained_records_pin_split_record_base() -> None:
    window = _window(_record(4, "alpha beta"), _record(5, "gamma"))
    window.start_cursor = SourceCursor(4, 6, _H)
    window.target_spans = (
        SourceSpan(source_ordinal=4, redacted_utf8_start=6, redacted_utf8_end=10),
        SourceSpan(source_ordinal=5, redacted_utf8_start=11, redacted_utf8_end=16),
    )
    result, _ = _run(_payload(quote="beta"), window=window)
    ref = result.entities[0].evidence[0]
    assert (ref.redacted_utf8_start, ref.redacted_utf8_end) == (6, 10)


def test_extract_window_fails_public_safe_gate_without_leaking_text() -> None:
    with pytest.raises(PiRpcError) as exc:
        _run(_payload(summary="token API_KEY: s3cr3t"))
    assert str(exc.value) == "pi rpc output failed public safety gate"
    assert "s3cr3t" not in str(exc.value)


def test_operation_id_is_stable_and_has_no_retry_counter() -> None:
    params = inspect.signature(extract_window).parameters
    assert "attempt" not in params and "attempt_seq" not in params
    first, _ = _run()
    window = _window(_record(4, "alpha beta"))
    window.observed_source_revision = "rev-2"  # type: ignore[attr-defined]
    second, _ = _run(window=window)
    assert first.operation_id == second.operation_id


def test_rpc_client_sends_one_correlated_prompt_with_no_tools() -> None:
    fake = _FakeProc(_records())
    text, captured = _prompt_with(fake)
    assert text == '{"sessions":[]}'
    assert fake.wait_count == 1 and fake.killed is False
    argv = captured["args"]
    for flag in (
        "--mode",
        "--no-session",
        "--no-tools",
        "--no-extensions",
        "--no-mcp",
        "--no-skills",
        "--no-context-files",
        "--no-approve",
    ):
        assert flag in argv
    assert "--tools" not in argv
    assert captured["cwd"] == "/var/empty-pi-cwd"
    assert captured["env"]["HOME"] == "/home/appuser"
    assert captured["env"]["TMPDIR"] == "/tmp/pi-work"
    command = json.loads(fake.stdin.getvalue().splitlines()[0])
    assert command == {
        "id": "pi-extract-1",
        "type": "prompt",
        "message": "synthetic prompt",
    }


def test_rpc_client_fails_closed_on_failed_response() -> None:
    fake = _FakeProc(_records(success=False))
    with pytest.raises(PiRpcError, match="prompt command failed"):
        _prompt_with(fake)
    assert fake.killed is False


def test_rpc_client_fails_closed_on_aborted_settle() -> None:
    fake = _FakeProc(_records(aborted=True))
    with pytest.raises(PiRpcError, match="settled aborted"):
        _prompt_with(fake)


def test_rpc_client_fails_closed_without_final_message_end() -> None:
    records = [item for item in _records() if item["type"] != "message_end"]
    with pytest.raises(PiRpcError, match="no final assistant result"):
        _prompt_with(_FakeProc(records))


def test_rpc_client_extracts_text_from_mixed_message_update_blocks() -> None:
    records = _records()
    records[2]["message"]["content"] = [
        {"type": "thinking", "thinking": "ignored-block"},
    ]
    records.insert(
        1,
        {
            "type": "message_update",
            "assistantMessageEvent": {
                "type": "message",
                "content": [
                    {"type": "thinking", "thinking": "ignored-block"},
                    {"type": "text", "text": '{"sessions":[]}'},
                ],
            },
        },
    )
    text, _ = _prompt_with(_FakeProc(records))
    assert text == '{"sessions":[]}'
    assert "ignored-block" not in text


def test_rpc_client_ignores_non_text_blocks_in_message_end() -> None:
    records = _records()
    records[2]["message"]["content"] = [
        {"type": "thinking", "thinking": "ignored-block"},
        {"type": "tool_use", "id": "t1"},
        {"type": "text", "text": '{"sessions":[]}'},
    ]
    text, _ = _prompt_with(_FakeProc(records))
    assert text == '{"sessions":[]}'
    assert "ignored-block" not in text


def test_rpc_client_fails_closed_on_tool_call_event() -> None:
    records = _records()
    records.insert(
        1,
        {
            "type": "message_update",
            "assistantMessageEvent": {"type": "toolcall_start", "toolName": "bash"},
        },
    )
    with pytest.raises(PiRpcError, match="tool call"):
        _prompt_with(_FakeProc(records))


def test_child_env_never_inherits_database_credentials(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ANTHROPIC_API_KEY", "model-auth-only")
    monkeypatch.setenv("SSL_CERT_FILE", "/tmp/ca.pem")
    monkeypatch.setenv("PG_PASSWORD", "infra-secret")
    env = _child_env(["ANTHROPIC_API_KEY", "SSL_CERT_FILE"])
    assert env["HOME"] == "/home/appuser"
    assert env["TMPDIR"] == "/tmp/pi-work"
    assert "ANTHROPIC_API_KEY" in env and "SSL_CERT_FILE" in env
    assert "PG_PASSWORD" not in env
    with pytest.raises(PiRpcError, match="not allowed"):
        _child_env(["PG_PASSWORD"])


def test_child_env_accepts_pod_model_auth_names_only(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("LLM_BRAIN_LLM_API_KEY", "pod-model-auth")
    monkeypatch.setenv("LLM_BRAIN_LLM_BASE_URL", "https://model.internal.invalid")
    monkeypatch.setenv("NEURON_LEDGER_PG_DSN", "infra-secret-dsn")
    env = _child_env(["LLM_BRAIN_LLM_API_KEY", "LLM_BRAIN_LLM_BASE_URL"])
    assert "LLM_BRAIN_LLM_API_KEY" in env
    assert "LLM_BRAIN_LLM_BASE_URL" in env
    assert "NEURON_LEDGER_PG_DSN" not in env
    with pytest.raises(PiRpcError, match="not allowed"):
        _child_env(["NEURON_LEDGER_PG_DSN"])


def test_child_env_accepts_opencode_key_from_pod(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("OPENCODE_API_KEY", "model-auth-only")
    monkeypatch.setenv("NEURON_LEDGER_PG_DSN", "infra-secret")
    env = _child_env(["OPENCODE_API_KEY"])
    assert "OPENCODE_API_KEY" in env
    assert "NEURON_LEDGER_PG_DSN" not in env


def test_lease_ttl_exceeds_rpc_timeout() -> None:
    assert DEFAULT_TTL_SECONDS > _DEFAULT_TIMEOUT_SECONDS


def test_pi_rpc_error_reason_codes_are_stage_specific() -> None:
    assert PiRpcError("pi rpc prompt timed out").reason_code == SafeReasonCode.PI_RPC_TIMEOUT.value
    assert (
        PiRpcError("pi rpc prompt command failed").reason_code
        == SafeReasonCode.PI_RPC_DECLINED.value
    )
    assert (
        PiRpcError("pi rpc output $.facts must be an array").reason_code
        == SafeReasonCode.PI_RPC_INVALID_OUTPUT.value
    )
    assert _safe_reason(PiRpcError("pi rpc evidence ordinal is invalid")) == (
        SafeReasonCode.PI_RPC_EVIDENCE_INVALID.value
    )


def _settled_error_records(error_message: str, *, stop_reason: str = "error") -> list[dict]:
    return [
        {
            "id": "pi-extract-1",
            "type": "response",
            "command": "prompt",
            "success": True,
            "data": {"disposition": "started"},
        },
        {
            "type": "message_end",
            "message": {
                "role": "assistant",
                "stopReason": stop_reason,
                "errorMessage": error_message,
                "content": [],
            },
        },
        {"type": "agent_settled", "aborted": False},
    ]


def _reason_for_records(records: list[dict]) -> PiRpcError:
    with pytest.raises(PiRpcError) as exc:
        _prompt_with(_FakeProc(records))
    return exc.value


def test_message_end_auth_error_is_classified_without_leaking_raw_text() -> None:
    secret = "secret-token-xyz"
    err = _reason_for_records(_settled_error_records(f"HTTP 401 Unauthorized api key {secret}"))
    assert err.reason_code == SafeReasonCode.PI_RPC_AUTH_ERROR.value
    assert secret not in str(err)
    assert "401" not in str(err)


def test_message_end_model_not_found_is_classified() -> None:
    err = _reason_for_records(_settled_error_records("404 Model not found"))
    assert err.reason_code == SafeReasonCode.PI_RPC_MODEL_NOT_FOUND.value


def test_message_end_rate_limit_is_classified() -> None:
    err = _reason_for_records(_settled_error_records("429 rate limit exceeded"))
    assert err.reason_code == SafeReasonCode.PI_RPC_RATE_LIMITED.value


def test_message_end_network_error_is_provider_error() -> None:
    err = _reason_for_records(_settled_error_records("502 network upstream unavailable"))
    assert err.reason_code == SafeReasonCode.PI_RPC_PROVIDER_ERROR.value


def test_message_end_length_rejects_partial_text_as_truncated() -> None:
    records = [
        {
            "id": "pi-extract-1",
            "type": "response",
            "command": "prompt",
            "success": True,
            "data": {"disposition": "started"},
        },
        {
            "type": "message_update",
            "assistantMessageEvent": {
                "type": "message",
                "content": [{"type": "text", "text": "partial output"}],
            },
        },
        {
            "type": "message_end",
            "message": {
                "role": "assistant",
                "stopReason": "length",
                "content": [{"type": "text", "text": "partial output"}],
            },
        },
        {"type": "agent_settled", "aborted": False},
    ]
    err = _reason_for_records(records)
    assert err.reason_code == SafeReasonCode.PI_RPC_TRUNCATED.value
    assert "partial output" not in str(err)


def test_auto_retry_recovery_accepts_later_valid_message_end() -> None:
    records = [
        {
            "id": "pi-extract-1",
            "type": "response",
            "command": "prompt",
            "success": True,
            "data": {"disposition": "started"},
        },
        {
            "type": "message_end",
            "message": {
                "role": "assistant",
                "stopReason": "error",
                "errorMessage": "429 rate limit",
                "content": [],
            },
        },
        {
            "type": "message_end",
            "message": {
                "role": "assistant",
                "stopReason": "stop",
                "content": [{"type": "text", "text": '{"sessions":[]}'}],
            },
        },
        {"type": "agent_settled", "aborted": False},
    ]
    text, _ = _prompt_with(_FakeProc(records))
    assert text == '{"sessions":[]}'


def test_auto_retry_final_error_is_classified_after_settle_without_text() -> None:
    records = [
        {
            "id": "pi-extract-1",
            "type": "response",
            "command": "prompt",
            "success": True,
            "data": {"disposition": "started"},
        },
        {"type": "auto_retry_end", "success": False, "finalError": "429 too many requests"},
        {"type": "agent_settled", "aborted": False},
    ]
    err = _reason_for_records(records)
    assert err.reason_code == SafeReasonCode.PI_RPC_RATE_LIMITED.value


def test_parse_response_failure_is_declined_immediately() -> None:
    records = [
        {"type": "response", "command": "parse", "success": False},
        *_records(),
    ]
    err = _reason_for_records(records)
    assert err.reason_code == SafeReasonCode.PI_RPC_DECLINED.value


def test_prompt_response_auth_error_is_classified_without_raw_leak() -> None:
    raw = "No API key found for opencode-go"
    records = [
        {
            "id": "pi-extract-1",
            "type": "response",
            "command": "prompt",
            "success": False,
            "error": raw,
        }
    ]
    with pytest.raises(PiRpcError, match="prompt command failed") as exc:
        _prompt_with(_FakeProc(records))
    assert exc.value.reason_code == SafeReasonCode.PI_RPC_AUTH_ERROR.value
    assert raw not in str(exc.value)


def test_blocking_extension_ui_request_is_declined_immediately() -> None:
    records = [
        {
            "id": "pi-extract-1",
            "type": "response",
            "command": "prompt",
            "success": True,
            "data": {"disposition": "started"},
        },
        {"type": "extension_ui_request", "method": "confirm"},
        *_records(),
    ]
    err = _reason_for_records(records)
    assert err.reason_code == SafeReasonCode.PI_RPC_DECLINED.value


class _BrokenStdin(io.StringIO):
    def write(self, value: str) -> int:
        raise BrokenPipeError()

    def close(self) -> None:
        pass


class _BrokenPipeProc(_FakeProc):
    def __init__(self, *, stderr_text: str | None = None) -> None:
        super().__init__([])
        self.stdin = _BrokenStdin()
        if stderr_text is not None:
            self.stderr = io.StringIO(stderr_text)


def test_broken_pipe_uses_bounded_stderr_classification_without_leak() -> None:
    secret = "secret-token-xyz"
    with pytest.raises(PiRpcError, match="could not accept prompt") as exc:
        _prompt_with(_BrokenPipeProc(stderr_text=f"HTTP 401 Unauthorized {secret}"))
    assert exc.value.reason_code == SafeReasonCode.PI_RPC_AUTH_ERROR.value
    assert secret not in str(exc.value)


def test_broken_pipe_without_stderr_is_process_error() -> None:
    with pytest.raises(PiRpcError, match="could not accept prompt") as exc:
        _prompt_with(_BrokenPipeProc())
    assert exc.value.reason_code == SafeReasonCode.PI_RPC_PROCESS.value


def test_clean_settle_without_assistant_result_is_no_result() -> None:
    records = [item for item in _records() if item["type"] != "message_end"]
    with pytest.raises(PiRpcError, match="no final assistant result") as exc:
        _prompt_with(_FakeProc(records))
    assert exc.value.reason_code == SafeReasonCode.PI_RPC_NO_RESULT.value


def test_rpc_command_strips_redundant_provider_model_prefix() -> None:
    client = PiRpcClient(provider="opencode-go", model="opencode-go/muse-ember-1.1-free")
    assert client.command[-4:] == [
        "--provider",
        "opencode-go",
        "--model",
        "muse-ember-1.1-free",
    ]


def test_rpc_command_keeps_independent_model_namespace() -> None:
    client = PiRpcClient(provider="openrouter", model="moonshotai/kimi-k2.7-code")
    assert client.command[-4:] == [
        "--provider",
        "openrouter",
        "--model",
        "moonshotai/kimi-k2.7-code",
    ]


def test_rpc_command_omits_provider_without_model() -> None:
    client = PiRpcClient(provider="opencode-go", model="")
    assert "--provider" not in client.command
    assert "--model" not in client.command


def test_structured_message_update_numeric_status_is_auth_error() -> None:
    records = [
        {
            "id": "pi-extract-1",
            "type": "response",
            "command": "prompt",
            "success": True,
            "data": {"disposition": "started"},
        },
        {
            "type": "message_update",
            "assistantMessageEvent": {
                "type": "error",
                "error": {"status": 401},
            },
        },
        {"type": "agent_settled", "aborted": False},
    ]
    err = _reason_for_records(records)
    assert err.reason_code == SafeReasonCode.PI_RPC_AUTH_ERROR.value


class _EarlyEOFProc(_FakeProc):
    def __init__(self, *, stderr_text: str | None = None) -> None:
        super().__init__([])
        if stderr_text is not None:
            self.stderr = io.StringIO(stderr_text)


def test_early_stdout_eof_uses_stderr_model_classification_without_leak() -> None:
    raw_stderr = "Model not found: opencode-go/bad"
    with pytest.raises(PiRpcError, match="stream closed before agent_settled") as exc:
        _prompt_with(_EarlyEOFProc(stderr_text=raw_stderr))
    assert exc.value.reason_code == SafeReasonCode.PI_RPC_MODEL_NOT_FOUND.value
    assert raw_stderr not in str(exc.value)
    assert "opencode-go/bad" not in str(exc.value)


def test_early_stdout_eof_without_stderr_is_stream_closed() -> None:
    with pytest.raises(PiRpcError, match="stream closed before agent_settled") as exc:
        _prompt_with(_EarlyEOFProc())
    assert exc.value.reason_code == SafeReasonCode.PI_RPC_STREAM_CLOSED.value


def test_message_update_done_length_is_truncated_when_message_end_omits_stop_reason() -> None:
    records = [
        {
            "id": "pi-extract-1",
            "type": "response",
            "command": "prompt",
            "success": True,
            "data": {"disposition": "started"},
        },
        {
            "type": "message_update",
            "assistantMessageEvent": {"type": "done", "reason": "length"},
        },
        {
            "type": "message_end",
            "message": {
                "role": "assistant",
                "content": [{"type": "text", "text": "partial output"}],
            },
        },
        {"type": "agent_settled", "aborted": False},
    ]
    err = _reason_for_records(records)
    assert err.reason_code == SafeReasonCode.PI_RPC_TRUNCATED.value


def test_rpc_error_http_status_is_sanitized_and_closed() -> None:
    assert PiRpcError("x", http_status=401).http_status == 401
    assert PiRpcError("x", http_status=429).http_status == 429
    assert PiRpcError("x", http_status=502).http_status == 502
    assert PiRpcError("x", http_status=99).http_status is None
    assert PiRpcError("x", http_status=600).http_status is None


def test_provider_error_carries_http_status_without_raw_text() -> None:
    records = _settled_error_records("HTTP 429 rate limit secret-value")
    err = _reason_for_records(records)
    assert err.reason_code == SafeReasonCode.PI_RPC_RATE_LIMITED.value
    assert err.http_status == 429
    assert "secret-value" not in str(err)


class _ScriptedPromptClient:
    def __init__(self, outcomes: list[object]) -> None:
        self.outcomes = list(outcomes)
        self.messages: list[str] = []

    def prompt(self, message: str) -> str:
        self.messages.append(message)
        outcome = self.outcomes.pop(0)
        if isinstance(outcome, BaseException):
            raise outcome
        return str(outcome)


def test_extract_window_retries_truncation_once_with_compact_prompt() -> None:
    client = _ScriptedPromptClient(
        [
            PiRpcError("pi rpc assistant response truncated"),
            json.dumps(_payload(), ensure_ascii=True),
        ]
    )
    window = _window(_record(4, "alpha beta"))
    retry_calls: list[int] = []
    result = extract_window(
        window,  # type: ignore[arg-type]
        client=client,
        extractor_version="extractor-v1",
        prompt_version="prompt-v1",
        operation_kind="initial",
        before_retry=lambda: retry_calls.append(1),
    )
    assert result.window_id
    assert retry_calls == [1]
    assert len(client.messages) == 2
    assert "Previous response was truncated" not in client.messages[0]
    assert "Previous response was truncated" in client.messages[1]
    assert "strictly compact minified JSON" in client.messages[1]


def test_extract_window_truncation_retry_bound_is_enforced() -> None:
    client = _ScriptedPromptClient(
        [
            PiRpcError("pi rpc assistant response truncated"),
            PiRpcError("pi rpc assistant response truncated"),
        ]
    )
    window = _window(_record(4, "alpha beta"))
    with pytest.raises(PiRpcError) as exc:
        extract_window(
            window,  # type: ignore[arg-type]
            client=client,
            extractor_version="extractor-v1",
            prompt_version="prompt-v1",
            operation_kind="initial",
            max_truncation_retries=1,
        )
    assert exc.value.reason_code == SafeReasonCode.PI_RPC_TRUNCATED.value
    assert len(client.messages) == 2

    client = _ScriptedPromptClient([PiRpcError("pi rpc assistant response truncated")])
    with pytest.raises(PiRpcError):
        extract_window(
            window,  # type: ignore[arg-type]
            client=client,
            extractor_version="extractor-v1",
            prompt_version="prompt-v1",
            operation_kind="initial",
            max_truncation_retries=0,
        )
    assert len(client.messages) == 1


@pytest.mark.parametrize(
    "reason_code",
    [SafeReasonCode.PI_RPC_AUTH_ERROR.value, SafeReasonCode.PI_RPC_TIMEOUT.value],
)
def test_extract_window_never_retries_non_truncation_errors(reason_code: str) -> None:
    client = _ScriptedPromptClient([PiRpcError("synthetic failure", reason_code=reason_code)])
    with pytest.raises(PiRpcError):
        extract_window(
            _window(_record(4, "alpha beta")),  # type: ignore[arg-type]
            client=client,
            extractor_version="extractor-v1",
            prompt_version="prompt-v1",
            operation_kind="initial",
        )
    assert len(client.messages) == 1


def test_extract_window_derives_deterministic_semantic_fact_id_ignoring_llm_id() -> None:
    payload_a = _payload()
    payload_a["facts"][0]["fact_id"] = "fact-1"  # matches OPAQUE_ID_RE
    payload_b = _payload()
    payload_b["facts"][0]["fact_id"] = "fact-999"  # different valid opaque id
    payload_c = _payload()
    payload_c["facts"][0]["fact_id"] = "free form untrusted fact id"  # non-opaque

    expected = stable_fact_id(
        slot_key="slot-1",
        subject_key="pi-rpc",
        predicate="feeds",
        object_value="graph",
        object_entity_key="graph-key",
        fact_text="Pi RPC feeds the graph",
    )
    res_a, _ = _run(payload_a)
    res_b, _ = _run(payload_b)
    res_c, _ = _run(payload_c)
    assert res_a.facts[0].fact_id == expected
    assert res_b.facts[0].fact_id == expected
    assert res_c.facts[0].fact_id == expected
    assert OPAQUE_ID_RE.fullmatch(expected)

    # Same untrusted LLM fact_id with different semantic content -> distinct fact_ids.
    payload_diff = _payload()
    payload_diff["facts"][0]["fact_id"] = "fact-1"
    payload_diff["facts"][0]["fact_text"] = "Pi RPC feeds a different target"
    res_diff, _ = _run(payload_diff)
    assert res_diff.facts[0].fact_id != expected

    # Correction lane with same semantic content keeps the exact same fact_id.
    corr_result = extract_window(
        _window(_record(4, "alpha beta")),  # type: ignore[arg-type]
        client=_FakeClient(payload_a),
        extractor_version="extractor-v1",
        prompt_version="prompt-v1",
        operation_kind="correction",
        correction_id="pi-correction:" + "4" * 64,
    )
    assert corr_result.facts[0].fact_id == expected

    # Secret inside untrusted LLM fact_id is still rejected by public safety gate.
    payload_secret = _payload()
    payload_secret["facts"][0]["fact_id"] = "API_KEY: s3cr3t"
    with pytest.raises(PiRpcError) as exc:
        _run(payload_secret)
    assert str(exc.value) == "pi rpc output failed public safety gate"
    assert "s3cr3t" not in str(exc.value)


@pytest.mark.parametrize(
    "records",
    [
        [
            {
                "id": "pi-extract-1",
                "type": "response",
                "command": "prompt",
                "success": True,
                "data": {"disposition": "started"},
            },
            {
                "type": "message_update",
                "assistantMessageEvent": {
                    "type": "done",
                    "reason": "length",
                    "content": [{"type": "text", "text": "partial-done-leak"}],
                },
            },
            {"type": "agent_settled", "aborted": False},
        ],
        [
            {
                "id": "pi-extract-1",
                "type": "response",
                "command": "prompt",
                "success": True,
                "data": {"disposition": "started"},
            },
            {
                "type": "message_update",
                "assistantMessageEvent": {"type": "done", "reason": "max_tokens"},
            },
            {
                "type": "message_end",
                "message": {
                    "role": "assistant",
                    "content": [{"type": "text", "text": "partial-after-max-tokens"}],
                },
            },
            {"type": "agent_settled", "aborted": False},
        ],
        [
            {
                "id": "pi-extract-1",
                "type": "response",
                "command": "prompt",
                "success": True,
                "data": {"disposition": "started"},
            },
            {
                "type": "message_update",
                "assistantMessageEvent": {
                    "type": "text_delta",
                    "delta": "partial",
                    "finish_reason": "length",
                    "content": [{"type": "text", "text": "partial-finish-reason"}],
                },
            },
            {"type": "agent_settled", "aborted": False},
        ],
        [
            {
                "id": "pi-extract-1",
                "type": "response",
                "command": "prompt",
                "success": True,
                "data": {"disposition": "started"},
            },
            {
                "type": "message_update",
                "assistantMessageEvent": {
                    "type": "done",
                    "message": {
                        "stopReason": "max_output_tokens",
                        "content": [{"type": "text", "text": "partial-nested-max-output"}],
                    },
                },
            },
            {"type": "agent_settled", "aborted": False},
        ],
        [
            {
                "id": "pi-extract-1",
                "type": "response",
                "command": "prompt",
                "success": True,
                "data": {"disposition": "started"},
            },
            {
                "type": "message_end",
                "message": {
                    "role": "assistant",
                    "finish_reason": "length",
                    "content": [{"type": "text", "text": "partial-message-end-finish"}],
                },
            },
            {"type": "agent_settled", "aborted": False},
        ],
        [
            {
                "id": "pi-extract-1",
                "type": "response",
                "command": "prompt",
                "success": True,
                "data": {"disposition": "started"},
            },
            {
                "type": "message_end",
                "message": {
                    "role": "assistant",
                    "stopReason": "max_tokens",
                    "content": [{"type": "text", "text": "partial-stop-max-tokens"}],
                },
            },
            {"type": "agent_settled", "aborted": False},
        ],
    ],
)
def test_rpc_client_rejects_all_truncation_signals_without_returning_partial_text(
    records: list[dict],
) -> None:
    err = _reason_for_records(records)
    assert err.reason_code == SafeReasonCode.PI_RPC_TRUNCATED.value
    assert err.detail_kind == "pi_rpc_stop_reason_length"
    assert "partial-" not in str(err)


def test_rpc_client_rejects_missing_message_end_after_content_update() -> None:
    records = [
        {
            "id": "pi-extract-1",
            "type": "response",
            "command": "prompt",
            "success": True,
            "data": {"disposition": "started"},
        },
        {
            "type": "message_update",
            "assistantMessageEvent": {
                "type": "message",
                "content": [{"type": "text", "text": '{"entities":[],"facts":['}],
            },
        },
        {"type": "agent_settled", "aborted": False},
    ]
    err = _reason_for_records(records)
    assert err.reason_code == SafeReasonCode.PI_RPC_TRUNCATED.value
    assert err.detail_kind == "pi_rpc_missing_message_end"


def test_rpc_client_enforces_output_and_stream_byte_caps() -> None:
    oversized = '{"entities":[],"facts":[],"pad":"' + ("x" * 200) + '"}'
    records = [
        {
            "id": "pi-extract-1",
            "type": "response",
            "command": "prompt",
            "success": True,
            "data": {"disposition": "started"},
        },
        {
            "type": "message_end",
            "message": {
                "role": "assistant",
                "stopReason": "stop",
                "content": [{"type": "text", "text": oversized}],
            },
        },
        {"type": "agent_settled", "aborted": False},
    ]
    with pytest.raises(PiRpcError) as out_exc:
        _prompt_with(_FakeProc(records), max_output_bytes=64)
    assert out_exc.value.reason_code == SafeReasonCode.PI_RPC_TRUNCATED.value
    assert out_exc.value.detail_kind == "pi_rpc_output_cap_exceeded"
    assert out_exc.value.expected_count == 64
    assert (out_exc.value.actual_count or 0) > 64

    with pytest.raises(PiRpcError) as stream_exc:
        _prompt_with(_FakeProc(records), max_stream_bytes=120)
    assert stream_exc.value.reason_code == SafeReasonCode.PI_RPC_TRUNCATED.value
    assert stream_exc.value.detail_kind == "pi_rpc_stream_cap_exceeded"
    assert stream_exc.value.expected_count == 120
    assert (stream_exc.value.actual_count or 0) > 120


def test_rpc_client_enforces_stream_idle_timeout_and_terminates_proc() -> None:
    import subprocess
    import threading

    class _BlockingStdout:
        def __init__(self, first_line: str, release: threading.Event) -> None:
            self._lines = [first_line]
            self._release = release

        def __iter__(self):
            yield self._lines[0]
            self._release.wait(timeout=5)

    class _BlockingProc:
        def __init__(self) -> None:
            self.pid = 999999
            self.stdin = _FakeStdin()
            self._release = threading.Event()
            ack = json.dumps(
                {
                    "id": "pi-extract-1",
                    "type": "response",
                    "command": "prompt",
                    "success": True,
                    "data": {"disposition": "started"},
                }
            ) + "\n"
            self.stdout = _BlockingStdout(ack, self._release)
            self.killed = False
            self.wait_calls = 0

        def poll(self):
            return 0 if self.killed else None

        def wait(self, timeout: float | None = None) -> int:
            self.wait_calls += 1
            if not self.killed and timeout == 5:
                raise subprocess.TimeoutExpired("pi", 5)
            return 0

        def kill(self) -> None:
            self.killed = True
            self._release.set()

    proc = _BlockingProc()
    with (
        patch(
            "agent_knowledge.llm_brain_core.pi_compact.extractor.subprocess.Popen",
            return_value=proc,
        ),
        patch(
            "agent_knowledge.llm_brain_core.pi_compact.extractor.os.killpg",
            side_effect=ProcessLookupError,
        ),
    ):
        with pytest.raises(PiRpcError) as exc:
            PiRpcClient(
                timeout_seconds=5.0,
                stream_idle_timeout_seconds=0.05,
            ).prompt("synthetic prompt")
    assert exc.value.reason_code == SafeReasonCode.PI_RPC_TIMEOUT.value
    assert exc.value.detail_kind == "pi_rpc_stream_idle_timeout"
    assert proc.killed is True


def test_parse_json_object_handles_fences_prose_and_rejects_truncated_nested() -> None:
    fenced = (
        "Here is the extraction output:\n"
        "```json\n"
        '{"entities":[],"facts":[]}\n'
        "```\n"
        "Summary complete."
    )
    assert _parse_json_object(fenced) == {"entities": [], "facts": []}

    prose_with_braces = (
        'Note {ignored prose} before payload: {"entities":[],"facts":[]} trailing {tag}'
    )
    assert _parse_json_object(prose_with_braces) == {"entities": [], "facts": []}

    with pytest.raises(PiRpcError) as empty_exc:
        _parse_json_object("   \n ")
    assert empty_exc.value.reason_code == SafeReasonCode.PI_RPC_INVALID_JSON.value
    assert empty_exc.value.detail_kind == "pi_rpc_json_empty"

    truncated = (
        '{"entities":[{"source_ordinal":4,"exact_quote":"alpha"}],'
        '"facts":[{"fact_id":'
    )
    with pytest.raises(PiRpcError) as trunc_exc:
        _parse_json_object(truncated)
    assert trunc_exc.value.reason_code == SafeReasonCode.PI_RPC_INVALID_JSON.value
    assert trunc_exc.value.detail_kind == "pi_rpc_json_truncated"

    with pytest.raises(PiRpcError) as mal_exc:
        _parse_json_object("plain prose without any json object")
    assert mal_exc.value.reason_code == SafeReasonCode.PI_RPC_INVALID_JSON.value
    assert mal_exc.value.detail_kind == "pi_rpc_json_malformed"


def test_extract_window_retries_truncation_and_invalid_json_with_backoff() -> None:
    window = _window(_record(4, "alpha beta"))

    # 1) Two truncations followed by success uses escalating compact prompts and exponential backoff.
    sleeps: list[float] = []
    renewals: list[int] = []
    trunc_client = _ScriptedPromptClient(
        [
            PiRpcError("pi rpc assistant response truncated"),
            PiRpcError("pi rpc assistant response truncated"),
            json.dumps(_payload(), ensure_ascii=True),
        ]
    )
    result = extract_window(
        window,  # type: ignore[arg-type]
        client=trunc_client,
        extractor_version="extractor-v1",
        prompt_version="prompt-v1",
        operation_kind="initial",
        max_truncation_retries=2,
        retry_backoff_seconds=0.5,
        before_retry=lambda: renewals.append(1),
        sleep=sleeps.append,
    )
    assert result.window_id
    assert len(trunc_client.messages) == 3
    assert sleeps == [0.5, 1.0]
    assert renewals == [1, 1]
    assert "Previous response was truncated at the output token limit." in trunc_client.messages[1]
    assert "Previous response was truncated at the output token limit again." in trunc_client.messages[2]
    assert "no markdown fences" in trunc_client.messages[2]

    # 2) Invalid / truncated JSON is retried up to max_invalid_json_retries and recovers.
    json_sleeps: list[float] = []
    json_renewals: list[int] = []
    json_client = _ScriptedPromptClient(
        [
            '{"entities":[{"source_ordinal":4,"exact_quote":"alpha"}],"facts":[{"fact_id":',
            "not valid json",
            json.dumps(_payload(), ensure_ascii=True),
        ]
    )
    recovered = extract_window(
        window,  # type: ignore[arg-type]
        client=json_client,
        extractor_version="extractor-v1",
        prompt_version="prompt-v1",
        operation_kind="initial",
        max_invalid_json_retries=2,
        retry_backoff_seconds=0.25,
        before_retry=lambda: json_renewals.append(1),
        sleep=json_sleeps.append,
    )
    assert recovered.window_id
    assert len(json_client.messages) == 3
    assert json_sleeps == [0.25, 0.5]
    assert json_renewals == [1, 1]
    assert "Previous response was not valid JSON." not in json_client.messages[0]
    assert "Previous response was not valid JSON." in json_client.messages[1]
    assert "Previous response was not valid JSON." in json_client.messages[2]

    # 3) Exhausting invalid JSON retries fails closed with PI_RPC_INVALID_JSON.
    exhausted_client = _ScriptedPromptClient(["bad", "bad", "bad"])
    with pytest.raises(PiRpcError) as exhausted_exc:
        extract_window(
            window,  # type: ignore[arg-type]
            client=exhausted_client,
            extractor_version="extractor-v1",
            prompt_version="prompt-v1",
            operation_kind="initial",
            max_invalid_json_retries=2,
            retry_backoff_seconds=0.0,
        )
    assert exhausted_exc.value.reason_code == SafeReasonCode.PI_RPC_INVALID_JSON.value
    assert exhausted_exc.value.detail_kind == "pi_rpc_json_malformed"
    assert len(exhausted_client.messages) == 3

    zero_retry_client = _ScriptedPromptClient(["bad"])
    with pytest.raises(PiRpcError) as zero_exc:
        extract_window(
            window,  # type: ignore[arg-type]
            client=zero_retry_client,
            extractor_version="extractor-v1",
            prompt_version="prompt-v1",
            operation_kind="initial",
            max_invalid_json_retries=0,
            retry_backoff_seconds=0.0,
        )
    assert zero_exc.value.reason_code == SafeReasonCode.PI_RPC_INVALID_JSON.value
    assert len(zero_retry_client.messages) == 1

    # 4) Schema / evidence validation errors remain non-retryable.
    bad_schema_client = _ScriptedPromptClient(['{"entities":[],"facts":"invalid"}'])
    with pytest.raises(PiRpcError) as schema_exc:
        extract_window(
            window,  # type: ignore[arg-type]
            client=bad_schema_client,
            extractor_version="extractor-v1",
            prompt_version="prompt-v1",
            operation_kind="initial",
            retry_backoff_seconds=0.0,
        )
    assert schema_exc.value.reason_code == SafeReasonCode.PI_RPC_INVALID_OUTPUT.value
    assert len(bad_schema_client.messages) == 1

    bad_evidence_payload = _payload(quote="Outside", ordinal=99)
    bad_evidence_client = _ScriptedPromptClient([json.dumps(bad_evidence_payload)])
    with pytest.raises(PiRpcError) as ev_exc:
        extract_window(
            window,  # type: ignore[arg-type]
            client=bad_evidence_client,
            extractor_version="extractor-v1",
            prompt_version="prompt-v1",
            operation_kind="initial",
            retry_backoff_seconds=0.0,
        )
    assert ev_exc.value.reason_code == SafeReasonCode.PI_RPC_EVIDENCE_INVALID.value
    assert len(bad_evidence_client.messages) == 1


def _extract_prompt_payload(message: str) -> dict[str, Any]:
    return json.loads(message[message.index("{") :])


def test_parse_json_object_repairs_safe_syntax_and_rejects_truncated() -> None:
    trailing_commas = '{"entities":[], "facts":[],}'
    assert _parse_json_object(trailing_commas) == {"entities": [], "facts": []}

    inline_no_space = 'Done:\n```json{"entities":[],"facts":[],}```\nend'
    assert _parse_json_object(inline_no_space) == {"entities": [], "facts": []}

    bom_wrapped = '\ufeff  {"entities":[],"facts":[]}'
    assert _parse_json_object(bom_wrapped) == {"entities": [], "facts": []}

    double_encoded = json.dumps('{"entities":[],"facts":[]}')
    assert _parse_json_object(double_encoded) == {"entities": [], "facts": []}

    unescaped_control = '{"entities":[],"facts":[{"fact_text":"line1\nline2\tcol"}]}'
    assert _parse_json_object(unescaped_control) == {
        "entities": [],
        "facts": [{"fact_text": "line1\nline2\tcol"}],
    }

    prose_around_repaired = (
        'Note {ignored prose} payload: {"entities":[{"a":1,},],"facts":[],} {tail}'
    )
    assert _parse_json_object(prose_around_repaired) == {
        "entities": [{"a": 1}],
        "facts": [],
    }

    regex_quote_text = r"regex \d+\s+items and \'q\' in \users"
    window = _window(_record(4, regex_quote_text))
    bad_escape_response = (
        '{"entities":[{"canonical_key":"entity-re","name":"Regex","entity_type":"pattern",'
        '"summary":"pattern","evidence":[{"source_ordinal":4,'
        '"exact_quote":"regex \\d+\\s+items and \\\'q\\\' in \\users"}],}],'
        '"facts":[{"fact_id":"f-re","slot_key":"regex-slot","subject_key":"entity-re",'
        '"predicate":"matches","object_value":"digits","object_entity_key":null,'
        '"fact_text":"regex rule","slot_cardinality":"single","state_change":"asserted",'
        '"prior_value_hint":null,"evidence":[{"source_ordinal":4,'
        '"exact_quote":"regex \\d+\\s+items and \\\'q\\\' in \\users"}],}],}'
    )
    recovered = extract_window(
        window,  # type: ignore[arg-type]
        client=_ScriptedPromptClient([bad_escape_response]),
        extractor_version="extractor-v1",
        prompt_version="prompt-v1",
        operation_kind="initial",
        retry_backoff_seconds=0.0,
    )
    assert recovered.entities[0].evidence[0].redacted_utf8_start == 0
    assert recovered.entities[0].evidence[0].redacted_utf8_end == len(
        regex_quote_text.encode("utf-8")
    )

    for truncated_payload in (
        '{"entities":[{"a":1,"b":"unclosed',
        '{"entities":[{"a":1,',
        '```json\n{"entities":[{"a":1}',
    ):
        with pytest.raises(PiRpcError) as exc:
            _parse_json_object(truncated_payload)
        assert exc.value.reason_code == SafeReasonCode.PI_RPC_INVALID_JSON.value
        assert exc.value.detail_kind == "pi_rpc_json_truncated"


def test_extract_window_escalates_two_stage_strict_json_reprompt() -> None:
    window = _window(_record(4, "alpha beta"))
    client = _ScriptedPromptClient(
        [
            '{"entities":[{"source_ordinal":4}],"facts":[{"fact_id":',
            "still not valid json",
            json.dumps(_payload(), ensure_ascii=True),
        ]
    )
    result = extract_window(
        window,  # type: ignore[arg-type]
        client=client,
        extractor_version="extractor-v1",
        prompt_version="prompt-v1",
        operation_kind="initial",
        retry_backoff_seconds=0.0,
    )
    assert result.window_id
    assert len(client.messages) == 3
    assert "Previous response was not valid JSON." not in client.messages[0]
    assert "Previous response was not valid JSON." in client.messages[1]
    assert "no trailing commas" in client.messages[1]
    assert "Previous response was truncated at the output token limit." in client.messages[1]
    assert "Strict JSON mode:" in client.messages[2]
    assert "RFC 8259" in client.messages[2]


def test_extract_window_adaptive_split_recovers_multi_record_and_deduplicates() -> None:
    window = _window(
        _record(0, "alpha token PI_A"),
        _record(1, "beta token PI_B"),
    )

    class _SplitMultiClient:
        def __init__(self) -> None:
            self.messages: list[str] = []

        def prompt(self, message: str) -> str:
            self.messages.append(message)
            payload = _extract_prompt_payload(message)
            ordinals = [int(item["source_ordinal"]) for item in payload["target_records"]]
            if len(ordinals) > 1:
                raise PiRpcError(
                    "pi rpc assistant response truncated",
                    reason_code=SafeReasonCode.PI_RPC_TRUNCATED.value,
                    detail_kind="pi_rpc_stop_reason_length",
                )
            ordinal = ordinals[0]
            quote = "alpha token PI_A" if ordinal == 0 else "beta token PI_B"
            unique_key = "ent-alpha" if ordinal == 0 else "ent-beta"
            return json.dumps(
                {
                    "entities": [
                        {
                            "canonical_key": "ent-shared",
                            "name": "Shared",
                            "entity_type": "concept",
                            "summary": "s" if ordinal == 0 else "shared longer summary",
                            "evidence": [{"source_ordinal": ordinal, "exact_quote": quote}],
                        },
                        {
                            "canonical_key": unique_key,
                            "name": unique_key,
                            "entity_type": "concept",
                            "summary": unique_key,
                            "evidence": [{"source_ordinal": ordinal, "exact_quote": quote}],
                        },
                    ],
                    "facts": [
                        {
                            "fact_id": f"f-shared-{ordinal}",
                            "slot_key": "shared-slot",
                            "subject_key": "ent-shared",
                            "predicate": "observed",
                            "object_value": "yes",
                            "object_entity_key": None,
                            "fact_text": "shared assertion across split",
                            "slot_cardinality": "single",
                            "state_change": "asserted",
                            "prior_value_hint": None,
                            "evidence": [{"source_ordinal": ordinal, "exact_quote": quote}],
                        }
                    ],
                },
                ensure_ascii=True,
            )

    client = _SplitMultiClient()
    renewals: list[int] = []
    result = extract_window(
        window,  # type: ignore[arg-type]
        client=client,
        extractor_version="extractor-v1",
        prompt_version="prompt-v1",
        operation_kind="initial",
        retry_backoff_seconds=0.0,
        before_retry=lambda: renewals.append(1),
    )
    assert len(client.messages) == 4
    assert len(renewals) == 3
    assert result.window_id == window.window_id
    assert result.operation_id == stable_operation_id(
        window.window_id, "extractor-v1", "prompt-v1", "initial", None
    )
    assert len(result.entities) == 3
    shared = next(ent for ent in result.entities if ent.canonical_key == "ent-shared")
    assert shared.summary == "shared longer summary"
    assert tuple(ref.source_ordinal for ref in shared.evidence) == (0, 1)
    assert len(result.facts) == 1
    assert tuple(ref.source_ordinal for ref in result.facts[0].evidence) == (0, 1)


def test_extract_window_merges_same_window_duplicate_semantic_facts() -> None:
    window = _window(
        _record(0, "alpha token PI_A", observed_at="2026-11-28T09:00:00+00:00", quality="exact_turn_ts"),
        _record(1, "beta token PI_B", observed_at="2026-11-28T10:00:00+00:00", quality="exact_turn_ts"),
    )
    base_fact = {
        "slot_key": "shared-slot",
        "subject_key": "subj-shared",
        "predicate": "observed",
        "object_value": "yes",
        "object_entity_key": None,
        "fact_text": "shared assertion repeated",
        "slot_cardinality": "single",
        "state_change": "asserted",
        "prior_value_hint": None,
    }
    payload = {
        "entities": [],
        "facts": [
            {**base_fact, "fact_id": "llm-fact-one",
             "evidence": [{"source_ordinal": 0, "exact_quote": "alpha token PI_A"}]},
            {**base_fact, "fact_id": "llm-fact-two",
             "evidence": [{"source_ordinal": 1, "exact_quote": "beta token PI_B"}]},
        ],
    }
    result = extract_window(
        window,  # type: ignore[arg-type]
        client=_FakeClient(payload),
        extractor_version="extractor-v1",
        prompt_version="prompt-v1",
        operation_kind="initial",
        retry_backoff_seconds=0.0,
    )
    assert len(result.facts) == 1
    assert tuple(ref.source_ordinal for ref in result.facts[0].evidence) == (0, 1)
    assert result.facts[0].asserted_at == "2026-11-28T09:00:00+00:00"


def test_extract_window_adaptive_split_handles_large_single_record_utf8() -> None:
    first_chunk = ("한글 문맥 설명 " * 40) + "PREFIX_TOKEN_UNIQUE\n"
    second_chunk = ("세부 내용 기록 " * 40) + "SUFFIX_TOKEN_UNIQUE\n"
    full_text = first_chunk + second_chunk
    full_bytes = full_text.encode("utf-8")
    assert len(full_bytes) >= 512
    window = _window(_record(4, full_text))

    class _SplitSingleClient:
        def __init__(self) -> None:
            self.slices: list[str] = []

        def prompt(self, message: str) -> str:
            payload = _extract_prompt_payload(message)
            slice_text = str(payload["target_records"][0]["redacted_text"])
            self.slices.append(slice_text)
            has_prefix = "PREFIX_TOKEN_UNIQUE" in slice_text
            has_suffix = "SUFFIX_TOKEN_UNIQUE" in slice_text
            if has_prefix and has_suffix:
                raise PiRpcError(
                    "pi rpc assistant response truncated",
                    reason_code=SafeReasonCode.PI_RPC_TRUNCATED.value,
                    detail_kind="pi_rpc_stop_reason_length",
                )
            token = "PREFIX_TOKEN_UNIQUE" if has_prefix else "SUFFIX_TOKEN_UNIQUE"
            slot = "prefix-slot" if has_prefix else "suffix-slot"
            return json.dumps(
                {
                    "entities": [],
                    "facts": [
                        {
                            "fact_id": f"f-{slot}",
                            "slot_key": slot,
                            "subject_key": "subj-unicode",
                            "predicate": "contains",
                            "object_value": token,
                            "object_entity_key": None,
                            "fact_text": f"contains {token}",
                            "slot_cardinality": "single",
                            "state_change": "asserted",
                            "prior_value_hint": None,
                            "evidence": [{"source_ordinal": 4, "exact_quote": token}],
                        }
                    ],
                },
                ensure_ascii=True,
            )

    client = _SplitSingleClient()
    result = extract_window(
        window,  # type: ignore[arg-type]
        client=client,
        extractor_version="extractor-v1",
        prompt_version="prompt-v1",
        operation_kind="initial",
        retry_backoff_seconds=0.0,
    )
    assert len(client.slices) == 4
    assert len(result.facts) == 2
    for fact, expected_token in zip(result.facts, ("PREFIX_TOKEN_UNIQUE", "SUFFIX_TOKEN_UNIQUE")):
        ref = fact.evidence[0]
        assert full_bytes[ref.redacted_utf8_start : ref.redacted_utf8_end] == expected_token.encode(
            "utf-8"
        )


def test_extract_window_adaptive_split_fails_closed_and_respects_max_depth() -> None:
    two_records = _window(_record(0, "left token"), _record(1, "right token"))

    class _HalfFailClient:
        def prompt(self, message: str) -> str:
            payload = _extract_prompt_payload(message)
            ordinals = [int(item["source_ordinal"]) for item in payload["target_records"]]
            if len(ordinals) > 1 or ordinals[0] == 1:
                raise PiRpcError(
                    "pi rpc assistant response truncated",
                    reason_code=SafeReasonCode.PI_RPC_TRUNCATED.value,
                    detail_kind="pi_rpc_stop_reason_length",
                )
            return json.dumps(
                {
                    "entities": [],
                    "facts": [
                        {
                            "fact_id": "f-left",
                            "slot_key": "left-slot",
                            "subject_key": "subj-left",
                            "predicate": "has",
                            "object_value": "left",
                            "object_entity_key": None,
                            "fact_text": "left",
                            "slot_cardinality": "single",
                            "state_change": "asserted",
                            "prior_value_hint": None,
                            "evidence": [{"source_ordinal": 0, "exact_quote": "left token"}],
                        }
                    ],
                },
                ensure_ascii=True,
            )

    with pytest.raises(PiRpcError) as half_exc:
        extract_window(
            two_records,  # type: ignore[arg-type]
            client=_HalfFailClient(),
            extractor_version="extractor-v1",
            prompt_version="prompt-v1",
            operation_kind="initial",
            retry_backoff_seconds=0.0,
        )
    assert half_exc.value.reason_code == SafeReasonCode.PI_RPC_TRUNCATED.value

    four_records = _window(
        _record(0, "t0"),
        _record(1, "t1"),
        _record(2, "t2"),
        _record(3, "t3"),
    )

    class _LeafOnlyClient:
        def __init__(self) -> None:
            self.calls = 0

        def prompt(self, message: str) -> str:
            self.calls += 1
            payload = _extract_prompt_payload(message)
            ordinals = [int(item["source_ordinal"]) for item in payload["target_records"]]
            if len(ordinals) > 1:
                raise PiRpcError(
                    "pi rpc assistant response truncated",
                    reason_code=SafeReasonCode.PI_RPC_TRUNCATED.value,
                    detail_kind="pi_rpc_stop_reason_length",
                )
            ord_idx = ordinals[0]
            return json.dumps(
                {
                    "entities": [],
                    "facts": [
                        {
                            "fact_id": f"f-{ord_idx}",
                            "slot_key": f"slot-{ord_idx}",
                            "subject_key": f"subj-{ord_idx}",
                            "predicate": "has",
                            "object_value": f"t{ord_idx}",
                            "object_entity_key": None,
                            "fact_text": f"t{ord_idx}",
                            "slot_cardinality": "single",
                            "state_change": "asserted",
                            "prior_value_hint": None,
                            "evidence": [{"source_ordinal": ord_idx, "exact_quote": f"t{ord_idx}"}],
                        }
                    ],
                },
                ensure_ascii=True,
            )

    no_split_client = _LeafOnlyClient()
    with pytest.raises(PiRpcError):
        extract_window(
            two_records,  # type: ignore[arg-type]
            client=no_split_client,
            extractor_version="extractor-v1",
            prompt_version="prompt-v1",
            operation_kind="initial",
            max_split_depth=0,
            retry_backoff_seconds=0.0,
        )
    assert no_split_client.calls == 3

    depth_one_client = _LeafOnlyClient()
    with pytest.raises(PiRpcError):
        extract_window(
            four_records,  # type: ignore[arg-type]
            client=depth_one_client,
            extractor_version="extractor-v1",
            prompt_version="prompt-v1",
            operation_kind="initial",
            max_split_depth=1,
            retry_backoff_seconds=0.0,
        )

    depth_two_client = _LeafOnlyClient()
    recovered = extract_window(
        four_records,  # type: ignore[arg-type]
        client=depth_two_client,
        extractor_version="extractor-v1",
        prompt_version="prompt-v1",
        operation_kind="initial",
        max_split_depth=2,
        retry_backoff_seconds=0.0,
    )
    assert len(recovered.facts) == 4


def test_parse_json_object_lossless_multi_case_recovery() -> None:
    thinking_wrapped = (
        '<think>Scratchpad "draft" {"entities":[{"bad":1}]}</think>\n'
        '{"entities":[],"facts":[]}\n'
        "<thought>Done</thought>"
    )
    assert _parse_json_object(thinking_wrapped) == {"entities": [], "facts": []}

    thinking_in_quote_preserved = _payload(quote="alpha <think>keep</think>")
    valid_with_think_quote = json.dumps(thinking_in_quote_preserved, ensure_ascii=True)
    parsed_quote_payload = _parse_json_object(valid_with_think_quote)
    assert parsed_quote_payload["entities"][0]["evidence"][0]["exact_quote"] == (
        "alpha <think>keep</think>"
    )

    quoted_preamble_postamble = (
        'Note: omitted "context" items before JSON.\n'
        '{"entities":[],"facts":[]}\n'
        'Footer referencing "other" text.'
    )
    assert _parse_json_object(quoted_preamble_postamble) == {"entities": [], "facts": []}

    stray_quote_and_brace = (
        'User\'s 5" screen}\n{"entities":[],"facts":[]}\nDone.'
    )
    assert _parse_json_object(stray_quote_and_brace) == {"entities": [], "facts": []}

    fenced_no_trailing_nl = '```json\n{"entities":[],"facts":[]}```'
    assert _parse_json_object(fenced_no_trailing_nl) == {"entities": [], "facts": []}

    tilde_and_four_ticks = '~~~~json\n{"entities":[],"facts":[]}~~~~'
    assert _parse_json_object(tilde_and_four_ticks) == {"entities": [], "facts": []}
    four_ticks = '````json\n{"entities":[],"facts":[]}\n````'
    assert _parse_json_object(four_ticks) == {"entities": [], "facts": []}

    xml_wrapped = 'Prefix\n<output>\n{"entities":[],"facts":[]}\n</output>'
    assert _parse_json_object(xml_wrapped) == {"entities": [], "facts": []}

    fenced_backticks_inside_quote = (
        '```json\n{"entities":[{"exact_quote":"a ``` b"}],"facts":[]}\n```'
    )
    assert _parse_json_object(fenced_backticks_inside_quote) == {
        "entities": [{"exact_quote": "a ``` b"}],
        "facts": [],
    }

    jsonc_comments = (
        "// leading comment\n"
        "{\n"
        '  /* inline comment */ "entities": [\n'
        '    {"exact_quote": "https://example.com /* literal */"}\n'
        "  ], // trailing line comment\n"
        '  "facts": [],\n'
        "} // end comment"
    )
    assert _parse_json_object(jsonc_comments) == {
        "entities": [{"exact_quote": "https://example.com /* literal */"}],
        "facts": [],
    }

    array_wrapped = '[{"entities":[{"a":1}],"facts":[]}]'
    assert _parse_json_object(array_wrapped) == {"entities": [{"a": 1}], "facts": []}

    distractor_and_schema = (
        '{"meta":"ignore"} {"entities":[{"a":1}],"facts":[]}'
    )
    assert _parse_json_object(distractor_and_schema) == {
        "entities": [{"a": 1}],
        "facts": [],
    }

    identical_duplicate = (
        '{"entities":[],"facts":[]}\n{"entities":[],"facts":[]}'
    )
    assert _parse_json_object(identical_duplicate) == {"entities": [], "facts": []}

    ndjson_objects = (
        '{"entities":[{"a":1}],"facts":[{"f":1}]}\n'
        '{"entities":[{"a":2}],"facts":[{"f":2}]}'
    )
    assert _parse_json_object(ndjson_objects) == {
        "entities": [{"a": 1}, {"a": 2}],
        "facts": [{"f": 1}, {"f": 2}],
    }
    concatenated_objects = '{"entities":[{"a":1}],"facts":[]}{"entities":[],"facts":[{"f":2}]}'
    assert _parse_json_object(concatenated_objects) == {
        "entities": [{"a": 1}],
        "facts": [{"f": 2}],
    }


def test_parse_json_object_rejects_incomplete_ambiguous_and_emits_safe_diag() -> None:
    empty_cases = ("", "   \n\t ")
    for empty_raw in empty_cases:
        with pytest.raises(PiRpcError) as exc:
            _parse_json_object(empty_raw)
        assert exc.value.detail_kind == "pi_rpc_json_empty"
        assert exc.value.json_diag == {
            "length_bucket": "0",
            "leading_char_class": "none",
            "trailing_char_class": "none",
            "balanced_brace_count": 0,
            "parsed_object_count": 0,
            "schema_object_count": 0,
            "unclosed_brace_depth": 0,
            "brace_balanced": True,
            "stages": {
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
            },
        }

    truncated_cases = (
        '{"entities":[{"a":1,"b":"unclosed',
        'Note: foo}\n{"entities":[{"a":',
        '{"entities":[],"facts":[]}\n{"entities":[{"a":',
        '{"wrapper":{"entities":[],"facts":[]}',
        '```json\n{"entities":[{"a":1}',
        '{"entities":[],"facts":[], /* unclosed',
        '{"entities":[],"facts":[]},',
    )
    for raw in truncated_cases:
        with pytest.raises(PiRpcError) as exc:
            _parse_json_object(raw)
        assert exc.value.reason_code == SafeReasonCode.PI_RPC_INVALID_JSON.value
        assert exc.value.detail_kind == "pi_rpc_json_truncated"
        diag = exc.value.json_diag
        assert isinstance(diag, dict)
        assert diag["stages"]["looks_truncated"] is True
        assert all(isinstance(v, bool) for v in diag["stages"].values())

    ambiguous_distinct = (
        'Draft SECRET_ALPHA: {"entities":[],"facts":[]} '
        'Revised: {"entities":[{"k":"SECRET_BETA"}],"facts":[]}'
    )
    with pytest.raises(PiRpcError) as amb_exc:
        _parse_json_object(ambiguous_distinct)
    assert amb_exc.value.detail_kind == "pi_rpc_json_malformed"
    amb_diag = amb_exc.value.json_diag
    assert amb_diag is not None
    assert amb_diag["length_bucket"] == "65_256"
    assert amb_diag["leading_char_class"] == "x"
    assert amb_diag["trailing_char_class"] == "}"
    assert amb_diag["balanced_brace_count"] == 2
    assert amb_diag["parsed_object_count"] == 2
    assert amb_diag["schema_object_count"] == 2
    assert amb_diag["brace_balanced"] is True
    assert amb_diag["stages"]["top_level_balanced"] is True
    assert amb_diag["stages"]["looks_truncated"] is False
    assert "SECRET_ALPHA" not in repr(amb_diag)
    assert "SECRET_BETA" not in repr(amb_diag)

    for mal_raw in ("[]", 'User\'s 5" display SECRET_INCH', '<think>{"entities":[],"facts":[]}</think>'):
        with pytest.raises(PiRpcError) as mal_exc:
            _parse_json_object(mal_raw)
        assert mal_exc.value.detail_kind == "pi_rpc_json_malformed"
        assert mal_exc.value.json_diag is not None
        assert "SECRET_INCH" not in repr(mal_exc.value.json_diag)


def test_extract_window_deep_split_depth_6_and_zero_invalid_json_budget_recovers() -> None:
    records = tuple(_record(index, f"token_{index} dense turn text") for index in range(64))
    window = _window(*records)
    window.context_prev_turn = "HEAD" + ("x" * 5000) + "TAIL"  # type: ignore[attr-defined]

    class _DeepSplitClient:
        def __init__(self) -> None:
            self.messages: list[str] = []
            self.retried_leaves: set[int] = set()

        def prompt(self, message: str) -> str:
            self.messages.append(message)
            payload = _extract_prompt_payload(message)
            target = payload["target_records"]
            ordinal = int(target[0]["source_ordinal"])
            if len(target) > 1 or ordinal not in self.retried_leaves:
                if len(target) == 1:
                    self.retried_leaves.add(ordinal)
                raise PiRpcError(
                    "pi rpc assistant response truncated",
                    reason_code=SafeReasonCode.PI_RPC_TRUNCATED.value,
                    detail_kind="pi_rpc_stop_reason_length",
                )
            quote = f"token_{ordinal}"
            return json.dumps(
                {
                    "entities": [],
                    "facts": [
                        {
                            "fact_id": f"deep-fact-{ordinal}",
                            "slot_key": f"deep-slot-{ordinal}",
                            "subject_key": "deep-subject",
                            "predicate": "contains",
                            "object_value": quote,
                            "object_entity_key": None,
                            "fact_text": f"contains {quote}",
                            "slot_cardinality": "single",
                            "state_change": "asserted",
                            "prior_value_hint": None,
                            "evidence": [{"source_ordinal": ordinal, "exact_quote": quote}],
                        }
                    ],
                },
                ensure_ascii=True,
            )

    shallow_client = _DeepSplitClient()
    with pytest.raises(PiRpcError):
        extract_window(
            window,  # type: ignore[arg-type]
            client=shallow_client,
            extractor_version="extractor-v1",
            prompt_version="prompt-v1",
            operation_kind="initial",
            max_split_depth=4,
            max_invalid_json_retries=0,
            retry_backoff_seconds=0.0,
        )

    client = _DeepSplitClient()
    result = extract_window(
        window,  # type: ignore[arg-type]
        client=client,
        extractor_version="extractor-v1",
        prompt_version="prompt-v1",
        operation_kind="initial",
        max_split_depth=6,
        max_invalid_json_retries=0,
        retry_backoff_seconds=0.0,
    )
    assert len(result.facts) == 64
    assert len(client.messages) == 192
    leaf_payloads = [
        _extract_prompt_payload(message)
        for message in client.messages
        if len(_extract_prompt_payload(message)["target_records"]) == 1
    ]
    assert len(leaf_payloads) == 128
    assert all(
        len(str(payload["context_reference_not_evidence"]["prev_turn"])) == 4096
        for payload in leaf_payloads
    )
    assert all(
        str(payload["context_reference_not_evidence"]["prev_turn"]).endswith("TAIL")
        for payload in leaf_payloads
    )
    leaf_messages = [
        message
        for message in client.messages
        if len(_extract_prompt_payload(message)["target_records"]) == 1
    ]
    assert all("output token limit again" in message for message in leaf_messages)


def test_extract_window_default_split_depth_recovers_beyond_depth_6() -> None:
    # 65 equal-weight records need depth 7 to isolate leaves.  Production
    # length failures were depth-bound at the old default
    # (expected_count == actual_count == 6); the default now reaches the
    # depth cap while an explicitly configured limit still binds.
    records = tuple(_record(index, f"token_{index} dense turn text") for index in range(65))
    window = _window(*records)

    class _LeafOnlyClient:
        def prompt(self, message: str) -> str:
            payload = _extract_prompt_payload(message)
            target = payload["target_records"]
            if len(target) > 1:
                raise PiRpcError(
                    "pi rpc assistant response truncated",
                    reason_code=SafeReasonCode.PI_RPC_TRUNCATED.value,
                    detail_kind="pi_rpc_stop_reason_length",
                )
            ordinal = int(target[0]["source_ordinal"])
            quote = f"token_{ordinal}"
            return json.dumps(
                {
                    "entities": [],
                    "facts": [
                        {
                            "fact_id": f"default-depth-fact-{ordinal}",
                            "slot_key": f"default-depth-slot-{ordinal}",
                            "subject_key": "deep-subject",
                            "predicate": "contains",
                            "object_value": quote,
                            "object_entity_key": None,
                            "fact_text": f"contains {quote}",
                            "slot_cardinality": "single",
                            "state_change": "asserted",
                            "prior_value_hint": None,
                            "evidence": [{"source_ordinal": ordinal, "exact_quote": quote}],
                        }
                    ],
                },
                ensure_ascii=True,
            )

    result = extract_window(
        window,  # type: ignore[arg-type]
        client=_LeafOnlyClient(),
        extractor_version="extractor-v1",
        prompt_version="prompt-v1",
        operation_kind="initial",
        retry_backoff_seconds=0.0,
    )
    assert len(result.facts) == 65

    with pytest.raises(PiRpcError):
        extract_window(
            window,  # type: ignore[arg-type]
            client=_LeafOnlyClient(),
            extractor_version="extractor-v1",
            prompt_version="prompt-v1",
            operation_kind="initial",
            max_split_depth=6,
            retry_backoff_seconds=0.0,
        )


def test_extract_window_single_record_splits_256_to_511_bytes_and_fails_closed_below_floor() -> None:
    left = "a" * 20 + "LTOKEN" + "a" * 154
    right = "b" * 170 + "RTOKEN" + "b" * 4
    full_text = left + right
    assert len(full_text.encode("utf-8")) == 360
    window = _window(_record(4, full_text))

    class _DenseSingleClient:
        def __init__(self) -> None:
            self.slices: list[str] = []

        def prompt(self, message: str) -> str:
            payload = _extract_prompt_payload(message)
            text = str(payload["target_records"][0]["redacted_text"])
            self.slices.append(text)
            if "LTOKEN" in text and "RTOKEN" in text:
                raise PiRpcError(
                    "pi rpc assistant response truncated",
                    reason_code=SafeReasonCode.PI_RPC_TRUNCATED.value,
                    detail_kind="pi_rpc_stop_reason_length",
                )
            token = "LTOKEN" if "LTOKEN" in text else "RTOKEN"
            return json.dumps(
                {
                    "entities": [],
                    "facts": [
                        {
                            "fact_id": f"dense-{token}",
                            "slot_key": f"dense-{token}",
                            "subject_key": "dense-subject",
                            "predicate": "contains",
                            "object_value": token,
                            "object_entity_key": None,
                            "fact_text": f"contains {token}",
                            "slot_cardinality": "single",
                            "state_change": "asserted",
                            "prior_value_hint": None,
                            "evidence": [{"source_ordinal": 4, "exact_quote": token}],
                        }
                    ],
                },
                ensure_ascii=True,
            )

    client = _DenseSingleClient()
    result = extract_window(
        window,  # type: ignore[arg-type]
        client=client,
        extractor_version="extractor-v1",
        prompt_version="prompt-v1",
        operation_kind="initial",
        retry_backoff_seconds=0.0,
    )
    assert len(client.slices) == 4
    assert len(result.facts) == 2
    full_bytes = full_text.encode("utf-8")
    for fact, token in zip(result.facts, ("LTOKEN", "RTOKEN")):
        ref = fact.evidence[0]
        assert full_bytes[ref.redacted_utf8_start : ref.redacted_utf8_end] == token.encode("utf-8")

    small_text = "dense" * 40
    assert len(small_text.encode("utf-8")) < 256

    class _AlwaysTruncatedSmallClient:
        def __init__(self) -> None:
            self.calls = 0

        def prompt(self, _message: str) -> str:
            self.calls += 1
            raise PiRpcError(
                "pi rpc assistant response truncated",
                reason_code=SafeReasonCode.PI_RPC_TRUNCATED.value,
                detail_kind="pi_rpc_stop_reason_length",
            )

    small_client = _AlwaysTruncatedSmallClient()
    with pytest.raises(PiRpcError) as exc:
        extract_window(
            _window(_record(4, small_text)),  # type: ignore[arg-type]
            client=small_client,
            extractor_version="extractor-v1",
            prompt_version="prompt-v1",
            operation_kind="initial",
            retry_backoff_seconds=0.0,
        )
    assert exc.value.reason_code == SafeReasonCode.PI_RPC_TRUNCATED.value
    assert exc.value.detail_kind == "pi_rpc_stop_reason_length"
    assert exc.value.expected_count == 8
    assert exc.value.actual_count == 0
    assert small_client.calls == 3


def test_extract_window_normalizes_lossless_schema_and_evidence_quirks_and_emits_detail_kinds() -> None:
    window = _window(_record(4, "alpha beta"))
    quirky_payload = {
        "entities": [
            {
                "canonical_key": "entity-normalized",
                "name": "Normalized Entity",
                "entity_type": "concept",
                "summary": None,
                "evidence": {"source_ordinal": " 4 ", "quote": "alpha"},
            }
        ],
        "facts": [
            {
                "slot_key": "normalized-slot",
                "subject_key": "entity-normalized",
                "predicate": "observed",
                "object_value": 42,
                "fact_text": "normalized fact",
                "evidence": [{"source_ordinal": "4", "exact_quote": ""}],
            }
        ],
    }
    result = extract_window(
        window,  # type: ignore[arg-type]
        client=_FakeClient(quirky_payload),
        extractor_version="extractor-v1",
        prompt_version="prompt-v1",
        operation_kind="initial",
        retry_backoff_seconds=0.0,
    )
    assert result.entities[0].summary == ""
    assert result.facts[0].object_value == "42"
    assert result.facts[0].state_change == "asserted"
    assert result.facts[0].slot_cardinality == "single"
    assert result.facts[0].evidence[0].redacted_utf8_start == 0
    assert result.facts[0].evidence[0].redacted_utf8_end == len(b"alpha beta")
    assert "fact_id" not in quirky_payload["facts"][0]
    assert quirky_payload["facts"][0]["evidence"][0]["source_ordinal"] == "4"
    assert quirky_payload["facts"][0]["evidence"][0]["exact_quote"] == ""

    schema_cases = (
        ({"entities": [], "facts": "invalid"}, "pi_rpc_schema_type_mismatch"),
        ({**_payload(), "observed_at": "not-allowed"}, "pi_rpc_schema_unexpected_field"),
        (
            {
                "entities": [
                    {
                        key: value
                        for key, value in _payload()["entities"][0].items()
                        if key != "canonical_key"
                    }
                ],
                "facts": [],
            },
            "pi_rpc_schema_missing_field",
        ),
        (
            {
                "entities": [{**_payload()["entities"][0], "name": ""}],
                "facts": [],
            },
            "pi_rpc_schema_length_invalid",
        ),
    )
    for bad_payload, expected_kind in schema_cases:
        client = _ScriptedPromptClient([json.dumps(bad_payload, ensure_ascii=True)])
        with pytest.raises(PiRpcError) as exc:
            extract_window(
                window,  # type: ignore[arg-type]
                client=client,
                extractor_version="extractor-v1",
                prompt_version="prompt-v1",
                operation_kind="initial",
                retry_backoff_seconds=0.0,
            )
        assert exc.value.reason_code == SafeReasonCode.PI_RPC_INVALID_OUTPUT.value
        assert exc.value.detail_kind == expected_kind
        assert len(client.messages) == 1

    evidence_cases = (
        (_payload(quote="alpha", ordinal=99), "pi_rpc_evidence_ordinal_invalid"),
        (
            {
                "entities": [{**_payload()["entities"][0], "evidence": []}],
                "facts": [],
            },
            "pi_rpc_evidence_missing",
        ),
    )
    for bad_payload, expected_kind in evidence_cases:
        client = _ScriptedPromptClient([json.dumps(bad_payload, ensure_ascii=True)])
        with pytest.raises(PiRpcError) as exc:
            extract_window(
                window,  # type: ignore[arg-type]
                client=client,
                extractor_version="extractor-v1",
                prompt_version="prompt-v1",
                operation_kind="initial",
                retry_backoff_seconds=0.0,
            )
        assert exc.value.reason_code == SafeReasonCode.PI_RPC_EVIDENCE_INVALID.value
        assert exc.value.detail_kind == expected_kind
        assert len(client.messages) == 1


def test_extract_window_public_safety_reprompt_recovers_and_fails_closed_when_persistent() -> None:
    window = _window(_record(4, "alpha beta"))
    unsafe_payload = _payload()
    unsafe_payload["facts"][0]["fact_text"] = "path /Users/dev/project appears here"
    safe_payload = _payload()
    client = _ScriptedPromptClient(
        [
            json.dumps(unsafe_payload, ensure_ascii=True),
            json.dumps(safe_payload, ensure_ascii=True),
        ]
    )
    result = extract_window(
        window,  # type: ignore[arg-type]
        client=client,
        extractor_version="extractor-v1",
        prompt_version="prompt-v1",
        operation_kind="initial",
        retry_backoff_seconds=0.0,
    )
    assert result.facts
    assert len(client.messages) == 2
    assert "failed the public safety gate" not in client.messages[0]
    assert "failed the public safety gate" in client.messages[1]
    assert "paraphrase abstractly" in client.messages[1]

    persistent_payload = _payload()
    persistent_payload["facts"][0]["fact_text"] = "credential API_KEY: s3cr3t"
    persistent_client = _ScriptedPromptClient(
        [
            json.dumps(persistent_payload, ensure_ascii=True),
            json.dumps(persistent_payload, ensure_ascii=True),
        ]
    )
    with pytest.raises(PiRpcError) as exc:
        extract_window(
            window,  # type: ignore[arg-type]
            client=persistent_client,
            extractor_version="extractor-v1",
            prompt_version="prompt-v1",
            operation_kind="initial",
            retry_backoff_seconds=0.0,
        )
    assert str(exc.value) == "pi rpc output failed public safety gate"
    assert exc.value.reason_code == SafeReasonCode.PI_RPC_INVALID_OUTPUT.value
    assert exc.value.detail_kind == "pi_rpc_public_safety_rejected"
    assert "s3cr3t" not in str(exc.value)
    assert len(persistent_client.messages) == 2
