"""Deterministic regressions for window-bounded Pi RPC extraction."""

from __future__ import annotations

import hashlib
import io
import inspect
import json
import queue
from dataclasses import asdict
from unittest.mock import patch
from types import SimpleNamespace

import pytest
from agent_knowledge.public_safe_util import OPAQUE_ID_RE, SafeReasonCode
from agent_knowledge.postgres_store.pi_checkpoint_store import _pi_safe_output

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


def test_normalize_state_change_keeps_nonempty_strings_only() -> None:
    assert normalize_state_change("added") == "added"
    assert normalize_state_change(" ") == " "
    assert normalize_state_change("") == "asserted"
    assert normalize_state_change(None) == "asserted"
    assert normalize_state_change(0) == "asserted"


def test_extract_window_rejects_context_or_other_window_evidence() -> None:
    with pytest.raises(PiRpcError, match="outside the window"):
        _run(_payload(quote="Outside", ordinal=99))


def test_invalid_output_diagnostics_do_not_retain_model_text() -> None:
    class Client:
        last_finish_reason = "length"

        def prompt(self, message: str) -> str:
            return "private synthetic output"

    with pytest.raises(PiRpcError) as caught:
        extract_window(_window(_record(4, "alpha beta")), client=Client(),
                       extractor_version="v1", prompt_version="v1", operation_kind="initial")
    diagnostics = caught.value.output_diagnostics
    assert diagnostics["output_bytes"] == len(b"private synthetic output")
    assert diagnostics["output_sha256"] == hashlib.sha256(b"private synthetic output").hexdigest()
    assert diagnostics["finish_reason"] == "length"
    assert diagnostics["elapsed_ms"] >= 0
    assert "private synthetic output" not in repr(diagnostics)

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
    window = _window(_record(4, "alpha beta"), span_start=60, span_end=63)
    result, _ = _run(window=window)
    ref = result.entities[0].evidence[0]
    assert (ref.redacted_utf8_start, ref.redacted_utf8_end) == (60, 65)


def test_extract_window_fails_public_safe_gate_without_leaking_text() -> None:
    with pytest.raises(PiRpcError) as exc:
        _run(_payload(summary="token API_KEY: s3cr3t"))
    assert str(exc.value) == "pi rpc output failed public safety gate"
    assert exc.value.reason_code == SafeReasonCode.PI_PUBLIC_SAFE_REJECTED.value
    assert exc.value.safe_rule == "secret_assignment"
    assert exc.value.safe_field == "entities[].summary"
    assert "s3cr3t" not in str(exc.value)


@pytest.mark.parametrize(
    ("unsafe", "rule"),
    [
        ("raw transcript", "raw_transcript_phrase"),
        ("Bearer example", "bearer_prefix"),
        (r"C:\\example", "windows_drive_path"),
        (r"\\\\server\\example", "unc_path"),
        ("/Users/example", "private_path"),
        ("API_KEY=example", "secret_assignment"),
    ],
)
def test_public_safe_rejection_reports_only_allowlisted_rule(unsafe: str, rule: str) -> None:
    with pytest.raises(PiRpcError) as exc:
        _run(_payload(summary=unsafe))
    assert exc.value.safe_rule == rule
    assert unsafe not in str(exc.value)


def test_prompt_describes_public_safe_output_and_keeps_exact_quote_verbatim() -> None:
    source = "The raw transcript is unavailable"
    window = _window(_record(4, source))
    payload = _payload(quote=source, summary="Source conversation is unavailable")
    result, client = _run(payload, window)
    prompt = client.messages[0]
    assert "Except for exact_quote, all output strings are public" in prompt
    assert "Keep exact_quote verbatim" in prompt
    assert result.entities[0].evidence[0].quote_sha256 == "sha256:" + hashlib.sha256(
        source.encode()
    ).hexdigest()
    assert len(client.messages) == 1


def test_unsafe_generated_fact_still_fails_closed() -> None:
    payload = _payload()
    payload["facts"][0]["fact_text"] = "The raw transcript is unavailable"
    with pytest.raises(PiRpcError, match="pi rpc output failed public safety gate") as exc:
        _run(payload)
    assert exc.value.safe_field == "facts[].fact_text"


def test_exact_quote_is_only_used_to_derive_durable_evidence() -> None:
    quote = "SYNTHETIC_EVIDENCE_ONLY_8675309 raw transcript"
    window = _window(_record(4, quote))
    result, _ = _run(_payload(quote=quote), window)
    serialized_result = json.dumps(asdict(result))
    durable = json.dumps(_pi_safe_output(window, result))
    for serialized in (serialized_result, durable):
        assert quote not in serialized
        assert "SYNTHETIC_EVIDENCE_ONLY_8675309" not in serialized
        assert "exact_quote" not in serialized
    assert result.facts[0].evidence[0].quote_sha256 == (
        "sha256:" + hashlib.sha256(quote.encode()).hexdigest()
    )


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


@pytest.mark.parametrize("reason, expected", [("length", "length"), ("private output", None)])
def test_rpc_client_only_retains_known_finish_reasons(reason: str, expected: str | None) -> None:
    records = _records()
    records[2]["message"]["stopReason"] = reason
    fake = _FakeProc(records)
    client = PiRpcClient()
    with patch("agent_knowledge.llm_brain_core.pi_compact.extractor.subprocess.Popen", return_value=fake):
        client.prompt("synthetic prompt")
    assert client.last_finish_reason == expected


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
    with pytest.raises(PiRpcError, match="no final assistant result") as exc:
        _prompt_with(_FakeProc(records))
    assert exc.value.reason_code == SafeReasonCode.PI_RPC_NO_FINAL_RESPONSE.value


def test_rpc_client_rejects_message_update_as_final_output() -> None:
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
    with pytest.raises(PiRpcError, match="no final assistant result") as exc:
        _prompt_with(_FakeProc(records))
    assert set(exc.value.output_diagnostics) == {"elapsed_ms"}


def test_rpc_client_preserves_only_final_metadata_when_settle_aborts() -> None:
    records = _records(aborted=True)
    records[2]["message"]["stopReason"] = "length"
    with pytest.raises(PiRpcError) as exc:
        _prompt_with(_FakeProc(records))
    info = exc.value.output_diagnostics
    assert info["output_bytes"] == len(b'{"sessions":[]}')
    assert info["output_sha256"] == hashlib.sha256(b'{"sessions":[]}').hexdigest()
    assert info["finish_reason"] == "length"
    assert "sessions" not in repr(info)


def test_rpc_client_timeout_reports_elapsed_without_partial_text() -> None:
    class EmptyQueue:
        def put(self, value: object) -> None:
            pass

        def get(self, timeout: float) -> object:
            raise queue.Empty

    with patch("agent_knowledge.llm_brain_core.pi_compact.extractor.queue.SimpleQueue", return_value=EmptyQueue()):
        with pytest.raises(PiRpcError, match="timed out") as exc:
            _prompt_with(_FakeProc(_records()))
    assert set(exc.value.output_diagnostics) == {"elapsed_ms"}


def test_rpc_client_measures_utf8_final_and_discards_prior_final() -> None:
    records = _records()
    records[2]["message"]["content"] = [{"type": "text", "text": "한글"}]
    records[2]["message"]["stopReason"] = "stop"
    client = PiRpcClient()
    with patch("agent_knowledge.llm_brain_core.pi_compact.extractor.subprocess.Popen", return_value=_FakeProc(records)):
        assert client.prompt("synthetic") == "한글"
    assert client.last_output_diagnostics["output_bytes"] == len("한글".encode("utf-8"))
    assert client.last_output_diagnostics["output_sha256"] == hashlib.sha256("한글".encode("utf-8")).hexdigest()
    assert client.last_output_diagnostics["finish_reason"] == "stop"

    records.insert(-1, {"type": "message_end", "message": {"role": "assistant", "content": []}})
    client = PiRpcClient()
    with patch("agent_knowledge.llm_brain_core.pi_compact.extractor.subprocess.Popen", return_value=_FakeProc(records)):
        with pytest.raises(PiRpcError, match="no final assistant result") as exc:
            client.prompt("synthetic")
    assert set(exc.value.output_diagnostics) == {"elapsed_ms"}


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
    assert PiRpcError("pi rpc produced a tool call").reason_code == SafeReasonCode.PI_RPC_PROTOCOL.value
    assert PiRpcError("pi rpc environment name is not allowed").reason_code == (
        SafeReasonCode.PI_RPC_PRECONDITION_FAILED.value
    )
