from __future__ import annotations

import json

import pytest

from agent_knowledge.ledger import Ledger
from agent_knowledge.session_memory import eval_notify_slack
from agent_knowledge.session_memory.llm_brain_service import LLMBrainMemoryService
from agent_knowledge.session_memory.memory_miner import build_memory_card_candidate_from_source_span


PROJECT = "neurons"
PROVIDER = "hermes"


def _candidate(**overrides):
    span = {
        "source_ref": {"source_id": "src_notify"},
        "span_ref": {"span_id": "span_notify"},
        "content_hash": "sha256:da6e2854d781fea7cad7f89a089efb629749900f416652551c7761a04e061490",
        "brain_id": f"/project/{PROJECT}",
        "card_type": "task",
        "scope": "project",
        "project": PROJECT,
        "provider": PROVIDER,
        "title": "notify fixture",
        "redacted_summary": "Notifier fixture summary.",
        "typed_payload": {
            "task_state": "active",
            "next_action": "send aggregate notifier digest",
            "blocker": None,
            "owner_hint": PROVIDER,
            "status": "active",
        },
        "confidence": 0.91,
        "confidence_basis": "operator-approved notify fixture",
    }
    span.update(overrides)
    return build_memory_card_candidate_from_source_span(span, refresh_watermark="notify")


def _insert_eval_run(ledger: Ledger, *, status: str = "pass", run_id: str = "eval_run_notify"):
    return ledger.insert_eval_run(
        {
            "run_id": run_id,
            "status": status,
            "project": PROJECT,
            "provider": PROVIDER,
            "k": 5,
            "query_count": 12,
            "metrics": {
                "query_count": 12,
                "passed_count": 12 if status == "pass" else 11,
                "failed_count": 0 if status == "pass" else 1,
                "avg_recall": 1.0 if status == "pass" else 0.92,
                "avg_precision": 1.0 if status == "pass" else 0.91,
                "expected_count": 13,
                "matched_count": 13 if status == "pass" else 12,
                "retrieved_count": 13,
                "per_query": [{"query_id": "raw-must-not-leak"}],
            },
            "failures": ["raw-must-not-leak"] if status != "pass" else [],
            "network_used": True,
            "mutation_performed": True,
        }
    )


def test_build_slack_digest_uses_aggregate_counts_and_no_raw_fields(tmp_path):
    ledger = Ledger(tmp_path / "ledger.sqlite")
    _insert_eval_run(ledger)
    ledger.upsert_eval_query(
        {
            "query_id": "eval_notify",
            "query_hash": "sha256:1d4eea7e224df47ea23fcfdfaac1adebca024ebe4b6f62601f309db4c0e175a3",
            "query_terms": ["notify"],
            "project": PROJECT,
            "provider": PROVIDER,
            "expected_memory_ids": [],
            "k": 5,
            "min_recall": 1.0,
            "min_precision": 1.0,
            "enabled": True,
        }
    )
    LLMBrainMemoryService(ledger).accept_human_approved_candidate(
        _candidate(), approved_by="ddalkak", decision_id="notify-decision"
    )

    snapshot = eval_notify_slack.collect_notification_snapshot(
        ledger=ledger,
        project=PROJECT,
        provider=PROVIDER,
    )
    payload = eval_notify_slack.build_slack_payload(snapshot, channel='C0TEST')
    text = json.dumps(payload, ensure_ascii=False, sort_keys=True)

    assert snapshot["latest_eval"]["status"] == "pass"
    assert snapshot["enabled_eval_queries"] == 1
    assert snapshot["review_queue_count"] == 0
    assert snapshot["attention_required"] is False
    assert payload["channel"] == "C0TEST"
    assert "✅ LBrain eval 점검 — 정상" in payload["text"]
    assert "검색 품질: 통과" in payload["text"]
    assert "평가셋: 12개 중 12개 통과" in payload["text"]
    assert "정확도: recall 1.00 / precision 1.00" in payload["text"]
    assert "사람 검토 대기: 없음" in payload["text"]
    assert "지금 할 일: 없음" in payload["text"]
    assert "raw-must-not-leak" not in text
    assert "memory_id" not in text
    assert "summary" not in text.lower()
    assert "dev_only_harness" not in text
    assert "product_readiness_gate" not in text
    assert "runtime_verified" not in text
    assert "verificationLevel" not in text


def test_notifier_main_send_posts_slack_and_prints_safe_status(tmp_path, capsys, monkeypatch):
    ledger_path = tmp_path / "ledger.sqlite"
    ledger = Ledger(ledger_path)
    _insert_eval_run(ledger, status="fail")
    sent = []

    def fake_post(token: str, payload: dict, timeout_seconds: int) -> dict:
        sent.append((token, payload, timeout_seconds))
        return {"status": "sent", "http_status": 204}

    monkeypatch.setenv("SLACK_BOT_TOKEN", "test-bot-token")
    monkeypatch.setenv("SLACK_CHANNEL_ID", "C0TEST")
    monkeypatch.setattr(eval_notify_slack, "post_slack_message", fake_post)

    rc = eval_notify_slack.main(
        [
            "--ledger",
            str(ledger_path),
            "--project",
            PROJECT,
            "--provider",
            PROVIDER,
            "--send",
        ]
    )

    stdout = json.loads(capsys.readouterr().out)
    assert rc == 0
    assert stdout == {
        "attention_required": True,
        "slack_status": "sent",
        "enabled_eval_queries": 0,
        "latest_eval_status": "fail",
        "message_sent": True,
        "review_queue_count": 0,
        "schema_version": "llm_brain_eval_slack_notifier.v1",
    }
    assert sent and sent[0][0] == "test-bot-token"
    assert "🚨 LBrain eval 점검 — 확인 필요" in sent[0][1]["text"]
    assert "검색 품질: 실패" in sent[0][1]["text"]
    assert "평가셋: 12개 중 11개 통과, 1개 실패" in sent[0][1]["text"]
    assert "의미: 자동 검색 평가가 기대 Memory를 일부 못 찾았거나 불필요한 결과를 섞었습니다." in sent[0][1]["text"]
    assert "다음 행동: eval 실패 원인을 확인하세요" in sent[0][1]["text"]
    assert "raw-must-not-leak" not in json.dumps(sent[0][1], sort_keys=True)
    assert "dev_only_harness" not in sent[0][1]["text"]
    assert "product_readiness_gate" not in sent[0][1]["text"]
    assert "runtime_verified" not in sent[0][1]["text"]


def test_notifier_main_send_without_token_fails_closed(tmp_path, capsys, monkeypatch):
    ledger_path = tmp_path / "ledger.sqlite"
    ledger = Ledger(ledger_path)
    _insert_eval_run(ledger)
    monkeypatch.delenv("SLACK_BOT_TOKEN", raising=False)
    monkeypatch.delenv("SLACK_CHANNEL_ID", raising=False)

    rc = eval_notify_slack.main(
        [
            "--ledger",
            str(ledger_path),
            "--project",
            PROJECT,
            "--provider",
            PROVIDER,
            "--send",
        ]
    )

    stdout = json.loads(capsys.readouterr().out)
    assert rc == 2
    assert stdout["status"] == "blocked_missing_token_or_channel"
    assert stdout["message_sent"] is False
    assert "xoxb" not in json.dumps(stdout).lower()


def test_post_slack_message_contract(monkeypatch):
    import urllib.error
    import io

    calls = []

    class FakeResponse:
        def __init__(self, status, body, headers=None):
            self.status = status
            self._body = body
            self.headers = headers or {}

        def read(self):
            return self._body.encode()

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    # success path: ok:true -> sent with ts
    def fake_urlopen_ok(request, timeout=0):
        calls.append(request)
        return FakeResponse(200, json.dumps({"ok": True, "ts": "1700000000.000100"}))

    monkeypatch.setattr(eval_notify_slack.urllib.request, "urlopen", fake_urlopen_ok)
    result = eval_notify_slack.post_slack_message("test-token", {"channel": "C1", "text": "hi"})
    assert result["status"] == "sent"
    assert result["ts"] == "1700000000.000100"
    assert calls[0].headers["Authorization"] == "Bearer test-token" or calls[0].get_header("Authorization") == "Bearer test-token"

    # ok:false -> error, never raises
    def fake_urlopen_notok(request, timeout=0):
        return FakeResponse(200, json.dumps({"ok": False, "error": "channel_not_found"}))

    monkeypatch.setattr(eval_notify_slack.urllib.request, "urlopen", fake_urlopen_notok)
    result = eval_notify_slack.post_slack_message("test-token", {"channel": "C1", "text": "hi"})
    assert result["status"] == "error"
    assert "xoxb" not in json.dumps(result)

    # 429 once then success
    attempts = []

    def fake_urlopen_429(request, timeout=0):
        attempts.append(1)
        if len(attempts) == 1:
            raise urllib.error.HTTPError("url", 429, "rate", {"Retry-After": "0"}, io.BytesIO(b"limited"))
        return FakeResponse(200, json.dumps({"ok": True, "ts": "1.1"}))

    monkeypatch.setattr(eval_notify_slack.urllib.request, "urlopen", fake_urlopen_429)
    monkeypatch.setattr(eval_notify_slack, "DEFAULT_TIMEOUT_SECONDS", 5)
    import time
    monkeypatch.setattr(time, "sleep", lambda s: None)
    result = eval_notify_slack.post_slack_message("test-token", {"channel": "C1", "text": "hi"})
    assert result["status"] == "sent"
    assert len(attempts) == 2


@pytest.mark.parametrize("failure_mode", ("http_error", "status_response"))
def test_post_slack_message_waits_full_retry_after_before_retry(monkeypatch, failure_mode):
    import urllib.error
    import io
    import time

    attempts = []
    sleeps = []

    class FakeResponse:
        def __init__(self, status, body, headers=None):
            self.status = status
            self._body = body
            self.headers = headers or {}

        def read(self):
            return self._body.encode()

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    def fake_urlopen(request, timeout=0):
        attempts.append(1)
        if len(attempts) == 1:
            if failure_mode == "http_error":
                raise urllib.error.HTTPError("url", 429, "rate", {"Retry-After": "30"}, io.BytesIO(b"limited"))
            return FakeResponse(429, "limited", {"Retry-After": "30"})
        return FakeResponse(200, json.dumps({"ok": True, "ts": "1.1"}))

    monkeypatch.setattr(eval_notify_slack.urllib.request, "urlopen", fake_urlopen)
    monkeypatch.setattr(time, "sleep", lambda seconds: sleeps.append(seconds))

    result = eval_notify_slack.post_slack_message("test-token", {"channel": "C1", "text": "hi"})

    assert result["status"] == "sent"
    assert len(attempts) == 2
    assert sleeps == [30.0]
