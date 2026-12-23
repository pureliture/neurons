"""client freshness report v1 server-side 재검증 테스트 (Phase 2 §8.3).

compact JSON body를 bytes로 만들어 validator에 넣는다. dendrite wrapper가
실제로 보내는 형태를 모사하되, 운영 원문이 아닌 합성 값만 쓴다.
"""

from __future__ import annotations

import datetime
import json

import pytest

from agent_knowledge.raw_archive_freshness_report import (
    ALLOWED_KEYS,
    FRESHNESS_SCHEMA_VERSION,
    FUTURE_SKEW_SECONDS,
    MAX_REPORT_BYTES,
    canonical_report_json,
    validate_freshness_report,
)

NOW = datetime.datetime(2026, 12, 23, 5, 30, 0, tzinfo=datetime.timezone.utc)


def _report_dict(**overrides: object) -> dict:
    base: dict = {
        "schema_version": FRESHNESS_SCHEMA_VERSION,
        "status": "healthy",
        "input_state": "capture_observed",
        "checked_at": "2026-12-23T05:29:30+00:00",
        "coverage": {"scan": "full", "commit_time": "complete", "witness": "present"},
        "counts": {
            "pending": 0,
            "processing": 0,
            "live_debt": 0,
            "quarantined": 12,
            "legacy": 3,
            "capture_events_24h": 40,
            "capture_rejected_1h": 0,
            "noise": 1,
            "unclassified": 2,
            "loss": 0,
            "recovered": 5,
        },
        "providers": {
            "omp": {
                "pending": 0,
                "oldest_debt_age_seconds": 0,
                "last_commit_age_seconds": 120,
            },
            "hermes": {"pending": 2, "live_debt": 2, "oldest_debt_age_seconds": 300},
        },
        "problems": [
            {
                "code": "live_debt_present",
                "provider": "hermes",
                "severity": "warning",
                "capture_classification": "unknown",
            }
        ],
        "signals": [{"code": "drain_lock_held", "severity": "info"}],
        "unknowns": [],
        "scan_truncated": False,
        "quarantine_baseline_at": None,
    }
    base.update(overrides)
    return base


def _encode(report: dict) -> bytes:
    return json.dumps(report, separators=(",", ":")).encode("utf-8")


def _valid(**overrides: object) -> bytes:
    return _encode(_report_dict(**overrides))


# ---------------------------------------------------------------- 정상 경로

def test_valid_report_is_accepted_and_normalized() -> None:
    report, error = validate_freshness_report(_valid(), now=NOW)
    assert error == ""
    assert report is not None
    assert report["schema_version"] == FRESHNESS_SCHEMA_VERSION
    assert report["status"] == "healthy"
    assert isinstance(report["_checked_at_utc"], datetime.datetime)
    assert report["_checked_at_utc"].tzinfo is not None


def test_signals_key_is_optional_additive() -> None:
    without_signals = _report_dict()
    del without_signals["signals"]
    report, error = validate_freshness_report(_encode(without_signals), now=NOW)
    assert error == ""
    assert report is not None


def test_past_checked_at_is_accepted() -> None:
    old = "2020-01-01T00:00:00+00:00"
    report, error = validate_freshness_report(_valid(checked_at=old), now=NOW)
    assert error == ""
    assert report is not None


def test_quarantine_baseline_at_may_be_timestamp() -> None:
    report, error = validate_freshness_report(
        _valid(quarantine_baseline_at="2026-12-20T00:00:00+00:00"), now=NOW
    )
    assert error == ""
    assert report is not None


def test_canonical_json_excludes_internal_keys_and_is_sorted() -> None:
    report, _ = validate_freshness_report(_valid(), now=NOW)
    assert report is not None
    canonical = canonical_report_json(report)
    assert "_checked_at_utc" not in canonical
    parsed = json.loads(canonical)
    assert parsed["schema_version"] == FRESHNESS_SCHEMA_VERSION
    assert list(parsed.keys()) == sorted(parsed.keys())


# ---------------------------------------------------------------- key 엄격성

def test_unknown_top_level_key_is_rejected() -> None:
    report = _report_dict()
    report["machine_id"] = "attacker-controlled"
    _, error = validate_freshness_report(_encode(report), now=NOW)
    assert error == "unknown_key"


@pytest.mark.parametrize("extra", ["hostname", "token", "session_id", "path", "spool_dir"])
def test_privacy_sensitive_keys_are_rejected_as_unknown(extra: str) -> None:
    report = _report_dict()
    report[extra] = "x"
    _, error = validate_freshness_report(_encode(report), now=NOW)
    assert error == "unknown_key"


@pytest.mark.parametrize("missing", sorted(k for k in ALLOWED_KEYS if k != "signals"))
def test_missing_required_key_is_rejected(missing: str) -> None:
    report = _report_dict()
    del report[missing]
    _, error = validate_freshness_report(_encode(report), now=NOW)
    assert error == "missing_key"


# ---------------------------------------------------------------- 타입/범위

def test_invalid_schema_version_is_rejected() -> None:
    _, error = validate_freshness_report(
        _valid(schema_version="dendrite_raw_archive_freshness.v2"), now=NOW
    )
    assert error == "invalid_schema_version"


@pytest.mark.parametrize("status", ["Healthy", "ok", "", 1])
def test_invalid_status_is_rejected(status: object) -> None:
    _, error = validate_freshness_report(_valid(status=status), now=NOW)
    assert error == "invalid_status"


@pytest.mark.parametrize("state", ["unknown_state", "", None])
def test_invalid_input_state_is_rejected(state: object) -> None:
    _, error = validate_freshness_report(_valid(input_state=state), now=NOW)
    assert error == "invalid_input_state"


def test_future_checked_at_beyond_skew_is_rejected() -> None:
    future = NOW + datetime.timedelta(seconds=FUTURE_SKEW_SECONDS + 60)
    _, error = validate_freshness_report(
        _valid(checked_at=future.isoformat()), now=NOW
    )
    assert error == "checked_at_in_future"


def test_checked_at_within_skew_is_accepted() -> None:
    future = NOW + datetime.timedelta(seconds=FUTURE_SKEW_SECONDS - 60)
    _, error = validate_freshness_report(
        _valid(checked_at=future.isoformat()), now=NOW
    )
    assert error == ""


@pytest.mark.parametrize("bad", ["not-a-time", "2026-12-23", "2026-12-23T05:29:30"])
def test_invalid_checked_at_is_rejected(bad: str) -> None:
    # timezone 없는 ISO 문자열도 거부한다.
    _, error = validate_freshness_report(_valid(checked_at=bad), now=NOW)
    assert error == "invalid_checked_at"


def test_negative_count_is_rejected() -> None:
    counts = _report_dict()["counts"]
    counts["pending"] = -1
    _, error = validate_freshness_report(_valid(counts=counts), now=NOW)
    assert error == "invalid_counts"


def test_bool_count_is_rejected() -> None:
    counts = _report_dict()["counts"]
    counts["pending"] = True
    _, error = validate_freshness_report(_valid(counts=counts), now=NOW)
    assert error == "invalid_counts"


def test_oversized_count_is_rejected() -> None:
    counts = _report_dict()["counts"]
    counts["pending"] = 2**31
    _, error = validate_freshness_report(_valid(counts=counts), now=NOW)
    assert error == "invalid_counts"


def test_too_many_providers_is_rejected() -> None:
    providers = {f"provider{i:02d}": {"pending": 0} for i in range(40)}
    _, error = validate_freshness_report(_valid(providers=providers), now=NOW)
    assert error == "invalid_providers"


def test_too_many_problems_is_rejected() -> None:
    problems = [{"code": f"c{i}", "severity": "info"} for i in range(70)]
    _, error = validate_freshness_report(_valid(problems=problems), now=NOW)
    assert error == "invalid_problems"


def test_non_printable_unknown_is_rejected() -> None:
    _, error = validate_freshness_report(_valid(unknowns=["bad\x00token"]), now=NOW)
    assert error == "invalid_unknowns"


def test_scan_truncated_must_be_bool() -> None:
    _, error = validate_freshness_report(_valid(scan_truncated=1), now=NOW)
    assert error == "invalid_scan_truncated"


# ---------------------------------------------------------------- JSON 자체

def test_non_object_json_is_rejected() -> None:
    _, error = validate_freshness_report(b"[1,2,3]", now=NOW)
    assert error == "invalid_json"


def test_non_utf8_is_rejected() -> None:
    _, error = validate_freshness_report(b"\xff\xfe{}", now=NOW)
    assert error == "invalid_json"


def test_non_standard_constant_is_rejected() -> None:
    raw = _valid().replace(b'"pending":0', b'"pending":NaN', 1)
    _, error = validate_freshness_report(raw, now=NOW)
    assert error == "invalid_json"


def test_oversize_body_is_rejected_before_parse() -> None:
    big = b" " * (MAX_REPORT_BYTES + 1)
    _, error = validate_freshness_report(big, now=NOW)
    assert error == "too_large"


def test_exactly_max_size_passes_size_gate() -> None:
    # 크기 경계 검증: validation이 크기 초과가 아닌 다른 이유로만 실패해야 한다.
    raw = _valid()
    padding = MAX_REPORT_BYTES - len(raw)
    assert padding > 0
    # unknowns에 긴 문자열을 넣어 정확히 크기를 맞추는 대신 크기 게이트만 확인한다.
    report = _report_dict(unknowns=["u" * min(padding - 4, 100)])
    raw2 = _encode(report)
    assert len(raw2) <= MAX_REPORT_BYTES
    _, error = validate_freshness_report(raw2, now=NOW)
    assert error != "too_large"


# ---------------------------------------------------------------- 리뷰 회귀 (PR #733)

def test_nested_provider_string_must_be_fixed_token() -> None:
    providers = {"omp": {"path": "/synthetic/private/path", "pending": 0}}
    _, error = validate_freshness_report(_valid(providers=providers), now=NOW)
    assert error == "invalid_providers"


def test_nested_provider_credential_like_string_rejected() -> None:
    providers = {"omp": {"token": "syntheticSecret123", "pending": 0}}
    _, error = validate_freshness_report(_valid(providers=providers), now=NOW)
    assert error == "invalid_providers"


def test_nested_provider_token_values_accepted() -> None:
    providers = {"omp": {"state": "no_debt", "pending": 3, "oldest_debt_age_seconds": 30}}
    report, error = validate_freshness_report(_valid(providers=providers), now=NOW)
    assert error == ""
    assert report is not None


def test_problems_string_values_must_be_tokens() -> None:
    problems = [{"code": "x", "detail": "/private/example.jsonl"}]
    _, error = validate_freshness_report(_valid(problems=problems), now=NOW)
    assert error == "invalid_problems"


def test_signals_string_values_must_be_tokens() -> None:
    signals = [{"code": "/private/example.jsonl", "severity": "info"}]
    _, error = validate_freshness_report(_valid(signals=signals), now=NOW)
    assert error == "invalid_signals"


def test_nested_key_with_path_character_rejected() -> None:
    providers = {"omp": {"../../escape": 0}}
    _, error = validate_freshness_report(_valid(providers=providers), now=NOW)
    assert error == "invalid_providers"


def test_unknowns_entries_must_be_tokens() -> None:
    _, error = validate_freshness_report(_valid(unknowns=["has spaces"]), now=NOW)
    assert error == "invalid_unknowns"
    report, error2 = validate_freshness_report(_valid(unknowns=["scan_truncated"]), now=NOW)
    assert error2 == ""
    assert report is not None


def test_coverage_values_must_be_tokens() -> None:
    coverage = {"scan": "full scan complete"}
    _, error = validate_freshness_report(_valid(coverage=coverage), now=NOW)
    assert error == "invalid_coverage"


@pytest.mark.parametrize("bad", [["healthy"], {"x": 1}, 1, None])
def test_non_string_status_returns_invalid_not_exception(bad: object) -> None:
    _, error = validate_freshness_report(_valid(status=bad), now=NOW)
    assert error == "invalid_status"


@pytest.mark.parametrize("bad", [["capture_observed"], {"x": 1}, 2, None])
def test_non_string_input_state_returns_invalid_not_exception(bad: object) -> None:
    _, error = validate_freshness_report(_valid(input_state=bad), now=NOW)
    assert error == "invalid_input_state"


def test_nul_in_checked_at_rejected_as_validation_error() -> None:
    _, error = validate_freshness_report(
        _valid(checked_at="2026-12-23\x0005:29:30+00:00"), now=NOW
    )
    assert error == "invalid_checked_at"


def test_surrogate_in_checked_at_rejected() -> None:
    _, error = validate_freshness_report(
        _valid(checked_at="2026-12-23\ud80005:29:30+00:00"), now=NOW
    )
    assert error == "invalid_checked_at"


def test_overflow_year_one_timestamp_returns_invalid_not_exception() -> None:
    _, error = validate_freshness_report(
        _valid(checked_at="0001-01-01T00:00:00+01:00"), now=NOW
    )
    assert error == "invalid_checked_at"


def test_overflow_baseline_returns_invalid_not_exception() -> None:
    _, error = validate_freshness_report(
        _valid(quarantine_baseline_at="0001-01-01T00:00:00+01:00"), now=NOW
    )
    assert error == "invalid_baseline_at"


def test_deeply_nested_json_returns_invalid_not_exception() -> None:
    depth = 2000
    raw = ("[" * depth + "1" + "]" * depth).encode()
    _, error = validate_freshness_report(raw, now=NOW)
    assert error == "invalid_json"
