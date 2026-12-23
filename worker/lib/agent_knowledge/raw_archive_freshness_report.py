"""client freshness report v1 server-side 재검증 (Phase 2 설계 §8.3).

wrapper output을 신뢰하지 않고 server가 다시 검증한다. exact key allowlist를
적용하고 unknown/extra key는 reject한다. count/age는 bounded non-negative
integer, provider/problems/unknowns/signals 수에는 상한이 있다. checked_at이
미래로 크게 치우치면 reject하고, 과거 값은 받되 freshness 판단은 observability
checker에 맡긴다.

privacy 불변식: 이 schema에는 hash/session/source/machine/token/path 성격의
필드가 없다. machine id는 body가 아니라 credential verification에서 유도해
내부 header로만 전달된다. 검증을 통과한 report만 저장되므로, 저장물에는
fixed token/count/age와 client clock checked_at만 남는다.

편차 note: 설계서 §8.3의 key 목록은 client 구현(PR #72) 기준 11개였고, 이후
PR #73이 추가한 ``signals``(fixed token/severity만 담는 additive list)는
설계 원칙 "fixed status/problem token만"에 부합하므로 optional key로 허용한다.
"""

from __future__ import annotations

import datetime
import json
import re

#: v1 schema version 상수.
FRESHNESS_SCHEMA_VERSION = "dendrite_raw_archive_freshness.v1"

#: body 최대 크기 64 KiB — HTTP 계층과 validator가 같은 상한을 쓴다.
MAX_REPORT_BYTES = 64 * 1024

#: checked_at 허용 미래 skew(초). clock skew를 넘는 미래 시각은 reject한다.
FUTURE_SKEW_SECONDS = 600

#: cardinality/size 상한.
_MAX_PROVIDERS = 32
_MAX_ENTRIES = 64
_MAX_COUNTS_KEYS = 32
_MAX_PROVIDER_KEYS = 64
_MAX_PROBLEM_KEYS = 8
_MAX_TOKEN_LEN = 128
_MAX_COUNT_VALUE = 2**31 - 1

_TOKEN_RE = re.compile(r"[a-z][a-z0-9_]{0,63}")
_PROVIDER_RE = re.compile(r"[a-z][a-z0-9_]{0,63}")

VALID_STATUSES = frozenset(("healthy", "degraded", "stalled", "unknown", "misconfigured"))
VALID_INPUT_STATES = frozenset(
    (
        "no_capture_observed_24h",
        "capture_observed",
        "live_debt_present",
        "input_observability_unknown",
    )
)

#: v1 exact top-level key allowlist. ``signals``는 optional additive(위 편차 note).
REQUIRED_KEYS = frozenset(
    (
        "schema_version",
        "status",
        "input_state",
        "checked_at",
        "coverage",
        "counts",
        "providers",
        "problems",
        "unknowns",
        "scan_truncated",
        "quarantine_baseline_at",
    )
)
OPTIONAL_KEYS = frozenset(("signals",))
ALLOWED_KEYS = REQUIRED_KEYS | OPTIONAL_KEYS


def _is_token(value: object) -> bool:
    return isinstance(value, str) and _TOKEN_RE.fullmatch(value) is not None


def _valid_count(value: object) -> bool:
    return (
        isinstance(value, int)
        and not isinstance(value, bool)
        and 0 <= value <= _MAX_COUNT_VALUE
    )


def _parse_iso_z(value: object) -> datetime.datetime | None:
    if not isinstance(value, str) or not value or len(value) > 64:
        return None
    # NUL·surrogate 같은 비출력 문자는 jsonb 저장 단계에서 PostgreSQL이 거부해
    # 검증 오류(400)가 저장 오류(503)로 오인되는 것을 막기 위해 여기서 거절한다.
    if not value.isprintable():
        return None
    try:
        parsed = datetime.datetime.fromisoformat(value)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return None
    try:
        return parsed.astimezone(datetime.timezone.utc)
    except (OverflowError, ValueError):
        # year-1 양수 offset 같은 극단값은 UTC 변환에서 overflow한다.
        return None


def _strict_json_loads(raw: bytes) -> dict | None:
    def _reject_constant(_name: str) -> None:
        raise ValueError("non-standard json constant")

    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError:
        return None
    try:
        data = json.loads(text, parse_constant=_reject_constant)
    except (ValueError, TypeError, RecursionError):
        # byte 상한은 깊은 nesting을 막지 못한다 — decoder recursion도 invalid_json이다.
        return None
    return data if isinstance(data, dict) else None


def _validate_counts(value: object) -> bool:
    if not isinstance(value, dict) or not value or len(value) > _MAX_COUNTS_KEYS:
        return False
    for key, item in value.items():
        if not _is_token(key) or not _valid_count(item):
            return False
    return True


def _validate_scalar_leaf(item: object) -> bool:
    """providers/problems/signals 하위 leaf 값: bounded int, fixed token 문자열, bool, None.

    문자열은 printable 검사만으로는 부족하다 — ``/private/path`` 나 credential 같은
    임의 문자열이 중첩 필드를 통해 jsonb에 저장되는 우회를 막기 위해, 이 schema의
    문자열 값은 fixed token 형태(``[a-z][a-z0-9_]{0,63}``)여야 한다. client가 실제로
    보내는 값(coverage, severity, code, classification)은 전부 이 형태다.
    """
    if item is None or isinstance(item, bool):
        return True
    if isinstance(item, int):
        return 0 <= item <= _MAX_COUNT_VALUE
    if isinstance(item, str):
        return _TOKEN_RE.fullmatch(item) is not None
    return False


def _validate_providers(value: object) -> bool:
    if not isinstance(value, dict) or len(value) > _MAX_PROVIDERS:
        return False
    for name, item in value.items():
        if not isinstance(name, str) or _PROVIDER_RE.fullmatch(name) is None:
            return False
        if not isinstance(item, dict) or len(item) > _MAX_PROVIDER_KEYS:
            return False
        for key, leaf in item.items():
            if not _is_token(key):
                return False
            if not _validate_scalar_leaf(leaf):
                return False
    return True


def _validate_token_dict_list(value: object) -> bool:
    """problems/signals: bounded list of small dicts with token/count leaf values."""
    if not isinstance(value, list) or len(value) > _MAX_ENTRIES:
        return False
    for entry in value:
        if not isinstance(entry, dict) or not entry or len(entry) > _MAX_PROBLEM_KEYS:
            return False
        for key, leaf in entry.items():
            if not _is_token(key):
                return False
            if not _validate_scalar_leaf(leaf):
                return False
    return True


def _validate_unknowns(value: object) -> bool:
    if not isinstance(value, list) or len(value) > _MAX_ENTRIES:
        return False
    for item in value:
        if not _is_token(item):
            return False
    return True


def _validate_coverage(value: object) -> bool:
    if not isinstance(value, dict) or not value or len(value) > 8:
        return False
    for key, item in value.items():
        if not _is_token(key) or not _is_token(item):
            return False
    return True


def validate_freshness_report(
    raw: bytes, *, now: datetime.datetime | None = None
) -> tuple[dict | None, str]:
    """v1 report bytes를 재검증해 (normalized dict, error token)을 반환한다.

    성공 시 ``(report, "")`` — report는 allowlist 키만 남긴 사본이다.
    실패 시 ``(None, <safe token>)``. 반환되는 error token은 log/응답에
    써도 안전한 fixed token이며 입력 내용을 포함하지 않는다.
    """
    if len(raw) > MAX_REPORT_BYTES:
        return None, "too_large"
    data = _strict_json_loads(raw)
    if data is None:
        return None, "invalid_json"

    keys = set(data.keys())
    if not REQUIRED_KEYS.issubset(keys):
        return None, "missing_key"
    if not keys.issubset(ALLOWED_KEYS):
        return None, "unknown_key"

    if data.get("schema_version") != FRESHNESS_SCHEMA_VERSION:
        return None, "invalid_schema_version"
    status = data.get("status")
    if not isinstance(status, str) or status not in VALID_STATUSES:
        return None, "invalid_status"
    input_state = data.get("input_state")
    if not isinstance(input_state, str) or input_state not in VALID_INPUT_STATES:
        return None, "invalid_input_state"

    checked_at = _parse_iso_z(data.get("checked_at"))
    if checked_at is None:
        return None, "invalid_checked_at"
    current = (now or datetime.datetime.now(datetime.timezone.utc)).astimezone(
        datetime.timezone.utc
    )
    if checked_at > current + datetime.timedelta(seconds=FUTURE_SKEW_SECONDS):
        return None, "checked_at_in_future"

    if not isinstance(data.get("scan_truncated"), bool):
        return None, "invalid_scan_truncated"

    baseline = data.get("quarantine_baseline_at")
    if baseline is not None and _parse_iso_z(baseline) is None:
        return None, "invalid_baseline_at"

    if not _validate_coverage(data.get("coverage")):
        return None, "invalid_coverage"
    if not _validate_counts(data.get("counts")):
        return None, "invalid_counts"
    if not _validate_providers(data.get("providers")):
        return None, "invalid_providers"
    if not _validate_token_dict_list(data.get("problems")):
        return None, "invalid_problems"
    if not _validate_unknowns(data.get("unknowns")):
        return None, "invalid_unknowns"
    if "signals" in data and not _validate_token_dict_list(data.get("signals")):
        return None, "invalid_signals"

    normalized = {key: data[key] for key in sorted(keys) if key in ALLOWED_KEYS}
    normalized["_checked_at_utc"] = checked_at
    return normalized, ""


def canonical_report_json(report: dict) -> str:
    """저장용 canonical JSON — 내부 메타 키는 제외하고 결정적 순서로 직렬화."""
    public = {key: value for key, value in report.items() if not key.startswith("_")}
    return json.dumps(public, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
