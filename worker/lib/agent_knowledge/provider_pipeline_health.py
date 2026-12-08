"""Read-only provider pipeline health aggregation.

The module separates pure aggregate classification from live CouchDB/PG readers so
CLI output is testable without exposing session ids, private locators, transcript
bodies, hosts, or secrets.
"""
from __future__ import annotations

import argparse
import json
import os
from collections import Counter, defaultdict
from collections.abc import Mapping
from datetime import datetime, timezone
from typing import Any

SCHEMA_VERSION = "provider_pipeline_health.v1"
DEFAULT_EXPECTED_ACTIVE = ("claude", "codex", "antigravity", "hermes", "devin")
DEFAULT_INACTIVE = ("gemini", "grok", "opencode", "omp")
PROVIDER_FIELDS = [
    "provider", "doc_type", "project_provenance", "source_status",
    "observed_at_end", "observed_at_start", "started_at", "ended_at",
]


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def _parse_time(value: object) -> datetime | None:
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def _session_time(doc: Mapping[str, Any]) -> datetime | None:
    for key in ("observed_at_end", "ended_at", "observed_at_start", "started_at"):
        parsed = _parse_time(doc.get(key))
        if parsed is not None:
            return parsed
    return None


def _csv_set(value: str) -> set[str]:
    return {part.strip() for part in str(value or "").split(",") if part.strip()}


def summarize_provider_pipeline_health(
    *,
    transcript_sessions: list[Mapping[str, Any]],
    embedding_outbox: Mapping[str, Any],
    now: datetime,
    expected_active: set[str] | None = None,
    inactive_providers: set[str] | None = None,
    silence_hours: float = 24.0,
    provenance_missing_warn_ratio: float = 0.2,
    source_unproven_warn_ratio: float = 0.5,
    embedding_lag_warn_ratio: float = 2.0,
) -> dict[str, Any]:
    """Build aggregate health without retaining or returning raw identifiers."""
    expected_active = set(DEFAULT_EXPECTED_ACTIVE if expected_active is None else expected_active)
    inactive_providers = set(DEFAULT_INACTIVE if inactive_providers is None else inactive_providers)
    day_cutoff = now.timestamp() - 24 * 3600
    week_cutoff = now.timestamp() - 7 * 24 * 3600
    grouped: dict[str, list[Mapping[str, Any]]] = defaultdict(list)
    for doc in transcript_sessions:
        if doc.get("doc_type") != "transcript_session":
            continue
        provider = str(doc.get("provider") or "").strip()
        if provider:
            grouped[provider].append(doc)

    providers: dict[str, Any] = {}
    findings: list[dict[str, Any]] = []
    for provider in sorted(set(grouped) | expected_active | inactive_providers):
        docs = grouped.get(provider, [])
        recent = [doc for doc in docs if (ts := _session_time(doc)) and ts.timestamp() >= week_cutoff]
        day = [doc for doc in recent if (ts := _session_time(doc)) and ts.timestamp() >= day_cutoff]
        latest = max((ts for doc in recent if (ts := _session_time(doc))), default=None)
        hours_since = round((now - latest).total_seconds() / 3600, 3) if latest else None
        total = len(recent)
        missing = sum(1 for doc in recent if not str(doc.get("project_provenance") or "").strip())
        unproven = sum(1 for doc in recent if str(doc.get("source_status") or "") == "source_unproven")
        provenance_dist = dict(Counter(str(doc.get("project_provenance") or "missing") for doc in recent))
        missing_ratio = missing / total if total else 0.0
        unproven_ratio = unproven / total if total else 0.0
        expected = provider in expected_active
        inactive = provider in inactive_providers and not expected
        silent = bool(expected and (latest is None or (now - latest).total_seconds() > silence_hours * 3600))
        state = "inactive" if inactive and not day else ("silent" if silent else "active")
        row = {
            "state": state,
            "sessions_24h": len(day),
            "sessions_7d": total,
            "hours_since_latest": hours_since,
            "project_provenance": {
                "distribution": provenance_dist,
                "missing": missing,
                "missing_ratio": round(missing_ratio, 6),
            },
            "source_unproven": {"count": unproven, "ratio": round(unproven_ratio, 6)},
        }
        providers[provider] = row
        if silent:
            findings.append({"reason_code": "provider_silence", "provider": provider, "hours_since_latest": hours_since})
        if expected and total and missing_ratio > provenance_missing_warn_ratio:
            findings.append({"reason_code": "project_provenance_missing_ratio_high", "provider": provider, "ratio": round(missing_ratio, 6)})
        if expected and total and unproven_ratio > source_unproven_warn_ratio:
            findings.append({"reason_code": "source_unproven_ratio_high", "provider": provider, "ratio": round(unproven_ratio, 6)})

    status_counts = {name: int(embedding_outbox.get(name) or 0) for name in ("queued", "processing", "dead_letter", "completed")}
    created_window = int(embedding_outbox.get("created_window") or 0)
    completed_window = int(embedding_outbox.get("completed_window") or 0)
    stale_processing = int(embedding_outbox.get("stale_processing") or 0)
    ratio = (created_window / completed_window) if completed_window else (float("inf") if created_window else 0.0)
    embedding = {
        **status_counts,
        "stale_processing": stale_processing,
        "window": {"created": created_window, "completed": completed_window, "created_to_completed_ratio": None if ratio == float("inf") else round(ratio, 6)},
    }
    if stale_processing:
        findings.append({"reason_code": "embedding_stale_processing", "count": stale_processing})
    if status_counts["dead_letter"]:
        findings.append({"reason_code": "embedding_dead_letter_backlog", "count": status_counts["dead_letter"]})
    if ratio == float("inf") or ratio > embedding_lag_warn_ratio:
        findings.append({"reason_code": "embedding_enqueue_completion_lag", "created": created_window, "completed": completed_window})

    unhealthy = any(f["reason_code"] in {"provider_silence", "embedding_dead_letter_backlog", "embedding_stale_processing"} for f in findings)
    status = "unhealthy" if unhealthy else ("degraded" if findings else "ok")
    return {
        "schema_version": SCHEMA_VERSION,
        "status": status,
        "generated_at": now.isoformat(),
        "mutation_performed": False,
        "providers": providers,
        "embedding_outbox": embedding,
        "findings": findings,
    }


def _load_couch_sessions(store: Any, *, now: datetime) -> list[dict]:
    since = datetime.fromtimestamp(now.timestamp() - 7 * 24 * 3600, timezone.utc).isoformat()
    return list(store.find_by_type(
        "transcript_session",
        fields=PROVIDER_FIELDS,
        selector={"doc_type": "transcript_session", "$or": [{"observed_at_end": {"$gte": since}}, {"ended_at": {"$gte": since}}, {"observed_at_start": {"$gte": since}}, {"started_at": {"$gte": since}}]},
        page_size=1000,
    ))


def _load_embedding_outbox(dsn: str, *, now: datetime) -> dict[str, int]:
    import psycopg
    from psycopg.rows import dict_row

    out = {"queued": 0, "processing": 0, "dead_letter": 0, "completed": 0, "stale_processing": 0, "created_window": 0, "completed_window": 0}
    with psycopg.connect(dsn, row_factory=dict_row) as conn:
        conn.execute("SET TRANSACTION READ ONLY")
        row = conn.execute(
            """
            SELECT
              count(*) FILTER (WHERE status='queued') AS queued,
              count(*) FILTER (WHERE status='processing') AS processing,
              count(*) FILTER (WHERE status='dead_letter') AS dead_letter,
              count(*) FILTER (WHERE status='completed') AS completed,
              count(*) FILTER (WHERE status='processing' AND lease_until IS NOT NULL AND lease_until < clock_timestamp()) AS stale_processing,
              count(*) FILTER (WHERE created_at >= clock_timestamp() - interval '24 hours') AS created_window,
              count(*) FILTER (WHERE status='completed' AND updated_at >= clock_timestamp() - interval '24 hours') AS completed_window
            FROM local_embedding_outbox
            """
        ).fetchone()
    for key in out:
        out[key] = int(row.get(key) or 0)
    return out


def main(argv: list[str] | None = None, *, environ: Mapping[str, str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="neuron-knowledge provider-pipeline-health")
    parser.add_argument("--strict", action="store_true", help="exit 2 when status is degraded or unhealthy")
    parser.add_argument("--silence-hours", type=float, default=24.0)
    parser.add_argument("--expected-active", default=",".join(DEFAULT_EXPECTED_ACTIVE))
    parser.add_argument("--inactive-providers", default=",".join(DEFAULT_INACTIVE))
    args = parser.parse_args(argv)
    env = os.environ if environ is None else environ
    now = _utcnow()
    try:
        from .couchdb_source.couchdb_http_store import CouchDBHttpSourceStore, basic_auth_header

        couch_url = str(env.get("COUCHDB_URL") or "").strip().rstrip("/")
        pg_dsn = str(env.get("NEURON_LBRAIN_PGVECTOR_DSN") or env.get("NEURON_LEDGER_PG_DSN") or "").strip()
        if not couch_url or not pg_dsn:
            raise ValueError("configuration_required")
        user = str(env.get("COUCHDB_USER") or "")
        store = CouchDBHttpSourceStore(
            base_url=couch_url,
            db=str(env.get("COUCHDB_DB") or "transcript_source"),
            auth_header=basic_auth_header(user=user, password=str(env.get("COUCHDB_PASSWORD") or "")) if user else "",
        )
        result = summarize_provider_pipeline_health(
            transcript_sessions=_load_couch_sessions(store, now=now),
            embedding_outbox=_load_embedding_outbox(pg_dsn, now=now),
            now=now,
            expected_active=_csv_set(args.expected_active),
            inactive_providers=_csv_set(args.inactive_providers),
            silence_hours=args.silence_hours,
        )
    except Exception as exc:
        result = {"schema_version": SCHEMA_VERSION, "status": "unhealthy", "generated_at": now.isoformat(), "mutation_performed": False, "findings": [{"reason_code": "probe_execution_failed", "error_type": type(exc).__name__}]}
        print(json.dumps(result, sort_keys=True))
        return 2
    print(json.dumps(result, sort_keys=True))
    return 2 if args.strict and result["status"] != "ok" else 0
