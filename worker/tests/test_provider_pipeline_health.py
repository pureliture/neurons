import json
from datetime import datetime, timedelta, timezone

from agent_knowledge.provider_pipeline_health import summarize_provider_pipeline_health

NOW = datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)


def doc(provider, hours=1, provenance="payload_workspace", source_status="source_verified"):
    return {
        "_id": "private-session-id-must-not-leak",
        "doc_type": "transcript_session",
        "provider": provider,
        "project_provenance": provenance,
        "source_status": source_status,
        "observed_at_end": (NOW - timedelta(hours=hours)).isoformat(),
        "private_path": "/must/not/leak",
        "body": "raw transcript must not leak",
    }


def base_embedding(**overrides):
    out = {"queued": 0, "processing": 0, "dead_letter": 0, "completed": 10, "stale_processing": 0, "created_window": 5, "completed_window": 5}
    out.update(overrides)
    return out


def summarize(sessions, embedding=None):
    return summarize_provider_pipeline_health(
        transcript_sessions=sessions,
        embedding_outbox=base_embedding(**(embedding or {})),
        now=NOW,
        expected_active={"devin"},
        inactive_providers={"omp"},
    )


def test_ok_when_expected_provider_active_and_quality_healthy():
    result = summarize([doc("devin")])
    assert result["status"] == "ok"
    assert result["providers"]["devin"]["sessions_24h"] == 1
    assert result["providers"]["devin"]["sessions_7d"] == 1
    assert result["providers"]["devin"]["project_provenance"]["missing_ratio"] == 0
    assert result["mutation_performed"] is False


def test_expected_provider_silence_is_unhealthy_but_inactive_provider_is_not_warned():
    result = summarize([doc("devin", hours=49), doc("omp", hours=200)])
    assert result["status"] == "unhealthy"
    assert result["providers"]["devin"]["state"] == "silent"
    assert result["providers"]["omp"]["state"] == "inactive"
    assert any(f["reason_code"] == "provider_silence" and f["provider"] == "devin" for f in result["findings"])
    assert not any(f.get("provider") == "omp" for f in result["findings"])


def test_provenance_missing_and_source_unproven_ratios_are_degraded():
    result = summarize([
        doc("devin", hours=1, provenance="", source_status="source_unproven"),
        doc("devin", hours=2, provenance="payload_workspace"),
    ])
    assert result["status"] == "degraded"
    row = result["providers"]["devin"]
    assert row["project_provenance"]["missing"] == 1
    assert row["project_provenance"]["missing_ratio"] == 0.5
    assert row["source_unproven"]["ratio"] == 0.5
    assert {f["reason_code"] for f in result["findings"]} == {"project_provenance_missing_ratio_high"}


def test_embedding_lag_stale_processing_and_dead_letter_findings():
    result = summarize([doc("devin")], {"created_window": 20, "completed_window": 2, "stale_processing": 3, "dead_letter": 4})
    assert result["status"] == "unhealthy"
    reasons = {f["reason_code"] for f in result["findings"]}
    assert "embedding_enqueue_completion_lag" in reasons
    assert "embedding_stale_processing" in reasons
    assert "embedding_dead_letter_backlog" in reasons
    assert result["embedding_outbox"]["window"]["created_to_completed_ratio"] == 10


def test_output_is_aggregate_and_does_not_expose_raw_ids_paths_or_bodies():
    result = summarize([doc("devin")])
    rendered = json.dumps(result, sort_keys=True)
    assert "private-session-id-must-not-leak" not in rendered
    assert "/must/not/leak" not in rendered
    assert "raw transcript must not leak" not in rendered
    assert "_id" not in rendered


def test_cli_json_success_and_strict_exit(monkeypatch, capsys):
    from agent_knowledge import provider_pipeline_health as health

    monkeypatch.setattr(health, "_utcnow", lambda: NOW)
    monkeypatch.setattr(health, "_load_couch_sessions", lambda store, *, now: [doc("devin")])
    monkeypatch.setattr(health, "_load_embedding_outbox", lambda dsn, *, now: base_embedding())
    code = health.main(["--strict", "--expected-active", "devin"], environ={
        "COUCHDB_URL": "http://couch.invalid",
        "COUCHDB_USER": "secret-user",
        "COUCHDB_PASSWORD": "secret-password",
        "NEURON_LBRAIN_PGVECTOR_DSN": "postgresql://secret-db",
    })
    assert code == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["schema_version"] == "provider_pipeline_health.v1"
    assert payload["status"] == "ok"
    rendered = json.dumps(payload)
    assert "secret-password" not in rendered
    assert "secret-db" not in rendered


def test_cli_strict_nonzero_on_degraded(monkeypatch, capsys):
    from agent_knowledge import provider_pipeline_health as health

    monkeypatch.setattr(health, "_utcnow", lambda: NOW)
    monkeypatch.setattr(health, "_load_couch_sessions", lambda store, *, now: [])
    monkeypatch.setattr(health, "_load_embedding_outbox", lambda dsn, *, now: base_embedding())
    code = health.main(["--strict", "--expected-active", "devin"], environ={
        "COUCHDB_URL": "http://couch.invalid",
        "NEURON_LBRAIN_PGVECTOR_DSN": "postgresql://db.invalid",
    })
    assert code == 2
    payload = json.loads(capsys.readouterr().out)
    assert payload["status"] == "unhealthy"
    assert any(f["reason_code"] == "provider_silence" for f in payload["findings"])



def test_pg_dsn_env_fallback(monkeypatch, capsys):
    from agent_knowledge import provider_pipeline_health as health

    seen = {}
    monkeypatch.setattr(health, "_utcnow", lambda: NOW)
    monkeypatch.setattr(health, "_load_couch_sessions", lambda store, *, now: [doc("devin")])
    def fake_embedding(dsn, *, now):
        seen["dsn"] = dsn
        return base_embedding()

    monkeypatch.setattr(health, "_load_embedding_outbox", fake_embedding)
    code = health.main(["--expected-active", "devin"], environ={
        "COUCHDB_URL": "http://couch.invalid",
        "NEURON_LEDGER_PG_DSN": "postgresql://ledger-fallback",
    })
    assert code == 0
    capsys.readouterr()
    assert seen["dsn"] == "postgresql://ledger-fallback"


def test_couch_selector_covers_all_session_time_fields():
    from agent_knowledge import provider_pipeline_health as health

    class Store:
        def find_by_type(self, doc_type, *, fields, selector, page_size):
            self.selector = selector
            return []

    store = Store()
    assert health._load_couch_sessions(store, now=NOW) == []
    branches = store.selector["$or"]
    keys = {next(iter(branch)) for branch in branches}
    assert keys == {"observed_at_end", "ended_at", "observed_at_start", "started_at"}
