from __future__ import annotations

import json
from typing import Any

import pytest

from agent_knowledge.couchdb_source import document_model as dm
from agent_knowledge.couchdb_source.source_store import InMemoryCouchDBSourceStore
from agent_knowledge.couchdb_source.source_revision import LEGACY_SOURCE_SCAN_PAGE_SIZE
from agent_knowledge.llm_brain_core.bulk_semantic import (
    BulkSemanticEntity,
    BulkSemanticExtractionResult,
    BulkSemanticRelation,
    BulkSemanticSessionResult,
    BulkSemanticWriteReport,
    OpenAICompatibleBulkSemanticExtractor,
    parse_bulk_semantic_result,
)
from agent_knowledge.llm_brain_core.bulk_semantic_cli import run_couchdb_bulk_semantic_projection
from agent_knowledge.llm_brain_core import bulk_semantic_cli as cli
from agent_knowledge.llm_brain_core.graph_projection_status_cli import build_graph_projection_status
from agent_knowledge.session_memory.transcript_model import TranscriptChunk, TranscriptSession

PROVIDER = "codex"
PROJECT = "neurons"


class _FakeBulkExtractor:
    def __init__(self) -> None:
        self.calls: list[list[str]] = []

    def extract(self, batch):  # type: ignore[no-untyped-def]
        self.calls.append([item.session_key for item in batch])
        sessions = []
        for item in batch:
            sessions.append(
                BulkSemanticSessionResult(
                    session_key=item.session_key,
                    entities=(
                        BulkSemanticEntity(name=f"Neo4j {item.session_key}", type="Tool", summary="Graph backend"),
                        BulkSemanticEntity(name=f"Graphiti {item.session_key}", type="Library", summary="Graph layer"),
                    ),
                    relations=(
                        BulkSemanticRelation(
                            source=f"Graphiti {item.session_key}",
                            target=f"Neo4j {item.session_key}",
                            type="stores_in",
                            fact="Graphiti stores semantic graph data in Neo4j.",
                        ),
                    ),
                )
            )
        return BulkSemanticExtractionResult(tuple(sessions))


class _ExplodingExtractor:
    def extract(self, batch):  # type: ignore[no-untyped-def]
        _ = batch
        raise AssertionError("extractor should not run")


class _FailingExtractor:
    def __init__(self) -> None:
        self.calls = 0

    def extract(self, batch):  # type: ignore[no-untyped-def]
        _ = batch
        self.calls += 1
        raise ValueError("synthetic extraction failure")


class _BatchJsonThenSingleExtractor:
    def __init__(self) -> None:
        self.calls: list[list[str]] = []

    def extract(self, batch):  # type: ignore[no-untyped-def]
        keys = [item.session_key for item in batch]
        self.calls.append(keys)
        if len(batch) > 1:
            raise json.JSONDecodeError("synthetic batch parse failure", "", 0)
        item = batch[0]
        return BulkSemanticExtractionResult(
            (
                BulkSemanticSessionResult(
                    session_key=item.session_key,
                    entities=(
                        BulkSemanticEntity(
                            name=f"Recovered {item.session_key}",
                            type="Concept",
                            summary="Recovered from singleton fallback",
                        ),
                    ),
                    relations=(),
                ),
            )
        )


class _BatchValueThenSingleExtractor:
    def __init__(self) -> None:
        self.calls: list[list[str]] = []

    def extract(self, batch):  # type: ignore[no-untyped-def]
        keys = [item.session_key for item in batch]
        self.calls.append(keys)
        if len(batch) > 1:
            raise ValueError("synthetic batch value failure")
        item = batch[0]
        return BulkSemanticExtractionResult(
            (
                BulkSemanticSessionResult(
                    session_key=item.session_key,
                    entities=(
                        BulkSemanticEntity(
                            name=f"Recovered {item.session_key}",
                            type="Concept",
                            summary="Recovered from singleton fallback",
                        ),
                    ),
                    relations=(),
                ),
            )
        )


class _FakeBulkWriter:
    def __init__(self) -> None:
        self.calls: list[list[str]] = []

    def write_batch(self, inputs, extraction, *, allow_empty_sessions=False):  # type: ignore[no-untyped-def]
        _ = allow_empty_sessions
        self.calls.append([item.session_key for item in inputs])
        sessions = extraction.by_session_key()
        return BulkSemanticWriteReport(
            projected=len(inputs),
            entities_written=sum(len(sessions[item.session_key].entities) for item in inputs),
            relations_written=sum(len(sessions[item.session_key].relations) for item in inputs),
            projected_natural_ids=tuple(item.episode.natural_id for item in inputs),
        )


class _PartialBulkWriter:
    """Writer that only durably writes a prefix of the batch and reports it honestly."""

    def __init__(self, write_count: int) -> None:
        self.write_count = write_count
        self.calls: list[list[str]] = []

    def write_batch(self, inputs, extraction, *, allow_empty_sessions=False):  # type: ignore[no-untyped-def]
        _ = allow_empty_sessions
        self.calls.append([item.session_key for item in inputs])
        sessions = extraction.by_session_key()
        written = list(inputs)[: self.write_count]
        return BulkSemanticWriteReport(
            projected=len(written),
            entities_written=sum(len(sessions[item.session_key].entities) for item in written),
            relations_written=sum(len(sessions[item.session_key].relations) for item in written),
            projected_natural_ids=tuple(item.episode.natural_id for item in written),
        )


def _seed_session(
    store: InMemoryCouchDBSourceStore,
    *,
    raw_id: str,
    body: str = "Graphiti writes semantic entities into Neo4j using MENTIONS and RELATES_TO edges.",
    project: str = PROJECT,
    provider: str = PROVIDER,
) -> str:
    sid = dm.build_session_id_hash(provider, raw_id)
    session = TranscriptSession(
        session_id_hash=sid,
        provider=provider,
        project=project,
        started_at="2026-06-21T00:00:00Z",
    )
    store.put(dm.build_transcript_session_document(session=session))
    chunk = TranscriptChunk.from_text(
        chunk_id=f"chunk_{raw_id}",
        session_id_hash=sid,
        provider=provider,
        project=project,
        turn_start_index=0,
        turn_end_index=0,
        text=body,
    )
    chunk_doc = dm.build_conversation_chunk_document(chunk=chunk)
    store.put(chunk_doc)
    store.put(
        dm.build_coverage_manifest_document(
            session_id_hash=sid,
            provider=provider,
            project=project,
            conversation_chunk_count=1,
            tool_evidence_bundle_count=0,
            conversation_content_hashes=[chunk_doc["content_hash"]],
            tool_evidence_coverage_hashes=[],
            project_authority={
                "project": PROJECT,
                "ambiguous": False,
                "eligible_for_retirement": True,
            },
        )
    )
    return sid


def test_bulk_semantic_projects_five_sessions_per_llm_call_and_marks_entity_state(tmp_path):
    store = InMemoryCouchDBSourceStore()
    for index in range(6):
        _seed_session(store, raw_id=f"bulk-{index}")
    extractor = _FakeBulkExtractor()
    writer = _FakeBulkWriter()

    report = run_couchdb_bulk_semantic_projection(
        ledger_path=tmp_path / "ledger.sqlite3",
        source_store=store,
        limit=6,
        project=PROJECT,
        provider=PROVIDER,
        max_sessions_per_call=5,
        max_projects=5,
        extractor=extractor,
        writer=writer,
    )

    assert report["status"] == "ok"
    assert report["projection"]["attempted"] == 5
    assert report["projection"]["projected"] == 5
    assert report["projection"]["failed"] == 0
    assert report["semantic"]["llm_batches"] == 1
    assert extractor.calls == [["s1", "s2", "s3", "s4", "s5"]]
    assert writer.calls == [["s1", "s2", "s3", "s4", "s5"]]
    assert report["semantic"]["entities_written"] == 10
    assert report["semantic"]["relations_written"] == 5
    assert report["raw_paths_printed"] is False

    status = build_graph_projection_status(
        ledger_path=tmp_path / "ledger.sqlite3",
        source_store=store,
        project=PROJECT,
        provider=PROVIDER,
    )
    assert status["projection_state"]["entity_session_projected"] == 5
    assert status["projection_state"]["entity_session_backlog"] == 1


def test_bulk_semantic_marks_only_writer_confirmed_episodes(tmp_path):
    store = InMemoryCouchDBSourceStore()
    for index in range(5):
        _seed_session(store, raw_id=f"partial-{index}")
    extractor = _FakeBulkExtractor()
    writer = _PartialBulkWriter(write_count=3)

    report = run_couchdb_bulk_semantic_projection(
        ledger_path=tmp_path / "ledger.sqlite3",
        source_store=store,
        limit=5,
        project=PROJECT,
        provider=PROVIDER,
        max_sessions_per_call=5,
        extractor=extractor,
        writer=writer,
    )

    # writer only durably wrote 3 of 5; only those may be marked projected.
    assert report["projection"]["projected"] == 3

    status = build_graph_projection_status(
        ledger_path=tmp_path / "ledger.sqlite3",
        source_store=store,
        project=PROJECT,
        provider=PROVIDER,
    )
    assert status["projection_state"]["entity_session_projected"] == 3
    assert status["projection_state"]["entity_session_backlog"] == 2

    # the 2 unwritten sessions must NOT be durably skipped on resume.
    resume_writer = _FakeBulkWriter()
    resume = run_couchdb_bulk_semantic_projection(
        ledger_path=tmp_path / "ledger.sqlite3",
        source_store=store,
        limit=5,
        project=PROJECT,
        provider=PROVIDER,
        max_sessions_per_call=5,
        extractor=_FakeBulkExtractor(),
        writer=resume_writer,
    )
    assert resume["projection"]["skipped_resumed"] == 0
    assert resume["projection"]["projected"] == 2
    assert resume_writer.calls and len(resume_writer.calls[0]) == 2


def test_bulk_semantic_resume_skips_without_llm_call(tmp_path):
    store = InMemoryCouchDBSourceStore()
    for index in range(3):
        _seed_session(store, raw_id=f"resume-{index}")

    first = run_couchdb_bulk_semantic_projection(
        ledger_path=tmp_path / "ledger.sqlite3",
        source_store=store,
        limit=3,
        project=PROJECT,
        provider=PROVIDER,
        max_sessions_per_call=3,
        extractor=_FakeBulkExtractor(),
        writer=_FakeBulkWriter(),
    )
    assert first["projection"]["projected"] == 3

    second = run_couchdb_bulk_semantic_projection(
        ledger_path=tmp_path / "ledger.sqlite3",
        source_store=store,
        limit=3,
        project=PROJECT,
        provider=PROVIDER,
        max_sessions_per_call=3,
        extractor=_ExplodingExtractor(),
        writer=_FakeBulkWriter(),
    )

    assert second["projection"]["projected"] == 0
    assert second["projection"]["attempted"] == 0
    assert second["projection"]["skipped_resumed"] == 0
    assert second["semantic"]["llm_batches"] == 0
    assert second["projection"]["failed"] == 0


def test_bulk_semantic_limited_resume_prioritizes_unprojected_sessions(tmp_path):
    store = InMemoryCouchDBSourceStore()
    for index in range(4):
        _seed_session(store, raw_id=f"bulk-new-session-priority-{index}")

    first = run_couchdb_bulk_semantic_projection(
        ledger_path=tmp_path / "ledger.sqlite3",
        source_store=store,
        limit=3,
        project=PROJECT,
        provider=PROVIDER,
        max_sessions_per_call=3,
        extractor=_FakeBulkExtractor(),
        writer=_FakeBulkWriter(),
    )
    assert first["projection"]["projected"] == 3

    writer = _FakeBulkWriter()
    second = run_couchdb_bulk_semantic_projection(
        ledger_path=tmp_path / "ledger.sqlite3",
        source_store=store,
        limit=2,
        project=PROJECT,
        provider=PROVIDER,
        max_sessions_per_call=2,
        extractor=_FakeBulkExtractor(),
        writer=writer,
    )

    assert second["projection"]["attempted"] == 1
    assert second["projection"]["projected"] == 1
    assert second["projection"]["skipped_resumed"] == 0
    assert second["projection"]["failed"] == 0
    assert writer.calls and len(writer.calls[0]) == 1


def test_bulk_semantic_source_hash_change_reprojects_same_session(tmp_path):
    store = InMemoryCouchDBSourceStore()
    raw_id = "bulk-source-change"
    _seed_session(store, raw_id=raw_id, body="Initial Graphiti source body.")
    first = run_couchdb_bulk_semantic_projection(
        ledger_path=tmp_path / "ledger.sqlite3",
        source_store=store,
        limit=1,
        project=PROJECT,
        provider=PROVIDER,
        max_sessions_per_call=1,
        extractor=_FakeBulkExtractor(),
        writer=_FakeBulkWriter(),
    )
    assert first["projection"]["projected"] == 1

    _seed_session(store, raw_id=raw_id, body="Changed Graphiti source body.")
    second = run_couchdb_bulk_semantic_projection(
        ledger_path=tmp_path / "ledger.sqlite3",
        source_store=store,
        limit=1,
        project=PROJECT,
        provider=PROVIDER,
        max_sessions_per_call=1,
        extractor=_FakeBulkExtractor(),
        writer=_FakeBulkWriter(),
    )

    assert second["projection"]["projected"] == 1
    assert second["projection"]["skipped_resumed"] == 0


def test_bulk_semantic_max_projects_caps_below_batch_size(tmp_path):
    store = InMemoryCouchDBSourceStore()
    for index in range(4):
        _seed_session(store, raw_id=f"cap-{index}")
    extractor = _FakeBulkExtractor()

    report = run_couchdb_bulk_semantic_projection(
        ledger_path=tmp_path / "ledger.sqlite3",
        source_store=store,
        limit=4,
        project=PROJECT,
        provider=PROVIDER,
        max_sessions_per_call=5,
        max_projects=2,
        extractor=extractor,
        writer=_FakeBulkWriter(),
    )

    assert report["projection"]["attempted"] == 2
    assert report["projection"]["projected"] == 2
    assert report["projection"]["stopped_after_max_projects"] is True
    assert extractor.calls == [["s1", "s2"]]


def test_bulk_semantic_bounded_selection_preserves_scope_resume_and_report_counts(tmp_path):
    class _BoundedStore(InMemoryCouchDBSourceStore):
        def __init__(self):
            super().__init__()
            self.page_sizes = []

        def find_by_type(self, *_args, **_kwargs):
            raise AssertionError("bulk selection must not materialize all source rows")

        def iter_by_type(self, *args, page_size=10000, **kwargs):
            self.page_sizes.append(page_size)
            assert 0 < page_size <= LEGACY_SOURCE_SCAN_PAGE_SIZE
            yield from super().iter_by_type(*args, page_size=page_size, **kwargs)

    store = _BoundedStore()
    for index in range(3):
        _seed_session(store, raw_id=f"scoped-{index}")
    _seed_session(store, raw_id="other-project", project="another-project")
    _seed_session(store, raw_id="other-provider", provider="gemini")

    first = run_couchdb_bulk_semantic_projection(
        ledger_path=tmp_path / "ledger.sqlite3",
        source_store=store,
        limit=2,
        project=PROJECT,
        provider=PROVIDER,
        max_sessions_per_call=2,
        max_projects=1,
        extractor=_FakeBulkExtractor(),
        writer=_FakeBulkWriter(),
    )

    assert first["canonical_counts"] == {
        "source_sessions": 3,
        "eligible_sessions": 3,
        "selected_sessions": 2,
    }
    assert first["filters"]["project_set"] is True
    assert first["filters"]["provider"] == PROVIDER
    assert first["projection"]["attempted"] == 1
    assert first["projection"]["projected"] == 1
    assert first["projection"]["stopped_after_max_projects"] is True
    assert first["truncated"] is True
    assert store.page_sizes and max(store.page_sizes) <= LEGACY_SOURCE_SCAN_PAGE_SIZE

    resumed = run_couchdb_bulk_semantic_projection(
        ledger_path=tmp_path / "ledger.sqlite3",
        source_store=store,
        limit=2,
        project=PROJECT,
        provider=PROVIDER,
        max_sessions_per_call=2,
        extractor=_FakeBulkExtractor(),
        writer=_FakeBulkWriter(),
    )
    assert resumed["canonical_counts"]["source_sessions"] == 3
    assert resumed["canonical_counts"]["eligible_sessions"] == 2
    assert resumed["canonical_counts"]["selected_sessions"] == 2
    assert resumed["projection"]["projected"] == 2

    current = run_couchdb_bulk_semantic_projection(
        ledger_path=tmp_path / "ledger.sqlite3",
        source_store=store,
        limit=2,
        project=PROJECT,
        provider=PROVIDER,
        max_sessions_per_call=2,
        extractor=_ExplodingExtractor(),
        writer=_FakeBulkWriter(),
    )
    assert current["canonical_counts"]["source_sessions"] == 3
    assert current["canonical_counts"]["eligible_sessions"] == 0
    assert current["canonical_counts"]["selected_sessions"] == 0
    assert current["projection"]["attempted"] == 0
    assert current["semantic"]["llm_batches"] == 0


def test_bulk_semantic_max_projects_caps_failed_extraction_batches(tmp_path):
    store = InMemoryCouchDBSourceStore()
    for index in range(10):
        _seed_session(store, raw_id=f"failing-cap-{index}")
    extractor = _FailingExtractor()
    dead_letter = tmp_path / "dead-letter.jsonl"

    report = run_couchdb_bulk_semantic_projection(
        ledger_path=tmp_path / "ledger.sqlite3",
        source_store=store,
        limit=10,
        project=PROJECT,
        provider=PROVIDER,
        max_sessions_per_call=5,
        max_projects=5,
        dead_letter_jsonl=dead_letter,
        extractor=extractor,
        writer=_FakeBulkWriter(),
    )

    assert report["status"] == "failed"
    assert report["projection"]["attempted"] == 5
    assert report["projection"]["materialized"] == 5
    assert report["projection"]["projected"] == 0
    assert report["projection"]["failed"] == 5
    assert report["projection"]["stopped_after_max_projects"] is True
    assert report["semantic"]["llm_batches"] == 6
    assert report["semantic"]["fallback_single_session_batches"] == 5
    assert extractor.calls == 6
    assert len(dead_letter.read_text(encoding="utf-8").splitlines()) == 5


def test_bulk_semantic_json_batch_failure_falls_back_to_single_sessions(tmp_path):
    store = InMemoryCouchDBSourceStore()
    for index in range(5):
        _seed_session(store, raw_id=f"json-fallback-{index}")
    extractor = _BatchJsonThenSingleExtractor()
    writer = _FakeBulkWriter()
    dead_letter = tmp_path / "dead-letter.jsonl"

    report = run_couchdb_bulk_semantic_projection(
        ledger_path=tmp_path / "ledger.sqlite3",
        source_store=store,
        limit=5,
        project=PROJECT,
        provider=PROVIDER,
        max_sessions_per_call=5,
        dead_letter_jsonl=dead_letter,
        extractor=extractor,
        writer=writer,
    )

    assert report["status"] == "ok"
    assert report["projection"]["projected"] == 5
    assert report["projection"]["failed"] == 0
    assert report["projection"]["failure_reasons"] == {}
    assert report["semantic"]["llm_batches"] == 6
    assert report["semantic"]["fallback_single_session_batches"] == 5
    assert extractor.calls == [["s1", "s2", "s3", "s4", "s5"], ["s1"], ["s2"], ["s3"], ["s4"], ["s5"]]
    assert writer.calls == [["s1"], ["s2"], ["s3"], ["s4"], ["s5"]]
    assert not dead_letter.exists()


def test_bulk_semantic_value_batch_failure_falls_back_to_single_sessions(tmp_path):
    store = InMemoryCouchDBSourceStore()
    for index in range(5):
        _seed_session(store, raw_id=f"value-fallback-{index}")
    extractor = _BatchValueThenSingleExtractor()
    writer = _FakeBulkWriter()
    dead_letter = tmp_path / "dead-letter.jsonl"

    report = run_couchdb_bulk_semantic_projection(
        ledger_path=tmp_path / "ledger.sqlite3",
        source_store=store,
        limit=5,
        project=PROJECT,
        provider=PROVIDER,
        max_sessions_per_call=5,
        dead_letter_jsonl=dead_letter,
        extractor=extractor,
        writer=writer,
    )

    assert report["status"] == "ok"
    assert report["projection"]["projected"] == 5
    assert report["projection"]["failed"] == 0
    assert report["projection"]["failure_reasons"] == {}
    assert report["semantic"]["llm_batches"] == 6
    assert report["semantic"]["fallback_single_session_batches"] == 5
    assert extractor.calls == [["s1", "s2", "s3", "s4", "s5"], ["s1"], ["s2"], ["s3"], ["s4"], ["s5"]]
    assert writer.calls == [["s1"], ["s2"], ["s3"], ["s4"], ["s5"]]
    assert not dead_letter.exists()


def test_bulk_semantic_parse_accepts_aliases_and_rejects_private_output():
    parsed = parse_bulk_semantic_result(
        {
            "sessions": [
                {
                    "session_key": "s1",
                    "entities": [{"entity_name": "Neo4j", "entity_type": "Tool"}],
                    "relations": [],
                }
            ]
        }
    )
    assert parsed.sessions[0].entities[0].name == "Neo4j"
    assert parsed.sessions[0].entities[0].type == "Tool"

    with pytest.raises(ValueError):
        parse_bulk_semantic_result(
            {
                "sessions": [
                    {
                        "session_key": "s1",
                        "entities": [{"name": "/Users/example/private.txt", "type": "File"}],
                        "relations": [],
                    }
                ]
            }
        )


def test_openai_bulk_extractor_accepts_json_wrapped_in_prose():
    captured = {}

    def fake_post(url, *, headers, body, timeout):  # type: ignore[no-untyped-def]
        _ = (url, headers, timeout)
        captured.update(json.loads(body))
        return json.dumps(
            {
                "choices": [
                    {
                        "message": {
                            "content": 'Here is the JSON:\\n{"sessions":[{"session_key":"s1","entities":[{"name":"Graphiti","type":"Library","summary":""}],"relations":[]}]}',
                        }
                    }
                ]
            }
        )

    extractor = OpenAICompatibleBulkSemanticExtractor(
        base_url="http://example.test/v1",
        model="gemma-4-26b-a4b-it-maas",
        post_fn=fake_post,
    )
    result = extractor.extract([])

    assert result.sessions[0].entities[0].name == "Graphiti"
    assert "strict" not in captured["response_format"]["json_schema"]
    properties = captured["response_format"]["json_schema"]["schema"]["properties"]
    assert properties["sessions"]["items"]["properties"]["entities"]["minItems"] == 1


def test_openai_bulk_extractor_keeps_opencode_session_header():
    captured = {}

    def fake_post(url, *, headers, body, timeout):  # type: ignore[no-untyped-def]
        _ = (url, body, timeout)
        captured.update(headers)
        return json.dumps({"choices": [{"message": {"content": '{"sessions": []}'}}]})

    extractor = OpenAICompatibleBulkSemanticExtractor(
        base_url="https://opencode.ai/zen/go/v1",
        model="mimo-v2.6-flash",
        post_fn=fake_post,
    )
    extractor.extract([])

    # Pre-existing behaviour: the bulk semantic lane already carried the
    # OpenCode session id and an identifying User-Agent. Keep both.
    assert captured["x-opencode-session"] == "neurons-bulk-semantic"
    assert captured["User-Agent"] == "neurons-bulk-semantic/1.0"


@pytest.mark.parametrize(
    "status, expected_rc",
    [("ok", 0), ("already_running", 0), ("failed", 1), ("partial", 1)],
)
def test_main_exit_code_reflects_report_status(monkeypatch, status, expected_rc):

    monkeypatch.setenv("NEURON_TRIAL_MODE", "1")
    monkeypatch.setattr(cli, "_build_source_store", lambda **kwargs: object())
    monkeypatch.setattr(
        cli,
        "run_couchdb_bulk_semantic_projection",
        lambda **kwargs: {"schema_version": "x", "status": status, "raw_paths_printed": False},
    )
    assert cli.main([
        "--ledger", "/tmp/placeholder.sqlite", "--runtime-dir", "/tmp/rt",
        "--trial-neo4j-writer", "--full-input-policy-version", "policy-exit-code",
    ]) == expected_rc


def test_bulk_extractor_retries_empty_content_only_with_approved_free_model():
    calls: list[str] = []

    def fake_post(url, *, headers, body, timeout):  # type: ignore[no-untyped-def]
        _ = (url, headers, timeout)
        calls.append(json.loads(body)["model"])
        content = "" if len(calls) == 1 else '{"sessions": []}'
        return json.dumps({"choices": [{"message": {"content": content}}]})

    extractor = OpenAICompatibleBulkSemanticExtractor(
        base_url="https://opencode.ai/zen/go/v1",
        model="hy4-flash",
        post_fn=fake_post,
        fallback_models=("hy4-flash-free", "deepseek-v4.1-flash"),
    )
    result = extractor.extract([])

    assert result.sessions == ()
    assert calls == ["hy4-flash", "hy4-flash-free"]


def test_bulk_extractor_from_env_ignores_paid_fallback_models():
    extractor = OpenAICompatibleBulkSemanticExtractor.from_env(
        {
            "LLM_BRAIN_LLM_BASE_URL": "https://opencode.ai/zen/go/v1",
            "LLM_BRAIN_LLM_MODEL": "hy4-flash",
            "LLM_BRAIN_LLM_FALLBACK_MODELS": "deepseek-v4.1-flash,hy4-flash,hy4-flash-free",
        }
    )
    assert extractor._fallback_models == ("hy4-flash-free",)


def test_main_without_writer_fails_structured_before_external_state(monkeypatch, tmp_path, capsys):
    def _must_not_build(**kwargs):
        raise AssertionError("source store must not be built without a writer")

    monkeypatch.setattr(cli, "_build_source_store", _must_not_build)
    monkeypatch.delenv("NEURON_TRIAL_MODE", raising=False)
    ledger = tmp_path / "ledger.sqlite3"
    runtime = tmp_path / "runtime"
    rc = cli.main(["--ledger", str(ledger), "--runtime-dir", str(runtime)])
    report = json.loads(capsys.readouterr().err)
    assert rc == 1
    assert report["status"] == "failed"
    assert report["error_class"] == "RuntimeError"
    assert report["error_reason"] == "unknown_failure"
    assert report["failure_reasons"] == {report["error_reason"]: 1}
    assert report["raw_paths_printed"] is False
    assert not ledger.exists()
    assert not (runtime / "graph-project.lock").exists()


@pytest.mark.parametrize(
    "env, argv",
    [
        ({}, ["--trial-neo4j-writer", "--full-input-policy-version", "policy"]),
        ({"NEURON_TRIAL_MODE": "1"}, ["--trial-neo4j-writer"]),
    ],
)
def test_main_bad_trial_premise_fails_structured_before_external_state(
    monkeypatch, tmp_path, capsys, env, argv
):
    def _must_not_build(**kwargs):
        raise AssertionError("source store must not be built on an invalid trial premise")

    monkeypatch.setattr(cli, "_build_source_store", _must_not_build)
    monkeypatch.delenv("NEURON_TRIAL_MODE", raising=False)
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    ledger = tmp_path / "ledger.sqlite3"
    runtime = tmp_path / "runtime"
    rc = cli.main(["--ledger", str(ledger), "--runtime-dir", str(runtime), *argv])
    report = json.loads(capsys.readouterr().err)
    assert rc == 1
    assert report["status"] == "failed"
    assert report["error_class"] == "RuntimeError"
    assert report["error_reason"] == "unknown_failure"
    assert not ledger.exists()
    assert not (runtime / "graph-project.lock").exists()


class _ClosingSpyWriter:
    def __init__(self):
        self.closes = 0

    def close(self):
        self.closes += 1


def _lock_is_released(runtime_dir):
    handle, locked = cli._acquire_runtime_lock(runtime_dir)
    assert locked is None
    assert handle is not None
    cli._release_runtime_lock(handle)


def test_internal_writer_closed_and_lock_released_on_init_error(monkeypatch, tmp_path):
    class _InitError(RuntimeError):
        pass

    sentinel = _InitError("synthetic init failure")
    writer = _ClosingSpyWriter()

    def _raise(*args, **kwargs):
        raise sentinel

    monkeypatch.setenv("NEURON_TRIAL_MODE", "1")
    monkeypatch.setattr(cli, "resolve_trial_neo4j_config",
                        lambda: ("bolt://synthetic.invalid:7687", "neo4j", "synthetic-pw"))
    monkeypatch.setattr(cli, "Neo4jShadowWriter",
                        lambda uri, user, password: writer)
    monkeypatch.setattr(cli, "resolve_trial_pg_dsn", _raise)
    runtime = tmp_path / "runtime"
    with pytest.raises(_InitError) as exc_info:
        run_couchdb_bulk_semantic_projection(
            ledger_path=tmp_path / "ledger.sqlite3",
            source_store=object(),
            extractor=object(),
            limit=1,
            runtime_dir=runtime,
            full_input_policy_version="policy-init",
            use_trial_neo4j_writer=True,
        )
    assert exc_info.value is sentinel
    assert writer.closes == 1
    _lock_is_released(runtime)


def test_external_writer_keeps_ownership_and_lock_released_on_init_error(monkeypatch, tmp_path):
    class _InitError(RuntimeError):
        pass

    sentinel = _InitError("synthetic init failure")
    writer = _ClosingSpyWriter()

    def _raise(*args, **kwargs):
        raise sentinel

    monkeypatch.setenv("NEURON_TRIAL_MODE", "1")
    monkeypatch.setattr(cli, "resolve_trial_pg_dsn", _raise)
    runtime = tmp_path / "runtime"
    with pytest.raises(_InitError) as exc_info:
        run_couchdb_bulk_semantic_projection(
            ledger_path=tmp_path / "ledger.sqlite3",
            source_store=object(),
            extractor=object(),
            writer=writer,
            limit=1,
            runtime_dir=runtime,
            full_input_policy_version="policy-init",
        )
    assert exc_info.value is sentinel
    assert writer.closes == 0
    _lock_is_released(runtime)
