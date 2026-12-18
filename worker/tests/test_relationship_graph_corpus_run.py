"""Fake-only corpus runner tests; no service, network, LLM, or live database."""

from __future__ import annotations

import hashlib
import json
import os
import stat

import pytest

from agent_knowledge.couchdb_source.couchdb_http_store import CouchDBResponseTooLarge
from agent_knowledge.couchdb_source.document_model import (
    build_conversation_chunk_document,
    build_tool_evidence_bundle_document,
    build_transcript_session_document,
    sha256_hash,
)
from agent_knowledge.couchdb_source.source_store import InMemoryCouchDBSourceStore
from agent_knowledge.relationship_graph import corpus_run as corpus_module
from agent_knowledge.relationship_graph.corpus_couchdb import CouchDBCorpusLedger
from agent_knowledge.relationship_graph.corpus_run import CorpusRunFailure, main, run_corpus
from agent_knowledge.relationship_graph.corpus_sql import (
    LOCK_WRITER,
    SELECT_CHUNKS,
    SELECT_COMMITTED,
    SELECT_SESSIONS,
    SELECT_TOOL_EVENTS,
    SELECT_TURNS,
)
from agent_knowledge.relationship_graph.phase2 import Phase2RelationshipGraphWriteResult
from agent_knowledge.relationship_graph.schema import RelationshipGraphWriteResult
from agent_knowledge.session_memory.transcript_model import TranscriptChunk, TranscriptSession

TS0 = "2026-01-01T00:00:00Z"
TS1 = "2026-01-01T00:00:01Z"
TS2 = "2026-01-01T00:00:02Z"


def sha(value: str) -> str:
    return "sha256:" + hashlib.sha256(value.encode("utf-8")).hexdigest()


class FakeResult:
    def __init__(self, rows):
        self._rows = list(rows)

    def fetchall(self):
        return list(self._rows)

    def fetchone(self):
        return self._rows[0] if self._rows else None


class FakeLedgerConnection:
    def __init__(self, *, sessions=(), turns=(), events=(), chunks=()):
        self.sessions = [dict(row) for row in sessions]
        self.turns = [dict(row) for row in turns]
        self.events = [dict(row) for row in events]
        self.chunks = [dict(row) for row in chunks]
        self.queries: list[tuple[str, object]] = []
        self.read_only = False
        self.isolation_level = None
        self.closed = False

    def execute(self, sql, params=None):
        self.queries.append((sql, params))
        if sql == SELECT_SESSIONS:
            project = params["project"]
            rows = [row for row in self.sessions if project is None or row["project"] == project]
            rows.sort(key=lambda row: (row["project"], row["session_id_hash"]))
            limit = params["limit"]
            return FakeResult(rows if limit is None else rows[:limit])
        if sql == SELECT_TURNS:
            wanted = set(params[0])
            rows = [row for row in self.turns if row["session_id_hash"] in wanted]
            rows.sort(key=lambda row: (row["session_id_hash"], row["turn_index"], row["turn_id_hash"]))
            return FakeResult(rows)
        if sql == SELECT_TOOL_EVENTS:
            wanted = set(params[0])
            rows = [row for row in self.events if row["session_id_hash"] in wanted]
            rows.sort(key=lambda row: (row["session_id_hash"], row["event_index"]))
            return FakeResult(rows)
        if sql == SELECT_CHUNKS:
            project, providers, session_ids = params
            wanted = set(session_ids)
            provider_set = set(providers)
            rows = [
                row
                for row in self.chunks
                if row["project"] == project
                and row["provider"] in provider_set
                and row["session_id_hash"] in wanted
            ]
            rows.sort(
                key=lambda row: (
                    row["session_id_hash"],
                    row["turn_start_index"],
                    row["turn_end_index"],
                    row["part_index"],
                    row["chunk_id"],
                )
            )
            return FakeResult(rows)
        raise AssertionError("unexpected ledger SQL")

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.closed = True
        return False


class SharedGraphState:
    def __init__(self):
        self.sessions: dict[tuple[str, str], set[str]] = {}
        self.projects: dict[tuple[str, str], set[str]] = {}
        self.write_log: list[tuple[str, str]] = []

    def session_ids(self, project: str, version: str) -> set[str]:
        return set(self.sessions.get((project, version), set()))

    def project_ids(self, project: str, version: str) -> set[str]:
        return set(self.projects.get((project, version), set()))

    def all_session_ids(self) -> set[str]:
        return set().union(*self.sessions.values()) if self.sessions else set()

    def all_project_ids(self) -> set[str]:
        return set().union(*self.projects.values()) if self.projects else set()


class CommitCrash(RuntimeError):
    pass


class FakeGraphConnection:
    def __init__(self, shared: SharedGraphState | None = None, *, crash_commit: bool = False):
        self.shared = shared or SharedGraphState()
        self.crash_commit = crash_commit
        self.autocommit = False
        self.depth = 0
        self.journal: list[tuple[str, object]] = []
        self.closed = False
        self.queries: list[tuple[str, object]] = []

    def stage_write(self, kind: str, graph: object) -> None:
        self.journal.append((kind, graph))

    def execute(self, sql, params=None):
        self.queries.append((sql, params))
        if sql == LOCK_WRITER:
            return FakeResult([{"acquired": True}])
        if sql == SELECT_COMMITTED:
            project, version = params
            rows = [
                {"node_id": node_id, "label": "RgSession"}
                for node_id in sorted(self.shared.session_ids(project, version))
            ]
            rows += [
                {"node_id": node_id, "label": "RgProject"}
                for node_id in sorted(self.shared.project_ids(project, version))
            ]
            return FakeResult(rows)
        raise AssertionError("unexpected graph SQL")

    def transaction(self):
        return _FakeTransaction(self)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.closed = True
        return False


class _FakeTransaction:
    def __init__(self, conn: FakeGraphConnection):
        self.conn = conn
        self.mark = 0

    def __enter__(self):
        self.mark = len(self.conn.journal)
        self.conn.depth += 1
        return self.conn

    def __exit__(self, exc_type, exc, tb):
        self.conn.depth -= 1
        if exc_type is not None:
            del self.conn.journal[self.mark :]
            if self.conn.depth == 0:
                self.conn.journal.clear()
            return False
        if self.conn.depth == 0:
            if self.conn.crash_commit:
                self.conn.journal.clear()
                raise CommitCrash("synthetic commit crash")
            for kind, graph in self.conn.journal:
                if kind == "phase1":
                    scope = (graph.project, graph.version_key)
                    self.conn.shared.sessions.setdefault(scope, set()).add(graph.session_node_id)
                    self.conn.shared.write_log.append((kind, graph.session_node_id))
                else:
                    scope = (graph.project, graph.version_key)
                    project_nodes = [node for node in graph.nodes if node.label == "RgProject"]
                    for node in project_nodes:
                        self.conn.shared.projects.setdefault(scope, set()).add(node.node_id)
                        self.conn.shared.write_log.append((kind, node.node_id))
            self.conn.journal.clear()
        return False


class FakeStore:
    def __init__(self):
        self.phase1_calls = []
        self.phase2_calls = []

    def write_relationship_graph(self, graph, *, conn=None):
        self.phase1_calls.append(graph.session_node_id)
        conn.stage_write("phase1", graph)
        return RelationshipGraphWriteResult(
            project=graph.project,
            version_key=graph.version_key,
            session_node_id=graph.session_node_id,
            nodes_written=len(graph.nodes),
            edges_written=len(graph.edges),
        )

    def write_phase2_relationship_graph(self, graph, *, conn=None):
        self.phase2_calls.append(graph.version_key)
        conn.stage_write("phase2", graph)
        return Phase2RelationshipGraphWriteResult(
            project=graph.project,
            version_key=graph.version_key,
            nodes_written=len(graph.nodes),
            edges_written=len(graph.edges),
        )


def session_row(project: str, key: str) -> dict:
    return {
        "session_id_hash": sha(f"session:{project}:{key}"),
        "project": project,
        "provider": "claude",
        "started_at": TS0,
        "ended_at": TS2,
        "source_status": "source_locator_private_spool_only",
        "source_locator_hash": sha(f"locator:{project}:{key}"),
    }


def structural_rows(project: str, key: str) -> tuple[dict, list[dict], list[dict], list[dict]]:
    session = session_row(project, key)
    session_id = session["session_id_hash"]
    first_turn = sha(f"turn:{project}:{key}:0")
    second_turn = sha(f"turn:{project}:{key}:1")
    turns = [
        {
            "session_id_hash": session_id,
            "turn_id_hash": first_turn,
            "turn_index": 0,
            "role": "user",
            "observed_at": TS0,
        },
        {
            "session_id_hash": session_id,
            "turn_id_hash": second_turn,
            "turn_index": 1,
            "role": "assistant",
            "observed_at": TS1,
        },
    ]
    events = [
        {
            "session_id_hash": session_id,
            "turn_id_hash": first_turn,
            "tool_event_id_hash": sha(f"tool:{project}:{key}:0"),
            "event_index": 0,
            "tool_name": "Bash",
            "event_type": "call",
        }
    ]
    chunks = [
        {
            "session_id_hash": session_id,
            "provider": "claude",
            "project": project,
            "chunk_id": sha(f"chunk:{project}:{key}:0"),
            "turn_start_index": 0,
            "turn_end_index": 1,
            "part_index": 1,
            "part_count": 1,
            "char_start": 0,
            "char_end": 10,
        }
    ]
    return session, turns, events, chunks


def corpus_fixture(*specs: tuple[str, str]):
    sessions = []
    turns = []
    events = []
    chunks = []
    for project, key in specs:
        session, session_turns, session_events, session_chunks = structural_rows(project, key)
        sessions.append(session)
        turns.extend(session_turns)
        events.extend(session_events)
        chunks.extend(session_chunks)
    return FakeLedgerConnection(sessions=sessions, turns=turns, events=events, chunks=chunks)


def test_main_dry_run_uses_only_ledger_and_projects_both_phases(monkeypatch, capsys):
    ledger = corpus_fixture(("alpha-project", "one"))
    opened = []

    def fake_connect(dsn, **kwargs):
        opened.append(dsn)
        return ledger

    monkeypatch.setattr(corpus_module.psycopg, "connect", fake_connect)
    monkeypatch.setenv("NEURON_LEDGER_PG_DSN", "ledger-dsn")
    monkeypatch.delenv("NEURON_LBRAIN_PGVECTOR_DSN", raising=False)
    monkeypatch.delenv("LLM_BRAIN_PGVECTOR_DSN", raising=False)

    assert main(["--dry-run", "--project", "alpha-project"]) == 0
    output = capsys.readouterr().out.strip()
    result = json.loads(output)

    assert opened == ["ledger-dsn"]
    assert ledger.read_only is True
    assert ledger.isolation_level == corpus_module.IsolationLevel.REPEATABLE_READ
    assert result["mode"] == "dry_run"
    assert result["complete"] is True
    assert result["selected"] == result["processed"] == result["succeeded"] == 1
    assert result["failed"] == result["excluded"] == 0
    assert result["projected_nodes"] == 6
    assert result["projected_edges"] == 8
    assert result["phase2_projects"] == 1
    assert result["nodes_added"] == result["edges_added"] == 0
    sqls = [sql for sql, _params in ledger.queries]
    assert sqls == [SELECT_SESSIONS, SELECT_TURNS, SELECT_TOOL_EVENTS, SELECT_CHUNKS]
    forbidden_markers = [
        ledger.sessions[0]["session_id_hash"],
        ledger.sessions[0]["source_locator_hash"],
        "alpha-project",
        "/private/path",
        "raw transcript body",
        "ledger-dsn",
    ]
    assert all(marker not in output for marker in forbidden_markers)


def execute_fixture(ledger, *, batch_size=2, shared=None, limit=None):
    graph = FakeGraphConnection(shared)
    store = FakeStore()
    result = run_corpus(
        ledger,
        graph_conn=graph,
        store=store,
        batch_size=batch_size,
        limit=limit,
    )
    return result, graph, store


def test_execute_batch_failure_rolls_back_only_failed_session_and_keeps_other_project():
    ledger = corpus_fixture(
        ("alpha-project", "one"),
        ("alpha-project", "two"),
        ("beta-project", "three"),
    )
    shared = SharedGraphState()
    graph = FakeGraphConnection(shared)

    class SelectiveStore(FakeStore):
        def write_relationship_graph(self, graph_obj, *, conn=None):
            self.phase1_calls.append(graph_obj.session_node_id)
            conn.stage_write("phase1", graph_obj)
            if len(self.phase1_calls) == 2:
                raise RuntimeError("sensitive synthetic writer detail")
            return RelationshipGraphWriteResult(
                project=graph_obj.project,
                version_key=graph_obj.version_key,
                session_node_id=graph_obj.session_node_id,
                nodes_written=len(graph_obj.nodes),
                edges_written=len(graph_obj.edges),
            )

    store = SelectiveStore()
    result = run_corpus(ledger, graph_conn=graph, store=store, batch_size=2)

    assert result["selected"] == result["processed"] == 3
    assert result["succeeded"] == 2
    assert result["failed"] == 1
    assert result["excluded"] == 0
    assert result["phase2_projects"] == 1
    assert result["phase2_failed_projects"] == 1
    assert result["phase2_reused_projects"] == 0
    assert result["projected_nodes"] == 16
    assert result["projected_edges"] == 22
    assert result["nodes_added"] == 11
    assert result["edges_added"] == 15
    assert result["reasons"]["phase1_write"] == 1
    assert result["reasons"]["phase2_incomplete_input"] == 1
    assert result["reasons"]["result_keys_unavailable"] == 3
    assert result["complete"] is False
    assert len(shared.all_session_ids()) == 2
    assert len(shared.all_project_ids()) == 1
    assert len(store.phase2_calls) == 1
    assert sum(1 for sql, _params in graph.queries if sql == LOCK_WRITER) == 1
    committed_queries = [params for sql, params in graph.queries if sql == SELECT_COMMITTED]
    assert len(committed_queries) == 2
    assert {params[0] for params in committed_queries} == {"alpha-project", "beta-project"}
    assert "sensitive synthetic writer detail" not in json.dumps(result)


def test_resume_reuses_committed_rows_then_third_run_has_no_growth():
    specs = [("alpha-project", "one"), ("alpha-project", "two"), ("beta-project", "three")]
    ledger = corpus_fixture(*specs)
    shared = SharedGraphState()

    # Seed exactly the state left by test 2: first alpha and beta sessions plus beta Phase 2.
    first_graph = FakeGraphConnection(shared)

    class FailSecond(FakeStore):
        def write_relationship_graph(self, graph_obj, *, conn=None):
            self.phase1_calls.append(graph_obj.session_node_id)
            conn.stage_write("phase1", graph_obj)
            if len(self.phase1_calls) == 2:
                raise RuntimeError("sensitive synthetic writer detail")
            return RelationshipGraphWriteResult(
                project=graph_obj.project,
                version_key=graph_obj.version_key,
                session_node_id=graph_obj.session_node_id,
                nodes_written=len(graph_obj.nodes),
                edges_written=len(graph_obj.edges),
            )
    run_corpus(ledger, graph_conn=first_graph, store=FailSecond(), batch_size=2)
    assert len(shared.all_session_ids()) == 2
    assert len(shared.all_project_ids()) == 1

    second_graph = FakeGraphConnection(shared)
    second_store = FakeStore()
    second = run_corpus(ledger, graph_conn=second_graph, store=second_store, batch_size=1)
    assert second["complete"] is True
    assert second["succeeded"] == 3
    assert second["failed"] == 0
    assert second["reused_sessions"] == 2
    assert second["phase2_projects"] == 2
    assert second["phase2_reused_projects"] == 1
    assert len(second_store.phase1_calls) == 1
    assert len(second_store.phase2_calls) == 1
    assert second["nodes_added"] == 6
    assert second["edges_added"] == 9

    third_graph = FakeGraphConnection(shared)
    third_store = FakeStore()
    third = run_corpus(ledger, graph_conn=third_graph, store=third_store, batch_size=3)
    assert third["complete"] is True
    assert third["succeeded"] == 3
    assert third["reused_sessions"] == 3
    assert third["phase2_projects"] == 2
    assert third["phase2_reused_projects"] == 2
    assert third["nodes_added"] == third["edges_added"] == 0
    assert third_store.phase1_calls == []
    assert third_store.phase2_calls == []


def test_changed_structure_or_limit_is_a_new_generation_without_old_reuse():
    ledger = corpus_fixture(("alpha-project", "one"), ("alpha-project", "two"))
    shared = SharedGraphState()
    first, _graph, _store = execute_fixture(ledger, shared=shared, limit=1, batch_size=2)
    assert first["selected"] == 1
    assert first["nodes_added"] == 6

    wider = run_corpus(
        ledger,
        graph_conn=FakeGraphConnection(shared),
        store=FakeStore(),
        limit=2,
        batch_size=2,
    )
    assert wider["selected"] == 2
    assert wider["reused_sessions"] == 0
    assert wider["nodes_added"] == 11

    changed = corpus_fixture(("alpha-project", "one"), ("alpha-project", "two"))
    changed.turns[0]["observed_at"] = "2026-01-01T00:00:03Z"
    rerun = run_corpus(
        changed,
        graph_conn=FakeGraphConnection(shared),
        store=FakeStore(),
        limit=2,
        batch_size=2,
    )
    assert rerun["reused_sessions"] == 0
    assert rerun["nodes_added"] == 11


def test_invalid_project_missing_structure_and_bad_input_have_fixed_sanitized_reasons(capsys):
    valid_missing = session_row("alpha-project", "missing")
    duplicate_session, turns, events, chunks = structural_rows("beta-project", "duplicate")
    duplicate_event = dict(events[0])
    duplicate_event["tool_event_id_hash"] = sha("duplicate-tool-copy")
    events.append(duplicate_event)
    invalid_project_session = session_row("unscoped", "invalid")
    ledger = FakeLedgerConnection(
        sessions=[valid_missing, duplicate_session, invalid_project_session],
        turns=turns,
        events=events,
        chunks=chunks,
    )

    result = run_corpus(ledger, batch_size=10)
    assert result["selected"] == result["processed"] == 3
    assert result["excluded"] == 2
    assert result["failed"] == 1
    assert result["succeeded"] == 0
    assert result["reasons"]["unapproved_project"] == 1
    assert result["reasons"]["missing_structure"] == 1
    assert result["reasons"]["phase1_extract"] == 1
    assert result["complete"] is False
    encoded = json.dumps(result)
    assert valid_missing["session_id_hash"] not in encoded
    assert "beta-project" not in encoded
    assert "unscoped" not in encoded

    capsys.readouterr()
    assert main(["--project", "alpha-project"]) == 2
    invalid_output = capsys.readouterr().out
    invalid = json.loads(invalid_output)
    assert invalid["reasons"] == {"invalid_arguments": 1}
    assert "--project" not in invalid_output
    assert "alpha-project" not in invalid_output
    assert "usage:" not in invalid_output


def test_status_file_is_atomic_safe_and_commit_crash_does_not_advance_progress(tmp_path, monkeypatch, capsys):
    ledger = corpus_fixture(("alpha-project", "one"))
    crashing_graph = FakeGraphConnection(crash_commit=True)
    with pytest.raises(CorpusRunFailure) as caught:
        run_corpus(ledger, graph_conn=crashing_graph, store=FakeStore(), batch_size=1)
    partial = caught.value.result
    assert partial["processed"] == partial["succeeded"] == partial["failed"] == 0
    assert partial["nodes_added"] == partial["edges_added"] == 0

    status_path = tmp_path / "status.json"
    opened = []

    def fake_connect(dsn, **kwargs):
        opened.append(dsn)
        return ledger if dsn == "ledger-dsn" else FakeGraphConnection()

    monkeypatch.setattr(corpus_module.psycopg, "connect", fake_connect)
    monkeypatch.setattr(corpus_module, "PgPiStore", lambda *, graph: FakeStore())
    monkeypatch.setenv("NEURON_LEDGER_PG_DSN", "ledger-dsn")
    monkeypatch.setenv("NEURON_LBRAIN_PGVECTOR_DSN", "graph-dsn")
    assert main(["--execute", "--batch-size", "1", "--status-file", str(status_path)]) == 0
    stdout = capsys.readouterr().out
    assert status_path.exists()
    mode = stat.S_IMODE(os.stat(status_path).st_mode)
    assert mode == 0o600
    status_text = status_path.read_text(encoding="utf-8")
    status = json.loads(status_text)
    assert status["complete"] is True
    combined = stdout + status_text
    assert "alpha-project" not in combined
    assert "ledger-dsn" not in combined
    assert "graph-dsn" not in combined
    assert str(tmp_path) not in combined
    assert ledger.sessions[0]["session_id_hash"] not in combined
    assert not list(tmp_path.glob("*.tmp"))


def test_inconsistent_phase2_marker_fails_closed_before_any_phase1_write():
    ledger = corpus_fixture(("alpha-project", "one"), ("alpha-project", "two"))
    shared = SharedGraphState()
    first = run_corpus(
        ledger,
        graph_conn=FakeGraphConnection(shared),
        store=FakeStore(),
        batch_size=2,
    )
    assert first["complete"] is True
    scope = next(iter(shared.projects))
    missing_session = sorted(shared.sessions[scope])[0]
    shared.sessions[scope].remove(missing_session)

    graph = FakeGraphConnection(shared)
    store = FakeStore()
    result = run_corpus(ledger, graph_conn=graph, store=store, batch_size=1)

    assert store.phase1_calls == []
    assert store.phase2_calls == []
    assert result["reused_sessions"] == 1
    assert result["failed"] == 1
    assert result["reasons"]["phase2_marker_inconsistent"] == 2
    assert result["phase2_failed_projects"] == 1
    assert result["complete"] is False


def test_phase2_write_failure_keeps_phase1_committed_and_is_project_level_failure():
    ledger = corpus_fixture(("alpha-project", "one"))
    shared = SharedGraphState()

    class FailPhase2Store(FakeStore):
        def write_phase2_relationship_graph(self, graph, *, conn=None):
            conn.stage_write("phase2", graph)
            raise RuntimeError("sensitive phase2 writer detail")

    result = run_corpus(
        ledger,
        graph_conn=FakeGraphConnection(shared),
        store=FailPhase2Store(),
        batch_size=1,
    )

    assert result["succeeded"] == 1
    assert result["failed"] == 0
    assert result["nodes_added"] == 5
    assert result["edges_added"] == 7
    assert result["phase2_projects"] == 0
    assert result["phase2_failed_projects"] == 1
    assert result["reasons"]["phase2_write"] == 1
    assert result["complete"] is False
    assert len(shared.all_session_ids()) == 1
    assert shared.all_project_ids() == set()
    assert "sensitive phase2 writer detail" not in json.dumps(result)


def _couch_chunk_body(session_hash: str, label: str) -> str:
    return "\n".join(
        [
            f"session_id_hash: {session_hash}",
            "turn_start_index: 1",
            "",
            f"user: prompt {label}",
            "",
            f"assistant: response {label}",
        ]
    )


def _couch_store(
    *specs: tuple[str, str],
    include_bundle: bool = True,
    broken_keys: frozenset[str] = frozenset(),
) -> InMemoryCouchDBSourceStore:
    store = InMemoryCouchDBSourceStore()
    for project, key in specs:
        session_hash = sha(f"couch:{project}:{key}")
        store.put(
            build_transcript_session_document(
                session=TranscriptSession(
                    session_id_hash=session_hash,
                    provider="claude",
                    project=project,
                    started_at=TS0,
                    ended_at=TS2,
                    source_status="source_locator_private_spool_only",
                    source_locator_hash=sha(f"locator:{project}:{key}"),
                    observed_at_start=TS0,
                    observed_at_end=TS2,
                    source_hash=sha(f"revision:{project}:{key}"),
                )
            )
        )
        if key in broken_keys:
            continue
        body = _couch_chunk_body(session_hash, key)
        store.put(
            build_conversation_chunk_document(
                chunk=TranscriptChunk.from_text(
                    chunk_id=f"chunk-{key}",
                    session_id_hash=session_hash,
                    provider="claude",
                    project=project,
                    turn_start_index=1,
                    turn_end_index=2,
                    text=body,
                    observed_at_start=TS0,
                    observed_at_end=TS2,
                )
            )
        )
        if include_bundle:
            store.put(
                build_tool_evidence_bundle_document(
                    session_id_hash=session_hash,
                    provider="claude",
                    project=project,
                    part_index=1,
                    part_count=1,
                    evidence_index_start=1,
                    evidence_index_end=1,
                    record_content_hashes=[sha(f"evidence:{project}:{key}")],
                    body=(
                        "### 1 test/passed\n"
                        "- tool: Bash\n"
                        "- command: pytest -q\n"
                        "- result: 1 passed\n"
                    ),
                    observed_at_start=TS1,
                    source_locator_hash=sha(f"evidence-locator:{project}:{key}"),
                )
            )
    return store


class _TrackingCouchStore:
    def __init__(
        self,
        inner: InMemoryCouchDBSourceStore,
        *,
        oversized_doc_id: str = "",
        spool_body: str = "",
    ) -> None:
        self.inner = inner
        self.oversized_doc_id = oversized_doc_id
        self.spool_body = spool_body
        self.range_calls: list[dict] = []
        self.spool_calls: list[str] = []
        self.writes: list[str] = []
        self.legacy_scan_calls = 0

    def list_all_docs_range(self, **kwargs):
        self.range_calls.append(kwargs)
        return self.inner.list_all_docs_range(**kwargs)

    def get(self, doc_id: str):
        if doc_id == self.oversized_doc_id:
            raise CouchDBResponseTooLarge("synthetic oversized document")
        return self.inner.get(doc_id)

    def get_document_spooled(self, doc_id: str, *, max_response_bytes: int | None = None):
        self.spool_calls.append(doc_id)
        return self.inner.get(doc_id)

    def open_document_spool(self, doc_id: str, *, expected_hash: str = ""):
        self.spool_calls.append(doc_id)
        body = _FakeSpoolBody(self.spool_body)
        if expected_hash and expected_hash != "sha256:" + body.digest:
            raise AssertionError("spool hash mismatch")
        return body

    def iter_by_type(self, *args, **kwargs):
        self.legacy_scan_calls += 1
        raise AssertionError("broad Mango scan is forbidden")

    def find_by_type(self, *args, **kwargs):
        self.legacy_scan_calls += 1
        raise AssertionError("broad Mango scan is forbidden")

    def find_by_session(self, *args, **kwargs):
        self.legacy_scan_calls += 1
        raise AssertionError("broad Mango scan is forbidden")

    def put(self, document):
        self.writes.append("put")
        raise AssertionError("CouchDB write is forbidden")

    def put_if_absent(self, document):
        self.writes.append("put_if_absent")
        raise AssertionError("CouchDB write is forbidden")

    def delete(self, doc_id):
        self.writes.append("delete")
        raise AssertionError("CouchDB write is forbidden")

    def __getattr__(self, name):
        return getattr(self.inner, name)


class _FakeSpoolBody:
    def __init__(self, text: str) -> None:
        self._data = text.encode("utf-8")
        self.byte_length = len(self._data)
        self.digest = hashlib.sha256(self._data).hexdigest()
        self.closed = False

    def iter_bytes(self, size: int):
        for start in range(0, len(self._data), size):
            yield self._data[start : start + size]

    def close(self, *, retain: bool = False) -> None:
        self.closed = True


def test_couchdb_source_selection_is_exact_ranged_deterministic_and_bounded():
    store = _TrackingCouchStore(
        _couch_store(("alpha-project", "two"), ("beta-project", "one"), ("alpha-project", "one"))
    )
    ledger = CouchDBCorpusLedger(store)

    result = run_corpus(ledger, batch_size=1)

    assert result["complete"] is True
    assert result["selected"] == result["processed"] == result["succeeded"] == 3
    assert result["failed"] == result["excluded"] == 0
    assert ledger.session_order == tuple(sorted(ledger.session_order))
    assert ledger.queries[0] == SELECT_SESSIONS
    assert store.range_calls
    assert store.legacy_scan_calls == 0
    assert store.writes == []
    assert all(call["startkey"] and call["endkey"] for call in store.range_calls)

    limited_store = _TrackingCouchStore(store.inner)
    limited_ledger = CouchDBCorpusLedger(limited_store, project="beta-project", limit=1)
    limited = run_corpus(limited_ledger, project="beta-project", limit=1, batch_size=1)
    assert limited["selected"] == 1
    assert len(limited_ledger.session_order) == 1
    assert limited["complete"] is True
    assert limited_store.legacy_scan_calls == 0
    assert limited_store.writes == []


def test_couchdb_source_uses_spool_for_oversized_chunk_without_writes():
    inner = _couch_store(("alpha-project", "streamed"))
    chunk_doc = next(
        doc
        for doc in inner._docs.values()
        if doc.get("doc_type") == "conversation_chunk"
        and doc.get("session_id_hash") == sha("couch:alpha-project:streamed")
    )
    store = _TrackingCouchStore(
        inner,
        oversized_doc_id=str(chunk_doc["_id"]),
        spool_body=str(chunk_doc["body"]),
    )
    ledger = CouchDBCorpusLedger(store)

    result = run_corpus(ledger, batch_size=1)

    assert result["complete"] is True
    assert result["succeeded"] == 1
    assert store.spool_calls == [str(chunk_doc["_id"])]
    assert store.range_calls
    assert store.legacy_scan_calls == 0
    assert store.writes == []
    encoded = json.dumps(result)
    assert str(chunk_doc["body"]) not in encoded
    assert chunk_doc["session_id_hash"] not in encoded


def test_couchdb_source_isolates_broken_session_and_keeps_safe_state():
    store = _TrackingCouchStore(
        _couch_store(
            ("alpha-project", "good"),
            ("alpha-project", "broken8"),
            broken_keys=frozenset({"broken8"}),
        )
    )
    ledger = CouchDBCorpusLedger(store)

    result = run_corpus(ledger, batch_size=1)

    assert result["selected"] == 2
    assert result["processed"] == 2
    assert result["succeeded"] == 1
    assert result["excluded"] == 1
    assert result["failed"] == 0
    assert result["reasons"]["conversation_chunks_missing"] == 1
    assert result["complete"] is True
    assert store.writes == []
    encoded = json.dumps(result)
    assert "prompt good" not in encoded
    assert sha("couch:alpha-project:good") not in encoded
    assert sha("couch:alpha-project:broken8") not in encoded


def test_couchdb_source_execute_is_idempotent_and_does_not_write_couchdb():
    inner = _couch_store(("alpha-project", "resume"))
    store = _TrackingCouchStore(inner)
    shared = SharedGraphState()

    first_store = FakeStore()
    first = run_corpus(
        CouchDBCorpusLedger(store),
        graph_conn=FakeGraphConnection(shared),
        store=first_store,
        batch_size=1,
    )
    second_store = FakeStore()
    second = run_corpus(
        CouchDBCorpusLedger(_TrackingCouchStore(inner)),
        graph_conn=FakeGraphConnection(shared),
        store=second_store,
        batch_size=1,
    )

    assert first["complete"] is True
    assert first["nodes_added"] > 0
    assert second["complete"] is True
    assert second["reused_sessions"] == 1
    assert second["phase2_reused_projects"] == 1
    assert second["nodes_added"] == second["edges_added"] == 0
    assert second_store.phase1_calls == second_store.phase2_calls == []
    assert store.writes == []


def test_main_couchdb_dry_run_needs_no_ledger_dsn_and_writes_atomic_status(
    tmp_path, monkeypatch, capsys
):
    inner = _couch_store(("alpha-project", "cli"))
    store = _TrackingCouchStore(inner)
    captured: list[tuple[str, str, str]] = []

    def fake_store(*, base_url: str, db: str, auth_header: str = ""):
        captured.append((base_url, db, auth_header))
        return store

    def forbidden_connect(*args, **kwargs):
        raise AssertionError("pg ledger must not be opened")

    monkeypatch.setattr(corpus_module, "CouchDBHttpSourceStore", fake_store)
    monkeypatch.setattr(corpus_module.psycopg, "connect", forbidden_connect)
    monkeypatch.setenv("COUCHDB_URL", "http://couch.invalid:5984")
    monkeypatch.setenv("COUCHDB_DB", "transcript_source")
    monkeypatch.delenv("COUCHDB_USER", raising=False)
    monkeypatch.delenv("COUCHDB_PASSWORD", raising=False)
    monkeypatch.delenv("NEURON_LEDGER_PG_DSN", raising=False)

    status_path = tmp_path / "status.json"
    assert (
        main(
            [
                "--dry-run",
                "--source",
                "CouchDB",
                "--project",
                "alpha-project",
                "--status-file",
                str(status_path),
            ]
        )
        == 0
    )

    result = json.loads(capsys.readouterr().out)
    status_text = status_path.read_text(encoding="utf-8")
    assert result["complete"] is True
    assert result["selected"] == result["succeeded"] == 1
    assert json.loads(status_text)["complete"] is True
    assert stat.S_IMODE(os.stat(status_path).st_mode) == 0o600
    assert captured == [("http://couch.invalid:5984", "transcript_source", "")]
    assert store.writes == [] and store.legacy_scan_calls == 0
    combined = result | json.loads(status_text)
    assert "alpha-project" not in json.dumps(combined)
    assert sha("couch:alpha-project:cli") not in json.dumps(combined)
    assert "http://couch.invalid:5984" not in json.dumps(combined)
