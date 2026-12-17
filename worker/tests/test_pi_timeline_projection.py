"""Pi timeline store + CouchDB backfill orchestration tests; no live services."""

from __future__ import annotations

import hashlib
from dataclasses import replace
from types import SimpleNamespace

import pytest

from agent_knowledge.couchdb_source.document_model import (
    build_conversation_chunk_document,
    build_transcript_session_document,
)
from agent_knowledge.couchdb_source.source_store import InMemoryCouchDBSourceStore
from agent_knowledge.public_safe_util import ensure_public_safe
from agent_knowledge.session_memory.transcript_model import TranscriptChunk, TranscriptSession
from agent_knowledge.llm_brain_core.pi_compact import couchdb_backfill
from agent_knowledge.llm_brain_core.pi_compact.couchdb_feed import (
    EXCLUSION_CLASSIFICATIONS,
    EXCLUSION_EMPTY_PROJECT,
    EXCLUSION_NO_USER_TURN,
    EXCLUSION_ROLE_STRUCTURE_MISSING,
    EXCLUSION_SOURCE_UNRESOLVED,
    EXCLUSION_STATUS,
    CouchSessionCandidate,
    FeedCursor,
    FeedExclusion,
    FeedSelection,
    ParsedTurn,
)
from agent_knowledge.llm_brain_core.pi_compact.models import PiGraphAction
from agent_knowledge.llm_brain_core.pi_compact.neo4j_store import (
    _ATTACH_TIMELINE_FACTS,
    _EVENT_FACT_SUPPORT_ROWS,
    _TIMELINE_EVENT_IDENTITIES,
    _TIMELINE_SCOPE,
    _TIMELINE_SUPPORT_IDS,
    PiNeo4jStore,
    PiStoreError,
)
from agent_knowledge.llm_brain_core.pi_compact.timeline import (
    SessionTimeline,
    TimelineEvent,
    _source_work_events,
    _work_text,
    _tool_events,
    stable_event_id,
)


def _hash(label: str) -> str:
    return "sha256:" + hashlib.sha256(label.encode("utf-8")).hexdigest()


_SESSION = _hash("session")
_PROJECT = "neurons"
_CONTENT = _hash("content")
_VERSION = _hash("version")
_GENERATION = 1


class _Result:
    def __init__(self, rows: list[dict]) -> None:
        self._rows = rows

    def single(self):
        return self._rows[0] if self._rows else None

    def __iter__(self):
        return iter(self._rows)


class _Tx:
    def __init__(self, driver: "_FakeDriver") -> None:
        self._driver = driver

    def run(self, cypher: str, params: dict | None = None) -> _Result:
        self._driver.calls.append((cypher, dict(params or {})))
        return _Result(self._driver.response(cypher, dict(params or {})))


class _Session:
    def __init__(self, driver: "_FakeDriver") -> None:
        self._driver = driver

    def __enter__(self) -> "_Session":
        return self

    def __exit__(self, *args: object) -> bool:
        return False

    def execute_write(self, fn, *args):
        return fn(_Tx(self._driver), *args)

    def execute_read(self, fn, *args):
        return fn(_Tx(self._driver), *args)


class _FakeDriver:
    def __init__(self, *, current: int = 0, events: tuple[dict, ...] = ()) -> None:
        self.current = current
        self.events = list(events)
        self.witnesses: dict[tuple[str, str], dict] = {}
        self.calls: list[tuple[str, dict]] = []

    def session(self, **kwargs):
        return _Session(self)

    def response(self, cypher: str, params: dict | None = None) -> list[dict]:
        params = params or {}
        scope = {"project": _PROJECT, "version_key": _VERSION, "generation": _GENERATION, "session_id_hash": _SESSION}
        if "SHOW CONSTRAINTS" in cypher:
            return [{"session_count": 1, "event_count": 1, "timeline_fence_count": 1, "event_fence_count": 1,
                     "operation_count": 1, "fence_count": 1, "fact_count": 1, "entity_count": 1}]
        if "SHOW INDEXES" in cypher:
            return [{"session_count": 1, "event_count": 1, "timeline_fence_count": 1, "event_fence_count": 1,
                     "operation_count": 1, "operation_fence_count": 1, "fact_count": 1, "entity_count": 1,
                     "support_count": 1, "support_fence_count": 1}]
        if "ON CREATE SET l.binding=$binding" in cypher:
            key = (str(params.get("project") or ""), str(params.get("key") or ""))
            witness = self.witnesses.get(key)
            if witness is None:
                witness = {"binding": str(params.get("binding") or ""), "outcome": "open"}
                self.witnesses[key] = witness
            return [{"binding": witness["binding"], "outcome": witness["outcome"]}]
        if "SET l.outcome=$outcome" in cypher:
            key = (str(params.get("project") or ""), str(params.get("key") or ""))
            witness = self.witnesses.get(key)
            if (witness is not None and witness["binding"] == str(params.get("binding") or "")
                    and witness["outcome"] == "open"):
                witness["outcome"] = str(params.get("outcome") or "")
                return [{"updated": 1}]
            return [{"updated": 0}]
        if "RETURN l.serial AS serial" in cypher:
            return [{"serial": 1}]
        if "AS invalid" in cypher:
            return [{"invalid": 0}]
        if "RETURN s AS session, e AS event, n AS next_event" in cypher:
            return [{"session": scope, "event": None, "next_event": None}]
        if "RETURN count(s) AS current" in cypher:
            return [{"current": self.current}]
        if "RETURN e AS event" in cypher:
            return [{"event": {**event, "version_key": _VERSION, "generation": _GENERATION}, "session": scope} for event in self.events]
        return []


def test_work_text_redacts_quoted_windows_path_with_spaces() -> None:
    redacted = _work_text(r'type "C:\Users\me\My Documents\secret.txt"')

    assert redacted == "type [redacted_path]"
    assert "Documents" not in redacted
    assert "secret.txt" not in redacted


def test_work_text_redacts_single_quoted_windows_path_with_spaces() -> None:
    redacted = _work_text(r"open 'D:\My Docs\a.txt'")

    assert redacted == "open [redacted_path]"
    assert "Docs" not in redacted


def test_work_text_redacts_drive_path_glued_to_a_letter() -> None:
    redacted = _work_text(r"xC:\Users\me\secret.txt")

    assert redacted == "x[redacted_path]"
    assert "secret.txt" not in redacted
    ensure_public_safe({"command_summary": redacted}, "test.work_text")

def test_bundle_work_events_do_not_borrow_bundle_start_as_exact_time() -> None:
    body = (
        "### 1 test/passed\n"
        "- tool: shell\n"
        "- command: pytest -q\n"
        "- result: 1 passed\n"
        "### 2 test/passed\n"
        "- tool: shell\n"
        "- command: pytest -q\n"
        "- observed_at: 2026-01-01T00:10:00Z\n"
        "- result: 1 passed\n"
    )
    bundles = [
        {
            "session_id_hash": _SESSION,
            "observed_at_start": "2026-01-01T00:00:00Z",
            "body": body,
        }
    ]

    events, gaps = _tool_events(
        project=_PROJECT, provider="codex", session_id_hash=_SESSION, bundles=bundles
    )

    assert gaps == []
    by_ordinal = {event.ordinal: event for event in events}
    assert by_ordinal[1].observed_at is None
    assert by_ordinal[1].timestamp_quality == "missing"
    assert by_ordinal[2].observed_at == "2026-01-01T00:10:00Z"
    assert by_ordinal[2].timestamp_quality == "exact_turn_ts"


def test_query_event_candidates_applies_as_of_before_limit() -> None:
    driver = _FakeDriver(current=1)
    store = PiNeo4jStore(driver=driver, read_allowlist=(_PROJECT,))

    result = store.query_event_candidates(
        _PROJECT,
        "",
        version_key=_VERSION,
        generation=_GENERATION,
        as_of="2026-01-01T00:00:00Z",
    )

    assert result == ()
    [(cypher, params)] = [
        (call_cypher, call_params)
        for call_cypher, call_params in driver.calls
        if "RETURN e AS event" in call_cypher
    ]
    assert params["as_of"] == "2026-01-01T00:00:00Z"
    assert cypher.index("e.observed_at <=") < cypher.index("LIMIT $limit")


def _timeline() -> SessionTimeline:
    prompt = TimelineEvent(
        event_id=stable_event_id(
            project=_PROJECT,
            session_id_hash=_SESSION,
            role="prompt",
            ordinal=1,
            content_hash=_CONTENT,
        ),
        session_id_hash=_SESSION,
        project=_PROJECT,
        provider="codex",
        role="prompt",
        ordinal=1,
        observed_at=None,
        timestamp_quality="missing",
        content_hash=_CONTENT,
    )
    response = TimelineEvent(
        event_id=stable_event_id(
            project=_PROJECT,
            session_id_hash=_SESSION,
            role="response",
            ordinal=2,
            content_hash=_CONTENT,
        ),
        session_id_hash=_SESSION,
        project=_PROJECT,
        provider="codex",
        role="response",
        ordinal=2,
        observed_at=None,
        timestamp_quality="missing",
        content_hash=_CONTENT,
    )
    work = TimelineEvent(
        event_id=stable_event_id(
            project=_PROJECT,
            session_id_hash=_SESSION,
            role="work",
            ordinal=1,
            content_hash=_CONTENT,
        ),
        session_id_hash=_SESSION,
        project=_PROJECT,
        provider="codex",
        role="work",
        ordinal=1,
        observed_at=None,
        timestamp_quality="missing",
        content_hash=_CONTENT,
        work_kind="test",
        tool_name="shell",
        outcome="failed",
        command_summary="pytest -q",
        summary="3 failed",
        search_text="test failed shell pytest -q 3 failed",
    )
    return SessionTimeline(
        project=_PROJECT,
        provider="codex",
        session_id_hash=_SESSION,
        source_hash=_hash("source"),
        source_locator_hash=_hash("locator"),
        observed_at_start="2026-01-01T00:00:00Z",
        observed_at_end="2026-01-01T00:10:00Z",
        events=(prompt, response, work),
    )


def _ticket(phase: str) -> PiGraphAction:
    return PiGraphAction(
        project=_PROJECT, version_key=_VERSION, generation=_GENERATION,
        session_id_hash=_SESSION, window_id=_hash("window"), operation_id=_hash("operation"),
        phase=phase, action_id="sha256:" + "9" * 64, owner="worker-1", lease_epoch=1,
    )


class _TicketPg:
    def verify_pi_action_ticket(self, ticket) -> bool:
        return True


def test_stage_timeline_writes_structural_nodes_and_next_pairs() -> None:
    driver = _FakeDriver()
    store = PiNeo4jStore(driver=driver)

    store.stage_session_timeline(_timeline(), version_key=_VERSION, generation=_GENERATION,
                                 pg=_TicketPg(), ticket=_ticket("timeline_stage"))

    labels = " ".join(cypher for cypher, _ in driver.calls)
    assert "PiSession" in labels
    assert "PiEvent" in labels
    assert "NEXT" in labels
    stage_call = next(call for call in driver.calls if "UNWIND $events" in call[0])
    params = stage_call[1]
    assert len(params["events"]) == 3
    assert all("redacted_text" not in event for event in params["events"])
    assert params["pairs"] == [[_timeline().events[0].event_id, _timeline().events[1].event_id]]


def test_promote_timeline_runs_fact_attachment() -> None:
    driver = _FakeDriver()
    store = PiNeo4jStore(driver=driver)

    store.promote_session_timeline(_PROJECT, _SESSION, version_key=_VERSION, generation=_GENERATION,
                                   pg=_TicketPg(), ticket=_ticket("timeline_promote"))

    cyphers = [cypher for cypher, _ in driver.calls]
    assert any("SET s.status='PROMOTED'" in cypher for cypher in cyphers)
    assert any("PiSupport" in cypher and "PiFact" in cypher for cypher in cyphers)


def test_session_timeline_current_short_circuits() -> None:
    store = PiNeo4jStore(driver=_FakeDriver(current=1))

    assert store.session_timeline_is_current(_PROJECT, _SESSION, _hash("source"), version_key=_VERSION, generation=_GENERATION) is True


def test_query_event_candidates_parses_structural_rows() -> None:
    event = {
        "event_id": _hash("event"),
        "project": _PROJECT,
        "session_id_hash": _SESSION,
        "provider": "codex",
        "role": "work",
        "ordinal": 2,
        "observed_at": "2026-01-01T00:05:00Z",
        "timestamp_quality": "exact_turn_ts",
        "content_hash": _CONTENT,
        "work_kind": "edit",
        "tool_name": "apply_patch",
        "outcome": "ok",
        "command_summary": "edited worker.py",
        "summary": "edit applied",
        "fact_ids": [],
        "fact_texts": [],
    }
    driver = _FakeDriver(events=(event,))
    store = PiNeo4jStore(driver=driver, read_allowlist=(_PROJECT,))

    rows = store.query_event_candidates(
        _PROJECT, "edit", limit=5, session_id_hash=_SESSION, version_key=_VERSION, generation=_GENERATION
    )

    assert len(rows) == 1
    assert rows[0].role == "work"
    assert rows[0].fact_texts == ()
    query_call = next(call for call in driver.calls if "RETURN e AS event" in call[0])
    assert query_call[1]["session_filter"] == _SESSION


def _candidate(session_label: str = "session") -> CouchSessionCandidate:
    session_hash = _hash(session_label)
    source_label = "source" if session_label == "session" else "source:" + session_label
    locator_label = "locator" if session_label == "session" else "locator:" + session_label
    turns = (
        ParsedTurn(
            ordinal=1,
            role="user",
            redacted_text="hello",
            observed_at=None,
            timestamp_quality="missing",
            part_index=1,
            part_count=1,
            chunk_id="chunk_1",
            chunk_body_hash=_CONTENT,
        ),
        ParsedTurn(
            ordinal=2,
            role="assistant",
            redacted_text="hi",
            observed_at=None,
            timestamp_quality="missing",
            part_index=1,
            part_count=1,
            chunk_id="chunk_1",
            chunk_body_hash=_CONTENT,
        ),
    )
    return CouchSessionCandidate(
        project=_PROJECT,
        provider="codex",
        session_id_hash=session_hash,
        source_hash=_hash(source_label),
        source_locator_hash=_hash(locator_label),
        session_doc_id="transcript_session:" + session_hash,
        observed_at_start="2026-01-01T00:00:00Z",
        observed_at_end="2026-01-01T00:10:00Z",
        turns=turns,
    )


class _TimelineStore:
    def __init__(self, *, current: bool = False, fail: bool = False) -> None:
        self.current = current
        self.fail = fail
        self.staged = 0
        self.promoted = 0

    def session_timeline_is_current(self, *args, **kwargs) -> bool:
        return self.current

    def reconcile_session_action(self, *args, **kwargs) -> bool:
        return True

    def stage_session_timeline(self, timeline, **kwargs) -> None:
        if self.fail:
            raise RuntimeError("boom")
        self.staged += 1

    def promote_session_timeline(self, *args, **kwargs) -> None:
        self.promoted += 1


class _SupportPg:
    def __init__(self, ordinals: tuple[int, ...] = (1, 2)) -> None:
        self.ordinals = set(ordinals)
        self.actions = []

    def read_pi_version_snapshot(self, project: str):
        version = couchdb_backfill.stable_pi_version_key(
            couchdb_backfill.DEFAULT_EXTRACTOR_VERSION,
            couchdb_backfill.DEFAULT_PROMPT_VERSION,
        )
        return SimpleNamespace(active_version_key=version, write_version_key=version, generation=1, registry_epoch=1)

    def acquire_fenced_pi_lease(self, *args, **kwargs):
        return {"lease": "test"}

    def find_fenced_timeline_receipt(self, lease):
        return _hash("window"), _hash("operation")

    def begin_fenced_pi_graph_action(self, lease, window_id, operation_id, *, phase, action_id, **kwargs):
        self.actions.append(("begin", phase))
        version = couchdb_backfill.stable_pi_version_key(
            couchdb_backfill.DEFAULT_EXTRACTOR_VERSION,
            couchdb_backfill.DEFAULT_PROMPT_VERSION,
        )
        return PiGraphAction(
            project=_PROJECT, version_key=version, generation=1, session_id_hash=_SESSION,
            window_id=window_id, operation_id=operation_id, phase=phase,
            action_id=action_id, owner="worker-1", lease_epoch=1,
        )

    def pending_pi_graph_action(self, *args, **kwargs):
        return None

    def finish_fenced_pi_graph_action(self, *args, **kwargs):
        self.actions.append(("finish", kwargs["phase"]))

    def fenced_promoted_pi_support_ordinals(
        self, project: str, session_id_hash: str, **kwargs
    ) -> set[int]:
        return set(self.ordinals)


def test_backfill_projects_timeline_only_after_healthy_pipeline(monkeypatch) -> None:
    candidate = _candidate()
    selection = FeedSelection(
        candidates=(candidate,),
        exclusions=(FeedExclusion(session_id_hash=_hash("bad"), project=_PROJECT, reason_code=EXCLUSION_STATUS),),
        next_cursor=FeedCursor.from_scan_position(_PROJECT, _SESSION),
        truncated=False,
        scanned_sessions=2,
    )
    monkeypatch.setattr(
        couchdb_backfill,
        "iter_eligible_session_candidates",
        lambda *args, **kwargs: selection,
    )
    monkeypatch.setattr(
        couchdb_backfill,
        "run_pi_window_pipeline",
        lambda **kwargs: {"status": "ok", "counts": {"windows_promoted": 1}, "gaps": ()},
    )
    store = _TimelineStore()

    report = couchdb_backfill.run_couchdb_pi_backfill(
        source_store=object(), pg=_SupportPg(), store=store, client=object(), limit=10
    )

    assert report["status"] == "ok"
    assert report["selection"]["eligible_sessions"] == 1
    assert report["selection"]["excluded_sessions"] == 1
    assert report["selection"]["exclusion_reasons"] == {EXCLUSION_STATUS: 1}
    assert report["pi"]["timeline"]["events"] == 2
    assert store.staged == 1
    assert store.promoted == 1
    assert report["scheduler"]["next_cursor"]


def test_backfill_lease_refused_skips_projection_and_is_not_healthy(monkeypatch) -> None:
    selection = FeedSelection(
        candidates=(_candidate(),),
        exclusions=(),
        next_cursor=FeedCursor(),
        truncated=False,
        scanned_sessions=1,
    )
    monkeypatch.setattr(
        couchdb_backfill,
        "iter_eligible_session_candidates",
        lambda *args, **kwargs: selection,
    )
    monkeypatch.setattr(
        couchdb_backfill,
        "run_pi_window_pipeline",
        lambda **kwargs: {"status": "already_running", "counts": {}, "gaps": ()},
    )
    store = _TimelineStore()

    report = couchdb_backfill.run_couchdb_pi_backfill(
        source_store=object(), pg=_SupportPg(), store=store, client=object()
    )

    assert report["status"] == "already_running"
    assert report["canonical_counts"]["eligible_snapshots"] == 0
    assert report["canonical_counts"]["selected_snapshots"] == 1
    assert report["pi"]["session_counts"] == {
        "total": 1,
        "healthy": 0,
        "graph_promoted": 0,
        "pg_only": 0,
        "retry_later": 0,
        "lease_refused": 1,
        "failed": 0,
        "incomplete": 0,
    }
    assert report["pi"]["timeline"]["events"] == 0
    assert report["selection"]["scan_barrier"] is False
    assert store.staged == 0
    assert store.promoted == 0


def test_backfill_mixed_ok_and_lease_refused_is_partial_and_counted(monkeypatch) -> None:
    ok_candidate = _candidate()
    locked_candidate = _candidate("locked-session")
    selection = FeedSelection(
        candidates=(ok_candidate, locked_candidate),
        exclusions=(),
        next_cursor=FeedCursor(),
        truncated=False,
        scanned_sessions=2,
    )
    monkeypatch.setattr(
        couchdb_backfill,
        "iter_eligible_session_candidates",
        lambda *args, **kwargs: selection,
    )

    def _pipeline(**kwargs):
        session_id_hash = kwargs["snapshot"]["attestation"]["session_id_hash"]
        if session_id_hash == locked_candidate.session_id_hash:
            return {"status": "already_running", "counts": {}, "gaps": ()}
        return {
            "status": "ok",
            "counts": {"windows_promoted": 1},
            "gaps": (),
        }

    monkeypatch.setattr(couchdb_backfill, "run_pi_window_pipeline", _pipeline)
    store = _TimelineStore()

    report = couchdb_backfill.run_couchdb_pi_backfill(
        source_store=object(), pg=_SupportPg(), store=store, client=object()
    )

    assert report["status"] == "partial"
    assert report["canonical_counts"]["eligible_snapshots"] == 1
    assert report["canonical_counts"]["selected_snapshots"] == 2
    assert report["pi"]["session_counts"] == {
        "total": 2,
        "healthy": 1,
        "graph_promoted": 1,
        "pg_only": 0,
        "retry_later": 0,
        "lease_refused": 1,
        "failed": 0,
        "incomplete": 0,
    }
    assert report["pi"]["timeline"]["events"] == 2
    assert store.staged == 1
    assert store.promoted == 1


def test_backfill_allows_timeline_with_partial_event_support(monkeypatch) -> None:
    selection = FeedSelection(
        candidates=(_candidate(),),
        exclusions=(),
        next_cursor=FeedCursor.from_scan_position(_PROJECT, _SESSION),
        truncated=False,
        scanned_sessions=1,
    )
    monkeypatch.setattr(
        couchdb_backfill,
        "iter_eligible_session_candidates",
        lambda *args, **kwargs: selection,
    )
    monkeypatch.setattr(
        couchdb_backfill,
        "run_pi_window_pipeline",
        lambda **kwargs: {"status": "ok", "counts": {}, "gaps": ()},
    )
    store = _TimelineStore()

    report = couchdb_backfill.run_couchdb_pi_backfill(
        source_store=object(), pg=_SupportPg((1,)), store=store, client=object()
    )

    assert report["status"] == "ok"
    assert store.staged == 1
    assert store.promoted == 1


def test_backfill_blocks_timeline_for_orphan_support(monkeypatch) -> None:
    selection = FeedSelection(
        candidates=(_candidate(),),
        exclusions=(),
        next_cursor=FeedCursor.from_scan_position(_PROJECT, _SESSION),
        truncated=False,
        scanned_sessions=1,
    )
    monkeypatch.setattr(
        couchdb_backfill,
        "iter_eligible_session_candidates",
        lambda *args, **kwargs: selection,
    )
    monkeypatch.setattr(
        couchdb_backfill,
        "run_pi_window_pipeline",
        lambda **kwargs: {"status": "ok", "counts": {}, "gaps": ()},
    )
    store = _TimelineStore()

    report = couchdb_backfill.run_couchdb_pi_backfill(
        source_store=object(), pg=_SupportPg((3,)), store=store, client=object()
    )

    assert report["status"] == "failed"
    assert "pi_timeline_support_orphan" in report["pi"]["gaps"]
    assert store.staged == 0
    assert store.promoted == 0


def test_backfill_blocks_timeline_when_pg_support_missing(monkeypatch) -> None:
    selection = FeedSelection(
        candidates=(_candidate(),),
        exclusions=(),
        next_cursor=FeedCursor.from_scan_position(_PROJECT, _SESSION),
        truncated=False,
        scanned_sessions=1,
    )
    monkeypatch.setattr(
        couchdb_backfill,
        "iter_eligible_session_candidates",
        lambda *args, **kwargs: selection,
    )
    monkeypatch.setattr(
        couchdb_backfill,
        "run_pi_window_pipeline",
        lambda **kwargs: {"status": "ok", "counts": {}, "gaps": ()},
    )
    store = _TimelineStore()

    report = couchdb_backfill.run_couchdb_pi_backfill(
        source_store=object(), pg=_SupportPg(()), store=store, client=object()
    )

    assert report["status"] == "failed"
    assert "pi_timeline_support_missing" in report["pi"]["gaps"]
    assert store.staged == 0
    assert store.promoted == 0


def test_dry_run_select_returns_selection_without_pipeline_or_writes(monkeypatch) -> None:
    selection = FeedSelection(
        candidates=(_candidate(),),
        exclusions=(),
        next_cursor=FeedCursor.from_scan_position(_PROJECT, _SESSION),
        truncated=False,
        scanned_sessions=1,
    )
    monkeypatch.setattr(
        couchdb_backfill,
        "iter_eligible_session_candidates",
        lambda *args, **kwargs: selection,
    )

    calls: list[str] = []

    def _must_not_run(**kwargs):
        calls.append("pipeline")
        raise AssertionError("dry-run must not invoke the pipeline")

    def _must_not_snapshot(candidate):
        calls.append("snapshot")
        raise AssertionError("dry-run must not build source snapshots")

    class _RecordingStore:
        def session_timeline_is_current(self, *args, **kwargs):
            calls.append("timeline_probe")
            return False

        def reconcile_session_action(self, *args, **kwargs):
            calls.append("reconcile")
            raise AssertionError("dry-run must not reconcile graph actions")

    monkeypatch.setattr(couchdb_backfill, "run_pi_window_pipeline", _must_not_run)
    monkeypatch.setattr(couchdb_backfill, "build_source_snapshot", _must_not_snapshot)
    report = couchdb_backfill.run_couchdb_pi_backfill(
        source_store=object(),
        pg=None,
        store=_RecordingStore(),
        client=None,
        run_id="pilot-2026-12-03",
        dry_run_select=True,
    )

    assert report["status"] == "ok"
    assert report["dry_run"] is True
    assert report["mutation_performed"] is False
    assert report["run_ref"] == "pilot-2026-12-03"
    assert report["selection"]["eligible_sessions"] == 1
    assert report["selection"]["next_cursor"]
    assert calls == []


def test_cli_session_hash_normalization_rejects_raw_values() -> None:
    from agent_knowledge.llm_brain_core.couchdb_projection_cli import (
        _normalize_sha256_hashes,
    )

    assert _normalize_sha256_hashes([_SESSION, _SESSION]) == (_SESSION,)
    with pytest.raises(ValueError):
        _normalize_sha256_hashes(["raw-session-id"])


def test_backfill_skips_current_session_before_any_model_call(monkeypatch) -> None:
    selection = FeedSelection(
        candidates=(_candidate(),),
        exclusions=(),
        next_cursor=FeedCursor(),
        truncated=False,
        scanned_sessions=1,
    )
    monkeypatch.setattr(
        couchdb_backfill,
        "iter_eligible_session_candidates",
        lambda *args, **kwargs: selection,
    )

    def _must_not_run(**kwargs):
        raise AssertionError("pipeline must not run for a current session")

    monkeypatch.setattr(couchdb_backfill, "run_pi_window_pipeline", _must_not_run)
    store = _TimelineStore(current=True)

    report = couchdb_backfill.run_couchdb_pi_backfill(
        source_store=object(), pg=_SupportPg(), store=store, client=object()
    )

    assert report["status"] == "ok"
    assert report["canonical_counts"]["eligible_snapshots"] == 1
    assert report["pi"]["session_counts"]["healthy"] == 1
    assert report["pi"]["session_counts"]["lease_refused"] == 0
    assert store.staged == 0
    assert store.promoted == 0


def test_backfill_skips_timeline_for_failed_pipeline(monkeypatch) -> None:
    selection = FeedSelection(
        candidates=(_candidate(),),
        exclusions=(),
        next_cursor=FeedCursor(),
        truncated=False,
        scanned_sessions=1,
    )
    monkeypatch.setattr(
        couchdb_backfill,
        "iter_eligible_session_candidates",
        lambda *args, **kwargs: selection,
    )
    monkeypatch.setattr(
        couchdb_backfill,
        "run_pi_window_pipeline",
        lambda **kwargs: {"status": "failed", "reason_code": "DatabaseError", "counts": {}, "gaps": ()},
    )
    store = _TimelineStore()

    report = couchdb_backfill.run_couchdb_pi_backfill(
        source_store=object(), pg=_SupportPg(), store=store, client=object()
    )

    assert report["status"] == "failed"
    assert store.staged == 0
    assert store.promoted == 0


def test_backfill_holds_cursor_before_busy_session(monkeypatch) -> None:
    base = _candidate()
    first = replace(base, session_id_hash=_hash("session-first"))
    busy = replace(base, session_id_hash=_hash("session-busy"))
    third = replace(base, session_id_hash=_hash("session-third"))
    selection = FeedSelection(
        candidates=(first, busy, third),
        exclusions=(),
        next_cursor=FeedCursor.from_scan_position(_PROJECT, third.session_id_hash),
        truncated=False,
        scanned_sessions=3,
    )
    monkeypatch.setattr(
        couchdb_backfill,
        "iter_eligible_session_candidates",
        lambda *args, **kwargs: selection,
    )
    monkeypatch.setattr(
        couchdb_backfill,
        "run_pi_window_pipeline",
        lambda **kwargs: {"status": "ok", "counts": {}, "gaps": ()},
    )

    class Store(_TimelineStore):
        def reconcile_session_action(self, *args, **kwargs) -> bool:
            return args[4] != busy.session_id_hash

    report = couchdb_backfill.run_couchdb_pi_backfill(
        source_store=object(), pg=_SupportPg(), store=Store(), client=object()
    )

    assert report["scheduler"]["cursor_advance"] == 1
    assert report["scheduler"]["next_cursor"] == FeedCursor.from_scan_position(
        _PROJECT, first.session_id_hash
    ).token()


def _blank_project_source(*, session_project: str, chunk_project: str) -> InMemoryCouchDBSourceStore:
    source = InMemoryCouchDBSourceStore()
    session_hash = _hash("blank-project-session")
    source.put(
        build_transcript_session_document(
            session=TranscriptSession(
                session_id_hash=session_hash,
                provider="codex",
                project=session_project,
                started_at="2026-01-01T00:00:00Z",
                ended_at="2026-01-01T00:10:00Z",
                source_status="source_locator_private_spool_only",
                source_locator_hash=_hash("/private/blank.jsonl"),
                observed_at_start="2026-01-01T00:00:00Z",
                observed_at_end="2026-01-01T00:10:00Z",
            )
        )
    )
    chunk = TranscriptChunk.from_text(
        chunk_id="chunk_blank",
        session_id_hash=session_hash,
        provider="codex",
        project=chunk_project,
        turn_start_index=1,
        turn_end_index=2,
        text=(
            f"session_id_hash: {session_hash}\n"
            "turn_start_index: 1\n\nuser: hello\n\nassistant: hi"
        ),
        observed_at_start="2026-01-01T00:00:00Z",
        observed_at_end="2026-01-01T00:10:00Z",
    )
    source.put(build_conversation_chunk_document(chunk=chunk))
    return source


def test_backfill_resolves_blank_project_before_timeline(monkeypatch) -> None:
    source = _blank_project_source(session_project="   ", chunk_project="neurons")
    monkeypatch.setattr(
        couchdb_backfill,
        "run_pi_window_pipeline",
        lambda **kwargs: {"status": "ok", "counts": {"windows_promoted": 1}, "gaps": ()},
    )
    store = _TimelineStore()

    report = couchdb_backfill.run_couchdb_pi_backfill(
        source_store=source, pg=_SupportPg(), store=store, client=object(), limit=10
    )

    assert report["selection"]["exclusion_reasons"] == {}
    assert report["pi"]["session_counts"]["healthy"] == 1
    assert store.staged == 1
    assert store.promoted == 1
    assert "pi_timeline_projection_failed" not in report["pi"]["gaps"]


def test_backfill_blank_project_is_terminal_exclusion_not_timeline_failure() -> None:
    source = _blank_project_source(session_project="   ", chunk_project="   ")
    store = _TimelineStore()

    report = couchdb_backfill.run_couchdb_pi_backfill(
        source_store=source, pg=_SupportPg(), store=store, client=object(), limit=10
    )

    assert report["selection"]["exclusion_reasons"] == {EXCLUSION_EMPTY_PROJECT: 1}
    assert report["selection"]["excluded_sessions"] == 1
    assert report["selection"]["scan_barrier"] is False
    assert report["pi"]["session_counts"]["failed"] == 0
    assert store.staged == 0
    assert store.promoted == 0
    assert "pi_timeline_projection_failed" not in report["pi"]["gaps"]


def test_backfill_marks_partial_when_timeline_projection_fails(monkeypatch) -> None:
    selection = FeedSelection(
        candidates=(_candidate(),),
        exclusions=(),
        next_cursor=FeedCursor(),
        truncated=False,
        scanned_sessions=1,
    )
    monkeypatch.setattr(
        couchdb_backfill,
        "iter_eligible_session_candidates",
        lambda *args, **kwargs: selection,
    )
    monkeypatch.setattr(
        couchdb_backfill,
        "run_pi_window_pipeline",
        lambda **kwargs: {"status": "ok", "counts": {}, "gaps": ()},
    )
    store = _TimelineStore(fail=True)

    report = couchdb_backfill.run_couchdb_pi_backfill(
        source_store=object(), pg=_SupportPg(), store=store, client=object()
    )

    assert report["status"] == "failed"  # zero healthy sessions after partial
    assert "pi_timeline_projection_failed" in report["pi"]["gaps"]


def test_source_work_sanitizes_before_content_hash() -> None:
    item = SimpleNamespace(
        call_ref="call-1",
        tool_name="exec",
        command="type C:\\Users\\me\\secret.txt",
        outcome="ok",
        summary="raw transcript path C:\\Users\\me",
        observed_at="2026-01-01T00:00:00Z",
        ordinal=1,
    )
    candidate = SimpleNamespace(
        project=_PROJECT,
        session_id_hash=_SESSION,
        source_work_events=[item],
    )

    events = _source_work_events(candidate, "codex")

    assert len(events) == 1
    event = events[0]
    assert "C:\\Users" not in event.command_summary
    assert "C:\\Users" not in event.summary
    assert "raw transcript" not in event.summary.lower()
    ensure_public_safe(
        {
            "command_summary": event.command_summary,
            "summary": event.summary,
            "search_text": event.search_text,
        }
    )
    expected = "sha256:" + hashlib.sha256(
        "\x1f".join(
            ("call-1", "exec", event.command_summary, "ok", event.summary)
        ).encode("utf-8")
    ).hexdigest()
    assert event.content_hash == expected
    assert event.event_id == stable_event_id(
        project=_PROJECT,
        session_id_hash=_SESSION,
        role="work",
        ordinal=1,
        content_hash=expected,
    )

def test_tool_and_source_work_events_mask_stage_gate_tokens() -> None:
    """Every work-event text field must survive the stage public-safe gate.

    Regression: ``_tool_events`` only applied ``public_safe_text`` and
    ``_source_work_events`` left ``call_ref``/``tool_name``/``outcome`` raw,
    so bare drive prefixes, UNC paths, bare ``~/`` / ``/private/`` /
    ``/Volumes/`` prefixes, ``raw transcript``, and valued-less secret
    assignments reached ``stage_session_timeline`` and failed the whole
    session with ``pi_timeline_projection_failed``.
    """
    from agent_knowledge.llm_brain_core.pi_compact.neo4j_store import _event_row

    nasty = (
        "run C:\\ now copy \\\\server\\share\\file.txt go ~/ in /private/ "
        "and /Volumes/ past the raw transcript SECRET = password="
    )
    bundle_body = (
        "### 1 shell/ok\n"
        "- tool: exec\n"
        f"- command: {nasty}\n"
        f"- result: {nasty}\n"
    )
    events, gaps = _tool_events(
        project=_PROJECT,
        provider="codex",
        session_id_hash=_SESSION,
        bundles=[{"session_id_hash": _SESSION, "body": bundle_body}],
    )
    assert gaps == []
    assert len(events) == 1
    ensure_public_safe([_event_row(event) for event in events], "pi_timeline_events")

    item = SimpleNamespace(
        call_ref="run C:\\ now",
        tool_name="exec \\\\server\\share",
        command="echo ok",
        outcome="password=",
        summary=f"{nasty}",
        observed_at="2026-01-01T00:00:00Z",
        ordinal=3,
    )
    candidate = SimpleNamespace(
        project=_PROJECT,
        session_id_hash=_SESSION,
        source_work_events=[item],
    )
    source_events = _source_work_events(candidate, "codex")
    assert len(source_events) == 1
    ensure_public_safe(
        [_event_row(event) for event in source_events], "pi_timeline_events"
    )



def test_dry_run_selection_digest_is_stable_and_selection_sensitive(monkeypatch) -> None:
    def _selection(candidates) -> FeedSelection:
        return FeedSelection(
            candidates=candidates,
            exclusions=(),
            next_cursor=FeedCursor(),
            truncated=False,
            scanned_sessions=1,
        )

    state = {"candidates": (_candidate(),)}
    monkeypatch.setattr(
        couchdb_backfill,
        "iter_eligible_session_candidates",
        lambda *args, **kwargs: _selection(state["candidates"]),
    )
    monkeypatch.setattr(
        couchdb_backfill,
        "run_pi_window_pipeline",
        lambda **kwargs: (_ for _ in ()).throw(
            AssertionError("dry-run must not invoke the pipeline")
        ),
    )

    first = couchdb_backfill.run_couchdb_pi_backfill(
        source_store=object(), pg=None, store=None, client=None, dry_run_select=True
    )
    second = couchdb_backfill.run_couchdb_pi_backfill(
        source_store=object(), pg=None, store=None, client=None, dry_run_select=True
    )

    digest = first["selection"]["selection_digest"]
    assert digest.startswith("sha256:")
    assert digest == second["selection"]["selection_digest"]
    assert _SESSION not in digest
    assert first["selection"]["scan_truncated"] is False

    state["candidates"] = ()
    empty = couchdb_backfill.run_couchdb_pi_backfill(
        source_store=object(), pg=None, store=None, client=None, dry_run_select=True
    )
    assert empty["selection"]["selection_digest"] != digest


def test_scheduler_cursor_advance_includes_terminal_exclusions(monkeypatch) -> None:
    cursor = FeedCursor.from_scan_position(_PROJECT, _SESSION)
    selection = FeedSelection(
        candidates=(),
        exclusions=(
            FeedExclusion(
                session_id_hash=_SESSION,
                project=_PROJECT,
                reason_code=EXCLUSION_STATUS,
            ),
        ),
        next_cursor=cursor,
        truncated=False,
        scanned_sessions=1,
        excluded_sessions_total=1,
        exclusion_reason_counts=((EXCLUSION_STATUS, 1),),
        cursor_advance_count=1,
    )
    monkeypatch.setattr(
        couchdb_backfill,
        "iter_eligible_session_candidates",
        lambda *args, **kwargs: selection,
    )

    report = couchdb_backfill.run_couchdb_pi_backfill(
        source_store=object(), pg=None, store=None, client=None
    )

    assert report["status"] == "no_work"
    assert report["reason_code"] == "no_eligible_work"
    assert report["scheduler"]["persistent_cursor_enabled"] is True
    assert report["scheduler"]["cursor_advance"] == 1
    assert report["scheduler"]["next_cursor"] == cursor.token()
    assert report["selection"]["excluded_sessions"] == 1
    assert report["selection"]["exclusion_entries_reported"] == 1
    assert report["selection"]["exclusions_truncated"] is False
    classifications = report["selection"]["exclusion_classifications"]
    assert set(classifications) == set(EXCLUSION_CLASSIFICATIONS)
    assert classifications[EXCLUSION_NO_USER_TURN]["classification"] == "terminal"
    assert classifications[EXCLUSION_ROLE_STRUCTURE_MISSING]["classification"] == "repairable"
    assert classifications[EXCLUSION_ROLE_STRUCTURE_MISSING]["justification"]


def test_exclusion_only_transient_barrier_is_not_reported_as_no_work(monkeypatch) -> None:
    selection = FeedSelection(
        candidates=(),
        exclusions=(
            FeedExclusion(
                session_id_hash=_SESSION,
                project=_PROJECT,
                reason_code="source_unresolved",
            ),
        ),
        next_cursor=FeedCursor(),
        truncated=True,
        scanned_sessions=1,
        excluded_sessions_total=1,
        exclusion_reason_counts=(("source_unresolved", 1),),
        cursor_advance_count=0,
    )
    monkeypatch.setattr(
        couchdb_backfill,
        "iter_eligible_session_candidates",
        lambda *args, **kwargs: selection,
    )

    report = couchdb_backfill.run_couchdb_pi_backfill(
        source_store=object(), pg=None, store=None, client=None
    )

    assert report["status"] == "failed"
    assert report["scheduler"]["cursor_advance"] == 0


def test_scan_barrier_with_only_lease_refused_sessions_is_failed(monkeypatch) -> None:
    selection = FeedSelection(
        candidates=(_candidate(),),
        exclusions=(
            FeedExclusion(
                session_id_hash=_hash("scan-barrier"),
                project=_PROJECT,
                reason_code=EXCLUSION_SOURCE_UNRESOLVED,
            ),
        ),
        next_cursor=FeedCursor(),
        truncated=True,
        scanned_sessions=2,
        excluded_sessions_total=1,
        exclusion_reason_counts=((EXCLUSION_SOURCE_UNRESOLVED, 1),),
        cursor_advance_count=1,
        scan_barrier=True,
        scan_barrier_reason_code=EXCLUSION_SOURCE_UNRESOLVED,
    )
    monkeypatch.setattr(
        couchdb_backfill,
        "iter_eligible_session_candidates",
        lambda *args, **kwargs: selection,
    )
    monkeypatch.setattr(
        couchdb_backfill,
        "run_pi_window_pipeline",
        lambda **kwargs: {"status": "already_running", "counts": {}, "gaps": ()},
    )
    store = _TimelineStore()

    report = couchdb_backfill.run_couchdb_pi_backfill(
        source_store=object(),
        pg=_SupportPg(),
        store=store,
        client=object(),
    )

    assert report["status"] == "failed"
    assert report["reason_code"] == EXCLUSION_SOURCE_UNRESOLVED
    assert report["selection"]["scan_barrier"] is True
    assert report["pi"]["session_counts"] == {
        "total": 1,
        "healthy": 0,
        "graph_promoted": 0,
        "pg_only": 0,
        "retry_later": 0,
        "lease_refused": 1,
        "failed": 0,
        "incomplete": 0,
    }
    assert report["pi"]["timeline"]["events"] == 0
    assert store.staged == 0
    assert store.promoted == 0


@pytest.mark.parametrize(
    ("include_candidate", "terminal_prefix", "expected_status"),
    [
        pytest.param(False, True, "failed", id="no-candidates-plus-barrier"),
        pytest.param(True, False, "partial", id="candidates-plus-barrier"),
        pytest.param(False, False, "failed", id="barrier-only"),
    ],
)
def test_scan_barrier_is_honest_in_aggregate_status_matrix(
    monkeypatch,
    include_candidate: bool,
    terminal_prefix: bool,
    expected_status: str,
) -> None:
    exclusions: list[FeedExclusion] = []
    if terminal_prefix:
        exclusions.append(
            FeedExclusion(
                session_id_hash=_hash("terminal-prefix"),
                project=_PROJECT,
                reason_code=EXCLUSION_STATUS,
            )
        )
    exclusions.append(
        FeedExclusion(
            session_id_hash=_hash("scan-barrier"),
            project=_PROJECT,
            reason_code=EXCLUSION_SOURCE_UNRESOLVED,
        )
    )
    reason_counts = tuple(
        sorted((item.reason_code, 1) for item in exclusions)
    )
    selection = FeedSelection(
        candidates=(_candidate(),) if include_candidate else (),
        exclusions=tuple(exclusions),
        next_cursor=FeedCursor(),
        truncated=True,
        scanned_sessions=len(exclusions) + int(include_candidate),
        excluded_sessions_total=len(exclusions),
        exclusion_reason_counts=reason_counts,
        cursor_advance_count=int(terminal_prefix or include_candidate),
    )
    monkeypatch.setattr(
        couchdb_backfill,
        "iter_eligible_session_candidates",
        lambda *args, **kwargs: selection,
    )
    monkeypatch.setattr(
        couchdb_backfill,
        "run_pi_window_pipeline",
        lambda **kwargs: {"status": "ok", "counts": {}, "gaps": ()},
    )

    report = couchdb_backfill.run_couchdb_pi_backfill(
        source_store=object(),
        pg=_SupportPg(),
        store=_TimelineStore(),
        client=object(),
    )

    assert report["status"] == expected_status
    assert report["selection"]["scan_barrier"] is True


def test_candidates_without_scan_barrier_keep_ok_aggregate_status(monkeypatch) -> None:
    selection = FeedSelection(
        candidates=(_candidate(),),
        exclusions=(),
        next_cursor=FeedCursor(),
        truncated=False,
        scanned_sessions=1,
        excluded_sessions_total=0,
        exclusion_reason_counts=(),
        cursor_advance_count=1,
    )
    monkeypatch.setattr(
        couchdb_backfill,
        "iter_eligible_session_candidates",
        lambda *args, **kwargs: selection,
    )
    monkeypatch.setattr(
        couchdb_backfill,
        "run_pi_window_pipeline",
        lambda **kwargs: {"status": "ok", "counts": {}, "gaps": ()},
    )

    report = couchdb_backfill.run_couchdb_pi_backfill(
        source_store=object(),
        pg=_SupportPg(),
        store=_TimelineStore(),
        client=object(),
    )

    assert report["status"] == "ok"
    assert report["selection"]["scan_barrier"] is False


def test_dry_run_with_real_clients_still_performs_no_pipeline(monkeypatch) -> None:
    """Regression: the pipeline loop must be skipped, not merely fail closed."""

    selection = FeedSelection(
        candidates=(_candidate(),),
        exclusions=(),
        next_cursor=FeedCursor(),
        truncated=False,
        scanned_sessions=1,
    )
    monkeypatch.setattr(
        couchdb_backfill,
        "iter_eligible_session_candidates",
        lambda *args, **kwargs: selection,
    )
    calls: list[str] = []

    class _RecordingPg:
        def __getattr__(self, name):
            def _record(*args, **kwargs):
                calls.append(name)
                raise AssertionError(f"dry-run touched pg.{name}")

            return _record

    class _RecordingStore:
        def __getattr__(self, name):
            def _record(*args, **kwargs):
                calls.append(name)
                raise AssertionError(f"dry-run touched store.{name}")

            return _record

    def _pipeline_must_not_run(**kwargs):
        calls.append("pipeline")
        raise AssertionError("dry-run must not invoke the pipeline")

    monkeypatch.setattr(
        couchdb_backfill,
        "run_pi_window_pipeline",
        _pipeline_must_not_run,
    )

    report = couchdb_backfill.run_couchdb_pi_backfill(
        source_store=object(),
        pg=_RecordingPg(),
        store=_RecordingStore(),
        client=object(),
        dry_run_select=True,
    )

    assert report["mutation_performed"] is False
    assert calls == []


def test_timeline_scope_queries_do_not_admit_null_version() -> None:
    assert "IS NULL" not in _TIMELINE_SCOPE
    assert "IS NULL" not in _TIMELINE_EVENT_IDENTITIES


def test_timeline_paths_fail_closed_on_null_version_session_or_event() -> None:
    class _NullVersionDriver(_FakeDriver):
        def __init__(self, *, null_session: bool = False, null_event_id: bool = False) -> None:
            super().__init__(current=1)
            self.null_session = null_session
            self.null_event_id = null_event_id

        def response(self, cypher: str, params: dict | None = None) -> list[dict]:
            if "AS invalid" in cypher:
                if "MATCH (s:PiSession" in cypher:
                    return [{"invalid": 1 if self.null_session else 0}]
                if "UNWIND $event_ids" in cypher:
                    return [{"invalid": 1 if self.null_event_id else 0}]
                return [{"invalid": 0}]
            return super().response(cypher, params)

    for driver in (
        _NullVersionDriver(null_session=True),
        _NullVersionDriver(null_event_id=True),
    ):
        store = PiNeo4jStore(driver=driver, read_allowlist=(_PROJECT,))
        with pytest.raises(PiStoreError, match="pi timeline version provenance unavailable"):
            store.stage_session_timeline(
                _timeline(), version_key=_VERSION, generation=_GENERATION,
                pg=_TicketPg(), ticket=_ticket("timeline_stage"),
            )
        assert not any("MERGE (s:PiSession" in cypher for cypher, _ in driver.calls)

    session_driver = _NullVersionDriver(null_session=True)
    session_store = PiNeo4jStore(driver=session_driver, read_allowlist=(_PROJECT,))
    with pytest.raises(PiStoreError, match="pi timeline version provenance unavailable"):
        session_store.promote_session_timeline(
            _PROJECT, _SESSION, version_key=_VERSION, generation=_GENERATION,
            pg=_TicketPg(), ticket=_ticket("timeline_promote"),
        )
    assert not any("SET s.status='PROMOTED'" in cypher for cypher, _ in session_driver.calls)
    assert not any("SET e.fact_ids=" in cypher for cypher, _ in session_driver.calls)

    with pytest.raises(PiStoreError, match="pi timeline version provenance unavailable"):
        session_store.session_timeline_is_current(
            _PROJECT, _SESSION, _hash("source"), version_key=_VERSION, generation=_GENERATION,
        )

    event_driver = _NullVersionDriver(null_session=True)
    event_store = PiNeo4jStore(driver=event_driver, read_allowlist=(_PROJECT,))
    # Simulate _QUERY_EVENTS returning one event row so _validate_timeline_scope runs.
    event_row = {
        "event_id": _hash("event"),
        "project": _PROJECT,
        "session_id_hash": _SESSION,
        "provider": "codex",
        "role": "prompt",
        "ordinal": 1,
        "observed_at": "2026-01-01T00:05:00Z",
        "timestamp_quality": "exact_turn_ts",
        "content_hash": _CONTENT,
        "fact_ids": [],
        "fact_texts": [],
    }
    event_driver.events = [event_row]
    with pytest.raises(PiStoreError, match="pi timeline version provenance unavailable"):
        event_store.query_event_candidates(
            _PROJECT, "", version_key=_VERSION, generation=_GENERATION,
        )


def _fail_fast_selection(*labels: str) -> FeedSelection:
    candidates = tuple(_candidate(label) for label in labels)
    last = candidates[-1]
    return FeedSelection(
        candidates=candidates,
        exclusions=(),
        next_cursor=FeedCursor.from_scan_position(last.project, last.session_id_hash),
        truncated=False,
        scanned_sessions=len(candidates),
    )


def test_fail_fast_first_failure_holds_initial_cursor(monkeypatch) -> None:
    selection = _fail_fast_selection("ff-first", "ff-second", "ff-third")
    monkeypatch.setattr(
        couchdb_backfill,
        "iter_eligible_session_candidates",
        lambda *args, **kwargs: selection,
    )
    calls = []

    def _pipeline(**kwargs):
        calls.append(kwargs)
        return {
            "status": "failed",
            "reason_code": "pi_rpc_auth_error",
            "counts": {},
            "gaps": (),
        }

    monkeypatch.setattr(couchdb_backfill, "run_pi_window_pipeline", _pipeline)
    initial_cursor = FeedCursor.from_scan_position(_PROJECT, _SESSION).token()
    report = couchdb_backfill.run_couchdb_pi_backfill(
        source_store=object(),
        pg=object(),
        store=object(),
        client=object(),
        cursor=initial_cursor,
        fail_fast=True,
    )

    assert len(calls) == 1
    assert report["scheduler"]["cursor_advance"] == 0
    assert report["scheduler"]["next_cursor"] == initial_cursor
    assert report["scheduler"]["stopped_on_first_failure"] is True


def test_fail_fast_second_failure_advances_only_through_prior_success(monkeypatch) -> None:
    selection = _fail_fast_selection("ff-first", "ff-second", "ff-third")
    monkeypatch.setattr(
        couchdb_backfill,
        "iter_eligible_session_candidates",
        lambda *args, **kwargs: selection,
    )
    monkeypatch.setattr(
        couchdb_backfill,
        "_project_timeline",
        lambda **kwargs: ("ok", None, ""),
    )
    outcomes = iter(
        (
            {"status": "ok", "counts": {}, "gaps": ()},
            {"status": "failed", "reason_code": "pi_rpc_auth_error", "counts": {}, "gaps": ()},
        )
    )
    calls = []

    def _pipeline(**kwargs):
        calls.append(kwargs)
        return next(outcomes)

    monkeypatch.setattr(couchdb_backfill, "run_pi_window_pipeline", _pipeline)
    report = couchdb_backfill.run_couchdb_pi_backfill(
        source_store=object(),
        pg=object(),
        store=object(),
        client=object(),
        fail_fast=True,
    )

    first = selection.candidates[0]
    assert len(calls) == 2
    assert report["status"] == "partial"
    assert report["scheduler"]["cursor_advance"] == 1
    assert report["scheduler"]["next_cursor"] == FeedCursor.from_scan_position(
        first.project, first.session_id_hash
    ).token()
    assert report["scheduler"]["stopped_on_first_failure"] is True


def test_backfill_timeline_failure_records_safe_error_diagnostics(monkeypatch) -> None:
    selection = FeedSelection(
        candidates=(_candidate(),),
        exclusions=(),
        next_cursor=FeedCursor(),
        truncated=False,
        scanned_sessions=1,
    )
    monkeypatch.setattr(
        couchdb_backfill,
        "iter_eligible_session_candidates",
        lambda *args, **kwargs: selection,
    )
    monkeypatch.setattr(
        couchdb_backfill,
        "run_pi_window_pipeline",
        lambda **kwargs: {"status": "ok", "counts": {}, "gaps": ()},
    )
    store = _TimelineStore(fail=True)

    report = couchdb_backfill.run_couchdb_pi_backfill(
        source_store=object(), pg=_SupportPg(), store=store, client=object()
    )

    diagnostics = report["pi"]["gap_diagnostics"]
    assert len(diagnostics) == 1
    diagnostic = diagnostics[0]
    assert diagnostic["stage"] == "timeline"
    assert diagnostic["reason_code"] == "pi_timeline_projection_failed"
    assert diagnostic["error_class"] == "RuntimeError"
    assert "/" not in diagnostic["top_frame"]
    assert "\\" not in diagnostic["top_frame"]


def test_promote_timeline_cypher_supports_cross_session_merged_facts() -> None:
    assert "f.status='PROMOTED'" in _TIMELINE_SUPPORT_IDS
    assert "operation_id:o.operation_id" in _TIMELINE_SUPPORT_IDS
    assert "f.status='PROMOTED'" in _ATTACH_TIMELINE_FACTS
    assert "su.operation_id=f.operation_id" not in _ATTACH_TIMELINE_FACTS
    assert "f.status='PROMOTED'" in _EVENT_FACT_SUPPORT_ROWS
    assert "operation_id:s.operation_id, status:'PROMOTED'" in _EVENT_FACT_SUPPORT_ROWS

    merged_support_id = _hash("merged-support")
    session_b_op = _hash("session-b-op")
    session_b_win = _hash("session-b-win")
    fact_owner_op = _hash("session-a-owner-op")
    fact_id = "pi_fact:merged"

    class _MergedTimelineDriver(_FakeDriver):
        def response(self, cypher: str, params: dict | None = None) -> list[dict]:
            if "RETURN DISTINCT candidate.support_id AS support_id" in cypher:
                return [{"support_id": merged_support_id}]
            if "RETURN sid AS support_id" in cypher:
                return [{
                    "support_id": merged_support_id,
                    "support": {
                        "project": _PROJECT,
                        "version_key": _VERSION,
                        "session_id_hash": _SESSION,
                        "window_id": session_b_win,
                        "operation_id": session_b_op,
                        "support_id": merged_support_id,
                        "fact_id": fact_id,
                        "entity_key": "",
                        "active": True,
                        "disputed": False,
                    },
                    "operation": {
                        "project": _PROJECT,
                        "version_key": _VERSION,
                        "generation": _GENERATION,
                        "session_id_hash": _SESSION,
                        "window_id": session_b_win,
                        "operation_id": session_b_op,
                    },
                    "targets": [{
                        "project": _PROJECT,
                        "version_key": _VERSION,
                        "fact_id": fact_id,
                        "operation_id": fact_owner_op,
                    }],
                }]
            return super().response(cypher, params)

    class _MergedTimelinePg(_TicketPg):
        def __init__(self, verified: set[str]) -> None:
            self.verified = verified
            self.calls: list[tuple] = []

        def verify_fenced_pi_supports(self, project, triples, *, version_key, generation, session_id_hash=None, **kwargs):
            self.calls.append((project, tuple(triples), version_key, generation, session_id_hash))
            return self.verified.intersection(sid for _, _, sid in triples)

    ok_driver = _MergedTimelineDriver()
    ok_pg = _MergedTimelinePg({merged_support_id})
    PiNeo4jStore(driver=ok_driver).promote_session_timeline(
        _PROJECT, _SESSION, version_key=_VERSION, generation=_GENERATION,
        pg=ok_pg, ticket=_ticket("timeline_promote"),
    )
    assert len(ok_pg.calls) == 1
    assert ok_pg.calls[0][1] == ((session_b_win, session_b_op, merged_support_id),)
    attach_calls = [params for cypher, params in ok_driver.calls if "SET e.fact_ids=fact_ids" in cypher]
    assert len(attach_calls) == 1
    assert attach_calls[0]["support_ids"] == [merged_support_id]

    bad_driver = _MergedTimelineDriver()
    bad_pg = _MergedTimelinePg(set())
    with pytest.raises(PiStoreError, match="pi committed support receipt mismatch") as excinfo:
        PiNeo4jStore(driver=bad_driver).promote_session_timeline(
            _PROJECT, _SESSION, version_key=_VERSION, generation=_GENERATION,
            pg=bad_pg, ticket=_ticket("timeline_promote"),
        )
    assert excinfo.value.detail_kind == "pg_receipt_support_set_mismatch"
    assert not any("SET e.fact_ids=fact_ids" in cypher for cypher, _ in bad_driver.calls)


def test_query_event_candidates_accepts_merged_fact_support_but_rejects_target_mismatch() -> None:
    merged_support_id = _hash("merged-support")
    session_b_op = _hash("session-b-op")
    session_b_win = _hash("session-b-win")
    fact_owner_op = _hash("session-a-owner-op")
    fact_owner_win = _hash("session-a-owner-win")
    fact_id = "pi_fact:merged"

    event = {
        "event_id": _hash("event-merged"),
        "project": _PROJECT,
        "session_id_hash": _SESSION,
        "provider": "codex",
        "role": "response",
        "ordinal": 2,
        "observed_at": "2026-01-01T00:05:00Z",
        "timestamp_quality": "exact_turn_ts",
        "content_hash": _CONTENT,
        "fact_ids": [fact_id],
        "fact_texts": ["merged fact text"],
    }

    class _QueryMergedDriver(_FakeDriver):
        def __init__(self, *, support_fact_id: str = fact_id) -> None:
            super().__init__(events=(event,))
            self.support_fact_id = support_fact_id

        def response(self, cypher: str, params: dict | None = None) -> list[dict]:
            if "RETURN s.support_id AS support_id, f AS fact" in cypher:
                return [{
                    "support_id": merged_support_id,
                    "fact": {
                        "project": _PROJECT,
                        "version_key": _VERSION,
                        "fact_id": fact_id,
                        "fact_text": "merged fact text",
                        "asserted_at": "2026-01-01T00:00:00Z",
                        "operation_id": fact_owner_op,
                        "window_id": fact_owner_win,
                    },
                }]
            if "RETURN sid AS support_id" in cypher:
                return [{
                    "support_id": merged_support_id,
                    "support": {
                        "project": _PROJECT,
                        "version_key": _VERSION,
                        "session_id_hash": _SESSION,
                        "window_id": session_b_win,
                        "operation_id": session_b_op,
                        "support_id": merged_support_id,
                        "fact_id": self.support_fact_id,
                        "entity_key": "",
                        "active": True,
                        "disputed": False,
                    },
                    "operation": {
                        "project": _PROJECT,
                        "version_key": _VERSION,
                        "generation": _GENERATION,
                        "session_id_hash": _SESSION,
                        "window_id": session_b_win,
                        "operation_id": session_b_op,
                    },
                    "targets": [{
                        "project": _PROJECT,
                        "version_key": _VERSION,
                        "fact_id": self.support_fact_id,
                        "operation_id": fact_owner_op,
                    }],
                }]
            return super().response(cypher, params)

    rows = PiNeo4jStore(driver=_QueryMergedDriver(), read_allowlist=(_PROJECT,)).query_event_candidates(
        _PROJECT, "", session_id_hash=_SESSION, version_key=_VERSION, generation=_GENERATION,
    )
    assert len(rows) == 1
    assert rows[0].fact_ids == (fact_id,)
    assert rows[0].fact_texts == ("merged fact text",)
    assert rows[0].support_triples == ((session_b_win, session_b_op, merged_support_id),)
    assert rows[0].support_fact_ids == ((merged_support_id, fact_id),)

    with pytest.raises(PiStoreError, match="event support target mismatch"):
        PiNeo4jStore(
            driver=_QueryMergedDriver(support_fact_id="pi_fact:other"),
            read_allowlist=(_PROJECT,),
        ).query_event_candidates(
            _PROJECT, "", session_id_hash=_SESSION, version_key=_VERSION, generation=_GENERATION,
        )


def test_backfill_skips_timeline_when_all_operations_blocked_and_only_unpromoted_receipts_exist(
    monkeypatch,
) -> None:
    from agent_knowledge.postgres_store.pi_checkpoint_store import PiTimelineReceiptError

    blocked_candidate = _candidate("blocked-only")
    clean_candidate = _candidate("clean-promoted")
    selection = FeedSelection(
        candidates=(blocked_candidate, clean_candidate),
        exclusions=(),
        next_cursor=FeedCursor.from_scan_position(_PROJECT, clean_candidate.session_id_hash),
        truncated=False,
        scanned_sessions=2,
    )
    monkeypatch.setattr(
        couchdb_backfill,
        "iter_eligible_session_candidates",
        lambda *args, **kwargs: selection,
    )

    def _pipeline(**kwargs):
        sid = kwargs["snapshot"]["attestation"]["session_id_hash"]
        if sid == blocked_candidate.session_id_hash:
            return {
                "status": "ok",
                "project": _PROJECT,
                "session_ref": couchdb_backfill._safe_session_ref(sid),
                "provider": "codex",
                "counts": {"windows_blocked": 1, "windows_promoted": 0},
                "gaps": (),
                "skipped_operations": [
                    {
                        "operation_ref": "ref:" + "1" * 24,
                        "window_ref": "ref:" + "2" * 24,
                        "stage": "resume_stage",
                        "reason_code": "PiFactOwnershipConflictError",
                    }
                ],
            }
        return {
            "status": "ok",
            "project": _PROJECT,
            "session_ref": couchdb_backfill._safe_session_ref(sid),
            "provider": "codex",
            "counts": {"windows_blocked": 0, "windows_promoted": 1},
            "gaps": (),
            "skipped_operations": [],
        }

    monkeypatch.setattr(couchdb_backfill, "run_pi_window_pipeline", _pipeline)

    class _PilotPg(_SupportPg):
        def acquire_fenced_pi_lease(self, project, session_id_hash, *args, **kwargs):
            return {"project": project, "session_id_hash": session_id_hash}

        def find_fenced_timeline_receipt(self, lease):
            if lease["session_id_hash"] == blocked_candidate.session_id_hash:
                raise PiTimelineReceiptError(
                    "PI timeline has no current promoted receipt",
                    detail_kind="timeline_receipt_unpromoted_only",
                    expected_count=1,
                    actual_count=0,
                )
            return _hash("window"), _hash("operation")

    store = _TimelineStore()
    report = couchdb_backfill.run_couchdb_pi_backfill(
        source_store=object(),
        pg=_PilotPg(),
        store=store,
        client=object(),
        fail_fast=True,
    )

    assert report["status"] == "ok"
    assert "pi_timeline_projection_failed" not in report["pi"]["gaps"]
    assert "gap_diagnostics" not in report["pi"]
    assert len(report["pi"]["skipped_operations"]) == 1
    assert report["pi"]["skipped_operations"][0]["operations"][0]["stage"] == "resume_stage"
    assert (
        report["pi"]["skipped_operations"][0]["operations"][0]["reason_code"]
        == "PiFactOwnershipConflictError"
    )
    assert store.staged == 1
    assert store.promoted == 1
    assert report["scheduler"]["stopped_on_first_failure"] is False
    assert report["scheduler"]["cursor_advance"] == 2
    assert report["pi"]["session_counts"]["graph_promoted"] == 1
    assert report["pi"]["session_counts"]["pg_only"] == 1
    assert report["pi"]["session_counts"]["retry_later"] == 0


def test_backfill_fails_closed_for_unpromoted_only_receipt_without_blocked_operations(
    monkeypatch,
) -> None:
    from agent_knowledge.postgres_store.pi_checkpoint_store import PiTimelineReceiptError

    selection = FeedSelection(
        candidates=(_candidate(),),
        exclusions=(),
        next_cursor=FeedCursor(),
        truncated=False,
        scanned_sessions=1,
    )
    monkeypatch.setattr(
        couchdb_backfill,
        "iter_eligible_session_candidates",
        lambda *args, **kwargs: selection,
    )
    monkeypatch.setattr(
        couchdb_backfill,
        "run_pi_window_pipeline",
        lambda **kwargs: {
            "status": "ok",
            "counts": {"windows_blocked": 0, "windows_promoted": 0},
            "gaps": (),
            "skipped_operations": [],
        },
    )

    class _UnblockedPg(_SupportPg):
        def find_fenced_timeline_receipt(self, lease):
            raise PiTimelineReceiptError(
                "PI timeline has no current promoted receipt",
                detail_kind="timeline_receipt_unpromoted_only",
                expected_count=1,
                actual_count=0,
            )

    store = _TimelineStore()
    report = couchdb_backfill.run_couchdb_pi_backfill(
        source_store=object(), pg=_UnblockedPg(), store=store, client=object()
    )

    assert report["status"] == "failed"
    assert "pi_timeline_projection_failed" in report["pi"]["gaps"]
    assert report["pi"]["gap_diagnostics"] == [
        {
            "reason_code": "pi_timeline_projection_failed",
            "error_class": "PiTimelineReceiptError",
            "top_frame": "couchdb_backfill.py:_project_timeline",
            "detail_kind": "timeline_receipt_unpromoted_only",
            "expected_count": 1,
            "actual_count": 0,
            "stage": "timeline",
        }
    ]
    assert store.staged == 0
    assert store.promoted == 0


@pytest.mark.parametrize(
    "receipt_error_factory",
    [
        lambda cls: cls(
            "PI timeline has no current promoted receipt",
            detail_kind="timeline_receipt_output_join_mismatch",
            expected_count=1,
            actual_count=0,
        ),
        lambda cls: cls(
            "PI timeline has no current promoted receipt",
            detail_kind="timeline_receipt_epoch_ahead",
            expected_count=1,
            actual_count=0,
        ),
        lambda cls: cls(
            "PI timeline has no current promoted receipt",
            detail_kind="timeline_receipt_non_committed_only",
            expected_count=1,
            actual_count=0,
        ),
        lambda cls: cls(
            "PI timeline has no current promoted receipt",
            detail_kind="timeline_receipt_version_scope_mismatch",
            expected_count=1,
            actual_count=0,
        ),
        lambda cls: cls(
            "PI timeline has no current promoted receipt",
            detail_kind="timeline_receipt_missing",
            expected_count=1,
            actual_count=0,
        ),
        lambda _cls: RuntimeError("PI timeline has no current promoted receipt"),
    ],
)
def test_backfill_fails_closed_for_non_unpromoted_receipt_errors_even_with_blocked_operations(
    monkeypatch,
    receipt_error_factory,
) -> None:
    from agent_knowledge.postgres_store.pi_checkpoint_store import PiTimelineReceiptError

    selection = FeedSelection(
        candidates=(_candidate(),),
        exclusions=(),
        next_cursor=FeedCursor(),
        truncated=False,
        scanned_sessions=1,
    )
    monkeypatch.setattr(
        couchdb_backfill,
        "iter_eligible_session_candidates",
        lambda *args, **kwargs: selection,
    )
    monkeypatch.setattr(
        couchdb_backfill,
        "run_pi_window_pipeline",
        lambda **kwargs: {
            "status": "ok",
            "counts": {"windows_blocked": 1, "windows_promoted": 0},
            "gaps": (),
            "skipped_operations": [
                {
                    "operation_ref": "ref:" + "3" * 24,
                    "window_ref": "ref:" + "4" * 24,
                    "stage": "graph_stage",
                    "reason_code": "PiFactOwnershipConflictError",
                }
            ],
        },
    )
    raised = receipt_error_factory(PiTimelineReceiptError)

    class _OtherErrorPg(_SupportPg):
        def find_fenced_timeline_receipt(self, lease):
            raise raised

    store = _TimelineStore()
    report = couchdb_backfill.run_couchdb_pi_backfill(
        source_store=object(), pg=_OtherErrorPg(), store=store, client=object()
    )

    assert report["status"] == "failed"
    assert "pi_timeline_projection_failed" in report["pi"]["gaps"]
    diag = report["pi"]["gap_diagnostics"][0]
    assert diag["reason_code"] == "pi_timeline_projection_failed"
    assert diag["stage"] == "timeline"
    if isinstance(raised, PiTimelineReceiptError):
        assert diag["error_class"] == "PiTimelineReceiptError"
        assert diag["detail_kind"] == raised.detail_kind
        assert diag["expected_count"] == raised.expected_count
        assert diag["actual_count"] == raised.actual_count
    else:
        assert diag["error_class"] == "RuntimeError"
    assert store.staged == 0
    assert store.promoted == 0


def test_backfill_projects_timeline_when_partial_skip_still_has_promoted_receipt(
    monkeypatch,
) -> None:
    selection = FeedSelection(
        candidates=(_candidate(),),
        exclusions=(),
        next_cursor=FeedCursor(),
        truncated=False,
        scanned_sessions=1,
    )
    monkeypatch.setattr(
        couchdb_backfill,
        "iter_eligible_session_candidates",
        lambda *args, **kwargs: selection,
    )
    monkeypatch.setattr(
        couchdb_backfill,
        "run_pi_window_pipeline",
        lambda **kwargs: {
            "status": "ok",
            "project": _PROJECT,
            "session_ref": couchdb_backfill._safe_session_ref(_SESSION),
            "provider": "codex",
            "counts": {"windows_blocked": 1, "windows_promoted": 1},
            "gaps": (),
            "skipped_operations": [
                {
                    "operation_ref": "ref:" + "5" * 24,
                    "window_ref": "ref:" + "6" * 24,
                    "stage": "graph_stage",
                    "reason_code": "PiFactOwnershipConflictError",
                }
            ],
        },
    )
    store = _TimelineStore()
    report = couchdb_backfill.run_couchdb_pi_backfill(
        source_store=object(), pg=_SupportPg(), store=store, client=object()
    )

    assert report["status"] == "ok"
    assert store.staged == 1
    assert store.promoted == 1
    assert report["pi"]["timeline"]["events"] == 2
    assert len(report["pi"]["skipped_operations"]) == 1


def test_backfill_handles_real_checkpoint_store_unpromoted_receipt(monkeypatch) -> None:
    from agent_knowledge.postgres_store.pgvector_store import PgVectorStore

    candidate = _candidate("real-store-unpromoted")
    version = couchdb_backfill.stable_pi_version_key(
        couchdb_backfill.DEFAULT_EXTRACTOR_VERSION,
        couchdb_backfill.DEFAULT_PROMPT_VERSION,
    )
    prefix = "sha256:" + "b" * 64
    cursor_doc = {"source_ordinal": 2, "redacted_utf8_offset": 10, "prefix_digest": prefix}

    class _Cur:
        def __init__(self, responses):
            self.responses = responses
            self.rows = []

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def execute(self, _sql, _params=()):
            self.rows = list(self.responses.pop(0)) if self.responses else []

        def fetchone(self):
            return self.rows.pop(0) if self.rows else None

    class _Conn:
        def __init__(self, responses):
            self.responses = list(responses)

        def cursor(self):
            return _Cur(self.responses)

        def commit(self):
            pass

        def rollback(self):
            pass

        def close(self):
            pass

    def _make_pg():
        responses = [
            [{"write_version_key": version, "generation": 1, "transition_state": "stable"}],
            [{"committed_cursor": cursor_doc}],
            [],
            [
                {
                    "scoped_ops": 1,
                    "committed_ops": 1,
                    "promoted_ops": 0,
                    "epoch_eligible_promoted_ops": 0,
                    "other_version_promoted_ops": 0,
                }
            ],
        ]
        pg = PgVectorStore(dsn="offline-test-only")
        pg._open_connection = lambda: _Conn(responses)  # type: ignore[method-assign]
        snapshot = SimpleNamespace(
            project=_PROJECT,
            active_version_key=version,
            write_version_key=version,
            generation=1,
            registry_epoch=1,
        )
        pg.read_pi_version_snapshot = lambda _project: snapshot  # type: ignore[method-assign]
        pg.acquire_fenced_pi_lease = lambda *_args, **_kwargs: {  # type: ignore[method-assign]
            "project": _PROJECT,
            "version_key": version,
            "session_id_hash": candidate.session_id_hash,
            "owner": "worker-1",
            "generation": 1,
            "lease_epoch": 1,
            "committed_cursor": cursor_doc,
        }
        return pg

    selection = FeedSelection(
        candidates=(candidate,),
        exclusions=(),
        next_cursor=FeedCursor(),
        truncated=False,
        scanned_sessions=1,
    )
    monkeypatch.setattr(
        couchdb_backfill,
        "iter_eligible_session_candidates",
        lambda *args, **kwargs: selection,
    )

    pipeline_state = {"blocked": 0, "skipped": []}
    monkeypatch.setattr(
        couchdb_backfill,
        "run_pi_window_pipeline",
        lambda **kwargs: {
            "status": "ok",
            "project": _PROJECT,
            "session_ref": couchdb_backfill._safe_session_ref(candidate.session_id_hash),
            "provider": "codex",
            "counts": {"windows_blocked": pipeline_state["blocked"], "windows_promoted": 0},
            "gaps": (),
            "skipped_operations": list(pipeline_state["skipped"]),
        },
    )

    store_unblocked = _TimelineStore()
    failed_report = couchdb_backfill.run_couchdb_pi_backfill(
        source_store=object(), pg=_make_pg(), store=store_unblocked, client=object()
    )
    assert failed_report["status"] == "failed"
    assert failed_report["pi"]["gap_diagnostics"] == [
        {
            "reason_code": "pi_timeline_projection_failed",
            "error_class": "PiTimelineReceiptError",
            "top_frame": "pi_checkpoint_store.py:find_fenced_timeline_receipt",
            "detail_kind": "timeline_receipt_unpromoted_only",
            "expected_count": 1,
            "actual_count": 0,
            "stage": "timeline",
        }
    ]
    assert store_unblocked.staged == 0

    pipeline_state["blocked"] = 1
    pipeline_state["skipped"] = [
        {
            "operation_ref": "ref:" + "7" * 24,
            "window_ref": "ref:" + "8" * 24,
            "stage": "resume_stage",
            "reason_code": "PiFactOwnershipConflictError",
        }
    ]
    store_blocked = _TimelineStore()
    ok_report = couchdb_backfill.run_couchdb_pi_backfill(
        source_store=object(), pg=_make_pg(), store=store_blocked, client=object()
    )
    assert ok_report["status"] == "ok"
    assert "pi_timeline_projection_failed" not in ok_report["pi"]["gaps"]
    assert "gap_diagnostics" not in ok_report["pi"]
    assert len(ok_report["pi"]["skipped_operations"]) == 1
    assert store_blocked.staged == 0
    assert store_blocked.promoted == 0
