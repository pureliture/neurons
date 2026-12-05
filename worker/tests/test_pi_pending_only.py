"""Pending-only Pi checkpoint admission and reporting tests; no live services."""

from __future__ import annotations

import hashlib
from collections import Counter
from types import SimpleNamespace

from agent_knowledge.couchdb_source.document_model import (
    SourceDocType,
    build_conversation_chunk_document,
    build_transcript_session_document,
    sha256_hash,
)
from agent_knowledge.couchdb_source.source_store import InMemoryCouchDBSourceStore
from agent_knowledge.llm_brain_core.pi_compact import couchdb_backfill
from agent_knowledge.llm_brain_core.pi_compact.couchdb_feed import (
    EXCLUSION_PI_CHECKPOINT_COMPLETED,
    EXCLUSION_PI_CHECKPOINT_HOLD,
    EXCLUSION_PI_CHECKPOINT_VERSION_MISMATCH,
    EXCLUSION_PI_LEASE_IN_FLIGHT,
    build_source_snapshot,
    iter_eligible_session_candidates,
)
from agent_knowledge.llm_brain_core.pi_compact.correction_cli import load_source_snapshot
from agent_knowledge.llm_brain_core.pi_compact.pi_pending import PiCheckpointAdmission
from agent_knowledge.llm_brain_core.pi_compact.slicer import (
    GENESIS_CURSOR_PREFIX_DIGEST,
    slice_source_stream,
)
from agent_knowledge.session_memory.transcript_model import TranscriptChunk, TranscriptSession


PROJECT = "neurons"
EXTRACTOR = "extractor-v1"
PROMPT = "prompt-v1"


def _hash(label: str) -> str:
    return "sha256:" + hashlib.sha256(label.encode("utf-8")).hexdigest()


def _chunk_body(session_hash: str, start: int, turns: list[tuple[str, str]]) -> str:
    lines = [f"session_id_hash: {session_hash}", f"turn_start_index: {start}"]
    for role, text in turns:
        lines.append("")
        lines.append(f"{role}: {text}")
    return "\n".join(lines)


def _store_with_session(
    *,
    label: str,
    project: str = PROJECT,
    provider: str = "codex",
    turns: list[tuple[str, str]] | None = None,
) -> tuple[InMemoryCouchDBSourceStore, str]:
    store = InMemoryCouchDBSourceStore()
    session_hash = _hash(f"{provider}:{label}")
    store.put(
        build_transcript_session_document(
            session=TranscriptSession(
                session_id_hash=session_hash,
                provider=provider,
                project=project,
                started_at="2026-01-01T00:00:00Z",
                ended_at="2026-01-01T00:10:00Z",
                source_status="source_locator_private_spool_only",
                source_locator_hash=_hash(f"/private/{label}.jsonl"),
                observed_at_start="2026-01-01T00:00:00Z",
                observed_at_end="2026-01-01T00:10:00Z",
            )
        )
    )
    turns = turns or [("user", f"hello {label}"), ("assistant", f"hi {label}")]
    chunk = TranscriptChunk.from_text(
        chunk_id="chunk_1",
        session_id_hash=session_hash,
        provider=provider,
        project=project,
        turn_start_index=1,
        turn_end_index=len(turns),
        text=_chunk_body(session_hash, 1, turns),
        observed_at_start="2026-01-01T00:00:00Z",
        observed_at_end="2026-01-01T00:10:00Z",
    )
    store.put(build_conversation_chunk_document(chunk=chunk))
    return store, session_hash


def _combined_store(labels: list[str]) -> tuple[InMemoryCouchDBSourceStore, list[str]]:
    merged = InMemoryCouchDBSourceStore()
    hashes: list[str] = []
    for label in labels:
        store, session_hash = _store_with_session(label=label)
        hashes.append(session_hash)
        for doc_id, document in store._docs.items():
            merged._docs[doc_id] = document
    return merged, hashes


def _terminal_prefixes(store: InMemoryCouchDBSourceStore) -> dict[str, str]:
    probe = iter_eligible_session_candidates(store, limit=100)
    return {
        candidate.session_id_hash: str(
            build_source_snapshot(candidate)["attestation"]["prefix_digest"]
        )
        for candidate in probe.candidates
    }


def _pair(
    extractor_version: str | None = EXTRACTOR,
    prompt_version: str | None = PROMPT,
):
    return SimpleNamespace(
        extractor_version=extractor_version,
        prompt_version=prompt_version,
    )


def _checkpoint_snapshot(
    *,
    terminal_prefix: str = "",
    committed: int = 1,
    unpromoted: int = 0,
    superseded: int = 0,
    lease_live: bool = False,
    lease_present: bool = True,
    version_pairs: tuple[object, ...] | None = None,
) -> SimpleNamespace:
    lease = None
    if lease_present:
        cursor = SimpleNamespace(
            source_ordinal=99,
            redacted_utf8_offset=17,
            prefix_digest=terminal_prefix,
        )
        lease = SimpleNamespace(
            committed_cursor=cursor,
            prefix_digest=terminal_prefix,
        )
    return SimpleNamespace(
        lease_present=lease_present,
        lease=lease,
        lease_live=lease_live,
        committed_operation_count=committed,
        committed_unpromoted_operation_count=unpromoted,
        superseded_operation_count=superseded,
        committed_version_pairs=(
            (_pair(),) if version_pairs is None else version_pairs
        ),
    )


def _never_started_snapshot() -> SimpleNamespace:
    return _checkpoint_snapshot(
        committed=0,
        lease_present=False,
        version_pairs=(),
    )


class _SnapshotLoader:
    def __init__(self, snapshots: dict[tuple[str, str], object]) -> None:
        self.snapshots = dict(snapshots)
        self.calls: list[tuple[str, tuple[str, ...]]] = []

    def __call__(self, project: str, session_hashes):
        hashes = tuple(session_hashes)
        self.calls.append((project, hashes))
        return {
            (project, session_hash): self.snapshots[(project, session_hash)]
            for session_hash in hashes
            if (project, session_hash) in self.snapshots
        }


def _classify_with_snapshot(snapshot: object | None, *, terminal_prefix: str):
    session_hash = _hash("classification-session")
    loader = _SnapshotLoader(
        {} if snapshot is None else {(PROJECT, session_hash): snapshot}
    )
    admission = PiCheckpointAdmission(
        loader,
        extractor_version=EXTRACTOR,
        prompt_version=PROMPT,
    )
    admission.prepare(((PROJECT, session_hash),))
    return admission.classify(
        project=PROJECT,
        session_id_hash=session_hash,
        terminal_prefix_digest=terminal_prefix,
    )


def test_never_started_session_is_pending() -> None:
    terminal = sha256_hash("terminal")
    decision = _classify_with_snapshot(
        _never_started_snapshot(),
        terminal_prefix=terminal,
    )

    assert decision.selectable is True
    assert decision.state == "incomplete_retryable"


def test_missing_snapshot_lookup_is_hold_unknown_not_pending() -> None:
    terminal = sha256_hash("terminal")
    decision = _classify_with_snapshot(None, terminal_prefix=terminal)

    assert decision.selectable is False
    assert decision.state == "hold_unknown"
    assert decision.reason_code == EXCLUSION_PI_CHECKPOINT_HOLD


def test_expired_lease_without_commits_is_retryable() -> None:
    terminal = sha256_hash("terminal")
    snapshot = _checkpoint_snapshot(
        terminal_prefix=GENESIS_CURSOR_PREFIX_DIGEST,
        committed=0,
        version_pairs=(),
    )

    decision = _classify_with_snapshot(snapshot, terminal_prefix=terminal)

    assert decision.selectable is True
    assert decision.state == "incomplete_retryable"


def test_expired_legacy_empty_prefix_lease_without_commits_is_retryable() -> None:
    terminal = sha256_hash("terminal")
    legacy_empty = "sha256:" + hashlib.sha256(b"").hexdigest()
    snapshot = _checkpoint_snapshot(
        terminal_prefix=legacy_empty,
        committed=0,
        version_pairs=(),
    )

    decision = _classify_with_snapshot(snapshot, terminal_prefix=terminal)

    assert decision.selectable is True
    assert decision.state == "incomplete_retryable"


def test_committed_promoted_version_match_and_terminal_prefix_is_complete() -> None:
    terminal = sha256_hash("terminal")
    snapshot = _checkpoint_snapshot(terminal_prefix=terminal)

    decision = _classify_with_snapshot(snapshot, terminal_prefix=terminal)

    assert decision.selectable is False
    assert decision.state == "complete_for_contract"
    assert decision.reason_code == EXCLUSION_PI_CHECKPOINT_COMPLETED


def test_terminal_mismatch_is_pending_even_at_same_cursor_ordinal() -> None:
    # Regression guard for the ordinal-comparison trap: the cursor ordinal may
    # already name the final record while an intra-record tail is unprocessed.
    terminal = sha256_hash("terminal")
    partial = sha256_hash("partial-prefix")
    snapshot = _checkpoint_snapshot(terminal_prefix=partial)

    decision = _classify_with_snapshot(snapshot, terminal_prefix=terminal)

    assert decision.selectable is True
    assert decision.state == "incomplete_retryable"


def test_split_final_turn_prefix_chain_distinguishes_partial_from_terminal() -> None:
    long_tail = "x" * 160
    store, _session_hash = _store_with_session(
        label="long-final-turn",
        turns=[("user", "hello"), ("assistant", long_tail)],
    )
    candidate = iter_eligible_session_candidates(store, limit=1).candidates[0]
    snapshot = build_source_snapshot(candidate)
    attestation, records = load_source_snapshot(snapshot)

    sliced = slice_source_stream(
        records=records,
        attestation=attestation,
        project=candidate.project,
        provider=candidate.provider,
        session_id_hash=candidate.session_id_hash,
        source_locator_hash=candidate.source_locator_hash,
        redaction_version=attestation.redaction_version,
        committed_cursor=None,
        budget_bytes=24,
    )

    assert sliced.gaps == ()
    assert len(sliced.windows) > 2
    terminal_prefix = attestation.prefix_digest
    final_ordinal = records[-1].source_ordinal
    intra_record_cursors = [
        window.end_cursor
        for window in sliced.windows[:-1]
        if window.end_cursor.source_ordinal == final_ordinal
    ]
    assert intra_record_cursors
    assert all(cursor.prefix_digest != terminal_prefix for cursor in intra_record_cursors)
    assert sliced.windows[-1].end_cursor.prefix_digest == terminal_prefix


def test_committed_but_unpromoted_operation_is_pending_not_complete() -> None:
    terminal = sha256_hash("terminal")
    snapshot = _checkpoint_snapshot(terminal_prefix=terminal, unpromoted=1)

    decision = _classify_with_snapshot(snapshot, terminal_prefix=terminal)

    assert decision.selectable is True
    assert decision.state == "incomplete_retryable"


def test_unpromoted_operation_remains_recoverable_across_version_mismatch() -> None:
    terminal = sha256_hash("terminal")
    snapshot = _checkpoint_snapshot(
        terminal_prefix=terminal,
        unpromoted=1,
        version_pairs=(_pair(extractor_version="extractor-v0"),),
    )

    decision = _classify_with_snapshot(snapshot, terminal_prefix=terminal)

    assert decision.selectable is True
    assert decision.state == "incomplete_retryable"


def test_live_lease_is_in_flight_not_pending_or_complete() -> None:
    terminal = sha256_hash("terminal")
    snapshot = _checkpoint_snapshot(terminal_prefix=terminal, lease_live=True)

    decision = _classify_with_snapshot(snapshot, terminal_prefix=terminal)

    assert decision.selectable is False
    assert decision.state == "in_flight"
    assert decision.reason_code == EXCLUSION_PI_LEASE_IN_FLIGHT


def test_missing_version_legacy_row_is_hold_unknown() -> None:
    terminal = sha256_hash("terminal")
    snapshot = _checkpoint_snapshot(
        terminal_prefix=terminal,
        version_pairs=(_pair(extractor_version=None),),
    )

    decision = _classify_with_snapshot(snapshot, terminal_prefix=terminal)

    assert decision.selectable is False
    assert decision.state == "hold_unknown"
    assert decision.reason_code == EXCLUSION_PI_CHECKPOINT_HOLD


def test_version_mismatch_is_distinct_and_not_auto_selected() -> None:
    terminal = sha256_hash("terminal")
    snapshot = _checkpoint_snapshot(
        terminal_prefix=terminal,
        version_pairs=(_pair(extractor_version="extractor-v0"),),
    )

    decision = _classify_with_snapshot(snapshot, terminal_prefix=terminal)

    assert decision.selectable is False
    assert decision.state == "contract_version_mismatch"
    assert decision.reason_code == EXCLUSION_PI_CHECKPOINT_VERSION_MISMATCH


def test_checkpoint_prepare_groups_multi_project_refs_into_one_bulk_call_per_project() -> None:
    loader = _SnapshotLoader({})
    admission = PiCheckpointAdmission(
        loader,
        extractor_version=EXTRACTOR,
        prompt_version=PROMPT,
    )

    admission.prepare(
        (
            ("project-b", _hash("session-b")),
            ("project-a", _hash("session-a2")),
            ("project-a", _hash("session-a1")),
            ("project-a", _hash("session-a1")),
        )
    )

    assert loader.calls == [
        ("project-a", tuple(sorted((_hash("session-a2"), _hash("session-a1"))))),
        ("project-b", (_hash("session-b"),)),
    ]


def test_completed_sessions_do_not_starve_pending_candidates_within_scan_budget() -> None:
    store, session_hashes = _combined_store([f"bulk-{index}" for index in range(20)])
    terminal = _terminal_prefixes(store)
    ordered = sorted(session_hashes)
    complete = ordered[:18]
    pending = ordered[18:]
    snapshots = {
        (PROJECT, session_hash): _checkpoint_snapshot(
            terminal_prefix=terminal[session_hash]
        )
        for session_hash in complete
    }
    snapshots.update(
        {(PROJECT, session_hash): _never_started_snapshot() for session_hash in pending}
    )
    loader = _SnapshotLoader(snapshots)
    admission = PiCheckpointAdmission(
        loader,
        extractor_version=EXTRACTOR,
        prompt_version=PROMPT,
    )

    selection = iter_eligible_session_candidates(
        store,
        project=PROJECT,
        limit=2,
        scan_limit=20,
        checkpoint_admission=admission,
    )

    assert [candidate.session_id_hash for candidate in selection.candidates] == pending
    assert selection.scanned_sessions == 20
    assert selection.scan_truncated is False
    reasons = Counter(item.reason_code for item in selection.exclusions)
    assert reasons == {EXCLUSION_PI_CHECKPOINT_COMPLETED: 18}
    assert len(loader.calls) == 1
    assert loader.calls[0] == (PROJECT, tuple(ordered))


def test_live_lease_exclusion_does_not_consume_candidate_limit() -> None:
    store, session_hashes = _combined_store(["lease-a", "lease-b", "lease-c"])
    ordered = sorted(session_hashes)
    in_flight = ordered[0]
    pending = ordered[1:]
    snapshots = {
        (PROJECT, in_flight): _checkpoint_snapshot(lease_live=True),
    }
    snapshots.update(
        {(PROJECT, session_hash): _never_started_snapshot() for session_hash in pending}
    )
    loader = _SnapshotLoader(snapshots)
    admission = PiCheckpointAdmission(
        loader,
        extractor_version=EXTRACTOR,
        prompt_version=PROMPT,
    )

    selection = iter_eligible_session_candidates(
        store,
        project=PROJECT,
        limit=2,
        scan_limit=3,
        checkpoint_admission=admission,
    )

    assert [candidate.session_id_hash for candidate in selection.candidates] == pending
    reasons = Counter(item.reason_code for item in selection.exclusions)
    assert reasons == {EXCLUSION_PI_LEASE_IN_FLIGHT: 1}


def test_pending_only_small_scan_cap_adversarial_order_and_cursor_resume() -> None:
    store = InMemoryCouchDBSourceStore()

    def copy_documents(source) -> str:
        session_doc_id = ""
        for doc_id, document in source._docs.items():
            store._docs[doc_id] = document
            if document.get("doc_type") == SourceDocType.TRANSCRIPT_SESSION:
                session_doc_id = str(doc_id)
        return session_doc_id

    session_hashes: list[str] = []
    target_doc_ids: dict[str, str] = {}
    for index in range(6):
        source, session_hash = _store_with_session(label=f"integration-target-{index}")
        session_hashes.append(session_hash)
        target_doc_ids[session_hash] = copy_documents(source)
    out_of_scope_doc_ids: list[str] = []
    for index in range(2):
        source, _ = _store_with_session(
            project="other-project",
            label=f"integration-out-{index}",
        )
        out_of_scope_doc_ids.append(copy_documents(source))

    expected = sorted(session_hashes)
    adversarial_order = out_of_scope_doc_ids + [
        target_doc_ids[session_hash] for session_hash in reversed(expected)
    ]

    class AdversarialScanStore:
        def __init__(self, inner, ordered_doc_ids: list[str]) -> None:
            self._inner = inner
            self._rank = {
                doc_id: index for index, doc_id in enumerate(ordered_doc_ids)
            }

        def iter_by_type(self, doc_type, **kwargs):
            documents = list(self._inner.iter_by_type(doc_type, **kwargs))
            documents.sort(
                key=lambda document: (
                    self._rank.get(str(document.get("_id") or ""), len(self._rank)),
                    str(document.get("_id") or ""),
                )
            )
            yield from documents

        def __getattr__(self, name):
            return getattr(self._inner, name)

    scan_store = AdversarialScanStore(store, adversarial_order)
    terminal = _terminal_prefixes(store)
    complete = expected[:2]
    pending = expected[2:]
    snapshots = {
        (PROJECT, session_hash): _checkpoint_snapshot(
            terminal_prefix=terminal[session_hash]
        )
        for session_hash in complete
    }
    snapshots.update(
        {(PROJECT, session_hash): _never_started_snapshot() for session_hash in pending}
    )

    pages = []
    loader_calls: list[list[tuple[str, tuple[str, ...]]]] = []
    seen: list[str] = []
    token = ""
    for _ in range(4):
        loader = _SnapshotLoader(snapshots)
        admission = PiCheckpointAdmission(
            loader,
            extractor_version=EXTRACTOR,
            prompt_version=PROMPT,
        )
        page = iter_eligible_session_candidates(
            scan_store,
            project=PROJECT,
            limit=1,
            scan_limit=4,
            cursor=token,
            checkpoint_admission=admission,
        )
        assert len(page.candidates) == 1
        pages.append(page)
        loader_calls.append(loader.calls)
        seen.append(page.candidates[0].session_id_hash)
        token = page.next_cursor.token()

    assert seen == pending
    assert [page.scanned_sessions for page in pages] == [4, 3, 2, 1]
    assert [page.scan_truncated for page in pages] == [True, False, False, False]
    assert loader_calls == [
        [(PROJECT, tuple(expected[:4]))],
        [(PROJECT, tuple(expected[3:]))],
        [(PROJECT, tuple(expected[4:]))],
        [(PROJECT, (expected[5],))],
    ]
    assert [
        candidate.session_id_hash for candidate in pages[0].timeline_candidates
    ] == complete
    reasons = Counter(item.reason_code for item in pages[0].exclusions)
    assert reasons == {EXCLUSION_PI_CHECKPOINT_COMPLETED: 2}
    assert all(not page.exclusions for page in pages[1:])

    final_loader = _SnapshotLoader(snapshots)
    final_admission = PiCheckpointAdmission(
        final_loader,
        extractor_version=EXTRACTOR,
        prompt_version=PROMPT,
    )
    final = iter_eligible_session_candidates(
        scan_store,
        project=PROJECT,
        limit=1,
        scan_limit=4,
        cursor=token,
        checkpoint_admission=final_admission,
    )
    assert final.candidates == ()
    assert final.scanned_sessions == 0
    assert final.scan_truncated is False


class _TimelineStore:
    def __init__(
        self,
        *,
        current_sessions: set[str] | None = None,
        fail_sessions: set[str] | None = None,
    ) -> None:
        self.current_sessions = set(current_sessions or ())
        self.fail_sessions = set(fail_sessions or ())
        self.current_checks: list[str] = []
        self.staged_sessions: list[str] = []
        self.promoted_sessions: list[str] = []

    def session_timeline_is_current(self, *args) -> bool:
        session_hash = str(args[1]) if len(args) > 1 else ""
        self.current_checks.append(session_hash)
        return session_hash in self.current_sessions

    def stage_session_timeline(self, timeline) -> None:
        if timeline.session_id_hash in self.fail_sessions:
            raise RuntimeError("boom")
        self.staged_sessions.append(timeline.session_id_hash)

    def promote_session_timeline(self, *args) -> None:
        self.promoted_sessions.append(str(args[1]) if len(args) > 1 else "")


class _BackfillPg:
    def __init__(self, snapshots: dict[tuple[str, str], object]) -> None:
        self.loader = _SnapshotLoader(snapshots)

    def load_pi_session_checkpoint_snapshot(self, project: str, session_hashes):
        return self.loader(project, session_hashes)

    def promoted_pi_support_ordinals(self, project: str, session_id_hash: str) -> set[int]:
        return {1, 2}


def _two_session_backfill_fixture() -> tuple[
    InMemoryCouchDBSourceStore,
    str,
    str,
    dict[tuple[str, str], object],
]:
    store, session_hashes = _combined_store(["report-a", "report-b"])
    terminal = _terminal_prefixes(store)
    ordered = sorted(session_hashes)
    complete, pending = ordered
    snapshots = {
        (PROJECT, complete): _checkpoint_snapshot(
            terminal_prefix=terminal[complete]
        ),
        (PROJECT, pending): _never_started_snapshot(),
    }
    return store, complete, pending, snapshots


def test_pending_only_dry_run_and_execution_report_checkpoint_exclusions(monkeypatch) -> None:
    store, complete, pending, snapshots = _two_session_backfill_fixture()
    pipeline_calls: list[str] = []

    def _pipeline(**kwargs):
        session_hash = str(kwargs["snapshot"]["attestation"]["session_id_hash"])
        pipeline_calls.append(session_hash)
        return {"status": "ok", "counts": {"windows_promoted": 1}, "gaps": ()}

    monkeypatch.setattr(couchdb_backfill, "run_pi_window_pipeline", _pipeline)

    dry_pg = _BackfillPg(snapshots)
    dry = couchdb_backfill.run_couchdb_pi_backfill(
        source_store=store,
        pg=dry_pg,
        store=None,
        client=None,
        project=PROJECT,
        limit=1,
        scan_limit=2,
        dry_run_select=True,
        pending_only=True,
        extractor_version=EXTRACTOR,
        prompt_version=PROMPT,
    )

    assert pipeline_calls == []
    assert len(dry_pg.loader.calls) == 1
    assert dry["mutation_performed"] is False
    assert dry["selection"]["scanned_sessions"] == 2
    assert dry["selection"]["materialized_candidates"] == 2
    assert dry["selection"]["checkpoint_excluded_sessions"] == 1
    assert dry["selection"]["checkpoint_exclusion_reasons"] == {
        EXCLUSION_PI_CHECKPOINT_COMPLETED: 1
    }
    assert dry["selection"]["pending_selected_sessions"] == 1
    assert dry["selection"]["eligible_sessions"] == 1
    assert len(dry["selection"]["sessions"]) == 1
    assert dry["selection"]["checkpoint_complete_timeline_sessions"] == 1
    dry_lane = dry["checkpoint_complete_timeline"]
    assert dry_lane["eligible_sessions"] == 1
    assert dry_lane["checked_sessions"] == 0
    assert dry_lane["current_sessions"] == 0
    assert dry_lane["repaired_sessions"] == 0
    assert dry_lane["failed_sessions"] == 0
    assert [item["timeline_status"] for item in dry_lane["sessions"]] == ["would_check"]

    execution_pg = _BackfillPg(snapshots)
    execution_store = _TimelineStore()
    result = couchdb_backfill.run_couchdb_pi_backfill(
        source_store=store,
        pg=execution_pg,
        store=execution_store,
        client=object(),
        project=PROJECT,
        limit=1,
        scan_limit=2,
        pending_only=True,
        extractor_version=EXTRACTOR,
        prompt_version=PROMPT,
    )

    assert pipeline_calls == [pending]
    assert complete not in pipeline_calls
    assert complete in execution_store.staged_sessions
    assert complete in execution_store.promoted_sessions
    assert len(execution_pg.loader.calls) == 1
    assert result["selection"]["scanned_sessions"] == 2
    assert result["selection"]["materialized_candidates"] == 2
    assert result["selection"]["checkpoint_excluded_sessions"] == 1
    assert result["selection"]["checkpoint_exclusion_reasons"] == {
        EXCLUSION_PI_CHECKPOINT_COMPLETED: 1
    }
    assert result["selection"]["pending_selected_sessions"] == 1
    assert result["selection"]["eligible_sessions"] == 1
    assert result["selection"]["checkpoint_complete_timeline_sessions"] == 1
    lane = result["checkpoint_complete_timeline"]
    assert lane["eligible_sessions"] == 1
    assert lane["checked_sessions"] == 1
    assert lane["current_sessions"] == 0
    assert lane["repaired_sessions"] == 1
    assert lane["failed_sessions"] == 0
    assert [item["timeline_status"] for item in lane["sessions"]] == ["repaired"]
    assert lane["sessions"][0]["session_ref"] == complete[:15] + "…"


def test_pending_only_complete_only_timeline_repair_is_successful_without_extraction(monkeypatch) -> None:
    store, complete = _store_with_session(label="complete-only")
    terminal = _terminal_prefixes(store)[complete]
    snapshots = {
        (PROJECT, complete): _checkpoint_snapshot(terminal_prefix=terminal),
    }

    def _must_not_extract(**kwargs):
        raise AssertionError("complete checkpoint must not enter extraction")

    monkeypatch.setattr(couchdb_backfill, "run_pi_window_pipeline", _must_not_extract)
    timeline_store = _TimelineStore()

    result = couchdb_backfill.run_couchdb_pi_backfill(
        source_store=store,
        pg=_BackfillPg(snapshots),
        store=timeline_store,
        client=object(),
        project=PROJECT,
        limit=1,
        scan_limit=1,
        pending_only=True,
        extractor_version=EXTRACTOR,
        prompt_version=PROMPT,
    )

    assert result["status"] == "ok"
    assert timeline_store.staged_sessions == [complete]
    assert timeline_store.promoted_sessions == [complete]
    lane = result["checkpoint_complete_timeline"]
    assert lane["eligible_sessions"] == 1
    assert lane["checked_sessions"] == 1
    assert lane["repaired_sessions"] == 1
    assert lane["failed_sessions"] == 0


def test_pending_only_complete_current_timeline_short_circuits_without_duplicate_writes(monkeypatch) -> None:
    store, complete, _pending, snapshots = _two_session_backfill_fixture()

    def _pipeline(**kwargs):
        return {"status": "ok", "counts": {"windows_promoted": 1}, "gaps": ()}

    monkeypatch.setattr(couchdb_backfill, "run_pi_window_pipeline", _pipeline)
    timeline_store = _TimelineStore(current_sessions={complete})

    result = couchdb_backfill.run_couchdb_pi_backfill(
        source_store=store,
        pg=_BackfillPg(snapshots),
        store=timeline_store,
        client=object(),
        project=PROJECT,
        limit=1,
        scan_limit=2,
        pending_only=True,
        extractor_version=EXTRACTOR,
        prompt_version=PROMPT,
    )

    assert complete in timeline_store.current_checks
    assert complete not in timeline_store.staged_sessions
    assert complete not in timeline_store.promoted_sessions
    lane = result["checkpoint_complete_timeline"]
    assert lane["eligible_sessions"] == 1
    assert lane["checked_sessions"] == 1
    assert lane["current_sessions"] == 1
    assert lane["repaired_sessions"] == 0
    assert lane["failed_sessions"] == 0
    assert [item["timeline_status"] for item in lane["sessions"]] == ["current"]


def test_pending_only_complete_timeline_failure_is_reported_without_extraction(monkeypatch) -> None:
    store, complete = _store_with_session(label="complete-fails")
    terminal = _terminal_prefixes(store)[complete]
    snapshots = {
        (PROJECT, complete): _checkpoint_snapshot(terminal_prefix=terminal),
    }

    def _must_not_extract(**kwargs):
        raise AssertionError("complete checkpoint must not enter extraction")

    monkeypatch.setattr(couchdb_backfill, "run_pi_window_pipeline", _must_not_extract)
    timeline_store = _TimelineStore(fail_sessions={complete})

    result = couchdb_backfill.run_couchdb_pi_backfill(
        source_store=store,
        pg=_BackfillPg(snapshots),
        store=timeline_store,
        client=object(),
        project=PROJECT,
        limit=1,
        scan_limit=1,
        pending_only=True,
        extractor_version=EXTRACTOR,
        prompt_version=PROMPT,
    )

    assert result["status"] == "failed"
    assert timeline_store.staged_sessions == []
    assert timeline_store.promoted_sessions == []
    lane = result["checkpoint_complete_timeline"]
    assert lane["eligible_sessions"] == 1
    assert lane["checked_sessions"] == 1
    assert lane["current_sessions"] == 0
    assert lane["repaired_sessions"] == 0
    assert lane["failed_sessions"] == 1
    assert lane["sessions"][0]["timeline_status"] == "failed"
    assert lane["sessions"][0]["reason_code"] == "pi_timeline_projection_failed"


def test_pending_only_noncomplete_checkpoint_exclusions_get_no_timeline_attempt(monkeypatch) -> None:
    store, session_hashes = _combined_store(["in-flight", "hold", "mismatch"])
    terminal = _terminal_prefixes(store)
    in_flight, hold, mismatch = session_hashes
    snapshots = {
        (PROJECT, in_flight): _checkpoint_snapshot(lease_live=True),
        (PROJECT, mismatch): _checkpoint_snapshot(
            terminal_prefix=terminal[mismatch],
            version_pairs=(_pair("extractor-old", PROMPT),),
        ),
    }

    def _must_not_extract(**kwargs):
        raise AssertionError("non-complete exclusions must not enter extraction")

    monkeypatch.setattr(couchdb_backfill, "run_pi_window_pipeline", _must_not_extract)
    timeline_store = _TimelineStore()

    result = couchdb_backfill.run_couchdb_pi_backfill(
        source_store=store,
        pg=_BackfillPg(snapshots),
        store=timeline_store,
        client=object(),
        project=PROJECT,
        limit=3,
        scan_limit=3,
        pending_only=True,
        extractor_version=EXTRACTOR,
        prompt_version=PROMPT,
    )

    assert timeline_store.current_checks == []
    assert timeline_store.staged_sessions == []
    assert timeline_store.promoted_sessions == []
    assert result["selection"]["checkpoint_exclusion_reasons"] == {
        EXCLUSION_PI_LEASE_IN_FLIGHT: 1,
        EXCLUSION_PI_CHECKPOINT_HOLD: 1,
        EXCLUSION_PI_CHECKPOINT_VERSION_MISMATCH: 1,
    }
    lane = result["checkpoint_complete_timeline"]
    assert lane["eligible_sessions"] == 0
    assert lane["checked_sessions"] == 0
    assert lane["sessions"] == []
    assert hold not in timeline_store.current_checks


def test_pending_only_off_does_not_read_checkpoint_and_preserves_selection(monkeypatch) -> None:
    store, _complete, _pending, snapshots = _two_session_backfill_fixture()
    pipeline_calls: list[str] = []

    def _pipeline(**kwargs):
        pipeline_calls.append(str(kwargs["snapshot"]["attestation"]["session_id_hash"]))
        return {"status": "ok", "counts": {"windows_promoted": 1}, "gaps": ()}

    class _MustNotLoad:
        def load_pi_session_checkpoint_snapshot(self, *args):
            raise AssertionError("pending-only off must not read checkpoint snapshots")

        def promoted_pi_support_ordinals(self, project: str, session_id_hash: str) -> set[int]:
            return {1, 2}

    monkeypatch.setattr(couchdb_backfill, "run_pi_window_pipeline", _pipeline)

    result = couchdb_backfill.run_couchdb_pi_backfill(
        source_store=store,
        pg=_MustNotLoad(),
        store=_TimelineStore(),
        client=object(),
        project=PROJECT,
        limit=2,
        scan_limit=2,
        pending_only=False,
    )

    assert len(pipeline_calls) == 2
    assert result["selection"]["eligible_sessions"] == 2
    assert "checkpoint_exclusion_reasons" not in result["selection"]
    assert "pending_selected_sessions" not in result["selection"]
    assert "checkpoint_complete_timeline" not in result


def test_cli_pending_only_dry_run_uses_pg_snapshot_reader_without_runtime(monkeypatch, capsys) -> None:
    from agent_knowledge.llm_brain_core import couchdb_projection_cli
    from agent_knowledge.llm_brain_core.pi_compact import correction_cli

    source_store = object()
    pg_reader = object()
    captured: dict[str, object] = {}
    runtime_calls: list[object] = []

    monkeypatch.setattr(
        couchdb_projection_cli,
        "_build_source_store",
        lambda **kwargs: source_store,
    )
    monkeypatch.setattr(
        correction_cli,
        "build_pi_pg_authority",
        lambda **kwargs: pg_reader,
    )

    def _runtime(**kwargs):
        runtime_calls.append(kwargs)
        raise AssertionError("dry-run must not construct Neo4j/model runtime")

    monkeypatch.setattr(correction_cli, "build_pi_runtime", _runtime)

    def _backfill(**kwargs):
        captured.update(kwargs)
        return {"status": "ok", "selection": {}}

    monkeypatch.setattr(couchdb_backfill, "run_couchdb_pi_backfill", _backfill)

    exit_code = couchdb_projection_cli.main(
        [
            "--ledger",
            "unused.sqlite",
            "--pi-couchdb",
            "--dry-run-select",
            "--pending-only",
            "--pg-dsn",
            "test-dsn",
        ]
    )

    assert exit_code == 0
    assert runtime_calls == []
    assert captured["source_store"] is source_store
    assert captured["pg"] is pg_reader
    assert captured["pending_only"] is True
    assert captured["dry_run_select"] is True
    assert captured["extractor_version"]
    assert captured["prompt_version"]
