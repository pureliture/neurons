"""Lane-2 review regressions for timeline cache, recall disputes, and recovery."""

from __future__ import annotations

import hashlib
from dataclasses import replace
from types import SimpleNamespace

import psycopg
import pytest

import agent_knowledge.llm_brain_core.pi_compact.adapter as pi_adapter
from agent_knowledge.llm_brain_core.pi_compact.adapter import PiNeo4jGraphMemoryAdapter
from agent_knowledge.llm_brain_core.pi_compact.correction import resume_corrections
from agent_knowledge.llm_brain_core.pi_compact.correction import correct_fact
from agent_knowledge.llm_brain_core.pi_compact.models import stable_operation_id, stable_pi_version_key
from agent_knowledge.llm_brain_core.pi_compact.neo4j_store import (
    PiNeo4jStore,
    PiEventCandidate,
    PiStoreError,
    _cached_event_fact_projection_matches,
    _correction_carryover_permitted,
)
from agent_knowledge.postgres_store.pi_version_migration import migrate_pi_project
from test_pi_cross_store_isolation_integration import (
    _commit_case, _commit_two_fact_case, _finish_graph_phase, _project_committed, _project_prompt_timeline,
)
from test_pi_registry_postgres_integration import disposable_postgres, pg_project
from test_pi_support_neo4j_integration import disposable_identity, isolated_graph
from test_pi_version_migration import _recall, _seed_legacy, migration_project, migration_schema

__all__ = [
    "disposable_postgres", "pg_project", "disposable_identity", "isolated_graph",
    "migration_project", "migration_schema",
]

_PROJECT = "neurons"
_SESSION = "sha256:" + "a" * 64
_VERSION = "sha256:" + "d" * 64


def _hash(label: str) -> str:
    return "sha256:" + hashlib.sha256(label.encode("utf-8")).hexdigest()


def test_prepare_preserves_exact_version_strings_for_lease_key_matching() -> None:
    extractor_version = " extractor-v1 "
    prompt_version = " prompt-v2 "
    expected_version_key = stable_pi_version_key(extractor_version, prompt_version)
    lease = {
        "version_key": expected_version_key,
        "generation": 3,
        "lease_epoch": 1,
        "project": _PROJECT,
        "session_id_hash": _SESSION,
    }
    window = {
        "window_id": _hash("window"),
        "project": _PROJECT,
        "session_id_hash": _SESSION,
        "provider": "synthetic",
    }
    result = {
        "operation_id": _hash("operation"),
        "extractor_version": extractor_version,
        "prompt_version": prompt_version,
        "entities": [],
        "facts": [],
    }

    payload = PiNeo4jStore._prepare(lease, window, result)

    assert payload["extractor_version"] == extractor_version
    assert payload["prompt_version"] == prompt_version
    assert payload["version_key"] == expected_version_key


def _projection_fact(fact_id: str, currentness: str, text: str, asserted_at: str = ""):
    return {"fact_id": fact_id, "currentness": currentness, "fact_text": text, "asserted_at": asserted_at}


def test_legacy_event_cache_allows_preexisting_history_to_be_absent() -> None:
    # T29: the fact was already history when the timeline was first attached,
    # so the cache honestly never contained it.
    candidates = [_projection_fact("fact-old", "history", "old fact")]
    assert _cached_event_fact_projection_matches(candidates, [], [], "")


def test_legacy_event_cache_still_explains_history_that_was_attached() -> None:
    # T28: a fact attached while current can later become history; its active
    # support chain must still explain the cache entry instead of being dropped.
    candidates = [
        _projection_fact("fact-old", "history", "old fact", "2026-01-01T00:00:00Z"),
        _projection_fact("fact-current", "current", "current fact", "2026-01-01T00:01:00Z"),
    ]
    assert _cached_event_fact_projection_matches(
        candidates,
        ["fact-old", "fact-current"],
        ["old fact", "current fact"],
        " old fact current fact",
    )


def test_legacy_event_cache_still_requires_live_current_facts_and_known_entries() -> None:
    current = _projection_fact("fact-current", "current", "current fact")
    history = _projection_fact("fact-old", "history", "old fact")
    assert not _cached_event_fact_projection_matches([current], [], [], "")
    assert not _cached_event_fact_projection_matches([history], ["fact-missing"], ["old fact"], " old fact")
    assert not _cached_event_fact_projection_matches([current], ["fact-current"], ["wrong"], " wrong")


def _support_row(*, active, disputed, deactivated_by=""):
    return {"active": active, "disputed": disputed, "deactivated_by": deactivated_by}


def test_carryover_permitted_for_untouched_non_target_fact() -> None:
    # T02 shape: a different fact in the corrected window keeps live supports
    # and no deactivation stamp from this correction.
    supports = [_support_row(active=True, disputed=False)]
    assert _correction_carryover_permitted(supports, "pi-correction:test")


def test_carryover_permitted_after_full_owning_deactivation() -> None:
    # T36's required survivor: every owning support is disputed by the same
    # correction, so remaining live foreign representations may carry over.
    supports = [_support_row(active=False, disputed=True, deactivated_by="pi-correction:test")]
    assert _correction_carryover_permitted(supports, "pi-correction:test")


def test_carryover_rejected_for_partially_deactivated_owning_supports() -> None:
    # T36 core: support A disputed+deactivated, support B still live in the
    # same owning operation.  Carryover would retire B without a dispute.
    supports = [
        _support_row(active=False, disputed=True, deactivated_by="pi-correction:test"),
        _support_row(active=True, disputed=False),
    ]
    assert not _correction_carryover_permitted(supports, "pi-correction:test")


def test_carryover_ignores_stamps_from_other_corrections() -> None:
    supports = [
        _support_row(active=False, disputed=True, deactivated_by="pi-correction:earlier"),
        _support_row(active=True, disputed=False),
    ]
    assert _correction_carryover_permitted(supports, "pi-correction:test")


class _RecallPg:
    def __init__(self, accepted: set[str], disputed: tuple[str, ...]) -> None:
        self.accepted = accepted
        self.disputed = disputed

    def read_pi_version_snapshot(self, project):
        return SimpleNamespace(
            project=project,
            active_version_key=_VERSION,
            write_version_key=_VERSION,
            generation=7,
            registry_epoch=1,
        )

    def verify_fenced_pi_supports(self, project, triples, **kwargs):
        return {item[2] for item in triples if item[2] in self.accepted}

    def pending_pi_dispute_actions(self, project, version_key, generation):
        if not self.disputed:
            return ()
        return (("pi-correction:test", "fact-a", self.disputed, _hash("action")),)


class _RecallStore:
    def __init__(self, events) -> None:
        self.events = list(events)

    def query_fact_candidates(self, *args, **kwargs):
        return []

    def query_event_candidates(self, *args, **kwargs):
        return list(self.events)


def _recall_event(support_a: str, support_b: str) -> PiEventCandidate:
    return PiEventCandidate(
        event_id=_hash("event"),
        version_key=_VERSION,
        generation=7,
        project=_PROJECT,
        session_id_hash=_SESSION,
        provider="synthetic",
        role="response",
        ordinal=1,
        observed_at="2026-01-01T00:00:00Z",
        timestamp_quality="exact_turn_ts",
        content_hash=_hash("content"),
        fact_ids=("fact-a", "fact-b"),
        fact_texts=("alpha fact", "beta fact"),
        support_triples=(
            (_hash("window"), _hash("op"), support_a),
            (_hash("window"), _hash("op"), support_b),
        ),
        support_fact_ids=((support_a, "fact-a"), (support_b, "fact-b")),
    )


def test_recall_keeps_event_and_verified_facts_while_dispute_is_inflight() -> None:
    support_a, support_b = _hash("support-a"), _hash("support-b")
    event = _recall_event(support_a, support_b)
    adapter = PiNeo4jGraphMemoryAdapter(
        _RecallStore([event]),
        _RecallPg(accepted={support_b}, disputed=(support_a,)),
        read_allowlist=(_PROJECT,),
    )

    result = adapter.search_context(
        brain_id=_PROJECT,
        query="fact",
        entity_types=["PiTimelineEvent"],
    )

    assert result.status == "available"
    assert len(result.episodes) == 1
    assert result.episodes[0].payload["fact_ids"] == ["fact-b"]
    assert result.episodes[0].payload["fact_texts"] == ["beta fact"]


def test_recall_still_fails_closed_when_missing_support_is_not_disputed() -> None:
    support_a, support_b = _hash("support-a"), _hash("support-b")
    adapter = PiNeo4jGraphMemoryAdapter(
        _RecallStore([_recall_event(support_a, support_b)]),
        _RecallPg(accepted={support_b}, disputed=()),
        read_allowlist=(_PROJECT,),
    )

    result = adapter.search_context(
        brain_id=_PROJECT,
        query="fact",
        entity_types=["PiTimelineEvent"],
    )

    assert result.status == "error"
    assert result.episodes == ()
    assert result.details == ("pi_unavailable",)


def test_event_verification_chunks_large_session_support_batches(monkeypatch) -> None:
    support_a, support_b = _hash("support-a"), _hash("support-b")
    first = _recall_event(support_a, support_b)
    calls = []

    class Pg(_RecallPg):
        def verify_fenced_pi_supports(self, project, triples, **kwargs):
            calls.append(tuple(triples))
            return {item[2] for item in triples}

    monkeypatch.setattr(pi_adapter, "_PI_SUPPORT_VERIFY_BATCH_SIZE", 1)
    adapter = PiNeo4jGraphMemoryAdapter(_RecallStore([]), Pg(accepted=set(), disputed=()))
    episodes = adapter._verified_events(_PROJECT, [first], version_key=_VERSION, generation=7)

    assert len(episodes) == 1
    assert len(calls) == 2
    assert all(len(call) == 1 for call in calls)


def test_recall_filters_duplicate_fact_text_by_fact_id() -> None:
    support_a, support_b = _hash("support-a"), _hash("support-b")
    event = replace(
        _recall_event(support_a, support_b),
        fact_texts=("shared fact",),
        fact_text_by_id=(("fact-a", "shared fact"), ("fact-b", "shared fact")),
    )
    adapter = PiNeo4jGraphMemoryAdapter(
        _RecallStore([event]),
        _RecallPg(accepted={support_b}, disputed=(support_a,)),
        read_allowlist=(_PROJECT,),
    )

    result = adapter.search_context(brain_id=_PROJECT, query="fact", entity_types=["PiTimelineEvent"])

    assert result.status == "available"
    assert result.episodes[0].payload["fact_ids"] == ["fact-b"]
    assert result.episodes[0].payload["fact_texts"] == ["shared fact"]


def test_recall_keeps_verified_facts_while_dispute_is_pending() -> None:
    support_a, support_b = _hash("support-a"), _hash("support-b")

    class Pg(_RecallPg):
        def pending_pi_dispute_actions(self, project, version_key, generation):
            return (("pi-correction:test", "fact-a", self.disputed, ""),)

    adapter = PiNeo4jGraphMemoryAdapter(
        _RecallStore([_recall_event(support_a, support_b)]),
        Pg(accepted={support_b}, disputed=(support_a,)),
        read_allowlist=(_PROJECT,),
    )

    result = adapter.search_context(brain_id=_PROJECT, query="fact", entity_types=["PiTimelineEvent"])

    assert result.status == "available"
    assert result.episodes[0].payload["fact_ids"] == ["fact-b"]


def test_exact_event_query_preserves_identifier_spelling() -> None:
    captured = {}

    class Session:
        def __enter__(self):
            return self
        def __exit__(self, *args):
            return False
        def execute_read(self, work, payload):
            captured.update(payload)
            return []

    store = PiNeo4jStore(driver=object(), read_allowlist=(_PROJECT,))
    store._session = lambda: Session()
    assert store.query_event_candidates(_PROJECT, "  MIXED-Case-ID  ", exact=True, version_key=_VERSION, generation=7) == ()
    assert captured["q"] == "  MIXED-Case-ID  "

    captured.clear()
    assert store.query_event_candidates(_PROJECT, "  MIXED-Case-ID  ", exact=False, version_key=_VERSION, generation=7) == ()
    assert captured["q"] == "mixed-case-id"


def test_cached_event_projection_allows_repeated_support_candidate_rows() -> None:
    candidate = {
        "fact_id": "fact-a", "fact_text": "shared fact", "asserted_at": "2026-01-01T00:00:00Z",
        "currentness": "current",
    }
    assert _cached_event_fact_projection_matches(
        [candidate, dict(candidate)], ["fact-a"], ["shared fact"], " shared fact",
    )


def test_get_episode_by_id_requests_exact_event_match() -> None:
    calls = []

    class Store(_RecallStore):
        def query_event_candidates(self, project, query, **kwargs):
            calls.append((query, kwargs))
            return []

    adapter = PiNeo4jGraphMemoryAdapter(
        Store([]),
        _RecallPg(accepted=set(), disputed=()),
        read_allowlist=(_PROJECT,),
    )

    assert adapter.get_episodes_by_ids(["pi_event:" + _hash("event")], brain_id=_PROJECT) == ()
    assert calls
    assert calls[0][1]["exact"] is True


def test_event_verification_batches_support_checks_per_session() -> None:
    support_a, support_b = _hash("support-a"), _hash("support-b")
    first = _recall_event(support_a, support_b)
    second = replace(first, event_id=_hash("event-two"), ordinal=2)
    calls = []

    class Pg(_RecallPg):
        def verify_fenced_pi_supports(self, project, triples, **kwargs):
            calls.append(tuple(triples))
            return {item[2] for item in triples}

    adapter = PiNeo4jGraphMemoryAdapter(_RecallStore([]), Pg(accepted=set(), disputed=()))
    episodes = adapter._verified_events(
        _PROJECT,
        [first, second],
        version_key=_VERSION,
        generation=7,
    )

    assert len(episodes) == 2
    assert len(calls) == 1


class _Rows:
    def __init__(self, rows):
        self.rows = rows

    def __iter__(self):
        return iter(self.rows)

    def single(self):
        return self.rows[0] if self.rows else None


class _DeactivateTx:
    def __init__(self, support, operation, target) -> None:
        self.support = support
        self.operation = operation
        self.target = target
        self.cyphers = []

    def run(self, cypher, params=None):
        self.cyphers.append(cypher)
        if "RETURN sid AS support_id" in cypher:
            sid = (params or {}).get("support_ids", [self.support["support_id"]])[0]
            return _Rows([{"support_id": sid, "support": self.support, "operation": self.operation, "targets": [self.target]}])
        return _Rows([])


def _deactivation_fixture(*, active: bool, deactivated_by: str):
    sid = _hash("support")
    correlation = {
        "project": _PROJECT,
        "version_key": _VERSION,
        "session_id_hash": _SESSION,
        "window_id": _hash("window"),
        "operation_id": _hash("op"),
    }
    support = {
        **correlation,
        "support_id": sid,
        "fact_id": "fact-a",
        "entity_key": "",
        "active": active,
        "disputed": not active,
        "deactivated_by": deactivated_by,
    }
    operation = {**correlation, "generation": 7}
    target = {"project": _PROJECT, "version_key": _VERSION, "fact_id": "fact-a"}
    return sid, support, operation, target


def test_deactivation_replay_accepts_exact_committed_end_state_without_pg_receipt() -> None:
    correction = "pi-correction:test"
    sid, support, operation, target = _deactivation_fixture(active=False, deactivated_by=correction)
    tx = _DeactivateTx(support, operation, target)

    class Pg:
        def verify_fenced_pi_supports(self, *args, **kwargs):
            raise AssertionError("superseded receipt cannot verify this support")

    PiNeo4jStore._deactivate_tx(
        tx,
        {
            "project": _PROJECT,
            "version_key": _VERSION,
            "generation": 7,
            "support_ids": (sid,),
            "correction_id": correction,
        },
        Pg(),
    )

    assert not any("s.active=false" in cypher for cypher in tx.cyphers)


def test_deactivation_replay_still_requires_pg_when_end_state_does_not_match() -> None:
    correction = "pi-correction:test"
    sid, support, operation, target = _deactivation_fixture(active=True, deactivated_by="")
    tx = _DeactivateTx(support, operation, target)

    class Pg:
        def verify_fenced_pi_supports(self, project, triples, **kwargs):
            return {item[2] for item in triples}

    PiNeo4jStore._deactivate_tx(
        tx,
        {
            "project": _PROJECT,
            "version_key": _VERSION,
            "generation": 7,
            "support_ids": (sid,),
            "correction_id": correction,
        },
        Pg(),
    )

    assert any("s.active=false" in cypher for cypher in tx.cyphers)


def test_migration_allows_history_fact_absent_from_initial_timeline_cache(migration_project, isolated_graph) -> None:
    """T29 integration shape: history-before-attachment is not mandatory cache content."""
    dsn, project = migration_project
    driver, _ = isolated_graph
    store, _result, _prepared = _seed_legacy(dsn, driver, project)
    graph = PiNeo4jStore(driver=driver, read_allowlist=(project,))
    try:
        with driver.session() as session:
            session.run("MATCH (f:PiFact {project:$p}) SET f.currentness='history'", p=project).consume()
            session.run(
                "MATCH (e:PiEvent {project:$p}) SET e.fact_ids=[], e.fact_texts=[], e.search_text=''",
                p=project,
            ).consume()
        report = migrate_pi_project(store, graph, project)
        assert report["status"] == "migrated"
        assert _recall(store, graph, project).status == "available"
    finally:
        with driver.session() as session:
            session.run("MATCH (n {project:$p}) DETACH DELETE n", p=project).consume()


def test_recovery_finishes_committed_deactivation_after_receipt_supersession(pg_project, isolated_graph) -> None:
    """T37: Neo4j deactivation committed, PG finish crashed, then the receipt superseded."""
    dsn, project, version = pg_project
    driver, _ = isolated_graph
    store, lease, window, result, cursor = _commit_case(dsn, project, version)
    graph = PiNeo4jStore(driver=driver, read_allowlist=(project,))
    try:
        _project_committed(store, graph, project, version, lease, window, result, cursor)
        candidate = graph.query_fact_candidates(project, "synthetic", version_key=version, generation=1)[0]
        dispute = store.dispute_fenced_supports(
            project, candidate.fact_id, candidate.supports, "pi_fact_correction",
            version_key=version, generation=1,
        )
        action = "sha256:" + "c" * 64
        store.begin_fenced_pi_dispute_action(project, dispute, version_key=version, generation=1, action_id=action)
        graph.deactivate_supports(project, candidate.supports, dispute, version_key=version, generation=1, pg=store)
        # Crash before finish_fenced_pi_dispute_action.  The committed receipt is
        # then superseded, so the ordinary committed-receipt verifier can no
        # longer prove the already-applied deactivation.
        with psycopg.connect(dsn) as conn:
            conn.execute(
                "UPDATE pi_version_window_operations SET state='superseded' WHERE project=%s",
                (project,),
            )

        assert resume_corrections(
            pg=store, store=graph, project=project,
            session_id_hash=lease["session_id_hash"], lease=lease,
        ) == 1
        with psycopg.connect(dsn) as conn:
            state = conn.execute(
                "SELECT state FROM pi_version_disputes WHERE project=%s AND correction_id=%s",
                (project, dispute),
            ).fetchone()[0]
        assert state == "completed"
    finally:
        with driver.session() as session:
            session.run("MATCH (n {project:$p}) DETACH DELETE n", p=project).consume()


def _commit_two_support_fact(dsn, project, version):
    """One fact whose single operation owns two evidence supports (A and B).

    The durable output is saved after both evidences are attached, mirroring
    `_commit_case` with a multi-evidence fact.
    """
    from agent_knowledge.postgres_store.pgvector_store import PgVectorStore as _Pg
    from agent_knowledge.llm_brain_core.pi_compact.models import SourceCursor

    store = _Pg(dsn=dsn)
    session, window_id = "sha256:" + "1" * 64, "sha256:" + "2" * 64
    lease = store.acquire_fenced_pi_lease(project, session, "owner", 90, version_key=version, generation=1)
    window = {"project": project, "session_id_hash": session, "window_id": window_id}
    evidence_a = {"source_ordinal": 1, "redacted_utf8_start": 0, "redacted_utf8_end": 2,
                  "quote_sha256": "sha256:" + "3" * 64, "observed_at": None, "timestamp_quality": "missing"}
    evidence_b = {"source_ordinal": 1, "redacted_utf8_start": 2, "redacted_utf8_end": 4,
                  "quote_sha256": "sha256:" + "4" * 64, "observed_at": None, "timestamp_quality": "missing"}
    fact = {"fact_id": "fact", "slot_key": "slot", "subject_key": "subject", "predicate": "is",
            "object_value": "value", "object_entity_key": None, "fact_text": "synthetic fact",
            "slot_cardinality": "one", "state_change": "asserted", "prior_value_hint": None,
            "asserted_at": None, "timestamp_quality": "missing", "evidence": [evidence_a, evidence_b]}
    result = {"window_id": window_id,
              "operation_id": stable_operation_id(window_id, "synthetic-extractor", "synthetic-prompt", "window"),
              "extractor_version": "synthetic-extractor", "prompt_version": "synthetic-prompt",
              "operation_kind": "window", "entities": [], "facts": [fact]}
    cursor = SourceCursor(source_ordinal=1, redacted_utf8_offset=4, prefix_digest="sha256:" + "5" * 64)
    store.save_fenced_pi_extraction(lease, window, result, cursor)
    return store, lease, window, result, cursor


def test_correction_carryover_rejects_partially_disputed_owning_supports(pg_project, isolated_graph) -> None:
    """T36: fact F owns supports A and B; disputing only A must not let the
    correction restage F through carryover, which would retire live B."""
    dsn, project, version = pg_project
    driver, _ = isolated_graph
    store, lease, window, original, cursor = _commit_two_support_fact(dsn, project, version)
    graph = PiNeo4jStore(driver=driver, read_allowlist=(project,))
    try:
        _project_committed(store, graph, project, version, lease, window, original, cursor)
        candidate = graph.query_fact_candidates(project, "synthetic", version_key=version, generation=1)[0]
        assert len(candidate.supports) == 2
        partial = candidate.supports[:1]
        receipt = correct_fact(pg=store, store=graph, project=project, fact_id=candidate.fact_id,
                               support_ids=partial, correction_id="pi-correction:external")
        correction = receipt.dispute_id
        operation = stable_operation_id(window["window_id"], original["extractor_version"],
                                        original["prompt_version"], "correction", correction)
        corrected = {**original, "operation_id": operation, "operation_kind": "correction",
                     "correction_id": correction,
                     "facts": [{**original["facts"][0], "fact_text": "synthetic corrected fact"}]}
        store.save_fenced_pi_extraction(lease, window, corrected, cursor)
        store.commit_fenced_pi_window(lease, window["window_id"], operation, cursor, (window["window_id"],))
        action = "sha256:" + "4" * 64
        ticket = store.begin_fenced_pi_graph_action(
            lease, window["window_id"], operation, phase="stage", action_id=action)
        with pytest.raises(PiStoreError, match="already belongs to another operation"):
            graph.stage_operation(lease, window, corrected, pg=store, ticket=ticket)
    finally:
        with driver.session() as session:
            session.run("MATCH (n {project:$project}) DETACH DELETE n", project=project).consume()


def test_event_recall_excludes_history_facts_after_cross_session_supersession(pg_project, isolated_graph) -> None:
    """T17: a later cross-session supersession flips only the fact's
    currentness to history; the event cache still names it, yet recall must
    keep the event and the unrelated verified facts instead of failing."""
    dsn, project, version = pg_project
    driver, _ = isolated_graph
    store, lease, window, original, cursor = _commit_two_fact_case(dsn, project, version)
    graph = PiNeo4jStore(driver=driver, read_allowlist=(project,))
    try:
        _project_committed(store, graph, project, version, lease, window, original, cursor)
        _project_prompt_timeline(store, graph, project, version, lease, window, original)
        # Exactly what _SET_PRIOR_HISTORY does for a superseded fact: the event
        # cache and the active support chain are intentionally left unchanged.
        with driver.session() as session:
            session.run(
                "MATCH (f:PiFact {project:$p, fact_id:'fact-a'}) SET f.currentness='history'",
                p=project,
            ).consume()
        adapter = PiNeo4jGraphMemoryAdapter(graph, store, read_allowlist=(project,))
        found = adapter.search_context(brain_id=project, query="synthetic", entity_types=["PiTimelineEvent"])
        assert found.status == "available" and found.details == ()
        assert len(found.episodes) == 1
        assert found.episodes[0].payload["fact_ids"] == ["fact-b"]
        assert found.episodes[0].payload["fact_texts"] == ["synthetic beta fact"]
    finally:
        with driver.session() as session:
            session.run("MATCH (n {project:$project}) DETACH DELETE n", project=project).consume()
