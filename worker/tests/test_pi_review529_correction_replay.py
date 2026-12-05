"""PR #529 thread 10: a rejected correction replacement must not block replay."""

from __future__ import annotations

import hashlib

import psycopg
import pytest

from agent_knowledge.llm_brain_core.pi_compact.correction import correct_fact
from agent_knowledge.llm_brain_core.pi_compact.models import stable_operation_id
from agent_knowledge.llm_brain_core.pi_compact.neo4j_store import (
    PiNeo4jStore,
    PiStoreError,
)
from test_pi_cross_store_isolation_integration import _project_committed
from test_pi_registry_postgres_integration import disposable_postgres, pg_project
from test_pi_review_lane2_graph_timeline import _commit_two_support_fact
from test_pi_support_neo4j_integration import disposable_identity, isolated_graph

__all__ = ["disposable_postgres", "pg_project", "disposable_identity", "isolated_graph"]

_PROJECT = "neurons"
_SESSION = "sha256:" + "1" * 64
_WINDOW = "sha256:" + "2" * 64
_VERSION = "sha256:" + "d" * 64
_CORRECTION = "pi-correction:test"


def _hash(label: str) -> str:
    return "sha256:" + hashlib.sha256(label.encode("utf-8")).hexdigest()


def _scope_rows(support_overrides, operation_overrides=None):
    """Build support/operation/target rows consistent with the probe payload scope."""
    base = {
        "project": _PROJECT,
        "version_key": _VERSION,
        "session_id_hash": _SESSION,
        "window_id": _WINDOW,
        "operation_id": _hash("old-operation"),
    }
    support = {
        **base,
        "support_id": _hash("support-a"),
        "fact_id": "fact",
        "entity_key": "",
        "active": True,
        "disputed": False,
        "superseded": False,
        "deactivated_by": "",
        **support_overrides,
    }
    operation = {
        **base, "generation": 7,
        "operation_id": support["operation_id"], "window_id": support["window_id"],
        **(operation_overrides or {}),
    }
    target = {"project": _PROJECT, "version_key": _VERSION, "fact_id": "fact"}
    return support, operation, target


class _Rows:
    def __init__(self, rows):
        self.rows = list(rows)

    def __iter__(self):
        return iter(self.rows)

    def single(self):
        return self.rows[0] if self.rows else None


class _ProbeTx:
    """Fake tx answering exactly the three queries the probe issues."""

    def __init__(self, owning_operation, rows):
        self.owning_operation = owning_operation
        self.rows = rows  # list of (support, operation, target)

    def run(self, cypher, params=None):
        if "owning_operation" in cypher:
            if self.owning_operation is None:
                return _Rows([])
            return _Rows([{"owning_operation": self.owning_operation}])
        if "<-[:SUPPORTS]-" in cypher:
            return _Rows([{"support_id": support["support_id"]} for support, _, _ in self.rows])
        if "RETURN sid AS support_id" in cypher:
            return _Rows([
                {"support_id": support["support_id"], "support": support,
                 "operation": operation, "targets": [target]}
                for support, operation, target in self.rows
            ])
        raise AssertionError(f"unexpected query: {cypher[:60]}")


def _payload(facts=("fact",)):
    return {
        "project": _PROJECT,
        "version_key": _VERSION,
        "generation": 7,
        "session_id_hash": _SESSION,
        "window_id": _WINDOW,
        "operation_id": _hash("correction-operation"),
        "operation_kind": "correction",
        "correction_id": _CORRECTION,
        "facts": [{"fact_id": fact} for fact in facts],
    }


def _probe(tx, payload=None, coverage=()):
    return PiNeo4jStore._correction_blocked_tx(tx, payload or _payload(), frozenset(coverage))


def test_probe_blocks_partially_deactivated_owning_supports() -> None:
    # Thread-10 core shape: dispute covered support A only; support B of the
    # same owning operation is still live.  Neither replacement nor carryover
    # can ever pass while this state holds.
    deactivated, operation, target = _scope_rows({
        "support_id": _hash("support-a"), "active": False, "disputed": True,
        "deactivated_by": _CORRECTION,
    })
    live, operation_b, target_b = _scope_rows({"support_id": _hash("support-b")})
    operation_b.update(operation)
    tx = _ProbeTx(operation["operation_id"], [(deactivated, operation, target), (live, operation_b, target_b)])
    assert _probe(tx, coverage=[_WINDOW]) is True


def test_probe_admits_full_deactivation_with_covered_foreign_live_support() -> None:
    # Owning supports fully disputed by this correction; a foreign duplicate
    # representation lives inside the supersession coverage.  This is the
    # legitimate carryover path and must be attempted, never skipped.
    deactivated, operation, target = _scope_rows({
        "active": False, "disputed": True, "deactivated_by": _CORRECTION,
    })
    foreign_window = _hash("foreign-window")
    foreign, foreign_op, foreign_target = _scope_rows({
        "support_id": _hash("support-foreign"),
        "operation_id": _hash("foreign-operation"),
        "window_id": foreign_window,
    })
    foreign_target = dict(foreign_target)
    tx = _ProbeTx(operation["operation_id"], [(deactivated, operation, target), (foreign, foreign_op, foreign_target)])
    assert _probe(tx, coverage=[_WINDOW, foreign_window]) is False


def test_probe_blocks_foreign_live_support_outside_coverage() -> None:
    deactivated, operation, target = _scope_rows({
        "active": False, "disputed": True, "deactivated_by": _CORRECTION,
    })
    foreign, foreign_op, foreign_target = _scope_rows({
        "support_id": _hash("support-foreign"),
        "operation_id": _hash("foreign-operation"),
        "window_id": _hash("foreign-window"),
    })
    tx = _ProbeTx(operation["operation_id"], [(deactivated, operation, target), (foreign, foreign_op, foreign_target)])
    # Coverage names only the correction's own window: the live foreign support
    # can never retire safely, so rejection is certain.
    assert _probe(tx, coverage=[_WINDOW]) is True


def test_probe_admits_untouched_carryover_shape() -> None:
    # Non-target fact carried over in a multi-fact correction window: live
    # supports without any correction stamp inside coverage must be attempted.
    live, operation, target = _scope_rows({})
    tx = _ProbeTx(operation["operation_id"], [(live, operation, target)])
    assert _probe(tx, coverage=[_WINDOW]) is False


def test_probe_admits_fully_disputed_replacement_shape() -> None:
    deactivated, operation, target = _scope_rows({
        "active": False, "disputed": True, "deactivated_by": _CORRECTION,
    })
    tx = _ProbeTx(operation["operation_id"], [(deactivated, operation, target)])
    assert _probe(tx, coverage=[_WINDOW]) is False


def test_probe_reevaluates_after_owning_support_state_changes() -> None:
    # The same correction payload is re-probed on every pass: while support B
    # is live the verdict is blocked, and once the operator's dispute coverage
    # also retires B the very same receipt becomes admissible again.
    deactivated, operation, target = _scope_rows({
        "support_id": _hash("support-a"), "active": False, "disputed": True,
        "deactivated_by": _CORRECTION,
    })
    live_b, operation_b, target_b = _scope_rows({"support_id": _hash("support-b")})
    blocked_tx = _ProbeTx(operation["operation_id"], [(deactivated, operation, target), (live_b, operation_b, target_b)])
    assert _probe(blocked_tx, coverage=[_WINDOW]) is True
    retired_b = {**live_b, "active": False, "disputed": True, "deactivated_by": _CORRECTION}
    fixed_tx = _ProbeTx(operation["operation_id"], [(deactivated, operation, target), (retired_b, operation_b, target_b)])
    assert _probe(fixed_tx, coverage=[_WINDOW]) is False


def test_probe_ignores_non_correction_and_unowned_facts() -> None:
    live, operation, target = _scope_rows({})
    tx = _ProbeTx(operation["operation_id"], [(live, operation, target)])
    plain = _payload()
    plain["operation_kind"] = "window"
    plain["correction_id"] = ""
    assert _probe(tx, payload=plain, coverage=[_WINDOW]) is False
    # Fact owned by the correction operation itself is never a conflict.
    tx_self = _ProbeTx(_hash("correction-operation"), [(live, operation, target)])
    assert _probe(tx_self, coverage=[_WINDOW]) is False
    # Unowned fact: no conflict at all.
    tx_none = _ProbeTx(None, [])
    assert _probe(tx_none, coverage=[_WINDOW]) is False


def test_rejected_correction_replay_skips_without_inflight_or_failure(pg_project, isolated_graph) -> None:
    """Thread-10 end-to-end: a correction whose replacement the stage guard
    certainly rejects stays committed, yet replay neither raises nor opens a
    session-wide inflight action, and nothing is deleted."""
    dsn, project, version = pg_project
    driver, _ = isolated_graph
    store, lease, window, original, cursor = _commit_two_support_fact(dsn, project, version)
    graph = PiNeo4jStore(driver=driver)
    try:
        _project_committed(store, graph, project, version, lease, window, original, cursor)
        candidate = graph.query_fact_candidates(project, "synthetic", version_key=version, generation=1)[0]
        assert len(candidate.supports) == 2
        # Dispute only ONE of the two owning supports: a partial dispute whose
        # replacement the T36 carryover gate and the replacement rule both
        # reject deterministically while the state holds.
        receipt = correct_fact(pg=store, store=graph, project=project, fact_id=candidate.fact_id,
                               support_ids=candidate.supports[:1], correction_id="pi-correction:external")
        correction = receipt.dispute_id
        operation = stable_operation_id(window["window_id"], original["extractor_version"],
                                        original["prompt_version"], "correction", correction)
        corrected = {**original, "operation_id": operation, "operation_kind": "correction",
                     "correction_id": correction,
                     "facts": [{**original["facts"][0], "fact_text": "synthetic corrected fact"}]}
        store.save_fenced_pi_extraction(lease, window, corrected, cursor)
        store.commit_fenced_pi_window(lease, window["window_id"], operation, cursor, (window["window_id"],))

        # Sanity: the authoritative guard still rejects the direct stage attempt.
        action = "sha256:" + "4" * 64
        ticket = store.begin_fenced_pi_graph_action(lease, window["window_id"], operation,
                                                    phase="stage", action_id=action)
        with pytest.raises(PiStoreError, match="already belongs to another operation"):
            graph.stage_operation(lease, window, corrected, pg=store, ticket=ticket)
        # The failed attempt left a per-session inflight row; settle it through
        # the existing expiry/reconcile lane exactly like a crash would.
        with psycopg.connect(dsn) as conn:
            conn.execute(
                "UPDATE pi_version_session_leases SET lease_until=clock_timestamp()-interval '1 second' WHERE project=%s",
                (project,),
            )
        assert graph.reconcile_session_action(store, project, version, 1, lease["session_id_hash"]) is True
        assert store.pending_pi_graph_action(project, version, 1, lease["session_id_hash"]) is None

        fresh = store.acquire_fenced_pi_lease(project, lease["session_id_hash"], "replacement", 90,
                                              version_key=version, generation=1)
        assert fresh is not None
        probe_lease = {**fresh, "lease_epoch": lease["lease_epoch"]}
        assert graph.correction_replacement_is_blocked(
            project=project, lease=probe_lease, window=window, result=corrected,
            superseded_window_ids=(window["window_id"],),
        ) is True

        # Replay must not raise, must not open any inflight action, and must
        # leave the receipt committed+unpromoted for a later pass.
        resumed = graph.resume_unpromoted(
            pg=store, project=project, session_id_hash=lease["session_id_hash"],
            version_key=version, generation=1, lease=fresh,
        )
        assert resumed == 0
        assert store.pending_pi_graph_action(project, version, 1, lease["session_id_hash"]) is None
        entries = store.load_fenced_unpromoted_pi_operations(fresh)
        assert len(entries) == 1
        assert str(entries[0].operation_id if hasattr(entries[0], "operation_id") else entries[0]["operation_id"]) == operation

    finally:
        with driver.session() as session:
            session.run("MATCH (n {project:$project}) DETACH DELETE n", p=project).consume()
