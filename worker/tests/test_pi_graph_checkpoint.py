"""Pi graph checkpoint: PG lease/CAS, durable output and support gate.

Tests use an offline SQL-trace connection. It records the exact statements and
parameters issued by ``PgVectorStore`` and returns scripted rows; it never
contacts PostgreSQL or a model. Lease races, duplicate commits, stale epochs,
rollback and dispute failures are asserted at the SQL/transaction boundary.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import json
from typing import Any
from pathlib import Path

import pytest

from agent_knowledge.llm_brain_core.pi_compact.models import (
    EvidenceRef,
    SourceCursor,
    WindowLease,
    stable_operation_id,
    stable_pi_version_key,
)
from agent_knowledge.llm_brain_core.pi_compact.slicer import GENESIS_CURSOR_PREFIX_DIGEST
from agent_knowledge.postgres_store.pgvector_store import (
    PgVectorStore,
    WindowLease as StoreWindowLease,
    _pi_lease_from_row,
    _pi_safe_output,
    pi_support_id,
)


PROJECT = "pi-checkpoint-test"
SESSION = "sha256:" + "a" * 64
WINDOW = "pi-window-1"
OPERATION = "pi-operation-1"
LEASE_UNTIL_TEXT = "2026-11-28T12:00:00Z"
EVIDENCE_FIELDS = {
    "source_ordinal",
    "redacted_utf8_start",
    "redacted_utf8_end",
    "quote_sha256",
    "observed_at",
    "timestamp_quality",
}
PREFIX_B = "sha256:" + "b" * 64
PREFIX_D = "sha256:" + "d" * 64
QUOTE_C = "sha256:" + "c" * 64


def test_current_gap_support_id_does_not_validate_claimed_version():
    """현재 gap 재현이다. version guard의 acceptance 테스트가 아니다.

    격리 구현 시 이 재현을 실제 저장소의 version 불일치 거부 테스트로 전환한다.
    """
    window = "sha256:" + "a" * 64
    v1 = stable_pi_version_key("pi-window.v1", "pi-graph.v1")
    v2 = stable_pi_version_key("pi-window.v1", "pi-graph.v2")
    op1 = stable_operation_id(window, "pi-window.v1", "pi-graph.v1", "window")
    op2 = stable_operation_id(window, "pi-window.v1", "pi-graph.v2", "window")
    evidence = {
        "source_ordinal": 1,
        "redacted_utf8_start": 0,
        "redacted_utf8_end": 3,
        "quote_sha256": QUOTE_C,
        "timestamp_quality": "missing",
    }
    support = pi_support_id(PROJECT, window, op1, "fact-a", {**evidence, "version_key": v1})
    assert support != pi_support_id(PROJECT, window, op2, "fact-a", evidence)
    assert support == pi_support_id(PROJECT, window, op1, "fact-a", {**evidence, "version_key": v2})


@dataclass(frozen=True)
class _Window:
    window_id: str
    project: str
    session_id_hash: str


@dataclass
class _Evidence:
    source_ordinal: int
    redacted_utf8_start: int
    redacted_utf8_end: int
    quote_sha256: str
    observed_at: str
    timestamp_quality: str
    exact_quote: str = ""


@dataclass
class _Entity:
    canonical_key: str
    name: str
    entity_type: str
    summary: str
    evidence: list[Any]


@dataclass
class _Fact:
    fact_id: str
    slot_key: str
    subject_key: str
    predicate: str
    object_value: str
    object_entity_key: str | None
    fact_text: str
    slot_cardinality: str
    state_change: str
    prior_value_hint: str | None
    asserted_at: str
    timestamp_quality: str
    evidence: list[Any]


@dataclass
class _Result:
    operation_id: str
    window_id: str
    extractor_version: str
    prompt_version: str
    operation_kind: str
    entities: list[Any]
    facts: list[Any]


class _TraceCursor:
    def __init__(self, connection: "_TraceConnection") -> None:
        self.connection = connection
        self.rows: list[Any] = []
        self.rowcount = 0

    def __enter__(self) -> "_TraceCursor":
        return self

    def __exit__(self, *_args: Any) -> bool:
        return False

    def execute(self, query: str, params: Any = ()) -> None:
        normalized = " ".join(query.split())
        self.connection.calls.append((normalized, tuple(params)))
        if self.connection.fail_on and self.connection.fail_on in normalized:
            raise RuntimeError("injected PostgreSQL failure")
        rows, rowcount = (
            self.connection.responses.pop(0) if self.connection.responses else ([], 0)
        )
        self.rows = list(rows)
        self.rowcount = len(self.rows) if rowcount is None else rowcount

    def fetchone(self) -> Any:
        return self.rows.pop(0) if self.rows else None

    def fetchall(self) -> list[Any]:
        rows, self.rows = self.rows, []
        return rows


class _TraceConnection:
    def __init__(self, responses: list[tuple[list[Any], int | None]] | None = None, *, fail_on: str = "") -> None:
        self.responses = list(responses or [])
        self.fail_on = fail_on
        self.calls: list[tuple[str, tuple[Any, ...]]] = []
        self.events: list[str] = []

    def cursor(self) -> _TraceCursor:
        return _TraceCursor(self)

    def commit(self) -> None:
        self.events.append("commit")

    def rollback(self) -> None:
        self.events.append("rollback")

    def close(self) -> None:
        self.events.append("close")


def _store(connection: _TraceConnection) -> PgVectorStore:
    store = PgVectorStore(dsn="offline-test-only")
    store._open_connection = lambda: connection  # type: ignore[method-assign]
    return store


def test_project_version_snapshot_rejects_missing_and_draining_registry() -> None:
    version = stable_pi_version_key("extractor", "prompt")
    for rows in ([], [{"active_version_key": version, "write_version_key": version,
                      "generation": 1, "transition_state": "draining", "registry_epoch": 1}]):
        with pytest.raises(RuntimeError, match="registry unavailable"):
            _store(_TraceConnection([(rows, None)])).read_pi_version_snapshot(PROJECT)
    snapshot = _store(_TraceConnection([([{"active_version_key": version,
        "write_version_key": version, "generation": 7, "transition_state": "stable",
        "registry_epoch": 1}], None)])).read_pi_version_snapshot(PROJECT)
    assert snapshot.project == PROJECT and snapshot.active_version_key == version
    assert snapshot.generation == 7


def test_version_lease_locks_registry_before_lease_and_rejects_stale_generation() -> None:
    version = stable_pi_version_key("extractor", "prompt")
    registry = {"write_version_key": version, "generation": 7, "transition_state": "stable"}
    connection = _TraceConnection([([registry], None), ([], None), ([], 0)])
    assert _store(connection).acquire_fenced_pi_lease(
        PROJECT, SESSION, "owner", 60, version_key=version, generation=7
    ) is None
    assert "pi_project_version_registry" in connection.calls[0][0]
    assert "FOR UPDATE" in connection.calls[0][0]
    assert "pi_version_graph_actions" in connection.calls[1][0]
    assert "INSERT INTO pi_version_session_leases" in connection.calls[2][0]
    blocked = _TraceConnection([([registry], None), ([{"?column?": 1}], None)])
    assert _store(blocked).acquire_fenced_pi_lease(
        PROJECT, SESSION, "owner", 60, version_key=version, generation=7
    ) is None
    assert len(blocked.calls) == 2
    stale = _TraceConnection([([registry], None)])
    with pytest.raises(RuntimeError, match="generation"):
        _store(stale).acquire_fenced_pi_lease(
            PROJECT, SESSION, "owner", 60, version_key=version, generation=8
        )
    assert len(stale.calls) == 1 and "rollback" in stale.events


def test_version_lease_renewal_locks_registry_then_lease_before_update() -> None:
    version = stable_pi_version_key("extractor", "prompt")
    registry = {"write_version_key": version, "generation": 7, "transition_state": "stable"}
    connection = _TraceConnection([([registry], None), ([{"lease_epoch": 3}], None), ([], 1)])
    _store(connection).renew_fenced_pi_lease({"project": PROJECT, "version_key": version,
        "session_id_hash": SESSION, "owner": "owner", "generation": 7, "lease_epoch": 3}, 60)
    assert "pi_project_version_registry" in connection.calls[0][0] and "FOR UPDATE" in connection.calls[0][0]
    assert "pi_version_session_leases" in connection.calls[1][0] and "FOR UPDATE" in connection.calls[1][0]
    assert "UPDATE pi_version_session_leases" in connection.calls[2][0]


def _lease(epoch: int = 2) -> WindowLease:
    return WindowLease(
        project=PROJECT,
        session_id_hash=SESSION,
        owner="worker-1",
        lease_epoch=epoch,
        lease_until=LEASE_UNTIL_TEXT,
        committed_cursor=SourceCursor(
            source_ordinal=4,
            redacted_utf8_offset=80,
            prefix_digest=PREFIX_B,
        ),
        prefix_digest=PREFIX_B,
    )


def _lease_row(epoch: int = 3) -> dict[str, Any]:
    return {
        "project": PROJECT,
        "session_id_hash": SESSION,
        "owner": "worker-1",
        "lease_epoch": epoch,
        "lease_until": LEASE_UNTIL_TEXT,
        "committed_cursor": {
            "source_ordinal": 4,
            "redacted_utf8_offset": 80,
            "prefix_digest": PREFIX_B,
        },
        "prefix_digest": PREFIX_B,
    }


def _window() -> _Window:
    return _Window(window_id=WINDOW, project=PROJECT, session_id_hash=SESSION)


def _result(summary: str = "Editor preference") -> _Result:
    evidence = _Evidence(
        source_ordinal=4,
        redacted_utf8_start=10,
        redacted_utf8_end=46,
        quote_sha256=QUOTE_C,
        observed_at="2026-11-28T09:00:00+00:00",
        timestamp_quality="exact_turn_ts",
        exact_quote="/private/raw line Bearer leaked-token",
    )
    return _Result(
        operation_id=OPERATION,
        window_id=WINDOW,
        extractor_version="extractor-v1",
        prompt_version="prompt-v1",
        operation_kind="window",
        entities=[
            _Entity(
                canonical_key="editor:pi",
                name="Pi",
                entity_type="tool",
                summary=summary,
                evidence=[evidence],
            )
        ],
        facts=[
            _Fact(
                fact_id="fact-1",
                slot_key="editor",
                subject_key="editor:pi",
                predicate="uses",
                object_value="pi",
                object_entity_key=None,
                fact_text="Editor uses pi.",
                slot_cardinality="one",
                state_change="assert",
                prior_value_hint=None,
                asserted_at="2026-11-28T09:00:00+00:00",
                timestamp_quality="exact_turn_ts",
                evidence=[evidence],
            )
        ],
    )


def _output_fingerprint(window: _Window, result: _Result) -> tuple[str, str]:
    text = json.dumps(_pi_safe_output(window, result), ensure_ascii=False, separators=(",", ":"))
    return text, hashlib.sha256(text.encode("utf-8")).hexdigest()


def _new_cursor(offset: int = 96) -> SourceCursor:
    return SourceCursor(
        source_ordinal=5,
        redacted_utf8_offset=offset,
        prefix_digest=PREFIX_D,
    )


def test_acquire_uses_epoch_cas_and_refuses_live_foreign_owner():
    granted_connection = _TraceConnection([([_lease_row(3)], 1)])
    granted = _store(granted_connection)
    lease = granted.acquire_pi_session_lease(PROJECT, SESSION, "worker-1", 60)

    assert isinstance(lease, WindowLease)
    assert StoreWindowLease is WindowLease
    assert isinstance(lease.committed_cursor, SourceCursor)
    assert lease.lease_epoch == 3
    assert lease.lease_until == LEASE_UNTIL_TEXT
    sql, params = granted_connection.calls[0]
    assert "ON CONFLICT (project, session_id_hash) DO UPDATE" in sql
    assert "lease_epoch + 1" in sql
    assert "lease_until <= clock_timestamp()" in sql
    assert params[:3] == (PROJECT, SESSION, "worker-1")
    assert granted_connection.events == ["commit", "close"]

    denied_connection = _TraceConnection([([], 0)])
    denied = _store(denied_connection)
    assert denied.acquire_pi_session_lease(PROJECT, SESSION, "worker-2", 60) is None
    assert "WHERE pi_session_leases.lease_until <= clock_timestamp()" in (
        denied_connection.calls[0][0]
    )

def test_acquire_seeds_lease_with_slicer_genesis_prefix_digest():
    connection = _TraceConnection([([_lease_row()], 1)])
    _store(connection).acquire_pi_session_lease(PROJECT, SESSION, "worker-1", 60)
    params = connection.calls[0][1]
    assert json.loads(params[4])["prefix_digest"] == GENESIS_CURSOR_PREFIX_DIGEST
    assert params[5] == GENESIS_CURSOR_PREFIX_DIGEST


def test_renew_rejects_stale_epoch_and_rolls_back():
    connection = _TraceConnection([([], 0)])
    store = _store(connection)

    with pytest.raises(RuntimeError, match="stale"):
        store.renew_pi_session_lease(_lease(), 60)

    sql, params = connection.calls[0]
    assert "lease_epoch = %s" in sql
    assert "lease_until > clock_timestamp()" in sql
    assert params == (60, PROJECT, SESSION, "worker-1", 2)
    assert connection.events == ["rollback", "close"]


def test_save_writes_public_safe_output():
    window, result = _window(), _result()
    output_text, output_hash = _output_fingerprint(window, result)
    connection = _TraceConnection(
        [
            ([{"lease_epoch": 2}], 1),
            ([], 0),
            ([{"output_hash": output_hash}], 1),
        ]
    )
    _store(connection).save_durable_pi_extraction(_lease(), window, result)

    insert_sql, insert_params = connection.calls[1]
    assert insert_sql.startswith("INSERT INTO pi_extraction_outputs")
    assert insert_params[5] == output_text
    saved = json.loads(insert_params[5])
    evidence = saved["facts"][0]["evidence"][0]
    assert set(evidence) == EVIDENCE_FIELDS
    assert "exact_quote" not in json.dumps(saved)
    assert "/private/" not in json.dumps(saved)
    assert "Bearer" not in json.dumps(saved)
    assert connection.events == ["commit", "close"]


def test_save_gate_rejects_unsafe_semantics_before_any_sql():
    connection = _TraceConnection()
    with pytest.raises(ValueError):
        _store(connection).save_durable_pi_extraction(
            _lease(), _window(), _result(summary="path /private/ops is unsafe")
        )
    assert connection.calls == []
    assert connection.events == []


def test_save_requires_live_lease_epoch():
    connection = _TraceConnection([([], 0)])
    with pytest.raises(RuntimeError, match="stale"):
        _store(connection).save_durable_pi_extraction(_lease(), _window(), _result())
    assert len(connection.calls) == 1
    assert connection.events == ["rollback", "close"]


def test_commit_advances_cursor_and_registers_supports_in_one_cas():
    window, result = _window(), _result()
    output_text, output_hash = _output_fingerprint(window, result)
    connection = _TraceConnection(
        [
            ([{"lease_epoch": 2}], 1),
            ([{"output_json": output_text, "output_hash": output_hash}], 1),
            ([{"operation_id": OPERATION}], 1),
        ]
    )
    store = _store(connection)
    store.commit_pi_window_operation(
        _lease(),
        WINDOW,
        OPERATION,
        _new_cursor(),
        superseded_window_ids=("pi-window-0",),
    )

    statements = [sql for sql, _ in connection.calls]
    assert statements[0].startswith("UPDATE pi_session_leases")
    assert "committed_cursor = %s::jsonb" in statements[0]
    assert "lease_epoch = %s" in statements[0]
    assert statements[1].startswith("SELECT output_json")
    assert statements[2].startswith("INSERT INTO pi_window_operations")
    assert any(item.startswith("INSERT INTO pi_fact_supports") for item in statements)
    assert statements[-1].startswith("UPDATE pi_window_operations")
    assert "'superseded'" in statements[-1]
    assert connection.events == ["commit", "close"]

    payload = json.dumps([params for _, params in connection.calls])
    assert "exact_quote" not in payload
    assert "/private/" not in payload
    assert pi_support_id(
        PROJECT,
        WINDOW,
        OPERATION,
        "fact-1",
        json.loads(output_text)["facts"][0]["evidence"][0],
    ) in payload


def test_commit_rejects_stale_lease_before_any_operation_write():
    connection = _TraceConnection([([], 0)])
    with pytest.raises(RuntimeError, match="stale"):
        _store(connection).commit_pi_window_operation(
            _lease(), WINDOW, OPERATION, _new_cursor()
        )
    assert len(connection.calls) == 1
    assert not any("pi_window_operations" in sql for sql, _ in connection.calls)
    assert connection.events == ["rollback", "close"]


def test_commit_refuses_missing_durable_output():
    connection = _TraceConnection([([{"lease_epoch": 2}], 1), ([], 0)])
    with pytest.raises(RuntimeError, match="durable output is missing"):
        _store(connection).commit_pi_window_operation(
            _lease(), WINDOW, OPERATION, _new_cursor()
        )
    assert len(connection.calls) == 2
    assert not any("INSERT INTO pi_window_operations" in sql for sql, _ in connection.calls)
    assert connection.events == ["rollback", "close"]


def test_dispute_excludes_supports_and_never_reports_db_failure_as_success():
    succeeded = _TraceConnection([([], 2)])
    correction = _store(succeeded).dispute_pi_supports(
        PROJECT, "fact-1", ["s-1", "s-2"], "user_correction"
    )
    assert correction.startswith("pi-correction:")
    sql, params = succeeded.calls[0]
    assert sql.startswith("UPDATE pi_fact_supports")
    assert "disputed_at = COALESCE(disputed_at, NOW())" in sql
    assert params[0] == "user_correction" and params[3] == "fact-1"
    assert succeeded.events == ["commit", "close"]

    failed = _TraceConnection([([], 2)], fail_on="UPDATE pi_fact_supports")
    with pytest.raises(RuntimeError, match="injected PostgreSQL failure"):
        _store(failed).dispute_pi_supports(PROJECT, "fact-1", ["s-1", "s-2"], "user_correction")
    assert failed.events == ["rollback", "close"]

    partial = _TraceConnection([([], 1)])
    with pytest.raises(RuntimeError, match="did not cover every support"):
        _store(partial).dispute_pi_supports(PROJECT, "fact-1", ["s-1", "s-2"], "user_correction")
    assert partial.events == ["rollback", "close"]


def test_verify_supports_is_one_batched_fail_closed_query():
    connection = _TraceConnection([([{"support_id": "s-1"}], 1)])
    result = _store(connection).verify_committed_pi_supports(
        PROJECT, [(WINDOW, OPERATION, "s-1"), (WINDOW, OPERATION, "s-2")]
    )
    assert result == {"s-1"}
    assert len(connection.calls) == 1
    sql, params = connection.calls[0]
    assert "s.disputed_at IS NULL" in sql
    assert "o.state = 'committed'" in sql
    assert "(s.window_id, s.operation_id, s.support_id) IN" in sql
    assert params == (PROJECT, WINDOW, OPERATION, "s-1", WINDOW, OPERATION, "s-2")
    assert connection.events == ["rollback", "close"]

    broken = _TraceConnection([], fail_on="SELECT s.support_id")
    with pytest.raises(RuntimeError, match="injected PostgreSQL failure"):
        _store(broken).verify_committed_pi_supports(PROJECT, {(WINDOW, OPERATION, "s-1")})
    assert broken.events == ["rollback", "close"]


def test_promotion_requires_committed_operation():
    connection = _TraceConnection([([], 0)])
    with pytest.raises(RuntimeError, match="not committed"):
        _store(connection).mark_pi_operation_promoted(PROJECT, WINDOW, OPERATION)
    assert connection.events == ["rollback", "close"]


def test_lease_row_maps_legacy_prefix_and_cursor_to_canonical_types():
    row = _lease_row()
    row["prefix_digest"] = ""
    row["committed_cursor"] = {
        "source_ordinal": 4,
        "redacted_utf8_start": 0,
        "redacted_utf8_end": 80,
    }
    lease = _pi_lease_from_row(row)
    assert isinstance(lease, WindowLease)
    assert isinstance(lease.committed_cursor, SourceCursor)
    assert lease.prefix_digest == "sha256:" + hashlib.sha256(b"").hexdigest()
    assert lease.committed_cursor.prefix_digest == lease.prefix_digest
    assert lease.committed_cursor.redacted_utf8_offset == 80
    assert lease.lease_until == LEASE_UNTIL_TEXT


def test_evidence_ref_is_canonical_without_quote_text():
    output = _pi_safe_output(_window(), _result())
    ref = EvidenceRef(**output["facts"][0]["evidence"][0])
    assert ref.quote_sha256 == QUOTE_C
    assert "exact_quote" not in json.dumps(output)


def test_schema_contains_only_additive_pi_checkpoint_tables():
    schema = (
        Path(__file__).resolve().parents[1]
        / "lib/agent_knowledge/postgres_store/pgvector_schema.sql"
    ).read_text(encoding="utf-8")
    for table in (
        "pi_session_leases",
        "pi_extraction_outputs",
        "pi_window_operations",
        "pi_fact_supports",
    ):
        assert f"CREATE TABLE IF NOT EXISTS {table}" in schema
    assert "exact_quote" not in schema


def _fenced_timeline_lease(version: str, *, generation: int = 7, epoch: int = 3) -> dict[str, Any]:
    return {
        "project": PROJECT,
        "version_key": version,
        "session_id_hash": SESSION,
        "owner": "owner",
        "generation": generation,
        "lease_epoch": epoch,
        "committed_cursor": {
            "source_ordinal": 4,
            "redacted_utf8_offset": 80,
            "prefix_digest": PREFIX_B,
        },
    }


def _fenced_lock_responses(version: str, *, generation: int = 7) -> list[tuple[list[Any], int | None]]:
    registry = {"write_version_key": version, "generation": generation, "transition_state": "stable"}
    lease_row = {
        "committed_cursor": {
            "source_ordinal": 4,
            "redacted_utf8_offset": 80,
            "prefix_digest": PREFIX_B,
        }
    }
    return [([registry], None), ([lease_row], None)]


def test_find_fenced_timeline_receipt_returns_promoted_receipt() -> None:
    version = stable_pi_version_key("extractor", "prompt")
    window_id = "sha256:" + "1" * 64
    operation_id = "sha256:" + "2" * 64
    connection = _TraceConnection(
        [
            *_fenced_lock_responses(version),
            ([{"window_id": window_id, "operation_id": operation_id}], None),
        ]
    )

    found = _store(connection).find_fenced_timeline_receipt(_fenced_timeline_lease(version))

    assert found == (window_id, operation_id)
    assert len(connection.calls) == 3
    sql, params = connection.calls[2]
    assert "FROM pi_version_window_operations o" in sql
    assert "JOIN pi_version_extraction_outputs x" in sql
    assert "o.state='committed'" in sql
    assert "o.promoted_at IS NOT NULL" in sql
    assert "o.lease_epoch<=%s" in sql
    assert params == (PROJECT, version, SESSION, 7, 3)


@pytest.mark.parametrize(
    ("diag_rows", "expected_kind", "expected_count", "actual_count"),
    [
        (
            [
                {
                    "scoped_ops": 2,
                    "committed_ops": 2,
                    "promoted_ops": 0,
                    "epoch_eligible_promoted_ops": 0,
                    "other_version_promoted_ops": 0,
                }
            ],
            "timeline_receipt_unpromoted_only",
            2,
            0,
        ),
        (
            [
                {
                    "scoped_ops": 1,
                    "committed_ops": 1,
                    "promoted_ops": 1,
                    "epoch_eligible_promoted_ops": 1,
                    "other_version_promoted_ops": 0,
                }
            ],
            "timeline_receipt_output_join_mismatch",
            1,
            0,
        ),
        (
            [
                {
                    "scoped_ops": 3,
                    "committed_ops": 3,
                    "promoted_ops": 2,
                    "epoch_eligible_promoted_ops": 0,
                    "other_version_promoted_ops": 0,
                }
            ],
            "timeline_receipt_epoch_ahead",
            2,
            0,
        ),
        (
            [
                {
                    "scoped_ops": 2,
                    "committed_ops": 0,
                    "promoted_ops": 0,
                    "epoch_eligible_promoted_ops": 0,
                    "other_version_promoted_ops": 1,
                }
            ],
            "timeline_receipt_non_committed_only",
            2,
            0,
        ),
        (
            [
                {
                    "scoped_ops": 0,
                    "committed_ops": 0,
                    "promoted_ops": 0,
                    "epoch_eligible_promoted_ops": 0,
                    "other_version_promoted_ops": 4,
                }
            ],
            "timeline_receipt_version_scope_mismatch",
            4,
            0,
        ),
        (
            [
                {
                    "scoped_ops": 0,
                    "committed_ops": 0,
                    "promoted_ops": 0,
                    "epoch_eligible_promoted_ops": 0,
                    "other_version_promoted_ops": 0,
                }
            ],
            "timeline_receipt_missing",
            1,
            0,
        ),
        (
            [],
            "timeline_receipt_missing",
            1,
            0,
        ),
    ],
)
def test_find_fenced_timeline_receipt_classifies_missing_conditions_safely(
    diag_rows: list[dict[str, int]],
    expected_kind: str,
    expected_count: int,
    actual_count: int,
) -> None:
    from agent_knowledge.postgres_store.pi_checkpoint_store import PiTimelineReceiptError
    from agent_knowledge.public_safe_util import build_safe_gap_diagnostic, extract_safe_top_frame

    version = stable_pi_version_key("extractor", "prompt")
    connection = _TraceConnection(
        [
            *_fenced_lock_responses(version),
            ([], None),
            (diag_rows, None),
        ]
    )

    with pytest.raises(PiTimelineReceiptError, match="no current promoted receipt") as excinfo:
        _store(connection).find_fenced_timeline_receipt(_fenced_timeline_lease(version))

    exc = excinfo.value
    assert isinstance(exc, RuntimeError)
    assert exc.detail_kind == expected_kind
    assert exc.expected_count == expected_count
    assert exc.actual_count == actual_count
    assert extract_safe_top_frame(exc) == "pi_checkpoint_store.py:find_fenced_timeline_receipt"

    assert len(connection.calls) == 4
    diag_sql, diag_params = connection.calls[3]
    assert "FROM pi_version_window_operations o" in diag_sql
    assert "WHERE o.project=%s AND o.session_id_hash=%s" in diag_sql
    assert diag_params == (
        version, 7,
        version, 7,
        version, 7,
        version, 7, 3,
        version, 7,
        PROJECT, SESSION,
    )

    diag = build_safe_gap_diagnostic(
        exc, reason_code="pi_timeline_projection_failed", stage="timeline"
    )
    assert diag == {
        "reason_code": "pi_timeline_projection_failed",
        "error_class": "PiTimelineReceiptError",
        "top_frame": "pi_checkpoint_store.py:find_fenced_timeline_receipt",
        "detail_kind": expected_kind,
        "expected_count": expected_count,
        "actual_count": actual_count,
        "stage": "timeline",
    }
    rendered = repr(diag)
    assert PROJECT not in rendered
    assert SESSION not in rendered
    assert version not in rendered


def test_find_fenced_timeline_receipt_lease_lock_failure_reports_lock_frame() -> None:
    from agent_knowledge.public_safe_util import extract_safe_top_frame

    version = stable_pi_version_key("extractor", "prompt")
    registry = {"write_version_key": version, "generation": 7, "transition_state": "stable"}
    connection = _TraceConnection([([registry], None), ([], None)])

    with pytest.raises(RuntimeError, match="lease or cursor is stale") as excinfo:
        _store(connection).find_fenced_timeline_receipt(_fenced_timeline_lease(version))

    assert len(connection.calls) == 2
    assert extract_safe_top_frame(excinfo.value) == "pi_checkpoint_store.py:_lock_fenced_pi_lease"


def test_version_snapshot_missing_row_has_structured_safe_diagnostic() -> None:
    from agent_knowledge.postgres_store.pi_checkpoint_store import PiVersionSnapshotError
    from agent_knowledge.public_safe_util import build_safe_gap_diagnostic

    with pytest.raises(PiVersionSnapshotError, match="registry unavailable") as excinfo:
        _store(_TraceConnection([([], None)])).read_pi_version_snapshot(PROJECT)

    exc = excinfo.value
    assert isinstance(exc, RuntimeError)
    assert exc.detail_kind == "pi_version_snapshot_row_missing"
    assert exc.expected_count == 1
    assert exc.actual_count == 0
    diagnostic = build_safe_gap_diagnostic(
        exc, reason_code="PiVersionSnapshotError", stage="reconcile"
    )
    assert diagnostic == {
        "reason_code": "PiVersionSnapshotError",
        "error_class": "PiVersionSnapshotError",
        "top_frame": "pi_checkpoint_store.py:_read_pi_version_snapshot",
        "detail_kind": "pi_version_snapshot_row_missing",
        "expected_count": 1,
        "actual_count": 0,
        "stage": "reconcile",
    }
    assert PROJECT not in repr(diagnostic)


def test_version_snapshot_draining_is_structured_and_recovery_read_succeeds() -> None:
    version = stable_pi_version_key("extractor", "prompt")
    row = {
        "active_version_key": version,
        "write_version_key": version,
        "generation": 3,
        "transition_state": "draining",
        "registry_epoch": 2,
    }

    with pytest.raises(RuntimeError, match="registry unavailable") as excinfo:
        _store(_TraceConnection([([row], None)])).read_pi_version_snapshot(PROJECT)

    assert type(excinfo.value).__name__ == "PiVersionSnapshotError"
    assert excinfo.value.detail_kind == "pi_version_snapshot_state_draining"
    assert excinfo.value.expected_count == 1
    assert excinfo.value.actual_count == 1

    snapshot = _store(_TraceConnection([([row], None)])).read_pi_version_recovery_snapshot(PROJECT)
    assert snapshot.transition_state == "draining"
    assert snapshot.generation == 3
    assert snapshot.registry_epoch == 2


@pytest.mark.parametrize("state", ("migrating", None))
def test_version_snapshot_invalid_transition_state_is_structured(state: object) -> None:
    version = stable_pi_version_key("extractor", "prompt")
    row = {
        "active_version_key": version,
        "write_version_key": version,
        "generation": 1,
        "transition_state": state,
        "registry_epoch": 1,
    }

    for reader in ("read_pi_version_snapshot", "read_pi_version_recovery_snapshot"):
        with pytest.raises(RuntimeError, match="registry unavailable") as excinfo:
            getattr(_store(_TraceConnection([([row], None)])), reader)(PROJECT)
        assert type(excinfo.value).__name__ == "PiVersionSnapshotError"
        assert excinfo.value.detail_kind == "pi_version_snapshot_state_invalid"
        assert excinfo.value.expected_count == 1
        assert excinfo.value.actual_count == 1


@pytest.mark.parametrize(
    ("row", "actual_count"),
    (
        (("sha256:" + "1" * 64, "sha256:" + "2" * 64), 2),
        ({"active_version_key": "sha256:" + "1" * 64, "write_version_key": "sha256:" + "2" * 64, "generation": 1}, 3),
        (object(), 0),
    ),
)
def test_version_snapshot_malformed_row_shape_is_structured(row: object, actual_count: int) -> None:
    with pytest.raises(RuntimeError, match="registry row is invalid") as excinfo:
        _store(_TraceConnection([([row], None)])).read_pi_version_snapshot(PROJECT)

    assert type(excinfo.value).__name__ == "PiVersionSnapshotError"
    assert excinfo.value.detail_kind == "pi_version_snapshot_row_invalid"
    assert excinfo.value.expected_count == 5
    assert excinfo.value.actual_count == actual_count


@pytest.mark.parametrize("key_index", (0, 1))
def test_version_snapshot_invalid_version_keys_are_structured(key_index: int) -> None:
    version = stable_pi_version_key("extractor", "prompt")
    values = [version, version]
    values[key_index] = "not-a-version-key"
    row = (values[0], values[1], 1, "stable", 1)

    with pytest.raises(RuntimeError, match="version key is invalid") as excinfo:
        _store(_TraceConnection([([row], None)])).read_pi_version_snapshot(PROJECT)

    assert type(excinfo.value).__name__ == "PiVersionSnapshotError"
    assert excinfo.value.detail_kind == "pi_version_snapshot_version_key_invalid"
    assert excinfo.value.expected_count == 1
    assert excinfo.value.actual_count == 1


@pytest.mark.parametrize("generation", (0, -1, "1", True))
def test_version_snapshot_invalid_generation_is_structured(generation: object) -> None:
    version = stable_pi_version_key("extractor", "prompt")
    row = (version, version, generation, "stable", 1)

    with pytest.raises(RuntimeError, match="generation is invalid") as excinfo:
        _store(_TraceConnection([([row], None)])).read_pi_version_snapshot(PROJECT)

    assert type(excinfo.value).__name__ == "PiVersionSnapshotError"
    assert excinfo.value.detail_kind == "pi_version_snapshot_generation_invalid"
    assert excinfo.value.expected_count == 1
    assert excinfo.value.actual_count == 1


@pytest.mark.parametrize("epoch", (0, -2, "1", False))
def test_version_snapshot_invalid_registry_epoch_is_structured(epoch: object) -> None:
    version = stable_pi_version_key("extractor", "prompt")
    row = (version, version, 1, "stable", epoch)

    with pytest.raises(RuntimeError, match="registry epoch is invalid") as excinfo:
        _store(_TraceConnection([([row], None)])).read_pi_version_snapshot(PROJECT)

    assert type(excinfo.value).__name__ == "PiVersionSnapshotError"
    assert excinfo.value.detail_kind == "pi_version_snapshot_epoch_invalid"
    assert excinfo.value.expected_count == 1
    assert excinfo.value.actual_count == 1


def test_version_snapshot_accepts_valid_tuple_and_dict_rows_and_redacts_diagnostic() -> None:
    from agent_knowledge.public_safe_util import build_safe_gap_diagnostic

    version = stable_pi_version_key("extractor", "prompt")
    tuple_row = (version, version, 7, "stable", 3)
    tuple_snapshot = _store(_TraceConnection([([tuple_row], None)])).read_pi_version_snapshot(PROJECT)
    assert tuple_snapshot.project == PROJECT
    assert tuple_snapshot.active_version_key == version
    assert tuple_snapshot.write_version_key == version
    assert tuple_snapshot.generation == 7
    assert tuple_snapshot.registry_epoch == 3

    dict_row = {
        "active_version_key": version,
        "write_version_key": version,
        "generation": 8,
        "transition_state": "stable",
        "registry_epoch": 4,
    }
    dict_snapshot = _store(_TraceConnection([([dict_row], None)])).read_pi_version_snapshot(PROJECT)
    assert dict_snapshot.generation == 8
    assert dict_snapshot.registry_epoch == 4

    bad_row = (version, version, 0, "stable", 4)
    with pytest.raises(RuntimeError) as excinfo:
        _store(_TraceConnection([([bad_row], None)])).read_pi_version_snapshot(PROJECT)
    diagnostic = build_safe_gap_diagnostic(
        excinfo.value, reason_code="PiVersionSnapshotError", stage="reconcile"
    )
    assert diagnostic["detail_kind"] == "pi_version_snapshot_generation_invalid"
    assert PROJECT not in repr(diagnostic)
    assert version not in repr(diagnostic)
    assert str(excinfo.value) not in repr(diagnostic)
