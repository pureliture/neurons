"""Pi graph store/adapter/correction contract tests with an injected driver.

No live Neo4j, PG, model, raw transcript, or secret is used. The fake driver
implements the real ``neo4j.Driver`` session/execute_write/execute_read shape,
so these assertions cover the actual driver call surface.
"""

from __future__ import annotations

from collections.abc import Mapping
from types import SimpleNamespace

import re
import pytest

from agent_knowledge.llm_brain_core.pi_compact.adapter import (
    PiNeo4jGraphMemoryAdapter,
)
from agent_knowledge.llm_brain_core.pi_compact.correction import correct_fact
from agent_knowledge.llm_brain_core.pi_compact.neo4j_store import (
    PiNeo4jStore,
    PiPublicSafeError,
    PiStaleEpochError,
    operation_id_for,
    support_id_for,
)
from agent_knowledge.llm_brain_core.pi_compact.models import stable_pi_version_key
from agent_knowledge.postgres_store.pgvector_store import pi_support_id

_PROJECT = "neurons"
_WINDOW = "sha256:" + "a" * 64
_OP_ID = "sha256:" + "d" * 64
_SESSION = "sha256:" + "a2" * 32
_QUOTE_SHA = "sha256:" + "b" * 64
_SUPPORT = "sha256:" + "1" * 64
_LEASE_EPOCH = 7
_AT_09 = "2026-11-28T09:00:00+00:00"
_AT_10 = "2026-11-28T10:00:00+00:00"
_VERSION_KEY = stable_pi_version_key("pi-1", "prompt-1")


class _Result:
    def __init__(self, records: list[dict]) -> None:
        self._records = records

    def single(self) -> dict | None:
        return self._records[0] if self._records else None

    def __iter__(self):
        return iter(self._records)


class _Tx:
    def __init__(self, driver: "_FakeDriver") -> None:
        self._driver = driver

    def run(self, cypher: str, params: dict | None = None) -> _Result:
        self._driver.calls.append((cypher, dict(params or {})))
        return _Result(self._driver.response(cypher))


class _Session:
    def __init__(self, driver: "_FakeDriver") -> None:
        self._driver = driver

    def __enter__(self) -> "_Session":
        return self

    def __exit__(self, *args: object) -> bool:
        return False

    def execute_write(self, fn, *args):
        self._driver.writes += 1
        return fn(_Tx(self._driver), *args)

    def execute_read(self, fn, *args):
        self._driver.reads += 1
        return fn(_Tx(self._driver), *args)


class _FakeDriver:
    def __init__(
        self,
        *,
        op_status: str = "STAGED",
        op_epoch: int = _LEASE_EPOCH,
        staged: tuple[dict, ...] = (),
        current: tuple[dict, ...] = (),
        candidates: tuple[dict, ...] = (),
    ) -> None:
        self.op_status = op_status
        self.op_epoch = op_epoch
        self.staged = list(staged)
        self.current = list(current)
        self.candidates = list(candidates)
        self.calls: list[tuple[str, dict]] = []
        self.sessions: list[dict] = []
        self.writes = 0
        self.reads = 0

    def session(self, **kwargs):
        self.sessions.append(kwargs)
        return _Session(self)

    def response(self, cypher: str) -> list[dict]:
        if "RETURN f AS fact, o.window_id" in cypher:
            return self.candidates
        if "RETURN o.status AS status" in cypher:
            return [{
                "status": self.op_status,
                "lease_epoch": self.op_epoch,
                "version_key": _VERSION_KEY,
            }]
        if "RETURN f AS fact" in cypher:
            return self.staged
        if "c.timestamp_quality AS timestamp_quality" in cypher:
            return self.current
        return []


def _evidence(*, ordinal: int = 3, start: int = 10, end: int = 22, **extra) -> SimpleNamespace:
    return SimpleNamespace(
        source_ordinal=ordinal,
        redacted_utf8_start=start,
        redacted_utf8_end=end,
        quote_sha256=_QUOTE_SHA,
        observed_at=_AT_09,
        timestamp_quality="exact_turn_ts",
        **extra,
    )


def _fact(
    *,
    fact_id: str = "pi_fact:abc",
    asserted_at: str = _AT_10,
    fact_text: str = "Decision is recorded",
    object_key: str = "sha256:" + "c" * 64,
    evidence: tuple = (),
) -> SimpleNamespace:
    return SimpleNamespace(
        fact_id=fact_id,
        slot_key="decision",
        subject_key="pi_subject:123",
        predicate="records",
        object_value="recorded",
        object_entity_key="",
        fact_text=fact_text,
        slot_cardinality="one",
        state_change="assert",
        prior_value_hint="",
        asserted_at=asserted_at,
        timestamp_quality="exact_turn_ts",
        evidence=evidence,
        object_key=object_key,
    )


def _result(*facts: SimpleNamespace, operation_id: str = _OP_ID) -> SimpleNamespace:
    return SimpleNamespace(
        operation_id=operation_id,
        window_id=_WINDOW,
        extractor_version="pi-1",
        prompt_version="prompt-1",
        operation_kind="window",
        entities=(SimpleNamespace(
            canonical_key="pi_entity:1",
            name="Project",
            entity_type="Project",
            summary="redacted summary",
            evidence=(_evidence(ordinal=4),),
        ),) if facts else (),
        facts=facts,
    )


def _window() -> SimpleNamespace:
    return SimpleNamespace(
        window_id=_WINDOW,
        project=_PROJECT,
        session_id_hash=_SESSION,
        context_compaction_summary="context only",
        context_prev_turn="not evidence",
    )


def _lease() -> SimpleNamespace:
    return SimpleNamespace(
        project=_PROJECT,
        session_id_hash=_SESSION,
        owner="worker-1",
        lease_epoch=_LEASE_EPOCH,
        lease_until=_AT_10,
        committed_cursor=None,
        prefix_digest="sha256:" + "e" * 64,
    )


def _keys(value: object) -> set[str]:
    if isinstance(value, Mapping):
        found = set(value.keys())
        for item in value.values():
            found |= _keys(item)
        return found
    if isinstance(value, (list, tuple)):
        found: set[str] = set()
        for item in value:
            found |= _keys(item)
        return found
    return set()


def test_public_safe_gate_runs_before_any_driver_session() -> None:
    driver = _FakeDriver()
    store = PiNeo4jStore(driver=driver)
    with pytest.raises(PiPublicSafeError):
        store.stage_operation(_lease(), _window(), _result(_fact(fact_text="API_KEY: hunter2")))
    assert driver.sessions == []
    assert driver.writes == 0


def test_verbatim_evidence_is_rejected_before_write() -> None:
    driver = _FakeDriver()
    store = PiNeo4jStore(driver=driver)
    with pytest.raises(PiPublicSafeError):
        store.stage_operation(
            _lease(), _window(), _result(_fact(evidence=(_evidence(exact_quote="quoted turn"),)))
        )
    assert driver.sessions == []


def test_stage_writes_only_derived_properties_via_execute_write() -> None:
    driver = _FakeDriver()
    store = PiNeo4jStore(driver=driver)
    store.stage_operation(_lease(), _window(), _result(_fact(evidence=(_evidence(),))))

    assert driver.writes == 1
    assert driver.reads == 0
    assert any("PiOperation" in cypher for cypher, _ in driver.calls)
    assert any("'STAGED'" in cypher for cypher, _ in driver.calls)
    written_keys = set()
    for cypher, params in driver.calls:
        assert "exact_quote" not in _keys(params)
        assert "redacted_text" not in _keys(params)
        assert "summary_context" not in _keys(params)
        if "PiOperation" in cypher:
            written_keys |= _keys(params)
    for cypher, params in driver.calls:
        for name in set(re.findall(r"\$([A-Za-z_][A-Za-z0-9_]*)", cypher)):
            assert name in params, f"missing Cypher parameter {name}"


def test_stage_uses_version_scoped_fact_entity_and_support_identity() -> None:
    driver = _FakeDriver()
    store = PiNeo4jStore(driver=driver)
    store.stage_operation(_lease(), _window(), _result(_fact(evidence=(_evidence(),))))

    fact_queries = [c for c, _ in driver.calls if "MERGE (f:PiFact" in c]
    entity_queries = [c for c, _ in driver.calls if "MERGE (e:PiEntity" in c]
    support_queries = [c for c, _ in driver.calls if "MERGE (s)-[:SUPPORTS]->(f)" in c]
    assert fact_queries and "version_key:$version_key" in fact_queries[0]
    assert entity_queries and "version_key:$version_key" in entity_queries[0]
    assert support_queries and "version_key:$version_key" in support_queries[0]
    assert all(
        params.get("version_key") == _VERSION_KEY
        for cypher, params in driver.calls
        if "$version_key" in cypher
    )


def test_stale_epoch_promotion_writes_nothing() -> None:
    driver = _FakeDriver(op_epoch=_LEASE_EPOCH + 1)
    store = PiNeo4jStore(driver=driver)
    with pytest.raises(PiStaleEpochError):
        store.promote_operation(_PROJECT, _WINDOW, _OP_ID, _LEASE_EPOCH)
    assert not any("SET f.currentness" in cypher for cypher, _ in driver.calls)
    assert not any("SET o.status='PROMOTED'" in cypher for cypher, _ in driver.calls)


def test_promotion_uses_source_time_for_current_and_history() -> None:
    staged = {"fact": _fact().__dict__ | {"object_key": "sha256:" + "c" * 64}}
    current = {
        "fact_id": "pi_fact:older",
        "asserted_at": _AT_09,
        "timestamp_quality": "exact_turn_ts",
        "object_key": "sha256:" + "f" * 64,
    }
    driver = _FakeDriver(staged=(staged,), current=(current,))
    store = PiNeo4jStore(driver=driver)
    store.promote_operation(_PROJECT, _WINDOW, _OP_ID, _LEASE_EPOCH)

    updates = [params for cypher, params in driver.calls if "SET f.currentness" in cypher]
    assert len(updates) == 1
    assert updates[0]["currentness"] == "current"
    assert updates[0]["conflict"] is False
    assert any("SET c.currentness='history'" in cypher for cypher, _ in driver.calls)
    assert any("SET o.status='PROMOTED'" in cypher for cypher, _ in driver.calls)


def test_equal_source_time_marks_conflict_without_overwrite() -> None:
    staged = {"fact": _fact(asserted_at=_AT_09).__dict__}
    current = {
        "fact_id": "pi_fact:other",
        "asserted_at": _AT_09,
        "timestamp_quality": "exact_turn_ts",
        "object_key": "sha256:" + "f" * 64,
    }
    driver = _FakeDriver(staged=(staged,), current=(current,))
    store = PiNeo4jStore(driver=driver)
    store.promote_operation(_PROJECT, _WINDOW, _OP_ID, _LEASE_EPOCH)

    updates = [params for cypher, params in driver.calls if "SET f.currentness" in cypher]
    assert updates[0]["currentness"] == "conflict"
    assert updates[0]["conflict"] is True
    assert any("SET c.conflict=true" in cypher for cypher, _ in driver.calls)
    assert not any("SET c.currentness='history'" in cypher for cypher, _ in driver.calls)


def test_query_only_reads_promoted_facts_with_final_evidence_shape() -> None:
    candidate = {
        "fact": _fact().__dict__ | {"project": _PROJECT, "operation_id": _OP_ID, "currentness": "current"},
        "window_id": _WINDOW,
        "lease_epoch": _LEASE_EPOCH,
        "supports": [{"support_id": _SUPPORT, "source_ordinal": 3,
                      "redacted_utf8_start": 10, "redacted_utf8_end": 22,
                      "quote_sha256": _QUOTE_SHA, "observed_at": _AT_09,
                      "timestamp_quality": "exact_turn_ts"}],
    }
    driver = _FakeDriver(candidates=(candidate,))
    store = PiNeo4jStore(driver=driver)
    found = store.query_fact_candidates(_PROJECT, "decision")

    assert driver.reads == 1 and driver.writes == 0
    assert any("status:'PROMOTED'" in cypher for cypher, _ in driver.calls)
    assert len(found) == 1
    assert found[0].evidence_refs[0].support_id == _SUPPORT
    assert set(found[0].evidence_refs[0].__dict__) == {
        "support_id", "source_ordinal", "redacted_utf8_start", "redacted_utf8_end",
        "quote_sha256", "observed_at", "timestamp_quality",
    }


def test_query_and_adapter_can_scope_to_version_key() -> None:
    driver = _FakeDriver()
    store = PiNeo4jStore(driver=driver)
    store.query_fact_candidates(_PROJECT, "decision", version_key=_VERSION_KEY)
    query_calls = [
        params for cypher, params in driver.calls
        if "RETURN f AS fact, o.window_id" in cypher
    ]
    assert query_calls and query_calls[0]["version_key"] == _VERSION_KEY

    adapter = PiNeo4jGraphMemoryAdapter(
        store, _VerifyPg(set()), default_project=_PROJECT, version_key=_VERSION_KEY
    )
    adapter.search_context(brain_id=_PROJECT, query="decision")
    assert any(
        params.get("version_key") == _VERSION_KEY
        for cypher, params in driver.calls
        if "RETURN f AS fact, o.window_id" in cypher
    )


class _VerifyPg:
    def __init__(self, verified: set[str]) -> None:
        self.verified = verified
        self.calls: list[tuple[str, list[tuple[str, str, str]]]] = []

    def verify_committed_pi_supports(self, project: str, supports):
        self.calls.append((project, list(supports)))
        return set(self.verified)


def _candidate(fact_id: str, support_id: str) -> dict:
    return {
        "fact": _fact(fact_id=fact_id).__dict__ | {
            "project": _PROJECT,
            "operation_id": _OP_ID,
            "currentness": "current",
        },
        "window_id": _WINDOW,
        "lease_epoch": _LEASE_EPOCH,
        "supports": [{"support_id": support_id, "source_ordinal": 3,
                      "redacted_utf8_start": 10, "redacted_utf8_end": 22,
                      "quote_sha256": _QUOTE_SHA, "observed_at": _AT_09,
                      "timestamp_quality": "exact_turn_ts"}],
    }


def test_adapter_verifies_all_candidates_in_one_pg_batch() -> None:
    driver = _FakeDriver(candidates=(
        _candidate("pi_fact:good", _SUPPORT),
        _candidate("pi_fact:bad", "sha256:" + "2" * 64),
    ))
    pg = _VerifyPg({_SUPPORT})
    adapter = PiNeo4jGraphMemoryAdapter(PiNeo4jStore(driver=driver), pg, default_project=_PROJECT)

    result = adapter.search_context(brain_id=_PROJECT, query="decision")

    assert len(pg.calls) == 1
    assert len(pg.calls[0][1]) == 2
    assert pg.calls[0][0] == _PROJECT
    assert pg.calls[0][1] == [
        (_WINDOW, _OP_ID, _SUPPORT),
        (_WINDOW, _OP_ID, "sha256:" + "2" * 64),
    ]
    assert [episode.payload["fact_id"] for episode in result.episodes] == ["pi_fact:good"]
    assert result.status == "available"
    assert "exact_quote" not in _keys(result.episodes[0].payload)
    payload = result.episodes[0].payload
    assert payload["source"] == "session_graph"
    assert payload["authority_source"] == "derived_session_graph"
    assert payload["window_id"] == _WINDOW
    assert payload["temporal_conflict"] is False


def test_adapter_returns_no_fact_when_pg_verification_fails() -> None:
    class FailingPg:
        def verify_committed_pi_supports(self, project, supports):
            raise RuntimeError("backend token leak")

    driver = _FakeDriver(candidates=(_candidate("pi_fact:good", _SUPPORT),))
    adapter = PiNeo4jGraphMemoryAdapter(PiNeo4jStore(driver=driver), FailingPg(), default_project=_PROJECT)
    result = adapter.search_context(brain_id=_PROJECT, query="decision")
    assert result.status == "error"
    assert result.episodes == ()
    assert "leak" not in " ".join(result.details)


def test_adapter_requires_project_and_does_not_write_authority_episodes() -> None:
    driver = _FakeDriver()
    adapter = PiNeo4jGraphMemoryAdapter(PiNeo4jStore(driver=driver), _VerifyPg(set()))
    with pytest.raises(ValueError):
        adapter.search_context(brain_id="", query="decision")
    assert adapter.upsert_episode(object()) == "failed"  # type: ignore[arg-type]
    assert driver.writes == 0


def test_adapter_normalizes_prefixed_brain_id_for_project_scoped_reads() -> None:
    driver = _FakeDriver(candidates=(_candidate("pi_fact:good", _SUPPORT),))
    pg = _VerifyPg({_SUPPORT})
    adapter = PiNeo4jGraphMemoryAdapter(PiNeo4jStore(driver=driver), pg)

    result = adapter.search_context(
        brain_id=f"/project/{_PROJECT}", query="decision"
    )

    assert result.status == "available"
    assert pg.calls[0][0] == _PROJECT
    assert any(params.get("project") == _PROJECT for _, params in driver.calls)
    assert [episode.payload["fact_id"] for episode in result.episodes] == ["pi_fact:good"]


class _DisputePg:
    def __init__(self, events: list[str], *, fail: bool = False) -> None:
        self.events = events
        self.fail = fail

    def dispute_pi_supports(self, project, fact_id, support_ids, reason_code):
        self.events.append("dispute")
        if self.fail:
            raise RuntimeError("PG unavailable")
        return "dispute:1"


class _EventStore(PiNeo4jStore):
    def __init__(self, driver: _FakeDriver, events: list[str]) -> None:
        super().__init__(driver=driver)
        self.events = events

    def deactivate_supports(self, project, support_ids, correction_id):
        self.events.append("deactivate")
        super().deactivate_supports(project, support_ids, correction_id)


def test_correction_disputes_first_and_fails_closed() -> None:
    events: list[str] = []
    driver = _FakeDriver()
    store = _EventStore(driver, events)
    with pytest.raises(Exception):
        correct_fact(
            pg=_DisputePg(events, fail=True),
            store=store,
            project=_PROJECT,
            fact_id="pi_fact:bad",
            support_ids=[_SUPPORT],
            correction_id="pi_correction:1",
        )
    assert events == ["dispute"]
    assert driver.writes == 0


def test_correction_deactivates_only_disputed_supports() -> None:
    events: list[str] = []
    driver = _FakeDriver()
    store = _EventStore(driver, events)
    receipt = correct_fact(
        pg=_DisputePg(events),
        store=store,
        project=_PROJECT,
        fact_id="pi_fact:bad",
        support_ids=[_SUPPORT, _SUPPORT, "sha256:" + "3" * 64],
        correction_id="pi_correction:1",
    )
    assert events == ["dispute", "deactivate"]
    assert receipt.support_ids == (_SUPPORT, "sha256:" + "3" * 64)
    deactivate = [params for cypher, params in driver.calls if "s.deactivated_by" in cypher]
    assert deactivate[0]["support_ids"] == (_SUPPORT, "sha256:" + "3" * 64)


class _ResumePg:
    def __init__(self) -> None:
        self.marked: list[tuple[str, str, str]] = []

    def load_unpromoted_pi_operations(self, project, session_id_hash):
        return (SimpleNamespace(
            lease=_lease(),
            window=_window(),
            result=_result(),
            superseded_window_ids=(),
        ),)

    def mark_pi_operation_promoted(self, project, window_id, operation_id):
        self.marked.append((project, window_id, operation_id))


def test_resume_replays_committed_receipt_without_model_or_restage() -> None:
    driver = _FakeDriver()
    pg = _ResumePg()
    store = PiNeo4jStore(driver=driver)
    assert store.resume_unpromoted(pg=pg, project=_PROJECT, session_id_hash=_SESSION) == 1
    assert driver.writes == 1
    assert pg.marked == [(_PROJECT, _WINDOW, _OP_ID)]
    assert not any("PiOperation" in cypher and "MERGE" in cypher for cypher, _ in driver.calls)


def test_operation_id_is_stable_and_has_no_attempt_counter() -> None:
    first = operation_id_for(
        window_id=_WINDOW, extractor_version="pi-1", prompt_version="prompt-1",
        correction_id="pi_correction:1",
    )
    retry = operation_id_for(
        window_id=_WINDOW, extractor_version="pi-1", prompt_version="prompt-1",
        correction_id="pi_correction:1",
    )
    other = operation_id_for(
        window_id=_WINDOW, extractor_version="pi-1", prompt_version="prompt-1",
        correction_id="pi_correction:2",
    )
    assert first == retry and first != other


def test_historical_as_of_read_uses_the_same_pg_gate() -> None:
    driver = _FakeDriver(candidates=(_candidate("pi_fact:good", _SUPPORT),))
    pg = _VerifyPg(set())
    adapter = PiNeo4jGraphMemoryAdapter(
        PiNeo4jStore(driver=driver), pg, default_project=_PROJECT
    )
    result = adapter.search_context(
        brain_id=_PROJECT, query="decision", as_of=_AT_09, include_historical=True
    )
    assert result.status == "available"
    assert result.episodes == ()
    assert len(pg.calls) == 1
    assert any("f.asserted_at <= $as_of" in cypher for cypher, _ in driver.calls)

def test_support_id_matches_pg_canonical_helper() -> None:
    driver = _FakeDriver()
    store = PiNeo4jStore(driver=driver)
    evidence = _evidence()
    store.stage_operation(_lease(), _window(), _result(_fact(evidence=(evidence,))))

    support_writes = [
        params
        for cypher, params in driver.calls
        if "PiSupport" in cypher and "-[:SUPPORTS]->" in cypher
    ]
    assert len(support_writes) == 1
    expected = pi_support_id(_PROJECT, _WINDOW, _OP_ID, "pi_fact:abc", evidence)
    assert support_writes[0]["fact_supports"][0]["support_id"] == expected
    assert support_id_for(
        _PROJECT,
        _WINDOW,
        _OP_ID,
        "pi_fact:abc",
        {
            "source_ordinal": 3,
            "redacted_utf8_start": 10,
            "redacted_utf8_end": 22,
            "quote_sha256": _QUOTE_SHA,
            "observed_at": _AT_09,
            "timestamp_quality": "exact_turn_ts",
        },
    ) == expected


def test_late_backfill_is_marked_history() -> None:
    staged = {"fact": _fact(asserted_at=_AT_09).__dict__}
    current = {
        "fact_id": "pi_fact:newer",
        "asserted_at": _AT_10,
        "timestamp_quality": "exact_turn_ts",
        "object_key": "sha256:" + "f" * 64,
    }
    driver = _FakeDriver(staged=(staged,), current=(current,))
    store = PiNeo4jStore(driver=driver)
    store.promote_operation(_PROJECT, _WINDOW, _OP_ID, _LEASE_EPOCH)

    updates = [params for cypher, params in driver.calls if "SET f.currentness" in cypher]
    assert len(updates) == 1
    assert updates[0]["currentness"] == "history"
    assert updates[0]["conflict"] is False
    assert updates[0]["superseded_by"] == "pi_fact:newer"
    assert not any("SET c.currentness='history'" in cypher for cypher, _ in driver.calls)


def test_missing_timestamp_is_conflict_without_overwrite() -> None:
    staged = {"fact": _fact(asserted_at=None).__dict__ | {"timestamp_quality": "missing"}}
    current = {
        "fact_id": "pi_fact:other",
        "asserted_at": _AT_10,
        "timestamp_quality": "exact_turn_ts",
        "object_key": "sha256:" + "f" * 64,
    }
    driver = _FakeDriver(staged=(staged,), current=(current,))
    store = PiNeo4jStore(driver=driver)
    store.promote_operation(_PROJECT, _WINDOW, _OP_ID, _LEASE_EPOCH)

    updates = [params for cypher, params in driver.calls if "SET f.currentness" in cypher]
    assert updates[0]["currentness"] == "conflict"
    assert updates[0]["conflict"] is True
    assert any("SET c.conflict=true" in cypher for cypher, _ in driver.calls)
    assert not any("SET c.currentness='history'" in cypher for cypher, _ in driver.calls)


def test_promoted_operation_with_stale_epoch_raises() -> None:
    driver = _FakeDriver(op_status="PROMOTED", op_epoch=_LEASE_EPOCH + 1)
    store = PiNeo4jStore(driver=driver)
    with pytest.raises(PiStaleEpochError):
        store.promote_operation(_PROJECT, _WINDOW, _OP_ID, _LEASE_EPOCH)
    assert not any("SET o.status='PROMOTED'" in cypher for cypher, _ in driver.calls)


def test_correction_does_not_change_fact_currentness() -> None:
    events: list[str] = []
    driver = _FakeDriver()
    store = _EventStore(driver, events)
    correct_fact(
        pg=_DisputePg(events),
        store=store,
        project=_PROJECT,
        fact_id="pi_fact:bad",
        support_ids=[_SUPPORT],
        correction_id="pi_correction:1",
    )
    assert events == ["dispute", "deactivate"]
    assert not any("SET f.currentness" in cypher for cypher, _ in driver.calls)
    assert driver.writes == 1


def test_legacy_pg_support_id_is_canonicalized_for_graph_candidate() -> None:
    pg = _VerifyPg({_SUPPORT})
    driver = _FakeDriver(candidates=(
        _candidate("pi_fact:good", "pi-support:" + "1" * 64),
    ))
    adapter = PiNeo4jGraphMemoryAdapter(
        PiNeo4jStore(driver=driver), pg, default_project=_PROJECT
    )

    result = adapter.search_context(brain_id=_PROJECT, query="decision")

    assert result.status == "available"
    assert len(result.episodes) == 1
    assert result.episodes[0].payload["supports"][0]["support_id"] == _SUPPORT
    assert pg.calls[0][1] == [(_WINDOW, _OP_ID, _SUPPORT)]
