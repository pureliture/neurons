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
    PiVerificationError,
)
from agent_knowledge.llm_brain_core.pi_compact.correction import correct_fact
from agent_knowledge.llm_brain_core.pi_compact.neo4j_store import (
    PiFactOwnershipConflictError,
    PiNeo4jStore,
    PiOperationStateError,
    PiPublicSafeError,
    PiStoreError,
    PiStaleEpochError,
    operation_id_for,
    support_id_for,
)
from agent_knowledge.llm_brain_core.pi_compact.models import PiGraphAction, stable_pi_version_key
from agent_knowledge.postgres_store.pgvector_store import pi_support_id
from agent_knowledge.public_safe_util import build_safe_gap_diagnostic, extract_safe_top_frame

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
_GENERATION = 7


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
        if "MATCH (n {project:$project})" in cypher and "AS invalid" in cypher:
            return _Result([{"invalid": getattr(self._driver, "scope_invalid", 0)}])
        if "AS invalid" in cypher:
            return _Result([{"invalid": 0}])
        if "SHOW CONSTRAINTS" in cypher:
            return _Result([{"operation_count": 1, "support_count": 1, "fence_count": 1,
                             "fact_count": 1, "entity_count": 1}])
        if "SHOW INDEXES" in cypher:
            return _Result([{key: int(key != getattr(self._driver, "offline_index", ""))
                             for key in ("operation_count", "operation_fence_count", "fact_count",
                                         "entity_count", "support_count", "support_fence_count")}])
        if "ON CREATE SET l.binding=$binding" in cypher:
            p = params or {}
            key = (str(p.get("project") or ""), str(p.get("key") or ""))
            witness = self._driver.witnesses.get(key)
            if witness is None:
                witness = {"binding": str(p.get("binding") or ""), "outcome": "open"}
                self._driver.witnesses[key] = witness
            return _Result([{"binding": witness["binding"], "outcome": witness["outcome"]}])
        if "SET l.outcome=$outcome" in cypher:
            p = params or {}
            key = (str(p.get("project") or ""), str(p.get("key") or ""))
            witness = self._driver.witnesses.get(key)
            if (witness is not None and witness["binding"] == str(p.get("binding") or "")
                    and witness["outcome"] == "open"):
                witness["outcome"] = str(p.get("outcome") or "")
                return _Result([{"updated": 1}])
            return _Result([{"updated": 0}])
        if "RETURN l.serial AS serial" in cypher:
            return _Result([{"serial": 1}])
        if "RETURN s AS support" in cypher:
            p = params or {}
            return _Result([{"support": {**p["row"], **{k: p[k] for k in (
                "project", "version_key", "operation_id", "session_id_hash")}}}])
        if "RETURN sid AS support_id" in cypher:
            records = []
            for sid in (params or {}).get("support_ids", ()):
                for candidate in self._driver.candidates:
                    for support in candidate.get("supports", ()):
                        canonical = support["support_id"].replace("pi-support:", "sha256:")
                        if canonical != sid:
                            continue
                        fact = candidate["fact"]
                        operation = {"project": _PROJECT, "version_key": _VERSION_KEY,
                                     "generation": _GENERATION, "session_id_hash": _SESSION,
                                     "window_id": _WINDOW, "operation_id": _OP_ID,
                                     **candidate.get("operation", {})}
                        scoped = {"project": _PROJECT, "version_key": _VERSION_KEY,
                                  "session_id_hash": operation["session_id_hash"],
                                  "window_id": operation["window_id"],
                                  "operation_id": operation["operation_id"],
                                  "fact_id": fact["fact_id"], "entity_key": "",
                                  "active": True, "disputed": False,
                                  **support, "support_id": canonical}
                        targets = list(candidate.get("targets", (fact,)))
                        if any(scoped[name] != (params or {}).get(name) for name in ("project", "version_key")):
                            scoped = None
                            operation = None
                            targets = []
                        records.append({"support_id": sid, "support": scoped, "operation": operation,
                                        "targets": targets})
            return _Result(records)
        if "RETURN f AS fact, o AS operation" in cypher:
            rows = []
            for candidate in self._driver.candidates:
                operation = {"project": _PROJECT, "version_key": _VERSION_KEY, "generation": _GENERATION,
                             "session_id_hash": _SESSION, "window_id": _WINDOW, "operation_id": _OP_ID}
                rows.append({**candidate, "operation": operation, "session_id_hash": _SESSION,
                             "support_ids": [s["support_id"].replace("pi-support:", "sha256:") for s in candidate["supports"]]})
            return _Result(rows)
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
        identity: dict | None = None,
    ) -> None:
        self.op_status = op_status
        self.op_epoch = op_epoch
        self.staged = list(staged)
        self.current = list(current)
        self.candidates = list(candidates)
        self.identity = identity
        self.calls: list[tuple[str, dict]] = []
        self.sessions: list[dict] = []
        self.witnesses: dict[tuple[str, str], dict] = {}
        self.writes = 0
        self.reads = 0

    def session(self, **kwargs):
        self.sessions.append(kwargs)
        return _Session(self)

    def response(self, cypher: str) -> list[dict]:
        if "RETURN o AS operation" in cypher:
            return [{"operation": self.identity}] if self.identity is not None else []
        if "RETURN f AS fact, o.window_id" in cypher:
            return self.candidates
        if "RETURN o.status AS status" in cypher:
            return [{
                "status": self.op_status,
                "lease_epoch": self.op_epoch,
                "version_key": _VERSION_KEY,
                "generation": _GENERATION,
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
        version_key=_VERSION_KEY,
        generation=_GENERATION,
        lease_until=_AT_10,
        committed_cursor=None,
        prefix_digest="sha256:" + "e" * 64,
    )


def _ticket(phase: str = "stage", **overrides) -> PiGraphAction:
    values = {
        "project": _PROJECT,
        "version_key": _VERSION_KEY,
        "generation": _GENERATION,
        "session_id_hash": _SESSION,
        "window_id": _WINDOW,
        "operation_id": _OP_ID,
        "phase": phase,
        "action_id": "sha256:" + "9" * 64,
        "owner": "worker-1",
        "lease_epoch": _LEASE_EPOCH,
    }
    values.update(overrides)
    return PiGraphAction(**values)


class _ActionTicketPg:
    def verify_pi_action_ticket(self, ticket) -> bool:
        return True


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


class _StagePg(_ActionTicketPg):
    def verify_fenced_pi_graph_stage(self, payload):
        return True


class _NoCrossSessionTransferPg(_StagePg):
    def verify_fenced_fact_supersession(self, **kwargs):
        pytest.fail("cross-session fact must not reach PG transfer verification")

    def verify_fenced_fact_replacement(self, **kwargs):
        pytest.fail("cross-session fact must not reach PG replacement verification")


class _MergeVerifyPg(_NoCrossSessionTransferPg):
    def __init__(self, verified: set[str] | None = None) -> None:
        self.verified = {_SUPPORT} if verified is None else set(verified)
        self.verify_calls: list[dict] = []

    def verify_fenced_pi_supports(
        self, project: str, supports, *, version_key, generation,
        session_id_hash=None, allow_disputed=False, correction_id=None,
        allow_unpromoted=False,
    ):
        self.verify_calls.append({
            "project": project,
            "supports": list(supports),
            "version_key": version_key,
            "generation": generation,
            "session_id_hash": session_id_hash,
            "allow_disputed": allow_disputed,
            "allow_unpromoted": allow_unpromoted,
        })
        return self.verified.intersection(sid for _, _, sid in supports)


_OTHER_SESSION = "sha256:" + "b3" * 32
_OLD_OPERATION = "sha256:" + "e" * 64
_OLD_WINDOW = "sha256:" + "6" * 64
_CORRECTION_ID = "pi-correction:" + "4" * 64


class _CollisionDriver(_FakeDriver):
    def __init__(
        self,
        *,
        fact: dict | None = None,
        support: dict | None = None,
        operation: dict | None = None,
        targets: tuple[dict, ...] | None = None,
    ) -> None:
        stored_fact = {
            **_fact().__dict__,
            "project": _PROJECT,
            "version_key": _VERSION_KEY,
            "operation_id": _OLD_OPERATION,
            "status": "PROMOTED",
            "currentness": "current",
            **(fact or {}),
        }
        stored_support = {
            "support_id": _SUPPORT,
            "source_ordinal": 3,
            "redacted_utf8_start": 10,
            "redacted_utf8_end": 22,
            "quote_sha256": _QUOTE_SHA,
            "observed_at": _AT_09,
            "timestamp_quality": "exact_turn_ts",
            **(support or {}),
        }
        stored_operation = {
            "operation_id": _OLD_OPERATION,
            "session_id_hash": _SESSION,
            "window_id": _OLD_WINDOW,
            **(operation or {}),
        }
        candidate = {"fact": stored_fact, "supports": (stored_support,), "operation": stored_operation}
        if targets is not None:
            candidate["targets"] = targets
        super().__init__(candidates=(candidate,))

    def response(self, cypher: str) -> list[dict]:
        if "RETURN f.operation_id AS owning_operation" in cypher:
            return [{"owning_operation": _OLD_OPERATION, "fact": self.candidates[0]["fact"]}]
        if "MATCH (f)<-[:SUPPORTS]-(s:PiSupport)" in cypher:
            return [{"support_id": _SUPPORT}]
        return super().response(cypher)


def _cross_session_result(*, operation_kind: str) -> SimpleNamespace:
    result = _result(_fact(evidence=(_evidence(),)))
    result.entities = ()
    result.operation_kind = operation_kind
    if operation_kind == "correction":
        result.correction_id = _CORRECTION_ID
    return result


def _cross_session_lease_window() -> tuple[SimpleNamespace, SimpleNamespace]:
    lease = _lease()
    lease.session_id_hash = _OTHER_SESSION
    window = _window()
    window.session_id_hash = _OTHER_SESSION
    return lease, window


def test_stage_requires_pg_receipt_authority() -> None:
    driver = _FakeDriver()
    with pytest.raises(PiStoreError, match="receipt authority unavailable"):
        PiNeo4jStore(driver=driver).stage_operation(_lease(), _window(), _result(_fact()))
    assert driver.sessions == []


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


def test_correction_identity_rejects_arbitrary_text_before_write() -> None:
    driver = _FakeDriver()
    result = _result(_fact())
    result.operation_kind = "correction"
    result.correction_id = "API_KEY: discarded"
    with pytest.raises(PiPublicSafeError, match="correction identity"):
        PiNeo4jStore(driver=driver).stage_operation(_lease(), _window(), result, pg=_StagePg(), ticket=_ticket())
    assert driver.sessions == []


@pytest.mark.parametrize("index", ["operation_count", "operation_fence_count", "fact_count", "support_count", "support_fence_count"])
def test_stage_rejects_unavailable_backing_index_before_mutation(index: str) -> None:
    driver = _FakeDriver()
    driver.offline_index = index
    with pytest.raises(PiStoreError, match="backing index is not online"):
        PiNeo4jStore(driver=driver).stage_operation(_lease(), _window(), _result(_fact(evidence=(_evidence(),))), pg=_StagePg(), ticket=_ticket())
    assert not any("MERGE (" in cypher and "l.binding" not in cypher for cypher, _ in driver.calls)


def test_stage_writes_only_derived_properties_via_execute_write() -> None:
    driver = _FakeDriver()
    store = PiNeo4jStore(driver=driver)
    store.stage_operation(_lease(), _window(), _result(_fact(evidence=(_evidence(),))), pg=_StagePg(), ticket=_ticket())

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
    store.stage_operation(_lease(), _window(), _result(_fact(evidence=(_evidence(),))), pg=_StagePg(), ticket=_ticket())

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


def test_cross_session_identical_window_fact_merges_only_support() -> None:
    driver = _CollisionDriver()
    lease, window = _cross_session_lease_window()
    ticket = _ticket(session_id_hash=_OTHER_SESSION)
    pg = _MergeVerifyPg()

    PiNeo4jStore(driver=driver).stage_operation(
        lease, window, _cross_session_result(operation_kind="window"),
        pg=pg, ticket=ticket,
    )

    assert len(pg.verify_calls) == 1
    assert pg.verify_calls[0]["supports"] == [(_OLD_WINDOW, _OLD_OPERATION, _SUPPORT)]
    assert pg.verify_calls[0]["session_id_hash"] is None
    assert pg.verify_calls[0]["allow_unpromoted"] is True
    assert not any("MERGE (f:PiFact" in cypher for cypher, _ in driver.calls)
    support_writes = [params for cypher, params in driver.calls if "MERGE (s)-[:SUPPORTS]->(f)" in cypher]
    assert len(support_writes) == 1
    assert [row["fact_id"] for row in support_writes[0]["fact_supports"]] == ["pi_fact:abc"]


@pytest.mark.parametrize("currentness", ["history", "duplicate", ""])
def test_cross_session_noncurrent_fact_restages_instead_of_silent_merge(currentness: str) -> None:
    driver = _CollisionDriver(fact={"currentness": currentness})
    lease, window = _cross_session_lease_window()
    ticket = _ticket(session_id_hash=_OTHER_SESSION)
    pg = _MergeVerifyPg()

    PiNeo4jStore(driver=driver).stage_operation(
        lease, window, _cross_session_result(operation_kind="window"),
        pg=pg, ticket=ticket,
    )

    assert pg.verify_calls == []
    fact_writes = [params for cypher, params in driver.calls if "MERGE (f:PiFact" in cypher]
    assert len(fact_writes) == 1
    assert [row["fact_id"] for row in fact_writes[0]["facts"]] == ["pi_fact:abc"]


def test_query_fact_candidates_scope_by_support_session_not_fact_owner() -> None:
    from agent_knowledge.llm_brain_core.pi_compact.pilot_fakes import _FakeDriver as _PilotDriver

    project = _PROJECT
    session_a = _SESSION
    session_b = _OTHER_SESSION
    op_a = _OLD_OPERATION
    op_b = _OP_ID
    win_a = _OLD_WINDOW
    win_b = _WINDOW
    support_a = _SUPPORT
    support_b = "sha256:" + "2" * 64
    driver = _PilotDriver()
    for op_id, session_id, win_id in ((op_a, session_a, win_a), (op_b, session_b, win_b)):
        driver.operations[(project, op_id)] = "PROMOTED"
        driver.epochs[(project, op_id)] = _LEASE_EPOCH
        driver.operation_nodes[(project, op_id)] = {
            "project": project, "operation_id": op_id, "window_id": win_id,
            "lease_epoch": _LEASE_EPOCH, "version_key": _VERSION_KEY,
            "generation": _GENERATION, "session_id_hash": session_id,
            "extractor_version": "pi-1", "prompt_version": "prompt-1",
            "operation_kind": "window", "correction_id": None,
            "source_hash": "sha256:" + "c" * 64, "source_locator_hash": "sha256:" + "d" * 64,
            "provider": "synthetic", "payload_hash": "sha256:" + "e" * 64, "status": "PROMOTED",
        }
    driver.facts[(project, "pi_fact:abc")] = {
        **_fact().__dict__, "project": project, "version_key": _VERSION_KEY,
        "operation_id": op_a, "status": "PROMOTED", "currentness": "current",
        "search_text": "decision recorded",
    }
    for support_id, op_id, session_id, win_id in (
        (support_a, op_a, session_a, win_a),
        (support_b, op_b, session_b, win_b),
    ):
        driver.supports[support_id] = {
            "support_id": support_id, "project": project, "version_key": _VERSION_KEY,
            "operation_id": op_id, "session_id_hash": session_id, "window_id": win_id,
            "fact_id": "pi_fact:abc", "entity_key": "", "active": True, "disputed": False,
            "source_ordinal": 3, "redacted_utf8_start": 10, "redacted_utf8_end": 22,
            "quote_sha256": _QUOTE_SHA, "observed_at": _AT_09,
            "timestamp_quality": "exact_turn_ts",
        }
    store = PiNeo4jStore(driver=driver, read_allowlist=(project,))

    found_b = store.query_fact_candidates(
        project, "decision", session_id_hash=session_b,
        version_key=_VERSION_KEY, generation=_GENERATION,
    )
    assert len(found_b) == 1
    assert found_b[0].fact_id == "pi_fact:abc"
    assert found_b[0].session_id_hash == session_b
    assert {ref.support_id for ref in found_b[0].evidence_refs} == {support_b}
    assert {(ref.window_id, ref.operation_id) for ref in found_b[0].evidence_refs} == {(win_b, op_b)}

    driver.supports[support_a]["active"] = False
    found_any = store.query_fact_candidates(
        project, "decision", version_key=_VERSION_KEY, generation=_GENERATION,
    )
    assert len(found_any) == 1
    assert {ref.support_id for ref in found_any[0].evidence_refs} == {support_b}


def test_cross_session_mixed_batch_merges_existing_and_stages_only_new_fact() -> None:
    class _MixedCollisionDriver(_CollisionDriver):
        def response(self, cypher: str) -> list[dict]:
            if "RETURN f.operation_id AS owning_operation" in cypher:
                fact_id = self.calls[-1][1].get("fact_id")
                if fact_id == "pi_fact:abc":
                    return [{"owning_operation": _OLD_OPERATION, "fact": self.candidates[0]["fact"]}]
                return []
            return super().response(cypher)

    driver = _MixedCollisionDriver()
    lease, window = _cross_session_lease_window()
    ticket = _ticket(session_id_hash=_OTHER_SESSION)
    pg = _MergeVerifyPg()
    result = _result(
        _fact(fact_id="pi_fact:abc", evidence=(_evidence(ordinal=3),)),
        _fact(fact_id="pi_fact:new", fact_text="Second session only fact", evidence=(_evidence(ordinal=5),)),
    )
    result.entities = ()

    PiNeo4jStore(driver=driver).stage_operation(lease, window, result, pg=pg, ticket=ticket)

    fact_writes = [params for cypher, params in driver.calls if "MERGE (f:PiFact" in cypher]
    assert len(fact_writes) == 1
    assert [row["fact_id"] for row in fact_writes[0]["facts"]] == ["pi_fact:new"]
    support_writes = [params for cypher, params in driver.calls if "MERGE (s)-[:SUPPORTS]->(f)" in cypher]
    assert len(support_writes) == 1
    assert [row["fact_id"] for row in support_writes[0]["fact_supports"]] == ["pi_fact:abc", "pi_fact:new"]


@pytest.mark.parametrize(
    "collision_kwargs",
    [
        {"fact": {"slot_key": "other_slot"}},
        {"fact": {"subject_key": "pi_subject:other"}},
        {"fact": {"predicate": "other_predicate"}},
        {"fact": {"object_value": "other_value"}},
        {"fact": {"object_entity_key": "pi_entity:other"}},
        {"fact": {"fact_text": "Different decision text"}},
        {"fact": {"status": "STAGED"}},
        {"support": {"active": False, "disputed": True}},
    ],
)
def test_cross_session_content_or_state_mismatch_raises_ownership_conflict(collision_kwargs: dict) -> None:
    driver = _CollisionDriver(**collision_kwargs)
    lease, window = _cross_session_lease_window()
    ticket = _ticket(session_id_hash=_OTHER_SESSION)

    with pytest.raises(PiFactOwnershipConflictError, match="already belongs to another operation") as excinfo:
        PiNeo4jStore(driver=driver).stage_operation(
            lease, window, _cross_session_result(operation_kind="window"),
            pg=_MergeVerifyPg(), ticket=ticket,
        )

    assert extract_safe_top_frame(excinfo.value) == "neo4j_store.py:_stage_tx"
    assert not any("MERGE (f:PiFact" in cypher for cypher, _ in driver.calls)
    assert not any("MERGE (s)-[:SUPPORTS]->(f)" in cypher for cypher, _ in driver.calls)


def test_cross_session_identical_correction_still_blocked_by_same_session_gate() -> None:
    driver = _CollisionDriver()
    lease, window = _cross_session_lease_window()
    ticket = _ticket(session_id_hash=_OTHER_SESSION)
    pg = _MergeVerifyPg()

    with pytest.raises(PiFactOwnershipConflictError, match="already belongs to another operation") as excinfo:
        PiNeo4jStore(driver=driver).stage_operation(
            lease, window, _cross_session_result(operation_kind="correction"),
            pg=pg, ticket=ticket,
        )

    assert extract_safe_top_frame(excinfo.value) == "neo4j_store.py:_stage_tx"
    assert pg.verify_calls == []
    assert not any("MERGE (f:PiFact" in cypher for cypher, _ in driver.calls)
    assert not any("MERGE (s)-[:SUPPORTS]->(f)" in cypher for cypher, _ in driver.calls)


def test_guarded_merge_rejects_unverified_owner_support_provenance() -> None:
    lease, window = _cross_session_lease_window()
    ticket = _ticket(session_id_hash=_OTHER_SESSION)

    driver = _CollisionDriver()
    with pytest.raises(PiStoreError, match="pi committed support receipt mismatch") as excinfo:
        PiNeo4jStore(driver=driver).stage_operation(
            lease, window, _cross_session_result(operation_kind="window"),
            pg=_MergeVerifyPg(verified=set()), ticket=ticket,
        )
    assert excinfo.value.detail_kind == "pg_receipt_support_set_mismatch"
    assert not any("MERGE (f:PiFact" in cypher for cypher, _ in driver.calls)
    assert not any("MERGE (s)-[:SUPPORTS]->(f)" in cypher for cypher, _ in driver.calls)

    driver_no_verifier = _CollisionDriver()
    with pytest.raises(PiStoreError, match="pi support receipt authority unavailable"):
        PiNeo4jStore(driver=driver_no_verifier).stage_operation(
            lease, window, _cross_session_result(operation_kind="window"),
            pg=_StagePg(), ticket=ticket,
        )
    assert not any("MERGE (f:PiFact" in cypher for cypher, _ in driver_no_verifier.calls)
    assert not any("MERGE (s)-[:SUPPORTS]->(f)" in cypher for cypher, _ in driver_no_verifier.calls)


def test_cross_session_fact_collision_marks_correction_replacement_blocked() -> None:
    driver = _CollisionDriver()
    lease, window = _cross_session_lease_window()

    assert PiNeo4jStore(driver=driver).correction_replacement_is_blocked(
        project=_PROJECT, lease=lease, window=window,
        result=_cross_session_result(operation_kind="correction"),
        superseded_window_ids=(_OLD_WINDOW,),
    ) is True
    assert driver.writes == 0


def _validation_payload(session_id_hash: str) -> dict:
    return {
        "project": _PROJECT,
        "version_key": _VERSION_KEY,
        "generation": _GENERATION,
        "session_id_hash": session_id_hash,
    }


def test_missing_versioned_support_is_blocked_by_stage_scope_guard() -> None:
    driver = _CollisionDriver()
    driver.scope_invalid = 1
    lease, window = _cross_session_lease_window()

    with pytest.raises(PiStoreError, match="legacy graph version provenance unavailable") as excinfo:
        PiNeo4jStore(driver=driver).stage_operation(
            lease, window, _cross_session_result(operation_kind="window"),
            pg=_StagePg(), ticket=_ticket(session_id_hash=_OTHER_SESSION),
        )

    assert extract_safe_top_frame(excinfo.value) == "neo4j_store.py:_stage_tx"
    assert not any("RETURN sid AS support_id" in cypher for cypher, _ in driver.calls)


def test_missing_support_row_fails_closed_with_count_only_diagnostic_detail() -> None:
    driver = _CollisionDriver(support={"version_key": None})

    with pytest.raises(PiStoreError, match="pi graph provenance unavailable") as excinfo:
        PiNeo4jStore._validated_supports(
            _Tx(driver), _validation_payload(_SESSION), (_SUPPORT,),
        )

    assert type(excinfo.value) is PiStoreError
    assert extract_safe_top_frame(excinfo.value) == "neo4j_store.py:_require_scope"
    assert excinfo.value.detail_kind == "support_node_missing"
    assert excinfo.value.expected_count == 1
    assert excinfo.value.actual_count == 0


@pytest.mark.parametrize(
    ("collision_kwargs", "message", "detail_kind", "expected_count", "actual_count"),
    [
        (
            {"operation": {"generation": _GENERATION + 1}},
            "pi support operation generation mismatch",
            "operation_generation_mismatch",
            1,
            0,
        ),
        (
            {"targets": ()},
            "pi support target identity unavailable",
            "support_target_count_mismatch",
            1,
            0,
        ),
        (
            {"support": {"operation_id": "sha256:" + "f" * 64}},
            "pi support operation mismatch",
            "support_operation_mismatch",
            3,
            2,
        ),
    ],
)
def test_corrupted_cross_session_owner_support_still_fails_closed(
    collision_kwargs: dict,
    message: str,
    detail_kind: str,
    expected_count: int,
    actual_count: int,
) -> None:
    driver = _CollisionDriver(**collision_kwargs)
    lease, window = _cross_session_lease_window()

    with pytest.raises(PiStoreError, match=message) as excinfo:
        PiNeo4jStore(driver=driver).stage_operation(
            lease, window, _cross_session_result(operation_kind="window"),
            pg=_StagePg(), ticket=_ticket(session_id_hash=_OTHER_SESSION),
        )

    assert type(excinfo.value) is PiStoreError
    assert extract_safe_top_frame(excinfo.value) == "neo4j_store.py:_validated_supports"
    assert excinfo.value.detail_kind == detail_kind
    assert excinfo.value.expected_count == expected_count
    assert excinfo.value.actual_count == actual_count


def test_scoped_validated_supports_still_rejects_cross_session_support() -> None:
    driver = _CollisionDriver()
    store = PiNeo4jStore(driver=driver)

    with pytest.raises(PiStoreError, match="pi support operation mismatch") as excinfo:
        with store._session() as session:
            session.execute_read(
                lambda tx: PiNeo4jStore._validated_supports(
                    tx, _validation_payload(_OTHER_SESSION), (_SUPPORT,),
                )
            )

    assert extract_safe_top_frame(excinfo.value) == "neo4j_store.py:_validated_supports"
    assert excinfo.value.detail_kind == "support_session_mismatch"
    assert excinfo.value.expected_count == 1
    assert excinfo.value.actual_count == 0


@pytest.mark.parametrize("verified", [set(), {_SUPPORT, _OLD_OPERATION}])
def test_pg_receipt_set_mismatch_reports_counts_without_hashes_or_values(verified: set[str]) -> None:
    class _MismatchedReceiptPg:
        def verify_fenced_pi_supports(self, *args, **kwargs):
            return verified

    driver = _CollisionDriver()
    store = PiNeo4jStore(driver=driver)

    with pytest.raises(PiStoreError, match="pi committed support receipt mismatch") as excinfo:
        with store._session() as session:
            session.execute_read(
                lambda tx: PiNeo4jStore._validated_supports(
                    tx, _validation_payload(_SESSION), (_SUPPORT,), pg=_MismatchedReceiptPg(),
                )
            )

    assert excinfo.value.detail_kind == "pg_receipt_support_set_mismatch"
    assert excinfo.value.expected_count == 0
    assert excinfo.value.actual_count == 1
    rendered = (
        repr(excinfo.value)
        + repr(excinfo.value.__dict__)
        + repr(build_safe_gap_diagnostic(excinfo.value, stage="graph_promote"))
    )
    assert _SUPPORT not in rendered
    assert _SESSION not in rendered
    assert _OLD_OPERATION not in rendered


def test_stale_epoch_promotion_writes_nothing() -> None:
    driver = _FakeDriver(op_epoch=_LEASE_EPOCH + 1)
    store = PiNeo4jStore(driver=driver)
    with pytest.raises(PiStaleEpochError):
        _promote(store)
    assert not any("f.currentness=$currentness" in cypher for cypher, _ in driver.calls)
    assert not any("SET o.status='PROMOTED'" in cypher for cypher, _ in driver.calls)


def test_promoted_operation_without_version_is_not_accepted_on_retry() -> None:
    class MissingVersionDriver(_FakeDriver):
        def response(self, cypher: str) -> list[dict]:
            if "RETURN o.status AS status" in cypher:
                return [{"status": "PROMOTED", "lease_epoch": _LEASE_EPOCH}]
            return super().response(cypher)

    driver = MissingVersionDriver()
    with pytest.raises(PiOperationStateError, match="version key"):
        _promote(PiNeo4jStore(driver=driver))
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
    _promote(store)

    updates = [params for cypher, params in driver.calls if "f.currentness=$currentness" in cypher]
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
    _promote(store)

    updates = [params for cypher, params in driver.calls if "f.currentness=$currentness" in cypher]
    assert updates[0]["currentness"] == "conflict"
    assert updates[0]["conflict"] is True
    assert any("SET c.conflict=true" in cypher for cypher, _ in driver.calls)
    assert not any("SET c.currentness='history'" in cypher for cypher, _ in driver.calls)


def test_query_only_reads_promoted_facts_with_final_evidence_shape() -> None:
    candidate = {
        "fact": _fact().__dict__ | {"project": _PROJECT, "version_key": _VERSION_KEY, "operation_id": _OP_ID, "currentness": "current"},
        "window_id": _WINDOW,
        "lease_epoch": _LEASE_EPOCH,
        "supports": [{"support_id": _SUPPORT, "source_ordinal": 3,
                      "redacted_utf8_start": 10, "redacted_utf8_end": 22,
                      "quote_sha256": _QUOTE_SHA, "observed_at": _AT_09,
                      "timestamp_quality": "exact_turn_ts"}],
    }
    driver = _FakeDriver(candidates=(candidate,))
    store = PiNeo4jStore(driver=driver, read_allowlist=(_PROJECT,))
    found = store.query_fact_candidates(
        _PROJECT, "decision", version_key=_VERSION_KEY, generation=_GENERATION,
    )

    assert driver.reads == 1 and driver.writes == 0
    assert any("status:'PROMOTED'" in cypher for cypher, _ in driver.calls)
    assert len(found) == 1
    assert found[0].evidence_refs[0].support_id == _SUPPORT
    assert set(found[0].evidence_refs[0].__dict__) == {
        "support_id", "source_ordinal", "redacted_utf8_start", "redacted_utf8_end",
        "quote_sha256", "observed_at", "timestamp_quality", "window_id", "operation_id",
    }


def test_query_and_adapter_can_scope_to_version_key() -> None:
    driver = _FakeDriver()
    store = PiNeo4jStore(driver=driver, read_allowlist=(_PROJECT,))
    store.query_fact_candidates(
        _PROJECT, "decision", version_key=_VERSION_KEY, generation=_GENERATION,
    )
    query_calls = [
        params for cypher, params in driver.calls
        if "RETURN f AS fact, o AS operation" in cypher
    ]
    assert query_calls and query_calls[0]["version_key"] == _VERSION_KEY

    with pytest.raises(PiStoreError):
        store.query_fact_candidates(_PROJECT, "decision")

    adapter = PiNeo4jGraphMemoryAdapter(
        store, _VerifyPg(set()), default_project=_PROJECT, version_key=_VERSION_KEY,
        read_allowlist=(_PROJECT,),
    )
    direct_call_count = len(driver.calls)
    adapter.search_context(brain_id=_PROJECT, query="decision")
    assert any(
        params.get("version_key") == _VERSION_KEY
        for cypher, params in driver.calls[direct_call_count:]
        if "RETURN f AS fact, o AS operation" in cypher
    )


class _VerifyPg(_ActionTicketPg):
    def __init__(self, verified: set[str]) -> None:
        self.verified = verified
        self.calls: list[tuple[str, list[tuple[str, str, str]]]] = []
        self.scopes = []

    def read_pi_version_snapshot(self, project):
        return SimpleNamespace(
            project=project, active_version_key=_VERSION_KEY,
            write_version_key=_VERSION_KEY, generation=_GENERATION,
            registry_epoch=1,
        )

    def verify_fenced_pi_graph_promotion(self, payload, graph_payload_hash):
        return True

    def verify_fenced_pi_supports(
        self, project: str, supports, *, version_key, generation, session_id_hash=None, **kwargs,
    ):
        self.scopes.append((version_key, generation, session_id_hash))
        self.calls.append((project, list(supports)))
        return self.verified.intersection(support_id for _, _, support_id in supports)


def _promote(store: PiNeo4jStore) -> None:
    store.promote_operation(_PROJECT, _WINDOW, _OP_ID, _LEASE_EPOCH,
                            version_key=_VERSION_KEY, generation=_GENERATION,
                            pg=_VerifyPg({_SUPPORT}), ticket=_ticket("promote"))


def _candidate(fact_id: str, support_id: str) -> dict:
    return {
        "fact": _fact(fact_id=fact_id).__dict__ | {
            "project": _PROJECT,
            "operation_id": _OP_ID,
            "version_key": _VERSION_KEY,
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
    adapter = PiNeo4jGraphMemoryAdapter(
        PiNeo4jStore(driver=driver, read_allowlist=(_PROJECT,)),
        pg,
        default_project=_PROJECT,
        version_key=_VERSION_KEY,
        read_allowlist=(_PROJECT,),
    )

    result = adapter.search_context(brain_id=_PROJECT, query="decision")

    assert len(pg.calls) == 1
    assert len(pg.calls[0][1]) == 2
    assert pg.calls[0][0] == _PROJECT
    assert pg.scopes == [(_VERSION_KEY, _GENERATION, None)]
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
    class FailingPg(_VerifyPg):
        def verify_fenced_pi_supports(self, project, supports, **kwargs):
            raise RuntimeError("backend token leak")

    driver = _FakeDriver(candidates=(_candidate("pi_fact:good", _SUPPORT),))
    adapter = PiNeo4jGraphMemoryAdapter(
        PiNeo4jStore(driver=driver, read_allowlist=(_PROJECT,)),
        FailingPg(set()),
        default_project=_PROJECT,
        version_key=_VERSION_KEY,
        read_allowlist=(_PROJECT,),
    )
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
    adapter = PiNeo4jGraphMemoryAdapter(
        PiNeo4jStore(driver=driver, read_allowlist=(_PROJECT,)),
        pg,
        version_key=_VERSION_KEY,
        read_allowlist=(_PROJECT,),
    )

    result = adapter.search_context(
        brain_id=f"/project/{_PROJECT}", query="decision"
    )

    assert result.status == "available"
    assert pg.calls[0][0] == _PROJECT
    assert any(params.get("project") == _PROJECT for _, params in driver.calls)
    assert [episode.payload["fact_id"] for episode in result.episodes] == ["pi_fact:good"]


class _DisputePg(_VerifyPg):
    def __init__(self, events: list[str], *, fail: bool = False) -> None:
        super().__init__({_SUPPORT, "sha256:" + "3" * 64})
        self.events = events
        self.fail = fail

    def dispute_fenced_supports(self, project, fact_id, support_ids, reason_code, **kwargs):
        self.events.append("dispute")
        if self.fail:
            raise RuntimeError("PG unavailable")
        return "dispute:1"

    def begin_fenced_pi_dispute_action(self, project, correction_id, *, version_key, generation, action_id):
        return action_id

    def finish_fenced_pi_dispute_action(self, project, correction_id, *, version_key, generation, action_id):
        pass

    def pending_pi_dispute_actions(self, project, version_key, generation):
        return ()


class _EventStore(PiNeo4jStore):
    def __init__(self, driver: _FakeDriver, events: list[str]) -> None:
        super().__init__(driver=driver)
        self.events = events

    def deactivate_supports(self, project, support_ids, correction_id, **kwargs):
        self.events.append("deactivate")
        super().deactivate_supports(project, support_ids, correction_id, **kwargs)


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
    driver = _FakeDriver(candidates=(_candidate("pi_fact:bad", _SUPPORT),
                                     _candidate("pi_fact:bad", "sha256:" + "3" * 64)))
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


class _ResumePg(_VerifyPg):
    def __init__(self) -> None:
        super().__init__(set())
        self.marked: list[tuple[str, str, str]] = []
        self.begun: list[tuple[str, str]] = []
        self.finished: list[tuple[str, str]] = []

    def load_fenced_unpromoted_pi_operations(self, lease):
        return (SimpleNamespace(
            lease=_lease(),
            window=_window(),
            result=_result(),
            lease_epoch=_LEASE_EPOCH,
            superseded_window_ids=(),
        ),)

    def begin_fenced_pi_graph_action(self, lease, window_id, operation_id, *, phase, action_id, **kwargs):
        scope = lease if isinstance(lease, dict) else vars(lease)
        self.begun.append((phase, action_id))
        return _ticket(
            phase,
            action_id=action_id,
            generation=int(scope.get("generation", _GENERATION)),
            lease_epoch=int(scope.get("lease_epoch", _LEASE_EPOCH)),
        )

    def finish_fenced_pi_graph_action(self, project, version, generation, window_id, operation_id, **kwargs):
        self.marked.append((project, window_id, operation_id))
        self.finished.append((str(kwargs.get("phase") or ""), str(kwargs.get("action_id") or "")))


def test_resume_replays_committed_receipt_without_model_or_restage() -> None:
    driver = _FakeDriver(identity={"project": _PROJECT, "window_id": _WINDOW,
        "operation_id": _OP_ID, "version_key": _VERSION_KEY, "generation": _GENERATION,
        "lease_epoch": _LEASE_EPOCH, "status": "STAGED"})
    pg = _ResumePg()
    store = PiNeo4jStore(driver=driver)
    lease = {"project": _PROJECT, "session_id_hash": _SESSION, "version_key": _VERSION_KEY,
             "generation": _GENERATION, "lease_epoch": _LEASE_EPOCH}
    driver.identity["payload_hash"] = store.receipt_payload_hash(lease, _window(), _result())
    assert store.resume_unpromoted(pg=pg, project=_PROJECT, session_id_hash=_SESSION,
                                   version_key=_VERSION_KEY, generation=_GENERATION, lease=lease) == 1
    assert driver.writes == 1
    assert pg.marked == [(_PROJECT, _WINDOW, _OP_ID)]
    assert pg.begun == pg.finished
    assert pg.begun and all(phase == "promote" for phase, _ in pg.begun)
    witness_keys = [params.get("key") for cypher, params in driver.calls if "pi-action:" in str(params.get("key") or "")]
    assert witness_keys and set(witness_keys) == {"pi-action:" + pg.begun[0][1]}
    assert not any("MERGE (o:PiOperation " in cypher for cypher, _ in driver.calls)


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
        PiNeo4jStore(driver=driver, read_allowlist=(_PROJECT,)),
        pg,
        default_project=_PROJECT,
        version_key=_VERSION_KEY,
        read_allowlist=(_PROJECT,),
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
    store.stage_operation(_lease(), _window(), _result(_fact(evidence=(evidence,))), pg=_StagePg(), ticket=_ticket())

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
    _promote(store)

    updates = [params for cypher, params in driver.calls if "f.currentness=$currentness" in cypher]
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
    _promote(store)

    updates = [params for cypher, params in driver.calls if "f.currentness=$currentness" in cypher]
    assert updates[0]["currentness"] == "conflict"
    assert updates[0]["conflict"] is True
    assert any("SET c.conflict=true" in cypher for cypher, _ in driver.calls)
    assert not any("SET c.currentness='history'" in cypher for cypher, _ in driver.calls)


def test_promoted_operation_with_stale_epoch_raises() -> None:
    driver = _FakeDriver(op_status="PROMOTED", op_epoch=_LEASE_EPOCH + 1)
    store = PiNeo4jStore(driver=driver)
    with pytest.raises(PiStaleEpochError):
        _promote(store)
    assert not any("SET o.status='PROMOTED'" in cypher for cypher, _ in driver.calls)


def test_correction_does_not_change_fact_currentness() -> None:
    events: list[str] = []
    driver = _FakeDriver(candidates=(_candidate("pi_fact:bad", _SUPPORT),))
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
    assert not any("f.currentness=$currentness" in cypher for cypher, _ in driver.calls)
    assert driver.writes == 1


def test_legacy_pg_support_id_is_canonicalized_for_graph_candidate() -> None:
    pg = _VerifyPg({_SUPPORT})
    driver = _FakeDriver(candidates=(
        _candidate("pi_fact:good", "pi-support:" + "1" * 64),
    ))
    adapter = PiNeo4jGraphMemoryAdapter(
        PiNeo4jStore(driver=driver, read_allowlist=(_PROJECT,)),
        pg,
        default_project=_PROJECT,
        version_key=_VERSION_KEY,
        read_allowlist=(_PROJECT,),
    )

    result = adapter.search_context(brain_id=_PROJECT, query="decision")

    assert result.status == "available"
    assert len(result.episodes) == 1
    assert result.episodes[0].payload["supports"][0]["support_id"] == _SUPPORT
    assert pg.calls[0][1] == [(_WINDOW, _OP_ID, _SUPPORT)]


def test_adapter_discards_response_when_only_registry_epoch_changes() -> None:
    class EpochSwitchingPg(_VerifyPg):
        def __init__(self, verified):
            super().__init__(verified)
            self.registry_epoch = 1

        def read_pi_version_snapshot(self, project):
            snapshot = SimpleNamespace(
                project=project, active_version_key=_VERSION_KEY,
                write_version_key=_VERSION_KEY, generation=_GENERATION,
                registry_epoch=self.registry_epoch,
            )
            self.registry_epoch = 2
            return snapshot

    driver = _FakeDriver(candidates=(_candidate("pi_fact:good", _SUPPORT),))
    pg = EpochSwitchingPg({_SUPPORT})
    adapter = PiNeo4jGraphMemoryAdapter(
        PiNeo4jStore(driver=driver, read_allowlist=(_PROJECT,)),
        pg,
        default_project=_PROJECT,
        version_key=_VERSION_KEY,
        read_allowlist=(_PROJECT,),
    )

    result = adapter.search_context(brain_id=_PROJECT, query="decision")

    assert result.status == "error"
    assert result.details == ("pi_unavailable",)


def test_adapter_projection_health_is_explicit_and_free_of_invented_values() -> None:
    adapter = PiNeo4jGraphMemoryAdapter(
        PiNeo4jStore(driver=_FakeDriver()), _VerifyPg(set()),
        default_project=_PROJECT, version_key=_VERSION_KEY,
    )

    health = adapter.projection_health(_PROJECT)

    # Pi read는 legacy memory-card outbox와 무관하고, stage/promotion 지연을
    # 읽는 first-party probe는 아직 없다. 값을 꾸며내지 않고 빈 매핑이 정직한 계약이다.
    assert health == {}


def _exception_chain_text(exc: BaseException) -> str:
    parts: list[str] = []
    cur: BaseException | None = exc
    while cur is not None:
        parts.append(str(cur))
        cur = cur.__cause__
    return " | ".join(parts)


class _StrictGatePg(_VerifyPg):
    def __init__(self, verified: set[str], *, epoch_after: int | None = None) -> None:
        super().__init__(verified)
        self.snapshot_calls = 0
        self.epoch_after = epoch_after

    def read_pi_version_snapshot(self, project):
        self.snapshot_calls += 1
        epoch = self.epoch_after if (self.epoch_after is not None and self.snapshot_calls > 1) else 1
        return SimpleNamespace(
            project=project,
            active_version_key=_VERSION_KEY,
            write_version_key=_VERSION_KEY,
            generation=_GENERATION,
            registry_epoch=epoch,
        )


class _RecordingGateStore:
    def __init__(self, project: str) -> None:
        self.project = project
        self.fact_calls = 0
        self.event_calls = 0
        self.event_as_of_values: list[object] = []
        from agent_knowledge.llm_brain_core.pi_compact.neo4j_store import (
            PiFactCandidate,
            StoredSupportRef,
        )

        self.fact_obj = PiFactCandidate(
            fact_id="pi_fact:allowed",
            window_id=_WINDOW,
            operation_id=_OP_ID,
            project=project,
            session_id_hash=_SESSION,
            provider="codex",
            source_hash="sha256:" + "8" * 64,
            fact_text="allowed project fact",
            subject_key="subj",
            slot_key="slot",
            predicate="is",
            object_value="ok",
            object_entity_key="",
            asserted_at=_AT_09,
            timestamp_quality="exact_turn_ts",
            currentness="current",
            conflict=False,
            evidence_refs=(
                StoredSupportRef(
                    support_id=_SUPPORT,
                    source_ordinal=3,
                    redacted_utf8_start=10,
                    redacted_utf8_end=22,
                    quote_sha256=_QUOTE_SHA,
                    observed_at=_AT_09,
                    timestamp_quality="exact_turn_ts",
                ),
            ),
            version_key=_VERSION_KEY,
            generation=_GENERATION,
        )

    def query_fact_candidates(self, project, query, **kwargs):
        self.fact_calls += 1
        return [self.fact_obj] if project == self.project else []

    def query_event_candidates(self, project, query, **kwargs):
        self.event_calls += 1
        self.event_as_of_values.append(kwargs.get("as_of"))
        return ()


def test_adapter_passes_as_of_to_event_query() -> None:
    proj_a = "secret-allowed-proj-999"
    pg = _StrictGatePg({_SUPPORT})
    store = _RecordingGateStore(proj_a)
    adapter = PiNeo4jGraphMemoryAdapter(
        store, pg, read_allowlist=(proj_a,),
    )

    result = adapter.search_context(
        brain_id=proj_a, query="allowed", as_of="2026-01-01T00:00:00Z"
    )

    assert result.status == "available"
    assert store.event_as_of_values == ["2026-01-01T00:00:00Z"]


def test_adapter_default_empty_allowlist_denies_all_with_zero_store_or_pg_calls() -> None:
    allowed_sentinel = "secret-allowed-proj-999"
    pg = _StrictGatePg({_SUPPORT})
    store = _RecordingGateStore(allowed_sentinel)
    adapter = PiNeo4jGraphMemoryAdapter(store, pg, default_project=allowed_sentinel)

    result = adapter.search_context(brain_id=allowed_sentinel, query="allowed")
    assert result.status == "error"
    assert result.episodes == ()
    assert result.details == ("pi_unavailable",)

    with pytest.raises(PiVerificationError) as excinfo:
        adapter.get_episodes_by_ids(["pi_fact:allowed"], brain_id=allowed_sentinel)
    assert allowed_sentinel not in _exception_chain_text(excinfo.value)
    assert store.fact_calls == 0
    assert store.event_calls == 0
    assert pg.snapshot_calls == 0
    assert pg.calls == []


def test_adapter_allows_project_a_and_denies_project_b_and_bypass_variants() -> None:
    proj_a = "secret-allowed-proj-999"
    proj_b = "secret-denied-proj-888"
    pg = _StrictGatePg({_SUPPORT})
    store = _RecordingGateStore(proj_a)
    adapter = PiNeo4jGraphMemoryAdapter(
        store, pg, default_project=proj_b, read_allowlist=(proj_a,),
    )

    # Project A succeeds (bare and /project/ prefixed)
    res_a = adapter.search_context(brain_id=f"/project/{proj_a}", query="allowed")
    assert res_a.status == "available"
    assert [ep.payload["fact_id"] for ep in res_a.episodes] == ["pi_fact:allowed"]
    exact_a = adapter.get_episodes_by_ids(["pi_fact:allowed"], brain_id=proj_a)
    assert [ep.payload["fact_id"] for ep in exact_a] == ["pi_fact:allowed"]

    before_store_calls = (store.fact_calls, store.event_calls)
    before_pg_snapshots = pg.snapshot_calls

    for denied_brain_id in (
        proj_b,
        f"/project/{proj_b}",
        f"project:{proj_a}",
        proj_a.upper(),
        f"/project/{proj_a}/sub",
        "",  # falls back to default_project=proj_b
    ):
        res_denied = adapter.search_context(brain_id=denied_brain_id, query="allowed")
        assert res_denied.status == "error"
        assert res_denied.episodes == ()
        assert res_denied.details == ("pi_unavailable",)

        with pytest.raises(PiVerificationError) as excinfo:
            adapter.get_episodes_by_ids([], brain_id=denied_brain_id)
        chain = _exception_chain_text(excinfo.value)
        assert proj_a not in chain
        assert proj_b not in chain

    assert (store.fact_calls, store.event_calls) == before_store_calls
    assert pg.snapshot_calls == before_pg_snapshots


def test_adapter_denies_allowlisted_project_on_registry_epoch_or_version_mismatch() -> None:
    proj_a = "secret-allowed-proj-999"
    store = _RecordingGateStore(proj_a)

    epoch_pg = _StrictGatePg({_SUPPORT}, epoch_after=2)
    epoch_adapter = PiNeo4jGraphMemoryAdapter(store, epoch_pg, read_allowlist=(proj_a,))
    assert epoch_adapter.search_context(brain_id=proj_a, query="allowed").status == "error"
    epoch_pg_exact = _StrictGatePg({_SUPPORT}, epoch_after=2)
    with pytest.raises(PiVerificationError):
        PiNeo4jGraphMemoryAdapter(store, epoch_pg_exact, read_allowlist=(proj_a,)).get_episodes_by_ids(
            ["pi_fact:allowed"], brain_id=proj_a,
        )

    mismatch_adapter = PiNeo4jGraphMemoryAdapter(
        store, _StrictGatePg({_SUPPORT}),
        version_key="sha256:" + "f" * 64,
        read_allowlist=(proj_a,),
    )
    assert mismatch_adapter.search_context(brain_id=proj_a, query="allowed").status == "error"
    with pytest.raises(PiVerificationError):
        mismatch_adapter.get_episodes_by_ids(["pi_fact:allowed"], brain_id=proj_a)


def test_store_read_gate_blocks_direct_callers_with_zero_driver_sessions_and_no_leak() -> None:
    proj_a = "secret-allowed-proj-999"
    proj_b = "secret-denied-proj-888"

    class _ZeroSessionDriver:
        def session(self, **kwargs):
            raise AssertionError("driver.session must not be opened when store read gate denies")

    empty_store = PiNeo4jStore(driver=_ZeroSessionDriver())
    scoped_store = PiNeo4jStore(driver=_ZeroSessionDriver(), read_allowlist=(proj_a,))

    for store, project in ((empty_store, proj_a), (scoped_store, proj_b)):
        with pytest.raises(PiStoreError) as fact_exc:
            store.query_fact_candidates(
                project, "decision", version_key=_VERSION_KEY, generation=_GENERATION,
            )
        assert str(fact_exc.value) == "pi project not enabled"
        assert proj_a not in str(fact_exc.value)
        assert proj_b not in str(fact_exc.value)

        with pytest.raises(PiStoreError) as event_exc:
            store.query_event_candidates(
                project, "decision", version_key=_VERSION_KEY, generation=_GENERATION,
            )
        assert str(event_exc.value) == "pi project not enabled"
        assert proj_a not in str(event_exc.value)
        assert proj_b not in str(event_exc.value)

    with pytest.raises(TypeError):
        PiNeo4jStore(driver=_ZeroSessionDriver(), read_allowlist=proj_a)  # type: ignore[arg-type]
    with pytest.raises(ValueError) as wildcard_store_exc:
        PiNeo4jStore(driver=_ZeroSessionDriver(), read_allowlist=(f"{proj_a}*",))
    assert proj_a not in str(wildcard_store_exc.value)

    with pytest.raises(TypeError):
        PiNeo4jGraphMemoryAdapter(_ZeroSessionDriver(), _StrictGatePg(set()), read_allowlist=proj_a)  # type: ignore[arg-type]
    with pytest.raises(ValueError) as wildcard_adapter_exc:
        PiNeo4jGraphMemoryAdapter(_ZeroSessionDriver(), _StrictGatePg(set()), read_allowlist=(f"{proj_a}*",))
    assert proj_a not in str(wildcard_adapter_exc.value)


def _shared_fact_snapshot(session_id_hash: str, *, revision: str):
    from agent_knowledge.llm_brain_core.pi_compact import pilot_runner

    base = pilot_runner._snapshot((pilot_runner._record(0),), revision=revision)
    base["attestation"]["session_id_hash"] = session_id_hash
    return base


class _SharedFactScriptedClient:
    def __init__(
        self,
        *,
        llm_fact_id: str = "pi_fact:shared001",
        fact_text: str = "synthetic shared pi fact",
    ) -> None:
        self.llm_fact_id = llm_fact_id
        self.fact_text = fact_text

    def prompt(self, message: str) -> str:
        import json

        _head, _sep, payload_text = message.partition("\n")
        payload = json.loads(payload_text)
        ordinal = int(payload["target_records"][0]["source_ordinal"])
        evidence = [{"source_ordinal": ordinal, "exact_quote": f"PI_EVIDENCE_{ordinal}"}]
        return json.dumps(
            {
                "entities": [],
                "facts": [
                    {
                        "fact_id": self.llm_fact_id,
                        "slot_key": "shared_slot",
                        "subject_key": "pi_subject:shared",
                        "predicate": "records",
                        "object_value": "shared_value",
                        "object_entity_key": None,
                        "fact_text": self.fact_text,
                        "slot_cardinality": "one",
                        "state_change": "assert",
                        "prior_value_hint": None,
                        "evidence": evidence,
                    }
                ],
            },
            separators=(",", ":"),
        )


def _seed_legacy_conflicting_fact(
    driver, project: str, *, owner_op: str, conflict_fact_id: str,
) -> None:
    owner_fact = next(iter(driver.facts.values()))
    owner_support = next(
        s for s in driver.supports.values() if s.get("operation_id") == owner_op
    )
    legacy_support_id = "sha256:" + "f9" * 32
    driver.facts[(project, conflict_fact_id)] = {
        **owner_fact,
        "fact_id": conflict_fact_id,
        "fact_text": "legacy conflicting fact text",
    }
    driver.supports[legacy_support_id] = {
        **owner_support,
        "support_id": legacy_support_id,
        "fact_id": conflict_fact_id,
        "entity_key": "",
        "active": True,
        "disputed": False,
    }


def test_guarded_merge_promotion_still_rejects_unverified_new_support() -> None:
    from agent_knowledge.llm_brain_core.pi_compact import pilot_runner
    from agent_knowledge.llm_brain_core.pi_compact.correction_cli import run_pi_window_pipeline
    from agent_knowledge.llm_brain_core.pi_compact.models import stable_operation_id
    from agent_knowledge.llm_brain_core.pi_compact.pilot_fakes import _FakeDriver, _FakePg

    pg = _FakePg()
    driver = _FakeDriver()
    store = PiNeo4jStore(driver=driver, read_allowlist=(pilot_runner._PROJECT,))
    session_a = "sha256:" + "11" * 32
    session_b = "sha256:" + "22" * 32

    first = run_pi_window_pipeline(
        pg=pg, store=store, client=_SharedFactScriptedClient(),
        snapshot=_shared_fact_snapshot(session_a, revision="rev-a"),
        project=pilot_runner._PROJECT, owner="worker-1",
    )
    assert first["status"] == "ok"

    snap_b = _shared_fact_snapshot(session_b, revision="rev-b")
    lease_b = pg.acquire_fenced_pi_lease(
        pilot_runner._PROJECT, session_b, "worker-1", 900,
        version_key=pg.version, generation=pg.generation,
    )
    from agent_knowledge.llm_brain_core.pi_compact import slicer
    from agent_knowledge.llm_brain_core.pi_compact.correction_cli import canonical_window, load_source_snapshot
    from agent_knowledge.llm_brain_core.pi_compact.extractor import extract_window

    attestation_b, records_b = load_source_snapshot(snap_b)
    sliced_b = slicer.slice_source_stream(
        records=records_b, attestation=attestation_b, project=pilot_runner._PROJECT,
        provider=attestation_b.provider, session_id_hash=session_b,
        source_locator_hash=attestation_b.source_locator_hash,
        redaction_version=attestation_b.redaction_version, committed_cursor=None,
        budget_bytes=1_048_576, context_known_entities=(),
    )
    win_b = canonical_window(
        sliced_b.windows[0], project=pilot_runner._PROJECT,
        session_id_hash=session_b, source_locator_hash=attestation_b.source_locator_hash,
    )
    op_b = stable_operation_id(
        win_b.window_id, pilot_runner.DEFAULT_EXTRACTOR_VERSION,
        pilot_runner.DEFAULT_PROMPT_VERSION, "window", None,
    )
    res_b = extract_window(
        win_b, client=_SharedFactScriptedClient(),
        extractor_version=pilot_runner.DEFAULT_EXTRACTOR_VERSION,
        prompt_version=pilot_runner.DEFAULT_PROMPT_VERSION,
        operation_kind="window", correction_id=None,
    )
    pg.save_fenced_pi_extraction(lease_b, win_b, res_b, win_b.end_cursor)
    pg.commit_fenced_pi_window(lease_b, win_b.window_id, op_b, win_b.end_cursor)
    stage_ticket = pg.begin_fenced_pi_graph_action(
        lease_b, win_b.window_id, op_b, phase="stage", action_id="sha256:" + "7" * 64,
    )
    store.stage_operation(lease_b, win_b, res_b, pg=pg, ticket=stage_ticket)
    pg.finish_fenced_pi_graph_action(
        pilot_runner._PROJECT, pg.version, pg.generation, win_b.window_id, op_b,
        phase="stage", action_id="sha256:" + "7" * 64,
    )

    for key in [k for k in pg.supports if k[1] == win_b.window_id and k[2] == op_b]:
        pg.supports[key]["disputed"] = True

    promote_ticket = pg.begin_fenced_pi_graph_action(
        lease_b, win_b.window_id, op_b, phase="promote", action_id="sha256:" + "8" * 64,
    )
    with pytest.raises(PiStoreError, match="pi committed support receipt mismatch") as excinfo:
        store.promote_operation(
            pilot_runner._PROJECT, win_b.window_id, op_b, lease_b["lease_epoch"],
            version_key=pg.version, generation=pg.generation, pg=pg, ticket=promote_ticket,
        )

    assert excinfo.value.detail_kind == "pg_receipt_support_set_mismatch"
    assert driver.operations[(pilot_runner._PROJECT, op_b)] == "STAGED"


def test_pipeline_cross_session_guarded_merge_and_conflict_revocation() -> None:
    from agent_knowledge.llm_brain_core.pi_compact import pilot_runner
    from agent_knowledge.llm_brain_core.pi_compact.correction_cli import run_pi_window_pipeline
    from agent_knowledge.llm_brain_core.pi_compact.models import stable_fact_id
    from agent_knowledge.llm_brain_core.pi_compact.pilot_fakes import _FakeDriver, _FakePg

    pg = _FakePg()
    driver = _FakeDriver()
    store = PiNeo4jStore(driver=driver, read_allowlist=(pilot_runner._PROJECT,))
    session_a = "sha256:" + "11" * 32
    session_b = "sha256:" + "22" * 32
    session_c = "sha256:" + "33" * 32
    shared_fact_id = stable_fact_id(
        slot_key="shared_slot",
        subject_key="pi_subject:shared",
        predicate="records",
        object_value="shared_value",
        object_entity_key=None,
        fact_text="synthetic shared pi fact",
    )
    conflict_fact_id = stable_fact_id(
        slot_key="shared_slot",
        subject_key="pi_subject:shared",
        predicate="records",
        object_value="shared_value",
        object_entity_key=None,
        fact_text="conflicting pi fact text",
    )

    res_a = run_pi_window_pipeline(
        pg=pg, store=store, client=_SharedFactScriptedClient(llm_fact_id="fact-1"),
        snapshot=_shared_fact_snapshot(session_a, revision="rev-a"),
        project=pilot_runner._PROJECT, owner="worker-1",
    )
    assert res_a["status"] == "ok"
    assert res_a["counts"]["windows_promoted"] == 1
    owner_op = driver.facts[(pilot_runner._PROJECT, shared_fact_id)]["operation_id"]

    res_b = run_pi_window_pipeline(
        pg=pg, store=store, client=_SharedFactScriptedClient(llm_fact_id="fact-999"),
        snapshot=_shared_fact_snapshot(session_b, revision="rev-b"),
        project=pilot_runner._PROJECT, owner="worker-1",
    )
    assert res_b["status"] == "ok"
    assert res_b["counts"]["windows_promoted"] == 1
    assert res_b["counts"]["windows_blocked"] == 0
    assert pg.graph_actions == {}
    assert len(driver.facts) == 1
    assert driver.facts[(pilot_runner._PROJECT, shared_fact_id)]["operation_id"] == owner_op
    assert len(driver.supports) == 2

    candidates = store.query_fact_candidates(
        pilot_runner._PROJECT, "shared", version_key=pg.version, generation=pg.generation,
    )
    assert len(candidates) == 1
    assert candidates[0].fact_id == shared_fact_id
    assert candidates[0].operation_id == owner_op

    _seed_legacy_conflicting_fact(
        driver, pilot_runner._PROJECT, owner_op=owner_op, conflict_fact_id=conflict_fact_id,
    )
    res_c = run_pi_window_pipeline(
        pg=pg, store=store,
        client=_SharedFactScriptedClient(fact_text="conflicting pi fact text"),
        snapshot=_shared_fact_snapshot(session_c, revision="rev-c"),
        project=pilot_runner._PROJECT, owner="worker-1", cursor_policy="hold",
    )
    assert res_c["status"] == "ok"
    assert res_c["counts"]["windows_blocked"] == 1
    assert res_c["counts"]["windows_promoted"] == 0
    assert pg.graph_actions == {}
    assert any(w["outcome"] == "revoked" for w in driver.witnesses.values())
    assert driver.facts[(pilot_runner._PROJECT, conflict_fact_id)]["fact_text"] == "legacy conflicting fact text"
    unpromoted_c = [
        row for row in pg.operations.values()
        if row.get("session_id_hash") == session_c and not row["promoted"]
    ]
    assert len(unpromoted_c) == 1
    assert len(res_c["skipped_operations"]) == 1
    skip_entry = res_c["skipped_operations"][0]
    assert skip_entry["stage"] == "graph_stage"
    assert skip_entry["reason_code"] == "PiFactOwnershipConflictError"
    assert skip_entry["operation_ref"].startswith("ref:")
    assert skip_entry["window_ref"].startswith("ref:")
    assert "conflicting pi fact text" not in repr(res_c["skipped_operations"])
    assert session_c not in repr(res_c["skipped_operations"])

    res_c_retry = run_pi_window_pipeline(
        pg=pg, store=store,
        client=_SharedFactScriptedClient(fact_text="conflicting pi fact text"),
        snapshot=_shared_fact_snapshot(session_c, revision="rev-c"),
        project=pilot_runner._PROJECT, owner="worker-1", cursor_policy="hold",
    )
    assert res_c_retry["status"] == "ok"
    assert res_c_retry["counts"]["windows_blocked"] == 1
    assert res_c_retry["counts"]["windows_promoted"] == 0
    assert res_c_retry["counts"]["model_calls"] == 0
    assert pg.graph_actions == {}
    assert len(res_c_retry["skipped_operations"]) == 1
    assert res_c_retry["skipped_operations"][0]["stage"] == "resume_stage"
    assert res_c_retry["skipped_operations"][0]["reason_code"] == "PiFactOwnershipConflictError"
    unpromoted_c_after = [
        row for row in pg.operations.values()
        if row.get("session_id_hash") == session_c and not row["promoted"]
    ]
    assert len(unpromoted_c_after) == 1


def test_pipeline_ownership_conflict_skips_operation_and_continues_session() -> None:
    from agent_knowledge.llm_brain_core.pi_compact import pilot_runner
    from agent_knowledge.llm_brain_core.pi_compact.correction_cli import run_pi_window_pipeline
    from agent_knowledge.llm_brain_core.pi_compact.models import stable_fact_id
    from agent_knowledge.llm_brain_core.pi_compact.pilot_fakes import _FakeDriver, _FakePg

    class _MultiWindowConflictClient:
        def prompt(self, message: str) -> str:
            import json

            _head, _sep, payload_text = message.partition("\n")
            payload = json.loads(payload_text)
            ordinal = int(payload["target_records"][0]["source_ordinal"])
            evidence = [{"source_ordinal": ordinal, "exact_quote": f"PI_EVIDENCE_{ordinal}"}]
            if ordinal == 0:
                fact = {
                    "fact_id": "pi_fact:shared001",
                    "slot_key": "shared_slot",
                    "subject_key": "pi_subject:shared",
                    "predicate": "records",
                    "object_value": "shared_value",
                    "object_entity_key": None,
                    "fact_text": "conflicting pi fact text",
                    "slot_cardinality": "one",
                    "state_change": "assert",
                    "prior_value_hint": None,
                    "evidence": evidence,
                }
            else:
                fact = {
                    "fact_id": "pi_fact:clean002",
                    "slot_key": "clean_slot",
                    "subject_key": "pi_subject:clean",
                    "predicate": "records",
                    "object_value": "clean_value",
                    "object_entity_key": None,
                    "fact_text": "synthetic clean second window fact",
                    "slot_cardinality": "one",
                    "state_change": "assert",
                    "prior_value_hint": None,
                    "evidence": evidence,
                }
            return json.dumps({"entities": [], "facts": [fact]}, separators=(",", ":"))

    pg = _FakePg()
    driver = _FakeDriver()
    store = PiNeo4jStore(driver=driver, read_allowlist=(pilot_runner._PROJECT,))
    session_a = "sha256:" + "11" * 32
    session_c = "sha256:" + "33" * 32
    shared_fact_id = stable_fact_id(
        slot_key="shared_slot",
        subject_key="pi_subject:shared",
        predicate="records",
        object_value="shared_value",
        object_entity_key=None,
        fact_text="synthetic shared pi fact",
    )
    conflict_fact_id = stable_fact_id(
        slot_key="shared_slot",
        subject_key="pi_subject:shared",
        predicate="records",
        object_value="shared_value",
        object_entity_key=None,
        fact_text="conflicting pi fact text",
    )
    clean_fact_id = stable_fact_id(
        slot_key="clean_slot",
        subject_key="pi_subject:clean",
        predicate="records",
        object_value="clean_value",
        object_entity_key=None,
        fact_text="synthetic clean second window fact",
    )

    res_a = run_pi_window_pipeline(
        pg=pg, store=store, client=_SharedFactScriptedClient(),
        snapshot=_shared_fact_snapshot(session_a, revision="rev-a"),
        project=pilot_runner._PROJECT, owner="worker-1",
    )
    assert res_a["status"] == "ok"
    owner_op = driver.facts[(pilot_runner._PROJECT, shared_fact_id)]["operation_id"]
    _seed_legacy_conflicting_fact(
        driver, pilot_runner._PROJECT, owner_op=owner_op, conflict_fact_id=conflict_fact_id,
    )

    snap_c = pilot_runner._snapshot((pilot_runner._record(0), pilot_runner._record(1)), revision="rev-c-2w")
    snap_c["attestation"]["session_id_hash"] = session_c
    budget = len(pilot_runner._record(0).redacted_text.encode("utf-8"))

    res_c = run_pi_window_pipeline(
        pg=pg, store=store, client=_MultiWindowConflictClient(),
        snapshot=snap_c, project=pilot_runner._PROJECT, owner="worker-1",
        budget_bytes=budget,
    )
    assert res_c["status"] == "ok"
    assert res_c["counts"]["windows_sliced"] == 2
    assert res_c["counts"]["windows_blocked"] == 1
    assert res_c["counts"]["windows_promoted"] == 1
    assert res_c["counts"]["cursor_advances"] == 2
    assert len(res_c["skipped_operations"]) == 1
    assert res_c["skipped_operations"][0]["stage"] == "graph_stage"
    assert res_c["skipped_operations"][0]["reason_code"] == "PiFactOwnershipConflictError"
    assert pg.graph_actions == {}
    session_c_ops = [row for row in pg.operations.values() if row.get("session_id_hash") == session_c]
    assert sorted(bool(row["promoted"]) for row in session_c_ops) == [False, True]
    assert driver.facts[(pilot_runner._PROJECT, conflict_fact_id)]["fact_text"] == "legacy conflicting fact text"
    assert driver.facts[(pilot_runner._PROJECT, clean_fact_id)]["status"] == "PROMOTED"

    res_corr = run_pi_window_pipeline(
        pg=pg, store=store, client=_SharedFactScriptedClient(fact_text="conflicting pi fact text"),
        snapshot=_shared_fact_snapshot(session_c, revision="rev-corr"),
        project=pilot_runner._PROJECT, owner="worker-1",
        operation_kind="correction", correction_id="pi-correction:" + "4" * 64,
        cursor_policy="hold",
    )
    assert res_corr["status"] == "failed"
    assert res_corr["reason_code"] == "PiPipelineError"


def test_pipeline_different_operations_same_llm_fact_id_different_content_store_distinct_facts() -> None:
    from agent_knowledge.llm_brain_core.pi_compact import pilot_runner
    from agent_knowledge.llm_brain_core.pi_compact.correction_cli import run_pi_window_pipeline
    from agent_knowledge.llm_brain_core.pi_compact.models import stable_fact_id
    from agent_knowledge.llm_brain_core.pi_compact.pilot_fakes import _FakeDriver, _FakePg

    pg = _FakePg()
    driver = _FakeDriver()
    store = PiNeo4jStore(driver=driver, read_allowlist=(pilot_runner._PROJECT,))
    session_a = "sha256:" + "11" * 32
    session_b = "sha256:" + "22" * 32

    res_a = run_pi_window_pipeline(
        pg=pg, store=store,
        client=_SharedFactScriptedClient(llm_fact_id="fact-1", fact_text="first distinct fact text"),
        snapshot=_shared_fact_snapshot(session_a, revision="rev-a"),
        project=pilot_runner._PROJECT, owner="worker-1",
    )
    res_b = run_pi_window_pipeline(
        pg=pg, store=store,
        client=_SharedFactScriptedClient(llm_fact_id="fact-1", fact_text="second distinct fact text"),
        snapshot=_shared_fact_snapshot(session_b, revision="rev-b"),
        project=pilot_runner._PROJECT, owner="worker-1",
    )

    assert res_a["status"] == "ok" and res_b["status"] == "ok"
    assert res_a["counts"]["windows_blocked"] == 0 and res_b["counts"]["windows_blocked"] == 0
    assert res_a["skipped_operations"] == [] and res_b["skipped_operations"] == []
    assert pg.graph_actions == {}
    id_a = stable_fact_id(
        slot_key="shared_slot", subject_key="pi_subject:shared", predicate="records",
        object_value="shared_value", object_entity_key=None, fact_text="first distinct fact text",
    )
    id_b = stable_fact_id(
        slot_key="shared_slot", subject_key="pi_subject:shared", predicate="records",
        object_value="shared_value", object_entity_key=None, fact_text="second distinct fact text",
    )
    assert id_a != id_b
    assert set(driver.facts) == {(pilot_runner._PROJECT, id_a), (pilot_runner._PROJECT, id_b)}
    assert driver.facts[(pilot_runner._PROJECT, id_a)]["fact_text"] == "first distinct fact text"
    assert driver.facts[(pilot_runner._PROJECT, id_b)]["fact_text"] == "second distinct fact text"
