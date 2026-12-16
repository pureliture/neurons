"""In-memory PG and Neo4j fakes for the deterministic Pi pilot harness.

Synthetic state only: no live database, cluster, credential or transcript is
touched. Kept apart from the case definitions so the pilot runner stays a thin
description of the five scenarios.
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime, timezone
import hashlib
from types import SimpleNamespace
from typing import Any

from . import slicer
from .correction_cli import _support_triples, DEFAULT_EXTRACTOR_VERSION, DEFAULT_PROMPT_VERSION
from .models import PiGraphAction, SourceCursor, stable_pi_version_key


class _FakePg:
    """In-memory authority with the same fail-closed gates as the SQL lane."""

    def __init__(self) -> None:
        self.leases: dict[tuple[str, str], Any] = {}
        self.outputs: dict[tuple[str, str], Any] = {}
        self.windows: dict[tuple[str, str], Any] = {}
        self.operations: dict[tuple[str, str, str], dict[str, Any]] = {}
        self.supports: dict[tuple[str, str, str], dict[str, Any]] = {}
        self.commit_calls = 0
        self.verify_calls = 0
        self.version = stable_pi_version_key(DEFAULT_EXTRACTOR_VERSION, DEFAULT_PROMPT_VERSION)
        self.generation = 1
        self.graph_actions: dict[tuple[str, str, str], str] = {}

    @staticmethod
    def _stored_result(stored: Any) -> Any:
        """Read the durable output row exactly as committed, never a caller-held copy."""
        if isinstance(stored, tuple):
            return stored[0]
        return stored

    def read_pi_version_snapshot(self, project: str) -> Any:
        return SimpleNamespace(project=project, active_version_key=self.version,
                               write_version_key=self.version, generation=self.generation,
                               registry_epoch=1)

    def acquire_fenced_pi_lease(self, project, session_id_hash, owner, ttl_seconds, *, version_key, generation):
        if version_key != self.version or generation != self.generation:
            raise RuntimeError("version unavailable")
        lease = self.acquire_pi_session_lease(project, session_id_hash, owner, ttl_seconds)
        return None if lease is None else {**vars(lease), "version_key": version_key, "generation": generation}

    def renew_fenced_pi_lease(self, lease, ttl_seconds):
        if lease["version_key"] != self.version or lease["generation"] != self.generation:
            raise RuntimeError("version unavailable")

    def load_fenced_pi_extraction(self, lease, window, operation_id, new_cursor):
        value = self.outputs.get((str(operation_id), str(window.window_id)))
        return value if isinstance(value, tuple) else None

    def save_fenced_pi_extraction(self, lease, window, result, target_cursor):
        revision = str((window.get("observed_source_revision") if isinstance(window, dict) else getattr(window, "observed_source_revision", "")) or "")
        key = (str(result.operation_id), str(window.window_id))
        self.outputs[key] = (result, revision)
        self.windows[key] = window

    def commit_fenced_pi_window(self, lease, window_id, operation_id, new_cursor, superseded_window_ids=()):
        self.commit_pi_window_operation(SimpleNamespace(**lease), window_id, operation_id, new_cursor, superseded_window_ids)

    def load_fenced_unpromoted_pi_operations(self, lease):
        return self.load_unpromoted_pi_operations(lease["project"], lease["session_id_hash"])

    def load_fenced_committed_pi_receipt(self, lease, window_id, operation_id):
        row = self.operations.get((lease["project"], str(window_id), str(operation_id)))
        if row is None:
            return None
        output_key = (str(operation_id), str(window_id))
        return {
            "window_id": str(window_id),
            "operation_id": str(operation_id),
            "lease_epoch": row["epoch"],
            "window": self.windows.get(output_key) or SimpleNamespace(
                window_id=str(window_id), project=lease["project"],
                session_id_hash=lease["session_id_hash"],
            ),
            "result": self._stored_result(self.outputs.get(output_key)),
            "superseded_window_ids": tuple(row["superseded"]),
            "promoted": bool(row["promoted"]),
        }

    def begin_fenced_pi_graph_action(self, lease, window_id, operation_id, *, phase, action_id, **kwargs):
        key = (lease["project"], window_id, operation_id)
        if key not in self.operations:
            raise RuntimeError("receipt missing")
        if (window_id, operation_id, phase) in self.graph_actions:
            raise RuntimeError("PI graph action is already inflight")
        self.graph_actions[(window_id, operation_id, phase)] = action_id
        return PiGraphAction(
            project=lease["project"], version_key=lease["version_key"],
            generation=lease["generation"], session_id_hash=lease["session_id_hash"],
            window_id=window_id, operation_id=operation_id, phase=phase,
            action_id=action_id, owner=lease["owner"], lease_epoch=lease["lease_epoch"],
        )

    def verify_pi_action_ticket(self, ticket):
        return (self.graph_actions.get((ticket.window_id, ticket.operation_id, ticket.phase)) == ticket.action_id
                and (ticket.project, ticket.window_id, ticket.operation_id) in self.operations)

    def pending_pi_graph_action(self, project, version_key, generation, session_id_hash):
        return None

    def reconcile_expired_pi_graph_action(self, ticket, outcome):
        raise RuntimeError("pi pilot fake has no expired actions")

    def finish_fenced_pi_graph_action(self, project, version, generation, window_id, operation_id, *, phase, action_id):
        if self.graph_actions.get((window_id, operation_id, phase)) != action_id:
            raise RuntimeError("graph action unavailable")
        del self.graph_actions[(window_id, operation_id, phase)]
        if phase == "promote":
            self.mark_pi_operation_promoted(project, window_id, operation_id)

    def finish_revoked_pi_graph_action(self, ticket):
        key = (ticket.window_id, ticket.operation_id, ticket.phase)
        if self.graph_actions.get(key) != ticket.action_id:
            raise RuntimeError("graph action unavailable")
        del self.graph_actions[key]

    def dispute_fenced_supports(self, project, fact_id, support_ids, reason_code, **kwargs):
        return self.dispute_pi_supports(project, fact_id, support_ids, reason_code)

    def begin_fenced_pi_dispute_action(self, project, correction_id, *, version_key, generation, action_id):
        return action_id

    def finish_fenced_pi_dispute_action(self, project, correction_id, *, version_key, generation, action_id):
        pass

    def pending_pi_dispute_actions(self, project, version_key, generation):
        return ()

    def verify_fenced_pi_graph_stage(self, payload):
        return ((payload["window_id"], payload["operation_id"], "stage") in self.graph_actions
                and (payload["project"], payload["window_id"], payload["operation_id"]) in self.operations)

    def verify_fenced_pi_graph_promotion(self, payload, graph_payload_hash):
        return ((payload["window_id"], payload["operation_id"], "promote") in self.graph_actions
                and (payload["project"], payload["window_id"], payload["operation_id"]) in self.operations
                and bool(graph_payload_hash))

    def verify_fenced_fact_replacement(self, project, *, version_key, generation, session_id_hash,
                                       window_id, operation_id, old_operation_id, fact_id,
                                       correction_id, support_ids):
        if version_key != self.version or generation != self.generation:
            return False
        if (window_id, operation_id, "stage") not in self.graph_actions:
            return False
        rows = [row for (sid, _window, op), row in self.supports.items()
                if sid in support_ids and op == old_operation_id]
        return len(rows) == len(set(support_ids)) and all(
            row.get("disputed") and row.get("dispute_correction_id") == correction_id for row in rows
        )

    def verify_fenced_fact_supersession(self, project, *, version_key, generation, session_id_hash,
                                        window_id, operation_id, old_operation_id, fact_id,
                                        correction_id, support_ids):
        if version_key != self.version or generation != self.generation or not support_ids:
            return False
        if (window_id, operation_id, "stage") not in self.graph_actions:
            return False
        receipt = self.operations.get((project, window_id, operation_id))
        if receipt is None:
            return False
        covered = set(receipt.get("superseded") or ())
        old_windows = {window for (op_project, window, op), row in self.operations.items()
                       if op_project == project and op == old_operation_id and row.get("promoted")}
        rows = [row for (sid, _window, _op), row in self.supports.items() if sid in support_ids]
        return (len(old_windows) == 1 and old_windows <= covered
                and len(rows) == len(set(support_ids))
                and all(not row.get("disputed") and row.get("window_id") in covered for row in rows))

    def verify_fenced_pi_supports(self, project, supports, *, version_key, generation,
                                  session_id_hash=None, allow_disputed=False, correction_id=None,
                                  allow_unpromoted=False):
        if version_key != self.version or generation != self.generation:
            raise RuntimeError("version unavailable")
        self.verify_calls += 1
        return {sid for window_id, operation_id, sid in supports
                if (row := self.supports.get((sid, window_id, operation_id))) is not None
                and (row["disputed"] if allow_disputed else not row["disputed"])}

    @staticmethod
    def _key(lease: Any) -> tuple[str, str]:
        return (str(lease.project), str(lease.session_id_hash))

    def acquire_pi_session_lease(
        self, project: str, session_id_hash: str, owner: str, ttl_seconds: int
    ) -> Any | None:
        key = (project, session_id_hash)
        lease = self.leases.get(key)
        if lease is None:
            lease = SimpleNamespace(
                project=project,
                session_id_hash=session_id_hash,
                owner=owner,
                lease_epoch=1,
                lease_until=datetime.now(timezone.utc).isoformat(),
                committed_cursor=SourceCursor(0, 0, slicer.GENESIS_CURSOR_PREFIX_DIGEST),
                prefix_digest=slicer.GENESIS_CURSOR_PREFIX_DIGEST,
            )
            self.leases[key] = lease
            return lease
        return lease if lease.owner == owner else None

    def renew_pi_session_lease(self, lease: Any, ttl_seconds: int) -> Any:
        return lease

    def save_durable_pi_extraction(self, lease: Any, window: Any, result: Any) -> None:
        key = (str(result.operation_id), str(window.window_id))
        if key in self.outputs and getattr(self._stored_result(self.outputs[key]), "operation_id", None) != result.operation_id:
            raise RuntimeError("durable output identity changed")
        self.outputs[key] = result
        self.windows[key] = window

    def commit_pi_window_operation(
        self,
        lease: Any,
        window_id: str,
        operation_id: str,
        new_cursor: Any,
        superseded_window_ids: Sequence[str] = (),
    ) -> None:
        output_key = (str(operation_id), str(window_id))
        if output_key not in self.outputs:
            raise RuntimeError("durable output is missing")
        result = self._stored_result(self.outputs[output_key])
        if str(getattr(result, "operation_id", "") or "") != str(operation_id):
            raise RuntimeError("durable output identity changed")
        key = self._key(lease)
        current = self.leases[key].committed_cursor
        if (new_cursor.source_ordinal, new_cursor.redacted_utf8_offset) < (
            current.source_ordinal,
            current.redacted_utf8_offset,
        ):
            raise RuntimeError("cursor cannot move backwards")
        self.leases[key] = SimpleNamespace(
            **{**vars(self.leases[key]), "committed_cursor": new_cursor}
        )
        self.operations[(lease.project, window_id, operation_id)] = {
            "cursor": new_cursor,
            "epoch": lease.lease_epoch,
            "promoted": False,
            "superseded": tuple(superseded_window_ids),
            "session_id_hash": lease.session_id_hash,
        }
        fake_window = SimpleNamespace(window_id=window_id)
        for _, _, support in _support_triples(
            lease.project, fake_window, result
        ):
            self.supports[(support, window_id, operation_id)] = {
                "disputed": False,
                "window_id": window_id,
                "operation_id": operation_id,
            }
        from .neo4j_store import support_id_for
        for entity in getattr(result, "entities", ()):
            for evidence in entity.evidence:
                support = support_id_for(lease.project, window_id, operation_id, "", evidence, entity.canonical_key)
                self.supports[(support, window_id, operation_id)] = {
                    "disputed": False, "window_id": window_id, "operation_id": operation_id,
                }
        self.commit_calls += 1

    def load_unpromoted_pi_operations(
        self, project: str, session_id_hash: str
    ) -> tuple[Any, ...]:
        lease = self.leases.get((project, session_id_hash))
        entries = []
        for (op_project, window_id, operation_id), row in self.operations.items():
            if (
                op_project != project
                or row["promoted"]
                or row.get("session_id_hash") != session_id_hash
            ):
                continue
            output_key = (str(operation_id), str(window_id))
            result = self._stored_result(self.outputs.get(output_key))
            window = self.windows.get(output_key) or SimpleNamespace(
                window_id=window_id, project=project, session_id_hash=session_id_hash
            )
            entries.append(
                SimpleNamespace(
                    lease=lease,
                    lease_epoch=row["epoch"],
                    window=window,
                    result=result,
                    cursor=row["cursor"],
                    window_id=window_id,
                    operation_id=operation_id,
                    superseded_window_ids=row["superseded"],
                )
            )
        return tuple(entries)

    def mark_pi_operation_promoted(self, project: str, window_id: str, operation_id: str) -> None:
        key = (project, window_id, operation_id)
        if key not in self.operations:
            raise RuntimeError("operation is not committed")
        self.operations[key]["promoted"] = True

    def dispute_pi_supports(
        self, project: str, fact_id: str, support_ids: Sequence[str], reason_code: str
    ) -> str:
        keys = [key for key in self.supports if key[0] in support_ids]
        if len(keys) != len(set(support_ids)):
            raise RuntimeError("dispute did not cover every support")
        correction_id = "pi-correction:" + hashlib.sha256(
            "|".join([project, fact_id, *support_ids]).encode("utf-8")
        ).hexdigest()
        for key in keys:
            self.supports[key]["disputed"] = True
            self.supports[key]["dispute_correction_id"] = correction_id
        return correction_id

    def verify_committed_pi_supports(
        self, project: str, supports: Sequence[tuple[str, str, str]]
    ) -> set[str]:
        self.verify_calls += 1
        accepted: set[str] = set()
        for window_id, operation_id, support_id in supports:
            row = self.supports.get((support_id, window_id, operation_id))
            operation = self.operations.get((project, window_id, operation_id))
            if row is not None and operation is not None and not row["disputed"]:
                accepted.add(support_id)
        return accepted

    def summarize_pi_session_completeness(
        self,
        project: str,
        *,
        version_key: str,
        generation: int,
        session_id_hashes: Sequence[str] | None = None,
    ) -> dict[str, dict[str, int]]:
        if version_key != self.version or generation != self.generation:
            raise RuntimeError("version unavailable")
        scoped = set(session_id_hashes) if session_id_hashes is not None else None
        if scoped is not None and not scoped:
            return {}
        summary: dict[str, dict[str, int]] = {}
        op_sessions: dict[tuple[str, str], str] = {}
        for (op_project, window_id, operation_id), row in self.operations.items():
            if op_project != project:
                continue
            if row.get("state", "committed") != "committed":
                continue
            sid = str(row.get("session_id_hash") or "")
            if not sid:
                continue
            op_sessions[(window_id, operation_id)] = sid
            if scoped is not None and sid not in scoped:
                continue
            entry = summary.setdefault(
                sid,
                {
                    "committed_ops": 0,
                    "promoted_ops": 0,
                    "unpromoted_ops": 0,
                    "inflight_actions": 0,
                },
            )
            entry["committed_ops"] += 1
            if row.get("promoted"):
                entry["promoted_ops"] += 1
            else:
                entry["unpromoted_ops"] += 1
        for (window_id, operation_id, _phase), _action_id in self.graph_actions.items():
            sid = op_sessions.get((window_id, operation_id), "")
            if not sid or (scoped is not None and sid not in scoped):
                continue
            entry = summary.setdefault(
                sid,
                {
                    "committed_ops": 0,
                    "promoted_ops": 0,
                    "unpromoted_ops": 0,
                    "inflight_actions": 0,
                },
            )
            entry["inflight_actions"] += 1
        return summary


class _Result:
    def __init__(self, records: list[Any]) -> None:
        self._records = records

    def single(self) -> Any | None:
        return self._records[0] if self._records else None

    def __iter__(self):
        return iter(self._records)


class _Tx:
    def __init__(self, driver: "_FakeDriver") -> None:
        self._driver = driver

    def run(self, cypher: str, params: dict[str, Any] | None = None) -> _Result:
        return _Result(self._driver.response(cypher, dict(params or {})))


class _Session:
    def __init__(self, driver: "_FakeDriver") -> None:
        self._driver = driver

    def __enter__(self) -> "_Session":
        return self

    def __exit__(self, *_args: Any) -> bool:
        return False

    def execute_write(self, fn: Any, *args: Any) -> Any:
        self._driver.writes += 1
        return fn(_Tx(self._driver), *args)

    def execute_read(self, fn: Any, *args: Any) -> Any:
        self._driver.reads += 1
        return fn(_Tx(self._driver), *args)


class _FakeDriver:
    """Shaped exactly like a Neo4j driver session, backed by pilot state."""

    def __init__(self) -> None:
        self.operations: dict[tuple[str, str], str] = {}
        self.epochs: dict[tuple[str, str], int] = {}
        self.versions: dict[tuple[str, str], str] = {}
        self.operation_nodes: dict[tuple[str, str], dict[str, Any]] = {}
        self.facts: dict[tuple[str, str], dict[str, Any]] = {}
        self.entities: dict[tuple[str, str], dict[str, Any]] = {}
        self.supports: dict[str, dict[str, Any]] = {}
        self.sessions: dict[tuple[str, str], dict[str, Any]] = {}
        self.witnesses: dict[tuple[str, str], dict[str, Any]] = {}
        self.writes = 0
        self.reads = 0

    def session(self, **_kwargs: Any) -> _Session:
        return _Session(self)

    def response(self, cypher: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        project = str(params.get("project") or "")
        if "AS invalid" in cypher:
            return [{"invalid": 0}]
        if "SHOW CONSTRAINTS" in cypher:
            return [{"operation_count": 1, "support_count": 1, "fence_count": 1,
                     "fact_count": 1, "entity_count": 1}]
        if "SHOW INDEXES" in cypher:
            return [{key: 1 for key in ("operation_count", "operation_fence_count", "fact_count",
                                        "entity_count", "support_count", "support_fence_count")}]
        if "ON CREATE SET l.binding=$binding" in cypher:
            key = (project, str(params.get("key") or ""))
            witness = self.witnesses.get(key)
            if witness is None:
                witness = {"binding": str(params.get("binding") or ""), "outcome": "open"}
                self.witnesses[key] = witness
            return [{"binding": witness["binding"], "outcome": witness["outcome"]}]
        if "SET l.outcome=$outcome" in cypher:
            key = (project, str(params.get("key") or ""))
            witness = self.witnesses.get(key)
            if (witness is not None and witness["binding"] == str(params.get("binding") or "")
                    and witness["outcome"] == "open"):
                witness["outcome"] = str(params.get("outcome") or "")
                return [{"updated": 1}]
            return [{"updated": 0}]
        if "RETURN l.serial AS serial" in cypher:
            return [{"serial": 1}]
        if "RETURN s AS support" in cypher:
            row = dict(params["row"])
            support_id = str(row["support_id"])
            if support_id not in self.supports:
                self.supports[support_id] = {
                    **row, **{key: params[key] for key in (
                        "project", "version_key", "operation_id", "session_id_hash")},
                    "active": True, "disputed": False,
                }
            return [{"support": self.supports[support_id]}]
        if "RETURN f.operation_id AS owning_operation" in cypher:
            fact = self.facts.get((project, str(params.get("fact_id") or "")))
            if fact is None or fact.get("version_key") != params.get("version_key"):
                return []
            return [{"owning_operation": fact.get("operation_id"), "fact": dict(fact)}]
        if "RETURN o AS operation" in cypher:
            node = self.operation_nodes.get((project, str(params.get("operation_id") or "")))
            return [{"operation": node}] if node else []
        if "RETURN sid AS support_id" in cypher:
            rows = []
            for sid in params.get("support_ids", ()):
                support = self.supports.get(str(sid))
                if support is None:
                    rows.append({"support_id": sid, "support": None, "operation": None, "targets": []})
                    continue
                operation = self.operation_nodes.get((project, str(support.get("operation_id") or "")))
                if support.get("entity_key"):
                    target = self.entities.get((project, str(support["entity_key"])))
                else:
                    target = self.facts.get((project, str(support.get("fact_id") or "")))
                rows.append({"support_id": sid, "support": support, "operation": operation,
                             "targets": [target] if target is not None else []})
            return rows
        if "MATCH (f)<-[:SUPPORTS]-(s:PiSupport)" in cypher and "RETURN s.support_id AS support_id" in cypher:
            return [{"support_id": sid} for sid, support in self.supports.items()
                    if support.get("project") == project and support.get("fact_id") == params.get("fact_id")]
        if "UNWIND $window_ids AS wid" in cypher and "RETURN s.support_id AS support_id" in cypher:
            window_ids = {str(value) for value in params.get("window_ids", ())}
            operation_id = str(params.get("operation_id") or "")
            active_only = "WHERE s.active=true AND s.disputed=false" in cypher
            return [
                {"support_id": sid}
                for sid, support in self.supports.items()
                if support.get("project") == project
                and str(support.get("window_id") or "") in window_ids
                and str(support.get("operation_id") or "") != operation_id
                and (not active_only or (support.get("active") is True and support.get("disputed") is False))
            ]
        if "RETURN s.support_id AS support_id" in cypher:
            operation_id = str(params.get("operation_id") or "")
            return [{"support_id": sid} for sid, support in self.supports.items()
                    if support.get("project") == project and support.get("operation_id") == operation_id]
        if "RETURN f AS fact, o AS operation" in cypher:
            rows: list[dict[str, Any]] = []
            session_filter = str(params.get("session_filter") or "")
            for (op_project, fact_id), fact in self.facts.items():
                if op_project != project:
                    continue
                currentness = str(fact.get("currentness") or "")
                if not currentness:
                    currentness = "current"
                if not params.get("include_historical") and currentness not in {"current", "conflict"}:
                    continue
                asserted = str(fact.get("asserted_at") or "")
                as_of = params.get("as_of")
                if as_of and (not asserted or asserted > str(as_of)):
                    continue
                terms = list(params.get("terms") or ())
                if terms and not any(term in str(fact.get("search_text") or "").lower() for term in terms):
                    continue
                # Support-based discovery: one row per supporting operation
                # whose operation is promoted and whose support session is
                # inside the requested session scope.
                matching = [
                    support
                    for support in self.supports.values()
                    if str(support.get("fact_id") or "") == fact_id
                    and support.get("active") is True
                    and support.get("disputed") is False
                    and self.operations.get((project, str(support.get("operation_id") or ""))) == "PROMOTED"
                    and (not session_filter or str(support.get("session_id_hash") or "") == session_filter)
                ]
                for operation_id in sorted({str(s.get("operation_id") or "") for s in matching}):
                    operation = self.operation_nodes.get((project, operation_id))
                    if operation is None:
                        continue
                    rows.append(
                        {
                            "fact": dict(fact),
                            "operation": dict(operation),
                            "window_id": str(operation.get("window_id") or ""),
                            "lease_epoch": self.epochs.get((project, operation_id), 0),
                            "session_id_hash": operation["session_id_hash"],
                            "provider": operation.get("provider", ""),
                            "source_hash": operation.get("source_hash", ""),
                            "support_ids": [
                                s["support_id"] for s in matching
                                if str(s.get("operation_id") or "") == operation_id
                            ],
                        }
                    )
            rows.sort(key=lambda r: (str(r["fact"].get("fact_id") or ""), str(r["operation"].get("operation_id") or "")))
            rows.sort(key=lambda r: str(r["fact"].get("asserted_at") or ""), reverse=True)
            return rows[: int(params.get("limit") or 50)]
        if "RETURN o.status AS status" in cypher:
            key = (project, str(params.get("operation_id") or ""))
            if key not in self.operations:
                return []
            return [
                {
                    "status": self.operations.get(key, "MISSING"),
                    "lease_epoch": self.epochs.get(key, 0),
                    "version_key": self.versions.get(key),
                    "generation": self.operation_nodes[key].get("generation"),
                    "payload_hash": self.operation_nodes[key].get("payload_hash"),
                }
            ]
        if "SET o.window_id=$window_id" in cypher:
            key = (project, str(params.get("operation_id") or ""))
            self.operations[key] = "STAGED"
            self.epochs[key] = int(params.get("lease_epoch") or 0)
            self.versions[key] = str(params.get("version_key") or "")
            self.operation_nodes[key] = {name: params.get(name) for name in (
                "project", "operation_id", "window_id", "lease_epoch", "version_key", "generation",
                "session_id_hash", "extractor_version", "prompt_version", "operation_kind", "correction_id", "source_hash",
                "source_locator_hash", "provider", "payload_hash")}
            self.operation_nodes[key]["status"] = "STAGED"
            return []
        if "SET e.name=row.name" in cypher:
            for entity in params.get("entities", ()):
                self.entities[(project, str(entity["canonical_key"]))] = {
                    **entity, "project": project, "version_key": params.get("version_key"),
                }
            return []
        if "SET f.slot_key=row.slot_key" in cypher:
            for fact in params.get("facts", ()):
                stored_fact = dict(fact)
                stored_fact.setdefault("currentness", "staged")
                stored_fact["operation_id"] = str(params.get("operation_id") or "")
                stored_fact["window_id"] = str(params.get("window_id") or "")
                stored_fact["project"] = project
                stored_fact["version_key"] = params.get("version_key")
                stored_fact["status"] = "STAGED"
                self.facts[(project, str(stored_fact.get("fact_id") or ""))] = stored_fact
            return []
        if "SET s.window_id=row.window_id" in cypher:
            for support in (
                *list(params.get("fact_supports", ()) or ()),
                *list(params.get("entity_supports", ()) or ()),
            ):
                stored_support = dict(support)
                stored_support["active"] = True
                stored_support["disputed"] = False
                self.supports[str(stored_support.get("support_id") or "")] = stored_support
            return []
        if "RETURN f AS fact" in cypher:
            operation_id = str(params.get("operation_id") or "")
            return [
                {"fact": dict(fact)}
                for fact in self.facts.values()
                if str(fact.get("operation_id") or "") == operation_id
            ]
        if "c.timestamp_quality AS timestamp_quality" in cypher:
            return []
        if "f.currentness=$currentness" in cypher:
            fact = self.facts.get((project, str(params.get("fact_id") or "")))
            if fact is not None:
                fact["currentness"] = params.get("currentness")
                fact["conflict"] = params.get("conflict")
                fact["status"] = "PROMOTED"
            return []
        if "SET o.status='PROMOTED'" in cypher:
            key = (project, str(params.get("operation_id") or ""))
            self.operations[key] = "PROMOTED"
            self.operation_nodes[key]["status"] = "PROMOTED"
            return []
        if "SET s.active=false, s.superseded=true" in cypher:
            for support_id in params.get("support_ids", ()):
                support = self.supports.get(str(support_id))
                if support is not None:
                    support["active"] = False
                    support["superseded"] = True
            return []
        if "SET s.active=false, s.disputed=true" in cypher:
            for support_id in params.get("support_ids", ()):
                support = self.supports.get(str(support_id))
                if support is not None:
                    support["active"] = False
                    support["disputed"] = True
                    support["deactivated_by"] = params.get("correction_id")
            return []
        if "UNWIND $window_ids AS wid" in cypher:
            stale = set(params.get("window_ids", ()))
            for support in self.supports.values():
                if str(support.get("window_id") or "") in stale:
                    support["active"] = False
            return []
        if "SET s.provider=$provider" in cypher:
            sid = str(params.get("session_id_hash") or "")
            self.sessions[(project, sid)] = {
                "project": project,
                "version_key": str(params.get("version_key") or ""),
                "generation": params.get("generation"),
                "session_id_hash": sid,
                "provider": str(params.get("provider") or ""),
                "source_hash": str(params.get("source_hash") or ""),
                "source_locator_hash": str(params.get("source_locator_hash") or ""),
                "status": "STAGED",
            }
            return []
        if "SET s.status='PROMOTED', s.promoted_at=$now" in cypher:
            sid = str(params.get("session_id_hash") or "")
            session_node = self.sessions.get((project, sid))
            if session_node is not None and session_node.get("generation") == params.get("generation"):
                session_node["status"] = "PROMOTED"
                session_node["promoted_at"] = params.get("now")
            return []
        if "RETURN count(s) AS current" in cypher:
            sid = str(params.get("session_id_hash") or "")
            session_node = self.sessions.get((project, sid))
            is_current = (
                session_node is not None
                and session_node.get("version_key") == params.get("version_key")
                and session_node.get("generation") == params.get("generation")
                and session_node.get("source_hash") == params.get("source_hash")
                and session_node.get("status") == "PROMOTED"
            )
            return [{"current": 1 if is_current else 0}]
        if "AS promoted_ops" in cypher:
            version_key = str(params.get("version_key") or "")
            generation = params.get("generation")
            scoped = set(params["sessions"]) if params.get("sessions") is not None else None
            counts_by_session: dict[str, dict[str, int]] = {}
            for (op_project, _op_id), node in self.operation_nodes.items():
                if op_project != project:
                    continue
                if node.get("version_key") != version_key or node.get("generation") != generation:
                    continue
                sid = str(node.get("session_id_hash") or "")
                if not sid or (scoped is not None and sid not in scoped):
                    continue
                bucket = counts_by_session.setdefault(sid, {"promoted_ops": 0, "staged_ops": 0})
                status = str(node.get("status") or "")
                if status == "PROMOTED":
                    bucket["promoted_ops"] += 1
                elif status == "STAGED":
                    bucket["staged_ops"] += 1
            return [
                {"session_id_hash": sid, **counts}
                for sid, counts in sorted(counts_by_session.items())
            ]
        if "coalesce(s.source_hash, '') AS source_hash" in cypher:
            version_key = str(params.get("version_key") or "")
            generation = params.get("generation")
            scoped = set(params["sessions"]) if params.get("sessions") is not None else None
            rows: list[dict[str, Any]] = []
            for (sess_project, sid), node in sorted(self.sessions.items()):
                if sess_project != project:
                    continue
                if node.get("version_key") != version_key or node.get("generation") != generation:
                    continue
                if scoped is not None and sid not in scoped:
                    continue
                rows.append(
                    {
                        "session_id_hash": sid,
                        "status": str(node.get("status") or ""),
                        "source_hash": str(node.get("source_hash") or ""),
                    }
                )
            return rows
        return []
