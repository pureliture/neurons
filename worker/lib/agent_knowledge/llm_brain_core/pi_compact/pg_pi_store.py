"""PostgreSQL write path for the Pi pipeline.

This is the PG counterpart of ``PiNeo4jStore``'s write surface. Graph state is
stored in ``graph_nodes``/``graph_edges`` through ``PgGraphStore``; receipt,
lease and action-fence authority stays in the existing PG checkpoint store
(the ``pg`` collaborator). Neo4j code is deliberately left in place for
rollback; selecting ``LLM_BRAIN_GRAPH_STORE=pg`` routes pipeline writes here.

Only derived, public-safe values reach the graph. Every write is a scoped
upsert keyed by ``(label, project, version_key, natural key)``, so replaying a
receipt is idempotent and cannot repoint a node to another scope. A missing
authority verifier, stale scope, or conflicting identity fails explicitly.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import asdict
from datetime import datetime, timezone
import hashlib
from typing import Any
from uuid import uuid4

from .._util import (
    ensure_public_safe,
    hash_payload,
    require_non_empty,
    require_opaque_id,
    require_sha256,
)
from ...postgres_store.graph_migrate_from_neo4j import compute_node_id
from ...postgres_store.pg_graph_store import GraphStoreError, PgGraphStore
from ...relationship_graph.pg_writer import RelationshipGraphPgWriter
from ...relationship_graph.phase2 import (
    Phase2RelationshipGraph,
    Phase2RelationshipGraphPgWriter,
    Phase2RelationshipGraphWriteResult,
)
from ...relationship_graph.schema import RelationshipGraphWriteResult, SessionRelationshipGraph
from .models import PiGraphAction
from .neo4j_store import (
    PiFactOwnershipConflictError,
    PiNeo4jStore,
    PiOperationStateError,
    PiPgAuthority,
    PiPublicSafeError,
    PiStaleEpochError,
    PiStoreError,
    _event_row,
    _field,
    _version_scope,
    canonical_support_id,
)
from .timeline import SessionTimeline

_NODE_LABELS = {
    "operation": "PiOperation",
    "entity": "PiEntity",
    "fact": "PiFact",
    "support": "PiSupport",
    "session": "PiSession",
    "event": "PiEvent",
    "timeline_fence": "PiTimelineFence",
    "event_fence": "PiEventFence",
    "witness": "PiGraphActionWitness",
}


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


class PgPiStore:
    """PG graph implementation of the Pi store's pipeline write surface."""

    # Class attribute so entry-point guards can skip Neo4j-only preflight
    # without touching a caller-owned fake object.
    uses_pg_graph_store = True

    def __init__(
        self,
        *,
        graph: PgGraphStore | None = None,
        dsn: str | None = None,
        read_allowlist: Iterable[str] | None = None,
    ) -> None:
        if graph is None:
            if not dsn:
                raise ValueError("PgPiStore requires a graph store or DSN")
            graph = PgGraphStore(dsn=dsn)
        self._graph = graph
        self._read_allowlist = frozenset(str(item) for item in (read_allowlist or ()))

    def close(self) -> None:
        """PG operations own short-lived connections; nothing to close here."""

    # -- shared validation -------------------------------------------------

    def validate_output(self, lease: Any, window: Any, result: Any) -> None:
        """Run the full gate before any durable or graph write."""

        PiNeo4jStore._prepare(lease, window, result)

    def receipt_payload_hash(self, lease: Any, window: Any, result: Any) -> str:
        """Rebuild the graph payload fingerprint from a durable receipt."""

        return hash_payload(PiNeo4jStore._prepare(lease, window, result))

    @staticmethod
    def _validate_ticket(
        ticket: Any, *, project: str, version_key: str, generation: int,
        phase: str, session_id_hash: str = "", window_id: str = "",
        operation_id: str = "",
    ) -> PiGraphAction:
        return PiNeo4jStore._validate_ticket(
            ticket, project=project, version_key=version_key, generation=generation,
            phase=phase, session_id_hash=session_id_hash, window_id=window_id,
            operation_id=operation_id,
        )

    # -- graph node/edge helpers ------------------------------------------

    def _node(
        self,
        kind: str,
        natural_key: str,
        project: str,
        version_key: str,
        props: Mapping[str, Any],
        *,
        content_hash: str | None = None,
    ) -> dict[str, Any]:
        label = _NODE_LABELS[kind]
        return {
            "node_id": compute_node_id(label, project, version_key, natural_key),
            "label": label,
            "project": project,
            "version_key": version_key,
            "content_hash": content_hash or hash_payload(dict(props)),
            "props": dict(props),
        }

    def _edge(
        self,
        src: Mapping[str, Any],
        rel_type: str,
        dst: Mapping[str, Any],
        project: str,
        version_key: str,
    ) -> dict[str, Any]:
        return {
            "src_id": src["node_id"],
            "dst_id": dst["node_id"],
            "rel_type": rel_type,
            "project": project,
            "version_key": version_key,
        }

    def _write(
        self,
        nodes: Sequence[Mapping[str, Any]],
        edges: Sequence[Mapping[str, Any]] = (),
        *,
        conn: Any | None = None,
    ) -> None:
        """Write a scoped node/edge set atomically; failures are never swallowed."""

        try:
            with self._graph.transaction() as db:
                target = conn if conn is not None else db
                if nodes:
                    self._graph.upsert_nodes_batch(nodes, conn=target)
                if edges:
                    self._graph.upsert_edges_batch(edges, conn=target)
        except GraphStoreError:
            raise
        except Exception as exc:
            raise GraphStoreError("pg graph store operation failed") from exc

    def _read_node(
        self,
        kind: str,
        natural_key: str,
        project: str,
        version_key: str,
    ) -> dict[str, Any] | None:
        node_id = compute_node_id(_NODE_LABELS[kind], project, version_key, natural_key)
        return self._graph.read_node(node_id, project=project, version_key=version_key)

    @staticmethod
    def _props(row: Mapping[str, Any] | None) -> dict[str, Any]:
        if row is None:
            return {}
        props = row.get("props")
        return dict(props) if isinstance(props, Mapping) else {}

    # -- action witness ----------------------------------------------------

    def _witness_state(self, ticket: PiGraphAction) -> str:
        node = self._read_node(
            "witness", ticket.action_id, ticket.project, ticket.version_key
        )
        if node is None:
            return "open"
        props = self._props(node)
        if props.get("binding") != hash_payload(asdict(ticket)):
            raise PiStoreError("pi graph action witness binding mismatch")
        outcome = props.get("outcome")
        if outcome not in ("open", "applied", "revoked"):
            raise PiStoreError("pi graph action witness outcome unavailable")
        return str(outcome)

    def _witness_node(self, ticket: PiGraphAction, outcome: str) -> dict[str, Any]:
        return self._node(
            "witness",
            ticket.action_id,
            ticket.project,
            ticket.version_key,
            {
                "action_id": ticket.action_id,
                "phase": ticket.phase,
                "operation_id": ticket.operation_id,
                "binding": hash_payload(asdict(ticket)),
                "outcome": outcome,
            },
        )

    def _admit_ticket(self, ticket: PiGraphAction, pg: Any) -> str:
        verifier = getattr(pg, "verify_pi_action_ticket", None)
        if not callable(verifier) or not verifier(ticket):
            raise PiStoreError("pi graph action fence unavailable")
        state = self._witness_state(ticket)
        if state == "revoked":
            raise PiStoreError("pi graph action fence unavailable")
        return state

    def _write_ticketed(
        self,
        ticket: PiGraphAction,
        pg: Any,
        nodes: Sequence[Mapping[str, Any]],
        edges: Sequence[Mapping[str, Any]] = (),
    ) -> None:
        state = self._admit_ticket(ticket, pg)
        if state == "applied":
            return
        self._write(
            [*nodes, self._witness_node(ticket, "applied")],
            edges,
        )

    def revoke_action_witness(self, ticket: PiGraphAction) -> str:
        """Seal an open witness as revoked; never revoke applied work."""

        if not isinstance(ticket, PiGraphAction):
            raise PiStoreError("pi graph action ticket unavailable")
        state = self._witness_state(ticket)
        if state == "revoked":
            return "revoked"
        if state == "applied":
            raise PiStoreError("pi graph action witness already applied")
        self._write([self._witness_node(ticket, "revoked")])
        return "revoked"

    def reconcile_session_action(
        self, pg: Any, project: str, version_key: str, generation: int,
        session_id_hash: str,
    ) -> bool:
        """Settle an expired inflight action; report whether the scope is writable."""

        pending = pg.pending_pi_graph_action(
            project, version_key, generation, session_id_hash
        )
        if pending is None:
            return True
        ticket, expired = pending
        if not expired:
            return False
        state = self._witness_state(ticket)
        if state == "open":
            self._write([self._witness_node(ticket, "revoked")])
            state = "revoked"
        pg.reconcile_expired_pi_graph_action(ticket, state)
        return True

    # -- operation writes --------------------------------------------------

    def stage_operation(
        self, lease: Any, window: Any, result: Any, *, pg: Any = None,
        ticket: Any = None,
    ) -> None:
        """Validate first, then upsert the staged graph under an admitted ticket."""

        payload = PiNeo4jStore._prepare(lease, window, result)
        if pg is None:
            raise PiStoreError("pi graph stage receipt authority unavailable")
        checked = self._validate_ticket(
            ticket, project=payload["project"], version_key=payload["version_key"],
            generation=payload["generation"], phase="stage",
            session_id_hash=payload["session_id_hash"], window_id=payload["window_id"],
            operation_id=payload["operation_id"],
        )
        verifier = getattr(pg, "verify_fenced_pi_graph_stage", None)
        if not callable(verifier) or not verifier(payload):
            raise PiStoreError("pi graph stage receipt or payload mismatch")

        project = payload["project"]
        version = payload["version_key"]
        op_props = {**payload, "status": "STAGED", "payload_hash": hash_payload(payload)}
        operation = self._node("operation", payload["operation_id"], project, version, op_props)
        nodes: list[dict[str, Any]] = [operation]
        edges: list[dict[str, Any]] = []
        for entity in payload["entities"]:
            node = self._node(
                "entity", entity["canonical_key"], project, version, entity
            )
            nodes.append(node)
            edges.append(self._edge(operation, "HAS_ENTITY", node, project, version))
        for fact in payload["facts"]:
            node = self._node(
                "fact", fact["fact_id"], project, version,
                {**fact, "currentness": "staged", "owning_operation": payload["operation_id"]},
            )
            nodes.append(node)
            edges.append(self._edge(operation, "HAS_FACT", node, project, version))
        supports = [*payload["fact_supports"], *payload["entity_supports"]]
        for support in supports:
            node = self._node(
                "support", support["support_id"], project, version,
                {**support, "active": True, "disputed": False, "deactivated_by": ""},
            )
            nodes.append(node)
            edges.append(self._edge(operation, "HAS_SUPPORT", node, project, version))
            for fact in payload["facts"]:
                if fact["fact_id"] == support["fact_id"]:
                    fact_node = self._node(
                        "fact", fact["fact_id"], project, version, fact
                    )
                    edges.append(self._edge(fact_node, "SUPPORTED_BY", node, project, version))
        self._write_ticketed(checked, pg, nodes, edges)

    def fenced_operation_status(
        self, project: str, window_id: str, operation_id: str, lease_epoch: int, *,
        version_key: str, generation: int, expected_payload_hash: str,
    ) -> str | None:
        """Read one exact graph operation without treating ambiguity as absence."""

        require_sha256(expected_payload_hash, "expected_payload_hash")
        node = self._read_node("operation", operation_id, project, version_key)
        if node is None:
            return None
        props = self._props(node)
        keys = (
            "project", "operation_id", "window_id", "version_key", "generation",
            "lease_epoch", "payload_hash",
        )
        expected = {
            "project": require_non_empty(str(project or ""), "project"),
            "operation_id": require_opaque_id(operation_id, "operation_id"),
            "window_id": require_opaque_id(window_id, "window_id"),
            "version_key": _version_scope(version_key, generation)["version_key"],
            "generation": generation,
            "lease_epoch": lease_epoch,
            "payload_hash": expected_payload_hash,
        }
        if any(_field(props, key) != value for key, value in expected.items()):
            raise PiOperationStateError("pi operation scope or epoch mismatch")
        status = props.get("status")
        if status not in ("STAGED", "PROMOTED"):
            raise PiOperationStateError("pi operation state unavailable")
        return str(status)

    @staticmethod
    def _decide_currentness(
        fact: Mapping[str, Any], current: Sequence[Mapping[str, Any]]
    ) -> tuple[str, bool, str, str]:
        return PiNeo4jStore._decide_currentness(fact, current)

    def promote_operation(
        self,
        project: str,
        window_id: str,
        operation_id: str,
        lease_epoch: int,
        superseded_window_ids: Sequence[str] = (),
        *,
        version_key: str,
        generation: int,
        pg: PiPgAuthority,
        ticket: Any = None,
    ) -> None:
        """Promote a staged operation with receipt and epoch verification."""

        payload = {
            "project": require_non_empty(str(project or ""), "project"),
            "window_id": require_opaque_id(window_id, "window_id"),
            "operation_id": require_opaque_id(operation_id, "operation_id"),
            "lease_epoch": lease_epoch,
            "superseded_window_ids": tuple(str(item) for item in superseded_window_ids),
            **_version_scope(version_key, generation),
        }
        checked = self._validate_ticket(
            ticket, project=payload["project"], version_key=payload["version_key"],
            generation=payload["generation"], phase="promote",
            window_id=payload["window_id"], operation_id=payload["operation_id"],
        )
        node = self._read_node("operation", operation_id, project, version_key)
        if node is None:
            raise PiOperationStateError("pi operation is missing")
        props = self._props(node)
        stored_hash = props.get("payload_hash")
        verifier = getattr(pg, "verify_fenced_pi_graph_promotion", None)
        if not callable(verifier) or not verifier(payload, stored_hash):
            raise PiStoreError("pi graph promotion receipt or payload mismatch")
        if props.get("status") not in ("STAGED", "PROMOTED"):
            raise PiOperationStateError("pi operation is not staged")
        if props.get("lease_epoch") != lease_epoch:
            raise PiStaleEpochError("pi operation epoch mismatch")
        if props.get("version_key") != version_key or props.get("generation") != generation:
            raise PiOperationStateError("pi operation version key or generation mismatch")

        nodes: list[dict[str, Any]] = [{**node, "props": {**props, "status": "PROMOTED"}}]
        if props.get("status") == "STAGED":
            staged_facts = props.get("facts") or ()
            for fact in staged_facts:
                fact_id = str(_field(fact, "fact_id") or "")
                if not fact_id:
                    raise PiOperationStateError("pi staged fact has no id")
                current: list[Mapping[str, Any]] = []
                for other_id in dict.fromkeys(
                    [item["fact_id"] for item in staged_facts]
                ):
                    if other_id == fact_id:
                        continue
                    other = self._read_node("fact", other_id, project, version_key)
                    if other is not None:
                        current.append(self._props(other))
                currentness, conflict, supersedes, superseded_by = (
                    self._decide_currentness(fact, current)
                )
                fact_node = self._read_node("fact", fact_id, project, version_key)
                if fact_node is None:
                    raise PiOperationStateError("pi staged fact is missing")
                nodes.append({
                    **fact_node,
                    "props": {
                        **self._props(fact_node),
                        "currentness": currentness,
                        "conflict": conflict,
                        "supersedes": supersedes,
                        "superseded_by": superseded_by,
                    },
                })
        self._write_ticketed(checked, pg, nodes)

    def deactivate_supports(
        self, project: str, support_ids: Sequence[str], correction_id: str, *,
        version_key: str, generation: int, pg: PiPgAuthority,
    ) -> None:
        """Deactivate exactly the verified supports; replay stays idempotent."""

        ids = tuple(dict.fromkeys(
            canonical_support_id(item) for item in support_ids if str(item)
        ))
        if not ids:
            return
        scope = _version_scope(version_key, generation)
        project = require_non_empty(str(project or ""), "project")
        correction = require_non_empty(str(correction_id), "correction_id")
        rows = [self._read_node("support", item, project, version_key) for item in ids]
        existing = [row for row in rows if row is not None]
        if len(existing) != len(ids):
            raise PiStoreError("pi support identity unavailable")
        props = [self._props(row) for row in existing]
        if all(
            item.get("active") is False
            and item.get("disputed") is True
            and item.get("deactivated_by") == correction
            for item in props
        ):
            return
        verifier = getattr(pg, "verify_fenced_pi_supports", None)
        if not callable(verifier):
            raise PiStoreError("pi support fence verifier unavailable")
        triples = [
            (
                str(item.get("window_id") or ""),
                str(item.get("operation_id") or ""),
                str(item.get("support_id") or ""),
            )
            for item in props
        ]
        verified = verifier(
            project, triples, version_key=version_key, generation=generation,
            session_id_hash=str(props[0].get("session_id_hash") or "") or None,
            allow_disputed=True, correction_id=correction,
        )
        if not set(ids).issubset({str(item) for item in verified}):
            raise PiStoreError("pi support fence verification failed")
        nodes = [
            {
                **row,
                "props": {
                    **self._props(row),
                    "active": False,
                    "disputed": True,
                    "deactivated_by": correction,
                },
            }
            for row in existing
        ]
        self._write(nodes)

    def correction_replacement_is_blocked(
        self, *, project: str, lease: Any, window: Any, result: Any,
        superseded_window_ids: Sequence[str] = (),
    ) -> bool:
        """Conservatively exclude replacements the stage guard would reject."""

        payload = PiNeo4jStore._prepare(lease, window, result)
        if payload["operation_kind"] != "correction" or not payload["correction_id"]:
            return False
        for fact in payload["facts"]:
            node = self._read_node(
                "fact", fact["fact_id"], project, payload["version_key"]
            )
            if node is None:
                continue
            props = self._props(node)
            if props.get("owning_operation") == payload["operation_id"]:
                return False
            if props.get("currentness") in ("current", "conflict"):
                return False
        return True

    def resume_unpromoted(
        self, *, pg: PiPgAuthority, project: str, session_id_hash: str,
        version_key: str, generation: int, lease: Mapping[str, Any],
    ) -> int:
        """Replay committed receipts from durable PG output; never call a model."""

        if (lease.get("project") != project or lease.get("session_id_hash") != session_id_hash
                or lease.get("version_key") != version_key or lease.get("generation") != generation):
            raise PiOperationStateError("pi resume lease scope mismatch")
        entries = pg.load_fenced_unpromoted_pi_operations(lease)
        resumed = 0
        for entry in entries or ():
            window = _field(entry, "window", entry)
            result = _field(entry, "result", entry)
            window_id = str(_field(window, "window_id") or _field(entry, "window_id") or "")
            operation_id = str(_field(result, "operation_id") or _field(entry, "operation_id") or "")
            if not window_id or not operation_id:
                raise PiOperationStateError("pi durable receipt has no operation identity")
            epoch = int(_field(entry, "lease_epoch") or 0)
            receipt_lease = {**lease, "lease_epoch": epoch}
            status = self.fenced_operation_status(
                project, window_id, operation_id, epoch,
                version_key=version_key, generation=generation,
                expected_payload_hash=self.receipt_payload_hash(receipt_lease, window, result),
            )
            superseded = tuple(_field(entry, "superseded_window_ids", ()) or ())
            if status is None:
                if self.correction_replacement_is_blocked(
                    project=project, lease=receipt_lease, window=window,
                    result=result, superseded_window_ids=superseded,
                ):
                    continue
                action_id = "sha256:" + hashlib.sha256(uuid4().bytes).hexdigest()
                ticket = pg.begin_fenced_pi_graph_action(
                    lease, window_id, operation_id, phase="stage", action_id=action_id
                )
                try:
                    self.stage_operation(receipt_lease, window, result, pg=pg, ticket=ticket)
                except PiFactOwnershipConflictError:
                    self.revoke_action_witness(ticket)
                    pg.finish_revoked_pi_graph_action(ticket)
                    continue
                pg.finish_fenced_pi_graph_action(
                    project, version_key, generation, window_id, operation_id,
                    phase="stage", action_id=action_id,
                )
            action_id = "sha256:" + hashlib.sha256(uuid4().bytes).hexdigest()
            ticket = pg.begin_fenced_pi_graph_action(
                lease, window_id, operation_id, phase="promote", action_id=action_id,
                superseded_window_ids=superseded,
            )
            self.promote_operation(
                project, window_id, operation_id, epoch, superseded,
                version_key=version_key, generation=generation, pg=pg, ticket=ticket,
            )
            pg.finish_fenced_pi_graph_action(
                project, version_key, generation, window_id, operation_id,
                phase="promote", action_id=action_id,
            )
            resumed += 1
        return resumed

    # -- timeline writes ---------------------------------------------------

    def stage_session_timeline(
        self, timeline: SessionTimeline, *, version_key: str, generation: int,
        pg: Any = None, ticket: Any = None,
    ) -> None:
        """Stage a session timeline plus its fence nodes under an admitted ticket."""

        if not isinstance(timeline, SessionTimeline):
            raise ValueError("timeline must be a SessionTimeline")
        scope = _version_scope(version_key, generation)
        if not timeline.events:
            return
        if pg is None:
            raise PiStoreError("pi graph stage receipt authority unavailable")
        project = require_non_empty(str(timeline.project or ""), "project")
        session_id_hash = require_sha256(str(timeline.session_id_hash or ""), "session_id_hash")
        source_hash = require_non_empty(str(timeline.source_hash or ""), "source_hash")
        source_locator_hash = require_sha256(
            str(timeline.source_locator_hash or ""), "source_locator_hash"
        )
        if any(
            event.project != project or event.session_id_hash != session_id_hash
            for event in timeline.events
        ):
            raise PiStoreError("pi timeline event provenance mismatch")
        events = sorted(timeline.events, key=lambda item: item.ordering_key())
        rows = [_event_row(event) for event in events]
        try:
            ensure_public_safe(rows, "pi_timeline_events")
        except ValueError as exc:
            raise PiPublicSafeError("pi timeline rejected by public-safe gate") from exc
        payload = {
            "project": project,
            **scope,
            "session_id_hash": session_id_hash,
            "provider": require_non_empty(str(timeline.provider or ""), "provider"),
            "source_hash": source_hash,
            "source_locator_hash": source_locator_hash,
            "observed_at_start": str(timeline.observed_at_start or ""),
            "observed_at_end": str(timeline.observed_at_end or ""),
            "now": _now(),
            "events": rows,
        }
        checked = self._validate_ticket(
            ticket, project=project, version_key=version_key, generation=generation,
            phase="timeline_stage", session_id_hash=session_id_hash,
        )
        verifier = getattr(pg, "verify_fenced_pi_graph_stage", None)
        if not callable(verifier) or not verifier(payload):
            raise PiStoreError("pi graph stage receipt or payload mismatch")

        version = payload["version_key"]
        session = self._node(
            "session", session_id_hash, project, version,
            {
                **{key: value for key, value in payload.items() if key != "events"},
                "status": "STAGED",
                "payload_hash": hash_payload(payload),
            },
        )
        fence = self._node(
            "timeline_fence", f"{session_id_hash}:{version}:{generation}", project, version,
            {
                "session_id_hash": session_id_hash,
                "generation": generation,
                "source_hash": source_hash,
                "status": "STAGED",
            },
        )
        nodes: list[dict[str, Any]] = [session, fence]
        edges: list[dict[str, Any]] = [self._edge(fence, "FENCES", session, project, version)]
        event_nodes: list[dict[str, Any]] = []
        for row in rows:
            event = self._node("event", row["event_id"], project, version, row)
            event_fence = self._node(
                "event_fence", f"{session_id_hash}:{row['event_id']}", project, version,
                {"event_id": row["event_id"], "session_id_hash": session_id_hash,
                 "status": "STAGED"},
            )
            nodes.extend((event, event_fence))
            event_nodes.append(event)
            edges.append(self._edge(session, "HAS_EVENT", event, project, version))
            edges.append(self._edge(fence, "FENCES_EVENT", event_fence, project, version))
        for index in range(len(event_nodes) - 1):
            edges.append(
                self._edge(event_nodes[index], "NEXT", event_nodes[index + 1], project, version)
            )
        self._write_ticketed(checked, pg, nodes, edges)

    def promote_session_timeline(
        self, project: str, session_id_hash: str, *, version_key: str,
        generation: int, pg: PiPgAuthority, ticket: Any = None,
    ) -> None:
        """Promote staged timeline state and attach its verified fact supports."""

        payload = {
            "project": require_non_empty(str(project or ""), "project"),
            **_version_scope(version_key, generation),
            "session_id_hash": require_sha256(str(session_id_hash or ""), "session_id_hash"),
            "now": _now(),
        }
        checked = self._validate_ticket(
            ticket, project=project, version_key=version_key, generation=generation,
            phase="timeline_promote", session_id_hash=payload["session_id_hash"],
        )
        session = self._read_node("session", payload["session_id_hash"], project, version_key)
        fence = self._read_node(
            "timeline_fence", f"{payload['session_id_hash']}:{version_key}:{generation}",
            project, version_key,
        )
        if session is None or fence is None:
            raise PiStoreError("pi timeline unavailable")
        props = self._props(session)
        verifier = getattr(pg, "verify_fenced_pi_graph_promotion", None)
        if not callable(verifier) or not verifier(payload, props.get("payload_hash")):
            raise PiStoreError("pi graph promotion receipt or payload mismatch")
        nodes = [
            {**session, "props": {**props, "status": "PROMOTED"}},
            {**fence, "props": {**self._props(fence), "status": "PROMOTED"}},
        ]
        self._write_ticketed(checked, pg, nodes)

    def session_timeline_is_current(
        self, project: str, session_id_hash: str, source_hash: str, *,
        version_key: str, generation: int,
    ) -> bool:
        """Report whether the promoted timeline matches this source hash."""

        session = self._read_node(
            "session", require_sha256(str(session_id_hash or ""), "session_id_hash"),
            require_non_empty(str(project or ""), "project"), version_key,
        )
        if session is None:
            return False
        props = self._props(session)
        return bool(
            props.get("status") == "PROMOTED"
            and props.get("source_hash") == source_hash
            and props.get("generation") == generation
        )

    # -- Phase 1 relationship graph ---------------------------------------

    def write_relationship_graph(
        self,
        graph: SessionRelationshipGraph,
        *,
        conn: Any | None = None,
    ) -> RelationshipGraphWriteResult:
        """Validate and atomically write one Phase 1 relationship graph."""

        writer = RelationshipGraphPgWriter(self._graph)
        return writer.write_session_graph(graph, conn=conn)

    def write_phase2_relationship_graph(
        self,
        graph: Phase2RelationshipGraph,
        *,
        conn: Any | None = None,
    ) -> Phase2RelationshipGraphWriteResult:
        """Validate and atomically write one Phase 2 relationship graph.

        Phase 1 endpoint rows must already exist. A caller-owned ``conn`` is
        used as-is: this method never opens or commits a second transaction.
        """

        writer = Phase2RelationshipGraphPgWriter(self._graph)
        return writer.write_graph(graph, conn=conn)

    def rg_session_neighbors(
        self,
        session_node_id: str,
        *,
        project: str,
        version_key: str,
        rel_types: Sequence[str] | str | None = None,
        direction: str = "out",
        conn: Any | None = None,
    ) -> dict[str, list[dict[str, Any]]]:
        """Read an ``RgSession`` neighbourhood without touching Pi labels."""

        writer = RelationshipGraphPgWriter(self._graph)
        return writer.rg_session_neighbors(
            session_node_id,
            project=project,
            version_key=version_key,
            rel_types=rel_types,
            direction=direction,
            conn=conn,
        )


__all__ = ["PgPiStore"]
