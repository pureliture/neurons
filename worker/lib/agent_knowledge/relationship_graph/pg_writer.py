"""PostgreSQL write and read path for Phase 1 relationship graphs."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from ..postgres_store.pg_graph_store import (
    GraphNodeIdentityConflictError,
    GraphStoreError,
    PgGraphStore,
)
from .schema import (
    RelationshipGraphValidationError,
    RelationshipGraphWriteResult,
    SessionRelationshipGraph,
    validate_phase1_graph,
)


class RelationshipGraphPgWriter:
    """Write validated Phase 1 graphs through ``PgGraphStore``.

    A graph is fully validated before any statement runs. Nodes are written
    before edges inside one transaction boundary, so an edge can never point at
    a half-written endpoint.
    """

    def __init__(self, graph: PgGraphStore) -> None:
        self._graph = graph

    def write_session_graph(
        self,
        graph: SessionRelationshipGraph,
        *,
        conn: Any | None = None,
    ) -> RelationshipGraphWriteResult:
        """Validate, then atomically upsert nodes followed by edges."""

        if not isinstance(graph, SessionRelationshipGraph):
            raise RelationshipGraphValidationError("graph must be a SessionRelationshipGraph")
        validate_phase1_graph(graph)
        node_rows = [node.to_row() for node in graph.nodes]
        edge_rows = [edge.to_row() for edge in graph.edges]
        try:
            with self._graph.transaction() as db:
                target = conn if conn is not None else db
                if node_rows:
                    self._graph.upsert_nodes_batch(node_rows, conn=target)
                if edge_rows:
                    self._graph.upsert_edges_batch(edge_rows, conn=target)
        except (GraphNodeIdentityConflictError, GraphStoreError):
            raise
        except Exception as exc:  # noqa: BLE001 - fail closed without raw values
            raise GraphStoreError("pg graph store operation failed") from exc
        return RelationshipGraphWriteResult(
            project=graph.project,
            version_key=graph.version_key,
            session_node_id=graph.session_node_id,
            nodes_written=len(node_rows),
            edges_written=len(edge_rows),
        )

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
        """Read an ``RgSession`` neighbourhood without pinning ``PiSession``."""

        return self._graph.neighbors(
            session_node_id,
            project=project,
            version_key=version_key,
            rel_types=rel_types,
            direction=direction,
            anchor_label="RgSession",
            conn=conn,
        )
