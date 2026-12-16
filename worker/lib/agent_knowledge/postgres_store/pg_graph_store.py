"""PostgreSQL graph storage spike for the Pi session-fact graph (W1).

SPIKE ONLY: there is no operational PostgreSQL for this store yet, so its
behaviour against a real database cannot be verified here. The unit tests
drive a fake connection/cursor and assert only the emitted SQL and error
wrapping. Do not wire this store into any production lane until a real
PostgreSQL instance has run ``execute_ddl()`` plus a migration comparison
against the Neo4j projection (PiEntity / PiFact / PiSupport / PiSession /
PiEvent; SUPPORTS / EVIDENCES / HAS_EVENT / NEXT).

Conventions mirror ``PgVectorStore``: ``dsn`` creates and owns one
short-lived connection per operation, while ``connection`` is an explicitly
injected, caller-owned psycopg connection whose transaction this store never
commits or closes. There is deliberately no process-local persistence mode.
All failures are fail-closed and wrapped in :class:`GraphStoreError` without
the DSN, raw row text, or parameter values in the message.
"""

from __future__ import annotations

from contextlib import contextmanager
from pathlib import Path
import json
import time
from typing import Any, Iterator, Mapping, Sequence

_PG_CONNECT_ATTEMPTS = 3
_PG_CONNECT_BACKOFF_SECONDS = (0.1, 0.3)
_DIRECTIONS = ("out", "in", "both")


class GraphStoreError(RuntimeError):
    """Fail-closed PG graph store error; messages never carry raw values."""


def _props_text(props: Any) -> str:
    """Serialize JSONB props to JSON text for a ``%s::jsonb`` parameter."""

    if props is None:
        return "{}"
    if isinstance(props, Mapping):
        return json.dumps(dict(props), ensure_ascii=False)
    if isinstance(props, str):
        return props
    raise GraphStoreError("pg graph store operation failed")


def _validate_scope(project: str | None, version_key: str | None, allow_unversioned: bool) -> None:
    """Require an explicit (project, version_key) scope for scoped reads.

    ``project``/``version_key`` are required keyword arguments. Passing
    ``None`` (no filter) or an empty ``version_key`` (unversioned rows) is
    only allowed with ``allow_unversioned=True``; an empty ``project`` is
    never a valid scope.
    """
    if project == "":
        raise ValueError("project must be non-empty")
    if allow_unversioned:
        return
    if not project or not version_key:
        raise ValueError(
            "project and version_key are required; pass allow_unversioned=True "
            "for an explicitly unscoped/unversioned query"
        )


_UPSERT_NODE_SQL = """
INSERT INTO graph_nodes (node_id, label, project, version_key, content_hash, props)
VALUES (%s, %s, %s, %s, %s, %s::jsonb)
ON CONFLICT (node_id) DO UPDATE SET
    content_hash = EXCLUDED.content_hash,
    props = EXCLUDED.props,
    updated_at = NOW()
"""

_UPSERT_EDGE_SQL = """
INSERT INTO graph_edges (src_id, dst_id, rel_type, project, version_key, props)
VALUES (%s, %s, %s, %s, %s, %s::jsonb)
ON CONFLICT (src_id, rel_type, dst_id, project, version_key) DO UPDATE SET
    props = EXCLUDED.props,
    updated_at = NOW()
"""


class PgGraphStore:
    """Plain-PostgreSQL node/edge store mirroring the Neo4j Pi graph shape.

    ``dsn`` creates and owns one short-lived connection per operation.
    ``connection`` is an explicitly injected connection whose transaction is
    owned by the caller (see ``transaction()``); it is not an in-memory mode.
    """

    def __init__(
        self,
        dsn: str | None = None,
        connection: Any | None = None,
    ) -> None:
        if not dsn and connection is None:
            raise ValueError("PgGraphStore requires a PostgreSQL DSN or psycopg connection")
        if dsn and connection is not None:
            raise ValueError("provide either dsn or connection, not both")
        self.dsn = dsn
        self.connection = connection

    @classmethod
    def schema_sql(cls) -> str:
        """Return the checked-in additive graph schema without executing it."""

        return Path(__file__).with_name("graph_schema.sql").read_text(encoding="utf-8")

    def _open_connection(self) -> Any:
        if self.connection is not None:
            return self.connection
        try:
            import psycopg
            from psycopg.rows import dict_row
        except Exception as exc:
            raise GraphStoreError("PostgreSQL connection failed") from exc
        last_error: Exception | None = None
        for attempt in range(_PG_CONNECT_ATTEMPTS):
            try:
                return psycopg.connect(self.dsn, row_factory=dict_row)
            except psycopg.OperationalError as exc:
                last_error = exc
                if attempt + 1 < _PG_CONNECT_ATTEMPTS:
                    time.sleep(_PG_CONNECT_BACKOFF_SECONDS[attempt])
            except Exception as exc:
                # Do not include the DSN: it can contain a password or private host.
                raise GraphStoreError("PostgreSQL connection failed") from exc
        raise GraphStoreError("PostgreSQL connection failed") from last_error

    @contextmanager
    def _scope(self, *, conn: Any | None = None, write: bool = False) -> Iterator[Any]:
        """Yield a connection and manage only connections this object opened."""

        if conn is not None:
            yield conn
            return
        if self.connection is not None:
            # An injected connection is caller-owned. The operation remains
            # fail-closed but does not commit or close the caller's transaction.
            yield self.connection
            return

        opened = self._open_connection()
        try:
            yield opened
            if write:
                opened.commit()
            else:
                opened.rollback()
        except BaseException:
            try:
                opened.rollback()
            finally:
                opened.close()
            raise
        else:
            opened.close()

    @contextmanager
    def transaction(self) -> Iterator[Any]:
        """Open an explicit transaction for multiple store operations."""

        if self.connection is not None:
            yield self.connection
            return
        opened = self._open_connection()
        try:
            yield opened
            opened.commit()
        except BaseException:
            try:
                opened.rollback()
            finally:
                opened.close()
            raise
        else:
            opened.close()

    def execute_ddl(self, sql: str | None = None) -> None:
        """Execute ``graph_schema.sql`` on PostgreSQL and propagate failures."""

        try:
            with self._scope(write=True) as conn:
                with conn.cursor() as cur:
                    cur.execute(sql or self.schema_sql())
        except GraphStoreError:
            raise
        except Exception as exc:
            raise GraphStoreError("pg graph store operation failed") from exc

    # -- writes -----------------------------------------------------------

    def upsert_node(
        self,
        node_id: str,
        label: str,
        project: str,
        version_key: str,
        props: Mapping[str, Any] | Any = None,
        content_hash: str | None = None,
        *,
        conn: Any | None = None,
    ) -> str:
        """Insert or update one graph node on ``node_id`` conflict.

        On conflict only ``content_hash``/``props``/``updated_at`` change;
        the isolation columns (``label``/``project``/``version_key``) of the
        existing row are never overwritten by a later upsert.
        """

        try:
            params = (node_id, label, project, version_key, content_hash, _props_text(props))
            with self._scope(conn=conn, write=conn is None and self.connection is None) as db:
                with db.cursor() as cur:
                    cur.execute(_UPSERT_NODE_SQL, params)
        except GraphStoreError:
            raise
        except Exception as exc:
            raise GraphStoreError("pg graph store operation failed") from exc
        return node_id

    def upsert_edge(
        self,
        src_id: str,
        dst_id: str,
        rel_type: str,
        project: str,
        version_key: str,
        props: Mapping[str, Any] | Any = None,
        *,
        conn: Any | None = None,
    ) -> None:
        """Insert or update one graph edge on its natural-key conflict.

        On conflict only ``props``/``updated_at`` change; the scope columns
        in the conflict key are never overwritten.
        """

        try:
            params = (src_id, dst_id, rel_type, project, version_key, _props_text(props))
            with self._scope(conn=conn, write=conn is None and self.connection is None) as db:
                with db.cursor() as cur:
                    cur.execute(_UPSERT_EDGE_SQL, params)
        except GraphStoreError:
            raise
        except Exception as exc:
            raise GraphStoreError("pg graph store operation failed") from exc

    def upsert_nodes_batch(
        self,
        rows: Sequence[Mapping[str, Any]],
        *,
        conn: Any | None = None,
    ) -> int:
        """Bulk-upsert nodes via ``executemany``; empty input is a no-op."""

        rows = list(rows or [])
        if not rows:
            return 0
        try:
            params = [
                (
                    row["node_id"],
                    row["label"],
                    row["project"],
                    row["version_key"],
                    row.get("content_hash"),
                    _props_text(row.get("props")),
                )
                for row in rows
            ]
            with self._scope(conn=conn, write=conn is None and self.connection is None) as db:
                with db.cursor() as cur:
                    cur.executemany(_UPSERT_NODE_SQL, params)
        except GraphStoreError:
            raise
        except Exception as exc:
            raise GraphStoreError("pg graph store operation failed") from exc
        return len(rows)

    def upsert_edges_batch(
        self,
        rows: Sequence[Mapping[str, Any]],
        *,
        conn: Any | None = None,
    ) -> int:
        """Bulk-upsert edges via ``executemany``; empty input is a no-op."""

        rows = list(rows or [])
        if not rows:
            return 0
        try:
            params = [
                (
                    row["src_id"],
                    row["dst_id"],
                    row["rel_type"],
                    row["project"],
                    row["version_key"],
                    _props_text(row.get("props")),
                )
                for row in rows
            ]
            with self._scope(conn=conn, write=conn is None and self.connection is None) as db:
                with db.cursor() as cur:
                    cur.executemany(_UPSERT_EDGE_SQL, params)
        except GraphStoreError:
            raise
        except Exception as exc:
            raise GraphStoreError("pg graph store operation failed") from exc
        return len(rows)

    # -- reads ------------------------------------------------------------

    def neighbors(
        self,
        node_id: str,
        *,
        project: str | None,
        version_key: str | None,
        rel_types: Sequence[str] | str | None = None,
        direction: str = "out",
        allow_unversioned: bool = False,
        conn: Any | None = None,
    ) -> dict[str, list[dict[str, Any]]]:
        """Return one-hop ``{"nodes": [...], "edges": [...]}`` around a node.

        ``direction`` is ``'out'`` (edges from ``node_id``), ``'in'`` (edges
        to ``node_id``), or ``'both'``. ``project`` / ``version_key`` are
        required scope filters on the traversed edge; pass
        ``allow_unversioned=True`` only for an explicitly unscoped or
        unversioned (``version_key=''``/``None``) query.
        """

        if direction not in _DIRECTIONS:
            raise ValueError("direction must be 'out', 'in', or 'both'")
        _validate_scope(project, version_key, allow_unversioned)
        if isinstance(rel_types, str):
            rel_type_list: list[str] | None = [rel_types]
        elif rel_types is None:
            rel_type_list = None
        else:
            rel_type_list = [str(item) for item in rel_types] or None

        params: list[Any] = []
        clauses: list[str] = []
        if direction == "out":
            clauses.append("e.src_id = %s")
            params.append(node_id)
            neighbor_join = "n.node_id = e.dst_id"
        elif direction == "in":
            clauses.append("e.dst_id = %s")
            params.append(node_id)
            neighbor_join = "n.node_id = e.src_id"
        else:
            clauses.append("(e.src_id = %s OR e.dst_id = %s)")
            params.extend([node_id, node_id])
            neighbor_join = "n.node_id = CASE WHEN e.src_id = %s THEN e.dst_id ELSE e.src_id END"
            params.append(node_id)
        if rel_type_list is not None:
            clauses.append("e.rel_type = ANY(%s)")
            params.append(rel_type_list)
        if project is not None:
            clauses.append("e.project = %s")
            params.append(project)
        if version_key is not None:
            clauses.append("e.version_key = %s")
            params.append(version_key)

        sql = f"""
SELECT
    n.node_id AS neighbor_node_id,
    n.label AS neighbor_label,
    n.project AS neighbor_project,
    n.version_key AS neighbor_version_key,
    n.content_hash AS neighbor_content_hash,
    n.props AS neighbor_props,
    n.updated_at AS neighbor_updated_at,
    e.edge_id AS edge_edge_id,
    e.src_id AS edge_src_id,
    e.dst_id AS edge_dst_id,
    e.rel_type AS edge_rel_type,
    e.project AS edge_project,
    e.version_key AS edge_version_key,
    e.props AS edge_props,
    e.updated_at AS edge_updated_at
FROM graph_edges e
JOIN graph_nodes n ON {neighbor_join}
WHERE {' AND '.join(clauses)}
"""
        try:
            with self._scope(conn=conn, write=False) as db:
                with db.cursor() as cur:
                    cur.execute(sql, tuple(params))
                    rows = cur.fetchall() or []
        except GraphStoreError:
            raise
        except Exception as exc:
            raise GraphStoreError("pg graph store operation failed") from exc

        nodes: list[dict[str, Any]] = []
        seen: set[str] = set()
        edges: list[dict[str, Any]] = []
        for row in rows:
            if not isinstance(row, Mapping):
                raise GraphStoreError("pg graph store operation failed")
            neighbor_id = row.get("neighbor_node_id")
            if neighbor_id is not None and neighbor_id not in seen:
                seen.add(str(neighbor_id))
                nodes.append(
                    {
                        "node_id": row.get("neighbor_node_id"),
                        "label": row.get("neighbor_label"),
                        "project": row.get("neighbor_project"),
                        "version_key": row.get("neighbor_version_key"),
                        "content_hash": row.get("neighbor_content_hash"),
                        "props": row.get("neighbor_props"),
                        "updated_at": row.get("neighbor_updated_at"),
                    }
                )
            if row.get("edge_edge_id") is not None or row.get("edge_src_id") is not None:
                edges.append(
                    {
                        "edge_id": row.get("edge_edge_id"),
                        "src_id": row.get("edge_src_id"),
                        "dst_id": row.get("edge_dst_id"),
                        "rel_type": row.get("edge_rel_type"),
                        "project": row.get("edge_project"),
                        "version_key": row.get("edge_version_key"),
                        "props": row.get("edge_props"),
                        "updated_at": row.get("edge_updated_at"),
                    }
                )
        return {"nodes": nodes, "edges": edges}

    def session_neighbors(
        self,
        session_node_id: str,
        *,
        project: str | None,
        version_key: str | None,
        rel_types: Sequence[str] | str | None = None,
        allow_unversioned: bool = False,
        conn: Any | None = None,
    ) -> dict[str, list[dict[str, Any]]]:
        """Return the one-hop neighbourhood of a session node (both ways)."""

        return self.neighbors(
            session_node_id,
            project=project,
            version_key=version_key,
            rel_types=rel_types,
            direction="both",
            allow_unversioned=allow_unversioned,
            conn=conn,
        )

    def count_nodes_by_label(
        self,
        *,
        project: str | None,
        version_key: str | None,
        allow_unversioned: bool = False,
        conn: Any | None = None,
    ) -> dict[str, int]:
        """Return per-label node counts for one (project, version_key) scope.

        Both scope arguments are required. ``allow_unversioned=True`` is the
        only way to count unscoped (``None``) or unversioned (``''``) rows.
        Row-shape and count conversion failures are fail-closed
        ``GraphStoreError`` instances, never silently skipped rows.
        """

        _validate_scope(project, version_key, allow_unversioned)
        clauses: list[str] = []
        params: list[Any] = []
        if project is not None:
            clauses.append("project = %s")
            params.append(project)
        if version_key is not None:
            clauses.append("version_key = %s")
            params.append(version_key)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        sql = f"SELECT label, COUNT(*)::int AS count FROM graph_nodes {where} GROUP BY label ORDER BY label"
        try:
            with self._scope(conn=conn, write=False) as db:
                with db.cursor() as cur:
                    cur.execute(sql, tuple(params))
                    rows = cur.fetchall() or []
            counts: dict[str, int] = {}
            for row in rows:
                if not isinstance(row, Mapping):
                    raise GraphStoreError("pg graph store operation failed")
                label = row.get("label")
                if label is None:
                    raise GraphStoreError("pg graph store operation failed")
                counts[str(label)] = int(row.get("count"))
        except GraphStoreError:
            raise
        except Exception as exc:
            raise GraphStoreError("pg graph store operation failed") from exc
        return counts
