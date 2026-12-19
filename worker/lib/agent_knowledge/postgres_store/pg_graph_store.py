"""PostgreSQL graph storage for the Pi session-fact graph and ontology episodes.

The W1/W2 batch and migration surfaces remain a spike. ``upsert_episode()``
is the scoped OntologyEpisode projection write, separate from Pi's derived
semantic graph: a DSN commits the root and all derived nodes/edges in one
transaction, while an injected connection is caller-owned and never committed.
Conventions mirror ``PgVectorStore``: no process-local mode, and failures are
fail-closed without DSN, raw row text or parameter values in the message.
"""

from __future__ import annotations

from contextlib import contextmanager
from pathlib import Path
import json
import re
import time
from typing import TYPE_CHECKING, Any, Iterator, Mapping, Sequence

from ..public_safe_util import hash_payload
from .graph_migrate_from_neo4j import compute_node_id

if TYPE_CHECKING:
    from agent_knowledge.llm_brain_core.graph import UpsertEpisodeResult
    from agent_knowledge.llm_brain_core.models import OntologyEpisode

_PG_CONNECT_ATTEMPTS = 3
_PG_CONNECT_BACKOFF_SECONDS = (0.1, 0.3)
_DIRECTIONS = ("out", "in", "both")
_VERSION_KEY_RE = re.compile(r"^sha256:[0-9a-f]{64}$")


class GraphStoreError(RuntimeError):
    """Fail-closed PG graph store error; messages never carry raw values."""


class GraphNodeIdentityConflictError(GraphStoreError):
    """A node_id was reused under a different identity; no raw values leak."""

    def __init__(self, *_args: Any, **_kwargs: Any) -> None:
        super().__init__("pg graph node identity conflict")


def _props_text(props: Any) -> str:
    """Serialize JSONB props to JSON text for a ``%s::jsonb`` parameter."""

    if props is None:
        return "{}"
    if isinstance(props, Mapping):
        try:
            return json.dumps(dict(props), ensure_ascii=False)
        except (TypeError, ValueError) as exc:
            raise GraphStoreError("pg graph store operation failed") from exc
    if isinstance(props, str):
        return props
    raise GraphStoreError("pg graph store operation failed")


def _require_non_empty_str(value: Any, field_name: str) -> str:
    """Return ``value`` only when it is a non-blank string."""

    if not (isinstance(value, str) and value.strip() != ""):
        raise ValueError(f"{field_name} must be a non-empty string")
    return value


def _validate_write_version_key(version_key: Any) -> str:
    """Require the strict operational SHA-256 version_key form."""

    if not (isinstance(version_key, str) and _VERSION_KEY_RE.match(version_key)):
        raise ValueError("version_key must match sha256:<64hex>")
    return version_key


def _validate_scope(project: str | None, version_key: str | None, allow_unversioned: bool) -> None:
    """Validate scoped-read inputs; project/version_key are always present.

    ``allow_unversioned=True`` only widens the accepted version_key form to
    include the migration-staging empty-string sentinel; it never permits a
    missing/blank project or a ``None`` version_key.
    """

    _require_non_empty_str(project, "project")
    if version_key is None:
        raise ValueError("version_key must not be None")
    if allow_unversioned:
        if not (
            isinstance(version_key, str)
            and (version_key == "" or bool(_VERSION_KEY_RE.match(version_key)))
        ):
            raise ValueError("version_key must match sha256:<64hex> or be empty")
        return
    _validate_write_version_key(version_key)


def _validate_admin_scope(project: str | None, version_key: str | None) -> None:
    """Validate optional-scope admin reads; ``None`` means no filter.

    Unscoped/partial-scope reads are deliberately separated from the scoped
    graph APIs: a supplied project must still be non-blank and a supplied
    version_key must be the strict SHA-256 form or the staging sentinel.
    """

    if project is not None:
        _require_non_empty_str(project, "project")
    if version_key is not None:
        if not (
            isinstance(version_key, str)
            and (version_key == "" or bool(_VERSION_KEY_RE.match(version_key)))
        ):
            raise ValueError("version_key must match sha256:<64hex> or be empty")


_UPSERT_NODE_SQL = """
INSERT INTO graph_nodes (node_id, label, project, version_key, content_hash, props)
VALUES (%s, %s, %s, %s, %s, %s::jsonb)
ON CONFLICT (node_id) DO UPDATE SET
    content_hash = EXCLUDED.content_hash,
    props = EXCLUDED.props,
    updated_at = NOW()
WHERE graph_nodes.label = EXCLUDED.label
  AND graph_nodes.project = EXCLUDED.project
  AND graph_nodes.version_key = EXCLUDED.version_key
RETURNING node_id
"""

_UPSERT_NODES_BATCH_SQL = """
INSERT INTO graph_nodes (node_id, label, project, version_key, content_hash, props)
SELECT u.node_id, u.label, u.project, u.version_key, u.content_hash, u.props::jsonb
FROM unnest(
    %s::text[], %s::text[], %s::text[], %s::text[], %s::text[], %s::text[]
) AS u(node_id, label, project, version_key, content_hash, props)
ON CONFLICT (node_id) DO UPDATE SET
    content_hash = EXCLUDED.content_hash,
    props = EXCLUDED.props,
    updated_at = NOW()
WHERE graph_nodes.label = EXCLUDED.label
  AND graph_nodes.project = EXCLUDED.project
  AND graph_nodes.version_key = EXCLUDED.version_key
RETURNING node_id
"""

_UPSERT_EDGE_SQL = """
INSERT INTO graph_edges (src_id, dst_id, rel_type, project, version_key, props)
VALUES (%s, %s, %s, %s, %s, %s::jsonb)
ON CONFLICT (src_id, rel_type, dst_id, project, version_key) DO UPDATE SET
    props = EXCLUDED.props,
    updated_at = NOW()
"""

_INSERT_EPISODE_ROOT_SQL = """
INSERT INTO graph_nodes (node_id, label, project, version_key, content_hash, props)
VALUES (%s, %s, %s, %s, %s, %s::jsonb)
ON CONFLICT (node_id) DO NOTHING
RETURNING node_id
"""

_SELECT_EPISODE_ROOT_SQL = """
SELECT content_hash FROM graph_nodes
WHERE node_id = %s AND label = %s AND project = %s AND version_key = %s
FOR SHARE
"""

# ILIKE over jsonb text keeps this readable without an expression index.
# The same per-term coverage the caller scores in memory orders the rows,
# so the LIMIT cut keeps the best candidates instead of arbitrary node_ids.
_SEARCH_NODES_SQL = """
SELECT node_id, label, project, version_key, props
FROM graph_nodes
WHERE project = %s
  AND version_key = %s
  AND (label ILIKE ANY(%s) OR props::text ILIKE ANY(%s))
ORDER BY (
    SELECT COUNT(*)::int
    FROM unnest(%s::text[]) AS terms(pattern)
    WHERE label ILIKE terms.pattern
       OR props::text ILIKE terms.pattern
) DESC, node_id
LIMIT %s
"""

_COUNT_NODES_BY_VERSION_KEY_SQL = """
SELECT version_key, COUNT(*)::int AS count
FROM graph_nodes
WHERE project = %s
GROUP BY version_key
ORDER BY version_key
"""

_EMBEDDING_NODES_SQL = """
SELECT node_id, label, project, version_key, props
FROM graph_nodes
WHERE project = %s AND version_key = %s AND label = ANY(%s::text[])
ORDER BY node_id
LIMIT %s
"""

_RANK_EMBEDDING_NODES_SQL = """
SELECT ordinal, score
FROM (
    SELECT ordinal, 1 - (value::vector <=> %s::vector) AS score
    FROM unnest(%s::text[]) WITH ORDINALITY AS candidates(value, ordinal)
) AS scored
WHERE score > 0
ORDER BY score DESC, ordinal
LIMIT %s
"""

_EDGES_BETWEEN_NODES_SQL = """
SELECT src_id, dst_id, rel_type
FROM graph_edges
WHERE project = %s AND version_key = %s
  AND src_id = ANY(%s::text[]) AND dst_id = ANY(%s::text[])
ORDER BY src_id, dst_id, rel_type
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
        the identity columns (``label``/``project``/``version_key``) of the
        existing row are never overwritten. A reused ``node_id`` with a
        different identity is rejected instead of silently re-pointed.
        """

        node_id = _require_non_empty_str(node_id, "node_id")
        label = _require_non_empty_str(label, "label")
        project = _require_non_empty_str(project, "project")
        version_key = _validate_write_version_key(version_key)
        params = (node_id, label, project, version_key, content_hash, _props_text(props))
        try:
            with self._scope(conn=conn, write=conn is None and self.connection is None) as db:
                with db.cursor() as cur:
                    cur.execute(_UPSERT_NODE_SQL, params)
                    if cur.fetchone() is None:
                        raise GraphNodeIdentityConflictError("pg graph node identity conflict")
        except GraphNodeIdentityConflictError:
            raise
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

        src_id = _require_non_empty_str(src_id, "src_id")
        dst_id = _require_non_empty_str(dst_id, "dst_id")
        rel_type = _require_non_empty_str(rel_type, "rel_type")
        project = _require_non_empty_str(project, "project")
        version_key = _validate_write_version_key(version_key)
        params = (src_id, dst_id, rel_type, project, version_key, _props_text(props))
        try:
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
        """Bulk-upsert nodes via one scoped unnest statement; empty is a no-op.

        Rows sharing a ``node_id`` must carry the same identity; duplicate
        rows with an identical identity are folded to the last row so the
        ``ON CONFLICT`` clause never sees the same key twice.
        """

        rows = list(rows or [])
        if not rows:
            return 0
        validated: list[tuple[str, str, str, str, str | None, str]] = []
        for row in rows:
            validated.append(
                (
                    _require_non_empty_str(row["node_id"], "node_id"),
                    _require_non_empty_str(row["label"], "label"),
                    _require_non_empty_str(row["project"], "project"),
                    _validate_write_version_key(row["version_key"]),
                    row.get("content_hash"),
                    _props_text(row.get("props")),
                )
            )

        identity_by_node: dict[str, tuple[str, str, str]] = {}
        for node_id, label, project, version_key, _content_hash, _props in validated:
            identity = (label, project, version_key)
            if node_id in identity_by_node and identity_by_node[node_id] != identity:
                raise GraphNodeIdentityConflictError("pg graph node identity conflict")
            identity_by_node[node_id] = identity

        deduped: dict[str, tuple[str, str, str, str, str | None, str]] = {}
        for item in validated:
            deduped[item[0]] = item
        node_ids = [item[0] for item in deduped.values()]
        labels = [item[1] for item in deduped.values()]
        projects = [item[2] for item in deduped.values()]
        version_keys = [item[3] for item in deduped.values()]
        content_hashes = [item[4] for item in deduped.values()]
        props_texts = [item[5] for item in deduped.values()]
        params = (node_ids, labels, projects, version_keys, content_hashes, props_texts)
        try:
            with self._scope(conn=conn, write=conn is None and self.connection is None) as db:
                with db.cursor() as cur:
                    cur.execute(_UPSERT_NODES_BATCH_SQL, params)
                    returned = cur.fetchall() or []
                    # Raise while the scope is still open so an owned connection
                    # rolls back instead of committing a partial batch.
                    if len(returned) != len(deduped):
                        raise GraphNodeIdentityConflictError("pg graph node identity conflict")
        except GraphNodeIdentityConflictError:
            raise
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
        params = []
        for row in rows:
            params.append(
                (
                    _require_non_empty_str(row["src_id"], "src_id"),
                    _require_non_empty_str(row["dst_id"], "dst_id"),
                    _require_non_empty_str(row["rel_type"], "rel_type"),
                    _require_non_empty_str(row["project"], "project"),
                    _validate_write_version_key(row["version_key"]),
                    _props_text(row.get("props")),
                )
            )
        try:
            with self._scope(conn=conn, write=conn is None and self.connection is None) as db:
                with db.cursor() as cur:
                    cur.executemany(_UPSERT_EDGE_SQL, params)
        except GraphStoreError:
            raise
        except Exception as exc:
            raise GraphStoreError("pg graph store operation failed") from exc
        return len(rows)

    def upsert_episode(self, episode: OntologyEpisode) -> UpsertEpisodeResult:
        """Write an ontology episode root and its derived graph projection."""

        project = _require_non_empty_str(episode.payload.get("project"), "project")
        brain_id = episode.payload.get("brain_id")
        if brain_id and brain_id != f"/project/{project}":
            raise ValueError("episode brain_id must match payload project")
        if "version_key" in episode.payload:
            version_key = _validate_write_version_key(episode.payload["version_key"])
        else:
            version_key = hash_payload(
                ["ontology-episode-v1", episode.ontology_version, episode.extractor_version]
            )

        root_label = "OntologyEpisode"
        root_id = compute_node_id(root_label, project, version_key, episode.episode_id)
        root_props = episode.to_dict()
        root_params = (
            root_id,
            root_label,
            project,
            version_key,
            episode.content_hash,
            _props_text(root_props),
        )

        nodes: list[dict[str, Any]] = []
        edges: list[dict[str, Any]] = []

        def add_target(
            label: str, natural_key: str, rel_type: str, props: dict[str, str]
        ) -> None:
            natural_key = _require_non_empty_str(natural_key, "projection target")
            target_id = compute_node_id(label, project, version_key, natural_key)
            nodes.append(
                {
                    "node_id": target_id,
                    "label": label,
                    "project": project,
                    "version_key": version_key,
                    "props": props,
                }
            )
            edges.append(
                {
                    "src_id": root_id,
                    "dst_id": target_id,
                    "rel_type": rel_type,
                    "project": project,
                    "version_key": version_key,
                }
            )

        add_target(
            "ProjectionEntity",
            hash_payload([episode.entity_type, episode.natural_id]),
            "DESCRIBES",
            {"entity_type": episode.entity_type, "natural_id": episode.natural_id},
        )
        for ref in dict.fromkeys(episode.source_ref_ids):
            add_target("ProjectionSourceRef", ref, "REFERENCES", {"source_ref_id": ref})
        for source_event_id in dict.fromkeys(episode.source_event_ids):
            add_target(
                "ProjectionSourceEvent",
                source_event_id,
                "DERIVED_FROM",
                {"source_event_id": source_event_id},
            )
        nodes.sort(key=lambda row: row["node_id"])
        edges.sort(key=lambda row: (row["src_id"], row["rel_type"], row["dst_id"]))

        try:
            with self.transaction() as conn:
                if getattr(conn, "autocommit", False):
                    raise ValueError("injected connection must not be autocommit")
                with conn.cursor() as cur:
                    cur.execute(_INSERT_EPISODE_ROOT_SQL, root_params)
                    if cur.fetchone() is None:
                        cur.execute(
                            _SELECT_EPISODE_ROOT_SQL,
                            (root_id, root_label, project, version_key),
                        )
                        existing = cur.fetchone()
                        if existing is None:
                            raise GraphNodeIdentityConflictError(
                                "pg graph node identity conflict"
                            )
                        if isinstance(existing, Mapping):
                            existing_hash = existing.get("content_hash")
                        else:
                            existing_hash = existing[0]
                        if existing_hash != episode.content_hash:
                            raise GraphNodeIdentityConflictError(
                                "pg graph node identity conflict"
                            )
                        return "duplicate"
                self.upsert_nodes_batch(nodes, conn=conn)
                self.upsert_edges_batch(edges, conn=conn)
        except GraphStoreError:
            raise
        except Exception as exc:
            raise GraphStoreError("pg graph store operation failed") from exc
        return "inserted"

    # -- reads ------------------------------------------------------------

    def search_nodes(
        self,
        terms: Sequence[str],
        *,
        project: str,
        version_key: str,
        limit: int = 50,
        conn: Any | None = None,
    ) -> list[dict[str, Any]]:
        """Scoped keyword candidates from ``graph_nodes`` (label or props).

        ``terms`` are literal lower-case tokens: the caller builds the
        ``%term%`` patterns, so no expression index or full-text config is
        needed. Rows from another scope are rejected rather than returned.
        """

        _validate_scope(project, version_key, allow_unversioned=False)
        wanted = [str(term) for term in terms if str(term or "").strip()]
        if not wanted:
            return []
        patterns = [f"%{term}%" for term in wanted]
        bounded = max(1, min(int(limit), 200))
        try:
            with self._scope(conn=conn, write=False) as db:
                with db.cursor() as cur:
                    cur.execute(
                        _SEARCH_NODES_SQL,
                        (project, version_key, patterns, patterns, patterns, bounded),
                    )
                    rows = cur.fetchall() or []
            result: list[dict[str, Any]] = []
            for row in rows:
                if isinstance(row, Mapping):
                    item = dict(row)
                else:
                    item = dict(
                        zip(
                            ("node_id", "label", "project", "version_key", "props"),
                            row,
                        )
                    )
                if item.get("project") != project or item.get("version_key") != version_key:
                    raise GraphNodeIdentityConflictError("pg graph node identity conflict")
                result.append(
                    {
                        "node_id": item.get("node_id"),
                        "label": item.get("label"),
                        "project": item.get("project"),
                        "version_key": item.get("version_key"),
                        "props": item.get("props"),
                    }
                )
            return result
        except GraphStoreError:
            raise
        except Exception as exc:
            raise GraphStoreError("pg graph store operation failed") from exc

    def _read_rows(
        self,
        sql: str,
        params: Sequence[Any],
        columns: Sequence[str],
        *,
        conn: Any | None,
    ) -> list[dict[str, Any]]:
        """읽기 결과를 고정 컬럼 mapping으로 변환하고 오류를 내용 없이 감싼다."""
        try:
            with self._scope(conn=conn, write=False) as db:
                with db.cursor() as cur:
                    cur.execute(sql, params)
                    return [
                        dict(row) if isinstance(row, Mapping) else dict(zip(columns, row))
                        for row in (cur.fetchall() or [])
                    ]
        except Exception:
            raise GraphStoreError("pg graph store operation failed") from None

    def embedding_nodes(
        self,
        *,
        project: str,
        version_key: str,
        labels: Sequence[str],
        limit: int,
        conn: Any | None = None,
    ) -> list[dict[str, Any]]:
        """embedding 후보가 되는 scoped semantic node를 결정론적 순서로 읽는다."""
        _validate_scope(project, version_key, allow_unversioned=False)
        rows = self._read_rows(
            _EMBEDDING_NODES_SQL,
            (project, version_key, list(labels), max(1, min(int(limit), 513))),
            ("node_id", "label", "project", "version_key", "props"),
            conn=conn,
        )
        if any(row.get("project") != project or row.get("version_key") != version_key for row in rows):
            raise GraphNodeIdentityConflictError()
        return rows

    def rank_embeddings(
        self,
        query_vector: Sequence[float],
        vectors: Sequence[Sequence[float]],
        *,
        limit: int,
        conn: Any | None = None,
    ) -> list[dict[str, Any]]:
        """그래프 identity 없이 transient vector argument만 pgvector로 순위화한다."""
        if not vectors:
            return []
        # Adapter supplies finite, nonzero normalized vectors. No graph identity enters pgvector ranking.
        return self._read_rows(
            _RANK_EMBEDDING_NODES_SQL,
            (
                json.dumps(query_vector, allow_nan=False),
                [json.dumps(vector, allow_nan=False) for vector in vectors],
                limit,
            ),
            ("ordinal", "score"),
            conn=conn,
        )

    def edges_between_nodes(
        self,
        node_ids: Sequence[str],
        *,
        project: str,
        version_key: str,
        conn: Any | None = None,
    ) -> list[dict[str, Any]]:
        """반환된 scoped node 집합 내부의 edge만 결정론적 순서로 읽는다."""
        _validate_scope(project, version_key, allow_unversioned=False)
        if not node_ids:
            return []
        ids = list(node_ids)
        return self._read_rows(
            _EDGES_BETWEEN_NODES_SQL,
            (project, version_key, ids, ids),
            ("src_id", "dst_id", "rel_type"),
            conn=conn,
        )

    def _query_neighbors(
        self,
        node_id: str,
        *,
        project: str | None,
        version_key: str | None,
        rel_types: Sequence[str] | str | None = None,
        direction: str = "out",
        anchor_label: str | None = None,
        conn: Any | None = None,
    ) -> dict[str, list[dict[str, Any]]]:
        """Build and execute the shared scope-equal one-hop neighbour query."""

        if direction not in _DIRECTIONS:
            raise ValueError("direction must be 'out', 'in', or 'both'")
        _require_non_empty_str(node_id, "node_id")
        if anchor_label is not None:
            _require_non_empty_str(anchor_label, "anchor_label")
        if isinstance(rel_types, str):
            rel_type_list: list[str] | None = [rel_types]
        elif rel_types is None:
            rel_type_list = None
        else:
            rel_type_list = [str(item) for item in rel_types] or None

        branches = ("out", "in") if direction == "both" else (direction,)
        selects: list[str] = []
        params: list[Any] = []
        for branch in branches:
            anchor_col = "e.src_id" if branch == "out" else "e.dst_id"
            neighbor_col = "e.dst_id" if branch == "out" else "e.src_id"
            anchor_conditions = [
                f"anchor.node_id = {anchor_col}",
                "anchor.project = e.project",
                "anchor.version_key = e.version_key",
            ]
            branch_params: list[Any] = []
            if anchor_label is not None:
                anchor_conditions.append("anchor.label = %s")
                branch_params.append(anchor_label)
            neighbor_conditions = (
                f"n.node_id = {neighbor_col} AND n.project = e.project "
                "AND n.version_key = e.version_key"
            )
            clauses = [f"{anchor_col} = %s"]
            branch_params.append(node_id)
            if rel_type_list is not None:
                clauses.append("e.rel_type = ANY(%s)")
                branch_params.append(rel_type_list)
            if project is not None:
                clauses.append("e.project = %s")
                branch_params.append(project)
            if version_key is not None:
                clauses.append("e.version_key = %s")
                branch_params.append(version_key)
            selects.append(
                f"""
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
JOIN graph_nodes anchor ON {' AND '.join(anchor_conditions)}
JOIN graph_nodes n ON {neighbor_conditions}
WHERE {' AND '.join(clauses)}
"""
            )
            params.extend(branch_params)
        sql = " UNION ALL ".join(selects)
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
        seen_nodes: set[str] = set()
        edges: list[dict[str, Any]] = []
        seen_edges: set[tuple[Any, ...]] = set()
        for row in rows:
            if not isinstance(row, Mapping):
                raise GraphStoreError("pg graph store operation failed")
            neighbor_id = row.get("neighbor_node_id")
            if neighbor_id is not None and str(neighbor_id) not in seen_nodes:
                seen_nodes.add(str(neighbor_id))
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
                edge_id = row.get("edge_edge_id")
                if edge_id is not None:
                    edge_key: tuple[Any, ...] = ("edge_id", str(edge_id))
                else:
                    edge_key = (
                        "natural",
                        row.get("edge_src_id"),
                        row.get("edge_rel_type"),
                        row.get("edge_dst_id"),
                        row.get("edge_project"),
                        row.get("edge_version_key"),
                    )
                if edge_key not in seen_edges:
                    seen_edges.add(edge_key)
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

    def neighbors(
        self,
        node_id: str,
        *,
        project: str | None,
        version_key: str | None,
        rel_types: Sequence[str] | str | None = None,
        direction: str = "out",
        anchor_label: str | None = None,
        allow_unversioned: bool = False,
        conn: Any | None = None,
    ) -> dict[str, list[dict[str, Any]]]:
        """Return one-hop ``{"nodes": [...], "edges": [...]}`` around a node.

        ``direction`` is ``'out'``, ``'in'`` or ``'both'``. Both the anchor
        and the neighbour join on ``(project, version_key)`` equality with
        the edge. ``allow_unversioned=True`` only permits the staging
        empty-string version_key; it never drops the project requirement.
        """

        _validate_scope(project, version_key, allow_unversioned)
        return self._query_neighbors(
            node_id,
            project=project,
            version_key=version_key,
            rel_types=rel_types,
            direction=direction,
            anchor_label=anchor_label,
            conn=conn,
        )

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
        """Return the one-hop neighbourhood of a same-scope PiSession node."""

        return self.neighbors(
            session_node_id,
            project=project,
            version_key=version_key,
            rel_types=rel_types,
            direction="both",
            anchor_label="PiSession",
            allow_unversioned=allow_unversioned,
            conn=conn,
        )

    def admin_neighbors(
        self,
        node_id: str,
        *,
        project: str | None = None,
        version_key: str | None = None,
        rel_types: Sequence[str] | str | None = None,
        direction: str = "out",
        anchor_label: str | None = None,
        conn: Any | None = None,
    ) -> dict[str, list[dict[str, Any]]]:
        """Admin/unscoped neighbour read, separated from the scoped API."""

        _validate_admin_scope(project, version_key)
        return self._query_neighbors(
            node_id,
            project=project,
            version_key=version_key,
            rel_types=rel_types,
            direction=direction,
            anchor_label=anchor_label,
            conn=conn,
        )

    def _count_nodes_by_label(
        self,
        project: str | None,
        version_key: str | None,
        conn: Any | None,
    ) -> dict[str, int]:
        """Execute the shared scoped count and map its rows fail-closed."""

        clauses: list[str] = []
        params: list[Any] = []
        if project is not None:
            clauses.append("project = %s")
            params.append(project)
        if version_key is not None:
            clauses.append("version_key = %s")
            params.append(version_key)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        sql = (
            f"SELECT label, COUNT(*)::int AS count FROM graph_nodes {where} "
            "GROUP BY label ORDER BY label"
        )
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

    def count_nodes_by_label(
        self,
        *,
        project: str | None,
        version_key: str | None,
        allow_unversioned: bool = False,
        conn: Any | None = None,
    ) -> dict[str, int]:
        """Return per-label node counts for one required (project, version_key) scope.

        ``allow_unversioned=True`` permits only the staging empty-string
        version_key; it never permits a missing/blank project or a ``None``
        version_key. Use ``admin_count_nodes_by_label`` for unscoped reads.
        """

        _validate_scope(project, version_key, allow_unversioned)
        return self._count_nodes_by_label(project, version_key, conn)

    def count_nodes_by_version_key(
        self,
        *,
        project: str,
        conn: Any | None = None,
    ) -> dict[str, int]:
        """Node counts per version_key inside one project scope.

        Keys are in-process only; callers must reduce them to aggregate
        numbers before anything reaches a report or log.
        """

        _require_non_empty_str(project, "project")
        try:
            with self._scope(conn=conn, write=False) as db:
                with db.cursor() as cur:
                    cur.execute(_COUNT_NODES_BY_VERSION_KEY_SQL, (project,))
                    rows = cur.fetchall() or []
            counts: dict[str, int] = {}
            for row in rows:
                if not isinstance(row, Mapping):
                    raise GraphStoreError("pg graph store operation failed")
                version_key = row.get("version_key")
                if not isinstance(version_key, str) or not version_key:
                    raise GraphStoreError("pg graph store operation failed")
                counts[version_key] = int(row.get("count"))
        except GraphStoreError:
            raise
        except Exception as exc:
            raise GraphStoreError("pg graph store operation failed") from exc
        return counts

    def read_node(
        self,
        node_id: str,
        *,
        project: str,
        version_key: str,
        conn: Any | None = None,
    ) -> dict[str, Any] | None:
        """Read one scoped node's stored state; no row is an explicit ``None``.

        Identity columns are selected alongside props so callers can detect a
        reused node_id instead of silently accepting a foreign scope.
        """

        node_id = _require_non_empty_str(node_id, "node_id")
        _validate_scope(project, version_key, allow_unversioned=False)
        sql = """
SELECT node_id, label, project, version_key, content_hash, props
FROM graph_nodes
WHERE node_id = %s AND project = %s AND version_key = %s
"""
        try:
            with self._scope(conn=conn) as db:
                with db.cursor() as cur:
                    cur.execute(sql, (node_id, project, version_key))
                    row = cur.fetchone()
            if row is None:
                return None
            if isinstance(row, Mapping):
                result = dict(row)
            else:
                result = {
                    "node_id": row[0], "label": row[1], "project": row[2],
                    "version_key": row[3], "content_hash": row[4], "props": row[5],
                }
            if (result.get("project") != project or result.get("version_key") != version_key):
                raise GraphNodeIdentityConflictError("pg graph node identity conflict")
            props = result.get("props")
            if isinstance(props, str):
                try:
                    result["props"] = json.loads(props)
                except (TypeError, ValueError) as exc:
                    raise GraphStoreError("pg graph store operation failed") from exc
            return result
        except GraphStoreError:
            raise
        except Exception as exc:
            raise GraphStoreError("pg graph store operation failed") from exc

    def admin_count_nodes_by_label(
        self,
        *,
        project: str | None = None,
        version_key: str | None = None,
        conn: Any | None = None,
    ) -> dict[str, int]:
        """Admin/unscoped label counts, separated from the scoped API."""

        _validate_admin_scope(project, version_key)
        return self._count_nodes_by_label(project, version_key, conn)
