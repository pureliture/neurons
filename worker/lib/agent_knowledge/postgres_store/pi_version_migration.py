"""Non-destructive legacy -> versioned Pi migration executor.

The executor copies a quiesced legacy project's PG rows into the versioned
tables and backfills ``version_key``/``generation`` properties onto the derived
Neo4j projection. It never mutates legacy tables or graph structure: the PG
copy is INSERT-only into versioned tables, and the graph backfill only adds
properties. The registry row is written last, inside the same transaction that
re-verifies the versioned runtime read path, so a crash anywhere before that
commit leaves the runtime fail-closed and every step idempotently re-runnable.

Phases:

* ``inventory_pi_migration`` — read-only validation of both stores.
* ``execute_pi_migration`` — one PG transaction copying rows behind a writer
  fence (``LOCK TABLE ... IN SHARE ROW EXCLUSIVE MODE`` on all four legacy
  tables, which transitively fences every legacy write path because each of
  them row-lock-writes ``pi_session_leases`` first), then per-label idempotent
  Neo4j property backfill.
* ``verify_pi_migration`` — re-runs both inventories and compares fingerprints.
* ``commit_pi_migration`` — inserts the registry row and verifies the real
  runtime read path (support verification plus adapter recall) inside one
  transaction, so the registry only becomes durable when reads work. The
  all-project legacy fence is re-acquired only for the final fingerprint
  recheck, and versioned tables are never locked: versioned writers require
  the registry row, so publication itself is the fence for the versioned
  lane and other projects' writers progress independently.
* ``rollback_pi_migration`` — removes the versioned copies and the backfilled
  properties only when every byte still matches the expected fingerprints and
  no registry row exists. Legacy data is never touched.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Callable, Mapping, Sequence

from ..public_safe_util import ensure_public_safe, hash_payload, require_sha256
from ..llm_brain_core.neo4j_write_policy import require_neo4j_writes_enabled
from ..llm_brain_core.pi_compact.models import stable_pi_version_key

from .pi_checkpoint_store import (
    _json_value,
    _pi_cursor_dict,
    _pi_require_text,
    _pi_version_output_hash,
    _pi_version_safe_output,
    _pi_window_metadata,
    _row_value,
)

# Labels whose nodes carry version scope in the versioned write path. The
# generation property is only present on PiOperation/PiSession/PiEvent in the
# versioned lane (facts/entities/supports never receive one), so the backfill
# mirrors exactly that shape. Fence nodes are version-independent identity
# fences (their constraint keys have no version column) and are never touched.
_GENERATION_LABELS = frozenset({"PiOperation", "PiSession", "PiEvent"})
_LABEL_ID_FIELDS = {
    "PiOperation": "operation_id",
    "PiFact": "fact_id",
    "PiEntity": "canonical_key",
    "PiSupport": "support_id",
    "PiSession": "session_id_hash",
    "PiEvent": "event_id",
}
# Deterministic label order: fingerprints and reports depend on it.
_BACKFILL_LABELS = ("PiOperation", "PiFact", "PiEntity", "PiSupport", "PiSession", "PiEvent")

_LEGACY_TABLES = ("pi_session_leases", "pi_extraction_outputs", "pi_window_operations", "pi_fact_supports")
_VERSIONED_COPY_TABLES = (
    "pi_version_extraction_outputs",
    "pi_version_window_operations",
    "pi_version_fact_supports",
    "pi_version_session_leases",
)
_VERSIONED_ALL_TABLES = _VERSIONED_COPY_TABLES + ("pi_version_graph_actions", "pi_version_disputes")
_PI_SUPPORT_VERIFY_BATCH_SIZE = (65535 - 9) // 3
_KEY_COLUMNS = {
    "pi_version_extraction_outputs": ("window_id", "operation_id"),
    "pi_version_window_operations": ("window_id", "operation_id"),
    "pi_version_fact_supports": ("support_id",),
    "pi_version_session_leases": ("session_id_hash",),
    "pi_version_graph_actions": ("window_id", "operation_id", "phase"),
    "pi_version_disputes": ("correction_id",),
}


class PiMigrationError(RuntimeError):
    """Migration validation or execution failed; nothing half-committed."""


def _pi_migration_advisory_lock_id(project: str) -> int:
    canonical = json.dumps(["pi-version-migration", project], ensure_ascii=False, separators=(",", ":"))
    digest = hashlib.sha256(canonical.encode("utf-8")).digest()
    return int.from_bytes(digest[:8], byteorder="big", signed=True)


def _lock_pi_migration(cur: Any, project: str) -> None:
    """Serialize migration operations for one project without touching tables.

    The advisory key is derived from the project, so concurrent writers and
    migrations of *other* projects never wait on it. Commit, rollback and
    execute all take this lock first, which is what makes their mutual
    exclusion project-scoped: rollback cannot delete a copy while commit
    publishes it, and a re-execute cannot interleave with either.
    """

    cur.execute("SELECT pg_advisory_xact_lock(%s)", (_pi_migration_advisory_lock_id(project),))


def _fence_legacy_writer_tables(cur: Any) -> None:
    """Block legacy writes in every project until the transaction ends.

    This table-wide fence is the only non-cooperative mechanism that stops
    legacy INSERTs, because row locks cannot cover rows that do not exist yet
    and the legacy write paths predate any advisory-lock participation. The
    contract authorizes it for the execute copy; commit re-acquires it only
    for the final fingerprint recheck so the all-project blocking window is
    one scan instead of the whole verification. Versioned tables are never
    locked: versioned writers require the registry row, so none can exist for
    a project before publication, and rows of other projects never affect the
    project-scoped fingerprints or deletes.
    """

    for table in _LEGACY_TABLES:
        cur.execute(f"LOCK TABLE {table} IN SHARE ROW EXCLUSIVE MODE")


def _execution_fingerprint(execution: Mapping[str, Any], key: str) -> str:
    try:
        return require_sha256(str(execution.get(key) or ""), key)
    except ValueError as exc:
        raise PiMigrationError("pi migration execution fingerprint unavailable") from exc


def _verify_fenced_supports_batched(
    scoped: Any, project: str, triples: Sequence[tuple[str, str, str]], version: str,
) -> set[str]:
    verified: set[str] = set()
    for offset in range(0, len(triples), _PI_SUPPORT_VERIFY_BATCH_SIZE):
        batch = triples[offset:offset + _PI_SUPPORT_VERIFY_BATCH_SIZE]
        verified.update(scoped.verify_fenced_pi_supports(project, batch, version_key=version, generation=1))
    return verified


def _canonical_value(value: Any) -> Any:
    if isinstance(value, datetime):
        instant = value if value.tzinfo is not None else value.replace(tzinfo=timezone.utc)
        return instant.astimezone(timezone.utc).isoformat()
    return value


def _canonical_row(row: Any, columns: Sequence[str]) -> dict[str, Any]:
    return {
        column: _canonical_value(_row_value(row, column, index))
        for index, column in enumerate(columns)
        if column not in ("created_at", "updated_at")
    }


def _canonical_rows(columns: Sequence[str], rows: Sequence[Any], table: str) -> list[dict[str, Any]]:
    keys = _KEY_COLUMNS[table]
    canonical = [_canonical_row(row, columns) for row in rows]
    canonical.sort(key=lambda row: tuple(json.dumps(row.get(key), sort_keys=True) for key in keys))
    return canonical


def _canonical_expected(rows: Sequence[dict[str, Any]], table: str) -> list[dict[str, Any]]:
    keys = _KEY_COLUMNS[table]
    canonical = [{key: _canonical_value(value) for key, value in row.items()} for row in rows]
    canonical.sort(key=lambda row: tuple(json.dumps(row.get(key), sort_keys=True) for key in keys))
    return canonical


def _read_all(cur: Any, table: str, project: str) -> tuple[list[str], list[Any]]:
    cur.execute(f"SELECT * FROM {table} WHERE project=%s", (project,))
    rows = cur.fetchall()
    columns = [desc.name if hasattr(desc, "name") else desc[0] for desc in cur.description]
    return columns, rows


def _versioned_snapshot(conn: Any, project: str) -> dict[str, Any]:
    """Canonical content of every versioned table row for one project."""

    snapshot: dict[str, Any] = {}
    with conn.cursor() as cur:
        for table in _VERSIONED_ALL_TABLES:
            columns, rows = _read_all(cur, table, project)
            snapshot[table] = _canonical_rows(columns, rows, table)
    return snapshot


def _fingerprint_snapshot(project: str, snapshot: Mapping[str, Any]) -> str:
    return hash_payload({"project": project, "tables": snapshot})


def _versioned_fingerprint(conn: Any, project: str) -> tuple[dict[str, Any], str]:
    snapshot = _versioned_snapshot(conn, project)
    return snapshot, _fingerprint_snapshot(project, snapshot)


def _expected_fingerprint(project: str, expected: Mapping[str, list[dict[str, Any]]]) -> str:
    snapshot = {table: _canonical_expected(expected.get(table) or [], table) for table in _VERSIONED_COPY_TABLES}
    snapshot["pi_version_graph_actions"] = []
    snapshot["pi_version_disputes"] = []
    return _fingerprint_snapshot(project, snapshot)


def _recheck_execution_fingerprints(
    pg: Any, graph: Any, project: str, conn: Any, execution: Mapping[str, Any],
) -> None:
    expected_legacy = _execution_fingerprint(execution, "legacy_fingerprint")
    expected_graph = _execution_fingerprint(execution, "graph_post_fingerprint")
    expected_pg = _execution_fingerprint(execution, "pg_versioned_fingerprint")
    legacy = pg.legacy_pi_provenance_inventory(project)
    if legacy["fingerprint"] != expected_legacy:
        raise PiMigrationError("pi legacy provenance changed before registry publication")
    graph_inventory = graph.legacy_graph_provenance_inventory(pg, project)
    if graph_inventory["fingerprint"] != expected_graph:
        raise PiMigrationError("pi graph provenance changed before registry publication")
    _, fingerprint = _versioned_fingerprint(conn, project)
    if fingerprint != expected_pg:
        raise PiMigrationError("pi versioned copy fingerprint mismatch before registry publication")


def _graph_provenance(graph: Any, project: str) -> dict[str, Any]:
    """Per-operation public-safe provenance props from the derived graph."""

    with graph._session() as session:
        rows = list(session.run(
            """MATCH (o:PiOperation {project:$project})
               RETURN o.operation_id AS operation_id, o.provider AS provider,
                      o.source_hash AS source_hash, o.source_locator_hash AS source_locator_hash""",
            project=project,
        ))
    provenance: dict[str, Any] = {}
    for row in rows:
        getter = getattr(row, "get", None)
        read = getter if callable(getter) else lambda key, _row=row: _row[key]
        operation_id = str(read("operation_id") or "")
        if not operation_id:
            raise PiMigrationError("pi migration graph operation identity unavailable")
        provenance[operation_id] = {
            "provider": str(read("provider") or ""),
            "observed_source_revision": str(read("source_hash") or ""),
            "source_locator_hash": str(read("source_locator_hash") or ""),
        }
    return provenance


def _validate_both_stores(pg: Any, graph: Any, project: str) -> tuple[dict[str, Any], dict[str, Any], str]:
    """Run the immutable legacy/graph provenance inventories and derive the version."""

    try:
        legacy = pg.legacy_pi_provenance_inventory(project)
    except Exception as exc:
        raise PiMigrationError("pi legacy PG provenance invalid") from exc
    operations = legacy.get("operations") or []
    versions = {str(item.get("version_key") or "") for item in operations}
    if not operations:
        raise PiMigrationError("pi migration requires at least one operation")
    if len(versions) != 1:
        raise PiMigrationError("pi legacy operations are not version homogeneous")
    version = next(iter(versions))
    try:
        require_sha256(version, "version_key")
    except ValueError as exc:
        raise PiMigrationError("pi legacy version key invalid") from exc
    try:
        graph_inventory = graph.legacy_graph_provenance_inventory(pg, project)
    except Exception as exc:
        raise PiMigrationError("pi legacy graph provenance invalid") from exc
    return legacy, graph_inventory, version


def inventory_pi_migration(pg: Any, graph: Any, project: str) -> dict[str, Any]:
    """Read-only validation of both stores; raises PiMigrationError on refusal."""

    project = _pi_require_text(project, "project")
    legacy, graph_inventory, version = _validate_both_stores(pg, graph, project)
    with pg._scope(write=False) as db:
        with db.cursor() as cur:
            cur.execute("SELECT 1 FROM pi_project_version_registry WHERE project=%s", (project,))
            if cur.fetchone() is not None:
                raise PiMigrationError("pi project version registry already exists")
            for table in _VERSIONED_ALL_TABLES:
                cur.execute(f"SELECT 1 FROM {table} WHERE project=%s LIMIT 1", (project,))
                if cur.fetchone() is not None:
                    raise PiMigrationError("pi versioned lane already holds project rows")
    provenance = _graph_provenance(graph, project)
    report = {
        "project": project,
        "version_key": version,
        "generation": 1,
        "operations": len(legacy.get("operations") or []),
        "supports": len(legacy.get("supports") or []),
        "legacy_fingerprint": legacy["fingerprint"],
        "graph_fingerprint": graph_inventory["fingerprint"],
    }
    ensure_public_safe(report, "pi_migration_inventory")
    report["operation_provenance"] = provenance
    return report


def _copy_transform(conn: Any, project: str, version: str, provenance: Mapping[str, Any]) -> dict[str, Any]:
    """Build the versioned row set from frozen legacy rows inside the copy tx."""

    expected: dict[str, list[dict[str, Any]]] = {table: [] for table in _VERSIONED_COPY_TABLES}
    versions: set[str] = set()
    with conn.cursor() as cur:
        cur.execute(
            """SELECT o.window_id, o.operation_id, o.lease_epoch, o.state, o.cursor_json,
                      o.receipt_json, o.promoted_at, x.session_id_hash, x.lease_epoch AS output_epoch,
                      x.output_json
                 FROM pi_window_operations o
                 JOIN pi_extraction_outputs x
                   ON x.project=o.project AND x.window_id=o.window_id AND x.operation_id=o.operation_id
                WHERE o.project=%s ORDER BY o.window_id, o.operation_id""",
            (project,),
        )
        operations = cur.fetchall()
        support_columns, support_rows = _read_all(cur, "pi_fact_supports", project)
        lease_columns, lease_rows = _read_all(cur, "pi_session_leases", project)

    legacy_supports: dict[str, Any] = {}
    for row in support_rows:
        rowmap = {column: _row_value(row, column, index) for index, column in enumerate(support_columns)}
        sid = str(rowmap.get("support_id") or "")
        if not sid or sid in legacy_supports:
            raise PiMigrationError("pi legacy support identity ambiguous")
        legacy_supports[sid] = rowmap

    fact_support_ids: set[str] = set()
    for row in operations:
        window_id = str(_row_value(row, "window_id", 0) or "")
        operation_id = str(_row_value(row, "operation_id", 1) or "")
        epoch = _row_value(row, "lease_epoch", 2)
        state = str(_row_value(row, "state", 3) or "")
        cursor = _pi_cursor_dict(_row_value(row, "cursor_json", 4))
        receipt = _json_value(_row_value(row, "receipt_json", 5))
        promoted_at = _row_value(row, "promoted_at", 6)
        session_id = str(_row_value(row, "session_id_hash", 7) or "")
        output_epoch = _row_value(row, "output_epoch", 8)
        output_json = _json_value(_row_value(row, "output_json", 9))
        if (type(epoch) is not int or epoch < 1 or output_epoch != epoch or state not in ("committed", "superseded")
                or not isinstance(output_json, Mapping) or not isinstance(receipt, Mapping)):
            raise PiMigrationError("pi legacy receipt shape unavailable")
        superseded = receipt.get("superseded_window_ids")
        if not isinstance(superseded, list):
            raise PiMigrationError("pi legacy supersession shape unavailable")
        rebuilt = _pi_version_safe_output({"project": project, "window_id": window_id}, dict(output_json))
        if rebuilt.get("operation_kind") == "correction":
            raise PiMigrationError("pi legacy correction operations cannot migrate")
        if str(rebuilt.get("operation_id") or "") != operation_id:
            raise PiMigrationError("pi legacy operation identity mismatch")
        derived = stable_pi_version_key(str(rebuilt.get("extractor_version") or ""),
                                        str(rebuilt.get("prompt_version") or ""))
        versions.add(derived)
        if derived != version:
            raise PiMigrationError("pi legacy operations are not version homogeneous")
        graph_props = provenance.get(operation_id) or {}
        window = {
            "project": project,
            "session_id_hash": session_id,
            "window_id": window_id,
            "provider": str(graph_props.get("provider") or ""),
            "observed_source_revision": str(graph_props.get("observed_source_revision") or ""),
            "source_locator_hash": str(graph_props.get("source_locator_hash") or ""),
        }
        metadata = _pi_window_metadata(window, project, session_id, window_id)
        digest = _pi_version_output_hash(rebuilt, metadata, cursor)
        expected["pi_version_extraction_outputs"].append({
            "project": project, "version_key": version, "session_id_hash": session_id,
            "generation": 1, "lease_epoch": epoch, "window_id": window_id, "operation_id": operation_id,
            "window_metadata": metadata, "target_cursor": cursor,
            "output_json": rebuilt, "output_hash": digest,
        })
        expected["pi_version_window_operations"].append({
            "project": project, "version_key": version, "session_id_hash": session_id,
            "generation": 1, "lease_epoch": epoch, "window_id": window_id, "operation_id": operation_id,
            "cursor_json": cursor, "output_hash": digest, "superseded_window_ids": list(superseded),
            "state": state, "promoted_at": promoted_at,
        })
        for support in rebuilt.get("supports") or ():
            support_id = str(support.get("support_id") or "")
            fact_id = str(support.get("fact_id") or "")
            entity_key = str(support.get("entity_key") or "")
            if bool(fact_id) == bool(entity_key):
                raise PiMigrationError("pi version support must name exactly one target")
            legacy_row = legacy_supports.get(support_id)
            entry = {
                "project": project, "support_id": support_id, "version_key": version,
                "session_id_hash": session_id, "generation": 1, "window_id": window_id,
                "operation_id": operation_id, "fact_id": fact_id, "entity_key": entity_key,
                "evidence_json": support.get("evidence"),
                "disputed_at": None, "dispute_correction_id": None, "dispute_reason_code": None,
            }
            if fact_id:
                if legacy_row is None:
                    raise PiMigrationError("pi legacy fact support provenance unavailable")
                entry["disputed_at"] = legacy_row.get("disputed_at")
                entry["dispute_correction_id"] = legacy_row.get("dispute_correction_id")
                entry["dispute_reason_code"] = legacy_row.get("dispute_reason_code")
                fact_support_ids.add(support_id)
            elif legacy_row is not None:
                raise PiMigrationError("pi legacy entity support provenance conflict")
            expected["pi_version_fact_supports"].append(entry)

    if len(versions) != 1:
        raise PiMigrationError("pi legacy operations are not version homogeneous")
    if fact_support_ids != set(legacy_supports):
        raise PiMigrationError("pi legacy support set does not match outputs")

    for row in lease_rows:
        rowmap = {column: _row_value(row, column, index) for index, column in enumerate(lease_columns)}
        expected["pi_version_session_leases"].append({
            "project": project, "version_key": version,
            "session_id_hash": str(rowmap.get("session_id_hash") or ""),
            "generation": 1, "owner": str(rowmap.get("owner") or ""),
            "lease_epoch": rowmap.get("lease_epoch"), "lease_until": rowmap.get("lease_until"),
            "committed_cursor": _json_value(rowmap.get("committed_cursor")),
            "prefix_digest": str(rowmap.get("prefix_digest") or ""),
        })
    return expected


def _insert_or_verify(cur: Any, table: str, rows: list[dict[str, Any]], project: str) -> None:
    """Insert the expected rows, or verify a byte-identical retry already wrote them."""

    cur.execute(f"SELECT * FROM {table} WHERE project=%s", (project,))
    existing_rows = cur.fetchall()
    columns = [desc.name if hasattr(desc, "name") else desc[0] for desc in cur.description]
    existing = _canonical_rows(columns, existing_rows, table)
    wanted = _canonical_expected(rows, table)
    if existing:
        if existing != wanted:
            raise PiMigrationError("pi versioned rows conflict with a prior migration attempt")
        return
    for row in rows:
        names = list(row)
        placeholders = ", ".join(["%s"] * len(names))
        values = [
            json.dumps(value, ensure_ascii=False, separators=(",", ":")) if isinstance(value, (dict, list)) else value
            for value in row.values()
        ]
        cur.execute(
            f"INSERT INTO {table} ({', '.join(names)}) VALUES ({placeholders})",
            tuple(values),
        )


def execute_pi_migration(
    pg: Any, graph: Any, project: str, *, in_transaction_hook: Callable[[], None] | None = None,
) -> dict[str, Any]:
    """Copy PG rows in one fenced transaction, then backfill Neo4j properties.

    ``in_transaction_hook`` runs after the copy writes and read-back verification
    but before commit; raising inside it aborts the transaction. It exists for
    crash-injection and writer-fence verification in disposable tests.
    """

    require_neo4j_writes_enabled()
    project = _pi_require_text(project, "project")
    legacy, graph_inventory, version = _validate_both_stores(pg, graph, project)
    provenance = _graph_provenance(graph, project)
    with pg._scope(write=False) as db:
        with db.cursor() as cur:
            # The registry may legitimately exist in exactly one shape: a fully
            # completed identical migration being re-run. Anything else (wrong
            # version, draining, generation mismatch) refuses before any write.
            cur.execute(
                """SELECT active_version_key, write_version_key, generation, transition_state
                     FROM pi_project_version_registry WHERE project=%s""",
                (project,),
            )
            registry = cur.fetchone()
            if registry is not None:
                if (_row_value(registry, "active_version_key", 0) != version
                        or _row_value(registry, "write_version_key", 1) != version
                        or _row_value(registry, "generation", 2) != 1
                        or _row_value(registry, "transition_state", 3) != "stable"):
                    raise PiMigrationError("pi project registry conflicts with migration")

    with pg.transaction() as conn:
        with conn.cursor() as cur:
            # The advisory lock serializes this copy against rollback/commit of
            # the same project. SHARE ROW EXCLUSIVE then conflicts with ROW
            # EXCLUSIVE: every legacy write path (lease acquire/renew, durable
            # save, receipt commit, promotion marker, dispute) writes or
            # row-locks one of these four tables, so locking all of them in the
            # writers' own order fences the legacy lane during the copy, which
            # is the fence the version-isolation contract authorizes.
            _lock_pi_migration(cur, project)
            _fence_legacy_writer_tables(cur)
            cur.execute(
                "SELECT count(*) FROM pi_session_leases WHERE project=%s AND lease_until > clock_timestamp()",
                (project,),
            )
            if int(_row_value(cur.fetchone(), "count", 0) or 0):
                raise PiMigrationError("pi legacy lease is still active")
        expected = _copy_transform(conn, project, version, provenance)
        with conn.cursor() as cur:
            cur.execute("SELECT count(*) AS n FROM pi_version_graph_actions WHERE project=%s", (project,))
            actions = int(_row_value(cur.fetchone(), "n", 0) or 0)
            cur.execute("SELECT count(*) AS n FROM pi_version_disputes WHERE project=%s", (project,))
            disputes = int(_row_value(cur.fetchone(), "n", 0) or 0)
            if actions or disputes:
                raise PiMigrationError("pi versioned lane already active for project")
            for table in _VERSIONED_COPY_TABLES:
                _insert_or_verify(cur, table, expected[table], project)
        snapshot, fingerprint = _versioned_fingerprint(conn, project)
        for table in _VERSIONED_COPY_TABLES:
            if snapshot[table] != _canonical_expected(expected[table], table):
                raise PiMigrationError("pi versioned copy read-back mismatch")
        if in_transaction_hook is not None:
            in_transaction_hook()

    modified: dict[str, list[str]] = {}
    for label in _BACKFILL_LABELS:
        modified[label] = _backfill_label(graph, project, version, 1, label)
    graph_after = graph.legacy_graph_provenance_inventory(pg, project)

    result = {
        "project": project,
        "version_key": version,
        "generation": 1,
        "legacy_fingerprint": legacy["fingerprint"],
        "graph_pre_fingerprint": graph_inventory["fingerprint"],
        "graph_post_fingerprint": graph_after["fingerprint"],
        "pg_versioned_fingerprint": fingerprint,
        "backfilled": {label: len(ids) for label, ids in modified.items()},
    }
    ensure_public_safe(result, "pi_migration_execute")
    return result


def _backfill_label(graph: Any, project: str, version: str, generation: int, label: str) -> list[str]:
    """Idempotently set version scope on one label; conflict is a hard error."""

    require_neo4j_writes_enabled()
    id_field = _LABEL_ID_FIELDS[label]
    with_generation = label in _GENERATION_LABELS

    def work(tx: Any) -> list[str]:
        conflict = tx.run(
            f"""MATCH (n:{label} {{project:$project}})
                WHERE (n.version_key IS NOT NULL AND n.version_key <> $version)
                   OR (n.generation IS NOT NULL AND n.generation <> $generation)
                RETURN count(n) AS n""",
            project=project, version=version, generation=generation,
        ).single()
        if conflict is not None and int(conflict.get("n") or 0):
            raise PiMigrationError("pi graph nodes carry a conflicting version")
        if with_generation:
            query = f"""MATCH (n:{label} {{project:$project}})
                WHERE n.version_key IS NULL OR n.generation IS NULL
                SET n.version_key=$version, n.generation=$generation
                RETURN n.{id_field} AS id"""
        else:
            query = f"""MATCH (n:{label} {{project:$project}})
                WHERE n.version_key IS NULL
                SET n.version_key=$version
                RETURN n.{id_field} AS id"""
        return sorted(
            str(row.get("id") or "")
            for row in tx.run(query, project=project, version=version, generation=generation)
        )

    with graph._session() as session:
        return list(session.execute_write(work))


def verify_pi_migration(pg: Any, graph: Any, project: str, execution: Mapping[str, Any]) -> dict[str, Any]:
    """Re-run both inventories and compare every fingerprint after execution."""

    project = _pi_require_text(project, "project")
    legacy = pg.legacy_pi_provenance_inventory(project)
    if legacy["fingerprint"] != execution.get("legacy_fingerprint"):
        raise PiMigrationError("pi legacy provenance changed during migration")
    graph_inventory = graph.legacy_graph_provenance_inventory(pg, project)
    if graph_inventory["fingerprint"] != execution.get("graph_post_fingerprint"):
        raise PiMigrationError("pi graph provenance changed after backfill")
    with pg.transaction() as conn:
        _, fingerprint = _versioned_fingerprint(conn, project)
    if fingerprint != execution.get("pg_versioned_fingerprint"):
        raise PiMigrationError("pi versioned copy changed after migration")
    report = {
        "project": project,
        "legacy_fingerprint": legacy["fingerprint"],
        "graph_fingerprint": graph_inventory["fingerprint"],
        "pg_versioned_fingerprint": fingerprint,
        "consistent": True,
    }
    ensure_public_safe(report, "pi_migration_verify")
    return report


def _verify_runtime_reads(conn: Any, graph: Any, project: str, version: str) -> dict[str, int]:
    """Exercise the real versioned read path inside the registry transaction."""

    from ..llm_brain_core.pi_compact.adapter import PiNeo4jGraphMemoryAdapter
    from .pgvector_store import PgVectorStore

    scoped = PgVectorStore(connection=conn)
    with conn.cursor() as cur:
        cur.execute(
            """SELECT s.window_id, s.operation_id, s.support_id, s.fact_id,
                      s.disputed_at IS NOT NULL AS disputed, o.state AS receipt_state
                 FROM pi_version_fact_supports s
                 LEFT JOIN pi_version_window_operations o
                   ON o.project=s.project AND o.version_key=s.version_key
                  AND o.generation=s.generation AND o.session_id_hash=s.session_id_hash
                  AND o.window_id=s.window_id AND o.operation_id=s.operation_id
                WHERE s.project=%s ORDER BY s.support_id""",
            (project,),
        )
        rows = cur.fetchall()
    if any(_row_value(row, "receipt_state", 5) not in ("committed", "superseded") for row in rows):
        raise PiMigrationError("pi versioned support receipt provenance unavailable")
    triples = [
        (str(_row_value(row, "window_id", 0)), str(_row_value(row, "operation_id", 1)),
         str(_row_value(row, "support_id", 2)))
        for row in rows
    ]
    # Only committed receipts are verifiable through the runtime read path:
    # verify_fenced_pi_supports scopes to state='committed'. Superseded
    # receipts keep their supports preserved in the table as history, but they
    # are not part of the live verification expectation.
    committed_undisputed = {
        str(_row_value(row, "support_id", 2))
        for row in rows
        if not bool(_row_value(row, "disputed", 4)) and _row_value(row, "receipt_state", 5) == "committed"
    }
    verified: set[str] = set()
    verified_count = 0
    if triples:
        verified = _verify_fenced_supports_batched(scoped, project, triples, version)
        if verified != committed_undisputed:
            raise PiMigrationError("pi versioned support verification mismatch")
        verified_count = len(verified)
    adapter = PiNeo4jGraphMemoryAdapter(graph, scoped, read_allowlist=(project,))
    result = adapter.search_context(brain_id=project, query="", limit=100)
    if result.status != "available":
        raise PiMigrationError("pi versioned recall is unavailable after migration")
    fact_episodes = [episode for episode in result.episodes if episode.entity_type == "PiFact"]
    event_episodes = [episode for episode in result.episodes if episode.entity_type == "PiTimelineEvent"]
    with graph._session() as session:
        if not fact_episodes:
            current_rows = list(session.run(
                """MATCH (o:PiOperation {project:$project, version_key:$version, status:'PROMOTED'})
                   MATCH (f:PiFact {project:$project, version_key:$version, operation_id:o.operation_id})
                   WHERE f.status='PROMOTED' AND f.currentness IN ['current','conflict']
                   OPTIONAL MATCH (f)<-[:SUPPORTS]-(s:PiSupport)
                   WHERE s.active=true AND s.disputed=false
                   WITH f, collect(DISTINCT s.support_id) AS support_ids
                   RETURN support_ids""",
                project=project,
                version=version,
            ))
            eligible = False
            for row in current_rows:
                support_ids = {str(item) for item in (row.get("support_ids") or ()) if item}
                if support_ids and support_ids <= verified:
                    eligible = True
                    break
            if eligible:
                raise PiMigrationError("pi versioned recall returns no facts")
        event_count = session.run(
            "MATCH (e:PiEvent {project:$project}) WHERE e.status='PROMOTED' RETURN count(e) AS n",
            project=project,
        ).single()
    if event_count is not None and int(event_count.get("n") or 0) and not event_episodes:
        raise PiMigrationError("pi versioned recall returns no timeline events")
    return {"supports_verified": verified_count,
            "fact_episodes": len(fact_episodes), "event_episodes": len(event_episodes)}


def commit_pi_migration(pg: Any, graph: Any, project: str, execution: Mapping[str, Any]) -> dict[str, Any]:
    """Publish the registry row only if the runtime read path verifies in-tx."""

    project = _pi_require_text(project, "project")
    try:
        version = require_sha256(str(execution.get("version_key") or ""), "version_key")
    except ValueError as exc:
        raise PiMigrationError("pi migration execution version unavailable") from exc
    _require_online_identity_indexes(graph)
    with pg.transaction() as conn:
        with conn.cursor() as cur:
            # Project-scoped advisory serialization against rollback/execute.
            # No versioned table lock is taken anywhere in this transaction:
            # versioned writers require the registry row that only this
            # transaction can create, and rows of other projects are invisible
            # to the project-scoped fingerprints.
            _lock_pi_migration(cur, project)
            cur.execute(
                """INSERT INTO pi_project_version_registry
                     (project, active_version_key, write_version_key, generation, transition_state, registry_epoch)
                   VALUES (%s, %s, %s, 1, 'stable', 1) ON CONFLICT (project) DO NOTHING""",
                (project, version, version),
            )
            cur.execute(
                """SELECT active_version_key, write_version_key, generation, transition_state, registry_epoch
                     FROM pi_project_version_registry WHERE project=%s""",
                (project,),
            )
            row = cur.fetchone()
            if (row is None or _row_value(row, "active_version_key", 0) != version
                    or _row_value(row, "write_version_key", 1) != version
                    or _row_value(row, "generation", 2) != 1
                    or _row_value(row, "transition_state", 3) != "stable"):
                raise PiMigrationError("pi project registry conflicts with migration")
        # Runtime verification runs before the legacy fence: it is slow
        # (Neo4j round trips) and does not depend on legacy writes, so it must
        # not extend the all-project blocking window.
        reads = _verify_runtime_reads(conn, graph, project, version)
        with conn.cursor() as cur:
            # The only correctness-critical fence: no legacy write may commit
            # between the final fingerprint recheck and transaction end, or the
            # copy would silently diverge from the published legacy state.
            # Acquiring the fence here keeps the window to one recheck scan.
            _fence_legacy_writer_tables(cur)
        _recheck_execution_fingerprints(pg, graph, project, conn, execution)
    report = {"project": project, "version_key": version, "generation": 1,
              "registry": "registered", **reads}
    ensure_public_safe(report, "pi_migration_commit")
    return report


def rollback_pi_migration(
    pg: Any, graph: Any, project: str, execution: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Remove versioned copies and backfilled properties under fingerprint gates.

    With an execution record the PG gate compares the live versioned rows byte
    for byte against the execute-time fingerprint; without one the expectation
    is recomputed from the current legacy rows, which is strictly stronger
    because any post-copy legacy write also diverges the fingerprint. Either
    way, a registry row, a deviating row, or any versioned graph action /
    dispute refuses the rollback. The gates tolerate an already-empty PG side
    so a retry after a partial failure still converges. Legacy tables are never
    touched. Neo4j stripping removes exactly the properties the backfill adds
    (``version_key`` everywhere, ``generation`` on the three generation
    labels) in one transaction after validating the graph inventory.
    """

    require_neo4j_writes_enabled()
    project = _pi_require_text(project, "project")
    legacy, graph_inventory, derived_version = _validate_both_stores(pg, graph, project)
    if execution is not None:
        version = require_sha256(str(execution.get("version_key") or ""), "version_key")
        if version != derived_version:
            raise PiMigrationError("pi migration execution version mismatch")
        expected_fingerprint = str(execution.get("pg_versioned_fingerprint") or "")
        post = str(execution.get("graph_post_fingerprint") or "")
        if post and graph_inventory["fingerprint"] != post:
            raise PiMigrationError("pi graph provenance changed after backfill")
    else:
        version = derived_version
        provenance = _graph_provenance(graph, project)
        with pg.transaction() as conn:
            expected_rows = _copy_transform(conn, project, version, provenance)
        expected_fingerprint = _expected_fingerprint(project, expected_rows)

    with pg.transaction() as conn:
        with conn.cursor() as cur:
            _lock_pi_migration(cur, project)
            cur.execute("SELECT 1 FROM pi_project_version_registry WHERE project=%s", (project,))
            if cur.fetchone() is not None:
                raise PiMigrationError("pi rollback refused: version registry already exists")
        snapshot, actual_fingerprint = _versioned_fingerprint(conn, project)
        copy_empty = all(not snapshot[table] for table in _VERSIONED_COPY_TABLES)
        lanes_empty = not snapshot["pi_version_graph_actions"] and not snapshot["pi_version_disputes"]
        if not lanes_empty:
            raise PiMigrationError("pi rollback refused: versioned lane activity exists")
        if not copy_empty and actual_fingerprint != expected_fingerprint:
            raise PiMigrationError("pi rollback refused: versioned rows deviate from fingerprint")
        with conn.cursor() as cur:
            for table in _VERSIONED_COPY_TABLES:
                cur.execute(f"DELETE FROM {table} WHERE project=%s", (project,))

    stripped = _strip_backfill(graph, project, version, 1)
    report = {
        "project": project,
        "version_key": version,
        "pg_versioned_rows": "removed" if not copy_empty else "already_empty",
        "graph_properties_stripped": stripped,
        "legacy_fingerprint": legacy["fingerprint"],
        "status": "rolled_back",
    }
    ensure_public_safe(report, "pi_migration_rollback")
    return report


def _strip_backfill(graph: Any, project: str, version: str, generation: int) -> dict[str, int]:
    """Remove backfilled properties in one transaction; conflicts refuse."""

    require_neo4j_writes_enabled()

    def work(tx: Any) -> dict[str, int]:
        for label in _BACKFILL_LABELS:
            conflict = tx.run(
                f"""MATCH (n:{label} {{project:$project}})
                    WHERE n.version_key IS NOT NULL AND n.version_key <> $version
                    RETURN count(n) AS n""",
                project=project, version=version,
            ).single()
            if conflict is not None and int(conflict.get("n") or 0):
                raise PiMigrationError("pi graph nodes carry a conflicting version")
        counts: dict[str, int] = {}
        for label in _BACKFILL_LABELS:
            removable = "n.version_key, n.generation" if label in _GENERATION_LABELS else "n.version_key"
            result = tx.run(
                f"""MATCH (n:{label} {{project:$project}})
                    WHERE n.version_key = $version
                    REMOVE {removable}
                    RETURN count(n) AS n""",
                project=project, version=version, generation=generation,
            ).single()
            counts[label] = int(result.get("n") or 0) if result is not None else 0
        return counts

    with graph._session() as session:
        return dict(session.execute_write(work))


def migrate_pi_project(
    pg: Any, graph: Any, project: str, *, in_transaction_hook: Callable[[], None] | None = None,
) -> dict[str, Any]:
    """Full pipeline: inventory -> execute -> verify -> commit."""

    execution = execute_pi_migration(pg, graph, project, in_transaction_hook=in_transaction_hook)
    verification = verify_pi_migration(pg, graph, project, execution)
    committed = commit_pi_migration(pg, graph, project, execution)
    return {"project": project, "version_key": execution["version_key"], "generation": 1,
            "execute": execution, "verify": verification, "commit": committed, "status": "migrated"}


@dataclass(frozen=True)
class PiIdentityConstraintSpec:
    name: str
    label: str
    properties: tuple[str, ...]
    count_key: str
    cypher: str


def _identity_constraint_spec(
    name: str, label: str, properties: tuple[str, ...], count_key: str,
) -> PiIdentityConstraintSpec:
    props = ", ".join(f"n.{prop}" for prop in properties)
    return PiIdentityConstraintSpec(
        name=name,
        label=label,
        properties=properties,
        count_key=count_key,
        cypher=f"CREATE CONSTRAINT {name} IF NOT EXISTS FOR (n:{label}) REQUIRE ({props}) IS UNIQUE",
    )


# Ordered Fence-4 -> Core-6 composite identity constraints expected by PiNeo4jStore.
PI_IDENTITY_CONSTRAINT_SPECS: tuple[PiIdentityConstraintSpec, ...] = (
    _identity_constraint_spec(
        "pi_operation_fence_identity", "PiOperationFence", ("project", "operation_id"), "operation_fence_count",
    ),
    _identity_constraint_spec(
        "pi_support_fence_identity", "PiSupportFence", ("project", "support_id"), "support_fence_count",
    ),
    _identity_constraint_spec(
        "pi_timeline_fence_identity",
        "PiTimelineFence",
        ("project", "version_key", "session_id_hash"),
        "timeline_fence_count",
    ),
    _identity_constraint_spec(
        "pi_event_fence_identity", "PiEventFence", ("project", "version_key", "event_id"), "event_fence_count",
    ),
    _identity_constraint_spec(
        "pi_operation_identity", "PiOperation", ("project", "operation_id"), "operation_count",
    ),
    _identity_constraint_spec(
        "pi_support_identity", "PiSupport", ("project", "support_id"), "support_count",
    ),
    _identity_constraint_spec(
        "pi_fact_identity", "PiFact", ("project", "version_key", "fact_id"), "fact_count",
    ),
    _identity_constraint_spec(
        "pi_entity_identity", "PiEntity", ("project", "version_key", "canonical_key"), "entity_count",
    ),
    _identity_constraint_spec(
        "pi_session_identity", "PiSession", ("project", "version_key", "session_id_hash"), "session_count",
    ),
    _identity_constraint_spec(
        "pi_event_identity", "PiEvent", ("project", "version_key", "event_id"), "event_count",
    ),
)


def _read_online_identity_index_counts(graph: Any) -> tuple[bool, dict[str, int]]:
    from ..llm_brain_core.pi_compact.neo4j_store import _ONLINE_IDENTITY_INDEXES

    with graph._session() as session:
        row = session.execute_read(lambda tx: tx.run(_ONLINE_IDENTITY_INDEXES).single())
    if row is None:
        return False, {spec.count_key: 0 for spec in PI_IDENTITY_CONSTRAINT_SPECS}
    mapping = row if isinstance(row, Mapping) else dict(row)
    counts = {
        spec.count_key: int(mapping.get(spec.count_key) or 0)
        for spec in PI_IDENTITY_CONSTRAINT_SPECS
    }
    return True, counts


def _require_online_identity_indexes(graph: Any) -> dict[str, int]:
    present, counts = _read_online_identity_index_counts(graph)
    if not present or any(counts[spec.count_key] < 1 for spec in PI_IDENTITY_CONSTRAINT_SPECS):
        raise PiMigrationError("pi identity constraints are not online")
    return counts


def _audit_duplicate_and_null_cyphers(spec: PiIdentityConstraintSpec) -> tuple[str, str]:
    non_null = " AND ".join(f"n.{prop} IS NOT NULL" for prop in spec.properties)
    with_fields = ", ".join(f"n.{prop} AS p_{idx}" for idx, prop in enumerate(spec.properties))
    null_pred = " OR ".join(f"n.{prop} IS NULL" for prop in spec.properties)
    duplicate_cypher = (
        f"MATCH (n:{spec.label}) WHERE {non_null} "
        f"WITH {with_fields}, count(*) AS c WHERE c > 1 "
        "RETURN count(*) AS duplicate_groups, coalesce(sum(c - 1), 0) AS excess_nodes"
    )
    null_cypher = f"MATCH (n:{spec.label}) WHERE {null_pred} RETURN count(n) AS null_key_nodes"
    return duplicate_cypher, null_cypher


def _constraint_matches_spec(constraint: Mapping[str, Any], spec: PiIdentityConstraintSpec) -> bool:
    return (
        constraint.get("type") in ("UNIQUENESS", "NODE_KEY")
        and constraint.get("entityType") == "NODE"
        and list(constraint.get("labelsOrTypes") or ()) == [spec.label]
        and list(constraint.get("properties") or ()) == list(spec.properties)
    )


def _find_spec_constraint(
    constraints: Any, spec: PiIdentityConstraintSpec,
) -> tuple[Mapping[str, Any] | None, bool]:
    """Find the constraint satisfying ``spec`` by definition, not by name.

    Returns ``(constraint, conflict)``. A constraint carrying the spec name
    with a different definition is a conflict (creation under that name
    would be skipped). Otherwise an equivalent constraint under any name
    satisfies the spec; the spec-named one wins when present.
    """

    named: Mapping[str, Any] | None = None
    matching: list[Mapping[str, Any]] = []
    for item in constraints or ():
        if not isinstance(item, Mapping):
            continue
        if str(item.get("name") or "") == spec.name:
            named = item
        if _constraint_matches_spec(item, spec):
            matching.append(item)
    if named is not None and not _constraint_matches_spec(named, spec):
        return None, True
    if named is not None:
        return named, False
    if matching:
        return sorted(matching, key=lambda c: str(c.get("name") or ""))[0], False
    return None, False


def audit_pi_identity_constraints(graph: Any) -> dict[str, Any]:
    """Read-only aggregate audit for composite Pi identity constraints."""

    inventory = graph.identity_schema_inventory()
    inventory_constraints = list(inventory.get("constraints") or ())

    def read_audit(tx: Any) -> tuple[list[dict[str, Any]], int]:
        entries: list[dict[str, Any]] = []
        conflicts = 0
        for spec in PI_IDENTITY_CONSTRAINT_SPECS:
            dup_cypher, null_cypher = _audit_duplicate_and_null_cyphers(spec)
            dup_row = tx.run(dup_cypher).single()
            null_row = tx.run(null_cypher).single()
            duplicate_groups = int(_row_value(dup_row, "duplicate_groups", 0) or 0) if dup_row is not None else 0
            excess_nodes = int(_row_value(dup_row, "excess_nodes", 1) or 0) if dup_row is not None else 0
            null_key_nodes = int(_row_value(null_row, "null_key_nodes", 0) or 0) if null_row is not None else 0
            existing, named_conflict = _find_spec_constraint(inventory_constraints, spec)
            if named_conflict:
                constraint_status = "conflict"
                conflicts += 1
            elif existing is None:
                constraint_status = "missing"
            else:
                constraint_status = "present"
            entries.append(
                {
                    "constraint": spec.name,
                    "label": spec.label,
                    "constraint_status": constraint_status,
                    "duplicate_groups": duplicate_groups,
                    "excess_nodes": excess_nodes,
                    "null_key_nodes": null_key_nodes,
                }
            )
        return entries, conflicts

    with graph._session() as session:
        entries, conflicts = session.execute_read(read_audit)
    _, online_counts = _read_online_identity_index_counts(graph)
    passed = (
        conflicts == 0
        and all(entry["duplicate_groups"] == 0 and entry["null_key_nodes"] == 0 for entry in entries)
    )
    report: dict[str, Any] = {
        "passed": passed,
        "conflicting_constraints": conflicts,
        "schema_fingerprint": inventory["fingerprint"],
        "labels": entries,
        "online_counts": online_counts,
    }
    ensure_public_safe(report, "pi_identity_constraint_audit")
    return report


def _require_no_active_pi_leases(pg: Any) -> None:
    with pg._scope(write=False) as db:
        with db.cursor() as cur:
            cur.execute("SELECT count(*) AS n FROM pi_session_leases WHERE lease_until > clock_timestamp()")
            if int(_row_value(cur.fetchone(), "n", 0) or 0):
                raise PiMigrationError("pi writer fence active lease detected")
            cur.execute("SELECT to_regclass(%s) AS reg", ("pi_version_session_leases",))
            reg_row = cur.fetchone()
            if _row_value(reg_row, "reg", 0) is not None:
                cur.execute(
                    "SELECT count(*) AS n FROM pi_version_session_leases WHERE lease_until > clock_timestamp()"
                )
                if int(_row_value(cur.fetchone(), "n", 0) or 0):
                    raise PiMigrationError("pi writer fence active lease detected")


def _verify_applied_constraints_online(graph: Any) -> tuple[dict[str, int], str]:
    online_counts = _require_online_identity_indexes(graph)
    post_inventory = graph.identity_schema_inventory()
    indexes_by_name = {
        str(item.get("name") or ""): item
        for item in (post_inventory.get("indexes") or ())
        if isinstance(item, Mapping)
    }
    for spec in PI_IDENTITY_CONSTRAINT_SPECS:
        constraint, named_conflict = _find_spec_constraint(
            post_inventory.get("constraints") or (), spec,
        )
        if named_conflict or constraint is None:
            raise PiMigrationError("pi identity constraints are not online")
        owned_index = str(constraint.get("ownedIndex") or "")
        index = indexes_by_name.get(owned_index)
        if index is None or index.get("state") != "ONLINE":
            raise PiMigrationError("pi identity constraints are not online")
    return online_counts, str(post_inventory["fingerprint"])


def apply_pi_identity_constraints(
    graph: Any,
    *,
    pg: Any = None,
    execute: bool = False,
    await_indexes_seconds: int = 120,
) -> dict[str, Any]:
    """Audit and optionally apply the 10 fenced composite Pi identity constraints."""

    if execute:
        require_neo4j_writes_enabled()
    audit = audit_pi_identity_constraints(graph)
    if audit["conflicting_constraints"] > 0:
        raise PiMigrationError("pi identity constraint definition conflict")
    if any(entry["duplicate_groups"] > 0 for entry in audit["labels"]):
        raise PiMigrationError("pi identity audit failed: duplicate composite keys")
    if any(entry["null_key_nodes"] > 0 for entry in audit["labels"]):
        raise PiMigrationError("pi identity audit failed: null identity keys")
    statement_names = [spec.name for spec in PI_IDENTITY_CONSTRAINT_SPECS]
    if not execute:
        report: dict[str, Any] = {
            "status": "dry_run",
            "writes": "none",
            "pre_fingerprint": audit["schema_fingerprint"],
            "audit": audit,
            "statements": statement_names,
        }
        ensure_public_safe(report, "pi_identity_constraint_dry_run")
        return report

    if pg is not None:
        _require_no_active_pi_leases(pg)

    with graph._session() as session:
        for spec in PI_IDENTITY_CONSTRAINT_SPECS:
            session.run(spec.cypher).consume()
        session.run("CALL db.awaitIndexes($timeout)", timeout=int(await_indexes_seconds)).consume()

    online_counts, post_fingerprint = _verify_applied_constraints_online(graph)
    applied_report: dict[str, Any] = {
        "status": "applied",
        "pre_fingerprint": audit["schema_fingerprint"],
        "post_fingerprint": post_fingerprint,
        "audit": audit,
        "online_counts": online_counts,
        "constraints_applied": statement_names,
    }
    ensure_public_safe(applied_report, "pi_identity_constraint_apply")
    return applied_report
