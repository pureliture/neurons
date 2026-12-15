"""Audit + gated apply layer over the legacy -> versioned Pi migration executor.

``pi_version_migration`` is all-or-nothing: any provenance failure or a
mixed-version legacy set refuses the whole project with an exception. This
module adds the operator-facing layer on top of it:

* ``audit_pi_legacy_project`` — read-only per-project report. It never raises
  for provenance problems; instead it records closed-set reason codes. It
  reports legacy PG row counts, Neo4j node counts split by ``version_key``
  possession, whether PG/graph provenance is verifiable at all, and the basis
  for the expected version assignment (the distinct legacy operation
  ``version_key`` distribution). Only counts and hashes are emitted.
* ``migrate_pi_legacy_project`` — ``dry_run=True`` by default. Apply runs the
  existing executor pipeline (single PG copy transaction, idempotent graph
  backfill, registry row published last) only when the audit disposition is
  ``migratable``; unverifiable or mixed-version projects are skipped with
  reason codes and zero writes. Legacy rows are never deleted or mutated.
  A pre-state record (fingerprints + counts before any write) is returned so
  the caller can drive ``rollback_pi_legacy_project`` with it.
* ``rollback_pi_legacy_project`` — delegates to the fingerprint-gated
  ``rollback_pi_migration``. Per that executor's contract, rollback is
  refused once the registry row is published (versioned writers may already
  be active); it removes only the versioned copies/backfilled properties.

The store protocol is duck-typed (``PgVectorStore``/``PiCheckpointStore`` and
``PiNeo4jStore`` satisfy it, as do the in-memory fakes in the unit tests):

* ``legacy_pi_counts(project) -> dict[str, int]``
* ``pi_versioned_counts(project) -> {"registry": {...}, "tables": {...}}``
* ``legacy_pi_provenance_inventory(project) -> dict``
* ``legacy_pi_node_counts(project) -> dict[str, dict[str, int]]``
* ``legacy_graph_provenance_inventory(pg, project) -> dict``
"""

from __future__ import annotations

from typing import Any, Callable, Mapping

from ..public_safe_util import ensure_public_safe
from .pi_checkpoint_store import _pi_require_text
from .pi_version_migration import migrate_pi_project, rollback_pi_migration

# Ordered (substring, base-code) pairs matched against the closed set of
# provenance error messages emitted by the two inventory validators.
_REASON_CODE_TABLE = (
    ("lease is still active", "legacy_lease_active"),
    ("no committed receipt", "legacy_output_missing_receipt"),
    ("receipt provenance is unavailable", "legacy_receipt_provenance_unavailable"),
    ("output provenance is ambiguous", "legacy_output_provenance_ambiguous"),
    ("supersession", "legacy_supersession_malformed"),
    ("projection identity is ambiguous", "legacy_projection_identity_ambiguous"),
    ("projection payload mismatch", "graph_projection_payload_mismatch"),
    ("support identity is ambiguous", "support_identity_ambiguous"),
    ("support provenance is ambiguous", "support_provenance_ambiguous"),
    ("dispute provenance is unavailable", "dispute_provenance_unavailable"),
    ("missing support provenance", "receipt_missing_support"),
    ("unpromoted", "graph_unpromoted_receipt"),
    ("graph operation", "graph_operation_provenance_unavailable"),
    ("operation provenance mismatch", "graph_operation_provenance_mismatch"),
    ("owner provenance unavailable", "graph_owner_provenance_unavailable"),
    ("fact provenance mismatch", "graph_fact_provenance_mismatch"),
    ("entity provenance mismatch", "graph_entity_provenance_mismatch"),
    ("changed during inventory", "graph_inventory_changed"),
)


def _provenance_reason_code(source: str, exc: Exception) -> str:
    message = str(exc)
    code = "provenance_unavailable"
    for needle, candidate in _REASON_CODE_TABLE:
        if needle in message:
            code = candidate
            break
    if code.startswith(("legacy_", "graph_")):
        return code
    return f"{'legacy' if source == 'pg' else 'graph'}_{code}"


def audit_pi_legacy_project(pg: Any, graph: Any, project: str) -> dict[str, Any]:
    """Read-only legacy migration audit for one project; never writes.

    Provenance failures are reported as reason codes instead of raised, so a
    project that ``register_pi_project_version`` refused can be inspected
    before any apply is attempted.
    """

    project = _pi_require_text(project, "project")
    pg_counts = dict(pg.legacy_pi_counts(project) or {})
    versioned = dict(pg.pi_versioned_counts(project) or {})
    registry = dict(versioned.get("registry") or {})
    node_counts = dict(graph.legacy_pi_node_counts(project) or {})

    reason_codes: list[str] = []
    pg_verifiable = False
    graph_verifiable: bool | None = None
    pg_fingerprint = ""
    graph_fingerprint = ""
    operation_count = 0
    support_count = 0
    version_distribution: dict[str, int] = {}
    try:
        legacy = pg.legacy_pi_provenance_inventory(project)
    except Exception as exc:  # audit reports, never raises, on provenance
        reason_codes.append(_provenance_reason_code("pg", exc))
    else:
        pg_verifiable = True
        operations = list(legacy.get("operations") or [])
        operation_count = len(operations)
        support_count = len(legacy.get("supports") or [])
        pg_fingerprint = str(legacy.get("fingerprint") or "")
        for operation in operations:
            version_key = str(operation.get("version_key") or "")
            version_distribution[version_key] = version_distribution.get(version_key, 0) + 1

    expected_version_key = ""
    if pg_verifiable:
        if operation_count == 0:
            reason_codes.append("no_legacy_operations")
        elif len(version_distribution) != 1:
            reason_codes.append("version_not_homogeneous")
        else:
            expected_version_key = next(iter(version_distribution))
        try:
            graph_inventory = graph.legacy_graph_provenance_inventory(pg, project)
            graph_verifiable = True
            graph_fingerprint = str(graph_inventory.get("fingerprint") or "")
        except Exception as exc:  # audit reports, never raises, on provenance
            graph_verifiable = False
            reason_codes.append(_provenance_reason_code("graph", exc))

    registered = bool(registry.get("registered"))
    already_migrated = bool(
        registered
        and pg_verifiable
        and graph_verifiable
        and expected_version_key
        and str(registry.get("active_version_key") or "") == expected_version_key
        and str(registry.get("write_version_key") or "") == expected_version_key
        and int(registry.get("generation") or 0) == 1
        and str(registry.get("transition_state") or "") == "stable"
    )
    if registered and not already_migrated and pg_verifiable:
        reason_codes.append("registry_conflict")
    if already_migrated:
        disposition = "already_migrated"
        reason_codes = []
    elif reason_codes:
        disposition = "blocked"
    else:
        disposition = "migratable"

    legacy_tables = (
        "pi_session_leases", "pi_extraction_outputs", "pi_window_operations", "pi_fact_supports",
    )
    legacy_pg_counts = {table: int(pg_counts.get(table) or 0) for table in legacy_tables}
    legacy_pg_counts["active_leases"] = int(pg_counts.get("active_leases") or 0)
    legacy_pg_counts["total_rows"] = sum(legacy_pg_counts[table] for table in legacy_tables)

    totals = {"total": 0, "with_version_key": 0, "without_version_key": 0}
    graph_node_counts: dict[str, Any] = {}
    for label, counts in sorted(node_counts.items()):
        entry = {
            "total": int(counts.get("total") or 0),
            "with_version_key": int(counts.get("with_version_key") or 0),
            "without_version_key": int(counts.get("without_version_key") or 0),
        }
        graph_node_counts[label] = entry
        for key in totals:
            totals[key] += entry[key]
    graph_node_counts["totals"] = totals

    report = {
        "project": project,
        "disposition": disposition,
        "reason_codes": sorted(set(reason_codes)),
        "legacy_pg_counts": legacy_pg_counts,
        "legacy_graph_node_counts": graph_node_counts,
        "provenance": {
            "pg_verifiable": pg_verifiable,
            "graph_verifiable": graph_verifiable,
            "pg_fingerprint": pg_fingerprint,
            "graph_fingerprint": graph_fingerprint,
            "operations": operation_count,
            "supports": support_count,
        },
        "version_distribution": version_distribution,
        "expected_version_key": expected_version_key,
        "expected_version_basis": (
            "single_distinct_legacy_operation_version" if expected_version_key else "not_assignable"
        ),
        "versioned_lane": {
            "registered": registered,
            "active_version_key": str(registry.get("active_version_key") or ""),
            "write_version_key": str(registry.get("write_version_key") or ""),
            "generation": int(registry.get("generation") or 0),
            "transition_state": str(registry.get("transition_state") or ""),
            "tables": {str(k): int(v or 0) for k, v in dict(versioned.get("tables") or {}).items()},
        },
    }
    ensure_public_safe(report, "pi_legacy_project_audit")
    return report


def _pre_state_record(audit: Mapping[str, Any]) -> dict[str, Any]:
    provenance = dict(audit.get("provenance") or {})
    return {
        "legacy_fingerprint": str(provenance.get("pg_fingerprint") or ""),
        "graph_fingerprint": str(provenance.get("graph_fingerprint") or ""),
        "legacy_pg_total_rows": int(dict(audit.get("legacy_pg_counts") or {}).get("total_rows") or 0),
        "legacy_graph_node_total": int(
            dict(dict(audit.get("legacy_graph_node_counts") or {}).get("totals") or {}).get("total") or 0
        ),
        "registered_before": bool(dict(audit.get("versioned_lane") or {}).get("registered")),
    }


def migrate_pi_legacy_project(
    pg: Any,
    graph: Any,
    project: str,
    *,
    dry_run: bool = True,
    execute_pipeline: Callable[[Any, Any, str], Mapping[str, Any]] | None = None,
) -> dict[str, Any]:
    """Audit-gated legacy migration; dry-run unless ``dry_run=False``.

    Apply delegates to the existing executor (``migrate_pi_project``) only
    when the audit disposition is ``migratable``. Blocked projects are
    skipped with their audit reason codes and zero writes — no partial
    registration, no deletion, legacy rows untouched either way. Re-running
    after a completed migration reports ``already_migrated`` without writes;
    re-running after a crash between copy and registry publication is still
    ``migratable`` and the executor's byte-identical retry converges it.

    ``execute_pipeline`` is the test seam for fake stores; production uses
    ``migrate_pi_project``.
    """

    project = _pi_require_text(project, "project")
    audit = audit_pi_legacy_project(pg, graph, project)
    pre_state = _pre_state_record(audit)
    base = {
        "project": project,
        "disposition": audit["disposition"],
        "reason_codes": audit["reason_codes"],
        "pre_state": pre_state,
        "audit": audit,
    }
    if dry_run:
        return {**base, "status": "dry_run", "writes": "none"}
    if audit["disposition"] == "already_migrated":
        return {**base, "status": "already_migrated", "writes": "none"}
    if audit["disposition"] != "migratable":
        return {**base, "status": "skipped", "writes": "none"}

    pipeline = execute_pipeline or migrate_pi_project
    result = dict(pipeline(pg, graph, project) or {})
    execution = dict(result.get("execute") or result)
    execution_record = {
        "version_key": str(execution.get("version_key") or result.get("version_key") or ""),
        "generation": int(execution.get("generation") or result.get("generation") or 0),
        "legacy_fingerprint": str(execution.get("legacy_fingerprint") or ""),
        "graph_pre_fingerprint": str(execution.get("graph_pre_fingerprint") or ""),
        "graph_post_fingerprint": str(execution.get("graph_post_fingerprint") or ""),
        "pg_versioned_fingerprint": str(execution.get("pg_versioned_fingerprint") or ""),
    }
    report = {
        **base,
        "status": "migrated",
        "writes": "versioned_copy+graph_backfill+registry",
        "execution": execution_record,
        "rollback_record": {**pre_state, **execution_record},
    }
    ensure_public_safe(report, "pi_legacy_project_migration")
    return report


def rollback_pi_legacy_project(
    pg: Any,
    graph: Any,
    project: str,
    *,
    execution: Mapping[str, Any] | None = None,
    rollback_pipeline: Callable[..., Mapping[str, Any]] | None = None,
) -> dict[str, Any]:
    """Roll back a pre-registry migration attempt under fingerprint gates.

    Records the current audit pre-state before delegating to
    ``rollback_pi_migration``. That executor refuses once the registry row
    exists, so a fully published migration cannot be rolled back here —
    post-publication, versioned writers may already depend on the copy.
    Legacy data is never touched.
    """

    project = _pi_require_text(project, "project")
    pre_state = _pre_state_record(audit_pi_legacy_project(pg, graph, project))
    pipeline = rollback_pipeline or rollback_pi_migration
    result = dict(pipeline(pg, graph, project, execution) or {})
    report = {
        "project": project,
        "status": "rolled_back",
        "pre_state": pre_state,
        "rollback": result,
    }
    ensure_public_safe(report, "pi_legacy_project_rollback")
    return report
