"""Bounded compaction for the redacted RAG ingress delivery payload store.

``delivery_payloads.payload_json`` is a wire envelope kept for replay and
auditing. Its document body dominates the database size, while two read paths
need only a few metadata fields to remain SQL-visible via ``json_extract``:

* ``rag_ingress.temporal_metadata_backfill`` filters by
  ``$.payload.document.metadata.project`` / ``.type`` and ``$.source.*``.
* ``state_db.get_delivery_payload`` / ``correct_procedural_source_hash`` need
  the full body and DECODE through :func:`decode_payload_row`.

Compaction of an aged row therefore keeps a metadata-only JSON stub in
``payload_json`` (so ``json_extract`` and ``json_valid`` still work) and moves
the full envelope into the new ``payload_json_zlib`` BLOB column. Nothing is
lost: :func:`decode_payload_row` restores the exact original envelope.

Envelopes carrying a top-level ``piSourceStream`` wire are excluded from
compaction. The Pi reader (``pi_compact.correction_cli``) selects rows by
``json_type(payload_json, '$.piSourceStream')`` on the inline JSON, which the
stub drops and SQL cannot see inside the zlib BLOB; compacting those rows
would silently remove Pi source evidence from projection inputs. Making the
reader decode every compacted row instead would force a full decompression
scan per run, so exclusion at compaction time is the bounded trade-off.

All operations are bounded and explicit. Importing this module never opens a
database and planning is the default.
"""
from __future__ import annotations

import argparse
import json
import sqlite3
import zlib
from collections.abc import Mapping
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

DEFAULT_RETENTION_DAYS = 14
MIN_RETENTION_DAYS = 1
MAX_RETENTION_DAYS = 365
DEFAULT_BATCH_SIZE = 2000
MAX_BATCH_SIZE = 10000
ZLIB_LEVEL = 6

SCHEMA_VERSION = "rag_ingress_payload_compaction.v1"

# Keys json_extract needs to keep working on the stub. Values are copied
# verbatim from the original envelope; missing keys become empty strings.
_STUB_PATHS = (
    ("project", ("payload", "document", "metadata", "project"), ("source", "project")),
    ("type", ("payload", "document", "metadata", "type"), ("kind",)),
)


def _retention_days(value: str) -> int:
    try:
        days = int(value)
    except (TypeError, ValueError) as exc:
        raise argparse.ArgumentTypeError("retention days must be an integer") from exc
    if not MIN_RETENTION_DAYS <= days <= MAX_RETENTION_DAYS:
        raise argparse.ArgumentTypeError(
            f"retention days must be between {MIN_RETENTION_DAYS} and {MAX_RETENTION_DAYS}")
    return days


def _positive_int(value: str) -> int:
    try:
        result = int(value)
    except (TypeError, ValueError) as exc:
        raise argparse.ArgumentTypeError("must be an integer") from exc
    if result < 1:
        raise argparse.ArgumentTypeError("must be positive")
    return result


def _dig(envelope: Mapping[str, Any], path: tuple[str, ...]) -> Any:
    current: Any = envelope
    for part in path:
        if not isinstance(current, Mapping) or part not in current:
            return ""
        current = current[part]
    return "" if current is None else current


def build_stub(envelope: Mapping[str, Any]) -> str:
    """Metadata-only JSON stub that keeps ``json_extract`` filters working."""
    doc_meta: dict[str, Any] = {}
    source: dict[str, Any] = {}
    for key, primary, fallback in _STUB_PATHS:
        value = _dig(envelope, primary)
        if value in ("", None):
            value = _dig(envelope, fallback)
        if value in ("", None):
            continue
        if primary[0] == "payload":
            doc_meta[key] = value
        else:
            source[key] = value
    stub: dict[str, Any] = {}
    if doc_meta:
        stub["payload"] = {"document": {"metadata": doc_meta}}
    if source:
        stub["source"] = source
    if "kind" in envelope:
        stub["kind"] = envelope["kind"]
    return json.dumps(stub, ensure_ascii=False, separators=(",", ":"))


def decode_payload_row(row: Mapping[str, Any]) -> dict[str, Any] | None:
    """Return the full envelope from a delivery_payloads row.

    Transparently decompresses compacted rows. Works with both sqlite3.Row
    (``row["col"]``) and plain dicts.
    """
    try:
        blob = row["payload_json_zlib"]
    except (KeyError, IndexError):
        blob = None
    if blob:
        try:
            payload = json.loads(zlib.decompress(bytes(blob)).decode("utf-8"))
        except (zlib.error, UnicodeDecodeError, json.JSONDecodeError):
            return None
        return payload if isinstance(payload, dict) else None
    try:
        payload = json.loads(str(row["payload_json"] or ""))
    except json.JSONDecodeError:
        return None
    return payload if isinstance(payload, dict) else None


def ensure_compaction_schema(connection: sqlite3.Connection) -> bool:
    """Add the compression column/index. Returns True when a column was added."""
    columns = {
        str(row[1]) for row in connection.execute("PRAGMA table_info(delivery_payloads)")
    }
    added = False
    if "payload_json_zlib" not in columns:
        connection.execute("ALTER TABLE delivery_payloads "
                           "ADD COLUMN payload_json_zlib BLOB")
        added = True
    connection.execute(
        "CREATE INDEX IF NOT EXISTS idx_delivery_payloads_recorded_at "
        "ON delivery_payloads(recorded_at)")
    return added


def plan(*, db_path: str | Path, retention_days: int = DEFAULT_RETENTION_DAYS,
         batch_size: int = DEFAULT_BATCH_SIZE) -> dict[str, Any]:
    """Read-only inspection: count and measure eligible rows. No writes."""
    path = Path(db_path)
    if not path.exists():
        return {"schema_version": SCHEMA_VERSION, "status": "missing_database",
                "mutation_performed": False}
    cutoff = (datetime.now(timezone.utc) - timedelta(days=retention_days)).isoformat()
    uri = path.resolve().as_uri()
    # WAL-aware read-only open (mirrors RAGIngressStateDB.connect): immutable
    # mode ignores the WAL, so plan would miss rows compact() can see.
    wal_path = path.with_name(path.name + "-wal")
    immutable = "" if wal_path.exists() else "&immutable=1"
    con = sqlite3.connect(f"{uri}?mode=ro{immutable}", uri=True)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA query_only=ON;")
    try:
        cols = {str(r[1]) for r in con.execute("PRAGMA table_info(delivery_payloads)")}
        has_blob = "payload_json_zlib" in cols
        uncompacted = " AND payload_json_zlib IS NULL" if has_blob else ""
        row = con.execute(
            "SELECT count(*) AS n, COALESCE(sum(length(payload_json)), 0) AS bytes "
            "FROM delivery_payloads "
            f"WHERE recorded_at < ?{uncompacted} "
            "AND json_valid(payload_json)=1 "
            "AND json_type(payload_json, '$.piSourceStream') IS NULL", (cutoff,)).fetchone()
        eligible = int(row["n"] or 0)
        raw_bytes = int(row["bytes"] or 0)
        # A small deterministic sample drives the estimate; the full scan
        # over 17GB is intentionally avoided.
        sample = list(con.execute(
            "SELECT payload_json FROM delivery_payloads "
            f"WHERE recorded_at < ?{uncompacted} "
            "AND json_valid(payload_json)=1 "
            "AND json_type(payload_json, '$.piSourceStream') IS NULL "
            "ORDER BY recorded_at LIMIT 200",
            (cutoff,)))
        raw_sample = sum(len(str(r["payload_json"] or "").encode("utf-8")) for r in sample)
        comp_sample = sum(len(zlib.compress(
            str(r["payload_json"] or "").encode("utf-8"), ZLIB_LEVEL)) for r in sample)
        ratio = comp_sample / raw_sample if raw_sample else 1.0
        estimated = int(raw_bytes * ratio)
    finally:
        con.close()
    return {
        "schema_version": SCHEMA_VERSION,
        "status": "planned",
        "retention_days": retention_days,
        "cutoff": cutoff,
        "batch_size": min(batch_size, MAX_BATCH_SIZE),
        "eligible": eligible,
        "eligible_bytes": raw_bytes,
        "estimated_compacted_bytes": estimated,
        "mutation_performed": False,
    }


def compact(*, db_path: str | Path, retention_days: int = DEFAULT_RETENTION_DAYS,
            batch_size: int = DEFAULT_BATCH_SIZE, vacuum: bool = False) -> dict[str, Any]:
    """Compact aged payload rows in bounded batches. Caller controls execution."""
    if not MIN_RETENTION_DAYS <= retention_days <= MAX_RETENTION_DAYS:
        raise ValueError("retention_days_out_of_range")
    path = Path(db_path)
    if not path.exists():
        raise FileNotFoundError("database_missing")
    cutoff = (datetime.now(timezone.utc) - timedelta(days=retention_days)).isoformat()
    bounded = min(max(1, batch_size), MAX_BATCH_SIZE)
    compressed = 0
    freed = 0
    schema_added = False
    vacuumed = False
    vacuum_failed = False
    con = sqlite3.connect(str(path), timeout=30.0)
    con.row_factory = sqlite3.Row
    try:
        con.execute("BEGIN IMMEDIATE")
        schema_added = ensure_compaction_schema(con)
        rows = con.execute(
            "SELECT idempotency_key, payload_json FROM delivery_payloads "
            "WHERE recorded_at < ? AND payload_json_zlib IS NULL "
            "AND json_valid(payload_json)=1 "
            "AND json_type(payload_json, '$.piSourceStream') IS NULL "
            "ORDER BY recorded_at LIMIT ?",
            (cutoff, bounded)).fetchall()
        for row in rows:
            raw = str(row["payload_json"] or "")
            try:
                envelope = json.loads(raw)
            except json.JSONDecodeError:
                continue
            if not isinstance(envelope, dict):
                continue
            blob = zlib.compress(raw.encode("utf-8"), ZLIB_LEVEL)
            stub = build_stub(envelope)
            con.execute(
                "UPDATE delivery_payloads SET payload_json_zlib=?, payload_json=? "
                "WHERE idempotency_key=? AND payload_json_zlib IS NULL",
                (blob, stub, row["idempotency_key"]))
            compressed += 1
            freed += max(0, len(raw.encode("utf-8")) - len(blob) - len(stub.encode("utf-8")))
        con.commit()
        # VACUUM is a separate, optional step after the compaction commit:
        # its failure must not rewrite the committed outcome as unmutated.
        if vacuum:
            try:
                con.execute("VACUUM")
                vacuumed = True
            except Exception:
                vacuum_failed = True
    except Exception:
        con.rollback()
        raise
    finally:
        con.close()
    return {
        "schema_version": SCHEMA_VERSION,
        "status": "applied" if compressed else "idle",
        "retention_days": retention_days,
        "cutoff": cutoff,
        "compacted": compressed,
        "freed_bytes": freed,
        "vacuumed": vacuumed,
        "vacuum_failed": vacuum_failed,
        "mutation_performed": bool(compressed or schema_added),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="neuron-knowledge rag-payload-compaction")
    parser.add_argument("--db", required=True, help="Path to ingest-state.sqlite")
    parser.add_argument("--execute", action="store_true", help="Enable bounded compaction")
    parser.add_argument("--dry-run", action="store_true", help="Read-only planning")
    parser.add_argument("--retention-days", type=_retention_days,
                        default=DEFAULT_RETENTION_DAYS)
    parser.add_argument("--batch-size", type=_positive_int, default=DEFAULT_BATCH_SIZE)
    parser.add_argument("--vacuum", action="store_true",
                        help="Run VACUUM after compaction (needs disk headroom)")
    args = parser.parse_args(argv)

    if args.dry_run or not args.execute:
        report = plan(db_path=args.db, retention_days=args.retention_days,
                      batch_size=args.batch_size)
    else:
        try:
            report = compact(db_path=args.db, retention_days=args.retention_days,
                             batch_size=args.batch_size, vacuum=args.vacuum)
        except Exception as exc:
            report = {"schema_version": SCHEMA_VERSION, "status": "compaction_failed",
                      "error_code": type(exc).__name__, "mutation_performed": False}
    print(json.dumps(report, sort_keys=True))
    status = report.get("status")
    return 1 if isinstance(status, str) and status.endswith("failed") else 0


if __name__ == "__main__":
    raise SystemExit(main())
