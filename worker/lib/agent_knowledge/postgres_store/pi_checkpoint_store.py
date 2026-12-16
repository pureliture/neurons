"""Pi graph checkpoint lane extracted from ``pgvector_store``.

``PgVectorStore`` inherits these methods and re-exports the helpers below, so
existing import paths and public signatures stay unchanged. SQL text, canonical
cursor/lease handling and hash contracts are copied verbatim from the original
module.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import datetime, timezone
import hashlib
import json
import re
from typing import Any, Mapping, Sequence

from ..public_safe_util import ensure_public_safe, hash_payload, require_sha256
from ..llm_brain_core.pi_compact.models import (
    EvidenceRef,
    ExtractionResult,
    ExtractionWindow,
    PiGraphAction,
    SourceCursor,
    WindowLease,
    stable_operation_id,
    stable_pi_version_key,
)
from ..llm_brain_core.pi_compact.slicer import GENESIS_CURSOR_PREFIX_DIGEST


# Shared low-level row/JSON helpers. ``pgvector_store`` imports these back so
# both modules apply exactly the same conversion rules.
def _json_text(value: Any) -> str:
    return json.dumps(value if value is not None else {}, ensure_ascii=False, separators=(",", ":"))


def _json_value(value: Any) -> Any:
    if isinstance(value, (dict, list)):
        return value
    if isinstance(value, str):
        try:
            return json.loads(value)
        except json.JSONDecodeError:
            return {}
    return value if value is not None else {}


def _row_value(row: Any, key: str, index: int, default: Any = None) -> Any:
    if isinstance(row, Mapping):
        return row.get(key, default)
    if hasattr(row, "__len__") and index >= len(row):
        return default
    try:
        return row[index]
    except (IndexError, TypeError):
        return default


_PI_EMPTY_PREFIX_DIGEST = "sha256:" + hashlib.sha256(b"").hexdigest()
_PI_REASON_CODE_RE = re.compile(r"[a-z0-9_]{1,48}")


def _pi_prefix_digest(value: Any, field: str = "prefix_digest") -> str:
    """Map the legacy empty DB marker to the canonical sha256 empty-prefix digest."""
    if value is None or value == "":
        return _PI_EMPTY_PREFIX_DIGEST
    return require_sha256(_pi_require_text(value, field), field)


def _pi_get(value: Any, name: str, default: Any = None) -> Any:
    if isinstance(value, Mapping):
        return value.get(name, default)
    return getattr(value, name, default)


def _pi_require_text(value: Any, field: str) -> str:
    if not isinstance(value, str) or not value:
        raise ValueError(f"PI {field} must be a non-empty string")
    return value


def _pi_nonnegative_int(value: Any, field: str) -> int:
    if isinstance(value, bool):
        raise ValueError(f"PI {field} must be a non-negative integer")
    try:
        result = int(value)
    except (TypeError, ValueError):
        raise ValueError(f"PI {field} must be a non-negative integer") from None
    if result < 0:
        raise ValueError(f"PI {field} must be a non-negative integer")
    return result


def _pi_sequence(value: Any, field: str) -> tuple[Any, ...]:
    if value is None:
        return ()
    if isinstance(value, (list, tuple)):
        return tuple(value)
    raise ValueError(f"PI {field} must be a list or tuple")


def _pi_cursor_from_value(value: Any, prefix_digest: Any = None) -> SourceCursor:
    """Normalize a canonical object, DB jsonb or legacy cursor into SourceCursor."""
    data = _json_value(value) if isinstance(value, str) else value
    ordinal = _pi_nonnegative_int(_pi_get(data, "source_ordinal", 0), "source_ordinal")
    offset = _pi_get(data, "redacted_utf8_offset")
    if offset is None:
        # Pre-canonical rows stored a half-open end instead of a resume offset.
        offset = _pi_get(data, "redacted_utf8_end", 0)
    return SourceCursor(
        source_ordinal=ordinal,
        redacted_utf8_offset=_pi_nonnegative_int(offset, "redacted_utf8_offset"),
        prefix_digest=_pi_prefix_digest(
            prefix_digest if prefix_digest is not None else _pi_get(data, "prefix_digest")
        ),
    )


def _pi_cursor_dict(cursor: Any) -> dict[str, Any]:
    return asdict(_pi_cursor_from_value(cursor))


def _pi_evidence_dict(value: Any) -> dict[str, Any]:
    """Validate through canonical EvidenceRef; never persist quote text."""

    digest = _pi_require_text(_pi_get(value, "quote_sha256"), "quote_sha256")
    if not digest.startswith("sha256:"):
        if not _PI_HASH_RE.fullmatch(digest):
            raise ValueError("PI quote_sha256 must be a sha256 digest")
        digest = "sha256:" + digest
    quality = _pi_require_text(_pi_get(value, "timestamp_quality"), "timestamp_quality")
    if quality not in {"exact_turn_ts", "missing"}:
        raise ValueError("PI timestamp_quality is unsupported")
    observed = _pi_get(value, "observed_at")
    ref = EvidenceRef(
        source_ordinal=_pi_nonnegative_int(_pi_get(value, "source_ordinal"), "source_ordinal"),
        redacted_utf8_start=_pi_nonnegative_int(
            _pi_get(value, "redacted_utf8_start"), "redacted_utf8_start"
        ),
        redacted_utf8_end=_pi_nonnegative_int(
            _pi_get(value, "redacted_utf8_end"), "redacted_utf8_end"
        ),
        quote_sha256=digest,
        observed_at=_pi_require_text(observed, "observed_at")
        if quality == "exact_turn_ts"
        else None,
        timestamp_quality=quality,  # type: ignore[arg-type]
    )
    return asdict(ref)


def pi_support_id(
    project: str,
    window_id: str,
    operation_id: str,
    fact_id: str,
    evidence: Any,
    entity_key: str = "",
) -> str:
    """Mirror pi_compact.neo4j_store.support_id_for (pi_support.v1) for PG writes."""

    ref = _pi_evidence_dict(evidence)
    return hash_payload(
        [
            "pi_support.v1",
            _pi_require_text(project, "project"),
            str(fact_id or ""),
            str(entity_key or ""),
            _pi_require_text(window_id, "window_id"),
            _pi_require_text(operation_id, "operation_id"),
            ref["source_ordinal"],
            ref["redacted_utf8_start"],
            ref["redacted_utf8_end"],
        ]
    )


def _pi_dispute_correction_id(
    project: str,
    version: str,
    generation: int,
    fact_id: str,
    support_ids: Sequence[str],
    reason: str,
) -> str:
    payload = [project, version, generation, fact_id, list(support_ids), reason]
    return "pi-correction:" + hashlib.sha256(
        json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    ).hexdigest()


def _pi_timestamp_text(value: Any, field: str = "lease_until") -> str:
    """Canonical WindowLease stores lease_until as an ISO-8601 string."""
    if isinstance(value, datetime):
        instant = value if value.tzinfo is not None else value.replace(tzinfo=timezone.utc)
        return instant.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
    return _pi_require_text(value, field)


def _pi_row_prefix(row: Any) -> str:
    column = _row_value(row, "prefix_digest", 6)
    if column not in (None, ""):
        return _pi_prefix_digest(column)
    raw_cursor = _row_value(row, "committed_cursor", 5)
    cursor = _json_value(raw_cursor) if isinstance(raw_cursor, str) else raw_cursor
    return _pi_prefix_digest(_pi_get(cursor, "prefix_digest"))


def _pi_lease_from_row(row: Any) -> WindowLease:
    prefix_digest = _pi_row_prefix(row)
    raw_cursor = _row_value(row, "committed_cursor", 5)
    return WindowLease(
        project=_pi_require_text(_row_value(row, "project", 0), "project"),
        session_id_hash=_pi_require_text(_row_value(row, "session_id_hash", 1), "session_id_hash"),
        owner=_pi_require_text(_row_value(row, "owner", 2), "owner"),
        lease_epoch=_pi_nonnegative_int(_row_value(row, "lease_epoch", 3), "lease_epoch"),
        lease_until=_pi_timestamp_text(_row_value(row, "lease_until", 4)),
        committed_cursor=_pi_cursor_from_value(raw_cursor, prefix_digest=prefix_digest),
        prefix_digest=prefix_digest,
    )


def _pi_lease_identity(lease: Any) -> tuple[str, str, str, int]:
    project = _pi_require_text(_pi_get(lease, "project"), "project")
    session = _pi_require_text(_pi_get(lease, "session_id_hash"), "session_id_hash")
    owner = _pi_require_text(_pi_get(lease, "owner"), "owner")
    epoch = _pi_nonnegative_int(_pi_get(lease, "lease_epoch"), "lease_epoch")
    if epoch < 1:
        raise ValueError("PI lease_epoch must be positive")
    return project, session, owner, epoch


def _pi_safe_output(window: ExtractionWindow, result: ExtractionResult) -> dict[str, Any]:
    """Allowlisted, public-safe projection of a model result for durable storage."""

    project = _pi_require_text(_pi_get(window, "project"), "window project")
    window_id = _pi_require_text(_pi_get(window, "window_id"), "window_id")
    operation_id = _pi_require_text(_pi_get(result, "operation_id"), "operation_id")
    if _pi_require_text(_pi_get(result, "window_id"), "result window_id") != window_id:
        raise ValueError("PI extraction result window mismatch")
    output: dict[str, Any] = {
        "operation_id": operation_id,
        "window_id": window_id,
        "extractor_version": _pi_require_text(
            _pi_get(result, "extractor_version"), "extractor_version"
        ),
        "prompt_version": _pi_require_text(_pi_get(result, "prompt_version"), "prompt_version"),
        "operation_kind": _pi_require_text(_pi_get(result, "operation_kind"), "operation_kind"),
        "entities": [],
        "facts": [],
        "supports": [],
    }
    for entity in _pi_sequence(_pi_get(result, "entities"), "entities"):
        refs = [
            _pi_evidence_dict(item)
            for item in _pi_sequence(_pi_get(entity, "evidence"), "entity evidence")
        ]
        entry = {
            name: _pi_get(entity, name)
            for name in ("canonical_key", "name", "entity_type", "summary")
        }
        entry["evidence"] = refs
        ensure_public_safe(entry, "pi_extraction_entity")
        output["entities"].append(entry)
    for fact in _pi_sequence(_pi_get(result, "facts"), "facts"):
        fact_id = _pi_require_text(_pi_get(fact, "fact_id"), "fact_id")
        refs = [
            _pi_evidence_dict(item)
            for item in _pi_sequence(_pi_get(fact, "evidence"), "fact evidence")
        ]
        entry = {
            name: _pi_get(fact, name)
            for name in (
                "fact_id",
                "slot_key",
                "subject_key",
                "predicate",
                "object_value",
                "object_entity_key",
                "fact_text",
                "slot_cardinality",
                "state_change",
                "prior_value_hint",
                "asserted_at",
                "timestamp_quality",
            )
        }
        entry["evidence"] = refs
        support_ids = [
            pi_support_id(project, window_id, operation_id, fact_id, ref) for ref in refs
        ]
        entry["support_ids"] = support_ids
        ensure_public_safe(entry, "pi_extraction_fact")
        output["facts"].append(entry)
        for support_id, ref in zip(support_ids, refs):
            output["supports"].append(
                {"support_id": support_id, "fact_id": fact_id, "evidence": ref}
            )
    ensure_public_safe(output, "pi_extraction_output")
    return output


def _pi_version_safe_output(window: Any, result: Any) -> dict[str, Any]:
    """Include both fact and entity support provenance in the version lane."""
    output = _pi_safe_output(window, result)
    correction_id = str(_pi_get(result, "correction_id") or "")
    if ((output["operation_kind"] == "correction" and not re.fullmatch(r"pi-correction:[0-9a-f]{64}", correction_id))
            or (output["operation_kind"] != "correction" and correction_id)):
        raise ValueError("PI correction identity is invalid")
    output["correction_id"] = correction_id
    if output["operation_id"] != stable_operation_id(output["window_id"], output["extractor_version"], output["prompt_version"], output["operation_kind"], correction_id or None):
        raise ValueError("PI derived operation identity mismatch")
    project = _pi_require_text(_pi_get(window, "project"), "window project")
    for support in output["supports"]:
        support["entity_key"] = ""
    for entity in output["entities"]:
        key = _pi_require_text(entity.get("canonical_key"), "entity canonical_key")
        for evidence in entity["evidence"]:
            output["supports"].append({
                "support_id": pi_support_id(project, output["window_id"], output["operation_id"], "", evidence, key),
                "fact_id": "", "entity_key": key, "evidence": evidence,
            })
    ensure_public_safe(output, "pi_version_extraction_output")
    return output


def _pi_window_metadata(window: Any, project: str, session: str, window_id: str) -> dict[str, str]:
    metadata = {"project": project, "session_id_hash": session, "window_id": window_id,
                "provider": str(_pi_get(window, "provider") or ""),
                "observed_source_revision": str(_pi_get(window, "observed_source_revision") or ""),
                "source_locator_hash": str(_pi_get(window, "source_locator_hash") or "")}
    ensure_public_safe(metadata, "pi_window_metadata")
    return metadata


def _pi_version_output_hash(output: Mapping[str, Any], metadata: Mapping[str, Any], cursor: Mapping[str, Any]) -> str:
    return hashlib.sha256(_json_text({"output": output, "window_metadata": metadata, "target_cursor": cursor}).encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class PiVersionSnapshot:
    project: str
    active_version_key: str
    write_version_key: str
    generation: int
    registry_epoch: int
    transition_state: str = "stable"


class PiTimelineReceiptError(RuntimeError):
    """Fail-closed timeline receipt lookup error with safe count/kind detail."""

    def __init__(
        self,
        message: str = "",
        *,
        detail_kind: str = "",
        expected_count: int | None = None,
        actual_count: int | None = None,
    ) -> None:
        super().__init__(message)
        self.detail_kind = detail_kind
        self.expected_count = expected_count
        self.actual_count = actual_count


class PiExtractionSaveError(RuntimeError):
    """Fail-closed fenced PG extraction save error with safe detail_kind."""

    def __init__(
        self,
        message: str = "",
        *,
        detail_kind: str = "",
        expected_count: int | None = None,
        actual_count: int | None = None,
    ) -> None:
        super().__init__(message)
        self.detail_kind = detail_kind
        self.expected_count = expected_count
        self.actual_count = actual_count


_PI_VERSION_SNAPSHOT_COLUMNS = (
    "active_version_key",
    "write_version_key",
    "generation",
    "transition_state",
    "registry_epoch",
)


class PiVersionSnapshotError(RuntimeError):
    """Fail-closed project version snapshot read error with safe count/kind detail."""

    def __init__(
        self,
        message: str = "",
        *,
        detail_kind: str = "",
        expected_count: int | None = None,
        actual_count: int | None = None,
    ) -> None:
        super().__init__(message)
        self.detail_kind = detail_kind
        self.expected_count = expected_count
        self.actual_count = actual_count


def _classify_missing_timeline_receipt(diag_row: Any) -> tuple[str, int, int]:
    """Map aggregate receipt counts to a closed public-safe detail tuple."""
    if diag_row is None:
        return "timeline_receipt_missing", 1, 0

    def _count(name: str, index: int) -> int:
        raw = _row_value(diag_row, name, index)
        try:
            return max(0, int(raw or 0))
        except (TypeError, ValueError):
            return 0

    scoped_ops = _count("scoped_ops", 0)
    committed_ops = _count("committed_ops", 1)
    promoted_ops = _count("promoted_ops", 2)
    epoch_eligible_promoted_ops = _count("epoch_eligible_promoted_ops", 3)
    other_version_promoted_ops = _count("other_version_promoted_ops", 4)
    if epoch_eligible_promoted_ops > 0:
        return "timeline_receipt_output_join_mismatch", epoch_eligible_promoted_ops, 0
    if promoted_ops > 0:
        return "timeline_receipt_epoch_ahead", promoted_ops, 0
    if committed_ops > 0:
        return "timeline_receipt_unpromoted_only", committed_ops, 0
    if scoped_ops > 0:
        return "timeline_receipt_non_committed_only", scoped_ops, 0
    if other_version_promoted_ops > 0:
        return "timeline_receipt_version_scope_mismatch", other_version_promoted_ops, 0
    return "timeline_receipt_missing", 1, 0


class PiCheckpointStore:
    """Pi graph checkpoint CAS operations mixed into ``PgVectorStore``.

    Every method is a real PostgreSQL CAS; no in-memory store or simulated
    success path exists here.
    """

    def legacy_pi_provenance_inventory(self, project: str) -> dict[str, Any]:
        """레거시 PG provenance를 읽기 전용으로 검증한다. writer fence 증거는 아니다."""
        project = _pi_require_text(project, "project")
        with self._scope(write=False) as db:
            with db.cursor() as cur:
                cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
                cur.execute("""SELECT count(*) AS n FROM pi_session_leases
                                 WHERE project=%s AND lease_until > clock_timestamp()""", (project,))
                if int(_row_value(cur.fetchone(), "n", 0)):
                    raise RuntimeError("PI legacy lease is still active")
                cur.execute("""SELECT count(*) AS n FROM pi_extraction_outputs x
                                 WHERE x.project=%s AND NOT EXISTS (
                                   SELECT 1 FROM pi_window_operations o WHERE o.project=x.project
                                     AND o.window_id=x.window_id AND o.operation_id=x.operation_id)""", (project,))
                if int(_row_value(cur.fetchone(), "n", 0)):
                    raise RuntimeError("PI legacy output has no committed receipt")
                cur.execute("""SELECT o.window_id, o.operation_id, o.lease_epoch, o.state, o.cursor_json,
                                      o.output_hash, o.receipt_json, o.promoted_at,
                                      x.session_id_hash, x.lease_epoch AS output_epoch,
                                      x.output_json, x.output_hash AS stored_hash
                                 FROM pi_window_operations o LEFT JOIN pi_extraction_outputs x
                                   ON x.project=o.project AND x.window_id=o.window_id AND x.operation_id=o.operation_id
                                WHERE o.project=%s ORDER BY o.window_id, o.operation_id""", (project,))
                operations = []
                expected_supports: dict[tuple[str, str, str], tuple[str, dict[str, Any], int]] = {}
                for row in cur.fetchall():
                    window = require_sha256(_row_value(row, "window_id", 0), "window_id")
                    operation = require_sha256(_row_value(row, "operation_id", 1), "operation_id")
                    epoch = _row_value(row, "lease_epoch", 2)
                    state = _row_value(row, "state", 3)
                    cursor = _pi_cursor_dict(_row_value(row, "cursor_json", 4))
                    receipt = _json_value(_row_value(row, "receipt_json", 6))
                    session = require_sha256(_row_value(row, "session_id_hash", 8), "session_id_hash")
                    output = _json_value(_row_value(row, "output_json", 10))
                    if (type(epoch) is not int or epoch < 1 or state not in ("committed", "superseded")
                            or _row_value(row, "output_epoch", 9) != epoch or not isinstance(receipt, Mapping)
                            or not isinstance(output, Mapping) or receipt.get("window_id") != window
                            or receipt.get("operation_id") != operation or receipt.get("lease_epoch") != epoch
                            or _pi_cursor_dict(receipt.get("cursor")) != cursor):
                        raise RuntimeError("PI legacy receipt provenance is unavailable")
                    rebuilt = _pi_safe_output({"project": project, "window_id": window}, output)
                    digest = hashlib.sha256(_json_text(rebuilt).encode("utf-8")).hexdigest()
                    if (rebuilt != output or digest != _row_value(row, "output_hash", 5)
                            or digest != _row_value(row, "stored_hash", 11)
                            or rebuilt["operation_kind"] == "correction"
                            or stable_operation_id(window, rebuilt["extractor_version"], rebuilt["prompt_version"],
                                                   rebuilt["operation_kind"]) != operation):
                        raise RuntimeError("PI legacy output provenance is ambiguous")
                    superseded = receipt.get("superseded_window_ids")
                    if not isinstance(superseded, list) or len(superseded) != len(set(superseded)):
                        raise RuntimeError("PI legacy supersession receipt is malformed")
                    for wid in superseded:
                        require_sha256(wid, "superseded_window_id")
                    for support in rebuilt["supports"]:
                        key = (window, operation, require_sha256(support["support_id"], "support_id"))
                        if key in expected_supports:
                            raise RuntimeError("PI legacy support identity is ambiguous")
                        expected_supports[key] = (support["fact_id"], _pi_evidence_dict(support["evidence"]), epoch)
                    entity_supports = []
                    for entity in rebuilt["entities"]:
                        entity_key = _pi_require_text(entity.get("canonical_key"), "entity canonical_key")
                        for evidence in entity["evidence"]:
                            ref = _pi_evidence_dict(evidence)
                            entity_supports.append({"support_id": pi_support_id(project, window, operation, "", ref, entity_key),
                                                    "entity_key": entity_key, "evidence_hash": hash_payload(ref)})
                    from ..llm_brain_core.pi_compact.neo4j_store import PiNeo4jStore
                    version = stable_pi_version_key(rebuilt["extractor_version"], rebuilt["prompt_version"])
                    graph_payload = PiNeo4jStore._prepare(
                        {"project": project, "session_id_hash": session, "version_key": version,
                         "generation": 1, "lease_epoch": epoch},
                        {"project": project, "session_id_hash": session, "window_id": window}, rebuilt,
                    )
                    fact_projections = {item["fact_id"]: hash_payload(item) for item in graph_payload["facts"]}
                    entity_projections = {item["canonical_key"]: hash_payload(item) for item in graph_payload["entities"]}
                    if (len(fact_projections) != len(graph_payload["facts"])
                            or len(entity_projections) != len(graph_payload["entities"])):
                        raise RuntimeError("PI legacy projection identity is ambiguous")
                    operations.append({"window_id": window, "operation_id": operation, "session_id_hash": session,
                                       "lease_epoch": epoch, "version_key": version,
                                       "state": state, "promoted": _row_value(row, "promoted_at", 7) is not None,
                                       "cursor": cursor, "output_hash": digest,
                                       "fact_ids": [f["fact_id"] for f in rebuilt["facts"]],
                                       "entity_keys": [e["canonical_key"] for e in rebuilt["entities"]],
                                       "fact_projection_hashes": fact_projections,
                                       "entity_projection_hashes": entity_projections,
                                       "entity_supports": entity_supports,
                                       "superseded_window_ids": superseded})
                cur.execute("""SELECT window_id, operation_id, support_id, fact_id, lease_epoch, evidence_json,
                                      disputed_at, dispute_reason_code, dispute_correction_id
                                 FROM pi_fact_supports WHERE project=%s ORDER BY window_id, operation_id, support_id""", (project,))
                support_rows = []
                for row in cur.fetchall():
                    key = (_row_value(row, "window_id", 0), _row_value(row, "operation_id", 1), _row_value(row, "support_id", 2))
                    expected = expected_supports.pop(key, None)
                    if (expected is None or _row_value(row, "fact_id", 3) != expected[0]
                            or _row_value(row, "lease_epoch", 4) != expected[2]
                            or _pi_evidence_dict(_json_value(_row_value(row, "evidence_json", 5))) != expected[1]):
                        raise RuntimeError("PI legacy support provenance is ambiguous")
                    disputed = _row_value(row, "disputed_at", 6) is not None
                    reason = _row_value(row, "dispute_reason_code", 7)
                    correction = _row_value(row, "dispute_correction_id", 8)
                    if disputed and (not isinstance(reason, str) or not _PI_REASON_CODE_RE.fullmatch(reason)
                                     or not isinstance(correction, str) or not correction):
                        raise RuntimeError("PI legacy dispute provenance is unavailable")
                    if correction:
                        ensure_public_safe(correction, "pi_legacy_correction_id")
                    support_rows.append({"window_id": key[0], "operation_id": key[1], "support_id": key[2],
                                         "fact_id": expected[0], "evidence_hash": hash_payload(expected[1]),
                                         "disputed": disputed, "reason_code": reason if disputed else "",
                                         "correction_ref": hash_payload(correction) if disputed else ""})
                if expected_supports:
                    raise RuntimeError("PI legacy receipt is missing support provenance")
                snapshot = {"project": project, "operations": operations, "supports": support_rows}
                ensure_public_safe(snapshot, "pi_legacy_provenance_inventory")
                return {**snapshot, "fingerprint": hash_payload(snapshot)}

    def legacy_pi_counts(self, project: str) -> dict[str, int]:
        """프로젝트별 레거시 PG 행 수를 읽기 전용으로 센다 (값은 반환하지 않는다)."""

        project = _pi_require_text(project, "project")
        tables = ("pi_session_leases", "pi_extraction_outputs", "pi_window_operations", "pi_fact_supports")
        counts: dict[str, int] = {table: 0 for table in tables}
        with self._scope(write=False) as db:
            with db.cursor() as cur:
                for table in tables:
                    cur.execute("SELECT to_regclass(%s)", (table,))
                    found = cur.fetchone()
                    if found is None or _row_value(found, "to_regclass", 0) is None:
                        continue
                    cur.execute(f"SELECT count(*) AS n FROM {table} WHERE project=%s", (project,))
                    counts[table] = int(_row_value(cur.fetchone(), "n", 0) or 0)
                counts["active_leases"] = 0
                if counts["pi_session_leases"]:
                    cur.execute(
                        """SELECT count(*) AS n FROM pi_session_leases
                             WHERE project=%s AND lease_until > clock_timestamp()""",
                        (project,),
                    )
                    counts["active_leases"] = int(_row_value(cur.fetchone(), "n", 0) or 0)
        return counts

    def pi_versioned_counts(self, project: str) -> dict[str, Any]:
        """버전드 레인 행 수와 레지스트리 상태(해시만)를 읽기 전용으로 센다."""

        project = _pi_require_text(project, "project")
        tables = (
            "pi_version_extraction_outputs", "pi_version_window_operations",
            "pi_version_fact_supports", "pi_version_session_leases",
            "pi_version_graph_actions", "pi_version_disputes",
        )
        counts: dict[str, int] = {table: 0 for table in tables}
        registry: dict[str, Any] = {
            "registered": False, "active_version_key": "", "write_version_key": "",
            "generation": 0, "transition_state": "",
        }
        with self._scope(write=False) as db:
            with db.cursor() as cur:
                cur.execute(
                    """SELECT active_version_key, write_version_key, generation, transition_state
                         FROM pi_project_version_registry WHERE project=%s""",
                    (project,),
                )
                row = cur.fetchone()
                if row is not None:
                    registry = {
                        "registered": True,
                        "active_version_key": str(_row_value(row, "active_version_key", 0) or ""),
                        "write_version_key": str(_row_value(row, "write_version_key", 1) or ""),
                        "generation": int(_row_value(row, "generation", 2) or 0),
                        "transition_state": str(_row_value(row, "transition_state", 3) or ""),
                    }
                for table in tables:
                    cur.execute("SELECT to_regclass(%s)", (table,))
                    found = cur.fetchone()
                    if found is None or _row_value(found, "to_regclass", 0) is None:
                        continue
                    cur.execute(f"SELECT count(*) AS n FROM {table} WHERE project=%s", (project,))
                    counts[table] = int(_row_value(cur.fetchone(), "n", 0) or 0)
        return {"registry": registry, "tables": counts}

    def _read_pi_version_snapshot(self, project: str, *, allow_draining: bool) -> PiVersionSnapshot:
        project = _pi_require_text(project, "project")
        with self._scope(write=False) as db:
            with db.cursor() as cur:
                cur.execute(
                    """SELECT active_version_key, write_version_key, generation, transition_state, registry_epoch
                         FROM pi_project_version_registry WHERE project = %s""",
                    (project,),
                )
                row = cur.fetchone()
        if row is None:
            raise PiVersionSnapshotError(
                "PI project version registry unavailable",
                detail_kind="pi_version_snapshot_row_missing",
                expected_count=1,
                actual_count=0,
            )
        if isinstance(row, Mapping):
            present = sum(1 for column in _PI_VERSION_SNAPSHOT_COLUMNS if column in row)
            if present != len(_PI_VERSION_SNAPSHOT_COLUMNS):
                raise PiVersionSnapshotError(
                    "PI project version registry row is invalid",
                    detail_kind="pi_version_snapshot_row_invalid",
                    expected_count=len(_PI_VERSION_SNAPSHOT_COLUMNS),
                    actual_count=present,
                )
        elif isinstance(row, Sequence) and not isinstance(row, (str, bytes, bytearray)):
            if len(row) < len(_PI_VERSION_SNAPSHOT_COLUMNS):
                raise PiVersionSnapshotError(
                    "PI project version registry row is invalid",
                    detail_kind="pi_version_snapshot_row_invalid",
                    expected_count=len(_PI_VERSION_SNAPSHOT_COLUMNS),
                    actual_count=len(row),
                )
        else:
            raise PiVersionSnapshotError(
                "PI project version registry row is invalid",
                detail_kind="pi_version_snapshot_row_invalid",
                expected_count=len(_PI_VERSION_SNAPSHOT_COLUMNS),
                actual_count=0,
            )
        state = _row_value(row, "transition_state", 3)
        if state == "draining" and not allow_draining:
            raise PiVersionSnapshotError(
                "PI project version registry unavailable",
                detail_kind="pi_version_snapshot_state_draining",
                expected_count=1,
                actual_count=1,
            )
        if state != "stable" and not (allow_draining and state == "draining"):
            raise PiVersionSnapshotError(
                "PI project version registry unavailable",
                detail_kind="pi_version_snapshot_state_invalid",
                expected_count=1,
                actual_count=1,
            )
        try:
            active = require_sha256(_row_value(row, "active_version_key", 0), "active_version_key")
            write = require_sha256(_row_value(row, "write_version_key", 1), "write_version_key")
        except ValueError as exc:
            raise PiVersionSnapshotError(
                "PI project version key is invalid",
                detail_kind="pi_version_snapshot_version_key_invalid",
                expected_count=1,
                actual_count=1,
            ) from exc
        generation = _row_value(row, "generation", 2)
        if type(generation) is not int or generation < 1:
            raise PiVersionSnapshotError(
                "PI project version generation is invalid",
                detail_kind="pi_version_snapshot_generation_invalid",
                expected_count=1,
                actual_count=1,
            )
        epoch = _row_value(row, "registry_epoch", 4)
        if type(epoch) is not int or epoch < 1:
            raise PiVersionSnapshotError(
                "PI project version registry epoch is invalid",
                detail_kind="pi_version_snapshot_epoch_invalid",
                expected_count=1,
                actual_count=1,
            )
        return PiVersionSnapshot(project, active, write, generation, epoch, str(state))

    def read_pi_version_snapshot(self, project: str) -> PiVersionSnapshot:
        """Read the registered stable version; absent or draining is unavailable."""
        return self._read_pi_version_snapshot(project, allow_draining=False)

    def read_pi_version_recovery_snapshot(self, project: str) -> PiVersionSnapshot:
        """Read the registered version for recovery while stable or draining."""
        return self._read_pi_version_snapshot(project, allow_draining=True)

    @staticmethod
    def _lock_fenced_pi_lease(cur: Any, lease: Mapping[str, Any]) -> tuple[str, str, str, int, int]:
        project = _pi_require_text(lease.get("project"), "project")
        version = require_sha256(lease.get("version_key"), "version_key")
        session = require_sha256(lease.get("session_id_hash"), "session_id_hash")
        owner = _pi_require_text(lease.get("owner"), "owner")
        generation, epoch = lease.get("generation"), lease.get("lease_epoch")
        if type(generation) is not int or generation < 1 or type(epoch) is not int or epoch < 1:
            raise ValueError("PI generation and lease epoch must be positive integers")
        cur.execute("""SELECT write_version_key, generation, transition_state
                         FROM pi_project_version_registry WHERE project=%s FOR UPDATE""", (project,))
        registry = cur.fetchone()
        if (registry is None or _row_value(registry, "write_version_key", 0) != version
                or _row_value(registry, "generation", 1) != generation
                or _row_value(registry, "transition_state", 2) != "stable"):
            raise RuntimeError("PI write version or generation is unavailable")
        cur.execute("""SELECT committed_cursor FROM pi_version_session_leases
                         WHERE project=%s AND version_key=%s AND session_id_hash=%s
                           AND generation=%s AND owner=%s AND lease_epoch=%s
                           AND lease_until > clock_timestamp() FOR UPDATE""",
                    (project, version, session, generation, owner, epoch))
        row = cur.fetchone()
        if row is None or _pi_cursor_dict(_row_value(row, "committed_cursor", 0)) != _pi_cursor_dict(lease.get("committed_cursor")):
            raise RuntimeError("PI version lease or cursor is stale")
        return project, version, session, generation, epoch

    def load_fenced_pi_extraction(
        self, lease: Mapping[str, Any], window: ExtractionWindow, operation_id: str,
        target_cursor: SourceCursor,
    ) -> tuple[dict[str, Any], str] | None:
        """Load a saved output only when its full scope, bytes and cursor match."""
        operation_id = require_sha256(operation_id, "operation_id")
        window_id = require_sha256(_pi_get(window, "window_id"), "window_id")
        target = _pi_cursor_dict(target_cursor)
        with self._scope(write=True) as db:
            with db.cursor() as cur:
                project, version, session, generation, epoch = self._lock_fenced_pi_lease(cur, lease)
                if _pi_get(window, "project") != project or _pi_get(window, "session_id_hash") != session:
                    raise ValueError("PI output window does not match lease scope")
                cur.execute("""SELECT session_id_hash, generation, lease_epoch, window_metadata,
                                      target_cursor, output_json, output_hash
                                 FROM pi_version_extraction_outputs
                                WHERE project=%s AND version_key=%s AND window_id=%s AND operation_id=%s""",
                            (project, version, window_id, operation_id))
                row = cur.fetchone()
                if row is None:
                    return None
                metadata = _pi_window_metadata(window, project, session, window_id)
                stored_metadata = _json_value(_row_value(row, "window_metadata", 3))
                output = _json_value(_row_value(row, "output_json", 5))
                output_epoch = _row_value(row, "lease_epoch", 2)
                if not isinstance(stored_metadata, Mapping) or not isinstance(stored_metadata.get("observed_source_revision"), str):
                    raise RuntimeError("PI fenced durable output scope is unavailable")
                expected_metadata = {**metadata, "observed_source_revision": stored_metadata["observed_source_revision"]}
                if (not isinstance(output, Mapping) or _row_value(row, "session_id_hash", 0) != session
                        or _row_value(row, "generation", 1) != generation
                        or type(output_epoch) is not int or not 1 <= output_epoch <= epoch
                        or dict(stored_metadata) != expected_metadata
                        or _pi_cursor_dict(_row_value(row, "target_cursor", 4)) != target):
                    raise RuntimeError("PI fenced durable output scope is unavailable")
                rebuilt = _pi_version_safe_output(window, output)
                if (rebuilt != output or rebuilt["operation_id"] != operation_id
                        or stable_pi_version_key(rebuilt["extractor_version"], rebuilt["prompt_version"]) != version
                        or _pi_version_output_hash(rebuilt, expected_metadata, target) != _row_value(row, "output_hash", 6)):
                    raise RuntimeError("PI fenced durable output integrity mismatch")
                if output_epoch != epoch:
                    cur.execute("""UPDATE pi_version_extraction_outputs x SET lease_epoch=%s
                                    WHERE x.project=%s AND x.version_key=%s AND x.session_id_hash=%s
                                      AND x.generation=%s AND x.lease_epoch=%s AND x.window_id=%s AND x.operation_id=%s
                                      AND NOT EXISTS (SELECT 1 FROM pi_version_window_operations o
                                                       WHERE o.project=x.project AND o.version_key=x.version_key
                                                         AND o.window_id=x.window_id AND o.operation_id=x.operation_id)
                                      AND NOT EXISTS (SELECT 1 FROM pi_version_graph_actions a
                                                       WHERE a.project=x.project AND a.version_key=x.version_key
                                                         AND a.window_id=x.window_id AND a.operation_id=x.operation_id)""",
                                (epoch, project, version, session, generation, output_epoch, window_id, operation_id))
                    if cur.rowcount != 1:
                        raise RuntimeError("PI fenced durable output cannot be rebound")
                return rebuilt, stored_metadata["observed_source_revision"]

    def invalidate_fenced_pi_extraction(
        self, lease: Mapping[str, Any], window_id: str, operation_id: str,
    ) -> bool:
        """Delete one uncommitted fenced output so the caller can re-extract.

        Refused (False) when a window operation or graph action receipt
        already references the row: committed work is never rewritten here.
        The caller only invokes this for a saved output its own validation
        rejected (e.g. an empty extraction over candidate tokens).
        """
        window_id = require_sha256(window_id, "window_id")
        operation_id = require_sha256(operation_id, "operation_id")
        with self._scope(write=True) as db:
            with db.cursor() as cur:
                project, version, session, generation, epoch = self._lock_fenced_pi_lease(cur, lease)
                cur.execute("""DELETE FROM pi_version_extraction_outputs x
                                WHERE x.project=%s AND x.version_key=%s AND x.session_id_hash=%s
                                  AND x.generation=%s AND x.lease_epoch<=%s AND x.window_id=%s AND x.operation_id=%s
                                  AND NOT EXISTS (SELECT 1 FROM pi_version_window_operations o
                                                   WHERE o.project=x.project AND o.version_key=x.version_key
                                                     AND o.window_id=x.window_id AND o.operation_id=x.operation_id)
                                  AND NOT EXISTS (SELECT 1 FROM pi_version_graph_actions a
                                                   WHERE a.project=x.project AND a.version_key=x.version_key
                                                     AND a.window_id=x.window_id AND a.operation_id=x.operation_id)""",
                            (project, version, session, generation, epoch, window_id, operation_id))
                return cur.rowcount == 1

    def load_fenced_unpromoted_pi_operations(self, lease: Mapping[str, Any]) -> tuple[dict[str, Any], ...]:
        """Load verified same-generation receipts under the current lease fence."""
        with self._scope(write=True) as db:
            with db.cursor() as cur:
                project, version, session, generation, epoch = self._lock_fenced_pi_lease(cur, lease)
                cur.execute("""SELECT o.window_id, o.operation_id, o.lease_epoch, o.cursor_json,
                                      o.output_hash, x.window_metadata, x.target_cursor, x.output_json,
                                      x.output_hash AS stored_hash, x.lease_epoch AS output_epoch,
                                      o.superseded_window_ids
                                 FROM pi_version_window_operations o
                                 LEFT JOIN pi_version_extraction_outputs x
                                   ON x.project=o.project AND x.version_key=o.version_key
                                  AND x.window_id=o.window_id AND x.operation_id=o.operation_id
                                WHERE o.project=%s AND o.version_key=%s AND o.session_id_hash=%s
                                  AND o.generation=%s AND o.state='committed' AND o.promoted_at IS NULL
                                ORDER BY o.created_at, o.window_id""",
                            (project, version, session, generation))
                entries = []
                for row in cur.fetchall():
                    window_id = _row_value(row, "window_id", 0)
                    operation_id = _row_value(row, "operation_id", 1)
                    metadata = _json_value(_row_value(row, "window_metadata", 5))
                    output = _json_value(_row_value(row, "output_json", 7))
                    if (not isinstance(metadata, Mapping) or not isinstance(output, Mapping)
                            or type(_row_value(row, "lease_epoch", 2)) is not int
                            or not 1 <= _row_value(row, "lease_epoch", 2) <= epoch
                            or _row_value(row, "output_epoch", 9) != _row_value(row, "lease_epoch", 2)
                            or _row_value(row, "output_hash", 4) != _row_value(row, "stored_hash", 8)
                            or _pi_cursor_dict(_row_value(row, "cursor_json", 3)) != _pi_cursor_dict(_row_value(row, "target_cursor", 6))
                            or metadata.get("project") != project or metadata.get("session_id_hash") != session
                            or metadata.get("window_id") != window_id):
                        raise RuntimeError("PI unpromoted receipt requires fenced recovery")
                    rebuilt = _pi_version_safe_output(metadata, output)
                    expected_metadata = _pi_window_metadata(metadata, project, session, window_id)
                    target = _pi_cursor_dict(_row_value(row, "target_cursor", 6))
                    if (dict(metadata) != expected_metadata or rebuilt != output or rebuilt["operation_id"] != operation_id
                            or stable_pi_version_key(rebuilt["extractor_version"], rebuilt["prompt_version"]) != version
                            or _pi_version_output_hash(rebuilt, expected_metadata, target) != _row_value(row, "stored_hash", 8)):
                        raise RuntimeError("PI unpromoted output integrity mismatch")
                    superseded = _json_value(_row_value(row, "superseded_window_ids", 10))
                    if not isinstance(superseded, list):
                        raise RuntimeError("PI unpromoted supersession receipt malformed")
                    entries.append({"window_id": window_id, "operation_id": operation_id,
                                    "lease_epoch": _row_value(row, "lease_epoch", 2), "window": dict(metadata), "result": rebuilt,
                                    "superseded_window_ids": tuple(superseded)})
                return tuple(entries)

    def load_fenced_committed_pi_receipt(
        self, lease: Mapping[str, Any], window_id: str, operation_id: str,
    ) -> dict[str, Any] | None:
        """Load one committed receipt and its verified output, promoted or not.

        Unlike the durable-extraction loader this read never rebinds a lease
        epoch: a committed receipt permanently pins its output, so recovery can
        always read it back through the receipt's own epoch. Returns ``None``
        when no committed receipt exists; anything malformed is a hard error.
        """
        window_id = require_sha256(window_id, "window_id")
        operation_id = require_sha256(operation_id, "operation_id")
        with self._scope(write=True) as db:
            with db.cursor() as cur:
                project, version, session, generation, epoch = self._lock_fenced_pi_lease(cur, lease)
                cur.execute("""SELECT o.lease_epoch, o.promoted_at, o.cursor_json,
                                      o.output_hash, x.window_metadata, x.target_cursor, x.output_json,
                                      x.output_hash AS stored_hash, x.lease_epoch AS output_epoch,
                                      o.superseded_window_ids
                                 FROM pi_version_window_operations o
                                 LEFT JOIN pi_version_extraction_outputs x
                                   ON x.project=o.project AND x.version_key=o.version_key
                                  AND x.window_id=o.window_id AND x.operation_id=o.operation_id
                                WHERE o.project=%s AND o.version_key=%s AND o.session_id_hash=%s
                                  AND o.generation=%s AND o.window_id=%s AND o.operation_id=%s
                                  AND o.state='committed'""",
                            (project, version, session, generation, window_id, operation_id))
                row = cur.fetchone()
                if row is None:
                    return None
                metadata = _json_value(_row_value(row, "window_metadata", 4))
                output = _json_value(_row_value(row, "output_json", 6))
                if (not isinstance(metadata, Mapping) or not isinstance(output, Mapping)
                        or type(_row_value(row, "lease_epoch", 0)) is not int
                        or not 1 <= _row_value(row, "lease_epoch", 0) <= epoch
                        or _row_value(row, "output_epoch", 8) != _row_value(row, "lease_epoch", 0)
                        or _row_value(row, "output_hash", 3) != _row_value(row, "stored_hash", 7)
                        or _pi_cursor_dict(_row_value(row, "cursor_json", 2)) != _pi_cursor_dict(_row_value(row, "target_cursor", 5))
                        or metadata.get("project") != project or metadata.get("session_id_hash") != session
                        or metadata.get("window_id") != window_id):
                    raise RuntimeError("PI committed receipt requires fenced recovery")
                rebuilt = _pi_version_safe_output(metadata, output)
                expected_metadata = _pi_window_metadata(metadata, project, session, window_id)
                target = _pi_cursor_dict(_row_value(row, "target_cursor", 5))
                if (dict(metadata) != expected_metadata or rebuilt != output or rebuilt["operation_id"] != operation_id
                        or stable_pi_version_key(rebuilt["extractor_version"], rebuilt["prompt_version"]) != version
                        or _pi_version_output_hash(rebuilt, expected_metadata, target) != _row_value(row, "stored_hash", 7)):
                    raise RuntimeError("PI committed receipt output integrity mismatch")
                superseded = _json_value(_row_value(row, "superseded_window_ids", 9))
                if not isinstance(superseded, list):
                    raise RuntimeError("PI committed receipt supersession malformed")
                return {"window_id": window_id, "operation_id": operation_id,
                        "lease_epoch": _row_value(row, "lease_epoch", 0), "window": dict(metadata),
                        "result": rebuilt, "superseded_window_ids": tuple(superseded),
                        "promoted": _row_value(row, "promoted_at", 1) is not None}

    def acquire_fenced_pi_lease(
        self, project: str, session_id_hash: str, owner: str, ttl_seconds: int,
        *, version_key: str, generation: int,
    ) -> dict[str, Any] | None:
        """Lock the project registry before acquiring a version-specific lease."""
        project = _pi_require_text(project, "project")
        session = require_sha256(session_id_hash, "session_id_hash")
        owner = _pi_require_text(owner, "owner")
        version = require_sha256(version_key, "version_key")
        if type(generation) is not int or generation < 1:
            raise ValueError("PI generation must be a positive integer")
        ttl = _pi_nonnegative_int(ttl_seconds, "ttl_seconds")
        if generation < 1 or ttl < 1:
            raise ValueError("PI generation and ttl_seconds must be positive")
        cursor = _json_text(_pi_cursor_dict({
            "source_ordinal": 0, "redacted_utf8_offset": 0,
            "prefix_digest": GENESIS_CURSOR_PREFIX_DIGEST,
        }))
        with self._scope(write=True) as db:
            with db.cursor() as cur:
                cur.execute(
                    """SELECT write_version_key, generation, transition_state
                         FROM pi_project_version_registry WHERE project = %s FOR UPDATE""",
                    (project,),
                )
                registry = cur.fetchone()
                if (registry is None or _row_value(registry, "write_version_key", 0) != version
                        or _row_value(registry, "generation", 1) != generation
                        or _row_value(registry, "transition_state", 2) != "stable"):
                    raise RuntimeError("PI write version or generation is unavailable")
                cur.execute("""SELECT 1 FROM pi_version_graph_actions
                                 WHERE project=%s AND version_key=%s AND generation=%s
                                   AND session_id_hash=%s AND state='inflight' LIMIT 1""",
                            (project, version, generation, session))
                if cur.fetchone() is not None:
                    return None
                cur.execute(
                    """INSERT INTO pi_version_session_leases
                        (project, version_key, session_id_hash, generation, owner, lease_epoch,
                         lease_until, committed_cursor, prefix_digest)
                       VALUES (%s, %s, %s, %s, %s, 1, clock_timestamp() + (%s * INTERVAL '1 second'), %s::jsonb, %s)
                       ON CONFLICT (project, version_key, session_id_hash) DO UPDATE
                         SET generation = EXCLUDED.generation, owner = EXCLUDED.owner,
                             lease_epoch = CASE WHEN pi_version_session_leases.lease_until > clock_timestamp()
                                                THEN pi_version_session_leases.lease_epoch
                                                ELSE pi_version_session_leases.lease_epoch + 1 END,
                             lease_until = EXCLUDED.lease_until, updated_at = NOW()
                       WHERE pi_version_session_leases.lease_until <= clock_timestamp()
                          OR (pi_version_session_leases.owner = EXCLUDED.owner
                              AND pi_version_session_leases.generation = EXCLUDED.generation)
                       RETURNING project, version_key, session_id_hash, generation, owner,
                                 lease_epoch, lease_until, committed_cursor, prefix_digest""",
                    (project, version, session, generation, owner, ttl, cursor, GENESIS_CURSOR_PREFIX_DIGEST),
                )
                row = cur.fetchone()
                if row is None:
                    return None
                keys = ("project", "version_key", "session_id_hash", "generation", "owner",
                        "lease_epoch", "lease_until", "committed_cursor", "prefix_digest")
                return {key: _row_value(row, key, index) for index, key in enumerate(keys)}

    def renew_fenced_pi_lease(self, lease: Mapping[str, Any], ttl_seconds: int) -> None:
        """Renew under the same registry-then-lease lock order as acquisition."""
        project = _pi_require_text(lease.get("project"), "project")
        version = require_sha256(lease.get("version_key"), "version_key")
        session = require_sha256(lease.get("session_id_hash"), "session_id_hash")
        owner = _pi_require_text(lease.get("owner"), "owner")
        generation = lease.get("generation")
        epoch = lease.get("lease_epoch")
        ttl = _pi_nonnegative_int(ttl_seconds, "ttl_seconds")
        if (type(generation) is not int or type(epoch) is not int
                or generation < 1 or epoch < 1 or ttl < 1):
            raise ValueError("PI generation, epoch and ttl_seconds must be positive")
        with self._scope(write=True) as db:
            with db.cursor() as cur:
                cur.execute(
                    """SELECT write_version_key, generation, transition_state
                         FROM pi_project_version_registry WHERE project=%s FOR UPDATE""", (project,),
                )
                registry = cur.fetchone()
                if (registry is None or _row_value(registry, "write_version_key", 0) != version
                        or _row_value(registry, "generation", 1) != generation
                        or _row_value(registry, "transition_state", 2) != "stable"):
                    raise RuntimeError("PI write version or generation is unavailable")
                cur.execute(
                    """SELECT lease_epoch FROM pi_version_session_leases
                         WHERE project=%s AND version_key=%s AND session_id_hash=%s
                           AND generation=%s AND owner=%s AND lease_epoch=%s
                           AND lease_until > clock_timestamp() FOR UPDATE""",
                    (project, version, session, generation, owner, epoch),
                )
                if cur.fetchone() is None:
                    raise RuntimeError("PI version lease is stale or no longer owned")
                cur.execute(
                    """UPDATE pi_version_session_leases
                          SET lease_until=clock_timestamp() + (%s * INTERVAL '1 second'), updated_at=NOW()
                        WHERE project=%s AND version_key=%s AND session_id_hash=%s
                          AND generation=%s AND owner=%s AND lease_epoch=%s
                          AND lease_until > clock_timestamp()""",
                    (ttl, project, version, session, generation, owner, epoch),
                )
                if cur.rowcount != 1:
                    raise RuntimeError("PI version lease expired before renewal")

    def save_fenced_pi_extraction(
        self, lease: Mapping[str, Any], window: ExtractionWindow, result: ExtractionResult,
        target_cursor: SourceCursor,
    ) -> None:
        """Save one output under a locked registry and matching version lease."""
        project = _pi_require_text(lease.get("project"), "project")
        version = require_sha256(lease.get("version_key"), "version_key")
        session = require_sha256(lease.get("session_id_hash"), "session_id_hash")
        owner = _pi_require_text(lease.get("owner"), "owner")
        generation, epoch = lease.get("generation"), lease.get("lease_epoch")
        if type(generation) is not int or generation < 1 or type(epoch) is not int or epoch < 1:
            raise ValueError("PI generation and lease epoch must be positive integers")
        expected_cursor = _pi_cursor_dict(lease.get("committed_cursor"))
        if (_pi_get(window, "project") != project or _pi_get(window, "session_id_hash") != session):
            raise ValueError("PI output window does not match lease scope")
        output = _pi_version_safe_output(window, result)
        if stable_pi_version_key(output["extractor_version"], output["prompt_version"]) != version:
            raise PiExtractionSaveError(
                "PI output version does not match lease",
                detail_kind="pg_save_output_version_mismatch",
            )
        window_id = require_sha256(output["window_id"], "window_id")
        operation_id = require_sha256(output["operation_id"], "operation_id")
        output_text = _json_text(output)
        target = _pi_cursor_dict(target_cursor)
        metadata = _pi_window_metadata(window, project, session, window_id)
        digest = _pi_version_output_hash(output, metadata, target)
        with self._scope(write=True) as db:
            with db.cursor() as cur:
                cur.execute("""SELECT write_version_key, generation, transition_state
                                 FROM pi_project_version_registry WHERE project=%s FOR UPDATE""", (project,))
                registry = cur.fetchone()
                if (registry is None or _row_value(registry, "write_version_key", 0) != version
                        or _row_value(registry, "generation", 1) != generation
                        or _row_value(registry, "transition_state", 2) != "stable"):
                    raise PiExtractionSaveError(
                        "PI write version or generation is unavailable",
                        detail_kind="pg_save_registry_unavailable",
                    )
                cur.execute("""SELECT committed_cursor FROM pi_version_session_leases
                                 WHERE project=%s AND version_key=%s AND session_id_hash=%s
                                   AND generation=%s AND owner=%s AND lease_epoch=%s
                                   AND lease_until > clock_timestamp() FOR UPDATE""",
                            (project, version, session, generation, owner, epoch))
                current = cur.fetchone()
                if current is None:
                    raise PiExtractionSaveError(
                        "PI version lease or cursor is stale",
                        detail_kind="pg_save_lease_missing_or_expired",
                    )
                if _pi_cursor_dict(_row_value(current, "committed_cursor", 0)) != expected_cursor:
                    raise PiExtractionSaveError(
                        "PI version lease or cursor is stale",
                        detail_kind="pg_save_lease_cursor_stale",
                    )
                cur.execute("""INSERT INTO pi_version_extraction_outputs
                                   (project, version_key, session_id_hash, generation, lease_epoch,
                                    window_id, operation_id, window_metadata, target_cursor, output_json, output_hash)
                                VALUES (%s,%s,%s,%s,%s,%s,%s,%s::jsonb,%s::jsonb,%s::jsonb,%s)
                                ON CONFLICT (project, version_key, window_id, operation_id) DO NOTHING""",
                            (project, version, session, generation, epoch, window_id, operation_id,
                             _json_text(metadata), _json_text(target), output_text, digest))
                cur.execute("""SELECT session_id_hash, generation, lease_epoch, output_hash, output_json, window_metadata, target_cursor
                                 FROM pi_version_extraction_outputs
                                WHERE project=%s AND version_key=%s AND window_id=%s AND operation_id=%s""",
                            (project, version, window_id, operation_id))
                saved = cur.fetchone()
                if saved is None:
                    raise PiExtractionSaveError(
                        "PI version output identity changed",
                        detail_kind="pg_save_output_missing_after_insert",
                    )
                if (_row_value(saved, "session_id_hash", 0) != session
                        or _row_value(saved, "generation", 1) != generation
                        or _row_value(saved, "lease_epoch", 2) != epoch):
                    raise PiExtractionSaveError(
                        "PI version output identity changed",
                        detail_kind="pg_save_output_scope_conflict",
                    )
                if (_row_value(saved, "output_hash", 3) != digest
                        or _json_value(_row_value(saved, "output_json", 4)) != output
                        or _json_value(_row_value(saved, "window_metadata", 5)) != metadata
                        or _pi_cursor_dict(_row_value(saved, "target_cursor", 6)) != target):
                    raise PiExtractionSaveError(
                        "PI version output identity changed",
                        detail_kind="pg_save_output_content_conflict",
                    )
                cur.execute("""SELECT 1 FROM pi_version_session_leases
                                 WHERE project=%s AND version_key=%s AND session_id_hash=%s
                                   AND generation=%s AND owner=%s AND lease_epoch=%s
                                   AND lease_until > clock_timestamp()""",
                            (project, version, session, generation, owner, epoch))
                if cur.fetchone() is None:
                    raise PiExtractionSaveError(
                        "PI version lease expired before output save",
                        detail_kind="pg_save_lease_expired_after_insert",
                    )

    def commit_fenced_pi_window(
        self, lease: Mapping[str, Any], window_id: str, operation_id: str,
        new_cursor: SourceCursor, superseded_window_ids: Sequence[str] = (),
    ) -> None:
        """Commit a receipt, supports and cursor under the registry and lease locks."""
        project = _pi_require_text(lease.get("project"), "project")
        superseded = tuple(dict.fromkeys(require_sha256(item, "superseded_window_id") for item in superseded_window_ids))
        version = require_sha256(lease.get("version_key"), "version_key")
        session = require_sha256(lease.get("session_id_hash"), "session_id_hash")
        owner = _pi_require_text(lease.get("owner"), "owner")
        window_id = require_sha256(window_id, "window_id")
        operation_id = require_sha256(operation_id, "operation_id")
        generation, epoch = lease.get("generation"), lease.get("lease_epoch")
        if type(generation) is not int or generation < 1 or type(epoch) is not int or epoch < 1:
            raise ValueError("PI generation and lease epoch must be positive integers")
        old_cursor = _pi_cursor_dict(lease.get("committed_cursor"))
        target = _pi_cursor_dict(new_cursor)
        if (target["source_ordinal"], target["redacted_utf8_offset"]) < (old_cursor["source_ordinal"], old_cursor["redacted_utf8_offset"]):
            raise RuntimeError("PI version cursor cannot move backwards")
        with self._scope(write=True) as db:
            with db.cursor() as cur:
                cur.execute("""SELECT write_version_key, generation, transition_state
                                 FROM pi_project_version_registry WHERE project=%s FOR UPDATE""", (project,))
                registry = cur.fetchone()
                if (registry is None or _row_value(registry, "write_version_key", 0) != version
                        or _row_value(registry, "generation", 1) != generation
                        or _row_value(registry, "transition_state", 2) != "stable"):
                    raise RuntimeError("PI write version or generation is unavailable")
                cur.execute("""SELECT committed_cursor FROM pi_version_session_leases
                                 WHERE project=%s AND version_key=%s AND session_id_hash=%s
                                   AND generation=%s AND owner=%s AND lease_epoch=%s
                                   AND lease_until > clock_timestamp() FOR UPDATE""",
                            (project, version, session, generation, owner, epoch))
                locked = cur.fetchone()
                if locked is None:
                    raise RuntimeError("PI version lease is stale or no longer owned")
                current = _pi_cursor_dict(_row_value(locked, "committed_cursor", 0))
                cur.execute("""SELECT output_json, output_hash, target_cursor, window_metadata FROM pi_version_extraction_outputs
                                 WHERE project=%s AND version_key=%s AND session_id_hash=%s
                                   AND generation=%s AND lease_epoch=%s AND window_id=%s AND operation_id=%s""",
                            (project, version, session, generation, epoch, window_id, operation_id))
                stored = cur.fetchone()
                if stored is None:
                    raise RuntimeError("PI version durable output is missing")
                output = _json_value(_row_value(stored, "output_json", 0))
                digest = str(_row_value(stored, "output_hash", 1) or "")
                if _pi_cursor_dict(_row_value(stored, "target_cursor", 2)) != target:
                    raise RuntimeError("PI version output cursor mismatch")
                metadata = _json_value(_row_value(stored, "window_metadata", 3))
                if not isinstance(metadata, Mapping):
                    raise RuntimeError("PI version window metadata is malformed")
                expected_metadata = _pi_window_metadata(metadata, project, session, window_id)
                if dict(metadata) != expected_metadata:
                    raise RuntimeError("PI version window metadata scope mismatch")
                if not isinstance(output, Mapping):
                    raise RuntimeError("PI version durable output is malformed")
                rebuilt = _pi_version_safe_output({"project": project, "window_id": window_id}, output)
                if (_pi_version_output_hash(rebuilt, expected_metadata, target) != digest
                        or stable_pi_version_key(rebuilt["extractor_version"], rebuilt["prompt_version"]) != version
                        or rebuilt["operation_id"] != operation_id):
                    raise RuntimeError("PI version durable output integrity mismatch")
                output = rebuilt
                cur.execute("""SELECT session_id_hash, generation, lease_epoch, cursor_json, output_hash, state, superseded_window_ids
                                 FROM pi_version_window_operations
                                WHERE project=%s AND version_key=%s AND window_id=%s AND operation_id=%s""",
                            (project, version, window_id, operation_id))
                existing = cur.fetchone()
                if ((existing is None and current != old_cursor)
                        or (existing is not None and current != target)):
                    raise RuntimeError("PI version lease cursor is stale")
                if existing is not None:
                    if (_row_value(existing, "session_id_hash", 0) != session
                            or _row_value(existing, "generation", 1) != generation
                            or _row_value(existing, "lease_epoch", 2) != epoch
                            or _pi_cursor_dict(_row_value(existing, "cursor_json", 3)) != target
                            or _row_value(existing, "output_hash", 4) != digest
                            or _row_value(existing, "state", 5) != "committed"
                            or _json_value(_row_value(existing, "superseded_window_ids", 6)) != list(superseded)):
                        raise RuntimeError("PI version receipt identity changed")
                else:
                    cur.execute("""SELECT 1 FROM pi_version_graph_actions
                                     WHERE project=%s AND version_key=%s AND generation=%s
                                       AND session_id_hash=%s AND state='inflight' LIMIT 1""",
                                (project, version, generation, session))
                    if cur.fetchone() is not None:
                        raise RuntimeError("PI graph action is already inflight")
                    if superseded:
                        cur.execute("""SELECT DISTINCT window_id FROM pi_version_window_operations
                                         WHERE project=%s AND version_key=%s AND session_id_hash=%s
                                           AND generation=%s AND window_id=ANY(%s::text[])
                                           AND operation_id<>%s AND state='committed' AND promoted_at IS NOT NULL""",
                                    (project, version, session, generation, list(superseded), operation_id))
                        if {str(_row_value(row, "window_id", 0)) for row in cur.fetchall()} != set(superseded):
                            raise RuntimeError("PI superseded receipt scope unavailable")
                    cur.execute("""INSERT INTO pi_version_window_operations
                                      (project, version_key, session_id_hash, generation, lease_epoch,
                                       window_id, operation_id, cursor_json, output_hash, superseded_window_ids, state)
                                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s::jsonb,%s,%s::jsonb,'committed')""",
                                (project, version, session, generation, epoch, window_id, operation_id, _json_text(target), digest, _json_text(list(superseded))))
                for support in _pi_sequence(output.get("supports"), "supports"):
                    if not isinstance(support, Mapping):
                        raise RuntimeError("PI version durable support is malformed")
                    sid = require_sha256(support.get("support_id"), "support_id")
                    fact_id = str(support.get("fact_id") or "")
                    entity_key = str(support.get("entity_key") or "")
                    if bool(fact_id) == bool(entity_key):
                        raise RuntimeError("PI version support must name exactly one target")
                    evidence = _pi_evidence_dict(support.get("evidence"))
                    if existing is None:
                        cur.execute("""INSERT INTO pi_version_fact_supports
                                          (project, support_id, version_key, session_id_hash, generation,
                                           window_id, operation_id, fact_id, entity_key, evidence_json)
                                        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb)
                                        ON CONFLICT (project, support_id) DO NOTHING""",
                                    (project, sid, version, session, generation, window_id, operation_id, fact_id, entity_key, _json_text(evidence)))
                    cur.execute("""SELECT version_key, session_id_hash, generation, window_id, operation_id, fact_id, entity_key, evidence_json
                                     FROM pi_version_fact_supports WHERE project=%s AND support_id=%s FOR UPDATE""",
                                (project, sid))
                    saved = cur.fetchone()
                    fields = ("version_key", "session_id_hash", "generation", "window_id", "operation_id", "fact_id", "entity_key")
                    values = (version, session, generation, window_id, operation_id, fact_id, entity_key)
                    if (saved is None or any(_row_value(saved, key, i) != value for i, (key, value) in enumerate(zip(fields, values)))
                            or _json_value(_row_value(saved, "evidence_json", 7)) != evidence):
                        raise RuntimeError("PI version support identity changed")
                if current == old_cursor:
                    cur.execute("""UPDATE pi_version_session_leases SET committed_cursor=%s::jsonb,
                                         prefix_digest=%s, updated_at=NOW()
                                    WHERE project=%s AND version_key=%s AND session_id_hash=%s
                                      AND generation=%s AND owner=%s AND lease_epoch=%s
                                      AND lease_until > clock_timestamp()""",
                                (_json_text(target), target["prefix_digest"], project, version, session, generation, owner, epoch))
                    if cur.rowcount != 1:
                        raise RuntimeError("PI version lease expired before cursor commit")
                else:
                    cur.execute("""SELECT 1 FROM pi_version_session_leases
                                     WHERE project=%s AND version_key=%s AND session_id_hash=%s
                                       AND generation=%s AND owner=%s AND lease_epoch=%s
                                       AND lease_until > clock_timestamp()""",
                                (project, version, session, generation, owner, epoch))
                    if cur.fetchone() is None:
                        raise RuntimeError("PI version lease expired before receipt verification")

    def begin_fenced_pi_graph_action(
        self, lease: Mapping[str, Any], window_id: str, operation_id: str,
        *, phase: str, action_id: str, superseded_window_ids: Sequence[str] = (),
    ) -> PiGraphAction:
        """Admit a graph action only while its committed PG receipt is current."""
        project = _pi_require_text(lease.get("project"), "project")
        version = require_sha256(lease.get("version_key"), "version_key")
        session = require_sha256(lease.get("session_id_hash"), "session_id_hash")
        owner = _pi_require_text(lease.get("owner"), "owner")
        window_id = require_sha256(window_id, "window_id")
        operation_id = require_sha256(operation_id, "operation_id")
        action_id = require_sha256(action_id, "action_id")
        superseded = tuple(dict.fromkeys(require_sha256(item, "superseded_window_id") for item in superseded_window_ids))
        generation, epoch = lease.get("generation"), lease.get("lease_epoch")
        if (type(generation) is not int or generation < 1 or type(epoch) is not int
                or epoch < 1 or phase not in ("stage", "promote", "timeline_stage", "timeline_promote")):
            raise ValueError("PI graph action identity is invalid")
        with self._scope(write=True) as db:
            with db.cursor() as cur:
                cur.execute("""SELECT write_version_key, generation, transition_state, active_version_key
                                 FROM pi_project_version_registry WHERE project=%s FOR UPDATE""", (project,))
                registry = cur.fetchone()
                if (registry is None or _row_value(registry, "write_version_key", 0) != version
                        or _row_value(registry, "generation", 1) != generation
                        or _row_value(registry, "transition_state", 2) != "stable"
                        or (phase.startswith("timeline_") and _row_value(registry, "active_version_key", 3) != version)):
                    raise RuntimeError("PI graph action admission is closed")
                cur.execute("""SELECT lease_epoch, committed_cursor FROM pi_version_session_leases
                                 WHERE project=%s AND version_key=%s AND session_id_hash=%s
                                   AND generation=%s AND owner=%s AND lease_epoch=%s
                                   AND lease_until > clock_timestamp() FOR UPDATE""",
                            (project, version, session, generation, owner, epoch))
                locked_lease = cur.fetchone()
                if (locked_lease is None or _pi_cursor_dict(_row_value(locked_lease, "committed_cursor", 1))
                        != _pi_cursor_dict(lease.get("committed_cursor"))):
                    raise RuntimeError("PI version lease is stale or no longer owned")
                cur.execute("""SELECT 1 FROM pi_version_graph_actions
                                 WHERE project=%s AND version_key=%s AND generation=%s
                                   AND session_id_hash=%s AND state='inflight' LIMIT 1""",
                            (project, version, generation, session))
                if cur.fetchone() is not None:
                    raise RuntimeError("PI graph action is already inflight")
                cur.execute("""SELECT o.superseded_window_ids, o.promoted_at
                                 FROM pi_version_window_operations o
                                 JOIN pi_version_extraction_outputs x
                                   ON x.project=o.project AND x.version_key=o.version_key
                                  AND x.session_id_hash=o.session_id_hash AND x.generation=o.generation
                                  AND x.lease_epoch=o.lease_epoch AND x.window_id=o.window_id
                                  AND x.operation_id=o.operation_id AND x.output_hash=o.output_hash
                                WHERE o.project=%s AND o.version_key=%s AND o.session_id_hash=%s
                                  AND o.generation=%s AND o.lease_epoch <= %s
                                  AND (%s OR o.lease_epoch=%s OR o.promoted_at IS NULL) AND o.window_id=%s
                                  AND o.operation_id=%s AND o.state='committed'""",
                            (project, version, session, generation, epoch, phase.startswith("timeline_"),
                             epoch, window_id, operation_id))
                receipt = cur.fetchone()
                if receipt is None:
                    raise RuntimeError("PI graph action has no current committed receipt")
                if phase.startswith("timeline_") and _row_value(receipt, "promoted_at", 1) is None:
                    raise RuntimeError("PI timeline action requires a promoted receipt")
                if phase == "promote" and _json_value(_row_value(receipt, "superseded_window_ids", 0)) != list(superseded):
                    raise RuntimeError("PI graph action supersession mismatch")
                cur.execute("""INSERT INTO pi_version_graph_actions
                                  (project, version_key, generation, window_id, operation_id, phase, action_id,
                                   session_id_hash, owner, lease_epoch, cursor_json, state)
                               VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb,'inflight')
                               ON CONFLICT (project, version_key, generation, window_id, operation_id, phase)
                               DO UPDATE SET action_id=EXCLUDED.action_id, session_id_hash=EXCLUDED.session_id_hash,
                                             owner=EXCLUDED.owner, lease_epoch=EXCLUDED.lease_epoch,
                                             cursor_json=EXCLUDED.cursor_json,
                                             state='inflight', updated_at=NOW()
                               WHERE pi_version_graph_actions.state='completed'
                               RETURNING action_id""",
                            (project, version, generation, window_id, operation_id, phase, action_id, session, owner, epoch,
                             _json_text(_pi_cursor_dict(lease.get("committed_cursor")))))
                if cur.fetchone() is None:
                    raise RuntimeError("PI graph action is already inflight")
                return PiGraphAction(
                    project=project, version_key=version, generation=generation,
                    session_id_hash=session, window_id=window_id, operation_id=operation_id,
                    phase=phase, action_id=action_id, owner=owner, lease_epoch=epoch,
                )

    def verify_pi_action_ticket(self, ticket: PiGraphAction) -> bool:
        """Read-only check that an admitted action, lease and registry all match."""
        if not isinstance(ticket, PiGraphAction):
            return False
        if type(ticket.generation) is not int or ticket.generation < 1 or type(ticket.lease_epoch) is not int or ticket.lease_epoch < 1:
            return False
        timeline = ticket.phase.startswith("timeline_")
        with self._scope(write=False) as db:
            with db.cursor() as cur:
                cur.execute("""SELECT 1 FROM pi_project_version_registry r
                                 JOIN pi_version_graph_actions a ON a.project=r.project
                                 JOIN pi_version_session_leases l ON l.project=a.project AND l.version_key=a.version_key
                                   AND l.session_id_hash=a.session_id_hash AND l.generation=a.generation
                                   AND l.owner=a.owner AND l.lease_epoch=a.lease_epoch
                                   AND l.committed_cursor=a.cursor_json AND l.lease_until > clock_timestamp()
                                WHERE r.project=%s AND r.write_version_key=%s AND r.generation=%s
                                  AND r.transition_state IN ('stable','draining')
                                  AND (%s OR r.active_version_key=r.write_version_key)
                                  AND a.version_key=%s AND a.generation=%s AND a.session_id_hash=%s
                                  AND a.window_id=%s AND a.operation_id=%s AND a.phase=%s
                                  AND a.action_id=%s AND a.owner=%s AND a.lease_epoch=%s
                                  AND a.state='inflight'""",
                            (ticket.project, ticket.version_key, ticket.generation, not timeline,
                             ticket.version_key, ticket.generation, ticket.session_id_hash,
                             ticket.window_id, ticket.operation_id, ticket.phase,
                             ticket.action_id, ticket.owner, ticket.lease_epoch))
                return cur.fetchone() is not None

    @staticmethod
    def _complete_graph_action(cur: Any, project: str, version: str, generation: int, session: str,
                               window_id: str, operation_id: str, phase: str, action_id: str) -> None:
        cur.execute("""UPDATE pi_version_graph_actions SET state='completed', updated_at=NOW()
                        WHERE project=%s AND version_key=%s AND generation=%s
                          AND window_id=%s AND operation_id=%s AND phase=%s
                          AND action_id=%s AND state='inflight'""",
                    (project, version, generation, window_id, operation_id, phase, action_id))
        if cur.rowcount != 1:
            raise RuntimeError("PI graph action is not owned or inflight")
        if phase == "promote":
            cur.execute("""SELECT superseded_window_ids FROM pi_version_window_operations
                             WHERE project=%s AND version_key=%s AND generation=%s
                               AND window_id=%s AND operation_id=%s AND state='committed' FOR UPDATE""",
                        (project, version, generation, window_id, operation_id))
            receipt = cur.fetchone()
            if receipt is None:
                raise RuntimeError("PI graph promotion receipt is unavailable")
            superseded = _json_value(_row_value(receipt, "superseded_window_ids", 0))
            if not isinstance(superseded, list):
                raise RuntimeError("PI graph supersession receipt is malformed")
            if superseded:
                cur.execute("""SELECT DISTINCT window_id FROM pi_version_window_operations
                                 WHERE project=%s AND version_key=%s AND session_id_hash=%s
                                   AND generation=%s AND window_id=ANY(%s::text[])
                                   AND operation_id<>%s AND state IN ('committed','superseded')""",
                            (project, version, session, generation, superseded, operation_id))
                if {str(_row_value(row, "window_id", 0)) for row in cur.fetchall()} != set(superseded):
                    raise RuntimeError("PI graph superseded receipt scope unavailable")
                cur.execute("""UPDATE pi_version_window_operations SET state='superseded'
                                 WHERE project=%s AND version_key=%s AND session_id_hash=%s
                                   AND generation=%s AND window_id=ANY(%s::text[])
                                   AND operation_id<>%s AND state='committed'""",
                            (project, version, session, generation, superseded, operation_id))
            cur.execute("""UPDATE pi_version_window_operations
                              SET promoted_at=COALESCE(promoted_at, NOW())
                            WHERE project=%s AND version_key=%s AND generation=%s
                              AND window_id=%s AND operation_id=%s AND state='committed'""",
                        (project, version, generation, window_id, operation_id))
            if cur.rowcount != 1:
                raise RuntimeError("PI graph promotion receipt is unavailable")

    def pending_pi_graph_action(
        self, project: str, version_key: str, generation: int, session_id_hash: str,
    ) -> tuple[PiGraphAction, bool] | None:
        """Report the single inflight action for a scope; ambiguity is an error."""
        project = _pi_require_text(project, "project")
        version = require_sha256(version_key, "version_key")
        session = require_sha256(session_id_hash, "session_id_hash")
        if type(generation) is not int or generation < 1:
            raise ValueError("PI generation must be a positive integer")
        with self._scope(write=False) as db:
            with db.cursor() as cur:
                cur.execute("""SELECT write_version_key, generation, transition_state FROM pi_project_version_registry
                                 WHERE project=%s""", (project,))
                registry = cur.fetchone()
                if (registry is None or _row_value(registry, "write_version_key", 0) != version
                        or _row_value(registry, "generation", 1) != generation
                        or _row_value(registry, "transition_state", 2) not in ("stable", "draining")):
                    raise RuntimeError("PI graph action registry scope unavailable")
                cur.execute("""SELECT a.window_id, a.operation_id, a.phase, a.action_id, a.owner, a.lease_epoch,
                                      a.cursor_json, l.owner AS lease_owner, l.lease_epoch AS lease_epoch_row,
                                      l.committed_cursor, l.lease_until <= clock_timestamp() AS expired
                                 FROM pi_version_graph_actions a
                                 LEFT JOIN pi_version_session_leases l
                                   ON l.project=a.project AND l.version_key=a.version_key
                                  AND l.session_id_hash=a.session_id_hash AND l.generation=a.generation
                                WHERE a.project=%s AND a.version_key=%s AND a.generation=%s
                                  AND a.session_id_hash=%s AND a.state='inflight'""",
                            (project, version, generation, session))
                rows = cur.fetchall()
                if not rows:
                    return None
                if len(rows) != 1:
                    raise RuntimeError("PI graph action ownership is ambiguous")
                row = rows[0]
                if (_row_value(row, "lease_owner", 7) is None
                        or _row_value(row, "lease_owner", 7) != _row_value(row, "owner", 4)
                        or _row_value(row, "lease_epoch_row", 8) != _row_value(row, "lease_epoch", 5)
                        or _pi_cursor_dict(_row_value(row, "committed_cursor", 9)) != _pi_cursor_dict(_row_value(row, "cursor_json", 6))):
                    raise RuntimeError("PI graph action lease ownership is ambiguous")
                ticket = PiGraphAction(
                    project=project, version_key=version, generation=generation,
                    session_id_hash=session,
                    window_id=require_sha256(_row_value(row, "window_id", 0), "window_id"),
                    operation_id=require_sha256(_row_value(row, "operation_id", 1), "operation_id"),
                    phase=str(_row_value(row, "phase", 2) or ""),
                    action_id=require_sha256(_row_value(row, "action_id", 3), "action_id"),
                    owner=_pi_require_text(_row_value(row, "owner", 4), "owner"),
                    lease_epoch=int(_row_value(row, "lease_epoch", 5)),
                )
                return ticket, bool(_row_value(row, "expired", 10))

    def reconcile_expired_pi_graph_action(self, ticket: PiGraphAction, outcome: str) -> None:
        """Settle an expired action exactly as the sealed Neo4j witness requires."""
        if not isinstance(ticket, PiGraphAction) or outcome not in ("applied", "revoked"):
            raise ValueError("PI graph action reconcile identity is invalid")
        project = ticket.project
        version = ticket.version_key
        generation = ticket.generation
        session = ticket.session_id_hash
        with self._scope(write=True) as db:
            with db.cursor() as cur:
                cur.execute("""SELECT write_version_key, generation, transition_state FROM pi_project_version_registry
                                 WHERE project=%s FOR UPDATE""", (project,))
                registry = cur.fetchone()
                if (registry is None or _row_value(registry, "write_version_key", 0) != version
                        or _row_value(registry, "generation", 1) != generation
                        or _row_value(registry, "transition_state", 2) not in ("stable", "draining")):
                    raise RuntimeError("PI graph action reconcile registry is unavailable")
                cur.execute("""SELECT state, cursor_json, session_id_hash, owner, lease_epoch FROM pi_version_graph_actions
                                 WHERE project=%s AND version_key=%s AND generation=%s
                                   AND window_id=%s AND operation_id=%s AND phase=%s AND action_id=%s
                                 FOR UPDATE""",
                            (project, version, generation, ticket.window_id, ticket.operation_id,
                             ticket.phase, ticket.action_id))
                action = cur.fetchone()
                if action is None:
                    if outcome == "revoked":
                        return
                    raise RuntimeError("PI graph action reconcile outcome is unknown")
                if (_row_value(action, "session_id_hash", 2) != session
                        or _row_value(action, "owner", 3) != ticket.owner
                        or _row_value(action, "lease_epoch", 4) != ticket.lease_epoch):
                    raise RuntimeError("PI graph action reconcile ownership mismatch")
                state = _row_value(action, "state", 0)
                if state == "completed":
                    if outcome != "applied":
                        raise RuntimeError("PI graph action reconcile outcome conflict")
                    return
                if state != "inflight":
                    raise RuntimeError("PI graph action reconcile outcome is unknown")
                cur.execute("""SELECT lease_epoch, committed_cursor,
                                      lease_until <= clock_timestamp() AS expired
                                 FROM pi_version_session_leases
                                 WHERE project=%s AND version_key=%s AND session_id_hash=%s
                                   AND generation=%s AND owner=%s AND lease_epoch=%s
                                 FOR UPDATE""",
                            (project, version, session, generation, ticket.owner, ticket.lease_epoch))
                lease = cur.fetchone()
                if (lease is None or not bool(_row_value(lease, "expired", 2))
                        or _pi_cursor_dict(_row_value(lease, "committed_cursor", 1))
                        != _pi_cursor_dict(_row_value(action, "cursor_json", 1))):
                    raise RuntimeError("PI graph action reconcile lease is not expired")
                cur.execute("""SELECT 1 FROM pi_version_window_operations
                                 WHERE project=%s AND version_key=%s AND generation=%s
                                   AND window_id=%s AND operation_id=%s AND state='committed'""",
                            (project, version, generation, ticket.window_id, ticket.operation_id))
                if cur.fetchone() is None:
                    raise RuntimeError("PI graph action reconcile receipt is unavailable")
                if outcome == "revoked":
                    cur.execute("""DELETE FROM pi_version_graph_actions
                                     WHERE project=%s AND version_key=%s AND generation=%s
                                       AND window_id=%s AND operation_id=%s AND phase=%s
                                       AND action_id=%s AND state='inflight'""",
                                (project, version, generation, ticket.window_id, ticket.operation_id,
                                 ticket.phase, ticket.action_id))
                    if cur.rowcount != 1:
                        raise RuntimeError("PI graph action reconcile outcome is unknown")
                    return
                self._complete_graph_action(cur, project, version, generation, session,
                                            ticket.window_id, ticket.operation_id, ticket.phase, ticket.action_id)

    def finish_revoked_pi_graph_action(self, ticket: PiGraphAction) -> None:
        """Delete an inflight action only after Neo4j sealed its witness revoked."""
        if not isinstance(ticket, PiGraphAction):
            raise ValueError("PI graph action revoke identity is invalid")
        project = ticket.project
        version = ticket.version_key
        generation = ticket.generation
        session = ticket.session_id_hash
        with self._scope(write=True) as db:
            with db.cursor() as cur:
                cur.execute("""SELECT write_version_key, generation, transition_state FROM pi_project_version_registry
                                 WHERE project=%s FOR UPDATE""", (project,))
                registry = cur.fetchone()
                if (registry is None or _row_value(registry, "write_version_key", 0) != version
                        or _row_value(registry, "generation", 1) != generation
                        or _row_value(registry, "transition_state", 2) not in ("stable", "draining")):
                    raise RuntimeError("PI graph action revoke registry is unavailable")
                cur.execute("""SELECT state, cursor_json, session_id_hash, owner, lease_epoch FROM pi_version_graph_actions
                                 WHERE project=%s AND version_key=%s AND generation=%s
                                   AND window_id=%s AND operation_id=%s AND phase=%s AND action_id=%s
                                 FOR UPDATE""",
                            (project, version, generation, ticket.window_id, ticket.operation_id,
                             ticket.phase, ticket.action_id))
                action = cur.fetchone()
                if (action is None or _row_value(action, "state", 0) != "inflight"
                        or _row_value(action, "session_id_hash", 2) != session
                        or _row_value(action, "owner", 3) != ticket.owner
                        or _row_value(action, "lease_epoch", 4) != ticket.lease_epoch):
                    raise RuntimeError("PI graph action revoke ownership mismatch")
                cur.execute("""SELECT lease_epoch, committed_cursor FROM pi_version_session_leases
                                 WHERE project=%s AND version_key=%s AND session_id_hash=%s
                                   AND generation=%s AND owner=%s AND lease_epoch=%s
                                 FOR UPDATE""",
                            (project, version, session, generation, ticket.owner, ticket.lease_epoch))
                lease = cur.fetchone()
                if (lease is None or _pi_cursor_dict(_row_value(lease, "committed_cursor", 1))
                        != _pi_cursor_dict(_row_value(action, "cursor_json", 1))):
                    raise RuntimeError("PI graph action revoke lease ownership mismatch")
                cur.execute("""SELECT 1 FROM pi_version_window_operations
                                 WHERE project=%s AND version_key=%s AND generation=%s
                                   AND window_id=%s AND operation_id=%s AND state='committed'""",
                            (project, version, generation, ticket.window_id, ticket.operation_id))
                if cur.fetchone() is None:
                    raise RuntimeError("PI graph action revoke receipt is unavailable")
                cur.execute("""DELETE FROM pi_version_graph_actions
                                 WHERE project=%s AND version_key=%s AND generation=%s
                                   AND window_id=%s AND operation_id=%s AND phase=%s
                                   AND action_id=%s AND state='inflight'""",
                            (project, version, generation, ticket.window_id, ticket.operation_id,
                             ticket.phase, ticket.action_id))
                if cur.rowcount != 1:
                    raise RuntimeError("PI graph action revoke outcome is unknown")

    def finish_fenced_pi_graph_action(
        self, project: str, version_key: str, generation: int, window_id: str,
        operation_id: str, *, phase: str, action_id: str,
    ) -> None:
        """Close a verified action; an unverified crash must leave it inflight."""
        project = _pi_require_text(project, "project")
        version = require_sha256(version_key, "version_key")
        window_id = require_sha256(window_id, "window_id")
        operation_id = require_sha256(operation_id, "operation_id")
        action_id = require_sha256(action_id, "action_id")
        if type(generation) is not int or generation < 1 or phase not in ("stage", "promote", "timeline_stage", "timeline_promote"):
            raise ValueError("PI graph action identity is invalid")
        with self._scope(write=True) as db:
            with db.cursor() as cur:
                cur.execute("""SELECT generation, transition_state FROM pi_project_version_registry
                                 WHERE project=%s FOR UPDATE""", (project,))
                registry = cur.fetchone()
                if (registry is None or _row_value(registry, "generation", 0) != generation
                        or _row_value(registry, "transition_state", 1) not in ("stable", "draining")):
                    raise RuntimeError("PI graph action generation is unavailable")
                cur.execute("""SELECT session_id_hash, owner, lease_epoch, cursor_json FROM pi_version_graph_actions
                                 WHERE project=%s AND version_key=%s AND generation=%s
                                   AND window_id=%s AND operation_id=%s AND phase=%s
                                   AND action_id=%s AND state='inflight'""",
                            (project, version, generation, window_id, operation_id, phase, action_id))
                action = cur.fetchone()
                if action is None:
                    raise RuntimeError("PI graph action is not owned or inflight")
                session = _row_value(action, "session_id_hash", 0)
                owner = _row_value(action, "owner", 1)
                epoch = _row_value(action, "lease_epoch", 2)
                cur.execute("""SELECT lease_epoch, committed_cursor FROM pi_version_session_leases
                                 WHERE project=%s AND version_key=%s AND session_id_hash=%s
                                   AND generation=%s AND owner=%s AND lease_epoch=%s
                                   AND lease_until > clock_timestamp() FOR UPDATE""",
                            (project, version, session, generation, owner, epoch))
                locked_lease = cur.fetchone()
                if (locked_lease is None or _pi_cursor_dict(_row_value(locked_lease, "committed_cursor", 1))
                        != _pi_cursor_dict(_row_value(action, "cursor_json", 3))):
                    raise RuntimeError("PI graph action lease is stale or expired")
                self._complete_graph_action(cur, project, version, generation, session, window_id, operation_id, phase, action_id)

    def begin_pi_version_drain(self, project: str, generation: int) -> int:
        """Close admissions; no generation switch or legacy-writer claim is implied."""
        project = _pi_require_text(project, "project")
        if type(generation) is not int or generation < 1:
            raise ValueError("PI generation must be a positive integer")
        with self._scope(write=True) as db:
            with db.cursor() as cur:
                cur.execute("""SELECT generation, transition_state, registry_epoch FROM pi_project_version_registry
                                 WHERE project=%s FOR UPDATE""", (project,))
                registry = cur.fetchone()
                if (registry is None or _row_value(registry, "generation", 0) != generation
                        or _row_value(registry, "transition_state", 1) not in ("stable", "draining")):
                    raise RuntimeError("PI drain generation is unavailable")
                epoch = _row_value(registry, "registry_epoch", 2)
                if type(epoch) is not int or epoch < 1:
                    raise RuntimeError("PI project version registry epoch is invalid")
                if _row_value(registry, "transition_state", 1) == "stable":
                    epoch += 1
                    cur.execute("UPDATE pi_project_version_registry SET transition_state='draining', registry_epoch=registry_epoch+1, updated_at=NOW() WHERE project=%s", (project,))
                return epoch

    @staticmethod
    def _drain_blocker_counts(cur: Any, project: str, generation: int) -> dict[str, int]:
        cur.execute("""SELECT
            (SELECT count(*) FROM pi_version_graph_actions a
              WHERE a.project=%s AND a.generation=%s AND a.state='inflight') AS graph_actions,
            (SELECT count(*) FROM pi_version_disputes d
              WHERE d.project=%s AND d.generation=%s AND d.state IN ('pending','inflight')) AS disputes,
            (SELECT count(*) FROM pi_version_window_operations o
              WHERE o.project=%s AND o.generation=%s AND o.state='committed'
                AND o.promoted_at IS NULL) AS unpromoted_receipts,
            (SELECT count(*) FROM pi_version_extraction_outputs x
              WHERE x.project=%s AND x.generation=%s AND NOT EXISTS (
                  SELECT 1 FROM pi_version_window_operations o
                   WHERE o.project=x.project AND o.version_key=x.version_key
                     AND o.window_id=x.window_id AND o.operation_id=x.operation_id)) AS uncommitted_outputs,
            (SELECT count(*) FROM pi_version_session_leases l
              WHERE l.project=%s AND l.generation=%s AND l.lease_until > clock_timestamp()) AS live_leases""",
                    (project, generation) * 5)
        row = cur.fetchone()
        if row is None:
            raise RuntimeError("PI version drain blockers unavailable")
        names = ("graph_actions", "disputes", "unpromoted_receipts", "uncommitted_outputs", "live_leases")
        return {name: int(_row_value(row, name, i)) for i, name in enumerate(names)}

    def pi_version_drain_blockers(self, project: str, generation: int) -> dict[str, int]:
        """Report fenced-lane blockers under the registry lock, never legacy-writer proof."""
        project = _pi_require_text(project, "project")
        if type(generation) is not int or generation < 1:
            raise ValueError("PI generation must be a positive integer")
        with self._scope(write=True) as db:
            with db.cursor() as cur:
                cur.execute("""SELECT generation, transition_state FROM pi_project_version_registry
                                 WHERE project=%s FOR UPDATE""", (project,))
                registry = cur.fetchone()
                if (registry is None or _row_value(registry, "generation", 0) != generation
                        or _row_value(registry, "transition_state", 1) != "draining"):
                    raise RuntimeError("PI version drain is unavailable")
                return self._drain_blocker_counts(cur, project, generation)

    def complete_pi_version_transition(
        self, project: str, *, registry_epoch: int, active_version_key: str, write_version_key: str,
    ) -> PiVersionSnapshot:
        """Complete a drained version transition under the registry row lock."""
        project = _pi_require_text(project, "project")
        if type(registry_epoch) is not int or registry_epoch < 1:
            raise ValueError("PI registry epoch must be a positive integer")
        active = require_sha256(active_version_key, "active_version_key")
        write = require_sha256(write_version_key, "write_version_key")
        with self._scope(write=True) as db:
            with db.cursor() as cur:
                cur.execute("""SELECT active_version_key, write_version_key, generation, transition_state, registry_epoch
                                 FROM pi_project_version_registry WHERE project=%s FOR UPDATE""", (project,))
                registry = cur.fetchone()
                if (registry is None or _row_value(registry, "transition_state", 3) != "draining"
                        or _row_value(registry, "registry_epoch", 4) != registry_epoch):
                    raise RuntimeError("PI version transition is unavailable")
                generation = _row_value(registry, "generation", 2)
                if any(self._drain_blocker_counts(cur, project, generation).values()):
                    raise RuntimeError("PI version drain is not complete")
                current_active = _row_value(registry, "active_version_key", 0)
                current_write = _row_value(registry, "write_version_key", 1)
                if current_active == active and current_write == write:
                    raise RuntimeError("PI version transition changes nothing")
                if active != current_active:
                    cur.execute("""SELECT 1 FROM pi_version_window_operations
                                     WHERE project=%s AND version_key=%s AND generation=%s AND state='committed'
                                       AND promoted_at IS NOT NULL LIMIT 1""", (project, active, generation))
                    if cur.fetchone() is None:
                        raise RuntimeError("PI version has no promoted data to activate")
                cur.execute("""UPDATE pi_project_version_registry
                                 SET active_version_key=%s, write_version_key=%s, transition_state='stable',
                                     registry_epoch=registry_epoch+1, updated_at=NOW()
                                 WHERE project=%s""", (active, write, project))
                return PiVersionSnapshot(project, active, write, generation, registry_epoch + 1)

    def abort_pi_version_drain(self, project: str, *, registry_epoch: int) -> PiVersionSnapshot:
        """Restore the stable registry state without changing version keys."""
        project = _pi_require_text(project, "project")
        if type(registry_epoch) is not int or registry_epoch < 1:
            raise ValueError("PI registry epoch must be a positive integer")
        with self._scope(write=True) as db:
            with db.cursor() as cur:
                cur.execute("""SELECT active_version_key, write_version_key, generation, transition_state, registry_epoch
                                 FROM pi_project_version_registry WHERE project=%s FOR UPDATE""", (project,))
                registry = cur.fetchone()
                if (registry is None or _row_value(registry, "transition_state", 3) != "draining"
                        or _row_value(registry, "registry_epoch", 4) != registry_epoch):
                    raise RuntimeError("PI version transition is unavailable")
                active = require_sha256(_row_value(registry, "active_version_key", 0), "active_version_key")
                write = require_sha256(_row_value(registry, "write_version_key", 1), "write_version_key")
                generation = _row_value(registry, "generation", 2)
                cur.execute("""UPDATE pi_project_version_registry
                                 SET transition_state='stable', registry_epoch=registry_epoch+1, updated_at=NOW()
                                 WHERE project=%s""", (project,))
                return PiVersionSnapshot(project, active, write, generation, registry_epoch + 1)

    def register_pi_project_version(self, project: str, version_key: str) -> PiVersionSnapshot:
        """Register a project with no legacy rows; legacy data requires migration."""
        project = _pi_require_text(project, "project")
        version = require_sha256(version_key, "version_key")
        with self._scope(write=True) as db:
            with db.cursor() as cur:
                cur.execute("SELECT 1 FROM pi_project_version_registry WHERE project=%s", (project,))
                if cur.fetchone() is not None:
                    raise RuntimeError("PI project version registry already exists")
                for table in ("pi_session_leases", "pi_extraction_outputs", "pi_window_operations", "pi_fact_supports"):
                    cur.execute("SELECT to_regclass(%s)", (table,))
                    found = cur.fetchone()
                    if found is None or _row_value(found, "to_regclass", 0) is None:
                        continue
                    cur.execute(f"SELECT 1 FROM {table} WHERE project=%s LIMIT 1", (project,))
                    if cur.fetchone() is not None:
                        raise RuntimeError("PI legacy data requires migration")
                cur.execute("""INSERT INTO pi_project_version_registry
                                 (project, active_version_key, write_version_key, generation, transition_state, registry_epoch)
                               VALUES (%s, %s, %s, 1, 'stable', 1) ON CONFLICT (project) DO NOTHING""",
                            (project, version, version))
                if cur.rowcount != 1:
                    raise RuntimeError("PI project version registry already exists")
                return PiVersionSnapshot(project, version, version, 1, 1)

    def find_fenced_timeline_receipt(self, lease: Mapping[str, Any]) -> tuple[str, str]:
        """Find a promoted receipt for the lease's project, version and session."""
        with self._scope(write=True) as db:
            with db.cursor() as cur:
                project, version, session, generation, epoch = self._lock_fenced_pi_lease(cur, lease)
                cur.execute("""SELECT o.window_id, o.operation_id FROM pi_version_window_operations o
                                 JOIN pi_version_extraction_outputs x
                                   ON x.project=o.project AND x.version_key=o.version_key
                                  AND x.session_id_hash=o.session_id_hash AND x.generation=o.generation
                                  AND x.lease_epoch=o.lease_epoch AND x.window_id=o.window_id
                                  AND x.operation_id=o.operation_id AND x.output_hash=o.output_hash
                                 WHERE o.project=%s AND o.version_key=%s AND o.session_id_hash=%s
                                   AND o.generation=%s AND o.lease_epoch<=%s AND o.state='committed'
                                   AND o.promoted_at IS NOT NULL ORDER BY o.created_at DESC LIMIT 1""",
                            (project, version, session, generation, epoch))
                row = cur.fetchone()
                if row is None:
                    cur.execute(
                        """SELECT
                               count(*) FILTER (WHERE o.version_key=%s AND o.generation=%s) AS scoped_ops,
                               count(*) FILTER (WHERE o.version_key=%s AND o.generation=%s AND o.state='committed') AS committed_ops,
                               count(*) FILTER (WHERE o.version_key=%s AND o.generation=%s AND o.state='committed' AND o.promoted_at IS NOT NULL) AS promoted_ops,
                               count(*) FILTER (WHERE o.version_key=%s AND o.generation=%s AND o.state='committed' AND o.promoted_at IS NOT NULL AND o.lease_epoch<=%s) AS epoch_eligible_promoted_ops,
                               count(*) FILTER (WHERE o.state='committed' AND o.promoted_at IS NOT NULL AND (o.version_key<>%s OR o.generation<>%s)) AS other_version_promoted_ops
                             FROM pi_version_window_operations o
                            WHERE o.project=%s AND o.session_id_hash=%s""",
                        (
                            version, generation,
                            version, generation,
                            version, generation,
                            version, generation, epoch,
                            version, generation,
                            project, session,
                        ),
                    )
                    detail_kind, expected_count, actual_count = _classify_missing_timeline_receipt(cur.fetchone())
                    raise PiTimelineReceiptError(
                        "PI timeline has no current promoted receipt",
                        detail_kind=detail_kind,
                        expected_count=expected_count,
                        actual_count=actual_count,
                    )
                return (require_sha256(_row_value(row, "window_id", 0), "window_id"),
                        require_sha256(_row_value(row, "operation_id", 1), "operation_id"))

    def fenced_promoted_pi_support_ordinals(
        self, project: str, session_id_hash: str, *, version_key: str, generation: int,
    ) -> set[int]:
        """Return only ordinals backed by scoped promoted fact receipts."""
        project = _pi_require_text(project, "project")
        session = require_sha256(session_id_hash, "session_id_hash")
        version = require_sha256(version_key, "version_key")
        if type(generation) is not int or generation < 1:
            raise ValueError("PI generation must be a positive integer")
        with self._scope(write=False) as db:
            with db.cursor() as cur:
                cur.execute("""SELECT active_version_key, write_version_key, generation, transition_state
                                 FROM pi_project_version_registry WHERE project=%s""", (project,))
                registry = cur.fetchone()
                if (registry is None or _row_value(registry, "active_version_key", 0) != version
                        or _row_value(registry, "write_version_key", 1) != version
                        or _row_value(registry, "generation", 2) != generation
                        or _row_value(registry, "transition_state", 3) != "stable"):
                    raise RuntimeError("PI timeline version or generation unavailable")
                cur.execute("""SELECT DISTINCT (s.evidence_json->>'source_ordinal')::int AS ordinal
                    FROM pi_version_fact_supports s
                    JOIN pi_version_window_operations o ON o.project=s.project AND o.version_key=s.version_key
                     AND o.generation=s.generation AND o.session_id_hash=s.session_id_hash
                     AND o.window_id=s.window_id AND o.operation_id=s.operation_id
                    JOIN pi_version_extraction_outputs x ON x.project=o.project AND x.version_key=o.version_key
                     AND x.generation=o.generation AND x.session_id_hash=o.session_id_hash
                     AND x.window_id=o.window_id AND x.operation_id=o.operation_id
                     AND x.lease_epoch=o.lease_epoch AND x.output_hash=o.output_hash
                   WHERE s.project=%s AND s.version_key=%s AND s.session_id_hash=%s AND s.generation=%s
                     AND s.fact_id<>'' AND s.entity_key='' AND s.disputed_at IS NULL
                     AND o.state='committed' AND o.promoted_at IS NOT NULL
                     AND EXISTS (SELECT 1 FROM jsonb_array_elements(x.output_json->'supports') AS e
                                  WHERE e->>'support_id'=s.support_id AND e->>'fact_id'=s.fact_id
                                    AND e->>'entity_key'=s.entity_key AND e->'evidence'=s.evidence_json)""",
                            (project, version, session, generation))
                return {int(_row_value(row, "ordinal", 0)) for row in cur.fetchall()}

    def count_inflight_pi_graph_actions(self, project: str, generation: int) -> int:
        """Count tracked actions only; this does not establish that legacy writers stopped."""
        project = _pi_require_text(project, "project")
        if type(generation) is not int or generation < 1:
            raise ValueError("PI generation must be a positive integer")
        with self._scope(write=False) as db:
            with db.cursor() as cur:
                cur.execute("""SELECT
                    (SELECT count(*) FROM pi_version_graph_actions WHERE project=%s AND generation=%s AND state='inflight') +
                    (SELECT count(*) FROM pi_version_disputes WHERE project=%s AND generation=%s AND state IN ('pending','inflight')) AS n""",
                    (project, generation, project, generation))
                return int(_row_value(cur.fetchone(), "n", 0) or 0)

    def summarize_pi_session_completeness(
        self,
        project: str,
        *,
        version_key: str,
        generation: int,
        session_id_hashes: Sequence[str] | None = None,
    ) -> dict[str, dict[str, int]]:
        """Read-only per-session PG operation and inflight action counts."""

        project = _pi_require_text(project, "project")
        version = require_sha256(version_key, "version_key")
        if type(generation) is not int or generation < 1:
            raise ValueError("PI generation must be a positive integer")
        scoped_sessions: list[str] | None = None
        if session_id_hashes is not None:
            scoped_sessions = list(
                dict.fromkeys(
                    require_sha256(item, "session_id_hash")
                    for item in session_id_hashes
                )
            )
            if not scoped_sessions:
                return {}
        summary: dict[str, dict[str, int]] = {}
        with self._scope(write=False) as db:
            with db.cursor() as cur:
                op_sql = """SELECT session_id_hash,
                                   count(*) AS committed_ops,
                                   coalesce(sum(CASE WHEN promoted_at IS NOT NULL THEN 1 ELSE 0 END), 0) AS promoted_ops,
                                   coalesce(sum(CASE WHEN state='committed' AND promoted_at IS NULL THEN 1 ELSE 0 END), 0) AS unpromoted_ops
                              FROM pi_version_window_operations
                             WHERE project=%s AND version_key=%s AND generation=%s AND state='committed'"""
                op_params: list[Any] = [project, version, generation]
                if scoped_sessions is not None:
                    op_sql += " AND session_id_hash=ANY(%s::text[])"
                    op_params.append(scoped_sessions)
                op_sql += " GROUP BY session_id_hash"
                cur.execute(op_sql, tuple(op_params))
                for row in cur.fetchall() or ():
                    sid = str(_row_value(row, "session_id_hash", 0) or "")
                    if not sid:
                        continue
                    summary[sid] = {
                        "committed_ops": int(_row_value(row, "committed_ops", 1) or 0),
                        "promoted_ops": int(_row_value(row, "promoted_ops", 2) or 0),
                        "unpromoted_ops": int(_row_value(row, "unpromoted_ops", 3) or 0),
                        "inflight_actions": 0,
                    }

                action_sql = """SELECT session_id_hash, count(*) AS inflight_actions
                                  FROM pi_version_graph_actions
                                 WHERE project=%s AND version_key=%s AND generation=%s AND state='inflight'"""
                action_params: list[Any] = [project, version, generation]
                if scoped_sessions is not None:
                    action_sql += " AND session_id_hash=ANY(%s::text[])"
                    action_params.append(scoped_sessions)
                action_sql += " GROUP BY session_id_hash"
                cur.execute(action_sql, tuple(action_params))
                for row in cur.fetchall() or ():
                    sid = str(_row_value(row, "session_id_hash", 0) or "")
                    if not sid:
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
                    entry["inflight_actions"] = int(
                        _row_value(row, "inflight_actions", 1) or 0
                    )
        return summary

    def ensure_fenced_pi_dispute(
        self, project: str, fact_id: str, support_ids: Sequence[str], reason_code: str, *,
        version_key: str, generation: int,
    ) -> dict[str, Any]:
        """Record or load a scoped dispute and report its durable action state."""
        project = _pi_require_text(project, "project")
        fact_id = _pi_require_text(fact_id, "fact_id")
        version = require_sha256(version_key, "version_key")
        reason = _pi_require_text(reason_code, "reason_code")
        if not _PI_REASON_CODE_RE.fullmatch(reason) or type(generation) is not int or generation < 1:
            raise ValueError("PI dispute reason or generation is invalid")
        ids = tuple(sorted(set(require_sha256(item, "support_id") for item in support_ids)))
        if not ids:
            raise ValueError("PI dispute requires support ids")
        correction_id = _pi_dispute_correction_id(project, version, generation, fact_id, ids, reason)
        with self._scope(write=True) as db:
            with db.cursor() as cur:
                cur.execute("""SELECT active_version_key, write_version_key, generation, transition_state
                                 FROM pi_project_version_registry WHERE project=%s FOR UPDATE""", (project,))
                registry = cur.fetchone()
                if (registry is None or _row_value(registry, "active_version_key", 0) != version
                        or _row_value(registry, "write_version_key", 1) != version
                        or _row_value(registry, "generation", 2) != generation
                        or _row_value(registry, "transition_state", 3) != "stable"):
                    raise RuntimeError("PI dispute version or generation is unavailable")
                cur.execute("""SELECT fact_id, reason_code, support_ids, state, action_id FROM pi_version_disputes
                                 WHERE project=%s AND version_key=%s AND generation=%s AND correction_id=%s
                                 FOR UPDATE""",
                            (project, version, generation, correction_id))
                existing = cur.fetchone()
                if existing is not None:
                    if (_row_value(existing, "fact_id", 0) != fact_id
                            or _row_value(existing, "reason_code", 1) != reason
                            or _json_value(_row_value(existing, "support_ids", 2)) != list(ids)
                            or _row_value(existing, "state", 3) not in ("pending", "inflight", "completed")):
                        raise RuntimeError("PI dispute identity changed")
                    if _row_value(existing, "state", 3) == "completed":
                        return {"correction_id": correction_id, "fact_id": fact_id, "reason_code": reason,
                                "support_ids": ids, "state": "completed",
                                "action_id": str(_row_value(existing, "action_id", 4) or "")}
                cur.execute("""SELECT s.support_id, s.dispute_correction_id, s.disputed_at FROM pi_version_fact_supports s
                    JOIN pi_version_window_operations o ON o.project=s.project AND o.version_key=s.version_key
                     AND o.generation=s.generation AND o.session_id_hash=s.session_id_hash
                     AND o.window_id=s.window_id AND o.operation_id=s.operation_id
                    JOIN pi_version_extraction_outputs x ON x.project=o.project AND x.version_key=o.version_key
                     AND x.generation=o.generation AND x.session_id_hash=o.session_id_hash
                     AND x.window_id=o.window_id AND x.operation_id=o.operation_id
                     AND x.lease_epoch=o.lease_epoch AND x.output_hash=o.output_hash
                    WHERE s.project=%s AND s.version_key=%s AND s.generation=%s AND s.fact_id=%s
                      AND s.entity_key='' AND s.support_id=ANY(%s::text[])
                      AND ((o.state='committed' AND o.promoted_at IS NOT NULL)
                           OR (%s AND o.state='superseded'))
                      AND EXISTS (SELECT 1 FROM jsonb_array_elements(x.output_json->'supports') AS e
                                   WHERE e->>'support_id'=s.support_id AND e->>'fact_id'=s.fact_id
                                     AND e->>'entity_key'=s.entity_key AND e->'evidence'=s.evidence_json)
                    ORDER BY s.support_id FOR UPDATE OF s""",
                    (project, version, generation, fact_id, list(ids), existing is not None))
                rows = cur.fetchall()
                if (len(rows) != len(ids) or {str(_row_value(row, "support_id", 0)) for row in rows} != set(ids)
                        or any(not ((_row_value(row, "disputed_at", 2) is None and _row_value(row, "dispute_correction_id", 1) is None)
                                   or (_row_value(row, "disputed_at", 2) is not None and _row_value(row, "dispute_correction_id", 1) == correction_id))
                               for row in rows)):
                    raise RuntimeError("PI dispute support provenance mismatch")
                cur.execute("""UPDATE pi_version_fact_supports
                                  SET disputed_at=COALESCE(disputed_at,NOW()),
                                      dispute_correction_id=%s, dispute_reason_code=%s
                                WHERE project=%s AND version_key=%s AND generation=%s
                                  AND fact_id=%s AND support_id=ANY(%s::text[])""",
                            (correction_id, reason, project, version, generation, fact_id, list(ids)))
                if cur.rowcount != len(ids):
                    raise RuntimeError("PI dispute did not cover every support")
                cur.execute("""INSERT INTO pi_version_disputes
                                  (project,version_key,generation,correction_id,fact_id,reason_code,support_ids,state)
                               VALUES (%s,%s,%s,%s,%s,%s,%s::jsonb,'pending')
                               ON CONFLICT (project,version_key,generation,correction_id) DO NOTHING""",
                            (project, version, generation, correction_id, fact_id, reason, _json_text(list(ids))))
                cur.execute("""SELECT fact_id, reason_code, support_ids, state, action_id FROM pi_version_disputes
                                 WHERE project=%s AND version_key=%s AND generation=%s AND correction_id=%s""",
                            (project, version, generation, correction_id))
                receipt = cur.fetchone()
                if (receipt is None or _row_value(receipt, "fact_id", 0) != fact_id
                        or _row_value(receipt, "reason_code", 1) != reason
                        or _json_value(_row_value(receipt, "support_ids", 2)) != list(ids)
                        or _row_value(receipt, "state", 3) not in ("pending", "inflight", "completed")):
                    raise RuntimeError("PI dispute identity changed")
                return {"correction_id": correction_id, "fact_id": fact_id, "reason_code": reason,
                        "support_ids": ids, "state": str(_row_value(receipt, "state", 3)),
                        "action_id": str(_row_value(receipt, "action_id", 4) or "")}

    def dispute_fenced_supports(
        self, project: str, fact_id: str, support_ids: Sequence[str], reason_code: str, *,
        version_key: str, generation: int,
    ) -> str:
        """Record a scoped dispute and its pending graph action atomically."""
        return str(self.ensure_fenced_pi_dispute(
            project, fact_id, support_ids, reason_code,
            version_key=version_key, generation=generation,
        )["correction_id"])

    def begin_fenced_pi_dispute_action(
        self, project: str, correction_id: str, *, version_key: str, generation: int, action_id: str,
    ) -> str:
        """Begin a dispute action, returning the durable action id a retry must finish."""
        return self._change_fenced_pi_dispute_action(project, correction_id, version_key, generation, action_id, begin=True)

    def finish_fenced_pi_dispute_action(
        self, project: str, correction_id: str, *, version_key: str, generation: int, action_id: str,
    ) -> None:
        """Finish a dispute action idempotently for the same durable action id."""
        self._change_fenced_pi_dispute_action(project, correction_id, version_key, generation, action_id, begin=False)

    def _change_fenced_pi_dispute_action(
        self, project: str, correction_id: str, version_key: str, generation: int, action_id: str, *, begin: bool,
    ) -> str:
        project = _pi_require_text(project, "project")
        correction_id = _pi_require_text(correction_id, "correction_id")
        version = require_sha256(version_key, "version_key")
        action_id = require_sha256(action_id, "action_id")
        if type(generation) is not int or generation < 1:
            raise ValueError("PI generation must be a positive integer")
        with self._scope(write=True) as db:
            with db.cursor() as cur:
                cur.execute("""SELECT generation, transition_state, active_version_key, write_version_key
                                 FROM pi_project_version_registry
                                 WHERE project=%s FOR UPDATE""", (project,))
                registry = cur.fetchone()
                if (registry is None or _row_value(registry, "generation", 0) != generation
                        or _row_value(registry, "transition_state", 1) not in ("stable", "draining")):
                    raise RuntimeError("PI dispute action generation unavailable")
                if begin and (_row_value(registry, "active_version_key", 2) != version
                              or _row_value(registry, "write_version_key", 3) != version):
                    raise RuntimeError("PI dispute action version unavailable")
                cur.execute("""SELECT state, action_id FROM pi_version_disputes
                                 WHERE project=%s AND version_key=%s AND generation=%s AND correction_id=%s
                                 FOR UPDATE""",
                            (project, version, generation, correction_id))
                row = cur.fetchone()
                if row is None:
                    raise RuntimeError("PI dispute action is unavailable or unowned")
                state = str(_row_value(row, "state", 0) or "")
                saved_action = _row_value(row, "action_id", 1)
                if begin:
                    if state == "inflight":
                        return require_sha256(saved_action, "action_id")
                    if state != "pending" and not (state == "completed" and _row_value(registry, "transition_state", 1) == "stable"):
                        raise RuntimeError("PI dispute action is unavailable or unowned")
                    cur.execute("""UPDATE pi_version_disputes SET state='inflight', action_id=%s, updated_at=NOW()
                                    WHERE project=%s AND version_key=%s AND generation=%s AND correction_id=%s
                                      AND state=%s""",
                                (action_id, project, version, generation, correction_id, state))
                    if cur.rowcount != 1:
                        raise RuntimeError("PI dispute action is unavailable or unowned")
                    return action_id
                if state == "completed" and saved_action == action_id:
                    return action_id
                if state != "inflight" or saved_action != action_id:
                    raise RuntimeError("PI dispute action is unavailable or unowned")
                cur.execute("""UPDATE pi_version_disputes SET state='completed', updated_at=NOW()
                                WHERE project=%s AND version_key=%s AND generation=%s AND correction_id=%s
                                  AND action_id=%s AND state='inflight'""",
                            (project, version, generation, correction_id, action_id))
                if cur.rowcount != 1:
                    raise RuntimeError("PI dispute action is unavailable or unowned")
                return action_id

    def pending_pi_dispute_actions(
        self, project: str, version_key: str, generation: int,
    ) -> tuple[tuple[str, str, tuple[str, ...], str], ...]:
        """Return inflight dispute actions as deterministic recovery work items."""
        project = _pi_require_text(project, "project")
        version = require_sha256(version_key, "version_key")
        if type(generation) is not int or generation < 1:
            raise ValueError("PI generation must be a positive integer")
        with self._scope(write=False) as db:
            with db.cursor() as cur:
                cur.execute("""SELECT generation, transition_state FROM pi_project_version_registry
                                 WHERE project=%s""", (project,))
                registry = cur.fetchone()
                if (registry is None or _row_value(registry, "generation", 0) != generation
                        or _row_value(registry, "transition_state", 1) not in ("stable", "draining")):
                    raise RuntimeError("PI dispute action generation unavailable")
                cur.execute("""SELECT correction_id, fact_id, support_ids, action_id, state FROM pi_version_disputes
                                 WHERE project=%s AND version_key=%s AND generation=%s AND state IN ('pending','inflight')
                                 ORDER BY correction_id""",
                            (project, version, generation))
                rows = cur.fetchall()
        recovered: list[tuple[str, str, tuple[str, ...], str]] = []
        for row in rows:
            support_ids = _json_value(_row_value(row, "support_ids", 2))
            state = str(_row_value(row, "state", 4) or "")
            action = _row_value(row, "action_id", 3)
            if (not isinstance(support_ids, list) or state not in ("pending", "inflight")
                    or (state == "pending" and action is not None)
                    or (state == "inflight" and not isinstance(action, str))):
                raise RuntimeError("PI dispute action support identity is malformed")
            recovered.append((
                _pi_require_text(_row_value(row, "correction_id", 0), "correction_id"),
                _pi_require_text(_row_value(row, "fact_id", 1), "fact_id"),
                tuple(require_sha256(item, "support_id") for item in support_ids),
                require_sha256(action, "action_id") if state == "inflight" else "",
            ))
        return tuple(recovered)

    def verify_fenced_pi_graph_stage(self, payload: Mapping[str, Any]) -> bool:
        """Verify the complete graph payload against an admitted durable receipt."""
        project = _pi_require_text(payload.get("project"), "project")
        version = require_sha256(payload.get("version_key"), "version_key")
        session = require_sha256(payload.get("session_id_hash"), "session_id_hash")
        window = require_sha256(payload.get("window_id"), "window_id")
        operation = require_sha256(payload.get("operation_id"), "operation_id")
        generation = payload.get("generation")
        if type(generation) is not int or generation < 1:
            return False
        with self._scope(write=False) as db:
            with db.cursor() as cur:
                cur.execute("""SELECT x.output_json, x.output_hash, x.window_metadata, x.target_cursor, x.lease_epoch
                                 FROM pi_project_version_registry r
                                 JOIN pi_version_window_operations o ON o.project=r.project
                                 JOIN pi_version_extraction_outputs x ON x.project=o.project AND x.version_key=o.version_key
                                  AND x.session_id_hash=o.session_id_hash AND x.generation=o.generation
                                  AND x.lease_epoch=o.lease_epoch AND x.window_id=o.window_id
                                  AND x.operation_id=o.operation_id AND x.output_hash=o.output_hash
                                 JOIN pi_version_graph_actions a ON a.project=o.project AND a.version_key=o.version_key
                                  AND a.generation=o.generation AND a.session_id_hash=o.session_id_hash
                                  AND a.window_id=o.window_id AND a.operation_id=o.operation_id
                                  AND a.phase='stage' AND a.state='inflight'
                                 JOIN pi_version_session_leases l ON l.project=a.project AND l.version_key=a.version_key
                                  AND l.session_id_hash=a.session_id_hash AND l.generation=a.generation
                                  AND l.owner=a.owner AND l.lease_epoch=a.lease_epoch
                                  AND l.committed_cursor=a.cursor_json AND l.lease_until > clock_timestamp()
                                WHERE r.project=%s AND r.write_version_key=%s AND r.generation=%s
                                  AND r.transition_state IN ('stable','draining')
                                  AND o.version_key=%s AND o.generation=%s AND o.session_id_hash=%s
                                  AND o.window_id=%s AND o.operation_id=%s AND o.state='committed'
                                  AND o.promoted_at IS NULL""",
                            (project, version, generation, version, generation, session, window, operation))
                row = cur.fetchone()
                if row is None:
                    return False
                output = _json_value(_row_value(row, "output_json", 0))
                metadata = _json_value(_row_value(row, "window_metadata", 2))
                target = _pi_cursor_dict(_row_value(row, "target_cursor", 3))
                if not isinstance(output, Mapping) or not isinstance(metadata, Mapping):
                    return False
                expected_metadata = _pi_window_metadata(metadata, project, session, window)
                rebuilt = _pi_version_safe_output(expected_metadata, output)
                if (metadata != expected_metadata or rebuilt != output
                        or _pi_version_output_hash(rebuilt, expected_metadata, target) != _row_value(row, "output_hash", 1)
                        or rebuilt["operation_id"] != operation
                        or stable_pi_version_key(rebuilt["extractor_version"], rebuilt["prompt_version"]) != version):
                    return False
                from ..llm_brain_core.pi_compact.neo4j_store import PiNeo4jStore
                receipt_lease = {"project": project, "version_key": version, "generation": generation,
                                 "session_id_hash": session, "lease_epoch": _row_value(row, "lease_epoch", 4)}
                expected = PiNeo4jStore._prepare(receipt_lease, expected_metadata, rebuilt)
                expected["payload_hash"] = hash_payload(expected)
                return dict(payload) == expected

    def verify_fenced_pi_graph_promotion(self, payload: Mapping[str, Any], graph_payload_hash: Any) -> bool:
        """승격 action과 lease, 원본 output 및 graph fingerprint를 함께 검증한다."""
        project = _pi_require_text(payload.get("project"), "project")
        version = require_sha256(payload.get("version_key"), "version_key")
        window = require_sha256(payload.get("window_id"), "window_id")
        operation = require_sha256(payload.get("operation_id"), "operation_id")
        generation, epoch = payload.get("generation"), payload.get("lease_epoch")
        if (type(generation) is not int or generation < 1 or type(epoch) is not int or epoch < 1
                or not isinstance(graph_payload_hash, str)):
            return False
        try:
            require_sha256(graph_payload_hash, "graph_payload_hash")
        except ValueError:
            return False
        superseded = list(payload.get("superseded_window_ids") or ())
        with self._scope(write=False) as db:
            with db.cursor() as cur:
                cur.execute("""SELECT x.output_json, x.output_hash, x.window_metadata, x.target_cursor,
                                      x.session_id_hash, o.superseded_window_ids
                                 FROM pi_project_version_registry r
                                 JOIN pi_version_window_operations o ON o.project=r.project
                                 JOIN pi_version_extraction_outputs x ON x.project=o.project AND x.version_key=o.version_key
                                  AND x.session_id_hash=o.session_id_hash AND x.generation=o.generation
                                  AND x.lease_epoch=o.lease_epoch AND x.window_id=o.window_id
                                  AND x.operation_id=o.operation_id AND x.output_hash=o.output_hash
                                 JOIN pi_version_graph_actions a ON a.project=o.project AND a.version_key=o.version_key
                                  AND a.generation=o.generation AND a.session_id_hash=o.session_id_hash
                                  AND a.window_id=o.window_id AND a.operation_id=o.operation_id
                                  AND a.phase='promote' AND a.state='inflight'
                                 JOIN pi_version_session_leases l ON l.project=a.project AND l.version_key=a.version_key
                                  AND l.session_id_hash=a.session_id_hash AND l.generation=a.generation
                                  AND l.owner=a.owner AND l.lease_epoch=a.lease_epoch
                                  AND l.committed_cursor=a.cursor_json AND l.lease_until > clock_timestamp()
                                WHERE r.project=%s AND r.write_version_key=%s AND r.generation=%s
                                  AND r.transition_state IN ('stable','draining')
                                  AND o.version_key=%s AND o.generation=%s AND o.lease_epoch=%s
                                  AND o.window_id=%s AND o.operation_id=%s AND o.state='committed'""",
                            (project, version, generation, version, generation, epoch, window, operation))
                row = cur.fetchone()
                if row is None or _json_value(_row_value(row, "superseded_window_ids", 5)) != superseded:
                    return False
                output = _json_value(_row_value(row, "output_json", 0))
                metadata = _json_value(_row_value(row, "window_metadata", 2))
                target = _pi_cursor_dict(_row_value(row, "target_cursor", 3))
                session = require_sha256(_row_value(row, "session_id_hash", 4), "session_id_hash")
                if not isinstance(output, Mapping) or not isinstance(metadata, Mapping):
                    return False
                expected_metadata = _pi_window_metadata(metadata, project, session, window)
                rebuilt = _pi_version_safe_output(expected_metadata, output)
                if (metadata != expected_metadata or rebuilt != output
                        or _pi_version_output_hash(rebuilt, expected_metadata, target) != _row_value(row, "output_hash", 1)
                        or rebuilt["operation_id"] != operation
                        or stable_pi_version_key(rebuilt["extractor_version"], rebuilt["prompt_version"]) != version):
                    return False
                from ..llm_brain_core.pi_compact.neo4j_store import PiNeo4jStore
                receipt_lease = {"project": project, "version_key": version, "generation": generation,
                                 "session_id_hash": session, "lease_epoch": epoch}
                return hash_payload(PiNeo4jStore._prepare(receipt_lease, expected_metadata, rebuilt)) == graph_payload_hash

    def verify_fenced_fact_replacement(
        self, project: str, *, version_key: str, generation: int, session_id_hash: str,
        window_id: str, operation_id: str, old_operation_id: str, fact_id: str,
        correction_id: str, support_ids: Sequence[str],
    ) -> bool:
        """Admit only a receipt-bound correction of fully disputed prior support."""
        project = _pi_require_text(project, "project")
        version = require_sha256(version_key, "version_key")
        session = require_sha256(session_id_hash, "session_id_hash")
        window = require_sha256(window_id, "window_id")
        operation = require_sha256(operation_id, "operation_id")
        old_operation = require_sha256(old_operation_id, "old_operation_id")
        fact = _pi_require_text(fact_id, "fact_id")
        correction = _pi_require_text(correction_id, "correction_id")
        ids = set(require_sha256(sid, "support_id") for sid in support_ids)
        if type(generation) is not int or generation < 1 or not ids or operation == old_operation:
            return False
        with self._scope(write=False) as db:
            with db.cursor() as cur:
                cur.execute("""SELECT r.generation, r.transition_state, x.output_json, x.output_hash,
                                      x.window_metadata, x.target_cursor
                                 FROM pi_project_version_registry r
                                 JOIN pi_version_window_operations o ON o.project=r.project
                                 JOIN pi_version_extraction_outputs x ON x.project=o.project
                                  AND x.version_key=o.version_key AND x.session_id_hash=o.session_id_hash
                                  AND x.generation=o.generation AND x.lease_epoch=o.lease_epoch
                                  AND x.window_id=o.window_id AND x.operation_id=o.operation_id
                                  AND x.output_hash=o.output_hash
                                 JOIN pi_version_graph_actions a ON a.project=o.project
                                  AND a.version_key=o.version_key AND a.generation=o.generation
                                  AND a.window_id=o.window_id AND a.operation_id=o.operation_id
                                  AND a.phase='stage' AND a.state='inflight'
                                 JOIN pi_version_session_leases l ON l.project=a.project
                                  AND l.version_key=a.version_key AND l.session_id_hash=a.session_id_hash
                                  AND l.generation=a.generation AND l.owner=a.owner AND l.lease_epoch=a.lease_epoch
                                  AND l.lease_until > clock_timestamp()
                                WHERE r.project=%s AND r.write_version_key=%s AND r.generation=%s
                                  AND r.transition_state IN ('stable','draining')
                                  AND o.version_key=%s AND o.session_id_hash=%s AND o.generation=%s
                                  AND o.window_id=%s AND o.operation_id=%s AND o.state='committed'
                                  AND o.promoted_at IS NULL AND o.superseded_window_ids @> jsonb_build_array(%s::text)""",
                            (project, version, generation, version, session, generation, window, operation, window))
                row = cur.fetchone()
                if row is None:
                    return False
                output = _json_value(_row_value(row, "output_json", 2))
                metadata = _json_value(_row_value(row, "window_metadata", 4))
                target = _pi_cursor_dict(_row_value(row, "target_cursor", 5))
                if not isinstance(output, Mapping) or not isinstance(metadata, Mapping):
                    return False
                rebuilt = _pi_version_safe_output(metadata, output)
                expected_metadata = _pi_window_metadata(metadata, project, session, window)
                if (rebuilt != output or metadata != expected_metadata
                        or _pi_version_output_hash(rebuilt, expected_metadata, target) != _row_value(row, "output_hash", 3)
                        or rebuilt["operation_kind"] != "correction" or rebuilt["correction_id"] != correction
                        or stable_operation_id(window, rebuilt["extractor_version"], rebuilt["prompt_version"],
                                               "correction", correction) != operation
                        or not any(item.get("fact_id") == fact for item in rebuilt["facts"])):
                    return False
                cur.execute("""SELECT s.support_id FROM pi_version_fact_supports s
                                 JOIN pi_version_window_operations o ON o.project=s.project
                                  AND o.version_key=s.version_key AND o.generation=s.generation
                                  AND o.session_id_hash=s.session_id_hash AND o.window_id=s.window_id
                                  AND o.operation_id=s.operation_id AND o.state='committed' AND o.promoted_at IS NOT NULL
                                 JOIN pi_version_disputes d ON d.project=s.project AND d.version_key=s.version_key
                                  AND d.generation=s.generation AND d.correction_id=s.dispute_correction_id
                                  AND d.fact_id=s.fact_id AND d.state='completed'
                                 JOIN pi_version_extraction_outputs x ON x.project=o.project AND x.version_key=o.version_key
                                  AND x.session_id_hash=o.session_id_hash AND x.generation=o.generation
                                  AND x.lease_epoch=o.lease_epoch AND x.window_id=o.window_id
                                  AND x.operation_id=o.operation_id AND x.output_hash=o.output_hash
                                WHERE s.project=%s AND s.version_key=%s AND s.generation=%s AND s.session_id_hash=%s
                                  AND s.window_id=%s AND s.operation_id=%s AND s.fact_id=%s AND s.entity_key=''
                                  AND s.disputed_at IS NOT NULL AND s.dispute_correction_id=%s
                                  AND EXISTS (SELECT 1 FROM jsonb_array_elements(x.output_json->'supports') AS e
                                       WHERE e->>'support_id'=s.support_id AND e->>'fact_id'=s.fact_id
                                         AND e->'evidence'=s.evidence_json)""",
                            (project, version, generation, session, window, old_operation, fact, correction))
                return {str(_row_value(item, "support_id", 0)) for item in cur.fetchall()} == ids

    def verify_fenced_fact_supersession(
        self, project: str, *, version_key: str, generation: int, session_id_hash: str,
        window_id: str, operation_id: str, old_operation_id: str, fact_id: str,
        correction_id: str, support_ids: Sequence[str],
    ) -> bool:
        """Admit correction carry-over only inside the receipt's supersession coverage."""
        project = _pi_require_text(project, "project")
        version = require_sha256(version_key, "version_key")
        session = require_sha256(session_id_hash, "session_id_hash")
        window = require_sha256(window_id, "window_id")
        operation = require_sha256(operation_id, "operation_id")
        old_operation = require_sha256(old_operation_id, "old_operation_id")
        fact = _pi_require_text(fact_id, "fact_id")
        correction = _pi_require_text(correction_id, "correction_id")
        ids = set(require_sha256(sid, "support_id") for sid in support_ids)
        if type(generation) is not int or generation < 1 or not ids or operation == old_operation:
            return False
        with self._scope(write=False) as db:
            with db.cursor() as cur:
                cur.execute("""SELECT r.generation, r.transition_state, x.output_json, x.output_hash,
                                      x.window_metadata, x.target_cursor, o.superseded_window_ids
                                 FROM pi_project_version_registry r
                                 JOIN pi_version_window_operations o ON o.project=r.project
                                 JOIN pi_version_extraction_outputs x ON x.project=o.project
                                  AND x.version_key=o.version_key AND x.session_id_hash=o.session_id_hash
                                  AND x.generation=o.generation AND x.lease_epoch=o.lease_epoch
                                  AND x.window_id=o.window_id AND x.operation_id=o.operation_id
                                  AND x.output_hash=o.output_hash
                                 JOIN pi_version_graph_actions a ON a.project=o.project
                                  AND a.version_key=o.version_key AND a.generation=o.generation
                                  AND a.window_id=o.window_id AND a.operation_id=o.operation_id
                                  AND a.phase='stage' AND a.state='inflight'
                                 JOIN pi_version_session_leases l ON l.project=a.project
                                  AND l.version_key=a.version_key AND l.session_id_hash=a.session_id_hash
                                  AND l.generation=a.generation AND l.owner=a.owner AND l.lease_epoch=a.lease_epoch
                                  AND l.lease_until > clock_timestamp()
                                WHERE r.project=%s AND r.write_version_key=%s AND r.generation=%s
                                  AND r.transition_state IN ('stable','draining')
                                  AND o.version_key=%s AND o.session_id_hash=%s AND o.generation=%s
                                  AND o.window_id=%s AND o.operation_id=%s AND o.state='committed'
                                  AND o.promoted_at IS NULL AND o.superseded_window_ids @> jsonb_build_array(%s::text)""",
                            (project, version, generation, version, session, generation, window, operation, window))
                row = cur.fetchone()
                if row is None:
                    return False
                output = _json_value(_row_value(row, "output_json", 2))
                metadata = _json_value(_row_value(row, "window_metadata", 4))
                target = _pi_cursor_dict(_row_value(row, "target_cursor", 5))
                superseded = _json_value(_row_value(row, "superseded_window_ids", 6))
                if not isinstance(output, Mapping) or not isinstance(metadata, Mapping) or not isinstance(superseded, list):
                    return False
                rebuilt = _pi_version_safe_output(metadata, output)
                expected_metadata = _pi_window_metadata(metadata, project, session, window)
                try:
                    superseded_windows = {require_sha256(item, "superseded_window_id") for item in superseded}
                except ValueError:
                    return False
                if (rebuilt != output or metadata != expected_metadata
                        or _pi_version_output_hash(rebuilt, expected_metadata, target) != _row_value(row, "output_hash", 3)
                        or rebuilt["operation_kind"] != "correction" or rebuilt["correction_id"] != correction
                        or stable_operation_id(window, rebuilt["extractor_version"], rebuilt["prompt_version"],
                                               "correction", correction) != operation
                        or window not in superseded_windows
                        or not any(item.get("fact_id") == fact for item in rebuilt["facts"])):
                    return False
                cur.execute("""SELECT 1 FROM pi_version_disputes
                                 WHERE project=%s AND version_key=%s AND generation=%s
                                   AND correction_id=%s AND state='completed'""",
                            (project, version, generation, correction))
                if cur.fetchone() is None:
                    return False
                cur.execute("""SELECT DISTINCT o.window_id
                                 FROM pi_version_window_operations o
                                 JOIN pi_version_extraction_outputs x ON x.project=o.project
                                  AND x.version_key=o.version_key AND x.session_id_hash=o.session_id_hash
                                  AND x.generation=o.generation AND x.lease_epoch=o.lease_epoch
                                  AND x.window_id=o.window_id AND x.operation_id=o.operation_id
                                  AND x.output_hash=o.output_hash
                                WHERE o.project=%s AND o.version_key=%s AND o.session_id_hash=%s
                                  AND o.generation=%s AND o.operation_id=%s
                                  AND o.state='committed' AND o.promoted_at IS NOT NULL""",
                            (project, version, session, generation, old_operation))
                old_windows = {str(_row_value(item, "window_id", 0)) for item in cur.fetchall()}
                if len(old_windows) != 1 or not old_windows <= superseded_windows:
                    return False
                cur.execute("""SELECT s.support_id, o.window_id FROM pi_version_fact_supports s
                                 JOIN pi_version_window_operations o ON o.project=s.project
                                  AND o.version_key=s.version_key AND o.generation=s.generation
                                  AND o.session_id_hash=s.session_id_hash AND o.window_id=s.window_id
                                  AND o.operation_id=s.operation_id AND o.state='committed' AND o.promoted_at IS NOT NULL
                                 JOIN pi_version_extraction_outputs x ON x.project=o.project AND x.version_key=o.version_key
                                  AND x.session_id_hash=o.session_id_hash AND x.generation=o.generation
                                  AND x.lease_epoch=o.lease_epoch AND x.window_id=o.window_id
                                  AND x.operation_id=o.operation_id AND x.output_hash=o.output_hash
                                WHERE s.project=%s AND s.version_key=%s AND s.generation=%s AND s.session_id_hash=%s
                                  AND s.fact_id=%s AND s.entity_key='' AND s.support_id=ANY(%s::text[])
                                  AND s.disputed_at IS NULL
                                  AND EXISTS (SELECT 1 FROM jsonb_array_elements(x.output_json->'supports') AS e
                                       WHERE e->>'support_id'=s.support_id AND e->>'fact_id'=s.fact_id
                                         AND e->'evidence'=s.evidence_json)""",
                            (project, version, generation, session, fact, list(ids)))
                rows = cur.fetchall()
                if {str(_row_value(item, "support_id", 0)) for item in rows} != ids:
                    return False
                return all(str(_row_value(item, "window_id", 1)) in superseded_windows for item in rows)

    def verify_fenced_pi_supports(
        self, project: str, supports: Sequence[tuple[str, str, str]], *,
        version_key: str, generation: int, session_id_hash: str | None = None,
        allow_disputed: bool = False, correction_id: str | None = None,
        allow_unpromoted: bool = False,
    ) -> set[str]:
        """Verify version, generation, session and promoted PG provenance together."""
        project = _pi_require_text(project, "project")
        version = require_sha256(version_key, "version_key")
        session = require_sha256(session_id_hash, "session_id_hash") if session_id_hash else None
        if allow_disputed and not correction_id:
            raise ValueError("PI dispute verification requires a correction id")
        if type(generation) is not int or generation < 1:
            raise ValueError("PI generation must be a positive integer")
        triples = tuple(dict.fromkeys(tuple(item) for item in supports))
        for triple in triples:
            if len(triple) != 3:
                raise ValueError("PI support verification requires triples")
            for field, value in zip(("window_id", "operation_id", "support_id"), triple):
                require_sha256(value, field)
        with self._scope(write=False) as db:
            with db.cursor() as cur:
                cur.execute("""SELECT active_version_key, write_version_key, generation, transition_state
                                 FROM pi_project_version_registry WHERE project=%s""", (project,))
                registry = cur.fetchone()
                key = "write_version_key" if allow_unpromoted or allow_disputed else "active_version_key"
                index = 1 if allow_unpromoted or allow_disputed else 0
                state = _row_value(registry, "transition_state", 3) if registry is not None else None
                if (registry is None or _row_value(registry, key, index) != version
                        or _row_value(registry, "generation", 2) != generation
                        or (allow_disputed and _row_value(registry, "active_version_key", 0) != version)
                        or state not in (("stable", "draining") if allow_disputed or allow_unpromoted else ("stable",))):
                    raise RuntimeError("PI active version or generation is unavailable")
                if not triples:
                    return set()
                placeholders = ", ".join(["(%s,%s,%s)"] * len(triples))
                params: list[Any] = [project, version, generation, session, session,
                                     allow_disputed, correction_id, allow_disputed, allow_unpromoted]
                for triple in triples:
                    params.extend(triple)
                cur.execute(f"""SELECT s.support_id FROM pi_version_fact_supports s
                    JOIN pi_version_window_operations o
                      ON o.project=s.project AND o.version_key=s.version_key
                     AND o.generation=s.generation AND o.session_id_hash=s.session_id_hash
                     AND o.window_id=s.window_id AND o.operation_id=s.operation_id
                    JOIN pi_version_extraction_outputs x
                      ON x.project=o.project AND x.version_key=o.version_key
                     AND x.generation=o.generation AND x.session_id_hash=o.session_id_hash
                     AND x.window_id=o.window_id AND x.operation_id=o.operation_id
                     AND x.lease_epoch=o.lease_epoch AND x.output_hash=o.output_hash
                   WHERE s.project=%s AND s.version_key=%s AND s.generation=%s
                     AND (CAST(%s AS text) IS NULL OR s.session_id_hash=%s)
                     AND ((%s AND s.disputed_at IS NOT NULL AND s.dispute_correction_id=%s
                           AND EXISTS (SELECT 1 FROM pi_version_disputes d
                              WHERE d.project=s.project AND d.version_key=s.version_key
                                AND d.generation=s.generation AND d.correction_id=s.dispute_correction_id
                                AND d.state='inflight'))
                          OR (NOT %s AND s.disputed_at IS NULL))
                     AND o.state='committed'
                     AND (o.promoted_at IS NOT NULL OR (%s AND EXISTS (
                         SELECT 1 FROM pi_version_graph_actions a
                         JOIN pi_version_session_leases l ON l.project=a.project AND l.version_key=a.version_key
                          AND l.session_id_hash=a.session_id_hash AND l.generation=a.generation
                          AND l.owner=a.owner AND l.lease_epoch=a.lease_epoch
                          AND l.committed_cursor=a.cursor_json AND l.lease_until > clock_timestamp()
                         WHERE a.project=o.project
                           AND a.version_key=o.version_key AND a.generation=o.generation
                           AND a.session_id_hash=o.session_id_hash
                           AND a.window_id=o.window_id AND a.operation_id=o.operation_id
                           AND a.phase='promote' AND a.state='inflight')))
                     AND EXISTS (SELECT 1 FROM jsonb_array_elements(x.output_json->'supports') AS e
                                  WHERE e->>'support_id'=s.support_id AND e->>'fact_id'=s.fact_id
                                    AND e->>'entity_key'=s.entity_key
                                    AND e->'evidence'=s.evidence_json)
                     AND (s.window_id,s.operation_id,s.support_id) IN (VALUES {placeholders})""",
                    tuple(params),
                )
                rows = cur.fetchall()
        return {str(_row_value(row, "support_id", 0)) for row in rows}

    def acquire_pi_session_lease(
        self,
        project: str,
        session_id_hash: str,
        owner: str,
        ttl_seconds: int,
    ) -> WindowLease | None:
        """Fence a Pi session. A live lease held by another owner is refused."""

        project = _pi_require_text(project, "project")
        session_id_hash = _pi_require_text(session_id_hash, "session_id_hash")
        owner = _pi_require_text(owner, "owner")
        ttl = _pi_nonnegative_int(ttl_seconds, "ttl_seconds")
        if ttl < 1:
            raise ValueError("PI ttl_seconds must be positive")
        initial_cursor = _json_text(
            _pi_cursor_dict(
                {
                    "source_ordinal": 0,
                    "redacted_utf8_offset": 0,
                    "prefix_digest": GENESIS_CURSOR_PREFIX_DIGEST,
                }
            )
        )
        with self._scope(write=True) as db:
            with db.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO pi_session_leases (
                        project, session_id_hash, owner, lease_epoch, lease_until,
                        committed_cursor, prefix_digest, created_at, updated_at
                    ) VALUES (
                        %s, %s, %s, 1, clock_timestamp() + (%s * INTERVAL '1 second'),
                        %s::jsonb, %s, NOW(), NOW()
                    )
                    ON CONFLICT (project, session_id_hash) DO UPDATE SET
                        lease_epoch = CASE
                            WHEN pi_session_leases.lease_until > clock_timestamp()
                             AND pi_session_leases.owner = EXCLUDED.owner
                            THEN pi_session_leases.lease_epoch
                            ELSE pi_session_leases.lease_epoch + 1
                        END,
                        owner = EXCLUDED.owner,
                        lease_until = clock_timestamp() + (%s * INTERVAL '1 second'),
                        updated_at = NOW()
                    WHERE pi_session_leases.lease_until <= clock_timestamp()
                       OR pi_session_leases.owner = EXCLUDED.owner
                    RETURNING project, session_id_hash, owner, lease_epoch,
                              lease_until, committed_cursor, prefix_digest
                    """,
                    (project, session_id_hash, owner, ttl, initial_cursor,
                     GENESIS_CURSOR_PREFIX_DIGEST, ttl),
                )
                row = cur.fetchone()
        if row is None:
            return None
        return _pi_lease_from_row(row)

    def save_durable_pi_extraction(
        self,
        lease: WindowLease,
        window: ExtractionWindow,
        result: ExtractionResult,
    ) -> None:
        """Persist a public-safe extraction output under a live lease epoch."""

        project, session, owner, epoch = _pi_lease_identity(lease)
        window_id = _pi_require_text(_pi_get(window, "window_id"), "window_id")
        if _pi_require_text(_pi_get(window, "project"), "window project") != project:
            raise ValueError("PI window project does not match lease")
        if _pi_require_text(_pi_get(window, "session_id_hash"), "window session") != session:
            raise ValueError("PI window session does not match lease")
        output = _pi_safe_output(window, result)
        operation_id = output["operation_id"]
        output_text = _json_text(output)
        output_hash = hashlib.sha256(output_text.encode("utf-8")).hexdigest()
        ensure_public_safe(output, "pi_extraction_output")

        with self._scope(write=True) as db:
            with db.cursor() as cur:
                cur.execute(
                    """
                    SELECT lease_epoch
                      FROM pi_session_leases
                     WHERE project = %s
                       AND session_id_hash = %s
                       AND owner = %s
                       AND lease_epoch = %s
                       AND lease_until > clock_timestamp()
                       FOR UPDATE
                    """,
                    (project, session, owner, epoch),
                )
                if cur.fetchone() is None:
                    raise RuntimeError("PI lease is stale or no longer owned")
                cur.execute(
                    """
                    INSERT INTO pi_extraction_outputs (
                        operation_id, window_id, project, session_id_hash,
                        lease_epoch, output_json, output_hash, created_at
                    ) VALUES (%s, %s, %s, %s, %s, %s::jsonb, %s, NOW())
                    ON CONFLICT (operation_id, window_id) DO NOTHING
                    """,
                    (
                        operation_id,
                        window_id,
                        project,
                        session,
                        epoch,
                        output_text,
                        output_hash,
                    ),
                )
                cur.execute(
                    """
                    SELECT output_hash
                      FROM pi_extraction_outputs
                     WHERE operation_id = %s
                       AND window_id = %s
                       AND lease_epoch = %s
                    """,
                    (operation_id, window_id, epoch),
                )
                stored = cur.fetchone()
                if stored is None or str(_row_value(stored, "output_hash", 0)) != output_hash:
                    raise RuntimeError("PI durable output identity changed")

    def commit_pi_window_operation(
        self,
        lease: WindowLease,
        window_id: str,
        operation_id: str,
        new_cursor: SourceCursor,
        superseded_window_ids: Sequence[str] = (),
    ) -> None:
        """Advance the cursor and commit the receipt in one lease-fenced CAS."""

        project, session, owner, epoch = _pi_lease_identity(lease)
        window_id = _pi_require_text(window_id, "window_id")
        operation_id = _pi_require_text(operation_id, "operation_id")
        canonical_cursor = _pi_cursor_from_value(new_cursor)
        cursor = asdict(canonical_cursor)
        cursor_text = _json_text(cursor)
        prefix_digest = canonical_cursor.prefix_digest
        superseded = tuple(
            dict.fromkeys(
                _pi_require_text(item, "superseded_window_id")
                for item in _pi_sequence(superseded_window_ids, "superseded_window_ids")
            )
        )
        receipt = {
            "window_id": window_id,
            "operation_id": operation_id,
            "lease_epoch": epoch,
            "cursor": cursor,
            "superseded_window_ids": list(superseded),
        }
        ensure_public_safe(receipt, "pi_window_receipt")
        receipt_text = _json_text(receipt)

        with self._scope(write=True) as db:
            with db.cursor() as cur:
                cur.execute(
                    """
                    UPDATE pi_session_leases
                       SET committed_cursor = %s::jsonb,
                           prefix_digest = %s,
                           updated_at = NOW()
                     WHERE project = %s
                       AND session_id_hash = %s
                       AND owner = %s
                       AND lease_epoch = %s
                       AND lease_until > clock_timestamp()
                       AND (
                            committed_cursor IS NULL
                            OR COALESCE((committed_cursor->>'source_ordinal')::bigint, 0) < %s
                            OR (
                                COALESCE((committed_cursor->>'source_ordinal')::bigint, 0) = %s
                                AND COALESCE(
                                    (committed_cursor->>'redacted_utf8_offset')::bigint,
                                    (committed_cursor->>'redacted_utf8_end')::bigint,
                                    0
                                ) <= %s
                            )
                       )
                    RETURNING lease_epoch
                    """,
                    (
                        cursor_text,
                        prefix_digest,
                        project,
                        session,
                        owner,
                        epoch,
                        cursor["source_ordinal"],
                        cursor["source_ordinal"],
                        cursor["redacted_utf8_offset"],
                    ),
                )
                if cur.fetchone() is None:
                    raise RuntimeError("PI lease is stale or cursor cannot move backwards")

                cur.execute(
                    """
                    SELECT output_json, output_hash
                      FROM pi_extraction_outputs
                     WHERE operation_id = %s
                       AND window_id = %s
                       AND lease_epoch = %s
                    """,
                    (operation_id, window_id, epoch),
                )
                stored = cur.fetchone()
                if stored is None:
                    raise RuntimeError("PI durable output is missing for this operation")
                output_hash = str(_row_value(stored, "output_hash", 1))
                raw_output = _json_value(_row_value(stored, "output_json", 0))
                if not isinstance(raw_output, dict):
                    raise RuntimeError("PI durable output is malformed")

                cur.execute(
                    """
                    INSERT INTO pi_window_operations (
                        project, window_id, operation_id, lease_epoch, state,
                        cursor_json, prefix_digest, output_hash, receipt_json,
                        committed_at, created_at, updated_at
                    ) VALUES (
                        %s, %s, %s, %s, 'committed', %s::jsonb, %s, %s,
                        %s::jsonb, NOW(), NOW(), NOW()
                    )
                    ON CONFLICT (project, window_id, operation_id) DO UPDATE SET
                        state = CASE
                            WHEN pi_window_operations.state = 'superseded'
                            THEN 'superseded' ELSE 'committed'
                        END,
                        receipt_json = EXCLUDED.receipt_json,
                        updated_at = NOW()
                    """,
                    (
                        project,
                        window_id,
                        operation_id,
                        epoch,
                        cursor_text,
                        prefix_digest,
                        output_hash,
                        receipt_text,
                    ),
                )

                for support in _pi_sequence(raw_output.get("supports"), "supports"):
                    if not isinstance(support, Mapping):
                        raise RuntimeError("PI durable support is malformed")
                    fact_id = _pi_require_text(support.get("fact_id"), "support fact_id")
                    support_id = _pi_require_text(support.get("support_id"), "support_id")
                    evidence = _pi_evidence_dict(support.get("evidence"))
                    cur.execute(
                        """
                        INSERT INTO pi_fact_supports (
                            project, support_id, fact_id, window_id, operation_id,
                            lease_epoch, evidence_json, created_at
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s::jsonb, NOW())
                        ON CONFLICT (project, support_id) DO NOTHING
                        """,
                        (
                            project,
                            support_id,
                            fact_id,
                            window_id,
                            operation_id,
                            epoch,
                            _json_text(evidence),
                        ),
                    )

                if superseded:
                    cur.execute(
                        """
                        UPDATE pi_window_operations
                           SET state = 'superseded', updated_at = NOW()
                         WHERE project = %s
                           AND window_id = ANY(%s::text[])
                           AND window_id <> %s
                           AND state = 'committed'
                        """,
                        (project, list(superseded), window_id),
                    )

    def verify_committed_pi_supports(
        self,
        project: str,
        supports: Sequence[tuple[str, str, str]] | set[tuple[str, str, str]],
    ) -> set[str]:
        """One batched PG check: committed, active, undisputed support only."""

        project = _pi_require_text(project, "project")
        if isinstance(supports, (set, frozenset)):
            raw = tuple(supports)
        else:
            raw = _pi_sequence(supports, "supports")
        triples: list[tuple[str, str, str]] = []
        for triple in raw:
            parts = tuple(triple) if isinstance(triple, (list, tuple)) else ()
            if len(parts) != 3:
                raise ValueError("PI support verification tuple must have three fields")
            triples.append(
                (
                    _pi_require_text(parts[0], "window_id"),
                    _pi_require_text(parts[1], "operation_id"),
                    _pi_require_text(parts[2], "support_id"),
                )
            )
        unique = tuple(dict.fromkeys(triples))
        if not unique:
            return set()
        placeholders = ", ".join(["(%s, %s, %s)"] * len(unique))
        params: list[Any] = [project]
        for window_id, operation_id, support_id in unique:
            params.extend((window_id, operation_id, support_id))
        with self._scope(write=False) as db:
            with db.cursor() as cur:
                cur.execute(
                    f"""
                    SELECT s.support_id
                      FROM pi_fact_supports s
                      JOIN pi_window_operations o
                        ON o.project = s.project
                       AND o.window_id = s.window_id
                       AND o.operation_id = s.operation_id
                     WHERE s.project = %s
                       AND s.disputed_at IS NULL
                       AND o.state = 'committed'
                       AND (s.window_id, s.operation_id, s.support_id) IN (
                           VALUES {placeholders}
                       )
                    """,
                    tuple(params),
                )
                rows = cur.fetchall()
        return {str(_row_value(row, "support_id", 0)) for row in rows}
