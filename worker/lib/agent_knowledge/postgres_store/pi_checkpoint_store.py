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
    SourceCursor,
    WindowLease,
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


def _pi_timestamp_text(value: Any, field: str = "lease_until") -> str:
    """Canonical WindowLease stores lease_until as an ISO-8601 string."""
    if isinstance(value, datetime):
        instant = value if value.tzinfo is not None else value.replace(tzinfo=timezone.utc)
        return instant.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
    return _pi_require_text(value, field)


@dataclass(frozen=True)
class PiExtractionVersionPair:
    """Version pair projected from durable extraction output, not operation receipt."""

    extractor_version: str | None
    prompt_version: str | None

    def __post_init__(self) -> None:
        if self.extractor_version is not None:
            _pi_require_text(self.extractor_version, "extractor_version")
        if self.prompt_version is not None:
            _pi_require_text(self.prompt_version, "prompt_version")


@dataclass(frozen=True)
class PiSessionCheckpointSnapshot:
    """Read-only per-session checkpoint facts used by pending-only selection.

    ``lease_present`` means a durable lease row exists.  ``lease_live`` is the
    database-clock comparison at read time; it is an input fact for a later
    classifier, not a completion or scheduling decision by this API.
    """

    project: str
    session_id_hash: str
    lease_present: bool
    lease: WindowLease | None
    lease_live: bool
    committed_operation_count: int
    committed_unpromoted_operation_count: int
    superseded_operation_count: int
    committed_version_pairs: tuple[PiExtractionVersionPair, ...]

    def __post_init__(self) -> None:
        _pi_require_text(self.project, "project")
        require_sha256(self.session_id_hash, "session_id_hash")
        if not isinstance(self.lease_present, bool):
            raise ValueError("PI lease_present must be a bool")
        if not isinstance(self.lease_live, bool):
            raise ValueError("PI lease_live must be a bool")
        if self.lease_present != (self.lease is not None):
            raise ValueError("PI lease presence does not match lease row")
        if self.lease is not None:
            if not isinstance(self.lease, WindowLease):
                raise ValueError("PI lease must be a WindowLease")
            if (
                self.lease.project != self.project
                or self.lease.session_id_hash != self.session_id_hash
            ):
                raise ValueError("PI lease identity does not match snapshot")
        elif self.lease_live:
            raise ValueError("PI lease cannot be live when no lease row exists")
        for label in (
            "committed_operation_count",
            "committed_unpromoted_operation_count",
            "superseded_operation_count",
        ):
            object.__setattr__(
                self,
                label,
                _pi_nonnegative_int(getattr(self, label), label),
            )
        if self.committed_unpromoted_operation_count > self.committed_operation_count:
            raise ValueError("PI committed-unpromoted count exceeds committed count")
        pairs = _pi_sequence(self.committed_version_pairs, "committed_version_pairs")
        if any(not isinstance(item, PiExtractionVersionPair) for item in pairs):
            raise ValueError("PI committed_version_pairs must contain version pairs")
        object.__setattr__(self, "committed_version_pairs", pairs)


def _pi_version_pair_from_value(value: Any) -> PiExtractionVersionPair:
    """Project one SQL JSON pair without inventing missing version values."""

    data = _json_value(value) if isinstance(value, str) else value
    if not isinstance(data, Mapping):
        raise RuntimeError("PI checkpoint version pair is malformed")
    extractor_version = data.get("extractor_version")
    prompt_version = data.get("prompt_version")
    return PiExtractionVersionPair(
        extractor_version=(
            _pi_require_text(extractor_version, "extractor_version")
            if extractor_version is not None
            else None
        ),
        prompt_version=(
            _pi_require_text(prompt_version, "prompt_version")
            if prompt_version is not None
            else None
        ),
    )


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


class PiCheckpointStore:
    """Pi graph checkpoint CAS operations mixed into ``PgVectorStore``.

    Every method is a real PostgreSQL CAS; no in-memory store or simulated
    success path exists here.
    """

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

    def load_pi_session_checkpoint_snapshot(
        self,
        project: str,
        session_id_hashes: Sequence[str],
    ) -> dict[tuple[str, str], PiSessionCheckpointSnapshot]:
        """Load lease and operation rollup facts in one read-only query.

        ``pi_window_operations`` has neither ``session_id_hash`` nor version
        columns.  The rollup therefore uses the same ``pi_extraction_outputs``
        join as the unpromoted recovery path and projects only scalar version
        keys from ``output_json``; receipt/output payloads never leave this API.
        """

        project = _pi_require_text(project, "project")
        sessions = tuple(
            dict.fromkeys(
                require_sha256(item, "session_id_hash")
                for item in _pi_sequence(session_id_hashes, "session_id_hashes")
            )
        )
        if not sessions:
            return {}
        requested = set(sessions)
        with self._scope(write=False) as db:
            with db.cursor() as cur:
                cur.execute(
                    """
                    WITH requested AS (
                        SELECT input.session_id_hash, input.input_ordinal
                          FROM unnest(%s::text[]) WITH ORDINALITY
                            AS input(session_id_hash, input_ordinal)
                    ),
                    operation_rows AS (
                        SELECT x.session_id_hash,
                               o.state,
                               o.promoted_at,
                               x.output_json->>'extractor_version' AS extractor_version,
                               x.output_json->>'prompt_version' AS prompt_version
                          FROM pi_window_operations o
                          JOIN pi_extraction_outputs x
                            ON x.project = o.project
                           AND x.window_id = o.window_id
                           AND x.operation_id = o.operation_id
                          JOIN requested r
                            ON r.session_id_hash = x.session_id_hash
                         WHERE o.project = %s
                    ),
                    operation_rollup AS (
                        SELECT session_id_hash,
                               COUNT(*) FILTER (WHERE state = 'committed')
                                   AS committed_operation_count,
                               COUNT(*) FILTER (
                                   WHERE state = 'committed' AND promoted_at IS NULL
                               ) AS committed_unpromoted_operation_count,
                               COUNT(*) FILTER (WHERE state = 'superseded')
                                   AS superseded_operation_count
                          FROM operation_rows
                         GROUP BY session_id_hash
                    ),
                    version_pairs AS (
                        SELECT session_id_hash,
                               jsonb_agg(
                                   jsonb_build_object(
                                       'extractor_version', committed_pairs.extractor_version,
                                       'prompt_version', committed_pairs.prompt_version
                                   )
                                   ORDER BY committed_pairs.extractor_version,
                                            committed_pairs.prompt_version
                               ) AS pairs
                          FROM (
                              SELECT DISTINCT session_id_hash,
                                     extractor_version,
                                     prompt_version
                                FROM operation_rows
                               WHERE state = 'committed'
                          ) committed_pairs
                         GROUP BY session_id_hash
                    )
                    SELECT r.session_id_hash,
                           (l.session_id_hash IS NOT NULL) AS lease_present,
                           l.owner,
                           l.lease_epoch,
                           l.lease_until,
                           COALESCE((l.lease_until > clock_timestamp()), FALSE) AS lease_live,
                           l.committed_cursor,
                           l.prefix_digest,
                           COALESCE(ro.committed_operation_count, 0)
                               AS committed_operation_count,
                           COALESCE(ro.committed_unpromoted_operation_count, 0)
                               AS committed_unpromoted_operation_count,
                           COALESCE(ro.superseded_operation_count, 0)
                               AS superseded_operation_count,
                           COALESCE(vp.pairs, '[]'::jsonb) AS committed_version_pairs
                      FROM requested r
                      LEFT JOIN pi_session_leases l
                        ON l.project = %s
                       AND l.session_id_hash = r.session_id_hash
                      LEFT JOIN operation_rollup ro
                        ON ro.session_id_hash = r.session_id_hash
                      LEFT JOIN version_pairs vp
                        ON vp.session_id_hash = r.session_id_hash
                     ORDER BY r.input_ordinal
                    """,
                    (list(sessions), project, project),
                )
                rows = cur.fetchall()

        if len(rows) != len(sessions):
            raise RuntimeError("PI checkpoint snapshot row cardinality changed")
        seen: set[str] = set()
        snapshots: dict[tuple[str, str], PiSessionCheckpointSnapshot] = {}
        for row in rows:
            session = str(_row_value(row, "session_id_hash", 0) or "")
            if session not in requested or session in seen:
                raise RuntimeError("PI checkpoint snapshot row cardinality changed")
            seen.add(session)
            lease_present = bool(_row_value(row, "lease_present", 1, False))
            lease = None
            if lease_present:
                lease = _pi_lease_from_row(
                    {
                        "project": project,
                        "session_id_hash": session,
                        "owner": _row_value(row, "owner", 2),
                        "lease_epoch": _row_value(row, "lease_epoch", 3),
                        "lease_until": _row_value(row, "lease_until", 4),
                        "committed_cursor": _row_value(row, "committed_cursor", 6),
                        "prefix_digest": _row_value(row, "prefix_digest", 7),
                    }
                )
            raw_pairs = _json_value(_row_value(row, "committed_version_pairs", 11, ()))
            if raw_pairs in (None, ""):
                raw_pairs = ()
            if not isinstance(raw_pairs, (list, tuple)):
                raise RuntimeError("PI checkpoint version pairs are malformed")
            version_pairs = tuple(
                dict.fromkeys(_pi_version_pair_from_value(item) for item in raw_pairs)
            )
            snapshot = PiSessionCheckpointSnapshot(
                project=project,
                session_id_hash=session,
                lease_present=lease_present,
                lease=lease,
                lease_live=bool(_row_value(row, "lease_live", 5, False)),
                committed_operation_count=_row_value(
                    row, "committed_operation_count", 8, 0
                ),
                committed_unpromoted_operation_count=_row_value(
                    row, "committed_unpromoted_operation_count", 9, 0
                ),
                superseded_operation_count=_row_value(
                    row, "superseded_operation_count", 10, 0
                ),
                committed_version_pairs=version_pairs,
            )
            ensure_public_safe(asdict(snapshot), "pi_session_checkpoint_snapshot")
            snapshots[(project, session)] = snapshot
        if seen != requested:
            raise RuntimeError("PI checkpoint snapshot row cardinality changed")
        return snapshots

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
