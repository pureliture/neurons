"""Neo4j CSV export -> PG graph_nodes/graph_edges migration sidecar (W2 spike).

Offline, file-input only: no Neo4j/PG connection is opened by the parsing and
normalization path. Loading goes through a caller-supplied sink object exposing
W1's ``PgGraphStore`` batch surface (``upsert_nodes_batch`` /
``upsert_edges_batch``); ``PgGraphStore`` itself is imported lazily, only when
the CLI is given ``--dsn``.

Node identity (deterministic, rerun-safe)::

    node_id = 'sha256:' + sha256(label + '\\x1f' + project + '\\x1f'
                                 + version_key + '\\x1f' + natural_key)

Natural keys follow the Pi label scheme in
``llm_brain_core/pi_compact/neo4j_store.py`` (PiFact.fact_id,
PiEntity.canonical_key, PiSupport.support_id, PiSession.session_id_hash,
PiEvent.event_id, PiOperation.operation_id) with a generic fallback chain for
unmapped labels. Rows that cannot be normalized are NOT fail-closed: they land
in the report as dead letters carrying only a row digest + reason_code.

Redaction contract (mirrors graph_replay.py): reports, errors and CLI output
contain only digests, reason codes and counts -- never raw row values, labels
values beyond the label name itself, session hashes, credentials or DSNs.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import re
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Mapping, Protocol, Sequence, runtime_checkable

_KEY_SEP = "\x1f"
_VERSION_KEY_RE = re.compile(r"^sha256:[0-9a-f]{64}$")

# --- label -> natural key field (Pi scheme) ---------------------------------

#: Primary natural-key column per label (neo4j_store MERGE identities).
NATURAL_KEY_FIELDS: dict[str, str] = {
    "PiFact": "fact_id",
    "PiEntity": "canonical_key",
    "PiSupport": "support_id",
    "PiSession": "session_id_hash",
    "PiEvent": "event_id",
    "PiOperation": "operation_id",
}

#: Ordered candidate columns per label (primary first, tolerant variants next).
NATURAL_KEY_CANDIDATES: dict[str, tuple[str, ...]] = {
    "PiFact": ("fact_id",),
    "PiEntity": ("canonical_key", "entity_key", "object_entity_key"),
    "PiSupport": ("support_id",),
    "PiSession": ("session_id_hash", "session_id"),
    "PiEvent": ("event_id",),
    "PiOperation": ("operation_id",),
}

#: Fallback natural-key chain for unmapped labels / missing mapped fields.
GENERIC_NATURAL_KEY_CANDIDATES: tuple[str, ...] = (
    "canonical_key",
    "fact_id",
    "support_id",
    "session_id_hash",
    "event_id",
    "operation_id",
    "node_id",
    "_id",
    "id",
    "uuid",
    "key",
)

# --- column mapping (parameterizable; tolerant across export variants) ------


@dataclass(frozen=True)
class ColumnMapping:
    """Candidate column names, normalized (lowercase, no leading ':', no
    ':type' suffix) so apoc (``_id``/``:LABELS``) and neo4j-admin import
    (``:ID``/``:START_ID``/``:TYPE``) exports both match."""

    node_label_columns: tuple[str, ...] = ("labels", "label")
    node_id_columns: tuple[str, ...] = ("_id", "id", "node_id", "original_id")
    project_columns: tuple[str, ...] = ("project",)
    version_key_columns: tuple[str, ...] = ("version_key", "version")
    edge_start_columns: tuple[str, ...] = (
        "start_id", "start", "src_id", "source_id", "from_id", "_start",
        "start_node", "startnode",
    )
    edge_end_columns: tuple[str, ...] = (
        "end_id", "end", "dst_id", "target_id", "to_id", "_end",
        "end_node", "endnode",
    )
    edge_type_columns: tuple[str, ...] = (
        "type", "rel_type", "relationship_type", "relation_type", "edge_type",
    )
    content_hash_columns: tuple[str, ...] = ("content_hash",)


DEFAULT_COLUMN_MAPPING = ColumnMapping()


# --- sink seam (W1 PgGraphStore surface, structural) -------------------------


@runtime_checkable
class GraphSink(Protocol):
    """Minimal sink contract. ``count_nodes_by_label`` is optional: when the
    sink provides a scoped ``count_nodes_by_label(project=..., version_key=...)``
    reconciliation compares per-(project, version_key) scope against it.
    When it is absent/unscoped/unusable the report is ``unverified`` (the
    counts recorded from our own upsert batches are shown only as a recorded
    fallback and never reported as ``ok``)."""

    def upsert_nodes_batch(self, nodes: Sequence[Mapping[str, Any]]) -> Any: ...  # pragma: no cover
    def upsert_edges_batch(self, edges: Sequence[Mapping[str, Any]]) -> Any: ...  # pragma: no cover


# --- identity helpers --------------------------------------------------------


def compute_node_id(label: str, project: str, version_key: str, natural_key: str) -> str:
    """Deterministic node_id: sha256 over the unit-separator-joined identity."""
    raw = _KEY_SEP.join([label, project, version_key, natural_key])
    return "sha256:" + hashlib.sha256(raw.encode("utf-8")).hexdigest()


def compute_content_hash(label: str, project: str, version_key: str, natural_key: str,
                         props: Mapping[str, Any]) -> str:
    raw = _KEY_SEP.join([label, project, version_key, natural_key]) + _KEY_SEP + json.dumps(
        props, sort_keys=True, ensure_ascii=False, default=str
    )
    return "sha256:" + hashlib.sha256(raw.encode("utf-8")).hexdigest()


def row_digest(row: Mapping[str, Any]) -> str:
    """Short digest of a normalized row; the only row-derived value in reports."""
    raw = _KEY_SEP.join(f"{k}={row[k]}" for k in sorted(row))
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]


def parse_labels(value: Any) -> list[str]:
    """Split a labels cell on ';' (apoc) or ':' (neo4j-admin import)."""
    text = str(value or "").strip()
    if not text:
        return []
    parts = text.split(";") if ";" in text else text.split(":")
    return [p.strip() for p in parts if p.strip()]


# --- report ------------------------------------------------------------------


@dataclass(frozen=True)
class DeadLetter:
    kind: str  # "node" | "edge"
    reason_code: str
    digest: str
    label: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "kind": self.kind,
            "reason_code": self.reason_code,
            "digest": self.digest,
            "label": self.label,
        }


@dataclass(frozen=True)
class LabelMismatch:
    label: str
    expected: int
    loaded: int

    def to_dict(self) -> dict[str, Any]:
        return {"label": self.label, "expected": self.expected, "loaded": self.loaded}


@dataclass(frozen=True)
class MigrationReport:
    status: str  # "ok" | "mismatch" | "unverified" | "dead_letter" | "dry_run"
    nodes_input: int = 0
    nodes_valid: int = 0
    edges_input: int = 0
    edges_valid: int = 0
    nodes_upserted: int = 0
    edges_upserted: int = 0
    node_batches: int = 0
    edge_batches: int = 0
    unversioned_nodes: int = 0
    unversioned_edges: int = 0
    duplicate_nodes: int = 0
    duplicate_edges: int = 0
    loaded_count_source: str = ""
    input_label_counts: dict[str, int] = field(default_factory=dict)
    expected_label_counts: dict[str, int] = field(default_factory=dict)
    loaded_label_counts: dict[str, int] = field(default_factory=dict)
    mismatches: tuple[LabelMismatch, ...] = ()
    dead_letters: tuple[DeadLetter, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "status": self.status,
            "nodes_input": self.nodes_input,
            "nodes_valid": self.nodes_valid,
            "edges_input": self.edges_input,
            "edges_valid": self.edges_valid,
            "nodes_upserted": self.nodes_upserted,
            "edges_upserted": self.edges_upserted,
            "node_batches": self.node_batches,
            "edge_batches": self.edge_batches,
            "unversioned_nodes": self.unversioned_nodes,
            "unversioned_edges": self.unversioned_edges,
            "duplicate_nodes": self.duplicate_nodes,
            "duplicate_edges": self.duplicate_edges,
            "loaded_count_source": self.loaded_count_source,
            "input_label_counts": dict(sorted(self.input_label_counts.items())),
            "expected_label_counts": dict(sorted(self.expected_label_counts.items())),
            "loaded_label_counts": dict(sorted(self.loaded_label_counts.items())),
            "mismatches": [m.to_dict() for m in self.mismatches],
            "dead_letters": [d.to_dict() for d in self.dead_letters],
        }


# --- CSV row normalization ---------------------------------------------------


def _norm_header(header: Any) -> str:
    text = str(header or "").strip()
    if text.startswith(":"):
        text = text[1:]
    elif ":" in text:
        text = text.split(":", 1)[0]  # strip ':type' suffix (neo4j import format)
    return text.strip().lower()


def _normalized_row(raw: Mapping[Any, Any]) -> dict[str, str]:
    """Map headers to normalized names; first column wins on duplicates."""
    out: dict[str, str] = {}
    for key, value in raw.items():
        if key is None:
            continue
        norm = _norm_header(key)
        if not norm or norm in out:
            continue
        out[norm] = "" if value is None else str(value)
    return out


def _pick(row: Mapping[str, str], candidates: Sequence[str]) -> tuple[str, str]:
    """Return (column, stripped value) of the first non-empty candidate.

    A present-but-empty/whitespace primary candidate must not shadow a
    later candidate carrying a value; only when every present candidate is
    empty is the first present column returned (with ``""``).
    """
    first_present: tuple[str, str] | None = None
    for cand in candidates:
        if cand not in row:
            continue
        value = row[cand].strip()
        if value:
            return cand, value
        if first_present is None:
            first_present = (cand, value)
    return first_present or ("", "")


def _read_rows(path: str | Path) -> list[dict[str, str]]:
    p = Path(path)
    with p.open("r", encoding="utf-8-sig", newline="") as fh:
        sample = fh.read(8192)
        fh.seek(0)
        first_line = sample.splitlines()[0] if sample.splitlines() else ""
        delimiter = max([",", ";", "\t"], key=lambda d: first_line.count(d))
        reader = csv.DictReader(fh, delimiter=delimiter)
        return [_normalized_row(r) for r in reader]


def _resolve_natural_key(label: str, row: Mapping[str, str]) -> str:
    for cand in NATURAL_KEY_CANDIDATES.get(label, ()):
        if row.get(cand, "").strip():
            return row[cand].strip()
    for cand in GENERIC_NATURAL_KEY_CANDIDATES:
        if row.get(cand, "").strip():
            return row[cand].strip()
    return ""


def _infer_label(row: Mapping[str, str]) -> str:
    for label, fields in NATURAL_KEY_CANDIDATES.items():
        if any(row.get(f, "").strip() for f in fields):
            return label
    return ""


@dataclass
class _RefIndex:
    """Original node key -> node_id. Scoped (project, version) hits first;
    global fallback only when the alias is unambiguous.

    Both indexes keep the *distinct* node_id set per alias. When a scoped
    or global alias maps to more than one distinct node_id it is removed
    from resolution (``ambiguous_ref`` at the edge that references it)
    instead of silently keeping the first/last registration.
    """

    scoped: dict[tuple[str, str, str], str] = field(default_factory=dict)
    scoped_ids: dict[tuple[str, str, str], set[str]] = field(default_factory=dict)
    global_ids: dict[str, set[str]] = field(default_factory=dict)
    node_scope: dict[str, tuple[str, str]] = field(default_factory=dict)

    def register(self, aliases: Sequence[str], node_id: str, project: str, version_key: str) -> None:
        self.node_scope[node_id] = (project, version_key)
        for alias in aliases:
            alias = alias.strip()
            if not alias:
                continue
            key = (project, version_key, alias)
            ids = self.scoped_ids.setdefault(key, set())
            ids.add(node_id)
            if len(ids) == 1:
                self.scoped[key] = node_id
            else:
                self.scoped.pop(key, None)
            self.global_ids.setdefault(alias, set()).add(node_id)

    def is_ambiguous(self, ref: str, project: str, version_key: str) -> bool:
        ref = ref.strip()
        if len(self.scoped_ids.get((project, version_key, ref), ())) > 1:
            return True
        if (project, version_key, ref) in self.scoped:
            return False
        return len(self.global_ids.get(ref, ())) > 1

    def resolve(self, ref: str, project: str, version_key: str) -> str:
        ref = ref.strip()
        hit = self.scoped.get((project, version_key, ref), "")
        if hit:
            return hit
        if len(self.scoped_ids.get((project, version_key, ref), ())) > 1:
            return ""
        ids = self.global_ids.get(ref, set())
        if len(ids) == 1:
            return next(iter(ids))
        return ""


# --- migration core ----------------------------------------------------------


def run_migration(
    nodes_csv: str | Path,
    edges_csv: str | Path | None = None,
    sink: Any | None = None,
    *,
    batch_size: int = 500,
    column_mapping: ColumnMapping = DEFAULT_COLUMN_MAPPING,
) -> MigrationReport:
    """Parse -> normalize -> (optional) load -> label-count reconciliation.

    ``sink=None`` is a dry run: parsing/normalization and expected counts are
    computed, nothing is loaded. Sink exceptions propagate to the caller.
    """
    if batch_size < 1:
        raise ValueError("batch_size must be >= 1")
    mapping = column_mapping
    dead: list[DeadLetter] = []
    nodes: list[dict[str, Any]] = []
    refs = _RefIndex()
    input_label_counts: Counter[str] = Counter()

    node_rows = _read_rows(nodes_csv)
    if not node_rows:
        raise ValueError("empty nodes input")
    seen_node_ids: set[str] = set()
    duplicate_nodes = 0
    for row in node_rows:
        _, labels_raw = _pick(row, mapping.node_label_columns)
        labels = parse_labels(labels_raw)
        # Primary label: first known Pi label, else first label, else infer.
        label = next((l for l in labels if l in NATURAL_KEY_FIELDS), "")
        if not label and labels:
            label = labels[0]
        if not label:
            label = _infer_label(row)
        if label:
            input_label_counts[label] += 1
        if not label:
            dead.append(DeadLetter("node", "missing_label", row_digest(row)))
            continue
        _, project = _pick(row, mapping.project_columns)
        _, version_key = _pick(row, mapping.version_key_columns)
        if not project:
            dead.append(DeadLetter("node", "missing_project", row_digest(row), label))
            continue
        # graph_schema.sql allows '' (unversioned Neo4j rows, e.g. PiSupport
        # fences merged without version_key); only a non-empty malformed
        # value is dead-lettered.
        if version_key and not _VERSION_KEY_RE.match(version_key):
            dead.append(DeadLetter("node", "invalid_version_key", row_digest(row), label))
            continue
        natural_key = _resolve_natural_key(label, row)
        if not natural_key:
            reason = "missing_natural_key" if label in NATURAL_KEY_FIELDS else "unmapped_label"
            dead.append(DeadLetter("node", reason, row_digest(row), label))
            continue

        structural = set(mapping.node_label_columns) | set(mapping.project_columns) | set(
            mapping.version_key_columns
        )
        _, original_ref = _pick(row, mapping.node_id_columns)
        consumed_id_col, _ = _pick(row, mapping.node_id_columns)
        if consumed_id_col:
            structural.add(consumed_id_col)
        props: dict[str, Any] = {k: v.strip() for k, v in row.items() if k not in structural}
        if len(labels) > 1:
            props["_source_labels"] = labels
        _, source_hash = _pick(row, mapping.content_hash_columns)
        content_hash = source_hash or compute_content_hash(label, project, version_key, natural_key, props)
        node_id = compute_node_id(label, project, version_key, natural_key)
        if node_id in seen_node_ids:
            duplicate_nodes += 1
            continue
        seen_node_ids.add(node_id)
        nodes.append(
            {
                "node_id": node_id,
                "label": label,
                "project": project,
                "version_key": version_key,
                "content_hash": content_hash,
                "props": props,
            }
        )
        refs.register([original_ref, natural_key], node_id, project, version_key)

    edges: list[dict[str, Any]] = []
    edge_rows = _read_rows(edges_csv) if edges_csv else []
    if edges_csv and not edge_rows:
        raise ValueError("empty edges input")
    seen_edge_keys: set[tuple[str, str, str, str, str]] = set()
    duplicate_edges = 0
    for row in edge_rows:
        _, start_ref = _pick(row, mapping.edge_start_columns)
        _, end_ref = _pick(row, mapping.edge_end_columns)
        _, rel_type = _pick(row, mapping.edge_type_columns)
        _, project = _pick(row, mapping.project_columns)
        _, version_key = _pick(row, mapping.version_key_columns)
        if not rel_type:
            dead.append(DeadLetter("edge", "missing_rel_type", row_digest(row)))
            continue
        if not start_ref or not end_ref:
            dead.append(DeadLetter("edge", "missing_edge_ref", row_digest(row)))
            continue
        if version_key and not _VERSION_KEY_RE.match(version_key):
            dead.append(DeadLetter("edge", "invalid_version_key", row_digest(row)))
            continue
        src_id = refs.resolve(start_ref, project, version_key)
        dst_id = refs.resolve(end_ref, project, version_key)
        if not src_id or not dst_id:
            reason = (
                "ambiguous_ref"
                if refs.is_ambiguous(start_ref, project, version_key)
                or refs.is_ambiguous(end_ref, project, version_key)
                else "unresolved_edge_ref"
            )
            dead.append(DeadLetter("edge", reason, row_digest(row)))
            continue
        if not project or not version_key:
            scope_project, scope_version = refs.node_scope.get(src_id, ("", ""))
            project = project or scope_project
            version_key = version_key or scope_version
        if not project:
            dead.append(DeadLetter("edge", "missing_project", row_digest(row)))
            continue
        edge_key = (src_id, dst_id, rel_type, project, version_key)
        if edge_key in seen_edge_keys:
            duplicate_edges += 1
            continue
        seen_edge_keys.add(edge_key)
        # version_key == '' is valid here (unversioned), mirroring nodes.
        structural = (
            set(mapping.edge_start_columns)
            | set(mapping.edge_end_columns)
            | set(mapping.edge_type_columns)
            | set(mapping.project_columns)
            | set(mapping.version_key_columns)
        )
        props = {k: v.strip() for k, v in row.items() if k not in structural}
        edges.append(
            {
                "src_id": src_id,
                "dst_id": dst_id,
                "rel_type": rel_type,
                "project": project,
                "version_key": version_key,
                "props": props,
            }
        )

    expected_counts = dict(Counter(n["label"] for n in nodes))
    nodes_upserted = edges_upserted = node_batches = edge_batches = 0
    loaded_counts: dict[str, int] = {}
    loaded_count_source = ""
    mismatches: tuple[LabelMismatch, ...] = ()
    status = "dry_run"

    if sink is not None:
        status = "ok"
        recorded: Counter[str] = Counter()
        for i in range(0, len(nodes), batch_size):
            chunk = nodes[i : i + batch_size]
            _upsert_batch(sink, chunk, batch_attr="upsert_nodes_batch", single_attr="upsert_node")
            node_batches += 1
            nodes_upserted += len(chunk)
            recorded.update(n["label"] for n in chunk)
        for i in range(0, len(edges), batch_size):
            chunk = edges[i : i + batch_size]
            _upsert_batch(sink, chunk, batch_attr="upsert_edges_batch", single_attr="upsert_edge")
            edge_batches += 1
            edges_upserted += len(chunk)

        # Reconcile per (project, version_key) scope against the sink, never
        # against whole-table counts (other scopes/pre-existing rows would
        # pollute them). A scope the sink cannot count scoped makes the
        # whole load ``unverified``: the recorded fallback counts are shown
        # with ``loaded_count_source="recorded_unverified"`` and are never
        # reported as ``ok``.
        scopes = sorted({(n["project"], n["version_key"]) for n in nodes})
        expected_by_scope: dict[tuple[str, str], Counter[str]] = {}
        for node in nodes:
            expected_by_scope.setdefault((node["project"], node["version_key"]), Counter())[
                node["label"]
            ] += 1
        loaded_total: Counter[str] = Counter()
        scoped_mismatches: list[LabelMismatch] = []
        unverified = not scopes
        for scope_project, scope_version in scopes:
            loaded_scope = _sink_label_counts(sink, scope_project, scope_version)
            if loaded_scope is None:
                unverified = True
                break
            loaded_total.update(loaded_scope)
            expected_scope = expected_by_scope[(scope_project, scope_version)]
            for label in sorted(set(expected_scope) | set(loaded_scope)):
                if expected_scope.get(label, 0) != loaded_scope.get(label, 0):
                    scoped_mismatches.append(
                        LabelMismatch(label, expected_scope.get(label, 0), loaded_scope.get(label, 0))
                    )
        if unverified:
            loaded_counts = dict(sorted(recorded.items()))
            loaded_count_source = "recorded_unverified"
            mismatches = ()
            status = "unverified"
        else:
            loaded_counts = dict(sorted(loaded_total.items()))
            loaded_count_source = "sink_scoped"
            mismatches = tuple(scoped_mismatches)
            if mismatches:
                status = "mismatch"

    if dead and status not in {"mismatch", "unverified"}:
        status = "dead_letter"

    return MigrationReport(
        status=status,
        nodes_input=len(node_rows),
        nodes_valid=len(nodes),
        edges_input=len(edge_rows),
        edges_valid=len(edges),
        nodes_upserted=nodes_upserted,
        edges_upserted=edges_upserted,
        node_batches=node_batches,
        edge_batches=edge_batches,
        unversioned_nodes=sum(1 for n in nodes if n["version_key"] == ""),
        unversioned_edges=sum(1 for e in edges if e["version_key"] == ""),
        duplicate_nodes=duplicate_nodes,
        duplicate_edges=duplicate_edges,
        loaded_count_source=loaded_count_source,
        input_label_counts=dict(sorted(input_label_counts.items())),

        expected_label_counts=dict(sorted(expected_counts.items())),
        loaded_label_counts=dict(sorted(loaded_counts.items())),
        mismatches=mismatches,
        dead_letters=tuple(dead),
    )


def _upsert_batch(sink: Any, chunk: list[dict[str, Any]], *, batch_attr: str, single_attr: str) -> None:
    batch_fn = getattr(sink, batch_attr, None)
    if callable(batch_fn):
        batch_fn(chunk)
        return
    single_fn = getattr(sink, single_attr, None)
    if callable(single_fn):
        for item in chunk:
            single_fn(item)
        return
    raise TypeError("unsupported_sink")


def _sink_label_counts(sink: Any, project: str, version_key: str) -> dict[str, int] | None:
    """Scoped label counts for one (project, version_key), or ``None``.

    ``None`` (absent method, unscoped-only signature, non-Mapping or
    unconvertible result) means *unverified* to the caller — whole-table
    counts are never substituted for a scoped count.
    """
    fn = getattr(sink, "count_nodes_by_label", None)
    if not callable(fn):
        return None
    try:
        result = fn(
            project=project,
            version_key=version_key,
            allow_unversioned=(version_key == ""),
        )
    except TypeError:
        try:
            result = fn(project=project, version_key=version_key)
        except TypeError:
            return None
    if not isinstance(result, Mapping):
        return None
    try:
        return {str(k): int(v) for k, v in result.items()}
    except (TypeError, ValueError):
        return None


# --- CLI ---------------------------------------------------------------------


def _build_sink_from_dsn(dsn: str) -> Any:
    """Lazy-import W1's PgGraphStore; DSN never appears in output or errors."""
    try:
        from .pg_graph_store import PgGraphStore  # type: ignore[import-not-found]
    except ImportError:
        from agent_knowledge.postgres_store.pg_graph_store import PgGraphStore  # type: ignore[no-redef]

    from_dsn = getattr(PgGraphStore, "from_dsn", None)
    if callable(from_dsn):
        return from_dsn(dsn)
    for kwargs in ({"dsn": dsn}, {"conninfo": dsn}, {"connection_string": dsn}):
        try:
            return PgGraphStore(**kwargs)
        except TypeError:
            continue
    return PgGraphStore(dsn)


def _emit(payload: Mapping[str, Any]) -> None:
    print(json.dumps(dict(payload), sort_keys=True, ensure_ascii=False))


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="graph_migrate_from_neo4j",
        description="Migrate a Neo4j CSV export into PG graph tables (offline sidecar).",
    )
    parser.add_argument("--nodes", required=True, help="nodes CSV export path")
    parser.add_argument("--edges", default=None, help="edges CSV export path (optional)")
    parser.add_argument("--dsn", default=None, help="PG DSN; omit to require --dry-run")
    parser.add_argument("--dry-run", action="store_true", help="parse/normalize/count only, load nothing")
    parser.add_argument("--batch-size", type=int, default=500)
    args = parser.parse_args(argv)

    if not args.dsn and not args.dry_run:
        parser.error("--dry-run is required when --dsn is not given")

    sink: Any | None = None
    close_sink = False
    if args.dsn and not args.dry_run:
        try:
            sink = _build_sink_from_dsn(args.dsn)
            close_sink = True
        except Exception:
            _emit({"status": "error", "reason_code": "pg_graph_store_unavailable"})
            return 2
    try:
        report = run_migration(args.nodes, args.edges, sink, batch_size=args.batch_size)
    except OSError:
        _emit({"status": "error", "reason_code": "input_unreadable"})
        return 2
    except Exception:
        _emit({"status": "error", "reason_code": "migration_failed"})
        return 2
    finally:
        if close_sink and hasattr(sink, "close"):
            try:
                sink.close()
            except Exception:
                pass
    _emit(report.to_dict())
    return 0 if report.status in {"ok", "dry_run"} else 1


if __name__ == "__main__":
    raise SystemExit(main())
