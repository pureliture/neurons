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

# Pi semantic CSV columns: Neo4j booleans/ints arrive as strings in exports.
_BOOL_SEMANTIC_PROPS = ("active", "disputed", "conflict", "superseded")
_INT_SEMANTIC_PROPS = ("ordinal", "source_ordinal", "generation", "lease_epoch", "order_index")
_INT_RE = re.compile(r"^-?\d+$")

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
    remediated_unversioned_nodes: int = 0
    remediated_unversioned_edges: int = 0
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
            "remediated_unversioned_nodes": self.remediated_unversioned_nodes,
            "remediated_unversioned_edges": self.remediated_unversioned_edges,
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


def _cell_text(value: Any) -> str:
    """CSV props may hold int/bool/list/None after programmatic construction."""
    return "" if value is None else str(value).strip()


def _resolve_natural_key(label: str, row: Mapping[str, Any]) -> str:
    for cand in (*NATURAL_KEY_CANDIDATES.get(label, ()), *GENERIC_NATURAL_KEY_CANDIDATES):
        text = _cell_text(row.get(cand))
        if text:
            return text
    return ""


def _infer_label(row: Mapping[str, Any]) -> str:
    for label, fields in NATURAL_KEY_CANDIDATES.items():
        if any(_cell_text(row.get(f)) for f in fields):
            return label
    return ""


def _normalize_semantic_props(props: dict[str, Any], label: str) -> bool:
    """Type Pi semantic props in-place; False means a raw value was invalid.

    Only the typed values change. Other props (including ``status``,
    ``PiOperation`` fields and legacy alias columns) are preserved.
    """
    for key in _BOOL_SEMANTIC_PROPS:
        if key not in props:
            continue
        text = _cell_text(props[key])
        if not text:
            continue
        lowered = text.lower()
        if lowered == "true":
            props[key] = True
        elif lowered == "false":
            props[key] = False
        else:
            return False
    for key in _INT_SEMANTIC_PROPS:
        if key not in props:
            continue
        text = _cell_text(props[key])
        if not text:
            continue
        if not _INT_RE.match(text):
            return False
        props[key] = int(text)
    if label == "PiEvent":
        if not _cell_text(props.get("ordinal")) and _cell_text(props.get("order_index")):
            props["ordinal"] = props["order_index"]
        if not _cell_text(props.get("observed_at")) and _cell_text(props.get("occurred_at")):
            props["observed_at"] = props["occurred_at"]
    return True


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

    def resolve_any(self, ref: str) -> str:
        """Scope-independent fallback used to classify cross-scope edge refs."""
        ids = self.global_ids.get(ref.strip(), set())
        return next(iter(ids)) if len(ids) == 1 else ""


# --- standalone remediation (already-normalized rows) ------------------------


@dataclass(frozen=True)
class RemediationResult:
    nodes: tuple[dict[str, Any], ...]
    edges: tuple[dict[str, Any], ...]
    node_id_remap: dict[str, str]
    remediated_nodes: int = 0
    remediated_edges: int = 0
    duplicate_nodes: int = 0
    duplicate_edges: int = 0
    dead_letters: tuple[DeadLetter, ...] = ()


def remediate_unversioned_rows(
    nodes: Sequence[Mapping[str, Any]],
    edges: Sequence[Mapping[str, Any]],
    *,
    target_version_key: str | None = None,
    version_key_by_project: Mapping[str, str] | None = None,
) -> RemediationResult:
    """Re-key unversioned rows into a versioned scope, then remap edges.

    Operates on already-normalized row dicts (same shape as the migration
    sink). Already-versioned rows pass through unchanged. Invalid rows are
    dead-lettered with digests only.
    """
    by_project = dict(version_key_by_project or {})
    if target_version_key is None and not by_project:
        raise ValueError("target_version_key or version_key_by_project is required")
    for candidate in (target_version_key, *by_project.values()):
        if candidate is not None and not _VERSION_KEY_RE.match(candidate):
            raise ValueError("target version key must match sha256:<64hex>")

    result_nodes: list[dict[str, Any]] = []
    result_edges: list[dict[str, Any]] = []
    node_id_remap: dict[str, str] = {}
    node_scope: dict[str, tuple[str, str]] = {}
    seen_node_ids: set[str] = set()
    seen_edge_keys: set[tuple[str, str, str, str, str]] = set()
    dead: list[DeadLetter] = []
    remediated_nodes = remediated_edges = duplicate_nodes = duplicate_edges = 0

    for row in nodes:
        label = _cell_text(row.get("label"))
        project = _cell_text(row.get("project"))
        version_key = _cell_text(row.get("version_key"))
        props = dict(row.get("props") or {})
        if not label:
            dead.append(DeadLetter("node", "missing_label", row_digest(row)))
            continue
        if not project:
            dead.append(DeadLetter("node", "missing_project", row_digest(row), label))
            continue
        if version_key and not _VERSION_KEY_RE.match(version_key):
            dead.append(DeadLetter("node", "invalid_version_key", row_digest(row), label))
            continue
        natural_key = _cell_text(row.get("natural_key")) or _resolve_natural_key(label, props)
        old_node_id = _cell_text(row.get("node_id"))
        if not version_key:
            target_vk = by_project.get(project) or target_version_key
            if not target_vk:
                dead.append(DeadLetter("node", "missing_version_key", row_digest(row), label))
                continue
            if not natural_key:
                dead.append(DeadLetter("node", "missing_natural_key", row_digest(row), label))
                continue
            if not old_node_id:
                old_node_id = compute_node_id(label, project, "", natural_key)
            new_node_id = compute_node_id(label, project, target_vk, natural_key)
            if old_node_id != new_node_id:
                node_id_remap[old_node_id] = new_node_id
            node_id = new_node_id
            version_key = target_vk
        else:
            if not natural_key and not old_node_id:
                dead.append(DeadLetter("node", "missing_natural_key", row_digest(row), label))
                continue
            node_id = old_node_id or compute_node_id(label, project, version_key, natural_key)
        if node_id in seen_node_ids:
            duplicate_nodes += 1
            continue
        seen_node_ids.add(node_id)
        if version_key and _cell_text(row.get("version_key")) == "":
            remediated_nodes += 1
        node_scope[node_id] = (project, version_key)
        out = dict(row)
        out.update(
            {
                "node_id": node_id,
                "label": label,
                "project": project,
                "version_key": version_key,
                "props": props,
            }
        )
        if version_key and (not _cell_text(row.get("version_key")) or node_id != old_node_id):
            out["content_hash"] = compute_content_hash(
                label, project, version_key, natural_key, props
            )
        result_nodes.append(out)

    for row in edges:
        orig_src_id = _cell_text(row.get("src_id"))
        orig_dst_id = _cell_text(row.get("dst_id"))
        remapped_endpoint = orig_src_id in node_id_remap or orig_dst_id in node_id_remap
        src_id = node_id_remap.get(orig_src_id, orig_src_id)
        dst_id = node_id_remap.get(orig_dst_id, orig_dst_id)
        rel_type = _cell_text(row.get("rel_type")) or _cell_text(row.get("type"))
        project = _cell_text(row.get("project"))
        version_key = _cell_text(row.get("version_key"))
        if not rel_type:
            dead.append(DeadLetter("edge", "missing_rel_type", row_digest(row)))
            continue
        if not src_id or not dst_id:
            dead.append(DeadLetter("edge", "missing_edge_ref", row_digest(row)))
            continue
        if version_key and not _VERSION_KEY_RE.match(version_key):
            dead.append(DeadLetter("edge", "invalid_version_key", row_digest(row)))
            continue
        src_scope = node_scope.get(src_id)
        dst_scope = node_scope.get(dst_id)
        if src_scope is None or dst_scope is None:
            dead.append(DeadLetter("edge", "unresolved_edge_ref", row_digest(row)))
            continue
        if not project:
            project = src_scope[0]
        remediated_empty_edge = not version_key
        if remediated_empty_edge:
            target_vk = by_project.get(project) or target_version_key
            if not target_vk:
                dead.append(DeadLetter("edge", "missing_version_key", row_digest(row)))
                continue
            version_key = target_vk
        if src_scope != dst_scope or (project, version_key) != src_scope:
            dead.append(DeadLetter("edge", "scope_mismatch", row_digest(row)))
            continue
        edge_key = (src_id, dst_id, rel_type, project, version_key)
        if edge_key in seen_edge_keys:
            duplicate_edges += 1
            continue
        seen_edge_keys.add(edge_key)
        if remediated_empty_edge or remapped_endpoint:
            remediated_edges += 1
        out = dict(row)
        out.update(
            {
                "src_id": src_id,
                "dst_id": dst_id,
                "rel_type": rel_type,
                "project": project,
                "version_key": version_key,
            }
        )
        result_edges.append(out)

    return RemediationResult(
        nodes=tuple(result_nodes),
        edges=tuple(result_edges),
        node_id_remap=node_id_remap,
        remediated_nodes=remediated_nodes,
        remediated_edges=remediated_edges,
        duplicate_nodes=duplicate_nodes,
        duplicate_edges=duplicate_edges,
        dead_letters=tuple(dead),
    )


# --- migration core ----------------------------------------------------------


def run_migration(
    nodes_csv: str | Path,
    edges_csv: str | Path | None = None,
    sink: Any | None = None,
    *,
    batch_size: int = 500,
    column_mapping: ColumnMapping = DEFAULT_COLUMN_MAPPING,
    allow_unversioned_staging: bool = False,
    unversioned_version_key: str | None = None,
) -> MigrationReport:
    """Parse -> normalize -> (optional) load -> label-count reconciliation.

    ``sink=None`` is a dry run: parsing/normalization and expected counts are
    computed, nothing is loaded. Sink exceptions propagate to the caller.
    """
    if allow_unversioned_staging and unversioned_version_key is not None:
        raise ValueError("allow_unversioned_staging and unversioned_version_key are mutually exclusive")
    if unversioned_version_key is not None and not _VERSION_KEY_RE.match(unversioned_version_key):
        raise ValueError("unversioned_version_key must match sha256:<64hex>")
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
    remediated_unversioned_nodes = 0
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
        if version_key and not _VERSION_KEY_RE.match(version_key):
            dead.append(DeadLetter("node", "invalid_version_key", row_digest(row), label))
            continue
        remediation_target = ""
        if not version_key:
            if unversioned_version_key is not None:
                version_key = remediation_target = unversioned_version_key
            elif not allow_unversioned_staging:
                dead.append(DeadLetter("node", "missing_version_key", row_digest(row), label))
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
        if not _normalize_semantic_props(props, label):
            dead.append(DeadLetter("node", "invalid_semantic_prop", row_digest(row), label))
            continue
        old_node_id = ""
        if remediation_target:
            old_node_id = compute_node_id(label, project, "", natural_key)
        _, source_hash = _pick(row, mapping.content_hash_columns)
        node_id = compute_node_id(label, project, version_key, natural_key)
        if node_id in seen_node_ids:
            duplicate_nodes += 1
            if remediation_target:
                refs.register([original_ref, natural_key, old_node_id], node_id, project, version_key)
            continue
        seen_node_ids.add(node_id)
        if remediation_target:
            remediated_unversioned_nodes += 1
        content_hash = source_hash or compute_content_hash(label, project, version_key, natural_key, props)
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
        aliases = [original_ref, natural_key]
        if remediation_target:
            aliases.append(old_node_id)
        refs.register(aliases, node_id, project, version_key)

    edges: list[dict[str, Any]] = []
    edge_rows = _read_rows(edges_csv) if edges_csv else []
    if edges_csv and not edge_rows:
        raise ValueError("empty edges input")
    seen_edge_keys: set[tuple[str, str, str, str, str]] = set()
    duplicate_edges = 0
    remediated_unversioned_edges = 0
    for row in edge_rows:
        _, start_ref = _pick(row, mapping.edge_start_columns)
        _, end_ref = _pick(row, mapping.edge_end_columns)
        _, rel_type = _pick(row, mapping.edge_type_columns)
        _, project = _pick(row, mapping.project_columns)
        vk_col, version_key = _pick(row, mapping.version_key_columns)
        if not rel_type:
            dead.append(DeadLetter("edge", "missing_rel_type", row_digest(row)))
            continue
        if not start_ref or not end_ref:
            dead.append(DeadLetter("edge", "missing_edge_ref", row_digest(row)))
            continue
        if version_key and not _VERSION_KEY_RE.match(version_key):
            dead.append(DeadLetter("edge", "invalid_version_key", row_digest(row)))
            continue
        # Explicit edge scope must match both endpoints end-to-end. Resolve
        # scope-independently too so a wrong explicit scope is classified as
        # scope_mismatch rather than an unresolved ref.
        resolve_version = version_key or (unversioned_version_key or "")
        src_id = refs.resolve(start_ref, project, resolve_version) or refs.resolve_any(start_ref)
        dst_id = refs.resolve(end_ref, project, resolve_version) or refs.resolve_any(end_ref)
        if not src_id or not dst_id:
            if refs.is_ambiguous(start_ref, project, resolve_version) or refs.is_ambiguous(
                end_ref, project, resolve_version
            ):
                reason = "ambiguous_ref"
            elif (
                vk_col
                and version_key == ""
                and not allow_unversioned_staging
                and unversioned_version_key is None
            ):
                reason = "missing_version_key"
            else:
                reason = "unresolved_edge_ref"
            dead.append(DeadLetter("edge", reason, row_digest(row)))
            continue
        src_scope = refs.node_scope.get(src_id)
        dst_scope = refs.node_scope.get(dst_id)
        if src_scope is None or dst_scope is None:
            dead.append(DeadLetter("edge", "unresolved_edge_ref", row_digest(row)))
            continue
        if src_scope != dst_scope:
            dead.append(DeadLetter("edge", "scope_mismatch", row_digest(row)))
            continue
        if project and project != src_scope[0]:
            dead.append(DeadLetter("edge", "scope_mismatch", row_digest(row)))
            continue
        project = project or src_scope[0]
        if vk_col or version_key:
            if (
                unversioned_version_key is not None
                and version_key == ""
                and src_scope[1] == unversioned_version_key
            ):
                version_key = unversioned_version_key
                remediated_unversioned_edges += 1
            elif version_key and version_key != src_scope[1]:
                dead.append(DeadLetter("edge", "scope_mismatch", row_digest(row)))
                continue
            elif vk_col and not version_key and src_scope[1]:
                dead.append(DeadLetter("edge", "scope_mismatch", row_digest(row)))
                continue
        else:
            version_key = src_scope[1]
        if not version_key and not allow_unversioned_staging:
            dead.append(DeadLetter("edge", "missing_version_key", row_digest(row)))
            continue
        edge_key = (src_id, dst_id, rel_type, project, version_key)
        if edge_key in seen_edge_keys:
            duplicate_edges += 1
            continue
        seen_edge_keys.add(edge_key)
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
        remediated_unversioned_nodes=remediated_unversioned_nodes,
        remediated_unversioned_edges=remediated_unversioned_edges,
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
    parser.add_argument(
        "--allow-unversioned-staging",
        action="store_true",
        help="allow version_key='' nodes/edges in staging mode only",
    )
    parser.add_argument(
        "--unversioned-version-key",
        default=None,
        help="remediate unversioned rows into this sha256:<64hex> version key",
    )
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
        report = run_migration(
            args.nodes,
            args.edges,
            sink,
            batch_size=args.batch_size,
            allow_unversioned_staging=args.allow_unversioned_staging,
            unversioned_version_key=args.unversioned_version_key,
        )
    except OSError:
        _emit({"status": "error", "reason_code": "input_unreadable"})
        return 2
    except ValueError:
        _emit({"status": "error", "reason_code": "invalid_arguments"})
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
