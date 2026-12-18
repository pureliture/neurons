"""Relationship graph Phase 1 schema: labels, edge contracts, models, helpers.

Phase 1 is purely deterministic: standard library plus the public-safe,
postgres-store and session-memory primitives. No LLM or external graph module
is imported here.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timezone
import re
from typing import Any

from ..postgres_store.graph_migrate_from_neo4j import compute_node_id
from ..postgres_store.pg_graph_store import GraphNodeIdentityConflictError
from ..public_safe_util import (
    OPAQUE_ID_RE,
    SHA256_RE,
    ensure_public_safe,
    hash_payload,
    require_non_empty,
    require_sha256,
)

RG_VERSION_NAMESPACE = "relationship-graph-v1"
RG_SCHEMA_VERSION = "relationship-graph.schema.v1"
RG_PARSER_VERSION = "relationship-graph.parser.v1"
RG_NORMALIZER_VERSION = "relationship-graph.normalizer.v1"
RG_RULE_VERSION = "relationship-graph.rules.v1"
RG_DICT_VERSION = "relationship-graph.dict.v1"
RG_REDACTION_VERSION = "redaction.v2"
RG_DEFAULT_GENERATION = 1

MAX_EDGE_EVIDENCE = 8
VERSION_KEY_RE = re.compile(r"^sha256:[0-9a-f]{64}$")

# Phase 1 node labels: Rg + PascalCase, exactly 14.
RG_PHASE1_NODE_LABELS: tuple[str, ...] = (
    "RgSession",
    "RgChunk",
    "RgTurn",
    "RgCall",
    "RgResult",
    "RgError",
    "RgChange",
    "RgCheck",
    "RgFile",
    "RgModule",
    "RgFeature",
    "RgEntity",
    "RgDecision",
    "RgFact",
)

# Phase 1 edge types: section 3.1 only, exactly 17. Phase 2 inter-session edges
# and Phase 3 ``RG_POSSIBLE_*`` types are deliberately absent.
RG_PHASE1_EDGE_TYPES: tuple[str, ...] = (
    "RG_HAS_CHUNK",
    "RG_HAS_TURN",
    "RG_COVERS",
    "RG_NEXT_TURN",
    "RG_ISSUED",
    "RG_RETURNED",
    "RG_REPORTED",
    "RG_LOCATED_IN",
    "RG_APPLIED",
    "RG_MODIFIED",
    "RG_RAN_CHECK",
    "RG_RETEST_OF",
    "RG_CHECKED_AFTER",
    "RG_HAS_DECISION",
    "RG_HAS_FACT",
    "RG_CITES",
    "RG_MENTIONS",
)

EDGE_ENDPOINT_CONTRACTS: Mapping[str, tuple[frozenset[str], frozenset[str]]] = {
    "RG_HAS_CHUNK": (frozenset({"RgSession"}), frozenset({"RgChunk"})),
    "RG_HAS_TURN": (frozenset({"RgSession"}), frozenset({"RgTurn"})),
    "RG_COVERS": (frozenset({"RgChunk"}), frozenset({"RgTurn"})),
    "RG_NEXT_TURN": (frozenset({"RgTurn"}), frozenset({"RgTurn"})),
    "RG_ISSUED": (frozenset({"RgTurn"}), frozenset({"RgCall"})),
    "RG_RETURNED": (frozenset({"RgCall"}), frozenset({"RgResult"})),
    "RG_REPORTED": (frozenset({"RgResult"}), frozenset({"RgError"})),
    "RG_LOCATED_IN": (frozenset({"RgError"}), frozenset({"RgFile"})),
    "RG_APPLIED": (frozenset({"RgResult"}), frozenset({"RgChange"})),
    "RG_MODIFIED": (frozenset({"RgChange"}), frozenset({"RgFile"})),
    "RG_RAN_CHECK": (frozenset({"RgResult"}), frozenset({"RgCheck"})),
    "RG_RETEST_OF": (frozenset({"RgCheck"}), frozenset({"RgCheck"})),
    "RG_CHECKED_AFTER": (frozenset({"RgCheck"}), frozenset({"RgChange"})),
    "RG_HAS_DECISION": (frozenset({"RgSession"}), frozenset({"RgDecision"})),
    "RG_HAS_FACT": (frozenset({"RgSession"}), frozenset({"RgFact"})),
    "RG_CITES": (
        frozenset({"RgDecision", "RgFact"}),
        frozenset(
            {
                "RgTurn",
                "RgChunk",
                "RgResult",
                "RgCheck",
                "RgChange",
                "RgError",
                "RgFile",
                "RgEntity",
                "RgModule",
                "RgFeature",
            }
        ),
    ),
    "RG_MENTIONS": (
        frozenset({"RgTurn", "RgResult", "RgChunk"}),
        frozenset({"RgEntity", "RgFile", "RgModule", "RgFeature"}),
    ),
}

# Grade per contract: O = observed record fact, D = deterministic aggregation.
EDGE_GRADES: Mapping[str, str] = {
    "RG_HAS_CHUNK": "O",
    "RG_HAS_TURN": "O",
    "RG_COVERS": "D",
    "RG_NEXT_TURN": "D",
    "RG_ISSUED": "O",
    "RG_RETURNED": "O",
    "RG_REPORTED": "O",
    "RG_LOCATED_IN": "O",
    "RG_APPLIED": "O",
    "RG_MODIFIED": "O",
    "RG_RAN_CHECK": "O",
    "RG_RETEST_OF": "D",
    "RG_CHECKED_AFTER": "D",
    "RG_HAS_DECISION": "O",
    "RG_HAS_FACT": "O",
    "RG_CITES": "O",
    "RG_MENTIONS": "O",
}

EDGE_REQUIRED_EXTRA_PROPS: Mapping[str, tuple[str, ...]] = {
    "RG_HAS_CHUNK": ("part_index",),
    "RG_HAS_TURN": ("turn_index",),
    "RG_COVERS": ("partial", "span"),
    "RG_NEXT_TURN": ("order_kind",),
    "RG_ISSUED": ("slot",),
    "RG_RETURNED": ("match_kind", "part", "final"),
    "RG_REPORTED": ("diagnostic_kind",),
    "RG_LOCATED_IN": ("frame_index", "line"),
    "RG_APPLIED": ("operation",),
    "RG_MODIFIED": ("role", "revision_ref"),
    "RG_RAN_CHECK": ("outcome", "runner"),
    "RG_RETEST_OF": ("gap", "transition"),
    "RG_CHECKED_AFTER": ("gap", "target_kind"),
    "RG_HAS_DECISION": ("status",),
    "RG_HAS_FACT": ("predicate_class",),
    "RG_CITES": ("reference_kind",),
    "RG_MENTIONS": ("entity_kind", "match_kind"),
}

FORBIDDEN_PROP_KEYS: frozenset[str] = frozenset(
    {
        "raw_text",
        "redacted_text",
        "raw_command",
        "command",
        "raw_output",
        "output",
        "message",
        "raw_path",
        "abs_path",
        "call_id",
        "tool_use_id",
    }
)

OMISSION_REASON_CODES: frozenset[str] = frozenset(
    {
        "duplicate_call_id",
        "duplicate_result_id",
        "streaming_result_missing_marker",
        "orphan_result",
        "unmatched_call",
        "pending_window_overflow",
        "truncated_record",
        "unattributed_call",
        "path_outside_repo_boundary",
        "unconfirmed_change",
        "unconfirmed_check_outcome",
        "duplicate_turn_index",
        "turn_index_gap",
        "turn_branch_split",
        "ambiguous_retest_order",
        "ambiguous_check_after_order",
        "unresolved_citation",
        "ambiguous_mention",
        "duplicate_node_identity",
        "unsupported_provider",
    }
)


class RelationshipGraphValidationError(ValueError):
    """Public-safe Phase 1 graph validation failure."""


# --- natural keys and identity ----------------------------------------------


def _key_part(value: Any) -> str:
    """Type- and length-tagged natural-key element; delimiters cannot collide."""

    if value is None:
        return "n0:"
    if isinstance(value, bool):
        return "b1:1" if value else "b1:0"
    if isinstance(value, int):
        text = str(value)
        return f"i{len(text.encode('utf-8'))}:{text}"
    if isinstance(value, float):
        text = repr(value)
        return f"f{len(text.encode('utf-8'))}:{text}"
    if isinstance(value, str):
        return f"s{len(value.encode('utf-8'))}:{value}"
    if isinstance(value, (bytes, bytearray)):
        data = bytes(value)
        return f"y{len(data)}:{data.hex()}"
    raise TypeError("unsupported natural key part")


def serialize_natural_key(*parts: Any) -> str:
    """Serialize key parts with a type tag and UTF-8 byte length per element."""

    return "".join(_key_part(part) for part in parts)


def compute_rg_node_id(label: str, project: str, version_key: str, natural_key: str) -> str:
    """Scoped deterministic node id; a bare session key is never sufficient."""

    if label not in RG_PHASE1_NODE_LABELS:
        raise RelationshipGraphValidationError("unsupported relationship graph label")
    project = require_non_empty(project, "project")
    require_sha256(version_key, "version_key")
    if not isinstance(natural_key, str) or not natural_key:
        raise RelationshipGraphValidationError("natural_key is required")
    return compute_node_id(label, project, version_key, natural_key)


def compute_relationship_version_key(
    *,
    namespace: str = RG_VERSION_NAMESPACE,
    schema_version: str = RG_SCHEMA_VERSION,
    parser_version: str = RG_PARSER_VERSION,
    normalizer_version: str = RG_NORMALIZER_VERSION,
    rule_version: str = RG_RULE_VERSION,
    dict_version: str = RG_DICT_VERSION,
    generation: int = RG_DEFAULT_GENERATION,
) -> str:
    """Projection version shared by every session that must join."""

    values = {
        "namespace": namespace,
        "schema_version": schema_version,
        "parser_version": parser_version,
        "normalizer_version": normalizer_version,
        "rule_version": rule_version,
        "dict_version": dict_version,
    }
    for name, value in values.items():
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"{name} must be a non-empty string")
    if isinstance(generation, bool) or not isinstance(generation, int) or generation < 0:
        raise ValueError("generation must be a non-negative integer")
    digest = hash_payload([namespace, schema_version, parser_version, normalizer_version, rule_version, dict_version, generation])
    return require_sha256(digest, "version_key")


# --- time and path normalization -------------------------------------------


def normalize_utc_timestamp(value: Any) -> tuple[str | None, str]:
    """Return ``(utc_iso, precision)``; unknown input is never replaced by now."""

    if not isinstance(value, str) or not value.strip():
        return None, "unknown"
    text = value.strip()
    if text[-1:] in ("Z", "z"):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None, "unknown"
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        return None, "unknown"
    return parsed.astimezone(timezone.utc).isoformat(), "exact"


def _split_absolute_path(text: str) -> tuple[str, list[str]]:
    drive = ""
    match = re.match(r"^([A-Za-z]:)/", text)
    if match:
        drive, text = match.group(1), text[match.end():]
    else:
        text = text.lstrip("/")
    return drive, [part for part in text.split("/") if part]


def normalize_repo_relative_path(
    raw_path: Any,
    *,
    repo_roots: Sequence[str] = (),
    case_sensitive: bool = True,
) -> tuple[str, str] | None:
    """Normalize a path inside a repository boundary; return ``None`` to reject.

    The returned pair is ``(relative_posix_path, opaque_path_ref)``. Absolute
    paths outside every known ``repo_roots`` entry, ``..`` escapes, NUL bytes
    and empty/ambiguous paths are rejected.
    """

    if not isinstance(raw_path, str):
        return None
    text = raw_path.strip()
    if not text or "\x00" in text:
        return None
    text = text.replace("\\", "/")
    fold = (lambda part: part.casefold()) if not case_sensitive else (lambda part: part)

    is_absolute = text.startswith("/") or re.match(r"^[A-Za-z]:/", text) is not None
    if is_absolute:
        drive, parts = _split_absolute_path(text)
        rel_parts: list[str] | None = None
        for root in repo_roots:
            root_text = str(root).replace("\\", "/").rstrip("/")
            if not root_text:
                continue
            root_drive, root_parts = _split_absolute_path(root_text)
            if fold(drive) != fold(root_drive) or len(parts) < len(root_parts):
                continue
            if [fold(item) for item in parts[: len(root_parts)]] == [fold(item) for item in root_parts]:
                rel_parts = parts[len(root_parts):]
                break
        if rel_parts is None:
            return None
    else:
        rel_parts = [part for part in text.split("/") if part]

    normalized_parts: list[str] = []
    for part in rel_parts:
        if part in ("", "."):
            continue
        if part == "..":
            if not normalized_parts:
                return None
            normalized_parts.pop()
            continue
        normalized_parts.append(part)
    if not normalized_parts:
        return None
    normalized = "/".join(normalized_parts)
    if not case_sensitive:
        normalized = normalized.lower()
    opaque = hash_payload(["rg-file-path-v1", normalized])
    return normalized, opaque


# --- common props -----------------------------------------------------------


def _time_props(
    *,
    observed_at: str | None = None,
    started_at: str | None = None,
    ended_at: str | None = None,
    source: str,
    precision: str,
) -> dict[str, Any]:
    return {
        "observed_at": observed_at,
        "started_at": started_at,
        "ended_at": ended_at,
        "source": source,
        "precision": precision,
    }


def _provenance_props(
    *,
    source_kind: str,
    provider: str,
    source_ref: str,
    source_revision: str,
    ordinal: int | None = None,
    ordinal_range: Sequence[int] | None = None,
    rule_version: str = RG_RULE_VERSION,
    redaction_version: str = RG_REDACTION_VERSION,
) -> dict[str, Any]:
    data: dict[str, Any] = {
        "source_kind": source_kind,
        "provider": provider,
        "source_ref": source_ref,
        "source_revision": source_revision,
        "rule_version": rule_version,
        "redaction_version": redaction_version,
    }
    if ordinal is not None:
        data["ordinal"] = int(ordinal)
    if ordinal_range is not None:
        data["ordinal_range"] = [int(item) for item in ordinal_range]
    return data


def build_node_props(
    *,
    observed_at: str | None = None,
    started_at: str | None = None,
    ended_at: str | None = None,
    time_source: str,
    precision: str,
    source_kind: str,
    provider: str,
    source_ref: str,
    source_revision: str,
    ordinal: int | None = None,
    ordinal_range: Sequence[int] | None = None,
    extra: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    props: dict[str, Any] = {
        "time": _time_props(
            observed_at=observed_at,
            started_at=started_at,
            ended_at=ended_at,
            source=time_source,
            precision=precision,
        ),
        "provenance": _provenance_props(
            source_kind=source_kind,
            provider=provider,
            source_ref=source_ref,
            source_revision=source_revision,
            ordinal=ordinal,
            ordinal_range=ordinal_range,
        ),
    }
    if extra:
        props.update({str(key): value for key, value in extra.items()})
    return props


def build_edge_props(
    *,
    rule_id: str,
    evidence: Iterable[str],
    time: Mapping[str, Any],
    source_revision: str,
    extra: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Build a fully consistent observed edge-props contract."""

    values = sorted({str(item) for item in evidence if str(item)})
    if not values:
        raise RelationshipGraphValidationError("edge evidence is required")
    if not isinstance(rule_id, str) or not rule_id:
        raise RelationshipGraphValidationError("rule_id is required")
    representative = values[:MAX_EDGE_EVIDENCE]
    truncated = len(values) > MAX_EDGE_EVIDENCE
    props: dict[str, Any] = {
        "basis": "observed",
        "confidence": 1,
        "evidence": representative,
        "evidence_count": len(values),
        "truncated": truncated,
        "overflow_evidence_ref": (
            hash_payload(["rg-evidence-overflow-v1", values]) if truncated else None
        ),
        "rule_id": rule_id,
        "rule_version": RG_RULE_VERSION,
        "time": dict(time),
        "source_revision": source_revision,
    }
    if extra:
        props.update({str(key): value for key, value in extra.items()})
    return props


# --- models -----------------------------------------------------------------


@dataclass(frozen=True)
class OmissionRecord:
    """One isolated input-loss or ambiguity reason with an opaque subject."""

    reason_code: str
    provider: str
    subject_ref: str = ""
    ordinal: int | None = None

    def __post_init__(self) -> None:
        if self.reason_code not in OMISSION_REASON_CODES:
            raise RelationshipGraphValidationError("unknown omission reason code")
        if not isinstance(self.provider, str) or not self.provider:
            raise RelationshipGraphValidationError("omission provider is required")
        if self.subject_ref and not (SHA256_RE.fullmatch(self.subject_ref) or OPAQUE_ID_RE.fullmatch(self.subject_ref)):
            raise RelationshipGraphValidationError("omission subject_ref must be opaque")
        if self.ordinal is not None and (isinstance(self.ordinal, bool) or not isinstance(self.ordinal, int)):
            raise RelationshipGraphValidationError("omission ordinal must be an integer")

    def sort_key(self) -> tuple[Any, ...]:
        return (self.reason_code, self.provider, self.subject_ref, -1 if self.ordinal is None else self.ordinal)


@dataclass(frozen=True)
class KeyCoverageStats:
    """Call/result key availability for one session extraction."""

    calls_total: int = 0
    calls_with_key: int = 0
    results_total: int = 0
    results_with_key: int = 0
    matched_pairs: int = 0

    @property
    def key_presence_rate(self) -> float:
        denominator = self.calls_total + self.results_total
        if denominator <= 0:
            return 0.0
        return (self.calls_with_key + self.results_with_key) / denominator

    def to_record(self) -> dict[str, Any]:
        return {
            "calls_total": self.calls_total,
            "calls_with_key": self.calls_with_key,
            "results_total": self.results_total,
            "results_with_key": self.results_with_key,
            "matched_pairs": self.matched_pairs,
            "key_presence_rate": self.key_presence_rate,
        }


@dataclass(frozen=True)
class RgNode:
    label: str
    project: str
    version_key: str
    natural_key: str
    props: Mapping[str, Any] = field(default_factory=dict)
    node_id: str = ""
    content_hash: str = ""

    def __post_init__(self) -> None:
        object.__setattr__(self, "props", dict(self.props))
        if not self.node_id:
            object.__setattr__(
                self, "node_id", compute_rg_node_id(self.label, self.project, self.version_key, self.natural_key)
            )
        if not self.content_hash:
            object.__setattr__(
                self,
                "content_hash",
                hash_payload([self.label, self.project, self.version_key, self.natural_key, dict(self.props)]),
            )

    def to_row(self) -> dict[str, Any]:
        return {
            "node_id": self.node_id,
            "label": self.label,
            "project": self.project,
            "version_key": self.version_key,
            "content_hash": self.content_hash,
            "props": dict(self.props),
        }


@dataclass(frozen=True)
class RgEdge:
    src_id: str
    rel_type: str
    dst_id: str
    project: str
    version_key: str
    props: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        object.__setattr__(self, "props", dict(self.props))

    def natural_key(self) -> tuple[str, str, str, str, str]:
        return (self.src_id, self.rel_type, self.dst_id, self.project, self.version_key)

    def to_row(self) -> dict[str, Any]:
        return {
            "src_id": self.src_id,
            "dst_id": self.dst_id,
            "rel_type": self.rel_type,
            "project": self.project,
            "version_key": self.version_key,
            "props": dict(self.props),
        }


@dataclass(frozen=True)
class SessionRelationshipGraph:
    project: str
    version_key: str
    provider: str
    session_node_id: str
    source_revision: str = ""
    nodes: tuple[RgNode, ...] = ()
    edges: tuple[RgEdge, ...] = ()
    omissions: tuple[OmissionRecord, ...] = ()
    key_coverage: KeyCoverageStats = field(default_factory=KeyCoverageStats)

    def node_map(self) -> dict[str, RgNode]:
        return {node.node_id: node for node in self.nodes}


@dataclass(frozen=True)
class RelationshipGraphWriteResult:
    project: str
    version_key: str
    session_node_id: str
    nodes_written: int
    edges_written: int


# --- intermediate event specs ----------------------------------------------


@dataclass(frozen=True)
class EventNode:
    handle: str
    label: str
    natural_key: str
    props: Mapping[str, Any] = field(default_factory=dict)
    ordinal: int = 0


@dataclass(frozen=True)
class EventEdge:
    src_handle: str
    rel_type: str
    dst_handle: str
    props: Mapping[str, Any] = field(default_factory=dict)
    ordinal: int = 0


@dataclass(frozen=True)
class TurnMeta:
    handle: str
    turn_index: int
    branch_id: str = ""
    observed_at: str = ""
    role: str = ""


@dataclass(frozen=True)
class ChunkMeta:
    handle: str
    turn_start_index: int
    turn_end_index: int
    part_index: int = 1
    part_count: int = 1
    char_start: int = 0
    char_end: int = 0


@dataclass(frozen=True)
class CheckMeta:
    handle: str
    check_key: str
    target_ref: str
    env_qualifier: str
    options_digest: str
    outcome: str
    started_at: str | None = None
    ended_at: str | None = None


@dataclass(frozen=True)
class ChangeMeta:
    handle: str
    target_ref: str
    applied_at: str | None = None


@dataclass(frozen=True)
class CitationMeta:
    from_handle: str
    target_ref: str
    reference_kind: str
    evidence: str
    ordinal: int = 0


@dataclass(frozen=True)
class MentionMeta:
    source_handles: tuple[str, ...]
    target_handle: str
    entity_kind: str
    match_kind: str
    evidence: str
    ordinal: int = 0


@dataclass(frozen=True)
class SessionEvents:
    provider: str
    session_ref: str
    source_revision: str
    project: str = ""
    session_props: Mapping[str, Any] = field(default_factory=dict)
    nodes: tuple[EventNode, ...] = ()
    edges: tuple[EventEdge, ...] = ()
    turns: tuple[TurnMeta, ...] = ()
    chunks: tuple[ChunkMeta, ...] = ()
    checks: tuple[CheckMeta, ...] = ()
    changes: tuple[ChangeMeta, ...] = ()
    citations: tuple[CitationMeta, ...] = ()
    mentions: tuple[MentionMeta, ...] = ()
    omissions: tuple[OmissionRecord, ...] = ()
    key_coverage: KeyCoverageStats = field(default_factory=KeyCoverageStats)


# --- evidence merge ---------------------------------------------------------


def _edge_sort_key(edge: RgEdge) -> tuple[Any, ...]:
    return (
        edge.src_id,
        edge.rel_type,
        edge.dst_id,
        tuple(str(item) for item in edge.props.get("evidence", ())),
        str(edge.props.get("rule_id") or ""),
    )


def merge_edge_evidence(edges: Iterable[RgEdge]) -> tuple[RgEdge, ...]:
    """Deterministically merge edges sharing one Phase 1 natural key."""

    grouped: dict[tuple[str, str, str, str, str], list[RgEdge]] = {}
    for edge in edges:
        grouped.setdefault(edge.natural_key(), []).append(edge)

    merged: list[RgEdge] = []
    for natural_key in sorted(grouped):
        group = sorted(grouped[natural_key], key=_edge_sort_key)
        representative_evidence: set[str] = set()
        max_count = 0
        any_truncated = False
        overflow_parts: set[str] = set()
        for edge in group:
            evidence = edge.props.get("evidence") or ()
            representative_evidence.update(str(item) for item in evidence)
            count = edge.props.get("evidence_count")
            if isinstance(count, int) and not isinstance(count, bool):
                max_count = max(max_count, count)
            if edge.props.get("truncated") is True:
                any_truncated = True
                overflow = edge.props.get("overflow_evidence_ref")
                if isinstance(overflow, str) and overflow:
                    overflow_parts.add(overflow)
        ordered = sorted(representative_evidence)
        evidence_count = max(max_count, len(ordered))
        truncated = any_truncated or evidence_count > MAX_EDGE_EVIDENCE
        props = dict(group[0].props)
        props["evidence"] = ordered[:MAX_EDGE_EVIDENCE]
        props["evidence_count"] = evidence_count
        props["truncated"] = truncated
        props["overflow_evidence_ref"] = (
            hash_payload(["rg-evidence-overflow-v1", sorted(overflow_parts), ordered])
            if truncated
            else None
        )
        merged.append(
            RgEdge(
                src_id=group[0].src_id,
                rel_type=group[0].rel_type,
                dst_id=group[0].dst_id,
                project=group[0].project,
                version_key=group[0].version_key,
                props=props,
            )
        )
    return tuple(merged)


# --- validation -------------------------------------------------------------


def _iter_mapping_keys(value: Any) -> Iterable[str]:
    if isinstance(value, Mapping):
        for key, item in value.items():
            yield str(key)
            yield from _iter_mapping_keys(item)
    elif isinstance(value, (list, tuple)):
        for item in value:
            yield from _iter_mapping_keys(item)


def _validate_props_common(props: Any, field_name: str) -> Mapping[str, Any]:
    if not isinstance(props, Mapping):
        raise RelationshipGraphValidationError(f"{field_name} props must be a mapping")
    for key in _iter_mapping_keys(props):
        if key in FORBIDDEN_PROP_KEYS:
            raise RelationshipGraphValidationError(f"{field_name} props contain a forbidden raw key")
    try:
        ensure_public_safe(dict(props), field_name)
    except ValueError as exc:
        raise RelationshipGraphValidationError(f"{field_name} props are not public-safe") from exc
    return props


_TIME_KEYS = ("observed_at", "started_at", "ended_at", "valid_from", "valid_to")


def _validate_time(time: Any, field_name: str) -> None:
    if not isinstance(time, Mapping):
        raise RelationshipGraphValidationError(f"{field_name} time must be a mapping")
    if not any(key in time for key in _TIME_KEYS):
        raise RelationshipGraphValidationError(f"{field_name} time needs an observed or interval field")
    for key in _TIME_KEYS:
        if key in time and time[key] is not None:
            value = time[key]
            if not isinstance(value, str) or not value.endswith("+00:00"):
                raise RelationshipGraphValidationError(f"{field_name} time must be normalized UTC")
    if not isinstance(time.get("source"), str) or not time["source"]:
        raise RelationshipGraphValidationError(f"{field_name} time source is required")
    if not isinstance(time.get("precision"), str) or not time["precision"]:
        raise RelationshipGraphValidationError(f"{field_name} time precision is required")


def _validate_node_props(props: Mapping[str, Any]) -> None:
    _validate_time(props.get("time"), "node")
    provenance = props.get("provenance")
    if not isinstance(provenance, Mapping):
        raise RelationshipGraphValidationError("node provenance must be a mapping")
    for key in (
        "source_kind",
        "provider",
        "source_ref",
        "source_revision",
        "rule_version",
        "redaction_version",
    ):
        value = provenance.get(key)
        if not isinstance(value, str) or not value:
            raise RelationshipGraphValidationError(f"node provenance {key} is required")
    for key in ("ordinal", "ordinal_range"):
        if key in provenance and provenance[key] is not None and not isinstance(provenance[key], (int, list)):
            raise RelationshipGraphValidationError(f"node provenance {key} is invalid")


def _validate_evidence_ref(value: Any) -> None:
    if not isinstance(value, str) or not value:
        raise RelationshipGraphValidationError("edge evidence must be a non-empty opaque reference")
    if not (SHA256_RE.fullmatch(value) or OPAQUE_ID_RE.fullmatch(value)):
        raise RelationshipGraphValidationError("edge evidence must be opaque")
    try:
        ensure_public_safe(value, "evidence")
    except ValueError as exc:
        raise RelationshipGraphValidationError("edge evidence is not public-safe") from exc


def _validate_edge_props(props: Mapping[str, Any], rel_type: str) -> None:
    if props.get("basis") != "observed":
        raise RelationshipGraphValidationError("phase 1 edges must be observed")
    confidence = props.get("confidence")
    if isinstance(confidence, bool) or not isinstance(confidence, int) or confidence != 1:
        raise RelationshipGraphValidationError("phase 1 edge confidence must be integer 1")
    evidence = props.get("evidence")
    if not isinstance(evidence, (list, tuple)) or not evidence:
        raise RelationshipGraphValidationError("edge evidence is required")
    if len(evidence) > MAX_EDGE_EVIDENCE:
        raise RelationshipGraphValidationError("edge evidence exceeds the representative cap")
    text_evidence = [str(item) for item in evidence]
    if text_evidence != sorted(set(text_evidence)):
        raise RelationshipGraphValidationError("edge evidence must be sorted and unique")
    for item in text_evidence:
        _validate_evidence_ref(item)
    count = props.get("evidence_count")
    if isinstance(count, bool) or not isinstance(count, int) or count < 1:
        raise RelationshipGraphValidationError("edge evidence_count must be a positive integer")
    if count < len(text_evidence):
        raise RelationshipGraphValidationError("edge evidence_count is inconsistent")
    truncated = props.get("truncated")
    if not isinstance(truncated, bool):
        raise RelationshipGraphValidationError("edge truncated must be a boolean")
    overflow = props.get("overflow_evidence_ref")
    if truncated:
        if count <= len(text_evidence):
            raise RelationshipGraphValidationError("truncated edge needs a larger evidence_count")
        require_sha256(overflow, "overflow_evidence_ref")
    else:
        if overflow is not None:
            raise RelationshipGraphValidationError("untruncated edge cannot carry an overflow reference")
        if count != len(text_evidence):
            raise RelationshipGraphValidationError("untruncated edge evidence_count must equal evidence length")
    for key in ("rule_id", "rule_version", "source_revision"):
        value = props.get(key)
        if not isinstance(value, str) or not value:
            raise RelationshipGraphValidationError(f"edge {key} is required")
    _validate_time(props.get("time"), "edge")
    for extra in EDGE_REQUIRED_EXTRA_PROPS[rel_type]:
        if extra not in props:
            raise RelationshipGraphValidationError(f"edge {rel_type} is missing {extra}")


def validate_phase1_graph(graph: SessionRelationshipGraph) -> None:
    """Fail closed on any Phase 1 identity, scope, endpoint or props violation."""

    if not isinstance(graph, SessionRelationshipGraph):
        raise RelationshipGraphValidationError("graph must be a SessionRelationshipGraph")
    require_non_empty(graph.project, "project")
    require_sha256(graph.version_key, "version_key")
    if not isinstance(graph.provider, str) or not graph.provider:
        raise RelationshipGraphValidationError("provider is required")

    node_map: dict[str, RgNode] = {}
    for node in graph.nodes:
        if node.label not in RG_PHASE1_NODE_LABELS:
            raise RelationshipGraphValidationError("unsupported relationship graph label")
        if node.project != graph.project or node.version_key != graph.version_key:
            raise RelationshipGraphValidationError("node scope does not match the graph")
        expected = compute_rg_node_id(node.label, node.project, node.version_key, node.natural_key)
        if node.node_id != expected:
            raise RelationshipGraphValidationError("node_id is not deterministic for its natural key")
        existing = node_map.get(node.node_id)
        if existing is not None:
            if (existing.label, existing.project, existing.version_key) != (
                node.label,
                node.project,
                node.version_key,
            ):
                raise GraphNodeIdentityConflictError("pg graph node identity conflict")
            raise RelationshipGraphValidationError("duplicate node id in one graph")
        _validate_props_common(node.props, "node")
        _validate_node_props(node.props)
        node_map[node.node_id] = node

    if not graph.session_node_id or graph.session_node_id not in node_map:
        raise RelationshipGraphValidationError("session node is missing from the graph")
    if node_map[graph.session_node_id].label != "RgSession":
        raise RelationshipGraphValidationError("session node id must reference RgSession")

    seen_edges: set[tuple[str, str, str, str, str]] = set()
    for edge in graph.edges:
        if edge.rel_type not in RG_PHASE1_EDGE_TYPES:
            raise RelationshipGraphValidationError("unsupported relationship graph edge type")
        if edge.project != graph.project or edge.version_key != graph.version_key:
            raise RelationshipGraphValidationError("edge scope does not match the graph")
        if edge.src_id == edge.dst_id:
            raise RelationshipGraphValidationError("self edges are not allowed")
        src = node_map.get(edge.src_id)
        dst = node_map.get(edge.dst_id)
        if src is None or dst is None:
            raise RelationshipGraphValidationError("edge endpoint is missing from the graph")
        allowed_src, allowed_dst = EDGE_ENDPOINT_CONTRACTS[edge.rel_type]
        if src.label not in allowed_src or dst.label not in allowed_dst:
            raise RelationshipGraphValidationError("edge endpoint labels violate the contract")
        if edge.natural_key() in seen_edges:
            raise RelationshipGraphValidationError("duplicate edge natural key")
        seen_edges.add(edge.natural_key())
        _validate_props_common(edge.props, "edge")
        _validate_edge_props(edge.props, edge.rel_type)
