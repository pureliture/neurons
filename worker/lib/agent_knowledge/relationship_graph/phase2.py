"""Relationship graph Phase 2: cross-session linking over one pinned generation.

This module is an explicit, offline batch projection. The caller supplies the
complete approved session list for one immutable projection generation plus the
canonical project scope. A changed target set is a new generation and therefore
a new ``version_key``; replaying the same generation is idempotent.

Only observed (O) and deterministic aggregate (D) edges are stored. Every
``RG_POSSIBLE_*`` / inferred edge belongs to Phase 3 and is rejected here.

The natural keys below are canonical and opaque: raw entity identifiers, agent
references and repository paths are never stored in node props or natural keys.
Input metadata is validated fail-closed and only opaque references survive.
"""

from __future__ import annotations

from bisect import bisect_left
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field, fields, is_dataclass
from datetime import datetime
import re
import unicodedata
from typing import Any

from ..postgres_store.graph_migrate_from_neo4j import compute_node_id
from ..postgres_store.pg_graph_store import (
    GraphNodeIdentityConflictError,
    GraphStoreError,
    PgGraphStore,
)
from ..public_safe_util import (
    OPAQUE_ID_RE,
    SHA256_RE,
    ensure_public_safe,
    hash_payload,
    require_sha256,
)
from .schema import (
    MAX_EDGE_EVIDENCE,
    RG_PHASE1_NODE_LABELS,
    RgEdge,
    RgNode,
    SessionRelationshipGraph,
    RelationshipGraphValidationError,
    _validate_evidence_ref,
    _validate_node_props,
    _validate_props_common,
    _validate_time,
    build_edge_props,
    build_node_props,
    compute_rg_node_id,
    normalize_repo_relative_path,
    normalize_utc_timestamp,
    serialize_natural_key,
    validate_phase1_graph,
)

RG_PHASE2_NORMALIZER_VERSION = "relationship-graph.phase2.normalizer.v1"
RG_PHASE2_DICT_VERSION = "relationship-graph.phase2.dict.v1"

NEAR_BEFORE_WINDOW_SECONDS = 24 * 60 * 60
NEAR_BEFORE_MAX_TARGETS = 3

# Phase 2 adds shared dictionary nodes on top of the Phase 1 session-internal
# labels. RgDecision / RgSession / RgFile / RgEntity endpoints may come from the
# Phase 1 input; only the labels below are ever written by this module.
RG_PHASE2_NODE_LABELS: tuple[str, ...] = (
    "RgProject",
    "RgAgent",
    "RgFile",
    "RgModule",
    "RgFeature",
    "RgEntity",
)

RG_PHASE2_EDGE_TYPES: tuple[str, ...] = (
    "RG_IN_PROJECT",
    "RG_BY_AGENT",
    "RG_IN_MODULE",
    "RG_TOUCHED",
    "RG_WORKED_ON",
    "RG_HAS_ENTITY",
    "RG_NEAR_BEFORE",
    "RG_CARRIES_FORWARD",
    "RG_SUPERSEDES",
    "RG_CONTINUES",
    "RG_DUPLICATE_OF",
)

# Query-time relations: computed from the batch artifact, never stored.
RG_PHASE2_READ_RELATIONS: tuple[str, ...] = (
    "SAME_PROJECT",
    "SHARES_FILE",
    "SHARES_MODULE",
    "SHARES_ENTITY",
    "DIFFERENT_FEATURE",
)

PHASE2_EDGE_ENDPOINT_CONTRACTS: Mapping[str, tuple[frozenset[str], frozenset[str]]] = {
    "RG_IN_PROJECT": (frozenset({"RgSession"}), frozenset({"RgProject"})),
    "RG_BY_AGENT": (frozenset({"RgSession"}), frozenset({"RgAgent"})),
    "RG_IN_MODULE": (frozenset({"RgFile"}), frozenset({"RgModule"})),
    "RG_TOUCHED": (frozenset({"RgSession"}), frozenset({"RgFile"})),
    "RG_WORKED_ON": (frozenset({"RgSession"}), frozenset({"RgFeature"})),
    "RG_HAS_ENTITY": (frozenset({"RgSession"}), frozenset({"RgEntity"})),
    "RG_NEAR_BEFORE": (frozenset({"RgSession"}), frozenset({"RgSession"})),
    "RG_CARRIES_FORWARD": (frozenset({"RgDecision"}), frozenset({"RgDecision"})),
    "RG_SUPERSEDES": (frozenset({"RgDecision"}), frozenset({"RgDecision"})),
    "RG_CONTINUES": (frozenset({"RgSession"}), frozenset({"RgSession"})),
    "RG_DUPLICATE_OF": (frozenset({"RgSession"}), frozenset({"RgSession"})),
}

PHASE2_EDGE_GRADES: Mapping[str, str] = {
    "RG_IN_PROJECT": "O",
    "RG_BY_AGENT": "O",
    "RG_IN_MODULE": "D",
    "RG_TOUCHED": "D",
    "RG_WORKED_ON": "D",
    "RG_HAS_ENTITY": "D",
    "RG_NEAR_BEFORE": "D",
    "RG_CARRIES_FORWARD": "O",
    "RG_SUPERSEDES": "O",
    "RG_CONTINUES": "D",
    "RG_DUPLICATE_OF": "O",
}

PHASE2_EDGE_REQUIRED_EXTRA_PROPS: Mapping[str, tuple[str, ...]] = {
    "RG_IN_PROJECT": ("scope_kind",),
    "RG_BY_AGENT": ("role",),
    "RG_IN_MODULE": ("mapping_version",),
    "RG_TOUCHED": ("count", "first_at", "last_at"),
    "RG_WORKED_ON": ("activity", "taxonomy_version"),
    "RG_HAS_ENTITY": ("count", "first_at", "last_at"),
    "RG_NEAR_BEFORE": ("gap_seconds", "axis", "window"),
    "RG_CARRIES_FORWARD": ("reference_kind",),
    "RG_SUPERSEDES": ("effective_at", "scope"),
    "RG_CONTINUES": ("mode", "count"),
    "RG_DUPLICATE_OF": ("reason", "canonical_policy"),
}

APPROVED_PROJECT_ATTRIBUTION_KINDS: frozenset[str] = frozenset(
    {"registered_repository", "workspace_manifest", "operator_approved_alias"}
)
APPROVED_AGENT_ROLES: frozenset[str] = frozenset(
    {"primary", "subagent", "reviewer", "system"}
)
PHASE2_ENTITY_KINDS: frozenset[str] = frozenset(
    {"symbol", "package", "class", "function", "type", "service", "config_key", "concept"}
)
# Only the kinds whose identity grammar is explicitly case-insensitive may fold
# case. Symbols and code identifiers stay case-sensitive.
PHASE2_CASEFOLD_ENTITY_KINDS: frozenset[str] = frozenset(
    {"package", "service", "config_key", "concept"}
)
PHASE2_SCOPED_ENTITY_KINDS: frozenset[str] = frozenset(
    {"symbol", "class", "function", "type"}
)
MODULE_LEVEL_SYMBOL_OWNER = "<module>"
APPROVED_MENTION_MATCH_KINDS: frozenset[str] = frozenset(
    {"explicit", "explicit_token", "exact", "typed_argument", "markdown_link"}
)
FEATURE_ACTIVITIES: frozenset[str] = frozenset({"change", "check"})
DECISION_LINK_KINDS: frozenset[str] = frozenset({"carries_forward", "supersedes"})
TERMINAL_DECISION_STATUSES: frozenset[str] = frozenset(
    {"superseded", "retracted", "rejected", "withdrawn"}
)
CONTINUATION_MODES: frozenset[str] = frozenset(
    {"carries_forward", "supersedes", "mixed"}
)

PHASE2_OMISSION_REASON_CODES: frozenset[str] = frozenset(
    {
        "ambiguous_decision_target",
        "unknown_decision_target",
        "self_decision_link",
        "decision_order_unproven",
        "decision_target_terminal",
        "unowned_entity_mention",
        "entity_kind_mismatch",
        "unbound_phase1_file",
        "no_activity_ground",
        "unknown_session_time",
        "inverted_session_time",
        "ambiguous_module_boundary",
    }
)

_SAFE_TOKEN_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:-]{0,159}$")
_SAFE_REF_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:/@+-]{0,199}$")
_AXIS_KINDS: tuple[str, ...] = ("entity", "feature", "file", "module")


def _non_empty(value: Any, field_name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise RelationshipGraphValidationError(f"{field_name} is required")
    return value.strip()


def _public(value: str, field_name: str) -> str:
    try:
        ensure_public_safe(value, field_name)
    except ValueError as exc:
        raise RelationshipGraphValidationError(f"{field_name} is not public-safe") from exc
    return value


def _require_opaque(value: Any, field_name: str) -> str:
    text = _non_empty(value, field_name)
    if not (SHA256_RE.fullmatch(text) or OPAQUE_ID_RE.fullmatch(text)):
        raise RelationshipGraphValidationError(f"{field_name} must be an opaque reference")
    return _public(text, field_name)


def _require_token(value: Any, field_name: str) -> str:
    text = _non_empty(value, field_name)
    if not _SAFE_TOKEN_RE.fullmatch(text):
        raise RelationshipGraphValidationError(f"{field_name} must be a canonical token")
    return _public(text, field_name)


def _require_safe_ref(value: Any, field_name: str) -> str:
    text = _non_empty(value, field_name)
    if not _SAFE_REF_RE.fullmatch(text):
        raise RelationshipGraphValidationError(f"{field_name} must be a canonical reference")
    return _public(text, field_name)


def _require_project_key(value: Any, field_name: str = "project") -> str:
    text = _non_empty(value, field_name)
    if text.startswith("/") or "\\" in text or any(char.isspace() for char in text):
        raise RelationshipGraphValidationError(f"{field_name} must be a canonical project key")
    return _public(text, field_name)


def _require_sha256_value(value: Any, field_name: str) -> str:
    try:
        return require_sha256(value, field_name)
    except ValueError as exc:
        raise RelationshipGraphValidationError(
            f"{field_name} must be sha256:<64 hex>"
        ) from exc


def _optional_utc(value: Any, field_name: str) -> str | None:
    if value is None or value == "":
        return None
    if not isinstance(value, str):
        raise RelationshipGraphValidationError(f"{field_name} must be a timestamp string")
    normalized, _precision = normalize_utc_timestamp(value)
    if normalized is None:
        return None
    return normalized


def _required_utc(value: Any, field_name: str) -> str:
    normalized = _optional_utc(value, field_name)
    if normalized is None:
        raise RelationshipGraphValidationError(
            f"{field_name} must be a timezone-aware timestamp"
        )
    return normalized


def _utc_interval(started_at: Any, ended_at: Any) -> tuple[str, str] | None:
    start = _optional_utc(started_at, "started_at")
    end = _optional_utc(ended_at, "ended_at")
    if start is None or end is None:
        return None
    if _parse_utc(end) < _parse_utc(start):
        return None
    return start, end


def _parse_utc(value: str) -> datetime:
    return datetime.fromisoformat(value)


def _gap_seconds(earlier_end: str, later_start: str) -> float:
    delta = _parse_utc(later_start) - _parse_utc(earlier_end)
    return delta.total_seconds()


# --- natural keys -----------------------------------------------------------


def _project_natural_key(project: str) -> str:
    return serialize_natural_key("rg-project-v1", project)


def _agent_natural_key(trust_domain: str, agent_ref: str) -> str:
    return serialize_natural_key("rg-agent-v1", trust_domain, agent_ref)


def _file_natural_key(repo_ref: str, tree_ref: str, opaque_path: str) -> str:
    return serialize_natural_key("rg-file-v1", repo_ref, tree_ref, opaque_path)


def _module_natural_key(repo_ref: str, module_key: str) -> str:
    return serialize_natural_key("rg-module-v1", repo_ref, module_key)


def _feature_natural_key(taxonomy_ref: str, feature_key: str) -> str:
    return serialize_natural_key("rg-feature-v1", taxonomy_ref, feature_key)


def _entity_natural_key(entity_kind: str, namespace: str, identifier_ref: str) -> str:
    return serialize_natural_key("rg-entity-v1", entity_kind, namespace, identifier_ref)


def _entity_identifier_ref(
    entity_kind: str, namespace: str, normalized: str, scope_ref: str
) -> str:
    return hash_payload(
        ["rg-entity-id-v1", entity_kind, namespace, normalized, scope_ref]
    )


# --- small graph helpers ----------------------------------------------------


def _edge_natural_key_text(edge: RgEdge) -> str:
    return serialize_natural_key(*edge.natural_key())


def _edge_evidence_ref(edge: RgEdge) -> str:
    return hash_payload(["rg-phase2-edge-evidence-v1", _edge_natural_key_text(edge)])


def _session_source_ref(phase1: SessionRelationshipGraph) -> str:
    node = phase1.node_map().get(phase1.session_node_id)
    if node is None:
        raise RelationshipGraphValidationError("phase 1 session endpoint is invalid")
    provenance = node.props.get("provenance")
    if not isinstance(provenance, Mapping):
        raise RelationshipGraphValidationError(
            "phase 1 session provenance is missing"
        )
    return _require_opaque(provenance.get("source_ref"), "session source_ref")


def _path_text(path: Sequence[RgEdge]) -> str:
    return ">".join(_edge_natural_key_text(edge) for edge in path)


def _path_evidence_ref(rule_id: str, path: Sequence[RgEdge]) -> str:
    return hash_payload(["rg-phase2-evidence-v1", rule_id, _path_text(path)])


def _evidence_ref(rule_id: str, *parts: Any) -> str:
    return hash_payload(["rg-phase2-evidence-v1", rule_id, *parts])


def _edge_time(observed_at: str | None) -> dict[str, Any]:
    return {
        "observed_at": observed_at,
        "started_at": None,
        "ended_at": None,
        "source": "derived_rule" if observed_at else "unavailable",
        "precision": "exact" if observed_at else "unknown",
    }


def _phase2_edge(
    src_id: str,
    rel_type: str,
    dst_id: str,
    *,
    project: str,
    version_key: str,
    rule_id: str,
    evidence: Iterable[str],
    observed_at: str | None,
    source_revision: str,
    extra: Mapping[str, Any],
) -> RgEdge:
    props = build_edge_props(
        rule_id=rule_id,
        evidence=evidence,
        time=_edge_time(observed_at),
        source_revision=source_revision,
        extra=extra,
    )
    if props.get("truncated") is True:
        # A hash-only overflow reference is not a protected restore path.
        props["evidence_complete"] = False
    return RgEdge(
        src_id=src_id,
        rel_type=rel_type,
        dst_id=dst_id,
        project=project,
        version_key=version_key,
        props=props,
    )


def _dictionary_node_props(
    *,
    source_kind: str,
    provider: str,
    source_ref: str,
    source_revision: str,
    extra: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    # Dictionary provenance is deliberately independent of any one session:
    # replacing a session must never rewrite a shared node's provenance.
    return build_node_props(
        time_source="dictionary",
        precision="unknown",
        source_kind=source_kind,
        provider=provider,
        source_ref=source_ref,
        source_revision=source_revision,
        extra=extra,
    )


def _phase2_node(
    label: str,
    project: str,
    version_key: str,
    natural_key: str,
    props: Mapping[str, Any],
) -> RgNode:
    node_id = compute_node_id(label, project, version_key, natural_key)
    return RgNode(
        label=label,
        project=project,
        version_key=version_key,
        natural_key=natural_key,
        props=dict(props),
        node_id=node_id,
    )


# --- input models -----------------------------------------------------------


@dataclass(frozen=True)
class ProjectScope:
    """Approved canonical project attribution for one generation.

    ``attribution_ref`` is the opaque evidence reference. Aliases are resolved
    upstream; this scope never guesses a project from a cwd, a display name or
    a provider.
    """

    project: str
    attribution_kind: str
    attribution_ref: str
    attribution_version: str = "project-scope.v1"

    def __post_init__(self) -> None:
        _require_project_key(self.project)
        if self.attribution_kind not in APPROVED_PROJECT_ATTRIBUTION_KINDS:
            raise RelationshipGraphValidationError(
                "project attribution kind is not approved"
            )
        _require_opaque(self.attribution_ref, "attribution_ref")
        _require_token(self.attribution_version, "attribution_version")


@dataclass(frozen=True)
class AgentIdentity:
    """Explicit execution identity; a provider name is never an agent id."""

    trust_domain: str
    agent_ref: str
    role: str
    identity_version: str = "agent-identity.v1"


@dataclass(frozen=True)
class FileBinding:
    """Approved Phase 1 file endpoint to Phase 2 repository/tree/path identity."""

    phase1_node_id: str
    repo_ref: str
    logical_tree_ref: str
    relative_path: str
    case_sensitive: bool = True
    revision_ref: str = ""
    boundary_verified: bool = False
    evidence_ref: str = ""


@dataclass(frozen=True)
class ModuleSegment:
    """One module dictionary entry: a repo-relative path prefix and its key."""

    module_key: str
    path_prefix: str
    evidence_ref: str = ""


@dataclass(frozen=True)
class ModuleDictionary:
    """Approved module dictionary for one repository and mapping version."""

    repo_ref: str
    mapping_version: str
    segments: tuple[ModuleSegment, ...] = ()
    case_sensitive: bool = True
    manifest_ref: str = ""


@dataclass(frozen=True)
class FeatureBinding:
    """Approved task/feature taxonomy binding with an activity axis."""

    task_ref: str
    taxonomy_ref: str
    taxonomy_version: str
    feature_key: str
    activity: str
    activity_endpoint_ids: tuple[str, ...] = ()
    mapping_evidence_ref: str = ""


@dataclass(frozen=True)
class EntityBinding:
    """Approved Phase 1 entity endpoint identity and normalization contract."""

    phase1_node_id: str
    entity_kind: str
    namespace: str
    identifier: str
    casefold: bool = False
    source_evidence: str = ""
    symbol_scope: tuple[str, str, str, str] | None = None


@dataclass(frozen=True)
class DecisionLink:
    """Structured decision succession link recorded by one session."""

    source_decision_node_id: str
    target_decision_ref: str
    link_kind: str
    link_ref: str
    recorded_at: str | None = None
    approved: bool = False
    effective_at: str | None = None
    supersede_scope: str = ""
    reference_kind: str = "explicit"


@dataclass(frozen=True)
class DuplicateProof:
    """Verified same-capture proof plus a full ordered event fingerprint."""

    capture_ref: str
    source_alias_ref: str
    event_fingerprint: str
    capture_first_seen_at: str | None = None


@dataclass(frozen=True)
class Phase2SessionInput:
    """One Phase 1 graph plus the validated Phase 2 metadata it is projected with.

    ``phase1.session_node_id`` is the canonical session identity ``S`` for the
    generation: it is deterministic from the scoped session natural key.
    """

    phase1: SessionRelationshipGraph
    adopted_revision: str
    started_at: str | None = None
    ended_at: str | None = None
    agent: AgentIdentity | None = None
    files: tuple[FileBinding, ...] = ()
    module_dictionary: ModuleDictionary | None = None
    features: tuple[FeatureBinding, ...] = ()
    entities: tuple[EntityBinding, ...] = ()
    decision_refs: Mapping[str, str] = field(default_factory=dict)
    decision_links: tuple[DecisionLink, ...] = ()
    decision_times: Mapping[str, str] = field(default_factory=dict)
    duplicate: DuplicateProof | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "decision_refs", dict(self.decision_refs))
        object.__setattr__(self, "decision_times", dict(self.decision_times))


@dataclass(frozen=True)
class Phase2InputEndpoint:
    """One Phase 1 endpoint that a Phase 2 edge refers to.

    ``natural_key`` is memory-only: it proves that ``node_id`` is the scoped
    deterministic id for ``label`` and is never written to PostgreSQL or output.
    """

    node_id: str
    label: str
    natural_key: str


@dataclass(frozen=True)
class Phase2Phase1InputProof:
    """Proof that the Phase 2 projection was built from this Phase 1 input.

    ``referenced_endpoints`` is the validated scope index: every Phase 1 node a
    Phase 2 edge points at is listed here, and nothing else.
    """

    session_node_id: str
    source_revision: str
    node_count: int
    edge_count: int
    graph_digest: str
    referenced_endpoints: tuple[Phase2InputEndpoint, ...] = ()


@dataclass(frozen=True)
class Phase2Omission:
    """One isolated Phase 2 ambiguity with an opaque subject reference."""

    reason_code: str
    subject_ref: str = ""

    def __post_init__(self) -> None:
        if self.reason_code not in PHASE2_OMISSION_REASON_CODES:
            raise RelationshipGraphValidationError("unknown phase 2 omission reason")
        if self.subject_ref:
            _require_opaque(self.subject_ref, "omission subject_ref")

    def sort_key(self) -> tuple[str, str]:
        return (self.reason_code, self.subject_ref)


@dataclass(frozen=True)
class Phase2RelationshipGraph:
    """New Phase 2 nodes/edges plus the Phase 1 input endpoint proofs."""

    project: str
    version_key: str
    project_scope: ProjectScope
    nodes: tuple[RgNode, ...] = ()
    edges: tuple[RgEdge, ...] = ()
    phase1_inputs: tuple[Phase2Phase1InputProof, ...] = ()
    omissions: tuple[Phase2Omission, ...] = ()

    def node_map(self) -> dict[str, RgNode]:
        return {node.node_id: node for node in self.nodes}


@dataclass(frozen=True)
class Phase2RelationshipGraphWriteResult:
    project: str
    version_key: str
    nodes_written: int
    edges_written: int


# --- graph validation -------------------------------------------------------


def _validate_phase2_edge_props(
    props: Mapping[str, Any], rel_type: str, *, project_scope: ProjectScope
) -> None:
    if props.get("basis") != "observed":
        raise RelationshipGraphValidationError(
            "phase 2 storage rejects inferred edges; RG_POSSIBLE_* belongs to phase 3"
        )
    confidence = props.get("confidence")
    if isinstance(confidence, bool) or not isinstance(confidence, int) or confidence != 1:
        raise RelationshipGraphValidationError(
            "phase 2 edge confidence must be integer 1"
        )
    evidence = props.get("evidence")
    if not isinstance(evidence, (list, tuple)) or not evidence:
        raise RelationshipGraphValidationError("edge evidence is required")
    if len(evidence) > MAX_EDGE_EVIDENCE:
        raise RelationshipGraphValidationError(
            "edge evidence exceeds the representative cap"
        )
    text_evidence = [str(item) for item in evidence]
    if text_evidence != sorted(set(text_evidence)):
        raise RelationshipGraphValidationError(
            "edge evidence must be sorted and unique"
        )
    for item in text_evidence:
        _validate_evidence_ref(item)
    count = props.get("evidence_count")
    if isinstance(count, bool) or not isinstance(count, int) or count < 1:
        raise RelationshipGraphValidationError(
            "edge evidence_count must be a positive integer"
        )
    if count < len(text_evidence):
        raise RelationshipGraphValidationError("edge evidence_count is inconsistent")
    truncated = props.get("truncated")
    if not isinstance(truncated, bool):
        raise RelationshipGraphValidationError("edge truncated must be a boolean")
    if truncated and props.get("evidence_complete") is True:
        raise RelationshipGraphValidationError(
            "truncated edge cannot claim complete evidence"
        )
    overflow = props.get("overflow_evidence_ref")
    if truncated:
        if count <= len(text_evidence):
            raise RelationshipGraphValidationError(
                "truncated edge needs a larger evidence_count"
            )
        _require_sha256_value(overflow, "overflow_evidence_ref")
    else:
        if overflow is not None:
            raise RelationshipGraphValidationError(
                "untruncated edge cannot carry an overflow reference"
            )
        if count != len(text_evidence):
            raise RelationshipGraphValidationError(
                "untruncated edge evidence_count must equal evidence length"
            )
    for key in ("rule_id", "rule_version", "source_revision"):
        value = props.get(key)
        if not isinstance(value, str) or not value:
            raise RelationshipGraphValidationError(f"edge {key} is required")
    _validate_time(props.get("time"), "edge")
    for extra in PHASE2_EDGE_REQUIRED_EXTRA_PROPS[rel_type]:
        if extra not in props:
            raise RelationshipGraphValidationError(
                f"edge {rel_type} is missing {extra}"
            )
    if rel_type == "RG_IN_PROJECT":
        if props.get("scope_kind") != project_scope.attribution_kind:
            raise RelationshipGraphValidationError(
                "IN_PROJECT scope kind does not match the project scope"
            )
    elif rel_type == "RG_BY_AGENT":
        if props.get("role") not in APPROVED_AGENT_ROLES:
            raise RelationshipGraphValidationError("BY_AGENT role is not approved")
    elif rel_type in ("RG_TOUCHED", "RG_HAS_ENTITY"):
        count_value = props.get("count")
        if (
            isinstance(count_value, bool)
            or not isinstance(count_value, int)
            or count_value < 1
        ):
            raise RelationshipGraphValidationError(
                f"{rel_type} count must be a positive integer"
            )
        first_at = props.get("first_at")
        last_at = props.get("last_at")
        if (first_at is None) != (last_at is None):
            raise RelationshipGraphValidationError(
                f"{rel_type} first_at/last_at must both be known or both unknown"
            )
        if first_at is not None:
            first = _required_utc(first_at, "first_at")
            last = _required_utc(last_at, "last_at")
            if _parse_utc(first) > _parse_utc(last):
                raise RelationshipGraphValidationError(
                    f"{rel_type} first_at is after last_at"
                )
    elif rel_type == "RG_NEAR_BEFORE":
        gap = props.get("gap_seconds")
        if (
            isinstance(gap, bool)
            or not isinstance(gap, (int, float))
            or not (0 <= gap <= NEAR_BEFORE_WINDOW_SECONDS)
        ):
            raise RelationshipGraphValidationError(
                "NEAR_BEFORE gap_seconds is outside the window"
            )
        if props.get("window") != NEAR_BEFORE_WINDOW_SECONDS:
            raise RelationshipGraphValidationError("NEAR_BEFORE window is invalid")
        axis = props.get("axis")
        if (
            not isinstance(axis, (list, tuple))
            or not axis
            or list(axis) != sorted(set(str(item) for item in axis))
            or not set(axis) <= set(_AXIS_KINDS)
        ):
            raise RelationshipGraphValidationError("NEAR_BEFORE axis is invalid")
    elif rel_type == "RG_CONTINUES":
        if props.get("mode") not in CONTINUATION_MODES:
            raise RelationshipGraphValidationError("CONTINUES mode is invalid")
        count_value = props.get("count")
        if (
            isinstance(count_value, bool)
            or not isinstance(count_value, int)
            or count_value < 1
        ):
            raise RelationshipGraphValidationError(
                "CONTINUES count must be a positive integer"
            )
    elif rel_type == "RG_SUPERSEDES":
        _required_utc(props.get("effective_at"), "effective_at")
        _non_empty(props.get("scope"), "scope")
    elif rel_type == "RG_WORKED_ON":
        activity = props.get("activity")
        parts = str(activity).split("+") if isinstance(activity, str) else []
        if (
            not parts
            or parts != sorted(set(parts))
            or not set(parts) <= FEATURE_ACTIVITIES
        ):
            raise RelationshipGraphValidationError(
                "WORKED_ON activity must preserve change vs check"
            )
        _require_token(props.get("taxonomy_version"), "taxonomy_version")
    elif rel_type == "RG_IN_MODULE":
        _require_token(props.get("mapping_version"), "mapping_version")
    elif rel_type == "RG_DUPLICATE_OF":
        _non_empty(props.get("reason"), "reason")
        _non_empty(props.get("canonical_policy"), "canonical_policy")


PHASE2_NATURAL_KEY_TAGS: Mapping[str, str] = {
    "RgProject": "rg-project-v1",
    "RgAgent": "rg-agent-v1",
    "RgFile": "rg-file-v1",
    "RgModule": "rg-module-v1",
    "RgFeature": "rg-feature-v1",
    "RgEntity": "rg-entity-v1",
}


def _validate_phase2_natural_key(node: RgNode) -> None:
    tag = PHASE2_NATURAL_KEY_TAGS[node.label]
    if not node.natural_key.startswith(serialize_natural_key(tag)):
        raise RelationshipGraphValidationError(
            "node natural key does not match its label contract"
        )
    _public(node.natural_key, "natural_key")


def _input_endpoint_index(
    graph: Phase2RelationshipGraph,
) -> tuple[dict[str, str], dict[str, set[str]]]:
    index: dict[str, str] = {}
    referenced_by_session: dict[str, set[str]] = {
        proof.session_node_id: set() for proof in graph.phase1_inputs
    }
    new_node_ids = {node.node_id for node in graph.nodes}
    for node in graph.nodes:
        existing = index.get(node.node_id)
        if existing is not None and existing != node.label:
            raise RelationshipGraphValidationError(
                "node id is reused across labels in one graph"
            )
        index[node.node_id] = node.label
    for proof in graph.phase1_inputs:
        if proof.session_node_id in new_node_ids:
            raise RelationshipGraphValidationError(
                "phase 1 input proof overlaps a new phase 2 node"
            )
        for endpoint in proof.referenced_endpoints:
            if endpoint.label not in RG_PHASE1_NODE_LABELS:
                raise RelationshipGraphValidationError(
                    "phase 1 input endpoint has a phase 2 label"
                )
            _require_sha256_value(endpoint.node_id, "phase 1 endpoint node_id")
            expected = compute_rg_node_id(
                endpoint.label,
                graph.project,
                graph.version_key,
                endpoint.natural_key,
            )
            if expected != endpoint.node_id:
                raise RelationshipGraphValidationError(
                    "phase 1 endpoint id does not match its scoped label/natural key"
                )
            existing = index.get(endpoint.node_id)
            if existing is not None and existing != endpoint.label:
                raise RelationshipGraphValidationError(
                    "endpoint label conflicts with another endpoint"
                )
            index[endpoint.node_id] = endpoint.label
            referenced_by_session[proof.session_node_id].add(endpoint.node_id)
    return index, referenced_by_session


def validate_phase2_graph(graph: Phase2RelationshipGraph) -> None:
    """Fail closed on identity, scope, endpoint, props and observed-only rules."""

    if not isinstance(graph, Phase2RelationshipGraph):
        raise RelationshipGraphValidationError(
            "graph must be a Phase2RelationshipGraph"
        )
    _require_project_key(graph.project)
    _require_sha256_value(graph.version_key, "version_key")
    if not isinstance(graph.project_scope, ProjectScope):
        raise RelationshipGraphValidationError(
            "project_scope must be a ProjectScope"
        )
    if graph.project_scope.project != graph.project:
        raise RelationshipGraphValidationError(
            "project scope does not match the graph project"
        )
    for omission in graph.omissions:
        if not isinstance(omission, Phase2Omission):
            raise RelationshipGraphValidationError("phase 2 omission is invalid")

    node_map: dict[str, RgNode] = {}
    for node in graph.nodes:
        if node.label not in RG_PHASE2_NODE_LABELS:
            raise RelationshipGraphValidationError(
                "unsupported phase 2 relationship graph label"
            )
        _validate_phase2_natural_key(node)
        if node.project != graph.project or node.version_key != graph.version_key:
            raise RelationshipGraphValidationError(
                "node scope does not match the graph"
            )
        expected = compute_node_id(
            node.label, node.project, node.version_key, node.natural_key
        )
        if node.node_id != expected:
            raise RelationshipGraphValidationError(
                "node_id is not deterministic for its natural key"
            )
        if node.node_id in node_map:
            raise RelationshipGraphValidationError("duplicate node id in one graph")
        _validate_props_common(node.props, "node")
        _validate_node_props(node.props)
        node_map[node.node_id] = node

    proof_sessions: set[str] = set()
    for proof in graph.phase1_inputs:
        if not isinstance(proof, Phase2Phase1InputProof):
            raise RelationshipGraphValidationError("phase 1 input proof is invalid")
        _require_sha256_value(proof.session_node_id, "session_node_id")
        if proof.session_node_id in proof_sessions:
            raise RelationshipGraphValidationError(
                "duplicate phase 1 input proof for one session"
            )
        proof_sessions.add(proof.session_node_id)
        if not isinstance(proof.source_revision, str) or not proof.source_revision:
            raise RelationshipGraphValidationError(
                "phase 1 input source revision is required"
            )
        _public(proof.source_revision, "source_revision")
        if not any(
            endpoint.node_id == proof.session_node_id
            for endpoint in proof.referenced_endpoints
        ):
            raise RelationshipGraphValidationError(
                "phase 1 input proof must reference its own session anchor"
            )
        for count in (proof.node_count, proof.edge_count):
            if isinstance(count, bool) or not isinstance(count, int) or count < 0:
                raise RelationshipGraphValidationError(
                    "phase 1 input counts must be non-negative integers"
                )
        _require_opaque(proof.graph_digest, "graph_digest")

    endpoint_index, referenced_by_session = _input_endpoint_index(graph)
    for proof in graph.phase1_inputs:
        if endpoint_index.get(proof.session_node_id) != "RgSession":
            raise RelationshipGraphValidationError(
                "phase 1 input proof must reference its RgSession endpoint"
            )

    seen_edges: set[tuple[str, str, str, str, str]] = set()
    duplicate_sources: set[str] = set()
    duplicate_targets: set[str] = set()
    used_endpoints: set[str] = set()
    for edge in graph.edges:
        if edge.rel_type.startswith("RG_POSSIBLE_"):
            raise RelationshipGraphValidationError(
                "phase 2 storage rejects inferred RG_POSSIBLE_* edges"
            )
        if edge.rel_type not in RG_PHASE2_EDGE_TYPES:
            raise RelationshipGraphValidationError(
                "unsupported phase 2 relationship graph edge type"
            )
        if edge.project != graph.project or edge.version_key != graph.version_key:
            raise RelationshipGraphValidationError("edge scope does not match the graph")
        if edge.src_id == edge.dst_id:
            raise RelationshipGraphValidationError("self edges are not allowed")
        src_label = endpoint_index.get(edge.src_id)
        dst_label = endpoint_index.get(edge.dst_id)
        if src_label is None or dst_label is None:
            raise RelationshipGraphValidationError(
                "edge endpoint is not declared by this graph or its phase 1 inputs"
            )
        allowed_src, allowed_dst = PHASE2_EDGE_ENDPOINT_CONTRACTS[edge.rel_type]
        if src_label not in allowed_src or dst_label not in allowed_dst:
            raise RelationshipGraphValidationError(
                "edge endpoint labels violate the contract"
            )
        if edge.natural_key() in seen_edges:
            raise RelationshipGraphValidationError("duplicate edge natural key")
        seen_edges.add(edge.natural_key())
        _validate_props_common(edge.props, "edge")
        _validate_phase2_edge_props(
            edge.props, edge.rel_type, project_scope=graph.project_scope
        )
        used_endpoints.update((edge.src_id, edge.dst_id))
        if edge.rel_type == "RG_DUPLICATE_OF":
            if edge.src_id in duplicate_sources:
                raise RelationshipGraphValidationError(
                    "DUPLICATE_OF chains are not allowed"
                )
            duplicate_sources.add(edge.src_id)
            duplicate_targets.add(edge.dst_id)

    if duplicate_sources & duplicate_targets:
        raise RelationshipGraphValidationError(
            "DUPLICATE_OF must point directly at a representative without chains"
        )
    for node in graph.nodes:
        if node.node_id not in used_endpoints:
            raise RelationshipGraphValidationError(
                "phase 2 node is not referenced by any edge"
            )


# --- scoped comparison read -------------------------------------------------


def _session_axis_targets(
    graph: Phase2RelationshipGraph, session_node_id: str
) -> dict[str, set[str]]:
    edges = graph.edges
    files = {
        edge.dst_id
        for edge in edges
        if edge.src_id == session_node_id and edge.rel_type == "RG_TOUCHED"
    }
    modules: set[str] = set()
    for file_id in files:
        modules.update(
            edge.dst_id
            for edge in edges
            if edge.src_id == file_id and edge.rel_type == "RG_IN_MODULE"
        )
    return {
        "file": files,
        "module": modules,
        "feature": {
            edge.dst_id
            for edge in edges
            if edge.src_id == session_node_id and edge.rel_type == "RG_WORKED_ON"
        },
        "entity": {
            edge.dst_id
            for edge in edges
            if edge.src_id == session_node_id and edge.rel_type == "RG_HAS_ENTITY"
        },
        "project": {
            edge.dst_id
            for edge in edges
            if edge.src_id == session_node_id and edge.rel_type == "RG_IN_PROJECT"
        },
    }


_AXIS_EDGE_TYPES: Mapping[str, str] = {
    "project": "RG_IN_PROJECT",
    "file": "RG_TOUCHED",
    "module": "RG_IN_MODULE",
    "feature": "RG_WORKED_ON",
    "entity": "RG_HAS_ENTITY",
}


def _adjacency(
    edges: Iterable[RgEdge],
) -> dict[tuple[str, str], list[RgEdge]]:
    adjacency: dict[tuple[str, str], list[RgEdge]] = {}
    for edge in edges:
        adjacency.setdefault((edge.src_id, edge.rel_type), []).append(edge)
    for values in adjacency.values():
        values.sort(key=lambda item: item.natural_key())
    return adjacency


def _axis_edge_paths(
    adjacency: Mapping[tuple[str, str], Sequence[RgEdge]],
    session_node_id: str,
    axis: str,
    target_id: str,
) -> list[list[RgEdge]]:
    """Expand one session-to-target axis path into its constituent edges."""

    if axis != "module":
        rel_type = _AXIS_EDGE_TYPES[axis]
        return [
            [edge]
            for edge in adjacency.get((session_node_id, rel_type), ())
            if edge.dst_id == target_id
        ]
    paths: list[list[RgEdge]] = []
    for touched in adjacency.get((session_node_id, "RG_TOUCHED"), ()):
        for module_edge in adjacency.get(
            (touched.dst_id, "RG_IN_MODULE"), ()
        ):
            if module_edge.dst_id == target_id:
                paths.append([touched, module_edge])
    return paths


def _constituent_paths(
    graph: Phase2RelationshipGraph,
    session_node_id: str,
    targets: Iterable[str],
    axis: str,
) -> dict[str, list[str]]:
    adjacency = _adjacency(graph.edges)
    result: dict[str, list[str]] = {}
    for target in sorted(targets):
        paths = _axis_edge_paths(adjacency, session_node_id, axis, target)
        if paths:
            result[target] = sorted(_path_text(path) for path in paths)
    return result


def compare_representative_sessions(
    graph: Phase2RelationshipGraph,
    left_session_node_id: str,
    right_session_node_id: str,
) -> dict[str, Any]:
    """Compute SAME_PROJECT / SHARES_* / DIFFERENT_FEATURE for two representatives.

    These relations are read-time only and never stored. Only explicit
    representative sessions are accepted: comparing a duplicate source would
    silently re-attribute its evidence to a representative.
    """

    validate_phase2_graph(graph)
    left = _require_sha256_value(left_session_node_id, "left_session_node_id")
    right = _require_sha256_value(right_session_node_id, "right_session_node_id")
    if left == right:
        raise RelationshipGraphValidationError(
            "two distinct representative sessions are required"
        )
    duplicate_sources = {
        edge.src_id for edge in graph.edges if edge.rel_type == "RG_DUPLICATE_OF"
    }
    if left in duplicate_sources or right in duplicate_sources:
        raise RelationshipGraphValidationError(
            "only representative sessions can be compared"
        )
    index, _referenced = _input_endpoint_index(graph)
    if index.get(left) != "RgSession" or index.get(right) != "RgSession":
        raise RelationshipGraphValidationError(
            "both comparison anchors must be RgSession endpoints"
        )
    left_axes = _session_axis_targets(graph, left)
    right_axes = _session_axis_targets(graph, right)

    def shared(axis: str) -> dict[str, Any]:
        common = sorted(left_axes[axis] & right_axes[axis])
        return {
            "shared": common,
            "left_paths": _constituent_paths(graph, left, common, axis),
            "right_paths": _constituent_paths(graph, right, common, axis),
        }

    project = shared("project")
    files = shared("file")
    modules = shared("module")
    entities = shared("entity")
    left_features = left_axes["feature"]
    right_features = right_axes["feature"]
    node_map = graph.node_map()

    def feature_groups(feature_ids: set[str]) -> dict[tuple[str, str], set[str]]:
        groups: dict[tuple[str, str], set[str]] = {}
        for feature_id in feature_ids:
            node = node_map.get(feature_id)
            if node is None:
                continue
            taxonomy_ref = str(node.props.get("taxonomy_ref") or "")
            taxonomy_version = str(node.props.get("taxonomy_version") or "")
            if not taxonomy_ref or not taxonomy_version:
                continue
            groups.setdefault((taxonomy_ref, taxonomy_version), set()).add(
                feature_id
            )
        return groups

    left_groups = feature_groups(left_features)
    right_groups = feature_groups(right_features)
    shared_features: set[str] = set()
    left_only_features: set[str] = set()
    right_only_features: set[str] = set()
    different_groups: list[dict[str, Any]] = []
    for key in sorted(set(left_groups) & set(right_groups)):
        left_set = left_groups[key]
        right_set = right_groups[key]
        shared_features |= left_set & right_set
        left_only = left_set - right_set
        right_only = right_set - left_set
        left_only_features |= left_only
        right_only_features |= right_only
        if left_only or right_only:
            different_groups.append(
                {
                    "taxonomy_ref": key[0],
                    "taxonomy_version": key[1],
                    "left_only": sorted(left_only),
                    "right_only": sorted(right_only),
                    "shared": sorted(left_set & right_set),
                }
            )
    return {
        "same_project": bool(project["shared"]),
        "same_project_evidence": project,
        "shares_file": files,
        "shares_module": modules,
        "shares_entity": entities,
        "different_feature": {
            "shared": sorted(shared_features),
            "left_only": sorted(left_only_features),
            "right_only": sorted(right_only_features),
            "groups": different_groups,
            "different": bool(different_groups),
            "left_paths": _constituent_paths(
                graph, left, left_features, "feature"
            ),
            "right_paths": _constituent_paths(
                graph, right, right_features, "feature"
            ),
        },
    }


# --- deterministic edge merge ----------------------------------------------


def _merge_edges(left: RgEdge, right: RgEdge) -> RgEdge:
    if left.natural_key() != right.natural_key():
        raise RelationshipGraphValidationError(
            "cannot merge edges with different natural keys"
        )
    left_props = dict(left.props)
    right_props = dict(right.props)
    merged: dict[str, Any] = dict(left_props)
    for key, value in right_props.items():
        if key in (
            "evidence",
            "evidence_count",
            "truncated",
            "overflow_evidence_ref",
            "time",
        ):
            continue
        if key not in merged:
            merged[key] = value
            continue
        current = merged[key]
        if current == value:
            continue
        if isinstance(current, (list, tuple)) and isinstance(value, (list, tuple)):
            merged[key] = sorted(set(map(str, current)) | set(map(str, value)))
            continue
        raise RelationshipGraphValidationError(
            "conflicting metadata for one edge natural key"
        )
    left_time = left_props.get("time") or {}
    right_time = right_props.get("time") or {}
    observed = sorted(
        {
            str(item)
            for item in (left_time.get("observed_at"), right_time.get("observed_at"))
            if item
        }
    )
    merged["time"] = {
        **dict(left_time),
        "observed_at": observed[0] if observed else None,
        "precision": "exact" if observed else "unknown",
    }
    evidence = sorted(
        set(str(item) for item in left_props.get("evidence") or ())
        | set(str(item) for item in right_props.get("evidence") or ())
    )
    counts = [
        value
        for value in (
            left_props.get("evidence_count"),
            right_props.get("evidence_count"),
        )
        if isinstance(value, int) and not isinstance(value, bool)
    ]
    evidence_count = max([len(evidence), *counts])
    truncated = (
        bool(left_props.get("truncated"))
        or bool(right_props.get("truncated"))
        or evidence_count > len(evidence)
        or evidence_count > MAX_EDGE_EVIDENCE
    )
    merged["evidence"] = evidence[:MAX_EDGE_EVIDENCE]
    merged["evidence_count"] = evidence_count
    merged["truncated"] = truncated
    merged["overflow_evidence_ref"] = (
        hash_payload(["rg-evidence-overflow-v1", evidence]) if truncated else None
    )
    if truncated:
        merged["evidence_complete"] = False
    return RgEdge(
        src_id=left.src_id,
        rel_type=left.rel_type,
        dst_id=left.dst_id,
        project=left.project,
        version_key=left.version_key,
        props=merged,
    )


# --- builder ----------------------------------------------------------------


def _canonical(value: Any) -> Any:
    if is_dataclass(value) and not isinstance(value, type):
        return {item.name: _canonical(getattr(value, item.name)) for item in fields(value)}
    if isinstance(value, Mapping):
        return {
            str(key): _canonical(item)
            for key, item in sorted(value.items(), key=lambda pair: str(pair[0]))
        }
    if isinstance(value, (list, tuple)):
        return [_canonical(item) for item in value]
    if isinstance(value, (str, int, float, bool)) or value is None:
        return value
    return str(value)


def _session_input_fingerprint(session: Phase2SessionInput) -> str:
    phase1 = session.phase1
    canonical_phase1 = {
        "project": phase1.project,
        "version_key": phase1.version_key,
        "provider": phase1.provider,
        "session_node_id": phase1.session_node_id,
        "source_revision": phase1.source_revision,
        "nodes": sorted(
            (_canonical(node) for node in phase1.nodes), key=lambda item: item["node_id"]
        ),
        "edges": sorted(
            (_canonical(edge) for edge in phase1.edges),
            key=lambda item: (
                item["src_id"],
                item["rel_type"],
                item["dst_id"],
            ),
        ),
        "omissions": sorted(
            (_canonical(item) for item in phase1.omissions),
            key=lambda item: str(item),
        ),
        "key_coverage": _canonical(phase1.key_coverage),
    }
    metadata = {
        key: _canonical(getattr(session, key))
        for key in (
            "adopted_revision",
            "started_at",
            "ended_at",
            "agent",
            "files",
            "module_dictionary",
            "features",
            "entities",
            "decision_refs",
            "decision_links",
            "decision_times",
            "duplicate",
        )
    }
    return hash_payload(["rg-phase2-session-input-v1", canonical_phase1, metadata])


def _out_edges(
    graph: SessionRelationshipGraph,
) -> dict[str, dict[str, list[RgEdge]]]:
    by_type: dict[str, dict[str, list[RgEdge]]] = {}
    for edge in graph.edges:
        by_type.setdefault(edge.rel_type, {}).setdefault(edge.src_id, []).append(edge)
    for targets in by_type.values():
        for edges in targets.values():
            edges.sort(key=lambda item: item.natural_key())
    return by_type


def _owned_results(
    session_node_id: str,
    has_turn: Mapping[str, list[RgEdge]],
    issued: Mapping[str, list[RgEdge]],
    returned: Mapping[str, list[RgEdge]],
) -> dict[str, tuple[RgEdge, ...]]:
    owners: dict[str, tuple[RgEdge, ...]] = {}
    for turn_edge in has_turn.get(session_node_id, ()):
        for issued_edge in issued.get(turn_edge.dst_id, ()):
            for returned_edge in returned.get(issued_edge.dst_id, ()):
                owners[returned_edge.dst_id] = (
                    turn_edge,
                    issued_edge,
                    returned_edge,
                )
    return owners


def _receipt_paths(
    session_node_id: str,
    has_turn: Mapping[str, list[RgEdge]],
    issued: Mapping[str, list[RgEdge]],
    returned: Mapping[str, list[RgEdge]],
    applied: Mapping[str, list[RgEdge]],
    modified: Mapping[str, list[RgEdge]],
) -> list[tuple[RgEdge, ...]]:
    paths: list[tuple[RgEdge, ...]] = []
    for turn_edge in has_turn.get(session_node_id, ()):
        for issued_edge in issued.get(turn_edge.dst_id, ()):
            for returned_edge in returned.get(issued_edge.dst_id, ()):
                for applied_edge in applied.get(returned_edge.dst_id, ()):
                    for modified_edge in modified.get(applied_edge.dst_id, ()):
                        paths.append(
                            (
                                turn_edge,
                                issued_edge,
                                returned_edge,
                                applied_edge,
                                modified_edge,
                            )
                        )
    paths.sort(key=lambda path: tuple(edge.natural_key() for edge in path))
    return paths


def _check_paths(
    session_node_id: str,
    owned_results: Mapping[str, tuple[RgEdge, ...]],
    ran_check: Mapping[str, list[RgEdge]],
) -> list[tuple[RgEdge, ...]]:
    paths: list[tuple[RgEdge, ...]] = []
    for result_id, owner_path in owned_results.items():
        for ran_edge in ran_check.get(result_id, ()):
            paths.append((*owner_path, ran_edge))
    paths.sort(key=lambda path: tuple(edge.natural_key() for edge in path))
    return paths


def _path_times(path: Sequence[RgEdge]) -> list[str]:
    values: list[str] = []
    for edge in path:
        time = edge.props.get("time")
        if not isinstance(time, Mapping):
            continue
        for key in ("observed_at", "started_at", "ended_at"):
            value = time.get(key)
            if isinstance(value, str) and value:
                values.append(value)
    return values


def _normalize_entity_identifier(value: str, *, casefold: bool) -> str:
    text = unicodedata.normalize("NFC", str(value))
    text = " ".join(text.split())
    if not text:
        raise RelationshipGraphValidationError("entity identifier is required")
    return text.casefold() if casefold else text


def _entity_scope_ref(binding: EntityBinding) -> str:
    if binding.entity_kind not in PHASE2_SCOPED_ENTITY_KINDS:
        if binding.symbol_scope is not None:
            raise RelationshipGraphValidationError(
                "entity scope is only valid for scoped entity kinds"
            )
        return ""
    scope = binding.symbol_scope
    if not isinstance(scope, tuple) or len(scope) != 4:
        raise RelationshipGraphValidationError(
            "entity kind requires (repo_ref, language, package, owner_type) scope"
        )
    repo_ref, language, package, owner_type = scope
    repo_ref = _require_opaque(repo_ref, "symbol scope repo_ref")
    language = _require_token(language, "symbol scope language")
    package = _require_token(package, "symbol scope package")
    if owner_type == MODULE_LEVEL_SYMBOL_OWNER:
        _public(owner_type, "symbol scope owner_type")
    else:
        owner_type = _require_token(owner_type, "symbol scope owner_type")
    return hash_payload(
        ["rg-entity-scope-v1", repo_ref, language, package, owner_type]
    )


def _entity_node(
    binding: EntityBinding,
    project: str,
    version_key: str,
) -> tuple[RgNode, str]:
    if binding.entity_kind not in PHASE2_ENTITY_KINDS:
        raise RelationshipGraphValidationError("entity kind is not approved")
    if binding.casefold and binding.entity_kind not in PHASE2_CASEFOLD_ENTITY_KINDS:
        raise RelationshipGraphValidationError(
            "case folding is not approved for this entity kind"
        )
    namespace = _require_token(binding.namespace, "entity namespace")
    normalized = _normalize_entity_identifier(
        binding.identifier, casefold=binding.casefold
    )
    scope_ref = _entity_scope_ref(binding)
    identifier_ref = _entity_identifier_ref(
        binding.entity_kind, namespace, normalized, scope_ref
    )
    natural_key = _entity_natural_key(
        binding.entity_kind, namespace, identifier_ref
    )
    props = _dictionary_node_props(
        source_kind="entity_dictionary",
        provider="rg-dictionary",
        source_ref=hash_payload(
            [
                "rg-entity-dict-v1",
                binding.entity_kind,
                namespace,
                identifier_ref,
                scope_ref,
            ]
        ),
        source_revision=RG_PHASE2_NORMALIZER_VERSION,
        extra={
            "entity_kind": binding.entity_kind,
            "normalizer_version": RG_PHASE2_NORMALIZER_VERSION,
            "scope_ref": scope_ref or None,
        },
    )
    return (
        _phase2_node("RgEntity", project, version_key, natural_key, props),
        identifier_ref,
    )


class _Phase2Builder:
    def __init__(
        self,
        *,
        project: str,
        version_key: str,
        project_scope: ProjectScope,
    ) -> None:
        self.project = project
        self.version_key = version_key
        self.project_scope = project_scope
        self.nodes: dict[str, RgNode] = {}
        self.edges: dict[tuple[str, str, str, str, str], RgEdge] = {}
        self.omissions: list[Phase2Omission] = []
        self.referenced: dict[str, set[tuple[str, str, str]]] = {}
        self.phase1_by_session: dict[str, SessionRelationshipGraph] = {}
        self.intervals: dict[str, tuple[str, str]] = {}
        self.decision_owner: dict[str, str] = {}
        self.decision_refs: dict[str, list[str]] = {}
        self.decision_times: dict[str, str] = {}
        self.has_decision_edges: dict[str, RgEdge] = {}
        self.project_node_id = ""
        self.inputs: list[Phase2SessionInput] = []
        self.accepted_inputs: dict[str, Phase2SessionInput] = {}
        self.module_mappings: dict[str, dict[str, Any]] = {}
        self.stable_keys: dict[str, str] = {}
        self._generation_revision_value: str | None = None

    # -- accumulation ------------------------------------------------------

    def omit(self, reason_code: str, subject_ref: str = "") -> None:
        if subject_ref:
            subject_ref = hash_payload(
                ["rg-phase2-omission-v1", reason_code, subject_ref]
            )
        self.omissions.append(
            Phase2Omission(reason_code=reason_code, subject_ref=subject_ref)
        )

    def add_node(self, node: RgNode) -> RgNode:
        existing = self.nodes.get(node.node_id)
        if existing is None:
            self.nodes[node.node_id] = node
            return node
        if (
            existing.label,
            existing.project,
            existing.version_key,
        ) != (node.label, node.project, node.version_key):
            raise GraphNodeIdentityConflictError("pg graph node identity conflict")
        if dict(existing.props) != dict(node.props):
            raise RelationshipGraphValidationError(
                "conflicting metadata for one shared phase 2 node"
            )
        return existing

    def add_edge(self, edge: RgEdge) -> RgEdge:
        key = edge.natural_key()
        existing = self.edges.get(key)
        if existing is None:
            self.edges[key] = edge
            return edge
        merged = _merge_edges(existing, edge)
        self.edges[key] = merged
        return merged

    def reference_endpoint(
        self, session_node_id: str, node_id: str, label: str
    ) -> None:
        phase1 = self.phase1_by_session.get(session_node_id)
        if phase1 is None:
            raise RelationshipGraphValidationError(
                "endpoint owner session is unknown"
            )
        node = phase1.node_map().get(node_id)
        if node is None or node.label != label:
            raise RelationshipGraphValidationError(
                "phase 1 endpoint is not present in its owner graph"
            )
        self.referenced.setdefault(session_node_id, set()).add(
            (node_id, label, node.natural_key)
        )

    def _node_by_natural_key(self, label: str, natural_key: str) -> str:
        node_id = compute_node_id(label, self.project, self.version_key, natural_key)
        return node_id

    # -- input validation --------------------------------------------------

    def accept_input(self, session: Phase2SessionInput) -> None:
        if not isinstance(session, Phase2SessionInput):
            raise RelationshipGraphValidationError(
                "sessions must contain Phase2SessionInput values"
            )
        phase1 = session.phase1
        if not isinstance(phase1, SessionRelationshipGraph):
            raise RelationshipGraphValidationError(
                "phase1 must be a SessionRelationshipGraph"
            )
        validate_phase1_graph(phase1)
        if phase1.project != self.project:
            raise RelationshipGraphValidationError(
                "mixed projects are not allowed in one phase 2 generation"
            )
        if phase1.version_key != self.version_key:
            raise RelationshipGraphValidationError(
                "mixed version keys are not allowed in one phase 2 generation"
            )
        session_node = phase1.node_map().get(phase1.session_node_id)
        if session_node is None or session_node.label != "RgSession":
            raise RelationshipGraphValidationError("phase 1 session endpoint is invalid")
        self.stable_keys[phase1.session_node_id] = session_node.natural_key
        revision = _non_empty(session.adopted_revision, "adopted_revision")
        _public(revision, "adopted_revision")
        if phase1.source_revision and phase1.source_revision != revision:
            raise RelationshipGraphValidationError(
                "adopted revision conflicts with the phase 1 source revision"
            )
        existing = self.accepted_inputs.get(phase1.session_node_id)
        if existing is not None:
            if _session_input_fingerprint(existing) != _session_input_fingerprint(session):
                raise RelationshipGraphValidationError(
                    "conflicting revision or metadata for one session in one generation"
                )
            return
        self.accepted_inputs[phase1.session_node_id] = session
        self.phase1_by_session[phase1.session_node_id] = phase1
        self.reference_endpoint(
            phase1.session_node_id, phase1.session_node_id, "RgSession"
        )
        phase1_time = session_node.props.get("time")
        phase1_start: str | None = None
        phase1_end: str | None = None
        if isinstance(phase1_time, Mapping):
            phase1_start = _optional_utc(
                phase1_time.get("started_at"), "phase 1 started_at"
            )
            phase1_end = _optional_utc(
                phase1_time.get("ended_at"), "phase 1 ended_at"
            )
        explicit = (
            session.started_at is not None or session.ended_at is not None
        )
        if explicit:
            explicit_start = _optional_utc(session.started_at, "started_at")
            explicit_end = _optional_utc(session.ended_at, "ended_at")
            for explicit_value, phase1_value in (
                (explicit_start, phase1_start),
                (explicit_end, phase1_end),
            ):
                if (
                    explicit_value is not None
                    and phase1_value is not None
                    and explicit_value != phase1_value
                ):
                    raise RelationshipGraphValidationError(
                        "session interval metadata conflicts with the phase 1 session time"
                    )
            interval = _utc_interval(session.started_at, session.ended_at)
            if interval is not None:
                self.intervals[phase1.session_node_id] = interval
            elif session.started_at or session.ended_at:
                if (
                    explicit_start is not None
                    and explicit_end is not None
                    and _parse_utc(explicit_end) < _parse_utc(explicit_start)
                ):
                    self.omit(
                        "inverted_session_time", phase1.session_node_id
                    )
                else:
                    self.omit("unknown_session_time", phase1.session_node_id)
        elif phase1_start is not None and phase1_end is not None:
            interval = _utc_interval(phase1_start, phase1_end)
            if interval is not None:
                self.intervals[phase1.session_node_id] = interval

    # -- projection --------------------------------------------------------

    def add_project(self) -> None:
        natural_key = _project_natural_key(self.project)
        props = _dictionary_node_props(
            source_kind="project_dictionary",
            provider="rg-dictionary",
            source_ref=self.project_scope.attribution_ref,
            source_revision=self.project_scope.attribution_version,
            extra={
                "project_provenance": self.project_scope.attribution_kind,
                "project_scope_kind": self.project_scope.attribution_kind,
            },
        )
        node = self.add_node(
            _phase2_node(
                "RgProject", self.project, self.version_key, natural_key, props
            )
        )
        self.project_node_id = node.node_id

    def _generation_revision(self) -> str:
        if self._generation_revision_value is None:
            self._generation_revision_value = (
                self._compute_generation_revision()
            )
        return self._generation_revision_value

    def _compute_generation_revision(self) -> str:
        revisions = sorted(
            {
                _non_empty(session.adopted_revision, "adopted_revision")
                for session in self.inputs
            }
        )
        return hash_payload(["rg-phase2-generation-revision-v1", revisions])

    def add_session_identity(self, session: Phase2SessionInput) -> None:
        phase1 = session.phase1
        session_id = phase1.session_node_id
        observed_at = self.intervals.get(session_id, (None, None))[0]
        self.add_edge(
            _phase2_edge(
                session_id,
                "RG_IN_PROJECT",
                self.project_node_id,
                project=self.project,
                version_key=self.version_key,
                rule_id="rg.in_project.v1",
                evidence=[
                    _evidence_ref(
                        "rg.in_project.v1",
                        session_id,
                        self.project_node_id,
                        self.project_scope.attribution_ref,
                    )
                ],
                observed_at=observed_at,
                source_revision=session.adopted_revision,
                extra={"scope_kind": self.project_scope.attribution_kind},
            )
        )
        if session.agent is None:
            return
        agent = session.agent
        domain = _require_token(agent.trust_domain, "agent trust_domain")
        agent_ref = _require_opaque(agent.agent_ref, "agent_ref")
        if agent.role not in APPROVED_AGENT_ROLES:
            raise RelationshipGraphValidationError("agent role is not approved")
        if agent_ref.casefold() == phase1.provider.casefold():
            raise RelationshipGraphValidationError(
                "a provider name is not an agent identity"
            )
        if domain.casefold() == agent_ref.casefold():
            raise RelationshipGraphValidationError(
                "agent trust domain must be distinct from the agent reference"
            )
        identity_version = _require_token(
            agent.identity_version, "agent identity_version"
        )
        natural_key = _agent_natural_key(domain, agent_ref)
        props = _dictionary_node_props(
            source_kind="agent_registry",
            provider=domain,
            source_ref=agent_ref,
            source_revision=identity_version,
            extra={
                "provider": domain,
                "identity_source": "explicit_session_metadata",
            },
        )
        agent_node = self.add_node(
            _phase2_node(
                "RgAgent", self.project, self.version_key, natural_key, props
            )
        )
        self.add_edge(
            _phase2_edge(
                session_id,
                "RG_BY_AGENT",
                agent_node.node_id,
                project=self.project,
                version_key=self.version_key,
                rule_id="rg.by_agent.v1",
                evidence=[
                    _evidence_ref(
                        "rg.by_agent.v1",
                        session_id,
                        agent_node.node_id,
                        agent_ref,
                    )
                ],
                observed_at=observed_at,
                source_revision=session.adopted_revision,
                extra={"role": agent.role},
            )
        )

    def _file_node_for(
        self, binding: FileBinding, opaque_path: str
    ) -> RgNode:
        repo_ref = _require_safe_ref(binding.repo_ref, "repo_ref")
        tree_ref = _require_safe_ref(
            binding.logical_tree_ref, "logical_tree_ref"
        )
        natural_key = _file_natural_key(repo_ref, tree_ref, opaque_path)
        props = _dictionary_node_props(
            source_kind="file_binding",
            provider="rg-dictionary",
            source_ref=hash_payload(
                ["rg-file-dict-v1", repo_ref, tree_ref, opaque_path]
            ),
            source_revision=RG_PHASE2_DICT_VERSION,
            extra={
                "path_policy": "repo_relative_posix",
                "kind": "file",
            },
        )
        return self.add_node(
            _phase2_node(
                "RgFile", self.project, self.version_key, natural_key, props
            )
        )

    def _module_node_for(
        self,
        repo_ref: str,
        module_key: str,
        mapping_version: str,
    ) -> RgNode:
        natural_key = _module_natural_key(repo_ref, module_key)
        props = _dictionary_node_props(
            source_kind="module_dictionary",
            provider="rg-dictionary",
            source_ref=hash_payload(
                ["rg-module-dict-v1", repo_ref, module_key, mapping_version]
            ),
            source_revision=mapping_version,
            extra={"mapping_version": mapping_version},
        )
        return self.add_node(
            _phase2_node(
                "RgModule", self.project, self.version_key, natural_key, props
            )
        )

    def _feature_node_for(
        self, taxonomy_ref: str, taxonomy_version: str, feature_key: str
    ) -> RgNode:
        natural_key = _feature_natural_key(taxonomy_ref, feature_key)
        props = _dictionary_node_props(
            source_kind="feature_taxonomy",
            provider="rg-dictionary",
            source_ref=hash_payload(
                ["rg-feature-dict-v1", taxonomy_ref, feature_key, taxonomy_version]
            ),
            source_revision=taxonomy_version,
            extra={
                "taxonomy_version": taxonomy_version,
                "taxonomy_ref": taxonomy_ref,
            },
        )
        return self.add_node(
            _phase2_node(
                "RgFeature", self.project, self.version_key, natural_key, props
            )
        )

    def _match_module(
        self,
        dictionary: ModuleDictionary | None,
        repo_ref: str,
        case_sensitive: bool,
        normalized_path: str,
    ) -> tuple[str, tuple[str, ...], tuple[str, ...]] | None:
        if dictionary is None:
            return None
        if dictionary.repo_ref != repo_ref:
            return None
        if dictionary.case_sensitive != case_sensitive:
            raise RelationshipGraphValidationError(
                "module dictionary case policy conflicts with the file binding"
            )
        _require_token(dictionary.mapping_version, "mapping_version")
        path_parts = tuple(normalized_path.split("/"))
        matches: list[tuple[int, ModuleSegment, str]] = []
        for segment in dictionary.segments:
            normalized = normalize_repo_relative_path(
                segment.path_prefix,
                repo_roots=(),
                case_sensitive=dictionary.case_sensitive,
            )
            if normalized is None:
                raise RelationshipGraphValidationError(
                    "module segment prefix must be repo-relative"
                )
            prefix = normalized[0]
            prefix_parts = tuple(part for part in prefix.split("/") if part)
            if not prefix_parts:
                continue
            if path_parts[: len(prefix_parts)] == prefix_parts:
                _require_token(segment.module_key, "module_key")
                matches.append((len(prefix_parts), segment, prefix))
        if not matches:
            return None
        best_length = max(length for length, _segment, _prefix in matches)
        best = [
            (segment, prefix)
            for length, segment, prefix in matches
            if length == best_length
        ]
        if len({segment.module_key for segment, _prefix in best}) != 1:
            self.omit("ambiguous_module_boundary")
            return None
        refs: set[str] = set()
        for segment, _prefix in best:
            ref = segment.evidence_ref or dictionary.manifest_ref
            if not ref:
                raise RelationshipGraphValidationError(
                    "module dictionary evidence reference is required"
                )
            refs.add(
                _require_opaque(ref, "module dictionary evidence_ref")
            )
        return (
            best[0][0].module_key,
            tuple(sorted({prefix for _segment, prefix in best})),
            tuple(sorted(refs)),
        )

    def add_files(self, session: Phase2SessionInput) -> None:
        phase1 = session.phase1
        phase1_nodes = phase1.node_map()
        by_type = _out_edges(phase1)
        has_turn = by_type.get("RG_HAS_TURN", {})
        issued = by_type.get("RG_ISSUED", {})
        returned = by_type.get("RG_RETURNED", {})
        applied = by_type.get("RG_APPLIED", {})
        modified = by_type.get("RG_MODIFIED", {})

        receipt_paths = _receipt_paths(
            phase1.session_node_id,
            has_turn,
            issued,
            returned,
            applied,
            modified,
        )
        paths_by_file: dict[str, list[tuple[RgEdge, ...]]] = {}
        for path in receipt_paths:
            paths_by_file.setdefault(path[-1].dst_id, []).append(path)

        bound_ids = {binding.phase1_node_id for binding in session.files}
        for file_id in sorted(set(paths_by_file) - bound_ids):
            self.omit("unbound_phase1_file", file_id)

        seen_bindings: set[str] = set()
        groups: dict[str, dict[str, Any]] = {}
        for binding in session.files:
            if binding.phase1_node_id in seen_bindings:
                raise RelationshipGraphValidationError(
                    "duplicate file binding for one Phase 1 endpoint"
                )
            seen_bindings.add(binding.phase1_node_id)
            phase1_node = phase1_nodes.get(binding.phase1_node_id)
            if phase1_node is None or phase1_node.label != "RgFile":
                raise RelationshipGraphValidationError(
                    "file binding must reference a Phase 1 RgFile endpoint"
                )
            if binding.boundary_verified is not True:
                raise RelationshipGraphValidationError(
                    "file binding requires verified symlink/boundary safety"
                )
            phase1_normalized = normalize_repo_relative_path(
                binding.relative_path,
                repo_roots=(),
                case_sensitive=True,
            )
            if phase1_normalized is None:
                raise RelationshipGraphValidationError(
                    "file binding path must be a safe repo-relative path"
                )
            _phase1_relative, phase1_opaque = phase1_normalized
            if phase1_node.props.get("path_ref") != phase1_opaque:
                raise RelationshipGraphValidationError(
                    "file binding does not match the Phase 1 path_ref"
                )
            normalized = normalize_repo_relative_path(
                binding.relative_path,
                repo_roots=(),
                case_sensitive=binding.case_sensitive,
            )
            if normalized is None:
                raise RelationshipGraphValidationError(
                    "file binding path must be a safe repo-relative path"
                )
            relative_path, opaque_path = normalized
            repo_ref = _require_safe_ref(binding.repo_ref, "repo_ref")
            if binding.revision_ref:
                _public(binding.revision_ref, "revision_ref")
            if binding.evidence_ref:
                _require_opaque(binding.evidence_ref, "evidence_ref")
            module = self._match_module(
                session.module_dictionary,
                repo_ref,
                binding.case_sensitive,
                relative_path,
            )
            paths = paths_by_file.get(binding.phase1_node_id, [])
            if module is None and not paths:
                continue
            file_node = self._file_node_for(binding, opaque_path)
            self.reference_endpoint(
                phase1.session_node_id, binding.phase1_node_id, "RgFile"
            )
            if module is not None:
                module_key, module_prefixes, dictionary_refs = module
                mapping_version = _require_token(
                    session.module_dictionary.mapping_version, "mapping_version"
                )
                module_node = self._module_node_for(
                    repo_ref, module_key, mapping_version
                )
                entry = self.module_mappings.get(file_node.node_id)
                if entry is None:
                    entry = {
                        "module_id": module_node.node_id,
                        "mapping_version": mapping_version,
                        "refs": set(),
                        "prefixes": set(),
                        "keys": set(),
                    }
                    self.module_mappings[file_node.node_id] = entry
                if (
                    entry["module_id"] != module_node.node_id
                    or entry["mapping_version"] != mapping_version
                ):
                    raise RelationshipGraphValidationError(
                        "conflicting module mapping for one canonical file"
                    )
                entry["refs"].update(dictionary_refs)
                entry["prefixes"].update(module_prefixes)
                entry["keys"].add(module_key)
            if not paths:
                continue
            group = groups.setdefault(
                file_node.node_id, {"bindings": [], "paths": {}}
            )
            group["bindings"].append(binding)
            for path in paths:
                group["paths"][_path_text(path)] = path

        for file_id in sorted(groups):
            group = groups[file_id]
            paths = [group["paths"][text] for text in sorted(group["paths"])]
            times_per_path = [_path_times(path) for path in paths]
            exact_time = all(values for values in times_per_path)
            all_times = sorted(
                value for values in times_per_path for value in values
            )
            first_at = all_times[0] if exact_time and all_times else None
            last_at = all_times[-1] if exact_time and all_times else None
            path_texts = sorted(group["paths"])
            evidence = [
                _path_evidence_ref("rg.touched.v1", path) for path in paths
            ]
            for binding in sorted(
                group["bindings"], key=lambda item: item.phase1_node_id
            ):
                evidence.append(
                    _evidence_ref(
                        "rg.touched.file.v1",
                        binding.phase1_node_id,
                        binding.revision_ref,
                        binding.evidence_ref,
                    )
                )
            self.add_edge(
                _phase2_edge(
                    phase1.session_node_id,
                    "RG_TOUCHED",
                    file_id,
                    project=self.project,
                    version_key=self.version_key,
                    rule_id="rg.touched.v1",
                    evidence=evidence,
                    observed_at=last_at,
                    source_revision=session.adopted_revision,
                    extra={
                        "count": len(paths),
                        "first_at": first_at,
                        "last_at": last_at,
                        "constituent_paths": path_texts[:MAX_EDGE_EVIDENCE],
                        "constituent_truncated": len(path_texts)
                        > MAX_EDGE_EVIDENCE,
                        "evidence_complete": len(path_texts)
                        <= MAX_EDGE_EVIDENCE,
                    },
                )
            )

    def flush_module_edges(self) -> None:
        for file_id in sorted(self.module_mappings):
            entry = self.module_mappings[file_id]
            evidence = [
                _evidence_ref(
                    "rg.in_module.v1",
                    file_id,
                    entry["module_id"],
                    dictionary_ref,
                    *sorted(entry["prefixes"]),
                    *sorted(entry["keys"]),
                )
                for dictionary_ref in sorted(entry["refs"])
            ]
            self.add_edge(
                _phase2_edge(
                    file_id,
                    "RG_IN_MODULE",
                    entry["module_id"],
                    project=self.project,
                    version_key=self.version_key,
                    rule_id="rg.in_module.v1",
                    evidence=evidence,
                    observed_at=None,
                    source_revision=entry["mapping_version"],
                    extra={"mapping_version": entry["mapping_version"]},
                )
            )

    def _mention_owner_path(
        self,
        source_id: str,
        turn_owners: Mapping[str, RgEdge],
        chunk_owners: Mapping[str, RgEdge],
        owned_results: Mapping[str, tuple[RgEdge, ...]],
    ) -> tuple[RgEdge, ...] | None:
        if source_id in turn_owners:
            return (turn_owners[source_id],)
        if source_id in chunk_owners:
            return (chunk_owners[source_id],)
        owner_path = owned_results.get(source_id)
        if owner_path is not None:
            return owner_path
        return None

    def add_entities(self, session: Phase2SessionInput) -> None:
        phase1 = session.phase1
        phase1_nodes = phase1.node_map()
        by_type = _out_edges(phase1)
        has_turn = by_type.get("RG_HAS_TURN", {})
        has_chunk = by_type.get("RG_HAS_CHUNK", {})
        issued = by_type.get("RG_ISSUED", {})
        returned = by_type.get("RG_RETURNED", {})
        turn_owners = {
            edge.dst_id: edge
            for edge in has_turn.get(phase1.session_node_id, ())
        }
        chunk_owners = {
            edge.dst_id: edge
            for edge in has_chunk.get(phase1.session_node_id, ())
        }
        owned_results = _owned_results(
            phase1.session_node_id, has_turn, issued, returned
        )

        groups: dict[str, dict[str, Any]] = {}
        seen_bindings: set[str] = set()
        for binding in session.entities:
            if binding.phase1_node_id in seen_bindings:
                raise RelationshipGraphValidationError(
                    "duplicate entity binding for one Phase 1 endpoint"
                )
            seen_bindings.add(binding.phase1_node_id)
            phase1_node = phase1_nodes.get(binding.phase1_node_id)
            if phase1_node is None or phase1_node.label != "RgEntity":
                raise RelationshipGraphValidationError(
                    "entity binding must reference a Phase 1 RgEntity endpoint"
                )
            _require_opaque(binding.source_evidence, "source_evidence")
            entity_node, _identifier_ref = _entity_node(
                binding, self.project, self.version_key
            )
            owned: dict[tuple[Any, ...], tuple[RgEdge, tuple[RgEdge, ...]]] = {}
            for edge in phase1.edges:
                if (
                    edge.rel_type != "RG_MENTIONS"
                    or edge.dst_id != binding.phase1_node_id
                ):
                    continue
                owner_path = self._mention_owner_path(
                    edge.src_id, turn_owners, chunk_owners, owned_results
                )
                if owner_path is None:
                    continue
                if edge.props.get("match_kind") not in APPROVED_MENTION_MATCH_KINDS:
                    continue
                record_kind = edge.props.get("entity_kind")
                if record_kind == "entity":
                    # The Phase 1 parser only preserves a generic annotation;
                    # an approved, evidence-backed typed binding may refine it.
                    pass
                elif record_kind != binding.entity_kind:
                    raise RelationshipGraphValidationError(
                        "entity binding kind does not match the MENTIONS record"
                    )
                owned[edge.natural_key()] = (edge, owner_path)
            if not owned:
                self.omit("unowned_entity_mention", binding.phase1_node_id)
                continue
            entry = groups.setdefault(
                entity_node.node_id,
                {"node": entity_node, "bindings": {}, "owned": {}},
            )
            entry["bindings"][binding.phase1_node_id] = binding
            entry["owned"].update(owned)

        for node_id in sorted(groups):
            entry = groups[node_id]
            entity_node = entry["node"]
            self.add_node(entity_node)
            bindings = [
                entry["bindings"][key] for key in sorted(entry["bindings"])
            ]
            for binding in bindings:
                self.reference_endpoint(
                    phase1.session_node_id, binding.phase1_node_id, "RgEntity"
                )
            owned = [entry["owned"][key] for key in sorted(entry["owned"])]
            owned.sort(key=lambda item: item[0].natural_key())
            mention_times = [_path_times((edge, *path)) for edge, path in owned]
            exact_time = all(values for values in mention_times)
            all_times = sorted(
                value for values in mention_times for value in values
            )
            first_at = all_times[0] if exact_time and all_times else None
            last_at = all_times[-1] if exact_time and all_times else None
            path_texts = sorted(
                _path_text((edge, *path)) for edge, path in owned
            )
            evidence = [
                _path_evidence_ref("rg.has_entity.v1", (edge, *path))
                for edge, path in owned
            ]
            evidence.extend(
                _evidence_ref(
                    "rg.has_entity.binding.v1",
                    binding.phase1_node_id,
                    binding.source_evidence,
                )
                for binding in bindings
            )
            self.add_edge(
                _phase2_edge(
                    phase1.session_node_id,
                    "RG_HAS_ENTITY",
                    entity_node.node_id,
                    project=self.project,
                    version_key=self.version_key,
                    rule_id="rg.has_entity.v1",
                    evidence=evidence,
                    observed_at=last_at,
                    source_revision=session.adopted_revision,
                    extra={
                        "count": len(owned),
                        "first_at": first_at,
                        "last_at": last_at,
                        "constituent_paths": path_texts[:MAX_EDGE_EVIDENCE],
                        "constituent_truncated": len(path_texts) > MAX_EDGE_EVIDENCE,
                        "evidence_complete": len(path_texts) <= MAX_EDGE_EVIDENCE,
                    },
                )
            )

    def add_features(self, session: Phase2SessionInput) -> None:
        phase1 = session.phase1
        by_type = _out_edges(phase1)
        has_turn = by_type.get("RG_HAS_TURN", {})
        issued = by_type.get("RG_ISSUED", {})
        returned = by_type.get("RG_RETURNED", {})
        applied = by_type.get("RG_APPLIED", {})
        modified = by_type.get("RG_MODIFIED", {})
        ran_check = by_type.get("RG_RAN_CHECK", {})
        receipt_paths = _receipt_paths(
            phase1.session_node_id,
            has_turn,
            issued,
            returned,
            applied,
            modified,
        )
        owned_results = _owned_results(
            phase1.session_node_id, has_turn, issued, returned
        )
        check_paths = _check_paths(
            phase1.session_node_id, owned_results, ran_check
        )

        groups: dict[str, dict[str, Any]] = {}
        for binding in session.features:
            activity = _non_empty(binding.activity, "activity")
            if activity not in FEATURE_ACTIVITIES:
                raise RelationshipGraphValidationError("feature activity is invalid")
            taxonomy_ref = _require_token(binding.taxonomy_ref, "taxonomy_ref")
            taxonomy_version = _require_token(
                binding.taxonomy_version, "taxonomy_version"
            )
            feature_key = _require_token(binding.feature_key, "feature_key")
            task_ref = _require_opaque(binding.task_ref, "task_ref")
            mapping_ref = _require_opaque(
                binding.mapping_evidence_ref, "mapping_evidence_ref"
            )
            endpoints = set(binding.activity_endpoint_ids)
            if not endpoints:
                raise RelationshipGraphValidationError(
                    "feature binding requires activity endpoint ids"
                )
            for endpoint in endpoints:
                _require_sha256_value(endpoint, "activity_endpoint_id")
            all_paths = receipt_paths if activity == "change" else check_paths
            endpoint_index = 3 if activity == "change" else -1
            paths = [
                path
                for path in all_paths
                if path[endpoint_index].dst_id in endpoints
            ]
            if not paths:
                self.omit("no_activity_ground", phase1.session_node_id)
                continue
            feature_node = self._feature_node_for(
                taxonomy_ref, taxonomy_version, feature_key
            )
            entry = groups.setdefault(
                feature_node.node_id,
                {
                    "node": feature_node,
                    "taxonomy_version": taxonomy_version,
                    "activities": set(),
                    "tasks": set(),
                    "mapping_refs": set(),
                    "paths": set(),
                },
            )
            if entry["taxonomy_version"] != taxonomy_version:
                raise RelationshipGraphValidationError(
                    "conflicting taxonomy versions for one feature"
                )
            entry["activities"].add(activity)
            entry["tasks"].add(task_ref)
            entry["mapping_refs"].add(mapping_ref)
            entry["paths"].update(_path_text(path) for path in paths)

        for node_id in sorted(groups):
            entry = groups[node_id]
            feature_node = entry["node"]
            self.add_node(feature_node)
            path_texts = sorted(entry["paths"])
            evidence = [
                _evidence_ref("rg.worked_on.task.v1", task_ref, node_id)
                for task_ref in sorted(entry["tasks"])
            ]
            evidence.extend(
                _evidence_ref("rg.worked_on.mapping.v1", mapping_ref, node_id)
                for mapping_ref in sorted(entry["mapping_refs"])
            )
            evidence.extend(
                hash_payload(["rg-phase2-evidence-v1", "rg.worked_on.v1", text])
                for text in path_texts
            )
            self.add_edge(
                _phase2_edge(
                    phase1.session_node_id,
                    "RG_WORKED_ON",
                    feature_node.node_id,
                    project=self.project,
                    version_key=self.version_key,
                    rule_id="rg.worked_on.v1",
                    evidence=evidence,
                    observed_at=None,
                    source_revision=session.adopted_revision,
                    extra={
                        "activity": "+".join(sorted(entry["activities"])),
                        "taxonomy_version": entry["taxonomy_version"],
                        "constituent_paths": path_texts[:MAX_EDGE_EVIDENCE],
                        "constituent_truncated": len(path_texts) > MAX_EDGE_EVIDENCE,
                        "evidence_complete": len(path_texts) <= MAX_EDGE_EVIDENCE,
                    },
                )
            )

    def register_decisions(self, session: Phase2SessionInput) -> None:
        phase1 = session.phase1
        phase1_nodes = phase1.node_map()
        has_decision = [
            edge
            for edge in phase1.edges
            if edge.rel_type == "RG_HAS_DECISION"
            and edge.src_id == phase1.session_node_id
        ]
        owned: dict[str, RgEdge] = {}
        for edge in has_decision:
            existing = owned.get(edge.dst_id)
            if existing is not None and existing.natural_key() != edge.natural_key():
                raise RelationshipGraphValidationError(
                    "duplicate HAS_DECISION for one decision"
                )
            owned[edge.dst_id] = edge
            owner = self.decision_owner.get(edge.dst_id)
            if owner is not None and owner != phase1.session_node_id:
                raise RelationshipGraphValidationError(
                    "one decision cannot belong to two sessions"
                )
            self.decision_owner[edge.dst_id] = phase1.session_node_id
            self.has_decision_edges[edge.dst_id] = edge
            self._record_decision_time(
                edge.dst_id, phase1_nodes.get(edge.dst_id), None
            )
        for decision_id, ref in session.decision_refs.items():
            if decision_id not in owned:
                raise RelationshipGraphValidationError(
                    "decision ref must belong to this session's HAS_DECISION endpoint"
                )
            opaque_ref = _require_opaque(ref, "decision_ref")
            self.decision_refs.setdefault(opaque_ref, []).append(decision_id)
        for decision_id, explicit in session.decision_times.items():
            if decision_id not in owned:
                raise RelationshipGraphValidationError(
                    "decision time must belong to this session's HAS_DECISION endpoint"
                )
            self._record_decision_time(
                decision_id, phase1_nodes.get(decision_id), explicit
            )

    def _record_decision_time(
        self,
        decision_id: str,
        node: RgNode | None,
        explicit: str | None,
    ) -> None:
        from_node: str | None = None
        if node is not None:
            time = node.props.get("time")
            if isinstance(time, Mapping):
                for key in ("observed_at", "valid_from", "started_at"):
                    value = time.get(key)
                    if isinstance(value, str) and value:
                        from_node = value
                        break
        from_meta = (
            _required_utc(explicit, "decision recorded_at")
            if explicit
            else None
        )
        existing = self.decision_times.get(decision_id)
        candidates = [item for item in (existing, from_node, from_meta) if item]
        if len(set(candidates)) > 1:
            raise RelationshipGraphValidationError(
                "conflicting decision timestamps"
            )
        if candidates:
            self.decision_times[decision_id] = candidates[0]

    def _decision_status(self, decision_id: str) -> str:
        edge = self.has_decision_edges.get(decision_id)
        if edge is None:
            return ""
        status = edge.props.get("status")
        return str(status) if isinstance(status, str) else ""

    def add_decision_links(self, sessions: Sequence[Phase2SessionInput]) -> None:
        carries: dict[tuple[str, str], dict[str, Any]] = {}
        supersedes: dict[tuple[str, str], dict[str, Any]] = {}
        for session in sessions:
            session_id = session.phase1.session_node_id
            for link in session.decision_links:
                source = _require_opaque(
                    link.source_decision_node_id, "source_decision_node_id"
                )
                if self.decision_owner.get(source) != session_id:
                    raise RelationshipGraphValidationError(
                        "decision link source must be owned by this session"
                    )
                if link.link_kind not in DECISION_LINK_KINDS:
                    raise RelationshipGraphValidationError(
                        "decision link kind is not supported"
                    )
                link_ref = _require_opaque(link.link_ref, "link_ref")
                target_ref = _require_opaque(
                    link.target_decision_ref, "target_decision_ref"
                )
                candidates = self.decision_refs.get(target_ref, [])
                if len(candidates) != 1:
                    self.omit(
                        "ambiguous_decision_target"
                        if candidates
                        else "unknown_decision_target",
                        target_ref,
                    )
                    continue
                target = candidates[0]
                if target == source:
                    self.omit("self_decision_link", source)
                    continue
                source_time = self.decision_times.get(source)
                target_time = self.decision_times.get(target)
                if (
                    source_time is None
                    or target_time is None
                    or not (_parse_utc(target_time) < _parse_utc(source_time))
                ):
                    self.omit("decision_order_unproven", source)
                    continue
                recorded_at = (
                    _required_utc(link.recorded_at, "recorded_at")
                    if link.recorded_at
                    else source_time
                )
                if _parse_utc(recorded_at) < _parse_utc(source_time):
                    self.omit("decision_order_unproven", source)
                    continue
                source_has = self.has_decision_edges.get(source)
                target_has = self.has_decision_edges.get(target)
                if source_has is None or target_has is None:
                    self.omit("decision_order_unproven", source)
                    continue
                evidence = [
                    link_ref,
                    _evidence_ref(
                        "rg.decision_link.v1",
                        link.link_kind,
                        link_ref,
                        source,
                        target,
                    ),
                    _edge_evidence_ref(source_has),
                    _edge_evidence_ref(target_has),
                ]
                if link.link_kind == "carries_forward":
                    reference_kind = _require_token(
                        link.reference_kind, "reference_kind"
                    )
                    bucket = carries
                    extra = {"reference_kind": reference_kind}
                    rule_id = "rg.carries_forward.v1"
                else:
                    if link.approved is not True:
                        raise RelationshipGraphValidationError(
                            "SUPERSEDES requires an approved decision link"
                        )
                    if self._decision_status(source) != "approved":
                        self.omit("decision_order_unproven", source)
                        continue
                    effective_at = _required_utc(
                        link.effective_at, "effective_at"
                    )
                    if (
                        _parse_utc(effective_at) < _parse_utc(source_time)
                        or _parse_utc(effective_at) < _parse_utc(recorded_at)
                    ):
                        self.omit("decision_order_unproven", source)
                        continue
                    scope = _require_token(
                        link.supersede_scope, "supersede_scope"
                    )
                    status = self._decision_status(target)
                    if status in TERMINAL_DECISION_STATUSES:
                        raise RelationshipGraphValidationError(
                            "SUPERSEDES target decision is terminal"
                        )
                    bucket = supersedes
                    extra = {"effective_at": effective_at, "scope": scope}
                    rule_id = "rg.supersedes.v1"
                key = (source, target)
                entry = bucket.get(key)
                if entry is None:
                    bucket[key] = {
                        "src": source,
                        "dst": target,
                        "evidence": set(evidence),
                        "extras": [extra],
                        "observed_at": recorded_at,
                        "rule_id": rule_id,
                    }
                else:
                    entry["evidence"].update(evidence)
                    entry["extras"].append(extra)
                    if recorded_at < entry["observed_at"]:
                        entry["observed_at"] = recorded_at
        for bucket in (carries, supersedes):
            for key in sorted(bucket):
                entry = bucket[key]
                extras = entry["extras"]
                merged_extra: dict[str, Any] = {}
                reference_kinds = {
                    str(extra["reference_kind"])
                    for extra in extras
                    if "reference_kind" in extra
                }
                for extra in extras:
                    for name, value in extra.items():
                        if (
                            entry["rule_id"] == "rg.carries_forward.v1"
                            and name == "reference_kind"
                        ):
                            continue
                        if name not in merged_extra:
                            merged_extra[name] = value
                        elif merged_extra[name] != value:
                            current = merged_extra[name]
                            if isinstance(current, list):
                                merged_extra[name] = sorted(
                                    set(current) | {value}
                                )
                            else:
                                raise RelationshipGraphValidationError(
                                    "conflicting decision link metadata"
                                )
                if entry["rule_id"] == "rg.carries_forward.v1":
                    merged_extra["reference_kind"] = "+".join(
                        sorted(reference_kinds)
                    )
                merged_extra.setdefault(
                    "evidence_complete",
                    len(entry["evidence"]) <= MAX_EDGE_EVIDENCE,
                )
                for endpoint_id in (entry["src"], entry["dst"]):
                    owner = self.decision_owner.get(endpoint_id)
                    if owner is None:
                        raise RelationshipGraphValidationError(
                            "decision endpoint has no owning session"
                        )
                    self.reference_endpoint(owner, endpoint_id, "RgDecision")
                self.add_edge(
                    _phase2_edge(
                        entry["src"],
                        "RG_CARRIES_FORWARD"
                        if entry["rule_id"] == "rg.carries_forward.v1"
                        else "RG_SUPERSEDES",
                        entry["dst"],
                        project=self.project,
                        version_key=self.version_key,
                        rule_id=entry["rule_id"],
                        evidence=sorted(entry["evidence"]),
                        observed_at=entry["observed_at"],
                        source_revision=self._generation_revision(),
                        extra=merged_extra,
                    )
                )

    def add_duplicates(
        self, sessions: Sequence[Phase2SessionInput]
    ) -> set[str]:
        groups: dict[tuple[str, str, str], list[Phase2SessionInput]] = {}
        for session in sessions:
            proof = session.duplicate
            if proof is None:
                continue
            capture = _require_opaque(proof.capture_ref, "capture_ref")
            alias = _require_opaque(proof.source_alias_ref, "source_alias_ref")
            fingerprint = _require_opaque(
                proof.event_fingerprint, "event_fingerprint"
            )
            if (
                proof.capture_first_seen_at
                and _optional_utc(
                    proof.capture_first_seen_at, "capture_first_seen_at"
                )
                is None
            ):
                raise RelationshipGraphValidationError(
                    "capture_first_seen_at must be timezone-aware"
                )
            groups.setdefault((capture, alias, fingerprint), []).append(session)
        duplicate_sources: set[str] = set()
        for group_key in sorted(groups):
            members = groups[group_key]
            if len(members) < 2:
                continue
            capture, alias, fingerprint = group_key
            ordered = sorted(
                members,
                key=lambda item: (
                    _optional_utc(
                        item.duplicate.capture_first_seen_at,
                        "capture_first_seen_at",
                    )
                    is None,
                    _optional_utc(
                        item.duplicate.capture_first_seen_at,
                        "capture_first_seen_at",
                    )
                    or "",
                    self.stable_keys.get(
                        item.phase1.session_node_id, item.phase1.session_node_id
                    ),
                    item.phase1.session_node_id,
                ),
            )
            representative = ordered[0]
            representative_id = representative.phase1.session_node_id
            representative_time = _optional_utc(
                representative.duplicate.capture_first_seen_at,
                "capture_first_seen_at",
            )
            for duplicate in ordered[1:]:
                duplicate_id = duplicate.phase1.session_node_id
                if duplicate_id == representative_id:
                    continue
                duplicate_sources.add(duplicate_id)
                self.add_edge(
                    _phase2_edge(
                        duplicate_id,
                        "RG_DUPLICATE_OF",
                        representative_id,
                        project=self.project,
                        version_key=self.version_key,
                        rule_id="rg.duplicate_of.v1",
                        evidence=[
                            capture,
                            alias,
                            fingerprint,
                            _session_source_ref(duplicate.phase1),
                            _session_source_ref(representative.phase1),
                        ],
                        observed_at=representative_time,
                        source_revision=self._generation_revision(),
                        extra={
                            "reason": "verified_capture_and_event_sequence",
                            "canonical_policy": "earliest_capture_then_session_key",
                        },
                    )
                )
                self.reference_endpoint(
                    representative_id, representative_id, "RgSession"
                )
                self.reference_endpoint(
                    duplicate_id, duplicate_id, "RgSession"
                )
        all_sessions = {session.phase1.session_node_id for session in sessions}
        return all_sessions - duplicate_sources

    def add_near_before(
        self, sessions: Sequence[Phase2SessionInput], representatives: set[str]
    ) -> None:
        adjacency = _adjacency(self.edges.values())
        axes: dict[str, dict[str, set[str]]] = {}
        for session_id in sorted(representatives):
            axes[session_id] = {
                axis: targets
                for axis, targets in self._axis_targets(
                    adjacency, session_id
                ).items()
                if targets
            }

        # (axis, shared axis node) -> ordered representative starts. The
        # timeline is built once; candidates are found by bisect, and the
        # intersection/evidence is expanded only for the winning pair.
        timelines: dict[
            tuple[str, str], list[tuple[datetime, str, str]]
        ] = {}
        for session_id in sorted(representatives):
            interval = self.intervals.get(session_id)
            if interval is None:
                continue
            start_dt = _parse_utc(interval[0])
            stable = self.stable_keys.get(session_id, session_id)
            for axis, targets in axes.get(session_id, {}).items():
                for target_node in targets:
                    timelines.setdefault((axis, target_node), []).append(
                        (start_dt, stable, session_id)
                    )
        for timeline in timelines.values():
            timeline.sort()

        for source in sorted(representatives):
            source_interval = self.intervals.get(source)
            if source_interval is None:
                continue
            source_start, source_end = source_interval
            source_end_dt = _parse_utc(source_end)
            source_stable = self.stable_keys.get(source, source)
            per_axis: list[tuple[str, float, str, list[str]]] = []
            for axis in _AXIS_KINDS:
                source_targets = axes.get(source, {}).get(axis, set())
                if not source_targets:
                    continue
                nearest: tuple[float, str, str] | None = None
                for target_node in sorted(source_targets):
                    timeline = timelines.get((axis, target_node), ())
                    if not timeline:
                        continue
                    index = bisect_left(timeline, (source_end_dt, "", ""))
                    while index < len(timeline):
                        target_start_dt, target_stable, target = timeline[index]
                        index += 1
                        gap = (
                            target_start_dt - source_end_dt
                        ).total_seconds()
                        if gap > NEAR_BEFORE_WINDOW_SECONDS:
                            break
                        if target == source:
                            continue
                        target_interval = self.intervals.get(target)
                        if target_interval is None:
                            continue
                        if (
                            gap == 0
                            and source_start == source_end
                            and target_interval[0] == target_interval[1]
                            and (
                                target_stable < source_stable
                                or (
                                    target_stable == source_stable
                                    and target < source
                                )
                            )
                        ):
                            continue
                        candidate = (gap, target_stable, target)
                        if nearest is None or candidate < nearest:
                            nearest = candidate
                        break
                if nearest is not None:
                    target = nearest[2]
                    shared = sorted(
                        source_targets & axes.get(target, {}).get(axis, set())
                    )
                    per_axis.append((axis, nearest[0], target, shared))
            if not per_axis:
                continue
            by_target: dict[str, dict[str, Any]] = {}
            for axis, gap, target, shared in per_axis:
                entry = by_target.setdefault(
                    target,
                    {
                        "gap": gap,
                        "axes": set(),
                        "shared": set(),
                        "evidence": set(),
                    },
                )
                entry["axes"].add(axis)
                entry["shared"].update(shared)
                entry["evidence"].update(
                    _near_before_axis_evidence(
                        adjacency, source, target, axis, shared
                    )
                )
            selected = sorted(
                by_target.items(),
                key=lambda item: (
                    item[1]["gap"],
                    self.stable_keys.get(item[0], item[0]),
                    item[0],
                ),
            )[:NEAR_BEFORE_MAX_TARGETS]
            for target, entry in selected:
                target_interval = self.intervals[target]
                axis_list = sorted(entry["axes"])
                shared = sorted(entry["shared"])
                evidence = sorted(entry["evidence"])
                evidence.extend(
                    [
                        _evidence_ref(
                            "rg.near_before.interval.v1",
                            source,
                            *source_interval,
                        ),
                        _evidence_ref(
                            "rg.near_before.interval.v1",
                            target,
                            *target_interval,
                        ),
                        _evidence_ref(
                            "rg.near_before.shared.v1",
                            *shared,
                        ),
                    ]
                )
                self.add_edge(
                    _phase2_edge(
                        source,
                        "RG_NEAR_BEFORE",
                        target,
                        project=self.project,
                        version_key=self.version_key,
                        rule_id="rg.near_before.v1",
                        evidence=evidence,
                        observed_at=target_interval[0],
                        source_revision=self._generation_revision(),
                        extra={
                            "gap_seconds": entry["gap"],
                            "axis": axis_list,
                            "window": NEAR_BEFORE_WINDOW_SECONDS,
                            "shared_refs": shared[:MAX_EDGE_EVIDENCE],
                            "shared_count": len(shared),
                            "evidence_complete": len(shared)
                            <= MAX_EDGE_EVIDENCE,
                        },
                    )
                )

    def _axis_targets(
        self,
        adjacency: Mapping[tuple[str, str], Sequence[RgEdge]],
        session_node_id: str,
    ) -> dict[str, set[str]]:
        files = {
            edge.dst_id
            for edge in adjacency.get((session_node_id, "RG_TOUCHED"), ())
        }
        modules: set[str] = set()
        for file_id in files:
            modules.update(
                edge.dst_id
                for edge in adjacency.get((file_id, "RG_IN_MODULE"), ())
            )
        return {
            "file": files,
            "module": modules,
            "feature": {
                edge.dst_id
                for edge in adjacency.get(
                    (session_node_id, "RG_WORKED_ON"), ()
                )
            },
            "entity": {
                edge.dst_id
                for edge in adjacency.get(
                    (session_node_id, "RG_HAS_ENTITY"), ()
                )
            },
        }

    def add_continues(
        self, sessions: Sequence[Phase2SessionInput], representatives: set[str]
    ) -> None:
        aggregates: dict[tuple[str, str], dict[str, Any]] = {}
        for edge in sorted(self.edges.values(), key=lambda item: item.natural_key()):
            if edge.rel_type not in ("RG_CARRIES_FORWARD", "RG_SUPERSEDES"):
                continue
            source_session = self.decision_owner.get(edge.src_id)
            target_session = self.decision_owner.get(edge.dst_id)
            if (
                source_session is None
                or target_session is None
                or source_session == target_session
                or source_session not in representatives
                or target_session not in representatives
            ):
                continue
            mode = (
                "carries_forward"
                if edge.rel_type == "RG_CARRIES_FORWARD"
                else "supersedes"
            )
            newer_has = self.has_decision_edges.get(edge.src_id)
            older_has = self.has_decision_edges.get(edge.dst_id)
            if newer_has is None or older_has is None:
                continue
            entry = aggregates.setdefault(
                (source_session, target_session),
                {"modes": set(), "edges": set(), "paths": set()},
            )
            entry["modes"].add(mode)
            entry["edges"].add(_edge_natural_key_text(edge))
            entry["paths"].add(
                ">".join(
                    (
                        _edge_natural_key_text(newer_has),
                        _edge_natural_key_text(edge),
                        _edge_natural_key_text(older_has),
                    )
                )
            )
        for (source, target), entry in sorted(aggregates.items()):
            modes = sorted(entry["modes"])
            mode = modes[0] if len(modes) == 1 else "mixed"
            path_texts = sorted(entry["paths"])
            self.add_edge(
                _phase2_edge(
                    source,
                    "RG_CONTINUES",
                    target,
                    project=self.project,
                    version_key=self.version_key,
                    rule_id="rg.continues.v1",
                    evidence=[
                        hash_payload(
                            ["rg-phase2-edge-evidence-v1", text]
                        )
                        for text in path_texts
                    ],
                    observed_at=None,
                    source_revision=self._generation_revision(),
                    extra={
                        "mode": mode,
                        "count": len(entry["edges"]),
                        "constituent_paths": path_texts[:MAX_EDGE_EVIDENCE],
                        "constituent_truncated": len(path_texts)
                        > MAX_EDGE_EVIDENCE,
                        "evidence_complete": len(path_texts)
                        <= MAX_EDGE_EVIDENCE,
                    },
                )
            )

    # -- finalize ----------------------------------------------------------

    def build(self) -> Phase2RelationshipGraph:
        proofs: list[Phase2Phase1InputProof] = []
        for session_id in sorted(self.phase1_by_session):
            phase1 = self.phase1_by_session[session_id]
            endpoints = tuple(
                Phase2InputEndpoint(
                    node_id=node_id, label=label, natural_key=natural_key
                )
                for node_id, label, natural_key in sorted(
                    self.referenced.get(session_id, set())
                )
            )
            digest = hash_payload(
                [
                    "rg-phase1-input-proof-v1",
                    sorted(node.node_id for node in phase1.nodes),
                    sorted(_edge_natural_key_text(edge) for edge in phase1.edges),
                ]
            )
            proofs.append(
                Phase2Phase1InputProof(
                    session_node_id=session_id,
                    source_revision=phase1.source_revision
                    or next(
                        (
                            session.adopted_revision
                            for session in self.inputs
                            if session.phase1.session_node_id == session_id
                        ),
                        "",
                    ),
                    node_count=len(phase1.nodes),
                    edge_count=len(phase1.edges),
                    graph_digest=digest,
                    referenced_endpoints=endpoints,
                )
            )
        omissions = tuple(
            sorted(
                {
                    (item.reason_code, item.subject_ref): item
                    for item in self.omissions
                }.values(),
                key=lambda item: item.sort_key(),
            )
        )
        graph = Phase2RelationshipGraph(
            project=self.project,
            version_key=self.version_key,
            project_scope=self.project_scope,
            nodes=tuple(
                sorted(self.nodes.values(), key=lambda node: node.node_id)
            ),
            edges=tuple(
                sorted(self.edges.values(), key=lambda edge: edge.natural_key())
            ),
            phase1_inputs=tuple(proofs),
            omissions=omissions,
        )
        validate_phase2_graph(graph)
        return graph

    def run(self, sessions: Sequence[Phase2SessionInput]) -> Phase2RelationshipGraph:
        self._generation_revision_value = self._compute_generation_revision()
        self.add_project()
        for session in sessions:
            self.add_session_identity(session)
            self.add_files(session)
            self.add_entities(session)
            self.add_features(session)
            self.register_decisions(session)
        self.flush_module_edges()
        self.add_decision_links(sessions)
        representatives = self.add_duplicates(sessions)
        self.add_near_before(sessions, representatives)
        self.add_continues(sessions, representatives)
        return self.build()


def _near_before_axis_evidence(
    adjacency: Mapping[tuple[str, str], Sequence[RgEdge]],
    source: str,
    target: str,
    axis: str,
    shared: Iterable[str],
) -> set[str]:
    evidence: set[str] = set()
    for session_id in (source, target):
        for shared_id in shared:
            for path in _axis_edge_paths(
                adjacency, session_id, axis, shared_id
            ):
                evidence.update(_edge_evidence_ref(edge) for edge in path)
    return evidence


def build_phase2_relationship_graph(
    sessions: Sequence[Phase2SessionInput],
    *,
    project: str,
    version_key: str,
    project_scope: ProjectScope,
) -> Phase2RelationshipGraph:
    """Project one complete approved generation into Phase 2 relationship edges.

    Call contract: ``sessions`` is the complete approved list for one immutable
    generation. Reapplying the same complete input is idempotent; a changed
    target set must use a new ``version_key``. Every input Phase 1 graph is
    validated and must share this project and version. Conflicting revisions or
    metadata for one session reject the whole generation.
    """

    project = _require_project_key(project)
    _require_sha256_value(version_key, "version_key")
    if not isinstance(project_scope, ProjectScope):
        raise RelationshipGraphValidationError(
            "project_scope must be a ProjectScope"
        )
    if project_scope.project != project:
        raise RelationshipGraphValidationError(
            "project scope does not match the graph project"
        )
    if isinstance(sessions, (str, bytes)) or not isinstance(sessions, Sequence):
        raise RelationshipGraphValidationError(
            "sessions must be a sequence of Phase2SessionInput"
        )
    builder = _Phase2Builder(
        project=project, version_key=version_key, project_scope=project_scope
    )
    accepted: dict[str, Phase2SessionInput] = {}
    for session in sessions:
        builder.accept_input(session)
        accepted[session.phase1.session_node_id] = session
    builder.inputs = [accepted[key] for key in sorted(accepted)]
    if not builder.inputs:
        return builder.build()
    return builder.run(builder.inputs)


# --- PostgreSQL write path --------------------------------------------------


class Phase2RelationshipGraphPgWriter:
    """Validate, then atomically upsert Phase 2 nodes followed by edges.

    Phase 1 endpoint rows must already be stored; this writer never rewrites
    them. A caller-owned ``conn`` is used as-is: no transaction is opened or
    committed here.
    """

    def __init__(self, graph: PgGraphStore) -> None:
        self._graph = graph

    def _write(
        self,
        target: Any,
        node_rows: Sequence[Mapping[str, Any]],
        edge_rows: Sequence[Mapping[str, Any]],
    ) -> None:
        if getattr(target, "autocommit", False):
            raise GraphStoreError("phase 2 write requires a transaction")
        if node_rows:
            self._graph.upsert_nodes_batch(node_rows, conn=target)
        if edge_rows:
            self._graph.upsert_edges_batch(edge_rows, conn=target)

    def write_graph(
        self,
        graph: Phase2RelationshipGraph,
        *,
        conn: Any | None = None,
    ) -> Phase2RelationshipGraphWriteResult:
        validate_phase2_graph(graph)
        node_rows = [node.to_row() for node in graph.nodes]
        edge_rows = [edge.to_row() for edge in graph.edges]
        try:
            if conn is not None:
                self._write(conn, node_rows, edge_rows)
            else:
                with self._graph.transaction() as db:
                    self._write(db, node_rows, edge_rows)
        except (GraphNodeIdentityConflictError, GraphStoreError):
            raise
        except Exception as exc:  # noqa: BLE001 - fail closed without raw values
            raise GraphStoreError("pg graph store operation failed") from exc
        return Phase2RelationshipGraphWriteResult(
            project=graph.project,
            version_key=graph.version_key,
            nodes_written=len(node_rows),
            edges_written=len(edge_rows),
        )


__all__ = [
    "APPROVED_AGENT_ROLES",
    "APPROVED_PROJECT_ATTRIBUTION_KINDS",
    "FEATURE_ACTIVITIES",
    "NEAR_BEFORE_MAX_TARGETS",
    "NEAR_BEFORE_WINDOW_SECONDS",
    "PHASE2_CASEFOLD_ENTITY_KINDS",
    "PHASE2_EDGE_ENDPOINT_CONTRACTS",
    "PHASE2_EDGE_GRADES",
    "PHASE2_EDGE_REQUIRED_EXTRA_PROPS",
    "PHASE2_ENTITY_KINDS",
    "PHASE2_OMISSION_REASON_CODES",
    "RG_PHASE2_EDGE_TYPES",
    "RG_PHASE2_NODE_LABELS",
    "RG_PHASE2_READ_RELATIONS",
    "AgentIdentity",
    "DecisionLink",
    "DuplicateProof",
    "EntityBinding",
    "FeatureBinding",
    "FileBinding",
    "ModuleDictionary",
    "ModuleSegment",
    "Phase2InputEndpoint",
    "Phase2Omission",
    "Phase2Phase1InputProof",
    "Phase2RelationshipGraph",
    "Phase2RelationshipGraphPgWriter",
    "Phase2RelationshipGraphWriteResult",
    "Phase2SessionInput",
    "ProjectScope",
    "build_phase2_relationship_graph",
    "compare_representative_sessions",
    "validate_phase2_graph",
]
