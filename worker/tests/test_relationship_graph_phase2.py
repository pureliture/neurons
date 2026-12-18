"""Phase 2 relationship graph contract tests.

Synthetic in-memory fixtures only: no live PostgreSQL, cluster, network, LLM or
operator data. The fake PG connection enforces the checked-in schema's scope,
natural-key and foreign-key behaviour for the write path.
"""

from __future__ import annotations

from dataclasses import replace
import hashlib
import json
import re

import pytest

from agent_knowledge.llm_brain_core.pi_compact.pg_pi_store import PgPiStore
from agent_knowledge.postgres_store.pg_graph_store import (
    GraphNodeIdentityConflictError,
    GraphStoreError,
    PgGraphStore,
)
from agent_knowledge.relationship_graph import (
    EventEdge,
    EventNode,
    MentionMeta,
    RelationshipGraphValidationError,
    SessionEvents,
    build_edge_props,
    build_node_props,
    build_session_graph,
    compute_relationship_version_key,
    normalize_repo_relative_path,
    normalize_utc_timestamp,
    serialize_natural_key,
)
from agent_knowledge.relationship_graph.phase2 import (
    PHASE2_EDGE_ENDPOINT_CONTRACTS,
    RG_PHASE2_EDGE_TYPES,
    RG_PHASE2_NODE_LABELS,
    RG_PHASE2_READ_RELATIONS,
    AgentIdentity,
    DecisionLink,
    DuplicateProof,
    EntityBinding,
    FeatureBinding,
    FileBinding,
    ModuleDictionary,
    ModuleSegment,
    Phase2RelationshipGraph,
    Phase2SessionInput,
    ProjectScope,
    build_phase2_relationship_graph,
    compare_representative_sessions,
    validate_phase2_graph,
)
from agent_knowledge.relationship_graph.schema import (
    RgEdge,
    RgNode,
    compute_rg_node_id,
)

PROJECT = "demo-project"
OTHER_PROJECT = "other-project"
VERSION = compute_relationship_version_key(generation=7)
OTHER_VERSION = compute_relationship_version_key(generation=8)
REV = "rev-2026-12-18"
PROVIDER = "claude"

TS0 = "2026-01-01T00:00:00Z"
TS1 = "2026-01-01T00:00:01Z"
TS2 = "2026-01-01T00:00:02Z"
TS3 = "2026-01-01T00:00:03Z"
TS4 = "2026-01-01T00:00:04Z"
TS5 = "2026-01-01T00:00:05Z"
TS6 = "2026-01-01T00:00:06Z"


def _sha(value: str) -> str:
    return "sha256:" + hashlib.sha256(value.encode("utf-8")).hexdigest()


SOURCE_REF = _sha("source-locator")
AGENT_REF = _sha("agent-identity")
CAPTURE_REF = _sha("capture")
ALIAS_REF = _sha("alias")
EVENT_FP = _sha("full-event-sequence")
PROJECT_REF = _sha("project-attribution")

SCOPE = ProjectScope(
    project=PROJECT,
    attribution_kind="registered_repository",
    attribution_ref=PROJECT_REF,
)

_UNSET = object()


# --- Phase 1 fixture helpers ------------------------------------------------


def _utc(value: str | None) -> str | None:
    if value is None:
        return None
    normalized, _precision = normalize_utc_timestamp(value)
    return normalized


def _time(observed_at: str | None) -> dict:
    return {
        "observed_at": _utc(observed_at),
        "started_at": None,
        "ended_at": None,
        "source": "fixture",
        "precision": "exact" if observed_at else "unknown",
    }


def _node_props(
    observed_at: str | None = None,
    *,
    started_at: str | None = None,
    ended_at: str | None = None,
    extra: dict | None = None,
    revision: str = REV,
    provider: str = PROVIDER,
) -> dict:
    return build_node_props(
        observed_at=_utc(observed_at),
        started_at=_utc(started_at),
        ended_at=_utc(ended_at),
        time_source="fixture",
        precision=(
            "exact" if (observed_at or started_at or ended_at) else "unknown"
        ),
        source_kind="fixture",
        provider=provider,
        source_ref=SOURCE_REF,
        source_revision=revision,
        extra=extra,
    )


def _edge_props(
    rel_type: str,
    observed_at: str | None = None,
    *,
    extra: dict | None = None,
    revision: str = REV,
) -> dict:
    return build_edge_props(
        rule_id=f"fixture.{rel_type.lower()}",
        evidence=[_sha(f"fixture-evidence:{rel_type}:{observed_at}")],
        time=_time(observed_at),
        source_revision=revision,
        extra=extra,
    )


_REQUIRED_EXTRAS = {
    "RG_HAS_TURN": {"turn_index": 0},
    "RG_HAS_CHUNK": {"part_index": 1},
    "RG_ISSUED": {"slot": 0},
    "RG_RETURNED": {"match_kind": "explicit", "part": 1, "final": True},
    "RG_APPLIED": {"operation": "edit"},
    "RG_MODIFIED": {"role": "target", "revision_ref": "rev-1"},
    "RG_RAN_CHECK": {"outcome": "pass", "runner": "pytest"},
}


def _node(
    handle: str,
    label: str,
    natural: str,
    *,
    observed_at: str | None = None,
    extra: dict | None = None,
    props: dict | None = None,
) -> EventNode:
    return EventNode(
        handle,
        label,
        natural,
        props=props if props is not None else _node_props(observed_at, extra=extra),
    )


def _edge(
    src: str,
    rel_type: str,
    dst: str,
    *,
    observed_at: str | None = None,
    extra: dict | None = None,
) -> EventEdge:
    merged = dict(_REQUIRED_EXTRAS.get(rel_type, {}))
    merged.update(extra or {})
    return EventEdge(
        src,
        rel_type,
        dst,
        props=_edge_props(rel_type, observed_at, extra=merged),
    )


def _file_node(handle: str, path: str, *, case_sensitive: bool = True) -> EventNode:
    normalized = normalize_repo_relative_path(
        path, repo_roots=(), case_sensitive=case_sensitive
    )
    assert normalized is not None
    _relative, opaque = normalized
    return _node(
        handle,
        "RgFile",
        serialize_natural_key("file", opaque),
        extra={
            "path_ref": opaque,
            "path_policy": "repo_relative_posix",
            "kind": "file",
        },
    )


def _entity_node(handle: str, key: str) -> EventNode:
    return _node(
        handle,
        "RgEntity",
        serialize_natural_key("entity", _sha(key)),
        extra={"entity_kind": "package", "dictionary_ref": _sha(key)},
    )


def _decision_node(
    handle: str, key: str, *, observed_at: str | None = None, status: str = "approved"
) -> EventNode:
    return _node(
        handle,
        "RgDecision",
        serialize_natural_key("decision", _sha(key)),
        observed_at=observed_at,
        extra={"status": status, "decision_ref": _sha(key)},
    )


def _phase1(
    *,
    nodes: tuple[EventNode, ...] = (),
    edges: tuple[EventEdge, ...] = (),
    mentions: tuple[MentionMeta, ...] = (),
    turns: tuple = (),
    chunks: tuple = (),
    checks: tuple = (),
    changes: tuple = (),
    citations: tuple = (),
    project: str = PROJECT,
    version: str = VERSION,
    revision: str = REV,
    provider: str = PROVIDER,
    source_ref: str = SOURCE_REF,
    session_started_at: str | None = None,
    session_ended_at: str | None = None,
):
    events = SessionEvents(
        provider=provider,
        session_ref=source_ref,
        source_revision=revision,
        project=project,
        nodes=(
            _node(
                "session",
                "RgSession",
                serialize_natural_key("session", source_ref),
                props=_node_props(
                    started_at=session_started_at, ended_at=session_ended_at
                ),
            ),
            *nodes,
        ),
        edges=edges,
        mentions=mentions,
        turns=turns,
        chunks=chunks,
        checks=checks,
        changes=changes,
        citations=citations,
    )
    return build_session_graph(events, project=project, version_key=version)


def _receipt_phase1(
    *,
    suffix: str = "a",
    observed_at: str = TS1,
    with_applied: bool = True,
    with_modified: bool = True,
    with_mention: bool = False,
    decision_status: str = "approved",
    provider: str = PROVIDER,
    revision: str = REV,
    source_ref: str = SOURCE_REF,
    ran_check: bool = False,
    file_path: str | None = None,
    mention_kind: str = "package",
    mention_match_kind: str = "explicit_token",
    extra_change: bool = False,
    extra_case_file: str | None = None,
    session_started_at: str | None = None,
    session_ended_at: str | None = None,
):
    """One session with a full (or deliberately broken) change receipt chain."""

    file_node = _file_node(
        f"file-{suffix}", file_path or f"src/{suffix}/app.py"
    )
    nodes = [
        _node(
            f"turn-{suffix}",
            "RgTurn",
            serialize_natural_key("turn", suffix, source_ref),
        ),
        _node(
            f"call-{suffix}",
            "RgCall",
            serialize_natural_key("call", suffix, source_ref),
        ),
        _node(
            f"result-{suffix}",
            "RgResult",
            serialize_natural_key("result", suffix, source_ref),
        ),
        _node(
            f"change-{suffix}",
            "RgChange",
            serialize_natural_key("change", suffix, source_ref),
        ),
        file_node,
        _decision_node(
            f"decision-{suffix}",
            f"decision-{suffix}-{source_ref}",
            observed_at=observed_at,
            status=decision_status,
        ),
        _entity_node(f"entity-{suffix}", f"pkg-{suffix}-{source_ref}"),
    ]
    edges = [
        _edge("session", "RG_HAS_TURN", f"turn-{suffix}", observed_at=observed_at),
        _edge(f"turn-{suffix}", "RG_ISSUED", f"call-{suffix}", observed_at=observed_at),
        _edge(
            f"call-{suffix}",
            "RG_RETURNED",
            f"result-{suffix}",
            observed_at=observed_at,
        ),
    ]
    if with_applied:
        edges.append(
            _edge(
                f"result-{suffix}",
                "RG_APPLIED",
                f"change-{suffix}",
                observed_at=observed_at,
            )
        )
    if with_modified:
        edges.append(
            _edge(
                f"change-{suffix}",
                "RG_MODIFIED",
                f"file-{suffix}",
                observed_at=observed_at,
            )
        )
    if extra_change:
        nodes.append(
            _node(
                "change-extra",
                "RgChange",
                serialize_natural_key("change-extra", source_ref),
            )
        )
        nodes.append(_file_node("file-extra", "src/other/app.py"))
        edges.append(
            _edge(
                f"result-{suffix}",
                "RG_APPLIED",
                "change-extra",
                observed_at=observed_at,
            )
        )
        edges.append(
            _edge(
                "change-extra",
                "RG_MODIFIED",
                "file-extra",
                observed_at=observed_at,
            )
        )
    if extra_case_file is not None:
        nodes.append(_file_node("file-case", extra_case_file))
        edges.append(
            _edge(
                f"change-{suffix}",
                "RG_MODIFIED",
                "file-case",
                observed_at=observed_at,
            )
        )
    if ran_check:
        nodes.append(
            _node(
                f"check-{suffix}",
                "RgCheck",
                serialize_natural_key("check", suffix, source_ref),
            )
        )
        edges.append(
            _edge(
                f"result-{suffix}",
                "RG_RAN_CHECK",
                f"check-{suffix}",
                observed_at=observed_at,
            )
        )
    mentions = ()
    if with_mention:
        mentions = (
            MentionMeta(
                source_handles=(f"result-{suffix}",),
                target_handle=f"entity-{suffix}",
                entity_kind=mention_kind,
                match_kind=mention_match_kind,
                evidence=_sha(f"mention-{suffix}"),
                ordinal=0,
            ),
        )
    return _phase1(
        nodes=tuple(nodes),
        edges=tuple(edges),
        mentions=mentions,
        provider=provider,
        revision=revision,
        source_ref=source_ref,
        session_started_at=session_started_at,
        session_ended_at=session_ended_at,
    )


def _session_node_id(graph) -> str:
    return graph.session_node_id


def _node_id(graph, handle_label: str, occurrence: int = 0) -> str:
    matches = [node.node_id for node in graph.nodes if node.label == handle_label]
    return sorted(matches)[occurrence]


def _file_id(graph, occurrence: int = 0) -> str:
    return _node_id(graph, "RgFile", occurrence)


def _entity_id(graph, occurrence: int = 0) -> str:
    return _node_id(graph, "RgEntity", occurrence)


def _decision_id(graph, occurrence: int = 0) -> str:
    return _node_id(graph, "RgDecision", occurrence)


def _file_binding(graph, path: str, *, repo: str = "repo:demo", tree: str = "tree:main", occurrence: int = 0) -> FileBinding:
    return FileBinding(
        phase1_node_id=_file_id(graph, occurrence),
        repo_ref=repo,
        logical_tree_ref=tree,
        relative_path=path,
        revision_ref="branch:main",
        boundary_verified=True,
        evidence_ref=_sha(f"file-evidence:{path}"),
    )


def _session(
    phase1,
    *,
    revision: str = REV,
    started_at: str | None = None,
    ended_at: str | None = None,
    agent: AgentIdentity | None = None,
    files: tuple[FileBinding, ...] = (),
    module_dictionary: ModuleDictionary | None = None,
    features: tuple[FeatureBinding, ...] = (),
    entities: tuple[EntityBinding, ...] = (),
    decision_refs: dict | None = None,
    decision_links: tuple[DecisionLink, ...] = (),
    decision_times: dict | None = None,
    duplicate: DuplicateProof | None = None,
) -> Phase2SessionInput:
    return Phase2SessionInput(
        phase1=phase1,
        adopted_revision=revision,
        started_at=started_at,
        ended_at=ended_at,
        agent=agent,
        files=files,
        module_dictionary=module_dictionary,
        features=features,
        entities=entities,
        decision_refs=decision_refs or {},
        decision_links=decision_links,
        decision_times=decision_times or {},
        duplicate=duplicate,
    )


def _build(sessions, *, project: str = PROJECT, version: str = VERSION, scope: ProjectScope = SCOPE):
    return build_phase2_relationship_graph(
        sessions, project=project, version_key=version, project_scope=scope
    )


def _edges(graph, rel_type: str) -> list[RgEdge]:
    return [edge for edge in graph.edges if edge.rel_type == rel_type]


def _edge_targets(graph, session_id: str, rel_type: str) -> set[str]:
    return {
        edge.dst_id
        for edge in graph.edges
        if edge.src_id == session_id and edge.rel_type == rel_type
    }


# ===========================================================================
# 1. Identity edges and agent contract
# ===========================================================================


def test_in_project_and_by_agent_identity_edges():
    graph = _receipt_phase1()
    session_id = _session_node_id(graph)
    agent = AgentIdentity(
        trust_domain="anthropic.workspace", agent_ref=AGENT_REF, role="primary"
    )
    result = _build([_session(graph, agent=agent)])

    project_edges = _edges(result, "RG_IN_PROJECT")
    assert len(project_edges) == 1
    assert project_edges[0].src_id == session_id
    assert project_edges[0].props["scope_kind"] == "registered_repository"

    agent_edges = _edges(result, "RG_BY_AGENT")
    assert len(agent_edges) == 1
    assert agent_edges[0].props["role"] == "primary"
    agent_node = result.node_map()[agent_edges[0].dst_id]
    assert agent_node.label == "RgAgent"


def test_provider_name_is_not_an_agent_identity():
    graph = _receipt_phase1()
    with pytest.raises(RelationshipGraphValidationError):
        _build(
            [
                _session(
                    graph,
                    agent=AgentIdentity(
                        trust_domain="anthropic.workspace",
                        agent_ref=PROVIDER,
                        role="primary",
                    ),
                )
            ]
        )


def test_missing_agent_metadata_is_not_invented():
    graph = _receipt_phase1()
    result = _build([_session(graph)])
    assert not _edges(result, "RG_BY_AGENT")


# ===========================================================================
# 2. TOUCHED requires the exact receipt chain
# ===========================================================================


def test_touched_requires_full_applied_modified_receipt():
    graph = _receipt_phase1()
    session_id = _session_node_id(graph)
    result = _build([_session(graph, files=(_file_binding(graph, "src/a/app.py"),))])

    touched = _edges(result, "RG_TOUCHED")
    assert len(touched) == 1
    assert touched[0].src_id == session_id
    assert touched[0].props["count"] == 1
    assert touched[0].props["first_at"] == "2026-01-01T00:00:01+00:00"
    assert touched[0].props["last_at"] == "2026-01-01T00:00:01+00:00"


@pytest.mark.parametrize("applied,modified", [(False, True), (True, False), (False, False)])
def test_touched_excludes_incomplete_receipt(applied: bool, modified: bool):
    graph = _receipt_phase1(with_applied=applied, with_modified=modified)
    result = _build([_session(graph, files=(_file_binding(graph, "src/a/app.py"),))])
    assert not _edges(result, "RG_TOUCHED")


def test_touched_excludes_mention_only_evidence():
    graph = _receipt_phase1(with_applied=False, with_modified=False, with_mention=True)
    entity_id = _entity_id(graph)
    result = _build(
        [
            _session(
                graph,
                entities=(
                    EntityBinding(
                        phase1_node_id=entity_id,
                        entity_kind="package",
                        namespace="pypi",
                        identifier="demo-pkg",
                        casefold=True,
                        source_evidence=_sha("entity-evidence"),
                    ),
                ),
            )
        ]
    )
    assert not _edges(result, "RG_TOUCHED")
    assert _edges(result, "RG_HAS_ENTITY")


# ===========================================================================
# 3. File / module identity
# ===========================================================================


def test_same_relative_path_in_different_repo_or_tree_is_distinct():
    graphs = [_receipt_phase1(source_ref=_sha(f"s{index}")) for index in range(3)]
    sessions = [
        _session(
            graphs[0],
            files=(
                _file_binding(
                    graphs[0], "src/a/app.py", repo="repo:one", tree="tree:main"
                ),
            ),
        ),
        _session(
            graphs[1],
            files=(
                _file_binding(
                    graphs[1], "src/a/app.py", repo="repo:two", tree="tree:main"
                ),
            ),
        ),
        _session(
            graphs[2],
            files=(
                _file_binding(
                    graphs[2], "src/a/app.py", repo="repo:one", tree="tree:release"
                ),
            ),
        ),
    ]
    result = _build(sessions)
    assert len({edge.dst_id for edge in _edges(result, "RG_TOUCHED")}) == 3


def test_file_binding_rejects_escape_absolute_and_path_ref_mismatch(tmp_path):
    graph = _receipt_phase1()
    for bad in ("../outside.py", "/etc/passwd", str(tmp_path / "x.py")):
        with pytest.raises(RelationshipGraphValidationError):
            _build([_session(graph, files=(_file_binding(graph, bad),))])
    wrong_path = _file_binding(graph, "src/other/app.py")
    with pytest.raises(RelationshipGraphValidationError):
        _build([_session(graph, files=(wrong_path,))])


def test_file_binding_requires_boundary_verification():
    graph = _receipt_phase1()
    unsafe = replace(_file_binding(graph, "src/a/app.py"), boundary_verified=False)
    with pytest.raises(RelationshipGraphValidationError):
        _build([_session(graph, files=(unsafe,))])


def test_module_longest_segment_match_and_tie_is_ambiguous():
    graph = _receipt_phase1()
    dictionary = ModuleDictionary(
        repo_ref="repo:demo",
        mapping_version="module-dict.v1",
        manifest_ref=_sha("module-manifest"),
        segments=(
            ModuleSegment("src", "src"),
            ModuleSegment("pkg", "src/a"),
        ),
    )
    result = _build(
        [
            _session(
                graph,
                files=(_file_binding(graph, "src/a/app.py"),),
                module_dictionary=dictionary,
            )
        ]
    )
    module_edges = _edges(result, "RG_IN_MODULE")
    assert len(module_edges) == 1
    assert module_edges[0].props["mapping_version"] == "module-dict.v1"

    tied = ModuleDictionary(
        repo_ref="repo:demo",
        mapping_version="module-dict.v1",
        manifest_ref=_sha("module-manifest"),
        segments=(
            ModuleSegment("left", "src/a"),
            ModuleSegment("right", "src/a"),
        ),
    )
    ambiguous = _build(
        [
            _session(
                graph,
                files=(_file_binding(graph, "src/a/app.py"),),
                module_dictionary=tied,
            )
        ]
    )
    assert not _edges(ambiguous, "RG_IN_MODULE")
    assert any(item.reason_code == "ambiguous_module_boundary" for item in ambiguous.omissions)


# ===========================================================================
# 4. Entity normalization, homonyms and MENTIONS ownership
# ===========================================================================


def test_entity_casefold_is_kind_and_namespace_scoped():
    graph = _receipt_phase1(with_mention=True, with_applied=False, with_modified=False)
    entity_id = _entity_id(graph)

    folded = _build(
        [
            _session(
                graph,
                entities=(
                    EntityBinding(
                        phase1_node_id=entity_id,
                        entity_kind="package",
                        namespace="pypi",
                        identifier="  Demo\u0301   Pkg ",
                        casefold=True,
                        source_evidence=_sha("e1"),
                    ),
                ),
            )
        ]
    )
    same = _build(
        [
            _session(
                graph,
                entities=(
                    EntityBinding(
                        phase1_node_id=entity_id,
                        entity_kind="package",
                        namespace="pypi",
                        identifier="demo\u0301 pkg",
                        casefold=True,
                        source_evidence=_sha("e1"),
                    ),
                ),
            )
        ]
    )
    assert {
        edge.dst_id for edge in _edges(folded, "RG_HAS_ENTITY")
    } == {edge.dst_id for edge in _edges(same, "RG_HAS_ENTITY")}

    homonym = _build(
        [
            _session(
                graph,
                entities=(
                    EntityBinding(
                        phase1_node_id=entity_id,
                        entity_kind="package",
                        namespace="npm",
                        identifier="demo\u0301 pkg",
                        casefold=True,
                        source_evidence=_sha("e1"),
                    ),
                ),
            )
        ]
    )
    assert (
        next(iter(_edges(homonym, "RG_HAS_ENTITY"))).dst_id
        != next(iter(_edges(folded, "RG_HAS_ENTITY"))).dst_id
    )


def test_entity_casefold_rejected_for_symbol_without_scope():
    graph = _receipt_phase1(with_mention=True, with_applied=False, with_modified=False)
    entity_id = _entity_id(graph)
    with pytest.raises(RelationshipGraphValidationError):
        _build(
            [
                _session(
                    graph,
                    entities=(
                        EntityBinding(
                            phase1_node_id=entity_id,
                            entity_kind="symbol",
                            namespace="python",
                            identifier="Parser.parse",
                            casefold=True,
                            source_evidence=_sha("e1"),
                        ),
                    ),
                )
            ]
        )
    with pytest.raises(RelationshipGraphValidationError):
        _build(
            [
                _session(
                    graph,
                    entities=(
                        EntityBinding(
                            phase1_node_id=entity_id,
                            entity_kind="symbol",
                            namespace="python",
                            identifier="Parser.parse",
                            source_evidence=_sha("e1"),
                        ),
                    ),
                )
            ]
        )


def test_entity_mention_must_be_owned_by_the_session():
    graph = _receipt_phase1(with_mention=True, with_applied=False, with_modified=False)
    entity_id = _entity_id(graph)
    binding = EntityBinding(
        phase1_node_id=entity_id,
        entity_kind="package",
        namespace="pypi",
        identifier="demo-pkg",
        casefold=True,
        source_evidence=_sha("e1"),
    )
    owned = _build([_session(graph, entities=(binding,))])
    assert _edges(owned, "RG_HAS_ENTITY")

    # A MENTIONS edge whose source is not reachable from the session is not
    # re-attributed to it.
    foreign_turn = RgNode(
        label="RgTurn",
        project=graph.project,
        version_key=graph.version_key,
        natural_key=serialize_natural_key("turn", "foreign"),
        props=_node_props(),
    )
    unowned = tuple(
        replace(edge, src_id=foreign_turn.node_id)
        if edge.rel_type == "RG_MENTIONS"
        else edge
        for edge in graph.edges
    )
    foreign = replace(
        graph, nodes=(*graph.nodes, foreign_turn), edges=unowned
    )
    result = _build([_session(foreign, entities=(binding,))])
    assert not _edges(result, "RG_HAS_ENTITY")
    assert any(item.reason_code == "unowned_entity_mention" for item in result.omissions)


def test_entity_kind_mismatch_fails_closed():
    graph = _receipt_phase1(with_mention=True, with_applied=False, with_modified=False)
    with pytest.raises(RelationshipGraphValidationError):
        _build(
            [
                _session(
                    graph,
                    entities=(
                        EntityBinding(
                            phase1_node_id=_entity_id(graph),
                            entity_kind="service",
                            namespace="pypi",
                            identifier="demo-pkg",
                            source_evidence=_sha("e1"),
                        ),
                    ),
                )
            ]
        )


# ===========================================================================
# 5. WORKED_ON keeps change and check separate
# ===========================================================================


def _feature(
    graph,
    *,
    feature_key: str = "feature:parser",
    activity: str = "change",
    taxonomy_version: str = "taxonomy.v1",
    taxonomy_ref: str = "taxonomy:demo",
    endpoint_ids: tuple[str, ...] | None = None,
) -> FeatureBinding:
    if endpoint_ids is None:
        label = "RgChange" if activity == "change" else "RgCheck"
        endpoint_ids = tuple(
            sorted(node.node_id for node in graph.nodes if node.label == label)
        )
    return FeatureBinding(
        task_ref=_sha(f"task:{feature_key}"),
        taxonomy_ref=taxonomy_ref,
        taxonomy_version=taxonomy_version,
        feature_key=feature_key,
        activity=activity,
        activity_endpoint_ids=endpoint_ids,
        mapping_evidence_ref=_sha(f"mapping:{feature_key}"),
    )


def test_worked_on_change_vs_check_and_missing_activity_ground():
    change_graph = _receipt_phase1()
    change = _build(
        [_session(change_graph, features=(_feature(change_graph),))]
    )
    change_edges = _edges(change, "RG_WORKED_ON")
    assert len(change_edges) == 1
    assert change_edges[0].props["activity"] == "change"

    check_graph = _receipt_phase1(ran_check=True)
    check = _build(
        [
            _session(
                check_graph,
                features=(_feature(check_graph, activity="check"),),
            )
        ]
    )
    check_edges = _edges(check, "RG_WORKED_ON")
    assert len(check_edges) == 1
    assert check_edges[0].props["activity"] == "check"

    empty = _receipt_phase1(with_applied=False, with_modified=False)
    missing = _build([_session(empty, features=(_feature(empty),))])
    assert not _edges(missing, "RG_WORKED_ON")
    assert any(
        item.reason_code == "no_activity_ground" for item in missing.omissions
    )


def test_worked_on_merges_change_and_check_on_one_natural_key():
    graph = _receipt_phase1(ran_check=True)
    result = _build(
        [
            _session(
                graph,
                features=(
                    _feature(graph, activity="change"),
                    _feature(graph, activity="check"),
                ),
            )
        ]
    )
    edges = _edges(result, "RG_WORKED_ON")
    assert len(edges) == 1
    assert edges[0].props["activity"] == "change+check"


def test_feature_taxonomy_conflict_rejected():
    graph_a = _receipt_phase1(source_ref=_sha("s1"))
    graph_b = _receipt_phase1(source_ref=_sha("s2"))
    first = _build(
        [
            _session(
                graph_a,
                features=(
                    _feature(graph_a, taxonomy_version="taxonomy.v1"),
                ),
            )
        ]
    )
    assert _edges(first, "RG_WORKED_ON")
    with pytest.raises(RelationshipGraphValidationError):
        _build(
            [
                _session(
                    graph_a,
                    features=(
                        _feature(graph_a, taxonomy_version="taxonomy.v1"),
                    )
                ),
                _session(
                    graph_b,
                    features=(
                        _feature(graph_b, taxonomy_version="taxonomy.v2"),
                    )
                ),
            ]
        )


# ===========================================================================
# 6. NEAR_BEFORE window, ordering and caps
# ===========================================================================


T24H = "2026-01-02T00:00:00Z"
T24H1S = "2026-01-02T00:00:01Z"
T24H_END = "2026-01-02T00:00:05Z"


def _timed(
    graph,
    *,
    start: str | None,
    end: str | None,
    path: str | None = None,
    **kwargs,
):
    files = kwargs.pop("files", None)
    if files is None:
        files = (_file_binding(graph, path or "src/a/app.py"),)
    return _session(
        graph,
        started_at=start,
        ended_at=end,
        files=files,
        **kwargs,
    )


def test_near_before_24h_inclusive_vs_exceeded():
    source_graph = _receipt_phase1(source_ref=_sha("s1"))
    target_graph = _receipt_phase1(source_ref=_sha("s2"))
    source = _timed(source_graph, start=TS0, end=TS0)
    inside = _timed(target_graph, start=T24H, end=T24H_END)
    result = _build([source, inside])
    near = _edges(result, "RG_NEAR_BEFORE")
    assert len(near) == 1
    assert near[0].props["gap_seconds"] == 24 * 60 * 60
    assert near[0].props["window"] == 24 * 60 * 60

    outside = _timed(target_graph, start=T24H1S, end=T24H_END)
    result = _build([source, outside])
    assert not _edges(result, "RG_NEAR_BEFORE")


def test_near_before_excludes_overlap_and_missing_timezone():
    source_graph = _receipt_phase1(source_ref=_sha("s1"))
    target_graph = _receipt_phase1(source_ref=_sha("s2"))
    source = _timed(source_graph, start=TS0, end=TS2)
    overlapping = _timed(target_graph, start=TS1, end=TS5)
    assert not _edges(_build([source, overlapping]), "RG_NEAR_BEFORE")

    naive = _timed(
        target_graph,
        start="2026-01-01T03:00:00",
        end="2026-01-01T04:00:00",
    )
    result = _build([source, naive])
    assert not _edges(result, "RG_NEAR_BEFORE")
    assert any(
        item.reason_code == "unknown_session_time" for item in result.omissions
    )


def _stable_key(session_input: Phase2SessionInput) -> str:
    graph = session_input.phase1
    return graph.node_map()[graph.session_node_id].natural_key


def test_near_before_tie_uses_stable_session_key():
    source_graph = _receipt_phase1(source_ref=_sha("s1"))
    target_graph_a = _receipt_phase1(source_ref=_sha("s2"))
    target_graph_b = _receipt_phase1(source_ref=_sha("s3"))
    source = _timed(source_graph, start=TS0, end=TS0)
    first = _timed(target_graph_a, start=TS2, end=TS3)
    second = _timed(target_graph_b, start=TS2, end=TS3)
    result = _build([source, first, second])
    near = _edges(result, "RG_NEAR_BEFORE")
    assert len(near) == 1
    expected = min(
        (first, second),
        key=lambda item: (_stable_key(item), item.phase1.session_node_id),
    )
    assert near[0].dst_id == expected.phase1.session_node_id


def test_near_before_zero_length_pair_has_one_direction():
    graph_a = _receipt_phase1(source_ref=_sha("s1"))
    graph_b = _receipt_phase1(source_ref=_sha("s2"))
    first = _timed(graph_a, start=TS0, end=TS0)
    second = _timed(graph_b, start=TS0, end=TS0)
    result = _build([first, second])
    near = _edges(result, "RG_NEAR_BEFORE")
    assert len(near) == 1
    stable = {
        item.phase1.session_node_id: _stable_key(item)
        for item in (first, second)
    }
    assert stable[near[0].src_id] < stable[near[0].dst_id]


def test_near_before_merges_axes_and_caps_distinct_targets():
    source_graph = _receipt_phase1(with_mention=True, source_ref=_sha("s1"))
    source = _timed(
        source_graph,
        start=TS0,
        end=TS0,
        module_dictionary=ModuleDictionary(
            repo_ref="repo:demo",
            mapping_version="module-dict.v1",
            manifest_ref=_sha("module-manifest"),
            segments=(ModuleSegment("shared-module", "src/a"),),
        ),
        features=(_feature(source_graph, feature_key="feature:shared"),),
        entities=(
            EntityBinding(
                phase1_node_id=_entity_id(source_graph),
                entity_kind="package",
                namespace="pypi",
                identifier="demo-pkg",
                casefold=True,
                source_evidence=_sha("source-entity"),
            ),
        ),
    )
    file_only_graph = _receipt_phase1(source_ref=_sha("s2"))
    file_only = _timed(file_only_graph, start=TS2, end=TS3)

    module_graph = _receipt_phase1(
        source_ref=_sha("s3"), file_path="src/b/app.py"
    )
    module_only = _timed(
        module_graph,
        start=TS2,
        end=TS3,
        path="src/b/app.py",
        module_dictionary=ModuleDictionary(
            repo_ref="repo:demo",
            mapping_version="module-dict.v1",
            manifest_ref=_sha("module-manifest"),
            segments=(ModuleSegment("shared-module", "src/b"),),
        ),
    )

    feature_graph = _receipt_phase1(
        source_ref=_sha("s4"), file_path="src/c/app.py"
    )
    feature_only = _timed(
        feature_graph,
        start=TS2,
        end=TS3,
        path="src/c/app.py",
        features=(_feature(feature_graph, feature_key="feature:shared"),),
    )

    entity_graph = _receipt_phase1(
        with_mention=True, source_ref=_sha("s5"), file_path="src/d/app.py"
    )
    entity_only = _timed(
        entity_graph,
        start=TS2,
        end=TS3,
        path="src/d/app.py",
        entities=(
            EntityBinding(
                phase1_node_id=_entity_id(entity_graph),
                entity_kind="package",
                namespace="pypi",
                identifier="demo-pkg",
                casefold=True,
                source_evidence=_sha("target-entity"),
            ),
        ),
    )

    result = _build([source, file_only, module_only, feature_only, entity_only])
    near = _edges(result, "RG_NEAR_BEFORE")
    assert len(near) == 3
    assert all(edge.src_id == source.phase1.session_node_id for edge in near)


def test_near_before_merges_multiple_axes_for_one_pair():
    graph_a = _receipt_phase1(with_mention=True, source_ref=_sha("s1"))
    graph_b = _receipt_phase1(with_mention=True, source_ref=_sha("s2"))
    source = _timed(
        graph_a,
        start=TS0,
        end=TS0,
        entities=(
            EntityBinding(
                phase1_node_id=_entity_id(graph_a),
                entity_kind="package",
                namespace="pypi",
                identifier="demo-pkg",
                casefold=True,
                source_evidence=_sha("source-entity"),
            ),
        ),
    )
    target = _timed(
        graph_b,
        start=TS2,
        end=TS3,
        entities=(
            EntityBinding(
                phase1_node_id=_entity_id(graph_b),
                entity_kind="package",
                namespace="pypi",
                identifier="demo-pkg",
                casefold=True,
                source_evidence=_sha("target-entity"),
            ),
        ),
    )
    result = _build([source, target])
    near = _edges(result, "RG_NEAR_BEFORE")
    assert len(near) == 1
    assert near[0].props["axis"] == ["entity", "file"]


# ===========================================================================
# 7. Duplicate identity is a verified proof, never a prefix guess
# ===========================================================================


def _duplicate_input(
    graph,
    *,
    capture_time: str | None,
    fingerprint: str = EVENT_FP,
    capture: str = CAPTURE_REF,
    alias: str = ALIAS_REF,
) -> Phase2SessionInput:
    return _session(
        graph,
        duplicate=DuplicateProof(
            capture_ref=capture,
            source_alias_ref=alias,
            event_fingerprint=fingerprint,
            capture_first_seen_at=capture_time,
        ),
    )


def test_duplicate_requires_capture_and_full_event_sequence():
    graph_a = _receipt_phase1(source_ref=_sha("s1"))
    graph_b = _receipt_phase1(source_ref=_sha("s2"))
    later = _duplicate_input(graph_a, capture_time=TS2)
    earlier = _duplicate_input(graph_b, capture_time=TS1)
    result = _build([later, earlier])
    duplicate_edges = _edges(result, "RG_DUPLICATE_OF")
    assert len(duplicate_edges) == 1
    assert duplicate_edges[0].src_id == later.phase1.session_node_id
    assert duplicate_edges[0].dst_id == earlier.phase1.session_node_id
    assert duplicate_edges[0].props["reason"] == "verified_capture_and_event_sequence"
    assert not any(
        edge.src_id == duplicate_edges[0].dst_id for edge in duplicate_edges
    )


def test_partial_prefix_or_conflicting_proof_does_not_group():
    graph_a = _receipt_phase1(source_ref=_sha("s1"))
    graph_b = _receipt_phase1(source_ref=_sha("s2"))
    graph_c = _receipt_phase1(source_ref=_sha("s3"))
    full = _duplicate_input(graph_a, capture_time=TS1)
    prefix = _duplicate_input(
        graph_b, capture_time=TS1, fingerprint=_sha("event-prefix")
    )
    other_capture = _duplicate_input(
        graph_c, capture_time=TS1, capture=_sha("other-capture")
    )
    assert not _edges(_build([full, prefix]), "RG_DUPLICATE_OF")
    assert not _edges(_build([full, other_capture]), "RG_DUPLICATE_OF")


def test_same_session_replay_is_one_input_not_a_duplicate():
    graph = _receipt_phase1()
    session = _duplicate_input(graph, capture_time=TS1)
    result = _build([session, session])
    assert len(result.phase1_inputs) == 1
    assert not _edges(result, "RG_DUPLICATE_OF")


def test_duplicate_sources_are_excluded_from_time_linking():
    graph_a = _receipt_phase1(source_ref=_sha("s1"))
    graph_b = _receipt_phase1(source_ref=_sha("s2"))
    graph_c = _receipt_phase1(source_ref=_sha("s3"))
    later = _timed(
        graph_a,
        start=TS2,
        end=TS3,
        duplicate=DuplicateProof(
            capture_ref=CAPTURE_REF,
            source_alias_ref=ALIAS_REF,
            event_fingerprint=EVENT_FP,
            capture_first_seen_at=TS2,
        ),
    )
    earlier = _timed(
        graph_b,
        start=TS0,
        end=TS0,
        duplicate=DuplicateProof(
            capture_ref=CAPTURE_REF,
            source_alias_ref=ALIAS_REF,
            event_fingerprint=EVENT_FP,
            capture_first_seen_at=TS1,
        ),
    )
    neighbor = _timed(graph_c, start=TS4, end=TS5)
    result = _build([later, earlier, neighbor])
    near = _edges(result, "RG_NEAR_BEFORE")
    assert near
    assert later.phase1.session_node_id not in {
        endpoint for edge in near for endpoint in (edge.src_id, edge.dst_id)
    }


# ===========================================================================
# 8. Decision succession, supersession and continuation
# ===========================================================================


def _decision_link(
    source: str,
    target_ref: str,
    *,
    kind: str = "carries_forward",
    approved: bool = False,
    effective_at: str | None = None,
    scope: str = "",
    recorded_at: str | None = None,
) -> DecisionLink:
    return DecisionLink(
        source_decision_node_id=source,
        target_decision_ref=target_ref,
        link_kind=kind,
        link_ref=_sha(f"link:{source}:{target_ref}:{kind}"),
        recorded_at=recorded_at,
        approved=approved,
        effective_at=effective_at,
        supersede_scope=scope,
    )


def test_carries_forward_and_continues_aggregation():
    graph_a = _receipt_phase1(observed_at=TS1, source_ref=_sha("s1"))
    graph_b = _receipt_phase1(observed_at=TS2, source_ref=_sha("s2"))
    decision_a = _decision_id(graph_a)
    decision_b = _decision_id(graph_b)
    a = _session(graph_a, decision_refs={decision_a: "decision:ext:a"})
    b = _session(
        graph_b,
        decision_refs={decision_b: "decision:ext:b"},
        decision_links=(
            _decision_link(
                decision_b, "decision:ext:a", recorded_at=TS2
            ),
        ),
    )
    result = _build([a, b])
    carries = _edges(result, "RG_CARRIES_FORWARD")
    assert len(carries) == 1
    assert (carries[0].src_id, carries[0].dst_id) == (decision_b, decision_a)
    continues = _edges(result, "RG_CONTINUES")
    assert len(continues) == 1
    assert continues[0].src_id == b.phase1.session_node_id
    assert continues[0].dst_id == a.phase1.session_node_id
    assert continues[0].props["mode"] == "carries_forward"
    assert continues[0].props["count"] == 1


def test_ambiguous_or_later_decision_target_is_not_linked():
    graph_a1 = _receipt_phase1(observed_at=TS1, source_ref=_sha("s1"))
    graph_a2 = _receipt_phase1(observed_at=TS1, source_ref=_sha("s2"))
    graph_b = _receipt_phase1(observed_at=TS2, source_ref=_sha("s3"))
    a1 = _session(
        graph_a1, decision_refs={_decision_id(graph_a1): "decision:ext:shared"}
    )
    a2 = _session(
        graph_a2, decision_refs={_decision_id(graph_a2): "decision:ext:shared"}
    )
    ambiguous = _session(
        graph_b,
        decision_links=(
            _decision_link(
                _decision_id(graph_b), "decision:ext:shared", recorded_at=TS2
            ),
        ),
    )
    result = _build([a1, a2, ambiguous])
    assert not _edges(result, "RG_CARRIES_FORWARD")
    assert any(
        item.reason_code == "ambiguous_decision_target" for item in result.omissions
    )

    later_graph = _receipt_phase1(observed_at=TS6, source_ref=_sha("s4"))
    later = _session(
        later_graph, decision_refs={_decision_id(later_graph): "decision:ext:later"}
    )
    source = _session(
        graph_b,
        decision_links=(
            _decision_link(
                _decision_id(graph_b), "decision:ext:later", recorded_at=TS2
            ),
        ),
    )
    result = _build([later, source])
    assert not _edges(result, "RG_CARRIES_FORWARD")
    assert any(
        item.reason_code == "decision_order_unproven" for item in result.omissions
    )


def test_long_gap_carries_forward_has_no_24h_limit():
    graph_a = _receipt_phase1(observed_at=TS1, source_ref=_sha("s1"))
    graph_b = _receipt_phase1(
        observed_at="2027-06-01T00:00:00Z", source_ref=_sha("s2")
    )
    decision_a = _decision_id(graph_a)
    decision_b = _decision_id(graph_b)
    a = _session(graph_a, decision_refs={decision_a: "decision:ext:a"})
    b = _session(
        graph_b,
        decision_refs={decision_b: "decision:ext:b"},
        decision_links=(
            _decision_link(decision_b, "decision:ext:a", recorded_at="2027-06-01T00:00:00Z"),
        ),
    )
    result = _build([a, b])
    assert len(_edges(result, "RG_CARRIES_FORWARD")) == 1


def test_supersedes_requires_approval_effective_time_and_nonterminal_target():
    graph_a = _receipt_phase1(observed_at=TS1, source_ref=_sha("s1"))
    graph_b = _receipt_phase1(observed_at=TS2, source_ref=_sha("s2"))
    decision_a = _decision_id(graph_a)
    decision_b = _decision_id(graph_b)
    a = _session(graph_a, decision_refs={decision_a: "decision:ext:a"})
    approved = _session(
        graph_b,
        decision_refs={decision_b: "decision:ext:b"},
        decision_links=(
            _decision_link(
                decision_b,
                "decision:ext:a",
                kind="supersedes",
                approved=True,
                effective_at=TS3,
                scope="repo:demo",
            ),
        ),
    )
    result = _build([a, approved])
    supersedes = _edges(result, "RG_SUPERSEDES")
    assert len(supersedes) == 1
    assert supersedes[0].props["scope"] == "repo:demo"

    unapproved = replace(approved, decision_links=(
        _decision_link(
            decision_b,
            "decision:ext:a",
            kind="supersedes",
            approved=False,
            effective_at=TS3,
            scope="repo:demo",
        ),
    ))
    with pytest.raises(RelationshipGraphValidationError):
        _build([a, unapproved])

    terminal_graph = _receipt_phase1(
        observed_at=TS1, decision_status="superseded", source_ref=_sha("s3")
    )
    terminal_decision = _decision_id(terminal_graph)
    terminal = _session(
        terminal_graph, decision_refs={terminal_decision: "decision:ext:terminal"}
    )
    wrong = replace(approved, decision_links=(
        _decision_link(
            decision_b,
            "decision:ext:terminal",
            kind="supersedes",
            approved=True,
            effective_at=TS3,
            scope="repo:demo",
        ),
    ))
    with pytest.raises(RelationshipGraphValidationError):
        _build([terminal, wrong])


def test_continues_mode_is_aggregated_per_session_pair():
    graph_a = _receipt_phase1(observed_at=TS1, source_ref=_sha("s1"))
    graph_b = _receipt_phase1(observed_at=TS2, source_ref=_sha("s2"))
    extra_decision = RgNode(
        label="RgDecision",
        project=graph_b.project,
        version_key=graph_b.version_key,
        natural_key=serialize_natural_key("decision", _sha("decision-extra")),
        props=_node_props(
            _utc(TS3),
            extra={"status": "approved", "decision_ref": _sha("decision-extra")},
        ),
    )
    extra_edge = RgEdge(
        src_id=graph_b.session_node_id,
        rel_type="RG_HAS_DECISION",
        dst_id=extra_decision.node_id,
        project=graph_b.project,
        version_key=graph_b.version_key,
        props=_edge_props(
            "RG_HAS_DECISION", TS3, extra={"status": "approved"}
        ),
    )
    base_decision = _decision_id(graph_b)
    graph_b = replace(
        graph_b,
        nodes=tuple((*graph_b.nodes, extra_decision)),
        edges=tuple((*graph_b.edges, extra_edge)),
    )
    decision_a = _decision_id(graph_a)
    decisions_b = sorted(
        node.node_id for node in graph_b.nodes if node.label == "RgDecision"
    )
    assert len(decisions_b) == 2
    extra_decision_id = next(
        item for item in decisions_b if item != base_decision
    )
    a = _session(graph_a, decision_refs={decision_a: "decision:ext:a"})
    b = _session(
        graph_b,
        decision_refs={
            base_decision: "decision:ext:b1",
            extra_decision_id: "decision:ext:b2",
        },
        decision_links=(
            _decision_link(base_decision, "decision:ext:a", recorded_at=TS2),
            _decision_link(
                extra_decision_id,
                "decision:ext:a",
                kind="supersedes",
                approved=True,
                effective_at=TS4,
                recorded_at=TS3,
                scope="repo:demo",
            ),
        ),
    )
    result = _build([a, b])
    continues = _edges(result, "RG_CONTINUES")
    assert len(continues) == 1
    assert continues[0].props["mode"] == "mixed"
    assert continues[0].props["count"] == 2


# ===========================================================================
# 9. Scope, metadata and graph tampering rejection
# ===========================================================================


def test_project_and_version_mixing_rejected():
    project_graph = _receipt_phase1()
    other_project_graph = _phase1(
        project=OTHER_PROJECT, version=OTHER_VERSION, source_ref=_sha("other")
    )
    with pytest.raises(RelationshipGraphValidationError):
        _build([_session(project_graph), _session(other_project_graph)])

    other_version_graph = _phase1(
        project=PROJECT, version=OTHER_VERSION, source_ref=_sha("other-version")
    )
    with pytest.raises(RelationshipGraphValidationError):
        _build([_session(project_graph), _session(other_version_graph)])

    with pytest.raises(RelationshipGraphValidationError):
        _build(
            [_session(project_graph)],
            scope=ProjectScope(
                project=OTHER_PROJECT,
                attribution_kind="registered_repository",
                attribution_ref=PROJECT_REF,
            ),
        )


def test_conflicting_metadata_for_same_session_rejected():
    graph = _receipt_phase1()
    first = _session(
        graph,
        agent=AgentIdentity("anthropic.workspace", AGENT_REF, "primary"),
    )
    second = _session(
        graph,
        agent=AgentIdentity("anthropic.workspace", _sha("other-agent"), "primary"),
    )
    with pytest.raises(RelationshipGraphValidationError):
        _build([first, second])
    assert len(_build([first, first]).phase1_inputs) == 1


def test_inferred_self_endpoint_and_node_tampering_rejected():
    graph = _receipt_phase1()
    valid = _build(
        [_session(graph, files=(_file_binding(graph, "src/a/app.py"),))]
    )
    edge = valid.edges[0]

    with pytest.raises(RelationshipGraphValidationError):
        validate_phase2_graph(
            replace(valid, edges=(replace(edge, rel_type="RG_POSSIBLE_ALIAS"),))
        )

    inferred_props = dict(edge.props)
    inferred_props["basis"] = "inferred"
    with pytest.raises(RelationshipGraphValidationError):
        validate_phase2_graph(
            replace(valid, edges=(replace(edge, props=inferred_props),))
        )

    with pytest.raises(RelationshipGraphValidationError):
        validate_phase2_graph(
            replace(valid, edges=(replace(edge, dst_id=edge.src_id),))
        )

    with pytest.raises(RelationshipGraphValidationError):
        validate_phase2_graph(
            replace(valid, edges=(replace(edge, dst_id=_sha("missing")),))
        )

    node = valid.nodes[0]
    with pytest.raises(RelationshipGraphValidationError):
        validate_phase2_graph(
            replace(valid, nodes=(replace(node, node_id=_sha("tampered")),))
        )


def test_phase2_contract_sets_are_separate_and_observed_only():
    assert RG_PHASE2_NODE_LABELS == (
        "RgProject",
        "RgAgent",
        "RgFile",
        "RgModule",
        "RgFeature",
        "RgEntity",
    )
    assert RG_PHASE2_EDGE_TYPES == (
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
    assert not any(
        rel_type.startswith("RG_POSSIBLE_") for rel_type in RG_PHASE2_EDGE_TYPES
    )
    assert set(PHASE2_EDGE_ENDPOINT_CONTRACTS) == set(RG_PHASE2_EDGE_TYPES)
    assert RG_PHASE2_READ_RELATIONS == (
        "SAME_PROJECT",
        "SHARES_FILE",
        "SHARES_MODULE",
        "SHARES_ENTITY",
        "DIFFERENT_FEATURE",
    )


# ===========================================================================
# 10. Determinism and scoped comparison read
# ===========================================================================


def test_input_order_shuffle_is_deterministic():
    graph_a = _receipt_phase1(source_ref=_sha("s1"))
    graph_b = _receipt_phase1(observed_at=TS2, source_ref=_sha("s2"))
    first = _timed(graph_a, start=TS0, end=TS0)
    second = _timed(graph_b, start=TS2, end=TS3)
    forward = _build([first, second])
    backward = _build([second, first])
    assert forward.nodes == backward.nodes
    assert forward.edges == backward.edges
    assert forward.phase1_inputs == backward.phase1_inputs
    assert forward.omissions == backward.omissions


def test_scoped_read_comparison_includes_constituent_paths():
    graph_a = _receipt_phase1(source_ref=_sha("s1"))
    graph_b = _receipt_phase1(source_ref=_sha("s2"))
    first = _timed(
        graph_a,
        start=TS0,
        end=TS0,
        features=(_feature(graph_a, feature_key="feature:a"),),
    )
    second = _timed(
        graph_b,
        start=TS2,
        end=TS3,
        features=(_feature(graph_b, feature_key="feature:b"),),
    )
    graph = _build([first, second])
    detail = compare_representative_sessions(
        graph,
        first.phase1.session_node_id,
        second.phase1.session_node_id,
    )
    assert detail["same_project"] is True
    assert detail["shares_file"]["shared"]
    assert detail["shares_file"]["left_paths"]
    assert detail["shares_file"]["right_paths"]
    assert detail["different_feature"]["different"] is True


def test_scoped_read_rejects_duplicate_sources():
    graph_a = _receipt_phase1(source_ref=_sha("s1"))
    graph_b = _receipt_phase1(source_ref=_sha("s2"))
    proof = DuplicateProof(
        capture_ref=CAPTURE_REF,
        source_alias_ref=ALIAS_REF,
        event_fingerprint=EVENT_FP,
    )
    representative = _timed(
        graph_a,
        start=TS0,
        end=TS0,
        duplicate=replace(proof, capture_first_seen_at=TS0),
    )
    duplicate = _timed(
        graph_b,
        start=TS1,
        end=TS2,
        duplicate=replace(proof, capture_first_seen_at=TS1),
    )
    graph = _build([representative, duplicate])
    with pytest.raises(RelationshipGraphValidationError):
        compare_representative_sessions(
            graph,
            duplicate.phase1.session_node_id,
            representative.phase1.session_node_id,
        )


# ===========================================================================
# 11. PostgreSQL write path against a strict in-memory fake
# ===========================================================================


class _FakeState:
    def __init__(self) -> None:
        self.nodes: dict[str, dict] = {}
        self.edges: dict[tuple, dict] = {}
        self.edge_seq = 0
        self.journal: list[tuple] = []


class _FakeConnection:
    def __init__(self) -> None:
        self.state = _FakeState()
        self.commits = 0
        self.rollbacks = 0
        self.closes = 0
        self.ops: list[str] = []

    def cursor(self):
        return _FakeCursor(self)

    def commit(self) -> None:
        self.commits += 1
        self.state.journal.clear()

    def rollback(self) -> None:
        self.rollbacks += 1
        for kind, key, previous in reversed(self.state.journal):
            target = self.state.nodes if kind == "node" else self.state.edges
            if previous is None:
                target.pop(key, None)
            else:
                target[key] = previous
        self.state.journal.clear()

    def close(self) -> None:
        self.closes += 1


class _FakeCursor:
    def __init__(self, conn: _FakeConnection) -> None:
        self._conn = conn
        self._rows: list[dict] = []

    def __enter__(self):
        return self

    def __exit__(self, *exc) -> bool:
        return False

    def execute(self, sql: str, params=None) -> None:
        text = " ".join(sql.split()).upper()
        if "INSERT INTO GRAPH_NODES" in text and "UNNEST" in text:
            self._conn.ops.append("nodes")
            node_ids, labels, projects, versions, content_hashes, props_texts = params
            returned: list[dict] = []
            for row in zip(
                node_ids,
                labels,
                projects,
                versions,
                content_hashes,
                props_texts,
            ):
                node_id, label, project, version, content_hash, props_text = row
                existing = self._conn.state.nodes.get(str(node_id))
                if existing is not None and (
                    existing["label"],
                    existing["project"],
                    existing["version_key"],
                ) != (label, project, version):
                    continue
                previous = dict(existing) if existing is not None else None
                self._conn.state.journal.append(("node", str(node_id), previous))
                self._conn.state.nodes[str(node_id)] = {
                    "node_id": str(node_id),
                    "label": label,
                    "project": project,
                    "version_key": version,
                    "content_hash": content_hash,
                    "props": json.loads(props_text),
                }
                returned.append({"node_id": str(node_id)})
            self._rows = returned
            return
        raise AssertionError("unexpected SQL in fake")

    def executemany(self, sql: str, params) -> None:
        text = " ".join(sql.split()).upper()
        if "INSERT INTO GRAPH_EDGES" not in text:
            raise AssertionError("unexpected SQL in fake")
        self._conn.ops.append("edges")
        for row in params:
            src_id, dst_id, rel_type, project, version_key, props_text = row
            for endpoint in (src_id, dst_id):
                node = self._conn.state.nodes.get(str(endpoint))
                if (
                    node is None
                    or node["project"] != project
                    or node["version_key"] != version_key
                ):
                    raise RuntimeError("foreign key violation")
            key = (src_id, rel_type, dst_id, project, version_key)
            previous = (
                dict(self._conn.state.edges[key])
                if key in self._conn.state.edges
                else None
            )
            self._conn.state.journal.append(("edge", key, previous))
            if previous is None:
                self._conn.state.edge_seq += 1
                edge_id = self._conn.state.edge_seq
            else:
                edge_id = previous["edge_id"]
            self._conn.state.edges[key] = {
                "edge_id": edge_id,
                "props": json.loads(props_text),
            }

    def fetchall(self) -> list[dict]:
        return list(self._rows)


def _fake_store(monkeypatch, conn: _FakeConnection, *, dsn: bool) -> PgGraphStore:
    if dsn:
        monkeypatch.setattr(PgGraphStore, "_open_connection", lambda self: conn)
        return PgGraphStore(dsn="postgresql://fake")
    return PgGraphStore(connection=conn)


def _writer_fixture():
    graph = _receipt_phase1()
    phase2 = _build(
        [_session(graph, files=(_file_binding(graph, "src/a/app.py"),))]
    )
    return graph, phase2


def test_pg_writer_writes_nodes_then_edges_and_replays_idempotently(monkeypatch):
    graph, phase2 = _writer_fixture()
    conn = _FakeConnection()
    store = _fake_store(monkeypatch, conn, dsn=True)
    store.upsert_nodes_batch([node.to_row() for node in graph.nodes])
    conn.ops.clear()
    pi_store = PgPiStore(graph=store)

    first = pi_store.write_phase2_relationship_graph(phase2)
    assert first.nodes_written == len(phase2.nodes)
    assert first.edges_written == len(phase2.edges)
    assert conn.ops == ["nodes", "edges"]

    nodes_before = dict(conn.state.nodes)
    edges_before = dict(conn.state.edges)
    sequence_before = conn.state.edge_seq
    second = pi_store.write_phase2_relationship_graph(phase2)
    assert second == first
    assert conn.state.nodes == nodes_before
    assert conn.state.edges == edges_before
    assert conn.state.edge_seq == sequence_before


def test_pg_writer_caller_owned_connection_opens_no_transaction(monkeypatch):
    graph, phase2 = _writer_fixture()
    conn = _FakeConnection()
    store = _fake_store(monkeypatch, conn, dsn=False)
    store.upsert_nodes_batch([node.to_row() for node in graph.nodes])
    commits = conn.commits
    rollbacks = conn.rollbacks

    PgPiStore(graph=store).write_phase2_relationship_graph(phase2, conn=conn)
    assert conn.commits == commits
    assert conn.rollbacks == rollbacks


def test_pg_writer_missing_endpoint_rolls_back_nodes(monkeypatch):
    _graph, phase2 = _writer_fixture()
    conn = _FakeConnection()
    store = _fake_store(monkeypatch, conn, dsn=True)
    with pytest.raises(GraphStoreError):
        PgPiStore(graph=store).write_phase2_relationship_graph(phase2)
    assert conn.state.nodes == {}
    assert conn.state.edges == {}
    assert conn.rollbacks >= 1


def test_pg_writer_rejects_phase1_label_collision(monkeypatch):
    graph, phase2 = _writer_fixture()
    conn = _FakeConnection()
    store = _fake_store(monkeypatch, conn, dsn=True)
    store.upsert_nodes_batch([node.to_row() for node in graph.nodes])
    bad_node = replace(
        phase2.nodes[0],
        label="RgSession",
    )
    bad = replace(phase2, nodes=(bad_node, *phase2.nodes[1:]))
    with pytest.raises(RelationshipGraphValidationError):
        PgPiStore(graph=store).write_phase2_relationship_graph(bad)


# ===========================================================================
# 12. Correctness blockers
# ===========================================================================


def test_module_mapping_shared_across_adopted_revisions():
    graph_a = _receipt_phase1(revision="rev-a", source_ref=_sha("s1"))
    graph_b = _receipt_phase1(revision="rev-b", source_ref=_sha("s2"))
    dictionary = ModuleDictionary(
        repo_ref="repo:demo",
        mapping_version="module-dict.v1",
        manifest_ref=_sha("module-manifest"),
        segments=(ModuleSegment("shared", "src/a"),),
    )
    first = _session(
        graph_a,
        revision="rev-a",
        files=(_file_binding(graph_a, "src/a/app.py"),),
        module_dictionary=dictionary,
    )
    second = _session(
        graph_b,
        revision="rev-b",
        files=(_file_binding(graph_b, "src/a/app.py"),),
        module_dictionary=dictionary,
    )
    result = _build([first, second])
    modules = _edges(result, "RG_IN_MODULE")
    assert len(modules) == 1
    assert modules[0].props["source_revision"] == "module-dict.v1"
    touched = _edges(result, "RG_TOUCHED")
    assert len(touched) == 2
    assert {edge.props["source_revision"] for edge in touched} == {
        "rev-a",
        "rev-b",
    }


def test_conflicting_module_mapping_for_same_file_rejected():
    graph_a = _receipt_phase1(source_ref=_sha("s1"))
    graph_b = _receipt_phase1(source_ref=_sha("s2"))
    left = ModuleDictionary(
        repo_ref="repo:demo",
        mapping_version="module-dict.v1",
        manifest_ref=_sha("module-manifest"),
        segments=(ModuleSegment("left", "src/a"),),
    )
    right = ModuleDictionary(
        repo_ref="repo:demo",
        mapping_version="module-dict.v1",
        manifest_ref=_sha("module-manifest"),
        segments=(ModuleSegment("right", "src/a"),),
    )
    with pytest.raises(RelationshipGraphValidationError):
        _build(
            [
                _session(
                    graph_a,
                    files=(_file_binding(graph_a, "src/a/app.py"),),
                    module_dictionary=left,
                ),
                _session(
                    graph_b,
                    files=(_file_binding(graph_b, "src/a/app.py"),),
                    module_dictionary=right,
                ),
            ]
        )


def test_duplicate_phase1_file_binding_rejected():
    graph = _receipt_phase1()
    with pytest.raises(RelationshipGraphValidationError):
        _build(
            [
                _session(
                    graph,
                    files=(
                        _file_binding(graph, "src/a/app.py", repo="repo:one"),
                        _file_binding(graph, "src/a/app.py", repo="repo:two"),
                    ),
                )
            ]
        )


def test_case_insensitive_policy_canonicalizes_phase1_path():
    upper_graph = _receipt_phase1(
        source_ref=_sha("s1"), file_path="SRC/App.py"
    )
    lower_graph = _receipt_phase1(
        source_ref=_sha("s2"), file_path="src/app.py"
    )
    upper = _session(
        upper_graph,
        files=(
            replace(
                _file_binding(upper_graph, "SRC/App.py"),
                case_sensitive=False,
            ),
        ),
    )
    lower = _session(
        lower_graph,
        files=(
            replace(
                _file_binding(lower_graph, "src/app.py"),
                case_sensitive=False,
            ),
        ),
    )
    result = _build([upper, lower])
    assert len({edge.dst_id for edge in _edges(result, "RG_TOUCHED")}) == 1


def test_near_before_excludes_24h_plus_microsecond():
    source_graph = _receipt_phase1(source_ref=_sha("s1"))
    target_graph = _receipt_phase1(source_ref=_sha("s2"))
    source = _timed(source_graph, start=TS0, end=TS0)
    target = _timed(
        target_graph,
        start="2026-01-02T00:00:00.000001Z",
        end=T24H_END,
    )
    assert not _edges(_build([source, target]), "RG_NEAR_BEFORE")


def test_near_before_orders_subsecond_successors():
    source_graph = _receipt_phase1(source_ref=_sha("s1"))
    earlier_graph = _receipt_phase1(source_ref=_sha("s2"))
    later_graph = _receipt_phase1(source_ref=_sha("s3"))
    source = _timed(source_graph, start=TS0, end=TS0)
    earlier = _timed(
        earlier_graph, start="2026-01-01T00:00:02.100000Z", end=TS3
    )
    later = _timed(
        later_graph, start="2026-01-01T00:00:02.900000Z", end=TS4
    )
    near = _edges(_build([source, earlier, later]), "RG_NEAR_BEFORE")
    assert len(near) == 1
    assert near[0].dst_id == earlier.phase1.session_node_id
    assert near[0].props["gap_seconds"] == pytest.approx(2.1)


def test_near_before_gap_schema_rejects_bool_and_out_of_window():
    source_graph = _receipt_phase1(source_ref=_sha("s1"))
    target_graph = _receipt_phase1(source_ref=_sha("s2"))
    graph = _build(
        [
            _timed(source_graph, start=TS0, end=TS0),
            _timed(target_graph, start=TS2, end=TS3),
        ]
    )
    near = _edges(graph, "RG_NEAR_BEFORE")[0]
    for bad_gap in (True, 86400.000001, float("nan")):
        props = {**near.props, "gap_seconds": bad_gap}
        tampered = replace(
            graph,
            edges=tuple(
                replace(edge, props=props) if edge is near else edge
                for edge in graph.edges
            ),
        )
        with pytest.raises(RelationshipGraphValidationError):
            validate_phase2_graph(tampered)


def test_truncated_edge_cannot_claim_complete_evidence():
    from agent_knowledge.relationship_graph.phase2 import _phase2_edge

    forced = _phase2_edge(
        "sha256:" + "1" * 64,
        "RG_TOUCHED",
        "sha256:" + "2" * 64,
        project=PROJECT,
        version_key=VERSION,
        rule_id="rg.touched.v1",
        evidence=[_sha(f"e{index}") for index in range(9)],
        observed_at=None,
        source_revision=REV,
        extra={
            "count": 9,
            "first_at": None,
            "last_at": None,
            "evidence_complete": True,
        },
    )
    assert forced.props["truncated"] is True
    assert forced.props["evidence_complete"] is False

    graph = _receipt_phase1()
    valid = _build(
        [_session(graph, files=(_file_binding(graph, "src/a/app.py"),))]
    )
    edge = next(item for item in valid.edges if item.rel_type == "RG_TOUCHED")
    props = dict(edge.props)
    props.update(
        {
            "truncated": True,
            "evidence_count": len(props["evidence"]) + 1,
            "overflow_evidence_ref": _sha("overflow"),
            "evidence_complete": True,
        }
    )
    with pytest.raises(RelationshipGraphValidationError):
        validate_phase2_graph(
            replace(
                valid,
                edges=tuple(
                    replace(item, props=props) if item is edge else item
                    for item in valid.edges
                ),
            )
        )


def test_supersedes_requires_approved_source_and_forward_timestamps():
    graph_a = _receipt_phase1(observed_at=TS1, source_ref=_sha("s1"))
    graph_b = _receipt_phase1(observed_at=TS2, source_ref=_sha("s2"))
    decision_a = _decision_id(graph_a)
    decision_b = _decision_id(graph_b)
    a = _session(graph_a, decision_refs={decision_a: "decision:ext:a"})

    def link(**overrides) -> DecisionLink:
        values = {
            "source_decision_node_id": decision_b,
            "target_decision_ref": "decision:ext:a",
            "link_kind": "supersedes",
            "link_ref": _sha("supersede-link"),
            "approved": True,
            "effective_at": TS3,
            "supersede_scope": "repo:demo",
            "recorded_at": TS2,
        }
        values.update(overrides)
        return DecisionLink(**values)

    accepted = _session(
        graph_b,
        decision_refs={decision_b: "decision:ext:b"},
        decision_links=(link(),),
    )
    assert len(_edges(_build([a, accepted]), "RG_SUPERSEDES")) == 1

    for backdated in (link(effective_at=TS0), link(recorded_at=TS0)):
        rejected = replace(accepted, decision_links=(backdated,))
        assert not _edges(_build([a, rejected]), "RG_SUPERSEDES")

    unapproved_graph = _receipt_phase1(
        observed_at=TS2, decision_status="proposed", source_ref=_sha("s3")
    )
    unapproved_decision = _decision_id(unapproved_graph)
    unapproved = _session(
        unapproved_graph,
        decision_refs={unapproved_decision: "decision:ext:c"},
        decision_links=(link(source_decision_node_id=unapproved_decision),),
    )
    assert not _edges(_build([a, unapproved]), "RG_SUPERSEDES")


def test_continues_path_includes_both_attribution_edges():
    graph_a = _receipt_phase1(observed_at=TS1, source_ref=_sha("s1"))
    graph_b = _receipt_phase1(observed_at=TS2, source_ref=_sha("s2"))
    decision_a = _decision_id(graph_a)
    decision_b = _decision_id(graph_b)
    a = _session(graph_a, decision_refs={decision_a: "decision:ext:a"})
    b = _session(
        graph_b,
        decision_refs={decision_b: "decision:ext:b"},
        decision_links=(
            _decision_link(decision_b, "decision:ext:a", recorded_at=TS2),
        ),
    )
    result = _build([a, b])
    continues = _edges(result, "RG_CONTINUES")[0]
    carries = _edges(result, "RG_CARRIES_FORWARD")[0]
    has_source = next(
        edge
        for edge in graph_b.edges
        if edge.rel_type == "RG_HAS_DECISION" and edge.dst_id == decision_b
    )
    has_target = next(
        edge
        for edge in graph_a.edges
        if edge.rel_type == "RG_HAS_DECISION" and edge.dst_id == decision_a
    )
    parts = continues.props["constituent_paths"][0].split(">")
    assert parts == [
        serialize_natural_key(*has_source.natural_key()),
        serialize_natural_key(*carries.natural_key()),
        serialize_natural_key(*has_target.natural_key()),
    ]


def test_generic_phase1_entity_can_be_concretized_by_typed_binding():
    graph = _receipt_phase1(
        with_mention=True,
        mention_kind="entity",
        with_applied=False,
        with_modified=False,
    )
    binding = EntityBinding(
        phase1_node_id=_entity_id(graph),
        entity_kind="class",
        namespace="python",
        identifier="Parser",
        source_evidence=_sha("binding-evidence"),
        symbol_scope=(_sha("repo"), "python", "demo-pkg", "Parser"),
    )
    result = _build([_session(graph, entities=(binding,))])
    assert len(_edges(result, "RG_HAS_ENTITY")) == 1


def test_entity_binding_requires_evidence_and_known_match_kind():
    graph = _receipt_phase1(
        with_mention=True, with_applied=False, with_modified=False
    )
    missing_evidence = EntityBinding(
        phase1_node_id=_entity_id(graph),
        entity_kind="package",
        namespace="pypi",
        identifier="demo-pkg",
        casefold=True,
    )
    with pytest.raises(RelationshipGraphValidationError):
        _build([_session(graph, entities=(missing_evidence,))])

    fuzzy_graph = _receipt_phase1(
        with_mention=True,
        mention_match_kind="fuzzy",
        with_applied=False,
        with_modified=False,
    )
    fuzzy_binding = EntityBinding(
        phase1_node_id=_entity_id(fuzzy_graph),
        entity_kind="package",
        namespace="pypi",
        identifier="demo-pkg",
        casefold=True,
        source_evidence=_sha("binding-evidence"),
    )
    assert not _edges(
        _build([_session(fuzzy_graph, entities=(fuzzy_binding,))]),
        "RG_HAS_ENTITY",
    )


@pytest.mark.parametrize("kind", ["symbol", "class", "function", "type"])
def test_scoped_entity_kinds_require_scope(kind: str):
    graph = _receipt_phase1(
        with_mention=True,
        mention_kind="entity",
        with_applied=False,
        with_modified=False,
    )
    without_scope = EntityBinding(
        phase1_node_id=_entity_id(graph),
        entity_kind=kind,
        namespace="python",
        identifier="Thing.run",
        source_evidence=_sha("binding-evidence"),
    )
    with pytest.raises(RelationshipGraphValidationError):
        _build([_session(graph, entities=(without_scope,))])


def test_symbol_scope_separates_homonyms():
    graph_a = _receipt_phase1(
        with_mention=True,
        mention_kind="entity",
        with_applied=False,
        with_modified=False,
        source_ref=_sha("s1"),
    )
    graph_b = _receipt_phase1(
        with_mention=True,
        mention_kind="entity",
        with_applied=False,
        with_modified=False,
        source_ref=_sha("s2"),
    )
    first = EntityBinding(
        phase1_node_id=_entity_id(graph_a),
        entity_kind="symbol",
        namespace="python",
        identifier="Parser.run",
        source_evidence=_sha("e1"),
        symbol_scope=(_sha("repo-a"), "python", "pkg", "Parser"),
    )
    second = EntityBinding(
        phase1_node_id=_entity_id(graph_b),
        entity_kind="symbol",
        namespace="python",
        identifier="Parser.run",
        source_evidence=_sha("e2"),
        symbol_scope=(_sha("repo-b"), "python", "pkg", "Parser"),
    )
    result = _build(
        [
            _session(graph_a, entities=(first,)),
            _session(graph_b, entities=(second,)),
        ]
    )
    assert len({edge.dst_id for edge in _edges(result, "RG_HAS_ENTITY")}) == 2


def test_worked_on_only_uses_declared_activity_endpoints():
    graph = _receipt_phase1(extra_change=True)
    change_ids = sorted(
        node.node_id for node in graph.nodes if node.label == "RgChange"
    )
    assert len(change_ids) == 2
    feature_a = _feature(
        graph, feature_key="feature:a", endpoint_ids=(change_ids[0],)
    )
    feature_b = _feature(
        graph, feature_key="feature:b", endpoint_ids=(change_ids[1],)
    )
    result = _build([_session(graph, features=(feature_a, feature_b))])
    worked = _edges(result, "RG_WORKED_ON")
    assert len(worked) == 2
    path_sets = [
        set(edge.props["constituent_paths"]) for edge in worked
    ]
    assert path_sets[0].isdisjoint(path_sets[1])

    unmatched = _feature(
        graph, feature_key="feature:c", endpoint_ids=(_sha("not-owned"),)
    )
    assert not _edges(
        _build([_session(graph, features=(unmatched,))]), "RG_WORKED_ON"
    )


def test_compare_different_feature_is_taxonomy_grouped():
    graph_a = _receipt_phase1(source_ref=_sha("s1"))
    graph_b = _receipt_phase1(source_ref=_sha("s2"))
    first = _timed(
        graph_a,
        start=TS0,
        end=TS0,
        features=(
            _feature(graph_a, feature_key="feature:a", taxonomy_ref="tax:one"),
        ),
    )
    second = _timed(
        graph_b,
        start=TS2,
        end=TS3,
        features=(
            _feature(graph_b, feature_key="feature:b", taxonomy_ref="tax:one"),
        ),
    )
    graph = _build([first, second])
    detail = compare_representative_sessions(
        graph, first.phase1.session_node_id, second.phase1.session_node_id
    )
    assert detail["different_feature"]["different"] is True

    other = _timed(
        graph_b,
        start=TS2,
        end=TS3,
        features=(
            _feature(graph_b, feature_key="feature:b", taxonomy_ref="tax:two"),
        ),
    )
    incompatible = _build([first, other])
    detail = compare_representative_sessions(
        incompatible,
        first.phase1.session_node_id,
        other.phase1.session_node_id,
    )
    assert detail["different_feature"]["different"] is False


class _AutocommitConnection(_FakeConnection):
    autocommit = True


def test_pg_writer_rejects_autocommit_connections(monkeypatch):
    _graph, phase2 = _writer_fixture()
    conn = _AutocommitConnection()
    store = _fake_store(monkeypatch, conn, dsn=False)
    with pytest.raises(GraphStoreError):
        PgPiStore(graph=store).write_phase2_relationship_graph(phase2, conn=conn)
    assert conn.state.nodes == {}

    injected = _AutocommitConnection()
    monkeypatch.setattr(PgGraphStore, "_open_connection", lambda self: injected)
    store = PgGraphStore(dsn="postgresql://fake")
    with pytest.raises(GraphStoreError):
        PgPiStore(graph=store).write_phase2_relationship_graph(phase2)
    assert injected.rollbacks >= 1


def test_endpoint_proof_rejects_label_scope_and_missing_anchor_tampering():
    graph = _receipt_phase1()
    valid = _build(
        [_session(graph, files=(_file_binding(graph, "src/a/app.py"),))]
    )
    proof = valid.phase1_inputs[0]
    endpoint = next(
        item for item in proof.referenced_endpoints if item.label == "RgFile"
    )
    remaining = tuple(
        item for item in proof.referenced_endpoints if item is not endpoint
    )

    wrong_label = replace(endpoint, label="RgTurn")
    with pytest.raises(RelationshipGraphValidationError):
        validate_phase2_graph(
            replace(
                valid,
                phase1_inputs=(
                    replace(
                        proof, referenced_endpoints=(wrong_label, *remaining)
                    ),
                ),
            )
        )

    wrong_scope = replace(
        endpoint,
        node_id=compute_rg_node_id(
            endpoint.label, OTHER_PROJECT, VERSION, endpoint.natural_key
        ),
    )
    with pytest.raises(RelationshipGraphValidationError):
        validate_phase2_graph(
            replace(
                valid,
                phase1_inputs=(
                    replace(
                        proof, referenced_endpoints=(wrong_scope, *remaining)
                    ),
                ),
            )
        )

    no_anchor = tuple(
        item
        for item in proof.referenced_endpoints
        if item.node_id != proof.session_node_id
    )
    with pytest.raises(RelationshipGraphValidationError):
        validate_phase2_graph(
            replace(
                valid,
                phase1_inputs=(
                    replace(proof, referenced_endpoints=no_anchor),
                ),
            )
        )


def _binding_for_path(
    graph,
    path: str,
    *,
    case_sensitive: bool = True,
    repo: str = "repo:demo",
    tree: str = "tree:main",
) -> FileBinding:
    normalized = normalize_repo_relative_path(
        path, repo_roots=(), case_sensitive=True
    )
    assert normalized is not None
    opaque = normalized[1]
    node = next(
        item
        for item in graph.nodes
        if item.label == "RgFile" and item.props.get("path_ref") == opaque
    )
    return FileBinding(
        phase1_node_id=node.node_id,
        repo_ref=repo,
        logical_tree_ref=tree,
        relative_path=path,
        case_sensitive=case_sensitive,
        boundary_verified=True,
        evidence_ref=_sha(f"file-binding:{path}"),
    )


def test_case_only_phase1_files_aggregate_one_touched_edge():
    graph = _receipt_phase1(extra_case_file="SRC/A/app.py")
    files = (
        _binding_for_path(graph, "src/a/app.py", case_sensitive=False),
        _binding_for_path(graph, "SRC/A/app.py", case_sensitive=False),
    )
    result = _build([_session(graph, files=files)])
    touched = _edges(result, "RG_TOUCHED")
    assert len(touched) == 1
    assert touched[0].props["count"] == 2
    assert len(touched[0].props["constituent_paths"]) == 2


def test_module_mapping_refs_are_aggregated_and_order_independent():
    sessions = []
    for index in range(10):
        graph = _receipt_phase1(source_ref=_sha(f"s{index}"))
        dictionary = ModuleDictionary(
            repo_ref="repo:demo",
            mapping_version="module-dict.v1",
            manifest_ref=_sha(f"manifest-{index}"),
            segments=(ModuleSegment("shared", "src/a"),),
        )
        sessions.append(
            _session(
                graph,
                files=(_file_binding(graph, "src/a/app.py"),),
                module_dictionary=dictionary,
            )
        )
    forward = _build(sessions)
    backward = _build(list(reversed(sessions)))
    modules = _edges(forward, "RG_IN_MODULE")
    assert len(modules) == 1
    props = modules[0].props
    assert props["evidence_count"] == 10
    assert len(props["evidence"]) == 8
    assert props["truncated"] is True
    assert props["evidence_complete"] is False
    assert modules[0] == _edges(backward, "RG_IN_MODULE")[0]


def test_merge_edges_marks_truncated_when_union_exceeds_cap():
    from agent_knowledge.relationship_graph.phase2 import (
        _merge_edges,
        _phase2_edge,
    )

    def edge(values):
        return _phase2_edge(
            "sha256:" + "1" * 64,
            "RG_IN_MODULE",
            "sha256:" + "2" * 64,
            project=PROJECT,
            version_key=VERSION,
            rule_id="rg.in_module.v1",
            evidence=values,
            observed_at=None,
            source_revision="module-dict.v1",
            extra={"mapping_version": "module-dict.v1"},
        )

    left = edge([_sha(f"left-{index}") for index in range(5)])
    right = edge([_sha(f"right-{index}") for index in range(5)])
    merged = _merge_edges(left, right)
    assert merged.props["evidence_count"] == 10
    assert len(merged.props["evidence"]) == 8
    assert merged.props["truncated"] is True
    assert merged.props["evidence_complete"] is False


def test_duplicate_and_decision_evidence_preserve_opaque_sources():
    graph_a = _receipt_phase1(source_ref=_sha("s1"))
    graph_b = _receipt_phase1(source_ref=_sha("s2"))
    proof = DuplicateProof(
        capture_ref=CAPTURE_REF,
        source_alias_ref=ALIAS_REF,
        event_fingerprint=EVENT_FP,
    )
    a = _session(graph_a, duplicate=replace(proof, capture_first_seen_at=TS0))
    b = _session(graph_b, duplicate=replace(proof, capture_first_seen_at=TS1))
    result = _build([a, b])
    duplicate_edge = _edges(result, "RG_DUPLICATE_OF")[0]
    session_refs = {
        graph_a.node_map()[graph_a.session_node_id].props["provenance"][
            "source_ref"
        ],
        graph_b.node_map()[graph_b.session_node_id].props["provenance"][
            "source_ref"
        ],
    }
    assert {CAPTURE_REF, ALIAS_REF} | session_refs <= set(
        duplicate_edge.props["evidence"]
    )

    graph_c = _receipt_phase1(observed_at=TS2, source_ref=_sha("s3"))
    decision_a = _decision_id(graph_a)
    decision_c = _decision_id(graph_c)
    link_ref = _sha("visible-link-ref")
    first = _session(graph_a, decision_refs={decision_a: "decision:ext:a"})
    second = _session(
        graph_c,
        decision_refs={decision_c: "decision:ext:c"},
        decision_links=(
            DecisionLink(
                source_decision_node_id=decision_c,
                target_decision_ref="decision:ext:a",
                link_kind="carries_forward",
                link_ref=link_ref,
                recorded_at=TS2,
            ),
        ),
    )
    carries = _edges(_build([first, second]), "RG_CARRIES_FORWARD")[0]
    assert link_ref in carries.props["evidence"]


def test_session_time_falls_back_to_phase1_and_conflicts_fail_closed():
    source_graph = _receipt_phase1(
        source_ref=_sha("s1"),
        session_started_at=TS0,
        session_ended_at=TS0,
    )
    target_graph = _receipt_phase1(
        source_ref=_sha("s2"),
        session_started_at=TS2,
        session_ended_at=TS3,
    )
    result = _build(
        [
            _session(
                source_graph,
                files=(_file_binding(source_graph, "src/a/app.py"),),
            ),
            _session(
                target_graph,
                files=(_file_binding(target_graph, "src/a/app.py"),),
            ),
        ]
    )
    assert len(_edges(result, "RG_NEAR_BEFORE")) == 1

    with pytest.raises(RelationshipGraphValidationError):
        _build(
            [
                _session(source_graph, started_at=TS0, ended_at=TS4),
            ]
        )

    naive = _build(
        [
            _session(
                source_graph,
                started_at="2026-01-01T00:00:00",
                ended_at="2026-01-01T01:00:00",
                files=(_file_binding(source_graph, "src/a/app.py"),),
            ),
            _session(
                target_graph,
                files=(_file_binding(target_graph, "src/a/app.py"),),
            ),
        ]
    )
    assert not _edges(naive, "RG_NEAR_BEFORE")
    assert any(
        item.reason_code == "unknown_session_time" for item in naive.omissions
    )
