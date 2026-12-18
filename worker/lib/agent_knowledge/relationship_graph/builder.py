"""Deterministic Phase 1 graph assembly from preserved session events."""

from __future__ import annotations

from datetime import datetime
from typing import Any

from ..public_safe_util import hash_payload, require_non_empty, require_sha256
from .schema import (
    CitationMeta,
    EventEdge,
    EventNode,
    KeyCoverageStats,
    MentionMeta,
    OmissionRecord,
    RgEdge,
    RgNode,
    SessionEvents,
    SessionRelationshipGraph,
    RelationshipGraphValidationError,
    build_edge_props,
    merge_edge_evidence,
    validate_phase1_graph,
)

_SOURCE_PREFERENCE = {"RgResult": 0, "RgTurn": 1, "RgChunk": 2}
_CITES_TARGETS = frozenset(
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
)
_MENTION_TARGETS = frozenset({"RgEntity", "RgFile", "RgModule", "RgFeature"})


def _evidence(rule_id: str, *parts: Any) -> str:
    return hash_payload(["rg-evidence-v1", rule_id, *parts])


def _edge_time(observed_at: str | None) -> dict[str, Any]:
    return {
        "observed_at": observed_at,
        "started_at": None,
        "ended_at": None,
        "source": "derived_rule",
        "precision": "exact" if observed_at else "unknown",
    }


def _delta_seconds(earlier: str | None, later: str | None) -> float | None:
    if not earlier or not later:
        return None
    try:
        start = datetime.fromisoformat(earlier)
        end = datetime.fromisoformat(later)
    except ValueError:
        return None
    return (end - start).total_seconds()


def _seconds_between(earlier: str | None, later: str | None) -> int | None:
    """Strictly positive gap only; simultaneous or overlapping is not ordered."""

    delta = _delta_seconds(earlier, later)
    if delta is None or delta <= 0:
        return None
    return int(delta)


def _dedupe_omissions(records: list[OmissionRecord]) -> tuple[OmissionRecord, ...]:
    unique: dict[tuple[Any, ...], OmissionRecord] = {}
    for record in records:
        unique[
            (record.reason_code, record.provider, record.subject_ref, -1 if record.ordinal is None else record.ordinal)
        ] = record
    return tuple(sorted(unique.values(), key=lambda item: item.sort_key()))


def build_session_graph(
    events: SessionEvents,
    *,
    project: str,
    version_key: str,
) -> SessionRelationshipGraph:
    """Convert event specs into a validated, replay-stable Phase 1 graph."""

    require_non_empty(project, "project")
    require_sha256(version_key, "version_key")
    if not isinstance(events, SessionEvents):
        raise RelationshipGraphValidationError("events must be a SessionEvents")
    if events.project and events.project != project:
        raise RelationshipGraphValidationError("event project does not match the graph project")

    nodes: list[RgNode] = []
    handle_to_id: dict[str, str] = {}
    label_by_handle: dict[str, str] = {}
    for spec in events.nodes:
        if not isinstance(spec, EventNode):
            raise RelationshipGraphValidationError("event node spec is invalid")
        node = RgNode(
            label=spec.label,
            project=project,
            version_key=version_key,
            natural_key=spec.natural_key,
            props=dict(spec.props),
        )
        if spec.handle in handle_to_id:
            raise RelationshipGraphValidationError("duplicate event handle")
        handle_to_id[spec.handle] = node.node_id
        label_by_handle[spec.handle] = spec.label
        nodes.append(node)

    session_handle = "session"
    if session_handle not in handle_to_id:
        raise RelationshipGraphValidationError("session node is required")

    raw_edges: list[RgEdge] = []

    def add_edge(
        src_handle: str,
        rel_type: str,
        dst_handle: str,
        *,
        rule_id: str,
        extra: dict[str, Any],
        observed_at: str | None,
        evidence_seed: Any = 0,
    ) -> None:
        src_id = handle_to_id.get(src_handle)
        dst_id = handle_to_id.get(dst_handle)
        if src_id is None or dst_id is None:
            raise RelationshipGraphValidationError("derived edge endpoint is missing")
        props = build_edge_props(
            rule_id=rule_id,
            evidence=[_evidence(rule_id, src_handle, rel_type, dst_handle, evidence_seed)],
            time=_edge_time(observed_at),
            source_revision=events.source_revision,
            extra=extra,
        )
        raw_edges.append(
            RgEdge(
                src_id=src_id,
                rel_type=rel_type,
                dst_id=dst_id,
                project=project,
                version_key=version_key,
                props=props,
            )
        )

    for spec in events.edges:
        if not isinstance(spec, EventEdge):
            raise RelationshipGraphValidationError("event edge spec is invalid")
        src_id = handle_to_id.get(spec.src_handle)
        dst_id = handle_to_id.get(spec.dst_handle)
        if src_id is None or dst_id is None:
            raise RelationshipGraphValidationError("event edge endpoint is missing")
        raw_edges.append(
            RgEdge(
                src_id=src_id,
                rel_type=spec.rel_type,
                dst_id=dst_id,
                project=project,
                version_key=version_key,
                props=dict(spec.props),
            )
        )

    omissions: list[OmissionRecord] = list(events.omissions)

    # -- COVERS -----------------------------------------------------------
    turn_by_index: dict[int, Any] = {}
    for meta in events.turns:
        if meta.turn_index in turn_by_index:
            omissions.append(
                OmissionRecord(reason_code="duplicate_turn_index", provider=events.provider, ordinal=meta.turn_index)
            )
            continue
        turn_by_index[meta.turn_index] = meta
    for chunk in events.chunks:
        for turn_index in range(chunk.turn_start_index, chunk.turn_end_index + 1):
            turn = turn_by_index.get(turn_index)
            if turn is None:
                continue
            partial = chunk.part_count > 1 or chunk.char_end > chunk.char_start
            add_edge(
                chunk.handle,
                "RG_COVERS",
                turn.handle,
                rule_id="rg.covers.v1",
                extra={
                    "partial": partial,
                    "span": {
                        "part_index": chunk.part_index,
                        "part_count": chunk.part_count,
                        "char_start": chunk.char_start,
                        "char_end": chunk.char_end,
                    },
                },
                observed_at=turn.observed_at or None,
                evidence_seed=(chunk.part_index, turn_index),
            )

    # -- NEXT_TURN --------------------------------------------------------
    ordered_turns = sorted(turn_by_index.values(), key=lambda item: item.turn_index)
    for previous, current in zip(ordered_turns, ordered_turns[1:]):
        if current.turn_index != previous.turn_index + 1:
            omissions.append(
                OmissionRecord(reason_code="turn_index_gap", provider=events.provider, ordinal=current.turn_index)
            )
            continue
        if current.branch_id != previous.branch_id:
            omissions.append(
                OmissionRecord(reason_code="turn_branch_split", provider=events.provider, ordinal=current.turn_index)
            )
            continue
        add_edge(
            previous.handle,
            "RG_NEXT_TURN",
            current.handle,
            rule_id="rg.next_turn.v1",
            extra={"order_kind": "consecutive"},
            observed_at=current.observed_at or None,
            evidence_seed=current.turn_index,
        )

    # -- RETEST_OF (later check -> earlier check) --------------------------
    check_groups: dict[tuple[str, str, str, str], list[Any]] = {}
    for check in events.checks:
        key = (check.check_key, check.target_ref, check.env_qualifier, check.options_digest)
        check_groups.setdefault(key, []).append(check)
    for group_key in sorted(check_groups):
        group = sorted(
            check_groups[group_key],
            key=lambda item: (item.started_at or "", item.ended_at or "", item.handle),
        )
        for earlier, later in zip(group, group[1:]):
            gap = _seconds_between(earlier.ended_at, later.started_at)
            if gap is None:
                omissions.append(
                    OmissionRecord(
                        reason_code="ambiguous_retest_order",
                        provider=events.provider,
                        subject_ref=hash_payload(["rg-check-order-v1", later.handle]),
                    )
                )
                continue
            add_edge(
                later.handle,
                "RG_RETEST_OF",
                earlier.handle,
                rule_id="rg.retest_of.v1",
                extra={"gap": gap, "transition": f"{earlier.outcome}->{later.outcome}"},
                observed_at=later.started_at,
                evidence_seed=(earlier.handle, later.handle),
            )

    # -- CHECKED_AFTER (check -> change) -----------------------------------
    for check in events.checks:
        same_target = [change for change in events.changes if change.target_ref == check.target_ref]
        if not same_target:
            continue
        resolved = []
        ambiguous = False
        for change in same_target:
            delta = _delta_seconds(change.applied_at, check.started_at)
            if delta is None:
                ambiguous = True
            elif delta > 0:
                resolved.append(change)
            elif delta == 0:
                # Simultaneous timestamps cannot prove "after".
                ambiguous = True
            else:
                # The check started before this change. It is only clearly a
                # non-match when it also ended before the change; an overlap or
                # unknown end is ambiguous.
                # end_delta is (change.applied_at - check.ended_at); positive
                # means the check clearly ended before the change.
                end_delta = _delta_seconds(check.ended_at, change.applied_at)
                if check.ended_at is None or end_delta is None or end_delta <= 0:
                    ambiguous = True
        if ambiguous or len(resolved) != 1:
            if resolved or ambiguous:
                omissions.append(
                    OmissionRecord(
                        reason_code="ambiguous_check_after_order",
                        provider=events.provider,
                        subject_ref=hash_payload(["rg-check-after-v1", check.handle]),
                    )
                )
            continue
        change = resolved[0]
        add_edge(
            check.handle,
            "RG_CHECKED_AFTER",
            change.handle,
            rule_id="rg.checked_after.v1",
            extra={
                "gap": _seconds_between(change.applied_at, check.started_at),
                "target_kind": "explicit_mapping",
            },
            observed_at=check.started_at,
            evidence_seed=(check.handle, change.handle),
        )

    # -- HAS_DECISION / HAS_FACT ------------------------------------------
    for spec in events.nodes:
        if spec.label == "RgDecision":
            add_edge(
                session_handle,
                "RG_HAS_DECISION",
                spec.handle,
                rule_id="rg.has_decision.v1",
                extra={"status": str(spec.props.get("status") or "recorded")},
                observed_at=None,
                evidence_seed=spec.handle,
            )
        elif spec.label == "RgFact":
            add_edge(
                session_handle,
                "RG_HAS_FACT",
                spec.handle,
                rule_id="rg.has_fact.v1",
                extra={"predicate_class": str(spec.props.get("predicate_class") or "statement")},
                observed_at=None,
                evidence_seed=spec.handle,
            )

    # -- CITES ------------------------------------------------------------
    for citation in events.citations:
        if not isinstance(citation, CitationMeta):
            continue
        source_id = handle_to_id.get(citation.from_handle)
        target_handle = citation.target_ref if citation.target_ref in handle_to_id else ""
        target_label = label_by_handle.get(target_handle, "")
        if source_id is None or not target_handle or target_label not in _CITES_TARGETS:
            omissions.append(
                OmissionRecord(
                    reason_code="unresolved_citation",
                    provider=events.provider,
                    subject_ref=hash_payload(["rg-citation-v1", citation.from_handle, citation.target_ref]),
                )
            )
            continue
        if label_by_handle.get(citation.from_handle) not in {"RgDecision", "RgFact"}:
            omissions.append(
                OmissionRecord(
                    reason_code="unresolved_citation",
                    provider=events.provider,
                    subject_ref=hash_payload(["rg-citation-v1", citation.from_handle]),
                )
            )
            continue
        add_edge(
            citation.from_handle,
            "RG_CITES",
            target_handle,
            rule_id="rg.cites.v1",
            extra={"reference_kind": citation.reference_kind},
            observed_at=None,
            evidence_seed=(citation.from_handle, target_handle, citation.ordinal),
        )

    # -- MENTIONS (one most-specific source per location) -----------------
    mention_groups: dict[tuple[str, int], list[MentionMeta]] = {}
    for mention in events.mentions:
        if not isinstance(mention, MentionMeta):
            continue
        mention_groups.setdefault((mention.target_handle, mention.ordinal), []).append(mention)
    for group_key in sorted(mention_groups):
        candidates = mention_groups[group_key]
        chosen_source = ""
        chosen_rank = 99
        chosen: MentionMeta | None = None
        for mention in candidates:
            for handle in mention.source_handles:
                rank = _SOURCE_PREFERENCE.get(label_by_handle.get(handle, ""), 99)
                if rank < chosen_rank:
                    chosen_rank = rank
                    chosen_source = handle
                    chosen = mention
        target_label = label_by_handle.get(group_key[0], "")
        if chosen is None or not chosen_source or target_label not in _MENTION_TARGETS:
            omissions.append(
                OmissionRecord(
                    reason_code="ambiguous_mention",
                    provider=events.provider,
                    subject_ref=hash_payload(["rg-mention-v1", group_key[0], group_key[1]]),
                )
            )
            continue
        add_edge(
            chosen_source,
            "RG_MENTIONS",
            group_key[0],
            rule_id="rg.mentions.v1",
            extra={"entity_kind": chosen.entity_kind, "match_kind": chosen.match_kind},
            observed_at=None,
            evidence_seed=(chosen_source, group_key[0], group_key[1]),
        )

    merged_edges = merge_edge_evidence(raw_edges)
    graph = SessionRelationshipGraph(
        project=project,
        version_key=version_key,
        provider=events.provider,
        session_node_id=handle_to_id[session_handle],
        source_revision=events.source_revision,
        nodes=tuple(sorted(nodes, key=lambda node: node.node_id)),
        edges=tuple(sorted(merged_edges, key=lambda edge: edge.natural_key())),
        omissions=_dedupe_omissions(omissions),
        key_coverage=events.key_coverage if isinstance(events.key_coverage, KeyCoverageStats) else KeyCoverageStats(),
    )
    validate_phase1_graph(graph)
    return graph
