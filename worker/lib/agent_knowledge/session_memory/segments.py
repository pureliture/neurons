from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from typing import TYPE_CHECKING

from ..couchdb_source.document_model import sha256_hash
from ..local_embedding.canonical import split_utf8_chunks_v1

if TYPE_CHECKING:
    from ..couchdb_source.session_memory_materializer import MaterializedSessionMemory
    from ..session_memory.chunk_overlap import ChunkView

# `from __future__ import annotations` keeps these annotations as strings at
# runtime; the TYPE_CHECKING import above is sufficient for static checking.


@dataclass(frozen=True)
class SessionSegment:
    segment_index: int
    turn_start: int
    turn_end: int
    member_hashes: tuple[str, ...]
    text: str
    content_hash: str
    segment_id: str


def _render_segment(
    *,
    provider: str,
    project: str,
    session_id_hash: str,
    segment_index: int,
    views: tuple[ChunkView, ...],
    tool_evidence_bodies: tuple[str, ...] = (),
) -> str:
    turn_start = min(view.turn_start_index for view in views)
    turn_end = max(view.turn_end_index for view in views)
    lines = [
        f"# session-memory {provider} {project}",
        f"session_id_hash: {session_id_hash}",
        f"segment: {segment_index} turns {turn_start}-{turn_end}",
        "",
    ]
    for view in views:
        lines.append(view.text.rstrip())
        lines.append("")
    if tool_evidence_bodies:
        lines.append("## tool_evidence_summary")
        lines.append("")
        for body in tool_evidence_bodies:
            lines.append(body)
            lines.append("")
    return "\n".join(lines).rstrip() + "\n"


def _segment_identity(
    *,
    project: str,
    provider: str,
    session_id_hash: str,
    content_hash: str,
    max_bytes: int,
    duplicate_occurrence: int = 0,
) -> str:
    identity_parts: list[object] = [
        "segment_v1",
        project,
        provider,
        session_id_hash,
        content_hash,
        max_bytes,
    ]
    if duplicate_occurrence:
        identity_parts.append(duplicate_occurrence)
    identity = json.dumps(
        tuple(identity_parts),
        ensure_ascii=False,
        separators=(",", ":"),
    )
    digest = hashlib.sha256(identity.encode("utf-8")).hexdigest()
    return "seg_" + digest[:60]


def build_segments(
    materialized: MaterializedSessionMemory,
    *,
    max_bytes: int,
) -> tuple[SessionSegment, ...]:
    if isinstance(max_bytes, bool) or not isinstance(max_bytes, int) or max_bytes <= 0:
        raise ValueError("max_bytes must be a positive integer")
    views = tuple(materialized.conversation_views)
    if not views:
        raise ValueError("session-memory segmentation requires conversation views")
    evidence = tuple(
        str(body).rstrip()
        for body in getattr(materialized, "tool_evidence_bodies", ())
        if str(body).rstrip()
    )

    grouped: list[tuple[ChunkView, ...]] = []
    current: list[ChunkView] = []
    for view_index, view in enumerate(views):
        candidate = (*current, view)
        segment_index = len(grouped)
        is_final_candidate = view_index == len(views) - 1
        candidate_text = _render_segment(
            provider=materialized.provider,
            project=materialized.project,
            session_id_hash=materialized.session_id_hash,
            segment_index=segment_index,
            views=candidate,
            tool_evidence_bodies=evidence if is_final_candidate else (),
        )
        if current and len(candidate_text.encode("utf-8")) > max_bytes:
            grouped.append(tuple(current))
            current = [view]
        else:
            current.append(view)
    if current:
        grouped.append(tuple(current))

    raw_items: list[tuple[int, tuple[ChunkView, ...], tuple[str, ...], str]] = []
    for segment_index, members in enumerate(grouped):
        is_final_segment = segment_index == len(grouped) - 1
        segment_evidence = evidence if is_final_segment else ()
        text = _render_segment(
            provider=materialized.provider,
            project=materialized.project,
            session_id_hash=materialized.session_id_hash,
            segment_index=segment_index,
            views=members,
            tool_evidence_bodies=segment_evidence,
        )
        raw_items.append((segment_index, members, segment_evidence, text))

    segments: list[SessionSegment] = []
    for segment_index, members, _segment_evidence, text in raw_items:
        turn_start = min(view.turn_start_index for view in members)
        turn_end = max(view.turn_end_index for view in members)
        member_hashes = tuple(view.content_hash for view in members)
        if len(text.encode("utf-8")) <= max_bytes:
            chunks = (text,)
        else:
            chunks = split_utf8_chunks_v1(text, max_chunk_bytes=max_bytes)
        content_occurrences: dict[str, int] = {}
        for chunk in chunks:
            content_hash = sha256_hash(chunk)
            duplicate_occurrence = content_occurrences.get(content_hash, 0)
            content_occurrences[content_hash] = duplicate_occurrence + 1
            segments.append(
                SessionSegment(
                    segment_index=segment_index,
                    turn_start=turn_start,
                    turn_end=turn_end,
                    member_hashes=member_hashes,
                    text=chunk,
                    content_hash=content_hash,
                    segment_id=_segment_identity(
                        project=materialized.project,
                        provider=materialized.provider,
                        session_id_hash=materialized.session_id_hash,
                        content_hash=content_hash,
                        max_bytes=max_bytes,
                        duplicate_occurrence=duplicate_occurrence,
                    ),
                )
            )
    return tuple(segments)
