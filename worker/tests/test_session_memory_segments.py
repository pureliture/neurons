import hashlib
import json
from types import SimpleNamespace

from agent_knowledge.couchdb_source.document_model import sha256_hash
from agent_knowledge.session_memory.chunk_overlap import ChunkView
from agent_knowledge.session_memory.segments import build_segments


def _view(
    index: int,
    text: str,
    *,
    start: int | None = None,
    end: int | None = None,
) -> ChunkView:
    return ChunkView(
        content_hash=sha256_hash(f"view-{index}-{text}"),
        turn_start_index=index if start is None else start,
        turn_end_index=index if end is None else end,
        part_index=1,
        part_count=1,
        char_start=0,
        char_end=len(text),
        redaction_version="test",
        text=text,
    )


def _materialized(views: tuple[ChunkView, ...], evidence: tuple[str, ...] = ()):
    return SimpleNamespace(
        provider="test",
        project="segment-test",
        session_id_hash=sha256_hash("session"),
        conversation_views=views,
        tool_evidence_bodies=evidence,
    )


def test_build_segments_preserves_turn_boundaries_and_max_bytes():
    views = (_view(1, "a" * 70), _view(2, "b" * 70), _view(3, "c" * 70))

    segments = build_segments(_materialized(views), max_bytes=300)

    assert [(segment.turn_start, segment.turn_end) for segment in segments] == [
        (1, 2),
        (3, 3),
    ]
    assert all(len(segment.text.encode("utf-8")) <= 300 for segment in segments)
    assert segments[0].member_hashes == tuple(view.content_hash for view in views[:2])


def test_view_over_max_bytes_is_split_into_bounded_segments():
    view = _view(1, "long-view-" * 20)

    segments = build_segments(_materialized((view,)), max_bytes=64)

    assert len(segments) > 1
    assert all(len(segment.text.encode("utf-8")) <= 64 for segment in segments)
    assert all(segment.turn_start == segment.turn_end == 1 for segment in segments)
    assert all(segment.member_hashes == (view.content_hash,) for segment in segments)
    assert "".join(segment.text for segment in segments) == build_segments(
        _materialized((view,)), max_bytes=10_000
    )[0].text

def test_segment_ids_and_content_hashes_are_deterministic_and_bounded():
    views = (_view(1, "first"), _view(2, "second"))
    materialized = _materialized(views)

    first = build_segments(materialized, max_bytes=2048)
    second = build_segments(materialized, max_bytes=2048)

    assert first == second
    assert all(len(segment.segment_id) <= 64 for segment in first)
    assert all(segment.segment_id.startswith("seg_") for segment in first)
    assert all(segment.content_hash == sha256_hash(segment.text) for segment in first)
    identity = json.dumps(
        (
            "segment_v1",
            materialized.project,
            materialized.provider,
            materialized.session_id_hash,
            first[0].content_hash,
            2048,
        ),
        ensure_ascii=False,
        separators=(",", ":"),
    )
    assert first[0].segment_id == "seg_" + hashlib.sha256(
        identity.encode("utf-8")
    ).hexdigest()[:60]


def test_append_keeps_prefix_segment_identity_and_changes_only_tail_identity():
    initial = (_view(1, "a" * 70), _view(2, "b" * 70), _view(3, "c" * 70))
    appended = (*initial, _view(4, "d" * 70))

    before = build_segments(
        _materialized(initial, ("old evidence",)),
        max_bytes=300,
    )
    after = build_segments(
        _materialized(appended, ("old evidence",)),
        max_bytes=300,
    )

    assert [segment.member_hashes for segment in before] == [
        (initial[0].content_hash, initial[1].content_hash),
        (initial[2].content_hash,),
    ]
    assert after[0].segment_id == before[0].segment_id
    assert after[-2].text != before[-1].text
    assert after[-2].segment_id != before[-1].segment_id
    assert after[-1].segment_id not in {segment.segment_id for segment in before}


def test_evidence_change_changes_only_last_segment_identity():
    views = (_view(1, "a" * 70), _view(2, "b" * 70), _view(3, "c" * 70))

    before = build_segments(_materialized(views, ("evidence one",)), max_bytes=300)
    after = build_segments(_materialized(views, ("evidence two",)), max_bytes=300)

    assert len(before) == len(after)
    assert [segment.segment_id for segment in before[:-1]] == [
        segment.segment_id for segment in after[:-1]
    ]
    assert before[-1].text != after[-1].text
    assert before[-1].segment_id != after[-1].segment_id


def test_segment_index_change_changes_identity_with_body():
    views = (_view(1, "a" * 10), _view(2, "b" * 100), _view(3, "c" * 100))
    before = build_segments(_materialized(views), max_bytes=300)
    edited = (_view(1, "a" * 100), *views[1:])
    after = build_segments(_materialized(edited), max_bytes=300)

    moved = next(segment for segment in after if segment.member_hashes == (views[2].content_hash,))
    original = next(segment for segment in before if segment.member_hashes == (views[2].content_hash,))
    assert moved.segment_index != original.segment_index
    assert moved.text != original.text
    assert moved.segment_id != original.segment_id


def test_tool_evidence_is_attached_only_to_last_segment():
    views = (_view(1, "a" * 70), _view(2, "b" * 70), _view(3, "c" * 70))

    segments = build_segments(
        _materialized(views, ("evidence one", "evidence two")),
        max_bytes=200,
    )

    assert "## tool_evidence_summary" not in segments[0].text
    assert "## tool_evidence_summary" in segments[-1].text
    assert "evidence one" in segments[-1].text
    assert "evidence two" in segments[-1].text


def test_huge_evidence_tail_is_split_into_bounded_segments():
    views = (_view(1, "a" * 20),)
    evidence = ("evidence-" * 100,)

    segments = build_segments(_materialized(views, evidence), max_bytes=64)

    assert len(segments) > 1
    assert all(len(segment.text.encode("utf-8")) <= 64 for segment in segments)
    assert "## tool_evidence_summary" in "".join(segment.text for segment in segments)
    assert "evidence-" in "".join(segment.text for segment in segments)


def test_split_preserves_multibyte_utf8_boundaries():
    view = _view(1, "café-" * 100)

    segments = build_segments(_materialized((view,)), max_bytes=64)

    assert len(segments) > 1
    assert all(len(segment.text.encode("utf-8")) <= 64 for segment in segments)
    for segment in segments:
        segment.text.encode("utf-8").decode("utf-8")
    assert "".join(segment.text for segment in segments).encode("utf-8") == (
        build_segments(_materialized((view,)), max_bytes=10_000)[0].text.encode("utf-8")
    )


def test_split_segment_ids_are_stable_across_rebuilds():
    view = _view(1, "long-view-" * 20)

    first = build_segments(_materialized((view,)), max_bytes=64)
    second = build_segments(_materialized((view,)), max_bytes=64)

    assert [segment.segment_id for segment in first] == [
        segment.segment_id for segment in second
    ]
    assert [segment.content_hash for segment in first] == [
        segment.content_hash for segment in second
    ]


def test_repeated_oversized_view_pieces_get_unique_deterministic_segment_ids() -> None:
    repeated = "0123456789abcdef" * 2048
    view = ChunkView(
        content_hash=sha256_hash(repeated),
        turn_start_index=0,
        turn_end_index=0,
        part_index=1,
        part_count=1,
        char_start=0,
        char_end=len(repeated),
        redaction_version="test",
        text=repeated,
    )
    materialized = SimpleNamespace(
        provider="test-provider",
        project="test-project",
        session_id_hash=sha256_hash("session"),
        conversation_views=(view,),
        tool_evidence_bodies=(),
    )

    first = build_segments(materialized, max_bytes=4096)
    second = build_segments(materialized, max_bytes=4096)

    assert len(first) > 1
    assert len({segment.segment_id for segment in first}) == len(first)
    assert [segment.segment_id for segment in first] == [segment.segment_id for segment in second]


def test_repeated_content_across_disjoint_views_get_unique_segment_ids() -> None:
    repeated = "0123456789abcdef" * 2048
    first = build_segments(
        _materialized((_view(1, repeated), _view(2, repeated))),
        max_bytes=4096,
    )
    second = build_segments(
        _materialized((_view(1, repeated), _view(2, repeated))),
        max_bytes=4096,
    )

    assert len(first) > 2
    assert len({segment.segment_id for segment in first}) == len(first)
    assert [segment.segment_id for segment in first] == [segment.segment_id for segment in second]
