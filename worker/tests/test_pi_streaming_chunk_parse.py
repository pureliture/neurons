"""Streaming chunk parse: equivalence, bounds, spool seam. No live store."""

from __future__ import annotations

import hashlib
import io
import json
import tracemalloc

import pytest

from agent_knowledge.couchdb_source.couchdb_http_store import CouchDBResponseTooLarge
from agent_knowledge.couchdb_source.document_model import SourceDocType
from agent_knowledge.couchdb_source.spool_reader import (
    SpoolBudgetExceeded,
    SpoolError,
    SpooledBody,
    SpooledText,
    _read_string,
)
from agent_knowledge.llm_brain_core.pi_compact.couchdb_feed import (
    EXCLUSION_CHUNKS_UNPARSEABLE,
    EXCLUSION_MEMBER_TOO_LARGE,
    CouchFeedError,
    _StreamUnsupportedChunk,
    _fetch_legacy_member_documents,
    _iter_parse_chunk_stream,
    _parse_chunk,
    _parse_session_chunks,
)

SESSION_HASH = "sha256:" + "a" * 64


def _doc(**overrides):
    doc = {
        "_id": "conversation_chunk:abc:chunk_1",
        "doc_type": SourceDocType.CONVERSATION_CHUNK,
        "session_id_hash": SESSION_HASH,
        "chunk_id": "chunk_1",
        "turn_start_index": 1,
        "turn_end_index": 2,
    }
    doc.update(overrides)
    return doc


def _front(body: str, **front_overrides) -> str:
    front = {
        "session_id_hash": SESSION_HASH,
        "turn_start_index": "1",
        "turn_end_index": "2",
    }
    front.update(front_overrides)
    lines = ["---"] + [f"{key}: {value}" for key, value in front.items()] + ["---"]
    return "\n".join(lines) + "\n" + body


def _streamed(body: str, doc=None, **kwargs):
    document = doc or _doc()
    return tuple(
        _iter_parse_chunk_stream(
            document, lambda: iter(body.splitlines()), **kwargs
        )
    )


def _turn_keys(turns):
    return tuple(
        (
            turn.ordinal,
            turn.role,
            turn.redacted_text,
            turn.part_index,
            turn.part_count,
            turn.chunk_id,
            turn.chunk_body_hash,
            turn.observed_at,
            turn.timestamp_quality,
        )
        for turn in turns
    )


def _assert_equivalent(body: str, doc=None) -> None:
    document = doc or _doc()
    materialized = _parse_chunk({**document, "body": body})
    streamed = _streamed(body, document)
    assert _turn_keys(streamed) == _turn_keys(materialized)


def test_streaming_role_lines_transcript_equivalent():
    body = _front(
        "## Transcript\n"
        "user: hello\n"
        "second line\n"
        "\n"
        "assistant: answer\n"
        "tool: hidden\n"
        "user: follow up\n"
    )
    _assert_equivalent(body, _doc(turn_end_index=3))


def test_streaming_role_lines_no_marker_equivalent():
    body = _front("user: one\nassistant: two\n")
    _assert_equivalent(body)


def test_streaming_jsonl_claude_records_equivalent():
    records = [
        {"type": "user", "timestamp": "2026-01-01T00:00:00Z",
         "message": {"role": "user", "content": [{"type": "text", "text": "question"}]}},
        {"type": "assistant", "timestamp": "2026-01-01T00:01:00Z",
         "message": {"role": "assistant", "content": "answer"}},
        {"type": "system", "timestamp": "2026-01-01T00:02:00Z"},
    ]
    body = _front("## Transcript\n" + "\n".join(json.dumps(r) for r in records) + "\n")
    _assert_equivalent(body)


def test_streaming_jsonl_codex_event_fallback_equivalent():
    records = [
        {"type": "event_msg", "timestamp": "2026-01-01T00:00:00Z",
         "payload": {"type": "user_message", "message": "codex question"}},
        {"type": "event_msg", "timestamp": "2026-01-01T00:01:00Z",
         "payload": {"type": "agent_message", "message": "codex answer"}},
    ]
    body = _front("## Transcript\n" + "\n".join(json.dumps(r) for r in records) + "\n")
    _assert_equivalent(body)


def test_streaming_jsonl_grok_coalescing_equivalent():
    def grok(kind, text, ts):
        return json.dumps({
            "type": "update",
            "timestamp": ts,
            "params": {"update": {"sessionUpdate": kind, "content": text}},
        })

    body = _front(
        "## Transcript\n"
        + "\n".join([
            grok("agent_message_chunk", "hel", "2026-01-01T00:00:00Z"),
            grok("agent_message_chunk", "lo", "2026-01-01T00:00:01Z"),
            grok("turn_completed", "", "2026-01-01T00:00:02Z"),
        ])
        + "\n"
    )
    _assert_equivalent(body)


def test_streaming_jsonl_fenced_equivalent():
    records = [
        {"role": "user", "content": "fenced question"},
        {"role": "assistant", "content": "fenced answer"},
    ]
    body = _front(
        "## Transcript\n```jsonl\n"
        + "\n".join(json.dumps(r) for r in records)
        + "\n```\nuser: ignored after fence\n"
    )
    _assert_equivalent(body)


def test_streaming_headings_equivalent():
    body = _front(
        "### Turn 1 user: heading question\n"
        "### Turn 2 assistant\n"
        "heading answer\n"
    )
    _assert_equivalent(body)


def test_streaming_chunk_text_role_lines_equivalent():
    body = _front(
        "### Chunk Text\nuser: chunk question\nassistant: chunk answer\n"
    )
    _assert_equivalent(body)


def test_streaming_tool_events_section_truncated_equivalent():
    body = _front(
        "user: real question\n"
        "assistant: real answer\n"
        "## Tool Events\n"
        "user: tool fake\n"
    )
    _assert_equivalent(body)


def test_streaming_multipart_continuation_equivalent():
    body = _front(
        "continuation prose without a role line\nmore prose\n",
        turn_start_index="1",
        turn_end_index="1",
        part_index="2",
        part_count="2",
    )
    _assert_equivalent(body, _doc(part_index=2, part_count=2))


def test_streaming_session_hash_mismatch_fails_closed():
    body = _front(
        "user: one\nassistant: two\n",
        session_id_hash="sha256:" + "b" * 64,
    )
    with pytest.raises(CouchFeedError) as streamed_exc:
        _streamed(body)
    assert streamed_exc.value.reason_code == EXCLUSION_CHUNKS_UNPARSEABLE
    with pytest.raises(CouchFeedError) as materialized_exc:
        _parse_chunk({**_doc(), "body": body})
    assert materialized_exc.value.reason_code == EXCLUSION_CHUNKS_UNPARSEABLE


def test_streaming_unparseable_prose_fails_closed():
    body = _front("just some prose\nwith no structure\n")
    with pytest.raises(CouchFeedError) as exc:
        _streamed(body)
    assert exc.value.reason_code == EXCLUSION_CHUNKS_UNPARSEABLE


def test_streaming_legacy_body_is_unsupported_not_silently_dropped():
    body = (
        f"session_id_hash: {SESSION_HASH}\n"
        "turn_start_index: 1\n\n"
        "user: legacy question\n\n"
        "assistant: legacy answer"
    )
    with pytest.raises(_StreamUnsupportedChunk):
        _streamed(body)
    # Materialized path still parses it (fallback contract).
    assert [t.role for t in _parse_chunk({**_doc(), "body": body})] == [
        "user",
        "assistant",
    ]


def test_streaming_v2_body_is_unsupported():
    body = _front(
        "user: one\nassistant: two\n",
        schema_version="agent_knowledge_document.v2",
    )
    with pytest.raises(_StreamUnsupportedChunk):
        _streamed(body)


def test_streaming_turn_over_byte_cap_fails_closed():
    body = _front("user: " + "x" * 4096 + "\nassistant: two\n")
    with pytest.raises(CouchFeedError) as exc:
        _streamed(body, max_turn_bytes=1024)
    assert exc.value.reason_code == EXCLUSION_MEMBER_TOO_LARGE


def test_streaming_emission_is_incremental():
    lines = ["---", f"session_id_hash: {SESSION_HASH}", "---"]
    lines += ["## Transcript"]
    lines += [json.dumps({"role": "user", "content": f"q{i}"}) for i in range(50)]
    passes: list[list] = []

    def factory():
        pulled = [0]

        def gen():
            for line in lines:
                pulled[0] += 1
                yield line

        passes.append(pulled)
        return gen()

    stream = _iter_parse_chunk_stream(_doc(), factory)
    first = next(stream)
    assert first.redacted_text == "q0"
    # Emission pass (the last factory pass) has not been exhausted.
    assert passes[-1][0] < len(lines)


def test_streaming_large_generated_body_peak_memory_bounded():
    total_records = 400_000  # ~50 MiB of generated JSONL lines

    def factory():
        def gen():
            yield "---"
            yield f"session_id_hash: {SESSION_HASH}"
            yield "turn_start_index: 1"
            yield "---"
            yield "## Transcript"
            for i in range(total_records):
                role = "user" if i % 2 == 0 else "assistant"
                yield json.dumps(
                    {"role": role, "content": f"turn {i} " + "x" * 96},
                    separators=(",", ":"),
                )

        return gen()

    tracemalloc.start()
    try:
        count = 0
        for _turn in _iter_parse_chunk_stream(_doc(), factory):
            count += 1
        _current, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert count == total_records
    # The 50 MiB body is generated and discarded line-by-line; peak traced
    # memory must stay far below the body size.
    assert peak < 24 * 1024 * 1024


def test_spool_iter_lines_bounds_and_shapes(tmp_path):
    body_file = tmp_path / "body.bin"
    body_file.write_bytes("one\r\n두\nno-newline-tail".encode("utf-8"))
    spooled = SpooledBody(body_file, tmp_path, "sha256:" + "0" * 64, body_file.stat().st_size, {})
    assert list(SpooledText(spooled).iter_lines()) == ["one", "두", "no-newline-tail"]
    with pytest.raises(SpoolBudgetExceeded):
        list(SpooledText(spooled).iter_lines(max_line_bytes=4))


def test_spool_iter_lines_invalid_utf8_fails_closed(tmp_path):
    body_file = tmp_path / "body.bin"
    body_file.write_bytes(b"ok\n\xff\xfe truncated")
    spooled = SpooledBody(body_file, tmp_path, "sha256:" + "0" * 64, body_file.stat().st_size, {})
    with pytest.raises(UnicodeDecodeError):
        list(SpooledText(spooled).iter_lines())


def test_read_string_buffered_escapes_and_large_runs():
    original = 'quote:" backslash:\\ newline:\n tab:\t emoji:😀 ' + "가" * 100_000
    encoded = json.dumps(original, ensure_ascii=False)
    sink_parts: list[bytes] = []
    decoded = _read_string(io.BytesIO(encoded.encode("utf-8")), 0, sink=sink_parts.append)
    # Sink mode streams bytes out and returns no pieces (legacy contract).
    assert decoded == ""
    assert b"".join(sink_parts) == original.encode("utf-8")
    assert _read_string(io.BytesIO(encoded.encode("utf-8")), 0) == original
    # Escaped surrogate pair form.
    escaped = io.BytesIO(b'"\\ud83d\\ude00"')
    assert _read_string(escaped, 0) == "😀"
    with pytest.raises(SpoolError):
        _read_string(io.BytesIO(b'"unterminated'), 0)


class _StreamingFakeStore:
    """Oversized member: get_many caps out, spool seam streams the body."""

    def __init__(self, document, tmp_path):
        self._document = document
        self._tmp_path = tmp_path
        self.spooled_calls = 0
        self.materialized_calls = 0

    def get_many(self, doc_ids, *, max_response_bytes=None):
        raise CouchDBResponseTooLarge("simulated page byte cap")

    def get_document_spooled(self, doc_id, *, max_response_bytes):
        self.materialized_calls += 1
        return dict(self._document)

    def open_document_spool(self, doc_id, *, expected_hash):
        self.spooled_calls += 1
        body_bytes = self._document["body"].encode("utf-8")
        digest = "sha256:" + hashlib.sha256(body_bytes).hexdigest()
        assert digest == expected_hash
        root = self._tmp_path / f"spool-{self.spooled_calls}"
        root.mkdir(parents=True)
        body_file = root / "body.bin"
        body_file.write_bytes(body_bytes)
        return SpooledBody(
            body_file,
            root,
            digest,
            len(body_bytes),
            {
                "_id": doc_id,
                "doc_type": SourceDocType.CONVERSATION_CHUNK,
                "content_hash": expected_hash,
            },
        )


def _chunk_document(body: str) -> dict:
    return {
        "_id": "conversation_chunk:abc:chunk_1",
        "doc_type": SourceDocType.CONVERSATION_CHUNK,
        "session_id_hash": SESSION_HASH,
        "content_hash": "sha256:" + hashlib.sha256(body.encode("utf-8")).hexdigest(),
        "chunk_id": "chunk_1",
        "turn_start_index": 1,
        "turn_end_index": 2,
        "body": body,
    }


def test_backfill_oversized_chunk_streams_through_spool(tmp_path):
    body = _front("## Transcript\nuser: streamed question\nassistant: streamed answer\n")
    document = _chunk_document(body)
    store = _StreamingFakeStore(document, tmp_path)
    descriptor = {k: v for k, v in document.items() if k != "body"}

    fetched = _fetch_legacy_member_documents(
        store,
        [document["_id"]],
        expected_doc_type=SourceDocType.CONVERSATION_CHUNK,
        expected_session_hash=SESSION_HASH,
        expected_hashes={document["_id"]: document["content_hash"]},
        stream_chunk_turns=True,
        chunk_metadata_by_id={document["_id"]: descriptor},
    )
    assert store.spooled_calls == 1
    assert store.materialized_calls == 0
    assert len(fetched) == 1
    assert "body" not in fetched[0]
    turns, _incomplete, _work, has_parsed = _parse_session_chunks(fetched)
    assert has_parsed
    assert _turn_keys(turns) == _turn_keys(_parse_chunk(document))
    # Spool directory was cleaned up on close.
    assert not list(tmp_path.glob("spool-*"))


def test_backfill_unsupported_chunk_shape_falls_back_to_materialized(tmp_path):
    body = (
        f"session_id_hash: {SESSION_HASH}\n"
        "turn_start_index: 1\n\n"
        "user: legacy question\n\n"
        "assistant: legacy answer"
    )
    document = _chunk_document(body)
    store = _StreamingFakeStore(document, tmp_path)
    descriptor = {k: v for k, v in document.items() if k != "body"}

    fetched = _fetch_legacy_member_documents(
        store,
        [document["_id"]],
        expected_doc_type=SourceDocType.CONVERSATION_CHUNK,
        expected_session_hash=SESSION_HASH,
        expected_hashes={document["_id"]: document["content_hash"]},
        stream_chunk_turns=True,
        chunk_metadata_by_id={document["_id"]: descriptor},
    )
    assert store.spooled_calls == 1
    assert store.materialized_calls == 1
    assert fetched[0]["body"] == body


def _both_parse_error(body: str, doc=None):
    document = doc or _doc()
    with pytest.raises(CouchFeedError) as streamed_exc:
        _streamed(body, document)
    with pytest.raises(CouchFeedError) as materialized_exc:
        _parse_chunk({**document, "body": body})
    assert streamed_exc.value.reason_code == materialized_exc.value.reason_code
    assert streamed_exc.value.detail_kind == materialized_exc.value.detail_kind
    return streamed_exc.value


def test_streaming_and_materialized_detail_kind_session_mismatch():
    body = _front(
        "user: one\nassistant: two\n",
        session_id_hash="sha256:" + "b" * 64,
    )
    err = _both_parse_error(body)
    assert err.reason_code == EXCLUSION_CHUNKS_UNPARSEABLE
    assert err.detail_kind == "feed_chunk_session_mismatch"


def test_streaming_and_materialized_detail_kind_front_matter_invalid():
    body = _front("user: one\nassistant: two\n", result_type="something_else")
    err = _both_parse_error(body)
    assert err.reason_code == EXCLUSION_CHUNKS_UNPARSEABLE
    assert err.detail_kind == "feed_front_matter_invalid"


def test_streaming_and_materialized_detail_kind_format_unknown():
    body = _front("just some prose\nwith no structure\n")
    err = _both_parse_error(body)
    assert err.reason_code == EXCLUSION_CHUNKS_UNPARSEABLE
    assert err.detail_kind == "feed_chunk_format_unknown"


def test_streaming_and_materialized_zero_dialogue_records_equal():
    body = _front("system: nondialogue only\n")
    assert _streamed(body) == ()
    assert _parse_chunk({**_doc(), "body": body}) == ()
