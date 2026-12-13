"""Contract test: exact-key reads must pin the index and never fall back.

The read-only session validation path depends on ``(session_id_hash,
doc_type)`` being served by the declared index. If Mango is allowed to fall
back to another plan (or to ignore ``use_index``), a scan can silently return
partial results that look like missing data. These assertions pin the request
body so that regression is caught before it reaches production reads.
"""

from __future__ import annotations

import json

import pytest

from agent_knowledge.couchdb_source.couchdb_http_store import CouchDBHttpSourceStore
from agent_knowledge.transport_contract import ProxyResponse


class _Recorder:
    """Minimal transport seam: records requests and replays one page."""

    def __init__(self, payload: dict) -> None:
        self.payload = payload
        self.calls: list[dict] = []

    def __call__(self, method, url, headers, body, *, timeout_seconds=30, max_response_bytes=None):
        self.calls.append(
            {
                "method": method,
                "url": url,
                "headers": dict(headers),
                "body": json.loads(body.decode("utf-8")) if body else None,
            }
        )
        return ProxyResponse(status_code=200, body=json.dumps(self.payload).encode("utf-8"))


def _store(recorder: _Recorder) -> CouchDBHttpSourceStore:
    return CouchDBHttpSourceStore(base_url="http://127.0.0.1:1", db="couch", transport=recorder)


@pytest.mark.parametrize("use_index", ["by_session_doc_type", ["_design/session", "by_session_doc_type"]])
def test_exact_key_read_pins_index_and_disables_fallback(use_index):
    recorder = _Recorder({"docs": [{"_id": "doc-1"}], "bookmark": ""})
    store = _store(recorder)

    rows = list(
        store.iter_by_type(
            "transcript_session",
            fields=["_id"],
            selector={"session_id_hash": "abc123"},
            use_index=use_index,
            allow_fallback=False,
            limit=1,
        )
    )

    assert rows == [{"_id": "doc-1"}]
    body = recorder.calls[0]["body"]
    assert recorder.calls[0]["method"] == "POST"
    assert recorder.calls[0]["url"].endswith("/couch/_find")
    assert body["use_index"] == use_index
    assert body["allow_fallback"] is False
    assert body["selector"] == {"session_id_hash": "abc123", "doc_type": "transcript_session"}
    assert body["fields"] == ["_id"]
    assert body["limit"] == 1


def test_read_without_index_omits_fallback_flag():
    recorder = _Recorder({"docs": [{"_id": "doc-1"}], "bookmark": ""})
    store = _store(recorder)

    list(store.iter_by_type("transcript_session", fields=["_id"], limit=1))

    body = recorder.calls[0]["body"]
    assert "use_index" not in body
    assert "allow_fallback" not in body


def test_page_stops_on_empty_result():
    recorder = _Recorder({"docs": [], "bookmark": "bm-1"})
    store = _store(recorder)

    assert list(store.iter_by_type("transcript_session", use_index="by_session_doc_type", limit=0)) == []
    assert len(recorder.calls) == 1


@pytest.mark.parametrize("use_index", ["by_session_doc_type", ["_design/session", "by_session_doc_type"]])
def test_iter_by_session_pins_index_and_skips_cache_when_body_projected(use_index):
    recorder = _Recorder({"docs": [{"_id": "conversation_chunk:1", "body": "user: hi"}], "bookmark": ""})
    store = _store(recorder)

    rows = list(
        store.iter_by_session(
            session_id_hash="abc123",
            doc_type="conversation_chunk",
            fields=["_id", "body"],
            use_index=use_index,
            allow_fallback=False,
            page_size=4,
        )
    )

    assert rows == [{"_id": "conversation_chunk:1", "body": "user: hi"}]
    body = recorder.calls[0]["body"]
    assert body["use_index"] == use_index
    assert body["allow_fallback"] is False
    assert body["selector"] == {"session_id_hash": "abc123", "doc_type": "conversation_chunk"}
    assert body["fields"] == ["_id", "body"]
    assert "sort" not in body
    assert store._session_query_cache == {}


def test_iter_by_session_rejects_disabled_fallback_without_index():
    recorder = _Recorder({"docs": [], "bookmark": ""})
    store = _store(recorder)

    with pytest.raises(ValueError, match="allow_fallback=False requires use_index"):
        list(
            store.iter_by_session(
                session_id_hash="abc123",
                doc_type="conversation_chunk",
                allow_fallback=False,
            )
        )
    assert recorder.calls == []
