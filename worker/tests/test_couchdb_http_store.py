from __future__ import annotations

import hashlib
import io
import json
import threading
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from urllib.error import HTTPError, URLError
from urllib.parse import unquote, urlparse

import pytest

import agent_knowledge.couchdb_source.couchdb_http_store as couchdb_http_store
from agent_knowledge.couchdb_source import document_model as dm
from agent_knowledge.couchdb_source.couchdb_http_store import (
    DEFAULT_COUCHDB_REQUEST_TIMEOUT_SECONDS,
    DEFAULT_READONLY_REQUEST_MAX_RETRIES,
    CouchDBError,
    CouchDBHttpSourceStore,
    CouchDBResponseTooLarge,
)
from agent_knowledge.couchdb_source.source_revision import (
    activate_source_revision,
    build_revision_scoped_source_documents,
    resolve_active_source_revision,
)
from agent_knowledge.couchdb_source.source_store import (
    CouchDBSourceStore,
    SourceContractViolation,
    SourceStoreConflict,
    SourceStoreError,
)
from agent_knowledge.couchdb_source.session_memory_materializer import (
    upsert_transcript_session_aggregate,
)
from agent_knowledge.transport_contract import ProxyResponse
from agent_knowledge.session_memory.transcript_model import TranscriptChunk, TranscriptSession


def _sid() -> str:
    return dm.build_session_id_hash("codex", "sess-1")


def _session_doc() -> dict:
    return dm.build_transcript_session_document(
        session=TranscriptSession(
            session_id_hash=_sid(), provider="codex", project="neurons", started_at="2026-06-17T01:00:00Z"
        )
    )


def _chunk_doc(text: str) -> dict:
    seed = "chunk_" + dm.sha256_hash(text).split(":", 1)[1][:16]
    chunk = TranscriptChunk.from_text(
        chunk_id=seed,
        session_id_hash=_sid(),
        provider="codex",
        project="neurons",
        turn_start_index=0,
        turn_end_index=1,
        text=text,
    )
    return dm.build_conversation_chunk_document(chunk=chunk)


class FakeCouch:
    """Minimal in-process CouchDB simulating PUT/GET/_find/DELETE over the transport."""

    def __init__(self) -> None:
        self.dbs: dict[str, dict[str, dict]] = {}
        self.server_uuid = "fake-server-uuid-0001"
        self.instance_start_time = "0"
        self.find_bodies: list[dict] = []
        self.put_conflict_once = False
        self.put_conflict_always = False
        self._conflicted = False
        self.on_put_conflict = None
        self.on_before_document_put = None

    def __call__(self, method: str, url: str, headers: dict, body: bytes) -> ProxyResponse:
        path = urlparse(url).path
        query = urlparse(url).query
        parts = [p for p in path.split("/") if p]
        db = parts[0] if parts else ""

        if method == "GET" and len(parts) == 0:
            return self._json(200, {"uuid": self.server_uuid, "version": "3.4.0-fake"})

        if method == "GET" and len(parts) == 1:
            if db not in self.dbs:
                return self._json(404, {"error": "not_found"})
            return self._json(
                200,
                {
                    "db_name": db,
                    "instance_start_time": self.instance_start_time,
                    "update_seq": "1-fake",
                    "doc_count": len(self.dbs[db]),
                },
            )

        if method == "PUT" and len(parts) == 1:
            if db in self.dbs:
                return self._json(412, {"error": "file_exists"})
            self.dbs[db] = {}
            return self._json(201, {"ok": True})

        store = self.dbs.setdefault(db, {})

        if method == "POST" and len(parts) == 2 and parts[1] == "_find":
            return self._handle_find(store, body)

        if method == "POST" and len(parts) == 2 and parts[1] == "_all_docs":
            keys = [str(key) for key in json.loads(body.decode())["keys"]]
            # Stored ids stay percent-encoded because this fake never unquotes
            # the request path; index by the canonical id CouchDB returns.
            index = {unquote(stored): document for stored, document in store.items()}
            rows = []
            for key in keys:
                document = store.get(key) or index.get(key)
                if document is None:
                    rows.append({"id": key, "key": key, "error": "not_found"})
                else:
                    rows.append(
                        {
                            "id": key,
                            "key": key,
                            "value": {"rev": document.get("_rev")},
                            "doc": document,
                        }
                    )
            return self._json(200, {"rows": rows})

        if len(parts) == 3 and parts[1] == "_local":
            doc_id = f"_local/{parts[2]}"
            if method == "GET":
                doc = store.get(doc_id)
                return self._json(200, doc) if doc else self._json(404, {"error": "not_found"})
            if method == "PUT":
                incoming = json.loads(body.decode())
                current = store.get(doc_id)
                if current is not None and incoming.get("_rev") != current.get("_rev"):
                    return self._json(409, {"error": "conflict"})
                rev = "1-" + hashlib.sha256(body).hexdigest()[:8]
                incoming["_rev"] = rev
                incoming["_id"] = doc_id
                store[doc_id] = incoming
                return self._json(201, {"ok": True, "id": doc_id, "rev": rev})
            return self._json(400, {"error": "bad_request"})

        if len(parts) == 2:
            doc_id = parts[1]
            if method == "GET":
                doc = store.get(doc_id)
                return self._json(200, doc) if doc else self._json(404, {"error": "not_found"})
            if method == "PUT":
                incoming = json.loads(body.decode())
                if self.on_before_document_put is not None:
                    callback = self.on_before_document_put
                    self.on_before_document_put = None
                    callback(doc_id)
                if self.put_conflict_always or (self.put_conflict_once and not self._conflicted):
                    self._conflicted = True
                    if self.on_put_conflict is not None:
                        self.on_put_conflict(store, doc_id)
                    return self._json(409, {"error": "conflict"})
                current = store.get(doc_id)
                if current is not None and incoming.get("_rev") != current.get("_rev"):
                    return self._json(409, {"error": "conflict"})
                n = int(str(current["_rev"]).split("-")[0]) + 1 if current else 1
                rev = f"{n}-" + hashlib.sha256(body).hexdigest()[:8]
                incoming["_rev"] = rev
                store[doc_id] = incoming
                return self._json(201, {"ok": True, "id": doc_id, "rev": rev})
            if method == "DELETE":
                if doc_id in store:
                    del store[doc_id]
                    return self._json(200, {"ok": True})
                return self._json(404, {"error": "not_found"})

        return self._json(400, {"error": "bad_request"})

    @staticmethod
    def _json(status: int, payload: dict) -> ProxyResponse:
        return ProxyResponse(status_code=status, body=json.dumps(payload).encode("utf-8"))

    def _handle_find(self, store: dict[str, dict], body: bytes) -> ProxyResponse:
        request = json.loads(body.decode())
        self.find_bodies.append(request)

        docs = self._matching_docs(store, request["selector"])
        start = int(str(request.get("bookmark") or "0"))
        limit = int(request.get("limit") or len(docs) or 1)
        page = self._project_fields(docs[start:start + limit], request.get("fields") or [])

        payload = {"docs": page}
        if start + limit < len(docs):
            payload["bookmark"] = str(start + limit)
        return self._json(200, payload)

    @staticmethod
    def _matching_docs(store: dict[str, dict], selector: dict) -> list[dict]:
        return [
            doc
            for doc in sorted(store.values(), key=lambda item: str(item.get("_id") or ""))
            if all(doc.get(key) == value for key, value in selector.items())
        ]

    @staticmethod
    def _project_fields(docs: list[dict], fields: list[str]) -> list[dict]:
        if not fields:
            return docs
        return [{field: doc.get(field) for field in fields} for doc in docs]


def _store(fake: FakeCouch) -> CouchDBHttpSourceStore:
    return CouchDBHttpSourceStore(base_url="http://couch.test:5984", db="transcript_source", transport=fake)


def _pin_chunk(store: CouchDBHttpSourceStore) -> tuple[dict, dict, str]:
    session = _session_doc()
    chunk = _chunk_doc("pinned source")
    store.put(session)
    chunk_revision = store.put(chunk)
    activate_source_revision(store=store, session_id_hash=_sid())
    return session, chunk, chunk_revision.rev


def _active_snapshot_chunk(store: CouchDBHttpSourceStore) -> dict:
    resolved = resolve_active_source_revision(store=store, session_id_hash=_sid())
    assert len(resolved.conversation_chunks) == 1
    return resolved.conversation_chunks[0]


def test_satisfies_protocol():
    assert isinstance(_store(FakeCouch()), CouchDBSourceStore)


def test_get_many_pages_keys_and_reports_missing_documents():
    store = _store(FakeCouch())
    session = _session_doc()
    chunk = _chunk_doc("batched body")
    store.put(session)
    store.put(chunk)

    docs = store.get_many([session["_id"], chunk["_id"], "transcript_session:missing"], page_size=2)

    assert docs[session["_id"]]["doc_type"] == dm.SourceDocType.TRANSCRIPT_SESSION
    assert docs[chunk["_id"]]["_id"] == chunk["_id"]
    assert docs["transcript_session:missing"] is None


def test_ensure_database():
    fake = FakeCouch()
    store = _store(fake)
    store.ensure_database()
    assert "transcript_source" in fake.dbs
    store.ensure_database()  # idempotent (412 tolerated)


def test_ensure_database_creates_identity_sentinel_once():
    fake = FakeCouch()
    store = _store(fake)
    store.ensure_database()
    sentinel = fake.dbs["transcript_source"]["_local/neurons-db-instance-v1"]
    first_uuid = sentinel["sentinel_uuid"]
    assert first_uuid
    store.ensure_database()
    assert fake.dbs["transcript_source"]["_local/neurons-db-instance-v1"]["sentinel_uuid"] == first_uuid


def test_get_db_identity_binds_sentinel_and_server_uuid():
    fake = FakeCouch()
    store = _store(fake)
    store.ensure_database()
    first = store.get_db_identity()
    assert first["instance_start_time"] == "0"
    assert first["db_instance_id"]
    # Replacement DB at same URL/name/server: same instance_start_time "0", new sentinel.
    fake.dbs["transcript_source"] = {}
    store.ensure_database()
    second = store.get_db_identity()
    assert second["instance_start_time"] == "0"
    assert second["db_instance_id"] != first["db_instance_id"]


def test_get_db_identity_without_sentinel_is_unbound():
    fake = FakeCouch()
    fake.dbs["transcript_source"] = {}
    store = _store(fake)
    ident = store.get_db_identity()
    assert ident["instance_start_time"] == "0"
    assert ident["db_instance_id"] == ""


def test_put_then_get_roundtrip():
    fake = FakeCouch()
    store = _store(fake)
    store.ensure_database()
    doc = _session_doc()
    rev = store.put(doc)
    assert rev.outcome == "accepted"
    assert rev.rev.startswith("1-")
    got = store.get(doc["_id"])
    assert got["doc_type"] == dm.SourceDocType.TRANSCRIPT_SESSION
    assert got["_rev"] == rev.rev


def test_iter_by_type_retries_oversized_page_with_smaller_limit():
    oversized_bytes = 8 * 1024 * 1024 + 1
    calls = []

    def transport(method, url, headers, body):
        request = json.loads(body.decode("utf-8"))
        calls.append(request)
        if len(calls) == 1:
            return ProxyResponse(200, b"x" * oversized_bytes, {})
        if len(calls) == 2:
            return ProxyResponse(
                200,
                json.dumps({"docs": [{"_id": "small-page"}], "bookmark": "page-1"}).encode(),
                {},
            )
        return ProxyResponse(200, json.dumps({"docs": [], "bookmark": "page-1"}).encode(), {})

    store = CouchDBHttpSourceStore(
        base_url="http://couch.test:5984",
        db="transcript_source",
        transport=transport,
    )

    docs = list(store.iter_by_type("transcript_session", limit=300, page_size=256))

    assert docs == [{"_id": "small-page"}]
    assert [request["limit"] for request in calls] == [256, 128, 128]
    assert "bookmark" not in calls[0]
    assert "bookmark" not in calls[1]
    assert calls[2]["bookmark"] == "page-1"


def test_iter_by_type_fails_closed_when_single_document_page_exceeds_byte_limit():
    def transport(_method, _url, _headers, _body):
        return ProxyResponse(200, b"x" * (8 * 1024 * 1024 + 1), {})

    store = CouchDBHttpSourceStore(
        base_url="http://couch.test:5984",
        db="transcript_source",
        transport=transport,
    )

    with pytest.raises(CouchDBResponseTooLarge):
        list(store.iter_by_type("transcript_session", limit=1, page_size=1))


def test_iter_by_type_transport_reads_only_page_limit_plus_one(monkeypatch):
    class OversizedResponse:
        status = 200
        headers = {}

        def __init__(self):
            self.read_sizes = []

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def read(self, size=-1):
            self.read_sizes.append(size)
            return b"x" * size

    response = OversizedResponse()
    monkeypatch.setattr(urllib.request, "urlopen", lambda *_args, **_kwargs: response)
    store = CouchDBHttpSourceStore(base_url="http://couch.test:5984", db="transcript_source")

    with pytest.raises(CouchDBResponseTooLarge):
        list(store.iter_by_type("transcript_session", limit=1, page_size=1))

    assert response.read_sizes == [couchdb_http_store.COUCHDB_FIND_MAX_PAGE_RESPONSE_BYTES + 1]


def test_bounded_get_reads_only_limit_plus_one_before_json_decode(monkeypatch):
    class OversizedResponse:
        status = 200
        headers = {}

        def __init__(self):
            self.read_sizes = []

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def read(self, size=-1):
            self.read_sizes.append(size)
            return b"x" * (size if size >= 0 else 4096)

    response = OversizedResponse()
    monkeypatch.setattr(urllib.request, "urlopen", lambda *_args, **_kwargs: response)
    store = CouchDBHttpSourceStore(base_url="http://couch.test:5984", db="transcript_source")

    with pytest.raises(CouchDBResponseTooLarge):
        store.get_bounded("large-manifest", max_response_bytes=64)

    assert response.read_sizes == [65]


def test_head_document_size_uses_content_length_header():
    calls: list[tuple[str, str]] = []

    def transport(method, url, headers, body):
        calls.append((method, url))
        return ProxyResponse(200, b"", {"Content-Length": "12345"})

    store = CouchDBHttpSourceStore(
        base_url="http://couch.test:5984",
        db="transcript_source",
        transport=transport,
    )

    assert store.head_document_size("some-doc") == 12345
    assert calls[0][0] == "HEAD"
    assert "some-doc" in calls[0][1]


def test_head_document_size_fail_open_returns_none():
    responses = [
        ProxyResponse(404, b'{"error":"not_found"}', {"Content-Length": "999"}),
        ProxyResponse(200, b"", {}),
        ProxyResponse(200, b"", {"content-length": "not-a-number"}),
        ProxyResponse(200, b"", {"Content-Length": "-1"}),
    ]
    for response in responses:
        store = CouchDBHttpSourceStore(
            base_url="http://couch.test:5984",
            db="transcript_source",
            transport=lambda *args, _response=response, **kwargs: _response,
        )
        assert store.head_document_size("doc") is None

    def failing_transport(method, url, headers, body):
        raise CouchDBError("connection failed")

    store = CouchDBHttpSourceStore(
        base_url="http://couch.test:5984",
        db="transcript_source",
        transport=failing_transport,
    )
    assert store.head_document_size("doc") is None


def test_put_is_idempotent_for_identical_content():
    fake = FakeCouch()
    store = _store(fake)
    store.ensure_database()
    first = store.put(_chunk_doc("same body"))
    second = store.put(_chunk_doc("same body"))
    assert second.outcome == "duplicate"
    assert second.rev == first.rev


def test_put_update_uses_rev_and_resolves():
    fake = FakeCouch()
    store = _store(fake)
    store.ensure_database()
    first = store.put(_chunk_doc("original"))
    changed = _chunk_doc("original")
    changed["body"] = "edited public body"
    changed["content_hash"] = dm.sha256_hash("edited public body")
    second = store.put(changed)
    assert second.outcome == "conflict_resolved"
    assert second.rev.startswith("2-")
    assert store.get(changed["_id"])["body"] == "edited public body"


@pytest.mark.parametrize("scope_kind", ("snapshot", "current"))
def test_unpublished_revision_scoped_source_copy_rejects_changed_put_and_conditional_mutation(
    scope_kind: str,
):
    fake = FakeCouch()
    store = _store(fake)
    store.ensure_database()
    source = _chunk_doc("unpublished revision-scoped source")
    snapshot = build_revision_scoped_source_documents(
        documents=(source,),
        source_snapshot_hash=dm.sha256_hash("unpublished revision source set"),
        scope_kind=scope_kind,
    )[0]

    first = store.put(snapshot)
    before = store.get(snapshot["_id"])
    assert before is not None
    assert store.get(dm.active_source_revision_pointer_doc_id(_sid())) is None

    duplicate = store.put(snapshot)
    conditional_duplicate = store.put_if_revision(snapshot, expected_rev=first.rev)
    changed = dict(snapshot)
    changed["body"] = "changed unpublished revision-scoped source"
    changed["content_hash"] = dm.sha256_hash(changed["body"])

    assert duplicate.outcome == "duplicate"
    assert duplicate.rev == first.rev
    assert conditional_duplicate.outcome == "duplicate"
    assert conditional_duplicate.rev == first.rev
    with pytest.raises(SourceStoreConflict, match="immutable source document"):
        store.put(changed)
    with pytest.raises(SourceStoreConflict, match="immutable source document"):
        store.put_if_revision(changed, expected_rev=first.rev)
    assert store.get(snapshot["_id"]) == before


@pytest.mark.parametrize("scope_kind", ("snapshot", "current"))
def test_unpublished_revision_scoped_source_copy_cannot_be_deleted(scope_kind: str):
    fake = FakeCouch()
    store = _store(fake)
    store.ensure_database()
    source = _chunk_doc("unpublished immutable source copy")
    snapshot = build_revision_scoped_source_documents(
        documents=(source,),
        source_snapshot_hash=dm.sha256_hash("unpublished immutable source set"),
        scope_kind=scope_kind,
    )[0]
    store.put(snapshot)

    with pytest.raises(SourceStoreConflict, match="immutable"):
        store.delete(snapshot["_id"])
    assert store.get(snapshot["_id"]) is not None


def test_store_rejects_noncanonical_active_source_revision_pointer_id():
    fake = FakeCouch()
    store = _store(fake)
    store.ensure_database()

    with pytest.raises(SourceStoreError, match="active source revision pointer id is invalid"):
        store.put(
            {
                "_id": f"{dm.SourceDocType.ACTIVE_SOURCE_REVISION}:rogue",
                "doc_type": dm.SourceDocType.ACTIVE_SOURCE_REVISION,
                "session_id_hash": _sid(),
            }
        )


def test_active_snapshot_rejects_changed_put_and_conditional_put_for_its_origin():
    fake = FakeCouch()
    store = _store(fake)
    store.ensure_database()
    _session, origin_chunk, _origin_chunk_rev = _pin_chunk(store)
    chunk = _active_snapshot_chunk(store)
    chunk_rev = str(chunk["_rev"])
    before = store.get(chunk["_id"])
    assert before is not None

    duplicate = store.put(chunk)
    conditional_duplicate = store.put_if_revision(chunk, expected_rev=chunk_rev)
    changed = dict(chunk)
    changed["body"] = "changed public-safe pinned source"
    changed["content_hash"] = dm.sha256_hash(changed["body"])

    assert duplicate.outcome == "duplicate"
    assert duplicate.rev == chunk_rev
    assert conditional_duplicate.outcome == "duplicate"
    assert conditional_duplicate.rev == chunk_rev
    with pytest.raises(SourceStoreConflict, match="revision member"):
        store.put(changed)
    with pytest.raises(SourceStoreConflict, match="revision member"):
        store.put_if_revision(changed, expected_rev=chunk_rev)
    assert store.get(chunk["_id"]) == before

    changed_origin = dict(origin_chunk)
    changed_origin["body"] = "changed public-safe mutable origin"
    changed_origin["content_hash"] = dm.sha256_hash(changed_origin["body"])
    with pytest.raises(SourceStoreConflict, match="explicit successor"):
        store.put(changed_origin)


def test_delete_rejects_active_revision_control_member_and_source_documents():
    for protected_kind in ("pointer", "manifest", "member", "source"):
        fake = FakeCouch()
        store = _store(fake)
        store.ensure_database()
        _session, _origin_chunk, _origin_chunk_rev = _pin_chunk(store)
        resolved = resolve_active_source_revision(store=store, session_id_hash=_sid())
        assert resolved.manifest_id is not None
        manifest = store.get(resolved.manifest_id)
        assert manifest is not None
        active_chunk = _active_snapshot_chunk(store)
        protected_document_ids = {
            "pointer": dm.active_source_revision_pointer_doc_id(_sid()),
            "manifest": resolved.manifest_id,
            "member": manifest["members"][0]["member_id"],
            "source": active_chunk["_id"],
        }
        document_id = protected_document_ids[protected_kind]
        before = store.get(document_id)
        with pytest.raises(SourceStoreConflict, match="active source revision"):
            store.delete(document_id)
        assert store.get(document_id) == before

    fake = FakeCouch()
    store = _store(fake)
    store.ensure_database()
    _pin_chunk(store)
    resolved = resolve_active_source_revision(store=store, session_id_hash=_sid())
    inactive = _chunk_doc("unreferenced source remains deletable")
    store.put(inactive)
    assert store.delete(inactive["_id"]) is True
    assert store.get(inactive["_id"]) is None
    assert resolve_active_source_revision(store=store, session_id_hash=_sid()) == resolved


def test_delete_fails_closed_when_active_pointer_is_corrupt():
    fake = FakeCouch()
    store = _store(fake)
    store.ensure_database()
    _pin_chunk(store)
    inactive = _chunk_doc("unreferenced source with corrupt active pointer")
    store.put(inactive)
    pointer_id = dm.active_source_revision_pointer_doc_id(_sid())
    pointer = next(
        document
        for document in fake.dbs["transcript_source"].values()
        if document.get("_id") == pointer_id
    )
    pointer["manifest_id"] = "source_revision_manifest:missing"

    with pytest.raises(SourceStoreConflict, match="active source revision is invalid"):
        store.delete(inactive["_id"])
    assert store.get(inactive["_id"]) is not None


def test_staged_revision_member_does_not_block_source_write_before_pointer_exists():
    fake = FakeCouch()
    store = _store(fake)
    store.ensure_database()
    _session, chunk, _chunk_rev = _pin_chunk(store)
    pointer_id = dm.active_source_revision_pointer_doc_id(_sid())
    pointer_key = next(
        key
        for key, document in fake.dbs["transcript_source"].items()
        if document.get("_id") == pointer_id
    )
    del fake.dbs["transcript_source"][pointer_key]

    changed = dict(chunk)
    changed["body"] = "changed while activation is still staging"
    changed["content_hash"] = dm.sha256_hash(changed["body"])

    revision = store.put(changed)

    assert revision.outcome == "conflict_resolved"
    assert store.get(changed["_id"])["body"] == changed["body"]


@pytest.mark.parametrize(
    "corrupt_active_control",
    (
        lambda pointer, _manifest: pointer.pop("manifest_id"),
        lambda pointer, _manifest: pointer.update(
            {"manifest_id": "source_revision_manifest:missing"}
        ),
        lambda _pointer, manifest: manifest.update({"members": "corrupt"}),
    ),
)
def test_incomplete_active_control_rejects_source_write(corrupt_active_control):
    fake = FakeCouch()
    store = _store(fake)
    store.ensure_database()
    _session, chunk, _chunk_rev = _pin_chunk(store)
    pointer_id = dm.active_source_revision_pointer_doc_id(_sid())
    documents = fake.dbs["transcript_source"].values()
    pointer = next(document for document in documents if document.get("_id") == pointer_id)
    manifest = next(
        document
        for document in fake.dbs["transcript_source"].values()
        if document.get("_id") == pointer["manifest_id"]
    )
    corrupt_active_control(pointer, manifest)
    changed = dict(chunk)
    changed["body"] = "must not bypass incomplete active control"
    changed["content_hash"] = dm.sha256_hash(changed["body"])

    with pytest.raises(SourceStoreConflict, match="active source revision"):
        store.put(changed)

    assert store.get(chunk["_id"])["body"] == chunk["body"]


@pytest.mark.parametrize(
    "corrupt_active_control",
    (
        lambda pointer, _manifest: pointer.pop("manifest_id"),
        lambda pointer, _manifest: pointer.update(
            {"manifest_id": "source_revision_manifest:missing"}
        ),
        lambda _pointer, manifest: manifest.update({"members": "corrupt"}),
    ),
)
def test_incomplete_active_control_rejects_new_source_append_but_not_exact_duplicate(
    corrupt_active_control,
):
    fake = FakeCouch()
    store = _store(fake)
    store.ensure_database()
    _session, _chunk, _chunk_rev = _pin_chunk(store)
    existing_append = _chunk_doc("unreferenced append before control corruption")
    first = store.put_if_absent(existing_append)
    pointer_id = dm.active_source_revision_pointer_doc_id(_sid())
    pointer = next(
        document
        for document in fake.dbs["transcript_source"].values()
        if document.get("_id") == pointer_id
    )
    manifest = next(
        document
        for document in fake.dbs["transcript_source"].values()
        if document.get("_id") == pointer["manifest_id"]
    )
    corrupt_active_control(pointer, manifest)
    new_append = _chunk_doc("must not append through incomplete active control")

    duplicate = store.put_if_absent(existing_append)
    with pytest.raises(SourceStoreConflict, match="active source revision"):
        store.put_if_absent(new_append)

    assert first.outcome == "accepted"
    assert duplicate.outcome == "duplicate"
    assert duplicate.rev == first.rev
    assert store.get(new_append["_id"]) is None


def test_active_snapshot_rejects_temporal_patch_but_allows_unreferenced_additive_write():
    fake = FakeCouch()
    store = _store(fake)
    store.ensure_database()
    _session, _origin_chunk, _origin_chunk_rev = _pin_chunk(store)
    chunk = _active_snapshot_chunk(store)
    chunk_rev = str(chunk["_rev"])

    temporal_duplicate = store.patch_observed_time_if_content_hash(
        doc_id=chunk["_id"],
        expected_content_hash=chunk["content_hash"],
        expected_rev=chunk_rev,
        observed_at_start=str(chunk.get("observed_at_start") or ""),
        observed_at_end=str(chunk.get("observed_at_end") or ""),
    )

    assert temporal_duplicate.outcome == "duplicate"
    assert temporal_duplicate.rev == chunk_rev
    with pytest.raises(SourceStoreConflict, match="revision member"):
        store.patch_observed_time_if_content_hash(
            doc_id=chunk["_id"],
            expected_content_hash=chunk["content_hash"],
            expected_rev=chunk_rev,
            observed_at_start="2026-07-09T10:00:00Z",
            observed_at_end="2026-07-09T10:30:00Z",
        )

    additive = _chunk_doc("additive source after pin")
    accepted = store.put_if_absent(additive)
    duplicate = store.put_if_absent(additive)
    assert accepted.outcome == "accepted"
    assert duplicate.outcome == "duplicate"


def test_http_pointer_can_publish_after_temporal_guard_before_raw_put():
    """CouchDB's separate pointer GET and source PUT are not one transaction."""

    fake = FakeCouch()
    store = _store(fake)
    store.ensure_database()
    session = _session_doc()
    chunk = _chunk_doc("http pointer race source")
    store.put(session)
    original = store.put(chunk)

    def publish_pointer_before_put(document_id: str) -> None:
        assert document_id.endswith(chunk["_id"].split(":", 1)[1].replace(":", "%3A"))
        activate_source_revision(store=store, session_id_hash=_sid())

    fake.on_before_document_put = publish_pointer_before_put
    patched = store.patch_observed_time_if_content_hash(
        doc_id=chunk["_id"],
        expected_content_hash=chunk["content_hash"],
        expected_rev=original.rev,
        observed_at_start="2026-07-09T10:00:00Z",
        observed_at_end="2026-07-09T10:30:00Z",
    )

    raw_origin = store.get(chunk["_id"])
    active = resolve_active_source_revision(store=store, session_id_hash=_sid())
    assert patched.outcome == "conflict_resolved"
    assert raw_origin is not None
    assert raw_origin["observed_at_start"] == "2026-07-09T10:00:00Z"
    assert active.conversation_chunks[0]["observed_at_start"] == ""


def test_put_retries_once_on_conflict():
    fake = FakeCouch()
    fake.put_conflict_once = True
    store = _store(fake)
    store.ensure_database()
    rev = store.put(_session_doc())
    assert rev.outcome == "accepted"
    assert rev.rev  # succeeded after one 409 retry


def test_conditional_temporal_patch_preserves_body_and_content_hash():
    fake = FakeCouch()
    store = _store(fake)
    store.ensure_database()
    document = _chunk_doc("stable body")
    first = store.put(document)

    patched = store.patch_observed_time_if_content_hash(
        doc_id=document["_id"],
        expected_content_hash=document["content_hash"],
        expected_rev=first.rev,
        observed_at_start="2026-07-09T10:00:00Z",
        observed_at_end="2026-07-09T10:30:00Z",
    )

    current = store.get(document["_id"])
    assert current is not None
    assert patched.rev != first.rev
    assert current["body"] == document["body"]
    assert current["content_hash"] == document["content_hash"]
    assert current["observed_at_start"] == "2026-07-09T10:00:00Z"


def test_conditional_temporal_patch_recovers_legacy_locator_when_times_already_match():
    fake = FakeCouch()
    store = _store(fake)
    store.ensure_database()
    document = _chunk_doc("legacy locator recovery")
    document["observed_at_start"] = "2026-07-09T10:00:00Z"
    document["observed_at_end"] = "2026-07-09T10:30:00Z"
    first = store.put(document)
    replacement_locator_hash = dm.build_source_locator_hash("legacy-locator")

    patched = store.patch_observed_time_if_content_hash(
        doc_id=document["_id"],
        expected_content_hash=document["content_hash"],
        expected_rev=first.rev,
        observed_at_start=document["observed_at_start"],
        observed_at_end=document["observed_at_end"],
        expected_source_locator_hash="",
        replacement_source_locator_hash=replacement_locator_hash,
    )

    current = store.get(document["_id"])
    assert current is not None
    assert patched.rev != first.rev
    assert current["observed_at_start"] == document["observed_at_start"]
    assert current["observed_at_end"] == document["observed_at_end"]
    assert current["source_locator_hash"] == replacement_locator_hash

    duplicate = store.patch_observed_time_if_content_hash(
        doc_id=document["_id"],
        expected_content_hash=document["content_hash"],
        expected_rev=patched.rev,
        observed_at_start=document["observed_at_start"],
        observed_at_end=document["observed_at_end"],
        expected_source_locator_hash=replacement_locator_hash,
        replacement_source_locator_hash=replacement_locator_hash,
    )

    assert duplicate.outcome == "duplicate"
    assert duplicate.rev == patched.rev


def test_conditional_temporal_patch_rejects_legacy_locator_cas_drift():
    fake = FakeCouch()
    store = _store(fake)
    store.ensure_database()
    document = _chunk_doc("legacy locator cas drift")
    document["source_locator_hash"] = dm.build_source_locator_hash("current-locator")
    first = store.put(document)

    with pytest.raises(SourceStoreConflict, match="locator changed"):
        store.patch_observed_time_if_content_hash(
            doc_id=document["_id"],
            expected_content_hash=document["content_hash"],
            expected_rev=first.rev,
            observed_at_start="2026-07-09T10:00:00Z",
            observed_at_end="2026-07-09T10:30:00Z",
            expected_source_locator_hash="",
            replacement_source_locator_hash=dm.build_source_locator_hash("replacement-locator"),
        )


def test_conditional_temporal_patch_rejects_invalid_legacy_locator_replacement():
    fake = FakeCouch()
    store = _store(fake)
    store.ensure_database()
    document = _chunk_doc("invalid legacy locator replacement")
    first = store.put(document)

    with pytest.raises(ValueError, match="replacement_source_locator_hash"):
        store.patch_observed_time_if_content_hash(
            doc_id=document["_id"],
            expected_content_hash=document["content_hash"],
            expected_rev=first.rev,
            observed_at_start="2026-07-09T10:00:00Z",
            observed_at_end="2026-07-09T10:30:00Z",
            expected_source_locator_hash="",
            replacement_source_locator_hash="",
        )


def test_conditional_temporal_patch_does_not_retry_a_revision_conflict():
    fake = FakeCouch()
    store = _store(fake)
    store.ensure_database()
    document = _chunk_doc("stable body")
    first = store.put(document)
    fake.put_conflict_once = True
    fake._conflicted = False

    with pytest.raises(SourceStoreConflict):
        store.patch_observed_time_if_content_hash(
            doc_id=document["_id"],
            expected_content_hash=document["content_hash"],
            expected_rev=first.rev,
            observed_at_start="2026-07-09T10:00:00Z",
            observed_at_end="2026-07-09T10:30:00Z",
        )

    current = store.get(document["_id"])
    assert current is not None
    assert current["_rev"] == first.rev
    assert current["observed_at_start"] == ""


def test_conditional_put_does_not_retry_a_revision_conflict():
    fake = FakeCouch()
    store = _store(fake)
    store.ensure_database()
    document = _session_doc()
    first = store.put(document)
    changed = dict(document)
    changed["materialized_at"] = "2026-07-16T03:00:00Z"
    fake.put_conflict_once = True
    fake._conflicted = False

    with pytest.raises(SourceStoreConflict):
        store.put_if_revision(changed, expected_rev=first.rev)

    current = store.get(document["_id"])
    assert current is not None
    assert current["_rev"] == first.rev
    assert current["materialized_at"] == ""


def test_session_aggregate_conflict_rereads_and_remerges_projector_currentness():
    fake = FakeCouch()
    store = _store(fake)
    store.ensure_database()
    existing = _session_doc()
    existing.update(
        {
            "started_at": "2026-07-09T10:00:00Z",
            "ended_at": "2026-07-09T11:00:00Z",
            "observed_at_start": "2026-07-09T10:00:00Z",
            "observed_at_end": "2026-07-09T11:00:00Z",
            "materialized_at": "2026-07-15T01:00:00Z",
            "source_hash": dm.sha256_hash("old-projector-state"),
            "source_status": "materialized",
        }
    )
    store.put(existing)

    concurrent_source_hash = dm.sha256_hash("concurrent-projector-state")

    def _commit_concurrent_projection(documents: dict[str, dict], doc_id: str) -> None:
        current = dict(documents[doc_id])
        current.update(
            {
                "_rev": "2-concurrent-projector",
                "materialized_at": "2026-07-16T02:00:00Z",
                "source_hash": concurrent_source_hash,
                "source_status": "materialized",
            }
        )
        documents[doc_id] = current

    fake.put_conflict_once = True
    fake.on_put_conflict = _commit_concurrent_projection
    incoming = _session_doc()
    incoming.update(
        {
            "started_at": "2026-07-09T09:00:00Z",
            "ended_at": "2026-07-09T13:00:00Z",
            "observed_at_start": "2026-07-09T09:00:00Z",
            "observed_at_end": "2026-07-09T13:00:00Z",
        }
    )

    revision = upsert_transcript_session_aggregate(store=store, incoming=incoming)

    current = store.get(existing["_id"])
    assert current is not None
    assert revision.outcome == "conflict_resolved"
    assert current["_rev"].startswith("3-")
    assert current["started_at"] == "2026-07-09T09:00:00Z"
    assert current["ended_at"] == "2026-07-09T13:00:00Z"
    assert current["observed_at_start"] == "2026-07-09T09:00:00Z"
    assert current["observed_at_end"] == "2026-07-09T13:00:00Z"
    assert current["materialized_at"] == "2026-07-16T02:00:00Z"
    assert current["source_hash"] == concurrent_source_hash
    assert current["source_status"] == "materialized"


def test_session_aggregate_merge_adds_project_provenance_to_legacy_document():
    fake = FakeCouch()
    store = _store(fake)
    store.ensure_database()
    existing = _session_doc()
    assert "project_provenance" not in existing
    store.put(existing)
    incoming = _session_doc()
    incoming["project_provenance"] = "provider_metadata"
    incoming["observed_at_end"] = "2026-07-09T13:00:00Z"

    revision = upsert_transcript_session_aggregate(store=store, incoming=incoming)

    current = store.get(existing["_id"])
    assert current is not None
    assert revision.outcome == "conflict_resolved"
    assert current["project_provenance"] == "provider_metadata"
    assert current["observed_at_end"] == "2026-07-09T13:00:00Z"


def test_session_aggregate_merge_does_not_erase_provenance_for_legacy_incoming():
    fake = FakeCouch()
    store = _store(fake)
    store.ensure_database()
    existing = _session_doc()
    existing["project_provenance"] = "payload_workspace"
    existing["materialized_at"] = "2026-07-16T02:00:00Z"
    store.put(existing)
    incoming = _session_doc()
    incoming["observed_at_end"] = "2026-07-09T13:00:00Z"

    upsert_transcript_session_aggregate(store=store, incoming=incoming)

    current = store.get(existing["_id"])
    assert current is not None
    assert current["project_provenance"] == "payload_workspace"
    assert current["materialized_at"] == "2026-07-16T02:00:00Z"


def test_session_aggregate_merge_prefers_stronger_project_provenance_evidence():
    fake = FakeCouch()
    store = _store(fake)
    store.ensure_database()
    existing = _session_doc()
    existing["project_provenance"] = "cli_fallback"
    store.put(existing)
    incoming = _session_doc()
    incoming["project_provenance"] = "payload_workspace"

    upsert_transcript_session_aggregate(store=store, incoming=incoming)
    current = store.get(existing["_id"])
    assert current is not None
    assert current["project_provenance"] == "payload_workspace"

    weaker = _session_doc()
    weaker["project_provenance"] = "cli_fallback"
    upsert_transcript_session_aggregate(store=store, incoming=weaker)
    current = store.get(existing["_id"])
    assert current is not None
    assert current["project_provenance"] == "payload_workspace"


def test_session_aggregate_conflict_retry_is_bounded_and_fail_closed():
    fake = FakeCouch()
    store = _store(fake)
    store.ensure_database()
    existing = _session_doc()
    store.put(existing)
    fake.put_conflict_always = True
    incoming = _session_doc()
    incoming["observed_at_end"] = "2026-07-09T13:00:00Z"

    with pytest.raises(SourceStoreConflict):
        store.merge_transcript_session_aggregate(incoming=incoming, max_attempts=2)

    current = store.get(existing["_id"])
    assert current is not None
    assert current["observed_at_end"] == ""


def test_find_by_session_filters_by_doc_type():
    fake = FakeCouch()
    store = _store(fake)
    store.ensure_database()
    store.put(_session_doc())
    store.put(_chunk_doc("a"))
    store.put(_chunk_doc("b"))
    chunks = store.find_by_session(session_id_hash=_sid(), doc_type=dm.SourceDocType.CONVERSATION_CHUNK)
    assert len(chunks) == 2
    everything = store.find_by_session(session_id_hash=_sid())
    assert len(everything) == 3


def test_find_by_session_retries_oversized_page_with_smaller_limit():
    oversized_bytes = 8 * 1024 * 1024 + 1
    calls = []

    def transport(method, url, headers, body):
        request = json.loads(body.decode("utf-8"))
        calls.append(request)
        if len(calls) == 1:
            return ProxyResponse(200, b"x" * oversized_bytes, {})
        return ProxyResponse(200, json.dumps({"docs": [], "bookmark": "end"}).encode(), {})

    store = CouchDBHttpSourceStore(
        base_url="http://couch.test:5984",
        db="transcript_source",
        transport=transport,
    )

    assert store.find_by_session(session_id_hash=_sid()) == []
    assert [call["limit"] for call in calls] == [10000, 5000]


def test_find_by_session_fails_closed_when_single_document_exceeds_byte_limit():
    def transport(_method, _url, _headers, _body):
        return ProxyResponse(200, b"x" * (8 * 1024 * 1024 + 1), {})

    store = CouchDBHttpSourceStore(
        base_url="http://couch.test:5984",
        db="transcript_source",
        transport=transport,
    )

    with pytest.raises(CouchDBResponseTooLarge):
        store.find_by_session(session_id_hash=_sid())


def test_find_by_session_follows_bookmarks_past_ten_thousand_documents():
    fake = FakeCouch()
    store = _store(fake)
    store.ensure_database()
    fake.dbs["transcript_source"].update(
        {
            f"conversation_chunk:{index:05d}": {
                "_id": f"conversation_chunk:{index:05d}",
                "doc_type": dm.SourceDocType.CONVERSATION_CHUNK,
                "session_id_hash": _sid(),
            }
            for index in range(10_001)
        }
    )

    documents = store.find_by_session(session_id_hash=_sid())

    assert len(documents) == 10_001
    assert documents[0]["_id"] == "conversation_chunk:00000"
    assert documents[-1]["_id"] == "conversation_chunk:10000"


def test_find_by_type_follows_bookmark_pages_and_applies_selector_fields():
    fake = FakeCouch()
    store = _store(fake)
    store.ensure_database()
    fake.dbs["transcript_source"].update(
        {
            "transcript_session:1": {
                "_id": "transcript_session:1",
                "doc_type": dm.SourceDocType.TRANSCRIPT_SESSION,
                "session_id_hash": "s1",
                "project": "neurons",
                "provider": "codex",
                "ignored": "x",
            },
            "transcript_session:2": {
                "_id": "transcript_session:2",
                "doc_type": dm.SourceDocType.TRANSCRIPT_SESSION,
                "session_id_hash": "s2",
                "project": "neurons",
                "provider": "codex",
                "ignored": "x",
            },
            "transcript_session:3": {
                "_id": "transcript_session:3",
                "doc_type": dm.SourceDocType.TRANSCRIPT_SESSION,
                "session_id_hash": "s3",
                "project": "neurons",
                "provider": "codex",
                "ignored": "x",
            },
            "transcript_session:other": {
                "_id": "transcript_session:other",
                "doc_type": dm.SourceDocType.TRANSCRIPT_SESSION,
                "session_id_hash": "other",
                "project": "other",
                "provider": "codex",
            },
        }
    )

    docs = store.find_by_type(
        dm.SourceDocType.TRANSCRIPT_SESSION,
        fields=["_id", "session_id_hash"],
        selector={"project": "neurons", "provider": "codex"},
        page_size=2,
    )

    assert docs == [
        {"_id": "transcript_session:1", "session_id_hash": "s1"},
        {"_id": "transcript_session:2", "session_id_hash": "s2"},
        {"_id": "transcript_session:3", "session_id_hash": "s3"},
    ]
    assert fake.find_bodies == [
        {
            "selector": {
                "doc_type": dm.SourceDocType.TRANSCRIPT_SESSION,
                "project": "neurons",
                "provider": "codex",
            },
            "limit": 2,
            "fields": ["_id", "session_id_hash"],
        },
        {
            "selector": {
                "doc_type": dm.SourceDocType.TRANSCRIPT_SESSION,
                "project": "neurons",
                "provider": "codex",
            },
            "limit": 2,
            "fields": ["_id", "session_id_hash"],
            "bookmark": "2",
        },
    ]


def test_find_by_type_limit_stops_pagination_after_requested_docs():
    fake = FakeCouch()
    store = _store(fake)
    store.ensure_database()
    for i in range(5):
        fake.dbs["transcript_source"][f"transcript_session:{i}"] = {
            "_id": f"transcript_session:{i}",
            "doc_type": dm.SourceDocType.TRANSCRIPT_SESSION,
            "session_id_hash": f"s{i}",
            "project": "neurons",
            "provider": "codex",
        }

    docs = store.find_by_type(
        dm.SourceDocType.TRANSCRIPT_SESSION,
        fields=["session_id_hash"],
        limit=3,
        page_size=2,
    )

    assert docs == [{"session_id_hash": "s0"}, {"session_id_hash": "s1"}, {"session_id_hash": "s2"}]
    assert [body["limit"] for body in fake.find_bodies] == [2, 1]


def test_delete():
    fake = FakeCouch()
    store = _store(fake)
    store.ensure_database()
    doc = _session_doc()
    store.put(doc)
    assert store.delete(doc["_id"]) is True
    assert store.get(doc["_id"]) is None
    assert store.delete(doc["_id"]) is False


def test_rejects_non_couchdb_owned_doc_type():
    store = _store(FakeCouch())
    store.ensure_database()
    with pytest.raises(dm.OwnershipViolation):
        store.put({"_id": "x:1", "doc_type": "transcript-memory", "session_id_hash": _sid()})


def test_http_error_raises():
    def boom(method, url, headers, body):
        return ProxyResponse(status_code=500, body=b'{"error":"server"}')

    store = CouchDBHttpSourceStore(base_url="http://couch.test:5984", db="x", transport=boom)
    with pytest.raises(CouchDBError):
        store.get("transcript_session:abc")


def test_completed_transport_response_is_not_discarded_after_deadline(monkeypatch):
    clock = {"now": 9.0}

    def completed_transport(method, url, headers, body):
        _ = method, url, headers, body
        clock["now"] = 11.0
        return ProxyResponse(status_code=201, body=b'{"ok":true}')

    monkeypatch.setattr(couchdb_http_store.time, "monotonic", lambda: clock["now"])
    store = CouchDBHttpSourceStore(
        base_url="http://couch.test:5984",
        db="x",
        transport=completed_transport,
        deadline_monotonic=10.0,
    )

    status, payload = store._request("PUT", "/x")

    assert status == 201
    assert payload == {"ok": True}


def test_expired_deadline_still_blocks_before_transport(monkeypatch):
    called = False

    def transport(method, url, headers, body):
        nonlocal called
        _ = method, url, headers, body
        called = True
        return ProxyResponse(status_code=201, body=b'{"ok":true}')

    monkeypatch.setattr(couchdb_http_store.time, "monotonic", lambda: 10.0)
    store = CouchDBHttpSourceStore(
        base_url="http://couch.test:5984",
        db="x",
        transport=transport,
        deadline_monotonic=10.0,
    )

    with pytest.raises(CouchDBError, match="operation deadline exceeded"):
        store._request("PUT", "/x")

    assert called is False


def test_http_aggregate_merge_propagates_contract_violation_without_put():
    fake = FakeCouch()
    store = _store(fake)
    store.ensure_database()
    stored = store.put(_session_doc())

    drifted = dict(_session_doc())
    drifted["project"] = "other-project"
    with pytest.raises(SourceContractViolation) as raised:
        store.merge_transcript_session_aggregate(incoming=drifted)

    assert raised.value.reason_code == "transcript_session_project_changed"
    current = store.get(_session_doc()["_id"])
    assert current["_rev"] == stored.rev
    assert current["project"] == "neurons"


def test_iter_by_session_sends_no_default_sort_and_paginates_by_bookmark():
    # The default `sort: [{"_id": "asc"}]` is unusable on every secondary index
    # (`sort_order_mismatch` -> HTTP 400) and forced a rejected round-trip per
    # process per TTL. Mango's index order is already deterministic for a fixed
    # doc_type, so the query must not send a sort at all.
    fake = FakeCouch()
    store = _store(fake)
    store.ensure_database()
    for idx in range(5):
        fake.dbs["transcript_source"][f"conversation_chunk:{idx}"] = {
            "_id": f"conversation_chunk:{idx}",
            "doc_type": dm.SourceDocType.CONVERSATION_CHUNK,
            "session_id_hash": "s0",
        }

    docs = list(
        store.iter_by_session(
            session_id_hash="s0",
            doc_type=dm.SourceDocType.CONVERSATION_CHUNK,
            fields=["_id"],
            page_size=2,
        )
    )

    assert [doc["_id"] for doc in docs] == [f"conversation_chunk:{idx}" for idx in range(5)]
    assert len(fake.find_bodies) == 3
    assert all("sort" not in body for body in fake.find_bodies)
    assert [body["limit"] for body in fake.find_bodies] == [2, 2, 2]



def test_iter_by_session_caches_fenced_pages_and_coalesces_three_readers() -> None:
    class FencedCouch(FakeCouch):
        def __init__(self) -> None:
            super().__init__()
            self.fence = "1-0001"

        def __call__(self, method, url, headers, body):
            if method == "GET" and urlparse(url).path == "/transcript_source":
                return self._json(200, {"update_seq": self.fence})
            return super().__call__(method, url, headers, body)

    fake = FencedCouch()
    store = _store(fake)
    store.ensure_database()
    for idx in range(5):
        fake.dbs["transcript_source"][f"conversation_chunk:{idx}"] = {
            "_id": f"conversation_chunk:{idx}",
            "doc_type": dm.SourceDocType.CONVERSATION_CHUNK,
            "session_id_hash": "s0",
        }
    kwargs = {
        "session_id_hash": "s0",
        "doc_type": dm.SourceDocType.CONVERSATION_CHUNK,
        "fields": ["_id"],
        "page_size": 2,
    }

    first = [doc["_id"] for doc in store.iter_by_session(**kwargs)]
    assert len(fake.find_bodies) == 3
    assert [doc["_id"] for doc in store.iter_by_session(**kwargs)] == first
    assert len(fake.find_bodies) == 3

    fake.fence = "2-0002"
    assert [doc["_id"] for doc in store.iter_by_session(**kwargs)] == first
    assert len(fake.find_bodies) == 6

    fake.fence = "3-0003"
    fake.find_bodies.clear()
    barrier = threading.Barrier(3)

    def read() -> list[str]:
        barrier.wait()
        return [doc["_id"] for doc in store.iter_by_session(**kwargs)]

    with ThreadPoolExecutor(max_workers=3) as pool:
        results = list(pool.map(lambda _: read(), range(3)))
    assert results == [first, first, first]
    assert len(fake.find_bodies) == 3

def test_iter_by_session_evicts_oldest_page_without_unpack_value_error() -> None:
    """Cache eviction must pop the (key, entry) pair, not unpack it as three values."""

    class FencedCouch(FakeCouch):
        def __call__(self, method, url, headers, body):
            if method == "GET" and urlparse(url).path == "/transcript_source":
                return self._json(200, {"update_seq": "1-0001"})
            return super().__call__(method, url, headers, body)

    fake = FencedCouch()
    store = _store(fake)
    store.ensure_database()
    for idx in range(couchdb_http_store.SESSION_QUERY_CACHE_MAX_ENTRIES):
        store._session_query_cache[("prefill", idx)] = ("old", ((), ""), 1)
    store._session_query_cache_bytes = couchdb_http_store.SESSION_QUERY_CACHE_MAX_ENTRIES
    fake.dbs["transcript_source"]["conversation_chunk:evict"] = {
        "_id": "conversation_chunk:evict",
        "doc_type": dm.SourceDocType.CONVERSATION_CHUNK,
        "session_id_hash": "s-evict",
    }

    rows = list(
        store.iter_by_session(
            session_id_hash="s-evict",
            doc_type=dm.SourceDocType.CONVERSATION_CHUNK,
            fields=["_id"],
            page_size=2,
        )
    )

    assert [row["_id"] for row in rows] == ["conversation_chunk:evict"]
    assert len(store._session_query_cache) == couchdb_http_store.SESSION_QUERY_CACHE_MAX_ENTRIES
    assert ("prefill", 0) not in store._session_query_cache

def test_iter_by_session_descriptors_retries_oversized_page_with_smaller_limit():
    from contextlib import contextmanager

    store = _store(FakeCouch())
    store.ensure_database()
    real_spool = store._request_to_spool
    limits = []

    @contextmanager
    def _spy(method, path, *, json_body=None, max_response_bytes=None):
        limits.append(json_body["limit"])
        if len(limits) == 1:
            raise CouchDBResponseTooLarge("oversized")
        with real_spool(
            method, path, json_body=json_body, max_response_bytes=max_response_bytes
        ) as value:
            yield value

    store._request_to_spool = _spy  # type: ignore[method-assign]

    assert list(store.iter_by_session_descriptors(
        session_id_hash="s0",
        doc_type=dm.SourceDocType.CONVERSATION_CHUNK,
        fields=None,
        selector=None,
        page_size=8,
        max_page_bytes=4096,
    )) == []
    assert limits == [8, 4]


def test_iter_by_session_descriptors_fails_closed_for_single_oversized_row():
    def _raise(*_args, **_kwargs):
        raise CouchDBResponseTooLarge("oversized")

    store = _store(FakeCouch())
    store.ensure_database()
    store._request_to_spool = _raise  # type: ignore[method-assign]

    with pytest.raises(CouchDBResponseTooLarge):
        list(store.iter_by_session_descriptors(
            session_id_hash="s0",
            doc_type=dm.SourceDocType.CONVERSATION_CHUNK,
            fields=None,
            selector=None,
            page_size=1,
            max_page_bytes=4096,
        ))


def test_iter_by_session_descriptors_sends_no_default_sort():
    from contextlib import contextmanager

    fake = FakeCouch()
    store = _store(fake)
    store.ensure_database()
    bodies: list[dict] = []
    real_spool = store._request_to_spool

    @contextmanager
    def _spy(method, path, *, json_body=None, max_response_bytes=None):
        bodies.append(dict(json_body or {}))
        with real_spool(
            method,
            path,
            json_body=json_body,
            max_response_bytes=max_response_bytes,
        ) as value:
            yield value

    store._request_to_spool = _spy  # type: ignore[method-assign]

    assert list(
        store.iter_by_session_descriptors(
            session_id_hash="s0",
            doc_type=dm.SourceDocType.CONVERSATION_CHUNK,
            fields=None,
            selector=None,
            page_size=2,
            max_page_bytes=4096,
        )
    ) == []
    assert len(bodies) == 1
    assert "sort" not in bodies[0]
    assert bodies[0]["selector"] == {
        "session_id_hash": "s0",
        "doc_type": dm.SourceDocType.CONVERSATION_CHUNK,
    }


def test_find_by_session_stops_after_short_page_and_projects_fields():
    fake = FakeCouch()
    store = _store(fake)
    store.ensure_database()
    for idx in range(3):
        fake.dbs["transcript_source"][f"conversation_chunk:{idx}"] = {
            "_id": f"conversation_chunk:{idx}",
            "doc_type": dm.SourceDocType.CONVERSATION_CHUNK,
            "session_id_hash": "s0",
            "body": "x" * 16,
        }

    docs = store.find_by_session(
        session_id_hash="s0",
        doc_type=dm.SourceDocType.CONVERSATION_CHUNK,
        fields=["_id", "content_hash"],
    )

    # A 3-row page is short for limit=10000: the trailing empty-page request is
    # eliminated, and the projection keeps bodies out of the response.
    assert len(fake.find_bodies) == 1
    assert fake.find_bodies[0]["fields"] == ["_id", "content_hash"]
    assert "bookmark" not in fake.find_bodies[0]
    assert sorted(doc["_id"] for doc in docs) == [f"conversation_chunk:{idx}" for idx in range(3)]
    assert all(set(doc) <= {"_id", "content_hash"} for doc in docs)


def test_iter_by_session_page_byte_cap_still_fails_closed_without_sort():
    fake = FakeCouch()
    store = _store(fake)
    store.ensure_database()
    sid = dm.build_session_id_hash("codex", "byte-cap")
    fake.dbs["transcript_source"]["conversation_chunk:oversized"] = {
        "_id": "conversation_chunk:oversized",
        "doc_type": dm.SourceDocType.CONVERSATION_CHUNK,
        "session_id_hash": sid,
        "body": "x" * 2048,
    }

    assert list(
        store.iter_by_session(
            session_id_hash=dm.build_session_id_hash("codex", "byte-cap-empty"),
            doc_type=dm.SourceDocType.CONVERSATION_CHUNK,
            page_size=2,
            max_page_bytes=128,
        )
    ) == []
    with pytest.raises(CouchDBResponseTooLarge):
        list(
            store.iter_by_session(
                session_id_hash=sid,
                doc_type=dm.SourceDocType.CONVERSATION_CHUNK,
                page_size=2,
                max_page_bytes=128,
            )
        )


class _SessionScanTransport:
    """Minimal transport with a mutable DB fence for session-scan cache tests."""

    def __init__(self, docs: list[dict]) -> None:
        self.docs = docs
        self.seq = "1"
        self.find_limits: list[int] = []
        self.oversized_once = False
        self._oversized_sent = False

    def __call__(self, method: str, url: str, headers: dict, body: bytes) -> ProxyResponse:
        parsed = urlparse(url)
        if method == "GET" and parsed.path == "/transcript_source":
            return ProxyResponse(200, json.dumps({"update_seq": self.seq}).encode(), {})
        if method == "POST" and parsed.path == "/transcript_source/_find":
            request = json.loads(body.decode("utf-8"))
            self.find_limits.append(int(request["limit"]))
            if self.oversized_once and not self._oversized_sent:
                self._oversized_sent = True
                return ProxyResponse(200, b"x" * (8 * 1024 * 1024 + 1), {})
            selector = request["selector"]
            docs = [
                doc for doc in self.docs
                if all(str(doc.get(key) or "") == str(value or "") for key, value in selector.items())
            ]
            return ProxyResponse(200, json.dumps({"docs": docs, "bookmark": "end"}).encode(), {})
        return ProxyResponse(404, b"{}", {})


def test_find_by_session_reuses_one_scan_until_database_fence_moves():
    doc = _session_doc()
    transport = _SessionScanTransport([doc])
    store = CouchDBHttpSourceStore(
        base_url="http://couch.test:5984", db="transcript_source", transport=transport
    )

    first = store.find_by_session(session_id_hash=_sid())
    assert first == [doc]
    assert transport.find_limits == [10000]

    # Same DB snapshot: no Mango round-trip, and the cached body is a copy.
    second = store.find_by_session(session_id_hash=_sid())
    assert second == first
    assert second is not first
    assert transport.find_limits == [10000]

    # Any write moves the fence; a fresh scan replaces the cached snapshot.
    transport.seq = "2"
    assert store.find_by_session(session_id_hash=_sid()) == first
    assert transport.find_limits == [10000, 10000]


def test_find_by_session_learns_page_ceiling_after_oversized_response():
    doc = _session_doc()
    transport = _SessionScanTransport([doc])
    transport.oversized_once = True
    store = CouchDBHttpSourceStore(
        base_url="http://couch.test:5984", db="transcript_source", transport=transport
    )

    assert store.find_by_session(session_id_hash=_sid()) == [doc]
    assert transport.find_limits == [10000, 5000]

    transport.seq = "2"
    assert store.find_by_session(session_id_hash=_sid()) == [doc]
    # The second scan starts at the learned ceiling instead of repeating the
    # entire halving cascade for the next message or the next session.
    assert transport.find_limits == [10000, 5000, 5000]


def test_find_by_session_total_byte_budget_fails_closed(monkeypatch):
    doc = _session_doc()
    doc["body"] = "x" * 4096
    transport = _SessionScanTransport([doc])
    store = CouchDBHttpSourceStore(
        base_url="http://couch.test:5984", db="transcript_source", transport=transport
    )
    monkeypatch.setattr(couchdb_http_store, "SESSION_SCAN_MAX_TOTAL_BYTES", 100)

    with pytest.raises(CouchDBResponseTooLarge):
        store.find_by_session(session_id_hash=_sid())
    assert store._session_scan_cache == {}


def test_find_by_session_cache_entry_budget_evicts_oldest(monkeypatch):
    first = _session_doc()
    second_sid = "sha256:" + "9" * 64
    second = dm.build_transcript_session_document(
        session=TranscriptSession(
            session_id_hash=second_sid,
            provider="codex",
            project="neurons",
            started_at="2026-06-17T01:00:00Z",
        )
    )
    transport = _SessionScanTransport([first, second])
    store = CouchDBHttpSourceStore(
        base_url="http://couch.test:5984", db="transcript_source", transport=transport
    )
    monkeypatch.setattr(couchdb_http_store, "SESSION_SCAN_CACHE_MAX_ENTRIES", 1)

    assert store.find_by_session(session_id_hash=_sid()) == [first]
    first_keys = list(store._session_scan_cache)
    assert len(first_keys) == 1
    first_key = first_keys[0]
    first_bytes = store._session_scan_cache[first_key][2]
    assert first_bytes > 0

    assert store.find_by_session(session_id_hash=second_sid) == [second]
    remaining_keys = list(store._session_scan_cache)
    assert len(remaining_keys) == 1
    assert first_key not in store._session_scan_cache
    remaining_key = remaining_keys[0]
    assert remaining_key != first_key
    assert store._session_scan_cache_bytes == store._session_scan_cache[remaining_key][2]


def test_find_by_session_cache_byte_budget_disables_unbounded_reuse(monkeypatch):
    doc = _session_doc()
    transport = _SessionScanTransport([doc])
    store = CouchDBHttpSourceStore(
        base_url="http://couch.test:5984", db="transcript_source", transport=transport
    )
    monkeypatch.setattr(couchdb_http_store, "SESSION_SCAN_CACHE_MAX_BYTES", 1)

    assert store.find_by_session(session_id_hash=_sid()) == [doc]
    assert store.find_by_session(session_id_hash=_sid()) == [doc]
    assert transport.find_limits == [10000, 10000]
    assert store._session_scan_cache == {}
    assert store._session_scan_cache_bytes == 0


def test_find_by_session_single_flight_shares_one_scan():
    class _BlockingTransport(_SessionScanTransport):
        def __init__(self, docs):
            super().__init__(docs)
            self.entered = threading.Event()
            self.release = threading.Event()
            self.finds = 0

        def __call__(self, method, url, headers, body):
            if method == "POST" and urlparse(url).path.endswith("/_find"):
                self.finds += 1
                self.entered.set()
                assert self.release.wait(10)
            return super().__call__(method, url, headers, body)

    doc = _session_doc()
    transport = _BlockingTransport([doc])
    store = CouchDBHttpSourceStore(
        base_url="http://couch.test:5984", db="transcript_source", transport=transport
    )

    with ThreadPoolExecutor(max_workers=3) as pool:
        futures = [
            pool.submit(store.find_by_session, session_id_hash=_sid()) for _ in range(3)
        ]
        assert transport.entered.wait(10)
        transport.release.set()
        results = [future.result(timeout=10) for future in futures]

    assert transport.finds == 1
    assert all(result == [doc] for result in results)
    assert len({id(result) for result in results}) == len(results)


def _utf8_len(doc: dict) -> int:
    return len(
        json.dumps(doc, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    )


def test_find_by_session_scan_cache_bytes_count_utf8_bytes() -> None:
    doc = _session_doc()
    doc["body"] = "한글" * 50
    transport = _SessionScanTransport([doc])
    store = CouchDBHttpSourceStore(
        base_url="http://couch.test:5984", db="transcript_source", transport=transport
    )

    assert store.find_by_session(session_id_hash=_sid()) == [doc]
    assert len(store._session_scan_cache) == 1
    expected = _utf8_len(doc)
    assert store._session_scan_cache_bytes == expected
    (entry,) = store._session_scan_cache.values()
    assert entry[2] == expected


def test_scan_session_overwrite_subtracts_previous_cache_bytes() -> None:
    doc = _session_doc()
    transport = _SessionScanTransport([doc])
    store = CouchDBHttpSourceStore(
        base_url="http://couch.test:5984", db="transcript_source", transport=transport
    )
    cache_key = (_sid(), "", ())
    kwargs = {
        "cache_key": cache_key,
        "selector": {"session_id_hash": _sid()},
        "fields": None,
        "fence": "1",
    }

    store._scan_session(**kwargs)
    first_bytes = store._session_scan_cache_bytes
    assert first_bytes > 0
    # A second completed scan for the same key overwrites the cached snapshot;
    # the byte counter must track the single retained entry, not accumulate.
    store._scan_session(**kwargs)

    assert len(store._session_scan_cache) == 1
    assert store._session_scan_cache_bytes == first_bytes
    assert store._session_scan_cache_bytes == store._session_scan_cache[cache_key][2]


def test_find_by_session_single_flight_shares_result_when_not_cacheable(monkeypatch) -> None:
    class _BlockingTransport(_SessionScanTransport):
        def __init__(self, docs):
            super().__init__(docs)
            self.entered = threading.Event()
            self.release = threading.Event()
            self.finds = 0

        def __call__(self, method, url, headers, body):
            if method == "POST" and urlparse(url).path.endswith("/_find"):
                self.finds += 1
                self.entered.set()
                assert self.release.wait(10)
            return super().__call__(method, url, headers, body)

    doc = _session_doc()
    transport = _BlockingTransport([doc])
    store = CouchDBHttpSourceStore(
        base_url="http://couch.test:5984", db="transcript_source", transport=transport
    )
    # The snapshot exceeds the cache budget, so the leader result is returned
    # but never cached; waiters must still share that one scan.
    monkeypatch.setattr(couchdb_http_store, "SESSION_SCAN_CACHE_MAX_BYTES", 1)

    with ThreadPoolExecutor(max_workers=3) as pool:
        futures = [
            pool.submit(store.find_by_session, session_id_hash=_sid()) for _ in range(3)
        ]
        assert transport.entered.wait(10)
        # Let the other callers register as waiters on the leader scan.
        for _ in range(100):
            if store._session_scan_inflight:
                break
            threading.Event().wait(0.01)
        threading.Event().wait(0.25)
        transport.release.set()
        results = [future.result(timeout=10) for future in futures]

    assert transport.finds == 1
    assert all(result == [doc] for result in results)
    assert len({id(result) for result in results}) == len(results)
    assert store._session_scan_cache == {}


def _fenced_store() -> tuple[FakeCouch, CouchDBHttpSourceStore]:
    class FencedCouch(FakeCouch):
        def __call__(self, method, url, headers, body):
            if method == "GET" and urlparse(url).path == "/transcript_source":
                return self._json(200, {"update_seq": "1-0001"})
            return super().__call__(method, url, headers, body)

    fake = FencedCouch()
    store = _store(fake)
    store.ensure_database()
    return fake, store


def test_iter_by_session_query_cache_bytes_count_utf8_bytes() -> None:
    fake, store = _fenced_store()
    fake.dbs["transcript_source"]["conversation_chunk:utf8"] = {
        "_id": "conversation_chunk:utf8",
        "doc_type": dm.SourceDocType.CONVERSATION_CHUNK,
        "session_id_hash": "s-utf8",
        "note": "한글" * 20,
    }

    rows = list(
        store.iter_by_session(
            session_id_hash="s-utf8",
            doc_type=dm.SourceDocType.CONVERSATION_CHUNK,
            fields=["_id", "note"],
            page_size=2,
        )
    )

    assert rows == [{"_id": "conversation_chunk:utf8", "note": "한글" * 20}]
    expected = _utf8_len(rows[0])
    assert store._session_query_cache_bytes == expected
    assert store._session_query_cache_bytes == sum(
        entry[2] for entry in store._session_query_cache.values()
    )


def test_iter_by_session_query_cache_overwrite_subtracts_previous_bytes() -> None:
    fake, store = _fenced_store()
    fake.dbs["transcript_source"]["conversation_chunk:ow"] = {
        "_id": "conversation_chunk:ow",
        "doc_type": dm.SourceDocType.CONVERSATION_CHUNK,
        "session_id_hash": "s-ow",
    }
    kwargs = {
        "session_id_hash": "s-ow",
        "doc_type": dm.SourceDocType.CONVERSATION_CHUNK,
        "fields": ["_id"],
        "page_size": 2,
    }

    assert [row["_id"] for row in store.iter_by_session(**kwargs)] == [
        "conversation_chunk:ow"
    ]
    first_bytes = store._session_query_cache_bytes
    assert first_bytes > 0

    # Simulate a concurrent reader that missed the cache before the first
    # insert: its scan overwrites the same page key.
    store._cached_session_query_page = lambda *args: None  # type: ignore[method-assign]
    assert [row["_id"] for row in store.iter_by_session(**kwargs)] == [
        "conversation_chunk:ow"
    ]

    assert store._session_query_cache_bytes == first_bytes
    assert store._session_query_cache_bytes == sum(
        entry[2] for entry in store._session_query_cache.values()
    )


def test_find_by_session_retries_once_on_url_error_with_same_bookmark_and_body():
    doc1 = _session_doc()
    doc2 = _chunk_doc("chunk-one")
    doc3 = _chunk_doc("chunk-two")
    find_bodies: list[dict] = []

    def transport(method, url, headers, body):
        _ = headers
        path = urlparse(url).path
        if method == "GET" and path == "/transcript_source":
            return ProxyResponse(200, json.dumps({"update_seq": "1-0001"}).encode("utf-8"), {})
        if method == "POST" and path == "/transcript_source/_find":
            payload = json.loads(body.decode("utf-8"))
            find_bodies.append(payload)
            if len(find_bodies) == 1:
                return ProxyResponse(
                    200,
                    json.dumps({"docs": [doc1, doc2], "bookmark": "page-2"}).encode("utf-8"),
                    {},
                )
            if len(find_bodies) == 2:
                raise CouchDBError("connection failed: wan reset") from URLError("wan reset")
            return ProxyResponse(
                200,
                json.dumps({"docs": [doc3], "bookmark": "end"}).encode("utf-8"),
                {},
            )
        return ProxyResponse(404, b"{}", {})

    store = CouchDBHttpSourceStore(
        base_url="http://couch.test:5984",
        db="transcript_source",
        transport=transport,
    )
    store._session_scan_page_size = 2

    docs = store.find_by_session(session_id_hash=_sid())

    assert sorted(doc["_id"] for doc in docs) == sorted([doc1["_id"], doc2["_id"], doc3["_id"]])
    assert len(find_bodies) == 3
    assert "bookmark" not in find_bodies[0]
    assert find_bodies[1]["bookmark"] == "page-2"
    assert find_bodies[2] == find_bodies[1]


def _chained_couchdb_error(message: str, cause: BaseException) -> CouchDBError:
    err = CouchDBError(message)
    err.__cause__ = cause
    return err


@pytest.mark.parametrize(
    "exc_factory",
    [
        lambda: URLError("transient dns failure"),
        lambda: _chained_couchdb_error("connection failed: wan reset", URLError("wan reset")),
        lambda: _chained_couchdb_error("connection failed: timed out", TimeoutError("timed out")),
    ],
)
def test_readonly_get_retries_once_on_url_error_and_timeout_error(exc_factory):
    calls = 0
    expected_doc = {"_id": "transcript_session:abc", "doc_type": "transcript_session"}

    def transport(method, url, headers, body):
        nonlocal calls
        _ = url, headers, body
        assert method == "GET"
        calls += 1
        if calls == 1:
            raise exc_factory()
        return ProxyResponse(200, json.dumps(expected_doc).encode("utf-8"), {})

    store = CouchDBHttpSourceStore(
        base_url="http://couch.test:5984",
        db="transcript_source",
        transport=transport,
    )

    assert store.get("transcript_session:abc") == expected_doc
    assert calls == 2


def test_urllib_transport_readonly_find_retries_once_and_forwards_timeout(monkeypatch):
    timeouts: list[float] = []
    attempts = 0

    class _FakeResponse:
        status = 200
        headers: dict[str, str] = {}

        def __init__(self, payload: bytes) -> None:
            self._payload = payload

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def read(self, _size=-1):
            return self._payload

    def fake_urlopen(req, timeout=None):
        nonlocal attempts
        _ = req
        timeouts.append(timeout)
        attempts += 1
        if attempts == 1:
            raise URLError("transient reset")
        return _FakeResponse(
            json.dumps({"docs": [{"_id": "doc-1"}]}).encode("utf-8")
        )

    monkeypatch.setattr(urllib.request, "urlopen", fake_urlopen)
    store = CouchDBHttpSourceStore(
        base_url="http://couch.test:5984",
        db="transcript_source",
        request_timeout_seconds=75.0,
    )

    docs = list(store.iter_by_type("transcript_session"))

    assert docs == [{"_id": "doc-1"}]
    assert attempts == 2
    assert timeouts == [75.0, 75.0]


@pytest.mark.parametrize(
    "exc_factory",
    [
        lambda: URLError("write failed"),
        lambda: _chained_couchdb_error("connection failed: write failed", URLError("write failed")),
    ],
)
def test_non_readonly_requests_do_not_retry_on_url_error(exc_factory):
    # 1) store.put(): initial GET returns 404, PUT fails and must not retry.
    put_calls = 0

    def put_transport(method, url, headers, body):
        nonlocal put_calls
        _ = url, headers, body
        if method == "GET":
            return ProxyResponse(404, b'{"error":"not_found"}', {})
        if method == "PUT":
            put_calls += 1
            raise exc_factory()
        raise AssertionError(f"unexpected method: {method}")

    put_store = CouchDBHttpSourceStore(
        base_url="http://couch.test:5984",
        db="transcript_source",
        transport=put_transport,
    )
    with pytest.raises((URLError, CouchDBError)):
        put_store.put(_session_doc())
    assert put_calls == 1

    # 2) Direct PUT, DELETE, and non-_find POST endpoints must never retry.
    for method, path, json_body in (
        ("PUT", "/transcript_source/doc-1", {"ok": True}),
        ("DELETE", "/transcript_source/doc-1?rev=1-abc", None),
        ("POST", "/transcript_source/_all_docs?include_docs=true", {"keys": ["doc-1"]}),
        ("POST", "/transcript_source/_bulk_docs", {"docs": []}),
        ("POST", "/transcript_source/_explain", {"selector": {}}),
    ):
        calls = 0

        def non_readonly_transport(req_method, req_url, headers, body):
            nonlocal calls
            _ = req_method, req_url, headers, body
            calls += 1
            raise exc_factory()

        store = CouchDBHttpSourceStore(
            base_url="http://couch.test:5984",
            db="transcript_source",
            transport=non_readonly_transport,
        )
        with pytest.raises((URLError, CouchDBError)):
            store._request(method, path, json_body=json_body)
        assert calls == 1


@pytest.mark.parametrize(
    ("method", "path", "json_body"),
    [
        ("GET", "/transcript_source/doc-1", None),
        ("POST", "/transcript_source/_find", {"selector": {"doc_type": "transcript_session"}, "limit": 10}),
    ],
)
def test_readonly_request_retry_exhaustion_preserves_original_exception(method, path, json_body):
    raised_errors: list[CouchDBError] = []

    def always_fail(req_method, req_url, headers, body):
        _ = req_method, req_url, headers, body
        cause = URLError(f"wan-fail-{len(raised_errors) + 1}")
        err = CouchDBError(f"connection failed: attempt {len(raised_errors) + 1}")
        err.__cause__ = cause
        raised_errors.append(err)
        raise err

    store = CouchDBHttpSourceStore(
        base_url="http://couch.test:5984",
        db="transcript_source",
        transport=always_fail,
    )

    with pytest.raises(CouchDBError) as raised:
        store._request(method, path, json_body=json_body)

    assert len(raised_errors) == 1 + DEFAULT_READONLY_REQUEST_MAX_RETRIES == 2
    assert raised.value is raised_errors[-1]
    assert isinstance(raised.value.__cause__, URLError)


def test_readonly_request_does_not_retry_http_errors_zero_retries_or_expired_deadline(monkeypatch):
    # HTTPError is a URLError subclass and must never be treated as a connection failure.
    http_calls = 0

    def http_error_transport(method, url, headers, body):
        nonlocal http_calls
        _ = method, url, headers, body
        http_calls += 1
        raise HTTPError(
            "http://couch.test:5984/transcript_source/_find",
            502,
            "Bad Gateway",
            {},  # type: ignore[arg-type]
            io.BytesIO(b"{}"),
        )

    store = CouchDBHttpSourceStore(
        base_url="http://couch.test:5984",
        db="transcript_source",
        transport=http_error_transport,
    )
    with pytest.raises(HTTPError):
        store._request("POST", "/transcript_source/_find", json_body={"selector": {}})
    assert http_calls == 1

    # CouchDBError with status_code must not retry even if __cause__ is URLError.
    status_calls = 0

    def status_error_transport(method, url, headers, body):
        nonlocal status_calls
        _ = method, url, headers, body
        status_calls += 1
        raise CouchDBError("http error", status_code=500) from URLError("cause")

    status_store = CouchDBHttpSourceStore(
        base_url="http://couch.test:5984",
        db="transcript_source",
        transport=status_error_transport,
    )
    with pytest.raises(CouchDBError):
        status_store.get("doc-1")
    assert status_calls == 1

    # readonly_request_max_retries=0 disables retries.
    no_retry_calls = 0

    def single_attempt_transport(method, url, headers, body):
        nonlocal no_retry_calls
        _ = method, url, headers, body
        no_retry_calls += 1
        raise URLError("fail")

    no_retry_store = CouchDBHttpSourceStore(
        base_url="http://couch.test:5984",
        db="transcript_source",
        transport=single_attempt_transport,
        readonly_request_max_retries=0,
    )
    with pytest.raises(URLError):
        no_retry_store.get("doc-1")
    assert no_retry_calls == 1

    # Expired deadline after the first failed attempt skips the retry.
    clock = {"now": 9.0}
    deadline_calls = 0

    def deadline_transport(method, url, headers, body):
        nonlocal deadline_calls
        _ = method, url, headers, body
        deadline_calls += 1
        clock["now"] = 11.0
        raise URLError("transient")

    monkeypatch.setattr(couchdb_http_store.time, "monotonic", lambda: clock["now"])
    deadline_store = CouchDBHttpSourceStore(
        base_url="http://couch.test:5984",
        db="transcript_source",
        transport=deadline_transport,
        deadline_monotonic=10.0,
    )
    with pytest.raises(URLError):
        deadline_store.get("doc-1")
    assert deadline_calls == 1


@pytest.mark.parametrize("bad_timeout", [0, -1.5, float("nan"), float("inf"), True])
def test_store_rejects_invalid_request_timeout_seconds(bad_timeout):
    with pytest.raises(ValueError, match="request_timeout_seconds"):
        CouchDBHttpSourceStore(
            base_url="http://couch.test:5984",
            db="transcript_source",
            request_timeout_seconds=bad_timeout,
        )


@pytest.mark.parametrize("bad_retries", [-1, True, 1.5])
def test_store_rejects_invalid_readonly_request_max_retries(bad_retries):
    assert DEFAULT_COUCHDB_REQUEST_TIMEOUT_SECONDS == 30.0
    with pytest.raises(ValueError, match="readonly_request_max_retries"):
        CouchDBHttpSourceStore(
            base_url="http://couch.test:5984",
            db="transcript_source",
            readonly_request_max_retries=bad_retries,
        )


def _alldocs_store(payload, *, status=200, calls=None):
    def transport(method: str, url: str, headers: dict, body: bytes) -> ProxyResponse:
        if calls is not None:
            calls.append({"method": method, "url": url, "body": body})
        return ProxyResponse(status_code=status, body=json.dumps(payload).encode("utf-8"))

    return CouchDBHttpSourceStore(
        base_url="http://couch.test:5984",
        db="transcript_source",
        transport=transport,
        readonly_request_max_retries=0,
    )


def test_http_list_all_docs_range_builds_bounded_metadata_only_get_and_parses_rows() -> None:
    calls = []
    payload = {
        "total_rows": 999,
        "update_seq": "secret-seq",
        "rows": [
            {"id": "a", "key": "a", "value": {"rev": "1-abc"}},
            {"id": "b", "key": "b", "value": {"rev": "2-def", "deleted": True}},
        ],
    }
    store = _alldocs_store(payload, calls=calls)

    rows = store.list_all_docs_range(
        startkey='transcript_session:quoted"/unicode- snowman',
        endkey="transcript_session:\ufff0",
        limit=7,
        inclusive_end=False,
    )

    assert rows == [
        {"id": "a", "key": "a", "rev": "1-abc", "deleted": False},
        {"id": "b", "key": "b", "rev": "2-def", "deleted": True},
    ]
    assert len(calls) == 1
    call = calls[0]
    assert call["method"] == "GET"
    parsed = urlparse(call["url"])
    assert parsed.path == "/transcript_source/_all_docs"
    query = parsed.query
    assert "include_docs=false" in query
    assert "limit=7" in query
    assert "inclusive_end=false" in query
    assert "startkey=" in query and "endkey=" in query
    assert "include_docs=true" not in query
    assert "doc" not in payload["rows"][0]


@pytest.mark.parametrize("status", (404, 500))
def test_http_list_all_docs_range_fails_closed_on_http_error(status) -> None:
    store = _alldocs_store({"error": "failed"}, status=status)
    with pytest.raises(CouchDBError) as excinfo:
        store.list_all_docs_range()
    assert excinfo.value.status_code == status
    assert str(excinfo.value) == f"GET _all_docs failed: HTTP {status}"


@pytest.mark.parametrize(
    "payload,message",
    (
        ([], "non-object payload"),
        ({"rows": {}}, "missing rows list"),
        ({"rows": [{"id": "a", "key": "b", "value": {"rev": "1-abc"}}]}, "id/key mismatch"),
        ({"rows": [{"id": "a", "key": "a", "value": {"rev": "bad"}}]}, "valid CouchDB rev"),
        ({"rows": [{"id": "a", "key": "a", "value": {"rev": "1-abc", "deleted": "yes"}}]}, "invalid deleted flag"),
        ({"rows": [{"id": "a", "key": "a"}]}, "missing value object"),
    ),
)
def test_http_list_all_docs_range_rejects_malformed_payloads(payload, message) -> None:
    store = _alldocs_store(payload)
    with pytest.raises(CouchDBError, match=message):
        store.list_all_docs_range()


def test_http_list_all_docs_range_rejects_overflow_and_oversized_response() -> None:
    rows = [
        {"id": "a", "key": "a", "value": {"rev": "1-abc"}},
        {"id": "b", "key": "b", "value": {"rev": "1-def"}},
    ]
    store = _alldocs_store({"rows": rows})
    with pytest.raises(CouchDBError, match="exceeded requested limit"):
        store.list_all_docs_range(limit=1)

    store = _alldocs_store({"rows": rows})
    with pytest.raises(CouchDBResponseTooLarge):
        store.list_all_docs_range(limit=2, max_response_bytes=8)


@pytest.mark.parametrize("bad_limit", (True, 0, -1, 1.5, "2"))
def test_http_list_all_docs_range_rejects_invalid_inputs(bad_limit) -> None:
    store = _alldocs_store({"rows": []})
    with pytest.raises(ValueError, match="positive integer"):
        store.list_all_docs_range(limit=bad_limit)
    with pytest.raises(ValueError, match="must be strings"):
        store.list_all_docs_range(startkey=1)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="byte limit"):
        store.list_all_docs_range(max_response_bytes=0)


class _CountingTransport:
    """FakeCouch wrapper recording (method, url, response bytes) per call."""

    def __init__(self, inner: FakeCouch) -> None:
        self._inner = inner
        self.calls: list[tuple[str, str, int]] = []

    def __call__(self, method: str, url: str, headers: dict, body: bytes) -> ProxyResponse:
        response = self._inner(method, url, headers, body)
        self.calls.append((method, url, len(response.body or b"")))
        return response


def test_http_stats_count_buffered_requests_bytes_and_op_templates() -> None:
    counting = _CountingTransport(FakeCouch())
    store = _store(counting)  # type: ignore[arg-type]
    session = _session_doc()
    chunk = _chunk_doc("stats counted body")
    store.put(session)
    store.put(chunk)

    baseline = store.http_stats_snapshot()
    calls_at_baseline = len(counting.calls)
    store.get(session["_id"])
    store.get_many([chunk["_id"]])

    window = counting.calls[calls_at_baseline:]
    delta = store.http_stats_delta(baseline)
    assert delta["requests"] == len(window) == 2
    assert delta["response_bytes"] == sum(size for _m, _u, size in window)
    assert delta["by_op"]["GET /{db}/{doc}"]["requests"] == 1
    assert delta["by_op"]["POST /{db}/_all_docs?include_docs=true"]["requests"] == 1
    assert delta["wait_ms"] >= 0
    snapshot = store.http_stats_snapshot()
    assert snapshot["requests"] >= delta["requests"]
    assert snapshot["response_bytes"] >= delta["response_bytes"]
    # Operation keys are templates only: no document id leaks into stats.
    assert session["_id"] not in json.dumps(delta)
    assert chunk["_id"] not in json.dumps(delta)


def test_http_stats_count_spooled_find_through_get_document_spooled() -> None:
    store = _store(FakeCouch())
    store.put(_session_doc())
    chunk = _chunk_doc("spooled stats body")
    store.put(chunk)

    baseline = store.http_stats_snapshot()
    document = store.get_document_spooled(chunk["_id"], max_response_bytes=1024 * 1024)

    assert document is not None
    assert document["_id"] == chunk["_id"]
    delta = store.http_stats_delta(baseline)
    assert delta["requests"] == 1
    assert delta["response_bytes"] > 0
    assert delta["by_op"]["POST /{db}/_find"]["requests"] == 1


class _FakeUrlopenResponse:
    def __init__(self, payload: bytes) -> None:
        self.status = 200
        self.headers: dict[str, str] = {}
        self._buffer = io.BytesIO(payload)

    def read(self, size: int = -1) -> bytes:
        return self._buffer.read(size)

    def __enter__(self) -> "_FakeUrlopenResponse":
        return self

    def __exit__(self, *exc: object) -> bool:
        return False


def test_http_stats_count_request_to_spool_urlopen_branch(monkeypatch) -> None:
    chunk = _chunk_doc("urlopen spool stats body")
    payload = json.dumps({"docs": [chunk], "bookmark": ""}).encode("utf-8")
    monkeypatch.setattr(
        urllib.request,
        "urlopen",
        lambda req, timeout=None: _FakeUrlopenResponse(payload),
    )
    store = CouchDBHttpSourceStore(
        base_url="http://couch.test:5984", db="transcript_source"
    )

    document = store.get_document_spooled(chunk["_id"], max_response_bytes=1024 * 1024)

    assert document is not None
    assert document["_id"] == chunk["_id"]
    snapshot = store.http_stats_snapshot()
    assert snapshot["requests"] == 1
    assert snapshot["response_bytes"] == len(payload)
    assert snapshot["by_op"]["POST /{db}/_find"]["requests"] == 1


def test_http_stats_count_open_document_spool_urlopen(monkeypatch) -> None:
    body_text = "spool stats body " * 10
    content_hash = "sha256:" + hashlib.sha256(body_text.encode("utf-8")).hexdigest()
    doc_id = _chunk_doc("seed")["_id"]
    payload = json.dumps(
        {
            "_id": doc_id,
            "_rev": "1-stats",
            "doc_type": dm.SourceDocType.CONVERSATION_CHUNK,
            "session_id_hash": _sid(),
            "content_hash": content_hash,
            "redaction_version": "v1",
            "body": body_text,
        }
    ).encode("utf-8")
    monkeypatch.setattr(
        urllib.request,
        "urlopen",
        lambda req, timeout=None: _FakeUrlopenResponse(payload),
    )
    store = CouchDBHttpSourceStore(
        base_url="http://couch.test:5984", db="transcript_source"
    )

    spooled = store.open_document_spool(doc_id, expected_hash=content_hash)
    try:
        assert spooled.byte_length == len(body_text.encode("utf-8"))
    finally:
        spooled.close()

    snapshot = store.http_stats_snapshot()
    assert snapshot["requests"] == 1
    assert snapshot["response_bytes"] == len(payload)
    assert snapshot["by_op"]["GET /{db}/{doc}"]["requests"] == 1
    assert doc_id not in json.dumps(snapshot["by_op"])
