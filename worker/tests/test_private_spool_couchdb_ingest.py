from __future__ import annotations

import json
from datetime import datetime, timezone
from urllib.parse import unquote, urlparse

import pytest

from agent_knowledge.couchdb_source.couchdb_http_store import (
    CouchDBError,
    CouchDBHttpSourceStore,
)
from agent_knowledge.couchdb_source.document_model import (
    SourceDocType,
    active_source_revision_pointer_doc_id,
    build_conversation_chunk_document,
    build_transcript_session_document,
    conversation_chunk_doc_id,
    session_doc_id,
    sha256_hash,
)
from agent_knowledge.couchdb_source.source_store import (
    InMemoryCouchDBSourceStore,
    SourceStoreResponseTooLarge,
)
from agent_knowledge.model_connectors import DEFAULT_EMBEDDING_MODEL, LOCAL_EMBEDDING_MODEL
from agent_knowledge.postgres_store.pgvector_store import PgVectorStore, SessionChunk
from agent_knowledge.rag_ingress.couchdb_index_adapter import CouchDBIndexAdapter
from agent_knowledge.rag_ingress.server_runtime import document_from_ingress_payload
from agent_knowledge.session_chunk_storage import (
    DEFAULT_MAX_BYTES as STORAGE_MAX_BYTES,
    derived_chunk_id,
    split_oversized_utf8,
)
from agent_knowledge.session_memory.private_spool_couchdb_ingest import (
    CHUNK_META_FIELDS,
    CHUNK_QUERY_FIELDS,
    DEFAULT_MAX_BODY_BYTES,
    PRIVATE_SPOOL_SESSION_INDEX,
    PRIVATE_SPOOL_SOURCE_STATUS,
    REASON_BODY_OVERSIZED_EXCEEDS_LIMIT,
    REASON_BOUNDED_READER_UNAVAILABLE,
    REASON_CHUNK_VERIFIED_LOCATOR_PRESENT,
    REASON_CONTENT_HASH_MISMATCH,
    REASON_CONTENT_HASH_MISSING,
    REASON_DUPLICATE_CONTENT_HASH,
    REASON_DUPLICATE_PROVENANCE_MISMATCH,
    REASON_INCONSISTENT_HERMES_PROJECT_SCOPE,
    REASON_INVALID_SESSION_ID_HASH,
    REASON_INVALID_TEXT_NUL,
    REASON_MULTIPLE_CHUNK_REJECTIONS,
    REASON_MULTIPLE_CHUNK_SKIPS,
    REASON_NO_CONVERSATION_CHUNKS,
    REASON_OVERSIZED_HANDLER_FAILED,
    REASON_ACTIVE_SOURCE_REVISION_PRESENT,
    REASON_OVERSIZED_HANDLER_ROUTED,
    REASON_OVERSIZED_SPLIT_APPLIED,
    REASON_PG_CHUNK_IDENTITY_CONFLICT,
    REASON_REDACTION_LEAK_BLOCKED,
    REASON_ROLE_LINES_MISSING,
    REASON_ROLE_LINES_MISSING_INDEXED,
    REASON_SCHEMA_PROVENANCE_COLUMNS_MISSING,
    REASON_SESSION_NOT_FOUND,
    REASON_SESSION_BODY_BUDGET_EXCEEDED,
    REASON_SESSION_NOT_PRIVATE_SPOOL_ONLY,
    REASON_SESSION_SOURCE_STATUS_EXCLUDED,
    REASON_VERIFIED_LOCATOR_PRESENT,
    ROLELESS_BODY_POLICY_EXCLUDE,
    ROLELESS_BODY_POLICY_INDEX,
    SESSION_QUERY_FIELDS,
    CouchDBPrivateSpoolIngestor,
    derive_private_spool_pg_chunk_id,
    has_dialogue_role_lines,
    ingest_private_spool_session_from_couchdb,
    main,
)
from agent_knowledge.session_memory.transcript_model import TranscriptChunk, TranscriptSession
from agent_knowledge.transport_contract import ProxyResponse


class _FakePgCursor:
    def __init__(self, conn: _FakePgConnection) -> None:
        self.conn = conn
        self.next_row = None
        self.all_rows: list = []

    def __enter__(self):
        return self

    def __exit__(self, *_exc):
        return False

    def execute(self, sql: str, params=None) -> None:
        self.next_row = None
        self.all_rows = []
        if "FROM information_schema.columns" in sql:
            requested = list(params[0]) if params else []
            self.all_rows = [
                (col,) for col in requested if col in self.conn.schema_columns
            ]
        elif "INSERT INTO session_memory_chunks" in sql:
            chunk_id = params[0]
            if chunk_id in self.conn.fail_on_chunk_ids:
                raise RuntimeError("simulated pg write error")
            if chunk_id in self.conn.rows and "ON CONFLICT" not in sql:
                raise RuntimeError(f"duplicate primary key {chunk_id}")
            self.conn.rows[chunk_id] = params
            self.conn.insert_calls.append(chunk_id)
        elif "FROM session_memory_chunks" in sql:
            if "WHERE chunk_id = ANY(%s)" in sql:
                self.all_rows = [
                    self.conn.rows[cid] for cid in params[0] if cid in self.conn.rows
                ]
            elif "WHERE chunk_id = %s" in sql:
                row = self.conn.rows.get(params[0])
                if row is not None:
                    if "SELECT project, provider, session_id_hash, content_hash" in sql:
                        self.next_row = (row[2], row[3], row[1], row[7])
                    elif "SELECT content_hash" in sql:
                        self.next_row = (row[7],)
                    else:
                        self.next_row = row
            elif (
                "WHERE session_id_hash = %s" in sql
                and "AND project = %s" in sql
                and "AND provider = %s" in sql
                and "AND content_hash = %s" in sql
            ):
                sid, proj, prov, chash = params
                self.all_rows = sorted(
                    [
                        row
                        for row in self.conn.rows.values()
                        if (row[1], row[2], row[3], row[7]) == (sid, proj, prov, chash)
                    ],
                    key=lambda row: row[0],
                )
        elif "INSERT INTO local_embedding_tombstones" in sql:
            self.next_row = (1,)
        elif "SELECT outbox_id" in sql:
            self.next_row = None
        elif "INSERT INTO local_embedding_outbox" in sql:
            self.conn.local_outbox.append(params)
            self.next_row = (len(self.conn.local_outbox),)
        elif "INSERT INTO embedding_outbox" in sql:
            self.conn.default_outbox.append(params)
            self.next_row = (len(self.conn.default_outbox),)

    def fetchone(self):
        return self.next_row

    def fetchall(self):
        return list(self.all_rows)


class _FakePgConnection:
    def __init__(
        self,
        *,
        schema_columns: set[str] | None = None,
        fail_on_chunk_ids: set[str] | None = None,
    ) -> None:
        self.rows: dict[str, tuple] = {}
        self.insert_calls: list[str] = []
        self.local_outbox: list[tuple] = []
        self.default_outbox: list[tuple] = []
        self.fail_on_chunk_ids = set(fail_on_chunk_ids or set())
        self.commit_count = 0
        self.rollback_count = 0
        self.close_count = 0
        self.closed = False
        self.events: list[str] = []
        self._committed_rows: dict[str, tuple] = {}
        self._committed_local_outbox: list[tuple] = []
        self._committed_default_outbox: list[tuple] = []
        self.schema_columns: set[str] = (
            {"source_status", "source_locator_hash"}
            if schema_columns is None
            else set(schema_columns)
        )

    def _restore_committed_state(self) -> None:
        self.rows = dict(self._committed_rows)
        self.local_outbox = list(self._committed_local_outbox)
        self.default_outbox = list(self._committed_default_outbox)

    def cursor(self) -> _FakePgCursor:
        if self.closed:
            raise RuntimeError("connection is closed")
        return _FakePgCursor(self)

    def commit(self) -> None:
        if self.closed:
            raise RuntimeError("connection is closed")
        self._committed_rows = dict(self.rows)
        self._committed_local_outbox = list(self.local_outbox)
        self._committed_default_outbox = list(self.default_outbox)
        self.commit_count += 1
        self.events.append("commit")

    def rollback(self) -> None:
        if self.closed:
            raise RuntimeError("connection is closed")
        self._restore_committed_state()
        self.rollback_count += 1
        self.events.append("rollback")

    def close(self) -> None:
        self._restore_committed_state()
        self.closed = True
        self.close_count += 1
        self.events.append("close")


class _RecordingCouchTransport:
    """In-memory CouchDB HTTP transport recording _find/GET payloads for contract checks."""

    def __init__(self) -> None:
        self.docs: dict[str, dict] = {}
        self.calls: list[dict] = []

    def put_doc(self, doc: dict) -> None:
        self.docs[str(doc["_id"])] = json.loads(json.dumps(doc))

    def __call__(
        self,
        method: str,
        url: str,
        headers: dict,
        body: bytes,
        *,
        timeout_seconds: float = 30,
        max_response_bytes: int | None = None,
    ) -> ProxyResponse:
        del headers, timeout_seconds, max_response_bytes
        parsed = urlparse(url)
        parts = [p for p in parsed.path.split("/") if p]
        decoded_body = json.loads(body.decode("utf-8")) if body else None
        self.calls.append({"method": method, "path": parsed.path, "body": decoded_body})

        if method == "GET" and len(parts) == 1:
            return ProxyResponse(
                status_code=200,
                body=json.dumps({"db_name": parts[0], "update_seq": "1-0001"}).encode("utf-8"),
            )

        if method == "GET" and len(parts) == 2:
            doc_id = unquote(parts[1])
            doc = self.docs.get(doc_id)
            if doc is None:
                return ProxyResponse(status_code=404, body=b'{"error":"not_found"}')
            return ProxyResponse(status_code=200, body=json.dumps(doc).encode("utf-8"))

        if method == "POST" and len(parts) == 2 and parts[1] == "_find":
            selector = decoded_body.get("selector") or {}
            fields = decoded_body.get("fields")
            limit = int(decoded_body.get("limit") or 100)
            bookmark_raw = str(decoded_body.get("bookmark") or "")
            offset = int(bookmark_raw) if bookmark_raw.isdigit() else 0

            matched = [
                doc
                for doc in sorted(self.docs.values(), key=lambda item: str(item.get("_id") or ""))
                if all(doc.get(k) == v for k, v in selector.items())
            ]
            page = matched[offset : offset + limit]
            if fields:
                page = [{key: doc[key] for key in fields if key in doc} for doc in page]
            next_offset = offset + len(page)
            next_bookmark = str(next_offset) if next_offset < len(matched) else ""
            payload = {"docs": page, "bookmark": next_bookmark}
            return ProxyResponse(status_code=200, body=json.dumps(payload).encode("utf-8"))

        return ProxyResponse(status_code=404, body=b"{}")


def _sid(label: str) -> str:
    return sha256_hash(f"hermes:{label}")


def _make_session_doc(
    session_id_hash: str,
    *,
    provider: str = "hermes",
    project: str = "neurons",
    source_status: str = "source_unproven",
    source_locator_hash: str = "",
    started_at: str = "2026-12-10T01:00:00Z",
) -> dict:
    session = TranscriptSession(
        session_id_hash=session_id_hash,
        provider=provider,
        project=project,
        started_at=started_at,
        ended_at=started_at,
        source_status=source_status,
        source_locator_hash=source_locator_hash,
    )
    return build_transcript_session_document(session=session)


def _make_chunk_doc(
    session_id_hash: str,
    *,
    chunk_id: str,
    body: str,
    provider: str = "hermes",
    project: str = "neurons",
    source_status: str = PRIVATE_SPOOL_SOURCE_STATUS,
    source_locator_hash: str = "",
    turn_start_index: int = 1,
    turn_end_index: int = 2,
    part_index: int = 1,
    part_count: int = 1,
    observed_at_start: str = "2026-12-10T01:00:00Z",
    override_content_hash: str | None = None,
) -> dict:
    doc = {
        "_id": conversation_chunk_doc_id(session_id_hash, chunk_id),
        "doc_type": SourceDocType.CONVERSATION_CHUNK,
        "schema_version": "couchdb_transcript_source.v1",
        "owner": "couchdb-transcript-source",
        "provider": provider,
        "project": project,
        "session_id_hash": session_id_hash,
        "source_locator_hash": source_locator_hash,
        "redaction_version": "redaction.v2",
        "chunk_id": chunk_id,
        "turn_start_index": turn_start_index,
        "turn_end_index": turn_end_index,
        "part_index": part_index,
        "part_count": part_count,
        "char_start": 0,
        "char_end": len(body),
        "observed_at_start": observed_at_start,
        "observed_at_end": observed_at_start,
        "content_hash": override_content_hash if override_content_hash is not None else sha256_hash(body),
        "source_status": source_status,
        "body": body,
    }
    return doc


def test_exact_index_and_minimal_fields_no_broad_scan():
    sid = _sid("exact-index-session")
    transport = _RecordingCouchTransport()
    transport.put_doc(_make_session_doc(sid))
    transport.put_doc(
        _make_chunk_doc(
            sid,
            chunk_id="chunk_exact_1",
            body="user: hello\n\nassistant: world",
        )
    )
    http_store = CouchDBHttpSourceStore(
        base_url="http://127.0.0.1:1",
        db="transcript_source",
        transport=transport,
    )

    class _NoBroadScanStore:
        def __init__(self, inner: CouchDBHttpSourceStore) -> None:
            self._inner = inner

        def iter_by_session(self, *args, **kwargs):
            return self._inner.iter_by_session(*args, **kwargs)

        def get_bounded(self, *args, **kwargs):
            return self._inner.get_bounded(*args, **kwargs)

        def iter_by_type(self, *args, **kwargs):
            raise AssertionError("broad iter_by_type scan must not be called")

        def find_by_type(self, *args, **kwargs):
            raise AssertionError("broad find_by_type scan must not be called")

        def find_by_session(self, *args, **kwargs):
            raise AssertionError("unpinned find_by_session scan must not be called")

        def all_docs(self, *args, **kwargs):
            raise AssertionError("all_docs must not be called")

    pg = PgVectorStore(connection=_FakePgConnection())
    result = ingest_private_spool_session_from_couchdb(
        session_id_hash=sid,
        source_store=_NoBroadScanStore(http_store),
        pg_store=pg,
    )

    assert result.status == "ingested"
    find_calls = [call["body"] for call in transport.calls if call["path"].endswith("/_find")]
    assert len(find_calls) == 2
    assert find_calls[0]["selector"] == {
        "session_id_hash": sid,
        "doc_type": SourceDocType.TRANSCRIPT_SESSION,
    }
    assert find_calls[0]["fields"] == list(SESSION_QUERY_FIELDS)
    assert find_calls[1]["selector"] == {
        "session_id_hash": sid,
        "doc_type": SourceDocType.CONVERSATION_CHUNK,
    }
    assert find_calls[1]["fields"] == list(CHUNK_QUERY_FIELDS)
    for body in find_calls:
        assert body["use_index"] == PRIVATE_SPOOL_SESSION_INDEX
        assert body["allow_fallback"] is False
        assert "sort" not in body

    transport.calls.clear()
    list_index_sid = _sid("list-index-session")
    transport.put_doc(_make_session_doc(list_index_sid))
    transport.put_doc(
        _make_chunk_doc(
            list_index_sid,
            chunk_id="chunk_exact_2",
            body="user: ping\n\nassistant: pong",
        )
    )
    list_result = ingest_private_spool_session_from_couchdb(
        session_id_hash=list_index_sid,
        source_store=http_store,
        pg_store=pg,
        use_index=["_design/session", "by_session_doc_type"],
    )
    assert list_result.status == "ingested"
    for call in transport.calls:
        if call["path"].endswith("/_find"):
            assert call["body"]["use_index"] == ["_design/session", "by_session_doc_type"]
            assert call["body"]["allow_fallback"] is False


@pytest.mark.parametrize("outbox_mode", ["local", "default"])
def test_happy_path_end_to_end_from_couchdb_index_adapter_to_pg_store(outbox_mode):
    sid = _sid(f"adapter-e2e-{outbox_mode}")
    body = "session_id_hash: " + sid + "\nturn_start_index: 1\n\nuser: inspect issue\n\nassistant: fixed cleanly"
    content_hash = sha256_hash(body)
    payload = {
        "schemaVersion": "rag_ingress_enqueue.v1",
        "source": {
            "host": "mac-client",
            "producer": "dendrite",
            "provider": "hermes",
            "project": "neurons",
        },
        "payload": {
            "kind": "redacted_rag_ready_document",
            "redactionVersion": "redaction.v2",
            "document": {
                "filename": "session.md",
                "contentType": "text/markdown",
                "body": body,
                "metadata": {
                    "type": "conversation_chunk",
                    "session_id_hash": sid,
                    "chunk_id": "chunk_adapter_001",
                    "provider": "hermes",
                    "project": "neurons",
                    "turn_start_index": 1,
                    "turn_end_index": 2,
                    "part_index": 1,
                    "part_count": 1,
                    "observed_at_start": "2026-12-10T03:04:05Z",
                    "observed_at_end": "2026-12-10T03:05:00Z",
                },
            },
        },
        "contentHash": content_hash,
        "targetProfile": "couchdb-transcript-source",
        "kind": "conversation_chunk",
        "idempotencyKey": f"hermes:conversation_chunk:{content_hash}",
    }

    couch_store = InMemoryCouchDBSourceStore()
    adapter = CouchDBIndexAdapter(store=couch_store)
    adapter.submit_document(document_from_ingress_payload(payload))

    stored_session = couch_store.get(session_doc_id(sid))
    assert stored_session["source_status"] == "source_unproven"
    assert stored_session["source_locator_hash"] == ""

    fake_conn = _FakePgConnection()
    pg_store = PgVectorStore(connection=fake_conn)
    result = ingest_private_spool_session_from_couchdb(
        session_id_hash=sid,
        source_store=couch_store,
        pg_store=pg_store,
        outbox_mode=outbox_mode,
    )

    assert result.status == "ingested"
    assert result.mutation_performed is True
    assert result.source_status == PRIVATE_SPOOL_SOURCE_STATUS
    assert result.source_locator_hash == ""
    assert result.chunks_ingested == 1
    assert len(result.stored_chunk_ids) == 1

    pg_row = pg_store.get_chunk(result.stored_chunk_ids[0])
    assert pg_row is not None
    assert pg_row.session_id_hash == sid
    assert pg_row.provider == "hermes"
    assert pg_row.project == "neurons"
    assert pg_row.content_markdown == body
    assert pg_row.content_hash == content_hash
    assert pg_row.source_status == PRIVATE_SPOOL_SOURCE_STATUS
    assert pg_row.source_locator_hash == ""
    assert pg_row.observed_at == datetime(2026, 12, 10, 3, 4, 5, tzinfo=timezone.utc)
    if outbox_mode == "local":
        assert pg_row.embedding_model == LOCAL_EMBEDDING_MODEL
        assert len(fake_conn.local_outbox) == 1
        assert fake_conn.default_outbox == []
    else:
        assert pg_row.embedding_model == DEFAULT_EMBEDDING_MODEL
        assert len(fake_conn.default_outbox) == 1
        assert fake_conn.local_outbox == []


def test_verified_locator_session_and_chunk_are_skipped_without_mutation():
    verified_sid = _sid("verified-session")
    locator_hash = sha256_hash("/private/path/only-hash")
    store = InMemoryCouchDBSourceStore()
    store.put(_make_session_doc(verified_sid, source_status=PRIVATE_SPOOL_SOURCE_STATUS, source_locator_hash=locator_hash))
    store.put(
        build_conversation_chunk_document(
            chunk=TranscriptChunk.from_text(
                chunk_id="chunk_verified_1",
                session_id_hash=verified_sid,
                provider="hermes",
                project="neurons",
                turn_start_index=1,
                turn_end_index=2,
                text="user: hi\n\nassistant: hello",
            ),
            source_locator_hash=locator_hash,
        )
    )

    fake_conn = _FakePgConnection()
    pg_store = PgVectorStore(connection=fake_conn)
    res_session = ingest_private_spool_session_from_couchdb(
        session_id_hash=verified_sid,
        source_store=store,
        pg_store=pg_store,
    )
    assert res_session.status == "skipped"
    assert res_session.reason_code == REASON_VERIFIED_LOCATOR_PRESENT
    assert res_session.mutation_performed is False
    assert fake_conn.rows == {}

    mixed_sid = _sid("chunk-verified-locator")
    store.put(_make_session_doc(mixed_sid))
    store.put(
        _make_chunk_doc(
            mixed_sid,
            chunk_id="chunk_has_locator",
            body="user: test\n\nassistant: ok",
            source_locator_hash=locator_hash,
        )
    )
    res_chunk = ingest_private_spool_session_from_couchdb(
        session_id_hash=mixed_sid,
        source_store=store,
        pg_store=pg_store,
    )
    assert res_chunk.status == "rejected"
    assert res_chunk.reason_code == REASON_CHUNK_VERIFIED_LOCATOR_PRESENT
    assert res_chunk.chunks_rejected == 1
    assert fake_conn.rows == {}


def test_content_hash_mismatch_and_missing_rejected():
    sid = _sid("hash-integrity-session")
    store = InMemoryCouchDBSourceStore()
    store.put(_make_session_doc(sid))
    store.put(
        _make_chunk_doc(
            sid,
            chunk_id="chunk_tampered",
            body="user: tampered body\n\nassistant: ack",
            override_content_hash=sha256_hash("user: original body\n\nassistant: ack"),
            turn_start_index=1,
        )
    )
    store.put(
        _make_chunk_doc(
            sid,
            chunk_id="chunk_no_hash",
            body="user: missing hash\n\nassistant: ack",
            override_content_hash="",
            turn_start_index=2,
        )
    )

    fake_conn = _FakePgConnection()
    result = ingest_private_spool_session_from_couchdb(
        session_id_hash=sid,
        source_store=store,
        pg_store=PgVectorStore(connection=fake_conn),
    )

    assert result.status == "rejected"
    assert result.mutation_performed is False
    assert result.chunks_rejected == 2
    assert result.reason_counts == {
        REASON_CONTENT_HASH_MISMATCH: 1,
        REASON_CONTENT_HASH_MISSING: 1,
    }
    assert fake_conn.rows == {}


def test_redaction_and_assert_source_text_clean_enforced():
    # Direct CouchDB store bypasses validate_for_write only when placed in HTTP fake transport.
    sid = _sid("redaction-leak-session")
    transport = _RecordingCouchTransport()
    transport.put_doc(_make_session_doc(sid))

    secret_body = "user: export API_KEY=sk-1234567890abcdef1234567890\n\nassistant: noted"
    path_body = "user: check /Users/alice/.hermes/private/session.jsonl\n\nassistant: ok"
    cookie_body = "user: Cookie: session_secret_cookie=xyz123\n\nassistant: ok"
    nul_body = "user: bad\x00byte\n\nassistant: ok"
    clean_denylist_term_body = "user: inspect dataset_id config\n\nassistant: verified"

    transport.put_doc(_make_chunk_doc(sid, chunk_id="c1_secret", body=secret_body, turn_start_index=1))
    transport.put_doc(_make_chunk_doc(sid, chunk_id="c2_path", body=path_body, turn_start_index=2))
    transport.put_doc(_make_chunk_doc(sid, chunk_id="c3_cookie", body=cookie_body, turn_start_index=3))
    transport.put_doc(_make_chunk_doc(sid, chunk_id="c4_nul", body=nul_body, turn_start_index=4))
    transport.put_doc(_make_chunk_doc(sid, chunk_id="c5_term", body=clean_denylist_term_body, turn_start_index=5))

    http_store = CouchDBHttpSourceStore(
        base_url="http://127.0.0.1:1",
        db="transcript_source",
        transport=transport,
    )
    fake_conn = _FakePgConnection()
    pg_store = PgVectorStore(connection=fake_conn)
    result = ingest_private_spool_session_from_couchdb(
        session_id_hash=sid,
        source_store=http_store,
        pg_store=pg_store,
    )

    assert result.status == "partial"
    assert result.chunks_ingested == 1
    assert result.chunks_rejected == 4
    assert result.reason_counts == {
        REASON_INVALID_TEXT_NUL: 1,
        REASON_REDACTION_LEAK_BLOCKED: 3,
    }
    summary_text = json.dumps(result.to_public_summary(), sort_keys=True)
    for forbidden in ("sk-1234567890", "/Users/alice", "xyz123", sid):
        assert forbidden not in summary_text

    stored = pg_store.get_chunk(result.stored_chunk_ids[0])
    assert stored is not None
    assert "dataset_id" not in stored.content_markdown
    assert "dataset_ref" in stored.content_markdown
    assert stored.content_hash == sha256_hash(stored.content_markdown)
    assert stored.source_status == PRIVATE_SPOOL_SOURCE_STATUS
    assert stored.source_locator_hash == ""


def test_idempotency_same_content_hash_no_duplicate_rows():
    sid = _sid("idempotent-session")
    body = "user: same prompt\n\nassistant: same response"
    store = InMemoryCouchDBSourceStore()
    store.put(_make_session_doc(sid))
    store.put(_make_chunk_doc(sid, chunk_id="chunk_a", body=body, turn_start_index=1))
    store.put(_make_chunk_doc(sid, chunk_id="chunk_b", body=body, turn_start_index=2))

    fake_conn = _FakePgConnection()
    pg_store = PgVectorStore(connection=fake_conn)

    first = ingest_private_spool_session_from_couchdb(
        session_id_hash=sid,
        source_store=store,
        pg_store=pg_store,
    )
    assert first.status == "ingested"
    assert first.chunks_ingested == 1
    assert first.chunks_duplicate == 1
    assert first.reason_counts == {REASON_DUPLICATE_CONTENT_HASH: 1}
    assert len(fake_conn.rows) == 1

    second = ingest_private_spool_session_from_couchdb(
        session_id_hash=sid,
        source_store=store,
        pg_store=pg_store,
    )
    assert second.status == "skipped_duplicate"
    assert second.reason_code == REASON_DUPLICATE_CONTENT_HASH
    assert second.mutation_performed is False
    assert second.chunks_ingested == 0
    assert second.chunks_duplicate == 2
    assert len(fake_conn.rows) == 1

    # Pre-existing row under a legacy/other chunk_id with identical natural scope + content_hash
    other_sid = _sid("legacy-scope-dedup")
    store.put(_make_session_doc(other_sid))
    store.put(_make_chunk_doc(other_sid, chunk_id="chunk_new", body=body))
    pg_store.insert_chunk_with_local_outbox(
        SessionChunk(
            chunk_id="legacy-other-chunk-id",
            session_id_hash=other_sid,
            project="neurons",
            provider="hermes",
            content_markdown=body,
            content_hash=sha256_hash(body),
            embedding_model=LOCAL_EMBEDDING_MODEL,
        )
    )
    rows_before = len(fake_conn.rows)
    res_legacy = ingest_private_spool_session_from_couchdb(
        session_id_hash=other_sid,
        source_store=store,
        pg_store=pg_store,
    )
    assert res_legacy.status == "skipped_duplicate"
    assert res_legacy.stored_chunk_ids == ("legacy-other-chunk-id",)
    assert len(fake_conn.rows) == rows_before

    # Existing row at derived chunk_id with different content fails closed as conflict
    conflict_sid = _sid("conflict-session")
    conflict_body = "user: collision check\n\nassistant: reply"
    conflict_hash = sha256_hash(conflict_body)
    derived_id = derive_private_spool_pg_chunk_id(
        project="neurons",
        provider="hermes",
        session_id_hash=conflict_sid,
        content_hash=conflict_hash,
    )
    fake_conn.rows[derived_id] = (
        derived_id,
        conflict_sid,
        "neurons",
        "hermes",
        0,
        "different content",
        0,
        sha256_hash("different content"),
        LOCAL_EMBEDDING_MODEL,
        "pending",
        1,
        None,
        datetime.now(timezone.utc),
        datetime.now(timezone.utc),
        None,
        "",
        "",
    )
    store.put(_make_session_doc(conflict_sid))
    store.put(_make_chunk_doc(conflict_sid, chunk_id="chunk_conflict", body=conflict_body))
    res_conflict = ingest_private_spool_session_from_couchdb(
        session_id_hash=conflict_sid,
        source_store=store,
        pg_store=pg_store,
    )
    assert res_conflict.status == "rejected"
    assert res_conflict.reason_code == REASON_PG_CHUNK_IDENTITY_CONFLICT


def test_oversized_storage_split_512kib_to_5mib_and_idempotency():
    sid = _sid("oversized-split-session")
    body = "user: start\n\nassistant: " + ("abcdefghij" * ((STORAGE_MAX_BYTES // 10) + 5000))
    body_bytes = len(body.encode("utf-8"))
    assert STORAGE_MAX_BYTES < body_bytes < DEFAULT_MAX_BODY_BYTES

    store = InMemoryCouchDBSourceStore()
    store.put(_make_session_doc(sid))
    store.put(_make_chunk_doc(sid, chunk_id="chunk_big_split", body=body))

    fake_conn = _FakePgConnection()
    pg_store = PgVectorStore(connection=fake_conn)

    first = ingest_private_spool_session_from_couchdb(
        session_id_hash=sid,
        source_store=store,
        pg_store=pg_store,
    )
    assert first.status == "ingested"
    assert first.mutation_performed is True
    assert first.chunks_oversized_split == 1
    assert first.reason_counts == {REASON_OVERSIZED_SPLIT_APPLIED: 1}
    assert len(first.stored_chunk_ids) >= 2
    assert len(fake_conn.rows) == len(first.stored_chunk_ids)

    reconstructed = []
    for part_id in first.stored_chunk_ids:
        row = pg_store.get_chunk(part_id)
        assert row is not None
        assert len(row.content_markdown.encode("utf-8")) <= STORAGE_MAX_BYTES
        assert row.source_status == PRIVATE_SPOOL_SOURCE_STATUS
        assert row.source_locator_hash == ""
        reconstructed.append(row.content_markdown)
    assert "".join(reconstructed) == body

    inserts_after_first = len(fake_conn.insert_calls)
    second = ingest_private_spool_session_from_couchdb(
        session_id_hash=sid,
        source_store=store,
        pg_store=pg_store,
    )
    assert second.status == "skipped_duplicate"
    assert second.reason_code == REASON_DUPLICATE_CONTENT_HASH
    assert second.mutation_performed is False
    assert second.chunks_duplicate == 1
    assert len(fake_conn.insert_calls) == inserts_after_first


def test_hard_5mib_cap_and_response_too_large_oversized_routing():
    assert DEFAULT_MAX_BODY_BYTES == 5 * 1024 * 1024

    # 1) Real >5 MiB body check with default ceiling
    sid_real = _sid("over-5mib-session")
    huge_body = "user: huge\n\nassistant: " + ("x" * (DEFAULT_MAX_BODY_BYTES + 128))
    mem_store = InMemoryCouchDBSourceStore()
    mem_store.put(_make_session_doc(sid_real))
    mem_store.put(_make_chunk_doc(sid_real, chunk_id="chunk_huge", body=huge_body))

    pg_store = PgVectorStore(connection=_FakePgConnection())
    res_huge = ingest_private_spool_session_from_couchdb(
        session_id_hash=sid_real,
        source_store=mem_store,
        pg_store=pg_store,
    )
    assert res_huge.status == "skipped"
    assert res_huge.reason_code == REASON_BODY_OVERSIZED_EXCEEDS_LIMIT
    assert res_huge.chunks_skipped == 1
    assert res_huge.mutation_performed is False

    # 2) CouchDBResponseTooLarge page fallback -> metadata query (no body) -> get_bounded -> oversized_handler
    sid_fallback = _sid("response-too-large-fallback")
    transport = _RecordingCouchTransport()
    transport.put_doc(_make_session_doc(sid_fallback))
    oversized_body = "user: over\n\nassistant: " + ("z" * 4096)
    normal_body = "user: normal\n\nassistant: fine"
    transport.put_doc(
        _make_chunk_doc(
            sid_fallback,
            chunk_id="chunk_01_over",
            body=oversized_body,
            turn_start_index=1,
        )
    )
    transport.put_doc(
        _make_chunk_doc(
            sid_fallback,
            chunk_id="chunk_02_ok",
            body=normal_body,
            turn_start_index=2,
        )
    )

    class _BoundedHttpStore(CouchDBHttpSourceStore):
        def iter_by_session(self, *args, max_page_bytes=524288, fields=None, **kwargs):
            if fields and "body" in fields:
                # Simulate CouchDBResponseTooLarge when body page exceeds cap
                return super().iter_by_session(
                    *args,
                    fields=fields,
                    max_page_bytes=min(int(max_page_bytes), 2048),
                    **kwargs,
                )
            return super().iter_by_session(
                *args,
                fields=fields,
                max_page_bytes=max_page_bytes,
                **kwargs,
            )

        def get_bounded(self, doc_id: str, *, max_response_bytes: int):
            return super().get_bounded(doc_id, max_response_bytes=min(int(max_response_bytes), 2048))

    bounded_store = _BoundedHttpStore(
        base_url="http://127.0.0.1:1",
        db="transcript_source",
        transport=transport,
    )
    routed_calls: list[dict] = []

    def handler(meta: dict) -> bool:
        routed_calls.append(meta)
        return True

    fake_conn = _FakePgConnection()
    res_routed = ingest_private_spool_session_from_couchdb(
        session_id_hash=sid_fallback,
        source_store=bounded_store,
        pg_store=PgVectorStore(connection=fake_conn),
        max_body_bytes=1024,
        storage_max_bytes=512,
        oversized_handler=handler,
    )

    assert res_routed.status == "partial"
    assert res_routed.chunks_ingested == 1
    assert res_routed.chunks_oversized_routed == 1
    assert res_routed.reason_counts == {REASON_OVERSIZED_HANDLER_ROUTED: 1}
    assert len(routed_calls) == 1
    assert "body" not in routed_calls[0]
    assert routed_calls[0]["source_chunk_id"] == "chunk_01_over"

    # Verify fallback metadata query never requested "body"
    chunk_finds = [
        call["body"]
        for call in transport.calls
        if call["path"].endswith("/_find")
        and call["body"]["selector"]["doc_type"] == SourceDocType.CONVERSATION_CHUNK
    ]
    assert len(chunk_finds) == 2
    assert "body" in chunk_finds[0]["fields"]
    assert "body" not in chunk_finds[1]["fields"]
    assert chunk_finds[1]["use_index"] == PRIVATE_SPOOL_SESSION_INDEX
    assert chunk_finds[1]["allow_fallback"] is False


class _HeadProbeHttpStore(CouchDBHttpSourceStore):
    """Fallback store: body page overflows, HEAD size stubbed per doc_id.

    ``head_sizes`` values may be an int, ``None``, an exception instance
    (raised), or a callable taking doc_id.
    """

    def __init__(self, *args, head_sizes=None, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self._head_sizes = dict(head_sizes or {})
        self.head_calls: list[str] = []
        self.get_bounded_calls: list[str] = []

    def iter_by_session(self, *args, max_page_bytes=524288, fields=None, **kwargs):
        if fields and "body" in fields:
            return super().iter_by_session(
                *args,
                fields=fields,
                max_page_bytes=min(int(max_page_bytes), 2048),
                **kwargs,
            )
        return super().iter_by_session(
            *args,
            fields=fields,
            max_page_bytes=max_page_bytes,
            **kwargs,
        )

    def head_document_size(self, doc_id: str):
        self.head_calls.append(doc_id)
        result = self._head_sizes.get(doc_id)
        if isinstance(result, Exception):
            raise result
        if callable(result):
            return result(doc_id)
        return result

    def get_bounded(self, doc_id: str, *, max_response_bytes: int):
        self.get_bounded_calls.append(doc_id)
        return super().get_bounded(
            doc_id, max_response_bytes=min(int(max_response_bytes), 2048)
        )


def _make_head_fallback_case(*, label: str, over_head_size, ok_head_size):
    sid = _sid(label)
    transport = _RecordingCouchTransport()
    transport.put_doc(_make_session_doc(sid))
    over_doc = _make_chunk_doc(
        sid,
        chunk_id="chunk_01_over",
        body="user: over\n\nassistant: " + ("z" * 4096),
        turn_start_index=1,
    )
    ok_doc = _make_chunk_doc(
        sid,
        chunk_id="chunk_02_ok",
        body="user: normal\n\nassistant: fine",
        turn_start_index=2,
    )
    transport.put_doc(over_doc)
    transport.put_doc(ok_doc)
    store = _HeadProbeHttpStore(
        base_url="http://127.0.0.1:1",
        db="transcript_source",
        transport=transport,
        head_sizes={
            over_doc["_id"]: over_head_size,
            ok_doc["_id"]: ok_head_size,
        },
    )
    routed_calls: list[dict] = []

    def handler(meta: dict) -> bool:
        routed_calls.append(meta)
        return True

    result = ingest_private_spool_session_from_couchdb(
        session_id_hash=sid,
        source_store=store,
        pg_store=PgVectorStore(connection=_FakePgConnection()),
        max_body_bytes=1024,
        storage_max_bytes=512,
        oversized_handler=handler,
    )
    return result, store, routed_calls, over_doc, ok_doc


def test_fallback_head_size_over_cap_skips_get_bounded_and_routes_oversized():
    # Bounded-GET cap = 6 * max_body_bytes (1024) + _DOC_OVERHEAD_BYTES (65_536).
    result, store, routed_calls, over_doc, ok_doc = _make_head_fallback_case(
        label="fallback-head-over-cap",
        over_head_size=6 * 1024 + 65_536 + 1,
        ok_head_size=10,
    )

    assert over_doc["_id"] in store.head_calls
    assert store.get_bounded_calls == [ok_doc["_id"]]
    assert result.status == "partial"
    assert result.chunks_ingested == 1
    assert result.chunks_oversized_routed == 1
    assert result.reason_counts == {REASON_OVERSIZED_HANDLER_ROUTED: 1}
    assert [call["source_chunk_id"] for call in routed_calls] == ["chunk_01_over"]


def test_fallback_head_size_none_falls_through_to_bounded_get():
    result, store, routed_calls, over_doc, ok_doc = _make_head_fallback_case(
        label="fallback-head-none",
        over_head_size=None,
        ok_head_size=None,
    )

    assert store.get_bounded_calls == [over_doc["_id"], ok_doc["_id"]]
    assert result.status == "partial"
    assert result.chunks_ingested == 1
    assert result.chunks_oversized_routed == 1
    assert [call["source_chunk_id"] for call in routed_calls] == ["chunk_01_over"]


def test_fallback_head_probe_failure_falls_through_to_bounded_get():
    result, store, routed_calls, over_doc, ok_doc = _make_head_fallback_case(
        label="fallback-head-failure",
        over_head_size=RuntimeError("head probe failed"),
        ok_head_size=RuntimeError("head probe failed"),
    )

    assert store.get_bounded_calls == [over_doc["_id"], ok_doc["_id"]]
    assert result.status == "partial"
    assert result.chunks_ingested == 1
    assert result.chunks_oversized_routed == 1
    assert [call["source_chunk_id"] for call in routed_calls] == ["chunk_01_over"]


def test_fallback_head_size_at_or_below_cap_uses_bounded_get():
    result, store, routed_calls, over_doc, ok_doc = _make_head_fallback_case(
        label="fallback-head-at-or-below-cap",
        over_head_size=1024,
        ok_head_size=1024,
    )

    assert store.get_bounded_calls == [over_doc["_id"], ok_doc["_id"]]
    assert result.status == "partial"
    assert result.chunks_ingested == 1
    assert result.chunks_oversized_routed == 1
    assert [call["source_chunk_id"] for call in routed_calls] == ["chunk_01_over"]


def test_fallback_head_size_between_body_limit_and_cap_uses_bounded_get():
    # Content-Length > max_body_bytes (1024) but <= bounded-GET cap: the doc
    # may still fit the body limit once per-document overhead is excluded, so
    # HEAD must not block it; the bounded GET decides.
    result, store, routed_calls, over_doc, ok_doc = _make_head_fallback_case(
        label="fallback-head-between-limit-and-cap",
        over_head_size=1024 + 65_536,
        ok_head_size=1024 + 30_000,
    )

    assert store.get_bounded_calls == [over_doc["_id"], ok_doc["_id"]]
    assert result.status == "partial"
    assert result.chunks_ingested == 1
    assert result.chunks_oversized_routed == 1
    assert [call["source_chunk_id"] for call in routed_calls] == ["chunk_01_over"]


def test_roleless_body_policy_exclude_default_and_index_opt_in():
    sid = _sid("roleless-pilot-session")
    roleless_text = "x" * 1228  # Matches pilot 1,228-byte single part without user:/assistant: lines
    assert not has_dialogue_role_lines(roleless_text)
    dialogue_text = "user: summarize\n\nassistant: done"
    assert has_dialogue_role_lines(dialogue_text)

    store = InMemoryCouchDBSourceStore()
    store.put(_make_session_doc(sid))
    store.put(_make_chunk_doc(sid, chunk_id="chunk_roleless", body=roleless_text, turn_start_index=1))
    store.put(_make_chunk_doc(sid, chunk_id="chunk_dialogue", body=dialogue_text, turn_start_index=2))

    # Default policy ("exclude") skips roleless body with explicit reason_code
    conn_exclude = _FakePgConnection()
    pg_exclude = PgVectorStore(connection=conn_exclude)
    res_exclude = ingest_private_spool_session_from_couchdb(
        session_id_hash=sid,
        source_store=store,
        pg_store=pg_exclude,
    )
    assert res_exclude.roleless_body_policy == ROLELESS_BODY_POLICY_EXCLUDE
    assert res_exclude.status == "partial"
    assert res_exclude.chunks_ingested == 1
    assert res_exclude.chunks_skipped == 1
    assert res_exclude.reason_counts == {REASON_ROLE_LINES_MISSING: 1}
    assert len(conn_exclude.rows) == 1

    # Opt-in policy ("index") indexes roleless body verbatim without fabricating roles
    conn_index = _FakePgConnection()
    pg_index = PgVectorStore(connection=conn_index)
    res_index = ingest_private_spool_session_from_couchdb(
        session_id_hash=sid,
        source_store=store,
        pg_store=pg_index,
        roleless_body_policy=ROLELESS_BODY_POLICY_INDEX,
    )
    assert res_index.roleless_body_policy == ROLELESS_BODY_POLICY_INDEX
    assert res_index.status == "ingested"
    assert res_index.chunks_ingested == 2
    assert res_index.chunks_skipped == 0
    assert res_index.reason_counts == {REASON_ROLE_LINES_MISSING_INDEXED: 1}
    assert res_index.chunk_outcomes[0].notes == (REASON_ROLE_LINES_MISSING_INDEXED,)

    roleless_row = pg_index.get_chunk(res_index.stored_chunk_ids[0])
    assert roleless_row is not None
    assert roleless_row.content_markdown == roleless_text
    assert not roleless_row.content_markdown.startswith(("user: ", "assistant: "))
    assert roleless_row.source_status == PRIVATE_SPOOL_SOURCE_STATUS
    assert roleless_row.source_locator_hash == ""

    with pytest.raises(ValueError, match="roleless_body_policy"):
        CouchDBPrivateSpoolIngestor(
            source_store=store,
            pg_store=pg_index,
            roleless_body_policy="guess",
        )


def test_session_level_exclusions_hermes_scope_dry_run_and_cli_redaction(capsys, monkeypatch):
    pg_store = PgVectorStore(connection=_FakePgConnection())
    store = InMemoryCouchDBSourceStore()

    # 1. Invalid hash
    res_bad = ingest_private_spool_session_from_couchdb(
        session_id_hash="not-a-sha256",
        source_store=store,
        pg_store=pg_store,
    )
    assert res_bad.status == "rejected"
    assert res_bad.reason_code == REASON_INVALID_SESSION_ID_HASH

    # 2. Not found
    res_missing = ingest_private_spool_session_from_couchdb(
        session_id_hash=_sid("missing"),
        source_store=store,
        pg_store=pg_store,
    )
    assert res_missing.status == "skipped"
    assert res_missing.reason_code == REASON_SESSION_NOT_FOUND

    # 3. Excluded status
    excluded_sid = _sid("retired")
    store.put(_make_session_doc(excluded_sid, source_status="retired"))
    res_excl = ingest_private_spool_session_from_couchdb(
        session_id_hash=excluded_sid,
        source_store=store,
        pg_store=pg_store,
    )
    assert res_excl.status == "skipped"
    assert res_excl.reason_code == REASON_SESSION_SOURCE_STATUS_EXCLUDED

    # 4. Unexpected non-private-spool status
    unknown_status_sid = _sid("weird-status")
    store.put(_make_session_doc(unknown_status_sid, source_status="external_verified"))
    res_unknown = ingest_private_spool_session_from_couchdb(
        session_id_hash=unknown_status_sid,
        source_store=store,
        pg_store=pg_store,
    )
    assert res_unknown.status == "skipped"
    assert res_unknown.reason_code == REASON_SESSION_NOT_PRIVATE_SPOOL_ONLY

    # 5. No conversation chunks
    empty_sid = _sid("empty-chunks")
    store.put(_make_session_doc(empty_sid))
    res_empty = ingest_private_spool_session_from_couchdb(
        session_id_hash=empty_sid,
        source_store=store,
        pg_store=pg_store,
    )
    assert res_empty.status == "skipped"
    assert res_empty.reason_code == REASON_NO_CONVERSATION_CHUNKS

    # 6. Hermes inconsistent project scope
    inconsistent_sid = _sid("hermes-inconsistent")
    store.put(_make_session_doc(inconsistent_sid, provider="hermes", project="neurons"))
    store.put(
        _make_chunk_doc(
            inconsistent_sid,
            chunk_id="chunk_inc",
            body="user: hi\n\nassistant: ok",
            provider="hermes",
            project="other-project",
        )
    )
    monkeypatch.setenv("HERMES_PROFILE_NAMES", "")
    res_inc = ingest_private_spool_session_from_couchdb(
        session_id_hash=inconsistent_sid,
        source_store=store,
        pg_store=pg_store,
    )
    assert res_inc.status == "rejected"
    assert res_inc.reason_code == REASON_INCONSISTENT_HERMES_PROJECT_SCOPE

    # 7. Hermes workspace + profile normalization succeeds
    hermes_norm_sid = _sid("hermes-profile-norm")
    store.put(_make_session_doc(hermes_norm_sid, provider="hermes", project="neurons"))
    store.put(
        _make_chunk_doc(
            hermes_norm_sid,
            chunk_id="chunk_prof",
            body="user: PROFILE_BODY_CANARY\n\nassistant: ok",
            provider="hermes",
            project="atlas",
        )
    )
    monkeypatch.setenv("HERMES_PROFILE_NAMES", "atlas")
    dry_res = ingest_private_spool_session_from_couchdb(
        session_id_hash=hermes_norm_sid,
        source_store=store,
        pg_store=pg_store,
        dry_run=True,
    )
    assert dry_res.status == "planned"
    assert dry_res.project == "neurons"
    assert dry_res.mutation_performed is False
    assert pg_store.get_chunk(dry_res.stored_chunk_ids[0]) is None

    # 8. CLI guard requires explicit --session-id-hash and never leaks raw hashes/bodies
    assert main([], source_store=store, pg_store=pg_store) == 2
    err_out = json.loads(capsys.readouterr().out)
    assert err_out["reason_code"] == "explicit_session_id_hash_required"
    assert err_out["mutation_performed"] is False

    rc = main(
        ["--session-id-hash", hermes_norm_sid],
        source_store=store,
        pg_store=pg_store,
    )
    assert rc == 0
    cli_stdout = capsys.readouterr().out
    cli_report = json.loads(cli_stdout)
    assert cli_report["status"] == "ok"
    assert cli_report["mutation_performed"] is True
    assert cli_report["chunks_ingested"] == 1
    assert cli_report["raw_paths_printed"] is False
    assert cli_report["raw_bodies_printed"] is False
    assert cli_report["raw_session_hashes_printed"] is False
    assert hermes_norm_sid not in cli_stdout
    assert "PROFILE_BODY_CANARY" not in cli_stdout


def test_cli_multi_session_exception_preserves_prior_mutations(capsys, monkeypatch):
    sid_ok = _sid("cli-partial-ok")
    sid_boom = _sid("cli-partial-boom")
    store = InMemoryCouchDBSourceStore()
    store.put(_make_session_doc(sid_ok))
    store.put(_make_chunk_doc(sid_ok, chunk_id="chunk_ok", body="user: hi\n\nassistant: ok"))

    fake_conn = _FakePgConnection()
    pg_store = PgVectorStore(connection=fake_conn)

    original_ingest = CouchDBPrivateSpoolIngestor.ingest_session

    def flaky_ingest(self, session_id_hash: str, *, dry_run: bool = False):
        if session_id_hash == sid_boom:
            raise RuntimeError(f"boom secret_session={sid_boom}")
        return original_ingest(self, session_id_hash, dry_run=dry_run)

    monkeypatch.setattr(CouchDBPrivateSpoolIngestor, "ingest_session", flaky_ingest)

    rc = main(
        ["--session-id-hash", sid_ok, "--session-id-hash", sid_boom],
        source_store=store,
        pg_store=pg_store,
    )
    assert rc == 1
    out = capsys.readouterr().out
    report = json.loads(out)
    assert report["status"] == "partial_or_failed"
    assert report["mutation_performed"] is True
    assert report["sessions_requested"] == 2
    assert report["session_status_counts"] == {"failed": 1, "ingested": 1}
    assert report["chunks_ingested"] == 1
    assert report["reason_counts"] == {"RuntimeError": 1}
    assert len(fake_conn.rows) == 1
    assert sid_ok not in out
    assert sid_boom not in out
    assert "boom" not in out

    # All-failed run keeps mutation_performed=False
    rc_all_fail = main(
        ["--session-id-hash", sid_boom],
        source_store=store,
        pg_store=PgVectorStore(connection=_FakePgConnection()),
    )
    assert rc_all_fail == 1
    fail_report = json.loads(capsys.readouterr().out)
    assert fail_report["status"] == "failed"
    assert fail_report["mutation_performed"] is False
    assert fail_report["reason_counts"] == {"RuntimeError": 1}


def test_max_body_bytes_clamped_to_5mib_ceiling(capsys):
    sid = _sid("max-body-clamp")
    huge_body = "user: over\n\nassistant: " + ("a" * (DEFAULT_MAX_BODY_BYTES + 256))
    store = InMemoryCouchDBSourceStore()
    store.put(_make_session_doc(sid))
    store.put(_make_chunk_doc(sid, chunk_id="chunk_clamp", body=huge_body))

    pg_store = PgVectorStore(connection=_FakePgConnection())
    ingestor = CouchDBPrivateSpoolIngestor(
        source_store=store,
        pg_store=pg_store,
        max_body_bytes=DEFAULT_MAX_BODY_BYTES * 2,
    )
    assert ingestor.max_body_bytes == DEFAULT_MAX_BODY_BYTES

    res = ingestor.ingest_session(sid)
    assert res.max_body_bytes == DEFAULT_MAX_BODY_BYTES
    assert res.status == "skipped"
    assert res.reason_code == REASON_BODY_OVERSIZED_EXCEEDS_LIMIT
    assert res.mutation_performed is False

    rc = main(
        ["--session-id-hash", sid, "--max-body-bytes", str(DEFAULT_MAX_BODY_BYTES * 2)],
        source_store=store,
        pg_store=pg_store,
    )
    assert rc == 0
    cli_report = json.loads(capsys.readouterr().out)
    assert cli_report["max_body_bytes"] == DEFAULT_MAX_BODY_BYTES
    assert cli_report["chunks_skipped"] == 1
    assert cli_report["mutation_performed"] is False


def test_oversized_routing_requires_verified_hash_on_main_path_and_format_on_fallback():
    # 1. Main path: in-memory oversized body MUST verify content_hash BEFORE oversized routing
    sid_main = _sid("oversized-hash-before-route")
    store = InMemoryCouchDBSourceStore()
    store.put(_make_session_doc(sid_main))
    big_bad_body = "user: bad\n\nassistant: " + ("x" * 2048)
    big_missing_body = "user: missing\n\nassistant: " + ("y" * 2048)
    big_valid_body = "user: valid\n\nassistant: " + ("z" * 2048)
    store.put(
        _make_chunk_doc(
            sid_main,
            chunk_id="c1_mismatch",
            body=big_bad_body,
            override_content_hash=sha256_hash("different"),
            turn_start_index=1,
        )
    )
    store.put(
        _make_chunk_doc(
            sid_main,
            chunk_id="c2_missing",
            body=big_missing_body,
            override_content_hash="not-a-hash",
            turn_start_index=2,
        )
    )
    store.put(
        _make_chunk_doc(
            sid_main,
            chunk_id="c3_valid",
            body=big_valid_body,
            turn_start_index=3,
        )
    )

    routed_main: list[dict] = []

    def handler_main(meta: dict) -> bool:
        routed_main.append(meta)
        return True

    res_main = ingest_private_spool_session_from_couchdb(
        session_id_hash=sid_main,
        source_store=store,
        pg_store=PgVectorStore(connection=_FakePgConnection()),
        max_body_bytes=1024,
        storage_max_bytes=512,
        oversized_handler=handler_main,
    )
    assert res_main.chunks_rejected == 2
    assert res_main.chunks_oversized_routed == 1
    assert res_main.reason_counts == {
        REASON_CONTENT_HASH_MISMATCH: 1,
        REASON_CONTENT_HASH_MISSING: 1,
        REASON_OVERSIZED_HANDLER_ROUTED: 1,
    }
    assert len(routed_main) == 1
    assert routed_main[0]["source_chunk_id"] == "c3_valid"
    assert routed_main[0]["body_hash_verified"] is True

    # Reject-only multi-reason session reports REASON_MULTIPLE_CHUNK_REJECTIONS
    sid_multi_rej = _sid("multi-chunk-rejections")
    store.put(_make_session_doc(sid_multi_rej))
    store.put(
        _make_chunk_doc(
            sid_multi_rej,
            chunk_id="c_m1",
            body=big_bad_body,
            override_content_hash=sha256_hash("other"),
            turn_start_index=1,
        )
    )
    store.put(
        _make_chunk_doc(
            sid_multi_rej,
            chunk_id="c_m2",
            body=big_missing_body,
            override_content_hash="",
            turn_start_index=2,
        )
    )
    res_multi_rej = ingest_private_spool_session_from_couchdb(
        session_id_hash=sid_multi_rej,
        source_store=store,
        pg_store=PgVectorStore(connection=_FakePgConnection()),
        max_body_bytes=1024,
        storage_max_bytes=512,
    )
    assert res_multi_rej.status == "rejected"
    assert res_multi_rej.reason_code == REASON_MULTIPLE_CHUNK_REJECTIONS

    # 2. Transport fallback (ResponseTooLarge): missing content_hash metadata is rejected,
    #    valid format routes with body_hash_verified=False, and exception records REASON_OVERSIZED_HANDLER_FAILED.
    sid_fb = _sid("oversized-fallback-hash-format")
    transport = _RecordingCouchTransport()
    transport.put_doc(_make_session_doc(sid_fb))
    transport.put_doc(
        _make_chunk_doc(
            sid_fb,
            chunk_id="fb_missing_hash",
            body="user: over1\n\nassistant: " + ("q" * 4096),
            override_content_hash="",
            turn_start_index=1,
        )
    )
    transport.put_doc(
        _make_chunk_doc(
            sid_fb,
            chunk_id="fb_valid_hash",
            body="user: over2\n\nassistant: " + ("w" * 4096),
            turn_start_index=2,
        )
    )

    class _FallbackHttpStore(CouchDBHttpSourceStore):
        def iter_by_session(self, *args, max_page_bytes=524288, fields=None, **kwargs):
            if fields and "body" in fields:
                return super().iter_by_session(
                    *args,
                    fields=fields,
                    max_page_bytes=min(int(max_page_bytes), 2048),
                    **kwargs,
                )
            return super().iter_by_session(
                *args,
                fields=fields,
                max_page_bytes=max_page_bytes,
                **kwargs,
            )

        def get_bounded(self, doc_id: str, *, max_response_bytes: int):
            return super().get_bounded(doc_id, max_response_bytes=min(int(max_response_bytes), 2048))

    fb_store = _FallbackHttpStore(
        base_url="http://127.0.0.1:1",
        db="transcript_source",
        transport=transport,
    )
    fb_routed: list[dict] = []

    def fb_handler(meta: dict) -> bool:
        fb_routed.append(meta)
        return True

    res_fb = ingest_private_spool_session_from_couchdb(
        session_id_hash=sid_fb,
        source_store=fb_store,
        pg_store=PgVectorStore(connection=_FakePgConnection()),
        max_body_bytes=1024,
        storage_max_bytes=512,
        oversized_handler=fb_handler,
    )
    assert res_fb.chunks_rejected == 1
    assert res_fb.chunks_oversized_routed == 1
    assert res_fb.reason_counts == {
        REASON_CONTENT_HASH_MISSING: 1,
        REASON_OVERSIZED_HANDLER_ROUTED: 1,
    }
    assert len(fb_routed) == 1
    assert fb_routed[0]["source_chunk_id"] == "fb_valid_hash"
    assert fb_routed[0]["body_hash_verified"] is False

    # Oversized handler failure records REASON_OVERSIZED_HANDLER_FAILED alongside skip
    def failing_handler(_meta: dict) -> bool:
        raise RuntimeError("router down")

    res_fail_handler = ingest_private_spool_session_from_couchdb(
        session_id_hash=sid_fb,
        source_store=fb_store,
        pg_store=PgVectorStore(connection=_FakePgConnection()),
        max_body_bytes=1024,
        storage_max_bytes=512,
        oversized_handler=failing_handler,
    )
    assert res_fail_handler.reason_counts[REASON_BODY_OVERSIZED_EXCEEDS_LIMIT] == 1
    assert res_fail_handler.reason_counts[REASON_OVERSIZED_HANDLER_FAILED] == 1


def test_canonical_body_hash_and_chunk_id_differ_from_raw_couchdb_body_idempotently():
    sid = _sid("canonical-vs-raw-hash")
    raw_body = "user: inspect dataset_id field\n\nassistant: mapped cleanly"
    raw_couchdb_hash = sha256_hash(raw_body)
    store = InMemoryCouchDBSourceStore()
    store.put(_make_session_doc(sid))
    store.put(
        _make_chunk_doc(
            sid,
            chunk_id="chunk_canonical_diff",
            body=raw_body,
            override_content_hash=raw_couchdb_hash,
        )
    )

    fake_conn = _FakePgConnection()
    pg_store = PgVectorStore(connection=fake_conn)
    first = ingest_private_spool_session_from_couchdb(
        session_id_hash=sid,
        source_store=store,
        pg_store=pg_store,
    )
    assert first.status == "ingested"
    assert first.chunks_ingested == 1
    stored = pg_store.get_chunk(first.stored_chunk_ids[0])
    assert stored is not None
    expected_canonical = "user: inspect dataset_ref field\n\nassistant: mapped cleanly"
    assert stored.content_markdown == expected_canonical
    assert stored.content_hash == sha256_hash(expected_canonical)
    assert stored.content_hash != raw_couchdb_hash
    assert stored.chunk_id == derive_private_spool_pg_chunk_id(
        project="neurons",
        provider="hermes",
        session_id_hash=sid,
        content_hash=stored.content_hash,
    )

    second = ingest_private_spool_session_from_couchdb(
        session_id_hash=sid,
        source_store=store,
        pg_store=pg_store,
    )
    assert second.status == "skipped_duplicate"
    assert second.reason_code == REASON_DUPLICATE_CONTENT_HASH
    assert second.mutation_performed is False
    assert len(fake_conn.rows) == 1


def test_cli_schema_precheck_blocks_missing_provenance_columns(capsys):
    conn_missing_all = _FakePgConnection(schema_columns=set())
    pg_missing_all = PgVectorStore(connection=conn_missing_all)
    assert pg_missing_all.missing_session_chunk_provenance_columns() == [
        "source_status",
        "source_locator_hash",
    ]

    conn_partial = _FakePgConnection(schema_columns={"source_status"})
    pg_partial = PgVectorStore(connection=conn_partial)
    assert pg_partial.missing_session_chunk_provenance_columns() == ["source_locator_hash"]

    conn_ready = _FakePgConnection()
    assert PgVectorStore(connection=conn_ready).missing_session_chunk_provenance_columns() == []

    sid = _sid("schema-precheck-sid")
    store = InMemoryCouchDBSourceStore()
    store.put(_make_session_doc(sid))
    store.put(_make_chunk_doc(sid, chunk_id="chunk_schema", body="user: hi\n\nassistant: ok"))

    rc = main(
        ["--session-id-hash", sid],
        source_store=store,
        pg_store=pg_partial,
    )
    assert rc == 2
    report = json.loads(capsys.readouterr().out)
    assert report["status"] == "schema_migration_required"
    assert report["reason_code"] == REASON_SCHEMA_PROVENANCE_COLUMNS_MISSING
    assert report["missing_columns"] == ["source_locator_hash"]
    assert report["mutation_performed"] is False
    assert len(conn_partial.rows) == 0


def test_fallback_without_bounded_reader_fails_closed_without_unbounded_get():
    sid = _sid("no-bounded-reader")
    session_doc = _make_session_doc(sid)
    chunk_doc = _make_chunk_doc(sid, chunk_id="chunk_unbounded", body="user: hi\n\nassistant: ok")
    meta_doc = {key: value for key, value in chunk_doc.items() if key != "body"}

    class _NoBoundedReaderStore:
        def __init__(self) -> None:
            self.get_calls: list[str] = []

        def iter_by_session(self, *, doc_type, fields=None, **_kwargs):
            if doc_type == SourceDocType.TRANSCRIPT_SESSION:
                return [session_doc]
            if fields and "body" in fields:
                raise SourceStoreResponseTooLarge("chunk page exceeded byte budget")
            return [meta_doc]

        def get(self, doc_id: str):
            self.get_calls.append(doc_id)
            return chunk_doc if doc_id == chunk_doc["_id"] else None

    store = _NoBoundedReaderStore()
    assert not hasattr(store, "get_bounded")
    res = ingest_private_spool_session_from_couchdb(
        session_id_hash=sid,
        source_store=store,
        pg_store=PgVectorStore(connection=_FakePgConnection()),
    )
    # The only permitted unbounded-shape read is the active-source-revision
    # pointer probe; the chunk body itself must never be fetched via get().
    assert store.get_calls == [active_source_revision_pointer_doc_id(sid)]
    assert res.status == "rejected"
    assert res.reason_code == REASON_BOUNDED_READER_UNAVAILABLE
    assert res.chunks_rejected == 1
    assert res.mutation_performed is False

    # Also verify combined skip/route multi-reason session uses REASON_MULTIPLE_CHUNK_SKIPS
    sid_multi_skip = _sid("multi-chunk-skips")
    mem_store = InMemoryCouchDBSourceStore()
    mem_store.put(_make_session_doc(sid_multi_skip))
    mem_store.put(
        _make_chunk_doc(
            sid_multi_skip,
            chunk_id="skip_roleless",
            body="roleless single part",
            turn_start_index=1,
        )
    )
    mem_store.put(
        _make_chunk_doc(
            sid_multi_skip,
            chunk_id="skip_retired",
            body="user: retired\n\nassistant: old",
            source_status="retired",
            turn_start_index=2,
        )
    )
    res_multi_skip = ingest_private_spool_session_from_couchdb(
        session_id_hash=sid_multi_skip,
        source_store=mem_store,
        pg_store=PgVectorStore(connection=_FakePgConnection()),
    )
    assert res_multi_skip.status == "skipped"
    assert res_multi_skip.reason_code == REASON_MULTIPLE_CHUNK_SKIPS


def test_duplicate_hit_records_existing_provenance_and_flags_mismatch():
    body = "user: dedup provenance check\n\nassistant: answer"
    body_hash = sha256_hash(body)
    store = InMemoryCouchDBSourceStore()
    fake_conn = _FakePgConnection()
    pg_store = PgVectorStore(connection=fake_conn)

    # 1. Existing PG row with legacy empty source_status
    sid_legacy = _sid("dup-legacy-prov")
    store.put(_make_session_doc(sid_legacy))
    store.put(_make_chunk_doc(sid_legacy, chunk_id="c_legacy", body=body))
    legacy_id = derive_private_spool_pg_chunk_id(
        project="neurons",
        provider="hermes",
        session_id_hash=sid_legacy,
        content_hash=body_hash,
    )
    pg_store.insert_chunk(
        SessionChunk(
            chunk_id=legacy_id,
            session_id_hash=sid_legacy,
            project="neurons",
            provider="hermes",
            content_markdown=body,
            content_hash=body_hash,
            embedding_model=LOCAL_EMBEDDING_MODEL,
            source_status="",
            source_locator_hash="",
        )
    )
    res_legacy = ingest_private_spool_session_from_couchdb(
        session_id_hash=sid_legacy,
        source_store=store,
        pg_store=pg_store,
    )
    assert res_legacy.status == "skipped_duplicate"
    assert res_legacy.chunk_outcomes[0].existing_source_status == ""
    assert res_legacy.chunk_outcomes[0].existing_source_locator_hash == ""
    assert res_legacy.chunk_outcomes[0].notes == (REASON_DUPLICATE_PROVENANCE_MISMATCH,)
    assert res_legacy.reason_counts == {
        REASON_DUPLICATE_CONTENT_HASH: 1,
        REASON_DUPLICATE_PROVENANCE_MISMATCH: 1,
    }

    # 2. Existing PG row with verified provenance & locator hash records exact provenance
    #    and NEVER leaks existing_source_locator_hash into to_public_summary().
    sid_verified = _sid("dup-verified-prov")
    verified_locator = sha256_hash("secret-mac-path-canary")
    store.put(_make_session_doc(sid_verified))
    store.put(_make_chunk_doc(sid_verified, chunk_id="c_ver1", body=body, turn_start_index=1))
    store.put(_make_chunk_doc(sid_verified, chunk_id="c_ver2", body=body, turn_start_index=2))
    verified_id = derive_private_spool_pg_chunk_id(
        project="neurons",
        provider="hermes",
        session_id_hash=sid_verified,
        content_hash=body_hash,
    )
    pg_store.insert_chunk(
        SessionChunk(
            chunk_id=verified_id,
            session_id_hash=sid_verified,
            project="neurons",
            provider="hermes",
            content_markdown=body,
            content_hash=body_hash,
            embedding_model=LOCAL_EMBEDDING_MODEL,
            source_status="verified",
            source_locator_hash=verified_locator,
        )
    )
    res_verified = ingest_private_spool_session_from_couchdb(
        session_id_hash=sid_verified,
        source_store=store,
        pg_store=pg_store,
    )
    assert res_verified.status == "skipped_duplicate"
    assert res_verified.chunks_duplicate == 2
    for outcome in res_verified.chunk_outcomes:
        assert outcome.existing_source_status == "verified"
        assert outcome.existing_source_locator_hash == verified_locator
        assert outcome.notes == (REASON_DUPLICATE_PROVENANCE_MISMATCH,)
    summary_json = json.dumps(res_verified.to_public_summary(), sort_keys=True)
    assert verified_locator not in summary_json

    # 3. Matching private-spool provenance has no mismatch note
    sid_match = _sid("dup-match-prov")
    store.put(_make_session_doc(sid_match))
    store.put(_make_chunk_doc(sid_match, chunk_id="c_match", body=body))
    first_match = ingest_private_spool_session_from_couchdb(
        session_id_hash=sid_match,
        source_store=store,
        pg_store=pg_store,
    )
    assert first_match.status == "ingested"
    second_match = ingest_private_spool_session_from_couchdb(
        session_id_hash=sid_match,
        source_store=store,
        pg_store=pg_store,
    )
    assert second_match.chunk_outcomes[0].existing_source_status == PRIVATE_SPOOL_SOURCE_STATUS
    assert second_match.chunk_outcomes[0].existing_source_locator_hash == ""
    assert second_match.chunk_outcomes[0].notes == ()
    assert second_match.reason_counts == {REASON_DUPLICATE_CONTENT_HASH: 1}

    # 4. Oversized split duplicate against legacy empty provenance rows
    sid_split_dup = _sid("dup-split-legacy-prov")
    big_body = "user: split\n\nassistant: " + ("abcdefghij" * ((STORAGE_MAX_BYTES // 10) + 200))
    big_hash = sha256_hash(big_body)
    store.put(_make_session_doc(sid_split_dup))
    store.put(_make_chunk_doc(sid_split_dup, chunk_id="c_split_dup", body=big_body))
    base_split_id = derive_private_spool_pg_chunk_id(
        project="neurons",
        provider="hermes",
        session_id_hash=sid_split_dup,
        content_hash=big_hash,
    )
    for idx, piece in enumerate(split_oversized_utf8(big_body, max_bytes=STORAGE_MAX_BYTES)):
        pg_store.insert_chunk(
            SessionChunk(
                chunk_id=derived_chunk_id(base_split_id, idx),
                session_id_hash=sid_split_dup,
                project="neurons",
                provider="hermes",
                chunk_index=idx,
                content_markdown=piece,
                content_hash=sha256_hash(piece),
                embedding_model=LOCAL_EMBEDDING_MODEL,
                source_status="",
                source_locator_hash="",
            )
        )
    res_split_dup = ingest_private_spool_session_from_couchdb(
        session_id_hash=sid_split_dup,
        source_store=store,
        pg_store=pg_store,
    )
    assert res_split_dup.status == "skipped_duplicate"
    assert res_split_dup.chunk_outcomes[0].existing_source_status == ""
    assert res_split_dup.chunk_outcomes[0].notes == (REASON_DUPLICATE_PROVENANCE_MISMATCH,)


def test_cli_dsn_reuses_single_pg_connection_with_per_session_commit_and_partial_write_rollback(
    monkeypatch, capsys
):
    sid_1 = _sid("dsn-single-conn-ok-1")
    sid_2 = _sid("dsn-single-conn-partial")
    sid_3 = _sid("dsn-single-conn-ok-3")
    body_1a = "user: one alpha\n\nassistant: reply one alpha"
    body_1b = "user: one beta\n\nassistant: reply one beta"
    body_2a = "user: two alpha\n\nassistant: reply two alpha"
    body_2b = "user: two beta\n\nassistant: reply two beta"
    body_3a = "user: three alpha\n\nassistant: reply three alpha"

    store = InMemoryCouchDBSourceStore()
    store.put(_make_session_doc(sid_1))
    store.put(_make_chunk_doc(sid_1, chunk_id="c1a", body=body_1a, turn_start_index=1))
    store.put(_make_chunk_doc(sid_1, chunk_id="c1b", body=body_1b, turn_start_index=2))
    store.put(_make_session_doc(sid_2))
    store.put(_make_chunk_doc(sid_2, chunk_id="c2a", body=body_2a, turn_start_index=1))
    store.put(_make_chunk_doc(sid_2, chunk_id="c2b", body=body_2b, turn_start_index=2))
    store.put(_make_session_doc(sid_3))
    store.put(_make_chunk_doc(sid_3, chunk_id="c3a", body=body_3a))

    pg_id_2a = derive_private_spool_pg_chunk_id(
        project="neurons",
        provider="hermes",
        session_id_hash=sid_2,
        content_hash=sha256_hash(body_2a),
    )
    pg_id_2b = derive_private_spool_pg_chunk_id(
        project="neurons",
        provider="hermes",
        session_id_hash=sid_2,
        content_hash=sha256_hash(body_2b),
    )
    fake_conn = _FakePgConnection(fail_on_chunk_ids={pg_id_2b})
    connect_calls: list[tuple[str, dict]] = []

    import psycopg

    def fake_connect(dsn, **kwargs):
        connect_calls.append((dsn, kwargs))
        return fake_conn

    monkeypatch.setattr(psycopg, "connect", fake_connect)

    rc = main(
        [
            "--session-id-hash",
            sid_1,
            "--session-id-hash",
            sid_2,
            "--session-id-hash",
            sid_3,
            "--pg-dsn",
            "postgresql://unit-test/db",
        ],
        source_store=store,
    )

    assert len(connect_calls) == 1
    assert connect_calls[0][0] == "postgresql://unit-test/db"
    assert "row_factory" in connect_calls[0][1]
    assert rc == 1
    report = json.loads(capsys.readouterr().out)
    assert report["status"] == "partial_or_failed"
    assert report["sessions_requested"] == 3
    assert report["session_status_counts"] == {"failed": 1, "ingested": 2}
    assert report["chunks_ingested"] == 3
    assert report["reason_counts"] == {"RuntimeError": 1}
    assert pg_id_2a in fake_conn.insert_calls
    assert pg_id_2a not in fake_conn.rows
    assert pg_id_2b not in fake_conn.rows
    assert len(fake_conn.rows) == 3
    assert len(fake_conn.local_outbox) == 3
    assert fake_conn.commit_count == 2
    assert fake_conn.rollback_count == 1
    assert fake_conn.close_count == 1
    assert fake_conn.closed is True
    assert fake_conn.events == ["commit", "rollback", "commit", "close"]

    dry_conn = _FakePgConnection()
    dry_connect_calls: list[tuple[str, dict]] = []

    def dry_connect(dsn, **kwargs):
        dry_connect_calls.append((dsn, kwargs))
        return dry_conn

    monkeypatch.setattr(psycopg, "connect", dry_connect)
    dry_rc = main(
        [
            "--session-id-hash",
            sid_1,
            "--session-id-hash",
            sid_3,
            "--pg-dsn",
            "postgresql://unit-test/db",
            "--dry-run",
        ],
        source_store=store,
    )

    assert len(dry_connect_calls) == 1
    assert dry_rc == 0
    json.loads(capsys.readouterr().out)
    assert dry_conn.commit_count == 2
    assert dry_conn.rollback_count == 0
    assert dry_conn.close_count == 1
    assert dry_conn.closed is True
    assert dry_conn.rows == {}


def test_cli_dsn_closes_connection_on_early_returns_and_preserves_injected_pg_store(
    monkeypatch, capsys
):
    import psycopg

    store = InMemoryCouchDBSourceStore()

    schema_conn = _FakePgConnection(schema_columns={"source_status"})
    connect_calls: list[tuple[str, dict]] = []

    def schema_connect(dsn, **kwargs):
        connect_calls.append((dsn, kwargs))
        return schema_conn

    monkeypatch.setattr(psycopg, "connect", schema_connect)
    rc = main(
        [
            "--session-id-hash",
            _sid("dsn-schema-missing"),
            "--pg-dsn",
            "postgresql://unit-test/db",
        ],
        source_store=store,
    )
    assert rc == 2
    json.loads(capsys.readouterr().out)
    assert len(connect_calls) == 1
    assert schema_conn.close_count == 1
    assert schema_conn.closed is True
    assert schema_conn.commit_count == 0

    setup_conn = _FakePgConnection()
    connect_calls = []

    def setup_connect(dsn, **kwargs):
        connect_calls.append((dsn, kwargs))
        return setup_conn

    monkeypatch.setattr(psycopg, "connect", setup_connect)
    rc = main(
        [
            "--session-id-hash",
            _sid("dsn-setup-error"),
            "--pg-dsn",
            "postgresql://unit-test/db",
            "--max-body-bytes",
            "0",
        ],
        source_store=store,
    )
    assert rc == 1
    json.loads(capsys.readouterr().out)
    assert len(connect_calls) == 1
    assert setup_conn.close_count == 1
    assert setup_conn.closed is True
    assert setup_conn.commit_count == 0

    class _CommitFailingConnection(_FakePgConnection):
        def commit(self) -> None:
            if self.closed:
                raise RuntimeError("connection is closed")
            raise RuntimeError("commit boom")

    commit_conn = _CommitFailingConnection()
    connect_calls = []

    def commit_connect(dsn, **kwargs):
        connect_calls.append((dsn, kwargs))
        return commit_conn

    monkeypatch.setattr(psycopg, "connect", commit_connect)
    sid_commit = _sid("dsn-commit-failure")
    commit_store = InMemoryCouchDBSourceStore()
    commit_store.put(_make_session_doc(sid_commit))
    commit_store.put(
        _make_chunk_doc(
            sid_commit,
            chunk_id="commit_chunk",
            body="user: commit\n\nassistant: failure",
        )
    )
    rc = main(
        [
            "--session-id-hash",
            sid_commit,
            "--pg-dsn",
            "postgresql://unit-test/db",
        ],
        source_store=commit_store,
    )
    assert rc == 1
    report = json.loads(capsys.readouterr().out)
    assert report["sessions_requested"] == 1
    assert report["session_status_counts"] == {"failed": 1}
    assert report["mutation_performed"] is False
    assert commit_conn.rollback_count == 1
    assert commit_conn.close_count == 1
    assert commit_conn.closed is True
    assert commit_conn.rows == {}

    def forbidden_connect(*_args, **_kwargs):
        raise AssertionError("must not open new connection")

    monkeypatch.setattr(psycopg, "connect", forbidden_connect)
    sid_injected_ok = _sid("injected-pg-ok")
    sid_injected_fail = _sid("injected-pg-fail")
    injected_store = InMemoryCouchDBSourceStore()
    ok_body = "user: injected ok\n\nassistant: owned by caller"
    fail_body = "user: injected fail\n\nassistant: rollback caller owned"
    injected_store.put(_make_session_doc(sid_injected_ok))
    injected_store.put(
        _make_chunk_doc(sid_injected_ok, chunk_id="injected_ok", body=ok_body)
    )
    injected_store.put(_make_session_doc(sid_injected_fail))
    injected_store.put(
        _make_chunk_doc(sid_injected_fail, chunk_id="injected_fail", body=fail_body)
    )
    fail_pg_id = derive_private_spool_pg_chunk_id(
        project="neurons",
        provider="hermes",
        session_id_hash=sid_injected_fail,
        content_hash=sha256_hash(fail_body),
    )
    injected_conn = _FakePgConnection(fail_on_chunk_ids={fail_pg_id})
    rc = main(
        [
            "--session-id-hash",
            sid_injected_ok,
            "--session-id-hash",
            sid_injected_fail,
        ],
        source_store=injected_store,
        pg_store=PgVectorStore(connection=injected_conn),
    )
    assert rc == 1
    json.loads(capsys.readouterr().out)
    assert injected_conn.commit_count == 0
    assert injected_conn.rollback_count == 0
    assert injected_conn.close_count == 0
    assert injected_conn.closed is False


def test_storage_max_bytes_below_four_rejected_at_construction():
    for bad in (1, 2, 3):
        with pytest.raises(ValueError, match="storage_max_bytes must be >= 4"):
            CouchDBPrivateSpoolIngestor(
                source_store=object(), pg_store=object(), storage_max_bytes=bad
            )
    ingestor = CouchDBPrivateSpoolIngestor(
        source_store=object(), pg_store=object(), storage_max_bytes=4
    )
    assert ingestor.storage_max_bytes == 4
    with pytest.raises(ValueError):
        CouchDBPrivateSpoolIngestor(
            source_store=object(), pg_store=object(), max_session_body_bytes=0
        )


def test_nul_body_rejected_as_invalid_text_before_oversized_routing():
    sid = _sid("nul-before-oversized")
    body = "user: a\n\nassistant: bad\x00" + ("x" * 64)
    store = InMemoryCouchDBSourceStore()
    store.put(_make_session_doc(sid))
    store.put(_make_chunk_doc(sid, chunk_id="c_nul", body=body))
    routed: list[dict] = []
    result = ingest_private_spool_session_from_couchdb(
        session_id_hash=sid,
        source_store=store,
        pg_store=PgVectorStore(connection=_FakePgConnection()),
        max_body_bytes=16,
        oversized_handler=lambda meta: routed.append(meta) or True,
    )
    assert routed == []
    assert result.status == "rejected"
    assert result.chunk_outcomes[0].reason_code == REASON_INVALID_TEXT_NUL


def test_active_source_revision_pointer_skips_session_without_mutation():
    sid = _sid("active-pointer-session")
    store = InMemoryCouchDBSourceStore()
    store.put(_make_session_doc(sid))
    store.put(
        _make_chunk_doc(sid, chunk_id="c1", body="user: hi\n\nassistant: hello there")
    )
    store.put(
        {
            "_id": active_source_revision_pointer_doc_id(sid),
            "doc_type": SourceDocType.ACTIVE_SOURCE_REVISION,
            "session_id_hash": sid,
        }
    )
    conn = _FakePgConnection()
    result = ingest_private_spool_session_from_couchdb(
        session_id_hash=sid,
        source_store=store,
        pg_store=PgVectorStore(connection=conn),
    )
    assert result.status == "skipped"
    assert result.reason_code == REASON_ACTIVE_SOURCE_REVISION_PRESENT
    assert result.mutation_performed is False
    assert conn.rows == {}


def test_session_body_budget_exceeded_skips_without_partial_writes():
    sid = _sid("session-body-budget")
    store = InMemoryCouchDBSourceStore()
    store.put(_make_session_doc(sid))
    body = "user: budget\n\nassistant: " + ("b" * 1000)
    store.put(_make_chunk_doc(sid, chunk_id="c1", body=body, turn_start_index=1))
    store.put(_make_chunk_doc(sid, chunk_id="c2", body=body, turn_start_index=2))
    conn = _FakePgConnection()
    result = ingest_private_spool_session_from_couchdb(
        session_id_hash=sid,
        source_store=store,
        pg_store=PgVectorStore(connection=conn),
        max_session_body_bytes=1500,
    )
    assert result.status == "skipped"
    assert result.reason_code == REASON_SESSION_BODY_BUDGET_EXCEEDED
    assert result.mutation_performed is False
    assert conn.rows == {}


def test_storage_layout_change_reuses_existing_layout_without_double_write():
    body = "user: layout\n\nassistant: " + ("abcdefghij" * 20000)

    # Single-row layout (default storage) -> rerun with smaller storage.
    sid_single = _sid("layout-single-first")
    store = InMemoryCouchDBSourceStore()
    store.put(_make_session_doc(sid_single))
    store.put(_make_chunk_doc(sid_single, chunk_id="c_big", body=body))
    conn = _FakePgConnection()
    pg = PgVectorStore(connection=conn)
    first = ingest_private_spool_session_from_couchdb(
        session_id_hash=sid_single, source_store=store, pg_store=pg
    )
    assert first.mutation_performed is True
    rows_after_first = dict(conn.rows)
    second = ingest_private_spool_session_from_couchdb(
        session_id_hash=sid_single,
        source_store=store,
        pg_store=pg,
        storage_max_bytes=65536,
    )
    assert second.status == "skipped_duplicate"
    assert second.mutation_performed is False
    assert conn.rows == rows_after_first

    # Split layout (small storage) -> rerun with default storage (single).
    sid_split = _sid("layout-split-first")
    store.put(_make_session_doc(sid_split))
    store.put(_make_chunk_doc(sid_split, chunk_id="c_big", body=body))
    conn2 = _FakePgConnection()
    pg2 = PgVectorStore(connection=conn2)
    first_split = ingest_private_spool_session_from_couchdb(
        session_id_hash=sid_split,
        source_store=store,
        pg_store=pg2,
        storage_max_bytes=65536,
    )
    assert first_split.chunks_oversized_split == 1
    rows_after_split = dict(conn2.rows)
    second_single = ingest_private_spool_session_from_couchdb(
        session_id_hash=sid_split, source_store=store, pg_store=pg2
    )
    assert second_single.status == "skipped_duplicate"
    assert second_single.mutation_performed is False
    assert conn2.rows == rows_after_split


def _insert_existing_part(
    pg, *, sid, base_id, index, piece, source_status=PRIVATE_SPOOL_SOURCE_STATUS
):
    pg.insert_chunk(
        SessionChunk(
            chunk_id=derived_chunk_id(base_id, index),
            session_id_hash=sid,
            project="neurons",
            provider="hermes",
            content_markdown=piece,
            content_hash=sha256_hash(piece),
            embedding_model=LOCAL_EMBEDDING_MODEL,
            source_status=source_status,
            source_locator_hash="",
        )
    )


def _base_id_for(sid, body):
    return derive_private_spool_pg_chunk_id(
        project="neurons",
        provider="hermes",
        session_id_hash=sid,
        content_hash=sha256_hash(body),
    )


def _joined_parts(pg, part_ids):
    return "".join(pg.get_chunk(part_id).content_markdown for part_id in part_ids)


def test_incomplete_prefix_split_completed_on_single_path_without_base_row():
    sid = _sid("incomplete-prefix-single")
    body = "user: incomplete\n\nassistant: " + ("abcdefghij" * 10000)
    pieces_s1 = split_oversized_utf8(body, max_bytes=65536)
    assert len(pieces_s1) == 2
    store = InMemoryCouchDBSourceStore()
    store.put(_make_session_doc(sid))
    store.put(_make_chunk_doc(sid, chunk_id="c_big", body=body))
    conn = _FakePgConnection()
    pg = PgVectorStore(connection=conn)
    base_id = _base_id_for(sid, body)
    part_ids = tuple(derived_chunk_id(base_id, i) for i in range(2))
    _insert_existing_part(pg, sid=sid, base_id=base_id, index=0, piece=pieces_s1[0])
    assert set(conn.rows) == {part_ids[0]}

    planned = ingest_private_spool_session_from_couchdb(
        session_id_hash=sid, source_store=store, pg_store=pg, dry_run=True
    )
    assert planned.chunk_outcomes[0].status == "planned_oversized_split"
    assert planned.chunk_outcomes[0].stored_chunk_ids == part_ids
    assert set(conn.rows) == {part_ids[0]}

    result = ingest_private_spool_session_from_couchdb(
        session_id_hash=sid, source_store=store, pg_store=pg
    )
    outcome = result.chunk_outcomes[0]
    assert outcome.status == "ingested_oversized_split"
    assert outcome.stored_chunk_ids == part_ids
    assert base_id not in conn.rows
    assert set(conn.rows) == set(part_ids)
    assert _joined_parts(pg, part_ids) == body

    rows_after_completion = dict(conn.rows)
    rerun = ingest_private_spool_session_from_couchdb(
        session_id_hash=sid, source_store=store, pg_store=pg
    )
    assert rerun.status == "skipped_duplicate"
    assert rerun.mutation_performed is False
    assert conn.rows == rows_after_completion


def test_incomplete_prefix_split_completed_at_different_split_size():
    sid = _sid("incomplete-prefix-diff-size")
    body = "user: incomplete-diff\n\nassistant: " + ("abcdefghij" * 20000)
    pieces_s1 = split_oversized_utf8(body, max_bytes=65536)
    assert len(pieces_s1) >= 3
    store = InMemoryCouchDBSourceStore()
    store.put(_make_session_doc(sid))
    store.put(_make_chunk_doc(sid, chunk_id="c_a", body=body, turn_start_index=1))
    store.put(_make_chunk_doc(sid, chunk_id="c_b", body=body, turn_start_index=2))
    conn = _FakePgConnection()
    pg = PgVectorStore(connection=conn)
    base_id = _base_id_for(sid, body)
    _insert_existing_part(
        pg, sid=sid, base_id=base_id, index=0, piece=pieces_s1[0], source_status=""
    )

    planned = ingest_private_spool_session_from_couchdb(
        session_id_hash=sid,
        source_store=store,
        pg_store=pg,
        storage_max_bytes=131072,
        dry_run=True,
    )
    assert planned.chunk_outcomes[0].status == "planned_oversized_split"
    assert set(conn.rows) == {derived_chunk_id(base_id, 0)}

    result = ingest_private_spool_session_from_couchdb(
        session_id_hash=sid,
        source_store=store,
        pg_store=pg,
        storage_max_bytes=131072,
    )
    first, second = result.chunk_outcomes
    # S1 part_0 (64KiB) reused; remainder split at 128KiB -> part_1, part_2.
    part_ids = tuple(derived_chunk_id(base_id, i) for i in range(3))
    assert first.status == "ingested_oversized_split"
    assert first.stored_chunk_ids == part_ids
    assert base_id not in conn.rows
    assert set(conn.rows) == set(part_ids)
    assert _joined_parts(pg, part_ids) == body
    assert second.status == "skipped_duplicate"
    assert second.existing_source_status == ""
    assert second.existing_source_locator_hash == ""
    assert second.notes == (REASON_DUPLICATE_PROVENANCE_MISMATCH,)


def test_incomplete_prefix_with_existing_base_row_does_not_complete_suffix():
    sid = _sid("incomplete-with-base-row")
    body = "user: incomplete-base\n\nassistant: " + ("abcdefghij" * 20000)
    pieces_s1 = split_oversized_utf8(body, max_bytes=65536)
    assert len(pieces_s1) >= 3
    store = InMemoryCouchDBSourceStore()
    store.put(_make_session_doc(sid))
    store.put(_make_chunk_doc(sid, chunk_id="c_big", body=body))
    conn = _FakePgConnection()
    pg = PgVectorStore(connection=conn)
    base_id = _base_id_for(sid, body)
    pg.insert_chunk(
        SessionChunk(
            chunk_id=base_id,
            session_id_hash=sid,
            project="neurons",
            provider="hermes",
            content_markdown=body,
            content_hash=sha256_hash(body),
            embedding_model=LOCAL_EMBEDDING_MODEL,
            source_status=PRIVATE_SPOOL_SOURCE_STATUS,
            source_locator_hash="",
        )
    )
    _insert_existing_part(pg, sid=sid, base_id=base_id, index=0, piece=pieces_s1[0])
    rows_before = dict(conn.rows)

    result = ingest_private_spool_session_from_couchdb(
        session_id_hash=sid,
        source_store=store,
        pg_store=pg,
        storage_max_bytes=131072,
    )

    assert result.status == "skipped_duplicate"
    assert result.chunk_outcomes[0].stored_chunk_ids == (base_id,)
    assert result.mutation_performed is False
    assert conn.rows == rows_before


def test_incomplete_prefix_with_natural_scope_duplicate_does_not_complete_suffix():
    sid = _sid("incomplete-with-natural-match")
    body = "user: incomplete-natural\n\nassistant: " + ("abcdefghij" * 20000)
    pieces_s1 = split_oversized_utf8(body, max_bytes=65536)
    assert len(pieces_s1) >= 3
    store = InMemoryCouchDBSourceStore()
    store.put(_make_session_doc(sid))
    store.put(_make_chunk_doc(sid, chunk_id="c_big", body=body))
    conn = _FakePgConnection()
    pg = PgVectorStore(connection=conn)
    base_id = _base_id_for(sid, body)
    pg.insert_chunk(
        SessionChunk(
            chunk_id="legacy-other-chunk-id",
            session_id_hash=sid,
            project="neurons",
            provider="hermes",
            content_markdown=body,
            content_hash=sha256_hash(body),
            embedding_model=LOCAL_EMBEDDING_MODEL,
            source_status=PRIVATE_SPOOL_SOURCE_STATUS,
            source_locator_hash="",
        )
    )
    _insert_existing_part(pg, sid=sid, base_id=base_id, index=0, piece=pieces_s1[0])
    rows_before = dict(conn.rows)

    result = ingest_private_spool_session_from_couchdb(
        session_id_hash=sid,
        source_store=store,
        pg_store=pg,
        storage_max_bytes=131072,
    )

    assert result.status == "skipped_duplicate"
    assert result.chunk_outcomes[0].stored_chunk_ids == ("legacy-other-chunk-id",)
    assert result.mutation_performed is False
    assert conn.rows == rows_before


def test_mixed_size_prefix_beyond_current_split_count_can_complete():
    sid = _sid("mixed-size-prefix-retry")
    body = "user: mixed-retry\n\nassistant: " + ("abcdefghij" * 50000)
    pieces_s1 = split_oversized_utf8(body, max_bytes=65536)
    assert len(pieces_s1) >= 5
    store = InMemoryCouchDBSourceStore()
    store.put(_make_session_doc(sid))
    store.put(_make_chunk_doc(sid, chunk_id="c_big", body=body))
    conn = _FakePgConnection()
    pg = PgVectorStore(connection=conn)
    base_id = _base_id_for(sid, body)
    for index in range(5):
        _insert_existing_part(
            pg, sid=sid, base_id=base_id, index=index, piece=pieces_s1[index]
        )

    result = ingest_private_spool_session_from_couchdb(
        session_id_hash=sid,
        source_store=store,
        pg_store=pg,
        storage_max_bytes=131072,
    )

    outcome = result.chunk_outcomes[0]
    prefix = "".join(pieces_s1[:5])
    remainder_pieces = split_oversized_utf8(body[len(prefix) :], max_bytes=131072)
    assert outcome.status == "ingested_oversized_split"
    assert _joined_parts(pg, outcome.stored_chunk_ids) == body
    assert len(outcome.stored_chunk_ids) == 5 + len(remainder_pieces)


def test_gap_incomplete_split_rejected_fail_closed_without_mutation():
    sid = _sid("incomplete-gap")
    body = "user: incomplete-gap\n\nassistant: " + ("abcdefghij" * 20000)
    pieces_s1 = split_oversized_utf8(body, max_bytes=65536)
    assert len(pieces_s1) >= 3
    store = InMemoryCouchDBSourceStore()
    store.put(_make_session_doc(sid))
    store.put(_make_chunk_doc(sid, chunk_id="c_big", body=body))
    conn = _FakePgConnection()
    pg = PgVectorStore(connection=conn)
    base_id = _base_id_for(sid, body)
    _insert_existing_part(pg, sid=sid, base_id=base_id, index=2, piece=pieces_s1[2])
    rows_before = dict(conn.rows)

    single = ingest_private_spool_session_from_couchdb(
        session_id_hash=sid, source_store=store, pg_store=pg
    )
    assert single.chunk_outcomes[0].status == "rejected"
    assert single.chunk_outcomes[0].reason_code == REASON_PG_CHUNK_IDENTITY_CONFLICT
    assert single.mutation_performed is False
    assert conn.rows == rows_before
    assert base_id not in conn.rows

    split = ingest_private_spool_session_from_couchdb(
        session_id_hash=sid,
        source_store=store,
        pg_store=pg,
        storage_max_bytes=131072,
    )
    assert split.chunk_outcomes[0].status == "rejected"
    assert split.chunk_outcomes[0].reason_code == REASON_PG_CHUNK_IDENTITY_CONFLICT
    assert split.mutation_performed is False
    assert conn.rows == rows_before


def test_split_partial_reuse_propagates_provenance_to_seen_cache():
    sid = _sid("split-partial-provenance")
    big_body = "user: split\n\nassistant: " + (
        "abcdefghij" * ((STORAGE_MAX_BYTES // 10) + 200)
    )
    big_hash = sha256_hash(big_body)
    store = InMemoryCouchDBSourceStore()
    store.put(_make_session_doc(sid))
    store.put(_make_chunk_doc(sid, chunk_id="c_a", body=big_body, turn_start_index=1))
    store.put(_make_chunk_doc(sid, chunk_id="c_b", body=big_body, turn_start_index=2))
    conn = _FakePgConnection()
    pg = PgVectorStore(connection=conn)
    base_id = derive_private_spool_pg_chunk_id(
        project="neurons",
        provider="hermes",
        session_id_hash=sid,
        content_hash=big_hash,
    )
    piece0 = split_oversized_utf8(big_body, max_bytes=STORAGE_MAX_BYTES)[0]
    pg.insert_chunk(
        SessionChunk(
            chunk_id=derived_chunk_id(base_id, 0),
            session_id_hash=sid,
            project="neurons",
            provider="hermes",
            content_markdown=piece0,
            content_hash=sha256_hash(piece0),
            embedding_model=LOCAL_EMBEDDING_MODEL,
            source_status="",
            source_locator_hash="",
        )
    )
    result = ingest_private_spool_session_from_couchdb(
        session_id_hash=sid, source_store=store, pg_store=pg
    )
    first, second = result.chunk_outcomes
    assert first.status == "ingested_oversized_split"
    assert second.status == "skipped_duplicate"
    assert second.existing_source_status == ""
    assert second.notes == (REASON_DUPLICATE_PROVENANCE_MISMATCH,)


def test_fallback_bounded_cap_allows_json_escaped_body_within_limit():
    sid = _sid("fallback-escaped-body")
    body = "user: q\n\nassistant: " + ('"' * 100_000)
    session_doc = _make_session_doc(sid)
    chunk_doc = _make_chunk_doc(sid, chunk_id="c_quote", body=body)
    docs = {session_doc["_id"]: session_doc, chunk_doc["_id"]: chunk_doc}

    class _EscapedFallbackStore:
        def get(self, doc_id):
            return docs.get(doc_id)

        def head_document_size(self, doc_id):
            return len(
                json.dumps(docs[doc_id], ensure_ascii=False).encode("utf-8")
            )

        def get_bounded(self, doc_id, *, max_response_bytes):
            doc = docs[doc_id]
            serialized = len(
                json.dumps(doc, ensure_ascii=False).encode("utf-8")
            )
            if serialized > max_response_bytes:
                raise SourceStoreResponseTooLarge("too large")
            return {k: doc[k] for k in CHUNK_QUERY_FIELDS if k in doc}

        def iter_by_session(self, *, session_id_hash, doc_type, fields, **kwargs):
            if doc_type == SourceDocType.TRANSCRIPT_SESSION:
                yield {k: session_doc[k] for k in fields if k in session_doc}
                return
            if fields and "body" in fields:
                raise SourceStoreResponseTooLarge("page too large")
            yield {k: chunk_doc[k] for k in CHUNK_META_FIELDS if k in chunk_doc}

    conn = _FakePgConnection()
    result = ingest_private_spool_session_from_couchdb(
        session_id_hash=sid,
        source_store=_EscapedFallbackStore(),
        pg_store=PgVectorStore(connection=conn),
        max_body_bytes=131072,
    )
    assert result.status == "ingested"
    assert result.mutation_performed is True
    assert len(conn.rows) == 1


def test_cli_rollback_failure_reconnects_pg_and_continues(monkeypatch, capsys):
    sid_bad = _sid("rollback-fail-bad")
    sid_good = _sid("rollback-fail-good")
    bad_body = "user: bad\n\nassistant: fails"
    store = InMemoryCouchDBSourceStore()
    store.put(_make_session_doc(sid_bad))
    store.put(_make_chunk_doc(sid_bad, chunk_id="c_bad", body=bad_body))
    store.put(_make_session_doc(sid_good))
    store.put(
        _make_chunk_doc(
            sid_good, chunk_id="c_good", body="user: good\n\nassistant: works"
        )
    )
    bad_id = derive_private_spool_pg_chunk_id(
        project="neurons",
        provider="hermes",
        session_id_hash=sid_bad,
        content_hash=sha256_hash(bad_body),
    )

    class _RollbackBoomConnection(_FakePgConnection):
        def rollback(self) -> None:
            raise RuntimeError("rollback boom")

    conn1 = _RollbackBoomConnection(fail_on_chunk_ids={bad_id})
    conn2 = _FakePgConnection()
    conns = [conn1, conn2]
    connect_calls: list[str] = []

    import psycopg

    def fake_connect(dsn, **kwargs):
        connect_calls.append(dsn)
        return conns[min(len(connect_calls) - 1, len(conns) - 1)]

    monkeypatch.setattr(psycopg, "connect", fake_connect)
    rc = main(
        [
            "--session-id-hash",
            sid_bad,
            "--session-id-hash",
            sid_good,
            "--pg-dsn",
            "postgresql://unit-test/db",
        ],
        source_store=store,
    )
    assert rc == 1
    assert len(connect_calls) == 2
    assert conn1.close_count >= 1
    assert len(conn2.rows) == 1
    report = json.loads(capsys.readouterr().out)
    assert report["session_status_counts"] == {"failed": 1, "ingested": 1}
