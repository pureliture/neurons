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
    build_conversation_chunk_document,
    build_transcript_session_document,
    conversation_chunk_doc_id,
    session_doc_id,
    sha256_hash,
)
from agent_knowledge.couchdb_source.source_store import InMemoryCouchDBSourceStore
from agent_knowledge.model_connectors import DEFAULT_EMBEDDING_MODEL, LOCAL_EMBEDDING_MODEL
from agent_knowledge.postgres_store.pgvector_store import PgVectorStore, SessionChunk
from agent_knowledge.rag_ingress.couchdb_index_adapter import CouchDBIndexAdapter
from agent_knowledge.rag_ingress.server_runtime import document_from_ingress_payload
from agent_knowledge.session_chunk_storage import DEFAULT_MAX_BYTES as STORAGE_MAX_BYTES
from agent_knowledge.session_memory.private_spool_couchdb_ingest import (
    CHUNK_QUERY_FIELDS,
    DEFAULT_MAX_BODY_BYTES,
    PRIVATE_SPOOL_SESSION_INDEX,
    PRIVATE_SPOOL_SOURCE_STATUS,
    REASON_BODY_OVERSIZED_EXCEEDS_LIMIT,
    REASON_CHUNK_VERIFIED_LOCATOR_PRESENT,
    REASON_CONTENT_HASH_MISMATCH,
    REASON_CONTENT_HASH_MISSING,
    REASON_DUPLICATE_CONTENT_HASH,
    REASON_INCONSISTENT_HERMES_PROJECT_SCOPE,
    REASON_INVALID_SESSION_ID_HASH,
    REASON_INVALID_TEXT_NUL,
    REASON_NO_CONVERSATION_CHUNKS,
    REASON_OVERSIZED_HANDLER_ROUTED,
    REASON_OVERSIZED_SPLIT_APPLIED,
    REASON_PG_CHUNK_IDENTITY_CONFLICT,
    REASON_REDACTION_LEAK_BLOCKED,
    REASON_ROLE_LINES_MISSING,
    REASON_ROLE_LINES_MISSING_INDEXED,
    REASON_SESSION_NOT_FOUND,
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
        if "INSERT INTO session_memory_chunks" in sql:
            chunk_id = params[0]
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
    def __init__(self) -> None:
        self.rows: dict[str, tuple] = {}
        self.insert_calls: list[str] = []
        self.local_outbox: list[tuple] = []
        self.default_outbox: list[tuple] = []

    def cursor(self) -> _FakePgCursor:
        return _FakePgCursor(self)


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
