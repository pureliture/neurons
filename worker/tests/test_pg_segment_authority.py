import json

from agent_knowledge.couchdb_source import document_model as dm
from agent_knowledge.couchdb_source.document_model import sha256_hash
from agent_knowledge.couchdb_source.session_memory_materializer import (
    materialize_session_memory,
)
from agent_knowledge.couchdb_source.source_store import InMemoryCouchDBSourceStore
from agent_knowledge.model_connectors import LOCAL_EMBEDDING_PROFILE_ID
from agent_knowledge.rag_ingress.pg_representation import (
    build_local_segment_receipt_v4,
)
from agent_knowledge.rag_ingress.couchdb_authority import (
    CouchDBProjectionStateAuthorityResolver,
)
from test_couchdb_build_cli import _build_synthetic_session


def test_segment_authority_allows_receipt_ids_and_rejects_out_of_set_ids():
    source = InMemoryCouchDBSourceStore()
    session_id_hash = _build_synthetic_session(
        source,
        provider="synthetic-provider",
        project="synthetic-project",
        raw_id="segment-authority",
    )
    materialized = materialize_session_memory(
        session_id_hash=session_id_hash,
        store=source,
    )
    segment_ids = ["seg_" + "a" * 60, "seg_" + "b" * 60]
    receipt = build_local_segment_receipt_v4(
        project=materialized.project,
        provider=materialized.provider,
        session_id_hash=materialized.session_id_hash,
        active_content_hash=materialized.content_hash,
        projected_source_hash=materialized.source_hash,
        representation_content_hash=materialized.content_hash,
        session_memory_knowledge_id=segment_ids[0],
        embedding_profile=LOCAL_EMBEDDING_PROFILE_ID,
        segment_ids=segment_ids,
        segment_content_hashes=[
            sha256_hash("synthetic segment body"),
            sha256_hash("synthetic segment body 2"),
        ],
        segment_set_digest=sha256_hash(
            json.dumps(segment_ids, ensure_ascii=False, separators=(",", ":"))
        ),
    )
    receipt.update(
        projection_status="projected",
        materialized_at="2026-01-01T00:00:00+00:00",
        failure_reason="",
    )
    state = dm.build_projection_state_document(
        session_id_hash=session_id_hash,
        provider=materialized.provider,
        project=materialized.project,
        projection_status=dm.ProjectionStatus.PROJECTED,
        session_memory_knowledge_id=segment_ids[0],
        active_content_hash=materialized.content_hash,
    )
    state["source_hash"] = materialized.source_hash
    state["projected_source_hash"] = materialized.source_hash
    state["backend_receipts"] = {
        "postgres_pgvector_local": {
            LOCAL_EMBEDDING_PROFILE_ID: receipt,
        }
    }
    source.put(state)
    authority = CouchDBProjectionStateAuthorityResolver(
        source,
        backend="postgres_pgvector_local",
        embedding_profile=LOCAL_EMBEDDING_PROFILE_ID,
    )

    allowed = authority.resolve(
        {
            "session_id_hash": session_id_hash,
            "memory_id": segment_ids[1],
            "content_hash": sha256_hash("synthetic segment body 2"),
            "provider": materialized.provider,
            "project": materialized.project,
        }
    )
    session_receipt = authority.resolve_session_segments(
        {
            "session_id_hash": session_id_hash,
            "provider": materialized.provider,
            "project": materialized.project,
        }
    )
    old_revision = authority.resolve(
        {
            "session_id_hash": session_id_hash,
            "memory_id": "seg_" + "c" * 60,
            "content_hash": sha256_hash("old revision"),
            "provider": materialized.provider,
            "project": materialized.project,
        }
    )
    mismatched_content = authority.resolve(
        {
            "session_id_hash": session_id_hash,
            "memory_id": segment_ids[1],
            "content_hash": sha256_hash("different segment body"),
            "provider": materialized.provider,
            "project": materialized.project,
        }
    )
    other_session = authority.resolve(
        {
            "session_id_hash": sha256_hash("other-session"),
            "memory_id": segment_ids[1],
            "content_hash": sha256_hash("other session"),
            "provider": materialized.provider,
            "project": materialized.project,
        }
    )

    assert allowed is not None
    assert allowed["representation"] == "segment_v1"
    assert allowed["segment_ids"] == segment_ids
    assert session_receipt is not None
    assert session_receipt["segment_ids"] == segment_ids
    assert session_receipt["segment_content_hashes"] == receipt["segment_content_hashes"]
    assert old_revision is None
    assert mismatched_content is None
    assert other_session is None


class _FakePgRow:
    def __init__(self, chunk_id, session_id_hash, project, provider, content):
        self.chunk_id = chunk_id
        self.session_id_hash = session_id_hash
        self.project = project
        self.provider = provider
        self.content_markdown = content
        self.content_hash = sha256_hash(content)


class _FakePgStore:
    def __init__(self, rows):
        self._rows = {row.chunk_id: row for row in rows}

    def get_chunk(self, chunk_id):
        return self._rows.get(chunk_id)


class _ReadyFakePgStore(_FakePgStore):
    def get_local_embedding_row(self, *, target_type, target_id, embedding_profile):
        from agent_knowledge.local_embedding.canonical import compute_input_hash

        row = self._rows.get(target_id)
        if row is None:
            return None
        return {
            "source_content_hash": row.content_hash,
            "input_hash": compute_input_hash(row.content_markdown),
            "state": "ready",
            "vector": [0.0] * 256,
        }


def _derived_hit_parent_setup():
    source = InMemoryCouchDBSourceStore()
    session_id_hash = _build_synthetic_session(
        source,
        provider="synthetic-provider",
        project="synthetic-project",
        raw_id="segment-authority-derived",
    )
    materialized = materialize_session_memory(
        session_id_hash=session_id_hash,
        store=source,
    )
    return source, session_id_hash, materialized


def test_segment_authority_allows_verified_derived_split_hit_and_rejects_tampered_family():
    from agent_knowledge.session_chunk_storage import derived_chunk_id

    source, session_id_hash, materialized = _derived_hit_parent_setup()
    parent_id = "seg_" + "a" * 60
    second_id = "seg_" + "b" * 60
    parent_body = "derived parent body part one; part two"
    pieces = ["derived parent body part one; ", "part two"]
    assert "".join(pieces) == parent_body
    second_body = "synthetic segment body 2"
    rows = [
        _FakePgRow(parent_id, session_id_hash, materialized.project, materialized.provider, parent_body),
        _FakePgRow(second_id, session_id_hash, materialized.project, materialized.provider, second_body),
    ]
    for index, piece in enumerate(pieces):
        rows.append(
            _FakePgRow(
                derived_chunk_id(parent_id, index),
                session_id_hash,
                materialized.project,
                materialized.provider,
                piece,
            )
        )
    receipt = build_local_segment_receipt_v4(
        project=materialized.project,
        provider=materialized.provider,
        session_id_hash=materialized.session_id_hash,
        active_content_hash=materialized.content_hash,
        projected_source_hash=materialized.source_hash,
        representation_content_hash=materialized.content_hash,
        session_memory_knowledge_id=parent_id,
        embedding_profile=LOCAL_EMBEDDING_PROFILE_ID,
        segment_ids=[parent_id, second_id],
        segment_content_hashes=[sha256_hash(parent_body), sha256_hash(second_body)],
        segment_set_digest=sha256_hash(
            json.dumps([parent_id, second_id], ensure_ascii=False, separators=(",", ":"))
        ),
    )
    receipt.update(
        projection_status="projected",
        materialized_at="2026-01-01T00:00:00+00:00",
        failure_reason="",
    )
    state = dm.build_projection_state_document(
        session_id_hash=session_id_hash,
        provider=materialized.provider,
        project=materialized.project,
        projection_status=dm.ProjectionStatus.PROJECTED,
        session_memory_knowledge_id=parent_id,
        active_content_hash=materialized.content_hash,
    )
    state["source_hash"] = materialized.source_hash
    state["projected_source_hash"] = materialized.source_hash
    state["backend_receipts"] = {
        "postgres_pgvector_local": {LOCAL_EMBEDDING_PROFILE_ID: receipt}
    }
    source.put(state)
    authority = CouchDBProjectionStateAuthorityResolver(
        source,
        backend="postgres_pgvector_local",
        embedding_profile=LOCAL_EMBEDDING_PROFILE_ID,
        pg_store=_ReadyFakePgStore(rows),
    )

    derived_hit = {
        "session_id_hash": session_id_hash,
        "memory_id": derived_chunk_id(parent_id, 1),
        "content_hash": sha256_hash(pieces[1]),
        "provider": materialized.provider,
        "project": materialized.project,
    }
    allowed = authority.resolve(derived_hit)
    assert allowed is not None
    assert allowed["representation"] == "segment_v1"

    wrong_piece = dict(derived_hit, content_hash=sha256_hash("not the piece"))
    assert authority.resolve(wrong_piece) is None

    tampered_rows = [
        _FakePgRow(parent_id, session_id_hash, materialized.project, materialized.provider, parent_body),
        _FakePgRow(second_id, session_id_hash, materialized.project, materialized.provider, second_body),
        _FakePgRow(derived_chunk_id(parent_id, 0), session_id_hash, materialized.project, materialized.provider, "tampered zero "),
        _FakePgRow(derived_chunk_id(parent_id, 1), session_id_hash, materialized.project, materialized.provider, pieces[1]),
    ]
    tampered_authority = CouchDBProjectionStateAuthorityResolver(
        source,
        backend="postgres_pgvector_local",
        embedding_profile=LOCAL_EMBEDDING_PROFILE_ID,
        pg_store=_ReadyFakePgStore(tampered_rows),
    )
    assert tampered_authority.resolve(derived_hit) is None


def test_local_v3_authority_allows_verified_derived_split_hit():
    from agent_knowledge.local_embedding.canonical import (
        canonical_input_hash_v1,
        canonical_session_input_v1,
    )
    from agent_knowledge.rag_ingress.pg_representation import (
        build_local_representation_receipt_v3,
    )
    from agent_knowledge.session_chunk_storage import derived_chunk_id

    source, session_id_hash, materialized = _derived_hit_parent_setup()
    parent_id = "origchunk1"
    body = materialized.body
    cut = len(body) // 2
    pieces = [body[:cut], body[cut:]]
    assert "".join(pieces) == body and all(pieces)
    input_hash = canonical_input_hash_v1(canonical_session_input_v1(body))
    receipt = build_local_representation_receipt_v3(
        project=materialized.project,
        provider=materialized.provider,
        session_id_hash=materialized.session_id_hash,
        active_content_hash=materialized.content_hash,
        projected_source_hash=materialized.source_hash,
        representation_content_hash=materialized.content_hash,
        session_memory_knowledge_id=parent_id,
        identity_scheme="legacy_reuse",
        input_hash=input_hash,
    )
    receipt.update(
        projection_status="projected",
        materialized_at="2026-01-01T00:00:00+00:00",
        failure_reason="",
    )
    state = dm.build_projection_state_document(
        session_id_hash=session_id_hash,
        provider=materialized.provider,
        project=materialized.project,
        projection_status=dm.ProjectionStatus.PROJECTED,
        session_memory_knowledge_id=parent_id,
        active_content_hash=materialized.content_hash,
    )
    state["source_hash"] = materialized.source_hash
    state["projected_source_hash"] = materialized.source_hash
    state["backend_receipts"] = {
        "postgres_pgvector_local": {LOCAL_EMBEDDING_PROFILE_ID: receipt}
    }
    source.put(state)
    rows = [
        _FakePgRow(parent_id, session_id_hash, materialized.project, materialized.provider, body),
    ]
    for index, piece in enumerate(pieces):
        rows.append(
            _FakePgRow(
                derived_chunk_id(parent_id, index),
                session_id_hash,
                materialized.project,
                materialized.provider,
                piece,
            )
        )
    authority = CouchDBProjectionStateAuthorityResolver(
        source,
        backend="postgres_pgvector_local",
        embedding_profile=LOCAL_EMBEDDING_PROFILE_ID,
        pg_store=_FakePgStore(rows),
    )

    allowed = authority.resolve(
        {
            "session_id_hash": session_id_hash,
            "memory_id": derived_chunk_id(parent_id, 0),
            "content_hash": sha256_hash(pieces[0]),
            "provider": materialized.provider,
            "project": materialized.project,
        }
    )
    assert allowed is not None
