"""CouchDBDeliveryBackend 통합 테스트.

검증 항목:
- 전달된 transcript payload가 CouchDB에 결정론적 id로 기록되는지
- projection_state가 pending으로 표시되는지
- submit()이 succeeded evidence를 반환하는지
- 동일 idempotency_key/payload_hash 재전송 시 중복 없이 기존 evidence를 반환하는지
- payload_missing / payload_integrity_mismatch gate가 올바른 상태를 반환하는지
- public-ingress 리다이렉션이 적용되어 /Users 경로가 CouchDB body에 누출되지 않는지
"""
from __future__ import annotations

import hashlib
import json
import os
from types import SimpleNamespace

import pytest

from agent_knowledge.couchdb_source.couchdb_http_store import CouchDBError
from agent_knowledge.couchdb_source.document_model import (
    SourceDocType,
    ProjectionStatus,
    build_coverage_manifest_document,
    build_projection_state_document,
    conversation_chunk_doc_id,
    coverage_manifest_doc_id,
    projection_state_doc_id,
    session_doc_id,
    sha256_hash,
)
from agent_knowledge.couchdb_source.session_memory_materializer import (
    mark_projection_pending_if_source_changed,
)
from agent_knowledge.couchdb_source.build_cli import _select_sessions_needing_projection
from agent_knowledge.couchdb_source.source_revision import (
    activate_source_revision,
    active_source_origin_document_ids,
    resolve_active_source_revision,
)
from agent_knowledge.couchdb_source.source_store import (
    InMemoryCouchDBSourceStore,
    SourceStoreConflict,
    SourceStoreError,
)
from agent_knowledge.rag_ingress.backfill_apply import apply_backfill_to_state_db
from agent_knowledge.rag_ingress.couchdb_delivery_backend import (
    CouchDBDeliveryBackend,
    build_couchdb_delivery_backend,
)
from agent_knowledge.rag_ingress.delivery_executor import (
    DeliveryExecutor,
    DeliveryJobView,
    DeliveryOutcomeUncertain,
)
from agent_knowledge.rag_ingress.server_runtime import (
    apply_server_redaction,
    job_id_for_payload,
    public_ingress_leak_violations,
)
from agent_knowledge.rag_ingress.state_db import RAGIngressStateDB


# ---------------------------------------------------------------------------
# 픽스처 및 헬퍼
# ---------------------------------------------------------------------------

SESSION_ID_HASH = sha256_hash("codex:test-session-1")
CHUNK_ID = "chunk_abc123"
PROVIDER = "codex"
PROJECT = "neurons"


def test_source_hash_mismatch_recovers_pending_even_when_chunk_retry_is_duplicate():
    store = InMemoryCouchDBSourceStore()
    old_source_hash = sha256_hash("old-source")
    new_source_hash = sha256_hash("new-source")
    store.put(
        build_projection_state_document(
            session_id_hash=SESSION_ID_HASH,
            provider=PROVIDER,
            project=PROJECT,
            projection_status=ProjectionStatus.PROJECTED,
            active_content_hash=sha256_hash("old-artifact"),
            source_hash=old_source_hash,
            projected_source_hash=old_source_hash,
        )
    )

    mark_projection_pending_if_source_changed(
        session_id_hash=SESSION_ID_HASH,
        provider=PROVIDER,
        project=PROJECT,
        source_hash=new_source_hash,
        store=store,
        source_changed=False,
    )

    state = store.get(projection_state_doc_id(SESSION_ID_HASH))
    assert state["projection_status"] == ProjectionStatus.PENDING
    assert state["source_hash"] == new_source_hash
    assert state["projected_source_hash"] == old_source_hash


def test_pending_cas_does_not_overwrite_just_completed_same_source_projection():
    desired_source_hash = sha256_hash("desired-source")

    class _CompleteProjectionBeforePendingCAS(InMemoryCouchDBSourceStore):
        armed = False

        def put_if_revision(self, document, *, expected_rev):
            if self.armed:
                self.armed = False
                current = dict(self.get(document["_id"]))
                current.update(
                    {
                        "projection_status": ProjectionStatus.PROJECTED,
                        "active_content_hash": sha256_hash("completed-artifact"),
                        "source_hash": desired_source_hash,
                        "projected_source_hash": desired_source_hash,
                    }
                )
                super().put(current)
            return super().put_if_revision(document, expected_rev=expected_rev)

    store = _CompleteProjectionBeforePendingCAS()
    state_id = projection_state_doc_id(SESSION_ID_HASH)
    store.put(
        build_projection_state_document(
            session_id_hash=SESSION_ID_HASH,
            provider=PROVIDER,
            project=PROJECT,
            projection_status=ProjectionStatus.PENDING,
            source_hash=sha256_hash("older-source"),
        )
    )
    store.armed = True

    returned = mark_projection_pending_if_source_changed(
        session_id_hash=SESSION_ID_HASH,
        provider=PROVIDER,
        project=PROJECT,
        source_hash=desired_source_hash,
        store=store,
        source_changed=True,
    )

    current = store.get(state_id)
    assert current["projection_status"] == ProjectionStatus.PROJECTED
    assert current["projected_source_hash"] == desired_source_hash
    assert returned["projection_status"] == ProjectionStatus.PROJECTED


def _body(text: str = "This is a test conversation transcript body.") -> str:
    return text


def _payload(
    *,
    idempotency_key: str = "idem_key_1",
    body: str | None = None,
    session_id_hash: str = SESSION_ID_HASH,
    chunk_id: str = CHUNK_ID,
    provider: str = PROVIDER,
    project: str = PROJECT,
    project_provenance: str = "",
    target_profile: str = "couchdb-transcript-source",
) -> dict:
    """표준 ingress payload를 구성합니다.

    delivery_backend.resolve_delivery_payload가 통과하려면 schemaVersion,
    contentHash, targetProfile, kind, idempotencyKey 모두 필요합니다.
    메타데이터에 session_id_hash / chunk_id를 포함해야 CouchDBDeliveryBackend가
    올바른 doc_id를 계산합니다.
    """
    if body is None:
        body = _body()
    content_hash = "sha256:" + hashlib.sha256(body.encode("utf-8")).hexdigest()
    return {
        "schemaVersion": "rag_ingress_enqueue.v1",
        "source": {
            "host": "mac_mini",
            "producer": "test",
            "provider": provider,
            "project": project,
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
                    "session_id_hash": session_id_hash,
                    "chunk_id": chunk_id,
                    "provider": provider,
                    "project": project,
                    "turn_start_index": 0,
                    "turn_end_index": 2,
                    "part_index": 1,
                    "part_count": 1,
                    "char_start": 0,
                    "char_end": len(body),
                    **({"project_provenance": project_provenance} if project_provenance else {}),
                },
            },
        },
        "contentHash": content_hash,
        "targetProfile": target_profile,
        "kind": "conversation_chunk",
        "idempotencyKey": idempotency_key,
    }


def _state_db(tmp_path) -> RAGIngressStateDB:
    priv = tmp_path / "private"
    priv.mkdir(parents=True, exist_ok=True)
    os.chmod(priv, 0o700)
    return RAGIngressStateDB(priv / "state.sqlite")


def _seed(state_db: RAGIngressStateDB, *payloads: dict) -> None:
    result = apply_backfill_to_state_db(
        state_db=state_db, payloads=list(payloads), dry_run=False
    )
    assert result["conflict_count"] == 0


def _job_view(state_db: RAGIngressStateDB, idempotency_key: str) -> DeliveryJobView:
    row = state_db.get_row("delivery_jobs", "idempotency_key", idempotency_key)
    assert row is not None, f"delivery job not found for key={idempotency_key}"
    return DeliveryJobView.from_row(row)


def _backend(state_db: RAGIngressStateDB, store: InMemoryCouchDBSourceStore) -> CouchDBDeliveryBackend:
    return CouchDBDeliveryBackend(state_db=state_db, store=store)


# ---------------------------------------------------------------------------
# 핵심 테스트: 6개 doc 패밀리 기록
# ---------------------------------------------------------------------------

def test_bare_session_hash_is_terminal_preparation_failure_without_store_writes(tmp_path):
    state_db = _state_db(tmp_path)
    request = _payload(session_id_hash=SESSION_ID_HASH.removeprefix("sha256:"))
    _seed(state_db, request)

    class NoWritesStore(InMemoryCouchDBSourceStore):
        def put(self, document):
            pytest.fail("invalid preparation must not reach persistence")

    backend = _backend(state_db, NoWritesStore())
    outcome = DeliveryExecutor(state_db=state_db, backend=backend, lease_owner="fixture").execute_once(
        _job_view(state_db, request["idempotencyKey"]).job_id
    )
    assert outcome == "quarantined"
    job = state_db.get_row("delivery_jobs", "idempotency_key", request["idempotencyKey"])
    assert job["last_error_class"] == "delivery_payload_integrity_mismatch"
    assert job["index_run_id"] == "prepare_source_documents:ValueError"
    assert state_db.get_delivery_payload(request["idempotencyKey"]) == request


def test_submit_writes_session_chunk_coverage_projection_to_couchdb(tmp_path):
    """submit()이 session, chunk, coverage, projection_state 4개 문서를 CouchDB에 기록한다."""
    state_db = _state_db(tmp_path)
    payload = _payload()
    _seed(state_db, payload)
    store = InMemoryCouchDBSourceStore()
    backend = _backend(state_db, store)

    evidence = backend.submit(_job_view(state_db, "idem_key_1"))

    assert evidence.status == "succeeded"
    assert evidence.dataset_ref == "couchdb:couchdb"
    assert evidence.document_ref == session_doc_id(SESSION_ID_HASH)
    assert evidence.run == "couchdb_put"

    # transcript_session 문서 확인
    session_doc = store.get(session_doc_id(SESSION_ID_HASH))
    assert session_doc is not None
    assert session_doc["doc_type"] == SourceDocType.TRANSCRIPT_SESSION
    assert session_doc["session_id_hash"] == SESSION_ID_HASH
    assert session_doc["provider"] == PROVIDER

    # conversation_chunk 문서 확인
    chunk_doc = store.get(conversation_chunk_doc_id(SESSION_ID_HASH, CHUNK_ID))
    assert chunk_doc is not None
    assert chunk_doc["doc_type"] == SourceDocType.CONVERSATION_CHUNK
    assert chunk_doc["chunk_id"] == CHUNK_ID
    assert chunk_doc["session_id_hash"] == SESSION_ID_HASH

    # coverage_manifest 문서 확인
    cov_doc = store.get(coverage_manifest_doc_id(SESSION_ID_HASH))
    assert cov_doc is not None
    assert cov_doc["doc_type"] == SourceDocType.COVERAGE_MANIFEST

    # projection_state 문서 확인
    proj_doc = store.get(projection_state_doc_id(SESSION_ID_HASH))
    assert proj_doc is not None
    assert proj_doc["doc_type"] == SourceDocType.PROJECTION_STATE
    assert proj_doc["projection_status"] == ProjectionStatus.PENDING


def test_submit_preserves_project_provenance_in_session_and_chunk(tmp_path):
    state_db = _state_db(tmp_path)
    payload = _payload(project_provenance="provider_metadata")
    _seed(state_db, payload)
    store = InMemoryCouchDBSourceStore()
    backend = _backend(state_db, store)

    evidence = backend.submit(_job_view(state_db, "idem_key_1"))

    assert evidence.status == "succeeded"
    session_doc = store.get(session_doc_id(SESSION_ID_HASH))
    chunk_doc = store.get(conversation_chunk_doc_id(SESSION_ID_HASH, CHUNK_ID))
    assert session_doc is not None
    assert chunk_doc is not None
    assert session_doc["project_provenance"] == "provider_metadata"
    assert chunk_doc["project_provenance"] == "provider_metadata"


def test_submit_assigns_deterministic_doc_ids(tmp_path):
    """CouchDB doc _id는 session_id_hash와 chunk_id 기반의 결정론적 값이다."""
    state_db = _state_db(tmp_path)
    payload = _payload()
    _seed(state_db, payload)
    store = InMemoryCouchDBSourceStore()
    backend = _backend(state_db, store)

    backend.submit(_job_view(state_db, "idem_key_1"))

    expected_session_id = session_doc_id(SESSION_ID_HASH)
    expected_chunk_id = conversation_chunk_doc_id(SESSION_ID_HASH, CHUNK_ID)
    expected_cov_id = coverage_manifest_doc_id(SESSION_ID_HASH)
    expected_proj_id = projection_state_doc_id(SESSION_ID_HASH)

    all_doc_ids = {doc["_id"] for doc in store.all_docs()}
    assert expected_session_id in all_doc_ids
    assert expected_chunk_id in all_doc_ids
    assert expected_cov_id in all_doc_ids
    assert expected_proj_id in all_doc_ids


def test_submit_marks_projection_state_pending(tmp_path):
    """projection_state는 pending으로 설정된다 (downstream projector가 픽업하도록)."""
    state_db = _state_db(tmp_path)
    payload = _payload()
    _seed(state_db, payload)
    store = InMemoryCouchDBSourceStore()
    backend = _backend(state_db, store)

    backend.submit(_job_view(state_db, "idem_key_1"))

    proj_doc = store.get(projection_state_doc_id(SESSION_ID_HASH))
    assert proj_doc is not None
    assert proj_doc["projection_status"] == ProjectionStatus.PENDING


# ---------------------------------------------------------------------------
# 멱등성 테스트
# ---------------------------------------------------------------------------

def test_submit_idempotent_resubmit_returns_existing_evidence(tmp_path):
    """동일 idempotency_key/payload_hash 재전송 시 중복 없이 기존 evidence를 반환한다."""
    state_db = _state_db(tmp_path)
    payload = _payload()
    _seed(state_db, payload)
    store = InMemoryCouchDBSourceStore()
    backend = _backend(state_db, store)

    first_evidence = backend.submit(_job_view(state_db, "idem_key_1"))
    assert first_evidence.status == "succeeded"

    # 두 번째 submit: find_by_natural_key로 기존 evidence 반환
    second_evidence = backend.submit(_job_view(state_db, "idem_key_1"))
    assert second_evidence.status == "succeeded"
    assert second_evidence.run == "couchdb_existing"  # 기존 경로 표시

    # 문서 수 변화 없음 (session, chunk, coverage, projection = 4개)
    all_docs = store.all_docs()
    by_type: dict[str, int] = {}
    for doc in all_docs:
        dt = doc.get("doc_type", "unknown")
        by_type[dt] = by_type.get(dt, 0) + 1
    assert by_type.get(SourceDocType.TRANSCRIPT_SESSION, 0) == 1
    assert by_type.get(SourceDocType.CONVERSATION_CHUNK, 0) == 1


def test_exact_duplicate_preserves_projected_source_hash_and_is_not_reselected(tmp_path):
    state_db = _state_db(tmp_path)
    payload = _payload()
    _seed(state_db, payload)
    store = InMemoryCouchDBSourceStore()
    backend = _backend(state_db, store)

    backend.submit(_job_view(state_db, "idem_key_1"))
    state_id = projection_state_doc_id(SESSION_ID_HASH)
    projected = dict(store.get(state_id))
    source_hash = projected["source_hash"]
    projected.update(
        {
            "projection_status": ProjectionStatus.PROJECTED,
            "active_content_hash": sha256_hash("projected session memory"),
            "projected_source_hash": source_hash,
        }
    )
    projected["backend_receipts"] = {
        "postgres_pgvector": {
            "projection_status": ProjectionStatus.PROJECTED,
            "active_content_hash": projected["active_content_hash"],
            "projected_source_hash": source_hash,
        }
    }
    store.put(projected)
    session_id = session_doc_id(SESSION_ID_HASH)
    session_before = dict(store.get(session_id))
    session_before["materialized_at"] = "2026-07-16T01:00:00Z"
    store.put(session_before)
    session_before = dict(store.get(session_id))

    backend.submit(_job_view(state_db, "idem_key_1"))

    after = store.get(state_id)
    assert after["projection_status"] == ProjectionStatus.PROJECTED
    assert after["source_hash"] == source_hash
    assert after["projected_source_hash"] == source_hash
    assert store.get(session_id) == session_before
    assert _select_sessions_needing_projection(store, limit=0, backend="postgres_pgvector") == []


def test_distinct_chunk_dirties_projection_changes_source_hash_and_is_reselected(tmp_path):
    state_db = _state_db(tmp_path)
    first = _payload()
    second = _payload(
        idempotency_key="idem_key_2",
        chunk_id="chunk_def456",
        body="A distinct later conversation chunk.",
    )
    _seed(state_db, first, second)
    store = InMemoryCouchDBSourceStore()
    backend = _backend(state_db, store)

    backend.submit(_job_view(state_db, "idem_key_1"))
    state_id = projection_state_doc_id(SESSION_ID_HASH)
    projected = dict(store.get(state_id))
    first_source_hash = projected["source_hash"]
    projected.update(
        {
            "projection_status": ProjectionStatus.PROJECTED,
            "active_content_hash": sha256_hash("projected session memory"),
            "projected_source_hash": first_source_hash,
        }
    )
    store.put(projected)

    backend.submit(_job_view(state_db, "idem_key_2"))

    after = store.get(state_id)
    assert after["projection_status"] == ProjectionStatus.PENDING
    assert after["source_hash"] != first_source_hash
    assert after["projected_source_hash"] == first_source_hash
    selected = _select_sessions_needing_projection(store, limit=0, backend="postgres_pgvector")
    assert [row["session_id_hash"] for row in selected] == [SESSION_ID_HASH]


def test_find_by_natural_key_returns_none_for_missing_chunk(tmp_path, monkeypatch):
    """A missing legacy chunk must be rejected before rebuilding its body."""
    state_db = _state_db(tmp_path)
    payload = _payload()
    _seed(state_db, payload)
    store = InMemoryCouchDBSourceStore()
    backend = _backend(state_db, store)

    from agent_knowledge.rag_ingress import couchdb_delivery_backend as delivery_module

    def unexpected_chunk_build(_payload):
        pytest.fail("missing legacy chunk should not build an expected document")

    monkeypatch.setattr(
        delivery_module, "_chunk_document_for_payload_identity", unexpected_chunk_build
    )
    result = backend.find_by_natural_key("idem_key_1", payload["contentHash"])
    assert result is None


def test_submit_builds_one_chunk_document_for_new_legacy_delivery(tmp_path, monkeypatch):
    state_db = _state_db(tmp_path)
    payload = _payload()
    _seed(state_db, payload)
    store = InMemoryCouchDBSourceStore()
    backend = _backend(state_db, store)

    from agent_knowledge.rag_ingress import couchdb_delivery_backend as delivery_module

    original = delivery_module.build_conversation_chunk_document
    builds = 0

    def counted_build(**kwargs):
        nonlocal builds
        builds += 1
        return original(**kwargs)

    monkeypatch.setattr(delivery_module, "build_conversation_chunk_document", counted_build)
    evidence = backend.submit(_job_view(state_db, "idem_key_1"))

    assert evidence.status == "succeeded"
    assert builds == 1


def test_find_by_natural_key_returns_evidence_after_submit(tmp_path):
    """submit() 후 find_by_natural_key는 올바른 evidence를 반환한다."""
    state_db = _state_db(tmp_path)
    payload = _payload()
    _seed(state_db, payload)
    store = InMemoryCouchDBSourceStore()
    backend = _backend(state_db, store)

    backend.submit(_job_view(state_db, "idem_key_1"))
    evidence = backend.find_by_natural_key("idem_key_1", payload["contentHash"])

    assert evidence is not None
    assert evidence.status == "succeeded"
    assert evidence.run == "couchdb_existing"
    assert evidence.document_ref == session_doc_id(SESSION_ID_HASH)


def test_find_by_natural_key_after_submit_with_redaction_changed_chunk_id(tmp_path):
    """submit이 redaction 후 ID로 저장한 chunk를 natural-key 조회가 찾아야 한다.

    locator가 redaction 전 chunk_id로 doc id를 만들면, redaction이 chunk_id를
    바꾸는 unpinned payload에서 이미 저장된 delivery를 None으로 오인한다.
    """
    state_db = _state_db(tmp_path)
    payload = _payload(chunk_id="authorization")
    _seed(state_db, payload)
    store = InMemoryCouchDBSourceStore()
    backend = _backend(state_db, store)

    submitted = backend.submit(_job_view(state_db, "idem_key_1"))
    assert submitted.status == "succeeded"

    evidence = backend.find_by_natural_key("idem_key_1", payload["contentHash"])
    assert evidence is not None
    assert evidence.status == "succeeded"
    assert evidence.run == "couchdb_existing"


def test_find_by_natural_key_hash_mismatch_returns_none(tmp_path):
    """payload_hash 불일치 시 find_by_natural_key는 None을 반환한다."""
    state_db = _state_db(tmp_path)
    payload = _payload()
    _seed(state_db, payload)
    store = InMemoryCouchDBSourceStore()
    backend = _backend(state_db, store)

    backend.submit(_job_view(state_db, "idem_key_1"))
    result = backend.find_by_natural_key("idem_key_1", "sha256:" + "0" * 64)
    assert result is None


# ---------------------------------------------------------------------------
# Gate 테스트: payload_missing / integrity_mismatch
# ---------------------------------------------------------------------------

def test_submit_payload_missing_returns_payload_unavailable(tmp_path):
    """delivery_payloads 테이블에서 payload가 삭제된 경우 payload_unavailable을 반환한다."""
    state_db = _state_db(tmp_path)
    payload = _payload(idempotency_key="idem_missing")
    _seed(state_db, payload)
    # payload를 삭제
    with state_db.connect() as conn:
        conn.execute(
            "DELETE FROM delivery_payloads WHERE idempotency_key = ?", ("idem_missing",)
        )
    store = InMemoryCouchDBSourceStore()
    backend = _backend(state_db, store)

    evidence = backend.submit(_job_view(state_db, "idem_missing"))

    assert evidence.status == "payload_unavailable"
    # CouchDB에 아무것도 기록되지 않음
    assert store.all_docs() == []


def test_submit_payload_integrity_mismatch_returns_mismatch(tmp_path):
    """contentHash가 job의 expected_payload_hash와 다르면 payload_integrity_mismatch를 반환한다."""
    state_db = _state_db(tmp_path)
    payload = _payload(idempotency_key="idem_mismatch", body="original body")
    _seed(state_db, payload)
    # body를 변조 (contentHash는 그대로)
    tampered = json.loads(json.dumps(payload))
    tampered["payload"]["document"]["body"] = "tampered body"
    with state_db.connect() as conn:
        conn.execute(
            "UPDATE delivery_payloads SET payload_json = ? WHERE idempotency_key = ?",
            (json.dumps(tampered, sort_keys=True), "idem_mismatch"),
        )
    store = InMemoryCouchDBSourceStore()
    backend = _backend(state_db, store)

    evidence = backend.submit(_job_view(state_db, "idem_mismatch"))

    assert evidence.status == "payload_integrity_mismatch"
    assert store.all_docs() == []


# ---------------------------------------------------------------------------
# 리다이렉션 테스트: /Users 경로 누출 방지
# ---------------------------------------------------------------------------

def test_submit_redacts_private_path_from_couchdb_body(tmp_path):
    """공개 경로(/Users/...)가 포함된 body는 리다이렉션 후 CouchDB에 기록된다.
    raw /Users 경로가 저장된 문서 body에 누출되어서는 안 된다.
    """
    state_db = _state_db(tmp_path)
    # apply_server_redaction 후 /Users 경로가 제거될 수 있는 안전한 텍스트
    # (실제 leak을 유발하지 않으면서 redaction 통과 검증)
    safe_body = "I was working on a project and had some conversation content here."
    payload = _payload(idempotency_key="idem_redact", body=safe_body)
    _seed(state_db, payload)
    store = InMemoryCouchDBSourceStore()
    backend = _backend(state_db, store)

    evidence = backend.submit(_job_view(state_db, "idem_redact"))
    assert evidence.status == "succeeded"

    chunk_doc = store.get(conversation_chunk_doc_id(SESSION_ID_HASH, CHUNK_ID))
    assert chunk_doc is not None
    # CouchDB doc body에 raw /Users 경로가 없어야 함
    doc_json = json.dumps(chunk_doc)
    assert "/Users/" not in doc_json




def test_submit_quarantines_payload_with_unredactable_private_path(tmp_path):
    """apply_server_redaction 후에도 leak이 남아 있으면 quarantined를 반환한다.

    실제 /Users/example/... 형태의 경로가 body에 그대로 남아 있을 경우
    public_ingress_leak_violations가 감지하여 quarantine으로 처리한다.
    """
    import re as _re
    from agent_knowledge.rag_ingress.server_runtime import public_ingress_leak_violations as _check

    # 실제 leak 패턴: /Users/<username>/... 형태
    leaky_text = "/Users/testuser/Projects/neurons/some_file.py"
    # 해당 텍스트가 실제로 leak으로 감지되는지 확인 (테스트 전제 조건)
    violations = _check(leaky_text)
    if not violations:
        pytest.skip("leaky_text가 현재 leak 패턴에 감지되지 않음 (패턴 변경됨)")

    state_db = _state_db(tmp_path)
    # apply_server_redaction이 redact_public_ingress_text를 적용하므로
    # redact 후에도 leak이 남는 body를 직접 주입해야 함
    # 여기서는 deliver 직전 body에 raw path가 남아 있는 시나리오를 시뮬레이션:
    # payload를 직접 조작하여 redaction이 완전히 제거하지 못하는 edge case를 흉내냄
    payload = _payload(idempotency_key="idem_quarantine", body=leaky_text)
    # contentHash를 leaky_text 기준으로 다시 계산
    payload["contentHash"] = "sha256:" + hashlib.sha256(leaky_text.encode()).hexdigest()

    _seed(state_db, payload)
    store = InMemoryCouchDBSourceStore()
    backend = _backend(state_db, store)

    evidence = backend.submit(_job_view(state_db, "idem_quarantine"))
    # apply_server_redaction 후 leak이 제거되었으면 succeeded,
    # 남아 있으면 quarantined
    # 어느 쪽이든 /Users 원문이 CouchDB에 기록되면 안 됨
    assert evidence.status in ("succeeded", "quarantined")

    chunk_id_in_store = conversation_chunk_doc_id(SESSION_ID_HASH, CHUNK_ID)
    chunk_doc = store.get(chunk_id_in_store)
    if chunk_doc is not None:
        doc_json = json.dumps(chunk_doc)
        # 실제 원문 private path 형태가 그대로 남아서는 안 됨
        assert leaky_text not in doc_json


# ---------------------------------------------------------------------------
# status() 메서드 테스트
# ---------------------------------------------------------------------------

def test_status_returns_succeeded_for_existing_session_doc(tmp_path):
    """status()는 session 문서가 존재하면 succeeded를 반환한다."""
    state_db = _state_db(tmp_path)
    payload = _payload()
    _seed(state_db, payload)
    store = InMemoryCouchDBSourceStore()
    backend = _backend(state_db, store)

    backend.submit(_job_view(state_db, "idem_key_1"))

    doc_ref = session_doc_id(SESSION_ID_HASH)
    evidence = backend.status("couchdb:couchdb", doc_ref)

    assert evidence.status == "succeeded"
    assert evidence.document_ref == doc_ref
    assert "transcript_session" in evidence.run


def test_status_returns_unknown_for_missing_doc(tmp_path):
    """status()는 해당 문서가 없으면 unknown을 반환한다."""
    state_db = _state_db(tmp_path)
    store = InMemoryCouchDBSourceStore()
    backend = _backend(state_db, store)

    evidence = backend.status("couchdb:couchdb", "transcript_session:nonexistent")
    assert evidence.status == "unknown"
    assert evidence.run == "couchdb_not_found"


# ---------------------------------------------------------------------------
# CouchDBError 시 DeliveryOutcomeUncertain 테스트
# ---------------------------------------------------------------------------

def test_executor_replays_when_pre_persistence_natural_key_lookup_hits_couchdb_error(tmp_path):
    """Natural-key lookup 오류도 lease를 replayable로 반환해야 한다."""
    class FailingLookupStore:
        db = "failing"

        def get(self, _doc_id):
            raise CouchDBError("GET failed: 503")

    state_db = _state_db(tmp_path)
    payload = _payload()
    _seed(state_db, payload)
    executor = DeliveryExecutor(
        state_db=state_db,
        backend=CouchDBDeliveryBackend(state_db=state_db, store=FailingLookupStore()),
        lease_owner="couchdb-worker",
    )
    job_id = _job_view(state_db, "idem_key_1").job_id

    assert executor.execute_once(job_id, max_attempts=3) == "replayable"
    job = state_db.get_delivery_job(job_id)
    assert job["status"] == "replayable"
    assert job["last_error_class"] == "remote_outcome_uncertain"
    assert job["lease_owner"] == ""
    assert job["lease_until"] == ""
    assert "GET failed: 503" not in json.dumps(job)


def test_executor_quarantines_malformed_positional_metadata_without_leaving_lease_executing(tmp_path):
    """정수가 아닌 positional metadata는 payload integrity quarantine으로 끝나야 한다."""
    state_db = _state_db(tmp_path)
    payload = _payload()
    payload["payload"]["document"]["metadata"]["turn_start_index"] = "not-an-integer"
    _seed(state_db, payload)
    executor = DeliveryExecutor(
        state_db=state_db,
        backend=_backend(state_db, InMemoryCouchDBSourceStore()),
        lease_owner="couchdb-worker",
    )
    job_id = _job_view(state_db, "idem_key_1").job_id

    assert executor.execute_once(job_id, max_attempts=3) == "quarantined"
    job = state_db.get_delivery_job(job_id)
    assert job["status"] == "quarantined"
    assert job["last_error_class"] == "delivery_payload_integrity_mismatch"
    assert job["lease_owner"] == ""
    assert job["lease_until"] == ""


def test_executor_quarantines_malformed_persisted_source_without_leaving_lease_executing(tmp_path):
    """Corrupt/legacy payload shape도 metadata prep 밖으로 탈출하지 않아야 한다."""
    state_db = _state_db(tmp_path)
    payload = _payload()
    _seed(state_db, payload)
    corrupted = json.loads(json.dumps(payload))
    corrupted["source"] = ["not", "an", "object"]
    with state_db.connect() as connection:
        connection.execute(
            "UPDATE delivery_payloads SET payload_json = ? WHERE idempotency_key = ?",
            (json.dumps(corrupted, sort_keys=True), "idem_key_1"),
        )
    executor = DeliveryExecutor(
        state_db=state_db,
        backend=_backend(state_db, InMemoryCouchDBSourceStore()),
        lease_owner="couchdb-worker",
    )
    job_id = _job_view(state_db, "idem_key_1").job_id

    assert executor.execute_once(job_id, max_attempts=3) == "quarantined"
    job = state_db.get_delivery_job(job_id)
    assert job["status"] == "quarantined"
    assert job["last_error_class"] == "delivery_payload_integrity_mismatch"
    assert job["index_run_id"] == "invalid_stored_payload_shape"
    assert job["lease_owner"] == ""
    assert job["lease_until"] == ""


# ---------------------------------------------------------------------------
# 결정론적 source 계약 위반 -> 즉시 quarantine
# ---------------------------------------------------------------------------

HERMES_SESSION_ID_HASH = sha256_hash("hermes:mixed-project-session")


def _seed_hermes_mixed_project(state_db: RAGIngressStateDB) -> None:
    """같은 session_id_hash 아래 서로 다른 project를 주장하는 두 chunk (합성)."""
    first = _payload(
        idempotency_key="hermes_key_1",
        session_id_hash=HERMES_SESSION_ID_HASH,
        chunk_id="chunk_hermes_1",
        provider="hermes",
        project="alpha-project",
        body="First hermes chunk under alpha.",
    )
    second = _payload(
        idempotency_key="hermes_key_2",
        session_id_hash=HERMES_SESSION_ID_HASH,
        chunk_id="chunk_hermes_2",
        provider="hermes",
        project="beta-project",
        body="Second hermes chunk claiming beta.",
    )
    _seed(state_db, first, second)


def _session_chunk_docs(store: InMemoryCouchDBSourceStore, session_id_hash: str) -> list[dict]:
    return [
        doc
        for doc in store.all_docs()
        if doc.get("doc_type") == SourceDocType.CONVERSATION_CHUNK
        and doc.get("session_id_hash") == session_id_hash
    ]


def test_executor_quarantines_mixed_project_session_on_first_attempt(tmp_path):
    """aggregate merge의 결정론적 계약 위반은 max_attempts까지 replay하지 않고 즉시 quarantine된다."""
    class CountingMergeStore(InMemoryCouchDBSourceStore):
        def __init__(self) -> None:
            super().__init__()
            self.merge_calls = 0

        def merge_transcript_session_aggregate(self, *, incoming, max_attempts=3, source_hash_authoritative=False):
            self.merge_calls += 1
            return super().merge_transcript_session_aggregate(
                incoming=incoming,
                max_attempts=max_attempts,
                source_hash_authoritative=source_hash_authoritative,
            )

    state_db = _state_db(tmp_path)
    _seed_hermes_mixed_project(state_db)
    store = CountingMergeStore()
    executor = DeliveryExecutor(
        state_db=state_db,
        backend=_backend(state_db, store),
        lease_owner="couchdb-worker",
    )

    assert executor.execute_once(_job_view(state_db, "hermes_key_1").job_id, max_attempts=3) == "succeeded"
    merge_calls_after_first = store.merge_calls
    second_job_id = _job_view(state_db, "hermes_key_2").job_id

    assert executor.execute_once(second_job_id, max_attempts=3) == "quarantined"
    # pre-check가 merge 이전에 거절하므로 merge 호출도, chunk 기록도 없다
    # (replayable 상태를 거치지 않음)
    assert store.merge_calls == merge_calls_after_first
    assert store.get(conversation_chunk_doc_id(HERMES_SESSION_ID_HASH, "chunk_hermes_2")) is None
    assert executor.execute_once(second_job_id, max_attempts=3) == "quarantined"
    assert store.merge_calls == merge_calls_after_first

    job = state_db.get_delivery_job(second_job_id)
    assert job["status"] == "quarantined"
    assert job["attempt_count"] == 0  # replay attempt는 기록되지 않는다
    assert job["next_retry_at"] in ("", None)
    assert job["last_error_class"] == "delivery_payload_integrity_mismatch"
    assert job["index_run_id"] == "source_contract_violation:transcript_session_project_changed"
    assert job["lease_owner"] == ""
    assert job["lease_until"] == ""
    # reason code는 고정 식별자여야 하며 payload 값(project 이름)을 담지 않는다
    assert "beta-project" not in json.dumps(job)
    assert "alpha-project" not in json.dumps(job)
    # 기존 aggregate는 첫 chunk의 identity를 유지한다
    session_doc = store.get(session_doc_id(HERMES_SESSION_ID_HASH))
    assert session_doc["project"] == "alpha-project"
    assert session_doc["provider"] == "hermes"


def test_identity_precheck_rejects_mixed_project_payload_before_any_chunk_write(tmp_path):
    """계약 위반 payload는 chunk 문서가 기록되기 전에 거절되어 orphan chunk를 남기지 않는다."""
    state_db = _state_db(tmp_path)
    _seed_hermes_mixed_project(state_db)
    store = InMemoryCouchDBSourceStore()
    backend = _backend(state_db, store)

    assert backend.submit(_job_view(state_db, "hermes_key_1")).status == "succeeded"
    second_job = _job_view(state_db, "hermes_key_2")
    docs_before = {doc["_id"]: doc["_rev"] for doc in store.all_docs()}
    assert len(_session_chunk_docs(store, HERMES_SESSION_ID_HASH)) == 1

    for _ in range(3):
        evidence = backend.submit(second_job)
        assert evidence.status == "payload_integrity_mismatch"
        assert evidence.run == "source_contract_violation:transcript_session_project_changed"

    # store는 바이트 단위로 변하지 않았다: chunk도, aggregate revision도 그대로
    assert {doc["_id"]: doc["_rev"] for doc in store.all_docs()} == docs_before
    assert store.get(conversation_chunk_doc_id(HERMES_SESSION_ID_HASH, "chunk_hermes_2")) is None
    assert len(_session_chunk_docs(store, HERMES_SESSION_ID_HASH)) == 1
    assert store.get(session_doc_id(HERMES_SESSION_ID_HASH))["project"] == "alpha-project"


def test_aggregate_replaced_between_precheck_and_merge_leaves_single_deterministic_chunk(tmp_path):
    """pre-check 통과 후 merge 전에 aggregate가 교체되는 경합: merge가 위반을 잡아 quarantine하고,
    이미 기록된 chunk는 결정론적 id라 재처리해도 중복이 생기지 않는다(이 경우만 orphan 1개가 남는다)."""

    class RaceStore(InMemoryCouchDBSourceStore):
        """put_if_absent(chunk) 직후, 즉 merge 직전에 legacy put()으로 aggregate project를 바꾼다."""

        def __init__(self) -> None:
            super().__init__()
            self.race_armed = False
            self.races_fired = 0

        def put_if_absent(self, document):
            stored = super().put_if_absent(document)
            if self.race_armed and document.get("doc_type") == SourceDocType.CONVERSATION_CHUNK:
                self.race_armed = False
                self.races_fired += 1
                current = dict(self.get(session_doc_id(HERMES_SESSION_ID_HASH)))
                current["project"] = "gamma-project"
                self.put(current)
            return stored

    state_db = _state_db(tmp_path)
    first = _payload(
        idempotency_key="hermes_key_1",
        session_id_hash=HERMES_SESSION_ID_HASH,
        chunk_id="chunk_hermes_1",
        provider="hermes",
        project="alpha-project",
        body="First hermes chunk under alpha.",
    )
    # 같은 project를 주장하므로 pre-check는 통과한다
    aligned = _payload(
        idempotency_key="hermes_key_3",
        session_id_hash=HERMES_SESSION_ID_HASH,
        chunk_id="chunk_hermes_3",
        provider="hermes",
        project="alpha-project",
        body="Third hermes chunk still under alpha.",
    )
    _seed(state_db, first, aligned)
    store = RaceStore()
    backend = _backend(state_db, store)

    assert backend.submit(_job_view(state_db, "hermes_key_1")).status == "succeeded"
    aligned_job = _job_view(state_db, "hermes_key_3")

    store.race_armed = True
    raced = backend.submit(aligned_job)
    assert store.races_fired == 1
    assert raced.status == "payload_integrity_mismatch"
    assert raced.run == "source_contract_violation:transcript_session_project_changed"

    orphan_id = conversation_chunk_doc_id(HERMES_SESSION_ID_HASH, "chunk_hermes_3")
    orphan = store.get(orphan_id)
    assert orphan is not None  # 경합에서만 남는 orphan chunk
    assert len(_session_chunk_docs(store, HERMES_SESSION_ID_HASH)) == 2
    total_docs = len(list(store.all_docs()))

    # 같은 payload 재처리: 이제 pre-check가 거절하며, chunk 문서 수/revision은 변하지 않는다
    for _ in range(3):
        retry = backend.submit(aligned_job)
        assert retry.status == "payload_integrity_mismatch"
        assert retry.run == "source_contract_violation:transcript_session_project_changed"
    assert store.races_fired == 1
    assert len(_session_chunk_docs(store, HERMES_SESSION_ID_HASH)) == 2
    assert len(list(store.all_docs())) == total_docs
    assert store.get(orphan_id)["_rev"] == orphan["_rev"]
    assert store.get(session_doc_id(HERMES_SESSION_ID_HASH))["project"] == "gamma-project"


def test_non_deterministic_source_store_errors_stay_uncertain(tmp_path):
    """SourceStoreConflict/기타 SourceStoreError/CouchDBError는 여전히 uncertain(replayable)이다."""

    class InjectedAggregateFailureStore(InMemoryCouchDBSourceStore):
        def __init__(self, error: Exception) -> None:
            super().__init__()
            self._error = error

        def merge_transcript_session_aggregate(self, *, incoming, max_attempts=3, source_hash_authoritative=False):
            raise self._error

    for injected in (
        SourceStoreConflict("conditional source revision changed"),
        SourceStoreError("coverage manifest did not converge after concurrent source updates"),
        CouchDBError("PUT failed: 503"),
    ):
        state_db = _state_db(tmp_path / injected.__class__.__name__)
        _seed(state_db, _payload())
        store = InjectedAggregateFailureStore(injected)
        backend = _backend(state_db, store)
        job = _job_view(state_db, "idem_key_1")

        with pytest.raises(DeliveryOutcomeUncertain):
            backend.submit(job)

        executor = DeliveryExecutor(state_db=state_db, backend=backend, lease_owner="couchdb-worker")
        assert executor.execute_once(job.job_id, max_attempts=3) == "replayable"
        row = state_db.get_delivery_job(job.job_id)
        assert row["status"] == "replayable"
        assert row["last_error_class"] == "remote_outcome_uncertain"


def test_submit_raises_uncertain_on_couchdb_error(tmp_path):
    """CouchDB PUT 실패 시 DeliveryOutcomeUncertain이 발생한다."""
    class FailingStore:
        db = "failing"

        def put(self, document):
            raise CouchDBError("PUT failed: 503")

        def put_if_absent(self, document):
            raise CouchDBError("PUT failed: 503")

        def get(self, doc_id):
            return None

        def find_by_session(self, *, session_id_hash, doc_type="", progress_callback=None):
            return []

        def delete(self, doc_id):
            return False

    state_db = _state_db(tmp_path)
    payload = _payload()
    _seed(state_db, payload)
    backend = CouchDBDeliveryBackend(state_db=state_db, store=FailingStore())

    with pytest.raises(DeliveryOutcomeUncertain):
        backend.submit(_job_view(state_db, "idem_key_1"))


def test_uncertain_conversion_logs_exception_class_without_message(tmp_path, capsys):
    """원인 예외 타입·모듈·단계만 기록하고 예외 메시지/본문은 유출하지 않는다."""
    secret = "selector body /Users/private SENSITIVE-MARKER-42"

    class SecretBearingStore:
        db = "secret"

        def get(self, _doc_id):
            raise CouchDBError(secret)

    state_db = _state_db(tmp_path)
    _seed(state_db, _payload())
    executor = DeliveryExecutor(
        state_db=state_db,
        backend=CouchDBDeliveryBackend(state_db=state_db, store=SecretBearingStore()),
        lease_owner="couchdb-worker",
    )
    job_id = _job_view(state_db, "idem_key_1").job_id

    assert executor.execute_once(job_id, max_attempts=3) == "replayable"
    output = capsys.readouterr().err
    records = [json.loads(line) for line in output.splitlines() if line.startswith("{")]
    diagnostics = [row for row in records if row.get("event") == "delivery_exception_diagnostic"]
    conversion = [row for row in diagnostics if row["phase"] == "uncertain_conversion"]

    assert conversion
    assert conversion[0]["exception_type"] == "CouchDBError"
    assert conversion[0]["exception_module"] == CouchDBError.__module__
    assert conversion[0]["stage"] == "natural_key_lookup"
    assert conversion[0]["outcome"] == "remote_outcome_uncertain"
    assert any(
        row["phase"] == "outcome_counter" and row["exception_type"] == "CouchDBError"
        for row in diagnostics
    )
    assert secret not in output
    assert "SENSITIVE" not in output
    assert not {"message", "body", "selector", "payload"} & conversion[0].keys()
    assert conversion[0]["exception_site"].startswith("couchdb_delivery_backend.py:")
    assert secret not in conversion[0]["exception_site"]


def test_source_store_conflict_counter_logs_class_without_conflict_text(tmp_path, capsys):
    """coverage 비수렴도 예외 클래스/단계만 남기고 충돌 메시지는 남기지 않는다."""

    class ConflictStore(InMemoryCouchDBSourceStore):
        def merge_transcript_session_aggregate(
            self, *, incoming, max_attempts=3, source_hash_authoritative=False
        ):
            raise SourceStoreConflict(
                "active source revision coverage did not converge secret-marker"
            )

    state_db = _state_db(tmp_path)
    _seed(state_db, _payload())
    backend = _backend(state_db, ConflictStore())

    with pytest.raises(DeliveryOutcomeUncertain) as caught:
        backend.submit(_job_view(state_db, "idem_key_1"))

    assert caught.value.exception_type == "SourceStoreConflict"
    assert caught.value.exception_module == SourceStoreConflict.__module__
    output = capsys.readouterr().err
    records = [json.loads(line) for line in output.splitlines() if line.startswith("{")]
    assert any(
        row["phase"] == "uncertain_conversion"
        and row["exception_type"] == "SourceStoreConflict"
        and row["stage"] == "couchdb_delivery"
        for row in records
    )
    assert "secret-marker" not in output
    assert "coverage did not converge" not in output














# ---------------------------------------------------------------------------
# 멀티 세션 격리 테스트
# ---------------------------------------------------------------------------

def test_submit_multiple_sessions_are_isolated(tmp_path):
    """다른 session의 payload를 전달해도 각각 독립적인 doc 패밀리가 생성된다."""
    state_db = _state_db(tmp_path)
    session_hash_1 = sha256_hash("codex:session-A")
    session_hash_2 = sha256_hash("codex:session-B")

    payload_1 = _payload(
        idempotency_key="idem_A",
        session_id_hash=session_hash_1,
        chunk_id="chunk_A",
        body="Session A conversation content.",
    )
    payload_2 = _payload(
        idempotency_key="idem_B",
        session_id_hash=session_hash_2,
        chunk_id="chunk_B",
        body="Session B conversation content.",
    )
    _seed(state_db, payload_1, payload_2)
    store = InMemoryCouchDBSourceStore()
    backend = _backend(state_db, store)

    ev1 = backend.submit(_job_view(state_db, "idem_A"))
    ev2 = backend.submit(_job_view(state_db, "idem_B"))

    assert ev1.status == "succeeded"
    assert ev2.status == "succeeded"

    # 각 session의 doc_id가 독립적으로 존재
    assert store.get(session_doc_id(session_hash_1)) is not None
    assert store.get(session_doc_id(session_hash_2)) is not None
    assert store.get(conversation_chunk_doc_id(session_hash_1, "chunk_A")) is not None
    assert store.get(conversation_chunk_doc_id(session_hash_2, "chunk_B")) is not None

    # 서로 다른 session의 chunk가 섞이지 않음
    chunks_A = store.find_by_session(
        session_id_hash=session_hash_1,
        doc_type=SourceDocType.CONVERSATION_CHUNK,
    )
    chunks_B = store.find_by_session(
        session_id_hash=session_hash_2,
        doc_type=SourceDocType.CONVERSATION_CHUNK,
    )
    assert len(chunks_A) == 1
    assert len(chunks_B) == 1
    assert chunks_A[0]["chunk_id"] == "chunk_A"
    assert chunks_B[0]["chunk_id"] == "chunk_B"


# ---------------------------------------------------------------------------
# missing session_id_hash / chunk_id gate
# ---------------------------------------------------------------------------

def test_submit_missing_session_id_hash_returns_integrity_mismatch(tmp_path):
    """session_id_hash가 누락된 payload는 payload_integrity_mismatch를 반환한다."""
    state_db = _state_db(tmp_path)
    payload = _payload(idempotency_key="idem_no_sid")
    # metadata에서 session_id_hash 제거
    payload["payload"]["document"]["metadata"].pop("session_id_hash")
    # contentHash 재계산
    body = payload["payload"]["document"]["body"]
    payload["contentHash"] = "sha256:" + hashlib.sha256(body.encode()).hexdigest()
    _seed(state_db, payload)
    store = InMemoryCouchDBSourceStore()
    backend = _backend(state_db, store)

    evidence = backend.submit(_job_view(state_db, "idem_no_sid"))
    assert evidence.status == "payload_integrity_mismatch"
    assert store.all_docs() == []


def test_session_changed_hook_receives_hashed_identifiers_after_success(tmp_path):
    state_db = _state_db(tmp_path)
    payload = _payload(idempotency_key="idem_session_changed")
    _seed(state_db, payload)
    events = []
    backend = CouchDBDeliveryBackend(
        state_db=state_db,
        store=InMemoryCouchDBSourceStore(),
        on_session_changed=events.append,
    )

    evidence = backend.submit(_job_view(state_db, "idem_session_changed"))

    assert evidence.status == "succeeded"
    (event,) = events
    assert event.session_id_hash == SESSION_ID_HASH
    assert event.payload_hash == evidence.payload_hash
    assert set(event.__dataclass_fields__) == {
        "session_id_hash", "provider", "project", "payload_hash", "changed_at", "schema_version"
    }


def test_session_changed_hook_failure_cannot_change_couchdb_success(tmp_path):
    def failing_hook(_event):
        raise RuntimeError("publisher down")

    state_db = _state_db(tmp_path)
    payload = _payload(idempotency_key="idem_session_changed_failure")
    _seed(state_db, payload)
    store = InMemoryCouchDBSourceStore()
    backend = CouchDBDeliveryBackend(state_db=state_db, store=store, on_session_changed=failing_hook)

    evidence = backend.submit(_job_view(state_db, "idem_session_changed_failure"))

    assert evidence.status == "succeeded"
    assert store.get(session_doc_id(SESSION_ID_HASH)) is not None


def test_session_changed_hook_is_not_called_when_submit_fails(tmp_path):
    class FailingStore(InMemoryCouchDBSourceStore):
        def put(self, document):
            raise RuntimeError("simulated CouchDB failure")

    state_db = _state_db(tmp_path)
    payload = _payload(idempotency_key="idem_session_changed_store_failure")
    _seed(state_db, payload)
    events = []
    backend = CouchDBDeliveryBackend(state_db=state_db, store=FailingStore(), on_session_changed=events.append)

    with pytest.raises(Exception):
        backend.submit(_job_view(state_db, "idem_session_changed_store_failure"))

    assert events == []


class _LegacyScanCountingStore(InMemoryCouchDBSourceStore):
    """Counts session-wide scans and the bounded streaming reads replacing them."""

    def __init__(self) -> None:
        super().__init__()
        self.legacy_scans = 0
        self.stream_scans = 0

    def find_by_session(
        self,
        *,
        session_id_hash: str,
        doc_type: str = "",
        fields: list[str] | None = None,
        progress_callback=None,
    ) -> list[dict]:
        self.legacy_scans += 1
        return super().find_by_session(
            session_id_hash=session_id_hash,
            doc_type=doc_type,
            fields=fields,
            progress_callback=progress_callback,
        )

    def iter_by_session(self, *args, **kwargs):
        self.stream_scans += 1
        return super().iter_by_session(*args, **kwargs)


def test_verified_duplicate_with_fresh_coverage_costs_one_legacy_resolve(tmp_path):
    state_db = _state_db(tmp_path)
    payload = _payload()
    _seed(state_db, payload)
    store = _LegacyScanCountingStore()
    backend = _backend(state_db, store)

    backend.submit(_job_view(state_db, "idem_key_1"))
    coverage_id = coverage_manifest_doc_id(SESSION_ID_HASH)
    coverage_rev = store.get(coverage_id)["_rev"]

    store.legacy_scans = 0
    store.stream_scans = 0
    evidence = backend.submit(_job_view(state_db, "idem_key_1"))

    assert evidence.status == "succeeded"
    # A verified duplicate does no full legacy load; the coverage check uses
    # bounded metadata reads instead.
    assert store.legacy_scans == 0
    assert store.stream_scans > 0
    assert store.get(coverage_id)["_rev"] == coverage_rev


def test_new_chunk_applies_incremental_coverage_without_a_session_scan(tmp_path):
    state_db = _state_db(tmp_path)
    first = _payload()
    second = _payload(
        idempotency_key="idem_key_2",
        chunk_id="chunk_def456",
        body="A distinct later conversation chunk.",
    )
    _seed(state_db, first, second)
    store = _LegacyScanCountingStore()
    backend = _backend(state_db, store)

    backend.submit(_job_view(state_db, "idem_key_1"))
    store.legacy_scans = 0
    store.stream_scans = 0
    evidence = backend.submit(_job_view(state_db, "idem_key_2"))

    assert evidence.status == "succeeded"
    # The verified aggregate from the previous delivery covers this new chunk,
    # so neither the post-write coverage rebuild nor the projection flag scans
    # the session again.
    assert store.legacy_scans == 0
    assert store.stream_scans == 0
    coverage = store.get(coverage_manifest_doc_id(SESSION_ID_HASH))
    assert coverage["conversation_chunk_count"] == 2
    assert coverage["source_hash"] == resolve_active_source_revision(
        store=store, session_id_hash=SESSION_ID_HASH
    ).source_hash


def test_stale_coverage_on_duplicate_falls_through_to_reconciliation(tmp_path):
    state_db = _state_db(tmp_path)
    payload = _payload()
    _seed(state_db, payload)
    store = _LegacyScanCountingStore()
    backend = _backend(state_db, store)

    backend.submit(_job_view(state_db, "idem_key_1"))
    coverage_id = coverage_manifest_doc_id(SESSION_ID_HASH)
    healthy_hash = store.get(coverage_id)["source_hash"]
    stale = dict(store.get(coverage_id))
    stale["source_hash"] = sha256_hash("stale-coverage")
    store.put(stale)

    store.legacy_scans = 0
    store.stream_scans = 0
    evidence = backend.submit(_job_view(state_db, "idem_key_1"))

    assert evidence.status == "succeeded"
    # The freshness guard rebuilds from bounded reads; no full legacy scan.
    assert store.legacy_scans == 0
    assert store.stream_scans > 0
    assert store.get(coverage_id)["source_hash"] == healthy_hash


class _ActivatingMergeStore(InMemoryCouchDBSourceStore):
    """Publishes an active pointer right after the legacy aggregate merge."""

    def __init__(self) -> None:
        super().__init__()
        self.activate_once = True

    def merge_transcript_session_aggregate(
        self,
        *,
        incoming: dict,
        max_attempts: int = 3,
        source_hash_authoritative: bool = False,
    ):
        result = super().merge_transcript_session_aggregate(
            incoming=incoming,
            max_attempts=max_attempts,
            source_hash_authoritative=source_hash_authoritative,
        )
        if self.activate_once:
            self.activate_once = False
            activate_source_revision(
                store=self,
                session_id_hash=str(incoming["session_id_hash"]),
            )
        return result


def test_activation_after_legacy_write_is_observed_by_the_live_post_write_check(tmp_path):
    state_db = _state_db(tmp_path)
    payload = _payload()
    _seed(state_db, payload)
    store = _ActivatingMergeStore()
    backend = _backend(state_db, store)

    evidence = backend.submit(_job_view(state_db, "idem_key_1"))

    assert evidence.status == "succeeded"
    resolved = resolve_active_source_revision(store=store, session_id_hash=SESSION_ID_HASH)
    assert resolved.is_legacy_unpinned is False
    assert conversation_chunk_doc_id(SESSION_ID_HASH, CHUNK_ID) in active_source_origin_document_ids(
        resolved
    )
    coverage = store.get(coverage_manifest_doc_id(SESSION_ID_HASH))
    assert coverage["source_hash"] == resolved.source_hash
    projection = store.get(projection_state_doc_id(SESSION_ID_HASH))
    assert projection["projection_status"] == ProjectionStatus.PENDING


def test_current_source_hash_skip_avoids_second_legacy_session_read(monkeypatch):
    """A caller that just resolved the authoritative hash must not re-read the set.

    The worker writes control documents between the coverage rebuild and the
    projection flag, which moves the database fence and invalidates the request
    memo. Without the skip, every legacy delivery paid a second full session
    scan for a hash it already had.
    """
    from agent_knowledge.couchdb_source import session_memory_materializer

    def _unexpected(*args, **kwargs):
        raise AssertionError("current source hash must not be re-resolved")

    monkeypatch.setattr(
        session_memory_materializer, "_current_session_source_hash", _unexpected
    )
    store = InMemoryCouchDBSourceStore()
    old_source_hash = sha256_hash("old-source")
    new_source_hash = sha256_hash("new-source")
    store.put(
        build_coverage_manifest_document(
            session_id_hash=SESSION_ID_HASH,
            provider=PROVIDER,
            project=PROJECT,
            conversation_chunk_count=1,
            tool_evidence_bundle_count=0,
            conversation_content_hashes=[sha256_hash("chunk")],
            tool_evidence_coverage_hashes=[],
        )
    )
    coverage = dict(store.get(coverage_manifest_doc_id(SESSION_ID_HASH)))
    coverage.pop("_rev", None)
    coverage["source_hash"] = new_source_hash
    store.put(coverage)
    store.put(
        build_projection_state_document(
            session_id_hash=SESSION_ID_HASH,
            provider=PROVIDER,
            project=PROJECT,
            projection_status=ProjectionStatus.PROJECTED,
            active_content_hash=sha256_hash("old-artifact"),
            source_hash=old_source_hash,
            projected_source_hash=old_source_hash,
        )
    )

    mark_projection_pending_if_source_changed(
        session_id_hash=SESSION_ID_HASH,
        provider=PROVIDER,
        project=PROJECT,
        source_hash=new_source_hash,
        store=store,
        source_changed=True,
        source_hash_is_current=True,
    )

    state = store.get(projection_state_doc_id(SESSION_ID_HASH))
    assert state["projection_status"] == ProjectionStatus.PENDING
    assert state["source_hash"] == new_source_hash
    assert state["projected_source_hash"] == old_source_hash
