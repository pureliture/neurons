# Private-Spool-Only CouchDB Body → PostgreSQL 정본화 계약

## 1. 배경 및 적용 범위

CouchDB `transcript_source`의 일부 세션(`transcript_session`)은 Mac 원본 경로를 서버로 보내지 않는 프라이버시 설계에 따라 `source_status="source_unproven"`, `source_locator_hash=""` 상태로 저장된다. 반면 기존 `TranscriptIngestWorker`(`session_memory/transcript_ingest.py`)의 검증 소스 경로는 `source_locator.runtime_handle`을 필수로 요구하므로 이러한 세션을 `source_unproven`으로 거부한다.

`session_memory/private_spool_couchdb_ingest.py`(`CouchDBPrivateSpoolIngestor` / CLI `couchdb-private-spool-ingest`)는 기존 검증 소스 경로를 변경하지 않고, 이미 서버로 전달된 CouchDB `conversation_chunk.body`를 검증해 PostgreSQL `session_memory_chunks`에 정본화하는 별도 경로다.

- 대상 세션: `source_locator_hash == ""` 이고 `source_status`가 `"source_unproven"` 또는 `"source_locator_private_spool_only"`인 `transcript_session`
- 비대상: `source_locator_hash`가 비어 있지 않은 검증 소스 세션(`verified_locator_present`), 폐기/실패 상태 세션(`abandoned`, `failed`, `quarantined`, `rejected`, `retired`, `revoked`)

## 2. Exact Index 조회 계약 및 최소 필드 프로젝션

- 모든 CouchDB 조회는 `iter_by_session(...)`을 통해 `(session_id_hash, doc_type)` 복합 인덱스(`use_index="by_session_doc_type"`, `allow_fallback=False`)만 사용한다.
- `iter_by_type`, `find_by_type`, `find_by_session`, `_all_docs` 등 광역 스캔은 금지한다.
- 조회 필드는 프로젝션 화이트리스트(`SESSION_QUERY_FIELDS`, `CHUNK_QUERY_FIELDS`)로 제한하여 본문과 무관한 필드를 불필요하게 가져오지 않는다.
- `conversation_chunk` 페이지 응답이 바이트 상한(`max_body_bytes + 256 KiB`)을 초과해 `CouchDBResponseTooLarge` / `SourceStoreResponseTooLarge`가 발생하면, `body`를 제외한 `CHUNK_META_FIELDS`만 exact index로 재조회한 뒤 문서별 `get_bounded(..., max_response_bytes=max_body_bytes + 64 KiB)`로 개별 상한을 적용한다.

## 3. 무결성 및 Redaction 게이트

1. **Content hash 검증**: `content_hash`는 `sha256:<64hex>` 형식이어야 하며(`content_hash_missing`), `sha256_hash(body) == content_hash`가 반드시 일치해야 한다(`content_hash_mismatch`).
2. **NUL 안전 검사**: `assert_pg_text_safe`를 통과해야 한다(`invalid_text_nul`).
3. **Fail-closed leak / redaction 검사**:
   - 원문 `body`에 대해 `assert_source_text_clean(body)`, `assert_pg_embedding_egress_safe(body)`, `redact_text_v2(body) == body`를 순서대로 검증한다. 하나라도 위반하면 원문을 수정·저장하지 않고 `redaction_leak_blocked`로 거부한다.
   - `redact_public_ingress_text(body)`로 정규화한 뒤에도 `assert_source_text_clean`과 `assert_pg_embedding_egress_safe`를 재검증한다.

## 4. PostgreSQL Provenance 및 멱등성

- `session_memory_chunks` 테이블과 `SessionChunk` 모델에 `source_status`(`VARCHAR(64) NOT NULL DEFAULT ''`), `source_locator_hash`(`VARCHAR(71) NOT NULL DEFAULT ''`) 컬럼을 추가한다.
- 본 경로가 기록하는 모든 행(분할 저장 행 포함)은 `source_status="source_locator_private_spool_only"`, `source_locator_hash=""`로 기록한다. 검증된 locator를 절대 꾸며내지 않는다(`PgVectorStore._normalize_chunk`에서도 빈 문자열 또는 `sha256:<64hex>`만 허용).
- **멱등성**:
  - PG `chunk_id`는 `derive_private_spool_pg_chunk_id(project, provider, session_id_hash, content_hash)`로 결정론적으로 생성한다.
  - 동일 실행 내 중복 `content_hash`, 기존 PG 행(`get_chunk` / `find_session_chunks_by_natural_scope`)과 일치하는 `content_hash` 재처리 시 새 행을 삽입하지 않고 `duplicate_content_hash`로 스킵한다.
  - 동일 `chunk_id`에 다른 내용이 이미 존재하면 `pg_chunk_identity_conflict`로 fail-closed 거부한다.

## 5. 크기 상한 및 Oversized 경로

- **문서 본문 하드 상한 (`DEFAULT_MAX_BODY_BYTES = 5 MiB`)**:
  - `5 * 1024 * 1024` bytes를 초과하는 본문(또는 `get_bounded` 상한 초과 응답)은 PG에 적재하지 않는다.
  - `oversized_handler`가 주입된 경우 본문 없는 메타데이터만 전달해 라우팅하고 `oversized_handler_routed`를 기록한다. 핸들러가 없거나 `False`를 반환(또는 `dry_run=True`)하면 `body_oversized_exceeds_limit` 사유 코드로 스킵한다.
- **PG 저장 분할 임계값 (`DEFAULT_STORAGE_MAX_BYTES = 512 KiB`)**:
  - `512 KiB < body_bytes <= 5 MiB` 본문은 기존 `PgVectorStore._split_chunk_for_storage` (`split_oversized_utf8` + `derived_chunk_id`) 경로로 결정론적 분할 저장되며, 분할된 모든 조각 역시 `source_status="source_locator_private_spool_only"`, `source_locator_hash=""` provenance를 상속하고 재처리 시 멱등하게 스킵된다.

## 6. 역할 라인이 없는 body 처리 규칙 (`roleless_body_policy`)

`has_dialogue_role_lines(body)`는 `^(user|assistant): ` 멀티라인 패턴 존재 여부를 판정한다.

- **기본값 `roleless_body_policy="exclude"`**: 역할 라인이 없는 body(예: 단일 non-dialogue part)는 임의로 `user:` / `assistant:` 역할을 추측하거나 붙이지 않고 스킵하며 사유 코드 `role_lines_missing`을 기록한다.
- **명시적 옵트인 `roleless_body_policy="index"`**: 역할 라인이 없어도 redaction·해시 검증을 통과한 비어 있지 않은 body를 원문 그대로(역할 접두사 합성 금지) 인덱싱하고 결과 `notes` 및 `reason_counts`에 `role_lines_missing_indexed`를 남긴다.

## 7. 무음 손실 금지 (Reason Code 목록)

모든 거부·스킵·라우팅·중복은 고정 public-safe 사유 코드로 기록되며, 로그/요약 출력에는 원문 세션 해시, 본문, 파일 경로, 자격 증명, DB DSN을 포함하지 않는다.

| 사유 코드 | 분류 | 의미 |
|---|---|---|
| `invalid_session_id_hash` | 거부 | `session_id_hash`가 `sha256:<64hex>` 형식이 아님 |
| `session_not_found` | 스킵 | CouchDB에 해당 `transcript_session` 문서 없음 |
| `verified_locator_present` | 스킵 | 세션에 검증된 `source_locator_hash`가 이미 존재 |
| `session_source_status_excluded` | 스킵 | 세션 `source_status`가 제외/종료 상태 |
| `session_not_private_spool_only` | 스킵 | 세션 `source_status`가 허용 대상이 아님 |
| `session_scope_invalid` | 거부 | `provider`/`project` 누락 또는 세션/청크 프로젝트 불일치 |
| `inconsistent_hermes_project_scope` | 거부 | Hermes 프로젝트 스코프 정책 불일치 |
| `no_conversation_chunks` | 스킵 | 세션에 `conversation_chunk` 문서가 없음 |
| `chunk_document_invalid` | 거부 | 청크 문서 타입/세션 해시/본문 타입 불량 또는 유실 |
| `chunk_verified_locator_present` | 거부 | 청크에 비어 있지 않은 `source_locator_hash` 존재 |
| `chunk_source_status_excluded` | 스킵 | 청크 `source_status`가 제외/종료 상태 |
| `body_empty` | 거부 | 청크 본문이 비어 있거나 공백만 존재 |
| `body_oversized_exceeds_limit` | 스킵 | 5 MiB 상한 초과 (oversized 핸들러 미라우팅) |
| `oversized_handler_routed` | 라우팅 | 5 MiB 상한 초과 문서를 `oversized_handler`로 이관 |
| `content_hash_missing` | 거부 | `content_hash` 누락 또는 `sha256:` 형식 불일치 |
| `content_hash_mismatch` | 거부 | `sha256_hash(body) != content_hash` |
| `invalid_text_nul` | 거부 | 본문/메타데이터에 NUL 바이트 포함 |
| `redaction_leak_blocked` | 거부 | `assert_source_text_clean` / egress / `redact_text_v2` 위반 |
| `role_lines_missing` | 스킵 | `exclude` 정책에서 `^(user|assistant): ` 라인 부재 |
| `role_lines_missing_indexed` | 감사 | `index` 정책으로 무역할 본문을 원문 그대로 적재 |
| `duplicate_content_hash` | 스킵 | 동일 `content_hash` 재처리 (PG 중복 행 미생성) |
| `pg_chunk_identity_conflict` | 거부 | 동일 PG `chunk_id`에 상이한 내용 존재 |
| `oversized_split_applied` | 적재 | `512 KiB < body <= 5 MiB` 본문을 기존 PG 분할 경로로 저장 |
