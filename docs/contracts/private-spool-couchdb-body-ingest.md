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
- `conversation_chunk` 페이지 응답이 바이트 상한(`max_body_bytes + 256 KiB`)을 초과해 `CouchDBResponseTooLarge` / `SourceStoreResponseTooLarge`가 발생하면, `body`를 제외한 `CHUNK_META_FIELDS`만 exact index로 재조회한 뒤 문서별 `get_bounded(..., max_response_bytes=6 * max_body_bytes + 64 KiB)`로 개별 상한을 적용한다. 상한에 JSON 이스케이프 최악 확장(제어문자 6배)을 반영해 디코딩 후 UTF-8 바이트가 상한 이하인 정상 본문이 전송 크기 때문에 오판되지 않으며, 판정은 로딩 후 디코딩 바이트로 한다.
- `source_store`가 `get_bounded`를 구현하지 않은 경우 무제한 `get()`으로 fallback하지 않고 fail-closed로 거부한다(`bounded_reader_unavailable`).

## 3. 무결성 및 Redaction 게이트

1. **Content hash 검증 (메인 경로에서는 oversized 라우팅보다 선행)**:
   - CouchDB 무결성 검증은 **CouchDB 저장 원문 `body` 기준**이다. `content_hash`는 `sha256:<64hex>` 형식이어야 하며(`content_hash_missing`), `sha256_hash(body) == content_hash`가 반드시 일치해야 한다(`content_hash_mismatch`).
   - 메인 경로(`_process_chunk_item`)에서는 `max_body_bytes` 초과 여부를 판정해 `oversized_handler`로 라우팅하기 **전에** `content_hash` 형식과 `sha256_hash(body) == content_hash`를 먼저 검증한다. 미검증 본문의 메타데이터를 `oversized_handler`에 넘기지 않고 불일치·누락 시 즉시 거부한다.
   - 페이지 바이트 상한 초과 fallback(`ResponseTooLarge`로 본문을 메모리에 올리지 못한 경우)에서는 라우팅 전 `content_hash` 형식을 검사해 누락·불량이면 `content_hash_missing`으로 거부하고, 핸들러 payload에 `body_hash_verified=False`를 명시한다.
2. **NUL 안전 검사**: `assert_pg_text_safe`를 통과해야 한다(`invalid_text_nul`).
3. **Fail-closed leak / redaction 검사**:
   - 원문 `body`에 대해 `assert_source_text_clean(body)`, `assert_pg_embedding_egress_safe(body)`, `redact_text_v2(body) == body`를 순서대로 검증한다. 하나라도 위반하면 원문을 수정·저장하지 않고 `redaction_leak_blocked`로 거부한다.
   - `redact_public_ingress_text(body)`로 정규화한(`canonical_body`) 뒤에도 `assert_source_text_clean`과 `assert_pg_embedding_egress_safe`를 재검증한다. 무해한 denylist 용어 치환 등으로 `canonical_body != body`일 수 있다.

## 4. PostgreSQL Provenance 및 멱등성

- `session_memory_chunks` 테이블과 `SessionChunk` 모델에 `source_status`(`VARCHAR(64) NOT NULL DEFAULT ''`), `source_locator_hash`(`VARCHAR(71) NOT NULL DEFAULT ''`) 컬럼을 추가한다.
- 본 경로가 기록하는 모든 행(분할 저장 행 포함)은 `source_status="source_locator_private_spool_only"`, `source_locator_hash=""`로 기록한다. 검증된 locator를 절대 꾸며내지 않는다(`PgVectorStore._normalize_chunk`에서도 빈 문자열 또는 `sha256:<64hex>`만 허용).
- **PG 해시/청크 ID는 `canonical_body` 기준**:
  - CouchDB 무결성 검증은 원문 `body` 기준(`sha256_hash(body) == couchdb.content_hash`)이지만, PostgreSQL에 적재하는 **`content_hash`**, 결정론적 **`chunk_id`**(`derive_private_spool_pg_chunk_id`), 분할 조각 해시, 멱등성 중복 키는 모두 `redact_public_ingress_text(body)` 통과 후의 **`canonical_body` 기준**(`canonical_hash = sha256_hash(canonical_body)`)으로 계산한다. 따라서 `canonical_body != body`인 경우 PG `content_hash`는 CouchDB 원문 `content_hash`와 달라진다.
- **멱등성 및 기존 행 provenance 기록**:
  - 동일 실행 내 중복 `canonical_hash`, 기존 PG 행(`get_chunk` / `find_session_chunks_by_natural_scope` / 분할 조각 전체 일치)과 일치하는 재처리 시 새 행을 삽입하지 않고 `duplicate_content_hash`로 스킵한다.
  - Duplicate-hit 시 기존 PG 행의 `(source_status, source_locator_hash)`를 임의로 덮어쓰지 않고 `PrivateSpoolChunkOutcome`(`existing_source_status`, `existing_source_locator_hash`)에 기록한다. 기존 행의 provenance가 `(source_locator_private_spool_only, "")`와 다르면 `notes` 및 `reason_counts`에 `duplicate_provenance_mismatch`를 남긴다(단, public 요약 출력에는 원문 `existing_source_locator_hash`를 출력하지 않는다).
  - 동일 `chunk_id`에 다른 내용이 이미 존재하면 `pg_chunk_identity_conflict`로 fail-closed 거부한다.

## 5. 크기 상한 및 Oversized 경로

- **문서 본문 하드 상한 (`DEFAULT_MAX_BODY_BYTES = 5 MiB`, 상향 불가 clamp)**:
  - `CouchDBPrivateSpoolIngestor` 및 CLI `--max-body-bytes`는 전달값이 `DEFAULT_MAX_BODY_BYTES`(`5 * 1024 * 1024` bytes)보다 크더라도 `DEFAULT_MAX_BODY_BYTES` 이하로 **하드 clamp**한다. 5 MiB를 초과하는 본문(또는 `get_bounded` 상한 초과 응답)은 PG에 적재하지 않는다.
  - `oversized_handler`가 주입된 경우, 해시 검증이 통과된 메타데이터(`body` 제외, `body_hash_verified` 포함)만 전달해 라우팅하고 `oversized_handler_routed`를 기록한다. 핸들러 실행 중 예외가 발생하면 `notes`에 `oversized_handler_failed`를 남기고 `body_oversized_exceeds_limit`로 스킵하며, 핸들러가 없거나 `False`를 반환(또는 `dry_run=True`)해도 `body_oversized_exceeds_limit`로 스킵한다.
- **PG 저장 분할 임계값 (`DEFAULT_STORAGE_MAX_BYTES = 512 KiB`)**:
  - `512 KiB < body_bytes <= 5 MiB` 본문은 기존 `PgVectorStore._split_chunk_for_storage` (`split_oversized_utf8` + `derived_chunk_id`) 경로로 결정론적 분할 저장되며, 분할된 모든 조각 역시 `source_status="source_locator_private_spool_only"`, `source_locator_hash=""` provenance를 상속하고 재처리 시 멱등하게 스킵된다.
  - `--storage-max-bytes`를 변경해 재실행하면 단일 행 레이아웃(`base_chunk_id`)·완전한 분할 레이아웃·natural-scope 행을 함께 확인해 기존 레이아웃을 재사용(중복 스킵)하므로 레이아웃 변경으로 같은 본문이 이중 저장되지 않는다. 동일 `storage_max_bytes`의 부분 분할은 누락 part만 보완한다.
- **세션 누적 본문 예산 (`DEFAULT_MAX_SESSION_BODY_BYTES = 256 MiB`, CLI `--max-session-body-bytes`)**:
  - 세션 전체 디코딩 본문을 메모리에 누적하므로, 누적 UTF-8 바이트가 예산을 초과하면 로딩 단계에서 중단해 부분 적재 없이 `session_body_budget_exceeded`로 스킵한다.
- **활성 source revision 포인터**:
  - 세션에 `active_source_revision` 포인터 문서가 있으면 활성 멤버만으로 구성된 집합을 읽는 경로가 생기기 전까지 `active_source_revision_present`로 스킵한다(레거시 non-snapshot 멤버만으로 적재하지 않음).

## 6. 역할 라인이 없는 body 처리 규칙 (`roleless_body_policy`)

`has_dialogue_role_lines(body)`는 `^(user|assistant): ` 멀티라인 패턴 존재 여부를 판정한다.

- **기본값 `roleless_body_policy="exclude"`**: 역할 라인이 없는 body(예: 단일 non-dialogue part)는 임의로 `user:` / `assistant:` 역할을 추측하거나 붙이지 않고 스킵하며 사유 코드 `role_lines_missing`을 기록한다.
- **명시적 옵트인 `roleless_body_policy="index"`**: 역할 라인이 없어도 redaction·해시 검증을 통과한 비어 있지 않은 body의 canonical body(redaction 적용 후, 역할 접두사 합성 없이)를 인덱싱하고 결과 `notes` 및 `reason_counts`에 `role_lines_missing_indexed`를 남긴다.

## 7. 무음 손실 금지 (Reason Code 목록)

모든 거부·스킵·라우팅·중복은 고정 public-safe 사유 코드로 기록되며, 로그/요약 출력에는 원문 세션 해시, 본문, 파일 경로, 자격 증명, DB DSN을 포함하지 않는다.

| 사유 코드 | 분류 | 의미 |
|---|---|---|
| `invalid_session_id_hash` | 거부 | `session_id_hash`가 `sha256:<64hex>` 형식이 아님 |
| `session_not_found` | 스킵 | CouchDB에 해당 `transcript_session` 문서 없음 |
| `active_source_revision_present` | 스킵 | 활성 source revision 포인터 문서 존재 (활성 멤버 전용 경로 부재로 중단) |
| `session_body_budget_exceeded` | 스킵 | 세션 누적 디코딩 본문 바이트가 `--max-session-body-bytes` 예산 초과 (로딩 중단, 부분 적재 없음) |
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
| `oversized_handler_failed` | 노트 | `oversized_handler` 실행 예외 발생 (`body_oversized_exceeds_limit`와 함께 기록) |
| `bounded_reader_unavailable` | 거부 | `ResponseTooLarge` fallback 중 `source_store.get_bounded` 미지원 (무제한 `get()` 금지) |
| `content_hash_missing` | 거부 | `content_hash` 누락 또는 `sha256:` 형식 불일치 |
| `content_hash_mismatch` | 거부 | `sha256_hash(body) != content_hash` |
| `invalid_text_nul` | 거부 | 본문/메타데이터에 NUL 바이트 포함 |
| `redaction_leak_blocked` | 거부 | `assert_source_text_clean` / egress / `redact_text_v2` 위반 |
| `role_lines_missing` | 스킵 | `exclude` 정책에서 `^(user\|assistant): ` 라인 부재 |
| `role_lines_missing_indexed` | 감사 | `index` 정책으로 무역할 본문의 canonical body(redaction 적용)를 적재 |
| `duplicate_content_hash` | 스킵 | 동일 `canonical_hash` 재처리 (PG 중복 행 미생성) |
| `duplicate_provenance_mismatch` | 노트 | duplicate-hit 기존 PG 행의 `(source_status, source_locator_hash)`가 `(source_locator_private_spool_only, "")`와 불일치 |
| `pg_chunk_identity_conflict` | 거부 | 동일 PG `chunk_id`에 상이한 내용 존재 |
| `oversized_split_applied` | 적재 | `512 KiB < body <= 5 MiB` 본문을 기존 PG 분할 경로로 저장 |
| `multiple_chunk_rejections` | 세션 거부 | 세션 내 복수 청크가 서로 다른 사유로 모두 거부됨 |
| `multiple_chunk_skips` | 세션 스킵 | 세션 내 복수 청크가 서로 다른 사유로 스킵·라우팅됨 |
| `session_memory_chunks_provenance_columns_missing` | CLI 기동 실패 | PG `session_memory_chunks`에 `source_status` 또는 `source_locator_hash` 컬럼 부재 |

## 8. Schema-First 배포 순서 및 CLI 예외·Precheck 계약

- **Schema-First 배포 순서**: `PgVectorStore`는 `session_memory_chunks`의 `INSERT`/`SELECT` 경로에서 `source_status`와 `source_locator_hash` 컬럼을 무조건 참조한다. 따라서 코드 배포 또는 `couchdb-private-spool-ingest` 실행 **전에** 반드시 대상 PostgreSQL DB에 `neuron-knowledge pg-schema-apply --check` 확인 및 `pg-schema-apply --execute` additive 스키마 반영을 먼저 완료해야 한다. 운영 DB에 대한 execute는 기본 `--target local_test`로는 거부되므로 `--target production --approved --approval-ref <schema sha256> --backup-ref <ref> --rollback-ref <ref>`가 필요하고, DSN은 환경변수(`NEURON_LBRAIN_PGVECTOR_DSN` 등)만 읽으므로 ingest CLI의 `--pg-dsn`과 동일 DB여야 한다.
- **CLI 기동 컬럼 Precheck**: `couchdb-private-spool-ingest`는 세션 루프 진입 전 `PgVectorStore.missing_session_chunk_provenance_columns()`로 `information_schema.columns`를 확인한다. 누락된 컬럼이 있으면 즉시 `status="schema_migration_required"`, `reason_code="session_memory_chunks_provenance_columns_missing"`, `missing_columns`, `mutation_performed=False` JSON을 출력하고 종료 코드 `2`로 fail-fast 중단한다.
- **복수 세션 부분 실패 보고**: CLI는 세션별로 예외를 격리해 처리하며, 선행 세션이 이미 PG 쓰기를 커밋한 뒤 후속 세션에서 예외가 발생하더라도 선행 세션 결과와 `mutation_performed=any(...)`를 유지해 보고한다(예외 발생 시 종료 코드 `1`). rollback 실패(또는 연결 종료/끊김) 시에는 연결을 닫고 새로 연결해 후속 세션을 계속하되, 직전 세션은 커밋 결과가 불명이므로 재시도 없이 `failed`로 보고한다.
