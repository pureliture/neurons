# Raw archive worker 내부 수신 계약 (#564)

설계 `2026-12-09-raw-archive-ingress-unification-v2.md` §5.5/§5.6 의 worker 측 구현.
Java ingress(`POST /v1/raw-archive/enqueue`, 별도 이슈)는 이 계약의 클라이언트다.

## Endpoint

- `POST /internal/raw-archive/receive`
- 클러스터 내부 전용. 외부 노출(Ingress/Service 외부 경로) 금지 — 배포는 NetworkPolicy/서비스 범위로 제한한다(배포 변경은 이 이슈 범위 밖).
- 바인딩 기본값 `127.0.0.1:8791`, `--host/--port` 또는 `RAW_ARCHIVE_INGEST_HOST/PORT`로 변경.

## 요청

| 헤더 | 필수 | 의미 |
|---|---|---|
| `Authorization: Bearer <token>` | ✅ | 내부 token. `RAW_ARCHIVE_INGEST_TOKEN` 환경변수와 상수시간 비교. 없거나 틀리면 **401** |
| `Content-Type: application/octet-stream` | ✅ | 파라미터(`; charset=...`)는 무시하고 media type만 비교 |
| `Content-Length` | ✅ | 없으면 **411**, 잘못된 값(비숫자·음수)이면 **400**. chunked 전송은 받지 않는다(ingress는 파일 크기를 미리 안다) |
| `Transfer-Encoding` | - | 있으면(identity 제외) 임시 파일 생성 전에 **400 `unsupported_transfer_encoding`** |
| `X-Content-Length` | - | 있으면 `Content-Length`와 일치해야 함(불일치 **400**) |
| `X-Provider` | ✅ | `KNOWN_PROVIDERS` 중 하나 |
| `X-Machine-Id` | ✅ | intent 키의 machine_id로 그대로 전달 |
| `X-Source-Id` | ✅ | source locator 식별자. 원값은 경로·로그·저장에 쓰지 않고 해시로 접어 임시 파일명/source 신원으로 쓴다 |
| `X-Session-Id` | - | intent/snapshot 신원에 해시로 접는다(`effective_source_id`: provider·machine·source·session). 원값은 저장·로그에 남기지 않는다. 없어도 `X-Source-Id`를 해시로 접어(`raw-archive-source-v1`) 신원을 정한다 — 원 `X-Source-Id`도 저장·로그에 쓰지 않는다 |
| `X-Content-Sha256` | ✅ | 64자 lowercase hex. 실제 SHA-256과 불일치 시 **400** |
| `X-Observed-At` | - | ISO-8601 tz-aware. 있으면 snapshot `observed_at`으로만 전달(lease 계산에는 쓰지 않음 — lease는 서버 현재 시각 기준), 잘못되면 **400**, 없으면 수신 시각 |

- 최대 크기 기본 **256 MiB** (`RAW_ARCHIVE_INGEST_MAX_BYTES` / `--max-bytes`). 선언 길이가 초과하면 body를 읽기 전에 **413**.
- 동시 수신 상한 기본 4. 초과 시 **503** + `Retry-After: 5` (backpressure). 동시 연결 상한은 upload 상한 + freshness 상한의 합계이며(아래 freshness endpoint 참고) 스레드 생성 전에 초과 연결을 **503**으로 거절한다.
- 읽기 timeout 기본 30초(`DEFAULT_READ_TIMEOUT`). 헤더 수신 단계부터 적용되며 중단·timeout 시 임시 파일을 지운다.
- 같은 source가 이미 수신 중이면 **409**. durable intent의 살아 있는 lease도 **409 `intent_in_progress`** + `Retry-After`.
- 저장은 durable intent 프로토콜을 따른다: PG intent(pending) → S3 stream PUT(put-if-absent) → PG committed. S3 성공 후 PG 실패면 pending이 남아 재시도(lease 만료 후 객체 PUT 생략, PG만 기록)·reconcile로 복구한다. 이미 committed 된 재전송은 최신 snapshot과 대조한다 — 최신과 같으면 200, A→B→A처럼 다르면 새 revision으로 201.
- 새 `source_snapshot` row에는 client 관측 시각 `observed_at`과 별개로 server가 해당 revision을 PG에 기록한 `recorded_at`을 남긴다. intent protocol로 완료된 새 revision은 같은 transaction에서 immutable `raw_archive_completion` row도 남긴다. 이 completion만 client publishing ack evidence이며, migration 이전 row는 임의 추정 없이 비워 둔다.

## 응답
| 상태 | 의미 |
|---|---|
| 201 | 새 객체 또는 새 snapshot 생성 (A→B→A 재전송 포함) |
| 200 | 이미 최신 snapshot과 같은 내용 (idempotent 재시도) |
| 400 | 형식 오류 / hash·길이 불일치 / 절단된 body |
| 401 | token 없음·불일치 |
| 404 | 경로 불일치 |
| 409 | 같은 source 수신 중, 또는 같은 intent의 lease가 살아 있음 |
| 411 | `Content-Length` 없음 |
| 413 | 최대 크기 초과 |
| 503 | 동시 수신 상한 초과 또는 저장소 실패(재시도 가능) |

성공 본문: `{"status":"stored","content_sha256":...,"size_bytes":...,"object_created":bool,"snapshot_created":bool,"revision":int,"intent_status":"committed"}`.
오류 본문: `{"status":"error","error":"<code>"}` — 입력 헤더·본문을 되돌려주지 않는다.

## 임시 파일 규칙

- body는 메모리 버퍼링 없이 1 MiB 청크로 `{temp_dir}/raw-incoming-<sha256(provider,machine,effective_source)>.bin` (0600)에 쓴다.
- 파일명이 결정적인 이유: 같은 source의 동시 수신을 `O_EXCL`로 막아 "같은 source 다른 내용 처리 중 → 409"를 지키기 위해서다(멱등성은 intent 키가 담당한다).
- 성공·실패·중단·검증 실패 모두 `finally`에서 삭제. 검증 실패 시 intent를 claim하지 않으므로 부분 객체가 남지 않는다.
- 서버 시작 시 이전 프로세스가 남긴 `raw-incoming-*` 파일을 전부 sweep 한다(worker 재시작 규칙). bind 성공 후에만 sweep하므로 포트 충돌로 시작에 실패한 프로세스가 실행 중인 서버의 임시 파일을 지우지 않는다.
- 기본 temp_dir: `RAW_ARCHIVE_INGEST_TEMP_DIR` 또는 `$TMPDIR/raw-archive-ingress`.

## freshness report endpoint (Phase 2)

`POST /internal/raw-archive/freshness-report` — thin client가 주기적으로 보내는
자기진단 report를 machine당 최신 1건으로 저장하는 additive endpoint다.
외부 진입점은 Java ingress의 `POST /v1/raw-archive/freshness-report`이며, 이
worker endpoint는 내부 전용이다.

### 요청

| 헤더 | 필수 | 의미 |
|---|---|---|
| `Authorization: Bearer <token>` | ✅ | receive와 같은 내부 token |
| `Content-Type: application/json` | ✅ | 파라미터는 무시하고 media type만 비교 |
| `Content-Length` | ✅ | 없으면 **411**, chunked는 **400 `unsupported_transfer_encoding`** |
| `X-Machine-Id` | ✅ | ingress가 credential verification에서 유도해 내부 header로만 전달하는 machine id. body에 machine id를 받지 않는다 |

- body는 `dendrite_raw_archive_freshness.v1` compact JSON이며 최대 **64 KiB**. bounded memory read로 읽는다(임시 파일 계층 없음).
- exact key allowlist로 재검증한다: unknown/extra key는 **400 `unknown_key`**, 필수 key 누락은 **400 `missing_key`**. count/age는 bounded non-negative integer, providers/problems/unknowns/signals cardinality에는 상한이 있다. 중첩 필드를 포함한 모든 문자열 값은 fixed token 형태(`[a-z][a-z0-9_]{0,63}`)여야 한다 — 중첩을 통해 경로·credential 성격의 임의 문자열이 jsonb에 저장되는 우회를 막기 위해서다(timestamp 필드는 별도 ISO 검증). `checked_at`이 미래로 크게 치우치면(skew 상한 초과) **400 `checked_at_in_future`** — 과거 값은 받되 freshness 판단은 observability checker에 맡긴다.
- `signals`는 설계서 v1 목록에는 없으나 client(PR #73)가 보내는 additive key로, fixed token/severity만 담으므로 optional로 허용한다(편차 note: `lib/agent_knowledge/raw_archive_freshness_report.py` 참고).
- 동시 처리 상한은 **upload slot과 독립적인 별도 세마포어**다(기본 4). 대용량 upload 4건이 slot을 전부 점유해도 freshness report는 처리된다.
- 저장은 `raw_archive_client_freshness_latest` additive table에 latest-only upsert — machine당 최신 1건만, history는 초기 범위 밖. upsert는 단일 원자적 `INSERT .. ON CONFLICT` 문이라 같은 machine의 첫 report 동시 도착도 한쪽을 실패시키지 않는다. `received_at`/`first_received_at`은 server clock이고 client가 보낸 `checked_at`은 진단 필드일 뿐이다. storage write에는 짧은 statement timeout(기본 5초)을 건다.

### 응답

| 상태 | 의미 |
|---|---|
| 200 | accepted/upserted (`{"status":"accepted","result":"inserted"\|"updated"}`) |
| 400 | schema/content-type/length/timestamp 검증 실패 — 안전한 fixed token만 반환 |
| 401 | token 없음·불일치 |
| 404 | 경로 불일치 |
| 411 | `Content-Length` 없음 |
| 413 | 64 KiB 초과 |
| 503 | freshness slot 포화(`busy` + `Retry-After`) 또는 저장소 실패(`storage_unavailable`) |

machine id·body·token은 로그·응답에 남기지 않는다.

## 로그

- 원문 body, source path, session id, machine id, token을 로그·응답에 남기지 않는다.
- 남기는 것: provider, 크기, 결과 코드/사유 코드, 생성 여부뿐. 저장소 예외 메시지는 임시 경로·DSN을 포함할 수 있어 전문을 로그에 남기지 않는다.

## 실행

```bash
RAW_ARCHIVE_INGEST_TOKEN=... \
RAW_ARCHIVE_S3_ENDPOINT=... RAW_ARCHIVE_S3_BUCKET=... \
RAW_ARCHIVE_S3_ACCESS_KEY=... RAW_ARCHIVE_S3_SECRET_KEY=... \
RAW_ARCHIVE_PG_DSN=... \
raw-archive-worker-ingress --host 127.0.0.1 --port 8791
```

토큰이 없으면 시작하지 않는다(exit 2). S3/PG 설정은 기존 `raw-archive-collect` CLI와 같은 환경변수명을 쓴다.
