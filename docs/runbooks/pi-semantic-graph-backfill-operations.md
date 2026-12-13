# Pi 시멘틱 그래프 백필 운영 Runbook

상태: **PG/Neo4j promotion 및 pilot 승인 대기**
대상: 정상 CouchDB 세션의 사용자 프롬프트, 에이전트 작업, 응답을 Pi 그래프로 조회하는 백필
구현: PR #507 계열 (`feat/pi-semantic-graph`) — 실행 시점 revision과 image digest로 식별한다.
검증 상태: 실제 운영값과 실행 증거(live 건수·상태·점검 결과)는 이 문서에 두지 않는다. `neurons-ops` 또는 private evidence의 최신 판정만 근거로 쓰며, 이 문서에는 절차와 gate만 둔다.

> 이 문서는 운영 절차를 설계한다. 이 문서 작성만으로 production 쓰기, live import, 모델 호출, Kubernetes 변경 또는 조회 cutover가 승인되지 않는다. 현재 턴에서는 설계와 읽기 전용 점검만 수행한다.

## 1. 목표와 경계

처리 흐름은 다음과 같다.

`CouchDB 정상 세션 → 완전성·redaction·provenance 확인 → 순서 있는 Pi source snapshot → Pi 추출 → evidence 검증 → PostgreSQL checkpoint/commit → Neo4j Pi graph 승격 → brain.resolve/recall 검증`

- 사용자가 입력한 프롬프트, 에이전트가 수행한 작업, 에이전트 응답을 의미 단위로 조회할 수 있어야 한다.
- tool 호출·결과는 작업 및 응답을 뒷받침하는 evidence다. 별도 검색 대상이나 독립 사실로 취급하지 않는다. 호출만 있으면 실행 결과가 확인된 것으로 말하지 않는다.
- **legacy Episodic은 입력, 조회 fallback, 성공 근거, 커버리지 분모에 사용하지 않는다.** 기존 경로로 rollback해야 할 경우에도 Episodic으로 돌아가지 않는다.
- 그래프는 원본 대화나 승인된 권위 기록을 대체하지 않는다. 시간·현재성·충돌·근거 불확실성을 그대로 드러낸다.

## 2. 실행 전 확인 절차

실제 운영 상태(replica 구성, CouchDB backfill 완료 여부, 건수, 점검 결과)는 시간에 따라 변하므로 이 문서에 고정하지 않는다. 실행 전에 `neurons-ops` 또는 private evidence의 최신 판정을 확인하고, 그 판정에서 필요한 gate만 진행한다. 사용자 제공 정보나 점검 실패 단서만으로 상태를 확정하지 않는다.

- CouchDB backfill 완료 여부는 실행 전 최신 evidence로 확인한다. 영구 격리·포기 세션은 제외한다.
- 구현은 PR **#507** (`feat/pi-semantic-graph`) 계열이다. v2 chunk parser가 `agent_knowledge_document.v2`의 `## Transcript JSONL`을 읽어 user/assistant 메시지와 source tool call/output을 work event로 변환한다.
- **PG promotion/commit은 별도 gate다.** live read path PASS만으로 PG 쓰기를 승인하지 않는다.
- **Neo4j promotion도 별도 gate다.** PG commit과 Neo4j 승격은 각각의 gate를 통과해야 한다.
- 남은 gate는 **PG/Neo4j promotion**과 **20-session pilot 승인**이다. selector 정렬/scan bound/pending-only/manifest binding은 pilot 승인 전에 닫아야 한다.

| 확인 항목 | 확인 방법(요약) | 판정 기준 |
| --- | --- | --- |
| 구현 revision | 실행할 revision과 image digest를 private evidence에 고정 | pilot/cutover에 쓸 정확한 revision·image와 일치 |
| live read path | 읽기 전용으로 snapshot→window→query 경로 확인 | gaps·누락 없이 read-only PASS를 private evidence에 기록 |
| PG promotion/commit | Pi 전용 checkpoint/operation 상태 확인 | 별도 gate 승인 후에만 실행 |
| Neo4j promotion | PiFact/PiSupport 및 timeline 승격 상태 확인 | 별도 gate 승인 후에만 실행 |
| tool evidence bundles | body 유무와 locator 상태를 사유별로 집계 | 집계는 private evidence에만 기록, 본문·locator 원문은 출력 금지 |
| selector determinism | 정렬·scan bound 적용 여부 확인 | pilot gate: 정렬과 상한이 닫히기 전 pilot 시작 금지 |
| structure/reason codes | `role_structure_missing` 등 사유별 집계 확인 | allowlist 세션의 무단 누락이 있으면 중단 |
| 배포·runtime 구성 | 실행 전 읽기 전용 설정 확인 | 변경이 필요하면 별도 승인과 절차를 따른다. 구성을 본문에 복제하지 않는다 |

**운영 판정 원칙: PROMOTION·PILOT PENDING.** 각 gate의 PASS/FAIL은 실행 시점 private evidence로만 선언한다. 이 문서의 작성이나 과거 점검 기록은 현재 상태의 근거가 아니다.

## 3. 대상 세션 선정과 제외

### 포함 조건

각 후보는 고정된 selector로 다음 조건을 모두 만족해야 한다.

1. CouchDB에서 현재 유효한 정상 세션이며 프로젝트·provider가 승인된 범위 안에 있다.
2. 세션 원천의 정체성, revision, 순서, redaction version 및 세션 참조를 재현할 수 있다.
3. Pi source snapshot이 전체 스캔을 증명하고, 대화 기록과 tool evidence가 원천 순서 및 호출 관계를 보존한다. 미분류 레코드가 대화/evidence를 잃게 만들지 않는다.
4. prompt, 작업/응답 turn이 redacted 상태로 완전하게 보존되고, 길이 제한에 따른 잘림이 없다. 분할이 필요하면 모든 범위가 빠짐없이 이어져야 한다.
5. 처리 상태는 Pi 전용 PostgreSQL checkpoint/operation으로 판정한다. CouchDB ingest 성공, Graphiti/Episodic 수, outbox 완료 수를 Pi 완료로 대체하지 않는다.

### 제외 및 보류 조건

- 영구 격리·영구 포기 상태는 manifest에 사유별 건수로 기록하고 이번 목표 범위에서 제외한다.
- 일시 실패, pending, 원천 누락, 불완전·불명 provenance, schema 오류, redaction 오류, tool call/result 연결 불명은 **영구 제외가 아니라 보류**한다. 자동으로 건너뛰거나 영구 격리로 재분류하지 않는다.
- `role_structure_missing`: 구현은 canonical `session_id_hash:`/`turn_start_index:`/`role:` 구조가 없는 chunk를 제외한다. 이는 정상 세션 전체 목표의 미커버 영역이다. selector 보고서에 사유별 건수를 남기고, pilot allowlist에 포함된 세션이 이 사유로 빠지면 무단 누락으로 보고 중단한다. 이 세션을 처리 완료나 커버리지 분자에 넣지 않는다.
- session filter는 `brain.resolve`와 `brain.query` 모두 현재 head에서 지원한다. live query에서 project/session 경계와 provenance를 확인하고, 미지원 경로는 explicit unsupported로 반환해 조용히 무시하지 않는다. pilot manifest는 project 단위로 고정하고 세션은 `--pi-session-hash` allowlist로 묶되, manifest digest binding은 아직 없으므로 별도 승인 기록에 고정한다.
- 이전 source revision이 superseded된 경우 최신 유효 revision만 선택한다. revision 변경 도중의 스캔이나 source hash 불일치는 중단 사유다.
- raw transcript, 원문 tool 출력, CouchDB document ID, credential은 manifest·진행 로그·운영 보고서에 출력하지 않는다. 제한된 접근 manifest에는 내부 선택에 필요한 identity를 보관하되 보고에는 opaque reference만 쓴다.

## 4. 필수 실행 통제

구현 PR #507의 현재 head는 `--pi-couchdb`, `--pi-session-hash` allowlist, `--pi-limit`, `--pi-cursor`, `--pi-excluded-hashes`, `--run-id`, `--dry-run-select`를 제공한다. 그러나 `pending-only`, manifest digest binding, 정렬된 selector, scanned docs 상한은 아직 없다. 따라서 **G1은 부분 통과 상태이며 20세션 pilot을 시작할 수 없다.**

| 통제 | 요구 동작 | PR #507 상태 |
| --- | --- | --- |
| `allowlist` | 사전 검토된 manifest의 프로젝트, provider, 세션 참조, CouchDB source revision만 허용한다. manifest 밖 후보가 한 건이라도 나오면 전체 선택을 거부한다. | **부분 구현.** `--pi-session-hash` repeatable allowlist가 있으나 manifest digest binding은 없다. |
| `pending-only` | Pi 전용 checkpoint에서 미완료 또는 재시도 가능 상태만 선택한다. 이미 완료된 동일 source/window/version은 재처리하지 않는다. ingress의 `succeeded`는 Pi pending 판정으로 쓰지 않는다. | **미구현.** timeline currentness short-circuit은 있으나 CLI pending selector가 아니다. |
| `run-id` | 사람이 승인한 한 실행의 안정적인 식별자다. 동일 run-id는 동일 manifest digest·source snapshot·image·model/prompt/extractor version에만 재사용한다. 내용이 달라지면 거부하고 새 run-id를 요구한다. 재호출마다 자동 생성되는 임의 ID를 재시도용 run-id로 오인하지 않는다. | **부분 구현.** `--run-id`는 report label일 뿐 manifest digest 검증/재사용 거부가 없다. |
| `dry-run-select` | CouchDB와 checkpoint를 읽기만 한다. **lease 획득, checkpoint/PG 쓰기, Neo4j 연결·쓰기, 모델 호출을 하지 않는다.** 실제 selector로 선택 수와 제외 사유별 수, opaque session refs, source revision을 출력하고 선택 결과 digest를 만든다. | **부분 구현.** flag는 있고 1-candidate audit에서 `mutation_performed=false`를 확인했으나, 후보별 pipeline 호출이 남아 있어 no-model/no-write 테스트가 필요하다. |

`--pi-limit`/`--pi-cursor`/`--pi-excluded-hashes`를 allowlist나 dry-run으로 간주하지 않는다. G1이 `pending-only`, 정렬, scan bound, manifest digest까지 닫히기 전에는 20세션 pilot을 시작하지 않는다.

사전 승인 manifest는 `run-id`, 허용 project/provider, 정확한 세션 allowlist, source revision/hash, selector 버전, image digest/source SHA, 모델·prompt·extractor 버전, 예상 session/window/model-call 상한, 목표 DB fingerprint, backup ID, 승인자/시각을 묶는다. dry-run 결과 digest가 승인 manifest와 다르면 실행하지 않는다.

### Selector scan 비용과 barrier 보고

- `--pi-scan-limit N`은 scan window에 유지하는 후보 수 상한일 뿐 CouchDB transport/discovery 비용 상한이 아니다. selector는 호출마다 scoped store를 순회하므로 비용은 **O(store) transport per call**이다.
- 이유는 구현 한계가 아니라 leak protection 설계다. digest-normalized ordering은 source-side CouchDB index ordering과 order-incommensurable하므로, raw project/session을 공개 scan position에 쓰지 않으면서 source-side index로 정렬을 밀어넣을 수 없다.
- pilot scale에서는 이 비용을 감수할 수 있지만, 승인 manifest나 실행 보고서에서 scan-limit을 network/indexing 비용 상한으로 해석하지 않는다.
- 장기 방향은 application-side normalized-position index를 두는 안 또는 raw-order scanning을 받아들이고 출력 position만 encoded-only로 유지하는 안이다. 둘 다 leak protection, provenance, 운영 비용 tradeoff가 있으므로 selector 패치가 아니라 별도 설계 결정이 필요하다.
- 실행 보고에서 `scan_barrier=true`이면 healthy하게 완료된 세션 작업이 있을 때만 aggregate status는 `partial`이고, healthy work가 없으면 `failed`다. lease refusal(`already_running`)은 healthy work도 scan barrier도 아니므로 barrier 판정의 진전 근거로 쓰지 않는다. `no_work`는 barrier가 없는 terminal-only/empty page에만 사용한다.
- `--dry-run-select`는 pipeline을 실행하지 않으므로 barrier가 있을 때 선택 후보가 있으면 `partial`, 없으면 `failed`를 반환한다. dry-run의 `ok`/`partial`/`failed`/`no_work`는 실행 보고와 같은 exit-code 규칙을 따른다.
- barrier가 없고 선택 세션이 모두 lease-refused이면 aggregate status는 `already_running`이다. healthy 세션과 lease-refused 세션이 섞이면 `partial`이며, lease-refused 세션은 `eligible_snapshots`와 timeline projection 대상에 넣지 않는다. aggregate report의 `pi.session_counts`는 `healthy`/`lease_refused`/`failed`/`incomplete`를 분리해 보여 준다.

## 5. 실행 순서

### A. 사전 확인 — 읽기 전용

1. 구현 PR #507의 handoff·audit 이력과 실행할 release revision·image digest를 대조한다. 과거 감사 전용 audit head는 참고만 하며 pilot/write의 근거로 쓰지 않는다. 실행 전 최신 head와 실제 배포 image digest를 다시 확인한다. live CouchDB→Pi→PG/Neo4j 검증이 없으면 pilot/write 단계로 진행하지 않는다. 소스 테스트가 검증하지 않은 runtime image로 실행하지 않는다.
2. CouchDB selector가 정상/영구 격리/보류 상태를 구별하는지, pagination이 끝까지 진행되는지 확인한다. selector 전체 스캔은 제한된 페이지와 명시적 project·세션 범위를 써야 한다. `role_structure_missing` 건수와 원인은 private evidence에 별도로 기록한다.
3. graph-trigger replica 수를 올바른 Kubernetes context에서 읽기 전용으로 확인한다. Pi 백필 writer는 별도 one-shot Job/CLI여야 하며, production trigger replica를 변경하지 않는다.
4. model endpoint·계정의 현재 사용 한도, 요청 제한, 예상 호출 수 및 비용 여부를 확인한다. 비용 또는 현재 한도를 확인할 수 없으면 실행 승인을 받지 않는다.
5. 정상/영구 격리/보류 후보 수와 Pi checkpoint의 pending/completed 수를 별도로 집계한다. 서로 다른 수를 임의로 같다고 간주하지 않는다. session filter 지원 범위(`brain.resolve` vs `brain.query`), PiFact non-acceptance, `role_structure_missing` 제외가 승인 범위에 미치는 영향도 기록한다.

### B. dry-run-select와 승인

1. 승인 후보 20개를 **한 프로젝트**에서 고른다. 짧고 긴 세션, compaction/residual, tool evidence가 있는 세션 등 검증 계획이 요구하는 유형을 포함한다.
2. `--pi-session-hash` allowlist와 `--dry-run-select`는 현재 head에 있다. 승인 후보 20개의 hash를 allowlist로 고정하고 dry-run을 실행한다. selector가 정렬되지 않고 scanned docs 상한이 없으므로, 선택 집합이 allowlist와 정확히 일치하지 않거나 scanned가 승인 상한을 넘으면 실행하지 않는다. `--pi-limit`/`--pi-cursor`/`--pi-excluded-hashes`로 allowlist를 흉내내지 않는다.
3. dry-run 결과로 manifest의 정확한 20개와 일치하는지 확인한다. 19/21개, 다른 revision, 미승인 project, 누락 evidence, 또는 보류 후보가 섞이면 실행하지 않는다. `--run-id`는 아직 manifest digest를 검증하지 않으므로, 승인 기록에 manifest digest·source snapshot·image digest를 별도로 묶는다.
4. dry-run의 선택 결과 digest, 후보/보류/영구 제외 수, source snapshot 완전성, 모델 호출 상한, DB fingerprint를 승인 기록에 첨부한다. dry-run은 라이브 쓰기 승인이 아니다.
5. 첫 쓰기 전 PostgreSQL Pi checkpoint/durable extraction과 Neo4j 대상의 일관된 backup을 확보한다. 제한된 저장소에 두고 격리된 복원 시험을 통과시킨다. 공유 DB에 새로 들어온 다른 writer의 데이터를 잃을 수 있는 단순 backup restore는 rollback으로 승인하지 않는다.
6. production pilot은 별도의 명시적 승인 후에만 가능하다. 이 runbook과 구현 PR의 존재만으로는 승인되지 않는다.

### C. 20-session pilot

1. 한 번에 하나의 run과 한 개의 session을 처리한다. `run-id`와 manifest를 고정하고, pending-only 결과를 다시 검증한다.
2. 한 세션 안에서는 source ordinal/UTF-8 범위 순서를 지키고 compaction 경계를 합의된 window 규칙대로 처리한다. 모든 prompt·작업·응답 turn과 관련 tool evidence가 대상 또는 검증된 근거로 빠짐없이 반영되어야 한다. pilot allowlist에 포함된 세션이 `role_structure_missing`으로 빠지면 즉시 중단하고, 누락 사유·영향을 기록한다.
3. 각 window는 추출 결과 공개 안전성 검사 → 정확한 evidence range/hash 검증 → PG durable extraction/commit → Neo4j stage/promote 순서로 처리한다. PG commit 전 cursor를 전진시키지 않는다.
4. 첫 실패에서 run을 멈추고 부분 성공을 보고한다. 별도의 승인 없이 나머지 20개를 계속 처리하지 않는다. 미완료 항목은 pending 상태로 남기고, 원인 분류 후 동일 manifest로 재개하거나 수정된 manifest에 새 run-id를 사용한다.
5. pilot data가 사용자 조회에 보이지 않도록, 격리된 Neo4j 대상 또는 검증된 project/read feature gate를 먼저 마련한다. Pi 조회 노출은 `LLM_BRAIN_PI_GRAPH_ENABLED`(kill-switch)와 `LLM_BRAIN_PI_GRAPH_PROJECTS`(exact 쉼표 구분 allowlist, wildcard `*`/`?`/`[]` 금지, 미설정·빈 값 시 전면 거부)의 AND 조건으로 제어하며, `PiNeo4jGraphMemoryAdapter`와 `PiNeo4jStore`(`query_fact_candidates`/`query_event_candidates`) 양쪽 경계에서 PG version registry snapshot 및 `registry_epoch` 재검증과 함께 deny-by-default로 강제한다. `LLM_BRAIN_PI_GRAPH_PROJECTS`에 포함되지 않은 project에 대해서는 `brain.resolve`가 Pi lane을 차단하고 기존 비-Episodic/deterministic 경로로 폴백한다. PiFact 단독 결과는 `role`/`action_kind`/`call_ref`/`outcome`을 노출하지 않으므로, pilot 검증은 timeline event lane을 포함하고 PiFact 단독 결과를 prompt/work/response 구분 PASS로 쓰지 않는다.

### D. pilot 이후 프로젝트별 확장

1. live CouchDB/PG/Neo4j 검증 PASS 전에는 이 단계로 넘어가지 않는다. 20개 pilot의 source 커버리지, evidence 정확도, 실제 검색 품질, idempotency/restart/DB 오류 복구, 비용·속도·무누출 결과를 검증 담당이 통과시키고, session filter live 경계, PiFact non-acceptance, `role_structure_missing` 제외, selector 결정성이 해소 또는 명시 waiver되어야 한다. fixture 16/16와 5-session read-only audit은 이 gate를 대체하지 않는다.
2. 운영자 승인을 다시 받고 첫 pilot project의 잔여 정상 세션을 20개 이하의 run으로 나누어 확장한다. 각 run은 새 run-id와 새 dry-run digest를 가진다.
3. 해당 project에서 eligible 정상 세션이 전부 반영되고 보류 사유가 설명될 때 다음 project의 20-session canary로 이동한다. project/provider 범위를 함께 합치지 않는다.
4. 각 project의 canary 통과 후 그 project의 나머지를 20개 이하의 bounded run으로 처리한다. 프로젝트 간 진행은 직전 project의 checkpoint, 실패, 보류, 커버리지 및 read-path 결과를 닫은 뒤에만 한다.
5. 모든 정상 세션이 목표다. 20-session pilot 또는 첫 project만 통과한 상태를 전체 완료로 보고하지 않는다.

## 6. Batch, 속도 제한 및 재시도

- 기본 동시성은 **전체 run 1개, session 1개, model RPC 1개**다. pilot/확장 한 run의 상한은 20 sessions다.
- 모델 호출은 window 단위로 직렬 실행한다. 초기 상한은 분당 최대 6 RPC(최소 10초 간격)로 두되, 실제 적용값은 현재 provider 제한 중 더 낮은 값으로 설정한다. provider 한도·비용·요청량을 확인하지 못하면 시작하지 않는다. 20 sessions는 모델 호출 20회를 의미하지 않으므로 dry-run에서 window와 최대 RPC 수를 산출해야 한다.
- `429`는 `Retry-After`를 우선하고, 승인된 전체 시간 제한을 넘으면 멈춘다. 연결 reset/일시적 `5xx`는 최초 1회 포함 최대 3회 시도, 지수 backoff 및 jitter로 제한한다. 인증·권한·schema·redaction·source hash·evidence 오류는 즉시 영구 실패/보류 처리하며 반복하지 않는다.
- `DatabaseError`는 원인과 트랜잭션 경계를 먼저 분류한다. commit 여부가 불명확하면 `mutation_unknown`으로 멈추고 PG checkpoint와 Neo4j operation을 읽어 확인한다. 상태 확인 전 동일 세션을 무조건 재실행하지 않는다.
- PG durable extraction은 완료됐으나 Neo4j promote가 실패한 경우에는 저장된 동일 extraction을 재사용해 promote를 재개한다. 모델을 다시 호출하지 않는다.
- 동일 source window와 extractor/prompt version의 재시도는 기존 operation을 재사용해야 한다. source revision 또는 추출 계약이 달라진 재처리는 새 manifest/run-id로 분리하고 이전 결과를 덮어쓰지 않는다.
- 중복 방지는 PG의 lease/checkpoint와 안정 operation/window identity, Neo4j `MERGE`가 같은 계약을 따르는지로 입증한다. 단순 완료 count나 같은 run 이름만으로 중복 방지를 주장하지 않는다.

### Pi 데드레터 자동 재처리 (계약)

- 대상: `retry_later` 격리 세션의 영속 원장(`DeadLetterLedger`, 상태 `quarantined|exhausted|resolved`). 원장은 `--pi-dead-letter-file <path>`로 명시한 경로에만 기록한다. **기본값은 빈 값(원장 비활성)** 이며, 기본 영속 경로는 코드에 없다. 운영 보관 위치(호스트 경로, 백업, 보존 기간)는 **별도 운영 결정 사항**이며 이 계약은 그 위치를 정하지 않는다. 원장 파일은 private ops artifact로 취급하고 보고서·로그에 경로·해시를 출력하지 않는다(건수만 출력).
- 자동 재처리는 기본 off다. 스케줄 실행에 `--pi-dead-letter-auto`를 명시한 경우에만, 실행 시작 시 eligible(`quarantined`이고 시도 상한 미만) 항목을 `--pi-dead-letter-auto-max-items`(기본 10, 범위 1–100) 상한 내에서 자동 재처리한다. eligible이 있으면 해당 실행은 원장 전용 실행이 되고 cursor는 전진하지 않으며, 없으면 평소 cursor scan으로 진행한다. `--pi-dead-letter-file` 없는 `--pi-dead-letter-auto`는 거부(fail-closed)하고, `--dry-run-select`와 명시 allowlist에서는 자동 재처리를 하지 않는다.
- 상한은 이중이다: 한 실행에서 시도하는 항목 수(`--pi-dead-letter-auto-max-items`)와 항목별 전체 시도 횟수(`--pi-dead-letter-max-attempts`, 기본 3, 범위 1–10). 시도 1회마다 원장 attempt가 정확히 1 증가하고, 상한에 도달한 `exhausted` 항목은 이후 어떤 실행에서도 재시도하지 않는다.
- 승격 규칙: feed에서 후보가 회복돼도 원장은 `resolved`가 되지 않는다. 실제 그래프 촉진(graph promotion)이 파이프라인에서 확인될 때만(`mark_graph_promoted`) 해소되며, `retry_later` 결과는 성공으로 집계하지 않고 항상 미완료로 남는다.
- 소진 알림: 항목이 새로 `exhausted`가 되면 원장 저장 후 기계 판독 가능한 로그 1줄(`pi_dead_letter_exhausted` 이벤트: 상태·건수·사유 코드별 건수만, 해시 없음)을 남기고, 실행 요약에 `dead_letter_exhausted` 총건수와 이번 실행의 `dead_letter.newly_exhausted`를 노출한다. webhook/명령 훅은 라이브러리 훅(`dead_letter_exhausted_hook`)으로만 제공하며 CLI 기본값은 로그 이벤트만이다. `--dry-run-select`에서는 이벤트를 발행하지 않는다.
- 손상된 원장 파일(JSON 손상, 잘못된 entry/해시, 중복 항목, schema 불일치)은 fail-closed로 실행을 중단한다. 원장을 비우거나 재생성해 우회하지 않는다.

## 7. Monitoring 및 수용 기준

### 실행 중 확인

- Run별: 선택/보류/영구 제외 수, 선택 digest, source revision, session/window 진행, model RPC 수·지연·rate limit, PG commit/pending, Neo4j staged/promoted, 재시도, 실패 reason code, dead-letter 수.
- 원천별: 정상 세션 분모와 Pi 처리 완료/보류/실패 수. `graph_projection_outbox.completed`, Graphiti/legacy Episodic 개수는 커버리지로 쓰지 않는다.
- 그래프별: PiOperation 상태, PiFact 현재성/충돌, PiSupport 유효·disputed 상태 및 source link. 필요 시 PG와 Neo4j 수를 동일한 project/session/window/version 기준으로 대조한다.
- Timeline/query별: PiEvent role 분포(`prompt`/`work`/`response`), `action_kind`, `tool_name`, `outcome`, `call_ref` 유무. PiFact 응답만으로 role/outcome을 추론하지 않는다. session/provider/time filter 지원 여부와 unsupported 반환을 확인한다.
- 선택/보류별: `role_structure_missing` 등 제외 사유별 건수와 원인. pilot allowlist에 포함된 세션이 사유 집계 없이 누락되면 실패다.
- 서비스별: 실제 `brain.resolve`/recall의 project·session·provider·시간·`as_of` 범위, 응답 provenance, evidence 유효성 및 응답 시간. health/readiness만으로 검색 성공을 선언하지 않는다.
- 개인정보: 로그·보고서에 원문, 인용문, tool 출력, 경로, credential이 없는지 확인한다. 결과는 허용된 opaque references와 집계만 남긴다.

### 각 pilot/확장 batch의 PASS

- allowlist와 실제 선택 결과가 정확히 일치하고, 미분류·영구 제외·보류 이유가 손실 없이 구분된다.
- 모든 대상 원천 범위가 완전하고 잘리지 않았으며, prompt/work/response와 tool evidence의 호출-결과 연결이 쿼리 정답과 맞는다.
- PiSupport의 근거 위치/해시가 원천 범위와 일치한다. 응답 근거가 없거나 검증 실패한 fact가 조회에 노출되지 않는다.
- 재실행, 중단 후 재개, 동시 실행 거부 및 PG commit 후 Neo4j 실패를 포함한 idempotency/복구 테스트가 통과한다.
- `DatabaseError`가 설명되지 않은 채 남지 않고, model 호출·비용·rate limit이 계획 상한 이내다.
- 실제 `brain.resolve`가 요구한 자연어 질의와 project/session/provider/time/`as_of` 조건을 만족한다. legacy Episodic을 decoy로 둔 검사에서도 그 결과를 읽거나 fallback으로 사용하지 않는다.
- live CouchDB→Pi→PG/Neo4j end-to-end 검증이 **pilot과 cutover에 실제로 쓸 정확한 release revision과 image digest**에서 PASS한다. 과거 audit head(예: 특정 감사 전용 revision)에서의 검증만으로는 부족하며, audit head에서 사용한 revision/image와 pilot/cutover revision/image가 다르면 PASS로 간주하지 않는다. resolver/brain.query fixture PASS만으로는 부족하다.
- PR 문서의 resolver 16/16, brain.query 16/16과 gap 4/4를 독립 실행으로 재확인한다. 문서 수치를 live PASS로 승격하지 않는다.
- `brain.resolve`와 `brain.query` 각각에서 session filter가 동작하거나, 미지원 경로는 explicit unsupported로 반환하고 결과를 섞지 않는다.
- prompt/work/response·`action_kind`·`outcome` 질의는 timeline event lane에서 검증한다. 현재 timeline work event는 `call_ref`를 노출하지만 PiFact는 이 필드를 의도적으로 갖지 않는다. PiFact 단독 결과로 prompt/work/response 구분을 PASS하지 않는다.
- `role_structure_missing` 세션은 사유별로 집계되고, 처리 완료나 커버리지 분자로 계산되지 않는다.
- 커버리지·운영 수용을 구현 revision, 테스트 revision, image digest 및 결과와 함께 기록한다. fixture 16/16(양 backend), live audit, live PASS를 각각 별도 증거로 기록하며 synthetic PASS만으로는 live CouchDB→Pi 준비 PASS를 주지 않는다.

## 8. Cutover와 rollback

### Cutover gate

1. **pilot/cutover에 실제로 쓸 release revision과 image digest 그대로** 수행한 live CouchDB→Pi→PG/Neo4j 검증 PASS와 known limitation(session filter live 경계, PiFact non-acceptance, `role_structure_missing`)의 해소 또는 명시 waiver를 확인한다. 더 오래된 audit head revision/image에서의 검증은 이 gate를 충족하지 못한다. 승인 기록에는 정확한 revision SHA와 image digest를 함께 남긴다.
2. 모든 해당 project의 정상 세션 coverage와 미완료/보류 사유를 대조한다.
3. 프로젝트별 query acceptance와 evidence/provenance 검증을 통과한다.
4. Pi read path가 legacy Episodic을 절대 조회하지 않는지 확인한다.
5. 새 Pi 결과를 project 단위로 노출하는 읽기 gate(`LLM_BRAIN_PI_GRAPH_ENABLED=true` AND `LLM_BRAIN_PI_GRAPH_PROJECTS`)와 즉시 끌 수 있는 방법을 읽기 전용 설정 확인으로 검증한다. 프로젝트별 활성화는 (a) 모든 Pi writer fencing 및 backup/restore 리허설 완료, (b) `pi-version-migrate --audit-ddl` 중복/NULL 감사 통과 후 `--apply-ddl`로 10개 composite `UNIQUENESS` constraint(`PI_IDENTITY_CONSTRAINT_SPECS`) 생성 및 `ONLINE` 확인, (c) 해당 project의 verified backfill 및 PG registry publication 완료, (d) `LLM_BRAIN_PI_GRAPH_PROJECTS`에 정확한 bare project key(예: `neurons`, `project:` 접두사 금지) 추가, (e) 위 3번의 `brain.resolve` 수용 검증 통과 순서로만 진행한다.
6. 변경 전 승인에는 정확한 revision/image, 영향 project, backup ID, rollback 경로와 사용자 노출 영향을 명시한다. 현재 이 변경은 금지되어 있다.

### 중단·rollback 순서

1. 모델 호출과 추가 backfill을 멈춘다. graph-trigger replicas는 0으로 유지한다.
2. run을 `stopped/partial`로 표시하고 마지막으로 확인된 manifest, checkpoint cursor, committed/promoted windows와 불명 상태를 보존한다. checkpoint를 초기화하거나 파일·노드를 일괄 삭제하지 않는다.
3. 아직 조회 cutover 전이면 `LLM_BRAIN_PI_GRAPH_PROJECTS=""` 또는 `LLM_BRAIN_PI_GRAPH_ENABLED=false`로 Pi 결과 노출을 계속 막는다. 재시도는 PG/Neo4j 상태를 먼저 읽고 안정 operation으로 복구한다.
4. cutover 후 문제가 나면 **즉시 노출 rollback**으로 `LLM_BRAIN_PI_GRAPH_PROJECTS`에서 해당 project를 제거(또는 빈 값/`LLM_BRAIN_PI_GRAPH_ENABLED=false` 설정)해 배포·데이터 변경 없이 deny-by-default를 재활성화하고 **검증된 비-Episodic 기존 조회 경로**로 되돌린다. 코드 롤백이 필요할 때는 롤백 전에 반드시 `LLM_BRAIN_PI_GRAPH_ENABLED=false`를 적용하고 실제 Pi 조회가 차단됨을 확인한 뒤 롤백한다. 빈 allowlist만으로는 부족하다. gate 도입 이전 코드는 `LLM_BRAIN_PI_GRAPH_PROJECTS`를 읽지 않아(현행 `runtime_graph.py`에서만 읽음) allowlist를 비워도 `LLM_BRAIN_PI_GRAPH_ENABLED=true`이면 전 project에 Pi adapter가 선택된다. 그런 경로가 없으면 Pi 의미 검색을 unavailable로 표시하고 추정 답을 내지 않는다.
5. DDL rollback이 필요하면 모든 writer를 fence한 상태에서 10개 composite constraint(`pi_event_identity`, `pi_session_identity`, `pi_entity_identity`, `pi_fact_identity`, `pi_support_identity`, `pi_operation_identity`, `pi_event_fence_identity`, `pi_timeline_fence_identity`, `pi_support_fence_identity`, `pi_operation_fence_identity`)를 역순으로 `DROP CONSTRAINT`하고 `identity_schema_inventory()` fingerprint가 사전 기준선으로 복귀했는지 확인한다. 단, v1/v2 중복 논리 ID가 이미 공존하면 구 `(project, fact_id)` 제약을 재성립시키기 위해 노드를 삭제하지 않는다.
6. 공유 Neo4j 전체를 pre-run backup으로 복원하지 않는다. 동시 writer의 새 데이터를 잃을 수 있다. Pi 전용 공간의 run-owned 데이터만 정리할 수 있는 소유권·참조 검증(`pi_version_migration` strip 경로 등)과 별도 승인이 확인될 때만 삭제한다. 그렇지 않으면 읽기만 차단하고 데이터를 격리 보존한다.
7. restore가 불가피하면 모든 writer를 동결하고 정확한 target fingerprint 및 복원 시점의 손실 범위를 확인한 별도 승인 절차로 수행한다. 현재 턴에서 restore/삭제는 실행하지 않는다.

## 9. 승인 Gate 및 즉시 중단 조건

### Gate

- **G0 — live read path**: 실행할 release revision·image로 read-only 확인하며, PASS/FAIL은 private evidence로만 선언한다. scoped repair/import를 사용하지 않았는지도 함께 기록한다. 재실행 절차는 §12의 G0 재실행 절차를 따른다.
- **G1 — PG promotion/commit**: 별도 gate다. PG write 경로와 commit receipt 검증이 필요하며, transcript/Pi authority 상태는 private evidence로 확인한다.
- **G2 — Neo4j promotion**: 별도 gate다. `provider`/`source_hash` backfill과 timeline(`PiSession`/`PiEvent`) promotion 필요 여부를 private evidence로 확인한다.
- **G3 — 20-session pilot 승인**: **PENDING.** allowlist/selector/scan bound/pending-only/manifest binding을 고정하고 별도 승인을 받아야 한다.
- **G4 — production cutover**: **PENDING.** PG/Neo4j promotion, pilot, backup/rollback rehearsal, read gate를 모두 통과한 뒤 별도 승인한다.

의존성: **G0(read PASS) → G1/G2(promotion) → G3(pilot) → G4(cutover)**. read path PASS만으로 promotion이나 pilot을 승인하지 않는다. 각 gate의 현재 판정은 본 문서에 고정하지 않고 실행 시점 private evidence에서 읽는다.

승인 요청은 한 번의 변경 패키지에 대상·효과·비용/다운타임·데이터 영향·backup/restore·정확한 명령/manifest·중단 기준·사후 확인을 포함한다. 승인 범위가 달라지면 다시 승인받는다.

### 중단 조건

- 선택 집합이 allowlist/dry-run digest와 불일치하거나 source revision이 실행 중 변경됨.
- source completeness, redaction, tool evidence association 또는 evidence hash 검증 실패.
- 어떤 대상 데이터가 legacy Episodic에서 유입되거나 fallback 됨.
- 예상치 못한 project/provider, 동시 writer/lease 충돌, unexplained `DatabaseError`, commit outcome 불명.
- model 비용·quota·속도 상한 초과, 비밀/원문 로그 노출, graph 결과가 검증 전 사용자에게 보임.
- backup 복원 시험 실패, Pi run-owned 데이터와 기존 그래프 데이터의 삭제 경계를 증명하지 못함.
- session filter 지원 범위가 명시되지 않거나 조용히 무시되거나, PiFact 단독 결과를 prompt/work/response·outcome PASS로 보고함.
- `role_structure_missing` 세션이 사유 집계 없이 누락되거나 처리 완료/커버리지로 계산됨.
- live CouchDB→Pi→PG/Neo4j 검증 없이 fixture 16/16, 5-session read-only audit, allowlist/dry-run 존재만으로 pilot/확장을 승인함.
- Kubernetes context/target/image digest를 특정하지 못함. 이 경우 live mutation은 진행하지 않는다.

## 10. 현재 남은 Blocker

1. **PG promotion/commit (별도 gate).** PG write 경로와 commit receipt 검증이 필요하다. transcript/Pi authority 상태와 project 분포는 private evidence로 확인한다.
2. **Neo4j promotion (별도 gate).** `PiOperation`의 `provider`/`source_hash` 유무와 `PiSession`/`PiEvent` 승격 상태를 실행 전 확인한다. schema가 구형이면 backfill/re-promotion이 필요하다.
3. **20-session pilot 승인.** selector 정렬, scanned docs 상한, `pending-only`, manifest digest binding을 고정하고 별도 승인을 받아야 한다. `role_structure_missing`·`source_locator_missing` 등 사유별 집계는 pilot scope 결정에 영향을 주며 private evidence에만 둔다.
4. **Bundle/work evidence scope.** v2 source work event read path와 bundle 존재 여부를 실행 시점 private evidence로 선언한다. `source_locator_private_spool_only`처럼 원본 locator가 없는 세션은 곧바로 복구 불가로 분류하지 않는다. 이 상태는 검증된 locator가 없다는 뜻이지 원본이 없다는 증거는 아니므로, 원본과 검증 가능한 후보를 먼저 확인한 뒤 복구 경로가 없을 때만 복구 불가로 분류한다. scoped repair/import와 scoped bundle 실험은 별도 승인 없이 하지 않는다.
5. **PG transcript projection.** projection 활성화 여부는 실행 전 최신 evidence로 확인한다. 꺼져 있으면 켜는 데 production change 승인이 필요하다.
6. **Promotion 격리/backup.** PG test DB는 Pi schema 초기화 승인이 필요하고, Neo4j는 단일 DB라 별도 instance/namespace 없이는 격리할 수 없다. PG/Neo4j promotion 전 backup/restore rehearsal이 필요하다.
7. **Runtime deployment.** deployment lane과 replica 구성은 본문에 복제하지 않고 실행 전 읽기 전용으로 확인한다. CLI read-only 경로의 PASS를 deployment lane 교체 근거로 쓰지 않는다.

## 11. 실행 증거 기록 양식

각 run은 제한된 private evidence 저장소에 아래 항목을 남긴다. 보고서에는 개인 식별자나 source body를 복사하지 않는다.

- run-id, manifest digest, 승인 기록 참조, code SHA, image digest
- 구현 PR number/head SHA, fixture 16/16(resolver+brain.query), CI run `47004129507` PASS, live audit 결과, live CouchDB→Pi→PG/Neo4j 검증 결과를 별도 항목으로 기록
- project/provider 범위, selector/allowlist version, dry-run digest, 후보·선택·보류·영구 제외 집계, `role_structure_missing` 건수
- backup IDs와 isolated restore 결과, target fingerprint
- 처리/실패/중복/재사용/보류 window 집계, model RPC·지연·rate-limit 집계
- PG checkpoint 및 Neo4j operation 상태, 원천-graph coverage 및 evidence QA 결과
- query lane(PiFact/PiTimelineEvent), session/provider/time filter 지원/unsupported 결과, timeline `role`/`action_kind`/`outcome`/`call_ref` 및 PiFact non-acceptance 확인
- 시작/종료 시각, 중단 사유, rollback/cutover 상태와 다음 승인 gate

## 12. Live read-only audit (2026-12-03)

이 절은 **읽기 전용** audit 절차만 유지한다. 과거 audit의 실행 결과(건수·상태·점검값)는 본 문서에 두지 않고 `neurons-ops` 또는 private evidence에 둔다. pilot/release 전에는 pilot/cutover에 쓸 정확한 revision과 image digest로 절차를 재실행한다. CouchDB/PG/Neo4j에 쓰지 않고 모델을 호출하지 않는다. secret 값은 출력하지 않으며, 아래 명령은 운영자 private 환경에서만 실행한다.

### 12.1 접근 명령

포트는 터널마다 별도 터미널에서 띄우거나 백그라운드로 실행한다. 한 터미널에서 순차로 실행하면 첫 포워드가 foreground를 점유해 나머지 터널과 이후 명령이 시작되지 않는다.

```bash
# 터미널 1/2/3을 각각 쓰거나, 한 셸에서 백그라운드로 띄운다.
kubectl -n neurons port-forward svc/neurons-couchdb 15984:5984 &
echo $! > /tmp/pf-couchdb.pid
kubectl -n neurons port-forward svc/neurons-ledger-postgres 15433:5432 &
echo $! > /tmp/pf-postgres.pid
kubectl -n neurons port-forward svc/neurons-neo4j 17688:7687 &
echo $! > /tmp/pf-neo4j.pid

# 자격증명을 읽기·전송하기 전에 각 터널의 생존과 리스너 소유권을 확인한다.
# 하나라도 확인되지 않으면 남은 터널을 종료하고 audit를 중단한다.
# (다른 포트를 쓰는 것은 이 확인을 대체하지 않는다.)
check_tunnel() {
  _pid_file="$1"; _port="$2"; _pid="$(cat "$_pid_file")"
  for _try in 1 2 3 4 5; do
    kill -0 "$_pid" 2>/dev/null || return 1
    [ "$(lsof -nP -iTCP:"$_port" -sTCP:LISTEN -t 2>/dev/null)" = "$_pid" ] && return 0
    sleep 1
  done
  return 1
}
if ! check_tunnel /tmp/pf-couchdb.pid 15984 \
  || ! check_tunnel /tmp/pf-postgres.pid 15433 \
  || ! check_tunnel /tmp/pf-neo4j.pid 17688; then
  echo "tunnel check failed; stopping audit" >&2
  kill "$(cat /tmp/pf-couchdb.pid)" "$(cat /tmp/pf-postgres.pid)" "$(cat /tmp/pf-neo4j.pid)" 2>/dev/null
  exit 1
fi

set +x
COUCH_DB=$(kubectl -n neurons get secret <runtime-secret> -o jsonpath='{.data.COUCHDB_DB}' | base64 --decode)
COUCH_USER=$(kubectl -n neurons get secret <stateful-auth-secret> -o jsonpath='{.data.COUCHDB_USER}' | base64 --decode)
COUCH_PASS=$(kubectl -n neurons get secret <stateful-auth-secret> -o jsonpath='{.data.COUCHDB_PASSWORD}' | base64 --decode)
PG_USER=$(kubectl -n neurons get secret <stateful-auth-secret> -o jsonpath='{.data.POSTGRES_USER}' | base64 --decode)
PG_PASS=$(kubectl -n neurons get secret <stateful-auth-secret> -o jsonpath='{.data.POSTGRES_PASSWORD}' | base64 --decode)
NEO_USER=$(kubectl -n neurons get secret <stateful-auth-secret> -o jsonpath='{.data.LLM_BRAIN_NEO4J_USER}' | base64 --decode)
NEO_PASS=$(kubectl -n neurons get secret <stateful-auth-secret> -o jsonpath='{.data.LLM_BRAIN_NEO4J_PASSWORD}' | base64 --decode)
# 자격증명을 argv에 넣지 않는다. CouchDB는 curl config를 stdin으로 전달한다.
# (config 값에 `"`·`\`·개행이 포함된 자격증명이면 이 방식을 중단하고 대체 수단을 쓴다.)
printf 'user = "%s:%s"\n' "$COUCH_USER" "$COUCH_PASS" \
  | curl -s -K - "http://127.0.0.1:15984/$COUCH_DB" \
  | jq '{doc_count,doc_del_count}'

PGPASSWORD="$PG_PASS" psql -h 127.0.0.1 -p 15433 -U "$PG_USER" \
  -d neuron_ledger -c '\dt pi_*'
# Neo4j 비밀번호는 `-p` 인자로 주지 않는다. 공식 cypher-shell은 환경변수
# NEO4J_PASSWORD를 지원하므로 argv에 비밀번호가 남지 않는다.
NEO4J_PASSWORD="$NEO_PASS" cypher-shell -a bolt://127.0.0.1:17688 -u "$NEO_USER" \
  'SHOW DATABASES;'

# 터널 정리는 여기서 실행하지 않는다. 아래 G0 재실행 절차가 같은 터널(15984 등)과
# 셸 변수를 재사용하므로, 정리는 G0 절차 완료 후 "터널 정리"에서 실행한다.
```

별도 터미널에서 foreground로 띄운 터널은 각 터미널에서 `Ctrl-C`로 종료한다. 백그라운드 PID 파일을 쓰지 않았다면 `kill %1 %2 %3` 또는 해당 `kubectl port-forward` 프로세스를 종료하고, audit 종료 후 포트 리스너가 남지 않았는지 확인한다.

`set -x`, `env`, `echo "$COUCH_PASS"`, secret YAML 출력은 금지한다. 포트가 이미 사용 중이면 다른 local port를 쓸 수 있지만, 어느 경우든 위 터널 확인(PID 생존·리스너 소유권)을 먼저 통과해야 하며 대체 포트 사용이 그 확인을 대신하지 않는다. audit 결과에는 원문, 전체 session hash, document id, URL, credential을 남기지 않는다.

### G0 재실행 절차 (실행할 release revision·image 기준)

§9 G0는 아래 순서로 재실행한다. 이 절차는 쓰기(CouchDB/PG/Neo4j)와 모델 호출을 하지 않으며, secret 값을 출력하지 않는다.

1. 실행할 release revision SHA와 image digest를 private evidence에 고정한다. §12.1 터널 확인을 통과한 뒤에만 아래 점검을 진행하고, revision·image가 바뀌면 §12 전체를 처음부터 다시 확인한다.
2. 연결성만으로 G0 PASS를 선언하지 않는다. §12.1의 CouchDB 문서 수, `pi_*` 테이블 목록, Neo4j DB 목록은 연결 확인일 뿐, snapshot→window→query 증거가 아니다.
3. snapshot/selection은 실제 읽기 전용 명령으로 확인한다 (`neuron-knowledge couchdb-graph-project`, `--dry-run-select`는 lease 획득·checkpoint/PG 쓰기·Neo4j 연결/쓰기·모델 호출을 하지 않고 `mutation_performed=false` 보고서를 낸다).

   ```bash
   COUCHDB_PASSWORD="$COUCH_PASS" neuron-knowledge couchdb-graph-project \
     --ledger <private-ledger-path> \
     --pi-couchdb --dry-run-select \
     --couchdb-url http://127.0.0.1:15984 --couchdb-db "$COUCH_DB" \
     --couchdb-user "$COUCH_USER" \
     --project <approved-project> --provider <approved-provider> \
     --pi-limit <bounded-limit> --pi-scan-limit <bounded-scan-limit> \
     --run-id <approved-run-id>
   ```

   승인된 project·provider 범위를 명시하고 상한을 승인값으로 고정한다(범위를 넓히려고 값을 생략하지 않는다). 보고서에서 `dry_run=true`, `mutation_performed=false`, `status`, `selection.selection_digest`, `selection.exclusion_reasons`를 확인하고, 출력 전체는 private evidence에만 저장한다(본문·전체 session hash·credential을 남기지 않는다).
4. window→query는 위 명령만으로 선언하지 않는다. 현재 head에는 pipeline 실행 없이 window→query 증거를 출력하는 독립 읽기 전용 CLI가 없으므로, window 수·gaps·`stream_complete` 상태와 `brain.resolve`/`brain.query` 검증 결과는 §12.2 표 기준으로 `neurons-ops`의 private 절차를 같은 release revision·image로 재실행해 private evidence에 기록한다. 그 private 절차를 같은 revision·image로 재실행할 수 없으면 G0는 PASS가 아니라 PENDING으로 남기고, 연결성·dry-run 결과만으로 PASS를 선언하지 않는다.

#### 터널 정리 (G0 재실행 절차 완료 후)

§12.1에서 백그라운드로 띄운 터널은 위 G0 재실행 절차(4번 항목)까지 모두 마친 뒤에만 종료한다. G0 전에 종료하면 `127.0.0.1:15984` 터널이 끊겨 G0 3번의 `couchdb-graph-project`가 연결할 수 없다.

```bash
# 정리: 백그라운드로 띄운 터널을 종료한다. (G0 재실행 절차 완료 후에만 실행)
kill "$(cat /tmp/pf-couchdb.pid)" "$(cat /tmp/pf-postgres.pid)" "$(cat /tmp/pf-neo4j.pid)"
```

audit와 G0를 모두 마친 뒤 포트 리스너(15984·15433·17688)가 남지 않았는지 확인한다.

### 12.2 결과 기록 원칙

과거 실행 결과는 이 문서에 표로 고정하지 않는다. 재실행 시 아래 항목을 운영자 private evidence에 기록하고, 본 문서에는 판정 기준만 둔다.

| 항목 | private evidence에 기록할 것 | 판정 기준 |
| --- | --- | --- |
| CouchDB 접근 | 읽기 전용 접근 성공 여부, 사유별 제외 집계 | 원문·전체 session hash·document id·URL 없이 집계만 기록 |
| 선택 determinism | 정렬 적용 여부와 순서 불일치 집계 | 정렬·scan bound가 없으면 pilot gate FAIL |
| snapshot/window | window 생성 수, gaps, `stream_complete` 등 상태 코드 | 구조가 맞는 세션의 read path가 snapshot→window까지 동작하는지 private evidence로 선언 |
| PG | Pi checkpoint/operation 상태 코드 | promotion은 별도 gate 승인 후에만 실행 |
| Neo4j | PiOperation/PiFact/PiSupport·timeline 승격 상태 코드 | timeline 미승격이면 promotion gate를 PASS로 선언하지 않는다 |
| runtime/deployment | 상태 코드와 에러 코드 | `DatabaseError` 등 반복 에러는 원인과 함께 private evidence에 기록 |

구조가 맞는 세션의 read path가 snapshot→window까지 동작하는지는 실행 시점 private evidence로 선언한다. work evidence 없이 선택되는 세션이 있으면 default selection 정책(prompt/response-only 허용 여부)을 별도 결정으로 기록한다. 남은 문제는 구조 정규화와 선택 결정성, work evidence 정책이다.

### 12.3 `role_structure_missing` 원인 범주

원문은 출력하지 않고 chunk 구조만으로 분류한다. 세부 원인별 건수와 provider·status 분포는 live 집계이므로 `neurons-ops`/private evidence에만 둔다. 이 문서에는 원인 범주와 처리 원칙만 둔다.

| 세부 원인 범주 | 형식 | 처리 원칙 |
| --- | --- | --- |
| `split_header_metadata_before_blank` | Codex split chunk: `turn_start_index` 뒤 `turn_part_index`/`turn_part_count`/`char_start`/`char_end`가 오고 그 뒤 blank/role이 온다. | header block 전체를 소비하는 parser로 처리한다. |
| `header_separator_mismatch_other` | Hermes full-document chunk: YAML frontmatter, `turn_char_start`/`turn_char_end` 등 다른 header. | full-document 감지/rechunk 또는 adapter가 필요하다. |
| `missing_role_marker_after_header` | Antigravity chunk: header blank 뒤 `<session_metadata>` block. | leading metadata block 처리가 필요하다. |
| `empty_turn_text` | role marker 인접 또는 빈 text. | gap 처리/구조 규칙이 필요하다. |
| `ok` | canonical 구조 | 변경 없음 |

남은 shape는 Hermes/Antigravity full-document, `system_observed` boundary, role-less body, empty turn 계열이다. role을 추측하지 않는다.

`source_locator_missing`은 별도 문제다. `source_hash`는 있지만 `source_locator_hash`가 없는 세션은 locator를 복원/re-import하거나, 명시적 waiver 없이 조용히 제외하지 않는다. 건수와 분포는 private evidence에만 기록한다.

### 12.4 OMP-Impl 전달용 재처리안

1. **남은 구조 failure 수정 (최우선).** `system_observed` block 경계를 명시적으로 파싱하고, full-document/provider layout은 rechunk/adapter로 분리한다. role을 추측하지 않는다.
2. **Selection 정렬 보장.** `iter_by_type`의 `_find`에 `sort: [{"project":"asc"},{"session_id_hash":"asc"}]`를 추가하거나 정렬된 index를 강제한다. 정렬 없이 cursor 비교를 하면 유효 세션을 건너뛴다.
3. **Bounded scan/manifest binding.** allowlist는 `--pi-session-hash`로 추가됐다. 이제 `limit`과 별도 scanned docs 상한, manifest digest binding, run-id 재사용 거부를 추가한다. 상한 없는 스캔은 대형 corpus에서 위험하다.
4. **Reason code 세분화.** `no_dialogue_turns`/`no_user_turn`/`tool_evidence_missing`은 추가됐다. 남은 `split_header_metadata`, `unsupported_full_document`, `leading_metadata_block`, `empty_turn_text`를 분리해 운영자가 재처리 대상을 선택할 수 있게 한다.
5. **dry-run no-write test.** 후보별 pipeline 호출을 제거하거나 no-model/no-PG/no-Neo4j test로 고정한다. `next_cursor`가 project+session hash의 reversible base64임을 로그 정책에 반영한다.
6. **Hermes/Antigravity 정규화.** Hermes full-document는 canonical chunk로 재생성하거나 provider adapter에서 turn을 추출한다. Antigravity는 leading `<session_metadata>` block을 건너뛴다. role을 추측하지 않는다.
7. **Locator 보강.** `source_unproven`/`ragflow_fallback` 세션은 locator를 re-import/backfill하거나 pilot scope에서 명시적으로 제외한다. 제외 사유를 coverage 분모에 남긴다.

### 12.5 Promotion 격리 확인

- **PG:** 격리 검증은 별도 승인 후 test DB에서만 수행한다. production `neuron_ledger`는 건드리지 않는다. test DB 존재 여부·비어 있음·권한·schema 상태는 실행 전 읽기 전용으로 확인하고, 결과는 private evidence에만 남긴다.
- **Neo4j:** Community 단일 DB에 test project를 쓰는 것은 production graph write이므로 금지한다. 격리 검증에는 별도 Neo4j instance(새 StatefulSet/namespace 또는 승인된 external test instance)가 필요하다. 현재 database 구성은 실행 전 읽기 전용으로 확인하고 본문에 복제하지 않는다.
- **결론:** **Neo4j Community 단일 DB(`neo4j`) 운영 모드**를 유지한다. 격리는 (1) `LLM_BRAIN_PI_GRAPH_PROJECTS` 기반 이중 경계 deny-by-default read gate(`adapter.py` + `neo4j_store.py`)와 PG version registry 격리, (2) 전역 writer fence 및 backup/restore 리허설 아래 `pi-version-migrate --audit-ddl` / `--apply-ddl`로만 실행하는 10개 composite `UNIQUENESS` constraint DDL window(`PiNeo4jStore` 런타임 자동 DDL 없음)로 달성한다. 승인·fencing·사전 중복/NULL 감사 없이 단일 DB에 쓰기/DDL을 실행하는 행위는 계속 금지한다.

### 12.6 남은 gate

1. live CouchDB→Pi→PG/Neo4j end-to-end — pilot/cutover에 쓸 정확한 release revision·image digest로 재실행 (현재 상태는 private evidence로 확인)
2. 20-session pilot (G1 selector/allowlist/scan bound 선행)
3. promotion (PG test DB + isolated Neo4j)
4. rollback rehearsal (backup/restore, read gate)

이 audit은 **읽기 전용**이며 production write, live import, trigger replica 변경, merge를 수행하지 않았다.

## 13. Tool evidence / PG / resolver live audit (2026-12-03)

### 13.0 진단 원칙

이 절의 과거 live 진단 결과(세션 식별자·건수·project 이름·호스트 파일 수·revision별 관측값)는 `neurons-ops`/private evidence로 옮겼으며 본 문서에는 원인 범주와 확인 절차만 둔다. v2 chunk parser의 read-only 경로는 scoped repair/import 없이 v2 chunk transcript의 source tool event를 직접 사용하는 것이며, read path PASS는 PG/Neo4j promotion이나 pilot 승인과 별개로 선언한다.

### 13.1 CouchDB tool evidence

- `tool_evidence_bundle`의 body 유무와 provider 분포는 live 집계이므로 private evidence에만 기록한다.
- `source_status=source_locator_private_spool_only`처럼 원본 locator가 없는 세션은 곧바로 **복구 불가**로 분류하지 않는다. 이 상태는 검증된 locator가 없다는 뜻이지 원본 파일이 없다는 증거가 아니며(`docs/contracts/private-spool-couchdb-body-ingest.md` §1의 대상 세션 정의, roadmap의 legacy locator 복구 조건 참조), 원본 존재 여부와 검증 가능한 후보를 먼저 확인한 뒤 복구 경로가 없을 때만 복구 불가로 분류한다. 세션 식별자와 건수는 본 문서에 두지 않는다.
- assistant-only 세션(사용자 turn 없음)은 현재 head의 `no_user_turn` 필터로 제외되어야 한다. 이전 live smoke에서 선택됐다면 필터 적용 여부를 live smoke 재실행으로 확인한다.

### 13.2 PG 상태 확인 절차

- transcript 테이블(`transcript_sessions`, `transcript_turns`, `transcript_tool_events`, `tool_evidence_summaries`)의 행 수와 Pi authority 테이블 상태는 실행 전 읽기 전용으로 확인하고, 결과는 private evidence에만 남긴다. 런타임 설정값(backend 선택, projection 활성화 여부)은 본문에 복제하지 않고 실행 전 최신 evidence로 확인한다.
- PG transcript projection이 설정으로 꺼져 있으면 원인은 worker 장애가 아니라 설정이다. 켜려면 production change 승인이 필요하다.
- Pi PG authority의 operation/project 분포도 live 집계이므로 본 문서에 두지 않는다.
- 따라서 live promotion 검증은 (a) session-memory build를 승인 하에 켜서 PG transcript projection을 만들거나, (b) CouchDB source를 직접 사용해 Pi window/PG authority를 검증해야 한다. 둘 다 별도 승인 후에만 수행한다.

### 13.3 Neo4j resolver와 호출 계약 구분

Neo4j 노드·라벨 건수와 실제 project 목록은 live 집계이므로 본 문서에 두지 않는다. 실행 전 읽기 전용으로 확인하고 private evidence에만 남긴다. 배포 schema가 PR #507 이전이면 backfill/re-promotion이 필요할 수 있으며, `PiOperation`의 provenance 키 유무도 실행 전에 확인한다. timeline(`PiSession`/`PiEvent`) 승격이 없으면 timeline resolver는 실제 CouchDB 세션 데이터로 검증할 수 없다. Legacy Episodic은 PR #507 resolver의 PiFact/PiTimelineEvent query 대상이 아니다.

호출 방식마다 `brain_id`/`project` 계약이 다르므로 직접 adapter 호출 결과를 다른 공개 endpoint의 규칙으로 일반화하지 않는다.

- **직접 `PiNeo4jGraphMemoryAdapter` 호출:** 어댑터의 `project_from_brain_id`(`context_builder`)는 bare project 값도 그대로 project로 취급하고 `project/` 접두사가 있으면 제거한다. 즉 직접 adapter 호출에서는 bare project를 `brain_id`로 넘길 수 있다.
- **MCP `brain.query` 툴:** `_dispatch_brain_query_tool`(`mcp_jsonrpc.py`)은 `brain_id` 인자를 그대로 서비스에 전달하고, `session_memory/brain_query.py`의 `project_from_brain_id`는 `/project/<project>` 형식만 허용한다(`BRAIN_ID_PROJECT_PREFIX`). bare project를 넘기면 `unsupported_brain_id`가 된다. MCP `brain.query`에는 반드시 `/project/<project>` 형식으로 넘긴다.
- **MCP `brain.resolve` 툴:** `_dispatch_brain_resolve_tool`(`mcp_jsonrpc.py`)은 `brain_id`가 아니라 `project` 또는 `repository` 인자를 받는다. bare project는 이 경로의 `project` 인자에 넘긴다.

### 13.4 Tool evidence 재생성 가능성

- 호스트의 provider별 원본 파일 수는 live 집계이므로 본 문서에 두지 않는다. symlink root를 둔 provider는 `enumerate_provider_files`가 `Path.glob`으로 symlink를 따라가지 않아 0개로 보고할 수 있다. `find -L` 기준 파일 수와 대조해 symlink enumeration 문제를 확인한다. 이 문제는 blocker다.
- `custom_tool_call`의 `input` field와 `exec` 분류는 수정됐으며, scoped bundle 실험은 rollback했고 production에는 남기지 않았다. 재실험도 별도 승인이 필요하다.
- v2 chunk parser는 bundle 없이 `## Transcript JSONL`의 source tool event를 직접 work event로 읽는다. read path PASS는 이 경로의 증거로만 선언한다.
- regeneration은 CouchDB write이므로 수행하지 않는다. `run_tool_evidence`에는 dry-run 옵션이 없고 CouchDB write를 수행한다. global `--dry-run`은 in-memory store를 쓰지만, provider enumeration이 0이면 그대로는 재생성이 불가능하다.
- 클러스터 runtime에 provider 원본 root가 mount되어 있지 않으면 host-side 실행 또는 read-only mount가 필요하다. mount 구성은 본문에 복제하지 않고 실행 전 최신 evidence로 확인한다.

### 13.5 남은 blocker

1. Codex symlink root enumeration 수정(`resolve()` 또는 follow symlink).
2. symlink enumeration과 write 없는 dry-run 경로가 필요하다.
3. `source_locator_private_spool_only`처럼 원본 locator가 없는 세션은 곧바로 **source_unavailable**로 단정하지 않는다. 검증된 locator가 없을 뿐이므로 원본과 검증 가능한 후보를 먼저 확인하고, 확인 결과 복구 경로가 없을 때만 source_unavailable/복구 불가로 분류한다.
4. PG transcript projection은 설정으로 꺼져 있을 수 있다. 켜려면 production change 승인이 필요하다.
5. Neo4j `PiOperation`의 provenance 키와 `PiSession`/`PiEvent` 상태는 실행 전 확인한다. schema가 구형이면 re-promotion/backfill이 필요하다.
6. assistant-only 세션 선택 문제는 현재 head의 `no_user_turn`으로 닫혔는지 live smoke 재실행으로 확인해야 한다.
7. bodyless bundle이 많으면 raw source가 있는 세션은 재생성 가능하지만, source locator가 없는 세션은 원본·후보 확인 전에는 불가능으로 단정하지 않고, 확인 후 복구 경로가 없을 때만 불가능으로 분류한다. 비율은 private evidence에만 기록한다.
