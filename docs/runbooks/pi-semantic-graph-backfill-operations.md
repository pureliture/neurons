# Pi 시멘틱 그래프 백필 운영 Runbook

상태: **설계 초안 · 구현 PR #507 연결 · 검증 PASS 전 NO-GO**
기준일: 2026-12-03 (KST)
대상: 정상 CouchDB 세션의 사용자 프롬프트, 에이전트 작업, 응답을 Pi 그래프로 조회하는 백필
구현 revision: PR #507 / handoff `9da5c96ad60700416d5b120763e15c7a5cc53759` → audit `5b351380600e19642b010d2d63f24887895b97e8` → audit head `a130109c35c82a0e63a0e6462c1127d396daef99` → tool evidence recheck `04e6f291b8f7392fee98c99a1f3638747aded3aa` (`feat/pi-semantic-graph`)
검증 상태: PR 문서 기준 resolver/brain.query fixture 16/16 PASS · live CouchDB/PG/Neo4j 미검증

> 이 문서는 운영 절차를 설계한다. 이 문서 작성만으로 production 쓰기, live import, 모델 호출, Kubernetes 변경 또는 조회 cutover가 승인되지 않는다. 현재 턴에서는 설계와 읽기 전용 점검만 수행한다.

## 1. 목표와 경계

처리 흐름은 다음과 같다.

`CouchDB 정상 세션 → 완전성·redaction·provenance 확인 → 순서 있는 Pi source snapshot → Pi 추출 → evidence 검증 → PostgreSQL checkpoint/commit → Neo4j Pi graph 승격 → brain.resolve/recall 검증`

- 사용자가 입력한 프롬프트, 에이전트가 수행한 작업, 에이전트 응답을 의미 단위로 조회할 수 있어야 한다.
- tool 호출·결과는 작업 및 응답을 뒷받침하는 evidence다. 별도 검색 대상이나 독립 사실로 취급하지 않는다. 호출만 있으면 실행 결과가 확인된 것으로 말하지 않는다.
- **legacy Episodic은 입력, 조회 fallback, 성공 근거, 커버리지 분모에 사용하지 않는다.** 기존 경로로 rollback해야 할 경우에도 Episodic으로 돌아가지 않는다.
- 그래프는 원본 대화나 승인된 권위 기록을 대체하지 않는다. 시간·현재성·충돌·근거 불확실성을 그대로 드러낸다.

## 2. 현재 운영 판정

- CouchDB backfill은 완료되었다는 사용자 제공 상태를 사용한다. 영구 격리·포기 세션은 제외한다. 이 턴에서는 live CouchDB 조회/import를 하지 않았다.
- 구현은 PR **#507** (`feat/pi-semantic-graph`)로 존재한다. 핸드오프 `9da5c96`, audit `5b35138`, audit head `a130109`, tool evidence recheck `04e6f29`이다. 이후 PR head는 전진할 수 있다. `a130109`에는 G1 `--pi-session-hash` allowlist, `--dry-run-select`, `--run-id`, `brain.query` session scope, timeline `call_ref`, `system_observed`/user-turn/tool-evidence filter, full chunk header parser가 추가됐고, `04e6f29`에서 Codex `exec`/`input` tool evidence가 복구됐다.
- 검증은 PR 문서 기준 resolver와 `brain.query` 모두 fixture **16/16 PASS**(gap 4/4)다. live read-only audit은 현재 head 코드로 수행했고, 5 eligible을 35 docs·약 15초에 찾았다. 5개 snapshot은 모두 window 1개씩 생성됐지만 live CouchDB→Pi→PG/Neo4j, 20-session pilot, promotion, rollback은 **아직 미완료**다. 따라서 운영 준비는 **NO-GO**다.
- G1 통제는 **부분 구현**이다. `--pi-session-hash` allowlist, `--dry-run-select`, `--run-id`는 있으나 `pending-only`, manifest digest binding, 정렬된 selector, scanned docs 상한은 아직 없다. `--pi-excluded-hashes`는 negative exclusion이며 allowlist가 아니다.
- 현재 head의 known limitation: (1) CouchDB `_find` 200건 중 90 inversion으로 cursor 선택이 유효 세션을 건너뛸 수 있다. (2) 고정 prefix 300건에서 `role_structure_missing` 22, `source_locator_missing` 133이다. (3) PiFact는 `role`/`action_kind`/`call_ref`/`outcome`을 의도적으로 갖지 않으며 timeline이 소유한다. `call_ref`는 현재 timeline work event에 추가됐다.
- `neurons-graph-trigger` replicas는 live에서 0으로 확인했다. Pi backfill은 one-shot CLI/Job으로 수행하며 trigger replica를 변경하지 않는다. 문서 계약 PR #505와 runbook PR #506은 열려 있고, 구현 PR #507은 main에 merge되지 않았다.

| 항목 | 현재 값 | 판정 |
| --- | --- | --- |
| 구현 PR | #507 / handoff `9da5c96` / audit `5b35138` / audit head `a130109` / tool recheck `04e6f29` | 존재, 미병합 |
| lane 검증 | resolver 16/16 PASS; brain.query 16/16 PASS (PR 문서) | fixture PASS |
| live CouchDB/PG/Neo4j | 미검증 | **미완료 · NO-GO** |
| session filter | `brain.resolve`와 `brain.query` 모두 지원 | 구현, live 확인 필요 |
| PiFact `role`/`action_kind`/`call_ref`/`outcome` | PiFact는 의도적 미보유, timeline은 `call_ref` 노출 | 설계상 분리 |
| G1 통제 | allowlist/dry-run/run-id 있음; pending-only/manifest/sort/scan bound 없음 | 부분 |
| CI | run `47004129507` PASS (5b35138 기준; 최신 head 재확인) | 완료 |
| live CouchDB audit | 200 OK, 285,172 docs | 읽기 PASS |
| PG transcript tables | 4 tables 모두 0 rows | build disabled |
| PG Pi authority | 480 ops / 11,314 supports (test projects only) | `neurons` 0 |
| Neo4j graph | 63,611 nodes; PiFact 6,504 / PiSupport 14,687 / Episodic 15,735 | `PiSession`/`PiEvent` 0 |
| tool evidence bundles | 첫 1,000 중 995 body null | **work lane blocked** |
| PR live smoke (5세션) | events 50, prompt/work 0, response 50, query 0 | **FAIL** |
| PR #507 5-session probe | 35 docs, 약 15초, 5 eligible, exclusion 1 role + 1 locator | 읽기 PASS |
| 5-session snapshot | 5/5 생성, turns 3~11, tool evidence 0/9/8/10/7, window 1 each, gaps 0 | 읽기 PASS, 1 session work missing |
| selector determinism | 200 docs 중 90 order inversion | **FAIL** |
| structure prefix 300 | eligible 145 / `role_structure_missing` 22 / `source_locator_missing` 133 | **부분 PASS** |
| PG promotion | 480 committed, 0 promoted | 미완료 |
| Neo4j timeline schema | `PiSession` 0 / `PiEvent` 0 | 미완료 |
| pi-runtime lane | `delivery_state_db`, eligible 0, `DatabaseError` | **FAIL** |
| graph-trigger replicas | 0 (live 확인) | 변경 금지 |

**운영 판정: 검증 PASS 전 NO-GO.** fixture 16/16과 5개 snapshot/window 읽기는 운영 준비의 증거가 아니다. selector 결정성·구조 커버리지·실제 runtime lane·PG/Neo4j promotion이 아직 NO-GO다. 추가로 PG transcript projection은 build disabled, tool evidence는 bodyless 다수, Neo4j timeline은 0이다. 남은 gate는 live CouchDB→Pi→PG/Neo4j, 20-session pilot, promotion, rollback이다.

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

## 5. 실행 순서

### A. 사전 확인 — 읽기 전용

1. 구현 PR #507의 handoff `9da5c96`, audit `5b35138`, audit head `a130109`을 대조한다. 실행 전 최신 PR head를 다시 확인한다. PR 문서 기준 resolver/brain.query fixture 16/16, CI run `47004129507`(5b35138 기준) PASS, 실제 배포 image SHA를 확인한다. live CouchDB→Pi→PG/Neo4j 검증이 없으면 pilot/write 단계로 진행하지 않는다. 소스 테스트가 검증하지 않은 runtime image로 실행하지 않는다.
2. CouchDB selector가 정상/영구 격리/보류 상태를 구별하는지, pagination이 끝까지 진행되는지 확인한다. selector 전체 스캔은 제한된 페이지와 명시적 project·세션 범위를 써야 한다. `role_structure_missing` 건수와 원인을 별도로 기록한다.
3. graph-trigger가 계속 0인지 올바른 Kubernetes context에서 읽기 전용으로 확인한다. Pi 백필 writer는 별도 one-shot Job/CLI여야 하며, production trigger replica를 변경하지 않는다.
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
5. pilot data가 사용자 조회에 보이지 않도록, 격리된 Neo4j 대상 또는 검증된 project/read feature gate를 먼저 마련한다. 현재 구현이 Pi 승격 데이터를 실제 `brain.resolve`에서 가릴 수 없으면 production pilot은 **NO-GO**다. PiFact 단독 결과는 `role`/`action_kind`/`call_ref`/`outcome`을 노출하지 않으므로, pilot 검증은 timeline event lane을 포함하고 PiFact 단독 결과를 prompt/work/response 구분 PASS로 쓰지 않는다.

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
- live CouchDB→Pi→PG/Neo4j end-to-end 검증이 PR #507 audit head `a130109`과 동일한 revision에서 PASS한다. resolver/brain.query 16/16 fixture PASS만으로는 부족하다.
- PR 문서의 resolver 16/16, brain.query 16/16과 gap 4/4를 독립 실행으로 재확인한다. 문서 수치를 live PASS로 승격하지 않는다.
- `brain.resolve`와 `brain.query` 각각에서 session filter가 동작하거나, 미지원 경로는 explicit unsupported로 반환하고 결과를 섞지 않는다.
- prompt/work/response·`action_kind`·`outcome` 질의는 timeline event lane에서 검증한다. 현재 timeline work event는 `call_ref`를 노출하지만 PiFact는 이 필드를 의도적으로 갖지 않는다. PiFact 단독 결과로 prompt/work/response 구분을 PASS하지 않는다.
- `role_structure_missing` 세션은 사유별로 집계되고, 처리 완료나 커버리지 분자로 계산되지 않는다.
- 커버리지·운영 수용을 구현 revision, 테스트 revision, image digest 및 결과와 함께 기록한다. fixture 16/16(양 backend), live audit, live PASS를 각각 별도 증거로 기록하며 synthetic PASS만으로는 live CouchDB→Pi 준비 PASS를 주지 않는다.

## 8. Cutover와 rollback

### Cutover gate

1. PR #507 audit head `a130109`과 동일한 revision의 live CouchDB→Pi→PG/Neo4j 검증 PASS와 known limitation(session filter live 경계, PiFact non-acceptance, `role_structure_missing`)의 해소 또는 명시 waiver를 확인한다.
2. 모든 해당 project의 정상 세션 coverage와 미완료/보류 사유를 대조한다.
3. 프로젝트별 query acceptance와 evidence/provenance 검증을 통과한다.
4. Pi read path가 legacy Episodic을 절대 조회하지 않는지 확인한다.
5. 새 Pi 결과를 project 단위로 노출하는 읽기 gate와 즉시 끌 수 있는 방법을 읽기 전용 설정 확인으로 검증한다.
6. 변경 전 승인에는 정확한 revision/image, 영향 project, backup ID, rollback 경로와 사용자 노출 영향을 명시한다. 현재 이 변경은 금지되어 있다.

### 중단·rollback 순서

1. 모델 호출과 추가 backfill을 멈춘다. graph-trigger replicas는 0으로 유지한다.
2. run을 `stopped/partial`로 표시하고 마지막으로 확인된 manifest, checkpoint cursor, committed/promoted windows와 불명 상태를 보존한다. checkpoint를 초기화하거나 파일·노드를 일괄 삭제하지 않는다.
3. 아직 조회 cutover 전이면 Pi 결과 노출을 계속 막는다. 재시도는 PG/Neo4j 상태를 먼저 읽고 안정 operation으로 복구한다.
4. cutover 후 문제가 나면 project/read gate를 끄고, **검증된 비-Episodic 기존 조회 경로**로 되돌린다. 그런 경로가 없으면 Pi 의미 검색을 unavailable로 표시하고 추정 답을 내지 않는다.
5. 공유 Neo4j 전체를 pre-run backup으로 복원하지 않는다. 동시 writer의 새 데이터를 잃을 수 있다. Pi 전용 공간의 run-owned 데이터만 정리할 수 있는 소유권·참조 검증과 별도 승인이 확인될 때만 삭제한다. 그렇지 않으면 읽기만 차단하고 데이터를 격리 보존한다.
6. restore가 불가피하면 모든 writer를 동결하고 정확한 target fingerprint 및 복원 시점의 손실 범위를 확인한 별도 승인 절차로 수행한다. 현재 턴에서 restore/삭제는 실행하지 않는다.

## 9. 승인 Gate 및 즉시 중단 조건

### Gate

- **G0 — 구현/검증**: PR #507의 audit head `a130109`에서 PR 문서 기준 resolver/brain.query fixture 16/16 PASS를 확인했다. CI run `47004129507`은 5b35138 기준 PASS이므로 최신 head CI는 별도 확인한다. live read-only audit에서 35 docs/약 15초로 5 eligible snapshot/window를 확인했지만 실제 runtime은 여전히 `delivery_state_db` lane에서 eligible 0·`DatabaseError`이고 PG/Neo4j promotion도 0이다. 따라서 G0는 **PARTIAL / NO-GO**다.
- **G1 — 선택**: allowlist(`--pi-session-hash`), dry-run-select, run-id는 현재 head에 있으나 `pending-only`, manifest digest binding, 정렬된 selector, scanned docs 상한이 없다. CouchDB `_find` 200건에서 90건의 order inversion이 확인됐다. 5 eligible 선택은 35 docs·약 15초로 개선됐지만 결정성 문제는 남아 **PARTIAL / BLOCKED**다.
- **G2 — 격리·복원**: G0 live PASS와 G1 PASS 후에만 시작한다. PG는 빈 `neurons_test` DB가 후보이나 Pi schema 초기화 쓰기 승인이 필요하다. Neo4j는 `neo4j`/`system` 단일 DB만 있어 별도 instance/namespace 없이는 격리가 불가능하다. **BLOCKED**.
- **G3 — 20-session pilot**: G2 PASS와 production write/live import에 대한 별도 명시 승인 후에만 실행하고, 첫 오류에서 멈춘다.
- **G4 — project 확장**: G3 pilot의 live 결과, 커버리지·품질·오류·비용을 닫고 known limitation(session filter live 경계, PiFact non-acceptance, `role_structure_missing`, selector 결정성)의 해소/waiver를 확인한 뒤 다음 project/run을 별도 승인한다.
- **G5 — read cutover**: 비-Episodic fallback, project read gate, rollback을 검증한 뒤 별도 승인한다.

의존성: **G0(live) → G1 → G2 → G3(20-session pilot) → G4(project 확장) → G5(cutover)**. fixture 16/16, 5-session read-only audit, allowlist/dry-run 존재만으로 어떤 gate도 건너뛰지 않는다.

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

1. **Selection 결정성 (G1 hard blocker).** CouchDB `_find` 200건에서 `(project, session_id_hash)` order inversion **90건**을 확인했다. `iter_eligible_session_candidates`는 정렬을 요청하지 않는데 cursor 비교로 진행하므로, resume/선택에서 유효 세션을 건너뛸 수 있다. 현재 head에서 5개 eligible 선택은 35 docs·약 15초로 개선됐지만 결정성 문제는 남아 있다.
2. **구조 커버리지 (부분 개선).** 고정 prefix 300건에서 eligible **145 (48.3%)**, `role_structure_missing` **22 (7.3%)**, `source_locator_missing` **133 (44.3%)**였다. full chunk header parser로 split-turn 문제는 크게 줄었고, 5개 eligible snapshot은 모두 window 1개씩 생성됐다. 남은 22건은 Hermes/Antigravity/`system_observed`/empty turn 계열이다.
3. **실제 runtime이 새 lane이 아님.** `neurons-pi-runtime`은 여전히 `source_lane: delivery_state_db`로 실행되고 eligible 0·`DatabaseError`가 반복된다. 배포 command에 `--pi-couchdb`가 없고 image도 19h 전이다. `neurons-graph-trigger` replicas는 0으로 확인했다.
4. **live promotion/schema 없음.** PG `neuron_ledger`는 `pi_window_operations` committed **480**, promoted **0**이고 대부분 `pi-pilot-project` 등 test project다. Neo4j는 `PiOperation` 489 PROMOTED, `PiFact` 6504, `PiSupport` 14687, `PiEntity` 1345지만 **`PiSession` 0, `PiEvent` 0**이다. 새 timeline schema는 live에 승격된 적이 없다.
5. **Promotion 격리 불가 (G2 blocker).** PG는 빈 `neurons_test` DB가 있고 현재 user에 CREATE 권한이 있으나 Pi schema가 없어 초기화 쓰기 승인이 필요하다. Neo4j는 `neo4j`/`system` 단일 DB뿐이고 test namespace/instance가 없어 별도 격리 대상이 없다.
6. **PG transcript projection 비활성.** `transcript_sessions`/`turns`/`tool_events`/`tool_evidence_summaries`가 모두 0인 이유는 `SESSION_MEMORY_BUILD_DISABLED=1`이다. CouchDB가 transcript source이고 worker는 cron mode다. 켜려면 production change 승인이 필요하다.
7. **Tool evidence work lane 차단.** 첫 1,000 bundle 중 995가 body null이다. `001d`는 `source_locator_private_spool_only`로 원본이 없어 복구 불가다. 최신 Codex `exec` 54건은 `04e6f29`에서 5 records/5 bodyful bundles로 복구됐지만, Codex symlink enumeration과 write 없는 dry-run 경로가 아직 없다. 현재 active revision은 bundles 0이다.
8. **Neo4j provenance/schema gap.** `PiOperation`에 `provider`/`source_hash`가 없고 `PiSession`/`PiEvent`가 0이며 `neurons` project fact도 0이다. `pi-lease-verify`에서는 resolver가 3 episodes를 반환하지만 real session graph는 아직 없다.
9. **G1 통제 부분 구현.** allowlist(`--pi-session-hash`), `dry-run-select`, `run-id`는 있으나 `pending-only`, manifest digest binding, 정렬된 selector, scanned docs 상한이 없다. `--pi-excluded-hashes`/`--pi-limit`/`--pi-cursor`는 allowlist/dry-run 대체가 아니다.
10. **pilot 격리/read gate 미검증.** Pi 승격 결과를 pilot 중 일반 조회에서 가릴 수 있는지 확인되지 않았다. 격리 또는 읽기 gate가 없으면 production pilot은 NO-GO다.
11. **backup/restore 미검증.** PostgreSQL Pi checkpoint와 Neo4j 대상의 일관된 backup 및 격리 복원 시험이 아직 없다.
12. **query 계약 gap.** `brain.resolve`와 `brain.query` 모두 `session_id_hash`를 지원하지만 live 경계는 아직 검증되지 않았다. PiFact는 `role`/`action_kind`/`call_ref`/`outcome`을 의도적으로 갖지 않고 timeline이 소유하며, `call_ref`는 현재 timeline work event에 있다.
13. **LBrain MCP project memory 미호출.** 이 세션에서 MCP memory read를 수행하지 않았고, 저장소/PR/사용자 제공 상태와 live read-only 증거를 근거로 설계했다.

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

이 절은 PR #507 audit head `a130109` 코드로 수행한 **읽기 전용** audit이다. 이후 PR head는 전진할 수 있으므로 pilot 전에 최신 head로 재실행한다. `5b35138`/`a96e3d3` audit을 baseline으로 두고, full chunk header parser·allowlist·dry-run·call_ref·`tool_evidence_state` 추가 후 다시 확인했다. CouchDB/PG/Neo4j에 쓰지 않았고 모델을 호출하지 않았다. secret 값은 출력하지 않았고, 아래 명령은 운영자 private 환경에서만 실행한다.

### 12.1 접근 명령

```bash
export KUBECONFIG=<operator-kubeconfig>
kubectl -n neurons port-forward svc/neurons-couchdb 15984:5984
kubectl -n neurons port-forward svc/neurons-ledger-postgres 15433:5432
kubectl -n neurons port-forward svc/neurons-neo4j 17688:7687

set +x
COUCH_DB=$(kubectl -n neurons get secret <runtime-secret> -o jsonpath='{.data.COUCHDB_DB}' | base64 --decode)
COUCH_USER=$(kubectl -n neurons get secret <stateful-auth-secret> -o jsonpath='{.data.COUCHDB_USER}' | base64 --decode)
COUCH_PASS=$(kubectl -n neurons get secret <stateful-auth-secret> -o jsonpath='{.data.COUCHDB_PASSWORD}' | base64 --decode)
PG_USER=$(kubectl -n neurons get secret <stateful-auth-secret> -o jsonpath='{.data.POSTGRES_USER}' | base64 --decode)
PG_PASS=$(kubectl -n neurons get secret <stateful-auth-secret> -o jsonpath='{.data.POSTGRES_PASSWORD}' | base64 --decode)
NEO_USER=$(kubectl -n neurons get secret <stateful-auth-secret> -o jsonpath='{.data.LLM_BRAIN_NEO4J_USER}' | base64 --decode)
NEO_PASS=$(kubectl -n neurons get secret <stateful-auth-secret> -o jsonpath='{.data.LLM_BRAIN_NEO4J_PASSWORD}' | base64 --decode)
curl -s -u "$COUCH_USER:$COUCH_PASS" "http://127.0.0.1:15984/$COUCH_DB" \
  | jq '{doc_count,doc_del_count}'

PGPASSWORD="$PG_PASS" psql -h 127.0.0.1 -p 15433 -U "$PG_USER" \
  -d neuron_ledger -c '\dt pi_*'
cypher-shell -a bolt://127.0.0.1:17688 -u "$NEO_USER" -p "$NEO_PASS" \
  'SHOW DATABASES;'
```

`set -x`, `env`, `echo "$COUCH_PASS"`, secret YAML 출력은 금지한다. 포트가 이미 사용 중이면 다른 local port를 쓴다. audit 결과에는 원문, 전체 session hash, document id, URL, credential을 남기지 않는다.

### 12.2 결과 요약

| 항목 | 결과 | 판정 |
| --- | --- | --- |
| CouchDB 접근 | HTTP 200, `doc_count=285172` | 읽기 PASS |
| 고정 prefix 300 | eligible 145 / `role_structure_missing` 22 / `source_locator_missing` 133 | **부분 PASS** |
| 5 eligible 선택 | 35 docs, 약 15초, exclusion 1 role + 1 locator | 읽기 PASS |
| CouchDB order 확인 | 200 docs 중 90 inversion | **FAIL** |
| 5 eligible snapshot | 5/5 생성, turns 3~11, tool evidence 0/9/8/10/7, bytes 15719~22913 | 읽기 PASS, 1 work missing |
| 5 eligible window slice | 5/5 window 1개, gaps 0 | 읽기 PASS |
| PG `neuron_ledger` | `pi_window_operations` committed 480, promoted 0 | 미완료 |
| Neo4j | `PiOperation` 489, `PiFact` 6504, `PiSupport` 14687, `PiEntity` 1345, `PiSession` 0, `PiEvent` 0 | **timeline 미승격** |
| `neurons-pi-runtime` | `delivery_state_db`, eligible 0, `DatabaseError` 반복 | **FAIL** |
| `neurons-graph-trigger` | replicas 0 | 변경 금지 |

5 eligible session은 모두 canonical snapshot과 1개 window를 만들었고 `stream_complete=true`, `redaction_untruncated=true`, `corrupt_or_unknown_records=0`이었다. tool evidence는 0/9/8/10/7로, 1개 세션은 work evidence 없이 선택됐다(default selection은 prompt/response-only를 허용). 즉 **구조가 맞는 세션의 read path는 snapshot→window까지 동작**한다. 문제는 남은 구조 정규화와 선택 결정성, work evidence 정책이다.

### 12.3 `role_structure_missing` 원인

`5b35138` baseline에서 10개 세션(처음 5개 + missing 5개)의 chunk를 구조만 보고 분류한 결과다. 원문은 출력하지 않았다. 이 진단이 full chunk header parser 수정의 근거가 됐다.

| baseline 세부 원인 | 관측 수 | 형식 | 현재 상태 |
| --- | --- | --- | --- |
| `split_header_metadata_before_blank` | 27 | Codex split chunk: `turn_start_index` 뒤 `turn_part_index`/`turn_part_count`/`char_start`/`char_end`가 오고 그 뒤 blank/role이 온다. | **수정됨.** a130109가 header block 전체를 소비해 prefix 300의 role failure가 150→22로 감소. |
| `header_separator_mismatch_other` | 7 | Hermes full-document chunk: YAML frontmatter, `turn_char_start`/`turn_char_end` 등 다른 header. | 남음. full-document 감지/rechunk 또는 adapter 필요. |
| `missing_role_marker_after_header` | 2 | Antigravity chunk: header blank 뒤 `<session_metadata>` block. | 남음. leading metadata block 처리 필요. |
| `empty_turn_text` | 6 | role marker 인접 또는 빈 text. | 남음. gap 처리/구조 규칙 필요. |
| `ok` | 15 | canonical 구조 | 변경 없음 |

`a130109` prefix 300에서는 failure가 **21 `role_structure_missing` + 1 `no_dialogue_turns`**로 줄었다. 남은 shape는 `other` 14, `system_observed` 5, `no_role_markers` 3이다. 즉 split-turn 문제는 해결됐고, 남은 것은 Hermes/Antigravity full-document, `system_observed` boundary, role-less body, empty turn 계열이다.

`source_locator_missing` 133/300은 별도 문제다. provider 분포는 hermes 89, antigravity 31, codex 8, claude 4, gemini 1이고, status는 `source_unproven` 126, `ragflow_fallback` 7이다. 모두 `source_hash`는 있지만 `source_locator_hash`가 없다. locator를 복원/re-import하거나, 명시적 waiver 없이 조용히 제외하지 않는다.

### 12.4 OMP-Impl 전달용 재처리안

1. **남은 구조 failure 수정 (최우선).** full header parser는 a130109에서 적용됐다. 남은 22/300은 `system_observed` boundary 5, role-less body 3, Hermes/Antigravity/empty turn 계열 14다. `system_observed` block 경계를 명시적으로 파싱하고, full-document/provider layout은 rechunk/adapter로 분리한다. role을 추측하지 않는다.
2. **Selection 정렬 보장.** `iter_by_type`의 `_find`에 `sort: [{"project":"asc"},{"session_id_hash":"asc"}]`를 추가하거나 정렬된 index를 강제한다. 정렬 없이 cursor 비교를 하면 90/200 inversion에서 입증된 것처럼 유효 세션을 건너뛴다.
3. **Bounded scan/manifest binding.** allowlist는 `--pi-session-hash`로 추가됐다. 이제 `limit`과 별도 scanned docs 상한, manifest digest binding, run-id 재사용 거부를 추가한다. 현재 35 docs/15초는 개선됐지만, 상한 없는 스캔은 대형 corpus에서 여전히 위험하다.
4. **Reason code 세분화.** `no_dialogue_turns`/`no_user_turn`/`tool_evidence_missing`은 추가됐다. 남은 `split_header_metadata`, `unsupported_full_document`, `leading_metadata_block`, `empty_turn_text`를 분리해 운영자가 재처리 대상을 선택할 수 있게 한다.
5. **dry-run no-write test.** 후보별 pipeline 호출을 제거하거나 no-model/no-PG/no-Neo4j test로 고정한다. `next_cursor`가 project+session hash의 reversible base64임을 로그 정책에 반영한다.
6. **Hermes/Antigravity 정규화.** Hermes full-document는 canonical chunk로 재생성하거나 provider adapter에서 turn을 추출한다. Antigravity는 leading `<session_metadata>` block을 건너뛴다. role을 추측하지 않는다.
7. **Locator 보강.** `source_unproven`/`ragflow_fallback` 세션은 locator를 re-import/backfill하거나 pilot scope에서 명시적으로 제외한다. 제외 사유를 coverage 분모에 남긴다.

### 12.5 Promotion 격리 확인

- **PG:** `neurons_test` DB가 존재하고 비어 있으며 현재 user에 CREATE 권한이 있다. 다만 `pi_window_operations`, `pi_extraction_outputs`, `pi_fact_supports`, `pi_session_leases` schema가 없어 초기화가 필요하다. 이는 **test DB write**이므로 별도 승인 후 수행한다. production `neuron_ledger`는 건드리지 않는다.
- **Neo4j:** `SHOW DATABASES` 결과 `neo4j`, `system`뿐이다. 별도 test database, test namespace, test instance가 없다. Community 단일 DB에 test project를 쓰는 것은 production graph write이므로 금지한다. 격리 검증에는 별도 Neo4j instance(새 StatefulSet/namespace 또는 승인된 external test instance)가 필요하다.
- **결론:** PG는 격리 후보가 있고, Neo4j는 현재 **불가**다. G2는 승인/리소스 없이 통과할 수 없다.

### 12.6 남은 gate

1. live CouchDB→Pi→PG/Neo4j end-to-end (현재 runtime은 구 lane, PG promote 0, Neo4j timeline 0)
2. 20-session pilot (G1 selector/allowlist/scan bound 선행)
3. promotion (PG test DB + isolated Neo4j)
4. rollback rehearsal (backup/restore, read gate)

이 audit은 **읽기 전용**이며 production write, live import, trigger replica 변경, merge를 수행하지 않았다.

## 13. Tool evidence / PG / resolver live audit (2026-12-03)

### 13.1 CouchDB tool evidence

- 첫 1,000개 `tool_evidence_bundle` sample: **995 body null**, **5 bodyful**, **153 sessions**. provider는 codex 972, claude 14, antigravity 14다.
- `001d3a` 세션: 5 chunks, 9 bundles, **0 bodyful**, `source_status=source_locator_private_spool_only`. 원본 locator가 없어 `001d`는 **복구 불가**다.
- `02067e` 세션: 1 chunk, **0 bundles**, assistant-only 4 turns. 현재 head의 `no_user_turn` 필터로 제외되어야 하지만, 이전 live smoke에서는 선택됐다.
- PR #507 live smoke(5세션): `sessions_selected=5`, `events=50`, roles `prompt=0/work=0/response=50`, `query_items=0`, exclusions 대부분 `role_structure_missing`. assistant-only 선택 문제가 있다.

### 13.2 PG가 비어 있는 원인

- `transcript_sessions`, `transcript_turns`, `transcript_tool_events`, `tool_evidence_summaries`는 모두 **0 rows**다.
- 원인은 worker 중지가 아니다. `neurons-ingress-worker`는 `INGRESS_DELIVERY_BACKEND=couchdb`, `INGEST_STATE_DB_PATH=...sqlite`로 동작하고, CouchDB가 transcript source다.
- `neurons-session-memory-worker`는 `RUN_MODE=cron`, `SESSION_MEMORY_PROJECTION_BACKEND=postgres_pgvector`, **`SESSION_MEMORY_BUILD_DISABLED=1`**이다. PG transcript projection이 의도적으로 꺼져 있다.
- 반면 Pi PG authority는 비어 있지 않다: `pi_window_operations` 480, `pi_extraction_outputs` 480, `pi_fact_supports` 11,314, `pi_session_leases` 275.
- Pi operation project는 `pi-pilot-project`, `pi-diag-20`, `pi-lease-verify`, `pi-pg-retry-verify`, `pi-real-sample` 등 test project뿐이고 **`neurons` project는 0**이다.
- 따라서 live promotion 검증은 (a) session-memory build를 승인 하에 켜서 PG transcript projection을 만들거나, (b) CouchDB source를 직접 사용해 Pi window/PG authority를 검증해야 한다. 현재는 둘 다 실행하지 않았다.

### 13.3 Neo4j resolver 실제 데이터

- Neo4j는 63,611 nodes다. PiFact 6,504, PiSupport 14,687, Episodic 15,735.
- 실제 Pi project: `pi-lease-verify`, `pi-diag-20`, `pi-pg-retry-verify`, `pi-real-sample`, `pi-pilot-project`, `pi-debug-failed`, `pi-rpc-single`, `pi-model-test`. **`neurons`는 0**이다.
- `PiNeo4jStore.query_fact_candidates(project='pi-lease-verify', query='lease', limit=3)` → 3 candidates.
- `PiNeo4jGraphMemoryAdapter` + 실제 PG verifier + bare `brain_id='pi-lease-verify'` → **3 episodes, status=available**.
- `brain_id='project:pi-lease-verify'` → 0. MCP/resolver 호출자는 `project:` prefix를 붙이지 않고 bare project를 넘겨야 한다.
- `PiOperation` node keys에 `provider`, `source_hash`가 없다. Neo4j query warning이 발생하고 provenance가 비어 있다. 기존 graph는 PR #507 이전 schema로 작성됐으므로 backfill/re-promotion이 필요하다.
- `PiSession`/`PiEvent` timeline node는 0이다. 따라서 PR #507 timeline resolver는 실제 CouchDB 세션 데이터로 아직 검증할 수 없다.
- Legacy Episodic 15,735 nodes는 존재하지만 PR #507 resolver의 PiFact/PiTimelineEvent query 대상이 아니다.

### 13.4 Tool evidence 재생성 가능성

- 호스트 `default_source_roots()`: antigravity 4,541 files, claude 236, gemini 72, **codex 0**, grok root 없음, hermes 0(manifest 필요).
- 실제 Codex root는 symlink다. `find -L` 기준 **12 `.jsonl` + 2,887 `.jsonl.zst`**, 2026/12/03에는 2 `.jsonl`이 있다. `enumerate_provider_files`는 `Path.glob`을 쓰며 symlink root를 따라가지 않아 **codex 0**으로 보고한다. 이 symlink enumeration 문제는 아직 blocker다.
- 최신 2026/12/03 Codex 파일: `custom_tool_call` **54**, output **54**, 모두 `name=exec`이다. `a130109`에서는 `arguments`/`exec` 분류 누락으로 0 records였으나, **`04e6f29`에서 `input` field와 `exec` shell 분류가 수정되어 5 records (`live_proof` 1, `test_result` 4), 5 bodyful bundles**를 반환한다.
- 같은 세션의 현재 active CouchDB revision은 최신 확인 시 **bundles 0**이다. regeneration을 실행하면 5 bodyful bundles가 생성될 수 있지만, 이는 CouchDB write이므로 수행하지 않았다.
- `run_tool_evidence`에는 dry-run 옵션이 없고 CouchDB write를 수행한다. global `--dry-run`은 in-memory store를 쓰지만, codex enumeration이 0이라 그대로는 재생성이 불가능하다.
- 클러스터의 `neurons-pi-runtime`에는 provider 원본 root가 mount되어 있지 않다. host-side 실행 또는 read-only mount가 필요하다.

### 13.5 남은 blocker

1. Codex symlink root enumeration 수정(`resolve()` 또는 follow symlink).
2. `custom_tool_call`의 `input` field와 `exec` 분류는 `04e6f29`에서 닫혔다. 이제 symlink enumeration과 write 없는 dry-run 경로가 필요하다.
3. `001d`는 `source_locator_private_spool_only`로 원본이 없어 **source_unavailable**; 복구 불가.
4. PG transcript projection은 `SESSION_MEMORY_BUILD_DISABLED=1`로 꺼져 있다. 켜려면 production change 승인이 필요하다.
5. Neo4j `PiOperation`에 `provider`/`source_hash`가 없고 `PiSession`/`PiEvent`가 0이다. re-promotion/backfill 필요.
6. assistant-only 세션 선택 문제는 현재 head의 `no_user_turn`으로 닫혔는지 live smoke 재실행으로 확인해야 한다.
7. 995/1,000 bundle이 bodyless다. raw source가 있는 세션은 재생성 가능하지만, `001d`처럼 source locator가 없는 세션은 불가능하다.
