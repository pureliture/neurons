# Pi 시멘틱 그래프 백필 운영 Runbook

상태: **설계 초안 · production 실행 승인 아님**
기준일: 2026-12-03 (KST)
대상: 정상 CouchDB 세션의 사용자 프롬프트, 에이전트 작업, 응답을 Pi 그래프로 조회하는 백필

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
- 저장소 기준 코드에는 Pi window/checkpoint/Neo4j 구성요소가 있으나, 그것만으로 정상 CouchDB 세션을 직접 선택하고 처리하는 feeder가 완성됐다고 볼 수 없다. 현재 backfill 입력은 JSONL 또는 성공한 delivery-state payload의 `piSourceStream` 경로이며, 성공한 ingress delivery는 Pi 처리 완료를 뜻하지 않는다.
- 현재 CLI 계약에서 `allowlist`, Pi checkpoint 기준 `pending-only`, 호출 간 유지되는 `run-id`, 순수 읽기 `dry-run-select`가 확인되지 않았다. 정확한 명령·옵션은 구현 PR의 parser와 테스트가 입증하기 전까지 만들거나 실행하지 않는다.
- 사용자 제공 상태상 `neurons-graph-trigger` replicas는 0이다. 이 턴의 kubectl 확인은 실패했다: 현재 kube context가 설정되지 않아 `localhost:8080`에 연결을 시도했다. 따라서 replicas=0은 독립적인 live 증거가 아니라 사용자 제공 기준으로 기록한다. 향후에도 이 Pi one-shot 백필을 위해 graph-trigger를 scale up하지 않는다.
- 구현·검증 작업은 OMP DeepSeek 담당이 진행 중이다. 운영 준비 판정은 두 결과를 같은 구현 revision에 결속해 다시 한다. 구현/검증 완료나 production 준비를 현재 주장하지 않는다.
- 작업 증거 스냅샷(2026-12-03 KST): 저장소 `origin/main`은 `f168c359`다. 구현 branch `feat/pi-semantic-graph`는 `21391210`에서 멈춰 있고 당시 PR은 확인되지 않았다. 검증 branch `test/pi-semantic-graph`는 `f168c359` 기반이며 테스트 harness/fixture 파일이 미커밋 상태였다. 문서 계약 PR **#505** (`docs/pi-semantic-graph`, head `16ac83b6`)는 열려 있고 기준은 `21391210`이다. 구현·검증 결과를 받으면 각 실제 SHA/PR/CI를 다시 조회하고 이 스냅샷을 갱신한다.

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
- 이전 source revision이 superseded된 경우 최신 유효 revision만 선택한다. revision 변경 도중의 스캔이나 source hash 불일치는 중단 사유다.
- raw transcript, 원문 tool 출력, CouchDB document ID, credential은 manifest·진행 로그·운영 보고서에 출력하지 않는다. 제한된 접근 manifest에는 내부 선택에 필요한 identity를 보관하되 보고에는 opaque reference만 쓴다.

## 4. 필수 실행 통제

구현 PR은 아래 의미를 가진 동작을 제공하고 단위·통합 테스트로 입증해야 한다. 아래 이름은 요구되는 제어 계약이며, 구현 전에는 실행 가능한 CLI 옵션이라는 뜻이 아니다.

| 통제 | 요구 동작 |
| --- | --- |
| `allowlist` | 사전 검토된 manifest의 프로젝트, provider, 세션 참조, CouchDB source revision만 허용한다. manifest 밖 후보가 한 건이라도 나오면 전체 선택을 거부한다. |
| `pending-only` | Pi 전용 checkpoint에서 미완료 또는 재시도 가능 상태만 선택한다. 이미 완료된 동일 source/window/version은 재처리하지 않는다. ingress의 `succeeded`는 Pi pending 판정으로 쓰지 않는다. |
| `run-id` | 사람이 승인한 한 실행의 안정적인 식별자다. 동일 run-id는 동일 manifest digest·source snapshot·image·model/prompt/extractor version에만 재사용한다. 내용이 달라지면 거부하고 새 run-id를 요구한다. 재호출마다 자동 생성되는 임의 ID를 재시도용 run-id로 오인하지 않는다. |
| `dry-run-select` | CouchDB와 checkpoint를 읽기만 한다. **lease 획득, checkpoint/PG 쓰기, Neo4j 연결·쓰기, 모델 호출을 하지 않는다.** 실제 selector로 선택 수와 제외 사유별 수, opaque session refs, source revision을 출력하고 선택 결과 digest를 만든다. |

사전 승인 manifest는 `run-id`, 허용 project/provider, 정확한 세션 allowlist, source revision/hash, selector 버전, image digest/source SHA, 모델·prompt·extractor 버전, 예상 session/window/model-call 상한, 목표 DB fingerprint, backup ID, 승인자/시각을 묶는다. dry-run 결과 digest가 승인 manifest와 다르면 실행하지 않는다.

## 5. 실행 순서

### A. 사전 확인 — 읽기 전용

1. 코드 branch/PR, 테스트 결과, image SHA와 실제 배포 산출물을 대조한다. 소스 테스트가 검증하지 않은 runtime image로 실행하지 않는다.
2. CouchDB selector가 정상/영구 격리/보류 상태를 구별하는지, pagination이 끝까지 진행되는지 확인한다. selector 전체 스캔은 제한된 페이지와 명시적 project·세션 범위를 써야 한다.
3. graph-trigger가 계속 0인지 올바른 Kubernetes context에서 읽기 전용으로 확인한다. Pi 백필 writer는 별도 one-shot Job/CLI여야 하며, production trigger replica를 변경하지 않는다.
4. model endpoint·계정의 현재 사용 한도, 요청 제한, 예상 호출 수 및 비용 여부를 확인한다. 비용 또는 현재 한도를 확인할 수 없으면 실행 승인을 받지 않는다.
5. 정상/영구 격리/보류 후보 수와 Pi checkpoint의 pending/completed 수를 별도로 집계한다. 서로 다른 수를 임의로 같다고 간주하지 않는다.

### B. dry-run-select와 승인

1. 승인 후보 20개를 **한 프로젝트**에서 고른다. 짧고 긴 세션, compaction/residual, tool evidence가 있는 세션 등 검증 계획이 요구하는 유형을 포함한다.
2. `dry-run-select`를 실행해 manifest의 정확한 20개와 일치하는지 확인한다. 19/21개, 다른 revision, 미승인 project, 누락 evidence, 또는 보류 후보가 섞이면 실행하지 않는다.
3. dry-run의 선택 결과 digest, 후보/보류/영구 제외 수, source snapshot 완전성, 모델 호출 상한, DB fingerprint를 승인 기록에 첨부한다. dry-run은 라이브 쓰기 승인이 아니다.
4. 첫 쓰기 전 PostgreSQL Pi checkpoint/durable extraction과 Neo4j 대상의 일관된 backup을 확보한다. 제한된 저장소에 두고 격리된 복원 시험을 통과시킨다. 공유 DB에 새로 들어온 다른 writer의 데이터를 잃을 수 있는 단순 backup restore는 rollback으로 승인하지 않는다.
5. production pilot은 별도의 명시적 승인 후에만 가능하다. 이 runbook과 구현 PR의 존재만으로는 승인되지 않는다.

### C. 20-session pilot

1. 한 번에 하나의 run과 한 개의 session을 처리한다. `run-id`와 manifest를 고정하고, pending-only 결과를 다시 검증한다.
2. 한 세션 안에서는 source ordinal/UTF-8 범위 순서를 지키고 compaction 경계를 합의된 window 규칙대로 처리한다. 모든 prompt·작업·응답 turn과 관련 tool evidence가 대상 또는 검증된 근거로 빠짐없이 반영되어야 한다.
3. 각 window는 추출 결과 공개 안전성 검사 → 정확한 evidence range/hash 검증 → PG durable extraction/commit → Neo4j stage/promote 순서로 처리한다. PG commit 전 cursor를 전진시키지 않는다.
4. 첫 실패에서 run을 멈추고 부분 성공을 보고한다. 별도의 승인 없이 나머지 20개를 계속 처리하지 않는다. 미완료 항목은 pending 상태로 남기고, 원인 분류 후 동일 manifest로 재개하거나 수정된 manifest에 새 run-id를 사용한다.
5. pilot data가 사용자 조회에 보이지 않도록, 격리된 Neo4j 대상 또는 검증된 project/read feature gate를 먼저 마련한다. 현재 구현이 Pi 승격 데이터를 실제 `brain.resolve`에서 가릴 수 없으면 production pilot은 **NO-GO**다.

### D. pilot 이후 프로젝트별 확장

1. 20개 pilot의 source 커버리지, evidence 정확도, 실제 검색 품질, idempotency/restart/DB 오류 복구, 비용·속도·무누출 결과를 검증 담당이 통과시킨다.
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
- 서비스별: 실제 `brain.resolve`/recall의 project·session·provider·시간·`as_of` 범위, 응답 provenance, evidence 유효성 및 응답 시간. health/readiness만으로 검색 성공을 선언하지 않는다.
- 개인정보: 로그·보고서에 원문, 인용문, tool 출력, 경로, credential이 없는지 확인한다. 결과는 허용된 opaque references와 집계만 남긴다.

### 각 pilot/확장 batch의 PASS

- allowlist와 실제 선택 결과가 정확히 일치하고, 미분류·영구 제외·보류 이유가 손실 없이 구분된다.
- 모든 대상 원천 범위가 완전하고 잘리지 않았으며, prompt/work/response와 tool evidence의 호출-결과 연결이 쿼리 정답과 맞는다.
- PiSupport의 근거 위치/해시가 원천 범위와 일치한다. 응답 근거가 없거나 검증 실패한 fact가 조회에 노출되지 않는다.
- 재실행, 중단 후 재개, 동시 실행 거부 및 PG commit 후 Neo4j 실패를 포함한 idempotency/복구 테스트가 통과한다.
- `DatabaseError`가 설명되지 않은 채 남지 않고, model 호출·비용·rate limit이 계획 상한 이내다.
- 실제 `brain.resolve`가 요구한 자연어 질의와 project/session/provider/time/`as_of` 조건을 만족한다. legacy Episodic을 decoy로 둔 검사에서도 그 결과를 읽거나 fallback으로 사용하지 않는다.
- 커버리지·운영 수용을 구현 revision, 테스트 revision, image digest 및 결과와 함께 기록한다. synthetic `pi-pilot` PASS만으로는 live CouchDB→Pi 준비 PASS를 주지 않는다.

## 8. Cutover와 rollback

### Cutover gate

1. 모든 해당 project의 정상 세션 coverage와 미완료/보류 사유를 대조한다.
2. 프로젝트별 query acceptance와 evidence/provenance 검증을 통과한다.
3. Pi read path가 legacy Episodic을 절대 조회하지 않는지 확인한다.
4. 새 Pi 결과를 project 단위로 노출하는 읽기 gate와 즉시 끌 수 있는 방법을 읽기 전용 설정 확인으로 검증한다.
5. 변경 전 승인에는 정확한 revision/image, 영향 project, backup ID, rollback 경로와 사용자 노출 영향을 명시한다. 현재 이 변경은 금지되어 있다.

### 중단·rollback 순서

1. 모델 호출과 추가 backfill을 멈춘다. graph-trigger replicas는 0으로 유지한다.
2. run을 `stopped/partial`로 표시하고 마지막으로 확인된 manifest, checkpoint cursor, committed/promoted windows와 불명 상태를 보존한다. checkpoint를 초기화하거나 파일·노드를 일괄 삭제하지 않는다.
3. 아직 조회 cutover 전이면 Pi 결과 노출을 계속 막는다. 재시도는 PG/Neo4j 상태를 먼저 읽고 안정 operation으로 복구한다.
4. cutover 후 문제가 나면 project/read gate를 끄고, **검증된 비-Episodic 기존 조회 경로**로 되돌린다. 그런 경로가 없으면 Pi 의미 검색을 unavailable로 표시하고 추정 답을 내지 않는다.
5. 공유 Neo4j 전체를 pre-run backup으로 복원하지 않는다. 동시 writer의 새 데이터를 잃을 수 있다. Pi 전용 공간의 run-owned 데이터만 정리할 수 있는 소유권·참조 검증과 별도 승인이 확인될 때만 삭제한다. 그렇지 않으면 읽기만 차단하고 데이터를 격리 보존한다.
6. restore가 불가피하면 모든 writer를 동결하고 정확한 target fingerprint 및 복원 시점의 손실 범위를 확인한 별도 승인 절차로 수행한다. 현재 턴에서 restore/삭제는 실행하지 않는다.

## 9. 승인 Gate 및 즉시 중단 조건

### Gate

- **G0 — 구현/검증**: 구현 PR SHA, validator test plan/결과, 전체 관련 CI, known `DatabaseError` 원인과 fix, exact CLI contract를 고정한다.
- **G1 — 선택**: read-only dry-run-select, allowlist, pending-only, run-id fingerprint, selector 수렴성을 동일 manifest에서 검증한다.
- **G2 — 격리·복원**: isolated Neo4j/PG 대상과 복원 rehearsal, log redaction, model quota/cost 확인을 통과한다.
- **G3 — 20-session pilot**: production write/live import에 대한 별도 명시 승인 후에만 실행하고, 첫 오류에서 멈춘다.
- **G4 — project 확장**: 직전 project의 커버리지·품질·오류·비용을 닫고 다음 project/run을 별도 승인한다.
- **G5 — read cutover**: 비-Episodic fallback, project read gate, rollback을 검증한 뒤 별도 승인한다.

승인 요청은 한 번의 변경 패키지에 대상·효과·비용/다운타임·데이터 영향·backup/restore·정확한 명령/manifest·중단 기준·사후 확인을 포함한다. 승인 범위가 달라지면 다시 승인받는다.

### 중단 조건

- 선택 집합이 allowlist/dry-run digest와 불일치하거나 source revision이 실행 중 변경됨.
- source completeness, redaction, tool evidence association 또는 evidence hash 검증 실패.
- 어떤 대상 데이터가 legacy Episodic에서 유입되거나 fallback 됨.
- 예상치 못한 project/provider, 동시 writer/lease 충돌, unexplained `DatabaseError`, commit outcome 불명.
- model 비용·quota·속도 상한 초과, 비밀/원문 로그 노출, graph 결과가 검증 전 사용자에게 보임.
- backup 복원 시험 실패, Pi run-owned 데이터와 기존 그래프 데이터의 삭제 경계를 증명하지 못함.
- Kubernetes context/target/image digest를 특정하지 못함. 이 경우 live mutation은 진행하지 않는다.

## 10. 현재 남은 Blocker

1. OMP 구현 결과가 아직 확정되지 않았다. 실제 CouchDB 정상 세션 feeder, eligible snapshot 선정, tool evidence 포함/연결, query 필터/회수 경로를 구현 PR에서 확인해야 한다.
2. validator의 테스트 계획/실행 결과가 아직 도착하지 않았다. 특히 real source fixture 계약, tool evidence, `brain.resolve` recall, allowlist/pending-only/run-id/dry-run-select, DB 실패·재개·중복 경계가 필요하다.
3. 현재 Pi backfill 인터페이스에서 네 가지 실행 통제와 CouchDB 직접 source selection을 확인하지 못했다. 구현 완료 전 실제 명령을 만들거나 run을 시작하지 않는다.
4. Pi 승격 결과를 pilot 중 일반 조회에서 격리할 수 있는지, 기존 Pi/GraphFirst resolver가 어떤 결과를 노출하는지 검증되지 않았다. 격리 또는 읽기 gate가 없으면 production pilot NO-GO다.
5. live Kubernetes context가 이 세션에 없어 replicas 0을 직접 검증하지 못했다. 이 runbook 작성 자체는 어떠한 cluster 리소스도 변경하지 않았다.
6. LBrain MCP project memory를 이 세션에서 호출할 수 없어 저장소/PR/사용자 제공 상태를 근거로 설계했다. memory read를 수행했다고 주장하지 않는다.

## 11. 실행 증거 기록 양식

각 run은 제한된 private evidence 저장소에 아래 항목을 남긴다. 보고서에는 개인 식별자나 source body를 복사하지 않는다.

- run-id, manifest digest, 승인 기록 참조, code SHA, image digest
- project/provider 범위, selector/allowlist version, dry-run digest, 후보·선택·보류·영구 제외 집계
- backup IDs와 isolated restore 결과, target fingerprint
- 처리/실패/중복/재사용/보류 window 집계, model RPC·지연·rate-limit 집계
- PG checkpoint 및 Neo4j operation 상태, 원천-graph coverage 및 evidence QA 결과
- 시작/종료 시각, 중단 사유, rollback/cutover 상태와 다음 승인 gate
