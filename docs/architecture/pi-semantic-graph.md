# Pi 시멘틱 그래프 계약

상태: 목표 계약 및 검증 계획. 확인된 구현 후보는 [PR #507](https://github.com/pureliture/neurons/pull/507)의 `feat/pi-semantic-graph`, head `2d997281ed7cac59847102eddcb2a6efc8244258`이다. 문서 브랜치 기준은 `origin/main`의 `2139121035d553489a27a02d8cecdd9e55903906`이며 구현 후보는 아직 merge되지 않았다. fixture와 제한된 live read 결과는 아래와 같이 구분하며, 전체 목표나 운영 적용의 완료를 뜻하지 않는다.

## ADR: 목적과 경계

정상 CouchDB 세션에서 사용자의 프롬프트, 에이전트의 작업(tool call, 명령, 편집), 에이전트의 응답을 Pi 그래프로 시멘틱 조회한다. tool 결과는 작업과 연결된 evidence로 포함한다. 결과를 근거로 작업 성공을 단정하지 않으며, 실패와 불확실성도 보존한다. 그래프는 세션에서 유도된 검색 표현이고 원본이나 사용자 승인 결정의 권위가 아니다.

선택한 흐름은 `CouchDB 정상 세션 → redacted source와 provenance 확인 → 순서 있는 window → Pi 추출 및 evidence 검증 → PG checkpoint/commit → Neo4j Pi graph 승격 → brain.resolve/recall`이다. CouchDB와 서버 측 상태는 원천 및 처리 경계를 제공하며, 조회 시 각 fact의 유효한 support를 확인한다. `dendrite`는 수집·전송 thin client이며 그래프 구축의 소유자가 아니다.

legacy Episodic은 이 목표의 입력, fallback, 결과 근거 또는 성공 판정에 사용하지 않는다. 기존 호환 타입이나 이름이 코드에 존재한다는 사실은 legacy 데이터를 사용해도 된다는 뜻이 아니다.

## 범위와 제외

- 대상은 정상적으로 식별되고 필요한 원천·순서·redaction provenance를 확인할 수 있는 CouchDB 세션이다. 정상 세션 전체가 목표이며 특정 provider나 프로젝트 샘플만을 최종 범위로 축소하지 않는다.
- 영구 격리된 세션은 대상에서 제외한다. 일시 오류, 미처리, 원천 누락 또는 판정 불명은 영구 격리로 간주하지 않고 별도 보류 및 사유로 남긴다. 격리 해제나 재분류는 별도 절차다.
- raw transcript, 비밀, 운영 식별자 및 무관한 개인 정보는 공개 문서나 보고서에 싣지 않는다. 정량 지표는 수용 요건이 아니다.
- 이 계약은 전체 CouchDB 완전성, 모든 provider의 원천 보존, production 적용을 이미 입증하지 않는다.

## 데이터 모델과 provenance

| 개념 | 의미와 요구사항 |
| --- | --- |
| `PiOperation` | 세션의 특정 source revision과 window에 대한 추출·승격 단위. project, session 식별 참조, provider, window, extractor/prompt 버전, 처리 상태를 추적한다. 재시도 및 중단 복구에서 같은 처리와 새 source revision을 구별한다. |
| `PiEntity` | 작업·대상·개념 등의 정규화된 식별과 유형. 서로 다른 project 또는 근거 없는 동명이인을 합치지 않는다. |
| `PiFact` | 주체·관계·대상과 서술, 발생 또는 주장 시점, 현재성 및 충돌 상태를 담는 semantic fact lane의 파생 주장. 역할·작업 메타데이터는 timeline에서 다룬다. |
| `PiSupport` | fact/entity와 redacted 원천의 검증 가능한 연결. source ordinal, UTF-8 범위, 인용 해시, 관측 시점 및 시간 품질과 유효·분쟁 상태를 보존한다. tool 결과는 해당 호출/작업의 support로 연결한다. |

`PiTimelineEvent`는 `role`, `action_kind`, `call_ref`, `outcome`의 소유 lane이다. `PiFact`에 이 필드를 중복 추가하지 않는다. 구현 후보는 `PiSession`과 `PiEvent` timeline으로 `prompt`·`work`·`response`를 구분하고 tool evidence를 `work` 이벤트에 반영한다. `agent_knowledge_document.v2`의 `## Transcript` JSONL에 tool call/output이 있으면 이를 직접 읽어 evidence를 생성하며 별도의 bundle body는 필수가 아니다.

목표 계약에서 `call_ref`는 동일 tool call과 그 result 또는 failure를 연결한다. 확인 가능한 연결 근거가 없으면 누락으로 표시한다. `NEXT`는 근거 있는 순서 관계만 표현한다. turn ordinal이 없으면 tool event와 대화의 선후를 날조하지 않으며, `call_ref`로 연결된다는 사실만으로 전체 timeline 순서가 증명되지는 않는다. 확인된 구현 후보의 `NEXT`는 prompt/response 경로에만 적용된다.

각 결과에서 project, provider, session 참조, source revision/window, 원천 내 위치와 시점을 안전하게 추적할 수 있어야 한다. 발생 시각과 처리 시각을 혼동하지 않고, 누락·불확실한 시각은 알 수 없다고 표시한다. tool 호출, 인자나 명령, 편집 대상과 결과의 연결이 불가능하면 추측하지 않고 evidence 누락으로 표시한다. 원문 공개 여부는 접근 권한과 redaction 정책을 따른다.

## 조회 계약

`brain.resolve` 및 recall의 목표 입력은 자연어 질의와 project 범위이며, 필요할 때 session, provider, 시간 범위 또는 `as_of`, 현재/과거 상태 및 결과 제한을 지정한다. 지원하지 않는 필터는 무시하지 않고 명시적으로 알린다. 결과는 관련 fact와 작업 맥락, 사용자 요청·에이전트 작업·응답의 구분, 유효한 evidence 참조, session/project/provider/시점 provenance, 현재성·충돌·시간 불확실성을 표시한다. 결과가 없거나 evidence를 검증할 수 없으면 그 상태를 드러내고 추정으로 채우지 않는다.

`brain.query`와 `brain.resolve`는 동일한 `session_id_hash` 필터 계약을 따른다. 빈 값은 필터 미적용이며 지정값은 `sha256:` 뒤 소문자 16진수 64자리 형식을 검증한다. 필터가 지정되면 일치하는 session provenance가 확인된 항목만 반환하고 provenance가 없거나 다른 항목은 제외한다.

기존 PiFact role 질의 5개는 `PiTimelineEvent`로 라우팅한다. 역할·작업·호출·결과 질의는 timeline에서 답하고, 의미상의 사실 질의는 PiFact lane을 사용한다. lane을 바꾸더라도 원천과 evidence를 보존하며, 실제 순서나 결과가 불명인 경우 이를 표시한다.

파생 `session_graph` 결과는 권위 card와 구분한다. 호출자가 확인할 수 있는 안전한 evidence 식별자와 위치를 제공하되, raw tool 출력이나 원문을 무조건 노출하지 않는다. tool 결과가 실패를 보여주면 실패로 표시하고, 호출만 확인되면 실행 결과까지 확인된 것처럼 말하지 않는다. 단일 세션과 여러 세션의 결과가 섞일 때 각각의 provenance를 유지한다.

### 구현 후보와 목표의 차이

PR #507은 CouchDB feed/backfill, prompt/work/response timeline, PiSupport evidence, query resolver 및 graph adapter를 구현했다. `PiFact`는 PG에 commit된 support를 검증해 파생 `session_graph` 항목으로 노출하고, timeline은 별도의 `session_event`로 노출한다. Timeline 이벤트의 fact 연결은 commit 시점 승격과 active/non-disputed support 필터에 의존하며 조회마다 별도 PG 재검증을 수행하지 않는다. Pi 추출 자체의 `--no-tools`는 **추출 모델의 도구 사용 금지**다.

남은 차이는 다음과 같다.

- session filter와 timeline 라우팅·`call_ref`/`NEXT`/`as_of`는 아래 fixture 검증 결과에 한해 PASS다. provider·시간 범위 등 다른 목표 필터와 실제 work evidence의 연결은 각각 별도 검증이 필요하다.
- `PiFact`에 역할 필드를 추가하지 않는 것은 확정 계약이다. timeline은 근거가 없는 호출·결과의 연결이나 순서를 보장하지 않는다.
- 원천 chunk의 canonical role 구조가 없으면 `role_structure_missing`으로 제외한다. 역할을 추측하지 않고 원천에 근거한 re-import 또는 ledger repair 대상으로 남긴다. 복구와 재처리 완료 전까지 정상 세션 전체 조회에는 공백이 있다.
- 제한된 v2 live read에서 prompt/work/response와 별도의 Neo4j fact 조회는 PASS했다. 이전에 work 원천을 찾지 못한 세션은 별도 gap으로 남는다. PG promotion, 전체 시멘틱 품질과 전체 커버리지는 이 read만으로 입증되지 않는다.

## 운영 runbook

아래는 향후 승인된 환경에서의 절차이며, 이 문서 작성은 production 쓰기나 live import의 승인이 아니다.

1. 대상 source revision, 정상/영구 격리 판정, project·provider·session 범위, redaction 및 증거 접근 정책을 확인한다. 미확인 항목은 보류한다.
2. 격리된 synthetic pilot에서 사용자 요청 → tool call/명령/편집 → tool 결과 → 응답의 연결과 재시도·실패 경계를 검사한다. 기존 `pi-pilot`은 in-memory fake 기반이므로 실제 CouchDB, Pi 모델, PG 또는 Neo4j의 end-to-end 증명이 아니다.
3. live 검증에 앞서 G1 selector의 session allowlist, run-id, dry-run-select와 `--require-tool-evidence` 계약을 확인한다. dry-run 선택 결과가 승인된 대상과 정확히 일치하는지 검증하고 pending-only로 완료된 source revision을 재처리하지 않는다. 기본 prompt/response fallback과 tool evidence 필수 G1 선택을 구분한다.
4. G1을 통과한 뒤 승인된 정상 세션 5개에 대해 먼저 read-only로 source와 선택·provenance를 확인한다. 미확인 또는 격리 대상은 보류한다. 그 다음 별도 승인된 격리 pilot에서만 쓰기·조회와 evidence를 검증한다. read-only 점검은 pilot 성공이나 live import의 증거가 아니다.
5. 이후 승인된 범위에서만 backfill하며 각 window의 checkpoint, commit, 승격과 조회 결과를 확인한다. 누락된 source, evidence 불일치, 실패·분쟁 support, lease 또는 PG 검증 오류는 성공으로 처리하지 않는다. 동일 조건의 재실행으로 중복이나 누락이 생기지 않는지도 확인한다.
6. pilot의 정성 수용을 통과하고 운영자가 범위를 승인한 뒤 단계적으로 확대한다. 실패 시 새 처리와 Pi 조회 노출을 중지하고 이전에 검증된 읽기 경로로 되돌린다. source와 checkpoint를 보존하고 영향 범위 및 미완료 window를 기록한다. 그래프 삭제나 checkpoint 되감기는 별도 복구 계획과 승인 없이 실행하지 않는다. legacy Episodic으로 되돌리지 않는다.

### Work evidence 복구 조건

v2 transcript에 tool call/output이 있으면 bundle body 없이도 work evidence를 만들 수 있다. 해당 원천과 유효한 bundle이 모두 없어서 work가 누락되었다면 `work=0`은 성공이 아니라 `FAIL_WORK_MISSING`/`work_unavailable`이다. prompt/response만으로 tool 결과를 복원하거나 역할을 추측하지 않는다. 그런 세션의 복구에는 대상 session에 대응하는 접근 가능한 provider 원천 또는 검증 가능한 tool evidence를 가진 ledger/source가 필요하다. 이전 점검 대상에서는 provider 원천이 없고 조회한 PG ledger의 transcript/tool tables도 비어 있어 그 관찰만으로 복구할 수 없었다.

원천이 확보되면 대상 session과 source revision, redaction 및 provenance를 확인하고 session 한정 repair dry-run의 선택·누락 결과를 검토한다. 실제 re-import/ledger repair, CouchDB 등의 production 쓰기 및 후속 격리 pilot은 범위와 rollback을 확정한 별도 승인 후에만 수행한다. 복구 후에는 유효한 tool call/result/failure evidence와 조회 연결을 다시 검증해야 work를 PASS로 바꿀 수 있다. 원천이 없거나 승인·검증이 미완료면 gap을 유지한다.

## 검증과 수용

각 질의는 정답이 알려진 redacted fixture 또는 접근이 승인된 정상 세션에 대해 수행하고, 답변과 원천 evidence를 대조한다. PASS는 다음 모든 항목을 충족할 때만 부여한다. 해당 단계가 미실행 또는 확인 불가라면 미검증으로 기록한다.

| 정성 질의 | PASS 기준 |
| --- | --- |
| 사용자가 무엇을 요청했나? | 요청의 의미와 해당 user turn provenance가 맞고 agent의 주장과 혼동하지 않는다. |
| 에이전트가 어떤 명령이나 tool을 사용하고 무엇을 편집했나? | timeline에서 작업과 대상을 구별하고 호출/편집 근거를 제시한다. 순서는 근거가 있을 때만 제시한다. |
| 그 작업의 결과는 무엇이었나? | 근거 있는 `call_ref`로 tool call과 result/failure를 연결하고 성공·실패·결과 없음의 차이를 보존한다. 연결 근거가 없으면 누락을 표시한다. |
| 에이전트가 최종적으로 무엇이라고 답했나? | 응답과 선행 작업·결과를 구분하며 관련 evidence를 제시한다. |
| 같은 주제의 다른 session/provider/project는? | 지정한 범위만 반환하고 각 결과의 출처를 구별한다. |
| `brain.query`에서 session을 지정하면? | 유효한 hash에 일치하는 provenance만 반환하고 provenance 없는 결과와 다른 session을 제외한다. 잘못된 hash는 거부한다. `brain.resolve`와 일치한다. |
| PiFact role 질의 다섯 개는? | 다섯 질의가 `PiTimelineEvent`로 라우팅되고 PiFact에 중복 역할 필드가 추가되지 않는다. |
| 과거 시점에는 무엇이 알려졌고 이후 무엇이 바뀌었나? | `as_of`와 현재성·충돌·시간 불확실성을 보존하며 미래 사실을 과거에 투영하지 않는다. |
| evidence가 없거나 분쟁·검증 실패라면? | 근거 없는 fact를 확인된 사실로 노출하지 않고 누락·오류를 명시한다. |
| 정상 세션과 영구 격리 세션은? | 정상 세션은 대상이 되고 영구 격리는 제외되며, 미처리·판정 불명은 조용히 제외하지 않는다. `role_structure_missing`은 역할을 추측하지 않고 re-import/ledger repair 대상으로 남긴다. legacy Episodic 결과가 성공 근거로 섞이지 않는다. |

pilot의 합성 검증, 구현 branch 테스트, 실제 CouchDB readback 및 운영 적용은 서로 다른 증거다. 각각 revision, 환경, 실행 범위와 결과를 따로 기록한다. 아직 확인되지 않은 항목은 PASS로 승격하지 않는다.

- 구현 PR #507 최종 head `2d997281ed7cac59847102eddcb2a6efc8244258`: 보고된 fixture 검증은 resolver와 `brain.query` 각각 **16/16 PASS**, `call_ref`/`NEXT`/`as_of` **PASS**다. 이 문서 갱신에서 해당 검증을 재실행하지 않았다.
- CI: 최종 head의 check는 문서 갱신 시점에 일부 진행 중이며 전체 결과는 미확정이다. 이전 head의 PASS를 최종 head의 PASS로 취급하지 않는다.
- Atlas live read 보고: CouchDB의 제한된 v2 대상 세션에서 59개 chunk를 읽어 **prompt 27 / work 154 / response 67**, gaps `[]`, bundle 0으로 prompt/work/response **PASS**였다. Tool evidence는 v2 transcript의 tool call/output에서 직접 생성되었다. 이는 해당 source의 read 및 timeline 범위 결과다.
- 이전 별도 세션들의 prompt/response fallback은 PASS했으나 work는 `FAIL_WORK_MISSING`이었다. 조회한 bundle 표본의 body와 해당 provider 원천을 확보하지 못한 결과이며, v2 대상의 PASS가 이전 세션의 복구를 증명하지는 않는다.
- 별도의 live Neo4j `pi-lease-verify` read는 fact 3건으로 **PASS**했다. 조회한 PG `neuron_ledger`의 transcript/tool tables는 0 rows였으며 v2 CouchDB read 경로에는 PG가 필요하지 않다. 이 read 결과들은 PG checkpoint/commit·promotion의 end-to-end 성공을 증명하지 않는다.
- 기존 `origin/main` 기준 `pi-pilot --case all`: 합성 fake 환경의 모든 사례가 `ok`였다. 실제 CouchDB, 모델 또는 저장소의 end-to-end 증명은 아니다.
- PG promotion과 격리 pilot은 별도 검증 단계다. 제한된 read 결과와 fixture 결과를 production backfill/live import 성공으로 승격하지 않는다. 이전 work 누락 세션은 원천 복구와 재검증 전까지 **FAIL/gap**이다. 전달된 결과에 따르면 scoped bundle 실험은 rollback을 마쳤고 추가 production write나 merge는 없었다.
