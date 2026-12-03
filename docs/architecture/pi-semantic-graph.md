# Pi 시멘틱 그래프 계약

상태: 목표 계약 및 검증 계획. 구현 후보는 [PR #507](https://github.com/pureliture/neurons/pull/507)의 `feat/pi-semantic-graph`, head `5b351380600e19642b010d2d63f24887895b97e8`이다. 문서 브랜치 기준은 `origin/main`의 `2139121035d553489a27a02d8cecdd9e55903906`이며 구현 후보는 아직 merge되지 않았다. 최종 커밋은 package depth lint의 `PI_COMPACT_SUBPACKAGE_MODULES`에 `couchdb_backfill`, `couchdb_feed`, `timeline`을 추가한다. 이 문서의 목표는 운영 완료의 증거가 아니다.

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
| `PiFact` | 주체·관계·대상과 서술, 발생 또는 주장 시점, 현재성 및 충돌 상태를 담는 파생 주장. 프롬프트, 작업, 응답의 역할과 순서를 구분할 수 있어야 한다. |
| `PiSupport` | fact/entity와 redacted 원천의 검증 가능한 연결. source ordinal, UTF-8 범위, 인용 해시, 관측 시점 및 시간 품질과 유효·분쟁 상태를 보존한다. tool 결과는 해당 호출/작업의 support로 연결한다. |

구현 후보는 `PiSession`과 `PiEvent` timeline을 추가해 `prompt`·`work`·`response`를 구분하고, tool evidence를 `work` 이벤트에 반영한다. `HAS_EVENT`가 세션에 이벤트를 연결하며 `NEXT`는 prompt/response 경로에만 적용된다. tool evidence에는 신뢰할 수 있는 turn ordinal이 없어 작업과 대화 사이의 정확한 순서를 주장할 수 없다.

각 결과에서 project, provider, session 참조, source revision/window, 원천 내 위치와 시점을 안전하게 추적할 수 있어야 한다. 발생 시각과 처리 시각을 혼동하지 않고, 누락·불확실한 시각은 알 수 없다고 표시한다. tool 호출, 인자나 명령, 편집 대상과 결과의 연결이 불가능하면 추측하지 않고 evidence 누락으로 표시한다. 원문 공개 여부는 접근 권한과 redaction 정책을 따른다.

## 조회 계약

`brain.resolve` 및 recall의 목표 입력은 자연어 질의와 project 범위이며, 필요할 때 session, provider, 시간 범위 또는 `as_of`, 현재/과거 상태 및 결과 제한을 지정한다. 지원하지 않는 필터는 무시하지 않고 명시적으로 알린다. 결과는 관련 fact와 작업 맥락, 사용자 요청·에이전트 작업·응답의 구분, 유효한 evidence 참조, session/project/provider/시점 provenance, 현재성·충돌·시간 불확실성을 표시한다. 결과가 없거나 evidence를 검증할 수 없으면 그 상태를 드러내고 추정으로 채우지 않는다.

파생 `session_graph` 결과는 권위 card와 구분한다. 호출자가 확인할 수 있는 안전한 evidence 식별자와 위치를 제공하되, raw tool 출력이나 원문을 무조건 노출하지 않는다. tool 결과가 실패를 보여주면 실패로 표시하고, 호출만 확인되면 실행 결과까지 확인된 것처럼 말하지 않는다. 단일 세션과 여러 세션의 결과가 섞일 때 각각의 provenance를 유지한다.

### 구현 후보와 목표의 차이

PR #507은 CouchDB feed/backfill, prompt/work/response timeline, PiSupport evidence, query resolver 및 graph adapter를 구현했다. `PiFact`는 PG에 commit된 support를 검증해 파생 `session_graph` 항목으로 노출하고, timeline은 별도의 `session_event`로 노출한다. Timeline 이벤트의 fact 연결은 commit 시점 승격과 active/non-disputed support 필터에 의존하며 조회마다 별도 PG 재검증을 수행하지 않는다. Pi 추출 자체의 `--no-tools`는 **추출 모델의 도구 사용 금지**다.

남은 차이는 다음과 같다.

- `brain.query`의 session filter는 지원하지 않는다. 반환된 session provenance가 필터 지원을 뜻하지는 않는다. provider·시간 범위 등 목표 필터도 각각의 공개 계약과 동작 검증이 필요하다.
- `PiFact`에는 `role`, `action_kind`, `call_ref`, `outcome`이 노출되지 않는다. 현재 구분은 timeline 이벤트로 대체하며, timeline이 모든 호출과 결과의 정확한 연결이나 순서를 보장하지는 않는다.
- 원천 chunk의 canonical role 구조가 없으면 `role_structure_missing`으로 제외한다. 역할을 추측하지 않는 안전한 동작이지만 정상 CouchDB 세션 전체를 조회한다는 목표에는 공백이다.
- live CouchDB/PG/Neo4j에서의 적재·조회, 실제 tool evidence 연결 및 시멘틱 품질은 미검증이다. 정적 코드와 fixture만으로 정상 세션 전체 커버리지를 주장하지 않는다.

## 운영 runbook

아래는 향후 승인된 환경에서의 절차이며, 이 문서 작성은 production 쓰기나 live import의 승인이 아니다.

1. 대상 source revision, 정상/영구 격리 판정, project·provider·session 범위, redaction 및 증거 접근 정책을 확인한다. 미확인 항목은 보류한다.
2. 격리된 synthetic pilot에서 사용자 요청 → tool call/명령/편집 → tool 결과 → 응답의 연결과 재시도·실패 경계를 검사한다. 기존 `pi-pilot`은 in-memory fake 기반이므로 실제 CouchDB, Pi 모델, PG 또는 Neo4j의 end-to-end 증명이 아니다.
3. 승인된 제한된 allowlist와 pending-only 선택을 계획하고, 선택 결과가 정확히 일치하는지 실행 전 확인한다. 이미 완료된 source revision은 재처리하지 않고 변경된 revision, 실패 및 보류를 구별한다. 현재 Pi backfill에 이 선택 기능이 제공되는지는 확인되지 않았으므로 보장된 CLI 옵션으로 취급하지 않는다.
4. 승인 후에만 한정된 backfill을 수행하고 각 window의 checkpoint, commit, 승격과 조회 결과를 확인한다. 누락된 source, evidence 불일치, 실패·분쟁 support, lease 또는 PG 검증 오류는 성공으로 처리하지 않는다. 동일 조건의 재실행으로 중복이나 누락이 생기지 않는지도 확인한다.
5. pilot의 정성 수용을 통과하고 운영자가 범위를 승인한 뒤 단계적으로 확대한다. 실패 시 새 처리와 Pi 조회 노출을 중지하고 이전에 검증된 읽기 경로로 되돌린다. source와 checkpoint를 보존하고 영향 범위 및 미완료 window를 기록한다. 그래프 삭제나 checkpoint 되감기는 별도 복구 계획과 승인 없이 실행하지 않는다. legacy Episodic으로 되돌리지 않는다.

## 검증과 수용

각 질의는 정답이 알려진 redacted fixture 또는 접근이 승인된 정상 세션에 대해 수행하고, 답변과 원천 evidence를 대조한다. PASS는 다음 모든 항목을 충족할 때만 부여한다. 해당 단계가 미실행 또는 확인 불가라면 미검증으로 기록한다.

| 정성 질의 | PASS 기준 |
| --- | --- |
| 사용자가 무엇을 요청했나? | 요청의 의미와 해당 user turn provenance가 맞고 agent의 주장과 혼동하지 않는다. |
| 에이전트가 어떤 명령이나 tool을 사용하고 무엇을 편집했나? | 실제 작업과 대상을 구별하고 해당 호출/편집 근거와 순서를 제시한다. |
| 그 작업의 결과는 무엇이었나? | 해당 tool 결과를 호출과 연결하고 성공·실패·결과 없음의 차이를 보존한다. |
| 에이전트가 최종적으로 무엇이라고 답했나? | 응답과 선행 작업·결과를 구분하며 관련 evidence를 제시한다. |
| 같은 주제의 다른 session/provider/project는? | 지정한 범위만 반환하고 각 결과의 출처를 구별한다. |
| 과거 시점에는 무엇이 알려졌고 이후 무엇이 바뀌었나? | `as_of`와 현재성·충돌·시간 불확실성을 보존하며 미래 사실을 과거에 투영하지 않는다. |
| evidence가 없거나 분쟁·검증 실패라면? | 근거 없는 fact를 확인된 사실로 노출하지 않고 누락·오류를 명시한다. |
| 정상 세션과 영구 격리 세션은? | 정상 세션은 대상이 되고 영구 격리는 제외되며, 미처리·판정 불명은 조용히 제외하지 않는다. legacy Episodic 결과가 성공 근거로 섞이지 않는다. |

pilot의 합성 검증, 구현 branch 테스트, 실제 CouchDB readback 및 운영 적용은 서로 다른 증거다. 각각 revision, 환경, 실행 범위와 결과를 따로 기록한다. 아직 확인되지 않은 항목은 PASS로 승격하지 않는다.

- 구현 PR #507의 head `5b351380600e19642b010d2d63f24887895b97e8`: 보고된 PR Pi tests는 **152 passed**, graph/runtime tests는 **74 passed**다.
- fixture 검증 보고: resolver lane **15/15 PASS**. `brain.query` lane은 **14/15 CONDITIONAL**, 나머지 `as_of` 사례는 **UNVERIFIED**다. 이는 fixture 범위의 결과이며 live 데이터나 운영 적용의 PASS가 아니다. 이 문서 갱신에서 해당 검증을 재실행하지 않았다.
- CI: 해당 head의 [Tests run 47004129507](https://github.com/pureliture/neurons/actions/runs/47004129507)은 `worker pytest`를 포함한 모든 job이 PASS했다. PR #507의 mergeState는 확인 시점에 `CLEAN`이다. CI 환경의 성공은 실제 운영 CouchDB/PG/Neo4j 경로의 검증을 뜻하지 않는다.
- 기존 `origin/main` 기준 `pi-pilot --case all`: 합성 fake 환경의 모든 사례가 `ok`였다. 실제 CouchDB, 모델 또는 저장소의 end-to-end 증명은 아니다.
- Live 검증: **미수행·미검증**. 구현 PR은 merge되지 않았으며 production backfill이나 live import의 성공을 주장하지 않는다.
