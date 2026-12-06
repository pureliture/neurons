# Pi semantic graph 버전 격리와 전환 계약

상태: **구현 및 격리 환경 검증 완료, 운영 적용 미승인**. 이 문서는 운영 데이터의 변경이나 v2 실행을 승인하지 않는다. 기존 v1 데이터가 있는 project에 v2 writer를 실행해서는 안 된다. migration executor는 구현되어 disposable PostgreSQL·Neo4j 환경에서 검증됐지만, 운영 실행은 별도 승인 대상이다.

## 현재 충돌

`stable_operation_id`는 extractor와 prompt 버전을 포함하지만, Neo4j의 `PiFact`는 `(project, fact_id)`, `PiEntity`는 `(project, canonical_key)`로 합쳐진다. 같은 논리 ID가 다른 버전에서 나오면 operation, 속성 및 상태를 덮어쓸 수 있다. support 연결, 현재성 비교, 이전 support 비활성화, fact 조회와 timeline 부착에도 버전 경계가 없다. PG lease와 cursor는 `(project, session_id_hash)`로 공유된다. operation ID가 다른 것만으로 전체 격리가 보장되지 않는다.

## 목표 계약

- `version_key`는 `stable_pi_version_key`가 `["pi_version.v1", extractor_version, prompt_version]`의 canonical JSON을 SHA-256 해시한 값이다. 같은 쌍은 재실행해도 같고 한쪽이 다르면 달라야 한다. 배열 인코딩으로 extractor/prompt 경계와 구분자 모호성을 피한다. SHA-256 충돌은 불가능하다고 단정하지 않는다. 두 값은 비어 있거나 공백만 있어서는 안 되며, 승인된 식별자의 정확한 문자열을 사용한다. 대소문자·공백·Unicode 정규화나 암묵적 버전 변환은 하지 않는다. 모델명은 이미 생성된 operation의 정체성을 변경하지 않는다. 이 helper는 storage, reader 및 fencing 검증의 공통 version-key derivation 계약이다.
- `PiFact` identity는 `(project, version_key, fact_id)`, `PiEntity` identity는 `(project, version_key, canonical_key)`다. 같은 논리 ID의 v1/v2 node는 공존해야 한다. `PiOperation`과 `PiSupport`에도 version_key를 보존하고, support 관계는 동일 project와 version의 대상만 가리킨다.
- stage, promote, currentness, supersession, correction, support 비활성화 및 candidate 조회는 동일 version_key만 다룬다. 같은 version의 재실행은 안정적인 operation/support identity로 중복 없이 재개한다. 다른 version의 node, 속성, 관계와 상태는 바꾸지 않는다.
- reader와 timeline fact 부착은 project의 **단일 active version**을 명시적으로 사용한다. 버전 미지정, 미등록 또는 불일치는 fail-closed다. 단순히 중복 fact_id를 제거하거나 두 버전의 support를 합쳐서는 안 된다. source ordinal이 같은 다른 세션의 support도 결합하지 않는다.
- PG의 project별 version registry는 active version, write version 및 generation을 보유한다. lease 획득, durable 저장, cursor commit, 재개와 promotion은 동일 generation을 확인해야 한다. registry 확인과 변경에 대한 fencing은 DB 트랜잭션에서 원자적으로 이루어져야 한다. 검사와 쓰기 사이의 별도 read만으로 concurrent writer를 막는다고 주장하지 않는다.
- 프로젝트별 version 전환은 기존 cursor를 v2 완료 증거로 재사용하지 않는다. version별 cursor 또는 검증된 별도 재처리 계획이 필요하다. legacy writer가 generation 검사를 우회할 수 있으면 전환은 금지한다.
- 원문 `exact_quote`, transcript, secret은 graph, public report 또는 migration receipt에 기록하지 않는다. 기존 public-safe gate 및 evidence 검증은 유지한다.

### Support identity와 관계

`PiSupport`의 물리 identity는 기존 `(project, support_id)`를 유지한다. 현재 `pi_support_id`는 project, logical fact/entity ID, window, **operation ID**와 evidence 위치를 해시하고 operation ID는 extractor/prompt 버전을 포함한다. 따라서 지원 ID를 다시 만들어 legacy 참조를 바꾸지 않는다. 해시 충돌이나 기존 ID에 다른 payload가 있는 경우 덮어쓰지 않고 fail-closed로 중단한다.

모든 `PiSupport` node에는 검증된 operation의 `version_key` property를 명시적으로 저장한다. **support를 읽거나 바꾸는 모든 `MATCH`·`SET`·`DELETE`는 `(project, version_key, support_id)`를 함께 확인**한다. window 등으로 후보를 찾는 경우에도 먼저 후보 support ID를 확인한 뒤 동일한 세 값으로 다시 한정한다. stage의 identity `MERGE`는 기존 `(project, support_id)`를 유지하되, 기존 node를 만났을 때 그 version과 payload를 검증하기 전에는 `SET`이나 관계 변경을 하지 않는다. version 부재·불일치·동일 ID의 payload 충돌은 fail-closed다. 일반 stage·query·correction 경로에서 누락되거나 불일치한 version_key를 요청값으로 채우거나 교정해서는 안 된다. legacy backfill은 별도의 승인된 migration에서 provenance를 검증한 경우에만 수행한다.

stage 시 support, operation과 fact/entity의 project 및 version이 모두 같은지 검증하고 각각 해당 버전의 fact/entity에만 관계를 만든다. support 조회, timeline 부착, correction/dispute, supersession 및 비활성화도 동일한 세 값으로 한정하고 PG receipt와 operation ID를 확인한다. operation ID의 간접 버전 포함은 node property 및 각 접근의 version 검증을 대신하지 않는다. 기존 support에 버전을 부여할 때 operation provenance가 누락·불일치하면 임의 추론하지 않는다.

### PiSession, PiEvent와 timeline

`PiSession`은 `(project, version_key, session_id_hash)`, `PiEvent`는 `(project, version_key, event_id)`를 물리 identity로 사용한다. 논리 session/event ID는 유지하며 기존 v1 node에 검증된 v1 version_key를 추가한다. 새 버전의 structural event는 별도 node로 구성한다. 기존 v1 node, 관계, event ID와 공개 v1 read 결과를 보존한다. `HAS_EVENT`와 `NEXT`는 같은 project·version·session 안에서만 연결한다.

timeline stage·currentness 검사·promotion·fact 부착·event 조회도 active version과 generation을 명시적으로 전달한다. fact 부착은 event, support, fact, operation의 project·version·session과 PG 검증 support를 일치시킨다. event의 fact IDs, fact text 및 search text는 해당 버전의 projection에만 기록한다. event 또는 session에 version이 없거나 상이하면 legacy로 추정하거나 빈 성공으로 처리하지 않고 unavailable 오류로 실패한다. v1/v2의 논리 event ID가 같더라도 active version의 결과만 반환한다.

| 경로 | identity와 version 적용 | 불일치·migration 조건 |
| --- | --- | --- |
| PiSession stage·currentness·promotion | `(project, version_key, session_id_hash)`로 선택하고 상태와 source revision을 해당 version에만 기록한다. | version 부재·불일치 시 stage·promotion을 중단한다. |
| PiEvent stage·currentness·promotion | `(project, version_key, event_id)`로 선택하며 `HAS_EVENT`·`NEXT`는 동일 version/session만 연결한다. | node·관계의 version 부재·불일치 시 처리하지 않는다. |
| fact/entity support 및 event fact 부착 | `(project, version_key, support_id)`와 같은 version의 operation 및 fact/entity를 검증한다. event에 fact를 부착할 때는 session/ordinal과 PG 검증 support도 일치해야 한다. | 다른 version·session의 support 또는 PG receipt 불일치는 연결·search text 갱신 없이 실패한다. entity support를 fact support로 사용하지 않는다. |
| resolver fact/event query | 단일 registry snapshot의 active version/generation을 session·event·fact 조회 및 support 검증에 동일하게 전달한다. | registry 미등록·generation 변경·version 누락/불일치 시 응답을 폐기하고 unavailable로 반환한다. |
| session/event 및 관계 migration | 기존 v1 session/event와 관계를 보존하면서 operation·source provenance로 검증된 version만 추가한다. | 모호한 provenance, cross-version 관계 또는 identity 중복은 임의 보정 없이 중단한다. 검증 전 v2 복제나 reader 전환은 금지한다. |

### Resolver API와 caller

`PiGraphAdapter.search_context` 및 `get_episodes_by_ids`의 진입점은 PG project version registry에서 active version, write version, generation, registry_epoch를 읽고, 그 값을 fact 및 event 후보 조회와 PG support 검증에 일관되게 전달한다. 응답을 공개하기 전에 active/write/generation/registry_epoch 전체가 바뀌지 않았음을 재검증한다. 이중 저장소 사이에서 원자적 snapshot이 보장되지 않으므로 전환 중이거나 재검증이 실패하면 결과를 폐기하고 unavailable로 반환한다. 전환 중 자동으로 v1로 fallback하거나 v1/v2 support를 합성하지 않는다.

기존 caller의 논리 fact/event ID와 기본 응답 형태는 유지하되 한 요청은 단일 active version만 본다. 미등록 project, version 불일치, ambiguous identity 또는 registry 접근 실패는 성공한 빈 결과와 구분되는 fail-closed 오류다. cache를 사용할 경우 project와 generation을 key에 포함하고 전환 후 오래된 결과를 재사용하지 않는다. 외부 API에 version 선택을 노출하는 경우 권한과 호환성은 별도 계약으로 검토하며, caller가 임의의 inactive version을 자동 선택하게 하지 않는다.

### PG fencing 트랜잭션 경계

version registry의 generation 변경은 project registry row에 배타 lock을 잡고 수행한다. lease 획득·갱신, durable output 저장, operation/support commit과 cursor 전진의 각 PG 트랜잭션은 **registry row를 먼저 lock한 뒤 lease row를 lock**하는 고정 순서를 사용한다. 같은 트랜잭션 안에서 project, write version, generation, lease owner/epoch/만료와 이전 cursor를 확인하고 관련 write를 수행한다. output과 receipt에는 version/generation을 보존하며 stale 상태면 해당 트랜잭션 전체를 rollback한다. 모델 호출 동안 DB lock을 잡아 두지 않고 호출 전후 fence를 다시 검사한다.

Neo4j stage/promote는 PG 트랜잭션에 포함되지 않는다. committed PG receipt의 version/generation을 기준으로 재개하며, version 전환은 admission을 막고 in-flight graph stage/promote를 drain한 뒤 수행한다. 전환 중이거나 검증 불가능한 receipt는 재개·promotion하지 않는다. 사전 PG read 한 번만으로 cross-store 원자성을 보장한다고 간주하지 않는다. 구버전 writer가 registry fencing을 강제하지 못하면 모두 중지·차단된 사실이 확인될 때까지 migration과 전환을 금지한다.

### Cross-store action witness와 crash 복구

PG와 Neo4j 사이에 분산 원자 commit은 없으므로, 두 저장소의 경계는 `PiGraphAction` ticket과 Neo4j witness node로 봉인한다.

- PG `begin_fenced_pi_graph_action`은 admission 시점의 project·version·generation·session·window·operation·phase·action_id·owner·lease_epoch를 묶은 ticket을 반환한다. action_id는 매 시도 새 nonce이며 재사용하지 않는다.
- Neo4j의 4개 graph 쓰기(stage, promote, timeline_stage, timeline_promote)는 모두 이 ticket을 요구한다. 각 쓰기는 **하나의 Neo4j 트랜잭션 안에서** witness node(`PiOperationFence`, key `pi-action:{action_id}`, binding은 ticket의 해시)를 lock하고, PG read-only 검증(`verify_pi_action_ticket`: registry·inflight action·live lease의 owner/epoch/cursor/만료 exact 일치, timeline phase는 active=write)을 통과한 뒤에만 쓰고, 같은 트랜잭션에서 witness outcome을 `applied`로 seal한다. witness가 이미 `applied`면 쓰기 없이 성공으로 재생하고(driver retry 안전), `revoked`면 거부한다. binding이 다르면 어떤 쓰기도 하지 않는다.
- lease takeover는 session에 inflight graph action이 있는 동안 차단된다(`acquire_fenced_pi_lease`는 None을 반환). 따라서 stale writer의 lease가 supersede되는 일은 inflight action이 정리되기 전에는 불가능하고, PG commit-time 검증이 통과한 뒤 graph write가 완료돼도 상충하는 신규 writer는 존재할 수 없다.
- 만료된 inflight action의 복구는 witness를 먼저 seal하는 순서를 따른다. Neo4j witness가 `open`이면 `revoked`로 seal하고 PG에서는 해당 inflight row만 삭제한다(receipt는 절대 promote하지 않음). witness가 `applied`면 graph 쓰기가 commit된 것이 확정이므로 PG finish와 동등한 receipt 정리(supersession과 promoted 포함)를 수행한다. witness seal과 PG 정리 사이에서 다시 crash해도 seal된 결과를 다시 읽어 같은 결론에 수렴하므로 복구는 멱등이다. graph outcome을 확인하지 않고 lease 만료만으로 blocker를 해제하지 않으며, 살아 있는 action(lease 미만료)은 건드리지 않고 busy로 보고한다.
- 정상 finish와 만료 복구는 같은 PG helper를 공유하며, receipt의 커밋 상태와 superseded 범위를 다시 검증하지 않은 채 완료하지 않는다.

### Correction과 dispute 복구

- dispute row의 correction identity는 deterministic이다(`pi-correction:` + project·version·generation·fact·support ids·reason의 해시). 같은 입력의 재시도는 같은 correction_id를 derive하므로, inflight row를 만나면 새 action을 시작하지 않고 저장된 action_id를 그대로 이어받아 완료한다. 다른 correction이 이 row를 claim할 수 없다. finish는 같은 action_id에 대해 멱등이다.
- graph deactivation은 정확한 support id들에 대한 deterministic idempotent write이므로, graph write 전 실패와 graph commit 후 finish 전 실패 모두 재적용으로 복구된다. `resume_corrections`는 inflight dispute를 찾아 deactivation을 재적용하고 저장된 action_id로 완료한다.
- correction은 window 전체를 재추출해 해당 window를 supersede한다. 정정되지 않은 정상 fact는 correction operation이 다시 소유해야 하며, 이 carry-over는 (i) old operation의 promoted window가 receipt의 `superseded_window_ids`에 PG 검증으로 포함되고 (ii) 그 fact의 active·undisputed support가 모두 supersession coverage 안에 있을 때만 허용한다. coverage 밖의 살아 있는 표현이 하나라도 있으면 거부한다. 정정된 fact는 기존처럼 dispute로 비활성화된 support 경로만 통과한다.

### Recall의 live 파생

timeline event의 cached `fact_ids`·`fact_texts`는 structural cache이며 authoritative 값이 아니다. recall은 event를 선택한 뒤 fact 연결을 live active·undisputed support와 PG 검증에서 다시 파생한다. correction으로 support를 잃은 fact는 조용히 제외하고, event 자체는 event-level provenance가 유효하면 보존한다(모든 fact가 죽어도 빈 연결로 반환). support target 불일치처럼 데이터 손상 신호는 여전히 fail-closed 오류다.

### Generation과 registry epoch

- `generation`은 project registry를 등록할 때 정해지는 writer fence 값이며 **버전 전환으로 바뀌지 않는다.** 저장된 receipt·support·graph node는 기록 당시의 generation을 보존하고, 읽기·검증은 registry의 generation과 일치하는 데이터만 다룬다. generation을 바꾸면 그 project의 기존 Pi 데이터가 모두 조회 불가가 되고 버전별 cursor는 그대로 이어져 해당 구간이 공백으로 남는다. 따라서 전환·rollback 절차는 generation을 변경하지 않으며, generation 변경은 이 계약의 전환 절차에 포함되지 않는 별도 승인 대상이다.
- 버전 전환은 `active_version_key`와 `write_version_key`만 바꾼다. 허용 상태는 active와 write가 같은 상태, 그리고 active는 이전 버전이고 write는 새 버전인 staged fill 상태다. staged fill 동안 reader는 active 버전만 보고 writer는 write 버전에만 쓴다. correction·dispute와 timeline projection은 active와 write가 같을 때만 허용한다.
- 모든 registry 변경(drain 시작, 전환 완료, drain 중단)은 `registry_epoch`를 1 증가시킨다. epoch는 데이터에 기록하지 않고 변경 감지에만 쓴다. reader와 check-then-act 경로는 요청 전후의 registry snapshot(active, write, generation, epoch)을 비교해 다르면 결과를 폐기한다. 같은 버전으로 되돌아온 A→B→A 전환도 epoch로 감지한다.
- 전환 완료는 registry row lock 아래에서 `draining` 상태, 호출자가 본 epoch와의 일치, drain blocker 0건을 확인한 뒤에만 수행한다. 새 active 버전은 현재 active와 같거나 해당 project에 승격된 receipt가 있는 버전이어야 한다. 조건을 충족하지 못하면 registry를 바꾸지 않는다.
- rollback은 같은 절차로 active와 write를 이전 버전으로 되돌린다. 이전 버전의 데이터와 cursor는 그대로 유효하고 새 버전의 데이터는 삭제하지 않는다.
- registry 신규 등록은 해당 project에 legacy(비버전) Pi row가 없을 때만 허용한다. legacy 데이터가 있는 project는 아래 비파괴 전환 절차로만 등록한다.

## 비파괴 전환과 복구

1. 모든 legacy writer와 예약 실행을 중지하고 lease가 없음을 확인한다. pause 이후 새 writer가 시작되지 않도록 admission을 차단한다. 버전 fencing을 강제하지 못하면 중단한다.
2. PG와 Neo4j의 복구 가능한 backup을 동일한 writer fence 아래 확보하고, 격리된 환경에서 복원 가능성과 일치하는 snapshot 경계를 검증한다. backup 범위에는 registry, lease/cursor, operation/output/support, fact/entity/session/event와 관계·constraint 정의가 포함된다. 복구 불가·누락·불일치 또는 검증 실패 시 어떠한 migration write도 시작하지 않는다. 공개 receipt에는 원문이나 credential을 포함하지 않는다.
3. project별 PG operation/output/support와 Neo4j fact/entity/support/관계의 수와 provenance fingerprint, active reader 및 cursor를 기록한다. 예상 수는 실행 전 live read로 확인하며, 과거 pilot의 368 facts 같은 수치를 전역 불변값으로 사용하지 않는다.
4. 각 legacy node의 operation provenance에서 정확한 버전을 판별한다. 누락·다중·충돌 provenance 또는 중복 identity가 있으면 자동으로 v1을 가정하지 않고 전체 전환을 중단한다. verified legacy v1에만 version_key를 부여한다. node와 관계, 상태 및 원본 속성은 삭제하지 않는다.
5. 아래 constraint 전환을 적용하고 버전별 identity constraint와 관계 일관성, PG receipt 결합, timeline/reader scope를 검증한다. 같은 migration을 재실행해도 결과가 바뀌지 않아야 한다. v1-only read 결과와 수·fingerprint가 기준과 다르면 active version을 바꾸지 않는다.
6. version-aware writer와 reader 및 fencing을 배포하고 v1 단독 검증을 마친 후에만 별도 승인된 방식으로 active/write version을 전환한다. v2 재처리와 품질 평가에는 별도 gate가 필요하다.

전환 전에 실패하면 writer를 계속 차단하고 v1 데이터 및 receipt를 보존한다. 전환 후 rollback은 먼저 writer를 fence하고 in-flight 작업을 종료한 뒤, 동일 generation 아래 검증된 prior active/write version keys와 cursor로 되돌리는 절차로 수행한다. v2 데이터 삭제나 shared node 삭제를 자동 rollback으로 취급하지 않는다. 구버전 writer 재시작은 v2 node가 존재하는 동안 금지한다.

migration executor(`pi-version-migrate`)는 이 계약의 비파괴 전환 절차를 구현한다. legacy writer fence(4개 legacy 테이블 SHARE ROW EXCLUSIVE) 아래 단일 PG 트랜잭션으로 versioned 복사를 수행하고, Neo4j에는 version_key·generation 속성만 멱등하게 추가하며, 실제 읽기 경로 검증이 통과하는 같은 트랜잭션에서만 registry row를 기록한다. commit은 읽기 경로 검증을 fence 밖에서 마친 뒤 최종 fingerprint 재검증 구간에만 legacy fence를 다시 획득하므로, 전 project blocking은 재검증 scan 한 번으로 제한된다. versioned 테이블은 어떤 단계에서도 lock하지 않는다. versioned writer는 registry row를 요구하므로 publication 전 같은 project의 versioned writer가 존재할 수 없고, 다른 project의 row는 project-scoped fingerprint와 삭제에 영향을 주지 않는다. commit/rollback/execute 상호 배타는 project-scoped advisory lock만으로 달성하므로 rollback은 다른 project writer를 전혀 blocking하지 않는다. registry 기록 전 crash는 runtime을 계속 fail-closed로 두고 모든 단계는 멱등 재실행 가능하다. rollback library에 execute 시점 execution record를 제공하면 versioned 복사분의 PG fingerprint와 backfill 이후 graph fingerprint를 그 record와 비교한다. 그러나 현재 `pi-version-migrate --rollback` CLI는 execution record를 보존·전달하지 않으므로, execute 시점 fingerprint 대신 현재 legacy row에서 기대 복사분을 다시 계산해 versioned 복사분과 비교하고 execute 시점 graph fingerprint는 비교하지 않는다. 두 경로 모두 registry가 없을 때만 복사분과 backfill 속성을 제거하며, legacy 테이블과 graph 구조는 어떤 경우에도 변경하지 않는다. executor는 구현·격리 환경 검증이 완료됐지만 운영 실행과 backup 일치 확인은 별도 승인 대상이며, CLI는 loopback 대상으로 제한된다.

### Constraint와 index 전환

1. Neo4j의 실제 constraints, backing indexes, 이름·정의·상태를 읽기 전용으로 inventory한다. 저장소 코드만으로 기존 `(project, fact_id)` 또는 `(project, canonical_key)` uniqueness constraint가 실제 존재한다고 가정하지 않는다. constraint가 database 전체에 적용되므로 영향받는 모든 project를 inventory하고 writer를 fence한다. 영향을 격리할 수 없으면 중단한다.
2. 모든 대상 legacy node의 provenance와 새 composite identity 중복을 검사하고 version_key 누락을 해소한다. 새 uniqueness constraint는 null/missing 속성의 존재를 보장한다고 가정하지 않는다. 모든 대상 node가 version_key를 갖는지 별도 검사하고 누락 시 쓰기 허용을 막는다.
3. 기존 constraint를 유지한 채 가능한 versioned composite uniqueness constraint와 필요한 version-scoped 조회 index를 생성하고, 각각 생성 성공 및 ONLINE 상태를 확인한다. `PiFact (project, version_key, fact_id)`, `PiEntity (project, version_key, canonical_key)`, versioned session/event identity가 대상이다. legacy `(project, support_id)`는 유지하고 support의 version-scoped 조회 index 및 관계 일관성을 별도 확인한다.
4. 새 constraint와 backfill 검증이 모두 통과한 후에만 실제로 존재하는 충돌 legacy uniqueness constraint를 정확한 정의와 함께 기록하고 제거한다. 이전 constraint가 남아 있는 동안은 같은 논리 ID의 v2 node 생성을 금지한다. 권한 부족, duplicate, constraint 생성·삭제 실패, index 미완료 또는 검증 불일치 시 active version을 바꾸지 않고 writer를 계속 차단한다.
5. v2 node가 생기기 전 rollback은 writer를 fence한 상태에서 기록된 구 constraint를 복구·ONLINE 확인한 뒤 v1-only reader를 검증한다. **v1/v2 중복 논리 ID가 이미 존재하면 구 uniqueness constraint 재생성은 실패할 수 있다.** 이때 node 삭제로 맞추지 않고 version-aware v1-only reader와 fencing을 유지하며, 백업 복원 등 별도 검증·승인된 복구 절차가 필요하다. DB별 지원 기능과 명령은 구현 및 격리 환경 검증 전 확정하지 않는다.

## 필수 검증

- 동일 project와 논리 fact/entity ID에서 v1/v2를 stage 및 promote해 두 node와 올바른 support 관계가 존재하고, v1 operation ID·상태·entity 속성은 그대로여야 한다.
- 동일 버전 재실행 및 장애 후 재개는 duplicate fact/support를 만들지 않는다. 이 확인은 cursor short-circuit 테스트만으로 대체할 수 없다.
- 동일 `support_id`와 operation ID를 제시하면서 다른 `version_key`를 주장하는 경우를 주입한다. support의 property와 요청 version이 불일치하면 모든 조회·부착·비활성화·삭제가 아무 node도 변경·반환하지 않고 오류를 내야 한다. 누락된 version도 요청 version으로 자동 채우지 않고 같은 방식으로 거부해야 한다. 서로 다른 version의 정상 operation은 서로 다른 support ID를 생성하더라도 이 검증을 생략해서는 안 된다.
- `test_current_gap_support_id_does_not_validate_claimed_version`은 **현재 gap 재현**이며 통과해도 guard의 성공 증거가 아니다. 격리 구현 시 이를 대체하여 실제 PG·Neo4j 저장 경로에서 누락·불일치가 거부되는 green acceptance 테스트로 전환한다. 전환 전에는 격리 acceptance를 완료로 표시하지 않는다.
- active v1/v2 각각의 fact resolver와 timeline은 지정된 버전의 PG 검증 support만 반환하고 다른 버전의 후보를 합성하지 않는다.
- legacy 데이터 backfill 전후와 재실행에서 node/관계 수, 상태 및 provenance가 보존된다. ambiguous provenance는 중단한다.
- 병행 writer, stale lease/generation, project version 불일치와 전환 중 crash를 실제 PG 및 Neo4j 통합 테스트로 검증한다. 다른 project의 writer와 데이터는 영향을 받지 않아야 한다.
- 서로 다른 project의 동시 writer는 각자의 registry·lease·cursor만 lock하고 독립적으로 진행한다. 단 database 전체에 영향을 주는 constraint 전환에서는 위 global fence 범위를 검증한다. 한 project의 실패·rollback이 다른 project의 데이터, active version 또는 cursor를 바꾸지 않음을 확인한다.
- 각 constraint 생성·검증·기존 constraint 제거, PG commit 전후, graph stage/promotion, generation 전환 전후에 crash를 주입한다. 재시도는 idempotent해야 하며 stale receipt 재개 차단, v1 provenance 보존과 위 rollback 분기(구 constraint 재생성 불가 포함)를 검증한다.
- backup 누락·복원 검증 실패, provenance/건수 불일치, index OFFLINE, 중복 identity 또는 constraint 생성·제거 실패를 각각 주입해 migration과 active version 전환이 중단되고 writer fence가 유지되는지 검증한다. v1/v2 동일 ID 공존 후에는 구 uniqueness constraint가 복원 불가함을 검증하고, node 삭제나 legacy writer 재시작 없이 경고와 version-aware v1-only 복구 경로를 확인한다.
- lease 획득·갱신, output 저장, receipt/support commit 및 cursor 전진의 각각에서 실제 PG transaction trace가 `registry lock → lease lock → 조건 검증 → write → commit/rollback` 순서를 지키는지 검증한다. 같은 project의 병행 writer와 전환을 barrier로 교차 실행해 deadlock 없이 stale generation이 rollback되고, 다른 project의 writer는 독립 진행함을 확인한다. graph drain timeout·미확인 in-flight receipt 또는 drain 중 crash 시 version 전환과 재개가 모두 fail-closed인지 검증한다.
- backup/restore 검증, constraint rollback 불가 경고, registry→lease lock trace, cross-project concurrency, crash 및 drain fail-closed는 문서 검토나 synthetic 모형만으로 통과 처리하지 않는다. 실제 구현에 연결된 자동 통합 테스트를 추가해 green이어야 하며, 이 계약 초안에서는 아직 실행되지 않았다.
- 고정 synthetic window `sha256:` + `a` 64자, extractor `pi-window.v1`, kind `window`, correction 없음에서 prompt `pi-graph.v1`의 operation ID는 `sha256:8dd712294dc2021fce95d3f8882f7af24202ba5867b35b7937e62844dd00871f`, `pi-graph.v2`는 `sha256:cb62f8e126353cf8dc0e20f17e5a18864f403d965272dac9d9ead293e52bf132`다.

위 항목은 acceptance 조건이며 구현 또는 live migration이 완료됐다는 주장이 아니다.
