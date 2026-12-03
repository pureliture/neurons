# Pi semantic graph 버전 격리와 전환 계약

상태: **제안 및 구현 대기**. 이 문서는 운영 데이터의 변경이나 v2 실행을 승인하지 않는다. 기존 v1 데이터가 있는 project에 v2 writer를 실행해서는 안 된다.

## 현재 충돌

`stable_operation_id`는 extractor와 prompt 버전을 포함하지만, Neo4j의 `PiFact`는 `(project, fact_id)`, `PiEntity`는 `(project, canonical_key)`로 합쳐진다. 같은 논리 ID가 다른 버전에서 나오면 operation, 속성 및 상태를 덮어쓸 수 있다. support 연결, 현재성 비교, 이전 support 비활성화, fact 조회와 timeline 부착에도 버전 경계가 없다. PG lease와 cursor는 `(project, session_id_hash)`로 공유된다. operation ID가 다른 것만으로 전체 격리가 보장되지 않는다.

## 목표 계약

- `version_key`는 `stable_pi_version_key`가 `["pi_version.v1", extractor_version, prompt_version]`의 canonical JSON을 해시한 값이다. 같은 쌍은 재실행해도 같고 한쪽이 다르면 달라야 한다. 문자열 연결 시 구분자 충돌을 허용하지 않는다. 모델명은 이미 생성된 operation의 정체성을 변경하지 않는다. 이 helper는 아직 storage, reader 또는 fencing에 연결되지 않았다.
- `PiFact` identity는 `(project, version_key, fact_id)`, `PiEntity` identity는 `(project, version_key, canonical_key)`다. 같은 논리 ID의 v1/v2 node는 공존해야 한다. `PiOperation`과 `PiSupport`에도 version_key를 보존하고, support 관계는 동일 project와 version의 대상만 가리킨다.
- stage, promote, currentness, supersession, correction, support 비활성화 및 candidate 조회는 동일 version_key만 다룬다. 같은 version의 재실행은 안정적인 operation/support identity로 중복 없이 재개한다. 다른 version의 node, 속성, 관계와 상태는 바꾸지 않는다.
- reader와 timeline fact 부착은 project의 **단일 active version**을 명시적으로 사용한다. 버전 미지정, 미등록 또는 불일치는 fail-closed다. 단순히 중복 fact_id를 제거하거나 두 버전의 support를 합쳐서는 안 된다. source ordinal이 같은 다른 세션의 support도 결합하지 않는다.
- PG의 project별 version registry는 active version, write version 및 generation을 보유한다. lease 획득, durable 저장, cursor commit, 재개와 promotion은 동일 generation을 확인해야 한다. registry 확인과 변경에 대한 fencing은 DB 트랜잭션에서 원자적으로 이루어져야 한다. 검사와 쓰기 사이의 별도 read만으로 concurrent writer를 막는다고 주장하지 않는다.
- 프로젝트별 version 전환은 기존 cursor를 v2 완료 증거로 재사용하지 않는다. version별 cursor 또는 검증된 별도 재처리 계획이 필요하다. legacy writer가 generation 검사를 우회할 수 있으면 전환은 금지한다.
- 원문 `exact_quote`, transcript, secret은 graph, public report 또는 migration receipt에 기록하지 않는다. 기존 public-safe gate 및 evidence 검증은 유지한다.

## 비파괴 전환과 복구

1. 모든 legacy writer와 예약 실행을 중지하고 lease가 없음을 확인한다. pause 이후 새 writer가 시작되지 않도록 admission을 차단한다. 버전 fencing을 강제하지 못하면 중단한다.
2. project별 PG operation/output/support와 Neo4j fact/entity/support/관계의 수와 provenance fingerprint, active reader 및 cursor를 기록한다. 예상 수는 실행 전 live read로 확인하며, 과거 pilot의 368 facts 같은 수치를 전역 불변값으로 사용하지 않는다.
3. 각 legacy node의 operation provenance에서 정확한 버전을 판별한다. 누락·다중·충돌 provenance 또는 중복 identity가 있으면 자동으로 v1을 가정하지 않고 전체 전환을 중단한다. verified legacy v1에만 version_key를 부여한다. node와 관계, 상태 및 원본 속성은 삭제하지 않는다.
4. 버전별 identity constraint와 관계 일관성, PG receipt 결합, timeline/reader scope를 검증한다. 같은 migration을 재실행해도 결과가 바뀌지 않아야 한다. v1-only read 결과와 수·fingerprint가 기준과 다르면 active version을 바꾸지 않는다.
5. version-aware writer와 reader 및 fencing을 배포하고 v1 단독 검증을 마친 후에만 별도 승인된 방식으로 active/write version을 전환한다. v2 재처리와 품질 평가에는 별도 gate가 필요하다.

전환 전에 실패하면 writer를 계속 차단하고 v1 데이터 및 receipt를 보존한다. 전환 후 rollback은 먼저 writer를 fence하고 in-flight 작업을 종료한 뒤, 검증된 이전 generation의 reader와 cursor로 되돌리는 절차로 수행한다. v2 데이터 삭제나 shared node 삭제를 자동 rollback으로 취급하지 않는다. 구버전 writer 재시작은 v2 node가 존재하는 동안 금지한다. 실제 migration과 rollback 명령은 구현·격리 환경 검증 및 승인 전까지 제공하지 않는다.

## 필수 검증

- 동일 project와 논리 fact/entity ID에서 v1/v2를 stage 및 promote해 두 node와 올바른 support 관계가 존재하고, v1 operation ID·상태·entity 속성은 그대로여야 한다.
- 동일 버전 재실행 및 장애 후 재개는 duplicate fact/support를 만들지 않는다. 이 확인은 cursor short-circuit 테스트만으로 대체할 수 없다.
- active v1/v2 각각의 fact resolver와 timeline은 지정된 버전의 PG 검증 support만 반환하고 다른 버전의 후보를 합성하지 않는다.
- legacy 데이터 backfill 전후와 재실행에서 node/관계 수, 상태 및 provenance가 보존된다. ambiguous provenance는 중단한다.
- 병행 writer, stale lease/generation, project version 불일치와 전환 중 crash를 실제 PG 및 Neo4j 통합 테스트로 검증한다. 다른 project의 writer와 데이터는 영향을 받지 않아야 한다.
- 고정 synthetic window `sha256:` + `a` 64자, extractor `pi-window.v1`, kind `window`, correction 없음에서 prompt `pi-graph.v1`의 operation ID는 `sha256:8dd712294dc2021fce95d3f8882f7af24202ba5867b35b7937e62844dd00871f`, `pi-graph.v2`는 `sha256:cb62f8e126353cf8dc0e20f17e5a18864f403d965272dac9d9ead293e52bf132`다.

위 항목은 acceptance 조건이며 구현 또는 live migration이 완료됐다는 주장이 아니다.
