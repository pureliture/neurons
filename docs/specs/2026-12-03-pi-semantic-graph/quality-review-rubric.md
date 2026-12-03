# Pi 사실 추출 품질 검토 기준

상태: 검토 절차. 이 문서는 pilot 품질 PASS를 뜻하지 않는다.

## 표본과 기준 목록

- 세션별 source revision, window 경계, 사용된 extractor/prompt 버전과 이용 가능한 source 종류를 먼저 고정한다. prompt, response, work를 분리하고 본문이 없는 tool evidence는 `work_unavailable`로 기록한다. unavailable 구간은 정확성이나 누락의 성공 건수로 계산하지 않는다.
- 각 검토 대상 window의 이용 가능한 source를 독립적으로 읽고 사실 후보 목록을 만든 다음 모델 결과와 비교한다. 각 후보에 source 역할, ordinal 및 안전한 위치 참조를 남기고, 반복 서술은 구분 가능한 주장 단위로 합친다. 인용 본문, 경로, 비밀과 transcript는 공개 결과에 넣지 않는다.
- 세션과 window별 결과를 따로 남기고 표본 선정 기준을 기록한다. 짧고 긴 window, prompt/response와 이용 가능한 work, partial 및 full 세션을 구분한다. 샘플 결과를 전체 14세션에 일반화하지 않는다.

## 사실별 평가

각 반환 fact에 대해 support가 지정된 window·ordinal의 정확한 위치와 해시에 일치하는지 확인한다. 이어 해당 source가 subject, predicate, object, 시점과 부정·조건을 포함한 의미를 뒷받침하는지 `entailed`, `unsupported_or_contradicted`, `ambiguous` 또는 `unverifiable`로 판단한다. 다른 source에서만 뒷받침되는 경우에도 현재 support가 입증하는 사실로 간주하지 않는다. 중복과 잘못된 entity 연결은 별도 기록한다.

precision은 판정 가능한 fact 중 `entailed` 비율과 분자·분모를 함께 보고한다. `ambiguous`, `unverifiable`, 누락된 source 및 `work_unavailable` 건수는 따로 보고하고 성공으로 계산하지 않는다. 해시 일치나 단어 중복은 entailment의 대체 근거가 아니다.

## 주장별 누락 평가

독립적으로 만든 source assertion 각각을 반환 fact와 대조한다. 의미·시점·조건이 보존된 경우 `covered`, 해당 주장이 없거나 의미가 달라진 경우 `omitted_or_distorted`, 기준이나 source가 불충분한 경우 `unverifiable`로 기록한다. coverage는 판정 가능한 assertion의 `covered` 비율과 분자·분모를 보고하며, unverifiable은 별도 집계한다. 사실 후보를 결과에서 역으로 만드는 방식은 누락을 찾을 수 없다.

## 결과 기록

프로젝트 외부에 공개하는 기록에는 익명화된 표본 참조, source 가용성, 검토 범위, 각 분류의 건수와 비율, 판정 불가 사유, 검토자 간 이견 및 미검토 세션 수만 포함한다. 기준 목록과 근거 위치는 접근 통제된 장소에 보관한다. 전체 세션의 범위와 합격 기준이 사전에 정해지고 검토가 완료되기 전에는 pilot 전체 품질 PASS를 선언하지 않는다.
