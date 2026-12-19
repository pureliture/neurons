# 쿼리 품질 프로브 (읽기 전용, PG 전용)

조회 품질 드리프트를 읽기 전용으로 측정하는 프로브다. 기준선/추세용이며
최종 판정이 아니다. PostgreSQL만 사용한다 — 그래프 DB import·자격증명·연결이
필요 없고, 기본 실행에서 그래프 연결은 0회다. DB 쓰기·DDL·마이그레이션·백필은
없으며, 검색/랭킹 로직도 변경하지 않는다.

## 실행 명령 (저장소 루트 기준)

```bash
QUALITY_LIB=$PWD/worker/lib \
QUALITY_DEPS=<private-deps-dir> \
QUALITY_PAYLOAD=<private>/quality-payload.json \
QUALITY_INVENTORY=<private>/quality-inventory.json \
QUALITY_RESULT=<private>/quality/probe/result-20261219T090113Z.json \
QUALITY_BASELINE=<private>/quality/baseline/previous-result.json \
python3 scripts/query_quality_probe.py
```

정기 검사는 임시 경로를 치환한 복사본이 아니라 저장소에 병합된 공식
프로브(`scripts/query_quality_probe.py`)를 그대로 사용한다. 실행마다
새 결과 경로를 쓴다(예: UTC 타임스탬프 포함 파일명). 기준선 입력
(`QUALITY_BASELINE` / `--baseline`)과 실행별 결과 경로
(`QUALITY_RESULT`)는 반드시 분리한다 — 기존 기준선 파일을 결과 경로로
쓰지 않는다.

- `QUALITY_LIB`: `agent_knowledge` 패키지를 담은 디렉터리 (저장소에서는
  `worker/lib`). 프로브가 `sys.path`에 삽입한다.
- `QUALITY_DEPS`: PostgreSQL 드라이버 등 의존성을 담은 비공개 디렉터리.
- `QUALITY_PAYLOAD`, `QUALITY_INVENTORY`: 아래 형식의 비공개 입력 파일.
- `QUALITY_RESULT`: 결과를 쓸 **신규** 경로. `O_CREAT|O_EXCL`로 생성
  시점에 `0600` 권한을 부여하며, 이미 존재하는 파일은 덮어쓰지 않고
  거부한다(원본 바이트 보존). `--payload`/`--inventory`/`--baseline`과
  같은 경로·심볼릭 링크·하드 링크 충돌도 거부한다. 충돌 검사 이후에
  파일이 생기는 경쟁 상황에서도 `O_EXCL`이 덮어쓰기를 막는다. 생략하면
  전체 결과 JSON을 stdout에 출력하고 요약은 stderr로 분리한다.
- 선택: 이전 결과와 비교하려면 `--baseline <previous-result.json>`(또는
  `QUALITY_BASELINE`)를 지정한다. 기준선 파일은 절대 덮어쓰지 않으므로
  `--result`와 `--baseline`은 서로 다른 경로여야 하고, 결과 경로는
  실행마다 새로 지정한다.

사전 조건: `QUALITY_LIB`/`QUALITY_DEPS`에 실제 라이브러리가 있어야 한다.
운영 재측정은 이 문서의 범위 밖이다(별도 승인 필요).

## 비공개 입력 형식

`QUALITY_PAYLOAD` (`dsn` 필수, PG 전용):

```json
{"dsn": "postgresql://<private-dsn>"}
```

- `dsn`이 없으면 측정 오류로 보고 `BLOCKED` 결과를 쓴다 (종료 코드 2).
- 그래프 자격증명(`neo_uri` 등)은 포함하지 않는다. 있어도 사용하지 않는다.
- 선택 키 `chunk_source_table`: 청크 원본 테이블. 허용값은
  `session_memory_chunks`(기본값)와 `session_chunks`(레거시)뿐이다.

`QUALITY_INVENTORY` (`projects` 필수):

```json
{"projects": {"<project>": ["<session-hash>", "..."]}}
```

문자열 목록은 생산자(해석기)가 최신순으로 정렬한 것으로 간주한다. 항목이
`{"session_id_hash": "...", "observed_at_start": "<ISO8601>"}` 형태면
관측 시각 내림차순으로 정렬한 뒤 최신 20개를 표본으로 삼는다.

세션 해시·프로젝트의 원시 식별자는 비공개 파일에만 둔다. 저장소에 커밋하지 않는다.

## 고정 표본과 호출 규칙

- 대상: 인벤토리 순서대로 `stable` 등록 + `memory_cards` 보유 프로젝트 중
  최대 5개.
- 지문은 둘로 분리한다. 원시 해시·프로젝트명은 결과에 기록하지 않고
  지문만 남긴다.
  - `project_fingerprint`: 실제 선정된 프로젝트 집합의 해시. PG 카드
    표본이므로 카드 비교 가능 여부를 판정하는 지문이다.
  - `session_sample_fingerprint` (기존 `sample.sample_fingerprint`):
    프로젝트별 최신 세션 최대 20개 집합의 해시. 정보용이며 카드 비교를
    막지 않는다.
- 측정 경로: `list_context_cards(project, query="session project pipeline quality", limit=5)`를
  프로젝트당 **1회** (호출 단위 `call_unit="per_project"`). 세션이
  1개든 20개든 PG 카드 호출 수는 프로젝트당 1회로 고정되고, PG 조회는
  세션 해시를 사용하지 않는다. 따라서 같은 프로젝트·다른 세션 구성은
  PG 카드 비교가 가능하고, 프로젝트가 교체되면 비교 불가다.
- 카드 행은 dict row의 `project` 키로 읽고, 응답 내 중복은 `memory_id`로 센다.
  필수 키(`project`, `memory_id`)가 없거나 비면 정상 반환·중복 0건이
  아니라 측정 오류(`MissingRequiredKeyError`)로 집계하며, 해당 측정의
  비교와 기준선 승격을 차단한다 (`measurement_valid=false`,
  `baseline_eligible=false`).
- 표본 선정·행 수 계수·카드 조회 모두 `BEGIN READ ONLY` +
  `statement_timeout='5s'` 트랜잭션 안에서 실행한다. 읽기 전용 특성
  설정·`BEGIN`·타임아웃 설정 중 하나라도 실패하면 질의 없이 실행을
  중단하고 롤백한다.

## 결과 상태와 비교 규칙

결과 JSON의 주요 필드:

- `measurement_version`: 측정 버전. `kind`와 함께 기록한다. 지문 의미와
  비교 계약이 바뀌어 `2.1.0`부터 프로젝트 지문·계약 필드를 기록한다.
- `api` / `measured_api`, `call_unit`, `fixed_query`, `limit`: 측정 계약.
  `by_api.list_context_cards`에도 같은 계약 필드가 들어간다.
- `project_fingerprint`, `session_sample_fingerprint`: 분리된 지문.
  `sample_fingerprints`는 `list_context_cards`·`project`에 프로젝트
  지문을, `session`에 세션 지문을, 그래프는 미측정이라 `N/A`를 둔다.
- `measurement_valid`, `baseline_eligible`: 현재 측정 유효 여부와 다음
  기준선으로 승격 가능한지 여부. 빈 표본·측정 오류·계수 실패는 승격하지
  않는다.
- `by_api.list_context_cards`: 호출 수, 성공률, 반환 합계, 중복 수,
  p50/p95, 오류 클래스, 상태 분포.
- `chunk_source_table`, `pg_rows`: 청크 원본 테이블과 표본 시점 행 수
  (`memory_cards`, 청크 테이블, `registry`). 계수 실패 시 해당 값은
  `null`이며 0으로 바꾸지 않는다.
- `graph`: `status`는 `disabled`(미시도, 기본값)와 `connection_failed`
  (시도했으나 실패)를 구별한다. 그래프 지표는 미측정이므로 `N/A`다.
  미측정 수치(예: 실행된 호출이 없을 때의 p50/p95·성공률)도 `N/A`로 둔다.
- `comparison`: 아래 규칙으로 판정한다. `incomparable_metrics`가 지표별로
  비교 불가 범위를, `contract_mismatches`가 어긋난 계약 필드를 나타낸다.

비교 규칙 — 카드 지표는 아래가 **모두** 일치할 때만 비교 가능하다:

- `measurement_version`, API(`list_context_cards`), 고정 질의, `limit`,
  호출 단위(`per_project`), 실제 프로젝트 표본 지문.
- 기준선 없음 → `new_baseline`. 새 기준선을 시작한다.
- 지문 없는 기존 기준선, 측정 계약 불일치, 프로젝트 표본 교체, 빈 표본,
  유효하지 않은 현재 측정(필수 키 누락 등), 유효하지 않은 기준선 측정
  (`measurement_valid=false`인 저장 결과) → `not_comparable`.
  카드 비교 지표 전체를 비교 불가로 표시한다. 계수만 실패한 기준선
  (`measurement_valid=true`, `baseline_eligible=false`)은 카드 지표를
  계속 비교할 수 있다.
- 같은 프로젝트·다른 세션 구성은 세션 지문만 달라지므로 PG 카드 비교는
  가능하다. 프로젝트가 교체되면 프로젝트 지문이 달라져 비교 불가다.
- 청크 원본 테이블 변경, 현재 계수 실패, 또는 기준선 계수 실패 →
  해당 계수(`pg_rows.<table>`)만 비교 불가로 표시하고, 카드 지표는
  비교 가능 상태를 유지한다. 계수 실패(`null`)가 있으면 그 결과는
  기준선으로 승격하지 않는다(`baseline_eligible=false`).
- 과거 기준선(예: 지문·계약이 없던 시절의 `119/54 → 22/23`)은
  `not_comparable`이며, 회귀로 판정하지 않는다. 현재 측정이 유효하면
  새 기준선을 시작할 수 있다.

부분 적재 해석: 이 프로브는 기준선/추세용이며 최종 품질 판정이 아니다.
부분 데이터에서 얻은 수치는 드리프트 단독 증거로 쓰지 않는다. 표본
프레임(프로젝트 구성·호출 수)이 다르면 합계 지표는 직접 비교하지 않고
`not_comparable`로만 보고한다.

`verdict` 값: `baseline/trend_only_not_final`(비교 가능 또는 새 기준선),
`not_comparable`, `empty_sample`(표본 없음), `BLOCKED`(실행 실패, 종료 코드 2).

## 정기 검사 실행 절차

1. 저장소의 공식 프로브(`python3 scripts/query_quality_probe.py`)를
   그대로 실행한다. 임시 경로 치환본·개인 복사본을 쓰지 않는다.
2. 기준선 입력과 실행별 결과 경로를 분리한다. 결과 경로는 실행마다
   새로 만들고(기존 파일 거부), 기준선 JSON은 덮어쓰지 않는다.
3. `comparison`이 `not_comparable`이면 드리프트로 보고하지 않는다.
   계약·지문·표본이 어긋난 경우 그 사유(`reason`,
   `contract_mismatches`, `incomparable_metrics`)만 보고한다.
4. 그래프는 측정하지 않는다(`disabled`, 지표 `N/A`, 연결 0회). 그래프
   경로의 품질 회귀는 이 프로브로 주장하지 않는다.

## 테스트

```bash
python3 -m unittest discover -s scripts -p 'test_query_quality_probe.py' -v
```

대역(fake) store를 사용하므로 운영 DB·네트워크·비밀값이 필요 없다.
대역 검증 통과를 운영 DB 검증으로 보고하지 않는다.
