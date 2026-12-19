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
QUALITY_RESULT=<private>/quality/probe/result.json \
python3 scripts/query_quality_probe.py
```

- `QUALITY_LIB`: `agent_knowledge` 패키지를 담은 디렉터리 (저장소에서는
  `worker/lib`). 프로브가 `sys.path`에 삽입한다.
- `QUALITY_DEPS`: PostgreSQL 드라이버 등 의존성을 담은 비공개 디렉터리.
- `QUALITY_PAYLOAD`, `QUALITY_INVENTORY`: 아래 형식의 비공개 입력 파일.
- `QUALITY_RESULT`: 결과를 쓸 경로. 생성 시점에 `0600` 권한으로 만들고,
  기존 파일도 `0600`으로 조인다. `--payload`/`--inventory`/`--baseline`과
  같은 경로는 거부한다(입력 파일 덮어쓰기 방지). 생략하면 전체 결과 JSON을
  stdout에 출력하고 요약은 stderr로 분리한다.
- 선택: 이전 결과와 비교하려면 `--baseline <previous-result.json>`(또는
  `QUALITY_BASELINE`)를 지정한다. 기준선 파일은 절대 덮어쓰지 않으므로
  `--result`와 `--baseline`은 서로 다른 경로여야 한다.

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
- 표본 지문(fingerprint): 프로젝트별 최신 세션 최대 20개 집합의 해시.
  원시 해시는 결과에 기록하지 않고 지문만 남긴다.
- 측정 경로: `list_context_cards(project, query="session project pipeline quality", limit=5)`를
  프로젝트당 **1회**. 세션이 1개든 20개든 PG 카드 호출 수는 프로젝트당
  1회로 고정된다 (지문 표본만 세션 수에 영향을 받는다).
- 같은 인벤토리·같은 `chunk_source_table`로 재실행하면 표본을 그대로
  재사용한 것이며, 지문이 일치하면 비교 가능하다. 표본을 교체하면 지문이
  달라져 비교 불가(`not_comparable`)가 된다.
- 카드 행은 dict row의 `project` 키로 읽고, 응답 내 중복은 `memory_id`로 센다.
  필수 키(`project`, `memory_id`)가 없거나 비면 0건이 아니라 측정 오류
  (`MissingRequiredKeyError`)로 집계한다.
- 표본 선정·행 수 계수·카드 조회 모두 `BEGIN READ ONLY` +
  `statement_timeout='5s'` 트랜잭션 안에서 실행한다.

## 결과 상태와 비교 규칙

결과 JSON의 주요 필드:

- `measurement_version`: 측정 버전. `kind`와 함께 기록한다.
- `sample_fingerprints`: 경로별 표본 지문 (`list_context_cards`,
  그래프는 미측정이라 `N/A`).
- `by_api.list_context_cards`: 호출 수, 성공률, 반환 합계, 중복 수,
  p50/p95, 오류 클래스, 상태 분포.
- `chunk_source_table`, `pg_rows`: 청크 원본 테이블과 표본 시점 행 수
  (`memory_cards`, 청크 테이블, `registry`).
- `graph`: `status`는 `disabled`(미시도, 기본값)와 `connection_failed`
  (시도했으나 실패)를 구별한다. 그래프 지표는 미측정이므로 `N/A`다.
  미측정 수치(예: 실행된 호출이 없을 때의 p50/p95·성공률)도 `N/A`로 둔다.
- `comparison`: 아래 규칙으로 판정한다.

비교 규칙:

- 기준선 없음 → `new_baseline`. 새 기준선을 시작한다.
- 과거 지문 부재 또는 표본 교체(지문 불일치) → `not_comparable`.
  전체 비교 지표를 비교 불가로 표시한다.
- 청크 원본 테이블 변경 → 해당 계수(`pg_rows.<table>`)만 비교 불가로
  표시하고, 카드 지표는 비교 가능 상태를 유지한다.
- 과거 기준선(예: 지문이 없던 시절의 `119/54 → 22/23`)은 지문이 없으므로
  `not_comparable`이며, 회귀로 판정하지 않는다. 새 기준선을 시작한다.

`verdict` 값: `baseline/trend_only_not_final`(비교 가능 또는 새 기준선),
`not_comparable`, `empty_sample`(표본 없음), `BLOCKED`(실행 실패, 종료 코드 2).

## 테스트

```bash
python3 -m unittest discover -s scripts -p 'test_query_quality_probe.py' -v
```

대역(fake) store를 사용하므로 운영 DB·네트워크·비밀값이 필요 없다.
대역 검증 통과를 운영 DB 검증으로 보고하지 않는다.
