# Pi 시멘틱 그래프 정성 조회 검증 세트

이 디렉터리는 Pi 시멘틱 그래프 읽기 경로의 **검증 자산**이다. production 코드가 아니며 CouchDB/PG/Neo4j에 쓰지 않는다. 구현 branch는 수정하지 않고, `PYTHONPATH`로 구현의 `worker/lib`를 먼저 주입해 공개 resolver를 구동한다.

## 검증 범위

| 구분 | 내용 |
| --- | --- |
| 검증함 | redacted synthetic PiFact -> `GraphFirstResolver`/`brain.query` 파생 항목, support/provenance, role/action 구분, as_of, legacy Episodic 배제, evidence 없는 결과의 빈 상태, CouchDB feeder의 정상/격리 선택, timeline의 prompt/work/response 구분 |
| 검증 안 함 | 실제 Pi 모델 추출 의미 품질, live CouchDB readback, feeder의 정상/영구 격리 선택, PG commit/Neo4j 승격, production |
| 금지 | production 쓰기, live import, merge, `beam-free` 호출, 구현 branch 수정 |

## 질의 세트

`pi_semantic_graph_queries.json`은 프로젝트·provider·agent별 합성 세션과 대표 자연어 질의를 담는다. `session_graph` 13개, `timeline` 9개 질의가 있다.

- 프로젝트: `neurons`, `neurons-ops`, `dendrite`
- provider/agent: `opencode`/OMP DeepSeek, `codex`/Codex Terra, `claude`/Claude
- 역할: 사용자 프롬프트(`user`/`prompt`), tool call·편집(`assistant`/`tool_call`·`edit`), tool 결과(`tool`/`tool_result`), 최종 응답(`assistant`/`response`)
- 특수 케이스: 다른 세션, 다른 프로젝트, as_of 과거, evidence 없음, legacy Episodic trap, 영구 격리, tool 실패, 분쟁 support, 미지원 session 필터
- 두 조회 레인: `session_graph`(PiFact)와 `timeline`(PiTimelineEvent: prompt/work/response). 타임라인 질의는 `lane: "timeline"`으로 표시한다.

각 질의의 `expected`는 다음을 지정한다.

- `sessions`, `forbid_sessions`: 세션 provenance
- `roles`, `action_kinds`, `ordinals`: 사용자 요청/작업/응답 구분과 원천 위치
- `call_refs`, `outcomes`: tool 호출-결과 연결과 성공/실패 보존
- `must_include_any`: 관련성
- `required_fields`: 결과에 반드시 노출되어야 하는 provenance 필드
- `empty`: 근거 없는 결과를 만들지 않았는지

## provenance와 허용 오차

- project, provider, session_id_hash, role, action_kind: **exact**
- source ordinal: **exact**
- redacted UTF-8 범위: **exact** (fixture turn 전체 범위)
- quote_sha256: **exact**
- observed_at: `exact_turn_ts`일 때 **±300초**. `missing`은 해당 fixture가 missing일 때만 허용하며, exact fixture에서 missing이면 FAIL.
- support는 `support_id`, ordinal, 범위, quote hash, timestamp_quality를 가져야 하며, disputed-only support는 확인된 사실로 노출되면 FAIL.
- 결과의 `source`/`authority_source`/`entity_type`/metadata 어디에도 legacy Episodic/Graphiti가 섞이면 FAIL.

## 실행

구현 branch 검증:

```bash
cd worker
PI_SEMANTIC_IMPL=1 \
PYTHONPATH=/path/to/impl/worker/lib \
python -m pytest \
  -o pythonpath=/path/to/impl/worker/lib \
  tests/test_pi_semantic_graph_impl_contract.py -q
```

`-o pythonpath=...`가 필요하다. `worker/pyproject.toml`의 `pythonpath = ["lib", ...]`가
PYTHONPATH보다 먼저 test branch의 `lib`를 주입하면 구현 branch가 아니라 현재 branch를
import하기 때문이다.

하네스 단독 보고서:

```bash
cd worker
PYTHONPATH=/path/to/impl/worker/lib \
python tests/pi_semantic_graph_harness.py \
  --backend resolver \
  --query-set tests/fixtures/pi_semantic_graph_queries.json \
  --output /tmp/pi-semantic-report.json
```

`brain.query` 레인도 같은 fixture로 실행할 수 있다.

```bash
PYTHONPATH=/path/to/impl/worker/lib \
python tests/pi_semantic_graph_harness.py --backend brain_query
```

`brain.query`는 `session_graph`(PiFact)와 `session_graph_events`(PiTimelineEvent)를
분리해 반환한다. 하네스는 timeline 질의를 `session_graph_events`에서 읽는다.

하네스 자체 회귀 테스트(구현 branch 없이 실행 가능):

```bash
cd worker
python -m pytest tests/test_pi_semantic_graph_harness.py -q
```

## PASS/FAIL

- acceptance 질의가 모두 PASS면 `overall=PASS`.
- acceptance 질의에 FAIL이 있으면 `overall=FAIL`.
- acceptance 질의가 UNVERIFIED면 `overall=UNVERIFIED`.
- `acceptance=false`인 gap 질의(quarantine fixture, 미지원 session 필터)는 `gaps`에 별도 기록하며, PASS로 승격하지 않는다.
- 빈 결과가 기대되는 질의에서 항목이 반환되면 FAIL. 반대로 결과가 없을 때 상태를 숨기거나 추정 항목을 채우면 FAIL.
