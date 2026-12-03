# Pi 시멘틱 그래프 검증 보고 (2026-12-03)

## 범위

- 테스트 branch: `test/pi-semantic-graph` (base `origin/main` `f168c359`)
- 구현 후보: `feat/pi-semantic-graph` 작업 트리
  - base: `2139121035d553489a27a02d8cecdd9e55903906`
  - 작업 트리 diff sha256: `c8bba912acafdae0bb48337b6ce267158b0db727b2144b43faa425a4ad32b500`
  - **커밋/PR 아님**. 구현 담당이 아직 작업 중인 uncommitted 후보이므로, 최종 PR revision에서 재실행이 필요하다.
- 금지 준수: production 쓰기 없음, live import 없음, merge 없음, `beam-free` 호출 없음, 구현 branch 수정 없음.

## 자산

| 파일 | 역할 |
| --- | --- |
| `worker/tests/fixtures/pi_semantic_graph_queries.json` | 6개 합성 세션, 24개 질의(acceptance 15, gap 9) |
| `worker/tests/pi_semantic_graph_harness.py` | `session_graph`/`timeline` 두 레인 검증 하네스 |
| `worker/tests/test_pi_semantic_graph_harness.py` | 하네스 자체 회귀 18개 |
| `worker/tests/test_pi_semantic_graph_impl_contract.py` | 구현 branch 계약 13개 (env gate) |

질의 커버리지: 프로젝트 `neurons`, `neurons-ops`, `dendrite`; provider `opencode`, `codex`, `claude`; 사용자 프롬프트, tool call/편집, tool 결과, 최종 응답, cross-session, cross-project, as_of, evidence 없음, legacy trap, 격리, tool 실패, 분쟁 support, 미지원 session 필터.

## 실행 결과

### 1. 구현 후보 (uncommitted `feat/pi-semantic-graph`)

```bash
cd worker
PI_SEMANTIC_IMPL=1 \
PYTHONPATH=<impl>/worker/lib \
python -m pytest -o pythonpath=<impl>/worker/lib \
  tests/test_pi_semantic_graph_impl_contract.py -q
# 13 passed

PYTHONPATH=<impl>/worker/lib \
python tests/pi_semantic_graph_harness.py --output /tmp/pi-semantic-report.json
# overall=PASS
# acceptance_total=15, acceptance_pass=15, acceptance_fail=0, gap_total=9
```

- `session_graph` acceptance: cross-session, cross-project, as_of, no-evidence, legacy trap, dispute, PiFact 의미 fact 2건 → PASS
- `timeline` acceptance: prompt, work(tool_call/edit), tool result, final response, tool failure → PASS
- evidence/support, ordinal, observed_at, quote hash, session/provider provenance → PASS
- legacy Episodic 미사용, 빈 결과 비합성 → PASS

### 2. 기준선 `origin/main` (`f168c359`)

```bash
PYTHONPATH=<main>/worker/lib python tests/pi_semantic_graph_harness.py
# overall=FAIL
# acceptance_total=15, acceptance_pass=5, acceptance_fail=10
```

기준선은 PiFact 항목에 session/provider provenance가 없고 timeline 레인이 없어 핵심 질의가 실패한다. 하네스가 실제 결손을 감지함을 확인했다.

### 3. 구현 후보 자체 targeted tests

```bash
cd <impl>/worker
python -m pytest \
  tests/test_pi_timeline_recall.py \
  tests/test_pi_couchdb_feed.py \
  tests/test_pi_timeline_projection.py \
  tests/test_pi_graph_resolver.py \
  tests/test_pi_neo4j_store_and_adapter.py -q
# 48 passed
```

## 남은 gap (PASS로 승격하지 않음)

1. **PiFact role/action_kind/call_ref/outcome**: timeline 레인이 역할·작업·결과를 담당하고 PiFact 카드는 이를 노출하지 않는다. `q_user_prompt_neurons`, `q_agent_actions_neurons`, `q_tool_result_neurons`, `q_final_response_neurons`, `q_tool_failure_ops`는 gap으로 기록. timeline 동등 질의는 PASS.
2. **session 필터**: `GraphFirstResolver.resolve`에 session 인자가 없어 `session_filter_*` 질의는 `UNVERIFIED(session_filter_unsupported)`. 무시가 아니라 명시적 gap.
3. **격리 선택**: fixture/feeder 단위에서 `source_status=quarantined`, explicit exclusion, malformed chunk를 검증했지만, live CouchDB backfill·promotion 경로 전체는 미검증.
4. **project provenance**: 결과 scope에서 추론 가능한 경우 허용했다. 항목 자체의 project 노출은 timeline/PiFact 카드에서 확인 필요.
5. **미검증 영역**: 실제 Pi 모델 추출 의미 품질, live CouchDB readback, PG commit/Neo4j 승격, production 적용. fixture/정적 검증과 동일하지 않다.

## 판정

- **정성 수용 기준 (fixture 기반 read lane): PASS** — 15/15 acceptance.
- **PR/merge 승인 아님**: 구현 후보가 uncommitted이며, live CouchDB/PG/Neo4j·모델 추출 품질은 미검증.
- 구현 PR revision이 확정되면 같은 명령을 재실행해 revision을 보고서에 고정한다.
