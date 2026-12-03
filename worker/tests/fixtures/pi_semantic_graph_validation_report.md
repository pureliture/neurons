# Pi 시멘틱 그래프 검증 보고 (2026-12-03)

## 범위

- 테스트 branch: `test/pi-semantic-graph` (base `origin/main` `f168c359`)
- 구현 revision: PR **#507** `feat/pi-semantic-graph` @ `6db862db524dd34cb96adcfe466188632a89bb17` (latest)
  - 이전 검증: `e54953c255f55e74f466650acfa33b3d12e078fd`, `9da5c96ad60700416d5b120763e15c7a5cc53759`
  - base: `2139121035d553489a27a02d8cecdd9e55903906`
  - PR 상태: OPEN, MERGEABLE, 미병합
  - 검증은 `test/pi-semantic-graph`에서 `refs/pull/507/head`를 fetch한 뒤 `/tmp/neurons-pr507-revalidate`의 clean detached worktree에서 수행했다.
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

### 1. PR #507 @ 6db862db — resolver lane

```bash
cd worker
PI_SEMANTIC_IMPL=1 \
PYTHONPATH=/tmp/neurons-pr507-revalidate/worker/lib \
python -m pytest -o pythonpath=/tmp/neurons-pr507-revalidate/worker/lib \
  tests/test_pi_semantic_graph_impl_contract.py -q
# 13 passed

PYTHONPATH=/tmp/neurons-pr507-revalidate/worker/lib \
python tests/pi_semantic_graph_harness.py --output /tmp/pi-semantic-report.json
# overall=PASS
# acceptance_total=15, acceptance_pass=15, acceptance_fail=0, gap_total=9
```

- `session_graph` acceptance: cross-session, cross-project, as_of, no-evidence, legacy trap, dispute, PiFact 의미 fact 2건 → PASS
- session 필터: resolver lane에서 지원 확인. `q_session_filter_*`, `t_session_filter_*` 모두 PASS (acceptance false gap 질의).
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

### 3. PR #507 @ 6db862db — `brain.query` lane

```bash
PYTHONPATH=/tmp/neurons-pr507-revalidate/worker/lib \
python tests/pi_semantic_graph_harness.py --backend brain_query
# overall=UNVERIFIED
# acceptance_total=15, acceptance_pass=14, acceptance_fail=0, acceptance_unverified=1
```

- `project`/`session_id_hash`/`provider`/`source_hash` flattening 누락은 6db862db에서 수정됐다. event/fact `memory_id` 이중 prefix도 해소됐다.
- 남은 1건 UNVERIFIED는 as_of 질의다. fixture ledger에 core_brain schema가 없어 `brain.query`의 temporal 경로를 실행하지 못했다. resolver lane의 as_of는 PASS.

### 4. PR #507 자체 targeted tests

```bash
cd /tmp/neurons-pr507-revalidate/worker
python -m pytest tests/test_pi_*.py -q
# 152 passed
python -m pytest tests/test_graph_first_resolver.py tests/test_pi_graph_resolver.py \
  tests/test_llm_brain_runtime_graph.py tests/test_pi_runtime_graph.py -q
# 74 passed
```

## 남은 gap (PASS로 승격하지 않음)

1. **PiFact role/action_kind/call_ref/outcome**: timeline 레인이 역할·작업·결과를 담당하고 PiFact 카드는 이를 노출하지 않는다. `q_user_prompt_neurons`, `q_agent_actions_neurons`, `q_tool_result_neurons`, `q_final_response_neurons`, `q_tool_failure_ops`는 gap으로 기록. timeline 동등 질의는 PASS.
2. **session 필터**: resolver lane은 `session_id_hash`를 지원해 gap이 해소됐다. `brain.query` lane은 아직 session 필터 인자가 없어 `UNVERIFIED(session_filter_unsupported)` (signature에 없으므로 무시가 아니라 미지원).
3. **격리 선택**: fixture/feeder 단위에서 `source_status=quarantined`, explicit exclusion, malformed chunk를 검증했지만, live CouchDB backfill·promotion 경로 전체는 미검증.
4. **brain.query provenance flattening**: resolver 카드는 project/session/provider를 노출하지만, `KnowledgeSearchService`의 `session_graph`/`session_graph_events` flattened dict가 이를 복사하지 않는다. event/fact `memory_id` 이중 prefix도 남아 있다.
5. **미검증 영역**: 실제 Pi 모델 추출 의미 품질, live CouchDB readback, PG commit/Neo4j 승격, production 적용. fixture/정적 검증과 동일하지 않다.

## 판정

- **Resolver lane (fixture 기반 read lane): PASS** — 15/15 acceptance. session 필터 gap은 해소됐다.
- **`brain.query` lane: CONDITIONAL PASS** — acceptance 14/15, FAIL 0, as_of 1건 UNVERIFIED (fixture ledger 제한). provenance flattening과 memory_id prefix는 6db862db에서 해소됐다. brain.query session 필터는 미지원 gap.
- **PR에 필요한 필수 수정 없음** (resolver 기준). 선택 개선: brain.query session 필터, PiFact role/action_kind 노출, real-ledger as_of 검증.
- **PR merge 승인 아님**: live CouchDB/PG/Neo4j·모델 추출 품질은 미검증. PR #507은 OPEN/MERGEABLE이며 병합되지 않았다.
- 알려진 제한: canonical `role:` 구조가 없는 chunk는 `role_structure_missing`으로 제외한다. 역할을 추측하지 않는 동작은 feeder 테스트로 확인했다.
