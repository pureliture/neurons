# Pi 시멘틱 그래프 검증 보고 (2026-12-03)

## 범위·revision

- 테스트 branch: `test/pi-semantic-graph` (base `origin/main` `f168c359`)
- 최신 구현 head: PR **#507** @ `a130109c35c82a0e63a0e6462c1127d396daef99`
  - PR: https://github.com/pureliture/neurons/pull/507 (`OPEN`, `MERGEABLE`, 미병합)
  - 이전: `0704fbc1`(selection split) → `4461d667`(parser) → `a96e3d3c` → `e421e5f0`(invalid hash)
  - `a130109c`은 `migration_cli --tool-evidence --session-id-hash` 필터와 dry-run `requested_sessions`/`missing_sessions` report를 추가한다.
  - clean detached worktree `/tmp/neurons-pr507-revalidate`
- 금지 준수: production 쓰기 없음, live import 없음, merge 없음, `beam-free` 없음, 구현 branch 수정 없음.

## 확장한 harness

| 자산 | 변경 |
| --- | --- |
| `worker/tests/fixtures/pi_semantic_graph_queries.json` | 20 질의(acceptance 16, gap 4). PiFact role/action 5개를 timeline lane으로 재매핑. `t_call_ref_tool_result` 추가. |
| `worker/tests/pi_semantic_graph_harness.py` | real sqlite `Ledger`로 `brain.query` temporal 경로 실행. resolver/brain_query session filter. timeline `call_ref`/명시 필드 검증. |
| `worker/tests/test_pi_semantic_brain_query_filters.py` | `brain.query` schema/dispatch/service invalid hash + 정상 fact/event + missing provenance 6 케이스. |
| `worker/tests/test_pi_semantic_graph_impl_contract.py` | timeline work의 call/result 동일 이벤트 연결, ordering, untimed timestamp 비날조 test. |
| `worker/tests/pi_semantic_live_couchdb_smoke.py` | CouchDB read-only feed/timeline/query smoke runner. per-session prompt/work/response, bundle count, target/negative selection. secret/raw body 미출력. |
| `worker/tests/pi_semantic_live_neo4j_smoke.py` | Neo4j read-only PiFact smoke for real project (`pi-lease-verify`). count/fact ids만 출력. |

## 이전 baseline @ 6db862db

```bash
PYTHONPATH=/tmp/neurons-pr507-revalidate/worker/lib \
python tests/pi_semantic_graph_harness.py
# overall=FAIL, acceptance 16: 15 pass / 1 fail (call_ref), gap 4
```

- `brain.query` session filter 미지원: 4 filter tests TypeError.
- `t_call_ref_tool_result`: `missing_provenance:call_ref`.
- as_of는 real sqlite Ledger로 PASS.

## 최신 head @ a130109c

```bash
cd worker
PYTHONPATH=/tmp/neurons-pr507-revalidate/worker/lib \
python tests/pi_semantic_graph_harness.py
# overall=PASS, acceptance 16/16, gap 4

PYTHONPATH=/tmp/neurons-pr507-revalidate/worker/lib \
python tests/pi_semantic_graph_harness.py --backend brain_query
# overall=PASS, acceptance 16/16, gap 4

PI_SEMANTIC_IMPL=1 \
PYTHONPATH=/tmp/neurons-pr507-revalidate/worker/lib \
python -m pytest -o pythonpath=/tmp/neurons-pr507-revalidate/worker/lib \
  tests/test_pi_semantic_graph_impl_contract.py -q
# 14 passed

PI_SEMANTIC_IMPL=1 \
PYTHONPATH=/tmp/neurons-pr507-revalidate/worker/lib \
python -m pytest -o pythonpath=/tmp/neurons-pr507-revalidate/worker/lib \
  tests/test_pi_semantic_brain_query_filters.py -q
# 6 passed
```

| 항목 | 결과 |
| --- | --- |
| Resolver lane | **PASS** — 16/16, gap 4 |
| `brain.query` lane | **PASS** — 16/16, gap 4 |
| timeline `call_ref` query | **PASS** |
| session-scoped fact/event query | **PASS** |
| as_of (`core_brain` schema) | **PASS** |
| 구현 계약 | 14 passed |
| PR Pi 테스트 | 171 passed |
| graph/runtime 영향 | 74 passed |
| `brain.query` filter tests | **6 passed** |

## 남은 gap / 필요한 코드 수정

- **필수 코드 수정 없음** — invalid hash는 MCP schema `pattern`, dispatch, `KnowledgeSearchService.brain_query`에서 `ValueError`로 거부된다. 빈 문자열은 허용한다.
- **live CouchDB smoke 결과** — `kubectl port-forward svc/neurons-couchdb 15984:5984`와
   secret env로 read-only 실행했다. secret 값과 raw transcript body는 출력하지 않았다. `selection_status=FAIL`.
   - strict tool-evidence selection: 19 sessions scanned, **0 selected**; 14 `tool_evidence_body_missing`, 4 `tool_evidence_missing`, 1 `source_locator_missing`.
   - prompt/response-only selection: **5 selected**, roles **prompt=11 / work=0 / response=30**.
     - `work_zero_sessions` 5건, `status=FAIL_WORK_MISSING`, `gap=work_missing`. work=0을 PASS로 처리하지 않는다.
     - 각 세션 `tool_evidence_state=body_missing`, `work_unavailable=true`.
   - 기준 세션 `sha256:001d3a...fc8c523` (`workspace-stocks`):
     - strict: `tool_evidence_body_missing`으로 제외.
     - prompt/response-only: `prompt=2 / work=0 / response=7`, `tool_evidence_bundles=9`, `tool_evidence_body_missing` 9건, `work_unavailable=true`, `status=FAIL`.
   - parser는 chunk header와 split merge를 처리해 `role_structure_missing`은 사라졌다. 남은 차단은 bundle body 부재다.
   - 독립 read-only 표본: `tool_evidence_bundle` 1000건 중 **body empty/missing 1000건, non-empty 0건**. 이는 selection/parser가 아니라 **data blocker**다.
   - assistant-only negative case가 선택되면 FAIL로 기록한다. 이번 실행은 strict 0 selected / prompt-response 5 selected but work=0.
   - timelines 5(prompt-response only), events 41, query_items 0. all-role 목표 미달.
- **live Neo4j read** — `kubectl port-forward svc/neurons-neo4j 17687:7687`와 secret env로 read-only 실행.
   - `project=pi-lease-verify`, `query=lease`, `limit=3` → **3 facts**, evidence_refs `[1,1,1]`.
   - fact text/credential은 출력하지 않았다. `project=neurons`는 0 facts.
- **PiFact role/action_kind/call_ref/outcome** — 계약상 `PiTimelineEvent` 소유.
   PiFact role 질의는 timeline lane으로 재매핑되어 PASS. PiFact 자체 필드는 gap으로 유지.
- **live 미검증** — PG commit, 실제 Pi 모델 추출 품질. Neo4j read는 3 facts로 PASS했지만 CouchDB selection은 0/28.
- **tool evidence data**: 기준 세션의 9 bundle docs가 body 없이 6 keys만 가진다. `tool_evidence_body_missing`이며 `work` event 생성이 불가능하다.
- **Pi-wire 제한** — canonical `role:` 구조 없는 chunk는 `role_structure_missing` 제외.

## 판정

- **최신 head @ a96e3d3c: PASS (조건부)** — resolver/brain_query 16/16, call_ref, session filter(schema/dispatch/service 포함), as_of, timeline ordering 모두 PASS. 필수 코드 수정 없음.
- **PR merge 승인 아님**: live CouchDB는 28세션 중 0 selected, 기준 세션도 `tool_evidence_body_missing`; live Neo4j read만 PASS.
- **필요한 live 수정**: 기준 세션 bundle docs에 `### … category/outcome` body가 없다. prompt/response-only selection에서 5세션 prompt/response는 확인됐지만 work=0이다. ingest/backfill에서 bundle body를 복원해야 work lane이 PASS한다. 역할 추측은 금지.
