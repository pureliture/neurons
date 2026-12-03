# Pi 시멘틱 그래프 검증 보고 (2026-12-03)

## 범위·revision

- 테스트 branch: `test/pi-semantic-graph` (base `origin/main` `f168c359`)
- 최신 구현 head: PR **#507** @ `2d997281ed7cac59847102eddcb2a6efc8244258`
  - PR: https://github.com/pureliture/neurons/pull/507 (`OPEN`, `MERGEABLE`, 미병합)
  - 이전: `04e6f291`(real-source extractor) → `a130109c` → `0704fbc1` → `4461d667`
  - `2d997281`은 v2 chunk transcript와 source work event를 파싱한다.
  - clean detached worktree `/tmp/neurons-pr507-revalidate`
- 이 검증 실행은 production 쓰기·live import·merge·`beam-free`를 수행하지 않았다.
- live 관찰:
  - `09716e…`는 live CouchDB에 **59 v2 chunks**로 존재하며 `tool_evidence_bundle` 문서는 0건이다. work lane은 v2 source event에서 생성된다. 이 runner가 문서를 쓰지 않았으므로 외부 import 결과로 본다.
  - 기존 `001d3a…`는 v1 bundle 9건이 모두 metadata-only(`body` 없음)다.
  - `09716e…`의 bundle 5건 repair 여부는 live에서 확인되지 않았다(bundle 0건). `001d3a…`도 여전히 body missing이다.

## 확장한 harness

| 자산 | 변경 |
| --- | --- |
| `worker/tests/fixtures/pi_semantic_graph_queries.json` | 20 질의(acceptance 16, gap 4). PiFact role/action 5개를 timeline lane으로 재매핑. `t_call_ref_tool_result` 추가. |
| `worker/tests/pi_semantic_graph_harness.py` | real sqlite `Ledger`로 `brain.query` temporal 경로 실행. resolver/brain_query session filter. timeline `call_ref`/명시 필드 검증. |
| `worker/tests/test_pi_semantic_brain_query_filters.py` | `brain.query` schema/dispatch/service invalid hash + 정상 fact/event + missing provenance 6 케이스. |
| `worker/tests/test_pi_semantic_graph_impl_contract.py` | timeline work의 call/result 동일 이벤트 연결, ordering, untimed timestamp 비날조 test. |
| `worker/tests/pi_semantic_live_couchdb_smoke.py` | CouchDB read-only feed/timeline/query smoke runner. target session을 bounded selection에 포함하고, bundle count가 아니라 work availability/role completeness로 PASS를 판정한다. secret/raw body 미출력. |
| `worker/tests/pi_semantic_live_neo4j_smoke.py` | Neo4j read-only PiFact smoke for real project (`pi-lease-verify`). count/fact ids만 출력. |
| `worker/tests/pi_semantic_real_source_tool_evidence.py` | local Codex source에서 session prefix로 tool evidence만 추출·집계. raw body/path 미출력. |

## 최신 head @ 2d997281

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
  tests/test_pi_semantic_graph_impl_contract.py tests/test_pi_semantic_brain_query_filters.py -q
# 21 passed

PYTHONPATH=/tmp/neurons-pr507-revalidate/worker/lib \
python -m pytest tests/test_pi_semantic_graph_harness.py -q
# 18 passed
```

| 항목 | 결과 |
| --- | --- |
| Resolver lane | **PASS** — 16/16, gap 4 |
| `brain.query` lane | **PASS** — 16/16, gap 4 |
| timeline `call_ref` query | **PASS** |
| session-scoped fact/event query | **PASS** |
| as_of (`core_brain` schema) | **PASS** |
| 구현 계약 + brain filter | **21 passed** |
| 하네스 자체 | **18 passed** |
| PR Pi 테스트 | **186 passed** |
| graph/runtime 영향 | **74 passed** |

## Real-source (in-memory, read-only)

- local Codex `2026/12/03` session `09716e…`: `custom_tool_call` exec 54개 + outputs.
- `extract_tool_evidence` 결과: **5 records** (`live_proof=1`, `test_result=4`).
- in-memory migration + tool-evidence:
  - `bundles=5`, `requested_sessions=1`, `missing_sessions=[]`
  - feed target selected (`project=atlas`)
  - timeline **prompt=7 / work=5 / response=19**, `gaps=[]`
- 같은 project의 `f829…`도 선택되지만 `prompt=7 / work=0 / response=9`, `work_unavailable` gap이다.

## Live v2 CouchDB — PASS

`project=atlas`, target `sha256:09716ed64ff…`

- live session: **59 v2 chunks**, `tool_evidence_bundles=0`, `tool_evidence_state=available`
- strict selection: **1 selected**, `selection_status=PASS`
- roles: **prompt=27 / work=154 / response=67**
- `timeline_gaps=[]`, `work_unavailable=false`
- prompt/response-only selection도 **PASS**, 동일 roles
- events **248**
- 즉 v2 chunk의 source work event만으로 full work lane이 동작하며 bundle body가 필요 없다.

## Live v1 CouchDB — FAIL (data blocker)

`project=workspace-stocks`, target `sha256:001d3a1d…`

- strict tool-evidence selection: **0/19 selected**
  - `tool_evidence_body_missing` 14
  - `tool_evidence_missing` 4
  - `source_locator_missing` 1
- prompt/response-only selection: **5 selected**, **prompt=11 / work=0 / response=30**, `FAIL_WORK_MISSING`
- target `001d3a`: prompt=2 / work=0 / response=7
  - `tool_evidence_bundles=9`, 모두 metadata-only
  - `tool_evidence_body_missing` 9, `work_unavailable=true`, status **FAIL**
- `001d3a`는 provider source가 없어 v2/repair로 해소되지 않는다.

## Live Neo4j — PASS

- `project=pi-lease-verify`, `query=lease`, `limit=3`
- **3 facts**, `fact_ids=f347c,f450_jenkins_deployed,f295_traefik_conflict`
- `evidence_refs=[1,1,1]`
- `project=neurons` → 0 facts
- fact text/credential은 출력하지 않았다.

## 남은 gap / 필요한 수정

- **v2 live work lane PASS** — `09716e` 59 chunks, 27/154/67, gaps 0. bundle 없이 동작.
- **v1 live data blocker** — `001d3a` bundle 9건 body missing; provider source도 없음. repair/import에는 production write 승인이 필요하다.
- **fallback 계약 미합의** — prompt/response-only를 수용해도 `FAIL_WORK_MISSING`을 유지한다. work=0을 PASS로 승격하지 않는다.
- **assistant-only negative** — 선택되면 FAIL로 기록한다.
- **PiFact role/action_kind/call_ref/outcome** — 계약상 `PiTimelineEvent` 소유. PiFact role 질의는 timeline lane으로 재매핑되어 PASS. PiFact 자체 필드는 gap으로 유지.
- **PG commit / 실제 모델 추출 품질** — 미검증.
- **PR 필수 코드 수정 없음** — parser/v2 feed/selection은 fixture와 live v2에서 PASS.

## 판정

- **Fixture/real-source: PASS** — resolver/brain_query 16/16, call_ref, session filter, as_of, timeline ordering, in-memory 7/5/19.
- **Live v2 CouchDB: PASS** — 09716e prompt 27 / work 154 / response 67, gaps [].
- **Live v1 CouchDB: FAIL** — 001d3a prompt 2 / work 0 / response 7, bundle body missing; fallback 11/0/30.
- **Live Neo4j: PASS** — 3 facts.
- **PR merge 승인 아님** — v1 legacy data와 fallback 계약이 남아 있다. production repair/import는 별도 승인 없이 수행하지 않는다.
