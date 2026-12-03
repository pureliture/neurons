# Pi 시멘틱 그래프 검증 보고 (2026-12-03)

## 범위·revision

- 테스트 branch: `test/pi-semantic-graph` (base `origin/main` `f168c359`)
- 최신 구현 head: PR **#507** @ `e421e5f0321771b08f1e40e1fd3291fbe643994d`
  - PR: https://github.com/pureliture/neurons/pull/507 (`OPEN`, `MERGEABLE`, 미병합)
  - 이전: `e9be38e7`(docs) → `8194ba4a`(docs) → `ea685e58`(session filter/call_ref) → `6db862db` → `e54953c2` → `9da5c96a`
  - `e421e5f0`은 invalid hash 서비스 검증과 `system_observed` chunk skip을 추가한다.
  - clean detached worktree `/tmp/neurons-pr507-revalidate`
- 금지 준수: production 쓰기 없음, live import 없음, merge 없음, `beam-free` 없음, 구현 branch 수정 없음.

## 확장한 harness

| 자산 | 변경 |
| --- | --- |
| `worker/tests/fixtures/pi_semantic_graph_queries.json` | 20 질의(acceptance 16, gap 4). PiFact role/action 5개를 timeline lane으로 재매핑. `t_call_ref_tool_result` 추가. |
| `worker/tests/pi_semantic_graph_harness.py` | real sqlite `Ledger`로 `brain.query` temporal 경로 실행. resolver/brain_query session filter. timeline `call_ref`/명시 필드 검증. |
| `worker/tests/test_pi_semantic_brain_query_filters.py` | `brain.query` schema/dispatch/service invalid hash + 정상 fact/event + missing provenance 6 케이스. |
| `worker/tests/test_pi_semantic_graph_impl_contract.py` | timeline work의 call/result 동일 이벤트 연결, ordering, untimed timestamp 비날조 test. |
| `worker/tests/pi_semantic_live_couchdb_smoke.py` | CouchDB read-only 5세션 feed/timeline/query smoke runner. secret 미출력, env 없으면 blocked. |

## 이전 baseline @ 6db862db

```bash
PYTHONPATH=/tmp/neurons-pr507-revalidate/worker/lib \
python tests/pi_semantic_graph_harness.py
# overall=FAIL, acceptance 16: 15 pass / 1 fail (call_ref), gap 4
```

- `brain.query` session filter 미지원: 4 filter tests TypeError.
- `t_call_ref_tool_result`: `missing_provenance:call_ref`.
- as_of는 real sqlite Ledger로 PASS.

## 최신 head @ e421e5f0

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
| PR Pi 테스트 | 163 passed |
| graph/runtime 영향 | 74 passed |
| `brain.query` filter tests | **6 passed** |

## 남은 gap / 필요한 코드 수정

- **필수 코드 수정 없음** — invalid hash는 MCP schema `pattern`, dispatch, `KnowledgeSearchService.brain_query`에서 `ValueError`로 거부된다. 빈 문자열은 허용한다.
- **live CouchDB 접근 없음** — 현재 세션에 `COUCHDB_URL`, `COUCHDB_DB`,
   `COUCHDB_USER`, `COUCHDB_PASSWORD`가 없다. `pi_semantic_live_couchdb_smoke.py`는
   env names만 검사하고 secret을 출력하지 않으며, 현재 `blocked`.
   - Atlas에 필요한 정보: read-only endpoint, DB name, read-only user/password(또는 token), TLS/CA.
   - 값은 채팅/로그에 출력하지 않는다.
- **PiFact role/action_kind/call_ref/outcome** — 계약상 `PiTimelineEvent` 소유.
   PiFact role 질의는 timeline lane으로 재매핑되어 PASS. PiFact 자체 필드는 gap으로 유지.
- **live 미검증** — CouchDB readback, PG commit, Neo4j promotion, 실제 Pi 모델 추출 품질.
- **Pi-wire 제한** — canonical `role:` 구조 없는 chunk는 `role_structure_missing` 제외.

## 판정

- **최신 head @ e421e5f0: PASS (조건부)** — resolver/brain_query 16/16, call_ref, session filter(schema/dispatch/service 포함), as_of, timeline ordering 모두 PASS. 필수 코드 수정 없음.
- **PR merge 승인 아님**: live CouchDB/PG/Neo4j·실제 모델 추출 품질은 미검증.
- live smoke는 read-only 접근 정보 부재로 `blocked`. Atlas 제공 후 5세션 smoke를 실행한다.
