# Pi 시멘틱 그래프 검증 보고 (2026-12-03)

## 범위·revision

- 테스트 branch: `test/pi-semantic-graph` (base `origin/main` `f168c359`)
- 최신 구현 head: PR **#507** @ `e9be38e77d21cdc2901d58dd110f85b885de6c81`
  - PR: https://github.com/pureliture/neurons/pull/507 (`OPEN`, `MERGEABLE`, 미병합)
  - 이전: `8194ba4a`(docs) → `ea685e58`(session filter/call_ref) → `6db862db` → `e54953c2` → `9da5c96a`
  - clean detached worktree `/tmp/neurons-pr507-revalidate`
- 금지 준수: production 쓰기 없음, live import 없음, merge 없음, `beam-free` 없음, 구현 branch 수정 없음.

## 확장한 harness

| 자산 | 변경 |
| --- | --- |
| `worker/tests/fixtures/pi_semantic_graph_queries.json` | 20 질의(acceptance 16, gap 4). PiFact role/action 5개를 timeline lane으로 재매핑. `t_call_ref_tool_result` 추가. |
| `worker/tests/pi_semantic_graph_harness.py` | real sqlite `Ledger`로 `brain.query` temporal 경로 실행. resolver/brain_query session filter. timeline `call_ref`/명시 필드 검증. |
| `worker/tests/test_pi_semantic_brain_query_filters.py` | `brain.query` session filter 정상/fact/event/invalid hash/missing provenance 4 케이스. |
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

## 최신 head @ e9be38e7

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
# 3 passed, 1 failed (invalid hash)
```

| 항목 | 결과 |
| --- | --- |
| Resolver lane | **PASS** — 16/16, gap 4 |
| `brain.query` lane | **PASS** — 16/16, gap 4 |
| timeline `call_ref` query | **PASS** |
| session-scoped fact/event query | **PASS** |
| as_of (`core_brain` schema) | **PASS** |
| 구현 계약 | 14 passed |
| PR Pi 테스트 | 156 passed |
| graph/runtime 영향 | 74 passed |
| `brain.query` filter tests | 3 passed, **1 failed** |

## 남은 FAIL / 필요한 코드 수정

1. **invalid session hash 미거부** — `brain.query(session_id_hash="not-a-sha256-hash")`가
   `ValueError` 없이 빈 결과를 반환한다. `session_id_hash`가 비어 있지 않으면
   `^sha256:[0-9a-f]{64}$`를 검증하고 `ValueError`로 거부해야 한다. 빈 문자열은 허용.
   - 대상: `tests/test_pi_semantic_brain_query_filters.py::test_brain_query_rejects_invalid_session_hash`
2. **live CouchDB 접근 없음** — 현재 세션에 `COUCHDB_URL`, `COUCHDB_DB`,
   `COUCHDB_USER`, `COUCHDB_PASSWORD`가 없다. `pi_semantic_live_couchdb_smoke.py`는
   env names만 검사하고 secret을 출력하지 않으며, 현재 `blocked`.
   - Atlas에 필요한 정보: read-only endpoint, DB name, read-only user/password(또는 token), TLS/CA.
   - 값은 채팅/로그에 출력하지 않는다.
3. **PiFact role/action_kind/call_ref/outcome** — 계약상 `PiTimelineEvent` 소유.
   PiFact role 질의는 timeline lane으로 재매핑되어 PASS. PiFact 자체 필드는 gap으로 유지.
4. **live 미검증** — CouchDB readback, PG commit, Neo4j promotion, 실제 Pi 모델 추출 품질.
5. **Pi-wire 제한** — canonical `role:` 구조 없는 chunk는 `role_structure_missing` 제외.

## 판정

- **최신 head @ e9be38e7: FAIL (필수 1건)** — invalid session hash 거부만 남음.
- Resolver/brain_query 16/16, call_ref, valid session filter, as_of, timeline ordering은 PASS.
- 위 1건 수정 후 동일 matrix를 재실행하면 PASS 예상. PR merge 승인 아님(live 미검증).
