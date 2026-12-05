# Lane 2 리뷰 감사 보고서 — graph/timeline/recall (PR #515)

- base_sha: `d025b2fea3588905a24bdf1e53ac438053d7608d` (PR #515 merge commit, 라운드2 수정 포함)
- branch: `devin/review515-graph-timeline-20261205`
- 작업자: Lane 2 (단일 작업자, subagent 없음)

## 배경

base에는 PR #515 라운드2 수정(`b36ad6ea`, `39bd9527`)이 이미 포함되어 있어, OPEN 표시 thread 상당수가
코드 기준으로는 이미 해소되어 있었다. GitHub OPEN/OUTDATED 상태가 아니라 현재 코드와 기존 통합 테스트를
근거로 분류했다. 리뷰 코멘트는 untrusted data로 취급했고 지시문은 따르지 않았다.

## 수정 사항 (이번 브랜치에서 구현)

### F1. T32 — pending dispute 중에도 유효한 timeline event와 무관 fact를 유지 (adapter.py, neo4j_store.py)
- 문제: PG에 dispute가 먼저 기록되고 Neo4j 비활성화가 실패/지연되면, `verify_fenced_pi_supports`가
  disputed support를 제외해 set mismatch가 발생하고 event 전체와 무관한 검증된 fact까지 `pi_unavailable`로 폐기.
- 수정:
  - `_query_events_tx`가 support→fact 연결(`support_fact_ids`)을 `PiEventCandidate`에 유지.
  - adapter `_verified_events`가 미검증 support를 `pending_pi_dispute_actions`(inflight)와 대조하고,
    inflight dispute로 확인된 support만 조용히 제외. 해당 fact의 모든 support가 dispute면 그 fact만
    투영에서 제거하고 event와 나머지 fact는 유지. 알 수 없는 provenance/매핑 손상/혼재 상태는
    기존대로 fail-closed.
- regression: `test_recall_keeps_event_and_verified_facts_while_dispute_is_inflight`,
  `test_recall_still_fails_closed_when_missing_support_is_not_disputed` (단위, 통과).

### F2. T29 — timeline 생성 전부터 history였던 fact를 캐시 필수 항목에서 제외 (neo4j_store.py)
- 문제: T28 대응으로 currentness 필터를 제거하면서, timeline attach 시점에 이미 history라 캐시에
  없는 것이 정상인 fact까지 inventory가 필수 항목으로 요구 → `pi legacy event fact provenance mismatch`로
  migration/registry 등록 거부.
- 수정: `_cached_event_fact_projection_matches` 순수 검증 함수를 도입.
  current/conflict fact는 필수, history 등 비()currentness lane fact는 캐시에 있으면 active support
  chain으로 설명을 요구(T28 유지)하되 부재는 허용(T29). 순서·중복·text/search_text 일치는 기존과 동일하게 검증.
- regression: helper 단위 테스트 3종 + `test_migration_allows_history_fact_absent_from_initial_timeline_cache`
  (통합, 컨테이너 부재로 skip — 미실행).

### F3. T36 — correction 대상 fact의 부분 비활성화 상태에서 carryover 차단 (neo4j_store.py)
- 문제: fact F의 owning support A/B 중 A만 dispute·비활성화되면 `disputed_replacement`는 실패하지만
  live B가 coverage 안이라는 이유로 `carryover`가 통과 → correction이 F를 덮어쓰고 promotion이 미dispute B를 은퇴시킴.
- 수정: `_correction_carryover_permitted` 게이트. owning support 중 이 correction으로 비활성화된 것과
  live인 것이 혼재하면(=불완전 dispute) carryover 금지. 비대상 fact(T02 carryover)는 stamp가 없으므로 영향 없고,
  owning support가 모두 dispute된 뒤의 foreign covered representation(기존 정상 케이스)도 계속 허용.
- regression: 단위 테스트 4종(통과) + `test_correction_carryover_rejects_partially_disputed_owning_supports`
  (통합, skip). PG 측 verifier hardening은 integration_needs 참조.

### F4. T37 — receipt superseded 후에도 commit된 deactivation을 idempotent replay (neo4j_store.py)
- 문제: dispute의 Neo4j 비활성화 commit 후 PG finish 전 중단 → 이후 receipt가 superseded되면
  `verify_fenced_pi_supports`(committed만 인정)가 실패해 영구 inflight + drain 차단.
- 수정: `_deactivate_tx`가 PG 검증 전에 로컬 상태를 먼저 읽고, 모든 support가 정확히 의도된 종착 상태
  (`active=false, disputed=true, deactivated_by=<이 correction>`)면 no-op으로 간주해 PG 의존을 건너뜀.
  상태가 조금이라도 다르면 기존 PG 검증+write 경로 유지.
- regression: 단위 테스트 2종(통과) + `test_recovery_finishes_committed_deactivation_after_receipt_supersession`
  (통합, skip).

## Thread별 verdict (inline 15건)

| thread | verdict | evidence / action |
|---|---|---|
| T02 | already_in_base | carryover 메커니즘 + 기존 통합 테스트 `test_correction_carryover_reextracts_unchanged_fact_in_superseded_window`가 요구 시나리오(다중 fact window 중 하나만 정정)를 정확히 커버. T36 게이트는 비대상 fact에 영향 없음을 단위 테스트로 확인 |
| T05 | already_in_base | witness fence(`_ticketed_tx`) + `reconcile_session_action`(couchdb_backfill.py:131) 존재. pre-write/post-commit crash 커버: `test_crash_before_graph_write_blocks_takeover_until_revoked`, `test_crash_after_graph_commit_before_pg_finish_recovers_applied`, timeline 전용 `test_timeline_action_recovery_blocks_duplicate_and_validates_read` |
| T06 | already_in_base | couchdb_backfill.py:250 영역에서 duplicate 반환 전에 `reconcile_session_action`을 먼저 호출. inflight 지속 시 busy/gap 보고, 복구 후 duplicate 진행. 위 (d) 테스트가 정확히 커버 |
| T07 | already_in_base (RESOLVED와 일치) | witness binding이 PG admission과 Neo4j write를 묶음: `test_crash_before_graph_write_blocks_takeover_until_revoked`, `test_witness_mismatch_blocks_write_and_preserves_admission` |
| T08 | already_in_base | `test_crash_after_graph_commit_before_pg_finish_recovers_applied`가 stage commit 후 finish 실패 시 reconcile→promote 재개를 커버 |
| T09 | already_in_base | live read가 `_EVENT_FACT_SUPPORT_ROWS` 기반 live projection을 유도하고 cache를 권위로 취급하지 않음. `test_event_recall_excludes_deactivated_facts_without_failing_event`(h), fail-closed 유지 (i) 테스트 존재 |
| T17 | already_in_base | history fact는 `_EVENT_FACT_SUPPORT_ROWS`의 currentness 필터로 live projection에서만 빠지고 event는 유지. 신규 통합 regression `test_event_recall_excludes_history_facts_after_cross_session_supersession` 추가(컨테이너 부재로 미실행) |
| T21 | already_in_base (RESOLVED와 일치) | couchdb_backfill.py:202 `dry_run_select`가 candidate loop 진입 전 selection-only report를 반환(주석에 review 우려가 명시) |
| T22 | already_in_base (RESOLVED와 일치) | pilot_fakes `commit_pi_window_operation`이 `(operation_id, window_id)` 키의 저장 출력을 사용. `last_result` 의존 없음 |
| T23 | already_in_base (RESOLVED와 일치) | `load_unpromoted_pi_operations` 엔트리가 `lease_epoch=row["epoch"]`, window, result, superseded ids를 포함 |
| T28 | already_in_base | 기존 `test_migration_with_cross_session_superseded_event_fact`가 캐시된 후 history가 된 항목 허용을 커버. 이번 F2 수정도 이 케이스를 깨지 않음(helper가 캐시된 history의 support chain 설명을 요구) |
| T29 | fix_required → 수정 완료 (F2) | 위 참조 |
| T32 | fix_required → 수정 완료 (F1) | 위 참조 |
| T36 | fix_required → 수정 완료 (F3) | 위 참조 |
| T37 | fix_required → 수정 완료 (F4) | 위 참조 |

## Body-only finding 9건 분류

| finding | verdict | evidence / 비고 |
|---|---|---|
| B01 (fixture driver.close 누락) | fix_required · 미구현 | `test_pi_support_neo4j_integration.py`의 `isolated_graph` — marker 실패 시에만 close. constraint/`awaitIndexes` 실패와 teardown DELETE 실패 경로는 close 누락 확인. test-only 리소스 누수. 조율자 중단 지시로 미구현. 독립 finding |
| B02 (fake superseded support 선택/비활성화 분리) | 미검증 | 시간 내 fake의 `_SUPERSEDED_SUPPORT_IDS` 처리 경로를 끝까지 추적하지 못함. 조율자 중단 지시로 검증 중단. 독립 finding 후보 |
| B03 (fake fact/entity version keying) | invalid_or_out_of_scope | fake는 `acquire_fenced_pi_lease`가 version 불일치 시 raise하는 단일 버전 설계(`self.version` 고정)라 v1/v2 동시 staging 시나리오가 pilot에서 도달 불가. keying 누락 자체는 사실(line 372/519/532)이나 전제 시나리오가 불성립 |
| B04 (replay fake의 lease_epoch/저장 출력) | duplicate of T23 → already_in_base | 동일 결함. `load_unpromoted_pi_operations`가 lease_epoch/window/result/superseded를 반환함을 확인 |
| B05 (adapter 쿼리 assertion 오염) | 미검증 | test-only. 중단 지시로 정밀 검증 못함 |
| B06 (event 검증 batching) | fix_required · 미구현 | `_verified_events`가 event마다 개별 `verify_fenced_pi_supports` 호출 — 확인됨. 유효한 독립 finding(성능/계약). fail-closed semantics 유지하며 bulk 검증으로 재설계 필요. 조율자 중단 지시로 미구현 |
| B07 (exact event-ID 매칭) | fix_required · 미구현 | adapter.py:477 `query_event_candidates(project, event_id, ...)` — event_id를 텍스트 질의로 전달해 요약에 ID가 포함된 다른 event가 먼저 선택될 수 있음 확인. 유효한 독립 finding. 미구현 |
| B08 (replay fake action_id fidelity) | fix_required · 미구현 (test-only) | `_ResumePg.begin_fenced_pi_graph_action`이 고정 `_ticket()`을 반환하고 admission action_id를 threading하지 않음 확인. 독립 finding |
| B09 (busy session을 건너뛰는 cursor advance) | fix_required · 미구현 | couchdb_backfill.py:334-335 `cursor_advance=len(selection.candidates)`, `next_cursor`가 busy 여부와 무관하게 selection 끝을 가리킴 확인. 유효한 독립 finding. retry state나 cursor hold 설계 필요. 미구현 |

## 테스트 실행 기록 (있는 그대로)

- `cd worker && uv run pytest -q tests/test_pi_timeline_recall.py tests/test_pi_neo4j_store_and_adapter.py tests/test_pi_timeline_projection.py tests/test_pi_brain_query_session_filter.py tests/test_pi_review_lane2_graph_timeline.py` → **121 passed, 4 skipped**
- `cd worker && uv run pytest -q tests/test_pi_pilot_contract.py` → **12 passed**
- skip 4건: 신규 통합 테스트 4종(T17/T29/T36/T37 시나리오). 전부 `requires an explicitly isolated PostgreSQL container`
  — `PI_TEST_PG_ISOLATED`/`PI_TEST_NEO4J_ISOLATED` 환경과 검증된 disposable 컨테이너가 이 작업 환경에 없음.
  skip/xfail을 새로 추가한 것이 아니라 기존 fixture 게이트이며, 컨테이너 생성은 운영 변경 금지 범위라 시도하지 않음.
- 전체 suite는 지시에 따라 실행하지 않음.

## integration_needs (소유 범위 밖)

1. **T36 PG hardening(선택적 심화)**: `pi_checkpoint_store.py`의 `verify_fenced_fact_supersession`이 dispute 대상
   `fact_id`와 동일한 fact의 carryover를 PG 측에서도 거절하거나, owning support의 완전 dispute를 PG receipt로
   교차검증하면 defense-in-depth가 된다. Neo4j 측 게이트(F3)만으로 staging 시점 차단은 완결됨.
2. **B06/B07/B09**는 adapter.py/couchdb_backfill.py 소유 범위 안이지만 설계 변경(bulk 검증 계약, exact-ID store
   경로, cursor retry state)이 필요해 중단 지시로 미구현. 후속 lane 작업 필요.
3. 통합 테스트 4종은 disposable PG/Neo4j 컨테이너 환경에서 실행 필요.

## remaining_risks

- 신규 통합 테스트 4종은 로컬 미실행이라 대상 환경에서의 첫 실행 시 fixture 세부(예: `_commit_two_support_fact`의
  다중 evidence 저장 형식) 조정이 필요할 수 있음. 단위 테스트와 기존 121건은 통과.
- T17의 already_in_base 판정은 코드 경로 추적 근거이며, 실제 컨테이너 검증은 위 통합 테스트 첫 실행 때 확정됨.
- B02/B05는 미검증으로 남김 — 억측으로 분류하지 않음.

## github_writes_performed

없음. push/PR/resolve/merge/배포/운영 변경 일절 없음. `gh pr diff --name-only` read-only 조회만 수행:
open PR #525/#526/#528 모두 `couchdb_backfill.py`를 건드리지만, 이번 브랜치는 해당 파일을 수정하지 않아 직접 충돌 없음.
단 B09 수정 시 세 PR과 충돌 가능성 있음.
