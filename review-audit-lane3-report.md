# Lane 3 — PR #515 migration/schema/docs 리뷰 감사 결과

- lane: 3 (migration/schema/docs)
- base SHA: `d025b2fea3588905a24bdf1e53ac438053d7608d` (작업 시작 시 origin/main, PR #515 merge commit)
- branch: `devin/review515-migration-schema-20261205` (로컬 전용, push/PR 없음)
- 조율자 중단 지시에 따라 검증된 수정만 커밋하고, 미수정 항목은 정확한 위치와 함께 기록한다.

## Standalone thread verdicts

| thread | 상태 | verdict | 근거/조치 |
| --- | --- | --- | --- |
| T16 (r4809114564) | RESOLVED OUTDATED | already_in_base | `test_pi_registry_postgres_integration.py:152,183` 모두 `ThreadPoolExecutor`가 outer context, psycopg connection이 inner context라 종료 시 connection(lock)이 먼저 해제되고 executor join이 나중이다. reviewer가 요구한 순서 그대로. resolved thread이므로 재오픈 없이 확인만. |
| T27 (r4809701748) | OPEN OUTDATED | already_in_base | 현재 `_verify_runtime_reads`는 expectation을 `receipt_state='committed'`이면서 undisputed인 support로 한정하고 `verify_fenced_pi_supports`(committed 범위)와 비교한다. superseded receipt support는 양쪽 모두에서 제외되어 mismatch가 발생하지 않는다. base에 `test_migration_end_to_end_with_superseded_window`·`test_migration_with_cross_session_superseded_event_fact`가 있고, 통합 실행에서 superseded window 경로를 포함한 앞쪽 12개 테스트가 실패 없이 통과했다(아래 테스트 절 참조). 리뷰는 merge 전 중간 commit 기준. |
| T31 (r4810026712) | OPEN | fix_required → **수정 완료** | `version-isolation-contract.md` line 93을 library execution-record 경로(execute 시점 fingerprint 비교)와 현재 CLI `--rollback` 경로(record 미보존, 현재 legacy row에서 expectation 재계산, graph fingerprint 비교 없음)로 나눠 정확히 기술했다. |
| T38 (r4810026760) | OPEN | fix_required → **lane 소유 범위 밖, integration need** | 결함 위치는 `schema_apply_cli.py`(`_SCHEMA_PATH = "pgvector_schema.sql"`가 plan report `schema_path`에 그대로 들어감)이며 lane 소유 파일이 아니다. `schema_sql()`는 이미 두 DDL을 결합하고 hash도 결합 바이트 기준이므로, report만 두 파일을 실행 순서로 나열하면 된다. 사용자 별도 worktree가 `pgvector_store.py`를 수정 중이라는 공유에 따라 내 enabling 변경(`schema_sql_paths`)은 되돌려 이 파일의 conflict surface를 0으로 유지했다. integration_needs 참조. |
| T40 (r4810026778) | OPEN | fix_required → **수정 완료** | CLI PG guard를 psycopg `conninfo_to_dict` 기반 `_pg_loopback_only()`로 교체. URI query/keyword의 `host`·`hostaddr`·`service` override, comma multi-host, host 누락, `PGHOSTADDR`/`PGSERVICE` 환경을 모두 거부. bracketed IPv6 loopback은 허용. unit test 9종 거부 케이스 통과. |
| T41 (r4810026781) | OPEN | fix_required → **수정 완료** | `--neo4j-password-env`(기본 `LLM_BRAIN_NEO4J_PASSWORD`) 추가, `--neo4j-password`와 mutually exclusive, env 이름 형식 검증. argv 입력은 하위호환으로 잔존(remaining_risks 참조). |
| T42 (r4810026787) | OPEN | fix_required → **수정 완료** | `_neo4j_loopback_only()`가 `bolt://` scheme과 loopback host만 허용. `neo4j://` routing 우회 차단. |
| T43 (r4810026808) | OPEN | fix_required → **lane 소유 범위 밖, integration need** | root cause는 `legacy_graph_provenance_inventory`(pi_checkpoint_store/neo4j 측)가 projection 시점 writer 부착 기준(current/conflict)이 아니라 현재 active undisputed support 전체를 expected attachment로 요구한다는 점이며, 수정 파일은 lane 소유가 아니다. reviewer 지적대로 cross-session supersession으로 history가 된 fact는 PG gate를 통과하지만 inventory가 거부해 project 전체 migration이 막힌다. integration_needs에 정확한 수정 방향 기록. |
| T44 (r4810026812) | OPEN | fix_required → **수정 완료** | `_PI_SUPPORT_VERIFY_BATCH_SIZE = (65535 - 9) // 3`(=21842)를 module scope에 정의하고 `_verify_fenced_supports_batched`가 batch별 검증 후 결과를 합산. unit test로 batch 분할([2,2,1])과 상수/파라미터 정합(`9 + 3*21842 = 65535`) 검증. |
| T45 (r4810026817) | OPEN | fix_required → **수정 완료** | recall 검증이 current/conflict PROMOTED fact별로 `(active, undisputed)` support 집합이 존재하고 그 전체가 verified일 때만 recall-eligible로 판정하도록 변경. history fact의 undisputed support가 있어도 current fact가 disputed support만 가지면 빈 recall을 정상 허용. regression: `test_migration_allows_current_fact_with_only_disputed_support` 추가(compile 검증, 통합 실행은 환경 제약으로 미완). |
| T46 (r4810026825) | OPEN | fix_required → **수정 완료** | `commit_pi_migration`이 fence 안에서 `_recheck_execution_fingerprints`로 legacy/graph-post/versioned-copy fingerprint를 execution record와 재비교한 뒤에만 registry insert. mismatch는 publish 거부, byte-identical copy는 retry 허용. regression: `test_commit_rechecks_versioned_fingerprint_before_registry` 추가. |
| T47 (r4810026834) | OPEN | fix_required → **수정 완료** | `_lock_pi_migration`(project별 sha256 유도 `pg_advisory_xact_lock` + legacy/versioned 전 테이블 SHARE ROW EXCLUSIVE)를 execute/commit/rollback 모두의 트랜잭션 최선두에 배치. rollback은 commit publish와 상호 배타. regression: `test_commit_and_rollback_race_preserves_published_copy` 추가. rollback 계열 통합 테스트 3종은 실행 통과(아래 참조). |
| T48 (r4810026836) | OPEN | fix_required → **수정 완료** | `_strip_backfill`이 `generation`을 backfill이 실제로 쓰는 label(PiOperation/PiSession/PiEvent)에서만 제거하고, PiFact/PiEntity/PiSupport 등에서는 `version_key`만 제거. regression: `test_rollback_preserves_preexisting_generation_on_fact` 추가. |
| T52 (r4810026861) | OPEN | fix_required → **수정 완료** | `_replace_dsn_database()`가 URL authority(특히 bracketed IPv6)를 보존한 채 database path만 교체. unit test `test_replace_dsn_database_preserves_ipv6_authority` 통과. |

## Review-body-only findings (B01-B05, dedup 판정 포함)

모두 standalone thread와 **중복 없는 독립 finding**이다(T31은 fingerprint gate 문서, T16은 lock 정리 순서로 내용이 다르다). 조율자 중단 지시로 미수정이며, 모두 lane 소유 파일 안에서 수정 가능하다.

| finding | verdict | 근거 |
| --- | --- | --- |
| B01 doc line 71/91 rollback "이전 generation" 표현 | fix_required, 미수정 | 현재 문서 line 91에 "검증된 이전 generation의 reader와 cursor" 표현이 남아 generation 불변 계약(같은 문서 앞부분)과 충돌. "동일 generation 아래 prior active/write version keys와 cursor"로 바꿔야 함. |
| B02 doc line 11 helper "미연결" 표현 | fix_required, 미수정 | `stable_pi_version_key`가 `pi_checkpoint_store.py` 409/544/598/654의 fencing 검증에 이미 사용 중. 문서의 "아직 storage, reader 또는 fencing에 연결되지 않았다"는 stale. |
| B03 doc line 43 generation-only 재검증 | fix_required(문서 정합), 미수정 | 구현은 이미 `PiNeo4jGraphMemoryAdapter._snapshot`이 `(version_key, generation, registry_epoch)` 전체를 비교(`_check_snapshot`). 문서만 generation-only로 기술돼 있어 full registry snapshot 비교 요구로 정정 필요. 구현 변경은 불필요. |
| B04 test cursor isolation direct SQL | fix_required, 미수정 | `test_drain_denies_admission_and_version_cursor_starts_at_genesis`가 direct SQL로 generation=2와 version keys를 바꾼다. 지원 경로(`begin_pi_version_drain`/`complete_pi_version_transition`)는 generation을 고정하므로 실제 전환 semantics를 검증하지 못함. |
| B05 stage control에 promoted receipt 사용 | fix_required, 미수정 | `test_timeline_actions_rejected_during_staged_fill` 말미의 성공 stage admission/finish가 같은 operation의 promote begin/finish 이후에 수행돼 unpromoted-receipt guard를 격리하지 못함. 성공 admission/finish를 promotion 전으로 이동하고 promoted receipt는 timeline rejection 검사에만 남겨야 함. |

## 테스트 실행 기록 (주장과 실제 실행 구분)

1. `cd worker && uv run pytest -q tests/test_pi_review_lane3_units.py` → **19 passed** (CLI guard, batching, password-env 등 pure unit).
2. 같은 명령 + `test_pi_version_migration.py::test_replace_dsn_database_preserves_ipv6_authority` → **20 passed**.
3. 통합 실행 1회차(disposable pgvector/pgvector:pg17 + neo4j:5.26-community, auto-remove/nonce label): **12/24 passed, 0 failed** 후 300s timeout. 통과분에는 end-to-end migration, crash-recovery 3종, inventory rejection 4종, schema admission이 포함. 타임아웃 원인은 환경 제약: 이 호스트의 Docker context가 원격 SSH endpoint라 `127.0.0.1` publish가 로컬 loopback이 아니며, SSH tunnel 경유로 테스트당 왕복이 크게 증가했다.
4. 통합 실행 2회차(남은 12개 선별): **4 passed, 0 failed** 후 조율자 중단 지시로 종료. 통과분: `test_rollback_removes_only_versioned_copies`(수정된 `_strip_backfill` 경로 포함), `test_rollback_refuses_deviating_versioned_rows`, `test_rollback_refuses_registered_project`, `test_copy_transaction_fences_legacy_writers`.
5. 신규 regression 4종(`test_migration_allows_current_fact_with_only_disputed_support`, `test_commit_rechecks_versioned_fingerprint_before_registry`, `test_commit_and_rollback_race_preserves_published_copy`, `test_rollback_preserves_preexisting_generation_on_fact`)은 compile 검증만 완료, 통합 실행은 환경 제약/중단 지시로 미완이다. 나머지 통합 테스트도 동일.
6. disposable container/tunnel은 전부 정리 확인(docker ps filter 결과 0).

## PR #527 read-only 충돌 확인

`gh pr diff`(read-only)로 확인: #527은 `pi_checkpoint_store.py`에 `PiExtractionVersionPair`/`PiSessionCheckpointSnapshot` 및 checkpoint snapshot query를 추가하고 `pgvector_store.py` import 영역을 건드린다. 본 lane의 최종 변경(migration executor/CLI, migration 테스트, 신규 unit test, 문서)과 파일이 겹치지 않으며, `pgvector_store.py`는 revert해 충돌 표면이 없다. open PR 내용은 resolved 근거로 사용하지 않았다.

## integration_needs (lane 밖 수정)

1. **T38**: `worker/lib/agent_knowledge/postgres_store/schema_apply_cli.py` — plan/applied report가 `schema_path: "pgvector_schema.sql"` 단일 값을 보고한다. `pi_isolation_schema.sql`도 결합 DDL/hash에 포함되므로 두 파일을 실행 순서(`pgvector_schema.sql` → `pi_isolation_schema.sql`)로 나열하도록 report를 수정해야 한다. hash 계산(결합 바이트)은 변경 불필요. 주의: 사용자 별도 worktree가 `pgvector_store.py`를 수정 중 — 통합 시 중복 구현/conflict 조정 필요.
2. **T43**: `pi_checkpoint_store.py`/`pi_compact/neo4j_store.py`의 `legacy_graph_provenance_inventory` — event cached `fact_ids` 기대집합을 "현재 active undisputed support 전체"가 아니라 "projection 시점 legacy writer가 부착한 fact(current/conflict at projection)" 기준으로 계산해야 한다. legacy writer와 불일치하는 attachment를 수용하라는 뜻이 아니라, projection 시점 기준을 재현하라는 것이다.

## remaining_risks

- `--neo4j-password` argv 입력은 하위호환을 위해 남겨뒀다. reviewer의 요구는 "env 또는 prompt 지원"이며 env 경로를 구현했으므로 핵심은 해소지만, argv 경로 자체를 제거할지는 사용자 결정이 필요하다(needs_user_decision 성격의 잔여 항목).
- commit/rollback용 advisory lock은 같은 project의 migration 계열 연산만 직렬화한다. registry row를 직접 쓰는 비migration 경로(예: 신규 project 등록)와의 경합은 기존 `ON CONFLICT`/registry 불일치 검사가 fail-closed로 처리한다.
- T45 recall-eligibility 판정은 recall limit(100) 밖에 eligible fact가 있는 대형 project에서는 false positive 가능성이 남는다. 대형 project는 recall query가 limit까지 eligible fact를 채우는지 추가 확인이 필요하다.
- B01/B02/B03(문서), B04/B05(registry 테스트)는 유효로 판정했지만 중단 지시로 미수정이다.
- 통합 테스트 8개(신규 regression 4종 포함)가 미실행이다. tunnel 없이 로컬 loopback Docker 또는 네이티브 PostgreSQL/Neo4j disposable 환경에서 재실행을 권장한다.

## github_writes_performed

없음. push, PR, GitHub thread resolve, main merge, 배포, 운영 변경 모두 수행하지 않았다.
