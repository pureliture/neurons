# Graph vs PG-only A/B 유용성 평가 실행 런북

`python -m agent_knowledge.evaluation.cli` 하니스가 `pg_only`(그래프 어댑터 없음)와
`pg_plus_graph`(Pi 그래프 어댑터, `search_context` 경로 포함)를 같은 질의 세트로
비교해 **집계 지표만** 출력한다. 본문·질의·식별자(청크 ID, 해시, 노드 ID)는 출력에
포함되지 않으며 `assert_aggregate_only`가 쓰기 전에 검증한다.

`--fusion`은 같은 질의의 `pg_only`/`pg_plus_graph` 결과를 메모리에서 병합해
전략별 집계 섹션(`report["fusion"][<전략>]`을 추가한다. 기본값은 `concat`이며
기존 `configs`/`comparison` 지표와 동작은 그대로다.

`pg_plus_pg_graph`는 Pi 그래프 어댑터 대신 `graph_nodes` / `graph_edges`를
읽는다. 질의의 `/project/<project>`를 스코프로 쓰고, `version_key`는
`NEURON_LBRAIN_PG_GRAPH_VERSION_KEY`로 명시한다. 어댑터 기본값은 빈 문자열
(운영 행과 매칭되지 않는 fail-closed sentinel)이며, 이 값으로는 CLI가
fail-fast 한다. `NEURON_LBRAIN_PG_GRAPH_VERSION_KEY=auto`는 질의 스코프 안
에서 노드가 가장 많은 version_key로 해소한다 — 한 프로젝트의 그래프 행이
여러 projection 버전으로 나뉘어 있어 단일 pin이 스코프를 비울 때 쓴다.
키워드는 `label` / `props::text` `ILIKE`로 매칭하고 상위 k 노드와 양방향
1홉 이웃을 점수·`node_id` 순으로 반환한다.

실행 보고서의 `diagnostics.pg_graph_lane`은 그래프 레인 판정용 집계다.
`store`(어댑터가 수집): `candidates`(스코어링·top-k 절단 전 후보 수),
`scored_positive`, `score`(매칭 점수 count/min/p50/max), `scope_nodes`
(유효 version_key 아래 노드 수), `scope_nodes_any_version`, `scope_version_keys`,
`empty_scope_queries`, `zero_candidate_queries`, `pre_top_k`,
`neighbor_added`, `hits`, `version_key_resolution`. `merge`(하니스가 계산):
treatment 목록 안 `source=pg_graph` 히트의 수(`hits`), top-k 안으로 살아남은
수(`in_top_k`), base top-k와 겹친 수(`overlap_base`, 네임스페이스 분리로
0이 정상), 그래프 히트 점수 분포(`score`). `scope_nodes`가 0이고
`scope_nodes_any_version`이 양수면 version_key 불일치, `scope_nodes`가
양수인데 `candidates`가 0이면 term 매칭 미스, `candidates`가 양수인데
`in_top_k`가 0이면 정렬·절단 문제로 해석한다.

이 문서는 클러스터 내 일회성 실행(Job) 예시다. **적용하지 않는다** — 제출은 운영자 결정.

## 안전 계약

- 기본값은 `--dry-run`(연결 없음, 계획만). 실행은 `--no-dry-run` 명시 시에만.
- 접속은 기존 env 경로만 사용한다: `NEURON_LBRAIN_PGVECTOR_DSN` /
  `LLM_BRAIN_PGVECTOR_DSN` / `NEURON_LEDGER_PG_DSN`, Pi 그래프 env
  (`build_graph_adapter_from_env`가 읽는 기존 키들). 코드가 새 접속 방식을 만들지 않는다.
- 기본 `--judge none`에서는 외부 전송이 없다. 관련성 판정(`--judge model`)은
  **운영자가 명시적으로 켤 때만** 동작하며, 이 경우 히트 본문은 메모리에서만
  다루어져 기존 설정된 모델 엔드포인트(`LLM_BRAIN_LLM_BASE_URL`/`OPENAI_BASE_URL`
  + `LLM_BRAIN_LLM_MODEL`, `build_openai_compat_completion_fn` 경로)로 전송된다.
  엔드포인트가 설정돼 있지 않으면 fail-fast(조용히 건너뛰지 않음). 본문·질의·
  judge 원문 응답은 파일·stdout·로그에 쓰이지 않고 집계로만 축소된다.
  프로세스 내 주입 지점(`core.run_evaluation(judge=...)` 레거시 [0,1] 판정,
  `graded_judge=...` 0~3 판정)도 그대로 유지된다.
- 읽기 전용 보장(둘 다 적용):
  - libpq `PGOPTIONS`로 `transaction_read_only=on` + `statement_timeout` 주입.
  - 원본 SQL이 필요하면 세션 시작부 `BEGIN READ ONLY; SET LOCAL statement_timeout = '30000';`
    패턴을 따르되, 하니스는 기존 store의 읽기 API만 사용하므로 DDL/쓰기는 발생하지 않는다.
- `pg_plus_graph`인데 env에서 사용 가능한 그래프 어댑터를 만들 수 없으면 fail-fast 한다
  (pg==pg 비교를 A/B 결과로 보고하지 않기 위함).

## 실행 입력

1. 질의 세트 JSON (10~50개 권장). 예: `worker/lib/agent_knowledge/evaluation/example_queries.json`
   형식: `[{"query": "...", "project": "neurons"}, ...]` 또는 `{"queries": [...]}`.
   질의 본문은 파일 안에만 있고 보고서에는 개수로만 들어간다.
2. 접속 env (Secret 참조 이름만 매니페스트에 적고 값은 넣지 않는다):
   - `NEURON_LBRAIN_PGVECTOR_DSN` (또는 `LLM_BRAIN_PGVECTOR_DSN` / `NEURON_LEDGER_PG_DSN`)
   - Pi 그래프 접속 env (Neo4j URI 등 기존 `runtime_graph` 키)
   - ledger 파일 경로 (`--ledger`, read-only open)
3. 예상 소요: 질의 50개 × 구성 2 × (PG 1~2초 + 그래프 경로) ≈ 수 분 이내.
   `statement_timeout=30s` 기준 최악치여도 수십 분을 넘기지 않는다.

## 로컬/클러스터 실행 순서

```bash
# 1) dry-run: 검증 + 계획만 (DB 접속 없음)
python -m agent_knowledge.evaluation.cli \
  --queries queries.json --out report.json --limit-k 5

# 2) execute: 기존 env 배선으로 두 구성 실행, 집계 보고서만 기록
python -m agent_knowledge.evaluation.cli \
  --queries queries.json --out report.json --limit-k 5 \
  --configs pg_only,pg_plus_graph --ledger <read-only-ledger-path> --no-dry-run

# 2b) execute + opt-in 관련성 judge (본문이 설정된 내부 모델 엔드포인트로 전송됨):
python -m agent_knowledge.evaluation.cli \
  --queries queries.json --out report.json --limit-k 5 \
  --configs pg_only,pg_plus_graph --ledger <read-only-ledger-path> --no-dry-run \
  --judge model [--judge-model <model>]
```

## Kubernetes Job 예시 (문서용, 미적용)

```yaml
apiVersion: batch/v1
kind: Job
metadata:
  name: graph-ab-evaluation
spec:
  backoffLimit: 0
  template:
    spec:
      restartPolicy: Never
      containers:
        - name: eval
          image: <worker-image-ref>   # 운영자 지정
          args:
            - python
            - -m
            - agent_knowledge.evaluation.cli
            - --queries
            - /work/queries.json
            - --out
            - /work/report.json
            - --limit-k
            - "5"
            - --configs
            - pg_only,pg_plus_graph
            - --ledger
            - /work/ledger.sqlite
            - --no-dry-run
          env:
            # 값은 Secret에서 주입한다. 이름만 선언한다.
            - name: NEURON_LBRAIN_PGVECTOR_DSN
              valueFrom: { secretKeyRef: { name: eval-env, key: pg-dsn } }
            - name: PGOPTIONS
              value: "-c transaction_read_only=on -c statement_timeout=30000 -c lock_timeout=5000"
          volumeMounts:
            - { name: work, mountPath: /work }
      volumes:
        - name: work
          configMap: { name: graph-ab-queries }  # queries.json + ledger(읽기 전용 복사본)
```

raw SQL로 직접 읽는 변형이 필요하면 연결 직후
`BEGIN READ ONLY`와 `SET LOCAL statement_timeout = '30000'`를 적용하고,
롤백으로 종료한다 (쓰기 트랜잭션 전환 금지).

## 병합 전략 (`--fusion`)

같은 질의에서 두 구성이 모두 성공한 경우에만 병합한다. 입력은 각 구성의
순위 있는 히트 목록이며, `pg_only`가 base lane, `pg_plus_graph`가 treatment
(graph) lane이다. 식별자는 출력에 쓰지 않는 in-run SHA-256 fingerprint로
중복 제거한다. 첫 등장(base 우선)을 유지하므로 두 lane에 모두 있는 히트는
base로 간주하고 `graph-weight`를 적용하지 않는다. 점수가 없는 히트는 정렬에서는
0으로, `min-score`에서는 제외 대상으로 처리한다. 동점은 base → treatment,
그 다음 원래 순위 순서다. 병합 결과는 `limit_k`로 자른다.

| 전략 | 규칙 | 결정성 |
| --- | --- | --- |
| `concat` (기본) | base 순서 전체 + treatment 고유 히트 순서. 점수·순위 재계산 없음. | 입력 순서 그대로 |
| `rrf` / `rrf:k=<int>` | lane별 순위 `r`(1부터)에 `1/(k+r)`를 합산해 내림차순. `k=60` 기본, `k>=0`. | 동점은 base 우선 후 원래 순위 |
| `min-score=<float>` | 히트 점수가 임계값 미만이면 제외. 유효 점수가 없는 히트도 제외. 남은 히트는 `concat` 순서 유지. | 임계값과 원래 순서로 고정 |
| `graph-weight=<float>` | treatment-only 히트 점수에 `w`를 곱하고 내림차순. `w>=0`, base 점수는 그대로. | 동점은 base 우선 후 원래 순위 |

문법은 쉼표 구분이다(예: `--fusion rrf,min-score=0.5,graph-weight=1.5`).
같은 전략을 중복 지정하면 오류다. `rrf:k=20`처럼 파라미터를 조정할 수 있다.
`rrf` 전략의 `score` 집계는 원래 유사도가 아니라 RRF 점수다. `graph-weight`
집계의 `score`는 가중 후 점수다. `concat`/`min-score`는 원래 점수를 유지한다.

전략별 섹션에는 `spec`, `aggregate`(기존 구성 지표와 동일한 returned/score/
latency/judged_relevance), `comparison`(base vs 병합 결과, 고유 히트 judge
지표 포함), `metrics`(반환 수, judge 평균·관련 비율, 고유 히트 관련성,
지연)가 들어간다. 병합 지연은 두 구성 검색 지연의 합이며, 메모리 내 병합
CPU 시간은 제외한다. judge를 켜지 않으면 judge 관련 값은 `null`이다.

```bash
# 기본(concat) dry-run: DB 접속 없음
python -m agent_knowledge.evaluation.cli \
  --queries queries.json --out report-concat.json --limit-k 5

# 전략별 동시 평가 dry-run: 계획에만 전략 이름이 기록됨
python -m agent_knowledge.evaluation.cli \
  --queries queries.json --out report-fusion-plan.json --limit-k 5 \
  --fusion rrf:k=20,min-score=0.5,graph-weight=1.5

# 실행 예시(운영자 승인 후에만): 전략별 집계를 한 보고서에 기록
python -m agent_knowledge.evaluation.cli \
  --queries queries.json --out report-fusion.json --limit-k 5 \
  --configs pg_only,pg_plus_graph --ledger <read-only-ledger-path> --no-dry-run \
  --fusion rrf:k=20,min-score=0.5,graph-weight=1.5 \
  --judge model
```

## 지표 해석

- `overlap_at_k_mean`: 상위 k에서 두 구성이 공유한 비율. 1.0이면 그래프가 PG 상위 k와
  완전히 같은 답을 반환 — 증분 가치 없음의 신호.
- `treatment_unique_rate_mean` / `treatment_unique_share_of_union`:
  그래프에서만 나온 정보의 비율. 높을수록 그래프가 새 정보를 가져오지만,
  **관련성(relevance) 판정 없이는 유용한 정보인지 알 수 없다**.
- `score` 분포와 `latency_ms` p50/p95: 유사도 품질·지연 비용의 대조용.
- `--judge model` 사용 시 구성별 `judged_relevance`:
  `count`(유효 점수 수), `mean`(0~3 평균), `relevant_count`(≥2 수),
  `relevant_rate`(관련/유효), `judge_errors`(항목별 judge 오류 수 — 예외·무효
  점수 모두 항목 단위로 셈, 본문은 예외 메시지에 들어가지 않음).
  비교 지표 `treatment_unique_relevant_rate` / `treatment_unique_mean_score` /
  `treatment_unique_judged_count` / `treatment_unique_relevant_count`는
  그래프(pg_plus_graph) 고유 히트 중 유효 점수를 받은 항목만으로 계산한다.
- 한계: judge 점수는 모델 판정이지 정답이 아니다. "그래프가 더 좋다"는 결론은
  `treatment_unique_relevant_rate`와 함께 표본 수동 검수로 별도 확인한다.
