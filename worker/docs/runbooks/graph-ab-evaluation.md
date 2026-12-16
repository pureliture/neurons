# Graph vs PG-only A/B 유용성 평가 실행 런북

`python -m agent_knowledge.evaluation.cli` 하니스가 `pg_only`(그래프 어댑터 없음),
`pg_plus_graph`(Pi 그래프 어댑터, `search_context` 경로 포함),
`pg_plus_legacy_graph`(레거시 `deterministic_neo4j` 읽기 어댑터 — Episodic/
Entity/`LBrainAuthorityCard`)를 같은 질의 세트로 비교해 **집계 지표만** 출력한다.
두 그래프 레인은 분리되어 있다: Pi는 `session_graph` 경로를, 레거시는 Pi가 바인딩되지
않은 PG-only 서비스에 레거시 어댑터 히트를 덧붙이는 경로를 쓴다.
본문·질의·식별자(청크 ID, 해시, 노드 ID)는 출력에 포함되지 않으며
`assert_aggregate_only`가 쓰기 전에 검증한다.

이 문서는 클러스터 내 일회성 실행(Job) 예시다. **적용하지 않는다** — 제출은 운영자 결정.

## 안전 계약

- 기본값은 `--dry-run`(연결 없음, 계획만). 실행은 `--no-dry-run` 명시 시에만.
- 접속은 기존 env 경로만 사용한다: `NEURON_LBRAIN_PGVECTOR_DSN` /
  `LLM_BRAIN_PGVECTOR_DSN` / `NEURON_LEDGER_PG_DSN`, Pi 그래프 env
  (`build_graph_adapter_from_env`가 읽는 기존 키들), 레거시 그래프 env
  (`LLM_BRAIN_NEO4J_URI`/`NEO4J_URI` 등 `deterministic_neo4j`가 읽는 기존 키들).
  코드가 새 접속 방식을 만들지 않는다.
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
- `pg_plus_graph`인데 env에서 사용 가능한 Pi 어댑터를 만들 수 없으면 fail-fast 한다
  (pg==pg 비교를 A/B 결과로 보고하지 않기 위함).
- `pg_plus_legacy_graph`인데 env에서 사용 가능한 `deterministic_neo4j` 어댑터를 만들 수
  없으면 fail-fast 한다. 이 구성은 공유 빌더에 `LLM_BRAIN_PI_GRAPH_ENABLED=false`,
  `LLM_BRAIN_GRAPH_BACKEND=deterministic_neo4j`를 명시적으로 덮어써 Pi 레인을 선택하지
  않는다 — Pi env가 설정돼 있어도 레거시 레인은 항상 레거시 어댑터만 읽는다.

## 실행 입력

1. 질의 세트 JSON (10~50개 권장). 예: `worker/lib/agent_knowledge/evaluation/example_queries.json`
   형식: `[{"query": "...", "project": "neurons"}, ...]` 또는 `{"queries": [...]}`.
   질의 본문은 파일 안에만 있고 보고서에는 개수로만 들어간다.
2. 접속 env (Secret 참조 이름만 매니페스트에 적고 값은 넣지 않는다):
   - `NEURON_LBRAIN_PGVECTOR_DSN` (또는 `LLM_BRAIN_PGVECTOR_DSN` / `NEURON_LEDGER_PG_DSN`)
   - Pi 그래프 접속 env (Neo4j URI 등 기존 `runtime_graph` 키; `pg_plus_graph` 사용 시)
   - 레거시 그래프 접속 env (`LLM_BRAIN_NEO4J_URI`/`NEO4J_URI` 등;
     `pg_plus_legacy_graph` 사용 시)
   - ledger 파일 경로 (`--ledger`, read-only open)
3. 예상 소요: 질의 50개 × 구성 3 × (PG 1~2초 + 그래프 경로) ≈ 수 분 이내.
   `statement_timeout=30s` 기준 최악치여도 수십 분을 넘기지 않는다.

## 로컬/클러스터 실행 순서

```bash
# 1) dry-run: 검증 + 계획만 (DB 접속 없음)
python -m agent_knowledge.evaluation.cli \
  --queries queries.json --out report.json --limit-k 5

# 2) execute: 기존 env 배선으로 세 구성 실행, 집계 보고서만 기록
python -m agent_knowledge.evaluation.cli \
  --queries queries.json --out report.json --limit-k 5 \
  --configs pg_only,pg_plus_graph,pg_plus_legacy_graph \
  --ledger <read-only-ledger-path> --no-dry-run

# 2b) execute + opt-in 관련성 judge (본문이 설정된 내부 모델 엔드포인트로 전송됨):
python -m agent_knowledge.evaluation.cli \
  --queries queries.json --out report.json --limit-k 5 \
  --configs pg_only,pg_plus_graph,pg_plus_legacy_graph \
  --ledger <read-only-ledger-path> --no-dry-run \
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
            - pg_only,pg_plus_graph,pg_plus_legacy_graph
            - --ledger
            - /work/ledger.sqlite
            - --no-dry-run
          env:
            # 값은 Secret에서 주입한다. 이름만 선언한다.
            - name: NEURON_LBRAIN_PGVECTOR_DSN
              valueFrom: { secretKeyRef: { name: eval-env, key: pg-dsn } }
            # Pi/레거시 그래프 env도 같은 Secret에서 이름만 선언한다(값은 넣지 않음).
            # - name: LLM_BRAIN_NEO4J_URI
            #   valueFrom: { secretKeyRef: { name: eval-env, key: neo4j-uri } }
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

## 지표 해석

- treatment가 둘 이상이면 단일 `comparison` 대신 `comparisons`에 처리 구성별
  (`pg_plus_graph`, `pg_plus_legacy_graph`) 비교가 들어간다. 구성별 `configs` 집계는
  세 구성 모두에 대해 같은 지표(반환 수, overlap, unique rate, judge 평균·관련 비율,
  고유 히트 관련성, 지연)로 계산된다.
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
  각 처리 레인(Pi 또는 레거시) 고유 히트 중 유효 점수를 받은 항목만으로 계산한다.
- 한계: judge 점수는 모델 판정이지 정답이 아니다. "그래프가 더 좋다"는 결론은
  `treatment_unique_relevant_rate`와 함께 표본 수동 검수로 별도 확인한다.
