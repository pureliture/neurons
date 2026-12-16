# PG 그래프 투영 전환 메모

이 문서는 그래프 **쓰기 경로**를 PG로 선택할 때의 계약과 운영 절차만 정리한다.
읽기 경로(`build_graph_adapter_from_env`)의 정책은 변경하지 않는다.
PG는 Pi stage/promote, recall, entity extraction을 대체하지 않는다.

## 팩토리 계약

쓰기 어댑터 팩토리는
`runtime_graph.build_graph_projection_adapter_from_env(environ=None, *, enable_flag=None,
required_flag=False)`다.

- `LLM_BRAIN_GRAPH_STORE=pg`이면 `NEURON_LBRAIN_PGVECTOR_DSN` →
  `LLM_BRAIN_PGVECTOR_DSN` 순으로 DSN을 읽어 `PgGraphStore` 기반 쓰기 어댑터를 만든다.
  Pi가 활성이어도 PG가 우선하며 Neo4j store/adapter를 생성하지 않는다.
- PG에서 `required_flag=True`는 활성화를 포함한다. 그 외에는
  `enable_flag=None`이면 `LLM_BRAIN_GRAPH_ENABLED`가 활성 조건이다.
  `enable_flag=True/False`가 명시되면 그 값이 우선한다.
- `enable_flag=False`이면 `NullGraphMemoryAdapter`다. 단, `required_flag=True`와
  함께 쓰면 모순이므로 `ValueError`로 거부한다.
- DSN이 없으면 `required_flag=True`는 `GRAPH_BACKEND_UNAVAILABLE_MESSAGE`로 즉시
  실패하고, best-effort 활성은 `UnavailableGraphMemoryAdapter`를 반환한다.
- 알 수 없는 `LLM_BRAIN_GRAPH_STORE`는
  `required_flag=True`에서 `GRAPH_BACKEND_UNSUPPORTED_MESSAGE`로 실패하고,
  best-effort 활성은 `UnavailableGraphMemoryAdapter`를 반환한다.
- `LLM_BRAIN_GRAPH_STORE`가 미설정이거나 `neo4j`면 기존
  `build_graph_adapter_from_env` 정책으로 위임한다. `PiNeo4jGraphMemoryAdapter`는
  read-only이며 upsert는 `failed`를 반환한다. 보장된 writer가 아니다.
- `build_graph_adapter_from_env` 자체는 새 store env를 무시한다. 읽기 쪽에서
  `LLM_BRAIN_GRAPH_STORE=pg` 때문에 PG 어댑터가 생기지 않는다.

## CLI 쓰기 선택

실제 CLI 이름은 다음과 같다. 네 진입점 모두 쓰기 어댑터를
`build_graph_projection_adapter_from_env`로 만들고,
`LLM_BRAIN_GRAPH_STORE=pg`가 쓰기 전용 PG 선택자다. 읽기 resolver, recall,
entity extraction 설정을 바꾸지 않는다.

| CLI | 쓰기 경로 계약 |
| --- | --- |
| `neuron-knowledge brain-project` (`projection_cli`) | write adapter만 PG 선택 |
| `neuron-knowledge couchdb-graph-project` (`couchdb_projection_cli`) | write adapter만 PG 선택 |
| `neuron-knowledge pg-graph-project` | 필수 write adapter; `--pg-dsn` > `NEURON_LBRAIN_PGVECTOR_DSN` > `LLM_BRAIN_PGVECTOR_DSN` |
| `neuron-knowledge couchdb-projection-invalidation-canary` | canary write adapter만 PG 선택 |

기존 `--enable-graph` / `--graph-required` 조건은 그대로 유지한다.
`LLM_BRAIN_GRAPH_STORE=pg`만으로 required가 되지 않고, `--enable-graph`만으로
required가 되지 않는다. `pg-graph-project`는 원래 그래프 연결이 필수이며
`--graph-required`는 호환용이다. 구성 오류(DSN 누락·알 수 없는 store 등)는
`PgVectorStore` 초기화, dead-letter reset, outbox lease claim 이전에 종료되고,
unknown store는 `GRAPH_BACKEND_UNSUPPORTED_MESSAGE`로 표시된다.

## 스키마 선행 조건

`#692`의 `worker/lib/agent_knowledge/postgres_store/graph_schema.sql`은 **별도 적용 필수**다.
팩토리와 어댑터는 DDL을 자동 실행하지 않는다. 전환 전에 스키마 적용과 제약/인덱스
검증을 끝내고, `version_key`가 `sha256:<64hex>` 엄격 형식인지 확인한다.
스키마 파일이나 기존 데이터를 삭제하지 않는다.

## PG 그래프 매핑

- root: `OntologyEpisode` 노드의 `props = episode.to_dict()`,
  `content_hash = episode.content_hash`다. 원본 card hash는 `props.payload`에
  별도로 보존된다.
- 대상: `ProjectionEntity`(`DESCRIBES`), `ProjectionSourceRef`(`REFERENCES`),
  `ProjectionSourceEvent`(`DERIVED_FROM`).
- 방향은 전부 root → 각 대상이다. 역방향 엣지를 만들지 않는다.
- 엣지에는 `content_hash` 컬럼이 없다. `episode.relations`는 루트의 `props`에만 보존한다.
- payload에 `version_key`가 없으면
  `hash_payload(['ontology-episode-v1', ontology_version, extractor_version])`로 만든다.
  이 키는 Pi registry의 active/write version key와 **별도**다.
- 원문·해시·DSN·자격증명은 로그나 출력에 쓰지 않는다.

PG는 위 쓰기 투영만 담당한다. 같은 프로세스의 Pi stage/promote는 PG로
우회하지 않고 차단된다. Pi recall은 기존 경로를 사용하며, 별도 대체 경로
없이 Pi writer를 중지하면 이후 변경 사항이 Pi 조회에 반영되지 않는다.

## 직접 Neo4j 쓰기 차단 정책

프로세스별 env로 판정한다.

| 조건 | 직접 Neo4j 쓰기 |
| --- | --- |
| `LLM_BRAIN_GRAPH_STORE=pg` | 차단 |
| `LLM_BRAIN_GRAPH_STORE`가 알 수 없는 값 | 차단 |
| `LLM_BRAIN_NEO4J_WRITES_ENABLED=false` | 위 조건과 무관하게 차단 |
| 미설정(기본) | 허용 |

차단 대상은 `PiNeo4jStore` 직접 쓰기, bulk shadow writer,
`pi_version_migration`의 그래프 쓰기다. 읽기 경로는 변경하지 않는다.

## 운영 전환과 롤백

- **Atlas가 운영 전환을 담당한다.** 일반 투영 프로세스에는 `LLM_BRAIN_GRAPH_STORE=pg`를,
  별도 Neo4j writer 프로세스에는 `LLM_BRAIN_NEO4J_WRITES_ENABLED=false`를 적용한다.
  필수 Pi 기능의 중단이 허용되지 않으면 대체 경로 검증 전까지 전환하지 않는다.
- 전환 전에 PG 그래프 테이블, ledger/outbox, Neo4j 상태를 백업한다.
- writer와 projection worker를 pause/drain하고 in-flight action이 끝날 때까지 기다린다.
  실행 중에 env를 뒤집지 않는다.
- 전환 기준: `#692` 스키마 적용 확인, DSN 확인, 쓰기 팩토리 계약 검증,
  pg/unknown에서 Neo4j 직접 쓰기 없음, 읽기 경로 무변화, 대조 결과 승인.
- outbox `completed` 또는 ledger resume은 PG로 자동 백필하지 않는다.
  별도 대조와 승인된 재투영이 필요하다.

롤백 순서:

1. 실패·누락 증가 또는 예상 밖의 Neo4j 쓰기가 관측되면 신규 투영을 중지하고 진행 중인 작업을 drain한다.
2. PG 전용 노드·엣지를 보전한다. 삭제하거나 덮어쓰지 않는다.
3. 프로세스별 `LLM_BRAIN_GRAPH_STORE`와 `LLM_BRAIN_NEO4J_WRITES_ENABLED`를
   이전 값(미설정 포함)으로 복원한다. 읽기 설정은 바꾸지 않는다.
4. 검증된 기존 writer만 재개한다. PG 전용 기록을 근거로 새 writer를 추정 재개하지 않는다.
5. 누락/중복을 대조한다. `neuron-knowledge pg-graph-replay-missing`은
   `authority_memory_ids_present`가 필요한 별도 verifier이므로 현재 PG writer는
   이 도구로 검증할 수 없다. 대조 결과를 승인한 뒤 재투영 여부를 결정한다.
