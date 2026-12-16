# PG 그래프 저장소 스파이크 (W3: 대표 질의 · 설계 메모)

## 목적과 범위

- 순수 PostgreSQL 테이블만으로 그래프 저장소를 구성할 수 있는지 탐색하는 스파이크다.
  전용 그래프 엔진(Neo4j) 없이 `graph_nodes` / `graph_edges` 두 테이블로
  Pi 압축 그래프의 라벨·관계 의미를 표현하고, 대표 질의가 테이블 스캔이 아닌
  인덱스 탐색으로 풀리는지를 본다.
- 이 슬라이스(W3)의 산출물은 세 파일뿐이다.
  - `worker/lib/agent_knowledge/postgres_store/graph_spike_queries.sql` — 대표 질의 5종(정적 텍스트).
  - 본 문서 `worker/docs/pg-graph-store-spike.md`.
  - `worker/tests/test_pg_graph_spike_queries.py` — live DB 없는 정적 검증 테스트.
- 스키마 DDL(`graph_nodes` / `graph_edges` 생성)과 Neo4j CSV 이관 스크립트는
  병렬 슬라이스가 소유한다. 본 문서는 그 스키마 계약에 맞춰 질의와 규칙을 고정한다.
- 스코프 라벨은 다섯 개로 한정한다: `PiSession`, `PiEvent`, `PiFact`, `PiEntity`,
  `PiSupport`. 관계는 `HAS_EVENT`, `NEXT`, `SUPPORTS`, `EVIDENCES` 네 종이다.
  `neo4j_store.py`에 존재하는 그 외 라벨·관계(예: 운영(operation) 계열)는
  이 스파이크 범위 밖이며, 다루게 되면 별도 승격 규칙을 거쳐야 한다.

## 기준 스키마 (병렬 슬라이스 계약, 본 슬라이스는 생성하지 않음)

```sql
graph_nodes(node_id TEXT PK, label TEXT, project TEXT, version_key TEXT,
            content_hash TEXT, props JSONB, updated_at TIMESTAMPTZ)
graph_edges(edge_id BIGSERIAL PK, src_id TEXT -> graph_nodes FK ON DELETE RESTRICT,
            dst_id TEXT -> graph_nodes FK ON DELETE RESTRICT, rel_type TEXT, project TEXT,
            version_key TEXT, props JSONB, updated_at TIMESTAMPTZ,
            UNIQUE(src_id, rel_type, dst_id, project, version_key))
```

두 테이블은 `WITH (fillfactor = 90)`으로 페이지 여유를 남겨 재적재 UPDATE의
HOT 갱신을 유도한다. FK는 부모 노드 삭제를 `RESTRICT`로 막는다(레거시 정의의
기본 `NO ACTION`과 삭제 차단 의미는 같지만 `RESTRICT`는 지연 불가).

이 스키마를 전제로 하는 질의는 `graph_spike_queries.sql`에 있다. 실제 인덱스는
`graph_schema.sql`의 정의대로 다음 네 개(UNIQUE 제약 인덱스 포함)이며, 질의 주석에 접근 경로를 명시했다.

- `idx_graph_nodes_project_version_label` (`graph_nodes(project, version_key, label)`) — 스코프·라벨 탐색(Q1·Q2·Q4·Q5).
- `graph_edges_natural_key` (`graph_edges(src_id, rel_type, dst_id, project, version_key)` UNIQUE 제약 인덱스) — 순방향 탐색(Q1 outgoing, Q3, Q5)과 엣지 충돌 축. 선두 두 컬럼이 기존 `idx_graph_edges_src_rel(src_id, rel_type)`을 대체한다.
- `idx_graph_edges_dst_rel` (`graph_edges(dst_id, rel_type)`) — 역방향 탐색(Q2의 `SUPPORTS` 역조회, Q4 incoming, Q5-B 머리 탐색).
- `idx_graph_edges_project_rel` (`graph_edges(project, rel_type)`) — 프로젝트 내 관계 타입 수집.

`version_key`는 노드 인덱스의 앞쪽에 있어 스코프 조건으로 바로 사용되고,
엣지 인덱스에서는 접두 탐색 뒤 필터로 적용된다.

## 스키마 규칙

### (a) props 승격 기준

컬럼으로 승격한 것은 모든 질의가 공통으로 필터·조인·정렬·식별에 쓰는 속성뿐이다.

| 컬럼 | 승격 이유 |
| --- | --- |
| `graph_nodes.node_id` | 노드 정체성(PK). 엣지의 양 끝 참조 대상. |
| `graph_nodes.label` | 라벨별 탐색 조건. 모든 질의가 라벨로 노드를 좁힌다. |
| `graph_nodes.project` / `version_key` | 스코프 격리 키. 모든 질의의 필수 필터다. |
| `graph_nodes.content_hash` | 재적재 시 변경 감지와 멱등 재실행 판정용. |
| `graph_nodes.updated_at` | 재적재 시각 기록(운용·대조용). |
| `graph_edges.src_id` / `dst_id` / `rel_type` | 탐색의 방향과 종류. 인덱스와 UNIQUE의 축이다. |
| `graph_edges.project` / `version_key` | 엣지 단위 스코프 격리. 노드 스코프와 함께 이중으로 건다. |

`props JSONB`에 남긴 것의 기준은 "라벨별로 다르고, 주로 읽어서 반환만 하며,
필터/조인 축이 아닌 속성"이다. 라벨 자연키(`event_id`, `fact_id`, `canonical_key`,
`support_id`, `session_id_hash`)와 발생 관련 속성(`occurred_at`, `order_index`),
그 외 라벨 전용 메타데이터가 여기에 들어간다.

조회 패턴이 승격을 강제하는 조건은 다음 네 가지를 만족할 때다. 하나라도 해당하면
컬럼 승격(또는 최소한 표현식 인덱스)을 검토한다.

1. 핫 경로 질의에서 equality/range/order 조건으로 반복 사용된다.
2. 두 라벨 사이의 조인 키로 쓰인다. 대표 사례가 Q2의
   `PiSupport.props->>'session_id_hash' = PiSession.props->>'session_id_hash'`
   투영 조인이다. 직접 엣지가 없는 현재 설계에서는 이 조인이 승격 1순위 후보다.
3. 무결성 제약(CHECK, UNIQUE)으로 강제해야 한다.
4. 선택도가 높아 인덱스 효율이 확실히 난다.

이 규칙을 Q5에 적용하면 `occurred_at` / `order_index` 정렬이 핫해지는 순간
`TIMESTAMPTZ` / 정수 컬럼 승격 또는 `(props->>'occurred_at')` 표현식 인덱스가
후속 과제가 된다. 반대로 라벨마다 모양이 다르고 반환만 하는 속성은 JSONB에 둔다.
자주 쓰는 JSONB 부분집합만 부분 인덱스로 거는 방식을 우선 검토한다.

### (b) version_key 의미

- `version_key`는 기존 Pi 버전 격리 체계와 같은 sha256 스코프 키다
  (`pi_isolation_schema.sql`의 버전 레지스트리와 동일한 표기 규약).
  노드 스코프는 `(project, version_key)` 쌍이며, Neo4j 쪽
  `MERGE (n {project, version_key, 자연키})` 패턴과 1:1로 대응한다.
- 질의는 항상 `project`와 `version_key`를 함께 건다. 한쪽만으로 조회하면
  버전이 섞여 결과가 오염되므로, 스코프 없는 질의는 이 스파이크에서 금지한다.
- 재적재 시 같은 `version_key`면 덮어쓰기(덮어쓴 행은 같은 버전의 재실행)이고,
  새 `version_key`는 새 스코프 행을 만든다. 구버전 행은 그대로 두어
  롤백·대조가 가능하게 한다.

### (c) 재적재 멱등성

- 노드는 `ON CONFLICT (node_id) DO UPDATE` 업서트로 적재한다. `node_id`를
  결정적 해시로 만든다: `(label, project, version_key, 라벨 자연키)`를 입력으로
  한 sha256 해시. 같은 원본 행을 두 번 이관해도 같은 `node_id`가 나와
  중복 노드가 생기지 않는다. 해시 원문 규칙의 상세는 이관 슬라이스가 소유한다.
- 엣지는 `UNIQUE(src_id, rel_type, dst_id, project, version_key)`를 충돌 축으로
  `ON CONFLICT (src_id, rel_type, dst_id, project, version_key) DO UPDATE` 업서트한다.
  컬럼 집합은 기존과 같아 중복 방지 의미는 그대로이고, `src_id`/`rel_type`을 선두에
  두어 `(src_id, rel_type)` 순방향 탐색을 별도 인덱스 없이 처리한다. 근거는 다음과 같다.
  - 같은 방향·같은 관계·같은 프로젝트·같은 버전의 엣지는 그래프 의미상 최대 하나만 존재해야 한다.
    `project`/`version_key`를 넣은 이유는 스코프가 바뀌면 같은 쌍도 새 스코프라 별도 취급하기 때문이다.
  - `edge_id`는 순수 행 식별용이라 재적재 때마다 새로 발급돼도 무방하다.
    정체성은 UNIQUE 다섯 컬럼이 담당하고, `edge_id`는 조회 반환용이다.
  - 노드 충돌 시 격리 컬럼(`label`/`project`/`version_key`)은 덮어쓰지 않고
    `content_hash`/`props`/`updated_at`만 갱신한다. 엣지도 충돌 시
    `props`/`updated_at`만 갱신하며 스코프 컬럼은 갱신하지 않는다.
  - props가 바뀌는 재적재는 `props`와 `updated_at`만 갱신하고, 동일 내용
    재실행은 `content_hash` 비교로 실질적 무변경(no-op)에 가깝게 유지한다.

## Neo4j 의미 매핑

| Neo4j | PG 스파이크 | 비고 |
| --- | --- | --- |
| 노드 라벨 (`PiSession` 등) | `graph_nodes.label` | 라벨 승격으로 필터 가능 |
| 노드 속성 중 스코프·자연키 | `project`, `version_key`, `props` 자연키 | 자연키는 props에 보존 |
| `PiSession -[:HAS_EVENT]-> PiEvent` | `rel_type = 'HAS_EVENT'` | Q1·Q5 |
| `PiEvent -[:NEXT]-> PiEvent` | `rel_type = 'NEXT'` | 타임라인 체인, Q5-B |
| `PiSupport -[:SUPPORTS]-> PiFact` | `rel_type = 'SUPPORTS'` | Q2(역방향) |
| `PiSupport -EVIDENCES-> PiEntity` | `rel_type = 'EVIDENCES'` | Q4(incoming 대표 경로) |
| `PiSupport`의 세션 연결 | 직접 엣지 없음, `props->>'session_id_hash'` 조인 | Q2 투영 조인, 승격 후보 |

## 대표 질의 개요

상세 SQL과 파라미터 순서는 `graph_spike_queries.sql`의 섹션 주석이 정본이다.
파라미터는 psycopg `%s` 플레이스홀더를 쓴다(리터럴 백분율은 쓰지 않는다).

| 질의 | 목적 | 핵심 접근 |
| --- | --- | --- |
| Q1 세션 1홉 | 세션 노드의 전 방향 이웃 | outgoing/incoming UNION ALL |
| Q2 팩트→지원 세션 | `SUPPORTS` 역방향 후 세션 키 조인 | dst 역인덱스 + props 조인 |
| Q3 N홉 | `WITH RECURSIVE` + `CYCLE ... SET is_cycle USING path_ids` | src 순인덱스 반복, 깊이 상한 |
| Q4 엔터티 이웃 | 전 방향 1홉을 `rel_type`별로 | 이중 UNION ALL + 윈도우 카운트 |
| Q5 타임라인 | `HAS_EVENT` 수집 후 순서 정렬 (대안 Q5-B는 `NEXT` 체인) | src 인덱스 + props 정렬 |

Q3에서 `CYCLE` 절이 `path_ids` 배열과 `is_cycle` 플래그를 시스템이 유지하므로
재귀항은 그 열들을 직접 만들지 않는다. 사이클 행은 결과에 플래그와 함께 남는다.

## 이관 절차 (예정 인터페이스, 본 슬라이스 범위 아님)

이관 스크립트(`graph_migrate_from_neo4j.py`)와 CSV export는 병렬 슬라이스가 만든다.
본 슬라이스는 다음 순서를 계약으로 고정한다.

1. Neo4j CSV export — 라벨별 노드 파일과 관계 타입별 엣지 파일을 내보낸다.
2. `graph_migrate_from_neo4j.py` 변환 — 자연키를 결정적 `node_id` 해시로 바꾸고,
   스코프(`project`, `version_key`)와 `props`를 채운다. 엣지 파일은
   `UNIQUE(src_id, rel_type, dst_id, project, version_key)` 축으로 접는다.
3. dry-run — 실제 적재 없이 행 수, 중복 축 충돌, 스코프 누락, 자연키 결손을 집계한다.
4. 대조 리포트 — 원본 노드/엣지 수와 적재 후 노드/엣지 수, 라벨별·관계별 분포,
   Q1·Q2·Q4·Q5 대표 질의 결과 대조를 낸다. 불일치가 있으면 적재를 중단한다.
5. 적재 — dry-run 통과 후에만 노드→엣지 순서로 업서트하고, 같은 `version_key`
   재실행으로 멱등성을 확인한다.

## 기존 DB 마이그레이션

`graph_schema.sql`은 `CREATE ... IF NOT EXISTS`만 사용하므로 이미 만들어진 테이블의
제약·인덱스·스토리지 파라미터는 자동으로 바뀌지 않는다. 기존 DB에 새 정의를
적용할 때는 아래 순서를 별도 변경 절차로 수행한다(본 작업은 운영 DB에 접속하지
않았다). 먼저 실제 이름을 확인한다.

```sql
SELECT indexname, indexdef FROM pg_indexes
 WHERE tablename IN ('graph_nodes', 'graph_edges');
SELECT conname, pg_get_constraintdef(oid) FROM pg_constraint
 WHERE conrelid IN ('graph_nodes'::regclass, 'graph_edges'::regclass);
```

1. 엣지 UNIQUE 교체 — 구 제약의 컬럼 집합과 새 제약의 컬럼 집합이 같으므로
   중복 행은 생길 수 없다. 가능하면 새 인덱스를 먼저 동시(concurrently) 만들고,
   앱의 `ON CONFLICT` 대상을 새 순서로 바꾼 뒤 구 제약을 제거한다. 구 제약을
   먼저 지우면 그 틈에 자연키 중복을 막을 수 없다.

   ```sql
   -- 트랜잭션 블록 밖에서 실행
   CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS graph_edges_natural_key_idx
       ON graph_edges (src_id, rel_type, dst_id, project, version_key);
   -- 트랜잭션 안에서 실행
   ALTER TABLE graph_edges ADD CONSTRAINT graph_edges_natural_key
       UNIQUE USING INDEX graph_edges_natural_key_idx;  -- 인덱스 이름이 제약 이름으로 바뀜
   ALTER TABLE graph_edges DROP CONSTRAINT <구_UNIQUE_제약_이름>;
   ```

   유지보수 창에서는 `ALTER TABLE graph_edges DROP CONSTRAINT <구_UNIQUE_제약_이름>;
   ALTER TABLE graph_edges ADD CONSTRAINT graph_edges_natural_key UNIQUE
   (src_id, rel_type, dst_id, project, version_key);`로 한 트랜잭션에 교체할 수 있다.
   동시 인덱스 생성이 실패하면 `DROP INDEX CONCURRENTLY IF EXISTS
   graph_edges_natural_key_idx`로 정리하고 구 제약을 유지한다.

2. 노드 인덱스 교체 — `EXPLAIN`으로 새 인덱스가 쓰이는지 확인한 뒤 구 인덱스를
   제거한다. 두 문장 모두 트랜잭션 블록 밖에서 실행한다.

   ```sql
   CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_graph_nodes_project_version_label
       ON graph_nodes (project, version_key, label);
   DROP INDEX CONCURRENTLY IF EXISTS idx_graph_nodes_label_project;
   ```

3. FK 명시 — 구 FK 이름을 확인해 `src_id`, `dst_id` 각각을 `ON DELETE RESTRICT`로
   교체한다. 같은 트랜잭션에서 `DROP CONSTRAINT`/`ADD CONSTRAINT`을 처리하고,
   적재를 잠시 중단해 부모 삭제가 끼어들 틈을 없앤다.

   ```sql
   ALTER TABLE graph_edges DROP CONSTRAINT <구_src_FK_이름>;
   ALTER TABLE graph_edges ADD CONSTRAINT graph_edges_src_id_fkey
       FOREIGN KEY (src_id) REFERENCES graph_nodes(node_id) ON DELETE RESTRICT;
   ALTER TABLE graph_edges DROP CONSTRAINT <구_dst_FK_이름>;
   ALTER TABLE graph_edges ADD CONSTRAINT graph_edges_dst_id_fkey
       FOREIGN KEY (dst_id) REFERENCES graph_nodes(node_id) ON DELETE RESTRICT;
   ```

4. fillfactor 반영 — 메타데이터만 바뀌고 기존 페이지는 그대로다. 이미 적재된
   페이지까지 적용하려면 테이블 재작성(`VACUUM FULL`/`CLUSTER`/`pg_repack`)이
   별도 승인 하의 유지보수 창에서 필요하다. 재작성·live GC는 이 스파이크 범위가 아니다.

   ```sql
   ALTER TABLE graph_nodes SET (fillfactor = 90);
   ALTER TABLE graph_edges SET (fillfactor = 90);
   ```

5. 검증 — 새 축으로 `GROUP BY (src_id, rel_type, dst_id, project, version_key)
   HAVING count(*) > 1`이 0건인지, Q1~Q5 `EXPLAIN`이 의도 인덱스를 타는지,
   같은 `version_key` 업서트를 두 번 실행해 행 수가 그대로인지 확인한다.
   롤백은 앱의 `ON CONFLICT` 대상을 먼저 되돌린 뒤 구 UNIQUE/노드 인덱스를
   다시 만들고 새 제약·인덱스를 제거하는 순서로 한다.

## 미검증 항목

- live PostgreSQL 미검증: 질의는 정적 텍스트로만 검증했다. 실제 실행에는
  `LBRAIN_TEST_PG_DSN`으로 지정한 전용 테스트 DB가 필요하며, 본 스파이크는
  어떤 DB에도 접속하지 않았다. 위 마이그레이션 절차도 기존 DB에서 실행하지 않았다.
- N홉 성능·인덱스 튜닝 미검증: Q3의 깊이·팬아웃에 따른 실행 계획과
  `CYCLE` 오버헤드는 측정하지 않았다.
- 대용량 배치 미검증: COPY와 executemany 중 무엇이 이관에 맞는지,
  트랜잭션 단위와 업서트 충돌 처리 비용은 측정하지 않았다.
- Neo4j CSV 실제 export 형식과 컬럼 매핑 검증 필요: 헤더 이름, 자연키 표기,
  누락 속성 기본값을 실데이터로 확인해야 한다.
- `version_key` 없는 레거시 행 처리 (결정됨): 누락한 `version_key`는 빈 문자열
  `''`로 정규화해 이관한다(스키마 CHECK 허용값). 운영 전환 시 strict
  `version_key` 부여가 선행 과제다.
- `PiSupport → PiSession` 투영 조인(Q2)과 props 정렬(Q5)의 승격 필요성은
  live 측정 후 판단한다. 본 문서의 승격 규칙이 그 기준이다.

## 안전 경계

- 본 문서와 질의 파일에는 운영 호스트, 자격 증명, 원문 해시, 원본 본문을 적지 않는다.
- 질의 파일은 SELECT 전용이다. 쓰기 경로(업서트 규칙)는 이관 슬라이스의
  실행 코드가 소유하며, 질의 파일에는 포함하지 않는다.
- GC·삭제·교체 판단은 이 스파이크의 범위가 아니다. 운영 그래프에 대한
  변경은 별도 승인 절차를 따른다.
