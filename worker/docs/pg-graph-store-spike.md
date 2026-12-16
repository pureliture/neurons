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
- 스코프 라벨은 여섯 개다: `PiSession`, `PiEvent`, `PiFact`, `PiEntity`,
  `PiSupport`, `PiOperation`. 관계는 `HAS_EVENT`, `NEXT`, `SUPPORTS`,
  `EVIDENCES` 네 종이다. `PiOperation`은 지원 유효성 게이트(Q2)에 참여한다.
  운영 가시성은 `PROMOTED` 상태와 `PiSupport`의 `active=true`,
  `disputed=false`, `superseded<>true`로 표현한다.

## 기준 스키마 (P0-1/P0-3 계약, 본 슬라이스는 생성하지 않음)

```sql
CREATE TABLE IF NOT EXISTS graph_nodes (
    node_id TEXT PRIMARY KEY,
    label TEXT NOT NULL CHECK (btrim(label) <> ''),
    project TEXT NOT NULL CHECK (btrim(project) <> ''),
    version_key TEXT NOT NULL CHECK (version_key ~ '^sha256:[0-9a-f]{64}$'),
    content_hash TEXT,
    props JSONB NOT NULL DEFAULT '{}'::jsonb,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT graph_nodes_scope_unique UNIQUE (node_id, project, version_key)
) WITH (fillfactor = 90);

CREATE TABLE IF NOT EXISTS graph_edges (
    edge_id BIGSERIAL PRIMARY KEY,
    src_id TEXT NOT NULL,
    dst_id TEXT NOT NULL,
    rel_type TEXT NOT NULL CHECK (btrim(rel_type) <> ''),
    project TEXT NOT NULL CHECK (btrim(project) <> ''),
    version_key TEXT NOT NULL CHECK (version_key ~ '^sha256:[0-9a-f]{64}$'),
    props JSONB NOT NULL DEFAULT '{}'::jsonb,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT graph_edges_src_scope_fkey
        FOREIGN KEY (src_id, project, version_key)
        REFERENCES graph_nodes(node_id, project, version_key) ON DELETE RESTRICT,
    CONSTRAINT graph_edges_dst_scope_fkey
        FOREIGN KEY (dst_id, project, version_key)
        REFERENCES graph_nodes(node_id, project, version_key) ON DELETE RESTRICT,
    CONSTRAINT graph_edges_natural_key
        UNIQUE (src_id, rel_type, dst_id, project, version_key)
) WITH (fillfactor = 90);
```

두 테이블은 `WITH (fillfactor = 90)`으로 페이지 여유를 남겨 재적재 UPDATE의
HOT 갱신을 유도한다. `node_id`는 PK이므로 같은 `node_id`를 다른
`(project, version_key)`로 중복 저장할 수 없다.
`graph_nodes_scope_unique (node_id, project, version_key)`는 중복 `node_id`를
허용하는 것이 아니라, 복합 FK가 참조할 수 있는 유일한 대상 키를 제공한다.
엣지의 `(src_id/dst_id, project, version_key)`가 이 키를 참조하므로 다른
스코프의 노드를 가리키는 엣지는 물리적으로 만들 수 없다. 삭제는
`ON DELETE RESTRICT`로 막는다(지연 불가).

이 스키마를 전제로 하는 질의는 `graph_spike_queries.sql`에 있다. 실제 인덱스는
`graph_schema.sql`의 정의대로 UNIQUE 제약 인덱스 2개와 보조 인덱스 3개,
총 5개이며, 두 PK 인덱스(`graph_nodes_pkey`, `graph_edges_pkey`)가 별도로 있다.
질의 주석에 접근 경로를 명시했다.

- `graph_nodes_scope_unique` (`graph_nodes(node_id, project, version_key)` UNIQUE 제약 인덱스) — 복합 FK의 참조 대상 키.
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
`support_id`, `session_id_hash`)와 발생 관련 속성, 그 외 라벨 전용 메타데이터가
여기에 들어간다. 타임라인 정렬은 Neo4j 정규 키 `ordinal` / `observed_at`을
우선 사용하고, 레거시 별칭 `order_index` / `occurred_at`은 폴백으로만 읽는다.

조회 패턴이 승격을 강제하는 조건은 다음 네 가지를 만족할 때다. 하나라도 해당하면
컬럼 승격(또는 최소한 표현식 인덱스)을 검토한다.

1. 핫 경로 질의에서 equality/range/order 조건으로 반복 사용된다.
2. 두 라벨 사이의 조인 키로 쓰인다. 대표 사례가 Q2의
   `PiSupport.props->>'session_id_hash' = PiSession.props->>'session_id_hash'`
   투영 조인이다. 직접 엣지가 없는 현재 설계에서는 이 조인이 승격 1순위 후보다.
3. 무결성 제약(CHECK, UNIQUE)으로 강제해야 한다.
4. 선택도가 높아 인덱스 효율이 확실히 난다.

이 규칙을 Q5/Q5-B에 적용하면 `ordinal` / `observed_at` 정렬이 핫해지는 순간
정수/`TIMESTAMPTZ` 컬럼 승격 또는 `(props->>'ordinal')`,
`(props->>'observed_at')` 표현식 인덱스가 후속 과제가 된다. 반대로 라벨마다
모양이 다르고 반환만 하는 속성은 JSONB에 둔다. 자주 쓰는 JSONB 부분집합만
부분 인덱스로 거는 방식을 우선 검토한다.

### (b) version_key 의미와 P0-3 강제

- `version_key`는 기존 Pi 버전 격리 체계와 같은 sha256 스코프 키다
  (`pi_isolation_schema.sql`의 버전 레지스트리와 동일한 표기 규약).
  운영 테이블의 CHECK는 `version_key ~ '^sha256:[0-9a-f]{64}$'`만 허용한다.
  `project`, `label`, `rel_type`도 `btrim(...) <> ''`로 비어 있지 않아야 한다.
  `node_id` 해시 입력에 `version_key`가 포함되므로, 스코프를 바꾸려면
  `node_id` 재계산과 엣지 재매핑이 필요하다(제자리 UPDATE 금지).
- 질의는 항상 `project`와 `version_key`를 함께 건다. 한쪽만으로 조회하면
  버전이 섞여 결과가 오염되므로 스코프 없는 운영 질의는 금지한다.
  빈 문자열 `''`는 **마이그레이션 전용** 값이며, 이관 CLI의
  `--allow-unversioned-staging`으로만 적재할 수 있다. 운영 읽기를 이 값으로
  호출하면 안 된다.
- `neighbors()` / `session_neighbors()` / `count_nodes_by_label()`은
  `project`와 `version_key`를 필수 키워드 인자로 받는다. `project`는 비어 있지
  않은 문자열이어야 하고 `version_key`는 `None`이 될 수 없다.
  `allow_unversioned=True`는 이 필수 스코프를 느슨하게 만들지 않고, 허용되는
  `version_key` 형태만 strict SHA-256에서 마이그레이션 전용 `''`까지 확장한다.
  즉 언버전 스테이징 행(`version_key=''`)을 명시적으로 읽을 때만 쓰는 예외다.
- `project=None` 또는 `version_key=None` 필터를 쓰는 전체 스코프/부분 스코프
  행정 읽기는 `allow_unversioned`로 우회하지 않고
  `admin_count_nodes_by_label()` / `admin_neighbors()`로만 수행한다.
  운영 경로와 행정 경로를 분리해 우발적 스코프 누락을 막는다.
- 언버전 행 교정은 `remediate_unversioned_rows()` /
  `--unversioned-version-key`로 새 스코프의 행을 만들고 엣지를 옮긴다.
  `UPDATE graph_nodes SET version_key = ...`는 `node_id` 의존성과 복합 FK 때문에
  절대 사용하지 않는다.
- 재적재 시 같은 `version_key`면 덮어쓰기(같은 버전의 재실행)이고,
  새 `version_key`는 새 스코프 행을 만든다. 구버전 행은 그대로 두어
  롤백·대조가 가능하게 한다.

### (c) 재적재 멱등성

- 노드는 PK 축 `ON CONFLICT (node_id)`로 업서트한다. `node_id`를 결정적 해시로
  만든다: `(label, project, version_key, 라벨 자연키)`를 입력으로 한 sha256 해시.
  같은 원본 행을 두 번 이관해도 같은 `node_id`가 나와 중복 노드가 생기지 않는다.

  ```sql
  ON CONFLICT (node_id) DO UPDATE SET
      content_hash = EXCLUDED.content_hash,
      props = EXCLUDED.props,
      updated_at = NOW()
  WHERE graph_nodes.label = EXCLUDED.label
    AND graph_nodes.project = EXCLUDED.project
    AND graph_nodes.version_key = EXCLUDED.version_key
  RETURNING node_id
  ```

  `node_id`가 같은데 `(label, project, version_key)`가 다르면 WHERE 절이 UPDATE를
  막고, 반환 행이 없으면 `PgGraphStore`가 `GraphNodeIdentityConflictError`를
  던진다(P0-2 노드 ID 충돌 가드). 같은 해시가 다른 정체성을 조용히 덮어쓰지 않는다.
  해시 원문 규칙의 상세는 이관 슬라이스가 소유한다.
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
| `PiOperation` | `graph_nodes.label = 'PiOperation'` | Q2 운영 게이트, `status='PROMOTED'` |
| 노드 복합 스코프 키 | `graph_nodes_scope_unique (node_id, project, version_key)` | 복합 FK의 참조 대상 키, `node_id`는 PK로 단일 |
| 엣지 복합 FK | `(src_id/dst_id, project, version_key)` → 노드 스코프 키 | 다른 스코프 참조 불가 |

### P0-4 Neo4j ↔ PG 의미 동등성

| Neo4j (`pi_compact/neo4j_store.py`) | PG 스파이크 | 적용 질의 |
| --- | --- | --- |
| `PiSession`/`PiEvent` `status='PROMOTED'` (`_PROMOTE_TIMELINE`, `_QUERY_EVENTS`) | `s.props->>'status' = 'PROMOTED'`, `e.props->>'status' = 'PROMOTED'` | Q5, Q5-B (STAGED/HISTORY 제외) |
| `e.ordinal`, `e.observed_at` (레거시 `order_index`, `occurred_at`) | `COALESCE(NULLIF(...,''), ...)`, 정규식 가드 캐스트, `ordinal ASC NULLS LAST`, `observed_at ASC NULLS LAST`, `e.node_id ASC` | Q5, Q5-B |
| `PiSupport {active:true, disputed:false}` (`_LOCK_SUPPORT`) + `WHERE s.superseded<>true` | `LOWER(sup.props->>'active')='true'`, `LOWER(sup.props->>'disputed')='false'`, `COALESCE(LOWER(sup.props->>'superseded'),'false')<>'true'` | Q2 |
| `_QUERY_CANDIDATES`: `PiOperation` `status='PROMOTED'`, `f.currentness IN ['current','conflict']` | `op.props->>'operation_id' = sup.props->>'operation_id'`, `op status='PROMOTED'`, `fact_currentness` 반환 후 호출자가 current/conflict/history 판별 | Q2 |
| `_SET_FACT` `f.status='PROMOTED'`, `_SET_PRIOR_HISTORY` | `fact.props->>'status' = 'PROMOTED'` | Q2 |
| 구조적 1홉/다중 홉 | Q1/Q3/Q4는 스코프·라벨만 검사하고 props를 반환 | Q1, Q3, Q4 |
| 운영 가시성 게이트 | Q2/Q5/Q5-B는 PROMOTED/active/disputed/superseded 술어 적용 | Q2, Q5, Q5-B |

설계 노트: 구조 질의(Q1/Q3/Q4)는 엣지 존재 여부만 답하고 라벨·상태 필터는
호출자 몫으로 둔다. 운영 질의(Q2/Q5/Q5-B)는 Neo4j가 이미 적용하는
`PROMOTED`/`active`/`disputed`/`superseded` 게이트를 SQL에 그대로 옮겨
PG 결과와 Neo4j 결과가 같은 행 집합을 보게 한다. 단, `fact.currentness`는
`_QUERY_CANDIDATES`의 `include_historical` 옵션처럼 호출자 정책이 남아 있으므로
`fact_currentness`로 반환만 한다. `ordinal`이 없는 레거시 행은 Q5-B `NEXT`
체인 폴백으로 복구하며, `order_index`/`occurred_at`은 읽기 전용 별칭이다.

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
않았다). DDL 세션에서는 `SET lock_timeout = '2s'`와
`SET statement_timeout = '30s'`로 대기 시간을 상한 두고, 적재를 일시 중단한 뒤
진행한다.

먼저 실제 인덱스·제약 이름을 확인한다.

```sql
SELECT indexname, indexdef FROM pg_indexes
 WHERE tablename IN ('graph_nodes', 'graph_edges');
SELECT conname, pg_get_constraintdef(oid) FROM pg_constraint
 WHERE conrelid IN ('graph_nodes'::regclass, 'graph_edges'::regclass);
```

### Step 0 — 사전 무결성 검증 (모두 0행이어야 진행)

```sql
SELECT count(*) AS invalid FROM graph_nodes
 WHERE btrim(project) = '' OR btrim(label) = '';
SELECT count(*) AS invalid FROM graph_edges
 WHERE btrim(project) = '' OR btrim(rel_type) = '';
SELECT count(*) AS invalid FROM graph_nodes
 WHERE version_key = '' OR version_key !~ '^sha256:[0-9a-f]{64}$';
SELECT count(*) AS invalid FROM graph_edges
 WHERE version_key = '' OR version_key !~ '^sha256:[0-9a-f]{64}$';
SELECT count(*) AS invalid
  FROM (SELECT node_id FROM graph_nodes GROUP BY node_id HAVING count(*) > 1) dup;
SELECT count(*) AS invalid
FROM graph_edges e
LEFT JOIN graph_nodes s
  ON s.node_id = e.src_id AND s.project = e.project AND s.version_key = e.version_key
LEFT JOIN graph_nodes d
  ON d.node_id = e.dst_id AND d.project = e.project AND d.version_key = e.version_key
WHERE s.node_id IS NULL OR d.node_id IS NULL;
```

마지막 질의는 복합 FK가 금지할 교차 스코프 엣지를 찾는다. 이 중 하나라도 0이
아니면 제약 추가 전에 데이터를 정리한다. `''` 버전 행은 strict CHECK를 막으므로
아래 교정 절차를 먼저 끝낸다.

### Step 0-B — 언버전 행 교정 (제자리 UPDATE 금지)

1. `version_key = ''`인 행을 `admin_count_nodes_by_label()` /
   `admin_neighbors()`로 범위를 확인하고 dry-run 리포트를 만든다.
2. `remediate_unversioned_rows()` 또는 이관 CLI의 `--unversioned-version-key`로
   대상 스코프에 strict `version_key`를 부여한다. 이관 CLI는
   `--allow-unversioned-staging` 없이는 `''` 행을 적재하지 않는다.
3. `compute_node_id(label, project, version_key, 자연키)`로 새 `node_id`를
   다시 계산해 **새 행을 INSERT**한다. `node_id`는 `version_key`에 의존하고
   엣지의 복합 FK가 이 값을 참조하므로 `UPDATE graph_nodes SET version_key = ...`
   는 사용하지 않는다.
4. 엣지의 `src_id`/`dst_id`를 새 `node_id`로 재매핑해 같은 스코프로 다시
   INSERT하고, `graph_edges_natural_key` 충돌을 검사한다.
5. 행 수·라벨별 분포·Q1/Q2/Q4/Q5 대조가 통과하면 승인된 유지보수 창에서만
   이전 버전 행을 정리한다. 삭제는 `ON DELETE RESTRICT`에 막히므로 엣지
   재매핑 확인이 선행돼야 한다.

### Step 1 — 노드 복합 UNIQUE (낮은 락)

트랜잭션 블록 밖에서 새 인덱스를 먼저 만든다. 실패하면 `INVALID` 인덱스가
남으므로 `DROP INDEX CONCURRENTLY IF EXISTS graph_nodes_scope_unique_idx`로
정리하고 재시도한다.

```sql
CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS graph_nodes_scope_unique_idx
    ON graph_nodes (node_id, project, version_key);
-- 트랜잭션 안에서 실행
ALTER TABLE graph_nodes ADD CONSTRAINT graph_nodes_scope_unique
    UNIQUE USING INDEX graph_nodes_scope_unique_idx;
```

`ADD CONSTRAINT ... USING INDEX`는 짧은 `ACCESS EXCLUSIVE` 락을 잡는다. 앱의
업서트 충돌 축은 `node_id` PK와 그대로 두고, identity 가드를 위한 WHERE 절도
유지한다.

### Step 2 — strict CHECK 교체

새 CHECK는 모두 `NOT VALID`로 추가한 뒤 `VALIDATE CONSTRAINT`로 기존 행을
검증한다. 기존 관대한 `version_key` CHECK는 검증이 끝난 뒤에만 제거한다
(실제 구 제약 이름은 Step 0에서 확인).

```sql
ALTER TABLE graph_nodes ADD CONSTRAINT graph_nodes_project_nonempty
    CHECK (btrim(project) <> '') NOT VALID;
ALTER TABLE graph_nodes ADD CONSTRAINT graph_nodes_label_nonempty
    CHECK (btrim(label) <> '') NOT VALID;
ALTER TABLE graph_nodes ADD CONSTRAINT graph_nodes_version_key_strict
    CHECK (version_key ~ '^sha256:[0-9a-f]{64}$') NOT VALID;
ALTER TABLE graph_edges ADD CONSTRAINT graph_edges_project_nonempty
    CHECK (btrim(project) <> '') NOT VALID;
ALTER TABLE graph_edges ADD CONSTRAINT graph_edges_rel_type_nonempty
    CHECK (btrim(rel_type) <> '') NOT VALID;
ALTER TABLE graph_edges ADD CONSTRAINT graph_edges_version_key_strict
    CHECK (version_key ~ '^sha256:[0-9a-f]{64}$') NOT VALID;

ALTER TABLE graph_nodes VALIDATE CONSTRAINT graph_nodes_project_nonempty;
ALTER TABLE graph_nodes VALIDATE CONSTRAINT graph_nodes_label_nonempty;
ALTER TABLE graph_nodes VALIDATE CONSTRAINT graph_nodes_version_key_strict;
ALTER TABLE graph_edges VALIDATE CONSTRAINT graph_edges_project_nonempty;
ALTER TABLE graph_edges VALIDATE CONSTRAINT graph_edges_rel_type_nonempty;
ALTER TABLE graph_edges VALIDATE CONSTRAINT graph_edges_version_key_strict;

ALTER TABLE graph_nodes DROP CONSTRAINT <구_version_key_CHECK_이름>;
ALTER TABLE graph_edges DROP CONSTRAINT <구_version_key_CHECK_이름>;
```

`ADD CONSTRAINT ... NOT VALID`와 `DROP CONSTRAINT`은 `ACCESS EXCLUSIVE`,
`VALIDATE CONSTRAINT`은 `SHARE UPDATE EXCLUSIVE` 락을 잡는다.

### Step 3 — 복합 스코프 FK 교체

구 단일 컬럼 FK를 확인해 복합 FK를 `NOT VALID`로 추가하고 검증한 뒤 제거한다.
적재를 잠시 중단해 부모 삭제가 끼어들 틈을 없앤다.

```sql
ALTER TABLE graph_edges ADD CONSTRAINT graph_edges_src_scope_fkey
    FOREIGN KEY (src_id, project, version_key)
    REFERENCES graph_nodes(node_id, project, version_key) ON DELETE RESTRICT NOT VALID;
ALTER TABLE graph_edges ADD CONSTRAINT graph_edges_dst_scope_fkey
    FOREIGN KEY (dst_id, project, version_key)
    REFERENCES graph_nodes(node_id, project, version_key) ON DELETE RESTRICT NOT VALID;

ALTER TABLE graph_edges VALIDATE CONSTRAINT graph_edges_src_scope_fkey;
ALTER TABLE graph_edges VALIDATE CONSTRAINT graph_edges_dst_scope_fkey;

ALTER TABLE graph_edges DROP CONSTRAINT graph_edges_src_id_fkey;
ALTER TABLE graph_edges DROP CONSTRAINT graph_edges_dst_id_fkey;
```

### Step 4 — 인덱스·스토리지 및 검증

`EXPLAIN`으로 `idx_graph_nodes_project_version_label`, `graph_edges_natural_key`,
`idx_graph_edges_dst_rel`이 Q1~Q5에서 쓰이는지 확인한다. 엣지 UNIQUE와
노드 인덱스가 아직 구 정의라면 중단 없이 동시 인덱스를 먼저 만들고 앱의
`ON CONFLICT` 대상을 바꾼 뒤 구 제약을 제거한다(구 제약을 먼저 지우면 그 틈에
자연키 중복을 막을 수 없다).

```sql
CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS graph_edges_natural_key_idx
    ON graph_edges (src_id, rel_type, dst_id, project, version_key);
-- 앱 전환 후 트랜잭션 안에서
ALTER TABLE graph_edges ADD CONSTRAINT graph_edges_natural_key
    UNIQUE USING INDEX graph_edges_natural_key_idx;

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_graph_nodes_project_version_label
    ON graph_nodes (project, version_key, label);
DROP INDEX CONCURRENTLY IF EXISTS idx_graph_nodes_label_project;

ALTER TABLE graph_nodes SET (fillfactor = 90);
ALTER TABLE graph_edges SET (fillfactor = 90);
```

fillfactor는 메타데이터만 바뀌고 기존 페이지는 그대로다. 이미 적재된 페이지까지
적용하려면 테이블 재작성(`VACUUM FULL`/`CLUSTER`/`pg_repack`)이 별도 승인 하의
유지보수 창에서 필요하다. 재작성·live GC는 이 스파이크 범위가 아니다.

최종 검증: Step 0 질의가 다시 모두 0건인지, 같은 `version_key` 업서트를 두 번
실행해 행 수가 그대로인지, Q1~Q5 대조 결과가 Neo4j와 같은지 확인한다.

### 위험과 롤백

- `CONCURRENTLY` 실패는 `INVALID` 인덱스를 남긴다. `DROP INDEX CONCURRENTLY`
  로 정리한 뒤 재시도하고, 구 제약은 그대로 유지한다.
- `ADD CONSTRAINT ... USING INDEX`, `ADD CONSTRAINT ... NOT VALID`,
  `DROP CONSTRAINT`은 짧은 `ACCESS EXCLUSIVE` 락을 잡는다.
  `VALIDATE CONSTRAINT`는 `SHARE UPDATE EXCLUSIVE` 락으로 더 오래 걸릴 수 있다.
  `lock_timeout`/`statement_timeout` 상한을 넘으면 중단하고 원인을 확인한다.
- 롤백 순서: 복합 FK를 제거하고 구 단일 컬럼 FK
  (`graph_edges_src_id_fkey`, `graph_edges_dst_id_fkey`)를 복원한다.
  그다음 관대한 `version_key` CHECK를 복원하고 새 strict CHECK를 제거한다.
  마지막으로 `graph_nodes_scope_unique`와 동시 생성 인덱스를 제거하고 구 노드
  인덱스를 다시 만든다. 데이터 교정(Step 0-B)은 롤백 대상이 아니다.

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
- `version_key` 없는 레거시 행 처리 (결정됨): `''`는 `--allow-unversioned-staging`
  으로만 적재하는 마이그레이션 전용 값이다. 운영 전환 전에
  `remediate_unversioned_rows()` / `--unversioned-version-key`로 strict 키를
  부여하고, `node_id` 재계산과 엣지 재매핑을 거쳐야 한다.
- `PiSupport → PiSession` 투영 조인(Q2)과 props 정렬(Q5)의 승격 필요성은
  live 측정 후 판단한다. 본 문서의 승격 규칙이 그 기준이다.

## 안전 경계

- 본 문서와 질의 파일에는 운영 호스트, 자격 증명, 원문 해시, 원본 본문을 적지 않는다.
- 질의 파일은 SELECT 전용이다. 쓰기 경로(업서트 규칙)는 이관 슬라이스의
  실행 코드가 소유하며, 질의 파일에는 포함하지 않는다.
- GC·삭제·교체 판단은 이 스파이크의 범위가 아니다. 운영 그래프에 대한
  변경은 별도 승인 절차를 따른다.
