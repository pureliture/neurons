-- ==============================================================================
-- PG graph store spike: representative read queries (W3)
-- Target: PostgreSQL 14+ (Q3 uses the CYCLE clause), pure tables only.
-- Scope: graph_nodes / graph_edges defined by the parallel P0 schema slice:
--   graph_nodes(node_id PK, label, project, version_key, content_hash, props, updated_at,
--     CONSTRAINT graph_nodes_scope_unique UNIQUE (node_id, project, version_key),
--     CHECK (btrim(label) <> ''), CHECK (btrim(project) <> ''),
--     CHECK (version_key ~ '^sha256:[0-9a-f]{64}$') -- migration-only '' sentinel is denied)
--   graph_edges(edge_id PK, src_id, dst_id, rel_type, project, version_key, props, updated_at,
--     (src_id, project, version_key) -> graph_nodes(node_id, project, version_key) ON DELETE RESTRICT,
--     (dst_id, project, version_key) -> graph_nodes(node_id, project, version_key) ON DELETE RESTRICT,
--     UNIQUE(src_id, rel_type, dst_id, project, version_key))
-- Neo4j label/relationship meaning (pi_compact/neo4j_store.py):
--   labels (6): PiSession / PiEvent / PiFact / PiEntity / PiSupport / PiOperation
--   rels:   PiSession -HAS_EVENT-> PiEvent, PiEvent -NEXT-> PiEvent (timeline chain),
--           PiSupport -SUPPORTS-> PiFact, PiSupport -EVIDENCES-> PiEntity
--           PiSupport -> PiSession has no direct edge; the session link is the
--           props->>'session_id_hash' value shared by both nodes (see Q2).
-- Operational visibility (neo4j_store.py): PROMOTED status on PiSession,
--   PiEvent, PiFact and PiOperation; PiSupport active=true, disputed=false,
--   superseded<>true. STAGED/HISTORY events and inactive/disputed/superseded
--   supports are hidden from operational reads (Q2, Q5, Q5-B). Q1/Q3/Q4 are
--   structural reads and return props for caller-side visibility filtering.
-- Parameters: psycopg %s placeholders (repo convention). The parameter order of
--   each query is stated in its section comment. Execute one statement at a
--   time; do not bind parameters through the comments of this file.
-- Indexes (actual definitions in graph_schema.sql):
--   idx_graph_nodes_project_version_label(graph_nodes(project, version_key, label)),
--   graph_edges_natural_key(graph_edges(src_id, rel_type, dst_id, project, version_key),
--     the UNIQUE constraint index that replaces idx_graph_edges_src_rel),
--   idx_graph_edges_dst_rel(graph_edges(dst_id, rel_type)),
--   idx_graph_edges_project_rel(graph_edges(project, rel_type)).
-- version_key is leading in the node index; on the edge indexes it is still
-- applied as a filter after an index lookup.
-- ==============================================================================


-- Q1. 세션 스코프 1홉 이웃
-- 목적: 주어진 PiSession 노드에서 1홉으로 연결된 모든 노드와 엣지를 방향과 함께 반환한다.
-- 의도 인덱스: graph_edges의 src 순방향/ dst 역방향 인덱스를 각각 타는 UNION ALL 형태.
-- 범위 무결성: graph_edges의 복합 FK (src_id/dst_id, project, version_key)가
--   graph_nodes(node_id, project, version_key)를 참조하므로 다른 스코프의 노드는
--   조인 단계에서 배제된다. 구조 질의이므로 props->>'status'는 neighbor_props로
--   반환만 하고, PROMOTED/STAGED/HISTORY 필터는 호출자가 적용한다.
-- 파라미터 순서: (project, version_key) x 3 (앵커 PiSession, 이웃 노드, 엣지) +
--   session_node_id를 절마다 끼운 순서로, 절당
--   (project, version_key, project, version_key, session_node_id,
--    project, version_key) x 2 (outgoing 절, incoming 절) = 14개.
-- 이웃 노드 조인에도 앵커·엣지와 같은 (project, version_key) 스코프를 건다.
SELECT 'outgoing' AS direction,
       e.edge_id,
       e.rel_type,
       e.src_id,
       e.dst_id,
       n.label AS neighbor_label,
       n.props AS neighbor_props,
       e.props AS edge_props
FROM graph_edges e
JOIN graph_nodes anchor
  ON anchor.node_id = e.src_id
 AND anchor.label = 'PiSession'
 AND anchor.project = %s
 AND anchor.version_key = %s
JOIN graph_nodes n
  ON n.node_id = e.dst_id
 AND n.project = %s
 AND n.version_key = %s
WHERE anchor.node_id = %s
  AND e.project = %s
  AND e.version_key = %s

UNION ALL

SELECT 'incoming' AS direction,
       e.edge_id,
       e.rel_type,
       e.src_id,
       e.dst_id,
       n.label AS neighbor_label,
       n.props AS neighbor_props,
       e.props AS edge_props
FROM graph_edges e
JOIN graph_nodes anchor
  ON anchor.node_id = e.dst_id
 AND anchor.label = 'PiSession'
 AND anchor.project = %s
 AND anchor.version_key = %s
JOIN graph_nodes n
  ON n.node_id = e.src_id
 AND n.project = %s
 AND n.version_key = %s
WHERE anchor.node_id = %s
  AND e.project = %s
  AND e.version_key = %s;


-- Q2. 팩트 -> 유효 지원 -> 지원 세션 도달 (Neo4j _QUERY_CANDIDATES 의미 정렬)
-- 목적: PROMOTED PiFact의 SUPPORTS 역방향 중 유효한 PiSupport를 거쳐, 그 지원을
--   만든 PROMOTED PiOperation과 PROMOTED PiSession까지 도달한다.
-- 유효성 게이트 (neo4j_store.py _QUERY_CANDIDATES / _DEACTIVATE_SUPPORTS /
--   _DEACTIVATE_SUPERSEDED / _SET_OP_PROMOTED / _SET_FACT와 동일):
--   fact status='PROMOTED', support active=true, disputed=false,
--   superseded<>true, operation status='PROMOTED', session status='PROMOTED'.
--   fact_currentness는 'current'/'conflict'와 'history' 구분용으로 반환만 한다.
-- 의도 인덱스: idx_graph_edges_dst_rel(dst_id, rel_type)로 SUPPORTS 역조회,
--   idx_graph_nodes_project_version_label(project, version_key, label)로
--   PiOperation/PiSession 스캔.
-- 주의: PiSupport에서 PiSession으로의 직접 엣지는 스파이크 스키마에 없다.
--   두 노드의 props->>'session_id_hash' 일치로 투영(projection) 조인하며,
--   이 조인이 핫해지면 session_id_hash 승격 또는 표현식 인덱스가 후속 과제다.
-- 파라미터 순서: (project, version_key) x 4
--   (SUPPORTS 엣지 e, PiSupport sup, PiOperation op, PiSession ses),
--   그다음 (fact_node_id, project, version_key) = 11개.
SELECT DISTINCT
       fact.node_id AS fact_node_id,
       fact.props->>'currentness' AS fact_currentness,
       sup.node_id AS support_node_id,
       sup.props->>'support_id' AS support_id,
       op.node_id AS operation_node_id,
       ses.node_id AS session_node_id,
       ses.props->>'session_id_hash' AS session_id_hash,
       e.edge_id AS supports_edge_id
FROM graph_nodes fact
JOIN graph_edges e
  ON e.dst_id = fact.node_id
 AND e.rel_type = 'SUPPORTS'
 AND e.project = %s
 AND e.version_key = %s
JOIN graph_nodes sup
  ON sup.node_id = e.src_id
 AND sup.label = 'PiSupport'
 AND sup.project = %s
 AND sup.version_key = %s
JOIN graph_nodes op
  ON op.label = 'PiOperation'
 AND op.project = %s
 AND op.version_key = %s
 AND op.props->>'operation_id' = sup.props->>'operation_id'
 AND op.props->>'status' = 'PROMOTED'
JOIN graph_nodes ses
  ON ses.label = 'PiSession'
 AND ses.project = %s
 AND ses.version_key = %s
 AND ses.props->>'session_id_hash' = sup.props->>'session_id_hash'
WHERE fact.node_id = %s
  AND fact.label = 'PiFact'
  AND fact.project = %s
  AND fact.version_key = %s
  AND fact.props->>'status' = 'PROMOTED'
  AND LOWER(sup.props->>'active') = 'true'
  AND LOWER(sup.props->>'disputed') = 'false'
  AND COALESCE(LOWER(sup.props->>'superseded'), 'false') <> 'true'
  AND ses.props->>'status' = 'PROMOTED'
  AND sup.props->>'session_id_hash' IS NOT NULL
  AND sup.props->>'session_id_hash' <> '';


-- Q3. N홉 도달 노드 (재귀 탐색, 사이클 차단)
-- 목적: 주어진 시작 노드에서 outgoing 방향으로 깊이 제한까지 도달 노드, 경로, 깊이를 반환한다.
-- 의도 인덱스: graph_edges_natural_key(src_id, rel_type, ...) 반복 탐색. 자유로운 방향 전환이
--   필요하면 src/dst를 맞바꾼 절을 더하는 방식으로 확장한다(미구현, 이 스파이크는 outgoing 전용).
-- 사이클 차단: PG14+ CYCLE 절. SET is_cycle USING path_ids 로 경로 배열과 사이클 플래그를
--   시스템이 유지하므로, 재귀항은 path/is_cycle 열을 직접 만들지 않는다. 사이클 행도
--   결과에 is_cycle = true 로 남고 더 이상 확장되지 않는다.
-- 파라미터 순서: (start_node_id, project, version_key, project, version_key,
--                 max_depth, project, version_key).
WITH RECURSIVE traverse(node_id, depth, via_rel_type) AS (
    SELECT n.node_id, 0, NULL::text
    FROM graph_nodes n
    WHERE n.node_id = %s
      AND n.project = %s
      AND n.version_key = %s

    UNION ALL

    SELECT e.dst_id, t.depth + 1, e.rel_type
    FROM traverse t
    JOIN graph_edges e
      ON e.src_id = t.node_id
     AND e.project = %s
     AND e.version_key = %s
    WHERE t.depth < %s
) CYCLE node_id SET is_cycle USING path_ids
SELECT t.node_id,
       n.label,
       n.props,
       t.depth,
       t.via_rel_type,
       t.is_cycle,
       t.path_ids
FROM traverse t
JOIN graph_nodes n
  ON n.node_id = t.node_id
 AND n.project = %s
 AND n.version_key = %s
ORDER BY t.depth, t.node_id;


-- Q4. 엔터티 이웃 (전 방향 1홉, rel_type별 분류)
-- 목적: 주어진 PiEntity의 incoming/outgoing 1홉 이웃을 방향과 rel_type별로 반환한다.
--   PiSupport -EVIDENCES-> PiEntity 가 대표적인 incoming 경로다.
--   구조 질의이므로 EVIDENCES의 유효성(active/disputed)은 neighbor_props에
--   담겨 반환된다. 운영 읽기는 Q2와 같은 유효성 술어를 호출자가 적용한다.
-- 의도 인덱스: idx_graph_edges_dst_rel(dst_id, rel_type) 역방향 탐색과
--   graph_edges_natural_key(src_id, rel_type, ...) 순방향 탐색을 UNION ALL 로 분리.
-- 파라미터 순서: 절당 (project, version_key, project, version_key,
--   entity_node_id, project, version_key) x 2 = 14개 (앵커 PiEntity,
--   이웃 노드, 엣지에 같은 스코프를 건다).
SELECT direction,
       rel_type,
       neighbor_label,
       neighbor_node_id,
       neighbor_props::text AS neighbor_props_text,
       COUNT(*) OVER (PARTITION BY direction, rel_type) AS neighbor_count_for_rel_type
FROM (
    SELECT 'outgoing' AS direction,
           e.rel_type,
           n.label AS neighbor_label,
           n.node_id AS neighbor_node_id,
           n.props AS neighbor_props
    FROM graph_edges e
    JOIN graph_nodes anchor
      ON anchor.node_id = e.src_id
     AND anchor.label = 'PiEntity'
     AND anchor.project = %s
     AND anchor.version_key = %s
    JOIN graph_nodes n
      ON n.node_id = e.dst_id
     AND n.project = %s
     AND n.version_key = %s
    WHERE anchor.node_id = %s
      AND e.project = %s
      AND e.version_key = %s

    UNION ALL

    SELECT 'incoming' AS direction,
           e.rel_type,
           n.label AS neighbor_label,
           n.node_id AS neighbor_node_id,
           n.props AS neighbor_props
    FROM graph_edges e
    JOIN graph_nodes anchor
      ON anchor.node_id = e.dst_id
     AND anchor.label = 'PiEntity'
     AND anchor.project = %s
     AND anchor.version_key = %s
    JOIN graph_nodes n
      ON n.node_id = e.src_id
     AND n.project = %s
     AND n.version_key = %s
    WHERE anchor.node_id = %s
      AND e.project = %s
      AND e.version_key = %s
) neighbors
ORDER BY direction, rel_type, neighbor_label, neighbor_node_id;


-- Q5. 세션 타임라인 순서 (Neo4j ordinal/observed_at 정렬)
-- 목적: PROMOTED PiSession의 HAS_EVENT로 연결된 PROMOTED PiEvent를 Neo4j
--   _QUERY_EVENTS의 순서(ordinal 주, observed_at 보조)로 반환한다.
--   STAGED/HISTORY 이벤트와 PROMOTED가 아닌 세션은 제외한다(_PROMOTE_TIMELINE).
-- 정렬 키: Neo4j 정규 키 ordinal/observed_at 우선, 레거시 별칭 order_index/
--   occurred_at 폴백(NULLIF로 빈 문자열 제거).
-- 캐스트 안전장치: 정규식 '^-?\d+$'를 통과할 때만 정수 캐스트한다.
--   통과하지 못하는 값(빈 문자열·비숫자 레거시 값)은 NULL이 되어 뒤로 밀린다.
-- 의도 인덱스: graph_edges_natural_key(src_id, rel_type, ...)로 세션의 이벤트 수집.
--   props 정렬 키가 핫해지면 승격 또는 표현식 인덱스가 후속 과제다.
-- 파라미터 순서: (project, version_key) x 2 (HAS_EVENT 엣지 he, PiEvent e),
--   그다음 (session_node_id, project, version_key) (PiSession s) = 7개.
SELECT e.node_id AS event_node_id,
       e.props->>'event_id' AS event_id,
       CASE WHEN COALESCE(NULLIF(e.props->>'ordinal', ''), e.props->>'order_index') ~ '^-?\d+$'
            THEN (COALESCE(NULLIF(e.props->>'ordinal', ''), e.props->>'order_index'))::integer
       END AS ordinal,
       COALESCE(NULLIF(e.props->>'observed_at', ''), NULLIF(e.props->>'occurred_at', '')) AS observed_at,
       e.props
FROM graph_nodes s
JOIN graph_edges he
  ON he.src_id = s.node_id
 AND he.rel_type = 'HAS_EVENT'
 AND he.project = %s
 AND he.version_key = %s
JOIN graph_nodes e
  ON e.node_id = he.dst_id
 AND e.label = 'PiEvent'
 AND e.project = %s
 AND e.version_key = %s
WHERE s.node_id = %s
  AND s.label = 'PiSession'
  AND s.project = %s
  AND s.version_key = %s
  AND s.props->>'status' = 'PROMOTED'
  AND e.props->>'status' = 'PROMOTED'
ORDER BY CASE WHEN COALESCE(NULLIF(e.props->>'ordinal', ''), e.props->>'order_index') ~ '^-?\d+$'
              THEN (COALESCE(NULLIF(e.props->>'ordinal', ''), e.props->>'order_index'))::integer
         END ASC NULLS LAST,
         COALESCE(NULLIF(e.props->>'observed_at', ''), NULLIF(e.props->>'occurred_at', '')) ASC NULLS LAST,
         e.node_id ASC;


-- 대안 Q5-B. NEXT 체인 타임라인 폴백 (ordinal 없는 레거시 행, Q5와 같은 PROMOTED 가시성)
-- 목적: PROMOTED PiSession의 HAS_EVENT 집합에서 PROMOTED PiEvent의 NEXT 체인을 따라
--   순서를 재구성한다. step 상한으로 사이클성 체인을 유한하게 자른다.
-- 세션 멤버십: prev.src와 nxt.dst는 모두 같은 (project, version_key) 스코프의
--   PROMOTED PiEvent여야 인정한다. 다른 세션의 NEXT 체인이 섞이면 머리가 잘리거나
--   남의 이벤트가 딸려오므로, 재귀항은 session_node_id와 스코프를 들고 다니며
--   매 스텝 HAS_EVENT 멤버십을 다시 검사한다. 최종 SELECT에서도 세션/이벤트의
--   PROMOTED 상태를 다시 확인한다.
-- 파라미터 순서(총 22개):
--   base: (he.project, he.version_key), (e.project, e.version_key),
--         (session_node_id, s.project, s.version_key),
--   NOT EXISTS: (prev_ev.project, prev_ev.version_key),
--         (prev.project, prev.version_key), (he_prev.project, he_prev.version_key),
--   재귀항: (nxt.project, nxt.version_key), (nxt_ev.project, nxt_ev.version_key),
--         (he_nxt.project, he_nxt.version_key), max_step,
--   최종 SELECT: (e.project, e.version_key).
WITH RECURSIVE next_chain(session_node_id, project, version_key, node_id, step) AS (
    SELECT s.node_id, s.project, s.version_key, e.node_id, 0
    FROM graph_nodes s
    JOIN graph_edges he
      ON he.src_id = s.node_id
     AND he.rel_type = 'HAS_EVENT'
     AND he.project = %s
     AND he.version_key = %s
    JOIN graph_nodes e
      ON e.node_id = he.dst_id
     AND e.label = 'PiEvent'
     AND e.project = %s
     AND e.version_key = %s
    WHERE s.node_id = %s
      AND s.label = 'PiSession'
      AND s.project = %s
      AND s.version_key = %s
      AND s.props->>'status' = 'PROMOTED'
      AND e.props->>'status' = 'PROMOTED'
      AND NOT EXISTS (
          SELECT 1
          FROM graph_edges prev
          JOIN graph_nodes prev_ev
            ON prev_ev.node_id = prev.src_id
           AND prev_ev.label = 'PiEvent'
           AND prev_ev.project = %s
           AND prev_ev.version_key = %s
           AND prev_ev.props->>'status' = 'PROMOTED'
          WHERE prev.dst_id = e.node_id
            AND prev.rel_type = 'NEXT'
            AND prev.project = %s
            AND prev.version_key = %s
            AND EXISTS (
                SELECT 1
                FROM graph_edges he_prev
                WHERE he_prev.src_id = s.node_id
                  AND he_prev.rel_type = 'HAS_EVENT'
                  AND he_prev.dst_id = prev.src_id
                  AND he_prev.project = %s
                  AND he_prev.version_key = %s
            )
      )

    UNION ALL

    SELECT c.session_node_id, c.project, c.version_key, nxt.dst_id, c.step + 1
    FROM next_chain c
    JOIN graph_edges nxt
      ON nxt.src_id = c.node_id
     AND nxt.rel_type = 'NEXT'
     AND nxt.project = %s
     AND nxt.version_key = %s
    JOIN graph_nodes nxt_ev
      ON nxt_ev.node_id = nxt.dst_id
     AND nxt_ev.label = 'PiEvent'
     AND nxt_ev.project = %s
     AND nxt_ev.version_key = %s
     AND nxt_ev.props->>'status' = 'PROMOTED'
    WHERE EXISTS (
         SELECT 1
         FROM graph_edges he_nxt
         WHERE he_nxt.src_id = c.session_node_id
           AND he_nxt.rel_type = 'HAS_EVENT'
           AND he_nxt.dst_id = nxt.dst_id
           AND he_nxt.project = %s
           AND he_nxt.version_key = %s
     )
      AND c.step < %s
)
SELECT c.step,
       e.node_id AS event_node_id,
       e.props->>'event_id' AS event_id,
       CASE WHEN COALESCE(NULLIF(e.props->>'ordinal', ''), e.props->>'order_index') ~ '^-?\d+$'
            THEN (COALESCE(NULLIF(e.props->>'ordinal', ''), e.props->>'order_index'))::integer
       END AS ordinal,
       COALESCE(NULLIF(e.props->>'observed_at', ''), NULLIF(e.props->>'occurred_at', '')) AS observed_at
FROM next_chain c
JOIN graph_nodes e
  ON e.node_id = c.node_id
 AND e.label = 'PiEvent'
 AND e.project = %s
 AND e.version_key = %s
 AND e.props->>'status' = 'PROMOTED'
JOIN graph_nodes s
  ON s.node_id = c.session_node_id
 AND s.label = 'PiSession'
 AND s.project = c.project
 AND s.version_key = c.version_key
 AND s.props->>'status' = 'PROMOTED'
ORDER BY c.step ASC, e.node_id ASC;
