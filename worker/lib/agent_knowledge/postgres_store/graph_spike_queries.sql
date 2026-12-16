-- ==============================================================================
-- PG graph store spike: representative read queries (W3)
-- Target: PostgreSQL 14+ (Q3 uses the CYCLE clause), pure tables only.
-- Scope: graph_nodes / graph_edges defined by the parallel schema slice:
--   graph_nodes(node_id PK, label, project, version_key, content_hash, props, updated_at)
--   graph_edges(edge_id PK, src_id -> graph_nodes, dst_id -> graph_nodes, rel_type,
--               project, version_key, props, updated_at,
--               UNIQUE(src_id, rel_type, dst_id, project, version_key))
-- Neo4j label/relationship meaning (pi_compact/neo4j_store.py):
--   labels: PiSession / PiEvent / PiFact / PiEntity / PiSupport
--   rels:   PiSession -HAS_EVENT-> PiEvent, PiEvent -NEXT-> PiEvent (timeline chain),
--           PiSupport -SUPPORTS-> PiFact, PiSupport -EVIDENCES-> PiEntity
--           PiSupport -> PiSession has no direct edge; the session link is the
--           props->>'session_id_hash' value shared by both nodes (see Q2).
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


-- Q2. 팩트 -> 지원(supports) -> 지원 세션 도달
-- 목적: 주어진 PiFact의 SUPPORTS 역방향 PiSupport를 거쳐, 그 지원을 만든 PiSession까지 도달한다.
-- 의도 인덱스: idx_graph_edges_dst_rel(dst_id, rel_type)로 SUPPORTS 역조회,
--   idx_graph_nodes_project_version_label(project, version_key, label)의 session 스캔에
--   props 세션 키 조인.
-- 주의: PiSupport에서 PiSession으로의 직접 엣지는 스파이크 스키마에 없다.
--   두 노드의 props->>'session_id_hash' 일치로 투영(projection) 조인하며,
--   이 조인이 핫해지면 session_id_hash 승격 또는 표현식 인덱스가 후속 과제다.
-- 파라미터 순서: (project, version_key) x 3 (SUPPORTS 엣지, PiSupport, PiSession),
--   그다음 (fact_node_id, project, version_key).
SELECT DISTINCT
       fact.node_id AS fact_node_id,
       sup.node_id AS support_node_id,
       sup.props->>'support_id' AS support_id,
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
JOIN graph_nodes ses
  ON ses.label = 'PiSession'
 AND ses.project = %s
 AND ses.version_key = %s
 AND ses.props->>'session_id_hash' = sup.props->>'session_id_hash'
WHERE fact.node_id = %s
  AND fact.label = 'PiFact'
  AND fact.project = %s
  AND fact.version_key = %s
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


-- Q5. 세션 타임라인 순서
-- 목적: 주어진 PiSession의 HAS_EVENT로 연결된 PiEvent를 발생 순서대로 반환한다.
-- 기본 경로: props의 order_index(정수 캐스트) 우선, 없으면 occurred_at 순으로 정렬한다.
-- 캐스트 안전장치: order_index가 '^-?\d+$' 정규식을 통과할 때만 캐스트한다.
--   통과하지 못하는 값(빈 문자열·비숫자 레거시 값)은 NULL이 되어 정렬에서 뒤로 밀린다.
-- 의도 인덱스: graph_edges_natural_key(src_id, rel_type, ...)로 세션의 이벤트 수집.
--   props 정렬 키가 핫해지면 occurred_at/order_index 승격 또는 표현식 인덱스가 후속 과제다.
-- 파라미터 순서: (project, version_key) x 2 (HAS_EVENT 엣지, PiEvent),
--   그다음 (session_node_id, project, version_key).
SELECT e.node_id AS event_node_id,
       e.props->>'event_id' AS event_id,
       CASE WHEN e.props->>'order_index' ~ '^-?\d+$'
            THEN (e.props->>'order_index')::integer
       END AS order_index,
       e.props->>'occurred_at' AS occurred_at,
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
ORDER BY CASE WHEN e.props->>'order_index' ~ '^-?\d+$'
              THEN (e.props->>'order_index')::integer
         END ASC NULLS LAST,
         e.props->>'occurred_at' ASC NULLS LAST,
         e.node_id ASC;


-- 대안 Q5-B. NEXT 체인 타임라인 (order_index가 없는 레거시 행 폴백)
-- 목적: HAS_EVENT 집합에서 NEXT incoming이 없는 머리(head) 이벤트를 찾아
--   NEXT 체인을 따라 순서를 재구성한다. step 상한으로 사이클성 체인을 유한하게 자른다.
-- 세션 멤버십: 머리 판정의 prev.src와 재귀의 nxt.dst 모두 같은 세션의
--   HAS_EVENT 집합(EXISTS)에 속할 때만 체인으로 인정한다. 다른 세션의
--   NEXT 체인이 섞이면 머리가 잘리거나 남의 이벤트가 딸려오므로,
--   재귀항은 session_node_id를 들고 다니며 매 스텝 멤버십을 다시 검사한다.
-- 파라미터 순서: (project, version_key) x 2 (HAS_EVENT 엣지, PiEvent),
--   (session_node_id, project, version_key),
--   (project, version_key) x 4 (prev NEXT 엣지, prev.src 멤버십 HAS_EVENT,
--   nxt NEXT 엣지, nxt.dst 멤버십 HAS_EVENT), max_step,
--   (project, version_key) (최종 PiEvent 조인) = 18개.
WITH RECURSIVE next_chain(session_node_id, node_id, step) AS (
    SELECT s.node_id, e.node_id, 0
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
      AND NOT EXISTS (
          SELECT 1
          FROM graph_edges prev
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

    SELECT c.session_node_id, nxt.dst_id, c.step + 1
    FROM next_chain c
    JOIN graph_edges nxt
      ON nxt.src_id = c.node_id
     AND nxt.rel_type = 'NEXT'
     AND nxt.project = %s
     AND nxt.version_key = %s
     AND EXISTS (
         SELECT 1
         FROM graph_edges he_nxt
         WHERE he_nxt.src_id = c.session_node_id
           AND he_nxt.rel_type = 'HAS_EVENT'
           AND he_nxt.dst_id = nxt.dst_id
           AND he_nxt.project = %s
           AND he_nxt.version_key = %s
     )
    WHERE c.step < %s
)
SELECT c.step,
       e.node_id AS event_node_id,
       e.props->>'event_id' AS event_id,
       e.props->>'occurred_at' AS occurred_at
FROM next_chain c
JOIN graph_nodes e
  ON e.node_id = c.node_id
 AND e.label = 'PiEvent'
 AND e.project = %s
 AND e.version_key = %s
ORDER BY c.step ASC, e.node_id ASC;
