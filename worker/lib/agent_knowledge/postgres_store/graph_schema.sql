-- ==============================================================================
-- PostgreSQL DDL Schema for the PG graph store (W1)
-- Target Engine: PostgreSQL 17+ (plain tables only, no extensions)
-- ==============================================================================

-- Purpose: prove that the Pi session-fact graph currently projected to Neo4j
-- (PiEntity / PiFact / PiSupport / PiSession / PiEvent / PiOperation nodes; SUPPORTS,
-- EVIDENCES, HAS_EVENT, NEXT relationships) can be stored in plain
-- PostgreSQL tables keyed by node_id /
-- (src_id, rel_type, dst_id, project, version_key)
-- before any cutover decision. This is spike DDL, not the production schema:
-- it is additive and idempotent (CREATE ... IF NOT EXISTS only) and must be
-- applied through PgGraphStore.execute_ddl() / schema_sql().
--
-- Operational integrity contract: every row in graph_nodes and graph_edges
-- must carry a strict SHA-256 version_key matching
-- '^sha256:[0-9a-f]{64}$' and a non-empty, non-blank project; label and
-- rel_type must also be non-blank. The empty-string version_key sentinel is
-- prohibited in these operational tables; migration staging is the only
-- place it is permitted (comparison imports included). Scope is part of
-- the node unique key and of both edge foreign keys, so a node_id cannot
-- be silently reused under a different (project, version_key).

CREATE TABLE IF NOT EXISTS graph_nodes (
    node_id TEXT PRIMARY KEY,
    label TEXT NOT NULL CHECK (btrim(label) <> ''), -- e.g. 'PiEntity', 'PiFact', 'PiSupport', 'PiSession', 'PiEvent', 'PiOperation'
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
    rel_type TEXT NOT NULL CHECK (btrim(rel_type) <> ''), -- e.g. 'SUPPORTS', 'EVIDENCES', 'HAS_EVENT', 'NEXT'
    project TEXT NOT NULL CHECK (btrim(project) <> ''),
    version_key TEXT NOT NULL CHECK (version_key ~ '^sha256:[0-9a-f]{64}$'),
    props JSONB NOT NULL DEFAULT '{}'::jsonb,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT graph_edges_src_scope_fkey FOREIGN KEY (src_id, project, version_key) REFERENCES graph_nodes(node_id, project, version_key) ON DELETE RESTRICT,
    CONSTRAINT graph_edges_dst_scope_fkey FOREIGN KEY (dst_id, project, version_key) REFERENCES graph_nodes(node_id, project, version_key) ON DELETE RESTRICT,
    -- Leading (src_id, rel_type) covers src+rel_type traversals, so a separate
    -- src+rel_type index would be redundant.
    CONSTRAINT graph_edges_natural_key
        UNIQUE (src_id, rel_type, dst_id, project, version_key)
) WITH (fillfactor = 90);

-- Indexes for the traversal / migration-comparison patterns used by the spike.
CREATE INDEX IF NOT EXISTS idx_graph_nodes_project_version_label
    ON graph_nodes(project, version_key, label);

CREATE INDEX IF NOT EXISTS idx_graph_edges_dst_rel
    ON graph_edges(dst_id, rel_type);

CREATE INDEX IF NOT EXISTS idx_graph_edges_project_rel
    ON graph_edges(project, rel_type);
