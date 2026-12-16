-- ==============================================================================
-- PostgreSQL DDL Schema for the PG graph store spike (W1)
-- Target Engine: PostgreSQL 17+ (plain tables only, no extensions)
-- ==============================================================================

-- Purpose: prove that the Pi session-fact graph currently projected to Neo4j
-- (PiEntity / PiFact / PiSupport / PiSession / PiEvent nodes; SUPPORTS,
-- EVIDENCES, HAS_EVENT, NEXT relationships) can be stored in plain
-- PostgreSQL tables keyed by node_id /
-- (src_id, rel_type, dst_id, project, version_key)
-- before any cutover decision. This is spike DDL, not the production schema:
-- it is additive and idempotent (CREATE ... IF NOT EXISTS only) and must be
-- applied through PgGraphStore.execute_ddl() / schema_sql().
--
-- version_key CHECK decision (spike): non-empty values must match
-- 'sha256:[0-9a-f]{64}', exactly as pi_isolation_schema.sql enforces for
-- pi_project_version_registry, but the empty string '' is also allowed here.
-- Rationale: parts of the Neo4j graph are merged without a version_key in
-- their natural key (e.g. PiSupport {project, support_id} fences), so the
-- first migration/comparison import legitimately carries unversioned rows
-- and a strict CHECK would reject that spike data. Production cutover must
-- tighten this to the strict pi_isolation form once every row is proven to
-- carry a registry version_key.

CREATE TABLE IF NOT EXISTS graph_nodes (
    node_id TEXT PRIMARY KEY,
    label TEXT NOT NULL, -- e.g. 'PiEntity', 'PiFact', 'PiSupport', 'PiSession', 'PiEvent'
    project TEXT NOT NULL,
    version_key TEXT NOT NULL CHECK (version_key = '' OR version_key ~ '^sha256:[0-9a-f]{64}$'),
    content_hash TEXT,
    props JSONB NOT NULL DEFAULT '{}'::jsonb,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
) WITH (fillfactor = 90);

CREATE TABLE IF NOT EXISTS graph_edges (
    edge_id BIGSERIAL PRIMARY KEY,
    src_id TEXT NOT NULL REFERENCES graph_nodes(node_id) ON DELETE RESTRICT,
    dst_id TEXT NOT NULL REFERENCES graph_nodes(node_id) ON DELETE RESTRICT,
    rel_type TEXT NOT NULL, -- e.g. 'SUPPORTS', 'EVIDENCES', 'HAS_EVENT', 'NEXT'
    project TEXT NOT NULL,
    version_key TEXT NOT NULL CHECK (version_key = '' OR version_key ~ '^sha256:[0-9a-f]{64}$'),
    props JSONB NOT NULL DEFAULT '{}'::jsonb,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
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
