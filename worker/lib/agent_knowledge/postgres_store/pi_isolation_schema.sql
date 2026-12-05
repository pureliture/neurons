-- Pi version-isolation schema. This file is additive (CREATE ... IF NOT EXISTS
-- only) and is concatenated onto pgvector_schema.sql by
-- ``PgVectorStore.schema_sql()``, so it IS part of the ordinary schema apply
-- path: applying the combined schema to an existing database creates these
-- tables without touching existing data. Runtime lanes fail closed until a
-- project row exists in pi_project_version_registry; legacy projects additionally
-- require the provenance-verified migration (pi_version_migration) before any
-- registry row is written.
CREATE TABLE IF NOT EXISTS pi_project_version_registry (
    project TEXT PRIMARY KEY,
    active_version_key TEXT NOT NULL CHECK (active_version_key ~ '^sha256:[0-9a-f]{64}$'),
    write_version_key TEXT NOT NULL CHECK (write_version_key ~ '^sha256:[0-9a-f]{64}$'),
    generation BIGINT NOT NULL CHECK (generation > 0),
    transition_state TEXT NOT NULL CHECK (transition_state IN ('stable', 'draining')),
    registry_epoch BIGINT NOT NULL DEFAULT 1 CHECK (registry_epoch > 0),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS pi_version_session_leases (
    project TEXT NOT NULL,
    version_key TEXT NOT NULL CHECK (version_key ~ '^sha256:[0-9a-f]{64}$'),
    session_id_hash TEXT NOT NULL,
    generation BIGINT NOT NULL CHECK (generation > 0),
    owner TEXT NOT NULL,
    lease_epoch BIGINT NOT NULL CHECK (lease_epoch > 0),
    lease_until TIMESTAMPTZ NOT NULL,
    committed_cursor JSONB NOT NULL,
    prefix_digest TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (project, version_key, session_id_hash)
);

CREATE TABLE IF NOT EXISTS pi_version_extraction_outputs (
    project TEXT NOT NULL,
    version_key TEXT NOT NULL,
    session_id_hash TEXT NOT NULL,
    generation BIGINT NOT NULL CHECK (generation > 0),
    lease_epoch BIGINT NOT NULL CHECK (lease_epoch > 0),
    window_id TEXT NOT NULL,
    operation_id TEXT NOT NULL,
    window_metadata JSONB NOT NULL CHECK (jsonb_typeof(window_metadata) = 'object'),
    target_cursor JSONB NOT NULL CHECK (jsonb_typeof(target_cursor) = 'object'),
    output_json JSONB NOT NULL CHECK (jsonb_typeof(output_json) = 'object'),
    output_hash TEXT NOT NULL CHECK (output_hash ~ '^[0-9a-f]{64}$'),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (project, version_key, window_id, operation_id)
);

CREATE TABLE IF NOT EXISTS pi_version_window_operations (
    project TEXT NOT NULL,
    version_key TEXT NOT NULL,
    session_id_hash TEXT NOT NULL,
    generation BIGINT NOT NULL CHECK (generation > 0),
    lease_epoch BIGINT NOT NULL CHECK (lease_epoch > 0),
    window_id TEXT NOT NULL,
    operation_id TEXT NOT NULL,
    cursor_json JSONB NOT NULL,
    output_hash TEXT NOT NULL,
    superseded_window_ids JSONB NOT NULL DEFAULT '[]'::jsonb CHECK (jsonb_typeof(superseded_window_ids) = 'array'),
    state TEXT NOT NULL CHECK (state IN ('committed', 'superseded')),
    promoted_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (project, version_key, window_id, operation_id)
);

CREATE TABLE IF NOT EXISTS pi_version_fact_supports (
    project TEXT NOT NULL,
    support_id TEXT NOT NULL,
    version_key TEXT NOT NULL,
    session_id_hash TEXT NOT NULL,
    generation BIGINT NOT NULL CHECK (generation > 0),
    window_id TEXT NOT NULL,
    operation_id TEXT NOT NULL,
    fact_id TEXT NOT NULL,
    entity_key TEXT NOT NULL DEFAULT '',
    evidence_json JSONB NOT NULL,
    disputed_at TIMESTAMPTZ,
    dispute_correction_id TEXT,
    dispute_reason_code TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (project, support_id)
);

CREATE TABLE IF NOT EXISTS pi_version_graph_actions (
    project TEXT NOT NULL,
    version_key TEXT NOT NULL,
    generation BIGINT NOT NULL CHECK (generation > 0),
    window_id TEXT NOT NULL,
    operation_id TEXT NOT NULL,
    phase TEXT NOT NULL CHECK (phase IN ('stage', 'promote', 'timeline_stage', 'timeline_promote')),
    action_id TEXT NOT NULL,
    session_id_hash TEXT NOT NULL,
    owner TEXT NOT NULL,
    lease_epoch BIGINT NOT NULL CHECK (lease_epoch > 0),
    cursor_json JSONB NOT NULL CHECK (jsonb_typeof(cursor_json) = 'object'),
    state TEXT NOT NULL CHECK (state IN ('inflight', 'completed')),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (project, version_key, generation, window_id, operation_id, phase)
);

CREATE TABLE IF NOT EXISTS pi_version_disputes (
    project TEXT NOT NULL,
    version_key TEXT NOT NULL,
    generation BIGINT NOT NULL CHECK (generation > 0),
    correction_id TEXT NOT NULL,
    fact_id TEXT NOT NULL,
    reason_code TEXT NOT NULL,
    support_ids JSONB NOT NULL CHECK (jsonb_typeof(support_ids) = 'array'),
    state TEXT NOT NULL CHECK (state IN ('pending', 'inflight', 'completed')),
    action_id TEXT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (project, version_key, generation, correction_id)
);

-- Auxiliary indexes for the actual fenced query patterns in pi_checkpoint_store.
-- All are additive and idempotent so existing databases accept them without
-- rewriting any rows.
CREATE INDEX IF NOT EXISTS idx_pi_version_outputs_session
    ON pi_version_extraction_outputs(project, version_key, session_id_hash);

CREATE INDEX IF NOT EXISTS idx_pi_version_operations_session
    ON pi_version_window_operations(project, version_key, session_id_hash);

CREATE INDEX IF NOT EXISTS idx_pi_version_graph_actions_session
    ON pi_version_graph_actions(project, version_key, session_id_hash);

CREATE INDEX IF NOT EXISTS idx_pi_version_fact_supports_fact
    ON pi_version_fact_supports(project, version_key, fact_id);

CREATE INDEX IF NOT EXISTS idx_pi_version_graph_actions_inflight
    ON pi_version_graph_actions(project, session_id_hash, state);

CREATE INDEX IF NOT EXISTS idx_pi_version_disputes_state
    ON pi_version_disputes(project, state);
