-- ==============================================================================
-- PostgreSQL DDL Schema for LBrain Memory Authority (Milestone 3)
-- Target Engine: PostgreSQL 17+ with pgvector >= 0.8.0
-- ==============================================================================

-- 0. Required Extensions
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
CREATE EXTENSION IF NOT EXISTS "vector"; -- pgvector >= 0.8.0 required

-- ==============================================================================
-- 1. Table: memory_cards (Authoritative Knowledge & Decision Cards)
-- ==============================================================================
CREATE TABLE IF NOT EXISTS memory_cards (
    memory_id VARCHAR(64) PRIMARY KEY,
    project VARCHAR(64) NOT NULL,
    card_type VARCHAR(32) NOT NULL, -- 'decision', 'preference', 'task', 'evidence', 'drift', 'status'
    title TEXT NOT NULL,
    summary TEXT NOT NULL,
    typed_payload JSONB NOT NULL DEFAULT '{}'::jsonb,
    
    -- State Machine (Orthogonal separation)
    lifecycle_state VARCHAR(32) NOT NULL DEFAULT 'candidate',
    authorization_status VARCHAR(32) NOT NULL DEFAULT 'disabled',
    currentness VARCHAR(32) NOT NULL DEFAULT 'current',
    confidence NUMERIC(3,2) NOT NULL DEFAULT 1.0,
    
    -- Temporal Validity Window
    valid_from TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    valid_to TIMESTAMPTZ,
    
    -- Gemini Embedding 2 full output; halfvec permits dimensions above vector's 2,000 limit.
    embedding_model VARCHAR(64) NOT NULL DEFAULT 'gemini-embedding-2',
    embedding_revision INT NOT NULL DEFAULT 1,
    embedding_state VARCHAR(32) NOT NULL DEFAULT 'pending', -- 'pending', 'ready', 'stale', 'failed'
    embedding halfvec(3072),
    
    -- Integrity Hash & Source Lineage
    content_hash VARCHAR(71) NOT NULL, -- sha256:[0-9a-f]{64}
    source_ref JSONB NOT NULL DEFAULT '[]'::jsonb,
    
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    -- Freshness & Temporal Metadata (FR-AGE-040~045)
    freshness_state VARCHAR(32) NOT NULL DEFAULT 'unchecked',
    freshness_checked_at TIMESTAMPTZ,
    freshness_next_check_after TIMESTAMPTZ,
    source_hash VARCHAR(71),
    observed_at TIMESTAMPTZ,

    -- Constraints
    CONSTRAINT chk_memory_cards_temporal CHECK (valid_to IS NULL OR valid_to >= valid_from),
    CONSTRAINT chk_memory_cards_confidence CHECK (confidence >= 0.0 AND confidence <= 1.0),
    CONSTRAINT chk_memory_cards_lifecycle CHECK (lifecycle_state IN (
        'candidate', 'suggested_accept', 'human_accepted', 'human_rejected',
        'auto_accepted', 'needs_review', 'accepted', 'rejected'
    )),
    CONSTRAINT chk_memory_cards_auth CHECK (authorization_status IN ('active', 'disabled')),
    CONSTRAINT chk_memory_cards_currentness CHECK (currentness IN ('current', 'superseded', 'stale', 'conflicted', 'unknown', 'retired')),
    CONSTRAINT chk_memory_cards_emb_state CHECK (embedding_state IN ('pending', 'ready', 'stale', 'failed'))
);

-- Steward envelope is separate from the legacy memory_cards lane. Additive and
-- repeatable on databases created before steward promotion.
ALTER TABLE memory_cards ADD COLUMN IF NOT EXISTS steward_envelope JSONB;
CREATE INDEX IF NOT EXISTS idx_steward_review_queue
    ON memory_cards(project, created_at DESC, memory_id)
    WHERE steward_envelope IS NOT NULL AND lifecycle_state IN ('candidate', 'needs_review', 'suggested_accept');

-- Freshness and temporal metadata columns (FR-AGE-040~045)
-- Repeatable and additive for existing databases created before freshness schema.
ALTER TABLE memory_cards ADD COLUMN IF NOT EXISTS freshness_state VARCHAR(32) NOT NULL DEFAULT 'unchecked';
ALTER TABLE memory_cards ADD COLUMN IF NOT EXISTS freshness_checked_at TIMESTAMPTZ;
ALTER TABLE memory_cards ADD COLUMN IF NOT EXISTS freshness_next_check_after TIMESTAMPTZ;
ALTER TABLE memory_cards ADD COLUMN IF NOT EXISTS source_hash VARCHAR(71);
ALTER TABLE memory_cards ADD COLUMN IF NOT EXISTS observed_at TIMESTAMPTZ;

-- Ensure currentness check constraint permits 'retired' state on pre-existing tables.
ALTER TABLE memory_cards DROP CONSTRAINT IF EXISTS chk_memory_cards_currentness;
ALTER TABLE memory_cards ADD CONSTRAINT chk_memory_cards_currentness
    CHECK (currentness IN ('current', 'superseded', 'stale', 'conflicted', 'unknown', 'retired'));

CREATE TABLE IF NOT EXISTS steward_card_decisions (
    decision_id TEXT PRIMARY KEY,
    memory_id VARCHAR(64) NOT NULL REFERENCES memory_cards(memory_id),
    content_hash VARCHAR(71) NOT NULL,
    action VARCHAR(32) NOT NULL CHECK (action IN ('approve', 'auto_accept', 'reject', 'supersede', 'stale')),
    actor TEXT NOT NULL,
    target_memory_id VARCHAR(64),
    result_card JSONB,
    result_target JSONB,
    decided_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
ALTER TABLE steward_card_decisions ADD COLUMN IF NOT EXISTS result_card JSONB;
ALTER TABLE steward_card_decisions ADD COLUMN IF NOT EXISTS result_target JSONB;
CREATE INDEX IF NOT EXISTS idx_steward_card_decisions_memory_id ON steward_card_decisions(memory_id);

-- 서명된 인간 검토 묶음의 불변 결과. 기존 단건 audit/outbox 의미는 바꾸지 않는다.
-- 전체 안전 응답(result)은 action/actor/reason 등 service의 검증된 메타데이터도 보존한다.
-- IF NOT EXISTS로 기존 데이터 손실 없이 반복 적용할 수 있는 추가 테이블이다.
CREATE TABLE IF NOT EXISTS steward_bundle_decisions (
    decision_id TEXT PRIMARY KEY,
    request_fingerprint TEXT NOT NULL,
    project TEXT NOT NULL,
    brain_id TEXT NOT NULL,
    scope TEXT NOT NULL,
    member_ids JSONB NOT NULL CHECK (jsonb_typeof(member_ids) = 'array'),
    result JSONB NOT NULL CHECK (jsonb_typeof(result) = 'object'),
    decided_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_steward_bundle_decisions_scope
    ON steward_bundle_decisions(project, brain_id, scope, decided_at, decision_id);

-- Indexes for memory_cards
CREATE INDEX IF NOT EXISTS idx_memory_cards_active 
    ON memory_cards(project, authorization_status, currentness);

CREATE INDEX IF NOT EXISTS idx_memory_cards_temporal 
    ON memory_cards(project, valid_from, valid_to);

CREATE INDEX IF NOT EXISTS idx_memory_cards_content_hash 
    ON memory_cards(content_hash);

CREATE INDEX IF NOT EXISTS idx_memory_cards_card_type 
    ON memory_cards(card_type);

CREATE INDEX IF NOT EXISTS idx_memory_cards_lifecycle 
    ON memory_cards(lifecycle_state);

CREATE INDEX IF NOT EXISTS idx_memory_cards_typed_payload 
    ON memory_cards USING gin(typed_payload);

CREATE INDEX IF NOT EXISTS idx_memory_cards_source_ref 
    ON memory_cards USING gin(source_ref);

-- HNSW Cosine Distance Index (halfvec_cosine_ops, m=16, ef_construction=64)
CREATE INDEX IF NOT EXISTS idx_memory_cards_embedding 
    ON memory_cards 
    USING hnsw (embedding halfvec_cosine_ops)
    WITH (m = 16, ef_construction = 64);

CREATE INDEX IF NOT EXISTS idx_memory_cards_freshness 
    ON memory_cards(project, freshness_state, freshness_next_check_after);


-- ==============================================================================
-- 2. Table: session_memory_chunks (Historical Conversation Semantic Archive)
-- ==============================================================================
CREATE TABLE IF NOT EXISTS session_memory_chunks (
    chunk_id VARCHAR(64) PRIMARY KEY,
    session_id_hash VARCHAR(71) NOT NULL,
    project VARCHAR(64) NOT NULL,
    provider VARCHAR(32) NOT NULL DEFAULT 'unspecified',
    chunk_index INT NOT NULL DEFAULT 0,
    content_markdown TEXT NOT NULL,
    token_count INT NOT NULL DEFAULT 0,
    content_hash VARCHAR(71) NOT NULL,
    embedding_model VARCHAR(64) NOT NULL DEFAULT 'gemini-embedding-2',
    embedding_state VARCHAR(32) NOT NULL DEFAULT 'pending',
    embedding_revision INT NOT NULL DEFAULT 1,
    embedding halfvec(3072),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    -- Observed (source) time of the session this chunk came from. Nullable:
    -- legacy/backfilled rows may not carry it. It must never default to NOW(),
    -- because that would masquerade ingestion time as observation time (age bug).
    observed_at TIMESTAMPTZ,
    source_status VARCHAR(64) NOT NULL DEFAULT '',
    source_locator_hash VARCHAR(71) NOT NULL DEFAULT '',
    CONSTRAINT chk_session_chunks_emb_state CHECK (embedding_state IN ('pending', 'ready', 'stale', 'failed')),
    CONSTRAINT chk_session_chunks_emb_revision CHECK (embedding_revision >= 1)
);

-- Normalize legacy nullable values before enforcing the authority contract.
UPDATE session_memory_chunks SET token_count = 0 WHERE token_count IS NULL;
ALTER TABLE session_memory_chunks
    ALTER COLUMN token_count SET DEFAULT 0,
    ALTER COLUMN token_count SET NOT NULL;

-- Additive upgrade for installations created by the pre-v2.3 schema. The
-- fallback hash is only an upgrade marker; new writes always provide the
-- content hash calculated by the ingest path.
ALTER TABLE session_memory_chunks
    ADD COLUMN IF NOT EXISTS content_hash VARCHAR(71) DEFAULT 'sha256:legacy';
ALTER TABLE session_memory_chunks
    ADD COLUMN IF NOT EXISTS embedding_state VARCHAR(32) NOT NULL DEFAULT 'pending';
ALTER TABLE session_memory_chunks
    ADD COLUMN IF NOT EXISTS embedding_revision INT NOT NULL DEFAULT 1;
ALTER TABLE session_memory_chunks
    ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW();

-- Additive upgrade: preserve source observation time. Nullable on purpose; a
-- missing value means "unknown age", never "now".
ALTER TABLE session_memory_chunks
    ADD COLUMN IF NOT EXISTS observed_at TIMESTAMPTZ;
-- Additive upgrade: record source provenance explicitly without fabricating
-- verified locators (e.g. 'source_locator_private_spool_only' with empty locator hash).
ALTER TABLE session_memory_chunks
    ADD COLUMN IF NOT EXISTS source_status VARCHAR(64) NOT NULL DEFAULT '';
ALTER TABLE session_memory_chunks
    ADD COLUMN IF NOT EXISTS source_locator_hash VARCHAR(71) NOT NULL DEFAULT '';

-- Indexes for session_memory_chunks
CREATE INDEX IF NOT EXISTS idx_session_chunks_lookup 
    ON session_memory_chunks(project, session_id_hash);

CREATE INDEX IF NOT EXISTS idx_session_chunks_embedding 
    ON session_memory_chunks 
    USING hnsw (embedding halfvec_cosine_ops)
    WITH (m = 16, ef_construction = 64);


-- ==============================================================================
-- 3. Table: memory_edges (Many-to-Many Relational Lineage & Provenance DAG)
-- ==============================================================================
CREATE TABLE IF NOT EXISTS memory_edges (
    edge_id BIGSERIAL PRIMARY KEY,
    src_id VARCHAR(64) NOT NULL REFERENCES memory_cards(memory_id) ON DELETE RESTRICT,
    rel_type VARCHAR(32) NOT NULL, -- 'supersedes', 'derived_from', 'contradicts', 'supports'
    dst_id VARCHAR(64) NOT NULL REFERENCES memory_cards(memory_id) ON DELETE RESTRICT,
    provenance_hash VARCHAR(71) NOT NULL, -- sha256:[0-9a-f]{64}
    confidence NUMERIC(3,2) NOT NULL DEFAULT 1.0,
    properties JSONB NOT NULL DEFAULT '{}'::jsonb,
    valid_from TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    valid_to TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    -- Constraints
    CONSTRAINT chk_memory_edges_rel_type CHECK (rel_type IN ('supersedes', 'derived_from', 'contradicts', 'supports')),
    CONSTRAINT chk_memory_edges_confidence CHECK (confidence >= 0.0 AND confidence <= 1.0),
    CONSTRAINT chk_memory_edges_temporal CHECK (valid_to IS NULL OR valid_to >= valid_from)
);

-- Indexes for memory_edges
CREATE INDEX IF NOT EXISTS idx_memory_edges_traversal 
    ON memory_edges(src_id, rel_type, dst_id);

CREATE INDEX IF NOT EXISTS idx_memory_edges_reverse 
    ON memory_edges(dst_id, rel_type);

CREATE INDEX IF NOT EXISTS idx_memory_edges_temporal 
    ON memory_edges(src_id, valid_from, valid_to);

CREATE INDEX IF NOT EXISTS idx_memory_edges_properties 
    ON memory_edges USING gin(properties);


-- ==============================================================================
-- 4. Table: embedding_outbox (Transactional Outbox, Worker Leases & CAS Queue)
-- ==============================================================================
CREATE TABLE IF NOT EXISTS embedding_outbox (
    outbox_id BIGSERIAL PRIMARY KEY,
    target_type VARCHAR(32) NOT NULL, -- 'memory_card', 'session_chunk'
    target_id VARCHAR(64) NOT NULL,
    content_hash VARCHAR(71) NOT NULL, -- sha256:[0-9a-f]{64}
    payload_text TEXT NOT NULL,
    status VARCHAR(32) NOT NULL DEFAULT 'queued', -- 'queued', 'processing', 'completed', 'cas_skipped', 'failed', 'dead_letter'
    claimed_at TIMESTAMPTZ,
    lease_until TIMESTAMPTZ,
    worker_id VARCHAR(64),
    retry_count INT NOT NULL DEFAULT 0,
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    -- Constraints
    CONSTRAINT chk_embedding_outbox_status CHECK (status IN ('queued', 'processing', 'completed', 'cas_skipped', 'failed', 'dead_letter')),
    CONSTRAINT chk_embedding_outbox_retry CHECK (retry_count >= 0)
);

-- Fast polling partial index for active/retryable worker tasks
CREATE INDEX IF NOT EXISTS idx_embedding_outbox_queue 
    ON embedding_outbox(status, created_at) 
    WHERE status IN ('queued', 'failed');

-- Deduplication partial unique index preventing duplicate active enqueues
CREATE UNIQUE INDEX IF NOT EXISTS idx_embedding_outbox_dedup 
    ON embedding_outbox(target_type, target_id, content_hash) 
    WHERE status IN ('queued', 'processing');

-- 재시도 대기 중인 failed 행도 active job이다. 이전 index보다 엄격한
-- 제약을 먼저 검증하며, 기존 중복 데이터가 있으면 schema 적용을 거부한다.
CREATE UNIQUE INDEX IF NOT EXISTS idx_embedding_outbox_retry_dedup
    ON embedding_outbox(target_type, target_id, content_hash)
    WHERE status IN ('queued', 'processing', 'failed');

-- Graphiti/Neo4j is a derived projection. This outbox is the target durable
-- hand-off for the future PG-authority write path; the current legacy graph
-- trigger still uses its ledger-backed projection cursor until that cutover
-- milestone is enabled.
CREATE TABLE IF NOT EXISTS graph_projection_outbox (
    projection_id BIGSERIAL PRIMARY KEY,
    source_type VARCHAR(32) NOT NULL,
    source_id VARCHAR(128) NOT NULL,
    source_revision VARCHAR(128) NOT NULL,
    content_hash VARCHAR(71) NOT NULL,
    episode_payload JSONB NOT NULL,
    status VARCHAR(32) NOT NULL DEFAULT 'queued',
    fencing_token BIGINT NOT NULL DEFAULT 0,
    claimed_at TIMESTAMPTZ,
    lease_until TIMESTAMPTZ,
    worker_id VARCHAR(64),
    retry_count INT NOT NULL DEFAULT 0,
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_graph_projection_outbox_status CHECK (
        status IN ('queued', 'processing', 'completed', 'failed', 'dead_letter')
    ),
    CONSTRAINT chk_graph_projection_outbox_retry CHECK (retry_count >= 0),
    CONSTRAINT uq_graph_projection_outbox_source_revision
        UNIQUE (source_type, source_id, source_revision)
);

-- Repeatable additive migration for databases created before lease fencing.
ALTER TABLE graph_projection_outbox
    ADD COLUMN IF NOT EXISTS fencing_token BIGINT NOT NULL DEFAULT 0;

CREATE INDEX IF NOT EXISTS idx_graph_projection_outbox_queue
    ON graph_projection_outbox(status, created_at)
    WHERE status IN ('queued', 'failed');

-- 8. Additive Local Model2Vec 256-dim Profile Tables (specs/model2vec-local-embedding D2/D3)
-- Preserves memory_cards.embedding, session_memory_chunks.embedding, and embedding_outbox untouched.

CREATE TABLE IF NOT EXISTS card_local_embeddings (
    memory_id VARCHAR(64) NOT NULL REFERENCES memory_cards(memory_id) ON DELETE CASCADE,
    profile_id VARCHAR(64) NOT NULL,
    source_content_hash VARCHAR(71) NOT NULL,
    input_hash VARCHAR(71) NOT NULL,
    vector vector(256),
    state VARCHAR(32) NOT NULL DEFAULT 'pending',
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (memory_id, profile_id),
    CONSTRAINT chk_card_local_embeddings_profile CHECK (
        profile_id = 'lbrain-memory-model2vec-256-v1'
    ),
    CONSTRAINT chk_card_local_embeddings_state CHECK (
        state IN ('pending', 'ready', 'stale', 'failed', 'quarantine')
    ),
    CONSTRAINT chk_card_local_embeddings_source_hash CHECK (
        source_content_hash ~ '^sha256:[0-9a-f]{64}$'
    ),
    CONSTRAINT chk_card_local_embeddings_input_hash CHECK (
        input_hash ~ '^sha256:[0-9a-f]{64}$'
    ),
    CONSTRAINT chk_card_local_embeddings_ready_vector CHECK (
        state != 'ready' OR (vector IS NOT NULL AND vector_dims(vector) = 256 AND vector_norm(vector) > 0)
    )
);

CREATE INDEX IF NOT EXISTS idx_card_local_embeddings_vector_hnsw
    ON card_local_embeddings USING hnsw (vector vector_cosine_ops);

CREATE INDEX IF NOT EXISTS idx_card_local_embeddings_state
    ON card_local_embeddings(profile_id, state);

CREATE TABLE IF NOT EXISTS session_local_embeddings (
    chunk_id VARCHAR(64) NOT NULL REFERENCES session_memory_chunks(chunk_id) ON DELETE CASCADE,
    profile_id VARCHAR(64) NOT NULL,
    source_content_hash VARCHAR(71) NOT NULL,
    input_hash VARCHAR(71) NOT NULL,
    vector vector(256),
    state VARCHAR(32) NOT NULL DEFAULT 'pending',
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (chunk_id, profile_id),
    CONSTRAINT chk_session_local_embeddings_profile CHECK (
        profile_id = 'lbrain-memory-model2vec-256-v1'
    ),
    CONSTRAINT chk_session_local_embeddings_state CHECK (
        state IN ('pending', 'ready', 'stale', 'failed', 'quarantine')
    ),
    CONSTRAINT chk_session_local_embeddings_source_hash CHECK (
        source_content_hash ~ '^sha256:[0-9a-f]{64}$'
    ),
    CONSTRAINT chk_session_local_embeddings_input_hash CHECK (
        input_hash ~ '^sha256:[0-9a-f]{64}$'
    ),
    CONSTRAINT chk_session_local_embeddings_ready_vector CHECK (
        state != 'ready' OR (vector IS NOT NULL AND vector_dims(vector) = 256 AND vector_norm(vector) > 0)
    )
);

CREATE INDEX IF NOT EXISTS idx_session_local_embeddings_vector_hnsw
    ON session_local_embeddings USING hnsw (vector vector_cosine_ops);

CREATE INDEX IF NOT EXISTS idx_session_local_embeddings_state
    ON session_local_embeddings(profile_id, state);

CREATE TABLE IF NOT EXISTS local_embedding_tombstones (
    target_type VARCHAR(32) NOT NULL,
    target_id VARCHAR(64) NOT NULL,
    profile_id VARCHAR(64) NOT NULL,
    incarnation BIGINT NOT NULL DEFAULT 1,
    deleted_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (target_type, target_id, profile_id),
    CONSTRAINT chk_local_embedding_tombstones_target_type CHECK (
        target_type IN ('memory_card', 'session_chunk')
    ),
    CONSTRAINT chk_local_embedding_tombstones_profile CHECK (
        profile_id = 'lbrain-memory-model2vec-256-v1'
    ),
    CONSTRAINT chk_local_embedding_tombstones_incarnation CHECK (
        incarnation >= 1
    )
);

CREATE TABLE IF NOT EXISTS local_embedding_outbox (
    outbox_id BIGSERIAL PRIMARY KEY,
    target_type VARCHAR(32) NOT NULL,
    target_id VARCHAR(64) NOT NULL,
    profile_id VARCHAR(64) NOT NULL,
    source_content_hash VARCHAR(71) NOT NULL,
    input_hash VARCHAR(71) NOT NULL,
    payload_text TEXT NOT NULL,
    incarnation BIGINT NOT NULL DEFAULT 1,
    status VARCHAR(32) NOT NULL DEFAULT 'queued',
    fencing_token BIGINT NOT NULL DEFAULT 0,
    worker_id VARCHAR(64),
    claimed_at TIMESTAMPTZ,
    lease_until TIMESTAMPTZ,
    retry_count INT NOT NULL DEFAULT 0,
    next_attempt_at TIMESTAMPTZ,
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_local_embedding_outbox_target_type CHECK (
        target_type IN ('memory_card', 'session_chunk')
    ),
    CONSTRAINT chk_local_embedding_outbox_profile CHECK (
        profile_id = 'lbrain-memory-model2vec-256-v1'
    ),
    CONSTRAINT chk_local_embedding_outbox_status CHECK (
        status IN ('queued', 'processing', 'completed', 'cas_skipped', 'failed', 'dead_letter', 'cancelled')
    ),
    CONSTRAINT chk_local_embedding_outbox_retry CHECK (retry_count >= 0),
    CONSTRAINT chk_local_embedding_outbox_incarnation CHECK (incarnation >= 1),
    CONSTRAINT chk_local_embedding_outbox_source_hash CHECK (
        source_content_hash ~ '^sha256:[0-9a-f]{64}$'
    ),
    CONSTRAINT chk_local_embedding_outbox_input_hash CHECK (
        input_hash ~ '^sha256:[0-9a-f]{64}$'
    )
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_local_embedding_outbox_active
    ON local_embedding_outbox(target_type, target_id, profile_id, source_content_hash, input_hash, incarnation)
    WHERE status IN ('queued', 'processing', 'failed');

CREATE INDEX IF NOT EXISTS idx_local_embedding_outbox_queue
    ON local_embedding_outbox(status, next_attempt_at, created_at)
    WHERE status IN ('queued', 'processing', 'failed');

CREATE TABLE IF NOT EXISTS graph_operation_journal (
    operation_id VARCHAR(128) PRIMARY KEY,
    outbox_id BIGINT,
    group_id VARCHAR(128) NOT NULL,
    episode_uuid VARCHAR(128) NOT NULL,
    source_type VARCHAR(32) NOT NULL,
    source_id VARCHAR(128) NOT NULL,
    source_revision VARCHAR(128) NOT NULL,
    content_hash VARCHAR(71) NOT NULL,
    profile_id VARCHAR(64) NOT NULL,
    fence_epoch BIGINT NOT NULL DEFAULT 0,
    state VARCHAR(32) NOT NULL DEFAULT 'claimed',
    execution_plan JSONB NOT NULL DEFAULT '{}'::jsonb,
    step_receipts JSONB NOT NULL DEFAULT '{}'::jsonb,
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_graph_operation_journal_state CHECK (
        state IN (
            'claimed',
            'planned',
            'neo4j_fenced',
            'episode_written',
            'entities_resolved',
            'edges_resolved',
            'completed',
            'failed_needs_recovery',
            'quarantine',
            'superseded'
        )
    )
);

CREATE INDEX IF NOT EXISTS idx_graph_operation_journal_episode
    ON graph_operation_journal(group_id, episode_uuid, state);


-- ==============================================================================
-- 9. Pi graph checkpoint lane (additive; independent of the retired Graphiti
-- fence schema). Only durable PG authority rows live here: a session lease,
-- the public-safe extraction output, committed per-window receipts and
-- per-support dispute state. No raw transcript, quote text, source locator
-- body or secret is stored in these tables.
-- Cursor jsonb uses canonical SourceCursor keys (source_ordinal,
-- redacted_utf8_offset, prefix_digest); legacy rows with redacted_utf8_start/end
-- or prefix_digest = '' are normalized at the PG boundary: '' means the sha256
-- digest of the empty redacted prefix. Digest columns use sha256:<64 hex>.
-- No source text, quote text, locator body or secret lives in these columns.
-- ==============================================================================
CREATE TABLE IF NOT EXISTS pi_session_leases (
    project TEXT NOT NULL,
    session_id_hash TEXT NOT NULL,
    owner TEXT NOT NULL,
    lease_epoch BIGINT NOT NULL DEFAULT 1,
    lease_until TIMESTAMPTZ NOT NULL,
    committed_cursor JSONB NOT NULL DEFAULT '{}'::jsonb,
    prefix_digest TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (project, session_id_hash),
    CONSTRAINT chk_pi_session_leases_epoch CHECK (lease_epoch >= 1)
);

CREATE TABLE IF NOT EXISTS pi_extraction_outputs (
    operation_id TEXT NOT NULL,
    window_id TEXT NOT NULL,
    project TEXT NOT NULL,
    session_id_hash TEXT NOT NULL,
    lease_epoch BIGINT NOT NULL,
    output_json JSONB NOT NULL CHECK (jsonb_typeof(output_json) = 'object'),
    output_hash TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (operation_id, window_id),
    CONSTRAINT chk_pi_extraction_outputs_hash CHECK (output_hash ~ '^[0-9a-f]{64}$')
);

CREATE INDEX IF NOT EXISTS idx_pi_extraction_outputs_scope
    ON pi_extraction_outputs(project, session_id_hash);

CREATE TABLE IF NOT EXISTS pi_window_operations (
    project TEXT NOT NULL,
    window_id TEXT NOT NULL,
    operation_id TEXT NOT NULL,
    lease_epoch BIGINT NOT NULL,
    state TEXT NOT NULL DEFAULT 'committed',
    cursor_json JSONB NOT NULL,
    prefix_digest TEXT NOT NULL DEFAULT '',
    output_hash TEXT NOT NULL,
    receipt_json JSONB NOT NULL,
    committed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    promoted_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (project, window_id, operation_id),
    CONSTRAINT chk_pi_window_operations_state CHECK (state IN ('committed', 'superseded')),
    CONSTRAINT chk_pi_window_operations_hash CHECK (output_hash ~ '^[0-9a-f]{64}$')
);

CREATE INDEX IF NOT EXISTS idx_pi_window_operations_active
    ON pi_window_operations(project, window_id, state)
    WHERE state = 'committed';

CREATE TABLE IF NOT EXISTS pi_fact_supports (
    project TEXT NOT NULL,
    support_id TEXT NOT NULL,
    fact_id TEXT NOT NULL,
    window_id TEXT NOT NULL,
    operation_id TEXT NOT NULL,
    lease_epoch BIGINT NOT NULL,
    evidence_json JSONB NOT NULL,
    disputed_at TIMESTAMPTZ,
    dispute_reason_code TEXT,
    dispute_correction_id TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (project, support_id)
);

CREATE INDEX IF NOT EXISTS idx_pi_fact_supports_fact
    ON pi_fact_supports(project, fact_id)
    WHERE disputed_at IS NULL;
