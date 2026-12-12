-- PostgreSQL 16+ initial schema for faramir.

CREATE TABLE IF NOT EXISTS selector_versions (
    id BIGSERIAL PRIMARY KEY,
    source_id TEXT NOT NULL,
    connector_type TEXT NOT NULL,
    version TEXT NOT NULL,
    tier SMALLINT NOT NULL CHECK (tier IN (1, 2, 3)),
    spec_yaml TEXT NOT NULL,
    spec_hash CHAR(64) NOT NULL,
    is_active BOOLEAN NOT NULL DEFAULT FALSE,
    created_by TEXT NOT NULL DEFAULT 'git_seed'
        CHECK (created_by IN ('git_seed', 'human', 'self_heal_memory', 'self_heal_llm')),
    verified_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_selector_versions_source_version UNIQUE (source_id, version),
    CONSTRAINT uq_selector_versions_source_hash UNIQUE (source_id, spec_hash)
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_selector_one_active_per_source
    ON selector_versions (source_id)
    WHERE is_active = TRUE;

CREATE TABLE IF NOT EXISTS source_checkpoints (
    source_id TEXT PRIMARY KEY,
    cursor TEXT,
    last_published_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS scrape_runs (
    run_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    source_id TEXT NOT NULL,
    connector_type TEXT NOT NULL,
    selector_version TEXT NOT NULL,
    status TEXT NOT NULL CHECK (
        status IN (
            'running',
            'succeeded',
            'quarantined',
            'blocked_by_policy',
            'needs_paid_api',
            'failed'
        )
    ),
    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finished_at TIMESTAMPTZ,
    items_fetched INTEGER NOT NULL DEFAULT 0,
    items_upserted INTEGER NOT NULL DEFAULT 0,
    items_deduped INTEGER NOT NULL DEFAULT 0,
    items_dropped INTEGER NOT NULL DEFAULT 0,
    http_not_modified INTEGER NOT NULL DEFAULT 0,
    null_rates JSONB NOT NULL DEFAULT '{}'::jsonb,
    contract_passed BOOLEAN,
    error_message TEXT,
    run_meta JSONB NOT NULL DEFAULT '{}'::jsonb
);

CREATE INDEX IF NOT EXISTS idx_scrape_runs_source_started
    ON scrape_runs (source_id, started_at DESC);

CREATE INDEX IF NOT EXISTS idx_scrape_runs_healthy_baseline
    ON scrape_runs (source_id, started_at DESC)
    WHERE status = 'succeeded';

CREATE TABLE IF NOT EXISTS mentions (
    id BIGSERIAL PRIMARY KEY,
    source_id TEXT NOT NULL,
    external_id TEXT NOT NULL,
    canonical_url TEXT NOT NULL,
    thread_id TEXT,
    author_handle TEXT,
    published_at TIMESTAMPTZ,
    fetched_at TIMESTAMPTZ NOT NULL,
    title TEXT,
    body TEXT NOT NULL,
    rating NUMERIC(6, 2),
    tags TEXT[] NOT NULL DEFAULT '{}',
    content_hash CHAR(64) NOT NULL,
    simhash BIGINT NOT NULL,
    near_dup_cluster_id TEXT,
    selector_version TEXT NOT NULL,
    run_id UUID REFERENCES scrape_runs (run_id) ON DELETE SET NULL,
    raw_meta JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_mentions_source_external_id UNIQUE (source_id, external_id)
);

CREATE INDEX IF NOT EXISTS idx_mentions_canonical_url
    ON mentions (canonical_url);

CREATE INDEX IF NOT EXISTS idx_mentions_published_at
    ON mentions (published_at DESC);

CREATE INDEX IF NOT EXISTS idx_mentions_tags_gin
    ON mentions USING GIN (tags);

CREATE INDEX IF NOT EXISTS idx_mentions_simhash_recent
    ON mentions (fetched_at DESC)
    INCLUDE (simhash, content_hash, near_dup_cluster_id);

CREATE INDEX IF NOT EXISTS idx_mentions_near_dup_cluster
    ON mentions (near_dup_cluster_id)
    WHERE near_dup_cluster_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS quarantined_batches (
    batch_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    run_id UUID NOT NULL REFERENCES scrape_runs (run_id) ON DELETE CASCADE,
    source_id TEXT NOT NULL,
    selector_version TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending_review'
        CHECK (status IN ('pending_review', 'healed', 'replayed', 'discarded')),
    item_count INTEGER NOT NULL,
    violations JSONB NOT NULL,
    sample_mentions JSONB NOT NULL,
    source_url TEXT,
    content_type TEXT,
    raw_payload TEXT CHECK (raw_payload IS NULL OR octet_length(raw_payload) <= 262144),
    raw_payload_truncated BOOLEAN NOT NULL DEFAULT FALSE,
    dom_snippet TEXT CHECK (dom_snippet IS NULL OR octet_length(dom_snippet) <= 16384),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    resolved_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_quarantined_batches_source_status_created
    ON quarantined_batches (source_id, status, created_at DESC);

CREATE TABLE IF NOT EXISTS http_cache_entries (
    url TEXT PRIMARY KEY,
    etag TEXT,
    last_modified TEXT,
    status_code SMALLINT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
