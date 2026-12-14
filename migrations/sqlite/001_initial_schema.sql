-- SQLite 3.35+ initial schema for faramir (parity mirror of PostgreSQL 16 schema).

CREATE TABLE IF NOT EXISTS selector_versions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    source_id TEXT NOT NULL,
    connector_type TEXT NOT NULL,
    version TEXT NOT NULL,
    tier INTEGER NOT NULL CHECK (tier IN (1, 2, 3)),
    spec_yaml TEXT NOT NULL,
    spec_hash TEXT NOT NULL,
    is_active INTEGER NOT NULL DEFAULT 0 CHECK (is_active IN (0, 1)),
    created_by TEXT NOT NULL DEFAULT 'git_seed'
        CHECK (created_by IN ('git_seed', 'human', 'self_heal_memory', 'self_heal_llm')),
    verified_at TEXT,
    created_at TEXT NOT NULL,
    CONSTRAINT uq_selector_versions_source_version UNIQUE (source_id, version),
    CONSTRAINT uq_selector_versions_source_hash UNIQUE (source_id, spec_hash)
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_selector_one_active_per_source
    ON selector_versions (source_id)
    WHERE is_active = 1;

CREATE TABLE IF NOT EXISTS source_checkpoints (
    source_id TEXT PRIMARY KEY,
    cursor TEXT,
    last_published_at TEXT,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS scrape_runs (
    run_id TEXT PRIMARY KEY,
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
    started_at TEXT NOT NULL,
    finished_at TEXT,
    items_fetched INTEGER NOT NULL DEFAULT 0,
    items_upserted INTEGER NOT NULL DEFAULT 0,
    items_deduped INTEGER NOT NULL DEFAULT 0,
    items_dropped INTEGER NOT NULL DEFAULT 0,
    http_not_modified INTEGER NOT NULL DEFAULT 0,
    null_rates TEXT NOT NULL DEFAULT '{}',
    contract_passed INTEGER CHECK (contract_passed IS NULL OR contract_passed IN (0, 1)),
    error_message TEXT,
    run_meta TEXT NOT NULL DEFAULT '{}'
);

CREATE INDEX IF NOT EXISTS idx_scrape_runs_source_started
    ON scrape_runs (source_id, started_at DESC);

CREATE INDEX IF NOT EXISTS idx_scrape_runs_healthy_baseline
    ON scrape_runs (source_id, started_at DESC)
    WHERE status = 'succeeded';

CREATE TABLE IF NOT EXISTS mentions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    source_id TEXT NOT NULL,
    external_id TEXT NOT NULL,
    canonical_url TEXT NOT NULL,
    thread_id TEXT,
    author_handle TEXT,
    published_at TEXT,
    fetched_at TEXT NOT NULL,
    title TEXT,
    body TEXT NOT NULL,
    rating REAL,
    tags TEXT NOT NULL DEFAULT '[]',
    content_hash TEXT NOT NULL,
    simhash INTEGER NOT NULL,
    near_dup_cluster_id TEXT,
    selector_version TEXT NOT NULL,
    run_id TEXT REFERENCES scrape_runs (run_id) ON DELETE SET NULL,
    raw_meta TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    CONSTRAINT uq_mentions_source_external_id UNIQUE (source_id, external_id)
);

CREATE INDEX IF NOT EXISTS idx_mentions_canonical_url
    ON mentions (canonical_url);

CREATE INDEX IF NOT EXISTS idx_mentions_published_at
    ON mentions (published_at DESC);

CREATE INDEX IF NOT EXISTS idx_mentions_simhash_recent
    ON mentions (fetched_at DESC);

CREATE INDEX IF NOT EXISTS idx_mentions_near_dup_cluster
    ON mentions (near_dup_cluster_id)
    WHERE near_dup_cluster_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS quarantined_batches (
    batch_id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL REFERENCES scrape_runs (run_id) ON DELETE CASCADE,
    source_id TEXT NOT NULL,
    selector_version TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending_review'
        CHECK (status IN ('pending_review', 'healed', 'replayed', 'discarded')),
    item_count INTEGER NOT NULL,
    violations TEXT NOT NULL,
    sample_mentions TEXT NOT NULL,
    source_url TEXT,
    content_type TEXT,
    raw_payload TEXT CHECK (
        raw_payload IS NULL OR length(CAST(raw_payload AS BLOB)) <= 262144
    ),
    raw_payload_truncated INTEGER NOT NULL DEFAULT 0 CHECK (raw_payload_truncated IN (0, 1)),
    dom_snippet TEXT CHECK (
        dom_snippet IS NULL OR length(CAST(dom_snippet AS BLOB)) <= 16384
    ),
    created_at TEXT NOT NULL,
    resolved_at TEXT
);

CREATE INDEX IF NOT EXISTS idx_quarantined_batches_source_status_created
    ON quarantined_batches (source_id, status, created_at DESC);

CREATE TABLE IF NOT EXISTS http_cache_entries (
    url TEXT PRIMARY KEY,
    etag TEXT,
    last_modified TEXT,
    status_code INTEGER NOT NULL,
    updated_at TEXT NOT NULL
);
