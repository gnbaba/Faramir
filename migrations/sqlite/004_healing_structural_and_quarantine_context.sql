-- SQLite 3.35+ additive migration for structural healing origin and quarantine crawl context.

CREATE TABLE selector_versions_new (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    source_id TEXT NOT NULL,
    connector_type TEXT NOT NULL,
    version TEXT NOT NULL,
    tier INTEGER NOT NULL CHECK (tier IN (1, 2, 3)),
    spec_yaml TEXT NOT NULL,
    spec_hash TEXT NOT NULL,
    is_active INTEGER NOT NULL DEFAULT 0 CHECK (is_active IN (0, 1)),
    created_by TEXT NOT NULL DEFAULT 'git_seed'
        CHECK (
            created_by IN (
                'git_seed',
                'human',
                'self_heal_memory',
                'self_heal_llm',
                'self_heal_structural'
            )
        ),
    verified_at TEXT,
    created_at TEXT NOT NULL,
    CONSTRAINT uq_selector_versions_source_version UNIQUE (source_id, version),
    CONSTRAINT uq_selector_versions_source_hash UNIQUE (source_id, spec_hash)
);

INSERT INTO selector_versions_new (
    id,
    source_id,
    connector_type,
    version,
    tier,
    spec_yaml,
    spec_hash,
    is_active,
    created_by,
    verified_at,
    created_at
)
SELECT
    id,
    source_id,
    connector_type,
    version,
    tier,
    spec_yaml,
    spec_hash,
    is_active,
    created_by,
    verified_at,
    created_at
FROM selector_versions;

DROP TABLE selector_versions;

ALTER TABLE selector_versions_new RENAME TO selector_versions;

CREATE UNIQUE INDEX IF NOT EXISTS uq_selector_one_active_per_source
    ON selector_versions (source_id)
    WHERE is_active = 1;

ALTER TABLE quarantined_batches
    ADD COLUMN crawl_stage TEXT NOT NULL DEFAULT 'single';

ALTER TABLE quarantined_batches
    ADD COLUMN rendered_by_browser INTEGER NOT NULL DEFAULT 0
    CHECK (rendered_by_browser IN (0, 1));
