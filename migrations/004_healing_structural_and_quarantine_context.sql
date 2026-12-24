-- PostgreSQL 16+ additive migration for structural healing origin and quarantine crawl context.

ALTER TABLE selector_versions
    DROP CONSTRAINT IF EXISTS selector_versions_created_by_check;

ALTER TABLE selector_versions
    ADD CONSTRAINT selector_versions_created_by_check
    CHECK (
        created_by IN (
            'git_seed',
            'human',
            'self_heal_memory',
            'self_heal_llm',
            'self_heal_structural'
        )
    );

ALTER TABLE quarantined_batches
    ADD COLUMN IF NOT EXISTS crawl_stage TEXT NOT NULL DEFAULT 'single';

ALTER TABLE quarantined_batches
    ADD COLUMN IF NOT EXISTS rendered_by_browser BOOLEAN NOT NULL DEFAULT FALSE;
