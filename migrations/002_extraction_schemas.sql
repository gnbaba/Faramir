-- PostgreSQL 16+ additive schema for flexible field extraction (Phase 2.2).

ALTER TABLE mentions ADD COLUMN IF NOT EXISTS schema_preset TEXT NOT NULL DEFAULT 'mention';
ALTER TABLE mentions ADD COLUMN IF NOT EXISTS extra_fields JSONB NOT NULL DEFAULT '{}'::jsonb;
