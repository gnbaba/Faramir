-- SQLite 3.35+ additive schema for flexible field extraction (Phase 2.2).

ALTER TABLE mentions ADD COLUMN schema_preset TEXT NOT NULL DEFAULT 'mention';
ALTER TABLE mentions ADD COLUMN extra_fields TEXT NOT NULL DEFAULT '{}';
