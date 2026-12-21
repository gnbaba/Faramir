-- SQLite 3.35+ additive schema for structured field-level change detection (v0.3a).

CREATE TABLE IF NOT EXISTS change_events (
    event_id TEXT PRIMARY KEY,
    source_id TEXT NOT NULL,
    external_id TEXT NOT NULL,
    canonical_url TEXT NOT NULL,
    title TEXT,
    event_type TEXT NOT NULL CHECK (event_type IN ('added', 'changed', 'removed')),
    field_name TEXT,
    old_value TEXT,
    new_value TEXT,
    delta_pct REAL,
    run_id TEXT REFERENCES scrape_runs (run_id) ON DELETE SET NULL,
    detected_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_change_events_source_detected
    ON change_events (source_id, detected_at DESC, event_id DESC);

CREATE INDEX IF NOT EXISTS idx_change_events_run_id
    ON change_events (run_id);

CREATE INDEX IF NOT EXISTS idx_change_events_type_detected
    ON change_events (event_type, detected_at DESC, event_id DESC);

CREATE INDEX IF NOT EXISTS idx_change_events_item
    ON change_events (source_id, external_id, detected_at DESC);

CREATE TABLE IF NOT EXISTS mention_presence_state (
    source_id TEXT NOT NULL,
    external_id TEXT NOT NULL,
    canonical_url TEXT NOT NULL,
    title TEXT,
    missing_streak INTEGER NOT NULL DEFAULT 0 CHECK (missing_streak >= 0),
    is_removed INTEGER NOT NULL DEFAULT 0 CHECK (is_removed IN (0, 1)),
    last_seen_at TEXT NOT NULL,
    PRIMARY KEY (source_id, external_id)
);

CREATE INDEX IF NOT EXISTS idx_presence_source_active
    ON mention_presence_state (source_id, is_removed);
