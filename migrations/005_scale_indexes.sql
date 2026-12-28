-- PostgreSQL 16+ additive scale indexes for mentions and change_events (v0.6.0).

CREATE INDEX IF NOT EXISTS idx_mentions_published_id
    ON mentions (published_at DESC NULLS LAST, id DESC);

CREATE INDEX IF NOT EXISTS idx_mentions_source_published_id
    ON mentions (source_id, published_at DESC NULLS LAST, id DESC);

CREATE INDEX IF NOT EXISTS idx_mentions_schema_preset
    ON mentions (schema_preset, published_at DESC NULLS LAST, id DESC);

CREATE INDEX IF NOT EXISTS idx_change_events_detected_id
    ON change_events (detected_at DESC, event_id DESC);
