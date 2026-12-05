CREATE TABLE IF NOT EXISTS quota_samples (
    sample_hash TEXT PRIMARY KEY,
    received_at TEXT NOT NULL,
    toly_version TEXT NOT NULL,
    parser_revision INTEGER NOT NULL,
    provider TEXT NOT NULL,
    model TEXT NOT NULL,
    plan_kind TEXT NOT NULL,
    window_name TEXT NOT NULL,
    bucket TEXT NOT NULL,
    quota_delta_pct INTEGER NOT NULL,
    uncached_input INTEGER NOT NULL,
    cache_read INTEGER NOT NULL,
    cache_write INTEGER NOT NULL,
    output_tokens INTEGER NOT NULL,
    turns_delta INTEGER NOT NULL,
    peak_context_tokens INTEGER NOT NULL,
    cold_miss_turns INTEGER NOT NULL,
    compactions_in_interval INTEGER NOT NULL,
    single_model INTEGER NOT NULL DEFAULT 1
);

CREATE INDEX IF NOT EXISTS idx_quota_samples_model
    ON quota_samples (provider, model, window_name);
