-- 064_rate_limit_counters.up.sql
-- The sign-in rate limit counters the API replicas share when Redis is not
-- configured (ADR 0117, #2734): one row per scope, key and window (stored as
-- the SHA-256 of the limiter key, which may hold a NUL byte), one upsert
-- per counted attempt. UNLOGGED, so a counted attempt writes no WAL and a
-- crash empties the table, which restarts the current window as a Redis flush
-- does. Rows whose window ended are swept by the API.
CREATE UNLOGGED TABLE IF NOT EXISTS rate_limit_counters (
    key        TEXT        PRIMARY KEY,
    count      BIGINT      NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_rate_limit_counters_expires_at ON rate_limit_counters (expires_at);
