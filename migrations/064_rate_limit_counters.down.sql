-- 064_rate_limit_counters.down.sql
-- Drops the table: it holds only the current one-minute windows of the
-- sign-in rate limits, which a binary before 064 never reads.
-- rollback: lossless
DROP TABLE IF EXISTS rate_limit_counters;
