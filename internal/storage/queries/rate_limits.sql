-- name: IncrRateLimitCounter :one
-- Counts one event of key and returns the count. A row whose window ended
-- (expires_at passed and the sweep has not removed it yet) starts again
-- from one.
INSERT INTO rate_limit_counters (key, count, expires_at)
VALUES (@key, 1, now() + make_interval(secs => @ttl_seconds::float8))
ON CONFLICT (key) DO UPDATE SET
    count = CASE WHEN rate_limit_counters.expires_at <= now() THEN 1 ELSE rate_limit_counters.count + 1 END,
    expires_at = CASE WHEN rate_limit_counters.expires_at <= now() THEN EXCLUDED.expires_at ELSE rate_limit_counters.expires_at END
RETURNING count;

-- name: GetRateLimitCounter :one
-- Returns the count of key, 0 when it has none or its window ended.
SELECT COALESCE((SELECT count FROM rate_limit_counters WHERE key = @key AND expires_at > now()), 0)::bigint AS count;

-- name: DecrRateLimitCounter :exec
-- Gives one event of key back, never below zero.
UPDATE rate_limit_counters SET count = count - 1
WHERE key = @key AND count > 0 AND expires_at > now();

-- name: SweepRateLimitCounters :execrows
-- Removes the rows whose window ended.
DELETE FROM rate_limit_counters WHERE expires_at <= now();
