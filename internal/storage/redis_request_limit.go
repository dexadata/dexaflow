package storage

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/dexadata/dexaflow/internal/reqlimit"
)

// requestLimitPrefix namespaces the request budgets (#2739) in Redis.
const requestLimitPrefix = "dexaflow:rl:"

// tokenBuckets spends one token from every bucket in KEYS, all or none, in
// one round trip. ARGV holds a rate per second and a burst per key. The time
// is Redis's own, so replicas with skewed clocks share one bucket (TIME before
// a write needs Redis 5 or later). It returns 1 and 0 when every bucket had a
// token, else 0, the milliseconds until all of them have one again, and the
// 1-based index of the first bucket that refused. Each key lives as long as
// its bucket takes to refill, at most a day, then it is full anyway.
var tokenBuckets = redis.NewScript(`
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local toks = {}
local wait = 0
local refused = 0
for i, key in ipairs(KEYS) do
  local rate = tonumber(ARGV[2 * i - 1])
  local burst = tonumber(ARGV[2 * i])
  local v = redis.call('HMGET', key, 'tok', 'ts')
  local tok = tonumber(v[1])
  local ts = tonumber(v[2])
  if tok == nil or ts == nil then
    tok = burst
    ts = now
  end
  tok = math.min(burst, tok + math.max(0, now - ts) * rate / 1000)
  toks[i] = tok
  if tok < 1 then
    if refused == 0 then refused = i end
    wait = math.max(wait, math.min(86400000, math.ceil((1 - tok) * 1000 / rate)))
  end
end
for i, key in ipairs(KEYS) do
  local rate = tonumber(ARGV[2 * i - 1])
  local burst = tonumber(ARGV[2 * i])
  local tok = toks[i]
  if refused == 0 then tok = tok - 1 end
  redis.call('HSET', key, 'tok', tostring(tok), 'ts', tostring(now))
  redis.call('PEXPIRE', key, math.min(86400000, math.ceil(burst * 1000 / rate) + 1000))
end
if refused == 0 then return {1, 0, 0} end
return {0, wait, refused}`)

// RedisRequestLimiter keeps the API's request budgets in Redis, so every
// replica and the HPA spend one budget per key. The keys of one request must
// share a hash slot on a Redis Cluster: the API names them by tenant in a
// hash tag.
type RedisRequestLimiter struct {
	client redis.UniversalClient
}

// NewRedisRequestLimiter builds the shared request limiter over client.
func NewRedisRequestLimiter(client redis.UniversalClient) *RedisRequestLimiter {
	return &RedisRequestLimiter{client: client}
}

// Allow spends one token from every check's bucket, all or none.
func (r *RedisRequestLimiter) Allow(ctx context.Context, checks []reqlimit.Check) (reqlimit.Decision, error) {
	keys := make([]string, 0, len(checks))
	args := make([]any, 0, 2*len(checks))
	on := make([]reqlimit.Check, 0, len(checks))
	for _, chk := range checks {
		if !chk.Budget.On() {
			continue
		}
		on = append(on, chk)
		keys = append(keys, requestLimitPrefix+chk.Key)
		args = append(args, strconv.FormatFloat(chk.Budget.Rate, 'f', -1, 64), max(chk.Budget.Burst, 1))
	}
	if len(on) == 0 {
		return reqlimit.Decision{Allowed: true}, nil
	}
	res, err := tokenBuckets.Run(ctx, r.client, keys, args...).Int64Slice()
	if err != nil {
		return reqlimit.Decision{}, fmt.Errorf("spending request budget: %w", err)
	}
	if len(res) != 3 || (res[0] == 0 && (res[2] < 1 || int(res[2]) > len(on))) {
		return reqlimit.Decision{}, fmt.Errorf("spending request budget: unexpected reply %v", res)
	}
	if res[0] == 1 {
		return reqlimit.Decision{Allowed: true}, nil
	}
	return reqlimit.Decision{RetryAfter: time.Duration(res[1]) * time.Millisecond, Refused: on[res[2]-1].Name}, nil
}
