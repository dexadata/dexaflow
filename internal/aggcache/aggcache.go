// Package aggcache shares the dashboard's aggregates across requests and API
// replicas for a few seconds (#2359). Every open UI tab polls them, and on a
// large install one of them is the slowest read the API makes, on the same
// primary the scheduler uses. Within a replica, concurrent requests for one key
// share a single query (singleflight); across replicas, a value stays in a
// Store (Redis in the cluster edition, process memory in Lite) for the TTL. A
// Store that fails is skipped: the aggregate is read from the database.
//
// Only read-only aggregates go through it, never the state of one run or task
// that a user acts on.
package aggcache

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"golang.org/x/sync/singleflight"
)

// Store keeps encoded values for a TTL. Get reports ok false for a key that is
// absent or expired.
type Store interface {
	Get(ctx context.Context, key string) (val []byte, ok bool, err error)
	Set(ctx context.Context, key string, val []byte, ttl time.Duration) error
}

// Recorder counts what the cache served.
type Recorder interface {
	// RecordAggregateCache counts one lookup of kind; result is "hit" (from the
	// store), "shared" (another request's query), "miss" (a query of its own)
	// or "error" (the store failed and the database answered).
	RecordAggregateCache(kind, result string)
}

// Cache is a TTL cache in front of aggregate reads. A nil Cache, or one with a
// TTL of 0, reads through.
type Cache struct {
	store  Store
	ttl    time.Duration
	group  singleflight.Group
	logger *slog.Logger
	rec    Recorder
}

// storeTimeout bounds one Store call, so a slow Redis costs a request at most
// this before the database answers.
const storeTimeout = 250 * time.Millisecond

// New builds a Cache over store with the given TTL. logger and rec may be nil.
func New(store Store, ttl time.Duration, logger *slog.Logger, rec Recorder) *Cache {
	if logger == nil {
		logger = slog.Default()
	}
	return &Cache{store: store, ttl: ttl, logger: logger, rec: rec}
}

// TTL is how long a value is served; 0 when the cache reads through.
func (c *Cache) TTL() time.Duration {
	if c == nil {
		return 0
	}
	return c.ttl
}

func (c *Cache) record(kind, result string) {
	if c.rec != nil {
		c.rec.RecordAggregateCache(kind, result)
	}
}

// Load returns the value cached under key, or loads it, caches it and returns
// it. kind names the aggregate for metrics and logs. The load runs once per
// key per replica however many requests wait on it, on a context that is not
// canceled when the request that started it goes away, since the others still
// want its answer.
func Load[T any](ctx context.Context, c *Cache, kind, key string, load func(context.Context) (T, error)) (T, error) {
	if c == nil || c.ttl <= 0 || c.store == nil {
		return load(ctx)
	}
	if v, ok := c.get(ctx, kind, key); ok {
		var out T
		if err := json.Unmarshal(v, &out); err == nil {
			c.record(kind, "hit")
			return out, nil
		}
	}
	ran := false // this request's own query, not another's it waited on
	res, err, _ := c.group.Do(key, func() (any, error) {
		ran = true
		lctx := context.WithoutCancel(ctx)
		val, lerr := load(lctx)
		if lerr != nil {
			return val, lerr
		}
		if enc, merr := json.Marshal(val); merr == nil {
			sctx, cancel := context.WithTimeout(lctx, storeTimeout)
			if serr := c.store.Set(sctx, key, enc, c.ttl); serr != nil {
				c.logger.Warn("aggregate cache: storing a value failed", "kind", kind, "error", serr)
			}
			cancel()
		}
		return val, nil
	})
	if ran {
		c.record(kind, "miss")
	} else {
		c.record(kind, "shared")
	}
	if err != nil {
		var zero T
		return zero, err
	}
	out, ok := res.(T)
	if !ok {
		var zero T
		return zero, fmt.Errorf("aggregate cache: %s loaded %T", kind, res)
	}
	return out, nil
}

// get reads key from the store, failing open.
func (c *Cache) get(ctx context.Context, kind, key string) ([]byte, bool) {
	gctx, cancel := context.WithTimeout(ctx, storeTimeout)
	defer cancel()
	v, ok, err := c.store.Get(gctx, key)
	if err != nil {
		c.record(kind, "error")
		c.logger.Debug("aggregate cache: reading a value failed; reading the database", "kind", kind, "error", err)
		return nil, false
	}
	return v, ok
}
