// Package aggcache shares the dashboard's aggregates across requests and API
// replicas for a few seconds (#2359). Every open UI tab polls them, and on a
// large install one of them is the slowest read the API makes, on the same
// primary the scheduler uses. Within a replica, concurrent requests for one key
// share a single query (singleflight); across replicas, a value stays in a
// Store (Redis in the cluster edition, process memory in Lite) for the TTL. A
// Store that fails is skipped: the aggregate is read from the database.
//
// Only reads that tolerate being a TTL old go through it: the dashboard's
// aggregates, and the grid's task summaries (#2737), which a browser that just
// wrote reads past the cache so it sees its own change.
package aggcache

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync/atomic"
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
	// or "error" (the store could not be read and the database answered).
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
// this before the database answers. It holds only with a client that honors
// context deadlines (storage.NewCacheRedisClient).
const storeTimeout = 250 * time.Millisecond

// loadTimeout bounds the shared database read, which runs on a context of its
// own: no request's cancellation stops it, so this is what does.
const loadTimeout = 30 * time.Second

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
// want its answer, and is bounded by loadTimeout. Each waiter still returns as
// soon as its own context ends.
func Load[T any](ctx context.Context, c *Cache, kind, key string, load func(context.Context) (T, error)) (T, error) {
	var zero T
	if c == nil || c.ttl <= 0 || c.store == nil {
		return load(ctx)
	}
	v, ok, gerr := c.get(ctx, kind, key)
	if ok {
		var out T
		if err := json.Unmarshal(v, &out); err == nil {
			c.record(kind, "hit")
			return out, nil
		}
		c.logger.Debug("aggregate cache: a stored value does not decode; reading the database", "kind", kind)
	}
	var ran atomic.Bool // this request's own query, not another's it waited on
	ch := c.group.DoChan(key, func() (any, error) {
		ran.Store(true)
		lctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), loadTimeout)
		defer cancel()
		return load(lctx)
	})
	var res singleflight.Result
	select {
	case res = <-ch:
	case <-ctx.Done():
		return zero, ctx.Err()
	}
	switch {
	case gerr:
		c.record(kind, "error")
	case ran.Load():
		c.record(kind, "miss")
	default:
		c.record(kind, "shared")
	}
	if res.Err != nil {
		return zero, res.Err
	}
	out, ok := res.Val.(T)
	if !ok {
		return zero, fmt.Errorf("aggregate cache: %s loaded %T", kind, res.Val)
	}
	if ran.Load() {
		// The request that ran the read stores it, after every waiter has its
		// answer, so a slow store delays only this one request.
		if enc, merr := json.Marshal(out); merr == nil {
			c.set(context.WithoutCancel(ctx), kind, key, enc)
		}
	}
	return out, nil
}

// set stores an encoded value, failing open.
func (c *Cache) set(ctx context.Context, kind, key string, enc []byte) {
	sctx, cancel := context.WithTimeout(ctx, storeTimeout)
	defer cancel()
	if err := c.store.Set(sctx, key, enc, c.ttl); err != nil {
		c.logger.Debug("aggregate cache: storing a value failed", "kind", kind, "error", err)
	}
}

// get reads key from the store, failing open: failed reports a store error.
func (c *Cache) get(ctx context.Context, kind, key string) (val []byte, ok, failed bool) {
	gctx, cancel := context.WithTimeout(ctx, storeTimeout)
	defer cancel()
	v, ok, err := c.store.Get(gctx, key)
	if err != nil {
		c.logger.Debug("aggregate cache: reading a value failed; reading the database", "kind", kind, "error", err)
		return nil, false, true
	}
	return v, ok, false
}
