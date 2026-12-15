package storage

import (
	"context"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/dexadata/dexaflow/internal/storage/queries"
)

// rateSweepEvery is how often the Postgres counter removes the rows whose
// window ended. The sign-in windows are one minute long, so the table holds
// about two windows of keys at most.
const rateSweepEvery = time.Minute

// PostgresRateCounter is the auth.SharedCounter of the API replicas on
// Postgres, used when Redis is not configured (ADR 0117, #2734): one upsert
// per counted event on the UNLOGGED rate_limit_counters table, so every
// replica behind the Service spends the same budget. A crash empties the
// table, which restarts the current window, as a Redis flush does.
type PostgresRateCounter struct {
	q *queries.Queries
	// nextSweep is when Incr next removes expired rows, in Unix nanoseconds.
	nextSweep atomic.Int64
	now       func() time.Time
}

// NewPostgresRateCounter builds the shared rate limit counter over db, the
// server's pool.
func NewPostgresRateCounter(db queries.DBTX) *PostgresRateCounter {
	c := &PostgresRateCounter{q: queries.New(db), now: time.Now}
	c.nextSweep.Store(c.now().Add(rateSweepEvery).UnixNano())
	return c
}

// Incr counts one event of key and returns the count. key expires after ttl,
// which outlives the window the key names, since the key is created inside
// it. Once per rateSweepEvery, one call also removes the expired rows.
func (c *PostgresRateCounter) Incr(ctx context.Context, key string, ttl time.Duration) (int64, error) {
	n, err := c.q.IncrRateLimitCounter(ctx, queries.IncrRateLimitCounterParams{Key: key, TtlSeconds: ttl.Seconds()})
	if err != nil {
		return 0, fmt.Errorf("counting rate limit event: %w", err)
	}
	c.maybeSweep(ctx)
	return n, nil
}

// maybeSweep removes the expired rows when the sweep is due. Only the caller
// that moves nextSweep forward sweeps; a failed sweep is logged and retried
// at the next due time, since the count it returned is already right.
func (c *PostgresRateCounter) maybeSweep(ctx context.Context) {
	now := c.now()
	due := c.nextSweep.Load()
	if now.UnixNano() < due || !c.nextSweep.CompareAndSwap(due, now.Add(rateSweepEvery).UnixNano()) {
		return
	}
	if _, err := c.Sweep(ctx); err != nil {
		slog.Warn("sweeping expired rate limit counters", "error", err)
	}
}

// Get returns the count of key, 0 when it has none or its window ended.
func (c *PostgresRateCounter) Get(ctx context.Context, key string) (int64, error) {
	n, err := c.q.GetRateLimitCounter(ctx, key)
	if err != nil {
		return 0, fmt.Errorf("reading rate limit count: %w", err)
	}
	return n, nil
}

// Decr gives one event of key back, never below zero.
func (c *PostgresRateCounter) Decr(ctx context.Context, key string) error {
	if err := c.q.DecrRateLimitCounter(ctx, key); err != nil {
		return fmt.Errorf("refunding rate limit event: %w", err)
	}
	return nil
}

// Sweep removes the rows whose window ended and returns how many it removed.
func (c *PostgresRateCounter) Sweep(ctx context.Context) (int64, error) {
	n, err := c.q.SweepRateLimitCounters(ctx)
	if err != nil {
		return 0, fmt.Errorf("sweeping rate limit counters: %w", err)
	}
	return n, nil
}
