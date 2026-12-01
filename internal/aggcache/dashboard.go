package aggcache

import (
	"context"
	"strconv"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
)

// DashboardReader is what the home dashboard reads (api.DashboardStatsReader).
type DashboardReader interface {
	DagStats(ctx context.Context, tenant string) (domain.DagStats, error)
	HistoricalMetrics(ctx context.Context, tenant string, since, until time.Time) (domain.HistoricalMetrics, error)
}

// Dashboard serves a DashboardReader's aggregates through a Cache. Keys carry
// the tenant last, so no tenant name can make one key collide with another
// kind's.
type Dashboard struct {
	inner DashboardReader
	cache *Cache
}

// NewDashboard wraps inner with cache. A nil cache, or a TTL of 0, reads
// through.
func NewDashboard(inner DashboardReader, cache *Cache) *Dashboard {
	return &Dashboard{inner: inner, cache: cache}
}

// DagStats returns the dashboard's DAG counters, at most one TTL old.
func (d *Dashboard) DagStats(ctx context.Context, tenant string) (domain.DagStats, error) {
	return Load(ctx, d.cache, "dag_stats", "dag_stats:"+tenant, func(ctx context.Context) (domain.DagStats, error) {
		return d.inner.DagStats(ctx, tenant)
	})
}

// HistoricalMetrics returns the run and task instance counts of the window.
// The UI sends a window that ends now and starts a fixed span before, so its
// bounds differ on every poll: they are truncated to the TTL, which lets the
// polls of one TTL share a key, and moves each bound back by less than the
// TTL, the staleness the cache allows anyway.
func (d *Dashboard) HistoricalMetrics(ctx context.Context, tenant string, since, until time.Time) (domain.HistoricalMetrics, error) {
	if ttl := d.cache.TTL(); ttl > 0 {
		since, until = since.Truncate(ttl), until.Truncate(ttl)
	}
	key := "historical:" + strconv.FormatInt(since.UnixNano(), 10) + ":" + strconv.FormatInt(until.UnixNano(), 10) + ":" + tenant
	return Load(ctx, d.cache, "historical_metrics", key, func(ctx context.Context) (domain.HistoricalMetrics, error) {
		return d.inner.HistoricalMetrics(ctx, tenant, since, until)
	})
}
