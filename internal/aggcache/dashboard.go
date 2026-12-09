package aggcache

import (
	"context"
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
	now   func() time.Time
}

// NewDashboard wraps inner with cache. A nil cache, or a TTL of 0, reads
// through.
func NewDashboard(inner DashboardReader, cache *Cache) *Dashboard {
	return &Dashboard{inner: inner, cache: cache, now: time.Now}
}

// DagStats returns the dashboard's DAG counters, at most one TTL old.
func (d *Dashboard) DagStats(ctx context.Context, tenant string) (domain.DagStats, error) {
	return Load(ctx, d.cache, "dag_stats", "dag_stats:"+tenant, func(ctx context.Context) (domain.DagStats, error) {
		return d.inner.DagStats(ctx, tenant)
	})
}

// HistoricalMetrics returns the run and task instance counts of the window.
// The UI asks for a window that ends now and starts a fixed span before, so
// its bounds differ on every poll. Such a window, one that ends within a TTL
// of now, has both bounds truncated to the TTL: the polls of one TTL share a
// key, and each bound moves back by less than the TTL, the staleness the cache
// allows anyway. A window that ends earlier is keyed and read as asked.
func (d *Dashboard) HistoricalMetrics(ctx context.Context, tenant string, since, until time.Time) (domain.HistoricalMetrics, error) {
	if ttl := d.cache.TTL(); ttl > 0 && until.After(d.now().Add(-ttl)) {
		since, until = since.Truncate(ttl), until.Truncate(ttl)
	}
	key := "historical:" + since.UTC().Format(time.RFC3339Nano) + "|" + until.UTC().Format(time.RFC3339Nano) + ":" + tenant
	return Load(ctx, d.cache, "historical_metrics", key, func(ctx context.Context) (domain.HistoricalMetrics, error) {
		return d.inner.HistoricalMetrics(ctx, tenant, since, until)
	})
}
