package serverapp

import (
	"log/slog"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/aggcache"
	"github.com/dexadata/dexaflow/internal/config"
	"github.com/dexadata/dexaflow/internal/observability"
)

// TestGridSummaryCacheFollowsItsTTL pins ui.grid_cache_ttl (#2737): 0 reads
// through, and a positive TTL shares through the store.
func TestGridSummaryCacheFollowsItsTTL(t *testing.T) {
	tel := &observability.Telemetry{Logger: slog.Default()}
	cfg := &config.ServerConfig{}
	if c := gridSummaryCache(cfg, aggcache.NewMemoryStore(), tel); c != nil {
		t.Error("ui.grid_cache_ttl 0 must read through")
	}
	cfg.UI.GridCacheTTL = time.Second
	if c := gridSummaryCache(cfg, nil, tel); c != nil {
		t.Error("no store must read through")
	}
	if c := gridSummaryCache(cfg, aggcache.NewMemoryStore(), tel); c == nil {
		t.Error("a positive TTL with a store must share the summaries")
	}
}

// TestAggregateStoreServesTheGridCacheAlone pins that a Redis install with
// the dashboard cache off still shares the grid summaries through Redis.
func TestAggregateStoreServesTheGridCacheAlone(t *testing.T) {
	cfg := &config.ServerConfig{}
	cfg.Redis.URL = "redis://127.0.0.1:1/0"
	cfg.UI.GridCacheTTL = time.Second
	store, closeStore := aggregateStore(cfg, slog.Default())
	defer closeStore()
	if _, ok := store.(*aggcache.RedisStore); !ok {
		t.Errorf("store = %T, want the Redis store", store)
	}
}
