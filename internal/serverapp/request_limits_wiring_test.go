package serverapp

import (
	"log/slog"
	"testing"

	"github.com/dexadata/dexaflow/internal/config"
	"github.com/dexadata/dexaflow/internal/observability"
	"github.com/dexadata/dexaflow/internal/reqlimit"
	"github.com/dexadata/dexaflow/internal/storage"
)

// TestRequestLimiterFollowsTheDatastore pins #2739's wiring: no limiter when
// no budget is set, the replica's share without Redis, and Redis with the
// replica's share as fallback when Redis is the datastore.
func TestRequestLimiterFollowsTheDatastore(t *testing.T) {
	cfg := &config.ServerConfig{}
	if l := requestLimiter(cfg, nil, slog.Default()); l != nil {
		t.Errorf("no budget: limiter = %T, want none", l)
	}
	cfg.Server.RateLimit.PerTenant.Rate = 10
	if _, ok := requestLimiter(cfg, nil, slog.Default()).(*reqlimit.Local); !ok {
		t.Error("without Redis the limiter must be the replica's own")
	}
	if _, ok := requestLimiter(cfg, &storage.Redis{}, slog.Default()).(*reqlimit.Fallback); !ok {
		t.Error("with Redis the limiter must share through it, with the local fallback")
	}
	l := requestLimits(cfg, reqlimit.NewLocal(1), &observability.Telemetry{Logger: slog.Default()})
	if l.PerTenant != (reqlimit.Budget{Rate: 10, Burst: 10}) || l.Recorder != nil {
		t.Errorf("limits = %+v", l)
	}
}
