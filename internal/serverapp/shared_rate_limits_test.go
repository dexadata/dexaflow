package serverapp

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"github.com/dexadata/dexaflow/internal/config"
	"github.com/dexadata/dexaflow/internal/storage"
)

// TestSharedRateLimitsFollowsTheDatastore: with Redis as the datastore the
// sign-in limits share a Redis counter across replicas (#2357); a cluster
// install without Redis shares them through Postgres (ADR 0117, #2734); Lite
// keeps them in process.
func TestSharedRateLimitsFollowsTheDatastore(t *testing.T) {
	cluster := &config.ServerConfig{}
	cluster.UI.Edition = config.EditionCluster
	pro := &config.ServerConfig{}
	pro.UI.Edition = config.EditionProAlias
	lite := &config.ServerConfig{}
	lite.UI.Edition = config.EditionLite

	pool, err := pgxpool.New(context.Background(), "postgres://nobody@127.0.0.1:1/none")
	if err != nil {
		t.Fatalf("pgxpool.New: %v", err)
	}
	t.Cleanup(pool.Close)
	pg := &storage.Postgres{Pool: pool}

	if got := sharedRateLimits(lite, nil, pg); got != nil {
		t.Errorf("Lite without Redis = %T, want nil", got)
	}
	for name, cfg := range map[string]*config.ServerConfig{"cluster": cluster, "pro": pro} {
		if _, ok := sharedRateLimits(cfg, nil, pg).(*storage.PostgresRateCounter); !ok {
			t.Errorf("%s without Redis: the limits are not shared through a PostgresRateCounter", name)
		}
		if got := sharedRateLimits(cfg, nil, nil); got != nil {
			t.Errorf("%s without a database = %T, want nil", name, got)
		}
	}
	client := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1"})
	t.Cleanup(func() { _ = client.Close() })
	for _, cfg := range []*config.ServerConfig{cluster, lite} {
		if _, ok := sharedRateLimits(cfg, &storage.Redis{Client: client}, pg).(*storage.RedisRateCounter); !ok {
			t.Errorf("%s with Redis: the limits are not shared through a RedisRateCounter", cfg.UI.Edition)
		}
	}
}
