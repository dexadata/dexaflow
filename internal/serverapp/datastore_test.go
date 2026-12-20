package serverapp

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/aggcache"
	"github.com/dexadata/dexaflow/internal/config"
	"github.com/dexadata/dexaflow/internal/logs"
	"github.com/dexadata/dexaflow/internal/storage"
	"github.com/dexadata/dexaflow/internal/xcom"
)

// TestSelectDatastoreEmbeddedWhenNoRedis pins the switch that broke the embedded
// edition: with no Redis URL configured, selectDatastore must pick the embedded
// backends (Postgres XCom + in-process tailer) and dial no Redis — not fall into
// the Redis branch (which a non-empty default redis.url once forced, crashing the
// server on a refused localhost:6379 dial). Guards ADR 0026.
func TestSelectDatastoreEmbeddedWhenNoRedis(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel() // stops the XCom sweep goroutine

	cfg := &config.ServerConfig{} // zero value: Redis.URL == ""
	pg := &storage.Postgres{}     // nil pool; the embedded path does not dial it here

	// Lite path takes the embedded branch BEFORE touching metrics, so a nil
	// Metrics is safe here (and lets the test avoid registering Prometheus).
	backend, tailer, redisHealth, cleanup, err := selectDatastore(ctx, cfg, pg, nil, slog.Default(), nil)
	if err != nil {
		t.Fatalf("selectDatastore: %v", err)
	}
	defer cleanup()

	if redisHealth != nil {
		t.Error("embedded mode must register no Redis health check")
	}
	if _, ok := backend.(*xcom.PostgresBackend); !ok {
		t.Errorf("embedded backend = %T, want *xcom.PostgresBackend", backend)
	}
	if _, ok := tailer.(*logs.MemoryTailer); !ok {
		t.Errorf("embedded tailer = %T, want *logs.MemoryTailer", tailer)
	}
}

// optionBackend stands for an XCom backend passed as an option.
type optionBackend struct{ xcom.Backend }

// TestSelectDatastoreUsesTheOptionBackend pins ADR 0099 §3 for XCom: a backend
// passed as an option replaces the embedded Postgres store, and the tailer is
// still chosen by the Redis setting.
func TestSelectDatastoreUsesTheOptionBackend(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	custom := &optionBackend{}
	backend, tailer, redisHealth, cleanup, err := selectDatastore(ctx, &config.ServerConfig{}, &storage.Postgres{}, custom, slog.Default(), nil)
	if err != nil {
		t.Fatalf("selectDatastore: %v", err)
	}
	defer cleanup()
	if backend != custom {
		t.Errorf("backend = %T, want the option's backend", backend)
	}
	if _, ok := tailer.(*logs.MemoryTailer); !ok {
		t.Errorf("tailer = %T, want the in-process tailer with no Redis", tailer)
	}
	if redisHealth != nil {
		t.Error("no Redis is configured, so no Redis health check")
	}
}

// TestAggregateStoreFollowsTheDatastore pins that the Postgres datastore keeps
// the dashboard cache in process even with Redis still configured for the XCom
// read fallback, so nothing but those reads uses Redis (ADR 0117).
func TestAggregateStoreFollowsTheDatastore(t *testing.T) {
	cfg := &config.ServerConfig{Datastore: config.DatastorePostgres}
	cfg.Redis.URL = "redis://127.0.0.1:1/0"
	cfg.UI.DashboardCacheTTL = time.Second
	store, closeStore := aggregateStore(cfg, slog.Default())
	defer closeStore()
	if _, ok := store.(*aggcache.MemoryStore); !ok {
		t.Errorf("datastore postgres: store = %T, want the in-process store", store)
	}

	cfg.Datastore = ""
	store, closeStore = aggregateStore(cfg, slog.Default())
	defer closeStore()
	if _, ok := store.(*aggcache.RedisStore); !ok {
		t.Errorf("redis configured, datastore unset: store = %T, want the Redis store", store)
	}
}
