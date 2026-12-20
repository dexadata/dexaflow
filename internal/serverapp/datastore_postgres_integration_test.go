//go:build integration

package serverapp

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/dexadata/dexaflow/internal/config"
	"github.com/dexadata/dexaflow/internal/logs"
	"github.com/dexadata/dexaflow/internal/storage"
	"github.com/dexadata/dexaflow/internal/xcom"
)

// Against a real Postgres and Redis: datastore postgres with Redis still
// configured pushes XCom to Postgres only, reads a value pushed to Redis
// before the move, tails in process and keeps Redis out of readiness
// (ADR 0117).
func TestSelectDatastorePostgresMovesOffRedis(t *testing.T) {
	dbURL, redisURL := os.Getenv("DATABASE_URL"), os.Getenv("REDIS_URL")
	if dbURL == "" || redisURL == "" {
		t.Skip("DATABASE_URL and REDIS_URL must be set for the integration test")
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pg, err := storage.NewPostgres(ctx, storage.DatabaseOptions{URL: dbURL})
	if err != nil {
		t.Fatal(err)
	}
	defer pg.Close()
	opts, err := redis.ParseURL(redisURL)
	if err != nil {
		t.Fatal(err)
	}
	rc := redis.NewClient(opts)
	defer func() { _ = rc.Close() }()

	cfg := &config.ServerConfig{Datastore: config.DatastorePostgres}
	cfg.Redis.URL = redisURL
	backend, tailer, redisHealth, cleanup, err := selectDatastore(ctx, cfg, pg, nil, slog.Default(), nil)
	if err != nil {
		t.Fatalf("selectDatastore: %v", err)
	}
	defer cleanup()
	// The Postgres primary writes a value with its index row in one
	// transaction, and the fallback keeps that path.
	if _, ok := backend.(xcom.IndexedPusher); !ok {
		t.Fatalf("backend = %T, want the fallback backend keeping the indexed push", backend)
	}
	if _, ok := tailer.(*logs.MemoryTailer); !ok {
		t.Errorf("tailer = %T, want the in-process tailer", tailer)
	}
	if redisHealth != nil {
		t.Error("a Redis kept only for the XCom read fallback must not gate readiness")
	}

	// Keys carry the default tenant, as real keys carry a tenant that exists.
	var tenant string
	if err := pg.Pool.QueryRow(ctx, `SELECT id::text FROM tenants WHERE name = 'default'`).Scan(&tenant); err != nil {
		t.Fatalf("reading the default tenant: %v", err)
	}
	prefix := fmt.Sprintf("xcom:%s:dsmove%d", tenant, time.Now().UnixNano())
	old, fresh := prefix+":old", prefix+":new"
	previous := xcom.NewRedisBackend(rc)
	if err := previous.Push(ctx, old, xcom.Entry{Value: []byte(`1`), ContentType: "application/json", SizeBytes: 1}, time.Hour); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = backend.Delete(context.Background(), old); _ = backend.Delete(context.Background(), fresh) })

	if e, ferr := backend.Fetch(ctx, old); ferr != nil || string(e.Value) != "1" {
		t.Fatalf("a value pushed to Redis before the move: %q, %v", e.Value, ferr)
	}
	if err := backend.Push(ctx, fresh, xcom.Entry{Value: []byte(`2`), ContentType: "application/json", SizeBytes: 1}, time.Hour); err != nil {
		t.Fatal(err)
	}
	if _, ferr := previous.Fetch(ctx, fresh); !errors.Is(ferr, xcom.ErrNotFound) {
		t.Errorf("a new push reached Redis: %v", ferr)
	}
	if e, ferr := xcom.NewPostgresBackend(pg.Pool).Fetch(ctx, fresh); ferr != nil || string(e.Value) != "2" {
		t.Errorf("a new push must land in Postgres: %q, %v", e.Value, ferr)
	}
}
