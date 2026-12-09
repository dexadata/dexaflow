//go:build integration

package aggcache

import (
	"context"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/dexadata/dexaflow/internal/domain"
)

// Two replicas sharing one Redis answer a dashboard poll with one query
// between them while the value is fresh (#2359).
func TestRedisStoreSharesAcrossReplicas(t *testing.T) {
	url := os.Getenv("REDIS_URL")
	if url == "" {
		t.Skip("REDIS_URL must point at a Redis for integration tests")
	}
	opts, err := redis.ParseURL(url)
	if err != nil {
		t.Fatal(err)
	}
	client := redis.NewClient(opts)
	t.Cleanup(func() { _ = client.Close() })
	tenant := "itest-" + time.Now().Format("150405.000000000")
	t.Cleanup(func() { client.Del(context.Background(), keyPrefix+"dag_stats:"+tenant) })

	var queries atomic.Int32
	load := func(context.Context) (domain.DagStats, error) {
		queries.Add(1)
		return domain.DagStats{Active: 3}, nil
	}
	replicaA := New(NewRedisStore(client), time.Minute, nil, nil)
	replicaB := New(NewRedisStore(client), time.Minute, nil, nil)
	for _, c := range []*Cache{replicaA, replicaB, replicaA, replicaB} {
		s, err := Load(context.Background(), c, "dag_stats", "dag_stats:"+tenant, load)
		if err != nil || s.Active != 3 {
			t.Fatalf("Load = %+v, %v", s, err)
		}
	}
	if n := queries.Load(); n != 1 {
		t.Errorf("%d queries across two replicas, want 1", n)
	}
	ttl, err := client.PTTL(context.Background(), keyPrefix+"dag_stats:"+tenant).Result()
	if err != nil || ttl <= 0 || ttl > time.Minute {
		t.Errorf("stored value TTL = %s, %v; want it set", ttl, err)
	}
}
