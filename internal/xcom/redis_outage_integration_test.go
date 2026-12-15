//go:build integration

package xcom_test

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/dexadata/dexaflow/internal/faultproxy"
	"github.com/dexadata/dexaflow/internal/xcom"
)

// proxiedBackend is a Redis XCom backend whose client reaches the test Redis
// through a fault proxy, and a direct client to the same Redis.
func proxiedBackend(t *testing.T) (*xcom.RedisBackend, *faultproxy.Proxy, *redis.Client) {
	t.Helper()
	direct := testClient(t)
	url := os.Getenv("LEOFLOW_TEST_REDIS_URL")
	if url == "" {
		url = "redis://localhost:6379/0"
	}
	opts, err := redis.ParseURL(url)
	if err != nil {
		t.Fatal(err)
	}
	p, err := faultproxy.Start(opts.Addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })
	opts.Addr = p.Addr()
	// Short timeouts and no retries, so an operation during the fault fails
	// quickly instead of the test waiting on the client's defaults.
	opts.ReadTimeout, opts.WriteTimeout, opts.DialTimeout = 500*time.Millisecond, 500*time.Millisecond, 500*time.Millisecond
	opts.MaxRetries = -1
	c := redis.NewClient(opts)
	t.Cleanup(func() { _ = c.Close() })
	return xcom.NewRedisBackend(c), p, direct
}

func pushValue(ctx context.Context, b *xcom.RedisBackend, key, v string) error {
	return b.Push(ctx, key, xcom.Entry{Value: []byte(v), ContentType: "application/json", SizeBytes: len(v)}, time.Minute)
}

// waitFetch reads key until Redis answers, as the next consumer would after
// the outage, and returns its value.
func waitFetch(t *testing.T, b *xcom.RedisBackend, key string) string {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		e, err := b.Fetch(context.Background(), key)
		if err == nil {
			return string(e.Value)
		}
		if time.Now().After(deadline) {
			t.Fatalf("Fetch after the outage: %v", err)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// A value written before Redis became unavailable is read by the same client
// once Redis is back, with no restart of the control plane. During the outage
// reads and writes fail with an error, never with a value. Redis faults R1
// (restart with persistence) and R2 (failover behind the same endpoint) of
// test/e2e/redis-faults.sh found the same on a cluster; this keeps it in the
// integration suite of every pull request.
func TestRedisBackendRecoversAfterAnOutage(t *testing.T) {
	for name, fault := range map[string]func(*faultproxy.Proxy){
		"paused":  (*faultproxy.Proxy).Pause,
		"stopped": (*faultproxy.Proxy).Down,
	} {
		t.Run(name, func(t *testing.T) {
			b, p, direct := proxiedBackend(t)
			ctx := context.Background()
			key := "xcom:test:outage:" + name + ":return_value"
			t.Cleanup(func() { _ = direct.Del(ctx, key, key+":after").Err() })
			if err := pushValue(ctx, b, key, `{"rows":7}`); err != nil {
				t.Fatalf("Push before the outage: %v", err)
			}

			fault(p)
			if e, err := b.Fetch(ctx, key); err == nil {
				t.Fatalf("Fetch during the outage returned %q, want an error", e.Value)
			} else if errors.Is(err, xcom.ErrNotFound) {
				t.Fatalf("Fetch during the outage = ErrNotFound; an unreachable Redis must not read as a missing value")
			}
			if err := pushValue(ctx, b, key+":after", `1`); err == nil {
				t.Fatal("Push during the outage succeeded")
			}

			p.Resume()
			if got := waitFetch(t, b, key); got != `{"rows":7}` {
				t.Errorf("value after the outage = %s, want the one written before it", got)
			}
			if err := pushValue(ctx, b, key+":after", `1`); err != nil {
				t.Errorf("Push after the outage: %v", err)
			}
		})
	}
}
