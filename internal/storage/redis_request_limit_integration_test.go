//go:build integration

package storage_test

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/dexadata/dexaflow/internal/config"
	"github.com/dexadata/dexaflow/internal/reqlimit"
	"github.com/dexadata/dexaflow/internal/storage"
)

// TestRedisRequestLimitAcrossReplicasIntegration pins #2739: two replicas,
// each with its own client to one Redis, spend one tenant budget between
// them, another tenant is unaffected, and with Redis unreachable each
// replica enforces its own share.
func TestRedisRequestLimitAcrossReplicasIntegration(t *testing.T) {
	redisURL := os.Getenv("REDIS_URL")
	if redisURL == "" {
		t.Skip("REDIS_URL must be set for the integration test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	newReplica := func() *reqlimit.Fallback {
		rd, err := storage.NewRedis(ctx, config.RedisSection{URL: redisURL})
		if err != nil {
			t.Fatalf("NewRedis: %v", err)
		}
		t.Cleanup(func() { _ = rd.Close() })
		return reqlimit.NewFallback(storage.NewRedisRequestLimiter(rd.Client), reqlimit.NewLocal(2), func(err error) {
			t.Errorf("Redis failed during the shared part: %v", err)
		})
	}
	a, b := newReplica(), newReplica()
	tenant := fmt.Sprintf("{it%d}:t", time.Now().UnixNano())
	budget := reqlimit.Budget{Rate: 0.01, Burst: 6} // a token every 100 s: the burst is the budget here

	allowed := 0
	var lastRefusal reqlimit.Decision
	for i := range 12 {
		lim := a
		if i%2 == 1 {
			lim = b
		}
		d, err := lim.Allow(ctx, []reqlimit.Check{{Name: "per_tenant", Key: tenant, Budget: budget}})
		if err != nil {
			t.Fatal(err)
		}
		if d.Allowed {
			allowed++
		} else {
			lastRefusal = d
		}
	}
	if allowed != 6 {
		t.Errorf("two replicas allowed %d, want the shared burst of 6", allowed)
	}
	if lastRefusal.RetryAfter < 90*time.Second || lastRefusal.RetryAfter > 101*time.Second {
		t.Errorf("RetryAfter = %s, want about 100 s at 0.01/s", lastRefusal.RetryAfter)
	}
	if d, _ := a.Allow(ctx, []reqlimit.Check{{Key: tenant + "-other", Budget: budget}}); !d.Allowed {
		t.Error("another tenant was refused")
	}

	// The bucket expires once it would be full again.
	opts, _ := redis.ParseURL(redisURL)
	raw := redis.NewClient(opts)
	defer func() { _ = raw.Close() }()
	ttl, err := raw.PTTL(ctx, "dexaflow:rl:"+tenant).Result()
	if err != nil || ttl <= 0 || ttl > 601*time.Second {
		t.Errorf("bucket TTL = %s, %v; want at most the refill time plus a second", ttl, err)
	}
}

// TestRedisRequestLimitFallsBackToTheReplicaShareIntegration: with Redis
// unreachable, a replica of two allows half the burst, not unlimited.
func TestRedisRequestLimitFallsBackToTheReplicaShareIntegration(t *testing.T) {
	dead := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1", DialTimeout: 100 * time.Millisecond, MaxRetries: -1})
	defer func() { _ = dead.Close() }()
	var failures int
	lim := reqlimit.NewFallback(storage.NewRedisRequestLimiter(dead), reqlimit.NewLocal(2), func(error) { failures++ })
	allowed := 0
	for range 10 {
		d, err := lim.Allow(context.Background(), []reqlimit.Check{{Key: "{outage}:t", Budget: reqlimit.Budget{Rate: 0.01, Burst: 6}}})
		if err != nil {
			t.Fatal(err)
		}
		if d.Allowed {
			allowed++
		}
	}
	if allowed != 3 || failures != 1 {
		t.Errorf("allowed %d with %d failures, want 3 (half of 6) and one failure before the backoff", allowed, failures)
	}
}

// TestRedisRequestLimitAllOrNoneIntegration: a request one bucket refuses
// spends nothing from the others, in one round trip, and the refusal names
// the bucket and waits for the slowest one.
func TestRedisRequestLimitAllOrNoneIntegration(t *testing.T) {
	redisURL := os.Getenv("REDIS_URL")
	if redisURL == "" {
		t.Skip("REDIS_URL must be set for the integration test")
	}
	ctx := context.Background()
	rd, err := storage.NewRedis(ctx, config.RedisSection{URL: redisURL})
	if err != nil {
		t.Fatal(err)
	}
	defer rd.Close()
	lim := storage.NewRedisRequestLimiter(rd.Client)
	tag := fmt.Sprintf("{aon%d}", time.Now().UnixNano())
	tenant := reqlimit.Budget{Rate: 0.01, Burst: 4}
	token := reqlimit.Budget{Rate: 0.01, Burst: 1}
	req := func(cred string) reqlimit.Decision {
		d, err := lim.Allow(ctx, []reqlimit.Check{
			{Name: "per_tenant", Key: tag + ":t", Budget: tenant},
			{Name: "per_token", Key: tag + ":k:" + cred, Budget: token},
			{Name: "off", Key: tag + ":off", Budget: reqlimit.Budget{}},
		})
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	if !req("a").Allowed {
		t.Fatal("first request refused")
	}
	for range 5 {
		if d := req("a"); d.Allowed || d.Refused != "per_token" || d.RetryAfter < 90*time.Second {
			t.Fatalf("credential a over its budget: %+v", d)
		}
	}
	for _, cred := range []string{"b", "c", "d"} {
		if !req(cred).Allowed {
			t.Fatalf("credential %s refused: a's refusals spent the tenant's tokens", cred)
		}
	}
	if d := req("e"); d.Allowed || d.Refused != "per_tenant" {
		t.Errorf("after the tenant's burst: %+v, want refused by per_tenant", d)
	}
}

// TestRedisRequestLimitExtremeRateIntegration: a tiny rate keeps the script
// working (TTL and wait capped at a day) instead of failing every call.
func TestRedisRequestLimitExtremeRateIntegration(t *testing.T) {
	redisURL := os.Getenv("REDIS_URL")
	if redisURL == "" {
		t.Skip("REDIS_URL must be set for the integration test")
	}
	ctx := context.Background()
	rd, err := storage.NewRedis(ctx, config.RedisSection{URL: redisURL})
	if err != nil {
		t.Fatal(err)
	}
	defer rd.Close()
	lim := storage.NewRedisRequestLimiter(rd.Client)
	chk := []reqlimit.Check{{Name: "per_tenant", Key: fmt.Sprintf("{tiny%d}:t", time.Now().UnixNano()), Budget: reqlimit.Budget{Rate: 1e-18, Burst: 1}}}
	if d, err := lim.Allow(ctx, chk); err != nil || !d.Allowed {
		t.Fatalf("first call: %+v, %v", d, err)
	}
	d, err := lim.Allow(ctx, chk)
	if err != nil || d.Allowed || d.RetryAfter != 24*time.Hour {
		t.Fatalf("second call: %+v, %v; want refused with a one day wait", d, err)
	}
}
