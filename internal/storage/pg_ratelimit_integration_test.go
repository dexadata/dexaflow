//go:build integration

package storage_test

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/config"
	"github.com/dexadata/dexaflow/internal/storage"
)

// TestPostgresRateLimitAcrossReplicasIntegration: two limiters, as two API
// replicas behind one Service with no Redis, sharing one Postgres, allow the
// configured login limit between them; with Postgres unreachable each falls
// back to its own limit (ADR 0117, #2734). It is the test of #2357 run
// against the Postgres counter.
func TestPostgresRateLimitAcrossReplicasIntegration(t *testing.T) {
	pg := openPG(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	scope := fmt.Sprintf("login_it_%d", time.Now().UnixNano())
	counter := storage.NewPostgresRateCounter(pg.Pool)
	replicaA := auth.NewRateLimiter(5, time.Minute).Share(counter, scope)
	replicaB := auth.NewRateLimiter(5, time.Minute).Share(counter, scope)
	allowed := 0
	for i := 0; i < 12; i++ {
		limiter := replicaA
		if i%2 == 1 {
			limiter = replicaB
		}
		if limiter.Allow("203.0.113.7") {
			allowed++
		}
	}
	if allowed != 5 {
		t.Errorf("two replicas allowed %d failed logins, want the configured 5", allowed)
	}
	if !replicaB.Blocked("203.0.113.7") {
		t.Error("the address is not blocked on the other replica")
	}
	// The device code limiter joins tenant and user with a NUL byte, which a
	// Postgres text value cannot hold: such a key must count too, and a long
	// one as well.
	for _, key := range []string{"tenant\x00user", strings.Repeat("k", 4096)} {
		nulA := auth.NewRateLimiter(2, time.Minute).Share(counter, scope)
		nulB := auth.NewRateLimiter(2, time.Minute).Share(counter, scope)
		if !nulA.Allow(key) || !nulB.Allow(key) || nulA.Allow(key) {
			t.Errorf("a key of %d bytes was not shared: the third attempt across two replicas was allowed", len(key))
		}
		if n, gerr := counter.Get(ctx, scope+key); gerr != nil {
			t.Errorf("Get of a key of %d bytes: %v", len(key), gerr)
		} else if n != 0 {
			t.Errorf("Get of an unused key = %d, want 0", n)
		}
	}
	if n, gerr := counter.Get(ctx, "missing-key"); gerr != nil || n != 0 {
		t.Errorf("Get of an absent key = %d, %v; want 0, nil", n, gerr)
	}

	down, err := storage.NewPostgres(ctx, config.DatabaseSection{URL: "postgres://nobody:x@127.0.0.1:1/none?sslmode=disable&connect_timeout=1"})
	if err == nil {
		outA := auth.NewRateLimiter(2, time.Minute).Share(storage.NewPostgresRateCounter(down.Pool), scope)
		outB := auth.NewRateLimiter(2, time.Minute).Share(storage.NewPostgresRateCounter(down.Pool), scope)
		for _, l := range []*auth.RateLimiter{outA, outB} {
			if !l.Allow("198.51.100.9") || !l.Allow("198.51.100.9") {
				t.Fatal("with Postgres down, a replica refused events within its own limit")
			}
			if l.Allow("198.51.100.9") {
				t.Error("with Postgres down, a replica allowed more than its own limit")
			}
		}
		down.Close()
	}
}

// TestPostgresRateCounterConcurrentIncrIntegration: concurrent increments of
// one key from many connections are never lost, so N replicas racing on one
// address still count every attempt.
func TestPostgresRateCounterConcurrentIncrIntegration(t *testing.T) {
	pg := openPG(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	counter := storage.NewPostgresRateCounter(pg.Pool)
	key := fmt.Sprintf("rl:it:concurrent:%d", time.Now().UnixNano())

	const workers, each = 16, 25
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < each; i++ {
				if _, err := counter.Incr(ctx, key, time.Minute); err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("Incr: %v", err)
	}
	if n, err := counter.Get(ctx, key); err != nil || n != workers*each {
		t.Errorf("Get = %d, %v; want %d", n, err, workers*each)
	}
}

// TestPostgresRateCounterRefundAndExpiryIntegration: Decr never goes below
// zero, an expired key reads as zero and counts again from one, and the
// sweep removes expired rows.
func TestPostgresRateCounterRefundAndExpiryIntegration(t *testing.T) {
	pg := openPG(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	counter := storage.NewPostgresRateCounter(pg.Pool)
	key := fmt.Sprintf("rl:it:refund:%d", time.Now().UnixNano())

	if err := counter.Decr(ctx, key); err != nil {
		t.Fatalf("Decr of an absent key: %v", err)
	}
	if n, _ := counter.Get(ctx, key); n != 0 {
		t.Errorf("after Decr of an absent key Get = %d, want 0", n)
	}
	for i := 0; i < 2; i++ {
		if _, err := counter.Incr(ctx, key, time.Minute); err != nil {
			t.Fatalf("Incr: %v", err)
		}
	}
	for i := 0; i < 3; i++ {
		if err := counter.Decr(ctx, key); err != nil {
			t.Fatalf("Decr: %v", err)
		}
	}
	if n, _ := counter.Get(ctx, key); n != 0 {
		t.Errorf("after two Incr and three Decr Get = %d, want 0", n)
	}

	expired := key + ":expired"
	if _, err := counter.Incr(ctx, expired, time.Millisecond); err != nil {
		t.Fatalf("Incr: %v", err)
	}
	time.Sleep(20 * time.Millisecond)
	if n, _ := counter.Get(ctx, expired); n != 0 {
		t.Errorf("Get of an expired key = %d, want 0", n)
	}
	if n, err := counter.Incr(ctx, expired, time.Minute); err != nil || n != 1 {
		t.Errorf("Incr of an expired key = %d, %v; want 1, nil", n, err)
	}

	stale := key + ":stale"
	if _, err := counter.Incr(ctx, stale, time.Millisecond); err != nil {
		t.Fatalf("Incr: %v", err)
	}
	time.Sleep(20 * time.Millisecond)
	if _, err := counter.Sweep(ctx); err != nil {
		t.Fatalf("Sweep: %v", err)
	}
	var rows int
	if err := pg.Pool.QueryRow(ctx, `SELECT count(*) FROM rate_limit_counters WHERE key = encode(sha256(convert_to($1, 'UTF8')), 'hex')`, stale).Scan(&rows); err != nil {
		t.Fatalf("counting rows: %v", err)
	}
	if rows != 0 {
		t.Errorf("Sweep left %d expired rows of %s", rows, stale)
	}
	if n, _ := counter.Get(ctx, expired); n != 1 {
		t.Errorf("Sweep removed a live key: Get = %d, want 1", n)
	}
}
