package aggcache

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
)

// countingReader counts the aggregate queries that reach it; block, when set,
// holds each query until it is closed, so concurrent callers pile up.
type countingReader struct {
	stats, historical atomic.Int32
	block             chan struct{}
	err               error
	lastSince         time.Time
	mu                sync.Mutex
}

func (r *countingReader) DagStats(context.Context, string) (domain.DagStats, error) {
	r.stats.Add(1)
	if r.block != nil {
		<-r.block
	}
	if r.err != nil {
		return domain.DagStats{}, r.err
	}
	return domain.DagStats{Active: 7, Failed: 1}, nil
}

func (r *countingReader) HistoricalMetrics(_ context.Context, _ string, since, _ time.Time) (domain.HistoricalMetrics, error) {
	r.historical.Add(1)
	r.mu.Lock()
	r.lastSince = since
	r.mu.Unlock()
	return domain.HistoricalMetrics{RunStates: map[string]int{"success": 3}}, nil
}

type failingStore struct{}

func (failingStore) Get(context.Context, string) (val []byte, ok bool, err error) {
	return nil, false, errors.New("redis down")
}

func (failingStore) Set(context.Context, string, []byte, time.Duration) error {
	return errors.New("redis down")
}

type countingRecorder struct {
	mu   sync.Mutex
	seen map[string]int
}

func (r *countingRecorder) RecordAggregateCache(kind, result string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.seen == nil {
		r.seen = map[string]int{}
	}
	r.seen[kind+"/"+result]++
}

// Fifty dashboards polling at once cost one query, and the polls after it
// within the TTL cost none.
func TestDashboardBurstCostsOneQuery(t *testing.T) {
	inner := &countingReader{block: make(chan struct{})}
	rec := &countingRecorder{}
	d := NewDashboard(inner, New(NewMemoryStore(), time.Minute, nil, rec))
	var wg sync.WaitGroup
	errs := make(chan error, 50)
	for range 50 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s, err := d.DagStats(context.Background(), "default")
			if err == nil && s.Active != 7 {
				err = errors.New("wrong stats")
			}
			errs <- err
		}()
	}
	deadline := time.Now().Add(5 * time.Second)
	for inner.stats.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	time.Sleep(20 * time.Millisecond) // let the others join the query in flight
	close(inner.block)
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	for range 10 {
		if _, err := d.DagStats(context.Background(), "default"); err != nil {
			t.Fatal(err)
		}
	}
	if n := inner.stats.Load(); n != 1 {
		t.Errorf("%d queries reached the database, want 1", n)
	}
	if rec.seen["dag_stats/hit"] != 10 || rec.seen["dag_stats/miss"] != 1 || rec.seen["dag_stats/shared"] != 49 {
		t.Errorf("recorded %v, want 10 hits, 1 miss and 49 shared", rec.seen)
	}
}

// Each tenant has its own value.
func TestDashboardKeysPerTenant(t *testing.T) {
	inner := &countingReader{}
	d := NewDashboard(inner, New(NewMemoryStore(), time.Minute, nil, nil))
	for _, tenant := range []string{"a", "b", "a"} {
		if _, err := d.DagStats(context.Background(), tenant); err != nil {
			t.Fatal(err)
		}
	}
	if n := inner.stats.Load(); n != 2 {
		t.Errorf("%d queries, want one per tenant", n)
	}
}

// A store that fails costs nothing but the cache: the database answers.
func TestDashboardFailsOpen(t *testing.T) {
	inner := &countingReader{}
	rec := &countingRecorder{}
	d := NewDashboard(inner, New(failingStore{}, time.Minute, nil, rec))
	for range 2 {
		s, err := d.DagStats(context.Background(), "default")
		if err != nil || s.Active != 7 {
			t.Fatalf("DagStats = %+v, %v", s, err)
		}
	}
	if inner.stats.Load() != 2 || rec.seen["dag_stats/error"] != 2 || len(rec.seen) != 1 {
		t.Errorf("queries %d, recorded %v; want the database to answer each", inner.stats.Load(), rec.seen)
	}
}

// A failed query is not cached.
func TestDashboardDoesNotCacheErrors(t *testing.T) {
	inner := &countingReader{err: errors.New("boom")}
	d := NewDashboard(inner, New(NewMemoryStore(), time.Minute, nil, nil))
	for range 2 {
		if _, err := d.DagStats(context.Background(), "default"); err == nil {
			t.Fatal("DagStats hid the database error")
		}
	}
	if n := inner.stats.Load(); n != 2 {
		t.Errorf("%d queries, want each failure retried", n)
	}
}

// With a TTL of 0 every request reads the database.
func TestDashboardTTLZeroReadsThrough(t *testing.T) {
	inner := &countingReader{}
	d := NewDashboard(inner, New(NewMemoryStore(), 0, nil, nil))
	for range 3 {
		if _, err := d.DagStats(context.Background(), "default"); err != nil {
			t.Fatal(err)
		}
	}
	if n := inner.stats.Load(); n != 3 {
		t.Errorf("%d queries, want 3", n)
	}
}

// The UI's window moves on every poll; polls within one TTL share a value,
// and the window bounds move back by less than the TTL.
func TestHistoricalWindowsShareAKeyWithinTheTTL(t *testing.T) {
	inner := &countingReader{}
	ttl := 2 * time.Second
	d := NewDashboard(inner, New(NewMemoryStore(), time.Minute, nil, nil))
	d.cache.ttl = ttl
	base := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	for _, ms := range []int{0, 300, 900, 1999} {
		now := base.Add(time.Duration(ms) * time.Millisecond)
		d.now = func() time.Time { return now }
		m, err := d.HistoricalMetrics(context.Background(), "default", now.Add(-24*time.Hour), now)
		if err != nil || m.RunStates["success"] != 3 {
			t.Fatalf("HistoricalMetrics = %+v, %v", m, err)
		}
	}
	if n := inner.historical.Load(); n != 1 {
		t.Errorf("%d queries for polls within one TTL, want 1", n)
	}
	if want := base.Add(-24 * time.Hour); !inner.lastSince.Equal(want) {
		t.Errorf("queried since %s, want it truncated to %s", inner.lastSince, want)
	}
	d.now = func() time.Time { return base.Add(2 * time.Second) }
	if _, err := d.HistoricalMetrics(context.Background(), "default", base.Add(-22*time.Hour), base.Add(2*time.Second)); err != nil {
		t.Fatal(err)
	}
	if n := inner.historical.Load(); n != 2 {
		t.Errorf("%d queries, want a new one for the next window", n)
	}
}

func TestMemoryStoreExpires(t *testing.T) {
	s := NewMemoryStore()
	now := time.Unix(1000, 0)
	s.now = func() time.Time { return now }
	if err := s.Set(context.Background(), "k", []byte("v"), time.Second); err != nil {
		t.Fatal(err)
	}
	if v, ok, _ := s.Get(context.Background(), "k"); !ok || string(v) != "v" {
		t.Fatalf("Get = %q, %v", v, ok)
	}
	now = now.Add(time.Second)
	if _, ok, _ := s.Get(context.Background(), "k"); ok {
		t.Error("an expired value was served")
	}
}

func TestMemoryStoreStaysBounded(t *testing.T) {
	s := NewMemoryStore()
	for i := range memoryMaxEntries + 10 {
		if err := s.Set(context.Background(), string(rune(i+1000)), []byte("v"), time.Hour); err != nil {
			t.Fatal(err)
		}
	}
	if n := len(s.entries); n > memoryMaxEntries {
		t.Errorf("%d entries, want at most %d", n, memoryMaxEntries)
	}
}

// A window that ended in the past is read as asked, not truncated.
func TestHistoricalPastWindowIsExact(t *testing.T) {
	inner := &countingReader{}
	d := NewDashboard(inner, New(NewMemoryStore(), 2*time.Second, nil, nil))
	since := time.Date(2026, 11, 30, 0, 0, 1, 0, time.UTC)
	if _, err := d.HistoricalMetrics(context.Background(), "default", since, since.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	if !inner.lastSince.Equal(since) {
		t.Errorf("queried since %s, want the exact %s", inner.lastSince, since)
	}
}

// A request that goes away stops waiting for the shared read, which still
// completes for the others.
func TestWaiterReturnsOnItsOwnCancellation(t *testing.T) {
	inner := &countingReader{block: make(chan struct{})}
	d := NewDashboard(inner, New(NewMemoryStore(), time.Minute, nil, nil))
	leader := make(chan error, 1)
	go func() {
		_, err := d.DagStats(context.Background(), "default")
		leader <- err
	}()
	for inner.stats.Load() == 0 {
		time.Sleep(time.Millisecond)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	start := time.Now()
	if _, err := d.DagStats(ctx, "default"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("waiter returned %v, want its deadline", err)
	}
	if waited := time.Since(start); waited > time.Second {
		t.Errorf("waiter blocked %s after its deadline", waited)
	}
	close(inner.block)
	if err := <-leader; err != nil {
		t.Fatal(err)
	}
}
