package reqlimit

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestLocalAllowsTheBurstThenRefuses(t *testing.T) {
	l := NewLocal(1)
	now := time.Unix(1000, 0)
	l.now = func() time.Time { return now }
	b := Budget{Rate: 2, Burst: 3}
	for i := range 3 {
		if d, _ := l.Allow(context.Background(), []Check{{Name: "n", Key: "k", Budget: b}}); !d.Allowed {
			t.Fatalf("request %d of the burst refused", i+1)
		}
	}
	d, err := l.Allow(context.Background(), []Check{{Name: "n", Key: "k", Budget: b}})
	if err != nil || d.Allowed {
		t.Fatalf("request over the burst: %+v, %v", d, err)
	}
	if d.RetryAfter <= 0 || d.RetryAfter > time.Second {
		t.Errorf("RetryAfter = %s, want up to half a second at 2/s", d.RetryAfter)
	}
	// A refusal spends nothing: half a second later one token is back.
	now = now.Add(500 * time.Millisecond)
	if d, _ := l.Allow(context.Background(), []Check{{Name: "n", Key: "k", Budget: b}}); !d.Allowed {
		t.Error("a token refilled after the wait was refused")
	}
	if d, _ := l.Allow(context.Background(), []Check{{Name: "n", Key: "other", Budget: b}}); !d.Allowed {
		t.Error("another key shares no bucket")
	}
}

func TestLocalEnforcesItsShareOfTheBudget(t *testing.T) {
	l := NewLocal(4)
	now := time.Unix(1000, 0)
	l.now = func() time.Time { return now }
	b := Budget{Rate: 40, Burst: 8}
	allowed := 0
	for range 20 {
		if d, _ := l.Allow(context.Background(), []Check{{Name: "n", Key: "k", Budget: b}}); d.Allowed {
			allowed++
		}
	}
	if allowed != 2 {
		t.Errorf("one of 4 replicas allowed %d of a burst of 8, want 2", allowed)
	}
}

func TestLocalOffBudgetAllowsEverything(t *testing.T) {
	l := NewLocal(1)
	for range 100 {
		if d, _ := l.Allow(context.Background(), []Check{{Name: "n", Key: "k", Budget: Budget{}}}); !d.Allowed {
			t.Fatal("a budget with no rate refused a request")
		}
	}
}

func TestLocalDropsIdleBuckets(t *testing.T) {
	l := NewLocal(1)
	now := time.Unix(1000, 0)
	l.now = func() time.Time { return now }
	_, _ = l.Allow(context.Background(), []Check{{Name: "n", Key: "idle", Budget: Budget{Rate: 1, Burst: 1}}})
	now = now.Add(idleEvict)
	_, _ = l.Allow(context.Background(), []Check{{Name: "n", Key: "fresh", Budget: Budget{Rate: 1, Burst: 1}}})
	if _, kept := l.buckets["idle"]; kept || len(l.buckets) != 1 {
		t.Errorf("buckets = %v, want only the fresh one", l.buckets)
	}
}

type failing struct{ calls int }

func (f *failing) Allow(context.Context, []Check) (Decision, error) {
	f.calls++
	return Decision{}, errors.New("redis down")
}

func TestFallbackEnforcesTheLocalShareWhenTheSharedStoreFails(t *testing.T) {
	shared := &failing{}
	var reported int
	f := NewFallback(shared, NewLocal(1), func(error) { reported++ })
	b := Budget{Rate: 0.001, Burst: 2}
	got := 0
	for range 5 {
		d, err := f.Allow(context.Background(), []Check{{Name: "n", Key: "k", Budget: b}})
		if err != nil {
			t.Fatal(err)
		}
		if d.Allowed {
			got++
		}
	}
	if got != 2 {
		t.Errorf("allowed %d during the outage, want the local burst of 2", got)
	}
	if shared.calls != 1 || reported != 1 {
		t.Errorf("shared calls %d, reported %d; want one try, then the local share for the backoff", shared.calls, reported)
	}
}

func TestFallbackRetriesTheSharedStoreAfterTheBackoff(t *testing.T) {
	shared := &failing{}
	f := NewFallback(shared, NewLocal(1), nil)
	now := time.Unix(1000, 0)
	f.now = func() time.Time { return now }
	b := Budget{Rate: 100, Burst: 100}
	_, _ = f.Allow(context.Background(), []Check{{Name: "n", Key: "k", Budget: b}})
	_, _ = f.Allow(context.Background(), []Check{{Name: "n", Key: "k", Budget: b}})
	now = now.Add(sharedBackoff)
	_, _ = f.Allow(context.Background(), []Check{{Name: "n", Key: "k", Budget: b}})
	if shared.calls != 2 {
		t.Errorf("shared calls = %d, want a retry once the backoff passed", shared.calls)
	}
}

// TestLocalRefusalSpendsNothing pins the all-or-none rule: a request its
// credential's bucket refuses leaves its tenant's bucket untouched, so the
// tenant's other credentials keep their share.
func TestLocalRefusalSpendsNothing(t *testing.T) {
	l := NewLocal(1)
	now := time.Unix(1000, 0)
	l.now = func() time.Time { return now }
	tenant := Budget{Rate: 0.001, Burst: 5}
	token := Budget{Rate: 0.001, Burst: 2}
	req := func(cred string) Decision {
		d, _ := l.Allow(context.Background(), []Check{{Name: "per_tenant", Key: "t", Budget: tenant}, {Name: "per_token", Key: cred, Budget: token}})
		return d
	}
	for range 2 {
		if !req("a").Allowed {
			t.Fatal("credential a refused within its budget")
		}
	}
	for range 10 {
		d := req("a")
		if d.Allowed || d.Refused != "per_token" {
			t.Fatalf("credential a over its budget: %+v", d)
		}
	}
	allowed := 0
	for range 5 {
		if req("b").Allowed {
			allowed++
		}
	}
	if allowed != 2 {
		t.Errorf("credential b got %d, want its full burst of 2 (the tenant still has 3)", allowed)
	}
	if d := req("c"); !d.Allowed {
		t.Errorf("credential c = %+v, want the tenant's last token", d)
	}
	if d := req("e"); d.Allowed || d.Refused != "per_tenant" {
		t.Errorf("after the tenant's burst = %+v, want refused by per_tenant", d)
	}
}

func TestLocalStaysBounded(t *testing.T) {
	l := NewLocal(1)
	b := Budget{Rate: 1, Burst: 1}
	for i := range maxLocalBuckets + 10 {
		_, _ = l.Allow(context.Background(), []Check{{Key: string(rune(i + 1000)), Budget: b}})
	}
	if n := len(l.buckets); n > maxLocalBuckets {
		t.Errorf("%d buckets, want at most %d", n, maxLocalBuckets)
	}
}
