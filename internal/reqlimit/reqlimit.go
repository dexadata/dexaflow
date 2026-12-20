// Package reqlimit holds the per-tenant and per-token request budgets of the
// API (#2739): a token bucket per key, kept in Redis when the server has it so
// every replica spends one budget, and in process memory otherwise, where each
// replica enforces its share of the budget. It is a leaf: the API middleware
// and the Redis store both import it.
package reqlimit

import (
	"context"
	"math"
	"sync"
	"time"

	"golang.org/x/time/rate"
)

// Budget is a token bucket: Rate requests a second on average, Burst at once.
// A Rate of 0 or less means no limit.
type Budget struct {
	Rate  float64
	Burst int
}

// On reports whether the budget limits anything.
func (b Budget) On() bool { return b.Rate > 0 }

// Check is one bucket a request spends from: its key, its budget, and the
// name the refusal is reported under.
type Check struct {
	Name   string
	Key    string
	Budget Budget
}

// Decision is the answer for one request: whether it may run, and when not,
// which check refused it and how long until every bucket has a token again.
type Decision struct {
	Allowed    bool
	RetryAfter time.Duration
	Refused    string
}

// Limiter spends one token from each check's bucket, all or none: a request
// one bucket refuses spends nothing from the others, so a credential over its
// own budget does not drain its tenant's. Checks whose budget is off are
// skipped. An error means the budgets could not be read; the caller decides
// what to do then.
type Limiter interface {
	Allow(ctx context.Context, checks []Check) (Decision, error)
}

// idleEvict is how long an unused bucket stays in a Local limiter: longer
// than any bucket takes to refill, so dropping it changes no answer.
const idleEvict = 10 * time.Minute

// maxLocalBuckets bounds a Local limiter. Keys come from authenticated
// tenants and credentials, so it is reached only by a very large install;
// past it, idle buckets are swept and, if none was, every bucket restarts
// full.
const maxLocalBuckets = 100_000

// Local keeps buckets in process memory. Each replica holds its own, so the
// budget is divided by the replica count the operator configured: N replicas
// together allow about the configured rate.
type Local struct {
	mu        sync.Mutex
	share     float64
	buckets   map[string]*localBucket
	now       func() time.Time
	lastSweep time.Time
}

type localBucket struct {
	lim  *rate.Limiter
	used time.Time
	b    Budget
}

// NewLocal builds a Local limiter for one of replicas replicas (at least 1).
func NewLocal(replicas int) *Local {
	if replicas < 1 {
		replicas = 1
	}
	return &Local{share: 1 / float64(replicas), buckets: map[string]*localBucket{}, now: time.Now}
}

// Allow spends one token of each check's bucket in this process, all or
// none. It never fails.
func (l *Local) Allow(_ context.Context, checks []Check) (Decision, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	l.sweep(now)
	reserved := make([]*rate.Reservation, 0, len(checks))
	out := Decision{Allowed: true}
	for _, chk := range checks {
		if !chk.Budget.On() {
			continue
		}
		res := l.bucket(chk, now).lim.ReserveN(now, 1)
		reserved = append(reserved, res)
		wait := time.Second
		if res.OK() {
			wait = res.DelayFrom(now)
		}
		if wait > 0 && (out.Allowed || wait > out.RetryAfter) {
			if out.Allowed {
				out.Refused = chk.Name
			}
			out.Allowed, out.RetryAfter = false, wait
		}
	}
	if !out.Allowed {
		for _, res := range reserved {
			res.CancelAt(now)
		}
	}
	return out, nil
}

func (l *Local) bucket(chk Check, now time.Time) *localBucket {
	bk := l.buckets[chk.Key]
	if bk == nil || bk.b != chk.Budget {
		r, burst := chk.Budget.Rate*l.share, int(math.Ceil(float64(chk.Budget.Burst)*l.share))
		bk = &localBucket{lim: rate.NewLimiter(rate.Limit(r), max(burst, 1)), b: chk.Budget}
		l.buckets[chk.Key] = bk
	}
	bk.used = now
	return bk
}

// sweep drops idle buckets once a minute, or at once when the bound is hit.
func (l *Local) sweep(now time.Time) {
	full := len(l.buckets) >= maxLocalBuckets
	if !full && now.Sub(l.lastSweep) < time.Minute {
		return
	}
	l.lastSweep = now
	for k, bk := range l.buckets {
		if now.Sub(bk.used) >= idleEvict {
			delete(l.buckets, k)
		}
	}
	if len(l.buckets) >= maxLocalBuckets {
		clear(l.buckets)
	}
}

// sharedTimeout bounds one call to the shared store, so a slow Redis costs a
// request at most this per budget before the local share answers.
const sharedTimeout = 250 * time.Millisecond

// sharedBackoff is how long a Fallback stays on the local share after the
// shared store failed, so an outage costs one slow call per interval and not
// one per request.
const sharedBackoff = 5 * time.Second

// Fallback asks shared first and, when it fails, local, so an outage of the
// shared store leaves each replica enforcing its own share instead of no
// limit at all. After a failure it uses local alone for a few seconds.
// onError, if set, is told of each failure.
type Fallback struct {
	shared  Limiter
	local   *Local
	onError func(error)
	now     func() time.Time
	mu      sync.Mutex
	skipTil time.Time
}

// NewFallback builds a Fallback over shared and local.
func NewFallback(shared Limiter, local *Local, onError func(error)) *Fallback {
	return &Fallback{shared: shared, local: local, onError: onError, now: time.Now}
}

// Allow spends the tokens in the shared store, or locally when it fails or
// failed a moment ago.
func (f *Fallback) Allow(ctx context.Context, checks []Check) (Decision, error) {
	f.mu.Lock()
	skip := f.now().Before(f.skipTil)
	f.mu.Unlock()
	if !skip {
		sctx, cancel := context.WithTimeout(ctx, sharedTimeout)
		d, err := f.shared.Allow(sctx, checks)
		cancel()
		if err == nil {
			return d, nil
		}
		if ctx.Err() != nil {
			// The request went away: not the store's fault.
			return f.local.Allow(ctx, checks)
		}
		f.mu.Lock()
		f.skipTil = f.now().Add(sharedBackoff)
		f.mu.Unlock()
		if f.onError != nil {
			f.onError(err)
		}
	}
	return f.local.Allow(ctx, checks)
}
