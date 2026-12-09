package scheduler

import (
	"sync/atomic"
	"time"
)

// backpressureShareWindow is how long after the last cluster backpressure (a
// namespace ResourceQuota refusal, a 429) the dispatch of each tenant is held
// to its share of the task pods (#2646). Short, so a namespace that has room
// again goes back to dispatching without shares soon after the refusals stop.
const backpressureShareWindow = 30 * time.Second

// BackpressureSignal records when a task pod create last met cluster
// backpressure. The scheduler's synchronous dispatch and the buffered dispatch
// workers both mark it, and the tick reads it, so it is safe for concurrent
// use. A nil signal records nothing.
type BackpressureSignal struct {
	last atomic.Int64
}

// Mark records cluster backpressure at at.
func (b *BackpressureSignal) Mark(at time.Time) {
	if b != nil {
		b.last.Store(at.UnixNano())
	}
}

// recent reports whether backpressure was marked less than window before now.
func (b *BackpressureSignal) recent(now time.Time, window time.Duration) bool {
	if b == nil {
		return false
	}
	last := b.last.Load()
	return last != 0 && now.Sub(time.Unix(0, last)) < window
}

// Backpressure is the scheduler's backpressure signal, for the buffered
// dispatch failure handler to mark (NewAsyncDispatchFailures).
func (s *Scheduler) Backpressure() *BackpressureSignal { return s.backpressure }

// openBackpressureShares sets this tick's per-tenant share of the task pods
// when the cluster refused pods within backpressureShareWindow (#2646).
//
// Without it a refused task is re-offered with no regard to its tenant, so a
// tenant whose pool slots exceed what the namespace quota holds keeps the
// namespace full and races every other tenant for each freed place. With it,
// the pods active now (queued or running) are split evenly between the
// tenants of the active runs, and a tenant at or over its share dispatches
// nothing more until it drops under it: as its pods finish, the freed places
// go to the tenants under their share. A single tenant, or no recent
// backpressure, leaves dispatch as it was.
func (s *Scheduler) openBackpressureShares(runs []RunState) {
	s.tenantShare = 0
	clear(s.tenantActive)
	if !s.backpressure.recent(s.clock(), backpressureShareWindow) {
		return
	}
	total := 0
	for i := range runs {
		n := runActiveTasks(runs[i])
		s.tenantActive[runs[i].TenantID] += n
		total += n
	}
	tenants := len(s.tenantActive)
	if tenants < 2 {
		return
	}
	s.tenantShare = max(1, (total+tenants-1)/tenants)
}

// overShare reports whether the run's tenant has reached its share of the task
// pods this tick (openBackpressureShares), counting the pods it has and the
// dispatches it made this tick.
func (s *Scheduler) overShare(tenantID string) bool {
	return s.tenantShare > 0 && s.tenantActive[tenantID]+s.tenantDispatches[tenantID] >= s.tenantShare
}
