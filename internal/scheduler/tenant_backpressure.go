package scheduler

import (
	"sync/atomic"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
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
// the namespace's capacity is taken as the most task pods seen active (queued
// or running) since the window opened, a tenant with nothing to dispatch this
// tick keeps the pods it has, and the rest is split evenly between the
// tenants that do. A tenant at or over its share dispatches nothing more until
// it drops under it: as its pods finish, the freed places go to the tenants
// under their share. Fewer than two tenants with something to dispatch, or no
// recent backpressure, leaves dispatch as it was.
//
// A tenant has something to dispatch when one of its runs is advanced this
// tick, its tenant does not hold dispatch, and the run has a task not yet
// started or finished. Counting only those keeps an idle tenant from shrinking
// the others' shares and leaving places free that nobody takes.
//
// The per-run counts it takes are kept in runActive, so the tick does not
// count them twice.
func (s *Scheduler) openBackpressureShares(runs []RunState, startable, planned map[string]bool) {
	s.tenantShare = 0
	s.runActive = s.runActive[:0]
	clear(s.tenantActive)
	clear(s.shareHeld)
	if !s.backpressure.recent(s.clock(), backpressureShareWindow) {
		s.shareCapacity = 0
		return
	}
	total := 0
	demand := map[string]bool{}
	for i := range runs {
		n := runActiveTasks(runs[i])
		s.runActive = append(s.runActive, n)
		s.tenantActive[runs[i].TenantID] += n
		total += n
		if inTick(runs[i], startable, planned) && !runs[i].Suspension.HoldsDispatch() && hasPendingTask(runs[i].States) {
			demand[runs[i].TenantID] = true
		}
	}
	s.shareCapacity = max(s.shareCapacity, total)
	if len(demand) < 2 {
		return
	}
	room := s.shareCapacity
	for tenant, n := range s.tenantActive {
		if !demand[tenant] {
			room -= n
		}
	}
	s.tenantShare = max(1, (room+len(demand)-1)/len(demand))
}

// hasPendingTask reports whether a run has a task that has neither started
// nor finished, one that may be dispatched this tick or a later one.
func hasPendingTask(states map[string]domain.TaskState) bool {
	for _, st := range states {
		if st == domain.TaskStateNone || st == domain.TaskStateScheduled || st == domain.TaskStateUpForRetry {
			return true
		}
	}
	return false
}

// activeTasks is runActiveTasks(runs[i]), read from the counts
// openBackpressureShares took this tick when it took them.
func (s *Scheduler) activeTasks(runs []RunState, i int) int {
	if i < len(s.runActive) {
		return s.runActive[i]
	}
	return runActiveTasks(runs[i])
}

// overShare reports whether the run's tenant has reached its share of the task
// pods this tick (openBackpressureShares), counting the pods it has and the
// dispatches it made this tick. A tenant held is counted once a tick.
func (s *Scheduler) overShare(tenantID string) bool {
	if s.tenantShare == 0 || s.tenantActive[tenantID]+s.tenantDispatches[tenantID] < s.tenantShare {
		return false
	}
	if !s.shareHeld[tenantID] {
		s.shareHeld[tenantID] = true
		s.record("backpressure_share")
	}
	return true
}

// underShare reports whether a share is open and the run's tenant is under it,
// so a refusal of its task is re-offered at the base delay rather than backed
// off: it is the tenant the share keeps places for.
func (s *Scheduler) underShare(tenantID string) bool {
	return s.tenantShare > 0 && s.tenantActive[tenantID]+s.tenantDispatches[tenantID] < s.tenantShare
}
