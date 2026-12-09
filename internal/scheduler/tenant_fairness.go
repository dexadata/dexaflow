package scheduler

import (
	"cmp"
	"context"
	"slices"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
)

// tenantTicks adds up, per tenant, the time one tick spent on its runs and
// their task instances, and hands the totals to the recorder once per tenant
// at the end of the tick. A nil *tenantTicks records nothing.
type tenantTicks struct {
	rec   TenantTickRecorder
	spent map[string]time.Duration
	tis   map[string]int
}

// newTenantTicks returns nil unless a tenant cap is set and the recorder
// takes per tenant time.
func (s *Scheduler) newTenantTicks() *tenantTicks {
	rec, ok := s.recorder.(TenantTickRecorder)
	if !ok || s.planTenantLimit <= 0 {
		return nil
	}
	return &tenantTicks{rec: rec, spent: map[string]time.Duration{}, tis: map[string]int{}}
}

func (t *tenantTicks) begin() time.Time {
	if t == nil {
		return time.Time{}
	}
	return time.Now()
}

// add counts one run; advanceSafely recovers a panic, so it is reached on
// that path too.
func (t *tenantTicks) add(run RunState, begun time.Time) {
	if t == nil {
		return
	}
	t.spent[run.TenantID] += time.Since(begun)
	t.tis[run.TenantID] += len(run.States)
}

func (t *tenantTicks) flush() {
	if t == nil {
		return
	}
	for tenant, d := range t.spent {
		t.rec.RecordSchedulerTenantTick(tenant, d, t.tis[tenant])
	}
}

// tenantPlan picks the runs this tick plans when planTenantLimit caps each
// tenant (#2327). A tenant with no more runs than the cap has all of them
// planned. A tenant with more has the cap's worth planned, those that waited
// longest since they were last advanced or first seen, ties in the store's
// order; an advanced run goes to the back. So each of its runs is reached
// within about ceil(runs / cap) ticks however fast new runs arrive, while
// every other tenant is planned on every tick. A run whose task instances are
// all finished is planned anyway, past the cap, so it is finalized on time
// and frees its max_active_runs slot, and so is a run that holds a pool
// reservation, so the reserved slots do not sit idle. Queued runs this tick
// does not start do not count. It returns nil, every run planned, without a
// cap or when no tenant is over it.
func (s *Scheduler) tenantPlan(runs []RunState, startable, reserved map[string]bool) map[string]bool {
	if s.planTenantLimit <= 0 || len(runs) == 0 {
		return nil
	}
	if !anyTenantOver(runs, startable, s.planTenantLimit) {
		s.tenantTurns = nil
		return nil
	}
	s.planTick++
	order, byTenant := tenantRuns(runs, startable)
	if s.tenantTurns == nil {
		s.tenantTurns = map[string]map[string]uint64{}
	}
	for tenant := range s.tenantTurns {
		if len(byTenant[tenant]) <= s.planTenantLimit {
			delete(s.tenantTurns, tenant)
		}
	}
	planned := make(map[string]bool, len(runs))
	for _, tenant := range order {
		tr := byTenant[tenant]
		if len(tr) <= s.planTenantLimit {
			for _, run := range tr {
				planned[run.RunID] = true
			}
			continue
		}
		s.planCapped(tenant, tr, planned, reserved)
		s.record("tenant_plan_cap")
	}
	return planned
}

// anyTenantOver reports whether some tenant has more runs this tick may plan
// than the cap, without building the per-tenant groups.
func anyTenantOver(runs []RunState, startable map[string]bool, limit int) bool {
	if len(runs) <= limit {
		return false
	}
	counts := make(map[string]int)
	for i := range runs {
		if !inTick(runs[i], startable, nil) {
			continue
		}
		counts[runs[i].TenantID]++
		if counts[runs[i].TenantID] > limit {
			return true
		}
	}
	return false
}

// planCapped plans planTenantLimit runs of one tenant over the cap, those
// that waited longest, plus every run whose task instances are all finished
// and every run that holds a pool reservation.
func (s *Scheduler) planCapped(tenant string, tr []*RunState, planned, reserved map[string]bool) {
	turns := s.tenantTurns[tenant]
	if turns == nil {
		turns = make(map[string]uint64, len(tr))
		s.tenantTurns[tenant] = turns
	}
	active := make(map[string]bool, len(tr))
	for _, run := range tr {
		active[run.RunID] = true
		if _, seen := turns[run.RunID]; !seen {
			// A new run waits behind the ones already waiting.
			turns[run.RunID] = s.planTick
		}
	}
	for id := range turns {
		if !active[id] {
			delete(turns, id)
		}
	}
	queue := slices.Clone(tr)
	slices.SortStableFunc(queue, func(a, b *RunState) int { return cmp.Compare(turns[a.RunID], turns[b.RunID]) })
	for i, run := range queue {
		if i < s.planTenantLimit || allFinished(*run) || reserved[run.RunID] {
			planned[run.RunID] = true
		}
	}
}

// reservedRuns returns the runs that hold a pool reservation, nil for none.
func reservedRuns(reservations map[string]PoolReservation) map[string]bool {
	if len(reservations) == 0 {
		return nil
	}
	out := make(map[string]bool, len(reservations))
	for _, r := range reservations {
		out[r.RunID] = true
	}
	return out
}

// markServedIf marks run served when the tick planned under a cap and the
// run was really advanced: nothing deferred or held a dispatch since holds was
// read, and the tick did not run out of time. Otherwise it keeps its place.
func (s *Scheduler) markServedIf(ctx context.Context, planned map[string]bool, run RunState, holds int) {
	if planned != nil && s.deferredRun == "" && s.holds == holds && ctx.Err() == nil {
		s.markServed(run)
	}
}

// markServed records that the tick advanced run, so it goes to the back of
// its tenant's turn. Only a tenant over the cap keeps turns.
func (s *Scheduler) markServed(run RunState) {
	if turns, ok := s.tenantTurns[run.TenantID]; ok {
		turns[run.RunID] = s.planTick + 1
	}
}

// allFinished reports whether every task instance of a running run is in a
// final state, so the tick that plans it finalizes the run.
func allFinished(run RunState) bool {
	if run.State != domain.DagRunStateRunning || len(run.States) == 0 {
		return false
	}
	for _, st := range run.States {
		if !st.IsTerminal() {
			return false
		}
	}
	return true
}

// inTick reports whether this tick plans the run: a queued run only when it
// is started this tick, and with a tenant cap only the runs tenantPlan picked.
func inTick(run RunState, startable, planned map[string]bool) bool {
	if run.State == domain.DagRunStateQueued && !startable[run.RunID] {
		return false
	}
	return planned == nil || planned[run.RunID]
}

// tenantRuns groups the runs this tick may plan by tenant, in the store's
// order, and returns the tenants in the order their first run comes.
func tenantRuns(runs []RunState, startable map[string]bool) (order []string, byTenant map[string][]*RunState) {
	byTenant = map[string][]*RunState{}
	for i := range runs {
		run := &runs[i]
		if !inTick(*run, startable, nil) {
			continue
		}
		if _, seen := byTenant[run.TenantID]; !seen {
			order = append(order, run.TenantID)
		}
		byTenant[run.TenantID] = append(byTenant[run.TenantID], run)
	}
	return order, byTenant
}
