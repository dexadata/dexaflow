package scheduler

import (
	"context"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
)

// simProfile widens the simulated world of the incremental tick's
// equivalence test past its base: the planner paths a world of one tenant
// with nothing else configured never takes.
type simProfile struct {
	name string
	// tenants spreads the runs over t1..tN, and planTenantLimit and
	// dispatchTenantLimit cap one tenant's runs planned and tasks dispatched
	// per tick, so the tenant turns rotate.
	tenants                              int
	planTenantLimit, dispatchTenantLimit int
	// starvation turns pool reservations on.
	starvation time.Duration
	// eager turns on eager promotion's same-tick passes.
	eager bool
	// dispatchBudget is the dispatch tick budget, and dispatchCost the time
	// each dispatch takes on the world's clock, so the budget runs out and
	// defers the rest of the tick.
	dispatchBudget, dispatchCost time.Duration
	// extWaits gives every dag1 run an external wait on the dag0 run of its
	// logical date.
	extWaits bool
	// want lists writes, by substring, the world must have made at least
	// once, and decisions the full tick must have recorded (a reservation
	// counts as pool_reservation), so the profile is known to have reached
	// its path.
	want, decisions []string
}

// decisionCounter counts the full tick's decisions.
type decisionCounter struct {
	noopRecorder
	n map[string]int
}

func (d decisionCounter) RecordSchedulerDecision(decision string) { d.n[decision]++ }

func simProfiles() []simProfile {
	return []simProfile{
		{name: "base"},
		{name: "tenant_turns", tenants: 3, planTenantLimit: 1, dispatchTenantLimit: 1, decisions: []string{"tenant_plan_cap"}},
		{name: "pool_reservations", starvation: 2 * time.Second, decisions: []string{"pool_reservation"}},
		{name: "eager_promotion", eager: true},
		{name: "dispatch_budget", dispatchBudget: 2 * time.Millisecond, dispatchCost: time.Millisecond,
			decisions: []string{"dispatch_budget_spent"}},
		{name: "external_waits", extWaits: true, want: []string{"w>deferred", "w poll", "w>success"}},
		{name: "everything", tenants: 2, planTenantLimit: 1, dispatchTenantLimit: 2, starvation: 2 * time.Second,
			eager: true, dispatchBudget: 3 * time.Millisecond, dispatchCost: time.Millisecond, extWaits: true},
	}
}

// seeds is how many seeds the profile runs: the base world twenty, each
// profile eight.
func (p simProfile) seeds() uint64 {
	if p.name == "base" {
		return 20
	}
	return 8
}

func (p simProfile) tenantIDs() []string {
	n := max(p.tenants, 1)
	out := make([]string, n)
	for i := range out {
		out[i] = "t" + string(rune('1'+i))
	}
	return out
}

func (p simProfile) tenantOf(created int) string {
	ids := p.tenantIDs()
	return ids[created%len(ids)]
}

func (p simProfile) apply(s *Scheduler) {
	s.SetPlanTenantLimit(p.planTenantLimit)
	s.SetDispatchTenantLimit(p.dispatchTenantLimit)
	s.SetPoolStarvationThreshold(p.starvation)
	if p.eager {
		s.EnableEagerPromotion()
	}
	s.SetDispatchTickBudget(p.dispatchBudget)
}

// check fails the test when the world never made a write the profile is
// there for.
func (p simProfile) check(t *testing.T, w *simWorld, seen decisionCounter) {
	t.Helper()
	for _, d := range p.decisions {
		if seen.n[d] == 0 {
			t.Errorf("profile %s: the full tick never recorded %s", p.name, d)
		}
	}
	for _, want := range p.want {
		found := false
		for _, line := range w.allWrites {
			if strings.Contains(line, want) {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("profile %s: the world never wrote %q", p.name, want)
		}
	}
}

// logicalDate is the next run's logical date. With external waits, the two
// DAGs' runs created one after the other share theirs, so a dag1 run's wait
// finds its dag0 run.
func (w *simWorld) logicalDate() string {
	base := w.now
	if w.profile.extWaits {
		base = time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC).Add(time.Duration((w.created+1)/2) * time.Hour)
		return base.Format(time.RFC3339Nano)
	}
	return base.Add(time.Duration(w.created) * time.Minute).Format(time.RFC3339Nano)
}

// simExternalWait is dag1's wait on task a of the dag0 run of its logical
// date.
func simExternalWait() domain.TaskSpec {
	return domain.TaskSpec{TaskID: "w", Type: domain.TaskTypeExternalWait, ExternalWait: &domain.ExternalWaitSpec{
		ExternalDagID: "dag0", ExternalTaskIDs: []string{"a"}, PokeIntervalSeconds: 30, TimeoutSeconds: 300,
	}}
}

// ExternalWaitStore.

func (w *simWorld) DeferExternalWaits(_ context.Context, runID string, taskIDs []string) ([]string, error) {
	var moved []string
	for _, id := range taskIDs {
		if w.runs[runID].States[id] != domain.TaskStateNone {
			continue
		}
		w.waitingSince[runID+"/"+id] = w.now
		w.setTask(runID, id, domain.TaskStateDeferred)
		moved = append(moved, id)
	}
	return moved, nil
}

func (w *simWorld) ExternalWaitTargets(_ context.Context, waiters []ExternalWaiter) ([]ExternalTarget, error) {
	out := make([]ExternalTarget, len(waiters))
	for i, wt := range waiters {
		since := w.waitingSince[wt.RunID+"/"+wt.TaskID]
		out[i] = ExternalTarget{DagExists: true, WaitingSince: &since}
		key := wt.LogicalDate.UTC().Format(time.RFC3339Nano)
		for _, r := range w.runs {
			if r.TenantID == wt.TenantID && r.DagID == wt.DagID && r.LogicalDate == key {
				out[i].RunFound, out[i].RunState, out[i].TaskStates = true, r.State, maps.Clone(r.States)
			}
		}
	}
	return out, nil
}

func (w *simWorld) PollExternalWaits(_ context.Context, polls []ExternalWaitPoll) error {
	for _, p := range polls {
		if w.runs[p.RunID].States[p.TaskID] != domain.TaskStateDeferred {
			continue
		}
		next := p.Next
		w.runs[p.RunID].RescheduleAt[p.TaskID] = &next
		w.touch(p.RunID, p.TaskID+" poll")
	}
	return nil
}

func (w *simWorld) SettleExternalWait(_ context.Context, runID, taskID string, _ int32, to domain.TaskState, _ string, _ bool) (bool, error) {
	if w.runs[runID].States[taskID] != domain.TaskStateDeferred {
		return false, nil
	}
	delete(w.runs[runID].RescheduleAt, taskID)
	w.setTask(runID, taskID, to)
	return true, nil
}
