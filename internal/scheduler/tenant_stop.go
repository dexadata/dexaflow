package scheduler

import (
	"context"

	"github.com/dexadata/dexaflow/internal/domain"
)

// TenantStopper is the optional store seam of the stop suspension mode
// (#2181): it fails the queued and running task instances of a tenant
// suspended in stop mode and returns how many it failed. A store without it
// leaves stop applying only what drain does.
type TenantStopper interface {
	FailStoppedTenantTaskInstances(ctx context.Context, tenantID string) (int64, error)
}

// stopSuspended fails, once per tenant, the queued and running task
// instances of every tenant the snapshot shows suspended in stop mode with
// such a task instance. The service API already did it when it suspended the
// tenant; the tick repeats it so an attempt dispatched while that call ran is
// stopped too. The attempt learns it on its next heartbeat, which matches no
// live row, and the agent kills its task. This tick still sees the old states;
// the next one plans from the failed rows (a retry stays scheduled under the
// suspension). A failure is logged and retried next tick, it does not abort
// the tick.
func (s *Scheduler) stopSuspended(ctx context.Context, runs []RunState) {
	stopper, ok := s.store.(TenantStopper)
	if !ok {
		return
	}
	done := map[string]bool{}
	for i := range runs {
		r := &runs[i]
		if r.Suspension != domain.SuspensionStop || done[r.TenantID] || !hasActiveTask(r.States) {
			continue
		}
		done[r.TenantID] = true
		n, err := stopper.FailStoppedTenantTaskInstances(ctx, r.TenantID)
		if err != nil {
			s.logger.Warn("could not stop the task instances of a tenant suspended in stop mode; retrying next tick",
				"tenant_id", r.TenantID, "error", err)
			s.record("tenant_stop_error")
			continue
		}
		if n > 0 {
			s.logger.Info("stopped the task instances of a tenant suspended in stop mode",
				"tenant_id", r.TenantID, "task_instances", n)
			s.record("tenant_stopped")
		}
	}
}

// hasActiveTask reports whether a task instance of states is queued or
// running.
func hasActiveTask(states map[string]domain.TaskState) bool {
	for _, st := range states {
		if st == domain.TaskStateQueued || st == domain.TaskStateRunning {
			return true
		}
	}
	return false
}
