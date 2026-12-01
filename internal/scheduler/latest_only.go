package scheduler

import (
	"context"
	"fmt"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
)

// runTriggerManual is the dag_runs.trigger of a run started by hand.
const runTriggerManual = "manual"

// settleWithoutDispatch turns the scheduled of a latest_only task into its
// verdict (#2348): the scheduler answers the question itself, so the task is
// never dispatched. It succeeds at once with a branch decision that follows
// every direct child when the run is the latest, and none of them otherwise,
// which the branch filter then skips (ADR 0064 D2). Every other transition is
// returned as is.
func settleWithoutDispatch(run RunState, g *TaskGraph, s int, t PlannedTransition) PlannedTransition {
	if t.To != domain.TaskStateScheduled || run.Tasks[s].Type != domain.TaskTypeLatestOnly {
		return t
	}
	return settleLatestOnlyTransition(run, g, s, t.TaskID)
}

// settleLatestOnlyTransition is the success, with its decision, of the
// latest_only task in slot s.
func settleLatestOnlyTransition(run RunState, g *TaskGraph, s int, taskID string) PlannedTransition {
	decision := domain.BranchDecision{}
	if isLatestRun(run) {
		decision.FollowTaskIDs = make([]string, 0, len(g.downstream[s]))
		for _, c := range g.downstream[s] {
			decision.FollowTaskIDs = append(decision.FollowTaskIDs, run.Tasks[c].TaskID)
		}
	}
	return PlannedTransition{TaskID: taskID, To: domain.TaskStateSuccess, Decision: &decision}
}

// isLatestRun is LatestOnlyOperator.choose_branch of the Airflow standard
// provider, for the zero-length data intervals every Dexaflow run has (#2446):
//
//   - a manual run is always the latest;
//   - otherwise the run is the latest while now is not after the next slot of
//     the DAG's schedule. Airflow also requires now to be after the logical
//     date; a scheduled run is never created before its slot, and here the
//     decision is made milliseconds after the run is created, so that bound
//     would only skip the newest run's work when a replica's clock is a little
//     behind the one that created it;
//   - a schedule with no next slot (none, @once, an asset schedule, or one
//     that does not parse) has no later run to defer to, so the run is the
//     latest, as Airflow proceeds when the timetable gives no next run.
//
// A zero Now (a test seam the planner uses elsewhere too) reads as latest.
func isLatestRun(run RunState) bool {
	if run.Trigger == runTriggerManual || run.Now.IsZero() {
		return true
	}
	logical, err := time.Parse(time.RFC3339Nano, run.LogicalDate)
	if err != nil {
		return true
	}
	schedule, err := domain.ParseCronIn(run.Schedule, run.ScheduleTimezone)
	if err != nil {
		return true
	}
	next := schedule.Next(logical.UTC())
	if next.IsZero() {
		return true
	}
	return !run.Now.After(next)
}

// settleLatestOnly writes a latest_only task's success and decision (#2348).
// A row that moved on since the tick's snapshot is left alone and counted as
// superseded, as the batched transitions do.
func (s *Scheduler) settleLatestOnly(ctx context.Context, run RunState, t PlannedTransition) error {
	applied, err := s.store.SettleLatestOnly(ctx, run.RunID, t.TaskID, *t.Decision)
	if err != nil {
		return fmt.Errorf("settling latest_only %s: %w", t.TaskID, err)
	}
	if s.recorder == nil {
		return nil
	}
	if !applied {
		s.recorder.RecordSchedulerDecision("latest_only_superseded")
		return nil
	}
	s.recorder.RecordSchedulerDecision("latest_only")
	s.recorder.RecordTaskTransition(string(run.States[t.TaskID]), string(domain.TaskStateSuccess), run.DagID)
	return nil
}
