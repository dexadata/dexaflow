package scheduler

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
)

// BranchXComWriter persists XCom entries produced by scheduler-decided branch
// tasks (LatestOnlyOperator, BranchDateTimeOperator, BranchDayOfWeekOperator)
// so their XCom tab matches Apache Airflow (#3098).
type BranchXComWriter interface {
	PushBranchXCom(ctx context.Context, tenantID, dagID, runID, taskID, key string, value []byte) error
}

// SetBranchXComWriter installs the XCom writer used when the scheduler settles
// a latest_only or time_branch task (#3098).
func (s *Scheduler) SetBranchXComWriter(w BranchXComWriter) {
	s.branchXCom = w
}

// runTriggerManual is the dag_runs.trigger of a run started by hand.
const runTriggerManual = "manual"

// settleWithoutDispatch turns the scheduled of a task the scheduler decides
// itself into its verdict: the task is never dispatched. A latest_only task
// (#2348) succeeds at once with a branch decision that follows every direct
// child when the run is the latest, and none of them otherwise; a time_branch
// (#2349) follows one of its two lists. The branch filter then skips the
// children left out (ADR 0064 D2). Every other transition is returned as is.
func settleWithoutDispatch(run RunState, g *TaskGraph, s int, t PlannedTransition) PlannedTransition {
	if t.To != domain.TaskStateScheduled {
		return t
	}
	if settled, ok := settleDecidedTransition(run, g, s); ok {
		return settled
	}
	return t
}

// settleDecidedTransition is the success, with its decision, of the task in
// slot s when the scheduler decides it itself: a latest_only (#2348) or a
// time_branch (#2349). ok is false for any other type.
func settleDecidedTransition(run RunState, g *TaskGraph, s int) (PlannedTransition, bool) {
	switch run.Tasks[s].Type { //nolint:exhaustive // the other types are dispatched
	case domain.TaskTypeLatestOnly:
		return settleLatestOnlyTransition(run, g, s, run.Tasks[s].TaskID), true
	case domain.TaskTypeTimeBranch:
		return settleTimeBranchTransition(run, s), true
	}
	return PlannedTransition{}, false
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

// settleLatestOnly writes the success and decision of a task the scheduler
// decides itself, a latest_only (#2348) or a time_branch (#2349). A row that
// moved on since the tick's snapshot is left alone and counted as superseded,
// as the batched transitions do.
func (s *Scheduler) settleLatestOnly(ctx context.Context, run RunState, t PlannedTransition) error {
	kind := string(domain.TaskTypeLatestOnly)
	for i := range run.Tasks {
		if run.Tasks[i].TaskID == t.TaskID && run.Tasks[i].Type == domain.TaskTypeTimeBranch {
			kind = string(domain.TaskTypeTimeBranch)
			break
		}
	}
	applied, err := s.store.SettleLatestOnly(ctx, run.RunID, t.TaskID, *t.Decision)
	if err != nil {
		return fmt.Errorf("settling %s %s: %w", kind, t.TaskID, err)
	}
	if applied {
		s.pushSchedulerBranchXCom(ctx, run, t, kind)
	}
	if s.recorder == nil {
		return nil
	}
	if !applied {
		s.recorder.RecordSchedulerDecision(kind + "_superseded")
		return nil
	}
	s.recorder.RecordSchedulerDecision(kind)
	s.recorder.RecordTaskTransition(string(run.States[t.TaskID]), string(domain.TaskStateSuccess), run.DagID)
	return nil
}

// pushSchedulerBranchXCom stores skipmixin_key for scheduler-decided branch
// tasks and return_value for latest_only when it skips nothing (#3098). Errors
// are logged and non-fatal: the task transition is already committed.
func (s *Scheduler) pushSchedulerBranchXCom(ctx context.Context, run RunState, t PlannedTransition, kind string) {
	if s.branchXCom == nil || t.Decision == nil {
		return
	}
	children := directChildTaskIDs(run.Tasks, t.TaskID)
	if len(children) == 0 {
		return
	}
	followed := make([]string, 0, len(children))
	for _, c := range children {
		if slices.Contains(t.Decision.FollowTaskIDs, c) {
			followed = append(followed, c)
		}
	}
	payload, err := json.Marshal(struct {
		Followed []string `json:"followed"`
	}{Followed: followed})
	if err == nil {
		if perr := s.branchXCom.PushBranchXCom(ctx, run.TenantID, run.DagID, run.RunID, t.TaskID, "skipmixin_key", payload); perr != nil && s.logger != nil {
			s.logger.Warn("pushing branch skipmixin_key XCom failed", "dag_id", run.DagID, "run_id", run.RunID, "task_id", t.TaskID, "error", perr)
		}
	}
	if kind == string(domain.TaskTypeLatestOnly) && len(followed) == len(children) {
		rv, rerr := json.Marshal(followed)
		if rerr == nil {
			if perr := s.branchXCom.PushBranchXCom(ctx, run.TenantID, run.DagID, run.RunID, t.TaskID, "return_value", rv); perr != nil && s.logger != nil {
				s.logger.Warn("pushing latest_only return_value XCom failed", "dag_id", run.DagID, "run_id", run.RunID, "task_id", t.TaskID, "error", perr)
			}
		}
	}
}

func directChildTaskIDs(tasks []domain.TaskSpec, parentID string) []string {
	var out []string
	for _, task := range tasks {
		if slices.Contains(task.DependsOn, parentID) {
			out = append(out, task.TaskID)
		}
	}
	return out
}

// settleTimeBranchTransition is the success, with its decision, of the
// time_branch task in slot s (#2349): the list its spec follows at the run's
// reference instant. A spec that cannot be read (registration validates it,
// so only a damaged row) follows nothing, which skips every direct child
// rather than running both sides.
func settleTimeBranchTransition(run RunState, s int) PlannedTransition {
	t := run.Tasks[s]
	decision := domain.BranchDecision{FollowTaskIDs: []string{}}
	if t.TimeBranch != nil {
		if follow, err := t.TimeBranch.Follow(timeBranchReference(run, t.TimeBranch)); err == nil {
			decision.FollowTaskIDs = append(decision.FollowTaskIDs, follow...)
		}
	}
	return PlannedTransition{TaskID: t.TaskID, To: domain.TaskStateSuccess, Decision: &decision}
}

// timeBranchReference is the instant a time_branch decides on: the run's
// logical date for use_task_logical_date, its run_after (the queued time
// here) when it has none, as Airflow falls back; otherwise the current time.
// A zero Now (a test seam the planner uses elsewhere too) reads the clock.
func timeBranchReference(run RunState, spec *domain.TimeBranchSpec) time.Time {
	if spec.UseLogicalDate {
		if logical, err := time.Parse(time.RFC3339Nano, run.LogicalDate); err == nil {
			return logical
		}
		if !run.QueuedAt.IsZero() {
			return run.QueuedAt
		}
	}
	if run.Now.IsZero() {
		return time.Now()
	}
	return run.Now
}
