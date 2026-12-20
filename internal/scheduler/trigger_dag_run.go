package scheduler

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
)

// RunTriggerer creates the run a trigger_dag_run task asks for (ADR 0103
// item 4, #2343), in the source task's tenant only.
type RunTriggerer interface {
	// TriggerRunFromTask creates, finds or resets the requested run, in one
	// transaction, and reports what it did and the run's state. It reads the
	// source task's attempt epoch, the fence of the settle that follows, and
	// does nothing for a source task that is no longer deferred.
	TriggerRunFromTask(ctx context.Context, req TriggerRequest) (TriggerOutcome, error)
}

// TriggerRequest is one trigger_dag_run task's run.
type TriggerRequest struct {
	TenantID     string
	SourceRunID  string // the source run's primary key
	SourceDagID  string // for the audit entry
	SourceTaskID string
	DagID        string
	RunID        string
	// LogicalDate is the created run's logical date. A run that exists keeps
	// its own.
	LogicalDate time.Time
	Conf        json.RawMessage
	Reset       bool
	// SkipWhenExists and FailWhenPaused are the operator's
	// skip_when_already_exists and fail_when_dag_is_paused.
	SkipWhenExists bool
	FailWhenPaused bool
}

// TriggerResult is what TriggerRunFromTask did.
type TriggerResult string

// The results of TriggerRunFromTask.
const (
	// TriggerCreated: the run did not exist and was created.
	TriggerCreated TriggerResult = "created"
	// TriggerExisting: the run exists and this task created it, in this
	// attempt or (without reset_dag_run) in an earlier one.
	TriggerExisting TriggerResult = "existing"
	// TriggerReset: the run existed and was cleared (reset_dag_run).
	TriggerReset TriggerResult = "reset"
	// TriggerMissing: no active DAG with the id in the tenant.
	TriggerMissing TriggerResult = "missing"
	// TriggerPaused: the DAG is paused and fail_when_dag_is_paused is set.
	TriggerPaused TriggerResult = "paused"
	// TriggerConflict: a run with the id exists that this task did not create.
	TriggerConflict TriggerResult = "conflict"
	// TriggerSkip: as TriggerConflict, with skip_when_already_exists set.
	TriggerSkip TriggerResult = "skip"
	// TriggerStale: the source task is no longer deferred (a clear or a mark
	// came first); nothing was written.
	TriggerStale TriggerResult = "stale"
	// TriggerRefused: the tenant's limits refused the run (its daily run
	// limit, or a suspension); Reason says which.
	TriggerRefused TriggerResult = "refused"
)

// TriggerOutcome is TriggerRunFromTask's answer.
type TriggerOutcome struct {
	Result TriggerResult
	// Epoch is the source task's attempt epoch as read.
	Epoch int32
	// RunState is the run's state, for created, existing and reset.
	RunState domain.DagRunState
	// Reason is the refusal, for refused.
	Reason string
}

// Caps on the trigger tasks one tick evaluates. Each costs a transaction, and
// the ones left over stay due and go first on the next tick.
const (
	maxTriggersPerTick   = 100
	maxTriggersPerTenant = 20
)

// SetRunTriggerer lets the scheduler create the runs of trigger_dag_run tasks.
func (s *Scheduler) SetRunTriggerer(t RunTriggerer) { s.triggerer = t }

// TriggeredRunID is the run id a trigger_dag_run task creates when it names
// none: derived from the source run's key and the task, so every retry and
// every leader finds the same run, and short whatever the ids' lengths.
func TriggeredRunID(sourceRunID, taskID string) string {
	sum := sha256.Sum256([]byte(sourceRunID + "\x00" + taskID))
	return "triggered__" + hex.EncodeToString(sum[:12])
}

// dueTrigger is one deferred trigger_dag_run task to evaluate this tick.
type dueTrigger struct {
	run   *RunState
	task  domain.TaskSpec
	runID string
	dueAt time.Time
}

// dueTriggers lists the deferred trigger_dag_run tasks of the snapshot whose
// next look has come, or whose run in this snapshot already ended in a state
// that settles them (the event wake of ADR 0103 item 3). The caps hold back
// the newest due ones.
func dueTriggers(runs []RunState, now time.Time) []dueTrigger {
	byRunID := make(map[string]*RunState, len(runs))
	for i := range runs {
		byRunID[runs[i].TenantID+"\x00"+runs[i].DagID+"\x00"+runs[i].DisplayRunID] = &runs[i]
	}
	var out []dueTrigger
	for i := range runs {
		r := &runs[i]
		if r.Suspension != "" {
			continue
		}
		for _, t := range r.Tasks {
			if t.Type != domain.TaskTypeTriggerDagRun || t.TriggerDagRun == nil || r.States[t.TaskID] != domain.TaskStateDeferred {
				continue
			}
			runID := t.TriggerDagRun.TriggerRunID
			if runID == "" {
				runID = TriggeredRunID(r.RunID, t.TaskID)
			}
			d := dueTrigger{run: r, task: t, runID: runID}
			at := r.RescheduleAt[t.TaskID]
			switch {
			case at == nil:
			case !now.Before(*at):
				d.dueAt = *at
			case t.TriggerDagRun.WaitForCompletion && runEnded(t.TriggerDagRun, byRunID[r.TenantID+"\x00"+t.TriggerDagRun.TriggerDagID+"\x00"+runID]):
				d.dueAt = now
			default:
				continue
			}
			out = append(out, d)
		}
	}
	return capTriggers(out)
}

// runEnded reports that the snapshot's copy of the triggered run shows, or
// finalizes this tick in, a state that settles the wait.
func runEnded(spec *domain.TriggerDagRunSpec, target *RunState) bool {
	if target == nil {
		return false
	}
	state := target.State
	if final, done := FinalizeRun(*target); done {
		state = final
	}
	return slices.Contains(spec.Allowed(), string(state)) || slices.Contains(spec.Failed(), string(state))
}

func capTriggers(ds []dueTrigger) []dueTrigger {
	slices.SortStableFunc(ds, func(a, b dueTrigger) int { return a.dueAt.Compare(b.dueAt) })
	perTenant := map[string]int{}
	out := ds[:0]
	for _, d := range ds {
		if len(out) == maxTriggersPerTick {
			break
		}
		if perTenant[d.run.TenantID] == maxTriggersPerTenant {
			continue
		}
		perTenant[d.run.TenantID]++
		out = append(out, d)
	}
	return out
}

// triggerLogicalDate is the logical date the task gives the run it creates:
// the literal, the source run's own (logical_date_from_run), or now.
func triggerLogicalDate(spec *domain.TriggerDagRunSpec, run *RunState, now time.Time) time.Time {
	if t, ok := spec.FixedLogicalDate(); ok {
		return t
	}
	if spec.LogicalDateFromRun {
		if t, err := time.Parse(time.RFC3339Nano, run.LogicalDate); err == nil {
			return t
		}
	}
	return now
}

// decideTrigger is the verdict on one trigger task after its run was created,
// found or reset: settle in To, or look again at Next.
func decideTrigger(spec *domain.TriggerDagRunSpec, runID string, out TriggerOutcome, now time.Time) externalVerdict {
	switch out.Result {
	case TriggerMissing:
		return externalVerdict{To: domain.TaskStateFailed, Reason: fmt.Sprintf("the DAG %s does not exist", spec.TriggerDagID)}
	case TriggerPaused:
		return externalVerdict{To: domain.TaskStateFailed, Reason: fmt.Sprintf("the DAG %s is paused (fail_when_dag_is_paused)", spec.TriggerDagID)}
	case TriggerConflict:
		return externalVerdict{To: domain.TaskStateFailed, Reason: fmt.Sprintf(
			"the DAG %s already has a run %s that this task did not create; set reset_dag_run=True to clear it, or skip_when_already_exists=True",
			spec.TriggerDagID, truncateID(runID))}
	case TriggerSkip:
		return externalVerdict{To: domain.TaskStateSkipped}
	case TriggerRefused:
		return externalVerdict{To: domain.TaskStateFailed, Reason: fmt.Sprintf("the run of %s was refused: %s", spec.TriggerDagID, out.Reason)}
	case TriggerCreated, TriggerExisting, TriggerReset, TriggerStale:
		// The run exists: settle on it below. A stale task never gets here.
	}
	if !spec.WaitForCompletion {
		return externalVerdict{To: domain.TaskStateSuccess}
	}
	state := string(out.RunState)
	switch {
	case slices.Contains(spec.Failed(), state):
		return externalVerdict{To: domain.TaskStateFailed, Reason: fmt.Sprintf("the run %s of %s ended %s", truncateID(runID), spec.TriggerDagID, state)}
	case slices.Contains(spec.Allowed(), state):
		return externalVerdict{To: domain.TaskStateSuccess}
	}
	return externalVerdict{Next: now.Add(spec.PokeInterval())}
}

// evaluateTriggers creates the runs of the due trigger_dag_run tasks and
// settles or re-polls each. A failure, a panic included, is logged and
// retried on the next tick; it never stops the tick.
func (s *Scheduler) evaluateTriggers(ctx context.Context, runs []RunState) {
	store, ok := s.store.(ExternalWaitStore)
	if !ok || s.triggerer == nil {
		return
	}
	defer func() {
		if p := recover(); p != nil {
			s.logger.Error("trigger_dag_run evaluation panicked; retrying next tick", "panic", p)
			s.record("trigger_dag_run_error")
		}
	}()
	now := s.clock()
	var polls []ExternalWaitPoll
	for _, d := range dueTriggers(runs, now) {
		spec := d.task.TriggerDagRun
		out, err := s.triggerer.TriggerRunFromTask(ctx, TriggerRequest{
			TenantID: d.run.TenantID, SourceRunID: d.run.RunID, SourceDagID: d.run.DagID, SourceTaskID: d.task.TaskID,
			DagID: spec.TriggerDagID, RunID: d.runID, LogicalDate: triggerLogicalDate(spec, d.run, now),
			Conf: spec.Conf, Reset: spec.ResetDagRun,
			SkipWhenExists: spec.SkipWhenAlreadyExists, FailWhenPaused: spec.FailWhenDagIsPaused,
		})
		if err != nil {
			s.logger.Warn("could not trigger a run; retrying next tick", "run", d.run.RunID, "task", d.task.TaskID, "error", err)
			s.record("trigger_dag_run_error")
			continue
		}
		s.record("trigger_dag_run_" + string(out.Result))
		if out.Result == TriggerStale {
			continue
		}
		v := decideTrigger(spec, d.runID, out, now)
		if v.To == "" {
			polls = append(polls, ExternalWaitPoll{RunID: d.run.RunID, TaskID: d.task.TaskID, Epoch: out.Epoch, Next: v.Next})
			continue
		}
		w := ExternalWaiter{RunID: d.run.RunID, TaskID: d.task.TaskID, TenantID: d.run.TenantID, OwnDagID: d.run.DagID}
		s.settleExternalWait(ctx, store, w, out.Epoch, v, "trigger_dag_run")
	}
	if len(polls) > 0 {
		if err := store.PollExternalWaits(ctx, polls); err != nil {
			s.logger.Warn("could not re-poll trigger_dag_run tasks", "count", len(polls), "error", err)
		}
	}
}
