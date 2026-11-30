package storage

import (
	"context"

	"github.com/jackc/pgx/v5/pgtype"

	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/scheduler"
	"github.com/dexadata/dexaflow/internal/storage/queries"
)

var _ scheduler.ExternalWaitStore = (*SchedulerStore)(nil)

// DeferExternalWaits starts the listed external waits of a run (ADR 0103).
func (s *SchedulerStore) DeferExternalWaits(ctx context.Context, runID string, taskIDs []string) ([]string, error) {
	rid, err := parseUUID(runID)
	if err != nil {
		return nil, err
	}
	return s.q.DeferExternalWaits(ctx, queries.DeferExternalWaitsParams{DagRunID: rid, TaskIds: taskIDs})
}

// ExternalWaitTargets reads what every waiter looks at in one round trip, then
// the task states of the target runs that name tasks in a second one.
func (s *SchedulerStore) ExternalWaitTargets(ctx context.Context, waiters []scheduler.ExternalWaiter) ([]scheduler.ExternalTarget, error) {
	p, err := externalWaitTargetsParams(waiters)
	if err != nil {
		return nil, err
	}
	rows, err := s.q.ExternalWaitTargets(ctx, p)
	if err != nil {
		return nil, err
	}
	out := make([]scheduler.ExternalTarget, len(waiters))
	var runIDs []pgtype.UUID
	runOf := make([]pgtype.UUID, len(waiters))
	for _, r := range rows {
		i := int(r.Idx) - 1
		if i < 0 || i >= len(out) {
			continue
		}
		t := scheduler.ExternalTarget{AttemptEpoch: r.AttemptEpoch, ExistenceChecked: r.ExistenceChecked, DagExists: r.DagExists, RunFound: r.TargetRunID.Valid,
			RunState: domain.DagRunState(r.TargetRunState), CurrentTaskIDs: r.CurrentTaskIds}
		if r.WaitingSince.Valid {
			ws := r.WaitingSince.Time
			t.WaitingSince = &ws
		}
		out[i] = t
		if r.TargetRunID.Valid && len(waiters[i].TaskIDs) > 0 {
			runOf[i] = r.TargetRunID
			runIDs = append(runIDs, r.TargetRunID)
		}
	}
	if len(runIDs) == 0 {
		return out, nil
	}
	states, err := s.q.TaskStatesOfRuns(ctx, runIDs)
	if err != nil {
		return nil, err
	}
	byRun := map[pgtype.UUID]map[string]domain.TaskState{}
	for _, st := range states {
		m := byRun[st.DagRunID]
		if m == nil {
			m = map[string]domain.TaskState{}
			byRun[st.DagRunID] = m
		}
		m[st.TaskID] = domain.TaskState(st.State)
	}
	for i := range out {
		if runOf[i].Valid {
			out[i].TaskStates = byRun[runOf[i]]
		}
	}
	return out, nil
}

// PollExternalWaits sets, in one statement, when each deferred wait is looked
// at next.
func (s *SchedulerStore) PollExternalWaits(ctx context.Context, polls []scheduler.ExternalWaitPoll) error {
	p := queries.PollExternalWaitParams{}
	for _, w := range polls {
		rid, err := parseUUID(w.RunID)
		if err != nil {
			return err
		}
		p.DagRunIds = append(p.DagRunIds, rid)
		p.TaskIds = append(p.TaskIds, w.TaskID)
		p.Epochs = append(p.Epochs, w.Epoch)
		p.NextAts = append(p.NextAts, pgtype.Timestamptz{Time: w.Next, Valid: true})
	}
	return s.q.PollExternalWait(ctx, p)
}

// SettleExternalWait ends a deferred wait of the given attempt epoch; final
// spends the retry budget.
func (s *SchedulerStore) SettleExternalWait(ctx context.Context, runID, taskID string, epoch int32, to domain.TaskState, reason string, final bool) (bool, error) {
	rid, err := parseUUID(runID)
	if err != nil {
		return false, err
	}
	var msg *string
	if reason != "" {
		msg = &reason
	}
	n, err := s.q.SettleExternalWait(ctx, queries.SettleExternalWaitParams{
		State: queries.TaskState(to), DagRunID: rid, TaskID: taskID, AttemptEpoch: epoch, ErrorMessage: msg, Final: final})
	return n > 0, err
}

func externalWaitTargetsParams(waiters []scheduler.ExternalWaiter) (queries.ExternalWaitTargetsParams, error) {
	p := queries.ExternalWaitTargetsParams{}
	for _, w := range waiters {
		rid, err := parseUUID(w.RunID)
		if err != nil {
			return p, err
		}
		tid, err := parseUUID(w.TenantID)
		if err != nil {
			return p, err
		}
		p.WaiterRunIds = append(p.WaiterRunIds, rid)
		p.WaiterTaskIds = append(p.WaiterTaskIds, w.TaskID)
		p.TenantIds = append(p.TenantIds, tid)
		p.DagIds = append(p.DagIds, w.DagID)
		p.LogicalDates = append(p.LogicalDates, pgtype.Timestamptz{Time: w.LogicalDate, Valid: true})
		p.CheckTasks = append(p.CheckTasks, w.CheckExistence)
	}
	return p, nil
}
