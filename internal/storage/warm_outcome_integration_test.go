//go:build integration

// Package storage_test: a warm attempt's outcome survives a lost report (ADR
// 0116, #1610). A late report of an attempt lands over a provisional infra
// mark of exactly that attempt, and the binding records the worker's
// authenticated identity.
package storage_test

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/google/uuid"

	"github.com/dexadata/dexaflow/internal/agentrpc"
	"github.com/dexadata/dexaflow/internal/domain"
)

// bindWarm binds the fixture's attempt to a warm worker the way a started
// ack does.
func (f *staleHeartbeatFixture) bindWarm(t *testing.T, pod, identity string) {
	t.Helper()
	if err := f.exec.BindWarmAttempt(f.ctx, f.runUUID, "t", f.tryNumber(t), f.attemptEpoch(t), pod, identity); err != nil {
		t.Fatalf("BindWarmAttempt: %v", err)
	}
}

// warmBinding reads back the binding columns.
func (f *staleHeartbeatFixture) warmBinding(t *testing.T) (pod, identity *string) {
	t.Helper()
	if err := f.pg.Pool.QueryRow(f.ctx,
		"SELECT warm_worker_id, warm_worker_identity FROM task_instances WHERE id=$1::uuid", f.tiID).Scan(&pod, &identity); err != nil {
		t.Fatalf("select binding: %v", err)
	}
	return pod, identity
}

// TestBindWarmAttemptRecordsTheWorkerIdentity: the bind writes the stream's
// authenticated identity with the pod name, in one statement.
func TestBindWarmAttemptRecordsTheWorkerIdentity(t *testing.T) {
	f := seedStaleHeartbeat(t, "warm_bind_identity")
	f.bindWarm(t, "warm-pod-1", "warm-pod-1-identity")
	pod, identity := f.warmBinding(t)
	if pod == nil || *pod != "warm-pod-1" || identity == nil || *identity != "warm-pod-1-identity" {
		t.Fatalf("binding = %v, %v; want warm-pod-1 and its identity", pod, identity)
	}
}

// TestListProvisionalInfraFailuresNamesTheWarmWorker: the confirmation pass
// learns which marks are warm-bound without another query.
func TestListProvisionalInfraFailuresNamesTheWarmWorker(t *testing.T) {
	f := seedStaleHeartbeat(t, "warm_list_marks")
	f.sched.SetProvisionalInfraMarks(true)
	f.bindWarm(t, "warm-pod-2", "id-2")
	f.markAgentLost(t)
	marks, err := f.sched.ListProvisionalInfraFailures(f.ctx)
	if err != nil {
		t.Fatalf("ListProvisionalInfraFailures: %v", err)
	}
	for _, m := range marks {
		if m.TaskInstanceID == f.tiID {
			if m.WarmWorkerID != "warm-pod-2" || m.WarmWorkerIdentity != "id-2" {
				t.Fatalf("WarmWorkerID, WarmWorkerIdentity = %q, %q; want warm-pod-2, id-2", m.WarmWorkerID, m.WarmWorkerIdentity)
			}
			return
		}
	}
	t.Fatalf("mark of %s not listed", f.tiID)
}

// TestLateSuccessReportLandsOverItsOwnMark: a SUCCESS report of exactly the
// marked attempt settles success instead of being answered as stale.
func TestLateSuccessReportLandsOverItsOwnMark(t *testing.T) {
	f := overrideFixture(t, "warm_late_success")
	id := f.identityFor(f.tryNumber(t), f.attemptEpoch(t))
	if err := f.exec.ReportState(f.ctx, id, domain.TaskStateSuccess, 0, ""); err != nil {
		t.Fatalf("a late success over its own mark must land, got %v", err)
	}
	f.wantState(t, "after the late report", "success")
	if k := f.failureKind(t); k != nil {
		t.Errorf("the success must clear the infra kind, got %q", *k)
	}
}

// TestLateBranchSuccessCarriesItsDecisionOverTheMark: a branch task's late
// success writes the decision in the same guarded write.
func TestLateBranchSuccessCarriesItsDecisionOverTheMark(t *testing.T) {
	f := overrideFixture(t, "warm_late_branch")
	id := f.identityFor(f.tryNumber(t), f.attemptEpoch(t))
	want := domain.BranchDecision{FollowTaskIDs: []string{"a"}}
	if err := f.exec.ReportBranchSuccess(f.ctx, id, want); err != nil {
		t.Fatalf("a late branch success over its own mark must land, got %v", err)
	}
	f.wantState(t, "after the late branch report", "success")
	var raw []byte
	if err := f.pg.Pool.QueryRow(f.ctx, "SELECT branch_decision FROM task_instances WHERE id=$1::uuid", f.tiID).Scan(&raw); err != nil {
		t.Fatalf("select branch_decision: %v", err)
	}
	var got domain.BranchDecision
	if err := json.Unmarshal(raw, &got); err != nil || len(got.FollowTaskIDs) != 1 || got.FollowTaskIDs[0] != "a" {
		t.Fatalf("branch_decision = %s (%v), want %v", raw, err, want)
	}
}

// TestLateFailedReportOfAWarmAttemptKeepsTheMark: a FAILED report is not
// applied over the mark, even for a warm attempt: the report path also
// carries failures the agent reports for code that never started, a
// watchdog kill or a teardown, which ADR 0116 section 2 leaves to the
// re-place. Only a held outcome, kept because the code exited on its own,
// turns the mark into an application failure.
func TestLateFailedReportOfAWarmAttemptKeepsTheMark(t *testing.T) {
	f := seedStaleHeartbeat(t, "warm_late_failed")
	f.sched.SetProvisionalInfraMarks(true)
	f.bindWarm(t, "warm-pod-3", "id-3")
	f.markAgentLost(t)
	id := f.identityFor(f.tryNumber(t), f.attemptEpoch(t))
	wantStale(t, "a late warm failure", f.exec.ReportState(f.ctx, id, domain.TaskStateFailed, 3, "boom"))
	f.wantState(t, "after the late failure", "failed")
	if f.failureKind(t) == nil {
		t.Fatal("a late FAILED report must leave the infra mark")
	}
}

// TestHeldFailedOutcomeCountsTheTryOverTheMark: a held FAILED outcome over
// its own attempt's mark turns the mark into an application failure with
// the outcome's exit code and reason.
func TestHeldFailedOutcomeCountsTheTryOverTheMark(t *testing.T) {
	f := seedStaleHeartbeat(t, "warm_held_failed")
	f.sched.SetProvisionalInfraMarks(true)
	f.bindWarm(t, "warm-pod-w", "id-w")
	f.markAgentLost(t)
	if got, err := f.exec.ApplyWarmOutcome(f.ctx, f.warmOutcome(t, domain.TaskStateFailed)); err != nil || got != agentrpc.WarmOutcomeApplied {
		t.Fatalf("ApplyWarmOutcome = %v, %v; want applied", got, err)
	}
	f.wantState(t, "after the held failure", "failed")
	if k := f.failureKind(t); k != nil {
		t.Errorf("the failure must clear the infra kind, got %q", *k)
	}
	var code *int32
	var msg *string
	if err := f.pg.Pool.QueryRow(f.ctx, "SELECT exit_code, error_message FROM task_instances WHERE id=$1::uuid", f.tiID).Scan(&code, &msg); err != nil {
		t.Fatalf("select: %v", err)
	}
	if code == nil || *code != 4 || msg == nil || *msg != "kept" {
		t.Errorf("exit_code, error_message = %v, %v; want 4, kept", code, msg)
	}
}

// TestLateReportOverAMarkStaysStaleOutsideItsAttempt: another epoch, a
// dedicated attempt's FAILED, another tenant's token, and a confirmed mark
// keep today's stale answer.
func TestLateReportOverAMarkStaysStaleOutsideItsAttempt(t *testing.T) {
	cases := map[string]struct {
		state   domain.TaskState
		prepare func(t *testing.T, f *staleHeartbeatFixture)
		epoch   int
		tenant  string
	}{
		"another epoch":               {state: domain.TaskStateSuccess, epoch: 1},
		"a dedicated attempt failure": {state: domain.TaskStateFailed},
		"another tenant": {
			state: domain.TaskStateSuccess, tenant: uuid.NewString(),
		},
		"a confirmed mark": {
			state: domain.TaskStateSuccess,
			prepare: func(t *testing.T, f *staleHeartbeatFixture) {
				if ok, err := f.sched.ConfirmInfraFailure(f.ctx, f.tiID, f.tryNumber(t), f.attemptEpoch(t)); err != nil || !ok {
					t.Fatalf("ConfirmInfraFailure ok=%v err=%v", ok, err)
				}
			},
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			f := overrideFixture(t, "warm_late_stale")
			if tc.prepare != nil {
				tc.prepare(t, f)
			}
			id := f.identityFor(f.tryNumber(t), f.attemptEpoch(t)+tc.epoch)
			if tc.tenant != "" {
				id.TenantID = tc.tenant
			}
			wantStale(t, name, f.exec.ReportState(f.ctx, id, tc.state, 1, "late"))
			f.wantState(t, name, "failed")
			if f.failureKind(t) == nil {
				t.Errorf("%s: the mark must stay infra", name)
			}
		})
	}
}

// warmOutcome is the outcome the fixture's bound worker holds for its
// attempt, under the identity bindWarm recorded.
func (f *staleHeartbeatFixture) warmOutcome(t *testing.T, state domain.TaskState) agentrpc.WarmOutcome {
	t.Helper()
	var version string
	if err := f.pg.Pool.QueryRow(f.ctx, "SELECT dag_version_id::text FROM dag_runs WHERE id=$1::uuid", f.runUUID).Scan(&version); err != nil {
		t.Fatalf("select dag_version_id: %v", err)
	}
	return agentrpc.WarmOutcome{
		Attempt:  agentrpc.AttemptKey{RunID: f.runUUID, TaskID: "t", TryNumber: f.tryNumber(t), AttemptEpoch: f.attemptEpoch(t)},
		TenantID: defaultTenantID(), WorkerID: "id-w", PodName: "warm-pod-w", DagVersionID: version,
		State: state, ExitCode: 4, ErrorMessage: "kept",
	}
}

// TestApplyWarmOutcomeSettlesARunningOrMarkedAttempt: a held outcome settles
// a running row as its report would have, a provisionally marked row over
// the mark, and a second copy is acknowledged as applied.
func TestApplyWarmOutcomeSettlesARunningOrMarkedAttempt(t *testing.T) {
	cases := map[string]struct {
		state  domain.TaskState
		marked bool
	}{
		"running success": {state: domain.TaskStateSuccess},
		"running failed":  {state: domain.TaskStateFailed},
		"marked success":  {state: domain.TaskStateSuccess, marked: true},
		"marked failed":   {state: domain.TaskStateFailed, marked: true},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			f := seedStaleHeartbeat(t, "warm_apply")
			f.sched.SetProvisionalInfraMarks(true)
			f.bindWarm(t, "warm-pod-w", "id-w")
			if tc.marked {
				f.markAgentLost(t)
			}
			o := f.warmOutcome(t, tc.state)
			for i, want := range []agentrpc.WarmOutcomeResult{agentrpc.WarmOutcomeApplied, agentrpc.WarmOutcomeApplied} {
				got, err := f.exec.ApplyWarmOutcome(f.ctx, o)
				if err != nil || got != want {
					t.Fatalf("copy %d: ApplyWarmOutcome = %v, %v; want %v", i, got, err, want)
				}
			}
			f.wantState(t, name, string(tc.state))
			if k := f.failureKind(t); k != nil {
				t.Errorf("the outcome must leave no infra kind, got %q", *k)
			}
		})
	}
}

// TestApplyWarmOutcomeGuards: an outcome is dropped, and the row left alone,
// unless the attempt is bound to this pod under this identity and pool, for
// this tenant, try and epoch, and is running or provisionally marked.
func TestApplyWarmOutcomeGuards(t *testing.T) {
	cases := map[string]struct {
		edit    func(o *agentrpc.WarmOutcome)
		prepare func(t *testing.T, f *staleHeartbeatFixture)
		want    string
	}{
		"another pod":      {edit: func(o *agentrpc.WarmOutcome) { o.PodName = "warm-pod-x" }, want: "running"},
		"another identity": {edit: func(o *agentrpc.WarmOutcome) { o.WorkerID = "id-x" }, want: "running"},
		"another pool":     {edit: func(o *agentrpc.WarmOutcome) { o.DagVersionID = uuid.NewString() }, want: "running"},
		"another epoch":    {edit: func(o *agentrpc.WarmOutcome) { o.Attempt.AttemptEpoch++ }, want: "running"},
		"a user's mark": {
			prepare: func(t *testing.T, f *staleHeartbeatFixture) {
				f.markAgentLost(t)
				if err := f.repo.SetTaskInstanceState(f.ctx, "default", f.dagID, f.runID, "t", "success"); err != nil {
					t.Fatalf("SetTaskInstanceState: %v", err)
				}
			},
			want: "success",
		},
		"a confirmed mark": {
			prepare: func(t *testing.T, f *staleHeartbeatFixture) {
				f.markAgentLost(t)
				if ok, err := f.sched.ConfirmInfraFailure(f.ctx, f.tiID, f.tryNumber(t), f.attemptEpoch(t)); err != nil || !ok {
					t.Fatalf("ConfirmInfraFailure ok=%v err=%v", ok, err)
				}
			},
			want: "failed",
		},
		// A user who marked the running attempt failed wrote no exit code: the
		// held FAILED is not the write that settled it.
		"a user's failed mark": {
			prepare: func(t *testing.T, f *staleHeartbeatFixture) {
				if err := f.repo.SetTaskInstanceState(f.ctx, "default", f.dagID, f.runID, "t", "failed"); err != nil {
					t.Fatalf("SetTaskInstanceState: %v", err)
				}
			},
			want: "failed",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			f := seedStaleHeartbeat(t, "warm_apply_guard")
			f.sched.SetProvisionalInfraMarks(true)
			f.bindWarm(t, "warm-pod-w", "id-w")
			if tc.prepare != nil {
				tc.prepare(t, f)
			}
			o := f.warmOutcome(t, domain.TaskStateFailed)
			if tc.edit != nil {
				tc.edit(&o)
			}
			if got, err := f.exec.ApplyWarmOutcome(f.ctx, o); err != nil || got != agentrpc.WarmOutcomeDropped {
				t.Fatalf("ApplyWarmOutcome = %v, %v; want dropped", got, err)
			}
			f.wantState(t, name, tc.want)
		})
	}
}

// TestApplyWarmOutcomeJudgesOnlyAGuardedRow: the outcome's judge runs only
// for a row that passed the guards, and a judge that finds the task gone
// from its spec drops the outcome and leaves the row alone.
func TestApplyWarmOutcomeJudgesOnlyAGuardedRow(t *testing.T) {
	f := seedStaleHeartbeat(t, "warm_apply_judge")
	f.sched.SetProvisionalInfraMarks(true)
	f.bindWarm(t, "warm-pod-w", "id-w")
	judged := 0
	o := f.warmOutcome(t, domain.TaskStateSuccess)
	o.Judge = func(_ context.Context, o agentrpc.WarmOutcome) (agentrpc.WarmOutcome, error) {
		judged++
		return o, fmt.Errorf("%w: task gone", agentrpc.ErrWarmOutcomeGone)
	}
	other := o
	other.TenantID = uuid.NewString()
	if got, err := f.exec.ApplyWarmOutcome(f.ctx, other); err != nil || got != agentrpc.WarmOutcomeDropped || judged != 0 {
		t.Fatalf("another tenant: ApplyWarmOutcome = %v, %v, judged %d; want dropped, unjudged", got, err, judged)
	}
	if got, err := f.exec.ApplyWarmOutcome(f.ctx, o); err != nil || got != agentrpc.WarmOutcomeDropped || judged != 1 {
		t.Fatalf("a task gone: ApplyWarmOutcome = %v, %v, judged %d; want dropped, judged once", got, err, judged)
	}
	f.wantState(t, "after a gone task's outcome", "running")
}
