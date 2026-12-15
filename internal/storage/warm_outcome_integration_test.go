//go:build integration

// Package storage_test: a warm attempt's outcome survives a lost report (ADR
// 0116, #1610). A late report of an attempt lands over a provisional infra
// mark of exactly that attempt, and the binding records the worker's
// authenticated identity.
package storage_test

import (
	"encoding/json"
	"testing"

	"github.com/google/uuid"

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
			if m.WarmWorkerID != "warm-pod-2" {
				t.Fatalf("WarmWorkerID = %q, want warm-pod-2", m.WarmWorkerID)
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

// TestLateFailedReportOfAWarmAttemptCountsTheTry: a warm attempt's FAILED
// report over its own mark turns the mark into an application failure.
func TestLateFailedReportOfAWarmAttemptCountsTheTry(t *testing.T) {
	f := seedStaleHeartbeat(t, "warm_late_failed")
	f.sched.SetProvisionalInfraMarks(true)
	f.bindWarm(t, "warm-pod-3", "id-3")
	f.markAgentLost(t)
	id := f.identityFor(f.tryNumber(t), f.attemptEpoch(t))
	if err := f.exec.ReportState(f.ctx, id, domain.TaskStateFailed, 3, "boom"); err != nil {
		t.Fatalf("a late failure of a warm attempt over its own mark must land, got %v", err)
	}
	f.wantState(t, "after the late failure", "failed")
	if k := f.failureKind(t); k != nil {
		t.Errorf("the failure must clear the infra kind, got %q", *k)
	}
	var code *int32
	var msg *string
	if err := f.pg.Pool.QueryRow(f.ctx, "SELECT exit_code, error_message FROM task_instances WHERE id=$1::uuid", f.tiID).Scan(&code, &msg); err != nil {
		t.Fatalf("select: %v", err)
	}
	if code == nil || *code != 3 || msg == nil || *msg != "boom" {
		t.Errorf("exit_code, error_message = %v, %v; want 3, boom", code, msg)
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
