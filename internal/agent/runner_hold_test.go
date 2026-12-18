package agent

import (
	"context"
	"strings"
	"testing"

	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
	"google.golang.org/grpc/codes"
)

// holdRunner is a warm attempt's Runner over client, whose command exits
// with exitCode.
func holdRunner(client *fakeClient, exitCode int) *Runner {
	r := instantRunner(client)
	r.Cmd = &fakeCmd{exitCode: exitCode}
	r.Sink = NoopLogSink{}
	r.warmAttempt = true
	return r
}

func holdSpec() *agentv1.TaskSpec {
	return &agentv1.TaskSpec{Operator: "bash", Entrypoint: "true", RunId: "run", TaskId: "t", TryNumber: 1, AttemptEpoch: 2}
}

// TestWarmAttemptKeepsASuccessWhoseReportDidNotLand (ADR 0116): the code ran
// and its outputs landed, so the SUCCESS is kept for the worker to re-send.
func TestWarmAttemptKeepsASuccessWhoseReportDidNotLand(t *testing.T) {
	client := &fakeClient{spec: holdSpec(), failReportState: agentv1.TaskState_TASK_STATE_SUCCESS, failReportCode: codes.PermissionDenied}
	r := holdRunner(client, 0)
	_ = r.runOneAttempt(context.Background())
	o := r.unlandedOutcome()
	if o == nil || o.GetState() != agentv1.TaskState_TASK_STATE_SUCCESS {
		t.Fatalf("kept outcome = %v, want SUCCESS", o)
	}
}

// TestWarmAttemptKeepsAFailureOfCodeThatExitedOnItsOwn: a non-zero exit
// whose FAILED report did not land is kept with its exit code and a reason
// cut to 4 KiB.
func TestWarmAttemptKeepsAFailureOfCodeThatExitedOnItsOwn(t *testing.T) {
	client := &fakeClient{spec: holdSpec(), failReportState: agentv1.TaskState_TASK_STATE_FAILED, failReportCode: codes.PermissionDenied}
	r := holdRunner(client, 3)
	r.Cmd = &fakeCmd{exitCode: 3, stdout: strings.Repeat("x", 10)}
	_ = r.runOneAttempt(context.Background())
	o := r.unlandedOutcome()
	if o == nil || o.GetState() != agentv1.TaskState_TASK_STATE_FAILED || o.GetExitCode() != 3 {
		t.Fatalf("kept outcome = %v, want FAILED exit 3", o)
	}
	if len(o.GetErrorMessage()) > maxHeldReasonBytes {
		t.Fatalf("reason length %d over %d", len(o.GetErrorMessage()), maxHeldReasonBytes)
	}
}

// TestWarmAttemptKeepsNothingElse: a report that landed, a dedicated
// attempt, and a failure the agent caused (the task's own timeout) keep
// nothing.
func TestWarmAttemptKeepsNothingElse(t *testing.T) {
	landed := holdRunner(&fakeClient{spec: holdSpec()}, 0)
	_ = landed.runOneAttempt(context.Background())
	if o := landed.unlandedOutcome(); o != nil {
		t.Errorf("a report that landed kept %v", o)
	}

	dedicated := holdRunner(&fakeClient{spec: holdSpec(), failReportState: agentv1.TaskState_TASK_STATE_SUCCESS, failReportCode: codes.PermissionDenied}, 0)
	dedicated.warmAttempt = false
	_ = dedicated.runOneAttempt(context.Background())
	if o := dedicated.unlandedOutcome(); o != nil {
		t.Errorf("a dedicated attempt kept %v", o)
	}

	spec := holdSpec()
	spec.ExecutionTimeoutSeconds = 1
	timedOut := holdRunner(&fakeClient{spec: spec, failReportState: agentv1.TaskState_TASK_STATE_FAILED, failReportCode: codes.PermissionDenied}, 0)
	timedOut.Cmd = &fakeCmd{blockUntilCancel: true}
	_ = timedOut.runOneAttempt(context.Background())
	if o := timedOut.unlandedOutcome(); o != nil {
		t.Errorf("a failure the agent caused kept %v", o)
	}
}
