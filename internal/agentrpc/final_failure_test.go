package agentrpc

import (
	"context"
	"testing"

	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/domain"
	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
)

// finalStore is a fakeStore that also records final failures.
type finalStore struct {
	fakeStore
	finals []string
}

func (s *finalStore) ReportFinalFailure(_ context.Context, _ auth.AgentIdentity, _ int, msg string) error {
	s.finals = append(s.finals, msg)
	return s.reportErr
}

func reportFailed(t *testing.T, store Store, final bool) {
	t.Helper()
	srv, a := newServer(store)
	if _, err := srv.ReportState(ctxWithToken(t, a), &agentv1.ReportStateRequest{
		State: agentv1.TaskState_TASK_STATE_FAILED, ExitCode: 1, ErrorMessage: "sensor timed out", Final: final,
	}); err != nil {
		t.Fatalf("ReportState: %v", err)
	}
}

// A final FAILED (AirflowFailException, AirflowSensorTimeout) goes through
// ReportFinalFailure, which spends the retry budget.
func TestFinalFailureReportSpendsTheBudget(t *testing.T) {
	store := &finalStore{}
	reportFailed(t, store, true)
	if len(store.finals) != 1 || store.finals[0] != "sensor timed out" || len(store.reported) != 0 {
		t.Fatalf("finals=%v reported=%v, want the failure through ReportFinalFailure only", store.finals, store.reported)
	}
}

// An ordinary FAILED keeps the plain report, and its retries.
func TestOrdinaryFailureReportKeepsTheBudget(t *testing.T) {
	store := &finalStore{}
	reportFailed(t, store, false)
	if len(store.finals) != 0 || len(store.reported) != 1 || store.reported[0].state != domain.TaskStateFailed {
		t.Fatalf("finals=%v reported=%v, want one plain failure", store.finals, store.reported)
	}
}

// A store that cannot spend the budget records the failure as an ordinary one.
func TestFinalFailureOnAPlainStoreIsAFailure(t *testing.T) {
	store := &fakeStore{}
	reportFailed(t, store, true)
	if len(store.reported) != 1 || store.reported[0].state != domain.TaskStateFailed {
		t.Fatalf("reported=%v, want one failure", store.reported)
	}
}

// A held outcome keeps its final flag, and only a FAILED carries it.
func TestHeldOutcomesCarryFinal(t *testing.T) {
	ref := &agentv1.AttemptRef{DagRunId: "r", TaskId: "t", TryNumber: 1}
	got := heldOutcomes(&agentv1.WorkerRegister{PendingOutcomes: []*agentv1.PendingOutcome{
		{Attempt: ref, State: agentv1.TaskState_TASK_STATE_FAILED, ExitCode: 1, Final: true},
		{Attempt: ref, State: agentv1.TaskState_TASK_STATE_SUCCESS, Final: true},
		{Attempt: ref, State: agentv1.TaskState_TASK_STATE_FAILED, ExitCode: 1},
	}})
	if len(got) != 3 || !got[0].Final || got[1].Final || got[2].Final {
		t.Fatalf("held outcomes = %+v, want only the final FAILED marked", got)
	}
}
