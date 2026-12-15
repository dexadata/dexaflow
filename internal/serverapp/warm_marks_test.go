package serverapp

import (
	"context"
	"testing"
	"time"

	"k8s.io/client-go/kubernetes/fake"

	"github.com/dexadata/dexaflow/internal/agentrpc"
	"github.com/dexadata/dexaflow/internal/executor"
	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
)

// noWarmPods is a warm fleet with no pod.
type noWarmPods struct{}

func (noWarmPods) ListWarmPods(context.Context) ([]executor.WarmPodInfo, error) { return nil, nil }

// The confirmation pass reads a warm worker's last heartbeat through
// warmBeats (ADR 0116, section 6): the beat carries the worker's capability,
// its own sequence and whether it named the attempt asked about, running or
// held.
func TestWarmBeatsReadTheWorkerRegistry(t *testing.T) {
	reg := agentrpc.NewWorkerRegistry(nil)
	beats := warmBeats{reg: reg}
	running := executor.Attempt{RunID: "run-1", TaskID: "load", TryNumber: 1, AttemptEpoch: 2}
	held := executor.Attempt{RunID: "run-1", TaskID: "save", TryNumber: 3, AttemptEpoch: 1}
	other := executor.Attempt{RunID: "run-2", TaskID: "load", TryNumber: 1, AttemptEpoch: 1}

	if _, ok := beats.WarmWorkerBeat("id-a", "pod-a", running); ok {
		t.Fatal("a worker that sent no heartbeat has a beat")
	}
	reg.RecordHeartbeat("id-a", "pod-a", &agentv1.WorkerRegister{
		Sequence: 7, OutcomeHold: true,
		RunningAttempts: []*agentv1.AttemptRef{{DagRunId: "run-1", TaskId: "load", TryNumber: 1, AttemptEpoch: 2}},
		PendingOutcomes: []*agentv1.PendingOutcome{{Attempt: &agentv1.AttemptRef{DagRunId: "run-1", TaskId: "save", TryNumber: 3, AttemptEpoch: 1}}},
	})
	for _, tc := range []struct {
		name string
		a    executor.Attempt
		want bool
	}{
		{"running", running, true},
		{"held", held, true},
		{"another attempt", other, false},
	} {
		b, ok := beats.WarmWorkerBeat("id-a", "pod-a", tc.a)
		if !ok {
			t.Fatalf("%s: no beat for the pod that sent one", tc.name)
		}
		if b.Names != tc.want || !b.OutcomeHold || b.Sequence != 7 || b.Received != 1 {
			t.Errorf("%s: beat = %+v, want Names %v, OutcomeHold, Sequence 7, Received 1", tc.name, b, tc.want)
		}
	}
	if _, ok := beats.WarmWorkerBeat("id-b", "pod-a", running); ok {
		t.Error("another identity's beat stood in for the pod's own")
	}
	if got := beats.WarmBeatsReceived(); got != 1 {
		t.Errorf("WarmBeatsReceived = %d, want 1", got)
	}
}

// wire turns the warm rule on only when warm pools are: with no registry or
// no fleet the reconciler is left as it was, and with both it adopts the
// leader term on the registry.
func TestWarmMarkEvidenceWiresOnlyWithWarmPools(t *testing.T) {
	rec := executor.NewReconciler(fake.NewClientset(), "dexaflow", nil)
	warmMarkEvidence{}.wire(rec)
	warmMarkEvidence{reg: agentrpc.NewWorkerRegistry(nil)}.wire(rec)

	reg := agentrpc.NewWorkerRegistry(nil)
	start := time.Date(2026, 12, 15, 8, 0, 0, 0, time.UTC)
	termCalls := 0
	term := func() time.Time { termCalls++; return start }
	warmMarkEvidence{reg: reg, fleet: noWarmPods{}, term: term}.wire(rec)
	reg.RecordHeartbeat("id-a", "pod-a", &agentv1.WorkerRegister{Sequence: 1})
	if termCalls == 0 {
		t.Error("the registry does not read the leader term it was wired with")
	}
	if _, ok := reg.LastHeartbeat("id-a", "pod-a"); !ok {
		t.Error("a heartbeat recorded under the wired term is gone")
	}
}
