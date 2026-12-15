package executor

import (
	"context"
	"testing"
	"time"

	"k8s.io/client-go/kubernetes/fake"

	"github.com/dexadata/dexaflow/internal/agentrpc"
	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
)

// registryBeats reads a real worker registry, as the server wires it.
type registryBeats struct{ reg *agentrpc.WorkerRegistry }

func (b registryBeats) WarmWorkerBeat(identity, pod string, a Attempt) (WarmWorkerBeat, bool) {
	hb, ok := b.reg.LastHeartbeat(identity, pod)
	if !ok {
		return WarmWorkerBeat{}, false
	}
	key := agentrpc.AttemptKey{RunID: a.RunID, TaskID: a.TaskID, TryNumber: a.TryNumber, AttemptEpoch: a.AttemptEpoch}
	return WarmWorkerBeat{OutcomeHold: hb.OutcomeHold, Sequence: hb.Sequence, Received: hb.Received, Names: hb.Names(key)}, true
}

func (b registryBeats) WarmBeatsReceived() uint64 { return b.reg.HeartbeatsReceived() }

// registryRig is a confirmation pass over a real worker registry, with a
// leader term the test moves and marks the test writes.
type registryRig struct {
	r    *Reconciler
	c    *fakeConfirmer
	reg  *agentrpc.WorkerRegistry
	term time.Time
	seq  uint64
}

func newRegistryRig() *registryRig {
	g := &registryRig{c: &fakeConfirmer{}, reg: agentrpc.NewWorkerRegistry(nil), term: time.Unix(1_700_000_000, 0)}
	termFn := func() time.Time { return g.term }
	g.reg.SetLeaderTerm(termFn)
	g.r = NewReconciler(fake.NewClientset(), "leoflow", &fakeReporter{})
	g.r.SetInfraConfirmer(g.c)
	g.r.SetWarmMarkEvidence(registryBeats{reg: g.reg}, &fakeWarmFleet{pods: []WarmPodInfo{{Name: "warm-pod-1"}}}, termFn)
	return g
}

// beat records the worker's next heartbeat: the attempt held as an outcome
// when held is set, nothing otherwise.
func (g *registryRig) beat(held bool) {
	reg := &agentv1.WorkerRegister{DagVersionId: "dagver-1", PodName: "warm-pod-1", OutcomeHold: true, Sequence: g.seq}
	g.seq++
	if held {
		row := provisionalRow()
		reg.PendingOutcomes = []*agentv1.PendingOutcome{{
			Attempt: &agentv1.AttemptRef{DagRunId: row.DagRunID, TaskId: row.TaskID, TryNumber: int32(row.TryNumber), AttemptEpoch: int64(row.AttemptEpoch)},
			State:   agentv1.TaskState_TASK_STATE_SUCCESS,
		}}
	}
	g.reg.RecordHeartbeat("id-1", "warm-pod-1", reg)
}

// mark writes the reaper's mark of the attempt, bound to warm-pod-1.
func (g *registryRig) mark() {
	row := provisionalRow()
	row.WarmWorkerID, row.WarmWorkerIdentity = "warm-pod-1", "id-1"
	g.c.rows = []ProvisionalInfraFailure{row}
}

func (g *registryRig) sweep() { g.r.confirmInfraMarks(context.Background(), nil) }

func (g *registryRig) confirmed() bool { return len(g.c.confirmed) > 0 }

// TestWarmMarkAfterAMassSilenceFindsTheHeldOutcome: while the agent-lost
// reaper holds its marks the worker keeps re-sending the outcome; the mark
// written once the hold ends stays pending while the heartbeats carry the
// outcome, and is confirmed only by a later heartbeat that holds nothing.
func TestWarmMarkAfterAMassSilenceFindsTheHeldOutcome(t *testing.T) {
	g := newRegistryRig()
	for range 5 {
		g.beat(true)
		g.sweep()
	}
	g.mark()
	for range 3 {
		g.sweep()
		g.beat(true)
	}
	g.sweep()
	if g.confirmed() {
		t.Fatal("a mark must stay pending while its worker holds the attempt's outcome")
	}
	g.beat(false)
	g.sweep()
	if !g.confirmed() {
		t.Fatal("a heartbeat after the mark that holds nothing must confirm it")
	}
}

// TestWarmMarkAfterRegainingLeadershipWaitsForThisTermsHeartbeat: a replica
// that lost leadership and won it back forgets the worker's heartbeats of
// its previous term, so the mark waits for a heartbeat of this term, and
// only a later one decides it.
func TestWarmMarkAfterRegainingLeadershipWaitsForThisTermsHeartbeat(t *testing.T) {
	g := newRegistryRig()
	g.beat(false)
	g.beat(false)
	g.term = g.term.Add(time.Hour)
	g.mark()
	g.sweep()
	g.sweep()
	if g.confirmed() {
		t.Fatal("a heartbeat of the previous term must not decide the mark")
	}
	g.beat(true)
	g.sweep()
	if g.confirmed() {
		t.Fatal("a heartbeat of this term that holds the outcome keeps the mark pending")
	}
	g.beat(false)
	g.sweep()
	if !g.confirmed() {
		t.Fatal("a later heartbeat of this term that holds nothing must confirm the mark")
	}
}
