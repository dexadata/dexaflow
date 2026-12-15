package serverapp

import (
	"time"

	"github.com/dexadata/dexaflow/internal/agentrpc"
	"github.com/dexadata/dexaflow/internal/executor"
)

// warmBeats reads the leader's warm worker registry for the infra
// confirmation pass (ADR 0116, section 6): the registry runs in the agent RPC
// server of this same process, and only the leader serves warm workers.
type warmBeats struct{ reg *agentrpc.WorkerRegistry }

// WarmWorkerBeat returns the last heartbeat podName sent this registry under
// identity, judged for attempt a.
func (b warmBeats) WarmWorkerBeat(identity, podName string, a executor.Attempt) (executor.WarmWorkerBeat, bool) {
	hb, ok := b.reg.LastHeartbeat(identity, podName)
	if !ok {
		return executor.WarmWorkerBeat{}, false
	}
	key := agentrpc.AttemptKey{RunID: a.RunID, TaskID: a.TaskID, TryNumber: a.TryNumber, AttemptEpoch: a.AttemptEpoch}
	return executor.WarmWorkerBeat{
		OutcomeHold: hb.OutcomeHold, Sequence: hb.Sequence, Received: hb.Received, Names: hb.Names(key),
	}, true
}

// WarmBeatsReceived is how many heartbeats the registry has received.
func (b warmBeats) WarmBeatsReceived() uint64 { return b.reg.HeartbeatsReceived() }

// warmMarkEvidence is what makes the confirmation pass wait for a warm-bound
// mark's worker: the registry, the live warm fleet and the leader term. The
// zero value (warm pools off) leaves the pass as it was.
type warmMarkEvidence struct {
	reg   *agentrpc.WorkerRegistry
	fleet executor.WarmPodLister
	term  func() time.Time
}

// wire turns the warm rule on when warm pools are.
func (e warmMarkEvidence) wire(rec *executor.Reconciler) {
	if e.reg == nil || e.fleet == nil {
		return
	}
	if e.term != nil {
		e.reg.SetLeaderTerm(e.term)
	}
	rec.SetWarmMarkEvidence(warmBeats{reg: e.reg}, e.fleet, e.term)
}
