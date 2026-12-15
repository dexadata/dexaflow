package executor

import (
	"context"
	"log/slog"
	"time"
)

// WarmWorkerBeat is what the leader's worker registry last heard from a warm
// worker's pod, as the confirmation pass reads it (ADR 0116, section 6).
type WarmWorkerBeat struct {
	// OutcomeHold is the worker's capability flag: it keeps an outcome whose
	// report did not land and re-sends it until the control plane takes it.
	OutcomeHold bool
	// Sequence is the worker's own heartbeat number.
	Sequence uint64
	// Received numbers the heartbeat among all the registry received.
	Received uint64
	// Names reports whether the heartbeat named the attempt asked about,
	// still running or with its outcome held.
	Names bool
}

// WarmWorkerBeats is the narrow seam onto the leader's warm worker registry,
// in the same process: the last heartbeat a pod sent under the identity an
// attempt was bound with, judged for that attempt, and how many heartbeats
// the registry has received.
type WarmWorkerBeats interface {
	WarmWorkerBeat(identity, podName string, a Attempt) (WarmWorkerBeat, bool)
	WarmBeatsReceived() uint64
}

// SetWarmMarkEvidence makes the confirmation pass wait for a warm-bound
// mark's worker (ADR 0116, section 6): beats is the worker registry, fleet
// the live warm pod set the warm-worker-lost reaper reads, and term the start
// of this replica's leadership, whose change drops the baselines. Unset, a
// warm-bound mark is confirmed like any other.
func (r *Reconciler) SetWarmMarkEvidence(beats WarmWorkerBeats, fleet WarmPodLister, term func() time.Time) {
	r.warmBeats, r.warmFleet, r.warmTerm = beats, fleet, term
}

// warmMarkBaseline is what the pass saw of a mark's worker the first time it
// saw the mark in this leader term: the worker's sequence when the registry
// had a heartbeat of it, else the registry's received count.
type warmMarkBaseline struct {
	hasSequence bool
	sequence    uint64
	received    uint64
}

// warmMarkWaits is the confirmation pass's memory of warm-bound marks for
// one leader term.
type warmMarkWaits struct {
	term      time.Time
	baselines map[Attempt]warmMarkBaseline
}

// warmMarkSweep is the per-sweep view the warm rule needs: the live warm pod
// set, read once, or ok=false when it could not be read.
type warmMarkSweep struct {
	live map[string]bool
	ok   bool
}

// beginWarmMarkSweep starts the warm rule for one sweep over marks: it drops
// the baselines of a previous leader term and of marks no longer listed, and
// lists the live fleet when a warm-bound mark needs it.
func (r *Reconciler) beginWarmMarkSweep(ctx context.Context, marks []ProvisionalInfraFailure) warmMarkSweep {
	if r.warmBeats == nil {
		return warmMarkSweep{}
	}
	var term time.Time
	if r.warmTerm != nil {
		term = r.warmTerm()
	}
	if r.warmWaits.baselines == nil || !term.Equal(r.warmWaits.term) {
		r.warmWaits = warmMarkWaits{term: term, baselines: map[Attempt]warmMarkBaseline{}}
	}
	listed := make(map[Attempt]bool, len(marks))
	warm := false
	for _, m := range marks {
		if m.WarmWorkerID != "" {
			listed[m.Attempt()] = true
			warm = true
		}
	}
	for a := range r.warmWaits.baselines {
		if !listed[a] {
			delete(r.warmWaits.baselines, a)
		}
	}
	if !warm || r.warmFleet == nil {
		return warmMarkSweep{}
	}
	pods, err := r.warmFleet.ListWarmPods(ctx)
	if err != nil {
		slog.WarnContext(ctx, "listing warm pods for the infra confirmation pass; warm-bound marks wait", "error", err)
		return warmMarkSweep{}
	}
	return warmMarkSweep{live: viewWarmFleet(pods).live, ok: true}
}

// warmMarkPending reports whether a warm-bound mark must stay provisional
// because its worker may still hold the attempt's outcome. It is false for a
// dedicated mark, with the warm rule unwired, for an attempt bound without a
// worker identity (no held outcome can be applied to it), for a worker whose pod is gone,
// for a worker that did not set outcome_hold, and once a heartbeat newer
// than the mark's baseline names the attempt in neither of its lists.
func (r *Reconciler) warmMarkPending(sw warmMarkSweep, m ProvisionalInfraFailure) bool {
	if m.WarmWorkerID == "" || m.WarmWorkerIdentity == "" || r.warmBeats == nil {
		return false
	}
	if !sw.ok {
		return true
	}
	if !sw.live[m.WarmWorkerID] {
		return false
	}
	a := m.Attempt()
	beat, has := r.warmBeats.WarmWorkerBeat(m.WarmWorkerIdentity, m.WarmWorkerID, a)
	base, seen := r.warmWaits.baselines[a]
	if !seen {
		r.warmWaits.baselines[a] = warmMarkBaseline{hasSequence: has, sequence: beat.Sequence, received: r.warmBeats.WarmBeatsReceived()}
		return !has || beat.OutcomeHold
	}
	if !has {
		return true
	}
	if !beat.OutcomeHold {
		return false
	}
	newer := beat.Received > base.received
	if base.hasSequence {
		newer = beat.Sequence > base.sequence
	}
	return !newer || beat.Names
}
