package agentrpc

import (
	"time"

	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
)

// WorkerHeartbeat is the last WorkerRegister a warm worker's pod sent this
// leader (ADR 0116, section 6): what the confirmation pass reads to tell a
// warm-bound infra mark whose worker may still hold the attempt's outcome
// from one whose worker says it holds nothing for it.
type WorkerHeartbeat struct {
	// Sequence is the worker's own heartbeat number; it only grows within
	// one pod.
	Sequence uint64
	// OutcomeHold is the worker's capability flag. A worker that does not
	// set it sends neither a sequence nor the two lists.
	OutcomeHold bool
	// Running are the attempts the worker is still running or still
	// retrying the report of; Pending are the outcomes it holds.
	Running []AttemptKey
	Pending []AttemptKey
	// Received numbers the heartbeats this registry received, across every
	// pod, from 1: a heartbeat with a higher number arrived later.
	Received uint64
}

// Names reports whether the heartbeat names k in either list.
func (h WorkerHeartbeat) Names(k AttemptKey) bool {
	for _, a := range h.Running {
		if a == k {
			return true
		}
	}
	for _, a := range h.Pending {
		if a == k {
			return true
		}
	}
	return false
}

// heartbeatRecord is a WorkerHeartbeat with the time the registry stored it,
// for pruning.
type heartbeatRecord struct {
	beat WorkerHeartbeat
	at   time.Time
}

// heartbeatRetention is how long the registry keeps the last heartbeat of a
// pod that stopped sending them. A warm-bound mark waits at most
// InfraConfirmMaxWait (2 minutes) for its worker, so a record this old is
// never the one a pending mark needs; a pod with no record simply waits for
// its next heartbeat, as after a leader change.
const heartbeatRetention = 15 * time.Minute

// heartbeatOf reads a WorkerRegister into the record the registry keeps.
func heartbeatOf(reg *agentv1.WorkerRegister) WorkerHeartbeat {
	hb := WorkerHeartbeat{Sequence: reg.GetSequence(), OutcomeHold: reg.GetOutcomeHold()}
	for _, ref := range reg.GetRunningAttempts() {
		if k, ok := attemptRefKey(ref); ok {
			hb.Running = append(hb.Running, k)
		}
	}
	for _, p := range reg.GetPendingOutcomes() {
		if k, ok := attemptRefKey(p.GetAttempt()); ok {
			hb.Pending = append(hb.Pending, k)
		}
	}
	return hb
}

// workerPod keys a heartbeat record: the stream's authenticated identity and
// the pod name it registered with. pod_name is a locator the worker states,
// not a credential, so a worker that claims another's pod name records under
// its own identity and never stands in for the other.
type workerPod struct {
	identity, pod string
}

// RecordHeartbeat stores reg as the last heartbeat of podName on a stream
// authenticated as identity. A worker with no pod name cannot be matched to
// an attempt's binding and is not recorded. Records older than
// heartbeatRetention are pruned on the way.
func (r *WorkerRegistry) RecordHeartbeat(identity, podName string, reg *agentv1.WorkerRegister) {
	if podName == "" || identity == "" {
		return
	}
	hb := heartbeatOf(reg)
	term := r.currentTerm()
	r.mu.Lock()
	defer r.mu.Unlock()
	r.syncTermLocked(term)
	now := r.now()
	if r.beats == nil {
		r.beats = map[workerPod]heartbeatRecord{}
	}
	if now.Sub(r.beatsPruned) > time.Minute {
		for k, rec := range r.beats {
			if now.Sub(rec.at) > heartbeatRetention {
				delete(r.beats, k)
			}
		}
		r.beatsPruned = now
	}
	r.beatsReceived++
	hb.Received = r.beatsReceived
	r.beats[workerPod{identity: identity, pod: podName}] = heartbeatRecord{beat: hb, at: now}
}

// LastHeartbeat returns the last heartbeat podName sent this registry on a
// stream authenticated as identity, also after that stream ended. ok is
// false when there is none (or none within heartbeatRetention).
func (r *WorkerRegistry) LastHeartbeat(identity, podName string) (WorkerHeartbeat, bool) {
	term := r.currentTerm()
	r.mu.Lock()
	defer r.mu.Unlock()
	r.syncTermLocked(term)
	rec, ok := r.beats[workerPod{identity: identity, pod: podName}]
	return rec.beat, ok
}

// HeartbeatsReceived is the Received number the next heartbeat will exceed:
// a heartbeat with a higher one arrived after this call.
func (r *WorkerRegistry) HeartbeatsReceived() uint64 {
	term := r.currentTerm()
	r.mu.Lock()
	defer r.mu.Unlock()
	r.syncTermLocked(term)
	return r.beatsReceived
}

// SetLeaderTerm makes the heartbeats belong to a leader term: term returns
// the start of this replica's current leadership, and a change of it drops
// every heartbeat and restarts their numbering, so a replica that lost
// leadership and won it back starts as empty as a new leader (ADR 0116,
// section 6). Unset, heartbeats are kept across terms.
func (r *WorkerRegistry) SetLeaderTerm(term func() time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.leaderTerm = term
}

// currentTerm reads the leader term outside the registry's lock; zero when
// none is wired.
func (r *WorkerRegistry) currentTerm() time.Time {
	r.mu.Lock()
	term := r.leaderTerm
	r.mu.Unlock()
	if term == nil {
		return time.Time{}
	}
	return term()
}

// syncTermLocked drops the heartbeats of a previous term. Requires r.mu.
func (r *WorkerRegistry) syncTermLocked(term time.Time) {
	if term.Equal(r.beatsTerm) {
		return
	}
	r.beats, r.beatsReceived, r.beatsTerm = nil, 0, term
}
