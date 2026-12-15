package agent

import (
	"sync"
	"time"

	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
	"google.golang.org/protobuf/proto"
)

// The bounds of a held outcome (ADR 0116, sections 2 and 3).
const (
	// maxHeldOutcomes and maxHeldBytes are the hold's caps: at either one the
	// worker withholds SlotFree, so it takes no new work, until an
	// acknowledgement makes room. It never drops an outcome to make room.
	maxHeldOutcomes = 16
	maxHeldBytes    = 64 << 10
	// holdRelativeWait is how long an outcome is kept after the first
	// heartbeat that carried it on a stream a leader accepted, or after the
	// last not-settled notice for it: the control plane's infra confirmation
	// valve (scheduler.InfraConfirmMaxWait), past which a mark is re-placed
	// whatever the worker holds.
	holdRelativeWait = 2 * time.Minute
	// massSilenceValve is the longest the agent-lost reaper holds its marks
	// when much of the fleet goes silent at once
	// (internal/executor/heartbeat_mass_silence.go). An outcome is kept at
	// least this plus holdRelativeWait from the keep, so a mark written once
	// the hold ends still finds it.
	massSilenceValve = 10 * time.Minute
)

// heldOutcome is one kept outcome and its clocks.
type heldOutcome struct {
	msg  *agentv1.PendingOutcome
	key  attemptKey
	size int
	// keptAt starts the absolute cap. clockFrom starts the relative one: the
	// first heartbeat that carried the outcome on a stream a leader accepted,
	// zero until then, moved by every not-settled notice.
	keptAt    time.Time
	clockFrom time.Time
}

// attemptKey identifies an attempt: run, task, try and epoch.
type attemptKey struct {
	run, task  string
	try, epoch int64
}

// keyOf is the key of an AttemptRef.
func keyOf(ref *agentv1.AttemptRef) attemptKey {
	return attemptKey{run: ref.GetDagRunId(), task: ref.GetTaskId(), try: int64(ref.GetTryNumber()), epoch: ref.GetAttemptEpoch()}
}

// outcomeHold is the warm worker's kept outcomes (ADR 0116): the terminal
// outcomes of attempts whose report did not land, re-sent on every heartbeat
// until the control plane acknowledges them or a bound passes, and the
// attempt still running. Safe for the serve loop and the heartbeat to share.
type outcomeHold struct {
	mu      sync.Mutex
	items   []*heldOutcome
	bytes   int
	running *agentv1.AttemptRef
	// absCap is the absolute bound from the keep; limit is the count cap
	// (maxHeldOutcomes, smaller in tests).
	absCap time.Duration
	limit  int
	// relWait is the relative wait: holdRelativeWait, shorter in tests.
	relWait time.Duration
}

// newOutcomeHold builds the hold of a worker whose MaxLifetime is
// maxLifetime: the absolute cap is that lifetime, and never less than the
// mass-silence valve plus the relative wait.
func newOutcomeHold(maxLifetime time.Duration) *outcomeHold {
	absCap := massSilenceValve + holdRelativeWait
	if maxLifetime > absCap {
		absCap = maxLifetime
	}
	return &outcomeHold{absCap: absCap, limit: maxHeldOutcomes, relWait: holdRelativeWait}
}

// keep holds o, whose attempt is set, from now. A copy of an outcome already
// held for the same attempt replaces nothing.
func (h *outcomeHold) keep(o *agentv1.PendingOutcome, now time.Time) {
	if len(o.GetErrorMessage()) > maxHeldReasonBytes {
		o.ErrorMessage = o.GetErrorMessage()[:maxHeldReasonBytes]
	}
	key := keyOf(o.GetAttempt())
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, it := range h.items {
		if it.key == key {
			return
		}
	}
	size := proto.Size(o)
	h.items = append(h.items, &heldOutcome{msg: o, key: key, size: size, keptAt: now})
	h.bytes += size
}

// setRunning records the attempt the worker is running, nil once it ended.
func (h *outcomeHold) setRunning(ref *agentv1.AttemptRef) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.running = ref
}

// pending is the held outcomes, oldest first.
func (h *outcomeHold) pending() []*agentv1.PendingOutcome {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.pendingLocked()
}

// pendingLocked is pending. Requires h.mu.
func (h *outcomeHold) pendingLocked() []*agentv1.PendingOutcome {
	out := make([]*agentv1.PendingOutcome, 0, len(h.items))
	for _, it := range h.items {
		out = append(out, it.msg)
	}
	return out
}

// snapshot is what a heartbeat carries: the held outcomes, oldest first, and
// the attempt still running, read under one lock. Read under two, a
// heartbeat could miss an attempt the serve loop kept and then cleared as
// running in between, name it in neither list, and so confirm its mark.
func (h *outcomeHold) snapshot() (pending []*agentv1.PendingOutcome, running []*agentv1.AttemptRef) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.running != nil {
		running = []*agentv1.AttemptRef{h.running}
	}
	return h.pendingLocked(), running
}

// carried starts the relative clock of every held outcome a heartbeat just
// carried on a stream a leader accepted, if it has not started.
func (h *outcomeHold) carried(now time.Time) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, it := range h.items {
		if it.clockFrom.IsZero() {
			it.clockFrom = now
		}
	}
}

// acknowledge applies acknowledgements: APPLIED and DROPPED drop the
// outcome, NOT_SETTLED restarts its relative clock.
func (h *outcomeHold) acknowledge(acks []*agentv1.OutcomeAck, now time.Time) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, a := range acks {
		key := keyOf(a.GetAttempt())
		switch a.GetKind() {
		case agentv1.OutcomeAckKind_OUTCOME_ACK_KIND_APPLIED, agentv1.OutcomeAckKind_OUTCOME_ACK_KIND_DROPPED:
			h.dropLocked(func(it *heldOutcome) bool { return it.key == key })
		case agentv1.OutcomeAckKind_OUTCOME_ACK_KIND_NOT_SETTLED:
			for _, it := range h.items {
				if it.key == key {
					it.clockFrom = now
				}
			}
		default:
		}
	}
}

// expire drops every outcome past one of its bounds and reports whether it
// dropped any.
func (h *outcomeHold) expire(now time.Time) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.dropLocked(func(it *heldOutcome) bool {
		relative := !it.clockFrom.IsZero() && now.Sub(it.clockFrom) > h.relWait
		return relative || now.Sub(it.keptAt) > h.absCap
	})
}

// dropLocked removes the outcomes drop selects and reports whether it removed
// any. Requires h.mu.
func (h *outcomeHold) dropLocked(drop func(*heldOutcome) bool) bool {
	kept := h.items[:0]
	dropped := false
	for _, it := range h.items {
		if drop(it) {
			h.bytes -= it.size
			dropped = true
			continue
		}
		kept = append(kept, it)
	}
	clear(h.items[len(kept):])
	h.items = kept
	return dropped
}

// holding reports whether any outcome is held.
func (h *outcomeHold) holding() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.items) > 0
}

// full reports whether the hold is at one of its caps.
func (h *outcomeHold) full() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.items) >= h.limit || h.bytes >= maxHeldBytes
}
