package execution

import (
	"context"
	"time"
)

// ReapPageSize is how many candidates a paged reaper list returns per sweep.
// It bounds one sweep's work after a long outage, as the old fixed LIMIT did.
const ReapPageSize = 100

// ReapCursor is a keyset position in a reaper's candidate list: the time the
// list orders by (started_at for pod-lost, queued_at for dispatch-lost) and the
// task instance id that breaks ties. The zero cursor is the start of the list.
//
// A list that always returned the oldest ReapPageSize rows let that many live
// attempts hide a lost one behind them forever (R-07, #1597): every sweep
// deferred the same live rows and never reached the rest. The reapers now keep
// a cursor across sweeps and ask for the page after it.
type ReapCursor struct {
	At time.Time
	ID string
}

// IsZero reports whether the cursor is the start of the list.
func (c ReapCursor) IsZero() bool { return c.At.IsZero() && c.ID == "" }

// After reports whether a row at c comes after the cursor o in (time, id)
// order. Task instance ids are canonical lowercase UUIDs, whose text order is
// their byte order, the order Postgres sorts uuid in.
func (c ReapCursor) After(o ReapCursor) bool {
	if !c.At.Equal(o.At) {
		return c.At.After(o.At)
	}
	return c.ID > o.ID
}

// ReapCandidate is one running dag run the reaper is considering, with the
// timestamp of its most recent observable activity (max of the run's started_at
// and its task instances' started_at / ended_at). The reaper compares the gap
// from this stamp to "now" against a stall threshold; a non-zero gap larger
// than the threshold means the run is orphaned and should be failed.
type ReapCandidate struct {
	RunID        string
	DagID        string
	LastActivity time.Time
}

// AgentLostCandidate is one task instance in `running` whose agent may have
// gone silent, with the timestamp of its most recent heartbeat. The reaper
// compares the gap from this stamp to "now" against a stall threshold; a
// non-zero gap larger than the threshold means the agent is presumed gone
// and the TI is failed with reason "agent_lost".
type AgentLostCandidate struct {
	TaskInstanceID string
	TenantID       string
	DagRunID       string
	DagID          string
	TaskID         string
	// TryNumber is the attempt the candidate row is on, so the reaper can
	// tear down EXACTLY that attempt's pod after failing it (#474). A retry
	// bumps try_number in place and dispatches a new pod with a new
	// try-number label, so pinning it here means a newer live attempt's pod
	// can never be deleted by mistake.
	TryNumber int
	// AttemptEpoch is the epoch the row's current execution was dispatched
	// with (ADR 0051 amendment). The mark and the pod teardown are pinned to it
	// as well as to TryNumber, so a row re-placed or re-dispatched between the
	// list and the write is a different attempt and is left alone.
	AttemptEpoch int
	// StartedAt is when the attempt entered running (zero when unknown). The
	// reaper measures LastHeartbeat from it against
	// auth.max_attempt_credential_lifetime: an attempt that went silent past the
	// ceiling stopped getting its credential renewed, so its silence is the
	// credential lapsing, not a lost agent (#1461).
	StartedAt     time.Time
	LastHeartbeat time.Time
}

// Attempt is the execution this candidate names, for the pod teardown.
func (c AgentLostCandidate) Attempt() Attempt {
	return Attempt{RunID: c.DagRunID, TaskID: c.TaskID, TryNumber: c.TryNumber, AttemptEpoch: c.AttemptEpoch}
}

// PodLostCandidate is one task instance in `running` whose backing pod may have
// vanished — deleted, evicted, OOM-killed, or lost with its node — before any
// other reaper could catch it. RunningSince is when the TI entered `running`;
// the reaper only checks pod liveness once the TI has been running past a grace
// period, so a just-dispatched TI whose pod is still materializing is never
// reaped on a transient "no pod yet".
type PodLostCandidate struct {
	TaskInstanceID string
	DagRunID       string
	DagID          string
	TaskID         string
	// TryNumber pins the best-effort pod delete to exactly this attempt, so a
	// retry's newer pod is never touched (same invariant as the #474 teardown).
	TryNumber int
	// AttemptEpoch is the epoch the row's current execution was dispatched
	// with (ADR 0051 amendment). The mark and the pod teardown are pinned to it
	// as well as to TryNumber, so a row re-placed or re-dispatched between the
	// list and the write is a different attempt and is left alone.
	AttemptEpoch int
	RunningSince time.Time
	// Heartbeated reports whether the attempt has heartbeated at least once.
	// Pod-lost ignores it; Lite uses it to judge an agent that died before its
	// first heartbeat, which agent-lost never lists (#916).
	Heartbeated bool
	// TenantID locates the attempt's log stream for the killed marker: pod_lost
	// on Kubernetes, and the agent_lost one Lite writes when it fails a
	// never-heartbeated attempt.
	TenantID string
}

// Attempt is the execution this candidate names, for the presence reads and
// the pod teardown.
func (c PodLostCandidate) Attempt() Attempt {
	return Attempt{RunID: c.DagRunID, TaskID: c.TaskID, TryNumber: c.TryNumber, AttemptEpoch: c.AttemptEpoch}
}

// StaleQueuedCandidate is one task instance in `queued` whose dispatch may
// have been lost — typically because the scheduler crashed mid-tick between
// committing the scheduled→queued transition and actually dispatching the TI
// to an executor. The reaper compares the gap from QueuedAt to "now" against
// a dispatch-lost threshold; a non-zero gap larger than the threshold means
// the dispatch is presumed gone and the TI is failed with reason
// `dispatch_lost`. This unblocks the orphan-run reaper, which keeps stuck
// runs out of its candidate set as long as any TI looks active (#202).
type StaleQueuedCandidate struct {
	TaskInstanceID string
	DagRunID       string
	// TenantID names the attempt's log stream for a start_expired marker.
	TenantID string
	DagID    string
	TaskID   string
	// TryNumber is the attempt the queued row is on, so a best-effort pod
	// delete after the mark targets exactly that attempt's pod (#474).
	TryNumber int
	// AttemptEpoch is the epoch the row's current execution was dispatched
	// with (ADR 0051 amendment). The mark and the pod teardown are pinned to it
	// as well as to TryNumber, so a row re-placed or re-dispatched between the
	// list and the write is a different attempt and is left alone.
	AttemptEpoch int
	QueuedAt     time.Time
	// WarmWorkerID is the warm pod durably bound to this attempt (ADR 0058
	// N1d-a2), or "" for a dedicated task or a warm attempt not yet acked. When
	// set AND the worker is in the live warm-pod set, the dispatch-lost reaper
	// DEFERS: the warm worker holds this attempt and is merely slow to transition
	// queued->running, so failing it would double-run the task (review finding
	// H3). A warm attempt has no task pod, so the existing pod-presence gate
	// cannot protect it — this warm check is what does.
	WarmWorkerID string
}

// Attempt is the execution this candidate names, for the presence reads and
// the pod teardown.
func (c StaleQueuedCandidate) Attempt() Attempt {
	return Attempt{RunID: c.DagRunID, TaskID: c.TaskID, TryNumber: c.TryNumber, AttemptEpoch: c.AttemptEpoch}
}

// HeartbeatFleet counts the running attempts that have heartbeated at least
// once (Total) and, of those, the ones whose last heartbeat is older than the
// cut-off the reaper asked about (Stale).
type HeartbeatFleet struct {
	Total int
	Stale int
}

// HeartbeatFleetCounter is the optional store seam of the mass-silence guard.
// A HeartbeatReapStore that also implements it gets the guard; one that does
// not keeps the reaper's behavior from before the guard.
type HeartbeatFleetCounter interface {
	// CountHeartbeatFleet counts the running attempts with a heartbeat, and
	// those whose last heartbeat is before staleBefore.
	CountHeartbeatFleet(ctx context.Context, staleBefore time.Time) (HeartbeatFleet, error)
}

// DefaultDispatchLostThreshold is how long a task may stay queued without its
// attempt starting before the dispatch-lost reaper presumes the dispatch lost.
// The buffered dispatcher bounds its own wait from it.
const DefaultDispatchLostThreshold = 3 * time.Minute

// Cursor is the candidate's keyset position in the running list.
func (c PodLostCandidate) Cursor() ReapCursor {
	return ReapCursor{At: c.RunningSince, ID: c.TaskInstanceID}
}

// Cursor is the candidate's keyset position in the queued list.
func (c StaleQueuedCandidate) Cursor() ReapCursor {
	return ReapCursor{At: c.QueuedAt, ID: c.TaskInstanceID}
}
