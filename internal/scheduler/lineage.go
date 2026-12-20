package scheduler

import (
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
)

// LineageEmitter receives the runs the scheduler starts and settles, to emit
// them as OpenLineage events (ADR 0059). Both calls must return at once: the
// emitter queues the event and sends it off the tick, and a full queue drops
// it. Nil (the default) emits nothing.
type LineageEmitter interface {
	// RunStarted is a queued run the scheduler just moved to running.
	RunStarted(run RunState, at time.Time)
	// RunEnded is a run the scheduler just settled in state, with the final
	// state of each of its tasks in run.States.
	RunEnded(run RunState, state domain.DagRunState, at time.Time)
}

// SetLineageEmitter attaches the OpenLineage emitter (optional).
func (s *Scheduler) SetLineageEmitter(e LineageEmitter) { s.lineage = e }
