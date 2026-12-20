package scheduler

import (
	"context"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
)

type recordingLineage struct {
	started []string
	ended   map[string]domain.DagRunState
}

func (l *recordingLineage) RunStarted(run RunState, _ time.Time) {
	l.started = append(l.started, run.RunID)
}
func (l *recordingLineage) RunEnded(run RunState, state domain.DagRunState, _ time.Time) {
	if l.ended == nil {
		l.ended = map[string]domain.DagRunState{}
	}
	l.ended[run.RunID] = state
}

// The scheduler hands the lineage emitter (ADR 0059) each run it starts and
// each run it settles, and nothing it did not write.
func TestLineageSeesTheRunsTheSchedulerStartsAndSettles(t *testing.T) {
	done := RunState{RunID: "done", DagID: "etl", State: domain.DagRunStateRunning, Tasks: linearTasks(),
		States: map[string]domain.TaskState{"a": domain.TaskStateSuccess, "b": domain.TaskStateSuccess}}
	queued := RunState{RunID: "queued", DagID: "etl", State: domain.DagRunStateQueued, Tasks: linearTasks()}
	store := newFakeStore(done, queued)
	l := &recordingLineage{}
	s := newScheduler(store)
	s.SetLineageEmitter(l)
	if err := s.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(l.started) != 1 || l.started[0] != "queued" {
		t.Errorf("started = %v, want [queued]", l.started)
	}
	if len(l.ended) != 1 || l.ended["done"] != domain.DagRunStateSuccess {
		t.Errorf("ended = %v, want done: success", l.ended)
	}
}

func TestLineageSkipsWritesThatFoundTheRunMovedOn(t *testing.T) {
	store := newFakeStore(
		exhaustedFailedRun("r1"),
		RunState{RunID: "q", DagID: "etl", State: domain.DagRunStateQueued, Tasks: linearTasks()},
	)
	store.finalizeSuperseded = map[string]bool{"r1": true}
	store.startSuperseded = map[string]bool{"q": true}
	l := &recordingLineage{}
	s := newScheduler(store)
	s.SetLineageEmitter(l)
	if err := s.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(l.started) != 0 || len(l.ended) != 0 {
		t.Errorf("superseded writes reached the emitter: started %v, ended %v", l.started, l.ended)
	}
}
