package storage

import (
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgtype"

	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/scheduler"
	"github.com/dexadata/dexaflow/internal/storage/queries"
)

func pastTestRun(states map[string]domain.TaskState, tasks ...domain.TaskSpec) scheduler.RunState {
	return scheduler.RunState{Tasks: tasks, States: states}
}

// TestWaitsOnPastNow (#2350): only a run with a waiting task still in none
// reads its previous run.
func TestWaitsOnPastNow(t *testing.T) {
	load := domain.TaskSpec{TaskID: "load", DependsOnPast: true}
	other := domain.TaskSpec{TaskID: "other"}
	cases := []struct {
		name string
		run  scheduler.RunState
		want bool
	}{
		{"waiting task in none", pastTestRun(map[string]domain.TaskState{"load": domain.TaskStateNone}, load), true},
		{"waiting task started", pastTestRun(map[string]domain.TaskState{"load": domain.TaskStateQueued}, load), false},
		{"not materialized", pastTestRun(map[string]domain.TaskState{}, load), false},
		{"no waiting task", pastTestRun(map[string]domain.TaskState{"other": domain.TaskStateNone}, other), false},
	}
	for _, c := range cases {
		if got := waitsOnPastNow(c.run); got != c.want {
			t.Errorf("%s: %v, want %v", c.name, got, c.want)
		}
	}
}

// TestPastTaskIDs: the waiting tasks, and the direct children of one with
// wait_for_downstream, each once across candidates.
func TestPastTaskIDs(t *testing.T) {
	runs := []scheduler.RunState{
		pastTestRun(nil,
			domain.TaskSpec{TaskID: "a", WaitForDownstream: true},
			domain.TaskSpec{TaskID: "b", DependsOn: []string{"a"}},
			domain.TaskSpec{TaskID: "c", DependsOn: []string{"b"}},
			domain.TaskSpec{TaskID: "d", DependsOn: []string{"x", "a"}},
		),
		pastTestRun(nil,
			domain.TaskSpec{TaskID: "a", DependsOnPast: true},
			domain.TaskSpec{TaskID: "e", DependsOnPast: true},
			domain.TaskSpec{TaskID: "f", DependsOn: []string{"e"}},
		),
	}
	got := pastTaskIDs(runs, []pastCandidate{{index: 0}, {index: 1}})
	slices.Sort(got)
	if want := []string{"a", "b", "d", "e"}; !slices.Equal(got, want) {
		t.Errorf("pastTaskIDs = %v, want %v", got, want)
	}
}

// TestSinceStartDate: under catchup a previous run before the DAG's
// start_date is dropped; without catchup, or without a start_date, it stays.
func TestSinceStartDate(t *testing.T) {
	at := func(h int) pgtype.Timestamptz {
		return pgtype.Timestamptz{Time: time.Date(2026, 1, 1, h, 0, 0, 0, time.UTC), Valid: true}
	}
	id := func(b byte) pgtype.UUID { return pgtype.UUID{Bytes: [16]byte{b}, Valid: true} }
	byRun := map[pgtype.UUID]pastCandidate{
		id(1): {catchup: true, startDate: at(12)},
		id(2): {catchup: false, startDate: at(12)},
		id(3): {catchup: true},
		id(4): {catchup: true, startDate: at(6)},
	}
	all := []queries.ListPreviousDagRunsRow{
		{RunID: id(1), PreviousLogicalDate: at(10)},
		{RunID: id(2), PreviousLogicalDate: at(10)},
		{RunID: id(3), PreviousLogicalDate: at(10)},
		{RunID: id(4), PreviousLogicalDate: at(10)},
	}
	kept := make([]byte, 0, len(all))
	for _, p := range sinceStartDate(all, byRun) {
		kept = append(kept, p.RunID.Bytes[0])
	}
	if want := []byte{2, 3, 4}; !slices.Equal(kept, want) {
		t.Errorf("kept runs %v, want %v", kept, want)
	}
}

func TestStatesByRun(t *testing.T) {
	r1 := pgtype.UUID{Bytes: [16]byte{1}, Valid: true}
	r2 := pgtype.UUID{Bytes: [16]byte{2}, Valid: true}
	got := statesByRun([]queries.ListPastTaskStatesRow{
		{DagRunID: r1, TaskID: "a", State: queries.TaskStateSuccess},
		{DagRunID: r1, TaskID: "b", State: queries.TaskStateFailed},
		{DagRunID: r2, TaskID: "a", State: queries.TaskStateRunning},
	}, 2)
	if got[r1]["a"] != domain.TaskStateSuccess || got[r1]["b"] != domain.TaskStateFailed || got[r2]["a"] != domain.TaskStateRunning || len(got) != 2 {
		t.Errorf("statesByRun = %v", got)
	}
}

// TestFirstInstanceAsks: only a waiting task with
// ignore_first_depends_on_past, still in none and absent from the previous
// run, asks about earlier instances, and nothing asks behind a queued run.
func TestFirstInstanceAsks(t *testing.T) {
	run := pastTestRun(map[string]domain.TaskState{
		"a": domain.TaskStateNone, "b": domain.TaskStateNone, "c": domain.TaskStateQueued,
		"d": domain.TaskStateNone, "e": domain.TaskStateNone,
	},
		domain.TaskSpec{TaskID: "a", DependsOnPast: true, IgnoreFirstDependsOnPast: true},
		domain.TaskSpec{TaskID: "b", DependsOnPast: true, IgnoreFirstDependsOnPast: true},
		domain.TaskSpec{TaskID: "c", DependsOnPast: true, IgnoreFirstDependsOnPast: true},
		domain.TaskSpec{TaskID: "d", DependsOnPast: true},
		domain.TaskSpec{TaskID: "e", IgnoreFirstDependsOnPast: true},
	)
	past := &scheduler.PastRun{States: map[string]domain.TaskState{"b": domain.TaskStateSuccess}}
	if got := firstInstanceAsks(run, past); !slices.Equal(got, []string{"a"}) {
		t.Errorf("asks = %v, want [a]", got)
	}
	past.Queued = true
	if got := firstInstanceAsks(run, past); got != nil {
		t.Errorf("asks behind a queued run = %v, want none", got)
	}
}
