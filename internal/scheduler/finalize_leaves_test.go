package scheduler

import (
	"testing"

	"github.com/dexadata/dexaflow/internal/domain"
)

// branchJoin is the DAG of #3097: br (branch) >> [a, b] >> join
// (none_failed_min_one_success) >> tail.
func branchJoin() []domain.TaskSpec {
	return []domain.TaskSpec{
		{TaskID: "br", Type: domain.TaskTypePython},
		{TaskID: "a", Type: domain.TaskTypePython, DependsOn: []string{"br"}},
		{TaskID: "b", Type: domain.TaskTypePython, DependsOn: []string{"br"}},
		{TaskID: "join", Type: domain.TaskTypePython, DependsOn: []string{"a", "b"}, TriggerRule: "none_failed_min_one_success"},
		{TaskID: "tail", Type: domain.TaskTypePython, DependsOn: []string{"join"}},
	}
}

// The run's final state comes from its leaf tasks, as Airflow 3 decides it
// (dagrun.py, _tis_for_dagrun_state, #3097): every task terminal, a leaf
// failed or upstream_failed fails the run, and leaves that all succeeded or
// were skipped make it a success, whatever a task in the middle ended in.
func TestFinalizeRunDecidesByTheLeaves(t *testing.T) {
	S, F, U, K, R := domain.TaskStateSuccess, domain.TaskStateFailed, domain.TaskStateUpstreamFailed, domain.TaskStateSkipped, domain.TaskStateRemoved
	cleanup := []domain.TaskSpec{
		{TaskID: "work", Type: domain.TaskTypePython},
		{TaskID: "cleanup", Type: domain.TaskTypePython, DependsOn: []string{"work"}, TriggerRule: "all_done"},
	}
	twoLeaves := []domain.TaskSpec{
		{TaskID: "a", Type: domain.TaskTypePython},
		{TaskID: "b", Type: domain.TaskTypePython, DependsOn: []string{"a"}},
		{TaskID: "c", Type: domain.TaskTypePython, DependsOn: []string{"a"}},
	}
	cases := []struct {
		name   string
		tasks  []domain.TaskSpec
		states map[string]domain.TaskState
		want   domain.DagRunState
	}{
		{"the #3097 reproduction: failed middle, successful leaf", branchJoin(),
			map[string]domain.TaskState{"br": F, "a": U, "b": U, "join": S, "tail": S}, domain.DagRunStateSuccess},
		{"an all_done cleanup leaf after a failure", cleanup,
			map[string]domain.TaskState{"work": F, "cleanup": S}, domain.DagRunStateSuccess},
		{"a failed leaf", cleanup,
			map[string]domain.TaskState{"work": S, "cleanup": F}, domain.DagRunStateFailed},
		{"an upstream_failed leaf", linear(),
			map[string]domain.TaskState{"a": F, "b": U}, domain.DagRunStateFailed},
		{"one failed leaf of two", twoLeaves,
			map[string]domain.TaskState{"a": S, "b": S, "c": F}, domain.DagRunStateFailed},
		{"skipped leaves count as success", twoLeaves,
			map[string]domain.TaskState{"a": S, "b": K, "c": S}, domain.DagRunStateSuccess},
		{"a removed leaf is not counted", twoLeaves,
			map[string]domain.TaskState{"a": S, "b": R, "c": S}, domain.DagRunStateSuccess},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, done := FinalizeRun(st(tc.tasks, tc.states))
			if !done || got != tc.want {
				t.Fatalf("FinalizeRun = (%q, %v), want (%q, true)", got, done, tc.want)
			}
		})
	}
}

// A run still waits while any task, leaf or not, is active or retriable:
// only the decision once everything settled moved to the leaves.
func TestFinalizeRunStillWaitsForEveryTask(t *testing.T) {
	run := st(branchJoin(), map[string]domain.TaskState{
		"br": domain.TaskStateFailed, "a": domain.TaskStateRunning, "b": domain.TaskStateUpstreamFailed,
		"join": domain.TaskStateSuccess, "tail": domain.TaskStateSuccess,
	})
	if got, done := FinalizeRun(run); done {
		t.Fatalf("FinalizeRun = (%q, true) while a runs, want not done", got)
	}
	run = st(branchJoin(), map[string]domain.TaskState{
		"br": domain.TaskStateFailed, "a": domain.TaskStateUpstreamFailed, "b": domain.TaskStateUpstreamFailed,
		"join": domain.TaskStateSuccess, "tail": domain.TaskStateSuccess,
	})
	run.Tries, run.MaxTries = map[string]int{"br": 1}, map[string]int{"br": 2}
	if got, done := FinalizeRun(run); done {
		t.Fatalf("FinalizeRun = (%q, true) while br has a retry left, want not done", got)
	}
}
