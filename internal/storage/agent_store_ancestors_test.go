package storage

import (
	"slices"
	"testing"

	"github.com/dexadata/dexaflow/internal/domain"
)

// TestXComAncestors covers the tasks whose return value ti.xcom_pull may read
// beyond the direct upstreams (#2566): a grandparent, the ancestors across a
// fan-in, each once and in the DAG's task order, and none for a root task or
// a task whose upstreams are roots.
func TestXComAncestors(t *testing.T) {
	spec := domain.DAGSpec{Tasks: []domain.TaskSpec{
		{TaskID: "run"},
		{TaskID: "extract"},
		{TaskID: "check", DependsOn: []string{"run"}},
		{TaskID: "load", DependsOn: []string{"extract", "run"}},
		{TaskID: "report", DependsOn: []string{"check", "load"}},
		{TaskID: "sibling", DependsOn: []string{"run"}},
	}}
	byID := map[string]domain.TaskSpec{}
	for _, task := range spec.Tasks {
		byID[task.TaskID] = task
	}
	for _, tc := range []struct {
		task string
		want []string
	}{
		{"run", nil},
		{"check", nil},
		{"load", nil},
		{"report", []string{"run", "extract"}},
		{"sibling", nil},
	} {
		got := xcomAncestors(byID[tc.task], spec)
		if !slices.Equal(got, tc.want) {
			t.Errorf("xcomAncestors(%s) = %v, want %v", tc.task, got, tc.want)
		}
	}
}
