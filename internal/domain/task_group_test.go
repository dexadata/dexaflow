package domain

import (
	"reflect"
	"strings"
	"testing"
	"time"
)

func groupedSpec(groups []TaskGroupSpec, tasks ...TaskSpec) *DAGSpec {
	return &DAGSpec{
		SchemaVersion: "1.0", DagID: "g", DagVersion: "v1", Image: "img:v1",
		TaskGroups: groups, Tasks: tasks,
	}
}

// TestTaskGroupsAreAcceptedAtRegistration: the parser's output for nested
// groups (#2338) registers: dotted task ids, task_group on each task, parents
// declared before their children.
func TestTaskGroupsAreAcceptedAtRegistration(t *testing.T) {
	spec := groupedSpec(
		[]TaskGroupSpec{
			{GroupID: "sales", Tooltip: "per table"},
			{GroupID: "sales.load", Parent: "sales", UIColor: "#fff", UIFgColor: "#000"},
		},
		TaskSpec{TaskID: "sales.load.copy", Type: TaskTypeBash, Entrypoint: "true", TaskGroup: "sales.load"},
		TaskSpec{TaskID: "sales.check", Type: TaskTypeBash, Entrypoint: "true", TaskGroup: "sales", DependsOn: []string{"sales.load.copy"}},
		TaskSpec{TaskID: "done", Type: TaskTypeBash, Entrypoint: "true", DependsOn: []string{"sales.check"}},
	)
	if err := spec.Validate(); err != nil {
		t.Fatalf("Validate() = %v, want nil", err)
	}
}

func TestTaskGroupRefusals(t *testing.T) {
	task := func(id, group string) TaskSpec {
		return TaskSpec{TaskID: id, Type: TaskTypeBash, Entrypoint: "true", TaskGroup: group}
	}
	cases := []struct {
		name   string
		spec   *DAGSpec
		phrase string
	}{
		{"duplicate group", groupedSpec([]TaskGroupSpec{{GroupID: "a"}, {GroupID: "a"}}, task("a.x", "a")),
			`group "a" is declared more than once`},
		{"group shares a task id", groupedSpec([]TaskGroupSpec{{GroupID: "x"}}, task("x", "")),
			`group "x" has the id of a task`},
		{"unknown parent", groupedSpec([]TaskGroupSpec{{GroupID: "a.b", Parent: "a"}}, task("a.b.x", "a.b")),
			`group "a.b" has parent "a", which is not declared before it`},
		{"parent declared after", groupedSpec([]TaskGroupSpec{{GroupID: "a.b", Parent: "a"}, {GroupID: "a"}}, task("a.b.x", "a.b")),
			`group "a.b" has parent "a", which is not declared before it`},
		{"self parent", groupedSpec([]TaskGroupSpec{{GroupID: "a", Parent: "a"}}, task("a.x", "a")),
			`group "a" has parent "a", which is not declared before it`},
		{"unknown task group", groupedSpec(nil, task("a.x", "a")),
			`task "a.x" is in group "a", which is not declared`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.spec.Validate()
			if err == nil || !strings.Contains(err.Error(), tc.phrase) {
				t.Fatalf("Validate() = %v, want an error containing %q", err, tc.phrase)
			}
		})
	}
}

// TestTaskIDPatternAllowsGroupPrefix: a group-prefixed id is valid; an empty
// segment or a leading dot is not.
func TestTaskIDPatternAllowsGroupPrefix(t *testing.T) {
	for _, id := range []string{"a.b", "a.b.c-d", "load_1.x"} {
		if err := groupedSpec(nil, TaskSpec{TaskID: id, Type: TaskTypeBash, Entrypoint: "true"}).Validate(); err != nil {
			t.Errorf("task id %q: Validate() = %v, want nil", id, err)
		}
	}
	for _, id := range []string{".a", "a.", "a..b", "-a"} {
		if err := groupedSpec(nil, TaskSpec{TaskID: id, Type: TaskTypeBash, Entrypoint: "true"}).Validate(); err == nil {
			t.Errorf("task id %q: Validate() = nil, want a schema error", id)
		}
	}
}

// A group's roots are its tasks, nested groups included, with no upstream in
// the group, as Airflow's TaskGroup.roots (#2349).
func TestTaskGroupRoots(t *testing.T) {
	d := DAGSpec{
		TaskGroups: []TaskGroupSpec{{GroupID: "load"}, {GroupID: "load.inner", Parent: "load"}, {GroupID: "empty"}},
		Tasks: []TaskSpec{
			{TaskID: "gate"},
			{TaskID: "load.a", TaskGroup: "load", DependsOn: []string{"gate"}},
			{TaskID: "load.b", TaskGroup: "load", DependsOn: []string{"load.a"}},
			{TaskID: "load.inner.c", TaskGroup: "load.inner", DependsOn: []string{"gate"}},
			{TaskID: "load.inner.d", TaskGroup: "load.inner", DependsOn: []string{"load.a"}},
		},
	}
	got := d.TaskGroupRoots()
	want := map[string][]string{
		"load":       {"load.a", "load.inner.c"},
		"load.inner": {"load.inner.c", "load.inner.d"},
		"empty":      {},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("roots = %v, want %v", got, want)
	}
	if (&DAGSpec{}).TaskGroupRoots() != nil {
		t.Error("a DAG with no group has no roots map")
	}
}

// TaskGroupLeaves is TaskGroupRoots read downstream: the tasks of the group or
// of a group nested in it that no task of the group depends on (#2979).
func TestTaskGroupLeaves(t *testing.T) {
	d := DAGSpec{
		TaskGroups: []TaskGroupSpec{{GroupID: "load"}, {GroupID: "load.inner", Parent: "load"}, {GroupID: "empty"}},
		Tasks: []TaskSpec{
			{TaskID: "gate"},
			{TaskID: "load.a", TaskGroup: "load", DependsOn: []string{"gate"}},
			{TaskID: "load.b", TaskGroup: "load", DependsOn: []string{"load.a"}},
			{TaskID: "load.inner.c", TaskGroup: "load.inner", DependsOn: []string{"gate"}},
			{TaskID: "load.inner.d", TaskGroup: "load.inner", DependsOn: []string{"load.a", "load.inner.c"}},
			{TaskID: "after", DependsOn: []string{"load.b", "load.inner.d"}},
		},
	}
	got := d.TaskGroupLeaves()
	want := map[string][]string{
		"load":       {"load.b", "load.inner.d"},
		"load.inner": {"load.inner.d"},
		"empty":      {},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("leaves = %v, want %v", got, want)
	}
	if (&DAGSpec{}).TaskGroupLeaves() != nil {
		t.Error("a DAG with no group has no leaves map")
	}
}

// Validation refuses a parent cycle, but the member walk must still end on
// one: a spec read from an older store or built in a test can carry it.
func TestTaskGroupMembersEndsOnAParentCycle(t *testing.T) {
	d := DAGSpec{
		TaskGroups: []TaskGroupSpec{{GroupID: "a", Parent: "b"}, {GroupID: "b", Parent: "a"}},
		Tasks:      []TaskSpec{{TaskID: "a.t", TaskGroup: "a"}},
	}
	done := make(chan map[string][]string, 1)
	go func() { done <- d.TaskGroupLeaves() }()
	select {
	case got := <-done:
		want := map[string][]string{"a": {"a.t"}, "b": {"a.t"}}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("leaves = %v, want %v", got, want)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the member walk did not end on a parent cycle")
	}
}
