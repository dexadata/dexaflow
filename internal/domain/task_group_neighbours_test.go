package domain

import (
	"strings"
	"testing"
)

// A group's recorded neighbours must name declared groups and tasks (#2848).
func TestValidateTaskGroupNeighbours(t *testing.T) {
	base := func() DAGSpec {
		return DAGSpec{
			TaskGroups: []TaskGroupSpec{{GroupID: "a", DownstreamGroupIDs: []string{"b"}}, {GroupID: "b", UpstreamGroupIDs: []string{"a"}, UpstreamTaskIDs: []string{"a.x"}}},
			Tasks:      []TaskSpec{{TaskID: "a.x", TaskGroup: "a"}, {TaskID: "b.y", TaskGroup: "b", DependsOn: []string{"a.x"}}},
		}
	}
	ok := base()
	if err := ok.validateTaskGroups(); err != nil {
		t.Fatalf("valid neighbours refused: %v", err)
	}
	cases := map[string]func(*DAGSpec){
		"upstream_group_ids":   func(d *DAGSpec) { d.TaskGroups[1].UpstreamGroupIDs = []string{"nope"} },
		"downstream_group_ids": func(d *DAGSpec) { d.TaskGroups[0].DownstreamGroupIDs = []string{"a.x"} },
		"upstream_task_ids":    func(d *DAGSpec) { d.TaskGroups[1].UpstreamTaskIDs = []string{"a"} },
		"downstream_task_ids":  func(d *DAGSpec) { d.TaskGroups[0].DownstreamTaskIDs = []string{"gone"} },
	}
	for field, mutate := range cases {
		d := base()
		mutate(&d)
		err := d.validateTaskGroups()
		if err == nil || !strings.Contains(err.Error(), field) {
			t.Errorf("%s: err = %v, want a refusal naming the field", field, err)
		}
	}
}
