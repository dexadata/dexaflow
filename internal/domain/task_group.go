package domain

import "fmt"

// validateTaskGroups refuses a task_groups list the parser never writes: a
// repeated group id, a group id that is also a task id (Airflow keeps both in
// one namespace), a parent not declared before its child (which also rules
// out a cycle), and a task in an undeclared group.
func (d *DAGSpec) validateTaskGroups() error {
	tasks := make(map[string]struct{}, len(d.Tasks))
	for _, t := range d.Tasks {
		tasks[t.TaskID] = struct{}{}
	}
	groups := make(map[string]struct{}, len(d.TaskGroups))
	for _, g := range d.TaskGroups {
		if _, dup := groups[g.GroupID]; dup {
			return fmt.Errorf("task group %q is declared more than once", g.GroupID)
		}
		if _, clash := tasks[g.GroupID]; clash {
			return fmt.Errorf("task group %q has the id of a task; a group and a task cannot share an id", g.GroupID)
		}
		if _, ok := groups[g.Parent]; g.Parent != "" && !ok {
			return fmt.Errorf("task group %q has parent %q, which is not declared before it", g.GroupID, g.Parent)
		}
		groups[g.GroupID] = struct{}{}
	}
	for _, t := range d.Tasks {
		if _, ok := groups[t.TaskGroup]; t.TaskGroup != "" && !ok {
			return fmt.Errorf("task %q is in group %q, which is not declared in task_groups", t.TaskID, t.TaskGroup)
		}
	}
	for _, g := range d.TaskGroups {
		if err := groupNeighbours(g, groups, tasks); err != nil {
			return err
		}
	}
	return nil
}

// groupNeighbours refuses a group whose recorded neighbours (#2848) name a
// group or task the DAG does not declare.
func groupNeighbours(g TaskGroupSpec, groups, tasks map[string]struct{}) error {
	for _, ids := range []struct {
		field string
		ids   []string
		in    map[string]struct{}
	}{
		{"upstream_group_ids", g.UpstreamGroupIDs, groups},
		{"downstream_group_ids", g.DownstreamGroupIDs, groups},
		{"upstream_task_ids", g.UpstreamTaskIDs, tasks},
		{"downstream_task_ids", g.DownstreamTaskIDs, tasks},
	} {
		for _, id := range ids.ids {
			if _, ok := ids.in[id]; !ok {
				return fmt.Errorf("task group %q lists %q in %s, which the DAG does not declare", g.GroupID, id, ids.field)
			}
		}
	}
	return nil
}

// TaskGroupRoots maps each task group of the DAG to its root tasks, as
// Airflow's TaskGroup.roots: the tasks in the group or in a group nested in
// it that depend on no task of the group, in the DAG's task order. A branch
// that chooses a group id follows these tasks (#2349). Nil when the DAG
// declares no group.
func (d *DAGSpec) TaskGroupRoots() map[string][]string {
	if len(d.TaskGroups) == 0 {
		return nil
	}
	parent := make(map[string]string, len(d.TaskGroups))
	for _, g := range d.TaskGroups {
		parent[g.GroupID] = g.Parent
	}
	// members[g] holds every task of g and of the groups nested in it.
	members := make(map[string]map[string]bool, len(d.TaskGroups))
	for _, t := range d.Tasks {
		for g, seen := t.TaskGroup, 0; g != "" && seen <= len(d.TaskGroups); g, seen = parent[g], seen+1 {
			if members[g] == nil {
				members[g] = map[string]bool{}
			}
			members[g][t.TaskID] = true
		}
	}
	roots := make(map[string][]string, len(d.TaskGroups))
	for _, g := range d.TaskGroups {
		in := members[g.GroupID]
		out := []string{}
		for _, t := range d.Tasks {
			if !in[t.TaskID] {
				continue
			}
			inner := false
			for _, up := range t.DependsOn {
				if in[up] {
					inner = true
					break
				}
			}
			if !inner {
				out = append(out, t.TaskID)
			}
		}
		roots[g.GroupID] = out
	}
	return roots
}
