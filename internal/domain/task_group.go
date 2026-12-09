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
	return nil
}
