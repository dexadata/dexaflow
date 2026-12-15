package scheduler

import (
	"slices"

	"github.com/dexadata/dexaflow/internal/domain"
)

// TaskGraph is the index-addressed form of a run's task list: each task_id
// resolved to a position, and each task's upstreams resolved to positions, so
// the planner and dispatch look tasks up in O(1) instead of scanning the list.
//
// A graph depends only on the task list (ids and dependencies), which is
// immutable per dag_version, so the store builds it the first time the
// scheduler reads a version and every run of that version shares it read-only. A graph built for
// one task list must only be used with a list of the same ids in the same
// order; PlanRun falls back to building one when RunState.Graph is nil.
//
// Positions mirror the map-keyed planner this replaced: a task_id that appears
// more than once (compile validation rejects that, but the planner never
// trusted it) shares one state slot, the slot of its first occurrence; lookup
// returns that first occurrence, and its upstreams are those of its last
// occurrence.
type TaskGraph struct {
	// index maps a task_id to the position of its first occurrence.
	index map[string]int
	// slot maps each position to its task_id's first-occurrence position, the
	// key every per-task planner row is addressed by.
	slot []int
	// upstreamIDs holds, per slot, the upstream task_ids; upstream holds their
	// slots, -1 for an upstream outside the task list (its state is then read
	// from RunState.States, as the map-keyed planner did).
	upstreamIDs [][]string
	upstream    [][]int
	// branches holds the slots of the tasks that carry a BranchSpec (ADR
	// 0064), latest_only tasks included (#2348), and downstream each slot's
	// direct children. downstream is also built for a task with
	// wait_for_downstream (#2350). Both stay nil for a DAG with neither, so
	// the planner pays nothing for them.
	branches   []int
	downstream [][]int
}

// NewTaskGraph indexes a task list. It is O(T + E) and allocation-bounded by
// the list, so building it once per version is cheap.
func NewTaskGraph(tasks []domain.TaskSpec) *TaskGraph {
	n := len(tasks)
	g := &TaskGraph{
		index:       make(map[string]int, n),
		slot:        make([]int, n),
		upstreamIDs: make([][]string, n),
		upstream:    make([][]int, n),
	}
	for i, t := range tasks {
		first, seen := g.index[t.TaskID]
		if !seen {
			g.index[t.TaskID] = i
			first = i
		}
		g.slot[i] = first
	}
	edges := 0
	for _, t := range tasks {
		edges += len(t.DependsOn)
	}
	// One backing array for every task's upstream slots keeps the graph at a
	// constant number of allocations however wide the DAG is.
	flat := make([]int, edges)
	// wait_for_downstream (#2350) reads a task's direct children too.
	waitsDownstream := false
	for i, t := range tasks {
		s := g.slot[i]
		deps := flat[:len(t.DependsOn):len(t.DependsOn)]
		flat = flat[len(t.DependsOn):]
		for j, dep := range t.DependsOn {
			if p, ok := g.index[dep]; ok {
				deps[j] = p
			} else {
				deps[j] = -1
			}
		}
		g.upstreamIDs[s] = t.DependsOn
		g.upstream[s] = deps
		if _, branch := domain.BranchSpecOf(t); branch && i == s {
			g.branches = append(g.branches, s)
		}
		waitsDownstream = waitsDownstream || t.WaitForDownstream
	}
	if len(g.branches) > 0 || waitsDownstream {
		g.indexChildren()
	}
	return g
}

// indexChildren builds downstream, each slot's direct children, from the
// upstream slots.
func (g *TaskGraph) indexChildren() {
	g.downstream = make([][]int, len(g.slot))
	for s, deps := range g.upstream {
		for _, p := range deps {
			if p >= 0 && !slices.Contains(g.downstream[p], s) {
				g.downstream[p] = append(g.downstream[p], s)
			}
		}
	}
}

// children returns the slots of the direct children of taskID, nil when the
// graph keeps none: only a DAG with a branch task or a task with
// wait_for_downstream (#2350) needs them.
func (g *TaskGraph) children(taskID string) []int {
	s, ok := g.index[taskID]
	if !ok || g.downstream == nil {
		return nil
	}
	return g.downstream[s]
}

// Lookup returns the position of the task with the given id (its first
// occurrence), or false when the task is not in the list.
func (g *TaskGraph) Lookup(taskID string) (int, bool) {
	i, ok := g.index[taskID]
	return i, ok
}

// taskGraph returns the run's prebuilt graph, or builds one when the run
// carries none (or one that cannot belong to its task list).
func (r *RunState) taskGraph() *TaskGraph {
	if r.Graph != nil && len(r.Graph.slot) == len(r.Tasks) {
		return r.Graph
	}
	return NewTaskGraph(r.Tasks)
}
