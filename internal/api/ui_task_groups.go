package api

import (
	"context"
	"strings"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
)

// The grid and graph show Airflow task groups (#2338, #2753) the way Airflow
// 3.3 does: a group is a node whose children are its tasks and inner groups,
// labeled by its own id without the parent's prefix, and the grid stream adds
// one row per group that aggregates the states of every task under it. Edges
// stay between tasks; the UI folds them onto a closed group itself. A group is
// display only: it changes nothing in how its tasks run.

// uiTreeNode is one node of the task tree: a task (task set) or a group.
type uiTreeNode struct {
	id       string
	label    string
	task     *domain.TaskSpec
	group    *domain.TaskGroupSpec
	children []*uiTreeNode
}

// taskLabel is the task's id without its group's prefix, as Airflow labels a
// task in a group (sales.load shows as load).
func taskLabel(t domain.TaskSpec) string {
	if t.TaskGroup != "" {
		if rest, ok := strings.CutPrefix(t.TaskID, t.TaskGroup+"."); ok && rest != "" {
			return rest
		}
	}
	return t.TaskID
}

// groupLabel is the group's id without its parent's prefix.
func groupLabel(g domain.TaskGroupSpec) string {
	if g.Parent != "" {
		if rest, ok := strings.CutPrefix(g.GroupID, g.Parent+"."); ok && rest != "" {
			return rest
		}
	}
	return g.GroupID
}

// buildUITree nests the topologically sorted tasks under their groups. A group
// takes the place of its first task in that order, so groups and tasks keep the
// order a flat list would have. A task whose group is not declared stays at the
// top level.
func buildUITree(spec domain.DAGSpec) []*uiTreeNode {
	groups := make(map[string]*domain.TaskGroupSpec, len(spec.TaskGroups))
	for i := range spec.TaskGroups {
		groups[spec.TaskGroups[i].GroupID] = &spec.TaskGroups[i]
	}
	var roots []*uiTreeNode
	made := make(map[string]*uiTreeNode, len(groups))
	// container returns the children slice a node of group gid goes into,
	// creating the group's node (and its parents') on first use.
	var container func(gid string) *[]*uiTreeNode
	container = func(gid string) *[]*uiTreeNode {
		g, ok := groups[gid]
		if gid == "" || !ok {
			return &roots
		}
		if n, ok := made[gid]; ok {
			return &n.children
		}
		n := &uiTreeNode{id: g.GroupID, label: groupLabel(*g), group: g}
		made[gid] = n
		parent := container(g.Parent)
		*parent = append(*parent, n)
		return &n.children
	}
	for _, t := range topoSortTasks(spec.Tasks) {
		task := t
		into := container(task.TaskGroup)
		*into = append(*into, &uiTreeNode{id: task.TaskID, label: taskLabel(task), task: &task})
	}
	return roots
}

// gridNodes renders the tree as Airflow 3.3 GridNodeResponse values.
func gridNodes(tree []*uiTreeNode) []gridNodeDTO {
	out := make([]gridNodeDTO, 0, len(tree))
	for _, n := range tree {
		node := gridNodeDTO{ID: n.id, Label: n.label}
		if n.group != nil {
			kids := gridNodes(n.children)
			node.Children = &kids
		}
		out = append(out, node)
	}
	return out
}

// structureNodes renders the tree as Airflow 3.3 graph NodeResponse values. A
// group node is a "task" node with children, is_mapped false and its tooltip,
// as Airflow serves it.
func structureNodes(tree []*uiTreeNode) []structureNodeDTO {
	out := make([]structureNodeDTO, 0, len(tree))
	for _, n := range tree {
		if n.group != nil {
			kids := structureNodes(n.children)
			mapped := false
			tooltip := n.group.Tooltip
			out = append(out, structureNodeDTO{
				ID: n.id, Label: n.label, Type: "task", Children: &kids,
				IsMapped: &mapped, Tooltip: &tooltip,
			})
			continue
		}
		// The operator class, as Airflow's graph shows under the task name
		// (#2847), not the Dexaflow task type.
		op := n.task.OperatorName()
		out = append(out, structureNodeDTO{ID: n.id, Label: n.label, Type: "task", Operator: &op})
	}
	return out
}

// taskStatePriority is Airflow's state_priority: a group shows the first of
// these states that any task under it has.
var taskStatePriority = []domain.TaskState{
	domain.TaskStateFailed,
	domain.TaskStateUpstreamFailed,
	domain.TaskStateUpForRetry,
	domain.TaskStateUpForReschedule,
	domain.TaskStateRunning,
	"restarting",
	domain.TaskStateDeferred,
	"awaiting_input",
	domain.TaskStateQueued,
	domain.TaskStateScheduled,
	domain.TaskStateNone,
	domain.TaskStateSuccess,
	domain.TaskStateSkipped,
	domain.TaskStateRemoved,
}

// groupSummaryIndex knows, for one DAG, the chain of groups each task is in.
// Its zero value has no groups and adds nothing to the stream.
type groupSummaryIndex struct {
	order  []domain.TaskGroupSpec
	parent map[string]string
	ofTask map[string]string
}

// summaryGroups reads the DAG's current groups for the grid stream. It reads
// nothing when no run has rows (the stream then has no rows to group) and
// returns no groups when the spec cannot be read, so the task rows still flow.
func summaryGroups(ctx context.Context, specs DagSpecReader, tenant, dagID string, hasRows bool) groupSummaryIndex {
	if specs == nil || !hasRows {
		return groupSummaryIndex{}
	}
	spec, err := specs.GetCurrentSpec(ctx, tenant, dagID)
	if err != nil || len(spec.TaskGroups) == 0 {
		return groupSummaryIndex{}
	}
	idx := groupSummaryIndex{
		order:  spec.TaskGroups,
		parent: make(map[string]string, len(spec.TaskGroups)),
		ofTask: make(map[string]string, len(spec.Tasks)),
	}
	for _, g := range spec.TaskGroups {
		idx.parent[g.GroupID] = g.Parent
	}
	for _, t := range spec.Tasks {
		if t.TaskGroup != "" {
			idx.ofTask[t.TaskID] = t.TaskGroup
		}
	}
	return idx
}

// fingerprint hashes the groups and the group of each task, for the stream's
// ETag. Tasks are folded in with XOR so map order does not matter.
func (idx groupSummaryIndex) fingerprint() uint64 {
	h := uint64(fnvOffset64)
	for _, g := range idx.order {
		h = fnvString(fnvString(h, g.GroupID), g.Parent)
	}
	var tasks uint64
	for task, in := range idx.ofTask {
		tasks ^= fnvString(fnvString(fnvOffset64, task), in)
	}
	return fnvUint(h, tasks)
}

// groupAgg accumulates one group's row.
type groupAgg struct {
	states   map[string]int
	minStart *time.Time
	maxEnd   *time.Time
}

// summaries returns one row per group for a run's task aggregates: the
// highest-priority state of the tasks under it (inner groups included), their
// state counts, the earliest start and the latest end. A run with no rows
// gets no group rows.
func (idx groupSummaryIndex) summaries(tasks map[string]*taskAgg, number *int) []lightTISummaryDTO {
	if len(idx.order) == 0 || len(tasks) == 0 {
		return nil
	}
	aggs := make(map[string]*groupAgg, len(idx.order))
	for _, g := range idx.order {
		aggs[g.GroupID] = &groupAgg{states: map[string]int{}}
	}
	for _, a := range tasks {
		state := string(a.state)
		if state == "" {
			state = string(domain.TaskStateNone)
		}
		for gid, hops := idx.ofTask[a.taskID], 0; gid != "" && hops <= len(idx.order); gid, hops = idx.parent[gid], hops+1 {
			g, ok := aggs[gid]
			if !ok {
				break
			}
			g.states[state]++
			g.minStart = earliest(g.minStart, a.minStart)
			g.maxEnd = latestOf(g.maxEnd, a.maxEnd)
		}
	}
	out := make([]lightTISummaryDTO, 0, len(idx.order))
	for _, g := range idx.order {
		a := aggs[g.GroupID]
		out = append(out, lightTISummaryDTO{
			TaskID:           g.GroupID,
			TaskDisplayName:  g.GroupID,
			State:            stateOrNil(aggregateState(a.states)),
			ChildStates:      a.states,
			MinStartDate:     a.minStart,
			MaxEndDate:       a.maxEnd,
			DagVersionNumber: number,
		})
	}
	return out
}

// aggregateState picks the group's state from its tasks' state counts.
func aggregateState(counts map[string]int) domain.TaskState {
	for _, s := range taskStatePriority {
		if counts[string(s)] > 0 {
			return s
		}
	}
	return domain.TaskStateNone
}
