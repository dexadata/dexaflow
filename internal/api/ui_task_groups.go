package api

import (
	"context"
	"sort"
	"strings"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
)

// The grid and graph show Airflow task groups (#2338, #2753) the way Airflow
// 3.3 does: a group is a node whose children are its tasks and inner groups,
// labeled by its own id without the parent's prefix, and the grid stream adds
// one row per group that aggregates the states of every task under it. Edges
// run between tasks, except those wired to a group itself, which run through
// the group's join nodes as in Airflow (#2848); the UI folds them onto a
// closed group itself. A group is display only: it changes nothing in how its
// tasks run.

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
			// The proxy nodes the group's edges run through, after its
			// children, as Airflow's task_group_to_dict appends them (#2848).
			if len(n.group.UpstreamGroupIDs) > 0 || len(n.group.UpstreamTaskIDs) > 0 {
				kids = append(kids, structureNodeDTO{ID: upstreamJoinID(n.group.GroupID), Type: "join"})
			}
			if len(n.group.DownstreamGroupIDs) > 0 || len(n.group.DownstreamTaskIDs) > 0 {
				kids = append(kids, structureNodeDTO{ID: downstreamJoinID(n.group.GroupID), Type: "join"})
			}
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

// upstreamJoinID and downstreamJoinID are the ids of a group's join nodes, as
// Airflow names them.
func upstreamJoinID(groupID string) string   { return groupID + ".upstream_join_id" }
func downstreamJoinID(groupID string) string { return groupID + ".downstream_join_id" }

type graphEdge struct{ source, target string }

// graphEdges is the graph's edge list, as Airflow's dag_edges builds it: the
// dependencies between tasks, except that an edge into or out of a group
// recorded on the group (group >> group, task >> group, group >> task) runs
// through the group's join nodes instead of from every leaf to every root
// (#2848). A DAG compiled before the groups recorded their neighbours keeps
// its task to task edges.
func graphEdges(spec domain.DAGSpec) []structureEdgeDTO {
	sorted := topoSortTasks(spec.Tasks)
	known := make(map[string]bool, len(sorted))
	for _, t := range sorted {
		known[t.TaskID] = true
	}
	var edges []graphEdge
	for _, t := range sorted {
		deps := append([]string(nil), t.DependsOn...)
		sort.Strings(deps)
		for _, dep := range deps {
			if known[dep] {
				edges = append(edges, graphEdge{dep, t.TaskID})
			}
		}
	}
	add, skip := groupJoinEdges(spec, known)
	out := make([]structureEdgeDTO, 0, len(edges)+len(add))
	seen := make(map[graphEdge]bool, len(edges)+len(add))
	for _, e := range edges {
		if !skip[e] && !seen[e] {
			seen[e] = true
			out = append(out, structureEdgeDTO{SourceID: e.source, TargetID: e.target})
		}
	}
	extra := make([]graphEdge, 0, len(add))
	for e := range add {
		if !skip[e] && !seen[e] {
			extra = append(extra, e)
		}
	}
	sort.Slice(extra, func(i, j int) bool {
		if extra[i].source != extra[j].source {
			return extra[i].source < extra[j].source
		}
		return extra[i].target < extra[j].target
	})
	for _, e := range extra {
		out = append(out, structureEdgeDTO{SourceID: e.source, TargetID: e.target})
	}
	return out
}

// groupJoinEdges is the collect_edges step of Airflow's dag_edges: the edges
// through the join nodes to add, and the task level edges they replace.
func groupJoinEdges(spec domain.DAGSpec, known map[string]bool) (add, skip map[graphEdge]bool) {
	add, skip = map[graphEdge]bool{}, map[graphEdge]bool{}
	if len(spec.TaskGroups) == 0 {
		return add, skip
	}
	roots, leaves := groupRootsAndLeaves(spec)
	declared := make(map[string]bool, len(spec.TaskGroups))
	for _, g := range spec.TaskGroups {
		declared[g.GroupID] = true
	}
	for _, g := range spec.TaskGroups {
		down := downstreamJoinID(g.GroupID)
		up := upstreamJoinID(g.GroupID)
		for _, target := range g.DownstreamGroupIDs {
			if !declared[target] {
				continue
			}
			targetUp := upstreamJoinID(target)
			add[graphEdge{down, targetUp}] = true
			for _, leaf := range leaves[g.GroupID] {
				add[graphEdge{leaf, down}] = true
				for _, root := range roots[target] {
					skip[graphEdge{leaf, root}] = true
				}
				skip[graphEdge{leaf, targetUp}] = true
			}
			for _, root := range roots[target] {
				add[graphEdge{targetUp, root}] = true
				skip[graphEdge{down, root}] = true
			}
		}
		for _, target := range g.DownstreamTaskIDs {
			if !known[target] {
				continue
			}
			add[graphEdge{down, target}] = true
			for _, leaf := range leaves[g.GroupID] {
				add[graphEdge{leaf, down}] = true
				skip[graphEdge{leaf, target}] = true
			}
		}
		for _, source := range g.UpstreamTaskIDs {
			if !known[source] {
				continue
			}
			add[graphEdge{source, up}] = true
			for _, root := range roots[g.GroupID] {
				add[graphEdge{up, root}] = true
				skip[graphEdge{source, root}] = true
			}
		}
	}
	return add, skip
}

// groupRootsAndLeaves maps each group to its roots (tasks of the group, nested
// groups included, with no upstream in the group) and its leaves (no
// downstream in the group), in the DAG's task order.
func groupRootsAndLeaves(spec domain.DAGSpec) (roots, leaves map[string][]string) {
	roots = spec.TaskGroupRoots()
	parent := make(map[string]string, len(spec.TaskGroups))
	for _, g := range spec.TaskGroups {
		parent[g.GroupID] = g.Parent
	}
	members := make(map[string]map[string]bool, len(spec.TaskGroups))
	for _, t := range spec.Tasks {
		for g, seen := t.TaskGroup, 0; g != "" && seen <= len(spec.TaskGroups); g, seen = parent[g], seen+1 {
			if members[g] == nil {
				members[g] = map[string]bool{}
			}
			members[g][t.TaskID] = true
		}
	}
	leaves = make(map[string][]string, len(spec.TaskGroups))
	for _, g := range spec.TaskGroups {
		in := members[g.GroupID]
		upstreamInGroup := map[string]bool{}
		for _, t := range spec.Tasks {
			if !in[t.TaskID] {
				continue
			}
			for _, dep := range t.DependsOn {
				if in[dep] {
					upstreamInGroup[dep] = true
				}
			}
		}
		out := []string{}
		for _, t := range spec.Tasks {
			if in[t.TaskID] && !upstreamInGroup[t.TaskID] {
				out = append(out, t.TaskID)
			}
		}
		leaves[g.GroupID] = out
	}
	return roots, leaves
}
