package api

import (
	"context"
	"net/http"
	"sort"

	"github.com/gin-gonic/gin"

	"github.com/dexadata/dexaflow/internal/domain"
)

// CrossDagDependencyReader lists the cross-DAG tasks of a tenant (ADR 0103,
// #2344), the source of the DAG dependencies view.
type CrossDagDependencyReader interface {
	CrossDagDependencies(ctx context.Context, tenant string) ([]domain.CrossDagDependency, error)
}

// dependencyGraph builds Airflow 3's /ui/dependencies graph from the
// cross-DAG tasks, with Airflow's node ids: dag:<dag_id> for a DAG, and
// <type>:<source dag>:<target dag>:<task_id> for the task between them, where
// the type is sensor for an external_wait and trigger for a trigger_dag_run.
// An external_wait sits on the edge from the DAG it waits on to its own DAG,
// a trigger on the edge from its DAG to the DAG it triggers.
func dependencyGraph(deps []domain.CrossDagDependency) structureDataDTO {
	nodes := map[string]structureNodeDTO{}
	edges := map[[2]string]bool{}
	addDag := func(id string) string {
		key := "dag:" + id
		if _, ok := nodes[key]; !ok {
			nodes[key] = structureNodeDTO{ID: key, Label: id, Type: "dag"}
		}
		return key
	}
	for _, d := range deps {
		if d.OtherDagID == "" {
			continue
		}
		var kind, source, target string
		switch d.Type {
		case domain.TaskTypeExternalWait:
			kind, source, target = "sensor", d.OtherDagID, d.DagID
		case domain.TaskTypeTriggerDagRun:
			kind, source, target = "trigger", d.DagID, d.OtherDagID
		default:
			continue
		}
		id := kind + ":" + source + ":" + target + ":" + d.TaskID
		nodes[id] = structureNodeDTO{ID: id, Label: d.TaskID, Type: kind}
		edges[[2]string{addDag(source), id}] = true
		edges[[2]string{id, addDag(target)}] = true
	}
	out := structureDataDTO{Nodes: make([]structureNodeDTO, 0, len(nodes)), Edges: make([]structureEdgeDTO, 0, len(edges))}
	for _, n := range nodes {
		out.Nodes = append(out.Nodes, n)
	}
	for e := range edges {
		out.Edges = append(out.Edges, structureEdgeDTO{SourceID: e[0], TargetID: e[1]})
	}
	sort.Slice(out.Nodes, func(i, j int) bool { return out.Nodes[i].ID < out.Nodes[j].ID })
	sort.Slice(out.Edges, func(i, j int) bool {
		if out.Edges[i].SourceID != out.Edges[j].SourceID {
			return out.Edges[i].SourceID < out.Edges[j].SourceID
		}
		return out.Edges[i].TargetID < out.Edges[j].TargetID
	})
	return out
}

// connectedTo keeps the part of g connected to node, edges taken both ways,
// as Airflow does for node_id. ok is false when node is not in g.
func connectedTo(g structureDataDTO, node string) (structureDataDTO, bool) {
	adj := map[string][]string{}
	for _, e := range g.Edges {
		adj[e.SourceID] = append(adj[e.SourceID], e.TargetID)
		adj[e.TargetID] = append(adj[e.TargetID], e.SourceID)
	}
	found := false
	for _, n := range g.Nodes {
		if n.ID == node {
			found = true
		}
	}
	if !found {
		return structureDataDTO{}, false
	}
	seen := map[string]bool{node: true}
	queue := []string{node}
	for len(queue) > 0 {
		n := queue[0]
		queue = queue[1:]
		for _, m := range adj[n] {
			if !seen[m] {
				seen[m] = true
				queue = append(queue, m)
			}
		}
	}
	out := structureDataDTO{Nodes: []structureNodeDTO{}, Edges: []structureEdgeDTO{}}
	for _, n := range g.Nodes {
		if seen[n.ID] {
			out.Nodes = append(out.Nodes, n)
		}
	}
	for _, e := range g.Edges {
		if seen[e.SourceID] {
			out.Edges = append(out.Edges, e)
		}
	}
	return out, true
}

// dependenciesHandler serves GET /ui/dependencies: the tenant's DAGs tied by
// external waits and triggers (ADR 0103, #2344). node_id narrows it to the
// part connected to that node, 404 when no edge touches it, as in Airflow.
// dependency_type=data asks for task-level asset edges, which Dexaflow does
// not record: the answer is empty.
func dependenciesHandler(reader CrossDagDependencyReader) gin.HandlerFunc {
	return func(c *gin.Context) {
		empty := structureDataDTO{Nodes: []structureNodeDTO{}, Edges: []structureEdgeDTO{}}
		switch c.Query("dependency_type") {
		case "", "scheduling":
		case "data":
			c.JSON(http.StatusOK, empty)
			return
		default:
			AbortProblem(c, http.StatusUnprocessableEntity, "validation error", "dependency_type must be scheduling or data")
			return
		}
		deps, err := reader.CrossDagDependencies(c.Request.Context(), tenantOf(c))
		if err != nil {
			handleRepoError(c, err)
			return
		}
		g := dependencyGraph(deps)
		if node := c.Query("node_id"); node != "" {
			sub, ok := connectedTo(g, node)
			if !ok {
				AbortProblem(c, http.StatusNotFound, "not found", "unique connected component not found, got 0 for connected component of node "+node)
				return
			}
			g = sub
		}
		c.JSON(http.StatusOK, g)
	}
}
