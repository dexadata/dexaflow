package api

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/domain"
)

// groupedSpec: route -> fast.f1 -> fast.f2 -> fast.inner.x -> done, and
// route -> slow.s1 -> done, with fast.inner nested in fast (#2338).
func groupedSpec() domain.DAGSpec {
	return domain.DAGSpec{
		DagID: "grouped",
		TaskGroups: []domain.TaskGroupSpec{
			{GroupID: "fast", Tooltip: "the quick path"},
			{GroupID: "fast.inner", Parent: "fast"},
			{GroupID: "slow"},
		},
		Tasks: []domain.TaskSpec{
			{TaskID: "route", Type: "python"},
			{TaskID: "fast.f1", Type: "python", TaskGroup: "fast", DependsOn: []string{"route"}},
			{TaskID: "fast.f2", Type: "python", TaskGroup: "fast", DependsOn: []string{"fast.f1"}},
			{TaskID: "fast.inner.x", Type: "bash", TaskGroup: "fast.inner", DependsOn: []string{"fast.f2"}},
			{TaskID: "slow.s1", Type: "python", TaskGroup: "slow", DependsOn: []string{"route"}},
			{TaskID: "done", Type: "python", DependsOn: []string{"fast.inner.x", "slow.s1"}},
		},
	}
}

type treeNode struct {
	ID       string      `json:"id"`
	Label    string      `json:"label"`
	Type     string      `json:"type"`
	Tooltip  *string     `json:"tooltip"`
	Children *[]treeNode `json:"children"`
}

func flatten(nodes []treeNode, prefix string, out map[string]string) {
	for _, n := range nodes {
		kind := "task"
		if n.Children != nil {
			kind = "group"
			flatten(*n.Children, n.ID, out)
		}
		out[n.ID] = prefix + "|" + n.Label + "|" + kind
	}
}

func TestGridStructureNestsTaskGroups(t *testing.T) {
	rec := authGet(structureServer(&fakeSpecReader{spec: groupedSpec()}), http.MethodGet, "/ui/grid/structure/grouped", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("grid structure = %d (%s)", rec.Code, rec.Body.String())
	}
	var nodes []treeNode
	if err := json.Unmarshal(rec.Body.Bytes(), &nodes); err != nil {
		t.Fatal(err)
	}
	top := make([]string, 0, len(nodes))
	for _, n := range nodes {
		top = append(top, n.ID)
	}
	if want := []string{"route", "fast", "slow", "done"}; !equalStrings(top, want) {
		t.Fatalf("top level = %v, want %v", top, want)
	}
	got := map[string]string{}
	flatten(nodes, "", got)
	want := map[string]string{
		"route":        "|route|task",
		"fast":         "|fast|group",
		"fast.f1":      "fast|f1|task",
		"fast.f2":      "fast|f2|task",
		"fast.inner":   "fast|inner|group",
		"fast.inner.x": "fast.inner|x|task",
		"slow":         "|slow|group",
		"slow.s1":      "slow|s1|task",
		"done":         "|done|task",
	}
	for id, w := range want {
		if got[id] != w {
			t.Errorf("node %s = %q, want %q (parent|label|kind)", id, got[id], w)
		}
	}
	if len(got) != len(want) {
		t.Errorf("got %d nodes, want %d: %v", len(got), len(want), got)
	}
}

func TestStructureDataNestsTaskGroups(t *testing.T) {
	rec := authGet(structureServer(&fakeSpecReader{spec: groupedSpec()}), http.MethodGet, "/ui/structure/structure_data?dag_id=grouped", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("structure_data = %d (%s)", rec.Code, rec.Body.String())
	}
	var sd struct {
		Nodes []treeNode          `json:"nodes"`
		Edges []map[string]string `json:"edges"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &sd); err != nil {
		t.Fatal(err)
	}
	got := map[string]string{}
	flatten(sd.Nodes, "", got)
	if got["fast.inner.x"] != "fast.inner|x|task" || got["fast"] != "|fast|group" || got["slow.s1"] != "slow|s1|task" {
		t.Fatalf("graph nodes not nested by group: %v", got)
	}
	for _, n := range sd.Nodes {
		if n.ID == "fast" {
			if n.Type != "task" || n.Tooltip == nil || *n.Tooltip != "the quick path" {
				t.Errorf("group node fast = type %q tooltip %v, want task and its tooltip", n.Type, n.Tooltip)
			}
		}
	}
	// Edges stay between tasks: the UI folds them onto a closed group itself.
	edges := map[string]bool{}
	for _, e := range sd.Edges {
		edges[e["source_id"]+"->"+e["target_id"]] = true
	}
	for _, e := range []string{"route->fast.f1", "fast.f2->fast.inner.x", "fast.inner.x->done", "slow.s1->done"} {
		if !edges[e] {
			t.Errorf("missing edge %s in %v", e, edges)
		}
	}
	if len(sd.Edges) != 6 {
		t.Errorf("want 6 task edges, got %d", len(sd.Edges))
	}
}

func groupSummariesServer(reader TaskSummaryReader, specs DagSpecReader) *gin.Engine {
	return newTestServer(Dependencies{
		Observability: ObservabilityDeps{Logger: discardLogger()},
		Server:        ServerDeps{CORSOrigins: []string{"*"}},
		Auth: AuthDeps{
			Authenticator: &fakeAuthn{user: &auth.User{ID: "u1", TenantID: "default", Roles: []string{"admin"}}},
			RateLimiter:   auth.NewRateLimiter(100, time.Minute),
		},
		Stores: StoreDeps{TaskSummary: reader, Specs: specs},
	})
}

func TestTISummariesAggregateTaskGroups(t *testing.T) {
	t0 := time.Date(2026, 12, 15, 2, 0, 0, 0, time.UTC)
	at := func(s int) *time.Time { v := t0.Add(time.Duration(s) * time.Second); return &v }
	reader := &fakeTaskSummary{tis: []domain.TaskInstance{
		{RunID: "r1", TaskID: "route", TryNumber: 1, State: domain.TaskStateSuccess, StartedAt: at(0), EndedAt: at(1)},
		{RunID: "r1", TaskID: "fast.f1", TryNumber: 1, State: domain.TaskStateSuccess, StartedAt: at(2), EndedAt: at(3)},
		{RunID: "r1", TaskID: "fast.f2", TryNumber: 1, State: domain.TaskStateFailed, StartedAt: at(4), EndedAt: at(5)},
		{RunID: "r1", TaskID: "fast.inner.x", TryNumber: 0, State: domain.TaskStateUpstreamFailed},
		{RunID: "r1", TaskID: "slow.s1", TryNumber: 1, State: domain.TaskStateSkipped},
	}}
	rec := authGet(groupSummariesServer(reader, &fakeSpecReader{spec: groupedSpec()}), http.MethodGet, "/ui/grid/ti_summaries/grouped?run_ids=r1", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("ti_summaries = %d (%s)", rec.Code, rec.Body.String())
	}
	recs := decodeNDJSON(t, rec.Body.String())
	if len(recs) != 1 {
		t.Fatalf("want one record, got %d", len(recs))
	}
	by := map[string]lightTISummaryDTO{}
	for _, ti := range recs[0].TaskInstances {
		by[ti.TaskID] = ti
	}
	fast, ok := by["fast"]
	if !ok {
		t.Fatalf("no summary row for group fast: %v", by)
	}
	// failed outranks upstream_failed and success (Airflow's state_priority).
	if fast.State == nil || *fast.State != "failed" {
		t.Errorf("fast state = %v, want failed", fast.State)
	}
	if want := map[string]int{"success": 1, "failed": 1, "upstream_failed": 1}; !equalCounts(fast.ChildStates, want) {
		t.Errorf("fast child_states = %v, want %v", fast.ChildStates, want)
	}
	if fast.MinStartDate == nil || !fast.MinStartDate.Equal(*at(2)) || fast.MaxEndDate == nil || !fast.MaxEndDate.Equal(*at(5)) {
		t.Errorf("fast span = %v..%v, want %v..%v", fast.MinStartDate, fast.MaxEndDate, at(2), at(5))
	}
	inner := by["fast.inner"]
	if inner.State == nil || *inner.State != "upstream_failed" || !equalCounts(inner.ChildStates, map[string]int{"upstream_failed": 1}) {
		t.Errorf("fast.inner = %v %v, want upstream_failed", inner.State, inner.ChildStates)
	}
	slow := by["slow"]
	if slow.State == nil || *slow.State != "skipped" {
		t.Errorf("slow state = %v, want skipped", slow.State)
	}
	if by["route"].ChildStates != nil {
		t.Errorf("a task row keeps child_states null, got %v", by["route"].ChildStates)
	}
	if len(by) != 8 {
		t.Errorf("want 5 task rows + 3 group rows, got %d: %v", len(by), by)
	}
}

func TestTISummariesETagFollowsGroups(t *testing.T) {
	reader := &fakeTaskSummary{tis: []domain.TaskInstance{{RunID: "r1", TaskID: "fast.f1", TryNumber: 1, State: domain.TaskStateSuccess}}}
	specs := &fakeSpecReader{spec: groupedSpec()}
	srv := groupSummariesServer(reader, specs)
	first := authGet(srv, http.MethodGet, "/ui/grid/ti_summaries/grouped?run_ids=r1", "").Header().Get("ETag")
	specs.spec.TaskGroups = nil
	for i := range specs.spec.Tasks {
		specs.spec.Tasks[i].TaskGroup = ""
	}
	second := authGet(srv, http.MethodGet, "/ui/grid/ti_summaries/grouped?run_ids=r1", "").Header().Get("ETag")
	if first == "" || first == second {
		t.Errorf("ETag must change when the groups change: %q then %q", first, second)
	}
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func equalCounts(got map[string]int, want map[string]int) bool {
	if len(got) != len(want) {
		return false
	}
	for k, v := range want {
		if got[k] != v {
			return false
		}
	}
	return true
}

// joinedSpec is start >> stage >> stats >> end with stage (s1, s2) and stats
// (t1, t2, t3), recorded on the groups as the parser writes them (#2848).
func joinedSpec() domain.DAGSpec {
	stats := []string{"stage.s1", "stage.s2"}
	return domain.DAGSpec{
		DagID: "joined",
		TaskGroups: []domain.TaskGroupSpec{
			{GroupID: "stage", UpstreamTaskIDs: []string{"start"}, DownstreamGroupIDs: []string{"stats"}},
			{GroupID: "stats", UpstreamGroupIDs: []string{"stage"}, UpstreamTaskIDs: stats, DownstreamTaskIDs: []string{"end"}},
		},
		Tasks: []domain.TaskSpec{
			{TaskID: "start", Type: "python"},
			{TaskID: "stage.s1", Type: "python", TaskGroup: "stage", DependsOn: []string{"start"}},
			{TaskID: "stage.s2", Type: "python", TaskGroup: "stage", DependsOn: []string{"start"}},
			{TaskID: "stats.t1", Type: "python", TaskGroup: "stats", DependsOn: stats},
			{TaskID: "stats.t2", Type: "python", TaskGroup: "stats", DependsOn: stats},
			{TaskID: "stats.t3", Type: "python", TaskGroup: "stats", DependsOn: []string{"stats.t2"}},
			{TaskID: "end", Type: "python", DependsOn: []string{"stats.t1", "stats.t3"}},
		},
	}
}

// A dependency wired to a group runs through its join nodes, as Airflow's
// graph draws it, instead of the cross product of leaves and roots (#2848).
func TestStructureDataJoinsGroupEdges(t *testing.T) {
	rec := authGet(structureServer(&fakeSpecReader{spec: joinedSpec()}), http.MethodGet, "/ui/structure/structure_data?dag_id=joined", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("structure_data = %d (%s)", rec.Code, rec.Body.String())
	}
	var sd struct {
		Nodes []treeNode          `json:"nodes"`
		Edges []map[string]string `json:"edges"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &sd); err != nil {
		t.Fatal(err)
	}
	joins := map[string]string{}
	for _, n := range sd.Nodes {
		if n.Children == nil {
			continue
		}
		for _, k := range *n.Children {
			if k.Type == "join" {
				joins[k.ID] = n.ID
			}
		}
	}
	wantJoins := map[string]string{
		"stage.upstream_join_id": "stage", "stage.downstream_join_id": "stage",
		"stats.upstream_join_id": "stats", "stats.downstream_join_id": "stats",
	}
	if len(joins) != len(wantJoins) {
		t.Errorf("join nodes = %v, want %v", joins, wantJoins)
	}
	for id, g := range wantJoins {
		if joins[id] != g {
			t.Errorf("join %s in group %q, want %q (all: %v)", id, joins[id], g, joins)
		}
	}
	got := map[string]bool{}
	for _, e := range sd.Edges {
		k := e["source_id"] + "->" + e["target_id"]
		if got[k] {
			t.Errorf("edge %s served twice", k)
		}
		got[k] = true
	}
	want := []string{
		"start->stage.upstream_join_id",
		"stage.upstream_join_id->stage.s1", "stage.upstream_join_id->stage.s2",
		"stage.s1->stage.downstream_join_id", "stage.s2->stage.downstream_join_id",
		"stage.downstream_join_id->stats.upstream_join_id",
		"stats.upstream_join_id->stats.t1", "stats.upstream_join_id->stats.t2",
		"stats.t2->stats.t3",
		"stats.t1->stats.downstream_join_id", "stats.t3->stats.downstream_join_id",
		"stats.downstream_join_id->end",
	}
	for _, e := range want {
		if !got[e] {
			t.Errorf("missing edge %s", e)
		}
	}
	if len(got) != len(want) {
		t.Errorf("edges = %v, want exactly %v", got, want)
	}
}

// A group nobody wires to keeps no join node, and its edges stay between tasks.
func TestStructureDataNoJoinsWithoutGroupEdges(t *testing.T) {
	spec := joinedSpec()
	for i := range spec.TaskGroups {
		g := &spec.TaskGroups[i]
		g.UpstreamGroupIDs, g.DownstreamGroupIDs, g.UpstreamTaskIDs, g.DownstreamTaskIDs = nil, nil, nil, nil
	}
	edges := graphEdges(spec)
	for _, e := range edges {
		if strings.Contains(e.SourceID, "join_id") || strings.Contains(e.TargetID, "join_id") {
			t.Fatalf("edge %s->%s through a join, want task edges only", e.SourceID, e.TargetID)
		}
	}
	if len(edges) != 9 {
		t.Errorf("want the 9 task edges, got %d: %v", len(edges), edges)
	}
}
