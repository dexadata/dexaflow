package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"

	"github.com/dexadata/dexaflow/internal/domain"
)

type fakeDepReader struct {
	deps   []domain.CrossDagDependency
	err    error
	tenant string
}

func (f *fakeDepReader) CrossDagDependencies(_ context.Context, tenant string) ([]domain.CrossDagDependency, error) {
	f.tenant = tenant
	return f.deps, f.err
}

var sampleDeps = []domain.CrossDagDependency{
	{DagID: "report", TaskID: "wait_load", Type: domain.TaskTypeExternalWait, OtherDagID: "ingest"},
	{DagID: "ingest", TaskID: "kick", Type: domain.TaskTypeTriggerDagRun, OtherDagID: "report"},
	{DagID: "lonely", TaskID: "kick", Type: domain.TaskTypeTriggerDagRun, OtherDagID: "elsewhere"},
	{DagID: "odd", TaskID: "x", Type: domain.TaskTypeBash, OtherDagID: "ingest"},
}

func TestDependencyGraphUsesAirflowNodeIDs(t *testing.T) {
	g := dependencyGraph(sampleDeps)
	nodes := map[string]string{}
	for _, n := range g.Nodes {
		nodes[n.ID] = n.Type + "/" + n.Label
	}
	want := map[string]string{
		"dag:ingest": "dag/ingest", "dag:report": "dag/report", "dag:lonely": "dag/lonely", "dag:elsewhere": "dag/elsewhere",
		"sensor:ingest:report:wait_load": "sensor/wait_load",
		"trigger:ingest:report:kick":     "trigger/kick",
		"trigger:lonely:elsewhere:kick":  "trigger/kick",
	}
	if len(nodes) != len(want) {
		t.Fatalf("nodes = %v, want %v", nodes, want)
	}
	for id, v := range want {
		if nodes[id] != v {
			t.Errorf("node %s = %q, want %q", id, nodes[id], v)
		}
	}
	edges := map[string]bool{}
	for _, e := range g.Edges {
		edges[e.SourceID+">"+e.TargetID] = true
	}
	for _, e := range []string{
		"dag:ingest>sensor:ingest:report:wait_load", "sensor:ingest:report:wait_load>dag:report",
		"dag:ingest>trigger:ingest:report:kick", "trigger:ingest:report:kick>dag:report",
	} {
		if !edges[e] {
			t.Errorf("missing edge %s in %v", e, edges)
		}
	}
	if len(g.Edges) != 6 {
		t.Errorf("%d edges, want 6", len(g.Edges))
	}
}

func serveDeps(t *testing.T, reader CrossDagDependencyReader, query string) *httptest.ResponseRecorder {
	t.Helper()
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.GET("/ui/dependencies", dependenciesHandler(reader))
	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/ui/dependencies"+query, http.NoBody))
	return w
}

func TestDependenciesHandlerNarrowsToTheNode(t *testing.T) {
	w := serveDeps(t, &fakeDepReader{deps: sampleDeps}, "?node_id=dag:report")
	if w.Code != http.StatusOK {
		t.Fatalf("status %d: %s", w.Code, w.Body)
	}
	var g structureDataDTO
	if err := json.Unmarshal(w.Body.Bytes(), &g); err != nil {
		t.Fatal(err)
	}
	for _, n := range g.Nodes {
		if n.ID == "dag:lonely" || n.ID == "dag:elsewhere" {
			t.Errorf("node %s is not connected to dag:report", n.ID)
		}
	}
	if len(g.Nodes) != 4 || len(g.Edges) != 4 {
		t.Errorf("got %d nodes %d edges, want 4 and 4", len(g.Nodes), len(g.Edges))
	}
	if w := serveDeps(t, &fakeDepReader{deps: sampleDeps}, "?node_id=dag:nope"); w.Code != http.StatusNotFound {
		t.Errorf("unknown node: status %d, want 404", w.Code)
	}
}

func TestDependenciesHandlerShapes(t *testing.T) {
	for _, c := range []struct {
		query  string
		reader *fakeDepReader
		code   int
	}{
		{"", &fakeDepReader{}, http.StatusOK},
		{"?dependency_type=data", &fakeDepReader{deps: sampleDeps}, http.StatusOK},
		{"?dependency_type=bogus", &fakeDepReader{}, http.StatusUnprocessableEntity},
		{"", &fakeDepReader{err: errors.New("db down")}, http.StatusInternalServerError},
	} {
		w := serveDeps(t, c.reader, c.query)
		if w.Code != c.code {
			t.Errorf("%q: status %d, want %d", c.query, w.Code, c.code)
			continue
		}
		if c.code == http.StatusOK {
			var raw map[string]json.RawMessage
			if err := json.Unmarshal(w.Body.Bytes(), &raw); err != nil || string(raw["nodes"]) != "[]" || string(raw["edges"]) != "[]" {
				t.Errorf("%q: body %s, want empty arrays", c.query, w.Body)
			}
		}
	}
}
