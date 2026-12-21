package api

// A clear follows ExternalTaskMarker tasks into other DAGs (#2344).

import (
	"context"
	"encoding/json"
	"net/http"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/domain"
)

// markerStore is a multi-DAG store: specs, runs and task instances keyed by
// DAG, and a record of every clear and audit entry.
type markerStore struct {
	specs  map[string]domain.DAGSpec
	runs   map[string][]domain.DagRun
	tis    map[string][]domain.TaskInstance // dag/run
	clears []string
	audits []string
}

func (s *markerStore) ListTaskInstances(_ context.Context, _, dagID, runID string, _, _ int) ([]domain.TaskInstance, int, error) {
	tis := s.tis[dagID+"/"+runID]
	return tis, len(tis), nil
}
func (s *markerStore) ListTaskInstancesWithFilter(context.Context, string, string, string, domain.TaskInstanceFilter) ([]domain.TaskInstance, int, error) {
	return nil, 0, nil
}
func (s *markerStore) ListTaskInstanceAttempts(context.Context, string, string, string, string) ([]domain.TaskInstance, error) {
	return nil, nil
}
func (s *markerStore) ClearTaskInstances(_ context.Context, _, dagID, runID string, taskIDs []string, onlyFailed bool, _ domain.ClearOptions) (int, error) {
	ids := append([]string(nil), taskIDs...)
	sort.Strings(ids)
	s.clears = append(s.clears, dagID+"/"+runID+":"+strings.Join(ids, ","))
	return len(ids), nil
}
func (s *markerStore) RunsKeepingVersion(context.Context, string, string, []string, domain.ClearOptions) ([]domain.ClearVersionKept, error) {
	return nil, nil
}
func (s *markerStore) SetTaskInstanceState(context.Context, string, string, string, string, string) error {
	return nil
}
func (s *markerStore) SetTaskInstanceNote(context.Context, string, string, string, string, *int, *string) error {
	return nil
}
func (s *markerStore) ListDagRuns(_ context.Context, _, dagID string, _, _ int) ([]domain.DagRun, int, error) {
	return s.runs[dagID], len(s.runs[dagID]), nil
}
func (s *markerStore) ListDagRunsWithFilter(_ context.Context, _, dagID string, _ domain.DagRunFilter) ([]domain.DagRun, int, error) {
	return s.runs[dagID], len(s.runs[dagID]), nil
}
func (s *markerStore) GetDagRun(_ context.Context, _, dagID, runID string) (domain.DagRun, error) {
	for _, r := range s.runs[dagID] {
		if r.RunID == runID {
			return r, nil
		}
	}
	return domain.DagRun{}, domain.ErrNotFound
}
func (s *markerStore) CreateDagRun(_ context.Context, _, _ string, run domain.DagRun) (domain.DagRun, error) {
	return run, nil
}
func (s *markerStore) SetDagRunState(context.Context, string, string, string, string) error {
	return nil
}
func (s *markerStore) DeleteDagRun(context.Context, string, string, string) error { return nil }
func (s *markerStore) SetDagRunNote(context.Context, string, string, string, *string) error {
	return nil
}
func (s *markerStore) DagRunIDsAtLogicalDate(_ context.Context, _, dagID string, logical time.Time) ([]string, error) {
	runs, ok := s.runs[dagID]
	if !ok {
		return nil, domain.ErrNotFound
	}
	var out []string
	for _, r := range runs {
		if r.LogicalDate.Equal(logical) {
			out = append(out, r.RunID)
		}
	}
	return out, nil
}
func (s *markerStore) GetCurrentSpec(_ context.Context, _, dagID string) (domain.DAGSpec, error) {
	spec, ok := s.specs[dagID]
	if !ok {
		return domain.DAGSpec{}, domain.ErrNotFound
	}
	return spec, nil
}
func (s *markerStore) RecordTaskActionAudit(_ context.Context, _, _, action, dagID, runID, taskID string, _ int) error {
	s.audits = append(s.audits, dagID+"/"+runID+"/"+taskID)
	return nil
}
func (s *markerStore) RecordRunActionAudit(context.Context, string, string, string, string, string, map[string]string) error {
	return nil
}

var markerDay = time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)

func markerTask(id, dag, task string, depth int, deps ...string) domain.TaskSpec {
	return domain.TaskSpec{TaskID: id, Type: domain.TaskTypeBash, Entrypoint: "true", DependsOn: deps,
		ExternalTaskMarker: &domain.ExternalTaskMarkerSpec{ExternalDagID: dag, ExternalTaskID: task, RecursionDepth: depth}}
}

func plainTask(id string, deps ...string) domain.TaskSpec {
	return domain.TaskSpec{TaskID: id, Type: domain.TaskTypeBash, Entrypoint: "true", DependsOn: deps}
}

func failedTIs(dag, run string, ids ...string) []domain.TaskInstance {
	out := make([]domain.TaskInstance, 0, len(ids))
	for _, id := range ids {
		out = append(out, domain.TaskInstance{DagID: dag, RunID: run, TaskID: id, State: domain.TaskStateFailed})
	}
	return out
}

// newMarkerStore: up.mark -> down.load (-> down.report), down.mark2 ->
// last.final. down has two runs at the marker date and one the day after.
func newMarkerStore() *markerStore {
	next := markerDay.Add(24 * time.Hour)
	return &markerStore{
		specs: map[string]domain.DAGSpec{
			"up":   {DagID: "up", Tasks: []domain.TaskSpec{plainTask("extract"), markerTask("mark", "down", "load", 0, "extract")}},
			"down": {DagID: "down", Tasks: []domain.TaskSpec{plainTask("prep"), plainTask("load", "prep"), plainTask("report", "load"), markerTask("mark2", "last", "final", 0, "load")}},
			"last": {DagID: "last", Tasks: []domain.TaskSpec{plainTask("final")}},
		},
		runs: map[string][]domain.DagRun{
			"up":   {{DagID: "up", RunID: "u1", LogicalDate: markerDay}},
			"down": {{DagID: "down", RunID: "d1", LogicalDate: markerDay}, {DagID: "down", RunID: "d2", LogicalDate: markerDay}, {DagID: "down", RunID: "d3", LogicalDate: next}},
			"last": {{DagID: "last", RunID: "l1", LogicalDate: markerDay}},
		},
		tis: map[string][]domain.TaskInstance{
			"up/u1":   failedTIs("up", "u1", "extract", "mark"),
			"down/d1": failedTIs("down", "d1", "prep", "load", "report", "mark2"),
			"down/d2": failedTIs("down", "d2", "prep", "load", "report", "mark2"),
			"down/d3": failedTIs("down", "d3", "prep", "load", "report", "mark2"),
			"last/l1": failedTIs("last", "l1", "final"),
		},
	}
}

func markerServer(s *markerStore) *gin.Engine {
	return newTestServer(Dependencies{
		Observability: ObservabilityDeps{Logger: discardLogger()},
		Server:        ServerDeps{CORSOrigins: []string{"*"}},
		Auth: AuthDeps{
			Authenticator: &fakeAuthn{user: &auth.User{ID: "u1", TenantID: "default", Roles: []string{"admin"}}},
			RateLimiter:   auth.NewRateLimiter(100, time.Minute),
			TokenTTLSecs:  3600,
		},
		Stores: StoreDeps{Tasks: s, DagRuns: s, Specs: s, Audit: s},
	})
}

func clearedKeys(t *testing.T, body []byte) []string {
	t.Helper()
	var got struct {
		TaskInstances []struct {
			DagID    string `json:"dag_id"`
			DagRunID string `json:"dag_run_id"`
			TaskID   string `json:"task_id"`
		} `json:"task_instances"`
	}
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatalf("decode %s: %v", body, err)
	}
	out := make([]string, 0, len(got.TaskInstances))
	for _, ti := range got.TaskInstances {
		out = append(out, ti.DagID+"/"+ti.DagRunID+"/"+ti.TaskID)
	}
	sort.Strings(out)
	return out
}

func TestClearFollowsExternalTaskMarkers(t *testing.T) {
	s := newMarkerStore()
	srv := markerServer(s)
	want := []string{
		"down/d1/load", "down/d1/mark2", "down/d1/report",
		"down/d2/load", "down/d2/mark2", "down/d2/report",
		"last/l1/final", "up/u1/mark",
	}
	rec := authGet(srv, http.MethodPost, "/api/v2/dags/up/clearTaskInstances",
		`{"dag_run_id":"u1","task_ids":["mark"],"dry_run":true}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("dry run: %d %s", rec.Code, rec.Body)
	}
	if got := clearedKeys(t, rec.Body.Bytes()); strings.Join(got, " ") != strings.Join(want, " ") {
		t.Fatalf("dry run lists\n %v\nwant\n %v", got, want)
	}
	if len(s.clears) != 0 {
		t.Fatalf("a dry run cleared %v", s.clears)
	}

	rec = authGet(srv, http.MethodPost, "/api/v2/dags/up/clearTaskInstances",
		`{"dag_run_id":"u1","task_ids":["mark"],"dry_run":false}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("clear: %d %s", rec.Code, rec.Body)
	}
	if got := clearedKeys(t, rec.Body.Bytes()); strings.Join(got, " ") != strings.Join(want, " ") {
		t.Errorf("clear answers %v", got)
	}
	sort.Strings(s.clears)
	wantClears := []string{"down/d1:load,mark2,report", "down/d2:load,mark2,report", "last/l1:final", "up/u1:mark"}
	if strings.Join(s.clears, " ") != strings.Join(wantClears, " ") {
		t.Errorf("clears = %v, want %v (the run of the next day and the upstream prep untouched)", s.clears, wantClears)
	}
	sort.Strings(s.audits)
	if strings.Join(s.audits, " ") != strings.Join(want, " ") {
		t.Errorf("audits = %v, want one per reset task instance on its own DAG", s.audits)
	}
}

func TestClearFollowsMarkersOnlyWhenTheMarkerIsReset(t *testing.T) {
	s := newMarkerStore()
	s.tis["up/u1"] = []domain.TaskInstance{{DagID: "up", RunID: "u1", TaskID: "mark", State: domain.TaskStateSuccess}}
	rec := authGet(markerServer(s), http.MethodPost, "/api/v2/dags/up/clearTaskInstances",
		`{"dag_run_id":"u1","task_ids":["mark"],"dry_run":true}`)
	if got := clearedKeys(t, rec.Body.Bytes()); len(got) != 0 {
		t.Errorf("only_failed (the default) with a succeeded marker reached %v", got)
	}
}

func TestClearThroughMarkersAppliesOnlyFailedDownstream(t *testing.T) {
	s := newMarkerStore()
	s.tis["down/d1"][2].State = domain.TaskStateSuccess // report
	rec := authGet(markerServer(s), http.MethodPost, "/api/v2/dags/up/clearTaskInstances",
		`{"dag_run_id":"u1","task_ids":["mark"],"dry_run":true}`)
	for _, k := range clearedKeys(t, rec.Body.Bytes()) {
		if k == "down/d1/report" {
			t.Error("a succeeded task in the other DAG was listed under only_failed")
		}
	}
}

func TestClearRefusesAMarkerChainDeeperThanItsRecursionDepth(t *testing.T) {
	s := newMarkerStore()
	s.specs["up"].Tasks[1] = markerTask("mark", "down", "load", 2, "extract")
	// down.mark2 -> last, last.again -> down (a cycle through another date
	// would be passed over; this one is depth only).
	s.specs["last"] = domain.DAGSpec{DagID: "last", Tasks: []domain.TaskSpec{plainTask("final"), markerTask("again", "other", "t", 0, "final")}}
	s.specs["other"] = domain.DAGSpec{DagID: "other", Tasks: []domain.TaskSpec{plainTask("t")}}
	s.runs["other"] = []domain.DagRun{{DagID: "other", RunID: "o1", LogicalDate: markerDay}}
	s.tis["last/l1"] = failedTIs("last", "l1", "final", "again")
	s.tis["other/o1"] = failedTIs("other", "o1", "t")
	rec := authGet(markerServer(s), http.MethodPost, "/api/v2/dags/up/clearTaskInstances",
		`{"dag_run_id":"u1","task_ids":["mark"],"dry_run":false}`)
	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "recursion depth") {
		t.Fatalf("depth 2 over a 3 DAG chain: %d %s", rec.Code, rec.Body)
	}
	if len(s.clears) != 0 {
		t.Errorf("a refused clear wrote %v", s.clears)
	}
}

func TestClearThroughACycleOfMarkersStops(t *testing.T) {
	s := newMarkerStore()
	s.specs["last"] = domain.DAGSpec{DagID: "last", Tasks: []domain.TaskSpec{plainTask("final"), markerTask("back", "down", "load", 0, "final")}}
	s.tis["last/l1"] = failedTIs("last", "l1", "final", "back")
	rec := authGet(markerServer(s), http.MethodPost, "/api/v2/dags/up/clearTaskInstances",
		`{"dag_run_id":"u1","task_ids":["mark"],"dry_run":true}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("cycle: %d %s", rec.Code, rec.Body)
	}
	seen := map[string]int{}
	for _, k := range clearedKeys(t, rec.Body.Bytes()) {
		seen[k]++
		if seen[k] > 1 {
			t.Errorf("%s listed twice", k)
		}
	}
}

func TestClearPassesOverAMissingTargetDAGOrTask(t *testing.T) {
	s := newMarkerStore()
	s.specs["up"].Tasks[1] = markerTask("mark", "gone", "load", 0, "extract")
	rec := authGet(markerServer(s), http.MethodPost, "/api/v2/dags/up/clearTaskInstances",
		`{"dag_run_id":"u1","task_ids":["mark"],"dry_run":true}`)
	if got := clearedKeys(t, rec.Body.Bytes()); strings.Join(got, " ") != "up/u1/mark" {
		t.Errorf("missing DAG: %v", got)
	}
	s.specs["up"].Tasks[1] = markerTask("mark", "down", "nope", 0, "extract")
	rec = authGet(markerServer(s), http.MethodPost, "/api/v2/dags/up/clearTaskInstances",
		`{"dag_run_id":"u1","task_ids":["mark"],"dry_run":true}`)
	if got := clearedKeys(t, rec.Body.Bytes()); strings.Join(got, " ") != "up/u1/mark" {
		t.Errorf("missing task: %v", got)
	}
}

func TestRunClearFollowsExternalTaskMarkers(t *testing.T) {
	s := newMarkerStore()
	rec := authGet(markerServer(s), http.MethodPost, "/api/v2/dags/up/dagRuns/u1/clear", `{"dry_run":true}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("run clear: %d %s", rec.Code, rec.Body)
	}
	got := clearedKeys(t, rec.Body.Bytes())
	if len(got) != 9 || got[len(got)-1] != "up/u1/mark" {
		t.Errorf("run clear lists %v", got)
	}
}
