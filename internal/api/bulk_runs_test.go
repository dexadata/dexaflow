package api

import (
	"context"
	"encoding/json"
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/domain"
)

// dagRuns is a run store that tells DAGs apart, which the bulk actions
// across DAGs (the "~" path of the Dag Runs page) need.
type dagRuns struct {
	fakeRunRepo
	deleted []string
}

func (s *dagRuns) find(dagID, runID string) int {
	for i, r := range s.runs {
		if r.DagID == dagID && r.RunID == runID {
			return i
		}
	}
	return -1
}

func (s *dagRuns) GetDagRun(_ context.Context, _, dagID, runID string) (domain.DagRun, error) {
	if i := s.find(dagID, runID); i >= 0 {
		return s.runs[i], nil
	}
	return domain.DagRun{}, ErrNotFound
}

func (s *dagRuns) SetDagRunState(_ context.Context, _, dagID, runID, state string) error {
	i := s.find(dagID, runID)
	if i < 0 {
		return ErrNotFound
	}
	s.setCalls++
	s.runs[i].State = domain.DagRunState(state)
	return nil
}

func (s *dagRuns) SetDagRunNote(_ context.Context, _, dagID, runID string, note *string) error {
	i := s.find(dagID, runID)
	if i < 0 {
		return ErrNotFound
	}
	s.noteSet = true
	s.runs[i].Note = ""
	if note != nil {
		s.runs[i].Note = *note
	}
	return nil
}

func (s *dagRuns) DeleteDagRun(_ context.Context, _, dagID, runID string) error {
	i := s.find(dagID, runID)
	if i < 0 {
		return ErrNotFound
	}
	if s.runs[i].State == domain.DagRunStateRunning {
		return domain.Safef(domain.ErrConflict, "a task instance of this run is still running")
	}
	s.deleted = append(s.deleted, dagID+"."+runID)
	s.runs = slices.Delete(s.runs, i, i+1)
	return nil
}

// deletingTasks is the task store with the Delete Task Instance action.
type deletingTasks struct {
	fakeTaskRepo
	deleted []string
	refuse  error
}

func (s *deletingTasks) DeleteTaskInstance(_ context.Context, _, _, runID, taskID string, mapIndex int) error {
	if s.refuse != nil {
		return s.refuse
	}
	for i, ti := range s.tis {
		if ti.RunID == runID && ti.TaskID == taskID && ti.MapIndex == mapIndex {
			s.tis = slices.Delete(s.tis, i, i+1)
			s.deleted = append(s.deleted, taskID+"["+itoa(mapIndex)+"]")
			return nil
		}
	}
	return ErrNotFound
}

func itoa(n int) string {
	b, _ := json.Marshal(n)
	return string(b)
}

func bulkServer(user *auth.User, runs *dagRuns, tasks *deletingTasks, audit *fakeAuditWriter) *gin.Engine {
	if audit == nil {
		audit = &fakeAuditWriter{}
	}
	return newTestServer(Dependencies{
		Server: ServerDeps{CORSOrigins: []string{"*"}},
		Auth: AuthDeps{
			Authenticator: &fakeAuthn{user: user},
			RateLimiter:   auth.NewRateLimiter(100, time.Minute),
			TokenTTLSecs:  3600,
		},
		Stores: StoreDeps{DagRuns: runs, Tasks: tasks, Audit: audit},
	})
}

func bulkAdmin() *auth.User {
	return &auth.User{ID: "u1", TenantID: "default", Roles: []string{"admin"}}
}

// TestBulkDagRunsMarkAndDeleteAcrossDags is the Dag Runs page's "Mark Dag
// Runs as..." and "Delete Dag Runs" on rows of two DAGs (#2909). The page
// sends PATCH /api/v2/dags/~/dagRuns, which answered 501.
func TestBulkDagRunsMarkAndDeleteAcrossDags(t *testing.T) {
	runs := &dagRuns{fakeRunRepo: fakeRunRepo{runs: []domain.DagRun{
		{DagID: "etl", RunID: "r1", State: domain.DagRunStateFailed},
		{DagID: "load", RunID: "r1", State: domain.DagRunStateFailed},
		{DagID: "load", RunID: "r2", State: domain.DagRunStateRunning},
	}}}
	audit := &fakeAuditWriter{}
	srv := bulkServer(bulkAdmin(), runs, &deletingTasks{}, audit)

	// The entities the page sends for "Mark as success" with a note.
	out := patchBulk(t, srv, "/api/v2/dags/~/dagRuns",
		`{"actions":[{"action":"update","action_on_non_existence":"skip","entities":[
			{"dag_id":"etl","dag_run_id":"r1","state":"success","note":"fixed"},
			{"dag_id":"load","dag_run_id":"r1","state":"success","note":"fixed"}]}]}`)
	if got := out["update"]; got == nil || !slices.Equal(got.Success, []string{"etl.r1", "load.r1"}) || len(got.Errors) != 0 {
		t.Fatalf("update = %+v, want both runs marked", got)
	}
	for _, k := range []struct{ dag, run string }{{"etl", "r1"}, {"load", "r1"}} {
		r := runs.runs[runs.find(k.dag, k.run)]
		if r.State != domain.DagRunStateSuccess || r.Note != "fixed" {
			t.Fatalf("%s.%s = %s %q, want success with the note", k.dag, k.run, r.State, r.Note)
		}
	}
	if !slices.ContainsFunc(audit.calls, func(a recordedAudit) bool { return a.action == "dagrun.mark.success" && a.dagID == "load" }) {
		t.Fatalf("the mark of load.r1 left no audit entry of its own DAG: %+v", audit.calls)
	}

	// Delete: the running run is refused with the single delete's 409, the
	// other runs go.
	out = patchBulk(t, srv, "/api/v2/dags/~/dagRuns",
		`{"actions":[{"action":"delete","action_on_non_existence":"skip","entities":[
			{"dag_id":"etl","dag_run_id":"r1"},{"dag_id":"load","dag_run_id":"r2"},{"dag_id":"load","dag_run_id":"r1"}]}]}`)
	got := out["delete"]
	if got == nil || !slices.Equal(got.Success, []string{"etl.r1", "load.r1"}) {
		t.Fatalf("delete = %+v, want etl.r1 and load.r1 deleted", got)
	}
	if len(got.Errors) != 1 || got.Errors[0]["status_code"] != float64(http.StatusConflict) {
		t.Fatalf("delete errors = %+v, want the running run's 409", got.Errors)
	}
	if len(runs.runs) != 1 || runs.runs[0].RunID != "r2" {
		t.Fatalf("runs left = %+v, want only the running load.r2", runs.runs)
	}
}

// TestBulkDagRunsExistenceRules pins Airflow's rules: with "fail" (the
// default) a missing run fails the action and nothing is applied; a bare
// run id needs a concrete DAG in the path; create is refused.
func TestBulkDagRunsExistenceRules(t *testing.T) {
	runs := &dagRuns{fakeRunRepo: fakeRunRepo{runs: []domain.DagRun{{DagID: "etl", RunID: "r1", State: domain.DagRunStateFailed}}}}
	srv := bulkServer(bulkAdmin(), runs, &deletingTasks{}, nil)

	out := patchBulk(t, srv, "/api/v2/dags/etl/dagRuns",
		`{"actions":[{"action":"delete","entities":["r1","gone"]}]}`)
	if got := out["delete"]; got == nil || len(got.Success) != 0 || len(got.Errors) != 1 || got.Errors[0]["status_code"] != float64(404) {
		t.Fatalf("delete with a missing run = %+v, want one 404 and nothing deleted", got)
	}
	if len(runs.runs) != 1 {
		t.Fatal("a failed delete action deleted a run")
	}

	out = patchBulk(t, srv, "/api/v2/dags/~/dagRuns",
		`{"actions":[{"action":"delete","entities":["r1"]},{"action":"create","entities":[{"dag_run_id":"x"}]}]}`)
	if got := out["delete"]; got == nil || len(got.Errors) != 1 || got.Errors[0]["status_code"] != float64(400) {
		t.Fatalf("bare run id under ~ = %+v, want a 400", got)
	}
	if got := out["create"]; got == nil || len(got.Errors) != 1 || got.Errors[0]["status_code"] != float64(405) {
		t.Fatalf("create = %+v, want a 405", got)
	}

	// A bare run id is a delete form only.
	out = patchBulk(t, srv, "/api/v2/dags/etl/dagRuns",
		`{"actions":[{"action":"update","entities":["r1"]}]}`)
	if got := out["update"]; got == nil || len(got.Errors) != 1 || got.Errors[0]["status_code"] != float64(400) {
		t.Fatalf("update by bare id = %+v, want a 400", got)
	}
}

// TestBulkItemsKeepTheCredentialLimit proves why each item replays its own
// route: a credential limited to the DAG etl (#2817) passes the bulk route
// under /dags/etl, and an entity naming another DAG is still refused, as the
// single PATCH of that run would be.
func TestBulkItemsKeepTheCredentialLimit(t *testing.T) {
	runs := &dagRuns{fakeRunRepo: fakeRunRepo{runs: []domain.DagRun{
		{DagID: "etl", RunID: "r1", State: domain.DagRunStateFailed},
		{DagID: "other", RunID: "r1", State: domain.DagRunStateFailed},
	}}}
	limited := &auth.User{ID: "u1", TenantID: "default", Roles: []string{"admin"}, DagIDs: []string{"etl"}}
	srv := bulkServer(limited, runs, &deletingTasks{}, nil)

	out := patchBulk(t, srv, "/api/v2/dags/etl/dagRuns",
		`{"actions":[{"action":"update","entities":[
			{"dag_run_id":"r1","state":"success"},{"dag_id":"other","dag_run_id":"r1","state":"success"}]}]}`)
	got := out["update"]
	if got == nil || !slices.Equal(got.Success, []string{"etl.r1"}) {
		t.Fatalf("update = %+v, want only etl.r1", got)
	}
	if len(got.Errors) != 1 || got.Errors[0]["status_code"] != float64(http.StatusForbidden) {
		t.Fatalf("errors = %+v, want the other DAG's 403", got.Errors)
	}
	if runs.runs[runs.find("other", "r1")].State != domain.DagRunStateFailed {
		t.Fatal("a credential limited to etl marked a run of another DAG")
	}
}

// TestClearDagRunsPreviewAndClear is the runs list's "Clear Dag Runs" dialog:
// its preview (dry_run) showed "Affected Tasks: 0" and its confirm failed
// with 501 (#2909).
func TestClearDagRunsPreviewAndClear(t *testing.T) {
	runs := &dagRuns{fakeRunRepo: fakeRunRepo{runs: []domain.DagRun{
		{DagID: "etl", RunID: "r1", State: domain.DagRunStateFailed},
	}}}
	tasks := &deletingTasks{fakeTaskRepo: fakeTaskRepo{tis: []domain.TaskInstance{
		{DagID: "etl", TaskID: "extract", RunID: "r1", State: domain.TaskStateFailed},
		{DagID: "etl", TaskID: "load", RunID: "r1", State: domain.TaskStateSuccess},
	}}}
	srv := bulkServer(bulkAdmin(), runs, tasks, nil)

	// The preview the dialog sends, under the "~" path.
	rec := authGet(srv, http.MethodPost, "/api/v2/dags/~/clearDagRuns",
		`{"dag_runs":[{"dag_id":"etl","dag_run_id":"r1"}],"dry_run":true,"only_failed":false,"only_new":false}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("preview = %d: %s", rec.Code, rec.Body.String())
	}
	var preview taskInstanceCollectionDTO
	if err := json.Unmarshal(rec.Body.Bytes(), &preview); err != nil {
		t.Fatal(err)
	}
	if preview.TotalEntries != 2 || len(preview.TaskInstances) != 2 {
		t.Fatalf("preview = %+v, want both task instances", preview)
	}
	if tasks.clearCalled {
		t.Fatal("the preview cleared")
	}

	rec = authGet(srv, http.MethodPost, "/api/v2/dags/~/clearDagRuns",
		`{"dag_runs":[{"dag_id":"etl","dag_run_id":"r1"}],"dry_run":false,"only_failed":true}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("clear = %d: %s", rec.Code, rec.Body.String())
	}
	var cleared struct {
		DagRuns []struct {
			DagRunID string `json:"dag_run_id"`
		} `json:"dag_runs"`
		TotalEntries int `json:"total_entries"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &cleared); err != nil {
		t.Fatal(err)
	}
	if cleared.TotalEntries != 1 || len(cleared.DagRuns) != 1 || cleared.DagRuns[0].DagRunID != "r1" {
		t.Fatalf("clear = %s, want the cleared run", rec.Body.String())
	}
	if !tasks.clearCalled || !tasks.gotOnlyFailed || !tasks.lastClearOpts.ResetDagRun {
		t.Fatalf("the run's clear got only_failed=%v reset=%v, want the request's options", tasks.gotOnlyFailed, tasks.lastClearOpts.ResetDagRun)
	}
}

// TestClearDagRunsRefusesBeforeClearing checks Airflow's validation, and that
// a missing run refuses the request before any run is cleared.
func TestClearDagRunsRefusesBeforeClearing(t *testing.T) {
	runs := &dagRuns{fakeRunRepo: fakeRunRepo{runs: []domain.DagRun{{DagID: "etl", RunID: "r1"}}}}
	tasks := &deletingTasks{}
	srv := bulkServer(bulkAdmin(), runs, tasks, nil)
	for name, tc := range map[string]struct {
		path, body string
		want       int
	}{
		"missing run":       {"/api/v2/dags/etl/clearDagRuns", `{"dag_runs":[{"dag_run_id":"r1"},{"dag_run_id":"gone"}],"dry_run":false}`, 404},
		"no dag under ~":    {"/api/v2/dags/~/clearDagRuns", `{"dag_runs":[{"dag_run_id":"r1"}],"dry_run":false}`, 400},
		"other dag":         {"/api/v2/dags/etl/clearDagRuns", `{"dag_runs":[{"dag_id":"load","dag_run_id":"r1"}],"dry_run":false}`, 400},
		"no runs":           {"/api/v2/dags/etl/clearDagRuns", `{"dag_runs":[],"dry_run":false}`, 400},
		"partition":         {"/api/v2/dags/etl/clearDagRuns", `{"partition_key":"p","dry_run":false}`, 400},
		"only_new refusals": {"/api/v2/dags/etl/clearDagRuns", `{"dag_runs":[{"dag_run_id":"r1"}],"only_new":true}`, 400},
	} {
		rec := authGet(srv, http.MethodPost, tc.path, tc.body)
		if rec.Code != tc.want {
			t.Errorf("%s = %d, want %d: %s", name, rec.Code, tc.want, rec.Body.String())
		}
	}
	if tasks.clearCalled {
		t.Fatal("a refused bulk clear cleared a run")
	}
}

// TestBulkTaskInstancesMarkAndDelete is the task instances list's bulk "Mark
// as..." and "Delete" (#2909), with the entities the page sends.
func TestBulkTaskInstancesMarkAndDelete(t *testing.T) {
	runs := &dagRuns{fakeRunRepo: fakeRunRepo{runs: []domain.DagRun{{DagID: "etl", RunID: "r1", State: domain.DagRunStateFailed}}}}
	tasks := &deletingTasks{fakeTaskRepo: fakeTaskRepo{tis: []domain.TaskInstance{
		{DagID: "etl", TaskID: "extract", RunID: "r1", MapIndex: -1, State: domain.TaskStateFailed},
		{DagID: "etl", TaskID: "load", RunID: "r1", MapIndex: -1, State: domain.TaskStateFailed},
	}}}
	audit := &fakeAuditWriter{}
	srv := bulkServer(bulkAdmin(), runs, tasks, audit)

	out := patchBulk(t, srv, "/api/v2/dags/~/dagRuns/~/taskInstances",
		`{"actions":[{"action":"update","action_on_non_existence":"skip","update_mask":["new_state"],"entities":[
			{"dag_id":"etl","dag_run_id":"r1","task_id":"load","map_index":-1,"new_state":"success","note":null,
			 "include_upstream":false,"include_downstream":false,"include_future":false,"include_past":false}]}]}`)
	if got := out["update"]; got == nil || !slices.Equal(got.Success, []string{"etl.r1.load[-1]"}) || len(got.Errors) != 0 {
		t.Fatalf("update = %+v", got)
	}
	if tasks.setTaskID != "load" || tasks.setState != "success" {
		t.Fatalf("marked %q as %q, want load as success", tasks.setTaskID, tasks.setState)
	}

	// A missing task instance with "fail" fails the action; the page's
	// delete names map indexes and skips missing ones.
	out = patchBulk(t, srv, "/api/v2/dags/etl/dagRuns/r1/taskInstances",
		`{"actions":[{"action":"delete","entities":[{"task_id":"extract","map_index":-1},{"task_id":"gone","map_index":-1}]}]}`)
	if got := out["delete"]; got == nil || len(got.Success) != 0 || len(got.Errors) != 1 || got.Errors[0]["status_code"] != float64(404) {
		t.Fatalf("delete with a missing task = %+v, want one 404 and nothing deleted", got)
	}
	out = patchBulk(t, srv, "/api/v2/dags/~/dagRuns/~/taskInstances",
		`{"actions":[{"action":"delete","action_on_non_existence":"skip","entities":[
			{"dag_id":"etl","dag_run_id":"r1","task_id":"extract","map_index":-1},
			{"dag_id":"etl","dag_run_id":"r1","task_id":"gone","map_index":-1}]}]}`)
	if got := out["delete"]; got == nil || !slices.Equal(got.Success, []string{"etl.r1.extract[-1]"}) {
		t.Fatalf("delete = %+v, want extract deleted", got)
	}
	if !slices.Equal(tasks.deleted, []string{"extract[-1]"}) {
		t.Fatalf("deleted = %v", tasks.deleted)
	}
	if !slices.ContainsFunc(audit.calls, func(a recordedAudit) bool { return a.action == "taskinstance.delete" && a.taskID == "extract" }) {
		t.Fatalf("the delete left no audit entry: %+v", audit.calls)
	}
}

// TestBulkTaskInstancesAllMapIndexes pins that an entity with no map index
// stands for every map index of its task, as on Airflow.
func TestBulkTaskInstancesAllMapIndexes(t *testing.T) {
	runs := &dagRuns{fakeRunRepo: fakeRunRepo{runs: []domain.DagRun{{DagID: "etl", RunID: "r1", State: domain.DagRunStateSuccess}}}}
	tasks := &deletingTasks{fakeTaskRepo: fakeTaskRepo{tis: []domain.TaskInstance{
		{DagID: "etl", TaskID: "fan", RunID: "r1", MapIndex: 0, State: domain.TaskStateSuccess},
		{DagID: "etl", TaskID: "fan", RunID: "r1", MapIndex: 1, State: domain.TaskStateSuccess},
		{DagID: "etl", TaskID: "fanout", RunID: "r1", MapIndex: -1, State: domain.TaskStateSuccess},
	}}}
	srv := bulkServer(bulkAdmin(), runs, tasks, nil)
	out := patchBulk(t, srv, "/api/v2/dags/etl/dagRuns/r1/taskInstances",
		`{"actions":[{"action":"delete","entities":["fan"]}]}`)
	if got := out["delete"]; got == nil || !slices.Equal(got.Success, []string{"etl.r1.fan[0]", "etl.r1.fan[1]"}) {
		t.Fatalf("delete = %+v, want both map indexes of fan and not fanout", got)
	}
	if len(tasks.tis) != 1 || tasks.tis[0].TaskID != "fanout" {
		t.Fatalf("left %+v", tasks.tis)
	}
}

// TestDeleteTaskInstance is the Delete Task Instance action of the task page
// (#2909): 204, 404 for an unknown one, the store's 409 passed on, and a
// map_index that is not one refused before the store.
func TestDeleteTaskInstance(t *testing.T) {
	runs := &dagRuns{fakeRunRepo: fakeRunRepo{runs: []domain.DagRun{{DagID: "etl", RunID: "r1", State: domain.DagRunStateSuccess}}}}
	tasks := &deletingTasks{fakeTaskRepo: fakeTaskRepo{tis: []domain.TaskInstance{
		{DagID: "etl", TaskID: "a", RunID: "r1", MapIndex: -1, State: domain.TaskStateSuccess},
	}}}
	srv := bulkServer(bulkAdmin(), runs, tasks, nil)
	if rec := authGet(srv, http.MethodDelete, "/api/v2/dags/etl/dagRuns/r1/taskInstances/a?map_index=x", ""); rec.Code != http.StatusBadRequest {
		t.Fatalf("bad map_index = %d", rec.Code)
	}
	if rec := authGet(srv, http.MethodDelete, "/api/v2/dags/etl/dagRuns/r1/taskInstances/a", ""); rec.Code != http.StatusNoContent {
		t.Fatalf("delete = %d: %s", rec.Code, rec.Body.String())
	}
	if rec := authGet(srv, http.MethodDelete, "/api/v2/dags/etl/dagRuns/r1/taskInstances/a", ""); rec.Code != http.StatusNotFound {
		t.Fatalf("second delete = %d, want 404", rec.Code)
	}
	tasks.refuse = domain.Safef(domain.ErrConflict, "the run is running")
	if rec := authGet(srv, http.MethodDelete, "/api/v2/dags/etl/dagRuns/r1/taskInstances/b", ""); rec.Code != http.StatusConflict {
		t.Fatalf("refused delete = %d, want 409", rec.Code)
	}
	viewer := bulkServer(&auth.User{ID: "v", TenantID: "default", Roles: []string{"viewer"}}, runs, tasks, nil)
	if rec := authGet(viewer, http.MethodDelete, "/api/v2/dags/etl/dagRuns/r1/taskInstances/a", ""); rec.Code != http.StatusForbidden {
		t.Fatalf("viewer delete = %d, want 403", rec.Code)
	}
}
