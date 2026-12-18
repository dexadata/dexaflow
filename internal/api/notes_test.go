package api

import (
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/domain"
)

func notesServer(runs *fakeRunRepo, tasks *fakeTaskRepo) *gin.Engine {
	return newTestServer(Dependencies{
		Observability: ObservabilityDeps{Logger: discardLogger()},
		Server:        ServerDeps{CORSOrigins: []string{"*"}},
		Auth: AuthDeps{
			Authenticator: &fakeAuthn{user: &auth.User{ID: "u1", TenantID: "default", Roles: []string{"admin"}}},
			RateLimiter:   auth.NewRateLimiter(100, time.Minute),
			TokenTTLSecs:  3600,
		},
		Stores: StoreDeps{Tasks: tasks, DagRuns: runs},
	})
}

// The UI's note editor PATCHes {note} alone; the note must be stored and come
// back, not be answered 200 and dropped (#2755).
func TestPatchDagRunStoresTheNote(t *testing.T) {
	runs := &fakeRunRepo{runs: []domain.DagRun{{DagID: "etl", RunID: "r1", State: domain.DagRunStateSuccess}}}
	srv := notesServer(runs, &fakeTaskRepo{})
	rec := authGet(srv, http.MethodPatch, "/api/v2/dags/etl/dagRuns/r1", `{"note":"rerun after the vendor fix"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("PATCH note = %d (%s)", rec.Code, rec.Body.String())
	}
	var got struct {
		Note  *string `json:"note"`
		State string  `json:"state"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got.Note == nil || *got.Note != "rerun after the vendor fix" {
		t.Errorf("note in the answer = %v", got.Note)
	}
	if runs.setCalls != 0 || got.State != "success" {
		t.Errorf("a note-only PATCH changed the state: %d writes, state %q", runs.setCalls, got.State)
	}
	// null clears it.
	rec = authGet(srv, http.MethodPatch, "/api/v2/dags/etl/dagRuns/r1", `{"note":null}`)
	if rec.Code != http.StatusOK || runs.runs[0].Note != "" || !runs.noteSet {
		t.Errorf("clearing the note = %d, stored %q", rec.Code, runs.runs[0].Note)
	}
	// A state PATCH without a note leaves the note alone.
	runs.runs[0].Note, runs.noteSet = "keep", false
	if rec = authGet(srv, http.MethodPatch, "/api/v2/dags/etl/dagRuns/r1", `{"state":"failed"}`); rec.Code != http.StatusOK {
		t.Fatalf("PATCH state = %d", rec.Code)
	}
	if runs.noteSet || runs.runs[0].Note != "keep" {
		t.Errorf("a state PATCH touched the note: %q", runs.runs[0].Note)
	}
	// update_mask=note ignores the state in the same body, as Airflow does.
	runs.setCalls = 0
	rec = authGet(srv, http.MethodPatch, "/api/v2/dags/etl/dagRuns/r1?update_mask=note", `{"state":"success","note":"only this"}`)
	if rec.Code != http.StatusOK || runs.setCalls != 0 || runs.runs[0].Note != "only this" {
		t.Errorf("update_mask=note: %d, %d state writes, note %q", rec.Code, runs.setCalls, runs.runs[0].Note)
	}
}

func TestPatchTaskInstanceStoresTheNote(t *testing.T) {
	tasks := &fakeTaskRepo{tis: []domain.TaskInstance{{TaskID: "extract", RunID: "r1", State: domain.TaskStateFailed, MapIndex: -1}}}
	srv := notesServer(&fakeRunRepo{runs: []domain.DagRun{{DagID: "etl", RunID: "r1"}}}, tasks)
	// The 3.3 SPA sends the map index as a query parameter.
	rec := authGet(srv, http.MethodPatch, "/api/v2/dags/etl/dagRuns/r1/taskInstances/extract?map_index=-1", `{"note":"flaky upstream"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("PATCH TI note = %d (%s)", rec.Code, rec.Body.String())
	}
	if tasks.setState != "" {
		t.Errorf("a note-only PATCH set the state to %q", tasks.setState)
	}
	if tasks.noteTaskID != "extract" || tasks.noteMapIndex == nil || *tasks.noteMapIndex != -1 {
		t.Errorf("note written to %q map %v", tasks.noteTaskID, tasks.noteMapIndex)
	}
	var got taskInstanceCollectionDTO
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if len(got.TaskInstances) != 1 || got.TaskInstances[0].Note == nil || *got.TaskInstances[0].Note != "flaky upstream" {
		t.Errorf("answer = %s", rec.Body.String())
	}
	// A map index in the path is honored too.
	tasks.noteMapIndex = nil
	if rec = authGet(srv, http.MethodPatch, "/api/v2/dags/etl/dagRuns/r1/taskInstances/extract/3", `{"note":"x"}`); rec.Code != http.StatusOK || tasks.noteMapIndex == nil || *tasks.noteMapIndex != 3 {
		t.Errorf("path map index: %d %v", rec.Code, tasks.noteMapIndex)
	}
	// A map index that is not a number is refused, not widened to every index.
	tasks.noteTaskID = ""
	if rec = authGet(srv, http.MethodPatch, "/api/v2/dags/etl/dagRuns/r1/taskInstances/extract?map_index=abc", `{"note":"x"}`); rec.Code != http.StatusBadRequest || tasks.noteTaskID != "" {
		t.Errorf("map_index=abc: %d, wrote %q", rec.Code, tasks.noteTaskID)
	}
	// State and note together apply both.
	rec = authGet(srv, http.MethodPatch, "/api/v2/dags/etl/dagRuns/r1/taskInstances/extract", `{"new_state":"success","note":"done by hand"}`)
	if rec.Code != http.StatusOK || tasks.setState != "success" || tasks.tis[0].Note != "done by hand" {
		t.Errorf("state+note: %d state %q note %q", rec.Code, tasks.setState, tasks.tis[0].Note)
	}
	// A body with neither is still a bad request.
	if rec := authGet(srv, http.MethodPatch, "/api/v2/dags/etl/dagRuns/r1/taskInstances/extract", `{}`); rec.Code != http.StatusBadRequest {
		t.Errorf("empty PATCH = %d, want 400", rec.Code)
	}
	// A dry run never writes the note.
	tasks.noteTaskID = ""
	if rec := authGet(srv, http.MethodPatch, "/api/v2/dags/etl/dagRuns/r1/taskInstances/extract/dry_run", `{"note":"no"}`); rec.Code != http.StatusOK || tasks.noteTaskID != "" {
		t.Errorf("dry_run note: %d, wrote %q", rec.Code, tasks.noteTaskID)
	}
}
