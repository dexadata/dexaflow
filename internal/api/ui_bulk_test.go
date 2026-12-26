package api

import (
	"encoding/json"
	"net/http"
	"testing"

	"github.com/gin-gonic/gin"

	"github.com/dexadata/dexaflow/internal/domain"
)

// bulkOutcome is the decoded BulkResponse of a bulk PATCH.
type bulkOutcome map[string]*struct {
	Success []string         `json:"success"`
	Errors  []map[string]any `json:"errors"`
}

func patchBulk(t *testing.T, srv *gin.Engine, path, body string) bulkOutcome {
	t.Helper()
	rec := authGet(srv, http.MethodPatch, path, body)
	if rec.Code != http.StatusOK {
		t.Fatalf("PATCH %s = %d, want 200: %s", path, rec.Code, rec.Body.String())
	}
	var out bulkOutcome
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("decode %s: %v", rec.Body.String(), err)
	}
	return out
}

// TestBulkVariablesImportAndDelete is the Variables page's "Import Variables"
// dialog and its bulk delete (#2909): both send PATCH /api/v2/variables with
// Airflow's BulkBody, which answered 501, so the import failed silently and
// selected variables could not be deleted together.
func TestBulkVariablesImportAndDelete(t *testing.T) {
	store := &fakeVariableStore{vars: map[string]domain.Variable{"old": {Key: "old", Value: "1"}}}
	srv := variablesServer(store)

	// Import with "fail" on existence: an existing key fails the whole action.
	out := patchBulk(t, srv, "/api/v2/variables",
		`{"actions":[{"action":"create","action_on_existence":"fail","entities":[{"key":"old","value":"2"},{"key":"new","value":"x"}]}]}`)
	if got := out["create"]; got == nil || len(got.Success) != 0 || len(got.Errors) != 1 || got.Errors[0]["status_code"] != float64(409) {
		t.Fatalf("create fail = %+v, want one 409 error and nothing created", got)
	}
	if _, ok := store.vars["new"]; ok {
		t.Fatal("a failed create action must create nothing")
	}

	// "skip" creates only the new keys; a JSON value is stored as its JSON text.
	out = patchBulk(t, srv, "/api/v2/variables",
		`{"actions":[{"action":"create","action_on_existence":"skip","entities":[{"key":"old","value":"2"},{"key":"new","value":{"a":1}}]}]}`)
	if got := out["create"]; got == nil || len(got.Success) != 1 || got.Success[0] != "new" {
		t.Fatalf("create skip = %+v, want success [new]", got)
	}
	if store.vars["old"].Value != "1" || store.vars["new"].Value != `{"a":1}` {
		t.Fatalf("after skip: old=%q new=%q", store.vars["old"].Value, store.vars["new"].Value)
	}

	// "overwrite" replaces the existing value.
	patchBulk(t, srv, "/api/v2/variables",
		`{"actions":[{"action":"create","action_on_existence":"overwrite","entities":[{"key":"old","value":"3"}]}]}`)
	if store.vars["old"].Value != "3" {
		t.Fatalf("overwrite left old=%q", store.vars["old"].Value)
	}

	// Update with a mask touches only the named field.
	store.vars["old"] = domain.Variable{Key: "old", Value: "3", Description: "keep"}
	patchBulk(t, srv, "/api/v2/variables",
		`{"actions":[{"action":"update","update_mask":["value"],"entities":[{"key":"old","value":"4","description":"drop"}]}]}`)
	if v := store.vars["old"]; v.Value != "4" || v.Description != "keep" {
		t.Fatalf("masked update = %+v", v)
	}

	// Delete by key, the form the Variables page sends; a missing key with
	// "fail" fails the action, with "skip" it is left out.
	out = patchBulk(t, srv, "/api/v2/variables",
		`{"actions":[{"action":"delete","entities":["old","gone"]}]}`)
	if got := out["delete"]; got == nil || len(got.Errors) != 1 || got.Errors[0]["status_code"] != float64(404) {
		t.Fatalf("delete fail = %+v, want one 404 error", got)
	}
	if _, ok := store.vars["old"]; !ok {
		t.Fatal("a failed delete action must delete nothing")
	}
	out = patchBulk(t, srv, "/api/v2/variables",
		`{"actions":[{"action":"delete","action_on_non_existence":"skip","entities":["old",{"key":"new"},"gone"]}]}`)
	if got := out["delete"]; got == nil || len(got.Success) != 2 {
		t.Fatalf("delete skip = %+v, want success [old new]", got)
	}
	if len(store.vars) != 0 {
		t.Fatalf("variables left after delete: %v", store.vars)
	}
	if out["create"] != nil || out["update"] != nil {
		t.Errorf("actions not requested must be null: %+v", out)
	}
}

// TestBulkConnectionsDelete is the Connections page's bulk delete (#2909).
func TestBulkConnectionsDelete(t *testing.T) {
	store := &fakeConnStore{conns: map[string]domain.Connection{
		"a": {ConnID: "a", ConnType: "http"}, "b": {ConnID: "b", ConnType: "http"},
	}}
	srv := connServer(store)
	out := patchBulk(t, srv, "/api/v2/connections",
		`{"actions":[{"action":"delete","action_on_non_existence":"skip","entities":["a","b","gone"]}]}`)
	if got := out["delete"]; got == nil || len(got.Success) != 2 || len(got.Errors) != 0 {
		t.Fatalf("delete = %+v, want success [a b]", got)
	}
	if len(store.conns) != 0 {
		t.Fatalf("connections left: %v", store.conns)
	}
	out = patchBulk(t, srv, "/api/v2/connections",
		`{"actions":[{"action":"create","entities":[{"connection_id":"c","conn_type":"postgres","host":"db","password":"s"}]}]}`)
	if got := out["create"]; got == nil || len(got.Success) != 1 {
		t.Fatalf("create = %+v", got)
	}
	if c := store.conns["c"]; c.Host != "db" || c.Password != "s" {
		t.Fatalf("created connection = %+v", c)
	}
}

// TestBulkRefusesAnUnknownAction: a body Airflow would refuse is a 400, not a
// silent no-op.
func TestBulkRefusesAnUnknownAction(t *testing.T) {
	srv := variablesServer(&fakeVariableStore{vars: map[string]domain.Variable{}})
	rec := authGet(srv, http.MethodPatch, "/api/v2/variables", `{"actions":[{"action":"clear","entities":["k"]}]}`)
	if rec.Code != http.StatusBadRequest {
		t.Errorf("unknown action = %d, want 400: %s", rec.Code, rec.Body.String())
	}
}
