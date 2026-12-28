package api

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/dexadata/dexaflow/internal/domain"
)

// TestReparseDagFileAnswersWhyNot is the Reparse Dag button (#2909). It
// answered 501, which the UI retried and reported as a broken server. A DAG's
// own file token now answers 409 with how a DAG changes in Dexaflow, and a
// token of no DAG 404, as on Airflow.
func TestReparseDagFileAnswersWhyNot(t *testing.T) {
	srv := dagOnlyServer(&fakeDagRepo{dags: []domain.DAG{{DagID: "etl"}}})
	rec := authGet(srv, http.MethodPut, "/api/v2/parseDagFile/"+synthID("etl", "fileloc"), "")
	if rec.Code != http.StatusConflict {
		t.Fatalf("reparse of etl = %d, want 409: %s", rec.Code, rec.Body.String())
	}
	var p Problem
	if err := json.Unmarshal(rec.Body.Bytes(), &p); err != nil || !strings.Contains(p.Detail, "dexaflow deploy") {
		t.Fatalf("detail = %q (%v), want the refusal", p.Detail, err)
	}
	if rec := authGet(srv, http.MethodPut, "/api/v2/parseDagFile/nope", ""); rec.Code != http.StatusNotFound {
		t.Fatalf("unknown token = %d, want 404", rec.Code)
	}
}
