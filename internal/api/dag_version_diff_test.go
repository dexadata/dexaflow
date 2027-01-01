package api

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/domain"
)

// diffSpecs serves fixed specs by version number.
type diffSpecs map[int]domain.DAGSpec

func (d diffSpecs) GetDagVersionSpec(_ context.Context, _, dagID string, n int) (domain.DagVersion, domain.DAGSpec, error) {
	s, ok := d[n]
	if !ok {
		return domain.DagVersion{}, domain.DAGSpec{}, domain.Safef(domain.ErrNotFound, "version %d of dag %q not found", n, dagID)
	}
	return domain.DagVersion{VersionNumber: n}, s, nil
}

func diffServer(src DagSourceReader) *gin.Engine {
	return newTestServer(Dependencies{
		Observability: ObservabilityDeps{Logger: discardLogger()},
		Server:        ServerDeps{CORSOrigins: []string{"*"}},
		Auth: AuthDeps{
			Authenticator: &fakeAuthn{user: &auth.User{ID: "u1", TenantID: "default", Roles: []string{"admin"}}},
			RateLimiter:   auth.NewRateLimiter(100, time.Minute),
		},
		Stores: StoreDeps{DagSources: src, DagVersions: &fakeVersionLister{}},
	})
}

func twoVersions() diffSpecs {
	return diffSpecs{
		1: {DagID: "etl", DagVersion: "c-1", Schedule: strPtrOrNil("@daily"), Source: "# v1", Tasks: []domain.TaskSpec{
			{TaskID: "extract", Type: domain.TaskTypePython, Retries: intPtr(1)},
			{TaskID: "gone", Type: domain.TaskTypePython},
		}},
		2: {DagID: "etl", DagVersion: "c-2", Schedule: strPtrOrNil("@hourly"), Source: "# v2", Tasks: []domain.TaskSpec{
			{TaskID: "extract", Type: domain.TaskTypePython, Retries: intPtr(3)},
			{TaskID: "load", Type: domain.TaskTypePython, DependsOn: []string{"extract"}},
		}},
	}
}

func TestDagVersionDiffReportsEachChangedPath(t *testing.T) {
	rec := authGet(diffServer(twoVersions()), http.MethodGet, "/api/v2/dags/etl/dagVersions/diff?base_version_number=1&target_version_number=2", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d: %s", rec.Code, rec.Body.String())
	}
	var got dagVersionDiffDTO
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got.Mode != "observed_state" || got.ValuesStatus != "available" || got.Truncated || got.TotalChanges != len(got.Changes) {
		t.Errorf("header = %+v", got)
	}
	byPath := map[string]dagVersionDiffChangeDTO{}
	for _, c := range got.Changes {
		byPath[c.Path] = c
	}
	for path, want := range map[string]string{
		"/dag/dag_version":           "changed provenance provenance",
		"/dag/schedule":              "changed schedule execution",
		"/dag/tasks/extract/retries": "changed task execution",
		"/dag/tasks/gone":            "removed task execution",
		"/dag/tasks/load":            "added task execution",
	} {
		c, ok := byPath[path]
		if !ok {
			t.Errorf("no change at %s; got %v", path, got.Changes)
			continue
		}
		if have := c.Operation + " " + c.Category + " " + c.Impact; have != want {
			t.Errorf("%s = %q, want %q", path, have, want)
		}
	}
	if _, ok := byPath["/dag/source"]; ok {
		t.Error("the dag.py source is part of the diff")
	}
	if c := byPath["/dag/tasks/load"]; c.BeforeDigest != nil || c.AfterDigest == nil || c.BeforeValue != nil {
		t.Errorf("added change sides = %+v", c)
	}
	if len(got.Changes) != 5 {
		t.Errorf("%d changes, want 5: %+v", len(got.Changes), got.Changes)
	}
}

func TestDagVersionDiffBoundsAndRefusals(t *testing.T) {
	srv := diffServer(twoVersions())
	rec := authGet(srv, http.MethodGet, "/api/v2/dags/etl/dagVersions/diff?base_version_number=1&target_version_number=2&max_changes=2", "")
	var got dagVersionDiffDTO
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if !got.Truncated || len(got.Changes) != 2 || got.TotalChanges != 5 {
		t.Errorf("bounded diff = truncated %v, %d changes, total %d", got.Truncated, len(got.Changes), got.TotalChanges)
	}
	for q, status := range map[string]int{
		"base_version_number=1":                                       http.StatusUnprocessableEntity,
		"base_version_number=0&target_version_number=2":               http.StatusUnprocessableEntity,
		"base_version_number=1&target_version_number=2&max_changes=0": http.StatusUnprocessableEntity,
		"base_version_number=1&target_version_number=9":               http.StatusNotFound,
	} {
		if rec := authGet(srv, http.MethodGet, "/api/v2/dags/etl/dagVersions/diff?"+q, ""); rec.Code != status {
			t.Errorf("%s: status %d, want %d", q, rec.Code, status)
		}
	}
}
