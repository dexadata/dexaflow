package api

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/domain"
)

// A register of content already registered changes nothing, so it logs and
// counts no unpinned image and no unit misfit; it still answers the warnings.
func TestRegisterThatChangesNothingCountsNothing(t *testing.T) {
	unit, err := domain.ParseResourceUnit(domain.ResourceUnitConfig{CPU: "250m", Memory: "512Mi", Enforce: domain.UnitEnforceWarn, MaxSize: 8})
	if err != nil {
		t.Fatal(err)
	}
	misfits, counts, logs := &fakeUnitMisfits{}, &fakeUnpinned{}, &bytes.Buffer{}
	repo := &fakeVersionRepo{created: false}
	srv := newTestServer(Dependencies{
		Observability: ObservabilityDeps{Logger: slog.New(slog.NewJSONHandler(logs, nil))},
		Server:        ServerDeps{CORSOrigins: []string{"*"}},
		Auth: AuthDeps{
			Authenticator: &fakeAuthn{user: &auth.User{ID: "u1", TenantID: "default", Roles: []string{"admin"}}},
			RateLimiter:   auth.NewRateLimiter(100, time.Minute),
		},
		Execution: ExecutionDeps{ResourceUnit: unit, UnitMisfits: misfits, RequireDigest: domain.DigestRequireWarn, UnpinnedImages: counts},
		Stores:    StoreDeps{Versions: repo},
	})
	big := `{"schema_version":"1.0","dag_id":"etl","dag_version":"v1","image":"ghcr.io/acme/etl:v1","tasks":[` +
		`{"task_id":"train","type":"python","entrypoint":"dag:a","resources":{"limits":{"cpu":"2"}}}]}`

	rec := authGet(srv, http.MethodPost, "/api/v2/dags/etl/versions", big)

	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "deploy.require_digest") {
		t.Fatalf("register = %d %s, want 200 with the warnings", rec.Code, rec.Body.String())
	}
	if len(misfits.stages) != 0 || len(counts.seen) != 0 {
		t.Errorf("counted misfits %v and unpinned %v for a register that changed nothing", misfits.stages, counts.seen)
	}
	if strings.Contains(logs.String(), "admitting") {
		t.Errorf("logged %q for a register that changed nothing", logs.String())
	}

	repo.created = true
	if rec := authGet(srv, http.MethodPost, "/api/v2/dags/etl/versions", big); rec.Code != http.StatusCreated {
		t.Fatalf("new version = %d %s, want 201", rec.Code, rec.Body.String())
	}
	if len(misfits.stages) != 1 || len(counts.seen) != 1 {
		t.Errorf("new version: counted misfits %v and unpinned %v, want one of each", misfits.stages, counts.seen)
	}
}

// The register answer says whether the version is the DAG's current one and
// names the current version, so a client can tell a register of an older
// version's content, which changes nothing that runs.
func TestRegisterAnswerSaysWhetherTheVersionIsCurrent(t *testing.T) {
	for _, tc := range []struct {
		name string
		repo *fakeVersionRepo
		code int
		want bool
		cur  string
	}{
		{"new version", &fakeVersionRepo{created: true, currentVersion: "v1", isCurrent: true}, http.StatusCreated, true, "v1"},
		{"older content", &fakeVersionRepo{currentVersion: "v2"}, http.StatusOK, false, "v2"},
		{"current content", &fakeVersionRepo{currentVersion: "v1", isCurrent: true}, http.StatusOK, true, "v1"},
	} {
		rec := authGet(versionServer(tc.repo), http.MethodPost, "/api/v2/dags/etl/versions", validSpecJSON)
		var got struct {
			Current        *bool  `json:"current"`
			CurrentVersion string `json:"current_version"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil || rec.Code != tc.code {
			t.Fatalf("%s: register = %d %s", tc.name, rec.Code, rec.Body.String())
		}
		if got.Current == nil || *got.Current != tc.want || got.CurrentVersion != tc.cur {
			t.Errorf("%s: current = %v, current_version = %q; want %v, %q", tc.name, got.Current, got.CurrentVersion, tc.want, tc.cur)
		}
	}
}
