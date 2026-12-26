//go:build integration

package serverapp

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/dexadata/dexaflow/internal/api"
	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/config"
	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/observability"
	"github.com/dexadata/dexaflow/internal/storage"
)

// TestEngineSwitchWiringAgainstPostgres locks the wiring of
// experimental.engine (ADR 0126 item 10): read from the environment, it
// decides whether the API server the boot path builds refuses a version with
// a stream task.
func TestEngineSwitchWiringAgainstPostgres(t *testing.T) {
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		t.Skip("DATABASE_URL must point at a migrated database for integration tests")
	}
	ctx := context.Background()
	pg, err := storage.NewPostgres(ctx, storage.DatabaseOptions{URL: url})
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(pg.Close)
	repo := storage.NewRepository(pg)
	email := fmt.Sprintf("engine_%d@example.com", time.Now().UnixNano())
	const password = "engine-switch-pw-1"
	if _, cerr := repo.CreateUser(ctx, "default", email, password, []string{"admin"}); cerr != nil {
		t.Fatalf("CreateUser: %v", cerr)
	}
	body, err := json.Marshal(domain.DAGSpec{SchemaVersion: "1.0", DagID: "engine_switch", DagVersion: "v1", Image: "img:v1",
		Streams: map[string]domain.StreamSpec{"orders": {
			Source: domain.StreamSource{ConnID: "pg", Table: "orders"},
			Sink:   domain.StreamSink{ConnID: "lake", Path: "raw/orders"}}},
		Tasks: []domain.TaskSpec{
			streamTask("orders.plan", domain.StreamRolePlan),
			streamTask("orders.data", domain.StreamRoleData, "orders.plan"),
			streamTask("orders.commit", domain.StreamRoleCommit, "orders.data"),
		}})
	if err != nil {
		t.Fatal(err)
	}
	for _, on := range []string{"false", "true"} {
		t.Run("experimental.engine="+on, func(t *testing.T) {
			t.Setenv("DEXAFLOW_EXPERIMENTAL_ENGINE", on)
			cfg, err := config.LoadServer("", nil)
			if err != nil {
				t.Fatalf("LoadServer: %v", err)
			}
			cfg.Auth.JWT.Secret = "wiring-secret-0123456789abcdef-0123"
			cfg.Auth.JWT.TokenTTLSeconds = 3600
			reg := prometheus.NewRegistry()
			tel := &observability.Telemetry{
				Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
				Metrics:  observability.NewMetrics(reg),
				Registry: reg,
				Tracer:   noop.NewTracerProvider().Tracer("test"),
			}
			authn := auth.NewJWTAuthenticator(repo, cfg.Auth.JWT.Secret, time.Hour)
			apiSrv, buildErr := buildAPIServer(cfg, tel, authn, pg, repo, nil, nil, nil, nil, api.ExecutorInfo{}, nil, nil, apiExtras{})
			if buildErr != nil {
				t.Fatalf("buildAPIServer: %v", buildErr)
			}
			call := func(path, bearer, body string) *httptest.ResponseRecorder {
				req := httptest.NewRequestWithContext(ctx, http.MethodPost, path, strings.NewReader(body))
				req.Header.Set("Content-Type", "application/json")
				if bearer != "" {
					req.Header.Set("Authorization", "Bearer "+bearer)
				}
				rec := httptest.NewRecorder()
				apiSrv.Handler.ServeHTTP(rec, req)
				return rec
			}
			login := call("/auth/token", "", fmt.Sprintf(`{"username":%q,"password":%q}`, email, password))
			var session struct {
				AccessToken string `json:"access_token"`
			}
			if login.Code != http.StatusOK || json.Unmarshal(login.Body.Bytes(), &session) != nil {
				t.Fatalf("login = %d %s", login.Code, login.Body.String())
			}
			rec := call("/api/v2/dags/engine_switch/versions/dry_run", session.AccessToken, string(body))
			gated := strings.Contains(rec.Body.String(), "experimental.engine")
			if on == "false" && (rec.Code != http.StatusBadRequest || !gated) {
				t.Errorf("dry run with the switch off = %d %s, want 400 naming experimental.engine", rec.Code, rec.Body.String())
			}
			if on == "true" && gated {
				t.Errorf("dry run with the switch on = %d %s, want no engine refusal", rec.Code, rec.Body.String())
			}
		})
	}
}

// streamTask is a task of the stream "orders" declaring both its connections.
func streamTask(id string, role domain.StreamRole, deps ...string) domain.TaskSpec {
	return domain.TaskSpec{TaskID: id, Type: domain.TaskTypeStream, Connections: []string{"pg", "lake"},
		DependsOn: deps, Stream: &domain.TaskStream{Name: "orders", Role: role}}
}
