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
	"github.com/dexadata/dexaflow/internal/secrets"
	"github.com/dexadata/dexaflow/internal/storage"
)

// TestConnectionPoolSlotsWiringAgainstPostgres locks the wiring of
// scheduler.pools.connection_slots (ADR 0128 item 4): read from the
// environment, the API server the boot path builds makes the register create
// the pool of a stream's source connection with that many slots, and only
// while pools are on.
func TestConnectionPoolSlotsWiringAgainstPostgres(t *testing.T) {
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
	cipher, err := secrets.NewAESGCM([]byte("connection-pool-wiring-key-0123!"))
	if err != nil {
		t.Fatal(err)
	}
	repo := storage.NewRepository(pg, storage.WithCipher(cipher))
	suffix := time.Now().UnixNano()
	email := fmt.Sprintf("connpool_%d@example.com", suffix)
	const password = "conn-pool-wiring-pw-1"
	if _, cerr := repo.CreateUser(ctx, "default", email, password, []string{"admin"}); cerr != nil {
		t.Fatalf("CreateUser: %v", cerr)
	}
	src, sink := fmt.Sprintf("pg_%d", suffix), fmt.Sprintf("lake_%d", suffix)
	for _, id := range []string{src, sink} {
		if serr := repo.SetConnection(ctx, "default", domain.Connection{ConnID: id, ConnType: "postgres", Host: "db"}); serr != nil {
			t.Fatalf("SetConnection %s: %v", id, serr)
		}
	}
	task := func(id string, role domain.StreamRole, deps ...string) domain.TaskSpec {
		return domain.TaskSpec{TaskID: id, Type: domain.TaskTypeStream, Connections: []string{src, sink},
			DependsOn: deps, Stream: &domain.TaskStream{Name: "orders", Role: role}}
	}
	body, err := json.Marshal(domain.DAGSpec{SchemaVersion: "1.0", DagID: "conn_pool_wiring", DagVersion: "v1", Image: "img:v1",
		Streams: map[string]domain.StreamSpec{"orders": {
			Source: domain.StreamSource{ConnID: src, Table: "orders"},
			Sink:   domain.StreamSink{ConnID: sink, Path: "raw/orders"}}},
		Tasks: []domain.TaskSpec{
			task("orders.plan", domain.StreamRolePlan),
			task("orders.data", domain.StreamRoleData, "orders.plan"),
			task("orders.commit", domain.StreamRoleCommit, "orders.data"),
		}})
	if err != nil {
		t.Fatal(err)
	}
	report := fmt.Sprintf("created pool %s with 3 slots", domain.ConnectionPoolName(src))
	for _, pools := range []string{"false", "true"} {
		t.Run("scheduler.pools.enabled="+pools, func(t *testing.T) {
			t.Setenv("DEXAFLOW_EXPERIMENTAL_ENGINE", "true")
			t.Setenv("DEXAFLOW_SCHEDULER_POOLS_ENABLED", pools)
			t.Setenv("DEXAFLOW_SCHEDULER_POOLS_CONNECTION_SLOTS", "3")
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
			rec := call("/api/v2/dags/conn_pool_wiring/versions/dry_run", session.AccessToken, string(body))
			if rec.Code != http.StatusOK {
				t.Fatalf("dry run = %d %s, want 200", rec.Code, rec.Body.String())
			}
			if got := strings.Contains(rec.Body.String(), report); got != (pools == "true") {
				t.Errorf("dry run body %s reports the pool = %v, want %v", rec.Body.String(), got, pools == "true")
			}
		})
	}
}
