//go:build integration

package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/storage"
)

// A list request whose query cannot finish within database.statement_timeout_ms
// (the cluster profile renders 30000, #3071) answers an error once the bound
// passes instead of holding its connection and the client without limit. The
// dags table is held by an exclusive lock from another session, so the list
// query waits; statement_timeout counts the lock wait, and Postgres cancels it.
func TestStatementTimeoutCancelsAStuckListRequest(t *testing.T) {
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		t.Skip("DATABASE_URL must point at a migrated database for integration tests")
	}
	ctx := context.Background()
	const timeoutMS = 300
	pg, err := storage.NewPostgres(ctx, storage.DatabaseOptions{URL: url, StatementTimeoutMS: timeoutMS})
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(pg.Close)
	locker, err := storage.NewPostgres(ctx, storage.DatabaseOptions{URL: url})
	if err != nil {
		t.Fatalf("connect locker: %v", err)
	}
	t.Cleanup(locker.Close)

	repo := storage.NewRepository(pg)
	srv := newTestServer(Dependencies{
		Observability: ObservabilityDeps{Logger: discardLogger()},
		Server:        ServerDeps{CORSOrigins: []string{"*"}},
		Auth: AuthDeps{
			Authenticator: &fakeAuthn{user: &auth.User{ID: "u-timeout", TenantID: "default", Roles: []string{"admin"}}},
			RateLimiter:   auth.NewRateLimiter(1000, time.Minute),
			TokenTTLSecs:  3600,
		},
		Stores: StoreDeps{Dags: repo, DagRuns: repo, Tasks: repo, Versions: repo, Specs: repo, DagVersions: repo},
	})

	tx, err := locker.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err = tx.Exec(ctx, `LOCK TABLE dags IN ACCESS EXCLUSIVE MODE`); err != nil {
		t.Fatalf("lock dags: %v", err)
	}

	done := make(chan *httptest.ResponseRecorder, 1)
	start := time.Now()
	go func() {
		rec := httptest.NewRecorder()
		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/api/v2/dags", http.NoBody)
		req.Header.Set("Authorization", "Bearer test")
		srv.ServeHTTP(rec, req)
		done <- rec
	}()

	select {
	case rec := <-done:
		elapsed := time.Since(start)
		if rec.Code < http.StatusInternalServerError {
			t.Errorf("GET /api/v2/dags behind a lock = %d (%s), want a 5xx once the statement timeout passes", rec.Code, rec.Body.String())
		}
		if body := rec.Body.String(); strings.Contains(body, "statement") || strings.Contains(body, "SQLSTATE") {
			t.Errorf("error body leaks the database error: %s", body)
		}
		if elapsed < timeoutMS*time.Millisecond {
			t.Errorf("answered after %s, before the %d ms statement timeout: the query did not wait on the lock", elapsed, timeoutMS)
		}
	case <-time.After(10 * time.Second):
		_ = tx.Rollback(ctx)
		<-done
		t.Fatalf("GET /api/v2/dags still waiting after 10 s with a %d ms statement timeout: the request hangs instead of failing", timeoutMS)
	}
}
