package cli

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestDeleteDag(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name        string
		deregister  bool
		wantQuery   string
		wantPathEnd string
	}{
		{"clear history", false, "", "/api/v2/dags/etl"},
		{"deregister", true, "deregister=true", "/api/v2/dags/etl"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var gotMethod, gotPath, gotQuery, gotAuth string
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				gotMethod, gotPath, gotQuery, gotAuth = r.Method, r.URL.Path, r.URL.RawQuery, r.Header.Get("Authorization")
				w.WriteHeader(http.StatusNoContent)
			}))
			defer srv.Close()

			status, _, err := deleteDag(context.Background(), srv.URL, "tok", "etl", tc.deregister)
			if err != nil {
				t.Fatalf("deleteDag: %v", err)
			}
			if status != http.StatusNoContent {
				t.Errorf("status = %d", status)
			}
			if gotMethod != http.MethodDelete {
				t.Errorf("method = %s, want DELETE", gotMethod)
			}
			if gotPath != tc.wantPathEnd {
				t.Errorf("path = %s, want %s", gotPath, tc.wantPathEnd)
			}
			if gotQuery != tc.wantQuery {
				t.Errorf("query = %q, want %q", gotQuery, tc.wantQuery)
			}
			if gotAuth != "Bearer tok" {
				t.Errorf("auth = %q, want Bearer tok", gotAuth)
			}
		})
	}
}

// TestDagsDeleteUsesConfigToken pins the same contract as the runs commands:
// after `dexaflow auth login` the persisted JWT must be sent, so deleting a DAG
// does not fail with "missing bearer token".
func TestDagsDeleteUsesConfigToken(t *testing.T) {
	var gotAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	cfgPath := seedSessionConfig(t, srv.URL, "jwt-from-config")
	if _, _, err := run(t, "dags", "delete", "etl", "--config", cfgPath); err != nil {
		t.Fatalf("dags delete with a logged-in session: %v", err)
	}
	if gotAuth != "Bearer jwt-from-config" {
		t.Errorf("auth = %q, want the token persisted by login (Bearer jwt-from-config)", gotAuth)
	}
}

// TestDagsDeleteFlagTokenBeatsConfig pins the top of the precedence chain for
// `dags delete`: an explicit --token overrides the persisted session.
func TestDagsDeleteFlagTokenBeatsConfig(t *testing.T) {
	var gotAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	cfgPath := seedSessionConfig(t, srv.URL, "jwt-from-config")
	if _, _, err := run(t, "dags", "delete", "etl", "--config", cfgPath, "--token", "flag-token"); err != nil {
		t.Fatalf("dags delete --token: %v", err)
	}
	if gotAuth != "Bearer flag-token" {
		t.Errorf("auth = %q, want the explicit flag to win (Bearer flag-token)", gotAuth)
	}
}

// A schedule flag against a server that does not answer Dexaflow-Schedule
// (one before 0.6.4, which ignores reset_schedule) warns that the flag may
// not have applied; a server that answers it gets no warning (#2872).
func TestDagsDeleteWarnsWhenTheServerIgnoresTheScheduleFlag(t *testing.T) {
	isolatedHome(t)
	for header, warned := range map[string]bool{"": true, "kept": false} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			if header != "" {
				w.Header().Set("Dexaflow-Schedule", header)
			}
			w.WriteHeader(http.StatusNoContent)
		}))
		_, errOut, err := run(t, "dags", "delete", "etl", "--server", srv.URL, "--token", "t", "--keep-schedule")
		srv.Close()
		if err != nil {
			t.Fatalf("header %q: %v", header, err)
		}
		if got := strings.Contains(errOut, "may not have kept"); got != warned {
			t.Errorf("header %q: warned=%v, want %v: %q", header, got, warned, errOut)
		}
	}
}

// TestDagsDeleteScheduleFlags: --keep-schedule and --reset-schedule pass
// reset_schedule on a history clear (#2872); together, or with --deregister,
// they are refused before any request.
func TestDagsDeleteScheduleFlags(t *testing.T) {
	isolatedHome(t)
	var queries []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		queries = append(queries, r.URL.RawQuery)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()
	for flag, want := range map[string]string{"--keep-schedule": "reset_schedule=false", "--reset-schedule": "reset_schedule=true"} {
		queries = nil
		if _, errOut, err := run(t, "dags", "delete", "etl", "--server", srv.URL, "--token", "t", flag); err != nil {
			t.Fatalf("%s: %v (%s)", flag, err, errOut)
		}
		if len(queries) != 1 || queries[0] != want {
			t.Errorf("%s sent %v, want %q", flag, queries, want)
		}
	}
	queries = nil
	for _, extra := range [][]string{{"--keep-schedule", "--reset-schedule"}, {"--deregister", "--keep-schedule"}} {
		args := append([]string{"dags", "delete", "etl", "--server", srv.URL, "--token", "t"}, extra...)
		if _, _, err := run(t, args...); err == nil {
			t.Errorf("%v: want an error", extra)
		}
	}
	if len(queries) != 0 {
		t.Errorf("a refused command reached the server: %v", queries)
	}
}
