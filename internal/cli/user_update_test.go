package cli

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"

	apiclient "github.com/dexadata/dexaflow/pkg/client"
)

// userAdminServer is a control plane with users users, that records each
// PATCH body.
type userAdminServer struct {
	*httptest.Server
	mu      sync.Mutex
	patches map[string]map[string]any
	status  int
}

func newUserAdminServer(t *testing.T, users int) *userAdminServer {
	t.Helper()
	s := &userAdminServer{patches: map[string]map[string]any{}, status: http.StatusOK}
	all := make([]apiclient.UserListItem, 0, users)
	for i := range users {
		all = append(all, apiclient.UserListItem{Id: fmt.Sprintf("u-%d", i), Email: fmt.Sprintf("User%d@Example.com", i), IsActive: true, Roles: []string{"viewer"}})
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v2/users", func(w http.ResponseWriter, r *http.Request) {
		limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
		offset, _ := strconv.Atoi(r.URL.Query().Get("offset"))
		end := min(offset+limit, len(all))
		page := all[min(offset, len(all)):end]
		total := len(all)
		writeJSON(t, w, apiclient.UserCollection{Users: &page, TotalEntries: &total})
	})
	mux.HandleFunc("PATCH /api/v2/users/{id}", func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decoding PATCH body: %v", err)
		}
		s.mu.Lock()
		s.patches[r.PathValue("id")] = body
		s.mu.Unlock()
		if s.status != http.StatusOK {
			w.WriteHeader(s.status)
			_, _ = io.WriteString(w, `{"detail":"the tenant would have no active admin left"}`)
			return
		}
		roles := []string{"viewer"}
		if rs, ok := body["roles"].([]any); ok {
			roles = roles[:0]
			for _, r := range rs {
				roles = append(roles, r.(string))
			}
		}
		active := true
		if a, ok := body["is_active"].(bool); ok {
			active = a
		}
		writeJSON(t, w, apiclient.User{Id: r.PathValue("id"), Email: "bob@example.com", Roles: roles, IsActive: active})
	})
	s.Server = httptest.NewServer(mux)
	t.Cleanup(s.Close)
	return s
}

func runUpdateUser(t *testing.T, srv *userAdminServer, stdin string, args ...string) (string, error) {
	t.Helper()
	root := NewRootCommand()
	var out bytes.Buffer
	root.SetOut(&out)
	root.SetErr(io.Discard)
	root.SetIn(strings.NewReader(stdin))
	root.SetArgs(append([]string{"auth", "update-user", "--server", srv.URL, "--token", "admin-token",
		"--config", filepath.Join(t.TempDir(), "config.yaml")}, args...))
	err := root.ExecuteContext(t.Context())
	return out.String(), err
}

func TestUpdateUserByEmailSetsRolesAndDeactivates(t *testing.T) {
	srv := newUserAdminServer(t, 250)
	out, err := runUpdateUser(t, srv, "", "--email", "user237@example.com", "--role", "editor", "--role", "operator", "--deactivate")
	if err != nil {
		t.Fatalf("update-user: %v", err)
	}
	body, ok := srv.patches["u-237"]
	if !ok {
		t.Fatalf("no PATCH for the user found on the third page: %v", srv.patches)
	}
	if fmt.Sprint(body["roles"]) != "[editor operator]" || body["is_active"] != false {
		t.Errorf("PATCH body = %v", body)
	}
	if _, has := body["password"]; has {
		t.Errorf("a password was sent: %v", body)
	}
	if !strings.Contains(out, "roles editor,operator, inactive") {
		t.Errorf("output = %q", out)
	}
}

func TestUpdateUserPasswordFromStdinAndNoRoles(t *testing.T) {
	srv := newUserAdminServer(t, 1)
	if _, err := runUpdateUser(t, srv, "a-new-password\n", "--id", "u-0", "--password-stdin", "--no-roles"); err != nil {
		t.Fatalf("update-user: %v", err)
	}
	body := srv.patches["u-0"]
	if body["password"] != "a-new-password" || fmt.Sprint(body["roles"]) != "[]" {
		t.Errorf("PATCH body = %v", body)
	}
	if _, has := body["is_active"]; has {
		t.Errorf("is_active sent without --activate or --deactivate: %v", body)
	}
}

func TestUpdateUserRefusesBadFlagsBeforeCallingTheServer(t *testing.T) {
	for name, args := range map[string][]string{
		"no user":          {"--role", "viewer"},
		"nothing to do":    {"--id", "u-0"},
		"id and email":     {"--id", "u-0", "--email", "a@example.com", "--activate"},
		"role and none":    {"--id", "u-0", "--role", "viewer", "--no-roles"},
		"both states":      {"--id", "u-0", "--activate", "--deactivate"},
		"two passwords":    {"--id", "u-0", "--password", "x-password", "--password-stdin"},
		"empty from stdin": {"--id", "u-0", "--password-stdin"},
	} {
		t.Run(name, func(t *testing.T) {
			srv := newUserAdminServer(t, 1)
			if _, err := runUpdateUser(t, srv, "", args...); err == nil {
				t.Errorf("%v was accepted", args)
			}
			if len(srv.patches) != 0 {
				t.Errorf("the server was called: %v", srv.patches)
			}
		})
	}
}

func TestUpdateUserUnknownEmailAndServerRefusal(t *testing.T) {
	srv := newUserAdminServer(t, 3)
	if _, err := runUpdateUser(t, srv, "", "--email", "nobody@example.com", "--activate"); err == nil || !strings.Contains(err.Error(), "no user with email") {
		t.Errorf("unknown email err = %v", err)
	}
	srv.status = http.StatusConflict
	if _, err := runUpdateUser(t, srv, "", "--id", "u-1", "--no-roles"); err == nil || !strings.Contains(err.Error(), "409") && !strings.Contains(err.Error(), "admin") {
		t.Errorf("server refusal err = %v", err)
	}
}
