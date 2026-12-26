package api

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/dexadata/dexaflow/internal/domain"
)

// TestRegisterVersionWarnsAboutFieldsItDoesNotKnow (#2818): a spec field the
// server does not know (from a newer CLI) is dropped by the decode, so the
// register and its dry run say so in a warning instead of answering as if it
// applied.
func TestRegisterVersionWarnsAboutFieldsItDoesNotKnow(t *testing.T) {
	for _, path := range []string{"/api/v2/dags/etl/versions", "/api/v2/dags/etl/versions/dry_run"} {
		for _, tc := range []struct{ body, field string }{
			{strings.Replace(validSpecJSON, `"tasks":`, `"placement_v9":{"zone":"a"},"tasks":`, 1), "placement_v9"},
			{strings.Replace(validSpecJSON, `"entrypoint":"dag:a"`, `"entrypoint":"dag:a","retry_jitter":3`, 1), "retry_jitter"},
		} {
			rec := authGet(versionServer(&fakeVersionRepo{created: true}), http.MethodPost, path, tc.body)
			if rec.Code >= 300 {
				t.Fatalf("%s %s: status %d (%s), want the spec registered", path, tc.field, rec.Code, rec.Body.String())
			}
			var resp struct {
				Warnings []string `json:"warnings"`
			}
			if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
				t.Fatal(err)
			}
			if len(resp.Warnings) != 1 || !strings.Contains(resp.Warnings[0], `"`+tc.field+`"`) {
				t.Errorf("%s: warnings = %q, want one naming %q", path, resp.Warnings, tc.field)
			}
		}
	}
	rec := authGet(versionServer(&fakeVersionRepo{created: true}), http.MethodPost, "/api/v2/dags/etl/versions", validSpecJSON)
	if strings.Contains(rec.Body.String(), "warnings") {
		t.Errorf("a spec with only known fields gets no warning: %s", rec.Body.String())
	}
}

// TestRegisterVersionCapsTheBodyByDefault (#2818): with
// server.max_upload_body_bytes unset the register still reads at most
// DefaultRegisterBodyBytes, and the 413 names the setting.
func TestRegisterVersionCapsTheBodyByDefault(t *testing.T) {
	big := strings.Replace(validSpecJSON, `"tasks":`, `"doc_md":"`+strings.Repeat("x", DefaultRegisterBodyBytes)+`","tasks":`, 1)
	for _, path := range []string{"/api/v2/dags/etl/versions", "/api/v2/dags/etl/versions/dry_run"} {
		repo := &fakeVersionRepo{created: true}
		rec := authGet(versionServer(repo), http.MethodPost, path, big)
		if rec.Code != http.StatusRequestEntityTooLarge || !strings.Contains(rec.Body.String(), "server.max_upload_body_bytes") {
			t.Errorf("%s: status %d (%.200s), want 413 naming server.max_upload_body_bytes", path, rec.Code, rec.Body.String())
		}
		if len(repo.seen) != 0 {
			t.Errorf("%s: an oversized body must not reach the repository", path)
		}
	}
}

// TestRegisterVersionPassesTheExpectedCurrentVersion (#2816): the
// expected_current_version query reaches the repository (empty means "no
// current version"), and a move is a 409 that names the version that won.
func TestRegisterVersionPassesTheExpectedCurrentVersion(t *testing.T) {
	repo := &fakeVersionRepo{created: true}
	srv := versionServer(repo)
	for _, q := range []string{"?expected_current_version=c-abc", "?expected_current_version=", ""} {
		if rec := authGet(srv, http.MethodPost, "/api/v2/dags/etl/versions"+q, validSpecJSON); rec.Code != http.StatusCreated {
			t.Fatalf("%q: status %d (%s)", q, rec.Code, rec.Body.String())
		}
	}
	if len(repo.expected) != 3 || repo.expected[0] == nil || *repo.expected[0] != "c-abc" ||
		repo.expected[1] == nil || *repo.expected[1] != "" || repo.expected[2] != nil {
		t.Fatalf("expected = %v, want [c-abc, \"\", nil]", repo.expected)
	}
	repo.err = fmt.Errorf("registering: %w", &domain.CurrentVersionMovedError{DagID: "etl", Current: "c-new", Expected: "c-abc"})
	rec := authGet(srv, http.MethodPost, "/api/v2/dags/etl/versions?expected_current_version=c-abc", validSpecJSON)
	if rec.Code != http.StatusConflict || rec.Header().Get(currentVersionHeader) != "c-new" || !strings.Contains(rec.Body.String(), "c-new") {
		t.Errorf("status %d header %q body %s, want 409 naming c-new", rec.Code, rec.Header().Get(currentVersionHeader), rec.Body.String())
	}
}
