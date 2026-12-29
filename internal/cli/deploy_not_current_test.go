package cli

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// registerAnswering registers pushSpec against a server that answers the
// register with status and body.
func registerAnswering(t *testing.T, status int, body string) (deployResult, string, error) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}))
	defer srv.Close()
	out := filepath.Join(t.TempDir(), "dag.json")
	if err := os.WriteFile(out, []byte(pushSpec), 0o600); err != nil {
		t.Fatal(err)
	}
	var sb strings.Builder
	res, err := registerDeployedDAG(context.Background(), &sb, registerRequest{serverURL: srv.URL, token: "tok", output: out,
		digestRef: "ghcr.io/org/etl@sha256:cafef00d", version: "v1", origin: labelDefault})
	return res, sb.String(), err
}

// A register answered 200 whose content is an older version, not the
// current one, changed nothing that runs: the deploy fails, naming the
// current version and how to make this one current.
func TestDeployFailsWhenRegisteredContentIsNotCurrent(t *testing.T) {
	t.Parallel()
	_, _, err := registerAnswering(t, http.StatusOK, `{"created":false,"current":false,"current_version":"v2"}`)
	if err == nil {
		t.Fatal("deploy of content that is an older, not current version succeeded")
	}
	for _, want := range []string{"v1", "not the current version (v2)", "dexaflow rollback etl --to v1", "--dag-version"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q lacks %q", err, want)
		}
	}
}

// Content already registered as the current version is a success that says
// it is current, and an older server that does not say is still a warning.
func TestDeploySaysWhenRegisteredContentIsCurrent(t *testing.T) {
	t.Parallel()
	res, out, err := registerAnswering(t, http.StatusOK, `{"created":false,"current":true,"current_version":"v1"}`)
	if err != nil || res.Status != deployStatusUnchanged {
		t.Fatalf("current content: res = %+v, err = %v; want unchanged", res, err)
	}
	if !strings.Contains(out, "is the current version") || strings.Contains(out, "may not be") {
		t.Errorf("output %q, want it to say the version is current", out)
	}
	_, out, err = registerAnswering(t, http.StatusOK, `{"created":false}`)
	if err != nil || !strings.Contains(out, "may not be the current version") {
		t.Errorf("older server: out %q, err %v; want the warning that it may not be current", out, err)
	}
	// A DAG with no current version at all names none to compare with: the
	// warning, not a rollback hint to "()".
	_, out, err = registerAnswering(t, http.StatusOK, `{"created":false,"current":false}`)
	if err != nil || !strings.Contains(out, "may not be the current version") {
		t.Errorf("no current version: out %q, err %v; want the warning", out, err)
	}
}
