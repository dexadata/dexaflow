package cli

import (
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
)

// pinnedTo points every version of fake at host's repository etl, keeping
// each digest.
func pinnedTo(fake *versionsServer, host string) *versionsServer {
	for _, v := range fake.versions {
		_, digest, _ := strings.Cut(v["image"].(string), "@")
		v["image"] = host + "/team/etl@" + digest
	}
	return fake
}

// TestRollbackSaysWhichServerItChanges (#2826): like deploy, rollback prints
// the server it goes to and what chose it, before it changes anything.
func TestRollbackSaysWhichServerItChanges(t *testing.T) {
	isolateCLIEnv(t)
	fake := pinnedTo(threeVersions(), newFakeOCIRegistry(t, singleManifest).host)
	srv := httptest.NewServer(fake)
	defer srv.Close()
	out, _, err := run(t, "rollback", "etl", "--server", srv.URL, "--token", "tok")
	if err != nil {
		t.Fatalf("rollback: %v", err)
	}
	if !strings.Contains(out, "server:     "+srv.URL+" (--server)") {
		t.Errorf("output %q does not name the server and what chose it", out)
	}
}

// TestRollbackRefusesAVersionWhoseImageIsGone (#2826): a version whose pinned
// image is no longer in the registry (retention, garbage collection) would
// make every next run fail with ErrImagePull, so rollback refuses it before
// the switch; --skip-image-check switches anyway.
func TestRollbackRefusesAVersionWhoseImageIsGone(t *testing.T) {
	isolateCLIEnv(t)
	fake := pinnedTo(threeVersions(), missingRegistry(t))
	srv := httptest.NewServer(fake)
	defer srv.Close()
	_, _, err := run(t, "rollback", "etl", "--server", srv.URL, "--token", "tok")
	if err == nil || !strings.Contains(err.Error(), "not in the registry") || !strings.Contains(err.Error(), "--skip-image-check") {
		t.Fatalf("err = %v, want the missing image named with the way out", err)
	}
	if len(fake.puts) != 0 {
		t.Fatalf("a refused rollback switched the version: %v", fake.puts)
	}
	if _, _, err := run(t, "rollback", "etl", "--server", srv.URL, "--token", "tok", "--skip-image-check"); err != nil {
		t.Fatalf("rollback --skip-image-check: %v", err)
	}
	if len(fake.puts) != 1 {
		t.Errorf("--skip-image-check did not switch: %v", fake.puts)
	}
}

// TestRollbackOutputJSON (#2826): --output json prints one document on
// stdout, the human lines on stderr.
func TestRollbackOutputJSON(t *testing.T) {
	isolateCLIEnv(t)
	fake := pinnedTo(threeVersions(), newFakeOCIRegistry(t, singleManifest).host)
	srv := httptest.NewServer(fake)
	defer srv.Close()
	out, errOut, err := run(t, "rollback", "etl", "--server", srv.URL, "--token", "tok", "--output", "json", "--yes")
	if err != nil {
		t.Fatalf("rollback: %v", err)
	}
	var doc struct {
		DagID   string `json:"dag_id"`
		Server  string `json:"server"`
		Changed bool   `json:"changed"`
		From    string `json:"from"`
		To      string `json:"to"`
	}
	if jerr := json.Unmarshal([]byte(out), &doc); jerr != nil {
		t.Fatalf("stdout is not one JSON document: %v\n%s", jerr, out)
	}
	if doc.DagID != "etl" || doc.Server != srv.URL || !doc.Changed || doc.From != "v1.2.0-ccc" || doc.To != "v1.1.0-bbb" {
		t.Errorf("document = %+v", doc)
	}
	if !strings.Contains(errOut, "server:") {
		t.Errorf("stderr = %q, want the human lines there", errOut)
	}
}

// TestServerFlagHelpNamesTheTargets (#2826, #2828): the --server help of
// deploy and rollback says what picks the server when it is not passed.
func TestServerFlagHelpNamesTheTargets(t *testing.T) {
	for _, args := range [][]string{{"rollback", "--help"}, {"deploy", "--help"}, {"dags", "versions", "--help"}} {
		out, _, err := run(t, args...)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(out, "DEXAFLOW_TARGET") || !strings.Contains(out, "DEXAFLOW_SERVER_URL") || strings.Contains(out, "(default: config server_url)") {
			t.Errorf("%v: --server help does not name the targets and DEXAFLOW_SERVER_URL:\n%s", args, out)
		}
	}
}
