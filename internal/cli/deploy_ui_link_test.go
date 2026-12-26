package cli

import (
	"encoding/json"
	"strings"
	"testing"
)

// A deploy prints the DAG's page in the UI, with or without --follow, and
// --output json carries it as ui_url (#2828).
func TestDeployPrintsTheDagPage(t *testing.T) {
	dir, _ := platformProjectWith(t, singleManifest, "build:\n  platforms: [linux/amd64]\n")
	builder, _ := argvBuilder(t)
	out, _, err := deployDir(t, &deployServer{}, dir, builder)
	if err != nil {
		t.Fatalf("deploy: %v\n%s", err, out)
	}
	if !strings.Contains(out, "ui:         http://") || !strings.Contains(out, "/dags/etl\n") {
		t.Errorf("output does not link the DAG's page:\n%s", out)
	}
	jsonOut, _, err := deployDir(t, &deployServer{}, dir, builder, "--output", "json", "--force")
	if err != nil {
		t.Fatalf("deploy --output json: %v\n%s", err, jsonOut)
	}
	var report struct {
		DAGs []struct {
			UIURL string `json:"ui_url"`
		} `json:"dags"`
	}
	if jerr := json.Unmarshal([]byte(jsonOut), &report); jerr != nil || len(report.DAGs) != 1 || !strings.HasSuffix(report.DAGs[0].UIURL, "/dags/etl") {
		t.Errorf("report %s (err %v), want ui_url ending /dags/etl", jsonOut, jerr)
	}
}

// deploy --help says what a deploy does and shows examples, so the CLI
// reference is more than a flag list (#2828).
func TestDeployHelpExplainsAndShowsExamples(t *testing.T) {
	out, _, err := run(t, "deploy", "--help")
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"Builds the DAG image", "Examples:", "dexaflow deploy --all", "--target"} {
		if !strings.Contains(out, want) {
			t.Errorf("deploy --help lacks %q:\n%s", want, out)
		}
	}
}
