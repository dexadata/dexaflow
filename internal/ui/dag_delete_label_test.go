package ui

import (
	"encoding/json"
	"io/fs"
	"path"
	"strings"
	"testing"
)

// TestDagDeleteSaysItClearsHistory guards the relabel of the DAG trash action.
// DELETE /api/v2/dags/{dag_id} clears the DAG's run history and keeps the DAG
// registered (ADR 0020), but Airflow's strings said the DAG was deleted, so a
// user saw "deleted" and then found the DAG still listed. Every locale's
// warning now names the command that removes a DAG; run
// scripts/relabel-ui-dag-delete.py after a bundle upgrade.
func TestDagDeleteSaysItClearsHistory(t *testing.T) {
	files, err := fs.Glob(Assets(), "i18n/locales/*/dags.json")
	if err != nil {
		t.Fatal(err)
	}
	if len(files) == 0 {
		t.Fatal("no locale dags.json in the bundle: this test's target moved")
	}
	for _, f := range files {
		raw, err := fs.ReadFile(Assets(), f)
		if err != nil {
			t.Fatal(err)
		}
		var d struct {
			DagActions struct {
				Delete map[string]string `json:"delete"`
			} `json:"dagActions"` //nolint:tagliatelle // the bundle's own camelCase key
		}
		if err := json.Unmarshal(raw, &d); err != nil {
			t.Fatalf("%s: %v", f, err)
		}
		warning := d.DagActions.Delete["warning"]
		if !strings.Contains(warning, "dexaflow dags delete --deregister") {
			t.Errorf("%s: Dag delete warning %q does not say how to remove a Dag; run scripts/relabel-ui-dag-delete.py", f, warning)
		}
		if path.Base(path.Dir(f)) == "en" && d.DagActions.Delete["button"] != "Clear Dag history" {
			t.Errorf("en Dag delete button = %q, want Clear Dag history", d.DagActions.Delete["button"])
		}
	}
}
