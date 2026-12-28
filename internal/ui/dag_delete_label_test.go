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
		if !strings.Contains(d.DagActions.Delete["resource"], "{{dagName}}") {
			t.Errorf("%s: dagActions.delete.resource = %q, want the Dag's name in it; run scripts/relabel-ui-dag-delete.py", f, d.DagActions.Delete["resource"])
		}
	}
}

// TestDagDeleteDialogSaysItClearsHistory guards the bundle patch of the DAG
// delete dialog (#2915): the generic dialog said "Are you sure you want to
// delete <dag>?" with a Delete button, after a title that said Clear Dag
// history. The DAG's dialog now names the run history and carries the
// action's label on its button.
func TestDagDeleteDialogSaysItClearsHistory(t *testing.T) {
	bundles, err := fs.Glob(Assets(), "assets/index-*.js")
	if err != nil || len(bundles) == 0 {
		t.Fatalf("no bundle entry script (%v): this test's target moved", err)
	}
	for _, b := range bundles {
		raw, err := fs.ReadFile(Assets(), b)
		if err != nil {
			t.Fatal(err)
		}
		src := string(raw)
		i := strings.Index(src, "dagActions.delete.resource")
		if i < 0 {
			t.Fatalf("%s: the Dag delete dialog is not patched; run scripts/relabel-ui-dag-delete.py", b)
		}
		call := src[max(0, i-200):i]
		if !strings.Contains(call, "deleteButtonText:") {
			t.Errorf("%s: the patched Dag delete dialog passes no deleteButtonText: %s", b, call)
		}
	}
}
