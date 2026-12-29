package ui

import (
	"encoding/json"
	"io/fs"
	"strings"
	"testing"
)

// TestReparseSaysHowADagChanges guards the relabel of the Reparse Dag error.
// The server answers the button with 409, since Dexaflow has no Dag file to
// reparse (#2909), and the UI shows its own toast for it, which said "Dag
// parsing request failed" as for a broken server. Every locale's toast now
// names how a Dag changes; run scripts/relabel-ui-reparse.py after a bundle
// upgrade.
func TestReparseSaysHowADagChanges(t *testing.T) {
	files, err := fs.Glob(Assets(), "i18n/locales/*/dag.json")
	if err != nil {
		t.Fatal(err)
	}
	if len(files) == 0 {
		t.Fatal("no locale dag.json in the bundle: this test's target moved")
	}
	for _, f := range files {
		raw, err := fs.ReadFile(Assets(), f)
		if err != nil {
			t.Fatal(err)
		}
		var d struct {
			Parse struct {
				Toaster struct {
					Error map[string]string `json:"error"`
				} `json:"toaster"`
			} `json:"parse"`
		}
		if err := json.Unmarshal(raw, &d); err != nil {
			t.Fatalf("%s: %v", f, err)
		}
		desc := d.Parse.Toaster.Error["description"]
		if !strings.Contains(desc, "dexaflow deploy") || !strings.Contains(desc, "dexaflow local") {
			t.Errorf("%s: Reparse error %q does not say how a Dag changes; run scripts/relabel-ui-reparse.py", f, desc)
		}
	}
}
