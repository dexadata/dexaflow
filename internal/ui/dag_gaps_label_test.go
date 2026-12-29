package ui

import (
	"encoding/json"
	"io/fs"
	"path"
	"strings"
	"testing"
)

// TestDagStringsGaps guards scripts/relabel-ui-dag-gaps.py (#2915): the
// Backfill option's tooltip says Dexaflow does not run backfills (it blamed
// the Dag's schedule), and the Code view's bundle version line has a label
// (it showed the raw key dagDetails.bundleVersion). Run the script after a
// bundle upgrade.
func TestDagStringsGaps(t *testing.T) {
	dirs, err := fs.Glob(Assets(), "i18n/locales/*")
	if err != nil || len(dirs) == 0 {
		t.Fatalf("no locales in the bundle (%v): this test's target moved", err)
	}
	for _, dir := range dirs {
		var comp struct {
			Backfill map[string]any `json:"backfill"`
		}
		var dag struct {
			DagDetails map[string]string `json:"dagDetails"` //nolint:tagliatelle // the bundle's own camelCase key
		}
		readLocaleJSON(t, path.Join(dir, "components.json"), &comp)
		readLocaleJSON(t, path.Join(dir, "dag.json"), &dag)
		if tip, _ := comp.Backfill["scheduleNotBackfillable"].(string); !strings.Contains(tip, "Dexaflow") || !strings.Contains(tip, "catchup=True") {
			t.Errorf("%s: backfill tooltip %q does not say Dexaflow runs no backfills; run scripts/relabel-ui-dag-gaps.py", dir, tip)
		}
		if label := dag.DagDetails["bundleVersion"]; label == "" || strings.Contains(label, "dagDetails.") {
			t.Errorf("%s: dag.json dagDetails.bundleVersion = %q, want a label; run scripts/relabel-ui-dag-gaps.py", dir, label)
		}
	}
}

func readLocaleJSON(t *testing.T, name string, v any) {
	t.Helper()
	raw, err := fs.ReadFile(Assets(), name)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, v); err != nil {
		t.Fatalf("%s: %v", name, err)
	}
}
