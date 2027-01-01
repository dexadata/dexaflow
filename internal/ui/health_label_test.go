package ui

import (
	"encoding/json"
	"io/fs"
	"path"
	"strings"
	"testing"
)

// TestTriggererBadgeNamesTheScheduler pins #2770: Dexaflow has no separate
// triggerer, the monitor sends the scheduler status as triggerer, so every
// shipped locale labels that badge with the scheduler's name. A UI bundle
// upgrade that forgot scripts/relabel-ui-health.py (run by make
// fetch-airflow-ui) fails here.
func TestTriggererBadgeNamesTheScheduler(t *testing.T) {
	files, err := fs.Glob(Assets(), "i18n/locales/*/dashboard.json")
	if err != nil {
		t.Fatal(err)
	}
	if len(files) == 0 {
		t.Fatal("no locale dashboard.json in the bundle: this test's target moved")
	}
	for _, f := range files {
		raw, err := fs.ReadFile(Assets(), f)
		if err != nil {
			t.Fatal(err)
		}
		var d struct {
			// Values are strings or, since 3.4, nested objects such as
			// degradedHint; only the two string labels are read.
			Health map[string]json.RawMessage `json:"health"`
		}
		if err := json.Unmarshal(raw, &d); err != nil {
			t.Fatalf("%s: %v", f, err)
		}
		var trig, sched string
		_ = json.Unmarshal(d.Health["triggerer"], &trig)
		_ = json.Unmarshal(d.Health["scheduler"], &sched)
		if trig == "" || sched == "" {
			t.Errorf("%s: health.triggerer or health.scheduler missing", f)
			continue
		}
		if !strings.Contains(trig, sched) {
			t.Errorf("%s: Triggerer badge %q does not name the scheduler %q; run scripts/relabel-ui-health.py", f, trig, sched)
		}
		if path.Base(path.Dir(f)) == "en" && trig != "Triggerer (via Scheduler)" {
			t.Errorf("en Triggerer badge = %q", trig)
		}
	}
}
