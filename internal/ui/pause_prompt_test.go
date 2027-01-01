package ui

import (
	"encoding/json"
	"io/fs"
	"path"
	"regexp"
	"strings"
	"testing"
)

var (
	// drainButton captures the variable of the 3.4 pause prompt's drain
	// button, and promptFooter the buttons its footer holds.
	drainButton  = regexp.MustCompile("([\\w$]+)=\\(0,[\\w$]+\\.jsx\\)\\([\\w$]+,\\{\"data-testid\":`drain-dag`")
	promptFooter = regexp.MustCompile("\"data-testid\":`pause-dag-now`.{0,300}?\\.Fragment,\\{children:\\[([\\w$,]+)\\]\\}\\)")
)

// TestPausePromptOffersOnlyDrain guards the bundle patch of the Airflow 3.4
// pause prompt (scripts/relabel-ui-drain.py). A Dexaflow pause lets the runs
// in progress finish, which is what the prompt calls draining; its "Pause now"
// promises to stop them, which Dexaflow does not do. So the prompt offers the
// drain button alone, and its text says the runs in progress finish.
func TestPausePromptOffersOnlyDrain(t *testing.T) {
	bundles, err := fs.Glob(Assets(), "assets/index-*.js")
	if err != nil || len(bundles) == 0 {
		t.Fatalf("no bundle entry script (%v): this test's target moved", err)
	}
	found := false
	for _, b := range bundles {
		raw, rerr := fs.ReadFile(Assets(), b)
		if rerr != nil {
			t.Fatal(rerr)
		}
		src := string(raw)
		if !strings.Contains(src, "pause-dag-now") {
			continue
		}
		found = true
		drain, footer := drainButton.FindStringSubmatch(src), promptFooter.FindStringSubmatch(src)
		if drain == nil || footer == nil {
			t.Fatalf("%s: the pause prompt moved; update this test and scripts/relabel-ui-drain.py", b)
		}
		if footer[1] != drain[1] {
			t.Errorf("%s: the pause prompt footer holds %q, want only the drain button %q; run scripts/relabel-ui-drain.py", b, footer[1], drain[1])
		}
	}
	if !found {
		t.Fatal("no bundle carries the pause prompt: this test's target moved")
	}
	locales, err := fs.Glob(Assets(), "i18n/locales/*/dags.json")
	if err != nil || len(locales) == 0 {
		t.Fatalf("no dags.json locale (%v)", err)
	}
	for _, f := range locales {
		raw, rerr := fs.ReadFile(Assets(), f)
		if rerr != nil {
			t.Fatal(rerr)
		}
		var d struct {
			SchedulingActions map[string]string `json:"schedulingActions"` //nolint:tagliatelle // the bundle's i18n key
		}
		if jerr := json.Unmarshal(raw, &d); jerr != nil {
			t.Fatalf("%s: %v", f, jerr)
		}
		if path.Base(path.Dir(f)) == "en" && !strings.Contains(d.SchedulingActions["drainPrompt"], "let them finish") {
			t.Errorf("en drainPrompt = %q, want the text that says the runs in progress finish", d.SchedulingActions["drainPrompt"])
		}
	}
}
