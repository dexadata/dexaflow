package domain

import (
	"strings"
	"testing"
	"time"
)

func waitSpec(w *ExternalWaitSpec) *DAGSpec {
	return &DAGSpec{
		SchemaVersion: "1.0", DagID: "d", DagVersion: "v1", Image: "img:v1",
		Tasks: []TaskSpec{{TaskID: "wait", Type: TaskTypeExternalWait, ExternalWait: w}},
	}
}

func TestExternalWaitIsAcceptedAtRegistration(t *testing.T) {
	for _, w := range []*ExternalWaitSpec{
		{ExternalDagID: "up"},
		{ExternalDagID: "up", ExternalTaskIDs: []string{"load"}, AllowedStates: []string{"success", "skipped"},
			FailedStates: []string{"failed", "upstream_failed"}, ExecutionDeltaSeconds: 3600,
			CheckExistence: true, PokeIntervalSeconds: 30, TimeoutSeconds: 600},
		{ExternalDagID: "up", AllowedStates: []string{"success"}, FailedStates: []string{"failed"}},
	} {
		if err := waitSpec(w).Validate(); err != nil {
			t.Errorf("Validate(%+v) = %v, want nil", w, err)
		}
	}
}

func TestExternalWaitRefusals(t *testing.T) {
	cases := []struct {
		name   string
		spec   *DAGSpec
		phrase string
	}{
		{"no spec", waitSpec(nil), "missing property 'external_wait'"},
		{"task state for a whole run", waitSpec(&ExternalWaitSpec{ExternalDagID: "up", AllowedStates: []string{"skipped"}}),
			`allowed_states has "skipped", which is not a DAG run state`},
		{"unknown task state", waitSpec(&ExternalWaitSpec{ExternalDagID: "up", ExternalTaskIDs: []string{"a"}, FailedStates: []string{"broken"}}),
			`failed_states has "broken", which is not a task state`},
		{"state in two lists", waitSpec(&ExternalWaitSpec{ExternalDagID: "up", ExternalTaskIDs: []string{"a"}, FailedStates: []string{"success"}}),
			`"success" is in both allowed_states and failed_states`},
		{"spec on another type", &DAGSpec{SchemaVersion: "1.0", DagID: "d", DagVersion: "v1", Image: "i",
			Tasks: []TaskSpec{{TaskID: "a", Type: TaskTypeBash, Entrypoint: "true", ExternalWait: &ExternalWaitSpec{ExternalDagID: "up"}}}},
			`only an external_wait task waits on another DAG`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.spec.Validate()
			if err == nil || !strings.Contains(err.Error(), tc.phrase) {
				t.Fatalf("Validate() = %v, want an error containing %q", err, tc.phrase)
			}
		})
	}
}

func TestExternalWaitDefaults(t *testing.T) {
	w := &ExternalWaitSpec{ExternalDagID: "up", ExecutionDeltaSeconds: 3600}
	if got := w.Allowed(); len(got) != 1 || got[0] != "success" {
		t.Errorf("Allowed() = %v, want [success]", got)
	}
	if w.PokeInterval() != time.Minute || w.Timeout() != 7*24*time.Hour {
		t.Errorf("PokeInterval, Timeout = %v, %v, want 1m, 168h", w.PokeInterval(), w.Timeout())
	}
	own := time.Date(2026, 12, 1, 6, 0, 0, 0, time.UTC)
	if got := w.TargetLogicalDate(own); !got.Equal(own.Add(-time.Hour)) {
		t.Errorf("TargetLogicalDate = %v, want an hour earlier", got)
	}
}
