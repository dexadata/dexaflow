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
		{"whole own run", &DAGSpec{SchemaVersion: "1.0", DagID: "up", DagVersion: "v1", Image: "i",
			Tasks: []TaskSpec{{TaskID: "wait", Type: TaskTypeExternalWait, ExternalWait: &ExternalWaitSpec{ExternalDagID: "up"}}}},
			`waits on itself`},
		{"itself", &DAGSpec{SchemaVersion: "1.0", DagID: "up", DagVersion: "v1", Image: "i",
			Tasks: []TaskSpec{{TaskID: "wait", Type: TaskTypeExternalWait, ExternalWait: &ExternalWaitSpec{ExternalDagID: "up", ExternalTaskIDs: []string{"wait"}}}}},
			`waits on itself`},
		{"timeout over ten years", waitSpec(&ExternalWaitSpec{ExternalDagID: "up", TimeoutSeconds: MaxExternalWaitSeconds + 1}), "timeout_seconds"},
		{"delta over ten years", waitSpec(&ExternalWaitSpec{ExternalDagID: "up", ExecutionDeltaSeconds: -MaxExternalWaitSeconds - 1}), "execution_delta_seconds"},
		{"too many tasks", waitSpec(&ExternalWaitSpec{ExternalDagID: "up", ExternalTaskIDs: manyIDs(MaxExternalWaitTaskIDs + 1)}), "external_task_ids"},
		{"bad dag id", waitSpec(&ExternalWaitSpec{ExternalDagID: "up; drop"}), "external_dag_id"},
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

func manyIDs(n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = "t" + strings.Repeat("x", i%3) + string(rune('a'+i%26)) + strings.Repeat("0", i/26)
	}
	return out
}

// TestExternalWaitBoundsHoldInGo: the accessors never overflow a Duration
// and floor the poke interval, even on a spec that skipped validation.
func TestExternalWaitBoundsHoldInGo(t *testing.T) {
	w := &ExternalWaitSpec{ExternalDagID: "up", PokeIntervalSeconds: 1, TimeoutSeconds: 1 << 62, ExecutionDeltaSeconds: -(1 << 62)}
	if got := w.PokeInterval(); got != MinExternalWaitPokeInterval {
		t.Errorf("PokeInterval = %v, want the %v floor", got, MinExternalWaitPokeInterval)
	}
	if got := w.Timeout(); got != MaxExternalWaitSeconds*time.Second {
		t.Errorf("Timeout = %v, want the ten-year bound", got)
	}
	own := time.Date(2026, 12, 1, 6, 0, 0, 0, time.UTC)
	if got := w.TargetLogicalDate(own); !got.Equal(own.Add(MaxExternalWaitSeconds * time.Second)) {
		t.Errorf("TargetLogicalDate = %v, want ten years later", got)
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
