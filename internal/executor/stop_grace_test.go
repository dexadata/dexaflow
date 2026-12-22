package executor

import (
	"testing"
)

// TestPodEnvCarriesTheStopGraceOfADeclaredTerminationGrace pins #2854: a DAG
// that declares its pod's termination grace gives the agent that grace minus
// the tail it needs to record and report, so the task's on_kill has the rest.
// A pod that declares none leaves the agent its default.
func TestPodEnvCarriesTheStopGraceOfADeclaredTerminationGrace(t *testing.T) {
	grace := func(v int64) *int64 { return &v }
	cases := []struct {
		declared *int64
		want     string // "" means no variable
	}{
		{nil, ""},
		{grace(0), "0"},
		{grace(10), "0"},
		{grace(30), "10"},
		{grace(45), "25"},
		{grace(3600), "40"},
	}
	for _, c := range cases {
		req := Request{TaskInstanceID: "ti"}
		req.Execution.TerminationGracePeriodSeconds = c.declared
		got, found := "", false
		for _, e := range podEnv(req) {
			if e.Name == "DEXAFLOW_TASK_STOP_GRACE_SECONDS" {
				got, found = e.Value, true
			}
		}
		if c.want == "" && found {
			t.Errorf("declared %v: stop grace %q set, want none (the agent default)", c.declared, got)
		}
		if c.want != "" && got != c.want {
			t.Errorf("declared %d: stop grace %q, want %q", *c.declared, got, c.want)
		}
	}
}
