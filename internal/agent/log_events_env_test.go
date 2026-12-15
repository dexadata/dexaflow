package agent

import (
	"context"
	"testing"

	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
)

// The agent asks the runtime to write Python logging records and the task's
// error as structured events, which the control plane stores with their own
// level, logger and traceback (#2754). A user's own env cannot turn it off,
// since the agent's value comes last.
func TestBuildEnvAsksForStructuredLogEvents(t *testing.T) {
	r := newRunner(&fakeClient{}, &fakeCmd{}, &recordingSink{})
	env, err := r.buildEnv(context.Background(), &agentv1.TaskSpec{Environment: map[string]string{"DEXAFLOW_LOG_EVENTS": "0"}})
	if err != nil {
		t.Fatal(err)
	}
	last := ""
	for _, kv := range env {
		if len(kv) > len("DEXAFLOW_LOG_EVENTS=") && kv[:len("DEXAFLOW_LOG_EVENTS=")] == "DEXAFLOW_LOG_EVENTS=" {
			last = kv
		}
	}
	if last != "DEXAFLOW_LOG_EVENTS=1" {
		t.Errorf("last DEXAFLOW_LOG_EVENTS entry = %q, want DEXAFLOW_LOG_EVENTS=1", last)
	}
}
