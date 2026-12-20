package executor

import (
	"testing"

	"github.com/dexadata/dexaflow/internal/agent"
)

// TestParentPIDEnvNameMatchesTheAgent: the executor sets the variable the
// agent reads, by its literal name (#2630).
func TestParentPIDEnvNameMatchesTheAgent(t *testing.T) {
	if agent.ParentPIDEnv != "DEXAFLOW_AGENT_PARENT_PID" {
		t.Fatalf("agent reads %s, the executor sets DEXAFLOW_AGENT_PARENT_PID", agent.ParentPIDEnv)
	}
}
