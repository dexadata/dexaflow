package cli

import (
	"fmt"
	"os"
	"strconv"

	"github.com/dexadata/dexaflow/internal/domain"
)

// experimentalEngineEnv turns on the Dexa Engine task kinds (ADR 0126 item
// 10) for the CLI. The server reads the same variable for its
// experimental.engine setting, so one name enables both ends.
const experimentalEngineEnv = "DEXAFLOW_EXPERIMENTAL_ENGINE"

// legacyExperimentalEngineEnv is the name before the rename, still read.
const legacyExperimentalEngineEnv = "LEOFLOW_EXPERIMENTAL_ENGINE"

// experimentalEngineOn reports whether DEXAFLOW_EXPERIMENTAL_ENGINE, or its
// LEOFLOW_ alias, holds a true value (strconv.ParseBool: 1, t, true, ...).
// The new name wins when both are set.
func experimentalEngineOn() bool {
	for _, k := range []string{experimentalEngineEnv, legacyExperimentalEngineEnv} {
		if v, ok := os.LookupEnv(k); ok && v != "" {
			on, err := strconv.ParseBool(v)
			return err == nil && on
		}
	}
	return false
}

// checkEngineTasksCompile refuses a compiled DAG with an engine task (a
// stream or a remote task) unless the engine switch is on (ADR 0130 item
// 10), so the author learns it at compile and not at deploy.
func checkEngineTasksCompile(spec *domain.DAGSpec) error {
	if experimentalEngineOn() {
		return nil
	}
	for _, t := range spec.Tasks {
		if t.IsEngineTask() {
			return fmt.Errorf("task %q is a %s task, which runs on Dexa Engine, an experimental runtime (ADR 0126); "+
				"set %s=1 to compile it (the server needs the same setting to accept it)", t.TaskID, t.Type, experimentalEngineEnv)
		}
	}
	return nil
}
