package agent

import (
	"log/slog"
	"os/exec"
	"strconv"
	"strings"

	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
)

// The Dexa Engine pilot (issue #2943, ADR 0126): with engineBashEnv set to a
// true value, a bash task runs through the engine binary instead of a direct
// `bash -c` or the Python runtime's --bash mode. The engine renders the
// common template syntax natively and replaces itself with bash, so the exit
// code, the streams and the signals are the task's own; any template it does
// not render exactly runs the Python runtime, which the agent passes as the
// fallback. The flag is off by default and only the agent reads it.
const (
	engineBashEnv       = "DEXAFLOW_ENGINE_BASH"
	engineBinaryEnv     = "DEXAFLOW_ENGINE_BINARY"
	defaultEngineBinary = "dexaflow-engine"
)

// lastEnv returns the value of key in env, the last entry winning as in a
// process environment, and "" when it is absent.
func lastEnv(env []string, key string) string {
	prefix := key + "="
	for i := len(env) - 1; i >= 0; i-- {
		if v, ok := strings.CutPrefix(env[i], prefix); ok {
			return v
		}
	}
	return ""
}

// engineBashEnabled reports whether env turns the Bash pilot on. A value
// strconv.ParseBool does not read is off.
func engineBashEnabled(env []string) bool {
	on, err := strconv.ParseBool(lastEnv(env, engineBashEnv))
	return err == nil && on
}

// engineBinary returns the engine program env names, or the binary name
// looked up on PATH.
func engineBinary(env []string) string {
	if p := lastEnv(env, engineBinaryEnv); p != "" {
		return p
	}
	return defaultEngineBinary
}

// bashViaEngine returns the engine argv for a bash task whose current argv
// is argv. A plain command (argv is `bash -c`) needs no fallback; a templated
// one passes argv, the Python runtime's --bash mode, for the templates the
// engine does not render.
func bashViaEngine(engine, entrypoint string, argv []string) []string {
	if len(argv) > 0 && argv[0] == "bash" {
		return []string{engine, "bash", entrypoint}
	}
	out := make([]string, 0, 4+len(argv))
	out = append(out, engine, "bash", entrypoint, "--fallback")
	return append(out, argv...)
}

// engineCommand returns the argv the agent runs for spec: argv unchanged
// unless the pilot is on and the task is a bash task. With the pilot on and
// no engine binary to run, the task keeps today's path and the agent logs why.
func engineCommand(env []string, spec *agentv1.TaskSpec, argv []string) []string {
	if spec.GetOperator() != "bash" || !engineBashEnabled(env) {
		return argv
	}
	engine := engineBinary(env)
	path, err := exec.LookPath(engine)
	if err != nil {
		slog.Warn("Dexa Engine pilot is on but the engine binary cannot run; the bash task runs as before",
			"binary", engine, "error", err)
		return argv
	}
	if len(argv) > 0 && argv[0] == "bash" && bashFieldsTemplated(spec.GetBash()) {
		// BashOperator's env and cwd (#2996) reach the engine in bashSpecEnv,
		// which it applies itself (#3047). A template there that it does not
		// render goes to the Python runtime, as it would without the engine.
		argv = runtimeBashArgv(spec.GetEntrypoint())
	}
	return bashViaEngine(path, spec.GetEntrypoint(), argv)
}
