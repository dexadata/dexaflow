// Package agent contains the worker-side logic that runs inside the task
// container: building the user process command, injecting XCom inputs, reading
// the return value, and retry backoff. The gRPC client lives in cmd/dexaflow-agent.
package agent

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
)

// NewReturnValuePath returns a unique, agent-owned path for this task's return
// value, plus a cleanup. The agent runs one task per process, so a per-process
// temp dir keeps concurrent tasks and other users from ever sharing a single
// /tmp/leoflow_return_value.json (which collided: permission denied across uids,
// clobbered across parallel tasks). The runtime is pointed here via the
// LEOFLOW_RETURN_VALUE_PATH env the runner injects.
func NewReturnValuePath() (path string, cleanup func() error, err error) {
	dir, derr := os.MkdirTemp("", "leoflow-rv-")
	if derr != nil {
		return "", nil, fmt.Errorf("creating return-value dir: %w", derr)
	}
	return filepath.Join(dir, "return_value.json"), func() error { return os.RemoveAll(dir) }, nil
}

// BuildCommand returns the argv to execute the user's task for the given
// operator. operatorClass is the dotted Airflow operator/sensor class, used only
// for airflow_operator tasks (ADR 0040); it is ignored for the other operators.
func BuildCommand(operator, entrypoint, operatorClass string) ([]string, error) {
	switch operator {
	case "python":
		module, fn, ok := strings.Cut(entrypoint, ":")
		if !ok || module == "" || fn == "" {
			return nil, fmt.Errorf("python entrypoint must be module:callable, got %q", entrypoint)
		}
		// Delegate to the leoflow_runtime helper, which runs the callable and
		// writes its return value for the agent to push as an XCom. The interpreter
		// is configurable (LEOFLOW_PYTHON) because task images standardize on
		// "python" while a dev host may only have "python3".
		// `-u` forces unbuffered stdout/stderr so every print() lands in the
		// agent's pipe immediately: critical when the process is SIGKILLed
		// (pod evict, OOM) before atexit can flush Python's block buffer.
		// PYTHONUNBUFFERED in the env (see runner.go buildEnv) covers re-execed
		// children.
		return []string{pythonInterpreter(), "-u", "-m", "leoflow_runtime", entrypoint}, nil
	case "bash":
		if entrypoint == "" {
			return nil, errors.New("bash operator requires a command")
		}
		// A templated command ({{ ds }}, {{ var.value.X }}, a {% if %}) is rendered with the run
		// context by the runtime, then exec'd in place (#382). A plain command stays a
		// direct `bash -c` so bash-only images need no Python. `-u` mirrors the python path.
		if strings.Contains(entrypoint, "{{") || strings.Contains(entrypoint, "{%") {
			return []string{pythonInterpreter(), "-u", "-m", "leoflow_runtime", "--bash", entrypoint}, nil
		}
		return []string{"bash", "-c", entrypoint}, nil
	case "airflow_operator":
		// A captured provider operator/sensor (ADR 0040): the runtime imports the
		// dotted class, instantiates it with the operator args (delivered via
		// LEOFLOW_OPERATOR_ARGS in runner.go buildEnv) and calls execute(). Same
		// `-u` unbuffered rationale as python above.
		if operatorClass == "" {
			return nil, errors.New("airflow_operator task requires an operator class")
		}
		return []string{pythonInterpreter(), "-u", "-m", "leoflow_runtime", "--operator", operatorClass}, nil
	case streamOperator:
		// A stream task runs on the engine runtime (ADR 0126 item 3). The
		// engine reads its task and connections from the files streamEnv
		// writes; the argv carries no path and no value.
		return []string{engineBinary(os.Environ()), "stream"}, nil
	default:
		return nil, fmt.Errorf("unsupported operator %q", operator)
	}
}

// commandFor returns the argv for the spec the control plane served: a run's
// callback attempt (ADR 0113) runs the runtime's --dag-callback mode on the DAG
// module, every task the command BuildCommand builds for its operator.
func commandFor(spec *agentv1.TaskSpec) ([]string, error) {
	if spec.GetOperator() != dagCallbackOperator {
		return BuildCommand(spec.GetOperator(), spec.GetEntrypoint(), spec.GetOperatorClass())
	}
	kind := spec.GetDagCallback()
	if kind != "on_failure" && kind != "on_success" {
		return nil, fmt.Errorf("dag callback kind must be on_failure or on_success, got %q", kind)
	}
	if spec.GetEntrypoint() == "" {
		return nil, errors.New("dag callback requires the DAG module")
	}
	return []string{pythonInterpreter(), "-u", "-m", "leoflow_runtime", "--dag-callback", kind, spec.GetEntrypoint()}, nil
}

// dagCallbackOperator is the operator of a run's callback attempt (ADR 0113).
const dagCallbackOperator = "dag_callback"

// dagCallbackEnv renders what the runtime's --dag-callback mode reads: the
// callback kind, the relevant task instance and the run's end. A task gets
// none of them.
func dagCallbackEnv(spec *agentv1.TaskSpec) []string {
	var env []string
	for _, f := range []struct{ name, value string }{
		{"LEOFLOW_DAG_CALLBACK=", spec.GetDagCallback()},
		{"LEOFLOW_DAG_CALLBACK_TI=", spec.GetDagCallbackTiJson()},
		{"LEOFLOW_RUN_END_DATE=", spec.GetRunEndDate()},
	} {
		if f.value != "" {
			env = append(env, f.name+f.value)
		}
	}
	return env
}

// onFailureCallbackEnv signals the runtime to run the task's on_failure_callback
// on its final failure (#424); the runtime imports dag.py for the callable only
// when it is set. A captured operator is built from its args, which cannot carry
// the callable, so its entrypoint names the dag.py module the runtime imports to
// read it off the task (#484).
func onFailureCallbackEnv(spec *agentv1.TaskSpec) []string {
	if !spec.GetOnFailureCallback() {
		return nil
	}
	env := []string{"LEOFLOW_ON_FAILURE_CALLBACK=1"}
	if spec.GetOperator() == "airflow_operator" && spec.GetEntrypoint() != "" {
		env = append(env, "LEOFLOW_CALLBACK_SOURCE="+spec.GetEntrypoint())
	}
	return env
}

// pythonInterpreter returns the Python executable the agent runs, from
// LEOFLOW_PYTHON when set, defaulting to "python" (the task-image convention).
func pythonInterpreter() string {
	if p := os.Getenv("LEOFLOW_PYTHON"); p != "" {
		return p
	}
	return "python"
}

// XComEnvVar formats an XCom input as a LEOFLOW_XCOM_<NAME>=<json> env entry.
func XComEnvVar(name string, value []byte) string {
	return "LEOFLOW_XCOM_" + strings.ToUpper(name) + "=" + string(value)
}

// xcomFileEnvPrefix names an XCom input delivered as a file: the variable
// holds the path of a file with the JSON (#2455). It is not LEOFLOW_XCOM_, so
// the runtime's walk of the LEOFLOW_XCOM_ variables never reads a path as a
// value.
const xcomFileEnvPrefix = "LEOFLOW_XCOMFILE_"

// maxXComEnvValueBytes is the largest XCom input delivered in the environment.
// Linux caps a single environment string at 128 KiB (MAX_ARG_STRLEN) and fails
// the exec with E2BIG past it; a larger value goes to a file.
const maxXComEnvValueBytes = 96 * 1024

// ReadReturnValue reads the optional return-value file. ok is false (no error)
// when the file does not exist.
func ReadReturnValue(path string) (value []byte, ok bool, err error) {
	data, rerr := os.ReadFile(path) //nolint:gosec // path is the fixed helper output location
	if errors.Is(rerr, os.ErrNotExist) {
		return nil, false, nil
	}
	if rerr != nil {
		return nil, false, fmt.Errorf("reading return value: %w", rerr)
	}
	return data, true, nil
}
