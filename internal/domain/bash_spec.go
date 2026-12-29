package domain

import (
	"fmt"
	"slices"
)

// BashSpec is what Airflow's BashOperator does around its command (#2996),
// carried on a bash task and on the python task a @task.bash function
// compiles to. Its presence turns on the operator's own semantics: the last
// line of output is the task's return value, and an exit code in
// SkipOnExitCode skips the task. A bash task without one (EmptyOperator,
// ExternalTaskMarker, or a dag.json compiled before #2996) keeps the plain
// behavior: no return value, and every non-zero exit fails.
type BashSpec struct {
	// SkipOnExitCode lists the exit codes that leave the task skipped, as
	// BashOperator's skip_on_exit_code (Airflow's default is 99). Empty means
	// none: every non-zero exit fails.
	SkipOnExitCode []int `json:"skip_on_exit_code"`
	// Env is the operator's env. Nil (env=None) inherits the task's
	// environment; set, it replaces that environment unless AppendEnv, as on
	// Airflow. A pointer, so env={} (run with no inherited variable) stays
	// apart from env=None. Values may be templates.
	Env *map[string]string `json:"env,omitempty"`
	// AppendEnv is the operator's append_env: Env is added to the task's
	// environment instead of replacing it.
	AppendEnv bool `json:"append_env,omitempty"`
	// Cwd is the operator's cwd, the directory the command runs in; empty
	// runs it where every task of the image runs. May be a template.
	Cwd string `json:"cwd,omitempty"`
	// OutputProcessor names the module (the DAG file) whose task carries an
	// output_processor. The runtime imports it after the command succeeds and
	// passes the last line through the callable; the result is the return
	// value. Empty when the task sets none.
	OutputProcessor string `json:"output_processor,omitempty"`
}

// Skips reports whether exit code code leaves the task skipped. A nil spec
// never skips: without the operator's semantics a non-zero exit fails.
func (b *BashSpec) Skips(code int) bool {
	return b != nil && slices.Contains(b.SkipOnExitCode, code)
}

// PushesReturnValue reports whether the task's return value becomes its
// return_value XCom: Airflow's do_xcom_push, true unless the task set it
// false.
func (t TaskSpec) PushesReturnValue() bool {
	return t.DoXComPush == nil || *t.DoXComPush
}

// validateBashSpecs refuses what the schema cannot say about a bash spec: one
// on a task that does not run a BashOperator command, an exit code no process
// can return, an empty variable name, and append_env with no env to append.
func (d *DAGSpec) validateBashSpecs() error {
	for _, t := range d.Tasks {
		b := t.Bash
		if b == nil {
			continue
		}
		if t.Type != TaskTypeBash && t.Type != TaskTypePython {
			return fmt.Errorf("task %q has a bash spec but type %q; only a bash task or a @task.bash task carries one", t.TaskID, t.Type)
		}
		for _, code := range b.SkipOnExitCode {
			if code < 0 || code > 255 {
				return fmt.Errorf("task %q: skip_on_exit_code %d is not an exit code (0 to 255)", t.TaskID, code)
			}
		}
		if b.Env != nil {
			for name := range *b.Env {
				if name == "" {
					return fmt.Errorf("task %q: env has a variable with an empty name", t.TaskID)
				}
			}
		} else if b.AppendEnv {
			return fmt.Errorf("task %q: append_env is set but env is not", t.TaskID)
		}
	}
	return nil
}
