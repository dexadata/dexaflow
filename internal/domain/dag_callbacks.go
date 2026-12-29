package domain

import (
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"time"
)

// DagCallbackTaskID is the task id of the callback attempt: the task instance
// that runs a DAG's on_failure_callback or on_success_callback once its run
// settles (ADR 0113). It is reserved, so no task of a DAG may use it.
const DagCallbackTaskID = "__dag_callback__"

// The DAG-level callbacks a spec may declare in dag_callbacks (ADR 0113).
const (
	// DagCallbackOnFailure is Airflow's DAG-level on_failure_callback.
	DagCallbackOnFailure = "on_failure"
	// DagCallbackOnSuccess is Airflow's DAG-level on_success_callback.
	DagCallbackOnSuccess = "on_success"
)

// DefaultCallbackStartWithin is how long a callback attempt may wait to start
// after its claim before it is failed, when callbacks.start_within is unset.
const DefaultCallbackStartWithin = 30 * time.Minute

// DefaultCallbackTimeout is the callback attempt's execution timeout when
// callbacks.timeout is unset.
const DefaultCallbackTimeout = 10 * time.Minute

// DagCallbackScope is the compiled callbacks: block of dexaflow.yaml (ADR 0113):
// the secrets the callback attempt may read and its two deadlines, in seconds.
// Empty secret lists fall back to the DAG-level declaration, as for a task, and
// a zero deadline takes its default.
type DagCallbackScope struct {
	Connections        []string `json:"connections,omitempty"`
	Variables          []string `json:"variables,omitempty"`
	StartWithinSeconds int      `json:"start_within_seconds,omitempty"`
	TimeoutSeconds     int      `json:"timeout_seconds,omitempty"`
}

// CallbacksConfig is the callbacks: block of dexaflow.yaml (ADR 0113). The
// deadlines are durations in seconds, minutes or hours ("90s", "30m", "1h").
type CallbacksConfig struct {
	Connections []string `json:"connections,omitempty" yaml:"connections,omitempty"`
	Variables   []string `json:"variables,omitempty" yaml:"variables,omitempty"`
	StartWithin string   `json:"start_within,omitempty" yaml:"start_within,omitempty"`
	Timeout     string   `json:"timeout,omitempty" yaml:"timeout,omitempty"`
}

// callbackDuration is the shape of a callbacks: deadline: a positive whole
// number of seconds, minutes or hours.
var callbackDuration = regexp.MustCompile(`^([1-9]\d{0,6})([smh])$`)

// parseCallbackDuration returns the seconds of a callbacks: deadline, 0 when
// it is unset.
func parseCallbackDuration(field, v string) (int, error) {
	if v == "" {
		return 0, nil
	}
	m := callbackDuration.FindStringSubmatch(v)
	if m == nil {
		return 0, fmt.Errorf("callbacks.%s %q: want a positive duration in s, m or h, such as 30m", field, v)
	}
	n, err := strconv.Atoi(m[1])
	if err != nil {
		return 0, fmt.Errorf("callbacks.%s %q: %w", field, v, err)
	}
	switch m[2] {
	case "m":
		n *= 60
	case "h":
		n *= 3600
	}
	return n, nil
}

// Scope compiles the block into the spec's DagCallbackScope.
func (c *CallbacksConfig) Scope() (*DagCallbackScope, error) {
	start, err := parseCallbackDuration("start_within", c.StartWithin)
	if err != nil {
		return nil, err
	}
	timeout, err := parseCallbackDuration("timeout", c.Timeout)
	if err != nil {
		return nil, err
	}
	return &DagCallbackScope{
		Connections:        c.Connections,
		Variables:          c.Variables,
		StartWithinSeconds: start,
		TimeoutSeconds:     timeout,
	}, nil
}

// validateCallbacks checks the callbacks: block's deadlines.
func (c *DexaflowConfig) validateCallbacks() error {
	if c.Callbacks == nil {
		return nil
	}
	_, err := c.Callbacks.Scope()
	return err
}

// DeclaresCallback reports whether the DAG declares the DAG-level callback
// kind (DagCallbackOnFailure or DagCallbackOnSuccess).
func (d *DAGSpec) DeclaresCallback(kind string) bool {
	return slices.Contains(d.DagCallbacks, kind)
}

// CallbackStartWithin is how long the callback attempt may wait to start
// after its claim (callbacks.start_within, 30 minutes by default).
func (d *DAGSpec) CallbackStartWithin() time.Duration {
	if d.Callbacks != nil && d.Callbacks.StartWithinSeconds > 0 {
		return time.Duration(d.Callbacks.StartWithinSeconds) * time.Second
	}
	return DefaultCallbackStartWithin
}

// CallbackTimeoutSeconds is the callback attempt's execution timeout
// (callbacks.timeout, 10 minutes by default).
func (d *DAGSpec) CallbackTimeoutSeconds() int {
	if d.Callbacks != nil && d.Callbacks.TimeoutSeconds > 0 {
		return d.Callbacks.TimeoutSeconds
	}
	return int(DefaultCallbackTimeout / time.Second)
}

// validateDagCallbacks refuses a task that takes the reserved callback task id
// and dag_callbacks without the module the runtime imports to call them.
func (d *DAGSpec) validateDagCallbacks() error {
	for _, t := range d.Tasks {
		if t.TaskID == DagCallbackTaskID {
			return fmt.Errorf("task id %q is reserved for the DAG's on_failure_callback "+
				"and on_success_callback (ADR 0113); rename the task", DagCallbackTaskID)
		}
	}
	if len(d.DagCallbacks) > 0 && d.DagModule == "" {
		return fmt.Errorf("dag_callbacks %v needs dag_module, the module that declares the DAG", d.DagCallbacks)
	}
	return nil
}

// CallbackTask is the synthetic task spec of the run's callback attempt (ADR
// 0113): the reserved task id, the DAG module as its entrypoint, the callback
// timeout as its execution timeout, its secret scope and no retries. It takes
// the platform's executor defaults, as no task of the DAG owns it.
func (d *DAGSpec) CallbackTask() TaskSpec {
	timeout := d.CallbackTimeoutSeconds()
	task := TaskSpec{
		TaskID:                  DagCallbackTaskID,
		Type:                    TaskTypeDagCallback,
		Entrypoint:              d.DagModule,
		ExecutionTimeoutSeconds: &timeout,
	}
	if d.Callbacks != nil {
		task.Connections = d.Callbacks.Connections
		task.Variables = d.Callbacks.Variables
	}
	return task
}

// DagCallbackTry is one try of a run's callback attempt (ADR 0113, section
// 3), as the run's callbacks endpoint lists it. Kind is the callback the
// settle claimed (on_failure or on_success); it is known for the current try
// only and empty on a try a clear archived.
type DagCallbackTry struct {
	TryNumber       int
	MaxTries        int
	State           TaskState
	Kind            string
	ScheduledAt     *time.Time
	QueuedAt        *time.Time
	StartedAt       *time.Time
	EndedAt         *time.Time
	DurationSeconds *float64
	ErrorMessage    string
}
