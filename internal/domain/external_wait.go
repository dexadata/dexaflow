package domain

import (
	"fmt"
	"slices"
	"time"
)

// TaskTypeExternalWait is Airflow's ExternalTaskSensor compiled to a wait the
// scheduler evaluates against its own tables (ADR 0103, #2342). It starts no
// pod and runs no user code: the task sits in deferred until the target in the
// same tenant settles.
const TaskTypeExternalWait TaskType = "external_wait"

// TaskStateDeferred is the reserved state (migration 006) an external_wait
// task sits in while it waits (ADR 0103 item 2). It holds no pool slot and is
// not terminal.
const TaskStateDeferred TaskState = "deferred"

// Defaults of ExternalTaskSensor that dag.json leaves out (BaseSensorOperator's
// poke_interval and timeout).
const (
	DefaultExternalWaitPokeInterval = 60 * time.Second
	DefaultExternalWaitTimeout      = 7 * 24 * time.Hour
	// MinExternalWaitPokeInterval floors poke_interval: a wait also wakes
	// on the tick its target settles, so a shorter interval only adds reads.
	MinExternalWaitPokeInterval = 30 * time.Second
	// MaxExternalWaitSeconds bounds timeout, poke_interval and
	// execution_delta (ten years), far from a time.Duration overflow.
	MaxExternalWaitSeconds = 10 * 365 * 24 * 60 * 60
	// MaxExternalWaitTaskIDs bounds external_task_ids.
	MaxExternalWaitTaskIDs = 100
)

// ExternalWaitSpec is what an external_wait task waits for (ADR 0103 item 1).
// ExternalTaskIDs empty means the whole run of ExternalDagID; the states are
// then run states, otherwise task states. Zero durations take the defaults.
type ExternalWaitSpec struct {
	ExternalDagID         string   `json:"external_dag_id"`
	ExternalTaskIDs       []string `json:"external_task_ids,omitempty"`
	AllowedStates         []string `json:"allowed_states,omitempty"`
	FailedStates          []string `json:"failed_states,omitempty"`
	SkippedStates         []string `json:"skipped_states,omitempty"`
	ExecutionDeltaSeconds int64    `json:"execution_delta_seconds,omitempty"`
	CheckExistence        bool     `json:"check_existence,omitempty"`
	PokeIntervalSeconds   int64    `json:"poke_interval_seconds,omitempty"`
	TimeoutSeconds        int64    `json:"timeout_seconds,omitempty"`
}

// Allowed returns the allowed states, success when none is set.
func (w *ExternalWaitSpec) Allowed() []string {
	if len(w.AllowedStates) == 0 {
		return []string{string(TaskStateSuccess)}
	}
	return w.AllowedStates
}

// PokeInterval is how long a wait whose target is not met sleeps before the
// next look, when no event wakes it first.
// It is never under MinExternalWaitPokeInterval.
func (w *ExternalWaitSpec) PokeInterval() time.Duration {
	if w.PokeIntervalSeconds <= 0 {
		return DefaultExternalWaitPokeInterval
	}
	return max(time.Duration(min(w.PokeIntervalSeconds, MaxExternalWaitSeconds))*time.Second, MinExternalWaitPokeInterval)
}

// Timeout is how long the task may wait in total, from its first deferral.
func (w *ExternalWaitSpec) Timeout() time.Duration {
	if w.TimeoutSeconds <= 0 {
		return DefaultExternalWaitTimeout
	}
	return time.Duration(min(w.TimeoutSeconds, MaxExternalWaitSeconds)) * time.Second
}

// TargetLogicalDate is the logical date of the run the wait looks at: the
// waiting run's own, minus execution_delta.
func (w *ExternalWaitSpec) TargetLogicalDate(own time.Time) time.Time {
	delta := max(min(w.ExecutionDeltaSeconds, MaxExternalWaitSeconds), -MaxExternalWaitSeconds)
	return own.Add(-time.Duration(delta) * time.Second)
}

var (
	externalWaitTaskStates = map[string]bool{
		string(TaskStateNone): true, string(TaskStateScheduled): true, string(TaskStateQueued): true,
		string(TaskStateRunning): true, string(TaskStateSuccess): true, string(TaskStateFailed): true,
		string(TaskStateSkipped): true, string(TaskStateUpstreamFailed): true, string(TaskStateUpForRetry): true,
		string(TaskStateUpForReschedule): true, string(TaskStateRemoved): true, string(TaskStateDeferred): true,
	}
	externalWaitRunStates = map[string]bool{
		string(DagRunStateQueued): true, string(DagRunStateRunning): true,
		string(DagRunStateSuccess): true, string(DagRunStateFailed): true,
	}
)

// validateExternalWaits checks each external_wait task the way the sensor's
// constructor does: a target DAG, state names of the right kind (task states
// when tasks are named, run states for a whole run), no state in two lists,
// no negative duration. It also bounds what the scheduler evaluates (security
// review of #2342): durations of at most ten years, at most
// MaxExternalWaitTaskIDs target tasks, and no wait that can never end (its
// own run as a whole, or itself). An external_wait task carries no entrypoint
// or image work, so the spec is the whole task.
func (d *DAGSpec) validateExternalWaits() error {
	for _, t := range d.Tasks {
		w := t.ExternalWait
		if t.Type != TaskTypeExternalWait {
			if w != nil {
				return fmt.Errorf("task %q has external_wait but type %q; only an external_wait task waits on another DAG", t.TaskID, t.Type)
			}
			continue
		}
		if w == nil || w.ExternalDagID == "" {
			return fmt.Errorf("external_wait task %q names no external_dag_id", t.TaskID)
		}
		if err := w.validateStates(); err != nil {
			return fmt.Errorf("external_wait task %q: %w", t.TaskID, err)
		}
		if err := w.validateBounds(); err != nil {
			return fmt.Errorf("external_wait task %q: %w", t.TaskID, err)
		}
		if w.ExternalDagID == d.DagID && w.ExecutionDeltaSeconds == 0 &&
			(len(w.ExternalTaskIDs) == 0 || slices.Contains(w.ExternalTaskIDs, t.TaskID)) {
			return fmt.Errorf("external_wait task %q waits on itself (its own run, execution_delta 0), which never ends", t.TaskID)
		}
	}
	return nil
}

func (w *ExternalWaitSpec) validateBounds() error {
	if w.PokeIntervalSeconds < 0 || w.TimeoutSeconds < 0 {
		return fmt.Errorf("poke_interval and timeout must not be negative")
	}
	if w.PokeIntervalSeconds > MaxExternalWaitSeconds || w.TimeoutSeconds > MaxExternalWaitSeconds ||
		w.ExecutionDeltaSeconds > MaxExternalWaitSeconds || w.ExecutionDeltaSeconds < -MaxExternalWaitSeconds {
		return fmt.Errorf("poke_interval, timeout and execution_delta must be at most ten years (%d seconds)", MaxExternalWaitSeconds)
	}
	if len(w.ExternalTaskIDs) > MaxExternalWaitTaskIDs {
		return fmt.Errorf("external_task_ids names %d tasks; at most %d", len(w.ExternalTaskIDs), MaxExternalWaitTaskIDs)
	}
	return nil
}

func (w *ExternalWaitSpec) validateStates() error {
	valid, kind := externalWaitTaskStates, "task"
	if len(w.ExternalTaskIDs) == 0 {
		valid, kind = externalWaitRunStates, "DAG run"
	}
	seen := map[string]string{}
	for _, list := range []struct {
		name   string
		states []string
	}{{"allowed_states", w.Allowed()}, {"failed_states", w.FailedStates}, {"skipped_states", w.SkippedStates}} {
		for _, s := range list.states {
			if !valid[s] {
				return fmt.Errorf("%s has %q, which is not a %s state", list.name, s, kind)
			}
			if other, dup := seen[s]; dup && other != list.name {
				return fmt.Errorf("%q is in both %s and %s", s, other, list.name)
			}
			seen[s] = list.name
		}
	}
	return nil
}
