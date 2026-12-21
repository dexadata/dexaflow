package domain

import (
	"bytes"
	"encoding/json"
	"fmt"
	"time"
)

// TaskTypeTriggerDagRun is Airflow's TriggerDagRunOperator compiled to a run
// the scheduler creates itself (ADR 0103 item 4, #2343). It starts no pod and
// runs no user code: the scheduler creates the run of the target DAG in the
// same tenant and, with wait_for_completion, waits in deferred until it ends.
const TaskTypeTriggerDagRun TaskType = "trigger_dag_run"

// Defaults and bounds of a trigger_dag_run task.
const (
	// DefaultTriggerPokeInterval is TriggerDagRunOperator's poke_interval.
	DefaultTriggerPokeInterval = 60 * time.Second
	// MaxTriggerConfBytes bounds the conf a task passes to the run it creates.
	MaxTriggerConfBytes = 64 << 10
)

// TriggerDagRunSpec is what a trigger_dag_run task creates and waits for (ADR
// 0103 item 1). Every value is a literal the compiler captured.
type TriggerDagRunSpec struct {
	TriggerDagID string `json:"trigger_dag_id"`
	// TriggerRunID is the run id to create; empty means one derived from the
	// source run and task, so a retry finds the run it created.
	TriggerRunID string `json:"trigger_run_id,omitempty"`
	// Conf is the created run's conf, a JSON object.
	Conf json.RawMessage `json:"conf,omitempty"`
	// LogicalDate is an RFC 3339 literal. Empty means the time of the
	// trigger, unless LogicalDateFromRun asks for the source run's own logical
	// date (the template "{{ logical_date }}" and its spellings).
	LogicalDate        string `json:"logical_date,omitempty"`
	LogicalDateFromRun bool   `json:"logical_date_from_run,omitempty"`
	ResetDagRun        bool   `json:"reset_dag_run,omitempty"`
	WaitForCompletion  bool   `json:"wait_for_completion,omitempty"`
	// SkipWhenAlreadyExists skips the task when a run with the id exists that
	// this task did not create; otherwise that is a failure.
	SkipWhenAlreadyExists bool `json:"skip_when_already_exists,omitempty"`
	// FailWhenDagIsPaused fails the task when the target DAG is paused;
	// otherwise the run is created and waits for the unpause.
	FailWhenDagIsPaused bool `json:"fail_when_dag_is_paused,omitempty"`
	// AllowedStates and FailedStates are run states, read only with
	// WaitForCompletion; defaults success and failed.
	AllowedStates       []string `json:"allowed_states,omitempty"`
	FailedStates        []string `json:"failed_states,omitempty"`
	PokeIntervalSeconds int64    `json:"poke_interval_seconds,omitempty"`
}

// Allowed returns the run states that end the wait in success.
func (s *TriggerDagRunSpec) Allowed() []string {
	if len(s.AllowedStates) == 0 {
		return []string{string(DagRunStateSuccess)}
	}
	return s.AllowedStates
}

// Failed returns the run states that end the wait in failure.
func (s *TriggerDagRunSpec) Failed() []string {
	if len(s.FailedStates) == 0 {
		return []string{string(DagRunStateFailed)}
	}
	return s.FailedStates
}

// PokeInterval is how long a waiting task sleeps between looks at the run it
// created, when the run's end does not wake it first. Never under
// MinExternalWaitPokeInterval, as for external_wait.
func (s *TriggerDagRunSpec) PokeInterval() time.Duration {
	if s.PokeIntervalSeconds <= 0 {
		return DefaultTriggerPokeInterval
	}
	return max(time.Duration(min(s.PokeIntervalSeconds, MaxExternalWaitSeconds))*time.Second, MinExternalWaitPokeInterval)
}

// FixedLogicalDate parses LogicalDate; ok is false when it is empty.
func (s *TriggerDagRunSpec) FixedLogicalDate() (t time.Time, ok bool) {
	if s.LogicalDate == "" {
		return time.Time{}, false
	}
	t, err := time.Parse(time.RFC3339Nano, s.LogicalDate)
	return t, err == nil
}

// validateTriggerDagRuns checks each trigger_dag_run task the way the
// operator's constructor does, and bounds what the scheduler writes: a
// target DAG, a usable run id, a JSON object conf of at most
// MaxTriggerConfBytes, an RFC 3339 logical date, run states that exist and
// are in one list only, a poke_interval of at most ten years.
func (d *DAGSpec) validateTriggerDagRuns() error {
	for _, t := range d.Tasks {
		s := t.TriggerDagRun
		if t.Type != TaskTypeTriggerDagRun {
			if s != nil {
				return fmt.Errorf("task %q has trigger_dag_run but type %q; only a trigger_dag_run task triggers a run", t.TaskID, t.Type)
			}
			continue
		}
		if err := s.validate(); err != nil {
			return fmt.Errorf("trigger_dag_run task %q: %w", t.TaskID, err)
		}
	}
	return nil
}

func (s *TriggerDagRunSpec) validate() error {
	if s == nil || s.TriggerDagID == "" {
		return fmt.Errorf("names no trigger_dag_id")
	}
	if s.TriggerRunID != "" {
		if err := ValidateRunID(s.TriggerRunID); err != nil {
			return fmt.Errorf("trigger_run_id: %w", err)
		}
	}
	if err := s.validateConf(); err != nil {
		return err
	}
	if s.LogicalDate != "" {
		if s.LogicalDateFromRun {
			return fmt.Errorf("logical_date and logical_date_from_run are both set; set only one")
		}
		if _, ok := s.FixedLogicalDate(); !ok {
			return fmt.Errorf("logical_date %q is not an RFC 3339 time", s.LogicalDate)
		}
	}
	if s.PokeIntervalSeconds < 0 || s.PokeIntervalSeconds > MaxExternalWaitSeconds {
		return fmt.Errorf("poke_interval must be between 0 and ten years (%d seconds)", MaxExternalWaitSeconds)
	}
	return s.validateStates()
}

// validateConf checks that conf, when set, is a JSON object of at most
// MaxTriggerConfBytes.
func (s *TriggerDagRunSpec) validateConf() error {
	if len(s.Conf) > MaxTriggerConfBytes {
		return fmt.Errorf("conf is %d bytes; at most %d", len(s.Conf), MaxTriggerConfBytes)
	}
	if len(s.Conf) == 0 {
		return nil
	}
	trimmed := bytes.TrimSpace(s.Conf)
	var obj map[string]json.RawMessage
	if len(trimmed) == 0 || trimmed[0] != '{' || json.Unmarshal(trimmed, &obj) != nil {
		return fmt.Errorf("conf must be a JSON object")
	}
	return nil
}

// validateStates checks allowed_states and failed_states: run states, each in
// one list only.
func (s *TriggerDagRunSpec) validateStates() error {
	seen := map[string]string{}
	for _, list := range []struct {
		name   string
		states []string
	}{{"allowed_states", s.Allowed()}, {"failed_states", s.Failed()}} {
		for _, st := range list.states {
			if !externalWaitRunStates[st] {
				return fmt.Errorf("%s has %q, which is not a DAG run state", list.name, st)
			}
			if other, dup := seen[st]; dup && other != list.name {
				return fmt.Errorf("%q is in both %s and %s", st, other, list.name)
			}
			seen[st] = list.name
		}
	}
	return nil
}

// CrossDagDependency is one task that ties its DAG to another (ADR 0103): an
// external_wait on OtherDagID, or a trigger_dag_run of OtherDagID.
type CrossDagDependency struct {
	DagID      string
	TaskID     string
	Type       TaskType
	OtherDagID string
}
