package domain

import "fmt"

// DefaultMarkerRecursionDepth is how many DAGs deep a clear follows
// ExternalTaskMarker tasks when the marker sets no recursion_depth, as in
// Airflow.
const DefaultMarkerRecursionDepth = 10

// MaxMarkerRecursionDepth bounds recursion_depth, so one clear never walks
// an unbounded chain of DAGs.
const MaxMarkerRecursionDepth = 100

// ExternalTaskMarkerSpec is Airflow's ExternalTaskMarker (ADR 0103 item 6,
// #2344): the task runs `true`, and clearing it also clears ExternalTaskID
// and its downstream tasks in the runs of ExternalDagID at the same logical
// date, in the same tenant.
type ExternalTaskMarkerSpec struct {
	ExternalDagID  string `json:"external_dag_id"`
	ExternalTaskID string `json:"external_task_id"`
	// RecursionDepth is how many DAGs deep the clear may follow markers; 0
	// means DefaultMarkerRecursionDepth.
	RecursionDepth int `json:"recursion_depth,omitempty"`
}

// Depth is the marker's recursion depth with the default applied.
func (m ExternalTaskMarkerSpec) Depth() int {
	if m.RecursionDepth == 0 {
		return DefaultMarkerRecursionDepth
	}
	return m.RecursionDepth
}

// validateCrossDagTasks checks the tasks that name another DAG (ADR 0103):
// external waits, triggers and markers.
func (d *DAGSpec) validateCrossDagTasks() error {
	if err := d.validateExternalWaits(); err != nil {
		return err
	}
	if err := d.validateTriggerDagRuns(); err != nil {
		return err
	}
	return d.validateExternalTaskMarkers()
}

// validateExternalTaskMarkers checks each marker the way the operator's
// constructor does: a target DAG and task, and a recursion depth from 2 (as
// Airflow requires) to MaxMarkerRecursionDepth. Only a bash task carries
// one, since the marker itself does nothing when it runs.
func (d *DAGSpec) validateExternalTaskMarkers() error {
	for _, t := range d.Tasks {
		m := t.ExternalTaskMarker
		if m == nil {
			continue
		}
		if t.Type != TaskTypeBash {
			return fmt.Errorf("task %q has external_task_marker but type %q; only a bash task carries one", t.TaskID, t.Type)
		}
		if m.ExternalDagID == "" || m.ExternalTaskID == "" {
			return fmt.Errorf("external_task_marker on task %q needs external_dag_id and external_task_id", t.TaskID)
		}
		if m.RecursionDepth != 0 && (m.RecursionDepth < 2 || m.RecursionDepth > MaxMarkerRecursionDepth) {
			return fmt.Errorf("external_task_marker on task %q: recursion_depth must be between 2 and %d", t.TaskID, MaxMarkerRecursionDepth)
		}
	}
	return nil
}
