package scheduler

import "github.com/dexadata/dexaflow/internal/domain"

// PastRun is what depends_on_past reads of the previous run of a DAG (#2350),
// as Airflow's PrevDagrunDep does. The previous run is the run of the same
// DAG with the latest earlier logical date; with catchup on, manual runs are
// passed over. The store loads it only for a run with a task that waits on
// its past and is still in none.
type PastRun struct {
	// States holds the state of each task instance of the previous run. A
	// task with no instance there (added in a later version, or the run
	// never materialized) is absent.
	States map[string]domain.TaskState
	// Earlier marks a task absent from States that has an instance in some
	// run with an earlier logical date. ignore_first_depends_on_past starts
	// the task only when it has none.
	Earlier map[string]bool
	// Queued reports that the previous run is still queued. Dexaflow creates
	// a run's task instances when it starts, where Airflow creates them with
	// the run, so a task absent from a queued run waits as it would on an
	// instance in none.
	Queued bool
}

// pastAllowsStart reports whether a task that would start may start as far as
// its past is concerned (#2350). A task that does not wait on its past, and a
// run with no previous run, always may. Otherwise the task's instance in the
// previous run must have succeeded or been skipped; a missing instance holds
// it unless ignore_first_depends_on_past is set and the task never ran
// before. With wait_for_downstream, every direct downstream task that has an
// instance in the previous run must have succeeded or been skipped too.
func pastAllowsStart(run *RunState, t *domain.TaskSpec) bool {
	if !t.WaitsOnPast() || run.Past == nil {
		return true
	}
	st, ok := run.Past.States[t.TaskID]
	if !ok {
		return !run.Past.Queued && t.IgnoreFirstDependsOnPast && !run.Past.Earlier[t.TaskID]
	}
	if !succeededOrSkipped(st) {
		return false
	}
	if !t.WaitForDownstream {
		return true
	}
	for _, c := range run.taskGraph().children(t.TaskID) {
		if st, ok := run.Past.States[run.Tasks[c].TaskID]; ok && !succeededOrSkipped(st) {
			return false
		}
	}
	return true
}

// succeededOrSkipped is Airflow's notion of a successful past instance.
func succeededOrSkipped(st domain.TaskState) bool {
	return st == domain.TaskStateSuccess || st == domain.TaskStateSkipped
}
