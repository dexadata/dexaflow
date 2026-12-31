package storage

import "github.com/dexadata/dexaflow/internal/domain"

// plannedMaxTries is the retry budget the planner reads for ti. A final
// failure (AirflowFailException, a sensor timeout) keeps the task's retries in
// max_tries, as Airflow reports them (#3109), so its budget is spent here
// instead: the planner never moves it to up_for_retry. A clear resets the mark
// with the rest of the attempt.
func plannedMaxTries(ti planTaskInstance) int {
	if ti.LastFailureKind != nil && *ti.LastFailureKind == failureKindFinal &&
		domain.TaskState(ti.State) == domain.TaskStateFailed {
		return min(int(ti.MaxTries), int(ti.TryNumber))
	}
	return int(ti.MaxTries)
}

// failureKindFinal is the last_failure_kind of a failure that must not be
// retried: the task raised AirflowFailException, or a sensor timed out. The
// retry budget stays as the task declared it (#3109); the planner reads the
// mark instead.
const failureKindFinal = "final"
