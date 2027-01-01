package domain

// RunTaskStateCount is how many task instances of one run, counting the
// newest try of each task, are in one state. The Dags list of the UI sums
// these for a DAG's recent runs. An empty TaskState with Count 0 marks a run
// that has no task instance yet.
type RunTaskStateCount struct {
	DagID     string
	RunID     string
	RunState  DagRunState
	TaskState TaskState
	Count     int
}
