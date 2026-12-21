// Package lineage emits OpenLineage RunEvents for the DAG runs and task
// instances the scheduler settles (ADR 0059). Events are built from
// control-plane state only, queued, and POSTed off the scheduler's tick.
package lineage

import (
	"fmt"
	"sort"
	"time"

	"github.com/OpenLineage/openlineage/client/go/pkg/facets"
	"github.com/google/uuid"

	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/scheduler"
)

// Producer is the URI OpenLineage events name as their producer.
const Producer = "https://github.com/dexadata/dexaflow"

// schemaURL is the OpenLineage spec version the events follow.
const schemaURL = "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent"

// integration is the job type facet's integration name.
const integration = "DEXAFLOW"

// Event types (OpenLineage RunEvent.eventType).
const (
	EventStart    = "START"
	EventComplete = "COMPLETE"
	EventFail     = "FAIL"
	EventAbort    = "ABORT"
)

// taskRunSpace names the UUIDs of task runs, derived from the DAG run's id,
// the task and its try, so a resent event carries the same run id.
var taskRunSpace = uuid.MustParse("8b3c6f0e-4a8e-5a43-9d7e-2f1d6c0b9e51")

// RunEvent is an OpenLineage RunEvent (spec 2-0-2). The envelope is defined
// here because the SDK's event package imports its transports, among them a
// Google Cloud client; the facets come from the SDK.
type RunEvent struct {
	EventType string    `json:"eventType"` //nolint:tagliatelle // OpenLineage spec field name
	EventTime string    `json:"eventTime"` //nolint:tagliatelle // OpenLineage spec field name
	Producer  string    `json:"producer"`
	SchemaURL string    `json:"schemaURL"` //nolint:tagliatelle // OpenLineage spec field name
	Run       Run       `json:"run"`
	Job       Job       `json:"job"`
	Inputs    []Dataset `json:"inputs"`
	Outputs   []Dataset `json:"outputs"`
	// task names the task instance of a COMPLETE task event, whose datasets
	// the emitter adds before sending; nil for every other event.
	task *TaskRef
}

// Dataset is an input or output dataset of an event: those a task that
// succeeded reported (ADR 0059 Amendment C). DAG events carry none.
type Dataset struct {
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
}

// Run is an event's run.
type Run struct {
	RunID  string            `json:"runId"` //nolint:tagliatelle // OpenLineage spec field name
	Facets *facets.RunFacets `json:"facets,omitempty"`
}

// Job is an event's job.
type Job struct {
	Namespace string            `json:"namespace"`
	Name      string            `json:"name"`
	Facets    *facets.JobFacets `json:"facets,omitempty"`
}

// builder makes the events of one installation.
type builder struct {
	namespace string
	version   string
}

// runStarted is the START of a DAG run.
func (b builder) runStarted(run scheduler.RunState, at time.Time) RunEvent {
	return b.dagEvent(run, EventStart, at)
}

// runEnded is the end of a DAG run, then the end of each of its task
// instances that ran: COMPLETE for a success, FAIL for a failure. A task
// that never ran (skipped, upstream_failed, removed) has no run to end.
func (b builder) runEnded(run scheduler.RunState, state domain.DagRunState, at time.Time) []RunEvent {
	kind := EventComplete
	if state != domain.DagRunStateSuccess {
		kind = EventFail
	}
	dag := b.dagEvent(run, kind, at)
	failed := []string{}
	out := []RunEvent{}
	for _, t := range run.Tasks {
		//exhaustive:ignore // only a task that ran has a run to end
		switch run.States[t.TaskID] {
		case domain.TaskStateSuccess:
			ev := b.taskEvent(run, t.TaskID, EventComplete, at)
			ev.task = &TaskRef{TenantID: run.TenantID, DagID: run.DagID, RunID: run.RunID, TaskID: t.TaskID}
			out = append(out, ev)
		case domain.TaskStateFailed:
			failed = append(failed, t.TaskID)
			out = append(out, b.taskEvent(run, t.TaskID, EventFail, at))
		}
	}
	if kind == EventFail {
		sort.Strings(failed)
		msg := fmt.Sprintf("DAG run %s ended %s", run.DisplayRunID, state)
		if len(failed) > 0 {
			msg += fmt.Sprintf("; failed tasks: %v", failed)
		}
		facets.NewErrorMessageRunFacet(Producer, msg, "").Apply(&dag.Run.Facets)
	}
	return append([]RunEvent{dag}, out...)
}

func (b builder) dagEvent(run scheduler.RunState, kind string, at time.Time) RunEvent {
	ev := b.envelope(kind, at, run.RunID, run.DagID, "DAG")
	if t, err := time.Parse(time.RFC3339, run.LogicalDate); err == nil {
		nominal := facets.NewNominalTimeRunFacet(Producer, t.UTC())
		if end, err := time.Parse(time.RFC3339, run.DataIntervalEnd); err == nil && end.After(t) {
			e := end.UTC()
			nominal.WithNominalEndTime(&e)
		}
		nominal.Apply(&ev.Run.Facets)
	}
	return ev
}

func (b builder) taskEvent(run scheduler.RunState, taskID, kind string, at time.Time) RunEvent {
	ev := b.envelope(kind, at, TaskRunID(run.RunID, taskID, run.Tries[taskID]), run.DagID+"."+taskID, "TASK")
	facets.NewParentRunFacet(Producer,
		facets.ParentRunFacetJob{Namespace: b.namespace, Name: run.DagID},
		facets.ParentRunFacetRun{RunID: run.RunID},
	).Apply(&ev.Run.Facets)
	return ev
}

func (b builder) envelope(kind string, at time.Time, runID, job, jobType string) RunEvent {
	ev := RunEvent{
		EventType: kind,
		EventTime: at.UTC().Format(time.RFC3339Nano),
		Producer:  Producer,
		SchemaURL: schemaURL,
		Run:       Run{RunID: runID},
		Job:       Job{Namespace: b.namespace, Name: job},
		Inputs:    []Dataset{},
		Outputs:   []Dataset{},
	}
	facets.NewProcessingEngineRunFacet(Producer, b.version).WithName("Dexaflow").Apply(&ev.Run.Facets)
	facets.NewJobTypeJobFacet(Producer, integration, "BATCH").WithJobType(jobType).Apply(&ev.Job.Facets)
	return ev
}

// TaskRunID is the OpenLineage run id of one try of a task in a DAG run: a
// UUID derived from the DAG run's id, the task and the try, so the same
// attempt always has the same id.
func TaskRunID(dagRunID, taskID string, try int) string {
	return uuid.NewSHA1(taskRunSpace, fmt.Appendf(nil, "%s\x00%s\x00%d", dagRunID, taskID, try)).String()
}
