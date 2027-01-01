package api

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"strconv"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/taskoutcome"
)

// synthID derives a stable synthetic identifier from composite key parts, for UI
// objects (task instances) Dexaflow keys by composite rather than a UUID.
func synthID(parts ...any) string {
	h := fnv.New64a()
	for _, p := range parts {
		if _, err := fmt.Fprintf(h, "%v|", p); err != nil {
			return "" // hash.Write never errors; satisfy the linter without ignoring it.
		}
	}
	return fmt.Sprintf("%016x", h.Sum64())
}

type scheduleIntervalDTO struct {
	Type  string `json:"__type"` //nolint:tagliatelle // Airflow API contract field name
	Value string `json:"value"`
}

// dagDTO is the DAG on the public /api/v2/dags routes: Airflow 3.3's
// DAGResponse (#2756), plus three fields older clients still read; the
// description is a string, as these routes have always answered it. fileloc,
// part of the shared shape, is where OpenMetadata reads pipelineLocation from:
// it never calls the details endpoint.
type dagDTO struct {
	dagResponseDTO
	// Description stays a string on the public routes, empty when the DAG has
	// none, as they have always answered it; the UI routes answer null there.
	Description      string               `json:"description"`
	IsActive         bool                 `json:"is_active"`
	ScheduleInterval *scheduleIntervalDTO `json:"schedule_interval"`
	Catchup          bool                 `json:"catchup"`
}

type dagCollectionDTO struct {
	Dags         []dagDTO `json:"dags"`
	TotalEntries int      `json:"total_entries"`
}

func toDagDTO(d domain.DAG, now time.Time) dagDTO {
	var schedule *scheduleIntervalDTO
	if d.Schedule != nil && *d.Schedule != "" {
		schedule = &scheduleIntervalDTO{Type: "CronExpression", Value: *d.Schedule}
	}
	return dagDTO{
		dagResponseDTO:   toDagResponse(d, now),
		Description:      d.Description,
		IsActive:         d.IsActive,
		ScheduleInterval: schedule,
		Catchup:          d.Catchup,
	}
}

// dagRunDTO is the Airflow 3.2.1 DAGRunResponse. Every spec-required field is
// present: notably dag_versions (a required array the UI maps over; omitting it
// crashes the run view with "undefined.map"). Fields Dexaflow does not model are
// null/defaults.
type dagRunDTO struct {
	DagID              string          `json:"dag_id"`
	DagRunID           string          `json:"dag_run_id"`
	DagDisplayName     string          `json:"dag_display_name"`
	LogicalDate        time.Time       `json:"logical_date"`
	QueuedAt           time.Time       `json:"queued_at"`
	StartDate          *time.Time      `json:"start_date"`
	EndDate            *time.Time      `json:"end_date"`
	RunAfter           time.Time       `json:"run_after"`
	DataIntervalStart  *time.Time      `json:"data_interval_start"`
	DataIntervalEnd    *time.Time      `json:"data_interval_end"`
	LastSchedulingDec  *time.Time      `json:"last_scheduling_decision"`
	State              string          `json:"state"`
	RunType            string          `json:"run_type"`
	TriggeredBy        *string         `json:"triggered_by"`
	TriggeringUserName *string         `json:"triggering_user_name"`
	Conf               json.RawMessage `json:"conf"`
	Note               *string         `json:"note"`
	DagVersions        []any           `json:"dag_versions"`
	BundleVersion      *string         `json:"bundle_version"`
	Duration           *float64        `json:"duration"`
	PartitionKey       *string         `json:"partition_key"`
	// PartitionDate is required by the Airflow 3.3 DAGRunResponse. Dexaflow
	// has no partitioned runs, so it is always null, which also keeps the run
	// Details view from rendering an empty Partition Date row.
	PartitionDate *time.Time `json:"partition_date"`
}

type dagRunCollectionDTO struct {
	DagRuns      []dagRunDTO `json:"dag_runs"`
	TotalEntries int         `json:"total_entries"`
	// NextCursor and PreviousCursor are Airflow 3.3's cursor paging fields,
	// set only when the request pages by cursor (see cursorMode) and null
	// otherwise, as Airflow answers (#3112). TotalEntriesLimit is always
	// null: total_entries is an exact count on either kind of page.
	NextCursor        *string `json:"next_cursor"`
	PreviousCursor    *string `json:"previous_cursor"`
	TotalEntriesLimit *int    `json:"total_entries_limit"`
}

func toDagRunDTO(r domain.DagRun) dagRunDTO {
	// A run reports its duration once it has ended, as Airflow's does: a
	// running run reads null (#3112).
	var dur *float64
	if r.StartedAt != nil && r.EndedAt != nil {
		d := r.EndedAt.Sub(*r.StartedAt).Seconds()
		dur = &d
	}
	// Airflow sets the data interval to the window the run covers; for a manual /
	// unscheduled run that is a zero-width interval at the logical date. We model
	// runs this way (precise per-cron windows for scheduled DAGs are a follow-up),
	// so the field is never null.
	logical := r.LogicalDate
	dto := dagRunDTO{
		DagID:             r.DagID,
		DagRunID:          r.RunID,
		DagDisplayName:    r.DagID,
		LogicalDate:       logical,
		QueuedAt:          r.QueuedAt,
		StartDate:         r.StartedAt,
		EndDate:           r.EndedAt,
		RunAfter:          logical,
		DataIntervalStart: &logical,
		DataIntervalEnd:   &logical,
		State:             string(r.State),
		RunType:           r.RunType,
		Conf:              confOrEmptyObject(r.Conf),
		Note:              strPtrOrNil(r.Note),
		DagVersions:       []any{},
		Duration:          dur,
		TriggeredBy:       triggeredBy(r),
	}
	if r.Version != "" {
		// The SPA's clear dialog renders its "Run with latest bundle version"
		// control only when the run's bundle_version differs from the DAG's, and
		// hides it when either is null. Leaving this null is what made that
		// control invisible, so the operator had no way to ask for the current
		// version no matter what the API accepted (ADR 0020, 2026-09-15).
		v := r.Version
		dto.BundleVersion = &v
	}
	return dto
}

// confOrEmptyObject renders a run's conf for the API, defaulting an unset conf
// to the empty object so the field is never null.
func confOrEmptyObject(conf json.RawMessage) json.RawMessage {
	if len(conf) == 0 {
		return json.RawMessage("{}")
	}
	return conf
}

// taskInstanceDTO is the Airflow 3.2.1 TaskInstanceResponse. Every spec-required
// field is present; values Dexaflow does not track are null/defaults. id is a
// stable synthetic key (Dexaflow keys task instances by composite, not a UUID).
type taskInstanceDTO struct {
	ID               string          `json:"id"`
	TaskID           string          `json:"task_id"`
	DagID            string          `json:"dag_id"`
	DagRunID         string          `json:"dag_run_id"`
	MapIndex         int             `json:"map_index"`
	LogicalDate      *time.Time      `json:"logical_date"`
	RunAfter         *time.Time      `json:"run_after"`
	StartDate        *time.Time      `json:"start_date"`
	EndDate          *time.Time      `json:"end_date"`
	Duration         *float64        `json:"duration"`
	State            *string         `json:"state"`
	TryNumber        int             `json:"try_number"`
	MaxTries         int             `json:"max_tries"`
	TaskDisplayName  string          `json:"task_display_name"`
	DagDisplayName   string          `json:"dag_display_name"`
	Hostname         *string         `json:"hostname"`
	Unixname         *string         `json:"unixname"`
	Pool             string          `json:"pool"`
	PoolSlots        int             `json:"pool_slots"`
	Queue            *string         `json:"queue"`
	PriorityWeight   *int            `json:"priority_weight"`
	Operator         *string         `json:"operator"`
	OperatorName     *string         `json:"operator_name"`
	QueuedWhen       *time.Time      `json:"queued_when"`
	ScheduledWhen    *time.Time      `json:"scheduled_when"`
	Pid              *int            `json:"pid"`
	Executor         *string         `json:"executor"`
	ExecutorConfig   string          `json:"executor_config"`
	Note             *string         `json:"note"`
	RenderedMapIndex *string         `json:"rendered_map_index"`
	RenderedFields   json.RawMessage `json:"rendered_fields"`
	Trigger          *string         `json:"trigger"`
	TriggererJob     *string         `json:"triggerer_job"`
	DagVersion       *dagVersionDTO  `json:"dag_version"`
	// FailureReason is a Dexaflow EXTENSION, not an Airflow field: a short,
	// human-readable cause for a terminal failure. It is additive: the Airflow
	// SPA ignores fields it does not know, and exists because an attempt whose
	// agent died before it ever registered streams no logs, leaving "failed" with
	// no cause anywhere reachable from the API. Null when no cause was observed.
	FailureReason *string `json:"failure_reason"`
}

type taskInstanceCollectionDTO struct {
	TaskInstances []taskInstanceDTO `json:"task_instances"`
	TotalEntries  int               `json:"total_entries"`
	// NextCursor and PreviousCursor are Airflow 3.3's cursor paging fields,
	// set only when the request pages by cursor (see cursorMode) and null
	// otherwise, as Airflow answers (#3112). TotalEntriesLimit is always
	// null: total_entries is an exact count on either kind of page.
	NextCursor        *string `json:"next_cursor"`
	PreviousCursor    *string `json:"previous_cursor"`
	TotalEntriesLimit *int    `json:"total_entries_limit"`
}

func toTaskInstanceDTO(ti domain.TaskInstance) taskInstanceDTO {
	ti = asAirflowShowsIt(ti)
	var state *string
	if ti.State != "" && ti.State != domain.TaskStateNone {
		s := string(ti.State)
		state = &s
	}
	// Instances recorded before #2847 stored the task type; show the class
	// the type stands for where there is one. operator is the class itself, as
	// Airflow serves it, where operator_name is the decorator a TaskFlow task
	// shows (#3112).
	op := strPtrOrNil(domain.LegacyOperatorName(ti.Operator))
	// Defaults so the task panel never shows blank fields for values every task
	// has (Airflow shows queue "default", priority_weight, the run user).
	queue := "default"
	prio := 1
	unixname := "airflow"
	hostname := ti.Hostname
	if hostname == "" {
		hostname = "unknown"
	}
	// The pool and slots the instance is charged (#1589), so the task panel
	// agrees with /api/v2/pools, which sums the same pool_slots.
	pool := ti.Pool
	if pool == "" {
		pool = domain.DefaultPoolName
	}
	poolSlots := max(ti.PoolSlots, 1)
	return taskInstanceDTO{
		ID:               synthID(ti.RunID, ti.TaskID, ti.MapIndex),
		TaskID:           ti.TaskID,
		DagID:            ti.DagID,
		DagRunID:         ti.RunID,
		MapIndex:         ti.MapIndex,
		StartDate:        ti.StartedAt,
		EndDate:          ti.EndedAt,
		Duration:         ti.Duration,
		State:            state,
		TryNumber:        ti.TryNumber,
		MaxTries:         airflowMaxTries(ti.MaxTries),
		TaskDisplayName:  ti.TaskID,
		DagDisplayName:   ti.DagID,
		Hostname:         &hostname,
		Unixname:         &unixname,
		Pool:             pool,
		PoolSlots:        poolSlots,
		Queue:            &queue,
		PriorityWeight:   &prio,
		Operator:         strPtrOrNil(domain.OperatorClassName(ti.Operator)),
		OperatorName:     op,
		ExecutorConfig:   "{}",
		RenderedMapIndex: renderedMapIndex(ti.MapIndex),
		// Airflow returns rendered_fields as an object; the task Details tab calls
		// Object.keys on it, so it must never be null/absent. The single task
		// instance endpoint fills it from the run's spec (renderedFieldsFor);
		// the listings carry an empty object.
		RenderedFields: json.RawMessage("{}"),
		Note:           strPtrOrNil(ti.Note),
		ScheduledWhen:  ti.ScheduledAt,
		QueuedWhen:     ti.QueuedAt,
		FailureReason:  failureReasonPtr(ti.FailureReason),
	}
}

// maxFailureReasonLen bounds the reason served to clients. The stored cause can
// originate from a task's own reported error message, which is unbounded text
// from inside the pod; a run listing serves up to a thousand instances at once,
// so an unbounded field would let one pathological task bloat every response.
const maxFailureReasonLen = 1024

// failureReasonPtr renders the failure reason for the wire: nil when no cause was
// observed (never an empty string masquerading as an answer), truncated on a rune
// boundary otherwise so the response stays bounded and valid UTF-8.
func failureReasonPtr(reason string) *string {
	if reason == "" {
		return nil
	}
	bounded := taskoutcome.TruncateReason(reason, maxFailureReasonLen)
	return &bounded
}

// renderedMapIndex returns nil for an unmapped task (-1), else the index string.
func renderedMapIndex(idx int) *string {
	if idx < 0 {
		return nil
	}
	s := strconv.Itoa(idx)
	return &s
}

// airflowMaxTries is a task instance's attempt budget (retries + 1, and
// try_number + retries after a clear) as Airflow reports max_tries: the
// retries on top of the first try.
func airflowMaxTries(budget int) int {
	return max(budget-1, 0)
}

// asAirflowShowsIt is ti as Airflow reports a task the scheduler settled
// without running it (upstream_failed, skipped by a trigger rule, removed),
// one that never started (#2867): the decision time, stored as its end, as
// both start and end with no duration, and try 0 when it is the task's first
// try. The row keeps its own attempt number and a null start, which the
// attempt bookkeeping and the usage events read (ADR 0096).
func asAirflowShowsIt(ti domain.TaskInstance) domain.TaskInstance {
	switch ti.State {
	case domain.TaskStateUpstreamFailed, domain.TaskStateSkipped, domain.TaskStateRemoved:
	default:
		return ti
	}
	if ti.ScheduledAt != nil || ti.QueuedAt != nil || ti.StartedAt != nil {
		return ti // it ran (a wait stamps a start without scheduled or queued)
	}
	// Try 0 only for a first try: a row settled after a clear keeps its
	// number, so its earlier tries stay reachable and no two attempts read 0.
	if ti.TryNumber == 1 {
		ti.TryNumber = 0
	}
	if ti.StartedAt == nil && ti.EndedAt != nil {
		ti.StartedAt = ti.EndedAt
		zero := 0.0
		ti.Duration = &zero
	}
	return ti
}

// triggeredBy is Airflow's triggered_by for run (#2868). A run a
// TriggerDagRunOperator created reads operator. Any other manual run reads
// rest_api: the API does not record whether the request came from the UI or
// the CLI. An unknown type reads null.
func triggeredBy(run domain.DagRun) *string {
	var v string
	switch run.RunType {
	case "manual":
		v = "rest_api"
		if run.TriggeredByTaskID != "" {
			v = "operator"
		}
	case "scheduled":
		v = "timetable"
	case "backfill":
		v = "backfill"
	case "dataset", "asset_triggered":
		v = "asset"
	default:
		return nil
	}
	return &v
}
