package api

import (
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
)

// unscheduledDescription is how Airflow describes a DAG with no schedule. It is
// the timetable_description, never the summary: the SPA's trigger dialog reads
// a non-null timetable_summary as "this DAG is scheduled" and then offers a
// data interval it does not have (#2757).
const unscheduledDescription = "Never, external triggers only"

// dagResponseDTO is the Airflow 3.3 DAGResponse: every field it requires, in
// one place, so the public DAG routes, the UI list and the details route all
// report the same DAG the same way (#2756). The route shapes embed it and add
// their own fields; an outer field of the same name wins.
type dagResponseDTO struct {
	DagID                       string      `json:"dag_id"`
	DagDisplayName              string      `json:"dag_display_name"`
	IsPaused                    bool        `json:"is_paused"`
	SchedulingState             string      `json:"scheduling_state"`
	IsStale                     bool        `json:"is_stale"`
	LastParsedTime              *string     `json:"last_parsed_time"`
	LastParseDuration           *float64    `json:"last_parse_duration"`
	LastExpired                 *string     `json:"last_expired"`
	BundleName                  *string     `json:"bundle_name"`
	BundleVersion               *string     `json:"bundle_version"`
	RelativeFileloc             *string     `json:"relative_fileloc"`
	Fileloc                     string      `json:"fileloc"`
	Description                 *string     `json:"description"`
	TimetableSummary            *string     `json:"timetable_summary"`
	TimetableDescription        *string     `json:"timetable_description"`
	TimetablePartitioned        bool        `json:"timetable_partitioned"`
	TimetablePeriodic           bool        `json:"timetable_periodic"`
	Tags                        []dagTagDTO `json:"tags"`
	MaxActiveTasks              *int        `json:"max_active_tasks"`
	MaxActiveRuns               *int        `json:"max_active_runs"`
	MaxConsecutiveFailedDagRuns int         `json:"max_consecutive_failed_dag_runs"`
	HasTaskConcurrencyLimits    bool        `json:"has_task_concurrency_limits"`
	HasImportErrors             bool        `json:"has_import_errors"`
	NextDagrunLogicalDate       *string     `json:"next_dagrun_logical_date"`
	NextDagrunDataIntervalStart *string     `json:"next_dagrun_data_interval_start"`
	NextDagrunDataIntervalEnd   *string     `json:"next_dagrun_data_interval_end"`
	NextDagrunRunAfter          *string     `json:"next_dagrun_run_after"`
	AllowedRunTypes             []string    `json:"allowed_run_types"`
	Owners                      []string    `json:"owners"`
	IsBackfillable              bool        `json:"is_backfillable"`
	FileToken                   string      `json:"file_token"`
}

// toDagResponse maps a DAG onto the shared DAGResponse fields. now is the
// instant the next run is computed from.
func toDagResponse(d domain.DAG, now time.Time) dagResponseDTO {
	tags := make([]dagTagDTO, 0, len(d.Tags))
	for _, t := range d.Tags {
		tags = append(tags, dagTagDTO{Name: t, DagID: d.DagID, DagDisplayName: d.DagID})
	}
	// A DAG always has an owner in the UI: Airflow's default when the spec
	// declares none, so no route shows a blank owner.
	owner := d.Owner
	if owner == "" {
		owner = "airflow"
	}
	maxRuns := d.MaxActiveRuns
	bundle := dagBundleName
	fileloc := d.DagID + "/dag.py"
	var version *string
	if d.CurrentVersion != "" {
		// Paired with the run's bundle_version by the SPA's clear dialog, which
		// offers "Run with latest bundle version" only when the two differ.
		v := d.CurrentVersion
		version = &v
	}
	next := rfc3339Ptr(nextDagRun(d, now))
	return dagResponseDTO{
		DagID:                       d.DagID,
		DagDisplayName:              d.DagID,
		IsPaused:                    d.IsPaused,
		SchedulingState:             schedulingStateOf(d.IsPaused),
		IsStale:                     !d.IsActive,
		LastParsedTime:              rfc3339Ptr(d.LastParsedTime),
		BundleName:                  &bundle,
		BundleVersion:               version,
		RelativeFileloc:             &fileloc,
		Fileloc:                     fileloc,
		Description:                 strPtrOrNil(d.Description),
		TimetableSummary:            timetableSummary(d.Schedule),
		TimetableDescription:        timetableDescriptionOf(d.Schedule),
		TimetablePeriodic:           isPeriodic(d.Schedule),
		Tags:                        tags,
		MaxActiveTasks:              maxActiveTasksOf(d),
		MaxActiveRuns:               &maxRuns,
		NextDagrunLogicalDate:       next,
		NextDagrunDataIntervalStart: next,
		NextDagrunDataIntervalEnd:   next,
		NextDagrunRunAfter:          next,
		AllowedRunTypes:             []string{"manual", "scheduled"},
		Owners:                      []string{owner},
		FileToken:                   synthID(d.DagID, "fileloc"),
	}
}

// timetableSummary is the DAG's raw schedule, or null when it has none.
func timetableSummary(schedule *string) *string {
	if schedule == nil || *schedule == "" {
		return nil
	}
	s := *schedule
	return &s
}

// timetableDescriptionOf is the human phrase for a schedule, with Airflow's
// phrasing for an unscheduled DAG.
func timetableDescriptionOf(schedule *string) *string {
	if d := timetableDescription(schedule); d != nil {
		return d
	}
	s := unscheduledDescription
	return &s
}

// isPeriodic reports whether the schedule repeats on a cron: false for an
// unscheduled DAG, @once and @continuous, as Airflow's timetable_periodic.
func isPeriodic(schedule *string) bool {
	if schedule == nil {
		return false
	}
	return !domain.IsCronlessSchedule(*schedule)
}

// nextDagRun is the DAG's next schedule slot at or after now, and never before
// its start_date: the instant a scheduled run of it is due. It is nil for a
// DAG without a repeating cron schedule. Dexaflow's scheduled data intervals
// are zero width at the logical date, so the same instant is the logical date,
// both interval bounds and run_after. It is computed from the schedule rather
// than read from the scheduler's next_run_at, which is capped at a short
// horizon and is not the real next slot.
func nextDagRun(d domain.DAG, now time.Time) *time.Time {
	if !isPeriodic(d.Schedule) {
		return nil
	}
	sched, err := domain.ParseCronIn(*d.Schedule, d.ScheduleTZ)
	if err != nil {
		return nil
	}
	// Next is strictly after its argument; step back a nanosecond so a slot
	// exactly at now or at start_date counts.
	from := now.Add(-time.Nanosecond)
	if d.StartDate != nil && d.StartDate.After(now) {
		from = d.StartDate.Add(-time.Nanosecond)
	}
	next := sched.Next(from)
	if next.IsZero() {
		return nil
	}
	next = next.UTC()
	return &next
}

// Airflow 3.4 scheduling states. A Dexaflow DAG reads paused or active. A
// request to drain it pauses it, since a Dexaflow pause already lets the
// running runs finish; it never reads draining, and a pause cannot hold the
// tasks of its running runs the way an Airflow paused DAG does.
const (
	schedulingActive   = "active"
	schedulingPaused   = "paused"
	schedulingDraining = "draining"
)

// schedulingStateOf is the Airflow 3.4 scheduling_state of a DAG.
func schedulingStateOf(paused bool) string {
	if paused {
		return schedulingPaused
	}
	return schedulingActive
}
