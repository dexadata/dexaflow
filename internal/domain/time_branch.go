package domain

import (
	"fmt"
	"slices"
	"time"
)

// TaskTypeTimeBranch is Airflow's BranchDateTimeOperator or
// BranchDayOfWeekOperator, evaluated by the scheduler with no pod and no user
// code (#2349), as a latest_only task is: it succeeds at once with a branch
// decision that follows FollowIfTrue or FollowIfFalse, and the branch filter
// skips its other direct children (ADR 0064).
const TaskTypeTimeBranch TaskType = "time_branch"

// TimeBranchKind says which operator a time_branch came from.
type TimeBranchKind string

// The operators a time_branch stands for.
const (
	// TimeBranchDateTime is BranchDateTimeOperator: true while the reference
	// instant lies between the lower and upper bounds, both included.
	TimeBranchDateTime TimeBranchKind = "datetime"
	// TimeBranchDayOfWeek is BranchDayOfWeekOperator: true when the reference
	// instant falls on one of WeekDays.
	TimeBranchDayOfWeek TimeBranchKind = "day_of_week"
)

// maxTimeBranchFollows bounds each follow list, far above any real DAG.
const maxTimeBranchFollows = 1000

// TimeBranchSpec is what a time_branch task decides on (#2349). The compiler
// writes the operator's arguments as literals: task group ids in the follow
// lists are already expanded to the group's root tasks, and a datetime bound
// is an instant in RFC 3339.
type TimeBranchSpec struct {
	Kind TimeBranchKind `json:"kind"`
	// FollowIfTrue and FollowIfFalse are follow_task_ids_if_true and
	// follow_task_ids_if_false.
	FollowIfTrue  []string `json:"follow_if_true"`
	FollowIfFalse []string `json:"follow_if_false"`
	// LowerTime and UpperTime are target_lower and target_upper given as a
	// datetime.time, as HH:MM:SS with an optional fraction. Each is read on the
	// UTC date of the reference instant, in Timezone; an upper bound earlier
	// than the lower one is on the next day, as in Airflow.
	LowerTime string `json:"lower_time,omitempty"`
	UpperTime string `json:"upper_time,omitempty"`
	// LowerAt and UpperAt are target_lower and target_upper given as a
	// datetime, in RFC 3339. Airflow cannot compare a datetime bound with a
	// time one, so a spec sets the *Time pair or the *At pair, not both.
	LowerAt string `json:"lower_at,omitempty"`
	UpperAt string `json:"upper_at,omitempty"`
	// WeekDays is week_day as ISO weekdays, Monday 1 to Sunday 7.
	WeekDays []int `json:"week_days,omitempty"`
	// UseLogicalDate is use_task_logical_date: decide on the run's logical
	// date (its run_after when it has none) instead of the current time.
	UseLogicalDate bool `json:"use_logical_date,omitempty"`
	// Timezone is the DAG's timezone (its start_date's), an IANA name or a
	// +HH:MM offset, empty for UTC. It places a time bound, and the weekday of
	// the current time; Airflow reads a logical date's weekday in UTC.
	Timezone string `json:"timezone,omitempty"`
}

// Follow returns the task ids the branch follows at the reference instant
// ref.
func (b *TimeBranchSpec) Follow(ref time.Time) ([]string, error) {
	ok, err := b.holds(ref)
	if err != nil {
		return nil, err
	}
	if ok {
		return b.FollowIfTrue, nil
	}
	return b.FollowIfFalse, nil
}

func (b *TimeBranchSpec) holds(ref time.Time) (bool, error) {
	loc, err := ScheduleLocation(b.Timezone)
	if err != nil {
		return false, fmt.Errorf("timezone %q: %w", b.Timezone, err)
	}
	switch b.Kind {
	case TimeBranchDayOfWeek:
		day := ref.UTC()
		if !b.UseLogicalDate {
			day = ref.In(loc)
		}
		return slices.Contains(b.WeekDays, isoWeekday(day)), nil
	case TimeBranchDateTime:
		lower, upper, err := b.bounds(ref, loc)
		if err != nil {
			return false, err
		}
		if upper != nil && upper.Before(ref) {
			return false, nil
		}
		if lower != nil && lower.After(ref) {
			return false, nil
		}
		return true, nil
	}
	return false, fmt.Errorf("unknown time_branch kind %q", b.Kind)
}

// bounds is target_times_as_dates of the standard provider followed by its
// reading of each bound in the DAG's timezone. A bound that is not set is nil.
func (b *TimeBranchSpec) bounds(ref time.Time, loc *time.Location) (lower, upper *time.Time, err error) {
	if b.LowerAt != "" || b.UpperAt != "" {
		if lower, err = parseOptionalInstant("lower_at", b.LowerAt); err != nil {
			return nil, nil, err
		}
		upper, err = parseOptionalInstant("upper_at", b.UpperAt)
		return lower, upper, err
	}
	day := ref.UTC()
	lowerWall, lowerSet, err := wallClockOn(day, "lower_time", b.LowerTime)
	if err != nil {
		return nil, nil, err
	}
	upperWall, upperSet, err := wallClockOn(day, "upper_time", b.UpperTime)
	if err != nil {
		return nil, nil, err
	}
	if lowerSet && upperSet && upperWall.Before(lowerWall) {
		upperWall = upperWall.AddDate(0, 0, 1)
	}
	if lowerSet {
		t := wallClockFold1(lowerWall, loc)
		lower = &t
	}
	if upperSet {
		t := wallClockFold1(upperWall, loc)
		upper = &t
	}
	return lower, upper, nil
}

// wallClockOn is the time of day value (HH:MM:SS with an optional fraction)
// on day's date, as a wall clock carried in UTC. set is false for an empty
// value.
func wallClockOn(day time.Time, name, value string) (wall time.Time, set bool, err error) {
	if value == "" {
		return time.Time{}, false, nil
	}
	tod, perr := time.Parse(timeOfDayLayout, value)
	if perr != nil {
		return time.Time{}, false, fmt.Errorf("%s %q: %w", name, value, perr)
	}
	return time.Date(day.Year(), day.Month(), day.Day(), tod.Hour(), tod.Minute(), tod.Second(), tod.Nanosecond(), time.UTC), true, nil
}

// wallClockFold1 reads wall (a wall clock carried in UTC) in loc the way
// Airflow's make_aware does, with fold=1 under pendulum: a time that happens
// twice is its second occurrence, and a time skipped by a daylight saving
// change takes the offset in effect before the change, which moves it
// forward. TimeSensor builds its target another way, so time_wait reads fold=0
// (wallClockFold0).
func wallClockFold1(wall time.Time, loc *time.Location) time.Time {
	offsetAt := func(t time.Time) time.Duration {
		_, off := t.In(loc).Zone()
		return time.Duration(off) * time.Second
	}
	after := offsetAt(wall.Add(24 * time.Hour))
	if t := wall.Add(-after); offsetAt(t) == after {
		return t.In(loc)
	}
	before := offsetAt(wall.Add(-24 * time.Hour))
	if t := wall.Add(-before); offsetAt(t) == before {
		return t.In(loc)
	}
	return wall.Add(-before).In(loc)
}

// parseOptionalInstant parses an RFC 3339 bound; an empty one is not set,
// which the caller reads as an open bound.
func parseOptionalInstant(name, value string) (*time.Time, error) {
	if value == "" {
		return nil, nil //nolint:nilnil // an empty bound is open, which nil means
	}
	t, err := time.Parse(time.RFC3339Nano, value)
	if err != nil {
		return nil, fmt.Errorf("%s %q: %w", name, value, err)
	}
	return &t, nil
}

// isoWeekday is Python's isoweekday: Monday 1 to Sunday 7.
func isoWeekday(t time.Time) int {
	if d := t.Weekday(); d != time.Sunday {
		return int(d)
	}
	return 7
}

// validateTimeBranches checks each time_branch task: a known kind with the
// fields that kind reads, well formed, following only tasks of the DAG.
func (d *DAGSpec) validateTimeBranches() error {
	var ids map[string]bool
	for _, t := range d.Tasks {
		if t.Type != TaskTypeTimeBranch {
			if t.TimeBranch != nil {
				return fmt.Errorf("task %q has time_branch but type %q; only a time_branch task branches on the clock", t.TaskID, t.Type)
			}
			continue
		}
		if t.TimeBranch == nil {
			return fmt.Errorf("time_branch task %q has no time_branch", t.TaskID)
		}
		if t.Branch != nil {
			return fmt.Errorf("time_branch task %q also has branch; its decision is the scheduler's", t.TaskID)
		}
		if ids == nil {
			ids = make(map[string]bool, len(d.Tasks))
			for _, other := range d.Tasks {
				ids[other.TaskID] = true
			}
		}
		if err := t.TimeBranch.validate(ids); err != nil {
			return fmt.Errorf("time_branch task %q: %w", t.TaskID, err)
		}
	}
	return nil
}

func (b *TimeBranchSpec) validate(ids map[string]bool) error {
	if err := b.validateFollows(ids); err != nil {
		return err
	}
	if _, err := ScheduleLocation(b.Timezone); err != nil {
		return fmt.Errorf("timezone %q: %w", b.Timezone, err)
	}
	switch b.Kind {
	case TimeBranchDayOfWeek:
		return b.validateDayOfWeek()
	case TimeBranchDateTime:
		return b.validateDateTime()
	}
	return fmt.Errorf("unknown kind %q", b.Kind)
}

func (b *TimeBranchSpec) validateFollows(ids map[string]bool) error {
	for _, list := range []struct {
		name   string
		follow []string
	}{{"follow_if_true", b.FollowIfTrue}, {"follow_if_false", b.FollowIfFalse}} {
		if len(list.follow) > maxTimeBranchFollows {
			return fmt.Errorf("%s lists more than %d tasks", list.name, maxTimeBranchFollows)
		}
		for _, id := range list.follow {
			if !ids[id] {
				return fmt.Errorf("%s names %q, which is not a task of the DAG", list.name, id)
			}
		}
	}
	return nil
}

func (b *TimeBranchSpec) validateDayOfWeek() error {
	if b.LowerTime != "" || b.UpperTime != "" || b.LowerAt != "" || b.UpperAt != "" {
		return fmt.Errorf("a day_of_week branch takes no time bounds")
	}
	if len(b.WeekDays) == 0 {
		return fmt.Errorf("week_days is empty")
	}
	for _, d := range b.WeekDays {
		if d < 1 || d > 7 {
			return fmt.Errorf("week day %d is not an ISO weekday (1 to 7)", d)
		}
	}
	return nil
}

func (b *TimeBranchSpec) validateDateTime() error {
	if len(b.WeekDays) != 0 {
		return fmt.Errorf("a datetime branch takes no week_days")
	}
	times := b.LowerTime != "" || b.UpperTime != ""
	instants := b.LowerAt != "" || b.UpperAt != ""
	if times && instants {
		return fmt.Errorf("a bound given as a time cannot be compared with one given as a datetime")
	}
	if !times && !instants {
		return fmt.Errorf("at least one of the lower and upper bounds must be set")
	}
	_, _, err := b.bounds(time.Time{}, time.UTC)
	return err
}
