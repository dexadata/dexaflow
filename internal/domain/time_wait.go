package domain

import (
	"fmt"
	"time"
)

// TaskTypeTimeWait is one of Airflow's standard time sensors compiled to a
// wait the scheduler evaluates on its own clock (ADR 0103 item 8, #2345). It
// starts no pod and runs no user code: the task sits in deferred until its
// target time passes.
const TaskTypeTimeWait TaskType = "time_wait"

// TimeWaitKind says which sensor a time_wait came from, which decides how its
// target time is computed.
type TimeWaitKind string

// The time sensors a time_wait stands for.
const (
	// TimeWaitDelta is TimeDeltaSensor: the run's data interval end plus
	// Seconds (the logical date when the run has no data interval).
	TimeWaitDelta TimeWaitKind = "delta"
	// TimeWaitFromStart is WaitSensor: the start of the wait plus Seconds.
	TimeWaitFromStart TimeWaitKind = "wait"
	// TimeWaitTimeOfDay is TimeSensor: TimeOfDay on the date the wait starts,
	// both read in the DAG's timezone.
	TimeWaitTimeOfDay TimeWaitKind = "time_of_day"
	// TimeWaitDateTime is DateTimeSensor: the literal instant At.
	TimeWaitDateTime TimeWaitKind = "datetime"
)

const (
	// DefaultTimeWaitTimeout is BaseSensorOperator's timeout (seven days).
	DefaultTimeWaitTimeout = 7 * 24 * time.Hour
	// MaxTimeWaitSeconds bounds Seconds and TimeoutSeconds (ten years), far
	// from a time.Duration overflow.
	MaxTimeWaitSeconds = 10 * 365 * 24 * 60 * 60
	timeOfDayLayout    = "15:04:05"
)

// TimeWaitSpec is what a time_wait task waits for (ADR 0103 item 8). Only the
// field its Kind reads is set.
type TimeWaitSpec struct {
	Kind TimeWaitKind `json:"kind"`
	// Seconds is the delta of TimeDeltaSensor or the time_to_wait of
	// WaitSensor.
	Seconds int64 `json:"seconds,omitempty"`
	// TimeOfDay is TimeSensor's target_time as HH:MM:SS.
	TimeOfDay string `json:"time_of_day,omitempty"`
	// Timezone is the DAG's timezone (its start_date's), in which TimeOfDay
	// and the date are read: an IANA name or a +HH:MM offset, empty for UTC.
	Timezone string `json:"timezone,omitempty"`
	// At is DateTimeSensor's target_time in RFC 3339.
	At string `json:"at,omitempty"`
	// TimeoutSeconds is the sensor's timeout; absent takes the default.
	TimeoutSeconds *int64 `json:"timeout_seconds,omitempty"`
	// NoTimeout marks a sensor that waits with no timeout: a deferrable
	// TimeSensor or DateTimeSensor defers without one in Airflow.
	NoTimeout bool `json:"no_timeout,omitempty"`
	// SoftFail skips the task instead of failing it on a timeout.
	SoftFail bool `json:"soft_fail,omitempty"`
}

// Target is the instant the wait ends. start is when the wait starts, base
// the run's data interval end (or its logical date).
func (w *TimeWaitSpec) Target(start, base time.Time) (time.Time, error) {
	seconds := time.Duration(max(min(w.Seconds, MaxTimeWaitSeconds), -MaxTimeWaitSeconds)) * time.Second
	switch w.Kind {
	case TimeWaitDelta:
		return base.Add(seconds), nil
	case TimeWaitFromStart:
		return start.Add(seconds), nil
	case TimeWaitTimeOfDay:
		tod, err := time.Parse(timeOfDayLayout, w.TimeOfDay)
		if err != nil {
			return time.Time{}, fmt.Errorf("time_of_day %q: %w", w.TimeOfDay, err)
		}
		loc, err := ScheduleLocation(w.Timezone)
		if err != nil {
			return time.Time{}, fmt.Errorf("timezone %q: %w", w.Timezone, err)
		}
		day := start.In(loc)
		wall := time.Date(day.Year(), day.Month(), day.Day(), tod.Hour(), tod.Minute(), tod.Second(), 0, time.UTC)
		return wallClockFold0(wall, loc), nil
	case TimeWaitDateTime:
		at, err := time.Parse(time.RFC3339, w.At)
		if err != nil {
			return time.Time{}, fmt.Errorf("at %q: %w", w.At, err)
		}
		return at, nil
	}
	return time.Time{}, fmt.Errorf("unknown time_wait kind %q", w.Kind)
}

// wallClockFold0 reads wall (a wall clock carried in UTC) in loc the way
// Python does with fold=0, which is how Airflow builds TimeSensor's target: a
// time that happens twice is its first occurrence, and a time skipped by a
// daylight saving change takes the offset in effect before the change, which
// moves it forward. time.Date leaves both cases unspecified.
func wallClockFold0(wall time.Time, loc *time.Location) time.Time {
	offsetAt := func(t time.Time) time.Duration {
		_, off := t.In(loc).Zone()
		return time.Duration(off) * time.Second
	}
	before := offsetAt(wall.Add(-24 * time.Hour))
	if t := wall.Add(-before); offsetAt(t) == before {
		return t.In(loc)
	}
	after := offsetAt(wall.Add(24 * time.Hour))
	if t := wall.Add(-after); offsetAt(t) == after {
		return t.In(loc)
	}
	return wall.Add(-before).In(loc)
}

// Timeout is how far past the start of the wait its target may lie. WaitSensor
// and a deferrable TimeSensor or DateTimeSensor have none, as in Airflow. A
// timeout of zero ends any wait whose target is still ahead, as the sensor's
// first poke would.
func (w *TimeWaitSpec) Timeout() (time.Duration, bool) {
	if w.Kind == TimeWaitFromStart || w.NoTimeout {
		return 0, false
	}
	if w.TimeoutSeconds == nil {
		return DefaultTimeWaitTimeout, true
	}
	return time.Duration(max(min(*w.TimeoutSeconds, MaxTimeWaitSeconds), 0)) * time.Second, true
}

// validateTimeWaits checks each time_wait task: a known kind with the field
// that kind reads, well formed, and durations within ten years.
func (d *DAGSpec) validateTimeWaits() error {
	for _, t := range d.Tasks {
		if t.Type != TaskTypeTimeWait {
			if t.TimeWait != nil {
				return fmt.Errorf("task %q has time_wait but type %q; only a time_wait task waits on the clock", t.TaskID, t.Type)
			}
			continue
		}
		if t.TimeWait == nil {
			return fmt.Errorf("time_wait task %q has no time_wait", t.TaskID)
		}
		if err := t.TimeWait.validate(); err != nil {
			return fmt.Errorf("time_wait task %q: %w", t.TaskID, err)
		}
	}
	return nil
}

func (w *TimeWaitSpec) validate() error {
	if t := w.TimeoutSeconds; t != nil && (*t < 0 || *t > MaxTimeWaitSeconds) {
		return fmt.Errorf("timeout must be between 0 and ten years (%d seconds)", MaxTimeWaitSeconds)
	}
	if w.Seconds > MaxTimeWaitSeconds || w.Seconds < -MaxTimeWaitSeconds {
		return fmt.Errorf("the wait must be at most ten years (%d seconds)", MaxTimeWaitSeconds)
	}
	switch w.Kind {
	case TimeWaitDelta:
	case TimeWaitFromStart:
		if w.Seconds < 0 {
			return fmt.Errorf("time_to_wait must not be negative")
		}
	case TimeWaitTimeOfDay, TimeWaitDateTime:
		if _, err := w.Target(time.Time{}, time.Time{}); err != nil {
			return err
		}
	default:
		return fmt.Errorf("unknown kind %q", w.Kind)
	}
	return nil
}
