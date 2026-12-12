package domain

import (
	"strings"
	"testing"
	"time"
)

// Each time sensor's target is computed the way its Airflow class computes it
// (ADR 0103 item 8, #2345).
func TestTimeWaitTarget(t *testing.T) {
	start := time.Date(2026, 3, 10, 14, 30, 0, 0, time.UTC)
	base := time.Date(2026, 3, 10, 0, 0, 0, 0, time.UTC)
	cases := []struct {
		name string
		spec TimeWaitSpec
		want time.Time
	}{
		{"delta counts from the data interval end", TimeWaitSpec{Kind: TimeWaitDelta, Seconds: 3600},
			time.Date(2026, 3, 10, 1, 0, 0, 0, time.UTC)},
		{"wait counts from the start of the wait", TimeWaitSpec{Kind: TimeWaitFromStart, Seconds: 90},
			time.Date(2026, 3, 10, 14, 31, 30, 0, time.UTC)},
		{"datetime is that instant", TimeWaitSpec{Kind: TimeWaitDateTime, At: "2026-03-11T05:00:00Z"},
			time.Date(2026, 3, 11, 5, 0, 0, 0, time.UTC)},
		{"time of day is today in the DAG's timezone", TimeWaitSpec{Kind: TimeWaitTimeOfDay, TimeOfDay: "09:15:00", Timezone: "America/Sao_Paulo"},
			time.Date(2026, 3, 10, 12, 15, 0, 0, time.UTC)},
		{"time of day takes the local date, not the UTC one", TimeWaitSpec{Kind: TimeWaitTimeOfDay, TimeOfDay: "23:00:00", Timezone: "Asia/Tokyo"},
			time.Date(2026, 3, 10, 14, 0, 0, 0, time.UTC)},
		{"time of day with a fixed offset", TimeWaitSpec{Kind: TimeWaitTimeOfDay, TimeOfDay: "09:00:00", Timezone: "+05:30"},
			time.Date(2026, 3, 10, 3, 30, 0, 0, time.UTC)},
		{"time of day without a zone is UTC", TimeWaitSpec{Kind: TimeWaitTimeOfDay, TimeOfDay: "09:00:00"},
			time.Date(2026, 3, 10, 9, 0, 0, 0, time.UTC)},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := c.spec.Target(start, base)
			if err != nil {
				t.Fatalf("Target: %v", err)
			}
			if !got.Equal(c.want) {
				t.Errorf("target = %s, want %s", got.UTC(), c.want)
			}
		})
	}
}

// TimeSensor across a daylight saving change: a time of day after the
// change is read in the offset of that day.
func TestTimeWaitTimeOfDayAcrossDST(t *testing.T) {
	spec := TimeWaitSpec{Kind: TimeWaitTimeOfDay, TimeOfDay: "06:00:00", Timezone: "America/New_York"}
	before, _ := spec.Target(time.Date(2026, 3, 7, 12, 0, 0, 0, time.UTC), time.Time{})
	after, _ := spec.Target(time.Date(2026, 3, 9, 12, 0, 0, 0, time.UTC), time.Time{})
	if want := time.Date(2026, 3, 7, 11, 0, 0, 0, time.UTC); !before.Equal(want) {
		t.Errorf("before the change: %s, want %s (EST)", before.UTC(), want)
	}
	if want := time.Date(2026, 3, 9, 10, 0, 0, 0, time.UTC); !after.Equal(want) {
		t.Errorf("after the change: %s, want %s (EDT)", after.UTC(), want)
	}
	// 02:30 does not exist on 2026-03-08 in New York, and 01:30 happens twice
	// on 2026-11-01. Python reads a wall clock with fold=0, the offset in
	// effect before the change: the gap moves forward to 03:30 EDT, and the
	// repeated hour is its first occurrence (EDT).
	gap := TimeWaitSpec{Kind: TimeWaitTimeOfDay, TimeOfDay: "02:30:00", Timezone: "America/New_York"}
	got, _ := gap.Target(time.Date(2026, 3, 8, 12, 0, 0, 0, time.UTC), time.Time{})
	if want := time.Date(2026, 3, 8, 7, 30, 0, 0, time.UTC); !got.Equal(want) {
		t.Errorf("a time in the gap resolved to %s, want %s", got.UTC(), want)
	}
	twice := TimeWaitSpec{Kind: TimeWaitTimeOfDay, TimeOfDay: "01:30:00", Timezone: "America/New_York"}
	got, _ = twice.Target(time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC), time.Time{})
	if want := time.Date(2026, 11, 1, 5, 30, 0, 0, time.UTC); !got.Equal(want) {
		t.Errorf("a repeated time resolved to %s, want %s", got.UTC(), want)
	}
}

// A sensor's timeout fails the wait when the target lies beyond it, counted
// from the start of the wait; WaitSensor has no timeout, as in Airflow.
func TestTimeWaitTimeout(t *testing.T) {
	if d, ok := (&TimeWaitSpec{Kind: TimeWaitDelta}).Timeout(); !ok || d != DefaultTimeWaitTimeout {
		t.Errorf("default timeout = %s %v, want %s", d, ok, DefaultTimeWaitTimeout)
	}
	sixty, zero := int64(60), int64(0)
	if d, ok := (&TimeWaitSpec{Kind: TimeWaitDateTime, TimeoutSeconds: &sixty}).Timeout(); !ok || d != time.Minute {
		t.Errorf("timeout = %s %v, want 1m", d, ok)
	}
	if d, ok := (&TimeWaitSpec{Kind: TimeWaitDelta, TimeoutSeconds: &zero}).Timeout(); !ok || d != 0 {
		t.Errorf("timeout=0 = %s %v, want a zero timeout, not the default", d, ok)
	}
	if _, ok := (&TimeWaitSpec{Kind: TimeWaitFromStart, Seconds: 10, TimeoutSeconds: &sixty}).Timeout(); ok {
		t.Error("WaitSensor must have no timeout")
	}
	if _, ok := (&TimeWaitSpec{Kind: TimeWaitDateTime, NoTimeout: true, TimeoutSeconds: &sixty}).Timeout(); ok {
		t.Error("a deferrable DateTimeSensor must have no timeout")
	}
}

func TestValidateTimeWaits(t *testing.T) {
	ok := []TimeWaitSpec{
		{Kind: TimeWaitDelta, Seconds: 0},
		{Kind: TimeWaitDelta, Seconds: -60},
		{Kind: TimeWaitFromStart, Seconds: 5},
		{Kind: TimeWaitTimeOfDay, TimeOfDay: "00:00:00"},
		{Kind: TimeWaitDateTime, At: "2026-01-01T00:00:00+03:00"},
	}
	for _, w := range ok {
		d := DAGSpec{DagID: "d", Tasks: []TaskSpec{{TaskID: "w", Type: TaskTypeTimeWait, TimeWait: &w}}}
		if err := d.validateTimeWaits(); err != nil {
			t.Errorf("%+v: %v", w, err)
		}
	}
	negative := int64(-1)
	bad := map[string]TaskSpec{
		"no spec":              {TaskID: "w", Type: TaskTypeTimeWait},
		"unknown kind":         {TaskID: "w", Type: TaskTypeTimeWait, TimeWait: &TimeWaitSpec{Kind: "soon"}},
		"bad time of day":      {TaskID: "w", Type: TaskTypeTimeWait, TimeWait: &TimeWaitSpec{Kind: TimeWaitTimeOfDay, TimeOfDay: "25:00:00"}},
		"bad datetime":         {TaskID: "w", Type: TaskTypeTimeWait, TimeWait: &TimeWaitSpec{Kind: TimeWaitDateTime, At: "tomorrow"}},
		"negative wait":        {TaskID: "w", Type: TaskTypeTimeWait, TimeWait: &TimeWaitSpec{Kind: TimeWaitFromStart, Seconds: -1}},
		"ten years and more":   {TaskID: "w", Type: TaskTypeTimeWait, TimeWait: &TimeWaitSpec{Kind: TimeWaitDelta, Seconds: MaxTimeWaitSeconds + 1}},
		"negative timeout":     {TaskID: "w", Type: TaskTypeTimeWait, TimeWait: &TimeWaitSpec{Kind: TimeWaitDelta, TimeoutSeconds: &negative}},
		"unknown timezone":     {TaskID: "w", Type: TaskTypeTimeWait, TimeWait: &TimeWaitSpec{Kind: TimeWaitTimeOfDay, TimeOfDay: "01:00:00", Timezone: "Mars/Olympus"}},
		"spec on another type": {TaskID: "w", Type: TaskTypePython, TimeWait: &TimeWaitSpec{Kind: TimeWaitDelta}},
	}
	for name, task := range bad {
		d := DAGSpec{DagID: "d", Tasks: []TaskSpec{task}}
		err := d.validateTimeWaits()
		if err == nil || !strings.Contains(err.Error(), `"w"`) {
			t.Errorf("%s: want an error naming the task, got %v", name, err)
		}
	}
}
