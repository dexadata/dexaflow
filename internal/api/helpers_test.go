package api

import (
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
)

func TestAtoiOr(t *testing.T) {
	cases := []struct {
		raw string
		def int
		out int
	}{
		{"", 5, 5},     // empty -> default
		{"42", 5, 42},  // valid
		{"nope", 5, 5}, // garbage -> default
		{"-3", 5, -3},  // negative parses (clamping is clampLimit's job)
		{"0", 9, 0},    // zero parses
	}
	for _, c := range cases {
		if got := atoiOr(c.raw, c.def); got != c.out {
			t.Errorf("atoiOr(%q, %d) = %d, want %d", c.raw, c.def, got, c.out)
		}
	}
}

func TestClampLimit(t *testing.T) {
	cases := []struct {
		raw              string
		def, upper, want int
	}{
		{"", 50, 100, 50},     // empty -> default
		{"10", 50, 100, 10},   // within range
		{"500", 50, 100, 100}, // above upper -> clamped
		{"0", 50, 100, 50},    // non-positive -> default
		{"-7", 50, 100, 50},   // negative -> default
		{"junk", 50, 100, 50}, // garbage -> default
	}
	for _, c := range cases {
		if got := clampLimit(c.raw, c.def, c.upper); got != c.want {
			t.Errorf("clampLimit(%q, %d, %d) = %d, want %d", c.raw, c.def, c.upper, got, c.want)
		}
	}
}

func TestNonZeroTime(t *testing.T) {
	if nonZeroTime(time.Time{}) != nil {
		t.Error("the zero time should map to nil")
	}
	now := time.Now()
	if p := nonZeroTime(now); p == nil || !p.Equal(now) {
		t.Errorf("a non-zero time should map to itself, got %v", p)
	}
}

func TestStrSafe(t *testing.T) {
	if strSafe("", "fallback") != "fallback" {
		t.Error("empty -> fallback")
	}
	if strSafe("value", "fallback") != "value" {
		t.Error("non-empty -> value")
	}
}

func TestRFC3339Ptr(t *testing.T) {
	if rfc3339Ptr(nil) != nil {
		t.Error("nil time -> nil string")
	}
	tm := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	if p := rfc3339Ptr(&tm); p == nil || *p != "2026-01-02T03:04:05Z" {
		t.Errorf("rfc3339Ptr = %v, want 2026-01-02T03:04:05Z", p)
	}
}

func TestOperatorName(t *testing.T) {
	cases := []struct {
		task domain.TaskSpec
		want string
	}{
		{domain.TaskSpec{Type: domain.TaskTypePython}, "PythonOperator"},
		{domain.TaskSpec{Type: domain.TaskTypeBash}, "BashOperator"},
		{domain.TaskSpec{Type: domain.TaskTypeExternalWait}, "ExternalTaskSensor"},
		{domain.TaskSpec{Type: domain.TaskTypeLatestOnly}, "LatestOnlyOperator"},
		// #2344: the marker is a bash task the UI names by its Airflow class.
		{domain.TaskSpec{Type: domain.TaskTypeBash, ExternalTaskMarker: &domain.ExternalTaskMarkerSpec{ExternalDagID: "d", ExternalTaskID: "t"}}, "ExternalTaskMarker"},
		{domain.TaskSpec{Type: domain.TaskType("custom")}, "custom"}, // unknown -> passthrough
		// #2847: a captured provider operator shows its own short class.
		{domain.TaskSpec{Type: domain.TaskTypeAirflowOperator, OperatorClass: "airflow.providers.google.cloud.operators.bigquery.BigQueryInsertJobOperator"}, "BigQueryInsertJobOperator"},
		{domain.TaskSpec{Type: domain.TaskTypeAirflowOperator, OperatorClass: "MyOperator"}, "MyOperator"},
		{domain.TaskSpec{Type: domain.TaskTypeTriggerDagRun}, "TriggerDagRunOperator"},
		// ADR 0064 D5: the task details panel names the branch operator, as Airflow does.
		{domain.TaskSpec{Type: domain.TaskTypePython, Branch: &domain.BranchSpec{Kind: domain.BranchKindBranch}}, "BranchPythonOperator"},
		{domain.TaskSpec{Type: domain.TaskTypePython, Branch: &domain.BranchSpec{Kind: domain.BranchKindShortCircuit}}, "ShortCircuitOperator"},
	}
	for _, tc := range cases {
		if got := operatorName(tc.task); got != tc.want {
			t.Errorf("operatorName(%+v) = %q, want %q", tc.task, got, tc.want)
		}
		if tc.task.Type == domain.TaskTypeLatestOnly {
			ref := classRef(tc.task)
			if ref.ClassName != tc.want || ref.ModulePath == nil || *ref.ModulePath != "airflow.providers.standard.operators.latest_only" {
				t.Errorf("classRef(%+v) = %v %q, want %q in the standard latest_only module", tc.task, ref.ModulePath, ref.ClassName, tc.want)
			}
		}
		if tc.task.ExternalTaskMarker != nil {
			ref := classRef(tc.task)
			if ref.ClassName != tc.want || ref.ModulePath == nil || *ref.ModulePath != "airflow.providers.standard.sensors.external_task" {
				t.Errorf("classRef(%+v) = %v %q, want %q in the external_task module", tc.task, ref.ModulePath, ref.ClassName, tc.want)
			}
		}
		if tc.task.Type == domain.TaskTypePython {
			ref := classRef(tc.task)
			if ref.ClassName != tc.want || ref.ModulePath == nil || *ref.ModulePath != "airflow.providers.standard.operators.python" {
				t.Errorf("classRef(%+v) = %v %q, want %q in the standard python module", tc.task, ref.ModulePath, ref.ClassName, tc.want)
			}
		}
	}
}

// A time_wait names the time sensor it was compiled from, in its standard
// provider module (#2345).
func TestTimeWaitNamesItsSensor(t *testing.T) {
	cases := map[domain.TimeWaitKind][2]string{
		domain.TimeWaitDelta:     {"airflow.providers.standard.sensors.time_delta", "TimeDeltaSensor"},
		domain.TimeWaitFromStart: {"airflow.providers.standard.sensors.time_delta", "WaitSensor"},
		domain.TimeWaitTimeOfDay: {"airflow.providers.standard.sensors.time", "TimeSensor"},
		domain.TimeWaitDateTime:  {"airflow.providers.standard.sensors.date_time", "DateTimeSensor"},
	}
	for kind, want := range cases {
		task := domain.TaskSpec{Type: domain.TaskTypeTimeWait, TimeWait: &domain.TimeWaitSpec{Kind: kind}}
		if got := operatorName(task); got != want[1] {
			t.Errorf("%s: operatorName = %q, want %q", kind, got, want[1])
		}
		ref := classRef(task)
		if ref.ClassName != want[1] || ref.ModulePath == nil || *ref.ModulePath != want[0] {
			t.Errorf("%s: classRef = %v %q, want %s.%s", kind, ref.ModulePath, ref.ClassName, want[0], want[1])
		}
	}
	bare := domain.TaskSpec{Type: domain.TaskTypeTimeWait}
	if got := operatorName(bare); got != "time_wait" {
		t.Errorf("a time_wait with no spec: operatorName = %q", got)
	}
}

// A time_branch names the branch operator it was compiled from, in its
// standard provider module (#2349).
func TestTimeBranchNamesItsOperator(t *testing.T) {
	cases := map[domain.TimeBranchKind][2]string{
		domain.TimeBranchDateTime:  {"airflow.providers.standard.operators.datetime", "BranchDateTimeOperator"},
		domain.TimeBranchDayOfWeek: {"airflow.providers.standard.operators.weekday", "BranchDayOfWeekOperator"},
	}
	for kind, want := range cases {
		task := domain.TaskSpec{Type: domain.TaskTypeTimeBranch, TimeBranch: &domain.TimeBranchSpec{Kind: kind}}
		if got := operatorName(task); got != want[1] {
			t.Errorf("%s: operatorName = %q, want %q", kind, got, want[1])
		}
		ref := classRef(task)
		if ref.ClassName != want[1] || ref.ModulePath == nil || *ref.ModulePath != want[0] {
			t.Errorf("%s: classRef = %v %q, want %s.%s", kind, ref.ModulePath, ref.ClassName, want[0], want[1])
		}
	}
	if got := operatorName(domain.TaskSpec{Type: domain.TaskTypeTimeBranch}); got != "time_branch" {
		t.Errorf("a time_branch with no spec: operatorName = %q", got)
	}
}
