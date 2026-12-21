package domain

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

// A time_branch decides the way BranchDateTimeOperator and
// BranchDayOfWeekOperator of the standard provider do (#2349).
func TestTimeBranchFollow(t *testing.T) {
	yes, no := []string{"yes"}, []string{"no"}
	at := func(s string) time.Time {
		v, err := time.Parse(time.RFC3339, s)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	dt := func(spec TimeBranchSpec) TimeBranchSpec {
		spec.Kind, spec.FollowIfTrue, spec.FollowIfFalse = TimeBranchDateTime, yes, no
		return spec
	}
	dow := func(spec TimeBranchSpec) TimeBranchSpec {
		spec.Kind, spec.FollowIfTrue, spec.FollowIfFalse = TimeBranchDayOfWeek, yes, no
		return spec
	}
	cases := []struct {
		name string
		spec TimeBranchSpec
		ref  string
		want []string
	}{
		{"inside the window", dt(TimeBranchSpec{LowerTime: "09:00:00", UpperTime: "17:00:00"}), "2026-03-10T12:00:00Z", yes},
		{"before the window", dt(TimeBranchSpec{LowerTime: "09:00:00", UpperTime: "17:00:00"}), "2026-03-10T08:59:59Z", no},
		{"after the window", dt(TimeBranchSpec{LowerTime: "09:00:00", UpperTime: "17:00:00"}), "2026-03-10T17:00:01Z", no},
		{"the bounds are included", dt(TimeBranchSpec{LowerTime: "09:00:00", UpperTime: "17:00:00"}), "2026-03-10T17:00:00Z", yes},
		{"a fraction of a second counts", dt(TimeBranchSpec{LowerTime: "09:00:00.5"}), "2026-03-10T09:00:00Z", no},
		{"only a lower bound", dt(TimeBranchSpec{LowerTime: "09:00:00"}), "2026-03-10T23:00:00Z", yes},
		{"only an upper bound", dt(TimeBranchSpec{UpperTime: "09:00:00"}), "2026-03-10T10:00:00Z", no},
		// upper < lower moves upper to the next day: 22:00 to 02:00.
		{"a window across midnight, late", dt(TimeBranchSpec{LowerTime: "22:00:00", UpperTime: "02:00:00"}), "2026-03-10T23:00:00Z", yes},
		// Airflow combines on the reference's date, so 01:00 is before that
		// day's 22:00 and the window does not reach back to it.
		{"a window across midnight, early", dt(TimeBranchSpec{LowerTime: "22:00:00", UpperTime: "02:00:00"}), "2026-03-10T01:00:00Z", no},
		// 09:00 to 17:00 in Sao Paulo (UTC-3) is 12:00 to 20:00 UTC.
		{"the bounds are in the DAG's timezone", dt(TimeBranchSpec{LowerTime: "09:00:00", UpperTime: "17:00:00", Timezone: "America/Sao_Paulo"}), "2026-03-10T19:00:00Z", yes},
		{"outside in the DAG's timezone", dt(TimeBranchSpec{LowerTime: "09:00:00", UpperTime: "17:00:00", Timezone: "America/Sao_Paulo"}), "2026-03-10T11:00:00Z", no},
		// The date is the reference's UTC date: 20:00 UTC on the 10th is the
		// 11th in Tokyo, but the window is read on the 10th, as in Airflow.
		{"the date is the UTC one", dt(TimeBranchSpec{LowerTime: "04:00:00", UpperTime: "06:00:00", Timezone: "Asia/Tokyo"}), "2026-03-10T20:00:00Z", no},
		{"datetime bounds", dt(TimeBranchSpec{LowerAt: "2026-03-01T00:00:00Z", UpperAt: "2026-04-01T00:00:00Z"}), "2026-03-10T00:00:00Z", yes},
		{"past a datetime upper bound", dt(TimeBranchSpec{UpperAt: "2026-03-01T00:00:00Z"}), "2026-03-10T00:00:00Z", no},
		{"before a datetime lower bound", dt(TimeBranchSpec{LowerAt: "2026-04-01T00:00:00+02:00"}), "2026-03-10T00:00:00Z", no},
		{"on a week day", dow(TimeBranchSpec{WeekDays: []int{2}}), "2026-03-10T12:00:00Z", yes},
		{"not on a week day", dow(TimeBranchSpec{WeekDays: []int{6, 7}}), "2026-03-10T12:00:00Z", no},
		{"Sunday is 7", dow(TimeBranchSpec{WeekDays: []int{7}}), "2026-03-08T12:00:00Z", yes},
		// 2026-03-10T23:00Z is Wednesday in Tokyo: the current time's weekday
		// is the DAG's, a logical date's is UTC's.
		{"the current weekday is in the DAG's timezone", dow(TimeBranchSpec{WeekDays: []int{3}, Timezone: "Asia/Tokyo"}), "2026-03-10T23:00:00Z", yes},
		{"a logical date's weekday is UTC", dow(TimeBranchSpec{WeekDays: []int{3}, Timezone: "Asia/Tokyo", UseLogicalDate: true}), "2026-03-10T23:00:00Z", no},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := c.spec.Follow(at(c.ref))
			if err != nil {
				t.Fatalf("Follow: %v", err)
			}
			if len(got) != 1 || got[0] != c.want[0] {
				t.Errorf("follow = %v, want %v", got, c.want)
			}
		})
	}
}

// A time bound that falls in a daylight saving gap takes the offset before
// the change, and one that happens twice is its second occurrence, as
// Airflow's make_aware reads a naive bound (fold=1 under pendulum).
func TestTimeBranchBoundAcrossDST(t *testing.T) {
	spec := TimeBranchSpec{Kind: TimeBranchDateTime, LowerTime: "02:30:00", Timezone: "America/New_York", FollowIfTrue: []string{"y"}, FollowIfFalse: []string{"n"}}
	// 02:30 EST would be 07:30Z; New York skips it on 2026-03-08.
	got, err := spec.Follow(time.Date(2026, 3, 8, 7, 29, 0, 0, time.UTC))
	if err != nil || got[0] != "n" {
		t.Errorf("07:29Z = %v %v, want n", got, err)
	}
	got, _ = spec.Follow(time.Date(2026, 3, 8, 7, 30, 0, 0, time.UTC))
	if got[0] != "y" {
		t.Errorf("07:30Z = %v, want y", got)
	}
	// 01:30 happens at 05:30Z (EDT) and 06:30Z (EST) on 2026-11-01; pendulum
	// takes the second.
	spec.LowerTime = "01:30:00"
	got, _ = spec.Follow(time.Date(2026, 11, 1, 6, 0, 0, 0, time.UTC))
	if got[0] != "n" {
		t.Errorf("06:00Z = %v, want n (the bound is 06:30Z)", got)
	}
	got, _ = spec.Follow(time.Date(2026, 11, 1, 6, 30, 0, 0, time.UTC))
	if got[0] != "y" {
		t.Errorf("06:30Z = %v, want y", got)
	}
}

func TestValidateTimeBranches(t *testing.T) {
	base := func(b *TimeBranchSpec) *DAGSpec {
		return &DAGSpec{Tasks: []TaskSpec{
			{TaskID: "gate", Type: TaskTypeTimeBranch, TimeBranch: b},
			{TaskID: "a", Type: TaskTypeBash, Entrypoint: "true", DependsOn: []string{"gate"}},
			{TaskID: "b", Type: TaskTypeBash, Entrypoint: "true", DependsOn: []string{"gate"}},
		}}
	}
	good := []*TimeBranchSpec{
		{Kind: TimeBranchDateTime, LowerTime: "09:00:00", UpperTime: "17:00:00", FollowIfTrue: []string{"a"}, FollowIfFalse: []string{"b"}},
		{Kind: TimeBranchDateTime, UpperAt: "2026-03-01T00:00:00Z", FollowIfTrue: []string{"a"}, FollowIfFalse: []string{}},
		{Kind: TimeBranchDayOfWeek, WeekDays: []int{6, 7}, FollowIfTrue: []string{"a"}, FollowIfFalse: []string{"b"}, Timezone: "Europe/Lisbon"},
	}
	for _, b := range good {
		if err := base(b).validateTimeBranches(); err != nil {
			t.Errorf("%+v: %v", b, err)
		}
	}
	bad := map[string]*TimeBranchSpec{
		"not a task of the DAG": {Kind: TimeBranchDayOfWeek, WeekDays: []int{1}, FollowIfTrue: []string{"ghost"}},
		"cannot be compared":    {Kind: TimeBranchDateTime, LowerTime: "09:00:00", UpperAt: "2026-03-01T00:00:00Z"},
		"at least one":          {Kind: TimeBranchDateTime},
		"not an ISO weekday":    {Kind: TimeBranchDayOfWeek, WeekDays: []int{0}},
		"week_days is empty":    {Kind: TimeBranchDayOfWeek},
		"takes no time bounds":  {Kind: TimeBranchDayOfWeek, WeekDays: []int{1}, LowerTime: "09:00:00"},
		"takes no week_days":    {Kind: TimeBranchDateTime, LowerTime: "09:00:00", WeekDays: []int{1}},
		"lower_time":            {Kind: TimeBranchDateTime, LowerTime: "25:00:00"},
		"upper_at":              {Kind: TimeBranchDateTime, UpperAt: "tomorrow"},
		"timezone":              {Kind: TimeBranchDayOfWeek, WeekDays: []int{1}, Timezone: "Mars/Olympus"},
		"unknown kind":          {Kind: "month"},
	}
	for want, b := range bad {
		err := base(b).validateTimeBranches()
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: err = %v", want, err)
		}
	}
	missing := base(nil)
	if err := missing.validateTimeBranches(); err == nil || !strings.Contains(err.Error(), "has no time_branch") {
		t.Errorf("missing spec: %v", err)
	}
	stray := base(nil)
	stray.Tasks[1].TimeBranch = good[0]
	stray.Tasks[0].Type = TaskTypeBash
	if err := stray.validateTimeBranches(); err == nil || !strings.Contains(err.Error(), "only a time_branch task") {
		t.Errorf("stray spec: %v", err)
	}
	both := base(good[0])
	both.Tasks[0].Branch = &BranchSpec{Kind: BranchKindBranch}
	if err := both.validateTimeBranches(); err == nil || !strings.Contains(err.Error(), "also has branch") {
		t.Errorf("branch and time_branch: %v", err)
	}
	if spec, ok := BranchSpecOf(TaskSpec{Type: TaskTypeTimeBranch}); !ok || spec.Kind != BranchKindBranch {
		t.Errorf("BranchSpecOf(time_branch) = %+v %v, want kind branch", spec, ok)
	}
}

// A dag.json with a time_branch passes registration, schema included, and the
// schema refuses a time_branch task without its spec.
func TestTimeBranchIsAcceptedAtRegistration(t *testing.T) {
	raw := `{"schema_version":"1.0","dag_id":"etl","dag_version":"v1","image":"img:v1","tasks":[
		{"task_id":"gate","type":"time_branch","time_branch":{"kind":"datetime","follow_if_true":["a"],"follow_if_false":["b"],"lower_time":"09:00:00.5","upper_time":"17:00:00","timezone":"America/Sao_Paulo"}},
		{"task_id":"a","type":"bash","entrypoint":"true","depends_on":["gate"]},
		{"task_id":"b","type":"bash","entrypoint":"true","depends_on":["gate"]}]}`
	var spec DAGSpec
	if err := json.Unmarshal([]byte(raw), &spec); err != nil {
		t.Fatal(err)
	}
	if err := spec.Validate(); err != nil {
		t.Fatalf("Validate() = %v", err)
	}
	spec.Tasks[0].TimeBranch = nil
	if err := spec.Validate(); err == nil {
		t.Fatal("a time_branch with no spec must be refused")
	}
}
