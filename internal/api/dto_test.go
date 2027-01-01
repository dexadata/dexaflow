package api

import (
	"reflect"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
)

func TestToDagDTO(t *testing.T) {
	sched := "0 5 * * *"
	d := toDagDTO(domain.DAG{
		DagID: "etl", Owner: "data", Tags: []string{"a", "b"},
		Schedule: &sched, IsPaused: true, MaxActiveRuns: 16,
	}, time.Now())
	if d.DagID != "etl" || d.DagDisplayName != "etl" || !d.IsPaused {
		t.Errorf("unexpected dag dto: %+v", d)
	}
	if len(d.Owners) != 1 || d.Owners[0] != "data" {
		t.Errorf("owners = %v", d.Owners)
	}
	if len(d.Tags) != 2 || d.Tags[0].Name != "a" {
		t.Errorf("tags = %v", d.Tags)
	}
	if d.ScheduleInterval == nil || d.ScheduleInterval.Type != "CronExpression" || d.ScheduleInterval.Value != sched {
		t.Errorf("schedule = %+v", d.ScheduleInterval)
	}
}

func TestToDagDTONilSchedule(t *testing.T) {
	if d := toDagDTO(domain.DAG{DagID: "manual"}, time.Now()); d.ScheduleInterval != nil {
		t.Errorf("nil schedule should map to nil interval, got %+v", d.ScheduleInterval)
	}
}

func TestToDagRunDTO(t *testing.T) {
	now := time.Now().UTC()
	r := toDagRunDTO(domain.DagRun{DagID: "etl", RunID: "r1", LogicalDate: now, State: domain.DagRunStateRunning, RunType: "scheduled"})
	if r.DagID != "etl" || r.DagRunID != "r1" || r.State != "running" || r.RunType != "scheduled" {
		t.Errorf("unexpected run dto: %+v", r)
	}
}

func TestToTaskInstanceDTO(t *testing.T) {
	ti := toTaskInstanceDTO(domain.TaskInstance{DagID: "etl", RunID: "r1", TaskID: "extract", State: domain.TaskStateRunning, Operator: "python", TryNumber: 1})
	if ti.TaskID != "extract" || ti.TryNumber != 1 {
		t.Errorf("unexpected ti dto: %+v", ti)
	}
	if ti.State == nil || *ti.State != "running" {
		t.Errorf("state = %v, want running", ti.State)
	}
	// A row recorded before #2847 holds the task type; the API serves the
	// class it stands for.
	if ti.Operator == nil || *ti.Operator != "PythonOperator" || ti.OperatorName == nil || *ti.OperatorName != "PythonOperator" {
		t.Errorf("operator = %v / %v, want PythonOperator for a stored python type", ti.Operator, ti.OperatorName)
	}
	cur := toTaskInstanceDTO(domain.TaskInstance{DagID: "etl", RunID: "r1", TaskID: "load", Operator: "BigQueryInsertJobOperator"})
	if cur.Operator == nil || *cur.Operator != "BigQueryInsertJobOperator" {
		t.Errorf("operator = %v, want the stored class as it is", cur.Operator)
	}
	if ti.ID == "" || ti.Pool != "default_pool" {
		t.Errorf("ti missing synthetic id / pool defaults: %+v", ti)
	}
}

// TestRenderedFieldsFor: rendered_fields carries the operator's template
// fields under Airflow's names (#2894): bash_command, env and cwd for a bash
// task (the operator's own env and cwd when it set them), templates_dict,
// op_args and op_kwargs for a python task, the captured constructor arguments
// of a provider operator. Spec keys (entrypoint,
// depends_on, retries, ...) are not fields of any operator and stay out.
func TestRenderedFieldsFor(t *testing.T) {
	retries := 2
	spec := domain.DAGSpec{Tasks: []domain.TaskSpec{
		{TaskID: "transform", Type: domain.TaskTypePython, Entrypoint: "dag:transform",
			XComInput: map[string][]string{"data": {"extract"}},
			CallArgs:  map[string]any{"limit": float64(5), "templates_dict": map[string]any{"day": "{{ ds }}"}},
			DependsOn: []string{"extract"}},
		{TaskID: "plain", Type: domain.TaskTypePython, Entrypoint: "dag:plain"},
		{TaskID: "say", Type: domain.TaskTypeBash, Entrypoint: "echo {{ ds }}",
			Env: map[string]string{"GREETING": "hi"}, Retries: &retries},
		{TaskID: "op", Type: domain.TaskTypeBash, Entrypoint: "ls",
			Env:  map[string]string{"FROM_TASK": "1"},
			Bash: &domain.BashSpec{Env: &map[string]string{"DAY": "{{ ds }}"}, Cwd: "/data/{{ ds }}"}},
		{TaskID: "empty_env", Type: domain.TaskTypeBash, Entrypoint: "env",
			Bash: &domain.BashSpec{Env: &map[string]string{}}},
		{TaskID: "load", Type: domain.TaskTypeAirflowOperator,
			OperatorClass: "airflow.providers.google.cloud.operators.bigquery.BigQueryInsertJobOperator",
			OperatorArgs:  map[string]any{"configuration": map[string]any{"query": "select 1"}, "location": "US"}},
		{TaskID: "wait", Type: domain.TaskTypeExternalWait},
	}}
	cases := map[string]string{
		"transform": `{"op_args":[],"op_kwargs":{"limit":5},"templates_dict":{"day":"{{ ds }}"}}`,
		"plain":     `{"op_args":[],"op_kwargs":{},"templates_dict":null}`,
		"say":       `{"bash_command":"echo {{ ds }}","cwd":null,"env":{"GREETING":"hi"}}`,
		"op":        `{"bash_command":"ls","cwd":"/data/{{ ds }}","env":{"DAY":"{{ ds }}"}}`,
		"empty_env": `{"bash_command":"env","cwd":null,"env":{}}`,
		"load":      `{"configuration":{"query":"select 1"},"location":"US"}`,
		"wait":      `{}`,
		"nope":      `{}`,
	}
	for task, want := range cases {
		if got := string(renderedFieldsFor(spec, task)); got != want {
			t.Errorf("rendered_fields of %s = %s, want %s", task, got, want)
		}
	}
}

// TestTemplateFieldsNameTheRenderedFields: /tasks lists, as template_fields,
// the fields rendered_fields carries for a bash or python task, in Airflow's
// order (#2894). A provider operator's class is not imported by the server,
// so its list stays empty rather than guessed.
func TestTemplateFieldsNameTheRenderedFields(t *testing.T) {
	cases := []struct {
		task domain.TaskSpec
		want []string
	}{
		{domain.TaskSpec{Type: domain.TaskTypeBash}, []string{"bash_command", "env", "cwd"}},
		{domain.TaskSpec{Type: domain.TaskTypePython}, []string{"templates_dict", "op_args", "op_kwargs"}},
		{domain.TaskSpec{Type: domain.TaskTypeAirflowOperator, OperatorClass: "x.Y"}, []string{}},
		{domain.TaskSpec{Type: domain.TaskTypeExternalWait}, []string{}},
	}
	for _, c := range cases {
		got := toTaskResponse(domain.DAGSpec{}, c.task).TemplateFields
		if !reflect.DeepEqual(got, c.want) {
			t.Errorf("template_fields of a %s task = %v, want %v", c.task.Type, got, c.want)
		}
	}
}

func TestToTaskInstanceDTORenderedFieldsNeverNull(t *testing.T) {
	// The task Details/Rendered-Templates views call Object.keys on rendered_fields,
	// so it must serialize as an object, never null/absent.
	ti := toTaskInstanceDTO(domain.TaskInstance{DagID: "etl", RunID: "r1", TaskID: "extract"})
	if string(ti.RenderedFields) != "{}" {
		t.Errorf("rendered_fields = %q, want {}", string(ti.RenderedFields))
	}
}

func TestToTaskInstanceDTOStateTimestamps(t *testing.T) {
	scheduled := time.Date(2026, 5, 23, 10, 0, 0, 0, time.UTC)
	queued := time.Date(2026, 5, 23, 10, 0, 5, 0, time.UTC)
	ti := toTaskInstanceDTO(domain.TaskInstance{
		DagID: "etl", RunID: "r1", TaskID: "extract", State: domain.TaskStateRunning,
		ScheduledAt: &scheduled, QueuedAt: &queued,
	})
	if ti.ScheduledWhen == nil || !ti.ScheduledWhen.Equal(scheduled) {
		t.Errorf("scheduled_when = %v, want %v", ti.ScheduledWhen, scheduled)
	}
	if ti.QueuedWhen == nil || !ti.QueuedWhen.Equal(queued) {
		t.Errorf("queued_when = %v, want %v", ti.QueuedWhen, queued)
	}
}

// TestToTaskInstanceDTOReportsPoolAndSlots (#1589): a task instance reports the
// pool and the pool_slots it is charged, so the task panel agrees with the pools
// view, which sums the same weight. An instance with no recorded weight falls
// back to Airflow's defaults.
func TestToTaskInstanceDTOReportsPoolAndSlots(t *testing.T) {
	ti := toTaskInstanceDTO(domain.TaskInstance{DagID: "etl", RunID: "r1", TaskID: "train", Pool: "gpu", PoolSlots: 4})
	if ti.Pool != "gpu" || ti.PoolSlots != 4 {
		t.Errorf("pool = %q, pool_slots = %d, want gpu and 4", ti.Pool, ti.PoolSlots)
	}
	ti = toTaskInstanceDTO(domain.TaskInstance{DagID: "etl", RunID: "r1", TaskID: "extract"})
	if ti.Pool != "default_pool" || ti.PoolSlots != 1 {
		t.Errorf("pool = %q, pool_slots = %d, want default_pool and 1", ti.Pool, ti.PoolSlots)
	}
}

// TestToTaskResponseReportsPoolAndSlots (#1589): the task definition reports
// the pool and the size the spec declares, the same values its instances are
// charged.
func TestToTaskResponseReportsPoolAndSlots(t *testing.T) {
	task := domain.TaskSpec{TaskID: "train", Type: domain.TaskTypePython, Pool: "gpu", PoolSlots: 4}
	got := toTaskResponse(domain.DAGSpec{DagID: "etl", Tasks: []domain.TaskSpec{task}}, task)
	if got.Pool != "gpu" || got.PoolSlots != 4 {
		t.Errorf("pool = %q, pool_slots = %d, want gpu and 4", got.Pool, got.PoolSlots)
	}
	plain := domain.TaskSpec{TaskID: "extract", Type: domain.TaskTypePython}
	got = toTaskResponse(domain.DAGSpec{DagID: "etl", Tasks: []domain.TaskSpec{plain}}, plain)
	if got.Pool != "default_pool" || got.PoolSlots != 1 {
		t.Errorf("pool = %q, pool_slots = %d, want default_pool and 1", got.Pool, got.PoolSlots)
	}
}

// TestToTaskResponseReportsTheRetrySettings (#2454): the task definition
// reports the task's own retry_delay and backoff multiplier, and Airflow's
// 300s default when the task sets no delay.
func TestToTaskResponseReportsTheRetrySettings(t *testing.T) {
	delay := 90000
	task := domain.TaskSpec{TaskID: "load", Type: domain.TaskTypePython, RetryDelaySeconds: &delay, RetryExponentialBackoff: 2}
	got := toTaskResponse(domain.DAGSpec{DagID: "etl", Tasks: []domain.TaskSpec{task}}, task)
	if got.RetryDelay.Days != 1 || got.RetryDelay.Seconds != 3600 || got.RetryExponentialBackoff != 2 {
		t.Errorf("retry_delay = %+v, retry_exponential_backoff = %v, want 1 day 3600s and 2", got.RetryDelay, got.RetryExponentialBackoff)
	}
	plain := domain.TaskSpec{TaskID: "extract", Type: domain.TaskTypePython}
	got = toTaskResponse(domain.DAGSpec{DagID: "etl", Tasks: []domain.TaskSpec{plain}}, plain)
	if got.RetryDelay.Seconds != 300 || got.RetryExponentialBackoff != 0 {
		t.Errorf("retry_delay = %+v, retry_exponential_backoff = %v, want 300s and 0", got.RetryDelay, got.RetryExponentialBackoff)
	}
}

// TestToTaskResponseReportsThePastFlags (#2350): the task definition reports
// depends_on_past and wait_for_downstream, and wait_for_downstream alone
// reads as depends_on_past too, as Airflow's operator sets it.
func TestToTaskResponseReportsThePastFlags(t *testing.T) {
	cases := []struct {
		task          domain.TaskSpec
		past, waitFor bool
	}{
		{domain.TaskSpec{TaskID: "a"}, false, false},
		{domain.TaskSpec{TaskID: "a", DependsOnPast: true}, true, false},
		{domain.TaskSpec{TaskID: "a", WaitForDownstream: true}, true, true},
	}
	for _, c := range cases {
		c.task.Type = domain.TaskTypePython
		got := toTaskResponse(domain.DAGSpec{DagID: "etl", Tasks: []domain.TaskSpec{c.task}}, c.task)
		if got.DependsOnPast != c.past || got.WaitForDownstream != c.waitFor {
			t.Errorf("%+v: depends_on_past=%v wait_for_downstream=%v, want %v %v",
				c.task, got.DependsOnPast, got.WaitForDownstream, c.past, c.waitFor)
		}
	}
}

// Airflow's max_tries is the retries on top of the first try (task.retries, and
// try_number + retries after a clear); a task instance stores its whole attempt
// budget, one more. Reported as stored, a task with retries=2 read 3, and code
// testing "try_number <= max_tries" for "a retry follows" was wrong on the last
// try.
func TestToTaskInstanceDTOReportsMaxTriesAsAirflow(t *testing.T) {
	for _, c := range []struct{ budget, want int }{{3, 2}, {1, 0}, {6, 5}, {0, 0}} {
		got := toTaskInstanceDTO(domain.TaskInstance{TaskID: "t", TryNumber: 1, MaxTries: c.budget}).MaxTries
		if got != c.want {
			t.Errorf("budget %d: max_tries = %d, want %d", c.budget, got, c.want)
		}
	}
}

// A task the scheduler settles without running it (upstream_failed, skipped by
// a trigger rule, removed) never had a try, so Airflow reports try_number 0
// (#2867). A task that was scheduled or queued did run, whatever it ended as:
// a task that skipped itself keeps its try.
func TestToTaskInstanceDTOReportsTryZeroForATaskThatNeverRan(t *testing.T) {
	now := time.Now()
	cases := []struct {
		name string
		ti   domain.TaskInstance
		want int
	}{
		{"upstream_failed", domain.TaskInstance{TryNumber: 1, State: domain.TaskStateUpstreamFailed}, 0},
		{"removed", domain.TaskInstance{TryNumber: 1, State: domain.TaskStateRemoved}, 0},
		{"skipped itself", domain.TaskInstance{TryNumber: 1, State: domain.TaskStateSkipped, ScheduledAt: &now, QueuedAt: &now}, 1},
		{"failed", domain.TaskInstance{TryNumber: 3, State: domain.TaskStateFailed, ScheduledAt: &now}, 3},
		{"not started yet", domain.TaskInstance{TryNumber: 1, State: domain.TaskStateNone}, 1},
		// A wait that soft-failed to skipped ran: the wait paths stamp a start
		// but no scheduled or queued time.
		{"soft-failed wait", domain.TaskInstance{TryNumber: 1, State: domain.TaskStateSkipped, StartedAt: &now}, 1},
		// After a clear the row has earlier tries: it keeps its number, so the
		// earlier tries stay reachable and no two attempts read try 0.
		{"settled after a clear", domain.TaskInstance{TryNumber: 2, State: domain.TaskStateUpstreamFailed}, 2},
	}
	for _, c := range cases {
		if got := toTaskInstanceDTO(c.ti).TryNumber; got != c.want {
			t.Errorf("%s: try_number = %d, want %d", c.name, got, c.want)
		}
	}
}

// The decision time of a task settled without running, stored as its end, is
// its start and end with no duration, as Airflow stamps them (#2867).
func TestToTaskInstanceDTOShowsTheDecisionTimeOfATaskThatNeverRan(t *testing.T) {
	decided := time.Date(2026, 12, 21, 22, 3, 0, 0, time.UTC)
	dto := toTaskInstanceDTO(domain.TaskInstance{TryNumber: 1, State: domain.TaskStateUpstreamFailed, EndedAt: &decided})
	if dto.StartDate == nil || !dto.StartDate.Equal(decided) || dto.EndDate == nil || !dto.EndDate.Equal(decided) {
		t.Errorf("start %v end %v, want both %v", dto.StartDate, dto.EndDate, decided)
	}
	if dto.Duration == nil || *dto.Duration != 0 {
		t.Errorf("duration %v, want 0", dto.Duration)
	}
	ran := time.Date(2026, 12, 21, 22, 0, 0, 0, time.UTC)
	self := toTaskInstanceDTO(domain.TaskInstance{TryNumber: 1, State: domain.TaskStateSkipped, ScheduledAt: &ran, StartedAt: &ran, EndedAt: &decided})
	if !self.StartDate.Equal(ran) {
		t.Errorf("a task that skipped itself starts %v, want %v", self.StartDate, ran)
	}
}

// triggered_by names what started the run, with Airflow's values (#2868): the
// timetable for a scheduled run, a backfill, an asset event, and the REST API
// for a manual trigger. It was always null.
func TestToDagRunDTOReportsTriggeredBy(t *testing.T) {
	for runType, want := range map[string]string{
		"scheduled": "timetable", "backfill": "backfill", "dataset": "asset",
		"asset_triggered": "asset", "manual": "rest_api",
	} {
		got := toDagRunDTO(domain.DagRun{DagID: "d", RunID: "r", RunType: runType}).TriggeredBy
		if got == nil || *got != want {
			t.Errorf("run_type %s: triggered_by = %v, want %s", runType, got, want)
		}
	}
	// A run a TriggerDagRunOperator created is a manual run that records the
	// task that created it, and Airflow reports it as operator (#2868).
	byTask := domain.DagRun{DagID: "d", RunID: "r", RunType: "manual", TriggeredByTaskID: "kick"}
	if got := toDagRunDTO(byTask).TriggeredBy; got == nil || *got != "operator" {
		t.Errorf("run created by a task: triggered_by = %v, want operator", got)
	}
	if got := toDagRunDTO(domain.DagRun{RunType: "something_new"}).TriggeredBy; got != nil {
		t.Errorf("an unknown run type reads triggered_by %q, want null", *got)
	}
}

// TestTaskInstanceOperatorIsTheClass pins #3112: a task instance's operator is
// the Airflow class and operator_name the name the UI shows.
func TestTaskInstanceOperatorIsTheClass(t *testing.T) {
	dto := toTaskInstanceDTO(domain.TaskInstance{TaskID: "a", Operator: "@task"})
	if dto.Operator == nil || *dto.Operator != "_PythonDecoratedOperator" {
		t.Errorf("operator = %v, want _PythonDecoratedOperator", dto.Operator)
	}
	if dto.OperatorName == nil || *dto.OperatorName != "@task" {
		t.Errorf("operator_name = %v, want @task", dto.OperatorName)
	}
}
