//go:build integration

package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/storage"
)

// panelsFixture is a fresh tenant with two DAGs and runs on known logical
// dates, behind the API over a real repository (#1929).
type panelsFixture struct {
	srv    *gin.Engine
	other  *gin.Engine
	repo   *storage.Repository
	pg     *storage.Postgres
	tenant string
	a, b   string
}

var panelsDay = time.Date(2026, 3, 10, 0, 0, 0, 0, time.UTC)

func newPanelsFixture(t *testing.T) panelsFixture {
	t.Helper()
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		t.Skip("DATABASE_URL must point at a migrated database for integration tests")
	}
	ctx := context.Background()
	pg, err := storage.NewPostgres(ctx, storage.DatabaseOptions{URL: url})
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(pg.Close)
	repo := storage.NewRepository(pg)
	stamp := time.Now().UnixNano()
	f := panelsFixture{repo: repo, pg: pg, tenant: fmt.Sprintf("panels_%d", stamp),
		a: fmt.Sprintf("panels_a_%d", stamp), b: fmt.Sprintf("panels_b_%d", stamp)}
	for _, tn := range []string{f.tenant, f.tenant + "_other"} {
		if _, err := repo.EnsureTenant(ctx, tn, tn, 8, domain.TenantLimitsUpdate{}); err != nil {
			t.Fatalf("EnsureTenant: %v", err)
		}
	}
	f.srv = clearGuardServer(repo, f.tenant)
	f.other = clearGuardServer(repo, f.tenant+"_other")
	sched := storage.NewSchedulerStore(pg)
	for _, dag := range []string{f.a, f.b} {
		spec := fmt.Sprintf(`{"schema_version":"1.0","dag_id":%q,"dag_version":"v1","image":"img:v1","tasks":[{"task_id":"extract","type":"python","entrypoint":"dag:extract"},{"task_id":"load","type":"python","entrypoint":"dag:load"}]}`, dag)
		if rec := authGet(f.srv, http.MethodPost, "/api/v2/dags/"+dag+"/versions", spec); rec.Code != http.StatusCreated {
			t.Fatalf("register %s = %d (%s)", dag, rec.Code, rec.Body.String())
		}
	}
	// a: day 10 two runs (success at 01:00, failed at 01:30), day 11 one
	// running; b: day 10 one success.
	runs := []struct {
		dag, id string
		at      time.Time
		state   domain.DagRunState
		failed  string
	}{
		{f.a, "a1", panelsDay.Add(time.Hour), domain.DagRunStateSuccess, ""},
		{f.a, "a2", panelsDay.Add(90 * time.Minute), domain.DagRunStateFailed, "load"},
		{f.a, "a3", panelsDay.Add(26 * time.Hour), domain.DagRunStateRunning, "extract"},
		{f.b, "b1", panelsDay.Add(3 * time.Hour), domain.DagRunStateSuccess, ""},
	}
	for _, r := range runs {
		if _, err := repo.CreateDagRun(ctx, f.tenant, r.dag, domain.DagRun{RunID: r.id, State: domain.DagRunStateRunning, RunType: "manual", LogicalDate: r.at}); err != nil {
			t.Fatalf("create run %s: %v", r.id, err)
		}
		var runUUID string
		if err := pg.Pool.QueryRow(ctx, `SELECT r.id::text FROM dag_runs r JOIN dags d ON d.id = r.dag_id
			JOIN tenants t ON t.id = d.tenant_id WHERE t.name = $1 AND d.dag_id = $2 AND r.run_id = $3`, f.tenant, r.dag, r.id).Scan(&runUUID); err != nil {
			t.Fatal(err)
		}
		if err := sched.MaterializeTasks(ctx, runUUID, []domain.TaskSpec{{TaskID: "extract", Type: domain.TaskTypePython}, {TaskID: "load", Type: domain.TaskTypePython}}); err != nil {
			t.Fatalf("materialize: %v", err)
		}
		if r.failed != "" {
			if err := sched.ApplyTransition(ctx, runUUID, r.failed, domain.TaskStateFailed); err != nil {
				t.Fatalf("fail %s: %v", r.failed, err)
			}
		}
		if _, err := pg.Pool.Exec(ctx, `UPDATE dag_runs SET state = $2 WHERE id = $1::uuid`, runUUID, string(r.state)); err != nil {
			t.Fatal(err)
		}
	}
	return f
}

func decodeBody[T any](t *testing.T, srv *gin.Engine, path string) (T, int) {
	t.Helper()
	rec := authGet(srv, http.MethodGet, path, "")
	var out T
	if rec.Code == http.StatusOK {
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatalf("%s: %v (%s)", path, err, rec.Body.String())
		}
	}
	return out, rec.Code
}

type calendarAnswer struct {
	TotalEntries int                 `json:"total_entries"`
	DagRuns      []calendarBucketDTO `json:"dag_runs"`
}

func TestCalendarCountsRunsByDayAndStateIntegration(t *testing.T) {
	f := newPanelsFixture(t)
	got, code := decodeBody[calendarAnswer](t, f.srv, "/ui/calendar/"+f.a)
	if code != http.StatusOK {
		t.Fatalf("calendar = %d", code)
	}
	want := []calendarBucketDTO{
		{Date: panelsDay, State: "failed", Count: 1},
		{Date: panelsDay, State: "success", Count: 1},
		{Date: panelsDay.Add(24 * time.Hour), State: "running", Count: 1},
	}
	if got.TotalEntries != len(want) || len(got.DagRuns) != len(want) {
		t.Fatalf("calendar = %+v, want %+v", got, want)
	}
	for i := range want {
		if !got.DagRuns[i].Date.Equal(want[i].Date) || got.DagRuns[i].State != want[i].State || got.DagRuns[i].Count != want[i].Count {
			t.Errorf("bucket %d = %+v, want %+v", i, got.DagRuns[i], want[i])
		}
	}
	hourly, _ := decodeBody[calendarAnswer](t, f.srv, "/ui/calendar/"+f.a+"?granularity=hourly&logical_date_lt="+panelsDay.Add(24*time.Hour).Format(time.RFC3339))
	if len(hourly.DagRuns) != 2 || !hourly.DagRuns[0].Date.Equal(panelsDay.Add(time.Hour)) || !hourly.DagRuns[1].Date.Equal(panelsDay.Add(time.Hour)) {
		t.Errorf("hourly within day 10 = %+v, want both runs in the 01:00 bucket", hourly.DagRuns)
	}
	if _, code := decodeBody[calendarAnswer](t, f.srv, "/ui/calendar/"+f.a+"?granularity=weekly"); code != http.StatusBadRequest {
		t.Errorf("weekly = %d, want 400", code)
	}
	if _, code := decodeBody[calendarAnswer](t, f.other, "/ui/calendar/"+f.a); code != http.StatusNotFound {
		t.Errorf("another tenant's calendar = %d, want 404", code)
	}
}

func TestCrossDagRunsListsTheTenantsRunsIntegration(t *testing.T) {
	f := newPanelsFixture(t)
	all, code := decodeBody[dagRunCollectionDTO](t, f.srv, "/api/v2/dags/~/dagRuns")
	if code != http.StatusOK || all.TotalEntries != 4 || len(all.DagRuns) != 4 {
		t.Fatalf("all runs = %d %+v", code, all)
	}
	if all.DagRuns[0].DagRunID != "a3" || all.DagRuns[0].DagID != f.a || all.DagRuns[1].DagID != f.b {
		t.Errorf("order = %s/%s, %s/%s; want newest logical date first", all.DagRuns[0].DagID, all.DagRuns[0].DagRunID, all.DagRuns[1].DagID, all.DagRuns[1].DagRunID)
	}
	failed, _ := decodeBody[dagRunCollectionDTO](t, f.srv, "/api/v2/dags/~/dagRuns?state=failed")
	if failed.TotalEntries != 1 || failed.DagRuns[0].DagRunID != "a2" {
		t.Errorf("failed = %+v", failed)
	}
	window, _ := decodeBody[dagRunCollectionDTO](t, f.srv, "/api/v2/dags/~/dagRuns?run_after_gte="+panelsDay.Add(2*time.Hour).Format(time.RFC3339)+"&run_after_lte="+panelsDay.Add(23*time.Hour).Format(time.RFC3339))
	if window.TotalEntries != 1 || window.DagRuns[0].DagRunID != "b1" {
		t.Errorf("run_after window = %+v", window)
	}
	byDag, _ := decodeBody[dagRunCollectionDTO](t, f.srv, "/api/v2/dags/~/dagRuns?dag_id_pattern=panels_b_")
	if byDag.TotalEntries != 1 || byDag.DagRuns[0].DagID != f.b {
		t.Errorf("dag_id_pattern = %+v", byDag)
	}
	page, _ := decodeBody[dagRunCollectionDTO](t, f.srv, "/api/v2/dags/~/dagRuns?limit=2&offset=2")
	if page.TotalEntries != 4 || len(page.DagRuns) != 2 || page.DagRuns[1].DagRunID != "a1" {
		t.Errorf("second page = %+v", page)
	}
	other, _ := decodeBody[dagRunCollectionDTO](t, f.other, "/api/v2/dags/~/dagRuns")
	if other.TotalEntries != 0 {
		t.Errorf("another tenant sees %d runs", other.TotalEntries)
	}
}

func TestFailedTasksAcrossRunsIntegration(t *testing.T) {
	f := newPanelsFixture(t)
	got, code := decodeBody[taskInstanceCollectionDTO](t, f.srv, "/api/v2/dags/"+f.a+"/dagRuns/~/taskInstances?state=failed")
	if code != http.StatusOK || got.TotalEntries != 2 || len(got.TaskInstances) != 2 {
		t.Fatalf("failed tasks = %d %+v", code, got)
	}
	first, second := got.TaskInstances[0], got.TaskInstances[1]
	if first.DagRunID != "a3" || first.TaskID != "extract" || second.DagRunID != "a2" || second.TaskID != "load" {
		t.Errorf("order = %s/%s, %s/%s; want the newest run first", first.DagRunID, first.TaskID, second.DagRunID, second.TaskID)
	}
	if first.LogicalDate == nil || !first.LogicalDate.Equal(panelsDay.Add(26*time.Hour)) || first.DagVersion == nil {
		t.Errorf("first task's run fields = %v, %v", first.LogicalDate, first.DagVersion)
	}
	window, _ := decodeBody[taskInstanceCollectionDTO](t, f.srv, "/api/v2/dags/"+f.a+"/dagRuns/~/taskInstances?state=failed&run_after_lte="+panelsDay.Add(23*time.Hour).Format(time.RFC3339))
	if window.TotalEntries != 1 || window.TaskInstances[0].DagRunID != "a2" {
		t.Errorf("run_after window = %+v", window)
	}
	if _, code := decodeBody[taskInstanceCollectionDTO](t, f.other, "/api/v2/dags/"+f.a+"/dagRuns/~/taskInstances?state=failed"); code != http.StatusNotFound {
		t.Errorf("another tenant's DAG = %d, want 404", code)
	}
}

// The Task Instances page and the home dashboard's task counts read every
// DAG's task instances across runs; an empty answer made both show nothing.
func TestCrossDagTaskInstancesIntegration(t *testing.T) {
	f := newPanelsFixture(t)
	all, code := decodeBody[taskInstanceCollectionDTO](t, f.srv, "/api/v2/dags/~/dagRuns/~/taskInstances")
	if code != http.StatusOK || all.TotalEntries != 8 || len(all.TaskInstances) != 8 {
		t.Fatalf("all task instances = %d %+v", code, all)
	}
	first := all.TaskInstances[0]
	if first.DagID != f.a || first.DagRunID != "a3" || first.LogicalDate == nil || first.DagVersion == nil {
		t.Errorf("first = %s/%s %v %v; want a's newest run with its logical date and version", first.DagID, first.DagRunID, first.LogicalDate, first.DagVersion)
	}
	if all.TaskInstances[2].DagID != f.b {
		t.Errorf("third = %s/%s, want b's run (newest logical date first across DAGs)", all.TaskInstances[2].DagID, all.TaskInstances[2].DagRunID)
	}
	failed, _ := decodeBody[taskInstanceCollectionDTO](t, f.srv, "/api/v2/dags/~/dagRuns/~/taskInstances?state=failed")
	if failed.TotalEntries != 2 {
		t.Errorf("failed = %+v", failed)
	}
	byDag, _ := decodeBody[taskInstanceCollectionDTO](t, f.srv, "/api/v2/dags/~/dagRuns/~/taskInstances?dag_id_pattern=panels_b_")
	if byDag.TotalEntries != 2 || byDag.TaskInstances[0].DagID != f.b {
		t.Errorf("dag_id_pattern = %+v", byDag)
	}
	page, _ := decodeBody[taskInstanceCollectionDTO](t, f.srv, "/api/v2/dags/~/dagRuns/~/taskInstances?limit=3&offset=6")
	if page.TotalEntries != 8 || len(page.TaskInstances) != 2 {
		t.Errorf("last page = %+v", page)
	}
	other, _ := decodeBody[taskInstanceCollectionDTO](t, f.other, "/api/v2/dags/~/dagRuns/~/taskInstances")
	if other.TotalEntries != 0 {
		t.Errorf("another tenant sees %d task instances", other.TotalEntries)
	}
}
