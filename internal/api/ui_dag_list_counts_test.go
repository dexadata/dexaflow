package api

import (
	"context"
	"encoding/json"
	"net/http"
	"reflect"
	"strconv"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/domain"
)

type fakeDagListCounts struct {
	counts   map[string]map[string]int
	gotIDs   []string
	gotLimit int
	latest   map[string]string
	rows     []domain.RunTaskStateCount
	gotDags  []string
	gotKeys  []string
	types    []string
}

func (f *fakeDagListCounts) DagRunStateCounts(_ context.Context, _ string, ids []string, limit int) (map[string]map[string]int, error) {
	f.gotIDs, f.gotLimit = ids, limit
	return f.counts, nil
}

func (f *fakeDagListCounts) LatestRunPerDag(context.Context, string) (map[string]string, error) {
	return f.latest, nil
}

func (f *fakeDagListCounts) RecentRunTaskStates(_ context.Context, _ string, dags, keys []string) ([]domain.RunTaskStateCount, error) {
	f.gotDags, f.gotKeys = dags, keys
	return f.rows, nil
}

func (f *fakeDagListCounts) ListDagTimetableTypes(context.Context, string) ([]string, error) {
	return append([]string(nil), f.types...), nil
}

func dagListCountsServer(dags []domain.DAG, counts DagListCountsReader) *gin.Engine {
	return newTestServer(Dependencies{
		Observability: ObservabilityDeps{Logger: discardLogger()},
		Server:        ServerDeps{CORSOrigins: []string{"*"}},
		Auth: AuthDeps{
			Authenticator: &fakeAuthn{user: &auth.User{ID: "u1", TenantID: "default", Roles: []string{"admin"}}},
			RateLimiter:   auth.NewRateLimiter(100, time.Minute),
		},
		Stores: StoreDeps{
			Dags:          &fakeDagRepo{dags: dags},
			LatestRuns:    &fakeLatestRuns{},
			DagListCounts: counts,
		},
	})
}

func decodeJSON(t *testing.T, body []byte, v any) {
	t.Helper()
	if err := json.Unmarshal(body, v); err != nil {
		t.Fatalf("decoding %s: %v", body, err)
	}
}

func TestRunStateCountsAnswersEachKnownDagWithTheCap(t *testing.T) {
	store := &fakeDagListCounts{counts: map[string]map[string]int{
		"etl": {"queued": 0, "running": 1, "success": 1000, "failed": 2},
	}}
	srv := dagListCountsServer(nil, store)
	rec := authGet(srv, http.MethodGet, "/ui/dags/run_state_counts?dag_ids=etl&dag_ids=ghost", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d: %s", rec.Code, rec.Body.String())
	}
	var got dagsRunStateCountsDTO
	decodeJSON(t, rec.Body.Bytes(), &got)
	if got.StateCountLimit != 1000 || store.gotLimit != 1000 {
		t.Errorf("cap = %d (store got %d), want 1000", got.StateCountLimit, store.gotLimit)
	}
	if !reflect.DeepEqual(store.gotIDs, []string{"etl", "ghost"}) {
		t.Errorf("store asked for %v", store.gotIDs)
	}
	if len(got.Dags) != 1 || got.Dags[0].DagID != "etl" || got.Dags[0].StateCounts["success"] != 1000 {
		t.Errorf("dags = %+v, want etl only", got.Dags)
	}
}

func TestRunStateCountsRequiresDagIDs(t *testing.T) {
	srv := dagListCountsServer(nil, &fakeDagListCounts{})
	rec := authGet(srv, http.MethodGet, "/ui/dags/run_state_counts", "")
	if rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("status %d, want 422", rec.Code)
	}
}

func TestRecentTaskCountsMatchTheHashedLatestRunIDs(t *testing.T) {
	store := &fakeDagListCounts{
		// twin's latest run has the same run_id as etl's: DAGs on the same
		// schedule share run ids, and only the requested DAG may match.
		latest: map[string]string{"etl": "manual__1", "other": "scheduled__2", "twin": "manual__1"},
		rows: []domain.RunTaskStateCount{
			{DagID: "etl", RunID: "manual__1", RunState: domain.DagRunStateSuccess, TaskState: domain.TaskStateSuccess, Count: 3},
			{DagID: "etl", RunID: "manual__1", RunState: domain.DagRunStateSuccess, TaskState: domain.TaskStateNone, Count: 1},
		},
	}
	srv := dagListCountsServer(nil, store)
	id := strconv.FormatUint(uint64(lightRunID("etl", "manual__1")), 10)
	rec := authGet(srv, http.MethodGet, "/ui/dags/recent_task_instance_state_counts?dag_run_ids="+id, "")
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d: %s", rec.Code, rec.Body.String())
	}
	if !reflect.DeepEqual(store.gotDags, []string{"etl"}) || !reflect.DeepEqual(store.gotKeys, []string{"etl/manual__1"}) {
		t.Errorf("store asked for dags %v keys %v, want etl only", store.gotDags, store.gotKeys)
	}
	var got dagsRecentTICountsDTO
	decodeJSON(t, rec.Body.Bytes(), &got)
	want := []dagRecentTICountsDTO{{DagID: "etl", RunIDs: []string{"manual__1"}, StateCounts: map[string]int{"success": 3, noStatusKey: 1}}}
	if !reflect.DeepEqual(got.Dags, want) {
		t.Errorf("dags = %+v, want %+v", got.Dags, want)
	}
}

func TestRecentTaskCountsPreferTheRunningRuns(t *testing.T) {
	rows := []domain.RunTaskStateCount{
		{DagID: "etl", RunID: "a", RunState: domain.DagRunStateRunning, TaskState: domain.TaskStateRunning, Count: 1},
		{DagID: "etl", RunID: "b", RunState: domain.DagRunStateRunning, TaskState: domain.TaskStateSuccess, Count: 2},
		{DagID: "etl", RunID: "c", RunState: domain.DagRunStateFailed, TaskState: domain.TaskStateFailed, Count: 5},
		{DagID: "idle", RunID: "z", RunState: domain.DagRunStateQueued, Count: 0},
	}
	got := recentTICounts([]string{"etl", "idle"}, rows)
	want := []dagRecentTICountsDTO{
		{DagID: "etl", RunIDs: []string{"a", "b"}, StateCounts: map[string]int{"running": 1, "success": 2}},
		{DagID: "idle", RunIDs: []string{"z"}, StateCounts: map[string]int{}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %+v, want %+v", got, want)
	}
}

func TestRecentTaskCountsRefuseANonIntegerID(t *testing.T) {
	srv := dagListCountsServer(nil, &fakeDagListCounts{})
	rec := authGet(srv, http.MethodGet, "/ui/dags/recent_task_instance_state_counts?dag_run_ids=abc", "")
	if rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("status %d, want 422", rec.Code)
	}
}

func TestTimetableTypesFilterAndPage(t *testing.T) {
	store := &fakeDagListCounts{types: []string{"ContinuousTimetable", "CronTriggerTimetable", "NullTimetable"}}
	srv := dagListCountsServer(nil, store)
	rec := authGet(srv, http.MethodGet, "/ui/dags/timetable_types?timetable_type_prefix_pattern=C&limit=1&offset=1", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d: %s", rec.Code, rec.Body.String())
	}
	var got dagTimetableTypesDTO
	decodeJSON(t, rec.Body.Bytes(), &got)
	if got.TotalEntries != 2 || !reflect.DeepEqual(got.TimetableTypes, []string{"CronTriggerTimetable"}) {
		t.Errorf("got %+v", got)
	}
}

func TestDagListForwardsTheTimetableFilter(t *testing.T) {
	repo := &fakeDagRepo{dags: []domain.DAG{{DagID: "etl"}}}
	srv := newTestServer(Dependencies{
		Observability: ObservabilityDeps{Logger: discardLogger()},
		Server:        ServerDeps{CORSOrigins: []string{"*"}},
		Auth: AuthDeps{
			Authenticator: &fakeAuthn{user: &auth.User{ID: "u1", TenantID: "default", Roles: []string{"admin"}}},
			RateLimiter:   auth.NewRateLimiter(100, time.Minute),
		},
		Stores: StoreDeps{Dags: repo, LatestRuns: &fakeLatestRuns{}},
	})
	for _, path := range []string{"/ui/dags", "/api/v2/dags"} {
		repo.gotFilter = domain.DagFilter{}
		rec := authGet(srv, http.MethodGet, path+"?timetable_type=NullTimetable&timetable_type=OnceTimetable", "")
		if rec.Code != http.StatusOK {
			t.Fatalf("%s status %d", path, rec.Code)
		}
		if want := []string{"NullTimetable", "OnceTimetable"}; !reflect.DeepEqual(repo.gotFilter.TimetableTypes, want) {
			t.Errorf("%s forwarded %v, want %v", path, repo.gotFilter.TimetableTypes, want)
		}
	}
}

func TestFoldersAnswerTheBundleRootOnlyWhenDagsExist(t *testing.T) {
	for _, tc := range []struct {
		dags []domain.DAG
		want int
	}{{nil, 0}, {[]domain.DAG{{DagID: "etl"}}, 1}} {
		srv := dagListCountsServer(tc.dags, &fakeDagListCounts{})
		rec := authGet(srv, http.MethodGet, "/ui/dags/folders", "")
		if rec.Code != http.StatusOK {
			t.Fatalf("status %d", rec.Code)
		}
		var got dagFoldersDTO
		decodeJSON(t, rec.Body.Bytes(), &got)
		if got.TotalEntries != tc.want || len(got.Folders) != tc.want {
			t.Errorf("%d dags: got %+v", len(tc.dags), got)
		}
		if tc.want == 1 && (got.Folders[0].BundleName != dagBundleName || got.Folders[0].Folder != "") {
			t.Errorf("folder = %+v, want the bundle root", got.Folders[0])
		}
	}
}
