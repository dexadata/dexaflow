package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/dexadata/dexaflow/internal/aggcache"
	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/domain"
)

// countingSummary counts the reads of the grid's task instances and records
// the tenant of each.
type countingSummary struct {
	tis     []domain.TaskInstance
	reads   atomic.Int64
	mu      sync.Mutex
	tenants []string
}

func (f *countingSummary) TaskInstancesForRuns(_ context.Context, tenant, _ string, _ []string) ([]domain.TaskInstance, error) {
	f.reads.Add(1)
	f.mu.Lock()
	f.tenants = append(f.tenants, tenant)
	f.mu.Unlock()
	return f.tis, nil
}

func sharedSummariesServer(reader TaskSummaryReader, tenant string, cache GridSummaryCache) *gin.Engine {
	return sharedVersionedSummariesServer(reader, nil, nil, tenant, cache)
}

func sharedVersionedSummariesServer(reader TaskSummaryReader, runs DagRunRepository, versions DagVersionLister, tenant string, cache GridSummaryCache) *gin.Engine {
	return newTestServer(Dependencies{
		Observability: ObservabilityDeps{Logger: discardLogger()},
		Server:        ServerDeps{CORSOrigins: []string{"*"}},
		Auth: AuthDeps{
			Authenticator: &fakeAuthn{user: &auth.User{ID: "u1", TenantID: tenant, Roles: []string{"admin"}}},
			RateLimiter:   auth.NewRateLimiter(1000, time.Minute),
		},
		UI:     UIDeps{GridSummaries: cache},
		Stores: StoreDeps{TaskSummary: reader, DagRuns: runs, DagVersions: versions},
	})
}

func memoryGridCache(ttl time.Duration) GridSummaryCache {
	c := aggcache.New(aggcache.NewMemoryStore(), ttl, nil, nil)
	return func(ctx context.Context, key string, load func(context.Context) (GridSummaries, error)) (GridSummaries, error) {
		return aggcache.Load(ctx, c, "grid_summaries", key, load)
	}
}

// TestTISummariesSharedAcrossPolls pins #2737: fifty polls of one DAG's grid
// within the TTL read the database once, and each gets the same body and ETag
// as an uncached poll.
func TestTISummariesSharedAcrossPolls(t *testing.T) {
	reader := &countingSummary{tis: []domain.TaskInstance{
		{RunID: "r1", TaskID: "a", TryNumber: 1, State: domain.TaskStateSuccess},
		{RunID: "r2", TaskID: "a", TryNumber: 1, State: domain.TaskStateRunning},
	}}
	cache := memoryGridCache(time.Minute)
	srv := sharedSummariesServer(reader, "default", cache)
	plain := authGet(sharedSummariesServer(&countingSummary{tis: reader.tis}, "default", nil), http.MethodGet, "/ui/grid/ti_summaries/etl?run_ids=r1,r2", "")

	for i := range 50 {
		rec := authGet(srv, http.MethodGet, "/ui/grid/ti_summaries/etl?run_ids=r1,r2", "")
		if rec.Code != http.StatusOK {
			t.Fatalf("poll %d: status %d", i, rec.Code)
		}
		if rec.Header().Get("ETag") != plain.Header().Get("ETag") {
			t.Fatalf("poll %d: ETag %q, uncached %q", i, rec.Header().Get("ETag"), plain.Header().Get("ETag"))
		}
		if got, want := len(decodeNDJSON(t, rec.Body.String())), 2; got != want {
			t.Fatalf("poll %d: %d records, want %d", i, got, want)
		}
	}
	if n := reader.reads.Load(); n != 1 {
		t.Errorf("50 polls read the database %d times, want 1", n)
	}

	// A conditional poll served from the cache still answers 304.
	cond := authGetWithHeader(srv, "/ui/grid/ti_summaries/etl?run_ids=r1,r2", "If-None-Match", plain.Header().Get("ETag"))
	if cond.Code != http.StatusNotModified {
		t.Errorf("conditional poll status = %d, want 304", cond.Code)
	}

	// Another run set is another key.
	authGet(srv, http.MethodGet, "/ui/grid/ti_summaries/etl?run_ids=r1", "")
	if n := reader.reads.Load(); n != 2 {
		t.Errorf("a different run set reads = %d, want 2", n)
	}
}

// TestTISummariesCacheKeyNamesTheTenant pins that a cached grid never crosses
// tenants: the same DAG and run ids under another tenant read again.
func TestTISummariesCacheKeyNamesTheTenant(t *testing.T) {
	reader := &countingSummary{tis: []domain.TaskInstance{{RunID: "r1", TaskID: "a", TryNumber: 1, State: domain.TaskStateSuccess}}}
	cache := memoryGridCache(time.Minute)
	authGet(sharedSummariesServer(reader, "acme", cache), http.MethodGet, "/ui/grid/ti_summaries/etl?run_ids=r1", "")
	authGet(sharedSummariesServer(reader, "globex", cache), http.MethodGet, "/ui/grid/ti_summaries/etl?run_ids=r1", "")
	if n := reader.reads.Load(); n != 2 {
		t.Fatalf("two tenants read %d times, want 2", n)
	}
	if reader.tenants[0] == reader.tenants[1] {
		t.Errorf("both reads ran for tenant %q", reader.tenants[0])
	}
}

func TestGridSummaryKeySeparatesRunSets(t *testing.T) {
	a := gridSummaryKey("t", "d", []string{"ab", "c"})
	b := gridSummaryKey("t", "d", []string{"a", "bc"})
	if a == b {
		t.Error("run sets that concatenate alike must not share a key")
	}
	if gridSummaryKey("t", "d:x", nil) == gridSummaryKey("t:d", "x", nil) {
		t.Error("a colon in the DAG id must not collide with the tenant separator")
	}
}

func authGetWithHeader(srv *gin.Engine, path, name, value string) *httptest.ResponseRecorder {
	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, path, http.NoBody)
	req.Header.Set("Authorization", "Bearer token")
	req.Header.Set(name, value)
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	return rec
}

// TestTISummariesBrowserThatWroteReadsPastTheCache pins the read-your-writes
// rule (#289, #2331): the refetch of a browser that just marked or cleared a
// task gets the new state, not the cached one.
func TestTISummariesBrowserThatWroteReadsPastTheCache(t *testing.T) {
	reader := &countingSummary{tis: []domain.TaskInstance{{RunID: "r1", TaskID: "a", TryNumber: 1, State: domain.TaskStateSuccess}}}
	srv := sharedSummariesServer(reader, "default", memoryGridCache(time.Minute))
	authGet(srv, http.MethodGet, "/ui/grid/ti_summaries/etl?run_ids=r1", "")
	reader.tis = []domain.TaskInstance{{RunID: "r1", TaskID: "a", TryNumber: 1, State: domain.TaskStateFailed}}

	rec := authGetWithHeader(srv, "/ui/grid/ti_summaries/etl?run_ids=r1", "Cookie", recentWriteCookie+"=1")
	recs := decodeNDJSON(t, rec.Body.String())
	if len(recs) != 1 || len(recs[0].TaskInstances) != 1 || recs[0].TaskInstances[0].State == nil || *recs[0].TaskInstances[0].State != "failed" {
		t.Fatalf("the browser that wrote got %s, want the new failed state", rec.Body.String())
	}
	if n := reader.reads.Load(); n != 2 {
		t.Errorf("reads = %d, want the write's refetch to read the database", n)
	}
}

// TestTISummariesCachedBodyIsTheUncachedBody pins the store's JSON round trip:
// times in a zone of their own, null states, version numbers and request
// order come back byte for byte.
func TestTISummariesCachedBodyIsTheUncachedBody(t *testing.T) {
	zone := time.FixedZone("BRT", -3*3600)
	start := time.Date(2026, 12, 15, 9, 30, 0, 123456789, zone)
	end := start.Add(90 * time.Second)
	tis := []domain.TaskInstance{
		{RunID: "r2", TaskID: "a", TryNumber: 2, State: domain.TaskStateSuccess, StartedAt: &start, EndedAt: &end},
		{RunID: "r1", TaskID: "a", TryNumber: 1, State: domain.TaskStateNone},
	}
	runs := &fakeRunRepo{runs: []domain.DagRun{{RunID: "r1", Version: "v1"}, {RunID: "r2", Version: "v2"}}}
	versions := &fakeVersionLister{versions: []domain.DagVersion{{ID: "b", VersionNumber: 2, Version: "v2"}, {ID: "a", VersionNumber: 1, Version: "v1"}}}
	plain := authGet(sharedVersionedSummariesServer(&countingSummary{tis: tis}, runs, versions, "default", nil), http.MethodGet, "/ui/grid/ti_summaries/etl?run_ids=r2,r1", "")

	srv := sharedVersionedSummariesServer(&countingSummary{tis: tis}, runs, versions, "default", memoryGridCache(time.Minute))
	authGet(srv, http.MethodGet, "/ui/grid/ti_summaries/etl?run_ids=r2,r1", "")
	cached := authGet(srv, http.MethodGet, "/ui/grid/ti_summaries/etl?run_ids=r2,r1", "")
	if cached.Body.String() != plain.Body.String() {
		t.Errorf("cached body\n%s\nuncached body\n%s", cached.Body.String(), plain.Body.String())
	}
	if cached.Header().Get("ETag") != plain.Header().Get("ETag") {
		t.Errorf("cached ETag %q, uncached %q", cached.Header().Get("ETag"), plain.Header().Get("ETag"))
	}
	if gridSummaryKey("default", "etl", []string{"r2", "r1"}) == gridSummaryKey("default", "etl", []string{"r1", "r2"}) {
		t.Error("two orders of one run set give two bodies, so they need two keys")
	}
}

// failingSummary fails its first read and then succeeds.
type failingSummary struct{ calls atomic.Int64 }

func (f *failingSummary) TaskInstancesForRuns(context.Context, string, string, []string) ([]domain.TaskInstance, error) {
	if f.calls.Add(1) == 1 {
		return nil, domain.ErrNotFound
	}
	return []domain.TaskInstance{{RunID: "r1", TaskID: "a", TryNumber: 1, State: domain.TaskStateSuccess}}, nil
}

func TestTISummariesDoesNotCacheAFailedRead(t *testing.T) {
	srv := sharedSummariesServer(&failingSummary{}, "default", memoryGridCache(time.Minute))
	if rec := authGet(srv, http.MethodGet, "/ui/grid/ti_summaries/etl?run_ids=r1", ""); rec.Code != http.StatusNotFound {
		t.Fatalf("first poll = %d, want 404", rec.Code)
	}
	if rec := authGet(srv, http.MethodGet, "/ui/grid/ti_summaries/etl?run_ids=r1", ""); rec.Code != http.StatusOK {
		t.Fatalf("second poll = %d, want the read retried", rec.Code)
	}
}

// TestRecentWriteCookieFollowsTheSessionCookie pins that the write mark is
// Secure exactly when the session cookie is, so an install served over plain
// http (auth.session_cookie_insecure) keeps it.
func TestRecentWriteCookieFollowsTheSessionCookie(t *testing.T) {
	for _, insecure := range []bool{false, true} {
		r := gin.New()
		r.Use(PrimaryReadsAfterWrites(insecure))
		r.POST("/w", func(c *gin.Context) { c.Status(http.StatusNoContent) })
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/w", http.NoBody))
		cookies := rec.Result().Cookies()
		if len(cookies) != 1 || cookies[0].Name != recentWriteCookie {
			t.Fatalf("insecure=%v: cookies %v", insecure, cookies)
		}
		if cookies[0].Secure == insecure || !cookies[0].HttpOnly || cookies[0].SameSite != http.SameSiteLaxMode {
			t.Errorf("insecure=%v: cookie %+v", insecure, cookies[0])
		}
	}
}
