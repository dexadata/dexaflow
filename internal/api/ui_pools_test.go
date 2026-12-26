package api

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/domain"
)

type fakePoolStore struct {
	pools map[string]domain.Pool
	usage map[string]domain.PoolUsage
}

func (f *fakePoolStore) ListPools(_ context.Context, _ string, _, _ int) ([]domain.Pool, int, error) {
	out := make([]domain.Pool, 0, len(f.pools))
	for _, p := range f.pools {
		out = append(out, p)
	}
	return out, len(out), nil
}

func (f *fakePoolStore) GetPool(_ context.Context, _, name string) (domain.Pool, error) {
	if p, ok := f.pools[name]; ok {
		return p, nil
	}
	return domain.Pool{}, ErrNotFound
}

func (f *fakePoolStore) SetPool(_ context.Context, _ string, p domain.Pool) error {
	if f.pools == nil {
		f.pools = map[string]domain.Pool{}
	}
	f.pools[p.Name] = p
	return nil
}

func (f *fakePoolStore) DeletePool(_ context.Context, _, name string) error {
	p, ok := f.pools[name]
	if !ok {
		return domain.ErrNotFound
	}
	if p.IsDefault {
		return domain.ErrConflict
	}
	delete(f.pools, name)
	return nil
}

func (f *fakePoolStore) PoolSlotUsage(_ context.Context, _ string) (map[string]domain.PoolUsage, error) {
	return f.usage, nil
}

func poolServer(store PoolStore, pools bool, roles ...string) *gin.Engine {
	if len(roles) == 0 {
		roles = []string{"admin"}
	}
	return newTestServer(Dependencies{
		Observability: ObservabilityDeps{
			Logger: discardLogger(),
		},
		Server: ServerDeps{
			CORSOrigins: []string{"*"},
			Pools:       pools,
		},
		Auth: AuthDeps{
			Authenticator: &fakeAuthn{user: &auth.User{ID: "u1", TenantID: "default", Roles: roles}},
			RateLimiter:   auth.NewRateLimiter(100, time.Minute),
		},
		Stores: StoreDeps{
			Pools: store,
		},
	})
}

// TestPoolCRUDLifecycle exercises create → get → patch → delete against the
// Pro-gated endpoint (ADR 0053 Stage 3).
func TestPoolCRUDLifecycle(t *testing.T) {
	store := &fakePoolStore{pools: map[string]domain.Pool{}}
	srv := poolServer(store, true)

	rec := authGet(srv, http.MethodPost, "/api/v2/pools", `{"name":"etl","slots":5,"description":"batch"}`)
	if rec.Code != http.StatusCreated {
		t.Fatalf("create = %d (%s)", rec.Code, rec.Body.String())
	}
	if store.pools["etl"].Slots != 5 {
		t.Errorf("store slots = %d, want 5", store.pools["etl"].Slots)
	}

	rec = authGet(srv, http.MethodGet, "/api/v2/pools/etl", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("get = %d", rec.Code)
	}
	var dto poolDTO
	if err := json.Unmarshal(rec.Body.Bytes(), &dto); err != nil {
		t.Fatal(err)
	}
	if dto.Name != "etl" || dto.Slots != 5 {
		t.Errorf("unexpected pool dto: %+v", dto)
	}

	rec = authGet(srv, http.MethodPatch, "/api/v2/pools/etl", `{"slots":9}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("patch = %d (%s)", rec.Code, rec.Body.String())
	}
	if store.pools["etl"].Slots != 9 {
		t.Errorf("after patch slots = %d, want 9", store.pools["etl"].Slots)
	}

	if rec := authGet(srv, http.MethodDelete, "/api/v2/pools/etl", ""); rec.Code != http.StatusNoContent {
		t.Errorf("delete = %d", rec.Code)
	}
	if rec := authGet(srv, http.MethodGet, "/api/v2/pools/etl", ""); rec.Code != http.StatusNotFound {
		t.Errorf("get missing = %d, want 404", rec.Code)
	}
}

// TestPoolResponseAirflowSlotAccounting: the collection reports occupied/open
// slots the Airflow UI renders — occupied = running+queued, open = slots−occupied.
func TestPoolResponseAirflowSlotAccounting(t *testing.T) {
	store := &fakePoolStore{
		pools: map[string]domain.Pool{"default_pool": {Name: "default_pool", Slots: 4, IsDefault: true}},
		usage: map[string]domain.PoolUsage{"default_pool": {Running: 2, Queued: 1, Scheduled: 3}},
	}
	rec := authGet(poolServer(store, true), http.MethodGet, "/api/v2/pools", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("list = %d", rec.Code)
	}
	var col poolCollectionDTO
	if err := json.Unmarshal(rec.Body.Bytes(), &col); err != nil {
		t.Fatal(err)
	}
	if len(col.Pools) != 1 {
		t.Fatalf("got %d pools, want 1", len(col.Pools))
	}
	p := col.Pools[0]
	if p.OccupiedSlots != 3 || p.OpenSlots != 1 || p.RunningSlots != 2 || p.QueuedSlots != 1 || p.ScheduledSlots != 3 {
		t.Errorf("slot accounting wrong: %+v", p)
	}
}

// TestPoolMutationsAreAdminGated: a viewer (no write:pool) cannot create, update,
// or delete pools — the same admin gate connections and variables use.
func TestPoolMutationsAreAdminGated(t *testing.T) {
	store := &fakePoolStore{pools: map[string]domain.Pool{"etl": {Name: "etl", Slots: 1}}}
	srv := poolServer(store, true, "viewer")
	cases := []struct{ method, path, body string }{
		{http.MethodPost, "/api/v2/pools", `{"name":"x","slots":1}`},
		{http.MethodPatch, "/api/v2/pools/etl", `{"slots":2}`},
		{http.MethodDelete, "/api/v2/pools/etl", ""},
	}
	for _, tc := range cases {
		if rec := authGet(srv, tc.method, tc.path, tc.body); rec.Code != http.StatusForbidden {
			t.Errorf("%s %s = %d, want 403 (admin-gated)", tc.method, tc.path, rec.Code)
		}
	}
}

// TestPoolsLiteServesEmptyStub is the Lite-safety lock at the API surface: on a
// non-Pro edition the real CRUD is NOT mounted — GET returns the graceful empty
// collection (so the Pools screen renders) and a write is not routed.
func TestPoolsLiteServesEmptyStub(t *testing.T) {
	store := &fakePoolStore{pools: map[string]domain.Pool{"etl": {Name: "etl", Slots: 1}}}
	srv := poolServer(store, false)

	rec := authGet(srv, http.MethodGet, "/api/v2/pools", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("lite list = %d", rec.Code)
	}
	var col poolCollectionDTO
	if err := json.Unmarshal(rec.Body.Bytes(), &col); err != nil {
		t.Fatal(err)
	}
	if len(col.Pools) != 0 || col.TotalEntries != 0 {
		t.Errorf("lite pools must be an empty stub, got %+v", col)
	}
	// The real create route is not mounted on Lite.
	if rec := authGet(srv, http.MethodPost, "/api/v2/pools", `{"name":"x","slots":1}`); rec.Code == http.StatusCreated {
		t.Errorf("lite POST /pools must not create (got %d)", rec.Code)
	}
}

// TestPoolDeleteDefaultRejected: the implicit default pool cannot be deleted
// (Airflow parity) — the store's conflict surfaces as 409.
func TestPoolDeleteDefaultRejected(t *testing.T) {
	store := &fakePoolStore{pools: map[string]domain.Pool{
		"default_pool": {Name: "default_pool", Slots: 128, IsDefault: true},
	}}
	rec := authGet(poolServer(store, true), http.MethodDelete, "/api/v2/pools/default_pool", "")
	if rec.Code != http.StatusConflict {
		t.Errorf("delete default_pool = %d, want 409", rec.Code)
	}
}

// TestPoolCreateRequiresNameAndSlots: a create missing required fields is a 400.
func TestPoolCreateRequiresNameAndSlots(t *testing.T) {
	srv := poolServer(&fakePoolStore{pools: map[string]domain.Pool{}}, true)
	if rec := authGet(srv, http.MethodPost, "/api/v2/pools", `{"description":"no name or slots"}`); rec.Code != http.StatusBadRequest {
		t.Errorf("create without name/slots = %d, want 400", rec.Code)
	}
}

// readOnlyPoolServer is poolServer with Dependencies.PoolsReadOnly set: the
// tenant-facing pool API serves reads only, whatever role the caller holds.
func readOnlyPoolServer(store PoolStore, user *auth.User) *gin.Engine {
	return newTestServer(Dependencies{
		Observability: ObservabilityDeps{
			Logger: discardLogger(),
		},
		Server: ServerDeps{
			CORSOrigins:   []string{"*"},
			Pools:         true,
			PoolsReadOnly: true,
		},
		Auth: AuthDeps{
			Authenticator: &fakeAuthn{user: user},
			RateLimiter:   auth.NewRateLimiter(100, time.Minute),
		},
		Stores: StoreDeps{
			Pools: store,
		},
	})
}

// poolUser builds a tenant user holding role and the pool permissions the role
// ladder (migration 025) grants it: operator gets read+write, viewer read only.
// admin needs none, the role itself is the wildcard.
func poolUser(role string) *auth.User {
	u := &auth.User{ID: "u1", TenantID: "default", Roles: []string{role}}
	switch role {
	case "operator":
		u.Permissions = []auth.Permission{{Action: "read", Resource: "pool"}, {Action: "write", Resource: "pool"}}
	case "viewer":
		u.Permissions = []auth.Permission{{Action: "read", Resource: "pool"}}
	}
	return u
}

// TestPoolsReadOnlyRejectsEveryWrite: with server.pools_read_only on, no tenant
// role can create, resize, or delete a pool through the tenant-facing API, and
// that includes the tenant admin. On an engine shared by many tenants a tenant
// admin is still a tenant: it could grant itself any role, so a lock that only
// held for non-admins would not protect a slot budget the platform operator set.
// The refusal is a 403 with a stable detail, and the store is never touched.
func TestPoolsReadOnlyRejectsEveryWrite(t *testing.T) {
	cases := []struct{ method, path, body string }{
		{http.MethodPost, "/api/v2/pools", `{"name":"x","slots":1000}`},
		{http.MethodPatch, "/api/v2/pools/default_pool", `{"slots":1000}`},
		{http.MethodPatch, "/api/v2/pools/etl", `{"description":"only text"}`},
		{http.MethodDelete, "/api/v2/pools/etl", ""},
	}
	for _, role := range []string{"admin", "operator"} {
		store := &fakePoolStore{pools: map[string]domain.Pool{
			"default_pool": {Name: "default_pool", Slots: 4, IsDefault: true},
			"etl":          {Name: "etl", Slots: 2},
		}}
		srv := readOnlyPoolServer(store, poolUser(role))
		for _, tc := range cases {
			rec := authGet(srv, tc.method, tc.path, tc.body)
			if rec.Code != http.StatusForbidden {
				t.Errorf("%s: %s %s = %d, want 403 (pools read-only)", role, tc.method, tc.path, rec.Code)
				continue
			}
			var p Problem
			if err := json.Unmarshal(rec.Body.Bytes(), &p); err != nil {
				t.Fatalf("%s: %s %s: body is not a problem: %v", role, tc.method, tc.path, err)
			}
			if p.Detail != PoolsReadOnlyDetail {
				t.Errorf("%s: %s %s detail = %q, want %q", role, tc.method, tc.path, p.Detail, PoolsReadOnlyDetail)
			}
		}
		if len(store.pools) != 2 || store.pools["default_pool"].Slots != 4 || store.pools["etl"].Slots != 2 {
			t.Errorf("%s: read-only pool API changed the store: %+v", role, store.pools)
		}
	}
}

// TestPoolsReadOnlyKeepsReads: the lock covers writes only. Listing and reading
// a pool still work under the usual read:pool permission, so the Pools screen
// keeps showing the slots the platform operator set.
func TestPoolsReadOnlyKeepsReads(t *testing.T) {
	store := &fakePoolStore{pools: map[string]domain.Pool{
		"default_pool": {Name: "default_pool", Slots: 4, IsDefault: true},
	}}
	srv := readOnlyPoolServer(store, poolUser("operator"))
	if rec := authGet(srv, http.MethodGet, "/api/v2/pools", ""); rec.Code != http.StatusOK {
		t.Errorf("list under read-only = %d, want 200", rec.Code)
	}
	rec := authGet(srv, http.MethodGet, "/api/v2/pools/default_pool", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("get under read-only = %d, want 200", rec.Code)
	}
	var got poolDTO
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got.Slots != 4 {
		t.Errorf("default_pool slots = %d, want 4", got.Slots)
	}
}

// TestPoolsReadOnlyStillPermissionGated: the lock does not widen anything. A
// caller without write:pool still gets the permission 403 it got before, so the
// response a viewer sees is unchanged whether or not the lock is on.
func TestPoolsReadOnlyStillPermissionGated(t *testing.T) {
	store := &fakePoolStore{pools: map[string]domain.Pool{}}
	srv := readOnlyPoolServer(store, poolUser("viewer"))
	rec := authGet(srv, http.MethodPost, "/api/v2/pools", `{"name":"x","slots":1}`)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("viewer POST under read-only = %d, want 403", rec.Code)
	}
	var p Problem
	if err := json.Unmarshal(rec.Body.Bytes(), &p); err != nil {
		t.Fatal(err)
	}
	if p.Detail != "missing permission write:pool" {
		t.Errorf("viewer detail = %q, want the unchanged permission refusal", p.Detail)
	}
}

// TestPoolsReadOnlyChargesUndefinedPoolUsageToDefaultPool: under the lock the
// scheduler admits a task naming an undefined pool against default_pool, so the
// Pools screen counts its occupancy there too, and the undefined name is not
// shown as a pool of its own. Without the lock nothing is folded.
func TestPoolsReadOnlyChargesUndefinedPoolUsageToDefaultPool(t *testing.T) {
	newStore := func() *fakePoolStore {
		return &fakePoolStore{
			pools: map[string]domain.Pool{
				domain.DefaultPoolName: {Name: domain.DefaultPoolName, Slots: 4, IsDefault: true},
				"batch":                {Name: "batch", Slots: 2},
			},
			usage: map[string]domain.PoolUsage{
				domain.DefaultPoolName: {Running: 1},
				"made-up":              {Running: 2, Queued: 1},
				"batch":                {Running: 1},
			},
		}
	}
	get := func(srv *gin.Engine, name string) poolDTO {
		t.Helper()
		rec := authGet(srv, http.MethodGet, "/api/v2/pools/"+name, "")
		var p poolDTO
		if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &p) != nil {
			t.Fatalf("GET %s = %d %s", name, rec.Code, rec.Body.String())
		}
		return p
	}

	locked := readOnlyPoolServer(newStore(), &auth.User{ID: "u1", TenantID: "default", Roles: []string{"admin"}})
	if p := get(locked, domain.DefaultPoolName); p.OccupiedSlots != 4 || p.OpenSlots != 0 {
		t.Errorf("locked default_pool = %+v, want 4 occupied (1 own + 3 from made-up), 0 open", p)
	}
	if p := get(locked, "batch"); p.OccupiedSlots != 1 {
		t.Errorf("locked batch = %+v, want its own 1 occupied", p)
	}
	rec := authGet(locked, http.MethodGet, "/api/v2/pools", "")
	if strings.Contains(rec.Body.String(), "made-up") {
		t.Errorf("list shows the undefined pool: %s", rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), `"occupied_slots":4`) {
		t.Errorf("list does not fold made-up into default_pool: %s", rec.Body.String())
	}

	open := poolServer(newStore(), true)
	if p := get(open, domain.DefaultPoolName); p.OccupiedSlots != 1 {
		t.Errorf("unlocked default_pool = %+v, want its own 1 occupied", p)
	}
}

// TestPoolResponseCarriesNullTeamName: Airflow 3.2.1 PoolResponse has a
// team_name field and the bundled Pools page renders it unless it is null, so a
// pool without the field shows "(undefined)" after its name. Dexaflow has no
// teams: the list and the single-pool responses carry "team_name": null.
func TestPoolResponseCarriesNullTeamName(t *testing.T) {
	store := &fakePoolStore{pools: map[string]domain.Pool{"etl": {Name: "etl", Slots: 8}}}
	srv := poolServer(store, true)

	rec := authGet(srv, http.MethodGet, "/api/v2/pools", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("list = %d (%s)", rec.Code, rec.Body.String())
	}
	var col struct {
		Pools []map[string]json.RawMessage `json:"pools"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &col); err != nil {
		t.Fatal(err)
	}
	if len(col.Pools) != 1 {
		t.Fatalf("got %d pools, want 1", len(col.Pools))
	}
	assertNullTeamName(t, "list", col.Pools[0])

	rec = authGet(srv, http.MethodGet, "/api/v2/pools/etl", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("get = %d (%s)", rec.Code, rec.Body.String())
	}
	var one map[string]json.RawMessage
	if err := json.Unmarshal(rec.Body.Bytes(), &one); err != nil {
		t.Fatal(err)
	}
	assertNullTeamName(t, "get", one)
}

func assertNullTeamName(t *testing.T, where string, pool map[string]json.RawMessage) {
	t.Helper()
	raw, ok := pool["team_name"]
	if !ok {
		t.Fatalf("%s: pool has no team_name field: %v", where, pool)
	}
	if string(raw) != "null" {
		t.Errorf("%s: team_name = %s, want null", where, raw)
	}
}

// TestPoolPatchHonorsUpdateMask: a PATCH limited by update_mask keeps the
// fields outside it; before, a slots-only PATCH cleared the description.
func TestPoolPatchHonorsUpdateMask(t *testing.T) {
	store := &fakePoolStore{pools: map[string]domain.Pool{"etl": {Name: "etl", Slots: 5, Description: "batch"}}}
	srv := poolServer(store, true)
	rec := authGet(srv, http.MethodPatch, "/api/v2/pools/etl?update_mask=slots", `{"name":"etl","slots":9,"description":""}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("patch = %d (%s)", rec.Code, rec.Body.String())
	}
	if got := store.pools["etl"]; got.Slots != 9 || got.Description != "batch" {
		t.Errorf("update_mask=slots wrote %+v", got)
	}
	rec = authGet(srv, http.MethodPatch, "/api/v2/pools/etl?update_mask=description", `{"name":"etl","slots":1,"description":"nightly"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("patch = %d (%s)", rec.Code, rec.Body.String())
	}
	if got := store.pools["etl"]; got.Slots != 9 || got.Description != "nightly" {
		t.Errorf("update_mask=description wrote %+v", got)
	}
}

// TestUndefinedConnectionPoolUsageCountsInDefaultPool: the scheduler admits
// the readers of a connection pool the tenant has not defined against
// default_pool even without the lock (ADR 0128 item 4), so the Pools screen
// counts their occupancy there too. A defined connection pool keeps its own,
// and another undefined pool is still not folded without the lock.
func TestUndefinedConnectionPoolUsageCountsInDefaultPool(t *testing.T) {
	store := &fakePoolStore{
		pools: map[string]domain.Pool{
			domain.DefaultPoolName:               {Name: domain.DefaultPoolName, Slots: 8, IsDefault: true},
			domain.ConnectionPoolName("pg_main"): {Name: domain.ConnectionPoolName("pg_main"), Slots: 4},
		},
		usage: map[string]domain.PoolUsage{
			domain.DefaultPoolName:                 {Running: 1},
			domain.ConnectionPoolName("pg_main"):   {Running: 2},
			domain.ConnectionPoolName("mysql_crm"): {Running: 3, Queued: 1},
			"made-up":                              {Running: 5},
		},
	}
	srv := poolServer(store, true)
	get := func(name string) poolDTO {
		t.Helper()
		rec := authGet(srv, http.MethodGet, "/api/v2/pools/"+name, "")
		var p poolDTO
		if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &p) != nil {
			t.Fatalf("GET %s = %d %s", name, rec.Code, rec.Body.String())
		}
		return p
	}
	if p := get(domain.DefaultPoolName); p.OccupiedSlots != 5 {
		t.Errorf("default_pool = %+v, want 5 occupied (1 own + 4 from the undefined connection pool)", p)
	}
	if p := get(domain.ConnectionPoolName("pg_main")); p.OccupiedSlots != 2 {
		t.Errorf("defined connection pool = %+v, want its own 2 occupied", p)
	}
}
