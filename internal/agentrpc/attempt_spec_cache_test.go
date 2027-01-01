package agentrpc

import (
	"context"
	"errors"
	"reflect"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/xcom"
	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// countingStore counts task spec loads so a test can assert how often an
// attempt's RPCs reach the database.
type countingStore struct {
	fakeStore
	loads atomic.Int64
}

func (s *countingStore) TaskSpec(ctx context.Context, id auth.AgentIdentity) (TaskSpec, error) {
	s.loads.Add(1)
	return s.fakeStore.TaskSpec(ctx, id)
}

func xcomAttemptStore() *countingStore {
	return &countingStore{fakeStore: fakeStore{spec: TaskSpec{
		Operator:         "python",
		Environment:      map[string]string{"FOO": "bar"},
		XComInputMapping: map[string][]string{"a": {"up1"}, "b": {"up2"}},
		DependsOn:        []string{"up1", "up2", "up3"},
		XComSchema:       map[string]any{"type": "object"},
	}}}
}

func xcomAttemptEntries() *fakeXCom {
	return &fakeXCom{entries: map[string]xcom.Entry{
		"xcom:acme:etl:run-1:up1:return_value": {Value: []byte(`1`)},
		"xcom:acme:etl:run-1:up2:return_value": {Value: []byte(`2`)},
		"xcom:acme:etl:run-1:up3:return_value": {Value: []byte(`3`)},
	}}
}

func ctxFor(t testing.TB, a *auth.JWTAuthenticator, id auth.AgentIdentity) context.Context {
	t.Helper()
	token, err := a.IssueAgentToken(id, time.Hour)
	if err != nil {
		t.Fatalf("IssueAgentToken: %v", err)
	}
	return metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", "Bearer "+token))
}

// runXComRPCs drives the XCom RPCs of one attempt: three upstream fetches and
// one push.
func runXComRPCs(t testing.TB, srv *Server, ctx context.Context) {
	t.Helper()
	for _, up := range []string{"up1", "up2", "up3"} {
		if _, err := srv.FetchXCom(ctx, &agentv1.FetchXComRequest{UpstreamTaskId: up}); err != nil {
			t.Fatalf("FetchXCom %s: %v", up, err)
		}
	}
	resp, err := srv.PushXCom(ctx, &agentv1.PushXComRequest{Value: []byte(`{"rows":1}`)})
	if err != nil || !resp.GetAccepted() {
		t.Fatalf("PushXCom: %v %v", resp, err)
	}
}

// TestAttemptSpecLoadedOnceForXComRPCs: every FetchXCom and PushXCom of an
// attempt used to reload and rebuild the whole task spec (a run lookup and a
// reschedule lookup each). The XCom fields they need are now loaded once per
// attempt, and GetTaskSpec seeds them.
func TestAttemptSpecLoadedOnceForXComRPCs(t *testing.T) {
	store := xcomAttemptStore()
	srv, a := newServerX(store, xcomAttemptEntries())
	ctx := ctxWithToken(t, a)

	if _, err := srv.GetTaskSpec(ctx, &agentv1.GetTaskSpecRequest{}); err != nil {
		t.Fatalf("GetTaskSpec: %v", err)
	}
	runXComRPCs(t, srv, ctx)
	runXComRPCs(t, srv, ctx)
	if got := store.loads.Load(); got != 1 {
		t.Errorf("task spec loaded %d times for one attempt, want 1", got)
	}
}

// TestAttemptSpecStillAuthorizesFromCache: a cached view keeps denying an
// upstream the task did not declare.
func TestAttemptSpecStillAuthorizesFromCache(t *testing.T) {
	store := xcomAttemptStore()
	srv, a := newServerX(store, xcomAttemptEntries())
	ctx := ctxWithToken(t, a)
	runXComRPCs(t, srv, ctx)
	if _, err := srv.FetchXCom(ctx, &agentv1.FetchXComRequest{UpstreamTaskId: "other"}); err == nil {
		t.Fatal("cached spec authorized an undeclared upstream")
	}
}

// TestGetTaskSpecAlwaysReadsTheStore: the full spec (environment, call args,
// params) is never served from the cache.
func TestGetTaskSpecAlwaysReadsTheStore(t *testing.T) {
	store := xcomAttemptStore()
	srv, a := newServerX(store, xcomAttemptEntries())
	ctx := ctxWithToken(t, a)
	for i := 0; i < 3; i++ {
		if _, err := srv.GetTaskSpec(ctx, &agentv1.GetTaskSpecRequest{}); err != nil {
			t.Fatalf("GetTaskSpec: %v", err)
		}
	}
	if got := store.loads.Load(); got != 3 {
		t.Errorf("GetTaskSpec loaded the spec %d times for 3 calls, want 3", got)
	}
}

// TestAttemptSpecCacheHoldsOnlyVersionFields pins what may be cached: the
// XCom authorization and validation fields, the branch spec and DAG task ids
// a success report is checked against (ADR 0064 D1), and the secret
// declaration the scoping policy delivers against (#3099), all read from the
// attempt's immutable dag version. Environment, call and operator args,
// params and secret values are never kept.
func TestAttemptSpecCacheHoldsOnlyVersionFields(t *testing.T) {
	typ := reflect.TypeOf(attemptSpec{})
	var got []string
	for i := 0; i < typ.NumField(); i++ {
		got = append(got, typ.Field(i).Name)
	}
	sort.Strings(got)
	want := []string{
		"Branch", "ConnectionsDeclaredOnly", "DagTaskIDs", "DeclaredConnections", "DeclaredVariables",
		"DependsOn", "VariablesDeclaredOnly", "XComAncestors", "XComInputMapping", "XComSchema",
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("attemptSpec fields = %v, want exactly %v", got, want)
	}
}

// TestSecretRPCsLoadTheSpecOncePerAttempt (#3099): an attempt's secret RPCs
// read its declaration from the cached view, so under every policy the spec
// is loaded at most once per attempt, by GetTaskSpec when it runs first, and
// what each policy delivers is unchanged.
func TestSecretRPCsLoadTheSpecOncePerAttempt(t *testing.T) {
	for _, tc := range []struct {
		policy      string
		spec        TaskSpec
		taskSpec    bool
		wantVars    int
		wantConns   int
		wantLoads   int64
		wantScopedV bool
	}{
		{policy: ScopingPermissive, taskSpec: true, wantVars: 2, wantConns: 2, wantLoads: 1},
		{policy: ScopingPermissive, taskSpec: false, wantVars: 2, wantConns: 2, wantLoads: 1},
		{policy: ScopingPermissive, spec: TaskSpec{DeclaredVariables: []string{"FOO"}}, taskSpec: true, wantVars: 1, wantConns: 2, wantLoads: 1, wantScopedV: true},
		{policy: ScopingEnforce, spec: TaskSpec{DeclaredVariables: []string{"FOO"}, DeclaredConnections: []string{"pg"}}, taskSpec: true, wantVars: 1, wantConns: 1, wantLoads: 1, wantScopedV: true},
		{policy: ScopingEnforce, spec: TaskSpec{DeclaredConnections: []string{"pg"}}, taskSpec: false, wantVars: 0, wantConns: 1, wantLoads: 1, wantScopedV: true},
		{policy: ScopingOff, spec: TaskSpec{DeclaredVariables: []string{"FOO"}}, taskSpec: false, wantVars: 2, wantConns: 2, wantLoads: 0},
	} {
		store := &countingStore{fakeStore: fakeStore{spec: tc.spec}}
		srv, a := newServer(store)
		sec := &fakeSecrets{
			vars:  map[string]string{"FOO": "bar", "BAR": "baz"},
			conns: map[string]string{"pg": "postgres://u:p@h/db", "redis": "redis://h:6379"},
		}
		srv.SetSecrets(sec, true)
		srv.SetSecretScoping(tc.policy)
		ctx := ctxWithToken(t, a)
		if tc.taskSpec {
			if _, err := srv.GetTaskSpec(ctx, &agentv1.GetTaskSpecRequest{}); err != nil {
				t.Fatalf("%s: GetTaskSpec: %v", tc.policy, err)
			}
		}
		vresp, err := srv.GetVariables(ctx, &agentv1.GetVariablesRequest{})
		if err != nil {
			t.Fatalf("%s: GetVariables: %v", tc.policy, err)
		}
		cresp, err := srv.GetConnections(ctx, &agentv1.GetConnectionsRequest{})
		if err != nil {
			t.Fatalf("%s: GetConnections: %v", tc.policy, err)
		}
		if len(vresp.Variables) != tc.wantVars || len(cresp.ConnectionUris) != tc.wantConns {
			t.Errorf("%s %+v: delivered %d variables and %d connections, want %d and %d",
				tc.policy, tc.spec, len(vresp.Variables), len(cresp.ConnectionUris), tc.wantVars, tc.wantConns)
		}
		if sec.scopedVar != tc.wantScopedV {
			t.Errorf("%s %+v: scoped variable path = %v, want %v", tc.policy, tc.spec, sec.scopedVar, tc.wantScopedV)
		}
		if got := store.loads.Load(); got != tc.wantLoads {
			t.Errorf("%s %+v (GetTaskSpec first: %v): %d spec loads, want %d", tc.policy, tc.spec, tc.taskSpec, got, tc.wantLoads)
		}
	}
}

// TestAttemptSpecScopedToTheAttempt: another try, run or tenant never reuses
// an attempt's cached view.
func TestAttemptSpecScopedToTheAttempt(t *testing.T) {
	store := xcomAttemptStore()
	srv, a := newServerX(store, xcomAttemptEntries())
	base := testIdentity()
	runXComRPCs(t, srv, ctxFor(t, a, base))

	for name, mutate := range map[string]func(*auth.AgentIdentity){
		"next try":     func(id *auth.AgentIdentity) { id.TryNumber = 2; id.TaskInstanceID = "ti-2" },
		"other tenant": func(id *auth.AgentIdentity) { id.TenantID = "globex" },
		"other run":    func(id *auth.AgentIdentity) { id.RunID = "run-2" },
		// A rail re-dispatches the same try under a new attempt_epoch (ADR
		// 0051): the new execution must not inherit the fenced one's entry.
		"next execution": func(id *auth.AgentIdentity) { id.AttemptEpoch++; id.HasAttemptEpoch = true },
	} {
		id := base
		mutate(&id)
		before := store.loads.Load()
		_, _ = srv.FetchXCom(ctxFor(t, a, id), &agentv1.FetchXComRequest{UpstreamTaskId: "up1"})
		if store.loads.Load() == before {
			t.Errorf("%s reused another attempt's cached spec", name)
		}
	}
}

// TestAttemptSpecDroppedWhenAttemptEnds: a terminal report or a reschedule
// ends the attempt, and its cached view goes with it.
func TestAttemptSpecDroppedWhenAttemptEnds(t *testing.T) {
	for name, req := range map[string]*agentv1.ReportStateRequest{
		"success":    {State: agentv1.TaskState_TASK_STATE_SUCCESS},
		"failed":     {State: agentv1.TaskState_TASK_STATE_FAILED, ExitCode: 1},
		"reschedule": {State: agentv1.TaskState_TASK_STATE_UP_FOR_RESCHEDULE, RescheduleAt: timestamppb.Now()},
	} {
		t.Run(name, func(t *testing.T) {
			store := xcomAttemptStore()
			srv, a := newServerX(store, xcomAttemptEntries())
			ctx := ctxWithToken(t, a)
			runXComRPCs(t, srv, ctx)
			if _, err := srv.ReportState(ctx, req); err != nil {
				t.Fatalf("ReportState: %v", err)
			}
			if n := srv.attemptSpecs.len(); n != 0 {
				t.Errorf("cache holds %d attempts after the attempt ended, want 0", n)
			}
		})
	}
}

// TestAttemptSpecKeptWhileRunning: a running report does not end the attempt.
func TestAttemptSpecKeptWhileRunning(t *testing.T) {
	store := xcomAttemptStore()
	srv, a := newServerX(store, xcomAttemptEntries())
	ctx := ctxWithToken(t, a)
	runXComRPCs(t, srv, ctx)
	if _, err := srv.ReportState(ctx, &agentv1.ReportStateRequest{State: agentv1.TaskState_TASK_STATE_RUNNING}); err != nil {
		t.Fatalf("ReportState: %v", err)
	}
	runXComRPCs(t, srv, ctx)
	if got := store.loads.Load(); got != 1 {
		t.Errorf("task spec loaded %d times, want 1", got)
	}
}

// TestAttemptSpecLoadErrorNotCached: a failed load is retried on the next RPC.
func TestAttemptSpecLoadErrorNotCached(t *testing.T) {
	store := xcomAttemptStore()
	store.specErr = errors.New("db down")
	srv, a := newServerX(store, xcomAttemptEntries())
	ctx := ctxWithToken(t, a)
	if _, err := srv.FetchXCom(ctx, &agentv1.FetchXComRequest{UpstreamTaskId: "up1"}); err == nil {
		t.Fatal("FetchXCom succeeded with a failing store")
	}
	store.specErr = nil
	if _, err := srv.FetchXCom(ctx, &agentv1.FetchXComRequest{UpstreamTaskId: "up1"}); err != nil {
		t.Fatalf("FetchXCom after the store recovered: %v", err)
	}
}

// TestAttemptSpecCacheBoundedAndExpires: attempts that die without reporting
// must not grow the cache forever.
func TestAttemptSpecCacheBoundedAndExpires(t *testing.T) {
	now := time.Unix(1000, 0)
	c := newAttemptSpecCache(2, time.Minute, func() time.Time { return now })
	for i := 0; i < 5; i++ {
		id := testIdentity()
		id.TryNumber = i + 1
		c.put(id, attemptSpec{})
	}
	if n := c.len(); n > 2 {
		t.Errorf("cache holds %d attempts, want at most 2", n)
	}
	id := testIdentity()
	id.TryNumber = 5
	if _, ok := c.get(id); !ok {
		t.Fatal("the newest attempt was evicted")
	}
	now = now.Add(2 * time.Minute)
	if _, ok := c.get(id); ok {
		t.Error("an expired attempt was served from the cache")
	}
}

// TestAttemptSpecCacheEvictsTheOldestPut is #1621: a full cache drops the
// entry whose last put is oldest, and a put of a cached attempt moves it to the
// back, as its expiry moves.
func TestAttemptSpecCacheEvictsTheOldestPut(t *testing.T) {
	now := time.Unix(1000, 0)
	c := newAttemptSpecCache(2, time.Minute, func() time.Time { return now })
	try := func(n int) auth.AgentIdentity {
		id := testIdentity()
		id.TryNumber = n
		return id
	}
	c.put(try(1), attemptSpec{})
	now = now.Add(time.Second)
	c.put(try(2), attemptSpec{})
	now = now.Add(time.Second)
	c.put(try(1), attemptSpec{}) // refreshed: try 2 is now the oldest
	now = now.Add(time.Second)
	c.put(try(3), attemptSpec{})

	if _, ok := c.get(try(2)); ok {
		t.Error("the oldest put survived a full cache")
	}
	for _, n := range []int{1, 3} {
		if _, ok := c.get(try(n)); !ok {
			t.Errorf("try %d was evicted, want it kept", n)
		}
	}
	c.drop(try(1))
	if n := c.len(); n != 1 {
		t.Errorf("cache holds %d attempts after a drop, want 1", n)
	}
}

// BenchmarkAttemptXComRPCs measures one attempt's spec and XCom RPCs:
// GetTaskSpec, three FetchXCom and one PushXCom. loads/attempt is the number
// of task spec loads (two Postgres queries each with the real store).
func BenchmarkAttemptXComRPCs(b *testing.B) {
	store := xcomAttemptStore()
	srv, a := newServerX(store, xcomAttemptEntries())
	ctxs := make([]context.Context, 64)
	for i := range ctxs {
		id := testIdentity()
		id.TryNumber = i + 1
		ctxs[i] = ctxFor(b, a, id)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ctx := ctxs[i%len(ctxs)]
		if _, err := srv.GetTaskSpec(ctx, &agentv1.GetTaskSpecRequest{}); err != nil {
			b.Fatal(err)
		}
		runXComRPCs(b, srv, ctx)
		if _, err := srv.ReportState(ctx, &agentv1.ReportStateRequest{State: agentv1.TaskState_TASK_STATE_SUCCESS}); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(store.loads.Load())/float64(b.N), "loads/attempt")
}

// gatedSpecStore holds the first task spec load in flight until release is
// closed, so a test can end the attempt while the load is still running.
type gatedSpecStore struct {
	*countingStore
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (s *gatedSpecStore) TaskSpec(ctx context.Context, id auth.AgentIdentity) (TaskSpec, error) {
	first := false
	s.once.Do(func() { first = true })
	if first {
		close(s.entered)
		<-s.release
	}
	return s.countingStore.TaskSpec(ctx, id)
}

// TestAttemptSpecNotResurrectedByALoadInFlight (#1616, audit finding F5): a
// spec load that started before the attempt reported its end must not put the
// entry back after the end dropped it, or the ended attempt's view lives on
// for up to attemptSpecCacheTTL. Both loaders are covered: the XCom RPCs and
// GetTaskSpec.
func TestAttemptSpecNotResurrectedByALoadInFlight(t *testing.T) {
	for name, call := range map[string]func(*Server, context.Context) error{
		"FetchXCom": func(srv *Server, ctx context.Context) error {
			_, err := srv.FetchXCom(ctx, &agentv1.FetchXComRequest{UpstreamTaskId: "up1"})
			return err
		},
		"GetTaskSpec": func(srv *Server, ctx context.Context) error {
			_, err := srv.GetTaskSpec(ctx, &agentv1.GetTaskSpecRequest{})
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			st := &gatedSpecStore{countingStore: xcomAttemptStore(), entered: make(chan struct{}), release: make(chan struct{})}
			srv, a := newServerX(st, xcomAttemptEntries())
			ctx := ctxWithToken(t, a)
			done := make(chan error, 1)
			go func() { done <- call(srv, ctx) }()
			<-st.entered
			if _, err := srv.ReportState(ctx, &agentv1.ReportStateRequest{State: agentv1.TaskState_TASK_STATE_SUCCESS}); err != nil {
				t.Fatalf("ReportState: %v", err)
			}
			close(st.release)
			if err := <-done; err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			if n := srv.attemptSpecs.len(); n != 0 {
				t.Errorf("the ended attempt's entry came back after its load finished (%d entries), want 0", n)
			}
			if n := srv.attemptSpecs.loadsInFlight(); n != 0 {
				t.Errorf("%d loads still registered after every load finished, want 0", n)
			}
		})
	}
}

// A load that fails, and one whose attempt did not end, leave no registration
// behind, and the second one is cached as before.
func TestAttemptSpecLoadRegistrationIsReleased(t *testing.T) {
	store := xcomAttemptStore()
	srv, a := newServerX(store, xcomAttemptEntries())
	ctx := ctxWithToken(t, a)
	runXComRPCs(t, srv, ctx)
	if srv.attemptSpecs.len() != 1 || srv.attemptSpecs.loadsInFlight() != 0 {
		t.Fatalf("after a load: %d entries, %d loads registered; want 1 and 0", srv.attemptSpecs.len(), srv.attemptSpecs.loadsInFlight())
	}
	failing := &countingStore{fakeStore: fakeStore{specErr: errors.New("store down")}}
	srv2, a2 := newServerX(failing, xcomAttemptEntries())
	ctx2 := ctxWithToken(t, a2)
	if _, err := srv2.FetchXCom(ctx2, &agentv1.FetchXComRequest{UpstreamTaskId: "up1"}); err == nil {
		t.Fatal("FetchXCom succeeded on a failing store")
	}
	if srv2.attemptSpecs.len() != 0 || srv2.attemptSpecs.loadsInFlight() != 0 {
		t.Errorf("after a failed load: %d entries, %d loads registered; want 0 and 0", srv2.attemptSpecs.len(), srv2.attemptSpecs.loadsInFlight())
	}
}

// TestFetchXComBatchUsesTheAttemptSpecCache (#1620, M-12): a batch fetch
// authorizes from the attempt's cached view like FetchXCom does, instead of
// reloading the whole task spec on every call.
func TestFetchXComBatchUsesTheAttemptSpecCache(t *testing.T) {
	store := xcomAttemptStore()
	srv, a := newServerX(store, xcomAttemptEntries())
	ctx := ctxWithToken(t, a)
	req := &agentv1.FetchXComBatchRequest{Items: []*agentv1.FetchXComRequest{
		{UpstreamTaskId: "up1"}, {UpstreamTaskId: "up3"},
	}}
	for i := 0; i < 3; i++ {
		if _, err := srv.FetchXComBatch(ctx, req); err != nil {
			t.Fatalf("FetchXComBatch: %v", err)
		}
	}
	runXComRPCs(t, srv, ctx)
	if got := store.loads.Load(); got != 1 {
		t.Errorf("task spec loaded %d times for one attempt, want 1", got)
	}
	deny := &agentv1.FetchXComBatchRequest{Items: []*agentv1.FetchXComRequest{{UpstreamTaskId: "other"}}}
	if _, err := srv.FetchXComBatch(ctx, deny); err == nil {
		t.Fatal("cached spec authorized an undeclared upstream in a batch")
	}
}

// TestFetchXComBatchSpecDroppedWhenAttemptEnds: after a terminal report the
// batch path reloads the spec, so it never serves a view the cache dropped.
func TestFetchXComBatchSpecDroppedWhenAttemptEnds(t *testing.T) {
	store := xcomAttemptStore()
	srv, a := newServerX(store, xcomAttemptEntries())
	ctx := ctxWithToken(t, a)
	req := &agentv1.FetchXComBatchRequest{Items: []*agentv1.FetchXComRequest{{UpstreamTaskId: "up1"}}}
	if _, err := srv.FetchXComBatch(ctx, req); err != nil {
		t.Fatalf("FetchXComBatch: %v", err)
	}
	if _, err := srv.ReportState(ctx, &agentv1.ReportStateRequest{State: agentv1.TaskState_TASK_STATE_FAILED, ExitCode: 1}); err != nil {
		t.Fatalf("ReportState: %v", err)
	}
	if srv.attemptSpecs.len() != 0 {
		t.Fatalf("cache holds %d entries after the terminal report, want 0", srv.attemptSpecs.len())
	}
	if _, err := srv.FetchXComBatch(ctx, req); err != nil {
		t.Fatalf("FetchXComBatch after end: %v", err)
	}
	if got := store.loads.Load(); got != 2 {
		t.Errorf("task spec loaded %d times, want 2 (once before and once after the drop)", got)
	}
}
