package agentrpc

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"

	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/domain"
)

// memTaskState is a TaskStateStore in memory, scoped like the real one by the
// credential's (tenant, run, task), with a switch for an attempt that is not
// live.
type memTaskState struct {
	mu      sync.Mutex
	values  map[string][]byte
	expires map[string]*time.Time
	notLive bool
}

func newMemTaskState() *memTaskState {
	return &memTaskState{values: map[string][]byte{}, expires: map[string]*time.Time{}}
}

func memKey(id auth.AgentIdentity, key string) string {
	return id.TenantID + "/" + id.RunID + "/" + id.TaskID + "/" + key
}

func (m *memTaskState) GetTaskState(_ context.Context, id auth.AgentIdentity, key string) (value []byte, found bool, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	v, ok := m.values[memKey(id, key)]
	return v, ok, nil
}

func (m *memTaskState) SetTaskState(_ context.Context, id auth.AgentIdentity, key string, value []byte, exp *time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.notLive {
		return domain.ErrTaskStateNotLive
	}
	m.values[memKey(id, key)], m.expires[memKey(id, key)] = value, exp
	return nil
}

func (m *memTaskState) DeleteTaskState(_ context.Context, id auth.AgentIdentity, key string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.notLive {
		return domain.ErrTaskStateNotLive
	}
	delete(m.values, memKey(id, key))
	return nil
}

func (m *memTaskState) ClearTaskState(_ context.Context, id auth.AgentIdentity) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.notLive {
		return domain.ErrTaskStateNotLive
	}
	prefix := memKey(id, "")
	for k := range m.values {
		if strings.HasPrefix(k, prefix) {
			delete(m.values, k)
		}
	}
	return nil
}

func stateServer(t *testing.T) (*Server, *memTaskState, context.Context) {
	t.Helper()
	srv, a := newServer(&fakeStore{})
	mem := newMemTaskState()
	srv.SetTaskStateStore(mem, 30*24*time.Hour)
	fixed := time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)
	srv.now = func() time.Time { return fixed }
	return srv, mem, authedCtx(t, a, testIdentity())
}

func TestTaskStateRoundTrip(t *testing.T) {
	srv, mem, ctx := stateServer(t)
	if r, err := srv.GetTaskState(ctx, &agentv1.GetTaskStateRequest{Key: "job"}); err != nil || r.GetFound() {
		t.Fatalf("get of a missing key = %v, %v", r, err)
	}
	r, err := srv.SetTaskState(ctx, &agentv1.SetTaskStateRequest{Key: "job", Value: []byte(`{"id":"bq_1"}`)})
	if err != nil || !r.GetAccepted() {
		t.Fatalf("set = %v, %v", r, err)
	}
	got, err := srv.GetTaskState(ctx, &agentv1.GetTaskStateRequest{Key: "job"})
	if err != nil || !got.GetFound() || string(got.GetValue()) != `{"id":"bq_1"}` {
		t.Fatalf("get after set = %v, %v", got, err)
	}
	for k, exp := range mem.expires {
		want := time.Date(2027, 1, 20, 12, 0, 0, 0, time.UTC)
		if exp == nil || !exp.Equal(want) {
			t.Errorf("%s expires %v, want the default 30 days, %v", k, exp, want)
		}
	}
	if _, err := srv.DeleteTaskState(ctx, &agentv1.DeleteTaskStateRequest{Key: "job"}); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if _, err := srv.ClearTaskState(ctx, &agentv1.ClearTaskStateRequest{}); err != nil {
		t.Fatalf("clear: %v", err)
	}
}

func TestTaskStateRetention(t *testing.T) {
	srv, mem, ctx := stateServer(t)
	cases := []struct {
		req  *agentv1.SetTaskStateRequest
		want *time.Time
	}{
		{&agentv1.SetTaskStateRequest{Key: "never", Value: []byte("1"), NeverExpire: true}, nil},
		{&agentv1.SetTaskStateRequest{Key: "hour", Value: []byte("1"), RetentionSeconds: 3600}, ptrTime(time.Date(2026, 12, 21, 13, 0, 0, 0, time.UTC))},
		// timedelta(days=200000): a Duration that long overflows; it is kept
		// as never, not wrapped into the past.
		{&agentv1.SetTaskStateRequest{Key: "ages", Value: []byte("1"), RetentionSeconds: 200000 * 86400}, nil},
	}
	for _, c := range cases {
		if _, err := srv.SetTaskState(ctx, c.req); err != nil {
			t.Fatal(err)
		}
		got := mem.expires[memKey(testIdentity(), c.req.GetKey())]
		if (got == nil) != (c.want == nil) || (got != nil && !got.Equal(*c.want)) {
			t.Errorf("%s: expires %v, want %v", c.req.GetKey(), got, c.want)
		}
	}
}

func ptrTime(t time.Time) *time.Time { return &t }

func TestTaskStateRejectsBadWrites(t *testing.T) {
	srv, _, ctx := stateServer(t)
	cases := map[string]*agentv1.SetTaskStateRequest{
		"invalid_key":       {Key: "", Value: []byte("1")},
		"value_too_large":   {Key: "k", Value: []byte(`"` + strings.Repeat("x", TaskStateMaxValueBytes) + `"`)},
		"invalid_value":     {Key: "k", Value: []byte("null")},
		"invalid_retention": {Key: "k", Value: []byte("1"), RetentionSeconds: -1},
	}
	for want, req := range cases {
		r, err := srv.SetTaskState(ctx, req)
		if err != nil || r.GetAccepted() || r.GetRejectionReason() != want {
			t.Errorf("%s: got %v, %v", want, r, err)
		}
	}
	if r, _ := srv.SetTaskState(ctx, &agentv1.SetTaskStateRequest{Key: "k", Value: []byte("{not json")}); r.GetRejectionReason() != "invalid_value" {
		t.Errorf("malformed JSON accepted: %v", r)
	}
}

func TestTaskStateRefusesAWriteFromAnAttemptThatIsNotLive(t *testing.T) {
	srv, mem, ctx := stateServer(t)
	mem.notLive = true
	_, err := srv.SetTaskState(ctx, &agentv1.SetTaskStateRequest{Key: "k", Value: []byte("1")})
	if status.Code(err) != codes.PermissionDenied {
		t.Errorf("set from an attempt that is not live = %v, want PermissionDenied", err)
	}
	_, err = srv.ClearTaskState(ctx, &agentv1.ClearTaskStateRequest{})
	if status.Code(err) != codes.PermissionDenied {
		t.Errorf("clear from an attempt that is not live = %v, want PermissionDenied", err)
	}
	// A read is still served: a later try reads what an earlier one kept.
	if _, err := srv.GetTaskState(ctx, &agentv1.GetTaskStateRequest{Key: "k"}); err != nil {
		t.Errorf("get = %v", err)
	}
}

func TestTaskStateRefusesTheDagCallback(t *testing.T) {
	srv, a := newServer(&fakeStore{})
	srv.SetTaskStateStore(newMemTaskState(), 0)
	id := testIdentity()
	id.TaskID = domain.DagCallbackTaskID
	_, err := srv.GetTaskState(authedCtx(t, a, id), &agentv1.GetTaskStateRequest{Key: "k"})
	if status.Code(err) != codes.PermissionDenied {
		t.Errorf("DAG callback get = %v, want PermissionDenied", err)
	}
}

func TestTaskStateUnservedWithoutAStore(t *testing.T) {
	srv, a := newServer(&fakeStore{})
	_, err := srv.GetTaskState(authedCtx(t, a, testIdentity()), &agentv1.GetTaskStateRequest{Key: "k"})
	if status.Code(err) != codes.Unimplemented {
		t.Errorf("get without a store = %v, want Unimplemented", err)
	}
}

// authedCtx is an incoming context carrying a task token for id.
func authedCtx(t *testing.T, a *auth.JWTAuthenticator, id auth.AgentIdentity) context.Context {
	t.Helper()
	token, err := a.IssueAgentToken(id, time.Hour)
	if err != nil {
		t.Fatalf("IssueAgentToken: %v", err)
	}
	return metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", "Bearer "+token))
}
