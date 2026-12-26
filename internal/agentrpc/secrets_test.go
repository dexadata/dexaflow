package agentrpc

import (
	"context"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
)

type fakeSecrets struct {
	vars        map[string]string
	conns       map[string]string
	gotVarTn    string
	gotVarNames []string // the declared set the scoped variables path received
	scopedVar   bool     // whether the scoped variables path was taken
	scopedConn  bool     // whether the scoped connections path was taken
	reads       int      // vault reads of any kind, scoped or not
}

func (f *fakeSecrets) SecretVariables(_ context.Context, tenant string) (map[string]string, error) {
	f.reads++
	f.gotVarTn = tenant
	return f.vars, nil
}
func (f *fakeSecrets) SecretConnectionURIs(_ context.Context, _ string) (map[string]string, error) {
	f.reads++
	return f.conns, nil
}
func (f *fakeSecrets) SecretVariablesScoped(_ context.Context, tenant string, names []string) (map[string]string, error) {
	f.reads++
	f.gotVarTn = tenant
	f.gotVarNames = names
	f.scopedVar = true
	return fakeSubset(f.vars, names), nil
}
func (f *fakeSecrets) SecretConnectionURIsScoped(_ context.Context, _ string, names []string) (map[string]string, error) {
	f.reads++
	f.scopedConn = true
	return fakeSubset(f.conns, names), nil
}

// fakeSubset mirrors the real store's scoped query: it returns only the named
// subset of the tenant set (an empty name set returns nothing), so handler-level
// scoping is exercised exactly as the SQL would filter it.
func fakeSubset(all map[string]string, names []string) map[string]string {
	out := map[string]string{}
	for _, n := range names {
		if v, ok := all[n]; ok {
			out[n] = v
		}
	}
	return out
}

func TestGetVariablesAndConnections(t *testing.T) {
	srv, a := newServer(&fakeStore{})
	sec := &fakeSecrets{
		vars:  map[string]string{"FOO": "bar"},
		conns: map[string]string{"pg": "postgres://u:p@h:5432/db"},
	}
	srv.SetSecrets(sec, true) // dev: allow over the insecure test channel
	ctx := ctxWithToken(t, a)

	vresp, err := srv.GetVariables(ctx, &agentv1.GetVariablesRequest{})
	if err != nil {
		t.Fatalf("GetVariables: %v", err)
	}
	if vresp.Variables["FOO"] != "bar" {
		t.Errorf("variables = %v", vresp.Variables)
	}
	if sec.gotVarTn != "acme" { // scoped to the token's tenant
		t.Errorf("tenant = %q, want acme", sec.gotVarTn)
	}
	cresp, err := srv.GetConnections(ctx, &agentv1.GetConnectionsRequest{})
	if err != nil {
		t.Fatalf("GetConnections: %v", err)
	}
	if cresp.ConnectionUris["pg"] != "postgres://u:p@h:5432/db" {
		t.Errorf("connections = %v", cresp.ConnectionUris)
	}
}

func TestSecretsFailClosedOnInsecureChannel(t *testing.T) {
	srv, a := newServer(&fakeStore{})
	srv.SetSecrets(&fakeSecrets{vars: map[string]string{"X": "1"}}, false) // require TLS
	ctx := ctxWithToken(t, a)                                              // no TLS peer in the test context

	if _, err := srv.GetVariables(ctx, &agentv1.GetVariablesRequest{}); status.Code(err) != codes.PermissionDenied {
		t.Errorf("GetVariables over insecure channel = %v, want PermissionDenied", err)
	}
	if _, err := srv.GetConnections(ctx, &agentv1.GetConnectionsRequest{}); status.Code(err) != codes.PermissionDenied {
		t.Errorf("GetConnections over insecure channel = %v, want PermissionDenied", err)
	}
}

func TestSecretsRejectMissingToken(t *testing.T) {
	srv, _ := newServer(&fakeStore{})
	srv.SetSecrets(&fakeSecrets{}, true)
	if _, err := srv.GetVariables(context.Background(), &agentv1.GetVariablesRequest{}); status.Code(err) != codes.Unauthenticated {
		t.Errorf("missing token = %v, want Unauthenticated", err)
	}
}

// scopeWarnEvent captures one RecordSecretScopeWarning call so a test can assert
// what the warn phase recorded — counts only, never secret names or values.
type scopeWarnEvent struct {
	tenant, dagID, runID, taskID, kind string
	declared, total                    int
}

type fakeScopeAuditor struct {
	events []scopeWarnEvent
	err    error
}

func (f *fakeScopeAuditor) RecordSecretScopeWarning(_ context.Context, tenant, dagID, runID, taskID, kind string, declared, total int) error {
	f.events = append(f.events, scopeWarnEvent{tenant, dagID, runID, taskID, kind, declared, total})
	return f.err
}

// TestSecretsPermissiveDeliversTheDeclaredSet: under the default permissive
// policy a task that declared some secrets receives only those, filtered in
// the query, and no scope warning is recorded since nothing was over-delivered.
func TestSecretsPermissiveDeliversTheDeclaredSet(t *testing.T) {
	store := &fakeStore{spec: TaskSpec{
		DeclaredVariables:   []string{"FOO"},
		DeclaredConnections: []string{"pg"},
	}}
	srv, a := newServer(store)
	sec := &fakeSecrets{
		vars:  map[string]string{"FOO": "bar", "BAR": "baz"},
		conns: map[string]string{"pg": "postgres://u:p@h:5432/db", "redis": "redis://h:6379"},
	}
	audit := &fakeScopeAuditor{}
	srv.SetSecrets(sec, true)
	srv.SetSecretScopeAuditor(audit)
	ctx := ctxWithToken(t, a)

	vresp, err := srv.GetVariables(ctx, &agentv1.GetVariablesRequest{})
	if err != nil {
		t.Fatalf("GetVariables: %v", err)
	}
	if len(vresp.Variables) != 1 || vresp.Variables["FOO"] != "bar" || !sec.scopedVar {
		t.Errorf("variables = %v (scoped=%v), want only the declared FOO from the scoped query", vresp.Variables, sec.scopedVar)
	}
	cresp, err := srv.GetConnections(ctx, &agentv1.GetConnectionsRequest{})
	if err != nil {
		t.Fatalf("GetConnections: %v", err)
	}
	if len(cresp.ConnectionUris) != 1 || cresp.ConnectionUris["pg"] == "" {
		t.Errorf("connections = %v, want only the declared pg", cresp.ConnectionUris)
	}
	if len(audit.events) != 0 {
		t.Errorf("recorded %d scope warnings for a declaring task, want 0: %+v", len(audit.events), audit.events)
	}
}

// TestSecretsNoWarnOnEmptyDeclarationWithEmptyVault is the other side of #800:
// a task that declared nothing warns only when there was something to narrow.
// With an empty vault enforce would deliver exactly what permissive does, so no
// scope-warning event is recorded.
func TestSecretsNoWarnOnEmptyDeclarationWithEmptyVault(t *testing.T) {
	store := &fakeStore{spec: TaskSpec{}} // no declaration
	srv, a := newServer(store)
	sec := &fakeSecrets{vars: map[string]string{}, conns: map[string]string{}}
	audit := &fakeScopeAuditor{}
	srv.SetSecrets(sec, true)
	srv.SetSecretScopeAuditor(audit)
	ctx := ctxWithToken(t, a)

	if _, err := srv.GetVariables(ctx, &agentv1.GetVariablesRequest{}); err != nil {
		t.Fatalf("GetVariables: %v", err)
	}
	if _, err := srv.GetConnections(ctx, &agentv1.GetConnectionsRequest{}); err != nil {
		t.Fatalf("GetConnections: %v", err)
	}
	if len(audit.events) != 0 {
		t.Errorf("recorded %d scope-warning events for an empty vault, want 0: %+v", len(audit.events), audit.events)
	}
}

// TestSecretsNoWarnWhenDeclarationCoversFullSet guards the strict-subset rule: a
// task that declared every delivered secret is not narrowing anything, so no warn
// fires even though it has a non-empty declaration.
func TestSecretsNoWarnWhenDeclarationCoversFullSet(t *testing.T) {
	store := &fakeStore{spec: TaskSpec{
		DeclaredVariables: []string{"FOO", "BAR"},
	}}
	srv, a := newServer(store)
	sec := &fakeSecrets{vars: map[string]string{"FOO": "bar", "BAR": "baz"}}
	audit := &fakeScopeAuditor{}
	srv.SetSecrets(sec, true)
	srv.SetSecretScopeAuditor(audit)

	if _, err := srv.GetVariables(ctxWithToken(t, a), &agentv1.GetVariablesRequest{}); err != nil {
		t.Fatalf("GetVariables: %v", err)
	}
	if len(audit.events) != 0 {
		t.Errorf("recorded %d events for a full-coverage declaration, want 0: %+v", len(audit.events), audit.events)
	}
}

// TestSecretsWarnWithoutAuditorStillDelivers proves the WARN log path is
// independent of the audit sink: with no auditor configured, a task that
// declared nothing still receives the full set and the handler does not panic.
func TestSecretsWarnWithoutAuditorStillDelivers(t *testing.T) {
	store := &fakeStore{spec: TaskSpec{}}
	srv, a := newServer(store)
	sec := &fakeSecrets{vars: map[string]string{"FOO": "bar", "BAR": "baz"}}
	srv.SetSecrets(sec, true) // no SetSecretScopeAuditor

	vresp, err := srv.GetVariables(ctxWithToken(t, a), &agentv1.GetVariablesRequest{})
	if err != nil {
		t.Fatalf("GetVariables: %v", err)
	}
	if len(vresp.Variables) != 2 {
		t.Errorf("variables = %v, want the full set", vresp.Variables)
	}
}
