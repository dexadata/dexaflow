package agentrpc

import (
	"errors"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
)

// TestSecretScopingDefaultIsPermissive: a server with no scoping policy set is
// permissive, so a task that declared nothing receives the whole tenant vault
// and the scoped path is not taken.
func TestSecretScopingDefaultIsPermissive(t *testing.T) {
	store := &fakeStore{spec: TaskSpec{}}
	srv, a := newServer(store)
	sec := &fakeSecrets{vars: map[string]string{"FOO": "bar", "BAR": "baz"}}
	srv.SetSecrets(sec, true) // no SetSecretScoping: default permissive

	vresp, err := srv.GetVariables(ctxWithToken(t, a), &agentv1.GetVariablesRequest{})
	if err != nil {
		t.Fatalf("GetVariables: %v", err)
	}
	if len(vresp.Variables) != 2 {
		t.Errorf("default permissive must deliver the whole vault to an undeclared task: got %v", vresp.Variables)
	}
	if sec.scopedVar {
		t.Errorf("an undeclared task under permissive must not take the scoped path")
	}
}

// TestSecretScopingPermissiveDeclaredGetsOnlyTheDeclared: under permissive a
// task that declares a narrow set receives only that set, so code running in
// it cannot read the tenant's other secrets; nothing is warned.
func TestSecretScopingPermissiveDeclaredGetsOnlyTheDeclared(t *testing.T) {
	store := &fakeStore{spec: TaskSpec{DeclaredVariables: []string{"FOO"}}}
	srv, a := newServer(store)
	sec := &fakeSecrets{vars: map[string]string{"FOO": "bar", "BAR": "baz"}}
	audit := &fakeScopeAuditor{}
	srv.SetSecrets(sec, true)
	srv.SetSecretScopeAuditor(audit)
	srv.SetSecretScoping(ScopingPermissive)

	vresp, err := srv.GetVariables(ctxWithToken(t, a), &agentv1.GetVariablesRequest{})
	if err != nil {
		t.Fatalf("GetVariables: %v", err)
	}
	if len(vresp.Variables) != 1 || vresp.Variables["FOO"] != "bar" {
		t.Errorf("permissive must deliver only the declared set: got %v", vresp.Variables)
	}
	if !sec.scopedVar {
		t.Errorf("a declaring task must take the scoped path, filtered in the query")
	}
	if len(audit.events) != 0 {
		t.Errorf("a declaring task receives what it declared, so nothing is warned: %+v", audit.events)
	}
}

// TestSecretScopingEnforceReturnsOnlyDeclared is the enforce contract: a task
// receives ONLY its declared subset, resolved server-side and filtered in the
// query (the scoped path), not the whole vault.
func TestSecretScopingEnforceReturnsOnlyDeclared(t *testing.T) {
	store := &fakeStore{spec: TaskSpec{
		DeclaredVariables:   []string{"FOO"},
		DeclaredConnections: []string{"pg"},
	}}
	srv, a := newServer(store)
	sec := &fakeSecrets{
		vars:  map[string]string{"FOO": "bar", "BAR": "baz"},
		conns: map[string]string{"pg": "postgres://u:p@h/db", "redis": "redis://h:6379"},
	}
	audit := &fakeScopeAuditor{}
	srv.SetSecrets(sec, true)
	srv.SetSecretScopeAuditor(audit)
	srv.SetSecretScoping(ScopingEnforce)
	ctx := ctxWithToken(t, a)

	vresp, err := srv.GetVariables(ctx, &agentv1.GetVariablesRequest{})
	if err != nil {
		t.Fatalf("GetVariables: %v", err)
	}
	if len(vresp.Variables) != 1 || vresp.Variables["FOO"] != "bar" {
		t.Errorf("enforce must deliver only the declared subset {FOO}: got %v", vresp.Variables)
	}
	if !sec.scopedVar {
		t.Errorf("enforce must take the scoped (in-query) path")
	}
	cresp, err := srv.GetConnections(ctx, &agentv1.GetConnectionsRequest{})
	if err != nil {
		t.Fatalf("GetConnections: %v", err)
	}
	if len(cresp.ConnectionUris) != 1 || cresp.ConnectionUris["pg"] == "" {
		t.Errorf("enforce must deliver only the declared subset {pg}: got %v", cresp.ConnectionUris)
	}
	if !sec.scopedConn {
		t.Errorf("enforce must take the scoped (in-query) path for connections")
	}
	// No E1b warn under enforce: it delivered only-declared, not the whole vault.
	if len(audit.events) != 0 {
		t.Errorf("enforce must not emit a full-vault scope warning: %+v", audit.events)
	}
}

// TestSecretScopingEnforceEmptyDeclarationReturnsNone is the load-bearing []
// case: under enforce a task that declared nothing receives NOTHING, not the
// whole vault.
func TestSecretScopingEnforceEmptyDeclarationReturnsNone(t *testing.T) {
	store := &fakeStore{spec: TaskSpec{}} // no declaration
	srv, a := newServer(store)
	sec := &fakeSecrets{
		vars:  map[string]string{"FOO": "bar"},
		conns: map[string]string{"pg": "postgres://u:p@h/db"},
	}
	srv.SetSecrets(sec, true)
	srv.SetSecretScoping(ScopingEnforce)
	ctx := ctxWithToken(t, a)

	vresp, err := srv.GetVariables(ctx, &agentv1.GetVariablesRequest{})
	if err != nil {
		t.Fatalf("GetVariables: %v", err)
	}
	if len(vresp.Variables) != 0 {
		t.Errorf("enforce + empty declaration must deliver NO variables: got %v", vresp.Variables)
	}
	cresp, err := srv.GetConnections(ctx, &agentv1.GetConnectionsRequest{})
	if err != nil {
		t.Fatalf("GetConnections: %v", err)
	}
	if len(cresp.ConnectionUris) != 0 {
		t.Errorf("enforce + empty declaration must deliver NO connections: got %v", cresp.ConnectionUris)
	}
}

// TestSecretScopingOffWholeVaultNoWarn is the off contract: scoping disabled
// delivers the whole vault and emits no scope warning even for a narrow
// declaration: the operator explicitly turned scoping off.
func TestSecretScopingOffWholeVaultNoWarn(t *testing.T) {
	store := &fakeStore{spec: TaskSpec{DeclaredVariables: []string{"FOO"}}}
	srv, a := newServer(store)
	sec := &fakeSecrets{vars: map[string]string{"FOO": "bar", "BAR": "baz"}}
	audit := &fakeScopeAuditor{}
	srv.SetSecrets(sec, true)
	srv.SetSecretScopeAuditor(audit)
	srv.SetSecretScoping(ScopingOff)

	vresp, err := srv.GetVariables(ctxWithToken(t, a), &agentv1.GetVariablesRequest{})
	if err != nil {
		t.Fatalf("GetVariables: %v", err)
	}
	if len(vresp.Variables) != 2 {
		t.Errorf("off must deliver the whole vault: got %v", vresp.Variables)
	}
	if sec.scopedVar {
		t.Errorf("off must not take the scoped path")
	}
	if len(audit.events) != 0 {
		t.Errorf("off must not emit a scope warning: %+v", audit.events)
	}
}

// TestSecretScopingUnknownFallsBackToPermissive proves the setter fails safe: an
// unrecognized policy value is treated as permissive (whole vault), never as a
// silent enforce that would deny.
func TestSecretScopingUnknownFallsBackToPermissive(t *testing.T) {
	store := &fakeStore{spec: TaskSpec{}}
	srv, a := newServer(store)
	sec := &fakeSecrets{vars: map[string]string{"FOO": "bar", "BAR": "baz"}}
	srv.SetSecrets(sec, true)
	srv.SetSecretScoping("bogus")

	vresp, err := srv.GetVariables(ctxWithToken(t, a), &agentv1.GetVariablesRequest{})
	if err != nil {
		t.Fatalf("GetVariables: %v", err)
	}
	if len(vresp.Variables) != 2 || sec.scopedVar {
		t.Errorf("an unknown scoping policy must fall back to permissive whole-vault: got %v scoped=%v", vresp.Variables, sec.scopedVar)
	}
}

// TestSecretScopingPermissiveEmptyDeclarationEmitsWarning verifies that under
// permissive scoping, a task that declares no secrets when the vault has secrets
// emits a scope warning and audit record (declared=0, delivered=N). This is the
// population that would break under enforce (#800).
func TestSecretScopingPermissiveEmptyDeclarationEmitsWarning(t *testing.T) {
	store := &fakeStore{spec: TaskSpec{}} // empty declaration
	srv, a := newServer(store)
	sec := &fakeSecrets{
		vars:  map[string]string{"FOO": "bar", "BAR": "baz"},
		conns: map[string]string{"pg": "postgres://u:p@h/db"},
	}
	audit := &fakeScopeAuditor{}
	srv.SetSecrets(sec, true)
	srv.SetSecretScopeAuditor(audit)
	srv.SetSecretScoping(ScopingPermissive)
	ctx := ctxWithToken(t, a)

	vresp, err := srv.GetVariables(ctx, &agentv1.GetVariablesRequest{})
	if err != nil {
		t.Fatalf("GetVariables: %v", err)
	}
	if len(vresp.Variables) != 2 {
		t.Fatalf("permissive must deliver the whole vault: got %v", vresp.Variables)
	}
	if len(audit.events) != 1 {
		t.Fatalf("permissive with empty declaration must emit a scope warning for variables: got %d events", len(audit.events))
	}
	ev := audit.events[0]
	if ev.kind != "variables" || ev.declared != 0 || ev.total != 2 {
		t.Errorf("audit event mismatch: got %+v, want kind=variables declared=0 total=2", ev)
	}

	cresp, err := srv.GetConnections(ctx, &agentv1.GetConnectionsRequest{})
	if err != nil {
		t.Fatalf("GetConnections: %v", err)
	}
	if len(cresp.ConnectionUris) != 1 {
		t.Fatalf("permissive must deliver the whole vault: got %v", cresp.ConnectionUris)
	}
	if len(audit.events) != 2 {
		t.Fatalf("permissive with empty declaration must emit a scope warning for connections: got %d events", len(audit.events))
	}
	evConn := audit.events[1]
	if evConn.kind != "connections" || evConn.declared != 0 || evConn.total != 1 {
		t.Errorf("audit event mismatch: got %+v, want kind=connections declared=0 total=1", evConn)
	}
}

// TestSecretScopingEmptyDeclarationWarnsOncePerDag guards the volume of the #800
// warning: a DAG that declares nothing is warned about once per kind, not on
// every attempt, so the default permissive policy does not write an audit row
// per delivery for every DAG that never declared secrets. A task that declares
// receives only its declared set and is never warned (ADR 0055, amendment of
// 2026-12-12).
func TestSecretScopingEmptyDeclarationWarnsOncePerDag(t *testing.T) {
	store := &fakeStore{spec: TaskSpec{}}
	srv, a := newServer(store)
	srv.SetSecrets(&fakeSecrets{
		vars:  map[string]string{"FOO": "bar", "BAR": "baz"},
		conns: map[string]string{"pg": "postgres://u:p@h/db"},
	}, true)
	audit := &fakeScopeAuditor{}
	srv.SetSecretScopeAuditor(audit)
	srv.SetSecretScoping(ScopingPermissive)
	ctx := ctxWithToken(t, a)

	for i := 0; i < 3; i++ {
		if _, err := srv.GetVariables(ctx, &agentv1.GetVariablesRequest{}); err != nil {
			t.Fatalf("GetVariables: %v", err)
		}
		if _, err := srv.GetConnections(ctx, &agentv1.GetConnectionsRequest{}); err != nil {
			t.Fatalf("GetConnections: %v", err)
		}
	}
	if len(audit.events) != 2 {
		t.Fatalf("an empty declaration must be warned once per kind, got %d events: %+v", len(audit.events), audit.events)
	}

	// The next attempt reads its own declaration: the first attempt's cached
	// view is never reused for it (#3099).
	store.spec = TaskSpec{DeclaredVariables: []string{"FOO"}}
	next := testIdentity()
	next.TryNumber, next.TaskInstanceID = 2, "ti-2"
	nextCtx := ctxFor(t, a, next)
	for i := 0; i < 2; i++ {
		resp, err := srv.GetVariables(nextCtx, &agentv1.GetVariablesRequest{})
		if err != nil {
			t.Fatalf("GetVariables: %v", err)
		}
		if len(resp.Variables) != 1 || resp.Variables["FOO"] != "bar" {
			t.Fatalf("a declaring attempt must receive only its declared set, got %v", resp.Variables)
		}
	}
	if len(audit.events) != 2 {
		t.Fatalf("a declaring task receives only its declared set and is not warned, got %d events", len(audit.events))
	}
}

// TestSecretScopingEmptyVaultDoesNotSpendTheWarning: an attempt that receives
// an empty vault is not warned and does not use up the once per kind warning,
// so a later attempt that does receive the whole vault is still warned.
func TestSecretScopingEmptyVaultDoesNotSpendTheWarning(t *testing.T) {
	srv, a := newServer(&fakeStore{spec: TaskSpec{}})
	sec := &fakeSecrets{vars: map[string]string{}, conns: map[string]string{}}
	srv.SetSecrets(sec, true)
	audit := &fakeScopeAuditor{}
	srv.SetSecretScopeAuditor(audit)
	srv.SetSecretScoping(ScopingPermissive)

	if _, err := srv.GetVariables(ctxWithToken(t, a), &agentv1.GetVariablesRequest{}); err != nil {
		t.Fatalf("GetVariables: %v", err)
	}
	if len(audit.events) != 0 {
		t.Fatalf("an empty vault must not be warned, got %+v", audit.events)
	}

	sec.vars = map[string]string{"FOO": "bar"}
	next := testIdentity()
	next.TryNumber, next.TaskInstanceID = 2, "ti-2"
	if _, err := srv.GetVariables(ctxFor(t, a, next), &agentv1.GetVariablesRequest{}); err != nil {
		t.Fatalf("GetVariables: %v", err)
	}
	if len(audit.events) != 1 || audit.events[0].total != 1 {
		t.Fatalf("the first attempt that receives the vault must be warned once, got %+v", audit.events)
	}
}

// TestSecretScopingEnforceSpecFailureIsNotCached: under enforce a spec that
// cannot be loaded fails the delivery closed with Internal, and the failure is
// not cached, so the next call loads the spec and delivers the declared set.
func TestSecretScopingEnforceSpecFailureIsNotCached(t *testing.T) {
	store := &fakeStore{
		spec:    TaskSpec{DeclaredVariables: []string{"FOO"}},
		specErr: errors.New("db down"),
	}
	srv, a := newServer(store)
	srv.SetSecrets(&fakeSecrets{vars: map[string]string{"FOO": "bar", "BAR": "baz"}}, true)
	srv.SetSecretScoping(ScopingEnforce)
	ctx := ctxWithToken(t, a)

	if _, err := srv.GetVariables(ctx, &agentv1.GetVariablesRequest{}); status.Code(err) != codes.Internal {
		t.Fatalf("GetVariables with an unloadable spec under enforce = %v, want Internal", err)
	}
	store.specErr = nil
	resp, err := srv.GetVariables(ctx, &agentv1.GetVariablesRequest{})
	if err != nil {
		t.Fatalf("GetVariables after the store recovered: %v", err)
	}
	if len(resp.Variables) != 1 || resp.Variables["FOO"] != "bar" {
		t.Fatalf("after recovery want only the declared set, got %v", resp.Variables)
	}
}

// TestSecretScopingPermissiveScopesEachKindApart: under permissive a task
// that declares only connections receives only those connections, and every
// variable, since it declared no variable; the kinds never stand in for each
// other.
func TestSecretScopingPermissiveScopesEachKindApart(t *testing.T) {
	store := &fakeStore{spec: TaskSpec{DeclaredConnections: []string{"pg"}}}
	srv, a := newServer(store)
	sec := &fakeSecrets{
		vars:  map[string]string{"FOO": "bar", "BAR": "baz"},
		conns: map[string]string{"pg": "postgres://u:p@h/db", "redis": "redis://h:6379"},
	}
	srv.SetSecrets(sec, true)
	srv.SetSecretScoping(ScopingPermissive)
	ctx := ctxWithToken(t, a)

	vresp, err := srv.GetVariables(ctx, &agentv1.GetVariablesRequest{})
	if err != nil {
		t.Fatalf("GetVariables: %v", err)
	}
	if len(vresp.Variables) != 2 || sec.scopedVar {
		t.Errorf("no variable declared: want the whole variable vault unscoped, got %v scoped=%v", vresp.Variables, sec.scopedVar)
	}
	cresp, err := srv.GetConnections(ctx, &agentv1.GetConnectionsRequest{})
	if err != nil {
		t.Fatalf("GetConnections: %v", err)
	}
	if len(cresp.ConnectionUris) != 1 || cresp.ConnectionUris["pg"] == "" {
		t.Errorf("connections declared: want only pg, got %v", cresp.ConnectionUris)
	}
}

// TestSecretScopingPermissiveSpecFailureFailsClosed: under permissive, when the
// task spec cannot be loaded the server cannot tell whether the task declared
// anything, so it refuses with Unavailable (the agent retries) rather than hand
// a possibly declaring task the whole vault.
func TestSecretScopingPermissiveSpecFailureFailsClosed(t *testing.T) {
	store := &fakeStore{specErr: errors.New("db down")}
	srv, a := newServer(store)
	sec := &fakeSecrets{
		vars:  map[string]string{"FOO": "bar"},
		conns: map[string]string{"pg": "postgres://x"},
	}
	srv.SetSecrets(sec, true)
	srv.SetSecretScoping(ScopingPermissive)

	if _, err := srv.GetVariables(ctxWithToken(t, a), &agentv1.GetVariablesRequest{}); status.Code(err) != codes.Unavailable {
		t.Errorf("GetVariables with an unloadable spec = %v, want Unavailable", err)
	}
	if _, err := srv.GetConnections(ctxWithToken(t, a), &agentv1.GetConnectionsRequest{}); status.Code(err) != codes.Unavailable {
		t.Errorf("GetConnections with an unloadable spec = %v, want Unavailable", err)
	}
}

// TestSecretScopingPermissiveHonorsADeclaredOnlyVersion: a version the
// register marked declared-only (pushed by a principal without the use
// permission) receives only what it declared under permissive too, nothing
// when it declared nothing, and the kinds stay apart.
func TestSecretScopingPermissiveHonorsADeclaredOnlyVersion(t *testing.T) {
	store := &fakeStore{spec: TaskSpec{VariablesDeclaredOnly: true}}
	srv, a := newServer(store)
	sec := &fakeSecrets{
		vars:  map[string]string{"FOO": "bar", "BAR": "baz"},
		conns: map[string]string{"pg": "postgres://u:p@h/db"},
	}
	srv.SetSecrets(sec, true)
	srv.SetSecretScoping(ScopingPermissive)
	ctx := ctxWithToken(t, a)

	vresp, err := srv.GetVariables(ctx, &agentv1.GetVariablesRequest{})
	if err != nil {
		t.Fatalf("GetVariables: %v", err)
	}
	if len(vresp.Variables) != 0 || !sec.scopedVar {
		t.Errorf("declared-only with nothing declared: want no variable through the scoped path, got %v scoped=%v", vresp.Variables, sec.scopedVar)
	}
	cresp, err := srv.GetConnections(ctx, &agentv1.GetConnectionsRequest{})
	if err != nil {
		t.Fatalf("GetConnections: %v", err)
	}
	if len(cresp.ConnectionUris) != 1 {
		t.Errorf("connections are not declared-only: want the whole vault, got %v", cresp.ConnectionUris)
	}
}

// TestSecretScopingPermissiveHonorsADeclaredOnlyConnectionsVersion is the
// connections side of TestSecretScopingPermissiveHonorsADeclaredOnlyVersion:
// a version declared-only for connections receives no connection when it
// declared none, while its variables stay the whole vault.
func TestSecretScopingPermissiveHonorsADeclaredOnlyConnectionsVersion(t *testing.T) {
	store := &fakeStore{spec: TaskSpec{ConnectionsDeclaredOnly: true}}
	srv, a := newServer(store)
	sec := &fakeSecrets{
		vars:  map[string]string{"FOO": "bar", "BAR": "baz"},
		conns: map[string]string{"pg": "postgres://u:p@h/db", "redis": "redis://h:6379"},
	}
	srv.SetSecrets(sec, true)
	srv.SetSecretScoping(ScopingPermissive)
	ctx := ctxWithToken(t, a)

	cresp, err := srv.GetConnections(ctx, &agentv1.GetConnectionsRequest{})
	if err != nil {
		t.Fatalf("GetConnections: %v", err)
	}
	if len(cresp.ConnectionUris) != 0 || !sec.scopedConn {
		t.Errorf("declared-only with nothing declared: want no connection through the scoped path, got %v scoped=%v", cresp.ConnectionUris, sec.scopedConn)
	}
	vresp, err := srv.GetVariables(ctx, &agentv1.GetVariablesRequest{})
	if err != nil {
		t.Fatalf("GetVariables: %v", err)
	}
	if len(vresp.Variables) != 2 || sec.scopedVar {
		t.Errorf("variables are not declared-only: want the whole vault, got %v scoped=%v", vresp.Variables, sec.scopedVar)
	}
}
