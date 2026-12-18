package domain

import (
	"strings"
	"testing"
)

// A DAG must not run a task as the control plane's own ServiceAccount, which
// shares the task namespace by default and carries its cloud identity. The
// denied list holds whether or not an allowlist is set.
func TestExecutionPolicyRefusesADeniedServiceAccount(t *testing.T) {
	p, err := ParseExecutionPolicy(ExecutionPolicyConfig{DeniedServiceAccounts: []string{"dexaflow"}})
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if p == nil {
		t.Fatal("a denied service account must make a policy, got the allow-all nil")
	}
	task := TaskSpec{TaskID: "t", Execution: &Execution{ServiceAccount: "dexaflow"}}
	if err := p.CheckTask(task); err == nil || !strings.Contains(err.Error(), "denied_service_accounts") {
		t.Fatalf("CheckTask = %v, want a refusal naming denied_service_accounts", err)
	}
	if err := p.CheckServiceAccount("dexaflow"); err == nil {
		t.Fatal("CheckServiceAccount accepted a denied account")
	}
	if err := p.CheckTask(TaskSpec{TaskID: "t", Execution: &Execution{ServiceAccount: "dexaflow-task"}}); err != nil {
		t.Fatalf("another account was refused: %v", err)
	}
	if err := p.CheckServiceAccount(""); err != nil {
		t.Fatalf("the default account was refused: %v", err)
	}
}

func TestExecutionPolicyDeniedServiceAccountWinsOverTheAllowlist(t *testing.T) {
	p, err := ParseExecutionPolicy(ExecutionPolicyConfig{
		ServiceAccounts:       []string{"dexaflow", "dexaflow-task"},
		DeniedServiceAccounts: []string{"dexaflow"},
	})
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if err := p.CheckServiceAccount("dexaflow"); err == nil {
		t.Fatal("an allowlisted but denied account was accepted")
	}
}

// A task pod carrying the control plane's selector labels is selected by the
// control plane's NetworkPolicy and Service selectors, so a declared label
// equal to a denied key=value pair is refused.
func TestExecutionPolicyRefusesADeniedLabel(t *testing.T) {
	p, err := ParseExecutionPolicy(ExecutionPolicyConfig{DeniedLabels: []string{"app.kubernetes.io/instance=dexaflow"}})
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	bad := TaskSpec{TaskID: "t", Execution: &Execution{Labels: map[string]string{"app.kubernetes.io/instance": "dexaflow"}}}
	if err := p.CheckTask(bad); err == nil || !strings.Contains(err.Error(), "denied_labels") {
		t.Fatalf("CheckTask = %v, want a refusal naming denied_labels", err)
	}
	ok := TaskSpec{TaskID: "t", Execution: &Execution{Labels: map[string]string{"app.kubernetes.io/instance": "my-etl", "team": "dexaflow"}}}
	if err := p.CheckTask(ok); err != nil {
		t.Fatalf("an unrelated label was refused: %v", err)
	}
}

func TestExecutionPolicyRefusesAMalformedDeniedLabel(t *testing.T) {
	for _, bad := range []string{"no-equals", "=value", ""} {
		if _, err := ParseExecutionPolicy(ExecutionPolicyConfig{DeniedLabels: []string{bad}}); err == nil {
			t.Errorf("denied label %q parsed, want an error", bad)
		}
	}
}

// TestDeniedListsHoldUnderATenantEntry: a tenant's narrowed policy keeps the
// global denied accounts and labels, so a tenant entry cannot reopen them.
func TestDeniedListsHoldUnderATenantEntry(t *testing.T) {
	p, err := ParseExecutionPolicy(ExecutionPolicyConfig{
		DeniedServiceAccounts: []string{"dexaflow"},
		DeniedLabels:          []string{"app.kubernetes.io/instance=dexaflow"},
		Tenants:               map[string]TenantExecutionAllowlist{"acme": {ServiceAccounts: []string{"dexaflow", "etl"}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	narrowed := p.ForTenant("acme")
	if err := narrowed.CheckServiceAccount("dexaflow"); err == nil || !strings.Contains(err.Error(), "denied_service_accounts") {
		t.Fatalf("tenant policy let the control plane account through: %v", err)
	}
	if err := narrowed.CheckLabels(map[string]string{"app.kubernetes.io/instance": "dexaflow"}); err == nil {
		t.Fatal("tenant policy let the control plane label through")
	}
	if err := narrowed.CheckServiceAccount("etl"); err != nil {
		t.Fatalf("etl: %v", err)
	}
}
