package dispatch

import (
	"context"
	"strings"
	"testing"

	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/executor"
	"github.com/dexadata/dexaflow/pkg/admission"
)

// tenantPolicy keeps each of two tenants to its own ServiceAccount and image
// prefix (issue #2686).
func tenantAllowlist(t *testing.T) *domain.ExecutionPolicy {
	t.Helper()
	p, err := domain.ParseExecutionPolicy(domain.ExecutionPolicyConfig{Tenants: map[string]domain.TenantExecutionAllowlist{
		"team-a": {ServiceAccounts: []string{"team-a-sa"}, Images: []string{"registry.example.com/team-a/*"}},
		"team-b": {ServiceAccounts: []string{"team-b-sa"}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func tenantDispatcher(t *testing.T, tenant, image string) (*Dispatcher, *fakeExecutor, *fakeIssuer, *fakePlacer) {
	t.Helper()
	exec := &fakeExecutor{}
	iss := &fakeIssuer{token: "t"}
	placer := &fakePlacer{}
	d := newDispatcher(&fakeResolver{resolved: Resolved{TaskInstanceID: "ti", TenantID: "id-" + tenant, TenantName: tenant, Image: image}}, iss, exec)
	d.SetWarmPlacer(placer)
	d.SetDefaultTaskServiceAccount("operator-default")
	d.SetPlatformDefaults(PlatformDefaults{ExecutionPolicy: tenantAllowlist(t)})
	return d, exec, iss, placer
}

func saPythonTask(sa string) domain.TaskSpec {
	task := domain.TaskSpec{TaskID: "t", Type: domain.TaskTypePython, Entrypoint: "dag:t"}
	if sa != "" {
		task.Execution = &domain.Execution{ServiceAccount: sa}
	}
	return task
}

// A DAG of one tenant that names another tenant's ServiceAccount is refused
// before a token is minted or a pod or warm worker is offered the attempt.
func TestDispatchRefusesAServiceAccountNotAllowedForTheRunsTenant(t *testing.T) {
	d, exec, iss, placer := tenantDispatcher(t, "team-a", "registry.example.com/team-a/etl:1")
	disp, err := d.Dispatch(context.Background(), "run", "etl", "ver", saPythonTask("team-b-sa"))
	if err == nil || disp != executor.Refused {
		t.Fatalf("Dispatch = %v, %v; want Refused", disp, err)
	}
	if !strings.Contains(err.Error(), "tenants.team-a") || !strings.Contains(err.Error(), "team-b-sa") {
		t.Errorf("error %q should name the tenant and the ServiceAccount", err)
	}
	if exec.req.TaskID != "" || placer.calls != 0 || iss.id.TaskID != "" {
		t.Errorf("refused task reached the executor, a warm worker or the issuer")
	}
}

// The tenant's own ServiceAccount, and the operator default, dispatch, and the
// request carries the tenant's policy so the executor re-checks the same lists.
func TestDispatchAllowsTheTenantsOwnServiceAccount(t *testing.T) {
	for _, sa := range []string{"team-a-sa", ""} {
		d, exec, _, _ := tenantDispatcher(t, "team-a", "registry.example.com/team-a/etl:1")
		disp, err := d.Dispatch(context.Background(), "run", "etl", "ver", saPythonTask(sa))
		if err != nil || disp != executor.Dispatched {
			t.Fatalf("%q: Dispatch = %v, %v; want Dispatched", sa, disp, err)
		}
		if err := exec.req.ExecutionPolicy.CheckServiceAccount("team-b-sa"); err == nil {
			t.Errorf("%q: the request's policy is not the tenant's: it allows another tenant's account", sa)
		}
	}
}

// The tenant image list applies to the image the run resolved.
func TestDispatchRefusesAnImageNotAllowedForTheRunsTenant(t *testing.T) {
	d, exec, _, _ := tenantDispatcher(t, "team-a", "registry.example.com/team-b/etl:1")
	disp, err := d.Dispatch(context.Background(), "run", "etl", "ver", saPythonTask(""))
	if err == nil || disp != executor.Refused || !strings.Contains(err.Error(), "tenants.team-a.images") {
		t.Fatalf("Dispatch = %v, %v; want Refused naming the tenant", disp, err)
	}
	if exec.req.TaskID != "" {
		t.Error("refused task reached the executor")
	}
}

// An admission hook may not move a task onto another tenant's ServiceAccount.
func TestAdmissionServiceAccountMustBeAllowedForTheTenant(t *testing.T) {
	d, exec, _, _ := tenantDispatcher(t, "team-a", "registry.example.com/team-a/etl:1")
	d.SetAdmission([]admission.Hook{admit(admission.AdmitWith(admission.Changes{ServiceAccount: "team-b-sa"}))}, AdmissionOptions{Recorder: &fakeAdmissionRecorder{}})
	disp, err := d.Dispatch(context.Background(), "run", "etl", "ver", saPythonTask(""))
	if err == nil || disp != executor.Refused {
		t.Fatalf("Dispatch = %v, %v; want Refused", disp, err)
	}
	if exec.req.TaskID != "" {
		t.Error("refused task reached the executor")
	}
}
