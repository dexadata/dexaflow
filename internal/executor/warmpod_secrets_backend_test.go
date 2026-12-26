package executor

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
)

// A warm worker runs tasks exactly as a dedicated pod does, so the operator's
// external secrets backend (ADR 0060) must reach it the same way: the
// LEOFLOW_SECRETS_BACKEND pair on the pod env. Without it a task placed on a
// warm worker resolves from the vault only, and a required name the backend
// covers fails there and nowhere else.
func TestWarmPodCarriesTheSecretsBackend(t *testing.T) {
	spec := WarmPodSpec{
		DagVersionID:         "dv-1",
		Image:                "reg/dag:v1",
		SecretsBackend:       "airflow.providers.amazon.aws.secrets.secrets_manager.SecretsManagerBackend",
		SecretsBackendKwargs: `{"connections_prefix":"airflow/connections"}`,
	}
	env := envMap(BuildWarmPod(spec).Spec.Containers[0].Env)
	if got := env["LEOFLOW_SECRETS_BACKEND"]; got != spec.SecretsBackend {
		t.Errorf("LEOFLOW_SECRETS_BACKEND = %q, want %q", got, spec.SecretsBackend)
	}
	if got := env["LEOFLOW_SECRETS_BACKEND_KWARGS"]; got != spec.SecretsBackendKwargs {
		t.Errorf("LEOFLOW_SECRETS_BACKEND_KWARGS = %q, want %q", got, spec.SecretsBackendKwargs)
	}

	bare := envMap(BuildWarmPod(WarmPodSpec{DagVersionID: "dv-1", Image: "reg/dag:v1"}).Spec.Containers[0].Env)
	for _, k := range []string{"LEOFLOW_SECRETS_BACKEND", "LEOFLOW_SECRETS_BACKEND_KWARGS"} {
		if _, ok := bare[k]; ok {
			t.Errorf("%s set on a warm pod with no backend configured", k)
		}
	}
}

func envMap(env []corev1.EnvVar) map[string]string {
	m := make(map[string]string, len(env))
	for _, e := range env {
		m[e.Name] = e.Value
	}
	return m
}
