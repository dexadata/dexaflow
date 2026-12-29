package main

import (
	"testing"

	"github.com/dexadata/dexaflow/internal/agent"
)

// The warm loop wires the external secrets backend from the pod env as the
// single-shot path does, and a malformed config refuses to start the worker
// (fail closed) rather than running every attempt vault-only.
func TestConfigureWarmHooksWiresTheSecretsBackend(t *testing.T) {
	env := map[string]string{
		"LEOFLOW_SECRETS_BACKEND":        "airflow.providers.amazon.aws.secrets.secrets_manager.SecretsManagerBackend",
		"LEOFLOW_SECRETS_BACKEND_KWARGS": `{"variables_prefix":"airflow/variables"}`,
	}
	w := &agent.WarmRunner{}
	if err := configureWarmHooks(w, func(k string) string { return env[k] }); err != nil {
		t.Fatalf("configureWarmHooks: %v", err)
	}
	if w.Resolver == nil || !w.SecretBackend.Variables {
		t.Errorf("resolver %v backend %+v, want a resolver serving variables", w.Resolver, w.SecretBackend)
	}

	none := &agent.WarmRunner{}
	if err := configureWarmHooks(none, func(string) string { return "" }); err != nil || none.Resolver != nil {
		t.Errorf("no backend: err=%v resolver=%v, want nil and nil", err, none.Resolver)
	}

	env["LEOFLOW_SECRETS_BACKEND_KWARGS"] = "{not json"
	if err := configureWarmHooks(&agent.WarmRunner{}, func(k string) string { return env[k] }); err == nil {
		t.Error("malformed kwargs accepted, want the worker refused")
	}
}
