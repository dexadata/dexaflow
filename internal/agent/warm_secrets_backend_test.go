package agent

import (
	"testing"

	"github.com/dexadata/dexaflow/internal/agent/secretsource"
)

// Each attempt on a warm worker resolves external secrets with the worker's
// resolver, as a dedicated pod's single attempt does (ADR 0060): without it the
// attempt's chain is the vault only.
func TestWarmAttemptUsesTheWorkersSecretResolver(t *testing.T) {
	res := fakeResolver{vars: map[string]string{"FOO": "bar"}}
	backend := secretsource.Backend{Variables: true, VariablesPrefix: "airflow/variables"}
	w := &WarmRunner{Resolver: res, SecretBackend: backend}
	r := w.attemptRunner(&recordingSink{})
	if r.Resolver == nil {
		t.Fatal("attempt runner has no secret resolver")
	}
	if r.SecretBackend != backend {
		t.Errorf("attempt SecretBackend = %+v, want %+v", r.SecretBackend, backend)
	}
	if (&WarmRunner{}).attemptRunner(&recordingSink{}).Resolver != nil {
		t.Error("a worker with no backend gave its attempt a resolver")
	}
}
