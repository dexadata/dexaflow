package serverapp

import (
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/config"
	"github.com/dexadata/dexaflow/internal/executor"
)

// The operator's secrets.backend reaches the warm-pod spec as it reaches a
// dedicated task pod through the dispatcher, kwargs as the same JSON string.
func TestWarmPodSpecFuncCarriesTheSecretsBackend(t *testing.T) {
	authn := auth.NewJWTAuthenticator(nil, "secret", time.Hour)
	cfg := &config.ServerConfig{}
	cfg.Secrets.Backend = "airflow.providers.amazon.aws.secrets.secrets_manager.SecretsManagerBackend"
	cfg.Secrets.BackendKwargs = `{"variables_prefix":"airflow/variables"}`
	spec, err := warmPodSpecFunc(cfg, authn, "cp:9000", nil)(executor.WarmTarget{DagVersionID: "dv-1", Image: "reg/dag:v1"})
	if err != nil {
		t.Fatalf("warmPodSpecFunc: %v", err)
	}
	if spec.SecretsBackend != cfg.Secrets.Backend || spec.SecretsBackendKwargs != cfg.Secrets.BackendKwargs {
		t.Errorf("spec backend = %q %q, want %q %q", spec.SecretsBackend, spec.SecretsBackendKwargs, cfg.Secrets.Backend, cfg.Secrets.BackendKwargs)
	}

	none, err := warmPodSpecFunc(&config.ServerConfig{}, authn, "cp:9000", nil)(executor.WarmTarget{DagVersionID: "dv-1", Image: "reg/dag:v1"})
	if err != nil {
		t.Fatalf("warmPodSpecFunc: %v", err)
	}
	if none.SecretsBackend != "" {
		t.Errorf("no backend configured: spec.SecretsBackend = %q, want empty", none.SecretsBackend)
	}
}
