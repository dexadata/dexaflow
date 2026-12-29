package serverapp

import (
	"testing"

	"github.com/dexadata/dexaflow/internal/config"
	"github.com/dexadata/dexaflow/internal/dispatch"
)

// TestSubprocessDispatcherCarriesTheSecretsBackend: the external secrets
// backend configured for the server reaches the Lite dispatcher as it reaches
// the pod path one (ADR 0060). Registration already accepts a DAG that
// declares secrets only the backend holds (secretsCoverage), so a Lite task
// that did not get the backend failed at run time on a secret it was promised.
func TestSubprocessDispatcherCarriesTheSecretsBackend(t *testing.T) {
	cfg := &config.ServerConfig{}
	cfg.Executor.Type = "subprocess"
	cfg.Secrets.Backend = "airflow.providers.amazon.aws.secrets.secrets_manager.SecretsManagerBackend"
	cfg.Secrets.BackendKwargs = `{"variables_prefix":"v"}`
	for name, configure := range map[string]func(*dispatch.Dispatcher){
		"subprocess": func(d *dispatch.Dispatcher) { configureSubprocessDispatcher(d, cfg, nil) },
		"kubernetes": func(d *dispatch.Dispatcher) { configureK8sDispatcher(d, cfg, nil, nil) },
	} {
		d := dispatch.NewDispatcher(nil, nil, nil, "", 0)
		configure(d)
		class, kwargs := d.SecretsBackend()
		if class != cfg.Secrets.Backend || kwargs != secretsKwargsJSON(cfg.Secrets) {
			t.Errorf("%s dispatcher: backend %q kwargs %q, want %q %q", name, class, kwargs, cfg.Secrets.Backend, secretsKwargsJSON(cfg.Secrets))
		}
	}
}
