package serverapp

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"

	"github.com/dexadata/dexaflow/internal/config"
)

// With tracing on and no endpoint set, the server sends spans to the
// default localhost:4317: the chart's empty observability.otel.endpoint does
// not override it, so the empty-endpoint check of observability.Setup never
// sees it. Boot names the setting, in every role, since every role exports.
func TestWarnStartupNamesTheDefaultOTelEndpoint(t *testing.T) {
	t.Parallel()
	cfg := &config.ServerConfig{}
	cfg.Server.Role = "api"
	cfg.Observability.OTel.Enabled = true
	cfg.Observability.OTel.Endpoint = config.DefaultOTelEndpoint
	var buf bytes.Buffer
	warnStartup(cfg, slog.New(slog.NewTextHandler(&buf, nil)))
	if !strings.Contains(buf.String(), "config_key=observability.otel.endpoint") {
		t.Fatalf("no warning for the default OTel endpoint; log:\n%s", buf.String())
	}
}

// A collector address the operator set, or tracing off, warns nothing.
func TestOTelEndpointWarningsStayQuiet(t *testing.T) {
	t.Parallel()
	for name, sec := range map[string]config.OTelSection{
		"disabled":     {Enabled: false, Endpoint: config.DefaultOTelEndpoint},
		"set endpoint": {Enabled: true, Endpoint: "otel-collector.monitoring:4317"},
	} {
		if got := otelEndpointWarnings(sec); len(got) != 0 {
			t.Errorf("%s: got %v, want no warning", name, got)
		}
	}
}
