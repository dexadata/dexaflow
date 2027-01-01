package config

import "testing"

// TestOTelEndpointDefaultsEmpty pins the 0.7.0 default (#3052): no endpoint
// unless one is set, so tracing turned on without one fails boot in
// observability.Setup instead of exporting to localhost:4317.
func TestOTelEndpointDefaultsEmpty(t *testing.T) {
	t.Setenv("DEXAFLOW_OBSERVABILITY_OTEL_ENABLED", "true")
	c, err := LoadServer("", nil)
	if err != nil {
		t.Fatalf("LoadServer() error = %v", err)
	}
	if got := c.Observability.OTel.Endpoint; got != "" {
		t.Fatalf("observability.otel.endpoint defaults to %q, want empty", got)
	}
}

// TestOTelEndpointSetIsKept pins that an explicit endpoint, a collector in the
// same pod included, still reaches the exporter.
func TestOTelEndpointSetIsKept(t *testing.T) {
	for _, env := range []string{"DEXAFLOW_OBSERVABILITY_OTEL_ENDPOINT", "LEOFLOW_OBSERVABILITY_OTEL_ENDPOINT"} {
		t.Run(env, func(t *testing.T) {
			t.Setenv(env, "localhost:4317")
			c, err := LoadServer("", nil)
			if err != nil {
				t.Fatalf("LoadServer() error = %v", err)
			}
			if got := c.Observability.OTel.Endpoint; got != "localhost:4317" {
				t.Fatalf("%s=localhost:4317 gave endpoint %q", env, got)
			}
		})
	}
}
