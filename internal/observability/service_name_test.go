package observability

import (
	"context"
	"testing"

	"go.opentelemetry.io/otel/attribute"
)

// TestServiceNameHonorsOTelServiceName pins #3057: OTEL_SERVICE_NAME, the
// standard OpenTelemetry variable, overrides the name a binary passes.
func TestServiceNameHonorsOTelServiceName(t *testing.T) {
	t.Setenv("OTEL_SERVICE_NAME", "")
	if got := serviceName("dexaflow-server"); got != "dexaflow-server" {
		t.Errorf("serviceName without OTEL_SERVICE_NAME = %q, want dexaflow-server", got)
	}
	t.Setenv("OTEL_SERVICE_NAME", "orchestrator-eu")
	if got := serviceName("dexaflow-server"); got != "orchestrator-eu" {
		t.Errorf("serviceName with OTEL_SERVICE_NAME = %q, want orchestrator-eu", got)
	}
}

// TestTracerResourceCarriesTheServiceName pins the resource the exporter sends.
func TestTracerResourceCarriesTheServiceName(t *testing.T) {
	res, err := newResource(context.Background(), "dexaflow-server")
	if err != nil {
		t.Fatalf("newResource: %v", err)
	}
	v, ok := res.Set().Value(attribute.Key("service.name"))
	if !ok || v.AsString() != "dexaflow-server" {
		t.Errorf("service.name = %v (set %v), want dexaflow-server", v.AsString(), ok)
	}
}

// TestSetupTracerScopeIsDexaflow pins the scope of the tracer Setup hands out:
// dexaflow, whatever the service name (#3057).
func TestSetupTracerScopeIsDexaflow(t *testing.T) {
	if TracerScope != "dexaflow" {
		t.Errorf("TracerScope = %q, want dexaflow", TracerScope)
	}
}
