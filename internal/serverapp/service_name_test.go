package serverapp

import "testing"

// TestServerServiceNameIsDexaflow pins the service.name of the control plane's
// spans: dexaflow-server since 0.7.0, leoflow-server before (#3057).
func TestServerServiceNameIsDexaflow(t *testing.T) {
	if serverServiceName != "dexaflow-server" {
		t.Errorf("serverServiceName = %q, want dexaflow-server", serverServiceName)
	}
}
