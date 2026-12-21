package main

import "testing"

// TestAgentTransportFromEnv locks #2690's step toward TLS by default: the
// agent keeps today's plaintext default when LEOFLOW_AGENT_INSECURE is unset,
// so Lite and Docker runs keep working, but says so, because the default
// changes to TLS in v1.0.0. An explicit value is never warned about.
func TestAgentTransportFromEnv(t *testing.T) {
	cases := []struct {
		name         string
		val          string
		set          bool
		wantInsecure bool
		wantWarn     bool
	}{
		{name: "unset keeps plaintext and warns", wantInsecure: true, wantWarn: true},
		{name: "empty is unset", val: "", set: true, wantInsecure: true, wantWarn: true},
		{name: "false is TLS", val: "false", set: true, wantInsecure: false},
		{name: "true is plaintext, chosen", val: "true", set: true, wantInsecure: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.set {
				t.Setenv("LEOFLOW_AGENT_INSECURE", tc.val)
			}
			insecure, warn := agentTransportFromEnv()
			if insecure != tc.wantInsecure || warn != tc.wantWarn {
				t.Errorf("agentTransportFromEnv() = (%v, %v), want (%v, %v)", insecure, warn, tc.wantInsecure, tc.wantWarn)
			}
		})
	}
}
