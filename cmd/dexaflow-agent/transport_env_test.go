package main

import "testing"

// TestAgentTransportFromEnv locks the 0.7.0 default (#2810): the agent dials
// with TLS unless LEOFLOW_AGENT_INSECURE is exactly true. Every built-in
// executor states the mode, so an unset variable only reaches a custom
// launcher, which now gets TLS instead of plaintext.
func TestAgentTransportFromEnv(t *testing.T) {
	cases := []struct {
		name         string
		val          string
		set          bool
		wantInsecure bool
	}{
		{name: "unset is TLS"},
		{name: "empty is TLS", val: "", set: true},
		{name: "false is TLS", val: "false", set: true},
		{name: "true is plaintext", val: "true", set: true, wantInsecure: true},
		{name: "anything else is TLS", val: "yes", set: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.set {
				t.Setenv("LEOFLOW_AGENT_INSECURE", tc.val)
			} else {
				t.Setenv("LEOFLOW_AGENT_INSECURE", "")
			}
			if got := agentInsecureFromEnv(); got != tc.wantInsecure {
				t.Errorf("agentInsecureFromEnv() = %v, want %v", got, tc.wantInsecure)
			}
		})
	}
}
