package config

import "testing"

// TestValidateBasePath (#1145): only a clean path prefix is accepted.
func TestValidateBasePath(t *testing.T) {
	for p, ok := range map[string]bool{
		"":                 true,
		"/dexaflow":        true,
		"/team-a/dexaflow": true,
		"dexaflow":         false,
		"/dexaflow/":       false,
		"/":                false,
		"//dexaflow":       false,
		"/a/../b":          false,
		"/a/./b":           false,
		"/dexa flow":       false,
		"/dexa%2fflow":     false,
	} {
		c := &ServerConfig{}
		c.Server.BasePath = p
		if err := c.validateBasePath(); (err == nil) != ok {
			t.Errorf("%q: err = %v, want accepted %v", p, err, ok)
		}
	}
}
