package config

import "testing"

func TestValidatePublicURL(t *testing.T) {
	for _, tc := range []struct {
		url string
		ok  bool
	}{
		{"", true},
		{"https://dexaflow.example.com", true},
		{"http://localhost:8080/", true},
		{"https://example.com/dexaflow", true},
		{"dexaflow.example.com", false},
		{"ftp://example.com", false},
		{"https://", false},
		{"https://example.com/?a=1", false},
		{"https://example.com/#x", false},
		{"https://user:pw@example.com", false},
	} {
		c := &ServerConfig{}
		c.Server.PublicURL = tc.url
		if err := c.validatePublicURL(); (err == nil) != tc.ok {
			t.Errorf("validatePublicURL(%q) = %v, want ok=%v", tc.url, err, tc.ok)
		}
	}
}
