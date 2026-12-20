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

// TestValidateBasePathAgainstPublicURLs (#1145): with a prefix set, the
// public URL must name it and the OIDC callback must sit under it, or the
// links and the sign-in leave the prefix and 404.
func TestValidateBasePathAgainstPublicURLs(t *testing.T) {
	cases := []struct {
		public, redirect string
		ok               bool
	}{
		{"", "", true},
		{"https://h.example/dexaflow", "https://h.example/dexaflow/api/v2/auth/oidc/callback", true},
		{"https://h.example/dexaflow/", "", true},
		{"https://h.example", "", false},
		{"https://h.example/other", "", false},
		{"", "https://h.example/api/v2/auth/oidc/callback", false},
		{"", "https://h.example/dexaflowx/api/v2/auth/oidc/callback", false},
	}
	for _, tc := range cases {
		c := &ServerConfig{}
		c.Server.BasePath = "/dexaflow"
		c.Server.PublicURL = tc.public
		c.Auth.OIDC.RedirectURL = tc.redirect
		if err := c.validateBasePath(); (err == nil) != tc.ok {
			t.Errorf("public %q, redirect %q: err = %v, want accepted %v", tc.public, tc.redirect, err, tc.ok)
		}
	}
	c := &ServerConfig{}
	c.Server.PublicURL = "https://h.example/behind-a-rewrite"
	if err := c.validateBasePath(); err != nil {
		t.Errorf("without a prefix the public URL path is not checked: %v", err)
	}
}
