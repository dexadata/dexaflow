package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const testIAPAudience = "/projects/123456789/global/backendServices/987654321"

// iapBase is a valid auth.provider: iap config; each case breaks one thing.
func iapBase() *ServerConfig {
	c := &ServerConfig{}
	c.UI.Edition = "pro"
	c.Auth.Provider = AuthProviderIAP
	c.Auth.JWT.Secret = testJWTSecret
	c.Auth.IAP.Audience = testIAPAudience
	c.Auth.IAP.Tenant = "default"
	c.Auth.IAP.ClockSkewSeconds = 30
	return c
}

func TestValidateIAPAcceptsBothTenantModes(t *testing.T) {
	if err := iapBase().validateIAP(); err != nil {
		t.Fatalf("fixed tenant: %v", err)
	}
	c := iapBase()
	c.Auth.IAP.Tenant = ""
	c.Auth.IAP.TenantClaim = "hd"
	c.Auth.IAP.TenantClaims = map[string]string{"corp.example": "default"}
	c.Auth.IAP.JWKSURL = "https://keys.example/jwk"
	if err := c.validateIAP(); err != nil {
		t.Fatalf("hd pin: %v", err)
	}
	if err := iapBase().validateProvider(); err != nil {
		t.Fatalf("validateProvider does not accept iap: %v", err)
	}
}

func TestValidateIAPFailsClosed(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(*ServerConfig)
		want   string
	}{
		{"lite edition", func(c *ServerConfig) { c.UI.Edition = "" }, "cluster edition"},
		{"no audience", func(c *ServerConfig) { c.Auth.IAP.Audience = "" }, "auth.iap.audience"},
		{"client id as audience", func(c *ServerConfig) { c.Auth.IAP.Audience = "123-abc.apps.googleusercontent.com" }, "auth.iap.audience"},
		{"app engine audience", func(c *ServerConfig) { c.Auth.IAP.Audience = "/projects/1/apps/my-app" }, "auth.iap.audience"},
		{"no tenant decision", func(c *ServerConfig) { c.Auth.IAP.Tenant = "" }, "auth.iap.tenant"},
		{"claim without map", func(c *ServerConfig) { c.Auth.IAP.Tenant = ""; c.Auth.IAP.TenantClaim = "hd" }, "auth.iap.tenant"},
		{"both tenant modes", func(c *ServerConfig) {
			c.Auth.IAP.TenantClaim = "hd"
			c.Auth.IAP.TenantClaims = map[string]string{"corp.example": "default"}
		}, "not both"},
		{"blank tenant in map", func(c *ServerConfig) {
			c.Auth.IAP.Tenant = ""
			c.Auth.IAP.TenantClaim = "hd"
			c.Auth.IAP.TenantClaims = map[string]string{"corp.example": " "}
		}, "blank name"},
		{"http jwks", func(c *ServerConfig) { c.Auth.IAP.JWKSURL = "http://keys.example/jwk" }, "jwks_url"},
		{"negative skew", func(c *ServerConfig) { c.Auth.IAP.ClockSkewSeconds = -1 }, "clock_skew_seconds"},
		{"huge skew", func(c *ServerConfig) { c.Auth.IAP.ClockSkewSeconds = 301 }, "clock_skew_seconds"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := iapBase()
			tc.mutate(c)
			err := c.validateIAP()
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("validateIAP = %v, want an error naming %q", err, tc.want)
			}
		})
	}
}

func TestValidateIAPSkewBounds(t *testing.T) {
	for _, s := range []int{0, 300} {
		c := iapBase()
		c.Auth.IAP.ClockSkewSeconds = s
		if err := c.validateIAP(); err != nil {
			t.Errorf("skew %d refused: %v", s, err)
		}
	}
}

// The hd pin keys are domains, so they take the same raw-YAML route as the
// OIDC maps (#826), and the defaults keep require_assertion on.
func TestLoadServerIAPSection(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	body := `
ui:
  edition: pro
auth:
  provider: iap
  jwt:
    secret: "` + testJWTSecret + `"
  iap:
    audience: /projects/1/global/backendServices/2
    tenant_claim: hd
    tenant_claims:
      "corp.example.co.uk": default
`
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	c, err := LoadServer(path, nil)
	if err != nil {
		t.Fatalf("LoadServer: %v", err)
	}
	if got := c.Auth.IAP.TenantClaims["corp.example.co.uk"]; got != "default" {
		t.Errorf("tenant_claims[corp.example.co.uk] = %q, want default (dotted key split)", got)
	}
	if !c.Auth.IAP.RequireAssertion || !c.Auth.IAP.JITProvisioning || c.Auth.IAP.ClockSkewSeconds != 30 {
		t.Errorf("defaults = require %v jit %v skew %d, want true true 30",
			c.Auth.IAP.RequireAssertion, c.Auth.IAP.JITProvisioning, c.Auth.IAP.ClockSkewSeconds)
	}
}
