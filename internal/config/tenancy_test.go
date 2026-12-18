package config

import (
	"strings"
	"testing"

	"github.com/dexadata/dexaflow/internal/domain"
)

// An install runs one tenant unless the operator asks for more (#2762).
func TestTenancyModeIsSingleByDefault(t *testing.T) {
	c, err := LoadServer("", nil)
	if err != nil {
		t.Fatalf("LoadServer: %v", err)
	}
	if c.Tenancy.Mode != domain.TenancySingle {
		t.Errorf("tenancy.mode = %q, want %q", c.Tenancy.Mode, domain.TenancySingle)
	}
}

// The environment is the only override path a Helm install has.
func TestTenancyModeBindsFromTheEnvironment(t *testing.T) {
	for _, prefix := range []string{"DEXAFLOW_", "LEOFLOW_"} {
		t.Run(prefix, func(t *testing.T) {
			t.Setenv(prefix+"TENANCY_MODE", "multi")
			c, err := LoadServer("", nil)
			if err != nil {
				t.Fatalf("LoadServer: %v", err)
			}
			if c.Tenancy.Mode != domain.TenancyMulti {
				t.Errorf("tenancy.mode = %q, want %q", c.Tenancy.Mode, domain.TenancyMulti)
			}
		})
	}
}

// A typo fails the boot instead of quietly running the default.
func TestValidateTenancyMode(t *testing.T) {
	for value, ok := range map[domain.TenancyMode]bool{
		"": true, "single": true, "multi": true, "Multi": false, "true": false,
	} {
		c := validWarmConfig()
		c.Tenancy.Mode = value
		err := c.Validate()
		if ok && err != nil {
			t.Errorf("Validate(tenancy.mode=%q) = %v, want nil", value, err)
		}
		if !ok && (err == nil || !strings.Contains(err.Error(), "tenancy.mode")) {
			t.Errorf("Validate(tenancy.mode=%q) = %v, want an error naming tenancy.mode", value, err)
		}
	}
}
