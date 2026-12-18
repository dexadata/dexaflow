package config

import "github.com/dexadata/dexaflow/internal/domain"

// TenancySection is tenancy.* (#2762).
type TenancySection struct {
	// Mode (tenancy.mode) is single, the default, or multi. Under single the
	// operator service API refuses to create a tenant next to "default"; a
	// database that already holds several tenants is served as under multi.
	// DEXAFLOW_TENANCY_MODE (legacy LEOFLOW_TENANCY_MODE).
	Mode domain.TenancyMode `mapstructure:"mode"`
}

// validateTenancy refuses a tenancy.mode other than single or multi, so a typo
// fails at boot instead of quietly running the default.
func (c *ServerConfig) validateTenancy() error {
	_, err := domain.ParseTenancyMode(string(c.Tenancy.Mode))
	return err
}
