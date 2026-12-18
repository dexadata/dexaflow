package domain

import (
	"errors"
	"fmt"
)

// DefaultTenant is the tenant the first migration creates, the only one a
// single-tenant install has.
const DefaultTenant = "default"

// TenancyMode is tenancy.mode (#2762): whether the operator service API may
// create tenants next to DefaultTenant.
type TenancyMode string

// The values of tenancy.mode.
const (
	// TenancySingle refuses to create a second tenant. The default. A
	// database that already holds several tenants keeps working as under
	// TenancyMulti, so an upgrade changes nothing for it.
	TenancySingle TenancyMode = "single"
	// TenancyMulti lets the service API create any number of tenants.
	TenancyMulti TenancyMode = "multi"
)

// ErrSingleTenant is returned when a write would create a second tenant on a
// single-tenant install. The API maps it to 403: the request is well formed,
// and it succeeds once the operator sets tenancy.mode to multi.
var ErrSingleTenant = errors.New("single-tenant install")

// ParseTenancyMode reads a configured tenancy.mode: "" is TenancySingle, and
// any value other than single or multi is an error naming the key.
func ParseTenancyMode(s string) (TenancyMode, error) {
	switch m := TenancyMode(s); m {
	case "":
		return TenancySingle, nil
	case TenancySingle, TenancyMulti:
		return m, nil
	}
	return "", fmt.Errorf("tenancy.mode %q must be %q or %q", s, TenancySingle, TenancyMulti)
}
