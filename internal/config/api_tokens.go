package config

import (
	"fmt"
	"time"
)

// The bounds of auth.api_tokens.max_ttl: the shortest lifetime a token may
// have at all, and the longest any release has allowed.
const (
	minAPITokenMaxTTL = time.Hour
	maxAPITokenMaxTTL = 365 * 24 * time.Hour
)

// validateAPITokenMaxTTL refuses an auth.api_tokens.max_ttl outside one hour
// to 365 days. Zero, a configuration built without the defaults, leaves the
// API's own 90 days.
func (c *ServerConfig) validateAPITokenMaxTTL() error {
	if ttl := c.Auth.APITokens.MaxTTL; ttl != 0 && (ttl < minAPITokenMaxTTL || ttl > maxAPITokenMaxTTL) {
		return fmt.Errorf("auth.api_tokens.max_ttl is %s; it must be between 1h and 8760h (365 days)", ttl)
	}
	return nil
}
