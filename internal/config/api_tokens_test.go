package config

import (
	"testing"
	"time"
)

// TestAPITokenMaxTTL: the limit defaults to 90 days and must lie between one
// hour and 365 days.
func TestAPITokenMaxTTL(t *testing.T) {
	c, err := LoadServer("", nil)
	if err != nil {
		t.Fatal(err)
	}
	if c.Auth.APITokens.MaxTTL != 90*24*time.Hour {
		t.Fatalf("default max_ttl = %s, want 2160h", c.Auth.APITokens.MaxTTL)
	}
	for ttl, ok := range map[time.Duration]bool{
		time.Hour: true, 365 * 24 * time.Hour: true, 30 * time.Minute: false, 366 * 24 * time.Hour: false, -time.Hour: false, 0: true,
	} {
		c.Auth.APITokens.MaxTTL = ttl
		if err := c.validateAPITokenMaxTTL(); (err == nil) != ok {
			t.Errorf("max_ttl %s: err = %v, want accepted = %v", ttl, err, ok)
		}
	}
}
