package config

import (
	"strings"
	"testing"
	"time"
)

func TestGridCacheTTLMustNotBeNegative(t *testing.T) {
	c := validServerConfig(t)
	c.UI.GridCacheTTL = -time.Second
	if err := c.Validate(); err == nil || !strings.Contains(err.Error(), "ui.grid_cache_ttl must not be negative") {
		t.Fatalf("Validate() = %v, want the negative TTL refused", err)
	}
	c.UI.GridCacheTTL = 0
	if err := c.Validate(); err != nil {
		t.Fatalf("Validate() with the cache off = %v", err)
	}
}

func TestGridCacheTTLDefaultsToOneSecond(t *testing.T) {
	c, err := LoadServer("", nil)
	if err != nil {
		t.Fatal(err)
	}
	if c.UI.GridCacheTTL != time.Second {
		t.Errorf("GridCacheTTL = %s, want 1s", c.UI.GridCacheTTL)
	}
}
