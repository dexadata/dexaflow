package config

import (
	"strings"
	"testing"

	"github.com/dexadata/dexaflow/internal/reqlimit"
)

func TestLoadServerBindsRequestLimits(t *testing.T) {
	t.Setenv("DEXAFLOW_SERVER_RATE_LIMIT_PER_TENANT_RATE", "2.5")
	t.Setenv("DEXAFLOW_SERVER_RATE_LIMIT_PER_TENANT_BURST", "10")
	t.Setenv("DEXAFLOW_SERVER_RATE_LIMIT_WRITES_RATE", "0.5")
	t.Setenv("DEXAFLOW_SERVER_RATE_LIMIT_REPLICAS", "3")
	c, err := LoadServer("", nil)
	if err != nil {
		t.Fatalf("LoadServer() = %v", err)
	}
	rl := c.Server.RateLimit
	if rl.PerTenant.Budget() != (reqlimit.Budget{Rate: 2.5, Burst: 10}) || rl.Replicas != 3 || !rl.On() {
		t.Fatalf("RateLimit = %+v", rl)
	}
	if got := rl.Writes.Budget(); got != (reqlimit.Budget{Rate: 0.5, Burst: 1}) {
		t.Errorf("writes budget = %+v, want the rate rounded up as the burst", got)
	}
	if rl.PerToken.Budget().On() {
		t.Error("an unset budget must be off")
	}
}

func TestRequestLimitsOffByDefault(t *testing.T) {
	c, err := LoadServer("", nil)
	if err != nil {
		t.Fatal(err)
	}
	if c.Server.RateLimit.On() || c.Server.RateLimit.Replicas != 1 {
		t.Errorf("default RateLimit = %+v, want off with 1 replica", c.Server.RateLimit)
	}
}

func TestRequestLimitsValidation(t *testing.T) {
	for name, tc := range map[string]struct {
		mutate func(*RequestLimitSection)
		want   string
	}{
		"negative rate":     {func(s *RequestLimitSection) { s.PerToken.Rate = -1 }, "per_token.rate"},
		"rate too small":    {func(s *RequestLimitSection) { s.PerTenant.Rate = 0.0001 }, "at least 0.001"},
		"negative burst":    {func(s *RequestLimitSection) { s.Writes.Burst = -1 }, "writes.burst"},
		"negative replicas": {func(s *RequestLimitSection) { s.Replicas = -1 }, "replicas must not be negative"},
	} {
		t.Run(name, func(t *testing.T) {
			c := validServerConfig(t)
			c.Server.RateLimit.Replicas = 1
			tc.mutate(&c.Server.RateLimit)
			if err := c.Validate(); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Validate() = %v, want an error naming %q", err, tc.want)
			}
		})
	}
}
