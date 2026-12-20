package config

import (
	"fmt"
	"math"

	"github.com/dexadata/dexaflow/internal/reqlimit"
)

// RequestRateSection is one token bucket of the API's request limits
// (#2739): Rate requests a second on average and Burst at once. A Rate of 0
// (the default) turns the bucket off; a Burst of 0 means the rate rounded up.
type RequestRateSection struct {
	Rate  float64 `mapstructure:"rate"`
	Burst int     `mapstructure:"burst"`
}

// Budget is the bucket as the limiter takes it.
func (r RequestRateSection) Budget() reqlimit.Budget {
	if r.Rate <= 0 {
		return reqlimit.Budget{}
	}
	burst := r.Burst
	if burst <= 0 {
		burst = int(math.Ceil(r.Rate))
	}
	return reqlimit.Budget{Rate: r.Rate, Burst: burst}
}

// RequestLimitSection holds the per-tenant and per-token request limits of
// the API (server.rate_limit, #2739), off by default. They apply to
// authenticated /api/ and /ui/ requests, sign-in and health routes excepted.
type RequestLimitSection struct {
	// PerTenant bounds every request of one tenant, whoever makes it.
	PerTenant RequestRateSection `mapstructure:"per_tenant"`
	// PerToken bounds the requests of one credential: an API token, a
	// bearer, or a browser session.
	PerToken RequestRateSection `mapstructure:"per_token"`
	// Writes bounds one tenant's requests that change something (anything
	// but GET, HEAD and OPTIONS: a trigger, a clear, a mark state), on top
	// of PerTenant.
	Writes RequestRateSection `mapstructure:"writes"`
	// Replicas is how many API replicas share the budgets when they are not
	// shared through Redis: with no Redis, and with Redis while it fails,
	// each replica enforces 1/Replicas of every budget. 0 means 1.
	Replicas int `mapstructure:"replicas"`
}

// On reports whether any request limit is configured.
func (s RequestLimitSection) On() bool {
	return s.PerTenant.Rate > 0 || s.PerToken.Rate > 0 || s.Writes.Rate > 0
}

// minRequestRate is the smallest rate a budget may set: one request every
// 1000 seconds. Below it a bucket would take longer than a day to refill.
const minRequestRate = 0.001

func (s RequestLimitSection) validate() error {
	for _, nr := range []struct {
		name string
		r    RequestRateSection
	}{{"per_tenant", s.PerTenant}, {"per_token", s.PerToken}, {"writes", s.Writes}} {
		name, r := nr.name, nr.r
		if r.Rate < 0 || math.IsNaN(r.Rate) || math.IsInf(r.Rate, 0) || (r.Rate > 0 && r.Rate < minRequestRate) {
			return fmt.Errorf("server.rate_limit.%s.rate must be 0 (no limit) or a finite number of requests a second of at least %v (got %v)", name, minRequestRate, r.Rate)
		}
		if r.Burst < 0 {
			return fmt.Errorf("server.rate_limit.%s.burst must not be negative (got %d)", name, r.Burst)
		}
	}
	if s.Replicas < 0 {
		return fmt.Errorf("server.rate_limit.replicas must not be negative (got %d); 0 and 1 both mean one replica", s.Replicas)
	}
	return nil
}
