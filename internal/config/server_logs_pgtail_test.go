package config

import "testing"

// TestPostgresTailFollowsTheEditionAndRedis: the live tail runs on Postgres
// in a Cluster server without Redis (ADR 0117, #2733), stays in process in
// Lite, and on Redis when it is configured; on_demand is the default of
// both shared tails. A server split into api and scheduler processes runs
// the tail on Postgres whatever its edition, since a tail kept in one
// process cannot reach a follower on another.
func TestPostgresTailFollowsTheEditionAndRedis(t *testing.T) {
	cases := []struct {
		edition, role, redis string
		postgres, shared     bool
	}{
		{EditionCluster, "", "", true, true},
		{EditionProAlias, "", "", true, true},
		{EditionLite, "", "", false, false},
		{"", "", "", false, false},
		{"", RoleAll, "", false, false},
		{"", RoleAPI, "", true, true},
		{"", RoleScheduler, "", true, true},
		{EditionCluster, "", "redis://r:6379/0", false, true},
		{EditionLite, "", "redis://r:6379/0", false, true},
		{"", RoleAPI, "redis://r:6379/0", false, true},
	}
	for _, tc := range cases {
		c := &ServerConfig{}
		c.UI.Edition = tc.edition
		c.Server.Role = tc.role
		c.Redis.URL = tc.redis
		if got := c.PostgresTail(); got != tc.postgres {
			t.Errorf("%s, role %q, redis %q: PostgresTail = %v, want %v", tc.edition, tc.role, tc.redis, got, tc.postgres)
		}
		if got := c.SharedTail(); got != tc.shared {
			t.Errorf("%s, role %q, redis %q: SharedTail = %v, want %v", tc.edition, tc.role, tc.redis, got, tc.shared)
		}
		if got := c.Logs.Tail.OnDemand(c.SharedTail()); got != tc.shared {
			t.Errorf("%s, role %q, redis %q: unset publish is on_demand = %v, want %v", tc.edition, tc.role, tc.redis, got, tc.shared)
		}
	}
}

// TestValidateRefusesAlwaysOnThePostgresTail: logs.tail.publish always is
// refused where the tail runs on Postgres, since every NOTIFY takes the
// commit lock, and still accepted with Redis or in Lite.
func TestValidateRefusesAlwaysOnThePostgresTail(t *testing.T) {
	c := validServerConfig(t)
	c.UI.Edition = EditionCluster
	c.Logs.Tail.Publish = LogTailPublishAlways
	if err := c.validateLogs(); err == nil {
		t.Error("validateLogs accepted always on the Postgres tail")
	}
	c.Logs.Tail.Publish = LogTailPublishOnDemand
	if err := c.validateLogs(); err != nil {
		t.Errorf("validateLogs refused on_demand on the Postgres tail: %v", err)
	}
	c.Logs.Tail.Publish = LogTailPublishAlways
	c.Redis.URL = "redis://r:6379/0"
	if err := c.validateLogs(); err != nil {
		t.Errorf("validateLogs refused always with Redis: %v", err)
	}
	c.Redis.URL = ""
	c.UI.Edition = EditionLite
	if err := c.validateLogs(); err != nil {
		t.Errorf("validateLogs refused always in Lite: %v", err)
	}
}
