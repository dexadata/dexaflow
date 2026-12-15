package cli

import (
	"bytes"
	"strings"
	"testing"
)

// TestAnnounceReadyOffersTheFriendlyNameOnlyWithALogin: without an admin the
// server answers loopback names only, so the banner offers leoflow.local only
// when there is a login and the name resolves.
func TestAnnounceReadyOffersTheFriendlyNameOnlyWithALogin(t *testing.T) {
	orig := friendlyResolves
	t.Cleanup(func() { friendlyResolves = orig })
	for _, tc := range []struct {
		name     string
		admin    string
		resolves bool
		want     bool
	}{
		{"login and resolves", "admin@leoflow.local", true, true},
		{"no login", "", true, false},
		{"does not resolve", "admin@leoflow.local", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			friendlyResolves = func() bool { return tc.resolves }
			var out bytes.Buffer
			announceReady(&out, "127.0.0.1", 8088, tc.admin, "/ws", 0)
			if got := strings.Contains(out.String(), "http://"+friendlyHost); got != tc.want {
				t.Errorf("banner offers %s = %v, want %v:\n%s", friendlyHost, got, tc.want, out.String())
			}
		})
	}
}
