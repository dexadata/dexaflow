package cli

import (
	"bytes"
	"strings"
	"testing"
)

// TestAnnounceReadyOffersTheFriendlyNameOnlyWithALogin: without an admin the
// server answers loopback names only, so the banner offers a friendly name only
// when there is a login and the name resolves. dexaflow.local is the name it
// suggests; a machine whose hosts file still maps leoflow.local (the name from
// before the rename) keeps being offered that one.
func TestAnnounceReadyOffersTheFriendlyNameOnlyWithALogin(t *testing.T) {
	orig := friendlyResolves
	t.Cleanup(func() { friendlyResolves = orig })
	for _, tc := range []struct {
		name     string
		admin    string
		resolves []string
		want     string // the friendly URL offered, "" for none
		tip      bool
	}{
		{"login and the new name resolves", "admin@example.com", []string{"dexaflow.local", "leoflow.local"}, "http://dexaflow.local:8088", false},
		{"login and only the old name resolves", "admin@example.com", []string{"leoflow.local"}, "http://leoflow.local:8088", false},
		{"no login", "", []string{"dexaflow.local"}, "", false},
		{"does not resolve", "admin@example.com", nil, "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			friendlyResolves = func(host string) bool {
				for _, h := range tc.resolves {
					if h == host {
						return true
					}
				}
				return false
			}
			var out bytes.Buffer
			announceReady(&out, "127.0.0.1", 8088, tc.admin, "/ws", 0)
			got := out.String()
			for _, u := range []string{"http://dexaflow.local:8088", "http://leoflow.local:8088"} {
				if offered := strings.Contains(got, "or:      "+u); offered != (u == tc.want) {
					t.Errorf("banner offers %s = %v, want %v:\n%s", u, offered, u == tc.want, got)
				}
			}
			wantTip := "add '127.0.0.1 dexaflow.local' to /etc/hosts"
			if hasTip := strings.Contains(got, wantTip); hasTip != tc.tip {
				t.Errorf("tip %q shown = %v, want %v:\n%s", wantTip, hasTip, tc.tip, got)
			}
		})
	}
}
