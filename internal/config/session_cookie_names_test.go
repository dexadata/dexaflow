package config

import "testing"

// TestSessionCookieNames pins #2809 over the four combinations of Secure and
// base path, with auth.session_cookie_name unset. Only a Secure cookie at the
// root can carry __Host-, which needs Path=/; it is written under the new name
// and _token is still read, so a session from before the upgrade keeps
// working. A name the operator set is used as is, with nothing else read.
func TestSessionCookieNames(t *testing.T) {
	cases := []struct {
		name       string
		insecure   bool
		basePath   string
		set        string
		wantName   string
		wantLegacy string
	}{
		{name: "secure at the root", wantName: "__Host-_token", wantLegacy: "_token"},
		{name: "secure under a base path", basePath: "/dexaflow", wantName: "_token"},
		{name: "insecure at the root", insecure: true, wantName: "_token"},
		{name: "insecure under a base path", insecure: true, basePath: "/dexaflow", wantName: "_token"},
		{name: "explicit _token", set: "_token", wantName: "_token"},
		{name: "explicit __Host- name", set: "__Host-dexaflow", wantName: "__Host-dexaflow"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			a := AuthSection{SessionCookieName: tc.set, SessionCookieInsecure: tc.insecure}
			name, legacy := a.SessionCookieNames(tc.basePath)
			if name != tc.wantName || legacy != tc.wantLegacy {
				t.Errorf("SessionCookieNames(%q) = (%q, %q), want (%q, %q)", tc.basePath, name, legacy, tc.wantName, tc.wantLegacy)
			}
		})
	}
}
