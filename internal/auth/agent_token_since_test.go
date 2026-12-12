package auth

import (
	"testing"
	"time"
)

// TestIssueAgentTokenSinceAnchorsTheOrigin: the token exchange mints with the
// reviewed pod's creation time as the attempt origin (oiat), so a token minted
// for an old pod is already past the renewal ceiling, while iat and exp stay
// anchored at now. A zero or future since falls back to now (#2688).
func TestIssueAgentTokenSinceAnchorsTheOrigin(t *testing.T) {
	a := NewJWTAuthenticator(nil, "secret", time.Hour)
	now := time.Date(2026, 12, 12, 7, 0, 0, 0, time.UTC)
	a.now = func() time.Time { return now }
	created := now.Add(-3 * time.Hour)

	cases := []struct {
		name  string
		since time.Time
		want  time.Time
	}{
		{"pod creation time", created, created},
		{"zero is now", time.Time{}, now},
		{"future is now", now.Add(time.Minute), now},
		{"exactly now", now, now},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			token, err := a.IssueAgentTokenSince(agentIdentity(), 10*time.Minute, tc.since)
			if err != nil {
				t.Fatalf("IssueAgentTokenSince: %v", err)
			}
			if got := originOf(t, a, token); !got.Equal(tc.want) {
				t.Errorf("origin = %v, want %v", got, tc.want)
			}
			iat, exp := iatExpOf(t, a, token)
			if !iat.Equal(now) || !exp.Equal(now.Add(10*time.Minute)) {
				t.Errorf("iat, exp = %v, %v, want %v, %v", iat, exp, now, now.Add(10*time.Minute))
			}
			id, err := a.AuthenticateAgent(token)
			if err != nil {
				t.Fatalf("AuthenticateAgent: %v", err)
			}
			if *id != agentIdentity() {
				t.Errorf("identity = %+v, want %+v", *id, agentIdentity())
			}
		})
	}

	// The anchored origin carries the ceiling: a pod created three hours ago
	// cannot renew under a two hour ceiling, a fresh one can.
	old, err := a.IssueAgentTokenSince(agentIdentity(), 10*time.Minute, created)
	if err != nil {
		t.Fatalf("IssueAgentTokenSince: %v", err)
	}
	if _, ok, renewErr := a.RenewAgentToken(old, 10*time.Minute, 2*time.Hour); renewErr != nil || ok {
		t.Errorf("renewal of a token anchored past the ceiling: ok=%v err=%v, want refused", ok, renewErr)
	}
	fresh, err := a.IssueAgentTokenSince(agentIdentity(), 10*time.Minute, now.Add(-time.Hour))
	if err != nil {
		t.Fatalf("IssueAgentTokenSince: %v", err)
	}
	if _, ok, renewErr := a.RenewAgentToken(fresh, 10*time.Minute, 2*time.Hour); renewErr != nil || !ok {
		t.Errorf("renewal of a token anchored within the ceiling: ok=%v err=%v, want renewed", ok, renewErr)
	}
}
