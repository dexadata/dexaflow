package auth

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

const (
	rotOld     = "previous-secret-0123456789abcdef0123"
	rotNew     = "current-secret-0123456789abcdef01234"
	rotUnknown = "unknown-secret-0123456789abcdef01234"
)

// signedBy returns the secret, among candidates, that verifies the HS256
// token, or "" when none does.
func signedBy(t *testing.T, token string, candidates ...string) string {
	t.Helper()
	for _, s := range candidates {
		if _, err := jwt.Parse(token, func(*jwt.Token) (any, error) { return []byte(s), nil },
			jwt.WithValidMethods([]string{"HS256"}), jwt.WithoutClaimsValidation()); err == nil {
			return s
		}
	}
	return ""
}

// TestPreviousSecretsVerifyUserTokens (#2689): a session signed with a
// previous secret still authenticates and renews, the renewal is signed with
// the current secret, and a token signed with a secret nobody listed is
// refused.
func TestPreviousSecretsVerifyUserTokens(t *testing.T) {
	user := User{ID: "u1", TenantID: "acme", Roles: []string{"viewer"}}
	before, err := MintUserToken(rotOld, time.Hour, user)
	if err != nil {
		t.Fatal(err)
	}
	unknown, err := MintUserToken(rotUnknown, time.Hour, user)
	if err != nil {
		t.Fatal(err)
	}
	a := NewJWTAuthenticator(nil, rotNew, time.Hour)
	if _, verr := a.Authenticate(context.Background(), before); !errors.Is(verr, ErrInvalidToken) {
		t.Fatalf("without previous secrets, a token of the old secret = %v, want ErrInvalidToken", verr)
	}

	a.AcceptPreviousSecrets([]string{rotOld})
	if u, verr := a.Authenticate(context.Background(), before); verr != nil || u.ID != "u1" {
		t.Fatalf("a token of a previous secret = %v, %v, want u1", u, verr)
	}
	renewed, ok, err := a.RenewUserToken(context.Background(), before, time.Hour, 24*time.Hour)
	if err != nil || !ok {
		t.Fatalf("renewing a token of a previous secret: ok=%v err=%v", ok, err)
	}
	if got := signedBy(t, renewed, rotOld, rotNew); got != rotNew {
		t.Errorf("the renewal is signed with %q, want the current secret", got)
	}
	if _, verr := a.Authenticate(context.Background(), unknown); !errors.Is(verr, ErrInvalidToken) {
		t.Errorf("a token of an unknown secret = %v, want ErrInvalidToken", verr)
	}
	minted, err := a.mintUserToken(&user, time.Hour, time.Now(), false)
	if err != nil {
		t.Fatal(err)
	}
	if got := signedBy(t, minted, rotOld, rotNew); got != rotNew {
		t.Errorf("a new token is signed with %q, want the current secret", got)
	}

	// Removing the previous secret ends the tokens it signed.
	a.AcceptPreviousSecrets(nil)
	if _, err := a.Authenticate(context.Background(), before); !errors.Is(err, ErrInvalidToken) {
		t.Errorf("after the previous secret is removed = %v, want ErrInvalidToken", err)
	}
}

// TestPreviousSecretsVerifyAgentTokens: a running task's token signed with a
// previous secret keeps working and renews onto the current secret.
func TestPreviousSecretsVerifyAgentTokens(t *testing.T) {
	id := AgentIdentity{TenantID: "acme", DagID: "etl", TaskInstanceID: "ti-1"}
	oldAuthn := NewJWTAuthenticator(nil, rotOld, time.Hour)
	tok, err := oldAuthn.IssueAgentToken(id, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	a := NewJWTAuthenticator(nil, rotNew, time.Hour)
	if _, verr := a.AuthenticateAgent(tok); !errors.Is(verr, ErrInvalidToken) {
		t.Fatalf("without previous secrets = %v, want ErrInvalidToken", verr)
	}
	a.AcceptPreviousSecrets([]string{"", rotNew, rotOld})
	got, err := a.AuthenticateAgent(tok)
	if err != nil || got.TaskInstanceID != "ti-1" {
		t.Fatalf("agent token of a previous secret = %+v, %v", got, err)
	}
	renewed, ok, err := a.RenewAgentToken(tok, time.Hour, 24*time.Hour)
	if err != nil || !ok {
		t.Fatalf("renew: ok=%v err=%v", ok, err)
	}
	if s := signedBy(t, renewed, rotOld, rotNew); s != rotNew {
		t.Errorf("renewed agent token signed with %q, want the current secret", s)
	}
	other := NewJWTAuthenticator(nil, rotUnknown, time.Hour)
	bad, err := other.IssueAgentToken(id, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.AuthenticateAgent(bad); !errors.Is(err, ErrInvalidToken) {
		t.Errorf("agent token of an unknown secret = %v, want ErrInvalidToken", err)
	}
	var rej *AgentTokenRejection
	if _, err := a.AuthenticateAgent(bad); !errors.As(err, &rej) || rej.Reason != AgentTokenBadSignature {
		t.Errorf("rejection = %v, want %s", err, AgentTokenBadSignature)
	}
}

// TestPreviousSecretsVerifyCISessions: a CI session signed with a previous
// secret is accepted once the authenticator lists it, and one of an unknown
// secret is refused.
func TestPreviousSecretsVerifyCISessions(t *testing.T) {
	roles := &fakeRoles{grants: map[string][]Permission{"acme/deployer": deployerGrants}}
	a := NewCISessionAuthenticator(&refuseAll{}, rotNew, fakeCIIssuers{"github-acme": "fp1"}, roles)
	a.now = func() time.Time { return ciNow }
	tok, _, err := MintCISession(rotOld, time.Hour, ciNow, ciSession())
	if err != nil {
		t.Fatal(err)
	}
	if _, verr := a.Authenticate(context.Background(), tok); !errors.Is(verr, ErrInvalidToken) {
		t.Fatalf("without previous secrets = %v, want ErrInvalidToken", verr)
	}
	a.AcceptPreviousSecrets([]string{rotOld})
	if u, verr := a.Authenticate(context.Background(), tok); verr != nil || u.TenantID != "acme" {
		t.Fatalf("CI session of a previous secret = %+v, %v", u, verr)
	}
	unknown, _, err := MintCISession(rotUnknown, time.Hour, ciNow, ciSession())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Authenticate(context.Background(), unknown); !errors.Is(err, ErrInvalidToken) {
		t.Errorf("CI session of an unknown secret = %v, want ErrInvalidToken", err)
	}
}

// TestNewHMACKeysSkipsBlankAndCurrent: a blank entry or the current secret in
// the list adds no key.
func TestNewHMACKeysSkipsBlankAndCurrent(t *testing.T) {
	k := newHMACKeys("cur", []string{"", "cur", "old"})
	if len(k.previous) != 1 || string(k.previous[0]) != "old" {
		t.Errorf("previous = %q, want only old", k.previous)
	}
	if key, _ := k.keyfunc(nil); key == nil {
		t.Error("keyfunc returned nil")
	}
	if key, _ := newHMACKeys("cur", nil).keyfunc(nil); string(key.([]byte)) != "cur" {
		t.Errorf("with no previous secret the key = %v, want the current secret alone", key)
	}
}
