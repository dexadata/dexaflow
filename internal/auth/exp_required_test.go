package auth

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

// signNoExp signs claims with the authenticator's secret and no exp claim: a
// token no code path of ours mints, but a holder of a leaked key could.
func signNoExp(t *testing.T, claims jwt.Claims) string {
	t.Helper()
	tok, err := jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString([]byte("secret"))
	if err != nil {
		t.Fatal(err)
	}
	return tok
}

// TestUserTokenWithoutExpiryIsRefused (#2690): a user token with no exp would
// never expire; both verification and renewal refuse it.
func TestUserTokenWithoutExpiryIsRefused(t *testing.T) {
	a := NewJWTAuthenticator(nil, "secret", time.Hour)
	now := time.Now()
	tok := signNoExp(t, jwtClaims{
		TenantID: "t1", Roles: []string{"Admin"},
		RegisteredClaims: jwt.RegisteredClaims{
			Subject: "u1", Issuer: tokenIssuer, Audience: jwt.ClaimStrings{audienceUser},
			IssuedAt: jwt.NewNumericDate(now),
		},
	})
	if _, err := a.Authenticate(context.Background(), tok); !errors.Is(err, ErrInvalidToken) {
		t.Errorf("Authenticate(no exp) err = %v, want ErrInvalidToken", err)
	}
	if _, ok, err := a.RenewUserToken(context.Background(), tok, time.Hour, 0); ok || !errors.Is(err, ErrInvalidToken) {
		t.Errorf("RenewUserToken(no exp) ok=%v err=%v, want refused", ok, err)
	}
}

// TestAgentTokenWithoutExpiryIsRefused (#2690): the same for agent tokens.
func TestAgentTokenWithoutExpiryIsRefused(t *testing.T) {
	a := NewJWTAuthenticator(nil, "secret", time.Hour)
	now := time.Now()
	tok := signNoExp(t, agentClaims{
		TenantID: "t1", DagID: "d", RunID: "r", TaskID: "t", TryNumber: 1,
		RegisteredClaims: jwt.RegisteredClaims{
			Subject: "ti", Issuer: tokenIssuer, Audience: jwt.ClaimStrings{audienceAgent},
			IssuedAt: jwt.NewNumericDate(now),
		},
	})
	if _, err := a.AuthenticateAgent(tok); !errors.Is(err, ErrInvalidToken) {
		t.Errorf("AuthenticateAgent(no exp) err = %v, want ErrInvalidToken", err)
	}
	if _, ok, err := a.RenewAgentToken(tok, time.Hour, 0); ok || !errors.Is(err, ErrInvalidToken) {
		t.Errorf("RenewAgentToken(no exp) ok=%v err=%v, want refused", ok, err)
	}
}
