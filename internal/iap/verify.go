// Package iap verifies the signed header Google Identity-Aware Proxy adds to
// every request it lets through (ADR 0120), and turns it into the identity the
// sign-in path resolves to a Dexaflow user.
//
// The header is a JWT signed with ES256 by Google. Only the signature, the
// pinned issuer, the configured audience (the backend service the load balancer
// routes to) and the validity window make it trustworthy; the unsigned
// x-goog-authenticated-user-* headers are never read, because anything that
// reaches the server without passing through IAP can set them.
package iap

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	gooidc "github.com/coreos/go-oidc/v3/oidc"
)

// Header is the request header IAP sets to its signed assertion.
const Header = "X-Goog-IAP-JWT-Assertion"

// Issuer is the iss of every IAP assertion.
const Issuer = "https://cloud.google.com/iap"

// DefaultJWKSURL is where Google publishes the IAP signing keys as a JWK set.
const DefaultJWKSURL = "https://www.gstatic.com/iap/verify/public_key-jwk"

// GoogleProvider is the provider key stored on a user row for a Google account.
// It is the issuer the OIDC sign-in stores for Google (auth.oidc.issuer), so one
// person keeps one user whether they signed in through OIDC or through IAP.
const GoogleProvider = "https://accounts.google.com"

// googleSubjectPrefix is how IAP names a Google account in sub. Google's own ID
// token carries the bare id, so the prefix is removed before the subject is
// matched, and only this exact prefix: any other identity (Identity Platform,
// workforce federation) keeps its whole sub under the IAP issuer as provider.
const googleSubjectPrefix = "accounts.google.com:"

// DefaultClockSkew is the tolerance applied to exp and iat when none is set. It
// is the 30 seconds Google documents for these assertions.
const DefaultClockSkew = 30 * time.Second

// Verification failures. Each one refuses the request; none falls back to
// another identity or tenant.
var (
	// ErrMissingAssertion is a request without the header.
	ErrMissingAssertion = errors.New("iap: no signed assertion")
	// ErrInvalidAssertion is a header whose signature, issuer, audience or
	// shape does not verify.
	ErrInvalidAssertion = errors.New("iap: assertion does not verify")
	// ErrExpired is an assertion outside its validity window, or without one.
	ErrExpired = errors.New("iap: assertion outside its validity window")
	// ErrNoSubject is an assertion without sub.
	ErrNoSubject = errors.New("iap: assertion has no subject")
	// ErrNoEmail is an assertion without email.
	ErrNoEmail = errors.New("iap: assertion has no email")
	// ErrTenantNotAllowed is an assertion whose tenant claim is absent or not
	// mapped, under the claim pin.
	ErrTenantNotAllowed = errors.New("iap: tenant claim not allowed")
	// ErrEmailDomainNotAllowed is an email outside allowed_email_domains.
	ErrEmailDomainNotAllowed = errors.New("iap: email domain not allowed")
	// ErrNotGoogleAccount is an identity that is not a Google account, such as
	// an Identity Platform or external identity: its email is not one Google
	// has verified, so it does not sign in.
	ErrNotGoogleAccount = errors.New("iap: identity is not a Google account")
)

// Settings is what the verifier needs. serverapp builds it from auth.iap.
type Settings struct {
	// Audience is the exact aud of this deployment's backend service:
	// /projects/PROJECT_NUMBER/global/backendServices/SERVICE_ID.
	Audience string
	// JWKSURL is where the signing keys are fetched; empty is DefaultJWKSURL.
	JWKSURL string
	// Tenant, when set, is the tenant of every identity IAP lets through. IAM
	// on the backend service is then the only boundary of who signs in.
	Tenant string
	// TenantClaim names the claim pinned against TenantClaims when Tenant is
	// empty (hd for a Google Workspace domain).
	TenantClaim string
	// TenantClaims maps a value of TenantClaim to a tenant.
	TenantClaims map[string]string
	// AllowedEmailDomains, when not empty, limits sign-in to these domains on
	// top of the tenant decision.
	AllowedEmailDomains []string
	// ClockSkew is the tolerance on exp and iat; zero is DefaultClockSkew.
	ClockSkew time.Duration
}

// Identity is a verified assertion, resolved to a tenant.
type Identity struct {
	// Provider and Subject are the stable key a user row is matched on.
	Provider string
	// Subject is the account id, without the accounts.google.com: prefix for a
	// Google account.
	Subject string
	// Email is the address IAP authenticated.
	Email string
	// Tenant is the Dexaflow tenant the identity belongs to.
	Tenant string
}

// Verifier checks assertions against Google's keys and the settings.
type Verifier struct {
	settings Settings
	verifier *gooidc.IDTokenVerifier
	now      func() time.Time
}

// NewVerifier returns a verifier that fetches the signing keys from the
// settings' JWKS URL, refreshing them when an unknown key id appears.
func NewVerifier(ctx context.Context, s Settings) (*Verifier, error) {
	url := s.JWKSURL
	if url == "" {
		url = DefaultJWKSURL
	}
	return newVerifier(s, gooidc.NewRemoteKeySet(ctx, url), time.Now)
}

// NewVerifierWithKeys returns a verifier over a fixed key set, for tests and
// for deployments that pin the keys.
func NewVerifierWithKeys(s Settings, keys gooidc.KeySet, now func() time.Time) (*Verifier, error) {
	return newVerifier(s, keys, now)
}

func newVerifier(s Settings, keys gooidc.KeySet, now func() time.Time) (*Verifier, error) {
	if err := s.validate(); err != nil {
		return nil, err
	}
	if s.ClockSkew <= 0 {
		s.ClockSkew = DefaultClockSkew
	}
	v := gooidc.NewVerifier(Issuer, keys, &gooidc.Config{
		ClientID:             s.Audience,
		SupportedSigningAlgs: []string{"ES256"},
		// This package is the time authority, with the documented skew.
		SkipExpiryCheck: true,
	})
	return &Verifier{settings: s, verifier: v, now: now}, nil
}

// validate refuses settings that could not decide a sign-in safely.
func (s Settings) validate() error {
	if !strings.HasPrefix(s.Audience, "/projects/") {
		return fmt.Errorf("iap: audience must be the backend service, /projects/PROJECT_NUMBER/global/backendServices/SERVICE_ID (got %q)", s.Audience)
	}
	pinned := s.TenantClaim != "" || len(s.TenantClaims) > 0
	switch {
	case s.Tenant != "" && pinned:
		return errors.New("iap: set either a fixed tenant or a tenant claim pin, not both")
	case s.Tenant == "" && (s.TenantClaim == "" || len(s.TenantClaims) == 0):
		return errors.New("iap: set a fixed tenant, or a tenant claim and its tenant claims")
	}
	return nil
}

// claims are the assertion claims read beyond the registered ones.
type claims struct {
	Email string `json:"email"`
}

// VerifyRequest verifies the assertion carried by r under the full sign-in
// policy (see Verify).
func (v *Verifier) VerifyRequest(ctx context.Context, r *http.Request) (*Identity, error) {
	raw := r.Header.Get(Header)
	if raw == "" {
		return nil, ErrMissingAssertion
	}
	return v.Verify(ctx, raw)
}

// VerifyPassage verifies that r passed through IAP for this backend: the
// assertion's signature, issuer, audience, validity window, subject and
// email. It does not apply the tenant or domain rules, which decide who may
// sign in, not whom IAM let through: a CI service account calling with an API
// token has no Workspace domain. The returned Identity has no Tenant.
func (v *Verifier) VerifyPassage(ctx context.Context, r *http.Request) (*Identity, error) {
	raw := r.Header.Get(Header)
	if raw == "" {
		return nil, ErrMissingAssertion
	}
	tok, email, err := v.verifyToken(ctx, raw)
	if err != nil {
		return nil, err
	}
	provider, subject := splitSubject(tok.Subject)
	return &Identity{Provider: provider, Subject: subject, Email: email}, nil
}

// Verify checks one assertion for a sign-in: signature and algorithm, issuer,
// audience, validity window, subject and email, that the identity is a Google
// account, then the tenant and the domain list.
func (v *Verifier) Verify(ctx context.Context, raw string) (*Identity, error) {
	tok, email, err := v.verifyToken(ctx, raw)
	if err != nil {
		return nil, err
	}
	provider, subject := splitSubject(tok.Subject)
	if provider != GoogleProvider {
		return nil, ErrNotGoogleAccount
	}
	tenant, err := v.tenant(tok)
	if err != nil {
		return nil, err
	}
	if !domainAllowed(email, v.settings.AllowedEmailDomains) {
		return nil, ErrEmailDomainNotAllowed
	}
	return &Identity{Provider: provider, Subject: subject, Email: email, Tenant: tenant}, nil
}

// verifyToken checks what every use of an assertion needs: signature and
// algorithm, issuer, audience, validity window, subject and email.
func (v *Verifier) verifyToken(ctx context.Context, raw string) (*gooidc.IDToken, string, error) {
	tok, err := v.verifier.Verify(ctx, raw)
	if err != nil {
		return nil, "", fmt.Errorf("%w: %w", ErrInvalidAssertion, err)
	}
	// Explicit pins, independent of the library's own checks.
	if tok.Issuer != Issuer || len(tok.Audience) != 1 || tok.Audience[0] != v.settings.Audience {
		return nil, "", ErrInvalidAssertion
	}
	if err := v.checkTimes(tok); err != nil {
		return nil, "", err
	}
	if tok.Subject == "" {
		return nil, "", ErrNoSubject
	}
	var c claims
	if err := tok.Claims(&c); err != nil {
		return nil, "", fmt.Errorf("%w: decoding claims: %w", ErrInvalidAssertion, err)
	}
	if strings.TrimSpace(c.Email) == "" {
		return nil, "", ErrNoEmail
	}
	return tok, c.Email, nil
}

// checkTimes enforces exp and iat within the skew, and refuses an assertion
// without exp.
func (v *Verifier) checkTimes(tok *gooidc.IDToken) error {
	now, skew := v.now(), v.settings.ClockSkew
	if tok.Expiry.IsZero() || tok.IssuedAt.IsZero() {
		return ErrExpired
	}
	if now.After(tok.Expiry.Add(skew)) || tok.IssuedAt.After(now.Add(skew)) {
		return ErrExpired
	}
	return nil
}

// tenant decides the tenant: the fixed one, or the mapped value of the pinned
// claim. An absent, empty, non-string or unmapped claim is refused.
func (v *Verifier) tenant(tok *gooidc.IDToken) (string, error) {
	if v.settings.Tenant != "" {
		return v.settings.Tenant, nil
	}
	var raw map[string]any
	if err := tok.Claims(&raw); err != nil {
		return "", fmt.Errorf("%w: decoding claims: %w", ErrInvalidAssertion, err)
	}
	val, ok := raw[v.settings.TenantClaim].(string)
	if !ok || val == "" {
		return "", ErrTenantNotAllowed
	}
	t, ok := v.settings.TenantClaims[val]
	if !ok || t == "" {
		return "", ErrTenantNotAllowed
	}
	return t, nil
}

// splitSubject returns the provider and subject a user row is keyed on.
func splitSubject(sub string) (provider, subject string) {
	if rest, ok := strings.CutPrefix(sub, googleSubjectPrefix); ok && rest != "" {
		return GoogleProvider, rest
	}
	return Issuer, sub
}

// domainAllowed reports whether email's domain is in allowed; an empty list
// allows every domain.
func domainAllowed(email string, allowed []string) bool {
	if len(allowed) == 0 {
		return true
	}
	at := strings.LastIndex(email, "@")
	if at < 0 {
		return false
	}
	d := strings.ToLower(email[at+1:])
	for _, a := range allowed {
		if strings.ToLower(strings.TrimSpace(a)) == d {
			return true
		}
	}
	return false
}
