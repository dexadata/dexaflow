package config

import (
	"errors"
	"fmt"
	"strings"
)

// IAPSection configures sign-in behind Google Identity-Aware Proxy (ADR 0120).
//
// IAP authenticates every request at the load balancer and adds a JWT that
// Google signs with ES256. The server verifies that assertion against Google's
// published keys, the pinned issuer and Audience, and signs the person in as
// the user it names, creating the user on the first visit when
// JITProvisioning is on. No client secret is involved: IAM on the backend
// service decides who reaches the server at all.
type IAPSection struct {
	// Audience is the aud IAP puts in the assertion for this deployment's
	// backend service: /projects/PROJECT_NUMBER/global/backendServices/SERVICE_ID.
	// An assertion for any other backend is refused.
	Audience string `mapstructure:"audience"`
	// JWKSURL is where the signing keys are fetched. Empty is Google's
	// published key set.
	JWKSURL string `mapstructure:"jwks_url"`
	// Tenant, when set, is the tenant of every person IAP lets through, so
	// IAM alone decides who signs in. It is the setting for Google accounts
	// outside a Workspace domain, which carry no hd claim.
	Tenant string `mapstructure:"tenant"`
	// TenantClaim names the assertion claim pinned against TenantClaims when
	// Tenant is empty: hd, the Google Workspace domain.
	TenantClaim string `mapstructure:"tenant_claim"`
	// TenantClaims maps a TenantClaim value to a tenant. A value not listed is
	// refused, never sent to a default tenant. Its keys are domains, so like
	// auth.oidc.tenant_claims it is read from the config file only.
	TenantClaims map[string]string `mapstructure:"-" yaml:"tenant_claims"`
	// AllowedEmailDomains, when not empty, limits sign-in to these domains on
	// top of the tenant decision.
	AllowedEmailDomains []string `mapstructure:"allowed_email_domains"`
	// DefaultRole is granted to every person who signs in. The assertion
	// carries no groups, so it is the only role sign-in grants; an
	// administrator assigns others.
	DefaultRole string `mapstructure:"default_role"`
	// BreakGlassEmails are the local accounts whose password login stays on,
	// for when IAP or Google is the thing that is broken.
	BreakGlassEmails []string `mapstructure:"break_glass_emails"`
	// JITProvisioning creates the user on the first visit.
	JITProvisioning bool `mapstructure:"jit_provisioning"`
	// ClockSkewSeconds is the tolerance on the assertion's exp and iat.
	ClockSkewSeconds int `mapstructure:"clock_skew_seconds"`
	// RequireAssertion refuses every authenticated request that does not carry
	// a valid assertion, unless its user is a break-glass account, and refuses
	// a session cookie whose user is not the person IAP names. It closes the
	// paths that reach the server without passing through IAP.
	RequireAssertion bool `mapstructure:"require_assertion"`
}

// validateIAP enforces the prerequisites of auth.provider: iap, every missing
// key in one message, like validateOIDC.
func (c *ServerConfig) validateIAP() error {
	if !c.ClusterEdition() {
		return errors.New("auth.provider: iap requires the cluster edition (set ui.edition: cluster)")
	}
	i := c.Auth.IAP
	var problems []string
	if !strings.HasPrefix(i.Audience, "/projects/") || !strings.Contains(i.Audience, "/backendServices/") {
		problems = append(problems, fmt.Sprintf("auth.iap.audience must be /projects/PROJECT_NUMBER/global/backendServices/SERVICE_ID (got %q)", i.Audience))
	}
	problems = append(problems, iapTenantProblems(i)...)
	if i.JWKSURL != "" && !strings.HasPrefix(i.JWKSURL, "https://") {
		problems = append(problems, fmt.Sprintf("auth.iap.jwks_url must be an https:// URL (got %q)", i.JWKSURL))
	}
	if i.ClockSkewSeconds < 0 || i.ClockSkewSeconds > 300 {
		problems = append(problems, fmt.Sprintf("auth.iap.clock_skew_seconds must be between 0 and 300 (got %d)", i.ClockSkewSeconds))
	}
	if len(problems) > 0 {
		return fmt.Errorf("auth.provider: iap: %s", strings.Join(problems, "; "))
	}
	return nil
}

// iapTenantProblems reports a missing or doubled tenant decision and blank
// names in the tenant pin.
func iapTenantProblems(i IAPSection) []string {
	var problems []string
	pinned := i.TenantClaim != "" || len(i.TenantClaims) > 0
	switch {
	case i.Tenant != "" && pinned:
		problems = append(problems, "set auth.iap.tenant or auth.iap.tenant_claim with auth.iap.tenant_claims, not both")
	case i.Tenant == "" && (i.TenantClaim == "" || len(i.TenantClaims) == 0):
		problems = append(problems, "set auth.iap.tenant, or auth.iap.tenant_claim with auth.iap.tenant_claims")
	}
	for k, v := range i.TenantClaims {
		if strings.TrimSpace(k) == "" || strings.TrimSpace(v) == "" {
			problems = append(problems, fmt.Sprintf("auth.iap.tenant_claims has a blank name in %q: %q", k, v))
		}
	}
	return problems
}
