package cioidc

import (
	"fmt"
	"slices"
	"strings"
)

// branchClaims are the claims that tie a rule to a branch or a protected
// deployment, per provider. A rule that pins none of them lets any branch of
// the repository deploy, a pull request workflow included. ProviderCloudBuild
// and ProviderOther have no list: their tokens carry no standard branch claim.
var branchClaims = map[string][]string{
	ProviderGitHub: {"ref", "environment"},
	ProviderGitLab: {"ref", "ref_protected"},
}

// stableIdentityClaims are the identity claims that do not follow a rename:
// a repository or a namespace that is deleted and then recreated by someone
// else under the same name gets a new id.
var stableIdentityClaims = map[string][]string{
	ProviderGitHub: {"repository_id", "repository_owner_id"},
	ProviderGitLab: {"project_id", "namespace_id"},
}

// Warning is a rule that Validate accepts but that admits more jobs than an
// operator likely means, for a boot WARN (#2685).
type Warning struct {
	// Issuer is the entry's name and At the rule's path, as Validate names it.
	Issuer, At string
	// Message says what the rule admits and what to pin.
	Message string
}

// Warnings lists the rules of issuers that are valid but loose: a GitHub rule
// with neither ref nor environment, a GitLab rule with neither ref nor
// ref_protected (an exact sub counts as either), and a rule whose identity is
// pinned only by a name pattern with a wildcard. It assumes issuers passed
// Validate.
func Warnings(issuers []Issuer) []Warning {
	var out []Warning
	for i, is := range issuers {
		for j, r := range is.Rules {
			at := fmt.Sprintf("issuers[%d].rules[%d]", i, j)
			if want, ok := branchClaims[is.Provider]; ok && !pinsBranch(r, want) {
				out = append(out, Warning{Issuer: is.Name, At: at, Message: fmt.Sprintf(
					"the rule pins neither %s, so any branch of the repository can deploy, a pull request workflow included; pin the branch or a protected environment",
					strings.Join(want, " nor "))})
			}
			if wildcardIdentityOnly(is.Provider, r) {
				out = append(out, Warning{Issuer: is.Name, At: at, Message: fmt.Sprintf(
					"the rule pins its identity only with a name pattern, which matches repositories that anyone may create under a matching name; pin %s",
					strings.Join(stableIdentityClaims[is.Provider], " or "))})
			}
		}
	}
	return out
}

// pinsAny reports whether r matches on any of claims.
func pinsAny(r Rule, claims []string) bool {
	return slices.ContainsFunc(claims, func(c string) bool { _, ok := r.Claims[c]; return ok })
}

// pinsBranch reports whether r ties the job to a branch: one of want, or a
// sub with no wildcard (on GitHub and GitLab the sub carries the ref or the
// environment).
func pinsBranch(r Rule, want []string) bool {
	if pinsAny(r, want) {
		return true
	}
	sub, ok := r.Claims["sub"]
	return ok && !strings.ContainsAny(sub, "*?[")
}

// wildcardIdentityOnly reports whether every identity claim r pins is a name
// claim (not an id) whose pattern has a wildcard, so the rule names no single
// repository or namespace.
func wildcardIdentityOnly(provider string, r Rule) bool {
	stable, ok := stableIdentityClaims[provider]
	if !ok || pinsAny(r, stable) {
		return false
	}
	pinned := false
	for _, c := range identityClaims[provider] {
		pattern, has := r.Claims[c]
		if !has {
			continue
		}
		if !strings.ContainsAny(pattern, "*?[") {
			return false
		}
		pinned = true
	}
	return pinned
}
