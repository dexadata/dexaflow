package cioidc

import (
	"strings"
	"testing"
)

// TestWarningsFlagLooseRules (#2685): a rule that lets any branch deploy, or
// names its repository only by a pattern, is valid but warned about; a rule
// pinned to a branch or an environment, an id or an exact sub is not.
func TestWarningsFlagLooseRules(t *testing.T) {
	gh := func(claims map[string]string) Issuer {
		is := validIssuer()
		is.Rules = []Rule{{Claims: claims, Role: "deployer"}}
		return is
	}
	gl := func(claims map[string]string) Issuer {
		is := gh(claims)
		is.Name, is.Provider, is.Issuer = "gitlab-acme", ProviderGitLab, "https://gitlab.com"
		return is
	}
	cases := []struct {
		name string
		is   Issuer
		want []string // substrings, one per expected warning, in order
	}{
		{"github pinned to a branch", gh(map[string]string{"repository": "acme/dags", "ref": "refs/heads/main"}), nil},
		{"github pinned to an environment", gh(map[string]string{"repository": "acme/dags", "environment": "production"}), nil},
		{"github pinned by an exact sub", gh(map[string]string{"repository": "acme/dags", "sub": "repo:acme/dags:environment:production"}), nil},
		{"github with no branch", gh(map[string]string{"repository": "acme/dags"}), []string{"neither ref nor environment"}},
		{"github with a wildcard sub", gh(map[string]string{"repository": "acme/dags", "sub": "repo:acme/dags:*"}), []string{"neither ref nor environment"}},
		{"github owner pattern", gh(map[string]string{"repository_owner": "a*", "ref": "refs/heads/main"}), []string{"repository_id or repository_owner_id"}},
		{"github owner pattern with no branch", gh(map[string]string{"repository_owner": "a*"}), []string{"neither ref nor environment", "name pattern"}},
		{"github pattern next to an id", gh(map[string]string{"repository": "acme/*", "repository_owner_id": "42", "ref": "refs/heads/main"}), nil},
		{"github pattern next to an exact name", gh(map[string]string{"repository": "acme/dags", "repository_owner": "ac*", "ref": "refs/heads/main"}), nil},
		{"github range pattern", gh(map[string]string{"repository": "acme/dag[s]", "ref": "refs/heads/main"}), []string{"name pattern"}},
		{"gitlab protected ref", gl(map[string]string{"project_path": "acme/dags", "ref_protected": "true"}), nil},
		{"gitlab ref", gl(map[string]string{"project_path": "acme/dags", "ref": "main"}), nil},
		{"gitlab with no branch", gl(map[string]string{"project_path": "acme/dags"}), []string{"neither ref nor ref_protected"}},
		{"gitlab namespace pattern", gl(map[string]string{"namespace_path": "acme?", "ref": "main"}), []string{"project_id or namespace_id"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if err := Validate([]Issuer{c.is}); err != nil {
				t.Fatalf("the case must be valid: %v", err)
			}
			got := Warnings([]Issuer{c.is})
			if len(got) != len(c.want) {
				t.Fatalf("warnings = %+v, want %d", got, len(c.want))
			}
			for i, w := range got {
				if !strings.Contains(w.Message, c.want[i]) {
					t.Errorf("warning %d = %q, want it to say %q", i, w.Message, c.want[i])
				}
				if w.Issuer != c.is.Name || w.At != "issuers[0].rules[0]" {
					t.Errorf("warning %d names %s %s, want %s issuers[0].rules[0]", i, w.Issuer, w.At, c.is.Name)
				}
			}
		})
	}
}

// TestWarningsSkipProvidersWithoutBranchClaims: Cloud Build and other
// providers carry no standard branch claim, so their rules get no warning.
func TestWarningsSkipProvidersWithoutBranchClaims(t *testing.T) {
	google := validIssuer()
	google.Name, google.Provider, google.Issuer = "cloudbuild-acme", ProviderCloudBuild, "https://accounts.google.com"
	google.Rules = []Rule{{Claims: map[string]string{"email": "builder-*@acme.iam.gserviceaccount.com"}, Role: "deployer"}}
	other := validIssuer()
	other.Name, other.Provider = "buildkite", ProviderOther
	other.Rules = []Rule{{Claims: map[string]string{"organization_slug": "ac*"}, Role: "deployer"}}
	if got := Warnings([]Issuer{google, other}); len(got) != 0 {
		t.Errorf("warnings = %+v, want none", got)
	}
}

// TestWarningsNameEachRule: the path names the entry and the rule.
func TestWarningsNameEachRule(t *testing.T) {
	a := validIssuer()
	b := validIssuer()
	b.Name, b.Audience = "github-other", "other"
	b.Rules = append(b.Rules, Rule{Claims: map[string]string{"repository": "acme/dags"}, Role: "deployer"})
	got := Warnings([]Issuer{a, b})
	if len(got) != 1 || got[0].At != "issuers[1].rules[1]" || got[0].Issuer != "github-other" {
		t.Errorf("warnings = %+v, want one on issuers[1].rules[1] of github-other", got)
	}
}
