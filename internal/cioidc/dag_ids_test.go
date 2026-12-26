package cioidc

import (
	"slices"
	"strings"
	"testing"
)

// A rule's dag_ids are validated like its claims: each a path.Match pattern
// that names something, so a typo cannot open every DAG (#2817).
func TestRuleDagIDsAreValidated(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		ids  []string
		want string
	}{
		{[]string{"team_a_*"}, ""},
		{[]string{"["}, "dag_ids"},
		{[]string{"*"}, "dag_ids"},
		{[]string{""}, "dag_ids"},
	} {
		r := Rule{Claims: map[string]string{"repository": "acme/dags"}, Role: "deployer", DagIDs: tc.ids}
		err := validateRule("rules[0]", ProviderGitHub, r)
		if (tc.want == "") != (err == nil) || (err != nil && !strings.Contains(err.Error(), tc.want)) {
			t.Errorf("dag_ids %q: err %v, want %q", tc.ids, err, tc.want)
		}
	}
}

// The identity of a matching rule carries its dag_ids, and they are part
// of the entry's fingerprint, so a session minted before they were narrowed
// is refused (#2817).
func TestIdentityCarriesTheRuleDagIDs(t *testing.T) {
	t.Parallel()
	is := Issuer{Name: "gh", Rules: []Rule{{Claims: map[string]string{"repository": "acme/dags"}, Role: "deployer"}}}
	before := fingerprint(is)
	is.Rules[0].DagIDs = []string{"team_a_*"}
	if fingerprint(is) == before {
		t.Error("narrowing dag_ids does not change the fingerprint")
	}
	id := identityFor(&entry{cfg: is, fingerprint: fingerprint(is)}, is.Rules[0], "repo:acme/dags")
	if !slices.Equal(id.DagIDs, []string{"team_a_*"}) {
		t.Errorf("identity DagIDs %v, want the rule's", id.DagIDs)
	}
}
