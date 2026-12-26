package auth

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"
)

// A CI session minted for a rule with dag_ids carries them, and the
// principal it authenticates is limited to them (#2817).
func TestCISessionCarriesItsDAGLimit(t *testing.T) {
	roles := &fakeRoles{grants: map[string][]Permission{"acme/deployer": deployerGrants}}
	a := newCIAuth(&refuseAll{}, roles, ciNow)
	s := ciSession()
	s.DagIDs = []string{"team_a_*"}
	u, err := a.Authenticate(context.Background(), mintAt(t, ciNow, time.Hour, s))
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(u.DagIDs, []string{"team_a_*"}) || !u.MayDeployDAG("team_a_etl") || u.MayDeployDAG("team_b_etl") {
		t.Errorf("principal DagIDs %v, want limited to team_a_*", u.DagIDs)
	}
}

// An API token created with dag_ids authenticates as its owner limited to
// them (#2817).
func TestAPITokenCarriesItsDAGLimit(t *testing.T) {
	a, tokens, _, _, plain := newTokenFixture(t)
	tokens.token.DagIDs = []string{"etl", "report_*"}
	u, err := a.Authenticate(context.Background(), plain)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(u.DagIDs, []string{"etl", "report_*"}) {
		t.Errorf("principal DagIDs %v, want the token's", u.DagIDs)
	}
	tokens.token.DagIDs[0] = "changed"
	if u.DagIDs[0] != "etl" {
		t.Error("the principal shares its DagIDs with the stored token")
	}
}

// A principal with no DAG limit may deploy every DAG of its tenant, as
// before.
func TestNoDAGLimitMayDeployAnyDAG(t *testing.T) {
	t.Parallel()
	u := &User{}
	if !u.MayDeployDAG("anything") {
		t.Error("a principal without dag_ids was limited")
	}
}

func TestDAGIDPatternsValidate(t *testing.T) {
	t.Parallel()
	tooMany := make([]string, MaxDagIDPatterns+1)
	for i := range tooMany {
		tooMany[i] = "etl"
	}
	for _, tc := range []struct {
		in   []string
		ok   bool
		name string
	}{
		{[]string{"team_a_*"}, true, "glob"},
		{[]string{"etl", "report_?"}, true, "exact and single char"},
		{[]string{"?"}, true, "a lone ? matches only one-character ids"},
		{nil, true, "none"},
		{[]string{""}, false, "empty"},
		{[]string{"["}, false, "bad pattern"},
		{[]string{"*"}, false, "matches every DAG"},
		{[]string{"?*"}, false, "matches every DAG, written with ?"},
		{[]string{"[^~]*"}, false, "a class that matches every DAG"},
		{[]string{"[^.]*"}, true, "a class that leaves out a dag_id starting with a dot"},
		{[]string{"team/a"}, false, "a slash is not in a dag_id"},
		{[]string{"team a"}, false, "a space is not in a dag_id"},
		{[]string{strings.Repeat("a", maxDagIDPatternLen+1)}, false, "longer than a dag_id may be"},
		{[]string{strings.Repeat("a", maxDagIDPatternLen)}, true, "as long as a dag_id may be"},
		{tooMany, false, "more patterns than a credential may carry"},
		{tooMany[:MaxDagIDPatterns], true, "as many patterns as a credential may carry"},
	} {
		if err := ValidateDagIDPatterns(tc.in); (err == nil) != tc.ok {
			t.Errorf("%s: ValidateDagIDPatterns(%q) = %v, want ok %v", tc.name, tc.in, err, tc.ok)
		}
	}
}

// A malformed pattern never counts as matching every DAG.
func TestMalformedPatternDoesNotMatchEveryDAG(t *testing.T) {
	t.Parallel()
	if matchesEveryDAG("[") {
		t.Error("a malformed pattern counted as matching every DAG")
	}
}
