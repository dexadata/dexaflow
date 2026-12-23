package auth

import (
	"context"
	"slices"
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
