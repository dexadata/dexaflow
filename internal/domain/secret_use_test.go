package domain

import (
	"errors"
	"slices"
	"strings"
	"testing"
)

func secretSpec(dagVars []string, taskVars ...[]string) *DAGSpec {
	s := &DAGSpec{DagID: "d", Variables: dagVars}
	for i, v := range taskVars {
		s.Tasks = append(s.Tasks, TaskSpec{TaskID: string(rune('a' + i)), Variables: v})
	}
	return s
}

func TestSecretReachFollowsDelivery(t *testing.T) {
	cases := []struct {
		name   string
		spec   *DAGSpec
		policy string
		want   SecretReach
	}{
		{"off reaches everything", secretSpec([]string{"a"}, nil), "off", SecretReach{All: true}},
		{"permissive empty task reaches everything", secretSpec(nil, nil), "permissive", SecretReach{All: true}},
		{"empty policy reads as permissive", secretSpec(nil, nil), "", SecretReach{All: true}},
		{"enforce empty task reaches nothing", secretSpec(nil, nil), "enforce", SecretReach{Names: []string{}}},
		{"task inherits the dag declaration", secretSpec([]string{"a"}, nil, []string{"b"}), "permissive", SecretReach{Names: []string{"a", "b"}}},
		{"one undeclared task widens permissive", secretSpec(nil, []string{"a"}, nil), "permissive", SecretReach{All: true}},
		{"declared-only holds permissive", func() *DAGSpec { s := secretSpec(nil, []string{"a"}, nil); s.VariablesDeclaredOnly = true; return s }(), "permissive", SecretReach{Names: []string{"a"}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := tc.spec.SecretReach(SecretKindVariables, tc.policy)
			if got.All != tc.want.All || (!got.All && !slices.Equal(got.Names, tc.want.Names)) {
				t.Fatalf("reach = %+v, want %+v", got, tc.want)
			}
		})
	}
}

func TestSecretReachKindsAreApart(t *testing.T) {
	s := &DAGSpec{DagID: "d", Connections: []string{"c"}, Tasks: []TaskSpec{{TaskID: "t"}}}
	if got := s.SecretReach(SecretKindConnections, "permissive"); got.All || !slices.Equal(got.Names, []string{"c"}) {
		t.Fatalf("connections = %+v", got)
	}
	if got := s.SecretReach(SecretKindVariables, "permissive"); !got.All {
		t.Fatalf("variables = %+v, want all", got)
	}
}

func deployOnly(policy string) SecretUseGate { return SecretUseGate{Policy: policy} }

func TestSecretUseGateLetsADeployerKeepWhatTheDagReceives(t *testing.T) {
	current := secretSpec([]string{"a", "b"}, nil)
	next := secretSpec([]string{"a"}, nil)
	if err := deployOnly("enforce").Stamp(current, next); err != nil {
		t.Fatalf("narrowing refused: %v", err)
	}
	// A DAG that already received the whole vault keeps it.
	whole := secretSpec(nil, nil)
	again := secretSpec(nil, nil)
	if err := deployOnly("permissive").Stamp(whole, again); err != nil || again.VariablesDeclaredOnly {
		t.Fatalf("redeploy of a whole-vault DAG: err %v, declared-only %v", err, again.VariablesDeclaredOnly)
	}
}

func TestSecretUseGateRefusesANewSecret(t *testing.T) {
	current := secretSpec([]string{"a"}, nil)
	next := secretSpec([]string{"a", "token"}, nil)
	err := deployOnly("enforce").Stamp(current, next)
	if !errors.Is(err, ErrSecretUseDenied) || !strings.Contains(err.Error(), "variables token (needs use:variable)") {
		t.Fatalf("err = %v", err)
	}
	// A new DAG has nothing approved.
	if err := deployOnly("enforce").Stamp(nil, secretSpec([]string{"a"}, nil)); !errors.Is(err, ErrSecretUseDenied) {
		t.Fatalf("new dag declaring a secret: err = %v", err)
	}
}

func TestSecretUseGateMarksAWholeVaultVersionDeclaredOnly(t *testing.T) {
	// A deploy-only principal pushes a new DAG that declares nothing: under
	// permissive it would read the whole vault, so it is held to what it
	// declares (nothing) instead of refused.
	next := secretSpec(nil, nil)
	if err := deployOnly("permissive").Stamp(nil, next); err != nil {
		t.Fatalf("err = %v", err)
	}
	if !next.VariablesDeclaredOnly || !next.ConnectionsDeclaredOnly {
		t.Fatalf("declared-only = %v/%v, want both", next.VariablesDeclaredOnly, next.ConnectionsDeclaredOnly)
	}
	// Narrowing a declaring DAG to one undeclared task is held the same way.
	current := secretSpec(nil, []string{"a"})
	next = secretSpec(nil, []string{"a"}, nil)
	if err := deployOnly("permissive").Stamp(current, next); err != nil || !next.VariablesDeclaredOnly {
		t.Fatalf("err %v, declared-only %v", err, next.VariablesDeclaredOnly)
	}
}

func TestSecretUseGateOpensPerKindAndUnderOff(t *testing.T) {
	g := SecretUseGate{Policy: "enforce", MayUseVariables: true}
	next := &DAGSpec{DagID: "d", Variables: []string{"new"}, Tasks: []TaskSpec{{TaskID: "t"}}}
	if err := g.Stamp(nil, next); err != nil {
		t.Fatalf("variables with use:variable: %v", err)
	}
	next.Connections = []string{"db"}
	if err := g.Stamp(nil, next); !errors.Is(err, ErrSecretUseDenied) || !strings.Contains(err.Error(), "use:connection") {
		t.Fatalf("connection without use:connection: %v", err)
	}
	if !(SecretUseGate{Policy: "off"}).Open() || (SecretUseGate{Policy: "permissive"}).Open() {
		t.Fatal("Open is wrong")
	}
	if !(SecretUseGate{MayUseVariables: true, MayUseConnections: true}).Open() {
		t.Fatal("both permissions must open the gate")
	}
}

func TestSecretUseGateCheckRefusesARollbackThatWidens(t *testing.T) {
	current := secretSpec([]string{"a"}, nil)
	target := secretSpec(nil, nil) // whole vault under permissive
	err := deployOnly("permissive").Check(current, *target)
	if !errors.Is(err, ErrSecretUseDenied) || !strings.Contains(err.Error(), "every variable of the tenant") {
		t.Fatalf("err = %v", err)
	}
	if err := deployOnly("permissive").Check(target, *current); err != nil {
		t.Fatalf("rolling back to a narrower version: %v", err)
	}
}

func TestClearServerStamps(t *testing.T) {
	s := DAGSpec{VariablesDeclaredOnly: true, ConnectionsDeclaredOnly: true}
	s.ClearServerStamps()
	if s.VariablesDeclaredOnly || s.ConnectionsDeclaredOnly {
		t.Fatal("stamps kept")
	}
}

// TestSecretUseGateMarkSurvivesAPolicySwitch: a deploy-only version admitted
// under enforce (or off) is marked as it would be under permissive, so
// turning permissive on later does not hand it the whole vault.
func TestSecretUseGateMarkSurvivesAPolicySwitch(t *testing.T) {
	current := secretSpec([]string{"a"}, nil)
	next := secretSpec(nil, nil)
	if err := deployOnly("enforce").Stamp(current, next); err != nil {
		t.Fatalf("err = %v", err)
	}
	if !next.VariablesDeclaredOnly {
		t.Fatal("a version admitted under enforce must carry the mark")
	}
	if got := next.SecretReach(SecretKindVariables, "permissive"); got.All {
		t.Fatalf("after a switch to permissive it reaches %+v", got)
	}
	// A rollback under enforce to an unmarked version that reaches the whole
	// vault under permissive is refused the same way.
	unmarked := secretSpec(nil, nil)
	if err := deployOnly("enforce").Check(current, *unmarked); !errors.Is(err, ErrSecretUseDenied) {
		t.Fatalf("rollback under enforce: err = %v", err)
	}
}

func TestMarked(t *testing.T) {
	before := DAGSpec{}
	after := DAGSpec{ConnectionsDeclaredOnly: true}
	if got := Marked(before, after); !slices.Equal(got, []string{SecretKindConnections}) {
		t.Fatalf("Marked = %v", got)
	}
}

// UndeclaredTasks names the tasks the move from permissive to enforce takes a
// kind away from (#3070): those that declare none of it, on their own or
// through the DAG, in a version not already declared-only for it.
func TestUndeclaredTasksAreWhatEnforceTakesAway(t *testing.T) {
	cases := []struct {
		name string
		spec *DAGSpec
		want []string
	}{
		{"nothing declared", secretSpec(nil, nil, nil), []string{"a", "b"}},
		{"the dag declaration covers every task", secretSpec([]string{"x"}, nil, nil), nil},
		{"one task declares", secretSpec(nil, []string{"x"}, nil), []string{"b"}},
		{"declared-only already delivers nothing", func() *DAGSpec { s := secretSpec(nil, nil); s.VariablesDeclaredOnly = true; return s }(), nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.spec.UndeclaredTasks(SecretKindVariables); !slices.Equal(got, tc.want) {
				t.Fatalf("undeclared = %v, want %v", got, tc.want)
			}
		})
	}
	s := secretSpec(nil, []string{"x"})
	if got := s.UndeclaredTasks(SecretKindConnections); !slices.Equal(got, []string{"a"}) {
		t.Fatalf("connections are scoped apart from variables: undeclared = %v, want [a]", got)
	}
}
