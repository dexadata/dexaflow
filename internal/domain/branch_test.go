package domain

import (
	"encoding/json"
	"strings"
	"testing"
)

// TestBranchRoundTrips holds the dag.json shape of ADR 0064 D3.
func TestBranchRoundTrips(t *testing.T) {
	in := `{"task_id":"gate","type":"python","entrypoint":"dag:gate","branch":{"kind":"short_circuit","ignore_downstream_trigger_rules":false}}`
	var task TaskSpec
	if err := json.Unmarshal([]byte(in), &task); err != nil {
		t.Fatal(err)
	}
	if task.Branch == nil || task.Branch.Kind != BranchKindShortCircuit || task.Branch.IgnoresDownstreamTriggerRules() {
		t.Fatalf("decoded branch = %+v", task.Branch)
	}
	out, err := json.Marshal(task)
	if err != nil {
		t.Fatal(err)
	}
	if string(out) != in {
		t.Errorf("round trip = %s, want %s", out, in)
	}
}

func TestShortCircuitIgnoresDownstreamTriggerRulesByDefault(t *testing.T) {
	if !(BranchSpec{Kind: BranchKindShortCircuit}).IgnoresDownstreamTriggerRules() {
		t.Error("an unset ignore_downstream_trigger_rules must default to true, as in Airflow")
	}
}

// TestHashWithoutBranchIsUnchanged pins the canonical hash of a spec without
// branch, so adding the field never moves an existing DAG version.
func TestHashWithoutBranchIsUnchanged(t *testing.T) {
	spec := &DAGSpec{
		SchemaVersion: "1.0", DagID: "etl", DagVersion: "v1", Image: "img:v1",
		Tasks: []TaskSpec{{TaskID: "a", Type: TaskTypePython, Entrypoint: "dag:a"}},
	}
	got, err := spec.CanonicalHash()
	if err != nil {
		t.Fatal(err)
	}
	const want = "9b987691ffe76e3780a155051ef8c38590ba02c66d76a16579895bff8b5a2079" // computed before TaskSpec.Branch existed
	if got != want {
		t.Errorf("hash = %s, want %s", got, want)
	}
}

// TestBranchIsAcceptedAtRegistration: ADR 0064 step 3. The planner filter
// shipped dark one release earlier (step 2), so the schema now accepts both
// kinds on a python task.
func TestBranchIsAcceptedAtRegistration(t *testing.T) {
	no := false
	for _, b := range []BranchSpec{
		{Kind: BranchKindBranch},
		{Kind: BranchKindShortCircuit},
		{Kind: BranchKindShortCircuit, IgnoreDownstreamTriggerRules: &no},
	} {
		spec := branchSpec(TaskTypePython, b)
		if err := spec.Validate(); err != nil {
			t.Errorf("Validate() with branch %+v = %v, want nil", b, err)
		}
	}
}

// TestBranchRefusals holds the shapes ADR 0064 D3 and D7 item 7 refuse.
func TestBranchRefusals(t *testing.T) {
	yes := true
	for name, tc := range map[string]struct {
		typ  TaskType
		b    BranchSpec
		want string
	}{
		"unknown kind":               {TaskTypePython, BranchSpec{Kind: "maybe"}, "branch"},
		"ignore rules on a branch":   {TaskTypePython, BranchSpec{Kind: BranchKindBranch, IgnoreDownstreamTriggerRules: &yes}, "ignore_downstream_trigger_rules"},
		"branch on a bash task":      {TaskTypeBash, BranchSpec{Kind: BranchKindBranch}, "python"},
		"branch on an operator task": {TaskTypeAirflowOperator, BranchSpec{Kind: BranchKindShortCircuit}, "python"},
	} {
		spec := branchSpec(tc.typ, tc.b)
		err := spec.Validate()
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: Validate() = %v, want a refusal naming %q", name, err, tc.want)
		}
	}
}

func branchSpec(typ TaskType, b BranchSpec) *DAGSpec {
	task := TaskSpec{TaskID: "a", Type: typ, Entrypoint: "dag:a", Branch: &b}
	if typ == TaskTypeAirflowOperator {
		task.OperatorClass = "airflow.providers.standard.operators.python.PythonOperator"
	}
	return &DAGSpec{
		SchemaVersion: "1.0", DagID: "etl", DagVersion: "v1", Image: "img:v1",
		Tasks: []TaskSpec{task, {TaskID: "b", Type: TaskTypeBash, Entrypoint: "true", DependsOn: []string{"a"}}},
	}
}

func TestBranchDecisionFollows(t *testing.T) {
	d := BranchDecision{FollowTaskIDs: []string{"b"}}
	if !d.Follows("b") || d.Follows("c") {
		t.Errorf("Follows on %+v is wrong", d)
	}
}
