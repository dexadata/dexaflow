package storage

import (
	"reflect"
	"testing"

	"github.com/dexadata/dexaflow/internal/domain"
)

func TestBranchChildrenIncludesTransitiveDescendantsForShortCircuitIgnoringRules(t *testing.T) {
	ignore := true
	respect := false
	spec := domain.DAGSpec{
		Tasks: []domain.TaskSpec{
			{TaskID: "gate", Type: domain.TaskTypePython, Branch: &domain.BranchSpec{Kind: domain.BranchKindShortCircuit, IgnoreDownstreamTriggerRules: &ignore}},
			{TaskID: "a", Type: domain.TaskTypePython, DependsOn: []string{"gate"}},
			{TaskID: "b", Type: domain.TaskTypePython, DependsOn: []string{"a"}},
			{TaskID: "c", Type: domain.TaskTypePython, DependsOn: []string{"b"}},
		},
	}
	got := branchChildren(spec.Tasks[0], spec)
	if want := []string{"a", "b", "c"}; !reflect.DeepEqual(got, want) {
		t.Errorf("short-circuit ignore_downstream_trigger_rules=true: got %v, want %v", got, want)
	}

	spec.Tasks[0].Branch.IgnoreDownstreamTriggerRules = &respect
	gotRespect := branchChildren(spec.Tasks[0], spec)
	if want := []string{"a"}; !reflect.DeepEqual(gotRespect, want) {
		t.Errorf("short-circuit ignore_downstream_trigger_rules=false: got %v, want %v", gotRespect, want)
	}
}
