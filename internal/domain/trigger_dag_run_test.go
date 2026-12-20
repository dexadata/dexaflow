package domain

import (
	"strings"
	"testing"
)

func TestTriggerDagRunValidation(t *testing.T) {
	ok := TriggerDagRunSpec{TriggerDagID: "down"}
	if err := ok.validate(); err != nil {
		t.Fatalf("minimal spec: %v", err)
	}
	for _, c := range []struct {
		name string
		spec TriggerDagRunSpec
		want string
	}{
		{"no target", TriggerDagRunSpec{}, "trigger_dag_id"},
		{"bad run id", TriggerDagRunSpec{TriggerDagID: "d", TriggerRunID: "../x"}, "trigger_run_id"},
		{"conf array", TriggerDagRunSpec{TriggerDagID: "d", Conf: []byte(`[1]`)}, "JSON object"},
		{"conf junk", TriggerDagRunSpec{TriggerDagID: "d", Conf: []byte(`{`)}, "JSON object"},
		{"conf too big", TriggerDagRunSpec{TriggerDagID: "d", Conf: []byte(`{"a":"` + strings.Repeat("x", MaxTriggerConfBytes) + `"}`)}, "bytes"},
		{"bad date", TriggerDagRunSpec{TriggerDagID: "d", LogicalDate: "yesterday"}, "RFC 3339"},
		{"two dates", TriggerDagRunSpec{TriggerDagID: "d", LogicalDate: "2026-12-01T00:00:00Z", LogicalDateFromRun: true}, "only one"},
		{"task state", TriggerDagRunSpec{TriggerDagID: "d", AllowedStates: []string{"skipped"}}, "not a DAG run state"},
		{"both lists", TriggerDagRunSpec{TriggerDagID: "d", AllowedStates: []string{"failed"}}, "in both"},
		{"negative poke", TriggerDagRunSpec{TriggerDagID: "d", PokeIntervalSeconds: -1}, "poke_interval"},
	} {
		err := c.spec.validate()
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: err = %v, want one with %q", c.name, err, c.want)
		}
	}
}

func TestTriggerDagRunOnlyOnItsType(t *testing.T) {
	d := DAGSpec{DagID: "up", Tasks: []TaskSpec{{TaskID: "t", Type: TaskTypeBash, TriggerDagRun: &TriggerDagRunSpec{TriggerDagID: "x"}}}}
	if err := d.validateTriggerDagRuns(); err == nil {
		t.Error("a bash task carrying trigger_dag_run was accepted")
	}
	d.Tasks[0] = TaskSpec{TaskID: "t", Type: TaskTypeTriggerDagRun}
	if err := d.validateTriggerDagRuns(); err == nil {
		t.Error("a trigger_dag_run task without its spec was accepted")
	}
}

func TestTriggerDagRunDefaults(t *testing.T) {
	s := TriggerDagRunSpec{}
	if s.Allowed()[0] != "success" || s.Failed()[0] != "failed" || s.PokeInterval() != DefaultTriggerPokeInterval {
		t.Errorf("defaults %v %v %v", s.Allowed(), s.Failed(), s.PokeInterval())
	}
	s.PokeIntervalSeconds = 1
	if s.PokeInterval() != MinExternalWaitPokeInterval {
		t.Errorf("poke 1s = %v, want the floor", s.PokeInterval())
	}
}
