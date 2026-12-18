package agent

import (
	"slices"
	"testing"

	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
)

// The callback attempt runs the runtime's --dag-callback mode on the DAG
// module (ADR 0113, section 4).
func TestCommandForADagCallback(t *testing.T) {
	argv, err := commandFor(&agentv1.TaskSpec{Operator: "dag_callback", Entrypoint: "dag", DagCallback: "on_failure"})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"python", "-u", "-m", "leoflow_runtime", "--dag-callback", "on_failure", "dag"}
	if !slices.Equal(argv, want) {
		t.Fatalf("argv = %v, want %v", argv, want)
	}
	for _, bad := range []*agentv1.TaskSpec{
		{Operator: "dag_callback", Entrypoint: "dag"},
		{Operator: "dag_callback", Entrypoint: "dag", DagCallback: "on_retry"},
		{Operator: "dag_callback", DagCallback: "on_success"},
	} {
		if _, err := commandFor(bad); err == nil {
			t.Errorf("commandFor(%v) built a command", bad)
		}
	}
	if argv, err := commandFor(&agentv1.TaskSpec{Operator: "python", Entrypoint: "dag:extract"}); err != nil || argv[len(argv)-1] != "dag:extract" {
		t.Fatalf("a task's command = %v, %v", argv, err)
	}
}

// The relevant task instance and the run's end reach the runtime; a task's
// environment carries neither.
func TestRunContextEnvStampsTheDagCallback(t *testing.T) {
	ti := `{"task_id":"load"}`
	env := runContextEnv(&agentv1.TaskSpec{
		DagCallback: "on_failure", DagCallbackTiJson: ti, RunEndDate: "2026-06-14T05:40:00Z",
	}, 0)
	for _, want := range []string{"LEOFLOW_DAG_CALLBACK=on_failure", "LEOFLOW_DAG_CALLBACK_TI=" + ti, "LEOFLOW_RUN_END_DATE=2026-06-14T05:40:00Z"} {
		if !slices.Contains(env, want) {
			t.Errorf("env = %v, missing %q", env, want)
		}
	}
	for _, kv := range runContextEnv(&agentv1.TaskSpec{DagId: "d"}, 0) {
		if len(kv) > 20 && kv[:20] == "LEOFLOW_DAG_CALLBACK" {
			t.Errorf("a task got %q", kv)
		}
	}
}
