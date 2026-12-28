package domain

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestBashSpecValidation(t *testing.T) {
	bash := func(typ TaskType, b BashSpec) DAGSpec {
		return DAGSpec{DagID: "d", Tasks: []TaskSpec{{TaskID: "t", Type: typ, Entrypoint: "echo hi", Bash: &b}}}
	}
	env := map[string]string{"A": "1"}
	for _, ok := range []BashSpec{
		{SkipOnExitCode: []int{99}},
		{SkipOnExitCode: []int{}},
		{SkipOnExitCode: []int{0, 1, 255}, Env: &env, AppendEnv: true, Cwd: "/tmp"},
		{OutputProcessor: "dag_module"},
	} {
		d := bash(TaskTypeBash, ok)
		if err := d.validateBashSpecs(); err != nil {
			t.Errorf("%+v: %v", ok, err)
		}
	}
	// A @task.bash task compiles to a python task and carries the spec too.
	py := bash(TaskTypePython, BashSpec{SkipOnExitCode: []int{99}})
	if err := py.validateBashSpecs(); err != nil {
		t.Errorf("python task: %v", err)
	}
	bad := map[string]string{"": "1"}
	for _, c := range []struct {
		name string
		dag  DAGSpec
		want string
	}{
		{"operator task", bash(TaskTypeAirflowOperator, BashSpec{}), "only a bash task or a @task.bash task"},
		{"negative code", bash(TaskTypeBash, BashSpec{SkipOnExitCode: []int{-1}}), "skip_on_exit_code"},
		{"code over 255", bash(TaskTypeBash, BashSpec{SkipOnExitCode: []int{256}}), "skip_on_exit_code"},
		{"empty env name", bash(TaskTypeBash, BashSpec{Env: &bad}), "env"},
		{"append without env", bash(TaskTypeBash, BashSpec{AppendEnv: true}), "append_env"},
	} {
		err := c.dag.validateBashSpecs()
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: err = %v, want one with %q", c.name, err, c.want)
		}
	}
}

func TestBashSpecSkips(t *testing.T) {
	var none *BashSpec
	if none.Skips(99) {
		t.Error("a task without a bash spec skips on 99; only the BashOperator semantics do")
	}
	b := &BashSpec{SkipOnExitCode: []int{99, 3}}
	for code, want := range map[int]bool{99: true, 3: true, 0: false, 1: false} {
		if got := b.Skips(code); got != want {
			t.Errorf("Skips(%d) = %v, want %v", code, got, want)
		}
	}
}

func TestDAGWithABashSpecValidatesAgainstTheSchema(t *testing.T) {
	raw := `{"schema_version":"1.0","dag_id":"d","tasks":[{"task_id":"t","type":"bash","entrypoint":"echo hi",
	  "do_xcom_push":false,
	  "bash":{"skip_on_exit_code":[99],"env":{"A":"{{ ds }}"},"append_env":true,"cwd":"/tmp","output_processor":"dag"}}]}`
	var d DAGSpec
	if err := json.Unmarshal([]byte(raw), &d); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if err := d.Validate(); err != nil {
		t.Fatalf("validate: %v", err)
	}
	if d.Tasks[0].PushesReturnValue() {
		t.Error("do_xcom_push false still pushes")
	}
	if b := d.Tasks[0].Bash; b == nil || b.Env == nil || (*b.Env)["A"] != "{{ ds }}" || !b.AppendEnv || b.Cwd != "/tmp" {
		t.Errorf("bash spec = %+v", b)
	}
	// The schema itself, on the raw document: what the Go struct would drop
	// or omit when it re-encodes.
	s, err := schemas()
	if err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{
		strings.Replace(raw, `"cwd":"/tmp"`, `"cwd":""`, 1),
		strings.Replace(raw, `"append_env":true`, `"append_env":true,"output_encoding":"latin-1"`, 1),
		strings.Replace(raw, `"env":{"A":"{{ ds }}"}`, `"env":{"A":1}`, 1),
		strings.Replace(raw, `"skip_on_exit_code":[99]`, `"skip_on_exit_code":[300]`, 1),
		strings.Replace(raw, `"skip_on_exit_code":[99],`, ``, 1),
	} {
		var doc any
		if err := json.Unmarshal([]byte(bad), &doc); err != nil {
			t.Fatalf("decode %s: %v", bad, err)
		}
		if err := validateAgainst(s.dag, doc); err == nil {
			t.Errorf("the schema accepts %s", bad)
		}
	}
}

func TestEmptyEnvIsKeptApartFromNoEnv(t *testing.T) {
	// env={} on Airflow runs the command with no inherited variable at all,
	// while env=None inherits them: dag.json must keep the two apart.
	empty := map[string]string{}
	out, err := json.Marshal(BashSpec{Env: &empty})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(out), `"env":{}`) {
		t.Errorf("env={} encodes as %s", out)
	}
	var back BashSpec
	if err = json.Unmarshal(out, &back); err != nil {
		t.Fatal(err)
	}
	if back.Env == nil {
		t.Error("env={} decodes as no env")
	}
	out, err = json.Marshal(BashSpec{})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(out), `"env"`) {
		t.Errorf("no env encodes as %s", out)
	}
}

func TestPushesReturnValueDefaultsToTrue(t *testing.T) {
	f := false
	tr := true
	for _, c := range []struct {
		push *bool
		want bool
	}{{nil, true}, {&tr, true}, {&f, false}} {
		if got := (TaskSpec{DoXComPush: c.push}).PushesReturnValue(); got != c.want {
			t.Errorf("DoXComPush %v: PushesReturnValue = %v", c.push, got)
		}
	}
}
