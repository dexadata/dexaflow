package agent

import (
	"context"
	"encoding/json"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
)

// bashSpec is a task spec of a BashOperator with Airflow's defaults.
func bashSpec(command string) *agentv1.TaskSpec {
	return &agentv1.TaskSpec{Operator: "bash", Entrypoint: command, Bash: &agentv1.BashSpec{SkipOnExitCode: []int32{99}}}
}

// runBash runs spec through the runner with the real exec runner and
// returns the client and the error.
func runBash(t *testing.T, spec *agentv1.TaskSpec) (*fakeClient, *recordingSink, error) {
	t.Helper()
	client := &fakeClient{spec: spec}
	sink := &recordingSink{}
	r := newRunner(client, &fakeCmd{}, sink)
	r.Cmd = NewExecRunner()
	r.ReturnPath = filepath.Join(t.TempDir(), "return_value.json")
	r.Env = []string{"PATH=" + os.Getenv("PATH")}
	err := r.Run(context.Background())
	return client, sink, err
}

func finalState(c *fakeClient) agentv1.TaskState {
	return c.reports[len(c.reports)-1].GetState()
}

func pushedReturnValue(t *testing.T, c *fakeClient) (string, bool) {
	t.Helper()
	for _, p := range c.pushed {
		if p.GetKey() == "return_value" {
			var s string
			if err := json.Unmarshal(p.GetValue(), &s); err != nil {
				t.Fatalf("return value %q is not a JSON string: %v", p.GetValue(), err)
			}
			return s, true
		}
	}
	return "", false
}

// The last line of output is the return value, as with Airflow's BashOperator
// (#2996): a downstream task's xcom_pull got nothing before.
func TestBashTaskPushesItsLastLine(t *testing.T) {
	for _, c := range []struct {
		name, command, want string
	}{
		{"last of several", "echo one; echo two", "two"},
		{"trailing whitespace trimmed", "printf 'v  \\t\\r\\n'", "v"},
		{"no trailing newline", "printf 'a\\nb'", "b"},
		{"nothing printed", "true", ""},
		{"a blank last line", "echo a; echo", ""},
		{"stderr counts, as Airflow merges it", "echo out; sleep 0.2; echo err >&2", "err"},
		{"bytes that are not UTF-8", "printf 'caf\\xc3\\xa9 \\xff\\n'", `café \xff`},
		{"html stays as written", "echo '<a&b>'", "<a&b>"},
	} {
		t.Run(c.name, func(t *testing.T) {
			client, _, err := runBash(t, bashSpec(c.command))
			if err != nil {
				t.Fatalf("Run: %v", err)
			}
			got, ok := pushedReturnValue(t, client)
			if !ok {
				t.Fatal("no return value pushed")
			}
			if got != c.want {
				t.Errorf("return value = %q, want %q", got, c.want)
			}
		})
	}
	// The JSON keeps HTML characters as written, as Python's json.dumps does.
	client, _, err := runBash(t, bashSpec("echo '<a&b>'"))
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if raw := string(client.pushed[0].GetValue()); raw != `"<a&b>"` {
		t.Errorf("pushed %s", raw)
	}
}

// A last line over the log line bound reaches the agent in pieces; pushing
// its last piece would push a value the command never wrote.
func TestAnOverLongLastLineFailsTheTask(t *testing.T) {
	old := maxLogLineBytes
	maxLogLineBytes = 8
	t.Cleanup(func() { maxLogLineBytes = old })
	for _, command := range []string{"echo short; printf 'abcdefghijkl'; sleep 0.1; printf 'q\\n'", "echo abcdefghijklmnopq"} {
		client, _, err := runBash(t, bashSpec(command))
		if err == nil || !strings.Contains(err.Error(), "too long") {
			t.Errorf("%s: err = %v", command, err)
		}
		if _, ok := pushedReturnValue(t, client); ok {
			t.Errorf("%s: pushed a piece of the line", command)
		}
	}
	// A long line that is not the last one does not matter.
	client, _, err := runBash(t, bashSpec("echo abcdefghijklmnopq; echo ok"))
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if got, _ := pushedReturnValue(t, client); got != "ok" {
		t.Errorf("return value = %q", got)
	}
}

func TestBashTaskPushesNothing(t *testing.T) {
	noPush := bashSpec("echo hi")
	noPush.NoXcomPush = true
	legacy := bashSpec("echo hi")
	legacy.Bash = nil
	for name, spec := range map[string]*agentv1.TaskSpec{
		// do_xcom_push=False.
		"push off": noPush,
		// EmptyOperator, ExternalTaskMarker, a dag.json from before #2996.
		"no bash spec": legacy,
	} {
		t.Run(name, func(t *testing.T) {
			client, _, err := runBash(t, spec)
			if err != nil {
				t.Fatalf("Run: %v", err)
			}
			if finalState(client) != agentv1.TaskState_TASK_STATE_SUCCESS {
				t.Fatalf("state = %v", finalState(client))
			}
			if _, ok := pushedReturnValue(t, client); ok {
				t.Error("a return value was pushed")
			}
		})
	}
	client, _, err := runBash(t, bashSpec("echo partial; exit 3"))
	if err == nil || finalState(client) != agentv1.TaskState_TASK_STATE_FAILED {
		t.Fatalf("a failed command: err %v, state %v", err, finalState(client))
	}
	if _, ok := pushedReturnValue(t, client); ok {
		t.Error("a failed command pushed a return value")
	}
}

// do_xcom_push=False holds back a python task's return value too.
func TestNoXComPushHoldsBackAPythonReturnValue(t *testing.T) {
	client := &fakeClient{spec: &agentv1.TaskSpec{Operator: "python", Entrypoint: "dag:t", NoXcomPush: true}}
	r := newRunner(client, &fakeCmd{}, &recordingSink{})
	r.ReturnPath = writeReturnValue(t)
	if err := r.Run(context.Background()); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if len(client.pushed) != 0 {
		t.Errorf("pushed %d XComs", len(client.pushed))
	}
	client = &fakeClient{spec: &agentv1.TaskSpec{Operator: "python", Entrypoint: "dag:t"}}
	r = newRunner(client, &fakeCmd{}, &recordingSink{})
	r.ReturnPath = writeReturnValue(t)
	if err := r.Run(context.Background()); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if len(client.pushed) != 1 {
		t.Errorf("the default pushes the return value, pushed %d", len(client.pushed))
	}
}

// skip_on_exit_code: a listed code skips, before the non-zero check, as on
// Airflow; exit 99 failed the task before #2996.
func TestBashTaskSkipsOnItsExitCodes(t *testing.T) {
	for _, c := range []struct {
		name  string
		codes []int32
		exit  string
		want  agentv1.TaskState
	}{
		{"default 99", []int32{99}, "exit 99", agentv1.TaskState_TASK_STATE_SKIPPED},
		{"another code", []int32{3}, "exit 3", agentv1.TaskState_TASK_STATE_SKIPPED},
		{"zero listed", []int32{0}, "true", agentv1.TaskState_TASK_STATE_SKIPPED},
		{"none listed", nil, "exit 99", agentv1.TaskState_TASK_STATE_FAILED},
		{"not listed", []int32{99}, "exit 98", agentv1.TaskState_TASK_STATE_FAILED},
	} {
		t.Run(c.name, func(t *testing.T) {
			spec := bashSpec("echo out; " + c.exit)
			spec.Bash.SkipOnExitCode = c.codes
			client, sink, _ := runBash(t, spec)
			if got := finalState(client); got != c.want {
				t.Fatalf("state = %v, want %v", got, c.want)
			}
			if c.want == agentv1.TaskState_TASK_STATE_SKIPPED {
				if len(client.pushed) != 0 {
					t.Error("a skipped task pushed its output")
				}
				if !slices.ContainsFunc(sink.lines, func(l string) bool { return strings.Contains(l, "Skipping.") }) {
					t.Errorf("the log does not say why it skipped: %q", sink.lines)
				}
			}
		})
	}
	// A plain bash task without the spec still fails on 99 (#386).
	legacy := bashSpec("exit 99")
	legacy.Bash = nil
	if client, _, _ := runBash(t, legacy); finalState(client) != agentv1.TaskState_TASK_STATE_FAILED {
		t.Errorf("no spec: state = %v", finalState(client))
	}
}

func TestBashTaskEnv(t *testing.T) {
	r := newRunner(&fakeClient{}, &fakeCmd{}, &recordingSink{})
	task := []string{"PATH=/bin", "AIRFLOW_CTX_DAG_ID=g", "LEOFLOW_TASK_ID=t", "SHARED=task"}
	for _, c := range []struct {
		name string
		spec *agentv1.BashSpec
		want []string
	}{
		{"no env inherits", &agentv1.BashSpec{}, task},
		{"env replaces and keeps the context variables last",
			&agentv1.BashSpec{HasEnv: true, Env: map[string]string{"B": "2", "A": "1", "AIRFLOW_CTX_DAG_ID": "mine"}},
			[]string{"A=1", "AIRFLOW_CTX_DAG_ID=mine", "B=2", "AIRFLOW_CTX_DAG_ID=g"}},
		{"an empty env inherits nothing", &agentv1.BashSpec{HasEnv: true}, []string{"AIRFLOW_CTX_DAG_ID=g"}},
		{"append_env adds and wins", &agentv1.BashSpec{HasEnv: true, AppendEnv: true, Env: map[string]string{"SHARED": "own"}},
			append(slices.Clone(task), "SHARED=own")},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, env, _, err := r.planBash(&agentv1.TaskSpec{Operator: "bash", Entrypoint: "env", Bash: c.spec}, []string{"bash", "-c", "env"}, task)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(env, c.want) {
				t.Errorf("env = %q, want %q", env, c.want)
			}
		})
	}
}

// The environment reaches the real process, where duplicates resolve to the
// last value: the context variable wins over the operator's, as get_env does.
func TestBashTaskEnvReachesTheProcess(t *testing.T) {
	spec := bashSpec(`echo "${A:-unset}/${PATH_WAS:-no}/${AIRFLOW_CTX_DAG_ID}"`)
	spec.Bash.HasEnv = true
	spec.Bash.Env = map[string]string{"A": "1", "AIRFLOW_CTX_DAG_ID": "mine"}
	client := &fakeClient{spec: spec}
	r := newRunner(client, &fakeCmd{}, &recordingSink{})
	r.Cmd = NewExecRunner()
	r.ReturnPath = filepath.Join(t.TempDir(), "rv.json")
	r.Env = []string{"PATH=" + os.Getenv("PATH"), "PATH_WAS=yes", "AIRFLOW_CTX_DAG_ID=g"}
	if err := r.Run(context.Background()); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if got, _ := pushedReturnValue(t, client); got != "1/no/g" {
		t.Errorf("output = %q, want 1/no/g", got)
	}
}

func TestBashTaskCwd(t *testing.T) {
	dir := realTempDir(t)
	spec := bashSpec("pwd")
	spec.Bash.Cwd = dir
	client, _, err := runBash(t, spec)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if got, _ := pushedReturnValue(t, client); got != dir {
		t.Errorf("pwd = %q, want %q", got, dir)
	}
	file := filepath.Join(dir, "f")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	for cwd, want := range map[string]string{
		filepath.Join(dir, "nope"): "Can not find the cwd: " + filepath.Join(dir, "nope"),
		file:                       "The cwd " + file + " must be a directory",
	} {
		spec := bashSpec("touch ran")
		spec.Bash.Cwd = cwd
		client, sink, err := runBash(t, spec)
		if err == nil || finalState(client) != agentv1.TaskState_TASK_STATE_FAILED {
			t.Errorf("cwd %s: err %v, state %v", cwd, err, finalState(client))
		}
		if !slices.Contains(sink.lines, want) {
			t.Errorf("cwd %s: the log lacks %q: %q", cwd, want, sink.lines)
		}
	}
	if _, err := os.Stat(filepath.Join(dir, "ran")); err == nil {
		t.Error("the command ran despite a bad cwd")
	}
}

// A template in env or cwd sends a plain command through the runtime, which
// renders it, with the spec and the marker request in its environment.
func TestBashTaskTemplatedEnvGoesThroughTheRuntime(t *testing.T) {
	r := newRunner(&fakeClient{}, &fakeCmd{}, &recordingSink{})
	for _, b := range []*agentv1.BashSpec{
		{HasEnv: true, Env: map[string]string{"D": "{{ ds }}"}},
		{Cwd: "/data/{{ ds }}"},
	} {
		spec := &agentv1.TaskSpec{Operator: "bash", Entrypoint: "echo $D", Bash: b}
		argv, env, attempt, err := r.planBash(spec, []string{"bash", "-c", "echo $D"}, []string{"X=1"})
		if err != nil {
			t.Fatal(err)
		}
		if want := []string{pythonInterpreter(), "-u", "-m", "leoflow_runtime", "--bash", "echo $D"}; !slices.Equal(argv, want) {
			t.Errorf("argv = %q", argv)
		}
		raw := lastEnv(env, bashSpecEnv)
		var got map[string]any
		if err := json.Unmarshal([]byte(raw), &got); err != nil {
			t.Fatalf("%s = %q: %v", bashSpecEnv, raw, err)
		}
		if b.GetHasEnv() && got["env"].(map[string]any)["D"] != "{{ ds }}" {
			t.Errorf("spec = %v", got)
		}
		if b.GetCwd() != "" && got["cwd"] != b.GetCwd() {
			t.Errorf("spec = %v", got)
		}
		if lastEnv(env, bashMarkerEnv) != "1" || lastEnv(env, "X") != "1" {
			t.Errorf("env = %q", env)
		}
		if !attempt.tail.needMarker {
			t.Error("the runtime's lines would count as output")
		}
	}
	// A plain command, env and cwd: bash -c, no marker, nothing for the runtime.
	spec := &agentv1.TaskSpec{Operator: "bash", Entrypoint: "true", Bash: &agentv1.BashSpec{Cwd: "/tmp"}}
	argv, env, attempt, err := r.planBash(spec, []string{"bash", "-c", "true"}, []string{"X=1"})
	if err != nil {
		t.Fatal(err)
	}
	if argv[0] != "bash" || lastEnv(env, bashSpecEnv) != "" || lastEnv(env, bashMarkerEnv) != "" || attempt.tail.needMarker {
		t.Errorf("argv %q env %q", argv, env)
	}
	// Push off and no processor: nothing to push, but the marker still tells
	// a skip from a failure before the command.
	spec = &agentv1.TaskSpec{Operator: "python", Entrypoint: "dag:t", NoXcomPush: true, Bash: &agentv1.BashSpec{}}
	_, env, attempt, err = r.planBash(spec, []string{"python", "-m", "leoflow_runtime", "dag:t"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if attempt.pushes || lastEnv(env, bashMarkerEnv) != "1" {
		t.Errorf("pushes %v, env %q", attempt.pushes, env)
	}
}

// scriptCmd writes a fixed stdout and stderr, in order, and records its
// calls; the next exit code comes from exits.
type scriptCmd struct {
	stdout, stderr []string
	exits          []int
	calls          [][]string
	envs           [][]string
	onRun          func(argv, env []string)
}

func (c *scriptCmd) Run(_ context.Context, argv, env []string, stdout, stderr io.Writer) (int, error) {
	c.calls = append(c.calls, argv)
	c.envs = append(c.envs, env)
	if c.onRun != nil {
		c.onRun(argv, env)
	}
	if len(c.calls) == 1 {
		for i := range max(len(c.stdout), len(c.stderr)) {
			if i < len(c.stdout) {
				_, _ = io.WriteString(stdout, c.stdout[i])
			}
			if i < len(c.stderr) {
				_, _ = io.WriteString(stderr, c.stderr[i])
			}
		}
	}
	code := 0
	if len(c.exits) > 0 {
		code, c.exits = c.exits[0], c.exits[1:]
	}
	return code, nil
}

func runScript(t *testing.T, spec *agentv1.TaskSpec, cmd *scriptCmd) (*fakeClient, *recordingSink, error) {
	t.Helper()
	client := &fakeClient{spec: spec}
	sink := &recordingSink{}
	r := newRunner(client, &fakeCmd{}, sink)
	r.Cmd = cmd
	r.ReturnPath = filepath.Join(t.TempDir(), "return_value.json")
	return client, sink, r.Run(context.Background())
}

// The runtime's lines before the marker, a @task.bash function's prints
// included, never become the return value, and the marker is no log line.
func TestTheMarkerStartsTheCommandsOutput(t *testing.T) {
	spec := &agentv1.TaskSpec{Operator: "python", Entrypoint: "dag:t", Bash: &agentv1.BashSpec{}}
	cmd := &scriptCmd{
		stdout: []string{"[dexaflow] running the command\n", "printed by the function\n", bashOutputMarker + "\n", "bash said this\n"},
		stderr: []string{"a warning before\n", bashOutputMarker + "\n"},
	}
	client, sink, err := runScript(t, spec, cmd)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if got, _ := pushedReturnValue(t, client); got != "bash said this" {
		t.Errorf("return value = %q", got)
	}
	for _, l := range sink.lines {
		if strings.Contains(l, "\x1f") {
			t.Errorf("the marker reached the log: %q", l)
		}
	}
	// Nothing after the marker: the empty string, as Airflow pushes.
	cmd = &scriptCmd{stdout: []string{"[dexaflow] lifecycle\n", bashOutputMarker + "\n"}, stderr: []string{bashOutputMarker + "\n"}}
	client, _, err = runScript(t, spec, cmd)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if got, ok := pushedReturnValue(t, client); !ok || got != "" {
		t.Errorf("return value = %q, %v; want the empty string", got, ok)
	}
}

// Without the marker (a runtime older than the agent) the agent cannot tell
// bash's last line from the runtime's: the task succeeds and pushes nothing,
// as before #2996, and says why. Its exit code then never skips, since the
// agent cannot tell that the command ran.
func TestAMissingMarkerPushesNothing(t *testing.T) {
	spec := &agentv1.TaskSpec{Operator: "python", Entrypoint: "dag:t", Bash: &agentv1.BashSpec{SkipOnExitCode: []int32{99}}}
	client, sink, err := runScript(t, spec, &scriptCmd{stdout: []string{"[dexaflow] lifecycle\n", "out\n"}})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if finalState(client) != agentv1.TaskState_TASK_STATE_SUCCESS || len(client.pushed) != 0 {
		t.Errorf("state %v, pushed %d", finalState(client), len(client.pushed))
	}
	if !slices.Contains(sink.lines, noMarkerNotice) {
		t.Errorf("the log does not say why nothing was pushed: %q", sink.lines)
	}
	client, _, _ = runScript(t, spec, &scriptCmd{stdout: []string{"out\n"}, exits: []int{99}})
	if finalState(client) != agentv1.TaskState_TASK_STATE_FAILED {
		t.Errorf("unmarked exit 99: state %v, want failed", finalState(client))
	}
}

// Only the command's own exit code skips. A failure before it ran (a
// template that does not render, a @task.bash function that raised, a
// missing cwd) exits with a code that may be listed, and stays a failure,
// as Airflow raises those before the command.
func TestAFailureBeforeTheCommandNeverSkips(t *testing.T) {
	spec := &agentv1.TaskSpec{Operator: "python", Entrypoint: "dag:t", Bash: &agentv1.BashSpec{SkipOnExitCode: []int32{1}}}
	client, _, _ := runScript(t, spec, &scriptCmd{stdout: []string{"TemplateRenderError: boom\n"}, exits: []int{1}})
	if finalState(client) != agentv1.TaskState_TASK_STATE_FAILED {
		t.Errorf("before the marker: state %v, want failed", finalState(client))
	}
	client, _, _ = runScript(t, spec, &scriptCmd{stdout: []string{bashOutputMarker + "\n"}, exits: []int{1}})
	if finalState(client) != agentv1.TaskState_TASK_STATE_SKIPPED {
		t.Errorf("after the marker: state %v, want skipped", finalState(client))
	}
	cwdSpec := bashSpec("exit 1")
	cwdSpec.Bash.SkipOnExitCode = []int32{1}
	cwdSpec.Bash.Cwd = filepath.Join(t.TempDir(), "missing")
	if client, _, _ := runBash(t, cwdSpec); finalState(client) != agentv1.TaskState_TASK_STATE_FAILED {
		t.Errorf("missing cwd: state %v, want failed", finalState(client))
	}
	cwdSpec.Bash.Cwd = t.TempDir()
	if client, _, _ := runBash(t, cwdSpec); finalState(client) != agentv1.TaskState_TASK_STATE_SKIPPED {
		t.Errorf("good cwd: state %v, want skipped", finalState(client))
	}
}

// The runtime's marker may follow output a @task.bash function left without
// a newline: that output is still logged, and the command's lines count.
func TestTheMarkerMayEndALine(t *testing.T) {
	spec := &agentv1.TaskSpec{Operator: "python", Entrypoint: "dag:t", Bash: &agentv1.BashSpec{}}
	client, sink, err := runScript(t, spec, &scriptCmd{stdout: []string{"prep", bashOutputMarker + "\n", "1\n"}})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if got, _ := pushedReturnValue(t, client); got != "1" {
		t.Errorf("return value = %q, want 1", got)
	}
	if !slices.Contains(sink.lines, "prep") {
		t.Errorf("the function's output was lost: %q", sink.lines)
	}
}

// stderr shares stdout's pipe, as on Airflow, so the last line is the last
// one the command wrote, whichever stream it used.
func TestStderrAndStdoutAreOnePipe(t *testing.T) {
	for cmd, want := range map[string]string{
		"echo out; echo err >&2": "err",
		"echo err >&2; echo out": "out",
	} {
		for range 20 {
			client, _, err := runBash(t, bashSpec(cmd))
			if err != nil {
				t.Fatalf("Run: %v", err)
			}
			if got, _ := pushedReturnValue(t, client); got != want {
				t.Fatalf("%s: return value = %q, want %q", cmd, got, want)
			}
		}
	}
}

// A relative cwd is resolved from the task's own directory, as the runtime's
// chdir resolves it, not from the agent's.
func TestARelativeCwdIsTheTasksDirectory(t *testing.T) {
	root := realTempDir(t)
	if err := os.Mkdir(filepath.Join(root, "data"), 0o700); err != nil {
		t.Fatal(err)
	}
	spec := bashSpec("pwd")
	spec.Bash.Cwd = "data"
	client := &fakeClient{spec: spec}
	r := newRunner(client, &fakeCmd{}, &recordingSink{})
	r.Cmd = RunInDir(NewExecRunner(), root)
	r.ReturnPath = filepath.Join(t.TempDir(), "rv.json")
	r.Env = []string{"PATH=" + os.Getenv("PATH")}
	if err := r.Run(context.Background()); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if got, _ := pushedReturnValue(t, client); got != filepath.Join(root, "data") {
		t.Errorf("pwd = %q, want %q", got, filepath.Join(root, "data"))
	}
}

// output_processor: after a successful command the runtime's --bash-output
// mode gets the last line in a file and writes the return value itself.
func TestOutputProcessorRunsAfterTheCommand(t *testing.T) {
	spec := bashSpec("echo 21")
	spec.Bash.OutputProcessorModule = "etl"
	var line string
	cmd := &scriptCmd{stdout: []string{"21\n"}}
	cmd.onRun = func(argv, env []string) {
		if len(cmd.calls) != 2 {
			return
		}
		data, err := os.ReadFile(lastEnv(env, bashOutputPathEnv))
		if err != nil {
			t.Errorf("reading the line file: %v", err)
		}
		line = string(data)
		if err := os.WriteFile(lastEnv(env, "LEOFLOW_RETURN_VALUE_PATH"), []byte("42"), 0o600); err != nil {
			t.Error(err)
		}
	}
	client := &fakeClient{spec: spec}
	r := newRunner(client, &fakeCmd{}, &recordingSink{})
	r.Cmd = cmd
	r.ReturnPath = filepath.Join(t.TempDir(), "return_value.json")
	if err := r.Run(context.Background()); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if len(cmd.calls) != 2 || !slices.Equal(cmd.calls[1][len(cmd.calls[1])-2:], []string{"--bash-output", "etl"}) {
		t.Fatalf("calls = %q", cmd.calls)
	}
	if line != "21" {
		t.Errorf("the processor got %q", line)
	}
	if len(client.pushed) != 1 || string(client.pushed[0].GetValue()) != "42" {
		t.Errorf("pushed %v", client.pushed)
	}
	// A processor that fails fails the task; a failed command never runs it.
	cmd = &scriptCmd{stdout: []string{"x\n"}, exits: []int{0, 1}}
	client, _, err := runScript(t, spec, cmd)
	if err == nil || finalState(client) != agentv1.TaskState_TASK_STATE_FAILED || len(client.pushed) != 0 {
		t.Errorf("failing processor: err %v, state %v, pushed %d", err, finalState(client), len(client.pushed))
	}
	cmd = &scriptCmd{exits: []int{2}}
	if _, _, err := runScript(t, spec, cmd); err == nil || len(cmd.calls) != 1 {
		t.Errorf("failed command: err %v, calls %q", err, cmd.calls)
	}
}

// The Dexa Engine pilot applies env and cwd itself (#3047): a task with them
// goes through the engine, and a template in them that the engine does not
// render has the Python runtime as the fallback, as without the engine.
func TestTheEnginePilotTakesEnvAndCwd(t *testing.T) {
	engine, err := exec.LookPath("true")
	if err != nil {
		t.Skip("no true binary")
	}
	env := []string{engineBashEnv + "=1", engineBinaryEnv + "=" + engine}
	plain := []string{"bash", "-c", "echo"}
	for _, b := range []*agentv1.BashSpec{{HasEnv: true}, {Cwd: "/tmp"}, {HasEnv: true, Env: map[string]string{"A": "1"}, AppendEnv: true}} {
		spec := &agentv1.TaskSpec{Operator: "bash", Entrypoint: "echo", Bash: b}
		if got, want := engineCommand(env, spec, plain), []string{engine, "bash", "echo"}; !slices.Equal(got, want) {
			t.Errorf("%v: argv = %q, want %q", b, got, want)
		}
	}
	for _, b := range []*agentv1.BashSpec{{HasEnv: true, Env: map[string]string{"D": "{{ ds }}"}}, {Cwd: "/data/{{ ds }}"}} {
		spec := &agentv1.TaskSpec{Operator: "bash", Entrypoint: "echo", Bash: b}
		want := append([]string{engine, "bash", "echo", "--fallback"}, runtimeBashArgv("echo")...)
		if got := engineCommand(env, spec, plain); !slices.Equal(got, want) {
			t.Errorf("%v: argv = %q, want %q", b, got, want)
		}
	}
	// The engine's argv is not bash -c, so the runner hands it the spec and
	// asks for the marker, and leaves cwd to it.
	r := newRunner(&fakeClient{}, &fakeCmd{}, &recordingSink{})
	spec := &agentv1.TaskSpec{Operator: "bash", Entrypoint: "pwd", Bash: &agentv1.BashSpec{Cwd: "/nope"}}
	_, out, attempt, err := r.planBash(spec, []string{engine, "bash", "pwd"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if lastEnv(out, bashSpecEnv) != `{"cwd":"/nope"}` || lastEnv(out, bashMarkerEnv) != "1" || attempt.cwdCheck != nil {
		t.Errorf("env %q, cwd check %v", out, attempt.cwdCheck)
	}
}

func TestLastLineMatchesPython(t *testing.T) {
	for _, c := range []struct {
		in   []byte
		want string
	}{
		{[]byte("plain"), "plain"},
		{[]byte("x \t\r\v\f"), "x"},
		{[]byte("x\x1c\x1d\x1e\x1f"), "x"},
		{[]byte("x\u00a0\u2003\u3000"), "x"},
		{[]byte("x\u200b"), "x\u200b"},
		{[]byte("\xe2\x82"), `\xe2\x82`},
		{[]byte("\xed\xa0\x80"), `\xed\xa0\x80`},
		{[]byte("ok\xc3"), `ok\xc3`},
		{[]byte("  lead"), "  lead"},
	} {
		l := newLastLine(false)
		l.take("stdout", c.in, false)
		got, err := l.value()
		if err != nil || got != c.want {
			t.Errorf("%q: got %q, %v; want %q", c.in, got, err, c.want)
		}
	}
	l := newLastLine(false)
	l.take("stdout", []byte("piece"), true)
	if _, err := l.value(); err == nil {
		t.Error("a line cut in pieces is not the line")
	}
}

// realTempDir is t.TempDir with symbolic links resolved. `pwd` in a process
// started there prints the physical path, and on macOS the temporary
// directory sits under /var, a link to /private/var.
func realTempDir(t *testing.T) string {
	t.Helper()
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return dir
}
