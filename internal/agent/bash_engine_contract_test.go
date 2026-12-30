package agent

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
)

// These tests run the real engine binary under the agent's real process
// runner, next to today's path, and require the two to be indistinguishable
// for the agent: same exit code, same output, same stop behavior. They need
// a built engine (DEXAFLOW_ENGINE_CONTRACT_BINARY, an absolute path, or
// `cargo build` under engine/) and skip without one. The contract job runs
// them with `go test ./internal/agent/ -run EngineContract`.

func builtEngine(t *testing.T) string {
	t.Helper()
	if p := os.Getenv("DEXAFLOW_ENGINE_CONTRACT_BINARY"); p != "" {
		// The contract job names its build: a missing binary there is a
		// failure, never a skip.
		if _, err := os.Stat(p); err != nil {
			t.Fatalf("DEXAFLOW_ENGINE_CONTRACT_BINARY=%s: %v", p, err)
		}
		return p
	}
	for _, profile := range []string{"debug", "release"} {
		p, err := filepath.Abs(filepath.Join("..", "..", "engine", "target", profile, "dexaflow-engine"))
		if err == nil {
			if _, serr := os.Stat(p); serr == nil {
				return p
			}
		}
	}
	t.Skip("dexaflow-engine is not built")
	return ""
}

func runArgv(t *testing.T, ctx context.Context, argv, env []string) (code int, output string) {
	t.Helper()
	var out bytes.Buffer
	code, err := WithStopGrace(execRunner{waitDelay: time.Second}, 5*time.Second).Run(ctx, argv, env, &out, &out)
	if err != nil {
		t.Fatalf("Run %v: %v (output %q)", argv, err, out.String())
	}
	return code, out.String()
}

func TestBashEngineContractMatchesTodaysPathUnderTheAgentRunner(t *testing.T) {
	engine := builtEngine(t)
	if _, err := exec.LookPath("python3"); err != nil {
		if os.Getenv("DEXAFLOW_ENGINE_CONTRACT_BINARY") != "" {
			t.Fatal("the contract job needs python3 for the runtime path")
		}
		t.Skip("python3 is needed for the runtime path")
	}
	runtimeDir, err := filepath.Abs(filepath.Join("..", "..", "runtime", "python"))
	if err != nil {
		t.Fatal(err)
	}
	env := append(os.Environ(),
		"LEOFLOW_PYTHON=python3", "PYTHONPATH="+runtimeDir,
		"LEOFLOW_DS=2026-03-04", "LEOFLOW_TS=2026-03-04T05:06:07Z",
		"LEOFLOW_RUN_ID=scheduled__2026-03-04T05:06:07+00:00",
		`LEOFLOW_PARAMS={"region":"us east","n":3}`)
	t.Setenv("LEOFLOW_PYTHON", "python3")
	for _, command := range []string{
		"echo out; echo err >&2; exit 0",
		"exit 1",
		"exit 75", // the reschedule code: the agent reads the exit code, not who wrote it
		"exit 99", // the skip code
		"printf 'no newline'",
		// The signal state bash inherits: an ignored SIGPIPE would show in
		// trap -p and turn a pipe writer's death by SIGPIPE (141) into a
		// write error (1).
		"trap -p",
		"yes | head -1 >/dev/null; echo ${PIPESTATUS[0]}",
		"echo {{ ds }} {{ params.region }} {{ params.n }}; exit 4",
		"echo {{ ts_nodash }} {{ run_id }}\n",
		"echo {{ ds | upper }}",                // falls back to the runtime
		"echo {% if params.n %}yes{% endif %}", // falls back to the runtime
		"echo {{ nope.attr }}",                 // the runtime refuses it, through the fallback too
	} {
		today, err := BuildCommand("bash", command, "")
		if err != nil {
			t.Fatal(err)
		}
		wantCode, wantOut := runArgv(t, context.Background(), today, env)
		gotCode, gotOut := runArgv(t, context.Background(), bashViaEngine(engine, command, today), env)
		if gotCode != wantCode {
			t.Errorf("%q: exit %d through the engine, %d today", command, gotCode, wantCode)
		}
		if gotOut != wantOut && gotOut != fallbackNotice(command)+wantOut {
			t.Errorf("%q: output through the engine\n%q\ntoday\n%q", command, gotOut, wantOut)
		}
	}
}

// fallbackNotice is the line the engine adds before handing a template it
// does not render to the runtime; the runtime's own output follows unchanged.
func fallbackNotice(command string) string {
	switch command {
	case "echo {{ ds | upper }}":
		return "[dexaflow] the template runs on the Python runtime: the expression {{ ds | upper }}\n"
	case "echo {% if params.n %}yes{% endif %}":
		return "[dexaflow] the template runs on the Python runtime: a {% %} statement\n"
	case "echo {{ nope.attr }}":
		return "[dexaflow] the template runs on the Python runtime: the name nope\n"
	}
	return ""
}

func TestBashEngineContractGetsSIGTERMAndItsGraceLikeToday(t *testing.T) {
	engine := builtEngine(t)
	dir := t.TempDir()
	ready, termed := filepath.Join(dir, "ready"), filepath.Join(dir, "termed")
	script := "trap 'touch " + termed + "; exit 3' TERM; touch " + ready + "; while :; do sleep 0.05; done"
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		for i := 0; i < 500; i++ {
			if _, err := os.Stat(ready); err == nil {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		cancel()
	}()
	begin := time.Now()
	code, out := runArgv(t, ctx, []string{engine, "bash", script}, nil)
	if _, err := os.Stat(termed); err != nil {
		t.Fatalf("the task never saw SIGTERM through the engine (exit %d, output %q)", code, out)
	}
	if took := time.Since(begin); took > 4*time.Second {
		t.Errorf("a task that exits on SIGTERM must not wait out the grace, took %v", took)
	}
}

// contractRun is what a task run leaves for the agent to report: its final
// state, its return value and its log lines, without the engine's own
// notices.
type contractRun struct {
	state  agentv1.TaskState
	value  string
	pushed bool
	lines  []string
}

func runTaskSpec(t *testing.T, spec *agentv1.TaskSpec, dir string, env []string) contractRun {
	t.Helper()
	client := &fakeClient{spec: spec}
	sink := &recordingSink{}
	r := newRunner(client, &fakeCmd{}, sink)
	r.Cmd = RunInDir(NewExecRunner(), dir)
	r.ReturnPath = filepath.Join(t.TempDir(), "rv.json")
	r.Env = env
	_ = r.Run(context.Background()) //nolint:errcheck // a failed task is a result to compare
	value, pushed := pushedReturnValue(t, client)
	return contractRun{finalState(client), value, pushed, contractLines(sink.lines)}
}

// contractLines keeps what the task itself logged. The command line and the
// durations differ by construction, the engine names its fallback, and the
// Python runtime logs a failure before bash as a lifecycle line plus a
// structured error record where the engine, like the agent's plain path,
// writes Airflow's message alone.
func contractLines(lines []string) []string {
	out := make([]string, 0, len(lines))
	for _, l := range lines {
		switch {
		case strings.HasPrefix(l, "running: "),
			strings.HasPrefix(l, "[dexaflow] the template runs on the Python runtime"),
			strings.HasPrefix(l, "\x1e"):
			continue
		case strings.HasPrefix(l, "✓ ") || strings.HasPrefix(l, "✗ "):
			if i := strings.LastIndex(l, " in "); i > 0 {
				l = l[:i]
			}
		}
		out = append(out, strings.TrimPrefix(l, "[dexaflow] "))
	}
	return out
}

// BashOperator's env, append_env and cwd (#3047) through the engine give the
// task the same environment, directory, failure and return value as the
// agent's own path and the Python runtime's.
func TestBashEngineContractAppliesEnvAndCwdLikeToday(t *testing.T) {
	engine := builtEngine(t)
	root := t.TempDir()
	for _, d := range []string{"data", "2026-03-04"} {
		if err := os.Mkdir(filepath.Join(root, d), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	file := filepath.Join(root, "f")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	base := []string{"PATH=" + os.Getenv("PATH"), "KEPT=k", "AIRFLOW_CTX_DAG_ID=g"}
	_, pyErr := exec.LookPath("python3")
	runtimeDir, err := filepath.Abs(filepath.Join("..", "..", "runtime", "python"))
	if err != nil {
		t.Fatal(err)
	}
	if pyErr == nil {
		base = append(base, "PYTHONPATH="+runtimeDir)
		t.Setenv("LEOFLOW_PYTHON", "python3")
	}
	show := `echo "pwd=$(pwd) A=${A-unset} KEPT=${KEPT-unset} ctx=$AIRFLOW_CTX_DAG_ID"`
	cases := []struct {
		name   string
		bash   *agentv1.BashSpec
		python bool
	}{
		{name: "env", bash: &agentv1.BashSpec{HasEnv: true, Env: map[string]string{"A": "a b", "AIRFLOW_CTX_DAG_ID": "mine"}}},
		{name: "empty env", bash: &agentv1.BashSpec{HasEnv: true}},
		{name: "append env", bash: &agentv1.BashSpec{HasEnv: true, AppendEnv: true, Env: map[string]string{"A": "1", "KEPT": "new"}}},
		{name: "absolute cwd", bash: &agentv1.BashSpec{Cwd: filepath.Join(root, "data")}},
		{name: "relative cwd", bash: &agentv1.BashSpec{Cwd: "data"}},
		{name: "missing cwd", bash: &agentv1.BashSpec{Cwd: filepath.Join(root, "nope")}},
		{name: "cwd is a file", bash: &agentv1.BashSpec{Cwd: file}},
		{name: "env and cwd", bash: &agentv1.BashSpec{HasEnv: true, Env: map[string]string{"A": "x"}, Cwd: "data"}},
		{name: "templated env", python: true, bash: &agentv1.BashSpec{HasEnv: true, Env: map[string]string{"A": "{{ ds }}"}}},
		{name: "templated cwd", python: true, bash: &agentv1.BashSpec{Cwd: "{{ ds }}"}},
		{name: "templated missing cwd", python: true, bash: &agentv1.BashSpec{Cwd: "{{ ds_nodash }}"}},
		{name: "env the engine leaves to the runtime", python: true, bash: &agentv1.BashSpec{HasEnv: true, Env: map[string]string{"A": "{{ ds | upper }}"}}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if c.python && pyErr != nil {
				if os.Getenv("DEXAFLOW_ENGINE_CONTRACT_BINARY") != "" {
					t.Fatal("the contract job needs python3 for the runtime path")
				}
				t.Skip("python3 is needed for the runtime path")
			}
			spec := func() *agentv1.TaskSpec {
				return &agentv1.TaskSpec{Operator: "bash", Entrypoint: show, Bash: c.bash, LogicalDate: "2026-03-04T05:06:07Z"}
			}
			today := runTaskSpec(t, spec(), root, base)
			via := runTaskSpec(t, spec(), root, append(slices.Clone(base), engineBashEnv+"=1", engineBinaryEnv+"="+engine))
			if today.state != via.state || today.value != via.value || today.pushed != via.pushed {
				t.Errorf("through the engine %+v, today %+v", via, today)
			}
			if !slices.Equal(today.lines, via.lines) {
				t.Errorf("log through the engine\n%q\ntoday\n%q", via.lines, today.lines)
			}
		})
	}
}
