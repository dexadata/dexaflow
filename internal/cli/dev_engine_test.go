package cli

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/spf13/cobra"
)

// The engine switch is the server's own experimental.engine, read under both
// prefixes; anything ParseBool refuses stops the boot instead of guessing.
func TestLiteEngineEnabled(t *testing.T) {
	cases := []struct {
		dexa, leo string
		want      bool
		wantErr   bool
	}{
		{"", "", false, false},
		{"true", "", true, false},
		{"1", "", true, false},
		{"false", "", false, false},
		{"", "true", true, false},
		{"false", "true", false, false},
		{"yes", "", false, true},
	}
	for _, c := range cases {
		t.Setenv("DEXAFLOW_EXPERIMENTAL_ENGINE", c.dexa)
		t.Setenv("LEOFLOW_EXPERIMENTAL_ENGINE", c.leo)
		got, err := liteEngineEnabled()
		if got != c.want || (err != nil) != c.wantErr {
			t.Errorf("DEXAFLOW=%q LEOFLOW=%q: got %v, %v; want %v, error %v", c.dexa, c.leo, got, err, c.want, c.wantErr)
		}
		if err != nil && !strings.Contains(err.Error(), "DEXAFLOW_EXPERIMENTAL_ENGINE") {
			t.Errorf("error %q does not name the variable", err)
		}
	}
}

// With the engine on, auto runs tasks as subprocesses (the engine runs on
// the host; no task image carries it yet) and says why; k8s is refused,
// naming the way out. With it off nothing changes.
func TestEngineExecutor(t *testing.T) {
	cases := []struct {
		mode    string
		enabled bool
		want    string
		note    bool
		wantErr bool
	}{
		{"auto", false, "auto", false, false},
		{"k8s", false, "k8s", false, false},
		{"subprocess", false, "subprocess", false, false},
		{"auto", true, "subprocess", true, false},
		{"subprocess", true, "subprocess", false, false},
		{"k8s", true, "", false, true},
	}
	for _, c := range cases {
		got, note, err := engineExecutor(c.mode, c.enabled)
		if got != c.want || (note != "") != c.note || (err != nil) != c.wantErr {
			t.Errorf("engineExecutor(%q, %v) = %q, %q, %v", c.mode, c.enabled, got, note, err)
		}
		if err != nil && !strings.Contains(err.Error(), "--executor subprocess") {
			t.Errorf("error %q does not name --executor subprocess", err)
		}
		if note != "" && !strings.Contains(note, "subprocess") {
			t.Errorf("note %q does not name the subprocess executor", note)
		}
	}
}

// writeEngineStub writes a script that answers --version like the engine.
func writeEngineStub(t *testing.T, dir, name, version string) string {
	t.Helper()
	path := filepath.Join(dir, name)
	body := "#!/bin/sh\n[ \"$1\" = --version ] && echo \"dexaflow-engine " + version + "\" && exit 0\nexit 2\n"
	if err := os.WriteFile(path, []byte(body), 0o755); err != nil { //nolint:gosec // a test executable
		t.Fatal(err)
	}
	return path
}

// The engine is found the way the other binaries are, after the flag and
// DEXAFLOW_ENGINE_BINARY, and always as an absolute path: the agent runs
// with another working directory.
func TestResolveEngineBin(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("DEXAFLOW_ENGINE_BINARY", "")
	t.Setenv("LEOFLOW_ENGINE_BINARY", "")
	pathDir := t.TempDir()
	t.Setenv("PATH", pathDir)
	t.Chdir(t.TempDir())

	if _, err := resolveEngineBin(""); err == nil || !strings.Contains(err.Error(), "dexaflow-engine") ||
		!strings.Contains(err.Error(), "--engine-bin") {
		t.Fatalf("nothing installed: err = %v, want one naming dexaflow-engine and --engine-bin", err)
	}

	onPath := writeEngineStub(t, pathDir, "dexaflow-engine", "v1")
	if got, err := resolveEngineBin(""); err != nil || got != onPath {
		t.Errorf("on PATH: got %q, %v; want %q", got, err, onPath)
	}

	installed := filepath.Join(home, ".dexaflow", "bin")
	if err := os.MkdirAll(installed, 0o750); err != nil {
		t.Fatal(err)
	}
	inHome := writeEngineStub(t, installed, "dexaflow-engine", "v1")
	if got, err := resolveEngineBin(""); err != nil || got != inHome {
		t.Errorf("installed: got %q, %v; want the installer's %q before PATH", got, err, inHome)
	}

	envBin := writeEngineStub(t, t.TempDir(), "engine-from-env", "v1")
	t.Setenv("DEXAFLOW_ENGINE_BINARY", envBin)
	if got, err := resolveEngineBin(""); err != nil || got != envBin {
		t.Errorf("DEXAFLOW_ENGINE_BINARY: got %q, %v; want %q", got, err, envBin)
	}

	flagDir := t.TempDir()
	writeEngineStub(t, flagDir, "mine", "v1")
	t.Chdir(flagDir)
	got, err := resolveEngineBin("mine")
	if err != nil || got != filepath.Join(flagDir, "mine") {
		t.Errorf("--engine-bin relative: got %q, %v; want it made absolute", got, err)
	}

	if _, err := resolveEngineBin(filepath.Join(flagDir, "missing")); err == nil {
		t.Error("--engine-bin naming nothing: no error")
	}
	notExec := filepath.Join(flagDir, "plain")
	if err := os.WriteFile(notExec, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := resolveEngineBin(notExec); err == nil || !strings.Contains(err.Error(), "not an executable") {
		t.Errorf("--engine-bin naming a plain file: err = %v", err)
	}
}

// engineVersion reads the second field of `dexaflow-engine --version`, and
// is empty for a binary that does not answer.
func TestEngineVersion(t *testing.T) {
	dir := t.TempDir()
	if got := engineVersion(context.Background(), writeEngineStub(t, dir, "e", "v0.6.5")); got != "v0.6.5" {
		t.Errorf("engineVersion = %q, want v0.6.5", got)
	}
	broken := filepath.Join(dir, "broken")
	if err := os.WriteFile(broken, []byte("#!/bin/sh\nexit 1\n"), 0o755); err != nil { //nolint:gosec // a test executable
		t.Fatal(err)
	}
	if got := engineVersion(context.Background(), broken); got != "" {
		t.Errorf("engineVersion of a failing binary = %q, want empty", got)
	}
}

// The control plane gets the switch, the binary and the limit; the agent it
// starts inherits them.
func TestLiteEngineEnv(t *testing.T) {
	env := liteEngineEnv("/opt/bin/dexaflow-engine", 3)
	want := []string{
		"DEXAFLOW_EXPERIMENTAL_ENGINE=true",
		"DEXAFLOW_ENGINE_BINARY=/opt/bin/dexaflow-engine",
		"DEXAFLOW_ENGINE_MAX_CONNECTIONS=3",
	}
	if strings.Join(env, "\n") != strings.Join(want, "\n") {
		t.Errorf("liteEngineEnv = %v, want %v", env, want)
	}
}

// A limit outside what the agent accepts stops the boot, before a task
// would fail on it.
func TestCheckEngineMaxConnections(t *testing.T) {
	for _, n := range []int{1, 2, 1024} {
		if err := checkEngineMaxConnections(n); err != nil {
			t.Errorf("%d: %v", n, err)
		}
	}
	for _, n := range []int{0, -1, 1025} {
		if err := checkEngineMaxConnections(n); err == nil || !strings.Contains(err.Error(), "--engine-max-connections") {
			t.Errorf("%d: err = %v, want one naming the flag", n, err)
		}
	}
}

// engineCmd is a command whose output prepareLiteEngine writes to.
func engineCmd() (cmd *cobra.Command, out, errOut *bytes.Buffer) {
	cmd, out, errOut = &cobra.Command{}, &bytes.Buffer{}, &bytes.Buffer{}
	cmd.SetOut(out)
	cmd.SetErr(errOut)
	return cmd, out, errOut
}

// The wiring of `dexaflow local` with the engine on: auto becomes
// subprocess, the binary on PATH is reported with its version and limit, and
// the control plane gets the switch, the absolute path and the limit.
func TestPrepareLiteEngineOn(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("DEXAFLOW_ENGINE_BINARY", "")
	t.Setenv("LEOFLOW_ENGINE_BINARY", "")
	pathDir := t.TempDir()
	t.Setenv("PATH", pathDir)
	t.Chdir(t.TempDir())
	bin := writeEngineStub(t, pathDir, "dexaflow-engine", "v9.9.9")
	t.Setenv("DEXAFLOW_EXPERIMENTAL_ENGINE", "true")

	cmd, out, errOut := engineCmd()
	o := devOptions{executor: "auto", engineMaxConnections: 2}
	env, err := prepareLiteEngine(context.Background(), cmd, &o)
	if err != nil {
		t.Fatalf("prepareLiteEngine: %v", err)
	}
	if o.executor != "subprocess" {
		t.Errorf("executor = %q, want subprocess", o.executor)
	}
	if !strings.Contains(out.String(), "subprocess executor") || !strings.Contains(out.String(), "every task") ||
		!strings.Contains(out.String(), "unsandboxed") {
		t.Errorf("stdout %q does not say that every task, Python included, now runs unsandboxed", out.String())
	}
	if got := errOut.String(); !strings.Contains(got, bin) || !strings.Contains(got, "v9.9.9") ||
		!strings.Contains(got, "at most 2 connections") {
		t.Errorf("stderr %q does not report the binary, its version and the limit", got)
	}
	if strings.Join(env, " ") != strings.Join(liteEngineEnv(bin, 2), " ") {
		t.Errorf("env = %v, want %v", env, liteEngineEnv(bin, 2))
	}
}

// With the engine off, nothing changes and an --engine-bin is called out as
// ignored; with it on, k8s, a bad limit and a missing binary stop the boot.
func TestPrepareLiteEngineOffAndRefusals(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("DEXAFLOW_ENGINE_BINARY", "")
	t.Setenv("LEOFLOW_ENGINE_BINARY", "")
	t.Setenv("LEOFLOW_EXPERIMENTAL_ENGINE", "")
	t.Setenv("PATH", t.TempDir())
	t.Chdir(t.TempDir())

	t.Setenv("DEXAFLOW_EXPERIMENTAL_ENGINE", "")
	cmd, out, _ := engineCmd()
	o := devOptions{executor: "auto", engineBin: "/x/dexaflow-engine", engineMaxConnections: 0}
	env, err := prepareLiteEngine(context.Background(), cmd, &o)
	if err != nil || env != nil || o.executor != "auto" {
		t.Errorf("engine off: env %v, err %v, executor %q; want nothing changed", env, err, o.executor)
	}
	if !strings.Contains(out.String(), "--engine-bin is ignored") {
		t.Errorf("engine off with --engine-bin: stdout %q", out.String())
	}
	cmd, out, _ = engineCmd()
	o = devOptions{executor: "auto"}
	if _, err := prepareLiteEngine(context.Background(), cmd, &o); err != nil || out.Len() != 0 {
		t.Errorf("engine off: err %v, stdout %q; want silence", err, out.String())
	}

	t.Setenv("DEXAFLOW_EXPERIMENTAL_ENGINE", "true")
	for name, o := range map[string]devOptions{
		"k8s":       {executor: "k8s", engineMaxConnections: 2},
		"limit":     {executor: "subprocess", engineMaxConnections: 0},
		"no binary": {executor: "subprocess", engineMaxConnections: 2},
	} {
		c, _, _ := engineCmd()
		if env, err := prepareLiteEngine(context.Background(), c, &o); err == nil {
			t.Errorf("%s: env %v, want an error", name, env)
		}
	}
	silent := filepath.Join(t.TempDir(), "silent-engine")
	if err := os.WriteFile(silent, []byte("#!/bin/sh\nexit 1\n"), 0o755); err != nil { //nolint:gosec // a test executable
		t.Fatal(err)
	}
	cmd, _, _ = engineCmd()
	o = devOptions{executor: "subprocess", engineBin: silent, engineMaxConnections: 2}
	if _, err := prepareLiteEngine(context.Background(), cmd, &o); err == nil || !strings.Contains(err.Error(), "did not report its version") {
		t.Errorf("an engine that does not answer --version: err = %v", err)
	}
	t.Setenv("DEXAFLOW_EXPERIMENTAL_ENGINE", "maybe")
	cmd, _, _ = engineCmd()
	o = devOptions{executor: "auto", engineMaxConnections: 2}
	if _, err := prepareLiteEngine(context.Background(), cmd, &o); err == nil {
		t.Error("an unreadable switch: no error")
	}
}

// The engine ships with this CLI, so a release engine of another version is
// refused with the fix: an older one may not honor what this CLI's agent
// writes. An engine that does not answer is refused too. A local build
// ("dev") of either side cannot be compared and only gets a warning.
func TestCheckEngineVersion(t *testing.T) {
	for _, c := range []struct {
		got, mine string
		refuse    bool
		warn      bool
	}{
		{"v0.6.4", "v0.6.5", true, false},
		{"v0.6.5", "v0.6.5", false, false},
		{"", "v0.6.5", true, false},
		{"dev", "v0.6.5", false, true},
		{"v0.6.4", "dev", false, true},
		{"v0.6.4", "", false, true},
		{"dev", "dev", false, false},
	} {
		cmd, _, errOut := engineCmd()
		err := checkEngineVersion(cmd, "/bin/e", c.got, c.mine, 2)
		if (err != nil) != c.refuse {
			t.Errorf("engine %q, CLI %q: err = %v, want refusal %v", c.got, c.mine, err, c.refuse)
		}
		if err != nil && !strings.Contains(err.Error(), "--engine-bin") {
			t.Errorf("engine %q, CLI %q: error %q does not name the fix", c.got, c.mine, err)
		}
		if strings.Contains(errOut.String(), "WARNING") != c.warn {
			t.Errorf("engine %q, CLI %q: stderr %q, want warning %v", c.got, c.mine, errOut.String(), c.warn)
		}
		if err == nil && !strings.Contains(errOut.String(), "/bin/e") {
			t.Errorf("engine %q, CLI %q: the binary is not reported: %q", c.got, c.mine, errOut.String())
		}
	}
}
