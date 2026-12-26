package executor

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/agent"
	"github.com/dexadata/dexaflow/internal/domain"
)

// A Lite task runs the same agent as a task pod. What the pod gets from its
// image and its spec, the subprocess executor gives the Lite agent, so a DAG
// that runs locally runs the same way in the cluster.

// TestSubprocessExecuteSetsPythonPathToTheWorkDir: the generated image sets
// PYTHONPATH to the directory holding dag.py, so a child process of the task
// (a BashOperator running `python scripts/x.py`, a subprocess call) imports the
// project's modules. A Lite child process must import them too, and keep what
// the host's PYTHONPATH already held after them.
func TestSubprocessExecuteSetsPythonPathToTheWorkDir(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("bash agent stub is POSIX-only")
	}
	t.Setenv("PYTHONPATH", "/host/extra")
	out := filepath.Join(t.TempDir(), "pp.txt")
	e := NewSubprocessExecutor(writeScript(t, `printf '%s\n%s\n' "$PWD" "$PYTHONPATH" > `+out+`.part && mv `+out+`.part `+out), discardLogger())
	if _, err := e.Execute(context.Background(), Request{TaskID: "t", TaskInstanceID: "ti", Source: "X = 1\n"}); err != nil {
		t.Fatalf("execute: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(string(waitForFile(t, out))), "\n")
	if len(lines) != 2 {
		t.Fatalf("agent wrote %q, want its cwd and PYTHONPATH", lines)
	}
	cwd, pp := lines[0], strings.Split(lines[1], string(os.PathListSeparator))
	if filepath.Base(pp[0]) != filepath.Base(cwd) {
		t.Errorf("PYTHONPATH = %q, want the task's work dir %q first", lines[1], cwd)
	}
	if len(pp) != 2 || pp[1] != "/host/extra" {
		t.Errorf("PYTHONPATH = %q, want the host's entry kept after the work dir", lines[1])
	}
}

func TestPythonPathEnv(t *testing.T) {
	for _, tc := range []struct{ dir, inherited, want string }{
		{"/w", "", "PYTHONPATH=/w"},
		{"/w", "/a" + string(os.PathListSeparator) + "/b", "PYTHONPATH=/w" + string(os.PathListSeparator) + "/a" + string(os.PathListSeparator) + "/b"},
		{"", "/a", ""},
	} {
		got := pythonPathEnv(tc.dir, tc.inherited)
		if (tc.want == "" && got != nil) || (tc.want != "" && (len(got) != 1 || got[0] != tc.want)) {
			t.Errorf("pythonPathEnv(%q, %q) = %q, want %q", tc.dir, tc.inherited, got, tc.want)
		}
	}
}

// TestSubprocessExecutePassesTheStopGrace: a DAG that declares its pod's
// termination grace gives its task that grace less the agent's reserve
// between SIGTERM and SIGKILL (#2854). A Lite task must get the same stop
// grace, so on_kill has the time locally it has in the cluster.
func TestSubprocessExecutePassesTheStopGrace(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("bash agent stub is POSIX-only")
	}
	dir := t.TempDir()
	e := NewSubprocessExecutor(writeScript(t, `echo "grace=${DEXAFLOW_TASK_STOP_GRACE_SECONDS:-unset}" > grace.txt`), discardLogger())
	e.SetWorkDir(dir)
	g := int64(50)
	if _, err := e.Execute(context.Background(), Request{TaskID: "t", Execution: domain.Execution{TerminationGracePeriodSeconds: &g}}); err != nil {
		t.Fatalf("execute: %v", err)
	}
	if got := strings.TrimSpace(string(waitForFile(t, filepath.Join(dir, "grace.txt")))); got != "grace=30" {
		t.Errorf("agent saw %s, want grace=30 (50 s declared less the 20 s reserve, as on a pod)", got)
	}
}

// TestStopGraceMatchesThePod: the Lite value and the pod's come from one
// computation.
func TestStopGraceMatchesThePod(t *testing.T) {
	if stopGraceEnvName != agent.TaskStopGraceEnv {
		t.Fatalf("the executor sets %s, the agent reads %s", stopGraceEnvName, agent.TaskStopGraceEnv)
	}
	for _, g := range []*int64{nil, ptr(int64(0)), ptr(int64(15)), ptr(int64(30)), ptr(int64(3600))} {
		req := Request{Execution: domain.Execution{TerminationGracePeriodSeconds: g}}
		pod := stopGraceEnv(req)
		lite := subprocessStopGraceEnv(req)
		if len(pod) != len(lite) {
			t.Fatalf("grace %v: pod %v, lite %v", g, pod, lite)
		}
		for i := range pod {
			if lite[i] != pod[i].Name+"="+pod[i].Value {
				t.Errorf("grace %v: lite %q, pod %s=%s", g, lite[i], pod[i].Name, pod[i].Value)
			}
		}
	}
}

// TestAgentEnvCarriesTheSecretsBackend: the operator's external secrets
// backend reaches the Lite agent as it reaches a task pod (ADR 0060), whether
// the server read it from the environment or from its config file.
func TestAgentEnvCarriesTheSecretsBackend(t *testing.T) {
	env := agentEnv(Request{SecretsBackend: "a.B", SecretsBackendKwargs: `{"variables_prefix":"v"}`})
	want := map[string]bool{
		"LEOFLOW_SECRETS_BACKEND=a.B":                             true,
		`LEOFLOW_SECRETS_BACKEND_KWARGS={"variables_prefix":"v"}`: true,
	}
	for _, kv := range env {
		delete(want, kv)
	}
	if len(want) != 0 {
		t.Errorf("missing %v in %v", want, env)
	}
	for _, kv := range agentEnv(Request{}) {
		if strings.HasPrefix(kv, "LEOFLOW_SECRETS_BACKEND") {
			t.Errorf("no backend configured, yet the agent got %s", kv)
		}
	}
}

// TestSubprocessExecuteGivesTheRunAStagingDir: a DAG with staging enabled gets
// one directory per run, the same for every task of the run and for a retry,
// named to its tasks as DEXAFLOW_STAGING_DIR, where a pod mounts the run's
// staging volume (ADR 0022). Locally, a task reading the variable used to
// find it unset.
func TestSubprocessExecuteGivesTheRunAStagingDir(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("bash agent stub is POSIX-only")
	}
	root := t.TempDir()
	store := &fakeStagingStore{}
	run := func(task, file string) string {
		dir := t.TempDir()
		e := NewSubprocessExecutor(writeScript(t, `echo "$LEOFLOW_STAGING_DIR" > `+file+`.part && echo data > "$LEOFLOW_STAGING_DIR/`+task+`" && mv `+file+`.part `+file), discardLogger())
		e.SetWorkDir(dir)
		e.SetStagingRoot(root)
		e.SetStagingStore(store)
		req := Request{TaskID: task, DagID: "d", RunID: "r1", StagingClaim: "leoflow-staging-d-r1", StagingSize: "2Gi"}
		if _, err := e.Execute(context.Background(), req); err != nil {
			t.Fatalf("execute %s: %v", task, err)
		}
		return strings.TrimSpace(string(waitForFile(t, filepath.Join(dir, file))))
	}
	a, b := run("extract", "a.txt"), run("load", "b.txt")
	want := filepath.Join(root, "leoflow-staging-d-r1")
	if a != want || b != want {
		t.Fatalf("tasks saw staging dirs %q and %q, want both %q", a, b, want)
	}
	for _, f := range []string{"extract", "load"} {
		if _, err := os.Stat(filepath.Join(want, f)); err != nil {
			t.Errorf("file %s written by a task is not in the run's staging dir: %v", f, err)
		}
	}
	if fi, err := os.Stat(want); err != nil || fi.Mode().Perm() != 0o700 {
		t.Errorf("staging dir mode = %v (%v), want 0700", fi.Mode().Perm(), err)
	}
	if len(store.active) == 0 || store.active[0].PVCName != "leoflow-staging-d-r1" {
		t.Errorf("staging dir not recorded for GC: %v", store.active)
	}
}

// TestSubprocessExecuteWithoutStagingSetsNoDir: a DAG that does not enable
// staging gets no variable, as a pod gets no mount.
func TestSubprocessExecuteWithoutStagingSetsNoDir(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("bash agent stub is POSIX-only")
	}
	dir := t.TempDir()
	t.Setenv("LEOFLOW_STAGING_DIR", "")
	e := NewSubprocessExecutor(writeScript(t, `echo "dir=${LEOFLOW_STAGING_DIR:-unset}" > s.txt`), discardLogger())
	e.SetWorkDir(dir)
	e.SetStagingRoot(t.TempDir())
	if _, err := e.Execute(context.Background(), Request{TaskID: "t"}); err != nil {
		t.Fatalf("execute: %v", err)
	}
	if got := strings.TrimSpace(string(waitForFile(t, filepath.Join(dir, "s.txt")))); got != "dir=unset" {
		t.Errorf("agent saw %s, want no staging dir", got)
	}
}

// TestGCStagingDirsFollowsTheRunLifecycle: the run's staging dir goes when the
// run succeeds, and a failed run's stays for the TTL so a clear and re-run
// still finds the upstream data, as the PVC GC decides (stagingDeleteDecision).
func TestGCStagingDirsFollowsTheRunLifecycle(t *testing.T) {
	root := t.TempDir()
	now := time.Now()
	old, recent := now.Add(-48*time.Hour), now.Add(-time.Hour)
	vols := []domain.StagingVolumeState{
		{PVCName: "leoflow-staging-d-ok", RunState: string(domain.DagRunStateSuccess), CreatedAt: recent},
		{PVCName: "leoflow-staging-d-failed-recent", RunState: string(domain.DagRunStateFailed), RunEndedAt: &recent, CreatedAt: recent},
		{PVCName: "leoflow-staging-d-failed-old", RunState: string(domain.DagRunStateFailed), RunEndedAt: &old, CreatedAt: old},
		{PVCName: "leoflow-staging-d-running", RunState: string(domain.DagRunStateRunning), CreatedAt: old},
	}
	for _, v := range vols {
		if err := os.MkdirAll(filepath.Join(root, v.PVCName), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	store := &fakeStagingStore{active: vols}
	e := NewSubprocessExecutor("/nonexistent", discardLogger())
	e.SetStagingRoot(root)
	e.SetStagingStore(store)
	if err := e.GCStagingDirs(context.Background(), 24*time.Hour); err != nil {
		t.Fatalf("gc: %v", err)
	}
	for name, gone := range map[string]bool{
		"leoflow-staging-d-ok": true, "leoflow-staging-d-failed-old": true,
		"leoflow-staging-d-failed-recent": false, "leoflow-staging-d-running": false,
	} {
		_, err := os.Stat(filepath.Join(root, name))
		if gone != os.IsNotExist(err) {
			t.Errorf("%s: removed=%v, want %v", name, os.IsNotExist(err), gone)
		}
		if _, marked := store.deleted[name]; marked != gone {
			t.Errorf("%s: marked deleted=%v, want %v", name, marked, gone)
		}
	}
}

// TestGCStagingDirsStaysInsideTheRoot: a recorded name that is not a plain
// directory name is never joined onto the root and removed.
func TestGCStagingDirsStaysInsideTheRoot(t *testing.T) {
	parent := t.TempDir()
	root := filepath.Join(parent, "staging")
	victim := filepath.Join(parent, "victim")
	for _, d := range []string{root, victim} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	store := &fakeStagingStore{active: []domain.StagingVolumeState{
		{PVCName: "../victim", RunState: string(domain.DagRunStateSuccess)},
	}}
	e := NewSubprocessExecutor("/nonexistent", discardLogger())
	e.SetStagingRoot(root)
	e.SetStagingStore(store)
	_ = e.GCStagingDirs(context.Background(), time.Hour) //nolint:errcheck // the refusal is what is checked
	if _, err := os.Stat(victim); err != nil {
		t.Fatalf("GC removed a directory outside its root: %v", err)
	}
}

// TestStagingDirWinsOverTheHostShell: the agent mirrors its environment and
// the DEXAFLOW_ name wins a conflict, so a DEXAFLOW_STAGING_DIR the host shell
// exported must not replace the run's directory.
func TestStagingDirWinsOverTheHostShell(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("bash agent stub is POSIX-only")
	}
	t.Setenv("DEXAFLOW_STAGING_DIR", "/from/the/shell")
	dir, root := t.TempDir(), t.TempDir()
	e := NewSubprocessExecutor(writeScript(t, `echo "$LEOFLOW_STAGING_DIR $DEXAFLOW_STAGING_DIR" > s.txt`), discardLogger())
	e.SetWorkDir(dir)
	e.SetStagingRoot(root)
	if _, err := e.Execute(context.Background(), Request{TaskID: "t", StagingClaim: "leoflow-staging-d-r"}); err != nil {
		t.Fatalf("execute: %v", err)
	}
	want := filepath.Join(root, "leoflow-staging-d-r")
	if got := strings.TrimSpace(string(waitForFile(t, filepath.Join(dir, "s.txt")))); got != want+" "+want {
		t.Errorf("agent saw %q, want the run's dir %q under both names", got, want)
	}
}

// TestStagingRootMustBePrivate: the default root is in the shared temporary
// directory, so a root another user could write to, or a link planted in
// its place, is refused rather than used.
func TestStagingRootMustBePrivate(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX permissions")
	}
	parent := t.TempDir()
	open := filepath.Join(parent, "open")
	if err := os.Mkdir(open, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(open, 0o777); err != nil { //nolint:gosec // the world-writable root under test
		t.Fatal(err)
	}
	link := filepath.Join(parent, "link")
	if err := os.Symlink(t.TempDir(), link); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(parent, "file")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	for name, root := range map[string]string{"world-writable": open, "symlink": link, "file": file} {
		e := NewSubprocessExecutor("/nonexistent", discardLogger())
		e.SetStagingRoot(root)
		if _, err := e.stagingDir(context.Background(), Request{StagingClaim: "leoflow-staging-d-r"}); err == nil {
			t.Errorf("%s root: staging dir created, want a refusal", name)
		}
	}
	e := NewSubprocessExecutor("/nonexistent", discardLogger())
	e.SetStagingRoot(filepath.Join(parent, "fresh"))
	if _, err := e.stagingDir(context.Background(), Request{StagingClaim: "leoflow-staging-d-r"}); err != nil {
		t.Errorf("a fresh root was refused: %v", err)
	}
}
