package cli

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/spf13/cobra"
)

// TestDeployFollowNeedsTrigger: deploy is independent of runs, so --follow
// does not start a run by itself.
func TestDeployFollowNeedsTrigger(t *testing.T) {
	_, _, err := run(t, "deploy", t.TempDir(), "--follow", "--server", "http://127.0.0.1:1", "--token", "x", "--yes")
	if err == nil || !strings.Contains(err.Error(), "--follow needs --trigger") {
		t.Fatalf("err = %v, want --follow to require --trigger", err)
	}
}

// TestDeployFollowRefusesAll: one exit code follows one run.
func TestDeployFollowRefusesAll(t *testing.T) {
	_, _, err := run(t, "deploy", "--all", "--trigger", "--follow", "--server", "http://127.0.0.1:1", "--token", "x", "--yes")
	if err == nil || !strings.Contains(err.Error(), "--follow follows one run") {
		t.Fatalf("err = %v, want --follow refused with --all", err)
	}
}

// TestBareDeployAtTheWorkspaceRootRefusesFollow (#2821): a bare deploy at a
// workspace root deploys every DAG, so --follow is refused there as it is
// with an explicit --all, before any DAG is deployed.
func TestBareDeployAtTheWorkspaceRootRefusesFollow(t *testing.T) {
	isolateCLIEnv(t)
	root := plainWorkspace(t)
	t.Chdir(root)
	out, _, err := run(t, "deploy", "--config", emptyConfig(t), "--server", "http://127.0.0.1:1", "--token", "x", "--yes", "--trigger", "--follow")
	if err == nil || !strings.Contains(err.Error(), "--follow follows one run") {
		t.Errorf("err = %v, want --follow refused at the workspace root", err)
	}
	if strings.Contains(out, "deploying orders") {
		t.Errorf("the refusal must come before any deploy:\n%s", out)
	}
}

// TestDeployAllKeepsTheExitCodeOfAFailure (#2821): deploy --all folds its
// failures into one error that still carries a failure's exit code.
func TestDeployAllKeepsTheExitCodeOfAFailure(t *testing.T) {
	coded := &exitCodeError{code: exitRunFailed, err: errors.New("run failed")}
	err := deployAllFailed([]deployFailure{
		{dagID: "a", err: errors.New("plain")},
		{dagID: "b", err: fmt.Errorf("deploying b: %w", coded)},
	}, 3)
	if got := exitCodeOf(err); got != exitRunFailed {
		t.Errorf("exit code = %d, want %d (err %v)", got, exitRunFailed, err)
	}
	if want := "2 of 3 deploys failed: a, b"; err.Error() != want {
		t.Errorf("message = %q, want %q", err.Error(), want)
	}
	if got := exitCodeOf(deployAllFailed([]deployFailure{{dagID: "a", err: errors.New("plain")}}, 1)); got != 1 {
		t.Errorf("an uncoded failure exits %d, want 1", got)
	}
}

// TestDeployTriggerFollowExitsWithTheRunResult drives `deploy --trigger
// --follow` through the real command on the already-deployed path (no build):
// it triggers, follows the run it started, and exits with the run-failed code.
func TestDeployTriggerFollowExitsWithTheRunResult(t *testing.T) {
	d := fastFollow(t)
	dir, builder, _ := deployFixture(t)
	label := labelOf(t, dir)
	deploys := &deployServer{current: label, registered: []string{label}}
	runs := &fakeRunServer{steps: []runStep{
		{state: "failed", tis: []fakeTI{{task: "extract", state: "failed", try: 1}}},
	}, logs: map[string]string{"extract/1": "boom\n"}}
	mux := http.NewServeMux()
	mux.Handle("/api/v2/dags/etl/details", deploys)
	mux.Handle("/api/v2/dags/etl/dagVersions", deploys)
	mux.Handle("/api/v2/dags/etl/versions", deploys)
	mux.Handle("/api/v2/dags/etl/versions/dry_run", deploys)
	mux.Handle("/", runs)
	srv := httptest.NewServer(mux)
	defer srv.Close()

	out, _, err := runDeps(t, d, "deploy", dir, "--server", srv.URL, "--token", "x", "--yes", "--builder", builder, "--trigger", "--follow")
	if err == nil {
		t.Fatalf("a failed run must fail deploy --follow:\n%s", out)
	}
	if got := exitCodeOf(err); got != exitRunFailed {
		t.Errorf("exit code = %d (err %v), want %d", got, err, exitRunFailed)
	}
	if !strings.Contains(err.Error(), "failed task: extract") || !strings.Contains(out, "| boom") {
		t.Errorf("err %q / output %q should name extract and show its logs", err, out)
	}
}

// pausedDeployServer serves a DAG that is already current at its content
// label, so `deploy --trigger` skips the build and only triggers, and runs that
// answers whether the DAG is paused.
func pausedDeployServer(t *testing.T, dir string, runs *fakeRunServer) *httptest.Server {
	t.Helper()
	label := labelOf(t, dir)
	deploys := &deployServer{current: label, registered: []string{label}}
	mux := http.NewServeMux()
	mux.Handle("/api/v2/dags/etl/details", deploys)
	mux.Handle("/api/v2/dags/etl/dagVersions", deploys)
	mux.Handle("/api/v2/dags/etl/versions", deploys)
	mux.Handle("/api/v2/dags/etl/versions/dry_run", deploys)
	mux.Handle("/", runs)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

// TestDeployTriggerSaysAPausedRunWaits: `deploy --trigger` without --follow
// says once that the run of a paused DAG waits until the unpause, and names
// the command; with --follow and --timeout the follower says it, and only
// once too. With --follow and no --timeout off a terminal (CI) it refuses
// before triggering, because the follow would wait for a run that never
// starts (#2825).
func TestDeployTriggerSaysAPausedRunWaits(t *testing.T) {
	d := fastFollow(t)
	for _, extra := range [][]string{nil, {"--follow", "--timeout", "1h"}, {"--follow"}} {
		dir, builder, _ := deployFixture(t)
		runs := &fakeRunServer{paused: true, steps: successSteps()}
		srv := pausedDeployServer(t, dir, runs)
		args := append([]string{"deploy", dir, "--server", srv.URL, "--token", "x", "--yes", "--builder", builder, "--trigger"}, extra...)

		out, _, err := runDeps(t, d, args...)
		if len(extra) == 1 {
			if err == nil || !strings.Contains(err.Error(), "--active") || !strings.Contains(err.Error(), "--timeout") {
				t.Fatalf("deploy --trigger --follow on a paused DAG off a terminal: err = %v, want a refusal naming --active and --timeout\n%s", err, out)
			}
			if runs.triggers != 0 {
				t.Errorf("the refusal must come before the trigger; %d run(s) triggered", runs.triggers)
			}
			continue
		}
		if err != nil {
			t.Fatalf("deploy --trigger %v: %v\n%s", extra, err, out)
		}
		if n := strings.Count(out, "etl is paused: this run waits in queued until you unpause it: dexaflow admin dags unpause etl"); n != 1 {
			t.Errorf("%v: the paused note printed %d time(s), want once:\n%s", extra, n, out)
		}
	}
}

// TestDeployTriggerSaysNothingForAnActiveDAG: no pause note when the DAG is
// unpaused.
func TestDeployTriggerSaysNothingForAnActiveDAG(t *testing.T) {
	dir, builder, _ := deployFixture(t)
	srv := pausedDeployServer(t, dir, &fakeRunServer{steps: successSteps()})

	out, _, err := run(t, "deploy", dir, "--server", srv.URL, "--token", "x", "--yes", "--builder", builder, "--trigger")
	if err != nil {
		t.Fatalf("deploy --trigger: %v\n%s", err, out)
	}
	if strings.Contains(out, "is paused") {
		t.Errorf("an active DAG gets no pause note:\n%s", out)
	}
}

// Ctrl-C during deploy --all stops the loop: the projects not started yet
// are listed as not started instead of each failing with context canceled
// (#2830).
func TestDeployAllStopsWhenInterrupted(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	cmd := &cobra.Command{}
	cmd.SetContext(ctx)
	var out, errOut strings.Builder
	cmd.SetOut(&out)
	cmd.SetErr(&errOut)
	projects := []Project{{DagID: "a", Path: t.TempDir()}, {DagID: "b", Path: t.TempDir()}}
	failed := deployProjects(cmd, projects, deployOptions{})
	if len(failed) != 2 {
		t.Fatalf("failures %v, want both projects", failed)
	}
	for _, f := range failed {
		if !errors.Is(f.err, context.Canceled) || !strings.Contains(f.err.Error(), "not started") {
			t.Errorf("%s: err = %v, want not started, wrapping context.Canceled", f.dagID, f.err)
		}
	}
	if strings.Contains(out.String(), "==> deploying") {
		t.Errorf("an interrupted deploy --all still started a project:\n%s", out.String())
	}
	if !strings.Contains(errOut.String(), "interrupted") {
		t.Errorf("stderr does not say the deploy was interrupted:\n%s", errOut.String())
	}
}
