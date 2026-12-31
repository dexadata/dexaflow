package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/spf13/cobra"
)

// slowServer delays every request by delay and records the most requests it
// had in flight at once, as a control plane behind a slow link does.
type slowServer struct {
	next  http.Handler
	delay time.Duration

	mu       sync.Mutex
	inFlight int
	most     int
}

func (s *slowServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	s.inFlight++
	s.most = max(s.most, s.inFlight)
	s.mu.Unlock()
	time.Sleep(s.delay)
	s.next.ServeHTTP(w, r)
	s.mu.Lock()
	s.inFlight--
	s.mu.Unlock()
}

func (s *slowServer) mostInFlight() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.most
}

// parallelWorkspace writes a workspace with the DAGs ids and returns its
// root and a builder stub. A project whose id ends with "bad" has a
// dexaflow.yaml the deploy refuses.
func parallelWorkspace(t *testing.T, ids ...string) (root, stub string) {
	t.Helper()
	isolateCLIEnv(t)
	root = t.TempDir()
	writeTree(t, filepath.Join(root, workspaceFileName), "targets: {}\n")
	for _, id := range ids {
		p := filepath.Join(root, "dags", id)
		cfg := "dag_id: " + id + "\n"
		if strings.HasSuffix(id, "bad") {
			cfg += "retries: [not, a, number]\n"
		}
		writeTree(t, filepath.Join(p, projectConfigFile), cfg)
		writeTree(t, filepath.Join(p, "dag.py"), "# dag\n")
	}
	bin := t.TempDir()
	t.Setenv("LEOFLOW_PARSER_CMD", recordingParser(t, filepath.Join(bin, "parser.log")))
	stub = stubBuilder(t, bin, filepath.Join(bin, "builder.log"), "")
	t.Chdir(root)
	return root, stub
}

// planResult is what planAll saw: the command's output and error, and the
// most requests the server had in flight at once.
type planResult struct {
	out, errOut string
	err         error
	most        int
}

// planAll runs deploy --all --plan with extra args against a slow fake
// control plane.
func planAll(t *testing.T, stub string, extra ...string) planResult {
	t.Helper()
	fake := &clusterServer{deployServer: &deployServer{status: http.StatusNotFound}, body: clusterBody(missingRegistry(t))}
	slow := &slowServer{next: fake, delay: 20 * time.Millisecond}
	srv := httptest.NewServer(slow)
	t.Cleanup(srv.Close)
	args := append([]string{"deploy", "--all", "--server", srv.URL, "--token", "tok", "--builder", stub, "--plan", "--config", emptyConfig(t)}, extra...)
	out, errOut, err := run(t, args...)
	return planResult{out: out, errOut: errOut, err: err, most: slow.mostInFlight()}
}

// headers returns the ids of the "==> planning <id>" lines of out, in order.
func headers(out string) []string {
	var ids []string
	for _, l := range strings.Split(out, "\n") {
		if rest, ok := strings.CutPrefix(l, "==> planning "); ok {
			ids = append(ids, strings.Fields(rest)[0])
		}
	}
	return ids
}

// TestDeployAllParallelDeploysSeveralAtOnceInWorkspaceOrder: with
// --parallel 3 the control plane sees more than one deploy at a time, and
// the output still lists each project whole, in workspace order.
func TestDeployAllParallelDeploysSeveralAtOnceInWorkspaceOrder(t *testing.T) {
	ids := []string{"a", "b", "c", "d", "e", "f"}
	_, stub := parallelWorkspace(t, ids...)
	r := planAll(t, stub, "--parallel", "3")
	out, err, most := r.out, r.err, r.most
	if err != nil {
		t.Fatalf("deploy --all --plan --parallel 3: %v\n%s", err, out)
	}
	if most < 2 || most > 3 {
		t.Errorf("most requests in flight = %d, want 2 or 3 with --parallel 3", most)
	}
	if got := headers(out); strings.Join(got, ",") != strings.Join(ids, ",") {
		t.Errorf("project order %v, want %v:\n%s", got, ids, out)
	}
	// Each project's lines are contiguous: between two headers only the
	// lines of the first project, which all name it or its registry.
	blocks := strings.Split(out, "==> planning ")
	for _, b := range blocks[1:] {
		id := strings.Fields(b)[0]
		for _, other := range ids {
			if other != id && strings.Contains(b, "dags/"+other+"/") {
				t.Errorf("the block of %s carries lines of %s:\n%s", id, other, b)
			}
		}
	}
}

// TestDeployAllParallelOneIsSerial: --parallel 1 keeps one deploy at a time.
func TestDeployAllParallelOneIsSerial(t *testing.T) {
	_, stub := parallelWorkspace(t, "a", "b", "c")
	r := planAll(t, stub, "--parallel", "1")
	out, err, most := r.out, r.err, r.most
	if err != nil {
		t.Fatalf("deploy --all --plan --parallel 1: %v\n%s", err, out)
	}
	if most != 1 {
		t.Errorf("most requests in flight = %d, want 1", most)
	}
}

// TestDeployAllParallelRefusesZero: --parallel below 1 is refused before
// anything runs.
func TestDeployAllParallelRefusesZero(t *testing.T) {
	_, stub := parallelWorkspace(t, "a")
	r := planAll(t, stub, "--parallel", "0")
	err, most := r.err, r.most
	if err == nil || !strings.Contains(err.Error(), "--parallel must be at least 1") {
		t.Fatalf("err = %v, want the --parallel refusal", err)
	}
	if most != 0 {
		t.Errorf("the control plane was called %d at once before the refusal", most)
	}
}

// TestDeployAllParallelFailureDoesNotStopTheOthers: one project failing
// leaves the others deployed, the failures keep the workspace order and the
// JSON report lists every DAG in that order.
func TestDeployAllParallelFailureDoesNotStopTheOthers(t *testing.T) {
	ids := []string{"a", "bbad", "c", "dbad", "e"}
	_, stub := parallelWorkspace(t, ids...)
	r := planAll(t, stub, "--parallel", "4", "--output", "json")
	out, errOut, err := r.out, r.errOut, r.err
	var all *deployAllError
	if !errors.As(err, &all) {
		t.Fatalf("err = %v, want a deploy --all failure\n%s", err, errOut)
	}
	failedIDs := make([]string, 0, len(all.failed))
	for _, f := range all.failed {
		failedIDs = append(failedIDs, f.dagID)
	}
	if strings.Join(failedIDs, ",") != "bbad,dbad" {
		t.Errorf("failures %v, want bbad,dbad in order", failedIDs)
	}
	var report deployReport
	if jerr := json.Unmarshal([]byte(out), &report); jerr != nil {
		t.Fatalf("report: %v\n%s", jerr, out)
	}
	got := make([]string, 0, len(report.DAGs))
	for _, d := range report.DAGs {
		got = append(got, d.DagID+"="+d.Status)
	}
	want := "a=planned,bbad=failed,c=planned,dbad=failed,e=planned"
	if strings.Join(got, ",") != want {
		t.Errorf("report %v, want %s", got, want)
	}
	if report.Server == "" {
		t.Error("the report lost the server")
	}
	if strings.Index(errOut, "FAILED bbad") > strings.Index(errOut, "FAILED dbad") {
		t.Errorf("FAILED lines out of order:\n%s", errOut)
	}
}

// TestDeployAllParallelStopsWhenInterrupted: a canceled context starts no
// project and lists each one as not started, as the serial path does
// (#2830).
func TestDeployAllParallelStopsWhenInterrupted(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	cmd := &cobra.Command{}
	cmd.SetContext(ctx)
	var out, errOut strings.Builder
	cmd.SetOut(&out)
	cmd.SetErr(&errOut)
	projects := make([]Project, 0, 5)
	for i := range 5 {
		projects = append(projects, Project{DagID: fmt.Sprintf("p%d", i), Path: t.TempDir()})
	}
	failed := deployProjects(cmd, projects, deployOptions{parallel: 3})
	if len(failed) != len(projects) {
		t.Fatalf("failures %v, want all %d projects", failed, len(projects))
	}
	for i, f := range failed {
		if f.dagID != projects[i].DagID {
			t.Errorf("failure %d is %s, want %s (workspace order)", i, f.dagID, projects[i].DagID)
		}
		if !errors.Is(f.err, context.Canceled) || !strings.Contains(f.err.Error(), "not started") {
			t.Errorf("%s: err = %v, want not started, wrapping context.Canceled", f.dagID, f.err)
		}
	}
	if strings.Contains(out.String(), "==> deploying") {
		t.Errorf("an interrupted deploy --all still started a project:\n%s", out.String())
	}
	if strings.Count(errOut.String(), "interrupted") != 1 {
		t.Errorf("want one interrupted line:\n%s", errOut.String())
	}
}

// TestDeployAllParallelInterruptMidway: canceled while the first projects
// run, the ones running finish and the rest are listed as not started.
func TestDeployAllParallelInterruptMidway(t *testing.T) {
	_, stub := parallelWorkspace(t, "a", "b", "c", "d", "e", "f", "g", "h")
	fake := &clusterServer{deployServer: &deployServer{status: http.StatusNotFound}, body: clusterBody(missingRegistry(t))}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var once sync.Once
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		once.Do(cancel)
		fake.ServeHTTP(w, r)
	}))
	defer srv.Close()
	root := NewRootCommand()
	var out, errOut syncBuffer
	root.SetOut(&out)
	root.SetErr(&errOut)
	root.SetArgs([]string{"deploy", "--all", "--server", srv.URL, "--token", "tok", "--builder", stub, "--plan",
		"--config", emptyConfig(t), "--parallel", "2"})
	err := root.ExecuteContext(ctx)
	if err == nil {
		t.Fatalf("an interrupted deploy --all succeeded:\n%s", out.String())
	}
	if !strings.Contains(errOut.String(), "not started") {
		t.Errorf("no project listed as not started:\n%s", errOut.String())
	}
	if n := len(headers(out.String())); n > 3 {
		t.Errorf("%d projects started after the cancel, want at most the 2 running and the one picked up", n)
	}
}
