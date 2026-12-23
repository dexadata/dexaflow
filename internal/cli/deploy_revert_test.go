package cli

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// revertCase is a project in git whose content label (label) is registered
// as an older version, while "LB", registered from commit later, is
// current: the state after `git revert` of the commit that deployed LB.
type revertCase struct {
	dir, builder, log string
	label             string
	// first is the commit the content was first committed in, later the
	// one after it (HEAD).
	first, later string
	fake         *deployServer
	reg          *fakeOCIRegistry
}

// newRevertCase builds the project, its two commits and the fake control
// plane, whose current version LB recorded the commit currentCommit
// returns (from the case's commits).
func newRevertCase(t *testing.T, currentCommit func(c *revertCase) string) *revertCase {
	t.Helper()
	reg := newFakeOCIRegistry(t, singleManifest)
	dir, builder, log := deployFixtureAt(t, reg.host+"/team")
	gitInitTagged(t, dir, "")
	c := &revertCase{dir: dir, builder: builder, log: log, reg: reg}
	c.first = gitOutput(context.Background(), dir, "rev-parse", "HEAD")
	gitRun(t, dir, "commit", "-q", "--allow-empty", "-m", "later")
	c.later = gitOutput(context.Background(), dir, "rev-parse", "HEAD")
	c.label = labelOf(t, dir)
	c.fake = &deployServer{current: "LB", registered: []string{c.label, "LB"}, paused: true,
		commits: map[string]string{c.label: c.first, "LB": currentCommit(c)},
		images:  map[string]string{c.label: reg.host + "/team/etl@" + reg.digest, "LB": reg.host + "/team/etl@sha256:" + strings.Repeat("b", 64)}}
	return c
}

// deploy runs a deploy of the case's project with args.
func (c *revertCase) deploy(t *testing.T, args ...string) (stdout, stderr string, err error) {
	t.Helper()
	srv := httptest.NewServer(c.fake)
	t.Cleanup(srv.Close)
	all := append([]string{"deploy", c.dir, "--server", srv.URL, "--token", "x", "--yes", "--builder", c.builder}, args...)
	return run(t, all...)
}

// nothingDone fails when the deploy built, registered or switched anything.
func (c *revertCase) nothingDone(t *testing.T) {
	t.Helper()
	if builderRan(c.log) || c.fake.registers != 0 || len(c.fake.currentPuts) != 0 {
		t.Errorf("built=%v registers=%d currentPuts=%v, want nothing", builderRan(c.log), c.fake.registers, c.fake.currentPuts)
	}
}

// TestDeployMakesARevertCurrentAgain: deploy v1, deploy v2, git revert v2.
// The content is v1's again and the checkout holds the commit v2 was built
// from, so the deploy makes v1 current again: no build, no register, and
// is_paused as it was.
func TestDeployMakesARevertCurrentAgain(t *testing.T) {
	c := newRevertCase(t, func(c *revertCase) string { return c.first })
	out, errOut, err := c.deploy(t, "--output", "json")
	if err != nil {
		t.Fatalf("a revert must deploy: %v\n%s\n%s", err, out, errOut)
	}
	if !slices.Equal(c.fake.currentPuts, []string{c.label}) {
		t.Errorf("currentPuts = %v, want [%s]", c.fake.currentPuts, c.label)
	}
	if builderRan(c.log) || c.fake.registers != 0 {
		t.Errorf("built=%v registers=%d, want neither", builderRan(c.log), c.fake.registers)
	}
	if len(c.fake.patches) != 0 || !c.fake.paused {
		t.Errorf("patches=%v paused=%v, want is_paused kept (true) with no PATCH", c.fake.patches, c.fake.paused)
	}
	want := "etl content matches version " + c.label + " (#1), registered before; checkout " + c.later[:7] +
		" contains the current version's commit " + c.first[:7] + ": making it current again (a revert), nothing to build"
	if !strings.Contains(errOut+out, want) {
		t.Errorf("output does not say %q:\nstdout:\n%s\nstderr:\n%s", want, out, errOut)
	}
	var rep deployReport
	if jerr := json.Unmarshal([]byte(out), &rep); jerr != nil || len(rep.DAGs) != 1 {
		t.Fatalf("report: %v\n%s", jerr, out)
	}
	if r := rep.DAGs[0]; r.Status != deployStatusReverted || r.Version != c.label {
		t.Errorf("report = %+v, want status %s and version %s", r, deployStatusReverted, c.label)
	}
}

// TestDeployRevertAppliesActiveAndTrigger: --active is applied with the
// PATCH and --trigger runs, as for content that is already current.
func TestDeployRevertAppliesActiveAndTrigger(t *testing.T) {
	c := newRevertCase(t, func(c *revertCase) string { return c.later })
	if _, _, err := c.deploy(t, "--active", "--trigger"); err != nil {
		t.Fatalf("deploy: %v", err)
	}
	if !slices.Equal(c.fake.currentPuts, []string{c.label}) {
		t.Errorf("currentPuts = %v, want [%s] (the commit equal to HEAD counts)", c.fake.currentPuts, c.label)
	}
	if !slices.Equal(c.fake.patches, []string{`{"is_paused":false}`}) || c.fake.paused {
		t.Errorf("patches = %v, want --active applied", c.fake.patches)
	}
	if c.fake.triggers != 1 {
		t.Errorf("--trigger ran %d time(s), want once", c.fake.triggers)
	}
}

// TestDeployRefusesAnOlderCheckout: HEAD is the first commit and the current
// version was built from the later one, which HEAD does not contain. This
// checkout is older than what runs, so nothing changes.
func TestDeployRefusesAnOlderCheckout(t *testing.T) {
	c := newRevertCase(t, func(c *revertCase) string { return c.later })
	gitRun(t, c.dir, "checkout", "-q", c.first)
	_, _, err := c.deploy(t)
	if err == nil {
		t.Fatal("an older checkout must be refused")
	}
	for _, want := range []string{"not the current version (LB)",
		"this checkout does not contain the current version's commit " + c.later[:7] + ": it may be older than what runs",
		"dexaflow rollback etl --to " + c.label, "--dag-version"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not say %q", err, want)
		}
	}
	c.nothingDone(t)
}

// TestDeployRefusesAShallowCloneWithoutTheCommit: a depth 1 clone has the
// same content label but not the commit the current version was built from,
// so it cannot tell a revert from an older checkout and says to fetch.
func TestDeployRefusesAShallowCloneWithoutTheCommit(t *testing.T) {
	c := newRevertCase(t, func(c *revertCase) string { return c.first })
	gitRun(t, c.dir, "commit", "-q", "--allow-empty", "-m", "third")
	shallow := filepath.Join(t.TempDir(), "etl")
	gitRun(t, c.dir, "clone", "-q", "--depth", "1", "file://"+c.dir, shallow)
	c.dir = shallow
	if got := labelOf(t, shallow); got != c.label {
		t.Fatalf("shallow label %s, want %s", got, c.label)
	}
	_, _, err := c.deploy(t)
	if err == nil {
		t.Fatal("a shallow clone without the commit must be refused")
	}
	for _, want := range []string{"shallow clone without the current version's commit " + c.first[:7], "fetch the history"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not say %q", err, want)
		}
	}
	c.nothingDone(t)
}

// TestDeployRefusesARevertWithNoCommitRecorded: a current version registered
// with no build_info says nothing about history.
func TestDeployRefusesARevertWithNoCommitRecorded(t *testing.T) {
	c := newRevertCase(t, func(*revertCase) string { return "" })
	_, _, err := c.deploy(t)
	if err == nil || !strings.Contains(err.Error(), "the current version recorded no commit") {
		t.Fatalf("err = %v, want the missing commit named", err)
	}
	c.nothingDone(t)
}

// TestDeployRefusesARevertWhoseImageIsGone: the older version's pinned image
// is no longer in the registry (garbage collected), so making it current
// would start runs that cannot pull.
func TestDeployRefusesARevertWhoseImageIsGone(t *testing.T) {
	c := newRevertCase(t, func(c *revertCase) string { return c.first })
	c.fake.images[c.label] = missingRegistry(t) + "/team/etl@sha256:" + strings.Repeat("a", 64)
	_, _, err := c.deploy(t)
	if err == nil {
		t.Fatal("a revert to an image the registry lost must be refused")
	}
	for _, want := range []string{"not in the registry", "--dag-version"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not say %q", err, want)
		}
	}
	if strings.Contains(err.Error(), "could not read the registry") {
		t.Errorf("a missing image is not a registry failure: %q", err)
	}
	c.nothingDone(t)
}

// TestDeployRefusesARevertWhenTheRegistryCannotBeRead: the registry refuses
// the read (401), which says nothing about whether the image is there, so
// the revert is refused with the credentials to check, not as a missing
// image.
func TestDeployRefusesARevertWhenTheRegistryCannotBeRead(t *testing.T) {
	c := newRevertCase(t, func(c *revertCase) string { return c.first })
	c.reg.basicAuth = "u:p"
	_, _, err := c.deploy(t)
	if err == nil {
		t.Fatal("a revert whose image cannot be read must be refused")
	}
	for _, want := range []string{"could not read the registry", "dexaflow registry login", "retry"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not say %q", err, want)
		}
	}
	if strings.Contains(err.Error(), "not in the registry") {
		t.Errorf("a registry failure is not a missing image: %q", err)
	}
	c.nothingDone(t)
}

// TestDeployDoesNotUndoARollback: deploy v1, deploy v2, rollback to v1, then
// deploy at v2's commit. The content is v2's, an older registered version
// by the server's answer, and the checkout contains v1's commit, but v2 is
// numbered above the current v1: v1 is current by a rollback, which a
// deploy does not undo.
func TestDeployDoesNotUndoARollback(t *testing.T) {
	c := newRevertCase(t, func(c *revertCase) string { return c.first })
	c.fake.registered = []string{"LA", c.label}
	c.fake.current = "LA"
	c.fake.commits = map[string]string{"LA": c.first, c.label: c.later}
	c.fake.images["LA"] = c.fake.images["LB"]
	_, _, err := c.deploy(t)
	if err == nil {
		t.Fatal("a deploy must not undo a rollback")
	}
	for _, want := range []string{"version LA (#1) was made current by a rollback after " + c.label + " (#2)",
		"a deploy does not undo it", "dexaflow rollback etl --to " + c.label} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not say %q", err, want)
		}
	}
	c.nothingDone(t)
}

// TestDeployRefusesARevertWhenTheCurrentIsNotTheNewest: v1, v2 and v3 are
// registered and v2 is current, so v3 was rolled back: the deploy of v1's
// content does not decide past that rollback.
func TestDeployRefusesARevertWhenTheCurrentIsNotTheNewest(t *testing.T) {
	c := newRevertCase(t, func(c *revertCase) string { return c.first })
	c.fake.registered = []string{c.label, "LB", "LC"}
	c.fake.commits["LC"] = c.first
	_, _, err := c.deploy(t)
	if err == nil {
		t.Fatal("a revert past a rollback must be refused")
	}
	for _, want := range []string{"version LB (#2) was made current by a rollback after LC (#3)", "a deploy does not undo it"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not say %q", err, want)
		}
	}
	c.nothingDone(t)
}

// TestDeployRefusesARevertPastAVersionFromAnotherBranch: v3, current and
// newest, was built from a commit this checkout contains, but v2, between
// v1 and v3, was built from a commit on another branch. The checkout does
// not contain every version above v1, so it is not taken as a revert.
func TestDeployRefusesARevertPastAVersionFromAnotherBranch(t *testing.T) {
	c := newRevertCase(t, func(c *revertCase) string { return c.first })
	gitRun(t, c.dir, "checkout", "-q", "-b", "side")
	gitRun(t, c.dir, "commit", "-q", "--allow-empty", "-m", "side")
	side := gitOutput(context.Background(), c.dir, "rev-parse", "HEAD")
	gitRun(t, c.dir, "checkout", "-q", "-")
	c.fake.registered = []string{c.label, "LB", "LC"}
	c.fake.current = "LC"
	c.fake.commits = map[string]string{c.label: c.first, "LB": side, "LC": c.first}
	c.fake.images["LC"] = c.fake.images["LB"]
	_, _, err := c.deploy(t)
	if err == nil {
		t.Fatal("a checkout without every newer version's commit must be refused")
	}
	if want := "this checkout does not contain the commit " + side[:7] + " of version LB (#2)"; !strings.Contains(err.Error(), want) {
		t.Errorf("error %q does not say %q", err, want)
	}
	c.nothingDone(t)
}

// TestDeployRefusesARevertPastADirtyBuild: the current version was built
// from a checkout with uncommitted changes, so its commit does not say what
// it ran: a clean checkout of that commit is not taken as a revert.
func TestDeployRefusesARevertPastADirtyBuild(t *testing.T) {
	c := newRevertCase(t, func(c *revertCase) string { return c.first })
	c.fake.dirty = map[string]bool{"LB": true}
	_, _, err := c.deploy(t)
	if err == nil {
		t.Fatal("a revert past a dirty build must be refused")
	}
	if want := "version LB (#2) was built from a checkout with uncommitted changes"; !strings.Contains(err.Error(), want) {
		t.Errorf("error %q does not say %q", err, want)
	}
	c.nothingDone(t)
}

// TestDeployRevertStopsWhenTheCurrentChanges: another pipeline makes a
// version current between the deploy's check and its switch, so the revert
// is not made over it.
func TestDeployRevertStopsWhenTheCurrentChanges(t *testing.T) {
	c := newRevertCase(t, func(c *revertCase) string { return c.first })
	c.fake.swapAfterDetails, c.fake.swapTo = 1, "LX"
	_, _, err := c.deploy(t)
	if err == nil {
		t.Fatal("a revert over a current version that changed must stop")
	}
	if want := "the current version of etl changed from LB to LX"; !strings.Contains(err.Error(), want) {
		t.Errorf("error %q does not say %q", err, want)
	}
	c.nothingDone(t)
}

// TestDeployShallowBoundaryHintsToFetch: the shallow clone holds the
// current version's commit (fetched by its tag) but not the history between
// it and HEAD, so git cannot see the ancestry: the refusal says to fetch the
// history, as when the commit is missing.
func TestDeployShallowBoundaryHintsToFetch(t *testing.T) {
	c := newRevertCase(t, func(c *revertCase) string { return c.first })
	gitRun(t, c.dir, "tag", "built", c.first)
	shallow := filepath.Join(t.TempDir(), "clone")
	gitRun(t, c.dir, "clone", "-q", "--depth", "1", "file://"+c.dir, shallow)
	gitRun(t, shallow, "fetch", "-q", "--depth", "1", "origin", "tag", "built")
	c.dir = shallow
	_, _, err := c.deploy(t)
	if err == nil {
		t.Fatal("a shallow clone cut between the commits must be refused")
	}
	for _, want := range []string{"does not contain the current version's commit " + c.first[:7], "fetch the history"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not say %q", err, want)
		}
	}
	c.nothingDone(t)
}

// TestDeployForceSkipsTheRevertCheck: --force builds and registers as
// before, without asking the server.
func TestDeployForceSkipsTheRevertCheck(t *testing.T) {
	c := newRevertCase(t, func(c *revertCase) string { return c.first })
	_, _, _ = c.deploy(t, "--force")
	if len(c.fake.currentPuts) != 0 {
		t.Errorf("--force switched the current version: %v", c.fake.currentPuts)
	}
}

// TestDeployPlanShowsARevert: --plan says the deploy makes the older version
// current, with no build and no register, instead of refusing.
func TestDeployPlanShowsARevert(t *testing.T) {
	c := newRevertCase(t, func(c *revertCase) string { return c.first })
	out, errOut, err := c.deploy(t, "--plan")
	if err != nil {
		t.Fatalf("plan: %v\n%s", err, errOut)
	}
	for _, want := range []string{"build       no", "register    no", "current     make " + c.label + " (#1) current again", "a revert"} {
		if !strings.Contains(out, want) {
			t.Errorf("plan does not say %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, "refused") {
		t.Errorf("a revert is not refused:\n%s", out)
	}
	c.nothingDone(t)

	out, _, err = c.deploy(t, "--plan", "--output", "json")
	if err != nil {
		t.Fatalf("plan json: %v", err)
	}
	var rep deployReport
	if jerr := json.Unmarshal([]byte(out), &rep); jerr != nil || len(rep.DAGs) != 1 || rep.DAGs[0].Plan == nil {
		t.Fatalf("report: %v\n%s", jerr, out)
	}
	if p := rep.DAGs[0].Plan; p.MakeCurrent == nil || p.MakeCurrent.Label != c.label || p.Build || p.Register {
		t.Errorf("plan = %+v, want make_current %s and no build or register", p, c.label)
	}
}

// TestDeployPlanRefusesAnOlderCheckout: the plan of an older checkout is
// still refused, with the reason, and exits non-zero (#2824).
func TestDeployPlanRefusesAnOlderCheckout(t *testing.T) {
	c := newRevertCase(t, func(c *revertCase) string { return c.later })
	gitRun(t, c.dir, "checkout", "-q", c.first)
	out, _, err := c.deploy(t, "--plan")
	if err == nil || !strings.Contains(err.Error(), "would be refused") {
		t.Fatalf("plan: err = %v, want the refusal", err)
	}
	if !strings.Contains(out, "refused") || !strings.Contains(out, "does not contain the current version's commit") {
		t.Errorf("plan of an older checkout:\n%s", out)
	}
}

// TestDecideRevert covers the verdicts outside a deploy: no commit, not a
// git checkout, a commit that is not an object id.
func TestDecideRevert(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	outside := t.TempDir()
	if v := decideRevert(ctx, outside, ""); v.ok || !strings.Contains(v.reason, "recorded no commit") {
		t.Errorf("no commit: %+v", v)
	}
	if v := decideRevert(ctx, outside, strings.Repeat("a", 40)); v.ok || !strings.Contains(v.reason, "not in a git checkout") {
		t.Errorf("outside git: %+v", v)
	}
	dir := t.TempDir()
	sha := gitInit(t, dir, "https://example.com/r.git")
	if v := decideRevert(ctx, dir, "--output=/tmp/x"); v.ok || !strings.Contains(v.reason, "not a commit id") {
		t.Errorf("an option as the commit: %+v", v)
	}
	if v := decideRevert(ctx, dir, sha); !v.ok {
		t.Errorf("HEAD itself: %+v, want a revert", v)
	}
}
