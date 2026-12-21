package cli

import (
	"context"
	"strings"
	"testing"
)

// revertWorkspace makes the sync fixture's root a git repository and records
// commit as the one the current version of "older" (v-newer) was built
// from, with its older version's image in the fixture's registry. It returns
// the workspace's HEAD.
func (f *syncFixture) revertWorkspace(t *testing.T, commit func(head string) string) string {
	t.Helper()
	gitInitTagged(t, f.root, "")
	head := gitOutput(context.Background(), f.root, "rev-parse", "HEAD")
	d := f.fake.st.dags["older"]
	d.commits = map[string]string{"v-newer": commit(head)}
	d.images = map[string]string{f.labels["older"]: f.reg.host + "/team/older@" + f.reg.digest}
	return head
}

// TestStatusShowsARevertAsDrift: content equal to an older version, in a
// checkout that holds the commit the current version was built from, is a
// revert: drift, with the note that a deploy makes it current again.
func TestStatusShowsARevertAsDrift(t *testing.T) {
	f := newSyncFixture(t)
	f.revertWorkspace(t, func(head string) string { return head })
	t.Chdir(f.root)
	out, _, err := run(t, "status", "--config", f.cfg)
	if exitCodeOf(err) != 1 {
		t.Fatalf("exit %d (err %v), want 1\n%s", exitCodeOf(err), err, out)
	}
	line := lineOf(out, "older ")
	for _, want := range []string{"drift", "a deploy makes " + f.labels["older"] + " current again if its image is still in the registry"} {
		if !strings.Contains(line, want) {
			t.Errorf("older: %q does not say %q\n%s", line, want, out)
		}
	}
	if strings.Contains(line, "behind") {
		t.Errorf("a revert is not behind: %q", line)
	}
}

// TestSyncAppliesARevertWithoutRollback: sync makes a revert current, as
// deploy does, with no --rollback; a DAG truly behind (the checkout lacks
// the current version's commit) still needs --rollback.
func TestSyncAppliesARevertWithoutRollback(t *testing.T) {
	f := newSyncFixture(t)
	f.revertWorkspace(t, func(head string) string { return head })
	out, _, _ := f.sync(t, "--dry-run")
	if l := lineOf(out, "older "); !strings.Contains(l, "make "+f.labels["older"]+" (#1) current again (revert) if its image is still in the registry") {
		t.Errorf("dry run: older: %q\n%s", l, out)
	}
	out, _, err := f.sync(t, "--yes")
	if exitCodeOf(err) != 0 {
		t.Fatalf("exit %d (err %v), want 0\n%s", exitCodeOf(err), err, out)
	}
	if l := lineOf(out, "older "); !strings.Contains(l, "made "+f.labels["older"]+" (#1) current again (revert)") {
		t.Errorf("older: %q\n%s", l, out)
	}
	if !hasWrite(f.fake.writesOf(), "older/currentVersion") {
		t.Errorf("the revert was not applied: %v", f.fake.writesOf())
	}

	g := newSyncFixture(t)
	g.revertWorkspace(t, func(string) string { return strings.Repeat("c", 40) })
	out, _, err = g.sync(t, "--yes")
	if exitCodeOf(err) != syncExitDrift {
		t.Errorf("a truly behind DAG: exit %d (err %v), want 1\n%s", exitCodeOf(err), err, out)
	}
	if l := lineOf(out, "older "); !strings.Contains(l, "behind") || !strings.Contains(l, "--rollback") {
		t.Errorf("older: %q, want behind and --rollback\n%s", l, out)
	}
	if hasWrite(g.fake.writesOf(), "older/currentVersion") {
		t.Errorf("a truly behind DAG was rolled back without --rollback: %v", g.fake.writesOf())
	}
}

// TestSyncRefusesARevertWhoseImageIsGone: the older version's image is not
// in the registry, so the revert fails instead of starting runs that cannot
// pull.
func TestSyncRefusesARevertWhoseImageIsGone(t *testing.T) {
	f := newSyncFixture(t)
	f.revertWorkspace(t, func(head string) string { return head })
	f.fake.st.dags["older"].images[f.labels["older"]] = missingRegistry(t) + "/team/older@sha256:" + strings.Repeat("a", 64)
	out, _, err := f.sync(t, "--yes")
	if exitCodeOf(err) != syncExitError {
		t.Errorf("exit %d (err %v), want 2\n%s", exitCodeOf(err), err, out)
	}
	if !strings.Contains(lineOf(out, "older "), "not in the registry") {
		t.Errorf("older: %q\n%s", lineOf(out, "older "), out)
	}
	if hasWrite(f.fake.writesOf(), "older/currentVersion") {
		t.Errorf("switched to an image the registry lost: %v", f.fake.writesOf())
	}
}

// TestSyncDoesNotUndoARollback: the workspace holds v2's content and the
// commit v1 was built from, but v1 is current by a rollback after v2: sync
// leaves it behind, to undo only with --rollback.
func TestSyncDoesNotUndoARollback(t *testing.T) {
	f := newSyncFixture(t)
	head := f.revertWorkspace(t, func(head string) string { return head })
	d := f.fake.st.dags["older"]
	d.versions = []statusVersionFake{{"v-base", 1, "2026-09-01T00:00:00Z", true}, {f.labels["older"], 2, "2026-09-05T10:00:00Z", false}}
	d.commits = map[string]string{"v-base": head, f.labels["older"]: head}
	out, _, err := f.sync(t, "--yes")
	if exitCodeOf(err) != syncExitDrift {
		t.Errorf("exit %d (err %v), want 1\n%s", exitCodeOf(err), err, out)
	}
	if l := lineOf(out, "older "); !strings.Contains(l, "behind") || !strings.Contains(l, "--rollback") {
		t.Errorf("older: %q, want behind and --rollback\n%s", l, out)
	}
	if hasWrite(f.fake.writesOf(), "older/currentVersion") {
		t.Errorf("sync undid a rollback: %v", f.fake.writesOf())
	}
}

// TestSyncRevertStopsWhenTheCurrentChanges: the current version changes
// between the plan and the switch, so the revert is not made over it.
func TestSyncRevertStopsWhenTheCurrentChanges(t *testing.T) {
	f := newSyncFixture(t)
	f.revertWorkspace(t, func(head string) string { return head })
	d := f.fake.st.dags["older"]
	d.swapAfterDetails, d.swapTo = 1, f.labels["older"]
	out, _, err := f.sync(t, "--yes")
	if exitCodeOf(err) != syncExitError {
		t.Errorf("exit %d (err %v), want 2\n%s", exitCodeOf(err), err, out)
	}
	if l := lineOf(out, "older "); !strings.Contains(l, "the current version of older changed from v-newer to "+f.labels["older"]) {
		t.Errorf("older: %q\n%s", l, out)
	}
	if hasWrite(f.fake.writesOf(), "older/currentVersion") {
		t.Errorf("switched over a current version that changed: %v", f.fake.writesOf())
	}
}

// hasWrite reports whether a recorded write names path.
func hasWrite(writes []string, path string) bool {
	for _, w := range writes {
		if strings.Contains(w, path) {
			return true
		}
	}
	return false
}
