package cli

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"regexp"

	"github.com/dexadata/dexaflow/internal/build"
)

// revertVerdict is decideRevert's answer: whether content equal to an older
// registered version is a revert, and why not when it is not.
type revertVerdict struct {
	ok bool
	// reason says why the content is not taken as a revert; hint, when
	// set, what makes the question answerable (fetching the history).
	reason, hint string
	// head and commit are the short ids the deploy prints: the checkout's
	// HEAD and the commit the current version was built from.
	head, commit string
}

// commitID is a git object id as build_info records it: lower case hex,
// abbreviated or full. Anything else is never handed to git.
var commitID = regexp.MustCompile(`^[0-9a-f]{7,64}$`)

// decideRevert tells a revert from an older checkout (ADR 0121). The
// content label of the project at dir is an older registered version; the
// current version was built from commit (its build_info). When this
// checkout contains that commit (it is HEAD or an ancestor of HEAD), the
// checkout is newer than what runs and its content went back to the older
// version's: a revert, which the deploy makes current again. Otherwise the
// checkout may be older than what runs, and the deploy refuses, as it did
// for every older version before. No commit recorded, no git, no checkout
// and a shallow clone that lacks the commit each give their reason.
// deploy, sync and status all decide with this function.
func decideRevert(ctx context.Context, dir, commit string) revertVerdict {
	v := revertVerdict{commit: shortCommit(commit)}
	switch {
	case commit == "":
		v.reason = "the current version recorded no commit, so nothing says whether this checkout is newer or older than what runs"
		return v
	case !commitID.MatchString(commit):
		v.reason = fmt.Sprintf("the commit the current version recorded (%q) is not a commit id", commit)
		return v
	}
	if _, err := exec.LookPath("git"); err != nil {
		v.reason = "git is not installed, so this checkout cannot be compared with the commit of the current version"
		return v
	}
	if code, err := gitExit(ctx, dir, "rev-parse", "--is-inside-work-tree"); code != 0 || err != nil {
		v.reason = "the project is not in a git checkout, so it cannot be compared with the commit of the current version"
		return v
	}
	v.head = gitOutput(ctx, dir, "rev-parse", "--short", "HEAD")
	notContained := fmt.Sprintf("this checkout does not contain the current version's commit %s: it may be older than what runs", v.commit)
	if code, cerr := gitExit(ctx, dir, "cat-file", "-e", commit+"^{commit}"); code != 0 || cerr != nil {
		v.reason = notContained
		if gitOutput(ctx, dir, "rev-parse", "--is-shallow-repository") == "true" {
			v.reason = "this checkout is a shallow clone without the current version's commit " + v.commit
			v.hint = "fetch the history (git fetch --unshallow, or fetch-depth: 0 in CI) and deploy again"
		}
		return v
	}
	code, err := gitExit(ctx, dir, "merge-base", "--is-ancestor", commit, "HEAD")
	switch {
	case err != nil || code > 1:
		v.reason = fmt.Sprintf("git could not compare this checkout with the current version's commit %s", v.commit)
	case code == 1:
		v.reason = notContained
	default:
		v.ok = true
	}
	return v
}

// gitExit runs one git command in dir and returns its exit code; err is set
// only when git could not be run at all.
func gitExit(ctx context.Context, dir string, args ...string) (int, error) {
	c := exec.CommandContext(ctx, "git", args...) //nolint:gosec // G204: fixed git binary; the only variable argument is a checked commit id.
	c.Dir = dir
	c.Env = gitEnv(os.Environ())
	err := c.Run()
	var exit *exec.ExitError
	if errors.As(err, &exit) {
		return exit.ExitCode(), nil
	}
	if err != nil {
		return -1, fmt.Errorf("running git: %w", err)
	}
	return 0, nil
}

// shortCommit is the first seven characters of a commit id.
func shortCommit(commit string) string {
	if len(commit) > 7 {
		return commit[:7]
	}
	return commit
}

// revertCandidate is what a revert would switch: target, the older version
// the content label names, and running, the current version.
type revertCandidate struct {
	target, running registeredVersion
}

// findRevertCandidate picks, among the registered versions, the one labeled
// label and the current one, labeled current. ok is false when either is
// missing from the list.
func findRevertCandidate(versions []registeredVersion, label, current string) (revertCandidate, bool) {
	target, tok := pickVersion(versions, label)
	running, rok := pickVersion(versions, current)
	return revertCandidate{target: target, running: running}, tok && rok
}

// pickVersion is the version labeled label: the one marked current, else
// the highest number.
func pickVersion(versions []registeredVersion, label string) (registeredVersion, bool) {
	var pick registeredVersion
	found := false
	for _, v := range versions {
		if v.Label != label {
			continue
		}
		if valueOf(v.IsCurrent) {
			return v, true
		}
		if !found || v.Number > pick.Number {
			pick, found = v, true
		}
	}
	return pick, found
}

// judgeRevert decides whether the stale content at dir is a revert of the
// versions listed, with decideRevert on the current version's commit.
func judgeRevert(ctx context.Context, dir string, versions []registeredVersion, label, current string) (revertCandidate, revertVerdict) {
	c, ok := findRevertCandidate(versions, label, current)
	if !ok {
		return c, revertVerdict{reason: "the server did not list both versions, so nothing says whether this checkout is newer or older than what runs"}
	}
	return c, decideRevert(ctx, dir, c.running.BuildInfo.Commit)
}

// checkRevertImage checks that the older version's pinned image is still in
// the registry: a version whose image the registry's garbage collection
// removed would start runs that cannot pull (ADR 0121).
func checkRevertImage(ctx context.Context, reg build.Registry, dagID string, target registeredVersion) error {
	if target.Image == "" {
		return fmt.Errorf("%s version %s (#%d) recorded no image, so it is not made current again; deploy this content as a new version with --dag-version <new-label>",
			dagID, target.Label, target.Number)
	}
	if _, err := reg.Resolve(ctx, target.Image); err != nil {
		return fmt.Errorf("%s version %s (#%d) pins %s, which is not in the registry (%w), so it is not made current again; deploy this content as a new version with --dag-version <new-label>",
			dagID, target.Label, target.Number, target.Image, err)
	}
	return nil
}
