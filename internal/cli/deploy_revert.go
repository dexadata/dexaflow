package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"regexp"
	"strings"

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

// decideRevert tells a revert from an older checkout (ADR 0121) for one
// registered version: whether the checkout at dir contains commit, the one
// the current version recorded in its build_info (it is HEAD or an ancestor
// of HEAD). judgeRevert asks it for every version above the one the content
// equals. No commit recorded, no git, no checkout and a shallow clone that
// lacks the commit or the history to it each give their reason.
func decideRevert(ctx context.Context, dir, commit string) revertVerdict {
	return decideCommit(ctx, dir, commit, currentOwner)
}

// commitOwner names, in decideCommit's reasons, the version whose commit is
// compared: who ("the current version") and the commit with it ("the
// current version's commit abc1234").
type commitOwner struct {
	who    string
	commit func(short string) string
}

// currentOwner names the current version.
var currentOwner = commitOwner{who: "the current version", commit: func(short string) string {
	return "the current version's commit " + short
}}

// versionOwner names the registered version v.
func versionOwner(v registeredVersion) commitOwner {
	name := fmt.Sprintf("version %s (#%d)", v.Label, v.Number)
	return commitOwner{who: name, commit: func(short string) string {
		return "the commit " + short + " of " + name
	}}
}

// shallowHint is the way out of a shallow clone: the history.
const shallowHint = "fetch the history (git fetch --unshallow, or fetch-depth: 0 in CI) and deploy again"

// decideCommit is decideRevert for the version owner names.
func decideCommit(ctx context.Context, dir, commit string, owner commitOwner) revertVerdict {
	v := revertVerdict{commit: shortCommit(commit)}
	switch {
	case commit == "":
		v.reason = owner.who + " recorded no commit, so nothing says whether this checkout is newer or older than what runs"
		return v
	case !commitID.MatchString(commit):
		v.reason = fmt.Sprintf("the commit %s recorded (%q) is not a commit id", owner.who, commit)
		return v
	}
	if _, err := exec.LookPath("git"); err != nil {
		v.reason = "git is not installed, so this checkout cannot be compared with " + owner.commit(v.commit)
		return v
	}
	if code, err := gitExit(ctx, dir, "rev-parse", "--is-inside-work-tree"); code != 0 || err != nil {
		v.reason = "the project is not in a git checkout, so it cannot be compared with " + owner.commit(v.commit)
		return v
	}
	v.head = gitOutput(ctx, dir, "rev-parse", "--short", "HEAD")
	notContained := "this checkout does not contain " + owner.commit(v.commit) + ": it may be older than what runs"
	shallow := func() bool { return gitOutput(ctx, dir, "rev-parse", "--is-shallow-repository") == "true" }
	if code, cerr := gitExit(ctx, dir, "cat-file", "-e", commit+"^{commit}"); code != 0 || cerr != nil {
		v.reason = notContained
		if shallow() {
			v.reason = "this checkout is a shallow clone without " + owner.commit(v.commit)
			v.hint = shallowHint
		}
		return v
	}
	code, err := gitExit(ctx, dir, "merge-base", "--is-ancestor", commit, "HEAD")
	switch {
	case err != nil || code > 1:
		v.reason = "git could not compare this checkout with " + owner.commit(v.commit)
	case code == 1:
		v.reason = notContained
		// A shallow clone can hold the commit (fetched by a tag) without
		// the history between it and HEAD, and then git cannot see the
		// ancestry either.
		if shallow() {
			v.reason += ", or this shallow clone lacks the history between them"
			v.hint = shallowHint
		}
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
// versions listed (ADR 0121). The content equals c.target, an older
// registered version, and c.running is current. It is a revert only when
// every one of these holds: the current version is the newest registered
// one, so the target is numbered below it (a current version with a newer
// one above it was chosen by a rollback, which a deploy does not undo); no version above the target was built from a
// checkout with uncommitted changes (its commit then does not say what it
// ran); and this checkout contains the commit of every version above the
// target, the current one included (decideCommit). deploy, its plan, sync
// and status all decide with this function. The verdict's head and commit
// are the checkout's and the current version's.
func judgeRevert(ctx context.Context, dir string, versions []registeredVersion, label, current string) (revertCandidate, revertVerdict) {
	c, ok := findRevertCandidate(versions, label, current)
	if !ok {
		return c, revertVerdict{reason: "the server did not list both versions, so nothing says whether this checkout is newer or older than what runs"}
	}
	if v, ok := rolledBack(c, versions); !ok {
		return c, v
	}
	above := versionsAbove(versions, c.target.Number)
	for _, v := range above {
		if v.BuildInfo.Dirty {
			return c, revertVerdict{reason: fmt.Sprintf("version %s (#%d) was built from a checkout with uncommitted changes, so its commit does not say what was built",
				v.Label, v.Number)}
		}
	}
	for _, v := range above {
		if v.Number == c.running.Number {
			continue
		}
		if verdict := decideCommit(ctx, dir, v.BuildInfo.Commit, versionOwner(v)); !verdict.ok {
			return c, verdict
		}
	}
	return c, decideRevert(ctx, dir, c.running.BuildInfo.Commit)
}

// rolledBack refuses a revert past a rollback: ok is false, with the
// reason, when a version is numbered above the current one. The current
// version was then made current by a rollback, and a deploy does not undo
// it. A target numbered above the current version (deploy v1, deploy v2,
// rollback to v1, then v2's content again) is one such version.
func rolledBack(c revertCandidate, versions []registeredVersion) (revertVerdict, bool) {
	var after registeredVersion
	for _, v := range versions {
		if v.Number > c.running.Number && v.Number > after.Number {
			after = v
		}
	}
	if after.Number == 0 {
		return revertVerdict{}, true
	}
	return revertVerdict{reason: fmt.Sprintf("version %s (#%d) was made current by a rollback after %s (#%d): a deploy does not undo it",
		c.running.Label, c.running.Number, after.Label, after.Number)}, false
}

// versionsAbove lists the versions numbered above number, in the order
// listed.
func versionsAbove(versions []registeredVersion, number int) []registeredVersion {
	var out []registeredVersion
	for _, v := range versions {
		if v.Number > number {
			out = append(out, v)
		}
	}
	return out
}

// checkRevertImage checks that the older version's pinned image is still in
// the registry: a version whose image the registry's garbage collection
// removed would start runs that cannot pull (ADR 0121). A registry that
// cannot be read (credentials, network) refuses too, with what to check,
// since it says nothing about the image.
func checkRevertImage(ctx context.Context, reg build.Registry, dagID string, target registeredVersion) error {
	if target.Image == "" {
		return fmt.Errorf("%s version %s (#%d) recorded no image, so it is not made current again; deploy this content as a new version with --dag-version <new-label>",
			dagID, target.Label, target.Number)
	}
	_, err := reg.Resolve(ctx, target.Image)
	switch {
	case err == nil:
		return nil
	case build.IsManifestNotFound(err):
		return fmt.Errorf("%s version %s (#%d) pins %s, which is not in the registry (%w), so it is not made current again; deploy this content as a new version with --dag-version <new-label>",
			dagID, target.Label, target.Number, target.Image, err)
	default:
		return fmt.Errorf("%s version %s (#%d) pins %s, which is not made current again: could not read the registry: %w; check the credentials (dexaflow registry login) and retry",
			dagID, target.Label, target.Number, target.Image, err)
	}
}

// recheckCurrent reads the current version of dagID again, right before a
// revert switches it, and fails when it is no longer want, the one the
// revert was decided against: another deploy or rollback ran in between.
// The full fix is a switch that names the version it expects to replace
// (#2816); until then this narrows the window to one request.
func recheckCurrent(ctx context.Context, serverURL, token, dagID, want string) error {
	u := strings.TrimRight(serverURL, "/") + "/api/v2/dags/" + url.PathEscape(dagID) + "/details"
	status, body, err := getOnce(ctx, u, token)
	if err == nil && status != http.StatusOK {
		err = apiStatusError(status, body)
	}
	var details struct {
		BundleVersion *string `json:"bundle_version"`
	}
	if err == nil {
		if derr := json.Unmarshal(body, &details); derr != nil {
			err = fmt.Errorf("decoding %s: %w", u, derr)
		}
	}
	if err != nil {
		return fmt.Errorf("reading the current version of %s again before the revert: %w", dagID, err)
	}
	got := valueOf(details.BundleVersion)
	if got != want {
		return fmt.Errorf("the current version of %s changed from %s to %s while the revert was checked, so nothing was switched; run it again to decide against %s",
			dagID, want, describeLabel(got), describeLabel(got))
	}
	return nil
}

// describeLabel is label, or "no version" when empty.
func describeLabel(label string) string {
	if label == "" {
		return "no version"
	}
	return label
}
