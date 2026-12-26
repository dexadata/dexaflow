package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"slices"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
)

// registerRequest is what registerDeployedDAG registers: the compiled
// dag.json at output, pinned to digestRef, under version, with the optional
// is_paused of --paused or --active.
type registerRequest struct {
	serverURL, token string
	output           string
	digestRef        string
	version          string
	origin           labelOrigin
	paused           *bool
	// warn receives the warning that the server did not apply paused, and
	// the register's own warnings.
	warn io.Writer
	// shown is the warnings the preflight's dry run already printed, which
	// the register's answer repeats and the deploy does not print again.
	shown []string
	// build is where the version was built, sent with the register
	// (#1702); its zero value sends nothing.
	build domain.BuildInfo
	// retryWaits are the waits before each retry of a register that got no
	// answer or a gateway error (#2820); nil is registerRetryWaits.
	retryWaits []time.Duration
	// expectedCurrent is the current version the deploy read, nil for none
	// read (#2816).
	expectedCurrent *string
}

// registerAnswer is the part of the register response the deploy reports.
// IsPaused and DagCreated are nil from a server that does not report them.
type registerAnswer struct {
	SpecHash   string `json:"spec_hash"`
	IsPaused   *bool  `json:"is_paused"`
	DagCreated *bool  `json:"dag_created"`
	// Current says whether the registered content is the DAG's current
	// version, and CurrentVersion names that version (#2830); nil and ""
	// from an older server.
	Current        *bool  `json:"current"`
	CurrentVersion string `json:"current_version"`
	// Execution is where each task runs (#1707); nil from an older server.
	Execution *executionSummary `json:"execution"`
	// Warnings is what the register let through with a warning (#1703).
	Warnings []string `json:"warnings"`
}

// printNewWarnings prints on w each of the server's warnings that is not in
// shown, the ones already printed.
func printNewWarnings(w io.Writer, warnings, shown []string) {
	if w == nil {
		return
	}
	for _, msg := range warnings {
		if !slices.Contains(shown, msg) {
			//nolint:errcheck // advisory: the register succeeded
			fmt.Fprintf(w, "warning: the server: %s\n", msg)
		}
	}
}

// warnPausedIgnored warns when --paused or --active was asked and the answer
// does not show it applied: a server from before the is_paused parameter
// registers without it.
func warnPausedIgnored(w io.Writer, asked, got *bool) {
	if asked == nil || w == nil || (got != nil && *got == *asked) {
		return
	}
	flag := "--active"
	if *asked {
		flag = "--paused"
	}
	//nolint:errcheck // advisory: the register succeeded either way
	fmt.Fprintf(w, "warning: the server did not confirm %s (is_paused); it may predate the parameter. Check the DAG's state, and set it with `dexaflow admin dags pause|unpause`.\n", flag)
}

// reportUnchanged reports a register answered 200: the server already had
// this exact content as version, and registered nothing. Content an older
// version holds is an error, since nothing that runs changed; a server that
// does not say whether the version is current gets the warning that it may
// not be. tail is printed after the line.
func reportUnchanged(out io.Writer, dagID, version string, answer registerAnswer, tail string) error {
	switch {
	case answer.Current == nil || (!*answer.Current && answer.CurrentVersion == ""):
		// An older server, or a DAG with no current version to name.
		_, err := fmt.Fprintf(out,
			"warning: %s was already registered as version %s with this exact content; nothing new was registered, and it may not be the current version\n%s",
			dagID, version, tail)
		return err
	case !*answer.Current:
		return fmt.Errorf("%s content matches version %s, which is not the current version (%s): nothing new was registered and nothing that runs changed. "+
			"To make it current again, run `dexaflow rollback %s --to %s`; to register this content again as a new version, pass --dag-version <new-label>",
			dagID, version, answer.CurrentVersion, dagID, version)
	}
	_, err := fmt.Fprintf(out, "%s was already registered as version %s with this exact content, and it is the current version; nothing new was registered\n%s",
		dagID, version, tail)
	return err
}

// registerDeployedDAG re-pins the compiled dag.json to the pushed image's digest
// and registers it with the control plane, then prints a per-phase summary. It
// is split from runDeploy so the post-build flow (which needs no builder) is
// unit-testable against a fake control plane.
func registerDeployedDAG(ctx context.Context, out io.Writer, r registerRequest) (deployResult, error) {
	data, rerr := os.ReadFile(r.output) //nolint:gosec // output path is operator-controlled (the DAG dir).
	if rerr != nil {
		return deployResult{}, fmt.Errorf("reading %s: %w", r.output, rerr)
	}
	repinned, perr := repinImageInSpec(data, r.digestRef)
	if perr != nil {
		return deployResult{}, perr
	}
	if werr := os.WriteFile(r.output, repinned, 0o600); werr != nil {
		return deployResult{}, fmt.Errorf("writing %s: %w", r.output, werr)
	}
	var spec domain.DAGSpec
	if jerr := json.Unmarshal(repinned, &spec); jerr != nil {
		return deployResult{}, fmt.Errorf("parsing compiled dag.json: %w", jerr)
	}
	post := versionPost{serverURL: r.serverURL, token: r.token, dagID: spec.DagID, spec: repinned, paused: r.paused, expectedCurrent: r.expectedCurrent}
	if !r.build.IsZero() {
		post.build = &r.build
	}
	status, header, raw, landed, uerr := sendRegister(ctx, r, spec.DagID, post)
	if landed {
		return landedResult(ctx, out, r, spec.DagID)
	}
	if uerr != nil {
		return deployResult{}, uerr
	}
	if err := deployViaIssuerError(r.serverURL, status, header, raw); err != nil {
		return deployResult{}, err
	}
	if moved, ok := movedCurrentVersion(status, header); ok {
		return deployResult{}, overtakenError(spec.DagID, r.version, moved, apiStatusError(status, raw))
	}
	if status >= http.StatusMultipleChoices {
		return deployResult{}, versionConflictHint(apiStatusError(status, raw), r.version, r.origin)
	}

	var answer registerAnswer
	_ = json.Unmarshal(raw, &answer) //nolint:errcheck // an older server's body may say less; the register itself succeeded
	uploadDbtManifests(ctx, r.warn, r.serverURL, r.token, spec.DagID, r.output, raw)
	warnPausedIgnored(r.warn, r.paused, answer.IsPaused)
	printNewWarnings(r.warn, answer.Warnings, r.shown)
	extras := readServerExtras(raw)
	res := deployResult{DagID: spec.DagID, Version: r.version, Image: r.digestRef, Digest: digestOf(r.digestRef),
		SpecHash: answer.SpecHash, IsPaused: answer.IsPaused, Created: status == http.StatusCreated,
		DagCreated: answer.DagCreated != nil && *answer.DagCreated, Status: deployStatusRegistered, Execution: answer.Execution,
		Links: extras.Links, Checks: extras.Checks}
	if status == http.StatusOK {
		// 200 rather than 201: the server already had this exact spec and made
		// no version. Reached when the pre-check was skipped (--force) or could
		// not be made, so the label may not be the current version.
		res.Status = deployStatusUnchanged
		return res, reportUnchanged(out, spec.DagID, r.version, answer, executionLines(answer.Execution)+extras.lines())
	}
	_, werr := fmt.Fprintf(out,
		"Deployed %s -> %s\n  image %s\n  registered version %s\n%s%s", spec.DagID, r.serverURL, r.digestRef, r.version, executionLines(answer.Execution), extras.lines())
	return res, werr
}
