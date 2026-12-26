package cli

import (
	"context"
	"fmt"
	"io"
)

// checkDeployFollow validates --follow and --timeout before anything is
// built. Deploy registers only, so --follow needs --trigger; and one exit code
// reports one run, so --follow does not combine with --all.
func checkDeployFollow(o deployOptions) error {
	switch {
	case o.follow && !o.trigger:
		return fmt.Errorf("--follow needs --trigger: deploy only registers the DAG; add --trigger to start a run and follow it")
	case o.follow && o.all:
		return fmt.Errorf("--follow follows one run: deploy one DAG with --trigger --follow, or drop --follow with --all")
	}
	return checkFollowTimeout(o.follow, o.timeout)
}

// deployTrigger returns what deploy does once the DAG is registered (or found
// already current) when --trigger is set: start a run and, with --follow,
// follow it to its end. When the DAG is paused it says the run waits until the
// unpause. With --follow and no --timeout, off a terminal (a CI job), a
// paused DAG is refused before the trigger: its run would wait in queued and
// the follow would never end (#2825). On a terminal the follow waits, since
// the user can unpause from elsewhere or press Ctrl-C. It returns nil without
// --trigger.
func deployTrigger(ctx context.Context, out io.Writer, serverURL, token string, o deployOptions, interactive bool) func(dagID string) error {
	if !o.trigger {
		return nil
	}
	return func(dagID string) error {
		if o.follow && !interactive && o.timeout == 0 && dagPaused(ctx, serverURL, token, dagID) {
			return followPausedRefusal(dagID)
		}
		runID, err := triggerDeployRun(ctx, out, serverURL, token, dagID)
		if err != nil {
			return err
		}
		if !o.follow {
			// With --follow the follower prints this note in its header.
			return notePausedRun(ctx, out, serverURL, token, dagID)
		}
		return followWithSignals(ctx, out, followTarget{base: serverURL, token: token, dagID: dagID, runID: runID},
			followOptions{timeout: o.timeout})
	}
}

// followPausedRefusal is the error of deploy --trigger --follow on a paused
// DAG off a terminal: no run was started, and it says how to deploy so that
// the run starts, or how to bound the wait.
func followPausedRefusal(dagID string) error {
	return fmt.Errorf("%s is paused, so a run would wait in queued and --follow, with no --timeout, would never end; no run was started. "+
		"Deploy with --active to unpause it, unpause it first (dexaflow admin dags unpause %s), pass --timeout, or drop --follow", dagID, dagID)
}
