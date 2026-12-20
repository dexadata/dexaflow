package agent

import (
	"log/slog"
	"os"
	"strconv"
)

// ParentPIDEnv names the pid of the server that started the agent. Lite's
// subprocess executor sets it so the agent can tell when that server is gone
// (#2630); a pod never carries it.
const ParentPIDEnv = "DEXAFLOW_AGENT_PARENT_PID"

// ParentWatcherFromEnv returns a Runner.ParentGone for the pid named by
// ParentPIDEnv, or nil when it is unset, malformed, or not this process's
// parent at startup (a wrapper between the server and the agent).
func ParentWatcherFromEnv(getenv func(string) string) func() bool {
	pid, err := strconv.Atoi(getenv(ParentPIDEnv))
	if err != nil {
		return nil
	}
	gone, ok := parentWatcher(pid, os.Getppid)
	if !ok {
		// The server died before the agent started, or something stands
		// between them: the agent's reports then retry without this bound.
		slog.Info("not watching the server that started this agent: it is not this process's parent",
			"server_pid", pid, "parent_pid", os.Getppid())
		return nil
	}
	return gone
}

// parentWatcher returns a function that reads true once getppid no longer
// answers pid: the parent exited and the agent was re-parented (to init or a
// subreaper). Comparing parent pids, rather than probing pid, cannot be fooled
// by another process reusing the server's pid. ok is false when pid is not
// the parent to begin with.
func parentWatcher(pid int, getppid func() int) (gone func() bool, ok bool) {
	if pid <= 0 || getppid() != pid {
		return nil, false
	}
	return func() bool { return getppid() != pid }, true
}
