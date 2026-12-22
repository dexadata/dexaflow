package agent

import (
	"errors"

	"golang.org/x/sys/unix"
)

// leaderExited is closed once the process pid has exited, without reaping
// it, so cmd.Wait still collects its status. An error (ECHILD after Wait has
// reaped it) also counts as exited.
func leaderExited(pid int) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		var info unix.Siginfo
		for {
			err := unix.Waitid(unix.P_PID, pid, &info, unix.WEXITED|unix.WNOWAIT, nil)
			if !errors.Is(err, unix.EINTR) {
				return
			}
		}
	}()
	return done
}

// leaderExitObservable says leaderExited reports the exit here.
const leaderExitObservable = true
