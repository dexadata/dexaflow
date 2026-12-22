//go:build !linux

package agent

// leaderExited returns a channel that is never closed where waitid with
// WNOWAIT is not available: the group is then killed when the grace passes or
// when Wait returns, as before (#2854).
func leaderExited(int) <-chan struct{} { return nil }

const leaderExitObservable = false
