package api

import (
	"context"
	"runtime"
)

// passwordCheckSlotsPerCPU bounds how many password checks run at once per
// CPU. A check is a bcrypt comparison at cost 12, tens of milliseconds of one
// core, so a burst of sign-ins, from users or from someone guessing from many
// addresses, could otherwise take every core of the API and stall the
// requests that need none (#2681). Waiting is cheaper than the check: a slot
// frees within one comparison.
const passwordCheckSlotsPerCPU = 2

// passwordCheckSlots is a semaphore for password checks.
type passwordCheckSlots chan struct{}

func newPasswordCheckSlots() passwordCheckSlots {
	return make(passwordCheckSlots, passwordCheckSlotsPerCPU*runtime.GOMAXPROCS(0))
}

// acquire waits for a slot, and reports false when ctx ends first.
func (s passwordCheckSlots) acquire(ctx context.Context) bool {
	select {
	case s <- struct{}{}:
		return true
	case <-ctx.Done():
		return false
	}
}

// release frees the slot acquire took.
func (s passwordCheckSlots) release() { <-s }
