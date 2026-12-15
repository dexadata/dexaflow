package api

import (
	"context"
	"runtime"
	"testing"
)

// TestPasswordCheckSlotsBoundConcurrentChecks: the slots hold
// passwordCheckSlotsPerCPU checks per CPU; one more waits, and gives up when
// its request ends; a released slot is taken again.
func TestPasswordCheckSlotsBoundConcurrentChecks(t *testing.T) {
	s := newPasswordCheckSlots()
	n := passwordCheckSlotsPerCPU * runtime.GOMAXPROCS(0)
	if cap(s) != n {
		t.Fatalf("slots = %d, want %d", cap(s), n)
	}
	for i := 0; i < n; i++ {
		if !s.acquire(context.Background()) {
			t.Fatalf("slot %d refused while free", i)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if s.acquire(ctx) {
		t.Fatal("a check past the bound must wait, and give up when its request ends")
	}
	s.release()
	if !s.acquire(context.Background()) {
		t.Fatal("a released slot must be taken again")
	}
}
