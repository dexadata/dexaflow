package agentrpc

import (
	"strings"
	"testing"
)

// A bootstrap warm worker identity names its pool and is new each time, and
// only an identity of that pool is taken for one.
func TestBootstrapWarmWorkerIDNamesItsPool(t *testing.T) {
	a, b := BootstrapWarmWorkerID("ver-1"), BootstrapWarmWorkerID("ver-1")
	if a == b {
		t.Errorf("two bootstrap identities are both %q, want a new one each time", a)
	}
	if !strings.HasPrefix(a, "warm-ver-1-") {
		t.Errorf("identity %q does not name pool ver-1", a)
	}
	if !IsBootstrapWarmWorkerID(a, "ver-1") {
		t.Errorf("%q is not taken for a bootstrap identity of its own pool", a)
	}
	if IsBootstrapWarmWorkerID(a, "ver-2") {
		t.Errorf("%q is taken for a bootstrap identity of another pool", a)
	}
}

// A heartbeat names an attempt it lists as running or as held, and no other.
func TestWorkerHeartbeatNamesItsAttempts(t *testing.T) {
	run := AttemptKey{RunID: "r", TaskID: "a", TryNumber: 1, AttemptEpoch: 1}
	held := AttemptKey{RunID: "r", TaskID: "b", TryNumber: 2, AttemptEpoch: 1}
	hb := WorkerHeartbeat{Running: []AttemptKey{run}, Pending: []AttemptKey{held}}
	if !hb.Names(run) || !hb.Names(held) {
		t.Error("a heartbeat does not name an attempt it lists")
	}
	if hb.Names(AttemptKey{RunID: "r", TaskID: "a", TryNumber: 2, AttemptEpoch: 1}) {
		t.Error("a heartbeat names another try of an attempt it lists")
	}
	if (WorkerHeartbeat{}).Names(run) {
		t.Error("an empty heartbeat names an attempt")
	}
}
