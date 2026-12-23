package cli

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

// TestMakeDeleteDagRemintsToken: the deregister callback mints a FRESH token on
// every call. A long-running Lite would otherwise reuse the one token it minted at
// startup, which expires after an hour — silently breaking hot-reload registration
// (#407). The HTTP call fails here (no server), but the mint must still happen per
// call.
func TestMakeDeleteDagRemintsToken(t *testing.T) {
	t.Parallel()
	var calls int
	del := makeDeleteDag(func() string { calls++; return "" }, "http://127.0.0.1:0", t.TempDir(), func(string, ...any) {})
	_ = del("a")
	_ = del("b")
	if calls != 2 {
		t.Errorf("token minted %d times across 2 deregisters, want 2 (fresh per call, #407)", calls)
	}
}

// TestMakeBootReconcileMintsToken: the boot reconcile mints a fresh token when it
// runs, rather than capturing one — same #407 guard, on the reconcile path. (The
// control plane is unreachable here, so the fetches fail and reconcile no-ops, but
// the token must still be minted at the top of the pass.)
func TestMakeBootReconcileMintsToken(t *testing.T) {
	t.Parallel()
	var calls int
	boot := makeBootReconcile(
		func() string { calls++; return "" },
		"http://127.0.0.1:0", t.TempDir(), set("a"),
		func(string) error { return nil },
		func(string, ...any) {},
	)
	_ = boot()
	if calls != 1 {
		t.Errorf("boot reconcile minted %d tokens, want 1 (fresh per boot, #407)", calls)
	}
}

// TestMakeDeleteDagTreatsAnAlreadyGoneDagAsRemoved: when the user deregistered
// a DAG by hand and then deleted its folder, the watcher's deregister got a 404
// and counted it as a failure, so it retried on every save and logged an
// error for a DAG that was already gone. A 404 now means the DAG is removed;
// any other refusal (a 409 while a task runs) still fails, so the next tick
// retries.
func TestMakeDeleteDagTreatsAnAlreadyGoneDagAsRemoved(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		status  int
		wantErr bool
	}{
		{http.StatusNoContent, false},
		{http.StatusNotFound, false},
		{http.StatusConflict, true},
		{http.StatusForbidden, true},
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(tc.status)
		}))
		del := makeDeleteDag(func() string { return "" }, srv.URL, t.TempDir(), func(string, ...any) {})
		err := del("gone")
		srv.Close()
		if (err != nil) != tc.wantErr {
			t.Errorf("deregister answered %d: err = %v, want error %v", tc.status, err, tc.wantErr)
		}
	}
}
