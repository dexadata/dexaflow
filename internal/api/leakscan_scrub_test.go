package api

import (
	"slices"
	"strings"
	"testing"
)

// pgLeaks are the database internals no error body may carry to a client. The
// severity prefixes are here because the disclosure class is wider than the one
// SQLSTATE #746 hardened: pgconn renders EVERY server error as
// "severity: message (SQLSTATE code)", so "ERROR:" catches an unmapped code
// whose number nobody thought to list (#961).
var pgLeaks = []string{"23505", "dag_versions_unique", "SQLSTATE", "ERROR:", "FATAL:"}

func TestLeakScanTargetIgnoresTheEchoedIdentifier(t *testing.T) {
	// The dag id and body from the observed failure, where the timestamp
	// itself contained 23505 and the response was correct.
	const dagID = "api_dup_1788792423505739498"
	body := `{"type":"about:blank","title":"conflict","status":409,` +
		`"detail":"inserting version: resource already exists",` +
		`"instance":"/api/v2/dags/` + dagID + `/versions"}`

	for _, leak := range pgLeaks {
		if strings.Contains(leakScanTarget(body, dagID), leak) {
			t.Errorf("scrubbed body still trips on %q, so a correct 409 fails the scan: %s",
				leak, leakScanTarget(body, dagID))
		}
	}
}

func TestLeakScanTargetStillSeesARealLeak(t *testing.T) {
	// Scrubbing must not blind the scan: the same id, but the server composed
	// the constraint name and SQLSTATE into the detail.
	const dagID = "api_dup_1788792423505739498"
	body := `{"title":"internal","status":500,` +
		`"detail":"inserting version: ERROR: duplicate key value violates ` +
		`unique constraint \"dag_versions_unique\" (SQLSTATE 23505)",` +
		`"instance":"/api/v2/dags/` + dagID + `/versions"}`

	// Assert against the tokens THIS fixture carries, not pgLeaks: iterating
	// the shared list would require every future addition to it to appear in
	// this hand-written body, so hardening the scan would turn the fast suite
	// red and the obvious "fix" would be to un-harden it.
	scrubbed := leakScanTarget(body, dagID)
	for _, leak := range []string{"23505", "dag_versions_unique", "SQLSTATE"} {
		if !strings.Contains(scrubbed, leak) {
			t.Errorf("scrubbing hid a real leak (%q) from the scan: %s", leak, scrubbed)
		}
	}
}

func TestLeakScanTargetIgnoresTheRequestID(t *testing.T) {
	// The request id the server generated in an observed failure: 32 random hex
	// digits that happened to contain 22021, the SQLSTATE the scan looks for, on
	// a 500 body that was entirely correct.
	const requestID = "0732e321329f1a422021e587c0a1b2c3"
	body := `{"type":"about:blank","title":"internal","status":500,` +
		`"detail":"registering version: internal error",` +
		`"instance":"/api/v2/dags/d/versions","request_id":"` + requestID + `"}`

	if scrubbed := leakScanTarget(body); strings.Contains(scrubbed, "22021") {
		t.Errorf("scrubbed body still trips on the request id, so a correct 500 fails the scan: %s", scrubbed)
	}
}

func TestLeakScanTargetScrubsOnlyTheRequestIDValue(t *testing.T) {
	// The request id is scrubbed by its field, not by its shape: the same
	// digits composed into the detail are still a leak.
	body := `{"title":"internal","status":500,` +
		`"detail":"upserting dag: ERROR: invalid byte sequence (SQLSTATE 22021)",` +
		`"request_id":"0732e321329f1a422021e587c0a1b2c3"}`

	scrubbed := leakScanTarget(body)
	for _, leak := range []string{"22021", "SQLSTATE", "ERROR:"} {
		if !strings.Contains(scrubbed, leak) {
			t.Errorf("scrubbing the request id hid a real leak (%q) from the scan: %s", leak, scrubbed)
		}
	}
	if strings.Contains(scrubbed, "0732e321329f1a422021e587c0a1b2c3") {
		t.Errorf("the request id survived the scrub: %s", scrubbed)
	}
}

// TestPgLeaksCoversTheKnownPgInternals guards the other direction. Deleting a
// token from pgLeaks makes every test above easier and silently weakens the
// integration assertion that consumes it, so the floor is pinned here.
func TestPgLeaksCoversTheKnownPgInternals(t *testing.T) {
	for _, want := range []string{"23505", "dag_versions_unique", "SQLSTATE", "ERROR:", "FATAL:"} {
		if !slices.Contains(pgLeaks, want) {
			t.Errorf("pgLeaks no longer covers %q; the 409 leak scan is weaker than it was", want)
		}
	}
}
