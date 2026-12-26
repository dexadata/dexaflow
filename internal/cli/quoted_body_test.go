package cli

import (
	"strings"
	"testing"
)

// TestQuotedBodyKeepsAProblemDetailWhole (#2830): an error page is cut, but
// the detail of a problem+json answer is the server's reason, such as a long
// spec validation error, and is kept whole.
func TestQuotedBodyKeepsAProblemDetailWhole(t *testing.T) {
	t.Parallel()
	detail := strings.Repeat("task t1: field x is invalid; ", 200)
	got := quotedBody([]byte(`{"type":"about:blank","title":"Bad Request","status":400,"detail":"` + detail + `"}`))
	if !strings.Contains(got, detail) || strings.Contains(got, "bytes more") {
		t.Errorf("a problem detail of %d bytes was cut: %d bytes quoted", len(detail), len(got))
	}
	page := strings.Repeat("<p>error</p>", 1000)
	if got := quotedBody([]byte(page)); len(got) > maxQuotedBody+64 || !strings.Contains(got, "bytes more") {
		t.Errorf("an HTML page of %d bytes was quoted as %d bytes", len(page), len(got))
	}
	huge := strings.Repeat("y", 64<<10)
	if got := quotedBody([]byte(`{"title":"x","detail":"` + huge + `"}`)); len(got) > maxQuotedProblem+256 {
		t.Errorf("a problem detail of %d bytes was quoted as %d bytes, want it capped", len(huge), len(got))
	}
}
