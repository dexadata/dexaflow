package cli

import (
	"net/http"
	"strings"
	"testing"
)

// TestDeploySendsTheCurrentVersionItRead (#2816): the register carries the
// current version the pre-check read, so a deploy that a newer one overtook
// is refused instead of replacing it; --force, which reads nothing, sends no
// expectation.
func TestDeploySendsTheCurrentVersionItRead(t *testing.T) {
	fake := &deployServer{current: "c-old", registered: []string{"c-old"}}
	if _, out, _, _, err := deployTo(t, fake); err != nil {
		t.Fatalf("deploy: %v\n%s", err, out)
	}
	if len(fake.regExpected) != 1 || fake.regExpected[0] != "c-old" {
		t.Errorf("expected_current_version = %q, want [c-old]", fake.regExpected)
	}
	forced := &deployServer{current: "c-old", registered: []string{"c-old"}}
	if _, out, _, _, err := deployTo(t, forced, "--force"); err != nil {
		t.Fatalf("deploy --force: %v\n%s", err, out)
	}
	if len(forced.regExpected) != 1 || forced.regExpected[0] != "-" {
		t.Errorf("--force sent expected_current_version = %q, want none", forced.regExpected)
	}
}

// TestDeployOvertakenByANewerDeploySaysWhoWon (#2816): the 409 names the
// version that is current now and how to deploy again, without the version
// label explanation of a label clash.
func TestDeployOvertakenByANewerDeploySaysWhoWon(t *testing.T) {
	fake := &deployServer{current: "c-old", registered: []string{"c-old"}, movedTo: "c-new"}
	_, out, _, _, err := deployTo(t, fake)
	if err == nil {
		t.Fatalf("an overtaken deploy must fail:\n%s", out)
	}
	msg := err.Error()
	if !strings.Contains(msg, "c-new") || !strings.Contains(msg, "deploy again") {
		t.Errorf("err = %q, want it to name c-new and say to deploy again", msg)
	}
	if strings.Contains(msg, "hashed inputs") {
		t.Errorf("err = %q carries the label clash explanation", msg)
	}
}

// TestFirstDeploySendsThatNoVersionIsCurrent (#2816): the check of a DAG the
// server does not have yet reads "no current version", and the register
// carries that, so of two first deploys racing the slower is refused instead
// of replacing the other.
func TestFirstDeploySendsThatNoVersionIsCurrent(t *testing.T) {
	fake := &deployServer{status: http.StatusNotFound}
	if _, out, _, _, err := deployTo(t, fake); err != nil {
		t.Fatalf("deploy: %v\n%s", err, out)
	}
	if len(fake.regExpected) != 1 || fake.regExpected[0] != "" {
		t.Errorf("expected_current_version = %q, want [\"\"] (no version current)", fake.regExpected)
	}
}
