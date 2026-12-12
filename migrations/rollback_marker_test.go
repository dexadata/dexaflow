package migrations

import (
	"io/fs"
	"regexp"
	"strconv"
	"testing"
)

// firstMarkedVersion is the first migration whose down file must say how a
// rollback over it goes. The migrations before it shipped before the release
// body named a rollback class (#2671); scripts/release-notes.sh counts an
// unmarked down as restore, so they would only make a release look harsher.
const firstMarkedVersion = 64

// rollbackMarker matches the line scripts/release-notes.sh reads: a SQL
// comment `-- rollback: lossless` or `-- rollback: restore`.
var rollbackMarker = regexp.MustCompile(`(?mi)^\s*--\s*rollback:\s*(lossless|restore)\.?\s*$`)

// TestDownMigrationsDeclareTheirRollbackClass keeps the Rollback section of
// the release body honest: the class of a release is the most severe one its
// new migrations declare, and a down file that declares nothing reads as
// restore. Requiring the line makes the author decide, in review, whether
// undoing the migration loses data.
func TestDownMigrationsDeclareTheirRollbackClass(t *testing.T) {
	entries, err := fs.ReadDir(Files, ".")
	if err != nil {
		t.Fatalf("reading embedded migrations: %v", err)
	}
	down := regexp.MustCompile(`^(\d+)_.+\.down\.sql$`)
	for _, e := range entries {
		m := down.FindStringSubmatch(e.Name())
		if m == nil {
			continue
		}
		v, err := strconv.Atoi(m[1])
		if err != nil || v < firstMarkedVersion {
			continue
		}
		body, err := fs.ReadFile(Files, e.Name())
		if err != nil {
			t.Fatalf("reading %s: %v", e.Name(), err)
		}
		if !rollbackMarker.Match(body) {
			t.Errorf("%s: add a line `-- rollback: lossless` when running it loses no data the previous release had, or `-- rollback: restore` when undoing the migration needs the pre-upgrade backup", e.Name())
		}
	}
}

// TestRollbackMarkerMatchesWhatTheReleaseNotesRead pins the marker shapes the
// test accepts to the ones scripts/release-notes.sh classifies.
func TestRollbackMarkerMatchesWhatTheReleaseNotesRead(t *testing.T) {
	for _, tc := range []struct {
		in   string
		want bool
	}{
		{"-- rollback: lossless\nDROP TABLE x;", true},
		{"-- Rollback: Restore.", true},
		{"  --rollback: lossless", true},
		{"-- rollback: maybe", false},
		{"DROP TABLE x; -- rollback: lossless", false},
		{"-- no marker", false},
	} {
		if got := rollbackMarker.MatchString(tc.in); got != tc.want {
			t.Errorf("%q: matched %v, want %v", tc.in, got, tc.want)
		}
	}
}
