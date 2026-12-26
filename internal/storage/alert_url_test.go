package storage

import (
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgtype"
)

// TestAlertURLFallsBackToAURLHost pins the Composer-shaped alert connection: an
// http connection whose host is the whole webhook URL and whose password is
// empty. The alerts: block used to refuse it with "has no secret", so the same
// connection could not serve both a Python callback and the native alert.
func TestAlertURLFallsBackToAURLHost(t *testing.T) {
	r := &Repository{}
	const host = "https://chat.googleapis.com/v1/spaces/AAA/messages?key=k1&token=t1"
	got, err := r.alertURL(pgtype.UUID{}, "chat", nil, host)
	if err != nil || got != host {
		t.Fatalf("alertURL = %q, %v; want the host %q", got, err, host)
	}
	empty := ""
	if got, err := r.alertURL(pgtype.UUID{}, "chat", &empty, host); err != nil || got != host {
		t.Fatalf("empty password: alertURL = %q, %v; want the host", got, err)
	}
	for _, h := range []string{"", "chat.googleapis.com", "ftp://x"} {
		if _, err := r.alertURL(pgtype.UUID{}, "chat", nil, h); err == nil || !strings.Contains(err.Error(), "chat") {
			t.Errorf("host %q: want an error naming the connection, got %v", h, err)
		}
	}
}
