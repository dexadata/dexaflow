package storage

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/readroute"
)

func TestReplicaFallback(t *testing.T) {
	cases := []struct {
		err  error
		want string
	}{
		{fmt.Errorf("listing: %w", &pgconn.ConnectError{}), FallbackUnreachable},
		{&pgconn.PgError{Code: "40001"}, FallbackRecovery},
		{fmt.Errorf("x: %w", &pgconn.PgError{Code: "57P01"}), FallbackRecovery},
		{fmt.Errorf("run r1: %w", domain.ErrNotFound), FallbackNotFound},
		{&pgconn.PgError{Code: "42P01"}, ""},
		{errors.New("boom"), ""},
	}
	for _, c := range cases {
		if got := replicaFallback(c.err); got != c.want {
			t.Errorf("replicaFallback(%v) = %q, want %q", c.err, got, c.want)
		}
	}
}

// route goes to the primary for a context marked readroute.Primary, retries there
// on a fallback error, cools down after an unreachable replica, and does not
// retry a canceled request.
func TestReadRoutedRoute(t *testing.T) {
	primary, replica := &Repository{}, &Repository{}
	r := &ReadRouted{Repository: primary, reads: replica}
	var reasons []string
	r.SetFallbackObserver(func(reason string, _ error) { reasons = append(reasons, reason) })
	var calls []*Repository
	failReplica := func(err error) func(*Repository) error {
		return func(repo *Repository) error {
			calls = append(calls, repo)
			if repo == replica {
				return err
			}
			return nil
		}
	}

	ctx := context.Background()
	if err := r.route(readroute.Primary(ctx), failReplica(nil)); err != nil || len(calls) != 1 || calls[0] != primary {
		t.Fatalf("a readroute.Primary context must read the primary only, calls=%v err=%v", calls, err)
	}

	calls = nil
	if err := r.route(ctx, failReplica(domain.ErrNotFound)); err != nil || len(calls) != 2 || calls[1] != primary {
		t.Fatalf("a not found on the replica must be retried on the primary, calls=%v err=%v", calls, err)
	}

	calls = nil
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if err := r.route(canceled, failReplica(context.Canceled)); err == nil || len(calls) != 1 {
		t.Fatalf("a canceled request must not be retried, calls=%v err=%v", calls, err)
	}

	calls = nil
	if err := r.route(ctx, failReplica(&pgconn.ConnectError{})); err != nil || len(calls) != 2 {
		t.Fatalf("an unreachable replica must fall back, calls=%v err=%v", calls, err)
	}
	calls = nil
	if err := r.route(ctx, failReplica(nil)); err != nil || len(calls) != 1 || calls[0] != primary {
		t.Fatalf("after an unreachable replica reads must cool down on the primary, calls=%v", calls)
	}
	if want := []string{FallbackNotFound, FallbackUnreachable}; fmt.Sprint(reasons) != fmt.Sprint(want) {
		t.Errorf("fallback reasons = %v, want %v", reasons, want)
	}
}
