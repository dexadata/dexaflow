package logs

// The listening side of the Postgres live tail: it holds a dedicated
// connection, so it is exercised by the integration tests against a real
// server rather than by the unit coverage floor (see scripts/coverage-gate.sh).

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// Start runs the listening connection and the follower refresh until ctx
// ends.
func (t *PostgresTailer) Start(ctx context.Context) {
	go t.runListener(ctx)
	go t.runRefresh(ctx)
}

// runRefresh keeps the replica's follower rows alive and removes the rows
// of replicas that stopped refreshing.
func (t *PostgresTailer) runRefresh(ctx context.Context) {
	tick := time.NewTicker(followerRefresh)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			t.rowMu.Lock()
			err := t.follow(ctx, t.channels())
			t.rowMu.Unlock()
			if err != nil {
				slog.Warn("live log tail: refreshing followers failed", "error", err)
			}
			if _, err := t.db.Exec(ctx, `DELETE FROM log_tail_followers WHERE expires_at <= now()`); err != nil {
				slog.Debug("live log tail: sweeping expired followers failed", "error", err)
			}
			t.sampleNotifyQueue(ctx)
		}
	}
}

// sampleNotifyQueue hands pg_notification_queue_usage() to the observer. A
// full queue makes every live tail publish fail, and the queue fills when a
// listening session somewhere stops reading.
func (t *PostgresTailer) sampleNotifyQueue(ctx context.Context) {
	if t.observer == nil {
		return
	}
	var usage float64
	if err := t.db.QueryRow(ctx, `SELECT pg_notification_queue_usage()`).Scan(&usage); err != nil {
		slog.Debug("live log tail: reading the NOTIFY queue usage failed", "error", err)
		return
	}
	t.observer.NotifyQueueUsage(usage)
}

// runListener holds the listening connection until ctx ends, opening it
// again after a failure and LISTENing again on every followed channel.
func (t *PostgresTailer) runListener(ctx context.Context) {
	for ctx.Err() == nil {
		err := t.serve(ctx)
		if ctx.Err() != nil {
			return
		}
		slog.Warn("live log tail: the listening connection failed; reconnecting", "error", err)
		if t.observer != nil {
			t.observer.ListenReconnected()
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(pgTailerReconnect):
		}
	}
}

// serve runs one listening connection: it LISTENs on what is followed and
// UNLISTENs from what no longer is, waits for notifications until woken to
// reconcile again, checks the connection when nothing arrived for
// listenPingEvery, and returns when the connection fails.
func (t *PostgresTailer) serve(ctx context.Context) error {
	pc, err := t.listen.Acquire(ctx)
	if err != nil {
		t.answerWaiters(err)
		return fmt.Errorf("acquiring the listening connection: %w", err)
	}
	conn := pc.Conn()
	defer func() {
		// A connection that failed, or that was left listening, is not given
		// back for reuse.
		_ = conn.Close(context.WithoutCancel(ctx)) //nolint:errcheck // closing a broken connection
		pc.Release()
	}()
	listening := make(map[string]bool)
	needSync := true
	for {
		if needSync {
			err := t.reconcile(ctx, conn, listening)
			t.answerWaiters(err)
			if err != nil {
				return err
			}
		}
		n, woke, timedOut, err := t.wait(ctx, conn)
		needSync = woke
		if err == nil {
			t.dispatch(n.Channel, n.Payload)
			continue
		}
		if ctx.Err() != nil || conn.IsClosed() {
			return fmt.Errorf("waiting for notifications: %w", err)
		}
		if woke {
			continue
		}
		if !timedOut {
			return fmt.Errorf("waiting for notifications: %w", err)
		}
		pctx, done := context.WithTimeout(ctx, listenTimeout)
		_, perr := conn.Exec(pctx, "SELECT 1")
		done()
		if perr != nil {
			return fmt.Errorf("checking the listening connection: %w", perr)
		}
	}
}

// wait waits for one notification, at most listenPingEvery. It reports
// whether a wake arrived meanwhile (the caller reconciles before it waits
// again) and whether the wait timed out.
func (t *PostgresTailer) wait(ctx context.Context, conn *pgx.Conn) (n *pgconn.Notification, woke, timedOut bool, err error) {
	wctx, stop := context.WithTimeout(ctx, listenPingEvery)
	var wakeSeen atomic.Bool
	exited := make(chan struct{})
	go func() {
		defer close(exited)
		select {
		case <-t.wake:
			wakeSeen.Store(true)
			stop()
		case <-wctx.Done():
		}
	}()
	n, err = conn.WaitForNotification(wctx)
	timedOut = errors.Is(wctx.Err(), context.DeadlineExceeded)
	stop()
	<-exited
	return n, wakeSeen.Load(), timedOut, err
}

// reconcile makes the connection listen on exactly the followed channels.
func (t *PostgresTailer) reconcile(ctx context.Context, conn *pgx.Conn, listening map[string]bool) error {
	want := make(map[string]bool)
	for _, c := range t.channels() {
		want[c] = true
		if !listening[c] {
			if _, err := conn.Exec(ctx, "LISTEN "+pgx.Identifier{c}.Sanitize()); err != nil {
				return fmt.Errorf("listening on %s: %w", c, err)
			}
			listening[c] = true
		}
	}
	for c := range listening {
		if !want[c] {
			if _, err := conn.Exec(ctx, "UNLISTEN "+pgx.Identifier{c}.Sanitize()); err != nil {
				return fmt.Errorf("unlistening from %s: %w", c, err)
			}
			delete(listening, c)
		}
	}
	return nil
}
