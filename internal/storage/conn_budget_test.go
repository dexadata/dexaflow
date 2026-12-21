package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"github.com/jackc/pgx/v5"
	"log/slog"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

// reservedSlotsError is what a small managed Postgres (Cloud SQL db-f1-micro,
// max_connections 25) answers once every non-reserved slot is taken: the exact
// failure from #1088, where two replicas at the chart default asked for more
// connections than the server has.
func reservedSlotsError() *pgconn.PgError {
	return &pgconn.PgError{
		Severity:            "FATAL",
		SeverityUnlocalized: "FATAL",
		Code:                "53300",
		Message:             `remaining connection slots are reserved for roles with privileges of the "pg_use_reserved_connections" role`,
		File:                "postinit.c",
		Routine:             "InitPostgres",
	}
}

// TestExplainConnBudgetNamesTheSetting: SQLSTATE 53300 at boot used to read as
// a database problem ("remaining connection slots are reserved"), and nothing
// in it pointed at database.max_open_conns times the replica count. The boot
// error must name the setting, its effective value and the per-replica
// arithmetic, so the operator lowers the pool instead of hunting for a leak.
func TestExplainConnBudgetNamesTheSetting(t *testing.T) {
	pgErr := reservedSlotsError()
	boot := fmt.Errorf("postgres unreachable after 30s: %w", pgErr)

	got := explainConnBudget(boot, 20)
	if got == nil {
		t.Fatal("explainConnBudget returned nil for a 53300 error")
	}
	msg := got.Error()
	for _, want := range []string{
		"SQLSTATE 53300",
		"database.max_open_conns",
		"database.maxOpenConns",
		"max_open_conns=20",
		"+ 3",
		"replica",
		"max_connections",
		"postgres unreachable after 30s",
	} {
		if !strings.Contains(msg, want) {
			t.Errorf("boot error must mention %q; got:\n%s", want, msg)
		}
	}
	if !errors.Is(got, boot) {
		t.Error("the explained error must wrap the original boot error")
	}
	var unwrapped *pgconn.PgError
	if !errors.As(got, &unwrapped) || unwrapped.Code != "53300" {
		t.Error("the Postgres error must stay reachable with errors.As")
	}
}

// TestExplainConnBudgetCoversTooManyClients: stock Postgres reports the same
// SQLSTATE as "sorry, too many clients already" when no reserved slots are
// configured. Same cause, same explanation.
func TestExplainConnBudgetCoversTooManyClients(t *testing.T) {
	pgErr := &pgconn.PgError{Severity: "FATAL", Code: "53300", Message: "sorry, too many clients already"}
	got := explainConnBudget(pgErr, 8)
	if got == nil || !strings.Contains(got.Error(), "max_open_conns=8") {
		t.Fatalf("too many clients must be explained with the effective pool size; got: %v", got)
	}
}

// TestExplainConnBudgetCoversRoleConnectionLimit: a per-role CONNECTION LIMIT
// (common on managed providers) is reported with the same SQLSTATE. Raising
// max_connections would not help there, so the explanation must name the role
// and database limits as well.
func TestExplainConnBudgetCoversRoleConnectionLimit(t *testing.T) {
	pgErr := &pgconn.PgError{Severity: "FATAL", Code: "53300", Message: `too many connections for role "dexaflow"`}
	got := explainConnBudget(pgErr, 6)
	if got == nil {
		t.Fatal("explainConnBudget returned nil for a 53300 error")
	}
	for _, want := range []string{"max_open_conns=6", "CONNECTION LIMIT", "max_connections"} {
		if !strings.Contains(got.Error(), want) {
			t.Errorf("role limit error must mention %q; got:\n%s", want, got)
		}
	}
}

// TestExplainConnBudgetLeavesOtherErrorsAlone: a wrong password or an
// unreachable host has nothing to do with the pool size, and saying otherwise
// would send the operator after the wrong knob.
func TestExplainConnBudgetLeavesOtherErrorsAlone(t *testing.T) {
	authErr := fmt.Errorf("postgres unreachable after 30s: %w",
		&pgconn.PgError{Severity: "FATAL", Code: "28P01", Message: "password authentication failed"})
	plain := errors.New("dial tcp 10.0.0.5:5432: connect: connection refused")

	for _, err := range []error{authErr, plain} {
		if got := explainConnBudget(err, 20); got != err { //nolint:errorlint // identity is the contract
			t.Errorf("non-53300 error must be returned unchanged; got: %v", got)
		}
	}
	if got := explainConnBudget(nil, 20); got != nil {
		t.Errorf("nil must stay nil; got: %v", got)
	}
}

// fakeSlots answers availableConnSlots with a fixed number, or an error.
type fakeSlots struct {
	slots int
	err   error
}

func (f fakeSlots) QueryRow(context.Context, string, ...any) pgx.Row { return f }

func (f fakeSlots) Scan(dest ...any) error {
	if f.err != nil {
		return f.err
	}
	*(dest[0].(*int)) = f.slots
	return nil
}

// TestWarnConnBudget (#1620 M-23): the pools of one process are summed, the
// scheduler and agent pools included, and boot warns when twice that does not
// fit the server's slots; a failed lookup stays quiet.
func TestWarnConnBudget(t *testing.T) {
	ceiling := processConnCeiling(DatabaseOptions{SchedulerMaxConns: 10, AgentMaxConns: 5}, 25)
	if want := 25 + perPodExtraConns + 15; ceiling != want {
		t.Fatalf("ceiling = %d, want %d", ceiling, want)
	}
	for name, tc := range map[string]struct {
		q    fakeSlots
		warn bool
	}{
		"fits twice":     {fakeSlots{slots: 2 * ceiling}, false},
		"fits only once": {fakeSlots{slots: 2*ceiling - 1}, true},
		"lookup refused": {fakeSlots{err: errors.New("permission denied")}, false},
	} {
		t.Run(name, func(t *testing.T) {
			var buf bytes.Buffer
			warnConnBudget(context.Background(), tc.q, ceiling, slog.New(slog.NewTextHandler(&buf, nil)))
			if got := strings.Contains(buf.String(), "level=WARN"); got != tc.warn {
				t.Errorf("warned = %v, want %v:\n%s", got, tc.warn, buf.String())
			}
		})
	}
}
