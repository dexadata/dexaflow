package storage

import (
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dexadata/dexaflow/internal/config"
)

// runtimeParams is the startup parameters of a pool config.
func runtimeParams(pc any) map[string]string {
	return pc.(*pgxpool.Config).ConnConfig.RuntimeParams
}

// TestPoolsNameTheirSessionsWithTheCapabilities: every pool of this release
// names its sessions dexaflow/<release> with the capabilities it handles, so
// the callback gate can tell a session of an older release apart from one of
// this release in pg_stat_activity (ADR 0113, section 6). A name the database
// URL sets is kept after the marker, and the whole name fits the 63 bytes
// Postgres keeps.
func TestPoolsNameTheirSessionsWithTheCapabilities(t *testing.T) {
	for _, tc := range []struct {
		name, url, keep string
	}{
		{"no name in the url", "postgres://u:p@localhost:5432/db", ""},
		{"a name in the url", "postgres://u:p@localhost:5432/db?application_name=billing-etl", ";app=billing-etl"},
		{"a long name in the url", "postgres://u:p@localhost:5432/db?application_name=" + strings.Repeat("x", 80), ";app=xxx"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfgs := map[string]func(config.DatabaseSection) (any, error){
				"main":   func(c config.DatabaseSection) (any, error) { return mainPoolConfig(c) },
				"small":  func(c config.DatabaseSection) (any, error) { return smallPoolConfig(c, 2) },
				"leader": func(c config.DatabaseSection) (any, error) { return leaderPoolConfig(c) },
			}
			for pool, build := range cfgs {
				pc, err := build(config.DatabaseSection{URL: tc.url})
				if err != nil {
					t.Fatal(err)
				}
				got := runtimeParams(pc)["application_name"]
				if !strings.HasPrefix(got, "dexaflow/") || !strings.Contains(got, ";caps=dag_callbacks") {
					t.Errorf("%s pool names its sessions %q; want dexaflow/<release>;caps=dag_callbacks", pool, got)
				}
				if tc.keep != "" && !strings.Contains(got, tc.keep) {
					t.Errorf("%s pool names its sessions %q; want the url's name kept (%s)", pool, got, tc.keep)
				}
				if len(got) > 63 {
					t.Errorf("%s pool name is %d bytes, more than Postgres keeps", pool, len(got))
				}
			}
		})
	}
}

// TestLeaderSessionNameCarriesTheTermAndTheCapabilities: a fenced leader's
// session keeps the dexaflow-leader/<term> name a newer leader ends it by
// (ADR 0106) and carries the capabilities, so the callback gate does not take
// it for an older release.
func TestLeaderSessionNameCarriesTheTermAndTheCapabilities(t *testing.T) {
	if got := leaderApplicationName("42"); got != "dexaflow-leader/42;caps=dag_callbacks" {
		t.Fatalf("leader session name = %q", got)
	}
}
