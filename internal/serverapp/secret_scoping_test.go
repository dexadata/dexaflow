package serverapp

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"

	"github.com/dexadata/dexaflow/internal/config"
)

func readerOf(policy string, found bool, err error) secretScopingDefaultReader {
	return func(context.Context) (string, bool, error) { return policy, found, err }
}

func TestResolveSecretScoping(t *testing.T) {
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	cases := []struct {
		name    string
		set     string
		edition string
		read    secretScopingDefaultReader
		want    string
	}{
		{"a set value wins", "off", "", readerOf("enforce", true, nil), "off"},
		{"new install default", "", "", readerOf("enforce", true, nil), "enforce"},
		// Since 0.7.0 (#3070) an install that had DAGs at migration 069 is
		// scoped too: the recorded permissive is only a reason to warn.
		{"upgraded install default", "", "", readerOf("permissive", true, nil), "enforce"},
		{"schema before 069", "", "", readerOf("", false, nil), "enforce"},
		{"unknown stored value", "", "", readerOf("bogus", true, nil), "enforce"},
		{"permissive set explicitly", "permissive", "", readerOf("permissive", true, nil), "permissive"},
		{"read error", "", "", readerOf("", false, errors.New("down")), "enforce"},
		{"local never reads the database", "", config.EditionLite, readerOf("enforce", true, nil), "permissive"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &config.ServerConfig{}
			cfg.Auth.SecretScoping = tc.set
			cfg.UI.Edition = tc.edition
			if err := resolveSecretScoping(context.Background(), cfg, tc.read, quiet); err != nil {
				t.Fatalf("resolve: %v", err)
			}
			if cfg.Auth.SecretScoping != tc.want {
				t.Fatalf("secret_scoping = %q, want %q", cfg.Auth.SecretScoping, tc.want)
			}
		})
	}
}

// An install that had DAGs at migration 069 ran permissive until 0.7.0 and
// runs enforce now (#3070): a DAG of it that reads secrets without declaring
// them receives none. Boot says so at WARN, with the command that lists those
// DAGs and the value that keeps the old behavior; a new install and a value
// the operator set say nothing at WARN.
func TestResolveSecretScopingWarnsWhenAnUpgradeMovesToEnforce(t *testing.T) {
	cases := []struct {
		name string
		set  string
		read secretScopingDefaultReader
		warn bool
	}{
		{"upgraded install", "", readerOf("permissive", true, nil), true},
		{"schema before 069", "", readerOf("", false, nil), true},
		{"new install", "", readerOf("enforce", true, nil), false},
		{"operator chose permissive", "permissive", readerOf("permissive", true, nil), false},
		{"operator chose enforce", "enforce", readerOf("permissive", true, nil), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var buf strings.Builder
			logger := slog.New(slog.NewTextHandler(&buf, nil))
			cfg := &config.ServerConfig{}
			cfg.Auth.SecretScoping = tc.set
			if err := resolveSecretScoping(context.Background(), cfg, tc.read, logger); err != nil {
				t.Fatalf("resolve: %v", err)
			}
			out := buf.String()
			warned := strings.Contains(out, "level=WARN")
			if warned != tc.warn {
				t.Fatalf("warned = %v, want %v; log:\n%s", warned, tc.warn, out)
			}
			if !tc.warn {
				return
			}
			for _, want := range []string{"dexaflow admin dags undeclared-secrets", "auth.secret_scoping: permissive"} {
				if !strings.Contains(out, want) {
					t.Errorf("warning does not name %q:\n%s", want, out)
				}
			}
		})
	}
}
