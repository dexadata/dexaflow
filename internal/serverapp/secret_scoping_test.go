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
		{"upgraded install default", "", "", readerOf("permissive", true, nil), "permissive"},
		{"schema before 069", "", "", readerOf("", false, nil), "permissive"},
		{"unknown stored value", "", "", readerOf("bogus", true, nil), "permissive"},
		{"lite never reads the database", "", config.EditionLite, readerOf("enforce", true, nil), "permissive"},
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
	cfg := &config.ServerConfig{}
	if err := resolveSecretScoping(context.Background(), cfg, readerOf("", false, errors.New("down")), quiet); err == nil {
		t.Fatal("a read error must stop the boot rather than guess a policy")
	}
}

// An upgraded install keeps permissive scoping, which hands a DAG that
// declares nothing the whole tenant vault. Boot says so at WARN, with the
// setting that ends it; a new install (enforce) and a value the operator set
// stay at INFO or say nothing.
func TestResolveSecretScopingWarnsWhenAnUpgradeKeepsPermissive(t *testing.T) {
	cases := []struct {
		name string
		set  string
		read secretScopingDefaultReader
		warn bool
	}{
		{"upgraded install", "", readerOf("permissive", true, nil), true},
		{"schema before 069", "", readerOf("", false, nil), true},
		{"new install", "", readerOf("enforce", true, nil), false},
		{"operator chose permissive", "permissive", readerOf("enforce", true, nil), false},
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
			if tc.warn && !strings.Contains(out, "auth.secret_scoping") {
				t.Errorf("warning does not name auth.secret_scoping:\n%s", out)
			}
		})
	}
}
