package serverapp

import (
	"context"
	"errors"
	"io"
	"log/slog"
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
