package config

import (
	"os"
	"path/filepath"
	"testing"
)

// The Local edition's settings were named lite_executor and lite_port before
// the rename (#2870). A config file with the old keys only, the new keys only,
// or both, boots the same; the new key wins when both are set.
func TestLoadReadsLocalAndLiteKeys(t *testing.T) {
	for name, c := range map[string]struct {
		body     string
		executor string
		port     int
	}{
		"old keys only": {"lite_executor: subprocess\nlite_port: 9090\n", "subprocess", 9090},
		"new keys only": {"local_executor: k8s\nlocal_port: 9191\n", "k8s", 9191},
		"both set":      {"lite_executor: subprocess\nlite_port: 9090\nlocal_executor: k8s\nlocal_port: 9191\n", "k8s", 9191},
		"neither":       {"workspace: /w\n", "", 0},
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.yaml")
			if err := os.WriteFile(path, []byte(c.body), 0o600); err != nil {
				t.Fatal(err)
			}
			cfg, err := Load(path, nil)
			if err != nil {
				t.Fatalf("Load: %v", err)
			}
			if cfg.LiteExecutor != c.executor || cfg.LitePort != c.port {
				t.Errorf("executor %q port %d, want %q %d", cfg.LiteExecutor, cfg.LitePort, c.executor, c.port)
			}
		})
	}
}

// ui.edition local is the binary's edition under its new name, and lite stays
// its alias, as pro is for cluster (#2870).
func TestIsLocalEditionAcceptsBothNames(t *testing.T) {
	for edition, want := range map[string]bool{"local": true, "lite": true, "cluster": false, "pro": false, "": false} {
		if got := IsLocalEdition(edition); got != want {
			t.Errorf("IsLocalEdition(%q) = %v, want %v", edition, got, want)
		}
	}
}
