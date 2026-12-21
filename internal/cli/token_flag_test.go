package cli

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/spf13/cobra"
)

// TestHelpNeverPrintsTheTokenFromTheEnvironment walks every command of the
// real root command and renders its help with a token, a password and a
// username in both variables. A flag whose default was read from the
// environment printed the secret as `(default "...")`, so a CI step that ran
// --help leaked it.
func TestHelpNeverPrintsTheTokenFromTheEnvironment(t *testing.T) {
	const newSecret, oldSecret = "dxf_help_new_secret", "dxf_help_old_secret"
	secrets := []string{newSecret, oldSecret}
	for _, v := range []string{"TOKEN", "PASSWORD", "USERNAME"} {
		t.Setenv("DEXAFLOW_"+v, newSecret+"_"+v)
		t.Setenv("LEOFLOW_"+v, oldSecret+"_"+v)
	}
	root := NewRootCommand()
	checked := 0
	var walk func(c *cobra.Command)
	walk = func(c *cobra.Command) {
		if f := c.Flags().Lookup("token"); f != nil {
			checked++
		}
		for _, name := range []string{"token", "password", "username"} {
			if f := c.Flags().Lookup(name); f != nil && f.DefValue != "" {
				t.Errorf("%s: --%s default is %q, want empty", c.CommandPath(), name, f.DefValue)
			}
		}
		var out bytes.Buffer
		c.SetOut(&out)
		c.SetErr(&out)
		if err := c.Help(); err != nil {
			t.Fatalf("%s --help: %v", c.CommandPath(), err)
		}
		for _, secret := range secrets {
			if strings.Contains(out.String(), secret) {
				t.Errorf("%s --help prints a credential from the environment", c.CommandPath())
			}
		}
		for _, sub := range c.Commands() {
			walk(sub)
		}
	}
	walk(root)
	if checked < 15 {
		t.Fatalf("only %d commands have a --token flag; the walk did not reach the server commands", checked)
	}
}

// TestNewTokenVariableWinsOverTheLegacyOne: with both variables set and no
// --token, the command sends DEXAFLOW_TOKEN. The legacy value used to arrive
// as the flag's default and so beat the new name.
func TestNewTokenVariableWinsOverTheLegacyOne(t *testing.T) {
	t.Setenv("DEXAFLOW_SERVER_URL", "https://env-pro")
	t.Setenv("DEXAFLOW_TOKEN", "new-tok")
	t.Setenv("LEOFLOW_TOKEN", "old-tok")
	cmd := newDeployCommand()
	tokenFlag, err := cmd.Flags().GetString("token")
	if err != nil {
		t.Fatalf("--token: %v", err)
	}
	_, tok, err := resolveServerToken(cmd, "", tokenFlag)
	if err != nil {
		t.Fatalf("resolveServerToken: %v", err)
	}
	if tok != "new-tok" {
		t.Errorf("token = %q, want DEXAFLOW_TOKEN's value", tok)
	}
}

// TestCredentialCommandsReadTheVariablesAtRunTime: with no --username or
// --password, `auth login` and `auth create-token` send the credentials
// from the variables, the new name over the legacy one, now that the flags
// no longer carry them as defaults.
func TestCredentialCommandsReadTheVariablesAtRunTime(t *testing.T) {
	t.Setenv("DEXAFLOW_USERNAME", "new-user")
	t.Setenv("LEOFLOW_USERNAME", "old-user")
	t.Setenv("DEXAFLOW_PASSWORD", "new-pw")
	t.Setenv("LEOFLOW_PASSWORD", "old-pw")
	var got []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/auth/token" {
			http.NotFound(w, r)
			return
		}
		body, _ := io.ReadAll(r.Body)
		got = append(got, string(body))
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"access_token":"jwt"}`)
	}))
	defer srv.Close()
	cfgPath := filepath.Join(t.TempDir(), "config.yaml")
	for _, args := range [][]string{
		{"auth", "login", "--server", srv.URL, "--config", cfgPath},
		{"auth", "create-token", "--server", srv.URL, "--config", cfgPath},
	} {
		if _, _, err := run(t, args...); err != nil {
			t.Fatalf("%v: %v", args, err)
		}
	}
	if len(got) != 2 {
		t.Fatalf("token requests = %d, want 2", len(got))
	}
	for i, b := range got {
		if !strings.Contains(b, "new-user") || !strings.Contains(b, "new-pw") || strings.Contains(b, "old-") {
			t.Errorf("request %d sent %q, want DEXAFLOW_USERNAME and DEXAFLOW_PASSWORD", i, b)
		}
	}
}
