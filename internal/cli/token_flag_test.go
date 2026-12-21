package cli

import (
	"bytes"
	"strings"
	"testing"

	"github.com/spf13/cobra"
)

// TestHelpNeverPrintsTheTokenFromTheEnvironment walks every command of the
// real root command and renders its help with a token in both variables. A
// --token flag whose default was read from the environment printed the
// secret as `(default "...")`, so a CI step that ran --help leaked it.
func TestHelpNeverPrintsTheTokenFromTheEnvironment(t *testing.T) {
	const newSecret, oldSecret = "dxf_help_new_secret", "dxf_help_old_secret"
	t.Setenv("DEXAFLOW_TOKEN", newSecret)
	t.Setenv("LEOFLOW_TOKEN", oldSecret)
	root := NewRootCommand()
	checked := 0
	var walk func(c *cobra.Command)
	walk = func(c *cobra.Command) {
		if f := c.Flags().Lookup("token"); f != nil {
			checked++
			if f.DefValue != "" {
				t.Errorf("%s: --token default is %q, want empty (the variables are read when the command runs)", c.CommandPath(), f.DefValue)
			}
			var out bytes.Buffer
			c.SetOut(&out)
			c.SetErr(&out)
			if err := c.Help(); err != nil {
				t.Fatalf("%s --help: %v", c.CommandPath(), err)
			}
			if s := out.String(); strings.Contains(s, newSecret) || strings.Contains(s, oldSecret) {
				t.Errorf("%s --help prints the token from the environment", c.CommandPath())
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
