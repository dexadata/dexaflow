package config

import "testing"

// TestLoadServerExperimentalEngineDefaultsOff: engine task kinds are refused
// until the operator turns them on (ADR 0126 item 10), so an upgrade changes
// nothing.
func TestLoadServerExperimentalEngineDefaultsOff(t *testing.T) {
	c, err := LoadServer("", nil)
	if err != nil {
		t.Fatal(err)
	}
	if c.Experimental.Engine {
		t.Error("experimental.engine defaults to true, want false")
	}
}

// TestLoadServerBindsExperimentalEngineUnderBothPrefixes: the new prefix and
// the legacy one both turn the switch on.
func TestLoadServerBindsExperimentalEngineUnderBothPrefixes(t *testing.T) {
	for _, name := range []string{"DEXAFLOW_EXPERIMENTAL_ENGINE", "LEOFLOW_EXPERIMENTAL_ENGINE"} {
		t.Run(name, func(t *testing.T) {
			t.Setenv(name, "true")
			c, err := LoadServer("", nil)
			if err != nil {
				t.Fatal(err)
			}
			if !c.Experimental.Engine {
				t.Errorf("%s=true did not bind experimental.engine", name)
			}
		})
	}
}
