package domain

import (
	"encoding/json"
	"strings"
	"testing"

	yaml "go.yaml.in/yaml/v3"
)

// TestCompatDeferrableConfig: dexaflow.yaml's compat.deferrable (#2444)
// unmarshals, validates against the schema for its two values only, and
// reaches the JSON the CLI hands the parser.
func TestCompatDeferrableConfig(t *testing.T) {
	var c DexaflowConfig
	if err := yaml.Unmarshal([]byte("dag_id: sales\ncompat:\n  deferrable: synchronous\n"), &c); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if c.Compat == nil || c.Compat.Deferrable != CompatDeferrableSynchronous {
		t.Fatalf("compat = %+v, want deferrable synchronous", c.Compat)
	}
	if err := c.Validate(); err != nil {
		t.Fatalf("valid compat rejected: %v", err)
	}
	raw, err := json.Marshal(c)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), `"compat":{"deferrable":"synchronous"}`) {
		t.Errorf("config JSON %s does not carry compat.deferrable to the parser", raw)
	}
	c.Compat.Deferrable = "defer"
	if err := c.Validate(); err == nil {
		t.Error("compat.deferrable: defer validated; only refuse and synchronous are allowed")
	}
	c.Compat = nil
	if raw, _ := json.Marshal(c); strings.Contains(string(raw), "compat") {
		t.Errorf("config JSON %s carries compat when none is set", raw)
	}
}
