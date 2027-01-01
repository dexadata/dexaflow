package config

import (
	"os"
	"path/filepath"
	"testing"
)

// scheduler.eager_promotion shipped off as an ADR 0062 gate and is on since
// 0.7.0 (#3094). An operator turns it off through the config file or either
// environment prefix.
func TestSchedulerEagerPromotionGate(t *testing.T) {
	c, err := LoadServer("", nil)
	if err != nil {
		t.Fatalf("LoadServer() error = %v", err)
	}
	if !c.Scheduler.EagerPromotion {
		t.Fatal("scheduler.eager_promotion must default to true")
	}

	for _, env := range []string{"DEXAFLOW_SCHEDULER_EAGER_PROMOTION", "LEOFLOW_SCHEDULER_EAGER_PROMOTION"} {
		t.Run(env, func(t *testing.T) {
			t.Setenv(env, "false")
			c, err := LoadServer("", nil)
			if err != nil {
				t.Fatalf("LoadServer() error = %v", err)
			}
			if c.Scheduler.EagerPromotion {
				t.Errorf("%s=false should turn scheduler.eager_promotion off", env)
			}
		})
	}

	t.Run("config file", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "dexaflow.yaml")
		if err := os.WriteFile(path, []byte("scheduler:\n  eager_promotion: false\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		c, err := LoadServer(path, nil)
		if err != nil {
			t.Fatalf("LoadServer() error = %v", err)
		}
		if c.Scheduler.EagerPromotion {
			t.Error("scheduler.eager_promotion: false in the config file should turn the gate off")
		}
	})
}
