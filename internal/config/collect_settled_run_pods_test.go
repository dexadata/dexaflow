package config

import "testing"

// Collecting a settled run's pods at settle time is on by default (ADR 0115
// section 6): the age based collection alone cannot keep up with a busy
// cluster.
func TestCollectSettledRunPodsDefaultsOn(t *testing.T) {
	c, err := LoadServer("", nil)
	if err != nil {
		t.Fatalf("LoadServer: %v", err)
	}
	if !c.Executor.CollectSettledRunPods {
		t.Fatal("executor.collect_settled_run_pods defaults to false, want true")
	}
}

// Both the current and the legacy env prefix reach the key.
func TestCollectSettledRunPodsEnvBindsBothPrefixes(t *testing.T) {
	for _, name := range []string{"DEXAFLOW_EXECUTOR_COLLECT_SETTLED_RUN_PODS", "LEOFLOW_EXECUTOR_COLLECT_SETTLED_RUN_PODS"} {
		t.Run(name, func(t *testing.T) {
			t.Setenv(name, "false")
			c, err := LoadServer("", nil)
			if err != nil {
				t.Fatalf("LoadServer: %v", err)
			}
			if c.Executor.CollectSettledRunPods {
				t.Fatalf("%s=false did not turn the collection off", name)
			}
		})
	}
}
