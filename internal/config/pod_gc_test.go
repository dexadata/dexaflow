package config

import (
	"strings"
	"testing"
)

// The finished pod collection's budget and workers default to ADR 0115
// section 6: a 0.6 share of the maintenance bucket per sweep, four workers.
func TestPodGCDefaults(t *testing.T) {
	c, err := LoadServer("", nil)
	if err != nil {
		t.Fatalf("LoadServer: %v", err)
	}
	if c.Executor.PodGCShare != 0.6 || c.Executor.PodGCWorkers != 4 {
		t.Errorf("pod_gc_share %v, pod_gc_workers %d; want 0.6 and 4", c.Executor.PodGCShare, c.Executor.PodGCWorkers)
	}
}

func TestPodGCEnvBindsUnderBothPrefixes(t *testing.T) {
	for _, prefix := range []string{"DEXAFLOW_", "LEOFLOW_"} {
		t.Run(prefix, func(t *testing.T) {
			t.Setenv(prefix+"EXECUTOR_POD_GC_SHARE", "0.25")
			t.Setenv(prefix+"EXECUTOR_POD_GC_WORKERS", "8")
			c, err := LoadServer("", nil)
			if err != nil {
				t.Fatalf("LoadServer: %v", err)
			}
			if c.Executor.PodGCShare != 0.25 || c.Executor.PodGCWorkers != 8 {
				t.Errorf("got share %v workers %d, want 0.25 and 8", c.Executor.PodGCShare, c.Executor.PodGCWorkers)
			}
		})
	}
}

// A negative share or one above 1, or negative workers, fails boot naming
// the key; zero takes the default.
func TestPodGCValidation(t *testing.T) {
	cases := []struct {
		share   float64
		workers int
		key     string
	}{
		{-0.1, 4, "executor.pod_gc_share"},
		{1.5, 4, "executor.pod_gc_share"},
		{0.6, -1, "executor.pod_gc_workers"},
	}
	for _, tc := range cases {
		c := validServerConfig(t)
		c.Executor.PodGCShare = tc.share
		c.Executor.PodGCWorkers = tc.workers
		err := c.Validate()
		if err == nil || !strings.Contains(err.Error(), tc.key) {
			t.Errorf("share %v workers %d: Validate() = %v, want an error naming %s", tc.share, tc.workers, err, tc.key)
		}
	}
	c := validServerConfig(t)
	c.Executor.PodGCShare = 1
	c.Executor.PodGCWorkers = 1
	if err := c.Validate(); err != nil {
		t.Errorf("share 1 with one worker: Validate() = %v, want nil", err)
	}
	c.Executor.PodGCShare = 0
	c.Executor.PodGCWorkers = 0
	if err := c.Validate(); err != nil {
		t.Errorf("zero share and workers: Validate() = %v, want nil", err)
	}
	if share, workers := c.Executor.PodGC(); share != 0.6 || workers != 4 {
		t.Errorf("PodGC() with zeros = %v, %d; want the defaults 0.6 and 4", share, workers)
	}
}
