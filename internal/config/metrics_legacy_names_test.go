package config

import "testing"

// TestDropLegacyMetricNamesDefaultsOn pins the 0.7.0 default (#3058): a config
// that never mentions it publishes each family once, under its dexaflow_ name.
func TestDropLegacyMetricNamesDefaultsOn(t *testing.T) {
	c, err := LoadServer("", nil)
	if err != nil {
		t.Fatalf("LoadServer() error = %v", err)
	}
	if !c.Observability.Metrics.DropLegacyNames {
		t.Fatal("observability.metrics.drop_legacy_names defaults to false, want true")
	}
}

// TestDropLegacyMetricNamesFalseKeepsBothNames pins the way back: an explicit
// false, under either prefix, publishes the leoflow_ twins again.
func TestDropLegacyMetricNamesFalseKeepsBothNames(t *testing.T) {
	for _, env := range []string{"DEXAFLOW_OBSERVABILITY_METRICS_DROP_LEGACY_NAMES", "LEOFLOW_OBSERVABILITY_METRICS_DROP_LEGACY_NAMES"} {
		t.Run(env, func(t *testing.T) {
			t.Setenv(env, "false")
			c, err := LoadServer("", nil)
			if err != nil {
				t.Fatalf("LoadServer() error = %v", err)
			}
			if c.Observability.Metrics.DropLegacyNames {
				t.Fatalf("%s=false left observability.metrics.drop_legacy_names on", env)
			}
		})
	}
}

// TestDropLegacyMetricNamesBindsBothPrefixes pins that the gate is reachable
// from the env-only Helm path under the current and the legacy prefix.
func TestDropLegacyMetricNamesBindsBothPrefixes(t *testing.T) {
	for _, env := range []string{"DEXAFLOW_OBSERVABILITY_METRICS_DROP_LEGACY_NAMES", "LEOFLOW_OBSERVABILITY_METRICS_DROP_LEGACY_NAMES"} {
		t.Run(env, func(t *testing.T) {
			t.Setenv(env, "true")
			c, err := LoadServer("", nil)
			if err != nil {
				t.Fatalf("LoadServer() error = %v", err)
			}
			if !c.Observability.Metrics.DropLegacyNames {
				t.Fatalf("%s=true did not enable observability.metrics.drop_legacy_names", env)
			}
		})
	}
}
