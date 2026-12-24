package executor

import "testing"

// The per-DAG venvs root is read as DEXAFLOW_LOCAL_VENVS_ROOT first, then the
// names from before the Local rename (#2870).
func TestLocalVenvsRootLookupOrder(t *testing.T) {
	for name, c := range map[string]struct {
		env  map[string]string
		want string
	}{
		"new name":          {map[string]string{"DEXAFLOW_LOCAL_VENVS_ROOT": "/new", "DEXAFLOW_LITE_VENVS_ROOT": "/lite", "LEOFLOW_LITE_VENVS_ROOT": "/legacy"}, "/new"},
		"legacy new prefix": {map[string]string{"LEOFLOW_LOCAL_VENVS_ROOT": "/new-legacy", "DEXAFLOW_LITE_VENVS_ROOT": "/lite"}, "/new-legacy"},
		"lite name":         {map[string]string{"DEXAFLOW_LITE_VENVS_ROOT": "/lite", "LEOFLOW_LITE_VENVS_ROOT": "/legacy"}, "/lite"},
		"oldest name":       {map[string]string{"LEOFLOW_LITE_VENVS_ROOT": "/legacy"}, "/legacy"},
		"none":              {map[string]string{}, ""},
	} {
		t.Run(name, func(t *testing.T) {
			for _, k := range []string{"DEXAFLOW_LOCAL_VENVS_ROOT", "LEOFLOW_LOCAL_VENVS_ROOT", "DEXAFLOW_LITE_VENVS_ROOT", "LEOFLOW_LITE_VENVS_ROOT"} {
				t.Setenv(k, c.env[k])
			}
			if got := localVenvsRoot(); got != c.want {
				t.Errorf("localVenvsRoot() = %q, want %q", got, c.want)
			}
		})
	}
}
