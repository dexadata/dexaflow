package api

import "testing"

// TestExtraHoldsSecret pins what counts as a secret of a stored extra when a
// write keeps it: a sensitive key at any depth, or an extra the read API masks
// whole, and never a difference of spacing alone (#3112).
func TestExtraHoldsSecret(t *testing.T) {
	cases := []struct {
		name  string
		extra string
		want  bool
	}{
		{"no sensitive key", `{"region": "us-east-1"}`, false},
		{"spacing only", `{"region":"us-east-1","nested":{"a":1}}`, false},
		{"top level secret", `{"password": "x"}`, true},
		{"nested secret", `{"options": {"inner": [{"api_key": "x"}]}}`, true},
		{"sensitive key in a list of objects", `{"hosts": [{"name": "a"}, {"token": "t"}]}`, true},
		{"not an object", `["a", "b"]`, true},
		{"not JSON", `not json`, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := extraHoldsSecret(c.extra); got != c.want {
				t.Errorf("extraHoldsSecret(%q) = %v, want %v", c.extra, got, c.want)
			}
		})
	}
}
