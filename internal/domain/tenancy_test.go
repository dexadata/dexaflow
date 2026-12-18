package domain

import (
	"strings"
	"testing"
)

func TestParseTenancyMode(t *testing.T) {
	for in, want := range map[string]TenancyMode{
		"": TenancySingle, "single": TenancySingle, "multi": TenancyMulti,
	} {
		got, err := ParseTenancyMode(in)
		if err != nil || got != want {
			t.Errorf("ParseTenancyMode(%q) = %q, %v; want %q", in, got, err, want)
		}
	}
	for _, in := range []string{"Multi", " multi", "true", "many"} {
		if _, err := ParseTenancyMode(in); err == nil || !strings.Contains(err.Error(), "tenancy.mode") {
			t.Errorf("ParseTenancyMode(%q) err = %v, want one naming tenancy.mode", in, err)
		}
	}
}
