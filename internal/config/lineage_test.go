package config

import (
	"strings"
	"testing"
	"time"
)

func TestLineageValidate(t *testing.T) {
	ok := LineageSection{Enabled: true, URL: "http://om:8585/api/v1/openlineage/lineage", Namespace: "dexaflow", Timeout: 5 * time.Second}
	if err := ok.Validate(); err != nil {
		t.Fatalf("valid section: %v", err)
	}
	if err := (LineageSection{}).Validate(); err != nil {
		t.Fatalf("off section: %v", err)
	}
	for name, c := range map[string]struct {
		mod  func(*LineageSection)
		want string
	}{
		"no url":      {func(l *LineageSection) { l.URL = "" }, "lineage.url"},
		"relative":    {func(l *LineageSection) { l.URL = "/lineage" }, "lineage.url"},
		"ftp":         {func(l *LineageSection) { l.URL = "ftp://x/y" }, "lineage.url"},
		"credentials": {func(l *LineageSection) { l.URL = "https://u:p@x/y" }, "api_key"},
		"namespace":   {func(l *LineageSection) { l.Namespace = "" }, "namespace"},
		"no timeout":  {func(l *LineageSection) { l.Timeout = 0 }, "timeout"},
		"long":        {func(l *LineageSection) { l.Timeout = 2 * time.Minute }, "timeout"},
	} {
		l := ok
		c.mod(&l)
		if err := l.Validate(); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: err = %v, want one naming %q", name, err, c.want)
		}
	}
}
