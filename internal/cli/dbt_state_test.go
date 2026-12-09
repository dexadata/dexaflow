package cli

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dexadata/dexaflow/internal/domain"
)

func TestParseDbtLs(t *testing.T) {
	out := []byte("12:00:00  Running with dbt=1.9.0\n" +
		`{"name": "mart", "resource_type": "model", "unique_id": "model.shop.mart"}` + "\n" +
		`{"unique_id": "test.shop.unique_mart_id.1"}` + "\n\nnot json\n")
	got := parseDbtLs(out)
	if len(got) != 2 || !got["model.shop.mart"] || !got["test.shop.unique_mart_id.1"] {
		t.Errorf("parsed %v", got)
	}
}

func TestCheckDbtState(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "proj", "prod-state"), 0o750); err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name string
		cfg  domain.DbtConfig
		want string
	}{
		{"no state", domain.DbtConfig{Project: "proj"}, ""},
		{"select without state", domain.DbtConfig{Project: "proj", Select: "tag:x"}, "needs dbt.state"},
		{"outside the project", domain.DbtConfig{Project: "proj", State: "../x"}, "inside the dbt project"},
		{"no manifest", domain.DbtConfig{Project: "proj", State: "prod-state"}, "dexaflow dags dbt-manifest"},
	}
	for _, c := range cases {
		err := checkDbtState(dir, &c.cfg)
		if (c.want == "") != (err == nil) || (err != nil && !strings.Contains(err.Error(), c.want)) {
			t.Errorf("%s: %v, want %q", c.name, err, c.want)
		}
	}
	if err := os.WriteFile(filepath.Join(dir, "proj", "prod-state", "manifest.json"), []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := checkDbtState(dir, &domain.DbtConfig{Project: "proj", State: "prod-state"}); err != nil {
		t.Errorf("with the manifest: %v", err)
	}
	if got := dbtSelector(&domain.DbtConfig{}); got != "state:modified+" {
		t.Errorf("default selector = %q", got)
	}
}
