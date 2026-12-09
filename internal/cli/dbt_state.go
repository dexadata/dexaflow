package cli

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/dexadata/dexaflow/internal/domain"
)

// dbtDefaultSelector is what a Slim CI compile renders when dbt.select is
// empty: the nodes changed against the deployed state and their children.
const dbtDefaultSelector = "state:modified+"

func dbtSelector(c *domain.DbtConfig) string {
	if c.Select != "" {
		return c.Select
	}
	return dbtDefaultSelector
}

// checkDbtState refuses a dbt.select without dbt.state, and a dbt.state with
// no manifest.json in it, naming how to get one.
func checkDbtState(dir string, c *domain.DbtConfig) error {
	if c.State == "" {
		if c.Select != "" {
			return fmt.Errorf("dbt.select needs dbt.state: a directory with the deployed manifest.json to compare against")
		}
		return nil
	}
	if filepath.IsAbs(c.State) || strings.HasPrefix(filepath.Clean(c.State), "..") {
		return fmt.Errorf("dbt.state %q must be a directory inside the dbt project, so it is in the image with it", c.State)
	}
	path := filepath.Join(dir, c.Project, c.State, "manifest.json")
	if _, err := os.Stat(path); err != nil {
		return fmt.Errorf("dbt.state: %s is missing; fetch the deployed one with `dexaflow dags dbt-manifest <dag_id> -o %s`", path, filepath.Join(c.State, "manifest.json"))
	}
	return nil
}

// parseDbtLs reads the unique_ids of `dbt ls --output json`, one JSON object
// per line; any other line (a log line dbt printed anyway) is skipped.
func parseDbtLs(out []byte) map[string]bool {
	ids := map[string]bool{}
	sc := bufio.NewScanner(bytes.NewReader(out))
	sc.Buffer(make([]byte, 0, 64*1024), 16<<20)
	for sc.Scan() {
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 || line[0] != '{' {
			continue
		}
		var node struct {
			UniqueID string `json:"unique_id"`
		}
		if json.Unmarshal(line, &node) == nil && node.UniqueID != "" {
			ids[node.UniqueID] = true
		}
	}
	return ids
}
