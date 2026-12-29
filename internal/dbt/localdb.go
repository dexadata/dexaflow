package dbt

import (
	"os"
	"path/filepath"
)

// DefaultLocalDuckDB is the file the zero-config local warehouse (L4) creates in
// a dbt project that has no profiles.yml of its own.
const DefaultLocalDuckDB = "dexaflow_local.duckdb"

// LegacyLocalDuckDB is the name that warehouse had before the rename. A project
// that already holds it keeps using it (see LocalDuckDBFileFor).
const LegacyLocalDuckDB = "leoflow_local.duckdb"

// LocalDuckDBFileFor returns the local warehouse file name for the dbt project
// at projectDir: LegacyLocalDuckDB when an earlier run created that file, so
// the tables in it stay where dbt reads them, and DefaultLocalDuckDB otherwise.
func LocalDuckDBFileFor(projectDir string) string {
	if _, err := os.Stat(filepath.Join(projectDir, LegacyLocalDuckDB)); err == nil {
		return LegacyLocalDuckDB
	}
	return DefaultLocalDuckDB
}
