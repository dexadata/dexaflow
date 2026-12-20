package migrations

import (
	"io/fs"
	"regexp"
	"slices"
	"strconv"
	"testing"
)

// The tenant policies of migration 059 and of the later migrations that
// create a tenant table, and RowSecurityTables, must name the same tables: a
// table with a policy the list misses is never switched on, and a listed
// table without one would refuse every row once row level security is on.
func TestRowSecurityTablesMatchMigration(t *testing.T) {
	entries, err := fs.ReadDir(Files, ".")
	if err != nil {
		t.Fatal(err)
	}
	upFile := regexp.MustCompile(`^(\d+)_.+\.up\.sql$`)
	re := regexp.MustCompile(`CREATE POLICY ` + RowSecurityPolicy + ` ON (\w+)`)
	var got []string
	for _, e := range entries {
		m := upFile.FindStringSubmatch(e.Name())
		if m == nil {
			continue
		}
		if v, _ := strconv.Atoi(m[1]); v < RowSecurityVersion {
			continue
		}
		up, rerr := Files.ReadFile(e.Name())
		if rerr != nil {
			t.Fatal(rerr)
		}
		for _, p := range re.FindAllStringSubmatch(string(up), -1) {
			got = append(got, p[1])
		}
	}
	want := slices.Clone(RowSecurityTables)
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Fatalf("the migrations create policies on %v, RowSecurityTables lists %v", got, want)
	}
	created059, err := Files.ReadFile("059_tenant_row_security.up.sql")
	if err != nil {
		t.Fatal(err)
	}
	policies059 := re.FindAllStringSubmatch(string(created059), -1)
	in059 := make([]string, 0, len(policies059))
	for _, p := range policies059 {
		in059 = append(in059, p[1])
	}
	down, err := Files.ReadFile("059_tenant_row_security.down.sql")
	if err != nil {
		t.Fatal(err)
	}
	for _, tbl := range in059 {
		if !regexp.MustCompile(`ALTER TABLE ` + tbl + ` DISABLE ROW LEVEL SECURITY`).Match(down) {
			t.Errorf("the down file leaves row level security on for %s", tbl)
		}
	}
}
