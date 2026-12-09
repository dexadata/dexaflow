package cli

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestSnapshotDiff(t *testing.T) {
	before := pgSnapshot{version: 120, rows: map[string]int64{"public.dags": 3, "public.users": 1, "public.gone": 2}}
	same := pgSnapshot{version: 120, rows: map[string]int64{"public.dags": 3, "public.users": 1, "public.gone": 2}}
	if d := before.diff(same); len(d) != 0 {
		t.Errorf("equal snapshots differ: %v", d)
	}
	after := pgSnapshot{version: 119, dirty: true, rows: map[string]int64{"public.dags": 2, "public.users": 1, "public.new": 0}}
	got := strings.Join(before.diff(after), "\n")
	for _, want := range []string{
		"schema version 120 (dirty false) became 119 (dirty true)",
		"table public.dags has 2 rows, not 3",
		"table public.gone (2 rows) is missing",
		"table public.new appeared",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("diff misses %q:\n%s", want, got)
		}
	}
	if strings.Contains(got, "public.users") {
		t.Errorf("diff names an unchanged table:\n%s", got)
	}
}

// swapTree lays out ~/.dexaflow as an upgrade leaves it at a given point.
func swapTree(t *testing.T, pgdata, backup, staged, stagedBin string) string {
	t.Helper()
	root := t.TempDir()
	write := func(dir, version string) {
		if version == "" {
			return
		}
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "PG_VERSION"), []byte(version+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write(filepath.Join(root, "pgdata"), pgdata)
	write(filepath.Join(root, pgUpgradeBackup), backup)
	write(filepath.Join(root, pgUpgradeStage, "data"), staged)
	write(filepath.Join(root, "postgres"), "16")
	write(filepath.Join(root, pgUpgradeStage, "postgres"), stagedBin)
	if err := os.WriteFile(filepath.Join(root, pgUpgradeJournal), []byte("swap\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return root
}

func readMajor(t *testing.T, dir string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(dir, "PG_VERSION"))
	if err != nil {
		t.Fatalf("%s: %v", dir, err)
	}
	return strings.TrimSpace(string(b))
}

// TestFinishManagedSwapResumes: the switch finishes from every point an
// interrupted run can leave it at, with 18 in pgdata, 16 set aside, the 18
// binaries in place, and no stage or journal left (#2571).
func TestFinishManagedSwapResumes(t *testing.T) {
	cases := map[string][4]string{
		"before the first rename":  {"16", "", "18", "18"},
		"between the renames":      {"", "16", "18", "18"},
		"before the binaries move": {"18", "16", "", "18"},
		"before the cleanup":       {"18", "16", "", ""},
	}
	for name, c := range cases {
		root := swapTree(t, c[0], c[1], c[2], c[3])
		if err := finishManagedSwap(root); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if got := readMajor(t, filepath.Join(root, "pgdata")); got != "18" {
			t.Errorf("%s: pgdata holds %s, want 18", name, got)
		}
		if got := readMajor(t, filepath.Join(root, pgUpgradeBackup)); got != "16" {
			t.Errorf("%s: %s holds %s, want 16", name, pgUpgradeBackup, got)
		}
		wantBin := "18"
		if c[3] == "" {
			wantBin = "16" // the binaries never moved in this layout; EnsurePostgres replaces them
		}
		if got := readMajor(t, filepath.Join(root, "postgres")); got != wantBin {
			t.Errorf("%s: binaries %s, want %s", name, got, wantBin)
		}
		for _, gone := range []string{pgUpgradeStage, pgUpgradeJournal} {
			if pathExists(filepath.Join(root, gone)) {
				t.Errorf("%s: %s left behind", name, gone)
			}
		}
		if managedUpgradePending(root) != nil {
			t.Errorf("%s: still pending", name)
		}
	}
}

// TestFinishManagedSwapNeverDropsData: with no 18 data anywhere the switch
// refuses rather than leave an empty pgdata for initdb to fill.
func TestFinishManagedSwapNeverDropsData(t *testing.T) {
	root := swapTree(t, "", "16", "", "")
	err := finishManagedSwap(root)
	if err == nil || !strings.Contains(err.Error(), pgUpgradeBackup) {
		t.Fatalf("err = %v, want a refusal naming %s", err, pgUpgradeBackup)
	}
	if managedUpgradePending(root) == nil {
		t.Error("the journal was dropped, so Lite would initialize an empty cluster")
	}
}

// TestFinishManagedSwapRefusesTwoSixteens: an older pgdata-pg16 is never
// overwritten.
func TestFinishManagedSwapRefusesTwoSixteens(t *testing.T) {
	root := swapTree(t, "16", "16", "18", "18")
	if err := finishManagedSwap(root); err == nil {
		t.Fatal("finishManagedSwap overwrote an existing pgdata-pg16")
	}
	if got := readMajor(t, filepath.Join(root, "pgdata")); got != "16" {
		t.Errorf("pgdata holds %s, want the 16 data untouched", got)
	}
}

// TestDockerPostgresServiceKeeps16DuringAnUpgrade: an 18 volume an upgrade has
// not verified yet is not the datastore.
func TestDockerPostgresServiceKeeps16DuringAnUpgrade(t *testing.T) {
	devDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(devDir, pgUpgradeDockerMarker), []byte("upgrading\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	ctx := fakeVolumes("p_leoflow_pgdata", "p_dexaflow_pgdata")
	got, err := dockerPostgresService(ctx, "p", embeddedCompose(t), devDir)
	if err != nil || got != dockerPG16Service {
		t.Errorf("%q, %v; want %q", got, err, dockerPG16Service)
	}
}

// TestUninstallKeepsTheSetAside16Data: a plain uninstall keeps the data an
// upgrade set aside, like pgdata itself.
func TestUninstallKeepsTheSetAside16Data(t *testing.T) {
	root := t.TempDir()
	for _, d := range []string{"pgdata", pgUpgradeBackup, "dev", "postgres"} {
		if err := os.MkdirAll(filepath.Join(root, d), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	if err := removeHomeExcept(root, "pgdata"); err != nil {
		t.Fatal(err)
	}
	for d, want := range map[string]bool{"pgdata": true, pgUpgradeBackup: true, "dev": false, "postgres": false} {
		if got := pathExists(filepath.Join(root, d)); got != want {
			t.Errorf("%s exists = %v, want %v", d, got, want)
		}
	}
}
