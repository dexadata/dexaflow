package cli

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/spf13/cobra"

	"github.com/dexadata/dexaflow/internal/setup"
)

// The end-to-end upgrade tests run real PostgreSQL 16 and 18: the managed one
// downloads both relocatable builds and must run as a user other than root
// (initdb refuses root); the Docker one needs a Docker daemon. They run only
// when DEXAFLOW_PG_UPGRADE_E2E names them ("managed", "docker" or "all").

func pgUpgradeE2E(t *testing.T, kind string) {
	t.Helper()
	switch os.Getenv("DEXAFLOW_PG_UPGRADE_E2E") {
	case kind, "all":
	default:
		t.Skipf("set DEXAFLOW_PG_UPGRADE_E2E=%s to run", kind)
	}
}

// e2eCmd returns a command whose output is captured, run under testDeps.
func e2eCmd() (*cobra.Command, *bytes.Buffer) {
	var out bytes.Buffer
	cmd := &cobra.Command{}
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetIn(bytes.NewReader(nil))
	cmd.SetContext(testCtx(nil))
	return cmd, &out
}

// seedLiteDatabase creates and migrates the Lite database on the datastore
// devDSNs reaches, and adds a table of its own with rows in it.
func seedLiteDatabase(t *testing.T, cmd *cobra.Command) {
	t.Helper()
	ctx := cmdContext(cmd)
	if err := ensureDevDatabase(ctx, cmd); err != nil {
		t.Fatal(err)
	}
	if err := devMigrate(cmd); err != nil {
		t.Fatal(err)
	}
	conn, err := pgx.Connect(ctx, devDSNs().database)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close(ctx) }()
	if _, err := conn.Exec(ctx, "CREATE TABLE upgrade_probe (x int); INSERT INTO upgrade_probe SELECT generate_series(1, 7)"); err != nil {
		t.Fatal(err)
	}
}

// probeRows returns the server major and the probe table's row count on dsn.
func probeRows(t *testing.T, dsn string) (major string, rows int) {
	t.Helper()
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close(ctx) }()
	var version string
	if err := conn.QueryRow(ctx, "SELECT current_setting('server_version_num')").Scan(&version); err != nil {
		t.Fatal(err)
	}
	if err := conn.QueryRow(ctx, "SELECT count(*) FROM upgrade_probe").Scan(&rows); err != nil {
		t.Fatal(err)
	}
	return version[:2], rows
}

func runUpgradeCommand(t *testing.T) string {
	t.Helper()
	cmd, out := e2eCmd()
	if err := runPostgresUpgrade(cmd, true); err != nil {
		t.Fatalf("upgrade: %v\n%s", err, out)
	}
	return out.String()
}

func TestPostgresUpgradeManagedEndToEnd(t *testing.T) {
	pgUpgradeE2E(t, "managed")
	home := shortTempDir(t)
	t.Setenv("HOME", home)
	root := stateDirIn(home)
	// A 16 cluster, as an install from before 0.6.1 has it.
	libc, glibc := detectLibc(), ""
	if runtime.GOOS == "linux" && libc != "musl" {
		glibc = setup.HostGlibcVersion(context.Background())
	}
	bin16, err := setup.EnsurePostgres(context.Background(), setup.EnsureOpts{
		Home: root, GOOS: runtime.GOOS, GOARCH: runtime.GOARCH, Libc: libc, Glibc: glibc,
		PostgresMajor: setup.PostgresMajor16, Stat: os.Stat,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := initManagedCluster(context.Background(), bin16, filepath.Join(root, "pgdata"), os.Stderr); err != nil {
		t.Fatal(err)
	}
	cmd, out := e2eCmd()
	if _, err := startManagedPostgres(cmdContext(cmd), cmd); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	seedLiteDatabase(t, cmd)
	if major, n := probeRows(t, devDSNs().database); major != "16" || n != 7 {
		t.Fatalf("seeded %s with %d rows, want 16 with 7", major, n)
	}
	// A cluster found running is not stopped by a refusal; this one has no
	// server, so the upgrade takes it over.
	t.Log(runUpgradeCommand(t))

	if got := readMajor(t, filepath.Join(root, "pgdata")); got != "18" {
		t.Fatalf("pgdata holds %s, want 18", got)
	}
	if got := readMajor(t, filepath.Join(root, pgUpgradeBackup)); got != "16" {
		t.Fatalf("%s holds %s, want 16", pgUpgradeBackup, got)
	}
	cmd, out = e2eCmd()
	if _, err := startManagedPostgres(cmdContext(cmd), cmd); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	defer stopManagedPostgres(cmd)
	if major, n := probeRows(t, devDSNs().database); major != "18" || n != 7 {
		t.Fatalf("after the upgrade: %s with %d rows, want 18 with 7", major, n)
	}
	stopManagedPostgres(cmd)
	// Run again: nothing left to do.
	if got := runUpgradeCommand(t); !bytes.Contains([]byte(got), []byte("Nothing to upgrade")) {
		t.Errorf("second run: %s", got)
	}
}

func TestPostgresUpgradeDockerEndToEnd(t *testing.T) {
	pgUpgradeE2E(t, "docker")
	home := t.TempDir()
	t.Setenv("HOME", home)
	root := stateDirIn(home)
	devDir := filepath.Join(root, "dev")
	if err := os.MkdirAll(devDir, 0o750); err != nil {
		t.Fatal(err)
	}
	port := firstFreePort(56000)
	if err := os.WriteFile(filepath.Join(devDir, "db-port"), []byte(strconv.Itoa(port)), 0o600); err != nil {
		t.Fatal(err)
	}
	cmd, out := e2eCmd()
	cf, err := resolveComposeFile(out, "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		c := exec.CommandContext(context.Background(), "docker", "compose", "-f", cf, "--profile", dockerPG16Profile, "down", "-v")
		c.Env = composeEnv()
		_ = c.Run()
	})
	// The 16 datastore an install from before 0.6.1 has.
	if err := devComposeUp(cmdContext(cmd), cmd, devOptions{composeFile: cf}, dockerPG16Service); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	seedLiteDatabase(t, cmd)
	if svc, err := dockerPostgresService(cmdContext(cmd), devProjectName(), cf, devDir); err != nil || svc != dockerPG16Service {
		t.Fatalf("before: service %q, %v", svc, err)
	}
	t.Log(runUpgradeCommand(t))

	if svc, err := dockerPostgresService(cmdContext(cmd), devProjectName(), cf, devDir); err != nil || svc != dockerPGService {
		t.Fatalf("after: service %q, %v", svc, err)
	}
	if major, n := probeRows(t, tcpDSNs(port).database); major != "18" || n != 7 {
		t.Fatalf("after the upgrade: %s with %d rows, want 18 with 7", major, n)
	}
	if ok, err := hostDockerVolumeExists(context.Background(), devProjectName()+"_"+dockerPG16Volume); err != nil || !ok {
		t.Errorf("the 16 volume is gone: %v, %v", ok, err)
	}
	if got := runUpgradeCommand(t); !bytes.Contains([]byte(got), []byte("Nothing to upgrade")) {
		t.Errorf("second run: %s", got)
	}
}

// shortTempDir is a temporary directory short enough for the managed
// cluster's Unix socket path (under about 100 bytes): t.TempDir() under the
// macOS $TMPDIR (/var/folders/...) is too deep for it.
func shortTempDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "pgup")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}
