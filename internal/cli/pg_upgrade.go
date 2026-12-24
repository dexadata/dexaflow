package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/spf13/cobra"

	"github.com/dexadata/dexaflow/internal/setup"
	"github.com/dexadata/dexaflow/internal/storage"
)

// `dexaflow lite postgres upgrade` moves a Lite install's PostgreSQL 16
// datastore to 18 (#2571). 16 data does not start on 18, so the database is
// dumped with the 16 tools and restored into a new 18 cluster (managed) or
// volume (Docker). The 16 data stays where it was until the 18 copy holds the
// same schema version and the same number of rows in every table; after that
// it is kept aside, never deleted, for its owner to remove.

const (
	// pgUpgradeStage is the directory under ~/.dexaflow where the managed
	// upgrade builds the 18 cluster and keeps the dump. It is removed when the
	// upgrade finishes, and at the start of a new attempt.
	pgUpgradeStage = "pg18up"
	// pgUpgradeJournal marks a managed upgrade between its two renames: the
	// verified 18 data dir is moved into place and the 16 one aside. While it
	// exists, no Lite command initializes a new cluster in an absent pgdata.
	pgUpgradeJournal = "pg-upgrade.journal"
	// pgUpgradeBackup is the name the 16 data dir is moved to.
	pgUpgradeBackup = "pgdata-pg16"
	// pgUpgradeDockerMarker, under ~/.dexaflow/dev, marks a Docker upgrade in
	// progress: the 18 volume may be partial, so Lite keeps running 16.
	pgUpgradeDockerMarker = "pg-upgrade-docker"
	// pgUpgradeDump is the dump file's name.
	pgUpgradeDump = "leoflow_dev.dump"
)

func newLitePostgresCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "postgres",
		Short: "Manage the PostgreSQL major of this Local install's datastore.",
		Args:  cobra.NoArgs,
	}
	cmd.AddCommand(newLitePostgresUpgradeCommand())
	return cmd
}

func newLitePostgresUpgradeCommand() *cobra.Command {
	var yes bool
	cmd := &cobra.Command{
		Use:   "upgrade",
		Short: "Move this Local install's PostgreSQL 16 datastore to PostgreSQL 18.",
		Long: "upgrade moves this Local install's datastore from PostgreSQL 16 to 18. New installs start on 18;\n" +
			"an install from before 0.6.1 keeps 16 until you run this.\n\n" +
			"Stop `dexaflow local` first: the command refuses while a Local server runs. It dumps the Local\n" +
			"database with the PostgreSQL 16 tools, restores it into a new 18 cluster (the managed Postgres)\n" +
			"or a new volume (the Docker Postgres), and checks that the schema version and the number of rows\n" +
			"in every table match. Only then does Dexaflow Local switch to 18.\n\n" +
			"The 16 data is never deleted: the managed data dir is moved to ~/.dexaflow/" + pgUpgradeBackup + " and the\n" +
			"Docker volume <project>_" + dockerPG16Volume + " is left in place. Remove them once Dexaflow Local runs well on 18.\n" +
			"If the command is interrupted, run it again: before the switch the 16 data is untouched, and\n" +
			"after it the command finishes the switch.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return runPostgresUpgrade(cmd, yes)
		},
	}
	cmd.Flags().BoolVar(&yes, "yes", false, "skip the confirmation prompt")
	return cmd
}

func runPostgresUpgrade(cmd *cobra.Command, yes bool) error {
	home, err := os.UserHomeDir()
	if err != nil {
		return fmt.Errorf("resolving home dir: %w", err)
	}
	if inv := invokingUserHome(); inv != "" && inv != home {
		return fmt.Errorf("run `dexaflow local postgres upgrade` as the user who runs `dexaflow local` (without sudo): this process resolves its datastore under %s", home)
	}
	root := stateDirIn(home)
	ctx := cmdContext(cmd)
	out := cmd.OutOrStdout()
	confirm := func(what string) bool {
		devPrintf(out, "This moves %s from PostgreSQL 16 to 18. The 16 data is kept.\n", what)
		return yes || confirmDestructive(cmd)
	}
	upgraded := false
	did, err := upgradeManagedPostgres(ctx, cmd, root, confirm)
	if err != nil {
		return err
	}
	upgraded = upgraded || did
	did, err = upgradeDockerPostgres(ctx, cmd, root, confirm)
	if err != nil {
		return err
	}
	upgraded = upgraded || did
	if !upgraded {
		devPrintln(out, "Nothing to upgrade: this install has no PostgreSQL 16 datastore.")
	}
	return nil
}

// errUpgradeDeclined reports a declined prompt.
var errUpgradeDeclined = errors.New("upgrade declined; nothing was changed")

// pgSnapshot is what an upgrade compares before and after: the schema version
// and the exact row count of every table.
type pgSnapshot struct {
	version int64
	dirty   bool
	rows    map[string]int64
}

// snapshotDatabase reads conn's schema version and counts the rows of every
// table outside the system schemas.
func snapshotDatabase(ctx context.Context, conn *pgx.Conn) (pgSnapshot, error) {
	snap := pgSnapshot{rows: map[string]int64{}}
	err := conn.QueryRow(ctx, "SELECT version, dirty FROM schema_migrations LIMIT 1").Scan(&snap.version, &snap.dirty)
	var pgErr *pgconn.PgError
	if err != nil && !errors.Is(err, pgx.ErrNoRows) && (!errors.As(err, &pgErr) || pgErr.Code != "42P01") {
		return snap, fmt.Errorf("reading the schema version: %w", err)
	}
	rows, err := conn.Query(ctx, `SELECT table_schema, table_name FROM information_schema.tables
		WHERE table_type = 'BASE TABLE' AND table_schema NOT IN ('pg_catalog', 'information_schema')`)
	if err != nil {
		return snap, fmt.Errorf("listing the tables: %w", err)
	}
	var tables []pgx.Identifier
	for rows.Next() {
		var schema, name string
		if serr := rows.Scan(&schema, &name); serr != nil {
			rows.Close()
			return snap, fmt.Errorf("listing the tables: %w", serr)
		}
		tables = append(tables, pgx.Identifier{schema, name})
	}
	rows.Close()
	if rerr := rows.Err(); rerr != nil {
		return snap, fmt.Errorf("listing the tables: %w", rerr)
	}
	for _, t := range tables {
		var n int64
		if cerr := conn.QueryRow(ctx, "SELECT count(*) FROM "+t.Sanitize()).Scan(&n); cerr != nil {
			return snap, fmt.Errorf("counting the rows of %s: %w", t.Sanitize(), cerr)
		}
		snap.rows[strings.Join(t, ".")] = n
	}
	return snap, nil
}

// diff lists how after differs from before; empty when they match.
func (before pgSnapshot) diff(after pgSnapshot) []string {
	var out []string
	if before.version != after.version || before.dirty != after.dirty {
		out = append(out, fmt.Sprintf("schema version %d (dirty %t) became %d (dirty %t)",
			before.version, before.dirty, after.version, after.dirty))
	}
	names := make([]string, 0, len(before.rows)+len(after.rows))
	for n := range before.rows {
		names = append(names, n)
	}
	for n := range after.rows {
		if _, ok := before.rows[n]; !ok {
			names = append(names, n)
		}
	}
	slices.Sort(names)
	for _, n := range names {
		b, inBefore := before.rows[n]
		a, inAfter := after.rows[n]
		switch {
		case !inAfter:
			out = append(out, fmt.Sprintf("table %s (%d rows) is missing", n, b))
		case !inBefore:
			out = append(out, fmt.Sprintf("table %s appeared", n))
		case a != b:
			out = append(out, fmt.Sprintf("table %s has %d rows, not %d", n, a, b))
		}
	}
	return out
}

// errNoLiteDatabase reports a datastore with no Lite database yet: there is
// nothing to move, only the cluster or volume to replace.
var errNoLiteDatabase = errors.New("no Local database yet")

// lockForUpgrade connects to dsn and takes the key-migration lock in exclusive
// mode, which a running Lite server holds in shared mode: a server running
// against the database is a refusal. It returns errNoLiteDatabase when the
// Lite database does not exist yet.
func lockForUpgrade(ctx context.Context, dsn, name string) (*pgx.Conn, error) {
	conn, err := pgx.Connect(ctx, dsn)
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "3D000" {
		return nil, errNoLiteDatabase
	}
	if err != nil {
		return nil, fmt.Errorf("connecting to %s: %w", name, err)
	}
	ok, err := storage.TryKeyMigrationLockExclusive(ctx, conn)
	if err != nil {
		_ = conn.Close(ctx) //nolint:errcheck // already returning an error
		return nil, err
	}
	if !ok {
		_ = conn.Close(ctx) //nolint:errcheck // already refusing
		return nil, fmt.Errorf("refusing to upgrade: a Local server is running against %s; stop `dexaflow local` first (nothing was changed)", name)
	}
	return conn, nil
}

// createDevDatabase creates the Lite database through the maintenance DSN.
func createDevDatabase(ctx context.Context, maintenance string) error {
	conn, err := pgx.Connect(ctx, maintenance)
	if err != nil {
		return fmt.Errorf("connecting to the new PostgreSQL 18: %w", err)
	}
	defer func() { _ = conn.Close(ctx) }() //nolint:errcheck // best-effort close
	if _, err := conn.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{devDBName}.Sanitize()); err != nil {
		return fmt.Errorf("creating %s on PostgreSQL 18: %w", devDBName, err)
	}
	return nil
}

// verifyRestore compares the restored database at dsn with before.
func verifyRestore(ctx context.Context, dsn string, before pgSnapshot) error {
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return fmt.Errorf("connecting to the restored database: %w", err)
	}
	defer func() { _ = conn.Close(ctx) }() //nolint:errcheck // best-effort close
	after, err := snapshotDatabase(ctx, conn)
	if err != nil {
		return err
	}
	if d := before.diff(after); len(d) > 0 {
		return fmt.Errorf("the PostgreSQL 18 copy does not match the 16 data, so Dexaflow Local stays on 16:\n  %s", strings.Join(d, "\n  "))
	}
	return nil
}

// runTool runs a PostgreSQL client tool, with its stderr in the error.
func runTool(ctx context.Context, stdin io.Reader, stdout io.Writer, name string, args ...string) error {
	c := exec.CommandContext(ctx, name, args...) //nolint:gosec // managed binary or docker, fixed args
	c.Env = pgLocaleEnv(os.Environ())
	var stderr strings.Builder
	c.Stdin, c.Stdout, c.Stderr = stdin, stdout, &stderr
	if err := c.Run(); err != nil {
		return fmt.Errorf("%s %s: %w: %s", filepath.Base(name), args[0], err, strings.TrimSpace(stderr.String()))
	}
	return nil
}

// ── managed ──────────────────────────────────────────────────────────────────

// upgradeManagedPostgres upgrades the managed cluster when its data dir holds
// 16, or finishes a switch an interrupted run started. It reports whether it
// did anything.
func upgradeManagedPostgres(ctx context.Context, cmd *cobra.Command, root string, confirm func(string) bool) (bool, error) {
	out := cmd.OutOrStdout()
	if fileExists(filepath.Join(root, pgUpgradeJournal)) {
		devPrintln(out, "▸ finishing the interrupted switch of the managed Postgres to 18 …")
		if err := finishManagedSwap(root); err != nil {
			return true, err
		}
		devPrintln(out, "✓ the managed Postgres runs PostgreSQL 18")
		return true, nil
	}
	dataDir := filepath.Join(root, "pgdata")
	if !fileExists(filepath.Join(dataDir, "PG_VERSION")) {
		return false, nil
	}
	major, err := setup.DataDirPostgresMajor(dataDir)
	if err != nil {
		return false, err
	}
	if major != setup.PostgresMajor16 {
		return false, nil
	}
	if !confirm("the managed Postgres (" + dataDir + ")") {
		return false, errUpgradeDeclined
	}
	stage := filepath.Join(root, pgUpgradeStage)
	if rmErr := os.RemoveAll(stage); rmErr != nil {
		return true, fmt.Errorf("removing %s from an earlier attempt: %w", stage, rmErr)
	}
	if mkErr := os.MkdirAll(stage, 0o700); mkErr != nil {
		return true, fmt.Errorf("creating %s: %w", stage, mkErr)
	}
	before, dumped, err := dumpManaged16(ctx, cmd, root, stage)
	if err != nil {
		return true, err
	}
	if buildErr := buildManaged18(ctx, cmd, root, stage, before, dumped); buildErr != nil {
		return true, fmt.Errorf("%w\n  the PostgreSQL 16 data in %s is unchanged; run the command again after fixing this", buildErr, dataDir)
	}
	if journalErr := os.WriteFile(filepath.Join(root, pgUpgradeJournal), []byte("swap\n"), 0o600); journalErr != nil {
		return true, fmt.Errorf("recording the switch: %w", journalErr)
	}
	if swapErr := finishManagedSwap(root); swapErr != nil {
		return true, swapErr
	}
	devPrintf(out, "✓ the managed Postgres runs PostgreSQL 18. The 16 data is in %s; remove it once Dexaflow Local runs well.\n",
		filepath.Join(root, pgUpgradeBackup))
	return true, nil
}

// dumpManaged16 starts the 16 cluster, refuses when a Lite server uses it,
// snapshots and dumps the Lite database, and stops the cluster. dumped is false
// when the cluster has no Lite database yet.
func dumpManaged16(ctx context.Context, cmd *cobra.Command, root, stage string) (before pgSnapshot, dumped bool, err error) {
	out := cmd.OutOrStdout()
	started, err := startManagedPostgres(ctx, cmd)
	if err != nil {
		return before, false, err
	}
	binDir := filepath.Join(root, "postgres", "bin")
	dataDir := filepath.Join(root, "pgdata")
	stop := func() error { return pgCtlStop(context.WithoutCancel(ctx), binDir, dataDir) }
	dsns := socketDSNs(dataDir)
	conn, err := lockForUpgrade(ctx, dsns.database, "the managed Postgres ("+dataDir+")")
	if err != nil && !errors.Is(err, errNoLiteDatabase) {
		// A server may be using a cluster found running: leave it as found.
		if started {
			_ = stop() //nolint:errcheck // already returning an error
		}
		return before, false, err
	}
	// From here the 16 cluster is stopped whatever happens: it is about to be
	// replaced, and no server uses it.
	defer func() {
		if serr := stop(); serr != nil && err == nil {
			err = serr
		}
	}()
	if err != nil { // errNoLiteDatabase
		return before, false, nil
	}
	defer func() { _ = conn.Close(context.WithoutCancel(ctx)) }() //nolint:errcheck // best-effort close
	if before, err = snapshotDatabase(ctx, conn); err != nil {
		return before, false, err
	}
	devPrintln(out, "▸ dumping the Local database with PostgreSQL 16 …")
	dump := filepath.Join(stage, pgUpgradeDump)
	if err := runTool(ctx, nil, io.Discard, filepath.Join(binDir, "pg_dump"),
		"--format=custom", "--dbname="+dsns.database, "--file="+dump); err != nil {
		return before, false, err
	}
	return before, true, nil
}

// buildManaged18 installs the 18 binaries in stage, initializes and starts an
// 18 cluster there, restores the dump, verifies it against before, points its
// socket at the final data dir, and stops it.
func buildManaged18(ctx context.Context, cmd *cobra.Command, root, stage string, before pgSnapshot, dumped bool) (err error) {
	out := cmd.OutOrStdout()
	libc, glibc := detectLibc(), ""
	if runtime.GOOS == "linux" && libc != "musl" {
		glibc = setup.HostGlibcVersion(ctx)
	}
	binDir, err := setup.EnsurePostgres(ctx, setup.EnsureOpts{
		Home: stage, GOOS: runtime.GOOS, GOARCH: runtime.GOARCH, Libc: libc, Glibc: glibc,
		PostgresMajor: setup.PostgresMajor18,
		Stat:          os.Stat,
		Logf:          func(format string, a ...any) { devPrintf(out, "  "+format+"\n", a...) },
	})
	if err != nil {
		return fmt.Errorf("installing PostgreSQL 18: %w", err)
	}
	dataDir := filepath.Join(stage, "data")
	if sockErr := checkSocketPathLen(dataDir); sockErr != nil {
		return sockErr
	}
	devPrintln(out, "▸ restoring it into a new PostgreSQL 18 cluster …")
	if initErr := initManagedCluster(ctx, binDir, dataDir, cmd.ErrOrStderr()); initErr != nil {
		return initErr
	}
	if startErr := pgCtlStart(ctx, binDir, dataDir, filepath.Join(stage, "postgres.log"), cmd.ErrOrStderr()); startErr != nil {
		return startErr
	}
	defer func() {
		if serr := pgCtlStop(context.WithoutCancel(ctx), binDir, dataDir); serr != nil && err == nil {
			err = serr
		}
	}()
	if !dumped {
		return nil
	}
	dsns := socketDSNs(dataDir)
	if createErr := createDevDatabase(ctx, dsns.maintenance); createErr != nil {
		return createErr
	}
	if restoreErr := runTool(ctx, nil, io.Discard, filepath.Join(binDir, "pg_restore"),
		"--exit-on-error", "--no-owner", "--dbname="+dsns.database, filepath.Join(stage, pgUpgradeDump)); restoreErr != nil {
		return restoreErr
	}
	if verifyErr := verifyRestore(ctx, dsns.database, before); verifyErr != nil {
		return verifyErr
	}
	devPrintf(out, "  verified: schema version %d, %d tables with the same row counts\n", before.version, len(before.rows))
	// The data dir moves to ~/.dexaflow/pgdata, so its socket goes there too.
	// A later line in postgresql.conf wins over the one initdb time wrote.
	return appendManagedPGConf(dataDir, filepath.Join(root, "pgdata"))
}

// finishManagedSwap moves the verified 18 data dir and binaries into place and
// the 16 data dir aside, then removes the stage and the journal. Each step is
// skipped when an interrupted run already did it, so it can run again.
func finishManagedSwap(root string) error {
	stage := filepath.Join(root, pgUpgradeStage)
	pgdata := filepath.Join(root, "pgdata")
	backup := filepath.Join(root, pgUpgradeBackup)
	staged := filepath.Join(stage, "data")
	if pathExists(staged) {
		if pathExists(pgdata) {
			if pathExists(backup) {
				return fmt.Errorf("both %s and %s exist; move %s away and run the command again", pgdata, backup, backup)
			}
			if err := os.Rename(pgdata, backup); err != nil {
				return fmt.Errorf("moving the PostgreSQL 16 data aside: %w", err)
			}
		}
		if err := os.Rename(staged, pgdata); err != nil {
			return fmt.Errorf("moving the PostgreSQL 18 data into place: %w", err)
		}
	}
	if !fileExists(filepath.Join(pgdata, "PG_VERSION")) {
		return fmt.Errorf("the switch to PostgreSQL 18 was interrupted and %s has no data; the 16 data is in %s", pgdata, backup)
	}
	stagedBin := filepath.Join(stage, "postgres")
	if pathExists(stagedBin) {
		bin := filepath.Join(root, "postgres")
		if err := os.RemoveAll(bin); err != nil {
			return fmt.Errorf("removing the PostgreSQL 16 binaries: %w", err)
		}
		if err := os.Rename(stagedBin, bin); err != nil {
			return fmt.Errorf("moving the PostgreSQL 18 binaries into place: %w", err)
		}
	}
	if err := os.RemoveAll(stage); err != nil {
		return fmt.Errorf("removing %s: %w", stage, err)
	}
	if err := os.Remove(filepath.Join(root, pgUpgradeJournal)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("removing the switch record: %w", err)
	}
	return nil
}

// pathExists reports whether path exists, file or directory.
func pathExists(path string) bool {
	_, err := os.Lstat(path)
	return err == nil
}

// managedUpgradePending reports, as an error, a managed switch an interrupted
// upgrade left half done: no Lite command may initialize a new cluster in its
// place.
func managedUpgradePending(root string) error {
	if fileExists(filepath.Join(root, pgUpgradeJournal)) {
		return errors.New("an upgrade of the managed Postgres to PostgreSQL 18 was interrupted; run `dexaflow local postgres upgrade` to finish it")
	}
	return nil
}

// ── Docker ───────────────────────────────────────────────────────────────────

// upgradeDockerPostgres upgrades the Docker datastore when this install runs
// it on the 16 service, or redoes an upgrade an interrupted run left. It
// reports whether it did anything.
func upgradeDockerPostgres(ctx context.Context, cmd *cobra.Command, root string, confirm func(string) bool) (bool, error) {
	devDir := filepath.Join(root, "dev")
	marker := filepath.Join(devDir, pgUpgradeDockerMarker)
	if !depsFrom(ctx).dockerUsable(ctx) {
		if fileExists(marker) {
			return false, errors.New("an upgrade of the Docker Postgres to PostgreSQL 18 was interrupted, and Docker is not available to finish it; start Docker and run this again")
		}
		return false, nil
	}
	project := projectName(root)
	exists := depsFrom(ctx).dockerVolumeExists
	has16, err := exists(ctx, project+"_"+dockerPG16Volume)
	if err != nil {
		return false, err
	}
	if !has16 {
		return false, nil
	}
	has18, err := exists(ctx, project+"_"+dockerPGVolume)
	if err != nil {
		return false, err
	}
	inProgress := fileExists(marker)
	if has18 && !inProgress {
		return false, nil
	}
	cf, err := resolveComposeFile(cmd.OutOrStdout(), "")
	if err != nil {
		return false, err
	}
	if !composeDeclaresService(cf, dockerPG16Service) {
		return false, fmt.Errorf("%s does not declare the %s service, so this command cannot reach the PostgreSQL 16 data; restore the managed compose (remove the file and run `dexaflow local` once)", cf, dockerPG16Service)
	}
	port := devDBPort(devDir)
	name := fmt.Sprintf("the Docker Postgres (volume %s_%s, localhost:%d)", project, dockerPG16Volume, port)
	if !confirm(name) {
		return false, errUpgradeDeclined
	}
	if err := os.MkdirAll(devDir, 0o750); err != nil {
		return true, fmt.Errorf("creating %s: %w", devDir, err)
	}
	// From here until the 18 copy is verified, Lite keeps running 16.
	if err := os.WriteFile(marker, []byte("upgrading\n"), 0o600); err != nil {
		return true, fmt.Errorf("recording the upgrade: %w", err)
	}
	if err := runDockerUpgrade(ctx, cmd, cf, project, devDir, has18); err != nil {
		return true, fmt.Errorf("%w\n  the PostgreSQL 16 data in volume %s_%s is unchanged and Dexaflow Local keeps using it; run the command again after fixing this",
			err, project, dockerPG16Volume)
	}
	if err := os.Remove(marker); err != nil {
		return true, fmt.Errorf("recording the finished upgrade: %w", err)
	}
	devPrintf(cmd.OutOrStdout(), "✓ the Docker Postgres runs PostgreSQL 18. The 16 data is in volume %s_%s; remove it with `docker volume rm %s_%s` once Dexaflow Local runs well.\n",
		project, dockerPG16Volume, project, dockerPG16Volume)
	return true, nil
}

// dockerCompose runs docker compose on cf, with the pg16 profile active so
// both Postgres services are reachable, under this install's project.
type dockerCompose func(stdin io.Reader, stdout io.Writer, args ...string) error

func newDockerCompose(ctx context.Context, cf string) dockerCompose {
	return func(stdin io.Reader, stdout io.Writer, args ...string) error {
		c := exec.CommandContext(ctx, "docker", append([]string{"compose", "-f", cf, "--profile", dockerPG16Profile}, args...)...) //nolint:gosec // fixed args, managed compose path
		c.Env = composeEnv()
		var stderr strings.Builder
		c.Stdin, c.Stdout, c.Stderr = stdin, stdout, &stderr
		if err := c.Run(); err != nil {
			return fmt.Errorf("docker compose %s: %w: %s", args[0], err, strings.TrimSpace(stderr.String()))
		}
		return nil
	}
}

// runDockerUpgrade dumps the 16 service, starts the 18 one on a new volume (a
// partial one from an interrupted run is removed first), restores, and verifies.
func runDockerUpgrade(ctx context.Context, cmd *cobra.Command, cf, project, devDir string, partial18 bool) error {
	out := cmd.OutOrStdout()
	compose := newDockerCompose(ctx, cf)
	if partial18 {
		devPrintln(out, "▸ removing the PostgreSQL 18 volume an interrupted upgrade left …")
		if err := compose(nil, io.Discard, "rm", "--stop", "--force", dockerPGService); err != nil {
			return err
		}
		if err := runTool(ctx, nil, io.Discard, "docker", "volume", "rm", project+"_"+dockerPGVolume); err != nil {
			return err
		}
	}
	releaseLegacyPostgres(ctx, cf, io.Discard)
	if err := devComposeUp(ctx, cmd, devOptions{composeFile: cf}, dockerPG16Service); err != nil {
		return err
	}
	dsns := tcpDSNs(devDBPort(devDir))
	dump := filepath.Join(devDir, pgUpgradeDump)
	defer func() { _ = os.Remove(dump) }() //nolint:errcheck // best-effort cleanup of the dump
	before, dumped, err := dumpDocker16(ctx, compose, dsns.database, dump, out)
	if err != nil {
		return err
	}
	if err := compose(nil, io.Discard, "stop", dockerPG16Service); err != nil {
		return err
	}
	devPrintln(out, "▸ restoring it into PostgreSQL 18 on a new volume …")
	if err := devComposeUp(ctx, cmd, devOptions{composeFile: cf}, dockerPGService); err != nil {
		return err
	}
	if !dumped {
		return nil
	}
	return restoreDocker18(ctx, compose, dsns, dump, before, out)
}

// restoreDocker18 restores dump into the 18 service and verifies it.
func restoreDocker18(ctx context.Context, compose dockerCompose, dsns dsnSet, dump string, before pgSnapshot, out io.Writer) error {
	if err := createDevDatabase(ctx, dsns.maintenance); err != nil {
		return err
	}
	f, err := os.Open(dump) //nolint:gosec // our own dump under ~/.dexaflow/dev
	if err != nil {
		return fmt.Errorf("reading the dump: %w", err)
	}
	defer func() { _ = f.Close() }() //nolint:errcheck // read-only
	if err := compose(f, io.Discard, "exec", "-T", dockerPGService,
		"pg_restore", "-U", "leoflow", "--exit-on-error", "--no-owner", "--dbname="+devDBName); err != nil {
		return err
	}
	if err := verifyRestore(ctx, dsns.database, before); err != nil {
		return err
	}
	devPrintf(out, "  verified: schema version %d, %d tables with the same row counts\n", before.version, len(before.rows))
	return nil
}

// dumpDocker16 refuses when a Lite server uses the 16 service, snapshots the
// Lite database and writes a custom-format dump of it to path. dumped is false
// when the service has no Lite database yet.
func dumpDocker16(ctx context.Context, compose dockerCompose, dsn, path string, out io.Writer) (before pgSnapshot, dumped bool, err error) {
	conn, err := lockForUpgrade(ctx, dsn, "the Docker Postgres")
	if errors.Is(err, errNoLiteDatabase) {
		return before, false, nil
	}
	if err != nil {
		return before, false, err
	}
	defer func() { _ = conn.Close(context.WithoutCancel(ctx)) }() //nolint:errcheck // best-effort close
	if before, err = snapshotDatabase(ctx, conn); err != nil {
		return before, false, err
	}
	devPrintln(out, "▸ dumping the Local database with PostgreSQL 16 …")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600) //nolint:gosec // our own dump under ~/.dexaflow/dev
	if err != nil {
		return before, false, fmt.Errorf("creating the dump: %w", err)
	}
	if dumpErr := compose(nil, f, "exec", "-T", dockerPG16Service, "pg_dump", "-U", "leoflow", "--format=custom", devDBName); dumpErr != nil {
		_ = f.Close() //nolint:errcheck // already returning an error
		return before, false, dumpErr
	}
	if closeErr := f.Close(); closeErr != nil {
		return before, false, fmt.Errorf("writing the dump: %w", closeErr)
	}
	return before, true, nil
}

// dockerUpgradeInProgress reports whether a Docker upgrade is under way in
// devDir: the 18 volume may be partial, so Lite keeps running 16.
func dockerUpgradeInProgress(devDir string) bool {
	return fileExists(filepath.Join(devDir, pgUpgradeDockerMarker))
}
