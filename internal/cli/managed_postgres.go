package cli

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/dexadata/dexaflow/internal/setup"
)

// Datastore backends for Lite's Postgres. The default is "auto": Docker Postgres
// when Docker is present (the realistic case, since the k3d executor needs Docker
// too), else a managed relocatable PostgreSQL under ~/.dexaflow on a Unix socket —
// so `dexaflow lite` runs on a Docker-free host with nothing to install. Either can
// be forced explicitly.
const (
	datastoreAuto    = "auto"
	datastoreDocker  = "docker"
	datastoreManaged = "managed"
)

// resolveDatastore maps the --postgres flag to a concrete backend: "auto" picks
// the Docker Postgres when Docker is available, else the managed relocatable PG
// (Docker-free); any explicit value is returned unchanged. It mirrors
// resolveExecutor so the datastore and executor track the same host capability.
func resolveDatastore(flag string, dockerOK bool) string {
	if flag != datastoreAuto {
		return flag
	}
	if dockerOK {
		return datastoreDocker
	}
	return datastoreManaged
}

// autoDatastore resolves an "auto" --postgres at run time and prints which
// backend it chose; a non-auto value is returned unchanged. An install pinned to
// the managed Postgres (a restore, or an earlier --postgres managed) keeps it
// (ADR 0094); otherwise Docker is detected as ADR 0030 says.
func autoDatastore(ctx context.Context, cmd *cobra.Command, flag, devDir string) string {
	if flag != datastoreAuto {
		return flag
	}
	if readDatastorePin(devDir) == datastoreManaged {
		devPrintln(cmd.OutOrStdout(), "▸ using the managed Postgres this install is pinned to "+
			"(by `dexaflow local restore` or an earlier --postgres managed). Pass --postgres docker to switch.")
		return datastoreManaged
	}
	host := probeDockerHost(ctx, dockerAvailable())
	mode := resolveDatastore(datastoreAuto, host == dockerReady)
	devPrintln(cmd.OutOrStdout(), datastoreNote(mode, host))
	return mode
}

// dockerHost is what the auto datastore found of Docker on this host.
type dockerHost int

const (
	// dockerAbsent: no `docker` on PATH.
	dockerAbsent dockerHost = iota
	// dockerUnresponsive: `docker` is on PATH, its daemon does not answer.
	dockerUnresponsive
	// dockerNoCompose: the daemon answers, the Compose v2 plugin is missing.
	dockerNoCompose
	// dockerReady: the daemon answers and `docker compose` works.
	dockerReady
)

// probeDockerHost classifies Docker for the datastore: the daemon is pinged
// only when docker is present, and the Compose v2 plugin only when the daemon
// answers. The Docker Postgres is started with `docker compose`, so a daemon
// without the plugin cannot run it (#759).
func probeDockerHost(ctx context.Context, present bool) dockerHost {
	switch {
	case !present:
		return dockerAbsent
	case !dockerResponsive(ctx):
		return dockerUnresponsive
	case depsFrom(ctx).composeProbe() != nil:
		return dockerNoCompose
	default:
		return dockerReady
	}
}

// probeCompose probes the Docker Compose v2 plugin with `docker compose
// version`, which the docker CLI answers without the daemon. Without the
// plugin the CLI does not know `compose` and the probe fails. Commands reach
// it as cliDeps.composeProbe, which tests substitute.
func probeCompose() error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return exec.CommandContext(ctx, "docker", "compose", "version").Run()
}

// errNoComposePlugin is the error for a Docker Postgres asked for on a host
// without the Compose v2 plugin, in place of the docker CLI's usage text.
const errNoComposePlugin = "the Docker Compose v2 plugin is not installed (`docker compose version` failed), and the Docker Postgres is started with `docker compose`. " +
	"Install the Docker Compose v2 plugin, or run `dexaflow local --postgres managed` for a Docker-free Postgres"

// requireComposePlugin returns an actionable error when the Compose v2 plugin
// is missing, and nil when `docker compose` works.
func requireComposePlugin(ctx context.Context) error {
	if err := depsFrom(ctx).composeProbe(); err != nil {
		return fmt.Errorf("%s: %w", errNoComposePlugin, err)
	}
	return nil
}

// pingDocker probes whether the Docker daemon actually answers, not just that
// the `docker` binary is on PATH. A wedged Docker Desktop resolves on PATH but
// returns an error from its socket (the 500s seen on macOS, #403); the ping
// catches that. Commands reach it as cliDeps.dockerPing, which tests
// substitute.
func pingDocker() error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return exec.CommandContext(ctx, "docker", "version").Run()
}

// dockerResponsive reports whether the Docker daemon answered the ping. The auto
// resolvers gate on this so a present-but-unresponsive daemon falls back to the
// Docker-free path instead of failing later on `docker compose up` (#403).
func dockerResponsive(ctx context.Context) bool { return depsFrom(ctx).dockerPing() == nil }

// datastoreNote is the user-facing line for the resolved Postgres backend. It
// distinguishes "no Docker at all" from "Docker present but not responding" so a
// wedged daemon gets an actionable message instead of the misleading "no Docker",
// and names a missing Compose v2 plugin the same way (#759).
func datastoreNote(mode string, host dockerHost) string {
	switch {
	case mode == datastoreDocker:
		return "▸ Docker detected, using the Docker Postgres (postgres:18). Pass --postgres managed for a Docker-free Postgres."
	case host == dockerNoCompose:
		return "▸ Docker detected but the Compose v2 plugin is missing (`docker compose`), so using a managed Postgres (no Docker). Install the Compose v2 plugin for the Docker Postgres."
	case host == dockerUnresponsive:
		return "▸ Docker detected but not responding — using a managed Postgres (no Docker). Fix Docker, or pass --postgres docker to force it."
	default:
		return "▸ no Docker detected, using a managed Postgres (downloaded under ~/.dexaflow, no Docker). Install Docker for the postgres:18 container instead."
	}
}

// managedPGPaths returns the managed Postgres bin dir and data dir, both per-user
// under ~/.dexaflow (so root and an unprivileged user never share a cluster).
func managedPGPaths() (binDir, dataDir string, err error) {
	h, herr := os.UserHomeDir()
	if herr != nil {
		return "", "", fmt.Errorf("resolving home dir: %w", herr)
	}
	root := stateDirIn(h)
	return filepath.Join(root, "postgres", "bin"), filepath.Join(root, "pgdata"), nil
}

// ensureManagedPostgresBinaries installs the managed PostgreSQL binaries under
// root when needed and returns their bin dir. The binaries follow the data
// directory: a cluster initialized with 16 keeps 16, and a new one gets 18
// (#2570), since a 16 cluster does not start on 18.
func ensureManagedPostgresBinaries(ctx context.Context, out io.Writer, root string) (string, error) {
	libc, glibc := detectLibc(), ""
	if runtime.GOOS == "linux" && libc != "musl" {
		glibc = setup.HostGlibcVersion(ctx)
	}
	major, err := setup.DataDirPostgresMajor(filepath.Join(root, "pgdata"))
	if err != nil {
		return "", err
	}
	binDir, err := setup.EnsurePostgres(ctx, setup.EnsureOpts{
		Home: root, GOOS: runtime.GOOS, GOARCH: runtime.GOARCH, Libc: libc, Glibc: glibc,
		PostgresMajor: major,
		Stat:          os.Stat,
		Logf:          func(format string, a ...any) { devPrintf(out, "  "+format+"\n", a...) },
	})
	if err != nil {
		return "", fmt.Errorf("installing managed Postgres: %w", err)
	}
	return binDir, nil
}

// startManagedPostgres downloads the relocatable PostgreSQL if needed, initdb's a
// per-user data dir on first run, and starts it on a Unix socket in that data dir
// (TCP disabled) — so dev-DB creation, migrations, and the server reach it only
// through the per-user socket and never collide with, or connect to, a foreign
// Postgres bound to localhost:5432. Idempotent: an already-running cluster is
// left as is. trust auth is safe here: the socket lives in the user's own
// ~/.dexaflow, the same single-user threat model as the Docker datastore.
//
// started reports whether THIS call started the cluster. Only then may the
// caller stop it: a cluster found running may belong to a running
// `dexaflow lite migrate-key`, whose session a stop would kill (ADR 0065
// section 3, "leave the cluster as found").
func startManagedPostgres(ctx context.Context, cmd *cobra.Command) (started bool, err error) {
	out := cmd.OutOrStdout()
	h, herr := os.UserHomeDir()
	if herr != nil {
		return false, fmt.Errorf("resolving home dir: %w", herr)
	}
	root := stateDirIn(h)
	if perr := managedUpgradePending(root); perr != nil {
		return false, perr
	}
	binDir, eerr := ensureManagedPostgresBinaries(ctx, out, root)
	if eerr != nil {
		return false, eerr
	}
	dataDir := filepath.Join(root, "pgdata")
	if serr := checkSocketPathLen(dataDir); serr != nil {
		return false, serr
	}
	// Pre-flight: below glibc 2.36 and on musl the relocatable Postgres links
	// system libraries it does not bundle (libxml2, Kerberos, OpenSSL 3, zstd,
	// lz4; ICU on musl). On a minimal host (a bare ubuntu:22.04 container,
	// Alpine) some are absent and the server dies with a cryptic loader error. Probe the `postgres` binary
	// (it has the widest dependency set, wider than initdb) and fail naming the
	// missing libraries and the packages that carry them (#279).
	pgBin := filepath.Join(binDir, "postgres")
	var probeErr strings.Builder
	probe := exec.CommandContext(ctx, pgBin, "--version") //nolint:gosec // managed binary + fixed arg
	probe.Stderr = &probeErr
	if verr := probe.Run(); verr != nil {
		libs := missingPGLibs(ctx, pgBin, probeErr.String())
		return false, managedPGLibsError(libs, hostPackageManager(readOSRelease()), os.Geteuid() == 0, verr)
	}

	// Our cluster already accepting connections on its socket? leave it (idempotent
	// across lite runs). Probing the socket dir — not 127.0.0.1 — means a foreign
	// Postgres on 5432 is never mistaken for ours.
	if exec.CommandContext(ctx, filepath.Join(binDir, "pg_isready"), "-h", dataDir, "-p", "5432").Run() == nil { //nolint:gosec // managed binary + fixed args
		devPrintln(out, "▸ managed Postgres already running")
		return false, nil
	}
	if _, serr := os.Stat(filepath.Join(dataDir, "PG_VERSION")); os.IsNotExist(serr) {
		devPrintln(out, "▸ initializing managed Postgres data dir …")
		if ierr := initManagedCluster(ctx, binDir, dataDir, cmd.ErrOrStderr()); ierr != nil {
			return false, ierr
		}
	}
	devPrintln(out, "▸ starting managed Postgres (no Docker) …")
	logFile := filepath.Join(root, "dev", "postgres.log")
	if mkErr := os.MkdirAll(filepath.Dir(logFile), 0o750); mkErr != nil {
		return false, fmt.Errorf("creating postgres log dir: %w", mkErr)
	}
	if rerr := pgCtlStart(ctx, binDir, dataDir, logFile, cmd.ErrOrStderr()); rerr != nil {
		return false, rerr
	}
	if major, merr := setup.DataDirPostgresMajor(dataDir); merr == nil && major == setup.PostgresMajor16 {
		devPrintln(out, "▸ the managed Postgres runs PostgreSQL 16 (data from before 0.6.1); `dexaflow local postgres upgrade` moves it to 18")
	}
	return true, nil
}

// initManagedCluster initdb's dataDir with binDir's initdb and pins the
// socket-only listener in its postgresql.conf.
func initManagedCluster(ctx context.Context, binDir, dataDir string, stderr io.Writer) error {
	id := exec.CommandContext(ctx, filepath.Join(binDir, "initdb"), //nolint:gosec // managed binary + fixed args
		"-D", dataDir, "-U", "leoflow", "-A", "trust", "--encoding=UTF8", "--locale=C")
	// Force a valid, deterministic locale: a host (e.g. an SSH session from
	// macOS forwarding LC_CTYPE=UTF-8) may export a locale initdb rejects on
	// Linux ("invalid locale settings"). --locale=C pins the cluster; the
	// sanitized env keeps initdb itself from choking on the inherited one.
	id.Env = pgLocaleEnv(os.Environ())
	id.Stdout, id.Stderr = io.Discard, stderr
	if rerr := id.Run(); rerr != nil {
		return fmt.Errorf("initdb failed%s: %w", managedPGHint, rerr)
	}
	// Pin the socket-only listener in postgresql.conf rather than via pg_ctl -o:
	// the conf parser quotes paths natively, so a data dir with spaces works and
	// we avoid the fragile space-split of an -o option string.
	return appendManagedPGConf(dataDir, dataDir)
}

// appendManagedPGConf appends the socket-only settings, with the socket in
// socketDir, to dataDir's postgresql.conf. A later line wins over an earlier
// one, so appending again moves the socket (a data dir moved into place by an
// upgrade, #2571).
func appendManagedPGConf(dataDir, socketDir string) error {
	confPath := filepath.Join(dataDir, "postgresql.conf")
	cf, oerr := os.OpenFile(confPath, os.O_APPEND|os.O_WRONLY, 0o600) //nolint:gosec // path derived from our per-user data dir
	if oerr != nil {
		return fmt.Errorf("opening %s: %w", confPath, oerr)
	}
	if _, werr := cf.WriteString(managedPGConfLines(socketDir)); werr != nil {
		_ = cf.Close() //nolint:errcheck // already returning an error
		return fmt.Errorf("writing managed Postgres config: %w", werr)
	}
	if cerr := cf.Close(); cerr != nil {
		return fmt.Errorf("closing %s: %w", confPath, cerr)
	}
	return nil
}

// pgCtlStart starts the cluster in dataDir with binDir's pg_ctl, logging to
// logFile. The socket-only listener is configured in postgresql.conf at
// initdb time, so pg_ctl needs no -o options carrying the data-dir path.
func pgCtlStart(ctx context.Context, binDir, dataDir, logFile string, stderr io.Writer) error {
	start := exec.CommandContext(ctx, filepath.Join(binDir, "pg_ctl"), //nolint:gosec // managed binary + fixed args
		"-D", dataDir, "-l", logFile, "-w", "-t", "30", "start")
	start.Env = pgLocaleEnv(os.Environ())
	start.Stdout, start.Stderr = io.Discard, stderr
	if rerr := start.Run(); rerr != nil {
		return fmt.Errorf("starting managed Postgres (see %s)%s: %w", logFile, managedPGHint, rerr)
	}
	return nil
}

// pgCtlStop stops the cluster in dataDir with binDir's pg_ctl (fast mode).
func pgCtlStop(ctx context.Context, binDir, dataDir string) error {
	c := exec.CommandContext(ctx, filepath.Join(binDir, "pg_ctl"), "-D", dataDir, "stop", "-m", "fast", "-w") //nolint:gosec // managed binary + fixed args
	var stderr strings.Builder
	c.Stdout, c.Stderr = io.Discard, &stderr
	if err := c.Run(); err != nil {
		return fmt.Errorf("stopping the Postgres in %s: %w: %s", dataDir, err, strings.TrimSpace(stderr.String()))
	}
	return nil
}

// stopManagedPostgres stops the managed cluster (best-effort), leaving its data
// dir intact for the next run.
func stopManagedPostgres(cmd *cobra.Command) {
	binDir, dataDir, err := managedPGPaths()
	if err != nil {
		return
	}
	if _, serr := os.Stat(filepath.Join(binDir, "pg_ctl")); serr != nil {
		return
	}
	devPrintln(cmd.OutOrStdout(), "▸ stopping managed Postgres …")
	c := exec.CommandContext(context.Background(), filepath.Join(binDir, "pg_ctl"), "-D", dataDir, "stop", "-m", "fast") //nolint:gosec // managed binary + fixed args
	c.Stdout, c.Stderr = io.Discard, io.Discard
	_ = c.Run() //nolint:errcheck // best-effort stop on shutdown
}

// managedCleanup returns stop when this run started the cluster, else a no-op.
func managedCleanup(started bool, stop func()) func() {
	if !started {
		return func() {}
	}
	return stop
}

// managedPGHint is appended to managed-Postgres startup failures: if the
// relocatable build can't run on this host (very old glibc, musl, locale), the
// Docker datastore is the escape hatch.
const managedPGHint = ", if the managed Postgres can't run on this host (very old glibc, musl, or a locale issue), use `dexaflow local --postgres docker`"

// maxUnixSocketPath is a conservative cap on the managed Postgres socket path.
// The OS sun_path limit is ~104 (macOS) to ~108 (Linux); we guard below it so a
// deep HOME fails with a clear message instead of a cryptic Postgres error.
const maxUnixSocketPath = 100

// managedPGConfLines are the socket-only settings appended to postgresql.conf at
// initdb time: TCP off, the Unix socket in the per-user data dir, port 5432 (so
// the socket file is .s.PGSQL.5432). The data dir is single-quoted, so a path
// with spaces is parsed correctly (unlike a space-split pg_ctl -o string).
func managedPGConfLines(dataDir string) string {
	return "\n# Dexaflow Local: socket-only datastore (no TCP), socket in the data dir.\n" +
		"listen_addresses = ''\n" +
		"unix_socket_directories = '" + dataDir + "'\n" +
		"port = 5432\n"
}

// checkSocketPathLen fails loud when the managed Postgres Unix socket path would
// exceed the OS limit (e.g. a deeply nested HOME / service account), pointing at
// the workaround instead of letting Postgres emit a cryptic socket error.
func checkSocketPathLen(dataDir string) error {
	sock := filepath.Join(dataDir, ".s.PGSQL.5432")
	if len(sock) > maxUnixSocketPath {
		return fmt.Errorf("managed Postgres socket path is too long (%d > %d chars): %s\n"+
			"  your home directory is too deeply nested for a Unix socket.\n"+
			"  use `dexaflow local --postgres docker`, or set a shorter HOME",
			len(sock), maxUnixSocketPath, sock)
	}
	return nil
}

// pgLocaleEnv returns env with any inherited LANG/LC_* removed and a valid,
// deterministic LANG=C / LC_ALL=C forced, so initdb and pg_ctl never inherit a
// locale Linux rejects — e.g. an SSH session from macOS forwards LC_CTYPE=UTF-8,
// which is invalid on glibc and made initdb fail ("invalid locale settings").
func pgLocaleEnv(base []string) []string {
	out := make([]string, 0, len(base)+2)
	for _, kv := range base {
		if strings.HasPrefix(kv, "LANG=") || strings.HasPrefix(kv, "LC_") {
			continue
		}
		out = append(out, kv)
	}
	return append(out, "LANG=C", "LC_ALL=C")
}

// detectLibc reports the host libc ("glibc"/"musl" on linux, "" on darwin) so the
// matching relocatable PostgreSQL build is selected.
func detectLibc() string {
	return hostProbe().Libc
}

// dockerAvailable reports whether Docker is usable on this host, used to resolve
// the "auto" executor (k3d when present, else subprocess).
func dockerAvailable() bool {
	return hostProbe().Docker
}

// hostProbe runs the shared environment detection once per call site.
func hostProbe() setup.Report {
	return setup.Detect(setup.Probe{
		GOOS: runtime.GOOS, GOARCH: runtime.GOARCH,
		LookPath: exec.LookPath, Stat: os.Stat, Getwd: os.Getwd,
	})
}

// autoExecutor resolves an "auto" --executor at run time (detecting Docker) and
// prints which path it chose; a non-auto value is returned unchanged.
func autoExecutor(cmd *cobra.Command, flag string) string {
	if flag != "auto" {
		return flag
	}
	present := dockerAvailable()
	mode := resolveExecutor("auto", present && dockerResponsive(cmdContext(cmd)))
	devPrintln(cmd.OutOrStdout(), executorNote(mode, present))
	return mode
}

// executorNote is the user-facing line for the resolved executor, naming a
// present-but-unresponsive Docker so the user fixes it (or forces a choice)
// instead of seeing the misleading "no Docker detected" (#403).
func executorNote(mode string, dockerPresent bool) string {
	switch {
	case mode != "subprocess":
		return "▸ Docker detected — using the k3d executor (pod-per-task). Pass --executor subprocess for a no-Docker run."
	case dockerPresent:
		return "⚠ Docker detected but not responding — running tasks via the subprocess executor (no isolation, dev-only). Fix Docker for pod-per-task (k3d), or pass --executor k8s."
	default:
		return "⚠ no Docker detected — running tasks via the subprocess executor (no isolation, dev-only). Install Docker for pod-per-task (k3d), or pass --executor k8s."
	}
}

// resolveExecutor maps the --executor flag to a concrete mode: "auto" picks k3d
// when Docker is available, else the subprocess executor (Docker-free); any
// explicit value is returned unchanged.
func resolveExecutor(flag string, dockerOK bool) string {
	if flag != "auto" {
		return flag
	}
	if dockerOK {
		return "k8s"
	}
	return "subprocess"
}
