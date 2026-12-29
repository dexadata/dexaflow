package executor

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/envcompat"
)

// materializeWorkDir stages req.Source into a per-task-instance temp dir as a
// `dag.py` file, so the spawned agent's `python -m leoflow_runtime dag:<task>`
// can importlib it without depending on a globally-correct CWD. Used by the
// SubprocessExecutor (Lite). An empty source returns ("", no-op cleanup, nil)
// so the executor falls back to its configured global workdir: preserving the
// Pro/K8s path where the source lives inside the container image.
//
// projectDir, when set, is the DAG's project view (resolveLiteProjectForDag):
// every entry at its top level except dag.py is linked into the temp dir, so
// the helper modules, SQL files and templates a build would ship beside
// dag.py are where the task looks for them (the working directory, sys.path
// and the directory of __file__), as they are in the image. dag.py stays the
// version's source, never the file on disk. Links, not copies: the task sees
// the project's files as they are on disk.
//
// The dir name embeds the task_instance_id so concurrent dispatches do not
// collide and an operator inspecting /tmp can map a leftover dir back to its
// run. Caller MUST defer cleanup() so dirs don't pile up across tasks; cleanup
// removes the links, never what they point at.
func materializeWorkDir(source, taskInstanceID, projectDir string) (workDir string, cleanup func(), err error) {
	noop := func() {}
	if source == "" {
		return "", noop, nil
	}
	prefix := fmt.Sprintf("leoflow-%s-", taskInstanceID)
	dir, mkErr := os.MkdirTemp("", prefix)
	if mkErr != nil {
		return "", noop, fmt.Errorf("staging task workdir: %w", mkErr)
	}
	cleanup = func() {
		if rmErr := os.RemoveAll(dir); rmErr != nil {
			slog.Warn("removing task workdir", "dir", dir, "error", rmErr)
		}
	}
	dagPath := filepath.Join(dir, "dag.py")
	if werr := os.WriteFile(dagPath, []byte(source), 0o600); werr != nil {
		cleanup()
		return "", noop, fmt.Errorf("writing materialized dag.py: %w", werr)
	}
	if lerr := linkProjectFiles(dir, projectDir); lerr != nil {
		cleanup()
		return "", noop, lerr
	}
	return dir, cleanup, nil
}

// linkProjectFiles links every top-level entry of projectDir except dag.py
// into dir. An empty projectDir links nothing.
func linkProjectFiles(dir, projectDir string) error {
	if projectDir == "" {
		return nil
	}
	entries, err := os.ReadDir(projectDir)
	if err != nil {
		return fmt.Errorf("reading the DAG's project directory %s: %w", projectDir, err)
	}
	for _, e := range entries {
		if e.Name() == "dag.py" {
			continue
		}
		if lerr := os.Symlink(filepath.Join(projectDir, e.Name()), filepath.Join(dir, e.Name())); lerr != nil {
			return fmt.Errorf("linking %s from the DAG's project into the task workdir: %w", e.Name(), lerr)
		}
	}
	return nil
}

// resolveLiteProjectForDag returns the DAG's project view, the
// domain.LiteProjectLink link `dexaflow lite` keeps in the DAG's venv
// directory (<venvsRoot>/<dagID>/) to what a build of the project would ship
// beside dag.py, and "" when either field is empty or the link does not lead
// to a directory, so the task gets dag.py alone.
func resolveLiteProjectForDag(venvsRoot, dagID string) string {
	if venvsRoot == "" || dagID == "" {
		return ""
	}
	view := filepath.Join(venvsRoot, domain.LiteDagDirName(dagID), domain.LiteProjectLink)
	if info, err := os.Stat(view); err != nil || !info.IsDir() {
		return ""
	}
	// The link's own path, not its target: `dexaflow lite` swaps the target on
	// a reload and removes the old one, and a task in flight keeps finding its
	// files through the link.
	return view
}

// SubprocessExecutor runs the agent as a host subprocess with no isolation. It
// is for dev mode only and logs a prominent warning on construction.
type SubprocessExecutor struct {
	agentPath string
	workDir   string
	// liteVenvsRoot, when set (Lite-only via LEOFLOW_LITE_VENVS_ROOT), is the
	// directory where each DAG owns its own venv at
	// <root>/<dag_id>/bin/python. Execute consults it per-task and overrides
	// the agent's inherited LEOFLOW_PYTHON so the right venv runs the right
	// DAG. Empty in Pro / k8s / cluster-mode Lite.
	liteVenvsRoot string
	// pidDir holds one PID record per spawned attempt (see SetPIDDir), the
	// source of AttemptProcessAlive, which the Lite reapers gate on.
	pidDir string
	// orphanGrace and orphanKillWait bound StopOrphanedTask: how long an
	// orphaned task group gets to exit after SIGTERM, then after SIGKILL.
	orphanGrace    time.Duration
	orphanKillWait time.Duration
	// stagingRoot holds one directory per DAG run with staging enabled, the
	// Lite stand-in for the run's staging volume (ADR 0022); staging records
	// each one so GCStagingDirs frees it on the volume's lifecycle.
	stagingRoot string
	staging     StagingStore
	logger      *slog.Logger
}

// localVenvsRoot is the per-DAG venvs root `dexaflow local` hands its server:
// DEXAFLOW_LOCAL_VENVS_ROOT (or LEOFLOW_LOCAL_VENVS_ROOT), then the names from
// before the Local rename, DEXAFLOW_LITE_VENVS_ROOT and LEOFLOW_LITE_VENVS_ROOT
// (#2870). "" when none is set.
func localVenvsRoot() string {
	for _, suffix := range []string{"LOCAL_VENVS_ROOT", "LITE_VENVS_ROOT"} {
		if v, ok := envcompat.Lookup(suffix); ok {
			return v
		}
	}
	return ""
}

// NewSubprocessExecutor builds a SubprocessExecutor running the given agent
// binary. It warns that user code runs unsandboxed. The per-DAG venv root
// is read from LEOFLOW_LITE_VENVS_ROOT at construction time so the executor
// can pick the right Python for each task without a follow-up call.
func NewSubprocessExecutor(agentPath string, logger *slog.Logger) *SubprocessExecutor {
	logger.Warn("subprocess executor active; user code runs without isolation. Do NOT use in production")
	return &SubprocessExecutor{
		agentPath:      agentPath,
		liteVenvsRoot:  localVenvsRoot(),
		pidDir:         defaultAgentPIDDir(),
		stagingRoot:    filepath.Join(os.TempDir(), "dexaflow-staging"),
		orphanGrace:    defaultOrphanGrace,
		orphanKillWait: defaultOrphanKillWait,
		logger:         logger,
	}
}

// resolveLitePythonForDag returns the per-DAG venv interpreter at
// <venvsRoot>/<dagID>/bin/python when both fields are non-empty AND the file
// exists, and "" otherwise (so the caller keeps the inherited LEOFLOW_PYTHON).
// Pulled out so it can be unit-tested without spawning a subprocess (the bug
// class is silent fallback to the wrong venv: exactly what an integration
// test would mask).
func resolveLitePythonForDag(venvsRoot, dagID string) string {
	if venvsRoot == "" || dagID == "" {
		return ""
	}
	candidate := filepath.Join(venvsRoot, domain.LiteDagDirName(dagID), "bin", "python")
	if _, err := os.Stat(candidate); err != nil {
		return ""
	}
	return candidate
}

// SetWorkDir sets the working directory the agent runs in. In a task pod the
// image's WORKDIR holds the DAG code; on a dev host `dexaflow lite` points this at
// the project directory so the agent can import the user's dag.py. Empty keeps
// the parent process's working directory.
func (e *SubprocessExecutor) SetWorkDir(dir string) { e.workDir = dir }

// SetStagingRoot sets the directory under which each run with staging enabled
// gets its staging directory. The default is dexaflow-staging in the system
// temporary directory.
func (e *SubprocessExecutor) SetStagingRoot(dir string) { e.stagingRoot = dir }

// SetStagingStore records each run's staging directory in the metadatabase,
// as the Kubernetes executor records the run's PVC, so GCStagingDirs frees it
// on the same lifecycle (ADR 0022). Without one, nothing is recorded and the
// GC does nothing.
func (e *SubprocessExecutor) SetStagingStore(s StagingStore) { e.staging = s }

// prependVenvBin puts a per-DAG venv's bin dir ahead of basePATH so
// venv-installed console scripts (e.g. `dbt`) resolve for bash tasks: the PATH
// analog of resolveLitePythonForDag, which only wires `python` for Python
// tasks. perDagPy is the venv interpreter (…/bin/python); an empty one returns
// basePATH unchanged. Without this a dbt model task runs bare `dbt` against the
// system PATH and fails with exit 127.
func prependVenvBin(perDagPy, basePATH string) string {
	if perDagPy == "" {
		return basePATH
	}
	bin := filepath.Dir(perDagPy)
	if basePATH == "" {
		return bin
	}
	return bin + string(os.PathListSeparator) + basePATH
}

// perDagVenvEnv is the environment that points the agent at a per-DAG venv:
// the interpreter under both of its names, and the venv's bin ahead of PATH.
// Both names matter: the server mirrors its own LEOFLOW_PYTHON (the boot venv)
// onto DEXAFLOW_PYTHON at startup, the agent inherits both, and when the two
// differ the agent keeps DEXAFLOW_PYTHON. Overriding LEOFLOW_PYTHON alone would
// leave every DAG running in the boot venv.
func perDagVenvEnv(perDagPy, basePATH string) []string {
	return []string{
		"LEOFLOW_PYTHON=" + perDagPy,
		"DEXAFLOW_PYTHON=" + perDagPy,
		"PATH=" + prependVenvBin(perDagPy, basePATH),
	}
}

// agentEnv builds the environment injected into the agent process. The
// agent dials the server on loopback without TLS, and says so with
// LEOFLOW_AGENT_INSECURE=true unless the server process was started with a
// value of its own, which the agent inherits: the agent's own default becomes
// TLS in v1.0.0 (#2690), and a Lite run must not depend on it.
func agentEnv(req Request) []string {
	env := make([]string, 0, 4+len(req.Env))
	env = append(env,
		"LEOFLOW_CONTROL_PLANE_ADDR="+req.ControlPlaneAddr,
		"LEOFLOW_AGENT_TOKEN="+req.AgentToken,
		"LEOFLOW_TASK_INSTANCE_ID="+req.TaskInstanceID,
	)
	if os.Getenv("LEOFLOW_AGENT_INSECURE") == "" {
		env = append(env, "LEOFLOW_AGENT_INSECURE=true")
	}
	// The operator's external secrets backend (ADR 0060), as podEnv delivers it:
	// before the author's env, which cannot carry LEOFLOW_ keys (#828). The agent
	// inherits the server's environment, so this only adds what the server read
	// from its config file.
	if req.SecretsBackend != "" {
		env = append(env, bothNames("SECRETS_BACKEND", req.SecretsBackend)...)
		env = append(env, bothNames("SECRETS_BACKEND_KWARGS", req.SecretsBackendKwargs)...)
	}
	for k, v := range req.Env {
		env = append(env, k+"="+v)
	}
	return env
}

// bothNames sets a variable under both its prefixes. The agent mirrors its
// environment at startup and the DEXAFLOW_ name wins a conflict, so a value
// set only as LEOFLOW_ would lose to one the host shell exported as
// DEXAFLOW_ and the server passed on.
func bothNames(suffix, value string) []string {
	return []string{"LEOFLOW_" + suffix + "=" + value, "DEXAFLOW_" + suffix + "=" + value}
}

// pythonPathEnv puts the task's work dir first on PYTHONPATH, as the generated
// image's ENV PYTHONPATH puts the directory holding dag.py, so a child process
// of the task (a BashOperator running `python scripts/x.py`) imports the
// project's modules locally as it does in a pod. What the host's PYTHONPATH
// held stays after it, since a Lite task inherits the host environment.
// The runtime itself needs none of this: `python -m` already puts its
// working directory on sys.path.
func pythonPathEnv(workDir, inherited string) []string {
	if workDir == "" {
		return nil
	}
	if inherited == "" {
		return []string{"PYTHONPATH=" + workDir}
	}
	return []string{"PYTHONPATH=" + workDir + string(os.PathListSeparator) + inherited}
}

// subprocessStopGraceEnv gives the Lite agent the stop grace a task pod gets
// (stopGraceEnv), so a stopped task has the same time for on_kill locally.
func subprocessStopGraceEnv(req Request) []string {
	stop, ok := stopGraceSeconds(req)
	if !ok {
		return nil
	}
	return []string{stopGraceEnvName + "=" + strconv.FormatInt(stop, 10)}
}

// stagingDir creates, on first use, the directory a run with staging enabled
// shares between its tasks, the Lite stand-in for the run's staging volume
// (ADR 0022). It is named after the run's claim, so every task, retry and
// clear+re-run of the run finds the same one, and recorded under that name so
// GCStagingDirs removes it when the PVC GC would delete the claim. 0700: like
// the volume, only the run's tasks use it. Empty when the run has no staging.
func (e *SubprocessExecutor) stagingDir(ctx context.Context, req Request) (string, error) {
	if req.StagingClaim == "" {
		return "", nil
	}
	if !isPlainName(req.StagingClaim) {
		return "", fmt.Errorf("staging claim %q is not a plain directory name", req.StagingClaim)
	}
	if err := ensurePrivateDir(e.stagingRoot); err != nil {
		return "", err
	}
	dir := filepath.Join(e.stagingRoot, req.StagingClaim)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", fmt.Errorf("creating staging dir %s: %w", dir, err)
	}
	if err := os.Chmod(dir, 0o700); err != nil { //nolint:gosec // a directory: 0700 is the owner-only mode G302 asks for files
		return "", fmt.Errorf("restricting staging dir %s: %w", dir, err)
	}
	if e.staging != nil {
		size := req.StagingSize
		if size == "" {
			size = defaultStagingSize
		}
		if err := e.staging.RecordStagingVolume(ctx, req.TenantID, req.DagID, req.RunID, req.StagingClaim, size); err != nil {
			return "", fmt.Errorf("recording staging dir %s: %w", req.StagingClaim, err)
		}
	}
	return dir, nil
}

// ensurePrivateDir creates dir 0700 if it is missing and refuses one that is
// not a real directory of this user that only this user can write: the
// default root sits in the system temporary directory, which other users of
// the host can write to, and a root someone else planted (or a link to one)
// would let them read or swap a run's staged data.
func ensurePrivateDir(dir string) error {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("creating staging root %s: %w", dir, err)
	}
	fi, err := os.Lstat(dir)
	if err != nil {
		return fmt.Errorf("checking staging root %s: %w", dir, err)
	}
	if !fi.IsDir() {
		return fmt.Errorf("staging root %s is not a directory", dir)
	}
	if fi.Mode().Perm()&0o022 != 0 {
		return fmt.Errorf("staging root %s is writable by other users (mode %v)", dir, fi.Mode().Perm())
	}
	if !ownedByCurrentUser(fi) {
		return fmt.Errorf("staging root %s belongs to another user", dir)
	}
	return nil
}

// isPlainName reports whether name is one path element: never empty, ".",
// "..", or anything with a separator, so it cannot leave the staging root.
func isPlainName(name string) bool {
	return name != "" && name != "." && name != ".." && !strings.ContainsAny(name, `/\`) && filepath.Base(name) == name
}

// GCStagingDirs removes the staging directories of runs whose volume the PVC
// GC would delete (stagingDeleteDecision): a succeeded run's at once, a failed
// run's once ttl has passed since it ended, one whose run is gone once it is
// older than ttl. Each removal is marked in the metadatabase with its reason.
// A no-op without a StagingStore.
func (e *SubprocessExecutor) GCStagingDirs(ctx context.Context, ttl time.Duration) error {
	if e.staging == nil {
		return nil
	}
	vols, err := e.staging.ListActiveStagingVolumes(ctx)
	if err != nil {
		return fmt.Errorf("listing active staging dirs: %w", err)
	}
	var errs []error
	now := time.Now()
	for _, v := range vols {
		reason, drop := stagingDeleteDecision(v, now, ttl)
		if !drop {
			continue
		}
		if !isPlainName(v.PVCName) {
			errs = append(errs, fmt.Errorf("staging dir %q is not a plain directory name; left alone", v.PVCName))
			continue
		}
		if rerr := os.RemoveAll(filepath.Join(e.stagingRoot, v.PVCName)); rerr != nil {
			errs = append(errs, fmt.Errorf("removing staging dir %s: %w", v.PVCName, rerr))
			continue
		}
		if merr := e.staging.MarkStagingDeleted(ctx, v.PVCName, reason); merr != nil {
			errs = append(errs, fmt.Errorf("recording staging dir removal %s: %w", v.PVCName, merr))
		}
	}
	return errors.Join(errs...)
}

// dbtScratchEnv points dbt's profiles/target/logs at a private per-task scratch
// dir, mirroring the pod base image's ENV (runtime/Dockerfile) so a Lite dbt task
// never writes profiles.yml (which carries the connection secret) into its CWD:
// the dbt project in the user's working tree, where it would clobber the repo's
// versioned profiles.yml (#882). Harmless for non-dbt tasks (they ignore it).
func dbtScratchEnv(scratch string) []string {
	return []string{
		"DBT_PROFILES_DIR=" + scratch,
		"DBT_TARGET_PATH=" + filepath.Join(scratch, "target"),
		"DBT_LOG_PATH=" + filepath.Join(scratch, "logs"),
	}
}

// engineScratchEnv names the agent's root for a stream task's contract
// files; the agent's Runner.EngineDir.
const engineScratchEnv = "DEXAFLOW_ENGINE_SCRATCH_DIR"

// agentScratch is the private per-dispatch dirs this server makes for an
// agent and removes once the agent process exits: the dbt scratch (#882) and
// the engine's contract files root.
type agentScratch struct{ dbt, engine string }

// newAgentScratch makes both dirs (MkdirTemp is 0700).
func newAgentScratch() (agentScratch, error) {
	dbt, err := os.MkdirTemp("", "leoflow-dbt-")
	if err != nil {
		return agentScratch{}, err
	}
	engine, err := os.MkdirTemp("", "dexaflow-engine-")
	if err != nil {
		_ = os.RemoveAll(dbt) //nolint:errcheck // best-effort cleanup of the dbt scratch dir
		return agentScratch{}, err
	}
	return agentScratch{dbt: dbt, engine: engine}, nil
}

// remove deletes both dirs, best effort.
func (s agentScratch) remove() {
	for _, dir := range []string{s.dbt, s.engine} {
		if err := os.RemoveAll(dir); err != nil {
			slog.Warn("removing task scratch dir", "dir", dir, "error", err)
		}
	}
}

// dbtResumeDir is the Lite stand-in for the Kubernetes staging volume as far as
// dbt resumption goes (#569): a directory per run, outside the per-task
// scratch, so a retry of a fused dbt group finds what the attempt before left.
// The runtime creates it (0700) and removes a task's part once the task
// succeeds. Hashed, so the run id's characters never reach the path.
func dbtResumeDir(tenant, dagID, runID string) string {
	sum := sha256.Sum256([]byte(tenant + "\x00" + dagID + "\x00" + runID))
	return filepath.Join(os.TempDir(), "dexaflow-dbt-resume", hex.EncodeToString(sum[:12]))
}

// Execute launches the agent subprocess and returns once it has started, like
// the Kubernetes executor creating a pod. The agent reports its own task state
// over gRPC, so the scheduler can record the task as queued before the agent
// finishes; running it synchronously here would let the agent report success
// before the scheduler recorded queued, and the queued write would clobber it.
// A non-zero exit is therefore NOT a synchronous error; only a failure to start
// is. The process is reaped in the background.
//
// A subprocess dispatch failure is always Rejected: a Lite executor talks to no
// apiserver, so its errors are never cluster backpressure: this preserves
// today's "every Lite error is permanent" behavior across the typed seam (ADR
// 0051 Phase 4). Success is Dispatched (the agent reports its terminal state
// over gRPC).
func (e *SubprocessExecutor) Execute(ctx context.Context, req Request) (Disposition, error) {
	// Materialize the DAG's source into a per-TI temp dir so `python -m
	// leoflow_runtime dag:<task>` can importlib it. Mirrors the Pro container's
	// "source is staged at the worker's CWD" contract, but without Docker.
	// Empty source falls back to the configured global workdir for backwards
	// compatibility with the scaffolded single-DAG Lite layout.
	workDir, cleanupWorkDir, err := materializeWorkDir(req.Source, req.TaskInstanceID, resolveLiteProjectForDag(e.liteVenvsRoot, req.DagID))
	if err != nil {
		e.logger.Error("staging task workdir failed",
			"task", req.TaskID, "task_instance_id", req.TaskInstanceID, "error", err)
		return Rejected, err
	}
	if workDir == "" {
		workDir = e.workDir
	}
	// Entry log (Lima Bug 2 diagnostic, 2026-05-31): if a manual trigger sits
	// in queued forever and this line is absent, the scheduler never reached
	// Execute(); if present and the next line is absent, cmd.Start() failed.
	e.logger.Info("spawning agent subprocess",
		"task", req.TaskID, "run", req.RunID, "agent_path", e.agentPath, "work_dir", workDir,
		"materialized_source", req.Source != "")
	// WithoutCancel detaches the agent from the dispatch context: like a pod, it
	// must run to completion and report its own terminal state over gRPC. Binding
	// it to ctx would SIGKILL the agent when the dispatch ctx is canceled (surfacing
	// as "signal: killed" and a falsely failed task), mirroring the inline runner.
	// #882: give the Lite task the SAME private dbt scratch the pod base image
	// provides (runtime/Dockerfile DBT_PROFILES_DIR/TARGET/LOG), so dbt writes
	// profiles.yml/target/logs there: never the task's CWD (the dbt project in the
	// user's working tree), where the generated profiles.yml would clobber the
	// repo's versioned one with the connection secret in clear. A private per-TI
	// dir (MkdirTemp is 0700), removed with the workdir when the task exits.
	//
	// A stream task's contract files, its connection credentials among them
	// (ADR 0126 item 3), go under a second private dir removed the same way:
	// the agent removes its files when the engine exits, and this server
	// removes the dir once the agent process exits, a SIGKILL included.
	scratch, err := newAgentScratch()
	if err != nil {
		cleanupWorkDir()
		e.logger.Error("creating task scratch dirs failed", "task", req.TaskID, "error", err)
		return Rejected, fmt.Errorf("creating scratch for task %s: %w", req.TaskID, err)
	}

	staging, err := e.stagingDir(ctx, req)
	if err != nil {
		cleanupWorkDir()
		scratch.remove()
		e.logger.Error("preparing the run's staging dir failed", "task", req.TaskID, "run", req.RunID, "error", err)
		return Rejected, fmt.Errorf("preparing staging dir for task %s: %w", req.TaskID, err)
	}

	cmd := exec.CommandContext(context.WithoutCancel(ctx), e.agentPath) //nolint:gosec // dev-only executor running the trusted agent binary
	cmd.Env = append(os.Environ(), agentEnv(req)...)
	cmd.Env = append(cmd.Env, dbtScratchEnv(scratch.dbt)...)
	cmd.Env = append(cmd.Env, engineScratchEnv+"="+scratch.engine)
	cmd.Env = append(cmd.Env, pythonPathEnv(workDir, os.Getenv("PYTHONPATH"))...)
	cmd.Env = append(cmd.Env, subprocessStopGraceEnv(req)...)
	if staging != "" {
		// The variable a pod's task reads the mount path from (podEnv), which
		// the agent passes to the task (taskVisibleLeoflowEnv).
		cmd.Env = append(cmd.Env, bothNames("STAGING_DIR", staging)...)
	}
	cmd.Env = append(cmd.Env, "LEOFLOW_DBT_RESUME_DIR="+dbtResumeDir(req.TenantID, req.DagID, req.RunID))
	// Lite-only: when a per-DAG venv exists, override the inherited
	// LEOFLOW_PYTHON so the agent's `python -m leoflow_runtime` resolves the
	// DAG's own dependencies. Last write wins in os/exec, so appending here
	// is enough to beat any earlier server-inherited LEOFLOW_PYTHON.
	if perDagPy := resolveLitePythonForDag(e.liteVenvsRoot, req.DagID); perDagPy != "" {
		// Wire the per-DAG venv: LEOFLOW_PYTHON for `python -m ...` tasks, and the
		// venv's bin ahead of PATH so venv console scripts (dbt, etc.) resolve for
		// bash tasks. Last write wins in os/exec, so these beat the inherited env.
		cmd.Env = append(cmd.Env, perDagVenvEnv(perDagPy, os.Getenv("PATH"))...)
	}
	// The agent records its task's process group next to this server's record
	// of the agent itself (#916): the task leads its own group and outlives an
	// agent killed outright, and only the agent learns the group id. The
	// directory must exist before the agent starts, since the agent may write
	// before recordPID below runs.
	if derr := e.ensurePIDDir(); derr != nil {
		cleanupWorkDir()
		scratch.remove()
		e.logger.Error("preparing agent pid dir failed", "task", req.TaskID, "error", derr)
		return Rejected, fmt.Errorf("preparing agent pid dir for task %s: %w", req.TaskID, derr)
	}
	// DEXAFLOW_ is the variable's name; the agent mirrors it onto LEOFLOW_ at
	// startup like every other one (envcompat), and an agent that predates the
	// record ignores it.
	//
	// The agent outlives this server on purpose, so a restart can still take
	// its report; with this server's pid it can also tell when the server is
	// gone for good and stop retrying that report (#2630). The name matches
	// agent.ParentPIDEnv, which this package does not import.
	cmd.Env = append(cmd.Env,
		"DEXAFLOW_TASK_PGID_FILE="+e.groupPath(req.RunID, req.TaskID, req.TryNumber),
		"DEXAFLOW_AGENT_PARENT_PID="+strconv.Itoa(os.Getpid()))
	cmd.Dir = workDir
	// Surface the agent's own diagnostics (it logs to stderr); otherwise an agent
	// that fails to start or connect fails silently. The task's stdout/stderr are
	// shipped separately over gRPC.
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if err := cmd.Start(); err != nil {
		cleanupWorkDir()
		scratch.remove()
		e.logger.Error("agent subprocess failed to start",
			"task", req.TaskID, "agent_path", e.agentPath, "error", err)
		return Rejected, fmt.Errorf("starting agent subprocess for task %s: %w", req.TaskID, err)
	}
	pid := cmd.Process.Pid
	e.logger.Info("agent subprocess started",
		"task", req.TaskID, "run", req.RunID, "pid", pid)
	// Record the agent's PID for its attempt so the reapers can tell a live agent
	// from a dead one, across a restart of this server too (#916, #911). An agent
	// without a record would read dead while it runs, and the dispatch-lost reaper
	// could re-place its attempt beside it, so a failed record stops the agent
	// before it reports anything and fails the dispatch instead.
	if rerr := e.recordPID(req.RunID, req.TaskID, req.TryNumber, pid); rerr != nil {
		_ = cmd.Process.Kill() //nolint:errcheck // best-effort: Wait below collects the exit either way
		_ = cmd.Wait()         //nolint:errcheck // the agent was killed on purpose; its exit status is noise
		cleanupWorkDir()
		scratch.remove()
		e.logger.Error("recording agent pid failed; agent stopped",
			"task", req.TaskID, "run", req.RunID, "pid", pid, "error", rerr)
		return Rejected, fmt.Errorf("recording agent pid for task %s: %w", req.TaskID, rerr)
	}
	go func() {
		defer e.forgetPID(req.RunID, req.TaskID, req.TryNumber, pid)
		defer cleanupWorkDir()
		defer scratch.remove()
		werr := cmd.Wait()
		if werr != nil {
			e.logger.Warn("agent subprocess exited non-zero (the agent reports task state over gRPC)",
				"task", req.TaskID, "pid", cmd.Process.Pid, "error", werr)
			return
		}
		e.logger.Debug("agent subprocess exited cleanly",
			"task", req.TaskID, "pid", cmd.Process.Pid)
	}()
	return Dispatched, nil
}
