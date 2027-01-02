package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"time"
	"unicode"

	"github.com/dexadata/dexaflow/internal/agent/secretsource"
	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// logEventsEnv asks the Python runtime to write structured log events (#2754).
const logEventsEnv = "DEXAFLOW_LOG_EVENTS"

func (r *Runner) buildEnv(ctx context.Context, spec *agentv1.TaskSpec) ([]string, error) {
	// The batched prefetch is not retried (a failure falls back to the
	// per-value reads, which are), but it runs inside the start phase's budget.
	prefetchCtx, cancel := r.phaseContext(ctx, &r.startPhase)
	inner := r.prefetchXCom(prefetchCtx, spec)
	cancel()
	fetcher := retryingFetcher{r: r, phase: &r.startPhase, inner: inner}
	var xcom []string
	for param, upstreams := range spec.GetXcomInputMapping() {
		taskIDs := upstreams.GetTaskIds()
		switch len(taskIDs) {
		case 0:
			// Empty upstream list, parser invariant prevents this, but guard anyway.
			continue
		case 1:
			// Single upstream: deliver the raw return_value JSON as-is, so a task
			// declaring `def f(x: dict)` receives the upstream's dict (not a
			// 1-element list wrapping it). Matches Airflow's TaskFlow semantics.
			resp, err := fetcher.FetchXCom(ctx, &agentv1.FetchXComRequest{
				UpstreamTaskId: taskIDs[0],
				Key:            "return_value",
			})
			if status.Code(err) == codes.NotFound {
				slog.Debug("declared xcom input is absent; leaving it unset", "param", param, "upstream", taskIDs[0])
				continue
			}
			if err != nil {
				return nil, fmt.Errorf("fetching xcom %q from %q: %w", param, taskIDs[0], err)
			}
			kv, err := r.xcomInputEnv(param, resp.GetValue())
			if err != nil {
				return nil, err
			}
			xcom = append(xcom, kv)
		default:
			// Fan-in: each upstream's return_value becomes one element of a JSON
			// array, in declaration order. An absent upstream contributes `null`
			// so the function still receives len(upstreams) elements.
			collected, err := fetchFanInValues(ctx, fetcher, param, taskIDs)
			if err != nil {
				return nil, err
			}
			kv, err := r.xcomInputEnv(param, collected)
			if err != nil {
				return nil, err
			}
			xcom = append(xcom, kv)
		}
	}
	env := mergeEnv(r.Env, spec.GetEnvironment(), xcom)
	// Force-unbuffered Python and explicit UTF-8 for every spawned subprocess,
	// including any python re-execed by the user's task. The `-u` flag on
	// argv (see BuildCommand) only covers the top-level interpreter; this env
	// var also flows to children. Without it, a user's print() bytes may sit
	// in Python's block buffer when the process is killed (SIGKILL/OOM/evict)
	// and never reach the agent's pipe.
	//
	// logEventsEnv makes the runtime write each Python logging record and the
	// task's error as one structured event line, which the control plane
	// stores with its own level, logger and traceback (#2754). Without it a
	// record is plain text at its stream's level and a traceback is one error
	// line per frame.
	env = append(env, "PYTHONUNBUFFERED=1", "PYTHONIOENCODING=UTF-8", logEventsEnv+"=1")
	env = append(env, runContextEnv(spec, r.clockOffset)...)
	byTaskEnv, err := xcomByTaskEnv(ctx, fetcher, spec, r.XComDir)
	if err != nil {
		return nil, err
	}
	env = append(env, byTaskEnv...)
	if callArgs := spec.GetCallArgsJson(); callArgs != "" {
		// TaskFlow literal call args (#115). The runtime decodes this and merges
		// values into the user function's kwargs. XCom upstreams take precedence
		// at runtime for any same-name parameter. The env var name keeps
		// Airflow's DAG-run `params` term free for a future feature (#148).
		env = append(env, "LEOFLOW_CALL_ARGS_JSON="+callArgs)
	}
	if opArgs := spec.GetOperatorArgsJson(); opArgs != "" {
		// Operator constructor kwargs (ADR 0040). The runtime's --operator mode
		// decodes this and instantiates the captured provider operator with it.
		env = append(env, "LEOFLOW_OPERATOR_ARGS="+opArgs)
	}
	return r.finishEnv(ctx, spec, env, fetcher)
}

// finishEnv adds what depends on the runtime that runs the task: the
// secrets, the output paths and the branch files for the Python runtime and
// bash, the contract files for the engine.
func (r *Runner) finishEnv(ctx context.Context, spec *agentv1.TaskSpec, env []string, fetcher xcomFetcher) ([]string, error) {
	if spec.GetOperator() == streamOperator {
		return r.engineEnv(ctx, spec, env, fetcher)
	}
	secretEnv, err := r.secretsEnv(ctx, spec)
	if err != nil {
		return nil, err
	}
	env = append(env, secretEnv...)
	pathEnv, err := r.outputPathEnv()
	if err != nil {
		return nil, err
	}
	env = append(env, pathEnv...)
	brEnv, err := branchEnv(spec, r.BranchPath)
	if err != nil {
		return nil, err
	}
	return append(env, brEnv...), nil
}

// engineEnv finishes the environment of a stream task, which the engine
// runtime runs (ADR 0126 item 3): the connections it declares go in a private
// file as typed fields instead of AIRFLOW_CONN_* values, no variable is
// exported, and the engine starts from an allow list (engineEnvAllowed). The
// return values of the task's upstreams go in the task file, which is how a
// stream's plan, data and commit tasks hand each other the generation and the
// done markers (ADR 0127 items 2 and 4). The operator's connection limit, read
// from the agent's own environment and never the task's, goes in the task file
// too (streamLimitsOf). The directory of the contract files is removed once
// the engine exits (removeStreamFiles).
func (r *Runner) engineEnv(ctx context.Context, spec *agentv1.TaskSpec, env []string, fetcher xcomFetcher) ([]string, error) {
	limits, err := streamLimitsOf(r.Env)
	if err != nil {
		return nil, err
	}
	_, conns, err := r.resolveSecrets(ctx, spec)
	if err != nil {
		return nil, err
	}
	upstream, err := streamUpstream(ctx, fetcher, spec)
	if err != nil {
		return nil, err
	}
	pathEnv, err := r.outputPathEnv()
	if err != nil {
		return nil, err
	}
	root := r.EngineDir
	if root == "" {
		root = r.TmpDir
	}
	env, dir, err := streamEnv(spec, append(env, pathEnv...), conns, upstream, limits, root, streamOutputs{result: r.ReturnPath, skip: r.SkipPath, finalFailure: r.FinalFailurePath})
	r.streamDir = dir
	if err != nil {
		r.removeStreamFiles()
		return nil, err
	}
	return env, nil
}

// removeStreamFiles removes a stream task's contract files, the connections
// file with its credentials first among them.
func (r *Runner) removeStreamFiles() {
	if r.streamDir == "" {
		return
	}
	if err := os.RemoveAll(r.streamDir); err != nil {
		slog.Warn("removing the stream task files", "error", err)
	}
	r.streamDir = ""
}

// outputPathEnv renders the env vars that point the runtime at the agent-owned
// per-task output files, plus the TMPDIR redirect. Each is set only when its path
// field is configured (single-shot leaves some unset). TMPDIR is created and comes
// last so it overrides any TMPDIR inherited from the pod environment.
func (r *Runner) outputPathEnv() ([]string, error) {
	var env []string
	if r.ReturnPath != "" {
		// Tell the runtime to write the return value to the agent's per-task path,
		// not the shared global default, so concurrent tasks and other users never
		// collide on /tmp/leoflow_return_value.json.
		env = append(env, "LEOFLOW_RETURN_VALUE_PATH="+r.ReturnPath)
	}
	if r.LinksPath != "" {
		// The runtime writes the operator's computed extra-links here (#375).
		env = append(env, "LEOFLOW_EXTRA_LINKS_PATH="+r.LinksPath)
	}
	if r.PushesPath != "" {
		// The runtime writes the operator's custom-keyed XCom pushes here (multi-key
		// XCom). Off the LEOFLOW_XCOM_ prefix so _merge_operator_xcom does not consume it.
		env = append(env, "LEOFLOW_PUSHES_PATH="+r.PushesPath)
	}
	if r.ReschedulePath != "" {
		// A reschedule-mode sensor writes its next-poke time here and exits with
		// rescheduleExitCode; the agent then reports up_for_reschedule (#380).
		env = append(env, "LEOFLOW_RESCHEDULE_PATH="+r.ReschedulePath)
	}
	// The files the runtime writes only on some outcomes: a failing
	// on_failure_callback (#2565), a task that raised AirflowSkipException
	// (#2347, with skipExitCode), and a failure that must not be retried
	// (AirflowFailException, AirflowSensorTimeout). A warm worker reuses the
	// paths, so an earlier attempt's file is removed first.
	// Each entry is the variable with its "=", ready to take the path.
	for _, f := range []struct{ path, assign, what string }{
		{r.CallbackErrorPath, "LEOFLOW_CALLBACK_ERROR_PATH=", "callback error"},
		{r.SkipPath, "LEOFLOW_SKIP_PATH=", "skip"},
		{r.FinalFailurePath, "LEOFLOW_FINAL_FAILURE_PATH=", "final failure"},
		{r.MetricsPath, metricsPathEnv + "=", "outcome metrics"},
	} {
		if f.path == "" {
			continue
		}
		if err := os.Remove(f.path); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return nil, fmt.Errorf("clearing the %s file: %w", f.what, err)
		}
		env = append(env, f.assign+f.path)
	}
	if r.TmpDir != "" {
		// Redirect TMPDIR into the per-attempt scratch dir (wiped by resetScratch
		// between attempts) so anything the child writes to $TMPDIR, a token cache,
		// a dbt profile, ~/.aws-style credentials, is gone before the next attempt
		// runs on this warm worker (#728). Appended last so it overrides any TMPDIR
		// inherited from the pod's environment; tools treat TMPDIR as ephemeral, so
		// redirecting it is safe.
		if err := os.MkdirAll(r.TmpDir, 0o700); err != nil {
			return nil, fmt.Errorf("creating per-attempt TMPDIR %q: %w", r.TmpDir, err)
		}
		env = append(env, "TMPDIR="+r.TmpDir)
	}
	if r.HomeDir != "" {
		homeEnv, err := attemptHomeEnv(r.HomeDir)
		if err != nil {
			return nil, err
		}
		env = append(env, homeEnv...)
	}
	return env, nil
}

// attemptHomeEnv creates a per-attempt HOME and its XDG base dirs and returns the
// env that points the child at them. Appended after the task's own env, so it
// overrides a HOME or XDG_* the image or the DAG set: on a read-only root those
// would either be unwritable or, under /tmp, shared with the next attempt.
func attemptHomeEnv(home string) ([]string, error) {
	dirs := [][2]string{
		{"HOME", home},
		{"XDG_CONFIG_HOME", filepath.Join(home, ".config")},
		{"XDG_CACHE_HOME", filepath.Join(home, ".cache")},
		{"XDG_DATA_HOME", filepath.Join(home, ".local", "share")},
		{"XDG_STATE_HOME", filepath.Join(home, ".local", "state")},
	}
	env := make([]string, 0, len(dirs))
	for _, d := range dirs {
		if err := os.MkdirAll(d[1], 0o700); err != nil {
			return nil, fmt.Errorf("creating per-attempt %s %q: %w", d[0], d[1], err)
		}
		env = append(env, d[0]+"="+d[1])
	}
	return env, nil
}

// upstreamXComEnv is the env var carrying the upstream task_id -> return_value map the
// runtime's ti.xcom_pull reads. It deliberately does NOT start with "LEOFLOW_XCOM_":
// the runtime's _merge_operator_xcom consumes every LEOFLOW_XCOM_<PARAM> var as a
// param-bound operator kwarg and would otherwise inject this whole map as a bogus
// by_task= kwarg (a collision the live GCP chain test caught).
const upstreamXComEnv = "LEOFLOW_UPSTREAM_XCOM"

// upstreamTaskIDsEnv lists the task's declared upstreams, as a JSON array, so the
// runtime's ti.xcom_pull can tell an upstream with no value (None, as on Airflow)
// from a task it was never given (an error, #2452).
const upstreamTaskIDsEnv = "LEOFLOW_UPSTREAM_TASK_IDS"

// upstreamXComFileEnv names a file holding the whole upstream map, written
// when the map does not fit in upstreamXComEnv (#2455). The runtime reads it
// and ignores upstreamXComOmittedEnv, which is still set for a runtime older
// than the file, so that one keeps refusing what it cannot see.
const upstreamXComFileEnv = "LEOFLOW_UPSTREAM_XCOM_FILE"

// upstreamXComOmittedEnv lists, as a JSON array, the upstreams whose value was
// left out of upstreamXComEnv because the map would not fit in one environment
// variable; the runtime's ti.xcom_pull raises for them instead of returning None.
const upstreamXComOmittedEnv = "LEOFLOW_UPSTREAM_XCOM_OMITTED"

// maxUpstreamXComMapBytes bounds the encoded upstreamXComEnv value. Linux caps a
// single environment string at 128 KiB (MAX_ARG_STRLEN) and fails the exec with
// E2BIG past it; 96 KiB leaves room for the name and the rest of the process.
const maxUpstreamXComMapBytes = 96 * 1024

// pullsUpstreamXCom reports whether the task's code may call ti.xcom_pull: a
// captured operator, and a Python task (a classic PythonOperator callable reads its
// upstreams that way, #2452). A bash task cannot.
func pullsUpstreamXCom(spec *agentv1.TaskSpec) bool {
	switch spec.GetOperator() {
	case "airflow_operator", "python":
		return true
	}
	return false
}

// xcomPullable lists the tasks whose return value ti.xcom_pull may read: the
// direct upstreams, then the other ancestors (#2566), each once. A control
// plane older than xcom_ancestors sends none, which leaves the direct upstreams.
func xcomPullable(spec *agentv1.TaskSpec) []string {
	deps := spec.GetDependsOn()
	if len(spec.GetXcomAncestors()) == 0 {
		return deps
	}
	out := slices.Clone(deps)
	for _, id := range spec.GetXcomAncestors() {
		if !slices.Contains(out, id) {
			out = append(out, id)
		}
	}
	return out
}

// xcomByTaskEnv fetches each upstream's return_value and renders the upstreamXComEnv
// map the runtime's ti.xcom_pull reads, so a captured operator or a Python callable
// can pull a chained upstream's output like in Airflow (ADR 0040, #2452). The values
// come from the batched prefetch, so a Python task's bound inputs are not read
// twice. An upstream with no return_value is omitted (pulls as None); one that would
// push the map past maxUpstreamXComMapBytes is listed in upstreamXComOmittedEnv,
// and, when dir is set, the whole map is also written to a file there and named by
// upstreamXComFileEnv (#2455). The declared upstreams always ride in
// upstreamTaskIDsEnv. nil when the task has no upstream or cannot pull.
func xcomByTaskEnv(ctx context.Context, fetcher xcomFetcher, spec *agentv1.TaskSpec, dir string) ([]string, error) {
	pullable := xcomPullable(spec)
	if !pullsUpstreamXCom(spec) || len(pullable) == 0 {
		return nil, nil
	}
	ids, err := json.Marshal(pullable)
	if err != nil {
		return nil, fmt.Errorf("encoding upstream task ids: %w", err)
	}
	env := []string{upstreamTaskIDsEnv + "=" + string(ids)}
	byTask := map[string]json.RawMessage{}
	all := map[string]json.RawMessage{}
	var omitted []string
	size := 2 // the braces of the encoded map
	for _, taskID := range pullable {
		resp, err := fetcher.FetchXCom(ctx, &agentv1.FetchXComRequest{
			UpstreamTaskId: taskID,
			Key:            "return_value",
		})
		if status.Code(err) == codes.NotFound {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("fetching xcom for upstream %q: %w", taskID, err)
		}
		all[taskID] = resp.GetValue()
		// key, quotes, colon, comma: an upper bound on what the entry adds.
		entry := len(taskID) + len(resp.GetValue()) + 4
		if size+entry > maxUpstreamXComMapBytes {
			omitted = append(omitted, taskID)
			continue
		}
		size += entry
		byTask[taskID] = resp.GetValue()
	}
	if len(byTask) > 0 {
		encoded, err := json.Marshal(byTask)
		if err != nil {
			return nil, fmt.Errorf("encoding xcom-by-task map: %w", err)
		}
		env = append(env, upstreamXComEnv+"="+string(encoded))
	}
	if len(omitted) > 0 {
		encoded, err := json.Marshal(omitted)
		if err != nil {
			return nil, fmt.Errorf("encoding omitted upstreams: %w", err)
		}
		env = append(env, upstreamXComOmittedEnv+"="+string(encoded))
		if dir != "" {
			whole, err := json.Marshal(all)
			if err != nil {
				return nil, fmt.Errorf("encoding xcom-by-task map: %w", err)
			}
			path, err := writeXComFile(dir, "upstream_xcom.json", whole)
			if err != nil {
				return nil, err
			}
			env = append(env, upstreamXComFileEnv+"="+path)
		}
	}
	return env, nil
}

// xcomInputEnv renders XCom input name: in the environment when it fits, as a
// file in r.XComDir named by xcomFileEnvPrefix when it does not (#2455).
// Without an XComDir it stays in the environment, as before.
func (r *Runner) xcomInputEnv(name string, value []byte) (string, error) {
	if len(value) <= maxXComEnvValueBytes || r.XComDir == "" {
		return XComEnvVar(name, value), nil
	}
	// A param is a Python identifier; anything else is mapped so the name can
	// never leave the directory.
	safe := strings.Map(func(c rune) rune {
		if c == '_' || unicode.IsLetter(c) || unicode.IsDigit(c) {
			return c
		}
		return '_'
	}, strings.ToLower(name))
	path, err := writeXComFile(r.XComDir, "input_"+safe+".json", value)
	if err != nil {
		return "", err
	}
	slog.Debug("xcom input delivered as a file", "param", name, "bytes", len(value))
	return xcomFileEnvPrefix + strings.ToUpper(name) + "=" + path, nil
}

// writeXComFile writes an XCom value into dir, readable by the task's user only.
func writeXComFile(dir, name string, value []byte) (string, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", fmt.Errorf("creating the xcom directory %q: %w", dir, err)
	}
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, value, 0o600); err != nil {
		return "", fmt.Errorf("writing xcom file %q: %w", path, err)
	}
	return path, nil
}

// contextRunID is the run_id the task context shows: the run's Airflow run_id
// (#2839), or the internal id from a control plane that predates the field.
func contextRunID(spec *agentv1.TaskSpec) string {
	if v := spec.GetAirflowRunId(); v != "" {
		return v
	}
	return spec.GetRunId()
}

// runContextEnv renders the DagRun/task identity the runtime's standalone operator
// context reads (_StandaloneTaskInstance / _operator_context, ADR 0040): without it
// the context is blank in every executor, ti.task_id="", run_id="", try_number
// defaulting to 1, and run_operator falling back to the operator class name as the
// task_id, a silent-wrong gap for operators that read them. The server carries
// these on the TaskSpec. ts/ds are derived from the single logical_date (ts is the
// RFC3339 value, ds its UTC date). A field the server leaves empty is left unset
// rather than fabricated.
// runContextEnv is the run's context for the task process. clockOffset is how
// far this node's clock runs ahead of the control plane's (see Runner.clockOffset).
func runContextEnv(spec *agentv1.TaskSpec, clockOffset time.Duration) []string {
	var env []string
	if v := spec.GetTaskId(); v != "" {
		env = append(env, "LEOFLOW_TASK_ID="+v)
	}
	if v := contextRunID(spec); v != "" {
		env = append(env, "LEOFLOW_RUN_ID="+v)
	}
	if v := spec.GetDagId(); v != "" {
		env = append(env, "LEOFLOW_DAG_ID="+v)
	}
	if v := spec.GetDagVersion(); v != "" {
		// The run's DAG version: a fused dbt group resumes a retry only from
		// results the same version wrote (#569).
		env = append(env, "LEOFLOW_DAG_VERSION="+v)
	}
	if n := spec.GetTryNumber(); n > 0 {
		env = append(env, fmt.Sprintf("LEOFLOW_TRY_NUMBER=%d", n))
	}
	// Always set, 0 included: a token minted before epochs existed is epoch 0,
	// and the process must still be able to name its attempt (ADR 0127).
	env = append(env, fmt.Sprintf("%s=%d", attemptEpochEnv, spec.GetAttemptEpoch()))
	if n := spec.GetMaxTries(); n > 0 {
		env = append(env, fmt.Sprintf("LEOFLOW_MAX_TRIES=%d", n))
	}
	env = append(env, onFailureCallbackEnv(spec)...)
	if ld := spec.GetLogicalDate(); ld != "" {
		env = append(env, "LEOFLOW_TS="+ld)
		if t, perr := time.Parse(time.RFC3339, ld); perr == nil {
			env = append(env, "LEOFLOW_DS="+t.UTC().Format("2006-01-02"))
		}
	}
	if v := spec.GetDataIntervalStart(); v != "" {
		env = append(env, "LEOFLOW_DATA_INTERVAL_START="+v)
	}
	if v := spec.GetDataIntervalEnd(); v != "" {
		env = append(env, "LEOFLOW_DATA_INTERVAL_END="+v)
	}
	if v := spec.GetParamsJson(); v != "" {
		env = append(env, "LEOFLOW_PARAMS="+v)
	}
	env = append(env, dagRunEnv(spec)...)
	env = append(env, airflowContextEnv(spec)...)
	env = append(env, dagCallbackEnv(spec)...)
	if v := spec.GetFirstRescheduleAt(); v != "" {
		// Delivered to a re-dispatched reschedule-mode sensor so its
		// get_first_reschedule_date returns the real first time and `timeout` is
		// honored cumulatively across pokes (#380). Empty on the first attempt.
		// The sensor subtracts it from this node's now(), so it is moved onto
		// this node's clock first: a node clock minutes off would otherwise add
		// the skew to the sensor's run duration (#2649).
		env = append(env, "LEOFLOW_FIRST_RESCHEDULE_AT="+onNodeClock(v, clockOffset))
	}
	return env
}

// defaultOwner is the owner Airflow gives a task whose DAG names none (the
// operators.default_owner setting's default).
const defaultOwner = "airflow"

// airflowContextEnv is the AIRFLOW_CTX_* set the Task SDK's task runner
// exports before execute (context_to_airflow_vars with in_env_var_format,
// #2905). The agent stamps it for every task type, so a plain bash command,
// which runs without the Python runtime, reads it too. A value the run does
// not have is left out, as Airflow leaves it out; the e-mail variable is
// never set because a DAG spec carries no e-mail.
func airflowContextEnv(spec *agentv1.TaskSpec) []string {
	owner := spec.GetOwner()
	if owner == "" {
		owner = defaultOwner
	}
	env := []string{"AIRFLOW_CTX_DAG_OWNER=" + owner}
	if v := spec.GetDagId(); v != "" {
		env = append(env, "AIRFLOW_CTX_DAG_ID="+v)
	}
	if v := spec.GetTaskId(); v != "" {
		env = append(env, "AIRFLOW_CTX_TASK_ID="+v)
	}
	if v := airflowISOFormat(spec.GetLogicalDate()); v != "" {
		env = append(env, "AIRFLOW_CTX_LOGICAL_DATE="+v)
	}
	if n := spec.GetTryNumber(); n > 0 {
		env = append(env, fmt.Sprintf("AIRFLOW_CTX_TRY_NUMBER=%d", n))
	}
	if v := contextRunID(spec); v != "" {
		env = append(env, "AIRFLOW_CTX_DAG_RUN_ID="+v)
	}
	return env
}

// airflowISOFormat renders the RFC3339 time v in UTC as Python's
// datetime.isoformat() does for Airflow's logical date: microseconds only
// when there are any, and a +00:00 offset. It returns "" when v does not
// parse.
func airflowISOFormat(v string) string {
	t, err := time.Parse(time.RFC3339Nano, v)
	if err != nil {
		return ""
	}
	t = t.UTC().Truncate(time.Microsecond)
	if t.Nanosecond() == 0 {
		return t.Format("2006-01-02T15:04:05-07:00")
	}
	return t.Format("2006-01-02T15:04:05.000000-07:00")
}

// minClockCorrection is the smallest node clock offset onNodeClock applies:
// below it the offset is within the error of measuring it over one RPC, and
// the control plane's time is passed through unchanged.
const minClockCorrection = time.Second

// onNodeClock moves the control plane's RFC3339 time v onto this node's clock,
// offset being how far the node runs ahead. v is returned unchanged when the
// offset is under minClockCorrection or v does not parse.
func onNodeClock(v string, offset time.Duration) string {
	if offset > -minClockCorrection && offset < minClockCorrection {
		return v
	}
	t, err := time.Parse(time.RFC3339Nano, v)
	if err != nil {
		return v
	}
	return t.Add(offset).UTC().Format(time.RFC3339)
}

// dagRunEnv renders the run fields the runtime's dag_run carries beyond its
// identity: the run conf alone and the run type (#1843), and the run's start,
// due time and state (#2474). Each is unset from a control plane that predates
// it, so the runtime reports the attribute as not provided instead of an
// invented value (an unknown conf is not an empty one).
func dagRunEnv(spec *agentv1.TaskSpec) []string {
	var env []string
	// Each name carries its "=", as the other stamps in this file do.
	for _, f := range []struct{ name, value string }{
		{"LEOFLOW_RUN_CONF=", spec.GetRunConfJson()},
		{"LEOFLOW_RUN_TYPE=", spec.GetRunType()},
		{"LEOFLOW_RUN_START_DATE=", spec.GetRunStartDate()},
		{"LEOFLOW_RUN_AFTER=", spec.GetRunAfter()},
		{"LEOFLOW_RUN_STATE=", spec.GetRunState()},
		// The UI page of this try's log, ti.log_url to a failure callback (#2565).
		{"LEOFLOW_LOG_URL=", spec.GetLogUrl()},
	} {
		if f.value != "" {
			env = append(env, f.name+f.value)
		}
	}
	return env
}

// secretsEnv fetches the tenant's Variables/Connections and renders them as
// AIRFLOW_VAR_<KEY> / AIRFLOW_CONN_<ID> so Airflow's native env secrets backend
// (and plain os.environ) resolve them (ADR 0021). Best-effort: a fetch failure
// (e.g. an insecure channel refusing secrets) logs and is skipped, so tasks that
// do not use Variables/Connections still run.
// secretsEnv builds the AIRFLOW_VAR_*/AIRFLOW_CONN_* env for the task. The
// resolution chain (ADR 0060) is: declared name → external backend → leoflow
// vault → env. The vault RPCs stay the declaration-scoped, liveness-gated source
// they always were; when an external backend is configured, a declared name it
// covers is resolved pod-side and OVERRIDES the vault entry for that name.
//
// Fail-closed / liveness (ADR 0060 B2/B6): a hard resolver error (not a clean
// miss) fails the task. If a vault RPC returns PermissionDenied, the
// liveness-enforce denial (ADR 0055), external resolution is skipped entirely: a
// non-live task instance resolves nothing, from the vault or externally. Other
// vault errors stay best-effort (a task using no secrets still runs).
func (r *Runner) secretsEnv(ctx context.Context, spec *agentv1.TaskSpec) ([]string, error) {
	vars, conns, err := r.resolveSecrets(ctx, spec)
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(vars)+len(conns))
	for k, v := range vars {
		out = append(out, "AIRFLOW_VAR_"+strings.ToUpper(k)+"="+v)
	}
	for id, uri := range conns {
		out = append(out, "AIRFLOW_CONN_"+strings.ToUpper(id)+"="+uri)
	}
	return out, nil
}

// resolveSecrets returns the task's variables and connection URIs by name,
// resolved as secretsEnv describes.
func (r *Runner) resolveSecrets(ctx context.Context, spec *agentv1.TaskSpec) (vars, conns map[string]string, err error) {
	vars = map[string]string{}
	conns = map[string]string{}
	// vaultDenied records a liveness-enforce PermissionDenied on either vault RPC;
	// it gates the external branch (B2) so a non-live TI resolves nothing.
	vaultDenied := false
	var varsResp *agentv1.GetVariablesResponse
	if err := r.withTransientRetry(ctx, &r.startPhase, "GetVariables", func(ctx context.Context) error {
		var cerr error
		varsResp, cerr = r.Client.GetVariables(ctx, &agentv1.GetVariablesRequest{})
		return cerr
	}); err != nil {
		if status.Code(err) == codes.PermissionDenied {
			vaultDenied = true
		}
		slog.Warn("fetching variables; Variable.get may be unavailable", "error", err)
	} else {
		for k, v := range varsResp.GetVariables() {
			vars[k] = v
		}
	}
	var connsResp *agentv1.GetConnectionsResponse
	if err := r.withTransientRetry(ctx, &r.startPhase, "GetConnections", func(ctx context.Context) error {
		var cerr error
		connsResp, cerr = r.Client.GetConnections(ctx, &agentv1.GetConnectionsRequest{})
		return cerr
	}); err != nil {
		if status.Code(err) == codes.PermissionDenied {
			vaultDenied = true
		}
		slog.Warn("fetching connections; get_connection may be unavailable", "error", err)
	} else {
		for id, uri := range connsResp.GetConnectionUris() {
			conns[id] = uri
		}
	}

	// External backend: resolve the DECLARED names the operator's backend covers,
	// overriding the vault. Skipped when no backend is configured or the vault RPC
	// was liveness-denied (B2). A hard resolver error fails the task closed (B6).
	if r.Resolver != nil && !vaultDenied {
		resolved, err := r.resolveExternal(ctx, coveredRefs(spec, r.SecretBackend))
		if err != nil {
			// Mark the failure by KIND so classifyEnvFailure can recognize it without
			// reading the provider's error text, which must never reach the durable
			// outcome record (#930).
			return nil, nil, fmt.Errorf("%w: %w", errSecretResolution, err)
		}
		for ref, val := range resolved {
			if ref.Kind == secretsource.KindConnection {
				conns[ref.Name] = val
			} else {
				vars[ref.Name] = val
			}
		}
		// Observability for the top field-support signal (#1): a declared name that
		// resolves from neither the backend nor the vault otherwise fails downstream
		// with a bare "not delivered / AIRFLOW_*_ unset" and no trace of why. conns
		// and vars are final here (vault populated above, external override applied).
		r.warnUnresolvedDeclared(spec, vars, conns)
	}
	return vars, conns, nil
}

// warnUnresolvedDeclared logs the declared names the operator's backend covers but
// that resolved from neither the backend nor the vault (#1). A backend miss is
// often not a clean miss: the provider backend reports an auth/permission failure
// (e.g. the pod ran as the wrong ServiceAccount) as a None, indistinguishable from
// "no such secret", so the task otherwise fails downstream with no trace. Only
// names of kinds the backend covers are checked, so a plain author typo on a
// non-covered name is not misattributed to the backend identity.
func (r *Runner) warnUnresolvedDeclared(spec *agentv1.TaskSpec, vars, conns map[string]string) {
	var unresolved []string
	if r.SecretBackend.Covers(secretsource.KindVariable) {
		for _, n := range spec.GetDeclaredVariables() {
			if _, ok := vars[n]; !ok {
				unresolved = append(unresolved, "variable "+n)
			}
		}
	}
	if r.SecretBackend.Covers(secretsource.KindConnection) {
		for _, n := range spec.GetDeclaredConnections() {
			if _, ok := conns[n]; !ok {
				unresolved = append(unresolved, "connection "+n)
			}
		}
	}
	if len(unresolved) > 0 {
		slog.Warn("declared secrets unresolved after the external backend and the vault; "+
			"if these should come from the external backend, check the task pod's identity and permissions "+
			"(the provider backend reports an auth failure as a miss, not an error)",
			"unresolved", unresolved)
	}
}

// coveredRefs is the set of declared names the operator's backend covers, the
// exact request set the external resolver is asked for (declaration stays the
// scope authority, ADR 0055/0060).
func coveredRefs(spec *agentv1.TaskSpec, b secretsource.Backend) []secretsource.Ref {
	var refs []secretsource.Ref
	if b.Covers(secretsource.KindVariable) {
		for _, n := range spec.GetDeclaredVariables() {
			refs = append(refs, secretsource.Ref{Name: n, Kind: secretsource.KindVariable})
		}
	}
	if b.Covers(secretsource.KindConnection) {
		for _, n := range spec.GetDeclaredConnections() {
			refs = append(refs, secretsource.Ref{Name: n, Kind: secretsource.KindConnection})
		}
	}
	return refs
}

// resolveExternal resolves the given refs against the backend, preferring one
// batched call (the 2b subprocess pays a heavy startup) and falling back to the
// per-name port. Only hits are returned; a hard error fails the task closed (B6).
func (r *Runner) resolveExternal(ctx context.Context, refs []secretsource.Ref) (map[secretsource.Ref]string, error) {
	if len(refs) == 0 {
		return map[secretsource.Ref]string{}, nil
	}
	if br, ok := r.Resolver.(secretsource.BatchResolver); ok {
		return br.ResolveBatch(ctx, refs)
	}
	out := make(map[secretsource.Ref]string, len(refs))
	for _, ref := range refs {
		v, found, err := r.Resolver.Resolve(ctx, ref.Name, ref.Kind)
		if err != nil {
			return nil, fmt.Errorf("resolving external secret %q: %w", ref.Name, err)
		}
		if found {
			out[ref] = v
		}
	}
	return out, nil
}

// fetchFanInValues fetches each upstream's return_value and assembles them into
// a JSON array, in declaration order. Each element is the raw JSON of that
// upstream's return value, or `null` if the upstream produced no XCom (Airflow
// semantics: missing XCom is None). The function the runtime calls receives
// this as `list[T]`, len(upstreams) elements, never fewer.
func fetchFanInValues(ctx context.Context, client xcomFetcher, param string, upstreams []string) ([]byte, error) {
	pieces := make([][]byte, 0, len(upstreams))
	for _, upstream := range upstreams {
		resp, err := client.FetchXCom(ctx, &agentv1.FetchXComRequest{
			UpstreamTaskId: upstream,
			Key:            "return_value",
		})
		if status.Code(err) == codes.NotFound {
			pieces = append(pieces, []byte("null"))
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("fan-in: fetching xcom %q from %q: %w", param, upstream, err)
		}
		// Each upstream's payload is already JSON; concat with commas inside `[…]`.
		pieces = append(pieces, resp.GetValue())
	}
	var b []byte
	b = append(b, '[')
	for i, p := range pieces {
		if i > 0 {
			b = append(b, ',')
		}
		b = append(b, p...)
	}
	b = append(b, ']')
	return b, nil
}

// leoflowEnvPrefix marks the variables Dexaflow itself owns in an inherited
// environment. Everything under it is stripped unless explicitly kept.
const leoflowEnvPrefix = "LEOFLOW_"

// dexaflowEnvPrefix is the same set of variables under their name since the
// rename. The agent mirrors one prefix onto the other at startup (envcompat), so
// every rule here applies to both.
const dexaflowEnvPrefix = "DEXAFLOW_"

// taskVisibleLeoflowEnv is the complete set of LEOFLOW_ variables a task is
// allowed to inherit. Everything else under the prefix is removed.
//
// The agent runs inside the task's pod (ADR 0004), so its environment IS the
// task's environment unless something removes the difference, and in Lite it is
// worse: the server spawns the agent with its own environment
// (internal/executor/subprocess.go:161 appends to os.Environ()), so the agent
// inherits LEOFLOW_SECRET_KEY (the AES key encrypting connections at rest),
// LEOFLOW_AUTH_JWT_SECRET (which signs every user and agent token, read it and
// you mint an admin), LEOFLOW_DATABASE_URL with its password, and more.
//
// Hence an allowlist, scoped to the prefix. A denylist naming today's secrets
// would not have caught those, and would not catch tomorrow's: it leaks by
// default and is only as good as the last person to remember it. Scoping the
// allowlist to LEOFLOW_ keeps the fail-closed property where the secrets live,
// without having to enumerate PATH, HOME, TZ, LANG, proxies and whatever a
// user's base image depends on, those pass through untouched.
//
// Only three entries qualify. Two are set by podEnv for the task's own use: the
// staging mount path user code reads, and the task-instance id it may log. The
// third is the Lite subprocess executor's stand-in for the staging volume, the
// per-run directory where a fused dbt group keeps what a retry resumes from
// (#569); it is a path, never a secret.
// Everything the runtime needs beyond these is INJECTED by mergeEnv's later
// arguments rather than inherited, so it never passes through this filter,
// verified by cross-checking every LEOFLOW_ name the Python runtime reads
// against what the agent injects.
//
// LEOFLOW_PYTHON is the case worth knowing about before adding to this list: the
// Lite subprocess executor sets it on the AGENT's environment, the agent reads it
// (BuildCommand) and resolves the interpreter into argv, and the task never needs
// it. The venv's PATH, which bash tasks do need for console scripts like dbt,
// carries no LEOFLOW_ prefix and passes through untouched.
var taskVisibleLeoflowEnv = []string{
	"LEOFLOW_STAGING_DIR",
	"LEOFLOW_TASK_INSTANCE_ID",
	"LEOFLOW_DBT_RESUME_DIR",
}

// isAgentOnlyEnv reports whether name is one of the agent's own variables, under
// either prefix, that a task must not inherit.
func isAgentOnlyEnv(name string) bool {
	for _, prefix := range []string{leoflowEnvPrefix, dexaflowEnvPrefix} {
		if suffix, ok := strings.CutPrefix(name, prefix); ok {
			return !slices.Contains(taskVisibleLeoflowEnv, leoflowEnvPrefix+suffix)
		}
	}
	return false
}

// stripAgentOnly removes Dexaflow's own variables from an inherited environment
// before it is handed to user code, keeping only those a task legitimately needs.
func stripAgentOnly(base []string) []string {
	out := make([]string, 0, len(base))
	for _, kv := range base {
		name, _, _ := strings.Cut(kv, "=")
		if isAgentOnlyEnv(name) {
			continue
		}
		out = append(out, kv)
	}
	return out
}

// mergeEnv combines the base environment with the task spec variables (sorted for
// determinism) and the fetched XCom input variables. The base is filtered first:
// it is the agent's own environment, which carries credentials the task must not
// inherit (see agentOnlyEnv).
func mergeEnv(base []string, spec map[string]string, xcom []string) []string {
	base = stripAgentOnly(base)
	out := make([]string, 0, len(base)+len(spec)+len(xcom))
	out = append(out, base...)
	keys := make([]string, 0, len(spec))
	for k := range spec {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		out = append(out, k+"="+spec[k])
	}
	return append(out, xcom...)
}
