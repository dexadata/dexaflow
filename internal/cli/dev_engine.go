package cli

import (
	"context"
	"fmt"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/dexadata/dexaflow/internal/envcompat"
	"github.com/dexadata/dexaflow/internal/version"
)

// Dexa Engine in the Local edition (ADR 0126, issue #2954). Local runs the
// same engine binary the cluster does, as a child of the agent, with the same
// contract. Three things differ from a cluster, and this file owns them:
//
//   - The binary is on the host, so Local finds it the way it finds the other
//     binaries that ship with this CLI and hands its absolute path to the
//     agent. Nothing is downloaded: a binary fetched at run time would be one
//     more artifact to verify, and the installer is the place that verifies.
//   - No task image carries the engine yet, so with the engine on, Local runs
//     tasks as subprocesses.
//   - No pool bounds a connection there, so the connections one stream task
//     opens are bounded inside the task (DEXAFLOW_ENGINE_MAX_CONNECTIONS, which
//     the agent writes into the task file and the source connector holds
//     every read under).

const (
	// engineBinaryName is the engine binary's name in every place Local looks.
	engineBinaryName = "dexaflow-engine"
	// engineSwitchSuffix is the variable suffix of the server setting
	// experimental.engine.
	engineSwitchSuffix = "EXPERIMENTAL_ENGINE"
	// engineBinarySuffix is the variable suffix the agent reads the binary
	// from (internal/agent).
	engineBinarySuffix = "ENGINE_BINARY"
	// engineMaxConnectionsVar is the agent's per task connection limit.
	engineMaxConnectionsVar = "DEXAFLOW_ENGINE_MAX_CONNECTIONS"
	// defaultLiteEngineConnections is Local's connection limit for one stream
	// task: a snapshot's holder and one reader. A laptop shares its source
	// database with everything else its user runs; --engine-max-connections
	// raises it.
	defaultLiteEngineConnections = 2
	// maxLiteEngineConnections is the agent's own upper bound.
	maxLiteEngineConnections = 1024
)

// liteEngineEnabled reports whether the operator turned on experimental.engine
// for this run, under either prefix. A value ParseBool refuses is an error:
// the server would refuse it too, later and less clearly.
func liteEngineEnabled() (bool, error) {
	raw, ok := envcompat.Lookup(engineSwitchSuffix)
	if !ok {
		return false, nil
	}
	on, err := strconv.ParseBool(raw)
	if err != nil {
		return false, fmt.Errorf("DEXAFLOW_EXPERIMENTAL_ENGINE=%q is not true or false", raw)
	}
	return on, nil
}

// engineExecutor maps the executor mode for a run with the engine on or off.
// Off, mode is returned unchanged. On, "auto" becomes "subprocess" with a note
// for the user, and "k8s" is refused: its task pods run the DAG's image, which
// carries no engine binary yet.
func engineExecutor(mode string, enabled bool) (resolved, note string, err error) {
	if !enabled {
		return mode, "", nil
	}
	switch mode {
	case "auto":
		return "subprocess", "▸ Dexa Engine is on: running tasks via the subprocess executor (the engine runs on this host).", nil
	case "k8s":
		return "", "", fmt.Errorf("stream tasks run Dexa Engine, which runs only on the subprocess executor in the Local edition " +
			"(no task image carries the engine yet); pass --executor subprocess, " +
			"or turn the engine off (unset DEXAFLOW_EXPERIMENTAL_ENGINE)")
	default:
		return mode, "", nil
	}
}

// resolveEngineBin finds the engine binary: --engine-bin, then
// DEXAFLOW_ENGINE_BINARY, then the places the other binaries come from
// (beside this CLI, ~/.dexaflow/bin, PATH, ./bin). The result is absolute,
// because the agent starts it from another working directory, and is an
// executable file.
func resolveEngineBin(explicit string) (string, error) {
	if explicit == "" {
		explicit, _ = envcompat.Lookup(engineBinarySuffix)
	}
	path, err := resolveBinaryNamed(explicit, engineBinaryName)
	if err != nil {
		return "", fmt.Errorf("the engine is on (DEXAFLOW_EXPERIMENTAL_ENGINE) but %s was not found beside this binary, in ~/.dexaflow/bin, "+
			"on PATH, or in ./bin; build it with `cargo build --release --manifest-path engine/Cargo.toml` "+
			"and pass --engine-bin, or set DEXAFLOW_ENGINE_BINARY", engineBinaryName)
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", fmt.Errorf("resolving the engine binary %s: %w", path, err)
	}
	if !isExecutableFile(abs) {
		return "", fmt.Errorf("the engine binary %s is not an executable file", abs)
	}
	return abs, nil
}

// engineVersion asks the engine for its version ("dexaflow-engine <version>"),
// returning "" when it does not answer. Bounded, like companionVersion.
func engineVersion(ctx context.Context, path string) string {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, path, "--version").Output() //nolint:gosec // path resolved by resolveEngineBin
	if err != nil {
		return ""
	}
	if fields := strings.Fields(string(out)); len(fields) >= 2 {
		return fields[1]
	}
	return ""
}

// liteEngineEnv is what the control plane runs with when the engine is on;
// the agents it starts inherit it.
func liteEngineEnv(bin string, maxConnections int) []string {
	return []string{
		"DEXAFLOW_" + engineSwitchSuffix + "=true",
		"DEXAFLOW_" + engineBinarySuffix + "=" + bin,
		engineMaxConnectionsVar + "=" + strconv.Itoa(maxConnections),
	}
}

// reportEngineBinary announces the engine binary and its limit, and warns when
// its version differs from this CLI's: they ship together, so a mismatch
// usually means an older copy was found first (the lesson of #471).
func reportEngineBinary(cmd *cobra.Command, bin, got, mine string, maxConnections int) {
	errOut := cmd.ErrOrStderr()
	shown := got
	if shown == "" {
		shown = "version unavailable"
	}
	devPrintf(errOut, "  %s: %s (%s), at most %d connections per stream task\n",
		engineBinaryName, bin, shown, maxConnections)
	if got != "" && mine != "" && got != mine {
		devPrintf(errOut, "  WARNING: %s reports %s but this CLI is %s. They ship together and are\n"+
			"  meant to match; pass --engine-bin to pin the one you want.\n", engineBinaryName, got, mine)
	}
}

// checkEngineMaxConnections refuses a limit the agent would refuse at the
// first stream task.
func checkEngineMaxConnections(n int) error {
	if n < 1 || n > maxLiteEngineConnections {
		return fmt.Errorf("--engine-max-connections %d: it must be from 1 to %d", n, maxLiteEngineConnections)
	}
	return nil
}

// prepareLiteEngine applies the engine switch to a run: with the engine off it
// returns nothing (and notes an --engine-bin it ignores); on, it settles the
// executor, finds and reports the binary, and returns the control plane's
// engine environment. Called before the executor is resolved.
func prepareLiteEngine(ctx context.Context, cmd *cobra.Command, o *devOptions) ([]string, error) {
	out := cmd.OutOrStdout()
	enabled, err := liteEngineEnabled()
	if err != nil {
		return nil, err
	}
	if !enabled {
		if o.engineBin != "" {
			devPrintln(out, "▸ --engine-bin is ignored: Dexa Engine is off (set DEXAFLOW_EXPERIMENTAL_ENGINE=true).")
		}
		return nil, nil
	}
	if lerr := checkEngineMaxConnections(o.engineMaxConnections); lerr != nil {
		return nil, lerr
	}
	mode, note, err := engineExecutor(o.executor, true)
	if err != nil {
		return nil, err
	}
	o.executor = mode
	if note != "" {
		devPrintln(out, note)
	}
	bin, err := resolveEngineBin(o.engineBin)
	if err != nil {
		return nil, err
	}
	reportEngineBinary(cmd, bin, engineVersion(ctx, bin), version.Get().Version, o.engineMaxConnections)
	return liteEngineEnv(bin, o.engineMaxConnections), nil
}
