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
//   - The k3d pods would run whatever engine their cached base image holds,
//     not the binary Local found and checked, so with the engine on, Local
//     runs tasks as subprocesses.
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
// for the user, and "k8s" is refused: its task pods would run whatever engine
// their cached base image holds, not the binary Local found and checked.
func engineExecutor(mode string, enabled bool) (resolved, note string, err error) {
	if !enabled {
		return mode, "", nil
	}
	switch mode {
	case "auto":
		return "subprocess", "▸ Dexa Engine is on: every task of this run, Python tasks included, runs via the subprocess executor, " +
			"unsandboxed on this host, so stream tasks use the engine checked above. Turn the engine off to keep k3d pods.", nil
	case "k8s":
		return "", "", fmt.Errorf("stream tasks run Dexa Engine, which runs only on the subprocess executor in the Local edition " +
			"(the k3d pods would run whatever engine their cached base image holds, not the binary Local found and checked); pass --executor subprocess, " +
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

// checkEngineVersion reports the engine binary and its limit, and refuses an
// engine whose version differs from this CLI's: they ship together, and an
// older engine may not honor what this CLI's agent writes (an engine that
// predates limits refuses the task file that carries them, so the boot says
// so first, with the fix). An engine that does not answer --version is
// refused for the same reason. A local build ("dev", or a CLI without a
// version) cannot be compared and gets a warning instead (the lesson of #471:
// the version is always shown).
func checkEngineVersion(cmd *cobra.Command, bin, got, mine string, maxConnections int) error {
	errOut := cmd.ErrOrStderr()
	if got == "" {
		return fmt.Errorf("the engine binary %s did not report its version (--version); "+
			"pass --engine-bin with the dexaflow-engine that ships with this CLI", bin)
	}
	local := got == "dev" || mine == "" || mine == "dev"
	if got != mine && !local {
		return fmt.Errorf("the engine binary %s is %s but this CLI is %s; they ship together, "+
			"so pass --engine-bin with the dexaflow-engine of %s (an older engine may not honor what this agent writes)",
			bin, got, mine, mine)
	}
	termf(errOut, "  %s: %s (%s), at most %d connections per stream task\n",
		engineBinaryName, bin, got, maxConnections)
	if got != mine {
		termf(errOut, "  WARNING: %s is %s and this CLI is %s; a local build cannot be checked\n"+
			"  against this CLI, so make sure it was built from the same commit.\n", engineBinaryName, got, cliVersionShown(mine))
	}
	return nil
}

// cliVersionShown names an empty CLI version.
func cliVersionShown(v string) string {
	if v == "" {
		return "unversioned"
	}
	return v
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
			termln(out, "▸ --engine-bin is ignored: Dexa Engine is off (set DEXAFLOW_EXPERIMENTAL_ENGINE=true).")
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
		termln(out, note)
	}
	bin, err := resolveEngineBin(o.engineBin)
	if err != nil {
		return nil, err
	}
	if verr := checkEngineVersion(cmd, bin, engineVersion(ctx, bin), version.Get().Version, o.engineMaxConnections); verr != nil {
		return nil, verr
	}
	return liteEngineEnv(bin, o.engineMaxConnections), nil
}
