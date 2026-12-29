package cli

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strconv"

	"github.com/spf13/cobra"

	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/streams"
)

// experimentalEngineEnv turns on the Dexa Engine task kinds (ADR 0126 item
// 10) for the CLI. The server reads the same variable for its
// experimental.engine setting, so one name enables both ends.
const experimentalEngineEnv = "DEXAFLOW_EXPERIMENTAL_ENGINE"

// experimentalEngineOn reports whether DEXAFLOW_EXPERIMENTAL_ENGINE, or its
// LEOFLOW_ alias, holds a true value (strconv.ParseBool: 1, t, true, ...).
// The new name wins when both are set.
func experimentalEngineOn() bool {
	for _, k := range []string{experimentalEngineEnv, "LEOFLOW_EXPERIMENTAL_ENGINE"} {
		if v, ok := os.LookupEnv(k); ok && v != "" {
			on, err := strconv.ParseBool(v)
			return err == nil && on
		}
	}
	return false
}

// isStreamsOnly reports whether the project's whole DAG is its streams: it
// declares streams, no dbt: block and has no DAG file. Such a project
// compiles with no Python parser (#2948).
func isStreamsOnly(dir string, cfg *domain.DexaflowConfig) bool {
	return len(cfg.Streams) > 0 && cfg.Dbt == nil && !regularFileExists(dagSourcePath(dir, cfg))
}

// checkStreamsProject runs the project checks streams add: the experimental
// switch, and a dag: block only where no DAG file or dbt: block declares
// the DAG fields.
func checkStreamsProject(dir string, cfg *domain.DexaflowConfig) error {
	if len(cfg.Streams) > 0 && !experimentalEngineOn() {
		return fmt.Errorf("%s declares streams, which run on Dexa Engine, an experimental runtime (ADR 0126); "+
			"set %s=1 to compile them (the server needs the same setting to accept them)",
			projectConfigPath(dir), experimentalEngineEnv)
	}
	if cfg.DAG == nil || isStreamsOnly(dir, cfg) {
		return nil
	}
	where := "dag.py (DAG(schedule=...))"
	if cfg.Dbt != nil {
		where = "dbt.schedule"
	}
	return fmt.Errorf("%s has a dag: block, which holds the DAG fields of a project with streams and no DAG file; "+
		"this project declares them in %s, so remove the dag: block", projectConfigPath(dir), where)
}

// runStreamsCompile compiles a streams-only project (#2948): the dag.json is
// built in Go from dexaflow.yaml, with no parser, then takes the same
// overlay, validation and build tail as every compile. The Code view shows
// the project file, which is the whole DAG.
func runStreamsCompile(cmd *cobra.Command, dir string, o compileOptions, cfg *domain.DexaflowConfig, image string) error {
	if ierr := checkImageFlags(cmd, o, image); ierr != nil {
		return ierr
	}
	spec, err := streams.Compile(dir, cfg, streams.Meta{DagVersion: o.dagVersion, Image: image})
	if err != nil {
		return fmt.Errorf("compiling streams: %w", err)
	}
	if werr := writeDAGFile(o.output, &spec); werr != nil {
		return werr
	}
	if oerr := overlayProject(o.output, cfg); oerr != nil {
		return oerr
	}
	if verr := validateDAGFile(o.output); verr != nil {
		return verr
	}
	if eerr := embedSource(o.output, projectConfigPath(dir)); eerr != nil {
		return eerr
	}
	if berr := checkThenBuild(cmd, dir, o, cfg, image); berr != nil {
		return berr
	}
	_, werr := fmt.Fprint(cmd.OutOrStdout(), compileSummary(projectConfigPath(dir), o.output, compiledImageRef(image, *o.built), o.dagVersion))
	return werr
}

// expandStreamsInFile replaces the stream(name) placeholders of a parsed
// dag.py with the streams' tasks (streams.Expand), and prints to w what a
// placeholder sets that its tasks cannot honor. It leaves the file untouched
// when the project declares no stream and the DAG places none.
func expandStreamsInFile(w io.Writer, dir, output string, cfg *domain.DexaflowConfig) error {
	data, err := os.ReadFile(output) //nolint:gosec // G304: operator-supplied output path.
	if err != nil {
		return fmt.Errorf("reading %s: %w", output, err)
	}
	var spec domain.DAGSpec
	if uerr := json.Unmarshal(data, &spec); uerr != nil {
		return fmt.Errorf("parsing %s: %w", output, uerr)
	}
	if len(cfg.Streams) == 0 && !streams.HasPlaceholders(&spec) {
		return nil
	}
	for _, msg := range streams.Warnings(&spec) {
		if _, werr := fmt.Fprintf(w, "warning: %s\n", msg); werr != nil {
			return werr
		}
	}
	if eerr := streams.Expand(dir, cfg, &spec); eerr != nil {
		return fmt.Errorf("expanding streams: %w", eerr)
	}
	return writeDAGFile(output, &spec)
}

// checkStreamsResolve is what `dexaflow validate` checks of the streams with
// no parser: every stream's SQL resolves, and a streams-only project builds
// a dag.json that validates.
func checkStreamsResolve(dir string, cfg *domain.DexaflowConfig) error {
	if len(cfg.Streams) == 0 {
		return nil
	}
	if !isStreamsOnly(dir, cfg) {
		for _, name := range cfg.StreamNames() {
			// The DAG file sets max_active_runs, so compile checks it.
			if _, err := streams.Prepare(dir, name, cfg.Streams[name], 0); err != nil {
				return err
			}
		}
		return nil
	}
	spec, err := streams.Compile(dir, cfg, streams.Meta{DagVersion: "validate", Image: validateParseImage})
	if err != nil {
		return err
	}
	if verr := spec.Validate(); verr != nil {
		return fmt.Errorf("the streams of %s compile to an invalid DAG: %w", projectConfigPath(dir), verr)
	}
	return spec.ValidateSchedule()
}
