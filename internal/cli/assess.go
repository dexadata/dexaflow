package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"time"

	"github.com/spf13/cobra"
	"golang.org/x/sync/errgroup"
)

// defaultAssessTimeout is Airflow's own default limit for importing a DAG file
// (core.dagbag_import_timeout).
const defaultAssessTimeout = 30 * time.Second

// assessWaitDelay bounds the wait for a killed parser whose own children still
// hold its output open.
const assessWaitDelay = 2 * time.Second

// The states of an assessed DAG, as parser/leoflow_parser/assess.py names them.
const (
	assessReady      = "ready"
	assessAssumed    = "assumed"
	assessEdits      = "edits"
	assessBlocked    = "blocked"
	assessUnreadable = "unreadable"
)

// assessStates lists the states best first, with the words the report uses.
var assessStates = []struct{ name, label string }{
	{assessReady, "compile as they are"},
	{assessAssumed, "compile, with modules missing on this host assumed to work"},
	{assessEdits, "compile after the edits listed below"},
	{assessBlocked, "use something Dexaflow does not support"},
	{assessUnreadable, "could not be assessed"},
}

type assessOptions struct {
	pythonPath []string
	timeout    time.Duration
	output     string
	parserCmd  string
}

// assessFinding is one thing to change or know about a DAG.
type assessFinding struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	Line    int    `json:"line,omitempty"`
	TaskID  string `json:"task_id,omitempty"`
}

// assessCandidate is a task that does a job Dexa Engine is for (ADR 0126).
type assessCandidate struct {
	TaskID string `json:"task_id"`
	Kind   string `json:"kind"`
	What   string `json:"what"`
}

// assessDAG is the assessment of one DAG. DagID is nil when the file did not
// load, so which DAGs it defines is unknown.
type assessDAG struct {
	DagID            *string           `json:"dag_id"`
	Status           string            `json:"status"`
	Tasks            int               `json:"tasks"`
	Findings         []assessFinding   `json:"findings"`
	Operators        map[string]int    `json:"operators"`
	EngineCandidates []assessCandidate `json:"engine_candidates"`
}

// assessFile is the parser's report on one Python file.
type assessFile struct {
	Source         string      `json:"source"`
	DAGs           []assessDAG `json:"dags"`
	MissingModules []string    `json:"missing_modules"`
	MappedCalls    []int       `json:"mapped_calls"`
}

// assessReport is the document --output json prints.
type assessReport struct {
	Path    string         `json:"path"`
	Summary map[string]int `json:"summary"`
	Files   []assessFile   `json:"files"`
}

func newAssessCommand() *cobra.Command {
	var o assessOptions
	cmd := &cobra.Command{
		Use:   "assess [path]",
		Short: "Report which existing Airflow DAGs compile on Dexaflow, and what the others need.",
		Long: `Assess the DAGs of an Airflow DAGs folder, or of one file, before a migration.

Each DAG is compiled the way dexaflow compile does, without a dexaflow.yaml and
without writing a project. The report says which DAGs compile as they are, which
need an edit (an Airflow 2 import or argument), which use something Dexaflow
does not support, and which tasks move data or wait on a warehouse.

Like Airflow, it runs the top level of every DAG file, on this host and with
this environment: assess only code you trust. Task code does not run. A DAG that
compiles has not been run: test it before you move it.

A module that is not installed here is assumed to work and named in the report.
Use --python-path for folders Airflow imports from, such as plugins. Files that
.airflowignore excludes are assessed too.`,
		Args: cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			path := "."
			if len(args) == 1 {
				path = args[0]
			}
			return runAssess(cmd, path, o)
		},
	}
	cmd.Flags().StringArrayVar(&o.pythonPath, "python-path", nil, "`folder` DAG files import modules from, besides the DAGs folder (repeatable)")
	cmd.Flags().DurationVar(&o.timeout, "timeout", defaultAssessTimeout, "how long one DAG file may take to load")
	cmd.Flags().StringVar(&o.output, "output", outputText, "output format: text, or json for one JSON document on stdout")
	cmd.Flags().StringVar(&o.parserCmd, "parser-cmd", "", "override the parser command (default from config)")
	return cmd
}

func runAssess(cmd *cobra.Command, path string, o assessOptions) error {
	if err := o.validate(); err != nil {
		return err
	}
	root, files, err := findDAGFiles(path)
	if err != nil {
		return err
	}
	if len(files) == 0 {
		return fmt.Errorf("no Airflow DAG files under %s (a DAG file mentions both \"dag\" and \"airflow\")", path)
	}
	ensurePysrcLogged(cmd.ErrOrStderr())
	command, err := resolveParserCommand(cmd, o.parserCmd)
	if err != nil {
		return err
	}
	fields := strings.Fields(command)
	if len(fields) == 0 {
		return errors.New("parser command is empty")
	}
	ctx := cmdContext(cmd)
	if perr := checkParserAssesses(ctx, fields); perr != nil {
		return perr
	}
	o.pythonPath = append([]string{root}, o.pythonPath...)
	assessed, err := assessFiles(ctx, fields, files, o)
	if err != nil {
		return err
	}
	report := newAssessReport(path, assessed)
	if o.output == outputJSON {
		enc := json.NewEncoder(cmd.OutOrStdout())
		enc.SetIndent("", "  ")
		enc.SetEscapeHTML(false)
		return enc.Encode(report)
	}
	writeAssessReport(cmd.OutOrStdout(), report)
	return nil
}

func (o assessOptions) validate() error {
	if o.output != outputText && o.output != outputJSON {
		return fmt.Errorf("--output must be %s or %s, not %q", outputText, outputJSON, o.output)
	}
	if o.timeout <= 0 {
		return fmt.Errorf("--timeout must be more than zero, not %s", o.timeout)
	}
	for _, dir := range o.pythonPath {
		if info, err := os.Stat(dir); err != nil || !info.IsDir() {
			return fmt.Errorf("--python-path %s is not a folder", dir)
		}
	}
	return nil
}

// assessFiles assesses the files in parallel and returns them in their order.
func assessFiles(ctx context.Context, fields, files []string, o assessOptions) ([]assessFile, error) {
	out := make([]assessFile, len(files))
	group, gctx := errgroup.WithContext(ctx)
	group.SetLimit(runtime.NumCPU())
	for i, file := range files {
		group.Go(func() error {
			var err error
			out[i], err = assessOne(gctx, fields, file, o.pythonPath, o.timeout)
			return err
		})
	}
	return out, group.Wait()
}

func newAssessReport(path string, files []assessFile) assessReport {
	report := assessReport{Path: path, Summary: map[string]int{}, Files: files}
	for _, state := range assessStates {
		report.Summary[state.name] = 0
	}
	for _, f := range files {
		for _, d := range f.DAGs {
			report.Summary[d.Status]++
		}
	}
	return report
}

// findDAGFiles returns the DAGs folder path stands for and the Python files in
// it that may define a DAG.
func findDAGFiles(path string) (root string, files []string, err error) {
	info, err := os.Stat(path)
	if err != nil {
		return "", nil, fmt.Errorf("reading the DAGs folder: %w", err)
	}
	if !info.IsDir() {
		return filepath.Dir(path), []string{path}, nil
	}
	err = filepath.WalkDir(path, func(p string, d fs.DirEntry, werr error) error {
		if werr != nil {
			return werr
		}
		if d.IsDir() {
			_, skip := defaultExcludeDirs[d.Name()]
			if p != path && (skip || strings.HasPrefix(d.Name(), ".")) {
				return fs.SkipDir
			}
			return nil
		}
		if filepath.Ext(p) != ".py" {
			return nil
		}
		content, rerr := os.ReadFile(p) //nolint:gosec // G304: a file of the folder the user named
		if rerr != nil {
			return rerr
		}
		if mayDefineDAG(content) {
			files = append(files, p)
		}
		return nil
	})
	if err != nil {
		return "", nil, fmt.Errorf("walking %s: %w", path, err)
	}
	return path, files, nil
}

// mayDefineDAG is the check Airflow's safe mode makes before it imports a file.
func mayDefineDAG(content []byte) bool {
	lower := bytes.ToLower(content)
	return bytes.Contains(lower, []byte("dag")) && bytes.Contains(lower, []byte("airflow"))
}

// checkParserAssesses fails once, with the parser's own words, when the parser
// cannot run or predates assess. Every file would fail for it otherwise.
func checkParserAssesses(ctx context.Context, fields []string) error {
	pc := parserProcess(ctx, fields, "assess", "--help")
	if out, err := pc.CombinedOutput(); err != nil {
		return fmt.Errorf("running parser %q: %w\n%s", strings.Join(fields, " "), err, lastLines(strings.TrimSpace(string(out)), 20))
	}
	return nil
}

func parserProcess(ctx context.Context, fields []string, args ...string) *exec.Cmd {
	argv := append(append([]string{}, fields[1:]...), args...)
	pc := exec.CommandContext(ctx, fields[0], argv...) //nolint:gosec // G204: the parser command is operator-configured by design (ADR 0005).
	pc.Env = withParserPythonPath(os.Environ())
	pc.WaitDelay = assessWaitDelay
	return pc
}

// assessOne assesses one file in a process of its own, so a file that hangs or
// ends the interpreter costs its own entry and not the whole report.
func assessOne(ctx context.Context, fields []string, source string, pythonPath []string, timeout time.Duration) (assessFile, error) {
	tmp, err := os.MkdirTemp("", "dexaflow-assess-*")
	if err != nil {
		return assessFile{}, fmt.Errorf("creating a scratch directory: %w", err)
	}
	defer os.RemoveAll(tmp) //nolint:errcheck // best-effort cleanup of a scratch directory
	out := filepath.Join(tmp, "report.json")
	args := []string{"assess", "--source", source, "--output", out}
	for _, dir := range pythonPath {
		args = append(args, "--python-path", dir)
	}
	fctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	var stderr bytes.Buffer
	pc := parserProcess(fctx, fields, args...)
	pc.Stderr = &stderr
	rerr := pc.Run()
	if ctx.Err() != nil {
		return assessFile{}, ctx.Err()
	}
	if fctx.Err() != nil {
		return unreadableFile(source, fmt.Sprintf("the file did not load within %s (--timeout)", timeout)), nil
	}
	if rerr != nil {
		return unreadableFile(source, fmt.Sprintf("the parser ended with %s: %s", rerr, lastLines(strings.TrimSpace(stderr.String()), 1))), nil
	}
	data, err := os.ReadFile(out) //nolint:gosec // G304: a scratch file this command created
	if errors.Is(err, fs.ErrNotExist) {
		return unreadableFile(source, "the file ended the Python process while it loaded"), nil
	}
	if err != nil {
		return assessFile{}, fmt.Errorf("reading the parser's report on %s: %w", source, err)
	}
	var file assessFile
	if uerr := json.Unmarshal(data, &file); uerr != nil {
		return assessFile{}, fmt.Errorf("decoding the parser's report on %s: %w", source, uerr)
	}
	return file, nil
}

func unreadableFile(source, reason string) assessFile {
	return assessFile{
		Source: source, MissingModules: []string{}, MappedCalls: []int{},
		DAGs: []assessDAG{{
			Status: assessUnreadable, Operators: map[string]int{}, EngineCandidates: []assessCandidate{},
			Findings: []assessFinding{{Code: "dag_file_error", Message: reason}},
		}},
	}
}

// writeAssessReport prints the report for a person: totals, then each DAG that
// needs something, then what to look at across the folder.
func writeAssessReport(w io.Writer, r assessReport) {
	dags, notLoaded := 0, 0
	for _, f := range r.Files {
		for _, d := range f.DAGs {
			if d.DagID == nil {
				notLoaded++
			} else {
				dags++
			}
		}
	}
	termf(w, "Assessed %d file(s) in %s: %d DAG(s), and %d file(s) whose DAGs are unknown because they did not load.\n"+
		"Such a file counts once below.\n\n", len(r.Files), r.Path, dags, notLoaded)
	for _, state := range assessStates {
		termf(w, "  %4d  %-10s  %s\n", r.Summary[state.name], state.name, state.label)
	}
	for _, state := range []string{assessBlocked, assessUnreadable, assessEdits} {
		writeAssessState(w, r, state)
	}
	writeAssessModules(w, r)
	writeAssessMapping(w, r)
	writeAssessCandidates(w, r)
}

func writeAssessState(w io.Writer, r assessReport, state string) {
	if r.Summary[state] == 0 {
		return
	}
	termf(w, "\n%s\n", strings.ToUpper(state))
	for _, f := range r.Files {
		for _, d := range f.DAGs {
			if d.Status != state {
				continue
			}
			termf(w, "  %s\n", assessName(r, f, d))
			for _, finding := range d.Findings {
				termf(w, "    - %s%s\n", assessPlace(finding), finding.Message)
			}
		}
	}
}

func assessName(r assessReport, f assessFile, d assessDAG) string {
	source := f.Source
	if rel, err := filepath.Rel(r.Path, source); err == nil && rel != "." {
		source = rel
	}
	if d.DagID == nil {
		return source
	}
	return fmt.Sprintf("%s (%s)", *d.DagID, source)
}

func assessPlace(f assessFinding) string {
	var place []string
	if f.Line > 0 {
		place = append(place, fmt.Sprintf("line %d", f.Line))
	}
	if f.TaskID != "" {
		place = append(place, "task "+f.TaskID)
	}
	if len(place) == 0 {
		return ""
	}
	return strings.Join(place, ", ") + ": "
}

func writeAssessModules(w io.Writer, r assessReport) {
	files := map[string]int{}
	for _, f := range r.Files {
		for _, m := range f.MissingModules {
			files[m]++
		}
	}
	if len(files) == 0 {
		return
	}
	termf(w, "\nMODULES NOT INSTALLED HERE (add them to the DAG's dependencies, or pass --python-path)\n")
	for _, m := range slices.Sorted(maps.Keys(files)) {
		termf(w, "  %s, in %d file(s)\n", m, files[m])
	}
}

func writeAssessMapping(w io.Writer, r assessReport) {
	calls, files := 0, 0
	for _, f := range r.Files {
		if len(f.MappedCalls) > 0 {
			calls += len(f.MappedCalls)
			files++
		}
	}
	if calls > 0 {
		termf(w, "\nDynamic task mapping: %d .expand() call(s) in %d file(s)\n", calls, files)
	}
}

func writeAssessCandidates(w io.Writer, r assessReport) {
	header := false
	for _, f := range r.Files {
		for _, d := range f.DAGs {
			for _, c := range d.EngineCandidates {
				if !header {
					termf(w, "\nTASKS THAT MOVE DATA OR WAIT ON A WAREHOUSE (a hint, read from names only)\n")
					header = true
				}
				termf(w, "  %s, task %s: %s\n", assessName(r, f, d), c.TaskID, c.What)
			}
		}
	}
}
