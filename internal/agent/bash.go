package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"unicode"
	"unicode/utf8"

	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
)

// What Airflow's BashOperator does around its command (#2996), for a task
// whose spec carries a BashSpec: a bash task, or the python task a @task.bash
// function compiles to.
//
//   - The command's stderr goes to its stdout, one pipe, as on Airflow, so the
//     order of its lines is the order it wrote them. The last line, decoded as
//     UTF-8 with bytes that are not escaped as \xNN and its trailing
//     whitespace removed, is the task's return value. The agent owns the
//     pipe, so it keeps the line itself and a plain command still needs no
//     Python.
//   - An exit code in skip_on_exit_code leaves the task skipped, before the
//     non-zero check, as on Airflow.
//   - env replaces the task's environment (only the AIRFLOW_CTX_ variables
//     stay, once the task has them) unless append_env, and cwd is where the
//     command runs, from the task's own directory when relative.
//   - output_processor, a Python callable, transforms the line: the agent runs
//     the runtime's --bash-output mode after a successful command.
//
// When a template (in the command, an env value or cwd) sends the command
// through the Python runtime, or the Dexa Engine pilot runs it, the runtime
// and the engine print lines of their own before bash replaces them. The
// agent then asks for a marker (bashMarkerEnv): bashOutputMarker ending a
// line, written right before the exec, and counts only what comes after it.
// The marker also tells that the command started: an exit before it (a
// template that fails to render, a cwd that is missing) is the task's
// failure, never a skip. A plain `bash -c` needs none.
const (
	bashOutputMarker  = "\x1fdexaflow:bash-output-starts"
	bashMarkerEnv     = "DEXAFLOW_BASH_OUTPUT_MARKER"
	bashSpecEnv       = "LEOFLOW_BASH_SPEC"
	bashOutputPathEnv = "LEOFLOW_BASH_OUTPUT_PATH"
	contextEnvPrefix  = "AIRFLOW_CTX_"
)

// noMarkerNotice is the line a successful bash task whose output start was
// never marked logs: the runtime or engine in its image is older than the
// agent, so the task pushes no return value, as it did before #2996.
const noMarkerNotice = "the bash command's output start was never marked, so it pushes no return value: " +
	"the runtime or engine in the task image is older than the agent"

// errNoOutputMarker is value's answer when the output start was never marked.
var errNoOutputMarker = errors.New("bash output start not marked")

// errLineTooLong fails a bash task whose last line is over the log line bound:
// the agent kept only its last piece, which is not the line.
var errLineTooLong = errors.New("the last line of the bash command's output is too long to be its return value")

// lastLine keeps the last line a command wrote. With needMarker, lines count
// only after a line ending with bashOutputMarker; the marker is not logged,
// and what came before it on its line is logged as a line of its own.
type lastLine struct {
	mu         sync.Mutex
	needMarker bool
	armed      map[string]bool
	line       []byte
	tooLong    bool
}

func newLastLine(needMarker bool) *lastLine {
	return &lastLine{needMarker: needMarker, armed: map[string]bool{}}
}

// take records b, a complete line of stream (truncated when the log writer
// had to cut it in pieces), and returns what the writer logs of it: b, or
// when b ends with the marker (marker), what came before it. A nil lastLine
// records nothing.
func (l *lastLine) take(stream string, b []byte, truncated bool) (logged []byte, marker bool) {
	if l == nil {
		return b, false
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.needMarker {
		if before, ok := bytes.CutSuffix(b, []byte(bashOutputMarker)); ok {
			l.armed[stream] = true
			return before, true
		}
		if !l.armed[stream] {
			return b, false
		}
	}
	l.line = append(l.line[:0], b...)
	l.tooLong = truncated
	return b, false
}

// started reports whether the command itself ran: without a marker to wait
// for, always.
func (l *lastLine) started() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return !l.needMarker || l.armed["stdout"]
}

// value is the return value BashOperator would push: the last line, decoded
// as Python's bytes.decode("utf-8", "backslashreplace") does, with
// str.rstrip() applied. "" when the command wrote nothing.
func (l *lastLine) value() (string, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.needMarker && !l.armed["stdout"] {
		return "", errNoOutputMarker
	}
	if l.tooLong {
		return "", errLineTooLong
	}
	return strings.TrimRightFunc(backslashReplace(l.line), pyIsSpace), nil
}

// backslashReplace decodes b as UTF-8, writing each byte that is not part of
// a valid sequence as \xNN, as Python's "backslashreplace" error handler does.
func backslashReplace(b []byte) string {
	if utf8.Valid(b) {
		return string(b)
	}
	var sb strings.Builder
	for len(b) > 0 {
		r, size := utf8.DecodeRune(b)
		if r == utf8.RuneError && size == 1 {
			fmt.Fprintf(&sb, `\x%02x`, b[0])
		} else {
			sb.Write(b[:size])
		}
		b = b[size:]
	}
	return sb.String()
}

// pyIsSpace is Python's str.isspace for one character: Go's unicode.IsSpace
// plus the four ASCII separators (U+001C to U+001F) Python counts as
// whitespace, so the trim matches str.rstrip().
func pyIsSpace(r rune) bool {
	return unicode.IsSpace(r) || (r >= 0x1c && r <= 0x1f)
}

// isTemplate reports whether s carries Jinja syntax the runtime must render.
func isTemplate(s string) bool {
	return strings.Contains(s, "{{") || strings.Contains(s, "{%")
}

// bashAttempt is one attempt's BashOperator state.
type bashAttempt struct {
	spec *agentv1.BashSpec
	// tail keeps the last line and sees the marker.
	tail *lastLine
	// pushes is set when the line is needed: do_xcom_push, or an
	// output_processor.
	pushes bool
	// cmd runs the command, from cwd when the agent applies it; cwdCheck is
	// that runner, nil when the runtime applies cwd.
	cmd      CommandRunner
	cwdCheck *cwdCheckingRunner
	// taskEnv is the task's whole environment, before env replaced it, for
	// the --bash-output mode, which needs the runtime's variables.
	taskEnv []string
}

// skips reports whether code leaves the task skipped: only the command's own
// exit code does, so a failure before it ran stays a failure, as on Airflow,
// where those raise.
func (b *bashAttempt) skips(code int) bool {
	if b == nil || !b.tail.started() || (b.cwdCheck != nil && b.cwdCheck.refused) {
		return false
	}
	return slices.Contains(b.spec.GetSkipOnExitCode(), int32(code)) //nolint:gosec // exit codes are 0 to 255
}

// planBash prepares a BashOperator task's command and environment. Without a
// bash spec nothing changes. A command whose env or cwd is a template goes
// through the runtime's --bash mode, which renders them; the runtime (and the
// engine, #3047) then get the spec in bashSpecEnv and apply it themselves. A plain
// `bash -c` gets env applied here and cwd through the command runner.
func (r *Runner) planBash(spec *agentv1.TaskSpec, argv, env []string) (outArgv, outEnv []string, attempt *bashAttempt, err error) {
	b := spec.GetBash()
	if b == nil {
		return argv, env, nil, nil
	}
	attempt = &bashAttempt{spec: b, cmd: r.Cmd, taskEnv: env}
	if spec.GetOperator() == "bash" && bashFieldsTemplated(b) && len(argv) > 0 && argv[0] == "bash" {
		argv = runtimeBashArgv(spec.GetEntrypoint())
	}
	direct := len(argv) > 0 && argv[0] == "bash"
	attempt.pushes = !spec.GetNoXcomPush() || b.GetOutputProcessorModule() != ""
	attempt.tail = newLastLine(!direct)
	if !direct {
		out, err := runtimeBashEnv(env, b)
		return argv, out, attempt, err
	}
	if cwd := b.GetCwd(); cwd != "" {
		if !filepath.IsAbs(cwd) {
			// The runtime's chdir resolves it from the task's directory: so does this.
			cwd = filepath.Join(runnerDir(r.Cmd), cwd)
		}
		attempt.cwdCheck = &cwdCheckingRunner{inner: RunInDir(r.Cmd, cwd), dir: cwd}
		attempt.cmd = attempt.cwdCheck
	}
	return argv, bashProcessEnv(env, b), attempt, nil
}

// bashFieldsTemplated reports whether b's cwd or one of its env values is a
// template, which only the Python runtime (or the engine) renders.
func bashFieldsTemplated(b *agentv1.BashSpec) bool {
	return isTemplate(b.GetCwd()) || slices.ContainsFunc(slices.Collect(maps.Values(b.GetEnv())), isTemplate)
}

// runtimeBashArgv runs command through the Python runtime's --bash mode.
func runtimeBashArgv(command string) []string {
	return []string{pythonInterpreter(), "-u", "-m", "leoflow_runtime", "--bash", command}
}

// runtimeBashEnv is env with what the runtime (or the engine) needs to run a
// BashOperator command: the spec when it carries env or cwd, and the marker
// request.
func runtimeBashEnv(env []string, b *agentv1.BashSpec) ([]string, error) {
	out := slices.Clone(env)
	if b.GetHasEnv() || b.GetCwd() != "" {
		raw, err := json.Marshal(bashSpecJSON(b))
		if err != nil {
			return nil, fmt.Errorf("encoding the bash spec: %w", err)
		}
		out = append(out, bashSpecEnv+"="+string(raw))
	}
	return append(out, bashMarkerEnv+"=1"), nil
}

// bashSpecJSON is what the runtime's --bash mode reads from bashSpecEnv.
func bashSpecJSON(b *agentv1.BashSpec) map[string]any {
	out := map[string]any{}
	if b.GetHasEnv() {
		env := b.GetEnv()
		if env == nil {
			env = map[string]string{}
		}
		out["env"] = env
		if b.GetAppendEnv() {
			out["append_env"] = true
		}
	}
	if b.GetCwd() != "" {
		out["cwd"] = b.GetCwd()
	}
	return out
}

// bashProcessEnv is the environment BashOperator.get_env builds from the
// task's environment env: env unchanged without an operator env; the
// operator's variables added (and winning) with append_env; otherwise the
// operator's variables alone, then the task's AIRFLOW_CTX_ variables, which
// Airflow adds last.
func bashProcessEnv(env []string, b *agentv1.BashSpec) []string {
	if !b.GetHasEnv() {
		return env
	}
	names := slices.Sorted(maps.Keys(b.GetEnv()))
	own := make([]string, 0, len(names))
	for _, name := range names {
		own = append(own, name+"="+b.GetEnv()[name])
	}
	if b.GetAppendEnv() {
		return append(slices.Clone(env), own...)
	}
	for _, kv := range env {
		if strings.HasPrefix(kv, contextEnvPrefix) {
			own = append(own, kv)
		}
	}
	return own
}

// cwdCheckingRunner runs a plain bash command from dir, after the checks
// BashOperator.execute makes: a cwd that does not exist or is not a
// directory fails the task with Airflow's message and runs nothing, and
// refused records that.
type cwdCheckingRunner struct {
	inner   CommandRunner
	dir     string
	refused bool
}

// Run checks the directory, then runs argv from it.
func (c *cwdCheckingRunner) Run(ctx context.Context, argv, env []string, stdout, stderr io.Writer) (int, error) {
	info, err := os.Stat(c.dir)
	switch {
	case err != nil:
		c.refused = true
		_, _ = fmt.Fprintf(stderr, "Can not find the cwd: %s\n", c.dir) //nolint:errcheck // the log writer never fails
		return 1, nil                                                   //nolint:nilerr // a missing cwd is the task's failure, told by its exit code as on Airflow
	case !info.IsDir():
		c.refused = true
		_, _ = fmt.Fprintf(stderr, "The cwd %s must be a directory\n", c.dir) //nolint:errcheck // same
		return 1, nil
	}
	return c.inner.Run(ctx, argv, env, stdout, stderr)
}

// runnerDir is the directory c runs commands from, "" for the agent's own.
func runnerDir(c CommandRunner) string {
	if d, ok := c.(interface{ Dir() string }); ok {
		return d.Dir()
	}
	return ""
}

// bashOutcome is what a BashOperator command's end decided beyond its exit
// code: it skipped, or its return value could not be made.
type bashOutcome struct {
	skip bool
	err  error
}

// afterBash applies BashOperator's end of a command that exited on its own
// (#2996), before the log stream closes: an exit code in skip_on_exit_code
// skips the task (checked before success, so a listed 0 skips too), and a
// successful command's last line, or what its output_processor made of it,
// becomes the return value. The processor writes through the command's
// writers, so its lines keep numbering after the command's. It returns the
// attempt's exit code, the processor's when it failed.
func (r *Runner) afterBash(ctx context.Context, exitCode int, runErr error, stdout, stderr *logWriter) (int, bashOutcome) {
	if r.bash == nil || runErr != nil || ctx.Err() != nil {
		return exitCode, bashOutcome{}
	}
	if r.bash.skips(exitCode) {
		emitAgentLine(r.Sink, fmt.Sprintf("Bash command returned exit code %d. Skipping.", exitCode))
		return exitCode, bashOutcome{skip: true}
	}
	if exitCode != 0 {
		return exitCode, bashOutcome{}
	}
	code, err := r.finishBash(ctx, r.bash, stdout, stderr)
	stdout.flush()
	stderr.flush()
	return code, bashOutcome{err: err}
}

// commandWriters is the attempt's command runner and log writers. A
// BashOperator command (#2996) writes both streams to one writer, which keeps
// its last line, so the command gets one pipe as on Airflow; its runner may
// check the cwd first.
func (r *Runner) commandWriters() (cmd CommandRunner, stdout, stderr *logWriter) {
	stdout = &logWriter{sink: r.Sink, stream: "stdout", level: agentv1.LogLevel_LOG_LEVEL_INFO}
	if r.bash != nil {
		stdout.tail = r.bash.tail
		return r.bash.cmd, stdout, stdout
	}
	stderr = &logWriter{sink: r.Sink, stream: "stderr", level: agentv1.LogLevel_LOG_LEVEL_ERROR}
	return r.Cmd, stdout, stderr
}

// reportOwnExit reports what a command that exited on its own asked for
// beyond its exit code: a reschedule or a skip it signaled with a file, then
// a BashOperator skip or an undelivered return value. It says whether it
// reported.
func (r *Runner) reportOwnExit(ctx context.Context, exitCode int, out bashOutcome) (bool, error) {
	if signaled, err := r.reportSignaledExit(ctx, exitCode); signaled {
		return true, err
	}
	switch {
	case out.skip:
		return true, r.reportSkipped(ctx, fmt.Sprintf("Bash command returned exit code %d", exitCode))
	case out.err != nil:
		return true, r.fail(ctx, 0, out.err, reasonOutputUndelivered)
	}
	return false, nil
}

// finishBash turns a successful command's last line into the return value
// file: the line itself as a JSON string, or what the task's output_processor
// made of it, which the runtime's --bash-output mode writes. It runs before
// the log stream closes, so the processor's output is in the task's log. A
// non-zero exit code is the processor's; the error is the agent's own.
func (r *Runner) finishBash(ctx context.Context, b *bashAttempt, stdout, stderr io.Writer) (int, error) {
	if b == nil || !b.pushes {
		return 0, nil
	}
	line, err := b.tail.value()
	if errors.Is(err, errNoOutputMarker) {
		emitAgentLine(r.Sink, noMarkerNotice)
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	module := b.spec.GetOutputProcessorModule()
	if module == "" {
		if r.ReturnPath == "" {
			return 0, nil
		}
		return 0, writeJSONString(r.ReturnPath, line)
	}
	linePath, cleanup, err := bashLineFile(r.ReturnPath, line)
	if err != nil {
		return 0, err
	}
	defer cleanup()
	argv := []string{pythonInterpreter(), "-u", "-m", "leoflow_runtime", "--bash-output", module}
	env := append(slices.Clone(b.taskEnv), bashOutputPathEnv+"="+linePath)
	code, err := r.Cmd.Run(ctx, argv, env, stdout, stderr)
	if err != nil {
		return code, fmt.Errorf("running output_processor: %w", err)
	}
	return code, nil
}

// writeJSONString writes s to path as a JSON string, the return value the
// agent pushes. HTML characters stay as they are.
func writeJSONString(path, s string) error {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(s); err != nil {
		return fmt.Errorf("encoding the bash output: %w", err)
	}
	if err := os.WriteFile(path, bytes.TrimSuffix(buf.Bytes(), []byte("\n")), 0o600); err != nil {
		return fmt.Errorf("writing the bash output: %w", err)
	}
	return nil
}

// bashLineFile writes line where the --bash-output mode reads it, next to the
// return value file when there is one.
func bashLineFile(returnPath, line string) (path string, cleanup func(), err error) {
	dir := ""
	if returnPath != "" {
		dir = filepath.Dir(returnPath)
	}
	f, err := os.CreateTemp(dir, "bash-output-")
	if err != nil {
		return "", nil, fmt.Errorf("writing the bash output: %w", err)
	}
	cleanup = func() { _ = os.Remove(f.Name()) } //nolint:errcheck // best effort: the directory goes with the attempt
	_, werr := f.WriteString(line)
	if cerr := f.Close(); werr == nil {
		werr = cerr
	}
	if werr != nil {
		cleanup()
		return "", nil, fmt.Errorf("writing the bash output: %w", werr)
	}
	return f.Name(), cleanup, nil
}
