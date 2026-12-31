package cli

import (
	"fmt"
	"io"
	"sync"

	"github.com/spf13/cobra"
)

// defaultDeployParallel is how many projects deploy --all deploys at once
// when --parallel is not given. Each deploy spends most of its time waiting
// on the control plane and the registry, so a few at once hide that wait
// without many local builds running side by side.
const defaultDeployParallel = 4

// checkDeployParallel refuses a --parallel below 1.
func checkDeployParallel(n int) error {
	if n < 1 {
		return fmt.Errorf("--parallel must be at least 1 (1 deploys one project at a time); got %d", n)
	}
	return nil
}

// projectOutcome is one project of a parallel deploy --all: what it wrote,
// what it reported and how it ended. done is closed once it is known.
type projectOutcome struct {
	log     outputLog
	report  *deployReport
	err     error
	started bool
	done    chan struct{}
}

// deployProjectsParallel is deployProjects with up to o.parallel projects at
// once. The guarantees of the serial path hold: every project gets its own
// deploy lock (runDeploy), one failure never stops the others, the output of
// each project is written whole and in workspace order (a project's lines
// are held until every project before it has been written), the report and
// the failures keep the workspace order, and once the context is canceled
// (Ctrl-C) no project starts and the ones not started are listed once
// (#2830). The projects already running finish as a serial deploy's current
// project does.
func deployProjectsParallel(cmd *cobra.Command, projects []Project, o deployOptions) []deployFailure {
	ctx := cmdContext(cmd)
	out, errOut := cmd.OutOrStdout(), cmd.ErrOrStderr()
	verb := deployVerb(o)
	outcomes := make([]*projectOutcome, len(projects))
	for i := range outcomes {
		outcomes[i] = &projectOutcome{done: make(chan struct{})}
	}
	next := make(chan int)
	go func() {
		defer close(next)
		for i := range projects {
			next <- i
		}
	}()
	workers := min(o.parallel, len(projects))
	// The server and its token are resolved one deploy at a time: a
	// resolution may renew the saved session and write the config file.
	po := o
	po.serverMu = &sync.Mutex{}
	for range workers {
		go func() {
			for i := range next {
				runParallelProject(cmd, projects[i], po, verb, outcomes[i])
			}
		}()
	}
	var failed []deployFailure
	var notRun []Project
	var cause error
	for i, p := range projects {
		oc := outcomes[i]
		<-oc.done
		if !oc.started {
			notRun = append(notRun, p)
			if cause == nil {
				cause = ctx.Err()
			}
			continue
		}
		oc.log.replay(out, errOut)
		o.report.merge(oc.report)
		if oc.err != nil {
			failed = append(failed, deployFailure{dagID: p.DagID, err: oc.err})
			o.report.addFailure(p.DagID, oc.err)
			termf(errOut, "    FAILED %s: %v\n", p.DagID, oc.err)
		}
	}
	if len(notRun) > 0 {
		failed = append(failed, notStarted(errOut, notRun, cause, o.report)...)
	}
	return failed
}

// runParallelProject deploys p into oc, with its output held in oc.log and
// its results in a report of its own, unless the context is already
// canceled: then p is not started.
func runParallelProject(cmd *cobra.Command, p Project, o deployOptions, verb string, oc *projectOutcome) {
	defer close(oc.done)
	if cmdContext(cmd).Err() != nil {
		return
	}
	oc.started = true
	pc := *cmd
	pc.SetOut(oc.log.stream(false))
	pc.SetErr(oc.log.stream(true))
	if o.report != nil {
		oc.report = &deployReport{DAGs: []deployResult{}}
		o.report = oc.report
	}
	termf(pc.OutOrStdout(), "==> %s %s (%s)\n", verb, p.DagID, p.Path)
	oc.err = runDeploy(&pc, p.Path, o)
}

// deployVerb is the word the header line of each project of deploy --all
// starts with.
func deployVerb(o deployOptions) string {
	if o.plan {
		return "planning"
	}
	return "deploying"
}

// merge appends what one project of a parallel deploy --all recorded. A nil
// report records nothing, and a nil sub adds nothing.
func (r *deployReport) merge(sub *deployReport) {
	if r == nil || sub == nil {
		return
	}
	if sub.Server != "" {
		r.Server, r.Target = sub.Server, sub.Target
	}
	r.DAGs = append(r.DAGs, sub.DAGs...)
}

// outputLog holds what one deploy wrote to its standard output and its
// standard error, in the order it wrote it, so the two can be written later
// to the real streams as they were written.
type outputLog struct {
	mu     sync.Mutex
	chunks []outputChunk
}

// outputChunk is one run of bytes written to one stream.
type outputChunk struct {
	toErr bool
	b     []byte
}

// stream is the writer of the log's standard error (toErr) or standard
// output.
func (l *outputLog) stream(toErr bool) io.Writer {
	return logStream{log: l, toErr: toErr}
}

// replay writes the log to out and errOut, in the order it was written.
func (l *outputLog) replay(out, errOut io.Writer) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, c := range l.chunks {
		w := out
		if c.toErr {
			w = errOut
		}
		_, _ = w.Write(c.b) //nolint:errcheck // terminal output, as termf
	}
}

// logStream is one stream of an outputLog.
type logStream struct {
	log   *outputLog
	toErr bool
}

func (s logStream) Write(p []byte) (int, error) {
	s.log.mu.Lock()
	defer s.log.mu.Unlock()
	if n := len(s.log.chunks); n > 0 && s.log.chunks[n-1].toErr == s.toErr {
		s.log.chunks[n-1].b = append(s.log.chunks[n-1].b, p...)
	} else {
		s.log.chunks = append(s.log.chunks, outputChunk{toErr: s.toErr, b: append([]byte(nil), p...)})
	}
	return len(p), nil
}
