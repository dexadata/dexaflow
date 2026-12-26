package agent

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dexadata/dexaflow/internal/agent/secretsource"
	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// WarmRunner is the client side of the warm-worker transport (ADR 0058 D4): a
// long-lived process that registers once, opens the AwaitAssignment bidi stream,
// and serves MANY task attempts (one at a time) each in a fresh forked child.
//
// Two identities are kept deliberately separate:
//
//   - StreamClient carries the worker's BOOTSTRAP identity. Register and the
//     AwaitAssignment control stream run on it and never adopt an attempt token,
//     so the pod's membership in the pool is stable for the worker's whole life.
//   - WorkClient carries each attempt's PER-ATTEMPT identity. Its per-RPC
//     credential reads AttemptTokens, which the loop swaps to the assignment's
//     attempt_token before running. Because attempts are strictly sequential, no
//     two attempts' RPCs are ever in flight at once, so the swap is race-free; and
//     because the swap only touches AttemptTokens (a different TokenSource / dial
//     from the stream), it never disturbs the already-open bootstrap stream, whose
//     authorization header was sent once at stream open.
//
// In production StreamClient and WorkClient are two dials of the same control
// plane (see cmd/dexaflow-agent), one bound to the bootstrap TokenSource and one to
// AttemptTokens. They may be the same client only in tests that don't exercise the
// credential.
type WarmRunner struct {
	StreamClient  agentv1.AgentServiceClient
	WorkClient    agentv1.AgentServiceClient
	AttemptTokens *TokenSource

	// StreamTokens is the bootstrap stream's own TokenSource (the source
	// StreamClient's per-RPC credential reads). Under the exchange transport it is
	// seeded with the projected ServiceAccount token; the exchange step below swaps
	// the WORKER-scoped JWT into it before Register, so Register + AwaitAssignment
	// carry the worker credential. Distinct from AttemptTokens (the WorkClient's
	// per-attempt source). Unused under the env-var transport.
	StreamTokens *TokenSource

	// ExchangeBootstrap runs the projected-token → worker-JWT exchange (ADR 0058 D2)
	// on StreamClient before Register, on the INITIAL connect and on every reconnect,
	// swapping the minted worker JWT into StreamTokens. It is set under the exchange
	// transport; false under the env-var default (Register uses the seed token as-is).
	ExchangeBootstrap bool

	// Resolver / SecretBackend are the operator's external secrets backend (ADR
	// 0060), read once from the pod env. Every attempt's Runner gets them, so an
	// attempt resolves the same chain as a dedicated pod's. The resolver keeps no
	// cache, so nothing one attempt resolves is seen by the next. Nil keeps each
	// attempt vault-only.
	Resolver      secretsource.SecretResolver
	SecretBackend secretsource.Backend

	// NewSink opens a fresh per-attempt log sink on the WorkClient, so each
	// attempt's logs are shipped under its own attempt_token. Nil (or a returned
	// error) falls back to NoopLogSink: logs are best-effort, never fatal.
	NewSink func(ctx context.Context) (LogSink, error)

	Cmd      CommandRunner
	Hostname string
	Version  string
	Env      []string // base process environment (typically os.Environ())

	// PodName is the worker's OWN Kubernetes pod name, read from LEOFLOW_POD_NAME
	// (injected via the downward API) in main.go. It is sent up in WorkerRegister
	// so the control plane can bind a started attempt to it as the durable
	// warm_worker_id (ADR 0058 N1d-a1). Empty outside Kubernetes (e.g. tests); the
	// binding then simply degrades to per-pod liveness for this worker.
	PodName string

	// ScratchDir is the agent-owned per-attempt scratch root. It is wiped and
	// recreated before every attempt (D4 isolation) and holds the return-value,
	// extra-links, xcom-pushes, and reschedule files the runtime writes.
	ScratchDir string

	// AttemptHome is the read-only-root isolation mode (X3.2), set from
	// LEOFLOW_WARM_ATTEMPT_HOME. Each attempt then gets its own HOME and XDG dirs
	// under ScratchDir, and resetScratch also empties the writable paths a
	// read-only root leaves: SharedTmpDir (the pod's /tmp emptyDir) except for
	// ScratchDir itself, and SharedMemDir (/dev/shm, a pod-wide tmpfs). The sweep
	// runs before each ack and again as soon as an attempt ends, before SlotFree,
	// so a generated dbt profile or a planted script neither reaches the next
	// attempt nor sits on an idle worker. Off leaves HOME, /tmp and /dev/shm
	// exactly as before.
	AttemptHome  bool
	SharedTmpDir string
	SharedMemDir string

	// TerminationLogPath, HeartbeatInterval and MaxFailedHeartbeats mirror the
	// single-shot Runner's fields and are threaded into every per-attempt Runner.
	TerminationLogPath  string
	HeartbeatInterval   time.Duration
	MaxFailedHeartbeats int

	// StreamHeartbeat is how often the worker re-sends its WorkerRegister on the
	// open assignment stream, idle or busy, as a liveness heartbeat. The control
	// plane allows one live registration per worker identity and judges liveness
	// by these heartbeats, so a duplicate registration of a live worker is refused
	// while a wedged stream can still be replaced. Zero uses
	// DefaultHeartbeatInterval; a negative value disables it. A control plane
	// that predates the heartbeat ignores a re-registration on an established
	// stream, so it is safe in a mixed-version rollout.
	StreamHeartbeat time.Duration

	// Self-lifecycle bounds (ADR 0058 D9/D10/D6/H3), populated from the warm-pod env
	// in main.go. A warm worker that exits is replaced by the reconciler
	// (RestartPolicy:Never + busy-aware create), so bounding its own life is how a
	// pool stays fresh and scales down. Each bound is disabled when zero/unset: a
	// defensive default; the operator config values are non-zero.
	//
	//   - MaxAttempts: drain after this many completed attempts (D9/D10).
	//   - MaxLifetime: drain once the worker is this old (D9/D10).
	//   - IdleTTL: idle-recycle after this long awaiting the next assignment (D6).
	//   - AttemptWatchdog: hard per-attempt ceiling, INDEPENDENT of the task's
	//     execution_timeout, so a task that declares no timeout and then wedges is
	//     still killed and the slot freed (H3).
	MaxAttempts     int
	MaxLifetime     time.Duration
	IdleTTL         time.Duration
	AttemptWatchdog time.Duration

	// Reconnect-toward-the-leader bounds (warm-pool Hole B). On a not-leader
	// rejection (FailedPrecondition: the leader-gate refusal, or warm-pools not
	// serving on this endpoint) the worker RECONNECTS with jittered exponential
	// backoff instead of exiting: a single pod finds the leader across the Service's
	// rotation without the pod-create-die-recreate churn a fresh pod would cause. The
	// reconnect is bounded so a genuinely misconfigured deployment eventually exits
	// (non-zero) and lets the reconciler replace it, rather than spinning forever.
	// Zero values fall back to production defaults; tests inject tiny ones.
	//
	//   - ReconnectBackoff: base backoff, doubled each consecutive reconnect.
	//   - ReconnectMaxBackoff: ceiling on a single backoff sleep.
	//   - MaxReconnects: consecutive not-leader reconnects before giving up. A
	//     stream a leader accepted starts the count over (see leaderAccepted).
	ReconnectBackoff    time.Duration
	ReconnectMaxBackoff time.Duration
	MaxReconnects       int

	// Redial re-establishes the StreamClient toward the control plane for the next
	// reconnect. A FRESH dial is what lets the worker reach the leader: a single gRPC
	// connection sticks to one Service backend, so retrying the same client would
	// re-hit the same follower forever: only a new connection re-rotates. It returns
	// the new stream client, its TokenSource (so an exchange-transport worker
	// re-exchanges into the fresh connection's bearer), and a closer for the
	// connection it opened (closed on the next reconnect / exit). Nil disables
	// re-dial: the reconnect then retries the existing StreamClient (tests inject a
	// fake that eventually serves); production wires a real re-dial via agent.Dial.
	Redial func() (agentv1.AgentServiceClient, *TokenSource, io.Closer, error)

	// streamCloser holds the connection the most recent Redial opened, so it can be
	// closed on the following reconnect (or on exit) rather than leaked.
	streamCloser io.Closer

	// leaderAccepted records that the current serve's stream was accepted by a
	// leader: it announced the registration (warmRegisteredHeader) or sent an
	// assignment. Run resets the reconnect budget on it.
	leaderAccepted bool

	// harden and sweepProcs are the process isolation steps (X3.3, X3.4). Nil
	// uses hardenWarmProcess and sweepDescendants; tests set them to make a step
	// fail and check that the worker fails closed.
	harden     func() error
	sweepProcs func() error

	// clockOffset is the node clock's offset from the control plane's, in
	// nanoseconds, measured at each Register (Runner.clockOffset). Atomic: a
	// reconnect may measure it while an attempt is being built.
	clockOffset atomic.Int64

	// hold is the worker's kept outcomes (ADR 0116), built on first use by
	// outcomes; holdLimit, when set, replaces its count cap (tests).
	hold      *outcomeHold
	holdOnce  sync.Once
	holdLimit int
	// holdWait, when set, replaces the hold's relative wait (tests).
	holdWait time.Duration
	// sequence numbers every WorkerRegister this process sends, from 0.
	sequence atomic.Uint64
	// streamAccepted is set once the current stream's response header
	// announced the registration: only then does a heartbeat start a held
	// outcome's relative clock.
	streamAccepted streamAcceptance
	// slotWithheld records a SlotFree withheld because the hold was full; it
	// is sent once an acknowledgement or a drop makes room.
	slotWithheld atomic.Bool
	// draining is set when a drain bound (MaxAttempts, MaxLifetime) passed
	// while outcomes were held: the worker takes no more work and exits once
	// it holds nothing.
	draining bool
}

// outcomes is the worker's hold of unlanded outcomes (ADR 0116).
func (w *WarmRunner) outcomes() *outcomeHold {
	w.holdOnce.Do(func() {
		w.hold = newOutcomeHold(w.MaxLifetime)
		if w.holdLimit > 0 {
			w.hold.limit = w.holdLimit
		}
		if w.holdWait > 0 {
			w.hold.relWait = w.holdWait
		}
	})
	return w.hold
}

// warmRegisteredHeader is the response header the control plane sends on an
// assignment stream once it has registered the worker, so the worker can tell a
// stream a leader accepted from one a follower refused. It must match
// agentrpc's warmRegisteredHeader.
const warmRegisteredHeader = "dexaflow-warm-registered"

// acceptedByHeader reports whether the stream's response header announces the
// registration. Called once the stream has ended, Header does not block.
func acceptedByHeader(stream agentv1.AgentService_AwaitAssignmentClient) bool {
	md, err := stream.Header()
	return err == nil && len(md.Get(warmRegisteredHeader)) > 0
}

// Reconnect defaults (warm-pool Hole B) used when the corresponding WarmRunner
// field is zero. The base/cap are deliberately short: a Service rotation resolves
// in a few dials, and a persistent rejection should surface quickly.
const (
	reconnectBackoffBaseDefault = 500 * time.Millisecond
	reconnectBackoffMaxDefault  = 5 * time.Second
	maxReconnectsDefault        = 10
)

// Run serves the warm-worker lifecycle, reconnecting toward the scheduler leader
// on a not-leader rejection (warm-pool Hole B). Each serve() registers, opens the
// assignment stream, and serves assignments until the stream ends (server close /
// drain), ctx is canceled, or a self-lifecycle bound trips: all clean exits
// (nil). A FailedPrecondition from serve() is the not-leader rejection (the
// leader-gate, or warm pools not serving on this endpoint): Run re-dials and
// retries with jittered exponential backoff so one pod finds the leader across the
// Service's rotation, bounded by MaxReconnects so a misconfigured deployment
// eventually exits and lets the reconciler replace it. Any other error (a real
// registration / stream transport failure, or a fail-closed scratch failure) is
// returned as before. A failed TASK is a normal outcome and never ends serve().
func (w *WarmRunner) Run(ctx context.Context, dagVersionID string) error {
	base := w.ReconnectBackoff
	if base <= 0 {
		base = reconnectBackoffBaseDefault
	}
	maxBackoff := w.ReconnectMaxBackoff
	if maxBackoff <= 0 {
		maxBackoff = reconnectBackoffMaxDefault
	}
	maxReconnects := w.MaxReconnects
	if maxReconnects <= 0 {
		maxReconnects = maxReconnectsDefault
	}

	defer w.closeRedialConn()

	// Before any attempt runs in this container: non dumpable, so an attempt
	// cannot read the agent's tokens out of /proc, and child subreaper, so an
	// attempt's orphans stay findable by the post-attempt sweep (X3.3, X3.4).
	// Fail-closed: a worker that cannot isolate its attempts must not serve any.
	harden := w.harden
	if harden == nil {
		harden = hardenWarmProcess
	}
	if err := harden(); err != nil {
		return fmt.Errorf("hardening the warm worker process: %w", err)
	}

	reconnects, holdReconnects := 0, 0
	for {
		w.leaderAccepted = false
		err := w.serve(ctx, dagVersionID)
		// While it holds outcomes, the worker outlives a control plane outage
		// (ADR 0116, section 4): a closed stream, Unavailable or a broken
		// transport reconnects with backoff instead of ending it, and does not
		// count against MaxReconnects. The hold's absolute cap bounds it.
		if w.reconnectToDeliver(ctx, err) {
			holdReconnects++
			if stop, rerr := w.reconnectHolding(ctx, base, maxBackoff, holdReconnects, err); stop {
				return rerr
			}
			continue
		}
		holdReconnects = 0
		if err == nil {
			return nil
		}
		// Only a not-leader rejection triggers reconnect; every other error (real
		// transport failure, fail-closed scratch) surfaces as before.
		if status.Code(err) != codes.FailedPrecondition {
			return err
		}
		// A stream a leader accepted ends not-leader when that leader steps down
		// (#1602). That is a new search for the leader, not one more failure of
		// the last search, so the consecutive-rejection budget starts over;
		// otherwise a long-lived worker would exit after MaxReconnects leader
		// changes over its whole life.
		if w.leaderAccepted {
			reconnects = 0
		}
		reconnects++
		if reconnects > maxReconnects {
			return fmt.Errorf("giving up after %d consecutive not-leader reconnects: %w", maxReconnects, err)
		}
		slog.Warn("warm worker not served by this endpoint (not the scheduler leader); reconnecting toward the leader",
			"reconnect", reconnects, "max_reconnects", maxReconnects, "error", err)
		if serr := w.backoffSleep(ctx, base, maxBackoff, reconnects); serr != nil {
			// ctx canceled during backoff (SIGTERM / parent shutdown) => clean exit.
			return nil
		}
		if rerr := w.redialStream(); rerr != nil {
			return fmt.Errorf("redialing control plane after not-leader rejection: %w", rerr)
		}
	}
}

// reconnectHolding waits out reconnect n of a worker that holds outcomes and
// re-dials (ADR 0116, section 4). stop is true when Run must return err: the
// worker was canceled during the backoff (nil, a clean exit), or the re-dial
// failed.
func (w *WarmRunner) reconnectHolding(ctx context.Context, base, maxBackoff time.Duration, n int, cause error) (stop bool, err error) {
	slog.Warn("warm worker holds outcomes the control plane has not taken; reconnecting",
		"reconnect", n, "error", cause)
	if w.backoffSleep(ctx, base, maxBackoff, n) != nil {
		return true, nil //nolint:nilerr // canceled during the backoff (SIGTERM, parent shutdown): a clean exit
	}
	if rerr := w.redialStream(); rerr != nil {
		return true, fmt.Errorf("redialing control plane to deliver held outcomes: %w", rerr)
	}
	return false, nil
}

// serve runs one connection's worth of the warm lifecycle: register the worker,
// open the assignment stream, and serve assignments until the stream ends (server
// close / drain, or the control plane's own shutdown while this worker sits idle)
// or ctx is canceled: returning nil in all those cases. It
// returns a non-nil error only on a registration failure, a stream transport
// failure, or a failure to guarantee a clean scratch (isolation is fail-closed). A
// FailedPrecondition-coded error is the not-leader rejection Run reconnects on. A
// failed TASK is a normal outcome and never ends the loop.
func (w *WarmRunner) serve(ctx context.Context, dagVersionID string) error {
	// The stream lives on its own context, ended when serve returns, so its
	// receive goroutine never outlives it.
	streamCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	raw, err := w.connect(streamCtx, dagVersionID)
	if err != nil {
		return err
	}
	// Every Send on this stream goes through one lock: the heartbeat goroutine
	// sends concurrently with the serve loop's acks and slot-free signals, and a
	// gRPC stream does not allow concurrent Sends.
	stream := &lockedSendStream{AgentService_AwaitAssignmentClient: raw}
	w.watchAcceptance(raw)
	stopHeartbeat := w.startStreamHeartbeat(streamCtx, stream, dagVersionID)
	defer stopHeartbeat()
	msgs := receiveAll(streamCtx, raw)

	// D9/D10 accounting: bound the worker by attempts served and wall-clock age.
	// Both are checked only BETWEEN attempts (after SlotFree), so a recycle is always
	// graceful: it never interrupts an in-flight attempt.
	workerStart := time.Now()
	attemptsServed := 0

	for {
		assignment, rerr := w.recvWork(streamCtx, stream, msgs)
		if rerr != nil {
			return w.endOfStream(ctx, stream, rerr)
		}
		// Only a leader hands out assignments, so this stream was accepted.
		w.leaderAccepted = true
		// A worker draining with held outcomes, or whose hold is full, takes no
		// new work (ADR 0116): the assignment is declined and re-placed.
		if w.draining || w.outcomes().full() {
			if derr := w.declineAssignment(stream, assignment); derr != nil {
				return derr
			}
			continue
		}
		if serr := w.serveAssignment(ctx, stream, assignment); serr != nil {
			// A stream / isolation failure is loop-fatal, EXCEPT a canceled stream
			// (parent shutdown mid-attempt): that is a clean shutdown, not an error.
			if status.Code(serr) == codes.Canceled {
				return nil
			}
			return serr
		}

		// D9/D10 graceful drain: the attempt above is DONE and its SlotFree is sent, so
		// stopping here awaits no more work and lets the process exit: the reconciler
		// then replaces the pod (RestartPolicy:Never). Checked here, never mid-attempt.
		attemptsServed++
		if w.drainDue(attemptsServed, workerStart) {
			// A worker that holds outcomes keeps its stream until they are
			// settled (ADR 0116, section 4), taking no new work meanwhile.
			if w.outcomes().holding() {
				w.draining = true
				continue
			}
			return nil
		}
	}
}

// endOfStream is what serve returns when waiting for work ended with rerr.
func (w *WarmRunner) endOfStream(ctx context.Context, stream agentv1.AgentService_AwaitAssignmentClient, rerr error) error {
	// D6 idle-recycle: no assignment arrived within IdleTTL, so recycle this
	// worker for freshness / scale-down. A closed / drained stream (EOF), a
	// parent shutdown (SIGTERM, surfaced on the stream as codes.Canceled), and
	// the control plane ending the stream at ITS shutdown (Unavailable) also
	// mean "stop serving": all exit cleanly. A worker that holds outcomes
	// reconnects on these instead (Run, ADR 0116). Anything else is a real transport
	// failure worth surfacing.
	//
	// Unavailable is accepted HERE ONLY. This branch is the idle worker: it has
	// nothing in flight, so a control plane that went away is a clean recycle
	// and the reconciler brings the pod back against whichever replica
	// survives. Treated as an error it cost one Failed pod and one ERROR line
	// per warm worker per control-plane restart, which is the same signal-
	// burning the shutdown fix set out to remove, relocated from the server's
	// warnings to the workers' exit codes. It is deliberately NOT accepted in
	// serveAssignment's branch below, nor at Run's top level: an attempt dying
	// mid-flight, and a real outage, must both still surface as failures. The
	// consequence an operator sees is a busy worker that completes its attempt,
	// fails its slot-free send on the dead stream, and exits non-zero: one
	// Failed warm pod per busy worker per control-plane restart, which is what
	// the warm-worker-lost reaper keys on (#918, landed in #927).
	if errors.Is(rerr, errIdleRecycle) {
		slog.Info("warm worker idle-recycle: no assignment within idle TTL", "idle_ttl", w.IdleTTL)
		return nil
	}
	if errors.Is(rerr, errHoldDrained) {
		slog.Info("warm worker draining: its held outcomes are settled")
		return nil
	}
	if errors.Is(rerr, io.EOF) || status.Code(rerr) == codes.Canceled || errors.Is(rerr, context.Canceled) {
		return nil
	}
	if status.Code(rerr) == codes.Unavailable {
		slog.Info("warm worker recycling: the control plane ended the assignment stream while this worker was idle", "error", rerr)
		return nil
	}
	if acceptedByHeader(stream) {
		w.leaderAccepted = true
	}
	return fmt.Errorf("receiving assignment: %w", rerr)
}

// drainDue reports, and logs, whether a drain bound (D9/D10) has passed.
func (w *WarmRunner) drainDue(attemptsServed int, workerStart time.Time) bool {
	if w.MaxAttempts > 0 && attemptsServed >= w.MaxAttempts {
		slog.Info("warm worker draining: max attempts reached",
			"attempts_served", attemptsServed, "max_attempts", w.MaxAttempts)
		return true
	}
	if w.MaxLifetime > 0 && time.Since(workerStart) >= w.MaxLifetime {
		slog.Info("warm worker draining: max lifetime reached",
			"age", time.Since(workerStart), "max_lifetime", w.MaxLifetime)
		return true
	}
	return false
}

// connect establishes one connection's control channel: it exchanges the bootstrap
// token for a worker JWT (under the exchange transport), registers the worker, opens
// the AwaitAssignment stream, and sends the mandatory first WorkerRegister naming the
// pool. It runs on the initial connect and on every reconnect. A rejected exchange is
// fatal (the worker has no valid control-channel credential); every error is wrapped
// so serve()'s caller can tell a not-leader FailedPrecondition apart.
func (w *WarmRunner) connect(ctx context.Context, dagVersionID string) (agentv1.AgentService_AwaitAssignmentClient, error) {
	// Exchange the projected bootstrap token for a WORKER-scoped JWT before any RPC
	// (ADR 0058 D2), swapping it into the stream's bearer so Register + AwaitAssignment
	// authenticate as the warm worker.
	if w.ExchangeBootstrap {
		if err := ExchangeToken(ctx, w.StreamClient, w.StreamTokens); err != nil {
			return nil, fmt.Errorf("exchanging warm bootstrap token for a worker JWT: %w", err)
		}
	}
	sent := time.Now()
	resp, err := w.StreamClient.Register(ctx, &agentv1.RegisterRequest{
		AgentVersion: w.Version,
		Hostname:     w.Hostname,
	})
	if err != nil {
		return nil, fmt.Errorf("registering warm worker: %w", err)
	}
	// Measured again on every reconnect, so a node clock that drifts is
	// followed (#2649).
	w.clockOffset.Store(int64(clockOffset(sent, time.Now(), resp.GetServerTime())))
	stream, err := w.StreamClient.AwaitAssignment(ctx)
	if err != nil {
		return nil, fmt.Errorf("opening assignment stream: %w", err)
	}
	// The mandatory first WorkerMessage names which pool (dag_version) this worker
	// serves, so the control plane only dispatches matching assignments to it.
	if serr := stream.Send(w.registerMessage(dagVersionID)); serr != nil {
		return nil, fmt.Errorf("sending worker register: %w", serr)
	}
	return stream, nil
}

// registerMessage is the WorkerRegister this worker sends first on every
// stream and again as its stream heartbeat. attempt_home_sweep states that the
// worker empties /tmp and /dev/shm around every attempt: AttemptHome with both
// paths known, the condition resetScratch sweeps them on. The control plane
// checks it when warm workers run with a read-only root (#1678).
// source_delivery states that it runs a source-mode attempt from the dag.py
// its assignment carries (ADR 0095).
func (w *WarmRunner) registerMessage(dagVersionID string) *agentv1.WorkerMessage {
	pending, running := w.outcomes().snapshot()
	return &agentv1.WorkerMessage{
		Msg: &agentv1.WorkerMessage_Register{
			Register: &agentv1.WorkerRegister{
				DagVersionId:     dagVersionID,
				PodName:          w.PodName,
				AttemptHomeSweep: w.AttemptHome && w.SharedTmpDir != "" && w.SharedMemDir != "",
				SourceDelivery:   w.sourceDelivery(),
				// ADR 0116: this worker keeps an outcome whose report did not
				// land and re-sends it with every registration.
				OutcomeHold:     true,
				PendingOutcomes: pending,
				RunningAttempts: running,
				Sequence:        w.sequence.Add(1) - 1,
			},
		},
	}
}

// lockedSendStream serializes Send on an AwaitAssignment client stream so the
// stream heartbeat and the serve loop can both send. Recv stays unlocked: gRPC
// allows one sender and one receiver to run concurrently.
type lockedSendStream struct {
	agentv1.AgentService_AwaitAssignmentClient
	mu sync.Mutex
}

// Send sends m on the underlying stream while holding the send lock.
func (s *lockedSendStream) Send(m *agentv1.WorkerMessage) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.AgentService_AwaitAssignmentClient.Send(m)
}

// startStreamHeartbeat re-sends the worker's WorkerRegister on stream every
// StreamHeartbeat until the returned stop function is called. stop waits for the
// goroutine to exit, so nothing is sent on the stream after serve returns. A send
// error ends the heartbeat quietly: the serve loop sees the broken stream on its
// own Recv and handles it there.
func (w *WarmRunner) startStreamHeartbeat(ctx context.Context, stream *lockedSendStream, dagVersionID string) func() {
	interval := w.StreamHeartbeat
	if interval == 0 {
		interval = DefaultHeartbeatInterval
	}
	if interval < 0 {
		return func() {}
	}
	hbCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-hbCtx.Done():
				return
			case <-ticker.C:
				if err := stream.Send(w.registerMessage(dagVersionID)); err != nil {
					return
				}
				w.afterHeartbeat(stream)
			}
		}
	}()
	return func() {
		cancel()
		<-done
	}
}

// backoffSleep waits a jittered exponential backoff before reconnect n (1-based),
// capped at maxBackoff, returning ctx.Err() if ctx is canceled first (so a SIGTERM
// during backoff exits cleanly). The doubling loop stops once the cap is reached so
// a large n can never overflow the shift. jitterDelay (a uniform draw in [d/2, d])
// spreads a fleet's reconnects so they do not stampede the leader in lockstep.
func (w *WarmRunner) backoffSleep(ctx context.Context, base, maxBackoff time.Duration, n int) error {
	d := base
	for i := 1; i < n && d < maxBackoff; i++ {
		d *= 2
	}
	if d <= 0 || d > maxBackoff {
		d = maxBackoff
	}
	timer := time.NewTimer(jitterDelay(d))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// redialStream re-establishes the StreamClient for the next reconnect via Redial (a
// fresh dial => a fresh Service backend, so the worker can reach the leader across
// the rotation). It closes the previous reconnect's connection first so reconnects
// do not leak connections. With no Redial wired it is a no-op: the reconnect then
// retries the existing StreamClient (tests / single-dial).
func (w *WarmRunner) redialStream() error {
	if w.Redial == nil {
		return nil
	}
	client, tokens, closer, err := w.Redial()
	if err != nil {
		return err
	}
	w.closeRedialConn()
	w.StreamClient = client
	// Adopt the fresh connection's bearer source so serve()'s exchange (under the
	// exchange transport) swaps the new worker JWT into the source THIS client reads.
	if tokens != nil {
		w.StreamTokens = tokens
	}
	w.streamCloser = closer
	return nil
}

// closeRedialConn best-effort closes the connection the most recent Redial opened.
func (w *WarmRunner) closeRedialConn() {
	if w.streamCloser != nil {
		if cerr := w.streamCloser.Close(); cerr != nil {
			slog.Warn("closing previous warm stream connection after reconnect", "error", cerr)
		}
		w.streamCloser = nil
	}
}

// errIdleRecycle is the sentinel recvWork returns when no assignment arrives
// within IdleTTL and the worker holds no outcome, so serve can distinguish a D6
// idle-recycle (clean exit) from a real stream error.
var errIdleRecycle = errors.New("warm worker idle-recycle")

// errHoldDrained is what recvWork returns once a worker that passed a drain
// bound while holding outcomes holds none (ADR 0116): it exits as the drain
// would have.
var errHoldDrained = errors.New("warm worker drained after its held outcomes were settled")

// holdRecheck is how often a waiting worker re-checks its held outcomes'
// bounds, so an outcome that expires lets a pending idle recycle or drain go
// ahead without waiting for the next message.
const holdRecheck = time.Second

// streamMsg is one Recv result of the assignment stream.
type streamMsg struct {
	a   *agentv1.WorkAssignment
	err error
}

// streamReceiver receives from the assignment stream one message at a time,
// on demand: a Recv starts only when the serve loop waits for the next
// message, so the worker never reads an assignment it will not serve, and at
// most one Recv runs on the stream at once. A wait that ends without a
// message (an idle timer, a re-check) leaves its Recv outstanding for the
// next wait.
type streamReceiver struct {
	stream  agentv1.AgentService_AwaitAssignmentClient
	done    <-chan struct{}
	got     chan streamMsg
	pending bool
}

// receiveAll builds the stream's receiver; done ends a Recv nobody waits for.
func receiveAll(ctx context.Context, stream agentv1.AgentService_AwaitAssignmentClient) *streamReceiver {
	return &streamReceiver{stream: stream, done: ctx.Done(), got: make(chan streamMsg, 1)}
}

// next returns the channel the next message arrives on, starting its Recv
// unless one is outstanding.
func (r *streamReceiver) next() <-chan streamMsg {
	if !r.pending {
		r.pending = true
		go func() {
			a, err := r.stream.Recv()
			select {
			case r.got <- streamMsg{a, err}:
			case <-r.done:
			}
		}()
	}
	return r.got
}

// taken records that the outstanding message was read.
func (r *streamReceiver) taken() { r.pending = false }

// recvWork waits for the next assignment, enforcing the D6 idle-TTL. A
// message that carries no assignment brings acknowledgements of held
// outcomes (ADR 0116): they are applied and the wait goes on with the same
// idle deadline, since an acknowledgement is not work. While outcomes are
// held the idle recycle, and a drain already decided, wait for them to be
// settled.
func (w *WarmRunner) recvWork(ctx context.Context, stream *lockedSendStream, msgs *streamReceiver) (*agentv1.WorkAssignment, error) {
	var idle <-chan time.Time
	if w.IdleTTL > 0 {
		t := time.NewTimer(w.IdleTTL)
		defer t.Stop()
		idle = t.C
	}
	recheck := time.NewTicker(holdRecheck)
	defer recheck.Stop()
	idleDue := false
	for {
		if err := w.stopWaiting(idleDue); err != nil {
			return nil, err
		}
		select {
		case m := <-msgs.next():
			msgs.taken()
			if m.err != nil {
				return nil, m.err
			}
			if m.a.GetAssignmentId() != "" {
				return m.a, nil
			}
			w.takeAcks(stream, m.a.GetOutcomeAcks())
		case <-idle:
			idleDue, idle = true, nil
		case <-recheck.C:
			w.expireHeld(stream)
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// stopWaiting names why the worker stops waiting for work, nil to go on: a
// drain decided while outcomes were held, or an idle recycle that came due,
// once nothing is held.
func (w *WarmRunner) stopWaiting(idleDue bool) error {
	switch {
	case w.outcomes().holding():
		return nil
	case w.draining:
		return errHoldDrained
	case idleDue:
		return errIdleRecycle
	default:
		return nil
	}
}

// takeAcks applies acknowledgements of held outcomes and sends a withheld
// SlotFree once they made room.
func (w *WarmRunner) takeAcks(stream *lockedSendStream, acks []*agentv1.OutcomeAck) {
	if len(acks) == 0 {
		return
	}
	w.outcomes().acknowledge(acks, time.Now())
	w.freeSlotIfRoom(stream)
}

// expireHeld drops held outcomes past their bounds, and sends a withheld
// SlotFree once that made room.
func (w *WarmRunner) expireHeld(stream *lockedSendStream) {
	if w.outcomes().expire(time.Now()) {
		slog.Warn("warm worker dropped a held outcome the control plane did not take in time; its infra mark decides the attempt")
		w.freeSlotIfRoom(stream)
	}
}

// afterHeartbeat runs after each stream heartbeat: on a stream a leader
// accepted it starts the relative clock of every outcome the heartbeat
// carried, then drops what is past its bounds.
func (w *WarmRunner) afterHeartbeat(stream *lockedSendStream) {
	if w.streamAccepted.Load() {
		w.outcomes().carried(time.Now())
	}
	w.expireHeld(stream)
}

// freeSlotIfRoom sends the SlotFree withheld at the hold's cap once the hold
// has room. A send error is left to the serve loop, which sees the broken
// stream on its own.
func (w *WarmRunner) freeSlotIfRoom(stream *lockedSendStream) {
	if w.outcomes().full() || !w.slotWithheld.CompareAndSwap(true, false) {
		return
	}
	if err := stream.Send(&agentv1.WorkerMessage{Msg: &agentv1.WorkerMessage_SlotFree{SlotFree: &agentv1.SlotFree{}}}); err != nil {
		w.slotWithheld.Store(true)
	}
}

// watchAcceptance sets streamAccepted once the stream's response header
// announces the registration. Header blocks until the header arrives or the
// stream ends, so it runs on its own goroutine, tagged with the stream's
// generation: a previous stream's goroutine that reads its header late does
// not mark this one accepted.
func (w *WarmRunner) watchAcceptance(stream agentv1.AgentService_AwaitAssignmentClient) {
	gen := w.streamAccepted.begin()
	go func() {
		if acceptedByHeader(stream) {
			w.streamAccepted.accept(gen)
		}
	}()
}

// streamAcceptance tells whether the current assignment stream was accepted
// by a leader. Each stream gets a generation; the current stream is accepted
// when the newest accepted generation is its own.
type streamAcceptance struct {
	current  atomic.Uint64
	accepted atomic.Uint64
}

// begin starts a new stream, not yet accepted, and returns its generation.
func (a *streamAcceptance) begin() uint64 { return a.current.Add(1) }

// accept records that the stream of generation gen was accepted. A stream
// older than one already accepted changes nothing.
func (a *streamAcceptance) accept(gen uint64) {
	for {
		prev := a.accepted.Load()
		if prev >= gen || a.accepted.CompareAndSwap(prev, gen) {
			return
		}
	}
}

// Load reports whether the current stream was accepted.
func (a *streamAcceptance) Load() bool {
	cur := a.current.Load()
	return cur != 0 && a.accepted.Load() == cur
}

// reconnectToDeliver reports whether serve's result err, while the worker
// holds outcomes, calls for a reconnect rather than an exit (ADR 0116,
// section 4): the stream closed (nil), was refused Unavailable, or its
// transport broke. AlreadyExists is one too: the leader still holds this
// identity's previous stream, which it replaces once that stream ends or
// goes silent past its liveness grace, so a later attempt is accepted. A
// canceled worker, a not-leader answer (counted as before) and a fail-closed
// isolation error are not.
func (w *WarmRunner) reconnectToDeliver(ctx context.Context, err error) bool {
	if ctx.Err() != nil || !w.outcomes().holding() {
		return false
	}
	if err == nil || errors.Is(err, errStreamBroken) {
		return true
	}
	switch status.Code(err) {
	case codes.Unavailable, codes.AlreadyExists:
		return true
	default:
		return transportClassErr(err)
	}
}

// errStreamBroken marks a send on the assignment stream that failed: the
// stream, not the worker's isolation, ended the serve.
var errStreamBroken = errors.New("assignment stream broken")

// declineAssignment refuses an assignment the worker will not run because it
// is draining or its hold is full (ADR 0116), and sends no SlotFree: the
// control plane re-places the attempt and offers this worker nothing more
// until it frees its slot.
func (w *WarmRunner) declineAssignment(stream *lockedSendStream, a *agentv1.WorkAssignment) error {
	w.slotWithheld.Store(!w.draining)
	if err := stream.Send(&agentv1.WorkerMessage{Msg: &agentv1.WorkerMessage_Ack{
		Ack: &agentv1.AssignmentAck{AssignmentId: a.GetAssignmentId(), Started: false},
	}}); err != nil {
		return fmt.Errorf("%w: declining assignment %q: %w", errStreamBroken, a.GetAssignmentId(), err)
	}
	return nil
}

// serveAssignment claims, runs, and completes a single assignment, then signals
// availability for the next. The returned error is loop-fatal (a stream or
// isolation failure); a failed task is NOT such an error: runOneAttempt already
// reported the terminal FAILED state, so it is logged and the worker keeps serving.
func (w *WarmRunner) serveAssignment(ctx context.Context, stream agentv1.AgentService_AwaitAssignmentClient, a *agentv1.WorkAssignment) error {
	// D4 isolation, part 1: a fresh, empty agent scratch before the attempt runs.
	// This is fail-closed: if we cannot guarantee a clean scratch we tear the
	// worker down rather than risk one attempt observing another's writable state.
	// Done BEFORE the ack on purpose: a scratch failure here means we never ack, so
	// the assignment is reclaimed by lease expiry (the N1b1 path already built),
	// rather than being acked-as-started and then stranded on the worker teardown
	// (which would need the N1d reaper to recover). resetScratch is a fast
	// rm+mkdir, so the pre-ack window stays sub-millisecond: no lease-expiry race.
	if err := w.resetScratch(); err != nil {
		return fmt.Errorf("resetting scratch for assignment %q: %w", a.GetAssignmentId(), err)
	}

	// A source-mode attempt brings its dag.py (ADR 0095). Written into the
	// fresh scratch before the ack, so a source that does not match its digest
	// is refused and reclaimed rather than run, and the worker keeps serving.
	// Any other failure to stage it is fail-closed like the reset above.
	cmd, serr := w.attemptCommand(a)
	if errors.Is(serr, errSourceMismatch) {
		slog.Warn("refusing a warm assignment whose dag.py does not match its digest",
			"assignment", a.GetAssignmentId(), "error", serr)
		return w.refuseAssignment(stream, a)
	}
	if serr != nil {
		return fmt.Errorf("staging the dag.py of assignment %q: %w", a.GetAssignmentId(), serr)
	}

	// Claim the lease now that we have committed to running: the control plane
	// holds the attempt for us until this ack and reclaims it if we do not ack
	// within lease_seconds. Sent after the scratch reset so "started" is truthful.
	if err := stream.Send(&agentv1.WorkerMessage{
		Msg: &agentv1.WorkerMessage_Ack{
			Ack: &agentv1.AssignmentAck{AssignmentId: a.GetAssignmentId(), Started: true},
		},
	}); err != nil {
		return fmt.Errorf("%w: acking assignment %q: %w", errStreamBroken, a.GetAssignmentId(), err)
	}
	// The attempt is running (or retrying its report) until runOneAttempt
	// returns; every heartbeat names it meanwhile (ADR 0116).
	ref := attemptRefOf(a)
	w.outcomes().setRunning(ref)

	// Adopt this attempt's own credential for every per-attempt unary RPC. Only
	// AttemptTokens (WorkClient's source) is touched; the bootstrap stream is
	// unaffected. The attempt's identity (run/task/try) is resolved by GetTaskSpec
	// from this token, exactly as a dedicated pod resolves it today.
	w.AttemptTokens.Set(a.GetAttemptToken())

	// D4 isolation, part 2 (fresh env) is inherent: attemptRunner builds a new
	// Runner whose buildEnv runs from scratch each attempt, so no attempt inherits
	// another attempt's secrets, XCom, or run-context env.
	sink := w.openSink(ctx)
	r := w.attemptRunner(sink)
	r.Cmd = cmd

	// H3 per-attempt watchdog: a hard ceiling on this attempt, INDEPENDENT of the
	// task's execution_timeout (which runOneAttempt still honors inside). A task that
	// declares no execution_timeout and then wedges is killed here: the child exec
	// runs on attemptCtx, so the deadline cancel kills it; the attempt then fails and
	// is reported, SlotFree fires below, and the worker keeps serving. A non-positive
	// watchdog disables the extra ceiling (fall back to just execution_timeout).
	attemptCtx := ctx
	if w.AttemptWatchdog > 0 {
		var cancel context.CancelFunc
		attemptCtx, cancel = context.WithTimeout(ctx, w.AttemptWatchdog)
		defer cancel()
	}
	if aerr := r.runOneAttempt(attemptCtx); aerr != nil {
		// A failed attempt is a normal, already-reported outcome. Keep serving.
		slog.Warn("warm attempt finished with an error",
			"assignment", a.GetAssignmentId(), "error", aerr)
		w.settleUnreported(ctx, r, a, aerr)
	}
	// A terminal report that did not land leaves its outcome for the worker
	// to re-send on its stream until the control plane takes it (ADR 0116).
	if out := r.unlandedOutcome(); out != nil {
		out.Attempt = ref
		w.outcomes().keep(out, time.Now())
		slog.Warn("warm attempt's terminal report did not land; holding its outcome for the control plane",
			"assignment", a.GetAssignmentId(), "state", out.GetState())
	}
	w.outcomes().setRunning(nil)

	// D4 isolation, part 3: no process of this attempt may outlive it. The exec
	// runner already killed the attempt's process group; this also catches a
	// descendant that left the group with setsid, and confirms nothing is left
	// before SlotFree invites the next attempt. Fail-closed: a survivor ends the
	// worker (the reconciler replaces the pod) rather than sharing it with the
	// next attempt (X3.3).
	sweepProcs := w.sweepProcs
	if sweepProcs == nil {
		sweepProcs = sweepDescendants
	}
	if err := sweepProcs(); err != nil {
		return fmt.Errorf("sweeping processes after assignment %q: %w", a.GetAssignmentId(), err)
	}

	// X3.2: sweep what the attempt left (its HOME, a generated dbt profile with a
	// connection secret, /dev/shm) now rather than at the next ack, so it does not
	// stay on disk while the worker idles. Fail-closed like the pre-ack reset: the
	// attempt is already reported, so tearing the worker down loses nothing.
	if w.AttemptHome {
		if err := w.resetScratch(); err != nil {
			return fmt.Errorf("sweeping after assignment %q: %w", a.GetAssignmentId(), err)
		}
	} else if err := w.removeAttemptSource(); err != nil {
		return fmt.Errorf("removing the dag.py of assignment %q: %w", a.GetAssignmentId(), err)
	}

	// A full hold takes no new work: SlotFree waits until an acknowledgement
	// or a drop makes room (ADR 0116, section 2).
	if w.outcomes().full() {
		w.slotWithheld.Store(true)
		slog.Warn("warm worker holds as many outcomes as it may; taking no new work until the control plane takes one",
			"assignment", a.GetAssignmentId())
		return nil
	}
	// Signal availability so the control plane may dispatch the next assignment.
	if err := stream.Send(&agentv1.WorkerMessage{
		Msg: &agentv1.WorkerMessage_SlotFree{SlotFree: &agentv1.SlotFree{}},
	}); err != nil {
		return fmt.Errorf("%w: signaling slot free after assignment %q: %w", errStreamBroken, a.GetAssignmentId(), err)
	}
	return nil
}

// attemptRefOf names the attempt an assignment is.
func attemptRefOf(a *agentv1.WorkAssignment) *agentv1.AttemptRef {
	return &agentv1.AttemptRef{
		DagRunId: a.GetDagRunId(), TaskId: a.GetTaskId(), TryNumber: a.GetTryNumber(), AttemptEpoch: a.GetAttemptEpoch(),
	}
}

// settleUnreported reports FAILED for an acked attempt that ended before any of
// its reports reached the control plane: a GetTaskSpec error, a command that
// cannot be built, a RUNNING report that was refused (#1603). The ack bound the
// attempt to this worker while it was still queued, and nothing else settles a
// bound queued row while the worker lives, so without this report the attempt
// stays queued and the worker counts as busy until the pod ends. A dedicated pod
// that fails the same way exits non-zero and is settled failed by the
// reconciler; this is the same outcome, reported directly. It runs on the
// worker's context, not the attempt's, so an attempt that hit its watchdog
// before reporting is still settled; a worker that is itself shutting down
// reports nothing, since its pod is going away and the reapers settle the row.
// The report goes out under the attempt's own token, which is still the live
// one here, and is best effort: a report that cannot land leaves the
// dispatch-lost reaper as the backstop.
func (w *WarmRunner) settleUnreported(ctx context.Context, r *Runner, a *agentv1.WorkAssignment, cause error) {
	if r.reportLanded || ctx.Err() != nil {
		return
	}
	slog.Warn("warm attempt ended before any report reached the control plane; reporting it failed",
		"assignment", a.GetAssignmentId())
	if err := r.reportClassified(ctx, agentv1.TaskState_TASK_STATE_FAILED, 1, cause.Error(), ""); err != nil {
		slog.Warn("reporting failed state for a warm attempt that never started",
			"assignment", a.GetAssignmentId(), "error", err)
	}
}

// resetScratch removes and recreates the agent's per-attempt scratch dir. This is
// the D4 filesystem scrub: it deletes everything the previous attempt (or its user
// process) wrote UNDER the agent's own scratch: the return-value, extra-links,
// xcom-pushes, and reschedule files, the per-attempt TMPDIR (attemptRunner points
// the child's TMPDIR at a subdir of scratch, #728), plus anything else the runtime
// staged there, so no attempt observes another attempt's writable fs state under
// the agent's control. It deletes ONLY the agent-owned scratch; image-level paths
// and mounts (and $HOME, unless the pod runs with a read-only root filesystem) are
// left untouched and persist for the worker's lifetime.
func (w *WarmRunner) resetScratch() error {
	if err := os.RemoveAll(w.ScratchDir); err != nil {
		return fmt.Errorf("removing scratch %q: %w", w.ScratchDir, err)
	}
	if w.AttemptHome && w.SharedTmpDir != "" {
		if err := w.sweepSharedTmp(); err != nil {
			return err
		}
	}
	if w.AttemptHome && w.SharedMemDir != "" {
		if err := sweepDir(w.SharedMemDir, ""); err != nil {
			return err
		}
	}
	if err := os.MkdirAll(w.ScratchDir, 0o700); err != nil {
		return fmt.Errorf("recreating scratch %q: %w", w.ScratchDir, err)
	}
	return nil
}

// sweepSharedTmp removes every entry of SharedTmpDir except the one holding
// ScratchDir (X3.2). With a read-only root that emptyDir is writable, and the
// runtime writes there by default: the image points DBT_PROFILES_DIR at
// /tmp/leoflow/dbt, and the generated profiles.yml carries the connection
// secret. Like resetScratch it is fail-closed.
func (w *WarmRunner) sweepSharedTmp() error {
	return sweepDir(w.SharedTmpDir, w.ScratchDir)
}

// sweepDir removes every entry of dir except the one that is, or contains, keep
// (empty keeps nothing). The dir itself stays, since it is a mount point.
func sweepDir(dir, keep string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return fmt.Errorf("listing shared dir %q: %w", dir, err)
	}
	if keep != "" {
		keep = filepath.Clean(keep)
	}
	for _, e := range entries {
		p := filepath.Join(dir, e.Name())
		if keep != "" && (p == keep || strings.HasPrefix(keep, p+string(filepath.Separator))) {
			continue
		}
		if err := os.RemoveAll(p); err != nil {
			return fmt.Errorf("removing %q from the shared dir: %w", p, err)
		}
	}
	return nil
}

// openSink opens a fresh per-attempt log sink, falling back to NoopLogSink when no
// factory is configured or the stream cannot be opened (logs are best-effort).
func (w *WarmRunner) openSink(ctx context.Context) LogSink {
	if w.NewSink == nil {
		return NoopLogSink{}
	}
	sink, err := w.NewSink(ctx)
	if err != nil {
		slog.Warn("opening per-attempt log sink; logs will not ship this attempt", "error", err)
		return NoopLogSink{}
	}
	return sink
}

// attemptRunner builds the single-shot Runner that executes one attempt. Its
// per-task output paths live under the agent-owned scratch (wiped between
// attempts), and its Client is the WorkClient bound to AttemptTokens so every
// per-attempt RPC carries the attempt_token.
func (w *WarmRunner) attemptRunner(sink LogSink) *Runner {
	home := ""
	if w.AttemptHome {
		home = filepath.Join(w.ScratchDir, "home")
	}
	return &Runner{
		HomeDir:        home,
		Client:         w.WorkClient,
		Cmd:            w.Cmd,
		Sink:           sink,
		Hostname:       w.Hostname,
		Version:        w.Version,
		Env:            w.Env,
		Resolver:       w.Resolver,
		SecretBackend:  w.SecretBackend,
		ReturnPath:     filepath.Join(w.ScratchDir, "return_value.json"),
		LinksPath:      filepath.Join(w.ScratchDir, "extra_links.json"),
		PushesPath:     filepath.Join(w.ScratchDir, "xcom_pushes.json"),
		ReschedulePath: filepath.Join(w.ScratchDir, "reschedule.txt"),
		SkipPath:       filepath.Join(w.ScratchDir, "skip.txt"),
		// AirflowFailException / AirflowSensorTimeout mark, cleared per attempt.
		FinalFailurePath: filepath.Join(w.ScratchDir, "final_failure.txt"),
		BranchPath:       filepath.Join(w.ScratchDir, "branch.json"),
		// What the task process measured about its work (ADR 0126), cleared per attempt.
		MetricsPath: filepath.Join(w.ScratchDir, "outcome_metrics.json"),
		// A failing on_failure_callback, cleared before each attempt (#2565).
		CallbackErrorPath: filepath.Join(w.ScratchDir, "callback_error.txt"),
		// Large XCom inputs, wiped with the scratch like the rest (#2455).
		XComDir: filepath.Join(w.ScratchDir, "xcom"),
		// Per-attempt TMPDIR under the scratch resetScratch wipes, so the child's
		// temp files never persist into the next attempt on this warm worker (#728).
		TmpDir:              filepath.Join(w.ScratchDir, "tmp"),
		TerminationLogPath:  w.TerminationLogPath,
		HeartbeatInterval:   w.HeartbeatInterval,
		MaxFailedHeartbeats: w.MaxFailedHeartbeats,
		Token:               w.AttemptTokens,
		warmAttempt:         true,
		clockOffset:         time.Duration(w.clockOffset.Load()),
	}
}
